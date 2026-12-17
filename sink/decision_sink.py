"""decisions topic -> Postgres, idempotent on trans_num (spec §5.6).

Commits offsets only after the DB transaction commits; redelivered decisions hit
ON CONFLICT DO NOTHING, so the table has exactly one row per trans_num.
"""

from __future__ import annotations

import logging
import os

from stream.codec import make_deserializer

log = logging.getLogger("decision_sink")

INSERT = """
INSERT INTO decisions (trans_num, card_id, score, challenger_score, action, rules_fired,
                       model_version, feature_staleness_ms, decision_time, degraded)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, to_timestamp(%s / 1000.0), %s)
ON CONFLICT (trans_num) DO NOTHING
"""


def main() -> None:
    import psycopg
    from confluent_kafka import Consumer

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    conn = psycopg.connect(os.environ.get("POSTGRES_DSN",
                                          "postgresql://sentinel:sentinel@localhost:5433/sentinel"))
    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "group.id": "decision-sink",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["decisions"])
    decode = make_deserializer("decisions")
    try:
        while True:
            msgs = consumer.consume(num_messages=2000, timeout=0.5)
            rows = []
            for m in msgs:
                if m.error():
                    continue
                d = decode(m.value())
                rows.append((d["trans_num"], d["card_id"], d["score"], d.get("challenger_score"),
                             d["action"], d["rules_fired"], d["model_version"],
                             d["feature_staleness_ms"], d["decision_time"],
                             d.get("degraded", False)))
            if not msgs:
                continue
            with conn.transaction(), conn.cursor() as cur:
                cur.executemany(INSERT, rows)
            consumer.commit(asynchronous=False)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
