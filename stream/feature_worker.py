"""Python stream feature worker.

Stand-in for the Flink job (spec §5.3, week 3) and the fallback named in §17:
consumes `transactions`, folds each event into keyed state with the shared
featurelib code, and publishes snapshots to Redis and the `features` topic.

Limitation vs. Flink: state is in memory and not checkpointed, so a restart
starts with empty state and partition reassignment loses state for the moved
partitions. The Flink job fixes this with keyed state + checkpoints.
Merchant state here is only correct with a single worker instance, because
`transactions` is partitioned by card, not merchant.
"""

from __future__ import annotations

import json
import logging
import os
import signal
import time

from featurelib.engine import FeatureEngine
from stream.codec import make_deserializer
from stream.feature_store import RedisFeatureStore

log = logging.getLogger("feature_worker")


def main() -> None:
    from confluent_kafka import Consumer, Producer
    from prometheus_client import Counter, Histogram, start_http_server

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    store = RedisFeatureStore(os.environ.get("REDIS_URL", "redis://localhost:6379/0"), timeout_s=5)
    start_http_server(int(os.environ.get("METRICS_PORT", "9101")))
    processed = Counter("feature_events_total", "Transactions folded into state")
    batch_ms = Histogram("feature_batch_ms", "Batch processing time",
                         buckets=(1, 2, 5, 10, 25, 50, 100, 250, 500))

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "feature-worker",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["transactions"])
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                         "acks": "all", "linger.ms": 5, "compression.type": "lz4"})
    decode = make_deserializer("transactions")
    engine = FeatureEngine()

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    while running:
        msgs = consumer.consume(num_messages=1000, timeout=0.05)
        if not msgs:
            continue
        with batch_ms.time():
            pipe = store.pipeline()
            for m in msgs:
                if m.error():
                    log.warning("consume error: %s", m.error())
                    continue
                try:
                    txn = decode(m.value())
                    card_snap, merch_snap = engine.update(txn)
                    card_snap["updated_ms"] = merch_snap["updated_ms"] = int(time.time() * 1000)
                except Exception:
                    log.exception("bad transaction at %s[%d]@%d", m.topic(), m.partition(),
                                  m.offset())
                    continue
                store.write(txn["card_id"], card_snap, txn["merchant"], merch_snap, pipe)
                producer.produce("features", key=txn["card_id"].encode(),
                                 value=json.dumps({"trans_num": txn["trans_num"],
                                                   "card": card_snap,
                                                   "merchant": merch_snap}).encode())
                processed.inc()
            pipe.execute()
            producer.flush(10)
            consumer.commit(asynchronous=False)

    consumer.close()
    producer.flush(10)


if __name__ == "__main__":
    main()
