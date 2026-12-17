"""Kafka scoring consumer (spec §5.5).

Per batch: decode+validate (invalid -> dlq), one pipelined Redis fetch, score,
produce decisions keyed by trans_num, wait for acks, THEN commit offsets.
At-least-once delivery + idempotent sink keyed by trans_num = effectively once.
"""

from __future__ import annotations

import logging
import os
import signal
import time
from typing import Any

from featurelib.schema import ValidationError, validate
from scorer.app_state import build_scorer
from stream.codec import make_deserializer, make_serializer
from stream.feature_store import RedisFeatureStore

log = logging.getLogger("scorer")


def main() -> None:
    from confluent_kafka import Consumer, KafkaException, Producer
    from prometheus_client import start_http_server

    from scorer import metrics as M

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
    start_http_server(int(os.environ.get("METRICS_PORT", "9100")))
    store = RedisFeatureStore(os.environ.get("REDIS_URL", "redis://localhost:6379/0"))
    scorer = build_scorer()
    log.info("model=%s rules=%d", scorer.champion.version, len(scorer.rules.rules))

    consumer = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": os.environ.get("CONSUMER_GROUP", "scorer"),
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "cooperative-sticky",
    })
    consumer.subscribe(["transactions"])
    producer = Producer({"bootstrap.servers": bootstrap, "enable.idempotence": True,
                         "acks": "all", "linger.ms": 1, "compression.type": "lz4"})
    decode = make_deserializer("transactions")
    encode = make_serializer("decision", "decisions")
    batch_size = int(os.environ.get("BATCH_SIZE", "500"))

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    delivery_errors: list[Any] = []

    def on_delivery(err: Any, _msg: Any) -> None:
        if err is not None:
            delivery_errors.append(err)

    while running:
        msgs = consumer.consume(num_messages=batch_size, timeout=0.02)
        if not msgs:
            continue
        txns: list[dict[str, Any]] = []
        for m in msgs:
            if m.error():
                log.warning("consume error: %s", m.error())
                continue
            try:
                txns.append(validate(decode(m.value()), "transaction"))
            except (ValidationError, ValueError, TypeError) as e:
                M.DLQ.inc()
                producer.produce("dlq", value=m.value(), headers={
                    "error": str(e)[:500], "source_topic": m.topic(),
                    "source_partition": str(m.partition()), "source_offset": str(m.offset())})

        if txns:
            t0 = time.perf_counter()
            try:
                snaps = store.fetch_many(txns)
            except Exception as e:  # Redis down -> degraded mode (chaos scenario 4)
                log.warning("feature store unavailable: %s", e)
                M.FEATURE_UNAVAILABLE.inc(len(txns))
                snaps = None
            t1 = time.perf_counter()
            M.FEATURE_FETCH_MS.observe((t1 - t0) * 1000)
            decisions = scorer.score_batch(txns, snaps)
            M.MODEL_INFER_MS.observe((time.perf_counter() - t1) * 1000)
            for txn, d in zip(txns, decisions, strict=True):
                producer.produce("decisions", key=d["trans_num"].encode(), value=encode(d),
                                 on_delivery=on_delivery)
                M.DECISIONS.labels(action=d["action"]).inc()
                M.STALENESS_MS.observe(d["feature_staleness_ms"])
                M.LATENCY_MS.observe(max(0, d["decision_time"] - txn["ingest_time"]))

        remaining = producer.flush(30)
        if remaining or delivery_errors:
            # Do not commit: the batch will be redelivered and the sink dedupes.
            log.error("produce failed (%d pending, %s); exiting without commit",
                      remaining, delivery_errors[:3])
            raise SystemExit(1)
        # Async commit is safe here: decisions are already acked, so a lost
        # commit only causes redelivery, which the trans_num-keyed sink dedupes.
        try:
            consumer.commit(asynchronous=True)
        except KafkaException as e:
            log.warning("commit failed (likely rebalance): %s", e)

    consumer.close()


if __name__ == "__main__":
    main()
