"""Flink feature engine (spec §5.3).

transactions -> parse -> watermarks (event time, 30 s out-of-orderness)
  -> keyBy(card_id)  -> CardFeatures     -> Redis feat:card:*      |
  -> keyBy(merchant) -> MerchantFeatures -> Redis feat:merchant:*  -> `features` (exactly-once)
  late events -> side output -> `dlq` (and counted)

Keyed state is the featurelib CardState/MerchantState as JSON in ValueState, so
this job computes exactly what the offline pipeline computes (ADR 0002).
Checkpoints every 10 s (exactly-once mode) to S3 (SeaweedFS locally).

Both branches fold events on arrival, so scoring never waits on the watermark.
Card state is order-based, which is safe because a card's events all come from
one Kafka partition. Merchant events arrive from every partition out of order,
so MerchantState is order-insensitive (see featurelib.state). Late events are
still folded into state (dropping one would only corrupt that key's history);
they are counted, and late card events are copied to the side output for audit.

Redis writes are side effects outside Flink's transaction. They are replay-safe:
after a restore, re-sent events rewrite the same snapshots (see
stream.feature_store.write_snapshot), so Redis converges to the checkpointed
state plus the replayed events.

Submit:  flink run -m jobmanager:8081 -py /opt/sentinel/flink_jobs/feature_job.py
"""

from __future__ import annotations

import json
import os
import time
from typing import Any

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import (
    CheckpointingMode,
    OutputTag,
    RuntimeExecutionMode,
    StreamExecutionEnvironment,
)
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetResetStrategy,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction, RuntimeContext
from pyflink.datastream.state import ValueStateDescriptor

from flink_jobs.logic import feature_record, fold_card, fold_merchant

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:19092,kafka-2:19092,kafka-3:19092")
REDIS_URL = os.environ.get("REDIS_URL", "redis://redis:6379/0")
OUT_OF_ORDERNESS_S = int(os.environ.get("WATERMARK_OUT_OF_ORDERNESS_S", "30"))
CHECKPOINT_MS = int(os.environ.get("CHECKPOINT_INTERVAL_MS", "10000"))

LATE = OutputTag("late-events", Types.STRING())


class EventTime(TimestampAssigner):
    def extract_timestamp(self, value: Any, record_timestamp: int) -> int:
        return int(value["event_time"])


class _SnapshotWriter(KeyedProcessFunction):
    kind = ""

    def open(self, runtime_context: RuntimeContext) -> None:
        import redis

        from featurelib.config import load_feature_config

        self.cfg = load_feature_config()
        self.redis = redis.Redis.from_url(REDIS_URL, socket_timeout=5)
        self.state = runtime_context.get_state(
            ValueStateDescriptor(f"{self.kind}-state", Types.STRING()))
        group = runtime_context.get_metrics_group()
        self.late = group.counter("late_events_total")
        self.processed = group.counter("feature_events_total")

    def _fold(self, state: str | None, txn: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        raise NotImplementedError

    def _redis_key(self, key: str) -> str:
        raise NotImplementedError

    def _apply(self, key: str, txn: dict[str, Any]) -> str:
        """Fold txn into keyed state, publish the snapshot, return the features record."""
        from stream.feature_store import write_snapshot

        new_state, snap = self._fold(self.state.value(), txn)
        self.state.update(new_state)
        snap["updated_ms"] = int(time.time() * 1000)
        write_snapshot(self.redis, self._redis_key(key), snap)
        self.processed.inc()
        return feature_record(self.kind, key, txn["trans_num"], snap)

    def close(self) -> None:
        self.redis.close()


class CardFeatures(_SnapshotWriter):
    """A card's events all come from one Kafka partition (key = card_id) and
    one source subtask, so arrival order is event order."""

    kind = "card"

    def _fold(self, state, txn):  # type: ignore[no-untyped-def]
        return fold_card(state, txn, self.cfg)

    def _redis_key(self, key: str) -> str:
        from stream.feature_store import card_key

        return card_key(key)

    def process_element(self, txn, ctx):  # type: ignore[no-untyped-def]
        if ctx.timestamp() < ctx.timer_service().current_watermark():
            self.late.inc()
            yield LATE, json.dumps({"reason": "late_event", "transaction": txn})
        yield self._apply(ctx.get_current_key(), txn)


class MerchantFeatures(_SnapshotWriter):
    """A merchant's events arrive from every partition, out of event order.
    MerchantState is order-insensitive (window anchored at the newest event),
    so events are folded on arrival with no watermark wait. Out-of-order
    arrivals are counted as late for monitoring only."""

    kind = "merchant"

    def _fold(self, state, txn):  # type: ignore[no-untyped-def]
        return fold_merchant(state, txn, self.cfg)

    def _redis_key(self, key: str) -> str:
        from stream.feature_store import merchant_key

        return merchant_key(key)

    def process_element(self, txn, ctx):  # type: ignore[no-untyped-def]
        if ctx.timestamp() < ctx.timer_service().current_watermark():
            self.late.inc()
        yield self._apply(ctx.get_current_key(), txn)


def _string_sink(topic: str, guarantee: DeliveryGuarantee, txn_prefix: str | None = None
                 ) -> KafkaSink:
    b = (KafkaSink.builder()
         .set_bootstrap_servers(BOOTSTRAP)
         .set_record_serializer(KafkaRecordSerializationSchema.builder()
                                .set_topic(topic)
                                .set_value_serialization_schema(SimpleStringSchema())
                                .build())
         .set_delivery_guarantee(guarantee))
    if txn_prefix:
        # Must exceed the checkpoint interval; must not exceed the broker's
        # transaction.max.timeout.ms (15 min default).
        b = b.set_transactional_id_prefix(txn_prefix).set_property(
            "transaction.timeout.ms", "600000")
    return b.build()


def build(env: StreamExecutionEnvironment) -> None:
    source = (KafkaSource.builder()
              .set_bootstrap_servers(BOOTSTRAP)
              .set_topics("transactions")
              .set_group_id("flink-features")
              .set_starting_offsets(KafkaOffsetsInitializer.committed_offsets(
                  KafkaOffsetResetStrategy.EARLIEST))
              .set_value_only_deserializer(SimpleStringSchema())
              .build())

    # Order matters: in PyFlink, with_idleness() after with_timestamp_assigner()
    # returns a strategy WITHOUT the Python assigner, and Flink silently falls
    # back to Kafka record timestamps (wall clock) as event time.
    watermarks = (WatermarkStrategy
                  .for_bounded_out_of_orderness(Duration.of_seconds(OUT_OF_ORDERNESS_S))
                  .with_idleness(Duration.of_seconds(10))
                  .with_timestamp_assigner(EventTime()))

    txns = (env.from_source(source, WatermarkStrategy.no_watermarks(), "transactions")
            .map(json.loads, output_type=Types.PICKLED_BYTE_ARRAY()).name("parse")
            .assign_timestamps_and_watermarks(watermarks))

    cards = (txns.key_by(lambda t: t["card_id"], key_type=Types.STRING())
             .process(CardFeatures(), output_type=Types.STRING()).name("card-features")
             .uid("card-features"))
    merchants = (txns.key_by(lambda t: t["merchant"], key_type=Types.STRING())
                 .process(MerchantFeatures(), output_type=Types.STRING())
                 .name("merchant-features").uid("merchant-features"))

    (cards.union(merchants)
     .sink_to(_string_sink("features", DeliveryGuarantee.EXACTLY_ONCE, "sentinel-features"))
     .name("features-topic"))
    (cards.get_side_output(LATE)
     .sink_to(_string_sink("dlq", DeliveryGuarantee.AT_LEAST_ONCE))
     .name("late-events-dlq"))


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_runtime_mode(RuntimeExecutionMode.STREAMING)
    env.enable_checkpointing(CHECKPOINT_MS, CheckpointingMode.EXACTLY_ONCE)
    cp = env.get_checkpoint_config()
    cp.set_min_pause_between_checkpoints(CHECKPOINT_MS // 2)
    cp.set_tolerable_checkpoint_failure_number(3)
    build(env)
    env.execute("sentinel-feature-engine")


if __name__ == "__main__":
    main()
