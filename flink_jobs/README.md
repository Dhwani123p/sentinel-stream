# Flink feature engine

PyFlink 1.20 DataStream job ([feature_job.py](feature_job.py)) that computes the
streaming features and writes them to Redis with the same layout the scorer reads
(see [ADR 0002](../docs/adr/0002-snapshot-features.md)).

```
transactions -> parse -> event-time watermarks (30 s bounded out-of-orderness)
  -> keyBy(card_id)  -> CardFeatures     -> Redis feat:card:*      |
  -> keyBy(merchant) -> MerchantFeatures -> Redis feat:merchant:*  -> `features` topic (exactly-once)
  late events -> side output -> `dlq`, plus the late_events_total metric
```

- **Same code as offline.** Keyed `ValueState` holds `featurelib` `CardState` /
  `MerchantState` serialised as JSON. Per-event logic lives in
  [logic.py](logic.py) and is unit-tested against the in-memory engine,
  including state round-trips that stand in for checkpoint restores.
- **Merchant features are keyed by merchant.** This fixes the Python worker's
  limitation, which only worked as a single instance. A merchant's events arrive
  from every Kafka partition, out of event order (by hours of event time during
  a fast replay), so `MerchantState` is order-insensitive: it keeps events sorted
  and anchors the 10-minute window at the newest event. Card state can stay
  order-based because a card's events all come from one partition.
- **Both branches fold events on arrival.** Neither waits for the watermark, so
  the 30 s out-of-orderness bound never reaches scoring latency.
- **Late events are still folded into state.** Dropping a late transaction would
  only corrupt that key's history. Late events are counted, and late card events
  are copied to `dlq` for audit.
- **Checkpoints** run every 10 s in exactly-once mode, to S3
  (`s3://flink/checkpoints`). Locally that's SeaweedFS, because MinIO no longer
  publishes public Docker images. The `features` sink uses Kafka transactions,
  so it is exactly-once.
- **Redis writes are side effects outside Flink's transactions.** They're
  replay-safe: re-writing the same transaction's snapshot overwrites `cur` without
  shifting it into `prev` (`stream.feature_store.write_snapshot`).
- **Known limitation:** the `features` topic has no message key. PyFlink can't
  set a per-record key without a custom Java serializer. The topic is only for
  audit and replay, so ordering there doesn't matter.

## Run

```bash
docker compose up -d                          # Kafka, Redis, Postgres
docker compose --profile flink up -d --build  # S3 store, JobManager, TaskManager, submit job
```

Flink UI: http://localhost:8082. S3 endpoint: http://localhost:8333.
Don't run the Python feature worker (`--profile pyworker`) at the same time; both
write the same Redis keys.

## Parity check

After replaying a dataset, compare Redis with featurelib:

```bash
uv run python -m generator --data data/sample.csv --rate 3000 --inject card_testing --inject-every-min 60
uv run python -m tests.integration.flink_parity --data data/sample.csv --inject card_testing --inject-every-min 60
```

Use the same `--data`, `--inject`, `--inject-every-min` and `--seed` for both
commands, and start from empty topics and Redis: replaying the same data twice
double-counts it. The check exits non-zero below 99.9% parity (spec goal G5).

## Gotchas found while building this

- **`with_idleness()` must come before `with_timestamp_assigner()`.** In PyFlink,
  calling it after returns a strategy without the Python assigner. Flink then
  silently uses Kafka record timestamps (wall clock) as event time.
- **Use `math.fsum`, not `sum()`, for float features.** Python 3.12 changed
  `sum()` of floats, so training (3.12) and the Flink image (3.10) disagreed in
  the last digit of `amt_mean_7d`.
- **`flink run` in the submit container ignores `FLINK_PROPERTIES`,** because
  the container overrides Flink's entrypoint. Pass `-p 2` explicitly.
- **PyFlink has no aarch64 wheels.** On Apple Silicon the image compiles
  `pemja`, which needs a full JDK and a C toolchain. The image is about 3.5 GB.

## Results (2026-12-18, MacBook, Colima VM with 4 CPUs / 8 GB)

`data/sample.csv` (30k synthetic Sparkov-shaped transactions) plus about 4k
injected attacks, parallelism 2:

| Check | Result |
|---|---|
| Offline/online parity, cards | 500/500 (100%) |
| Offline/online parity, merchants | 60/60 (100%) |
| TaskManager killed mid-replay (1,000 TPS) | restored from checkpoint 5, parity still 100% |
| `features` topic after the kill, read-committed | 68,014 messages, 0 duplicates (12,896 aborted records hidden) |
| Scorer on Flink features, 3,000 TPS | 34,007 transactions → 34,007 unique decisions, 0 degraded |
| Decision latency on the shared 4-CPU VM | about 40% under 60 ms, 64% under 150 ms (worse than with the Python worker; not tuned yet) |
