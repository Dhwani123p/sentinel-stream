# sentinel-stream

Real-time card-fraud scoring: Kafka (3 brokers, RF=3), stateful streaming features,
Redis online store, rules + ONNX model scoring, idempotent decision sink.

## Status

| Area | State |
|---|---|
| Avro contracts (`schemas/`), feature catalogue (`config/features.yaml`), rules (`config/rules.yaml`) | done |
| Shared feature library (`featurelib/`), one implementation for offline and online | done, parity-tested |
| `txn-generator` with 4 attack injectors and delayed chargeback labels | done |
| Kafka 3-broker KRaft cluster, topic init, Redis, Postgres (`docker-compose.yml`) | done, smoke-tested |
| Python feature worker (stands in for Flink) | done |
| Scorer consumer (batching, DLQ, degraded mode, champion/challenger hooks) + FastAPI | done |
| Decision sink → Postgres, idempotent on `trans_num` | done |
| Offline features + training (LR, LightGBM, ablation, thresholds, ONNX) | written, **not yet run on the real dataset** |
| Flink job, Schema Registry wiring, MinIO/MLflow, Grafana dashboards, chaos suite, load tests | not started |

## Quick start

```bash
make setup        # uv, Python 3.12, all extras
make test         # unit + parity tests
docker compose up -d   # Kafka x3, Redis, Postgres (Postgres on host port 5433)
```

Run the pipeline from the host:

```bash
uv run python -m stream.feature_worker &
uv run python -m scorer.service &
uv run python -m sink.decision_sink &
uv run python -m generator --data data/fraudTest.csv --rate 3000 \
    --inject card_testing,account_takeover,impossible_travel,merchant_compromise
```

Dataset: download "Credit Card Transactions Fraud Detection Dataset" (Sparkov) from
Kaggle into `data/` (`fraudTrain.csv`, `fraudTest.csv`).

**Docker memory:** the full stack needs Docker Desktop set to at least 8 GB. With
about 2 GB, a broker gets OOM-killed. `KAFKA_HEAP_OPTS="-Xms320m -Xmx320m"` lets
the core stack run in a small VM.

## Design notes

- Features are served as *previous-transaction snapshots* plus request-time
  features, so training and serving cannot drift apart. See
  [ADR 0002](docs/adr/0002-snapshot-features.md).
- Scorer: consume a batch → one pipelined Redis round trip → score → produce
  decisions → wait for acks → commit. That gives at-least-once delivery. The sink's
  `ON CONFLICT (trans_num) DO NOTHING` turns it into effectively-once.
- Redis down → decisions are made with rules and stateless features and flagged `degraded`.

## First smoke test (2026-12-17, not a benchmark)

MacBook, 10 cores / 16 GB, Docker VM with 1.9 GB. Synthetic Sparkov-shaped data:
30k base transactions plus about 4k injected. One scorer, generator at 3,000 TPS.

- 34,007 transactions in → 34,007 unique decisions in Postgres. None lost, none duplicated.
- An earlier run lost broker 3 to OOM mid-stream and still reconciled exactly.
- Latency (ingest → decision produced), after switching to async commit:
  p50 roughly 60–70 ms, about 70% under 100 ms. The p99 is well over the 150 ms target.
  Latency work is planned for week 6.
