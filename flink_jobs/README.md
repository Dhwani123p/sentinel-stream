# Flink feature engine (week 3)

Not built yet. Until it lands, `stream/feature_worker.py` fills the same role
with the same Redis contract (see `docs/adr/0002-snapshot-features.md`).

Plan:
- PyFlink DataStream job: `keyBy(card_id)` → `KeyedProcessFunction` holding
  `featurelib.state.CardState` in `ValueState` (pickled); a second branch
  `keyBy(merchant)` for `MerchantState`.
- Sink: Redis via the same Lua `cur`/`prev` rotation in `stream/feature_store.py`,
  plus a Kafka sink to `features` (exactly-once / two-phase commit).
- Event time, 30 s bounded out-of-orderness, late events go to a side output and are counted.
- Checkpoints every 10 s to MinIO.
- Parity test: replay `data/sample.csv` through Flink and compare Redis snapshots
  with `featurelib.compute_offline`.
