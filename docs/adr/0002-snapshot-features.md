# ADR 0002: Serve features as "previous-transaction snapshots" plus request-time features

**Status:** accepted · 2026-12-17

## Context

The spec has the scorer read a transaction from Kafka and fetch that card's features
from Redis, while a separate stream job (Flink) writes them. Those two consumers
race. Sometimes the stream job has already folded the current transaction into
the card's state when the scorer reads, and sometimes it hasn't. If training
used "features including the current transaction", serving would randomly see
either version. That is training/serving skew, and it breaks goal G5.

## Decision

1. **State features** (velocity counts, sums, 7-day mean/std, distinct merchants,
   merchant counts) are defined as aggregates **as of the key's previous
   transaction, inclusive**. The stream job stores them as a JSON *snapshot*.
2. **Request features** (`secs_since_last_txn`, `km_from_last_txn`,
   `implied_speed_kmh`, `km_from_home`, `amt_zscore`, `category_is_new_for_card`)
   are computed at scoring time from the snapshot plus the current transaction.
3. Redis keeps two snapshots per key: `cur` and `prev`. If `cur.last_trans_num`
   equals the transaction being scored, the scorer uses `prev`, so the race
   always resolves to the same answer.
4. Offline features replay the exact same `featurelib` code
   (`FeatureEngine.features_then_update`), so offline and online match by
   construction whenever the snapshot is fresh. `tests/unit/test_features.py`
   asserts this for both race outcomes.

## Consequences

- Velocity windows are anchored at the previous transaction's time rather than
  the current one. A card-testing burst of N transactions shows `N-1` at the
  Nth transaction. The rule thresholds account for that.
- Remaining skew comes only from **staleness**, when the stream job is more than one
  transaction behind on a card. It's measured as `feature_staleness_ms` and
  reported.
- Merchant features need events grouped by merchant, but `transactions` is
  partitioned by card. The Python worker is correct only as a single instance.
  The Flink job re-keys by merchant (`keyBy(merchant)`), so a merchant's events
  arrive from every partition out of event order. `MerchantState` is therefore
  order-insensitive: window counts are commutative, so it keeps events sorted
  and anchors the window at the newest event seen (2026-12-18).
