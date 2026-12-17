"""Offline features: replay the dataset through the same featurelib code the
online path uses and write one row per transaction to Parquet.

    python -m training.build_features --data data/fraudTrain.csv data/fraudTest.csv \
        --out data/features.parquet

Single-process replay (~1.85M rows takes a few minutes). The Spark version
(week 3) runs the same CardState/MerchantState per key via applyInPandas.
"""

from __future__ import annotations

import argparse
from pathlib import Path


def main(argv: list[str] | None = None) -> None:
    import pandas as pd

    from featurelib.config import load_feature_config
    from featurelib.engine import FeatureEngine
    from generator.source import read_transactions

    ap = argparse.ArgumentParser()
    ap.add_argument("--data", nargs="+", type=Path, required=True)
    ap.add_argument("--out", type=Path, default=Path("data/features.parquet"))
    args = ap.parse_args(argv)

    cfg = load_feature_config()
    engine = FeatureEngine(cfg)
    rows = []
    for txn, is_fraud in read_transactions(args.data):  # already event-time sorted
        f = engine.features_then_update(txn)
        f["trans_num"] = txn["trans_num"]
        f["card_id"] = txn["card_id"]
        f["event_time"] = txn["event_time"]
        f["is_fraud"] = int(is_fraud)
        rows.append(f)
    df = pd.DataFrame(rows)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(args.out, index=False)
    print(f"wrote {len(df):,} rows, fraud rate {df.is_fraud.mean():.4%} -> {args.out}")


if __name__ == "__main__":
    main()
