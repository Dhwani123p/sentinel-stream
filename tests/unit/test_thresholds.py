from __future__ import annotations

import random

import pytest

pytest.importorskip("sklearn")

from training.train import pick_thresholds, threshold_report  # noqa: E402


def _data(n: int = 20_000, fraud_rate: float = 0.005, seed: int = 0) -> tuple[list, list]:
    rng = random.Random(seed)
    y, s = [], []
    for _ in range(n):
        f = rng.random() < fraud_rate
        y.append(int(f))
        # Fraud scores high, legit mostly near zero with a thin tail.
        s.append(rng.uniform(0.5, 1.0) if f else rng.random() ** 60)
    return y, s


def test_review_volume_tracks_fraud_not_cap() -> None:
    y, s = _data()
    th = pick_thresholds(y, s)
    rep = threshold_report(y, s, th)
    assert rep["flagged_rate"] < 0.02  # well under the cap
    assert rep["flagged_precision"] >= 0.5
    assert th["t_block"] >= th["t_review"]


def test_cap_binds_when_precision_target_is_loose() -> None:
    y, s = _data()
    th = pick_thresholds(y, s, review_min_precision=0.0, max_review_rate=0.01)
    assert threshold_report(y, s, th)["flagged_rate"] <= 0.0101
