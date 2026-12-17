from __future__ import annotations

import json
import math
import random
from collections import defaultdict
from typing import Any

import pytest

from featurelib import FeatureEngine, compute_offline, features_equal, load_feature_config
from featurelib.request import request_features
from stream.feature_store import pick_snapshot

CFG = load_feature_config()


def tx(i: int, t_ms: int, card: str = "c1", merchant: str = "m1", amount: float = 10.0,
       lat: float = 40.0, lon: float = -74.0, category: str = "grocery_pos") -> dict[str, Any]:
    return {"trans_num": f"t{i}", "card_id": card, "merchant": merchant, "category": category,
            "amount": amount, "lat": 40.0, "lon": -74.0, "merch_lat": lat, "merch_lon": lon,
            "event_time": t_ms, "ingest_time": 0, "injected_pattern": None,
            "dob": "1990-01-01"}


def test_feature_names_match_config() -> None:
    f = request_features(tx(0, 0), None, None)
    assert list(f) == CFG.names


def test_first_transaction_defaults() -> None:
    f = request_features(tx(0, 1_600_000_000_000), None, None)
    assert f["txn_count_1m"] == 0 and f["category_is_new_for_card"] == 1
    assert math.isnan(f["km_from_last_txn"]) and f["amt_zscore"] == 0


def test_velocity_counts_use_previous_snapshot() -> None:
    eng = FeatureEngine()
    base = 1_600_000_000_000
    feats = [eng.features_then_update(tx(i, base + i * 5_000)) for i in range(15)]
    # 15th txn at +70s: previous 14 txns span 65s; as of txn 13 (+65s) the
    # 1-minute window (5s..65s] holds 12 txns.
    assert feats[-1]["txn_count_1m"] == 12
    assert feats[-1]["txn_count_10m"] == 14
    assert feats[-1]["secs_since_last_txn"] == 5
    assert feats[-1]["distinct_merchants_1h"] == 1


def test_impossible_travel_speed() -> None:
    eng = FeatureEngine()
    eng.features_then_update(tx(0, 0, lat=40.7, lon=-74.0))       # New York
    f = eng.features_then_update(tx(1, 3_600_000, lat=34.05, lon=-118.24))  # LA, 1h later
    assert 3900 < f["km_from_last_txn"] < 4000
    assert f["implied_speed_kmh"] > 900


def test_zscore_and_new_category() -> None:
    eng = FeatureEngine()
    for i, a in enumerate([10, 12, 11, 9, 10]):
        eng.features_then_update(tx(i, i * 60_000, amount=a))
    f = eng.features_then_update(tx(9, 400_000, amount=500, category="travel"))
    assert f["amt_zscore"] > 50 and f["category_is_new_for_card"] == 1


def test_merchant_distinct_cards() -> None:
    eng = FeatureEngine()
    for i in range(20):
        eng.features_then_update(tx(i, i * 10_000, card=f"c{i}", merchant="hot"))
    f = eng.features_then_update(tx(99, 200_000, card="cx", merchant="hot"))
    assert f["merchant_distinct_cards_10m"] == 20


def _online_replay(txns: list[dict[str, Any]], worker_ahead: bool) -> dict[str, dict]:
    """Simulates feature worker + Redis + scorer. If `worker_ahead`, the worker
    processes each txn before the scorer reads it, so the scorer must fall back
    to the `prev` snapshot."""
    redis: dict[str, dict[str, str]] = defaultdict(dict)

    def put(key: str, snap: dict[str, Any]) -> None:
        h = redis[key]
        if "cur" in h:
            h["prev"] = h["cur"]
        h["cur"] = json.dumps(snap)

    def get(key: str, trans_num: str) -> dict[str, Any] | None:
        h = redis.get(key, {})
        return pick_snapshot(h.get("cur"), h.get("prev"), trans_num)

    eng = FeatureEngine()
    out = {}
    for t in txns:  # global event order keeps merchant order identical too
        if worker_ahead:
            c, m = eng.update(t)
            put("c:" + t["card_id"], c)
            put("m:" + t["merchant"], m)
        cs, ms = get("c:" + t["card_id"], t["trans_num"]), get("m:" + t["merchant"], t["trans_num"])
        out[t["trans_num"]] = request_features(t, cs, ms)
        if not worker_ahead:
            c, m = eng.update(t)
            put("c:" + t["card_id"], c)
            put("m:" + t["merchant"], m)
    return out


@pytest.mark.parametrize("worker_ahead", [False, True])
def test_offline_online_parity(txns: list[dict[str, Any]], worker_ahead: bool) -> None:
    offline = {t["trans_num"]: f for t, f in compute_offline(txns)}
    online = _online_replay(sorted(txns, key=lambda t: (t["event_time"], t["trans_num"])),
                            worker_ahead)
    mismatches = [k for k in offline if not features_equal(offline[k], online[k])]
    assert not mismatches, mismatches[:5]


def test_card_features_independent_of_cross_card_interleaving(
        txns: list[dict[str, Any]]) -> None:
    """Kafka only orders within a card's partition; card features must not
    depend on how different cards interleave."""
    ordered = sorted(txns, key=lambda t: (t["event_time"], t["trans_num"]))
    by_card: dict[str, list] = defaultdict(list)
    for t in ordered:
        by_card[t["card_id"]].append(t)
    rng = random.Random(7)
    queues = [list(v) for v in by_card.values()]
    shuffled = []
    while queues:
        q = rng.choice(queues)
        shuffled.append(q.pop(0))
        if not q:
            queues.remove(q)
    card_feats = [n for n in CFG.names if n not in
                  ("merchant_txn_count_10m", "merchant_distinct_cards_10m")]
    a = {t["trans_num"]: f for t, f in compute_offline(ordered)}
    eng = FeatureEngine()
    b = {t["trans_num"]: eng.features_then_update(t) for t in shuffled}
    for k in a:
        assert features_equal({n: a[k][n] for n in card_feats}, {n: b[k][n] for n in card_feats})
