"""The Flink job keeps state as JSON and folds one event at a time. These tests
show that this produces the same snapshots as the in-memory engine the offline
pipeline uses, including across a simulated checkpoint restore."""

from __future__ import annotations

import json
from typing import Any

from featurelib import FeatureEngine
from flink_jobs.logic import fold_card, fold_merchant


def _replay_flink(txns: list[dict[str, Any]], restore_every: int = 0
                  ) -> tuple[dict[str, dict], dict[str, dict]]:
    card_state: dict[str, str] = {}
    merch_state: dict[str, str] = {}
    card_snaps: dict[str, dict] = {}
    merch_snaps: dict[str, dict] = {}
    for i, t in enumerate(txns):
        card_state[t["card_id"]], card_snaps[t["trans_num"]] = fold_card(
            card_state.get(t["card_id"]), t)
        merch_state[t["merchant"]], merch_snaps[t["trans_num"]] = fold_merchant(
            merch_state.get(t["merchant"]), t)
        if restore_every and i % restore_every == 0:
            # Simulate checkpoint + restore: state goes through serialisation.
            card_state = json.loads(json.dumps(card_state))
            merch_state = json.loads(json.dumps(merch_state))
    return card_snaps, merch_snaps


def test_json_state_matches_in_memory_engine(txns: list[dict[str, Any]]) -> None:
    ordered = sorted(txns, key=lambda t: (t["event_time"], t["trans_num"]))
    card_snaps, merch_snaps = _replay_flink(ordered, restore_every=97)
    eng = FeatureEngine()
    for t in ordered:
        c, m = eng.update(t)
        assert card_snaps[t["trans_num"]] == c
        assert merch_snaps[t["trans_num"]] == m


def test_merchant_state_is_arrival_order_independent(txns: list[dict[str, Any]]) -> None:
    """Merchant events reach the stream job from every partition, out of event
    order. Shuffle the whole stream: each merchant's final snapshot must still
    equal the event-time-ordered result."""
    import random

    ordered = sorted(txns, key=lambda t: (t["event_time"], t["trans_num"]))
    shuffled = ordered[:]
    random.Random(3).shuffle(shuffled)
    _, by_order = _replay_flink(ordered)
    _, by_shuffle = _replay_flink(shuffled)
    last_in_order = {t["merchant"]: t["trans_num"] for t in ordered}
    last_shuffled = {t["merchant"]: t["trans_num"] for t in shuffled}
    for m in last_in_order:
        assert by_order[last_in_order[m]] == by_shuffle[last_shuffled[m]], m


def test_state_is_compact(txns: list[dict[str, Any]]) -> None:
    state, _ = fold_card(None, txns[0])
    for t in [x for x in txns if x["card_id"] == txns[0]["card_id"]][1:]:
        state, _ = fold_card(state, t)
    assert len(state) < 20_000  # 7 days of one card's history
