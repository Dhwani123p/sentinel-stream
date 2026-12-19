"""Per-event logic of the Flink feature job, free of PyFlink imports so it can be
unit-tested locally. Keyed state is stored as a JSON string."""

from __future__ import annotations

import json
from typing import Any

from featurelib.config import FeatureConfig, load_feature_config
from featurelib.state import CardState, MerchantState


def fold_card(state_json: str | None, txn: dict[str, Any],
              cfg: FeatureConfig | None = None) -> tuple[str, dict[str, Any]]:
    """Fold one transaction into a card's state; return (new state, snapshot)."""
    cfg = cfg or load_feature_config()
    s = CardState.from_state(json.loads(state_json), cfg) if state_json else CardState(cfg)
    s.update(txn)
    snap = s.snapshot()
    assert snap is not None
    return json.dumps(s.to_state(), separators=(",", ":")), snap


def fold_merchant(state_json: str | None, txn: dict[str, Any],
                  cfg: FeatureConfig | None = None) -> tuple[str, dict[str, Any]]:
    cfg = cfg or load_feature_config()
    s = MerchantState.from_state(json.loads(state_json), cfg) if state_json else MerchantState(cfg)
    s.update(txn)
    snap = s.snapshot()
    assert snap is not None
    return json.dumps(s.to_state(), separators=(",", ":")), snap


def feature_record(kind: str, key: str, trans_num: str, snap: dict[str, Any]) -> str:
    """Message for the `features` topic (audit and replay)."""
    return json.dumps({"kind": kind, "key": key, "trans_num": trans_num, "snapshot": snap},
                      separators=(",", ":"))
