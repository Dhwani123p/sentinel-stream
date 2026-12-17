"""Keyed feature engine shared by the offline pipeline and the online worker."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Any

from featurelib.config import FeatureConfig, load_feature_config
from featurelib.request import request_features
from featurelib.state import CardState, MerchantState


class FeatureEngine:
    def __init__(self, cfg: FeatureConfig | None = None) -> None:
        self.cfg = cfg or load_feature_config()
        self.cards: dict[str, CardState] = {}
        self.merchants: dict[str, MerchantState] = {}

    def _card(self, k: str) -> CardState:
        s = self.cards.get(k)
        if s is None:
            s = self.cards[k] = CardState(self.cfg)
        return s

    def _merchant(self, k: str) -> MerchantState:
        s = self.merchants.get(k)
        if s is None:
            s = self.merchants[k] = MerchantState(self.cfg)
        return s

    def features_then_update(self, txn: dict[str, Any]) -> dict[str, float]:
        """Offline path: features from pre-txn snapshots, then fold txn into state."""
        cs, ms = self._card(txn["card_id"]), self._merchant(txn["merchant"])
        feats = request_features(txn, cs.snapshot(), ms.snapshot(), self.cfg)
        cs.update(txn)
        ms.update(txn)
        return feats

    def update(self, txn: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        """Online path: fold txn into state and return the new (card, merchant)
        snapshots to publish to the online store."""
        cs, ms = self._card(txn["card_id"]), self._merchant(txn["merchant"])
        cs.update(txn)
        ms.update(txn)
        return cs.snapshot() or {}, ms.snapshot() or {}


def sort_key(txn: dict[str, Any]) -> tuple[int, str]:
    return int(txn["event_time"]), txn["trans_num"]


def compute_offline(
    txns: Iterable[dict[str, Any]], cfg: FeatureConfig | None = None
) -> Iterator[tuple[dict[str, Any], dict[str, float]]]:
    """Replay transactions in event-time order and yield (txn, features)."""
    engine = FeatureEngine(cfg)
    for txn in sorted(txns, key=sort_key):
        yield txn, engine.features_then_update(txn)
