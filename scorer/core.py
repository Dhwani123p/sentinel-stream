"""Scoring logic independent of Kafka/HTTP: features -> rules -> model -> policy."""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from featurelib.config import load_feature_config
from featurelib.request import request_features
from scorer.model import Model
from scorer.rules import SEVERITY, RulesEngine


@dataclass
class Policy:
    t_review: float
    t_block: float

    def action(self, score: float) -> str:
        if score >= self.t_block:
            return "BLOCK"
        if score >= self.t_review:
            return "REVIEW"
        return "APPROVE"

    @classmethod
    def load(cls, rules: RulesEngine, thresholds_file: str | None = None) -> Policy:
        if thresholds_file and Path(thresholds_file).exists():
            t = json.loads(Path(thresholds_file).read_text())
            return cls(float(t["t_review"]), float(t["t_block"]))
        return cls(float(rules.policy.get("t_review", 0.5)),
                   float(rules.policy.get("t_block", 0.9)))


def most_severe(*actions: str) -> str:
    return max(actions, key=SEVERITY.__getitem__)


class Scorer:
    def __init__(self, rules: RulesEngine, policy: Policy, champion: Model,
                 challenger: Model | None = None) -> None:
        self.cfg = load_feature_config()
        self.rules = rules
        self.policy = policy
        self.champion = champion
        self.challenger = challenger

    def score_batch(
        self,
        txns: list[dict[str, Any]],
        snapshots: list[tuple[dict[str, Any] | None, dict[str, Any] | None]] | None,
    ) -> list[dict[str, Any]]:
        """`snapshots=None` means the feature store is unavailable: features fall
        back to "no history" values and decisions are flagged degraded."""
        degraded = snapshots is None
        snaps = snapshots or [(None, None)] * len(txns)
        feats = [request_features(t, c, m, self.cfg) for t, (c, m) in zip(txns, snaps, strict=True)]

        def rows(model: Model) -> list[list[float]]:
            return [[f[n] for n in model.feature_names] for f in feats]

        scores = self.champion.predict(rows(self.champion))
        ch_scores: list[float | None] = (
            list(self.challenger.predict(rows(self.challenger))) if self.challenger
            else [None] * len(txns)
        )
        now = int(time.time() * 1000)
        out = []
        for t, (card, _), f, s, cs in zip(txns, snaps, feats, scores, ch_scores, strict=True):
            fired, rule_action = self.rules.evaluate(f)
            action = most_severe(rule_action, self.policy.action(s))
            # Spec §5.8: decision time minus the last feature update for the card.
            staleness = 0
            if card is not None and card.get("updated_ms"):
                staleness = max(0, now - int(card["updated_ms"]))
            out.append({
                "trans_num": t["trans_num"],
                "card_id": t["card_id"],
                "score": float(s),
                "challenger_score": cs,
                "action": action,
                "rules_fired": fired,
                "model_version": self.champion.version,
                "feature_staleness_ms": staleness,
                "decision_time": now,
                "degraded": degraded,
            })
        return out
