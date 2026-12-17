"""YAML-configured hard rules (config/rules.yaml)."""

from __future__ import annotations

import math
import operator
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from featurelib.config import CONFIG_DIR

OPS: dict[str, Callable[[float, float], bool]] = {
    ">": operator.gt, ">=": operator.ge, "<": operator.lt,
    "<=": operator.le, "==": operator.eq, "!=": operator.ne,
}
SEVERITY = {"APPROVE": 0, "REVIEW": 1, "BLOCK": 2}


@dataclass(frozen=True)
class Condition:
    feature: str
    op: str
    value: float

    def holds(self, features: dict[str, float]) -> bool:
        v = features.get(self.feature)
        if v is None or (isinstance(v, float) and math.isnan(v)):
            return False
        return OPS[self.op](v, self.value)


@dataclass(frozen=True)
class Rule:
    name: str
    action: str
    when: tuple[Condition, ...]

    def fires(self, features: dict[str, float]) -> bool:
        return all(c.holds(features) for c in self.when)


class RulesEngine:
    def __init__(self, rules: list[Rule], policy: dict[str, float]) -> None:
        self.rules = rules
        self.policy = policy

    @classmethod
    def from_yaml(cls, path: str | Path | None = None) -> RulesEngine:
        raw = yaml.safe_load(Path(path or CONFIG_DIR / "rules.yaml").read_text())
        rules = []
        for r in raw.get("rules", []):
            if r["action"] not in SEVERITY:
                raise ValueError(f"rule {r['name']}: bad action {r['action']}")
            conds = []
            for c in r["when"]:
                if c["op"] not in OPS:
                    raise ValueError(f"rule {r['name']}: bad op {c['op']}")
                conds.append(Condition(c["feature"], c["op"], float(c["value"])))
            rules.append(Rule(r["name"], r["action"], tuple(conds)))
        return cls(rules, dict(raw.get("policy", {})))

    def evaluate(self, features: dict[str, float]) -> tuple[list[str], str]:
        fired = [r for r in self.rules if r.fires(features)]
        action = max((r.action for r in fired), key=SEVERITY.__getitem__, default="APPROVE")
        return [r.name for r in fired], action

    def referenced_features(self) -> set[str]:
        return {c.feature for r in self.rules for c in r.when}


def describe(engine: RulesEngine) -> list[dict[str, Any]]:
    return [{"name": r.name, "action": r.action,
             "when": [f"{c.feature} {c.op} {c.value:g}" for c in r.when]} for r in engine.rules]
