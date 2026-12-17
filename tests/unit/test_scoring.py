from __future__ import annotations

import pytest

from featurelib import FeatureEngine, load_feature_config
from featurelib.schema import ValidationError, validate
from scorer.core import Policy, Scorer
from scorer.model import NullModel
from scorer.rules import RulesEngine
from tests.unit.test_features import tx

NAN = float("nan")


def test_rules_load_and_reference_known_features() -> None:
    eng = RulesEngine.from_yaml()
    assert eng.rules
    assert eng.referenced_features() <= set(load_feature_config().names)


def test_nan_never_fires() -> None:
    eng = RulesEngine.from_yaml()
    fired, action = eng.evaluate({"implied_speed_kmh": NAN, "km_from_last_txn": NAN})
    assert fired == [] and action == "APPROVE"


def test_most_severe_rule_wins() -> None:
    eng = RulesEngine.from_yaml()
    fired, action = eng.evaluate({"txn_count_1m": 12, "txn_count_10m": 12, "amount": 5})
    assert {"card_testing_burst", "card_testing_velocity"} <= set(fired)
    assert action == "BLOCK"


def test_policy_thresholds() -> None:
    p = Policy(t_review=0.5, t_block=0.9)
    assert [p.action(s) for s in (0.1, 0.5, 0.95)] == ["APPROVE", "REVIEW", "BLOCK"]


def _scorer() -> Scorer:
    rules = RulesEngine.from_yaml()
    return Scorer(rules, Policy(0.5, 0.9), NullModel(load_feature_config().names))


def test_card_testing_burst_is_blocked() -> None:
    eng = FeatureEngine()
    for i in range(10):
        eng.update(tx(i, i * 3_000, amount=5))
    t = tx(10, 30_000, amount=3)
    snaps = [(eng.cards["c1"].snapshot(), eng.merchants["m1"].snapshot())]
    d = _scorer().score_batch([t], snaps)[0]
    assert d["action"] == "BLOCK" and "card_testing_burst" in d["rules_fired"]
    validate(d, "decision")


def test_degraded_mode_when_store_down() -> None:
    d = _scorer().score_batch([tx(0, 0)], None)[0]
    assert d["degraded"] is True and d["action"] == "APPROVE"


def test_validation_rejects_bad_transaction() -> None:
    bad = tx(0, 0)
    bad["amount"] = "lots"
    with pytest.raises(ValidationError):
        validate(bad, "transaction")
    del bad["amount"]
    with pytest.raises(ValidationError):
        validate(bad, "transaction")
    validate(tx(0, 0), "transaction")
