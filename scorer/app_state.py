from __future__ import annotations

import os

from featurelib.config import load_feature_config
from scorer.core import Policy, Scorer
from scorer.model import load_model
from scorer.rules import RulesEngine


def build_scorer() -> Scorer:
    names = load_feature_config().names
    rules = RulesEngine.from_yaml(os.environ.get("RULES_FILE"))
    champion = load_model(os.environ.get("CHAMPION_MODEL_DIR", "artifacts/champion"), names)
    ch_dir = os.environ.get("CHALLENGER_MODEL_DIR", "artifacts/challenger")
    challenger = load_model(ch_dir, names) if os.path.exists(ch_dir) else None
    policy = Policy.load(rules, os.environ.get("THRESHOLDS_FILE", "artifacts/thresholds.json"))
    return Scorer(rules, policy, champion, challenger)
