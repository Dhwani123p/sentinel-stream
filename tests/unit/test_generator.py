from __future__ import annotations

import io
import json
from collections import Counter
from pathlib import Path

from featurelib import FeatureEngine
from featurelib.schema import validate
from generator.__main__ import main as gen_main
from generator.replay import ReplayConfig, replay
from generator.source import read_transactions


def _run(csv: Path, inject: tuple[str, ...], seed: int = 42) -> list:
    return list(replay(read_transactions([csv]),
                       ReplayConfig(inject=inject, inject_every_ms=60 * 60_000, seed=seed)))


def test_events_are_in_event_time_order_and_valid(sparkov_csv: Path) -> None:
    events = _run(sparkov_csv, ("card_testing", "account_takeover", "impossible_travel",
                                "merchant_compromise"))
    times = [t for t, _ in events]
    assert times == sorted(times)
    for _, (topic, key, value) in events:
        if topic == "transactions":
            validate(value, "transaction")
            assert key == value["card_id"]
        else:
            validate(value, "label")
            assert key == value["trans_num"]


def test_injected_attacks_present_and_labelled(sparkov_csv: Path) -> None:
    events = _run(sparkov_csv, ("card_testing", "impossible_travel", "merchant_compromise"))
    txns = [v for _, (topic, _, v) in events if topic == "transactions"]
    patterns = Counter(t["injected_pattern"] for t in txns if t["injected_pattern"])
    assert patterns["card_testing"] > 0 and patterns["merchant_compromise"] > 0
    labelled = {v["trans_num"] for _, (topic, _, v) in events if topic == "labels"}
    injected = {t["trans_num"] for t in txns if t["injected_pattern"]}
    assert injected <= labelled


def test_injected_impossible_travel_trips_feature(sparkov_csv: Path) -> None:
    events = _run(sparkov_csv, ("impossible_travel",))
    eng = FeatureEngine()
    hits = []
    for _, (topic, _, v) in events:
        if topic != "transactions":
            continue
        f = eng.features_then_update(v)
        if v["injected_pattern"] == "impossible_travel":
            hits.append(f["implied_speed_kmh"])
    assert hits and min(hits) > 900


def test_deterministic_with_seed(sparkov_csv: Path) -> None:
    a = _run(sparkov_csv, ("card_testing",), seed=1)
    b = _run(sparkov_csv, ("card_testing",), seed=1)
    assert a == b


def test_cli_dry_run(sparkov_csv: Path, capsys) -> None:  # type: ignore[no-untyped-def]
    gen_main(["--data", str(sparkov_csv), "--dry-run", "--limit", "5"])
    lines = [json.loads(x) for x in io.StringIO(capsys.readouterr().out)]
    assert sum(1 for x in lines if x["topic"] == "transactions") == 5
    assert all(x["value"]["ingest_time"] > 0 for x in lines if x["topic"] == "transactions")
