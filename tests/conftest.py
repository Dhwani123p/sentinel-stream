from __future__ import annotations

import csv
import random
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

SPARKOV_COLS = ["", "trans_date_trans_time", "cc_num", "merchant", "category", "amt", "first",
                "last", "gender", "street", "city", "state", "zip", "lat", "long", "city_pop",
                "job", "dob", "trans_num", "unix_time", "merch_lat", "merch_long", "is_fraud"]
CATS = ["grocery_pos", "gas_transport", "shopping_net", "food_dining", "misc_net", "travel"]


def synthetic_rows(n_cards: int = 20, n_txns: int = 2000, seed: int = 0) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    homes = {f"4{i:015d}": (rng.uniform(30, 45), rng.uniform(-120, -75)) for i in range(n_cards)}
    t0 = datetime(2020, 6, 1, tzinfo=UTC).timestamp()
    rows = []
    for i in range(n_txns):
        card = rng.choice(list(homes))
        lat, lon = homes[card]
        ts = t0 + rng.uniform(0, 14 * 86400)
        rows.append({
            "": i,
            "trans_date_trans_time":
                datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%d %H:%M:%S"),
            "cc_num": card, "merchant": f"fraud_Merchant {rng.randint(1, 60)}",
            "category": rng.choice(CATS), "amt": round(rng.lognormvariate(3.5, 1.0), 2),
            "first": "A", "last": "B", "gender": "F", "street": "x", "city": "c", "state": "s",
            "zip": "00000", "lat": lat, "long": lon, "city_pop": 1000, "job": "j",
            "dob": "1980-05-17", "trans_num": f"t{i:06d}", "unix_time": int(ts),
            "merch_lat": lat + rng.uniform(-1, 1), "merch_long": lon + rng.uniform(-1, 1),
            "is_fraud": 1 if rng.random() < 0.01 else 0,
        })
    return rows


@pytest.fixture
def sparkov_csv(tmp_path: Path) -> Path:
    p = tmp_path / "fraudTest.csv"
    with open(p, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=SPARKOV_COLS)
        w.writeheader()
        w.writerows(synthetic_rows())
    return p


@pytest.fixture
def txns(sparkov_csv: Path) -> list[dict[str, Any]]:
    from generator.source import read_transactions

    return [t for t, _ in read_transactions([sparkov_csv])]
