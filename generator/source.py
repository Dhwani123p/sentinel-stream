"""Reads the Sparkov CSVs and maps rows to the Transaction contract."""

from __future__ import annotations

import csv
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

UTC = timezone.utc

def parse_time_ms(s: str) -> int:
    # trans_date_trans_time is naive local time; we treat it as UTC everywhere
    # (offline and online) so hour_of_day is consistent on both sides.
    dt = datetime.strptime(s, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    return int(dt.timestamp() * 1000)


def row_to_txn(row: dict[str, str]) -> tuple[dict[str, Any], bool]:
    merchant = row["merchant"]
    if merchant.startswith("fraud_"):  # every Sparkov merchant has this prefix
        merchant = merchant[len("fraud_"):]
    txn = {
        "trans_num": row["trans_num"],
        "card_id": row["cc_num"],
        "merchant": merchant,
        "category": row["category"],
        "amount": float(row["amt"]),
        "lat": float(row["lat"]),
        "lon": float(row["long"]),
        "merch_lat": float(row["merch_lat"]),
        "merch_lon": float(row["merch_long"]),
        "event_time": parse_time_ms(row["trans_date_trans_time"]),
        "ingest_time": 0,
        "injected_pattern": None,
        "dob": row.get("dob") or None,
    }
    return txn, row["is_fraud"].strip() == "1"


def read_transactions(paths: list[Path]) -> list[tuple[dict[str, Any], bool]]:
    """Load all rows, sorted by (event_time, trans_num). ~1.85M rows fits in RAM."""
    out: list[tuple[dict[str, Any], bool]] = []
    for p in paths:
        with open(p, newline="") as fh:
            out.extend(row_to_txn(r) for r in csv.DictReader(fh))
    out.sort(key=lambda x: (x[0]["event_time"], x[0]["trans_num"]))
    return out


def iter_transactions(paths: list[Path]) -> Iterator[tuple[dict[str, Any], bool]]:
    yield from read_transactions(paths)
