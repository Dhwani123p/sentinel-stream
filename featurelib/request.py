"""Turns (current transaction, card snapshot, merchant snapshot) into the model's
feature vector. Pure function: used unchanged offline and online."""

from __future__ import annotations

import math
from datetime import date, datetime, timezone
from typing import Any

from featurelib.config import FeatureConfig, load_feature_config
from featurelib.geo import haversine_km

UTC = timezone.utc
NAN = float("nan")


def _age_years(dob: str | None, event_ms: int) -> float:
    if not dob:
        return NAN
    try:
        born = date.fromisoformat(dob[:10])
    except ValueError:
        return NAN
    at = datetime.fromtimestamp(event_ms / 1000, tz=UTC).date()
    return round((at - born).days / 365.25, 4)


def stateless_features(txn: dict[str, Any], cfg: FeatureConfig) -> dict[str, float]:
    hour = datetime.fromtimestamp(int(txn["event_time"]) / 1000, tz=UTC).hour
    return {
        "amount": float(txn["amount"]),
        "category_idx": float(cfg.category_idx(txn["category"])),
        "hour_of_day": float(hour),
        "is_night": 1.0 if hour in cfg.night_hours else 0.0,
        "age_at_txn": _age_years(txn.get("dob"), int(txn["event_time"])),
    }


def _num(v: Any) -> float:
    return NAN if v is None else float(v)


def request_features(
    txn: dict[str, Any],
    card: dict[str, Any] | None,
    merchant: dict[str, Any] | None,
    cfg: FeatureConfig | None = None,
) -> dict[str, float]:
    """All features for `txn`. `card`/`merchant` are snapshots as of the key's
    previous transaction, or None if the key has no history."""
    cfg = cfg or load_feature_config()
    f: dict[str, float] = {}
    t = int(txn["event_time"])
    amt = float(txn["amount"])
    lat, lon = float(txn["merch_lat"]), float(txn["merch_lon"])

    if card:
        for k in (
            "txn_count_1m", "txn_count_10m", "txn_count_1h", "txn_count_24h",
            "amt_sum_1h", "amt_sum_24h", "amt_mean_7d", "amt_std_7d",
            "distinct_merchants_1h",
        ):
            f[k] = _num(card.get(k))
        std = card.get("amt_std_7d")
        f["amt_zscore"] = (amt - card["amt_mean_7d"]) / std if std else 0.0
        secs = max(0.0, (t - int(card["last_t"])) / 1000.0)
        km = haversine_km(card["last_lat"], card["last_lon"], lat, lon)
        f["secs_since_last_txn"] = secs
        f["km_from_last_txn"] = round(km, 4)
        hours = max(secs, cfg.min_elapsed_secs_for_speed) / 3600.0
        f["implied_speed_kmh"] = round(km / hours, 4)
        if card.get("home_lat") is not None:
            f["km_from_home"] = round(
                haversine_km(card["home_lat"], card["home_lon"], lat, lon), 4
            )
        else:
            f["km_from_home"] = NAN
        f["category_is_new_for_card"] = 0.0 if txn["category"] in card["categories"] else 1.0
    else:
        for k in (
            "txn_count_1m", "txn_count_10m", "txn_count_1h", "txn_count_24h",
            "amt_sum_1h", "amt_sum_24h", "distinct_merchants_1h",
        ):
            f[k] = 0.0
        for k in ("amt_mean_7d", "amt_std_7d", "secs_since_last_txn", "km_from_last_txn",
                  "implied_speed_kmh", "km_from_home"):
            f[k] = NAN
        f["amt_zscore"] = 0.0
        f["category_is_new_for_card"] = 1.0

    if merchant:
        f["merchant_txn_count_10m"] = _num(merchant["merchant_txn_count_10m"])
        f["merchant_distinct_cards_10m"] = _num(merchant["merchant_distinct_cards_10m"])
    else:
        f["merchant_txn_count_10m"] = 0.0
        f["merchant_distinct_cards_10m"] = 0.0

    f.update(stateless_features(txn, cfg))
    return {name: float(f[name]) for name in cfg.names}


def to_vector(features: dict[str, float], names: list[str]) -> list[float]:
    return [features[n] for n in names]


def features_equal(a: dict[str, float], b: dict[str, float], tol: float = 1e-6) -> bool:
    if a.keys() != b.keys():
        return False
    for k in a:
        x, y = a[k], b[k]
        if math.isnan(x) and math.isnan(y):
            continue
        if not math.isclose(x, y, rel_tol=tol, abs_tol=tol):
            return False
    return True
