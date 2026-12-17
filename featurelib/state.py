"""Per-key streaming state.

Each state object is updated with transactions in event-time order for its key
and can produce a JSON-serialisable *snapshot*: the aggregates as of the most
recent transaction (inclusive). Snapshots are what the online store holds and
what the offline pipeline reconstructs, so both sides share this code.
"""

from __future__ import annotations

import math
from collections import Counter, deque
from typing import Any

from featurelib.config import FeatureConfig, load_feature_config


def _snap(v: float, grid: float) -> float:
    return round(round(v / grid) * grid, 6)


class CardState:
    def __init__(self, cfg: FeatureConfig | None = None) -> None:
        self.cfg = cfg or load_feature_config()
        w = self.cfg.windows_ms
        self._w1m, self._w10m, self._w1h = w["1m"], w["10m"], w["1h"]
        self._w24h, self._w7d = w["24h"], w["7d"]
        # (event_time, amount, merchant) for the last 7 days
        self.events: deque[tuple[int, float, str]] = deque()
        self.n_total = 0
        self.last_t: int | None = None
        self.last_lat: float | None = None
        self.last_lon: float | None = None
        self.last_trans_num: str | None = None
        self.first_locs: list[tuple[float, float]] = []
        self.home: tuple[float, float] | None = None
        self.categories: set[str] = set()

    def update(self, txn: dict[str, Any]) -> None:
        t = int(txn["event_time"])
        self.events.append((t, float(txn["amount"]), txn["merchant"]))
        while self.events and self.events[0][0] <= t - self._w7d:
            self.events.popleft()
        self.n_total += 1
        self.last_t = t
        self.last_lat, self.last_lon = float(txn["merch_lat"]), float(txn["merch_lon"])
        self.last_trans_num = txn["trans_num"]
        self.categories.add(txn["category"])
        if len(self.first_locs) < self.cfg.home_first_n:
            g = self.cfg.home_grid_deg
            self.first_locs.append((_snap(self.last_lat, g), _snap(self.last_lon, g)))
            # Counter.most_common keeps first-seen order on ties -> deterministic.
            self.home = Counter(self.first_locs).most_common(1)[0][0]

    def snapshot(self) -> dict[str, Any] | None:
        if self.last_t is None:
            return None
        t = self.last_t
        c1m = c10m = c1h = c24h = 0
        s1h = s24h = 0.0
        merchants_1h: set[str] = set()
        amts_7d: list[float] = []
        for et, amt, merch in self.events:
            age = t - et
            amts_7d.append(amt)
            if age < self._w24h:
                c24h += 1
                s24h += amt
                if age < self._w1h:
                    c1h += 1
                    s1h += amt
                    merchants_1h.add(merch)
                    if age < self._w10m:
                        c10m += 1
                        if age < self._w1m:
                            c1m += 1
        n = len(amts_7d)
        mean = sum(amts_7d) / n
        std = math.sqrt(sum((a - mean) ** 2 for a in amts_7d) / n) if n >= 2 else None
        return {
            "last_trans_num": self.last_trans_num,
            "last_t": t,
            "last_lat": self.last_lat,
            "last_lon": self.last_lon,
            "n_total": self.n_total,
            "txn_count_1m": c1m,
            "txn_count_10m": c10m,
            "txn_count_1h": c1h,
            "txn_count_24h": c24h,
            "amt_sum_1h": round(s1h, 6),
            "amt_sum_24h": round(s24h, 6),
            "amt_mean_7d": round(mean, 6),
            "amt_std_7d": None if std is None else round(std, 6),
            "distinct_merchants_1h": len(merchants_1h),
            "home_lat": self.home[0] if self.home else None,
            "home_lon": self.home[1] if self.home else None,
            "categories": sorted(self.categories),
        }


class MerchantState:
    def __init__(self, cfg: FeatureConfig | None = None) -> None:
        self.cfg = cfg or load_feature_config()
        self._w10m = self.cfg.windows_ms["10m"]
        self.events: deque[tuple[int, str]] = deque()
        self.last_t: int | None = None
        self.last_trans_num: str | None = None

    def update(self, txn: dict[str, Any]) -> None:
        t = int(txn["event_time"])
        self.events.append((t, txn["card_id"]))
        while self.events and self.events[0][0] <= t - self._w10m:
            self.events.popleft()
        self.last_t = t
        self.last_trans_num = txn["trans_num"]

    def snapshot(self) -> dict[str, Any] | None:
        if self.last_t is None:
            return None
        t = self.last_t
        recent = [c for et, c in self.events if t - et < self._w10m]
        return {
            "last_trans_num": self.last_trans_num,
            "last_t": t,
            "merchant_txn_count_10m": len(recent),
            "merchant_distinct_cards_10m": len(set(recent)),
        }
