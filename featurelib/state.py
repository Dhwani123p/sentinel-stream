"""Per-key streaming state.

Each state object is updated with transactions in event-time order for its key
and can produce a JSON-serialisable *snapshot*: the aggregates as of the most
recent transaction (inclusive). Snapshots are what the online store holds and
what the offline pipeline reconstructs, so both sides share this code.
"""

from __future__ import annotations

import bisect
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

    # --- compact, JSON-safe state for Flink ValueState / checkpoints ---
    def to_state(self) -> dict[str, Any]:
        return {
            "e": [list(e) for e in self.events],
            "n": self.n_total,
            "t": self.last_t,
            "la": self.last_lat,
            "lo": self.last_lon,
            "tn": self.last_trans_num,
            "fl": [list(x) for x in self.first_locs],
            "c": sorted(self.categories),
        }

    @classmethod
    def from_state(cls, d: dict[str, Any], cfg: FeatureConfig | None = None) -> CardState:
        s = cls(cfg)
        s.events = deque((int(t), float(a), str(m)) for t, a, m in d["e"])
        s.n_total = int(d["n"])
        s.last_t, s.last_lat, s.last_lon = d["t"], d["la"], d["lo"]
        s.last_trans_num = d["tn"]
        s.first_locs = [(float(a), float(b)) for a, b in d["fl"]]
        s.home = Counter(s.first_locs).most_common(1)[0][0] if s.first_locs else None
        s.categories = set(d["c"])
        return s

    def snapshot(self) -> dict[str, Any] | None:
        if self.last_t is None:
            return None
        t = self.last_t
        # math.fsum, not sum()/+=: exact and identical on every Python version
        # (3.12 changed sum() of floats), so Flink (3.10) matches training (3.12).
        c1m = c10m = c1h = c24h = 0
        amts_1h: list[float] = []
        amts_24h: list[float] = []
        merchants_1h: set[str] = set()
        amts_7d: list[float] = []
        for et, amt, merch in self.events:
            age = t - et
            amts_7d.append(amt)
            if age < self._w24h:
                c24h += 1
                amts_24h.append(amt)
                if age < self._w1h:
                    c1h += 1
                    amts_1h.append(amt)
                    merchants_1h.add(merch)
                    if age < self._w10m:
                        c10m += 1
                        if age < self._w1m:
                            c1m += 1
        n = len(amts_7d)
        s1h, s24h = math.fsum(amts_1h), math.fsum(amts_24h)
        mean = math.fsum(amts_7d) / n
        std = math.sqrt(math.fsum((a - mean) ** 2 for a in amts_7d) / n) if n >= 2 else None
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
    """Merchant activity in the 10 minutes up to the newest event seen.

    Order-insensitive on purpose: `transactions` is partitioned by card, so a
    merchant's events reach the stream job from every partition, out of event
    order (by hours of event time during a fast replay). Counts are
    commutative, so events are kept sorted and the window is anchored at the
    newest event; the result after any arrival order equals the result after
    event-time order. In-order input behaves exactly like a plain sliding window.
    """

    def __init__(self, cfg: FeatureConfig | None = None) -> None:
        self.cfg = cfg or load_feature_config()
        self._w10m = self.cfg.windows_ms["10m"]
        self.events: list[tuple[int, str]] = []  # sorted (event_time, card_id)
        self.last_t: int | None = None
        self.last_trans_num: str | None = None

    def update(self, txn: dict[str, Any]) -> None:
        t, tn = int(txn["event_time"]), txn["trans_num"]
        if self.last_t is None or (t, tn) > (self.last_t, self.last_trans_num or ""):
            self.last_t, self.last_trans_num = t, tn
        bisect.insort(self.events, (t, txn["card_id"]))
        cut = bisect.bisect_right(self.events, (self.last_t - self._w10m, "\uffff"))
        if cut:
            del self.events[:cut]

    def to_state(self) -> dict[str, Any]:
        return {"e": [list(e) for e in self.events], "t": self.last_t, "tn": self.last_trans_num}

    @classmethod
    def from_state(cls, d: dict[str, Any], cfg: FeatureConfig | None = None) -> MerchantState:
        s = cls(cfg)
        s.events = [(int(t), str(c)) for t, c in d["e"]]
        s.last_t, s.last_trans_num = d["t"], d["tn"]
        return s

    def snapshot(self) -> dict[str, Any] | None:
        if self.last_t is None:
            return None
        recent = [c for _, c in self.events]  # already within (last_t - 10m, last_t]
        return {
            "last_trans_num": self.last_trans_num,
            "last_t": self.last_t,
            "merchant_txn_count_10m": len(recent),
            "merchant_distinct_cards_10m": len(set(recent)),
        }
