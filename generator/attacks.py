"""Attack-pattern injectors (spec §3).

Each injector looks at the cards and merchants seen so far in the replay and
returns a list of fraudulent transactions starting at event time `now`.
Injectors return [] when no suitable victim exists yet.
"""

from __future__ import annotations

import random
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from featurelib.geo import destination, haversine_km

MIN_MS = 60_000
HOUR_MS = 60 * MIN_MS
DAY_MS = 24 * HOUR_MS


@dataclass
class CardProfile:
    card_id: str
    lat: float
    lon: float
    dob: str | None
    last_t: int
    last_merch_lat: float
    last_merch_lon: float
    categories: set[str] = field(default_factory=set)


@dataclass
class World:
    cards: dict[str, CardProfile] = field(default_factory=dict)
    # merchant name -> (category, lat, lon)
    merchants: dict[str, tuple[str, float, float]] = field(default_factory=dict)
    _card_ids: list[str] = field(default_factory=list)
    _merchant_ids: list[str] = field(default_factory=list)

    def observe(self, txn: dict[str, Any]) -> None:
        cid = txn["card_id"]
        p = self.cards.get(cid)
        if p is None:
            p = CardProfile(cid, txn["lat"], txn["lon"], txn.get("dob"), 0, 0.0, 0.0)
            self.cards[cid] = p
            self._card_ids.append(cid)
        p.last_t = txn["event_time"]
        p.last_merch_lat, p.last_merch_lon = txn["merch_lat"], txn["merch_lon"]
        p.categories.add(txn["category"])
        m = txn["merchant"]
        if m not in self.merchants:
            self._merchant_ids.append(m)
        self.merchants[m] = (txn["category"], txn["merch_lat"], txn["merch_lon"])

    def random_card(self, rng: random.Random) -> CardProfile | None:
        return self.cards[rng.choice(self._card_ids)] if self._card_ids else None

    def random_merchant(self, rng: random.Random) -> str | None:
        return rng.choice(self._merchant_ids) if self._merchant_ids else None


def _txn(rng: random.Random, card: CardProfile, merchant: str, category: str, amount: float,
         t: int, mlat: float, mlon: float, pattern: str) -> dict[str, Any]:
    return {
        "trans_num": f"inj-{pattern}-{rng.getrandbits(64):016x}",
        "card_id": card.card_id,
        "merchant": merchant,
        "category": category,
        "amount": round(amount, 2),
        "lat": card.lat,
        "lon": card.lon,
        "merch_lat": round(mlat, 6),
        "merch_lon": round(mlon, 6),
        "event_time": t,
        "ingest_time": 0,
        "injected_pattern": pattern,
        "dob": card.dob,
    }


def _jitter(rng: random.Random, lat: float, lon: float, deg: float = 0.5) -> tuple[float, float]:
    return lat + rng.uniform(-deg, deg), lon + rng.uniform(-deg, deg)


def card_testing(rng: random.Random, world: World, now: int) -> list[dict[str, Any]]:
    """Burst of 10-30 small transactions on one card in under 2 minutes."""
    card = world.random_card(rng)
    if card is None:
        return []
    n = rng.randint(10, 30)
    offsets = sorted(rng.randint(0, 110_000) for _ in range(n))
    out = []
    for off in offsets:
        m = world.random_merchant(rng) or "unknown"
        mlat, mlon = _jitter(rng, card.lat, card.lon)
        out.append(_txn(rng, card, m, "misc_net", rng.uniform(1, 99), now + off, mlat, mlon,
                        "card_testing"))
    return out


def account_takeover(rng: random.Random, world: World, now: int) -> list[dict[str, Any]]:
    """Dormant card suddenly spends big in a category it has never used."""
    candidates = [c for c in rng.sample(list(world.cards.values()), min(200, len(world.cards)))
                  if now - c.last_t >= 3 * DAY_MS]
    if not candidates:
        return []
    card = rng.choice(candidates)
    new_cats = [c for c in ("shopping_net", "misc_net", "travel", "entertainment")
                if c not in card.categories] or ["shopping_net"]
    cat = rng.choice(new_cats)
    out = []
    t = now
    for _ in range(rng.randint(1, 3)):
        m = world.random_merchant(rng) or "unknown"
        mlat, mlon = _jitter(rng, card.lat, card.lon)
        out.append(_txn(rng, card, m, cat, rng.uniform(800, 2500), t, mlat, mlon,
                        "account_takeover"))
        t += rng.randint(2, 20) * MIN_MS
    return out


def impossible_travel(rng: random.Random, world: World, now: int) -> list[dict[str, Any]]:
    """Txn far from the card's last one, implying > 900 km/h."""
    recent = [c for c in rng.sample(list(world.cards.values()), min(500, len(world.cards)))
              if 0 < now - c.last_t <= 2 * HOUR_MS]
    if not recent:
        return []
    card = rng.choice(recent)
    elapsed_h = max((now - card.last_t) / HOUR_MS, 1 / 60)
    km = max(600.0, rng.uniform(1500, 3000) * elapsed_h)
    lat, lon = destination(card.last_merch_lat, card.last_merch_lon, rng.uniform(0, 360), km)
    lat = max(-80.0, min(80.0, lat))
    assert haversine_km(card.last_merch_lat, card.last_merch_lon, lat, lon) > 0
    m = world.random_merchant(rng) or "unknown"
    return [_txn(rng, card, m, "travel", rng.uniform(50, 900), now, lat, lon,
                 "impossible_travel")]


def merchant_compromise(rng: random.Random, world: World, now: int) -> list[dict[str, Any]]:
    """Many distinct cards hit one (card-not-present) merchant with unusual amounts
    within 10 minutes. Location stays near each cardholder, as Sparkov places
    merchants per transaction, so this pattern does not also look like travel."""
    m = world.random_merchant(rng)
    if m is None or len(world.cards) < 20:
        return []
    cat = world.merchants[m][0]
    n = rng.randint(15, 40)
    cards = rng.sample(list(world.cards.values()), min(n, len(world.cards)))
    amount = rng.choice([499.99, 999.0, 1250.0])
    out = []
    for card in cards:
        t = now + rng.randint(0, 9 * MIN_MS)
        mlat, mlon = _jitter(rng, card.lat, card.lon)
        out.append(_txn(rng, card, m, cat, amount + rng.uniform(-1, 1), t, mlat, mlon,
                        "merchant_compromise"))
    out.sort(key=lambda x: x["event_time"])
    return out


Injector = Callable[[random.Random, World, int], list[dict[str, Any]]]

INJECTORS: dict[str, Injector] = {
    "card_testing": card_testing,
    "account_takeover": account_takeover,
    "impossible_travel": impossible_travel,
    "merchant_compromise": merchant_compromise,
}
