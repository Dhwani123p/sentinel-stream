"""Merges the base dataset, injected attacks and delayed labels into one
event-time-ordered stream of (topic, key, value) events."""

from __future__ import annotations

import heapq
import itertools
import random
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from generator.attacks import DAY_MS, INJECTORS, World

Event = tuple[str, str, dict[str, Any]]  # (topic, key, value)


@dataclass
class ReplayConfig:
    inject: tuple[str, ...] = ()
    inject_every_ms: int = 30 * 60_000  # event time between attacks
    label_delay_days: tuple[float, float] = (1.0, 30.0)
    seed: int = 42


def _label(trans_num: str, label_time: int) -> dict[str, Any]:
    return {"trans_num": trans_num, "is_fraud": True, "label_time": label_time,
            "source": "CHARGEBACK"}


def replay(base: Iterable[tuple[dict[str, Any], bool]], cfg: ReplayConfig) -> Iterator[
        tuple[int, Event]]:
    """Yields (event_time_ms, event). Transactions are keyed by card_id, labels by
    trans_num. Labels for fraud are emitted after a sampled delay (chargebacks);
    legit transactions get no label (unlabelled after 30 days = legit)."""
    for name in cfg.inject:
        if name not in INJECTORS:
            raise ValueError(f"unknown injector {name!r}; choose from {sorted(INJECTORS)}")
    rng = random.Random(cfg.seed)
    world = World()
    pending: list[tuple[int, int, Event]] = []  # (time, seq, event) min-heap
    seq = itertools.count()
    next_attack: int | None = None
    lo, hi = cfg.label_delay_days

    def schedule_label(trans_num: str, t: int) -> None:
        lt = t + int(rng.uniform(lo, hi) * DAY_MS)
        heapq.heappush(pending, (lt, next(seq), ("labels", trans_num, _label(trans_num, lt))))

    for txn, is_fraud in base:
        t = txn["event_time"]
        # Schedule attacks due by t BEFORE draining the heap, so injected events
        # are merged in time order with labels that are already pending.
        if cfg.inject:
            if next_attack is None:
                next_attack = t + cfg.inject_every_ms
            while t >= next_attack:
                name = cfg.inject[rng.randrange(len(cfg.inject))]
                for itx in INJECTORS[name](rng, world, next_attack):
                    heapq.heappush(pending, (itx["event_time"], next(seq),
                                             ("transactions", itx["card_id"], itx)))
                    schedule_label(itx["trans_num"], itx["event_time"])
                next_attack += cfg.inject_every_ms
        while pending and pending[0][0] <= t:
            pt, _, ev = heapq.heappop(pending)
            if ev[0] == "transactions":
                world.observe(ev[2])
            yield pt, ev

        world.observe(txn)
        if is_fraud:
            schedule_label(txn["trans_num"], t)
        yield t, ("transactions", txn["card_id"], txn)

    while pending:
        pt, _, ev = heapq.heappop(pending)
        yield pt, ev
