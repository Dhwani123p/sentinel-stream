"""Online/offline feature parity check against a running stack.

Rebuilds, in process, the exact event stream the generator sends (same data,
injectors and seed), computes every card's and merchant's final snapshot with
featurelib, and compares them with what the feature job left in Redis.

    uv run python -m tests.integration.flink_parity --data data/sample.csv \
        --inject card_testing,account_takeover,impossible_travel,merchant_compromise \
        --inject-every-min 60

Exit code 0 when parity >= --min-parity (spec G5: 99.9%).
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from featurelib import FeatureEngine
from generator.replay import ReplayConfig, replay
from generator.source import iter_transactions
from stream.feature_store import card_key, merchant_key

IGNORE = {"updated_ms"}
HEARTBEAT_KEY = "__watermark_heartbeat__"


def send_heartbeat(bootstrap: str, after_ms: int) -> None:
    """Advance the watermark past the end of a finite replay (useful when
    testing event-time behaviour) with one far-future transaction on a reserved
    card/merchant. Not needed for parity: no feature waits on the watermark."""
    import time

    from confluent_kafka import Producer

    t = after_ms + 3_600_000
    txn = {"trans_num": f"{HEARTBEAT_KEY}{t}", "card_id": HEARTBEAT_KEY,
           "merchant": HEARTBEAT_KEY, "category": "misc_net", "amount": 0.0, "lat": 0.0,
           "lon": 0.0, "merch_lat": 0.0, "merch_lon": 0.0, "event_time": t,
           "ingest_time": int(time.time() * 1000), "injected_pattern": None, "dob": None}
    p = Producer({"bootstrap.servers": bootstrap, "acks": "all"})
    p.produce("transactions", key=HEARTBEAT_KEY.encode(), value=json.dumps(txn).encode())
    p.flush(10)


def _clean(raw: bytes | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    d = json.loads(raw)
    return {k: v for k, v in d.items() if k not in IGNORE}


def main(argv: list[str] | None = None) -> int:
    import redis

    ap = argparse.ArgumentParser()
    ap.add_argument("--data", nargs="+", type=Path, required=True)
    ap.add_argument("--inject", default="")
    ap.add_argument("--inject-every-min", type=float, default=30)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--limit", type=int, default=0)
    ap.add_argument("--redis", default="redis://localhost:6379/0")
    ap.add_argument("--min-parity", type=float, default=0.999)
    ap.add_argument("--bootstrap", default="localhost:9092")
    ap.add_argument("--wait-s", type=float, default=5,
                    help="seconds to wait after the heartbeat before reading Redis")
    ap.add_argument("--heartbeat", action="store_true",
                    help="send a far-future event to advance the watermark first")
    args = ap.parse_args(argv)

    cfg = ReplayConfig(inject=tuple(p for p in args.inject.split(",") if p),
                       inject_every_ms=int(args.inject_every_min * 60_000), seed=args.seed)
    eng = FeatureEngine()
    n = max_t = 0
    for _, (topic, _, value) in replay(iter_transactions(args.data), cfg):
        if topic != "transactions":
            continue
        eng.update(value)
        max_t = max(max_t, value["event_time"])
        n += 1
        if args.limit and n >= args.limit:
            break

    if args.heartbeat:
        import time

        send_heartbeat(args.bootstrap, max_t)
        time.sleep(args.wait_s)

    r = redis.Redis.from_url(args.redis)
    results: dict[str, list[int]] = {}
    examples: list[str] = []
    for kind, states, keyfn in (("card", eng.cards, card_key),
                                ("merchant", eng.merchants, merchant_key)):
        ok = total = 0
        keys = list(states)
        pipe = r.pipeline(transaction=False)
        for k in keys:
            pipe.hget(keyfn(k), "cur")
        for k, raw in zip(keys, pipe.execute(), strict=True):
            total += 1
            expected = states[k].snapshot()
            got = _clean(raw)
            if got == expected:
                ok += 1
            elif len(examples) < 5:
                want = expected and expected["last_trans_num"]
                examples.append(f"{kind} {k}: expected last={want}"
                                f" got last={got and got.get('last_trans_num')}")
        results[kind] = [ok, total]

    print(f"transactions replayed: {n}")
    worst = 1.0
    for kind, (ok, total) in results.items():
        rate = ok / total if total else 1.0
        worst = min(worst, rate)
        print(f"{kind:9s} parity: {ok}/{total} = {rate:.4%}")
    for e in examples:
        print("  mismatch:", e)
    return 0 if worst >= args.min_parity else 1


if __name__ == "__main__":
    sys.exit(main())
