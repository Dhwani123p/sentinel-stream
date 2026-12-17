"""txn-generator: replay Sparkov transactions into Kafka with attack injection.

    python -m generator --data data/fraudTest.csv --rate 5000 --speedup 1440 \
        --inject card_testing,impossible_travel --seed 42
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

from generator.replay import ReplayConfig, replay
from generator.sinks import KafkaSink, Sink, StdoutSink
from generator.source import iter_transactions


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="txn-generator")
    ap.add_argument("--data", nargs="+", type=Path,
                    default=[Path("data/fraudTrain.csv"), Path("data/fraudTest.csv")])
    ap.add_argument("--rate", type=float, default=0, help="max events/sec (0 = unlimited)")
    ap.add_argument("--speedup", type=float, default=0,
                    help="event-time speed-up, e.g. 1440 = 1 day per minute (0 = off)")
    ap.add_argument("--inject", default="", help="comma-separated attack patterns")
    ap.add_argument("--inject-every-min", type=float, default=30,
                    help="event-time minutes between injected attacks")
    ap.add_argument("--label-delay-days", default="1,30")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--limit", type=int, default=0, help="stop after N transactions")
    ap.add_argument("--dry-run", action="store_true", help="write JSON lines to stdout")
    ap.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    args = ap.parse_args(argv)

    lo, hi = (float(x) for x in args.label_delay_days.split(","))
    cfg = ReplayConfig(
        inject=tuple(p for p in args.inject.split(",") if p),
        inject_every_ms=int(args.inject_every_min * 60_000),
        label_delay_days=(lo, hi),
        seed=args.seed,
    )
    sink: Sink = StdoutSink() if args.dry_run else KafkaSink(args.bootstrap)
    log = sys.stderr

    base = iter_transactions(args.data)
    wall0 = time.monotonic()
    event0: int | None = None
    sent = txns = 0
    last_report = wall0
    try:
        for et, (topic, key, value) in replay(base, cfg):
            if event0 is None:
                event0 = et
            now = time.monotonic()
            delays = []
            if args.speedup > 0:
                delays.append((et - event0) / 1000 / args.speedup - (now - wall0))
            if args.rate > 0:
                delays.append(sent / args.rate - (now - wall0))
            wait = max(delays, default=0)
            if wait > 0:
                time.sleep(wait)
            if topic == "transactions":
                value["ingest_time"] = int(time.time() * 1000)
                txns += 1
            sink.send(topic, key, value)
            sent += 1
            if now - last_report >= 5:
                rate = sent / (now - wall0)
                print(f"sent={sent} txns={txns} rate={rate:,.0f}/s", file=log)
                last_report = now
            if args.limit and txns >= args.limit:
                break
    except KeyboardInterrupt:
        pass
    finally:
        sink.close()
    print(f"done: sent={sent} txns={txns} in {time.monotonic() - wall0:.1f}s", file=log)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
