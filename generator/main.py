"""Generate synthetic health events, in simulated delivery order, to JSON lines or Kafka.

JSON-lines sink: each line is an envelope
    {"simulated_delivery_at": "...", "metric": "heart_rate|steps|sleep_stages", "event": {...}}
`event` is the immutable health record (the table row minus pipeline metadata).
`simulated_delivery_at` is when the simulated device uploaded it: delivery metadata, not
part of the event. The Kafka sink carries the same split (see publisher.py).

Modes: backfill publishes a finite date range as fast as possible. live starts --days ago,
never ends, and publishes each record once its simulated delivery time has passed.

Configuration: command-line flags, defaulting to GEN_* / KAFKA_BOOTSTRAP environment variables.
"""

import argparse
import heapq
import itertools
import json
import logging
import os
import signal
import sys
import threading
import time
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, date, datetime, timedelta

from device import generate_unit, iso
from profiles import RUN_PROFILES, UserProfile, make_users


def generate(users: list[UserProfile], days: Iterable[date], seed: int):
    """Yield (simulated_delivery_us, metric, event) for all users and days, in delivery order.

    A unit (user, day) only delivers at or after its own start, the user's wake on that day.
    After generating day d for every user, nothing generated later can be delivered before the
    earliest wake on d+1, so everything delivered earlier is released. The rest is flushed at
    the end. Ties keep generation order, so output is deterministic. `days` may be unbounded.
    """
    heap, seq = [], 0
    for day in days:
        next_start = None
        for user in users:
            records, unit_end = generate_unit(user, seed, day)
            for record in records:
                heapq.heappush(heap, (record[0], seq, record))
                seq += 1
            next_start = unit_end if next_start is None else min(next_start, unit_end)
        while heap and heap[0][0] < next_start * 1_000_000:
            yield heapq.heappop(heap)[2]
    while heap:
        yield heapq.heappop(heap)[2]


def to_line(record: tuple[int, str, dict]) -> str:
    delivered_us, metric, event = record
    return json.dumps({"simulated_delivery_at": iso(delivered_us), "metric": metric, "event": event},
                      separators=(",", ":"))


def date_range(end: date, n_days: int) -> list[date]:
    return [end - timedelta(days=k) for k in reversed(range(n_days))]


def days_from(start: date):
    return (start + timedelta(days=k) for k in itertools.count())


def write_jsonl(records, output: str) -> None:
    counts, ids, started = Counter(), set(), time.perf_counter()
    out = sys.stdout if output == "-" else open(output, "w")
    try:
        for record in records:
            out.write(to_line(record) + "\n")
            counts[record[1]] += 1
            key = record[2]["event_id"]
            if key in ids:
                counts["duplicates"] += 1
            ids.add(key)
    finally:
        if out is not sys.stdout:
            out.close()
    elapsed = time.perf_counter() - started
    total = sum(v for k, v in counts.items() if k != "duplicates")
    print(f"events={total} " + " ".join(f"{k}={v}" for k, v in sorted(counts.items()))
          + f" seconds={elapsed:.1f} events_per_s={total / elapsed:,.0f}", file=sys.stderr)


def main() -> int:
    env = os.environ.get
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--profile", choices=RUN_PROFILES, default=env("GEN_PROFILE", "small"))
    parser.add_argument("--users", type=int, default=env("GEN_USERS"), help="override profile users")
    parser.add_argument("--days", type=int, default=env("GEN_DAYS"),
                        help="override profile days (live: days of history before today)")
    parser.add_argument("--seed", type=int, default=int(env("GEN_SEED", "42")))
    parser.add_argument("--end-date", type=date.fromisoformat, default=env("GEN_END_DATE"),
                        help="backfill: last local date (default: yesterday, UTC)")
    parser.add_argument("--mode", choices=["backfill", "live"], default=env("GEN_MODE", "backfill"))
    parser.add_argument("--sink", choices=["jsonl", "kafka"], default=env("GEN_SINK", "jsonl"))
    parser.add_argument("--output", default="-", help="jsonl sink: file path, or - for stdout")
    parser.add_argument("--bootstrap", default=env("KAFKA_BOOTSTRAP", "kafka:9092"))
    parser.add_argument("--topic-prefix", default=env("GEN_TOPIC_PREFIX", "health."))
    parser.add_argument("--rate", type=float, default=float(env("GEN_RATE", "0")),
                        help="kafka sink: max messages/s, 0 = unlimited")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")

    users_n, days_n = RUN_PROFILES[args.profile]
    users_n, days_n = int(args.users or users_n), int(args.days or days_n)
    today = datetime.now(UTC).date()
    if args.mode == "live":
        start = today - timedelta(days=days_n - 1)
        days, label = days_from(start), f"{start}..(live)"
    else:
        end = args.end_date or today - timedelta(days=1)
        end = date.fromisoformat(end) if isinstance(end, str) else end
        days = date_range(end, days_n)
        label = f"{days[0]}..{days[-1]}"
    logging.info("profile=%s users=%d days=%d seed=%d mode=%s sink=%s dates=%s", args.profile,
                 users_n, days_n, args.seed, args.mode, args.sink, label)
    records = generate(make_users(args.seed, users_n), days, args.seed)

    if args.sink == "jsonl":
        if args.mode == "live":
            parser.error("live mode requires --sink kafka")
        write_jsonl(records, args.output)
        return 0

    import publisher  # only the Kafka sink needs confluent_kafka

    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda signum, _frame: (logging.info("signal %d: stopping", signum), stop.set()))
    return publisher.run(records, args.bootstrap, args.topic_prefix,
                         live=args.mode == "live", rate=args.rate, stop=stop)


if __name__ == "__main__":
    sys.exit(main())
