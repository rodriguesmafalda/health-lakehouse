"""Generate synthetic health events, in simulated delivery order, to JSON lines or Kafka.

JSON-lines sink: each line is an envelope
    {"simulated_delivery_at": "...", "metric": "heart_rate|steps|sleep_stages", "event": {...}}
`event` is the immutable health record (the table row minus pipeline metadata).
`simulated_delivery_at` is when the simulated device uploaded it: delivery metadata, not
part of the event. The Kafka sink carries the same split (see kafka_publisher.py).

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
from collections.abc import Iterable, Iterator
from datetime import UTC, date, datetime, timedelta

from device import generate_unit, iso
from profiles import RUN_PROFILES, UserProfile, make_users


def generate(users: list[UserProfile], days: Iterable[date], seed: int) -> Iterator[tuple[int, str, dict]]:
    """Yield (simulated_delivery_us, metric, event) for all users and days, in delivery order.

    A unit (user, day) only delivers at or after its own start, the user's wake on that day.
    After generating day d for every user, nothing generated later can be delivered before the
    earliest wake on d+1, so everything delivered earlier is released. The rest is flushed at
    the end. Ties keep generation order, so output is deterministic. `days` may be unbounded.
    """
    pending = []  # heap of (delivered_us, generation order, record)
    generation_order = 0
    for day in days:
        earliest_next_wake = None
        for user in users:
            records, unit_end = generate_unit(user, seed, day)
            for record in records:
                heapq.heappush(pending, (record[0], generation_order, record))
                generation_order += 1
            if earliest_next_wake is None:
                earliest_next_wake = unit_end
            else:
                earliest_next_wake = min(earliest_next_wake, unit_end)
        while pending and pending[0][0] < earliest_next_wake * 1_000_000:
            yield heapq.heappop(pending)[2]
    while pending:
        yield heapq.heappop(pending)[2]


def to_line(record: tuple[int, str, dict]) -> str:
    """One JSON-lines envelope: delivery metadata alongside the immutable event."""
    delivered_us, metric, event = record
    return json.dumps({"simulated_delivery_at": iso(delivered_us), "metric": metric, "event": event},
                      separators=(",", ":"))


def date_range(end: date, day_count: int) -> list[date]:
    """The `day_count` consecutive dates ending on `end`, oldest first."""
    return [end - timedelta(days=days_back) for days_back in reversed(range(day_count))]


def days_from(start: date) -> Iterator[date]:
    """Unbounded consecutive dates starting on `start` (live mode)."""
    return (start + timedelta(days=offset) for offset in itertools.count())


def write_jsonl(records: Iterable[tuple[int, str, dict]], output: str) -> None:
    """Write envelopes to a file (or stdout for "-") and print per-metric counts to stderr."""
    counts: Counter[str] = Counter()
    seen_event_ids: set[str] = set()
    started = time.perf_counter()
    output_stream = sys.stdout if output == "-" else open(output, "w")
    try:
        for record in records:
            output_stream.write(to_line(record) + "\n")
            _, metric, event = record
            counts[metric] += 1
            if event["event_id"] in seen_event_ids:
                counts["duplicates"] += 1
            seen_event_ids.add(event["event_id"])
    finally:
        if output_stream is not sys.stdout:
            output_stream.close()
    elapsed = time.perf_counter() - started
    total = sum(count for name, count in counts.items() if name != "duplicates")
    count_summary = " ".join(f"{name}={count}" for name, count in sorted(counts.items()))
    print(f"events={total} {count_summary} seconds={elapsed:.1f} events_per_s={total / elapsed:,.0f}",
          file=sys.stderr)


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

    profile_users, profile_days = RUN_PROFILES[args.profile]
    user_count = int(args.users or profile_users)
    day_count = int(args.days or profile_days)
    today = datetime.now(UTC).date()
    if args.mode == "live":
        start = today - timedelta(days=day_count - 1)
        days, date_label = days_from(start), f"{start}..(live)"
    else:
        end = args.end_date or today - timedelta(days=1)
        # Defaults from GEN_END_DATE arrive as a string: argparse only converts command-line values.
        end = date.fromisoformat(end) if isinstance(end, str) else end
        days = date_range(end, day_count)
        date_label = f"{days[0]}..{days[-1]}"
    logging.info("profile=%s users=%d days=%d seed=%d mode=%s sink=%s dates=%s", args.profile,
                 user_count, day_count, args.seed, args.mode, args.sink, date_label)
    records = generate(make_users(args.seed, user_count), days, args.seed)

    if args.sink == "jsonl":
        if args.mode == "live":
            parser.error("live mode requires --sink kafka")
        write_jsonl(records, args.output)
        return 0

    import kafka_publisher  # only the Kafka sink needs confluent_kafka

    stop = threading.Event()

    def request_stop(signum: int, _frame) -> None:
        logging.info("signal %d: stopping", signum)
        stop.set()

    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(stop_signal, request_stop)
    return kafka_publisher.run(records, args.bootstrap, args.topic_prefix,
                         live=args.mode == "live", rate=args.rate, stop=stop)


if __name__ == "__main__":
    sys.exit(main())
