"""Generate synthetic health events as JSON lines, in simulated delivery order.

Each line is an envelope:
    {"delivered_at": "...", "metric": "heart_rate|steps|sleep_stages", "event": {...}}
`event` is the immutable health record (the table row minus ingested_at). `delivered_at` is
the simulated device upload time, which is delivery metadata, not part of the event.
Kafka publishing is added in step 3.

Configuration: command-line flags, defaulting to GEN_* environment variables.
"""

import argparse
import heapq
import json
import os
import sys
import time
from collections import Counter
from datetime import UTC, date, datetime, timedelta

from device import generate_unit, iso
from profiles import RUN_PROFILES, UserProfile, make_users


def generate(users: list[UserProfile], days: list[date], seed: int):
    """Yield (delivered_us, metric, event) for all users and days, ordered by delivery time.

    A unit (user, day) only delivers at or after its own start, the user's wake on that day.
    After generating day d for every user, nothing generated later can be delivered before the
    earliest wake on d+1, so everything delivered earlier is released. The rest is flushed at
    the end. Ties keep generation order, so output is deterministic.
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
    return json.dumps({"delivered_at": iso(delivered_us), "metric": metric, "event": event},
                      separators=(",", ":"))


def date_range(end: date, n_days: int) -> list[date]:
    return [end - timedelta(days=k) for k in reversed(range(n_days))]


def main() -> None:
    env = os.environ.get
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--profile", choices=RUN_PROFILES, default=env("GEN_PROFILE", "small"))
    parser.add_argument("--users", type=int, default=env("GEN_USERS"), help="override profile users")
    parser.add_argument("--days", type=int, default=env("GEN_DAYS"), help="override profile days")
    parser.add_argument("--seed", type=int, default=int(env("GEN_SEED", "42")))
    parser.add_argument("--end-date", type=date.fromisoformat, default=env("GEN_END_DATE"),
                        help="last local date (default: yesterday, UTC)")
    parser.add_argument("--output", default="-", help="file path, or - for stdout")
    args = parser.parse_args()

    users_n, days_n = RUN_PROFILES[args.profile]
    users_n, days_n = int(args.users or users_n), int(args.days or days_n)
    end = args.end_date or (datetime.now(UTC).date() - timedelta(days=1))
    if isinstance(end, str):
        end = date.fromisoformat(end)
    days = date_range(end, days_n)
    print(f"profile={args.profile} users={users_n} days={days_n} seed={args.seed} "
          f"dates={days[0]}..{days[-1]}", file=sys.stderr)

    counts, ids, started = Counter(), set(), time.perf_counter()
    out = sys.stdout if args.output == "-" else open(args.output, "w")
    try:
        for record in generate(make_users(args.seed, users_n), days, args.seed):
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


if __name__ == "__main__":
    main()
