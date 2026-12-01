"""Publish duplicate, conflicting and invalid heart-rate messages (reliability deep dive, R4).

The messages are derived from the deterministic small backfill (seed 42, end 2026-10-26), which
must already be stored. Prints the expected ingestion outcome as JSON and writes the rows that
must be stored afterwards (first accepted copy wins) to --expected-rows.

    python inject_messages.py --topic-prefix deep. --expected-rows /results/r4_expected_rows.json

Runs in the generator image (confluent-kafka + the generator code) with scripts/ mounted.
"""

import argparse
import json
import sys
from datetime import date

# Runs inside the generator image (code at /app), not as an installed package.
sys.path.insert(0, "/app")

from confluent_kafka import Producer  # noqa: E402

from device import event_id, iso  # noqa: E402
from kafka_publisher import SCHEMA_VERSION, producer_config  # noqa: E402
from main import date_range, generate  # noqa: E402
from profiles import make_users  # noqa: E402

EXACT_DUPLICATES = 100
STORED_CONFLICTS = 50
NEW_EVENTS_WITH_IN_BATCH_CONFLICT = 10
INVALID_PER_REASON = 20
NEW_EVENT_DAY = "2026-11-15"  # a day with no other data, so new rows are easy to separate


def stored_heart_rate_events() -> list[tuple[int, dict]]:
    """(delivered_us, event) of unique heart-rate events of the small backfill, in delivery order."""
    seen_ids, events = set(), []
    for delivered_us, metric, event in generate(make_users(42, 10), date_range(date(2026, 10, 26), 7), 42):
        if metric == "heart_rate" and event["event_id"] not in seen_ids:
            seen_ids.add(event["event_id"])
            events.append((delivered_us, event))
    return events


def new_event(index: int, bpm: int) -> dict:
    event_time = f"{NEW_EVENT_DAY}T12:00:{index:02d}.000000Z"
    return {"event_id": event_id("heart_rate", "user-0001", event_time), "user_id": "user-0001",
            "event_time": event_time, "utc_offset_minutes": 0, "bpm": bpm, "activity_context": "rest"}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic-prefix", required=True)
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--expected-rows", required=True)
    args = parser.parse_args()
    topic = f"{args.topic_prefix}heart_rate"
    producer = Producer(producer_config(args.bootstrap))
    sent_by_category: dict[str, int] = {}

    def send(category: str, event: dict | None, delivered_us: int, *, key: str | None = None,
             raw_value: bytes | None = None, schema_version: bytes = SCHEMA_VERSION) -> None:
        value = raw_value if raw_value is not None else json.dumps(event, separators=(",", ":")).encode()
        headers = [("simulated_delivery_at", iso(delivered_us).encode()), ("schema_version", schema_version)]
        message_key = key if key is not None else (event or {}).get("user_id", "user-0001")
        producer.produce(topic, key=message_key.encode(), value=value, headers=headers)
        sent_by_category[category] = sent_by_category.get(category, 0) + 1

    stored = stored_heart_rate_events()
    expected_rows = []

    # Valid copies of stored events: exact duplicates, then changed payloads (first write must win).
    for delivered_us, event in stored[:EXACT_DUPLICATES]:
        send("exact_duplicate", event, delivered_us)
    for delivered_us, event in stored[EXACT_DUPLICATES:EXACT_DUPLICATES + STORED_CONFLICTS]:
        send("stored_conflict", {**event, "bpm": event["bpm"] + 7}, delivered_us)
        expected_rows.append({"metric": "heart_rate", "event_id": event["event_id"], "values": {"bpm": event["bpm"]}})

    # New events sent twice with different payloads in one batch: the first Kafka copy must win.
    # Same key, so both copies land in the same partition, in send order.
    new_delivered_us = stored[0][0]
    for index in range(NEW_EVENTS_WITH_IN_BATCH_CONFLICT):
        first_copy, second_copy = new_event(index, bpm=111), new_event(index, bpm=122)
        send("new_event_first_copy", first_copy, new_delivered_us)
        send("new_event_conflicting_copy", second_copy, new_delivered_us)
        expected_rows.append({"metric": "heart_rate", "event_id": first_copy["event_id"], "values": {"bpm": 111}})

    # Invalid messages, one block per rejection reason, built from events not used above.
    invalid_source = stored[200:200 + 7 * INVALID_PER_REASON]
    reasons = ["malformed_json", "missing_field", "invalid_value", "invalid_offset",
               "identity_mismatch", "unsupported_schema_version", "key_mismatch"]
    for block, reason in enumerate(reasons):
        for delivered_us, event in invalid_source[block * INVALID_PER_REASON:(block + 1) * INVALID_PER_REASON]:
            if reason == "malformed_json":
                send(reason, event, delivered_us, raw_value=b'{"event_id": "truncated')
            elif reason == "missing_field":
                send(reason, {name: value for name, value in event.items() if name != "bpm"}, delivered_us)
            elif reason == "invalid_value":
                send(reason, {**event, "bpm": 300}, delivered_us)
            elif reason == "invalid_offset":
                send(reason, {**event, "utc_offset_minutes": 7}, delivered_us)
            elif reason == "identity_mismatch":
                # Valid timestamp, but not the one the event id was derived from (times are whole ms).
                shifted_time = event["event_time"][:20] + "999999Z"
                send(reason, {**event, "event_time": shifted_time}, delivered_us)
            elif reason == "unsupported_schema_version":
                send(reason, event, delivered_us, schema_version=b"99")
            elif reason == "key_mismatch":
                send(reason, event, delivered_us, key="user-9999")

    undelivered = producer.flush(30)
    with open(args.expected_rows, "w") as expected_file:
        json.dump(expected_rows, expected_file, indent=2)
    expected = {
        "messages": sum(sent_by_category.values()),
        "sent_by_category": sent_by_category,
        "expected_rejected": {reason: INVALID_PER_REASON for reason in reasons},
        "expected_already_stored": EXACT_DUPLICATES + STORED_CONFLICTS,
        "expected_stored_conflicts": STORED_CONFLICTS,
        "expected_in_batch_conflicts": NEW_EVENTS_WITH_IN_BATCH_CONFLICT,
        "expected_inserted": NEW_EVENTS_WITH_IN_BATCH_CONFLICT,
        "undelivered": undelivered,
    }
    print("EXPECTED " + json.dumps(expected))
    return 0 if undelivered == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
