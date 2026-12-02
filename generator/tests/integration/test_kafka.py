"""Kafka integration tests: docker compose --profile test run --rm generator-test

Every test publishes to its own uniquely prefixed topics (created and deleted here), never to
the generator's health.* topics. Every wait is bounded.
"""

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from collections import Counter, defaultdict
from datetime import date

import pytest

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP")
pytestmark = pytest.mark.skipif(not BOOTSTRAP, reason="needs KAFKA_BOOTSTRAP (run via docker compose)")
confluent_kafka = pytest.importorskip("confluent_kafka")

from confluent_kafka import TIMESTAMP_CREATE_TIME, Consumer, Producer  # noqa: E402
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic  # noqa: E402

from device import iso  # noqa: E402
from kafka_publisher import METRICS, check_topics, producer_config, publish  # noqa: E402
from main import generate  # noqa: E402
from profiles import make_users  # noqa: E402

SEED = 11
DAY = date(2026, 10, 21)
TIMEOUT = 60.0


def sample_records():
    return list(generate(make_users(SEED, 2), [DAY], SEED))


def compact(event: dict) -> str:
    return json.dumps(event, separators=(",", ":"))


@pytest.fixture(scope="module")
def admin():
    return AdminClient({"bootstrap.servers": BOOTSTRAP})


def create_topics(admin, prefix: str, config: dict | None = None) -> None:
    topics = [NewTopic(prefix + metric, num_partitions=3, replication_factor=1, config=config or {})
              for metric in METRICS]
    for future in admin.create_topics(topics, operation_timeout=30).values():
        future.result(timeout=30)


def delete_topics(admin, prefix: str) -> None:
    existing = admin.list_topics(timeout=10).topics
    names = [prefix + metric for metric in METRICS if prefix + metric in existing]
    if names:
        for future in admin.delete_topics(names, operation_timeout=30).values():
            future.result(timeout=30)


@pytest.fixture
def prefix(admin):
    name = f"it-{uuid.uuid4().hex[:8]}."
    yield name
    delete_topics(admin, name)


def consume(prefix: str, expected: int, timeout: float = TIMEOUT) -> list:
    """Read from the beginning until `expected` messages arrive (bounded), then drain briefly."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": f"it-{uuid.uuid4().hex}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([prefix + metric for metric in METRICS])
    messages, deadline = [], time.monotonic() + timeout
    try:
        while time.monotonic() < deadline and len(messages) < expected:
            kafka_message = consumer.poll(1.0)
            if kafka_message is not None:
                assert not kafka_message.error(), kafka_message.error()
                messages.append(kafka_message)
        drain_until = time.monotonic() + 2
        while time.monotonic() < drain_until:
            kafka_message = consumer.poll(0.5)
            if kafka_message is not None and not kafka_message.error():
                messages.append(kafka_message)
    finally:
        consumer.close()
    return messages


def header(kafka_message, name: str) -> str:
    return dict(kafka_message.headers())[name].decode()


@pytest.fixture(scope="module")
def published(admin):
    """One backfill of 2 users x 1 day to private topics, consumed back."""
    name = f"it-{uuid.uuid4().hex[:8]}."
    create_topics(admin, name)
    records = sample_records()
    before = time.time()
    summary = publish(records, Producer(producer_config(BOOTSTRAP)), name, log_every=60)
    after = time.time()
    messages = consume(name, len(records))
    yield records, summary, messages, before, after
    delete_topics(admin, name)


def test_kafka_init_topics_retention_and_no_auto_create(admin):
    metadata = admin.list_topics(timeout=10)
    for metric in METRICS:
        topic = metadata.topics.get(f"health.{metric}")
        assert topic is not None, f"health.{metric} not created by kafka-init"
        assert len(topic.partitions) == 3
    resources = [ConfigResource("topic", f"health.{metric}") for metric in METRICS] + [ConfigResource("broker", "1")]
    configs = {resource.name: future.result(timeout=30)
               for resource, future in admin.describe_configs(resources).items()}
    for metric in METRICS:
        assert configs[f"health.{metric}"]["retention.ms"].value == "604800000"
        assert configs[f"health.{metric}"]["cleanup.policy"].value == "delete"
    assert configs["1"]["auto.create.topics.enable"].value == "false"
    with pytest.raises(RuntimeError, match="missing Kafka topics"):
        check_topics(Producer(producer_config(BOOTSTRAP)), "no-such-prefix.")


def test_message_contract_round_trip(published):
    records, summary, messages, before, after = published
    assert (summary["acked"], summary["failed"], summary["undelivered"]) == (len(records), 0, 0)
    assert len(messages) == len(records), "every record, duplicates included, is in Kafka once"
    expected = Counter((metric, event["user_id"], compact(event), iso(delivered_us))
                       for delivered_us, metric, event in records)
    actual = Counter((kafka_message.topic().split(".", 1)[1], kafka_message.key().decode(), kafka_message.value().decode(),
                   header(kafka_message, "simulated_delivery_at")) for kafka_message in messages)
    assert actual == expected
    for kafka_message in messages:
        assert header(kafka_message, "schema_version") == "1"
        timestamp_type, timestamp_ms = kafka_message.timestamp()
        assert timestamp_type == TIMESTAMP_CREATE_TIME
        assert before - 1 <= timestamp_ms / 1000 <= after + 1, "published_at is real producer time, not simulated"


def test_order_is_per_topic_partition_per_user(published):
    _, _, messages, _, _ = published
    partitions_per_key = defaultdict(set)
    sequences = defaultdict(list)
    for kafka_message in sorted(messages, key=lambda message: (message.topic(), message.partition(), message.offset())):
        key = kafka_message.key().decode()
        partitions_per_key[(kafka_message.topic(), key)].add(kafka_message.partition())
        sequences[(kafka_message.topic(), kafka_message.partition(), key)].append(header(kafka_message, "simulated_delivery_at"))
    assert all(len(partitions) == 1 for partitions in partitions_per_key.values()), \
        "a user maps to one partition per topic"
    for delivery_times in sequences.values():
        assert delivery_times == sorted(delivery_times), "within a topic-partition, a user's messages keep delivery order"
    # No ordering is asserted across topics: Kafka does not provide it.


def test_republishing_preserves_identity_and_payload(admin, prefix):
    create_topics(admin, prefix)
    for _ in range(2):  # a restarted generator with the same configuration
        summary = publish(sample_records(), Producer(producer_config(BOOTSTRAP)), prefix, log_every=60)
        assert summary["failed"] == summary["undelivered"] == 0
    records = sample_records()
    messages = consume(prefix, 2 * len(records))
    assert len(messages) == 2 * len(records)
    by_id = defaultdict(list)
    for kafka_message in messages:
        by_id[json.loads(kafka_message.value())["event_id"]].append(kafka_message)
    for copies in by_id.values():
        assert len({copy.value() for copy in copies}) == 1, "identical immutable payload"
        # An app-level duplicate upload may carry a different delivery time.
        assert len({header(copy, "simulated_delivery_at") for copy in copies}) <= 2
    timestamps = sorted({kafka_message.timestamp()[1] for kafka_message in messages})
    assert timestamps[-1] > timestamps[0], "published_at differs between the two runs"


def test_backpressure_with_tiny_buffer_loses_nothing(admin, prefix):
    create_topics(admin, prefix)
    records = sample_records()
    producer = Producer(producer_config(BOOTSTRAP, **{"queue.buffering.max.messages": 50,
                                                       "queue.buffering.max.kbytes": 64}))
    summary = publish(records, producer, prefix, log_every=60)
    assert summary["backpressure_waits"] > 0, "buffer limit was actually hit"
    assert (summary["queued"], summary["acked"], summary["failed"], summary["undelivered"]) == (len(records), len(records), 0, 0)
    assert len(consume(prefix, len(records))) == len(records)


def test_broker_rejections_are_counted_as_failed_not_acked(admin, prefix):
    create_topics(admin, prefix, config={"max.message.bytes": "64"})  # every batch is too large
    records = sample_records()[:200]
    started = time.monotonic()
    summary = publish(records, Producer(producer_config(BOOTSTRAP, **{"delivery.timeout.ms": 15000})),
                      prefix, log_every=60, flush_timeout=30)
    assert time.monotonic() - started < TIMEOUT
    assert summary["queued"] == len(records)
    assert summary["acked"] == 0
    assert summary["failed"] + summary["undelivered"] == len(records)
    assert summary["failed"] > 0 and summary["errors"]


def run_main(*args: str, timeout: float = TIMEOUT) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "main.py", "--sink", "kafka", *args],
                          capture_output=True, text=True, timeout=timeout)


def test_unreachable_broker_fails_preflight_with_nonzero_exit():
    started = time.monotonic()
    result = run_main("--bootstrap", "localhost:1", "--users", "1", "--days", "1", "--end-date", "2026-10-21")
    assert result.returncode == 2
    assert "preflight failed" in result.stderr
    assert time.monotonic() - started < TIMEOUT


def test_live_mode_paces_and_sigterm_flushes_promptly(admin, prefix):
    create_topics(admin, prefix)
    generator_process = subprocess.Popen(
        [sys.executable, "main.py", "--sink", "kafka", "--mode", "live", "--users", "2", "--days", "2",
         "--bootstrap", BOOTSTRAP, "--topic-prefix", prefix],
        stderr=subprocess.PIPE, text=True)
    time.sleep(15)  # catch up on history, then wait in live pacing
    sent = time.monotonic()
    generator_process.send_signal(signal.SIGTERM)
    _, stderr = generator_process.communicate(timeout=TIMEOUT)
    assert time.monotonic() - sent < 10, "SIGTERM interrupts pacing and shuts down promptly"
    assert generator_process.returncode == 0, stderr[-2000:]
    summary_line = next(line for line in stderr.splitlines() if " summary " in line)
    fields = dict(item.split("=", 1) for item in summary_line.split(" summary ", 1)[1].split()
                  if "=" in item and not item.startswith("acked_by_topic"))
    acked = int(fields["acked"])
    assert acked > 0 and fields["failed"] == "0" and fields["undelivered"] == "0"
    assert fields["interrupted"] == "True"
    messages = consume(prefix, acked)
    assert len(messages) == acked, "everything reported as acknowledged is in Kafka"
    for kafka_message in messages:  # never published before the simulated device uploaded it
        simulated = header(kafka_message, "simulated_delivery_at")
        published_ms = kafka_message.timestamp()[1]
        assert iso(published_ms * 1000 + 999) >= simulated
