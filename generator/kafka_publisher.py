"""Publish generated records to Kafka. The only module that imports confluent_kafka.

Message contract (schema_version 1):
    topic    <prefix><metric>            e.g. health.heart_rate
    key      user_id (UTF-8)            -> one partition per user, ordered within it
    value    immutable event, compact JSON (identical bytes for duplicate uploads)
    headers  simulated_delivery_at (ISO-8601 UTC), schema_version
    timestamp  published_at: producer-side time when produce() was called (CreateTime)

Metrics: queued = accepted into the local producer buffer (not delivered), acked = confirmed
by the broker, failed = delivery report with an error, undelivered = still buffered when the
final flush timed out.
"""

import json
import logging
import threading
import time
from collections import Counter

from confluent_kafka import KafkaException, Producer

from device import iso

log = logging.getLogger("publisher")

METRICS = ("heart_rate", "steps", "sleep_stages")
DEFAULT_TOPIC_PREFIX = "health."
SCHEMA_VERSION = b"1"


def producer_config(bootstrap: str, **overrides) -> dict:
    config = {
        "bootstrap.servers": bootstrap,
        "client.id": "health-generator",
        "partitioner": "murmur2_random",      # same key->partition mapping as Java clients (Spark, kafka-console)
        "acks": "all",                         # with replication factor 1: confirmed by the only broker
        "enable.idempotence": True,            # broker drops duplicates from the producer's own retries
        "delivery.timeout.ms": 120_000,        # upper bound for retrying one message
        "linger.ms": 20,
        "compression.type": "lz4",
        "queue.buffering.max.messages": 100_000,  # local buffer bounded by count...
        "queue.buffering.max.kbytes": 65_536,     # ...and by memory (64 MiB)
    }
    config.update(overrides)
    return config


def check_topics(producer: Producer, topic_prefix: str, timeout: float = 15.0) -> None:
    """Fail fast if the broker is unreachable or a topic is missing (auto-create is off)."""
    metadata = producer.list_topics(timeout=timeout)  # raises KafkaException when unreachable
    expected_topics = [topic_prefix + metric for metric in METRICS]
    missing = [topic for topic in expected_topics if topic not in metadata.topics]
    if missing:
        raise RuntimeError(f"missing Kafka topics {missing}: run kafka-init or create them first")


def _wait(producer: Producer, stop: threading.Event, seconds: float) -> None:
    """Sleep up to `seconds` while serving delivery reports; returns early when stopped."""
    deadline = time.monotonic() + seconds
    while not stop.is_set():
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return
        producer.poll(min(0.5, remaining))


def publish(records, producer: Producer, topic_prefix: str = DEFAULT_TOPIC_PREFIX, *,
            live: bool = False, rate: float = 0.0, stop: threading.Event | None = None,
            log_every: float = 10.0, flush_timeout: float = 30.0) -> dict:
    """Publish (simulated_delivery_us, metric, event) records; returns a summary of counters.

    live: publish each record once its simulated delivery time has passed (wall clock).
    rate: optional cap in messages/second (0 = unlimited, bounded only by backpressure).
    """
    stop = stop or threading.Event()
    queued, acked, failed = Counter(), Counter(), Counter()
    backpressure_waits = 0
    errors: list[str] = []

    def on_delivery(error, message) -> None:
        topic = message.topic()
        if error is None:
            acked[topic] += 1
            return
        failed[topic] += 1
        if len(errors) < 5:  # keep the summary short; the count is in `failed`
            errors.append(f"{topic}: {error}")
            log.error("delivery failed topic=%s error=%s", topic, error)
        if error.fatal():
            stop.set()

    started = last_log = time.monotonic()
    last_delivered_us = None

    def maybe_log() -> None:
        nonlocal last_log
        if time.monotonic() - last_log >= log_every:
            last_log = time.monotonic()
            _log_progress(queued, acked, failed, len(producer), started, last_delivered_us)

    for delivered_us, metric, event in records:
        if stop.is_set():
            break
        delivered_s = delivered_us / 1e6
        while live and not stop.is_set() and delivered_s > time.time():
            _wait(producer, stop, min(log_every, delivered_s - time.time()))
            maybe_log()  # keep reporting while idle between simulated uploads
        if rate:
            next_slot = started + sum(queued.values()) / rate
            _wait(producer, stop, next_slot - time.monotonic())
        if stop.is_set():
            break

        topic = topic_prefix + metric
        value = json.dumps(event, separators=(",", ":")).encode()
        headers = [("simulated_delivery_at", iso(delivered_us).encode()),
                   ("schema_version", SCHEMA_VERSION)]
        while not stop.is_set():
            try:
                producer.produce(topic, key=event["user_id"].encode(), value=value,
                                 headers=headers, on_delivery=on_delivery)
                queued[topic] += 1
                break
            except BufferError:  # local buffer full: backpressure until reports free space
                backpressure_waits += 1
                producer.poll(0.5)
        producer.poll(0)
        last_delivered_us = delivered_us
        maybe_log()

    interrupted = stop.is_set()
    undelivered = producer.flush(flush_timeout)
    elapsed = time.monotonic() - started
    total_acked = sum(acked.values())
    summary = {
        "queued": sum(queued.values()),
        "acked": total_acked,
        "failed": sum(failed.values()),
        "undelivered": undelivered,
        "backpressure_waits": backpressure_waits,
        "interrupted": interrupted,
        "seconds": round(elapsed, 1),
        "acked_per_s": round(total_acked / max(elapsed, 1e-9)),
        "acked_by_topic": dict(acked),
        "errors": errors,
    }
    log.info("summary %s", " ".join(f"{name}={value}" for name, value in summary.items() if name != "errors"))
    return summary


def _log_progress(queued: Counter, acked: Counter, failed: Counter, in_buffer: int,
                  started: float, simulated_us: int | None) -> None:
    elapsed = time.monotonic() - started
    total_acked = sum(acked.values())
    log.info("queued=%d acked=%d failed=%d in_buffer=%d acked_per_s=%.0f simulated_delivery_at=%s",
             sum(queued.values()), total_acked, sum(failed.values()), in_buffer,
             total_acked / max(elapsed, 1e-9), iso(simulated_us) if simulated_us else "-")


def run(records, bootstrap: str, topic_prefix: str, *, live: bool, rate: float,
        stop: threading.Event) -> int:
    """Preflight, publish, flush. Exit code 0 only if everything queued was acknowledged."""
    producer = Producer(producer_config(bootstrap, error_cb=_on_client_error(stop)))
    try:
        check_topics(producer, topic_prefix)
    except (KafkaException, RuntimeError) as error:
        log.error("preflight failed: %s", error)
        return 2
    summary = publish(records, producer, topic_prefix, live=live, rate=rate, stop=stop)
    return 0 if summary["failed"] == 0 and summary["undelivered"] == 0 else 1


def _on_client_error(stop: threading.Event):
    """Producer error callback: log, and stop publishing on fatal errors."""
    def on_error(error) -> None:
        log.warning("kafka client error: %s", error)
        if error.fatal():
            stop.set()
    return on_error
