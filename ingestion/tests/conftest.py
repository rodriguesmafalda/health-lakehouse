"""Shared fixtures: Spark session, contract-conforming event builders, Kafka/Iceberg sandboxes."""

import json
import os
import shutil
import threading
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

import ingest

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
GENERATOR_NAMESPACE = uuid.UUID("5d1c6a8e-3f0b-4c2a-9e57-6b8f1a2d4c90")
T0 = datetime(2026, 10, 20, 8, 0, tzinfo=UTC)
KAFKA_SCHEMA = ("key BINARY, value BINARY, topic STRING, partition INT, offset LONG, timestamp TIMESTAMP, "
                "timestampType INT, headers ARRAY<STRUCT<key: STRING, value: BINARY>>")


@pytest.fixture(scope="session")
def spark():
    session = (SparkSession.builder.appName("ingestion-tests")
               .config("spark.sql.streaming.stopTimeout", "30000").getOrCreate())
    session.sparkContext.setLogLevel("WARN")
    yield session
    session.stop()


def iso(instant: datetime) -> str:
    return instant.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def event(metric: str, user: str = "user-0001", start: datetime = T0, **overrides) -> dict:
    """A valid event following the generator contract (canonical timestamps, uuid5 identity)."""
    start_iso = iso(start)
    built = {"event_id": str(uuid.uuid5(GENERATOR_NAMESPACE, f"{metric}|{user}|{start_iso}")), "user_id": user}
    if metric == "heart_rate":
        built |= {"event_time": start_iso, "utc_offset_minutes": 60, "bpm": 70, "activity_context": "rest"}
    elif metric == "steps":
        built |= {"interval_start": start_iso, "interval_end": iso(start + timedelta(minutes=5)),
                  "utc_offset_minutes": 60, "step_count": 120}
    else:
        built |= {"session_id": str(uuid.uuid5(GENERATOR_NAMESPACE, f"sleep_session|{user}|{start_iso}")),
                  "stage_start": start_iso, "stage_end": iso(start + timedelta(minutes=20)),
                  "utc_offset_minutes": 60, "stage": "n2"}
    built.update(overrides)
    return built


DEFAULT = object()


def message(payload: dict | None = None, *, value=DEFAULT, key=DEFAULT, headers=DEFAULT,
            delivered_at: str = "2026-10-20T09:00:00.000000Z") -> dict:
    """A Kafka record (key, value, headers) following the contract unless overridden."""
    if value is DEFAULT:
        value = json.dumps(payload, separators=(",", ":"))
    if key is DEFAULT:
        key = payload["user_id"]
    if headers is DEFAULT:
        headers = [("schema_version", "1"), ("simulated_delivery_at", delivered_at)]
    return {"key": key, "value": value, "headers": headers}


def _to_bytes(text: str | None) -> bytearray | None:
    return None if text is None else bytearray(text.encode())


def _binary_headers(headers: list[tuple[str, str | None]] | None) -> list | None:
    if headers is None:
        return None
    return [(name, _to_bytes(value)) for name, value in headers]


def kafka_frame(spark, messages: list[dict], partition: int = 0):
    """In-memory DataFrame shaped like Spark's Kafka source (offsets = list positions)."""
    published_at = datetime(2026, 10, 20, 9, 1, tzinfo=UTC)
    rows = []
    for offset, record in enumerate(messages):
        rows.append((_to_bytes(record["key"]), _to_bytes(record["value"]), "t",
                     record.get("partition", partition), offset, published_at, 0,
                     _binary_headers(record["headers"])))
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


# ----------------------------------------------------------------------------- Kafka + Iceberg

def _admin(spark):
    jvm = spark.sparkContext._jvm
    properties = jvm.java.util.Properties()
    properties.put("bootstrap.servers", BOOTSTRAP)
    return jvm, jvm.org.apache.kafka.clients.admin.AdminClient.create(properties)


def create_topics(spark, names):
    jvm, admin = _admin(spark)
    empty = jvm.java.util.Optional.empty()
    topics = jvm.java.util.ArrayList()
    for name in names:  # broker defaults: 3 partitions, replication factor 1
        topics.add(jvm.org.apache.kafka.clients.admin.NewTopic(name, empty, empty))
    try:
        admin.createTopics(topics).all().get(30, jvm.java.util.concurrent.TimeUnit.SECONDS)
    finally:
        admin.close()


def delete_topics(spark, names):
    jvm, admin = _admin(spark)
    topic_names = jvm.java.util.ArrayList()
    for name in names:
        topic_names.add(name)
    try:
        admin.deleteTopics(topic_names).all().get(30, jvm.java.util.concurrent.TimeUnit.SECONDS)
    finally:
        admin.close()


def produce(spark, topic: str, messages: list[dict]) -> None:
    rows = [(record["key"], record["value"], _binary_headers(record["headers"])) for record in messages]
    # coalesce(1): one writer task, so Kafka order = list order (two tasks would race).
    (spark.createDataFrame(rows, "key STRING, value STRING, headers ARRAY<STRUCT<key: STRING, value: BINARY>>")
     .coalesce(1).write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", topic).save())


@pytest.fixture
def lake(spark):
    """Private topics + Iceberg namespace + checkpoint root, removed afterwards."""
    suffix = uuid.uuid4().hex[:8]
    sandbox = SimpleNamespace(namespace=f"lake.it_{suffix}", prefix=f"it-{suffix}.",
                              checkpoints=f"/tmp/it-{suffix}")
    topics = [sandbox.prefix + metric for metric in ingest.METRICS]
    create_topics(spark, topics)
    ingest.ensure_tables(spark, sandbox.namespace)
    yield sandbox
    drop_namespace(spark, sandbox.namespace)
    delete_topics(spark, topics)
    shutil.rmtree(sandbox.checkpoints, ignore_errors=True)


def drop_namespace(spark, namespace: str) -> None:
    """Drop the analytical views, the tables (purged) and the namespace."""
    for view in ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions"):
        spark.sql(f"DROP VIEW IF EXISTS {namespace}.{view}")
    for metric in ingest.METRICS:
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.{metric} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {namespace}")


def config(lake, checkpoint: str = "a", metrics=("heart_rate",), **overrides) -> ingest.Config:
    return ingest.Config(bootstrap=BOOTSTRAP, topic_prefix=lake.prefix, namespace=lake.namespace,
                         checkpoint_root=f"{lake.checkpoints}/{checkpoint}", trigger="availableNow",
                         metrics=tuple(metrics), **overrides)


def run_ingest(spark, lake, checkpoint: str = "a", metrics=("heart_rate",), **overrides):
    """Run the queries until caught up. Returns (exit code, batch metrics of this run)."""
    ingest.BATCH_METRICS.clear()
    exit_code = ingest.run(config(lake, checkpoint, metrics, **overrides), threading.Event(),
                           spark=spark, create_tables=False)
    return exit_code, list(ingest.BATCH_METRICS)
