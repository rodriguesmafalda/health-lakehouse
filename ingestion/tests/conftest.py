"""Shared fixtures: Spark session, contract-conforming event builders, Kafka/Iceberg sandboxes."""

import json
import os
import shutil
import threading
import uuid
from datetime import datetime, timedelta, timezone

UTC = timezone.utc  # Python 3.10 in the Spark image has no datetime.UTC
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


def iso(dt: datetime) -> str:
    return dt.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def event(metric: str, user: str = "user-0001", start: datetime = T0, **overrides) -> dict:
    """A valid event following the generator contract (canonical timestamps, uuid5 identity)."""
    s = iso(start)
    e = {"event_id": str(uuid.uuid5(GENERATOR_NAMESPACE, f"{metric}|{user}|{s}")), "user_id": user}
    if metric == "heart_rate":
        e |= {"event_time": s, "utc_offset_minutes": 60, "bpm": 70, "activity_context": "rest"}
    elif metric == "steps":
        e |= {"interval_start": s, "interval_end": iso(start + timedelta(minutes=5)),
              "utc_offset_minutes": 60, "step_count": 120}
    else:
        e |= {"session_id": str(uuid.uuid5(GENERATOR_NAMESPACE, f"sleep_session|{user}|{s}")),
              "stage_start": s, "stage_end": iso(start + timedelta(minutes=20)),
              "utc_offset_minutes": 60, "stage": "n2"}
    e.update(overrides)
    return e


DEFAULT = object()


def message(ev: dict | None = None, *, value=DEFAULT, key=DEFAULT, headers=DEFAULT,
            sim: str = "2026-10-20T09:00:00.000000Z") -> dict:
    """A Kafka record (key, value, headers) following the contract unless overridden."""
    if value is DEFAULT:
        value = json.dumps(ev, separators=(",", ":"))
    if key is DEFAULT:
        key = ev["user_id"]
    if headers is DEFAULT:
        headers = [("schema_version", "1"), ("simulated_delivery_at", sim)]
    return {"key": key, "value": value, "headers": headers}


def kafka_frame(spark, messages: list[dict], partition: int = 0):
    """In-memory DataFrame shaped like Spark's Kafka source (offsets = list positions)."""
    rows = []
    for offset, m in enumerate(messages):
        headers = None if m["headers"] is None else [
            (k, None if v is None else bytearray(v.encode())) for k, v in m["headers"]]
        rows.append((None if m["key"] is None else bytearray(m["key"].encode()),
                     None if m["value"] is None else bytearray(m["value"].encode()),
                     "t", m.get("partition", partition), offset, datetime(2026, 10, 20, 9, 1, tzinfo=UTC), 0, headers))
    return spark.createDataFrame(rows, KAFKA_SCHEMA)


# ----------------------------------------------------------------------------- Kafka + Iceberg

def _admin(spark):
    jvm = spark.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.put("bootstrap.servers", BOOTSTRAP)
    return jvm, jvm.org.apache.kafka.clients.admin.AdminClient.create(props)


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
    lst = jvm.java.util.ArrayList()
    for name in names:
        lst.add(name)
    try:
        admin.deleteTopics(lst).all().get(30, jvm.java.util.concurrent.TimeUnit.SECONDS)
    finally:
        admin.close()


def produce(spark, topic: str, messages: list[dict]) -> None:
    rows = [(m["key"], m["value"],
             None if m["headers"] is None else [(k, None if v is None else bytearray(v.encode())) for k, v in m["headers"]])
            for m in messages]
    # coalesce(1): one writer task, so Kafka order = list order (two tasks would race).
    (spark.createDataFrame(rows, "key STRING, value STRING, headers ARRAY<STRUCT<key: STRING, value: BINARY>>")
     .coalesce(1).write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", topic).save())


@pytest.fixture
def lake(spark):
    """Private topics + Iceberg namespace + checkpoint root, removed afterwards."""
    suffix = uuid.uuid4().hex[:8]
    sandbox = SimpleNamespace(ns=f"lake.it_{suffix}", prefix=f"it-{suffix}.", checkpoints=f"/tmp/it-{suffix}")
    create_topics(spark, [sandbox.prefix + m for m in ingest.METRICS])
    ingest.ensure_tables(spark, sandbox.ns)
    yield sandbox
    drop_namespace(spark, sandbox.ns)
    delete_topics(spark, [sandbox.prefix + m for m in ingest.METRICS])
    shutil.rmtree(sandbox.checkpoints, ignore_errors=True)


def drop_namespace(spark, namespace: str) -> None:
    """Drop the analytical views, the tables (purged) and the namespace."""
    for view in ("hr_readings", "steps_intervals", "sleep_segments", "sleep_sessions"):
        spark.sql(f"DROP VIEW IF EXISTS {namespace}.{view}")
    for m in ingest.METRICS:
        spark.sql(f"DROP TABLE IF EXISTS {namespace}.{m} PURGE")
    spark.sql(f"DROP NAMESPACE IF EXISTS {namespace}")


def config(lake, checkpoint: str = "a", metrics=("heart_rate",), **overrides) -> ingest.Config:
    return ingest.Config(bootstrap=BOOTSTRAP, topic_prefix=lake.prefix, namespace=lake.ns,
                         checkpoint_root=f"{lake.checkpoints}/{checkpoint}", trigger="availableNow",
                         metrics=tuple(metrics), **overrides)


def run_ingest(spark, lake, checkpoint: str = "a", metrics=("heart_rate",), **overrides):
    """Run the queries until caught up. Returns (exit code, batch metrics of this run)."""
    ingest.BATCH_METRICS.clear()
    code = ingest.run(config(lake, checkpoint, metrics, **overrides), threading.Event(),
                      spark=spark, create_tables=False)
    return code, list(ingest.BATCH_METRICS)
