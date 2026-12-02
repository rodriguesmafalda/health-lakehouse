"""End-to-end ingestion: Kafka -> streaming query -> Iceberg, against the Compose broker and catalog.

Each test uses its own topics, namespace and checkpoints (see the `lake` fixture).
"""

import glob
import os
import re
import signal
import subprocess
import threading
import time
from datetime import UTC, datetime, timedelta

from conftest import BOOTSTRAP, T0, event, message, produce, run_ingest

import ingest

SUBPROCESS_TIMEOUT = 240


def rows(spark, lake, metric="heart_rate"):
    return spark.table(f"{lake.namespace}.{metric}").orderBy("event_id").collect()


def total(batch_metrics, key):
    """Sum one counter over the batch metrics of a run."""
    return sum(batch.get(key, 0) for batch in batch_metrics)


def test_valid_events_for_all_metrics_with_metadata(spark, lake):
    delivered_at = "2026-10-20T09:00:00.000000Z"
    for metric in ingest.METRICS:
        produce(spark, lake.prefix + metric, [message(event(metric), delivered_at=delivered_at)])
    before = datetime.now(UTC)
    exit_code, metrics = run_ingest(spark, lake, metrics=ingest.METRICS)
    assert exit_code == 0
    for metric in ingest.METRICS:
        [row] = rows(spark, lake, metric)
        assert row.event_id == event(metric)["event_id"]
        assert row.simulated_delivery_at.replace(tzinfo=UTC) == datetime(2026, 10, 20, 9, tzinfo=UTC)
        assert before - timedelta(minutes=5) < row.published_at.replace(tzinfo=UTC) <= row.ingested_at.replace(tzinfo=UTC)
    assert total(metrics, "inserted") == 3


def test_invalid_records_are_dropped_and_counted_by_reason(spark, lake):
    good = event("heart_rate")
    produce(spark, lake.prefix + "heart_rate", [
        message(good),
        message(good, value="{oops"),
        message(dict(good, bpm=999)),
        message(good, key="someone-else"),
        message(good, headers=[("schema_version", "9"), ("simulated_delivery_at", "2026-10-20T09:00:00Z")]),
    ])
    exit_code, metrics = run_ingest(spark, lake)
    assert exit_code == 0 and len(rows(spark, lake)) == 1
    rejected = {}
    for batch in metrics:
        for reason, count in batch["rejected"].items():
            rejected[reason] = rejected.get(reason, 0) + count
    assert rejected == {"malformed_json": 1, "invalid_value": 1, "key_mismatch": 1, "unsupported_schema_version": 1}


def test_duplicates_within_and_across_batches(spark, lake):
    first_event, second_event, third_event = (
        event("heart_rate", start=T0 + timedelta(minutes=minute)) for minute in range(3))
    produce(spark, lake.prefix + "heart_rate", [message(first_event), message(first_event), message(second_event)])
    _, first = run_ingest(spark, lake)
    produce(spark, lake.prefix + "heart_rate", [message(first_event), message(third_event)])
    _, second = run_ingest(spark, lake)
    assert (total(first, "in_batch_duplicates"), total(first, "inserted")) == (1, 2)
    assert (total(second, "already_stored"), total(second, "stored_conflicts"), total(second, "inserted")) == (1, 0, 1)
    assert len(rows(spark, lake)) == 3


def test_conflicting_payloads_first_write_wins(spark, lake):
    original = event("heart_rate", bpm=70)
    produce(spark, lake.prefix + "heart_rate", [message(original), message(dict(original, bpm=99))])
    _, first = run_ingest(spark, lake)
    produce(spark, lake.prefix + "heart_rate", [message(dict(original, bpm=55))])
    _, second = run_ingest(spark, lake)
    assert total(first, "in_batch_conflicts") == 1
    assert total(second, "stored_conflicts") == 1 and total(second, "inserted") == 0
    [row] = rows(spark, lake)
    assert row.bpm == 70


def test_late_and_out_of_order_events_are_accepted(spark, lake):
    recent = event("heart_rate", start=T0)
    old = event("heart_rate", start=T0 - timedelta(days=30))
    produce(spark, lake.prefix + "heart_rate", [message(recent), message(old)])
    exit_code, metrics = run_ingest(spark, lake)
    assert exit_code == 0 and len(rows(spark, lake)) == 2
    assert spark.table(f"{lake.namespace}.heart_rate.partitions").count() == 2
    assert total(metrics, "days") == 2


def test_restart_resumes_and_fresh_replay_keeps_first_write_metadata(spark, lake):
    reading = event("heart_rate")
    produce(spark, lake.prefix + "heart_rate", [message(reading, delivered_at="2026-10-20T09:00:00.000000Z")])
    run_ingest(spark, lake, checkpoint="a")
    [stored] = rows(spark, lake)

    _, idle = run_ingest(spark, lake, checkpoint="a")  # same checkpoint, nothing new
    assert idle == []

    produce(spark, lake.prefix + "heart_rate", [message(reading, delivered_at="2026-10-20T10:00:00.000000Z")])
    _, resumed = run_ingest(spark, lake, checkpoint="a")  # only the new offset
    assert (total(resumed, "kafka_rows"), total(resumed, "already_stored"), total(resumed, "inserted")) == (1, 1, 0)

    _, replay = run_ingest(spark, lake, checkpoint="b")  # fresh checkpoint: everything again
    assert (total(replay, "kafka_rows"), total(replay, "inserted")) == (2, 0)
    [after] = rows(spark, lake)
    assert (after.simulated_delivery_at, after.published_at, after.ingested_at) == \
           (stored.simulated_delivery_at, stored.published_at, stored.ingested_at)


def test_replay_after_iceberg_commit_but_before_checkpoint_commit(spark, lake):
    """Controlled simulation: delete the last Spark commit-log entry, so the batch whose MERGE
    already committed looks unfinished. Spark replays it from the logged offsets."""
    readings = [event("heart_rate", start=T0 + timedelta(minutes=minute)) for minute in range(3)]
    produce(spark, lake.prefix + "heart_rate", [message(reading) for reading in readings])
    _, first = run_ingest(spark, lake, checkpoint="a")
    assert total(first, "inserted") == 3
    commits = f"{lake.checkpoints}/a/heart_rate/commits"
    last = max(int(os.path.basename(path)) for path in glob.glob(f"{commits}/[0-9]*"))
    for path in (f"{commits}/{last}", f"{commits}/.{last}.crc"):
        if os.path.exists(path):
            os.remove(path)
    _, replay = run_ingest(spark, lake, checkpoint="a")
    assert [batch["batch_id"] for batch in replay] == [last], "the same batch id is re-executed"
    assert (total(replay, "kafka_rows"), total(replay, "already_stored"), total(replay, "inserted")) == (3, 3, 0)
    assert len(rows(spark, lake)) == 3


def test_merge_conditions_pruning(spark, lake):
    """Compare scan metrics of the three MERGE conditions for a batch touching one of 5 days."""
    events_per_day = 20
    for day_offset in range(5):  # one commit per day -> files in 5 partitions
        day_events = [event("heart_rate", user=f"user-{user_number:04d}",
                            start=T0 + timedelta(days=day_offset, minutes=user_number))
                      for user_number in range(events_per_day)]
        produce(spark, lake.prefix + "heart_rate", [message(day_event) for day_event in day_events])
        run_ingest(spark, lake)
    table = f"{lake.namespace}.heart_rate"
    replay = spark.table(table).where(f"event_time >= TIMESTAMP '{(T0 + timedelta(days=4)).date()} 00:00:00'")
    replay.cache().count()
    replay.createOrReplaceTempView("replay_batch")
    days = [(T0 + timedelta(days=4)).date()]
    results = {}
    for condition in ("id", "id_time", "id_time_days"):
        merge_started = time.monotonic()
        merge = spark.sql(ingest.merge_sql(table, "replay_batch", "heart_rate", days, condition))
        results[condition] = dict(ingest.scan_metrics(merge), seconds=round(time.monotonic() - merge_started, 2))
    print("\nMERGE pruning:", results)
    # Without a literal day predicate the anti-join reads every file (no runtime filtering for
    # the append plan). With it, only the touched day's files (one fifth of the table).
    assert results["id"]["files"] == results["id_time"]["files"] > 0
    assert results["id_time_days"]["files"] * 5 == results["id"]["files"]
    assert results["id_time_days"]["rows"] * 5 == results["id"]["rows"]
    assert len(rows(spark, lake)) == 100, "replayed rows were not inserted again by any condition"


def test_existing_tables_get_missing_metadata_columns(spark, lake):
    table = f"{lake.namespace}.steps"
    spark.sql(f"DROP TABLE {table} PURGE")
    spark.sql(f"CREATE TABLE {table} (event_id STRING, user_id STRING, interval_start TIMESTAMP, "
              f"interval_end TIMESTAMP, utc_offset_minutes SMALLINT, step_count INT, ingested_at TIMESTAMP) USING iceberg")
    spark.sql(f"INSERT INTO {table} VALUES ('x', 'u', TIMESTAMP '2026-10-20 08:00:00', TIMESTAMP '2026-10-20 08:05:00', 0, 1, NULL)")
    ingest.ensure_tables(spark, lake.namespace)
    columns = spark.table(table).columns
    assert {"simulated_delivery_at", "published_at", "ingested_at"} <= set(columns)
    assert spark.table(table).where("simulated_delivery_at IS NULL").count() == 1


def test_failure_in_one_query_stops_all_and_returns_nonzero(spark, lake):
    for metric in ingest.METRICS:
        produce(spark, lake.prefix + metric, [message(event(metric))])
    spark.sql(f"DROP TABLE {lake.namespace}.steps PURGE")  # the steps MERGE will fail
    exit_code, _ = run_ingest(spark, lake, metrics=ingest.METRICS)
    assert exit_code == 1
    assert not any(query.isActive for query in spark.streams.active)


def start_process(env: dict):
    """Run ingestion like the container does: `python ingest.py` (Python launches the JVM).
    Python and JVM output are merged into stdout."""
    return subprocess.Popen(["python", "/opt/app/ingestion/ingest.py"], env={**os.environ, **env},
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


def env_for(lake, **extra):
    return {"KAFKA_BOOTSTRAP": BOOTSTRAP, "INGEST_TOPIC_PREFIX": lake.prefix, "INGEST_NAMESPACE": lake.namespace,
            "INGEST_CHECKPOINT_ROOT": f"{lake.checkpoints}/process", "INGEST_TRIGGER": "availableNow", **extra}


def test_catalog_unavailable_exits_nonzero(lake):
    unreachable_catalog = "--conf spark.sql.catalog.lake.uri=http://iceberg-rest:1 pyspark-shell"
    ingestion_process = start_process(env_for(lake, PYSPARK_SUBMIT_ARGS=unreachable_catalog))
    output, _ = ingestion_process.communicate(timeout=SUBPROCESS_TIMEOUT)
    assert ingestion_process.returncode != 0, output[-2000:]


def test_kafka_unavailable_exits_nonzero(spark, lake):
    produce(spark, lake.prefix + "heart_rate", [message(event("heart_rate"))])
    ingestion_process = start_process(env_for(lake, KAFKA_BOOTSTRAP="localhost:1", INGEST_KAFKA_TIMEOUT_MS="5000"))
    output, _ = ingestion_process.communicate(timeout=SUBPROCESS_TIMEOUT)
    assert ingestion_process.returncode == 1, output[-2000:]
    # Every query points at the unreachable broker; whichever times out first is reported.
    assert re.search(r"query ingest_\w+ failed", output) and "TimeoutException" in output, output[-2000:]


def test_sigterm_stops_all_queries_within_grace_period(spark, lake):
    for metric in ingest.METRICS:
        produce(spark, lake.prefix + metric, [message(event(metric))])
    ingestion_process = start_process(env_for(lake, INGEST_TRIGGER="2 seconds"))
    lines, seen_batch = [], threading.Event()

    def read_output():
        for line in ingestion_process.stdout:
            lines.append(line)
            if " batch metric=" in line:
                seen_batch.set()
    reader = threading.Thread(target=read_output, daemon=True)
    reader.start()
    assert seen_batch.wait(SUBPROCESS_TIMEOUT), "".join(lines[-50:])
    time.sleep(3)  # let further triggers run so a batch may be in flight
    sent = time.monotonic()
    ingestion_process.send_signal(signal.SIGTERM)
    ingestion_process.wait(timeout=SUBPROCESS_TIMEOUT)
    elapsed = time.monotonic() - sent
    reader.join(timeout=10)
    stopped = next(line for line in lines if "stopped queries in" in line)
    print("\nshutdown:", round(elapsed, 1), "s |", stopped.strip())
    assert ingestion_process.returncode == 0, "".join(lines[-50:])
    assert elapsed < 75, "fits the Compose stop_grace_period"
    assert spark.table(f"{lake.namespace}.heart_rate").count() == 1
