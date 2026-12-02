"""Spark Structured Streaming ingestion: Kafka -> validate -> dedupe -> insert-only MERGE -> Iceberg.

One streaming query per metric, each with its own checkpoint. Every micro-batch:
  1. parse the Kafka record (key, value, headers, partition, offset, timestamp) with an
     explicit schema, and assign at most one rejection reason per row (native SQL, no UDFs)
  2. count rejections by reason (logged with Kafka coordinates, never payloads)
  3. deduplicate valid rows by event_id, keeping the first copy by (partition, offset)
  4. classify duplicates vs conflicting payloads, within the batch and against stored rows
  5. insert-only MERGE, with the touched days as literal predicates for partition pruning

Guarantee (assumptions in docs/technical-reference.md "Ingestion"): at most one row per event_id, first write
wins (payload and metadata), with a single writer per table. Not end-to-end exactly-once.
"""

import logging
import os
import signal
import sys
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

log = logging.getLogger("ingest")

METRICS = ("heart_rate", "steps", "sleep_stages")
METADATA_COLUMNS = ("simulated_delivery_at", "published_at", "ingested_at")
GENERATOR_NAMESPACE_HEX = "5d1c6a8e3f0b4c2a9e576b8f1a2d4c90"  # must equal generator device.NAMESPACE
SCHEMA_VERSION = "1"
MAX_PRUNE_DAYS = 31        # beyond this, the MERGE uses one min..max range instead of one range per day
SQL_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "sql")

UUID_RE = "^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"
# ISO-8601 with an explicit zone. Zone-less strings are ambiguous and rejected.
# Written without backslashes: Spark SQL string literals process escapes, so \d would become d.
TIMESTAMP_RE = "^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$"
CANONICAL_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'"   # the generator's identity format (session is UTC)

# Per metric: JSON schema (timestamps parsed as strings first), timestamp fields, start field,
# payload columns with their table types, and the metric-specific value rule.
SPECS = {
    "heart_rate": {
        "json": "event_id STRING, user_id STRING, event_time STRING, utc_offset_minutes INT, "
                "bpm INT, activity_context STRING",
        "timestamps": ["event_time"],
        "start": "event_time",
        "payload": {"event_id": "STRING", "user_id": "STRING", "event_time": "TIMESTAMP",
                    "utc_offset_minutes": "SMALLINT", "bpm": "SMALLINT", "activity_context": "STRING"},
        "rule": "bpm BETWEEN 25 AND 250 AND activity_context IN ('sleep', 'rest', 'walk', 'workout')",
    },
    "steps": {
        "json": "event_id STRING, user_id STRING, interval_start STRING, interval_end STRING, "
                "utc_offset_minutes INT, step_count INT",
        "timestamps": ["interval_start", "interval_end"],
        "start": "interval_start",
        "payload": {"event_id": "STRING", "user_id": "STRING", "interval_start": "TIMESTAMP",
                    "interval_end": "TIMESTAMP", "utc_offset_minutes": "SMALLINT", "step_count": "INT"},
        "rule": "interval_end > interval_start "
                "AND interval_end <= interval_start + INTERVAL 10 MINUTES "
                "AND step_count >= 0 "
                "AND to_date(timestampadd(MINUTE, utc_offset_minutes, interval_start)) = "
                "    to_date(timestampadd(MINUTE, utc_offset_minutes, interval_end - INTERVAL 1 MICROSECOND))",
    },
    "sleep_stages": {
        "json": "event_id STRING, user_id STRING, session_id STRING, stage_start STRING, "
                "stage_end STRING, utc_offset_minutes INT, stage STRING",
        "timestamps": ["stage_start", "stage_end"],
        "start": "stage_start",
        "payload": {"event_id": "STRING", "user_id": "STRING", "session_id": "STRING",
                    "stage_start": "TIMESTAMP", "stage_end": "TIMESTAMP",
                    "utc_offset_minutes": "SMALLINT", "stage": "STRING"},
        "rule": "stage_end > stage_start AND stage_end <= stage_start + INTERVAL 4 HOURS "
                f"AND stage IN ('wake', 'n1', 'n2', 'n3', 'rem') AND session_id RLIKE '{UUID_RE}'",
    },
}

# Recent per-batch metrics, bounded. Kept for tests and debugging only.
BATCH_METRICS: deque = deque(maxlen=200)


@dataclass
class Config:
    bootstrap: str = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
    topic_prefix: str = os.environ.get("INGEST_TOPIC_PREFIX", "health.")
    namespace: str = os.environ.get("INGEST_NAMESPACE", "lake.health")
    checkpoint_root: str = os.environ.get("INGEST_CHECKPOINT_ROOT", "/checkpoints/ingest")
    trigger: str = os.environ.get("INGEST_TRIGGER", "30 seconds")     # or "availableNow"
    max_offsets_per_trigger: int = int(os.environ.get("INGEST_MAX_OFFSETS", "100000"))
    merge_condition: str = os.environ.get("INGEST_MERGE_CONDITION", "id_time_days")  # id | id_time | id_time_days
    kafka_timeout_ms: int = int(os.environ.get("INGEST_KAFKA_TIMEOUT_MS", "30000"))
    # Test-only (reliability deep dive): "<metric>:<batch_id>" crashes the process once, right
    # after that batch's Iceberg commit and before Spark's checkpoint commit. Empty = disabled.
    fault_after_commit: str = os.environ.get("INGEST_FAULT_AFTER_COMMIT", "")
    metrics: tuple = field(default=METRICS)


# ----------------------------------------------------------------------------- validation

def uuid5_sql(name_expr: str) -> str:
    """SQL expression computing uuid5(generator namespace, name). Native functions only."""
    digest = f"sha1(concat(unhex('{GENERATOR_NAMESPACE_HEX}'), encode({name_expr}, 'UTF-8')))"
    # RFC 4122 layout: version nibble forced to 5, variant bits of the 4th group forced to 10xx.
    time_low = f"substr({digest}, 1, 8)"
    time_mid = f"substr({digest}, 9, 4)"
    time_high_and_version = f"concat('5', substr({digest}, 14, 3))"
    variant_nibble = f"lower(hex((cast(conv(substr({digest}, 17, 1), 16, 10) AS INT) & 3) | 8))"
    clock_seq = f"concat({variant_nibble}, substr({digest}, 18, 3))"
    node = f"substr({digest}, 21, 12)"
    return f"concat_ws('-', {time_low}, {time_mid}, {time_high_and_version}, {clock_seq}, {node})"


def parse_and_validate(records: DataFrame, metric: str) -> DataFrame:
    """Kafka records -> typed columns + `_reason` (NULL when valid). Never raises on bad data."""
    spec = SPECS[metric]
    timestamp_fields = spec["timestamps"]
    headers_named = "filter(coalesce(headers, array()), header -> header.key = '{}')"
    schema_version_headers = headers_named.format("schema_version")
    delivery_headers = headers_named.format("simulated_delivery_at")
    parsed = records.selectExpr(
        "CAST(key AS STRING) AS _key",
        "CAST(value AS STRING) AS _value",
        "partition", "offset",
        "timestamp AS published_at",
        f"size({schema_version_headers}) AS _schema_version_count",
        f"CAST(try_element_at({schema_version_headers}, 1).value AS STRING) AS _schema_version",
        f"size({delivery_headers}) AS _delivery_header_count",
        f"CAST(try_element_at({delivery_headers}, 1).value AS STRING) AS _raw_simulated_delivery_at",
        f"from_json(CAST(value AS STRING), '{spec['json']}') AS _event",
    ).selectExpr("*", "_event.*").drop("_event")

    for field_name in timestamp_fields:  # keep the raw string for format checks; parse without ever raising (ANSI on)
        parsed = (parsed.withColumnRenamed(field_name, f"_raw_{field_name}")
                  .withColumn(field_name, F.expr(f"try_to_timestamp(_raw_{field_name})")))
    parsed = parsed.withColumn("simulated_delivery_at", F.expr("try_to_timestamp(_raw_simulated_delivery_at)"))

    required_columns = ([column for column in spec["payload"] if column not in timestamp_fields]
                        + [f"_raw_{field_name}" for field_name in timestamp_fields])
    any_missing = " OR ".join(f"{column} IS NULL" for column in required_columns)
    any_invalid_timestamp = " OR ".join(
        f"NOT _raw_{field_name} RLIKE '{TIMESTAMP_RE}' OR {field_name} IS NULL" for field_name in timestamp_fields)
    start = spec["start"]
    expected_id = uuid5_sql(f"concat('{metric}|', user_id, '|', date_format({start}, \"{CANONICAL_FORMAT}\"))")

    reason = f"""CASE
        WHEN _value IS NULL OR try_parse_json(_value) IS NULL THEN 'malformed_json'
        WHEN _key IS NULL OR _key = '' THEN 'missing_key'
        WHEN _schema_version_count > 1 OR _delivery_header_count > 1 THEN 'ambiguous_header'
        WHEN NOT (_schema_version <=> '{SCHEMA_VERSION}') THEN 'unsupported_schema_version'
        WHEN _delivery_header_count = 0 OR NOT _raw_simulated_delivery_at RLIKE '{TIMESTAMP_RE}'
             OR simulated_delivery_at IS NULL THEN 'invalid_metadata'
        WHEN {any_missing} THEN 'missing_field'
        WHEN {any_invalid_timestamp} THEN 'invalid_timestamp'
        WHEN _key <> user_id THEN 'key_mismatch'
        WHEN NOT event_id RLIKE '{UUID_RE}' THEN 'invalid_event_id'
        WHEN event_id <> {expected_id} THEN 'identity_mismatch'
        WHEN NOT (utc_offset_minutes BETWEEN -720 AND 840 AND utc_offset_minutes % 15 = 0) THEN 'invalid_offset'
        WHEN NOT ({spec['rule']}) THEN 'invalid_value'
    END"""
    return parsed.withColumn("_reason", F.expr(reason))


def table_columns(metric: str) -> list[str]:
    return list(SPECS[metric]["payload"]) + list(METADATA_COLUMNS)


def first_copies(valid: DataFrame, metric: str, ingested_at: datetime) -> DataFrame:
    """One row per event_id: the first copy by (partition, offset), payload cast to table types."""
    by_kafka_position = Window.partitionBy("event_id").orderBy("partition", "offset")
    payload = SPECS[metric]["payload"]
    payload_columns = [F.col(column).cast(table_type).alias(column) for column, table_type in payload.items()]
    return (valid.withColumn("_copy_number", F.row_number().over(by_kafka_position))
            .where("_copy_number = 1")
            .select(*payload_columns,
                    "simulated_delivery_at", "published_at",
                    F.lit(ingested_at).cast("timestamp").alias("ingested_at")))


# ----------------------------------------------------------------------------- merge

def day_predicate(column: str, days: list) -> str:
    """Literal ranges for the touched UTC days. Bounded: falls back to one range if too many."""
    days = sorted(days)

    def day_range(first_day: date, last_day: date) -> str:
        day_after_last = last_day + timedelta(days=1)
        return (f"({column} >= TIMESTAMP '{first_day} 00:00:00' "
                f"AND {column} < TIMESTAMP '{day_after_last} 00:00:00')")

    if len(days) > MAX_PRUNE_DAYS:
        return day_range(days[0], days[-1])
    return "(" + " OR ".join(day_range(day, day) for day in days) + ")"


def merge_sql(table: str, view: str, metric: str, days: list, condition: str) -> str:
    """Insert-only MERGE of the batch view `s` into the table `t` (first write wins)."""
    start = SPECS[metric]["start"]
    match_condition = "t.event_id = s.event_id"
    if condition in ("id_time", "id_time_days"):
        match_condition += f" AND t.{start} = s.{start}"          # implied by validated identity
    if condition == "id_time_days":
        match_condition += f" AND {day_predicate('t.' + start, days)}"  # literal predicate: Iceberg prunes partitions
    columns = table_columns(metric)
    column_list = ", ".join(columns)
    source_values = ", ".join("s." + column for column in columns)
    return (f"MERGE INTO {table} t USING {view} s ON {match_condition} "
            f"WHEN NOT MATCHED THEN INSERT ({column_list}) VALUES ({source_values})")


def scan_metrics(dataframe: DataFrame) -> dict:
    """Iceberg scan metrics of an executed query.

    files/bytes: data files selected by Iceberg planning and their total size (an upper bound:
    Parquet column pruning reads less). rows: rows the scan returned. Bytes actually read
    from storage are not available from the plan.
    """
    totals = {"files": 0, "bytes": 0, "rows": 0, "skipped_manifests": 0}
    # Wrappers to look through. With AQE, executed stages can sit behind LogicalQueryStage nodes,
    # e.g. when an empty anti-join result is replaced by an EmptyRelation.
    unwrap = {"CommandResultExec": "commandPhysicalPlan", "AdaptiveSparkPlanExec": "executedPlan",
              "LogicalQueryStage": "physicalPlan", "EmptyRelationExec": "logical", "ReusedExchangeExec": "child"}
    java_system = dataframe.sparkSession.sparkContext._jvm.java.lang.System
    pending_nodes = [dataframe._jdf.queryExecution().executedPlan()]
    visited = set()
    while pending_nodes:
        node = pending_nodes.pop()
        identity = java_system.identityHashCode(node)
        if identity in visited:
            continue
        visited.add(identity)
        node_class = node.getClass().getSimpleName()
        if node_class in unwrap:
            pending_nodes.append(getattr(node, unwrap[node_class])())
        elif node_class.endswith("QueryStageExec"):
            pending_nodes.append(node.plan())
        else:
            children = node.children().iterator()
            while children.hasNext():
                pending_nodes.append(children.next())
            if node_class == "BatchScanExec":  # Iceberg table scans (the batch itself is a cached in-memory relation)
                node_metrics = node.metrics()

                def metric_value(name: str) -> int:
                    return node_metrics.apply(name).value() if node_metrics.contains(name) else 0

                totals["files"] += metric_value("resultDataFiles")
                totals["bytes"] += metric_value("totalDataFileSize")
                totals["rows"] += metric_value("numOutputRows")
                totals["skipped_manifests"] += metric_value("skippedDataManifests")
    return totals


# ----------------------------------------------------------------------------- micro-batch

def process_batch(records: DataFrame, batch_id: int, metric: str, config: Config) -> dict:
    """Validate, dedupe and MERGE one micro-batch. Returns (and records) the batch metrics."""
    spark = records.sparkSession
    spec = SPECS[metric]
    table = f"{config.namespace}.{metric}"
    started = time.monotonic()
    ingested_at = datetime.now(UTC)  # one value per batch; current_timestamp() would differ per Spark job
    timings: dict[str, float] = {}
    batch_metrics: dict = {"metric": metric, "batch_id": batch_id}

    parsed = parse_and_validate(records, metric).persist()
    view = f"_batch_{metric}"
    try:
        # Action 1: rows by reason (NULL = valid), with up to 3 Kafka positions per rejection reason.
        step_started = time.monotonic()
        kafka_positions = F.sort_array(F.collect_list(F.struct("partition", "offset")))
        rows_by_reason = (parsed.groupBy("_reason")
                          .agg(F.count("*").alias("row_count"),
                               F.slice(kafka_positions, 1, 3).alias("sample_positions"))
                          .collect())
        timings["validate"] = time.monotonic() - step_started
        batch_metrics["kafka_rows"] = sum(group.row_count for group in rows_by_reason)
        batch_metrics["rejected"] = {group._reason: group.row_count for group in rows_by_reason if group._reason}
        for group in rows_by_reason:
            if group._reason:
                samples = [f"{config.topic_prefix}{metric}/{position.partition}/{position.offset}"
                           for position in group.sample_positions]
                log.warning("rejected metric=%s batch=%d reason=%s count=%d sample=%s", metric, batch_id,
                            group._reason, group.row_count, samples)
        valid = parsed.where("_reason IS NULL")
        batch_metrics["valid"] = batch_metrics["kafka_rows"] - sum(batch_metrics["rejected"].values())
        if batch_metrics["valid"] == 0:
            return _finish(batch_metrics, timings, started)

        # Action 2: duplicates vs conflicts inside the batch, touched days, latency.
        step_started = time.monotonic()
        payload_columns = list(spec["payload"])
        first_by_kafka_position = F.struct("partition", "offset")
        per_event = valid.groupBy("event_id").agg(
            F.count("*").alias("copies"),
            F.size(F.collect_set(F.struct(*payload_columns))).alias("versions"),
            F.to_date(F.min(spec["start"])).alias("day"),
            F.min_by(F.col("published_at"), first_by_kafka_position).alias("published_at"),
            F.min_by(F.col("simulated_delivery_at"), first_by_kafka_position).alias("simulated_delivery_at"),
            F.min(spec["start"]).alias("start"))
        ingestion_latency_s = (F.lit(ingested_at).cast("timestamp").cast("double")
                               - F.col("published_at").cast("double"))
        simulated_delay_s = F.col("simulated_delivery_at").cast("double") - F.col("start").cast("double")
        stats = per_event.agg(
            F.count("*").alias("unique"),
            F.sum(F.when(F.col("versions") == 1, F.col("copies") - 1).otherwise(0)).alias("duplicates"),
            F.sum(F.when(F.col("versions") > 1, F.col("copies") - 1).otherwise(0)).alias("conflicts"),
            F.collect_set("day").alias("days"),
            F.percentile_approx(ingestion_latency_s, 0.5).alias("latency_p50"),
            F.max(ingestion_latency_s).alias("latency_max"),
            F.max(simulated_delay_s).alias("sim_delay_max"),
        ).first()
        timings["dedupe_stats"] = time.monotonic() - step_started
        days = list(stats.days)
        batch_metrics.update(
            unique=stats.unique, in_batch_duplicates=stats.duplicates, in_batch_conflicts=stats.conflicts,
            days=len(days), latency_p50_s=round(stats.latency_p50, 1),
            latency_max_s=round(stats.latency_max, 1), sim_delay_max_s=round(stats.sim_delay_max))

        batch = first_copies(valid, metric, ingested_at)
        batch.createOrReplaceTempView(view)

        # Action 3: already-stored ids (duplicates vs conflicting payloads), pruned to touched days.
        step_started = time.monotonic()
        start = spec["start"]
        payload_differs = " OR ".join(
            f"NOT (s.{column} <=> t.{column})" for column in payload_columns if column != "event_id")
        lookup = spark.sql(
            f"SELECT count(*) AS stored, "
            f"coalesce(sum(CASE WHEN {payload_differs} THEN 1 ELSE 0 END), 0) AS conflicts "
            f"FROM {view} s JOIN {table} t ON t.event_id = s.event_id AND t.{start} = s.{start} "
            f"AND {day_predicate('t.' + start, days)}")
        stored = lookup.first()
        timings["lookup"] = time.monotonic() - step_started
        batch_metrics.update(already_stored=stored.stored, stored_conflicts=stored.conflicts,
                             inserted=stats.unique - stored.stored, lookup_scan=scan_metrics(lookup))

        # Action 4: insert-only MERGE (first write wins).
        step_started = time.monotonic()
        merge = spark.sql(merge_sql(table, view, metric, days, config.merge_condition))
        timings["merge"] = time.monotonic() - step_started
        batch_metrics["merge_scan"] = scan_metrics(merge)
        if batch_metrics["stored_conflicts"] or batch_metrics["in_batch_conflicts"]:
            log.warning("conflicting payloads metric=%s batch=%d in_batch=%d stored=%d (first write kept)",
                        metric, batch_id, batch_metrics["in_batch_conflicts"], batch_metrics["stored_conflicts"])
        finished_metrics = _finish(batch_metrics, timings, started)
        crash_if_fault_requested(metric, batch_id, config)
        return finished_metrics
    finally:
        spark.catalog.dropTempView(view)
        parsed.unpersist()


def crash_if_fault_requested(metric: str, batch_id: int, config: Config) -> None:
    """Test-only fault injection: simulate a process crash between the Iceberg commit (done)
    and the checkpoint commit (Spark records the batch only after this function returns).

    Fires at most once per checkpoint root: a marker file is written first, so the restarted
    process skips the fault and recovers instead of crashing in a loop.
    """
    if not config.fault_after_commit or config.fault_after_commit != f"{metric}:{batch_id}":
        return
    marker_path = os.path.join(config.checkpoint_root, f"fault-injected-{metric}-{batch_id}")
    if os.path.exists(marker_path):
        return
    os.makedirs(config.checkpoint_root, exist_ok=True)
    with open(marker_path, "w") as marker_file:
        marker_file.write(datetime.now(UTC).isoformat())
    log.warning("FAULT INJECTION metric=%s batch=%d: exiting after the Iceberg commit, before the checkpoint commit",
                metric, batch_id)
    logging.shutdown()
    os._exit(1)  # no cleanup, like a killed process


def _finish(batch_metrics: dict, timings: dict, started: float) -> dict:
    batch_metrics["seconds"] = {step: round(seconds, 2) for step, seconds in timings.items()}
    batch_metrics["seconds"]["total"] = round(time.monotonic() - started, 2)
    BATCH_METRICS.append(batch_metrics)
    log.info("batch %s", " ".join(f"{name}={value}" for name, value in batch_metrics.items()))
    return batch_metrics


# ----------------------------------------------------------------------------- queries

def run_sql_file(spark: SparkSession, name: str, namespace: str) -> None:
    """Run the statements of sql/<name>, split on ';' (files keep semicolons out of comments)."""
    with open(os.path.join(SQL_DIR, name)) as sql_file:
        sql_text = sql_file.read().replace("lake.health", namespace)
    for statement in sql_text.split(";"):
        code_lines = [line for line in statement.splitlines() if not line.strip().startswith("--")]
        body = "\n".join(code_lines).strip()
        if body:
            spark.sql(body)


def ensure_tables(spark: SparkSession, namespace: str) -> None:
    """Create tables (idempotent), add metadata columns missing from older table versions,
    and (re)create the analytical views."""
    run_sql_file(spark, "schema.sql", namespace)
    for metric in METRICS:
        table = f"{namespace}.{metric}"
        existing_columns = spark.table(table).columns
        missing = [column for column in METADATA_COLUMNS if column not in existing_columns]
        if missing:  # CREATE TABLE IF NOT EXISTS does not migrate an existing table
            new_columns = ", ".join(column + " TIMESTAMP" for column in missing)
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({new_columns})")
            log.info("migrated %s: added %s", table, missing)
    run_sql_file(spark, "views.sql", namespace)


def start_query(spark: SparkSession, metric: str, config: Config):
    """Start the streaming query of one metric, with its own checkpoint."""
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", config.bootstrap)
              .option("subscribe", config.topic_prefix + metric)
              .option("startingOffsets", "earliest")   # only used by a new checkpoint
              .option("includeHeaders", "true")
              .option("failOnDataLoss", "true")         # fail loudly if retention deleted unread data
              .option("maxOffsetsPerTrigger", config.max_offsets_per_trigger)
              .option("kafka.default.api.timeout.ms", config.kafka_timeout_ms)
              .option("kafka.request.timeout.ms", min(config.kafka_timeout_ms, 30000))
              .load())
    writer = (stream.writeStream.queryName(f"ingest_{metric}")
              .option("checkpointLocation", f"{config.checkpoint_root}/{metric}")
              .foreachBatch(lambda batch_records, batch_id: process_batch(batch_records, batch_id, metric, config)))
    if config.trigger == "availableNow":
        writer = writer.trigger(availableNow=True)
    else:
        writer = writer.trigger(processingTime=config.trigger)
    return writer.start()


def stop_all(queries) -> dict:
    """Stop all queries in parallel. In-flight batches are cancelled, not drained: they were not
    checkpointed, so they replay after restart (safe because the MERGE is idempotent)."""
    durations = {}

    def stop(query) -> None:
        stop_started = time.monotonic()
        try:
            query.stop()
        except Exception as error:  # noqa: BLE001 - report and keep stopping the others
            log.error("stopping %s failed: %s", query.name, error)
        durations[query.name] = round(time.monotonic() - stop_started, 1)

    threads = [threading.Thread(target=stop, args=(query,)) for query in queries]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return durations


def run(config: Config, stop: threading.Event, spark: SparkSession | None = None, create_tables: bool = True) -> int:
    """Start one query per metric and supervise them. Returns the process exit code."""
    spark = spark or (SparkSession.builder.appName("health-ingestion")
                      .config("spark.sql.streaming.stopTimeout", "30000").getOrCreate())
    if create_tables:
        ensure_tables(spark, config.namespace)
    queries = [start_query(spark, metric, config) for metric in config.metrics]
    log.info("started queries=%s trigger=%s max_offsets=%d merge_condition=%s", [query.name for query in queries],
             config.trigger, config.max_offsets_per_trigger, config.merge_condition)
    exit_code, last_progress = 0, time.monotonic()
    try:
        while not stop.is_set():
            failed = [query for query in queries if query.exception() is not None]
            if failed:
                for query in failed:
                    log.error("query %s failed: %s", query.name, query.exception())
                exit_code = 1
                break
            if not any(query.isActive for query in queries):
                break  # availableNow: all caught up
            if time.monotonic() - last_progress >= 30:
                last_progress = time.monotonic()
                for query in queries:
                    _log_progress(query)
            stop.wait(1.0)
    finally:
        stopping_started = time.monotonic()
        durations = stop_all(queries)
        log.info("stopped queries in %.1fs per_query=%s exit_code=%d",
                 time.monotonic() - stopping_started, durations, exit_code)
    return exit_code


def _log_progress(query) -> None:
    progress = query.lastProgress
    if not progress:
        return
    first_source = (progress.get("sources") or [{}])[0]
    offsets_behind = first_source.get("metrics", {}).get("maxOffsetsBehindLatest")
    log.info("progress query=%s batch=%s input_rows=%s input_rps=%.0f processed_rps=%.0f trigger_ms=%s "
             "max_offsets_behind=%s",
             query.name, progress.get("batchId"), progress.get("numInputRows"),
             progress.get("inputRowsPerSecond") or 0, progress.get("processedRowsPerSecond") or 0,
             progress.get("durationMs", {}).get("triggerExecution"), offsets_behind)


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    stop = threading.Event()

    def request_stop(signum: int, _frame) -> None:
        log.info("signal %d: stopping", signum)
        stop.set()

    for stop_signal in (signal.SIGTERM, signal.SIGINT):
        signal.signal(stop_signal, request_stop)
    return run(Config(), stop)


if __name__ == "__main__":
    sys.exit(main())
