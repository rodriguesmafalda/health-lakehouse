"""Spark Structured Streaming ingestion: Kafka -> validate -> dedupe -> insert-only MERGE -> Iceberg.

One streaming query per metric, each with its own checkpoint. Every micro-batch:
  1. parse the Kafka record (key, value, headers, partition, offset, timestamp) with an
     explicit schema, and assign at most one rejection reason per row (native SQL, no UDFs)
  2. count rejections by reason (logged with Kafka coordinates, never payloads)
  3. deduplicate valid rows by event_id, keeping the first copy by (partition, offset)
  4. classify duplicates vs conflicting payloads, within the batch and against stored rows
  5. insert-only MERGE, with the touched days as literal predicates for partition pruning

Guarantee (assumptions in README "Ingestion"): at most one row per event_id, first write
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
from datetime import datetime, timedelta, timezone

UTC = timezone.utc  # Python 3.10 in the Spark image has no datetime.UTC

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
    metrics: tuple = field(default=METRICS)


# ----------------------------------------------------------------------------- validation

def uuid5_sql(name_expr: str) -> str:
    """SQL expression computing uuid5(generator namespace, name). Native functions only."""
    h = f"sha1(concat(unhex('{GENERATOR_NAMESPACE_HEX}'), encode({name_expr}, 'UTF-8')))"
    return (f"concat_ws('-', substr({h}, 1, 8), substr({h}, 9, 4), concat('5', substr({h}, 14, 3)), "
            f"concat(lower(hex((cast(conv(substr({h}, 17, 1), 16, 10) AS INT) & 3) | 8)), substr({h}, 18, 3)), "
            f"substr({h}, 21, 12))")


def parse_and_validate(records: DataFrame, metric: str) -> DataFrame:
    """Kafka records -> typed columns + `_reason` (NULL when valid). Never raises on bad data."""
    spec = SPECS[metric]
    ts_fields = spec["timestamps"]
    header = "filter(coalesce(headers, array()), h -> h.key = '{}')"
    parsed = records.selectExpr(
        "CAST(key AS STRING) AS _key",
        "CAST(value AS STRING) AS _value",
        "partition", "offset",
        "timestamp AS published_at",
        f"size({header.format('schema_version')}) AS _sv_count",
        f"CAST(try_element_at({header.format('schema_version')}, 1).value AS STRING) AS _sv",
        f"size({header.format('simulated_delivery_at')}) AS _sd_count",
        f"CAST(try_element_at({header.format('simulated_delivery_at')}, 1).value AS STRING) AS _sd_raw",
        f"from_json(CAST(value AS STRING), '{spec['json']}') AS e",
    ).selectExpr("*", "e.*").drop("e")

    for f in ts_fields:  # keep the raw string for format checks; parse without ever raising (ANSI on)
        parsed = parsed.withColumnRenamed(f, f"_raw_{f}").withColumn(f, F.expr(f"try_to_timestamp(_raw_{f})"))
    parsed = parsed.withColumn("simulated_delivery_at", F.expr("try_to_timestamp(_sd_raw)"))

    required = [c for c in spec["payload"] if c not in ts_fields] + [f"_raw_{f}" for f in ts_fields]
    missing = " OR ".join(f"{c} IS NULL" for c in required)
    bad_ts = " OR ".join(f"NOT _raw_{f} RLIKE '{TIMESTAMP_RE}' OR {f} IS NULL" for f in ts_fields)
    start = spec["start"]
    expected_id = uuid5_sql(f"concat('{metric}|', user_id, '|', date_format({start}, \"{CANONICAL_FORMAT}\"))")

    reason = f"""CASE
        WHEN _value IS NULL OR try_parse_json(_value) IS NULL THEN 'malformed_json'
        WHEN _key IS NULL OR _key = '' THEN 'missing_key'
        WHEN _sv_count > 1 OR _sd_count > 1 THEN 'ambiguous_header'
        WHEN NOT (_sv <=> '{SCHEMA_VERSION}') THEN 'unsupported_schema_version'
        WHEN _sd_count = 0 OR NOT _sd_raw RLIKE '{TIMESTAMP_RE}' OR simulated_delivery_at IS NULL THEN 'invalid_metadata'
        WHEN {missing} THEN 'missing_field'
        WHEN {bad_ts} THEN 'invalid_timestamp'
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
    first = Window.partitionBy("event_id").orderBy("partition", "offset")
    payload = SPECS[metric]["payload"]
    return (valid.withColumn("_rn", F.row_number().over(first)).where("_rn = 1")
            .select(*[F.col(c).cast(t).alias(c) for c, t in payload.items()],
                    "simulated_delivery_at", "published_at",
                    F.lit(ingested_at).cast("timestamp").alias("ingested_at")))


# ----------------------------------------------------------------------------- merge

def day_predicate(column: str, days: list) -> str:
    """Literal ranges for the touched UTC days. Bounded: falls back to one range if too many."""
    days = sorted(days)
    def rng(a, b):
        return f"({column} >= TIMESTAMP '{a} 00:00:00' AND {column} < TIMESTAMP '{b + timedelta(days=1)} 00:00:00')"
    if len(days) > MAX_PRUNE_DAYS:
        return rng(days[0], days[-1])
    return "(" + " OR ".join(rng(d, d) for d in days) + ")"


def merge_sql(table: str, view: str, metric: str, days: list, condition: str) -> str:
    start = SPECS[metric]["start"]
    on = "t.event_id = s.event_id"
    if condition in ("id_time", "id_time_days"):
        on += f" AND t.{start} = s.{start}"          # implied by validated identity
    if condition == "id_time_days":
        on += f" AND {day_predicate('t.' + start, days)}"  # literal predicate: Iceberg prunes partitions
    cols = table_columns(metric)
    return (f"MERGE INTO {table} t USING {view} s ON {on} "
            f"WHEN NOT MATCHED THEN INSERT ({', '.join(cols)}) VALUES ({', '.join('s.' + c for c in cols)})")


def scan_metrics(df: DataFrame) -> dict:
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
    system = df.sparkSession.sparkContext._jvm.java.lang.System
    stack, seen = [df._jdf.queryExecution().executedPlan()], set()
    while stack:
        p = stack.pop()
        identity = system.identityHashCode(p)
        if identity in seen:
            continue
        seen.add(identity)
        cls = p.getClass().getSimpleName()
        if cls in unwrap:
            stack.append(getattr(p, unwrap[cls])())
        elif cls.endswith("QueryStageExec"):
            stack.append(p.plan())
        else:
            children = p.children().iterator()
            while children.hasNext():
                stack.append(children.next())
            if cls == "BatchScanExec":  # Iceberg table scans (the batch itself is a cached in-memory relation)
                m = p.metrics()
                get = lambda k: m.apply(k).value() if m.contains(k) else 0  # noqa: E731
                totals["files"] += get("resultDataFiles")
                totals["bytes"] += get("totalDataFileSize")
                totals["rows"] += get("numOutputRows")
                totals["skipped_manifests"] += get("skippedDataManifests")
    return totals


# ----------------------------------------------------------------------------- micro-batch

def process_batch(records: DataFrame, batch_id: int, metric: str, cfg: Config) -> dict:
    spark = records.sparkSession
    spec = SPECS[metric]
    table = f"{cfg.namespace}.{metric}"
    started = time.monotonic()
    ingested_at = datetime.now(UTC)  # one value per batch; current_timestamp() would differ per Spark job
    timings, m = {}, {"metric": metric, "batch_id": batch_id}

    parsed = parse_and_validate(records, metric).persist()
    view = f"_batch_{metric}"
    try:
        # Action 1: rows by reason (NULL = valid), with up to 3 Kafka positions per rejection reason.
        t = time.monotonic()
        by_reason = (parsed.groupBy("_reason")
                     .agg(F.count("*").alias("n"),
                          F.slice(F.sort_array(F.collect_list(F.struct("partition", "offset"))), 1, 3).alias("at"))
                     .collect())
        timings["validate"] = time.monotonic() - t
        m["kafka_rows"] = sum(r.n for r in by_reason)
        m["rejected"] = {r._reason: r.n for r in by_reason if r._reason}
        for r in by_reason:
            if r._reason:
                log.warning("rejected metric=%s batch=%d reason=%s count=%d sample=%s", metric, batch_id,
                            r._reason, r.n, [f"{cfg.topic_prefix}{metric}/{a.partition}/{a.offset}" for a in r.at])
        valid = parsed.where("_reason IS NULL")
        m["valid"] = m["kafka_rows"] - sum(m["rejected"].values())
        if m["valid"] == 0:
            return _finish(m, timings, started)

        # Action 2: duplicates vs conflicts inside the batch, touched days, latency.
        t = time.monotonic()
        payload_cols = list(spec["payload"])
        per_id = valid.groupBy("event_id").agg(
            F.count("*").alias("copies"),
            F.size(F.collect_set(F.struct(*payload_cols))).alias("versions"),
            F.to_date(F.min(spec["start"])).alias("day"),
            F.min_by(F.col("published_at"), F.struct("partition", "offset")).alias("published_at"),
            F.min_by(F.col("simulated_delivery_at"), F.struct("partition", "offset")).alias("sim"),
            F.min(spec["start"]).alias("start"))
        stats = per_id.agg(
            F.count("*").alias("unique"),
            F.sum(F.when(F.col("versions") == 1, F.col("copies") - 1).otherwise(0)).alias("dups"),
            F.sum(F.when(F.col("versions") > 1, F.col("copies") - 1).otherwise(0)).alias("conflicts"),
            F.collect_set("day").alias("days"),
            F.percentile_approx(F.lit(ingested_at).cast("timestamp").cast("double")
                                - F.col("published_at").cast("double"), 0.5).alias("latency_p50"),
            F.max(F.lit(ingested_at).cast("timestamp").cast("double")
                  - F.col("published_at").cast("double")).alias("latency_max"),
            F.max(F.col("sim").cast("double") - F.col("start").cast("double")).alias("sim_delay_max"),
        ).first()
        timings["dedupe_stats"] = time.monotonic() - t
        days = list(stats.days)
        m.update(unique=stats.unique, in_batch_duplicates=stats.dups, in_batch_conflicts=stats.conflicts,
                 days=len(days), latency_p50_s=round(stats.latency_p50, 1),
                 latency_max_s=round(stats.latency_max, 1), sim_delay_max_s=round(stats.sim_delay_max))

        batch = first_copies(valid, metric, ingested_at)
        batch.createOrReplaceTempView(view)

        # Action 3: already-stored ids (duplicates vs conflicting payloads), pruned to touched days.
        t = time.monotonic()
        start = spec["start"]
        differs = " OR ".join(f"NOT (s.{c} <=> t.{c})" for c in payload_cols if c != "event_id")
        lookup = spark.sql(
            f"SELECT count(*) AS stored, coalesce(sum(CASE WHEN {differs} THEN 1 ELSE 0 END), 0) AS conflicts "
            f"FROM {view} s JOIN {table} t ON t.event_id = s.event_id AND t.{start} = s.{start} "
            f"AND {day_predicate('t.' + start, days)}")
        row = lookup.first()
        timings["lookup"] = time.monotonic() - t
        m.update(already_stored=row.stored, stored_conflicts=row.conflicts,
                 inserted=stats.unique - row.stored, lookup_scan=scan_metrics(lookup))

        # Action 4: insert-only MERGE (first write wins).
        t = time.monotonic()
        merge = spark.sql(merge_sql(table, view, metric, days, cfg.merge_condition))
        timings["merge"] = time.monotonic() - t
        m["merge_scan"] = scan_metrics(merge)
        if m["stored_conflicts"] or m["in_batch_conflicts"]:
            log.warning("conflicting payloads metric=%s batch=%d in_batch=%d stored=%d (first write kept)",
                        metric, batch_id, m["in_batch_conflicts"], m["stored_conflicts"])
        return _finish(m, timings, started)
    finally:
        spark.catalog.dropTempView(view)
        parsed.unpersist()


def _finish(m: dict, timings: dict, started: float) -> dict:
    m["seconds"] = {k: round(v, 2) for k, v in timings.items()}
    m["seconds"]["total"] = round(time.monotonic() - started, 2)
    BATCH_METRICS.append(m)
    log.info("batch %s", " ".join(f"{k}={v}" for k, v in m.items()))
    return m


# ----------------------------------------------------------------------------- queries

def run_sql_file(spark: SparkSession, name: str, namespace: str) -> None:
    """Run the statements of sql/<name>, split on ';' (files keep semicolons out of comments)."""
    with open(os.path.join(SQL_DIR, name)) as f:
        ddl = f.read().replace("lake.health", namespace)
    for statement in ddl.split(";"):
        body = "\n".join(line for line in statement.splitlines() if not line.strip().startswith("--")).strip()
        if body:
            spark.sql(body)


def ensure_tables(spark: SparkSession, namespace: str) -> None:
    """Create tables (idempotent), add metadata columns missing from older table versions,
    and (re)create the analytical views."""
    run_sql_file(spark, "schema.sql", namespace)
    for metric in METRICS:
        table = f"{namespace}.{metric}"
        missing = [c for c in METADATA_COLUMNS if c not in spark.table(table).columns]
        if missing:  # CREATE TABLE IF NOT EXISTS does not migrate an existing table
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({', '.join(c + ' TIMESTAMP' for c in missing)})")
            log.info("migrated %s: added %s", table, missing)
    run_sql_file(spark, "views.sql", namespace)


def start_query(spark: SparkSession, metric: str, cfg: Config):
    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", cfg.bootstrap)
              .option("subscribe", cfg.topic_prefix + metric)
              .option("startingOffsets", "earliest")   # only used by a new checkpoint
              .option("includeHeaders", "true")
              .option("failOnDataLoss", "true")         # fail loudly if retention deleted unread data
              .option("maxOffsetsPerTrigger", cfg.max_offsets_per_trigger)
              .option("kafka.default.api.timeout.ms", cfg.kafka_timeout_ms)
              .option("kafka.request.timeout.ms", min(cfg.kafka_timeout_ms, 30000))
              .load())
    writer = (stream.writeStream.queryName(f"ingest_{metric}")
              .option("checkpointLocation", f"{cfg.checkpoint_root}/{metric}")
              .foreachBatch(lambda df, batch_id: process_batch(df, batch_id, metric, cfg)))
    writer = writer.trigger(availableNow=True) if cfg.trigger == "availableNow" else writer.trigger(processingTime=cfg.trigger)
    return writer.start()


def stop_all(queries) -> dict:
    """Stop all queries in parallel. In-flight batches are cancelled, not drained: they were not
    checkpointed, so they replay after restart (safe because the MERGE is idempotent)."""
    durations = {}

    def stop(q):
        t = time.monotonic()
        try:
            q.stop()
        except Exception as exc:  # noqa: BLE001 - report and keep stopping the others
            log.error("stopping %s failed: %s", q.name, exc)
        durations[q.name] = round(time.monotonic() - t, 1)

    threads = [threading.Thread(target=stop, args=(q,)) for q in queries]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    return durations


def run(cfg: Config, stop: threading.Event, spark: SparkSession | None = None, create_tables: bool = True) -> int:
    """Start one query per metric and supervise them. Returns the process exit code."""
    spark = spark or (SparkSession.builder.appName("health-ingestion")
                      .config("spark.sql.streaming.stopTimeout", "30000").getOrCreate())
    if create_tables:
        ensure_tables(spark, cfg.namespace)
    queries = [start_query(spark, metric, cfg) for metric in cfg.metrics]
    log.info("started queries=%s trigger=%s max_offsets=%d merge_condition=%s", [q.name for q in queries],
             cfg.trigger, cfg.max_offsets_per_trigger, cfg.merge_condition)
    exit_code, last_progress = 0, time.monotonic()
    try:
        while not stop.is_set():
            failed = [q for q in queries if q.exception() is not None]
            if failed:
                for q in failed:
                    log.error("query %s failed: %s", q.name, q.exception())
                exit_code = 1
                break
            if not any(q.isActive for q in queries):
                break  # availableNow: all caught up
            if time.monotonic() - last_progress >= 30:
                last_progress = time.monotonic()
                for q in queries:
                    _log_progress(q)
            stop.wait(1.0)
    finally:
        t = time.monotonic()
        durations = stop_all(queries)
        log.info("stopped queries in %.1fs per_query=%s exit_code=%d", time.monotonic() - t, durations, exit_code)
    return exit_code


def _log_progress(q) -> None:
    p = q.lastProgress
    if not p:
        return
    lag = (p.get("sources") or [{}])[0].get("metrics", {}).get("maxOffsetsBehindLatest")
    log.info("progress query=%s batch=%s input_rows=%s input_rps=%.0f processed_rps=%.0f trigger_ms=%s max_offsets_behind=%s",
             q.name, p.get("batchId"), p.get("numInputRows"), p.get("inputRowsPerSecond") or 0,
             p.get("processedRowsPerSecond") or 0, p.get("durationMs", {}).get("triggerExecution"), lag)


def main() -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda signum, _f: (log.info("signal %d: stopping", signum), stop.set()))
    return run(Config(), stop)


if __name__ == "__main__":
    sys.exit(main())
