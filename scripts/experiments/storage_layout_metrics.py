"""Storage deep dive: measure an Iceberg namespace's file layout and query cost, and compact it.

    spark-submit storage_layout_metrics.py measure --namespace lake.storage --output /results/before.json
    spark-submit storage_layout_metrics.py compact --namespace lake.storage --output /results/compaction.json

measure: per table, the data files (count, size distribution, total size, files per day
partition), snapshot and manifest counts, and an integrity fingerprint; then the representative
queries, each run once cold and 5 times warm, with the files, bytes and rows selected by Iceberg
planning. Selected bytes are a planning-level metric; physical storage I/O is not visible here
and is not measured.

compact: Iceberg's built-in rewrite_data_files (bin-pack) and rewrite_manifests per table, timed.

Runs in the ingestion-test image with scripts/ mounted at /opt/app/scripts.
"""

import argparse
import json
import statistics
import sys
import time

# Runs inside the Spark image with scripts/ mounted: ingestion/, scripts/ and scripts/experiments/ are plain
# directories under /opt/app, not installed packages, so they are added to the import path.
sys.path.insert(0, "/opt/app/ingestion")
sys.path.insert(0, "/opt/app/scripts")
sys.path.insert(0, "/opt/app/scripts/experiments")

from pyspark.sql import SparkSession  # noqa: E402

import ingest  # noqa: E402
import query_templates  # noqa: E402
from table_fingerprint import fingerprint_table  # noqa: E402

WARM_RUNS = 5
# Fixed parameters on the medium dataset (50 users, local dates 2026-09-27..2026-10-26).
QUERIES = {
    "q1_one_user_7_days": ("q1", {"user": "user-0001", "from": "2026-10-14", "to": "2026-10-20"}),
    "q2b_one_user_45_min": ("q2b", {"user": "user-0001", "start": "2026-10-15T08:00:00Z",
                                    "end": "2026-10-15T08:45:00Z"}),
    "q5_all_users_7_days": ("q5", {"from": "2026-10-14", "to": "2026-10-20"}),
    "q6_all_users_7_days": ("q6", {"from": "2026-10-14", "to": "2026-10-20"}),
}
MEGABYTE = 1024 * 1024


def file_layout(spark, table: str) -> dict:
    files = spark.table(f"{table}.files")
    sizes = files.selectExpr(
        "count(*) AS data_files",
        "sum(file_size_in_bytes) AS total_bytes",
        "sum(record_count) AS rows",
        "min(file_size_in_bytes) AS min_bytes",
        "percentile_approx(file_size_in_bytes, 0.5) AS median_bytes",
        "percentile_approx(file_size_in_bytes, 0.9) AS p90_bytes",
        "max(file_size_in_bytes) AS max_bytes",
        f"count_if(file_size_in_bytes < {MEGABYTE}) AS files_under_1_mb",
        "count(DISTINCT partition) AS partitions",
    ).first().asDict()
    per_partition = files.groupBy("partition").count().selectExpr(
        "round(avg(count), 1) AS avg_files_per_partition", "max(count) AS max_files_per_partition").first()
    sizes.update(per_partition.asDict())
    sizes["snapshots"] = spark.table(f"{table}.snapshots").count()
    sizes["manifests_current_snapshot"] = spark.table(f"{table}.manifests").count()
    sizes["manifest_files_all_snapshots"] = spark.table(f"{table}.all_manifests").select("path").distinct().count()
    return sizes


def time_query(spark, namespace: str, template_name: str, raw_params: dict) -> dict:
    params = query_templates.parse_params(template_name, raw_params)
    latencies = []
    for _ in range(1 + WARM_RUNS):
        _, rows, seconds, scan = query_templates.run(spark, template_name, params, namespace)
        latencies.append(round(seconds, 3))
    return {"result_rows": len(rows), "files_selected": scan["files"], "bytes_selected": scan["bytes"],
            "rows_scanned": scan["rows"], "cold_seconds": latencies[0],
            "warm_median_seconds": round(statistics.median(latencies[1:]), 3),
            "warm_min_seconds": min(latencies[1:]), "warm_max_seconds": max(latencies[1:])}


def pruning_check(spark, namespace: str) -> dict:
    """One user, one local day: raw UTC filter + local_date versus local_date alone."""
    local_date_only = (f"SELECT avg(bpm) FROM {namespace}.hr_readings "
                       f"WHERE user_id = 'user-0001' AND local_date = DATE '2026-10-15'")
    with_raw_filter = (f"SELECT avg(bpm) FROM {namespace}.hr_readings WHERE user_id = 'user-0001' "
                       f"AND event_time >= TIMESTAMP '2026-10-15 00:00:00' - INTERVAL 14 HOURS "
                       f"AND event_time < TIMESTAMP '2026-10-15 00:00:00' + INTERVAL 36 HOURS "
                       f"AND local_date = DATE '2026-10-15'")
    results = {}
    for name, sql in (("raw_utc_filter_plus_local_date", with_raw_filter), ("local_date_only", local_date_only)):
        frame = spark.sql(sql)
        value = frame.collect()[0][0]
        results[name] = {**ingest.scan_metrics(frame), "result": round(value, 4) if value is not None else None}
    return results


def measure(spark, namespace: str) -> dict:
    tables = {}
    for metric in ingest.METRICS:
        table = f"{namespace}.{metric}"
        tables[metric] = {**file_layout(spark, table),
                          "integrity": fingerprint_table(spark, namespace, metric, exclude_day=None)}
        print(f"LAYOUT {metric}: {json.dumps(tables[metric])}")
    queries = {}
    for label, (template_name, raw_params) in QUERIES.items():
        queries[label] = time_query(spark, namespace, template_name, raw_params)
        print(f"QUERY {label}: {json.dumps(queries[label])}")
    pruning = pruning_check(spark, namespace)
    print(f"PRUNING {json.dumps(pruning)}")
    return {"namespace": namespace, "tables": tables, "queries": queries, "pruning": pruning}


def compact(spark, namespace: str) -> dict:
    catalog, schema = namespace.split(".", 1)
    results = {}
    for metric in ingest.METRICS:
        table_identifier = f"{schema}.{metric}"
        started = time.monotonic()
        rewrite = spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{table_identifier}')").first()
        data_seconds = time.monotonic() - started
        started = time.monotonic()
        manifests = spark.sql(f"CALL {catalog}.system.rewrite_manifests(table => '{table_identifier}')").first()
        manifest_seconds = time.monotonic() - started
        results[metric] = {"rewrite_data_files": rewrite.asDict(), "rewrite_data_files_seconds": round(data_seconds, 2),
                           "rewrite_manifests": manifests.asDict(),
                           "rewrite_manifests_seconds": round(manifest_seconds, 2)}
        print(f"COMPACTION {metric}: {json.dumps(results[metric], default=str)}")
    return results


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["measure", "compact"])
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--output", required=True)
    args = parser.parse_args()
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    result = measure(spark, args.namespace) if args.action == "measure" else compact(spark, args.namespace)
    with open(args.output, "w") as output_file:
        json.dump(result, output_file, indent=2, default=str)
    return 0


if __name__ == "__main__":
    sys.exit(main())
