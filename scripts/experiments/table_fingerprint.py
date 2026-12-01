"""Fingerprint the three tables of a namespace, to prove that rows did not change.

For each table: row count, distinct event ids, an order-independent fingerprint of every
column (payload and ingestion metadata: a changed value, a lost row or an extra row changes
it), and the number of rows that would fail ingestion's own validation rules.

    spark-submit table_fingerprint.py --namespace lake.deep --output before.json
    spark-submit table_fingerprint.py --namespace lake.deep --compare-to before.json
    spark-submit table_fingerprint.py --namespace lake.deep --exclude-day 2026-11-15 --compare-to before.json
    spark-submit table_fingerprint.py --namespace lake.deep --expect-rows expected_rows.json

Runs in the ingestion-test image with scripts/ mounted at /opt/app/scripts.
"""

import argparse
import json
import sys

# Runs inside the Spark image, where ingestion/ is copied to /opt/app rather than installed as a package.
sys.path.insert(0, "/opt/app/ingestion")

from pyspark.sql import SparkSession  # noqa: E402

import ingest  # noqa: E402


def fingerprint_table(spark, namespace: str, metric: str, exclude_day: str | None) -> dict:
    spec = ingest.SPECS[metric]
    table = spark.table(f"{namespace}.{metric}")
    if exclude_day:
        table = table.where(f"to_date({spec['start']}) <> DATE '{exclude_day}'")
    all_columns = ", ".join(f"`{column}`" for column in table.columns)
    required_columns = list(spec["payload"])
    any_missing = " OR ".join(f"{column} IS NULL" for column in required_columns)
    invalid_row = (f"({any_missing}) OR NOT (utc_offset_minutes BETWEEN -720 AND 840 "
                   f"AND utc_offset_minutes % 15 = 0) OR NOT ({spec['rule']})")
    summary = table.selectExpr(
        "count(*) AS row_count",
        "count(DISTINCT event_id) AS distinct_event_ids",
        f"CAST(bit_xor(xxhash64({all_columns})) AS STRING) AS content_fingerprint",
        f"count_if({invalid_row}) AS invalid_rows",
        "count(DISTINCT ingested_at) AS ingestion_batches",
    ).first()
    return summary.asDict()


def check_expected_rows(spark, namespace: str, expected_path: str) -> list[str]:
    """Each expected row ({metric, event_id, column: value}) must be stored with those values."""
    with open(expected_path) as expected_file:
        expected_rows = json.load(expected_file)
    problems = []
    for expected in expected_rows:
        stored = (spark.table(f"{namespace}.{expected['metric']}")
                  .where(f"event_id = '{expected['event_id']}'").collect())
        if len(stored) != 1:
            problems.append(f"{expected['event_id']}: {len(stored)} stored rows")
            continue
        for column, value in expected["values"].items():
            if stored[0][column] != value:
                problems.append(f"{expected['event_id']}: {column}={stored[0][column]!r}, expected {value!r}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--exclude-day", help="leave out rows starting on this UTC day (e.g. newly injected rows)")
    parser.add_argument("--output", help="write the fingerprints to this JSON file")
    parser.add_argument("--compare-to", help="fail unless the fingerprints equal this earlier JSON file")
    parser.add_argument("--expect-rows", help="JSON list of rows that must be stored with given values")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    fingerprints = {metric: fingerprint_table(spark, args.namespace, metric, args.exclude_day)
                    for metric in ingest.METRICS}
    for metric, summary in fingerprints.items():
        print(f"FINGERPRINT {metric}: {json.dumps(summary)}")

    succeeded = all(summary["invalid_rows"] == 0 for summary in fingerprints.values())
    if args.output:
        with open(args.output, "w") as output_file:
            json.dump(fingerprints, output_file, indent=2)
    if args.compare_to:
        with open(args.compare_to) as earlier_file:
            earlier = json.load(earlier_file)
        for metric in ingest.METRICS:
            fields = ("row_count", "distinct_event_ids", "content_fingerprint", "invalid_rows")
            same = all(earlier[metric][field] == fingerprints[metric][field] for field in fields)
            print(f"COMPARE {metric}: {'UNCHANGED' if same else 'CHANGED'}")
            succeeded = succeeded and same
    if args.expect_rows:
        problems = check_expected_rows(spark, args.namespace, args.expect_rows)
        print(f"EXPECTED ROWS: {'ALL MATCH' if not problems else problems}")
        succeeded = succeeded and not problems
    print("RESULT " + ("PASS" if succeeded else "FAIL"))
    return 0 if succeeded else 1


if __name__ == "__main__":
    sys.exit(main())
