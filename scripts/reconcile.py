"""Reconcile Kafka topics against Iceberg tables (event identity, not payload equality).

For each metric:
- distinct valid event_ids in the Kafka topic (validated with ingestion's own rules)
- rows and distinct event_ids in the Iceberg table (rows == distinct means no duplicate ids)
- ids in Kafka but missing from the table, and ids in the table but not in Kafka
- optionally, the ids the current generator produces for a deterministic configuration:
  equality proves every table row comes from this generator version and configuration

Runs inside the ingestion-test image (Spark + the ingestion code), with generator/ mounted:

    docker compose --profile test run --rm --no-deps \
      -v "$PWD/generator":/opt/app/generator:ro -v "$PWD/scripts":/opt/app/scripts:ro \
      --entrypoint /opt/spark/bin/spark-submit ingestion-test /opt/app/scripts/reconcile.py \
      --topic-prefix eval. --namespace lake.eval --expect-generator small:42:2026-10-26
"""

import argparse
import sys
from datetime import date

# Runs inside the Spark image, where the code is copied (ingestion, scripts) or mounted (generator) under /opt/app
# rather than installed as packages. ingest provides the Iceberg helpers; the generator provides the expected ids.
sys.path.insert(0, "/opt/app/ingestion")
sys.path.insert(0, "/opt/app/generator")

from pyspark.sql import SparkSession  # noqa: E402

import ingest  # noqa: E402

START_FIELD = {"heart_rate": "event_time", "steps": "interval_start", "sleep_stages": "stage_start"}


def generator_event_ids(spec: str) -> dict[str, set[str]]:
    """Event ids per metric for "profile:seed:end_date", from the generator code in generator/."""
    from main import date_range, generate
    from profiles import RUN_PROFILES, make_users

    profile, seed, end_date = spec.split(":")
    user_count, day_count = RUN_PROFILES[profile]
    ids: dict[str, set[str]] = {metric: set() for metric in START_FIELD}
    users = make_users(int(seed), user_count)
    for _, metric, event in generate(users, date_range(date.fromisoformat(end_date), day_count), int(seed)):
        ids[metric].add(event["event_id"])
    return ids


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic-prefix", default="health.")
    parser.add_argument("--namespace", default="lake.health")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--expect-generator", help="profile:seed:end_date of a backfill to compare with")
    args = parser.parse_args()

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    expected = generator_event_ids(args.expect_generator) if args.expect_generator else None

    all_match = True
    for metric in ingest.METRICS:
        kafka_records = (spark.read.format("kafka")
               .option("kafka.bootstrap.servers", args.bootstrap)
               .option("subscribe", f"{args.topic_prefix}{metric}")
               .option("startingOffsets", "earliest")
               .option("includeHeaders", "true")
               .load())
        validated = ingest.parse_and_validate(kafka_records, metric)
        kafka = validated.selectExpr(
            "count(*) AS rows",
            "count_if(_reason IS NOT NULL) AS rejected",
            "count(DISTINCT CASE WHEN _reason IS NULL THEN event_id END) AS distinct_valid").first()
        valid_ids = validated.where("_reason IS NULL").select("event_id").distinct()

        table = spark.table(f"{args.namespace}.{metric}")
        stored = table.selectExpr("count(*) AS rows", "count(DISTINCT event_id) AS distinct_ids").first()
        missing = valid_ids.join(table.select("event_id"), "event_id", "left_anti").count()
        extra = table.select("event_id").join(valid_ids, "event_id", "left_anti").count()

        line = (f"{metric}: kafka_rows={kafka.rows} rejected={kafka.rejected} "
                f"distinct_valid_ids={kafka.distinct_valid} | table_rows={stored.rows} "
                f"distinct_ids={stored.distinct_ids} | missing_from_table={missing} not_in_kafka={extra}")
        reconciled = missing == 0 and extra == 0 and stored.rows == stored.distinct_ids
        if expected is not None:
            table_ids = {row.event_id for row in table.select("event_id").collect()}
            matches_generator = table_ids == expected[metric]
            line += f" | generator_ids={len(expected[metric])} equal_to_table={matches_generator}"
            reconciled = reconciled and matches_generator
        all_match = all_match and reconciled
        print(line)
    print("RECONCILED" if all_match else "MISMATCH")


if __name__ == "__main__":
    main()
