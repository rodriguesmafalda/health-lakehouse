"""Step 0 compatibility smoke test.

Checks that Spark 4.0 + Kafka + Iceberg REST catalog + SeaweedFS (S3) work together,
and that the planned ingestion pattern (dedupe micro-batch -> MERGE) is idempotent.

  smoke_test.py run ID  all checks on pre-created topics; leaves lake.smoke.events for the persistence check
  smoke_test.py verify  run after restarting iceberg-rest; checks the table survived, then cleans up

Deliberately lightweight. Failure-recovery experiments belong to the ingestion deep dive.
"""

import json
import sys
import time

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

BOOTSTRAP = "kafka:9092"
EVENTS = "lake.smoke.events"
BASIC = "lake.smoke.basic"
SCHEMA = "event_id STRING, user_id STRING, event_time TIMESTAMP, bpm INT"
EXPECTED_EVENTS = 4


def check(condition, message):
    print(("PASS  " if condition else "FAIL  ") + message, flush=True)
    if not condition:
        sys.exit(1)


def event(n):
    # Two event days so the table has two partitions.
    return {"event_id": f"e{n}", "user_id": "u1", "event_time": f"2026-11-0{1 + n % 2}T08:00:{n:02d}Z", "bpm": 60 + n}


def produce(spark, topic, events):
    rows = [(e["user_id"], json.dumps(e)) for e in events]
    (spark.createDataFrame(rows, "key STRING, value STRING")
     .write.format("kafka")
     .option("kafka.bootstrap.servers", BOOTSTRAP)
     .option("topic", topic)
     .save())


def check_versions(spark):
    jvm = spark.sparkContext._jvm
    print(f"Spark {spark.version} | Python {sys.version.split()[0]} | "
          f"Java {jvm.System.getProperty('java.version')} | "
          f"Iceberg {jvm.org.apache.iceberg.IcebergBuild.version()}", flush=True)


def check_kafka(spark, topic):
    produce(spark, topic, [event(n) for n in range(3)])
    read = (spark.read.format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic)
            .option("startingOffsets", "earliest")
            .load())
    check(read.count() == 3, "Kafka round trip: 3 records written and read back")


def check_iceberg(spark):
    spark.sql(f"DROP TABLE IF EXISTS {BASIC} PURGE")
    spark.sql(f"CREATE TABLE {BASIC} ({SCHEMA}) USING iceberg PARTITIONED BY (days(event_time))")
    spark.sql(f"""INSERT INTO {BASIC} VALUES
        ('e1', 'u1', TIMESTAMP '2026-11-01 08:00:00', 61),
        ('e2', 'u1', TIMESTAMP '2026-11-02 08:00:00', 62)""")

    # Source contains one existing id (e1) and a new id (e3) twice.
    spark.sql("""SELECT * FROM VALUES
        ('e1', 'u1', TIMESTAMP '2026-11-01 08:00:00', 61),
        ('e3', 'u1', TIMESTAMP '2026-11-01 09:00:00', 63),
        ('e3', 'u1', TIMESTAMP '2026-11-01 09:00:00', 63)
        AS s(event_id, user_id, event_time, bpm)""").createOrReplaceTempView("src")
    spark.sql(f"MERGE INTO {BASIC} t USING src s ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *")
    e3 = spark.table(BASIC).where("event_id = 'e3'").count()
    check(e3 == 2, "MERGE alone does NOT dedupe within its source: e3 inserted twice (why we dedupe first)")

    paths = [r.file_path for r in spark.sql(f"SELECT file_path FROM {BASIC}.files").collect()]
    check(len(paths) > 0 and all(p.startswith("s3://warehouse/") for p in paths),
          f"Iceberg data files written to SeaweedFS ({len(paths)} files under s3://warehouse/)")
    check(spark.table(f"{BASIC}.partitions").count() == 2, "Table partitioned by day: 2 partitions")
    check(spark.table(f"{BASIC}.snapshots").count() == 2, "One snapshot per commit (INSERT, MERGE)")


def upsert(batch, batch_id):
    """Dedupe the micro-batch, then insert-only MERGE (first write wins)."""
    first = Window.partitionBy("event_id").orderBy("partition", "offset")
    deduped = (batch.withColumn("rn", F.row_number().over(first))
               .where("rn = 1")
               .drop("rn", "partition", "offset"))
    deduped.createOrReplaceTempView("batch")
    deduped.sparkSession.sql(
        f"MERGE INTO {EVENTS} t USING batch s ON t.event_id = s.event_id WHEN NOT MATCHED THEN INSERT *")


def run_stream(spark, topic, checkpoint):
    """Process everything available on the topic, then stop. Returns rows read from Kafka."""
    query = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", BOOTSTRAP)
             .option("subscribe", topic)
             .option("startingOffsets", "earliest")
             .load()
             .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"), "partition", "offset")
             .select("e.*", "partition", "offset")
             .writeStream.foreachBatch(upsert)
             .option("checkpointLocation", checkpoint)
             .trigger(availableNow=True)
             .start())
    query.awaitTermination()
    return sum(p["numInputRows"] for p in query.recentProgress)


def table_state(spark):
    row = spark.sql(f"SELECT count(*) AS n, count(DISTINCT event_id) AS ids FROM {EVENTS}").first()
    return row.n, row.ids


def check_ingestion(spark, topic, run_id):
    spark.sql(f"DROP TABLE IF EXISTS {EVENTS} PURGE")
    spark.sql(f"CREATE TABLE {EVENTS} ({SCHEMA}) USING iceberg PARTITIONED BY (days(event_time))")
    ckpt_a = f"/checkpoints/smoke-{run_id}/a"
    ckpt_b = f"/checkpoints/smoke-{run_id}/b"

    # 1. Duplicates inside one micro-batch.
    produce(spark, topic, [event(1), event(1), event(2), event(3), event(3)])
    read = run_stream(spark, topic, ckpt_a)
    check((read, table_state(spark)) == (5, (3, 3)), f"In-batch duplicates: read {read}, stored 3 unique rows")

    # 2. Restart with the same checkpoint and no new data: nothing is reprocessed.
    read = run_stream(spark, topic, ckpt_a)
    check((read, table_state(spark)) == (0, (3, 3)), f"Restart, same checkpoint: read {read}, table unchanged")

    # 3. New data on the same checkpoint: only new offsets are read; a re-sent old id is ignored.
    produce(spark, topic, [event(4), event(1)])
    read = run_stream(spark, topic, ckpt_a)
    check((read, table_state(spark)) == (2, (4, 4)), f"Same checkpoint, new offsets: read {read}, 1 new row")

    # 4. Fresh checkpoint: all offsets are replayed; MERGE makes the replay a no-op.
    read = run_stream(spark, topic, ckpt_b)
    check((read, table_state(spark)) == (7, (4, 4)), f"Fresh checkpoint replay: read {read}, table unchanged")


def verify(spark):
    check(table_state(spark) == (EXPECTED_EVENTS, EXPECTED_EVENTS),
          f"Catalog persisted across iceberg-rest restart: {EVENTS} has {EXPECTED_EVENTS} rows")
    spark.sql(f"DROP TABLE IF EXISTS {EVENTS} PURGE")
    spark.sql(f"DROP TABLE IF EXISTS {BASIC} PURGE")
    spark.sql("DROP NAMESPACE IF EXISTS lake.smoke")
    print("Cleaned up lake.smoke", flush=True)


def main():
    mode = sys.argv[1] if len(sys.argv) > 1 else "run"
    spark = SparkSession.builder.appName(f"smoke-{mode}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if mode == "verify":
        verify(spark)
        return
    # Topics smoke-roundtrip-<run_id> and smoke-events-<run_id> are created by smoke.sh
    # (broker auto-create is off). A unique id per run keeps reruns clean.
    run_id = sys.argv[2] if len(sys.argv) > 2 else str(int(time.time()))
    check_versions(spark)
    check_kafka(spark, f"smoke-roundtrip-{run_id}")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.smoke")
    check_iceberg(spark)
    check_ingestion(spark, f"smoke-events-{run_id}", run_id)
    print("ALL CHECKS PASSED", flush=True)


if __name__ == "__main__":
    main()
