-- Health lakehouse tables: Iceberg v2, Parquet data files.
-- Ingestion runs this with IF NOT EXISTS on startup. It is the single source of DDL.
--
-- Conventions (details in docs/technical-reference.md "Data model"):
--   * All timestamps are UTC (spark.sql.session.timeZone = UTC).
--     Local time = UTC + utc_offset_minutes (offset in effect when the event was recorded).
--   * Intervals are half-open: [start, end).
--   * event_id = uuid5(namespace, '<metric>|<user_id>|<start time ISO-8601 UTC, microseconds>').
--   * Delivery metadata (simulated_delivery_at, published_at, ingested_at) is not part of the
--     immutable event and is excluded from conflict comparison. Existing tables get these
--     columns via ALTER TABLE in ingestion (CREATE TABLE IF NOT EXISTS does not migrate).
--   * Columns are nullable at the table level. Required fields are enforced by ingestion
--     validation (see docs/technical-reference.md). Rejected rows are dropped and counted, never stored.
--   * The declared sort order is a write-time request, not a guarantee about file layout.
--   * No semicolons inside comments or strings: statements are split on them.

CREATE NAMESPACE IF NOT EXISTS lake.health;

-- Point-in-time readings. Sampling is irregular and denser during workouts.
CREATE TABLE IF NOT EXISTS lake.health.heart_rate (
  event_id            STRING    COMMENT 'uuid5(heart_rate|user_id|event_time)',
  user_id             STRING,
  event_time          TIMESTAMP COMMENT 'instant of the reading (UTC)',
  utc_offset_minutes  SMALLINT  COMMENT 'local UTC offset when recorded, -720..840',
  bpm                 SMALLINT  COMMENT 'beats per minute, 25..250',
  activity_context    STRING    COMMENT 'device label: sleep | rest | walk | workout',
  simulated_delivery_at TIMESTAMP COMMENT 'delivery metadata: simulated device upload time (Kafka header), first accepted copy',
  published_at        TIMESTAMP COMMENT 'delivery metadata: producer-side Kafka record timestamp, first accepted copy',
  ingested_at         TIMESTAMP COMMENT 'start of the ingestion micro-batch that inserted the row (UTC)'
) USING iceberg
PARTITIONED BY (days(event_time))
TBLPROPERTIES ('format-version' = '2');

ALTER TABLE lake.health.heart_rate WRITE ORDERED BY user_id, event_time;

-- Step counts over contiguous intervals while observed. step_count = 0 is a real zero,
-- time not covered by any interval is unobserved (not zero).
CREATE TABLE IF NOT EXISTS lake.health.steps (
  event_id            STRING    COMMENT 'uuid5(steps|user_id|interval_start)',
  user_id             STRING,
  interval_start      TIMESTAMP COMMENT 'inclusive (UTC)',
  interval_end        TIMESTAMP COMMENT 'exclusive (UTC), 0 < length <= 10 minutes',
  utc_offset_minutes  SMALLINT  COMMENT 'local UTC offset at interval_start, -720..840',
  step_count          INT       COMMENT 'steps in [interval_start, interval_end), >= 0',
  simulated_delivery_at TIMESTAMP COMMENT 'delivery metadata: simulated device upload time (Kafka header), first accepted copy',
  published_at        TIMESTAMP COMMENT 'delivery metadata: producer-side Kafka record timestamp, first accepted copy',
  ingested_at         TIMESTAMP COMMENT 'start of the ingestion micro-batch that inserted the row (UTC)'
) USING iceberg
PARTITIONED BY (days(interval_start))
TBLPROPERTIES ('format-version' = '2');

ALTER TABLE lake.health.steps WRITE ORDERED BY user_id, interval_start;

-- One row per contiguous stretch of a single sleep stage within a sleep session.
-- Low volume, so partitioned by month rather than day.
CREATE TABLE IF NOT EXISTS lake.health.sleep_stages (
  event_id            STRING    COMMENT 'uuid5(sleep_stages|user_id|stage_start)',
  user_id             STRING,
  session_id          STRING    COMMENT 'uuid5(sleep_session|user_id|session start), groups a night',
  stage_start         TIMESTAMP COMMENT 'inclusive (UTC)',
  stage_end           TIMESTAMP COMMENT 'exclusive (UTC), 0 < length <= 4 hours',
  utc_offset_minutes  SMALLINT  COMMENT 'local UTC offset at stage_start, -720..840',
  stage               STRING    COMMENT 'wake | n1 | n2 | n3 | rem',
  simulated_delivery_at TIMESTAMP COMMENT 'delivery metadata: simulated device upload time (Kafka header), first accepted copy',
  published_at        TIMESTAMP COMMENT 'delivery metadata: producer-side Kafka record timestamp, first accepted copy',
  ingested_at         TIMESTAMP COMMENT 'start of the ingestion micro-batch that inserted the row (UTC)'
) USING iceberg
PARTITIONED BY (months(stage_start))
TBLPROPERTIES ('format-version' = '2');

ALTER TABLE lake.health.sleep_stages WRITE ORDERED BY user_id, stage_start;
