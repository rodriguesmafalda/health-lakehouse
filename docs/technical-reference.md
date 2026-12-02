# Technical reference

How the current system works: data model, generator, Kafka publishing, ingestion, storage, queries, API and
natural-language interface. For setup and headline findings see the [README](../README.md); for the reasons behind
choices see [DECISIONS.md](../DECISIONS.md). Experiments are in the
[reliability](deep-dives/reliability.md) and [storage](deep-dives/storage.md) deep dives, and the comparison of the
generator with real data in [analysis/REPORT.md](../analysis/REPORT.md). All data is synthetic and not clinically
validated.

## Contents

1. [Data model and temporal semantics](#1-data-model-and-temporal-semantics)
2. [Synthetic data generation](#2-synthetic-data-generation)
3. [Kafka publishing](#3-kafka-publishing)
4. [Streaming ingestion](#4-streaming-ingestion)
5. [Storage layout](#5-storage-layout)
6. [Analytical query layer](#6-analytical-query-layer)
7. [HTTP API](#7-http-api)
8. [Natural-language interface](#8-natural-language-interface)
9. [Configuration, performance and resource usage](#9-configuration-performance-and-resource-usage)
10. [Operational limitations](#10-operational-limitations)

## 1. Data model and temporal semantics

Three Iceberg tables in `lake.health`, defined in [sql/schema.sql](../sql/schema.sql). The schemas were designed from
these access patterns:

| # | Question | Scope |
|---|---|---|
| Q1 | Average resting heart rate per local day | 1 user, days |
| Q2 | Daily steps with observed coverage | 1 user, month |
| Q3 | Last night's sleep: total, stages, wake after onset, awakenings | 1 user, 1 night |
| Q4 | Users with the most disrupted sleep | all users, month |
| Q5 | Heart rate per activity context per week, naive vs minute-bucketed | 1 or all users, weeks |
| Q6 | Observed data coverage per user per day (not device inactivity) | all users, days |

Every query is time-bounded and asked in the user's local time.

| Table | Grain | Time fields | Values |
|---|---|---|---|
| `heart_rate` | one reading at an instant | `event_time` | `bpm`, `activity_context` (`sleep`, `rest`, `walk`, `workout`) |
| `steps` | count over an interval | `interval_start`, `interval_end` | `step_count` (0 allowed) |
| `sleep_stages` | one contiguous stage in a session | `stage_start`, `stage_end`, `session_id` | `stage` (`wake`, `n1`, `n2`, `n3`, `rem`) |

All tables also carry `event_id`, `user_id`, `utc_offset_minutes` and three delivery-metadata columns kept outside the
immutable event: `simulated_delivery_at`, `published_at` and `ingested_at`.

### Time semantics

- **UTC everywhere.** `utc_offset_minutes` is the offset in effect when the event was recorded; local time is UTC plus
  offset. This handles DST and travel without a users table.
- **Intervals are half-open** `[start, end)`, with a maximum length (10 minutes for steps, 4 hours for a sleep stage)
  so range filters stay prunable.
- **Heart rate is an instant**, with no duration and no interpolation.
- **Steps never cross local midnight.** The generator ends intervals there and validation rejects any that cross it.
  A local day's total is the exact sum of intervals starting that day. It covers recorded steps only: unobserved time
  adds nothing, so it is not a complete daily total.
- **Sleep belongs to a night.** `night_date` is the local date of (session start − 12 h), computed at query time.
  Naps and shift-work sleep are out of scope.

### Missing, zero and inactive

`step_count = 0` is an observed zero. No row covering a range means the time is **unobserved**: off, not worn, flat
battery or not yet synced, and these cannot be told apart. Q6 therefore reports observed coverage, never device
inactivity, and gaps are not filled.

### Timestamps and latencies

| Name | Meaning | Stored |
|---|---|---|
| Event timestamps | When the measurement happened (`event_time`, `interval_*`, `stage_*`) | Value |
| `simulated_delivery_at` | When the simulated device uploaded it | Header, then column |
| `published_at` | Producer time at `produce()`, not broker acknowledgement | Kafka record timestamp, then column |
| `ingested_at` | Start of the ingestion micro-batch that inserted the row | Column |

Three quantities are derived from them. They overlap, so do not add them up:

| Quantity | Definition | Nature |
|---|---|---|
| Simulated device delay | `simulated_delivery_at` − event start (the ingestion log reports the batch maximum as `sim_delay_max_s`) | Modelled device behaviour. For intervals, the delay from the interval end is shorter by the interval length |
| Historical data age | `published_at` − event time | Backfill artefact, not a pipeline metric. Measured from the same event timestamp, it already includes the simulated device delay |
| Pipeline latency | `ingested_at` − `published_at` | Producer buffering, broker, waiting for the next micro-batch and Spark processing up to the point `ingested_at` is assigned. Excludes generator compute and the Iceberg commit. Both clocks come from one Docker host; across machines clock skew would distort it |

`ingested_at` minus event time is the total age of an event at ingestion. It equals historical data age plus pipeline latency; the simulated device delay is part of the historical data age, not a further addition.

### Event identity and duplicates

`event_id = uuid5(NAMESPACE, "<metric>|<user_id>|<start time, ISO-8601 UTC, µs>")`, so producer retries and seeded
reruns give the same id. One device per user is assumed: two events with the same user, metric and start are one event.

| Case | Handling |
|---|---|
| Copies within a micro-batch | The first by Kafka (partition, offset) is kept. Same payload counts as a duplicate, different payload as a conflict |
| Copies of an id already stored | The insert-only `MERGE` ignores them. A lookup counts them as **stored duplicates** (same payload) or **stored conflicts** (different payload). Both are logged and the stored version stays |

Offset order is deterministic only if every copy of an event is produced with the same key and the key-to-partition
mapping is stable: changing a topic's partition count, or a producer using another partitioner, would break it.

### Validation contract

Rows failing a rule are dropped and counted by reason (the ordered reasons are in [section 4](#per-micro-batch)).

| Rule | Tables |
|---|---|
| `event_id` is a UUID, `user_id` non-empty, start time and `ingested_at` not null | all |
| `utc_offset_minutes` in −720..840 and a multiple of 15 | all |
| `bpm` in 25..250, `activity_context` in the allowed set | heart_rate |
| `0 < interval_end − interval_start <= 10 min`, not crossing local midnight, `step_count >= 0` | steps |
| `0 < stage_end − stage_start <= 4 h`, `stage` in the allowed set, `session_id` not null | sleep_stages |

Table columns are nullable; the contract is enforced in one place, at ingestion.

### Query semantics

- **Heart-rate averages are minute-bucketed:** readings are averaged within each minute, then the minutes are averaged.
  This reduces, but does not remove, the bias from dense workout sampling: a minute with one reading weighs as much as
  one with twelve, and minutes without a reading are skipped. It is not time-weighted (see section 2).
- **Interval overlap:** an interval overlaps `[from, to)` when `start < to AND end > from`. Totals clip each interval to
  the range. Steps are prorated by overlap, which assumes a uniform pace within the interval.
- **Pruning:** see [section 6](#pruning-by-query).

## 2. Synthetic data generation

Standard-library Python 3.13 ([generator/](../generator/)). It produces a coherent day per synthetic user; it is not
a physiological simulator.

```mermaid
flowchart LR
    P["Physiology<br/>sleep window, minute timeline,<br/>hypnogram, cadence, heart rate"] --> D["Device<br/>wear and charging, sampling,<br/>step intervals, upload delays"]
    D --> U["Unit events<br/>(user, local date)"]
    U --> H["Release heap<br/>global order by<br/>simulated_delivery_at"]
    H --> E["Envelope<br/>delivery metadata + immutable event"]
    E --> K["Kafka publisher<br/>(section 3)"]
```

```bash
docker run --rm -v "$PWD/generator":/app -w /app python:3.13.18-slim python main.py --end-date 2026-10-26 > events.jsonl
```

Flags (or `GEN_*` variables): `--profile small|medium|large`, `--users`, `--days`, `--seed`, `--end-date`, `--output`.

### Two layers

| Layer | Models | Details |
|---|---|---|
| Physiology ([physiology.py](../generator/physiology.py)) | What happened | Per user and date: sleep window, minute timeline (`rest`, walking bouts, optional workout, `sleep`), fragmented hypnogram, step cadence, heart rate following activity with a short lag. All metrics share one timeline |
| Device ([device.py](../generator/device.py)) | What was recorded, and when it arrived | Off during a daily charging window and some nights. Sparse per-user background heart-rate sampling, dense during workouts, about 5% dropped. Step intervals including zeros, as fixed 10-minute clock bins or variable 1-10 minute intervals depending on the simulated device. Sleep recorded only for nights worn throughout. Outages delay upload without stopping recording, and some upload batches are sent twice |

Physiology never depends on device settings: each (user, date, concern) has its own seeded random stream, and a test
checks this.

### Generation unit and delivery order

- A unit is one user from waking on date d to waking on d+1, in UTC epoch seconds on a whole-minute grid. Local
  wall-clock times are converted with `zoneinfo`, so DST days have 23 or 25 hours rather than 1,440 minutes.
- Outages are clipped at the unit end, and the upload schedule extends one hour past it so the night's sleep is
  delivered. A unit therefore depends only on (seed, user, date): overlapping ranges give identical events, and adding
  users does not change existing ones (tested).
- Output is globally ordered by `simulated_delivery_at`. After generating date d for all users, everything delivered
  before the earliest wake on d+1 is released from a heap; the rest is flushed at the end.
- Each JSON-lines record is an envelope: `event` is the immutable record, `simulated_delivery_at` is metadata.
  Duplicate uploads repeat the identical `event` with a later delivery time.

An illustrative, abbreviated record (identifiers and values are examples):

```json
{"simulated_delivery_at":"2026-10-20T14:28:11.000000Z","metric":"heart_rate","event":{"event_id":"6b509be1-...","user_id":"user-0004","event_time":"2026-10-20T14:15:22.839000Z","utc_offset_minutes":120,"bpm":84,"activity_context":"rest"}}
```

### Profiles

| Profile | Users × days | Events (with duplicates) | Share: heart rate / steps / sleep stages |
|---|---|---|---|
| `small` (default) | 10 × 7 | 55,154 | 38,136 (69%) / 11,861 (22%) / 5,157 (9%) |
| `medium` | 50 × 30 | 1,049,835 | 667,309 (64%) / 272,516 (26%) / 110,010 (10%) |
| `large` | 100 × 60 | benchmark only | not measured |

Heart rate is the largest table and steps the second; sleep stages are the smallest. Generation speed is in
[section 9](#performance-and-resource-usage). The generator is deterministic for a given seed.

### Parameters and evidence

Values come from format facts, published literature and engineering assumptions. After implementation they were compared
with PhysioNet sleep-accel and PAMAP2, and the generator was updated once; the results, discrepancies that remain and
references are in [analysis/REPORT.md](../analysis/REPORT.md). Nothing was fitted, and the data is plausible rather than
representative of any population.

| Area | Current setting |
|---|---|
| Sleep | Cycles about 90 min (65-130), N3 early and REM late; stage bouts of 8-10 min on average with brief wakes and N1 between them; 6.5-8.5 h per user |
| Heart rate | Resting N(64, 9) per user, clamped 45-95; activity offsets (walk +32, sleep −8); workout intensity by type from heart-rate reserve; small stage offsets (wake +3, N1 +1, REM +2) |
| Heart-rate sampling | Per-user background 180-420 s, walking half that, workouts 5 s, each gap scaled 0.25-1.75 |
| Steps | Walking bouts median 6 min, about 100 steps/min; per-device bin style; zeros included |
| Device | Charging 30-90 min per day, nights worn with probability 0.7-1.0, 0-1.5 outages per day, upload every 5-15 min, 0.5% duplicate batches |

### Sampling bias

Dense workout sampling (about every 5 s, against minutes at rest) inflates a naive heart-rate mean, and with the updated
sparse background sampling the minute-bucketed mean is still about 4 bpm above the simulated true mean. The comparison
for both generator versions, with its chart, is in [analysis/REPORT.md](../analysis/REPORT.md#heart-rate-sampling-bias).
Time-weighted estimation, bounded interpolation and explicit missing-data handling are possible improvements and are not
implemented. The natural-language layer is told to describe averages as minute-bucketed estimates.

### Simplifications

No cross-day physiological effects, at most one workout per day, no naps, one device per user, sleep only for nights
worn throughout, and no conflicting payloads (ingestion tests craft those directly).

## 3. Kafka publishing

[generator/kafka_publisher.py](../generator/kafka_publisher.py) is the only module that imports `confluent-kafka`, so the other
generator modules stay testable without Kafka.

### Message contract (schema_version 1)

| Part | Content |
|---|---|
| Topics | `health.heart_rate`, `health.steps`, `health.sleep_stages`: 3 partitions, created by `kafka-init`, broker auto-create off |
| Key | `user_id` |
| Value | The immutable event as compact JSON. Duplicate uploads are byte-identical |
| Headers | `simulated_delivery_at`, `schema_version` |
| Record timestamp | `published_at` (CreateTime) |

Ordering holds per topic-partition only: a user's messages in one topic keep their delivery order, and nothing is
ordered across topics or partitions.

### Producer behaviour

- **Settings.** `acks=all`, idempotence on, retries bounded by `delivery.timeout.ms` (120 s). With one broker and
  replication factor 1, `acks=all` only means that broker has the write; there is no broker-level fault tolerance.
- **Backpressure.** The local buffer is bounded by count (100k messages) and memory (64 MiB). When full, `produce()`
  raises `BufferError` and the publisher serves delivery reports until there is room.
- **Metrics** separate queued, acked, failed and undelivered messages. The exit code is 0 only if failed and
  undelivered are both 0, and a failed preflight (unreachable broker, missing topic) returns 2.
- **Idempotence is not application deduplication.** It only removes duplicates from librdkafka's own retries in one
  producer session. Simulated duplicate uploads, a restarted generator and a second producer share an `event_id` and are
  removed by ingestion. There are no Kafka transactions.

### Modes, shutdown and retention

- `backfill` publishes a fixed range as fast as backpressure allows, then exits. `live` (the Compose default) starts
  `--days` ago, never ends, and publishes each record once `simulated_delivery_at <= now`, so history catches up and
  then follows the wall clock.
- SIGTERM or SIGINT interrupts waits within 0.5 s, stops producing, flushes for up to 30 s and logs a summary.
- Restarting the generator re-publishes history with identical ids and payloads but new `published_at` values. These are
  application-level duplicates by design.
- Topics keep 7 days (`retention.ms=604800000`), measured from `published_at`, so backfilled data is not deleted on
  arrival. The log is on the `kafka-data` volume with a fixed `CLUSTER_ID`, so topics and offsets survive restarts.
- Kafka deletes messages once they are older than the retention period. Data is lost only if ingestion has not yet read
  messages when they expire, that is, if it stays down until its committed offsets point at deleted data. Spark's
  `failOnDataLoss=true` then fails the query loudly. Recovery needs a replay from the source (here, re-running the
  deterministic generator).

## 4. Streaming ingestion

[ingestion/ingest.py](../ingestion/ingest.py) is Spark Structured Streaming in local mode, using native Spark SQL only (no
Python UDFs, state store or watermark). Three independent queries (`ingest_heart_rate`, `ingest_steps`,
`ingest_sleep_stages`) each read one topic, write one table and keep their own checkpoint.

```mermaid
flowchart TD
    A["Kafka micro-batch"] --> B["Parse and validate<br/>(one ordered CASE, at most one reason per row)"]
    B -->|"rejected"| R["Count by reason, log Kafka positions<br/>(rows dropped)"]
    B -->|"valid"| C["Dedupe within batch<br/>keep first by partition, offset"]
    C --> D["Lookup stored ids on touched days<br/>stored duplicates vs stored conflicts"]
    D --> E["Insert-only MERGE<br/>(literal touched-day ranges)"]
    E --> F["Iceberg commit complete"]
    F --> L["Log batch metrics"]
    L --> G["Spark checkpoint commit"]
    F -.->|"crash after the Iceberg commit,<br/>before the checkpoint commit"| H["Batch replays after restart:<br/>ids already stored, 0 inserted"]
```

### Settings

| Variable | Default | Meaning |
|---|---|---|
| `INGEST_TRIGGER` | `30 seconds` | Processing-time trigger, or `availableNow` (catch up, then exit) |
| `INGEST_MAX_OFFSETS` | 100000 | Micro-batch size bound per query (`maxOffsetsPerTrigger`) |
| `INGEST_MERGE_CONDITION` | `id_time_days` | MERGE condition, for experiments: `id`, `id_time`, `id_time_days` |
| `INGEST_TOPIC_PREFIX`, `INGEST_NAMESPACE`, `INGEST_CHECKPOINT_ROOT` | `health.`, `lake.health`, `/checkpoints/ingest` | Isolation for tests and experiments |

Kafka source options are `startingOffsets=earliest` (new checkpoints only), `includeHeaders=true`,
`failOnDataLoss=true` and bounded admin timeouts. Tables are created from [sql/schema.sql](../sql/schema.sql) at startup,
and missing metadata columns are added with `ALTER TABLE ... ADD COLUMNS`.

### Per micro-batch

1. **Parse and validate.** Each row gets at most one rejection reason, checked in this order:

   | Reason | Rule |
   |---|---|
   | `malformed_json` | Value is not valid JSON |
   | `missing_key` | Kafka key missing or empty |
   | `ambiguous_header` | A required header appears more than once |
   | `unsupported_schema_version` | `schema_version` header missing, null or not `1` |
   | `invalid_metadata` | `simulated_delivery_at` header missing or unparseable |
   | `missing_field` | A required field is missing or has the wrong JSON type |
   | `invalid_timestamp` | Not ISO-8601 with an explicit zone, or finer than microseconds |
   | `key_mismatch` | Kafka key differs from the payload `user_id` |
   | `invalid_event_id` | `event_id` is not a UUID |
   | `identity_mismatch` | `event_id` is not the expected uuid5 |
   | `invalid_offset` | `utc_offset_minutes` out of range or not a multiple of 15 |
   | `invalid_value` | Fails a value rule from section 1 |

   - **Identity is checked on the parsed instant**, formatted canonically, not on the raw string. Equivalent
     representations (`...08:00:00Z`, `...09:00:00+01:00`) map to one identity, and zone-less strings are rejected.
   - **Bad data is handled row by row.** Spark runs with ANSI mode on, so conversions use `try_*` functions and malformed
     JSON is detected with `try_parse_json`. In the tested cases (seven kinds of invalid message) no batch failed.
     This is not a guarantee against every failure: a bug, or unavailable Kafka, catalog or storage, still fails the query
     (see failure handling).
   - Rejections are logged per reason with a count and up to three Kafka positions, never payloads. Rows are dropped, with
     no quarantine table. Messages still inside Kafka retention could be replayed after a fix, but there is no tooling.
     An unknown `schema_version` is rejected and logged, so those events are not stored until ingestion supports it.
2. **Deduplicate within the batch.** Keep the first copy per `event_id` by (partition, offset), with its payload and
   delivery metadata. Copies with the same immutable payload are duplicates; different payloads are conflicts. Metadata
   is excluded from the comparison.
3. **Look up stored ids.** One join, pruned to the touched days, counts stored duplicates and stored conflicts.
4. **Insert-only MERGE.** `ON t.event_id = s.event_id AND t.<start> = s.<start> AND <touched-day ranges>` with
   `WHEN NOT MATCHED THEN INSERT`. Stored rows are never updated, so the first write wins. `ingested_at` is one literal
   per batch. More than 31 touched days fall back to a single min..max range.

Each batch logs one line: Kafka rows, rejections by reason, valid and unique rows, in-batch and stored duplicates and
conflicts, inserted rows, touched days, pipeline latency, maximum simulated device delay, Iceberg scan metrics and
seconds per phase. Each query also logs `lastProgress` every 30 s.

### Guarantees

Tested in the [reliability deep dive](deep-dives/reliability.md).

| Property | Statement |
|---|---|
| Uniqueness | At most one row per `event_id`; the first write wins (payload and metadata). Holds with deterministic ids, a single writer per table and the key-to-partition assumption. Kafka is read at least once, so this is not end-to-end exactly-once |
| Single writer | Iceberg commits are atomic with optimistic concurrency but there is no key uniqueness. Two concurrent writers could append the same id, so each table has one writer |
| Crash recovery | A batch whose Iceberg commit succeeded but whose checkpoint did not is replayed from the logged offsets and inserts nothing. Verified by injecting a process exit right after the `MERGE` (a test-only hook, one crash, no loop): the replay re-read 9,999 rows and inserted 0. A unit-level simulation (deleting the last `commits/N` entry) and `CommitStateUnknownException` follow the same logic |
| Replay | A fresh checkpoint re-reads all retained Kafka data into populated tables and inserts nothing; all columns of all rows were unchanged |
| Conflicts | A later payload under a stored id is counted and logged, not applied |
| Retention | Data is lost only if unread Kafka offsets expire (messages older than 7 days since publication before ingestion reads them); the query then fails. Resetting the checkpoint only skips the gap |
| Late data | Accepted at any lateness, with no watermark. Lateness costs small files in old partitions |

### Failure handling and shutdown

- **A failing query** (an exception in a batch, unreachable Kafka, catalog or storage errors) makes `run()` stop the
  others and exit 1. Compose `restart: on-failure` restarts it from the checkpoints.
- **SIGTERM** stops the three queries in parallel. An in-flight batch is cancelled, not drained, then replayed after
  restart, which the `MERGE` makes harmless. Each stop is bounded by `spark.sql.streaming.stopTimeout` (30 s) within a
  75 s grace period. Python is PID 1 so the signal reaches its handler.
- **Local-development workarounds:** the REST fixture's SQLite catalog needs `CATALOG_CLIENTS=1` to avoid `SQLITE_BUSY`
  errors under concurrent commits, and SeaweedFS uses fixed 64 MB volumes and 100 slots so writes do not stall on a nearly
  full disk. Both reinforce that these are not production components.

## 5. Storage layout

| Table | Partition | Rationale |
|---|---|---|
| `heart_rate` | `days(event_time)` | Highest volume; queries are time-bounded by days or weeks |
| `steps` | `days(interval_start)` | Same access pattern |
| `sleep_stages` | `months(stage_start)` | About 20-40 rows per user-night; daily partitions would hold tiny files |

Each table declares a sort order of `(user_id, start time)`. This is a write-time request, not a statement about the
files: small streaming commits produce many small, overlapping files. Each commit writes about 4 files per touched day
partition (4 shuffle partitions), so small files are driven by batch size and late events touch old partitions.

- **Planned versus actual I/O.** Files, bytes and rows *selected* come from Spark's query plan and describe what Iceberg
  planned to read. Actual storage I/O is not visible in the plan and was not measured, so selected bytes are a planning-level
  figure, not a measure of data read.
- **Compaction** (bin-pack) merged files and sped up all-user queries, but removed per-user file skipping. Sort
  compaction, scheduling, snapshot expiry and orphan-file removal were not tested. See the
  [storage deep dive](deep-dives/storage.md).
- Bucketing by `user_id` and hourly partitions were not used at this scale (see [DECISIONS.md](../DECISIONS.md), D10).

## 6. Analytical query layer

Four persistent Iceberg views ([sql/views.sql](../sql/views.sql)) add semantics on top of the stored rows, and seven
parameterized query files ([sql/queries/](../sql/queries/)) implement Q1-Q6. Ingestion creates the views with the tables,
and their column comments are the semantic reference for the API and the natural-language layer.

```bash
docker compose run --rm query --list
docker compose run --rm query q1 user=user-0001 from=2026-11-24 to=2026-11-30
```

[scripts/query_templates.py](../scripts/query_templates.py) validates the query name, required and unknown parameters, types and ranges
(`from <= to`, at most 366 days), then **binds** values with `spark.sql(text, args=...)`; values are never substituted
into SQL text.

### Views

| View | Grain | Adds |
|---|---|---|
| `hr_readings` | one reading | `local_time`, `local_date`, `minute_utc` bucket |
| `steps_intervals` | one interval | `local_date` (exact), `duration_s` |
| `sleep_segments` | one segment | `local_start`, `duration_s` |
| `sleep_sessions` | one session | `night_date`, time in bed, onset, total sleep, minutes per stage, WASO, awakenings, efficiency |

In `sleep_sessions`, awakenings are wake segments after sleep onset and before the last sleep segment ends, and WASO is
their total. A session with no sleep has a NULL onset and zeros elsewhere. Summaries reflect the segments observed so far,
so a night can be incomplete while ingestion is catching up; there is no session-completion protocol.

### Queries

| File | Parameters | Semantics |
|---|---|---|
| `q1_resting_hr` | user, from, to | Per local day, minute-bucketed mean of `rest` readings |
| `q2_daily_steps` | user, from, to | Every requested day, with `status` `observed`, `observed_zero` or `no_data` (steps NULL, not 0) |
| `q2b_steps_in_range` | user, start, end | Steps in an arbitrary window, prorated by overlap; NULL if nothing overlaps |
| `q3_sleep_night` | user, night | One session row; no row means no recorded sleep |
| `q4_disrupted_sleep` | from, to, min_nights=3 | Ranked by average awakenings per night, then WASO; users with fewer nights are not ranked |
| `q5_hr_by_context` | from, to, user? | Per local week and context, plus an `all` row with its own minute buckets so mixed-context minutes count once |
| `q6_coverage` | from, to | Per user and day: heart-rate minutes, step minutes and the union of observed minutes |

Q6 covers only users observed in the range, since there is no users table. `coverage_pct_of_24h` is relative to a nominal
24-hour day, so it can exceed 100% on a 25-hour DST day and is not capped. Gaps are unobserved time, not proof the device
was off.

### Pruning by query

Tables are partitioned on UTC start time, and a filter on the derived `local_date` does not reach Iceberg's planner.
Queries that scan the base tables add a widened raw-timestamp filter before the exact local-date condition.

| Query | Raw UTC filter | Effect |
|---|---|---|
| q1, q5 | `event_time` ± offset window (−14 h / +36 h) | Prunes partitions |
| q2 | `interval_start` with the same window | Prunes partitions |
| q2b | `interval_start >= start − 10 min` | Prunes, using the maximum interval length |
| q6 | Both heart-rate and step branches | Prunes |
| q3, q4 | None: they read `sleep_sessions`, which aggregates per session | No pruning; the month-partitioned sleep table is small |

Spark inlines rather than materialises a CTE referenced twice, so q5, q6 and `sleep_sessions` scan twice. Measured
pruning results are in the [storage deep dive](deep-dives/storage.md#partition-pruning-re-validated).

## 7. HTTP API

A FastAPI service over a persistent **Spark Connect** server (same image, configuration and catalog), both in the default
Compose stack. It is a trusted local demonstration, **not a security boundary**: there is no authentication, the HTTP
port is bound to `127.0.0.1` and Spark Connect (15002) is not published.

| Endpoint | Purpose |
|---|---|
| `GET /health` | TCP probe plus a session round trip (5 s bound); 503 `engine_unavailable` otherwise |
| `GET /schema` | Views, columns and comments, analytical conventions, templates and limits: the one semantic source, reused by `/ask` |
| `POST /query` | `{"sql", "max_rows"?, "timeout_s"?}`: validated read-only SQL |
| `POST /query/template` | `{"name", "params", "max_rows"?, "timeout_s"?}`: the same files and validation as the CLI |

```json
{"columns":[{"name":"local_date","type":"date"},{"name":"steps","type":"bigint"},"..."],
 "rows":[["2026-11-25",5961,1043.0,72.4,105,"observed"],"..."], "row_count":7, "truncated":false,
 "max_rows":1000, "duration_ms":1190, "request_id":"api-2339...", "template":"q2"}
```

Timestamps are ISO-8601 UTC with `Z`, dates `YYYY-MM-DD`, decimals exact strings, NaN and infinity become `null`, and
array, map, struct and binary columns are rejected (`unsupported_result_type`). Errors always have the shape
`{"error": {"code", "message", "details"}}`, with engine messages reduced to one line and hosts removed.

| HTTP | Codes |
|---|---|
| 400 | `invalid_request`, `invalid_sql`, `multiple_statements`, `invalid_parameters`, `query_error`, `unsupported_result_type` |
| 403 | `forbidden_statement`, `forbidden_object`, `forbidden_function` |
| 404 | `unknown_template`, `not_found` |
| 429 | `too_many_concurrent_queries` |
| 503 | `engine_unavailable` |
| 504 | `timeout` (details: `operations_interrupted`, `worker_finished`) |

### SQL validation ([api/sql_guard.py](../api/sql_guard.py), sqlglot, Spark dialect)

1. At most 10,000 characters and exactly one statement.
2. The root must be a read-only query and the whole tree must contain no DDL, DML, `SET`, `USE`, `CACHE`, `DESCRIBE`,
   command or transaction node.
3. **Relations are scope-aware.** Every relation other than a visible CTE must be one of seven allowlisted relations
   (`x`, `health.x` or `lake.health.x`). Other namespaces, Iceberg metadata tables, file sources and table-valued
   functions are rejected.
4. **Function allowlist** (aggregates, window, date/time, math, string, `CAST`, `explode`, `sequence`), checked by the
   name Spark would execute, so `reflect`, `java_method`, `input_file_name`, `uuid` and UDFs are rejected.
5. Templates skip the guard as trusted files; a test checks that all seven pass it.

The guard narrows what runs; it is not a security boundary. sqlglot and Spark parse independently and may disagree;
valid Spark SQL that sqlglot cannot parse is rejected; the allowlist grants read access to everything in `lake.health`;
and expensive queries (for example a three-way cross join) pass. Production would need a read-only principal, catalog
grants or row-level security, authentication and quotas.

### Execution limits

- **Rows:** default 1,000, capped at 10,000, using `dataframe.limit(n+1)` to detect truncation. Neither bounds the data scanned.
- **Timeout:** default 30 s, maximum 120 s. The worker thread sets its own Spark Connect operation tag; on timeout the API
  calls `interruptTag` and waits up to 10 s. The client-side timeout is not a strict bound on server resources.
- **Concurrency:** default 2, with 429 beyond it. A slot is released only when the worker returns, so a query that ignores
  the interrupt keeps its slot. Cancelling one request left a concurrent query running (tested).
- **Session:** one Spark Connect session per process. After a connection or session error it is dropped and the request
  retries once on a new session, only if its deadline has not passed. The first request after a server restart
  recovered by itself in about 22 s.

Environment variables: `API_MAX_ROWS`, `API_QUERY_TIMEOUT_S`, `API_MAX_CONCURRENT`, `API_HOST_PORT`.

## 8. Natural-language interface

`POST /ask` on the same service, **disabled by default**. It reuses `/schema`, the trusted templates, the SQL guard and the
shared Spark Connect path, with no second engine or semantic model.

```mermaid
sequenceDiagram
    participant C as Client
    participant A as API
    participant M as LLM provider
    participant S as Spark Connect
    C->>A: POST /ask (question)
    A->>M: schema prompt + today + latest data date + question
    M-->>A: JSON plan (status, template or SQL, assumptions)
    alt status is clarify or unsupported
        A-->>C: message and assumptions (no SQL executed)
    else status is query
        A->>A: validate template parameters or SQL guard
        alt plan unusable
            A->>M: one repair attempt with the reason
            M-->>A: new plan, or 422
        end
        A->>S: bounded execution (trusted template or guarded SQL)
        S-->>A: rows
        A-->>C: plan, assumptions, exact SQL, results
    end
```

1. **Prompt.** The system prompt is the `/schema` payload plus rules and three examples, identical for every question so a
   provider can cache it. The user message adds `today`, `latest_data_date` (from Iceberg metadata, cached for 5 minutes)
   and the question.
2. **Plan.** The model returns JSON matching an explicit schema: `status` (`query`, `clarify`, `unsupported`),
   `template_name` with parameters **or** `sql`, `assumptions` and `message`.
3. **Validation.** A template must exist and its parameters pass the same `parse_params` as the CLI, then the trusted
   template SQL runs with bound arguments. Raw SQL must pass the guard. An unusable plan gets one repair attempt
   (`ASK_REPAIR_ATTEMPTS`), otherwise 422.
4. **Execution** uses the same bounded path as `/query`. One deadline (`ASK_TIMEOUT_S`, default 90 s) covers generation,
   repair and execution. LLM calls have their own concurrency limit (`ASK_MAX_CONCURRENT`, default 1).

The response has `status` (`answered`, `clarification_needed`, `unsupported`), the `plan`, the exact `sql`,
`assumptions`, `result`, `context` dates and `llm` metadata. No conversational answer is generated: a check that the
numbers appear in the results would not show the answer is grounded.

### Providers ([api/llm_client.py](../api/llm_client.py))

| `LLM_PROVIDER` | Client | Notes |
|---|---|---|
| `disabled` (default) | none | `/ask` returns 503 `llm_disabled` |
| `anthropic` | Anthropic SDK, `LLM_MODEL` (for example `claude-opus-5-5`), `ANTHROPIC_API_KEY` | JSON-schema output, cached system prompt, SDK retries off |
| `openai_compatible` | `httpx` to `{LLM_BASE_URL}/chat/completions` (Ollama, Gemini's OpenAI-compatible endpoint, others); `LLM_MODEL`, `LLM_API_KEY`, `LLM_MAX_TOKENS` (default 1024) | Strict JSON-schema response format; HTTP 429 maps to `llm_rate_limited` |

Examples are in the [README](../README.md#query-examples). Both clients record token counts, never content, and
keep credentials and provider responses out of errors and responses.

| HTTP | Codes |
|---|---|
| 503 | `llm_disabled`, `llm_unavailable`, `llm_rate_limited` |
| 504 | `llm_timeout`, `timeout` |
| 422 | `invalid_model_output`, `generated_sql_rejected` (not executed), `invalid_template_parameters`, `llm_refused` |

### Rules given to the model

Prefer templates; heart-rate averages are minute-bucketed estimates; never turn missing data into zero; sleep uses
`night_date` semantics; coverage is observation, not device state; raw SQL includes the widened UTC filter. Relative
periods are explicit ("yesterday" is today − 1, "last week" the previous Monday-Sunday, "the latest day" is relative to
`latest_data_date`). Medical advice, predictions, writes and unavailable metrics are `unsupported`; questions without a
user or resolvable period are `clarify`. The model is instructed but not trusted: parameters and SQL are validated, and a
valid query can still answer a different question than the one asked.

### Evaluation status

- **Deterministic tests** ([api/tests/test_natural_language.py](../api/tests/test_natural_language.py)) use a scripted model and a fake engine to
  cover both plan paths, clarify and unsupported answers, repair and rejection, rejected generated SQL, deadlines, slot
  release and absence of credential leakage.
- **Real-model evaluation** ([api/eval/](../api/eval/)): 21 fixed cases over an isolated dataset (`lake.eval`, loaded by
  `scripts/load_eval_data.sh`). Expected results are computed at run time from reference queries, and structured-output
  validity, guard acceptance, execution, correctness and behaviour are reported separately. The runner applies request
  and token limits to every call, reports quota errors separately and resumes interrupted runs.
- **Status:** one full 21-case run on a free tier with `gemini-3.5-flash-lite` (2026-12-01): structured output 21/21, executed 12/12, analytically correct 11/12, behaviour 21/21. The miss mapped "overall heart rate, last 7 days" to the per-user template `q5`. All answers used templates, so raw SQL was not exercised; one run, small set. The Ollama path is configured but was not exercised against a real model. No paid calls were made. Results: `api/eval/results`. `--references-only` computes the expected results without a model; all 12
  references execute, and the `latest-day` case legitimately returns no rows.

## 9. Configuration, performance and resource usage

### Configuration

Main variables (full lists are in the sections above and in [docker-compose.yml](../docker-compose.yml)):

| Component | Variables |
|---|---|
| Generator | `GEN_SINK`, `GEN_MODE` (`live`/`backfill`), `GEN_PROFILE`, `GEN_SEED`, `KAFKA_BOOTSTRAP` |
| Ingestion | `INGEST_TRIGGER`, `INGEST_MAX_OFFSETS`, `INGEST_*` isolation settings |
| API | `API_HOST_PORT`, `API_MAX_ROWS`, `API_QUERY_TIMEOUT_S`, `API_MAX_CONCURRENT` |
| Natural language | `LLM_PROVIDER`, `LLM_MODEL`, `LLM_BASE_URL`, `LLM_API_KEY`, `LLM_MAX_TOKENS`, `ANTHROPIC_API_KEY`, `ASK_*` |

### Performance and resource usage

Updated generator, arm64 laptop with Podman, single runs, nothing else running except the stack. Datasets: `small` is
10 users × 7 days (seed 42, ending 2026-10-26) and `medium` is 50 users × 30 days. Figures are indicative, not a
benchmark of Kafka, Spark or Iceberg. Compaction and pruning measurements are in the
[storage deep dive](deep-dives/storage.md), and recovery and reconciliation in the
[reliability deep dive](deep-dives/reliability.md).

| Stage | Workload | Result | Method and caveats |
|---|---|---|---|
| Generation | small, 55,154 events / medium, 1,049,835 events (292 MB JSON) | 1.1 s / 22 s, about 50k events/s on one core | The generator alone, one core |
| Publishing | same two backfills to Kafka (3 partitions per topic) | 49k and 48.5k messages/s; 0 failed, 0 undelivered | Generator's own publisher summary, first send to last acknowledgement. Bound by generation, so not a Kafka benchmark. Peak memory: generator 57 MiB, Kafka about 520-590 MiB |
| Ingestion | small / medium, fresh checkpoint and empty namespace | 55,034 rows in 13 s (about 4k rows/s) / 1,045,039 rows in 44 s (about 24k rows/s) | `INGEST_TRIGGER=availableNow`, 100k offsets per trigger, three queries concurrently. The small run is dominated by fixed per-batch cost. Medium: 12 batches, mean 7.7 s, maximum 15.3 s; time split read and validate 45%, dedupe statistics 18%, stored-id lookup 9%, `MERGE` 22%. Duplicates are 120 and 4,796 rows respectively, with 0 rejected and 0 conflicts. Ingestion peak 1.8 GiB (1.5 GiB driver heap) |

Query templates through the CLI on `lake.health` (10 users, local dates 2026-11-24..12-01; heart rate 35,457 rows in 13
files, steps 10,616 rows in 16 files, sleep 4,231 rows in 5 files). One run each, `docker compose run --rm query ...`,
timing planning plus execution in a local Spark session (not Spark start-up) while ingestion was idle:

| Query | Example | Time | Files selected | Rows scanned |
|---|---|---|---|---|
| q1 | user-0001, 11-24..11-30 | 4.9 s | 7 | 30,239 |
| q2 | user-0001, 11-28..12-02 | 4.5 s | 5 | 6,586 |
| q2b | user-0001, 44.5 min window | 5.4 s | 1 | 866 |
| q3 | user-0003, night 11-27 | 4.8 s | 7 | 5,319 |
| q4 | 7 nights | 4.7 s | 10 | 8,462 |
| q5 | all users, 7 days | 6.4 s | 22 | 70,910 |
| q6 | all users, 7 days | 6.1 s | 44 | 92,132 |

At this size time is dominated by fixed per-query overhead. "Files selected" and "rows scanned" come from the plan, not
from storage reads.

HTTP API (`curl` `time_total` against `127.0.0.1:8000` after restarting Spark Connect and the API; "first" is the first
request of its kind after `/health` returned ok):

| Request | First | Warm |
|---|---|---|
| `q1` template (7 days, 1 user) | 3.5 s | 0.36-0.62 s (5 runs) |
| Raw SQL aggregate (2 days) | 0.55 s | 0.21-0.23 s |
| `/schema` | 0.40 s | 2 ms (cached) |
| `q6` template (7 days, all users) | 2.3 s | 1.2-1.5 s |

**Memory and disk.** On a Docker VM with 9 GB, default stack, small profile, steady state is about 2.6 GiB in total (Spark
Connect about 1 GiB, ingestion about 0.6 GiB, Kafka about 0.6 GiB, catalog about 0.2 GiB, SeaweedFS about 0.15 GiB, API
about 0.1 GiB). **6 GB for Docker is a recommendation with headroom, not a tested lower limit.** Images take about 4 GB (the
1.45 GB Spark image is shared) and data volumes were about 2 GB on the machine used, which also holds earlier benchmark
topics. The optional local model adds its image, a download of a few GB and roughly 3 GB of memory (an estimate, not
measured).

Measurements of the original generator, which produced about 2.3× more events per user-day, are not comparable and are
not repeated here. They remain in earlier committed versions of this file (checked in the Git history).

### Engine choice and scale

Spark covers streaming ingestion, `MERGE` and queries in one runtime. It is heavier than the demo data needs, and no other
engine was benchmarked, so no speed comparison is made. Moving Spark from local mode to a cluster was not tested and
would need changes: executor configuration, packaging, checkpoints on shared storage, and re-measuring ingestion and
`MERGE` behaviour. Hypotheses to evaluate at larger volumes, with no thresholds established:

- Large day partitions may justify bucketing by `user_id`.
- Scheduled and sort-based compaction may be needed to balance all-user speed against per-user file skipping.
- Higher sampling rates or more metrics may justify hourly partitions.
- More than one ingestion writer would need a design with a uniqueness guarantee.

`./scripts/smoke.sh` runs a stack compatibility smoke test (Kafka round trip, Iceberg writes through the S3 API, day
partitioning, snapshots, dedupe before `MERGE`, restart and replay, catalog persistence).

## 10. Operational limitations

| Area | Limitation |
|---|---|
| Infrastructure | Single node and broker, no replication or catalog HA; REST fixture and SeaweedFS are not production components |
| Ingestion | One writer per table; Iceberg does not enforce key uniqueness; not end-to-end exactly-once |
| Bad input | Rejected and conflicting messages are logged, not stored; replay from Kafka is possible within retention but untooled; an unknown schema version is dropped |
| Retention | Data is lost only if unread Kafka offsets expire (older than 7 days since publication); the query then fails |
| Storage | Small files from streaming; compaction, snapshot expiry and orphan removal are not scheduled; actual storage reads are not measured |
| Analytics | Minute-bucketed averages still over-weight dense sampling; coverage is relative to a nominal 24 h day; sleep sessions can be incomplete while catching up |
| API | No authentication; the guard is not a security boundary; the client timeout does not strictly bound server work |
| Natural language | Disabled by default; the full evaluation is not completed; a local model is expected to be slow on CPU (not measured) |
| Data | Synthetic, plausible but not clinically valid or representative of any population |
