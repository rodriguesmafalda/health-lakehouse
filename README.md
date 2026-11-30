# Health Lakehouse

AI-queryable health data system: synthetic wearable events → Kafka → Spark Structured
Streaming → Iceberg (Parquet) on S3-compatible storage → Spark SQL.

> Work in progress: stack compatibility (Step 0) and data model (Step 1). Architecture,
> decisions and trade-offs are documented here as components land; see [DECISIONS.md](DECISIONS.md).

## Data model

Three Iceberg tables in `lake.health`, defined in [sql/schema.sql](sql/schema.sql).
Synthetic data only. Measurements are plausible-looking, **not clinically validated**.

### Access patterns

The schemas are designed backwards from these queries:

| # | Question | Scope |
|---|---|---|
| Q1 | Average resting heart rate per local day, last 7 days | 1 user, days |
| Q2 | Daily steps this month, with observed coverage per day | 1 user, month |
| Q3 | Last night: total sleep, minutes per stage, wake after sleep onset, awakenings | 1 user, 1 night |
| Q4 | Users with the most disrupted sleep in October | all users, month |
| Q5 | Average heart rate per activity context per week, naive vs minute-bucketed | 1 or all users, weeks |
| Q6 | Observed data coverage per user per day (not device inactivity) | all users, days |

Every query is time-bounded, and most are per user. Questions are asked in the user's local time.

### Tables

| Table | Grain | Time fields | Values |
|---|---|---|---|
| `heart_rate` | one reading at an instant | `event_time` | `bpm`, `activity_context` (`sleep`/`rest`/`walk`/`workout`) |
| `steps` | count over an interval | `interval_start`, `interval_end` | `step_count` (0 allowed) |
| `sleep_stages` | one contiguous stage within a sleep session | `stage_start`, `stage_end`, `session_id` | `stage` (`wake`/`n1`/`n2`/`n3`/`rem`) |

All tables also carry `event_id`, `user_id`, `utc_offset_minutes` and `ingested_at`.

### Time semantics

- **UTC everywhere.** The Spark session time zone is UTC. `utc_offset_minutes` is the offset
  in effect when the event was recorded, and local time = UTC + offset. This handles DST and
  travel without a users table.
- **Intervals are half-open** `[start, end)`. Max length: 10 minutes for steps, 4 hours for a
  sleep stage. The bound keeps range filters prunable (see "Query rules").
- **Heart rate is an instant**, with no duration and no interpolation.
- **Steps over a local day:** step intervals never cross local midnight. The generator
  ends intervals at midnight and validation rejects any that cross it. A local day's
  total is therefore the exact sum of the intervals starting on that day, and it agrees with
  an overlap query over the same day.
- **Sleep belongs to a night, not a calendar day.** `night_date` = local date of
  (session start − 12 h), so sleep starting at 23:30 on Oct 3 and at 01:30 on Oct 4 both
  belong to the night of Oct 3. This assumes conventional overnight sleep. Naps and
  shift-work sleep are out of scope. `night_date` is computed at query time, not stored.
- **Event time vs ingestion time:** `ingested_at` is set by ingestion.
  `ingested_at − event time` measures late arrival (devices sync after being offline).

### Missing vs zero vs inactive

- `step_count = 0` is an observed zero: the device was recording and counted no steps.
- No row covering a time range means the time is **unobserved**: device off, not worn,
  out of battery, or not yet synced. These causes cannot be told apart from the data.
- Q6 therefore reports **observed coverage** (minutes with at least one reading, or covered
  by a step interval). It does not claim device inactivity. Gaps are never filled.

### Event identity and conflicts

- `event_id = uuid5(NAMESPACE, "<metric>|<user_id>|<start time, ISO-8601 UTC, µs>")`, where
  the start time is `event_time`, `interval_start` or `stage_start`. Producer retries and
  seeded reruns produce the same ids. `session_id` is derived the same way from the session start.
- Assumes one device per user, so two events for the same user, metric and start time are the same event.
- **Within a micro-batch:** copies of the same id are ordered by Kafka (partition, offset)
  and the first is kept. Messages are keyed by `user_id`, so all copies of an id land in one
  partition, and offset order is produce order. This is deterministic **only if** every copy
  of an event is produced with the same key and the key-to-partition mapping stays stable.
  Changing a topic's partition count, or a producer using a different partitioner, would
  break that assumption.
- **Against stored data:** first write wins. The insert-only `MERGE` ignores ids that already exist.
- **Visibility:** each micro-batch logs counts of rejected rows (by reason), in-batch
  duplicates, in-batch conflicts (same id, different payload), and ids already stored
  (deduplicated batch rows minus the commit's `added-records`). Conflicts against stored data
  cannot be told apart from plain duplicates without an extra lookup, so they are counted
  together. No extra table is used.

### Validation (applied at ingestion)

Rows failing any rule are dropped and counted by reason:

| Rule | Tables |
|---|---|
| `event_id` is a UUID string, `user_id` non-empty | all |
| start time (and `ingested_at`) not null | all |
| `utc_offset_minutes` in −720..840 and a multiple of 15 | all |
| `bpm` in 25..250, `activity_context` in the allowed set | heart_rate |
| `0 < interval_end − interval_start <= 10 min`, does not cross local midnight, `step_count >= 0` | steps |
| `0 < stage_end − stage_start <= 4 h`, `stage` in the allowed set, `session_id` not null | sleep_stages |

Columns are nullable in the table. The rules above are the contract, enforced in one place.

### Query rules

- **Heart-rate averages are minute-bucketed:** first average the readings within each
  minute, then average the minutes. This stops dense workout sampling (~every 5 s vs ~1/min
  at rest) from dominating a naive `AVG(bpm)`. It is **not** a true time-weighted average:
  a minute with one reading counts as much as a minute with twelve, and gaps longer than a
  minute are skipped, not weighted. Q5 compares it with the naive average.
- **Interval overlap:** an interval overlaps `[from, to)` when `start < to AND end > from`.
  Range totals clip each interval to the range. Steps are prorated by the overlapping
  fraction, which **assumes steps are spread uniformly within the interval** (an approximation
  only for ranges that cut through an interval of up to 10 min). Sleep minutes use
  `least(end, to) − greatest(start, from)`.
- **Partition pruning:** tables are partitioned on the start time, so overlap filters also add
  `start >= from − max_length`. Local-day filters widen the UTC range by −14 h/+12 h
  (the offset limits).

### Partitioning and file layout

| Table | Partition | Why |
|---|---|---|
| `heart_rate` | `days(event_time)` | Highest volume. Every query is time-bounded by days or weeks. Hourly would multiply small files. |
| `steps` | `days(interval_start)` | Same access pattern, similar volume. |
| `sleep_stages` | `months(stage_start)` | Roughly 20–40 rows per user-night: daily partitions would hold tiny files. Monthly matches Q4. |

Each table declares a sort order of `(user_id, start time)`. This is a **write-time request**,
not a description of the files: small streaming commits produce many small, overlapping
files, so per-user file skipping is not assumed. The storage deep dive measures file layout
and pruning before and after compaction. Bucketing by `user_id` was rejected at this scale.

### Reference dataset vs simulation assumptions

The generator's assumptions are informed by
[PhysioNet sleep-accel 1.0.0](https://physionet.org/content/sleep-accel/1.0.0/) (31 subjects,
Apple Watch plus polysomnography). The dataset is not needed at runtime and is not included.

| Observed in the reference dataset | Simulation assumption (not from the dataset) |
|---|---|
| Heart rate from the watch's optical sensor, in bpm, timestamped per reading | Heart-rate sampling intervals (not stated by the dataset), workout bursts, `activity_context` labels |
| Steps as counts per bin ("this timestamp to next timestamp"), over 7–14 days of normal life | Bin lengths, contiguous intervals with explicit zeros (real devices often omit zeros), daytime activity and workouts |
| Sleep stages wake, N1, N2, N3, REM, one lab night with an 8 h sleep opportunity | 30 s scoring epochs (sleep-study standard, not stated on the page), multiple nights per user, nightly variation |
| Timestamps relative to recording start, no clock time or time zone | Absolute times, per-user time zones and DST, device-off periods, late sync |

### Generation profiles

The default profile is small so reviewers can start and query the system in minutes.
Larger volumes are a configuration choice for benchmarking, not the default. Exact profile
sizes are set and measured in the generator step.

## Prerequisites

- Docker with Compose v2 (amd64 or arm64).
- At least 6 GB of memory allocated to Docker.
- Internet access on first build (images + pinned JARs from Maven Central).

## Stack compatibility smoke test

```bash
./scripts/smoke.sh
```

Builds the Spark image, starts Kafka, SeaweedFS, and the Iceberg REST catalog, then checks:
Kafka round trip, Iceberg writes to S3 storage, day partitioning, snapshots, micro-batch
deduplication before `MERGE`, restart with the same checkpoint, replay with a fresh
checkpoint, and catalog persistence across a catalog restart. Prints peak memory per container.

Tear down (including volumes):

```bash
docker compose --profile smoke down -v
```
