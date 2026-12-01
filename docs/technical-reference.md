# Technical reference

Detailed design, guarantees, measurements and limitations of every component. The
[README](../README.md) summarises the system and its main findings; decisions and their history
are in [DECISIONS.md](../DECISIONS.md); the deep dives are in [deep-dives/](deep-dives/).

Measurements are labelled with the generator version they used. Figures marked "historical"
come from the original generator (before decision D63) and are kept for reference only.

## Data model

Three Iceberg tables in `lake.health`, defined in [sql/schema.sql](../sql/schema.sql).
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

All tables also carry `event_id`, `user_id` and `utc_offset_minutes`, plus delivery metadata kept
outside the immutable event: `simulated_delivery_at`, `published_at` and `ingested_at` (see "Ingestion").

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
  minute, then average the minutes. This stops dense workout sampling (~every 5 s vs every few
  minutes otherwise) from dominating a naive `AVG(bpm)`. It **reduces the sampling bias but
  does not eliminate it** when background readings are sparse: a minute with one reading counts
  as much as a minute with twelve, and minutes without a reading (most rest and sleep minutes)
  are skipped, not weighted, so workouts remain over-represented (measured under "Generator").
  It is not a time-weighted average. Q5 compares it with the naive average.
  Possible future improvements, not implemented: time-weighted estimation (weight each reading
  by the time it represents), bounded interpolation (carry a reading forward for at most a few
  minutes), and explicit missing-data handling (report the observed fraction of each period
  and leave longer gaps unestimated).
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

### How far the synthetic data is grounded in real measurements

The generator's parameters were **not** fitted to real data:

- They were set from the PhysioNet dataset's documented *formats*, general physiology literature
  (now verified, see below) and engineering assumptions.
- After implementation, a separate exploratory analysis compared the generator's output with
  two real datasets: [analysis/REPORT.md](../analysis/REPORT.md). The two datasets are
  [PhysioNet sleep-accel 1.0.0](https://physionet.org/content/sleep-accel/1.0.0/) (31 subjects,
  Apple Watch plus one in-lab polysomnography night) and
  [PAMAP2](https://archive.ics.uci.edu/dataset/231/pamap2+physical+activity+monitoring)
  (9 subjects, chest-strap heart rate during scripted activities).
- Neither dataset is needed at runtime or committed. The generator does not reproduce any
  real subject.

Results of the first comparison (original generator):

- **Supported:** sleep heart-rate level, sleep onset latency, N3 and REM shares, REM latency
  (centre), explicit zero-step bins, daily-step level, dense sampling during exercise, and heart
  rate rising with activity intensity.
- **Contradicted:** sleep fragmentation, sleep-stage heart-rate offsets, step-bin length,
  background heart-rate sampling, a single workout intensity for every type, and between-person
  variability.
- **Not evaluable with these datasets:** time zones and DST, delivery delays and duplicates,
  multi-night variation, free-living workouts, and older or clinical populations.

The generator was then updated once to address the contradicted items, aiming at
**consumer-wearable** data rather than the polysomnography night, and the analysis was rerun.
The before/after table, and the discrepancies deliberately left in place, are in
[analysis/REPORT.md](../analysis/REPORT.md#generator-update-and-second-comparison). The update was
informed by the observations, not fitted to them.

Both datasets are small convenience samples with specific devices and protocols. Nothing here
implies clinical validity or population representativeness.

## Generator

Pure Python 3.13, standard library only ([generator/](../generator/)). It produces a coherent,
correlated day for each synthetic user. The output is plausible synthetic data, not a
physiological simulator, and not clinically validated.

```bash
# JSON lines to stdout (default: small profile, seed 42, ending yesterday)
docker run --rm -v "$PWD/generator":/app -w /app python:3.13.18-slim python main.py --end-date 2026-10-26 > events.jsonl
# Tests: deterministic correctness + statistical plausibility
docker run --rm -v "$PWD/generator":/app -w /app python:3.13.18-slim sh -c "pip install -q -r requirements-dev.txt && python -m pytest"
```

Flags (or `GEN_*` env vars): `--profile small|medium|large`, `--users`, `--days`, `--seed`,
`--end-date`, `--output`.

### Two layers

1. **Physiology ([physiology.py](../generator/physiology.py)): what happened.** Per user and local
   date: a sleep window, a minute timeline (`rest` by default, walking bouts, an optional
   workout, then `sleep`), a sleep hypnogram, per-minute step cadence, and an underlying heart
   rate that follows the activity with a short lag. All three metrics come from the same timeline.
2. **Device ([device.py](../generator/device.py)): what was recorded, and when it arrived.** The
   watch is off during a daily charging window and on some nights, and records nothing then.
   While worn it samples heart rate irregularly (a sparse per-user background of a few minutes,
   dense during workouts, about 5% of readings dropped), emits contiguous step intervals
   including zeros (fixed 10-minute clock bins or variable 1-10 minute intervals, depending on
   the simulated device), and records sleep only for nights worn throughout. Connectivity outages **do not stop recording**: they delay upload until
   reconnection. Occasionally an upload batch is sent twice.

Physiology never depends on device settings. Each (user, date, concern) has its own seeded
random stream, and a test checks this independence.

### Generation unit, day boundaries and DST

- A unit is one user and local date d, **from waking on d to waking on d+1**. The night
  belongs to the date the user went to bed (consistent with `night_date`). The unit's start
  is the previous night's wake time, recomputed from that night's own random stream.
- All instants are UTC epoch seconds on a whole-minute grid. Local wall-clock times (bedtime,
  workout, charging) are converted with `zoneinfo`, so DST days have 23 or 25 hours of minutes
  rather than a fixed 1,440.
- Everything that could cross into the next unit is confined to its own unit: outages are
  clipped at the unit end, and the upload schedule extends one hour past it so the night's
  sleep (uploaded after waking) is delivered. A unit's events, delivery times and duplicates
  therefore depend only on (seed, user, date). Overlapping date ranges produce identical
  events for shared dates, and adding users does not change existing ones (tested).

### Delivery order and envelope

- Output is globally ordered by `simulated_delivery_at`. A unit only delivers after its own
  start, so after generating date d for all users, everything delivered before the earliest
  wake on d+1 is released from a heap. The remainder is flushed at the end (tested).
- JSON-lines output wraps each record in an envelope. `event` is the immutable health record.
  `simulated_delivery_at` is delivery metadata. Duplicate uploads repeat the identical `event`
  with a later `simulated_delivery_at`.

```json
{"simulated_delivery_at":"2026-10-20T14:28:11.000000Z","metric":"heart_rate","event":{"event_id":"6b509be1-...","user_id":"user-0004","event_time":"2026-10-20T14:15:22.839000Z","utc_offset_minutes":120,"bpm":84,"activity_context":"rest"}}
```

The four timestamps and their latencies are defined under "Kafka publishing".

### Run profiles (measured, Python 3.13, arm64 laptop)

Updated generator (counts include duplicate uploads):

| Profile | Users × days | Events | heart_rate / steps / sleep_stages | Duplicates | Time |
|---|---|---|---|---|---|
| `small` (default) | 10 × 7 | 55,154 (15 MB JSON) | 38,136 / 11,861 / 5,157 | 120 | 1.1 s |
| `medium` | 50 × 30 | 1,049,835 (292 MB JSON) | 667,309 / 272,516 / 110,010 | 4,796 | 22 s |
| `large` | 100 × 60 | ≈4.2 M (estimate) | | | ≈1.5 min |

Original generator (historical): small 129,140 events (110,161 / 17,508 / 1,471, 602
duplicates, 2.4 s); medium 2,637,526 (46 s). Heart-rate volume fell about 65% (sparse
background sampling); sleep segments rose about 3.5× (fragmented nights); steps fell about 30%
(fixed 10-minute bins for some devices).

Throughput is about 50k events/s on a single core. `large` exists for benchmarking only.

### Datasets in the running stack

All three were loaded on 2026-12-01 into fresh volumes (no original-generator events exist in
them), with the updated generator as committed in `f7d2eb5` (source hash `0a2e7709a95a`, verified
identical to the code that generated them) (SHA-256 prefix of `generator/{device,main,physiology,profiles,publisher}.py`
concatenated). Reconciled with [scripts/reconcile.py](../scripts/reconcile.py).

| Dataset | Topics → namespace | Configuration | Unique events | Reconciliation |
|---|---|---|---|---|
| Demonstration | `health.*` → `lake.health` | live, small (10 users), seed 42, 7 days of history from 2026-11-24, stopped after a few minutes of real time | 50,358 | Kafka distinct valid ids = table ids, 0 duplicates |
| Evaluation | `eval.*` → `lake.eval` | backfill, small, seed 42, local dates 2026-10-20..26 | 55,034 | As above, and table ids **equal** the ids the generator produces for this configuration |
| Benchmark | `bench.*` → `lake.bench` | backfill, medium (50 × 30), seed 42, end 2026-10-26 | 1,045,039 | As above, including equality with the generator's ids |

### Parameters and sources

Source of each parameter as **implemented**:

- **F** = a format fact from the PhysioNet documentation or files
- **L** = verified literature (references below)
- **S** = engineering assumption

The last column is the **empirical check** from [analysis/REPORT.md](../analysis/REPORT.md)
after the update. **E** marks values informed by those observations: they remain engineering
choices, not fitted estimates.

| Parameter | Value | Source | Empirical check (updated generator) |
|---|---|---|---|
| Sleep stage labels | wake, n1, n2, n3, rem | F | Matches (PhysioNet's old stage 4 merges into N3) |
| HR as timestamped bpm readings, steps as counts per bin | | F | Matches |
| Sleep epoch | 30 s | F (observed in the label files) | Matches |
| Sleep cycles | ~90 min (65–130), N3 early, REM late | S (book reference [2] not verified) | N3/REM shares, REM latency centre supported |
| Sleep fragmentation | stage bouts mean 8–10 min; brief wake 0.5–2 min (p 0.1–0.3 by user), brief N1 0.5–1 min (p 0.5) | S, E | N1 share, WASO, transitions close. Awakenings 8 vs PSG 12, kept lower on purpose (assumed consumer staging, not verified). |
| Sleep need | 6.5–8.5 h per user, ±0.6 h nightly, clamped 5–10 h | L [3] (7–9 h recommended for adults) | Not evaluable (lab protocol) |
| Max heart rate | 208 − 0.7 × age | L [4] | Not evaluated |
| Workout heart rate | resting + fraction of HR reserve: cycling 0.55, running 0.75, strength 0.45, × personal effort 0.85–1.15 | L [4, 7] concept; type order E (PAMAP2); values and strength S | Differentiated by type. Absolute PAMAP2 values not copied. |
| Walking cadence | ~100 steps/min, per bout 70–125 | L [6], S | Not directly evaluable (10-min bins) |
| Walking bouts | median 6 min (2–30), mean 6/10/14 per day by activity level | S, E | Fewer tiny and saturated 10-min bins than before |
| Daily steps by activity level | emergent, median ≈ 6.7k in the demo sample | L [5] bands | Inside the 5k–10k band, a little below PhysioNet's 9k |
| Resting heart rate | N(64, 9) per user, clamped 45–95 | S, E | Population SD ≈ 9 as observed (10-user sample: 6) |
| Within-person variation | daily offset N(0, 2) bpm, per-minute noise SD 1.5 | S | Not separately evaluable |
| Activity offsets | rest +5, walk +32, sleep −8 bpm, circadian ±3 bpm | S, E (walk) | Direction supported, walk raised moderately |
| Sleep-stage HR offsets | wake +3, N1 +1, N2 0, N3 0, REM +2 | E | Small offsets as observed. Real N3 slightly above N2 not copied. |
| Running cadence | ~160 steps/min | S | Not evaluable |
| HR sampling | per-user background 180–420 s, walk half, workout 5 s; each gap × 0.25–1.75; 5% dropped | E (background), S | Matches the ambulatory background. Unlabelled dense bursts not modelled. |
| Step bins | per device: fixed 10-min local-clock bins or variable 1–10 min; split at non-wear, midnight, unit boundary; zeros included | F/D (PhysioNet export), S (mix) | Fixed bins match that export. Zeros supported. |
| Device | charge 30–90 min/day, nights worn with p 0.7–1.0, 0–1.5 outages/day, upload every 5–15 min, 0.5% duplicate batches | S | Not evaluable |

References, verified against PubMed on 2026-12-01 except the two books:

1. Berry RB et al. *The AASM Manual for the Scoring of Sleep and Associated Events.* American Academy of Sleep Medicine. (book, not verified)
2. Carskadon MA, Dement WC. "Normal Human Sleep: An Overview." In *Principles and Practice of Sleep Medicine.* (book chapter, not verified)
3. Hirshkowitz M et al. *Sleep Health* 2015;1(1):40–43. PMID 29073412.
4. Tanaka H, Monahan KD, Seals DR. *J Am Coll Cardiol* 2001;37(1):153–156. PMID 11153730.
5. Tudor-Locke C, Bassett DR Jr. *Sports Med* 2004;34(1):1–8. PMID 14715035.
6. Tudor-Locke C et al. *Br J Sports Med* 2018;52(12):776–788. PMID 29858465.
7. Karvonen MJ, Kentala E, Mustala O. *Ann Med Exp Biol Fenn* 1957;35(3):307–315. PMID 13470504.
8. Walch O, Huang Y, Forger D, Goldstein C. *Sleep* 2019;42(12). PMID 31579900 (the PhysioNet dataset's paper).

### Measured result to keep: workout sampling bias

Small profile, seed 42, end date 2026-10-26, unique events. The "simulated true mean" is the
generator's underlying heart rate averaged over every worn minute. It exists only because the
data is synthetic.

| Generator | Naive mean (all readings) | Minute-bucketed mean | Simulated true mean | Readings per minute (workout / rest) |
|---|---|---|---|---|
| Original (historical) | 85.4 bpm | 74.8 bpm | 74.4 bpm | 11.3 / 1.1 |
| Updated | 100.2 bpm | 81.7 bpm | 77.7 bpm | 11.4 / 1.0 (but only ~1 rest minute in 5 has a reading) |

- Dense workout sampling inflates the naive average in both versions, now by about 22 bpm.
- With the original 60-s background almost every worn minute had a reading, so minute buckets
  were close to the true mean. With sparse background sampling, minutes without a reading are
  skipped, workout minutes keep full weight, and the minute-bucketed mean overstates by
  about 4 bpm. It still removes most of the bias, but it is not a time-weighted average.
- Q5's definition is unchanged. Time-weighted estimation, bounded interpolation and explicit
  missing-data handling are possible future improvements (see "Query rules"). The natural-
  language layer is told to describe averages as minute-bucketed estimates, not time-weighted
  means.

### Simplifications (deliberate)

No cross-day physiological effects. One workout at most per day. No naps. One device per
user. Sleep is recorded only for nights worn throughout (no partial nights). No conflicting
payloads are generated (ingestion tests craft them directly).

## Kafka publishing

[generator/publisher.py](../generator/publisher.py) is the only module that imports
`confluent-kafka` (2.16.1, bundled librdkafka). The generator modules stay Kafka-free and
testable in isolation.

```bash
docker compose up -d generator          # live mode: 7 days of history, then real time
docker compose logs -f generator        # progress every 10 s
docker compose --profile test run --rm generator-test   # unit + Kafka integration tests
```

### Message contract (schema_version 1)

| Part | Content |
|---|---|
| Topic | `health.heart_rate`, `health.steps`, `health.sleep_stages`. 3 partitions, created by `kafka-init`. Broker auto-create is off. |
| Key | `user_id` |
| Value | The immutable event as compact JSON. Duplicate uploads are byte-identical. |
| Headers | `simulated_delivery_at`, `schema_version` |
| Record timestamp | `published_at` (CreateTime) |

**Ordering is per topic-partition only.** A user's messages land in one partition per topic
and keep their delivery order there. Nothing is ordered across topics or across partitions
(tested).

### Timestamps and latencies

| Name | Meaning | Where |
|---|---|---|
| Event timestamps | When the measurement happened (`event_time`, `interval_*`, `stage_*`) | Value |
| `simulated_delivery_at` | When the simulated device uploaded it | Header (Step 4: column) |
| `published_at` | Producer-side time when `produce()` was called. Not the broker acknowledgement time. | Kafka record timestamp (Step 4: column) |
| `ingested_at` | When ingestion processed it | Set by Spark (Step 4) |

- **Simulated device delay** = `simulated_delivery_at − event end`. Modelled behaviour.
- **Historical data age** = `published_at − event time`. A backfill artifact, not a pipeline metric.
- **Pipeline latency** = `ingested_at − published_at`. It covers producer buffering and
  batching, network, broker append, waiting in Kafka until the next micro-batch, and Spark
  processing up to the point `ingested_at` is assigned. It excludes generator compute before
  `produce()` and the Iceberg commit after `ingested_at`. Both clocks come from the same Docker
  host here. Across machines, clock skew would distort it.

### Producer guarantees and limits

- `acks=all` and `enable.idempotence=true`, with retries bounded by `delivery.timeout.ms`
  (120 s). **With a single broker and replication factor 1 there is no broker-level fault
  tolerance:** `acks=all` only means the one broker has the write, and losing its volume loses
  the data. This is a local development setup.
- The local buffer is bounded by **count (100k messages) and memory (64 MiB)**. When it is
  full, `produce()` raises `BufferError` and the publisher serves delivery reports until there
  is room. This is backpressure, so the generator slows down instead of growing memory or
  dropping messages.
- Metrics distinguish **queued** (accepted into the local buffer, not delivered), **acked**
  (confirmed by the broker), **failed** (delivery report with an error) and **undelivered**
  (still buffered when the final flush timed out). A successful `produce()` call only means queued.
- The exit code is 0 only if `failed = undelivered = 0`. A failed preflight (broker
  unreachable, topic missing) returns 2 within 15 s.

**Producer idempotence vs application duplicates.** Idempotence (producer id plus per-partition
sequence numbers) only removes duplicates created by librdkafka's own retries within one
producer session, for example when an acknowledgement was lost. It does not detect the
application sending the same event again: simulated duplicate uploads, a restarted generator
re-publishing history, or a second producer. Those share an `event_id` and are removed by
ingestion (micro-batch dedupe + insert-only `MERGE`). No Kafka transactions: they would not add
a guarantee the idempotent sink does not already give.

### Modes and shutdown

- `backfill` publishes a fixed date range as fast as backpressure allows, then exits.
- `live` (Compose default) starts `--days` ago and never ends. Each record is published once
  `simulated_delivery_at <= now`, so history catches up first and then publishing follows the
  wall clock. Nothing is published before the device "uploaded" it (tested).
- SIGTERM or SIGINT interrupts pacing and backpressure waits (at most 0.5 s), stops producing,
  flushes for up to 30 s, and logs a summary. Compose allows 40 s (`stop_grace_period`).
- Restarting the generator re-publishes the history with identical event ids and payloads but
  new `published_at` values (tested). These are application-level duplicates by design.

### Persistence and retention

- Kafka's log directory is on the `kafka-data` volume, with a fixed `CLUSTER_ID`, so topics
  and offsets survive restarts (verified: 126,853 messages before and after a broker restart).
- Topics keep 7 days (`retention.ms=604800000`, `cleanup.policy=delete`), measured from
  `published_at`. Because the record timestamp is not the simulated time, backfilled data is
  not deleted on arrival. There is no size limit, which is acceptable for local volumes.
- **If ingestion is down for longer than retention**, Kafka deletes messages it never read and
  the checkpointed offsets point at data that no longer exists. Spark's Kafka source keeps
  `failOnDataLoss=true` (Step 4), so the query fails loudly rather than silently skipping. Here
  the deterministic generator can re-publish. In production the data would need replaying from
  the source system.
- `kafka-init` settings apply when a topic is first created. Changing them later needs
  `kafka-configs.sh` or recreating the topic. Kafka warns that topic names mixing `.` and `_`
  can collide in metric names. That is harmless here, since no topic differs only by those characters.

### Measured end-to-end generation and publishing throughput (arm64 laptop, Podman, Kafka 4.2.2)

**Updated generator (2026-12-01).** Method: the generator's own publisher summary (acked
messages and wall time from first send to last acknowledgement), 3 partitions per topic,
isolated topic prefixes, fresh volumes, nothing else running except Kafka, SeaweedFS and the catalog.

| Run | Workload | Messages | Time | Rate | Result |
|---|---|---|---|---|---|
| Backfill `small` to `eval.*` | 10 users × 7 days, seed 42, end 2026-10-26 | 55,154 | 1.1 s | 49k msg/s | 0 failed, 0 undelivered |
| Backfill `medium` to `bench.*` | 50 users × 30 days, seed 42, end 2026-10-26 | 1,049,835 | 21.6 s | 48.5k msg/s | 0 failed, 0 undelivered |
| Live `small` to `health.*` | 7 days of history, then real time | 50,676 | 272 s run (SIGTERM) | real-time paced | 0 failed, 0 undelivered |

Messages per second are about the same as before because publishing is still bound by
generation (about 50k events/s on one core). The updated workload has fewer, relatively more
sleep-heavy messages per user-day, so the same rate covers about 2.3× more simulated time.
Peak memory: generator 57 MiB, Kafka about 520-590 MiB.

**Historical, original generator (before D63).** Kept for reference: different workload (about 2.3× more events per user-day, mostly heart-rate readings), so not directly comparable with the table above.

These figures cover generating events and publishing them, end to end. This is not an isolated
Kafka throughput benchmark.

| Run | Messages | Time | Rate | Result |
|---|---|---|---|---|
| Backfill `small` | 129,140 | 2.7 s | 48k msg/s | 0 failed, 0 undelivered |
| Backfill `medium` | 2,637,526 | 53.6 s | 49k msg/s | 0 failed, 0 undelivered |
| Tiny buffer (50 msgs / 64 KiB) | 3,324 | 2.0 s | 1.6k msg/s | 215 backpressure waits, nothing lost |
| Broker rejects every batch (`max.message.bytes=64`) | 200 | 0.5 s | | 200 failed, 0 acked, exit code 1 |
| Live, SIGTERM after 25 s | 126,853 | | | Stopped in ~0.1 s, 0 undelivered, exit code 0 |

The rate is bound by generation (the generator alone does about 55k events/s), not by Kafka. Peak memory:
generator about 110 MiB, Kafka about 600–700 MiB (512 MiB heap). Kafka disk after both
backfills: 220 MB (lz4).

## Ingestion

[ingestion/ingest.py](../ingestion/ingest.py) is Spark Structured Streaming in local mode. It runs
three independent queries (`ingest_heart_rate`, `ingest_steps`, `ingest_sleep_stages`), one per
topic and table, each with its own checkpoint under `/checkpoints/ingest/<metric>`. It uses native
Spark SQL only: no Python UDFs, no state store, no watermark.

```bash
docker compose up -d ingestion                         # 30 s trigger, resumes from checkpoints
docker compose --profile test run --rm ingestion-test  # 14 validation + 13 end-to-end tests
```

| Setting (env) | Default | Meaning |
|---|---|---|
| `INGEST_TRIGGER` | `30 seconds` | Processing-time trigger, or `availableNow` (catch up, then exit) |
| `INGEST_MAX_OFFSETS` | 100000 | `maxOffsetsPerTrigger`: micro-batch size bound per query |
| `INGEST_MERGE_CONDITION` | `id_time_days` | MERGE condition (for experiments): `id`, `id_time`, `id_time_days` |
| `INGEST_TOPIC_PREFIX`, `INGEST_NAMESPACE`, `INGEST_CHECKPOINT_ROOT` | `health.`, `lake.health`, `/checkpoints/ingest` | Isolation for tests and benchmarks |

Source options: `startingOffsets=earliest` (applies only to a new checkpoint),
`includeHeaders=true`, `failOnDataLoss=true`, and bounded Kafka admin timeouts. Tables are
created from [sql/schema.sql](../sql/schema.sql) at startup. Missing metadata columns are added
to existing tables with `ALTER TABLE ... ADD COLUMNS`, because `CREATE TABLE IF NOT EXISTS`
does not migrate.

### Per micro-batch

1. **Parse and validate.** Kafka key, value, headers, partition, offset and timestamp are
   extracted, and the value is parsed with an explicit schema. Each row gets at most one
   rejection reason, checked in this order:

   | Reason | Rule |
   |---|---|
   | `malformed_json` | Value is not valid JSON |
   | `missing_key` | Kafka key missing or empty |
   | `ambiguous_header` | A required header appears more than once |
   | `unsupported_schema_version` | `schema_version` header missing, null or not `1` |
   | `invalid_metadata` | `simulated_delivery_at` header missing or unparseable |
   | `missing_field` | A required field is missing, or has the wrong JSON type |
   | `invalid_timestamp` | Not ISO-8601 with an explicit zone, at most microsecond precision |
   | `key_mismatch` | Kafka key differs from the payload `user_id` |
   | `invalid_event_id` | `event_id` is not a UUID |
   | `identity_mismatch` | `event_id` is not the expected uuid5 |
   | `invalid_offset` | `utc_offset_minutes` out of range or not a multiple of 15 |
   | `invalid_value` | Fails a Step 1 value rule. Intervals must have positive length within the maximum. Steps intervals must not cross local midnight. |

   - **Identity is checked on a normalised timestamp.** The expected id is uuid5 over the
     parsed instant formatted canonically (`yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'`, UTC), not over the
     raw string. Equivalent representations (`...08:00:00Z`, `...09:00:00+01:00`) map to one
     identity and deduplicate. Zone-less strings are rejected as ambiguous.
   - Spark 4 runs with ANSI mode on, so every conversion uses `try_*` functions, and bad data
     can never fail a batch. Malformed JSON is detected with `try_parse_json`, because
     `from_json` returns a struct of nulls rather than NULL.
   - Rejections are logged per reason with a count and up to 3 Kafka positions
     (`topic/partition/offset`), never payloads. Rows are dropped, with no quarantine table.
     A new `schema_version` is rejected and logged rather than stopping the pipeline. That is
     a trade-off: those events are not stored until ingestion supports the version.
2. **Deduplicate within the batch.** Keep the first copy per `event_id` by
   `(partition, offset)`. Its payload *and* its delivery metadata are kept. Copies with the
   same immutable payload count as duplicates. Copies with a different payload count as
   conflicts. Metadata (`simulated_delivery_at`, `published_at`, `ingested_at`) is excluded
   from the comparison.
3. **Look up already-stored ids.** One join, pruned to the touched days, counts stored
   duplicates vs stored conflicts.
4. **Insert-only MERGE.**
   `ON t.event_id = s.event_id AND t.<start> = s.<start> AND <touched-day ranges on t.<start>>`
   `WHEN NOT MATCHED THEN INSERT`. Stored rows are never updated, so the first write wins.
   `ingested_at` is one timestamp per batch, set in Python as a literal, because
   `current_timestamp()` would differ between the batch's Spark jobs. More than 31 touched
   days fall back to a single min..max range, which keeps the SQL bounded.

The parsed batch is persisted once and unpersisted in a `finally` block, including on failure.
Each batch logs one line: Kafka rows, rejected by reason, valid, unique, in-batch
duplicates and conflicts, already-stored duplicates and conflicts, inserted, touched days,
pipeline latency (median and maximum of `ingested_at − published_at`), maximum simulated
device delay, Iceberg scan metrics for the lookup and the MERGE, and seconds per phase. Every
30 s each query also logs `lastProgress` (rows/s, trigger time, `maxOffsetsBehindLatest`).

### Guarantees and their limits

Tested under failure, replay and bad input in the [reliability deep dive](deep-dives/reliability.md).

- **At most one row per `event_id`, first write wins (payload and metadata).** This holds
  given deterministic event ids, a single writer per table, and the in-batch ordering
  assumption (D12). Kafka is read at least once. **This is not end-to-end exactly-once.**
- **Single writer per table.** Iceberg gives atomic snapshot commits with optimistic
  concurrency, but **no primary-key uniqueness**. An insert-only MERGE becomes an anti-join
  plus an append, and two concurrent writers could both append the same id. One query per
  table is the only writer.
- **Replays are harmless.** A fresh checkpoint re-reads everything still in Kafka and inserts
  nothing. A batch whose Iceberg commit succeeded but whose checkpoint commit did not is
  replayed from the logged offsets and inserts nothing. This was verified with a **controlled
  simulation**: the last `commits/N` checkpoint entry is deleted, not an injected process crash.
  `CommitStateUnknownException` (commit outcome unknown) is safe for the same reason.
- **Conflicts are detected, not resolved.** A later payload under a stored id is counted and
  logged, and the stored version stays. Corrections are out of scope.
- **Retention.** If ingestion is down longer than Kafka retention (7 days), unread messages
  are deleted and `failOnDataLoss=true` fails the query. **Resetting the checkpoint does not
  recover the missing data.** It only skips past the gap. Recovery needs a replay from another
  source (here, re-running the deterministic generator for those dates).
- **Late and historical events** are accepted at any lateness, with no watermark. Lateness
  only costs small files in old partitions (storage deep dive).

### Local-development trade-offs found during ingestion

- **Iceberg REST fixture on SQLite:** SQLite allows one writer. With the fixture's default pool
  of 2 JDBC connections, three queries committing concurrently failed with `SQLITE_BUSY` /
  `SQLITE_BUSY_SNAPSHOT` (HTTP 500, `CommitStateUnknownException`). The workaround is
  `CATALOG_CLIENTS=1`, which serialises all catalog database access. That is acceptable for one
  local process, and it is one more reason the fixture is not a production catalog.
- **SeaweedFS volume slots** are derived from free disk unless set explicitly. On a nearly full
  disk, writes hung, so the volume size and count are now fixed (64 MB, 100 volumes).
- **Small files:** each commit writes about 4 files per touched day partition (see the storage
  deep dive).

### Failure handling and shutdown

- **A failing query** (an exception in a batch, Kafka unreachable after the bounded admin
  timeout, catalog or storage errors) makes `run()` stop the other queries and exit 1.
  Compose `restart: on-failure` restarts the process, which resumes from the checkpoints.
- **SIGTERM** stops all three queries in parallel. A batch in flight is **cancelled, not
  drained**. It was not checkpointed, so it replays after restart, and the MERGE makes that
  harmless. Waiting for `isTriggerActive=false` would not prevent another trigger from
  starting, so the design does not rely on it. Each stop is bounded by
  `spark.sql.streaming.stopTimeout` (30 s), within the 75 s `stop_grace_period`. Measured
  stops took 0.0–0.1 s.
- **Python is PID 1.** The container runs `python ingest.py` (Python 3.13), and PySpark launches the JVM
  as a child. With `spark-submit` as PID 1, SIGTERM reached the JVM, the Python handler never
  ran, and Python's stderr was merged into the JVM's stdout.

### Measured (arm64 laptop, Podman, Docker VM 7.7 GB / 4 CPU)

**Updated generator (2026-12-01).** Method: `INGEST_TRIGGER=availableNow` on a fresh checkpoint
and empty namespace; time from "ingest started" to the last batch log line; phase split from the
per-batch `seconds` field; memory from `docker stats` sampled every 2 s. Default 100k max offsets
per trigger, 3 metric queries running concurrently.

| Run | Kafka rows | Inserted | Query time | Rate | Notes |
|---|---|---|---|---|---|
| small → `lake.eval` | 55,154 | 55,034 | 13 s | ~4k rows/s | One batch per metric, so fixed per-batch cost dominates. Inserted = records − 120 duplicate uploads, 0 rejected, 0 conflicts. |
| medium → `lake.bench` | 1,049,835 | 1,045,039 | 44 s | ~24k rows/s | 12 batches, mean 7.7 s, max 15.3 s. Inserted = records − 4,796 duplicate uploads. |
| live → `lake.health`, history republished by a generator restart | 101,403 | 50,358 | | | The restart re-sent the 7-day history. All copies were absorbed as duplicates, 0 conflicts. |

Medium time split: read + validate 45%, dedupe statistics 18%, lookup 9%, MERGE 22%. Peak
memory: ingestion 1.8 GiB (1.5 GiB driver heap), Kafka 0.5 GiB, catalog 0.2 GiB, SeaweedFS
0.16 GiB. Versus the historical medium run (2.64 M rows, 28 batches, ~26k rows/s): the rate per
row is similar, but the workloads differ in size and mix (sleep rows are now about 10% of
rows instead of about 1%), so this is not a like-for-like throughput comparison.

**Historical, original generator (before D63).** Kept for reference: different workload (about 2.3× more events per user-day, mostly heart-rate readings), so not directly comparable with the table above.

| Run | Kafka rows | Inserted | Query time | Rate | Notes |
|---|---|---|---|---|---|
| small ×2 (re-published) | 258,280 | 128,538 | 25 s | ~10k rows/s | Exactly the generator's unique events, 0 rejected, 0 conflicts |
| medium | 2,637,526 | 2,624,141 | 101 s | ~26k rows/s | 28 batches, inserted = records − 13,385 duplicate uploads |
| live catch-up (history published 3×) | 361,819 | 126,773 | | | 235,046 duplicates absorbed (81,479 in-batch, 153,567 already stored), 0 conflicts, lag 0 afterwards |

Medium batches (100k offsets) took about 4.3 s on average and 15 s at most. Time split:
read + validate 45%, dedupe statistics 14%, **lookup 11%**, MERGE 24%. The lookup is the price
of telling stored duplicates from conflicts. Peak memory: ingestion 2.1 GB (1.5 GB driver
heap), Kafka 0.7 GB, catalog 0.2 GB, SeaweedFS 0.2 GB.

**MERGE condition vs scan** (replay of 20,000 existing rows into the 30-day medium table:
127 files, 2.22M rows. Files and bytes are *selected at planning*, rows are *returned by
the scan*. Bytes actually read from storage are not visible in the plan).

| Replay batch | Condition | Files | Selected MB | Rows read | Best time |
|---|---|---|---|---|---|
| 1 day | `event_id` | 127 | 59.6 | 2,221,179 | 3.35 s |
| 1 day | + `start` equality | 127 | 59.6 | 2,221,179 | 2.66 s |
| 1 day | + touched-day literals | 6 | 1.9 | 70,196 | 0.37 s |
| 3 scattered days | `event_id` | 127 | 59.6 | 2,221,179 | 2.58 s |
| 3 scattered days | + `start` equality | 127 | 59.6 | 2,221,179 | 2.57 s |
| 3 scattered days | + touched-day literals | 14 | 5.9 | 218,996 | 0.54 s |

Start-time equality alone prunes nothing. The insert-only MERGE plans an anti-join plus an
append, with no runtime filters, so only literal predicates on the target reach Iceberg's
planner. The touched-day literals cut files read about 10–20× here. Whether that holds for
other layouts belongs to the storage deep dive (the table already shows about 4 files per
day per commit).

## Query layer

SQL-first. Four persistent Iceberg views ([sql/views.sql](../sql/views.sql)) add analytical
semantics on top of the stored rows, without duplicating data, and seven parameterized query
files ([sql/queries/](../sql/queries/)) implement Q1–Q6. The views are created by ingestion
together with the tables. Their column comments are the semantic reference for the HTTP API
and the natural-language layer.

```bash
docker compose run --rm query --list
docker compose run --rm query q1 user=user-0001 from=2026-11-24 to=2026-11-30
docker compose run --rm query q5 from=2026-11-24 to=2026-11-30            # user optional
```

[scripts/query.py](../scripts/query.py) validates the query name, required and unknown
parameters, types (dates, zone-aware timestamps, positive ints) and ranges (from ≤ to,
at most 366 days). It then **binds** values with `spark.sql(text, args=...)`, never
substituting them into SQL text, and prints the result, run time and Iceberg scan metrics.

### Views

| View | Grain | Adds |
|---|---|---|
| `hr_readings` | one reading | `local_time`, `local_date`, `minute_utc` (minute bucket; UTC and local minutes align because offsets are multiples of 15 min) |
| `steps_intervals` | one interval | `local_date` (exact: intervals never cross local midnight), `duration_s` |
| `sleep_segments` | one segment | `local_start`, `duration_s` |
| `sleep_sessions` | one session | `night_date`, time in bed, sleep onset, total sleep, minutes per stage, WASO, awakenings, efficiency |

`sleep_sessions` definitions:

- **Awakenings** are wake segments after sleep onset and before the last sleep segment ends.
- **WASO** (wake after sleep onset) is their total minutes. The wake period before falling
  asleep and a final wake segment are excluded.
- **A session with no sleep** has `sleep_onset = NULL` and total sleep, WASO, awakenings and
  efficiency all 0.
- **Summaries reflect the segments observed so far.** Sleep is uploaded after waking, so a
  night can be incomplete while ingestion is catching up. There is no session-completion
  protocol.

### Queries

| File | Params | Semantics |
|---|---|---|
| `q1_resting_hr` | user, from, to | Per local day: minute-bucketed mean of `rest` readings (one definition of resting HR among several) |
| `q2_daily_steps` | user, from, to | **Every requested day**, even for a user with no data. `status` is `observed` / `observed_zero` / `no_data` (steps NULL, not 0). |
| `q2b_steps_in_range` | user, start, end | Overlap = `start < end' AND end > start'` (touching is not overlap). Clipped minutes. Steps prorated by overlap fraction, assuming a uniform pace. NULL when nothing overlaps. |
| `q3_sleep_night` | user, night | One session row. No row = no recorded sleep. |
| `q4_disrupted_sleep` | from, to, min_nights=3 | Ranked by average awakenings per night, then WASO. Users with fewer nights are not ranked. |
| `q5_hr_by_context` | from, to, user? | Per local week × context, plus an `all` row with **its own minute buckets**: a minute with readings in two contexts counts once overall. |
| `q6_coverage` | from, to | Per user × day: HR minutes, step minutes, and the **union** of observed minute buckets (no double counting across metrics or overlapping intervals). |

**Coverage limitations (Q6):**

- The population is **users observed within the requested date range** (at least one heart-rate
  or step observation). Without a users table, users with no data in the range cannot be listed.
- Observed minutes are the measurement. `coverage_pct_of_24h` is relative to a nominal
  24-hour day, so it **can exceed 100 on a 25-hour DST day**. It is not capped (tested:
  1500 minutes, 104.2%).
- Gaps are unobserved time, not proof that the device was off.

### Pruning, measured

Re-validated on a streamed and then compacted table in the [storage deep dive](deep-dives/storage.md).

Every query filters the **raw UTC timestamp** with the offset-widened range
(`ts >= from − 14 h AND ts < to + 36 h`), then applies the exact `local_date` condition.

- **Fixture** (10 daily files): Q1 for one day selected 2 of 10 files. A filter on
  `local_date` alone selected all 10. The filter on the derived column does not reach Iceberg.
- **`sleep_sessions`** aggregates per session, so Q3 and Q4 do not prune. They read the
  whole (small, month-partitioned) sleep table.
- **CTEs referenced twice are scanned twice.** Spark inlines rather than materialises them:
  Q5 (`by_context` and `overall`), Q6 (`counts`) and `sleep_sessions` (self-join) show 2×
  the files. This is acceptable at this scale and documented rather than optimised.

### Results on the actual Iceberg data

**Updated generator (2026-12-01).** `lake.health`: 10 users, live small profile, local dates
2026-11-24..12-01. At measurement: heart rate 35,457 rows in 13 files, steps 10,616 rows in
16 files, sleep 4,231 rows in 5 files. Method: `docker compose run --rm query ...`, one run
each; times are planning plus execution in the query container's local Spark session, not
Spark startup. Ingestion was running (idle) at the same time.

| Query | Example | Rows | Time | Files selected | Rows scanned |
|---|---|---|---|---|---|
| q1 | user-0001, 11-24..11-30 | 6 | 4.9 s | 7 | 30,239 |
| q2 | user-0001, 11-28..12-02 | 5 | 4.5 s | 5 | 6,586 |
| q2b | user-0001, 44.5 min window | 1 | 5.4 s | 1 | 866 |
| q3 | user-0003, night 11-27 | 1 | 4.8 s | 7 | 5,319 |
| q4 | 7 nights | 10 | 4.7 s | 10 | 8,462 |
| q5 | all users, 7 days | 10 | 6.4 s | 22 | 70,910 |
| q6 | all users, 7 days | 70 | 6.1 s | 44 | 92,132 |

Rows scanned fell about 2-3× for heart-rate queries (sparser background sampling) and rose for
sleep queries (about 3.5× more segments). Times are dominated by fixed per-query overhead at
this size, so they barely changed.

**Pruning on the actual data** (one local day, user-0001, `hr_readings`, 13 files): the raw
UTC filter plus `local_date` selected 3 files and 14,513 rows. `local_date` alone selected 10
files and 30,242 rows. The 3 files skipped in the second case were excluded by Iceberg's
per-file `user_id` statistics (small live-ingestion files), not by the date. The date filter
on the derived column still prunes nothing.

**Sampling bias on the lake (Q5, all users, updated generator):**

| Week | Naive mean (all readings) | Minute-bucketed mean | Difference |
|---|---|---|---|
| 2026-11-23 | 103.10 bpm | 83.00 bpm | +20.1 bpm |
| 2026-11-30 (partial) | 108.55 bpm | 83.97 bpm | +24.6 bpm |

Workout minutes average 11.4 readings each, rest and sleep minutes 1.0, but only about one
rest or sleep minute in five has any reading. Workout minutes are therefore 8.3% of the minute
buckets in the full week, far more than their share of worn time. Minute bucketing removes
most of the naive bias but not all of it (see "Measured result to keep" under "Generator" for
the comparison with the simulated true mean).

**Historical, original generator (before D63).** Kept for reference: different workload (about 2.3× more events per user-day, mostly heart-rate readings), so not directly comparable with the table above.

`lake.health`: 10 users, live small profile, 2026-11-24..30. Heart rate is 108,602 rows in
25 files, steps 16,804 rows in 12 files, sleep 1,367 rows in 4 files. Times include planning
and execution, not Spark startup.

| Query | Example | Rows | Time | Files selected | Rows scanned |
|---|---|---|---|---|---|
| q1 | user-0001, 7 days | 7 | 4.2 s | 9 | 61,610 |
| q2 | user-0001, 11-28..12-02 | 5 | 4.3 s | 4 | 7,343 |
| q2b | user-0001, 44.5 min window | 1 | 3.6 s | 1 | 2,482 |
| q3 | user-0003, night 11-27 | 1 | 4.8 s | 5 | 1,710 |
| q4 | 7 nights | 10 | 4.8 s | 8 | 2,734 |
| q5 | all users, 7 days | 10 | 5.5 s | 50 | 217,204 |
| q6 | all users, 7 days | 70 | 7.1 s | 74 | 250,812 |

**Sampling bias on the lake (Q5, all users):**

| Week | Naive mean (all readings) | Minute-bucketed mean | Bias |
|---|---|---|---|
| 2026-11-23 | 86.81 bpm | 75.13 bpm | +11.7 bpm |
| 2026-11-30 (partial) | 92.28 bpm | 75.77 bpm | +16.5 bpm |

Workout minutes average about 11.3 readings per minute vs about 1.1 at rest. Within one
context the two means agree to within about 0.2 bpm. Different sampling frequencies across
activity contexts appear to be the main contributor to the difference, consistent with the
generator-side result (85.4 vs 74.8), but they are not shown to be the only cause. The
minute-bucketed mean is an alternative estimator that reduces this sampling effect. It is not
a clinically validated ground truth.

## HTTP API (Bonus 1)

An optional FastAPI service over a persistent **Spark Connect** server. The server uses the same
Spark image and `spark-defaults` (Iceberg `lake` catalog, UTC, ANSI). Both run under the Compose
profile `api`, so the core system never depends on them.

```bash
docker compose --profile api up -d                        # spark-connect + api
API_HOST_PORT=8001 docker compose --profile api up -d     # if host port 8000 is taken
curl localhost:8000/health
curl -X POST localhost:8000/query/template -H 'content-type: application/json' \
  -d '{"name":"q1","params":{"user":"user-0001","from":"2026-11-24","to":"2026-11-30"}}'
docker compose --profile test run --rm api-test           # 71 unit + 22 integration tests
```

**This is a trusted local demonstration over synthetic data, not a production security
boundary.** There is no authentication. The HTTP port is bound to `127.0.0.1`, and Spark Connect
(15002) is not published to the host.

### Endpoints

| Endpoint | Purpose |
|---|---|
| `GET /health` | Readiness: a TCP probe, then a session round-trip (5 s bound). Returns 503 `engine_unavailable` otherwise. |
| `GET /schema` | Views and tables with column descriptions (from `DESCRIBE`, i.e. the Step 5 comments), the analytical conventions (the header of `sql/views.sql`), the templates with their descriptions (each file's header) and the limits. **One semantic source**, reused by the NL layer. |
| `POST /query` | `{"sql", "max_rows"?, "timeout_s"?}`. Validated read-only SQL. |
| `POST /query/template` | `{"name", "params", "max_rows"?, "timeout_s"?}`. The same files and parameter validation as the CLI, bound with `args`. |

Success responses have the same shape for both query endpoints:

```json
{"columns":[{"name":"local_date","type":"date"},{"name":"resting_hr_bpm","type":"double"},"..."],
 "rows":[["2026-11-28",75.74,775,881],"..."], "row_count":3, "truncated":false, "max_rows":1000,
 "duration_ms":1396, "request_id":"api-a46f...", "template":"q1"}
```

Serialization rules:

- Timestamps are ISO-8601 UTC with `Z` (the API runs with `TZ=UTC`, and the session time zone is UTC).
- Dates are `YYYY-MM-DD`.
- **Decimals are exact strings.**
- NaN and ±Inf become `null` (JSON has no representation for them).
- Array, map, struct and binary columns are **rejected** (400 `unsupported_result_type`)
  rather than serialized loosely.

Errors are always `{"error": {"code", "message", "details"}}`. That includes FastAPI request
validation errors (400 `invalid_request`), unknown routes (404) and wrong methods (405). Engine
messages are reduced to their first line with hosts, IPs and `sc://` URLs removed. Stack traces
stay in the server log.

| HTTP | Codes |
|---|---|
| 400 | `invalid_request`, `invalid_sql`, `multiple_statements`, `invalid_parameters`, `query_error`, `unsupported_result_type` |
| 403 | `forbidden_statement`, `forbidden_object`, `forbidden_function` |
| 404 | `unknown_template`, `not_found` |
| 429 | `too_many_concurrent_queries` |
| 503 | `engine_unavailable` |
| 504 | `timeout` (details include `operations_interrupted` and `worker_finished`) |

### SQL validation ([api/guard.py](../api/guard.py), sqlglot 30.32, Spark dialect)

1. At most 10,000 characters. Exactly one statement (a trailing `;` or comment is ignored).
2. The root must be a read-only query (`SELECT`, set operation, or subquery), and the **whole
   tree** must contain no DDL, DML, `SET`, `USE`, `CACHE`, `DESCRIBE`, command or transaction node.
3. **Relations are scope-aware.** An unqualified name that matches a CTE visible in its scope
   is that CTE, and its body is validated in its own scope. Every other relation, at any depth
   (subqueries, set operations, scalar subqueries), must be one of the 7 allowlisted relations,
   written as `x`, `health.x` or `lake.health.x`. The session runs `USE lake.health` once at
   creation, so unqualified names resolve to the configured namespace. Rejected: other
   namespaces and catalogs, Iceberg metadata tables (`heart_rate.files`), file sources
   (``parquet.`s3://…` ``), and table-valued functions (`range()`, `read_files()`).
4. **Function allowlist** (aggregates, window, date/time, math, string, `CAST`, `explode`,
   `sequence`), checked by the name Spark would execute. Anything else is rejected, including
   `reflect`, `java_method`, `input_file_name`, `uuid` and UDFs.
5. Templates skip the guard (they are trusted files), but a test checks that all seven pass it.

**Limitations: SQL validation is not a security boundary.**

- sqlglot and Spark parse independently and may disagree. A construct one accepts could mean
  something else to the other.
- The allowlist grants read access to everything in `lake.health`.
- Some Spark constructs cannot be parsed by sqlglot (for example named parameter markers named
  after keywords), so valid Spark SQL can be rejected.
- Expensive queries, such as a three-way cross join, pass validation. Only the timeout and the
  concurrency limit bound them.
- In production this would be enforced by the catalog: a read-only principal, Unity Catalog
  grants or row-level security, authentication, and quotas.

### Execution limits, cancellation and concurrency

- `max_rows`: default 1,000, capped at 10,000. Implemented as `df.limit(n+1)`, which keeps
  `ORDER BY` and detects truncation. **Neither `LIMIT` nor `max_rows` bounds the data scanned.**
- **Timeout** (default 30 s, maximum 120 s): the query runs in a worker thread that sets its own
  Spark Connect **operation tag** (tags are thread-local in the client). On timeout the API calls
  `interruptTag(tag)` and waits up to 10 s for the worker.
  - The 504 reports how many operations were interrupted and whether the worker finished.
  - **The client-side timeout is not a strict bound on server resources.** Work continues until
    the interrupt takes effect.
  - Tested: the timed-out operation was interrupted (`operations_interrupted: 1`), the worker
    finished, and a second interrupt for the same tag found nothing running.
- **Concurrency** (default 2): a new request beyond the limit gets 429 immediately. **A slot is
  released only when the worker thread returns**, not when the 504 is sent, so a query that
  ignores the interrupt keeps its slot.
- **Isolation, tested:** cancelling one request's tag left a concurrent long query on the same
  shared session running. Concurrent queries on the shared session returned their own results.
- **Shared session:** one Spark Connect session per process. `USE <namespace>` runs only at
  creation, and requests never change session configuration.
  - On a connection or session error the session is dropped. If the server is reachable again,
    the request retries once on a new session, **only if the request deadline has not passed**
    (unit-tested), so a retry never extends a timed-out request.
  - Measured: after a Spark Connect restart, the first request recovered by itself in 21.9 s
    (the stale gRPC call times out first). The next took 0.3 s.

### Measured (arm64, Podman, warm Iceberg tables in `lake.health`)

**Updated generator (2026-12-01).** Method: `curl` timing (`time_total`) against
`127.0.0.1:8000` after restarting Spark Connect and the API; "cold" is the first request of its
kind after `/health` returned ok (the health check already opened the Spark Connect session).
Same examples as before.

| Request | First | Warm |
|---|---|---|
| `q1` template (7 days, 1 user) | 3.5 s | 0.36-0.62 s (5 runs) |
| Raw SQL aggregate (2 days) | 0.55 s | 0.21-0.23 s |
| `/schema` | 0.40 s | 2 ms (cached) |
| `q6` template (7 days, all users) | 2.3 s | 1.2-1.5 s |

Memory: API 102 MiB, Spark Connect 1.0 GiB, ingestion 1.5 GiB idle.

**Historical, original generator (before D63).** Kept for reference: different workload (about 2.3× more events per user-day, mostly heart-rate readings), so not directly comparable with the table above.

| Request | Cold (first after start) | Warm |
|---|---|---|
| `q1` template (7 days, 1 user) | 3.9 s | 0.5–0.8 s |
| Raw SQL aggregate (2 days) | 0.6 s | 0.34 s |
| `/schema` | 0.40 s | 3 ms (cached) |
| `q6` template (7 days, all users) | 3.1–4.7 s | |

Memory, steady state:

- API about 100 MiB, Spark Connect about 1.0 GiB.
- This project with ingestion, generator and API all running: about 3.3 GB (ingestion peaks at
  about 2.1 GB while catching up).

During these measurements the dev machine's Docker VM (7.7 GB) also ran an unrelated older
stack using about 3.3 GB, and the ingestion container was **OOM-killed** once.
- **Observed:** Compose restarted it and it resumed from its checkpoints.
- **Independently verified afterwards** with a reconciliation, after letting ingestion catch up:
  every distinct valid `event_id` in the retained Kafka topics is in the table exactly once, with
  0 missing and 0 extra (heart_rate 109,096 / steps 16,893 / sleep_stages 1,367, from 403,223 /
  62,304 / 4,972 Kafka rows including duplicates). This checks event identity, not payload
  equality. No conflicts were logged.
- The combined load of both stacks does not fit in the VM.
Running the full stack plus the API needs about 5 GB free for this project. More is needed for a
local LLM later.

## Natural-language questions (Bonus 2)

`POST /ask` on the same FastAPI service. **Disabled by default.** It reuses the semantic
metadata served by `/schema`, the trusted query templates, the SQL guard, and the shared
Spark Connect execution path. There is no second query engine and no second semantic model.

```bash
# Free hosted model through the OpenAI-compatible endpoint (key from Google AI Studio, in a
# project without billing; read from a local, gitignored file, never typed on the command line):
LLM_API_KEY="$(sed -n 's/^key=//p' gemini_creds)" LLM_PROVIDER=openai_compatible LLM_MODEL=gemini-3.5-flash-lite \
  LLM_BASE_URL=https://generativelanguage.googleapis.com/v1beta/openai LLM_MAX_TOKENS=8192 \
  docker compose --profile api up -d --no-deps api
# Anthropic (paid API calls):
LLM_PROVIDER=anthropic LLM_MODEL=claude-opus-5-5 ANTHROPIC_API_KEY=... docker compose --profile api up -d --no-deps api
# Local model (free, slow on CPU), optional "nl" profile:
docker compose --profile api --profile nl up -d
docker compose --profile nl exec ollama ollama pull qwen2.5-coder:3b
LLM_PROVIDER=openai_compatible LLM_MODEL=qwen2.5-coder:3b LLM_BASE_URL=http://ollama:11434/v1 docker compose --profile api up -d

curl -X POST localhost:8000/ask -H 'content-type: application/json' \
  -d '{"question": "What was user-0003'"'"'s resting heart rate last week?"}'
```

### Flow

1. **Prompt.** The system prompt is the `/schema` payload (the `views.sql` conventions, view and
   column comments, query-file headers) plus rules and three examples. It is identical for every
   question, so it is cached by the provider. The user message adds `today`, `latest_data_date`
   (from Iceberg metadata, cached for 5 minutes) and the question.
2. **Structured output.** The model must return JSON matching an explicit schema:
   `status` (`query` / `clarify` / `unsupported`), `template_name` + `template_parameters`
   **or** `sql`, `assumptions`, `message`.
3. **Validation, never execution of raw model output.**
   - **Templates (preferred):** the template must exist, and its parameters go through the same
     `parse_params` as the CLI and `/query/template`. The **trusted template SQL** then runs with
     bound arguments.
   - **Raw SQL (fallback):** must pass the SQL guard.
   - If the plan is unusable (invalid JSON or schema, unknown template, invalid parameters, guard
     rejection), the model gets **one** repair attempt (`ASK_REPAIR_ATTEMPTS`, default 1) with the
     reason. Otherwise 422.
4. **Execution** through the same bounded path as `/query`: row limit, timeout with server-side
   cancellation, and concurrency slots.

**One deadline** (`ASK_TIMEOUT_S`, default 90 s) covers generation, repair and execution:

- Each model call gets only the remaining time as its client timeout.
- The query gets what is left after that.
- LLM calls have their own concurrency limit (`ASK_MAX_CONCURRENT`, default 1, 429 beyond it).
- Like query slots, question slots are released only when the worker thread returns.

### Response

```json
{"status": "answered" | "clarification_needed" | "unsupported",
 "plan": {"kind": "template", "template": "q1", "parameters": {"user": "user-0003", "from": "2026-10-19", "to": "2026-10-25"}}
       | {"kind": "sql", "sql": "SELECT ..."},
 "sql": "<exact SQL executed>", "assumptions": ["last week = 2026-10-19 to 2026-10-25"], "message": null,
 "result": {"columns", "rows", "row_count", "truncated", "duration_ms"},
 "context": {"today": "2026-10-27", "latest_data_date": "2026-10-27"},
 "llm": {"provider", "model", "attempts", "latency_ms"}}
```

The plan, the bound parameters (or the raw SQL) and the context dates make every executed
query reproducible.

**No conversational answer is generated.** The response contains the plan, the assumptions and
the actual query results. A second LLM call to phrase an answer is not required by the challenge.
A check that the answer's numbers appear in the results would not establish factual grounding:
it cannot detect a value attributed to the wrong user or metric.

### Providers ([api/llm.py](../api/llm.py))

| `LLM_PROVIDER` | Client | Structured output |
|---|---|---|
| `disabled` (default) | none, `/ask` returns 503 `llm_disabled` | |
| `anthropic` | Official Anthropic SDK 2.8.0, `beta.messages.create` (model from `LLM_MODEL`, e.g. `claude-opus-5-5`) | `output_config.format` JSON schema. Cached system prompt, adaptive thinking at effort `medium`, server-side refusal fallback (`fallbacks: "default"`), SDK retries off (the API owns the deadline). |
| `openai_compatible` | `httpx` to `{LLM_BASE_URL}/chat/completions` (Ollama, the Gemini OpenAI-compatible endpoint, or any compatible host). Output limit `LLM_MAX_TOKENS` (default 1024; models that always think need more). HTTP 429 maps to `llm_rate_limited`. | `response_format: json_schema` (strict) |

Verified before implementation: the SDK version accepts `output_config`, `system` with
`cache_control`, `betas`, `fallbacks` and a per-request `timeout`. The OpenAI-compatible path
was exercised against Gemini's free tier (`gemini-3.5-flash-lite`): one smoke-test question
returned a valid strict-schema plan (template q2) that executed correctly. The Ollama path is
configured but not exercised against a real model; it runs CPU-only inside the Docker VM (about
3 GB of memory for a 3B model). Both clients record token counts per call (never content) and
never include credentials or provider response bodies in errors.

Errors keep the API's structured format:

| HTTP | Codes |
|---|---|
| 503 | `llm_disabled`, `llm_unavailable`, `llm_rate_limited` (the provider returned HTTP 429: quota or rate limit) |
| 504 | `llm_timeout`, `timeout` |
| 422 | `invalid_model_output`, `generated_sql_rejected` (details include the guard code and the SQL, **not executed**), `invalid_template_parameters`, `llm_refused` |

Provider response bodies, endpoints and keys never appear in responses (tested).

### Analytical rules given to the model

The model is told, among other rules:

- **Prefer templates.**
- **Heart-rate averages are minute-bucketed;** resting HR means `q1`.
- **Never turn missing data into zero;** daily steps use `q2` with its `no_data` status.
- **Sleep uses `sleep_sessions` / `q3` / `q4`,** with `night_date` semantics.
- **Coverage uses `q6`,** and coverage is observation, not device state.
- **Raw SQL always includes the widened raw-UTC partition filter.**
- **Relative periods are defined explicitly:**
  - "yesterday" = today − 1
  - "last 7 days" = today − 7 to today − 1
  - "last week" = the previous Monday–Sunday
  - "the latest day" = relative to `latest_data_date`, not `today`
- **Medical interpretation, diagnosis or advice, predictions, writes, and missing metrics** are
  `unsupported`.
- **Questions without a user or a resolvable period** are `clarify`.

The model is instructed but not trusted. Template parameters are validated, and raw SQL must
pass the SQL guard, which reduces risk by rejecting disallowed statements, relations and
functions. The guard is **not a complete security boundary** (see "SQL validation"): a valid
query can still be expensive, or answer a different question than the one asked.

### Evaluation

- **Deterministic tests** ([api/tests/test_nl.py](../api/tests/test_nl.py), 25 tests): a scripted
  LLM and a fake engine. They cover:
  - template and raw-SQL paths
  - clarify / unsupported pass-through without execution
  - repair, then rejection
  - generated `DROP` and unauthorised relations rejected, with the engine never called
  - invalid template parameters, unknown template
  - configurable repair attempts
  - disabled, unavailable, timeout and refusal errors
  - the deadline bounding the model call and the query, with the slot released afterwards
  - 429 on question concurrency, question length limit, no leakage of endpoints or keys
  - prompt construction from the metadata, prompt size bound, the plan schema's template list
- **Real-model evaluation** ([api/eval/](../api/eval/)):
  - **Data:** 21 cases over an **isolated dataset**, `lake.eval`, loaded by
    `scripts/load_eval_data.sh` (small profile, seed 42, local dates 2026-10-20..26, `eval.*`
    topics, own checkpoints).
  - **Expected results are computed at run time** by executing each case's reference query (a
    template or reference SQL) on `lake.eval`. Row sets are compared with deterministic ordering
    and a 0.01 tolerance; scalars use a per-case tolerance.
  - **Measures reported separately:** structured-output validity, guard acceptance, execution
    success, analytical correctness, and behaviour (clarify / unsupported / malicious), plus two
    infrastructure checks (model unavailable, deadline). Every unsuccessful case is listed with
    its cause.
  - **Free-tier runs:** `--requests-per-minute`, `--tokens-per-minute` and `--requests-per-day`
    apply to every model call, repair attempts included (the limiter waits before a call;
    limiter waits are excluded from reported latency). The next call's input is estimated from
    the system prompt, question and output schema at 3 characters per token; a call whose
    estimate alone exceeds the tokens-per-minute limit fails as a quota error without a model
    call. The estimate is a heuristic (not the provider's tokenizer), output and thinking tokens
    are counted only after each call, and providers may count tokens per minute differently, so
    limits should be set slightly below the published values. A provider 429 is a quota error, listed
    separately and excluded from every measure, and stops the run; progress is saved after each
    question and `--resume` re-runs only unfinished cases.
  - **Status: full run pending** the Gemini project's quota values; no paid calls have been made.
    `--references-only` computes the expected results
    without any model call; all 12 references execute on the regenerated `lake.eval`. One
    reference (`latest-day`) returns 0 rows, as it also did before the generator update: the
    latest local date holds only the final night's sleep, with no `rest` readings. The case is
    kept unchanged (cases are fixed); an empty result is its expected answer.

## Prerequisites

- Docker with Compose v2 (amd64 or arm64).
- At least 6 GB of memory allocated to Docker (measured peak: ingestion about 2.1 GB, Kafka about 0.7 GB).
- A few GB of free disk in the Docker VM.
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
