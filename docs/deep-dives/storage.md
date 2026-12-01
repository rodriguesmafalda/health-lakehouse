# Deep dive 2: Iceberg storage optimization

**Question.** How quickly does streaming ingestion accumulate small files and metadata, what does that cost queries, and
what does Iceberg's built-in compaction change, at what price?

| Finding | Result | Workload and caveat |
|---|---|---|
| Small files | About 20 files per day partition, almost all under 50 KB (heart rate: 635 files, median 36 KB) | 50 users × 30 days streamed in 5,000-offset batches |
| Compaction | Heart-rate table from 635 to 32 files with no row changed. All-user queries 1.7-2.6× faster (warm median) | Default bin-pack, 14 s of data rewrite time |
| Cost of compaction | Single-user queries selected about 4× more rows and bytes, because small files sorted by user had allowed Iceberg to skip files per user | Selected rows and bytes are scan metrics, not physical storage I/O |
| Partition pruning | A filter on the raw UTC timestamp selected about 10× fewer files than the derived local date, before and after compaction | One user, one local day |
| `MERGE` predicates | Literal touched-day predicates selected 6 of 127 files instead of all 127 | 30-day table, **original generator** |

Run: 2026-12-01, `./scripts/experiments/storage.sh` (about 9 minutes). Raw output: [results/storage/](results/storage/).

## Setup

| Item | Value |
|---|---|
| Data | The medium benchmark topics `bench.*`: 50 users × 30 days, seed 42, end 2026-10-26, 1,049,835 messages, 1,045,039 unique events (generator commit `f7d2eb5`) |
| Streaming workload | The existing `ingestion` service into an isolated namespace `lake.storage` with `INGEST_MAX_OFFSETS=5000`: **212 micro-batches** (134 heart rate, 55 steps, 23 sleep) in 210 s. Small batches imitate a long-running stream that commits every few seconds. Reconciliation afterwards: clean, ids equal the generator's |
| Large-batch reference | `lake.bench`: the same data ingested earlier with 100,000-offset batches (12 micro-batches). Measured, not compacted |
| Layout | The ingestion service's own: `days(event_time)` / `days(interval_start)` / `months(stage_start)` partitions, `WRITE ORDERED BY user_id, <start>`, `spark.sql.shuffle.partitions=4` |
| Compaction | `CALL lake.system.rewrite_data_files(table => ...)` (default bin-pack strategy and options), then `rewrite_manifests`, per table |
| Queries | The same templates and parameters before and after: q1 (user-0001, 2026-10-14..20), q2b (user-0001, 45 minutes on 2026-10-15), q5 and q6 (all users, 2026-10-14..20). Each run once cold, then 5 times warm |
| Script | [scripts/experiments/storage_layout_metrics.py](../../scripts/experiments/storage_layout_metrics.py): layout from Iceberg's `.files`, `.snapshots`, `.manifests` and `.all_manifests` metadata tables; scan metrics from the Spark plan |

**Terminology.** *Selected files*, *selected bytes* and *selected rows* are scan metrics read from the Spark plan: what
Iceberg planned to read. *Physical storage I/O* is what is actually read from object storage. It is not visible in the
plan and was **not measured**, so selected bytes are a planning-level metric and not an estimate of physical reads.
Latencies are wall-clock on a laptop, single runs per measurement, with a median of 5 warm runs.

## Small-file accumulation (before compaction)

| Table | Data files | Files per partition (avg / max) | Median file | Files under 1 MB | Total data | Snapshots | Manifests (current snapshot) |
|---|---|---|---|---|---|---|---|
| heart_rate | 635 | 19.8 / 25 | 36 KB | 635 (100%) | 20.9 MB | 134 | 35 |
| steps | 267 | 8.3 / 10 | 40 KB | 267 (100%) | 9.3 MB | 55 | 55 |
| sleep_stages | 93 | 46.5 / 83 | 39 KB | 93 (100%) | 3.5 MB | 23 | 23 |
| *Reference: heart_rate, 100k-offset batches* | *64* | *2.0 / 3* | *275 KB* | *64* | *19.0 MB* | *7* | *7* |

- Every commit wrote about 4.7 heart-rate files: each touched day partition receives up to one file per write task
  (4 shuffle partitions), and late events (up to 15 h) touch older days.
- One snapshot per commit, and in the current snapshot one or more manifests per commit (until manifests are rewritten).
- The same data written in larger batches (the reference) has about 10× fewer files. **Batch size was the variable
  isolated here:** the data was identical and only the micro-batch size changed. Data volume was not varied, so this
  experiment does not show how it affects the file count.

## Compaction

![Data files before and after compaction](../images/compaction-files.svg)

| Table | Files rewritten → added | Data rewrite time | Manifests rewritten → added | Manifest rewrite time |
|---|---|---|---|---|
| heart_rate | 634 → 31 | 10.7 s | 36 → 1 | 1.1 s |
| steps | 266 → 31 | 2.6 s | 56 → 1 | 0.4 s |
| sleep_stages | 93 → 2 | 1.0 s | 24 → 1 | 0.3 s |

Three times are reported. **Data rewrite time** is the `rewrite_data_files` procedure alone (14.3 s in total).
**Total procedure time** adds the manifest rewrites (about 16 s). **Wall-clock time** was 19 s, which also includes Spark
start-up. One heart-rate and one steps partition were left as they were (already one file each). 0 failed files.

**Integrity.** Row count, distinct event ids, the fingerprint over every column (payload and ingestion metadata) and the
invalid-row count are **identical** before and after for all three tables (for example heart rate: 664,302 rows,
fingerprint `-8700960176911078158` both times).

**After compaction.**

| Table | Data files | Median file | Total data | Snapshots | Manifests (current) | Manifest files (all snapshots) |
|---|---|---|---|---|---|---|
| heart_rate | 32 (1 per day) | 604 KB | 18.9 MB (−10%) | 136 (+2) | 1 | 171 (+37) |
| steps | 32 | 264 KB | 8.1 MB (−13%) | 57 (+2) | 1 | 112 (+57) |
| sleep_stages | 2 (1 per month) | 346 KB / 2.7 MB | 3.2 MB (−9%) | 25 (+2) | 1 | 48 (+25) |

Compaction adds snapshots and leaves the old data files and manifests referenced by older snapshots. Two separate
maintenance operations reclaim them, and neither was run here. **Snapshot expiration** (`expire_snapshots`) removes old
snapshots and the files referenced only by them, which bounds metadata growth and frees compacted-away data files.
**Orphan-file removal** (`remove_orphan_files`) deletes files in the table location that no snapshot references at all,
for example leftovers of failed writes.

## Query performance before and after

![Query latency and selected rows before and after compaction](../images/compaction-queries.svg)

Same queries, same parameters, same results (row counts and values identical).

| Query | Selected files (before → after) | Selected rows (before → after) | Warm median (before → after) | Cold (before → after) |
|---|---|---|---|---|
| q5, all users, 7 days | 374 → 18 | 377,940 → 386,774 | 1.55 s → **0.59 s** | 2.88 s → 1.04 s |
| q6, all users, 7 days | 528 → 36 | 537,026 → 549,944 | 2.83 s → **1.62 s** | 4.75 s → 2.42 s |
| q1, one user, 7 days | 46 → 9 | **44,856 → 193,387** | 0.54 s → 0.28 s | 1.11 s → 0.74 s |
| q2b, one user, 45 minutes | 2 → 1 | **2,234 → 9,191** | 0.14 s → 0.12 s | 0.28 s → 0.18 s |

Selected rows rise slightly for the all-user queries too (by 2-3%). The likely cause: the widened UTC range only partly
covers its first and last day partitions. Before compaction, some small files on those days fell outside the range and were
skipped by their `event_time` statistics; afterwards each of those days is one file, read whole. The results are identical.

**Interpretation.**

- With hundreds of tiny files, per-file overhead (planning, opening files and reading footers) is a likely explanation for
  the improvement. The experiment shows fewer selected files and faster queries after compaction, but did not measure the
  overhead itself, so the cause is not directly established. The all-user queries became 1.7-2.6× faster.
- Before compaction, each small file held a few users' rows sorted by `user_id`, so Iceberg's per-file `user_id`
  statistics let single-user queries skip most files. After bin-packing, one file per day holds all 50 users, so a
  single-user query selects the whole day. It still became faster here (fewer files to open), but it selected about 4×
  more rows and bytes.
- **Hypotheses, not tested here.** At larger scale the extra selected bytes could matter more, because each single-user
  query would read a larger part of each day file. A `sort` compaction by `(user_id, event_time)` might keep per-user
  pruning within files, through row-group statistics, while still merging them. Neither effect was measured, and neither
  is a verified guarantee.
- The reference written in large batches behaves like the compacted table (q5 0.68 s, q6 2.19 s), which suggests that
  writing fewer, larger files in the first place avoids most of the small-file cost. This is one comparison, not a
  general result.

## Partition pruning, re-validated

![Files selected with and without the raw UTC filter](../images/partition-pruning.svg)

One user, one local day (2026-10-15) on `hr_readings`, with the raw UTC filter
(`event_time >= day − 14 h AND event_time < day + 36 h`) plus `local_date`, versus `local_date` alone. The result is the
same in every case (101.16 bpm).

| Table state | Raw UTC filter + local date | Local date only |
|---|---|---|
| Before compaction (635 files) | 15 files, 0.4 MB, 14,328 rows | 164 files, 5.3 MB, 169,858 rows |
| After compaction (32 files) | 3 files, 2.0 MB, 69,943 rows | 31 files, 18.9 MB, 663,185 rows |
| Large-batch reference (64 files) | 4 files, 1.6 MB, 58,321 rows | 39 files, 14.0 MB, 493,260 rows |

Cells show selected files, selected bytes and selected rows. This confirms the earlier finding (technical reference,
section 6, "Pruning by query"): a filter on the derived `local_date` column does not reach Iceberg's partition pruning;
only the raw timestamp does. In "local date only", the files that are still skipped are skipped by per-file `user_id`
statistics, not by the date. The ±14/36 h widening selects 3 day partitions for one local day, the price of supporting
every UTC offset.

## `MERGE` condition versus scan

How the touched-day predicates in the ingestion `MERGE` affect what Iceberg selects. **This experiment used the original
generator**: a replay of 20,000 existing rows into its 30-day medium table (127 files, 2.22M rows). The number of repeated
runs per configuration was not recorded, so treat the times as indicative; the selected files, bytes and rows are scan
metrics and are exact. No script in the repository reproduces this measurement.
`ingestion/tests/test_ingestion.py::test_merge_conditions_pruning` checks the same effect on a small table, comparing the
three conditions selected through `INGEST_MERGE_CONDITION`.

| Replay batch | Condition | Selected files | Selected MB | Selected rows | Execution time |
|---|---|---|---|---|---|
| 1 day | `event_id` | 127 | 59.6 | 2,221,179 | 3.35 s |
| 1 day | + `start` equality | 127 | 59.6 | 2,221,179 | 2.66 s |
| 1 day | + touched-day literals | 6 | 1.9 | 70,196 | 0.37 s |
| 3 scattered days | `event_id` | 127 | 59.6 | 2,221,179 | 2.58 s |
| 3 scattered days | + `start` equality | 127 | 59.6 | 2,221,179 | 2.57 s |
| 3 scattered days | + touched-day literals | 14 | 5.9 | 218,996 | 0.54 s |

Start-time equality alone selected every file: the insert-only `MERGE` plans an anti-join plus an append with no runtime
filters, so only literal predicates on the target reach Iceberg's planner. Literals reduced the selected files about
10-20× here.

**Live demonstration table** (`lake.health`, updated generator, one local day for `user-0001`, 13 files): the raw UTC
filter plus `local_date` selected 3 files and 14,513 rows; `local_date` alone selected 10 files and 30,242 rows, and the
files it skipped were excluded by `user_id` statistics, not by the date.

## Limitations and future work

**Limitations**

- **Repetitions differ by measurement.** The compaction experiment ran once, on a laptop with the rest of the stack idle.
  Within it, each query had one cold run and five warm runs, summarised by the warm median. The historical `MERGE`
  experiment has an unrecorded number of repetitions. Latencies are indicative; file, byte and row counts are exact scan
  metrics.
- Small dataset (about 30 MB of Parquet). The relative effects are clear, but absolute times do not transfer to production
  scale.
- Physical storage I/O was not measured, and selected bytes are not a bound on it.
- Only the default bin-pack strategy and default options were tested.
- The `MERGE` experiment used the original generator and cannot be reproduced from the repository.

**Future work**

- Compaction concurrently with streaming commits (conflict handling and retries).
- Sort compaction by `(user_id, event_time)` and other layouts such as bucketing on `user_id`, to test whether per-user
  pruning can be kept after compaction.
- Snapshot expiration and orphan-file removal, which reclaim storage and bound metadata growth after compaction.
- A scheduled maintenance policy, for example compacting the previous day's partitions once the late-arrival window has
  passed.
- Measuring physical storage I/O, for example from object-storage request metrics.

## Reproduce

The experiment needs the medium benchmark data (`bench.*` topics) and the large-batch reference (`lake.bench`) first.
These steps follow the pattern of [scripts/load_eval_data.sh](../../scripts/load_eval_data.sh) with the medium profile. They
were reconstructed from that script and the experiment script and were not re-run for this edit.

```bash
docker compose up -d --wait kafka iceberg-rest && docker compose up kafka-init
for metric in heart_rate steps sleep_stages; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "bench.${metric}" --partitions 3 --replication-factor 1
done
# 50 users x 30 days, seed 42 (1,049,835 messages)
docker compose run --rm --no-deps -e GEN_MODE=backfill generator --profile medium --seed 42 \
  --end-date 2026-10-26 --topic-prefix bench.
# Large-batch reference: default 100,000-offset batches into lake.bench
docker compose run --rm -e INGEST_TRIGGER=availableNow -e INGEST_TOPIC_PREFIX=bench. \
  -e INGEST_NAMESPACE=lake.bench -e INGEST_CHECKPOINT_ROOT=/checkpoints/bench ingestion

./scripts/experiments/storage.sh   # about 9 minutes; writes docs/deep-dives/results/storage/
```

**Required initial state.** The script reads and writes these resources, and the results are only comparable if they start
as follows:

| Resource | Required state |
|---|---|
| Stack | `kafka`, `kafka-init` and `iceberg-rest` running (the commands above start them) |
| `bench.*` topics | Loaded with the medium backfill and still inside Kafka's 7-day retention, which counts from publication. If they have expired, reload them; otherwise the experiment reads partial data |
| `lake.bench` | Populated from the same topics with the default 100,000-offset batches, not compacted, with its own checkpoint (`/checkpoints/bench`) |
| `lake.storage` | Empty (it is created by the run); drop it before repeating |
| `/checkpoints/storage` | Fresh. A leftover checkpoint would skip the offsets already processed |
| `docs/deep-dives/results/storage/` | Cleared by the script at start, so earlier results are never read back |

The script reconciles `lake.storage` against `bench.*` after ingestion and reports a mismatch if the starting state was
wrong.
