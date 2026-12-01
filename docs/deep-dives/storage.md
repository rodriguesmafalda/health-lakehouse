# Deep dive 2: Iceberg storage optimization

**Question.** How quickly does streaming ingestion accumulate small files and metadata, what
does that cost queries, and what does Iceberg's built-in compaction change, at what price?

**Short answer.** Small micro-batches produced about 20 files per day partition, almost all
under 50 KB. Bin-pack compaction (14 s of rewrite work) reduced the heart-rate table from 635
files to 32 without changing a single row, and made the all-user queries 1.7-2.6× faster. It
also had a cost that the file count hides: single-user queries selected about 4× more rows and
bytes afterwards, because the small sorted files had allowed Iceberg to skip files per user.
Filtering on the raw UTC timestamp still pruned about 10× more files than the derived local
date, before and after compaction.

Run: 2026-12-01, `./scripts/experiments/storage.sh` (about 9 minutes). Raw output:
[results/storage/](results/storage/).

## Setup

| Item | Value |
|---|---|
| Data | The medium benchmark topics `bench.*`: 50 users × 30 days, seed 42, end 2026-10-26, 1,049,835 messages, 1,045,039 unique events (generator commit `f7d2eb5`) |
| Streaming workload | The production `ingestion` service into an isolated namespace `lake.storage` with `INGEST_MAX_OFFSETS=5000`: **212 micro-batches** (134 heart rate, 55 steps, 23 sleep) in 210 s. Small batches imitate a long-running stream that commits every few seconds. Reconciliation afterwards: clean, ids equal the generator's. |
| Large-batch reference | `lake.bench`: the same data ingested earlier with 100,000-offset batches (12 micro-batches). Measured, not compacted. |
| Layout | Unchanged from production: `days(event_time)` / `days(interval_start)` / `months(stage_start)` partitions, `WRITE ORDERED BY user_id, <start>`, `spark.sql.shuffle.partitions=4` |
| Compaction | `CALL lake.system.rewrite_data_files(table => ...)` (default bin-pack strategy and options), then `rewrite_manifests`, per table |
| Queries | The same templates and parameters before and after: q1 (user-0001, 2026-10-14..20), q2b (user-0001, 45 minutes on 2026-10-15), q5 and q6 (all users, 2026-10-14..20). Each run once cold, then 5 times warm. |
| Script | [scripts/experiments/storage.py](../../scripts/experiments/storage.py): layout from Iceberg's `.files`, `.snapshots`, `.manifests`, `.all_manifests` metadata tables; scan metrics from the Spark plan |

**Files and bytes selected are not storage I/O.** They are what Iceberg's planning selected.
Parquet then reads only the needed columns and row groups, so actual bytes read are lower;
they are not visible in the Spark plan. Latencies are wall-clock on a laptop, single runs per
measurement, with a medians-of-5 summary.

## Small-file accumulation (before compaction)

| Table | Data files | Files per partition (avg / max) | Median file | Files under 1 MB | Total data | Snapshots | Manifests (current snapshot) |
|---|---|---|---|---|---|---|---|
| heart_rate | 635 | 19.8 / 25 | 36 KB | 635 (100%) | 20.9 MB | 134 | 35 |
| steps | 267 | 8.3 / 10 | 40 KB | 267 (100%) | 9.3 MB | 55 | 55 |
| sleep_stages | 93 | 46.5 / 83 | 39 KB | 93 (100%) | 3.5 MB | 23 | 23 |
| *Reference: heart_rate, 100k-offset batches* | *64* | *2.0 / 3* | *275 KB* | *64* | *19.0 MB* | *7* | *7* |

- Every commit wrote about 4.7 heart-rate files: each touched day partition receives up to one
  file per write task (4 shuffle partitions), and late events (up to 15 h) touch older days.
- One snapshot per commit, and in the current snapshot one or more manifests per commit
  (until manifests are rewritten).
- The same data written in larger batches (the reference) has 10× fewer files. Batch size, not
  data volume, drives the file count.

## Compaction

| Table | Files rewritten → added | Data rewrite | Manifests rewritten → added | Manifest rewrite |
|---|---|---|---|---|
| heart_rate | 634 → 31 | 10.7 s | 36 → 1 | 1.1 s |
| steps | 266 → 31 | 2.6 s | 56 → 1 | 0.4 s |
| sleep_stages | 93 → 2 | 1.0 s | 24 → 1 | 0.3 s |

Total about 16 s of procedure time, 19 s wall clock including Spark start-up. One heart-rate
and one steps partition were left as they were (already one file each). 0 failed files.

**Integrity.** Row count, distinct event ids, the fingerprint over every column (payload and
ingestion metadata) and the invalid-row count are **identical** before and after for all three
tables (for example heart rate: 664,302 rows, fingerprint `-8700960176911078158` both times).

**After compaction.**

| Table | Data files | Median file | Total data | Snapshots | Manifests (current) | Manifest files (all snapshots) |
|---|---|---|---|---|---|---|
| heart_rate | 32 (1 per day) | 604 KB | 18.9 MB (−10%) | 136 (+2) | 1 | 171 (+37) |
| steps | 32 | 264 KB | 8.1 MB (−13%) | 57 (+2) | 1 | 112 (+57) |
| sleep_stages | 2 (1 per month) | 346 KB / 2.7 MB | 3.2 MB (−9%) | 25 (+2) | 1 | 48 (+25) |

Compaction adds snapshots and leaves the old files and manifests referenced by older snapshots.
Nothing is reclaimed until snapshots are expired and orphan files removed (not done here).

## Query performance before and after

Same queries, same parameters, same results (row counts and values identical).

| Query | Files selected (before → after) | Rows scanned (before → after) | Warm median (before → after) | Cold (before → after) |
|---|---|---|---|---|
| q5, all users, 7 days | 374 → 18 | 377,940 → 386,774 | 1.55 s → **0.59 s** | 2.88 s → 1.04 s |
| q6, all users, 7 days | 528 → 36 | 537,026 → 549,944 | 2.83 s → **1.62 s** | 4.75 s → 2.42 s |
| q1, one user, 7 days | 46 → 9 | **44,856 → 193,387** | 0.54 s → 0.28 s | 1.11 s → 0.74 s |
| q2b, one user, 45 minutes | 2 → 1 | **2,234 → 9,191** | 0.14 s → 0.12 s | 0.28 s → 0.18 s |

Rows scanned rise slightly for the all-user queries too (by 2-3%). The likely cause: the
widened UTC range only partly covers its first and last day partitions. Before compaction,
some small files on those days fell outside the range and were skipped by their `event_time`
statistics; afterwards each of those days is one file, read whole. The results are identical.

**Interpretation.**

- With hundreds of tiny files, per-file overhead dominates: planning, opening and reading
  footers. Compaction removed most of it, and the all-user queries became 1.7-2.6× faster.
- Before compaction, each small file held a few users' rows sorted by `user_id`, so Iceberg's
  per-file `user_id` statistics let single-user queries skip most files. After bin-packing,
  one file per day holds all 50 users, so a single-user query selects the whole day. It still
  became faster here (fewer files to open), but it selected about 4× more rows and bytes.
  At larger scale the extra bytes would matter more. A `sort` compaction by
  `(user_id, event_time)` keeps per-user skipping inside files (row groups) while merging them;
  it was not measured here.
- The reference written in large batches behaves like the compacted table (q5 0.68 s, q6
  2.19 s): writing fewer, larger files in the first place avoids most of the problem.

## Partition pruning, re-validated

One user, one local day (2026-10-15) on `hr_readings`, with the raw UTC filter
(`event_time >= day − 14 h AND event_time < day + 36 h`) plus `local_date`, versus
`local_date` alone. The result is the same in every case (101.16 bpm).

| Table state | Raw UTC filter + local date | Local date only |
|---|---|---|
| Before compaction (635 files) | 15 files, 0.4 MB, 14,328 rows | 164 files, 5.3 MB, 169,858 rows |
| After compaction (32 files) | 3 files, 2.0 MB, 69,943 rows | 31 files, 18.9 MB, 663,185 rows |
| Large-batch reference (64 files) | 4 files, 1.6 MB, 58,321 rows | 39 files, 14.0 MB, 493,260 rows |

This confirms the earlier finding (technical reference, "Pruning, measured"): a filter on the
derived `local_date` column does not reach Iceberg's partition pruning; only the raw timestamp
does. In "local date only", the files that are still skipped are skipped by per-file
`user_id` statistics, not by the date. The ±14/36 h widening reads 3 day partitions for one
local day, the price of supporting every UTC offset.

## Limitations

- One run of each measurement on a laptop, with the rest of the stack idle; latencies are
  indicative, file and row counts are exact.
- Small dataset (about 30 MB of Parquet). The relative effects are clear; absolute times do
  not transfer to production scale.
- Selected bytes are a planning-level upper bound, not storage I/O.
- Only the default bin-pack strategy and default options were tested.

## Not tested (future production improvements)

- Compaction concurrently with streaming commits (conflict handling and retries).
- `sort` compaction by `(user_id, event_time)`, and other layouts such as a bucket partition on
  `user_id`.
- Snapshot expiry (`expire_snapshots`) and orphan-file removal, which is what actually
  reclaims storage and bounds metadata growth after compaction.
- A scheduled maintenance policy, for example compacting the previous day's partitions once
  the late-arrival window has passed.

## Reproduce

```bash
docker compose up -d --wait kafka iceberg-rest
# bench.* must be loaded (medium backfill); see the technical reference, "Ingestion", measured.
./scripts/experiments/storage.sh   # about 9 minutes; writes docs/deep-dives/results/storage/
```

Re-running needs an empty `lake.storage` namespace and a fresh `/checkpoints/storage`.
