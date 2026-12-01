# Deep dive 1: streaming ingestion reliability

**Question.** When the ingestion process crashes at the worst moment, when everything is
replayed from Kafka, and when the input contains duplicates, conflicting payloads and invalid
messages, does every valid event end up in Iceberg exactly once, with its first accepted
payload, and nothing invalid stored?

| Experiment | Result | Workload and caveat |
|---|---|---|
| R1: crash after the Iceberg commit, before the checkpoint commit | The restart replayed the batch: 9,999 rows re-read, **0 inserted**. No missing, unexpected or duplicate event ids | One injected crash (test-only hook), small backfill |
| R3: replay of all retained Kafka data with a fresh checkpoint | **0 inserted**; every column of every row unchanged, including ingestion metadata | 55,154 messages replayed into populated tables |
| R4: duplicates, conflicts and invalid messages | All counted as injected; first payload kept; **0 invalid rows** stored | 310 injected messages of 10 kinds in one batch |

In these experiments every valid event ended up in Iceberg once, with its first accepted payload, and nothing invalid
was stored. This is **idempotent ingestion keyed on a deterministic event id**, under the assumptions listed below. It is
**not** unconditional end-to-end exactly-once processing: work is repeated on replay and the guarantee depends on those
assumptions.

The experiment identifiers follow the script and the result files (`r1_*`, `r3_*`, `r4_*`). There is no R2: no experiment
with that identifier was run, and the existing identifiers were kept so that they match the stored results.

Run: 2026-12-01, `./scripts/experiments/reliability.sh` (about 4 minutes). Raw output:
[results/reliability/](results/reliability/).

## Setup

| Item | Value |
|---|---|
| Data | Deterministic small backfill: 10 users × 7 days, seed 42, end 2026-10-26 (55,154 messages, 55,034 unique events), generator commit `f7d2eb5` |
| Isolation | Topics `deep.*`, namespace `lake.deep`, checkpoints `/checkpoints/deep` and `/checkpoints/deep-replay`. Demo and evaluation data untouched. |
| Ingestion | The existing `ingestion` service, `INGEST_TRIGGER=availableNow`, `INGEST_MAX_OFFSETS=10000` (several micro-batches per topic), 3 metric queries in one process |
| Checks | [scripts/reconcile.py](../../scripts/reconcile.py): Kafka distinct valid ids = table ids, no duplicate ids, and (for the backfill) table ids = the ids the generator produces. [scripts/experiments/table_fingerprint.py](../../scripts/experiments/table_fingerprint.py): row count, distinct ids, an order-independent hash of every column (payload **and** `simulated_delivery_at`, `published_at`, `ingested_at`), and rows failing ingestion's validation rules. |

## R1: crash after the Iceberg commit, before the checkpoint commit

This is the dangerous window: the data is committed to Iceberg, but Spark has not yet
recorded the micro-batch as done, so it will process the same offsets again after a restart.

**Fault injection.** `INGEST_FAULT_AFTER_COMMIT=heart_rate:1` (test-only, empty by default)
makes `process_batch` call `os._exit(1)` right after batch 1's MERGE returns, which is before
Spark writes `commits/1`. A marker file under the checkpoint root is written first, so the
restarted process, started with the **same** setting, skips the fault: one crash, no crash
loop. Unit-tested in `ingestion/tests/test_validation.py`.

| Step | Observed |
|---|---|
| Run with the fault | Exit code 1 after 19 s. The log shows heart_rate batch 1 committed (9,978 rows inserted), then `FAULT INJECTION ... exiting after the Iceberg commit, before the checkpoint commit`. |
| Checkpoint after the crash | `offsets: 0 1`, `commits: 0`: batch 1 planned, not recorded as done |
| Table after the crash | 19,963 heart-rate rows from 2 ingestion batches (batch 1's rows are in Iceberg) |
| Restart, same checkpoint, same fault setting | Exit code 0 after **21 s** (wall clock, including about 10 s of Spark start-up). No second crash. |
| Replayed batch | heart_rate batch 1 again: 9,999 Kafka rows, `already_stored=9978`, **`inserted=0`**, 7.9 s (the first batch of a new Spark session; the same batch took 3.4 s warm) |
| Checkpoint after the restart | `offsets: 0 1 2 3`, `commits: 0 1 2 3` |
| Reconciliation | All 3 tables: 0 missing, 0 unexpected, 0 duplicate ids; ids equal the generator's (heart rate 38,055 / steps 11,822 / sleep 5,157) |
| Invalid rows | 0 |

```mermaid
sequenceDiagram
    participant I as Ingestion (heart_rate, batch 1)
    participant T as Iceberg table
    participant C as Spark checkpoint
    C->>C: offsets/1 written (batch 1 planned)
    I->>T: MERGE and Iceberg commit (9,978 rows inserted)
    Note over I,C: fault hook: process exits here,<br/>before commits/1 is written
    Note over I: restart with the same checkpoint
    C->>I: offsets/1 exists, commits/1 missing: replay batch 1
    I->>T: lookup finds 9,978 ids already stored
    I->>T: MERGE inserts 0 rows
    I->>C: commits/1 written, batches 2 and 3 continue
```

Recovery duration here is the restart's wall time (21 s): Spark start-up, one replayed batch whose rows were all already
stored, then the remaining batches. It was measured once, on a small table. How it scales with the replayed batch size
(bounded by `INGEST_MAX_OFFSETS`), the table size, the file layout, pruning and the stored-id lookup was not tested.

## R3: fresh-checkpoint replay into populated tables

Everything retained in Kafka (55,154 messages) was replayed with a new checkpoint
(`/checkpoints/deep-replay`) into the tables populated by R1.

| Observed | Value |
|---|---|
| Wall time | 23 s, 7 micro-batches |
| Inserted | **0** in every batch (`already_stored` equals the unique events of each batch) |
| Fingerprints vs after R1 | **Unchanged** for all 3 tables: same rows, same payloads, same `ingested_at` / `published_at` / `simulated_delivery_at` (the first accepted copy's metadata is kept) |
| Reconciliation | Clean, ids equal the generator's |

A replay costs a full validation, deduplication and lookup of every replayed message (about
1-9 s per 10,000-message batch here), but it changes nothing.

## R4: duplicates, conflicting payloads and invalid messages

[scripts/experiments/inject_messages.py](../../scripts/experiments/inject_messages.py) published 310 heart-rate
messages derived from already stored events, then ingestion continued from the R1 checkpoint.
They all arrived in one micro-batch.

| Injected | Count | Expected | Observed |
|---|---|---|---|
| Exact duplicates of stored events | 100 | already stored, not inserted | `already_stored` includes them |
| Stored events with a changed `bpm` (conflicting payload) | 50 | first write kept, conflict counted | `stored_conflicts=50`; the stored `bpm` of all 50 is the original value |
| New events sent twice in the same batch with different `bpm` | 10 × 2 | first Kafka copy inserted, conflict counted | `in_batch_conflicts=10`, `inserted=10`; all 10 stored with the first copy's `bpm=111` |
| Malformed JSON | 20 | rejected | `malformed_json: 20` |
| Missing required field | 20 | rejected | `missing_field: 20` |
| Value out of range (`bpm=300`) | 20 | rejected | `invalid_value: 20` |
| Invalid UTC offset (7 minutes) | 20 | rejected | `invalid_offset: 20` |
| Timestamp not matching the event id | 20 | rejected | `identity_mismatch: 20` |
| Unsupported `schema_version` header | 20 | rejected | `unsupported_schema_version: 20` |
| Kafka key not equal to `user_id` | 20 | rejected | `key_mismatch: 20` |

After R4: the rows that existed before are **unchanged** (fingerprint over every column,
excluding only the new day 2026-11-15), the 60 expected rows hold the expected values, 0
invalid rows are stored, and reconciliation is clean (heart rate 38,065 = 38,055 + 10).
Every rejection is logged with its reason and up to three Kafka positions.

## Late and out-of-order events (existing evidence, not re-run)

- The generator delays uploads during connectivity outages and occasionally re-sends a batch. In this experiment's
  ingestion logs, the largest per-batch maximum simulated device delay (`sim_delay_max_s`, `simulated_delivery_at` minus
  the event's start time) was 44,160 s (12.3 h), and a batch touched up to 8 day partitions. All events were inserted once.
- Earlier runs of the live demonstration's generator restart re-sent 7 days of history out of order relative to the live
  tail: 101,403 Kafka rows produced 50,358 inserted rows, the remaining copies were duplicates, with 0 conflicts and a clean
  reconciliation.
- Ordering is only guaranteed within one Kafka partition, and nothing depends on order beyond
  "the first copy by Kafka position wins" inside a batch.

## Reconciliation and recovery evidence from the running stack

| Observation | Result |
|---|---|
| Datasets reconciled with [scripts/reconcile.py](../../scripts/reconcile.py) | Demonstration (`lake.health`, 50,358 unique events), evaluation (`lake.eval`, 55,034) and benchmark (`lake.bench`, 1,045,039): Kafka distinct valid ids equal table ids, with no duplicate ids. For the two deterministic backfills the table ids also equal the ids the current generator produces |
| Generator restart in live mode | The 7-day history was re-sent and every copy absorbed as a duplicate, with 0 conflicts (see above) |
| Kafka broker restart (original generator), observed once outside these experiments | The topics kept all 126,853 messages and their offsets, so the `kafka-data` volume persists across restarts. This was not a controlled outage during ingestion |
| Ingestion killed by the OOM killer (original generator, shared VM) | Compose restarted it and it resumed from its checkpoints. After catching up, every distinct valid id in the retained topics was in the table exactly once (heart_rate 109,096, steps 16,893, sleep_stages 1,367 from 403,223 / 62,304 / 4,972 Kafka rows), with 0 missing and 0 extra. This checks identity, not payload equality |

These observations come from earlier runs and were not repeated for this edit.

## Assumptions under which these results hold

1. **Deterministic identity.** `event_id = uuid5(metric | user_id | start time)`, verified by ingestion
   (`identity_mismatch`). Duplicates are recognised only by this id.
2. **Stable key-to-partition mapping.** Every copy of an event is produced with the same key (`user_id`), with the same
   partitioner and an unchanged partition count, so all copies land in one partition and Kafka offset order decides the
   first copy deterministically.
3. **One writer per table.** Iceberg gives atomic commits and snapshot isolation, but no uniqueness constraint. Two
   concurrent ingestion processes could insert the same new id twice.
4. **The checkpoint and the Kafka data survive.** After a crash, Spark replays the planned offsets (`offsets/N`) from
   Kafka. If those messages expire from the 7-day retention before they are read, the query fails (`failOnDataLoss=true`)
   rather than silently skipping data; resetting the checkpoint recovers only what Kafka still holds.
5. **Atomic Iceberg commit per batch.** A crash during the MERGE leaves either the whole batch or nothing in the table;
   both are safe to replay.
6. **First write wins.** A conflicting payload for a stored id is counted and logged, never applied. Re-sending the same
   event identity cannot correct the stored payload. Correcting an event would need an explicit update or versioning
   mechanism, which is not implemented.

## Limitations and future work

**Limitations**

- **Not end-to-end exactly-once.** The guarantee is "each valid event id stored once", achieved by idempotent writes. Work
  is repeated on replay (a batch is re-read, re-validated and looked up). A non-idempotent side effect outside the table
  could be repeated when a batch is replayed; the ingestion service has none, as it only writes the table and logs.
- **Rejected and conflicting messages are dropped**, counted and logged with Kafka positions. There is no quarantine table
  to inspect or reprocess them.
- **Conflict detection compares payload columns only.** Delivery metadata differences are not conflicts (by design).
- **One fault point, one run each.** R1 tests the most dangerous window deterministically; it does not cover every possible
  crash point or timing.
- **Small dataset.** Recovery and replay times are for 10,000-message batches on a laptop, measured once.

**Future work (not performed)**

- A randomised kill loop (`docker kill` at random moments, repeated) to cover other crash points.
- Controlled dependency-outage experiments during ingestion: Kafka broker, Iceberg REST catalog and SeaweedFS restarts. Only
  the single observed broker restart described above exists.
- Compaction running concurrently with streaming commits (commit conflicts and retries).
- Kafka retention expiring data that a checkpoint still needs.
- A quarantine table and an update or versioning mechanism for corrected events.

## Reproduce

```bash
docker compose up -d --wait kafka iceberg-rest   # the script also needs seaweedfs, which these depend on
./scripts/experiments/reliability.sh             # about 4 minutes; writes docs/deep-dives/results/reliability/
```

**Required initial state.** The script clears its own results directory at the start, creates the `deep.*` topics if they are
missing (`--if-not-exists`) and publishes the small backfill into them. It does not reset anything else:

| Resource | Required state |
|---|---|
| Stack | `kafka`, `iceberg-rest` and `seaweedfs` running |
| `deep.*` topics | Absent or empty. Existing messages would be published again, which ingestion tolerates, but the message counts and the reconciliation against the generator would no longer match this document |
| `lake.deep` | Empty or absent; the script does not drop it |
| `/checkpoints/deep` and `/checkpoints/deep-replay` | Absent. The fault fires once per checkpoint root, and a leftover checkpoint would skip already-processed offsets |
| `docs/deep-dives/results/reliability/` | Cleared by the script |
