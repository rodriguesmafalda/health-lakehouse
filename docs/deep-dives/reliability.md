# Deep dive 1: streaming ingestion reliability

**Question.** When the ingestion process crashes at the worst moment, when everything is
replayed from Kafka, and when the input contains duplicates, conflicting payloads and invalid
messages, does every valid event end up in Iceberg exactly once, with its first accepted
payload, and nothing invalid stored?

**Short answer.** In these experiments, yes: zero missing, zero unexpected and zero duplicate
event ids, unchanged payloads and ingestion metadata, no invalid rows. This is **idempotent
ingestion keyed on a deterministic event id**, under the assumptions listed below. It is not
unconditional exactly-once processing.

Run: 2026-12-01, `./scripts/experiments/reliability.sh` (about 4 minutes). Raw output:
[results/reliability/](results/reliability/).

## Setup

| Item | Value |
|---|---|
| Data | Deterministic small backfill: 10 users × 7 days, seed 42, end 2026-10-26 (55,154 messages, 55,034 unique events), generator commit `f7d2eb5` |
| Isolation | Topics `deep.*`, namespace `lake.deep`, checkpoints `/checkpoints/deep` and `/checkpoints/deep-replay`. Demo and evaluation data untouched. |
| Ingestion | The production `ingestion` service, `INGEST_TRIGGER=availableNow`, `INGEST_MAX_OFFSETS=10000` (several micro-batches per topic), 3 metric queries in one process |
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

Recovery duration here is the restart's wall time (21 s): Spark start-up, one replayed batch
whose rows were all already stored, then the remaining batches. It grows with the size of the
replayed batch (bounded by `INGEST_MAX_OFFSETS`), not with the table.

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

- The generator delays uploads during connectivity outages and occasionally re-sends a batch.
  In the medium benchmark ingestion, batches carried events up to **55,186 s (15.3 h)** after
  their event time and touched up to 13 (steps) and 29 (sleep) day partitions per batch,
  all inserted once ([technical reference, "Ingestion"](../technical-reference.md#ingestion), benchmark reconciliation).
- The live demonstration's generator restart re-sent 7 days of history out of order relative
  to the live tail: 50,676 copies absorbed as duplicates, 0 conflicts, reconciliation clean.
- Ordering is only guaranteed within one Kafka partition, and nothing depends on order beyond
  "the first copy by Kafka position wins" inside a batch.

## Assumptions under which these results hold

1. **Deterministic identity.** `event_id = uuid5(metric | user_id | start time)`, verified by
   ingestion (`identity_mismatch`). Duplicates are recognised only by this id.
2. **One writer per table.** Iceberg gives atomic commits and snapshot isolation, but no
   uniqueness constraint. Two concurrent ingestion processes could insert the same new id twice.
3. **The checkpoint and the Kafka data survive.** After a crash, Spark replays the planned
   offsets (`offsets/N`) from Kafka. If retention (7 days) deletes them first, the query fails
   (`failOnDataLoss=true`) rather than silently skipping data; resetting the checkpoint
   recovers only what Kafka still holds.
4. **Atomic Iceberg commit per batch.** A crash during the MERGE leaves either the whole
   batch or nothing in the table; both are safe to replay.
5. **First write wins.** A conflicting payload for a stored id is counted and logged, never
   applied. A correction therefore needs a new event, not a re-send.

## Limitations

- **Not end-to-end exactly-once.** The guarantee is "each valid event id stored once", achieved
  by idempotent writes. Work is repeated (a replayed batch is re-read, re-validated and
  looked up), and any side effect outside the table would happen twice.
- **Rejected and conflicting messages are dropped**, counted and logged with Kafka positions.
  There is no quarantine table to inspect or reprocess them.
- **Conflict detection compares payload columns only.** Delivery metadata differences are not
  conflicts (by design).
- **One fault point, one run each.** R1 tests the most dangerous window deterministically; it
  does not cover every possible crash point or timing.
- **Small dataset.** Recovery and replay times are for 10,000-message batches on a laptop.

## Not tested (possible future reliability tests)

- A randomised kill loop (`docker kill` at random moments, repeated) to cover other crash points.
- Dependency outages during ingestion: Kafka broker, Iceberg REST catalog and SeaweedFS restarts.
- Compaction running concurrently with streaming commits (commit conflicts and retries).
- Kafka retention deleting data a checkpoint still needs.

## Reproduce

```bash
docker compose up -d --wait kafka iceberg-rest
./scripts/experiments/reliability.sh   # about 4 minutes; writes docs/deep-dives/results/reliability/
```

Re-running needs fresh `deep.*` topics, `lake.deep` tables and `/checkpoints/deep*` (the
fault fires only once per checkpoint root).
