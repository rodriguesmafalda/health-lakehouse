# Decisions log

Short, append-only. Each entry: decision, why, what was rejected.
AI corrections are logged at the bottom (input for the README "AI usage" section).

## Step 0: stack compatibility (2026-11-30)

### Pinned components

All images publish both `linux/amd64` and `linux/arm64`; no platform-specific config is used.

| Component | Pin |
|---|---|
| Spark | `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu` (local mode, Python 3.13 from the deadsnakes PPA, see D55) |
| Iceberg | `iceberg-spark-runtime-4.0_2.13:1.10.1`, `iceberg-aws-bundle:1.10.1` |
| Kafka connector | `spark-sql-kafka-0-10_2.13:4.0.5`, `spark-token-provider-kafka-0-10_2.13:4.0.5`, `kafka-clients:3.9.1`, `commons-pool2:2.12.0` |
| Kafka | `apache/kafka:4.2.2` (single-node KRaft) |
| Catalog | `apache/iceberg-rest-fixture:1.10.1` |
| Object storage | `chrislusf/seaweedfs:4.53` |

**D1. Spark 4.0.5 + Iceberg 1.10.1, not the newer 4.1.4 + 1.12.0.** The newest pinned
REST-fixture image is 1.10.1 (no 1.11/1.12 tags; `latest` is mutable). A matching Iceberg
client removes the client/server version-skew risk, and the Spark 4.0 line has five patch
releases. Stability over recency.

**D2. SeaweedFS instead of MinIO.** `minio/minio` is no longer pullable from Docker Hub and
`bitnami/minio` has no tags (checked 2026-11-30). SeaweedFS is mature, multi-arch, one
container. Rejected: RustFS (1.0 only since 2026-09), Garage (needs layout/key bootstrap).
The smoke test confirms Iceberg `S3FileIO` reads and writes through it.

**D3. Iceberg REST fixture with SQLite is a local-development choice only.** It is a test
fixture: no auth, no credential vending, single-node SQLite. Production needs a managed
catalog (e.g. Unity Catalog) backed by an HA database.

**D4. Spark in local mode, JARs baked into the image.** No Spark cluster. No dependency
downloads at startup. JARs are pinned by version (checksums deliberately skipped).

**D5. Idempotent ingestion pattern (validated in the smoke test).** Each micro-batch is
deduplicated by `event_id` (keep the first copy by Kafka partition/offset), then written with
an insert-only `MERGE ... WHEN NOT MATCHED THEN INSERT`.

- Why dedupe first: `MERGE` does not dedupe its own source. Two copies of a new id in one
  batch are both inserted (shown by the smoke test).
- Assumptions: `event_id` is deterministic and stable across producer retries; one
  `event_id` means one immutable event. A conflicting payload under the same id is treated as
  a producer bug: first write wins, later copies are ignored (not detected or reported).
- What is guaranteed (given those assumptions): at most one row per `event_id`, including
  after restarting with the same checkpoint and after replaying all offsets with a fresh
  checkpoint. This is not an end-to-end exactly-once claim.
- Not handled yet: concurrent writers to the same table; `MERGE` cost growing with table size.

**D6. Iceberg catalog caching disabled** (`cache-enabled=false`). With caching on, a session
keeps serving a stale snapshot after another session commits. The streaming `foreachBatch`
runs on its own session, so the smoke test read stale counts. Cost: one catalog call per
table load, negligible here.

**D7. Persistent catalog metadata and repeatable initialisation.** Catalog SQLite file and
SeaweedFS data live on named volumes; bucket creation is list-then-create, so `up` can be
run repeatedly. Verified: table and row count survive a catalog restart; a second smoke run on
existing volumes passes. Trade-off: SQLite gives a single writer and no HA (fine for one local
catalog process). Not verified: SeaweedFS restart, or `down`/`up` of the whole stack (the
README will cover `down -v` for a clean reset).

### Compatibility issues found and fixed

| Issue | Fix |
|---|---|
| MinIO image gone | SeaweedFS (D2) |
| SeaweedFS listens only on the container IP, so the localhost healthcheck failed | `-ip=seaweedfs -ip.bind=0.0.0.0`; health via S3 `/healthz` |
| `s3.bucket.create` exits 1 if the bucket exists, so a second `up` failed | List-then-create in `storage-init` |
| REST fixture runs as uid 1000, so a fresh volume is root-owned | Mount the volume on `/home/iceberg` (inherits ownership) |
| Stale reads across Spark sessions | D6 |

### Measured resources (arm64, Docker VM 7.7 GB / 4 CPU)

Peak memory sampled during the smoke test: Spark driver 0.85-1.05 GB, Kafka ~0.39 GB,
REST catalog ~0.19 GB, SeaweedFS ~0.09 GB. Core total ~1.7 GB peak. Images: Spark 1.39 GB
(with JARs), REST 0.51 GB, Kafka 0.44 GB, SeaweedFS 0.76 GB (uncompressed).
Tested with Podman's Docker-compatible CLI; not yet tested with Docker Desktop or on amd64.

## Step 1: data model (2026-11-30)

Full semantics are in docs/technical-reference.md "Data model". DDL is in `sql/schema.sql`.

**D8. Three tables, one per metric, with a minimal schema.** Each field has a named use:
`activity_context` (resting HR, bias analysis), `session_id` (grouping a night, awakenings),
`utc_offset_minutes` (local days), `ingested_at` (late-arrival measurement). Rejected:
Kafka partition/offset columns (ingestion-only), `device_id` (one device per user is
assumed), a users table, stored derived dates.

**D9. UTC timestamps plus a per-event offset; half-open intervals with a max length.**
The per-event offset handles DST and travel without a join, at the cost of a few bytes per row.
Max interval length (10 min steps, 4 h sleep stage) keeps overlap filters prunable on the
start-time partition. Step intervals never cross local midnight (the generator ends them
there, and validation rejects ones that cross), so daily totals are exact and match overlap
queries. Prorating for arbitrary ranges assumes steps are spread uniformly within an
interval. Verified: session and JVM time zone are UTC.

**D10. `night_date` = local date of (session start − 12 h).** Simple and correct for
conventional overnight sleep. Naps and shift-work sleep are explicitly out of scope.

**D11. Missing is not zero, and missing is not inactive.** Explicit zero-step intervals
(simulation assumption, real devices often omit them) make zero unambiguous. Absence of rows
is reported as unobserved coverage (Q6), never as device-off. No gap filling.

**D12. Event identity and conflict policy.** Deterministic uuid5 over
(metric, user, start time). Within a micro-batch, keep the first copy by Kafka
(partition, offset). Keying by `user_id` puts all copies of an id in one partition, so this
is deterministic. That assumes every copy uses the same key and the key-to-partition mapping
stays stable (no partition-count change, same partitioner). Against stored data, first write wins (insert-only `MERGE`, see D5).
Per-batch counters (rejected by reason, in-batch duplicates, in-batch conflicts, ids already
stored) are logged, with no extra table. Limitation: a conflict against already-stored data is
indistinguishable from a duplicate without an extra lookup, so they are counted together.

**D13. Minute-bucketed heart-rate averages, not time-weighted.** This corrects the main
bias (about 12x denser sampling during workouts) with plain SQL. Limitations: minutes are
weighted equally regardless of reading count, and gaps are skipped, not weighted. Q5 compares
it with the naive average as an analytical experiment.

**D14. Partitioning: days for heart rate and steps, months for sleep stages.** Driven by
time-bounded access patterns and per-table volume. The declared sort order
`(user_id, start time)` is a write request only: streaming commits produce small, overlapping
files. Its effect on file skipping is measured in the storage deep dive, not assumed.
Rejected: hourly partitions (small files), bucketing by `user_id` (file multiplication at
this scale), partitioning by local date (needs a stored local-date column).

**D15. Validation is a single contract enforced at ingestion.** Table columns stay
nullable (simpler `MERGE` from parsed JSON). Required fields, ranges and enums are checked
in ingestion. Rejected rows are dropped and counted, not quarantined in a table.

**D16. Lightweight default generation profile; larger volumes by configuration.** Sizes are
set and measured in Step 2.

**D17. `schema.sql` is split on `;` by ingestion**, so comments and strings must not contain
semicolons. A naive split is simpler than a SQL parser dependency. Found when the first DDL
check failed.

## Step 2: synthetic generator (2026-11-30)

Details are in docs/technical-reference.md "Generator".

**D18. Two layers: physiology, then device.** The device samples physiology, skips unworn
time, and delays delivery. It never alters measurements. Separate seeded streams per
(user, date, concern) keep physiology independent of device settings (tested). Kept simple:
no cross-day physiological effects.

**D19. Generation unit = one user from waking on date d to waking on d+1, in UTC instants.**
This resolves DST: minutes are counted between two instants (23/25-hour days), and local
times are converted with `zoneinfo`. Rejected: a fixed 1,440-minute local day, which breaks
on DST days.

**D20. Unit-local schedules for overlap-safe reproducibility.** A unit depends only on its
own streams plus the previous night's wake time (recomputed). Outages are clipped at the unit
end. The upload schedule extends one hour past it, so the night's sleep is delivered after
waking. Trade-off: no outage spans two units, so the maximum delay is under one day.

**D21. Global delivery order via a heap with a safe release bound.** No unit delivers before
its own start, so after each date, events delivered before the earliest next-unit start are
released, and the rest is flushed at the end. Memory is roughly one day of events. Tested:
ordering, delivery after event completion, nothing lost at the end.

**D22. Envelope separates delivery metadata from the immutable event.**
`{delivered_at, metric, event}`. Duplicates repeat the identical event. Three latencies are
defined separately: simulated device delay, historical data age (a backfill artifact), and
pipeline ingestion latency. Open for Step 4: whether to store `delivered_at` as a column.

**D23. Sleep is recorded only for nights worn throughout.** This avoids modelling partial
hypnograms. Unworn nights still happen physiologically, but produce no sleep data.

**D24. Tests split into deterministic invariants and pooled statistical checks.**
14 correctness tests must hold for every event. 6 plausibility tests check population
tendencies with broad bounds. Mutation-checked: removing the midnight split, ignoring
outages, flattening workout sampling, or dropping the final flush each fails a test.

**D25. Run profiles are lightweight by default.** small 10×7 (129k events, 2.4 s),
medium 50×30 (2.6M, 46 s), large 100×60 (about 10.5M, benchmark only). Throughput is about
55k events/s. pytest 9.1.1 is the only dev dependency, and the generator uses no runtime
dependencies. The system tz database in `python:3.13.18-slim` is used, with no `tzdata` package.

## Step 3: Kafka publishing (2026-11-30)

Details are in docs/technical-reference.md "Kafka publishing".

**D26. confluent-kafka 2.16.1, isolated in `publisher.py`.** Real idempotent producer,
bounded buffer with `BufferError`, delivery reports, prebuilt packages for cp313 on arm64 and
amd64 with no system libraries. Rejected: kafka-python (weaker idempotence, slower), aiokafka
(would force asyncio). The generator modules do not import it (their tests run without it).

**D27. Contract: one topic per metric, key `user_id`, value = immutable event JSON, delivery
metadata in headers, record timestamp = `published_at`.** This keeps duplicates byte-identical
and the payload separate from metadata. Terminology is fixed as event timestamps,
`simulated_delivery_at`, `published_at` (producer-side, at `produce()`) and `ingested_at`.
This supersedes the `delivered_at` name in D22. Step 4 stores `simulated_delivery_at` and
`published_at` as columns, keeping the first accepted copy's metadata on dedupe. Ordering is
guaranteed per topic-partition only.

**D28. Explicit topics, auto-create off, persistence and retention.** `kafka-init` is a
one-shot service using the Kafka image, idempotent with `--if-not-exists`. The broker log is
on a volume with a fixed `CLUSTER_ID`. Retention is 7 days by publish time. If ingestion is
down longer than retention, data is lost from Kafka, and Spark's `failOnDataLoss=true` makes
that loud. The smoke test now creates and deletes its own per-run topics.

**D29. Durability limits stated, not hidden.** A single broker with replication factor 1
gives no broker-level fault tolerance, so `acks=all` adds nothing beyond "written by the only
broker". This is local development only.

**D30. Backpressure via a bounded buffer (100k messages and 64 MiB), with interruptible
waits.** Every wait (pacing, backpressure) polls in steps of at most 0.5 s and checks the stop
flag, so SIGTERM stops within about 0.5 s, then a flush of up to 30 s runs. Metrics separate
queued, acked, failed and undelivered. The exit code reflects delivery, not `produce()` success.

**D31. Producer idempotence is not application deduplication.** It only removes duplicates
from the producer's own retries within one session. Re-sent events (duplicate uploads,
restarts) are handled by ingestion. No transactions.

**D32. Live mode = backfill + wall-clock pacing on `simulated_delivery_at`.** One code path.
History catches up, then publishing follows real time, and never before the simulated upload.
A restart re-publishes history: same ids and payloads, new `published_at` (tested).

**D33. Integration tests run in the generator image against the Compose broker.** Each test
uses private, uniquely prefixed topics (deleted afterwards) and bounded timeouts. 8 tests:
topic setup, contract round trip, per-partition ordering, republish identity, backpressure,
broker rejection, unreachable broker, live pacing with SIGTERM. Not tested: broker-side
idempotent dedupe (needs fault injection).

## Step 4: Spark ingestion (2026-12-01)

Details are in docs/technical-reference.md "Ingestion".

**D34. One query per metric, independent checkpoints, native SQL only.** Three queries in one
local-mode session. A failure in any query stops the others and exits 1 (Compose restarts
it). No UDFs, no state store, no watermark: deduplication lives in the table.

**D35. Validation is a single ordered CASE: one reason per row, never a batch failure.**
It covers the Step 1 contract plus: missing key, ambiguous (duplicated) headers, unsupported
schema version, invalid delivery metadata, key/payload mismatch, zone-less or non-ISO
timestamps, and positive interval lengths. Rejections are logged by reason with Kafka
coordinates, with no quarantine table. Trade-off: an unknown `schema_version` is dropped and
logged, not fatal.

**D36. Identity is verified on the normalised instant.** The expected uuid5 is computed over
the parsed timestamp in canonical format, so equivalent representations share one identity
(tested). Validating the raw string would not enforce a canonical format. This identity
check is what makes adding start-time conditions to the MERGE safe.

**D37. Dedupe by first (partition, offset), classify against immutable payload only.**
Metadata is excluded from the comparison, and the first copy's metadata is kept. An extra
pruned lookup join distinguishes stored duplicates from stored conflicts. Measured cost:
about 11% of batch time.

**D38. MERGE with touched-day literal predicates.** Measured: `event_id` alone and
`+ start equality` read the whole table (the insert-only MERGE plans an anti-join plus
append, with no runtime filtering). Day literals read 6 of 127 files (1 day) and were 7–9×
faster. Bounded fallback: more than 31 days becomes one min..max range.

**D39. Guarantee wording.** At most one row per `event_id`, first write wins, single writer
per table. Iceberg's optimistic concurrency does not enforce key uniqueness, and Kafka is
read at least once. Not end-to-end exactly-once.

**D40. Shutdown: parallel `stop()` cancels in-flight batches (replay-safe), bounded by
`stopTimeout` 30 s, within a 75 s grace period.** Python is PID 1 (`python3 ingest.py`), so
SIGTERM reaches the handler. Not relied upon: `isTriggerActive=false` (another trigger can
start right after).

**D41. Infrastructure fixes found by ingestion** (local-development configuration only):
- REST catalog SQLite: with the default pool of 2 JDBC connections, concurrent commits (3
  queries) failed with `SQLITE_BUSY` / `SQLITE_BUSY_SNAPSHOT`, surfacing as HTTP 500 /
  `CommitStateUnknownException`. WAL + `busy_timeout` alone did not help (busy snapshot).
  Fix: `CATALOG_CLIENTS=1` serialises catalog writes. More evidence that the fixture is not a
  production catalog (D3).
- SeaweedFS: `-volume.max=0` derives volume slots from free disk / volume size, so on a 92%
  full VM disk it had 6 slots, ran out, and writes hung (client read timeout). Fix: 64 MB
  volumes and `-volume.max=100`.
- Generator partitioner set to `murmur2_random`: librdkafka's default (`consistent_random`,
  CRC32) maps keys to partitions differently from Java clients (murmur2). The D12 ordering
  assumption requires every producer to use the same mapping.

**D42. Tests: 14 validation (in-memory) + 13 end-to-end** (private topics and namespace,
bounded timeouts). The commit-before-checkpoint test is a controlled simulation: deleting the
last `commits/N` entry makes an already-committed batch look unfinished, and Spark re-executes
batch N from its logged offsets. It does not inject a crash inside `foreachBatch`. That
(failing right after a successful MERGE, before returning) is planned for the reliability
deep dive.

## Step 5: query layer (2026-12-01)

Details are in docs/technical-reference.md "Query layer".

**D43. Row-level views plus aggregating query files.** Measured: only filters on the raw UTC
timestamp reach Iceberg. A derived `local_date` filter selected 10 of 10 files, while the
widened raw filter selected 2 of 10. So the views keep raw timestamps and add semantics
(local date, minute bucket, durations, night assignment), and aggregation happens in Q1–Q6
with partition-aware filters. Exception: `sleep_sessions` aggregates per session (small
table, no pruning, documented). No materialised views or aggregate tables.

**D44. Persistent Iceberg views with column comments**, created with the tables by ingestion
(one DDL path). They are verified to work on the REST fixture. The comments double as
semantic context for the NL layer. Each ingestion start adds a new view version (small
metadata growth).

**D45. Parameterized runner, not SQL substitution.** `spark.sql(text, args)` with validation
of names, types, ranges, and zone-aware timestamps. Rejected: `spark-sql -d` variable
substitution (string pasting). The same files and binding will serve the HTTP API.

**D46. Analytical definitions:**
- Resting HR = minute-bucketed mean of `rest` readings.
- Disruption = awakenings per night, then WASO, with a minimum number of nights.
- Awakenings and WASO exclude the wake period before sleep onset and the final wake segment.
- A wake-only session has a NULL onset and 0 for the rest.
- The Q5 `all` row uses its own minute buckets, so mixed-context minutes count once.
- Q6 counts the union of minute buckets across metrics and overlapping intervals. Its
  population is users observed in the range.
- Coverage % is relative to a nominal 24 h day and can exceed 100 on DST days. Not capped.

**D47. Observed Spark behaviour to keep in mind:** CTEs referenced twice are not
materialised (Q5, Q6 and `sleep_sessions` scan twice). Decimal literals (`1000000.0`) make
DECIMAL results under ANSI, so the views use double literals (`1e6`). `INSERT` in Spark 4
needs all columns (fixtures pad metadata with NULL).

## Step 6: HTTP API (2026-12-01)

Details are in docs/technical-reference.md "HTTP API".

**D48. FastAPI + a persistent Spark Connect server, optional profile.** Spark Connect reuses
the same image, configuration and catalog, with no second engine. Client
`pyspark-client==4.0.5` matches the server's Spark 4.0.5. Conservative client dependencies
(pandas 2.3.3, pyarrow 21, numpy 2.3.5, grpcio 1.74) avoid pandas 3.x, which is newer than
PySpark 4.0's tested range. The `api` profile keeps the core system independent. The host port
binds to 127.0.0.1 and is overridable (`API_HOST_PORT`), and Connect is not published.

**D49. Guard = read-only root + whole-tree statement check + scope-aware relation allowlist
+ function allowlist.** Function names are taken from sqlglot's Spark rendering, not its
internal class names (e.g. `TimestampTrunc` renders as `DATE_TRUNC`). This is a narrowing
filter, not a security boundary (limits documented).

**D50. Bounded execution with per-request operation tags.** The tag is set in the worker
thread (thread-local). On timeout: `interruptTag`, a bounded wait, then 504 with cancellation
facts. The concurrency slot is released only when the worker returns, so a stuck query keeps
its slot rather than being double-counted. Tested: the operation was interrupted, the worker
finished, a second interrupt found nothing, a concurrent request was unaffected, and 429
applies when full.

**D51. Serialization:** exact decimal strings, UTC `Z` timestamps, NaN/Inf as null, and
complex types rejected up front from the schema (before collecting rows).

**D52. One semantic source.** `/schema` serves the existing view and column comments, the
`views.sql` conventions header (extended with sampling, missing vs zero, sleep night and
coverage notes) and each query file's header. No second semantic model.

**D53. Reconnection:** reset the session on connection or session errors (including
`NO_ACTIVE_SESSION`, found when testing a server restart), and retry once if the server is
reachable **and the request deadline has not passed** (unit-tested). The first request after a
restart takes about 22 s. Limitation: a stale gRPC call already in flight cannot be interrupted
(the server no longer knows the operation). It keeps its concurrency slot until it fails.

**D54. OOM observation vs verified completeness.** Ingestion was OOM-killed once (shared VM with
an unrelated stack). Recovery from checkpoints was observed. Completeness was then verified
separately: the distinct valid event_ids in the retained Kafka topics equal the table's ids,
with 0 missing and 0 extra per metric. This is identity only, not payload comparison.

## Step 7: natural-language querying (2026-12-01)

Details are in docs/technical-reference.md "Natural-language questions".

**D55. Python 3.13 everywhere.** The Spark image uses Python 3.13 from the deadsnakes PPA in a
venv (`PYSPARK_PYTHON` / `PYSPARK_DRIVER_PYTHON`), with PySpark taken from `SPARK_HOME` so it
matches the JVM exactly; PySpark 4.0.5 supports Python 3.13. The generator and API images use
`python:3.13.18-slim`. Verified: ingestion and analytical suite (51 tests) on 3.13. Older
compatibility code (`timezone.utc`) was replaced with Python 3.13 idioms (`datetime.UTC`).

**D56. Template-first plans with structured output.** The model returns a JSON plan (explicit
schema, strict-mode compatible): a template with parameters (validated by the CLI's
`parse_params`, then the trusted template SQL runs) or raw SQL (must pass the guard). Rejected:
letting the model write SQL for questions a template answers (templates already encode minute
bucketing, missing vs zero, clipping and night dates), and validating template SQL with sqlglot
(it cannot parse the keyword-named markers, and a workaround would weaken validation).

**D57. Two small clients, no framework.** The official Anthropic SDK for Claude (native
structured outputs, cached system prompt, refusal fallback, SDK retries off), and `httpx` for
OpenAI-compatible endpoints such as Ollama. Rejected: LangChain/LangGraph, embeddings/RAG
(the whole schema fits in one prompt), and an OpenAI-compatible shim for Claude.

**D58. One deadline, bounded repair, separate slots.** A single question deadline covers model
calls (each gets only the remaining time), at most one repair attempt, and the query. LLM calls
have their own concurrency limit, so a slow model never holds a query slot. Slots are released
only when worker threads return.

**D59. No generated conversational answer.** The response is the plan, the assumptions, the
exact SQL and the results. A numbers-appear-in-results check is not grounding (it cannot detect
values attributed to the wrong user or metric), so no answer text is produced or claimed to be
verified.

**D60. Evaluation on an isolated, deterministic dataset with computed references.** `lake.eval`
(seed 42) is loaded through the real pipeline. Expected results are computed by reference
queries at run time, never copied from earlier experiments. Measures are reported separately.
The paid run waits for approval.

**D61. Repository-wide readability review.** Cryptic names were replaced with domain names
across generator, ingestion, scripts, SQL aliases and API (e.g. `p` -> `profile`,
`_sv` -> `_schema_version`, `h` -> `digest`, CTE `r` -> `readings_in_range`). Dense expressions
gained named intermediates (uuid5 parts with an RFC 4122 comment, `ingestion_latency_s` computed
once), lambdas became named functions, and duplicated header-conversion and latency logic was
consolidated. There were no behaviour changes: generator output is byte-identical (md5 before
and after), the public names, contracts, environment variables and SQL output columns are
unchanged, and the full regression suite passes. Kept on purpose: conventional `t`/`s` MERGE
aliases, `df`, `F`/`T`, and SQL test-input strings.

**D62. Empirical grounding was checked after the fact, not used to fit parameters.** The
original generator used only PhysioNet's documented formats, unverified literature and
engineering assumptions: the real data had not been downloaded. An exploratory comparison
(analysis/eda.py, analysis/REPORT.md) then used the actual PhysioNet heart-rate, step and label
files and PAMAP2's protocol recordings, both downloaded to the gitignored `data/`, with licences
checked (ODC-BY 1.0, CC BY 4.0).
- Supported: sleep HR level, onset and REM latency, N3/REM shares, zero-step bins, daily steps,
  exercise sampling density.
- Contradicted: sleep fragmentation, stage HR offsets, fixed 10-minute step bins, ~4-7 min
  background sampling, workout-type intensity, between-person variability.
- Literature references were verified on PubMed (books excepted).
The README wording was corrected.

**D63. Generator updated once from the empirical comparison, aiming at consumer-wearable data.**
Approved targets: fragmented sleep, sparse per-user background HR sampling, a per-device choice
of fixed 10-minute or variable step bins, workout intensity by type with personal effort, a
higher walking offset, wider between-person and slightly wider within-person variation, and
small stage HR offsets. Simple probabilistic rules only, no calibration framework.
- One correction round: the first fragmentation setting gave 19 awakenings per night (above
  polysomnography's 12). It was reduced to 8, below PSG on purpose, on the assumption (not
  verified with these datasets) that consumer staging reports fewer brief arousals. No other value was adjusted towards the samples.
- Event schemas, event identity, delivery behaviour and device wear/outage draws are unchanged
  (the device random stream is untouched, so worn minutes are identical). Volumes fall: small
  profile 129,140 to 55,154 lines: heart rate −65%, steps −30%, sleep segments ×3.5.
- Consequence for analysis: with sparse background sampling most rest and sleep minutes have no
  reading, so the minute-bucketed mean now also over-weights workouts. On the demo sample:
  naive 100.2, minute-bucketed 81.7, simulated true worn-minute mean 77.7 bpm (old generator:
  85.4 / 74.8 / 74.4). Q5's definition is kept (approved). Time-weighted estimation, bounded
  interpolation and missing-data handling are documented as future improvements. View
  comments and the NL rules now state that minute bucketing reduces but does not remove the bias.
- Tests: new correctness test (fixed-bin devices never cross a local 10-minute boundary, both
  behaviours present) and plausibility tests (sparse background, type-ordered workout HR, small
  stage HR differences, fragmentation with backward transitions). The N1 bound changed from
  ≤ 10% to 3-12%. No correctness test was relaxed.

**D64. Reload with the updated generator into fresh volumes, then re-measure.** The four
volumes of the `health-lakehouse` Compose project were removed by name after checking their
project labels and the containers using them (the original `health-lake` volumes were not
touched, no prune). Event ids depend only on (metric, user, start), so reloading into the old
tables would have kept original-generator rows wherever starts coincided (insert-only MERGE).
- Demonstration, evaluation and benchmark datasets reconciled with `scripts/reconcile.py`:
  Kafka distinct valid ids equal table ids, no duplicate ids, and for the two deterministic
  backfills the table ids equal the ids the current generator produces.
- Generator version of all three datasets: commit `f7d2eb5` (source hash `0a2e7709a95a`).
- Git history was later rewritten (with approval) to the author's personal identity, so every
  commit hash changed (the generator commit was `d47c80f` before); file contents are identical.
- Historical measurements are kept and labelled. New ones record workload, configuration and
  method. Throughput is not compared across workloads without explaining the difference.
- Found while measuring: the API container failed to start (`main.py` imported `nl`, which
  imports `query`, before adding `scripts/` to `sys.path`). Tests had passed because pytest's
  `pythonpath` adds `../scripts`. Fixed, with a test that imports `main` the way uvicorn does.
- A generator restart in live mode (caused by `--profile api up` also starting default
  services) re-sent the 7-day history. Ingestion absorbed every copy as a duplicate. Use
  `up --no-deps` for the API profile when the generator should stay stopped.

**D65. Deep dives scoped to what proves the guarantees, timeboxed.** Reliability: one
deterministic crash in the dangerous window (after the Iceberg commit, before the checkpoint
commit) through a test-only, once-only fault hook (`INGEST_FAULT_AFTER_COMMIT`, marker file
under the checkpoint root, so a restart cannot loop); a fresh-checkpoint replay; injected
duplicates, conflicts and seven kinds of invalid message. Storage: small-batch streaming,
default bin-pack compaction, the same queries before and after, pruning re-validated.
Verification by reconciliation and a fingerprint over every column, not by row counts alone.
- Result worth keeping: bin-pack compaction removed per-user file skipping (single-user queries
  selected about 4× more rows) while making the all-user queries 1.7-2.6× faster.
- Left out on purpose (documented as future tests): random kill loop, dependency outages,
  concurrent compaction, sort compaction, bucket layouts, snapshot expiry, orphan removal.
- Details: docs/deep-dives/reliability.md and docs/deep-dives/storage.md.

## Storage deep-dive backlog (observations to preserve)

- Small files: each streaming commit writes about 4 files per touched day partition (writes
  rebalanced over `spark.sql.shuffle.partitions=4`), even for 20 rows. The 30-day medium table
  had 127 files for 2.2M rows (about 60 MB).
- Late events add files to old partitions.
- Declared sort order vs physical layout: measured indirectly in the storage deep dive. Small
  streaming files sorted by user enable per-file skipping; bin-pack compaction loses it (D65).
- Pruning metrics are planning-level (files and bytes selected, rows returned). Actual storage
  I/O is not visible in the Spark plan.

## Pre-submission checklist

- [x] Literature references verified on PubMed (the two books excepted), see analysis/REPORT.md.
- [x] Sampling-bias results kept, for both generator versions, with the simulated true mean.
- [x] Final regression run on 2026-12-01: generator 32, ingestion and analytical 52, API 126,
      smoke 10 checks, all 12 evaluation references; Spark image rebuilt with `--no-cache`
      (docs/deep-dives/results/final-verification.log).
- [x] Documented limitations kept: incomplete sleep sessions while catching up, nominal-24h
      coverage, repeated scans from CTE reuse (D47), Q6 population, minute-bucketing bias.
- [x] Measured numbers re-run with the updated generator; historical figures labelled.
- [x] Docker VM disk: now about 60 GB free; the earlier 92%-full condition no longer applies.
- [x] Clean project-specific deployment: the four `health-lakehouse` volumes were reset with
      approval (D64) and all data reloaded and reconciled. Unrelated resources untouched.
- [ ] Supply chain: the Spark image installs Python 3.13 from the deadsnakes PPA (third party),
      fetching its signing key at build time by fingerprint. Neither is pinned by hash.
      Documented as a known limitation.
- [ ] The Anthropic provider uses a beta refusal-fallback flag; not used by the free evaluation.
- [ ] Real-model NL evaluation on the Gemini free tier: hardening done (per-call rate limits
      including oversized-request handling, quota errors separated, resumable) and smoke test
      passed; the full run waits for the project's quota values, then the README and the
      technical reference get the actual results.
- [x] `LLM_MAX_TOKENS` forwarded through the Compose API environment (default 1024).
- [x] README quick-start examples compute their dates, so they work on any run date.
- [x] `.idea/` fully untracked (local IDE settings kept).
- [ ] GitHub Actions green on the published repository: the first run failed on a stale-results
      bug in the reliability script and a timing assumption in one API test; both fixed, the
      re-run is pending the push.
- [x] Experiment and benchmark data (`bench.*`, `deep.*`, `lake.bench`, `lake.deep`,
      `lake.storage`) are isolated from `lake.health` and `lake.eval`; kept so the deep-dive
      results can be inspected. `docker compose down -v` removes them with everything else.

## AI corrections

| Where | What AI did | Correction |
|---|---|---|
| Ingestion design | Proposed `MERGE` on `event_id` as sufficient for idempotency | Human: `MERGE` does not dedupe within a micro-batch. Added a dedupe step plus a test proving the gap. |
| Schema | Proposed inferring resting HR from missing steps | Human: add `activity_context` to heart-rate events; missing data is not inactivity. |
| Scope | Proposed Spark Connect + API in the early plan | Human: defer all bonus components until the core pipeline works. |
| Versions | Proposed the newest versions (Spark 4.1.4 / Iceberg 1.12.0) | Revised to the version set that matches the catalog image (D1). |
| Storage init | Claimed bucket creation was idempotent based on an exit-code check that measured `tail`, not `weed` | Caught on the second smoke run; fixed with list-then-create. |
| HR aggregation | Called a minute-bucketed average "time-weighted" | Human: terminology was inaccurate. Renamed, and limitations documented (D13). |
| Coverage | Treated HR gaps over 10 min as "device off" | Human: missing data is not proof of inactivity. Renamed Q6 to observed coverage (D11). |
| Conflicts | First-write-wins without specifying in-batch order | Human: in-batch dedupe must be deterministic. Defined offset order plus logged counters (D12). |
| Intervals | Query sketches ignored intervals overlapping the range edges | Human: added overlap and clipping rules plus max interval length for pruning (D9). |
| Sort order | Implied the declared sort order would speed up per-user scans | Human: declared order is not physical layout. To be measured in the deep dive (D14). |
| Night date | Did not state the overnight-sleep assumption | Human: documented, naps and shift work out of scope (D10). |
| Generator model | Proposed a cross-day effect (bad sleep raises the next day's resting HR) | Human: unnecessary complexity. Removed (D18). |
| DST | Proposed a fixed 1,440-minute local day | Human: inconsistent with DST. Switched to wake-to-wake units in UTC instants (D19). |
| Reproducibility | Did not define how outages and pending events cross day boundaries | Human: required overlap-safe semantics. Unit-local schedules plus a heap release bound (D20, D21). |
| Delivery metadata | Mixed delivery time into event handling, and conflated backfill age with latency | Human: separate envelope, and three distinct latencies (D22). |
| Tests | Proposed per-user statistical assertions | Human: split deterministic invariants from pooled plausibility checks (D24). |
| Literature numbers | Attributed ranges to "literature" without references | Human: added references, separated D/L/S sources (README). |
| Kafka persistence | Step 0/1 Kafka had no volume, so data was lost when the container was recreated | Human asked for explicit persistence and retention. Added a volume, fixed `CLUSTER_ID`, and documented retention (D28). |
| Kafka durability | Presented `acks=all` without its RF=1 caveat | Human: documented that there is no broker-level fault tolerance (D29). |
| Buffer bounds | Bounded the buffer by message count only | Human: added a memory bound (`queue.buffering.max.kbytes`) (D30). |
| Ordering | Described per-user ordering without stating its topic-partition scope | Human: documented, and the test asserts nothing across topics (D27). |
| Live logging | Logged progress only after a publish, so live mode was silent between bursty uploads | Self-caught in the end-to-end run. Progress is now logged while waiting. |
| Identity check | Proposed uuid5 over the raw timestamp string as "enforcing canonical format" | Human: it does not. Normalise first, and test equivalent representations (D36). |
| MERGE guarantees | Implied MERGE guards uniqueness under concurrent writers | Human: Iceberg does not enforce key uniqueness. Single-writer assumption made explicit (D39). |
| Pruning | Assumed the most restrictive condition is fastest | Human: measure it. Measured, and also found that start equality alone prunes nothing (D38). |
| Shutdown | Proposed waiting for `isTriggerActive=false` | Human: does not prevent a new batch. Switched to bounded parallel stop, replay-safe (D40). |
| Schema init | Relied on `CREATE TABLE IF NOT EXISTS` | Human: it does not migrate. Added `ALTER TABLE ADD COLUMNS` plus a test. |
| Spark driver | Ran ingestion via `spark-submit` | Self-caught in tests: SIGTERM went to the JVM and the Python handler never ran. Python is now PID 1 (D40). |
| Regex | Used `\d` inside Spark SQL string literals | Self-caught: SQL literals process escapes. Uses character classes. |
| Scan metrics | Plan walker missed AQE `LogicalQueryStage`/`EmptyRelation` and reported zeros | Self-caught in the pruning test. Fixed and verified. |
| Pruning claims | Proposed "aggregated views prevent pruning" as a general rule | Human: describe observed behaviour per view and query. Measured and documented (D43). |
| Q5 overall | Planned the `all` row as an aggregate of per-context buckets | Human: mixed-context minutes must count once. Independent buckets plus a test (D46). |
| Coverage | Planned to sum per-metric minutes | Human: count the union of minute buckets. Done, with overlap and boundary tests. |
| Coverage % | Did not address DST days | Human: label as nominal-24h, allow over 100, do not cap. Tested at 104.2%. |
| Q6 population | Implied unobserved users would show up | Human: without a users table they cannot. Population defined as users observed in the range. |
| Literal types | Used `1000000.0` and got DECIMAL columns | Self-caught by the fixture tests. Switched to double literals. |
| Test producer | The ingestion test helper wrote Kafka messages from a multi-partition DataFrame, so order across concurrent tasks was not guaranteed. The conflict test passed by luck in Step 4. | Self-caught in the Step 5 regression run (stored bpm 99, expected 70). `coalesce(1)` makes produce order deterministic. Ingestion logic unchanged. |
| Function guard | Proposed a denylist of dangerous functions | Human: prefer an allowlist and validate the whole tree with scope-aware CTEs. Done (D49). |
| Cancellation | Planned to release the concurrency slot on timeout | Human: do not release while the operation may still run. Slot released only when the worker returns (D50). |
| Exposure | Planned to publish port 8000 on all interfaces | Human: bind to localhost and do not publish Connect. Port 8000 also turned out to be taken by an unrelated stack, so it is configurable. |
| Reconnection | Assumed connection errors would match "UNAVAILABLE"/session patterns | Self-caught by restarting Spark Connect: the client raised `NO_ACTIVE_SESSION` and the API never recovered. Added pattern, reset on unreachable, and one retry (D53). |
| Measurement script | A shell `wait` also waited on the background memory sampler, hanging the run | Self-caught. Measurements re-run without it. |
| Answer grounding | Proposed a numbers-must-appear-in-results check as "grounding" | Human: it cannot detect wrong associations. Dropped the generated answer entirely (D59). |
| Template validation | Proposed passing template SQL through the guard | Human: preserve the trusted template path, and do not work around sqlglot limits. Templates are trusted, parameters validated (D56). |
| Python runtime | Kept the Spark image on the base image's bundled Python | Human: use Python 3.13 in every component. Moved to 3.13 after verifying PySpark support (D55). |
| Deadline | First version refused to start a query with less than 1 s left | Self-caught by a deadline test. Refuses only when the deadline has passed (the query timeout covers the rest). |
| Empirical grounding | Described the generator as "informed by" PhysioNet without having downloaded or analysed the data | Human questioned it. Real-data comparison done, README corrected, several assumptions shown to be contradicted (D62). |
| Safety wording | Said validation "stops anything harmful from running" | Human: the guard reduces risk but is not a complete boundary. Wording corrected. |
| API start-up | Step 7 rewrite imported `nl` before putting `scripts/` on the path; tests hid it via pytest `pythonpath` | Found by the agent when the API container crashed during re-measurement. Fixed, regression test added (D64). |
| Causal claims | Attributed real-vs-synthetic differences to sensor lag and consumer-wearable smoothing | Human: present these as possible explanations, not facts. Wording corrected. |
