# Architectural decisions

A quick reference to the 15 decisions that shape this system: what was decided, why, and what it costs. Detail lives in
the [technical reference](docs/technical-reference.md), the deep dives
([reliability](docs/deep-dives/reliability.md), [storage](docs/deep-dives/storage.md)) and the
[synthetic data evaluation](analysis/REPORT.md).

## Platform

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D1 | Kafka for transport, Spark Structured Streaming for ingestion, Iceberg tables on Parquet, Spark SQL for queries. PySpark (Python 3.13) rather than Scala | One engine and SQL dialect cover streaming, `MERGE` and queries, and Iceberg has first-class Spark support. Python keeps one language across generator, ingestion, API and tests, with less build tooling for a five-day project. The jobs are Spark SQL run by the JVM, with no Python UDFs | Spark is heavy for this data size, and no other engine was benchmarked. A lighter engine such as DuckDB may suit a small deployment, but would not cover Kafka ingestion into Iceberg on its own. PySpark adds a Python runtime to the Spark image and some driver overhead |
| D2 | A local stack: one Kafka broker, Spark in local mode, the Iceberg REST fixture (SQLite) and SeaweedFS as S3-compatible storage, all in Compose | One command on a clean machine, using production-relevant interfaces (Kafka, Iceberg REST catalog, S3), so the pipeline logic carries over | No fault tolerance, catalog HA or authentication. A real deployment needs configuration, credentials, endpoints, a managed catalog and object store, replicated Kafka and cluster sizing. Not tested beyond local mode. See [resource use](docs/technical-reference.md#performance-and-resource-usage) |

## Data model and generation

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D3 | Two-layer generator: physiology per user and day, then a simulated device that samples it, skips unworn time and delays or repeats uploads. Generation units run waking to waking in UTC instants | Seeded streams keep physiology independent of device settings and runs reproducible. UTC instants make DST days work. Duplicates and late delivery exercise the pipeline | No cross-day physiological effects. Sleep is recorded only for nights worn throughout. See [Generator](docs/technical-reference.md#2-synthetic-data-generation) |
| D4 | Compare the generator with real data (PhysioNet sleep-accel, PAMAP2), then update it once towards consumer-wearable behaviour, by simple rules rather than fitting | The comparison supported some parameters (sleep heart rate, stage shares, daily steps) and contradicted others (sleep fragmentation, background sampling, step bins, workout intensity). The earlier "informed by real data" claim had been made before any analysis | The data is plausible, not clinically valid. Fewer background readings widened the minute-bucketing bias (D6). Fragmentation is set below polysomnography on an untested assumption. See [REPORT](analysis/REPORT.md) |
| D5 | Three tables (heart rate, steps, sleep stages). UTC timestamps plus a per-event offset, half-open intervals with a maximum length, step intervals never crossing local midnight, deterministic event ids (uuid5 of metric, user, start) | The offset handles DST and travel without a join. The maximum length keeps overlap queries prunable on the start-time partition. Midnight bounding attributes recorded steps to the right local day | Daily totals are not complete when time is unworn or missing. Naps and shift-work sleep are out of scope. Prorating across range edges assumes uniform steps. See [Data model](docs/technical-reference.md#1-data-model-and-temporal-semantics) |
| D6 | Missing is not zero and not inactive: no gap filling, explicit zero-step intervals, coverage reported as observed. Heart-rate averages use minute buckets | Dense workout sampling biases naive averages. Minute buckets remove most of that bias with plain SQL | Not time-weighted: most rest minutes have no reading, so a bias remains (see the README chart). Coverage is relative to a nominal 24 h day. Interpolation is future work |

## Ingestion

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D7 | One Kafka topic per metric, keyed by user, with the immutable event as the value and delivery metadata in headers. Auto-create off, 7-day retention. Idempotent producer with a bounded buffer | Keying by user keeps copies of an event in one partition, so first-copy selection is deterministic (while partition count and partitioner stay fixed). Bounded buffering gives backpressure and clean shutdown | Ordering is per partition only. No Kafka transactions. Data is lost if ingestion is down longer than retention, which is made loud rather than silent |
| D8 | Validate every message in one ordered Spark SQL expression, giving each at most one rejection reason, never a batch failure. Verify identity on the parsed timestamp | Bad input must not stop the stream. Verifying the id on the normalised instant makes equivalent timestamps share one identity | Rejected and conflicting messages are counted and logged, not stored. While they are within Kafka retention they could be replayed after a fix, but no tooling exists |
| D9 | Idempotent, not exactly-once: dedupe within the micro-batch, compare with stored rows to separate duplicates from conflicts, then an insert-only `MERGE` limited to the touched days. First write wins | `MERGE` does not deduplicate its own source. Day predicates keep the `MERGE` from reading the whole table. Tested: crash after commit, replay with a fresh checkpoint, injected invalid input (see [reliability](docs/deep-dives/reliability.md)) | Assumes one writer per table, retention covering any replay and a deterministic id. Iceberg does not enforce key uniqueness |

## Storage and queries

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D10 | Partition by day on the UTC start time (sleep by month). No hourly partitions, user buckets or stored local date. Compaction is an experiment, not a scheduled job | Day partitions match time-bounded queries without creating many tiny files at this volume. A filter on the derived local date did not prune, so templates add a widened raw-timestamp filter | Streaming commits create small files. Compaction speeds all-user queries but removes per-user file skipping. Sort compaction, scheduling, snapshot expiry and orphan cleanup are untested. See [storage](docs/deep-dives/storage.md) |
| D11 | Persistent views with column comments carry the analytical semantics. Parameterized query templates carry the queries | One semantic source for the CLI, API and natural-language layer. Bound parameters avoid string substitution | Some queries scan twice because Spark does not materialise reused CTEs. No materialised views or aggregates. Spark SQL views keep the current implementation simple. As the number of analytical models grows, dbt could be evaluated for model dependencies, incremental transformations, data quality tests, lineage and documentation. See [Query layer](docs/technical-reference.md#6-analytical-query-layer) |

## Interfaces

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D12 | FastAPI over a persistent Spark Connect server, both in the default Compose stack. Localhost only | Reuses the same engine, configuration and semantics, with no second query path | The first request after a restart is slow. No authentication. See [HTTP API](docs/technical-reference.md#7-http-api) |
| D13 | Validate SQL with an allowlist guard (read-only statements, known relations and functions). Each request has a timeout, cancellation and a concurrency limit, and a timed-out query keeps its slot until it stops | Allowlists fail closed where denylists miss cases. Releasing a slot early would let real load exceed the limit | The guard narrows what runs; it is not a security boundary. Isolation would need a read-only catalog role and resource controls. Trusted templates bypass the guard on purpose |
| D14 | Natural language is template first: the model returns a plan (a trusted template with parameters, or SQL that must pass the guard). No generated prose answer. Two small provider clients, no framework | Templates already encode minute bucketing, missing data and night dates. A check that numbers appear in the results does not prove an answer is grounded | Off unless a provider is configured, and a local model is expected to be slow on CPU (not measured). The full 21-case evaluation is not completed, so accuracy is not measured |

## Scope

| ID | Decision | Rationale | Trade-offs |
|---|---|---|---|
| D15 | Build the core pipeline first, then the bonus layers. Spend depth on two deep dives, reliability and storage, verified by reconciliation and full-row fingerprints | The central claims are correct ingestion under duplicates, replays and crashes, and cost driven by storage layout. Each deep dive tests one | Not done: random kill loops, dependency outages, quarantine, scheduled maintenance, authentication. See the README's "With two more weeks" |

## AI usage and corrections

Claude Code implemented the system in small steps, and ChatGPT acted as an additional technical reviewer. I set the
scope, approved each step and own the final decisions. AI-generated suggestions were treated as proposals and validated
through technical review, automated tests and experiments. Representative corrections:

| Area | What the AI did | Correction |
|---|---|---|
| Idempotency | Proposed `MERGE` on `event_id` as sufficient | `MERGE` does not dedupe within a batch. Added a dedupe step and a test proving the gap (D9) |
| Missing data | Treated heart-rate gaps as "device off" | Missing is not inactivity. Coverage is reported as observed (D6) |
| Terminology | Called a minute-bucketed average "time-weighted" | Renamed, with the remaining bias documented (D6) |
| Pruning | Assumed the most restrictive condition was fastest | Measured: start-time equality alone prunes nothing; day literals select far fewer files (D9) |
| Safety wording | Said validation "stops anything harmful" | The guard narrows queries; it is not a boundary (D13) |
| Answer grounding | Proposed a numbers-appear-in-results check as grounding | It cannot detect wrong attributions. Generated answers were dropped (D14) |
| Empirical claim | Described the generator as "informed by" PhysioNet before analysing it | Compared with real data, corrected the wording, found several assumptions wrong (D4) |
| Test coverage | An API start-up bug hid behind the test configuration's import path | Found when the container crashed during measurement; fixed with a test that imports the app as the server does |
