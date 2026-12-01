# Health Lakehouse

An AI-queryable health data system built on synthetic wearable data. A generator publishes heart-rate, step and
sleep events to Kafka. Spark Structured Streaming validates and deduplicates them into Apache Iceberg tables
(Parquet on S3-compatible storage). The data is queried with Spark SQL, an HTTP API and, optionally, natural-language
questions. Everything runs locally with Docker Compose. All data is synthetic and not clinically validated.

**Where I went deeper:** [ingestion reliability](docs/deep-dives/reliability.md) (crashes, replays, duplicates, invalid
input) and [storage layout](docs/deep-dives/storage.md) (small files, compaction, partition pruning).

## Scope and volume

| Profile | Users | History window | Events | Status |
|---|---|---|---|---|
| `small` (default) | 10, across 7 time zones (with and without DST) | 7 days, then live | about 55k | Used by the stack and the tests |
| `medium` | 50 | 30 days | about 1.05M | Generation and ingestion measured |
| `large` | 100 | 60 days | not measured | Defined, not run |

Sampling: heart rate every 3-7 min outside workouts and denser during workouts; steps in 1-10 min intervals; sleep as
stage segments. Events are heart rate, steps and sleep stages.

The volume is small on purpose. The goal is not throughput but the properties that make wearable data hard: irregular
sampling, gaps when the device is off, late and duplicate uploads, and DST days. The `medium` and `large` profiles
exist to check scaling behaviour (see [resource use](docs/technical-reference.md#performance-and-resource-usage)).

## Architecture

```mermaid
flowchart LR
    G["Generator<br/>(Python 3.13)"] -->|"3 topics, keyed by user"| K["Kafka 4.2.2<br/>(KRaft)"]
    K --> I["Spark 4.0.5 Structured Streaming<br/>validate · dedupe · insert-only MERGE"]
    I --> T["Iceberg 1.10.1 tables<br/>(Parquet)"]
    T --- C["Iceberg REST catalog"]
    T --- S["SeaweedFS<br/>(S3 API)"]
    T --> Q["Spark SQL views<br/>and query templates"]
    Q --> A["FastAPI over Spark Connect<br/>/query · /query/template · /ask"]
    A -.->|"optional"| L["LLM: Ollama (local)<br/>or a hosted API"]
```

What happens to each micro-batch of Kafka messages:

```mermaid
flowchart LR
    M["Kafka messages"] --> V{"Valid?"}
    V -->|"no"| R["Counted and logged<br/>(one reason per row)"]
    V -->|"yes"| D["Dedupe in batch<br/>(first partition/offset)"]
    D --> X{"Already stored?"}
    X -->|"same payload"| DU["Counted as duplicate"]
    X -->|"different payload"| CO["Counted as conflict<br/>(first write kept)"]
    X -->|"no"| MG["Insert-only MERGE<br/>(touched days only)"]
```

| Layer | Summary |
|---|---|
| Generator | Per user and day: physiology (sleep, rest, walks, workouts) sampled by a simulated watch with gaps, irregular sampling, delayed and duplicate uploads |
| Kafka | One topic per metric, 3 partitions, keyed by user, 7-day retention |
| Storage | Three Iceberg v2 tables, partitioned by day (sleep by month) on the UTC start time |
| Queries | Four views carry the analytical semantics; seven parameterized templates |
| API | Validated read-only SQL and the same templates over Spark Connect, with timeouts and concurrency limits |
| Natural language | A model returns a plan (a template, or SQL that must pass the guard). The response is the plan, SQL and results; no generated prose |

## Technology choices

| Technology | Rationale | Trade-offs |
|---|---|---|
| Streaming, not batch | Wearables upload continuously and late, so the pipeline must cope with delayed, duplicate and out-of-order events. A checkpointed stream makes crash recovery and replay first-class, which the reliability deep dive tests | At this volume a nightly batch would be simpler and cheaper. Streaming is a deliberate choice to exercise replay and idempotency, not a throughput need |
| Kafka (KRaft) | Durable, replayable stream; keying by user keeps all copies of an event in one partition | Single broker locally, no replication |
| Spark Structured Streaming | One engine and SQL dialect for ingestion, `MERGE` and queries | Heavy for this data size |
| PySpark (Python 3.13), not Scala | One language across generator, ingestion, API and tests; less build tooling for a five-day project. The jobs are Spark SQL executed by the JVM, with no Python UDFs | Adds a Python runtime to the Spark image and some driver overhead |
| Iceberg on Parquet | Open table format with `MERGE`, snapshots and partition pruning | Small files need compaction |
| SeaweedFS and the Iceberg REST fixture | Single-container S3 API and catalog | Not production components (no HA, no auth) |
| FastAPI over Spark Connect | Reuses the same engine and semantics for the API | First request after a restart is slow |
| Template-first NL | Templates already encode the analytical rules; raw SQL goes through a guard | Narrow coverage |

**Why this many components.** A single DuckDB process reading Parquet is a plausible simpler alternative for the queries
at this volume. I did not benchmark it, so I make no claim about which is faster. I chose the heavier stack because the
interesting problems sit in the ingestion and table layer: idempotency under replays, small-file growth and partition
pruning. A reader who only wants queries can ignore everything except `api` and `spark-connect`.

Reasons and alternatives are in [DECISIONS.md](DECISIONS.md). I did not benchmark other query engines.

## Quick start

Requirements: Docker with Compose v2 (amd64 or arm64), a few GB of disk and internet access for the first build.
Memory: 6 GB for Docker is recommended. I measured about 2.6 GiB in steady state for the default stack on a 9 GB
Docker VM, and did not test a 6 GB limit. The optional local model adds a model download and roughly 3 GB of memory
(an estimate). Details: [resource use](docs/technical-reference.md#performance-and-resource-usage).

```bash
git clone https://github.com/rodriguesmafalda/health-lakehouse.git && cd health-lakehouse
docker compose up -d     # Kafka, storage, catalog, generator, ingestion, Spark Connect and the HTTP API
```

The generator publishes 7 days of history and then keeps publishing live. To check that the system is ready:

```bash
docker compose ps                    # api, ingestion, spark-connect, kafka: running (init containers show "exited")
curl -s localhost:8000/health        # {"status":"ok","engine":"spark-connect",...}
curl -s localhost:8000/query -H 'content-type: application/json' \
  -d '{"sql":"SELECT count(*) AS n FROM lake.health.heart_rate"}'
```

The last command returns `{"columns":[{"name":"n","type":"bigint"}],"rows":[[35494]],...}` once the first batch is
committed (the count grows while ingestion catches up). If it returns an error about a missing table, wait about 30
seconds and retry. The API listens on `127.0.0.1:8000` (set `API_HOST_PORT` if the port is taken).

Boot test from an empty state (2026-12-01, arm64 Mac, Docker VM with 9 GB): after `docker compose down -v --rmi local`,
`docker compose up -d` returned in 39 s and the first `/query` succeeded at 55 s (the table existed but held 0 rows;
rows appeared as the first batches committed, 38,281 heart-rate rows a few minutes later). The Docker build cache was
warm, so this does not measure a cold image build, which downloads jars and a Python PPA. Memory in steady state was
about 2.6 GiB in total, of which ingestion used 1.4 GiB. A 6 GB Docker limit was not tested.

**Warning:** `docker compose down -v` deletes this project's containers and all persisted data (Kafka, Iceberg tables,
catalog and checkpoints). Use `docker compose down` to stop without losing data.

## Query examples

The demo data covers the last 7 days, so the dates are computed:

```bash
FROM=$(date -u -d '6 days ago' +%F 2>/dev/null || date -u -v-6d +%F); TO=$(date -u +%F)
docker compose run --rm query --list                                  # CLI, lists the templates
docker compose run --rm query q1 user=user-0001 from=$FROM to=$TO     # resting heart rate per day
curl -s localhost:8000/schema | head -c 600                           # views, columns and templates
curl -s -H 'content-type: application/json' localhost:8000/query/template \
  -d "{\"name\":\"q2\",\"params\":{\"user\":\"user-0001\",\"from\":\"$FROM\",\"to\":\"$TO\"}}"
```

A real response from the running system for the last command (daily steps with coverage; rows abridged):

```json
{"columns":[{"name":"local_date","type":"date"},{"name":"steps","type":"bigint"},{"name":"observed_minutes","type":"double"},
            {"name":"coverage_pct_of_24h","type":"double"},{"name":"intervals","type":"bigint"},{"name":"status","type":"string"}],
 "rows":[["2026-11-25",5961,1043.0,72.4,105,"observed"],["2026-11-26",11755,1407.0,97.7,141,"observed"], "..."],
 "row_count":7,"truncated":false,"max_rows":1000,"duration_ms":1190,"request_id":"api-2339b786...","template":"q2"}
```

Natural-language questions (`POST /ask`) are off by default because they need a model. Without any external account,
use a local model (expected to be slow on CPU; not measured):

```bash
docker compose --profile nl up -d ollama
docker compose --profile nl exec ollama ollama pull qwen2.5-coder:3b
LLM_PROVIDER=openai_compatible LLM_MODEL=qwen2.5-coder:3b LLM_BASE_URL=http://ollama:11434/v1 docker compose up -d --no-deps api
curl -s -H 'content-type: application/json' localhost:8000/ask -d '{"question":"How many steps did user-0001 take yesterday?"}'
```

Fastest path with a free Google AI Studio key (checked on 2026-12-01 with `gemini-3.5-flash-lite`; the key stays in
your shell and is never committed):

```bash
export LLM_API_KEY='<your-free-key>'
LLM_PROVIDER=openai_compatible LLM_MODEL=gemini-3.5-flash-lite \
  LLM_BASE_URL=https://generativelanguage.googleapis.com/v1beta/openai docker compose up -d --no-deps api
curl -s -H 'content-type: application/json' localhost:8000/ask -d '{"question":"How many steps did user-0001 take yesterday?"}'
```

That question returned `status: answered` with template `q2` for the right user and date, plus the SQL and rows.
Anthropic and other OpenAI-compatible APIs are configured the same way; see the
[technical reference](docs/technical-reference.md#8-natural-language-interface).

## Experimental findings

Figures come from an arm64 laptop and are single runs. Each chart names its workload; methods and raw results are in the
[storage deep dive](docs/deep-dives/storage.md), [reliability deep dive](docs/deep-dives/reliability.md) and
[technical reference](docs/technical-reference.md). Charts are generated from the stored results by
[`scripts/make_charts.py`](scripts/make_charts.py).

### 1. Ingestion is idempotent per event, under stated assumptions

| Experiment | Result |
|---|---|
| Crash after the Iceberg commit, before Spark's checkpoint commit (test-only fault injection) | Restart replayed the batch: 9,999 rows re-read, **0 inserted**; recovered in 21 s |
| Replay of all retained Kafka data with a fresh checkpoint into populated tables | **0 inserted**; every column of every row unchanged |
| 100 duplicates, 50 + 10 conflicting payloads, 140 invalid messages of 7 kinds | Counted as injected; first payload kept; **0 invalid rows** stored |

Every case: 0 missing, 0 unexpected, 0 duplicate event ids. This is not end-to-end exactly-once: it assumes a single
writer per table, Kafka retention that covers any replay and a deterministic id.

### 2. Compaction: fewer files, faster all-user queries, less per-user file skipping

![Data files before and after compaction](docs/images/compaction-files.svg)

![Query latency and rows selected before and after compaction](docs/images/compaction-queries.svg)

Small streaming batches left about 20 files of about 36 KB per day partition. Bin-pack compaction made all-user queries
1.7-2.6× faster, but single-user queries selected about 4× more rows at planning: the small files, each sorted by user, had let Iceberg
skip files per user. The same data written in large batches needed no compaction for similar speed. Sort compaction was
not measured.

### 3. Improving partition pruning with UTC timestamp filters

![Files selected with and without the raw UTC filter](docs/images/partition-pruning.svg)

Tables are partitioned on the UTC start time, but users ask about local dates. A filter on the derived local date does not
prune, so every template adds a widened raw-timestamp filter (`day − 14 h` to `day + 36 h`). For the `MERGE`, literal day
predicates selected about 10-20× fewer files (30-day table, original generator).

| Metric | What it is | Measured here |
|---|---|---|
| Files, bytes and rows **selected** | Planned scan: what Iceberg chooses to read, from Spark's query plan | Yes, as a planning-level metric |
| Bytes **actually read** from storage | Physical storage I/O | No (not visible in the plan; not measured) |

### 4. Irregular sampling biases averages

![Heart-rate mean by estimator](docs/images/hr-sampling-bias.svg)

Dense workout sampling inflates the naive mean. Minute bucketing removes most of the bias but not all, because most rest
minutes have no reading. A time-weighted estimator is not implemented.

### 5. The generator was compared with real data, then updated once

![Sleep stages and awakenings, real vs synthetic](docs/images/synthetic-vs-real.svg)

| Supported by real data | Contradicted, then changed |
|---|---|
| Sleep heart-rate level, N3 and REM shares, daily steps, dense exercise sampling | Sleep fragmentation, background sampling interval, step-bin format, one intensity for all workouts, between-person spread |

The update was informed by, not fitted to, PhysioNet sleep-accel and PAMAP2 ([report](analysis/REPORT.md)).

### 6. Performance and natural-language status

| Measurement | Result | Workload |
|---|---|---|
| Generation | about 50k events/s on one core | small: 55,154 events in 1.1 s; medium: 1,049,835 in 22 s |
| Ingestion | about 24k rows/s, ingestion peak 1.8 GiB | medium, 100k-offset batches, 44 s |
| Query templates (CLI) | 4.5-6.4 s each, including planning | 10 users, 7 days |
| API | q1: 3.5 s first request, 0.36-0.62 s warm | same data |

**Natural-language evaluation (one run).** 21 fixed cases (12 answerable, 9 clarify, unsupported, medical or malicious)
on a free tier with `gemini-3.5-flash-lite`, 2026-12-01: structured output valid 21/21, executed 12/12, **analytically
correct 11/12**, expected behaviour (answer, clarify or refuse) 21/21. Median latency 1.6 s per question, no repairs,
no quota errors, no paid calls.
- The one failure: "overall heart rate in the last 7 days" was mapped to the per-user template `q5` and returned 10 rows
  where one value was expected.
- Limits: a single run, a small case set, and all 12 answers used templates, so the raw-SQL path and the SQL guard
  were not exercised by the model. Results are in [api/eval/results](api/eval/results). Reproduce with
  `scripts/load_eval_data.sh`, then `api/eval/run_eval.py` as described in its header.

## Testing and validation

```bash
docker compose --profile test run --rm generator-test   # generator: correctness, plausibility, Kafka
docker compose --profile test run --rm ingestion-test   # validation, ingestion end to end, analytical queries
docker compose --profile test run --rm api-test         # SQL guard, API, NL layer, evaluation runner
./scripts/smoke.sh                                      # stack compatibility smoke test
```

Suites that need services use the real Kafka, catalog and Spark. Generator tests separate deterministic invariants from
statistical plausibility checks. Ingestion and storage results are verified by reconciliation of event ids and, in the
deep dives, a fingerprint over every column. [GitHub Actions](.github/workflows/ci.yml) runs the same suites on each
push to `main`, plus the reliability experiment with its pass criteria. Final verification output:
[final-verification.log](docs/deep-dives/results/final-verification.log).

## Limitations

| Area | Limitation |
|---|---|
| Infrastructure | Single node and single broker, no fault tolerance. Spark on a cluster was not tested and would need changes |
| Ingestion | One writer per table assumed; Iceberg does not enforce key uniqueness |
| Bad messages | Rejected and conflicting messages are logged, not stored. They can be replayed from Kafka within 7 days, without tooling |
| Analytics | Minute-bucketed heart-rate averages still over-weight dense sampling |
| Storage upkeep | Compaction, snapshot expiry and orphan-file removal are not scheduled |
| Security | The SQL guard narrows queries but is not a boundary; no API authentication; localhost only. `sequence` and `explode` are allowlisted (the templates and some questions need them), so a query can generate large row sets, bounded only by the timeout |
| Validation | Ingestion recomputes the generator's uuid5 event id (namespace hardcoded in both places). That ties trust to this producer and is a simulation convenience; real devices would need another identity scheme |
| Build | The Spark image installs Python 3.13 from a third-party PPA |
| Data | Synthetic, plausible but not clinically valid or representative of any population |

## AI usage

I set the scope and quality bar, approved each step and own the final decisions. AI-generated suggestions were treated
as proposals and validated through technical review, automated tests and experiments.

| Tool | Role |
|---|---|
| Claude Code | Implemented the system: code, tests, experiments and documentation, in small steps |
| ChatGPT | Additional technical reviewer: challenged proposals and pointed out gaps |

**Delegated:** I used Claude Code to implement the components, develop automated tests, execute experiments, collect
measurements and prepare initial documentation. I also used ChatGPT as an additional reviewer to challenge technical
decisions and identify potential issues.

**Decisions I owned:** I defined and approved the project scope, architectural direction, technical deep dives and final
trade-offs. I prioritized simplicity, reproducibility, code readability and maintainability, and decided which
improvements were worth implementing within the challenge's time constraints.

**A correction I made:** The initial synthetic data assessment relied primarily on published dataset descriptions and
literature. I challenged this approach because referencing real datasets is not equivalent to validating synthetic data
against actual observations. I requested an empirical comparison using publicly available datasets, reviewed the
discrepancies and approved targeted changes to the generator. The comparison was then repeated to assess the impact of
those changes.

Representative corrections (eight in [DECISIONS.md](DECISIONS.md#ai-usage-and-corrections)):

| What the AI proposed or claimed | Correction |
|---|---|
| `MERGE` on `event_id` is enough for idempotency | It does not deduplicate within a batch; added a dedupe step and a test |
| A minute-bucketed average is "time-weighted" | It is not; renamed and the remaining bias documented |
| The SQL guard stops harmful queries | It narrows queries; it is not a security boundary |
| The generator is "informed by" real data | No data had been analysed yet; compared with PhysioNet and PAMAP2 afterwards |

| What I would not trust AI to do here | Why |
|---|---|
| Declare its own work verified | Several "done" claims failed a measurement or test |
| Define a security boundary | Descriptions of protection were optimistic |
| Choose realistic physiological parameters | Plausible numbers without evidence; real data contradicted several |
| Settle idempotency and failure semantics | Needs adversarial tests, not agreement |

## Further documentation

| Document | Contents |
|---|---|
| [DECISIONS.md](DECISIONS.md) | The 15 architectural decisions and the AI-corrections log |
| [Technical reference](docs/technical-reference.md) | How the system works: data model, generator, Kafka, ingestion, storage, queries, API, NL layer, performance and resource use |
| [Reliability deep dive](docs/deep-dives/reliability.md) | Crash recovery, replay, duplicates and invalid input |
| [Storage deep dive](docs/deep-dives/storage.md) | Small files, compaction, query cost, pruning |
| [Synthetic data evaluation](analysis/REPORT.md) | Supporting analysis of the generator against two public datasets |

## With two more weeks

I would focus on moving the system towards a production-ready data platform, starting from the gaps my own experiments
found:

- **Reliability and data quality:** add a quarantine (dead-letter) topic for rejected and conflicting messages, which are
  only counted and logged today, with a small replay tool. Extend the failure tests from crashes and replays to broker
  and catalog outages and random kill loops.
- **Observability:** metrics, dashboards and alerting for ingestion lag, rejection and conflict rates, data quality and
  storage growth, building on the per-batch metrics the ingestion already records.
- **Scalability and storage:** measure sort-based compaction (bin-pack compaction sped up all-user queries but lost
  per-user file skipping), schedule it with snapshot expiry and orphan-file cleanup, and test larger profiles and
  alternative partitioning.
- **Cloud integration:** evaluate a cloud-native deployment with a managed catalog, object store and replicated Kafka,
  weighing scalability, security, cost and compatibility with this design.
- **Analytics and AI:** implement a time-weighted heart-rate estimator with a cap on gap length, because minute bucketing
  still over-weights dense sampling. Evaluate dbt for model dependencies, tests and lineage. Widen the natural-language
  evaluation: the one 21-case run never reached the raw-SQL path, so I would add raw-SQL cases, compare models and
  repeat runs to see variance.
