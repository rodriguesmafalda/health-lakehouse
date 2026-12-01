# Health Lakehouse

An AI-queryable health data system built from synthetic wearable data: a generator publishes
heart-rate, step and sleep events to Kafka, Spark Structured Streaming validates and
deduplicates them into Apache Iceberg tables (Parquet on S3-compatible storage), and the data
is queried with Spark SQL, an HTTP API and, optionally, natural-language questions.

Everything runs locally with Docker Compose. All runtime data is synthetic; nothing here is
clinically validated.

| Document | Contents |
|---|---|
| This README | What the system is, how to run it, and the main findings |
| [docs/technical-reference.md](docs/technical-reference.md) | Every component in detail: data model, generator, Kafka, ingestion, queries, API, NL layer, all measurements |
| [docs/deep-dives/reliability.md](docs/deep-dives/reliability.md) | Deep dive 1: crash recovery, replay idempotency, duplicates and invalid input |
| [docs/deep-dives/storage.md](docs/deep-dives/storage.md) | Deep dive 2: small files, compaction, query cost, partition pruning |
| [analysis/REPORT.md](analysis/REPORT.md) | Synthetic data compared with two public datasets, before and after the generator update |
| [DECISIONS.md](DECISIONS.md) | Decisions D1-D65 with their reasons, the pre-submission checklist, and the AI-corrections log |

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
    A -.->|"optional"| L["LLM: Ollama (local)<br/>or an OpenAI-compatible / Anthropic API"]
```

| Layer | What it does | Details |
|---|---|---|
| Generator | Per user and day, a physiology timeline (sleep, rest, walks, workouts) sampled by a simulated watch with non-wear, irregular sampling, delayed uploads and duplicate uploads | [Generator](docs/technical-reference.md#generator) |
| Kafka | One topic per metric, 3 partitions, keyed by user, persisted, 7-day retention | [Kafka publishing](docs/technical-reference.md#kafka-publishing) |
| Ingestion | Validates every message in Spark SQL (one rejection reason per row), dedupes within the micro-batch, separates stored duplicates from conflicting payloads, inserts new events with an insert-only MERGE | [Ingestion](docs/technical-reference.md#ingestion) |
| Storage | Three Iceberg v2 tables partitioned by day (sleep by month) on the event's UTC start time | [Data model](docs/technical-reference.md#data-model) |
| Query layer | Four views carrying the analytical semantics, seven parameterized query templates | [Query layer](docs/technical-reference.md#query-layer) |
| HTTP API | Validated read-only SQL and the same templates over Spark Connect, with timeouts, cancellation and concurrency limits | [HTTP API](docs/technical-reference.md#http-api-bonus-1) |
| Natural language | Turns a question into a structured plan (template preferred), validates it and runs it; no generated prose answer | [Natural-language questions](docs/technical-reference.md#natural-language-questions-bonus-2) |

## Quick start

Requirements: Docker with Compose v2 (amd64 or arm64), at least 6 GB of memory for Docker, a
few GB of disk, and internet access for the first build.

```bash
docker compose up -d                      # Kafka, storage, catalog, live generator (7 days of history), ingestion
docker compose logs -f ingestion          # wait for the first batches
```

The demo data always covers the last 7 days, so these examples compute their dates (the
`date` fallback covers both GNU/Linux and macOS):

```bash
FROM=$(date -u -d '6 days ago' +%F 2>/dev/null || date -u -v-6d +%F); TO=$(date -u +%F)
docker compose run --rm query --list
docker compose run --rm query q1 user=user-0001 from=$FROM to=$TO
```

```bash
docker compose --profile api up -d --no-deps spark-connect api   # HTTP API on 127.0.0.1:8000
curl -s localhost:8000/schema | head -c 600
curl -s -H 'content-type: application/json' localhost:8000/query/template \
  -d "{\"name\":\"q2\",\"params\":{\"user\":\"user-0001\",\"from\":\"$FROM\",\"to\":\"$TO\"}}"
```

Natural-language questions are off by default. To use them without any external account, run a
local model with Ollama (slow on CPU):

```bash
docker compose --profile nl up -d ollama
docker compose --profile nl exec ollama ollama pull qwen2.5-coder:3b
LLM_PROVIDER=openai_compatible LLM_MODEL=qwen2.5-coder:3b LLM_BASE_URL=http://ollama:11434/v1 \
  docker compose --profile api up -d --no-deps api
curl -s -H 'content-type: application/json' localhost:8000/ask -d '{"question":"How many steps did user-0001 take yesterday?"}'
```

Tests (each suite uses the real services where it needs them):

```bash
docker compose --profile test run --rm generator-test   # generator: correctness, plausibility, Kafka
docker compose --profile test run --rm ingestion-test   # validation, ingestion end to end, analytical queries
docker compose --profile test run --rm api-test         # guard, API, NL layer, evaluation runner
./scripts/smoke.sh                                      # stack compatibility smoke test
```

GitHub Actions ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs the same suites on
every push to `main`: the tests that need no services on plain Python 3.13, then the Docker
suites and the smoke test, and, in parallel, the reliability deep dive with its pass criteria.

`docker compose down -v` removes this project's containers and volumes.

## Main findings

### Ingestion is idempotent per event, under stated assumptions

Every event has a deterministic id (uuid5 of metric, user and start time), verified at
ingestion. Each micro-batch is validated, deduplicated by first Kafka position, checked against
stored rows (duplicate or conflicting payload) and inserted with an insert-only MERGE, so the
first accepted copy wins. The reliability deep dive tested the cases that break naive pipelines:

| Experiment | Result |
|---|---|
| Crash after the Iceberg commit but before Spark's checkpoint commit (test-only fault injection) | The restart replayed the batch: 9,999 rows re-read, **0 inserted**; recovered in 21 s; no crash loop |
| Replay of all retained Kafka data with a fresh checkpoint into populated tables | **0 inserted**; every column of every row unchanged, including ingestion metadata |
| 100 duplicates, 50 + 10 conflicting payloads, 140 invalid messages of 7 kinds | All counted exactly as injected; first payload kept; **0 invalid rows** stored |

In every case: 0 missing, 0 unexpected and 0 duplicate event ids. This is idempotent ingestion,
not end-to-end exactly-once: it assumes a single writer per table, Kafka retention that covers
any replay, and a deterministic event id. Rejected and conflicting messages are counted and
logged, not quarantined. Details: [reliability deep dive](docs/deep-dives/reliability.md).

### Small files come from batch size; compaction helps, with a trade-off

Streaming with small micro-batches (5,000 offsets, 212 commits) left about 20 files of about
36 KB per day partition. Iceberg's bin-pack compaction (about 16 s) reduced the heart-rate table
from 635 files to 32 without changing any row, and made the all-user queries 1.7-2.6× faster
(q5: 1.55 s → 0.59 s warm). But single-user queries selected about 4× more rows afterwards: the
small files, each sorted by user, had let Iceberg skip files per user. The same data written in
large batches needed no compaction for similar speed. Details:
[storage deep dive](docs/deep-dives/storage.md).

### Partition pruning needs the raw UTC timestamp

Tables are partitioned on the UTC start time, while users ask about local dates. A filter on
the derived local date does not prune: for one user-day in the streamed table it selected 164
files. Adding the widened raw-timestamp filter (`day − 14 h` to `day + 36 h`) selected 15. Every
query template does this.

### Irregular sampling biases averages; minute bucketing reduces but does not remove it

Workouts are sampled every few seconds, other activities every few minutes. On the demo sample
the naive mean heart rate is 100.2 bpm, the minute-bucketed mean 81.7 bpm, and the generator's
true mean over worn minutes 77.7 bpm. Minute bucketing removes most of the bias but not all,
because most rest minutes have no reading and are skipped. The views, the API schema and the NL
rules say so. Time-weighted estimation is a possible improvement, not implemented.

### The synthetic data was checked against real data, then updated once

The generator's parameters came from documented formats, verified literature and engineering
assumptions. A later comparison with PhysioNet sleep-accel and PAMAP2 supported some choices
(sleep heart-rate level, stage shares, daily steps, dense exercise sampling) and contradicted
others (sleep fragmentation, background sampling interval, step-bin format, one intensity for all
workouts, between-person spread). The generator was updated once towards consumer-wearable data,
informed by but not fitted to those observations. Details: [analysis/REPORT.md](analysis/REPORT.md).

### Measured performance (updated generator, arm64 laptop)

| Measurement | Result | Workload |
|---|---|---|
| Generation | about 50k events/s on one core | small: 55,154 events in 1.1 s; medium: 1,049,835 in 22 s |
| Publishing | 48.5k messages/s, 0 failed | medium backfill |
| Ingestion | about 24k rows/s, peak 1.8 GiB | medium, 100k-offset batches, 44 s |
| Query templates (CLI) | 4.5-6.4 s each, including planning | 10 users, 7 days of live demo data |
| API | q1 template 3.5 s first, 0.36-0.62 s warm | same data |

Workloads, methods and the historical figures from the original generator are in the
[technical reference](docs/technical-reference.md).

### Natural-language evaluation

21 fixed cases run against an isolated dataset (`lake.eval`), with expected results computed
from reference queries at run time. A free-tier run with Google Gemini (`gemini-3.5-flash-lite`)
passed its smoke test; the full run is waiting for the project's quota values. The runner limits
every model call (requests and tokens per minute, requests per day), reports quota errors
separately from model errors, and resumes interrupted runs. No paid calls were made.

## Design choices and trade-offs

- **Identity and idempotency instead of transactions.** No Kafka transactions: a deterministic id,
  in-batch dedupe and an insert-only MERGE make replays harmless (D5, D12, D37, D38).
- **Validation as one Spark SQL contract.** One rejection reason per row, counted and logged with
  Kafka positions, never a batch failure (D15, D35, D36).
- **MERGE with literal day predicates.** Without them the insert-only MERGE reads the whole table;
  with them it reads about 10-20× fewer files (D38).
- **Missing is not zero, coverage is not activity.** Days without data are reported as no data,
  not zero steps; observed coverage is not device state (D11).
- **Template-first natural language.** The model picks a trusted template where one fits; raw SQL
  must pass a read-only allowlist guard, which narrows what runs but is not a security boundary
  (D49, D56, D59).
- **Local development trade-offs.** One Kafka broker (no replication), an SQLite-backed REST
  catalog fixture, SeaweedFS instead of a managed object store (D2, D3, D29, D41).

## Limitations

- Single-node, single-broker local stack: no fault tolerance at the infrastructure level.
- One ingestion writer per table is assumed; Iceberg does not enforce key uniqueness.
- Rejected and conflicting messages are dropped after logging, not quarantined.
- Minute-bucketed heart-rate averages still over-weight densely sampled activities.
- Local-date filters need the raw-timestamp widening to prune; derived columns do not prune.
- Compaction, snapshot expiry and orphan-file removal are not scheduled.
- The SQL guard narrows queries but does not isolate them; the API has no authentication and
  binds to localhost only.
- The Spark image installs Python 3.13 from a third-party PPA (signing key fetched by fingerprint).
- The synthetic data is plausible, not clinically valid, and not representative of any population.

## AI usage

I directed the project: I set the scope, constraints and quality bar, approved each step and
decision before implementation, and reviewed the results. Two AI assistants supported the work:

- **Claude Code** implemented the system: code, tests, experiments and documentation, working
  in small steps that I approved, and reporting measured results.
- **ChatGPT** served as an additional design and critical-review assistant: it challenged
  proposals, reviewed decisions and pointed out gaps before and after implementation.

AI output was treated as a proposal, not as an answer. Many corrections changed the design; the
full log is in [DECISIONS.md](DECISIONS.md#ai-corrections). Representative examples:

- **Correctness:** MERGE on `event_id` was first proposed as enough for idempotency; it does not
  deduplicate within a batch, which led to the in-batch dedupe step and a test proving the gap.
- **Wording vs evidence:** a minute-bucketed average was called "time-weighted", and the
  generator was described as "informed by" PhysioNet before any data had been analysed. Both
  were corrected; the second led to the real-data comparison.
- **Safety claims:** the SQL guard was described as stopping anything harmful; it is now
  described as a narrowing filter, not a security boundary.
- **Defects caught during testing:** a bucket-initialisation check that tested the wrong command,
  SIGTERM never reaching the Python process, scan metrics missing an adaptive-execution plan
  node, and an API start-up bug hidden by the test configuration.

Paid API calls and commits required my explicit approval, and credentials were never shared
with the assistants.

## With two more weeks

The first priority would be the reliability tests left out here: a randomised kill loop during
ingestion, and restarts of Kafka, the catalog and the object store while data flows. Next, a
quarantine table, so that rejected and conflicting messages can be inspected and reprocessed
rather than only logged. On storage, I would measure sort compaction by user and time (to keep
per-user file skipping after compaction), schedule compaction of the previous day's partitions
once late data has arrived, and add snapshot expiry and orphan-file removal. For analytics, a
time-weighted heart-rate estimator with bounded interpolation and explicit missing-data handling
would replace minute buckets where accuracy matters. Finally, the natural-language evaluation
would be completed on the free tier, extended with more varied questions, and repeated across
models to separate prompt problems from model limits.
