# Health Lakehouse

AI-queryable health data system: synthetic wearable events → Kafka → Spark Structured
Streaming → Iceberg (Parquet) on S3-compatible storage → Spark SQL.

> Work in progress. Step 0 (stack compatibility) only. Architecture, decisions and
> trade-offs will be documented here as components land; see [DECISIONS.md](DECISIONS.md).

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
