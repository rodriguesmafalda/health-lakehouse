# Decisions log

Short, append-only. Each entry: decision, why, what was rejected.
AI corrections are logged at the bottom (input for the README "AI usage" section).

## Step 0: stack compatibility (2026-11-30)

### Pinned components

All images publish both `linux/amd64` and `linux/arm64`; no platform-specific config is used.

| Component | Pin |
|---|---|
| Spark | `apache/spark:4.0.5-scala2.13-java17-python3-ubuntu` (local mode, Python 3.10) |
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

## AI corrections

| Where | What AI did | Correction |
|---|---|---|
| Ingestion design | Proposed `MERGE` on `event_id` as sufficient for idempotency | Human: `MERGE` does not dedupe within a micro-batch. Added a dedupe step plus a test proving the gap. |
| Schema | Proposed inferring resting HR from missing steps | Human: add `activity_context` to heart-rate events; missing data is not inactivity. |
| Scope | Proposed Spark Connect + API in the early plan | Human: defer all bonus components until the core pipeline works. |
| Versions | Proposed the newest versions (Spark 4.1.4 / Iceberg 1.12.0) | Revised to the version set that matches the catalog image (D1). |
| Storage init | Claimed bucket creation was idempotent based on an exit-code check that measured `tail`, not `weed` | Caught on the second smoke run; fixed with list-then-create. |
