#!/usr/bin/env bash
# Load the isolated evaluation dataset used by api/eval/run_eval.py.
#
# Deterministic: small profile (10 users), seed 42, local dates 2026-10-20..2026-10-26.
# Published to the eval.* topics and ingested into lake.eval with its own checkpoints, so it
# never mixes with the live demonstration data in health.* / lake.health.
# Safe to re-run: re-published events are duplicates, which ingestion deduplicates.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose up -d --wait kafka iceberg-rest
docker compose up kafka-init

for metric in heart_rate steps sleep_stages; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "eval.${metric}" --partitions 3 --replication-factor 1 >/dev/null
done

docker compose run --rm --no-deps -e GEN_MODE=backfill generator \
  --profile small --seed 42 --end-date 2026-10-26 --topic-prefix eval.

docker compose run --rm \
  -e INGEST_TRIGGER=availableNow \
  -e INGEST_TOPIC_PREFIX=eval. \
  -e INGEST_NAMESPACE=lake.eval \
  -e INGEST_CHECKPOINT_ROOT=/checkpoints/eval \
  ingestion
