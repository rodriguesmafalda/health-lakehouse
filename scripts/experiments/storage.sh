#!/usr/bin/env bash
# Storage deep dive: small-file accumulation under streaming ingestion, then Iceberg compaction.
# Replays the medium benchmark topics (bench.*, 50 users x 30 days, seed 42) into an isolated
# namespace, lake.storage, with small micro-batches (5,000 offsets) to imitate a long-running
# stream; measures layout and queries; compacts; measures again with the same queries.
# lake.bench (same data, 100,000-offset batches) is measured as a large-batch reference.
#
# Prerequisites: the stack is up and the bench.* topics are loaded. Run from the repository root:
#   ./scripts/experiments/storage.sh
set -uo pipefail
cd "$(dirname "$0")/../.."

RESULTS=docs/deep-dives/results/storage
mkdir -p "$RESULTS" && chmod 777 "$RESULTS"
NAMESPACE=lake.storage
SPARK_SCRIPT=(docker compose --profile test run --rm --no-deps
              -v "$PWD/scripts":/opt/app/scripts:ro -v "$PWD/generator":/opt/app/generator:ro
              -v "$PWD/$RESULTS":/results --entrypoint /opt/spark/bin/spark-submit ingestion-test)

log() { echo "== $(date -u +%H:%M:%S) $*" | tee -a "$RESULTS/run.log"; }
storage() { "${SPARK_SCRIPT[@]}" /opt/app/scripts/experiments/storage_layout_metrics.py "$@" 2>/dev/null \
            | grep -E "^(LAYOUT|QUERY|PRUNING|COMPACTION)" >> "$RESULTS/run.log"; }

# Start from an empty results directory: files from an earlier run (possibly owned by
# another user, e.g. a CI checkout) must never be read back as this run's results.
rm -f "$RESULTS"/*.json "$RESULTS"/*.log
: > "$RESULTS/run.log"
log "streaming ingestion of bench.* into $NAMESPACE with 5,000-offset micro-batches"
started=$SECONDS
docker compose run --rm --no-deps -e INGEST_TRIGGER=availableNow -e INGEST_TOPIC_PREFIX=bench. \
  -e INGEST_NAMESPACE=$NAMESPACE -e INGEST_CHECKPOINT_ROOT=/checkpoints/storage -e INGEST_MAX_OFFSETS=5000 \
  ingestion 2>&1 | grep -cE "ingest batch" | sed 's/^/micro-batches: /' | tee -a "$RESULTS/run.log"
log "ingestion wall_seconds=$((SECONDS - started))"
"${SPARK_SCRIPT[@]}" /opt/app/scripts/reconcile.py --topic-prefix bench. --namespace $NAMESPACE \
  --expect-generator medium:42:2026-10-26 2>/dev/null | grep -E "^(heart_rate|steps|sleep_stages):|RECONCILED|MISMATCH" \
  | tee -a "$RESULTS/run.log"

log "measure before compaction"
storage measure --namespace $NAMESPACE --output /results/before_compaction.json
log "measure the large-batch reference (lake.bench)"
storage measure --namespace lake.bench --output /results/reference_large_batches.json
log "compact (rewrite_data_files bin-pack + rewrite_manifests)"
started=$SECONDS
storage compact --namespace $NAMESPACE --output /results/compaction.json
log "compaction wall_seconds=$((SECONDS - started)) (includes Spark start-up)"
log "measure after compaction (same queries and parameters)"
storage measure --namespace $NAMESPACE --output /results/after_compaction.json
log "done"
