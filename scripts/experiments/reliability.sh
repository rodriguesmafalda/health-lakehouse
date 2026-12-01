#!/usr/bin/env bash
# Reliability deep dive: R1 (crash after the Iceberg commit, before the checkpoint commit),
# R3 (fresh-checkpoint replay into a populated table) and R4 (duplicates, conflicting payloads,
# invalid messages). Isolated from the demo and evaluation data: topics deep.*, namespace
# lake.deep, checkpoints /checkpoints/deep*. Results: docs/deep-dives/results/reliability/.
#
# Prerequisite: the stack is up (kafka, iceberg-rest, seaweedfs). Run from the repository root:
#   ./scripts/experiments/reliability.sh
set -uo pipefail
cd "$(dirname "$0")/../.."

RESULTS=docs/deep-dives/results/reliability
mkdir -p "$RESULTS" && chmod 777 "$RESULTS"
TOPIC_PREFIX=deep.
NAMESPACE=lake.deep
CHECKPOINT=/checkpoints/deep
REPLAY_CHECKPOINT=/checkpoints/deep-replay
SPARK_SCRIPT=(docker compose --profile test run --rm --no-deps
              -v "$PWD/scripts":/opt/app/scripts:ro -v "$PWD/generator":/opt/app/generator:ro
              -v "$PWD/$RESULTS":/results --entrypoint /opt/spark/bin/spark-submit ingestion-test)

log() { echo "== $(date -u +%H:%M:%S) $*" | tee -a "$RESULTS/run.log"; }

# Ingest once with availableNow; prints the exit code and wall-clock seconds; keeps batch lines.
ingest() {
  local name=$1 checkpoint=$2; shift 2
  local started=$SECONDS
  docker compose run --rm --no-deps -e INGEST_TRIGGER=availableNow -e INGEST_TOPIC_PREFIX=$TOPIC_PREFIX \
    -e INGEST_NAMESPACE=$NAMESPACE -e INGEST_CHECKPOINT_ROOT="$checkpoint" -e INGEST_MAX_OFFSETS=10000 "$@" \
    ingestion > "$RESULTS/$name.full.log" 2>&1
  local exit_code=$?
  grep -E "ingest (batch|started|stopped)|FAULT INJECTION|rejected metric|conflicting payloads" \
    "$RESULTS/$name.full.log" | sed -E 's/^.*(INFO|WARNING) ingest /ingest /' > "$RESULTS/$name.log"
  rm -f "$RESULTS/$name.full.log"
  log "$name: exit_code=$exit_code wall_seconds=$((SECONDS - started))"
}

show_checkpoint() {
  docker compose run --rm --no-deps --entrypoint sh ingestion -c \
    "echo offsets: \$(ls $CHECKPOINT/heart_rate/offsets | tr '\n' ' '); echo commits: \$(ls $CHECKPOINT/heart_rate/commits | tr '\n' ' ')" \
    2>/dev/null | tee -a "$RESULTS/run.log"
}

fingerprint() { "${SPARK_SCRIPT[@]}" /opt/app/scripts/experiments/table_fingerprint.py --namespace $NAMESPACE "$@" 2>/dev/null \
                | grep -E "^(FINGERPRINT|COMPARE|EXPECTED ROWS|RESULT)" | tee -a "$RESULTS/run.log"; }
reconcile() { "${SPARK_SCRIPT[@]}" /opt/app/scripts/reconcile.py --topic-prefix $TOPIC_PREFIX --namespace $NAMESPACE "$@" 2>/dev/null \
              | grep -E "^(heart_rate|steps|sleep_stages):|RECONCILED|MISMATCH" | tee -a "$RESULTS/run.log"; }

# Start from an empty results directory: files from an earlier run (possibly owned by
# another user, e.g. a CI checkout) must never be read back as this run's results.
rm -f "$RESULTS"/*.json "$RESULTS"/*.log
: > "$RESULTS/run.log"
log "setup: topics ${TOPIC_PREFIX}* and the small backfill (10 users x 7 days, seed 42, end 2026-10-26)"
for metric in heart_rate steps sleep_stages; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "${TOPIC_PREFIX}${metric}" --partitions 3 --replication-factor 1 >/dev/null
done
docker compose run --rm --no-deps -e GEN_MODE=backfill generator --profile small --seed 42 \
  --end-date 2026-10-26 --topic-prefix $TOPIC_PREFIX 2>&1 | grep "publisher summary" | sed -E 's/^.*INFO //' | tee -a "$RESULTS/run.log"

log "R1: crash right after the Iceberg commit of heart_rate batch 1, before its checkpoint commit"
ingest r1_crash $CHECKPOINT -e INGEST_FAULT_AFTER_COMMIT=heart_rate:1
log "R1: checkpoint state after the crash (batch 1 planned in offsets/, not in commits/)"
show_checkpoint
fingerprint --output /results/r1_after_crash.json
log "R1: restart with the same checkpoint and the same fault setting (the marker prevents a second crash)"
ingest r1_restart $CHECKPOINT -e INGEST_FAULT_AFTER_COMMIT=heart_rate:1
show_checkpoint
reconcile --expect-generator small:42:2026-10-26
fingerprint --output /results/r1_final.json

log "R3: replay everything retained in Kafka with a fresh checkpoint into the populated tables"
ingest r3_replay $REPLAY_CHECKPOINT
fingerprint --compare-to /results/r1_final.json
reconcile --expect-generator small:42:2026-10-26

log "R4: inject duplicates, conflicting payloads and invalid messages, then continue ingestion"
docker compose run --rm --no-deps -v "$PWD/scripts":/experiments:ro -v "$PWD/$RESULTS":/results \
  --entrypoint python generator /experiments/experiments/inject_messages.py --topic-prefix $TOPIC_PREFIX \
  --expected-rows /results/r4_expected_rows.json 2>&1 | grep "^EXPECTED" | tee -a "$RESULTS/run.log"
ingest r4_injected $CHECKPOINT
fingerprint --exclude-day 2026-11-15 --compare-to /results/r1_final.json --expect-rows /results/r4_expected_rows.json
reconcile
log "done"
