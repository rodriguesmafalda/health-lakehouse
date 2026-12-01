#!/usr/bin/env bash
# Stack compatibility smoke test: run the checks, restart the catalog, verify persistence,
# and sample container memory while it runs.
set -euo pipefail
cd "$(dirname "$0")/.."

stats_file=$(mktemp)
( while true; do docker stats --no-stream --format '{{.Name}} {{.MemUsage}}' >>"$stats_file" 2>/dev/null; sleep 3; done ) &
sampler=$!
trap 'kill $sampler 2>/dev/null || true' EXIT

topics() {  # create/delete the per-run smoke topics (broker auto-create is off)
  for topic in "smoke-roundtrip-$run_id" "smoke-events-$run_id"; do
    docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
      "--$1" --topic "$topic" $([ "$1" = create ] && echo --partitions 3 --replication-factor 1) >/dev/null
  done
}

run_id=$(date +%s)
docker compose --profile smoke build smoke
docker compose up -d --wait kafka
topics create
docker compose --profile smoke run --rm smoke run "$run_id"
docker compose restart iceberg-rest   # smoke's depends_on waits until it is healthy again
docker compose --profile smoke run --rm smoke verify
topics delete

kill $sampler 2>/dev/null || true
echo
echo "Peak memory per container (sampled every ~3s):"
awk '$1 ~ /^health-lakehouse-/ { usage=$2; mib=usage+0; if (usage ~ /GiB/) mib*=1024; else if (usage ~ /KiB/) mib/=1024;
       name=$1; sub(/-[0-9]+$/, "", name); sub(/-run-[0-9a-f]+$/, "", name);
       if (mib > peak[name]) peak[name]=mib }
     END { for (container in peak) printf "  %-40s %7.0f MiB\n", container, peak[container] }' "$stats_file" | sort
rm -f "$stats_file"
