#!/usr/bin/env bash
set -euo pipefail

project_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_root"
export PYTHONPATH="$project_root${PYTHONPATH:+:$PYTHONPATH}"
export SPARK_LOCAL_IP=127.0.0.1

run_id="${1:-$(date -u +%Y%m%dT%H%M%SZ)}"
run_dir="data/runs/spark-$run_id"
event_dir="$project_root/data/spark-events"
mkdir -p "$event_dir"

spark-submit \
  --master 'local[2]' \
  --driver-memory 2g \
  --conf spark.ui.enabled=false \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://$event_dir" \
  scripts/spark_pipeline.py \
  --plan evidence/w1/openalex_smoke.lock.json \
  --run-dir "$run_dir" \
  --expect-join-sha256 36cf187f1ae440a54198d146fc3237282bc48a6f514cf3d9a1d56ab75239982d
