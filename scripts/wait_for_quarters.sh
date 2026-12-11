#!/usr/bin/env bash
# Waits until at least N quarters are fully processed (used by the CI smoke test).
# Usage: bash scripts/wait_for_quarters.sh 2 3600
set -euo pipefail
cd "$(dirname "$0")/.."
wanted=${1:-2}; timeout=${2:-3600}; waited=0
while (( waited < timeout )); do
  done_count=$(docker compose exec -T serving-db psql -U postgres -d features -tAc \
    "SELECT count(*) FROM features.batch_runs WHERE daily_rows > 0" 2>/dev/null || echo 0)
  echo "$(date +%T) quarters finished: ${done_count:-0}/${wanted}"
  if (( ${done_count:-0} >= wanted )); then exit 0; fi
  sleep 30; waited=$((waited + 30))
done
echo "timeout"; exit 1
