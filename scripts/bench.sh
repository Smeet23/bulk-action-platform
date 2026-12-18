#!/usr/bin/env bash
# Throughput with 1, 2 and 4 workers, rate limiter off so it is not what we measure.
# Afterwards the stack goes back to one worker with the limiter on.
set -euo pipefail
cd "$(dirname "$0")/.."

ENTITIES="${ENTITIES:-200000}"

for workers in 1 2 4; do
  RATE_LIMIT_ENABLED=false docker compose up -d --build --scale "worker=$workers" >/dev/null 2>&1
  sleep 5
  uv run python -m scripts.benchmark --entities "$ENTITIES" --label "$workers worker(s)"
done

docker compose up -d --scale worker=1 >/dev/null 2>&1
