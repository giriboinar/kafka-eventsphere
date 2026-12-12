#!/usr/bin/env bash
# Produce demo events. Usage: ./scripts/produce-demo.sh [count] [rate]
# Env: BOOTSTRAP_SERVERS (default localhost:9092), SEED (optional).
set -euo pipefail
cd "$(dirname "$0")/.."
COUNT="${1:-50}"
RATE="${2:-10}"
ARGS=(--count "$COUNT" --rate "$RATE")
if [ -n "${SEED:-}" ]; then ARGS+=(--seed "$SEED"); fi
./.venv/bin/python -m producers.event_producer "${ARGS[@]}"
