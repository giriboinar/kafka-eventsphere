#!/usr/bin/env bash
# Consume briefly from all four main topics (bounded, exits on its own).
# Usage: ./scripts/consume-demo.sh [max-messages-per-consumer]
set -euo pipefail
cd "$(dirname "$0")/.."
MAX="${1:-20}"
./.venv/bin/python -m consumers.order_consumer --max-messages "$MAX"
./.venv/bin/python -m consumers.payment_consumer --max-messages "$MAX"
./.venv/bin/python -m consumers.inventory_consumer --max-messages "$MAX"
./.venv/bin/python -m consumers.notification_consumer --max-messages "$MAX"
