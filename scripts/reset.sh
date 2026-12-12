#!/usr/bin/env bash
# Kafka EventSphere — reset demo state: delete all topics, recreate them.
# WARNING: deletes data in the listed topics. Requires confirmation.
# Usage: ./scripts/reset.sh [--yes]
set -euo pipefail
cd "$(dirname "$0")/.."

BOOTSTRAP="${BOOTSTRAP_SERVERS:-localhost:9092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
export KAFKA_OPTS="${KAFKA_OPTS:--Djava.net.preferIPv4Stack=true}"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx256M}"

if [ "${1:-}" != "--yes" ]; then
  echo "This deletes all EventSphere topics on $BOOTSTRAP. Re-run with --yes to confirm."
  exit 2
fi

TOPICS="customers payments orders inventory orders-enriched payments-aggregated orders-retry payments-retry inventory-retry orders-dlq payments-dlq customers-dlq inventory-dlq raw-file-events"
for topic in $TOPICS; do
  "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --delete --topic "$topic" 2>/dev/null || true
  echo "deleted (if existed): $topic"
done
sleep 3
./infrastructure/create-topics.sh
echo "reset complete."
