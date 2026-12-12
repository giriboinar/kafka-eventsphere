#!/usr/bin/env bash
# Kafka EventSphere — create all topics (idempotent).
# Usage:
#   ./infrastructure/create-topics.sh
#   BOOTSTRAP_SERVERS=localhost:9092 PARTITIONS=3 REPLICATION_FACTOR=3 ./infrastructure/create-topics.sh
#   REPLICATION_FACTOR=1 ./infrastructure/create-topics.sh   # single-broker profile
#
# Env overrides:
#   BOOTSTRAP_SERVERS (default localhost:9092)
#   KAFKA_BIN         (default /opt/kafka/bin; the directory holding kafka-topics.sh)
#   PARTITIONS        (default 3)
#   REPLICATION_FACTOR (default 3)
#   KAFKA_OPTS        (passed through; set -Djava.net.preferIPv4Stack=true if
#                      loopback is IPv6-hijacked in your sandbox — see VERIFICATION.md)
set -euo pipefail

BOOTSTRAP_SERVERS="${BOOTSTRAP_SERVERS:-localhost:9092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
PARTITIONS="${PARTITIONS:-3}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-3}"
# Java clients (incl. kafka-topics.sh) must prefer IPv4 here: in some
# sandboxes an IPv6-mapped loopback connection is routed away from the
# local broker and the client reads garbage bytes. Respect a preset value.
export KAFKA_OPTS="${KAFKA_OPTS:--Djava.net.preferIPv4Stack=true}"

TOPICS=(
  customers
  payments
  orders
  inventory
  orders-enriched
  payments-aggregated
  orders-retry
  payments-retry
  inventory-retry
  orders-dlq
  payments-dlq
  customers-dlq
  inventory-dlq
)

existing="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVERS" --list 2>/dev/null || true)"

for topic in "${TOPICS[@]}"; do
  if printf '%s\n' "$existing" | grep -qx "$topic"; then
    echo "exists: $topic"
  else
    "$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVERS" \
      --create --topic "$topic" \
      --partitions "$PARTITIONS" --replication-factor "$REPLICATION_FACTOR" \
      --config retention.ms=604800000 \
      --config cleanup.policy=delete
    echo "created: $topic (partitions=$PARTITIONS, rf=$REPLICATION_FACTOR)"
  fi
done

echo "---"
"$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP_SERVERS" --list | sort
