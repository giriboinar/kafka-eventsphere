#!/usr/bin/env bash
# Kafka EventSphere — end-to-end demo against a running broker.
# Prereqs: broker reachable at $BOOTSTRAP_SERVERS (default localhost:9092),
# project venv at ./.venv, topics created (or set REPLICATION_FACTOR=1 for
# a single-node broker — the script passes it through to create-topics.sh).
#
# Flow: create topics -> produce 50 mixed events -> run order/payment
# consumers (bounded) -> show offsets + consumer group state.
set -euo pipefail
cd "$(dirname "$0")/.."

BOOTSTRAP="${BOOTSTRAP_SERVERS:-localhost:9092}"
export BOOTSTRAP_SERVERS="$BOOTSTRAP"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
export KAFKA_OPTS="${KAFKA_OPTS:--Djava.net.preferIPv4Stack=true}"
export KAFKA_HEAP_OPTS="${KAFKA_HEAP_OPTS:--Xmx256M}"

echo "== 1. Topics =="
./infrastructure/create-topics.sh

echo "== 2. Produce 50 mixed events =="
./.venv/bin/python -m producers.event_producer --count 50 --rate 20

echo "== 3. Consume orders (max 25) =="
./.venv/bin/python -m consumers.order_consumer --max-messages 25

echo "== 4. Consume payments (max 25) =="
./.venv/bin/python -m consumers.payment_consumer --max-messages 25

echo "== 5. Offsets =="
"$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic orders
"$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BOOTSTRAP" --topic payments

echo "== 6. Consumer groups =="
"$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" \
  --describe --group eventsphere-orders
"$KAFKA_BIN/kafka-consumer-groups.sh" --bootstrap-server "$BOOTSTRAP" \
  --describe --group eventsphere-payments

echo "demo complete."
