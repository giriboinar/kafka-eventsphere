#!/usr/bin/env bash
# Kafka EventSphere — broker failure drill (DOCKER COMPOSE ONLY).
# Stops ONE broker (kafka-3) while the other two keep serving, proves
# produce/consume continue with RF=3, then restarts it. Requires the
# 3-broker stack from docker-compose.yml to be running.
#
# This script is DOCUMENTED, not executed, in environments without Docker.
# See VERIFICATION.md for what was actually verified (single-node broker).
set -euo pipefail

if ! docker compose ps --format json 2>/dev/null | grep -q kafka-3; then
  echo "compose stack is not running: start it with 'docker compose up -d' first."
  exit 1
fi

echo "== before: describe orders =="
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders

echo "== stop kafka-3 =="
docker compose stop kafka-3
sleep 5

echo "== produce while one broker is down (RF=3, min.insync.replicas=2) =="
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server kafka-1:9092 --topic orders <<'EOF'
{"event_id":"failure-drill-1","event_type":"order_placed","order_id":"ORD-DRILL","customer_id":"CUST-1001","items":[],"total_amount":10.0,"currency":"INR","channel":"web","timestamp":"2026-12-12T00:00:00Z"}
EOF

echo "== describe orders while kafka-3 is down (leader should have moved) =="
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders

echo "== restart kafka-3 and wait for ISR recovery =="
docker compose start kafka-3
sleep 10
docker compose exec -T kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --describe --topic orders

echo "drill complete: check that every partition shows Isr = 1,2,3 again."
