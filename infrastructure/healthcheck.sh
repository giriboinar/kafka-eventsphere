#!/usr/bin/env bash
# Kafka EventSphere — broker healthcheck.
# Checks: (1) TCP port 9092 accepts a connection, (2) kafka-topics.sh --list
# succeeds, (3) reports the topic count. Exit 0 = healthy.
# Usage: ./infrastructure/healthcheck.sh [bootstrap-servers]
set -uo pipefail

BOOTSTRAP="${1:-${BOOTSTRAP_SERVERS:-localhost:9092}}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
# See the note in create-topics.sh: force IPv4 unless the caller overrode it.
export KAFKA_OPTS="${KAFKA_OPTS:--Djava.net.preferIPv4Stack=true}"
HOST="${BOOTSTRAP%%:*}"
PORT="${BOOTSTRAP##*:}"
# Connect via 127.0.0.1 explicitly: in sandboxes where 'localhost' can
# resolve to IPv6 first, /dev/tcp to ::1 misses an IPv4-only listener.
if [ "$HOST" = "localhost" ]; then HOST="127.0.0.1"; fi

if ! (exec 3<>"/dev/tcp/$HOST/$PORT") 2>/dev/null; then
  echo "UNHEALTHY: cannot connect to $HOST:$PORT"
  exit 1
fi
exec 3>&- 3<&-

if ! topics="$("$KAFKA_BIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list 2>&1)"; then
  echo "UNHEALTHY: topic list failed: $topics"
  exit 1
fi

count="$(printf '%s\n' "$topics" | grep -c . || true)"
echo "HEALTHY: broker $BOOTSTRAP reachable, $count topic(s)"
exit 0
