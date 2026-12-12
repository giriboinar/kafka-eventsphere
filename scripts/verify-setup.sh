#!/usr/bin/env bash
# Kafka EventSphere — verify the local setup before running demos.
# Checks: python3 + venv deps, broker reachable, expected topics exist.
# Exit 0 = ready. See docs/PROJECT_SETUP.md for fixes.
set -uo pipefail
cd "$(dirname "$0")/.."
FAIL=0

check() { # check <name> <command...>
  local name="$1"; shift
  if "$@" >/dev/null 2>&1; then echo "OK   $name"; else echo "FAIL $name"; FAIL=1; fi
}

check "python3 present" python3 --version
check "venv exists" test -x .venv/bin/python
check "kafka-python importable" .venv/bin/python -c "import kafka, pytest, jsonschema, fastavro"
check "broker reachable" ./infrastructure/healthcheck.sh

for topic in customers payments orders inventory orders-enriched payments-aggregated; do
  if KAFKA_OPTS="${KAFKA_OPTS:--Djava.net.preferIPv4Stack=true}" KAFKA_HEAP_OPTS="-Xmx256M" \
     /opt/kafka/bin/kafka-topics.sh --bootstrap-server "${BOOTSTRAP_SERVERS:-localhost:9092}" --list 2>/dev/null | grep -qx "$topic"; then
    echo "OK   topic $topic"
  else
    echo "FAIL topic $topic (run ./infrastructure/create-topics.sh)"
    FAIL=1
  fi
done

exit "$FAIL"
