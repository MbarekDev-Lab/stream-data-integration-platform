#!/bin/sh
# Read-only platform smoke validation. No data is created or modified.
set -eu

CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
fail=0

check_url() {
  name="$1"
  url="$2"
  if curl -fsS "$url" >/dev/null; then
    echo "PASS $name"
  else
    echo "FAIL $name ($url)" >&2
    fail=1
  fi
}

# Step 1: application and infrastructure REST endpoints.
check_url "Kafka Connect REST" "$CONNECT_URL/"
check_url "Order service actuator" "http://localhost:8080/actuator/health"
check_url "Analytics service actuator" "http://localhost:8081/actuator/health"

# Step 2: required connectors and task states.
for name in orders-db-source orders-to-analytics-jdbc-sink orders-to-s3-sink; do
  status="$(curl -fsS "$CONNECT_URL/connectors/$name/status" 2>/dev/null || true)"
  if [ -z "$status" ]; then
    echo "FAIL connector $name: not registered" >&2
    fail=1
  elif echo "$status" | grep -q '"state":"FAILED"' ||
       echo "$status" | grep -q '"state": "FAILED"'; then
    echo "FAIL connector $name: FAILED" >&2
    fail=1
  elif echo "$status" | grep -q '"state":"RUNNING"' ||
       echo "$status" | grep -q '"state": "RUNNING"'; then
    echo "PASS connector $name"
  else
    echo "FAIL connector $name: $status" >&2
    fail=1
  fi
done

# Step 3: Kafka topic exists; Kafka's Apache image provides the CLI tools.
# Compose service names are stable even when Docker assigns project-qualified container names.
if docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 \
  --list 2>/dev/null | grep -q '^orders-server.public.orders$'; then
  echo "PASS orders topic"
else
  echo "FAIL orders topic" >&2
  fail=1
fi

if [ "$fail" -ne 0 ]; then
  echo "Platform validation failed." >&2
  exit 1
fi
echo "Platform validation passed."
