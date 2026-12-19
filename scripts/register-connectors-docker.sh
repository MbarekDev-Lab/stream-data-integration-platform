#!/bin/sh
# Register and validate the project's Kafka Connect connectors.
# This script runs in the connector-init container.
set -eu

CONNECT_URL="${CONNECT_URL:-http://kafka-connect:8083}"
CONNECTORS_DIR="${CONNECTORS_DIR:-/connectors}"

# Step 1: wait until the Kafka Connect REST listener is available.
echo "Waiting for Kafka Connect at $CONNECT_URL ..."
attempt=0
until curl -sf "$CONNECT_URL/" >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 60 ]; then
    echo "Kafka Connect did not become available." >&2
    exit 1
  fi
  sleep 5
done
echo "Kafka Connect is available."

# Step 2: create missing connectors (existing connectors are left untouched).
for name_file in \
  "orders-db-source debezium-orders-source.json" \
  "orders-to-analytics-jdbc-sink jdbc-analytics-sink.json" \
  "orders-to-s3-sink s3-orders-sink.json"
do
  set -- $name_file
  name="$1"
  file="$2"

  if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
    echo "Connector $name already exists; leaving its live configuration unchanged."
    continue
  fi

  echo "Creating connector $name from $file..."
  if ! curl -sSf -X POST \
    -H "Content-Type: application/json" \
    --data-binary "@$CONNECTORS_DIR/$file" \
    "$CONNECT_URL/connectors" >/dev/null; then
    echo "Failed to create connector $name." >&2
    exit 1
  fi
done

# Step 3: verify every connector and at least one task reach RUNNING.
echo "Waiting for connector tasks..."
for name in orders-db-source orders-to-analytics-jdbc-sink orders-to-s3-sink; do
  attempt=0
  while [ "$attempt" -lt 60 ]; do
    status="$(curl -sSf "$CONNECT_URL/connectors/$name/status" 2>/dev/null || true)"
    if (echo "$status" | grep -q '"state":"RUNNING"' ||
        echo "$status" | grep -q '"state": "RUNNING"') &&
       echo "$status" | grep -q '"tasks"'; then
      echo "Connector $name is RUNNING."
      break
    fi
    attempt=$((attempt + 1))
    sleep 5
  done
  if [ "$attempt" -ge 60 ]; then
    echo "Connector $name did not reach RUNNING." >&2
    curl -sSf "$CONNECT_URL/connectors/$name/status" >&2 || true
    exit 1
  fi
done

echo "Registered connectors:"
curl -sSf "$CONNECT_URL/connectors"
