#!/bin/sh
# Register Kafka Connect connectors and wait for task startup.
# Run from the project root after docker compose up.
set -eu
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
CONNECTORS_DIR="$PROJECT_ROOT/connectors"

echo "Waiting for Kafka Connect at $CONNECT_URL ..."
attempt=0
until curl -sf "$CONNECT_URL/" > /dev/null; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 100 ]; then
    echo "Kafka Connect did not become available." >&2
    exit 1
  fi
  echo "  waiting ($attempt/100)..."
  sleep 3
done
echo "Kafka Connect is up."

# Create missing connectors. Live configurations are not overwritten automatically.
for name in orders-db-source orders-to-analytics-jdbc-sink orders-to-s3-sink; do
  if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
    echo "Connector $name already exists; skipping."
    continue
  fi

  case "$name" in
    orders-db-source) file="debezium-orders-source.json" ;;
    orders-to-analytics-jdbc-sink) file="jdbc-analytics-sink.json" ;;
    orders-to-s3-sink) file="s3-orders-sink.json" ;;
  esac

  echo "Creating connector $name..."
  curl -sSf -X POST -H "Content-Type: application/json" \
    --data-binary @"$CONNECTORS_DIR/$file" \
    "$CONNECT_URL/connectors" >/dev/null
done

# Wait for all registered connector tasks to enter RUNNING.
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
    sleep 3
  done
  if [ "$attempt" -ge 60 ]; then
    echo "Connector $name did not reach RUNNING." >&2
    curl -sSf "$CONNECT_URL/connectors/$name/status" >&2 || true
    exit 1
  fi
done

echo "Connectors registered and RUNNING:"
curl -sSf "$CONNECT_URL/connectors"
