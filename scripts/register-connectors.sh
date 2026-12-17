#!/bin/sh
# Register Kafka Connect connectors (run from project root after docker-compose up)
# Usage: ./scripts/register-connectors.sh
set -e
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

for name in orders-db-source orders-to-analytics-jdbc-sink orders-to-s3-sink; do
  if curl -sf "$CONNECT_URL/connectors/$name" >/dev/null 2>&1; then
    echo "Connector $name already exists, skipping."
    continue
  fi

  case "$name" in
    orders-db-source) file="debezium-orders-source.json" ;;
    orders-to-analytics-jdbc-sink) file="jdbc-analytics-sink.json" ;;
    orders-to-s3-sink) file="s3-orders-sink.json" ;;
  esac

  echo "Creating connector $name..."
  curl -sf -X POST -H "Content-Type: application/json" \
    --data @"$CONNECTORS_DIR/$file" \
    "$CONNECT_URL/connectors" >/dev/null
done

echo "Connectors registered. List:"
curl -sf "$CONNECT_URL/connectors"
