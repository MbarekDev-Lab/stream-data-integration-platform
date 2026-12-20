# Enterprise Data Integration Streaming Platform

**A reference implementation for CDC-driven data integration using Kafka Connect.**

This repository is the first reference domain for a broader data integration platform. It demonstrates orders flowing from the **order-management-service** into PostgreSQL, then a Debezium source connector streams database changes to Kafka. Two independent sink connectors persist the stream to **PostgreSQL** and **S3-compatible MinIO**. The **analytics-query-service** reads from those derived stores.

The current application and schema are still order-specific; the platform has not yet been generalized for arbitrary domains. For the target architecture, production gaps, and staged roadmap, see [ENTERPRISE_ARCHITECTURE.md](ENTERPRISE_ARCHITECTURE.md).

Kafka runs in **KRaft mode** (Apache Kafka 3.8.1)—no Zookeeper.

Compose now uses the project name `enterprise-data-integration-streaming-platform`. Because Docker Compose scopes named volumes to the project name, existing volumes from the previous project name are not automatically reused or migrated. Back up or deliberately migrate existing data before removing old volumes; do not run `docker compose down -v` on the old project if that data must be retained.

## Architecture

```
┌─────────────────┐     ┌──────────────┐     ┌─────────────────────────────────────────┐
│ order-management│────▶│  orders-db   │     │           Kafka Connect                  │
│  (REST API)     │     │  (Postgres)  │────▶│  Source: Debezium PostgreSQL             │
└─────────────────┘     └──────────────┘     │  → Topic: orders-server.public.orders   │
                                              │  Sink 1: JDBC → analytics-db             │
                                              │  Sink 2: S3   → MinIO (orders-events)    │
                                              └──────────────────┬──────────────────────┘
                                                                 │
                    ┌────────────────────────────────────────────┼────────────────────────┐
                    ▼                                            ▼                        │
            ┌───────────────┐                            ┌─────────────────┐              │
            │ analytics-db  │                            │ MinIO (S3)       │              │
            │ order_events  │                            │ bucket: orders-  │              │
            └───────┬───────┘                            │ events           │              │
                    │                                    └────────┬────────┘              │
                    │                                             │                       │
                    └─────────────────────┬───────────────────────┘                       │
                                         ▼                                                 │
                              ┌─────────────────────┐                                     │
                              │ analytics-query-svc │◀────────────────────────────────────┘
                              │  - /orders-from-db  │   (reads from both SQL and S3)
                              │  - /orders-from-s3  │
                              └─────────────────────┘
```

## Prerequisites

- **Docker** and **Docker Compose**
- **Git** (optional, for cloning)

## Quick Start

1. **Start everything** (from the project root):

   ```bash
   docker compose up -d --build
   ```

   The service image builds run each module's Maven tests before packaging.

2. **Wait for services** (Kafka Connect can take 1–2 minutes to become healthy). Optional: run connector registration manually if you didn’t rely on `connector-init`:

   ```bash
   chmod +x scripts/register-connectors.sh
   ./scripts/register-connectors.sh
   ```

3. **Create some orders** (`order-management-service` writes to `orders-db`):

   ```bash
   curl -X POST http://localhost:8080/api/orders \
     -H "Content-Type: application/json" \
     -d '{"customerId":"cust-1","customerEmail":"a@b.com","totalAmount":99.99}'
   ```

4. **Verify the pipeline**  
   - Debezium reads from `orders-db` and publishes to `orders-server.public.orders`.  
   - JDBC sink writes into `analytics-db.order_events`.  
   - S3 sink writes JSON into MinIO bucket `orders-events`.

5. **Query analytics**  
   - From **analytics DB** (replicated via JDBC sink):  
     `GET http://localhost:8081/api/analytics/orders-from-db`  
     `GET http://localhost:8081/api/analytics/orders-from-db/summary`  
   - From **S3** (MinIO):  
     `GET http://localhost:8081/api/analytics/orders-from-s3/summary`  
     `GET http://localhost:8081/api/analytics/orders-from-s3/keys`

Order listing supports `page` (zero-based) and `limit` parameters, with a maximum page size of 100 (for example, `GET /api/orders?page=0&limit=50`). Analytics list limits must be positive and are capped at 100 (50 for customer queries). Requests with a non-positive limit or negative page receive HTTP 400. The MinIO bucket is private; access the objects through the analytics API or the authenticated MinIO console.

## Services & Ports

| Service          | Port(s)      | Description                                      |
|------------------|--------------|--------------------------------------------------|
| order-management-service | 8080 | REST API; persists orders to `orders-db` |
| analytics-query-service | 8081 | Reads from analytics-db and MinIO |
| Kafka (KRaft)    | 9092, 29092, 9093 | Broker; no Zookeeper (Apache Kafka 3.8.1)    |
| Kafka Connect    | 8083         | REST API for connector management                 |
| orders-db        | 5432         | PostgreSQL (order-management-service + Debezium source) |
| analytics-db      | 5433 (host)  | PostgreSQL (JDBC sink target)                     |
| MinIO            | 9000, 9001   | S3-compatible storage (S3 sink target); 9001 UI  |

**One-shot containers** (exiting is normal): `minio-init` creates the MinIO bucket then exits; `connector-init` registers the Kafka Connect connectors then exits. Both use `restart: "no"`.

## Connectors

- **orders-db-source** (Debezium PostgreSQL): tails `public.orders` in `orders-db`, publishes to `orders-server.public.orders`.
- **orders-to-analytics-jdbc-sink**: consumes that topic and upserts into `analytics-db.order_events`.
- **orders-to-s3-sink**: consumes the same topic and writes JSON files into MinIO bucket `orders-events`.

Configs are in `connectors/`. Register via:

- Automatic: `connector-init` container runs after Kafka Connect is healthy.
- Manual:  
  `curl -X POST -H "Content-Type: application/json" --data @connectors/debezium-orders-source.json http://localhost:8083/connectors`  
  (and similarly for the two sink connectors).

## Useful Commands

```bash
# List connectors
curl -s http://localhost:8083/connectors | jq

# Connector status
curl -s http://localhost:8083/connectors/orders-db-source/status | jq

# MinIO console (browser)
open http://localhost:9001   # login: minioadmin / minioadmin
```

## Professional Kafka Connect workflow

The Makefile is an operator-friendly entry point for the POC lifecycle:

```bash
# 1. Build and start all services.
make up

# 2. Inspect service/container health and startup state.
make ps

# 3. Register missing connectors and wait for RUNNING tasks.
make register

# 4. Inspect registered connector names and task states.
make status
make validate

# 5. Follow recent platform logs.
make logs

# 6. Stop containers without deleting volumes.
make down

# 7. Stop containers and delete POC volumes for a clean rerun.
make clean
```

## Recovered startup runbook

Use this sequence when Docker containers with the expected names already exist from another
Compose project, or when the platform was stopped and needs a clean restart.

### 1. Inspect existing containers

```bash
docker ps -a --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}\t{{.Labels}}'
```

Only remove containers that belong to this POC or an old copy of this POC. Containers can share
generic names even when they belong to another Compose project; inspect their Compose labels,
config files, and working directories before removing them.

### 2. Remove known old POC containers

The containers below are examples of the names used by an older fixed-name Compose configuration.
If an unrelated application uses one of these names, stop/rename that application instead.

```bash
docker rm -f minio kafka orders-db analytics-db 2>/dev/null || true
docker rm -f kafka-connect order-management-service analytics-query-service minio-init connector-init 2>/dev/null || true
```

If Compose reports fixed-name conflicts again, remove the named container only after confirming
its owner in `docker inspect`.

### 3. Remove this project's Compose resources

Run from the repository root:

```bash
cd /path/to/your/checkout
docker compose down --remove-orphans
```

For a clean POC reset that deletes source/sink databases and object storage:

```bash
docker compose down -v --remove-orphans
```

Do not use `-v` if POC data should be preserved.

### 4. Start and inspect

```bash
make up
docker compose ps
```

The Compose project now uses generated container names. Prefer service names and
`docker compose exec`, rather than assuming containers are named `kafka`, `minio`, or
`kafka-connect`.

If MinIO exits with `file access denied` under `/data/.minio.sys`, the current Compose file has a
`minio-volume-init` one-shot service that changes the named-volume ownership to the Bitnami
runtime UID/GID 1001. Verify it is present and rerun:

```bash
docker compose up -d --force-recreate minio-volume-init minio
docker compose ps minio-volume-init minio
docker compose logs --tail=100 minio
```

Then start or restart the complete platform:

```bash
docker compose up -d --build
```

### 5. Register and validate

Wait until databases and Kafka Connect are healthy, then:

```bash
make register
make validate
make status
```

The validator uses `docker compose exec -T kafka`, so it does not depend on Docker's
project-qualified container name.

### 6. Diagnose a failed startup

```bash
docker compose ps -a
docker compose logs --tail=100 minio
docker compose logs --tail=100 kafka-connect
docker compose logs --tail=100 connector-init
```

Check port ownership if Docker reports a published-port conflict:

```bash
docker ps --format 'table {{.Names}}\t{{.Ports}}'
lsof -nP -iTCP -sTCP:LISTEN | grep -E '(5432|5433|8080|8081|8083|9000|9001|9092)'
```

For a clean POC rerun after fixing the cause:

```bash
docker compose down -v --remove-orphans
make up
make register
make validate
make status
```

### Verified successful run

After startup, the following checks should show all services and connectors healthy:

```bash
docker compose ps

curl -fsS http://localhost:8083/connectors | python3 -m json.tool
curl -fsS http://localhost:8083/connectors/orders-db-source/status | python3 -m json.tool
curl -fsS http://localhost:8083/connectors/orders-to-analytics-jdbc-sink/status | python3 -m json.tool
curl -fsS http://localhost:8083/connectors/orders-to-s3-sink/status | python3 -m json.tool
```

Create an order and verify both sink-derived views:

```bash
curl -fsS -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"cust-1","customerEmail":"a@b.com","totalAmount":99.99}' \
  | python3 -m json.tool

curl -fsS http://localhost:8081/api/analytics/orders-from-db | python3 -m json.tool
curl -fsS http://localhost:8081/api/analytics/orders-from-s3/keys | python3 -m json.tool
```

A successful S3 key list should contain a path similar to:

```text
topics/orders-server.public.orders/partition=0/orders-server.public.orders+0+0000000000.json
```

### Clean reset and post-reset startup

Use `-v` only when POC data may be discarded:

```bash
docker compose down -v --remove-orphans
make up
docker compose ps
```

Immediately after `make up`, services and applications may still be starting. Wait for databases,
Kafka Connect, and applications to become ready before running the validator:

```bash
docker compose ps
docker compose logs --tail=100 analytics-query-service
docker compose logs --tail=100 kafka-connect
docker compose logs --tail=100 connector-init

make register
make validate
make status
```

If `make validate` is run during the startup window and reports `Connection reset by peer`, an
application not ready, or an S3 sink not yet registered, wait and retry the checks; do not interpret
a startup race as evidence of a permanently broken platform. For example:

```bash
docker compose ps
curl -fsS http://localhost:8081/actuator/health
curl -fsS http://localhost:8083/connectors
make register
make validate
```

If `analytics-query-service` repeatedly exits or resets connections, inspect:

```bash
docker compose logs --tail=200 analytics-query-service
docker compose restart analytics-query-service
docker compose logs --tail=100 analytics-query-service
curl -fsS http://localhost:8081/actuator/health
```

### Step-by-step data-flow runbook

1. **Start the platform**
   - Comment: Kafka, databases, MinIO, applications, and Kafka Connect have their own startup roles.
   - Command: `make up`
   - Verify: `docker compose ps`

2. **Wait for and inspect Kafka Connect**
   - Comment: plugin loading and internal topic creation can take longer than application startup.
   - Command: `curl -fsS http://localhost:8083/ | jq`
   - Verify: `curl -fsS http://localhost:8083/connector-plugins | jq`

3. **Register connectors**
   - Comment: `connector-init` performs automatic first-start registration; `make register` is the repeatable manual path.
   - Command: `make register`
   - Verify: `curl -fsS http://localhost:8083/connectors | jq`

4. **Check every task**
   - Comment: a connector can be present but a task can be FAILED or RESTARTING.
   - Commands:
     ```bash
     curl -fsS http://localhost:8083/connectors/orders-db-source/status | jq
     curl -fsS http://localhost:8083/connectors/orders-to-analytics-jdbc-sink/status | jq
     curl -fsS http://localhost:8083/connectors/orders-to-s3-sink/status | jq
     ```

5. **Create and update an order**
   - Comment: database writes are the source of truth for this POC; CDC observes those writes.
   - Commands:
     ```bash
     curl -fsS -X POST http://localhost:8080/api/orders \
       -H "Content-Type: application/json" \
       -d '{"customerId":"cust-1","customerEmail":"a@b.com","totalAmount":99.99}' | jq
     curl -fsS -X PATCH http://localhost:8080/api/orders/1/status \
       -H "Content-Type: application/json" \
       -d '{"status":"COMPLETED"}' | jq
     ```

6. **Inspect Kafka**
   - Comment: the topic is derived from the Debezium source topic prefix and table name.
   - Commands:
     ```bash
     docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
       --bootstrap-server kafka:29092 --list | grep orders
     docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
       --bootstrap-server kafka:29092 \
       --topic orders-server.public.orders --from-beginning --max-messages 1
     ```

7. **Validate both sinks**
   - Comment: SQL and object storage are independent derived destinations and may differ briefly.
   - Commands:
     ```bash
     curl -fsS http://localhost:8081/api/analytics/orders-from-db | jq
     curl -fsS http://localhost:8081/api/analytics/orders-from-s3/keys | jq
     ```

8. **Inspect failures and dead-letter topics**
   - Comment: sink record and processing failures use tolerance plus a DLQ topic instead of silently failing the whole platform.
   - Commands:
     ```bash
     docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
       --bootstrap-server kafka:29092 --list | grep '\.dlq$'
     docker compose logs --tail=200 kafka-connect
     ```

9. **Pause, resume, restart, or reconfigure**
   - Comment: these operations are useful for controlled maintenance and configuration changes.
   - Commands:
     ```bash
     curl -fsS -X PUT http://localhost:8083/connectors/orders-db-source/pause
     curl -fsS -X PUT http://localhost:8083/connectors/orders-db-source/resume
     curl -fsS -X POST http://localhost:8083/connectors/orders-db-source/restart
     ```

10. **Clean and repeat**
    - Comment: use `make clean` only when POC data and local source/sink offsets may be discarded.
    - Command: `make clean && make up`

### Connector lifecycle and configuration changes

`make register` is intentionally non-destructive: it creates missing connectors but does not overwrite live
configuration. This prevents accidental changes during repeated startup. After reviewing a change in
`connectors/*.json`, apply the `config` object explicitly:

```bash
# Example for the JDBC sink; use a JSON-aware tool to extract the config object.
curl -fsS -X PUT \
  -H "Content-Type: application/json" \
  --data "$(python3 -c 'import json; print(json.dumps(json.load(open(\"connectors/jdbc-analytics-sink.json\"))[\"config\"]))')" \
  http://localhost:8083/connectors/orders-to-analytics-jdbc-sink/config | jq
curl -fsS -X POST \
  http://localhost:8083/connectors/orders-to-analytics-jdbc-sink/restart
```

### MinIO: where to find S3 sink files

Objects are **not** at the bucket root. In the MinIO console (http://localhost:9001):

1. Open bucket **orders-events**.
2. Open the **topics** folder.
3. Open **orders-server.public.orders**.
4. Open **partition=0** (or the partition folder).  
   The JSON files are here (e.g. `000000000000.json`).

If you see no objects:

- **Check S3 sink status:**  
  `curl -s http://localhost:8083/connectors/orders-to-s3-sink/status | jq`  
  Task should be **RUNNING**. If **FAILED**, fix the error in the trace, then update the connector config and restart.
- **Apply connector config changes** (after editing `connectors/s3-orders-sink.json`):  
  `curl -s -X PUT -H "Content-Type: application/json" -d "$(jq '.config' connectors/s3-orders-sink.json)" http://localhost:8083/connectors/orders-to-s3-sink/config`  
  then:  
  `curl -s -X POST http://localhost:8083/connectors/orders-to-s3-sink/restart`
- **Create at least one order** so the topic has messages; with `flush.size=1`, one record should produce one file.
- **List keys via analytics-query-service:**
  `curl -s http://localhost:8081/api/analytics/orders-from-s3/keys | jq`  
  If this returns keys, MinIO has data; use the same path in the console (e.g. `topics/orders-server.public.orders/partition=0/...`).

## Project Layout

- `order-management-service/` – Spring Boot order-domain reference API and JPA persistence
- `analytics-query-service/`  – Spring Boot read API for analytics-db and MinIO
- `kafka-connect/`        – Dockerfile for Connect with Debezium, JDBC, S3 plugins
- `connectors/`           – JSON configs for source and sink connectors
- `scripts/`              – DB init SQL and connector registration scripts
- `docker-compose.yml`    – All services (Kafka, Connect, DBs, MinIO, apps)

## GitHub publishing workflow

Run from the repository root:

```bash
cd /path/to/your/checkout

# Verify the working tree and current branch.
git status
git branch --show-current

# Synchronize remote-tracking state before committing/pushing.
git fetch origin

# Review and stage intended changes.
git diff
git add -A
git status

# Commit changes.
git commit -m "Improve Kafka Connect platform startup and operations"

# Push the current branch and set upstream tracking.
git push -u origin main
```

If `git push` rejects a non-fast-forward update, do not use `--force` on shared branches.
Fetch and integrate the remote branch first:

```bash
git fetch origin
git rebase origin/main
git push -u origin main
```

Resolve reported conflicts, run:

```bash
git add <resolved-files>
git rebase --continue
```

If GitHub authentication is not configured:

```bash
gh auth login
gh auth status
```

## Notes

- **PostgreSQL** for `orders-db` is started with `wal_level=logical` and a publication so Debezium can stream changes.
- **MinIO** is used as an S3-compatible store; the S3 sink uses `store.url=http://minio:9000` and the same bucket name.
- **analytics-db** `order_events.created_at` is TEXT so the JDBC sink can write Debezium’s ISO-8601 timestamp strings; use `created_at::timestamptz` in SQL for date filtering.
- If you already have `order_events` with `created_at` as `TIMESTAMP WITH TIME ZONE`, run:  
  `ALTER TABLE order_events ALTER COLUMN created_at TYPE TEXT;`  
  then restart the JDBC sink connector.
- For a **clean run**, use fresh volumes or `docker compose down -v` before `docker compose up -d --build`.
