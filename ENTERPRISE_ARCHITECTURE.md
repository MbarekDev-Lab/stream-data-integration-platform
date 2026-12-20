# Enterprise Data Integration Streaming Platform

## 1. Executive summary

The Enterprise Data Integration Streaming Platform is intended to provide governed, reliable movement of data from operational systems to analytical and archival destinations. The current implementation is an order-domain reference flow:

`Order Service -> PostgreSQL -> Debezium -> Kafka -> JDBC Sink + S3 Sink -> Analytics PostgreSQL / object storage`

The checked-in Docker Compose environment is a learning POC, not a production platform. The product identity and Java namespaces are now platform-oriented, but the APIs, schemas, and connector configurations are still order-specific. Enterprise value will come from standardized connectors, replayable contracts, decoupled consumers, schema governance, operational controls, and auditable delivery.

## 2. Platform identity and naming conventions

The selected product name is **Enterprise Data Integration Streaming Platform**.

- Repository slug: `enterprise-data-integration-streaming-platform`.
- Java namespace: `com.enterprise.dataintegration`.
- Service modules describe application responsibilities: `order-management-service` is the order-domain source reference, and `analytics-query-service` serves the derived read model.
- Keep domain models and topic/table names explicit; do not imply that the current order example already supports arbitrary domains.

The name does not imply that Kafka Connect is the only integration mechanism. It is the managed integration runtime used by this reference implementation.

## 3. Problem statement

The platform addresses:

- Tight coupling between operational and analytical systems.
- Repeated point-to-point extraction jobs.
- Limited auditability and replay.
- Duplicate integration code.
- Inconsistent handling of database, object-storage, and SaaS destinations.
- Slow onboarding of new consumers and downstream stores.

The architecture should solve data movement, not become the sole source of business truth. The orders database remains the operational system of record; Kafka and downstream stores are derived copies or integration products.

## 4. Current POC architecture

```text
                      +-------------------+
                      | order-management |
                      |  REST / JPA       |
                      +---------+---------+
                                |
                                v
                      +-------------------+
                      | orders-db         |
                      | PostgreSQL + WAL  |
                      +---------+---------+
                                | logical replication
                                v
                      +-------------------+
                      | Debezium source   |
                      +---------+---------+
                                |
                                v
                      +-------------------+
                      | Kafka             |
                      | orders-server...  |
                      +----+----------+---+
                           |          |
                      JDBC sink    S3 sink
                           |          |
                           v          v
                  analytics-db    MinIO
                           |          |
                           +----+-----+
                                v
                      +-------------------+
                      | analytics-query  |
                      | SQL / S3 APIs     |
                      +-------------------+
```

### Data responsibilities

| Component | Responsibility |
|---|---|
| order-management-service | Validates and exposes order operations; writes the operational database |
| orders-db | Operational order data and Debezium logical-replication source |
| Debezium source | Emits database changes to Kafka |
| Kafka | Durable, replayable integration/event transport |
| JDBC sink | Projects order changes into the analytics relational model |
| S3 sink | Archives order change records in object storage |
| analytics-db | Query-optimized replicated relational view |
| analytics-query-service | Demonstrates SQL and object-store read APIs |

## 5. Kafka Connect concepts demonstrated

- Source and sink connectors.
- Distributed worker lifecycle and REST administration.
- Internal Kafka topics for configuration, offsets, and status.
- Converters and schemas.
- Connector tasks and task parallelism.
- Source-offset management and sink delivery semantics.
- Transforms for adapting records.
- Dead Letter Queues (DLQ) for failed sink records.
- JDBC upsert mapping and primary-key configuration.
- Object-storage partitioning and file/flush strategies.
- Externalizing infrastructure from application business logic.

## 6. Third-party components and ownership

| Third party | Role | Enterprise concern |
|---|---|---|
| Apache Kafka | Event transport and replay | Multi-broker availability, ACLs, encryption, retention, quotas |
| Kafka Connect | Managed integration runtime | Worker availability, plugin supply chain, isolation, capacity |
| Debezium | Database CDC | Slot health, publication scope, snapshot policy, credentials |
| Confluent JDBC sink | Relational projection | Schema mapping, upsert semantics, dead-letter handling |
| Confluent S3 sink | Object archive | Credentials, path layout, compaction, lifecycle, encryption |
| PostgreSQL | Operational and analytics data | Backup/restore, HA, replication, least privilege, migration |
| MinIO/S3 | Object storage | Bucket policy, encryption, retention, lifecycle, immutability |
| Spring Boot | Business and analytics applications | API security, health, limits, tracing, dependency lifecycle |

External licenses and plugin compatibility must be recorded before production use. The POC image/build setup is not a security-approved supply chain.

## 7. Enterprise target architecture

An enterprise deployment should introduce the following planes:

```text
Operational domains -> CDC/ingestion plane -> Kafka data platform
                                      |
                         +------------+------------+
                         |                         |
                  governed data products     object/archive
                         |                         |
                  analytics/serving          lake/warehouse
                         |
                 APIs/applications
```

Supporting cross-cutting control planes:

- Identity and access management.
- Schema registry and compatibility policy.
- Secrets management.
- Certificate and encryption management.
- Observability, tracing, and audit.
- Connector/plugin governance.
- Data quality and catalog.
- Backup, disaster recovery, and capacity management.
- CI/CD and promotion across environments.

Kafka Connect should be one integration method, not the universal default. Prefer a connector when the source/destination already has a supported, governed connector and integration rules are declarative. Prefer application code when business logic, validation, orchestration, or non-idempotent workflows dominate.

## 8. Production gaps in the POC

The POC should not be considered enterprise-ready until at least these areas are addressed:

1. **Availability:** single-node Kafka and Kafka Connect; no quorum or worker redundancy.
2. **Security:** plaintext listeners, static credentials, and no TLS or ACL design.
3. **Schema:** no registry or compatibility policy.
4. **Delivery:** connector failure, retry, DLQ, and exactly-once semantics are not governed.
5. **Operations:** limited metrics, alerts, dashboards, traces, and audit records.
6. **Data quality:** no contract tests or reconciliation/correctness checks.
7. **Lifecycle:** POC Docker Compose volumes and runtime data are unsuitable for production.
8. **Secrets:** credentials are embedded in Compose and connector configuration.
9. **Supply chain:** plugin provenance and image pinning need governance.
10. **Configuration:** no environment promotion or policy-as-code workflow.
11. **Recovery:** no explicit RPO/RTO or restore exercises.
12. **Database CDC:** publication/slot monitoring, snapshot and ownership rules need an operating model.

## 9. Recommended target components

For a production-like reference deployment:

- Managed or independently operated multi-broker Kafka cluster.
- Kafka Connect distributed mode across multiple workers.
- Separate worker groups for source and sink workloads when blast-radius isolation is valuable.
- Confluent/Apicurio-compatible schema registry or equivalent governance.
- Central secrets manager.
- TLS and mutual trust, with Kafka ACLs and least-privilege service identities.
- Monitoring for Kafka, Connect, connectors/tasks, PostgreSQL replication, lag, and sinks.
- Centralized logs and distributed traces.
- DLQ topics with ownership and replay tooling.
- Infrastructure as code and Helm/Kubernetes if cloud-native deployment is required.
- Backup/restore validation and connector offset-recovery procedures.

### Selected deployment direction and provisional planning profile

The initial target is **self-managed Kafka and Kafka Connect on Kubernetes**. Strimzi is the
provisional operator choice for Kafka, Connect clusters, and declarative connector lifecycle.
This is an architectural direction, not a deployed Kubernetes implementation.

Until workload and service objectives are supplied, use this planning profile for design and
capacity exercises only:

| Dimension | Provisional assumption |
|---|---|
| Throughput | 100 events/second sustained; 1,000 events/second short bursts |
| Record size | 10 KiB average |
| Kafka retention | 7 days for the initial integration topics |
| Availability objective | 99.9% monthly for the streaming plane |
| Recovery point objective | At most 5 minutes of acknowledged data loss |
| Recovery time objective | Restore service within 1 hour |

At that event rate and record size, seven days is roughly 605 GB of uncompressed payload before
replication, indexes, protocol overhead, and operational headroom; replication factor 3 makes the
payload-only storage floor roughly 1.8 TB. Compression and actual record distributions must be
measured before selecting broker/PVC sizes. These values are not approved SLOs or capacity
commitments.

The production topology should use at least three Kafka brokers and three KRaft controllers,
spread across failure zones with persistent storage; Connect should run in distributed mode with
multiple workers. Source/CDC and sink workloads should be isolated into separate Connect worker
groups when the operational model permits. Orders PostgreSQL should be an HA external database (or
an approved database operator) with monitored WAL and replication-slot limits. MinIO in Compose is
for local development only; production object storage must use the organization's supported,
durable storage service. TLS, Kafka ACLs, managed secrets, backup/restore drills, and connector
offset recovery are prerequisites before production traffic.

## 10. Data contract and topic design

The POC should evolve toward an explicit contract, for example:

- **Key:** order ID or stable business key.
- **Value:** versioned order event.
- **Event types:** `OrderCreated`, `OrderStatusChanged`, `OrderCancelled`.
- **Metadata:** event ID, occurred-at, produced-at, source, schema version, correlation ID.

Topic naming and partitioning must be owned policies, not connector defaults alone. Partitioning should support ordered processing for an order while balancing throughput. Consumers must not depend on Debezium’s envelope or database-column naming if a stable domain contract is required.

## 11. Reliability and semantics

Kafka delivery semantics are not equivalent to end-to-end exactly-once guarantees. The platform should document:

- Source offset and database snapshot behavior.
- Sink duplicate and replay behavior.
- Idempotency keys for consumers.
- Retry and backoff policy.
- DLQ content and ownership.
- End-to-end reconciliation.
- RPO/RTO for Kafka, databases, and object storage.

Downstream writes should be idempotent where practical.

## 12. Security and data governance

At minimum:

- Separate identities for applications, source connectors, sink connectors, and operators.
- Read-only and write-only grants appropriate to each destination.
- Encryption in transit and at rest.
- Secret injection rather than stored plaintext.
- PII classification and masking/redaction rules.
- Data-retention and legal-hold policies.
- Audit logs for connector changes and privileged access.
- Network segmentation for operational and integration planes.

## 13. Observability

Required signals:

- Consumer lag and source/sink task status.
- Connector restarts and task failures.
- Debezium replication-slot lag and WAL growth.
- PostgreSQL health, locks, saturation, and storage.
- Kafka broker/controller health and under-replicated partitions.
- S3 sink write failures and object counts.
- JDBC sink row throughput and error counts.
- End-to-end event latency.
- Reconciliation differences between source and derived stores.

Alerts should include severity, owner, runbook, and business impact.

## 14. Implementation roadmap

### Phase 1 — Platform foundation

- Establish platform-oriented project, module, Java package, and artifact names while preserving the reference flow. (Completed in the current change.)
- Keep connector registration idempotent and retain repeatable startup/health checks.
- Add bounded order listing, reject invalid pagination/status requests, and include controller tests in the container build.
- Keep the object-storage bucket private rather than granting anonymous download access.
- Do not include failed record payloads in connector error logs; DLQ records still require access controls and retention policy.
- Pin reviewed plugin and image versions.
- Add status/DLQ diagnostics.
- Validate the renamed modules and container build.

### Phase 2 — Multi-domain contracts and correctness

- Separate shared platform conventions from the order-domain reference application.
- Define versioned, domain-owned data contracts and schema compatibility rules.
- Prove onboarding with a second domain without cloning order-specific application code.
- Specify update/delete semantics, replay, idempotency, retry, DLQ ownership, and source-to-sink reconciliation.

### Phase 3 — Production-like reference

- Implement the selected Strimzi/Kubernetes reference using the provisional capacity profile, then validate it in a representative cluster.
- Replace static Compose credentials with environment/secret abstraction.
- Add schema registry and contract tests.
- Introduce TLS, ACL/RBAC, and least privilege.
- Deploy Kafka Connect workers in distributed mode.
- Add metrics, dashboards, logs, traces, and alert runbooks.
- Add source/sink reconciliation.

### Phase 4 — Enterprise platform

- CI/CD for connectors and schemas.
- Multi-environment promotion.
- Data catalog and ownership.
- Multi-region/disaster recovery.
- Capacity and cost controls.
- Platform self-service and policy guardrails.
- Deploy redundant Kafka brokers and Kafka Connect workers, then exercise backup/restore and recovery against defined SLOs.

## 15. Kafka Connect suitability

Use Kafka Connect when integration is primarily connector-driven and benefits from the managed worker, task, offset, and configuration model. Kafka Connect is a strong fit for:

- Database CDC.
- JDBC/warehouse/object-storage sinks.
- Supported SaaS connectors.
- Log and legacy-system ingestion.
- Standardized fan-out from Kafka to governed destinations.

Consider application code or stream processing instead when:

- Complex domain rules determine output.
- Transactional workflows span multiple systems.
- Stateful business-time processing is required.
- A connector cannot meet the required semantics or latency.
- Custom protocol/error handling dominates the integration.

## 16. POC audit status

The current hardening increment adds deterministic bounded order listing, rejects invalid paging and blank status updates, executes controller tests as part of both Docker image builds, and configures the MinIO orders bucket as private. Validation completed: 3 order-management-service tests and 2 analytics-query-service tests passed; the Compose model and smoke validator passed; one created order was observed in both analytics PostgreSQL and MinIO; anonymous object retrieval returned HTTP 403. The validation stack was stopped without deleting its volumes.

These are functional and smoke checks, not a production-readiness certification. Compose still runs a single Kafka broker and Connect worker with plaintext listeners, static credentials, and replication factor 1. No load, failover, backup/restore, schema evolution, security penetration, or disaster-recovery test has been performed.

## 17. Study guide

For each lecture or lab:

1. Explain the business problem and system of record.
2. Trace one order from REST to operational PostgreSQL.
3. Explain WAL/logical replication and Debezium.
4. Inspect the source record, envelope, topic, key, and offset.
5. Explain Kafka Connect worker, task, converter, and internal topic roles.
6. Trace both sink paths and their failure modes.
7. Compare SQL and object-storage derived views.
8. Discuss schema evolution and compatibility.
9. Identify security boundaries and secrets.
10. Add observability and reconciliation.
11. Decide what belongs in connectors versus application code.
12. Redesign the POC for enterprise scale and availability.
