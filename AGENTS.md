# Stratum — Engineering & Agent Context (`AGENTS.md`)

## Project Overview
Stratum is a production-grade, 100% open-source, locally self-hostable Distributed Lakehouse Platform built on Apache Iceberg, Project Nessie, MinIO-compatible S3 storage, Apache Spark, Apache Kafka (KRaft), Apache Trino, Apache Airflow, dbt Core (`dbt-trino`), Great Expectations, OpenMetadata, FastAPI, React/TypeScript, Apache Superset, Prometheus, and Grafana.

## Architecture Decisions
- **ADR-001:** Apache Iceberg 1.7.1 + Project Nessie 0.102.5 (catalog-level Git branches/tags distinct from table-level snapshots).
- **ADR-002:** `ghcr.io/coollabsio/minio` multi-arch MinIO Community S3 storage (because upstream `minio/minio` Docker Hub images were removed/archived; S3 config abstracted for drop-in RustFS swap).
- **ADR-003:** Apache Spark 3.5.5 Standalone (pre-baked Iceberg/Nessie/Hadoop-AWS/Kafka JARs) + Apache Trino 468 sharing S3 + Nessie zero-copy tables.
- **ADR-004:** Apache Kafka 3.9.0 KRaft mode + Spark Structured Streaming checkpointing + idempotent `MERGE INTO` writes (at-least-once delivery with idempotent effectively-once Iceberg state).
- **ADR-006:** Python 3.11 and Java 17 for Spark, ARM64 Iceberg row-reader default, and Valkey for the Superset cache.
- **ADR-005:** Composable Docker Compose profiles (`core`, `streaming`, `orchestration`, `governance`, `monitoring`, `application`, `bi`, `full`) + PostgreSQL platform metadata/lineage store with OpenMetadata sync adapter.

## Repository Conventions
- Keep business logic inside modular Python packages (`ingestion/`, `processing/`, `quality/`, `governance/`, `backend/`); Airflow DAGs (`orchestration/dags/`) are thin orchestrators.
- All configuration comes from environment variables / `.env` (never hardcode secrets or absolute host paths).
- Every connector implements `ingestion.connectors.base.BaseConnector`.
- All API endpoints use Pydantic schemas, centralized error handling, structured JSON logging with `run_id`/`correlation_id`, and backend RBAC enforcement.
- Never fabricate metrics, test results, or benchmarks; document measured numbers only.

## Common Commands
```bash
cp .env.example .env
make up-core              # Start core profile (Postgres, MinIO, Nessie, Spark, Trino)
make smoke-core           # Verify Spark + Iceberg + Nessie + MinIO + Trino interoperability
make test-unit            # Run unit tests
make up-app               # Start core + application (FastAPI + React UI)
```

## Phase Progress Tracker
- [x] Environment audit & multi-arch image manifest verification
- [x] Directory layout, ADRs (`ADR-001`..`ADR-005`), Architecture overview
- [x] Phase 1: Core Docker Compose and the real Spark/Iceberg/Nessie/MinIO/Trino smoke test on ARM64
- [x] Phase 2: Batch connectors and the Bronze/Silver/Gold pipeline, including clean install, replay, and Trino reconciliation
- [x] Phase 3: Iceberg history, schema and partition evolution, concurrent appends, compaction, Nessie promotion, snapshot retention, and reference-aware cleanup
- [x] Phase 4: Kafka KRaft and Spark Structured Streaming with checkpoint restart, replay, and late-event verification
- [x] Phase 5: LocalExecutor DAG execution, Great Expectations task, and dbt-trino incremental models
- [x] Phase 6: SQL and Great Expectations quality gates, OpenMetadata schemas, lineage and native quality history, and local API roles
- [x] Phase 7: FastAPI and the React/TypeScript console through live browser and API acceptance checks
- [x] Phase 8: Live Prometheus scrapes, provisioned Grafana dashboard, and Superset charts against Gold
- [x] Phase 9: Verified worker and object-storage restarts, active-write Spark and Kafka recovery, fresh-volume restore, the 100,000-row worker and refresh comparisons, and exact batch replay through two million trips. The extended ten-million-trip trial exhausted Spark executor heap during the Gold write.
- [x] Phase 10: Clean ARM64 setup, native AMD64 CI, simultaneous full-profile operation, and the shared TLS deployment are verified.

See [verification results](docs/verification.md) for evidence and [acceptance roadmap](docs/roadmap.md) for the remaining requirements.
