# Stratum — Engineering & Agent Context (`AGENTS.md`)

## Project Overview
Stratum is a production-grade, 100% open-source, locally self-hostable Distributed Lakehouse Platform built on Apache Iceberg, Project Nessie, MinIO-compatible S3 storage, Apache Spark, Apache Kafka (KRaft), Apache Trino, Apache Airflow, dbt Core (`dbt-trino`), Great Expectations, OpenMetadata, FastAPI, React/TypeScript, Apache Superset, Prometheus, and Grafana.

## Architecture Decisions
- **ADR-001:** Apache Iceberg 1.7.1 + Project Nessie 0.102.5 (catalog-level Git branches/tags distinct from table-level snapshots).
- **ADR-002:** `ghcr.io/coollabsio/minio` multi-arch MinIO Community S3 storage (because upstream `minio/minio` Docker Hub images were removed/archived; S3 config abstracted for drop-in RustFS swap).
- **ADR-003:** Apache Spark 3.5.5 Standalone (pre-baked Iceberg/Nessie/Hadoop-AWS/Kafka JARs) + Apache Trino 468 sharing S3 + Nessie zero-copy tables.
- **ADR-004:** Apache Kafka 3.9.0 KRaft mode + Spark Structured Streaming checkpointing + idempotent `MERGE INTO` writes (at-least-once delivery with idempotent effectively-once Iceberg state).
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
- [ ] Phase 1: Core Docker Compose stack & Spark/Iceberg/Nessie/MinIO/Trino smoke test
- [ ] Phase 2: Batch Ingestion Framework & Bronze/Silver/Gold Medallion pipelines
- [ ] Phase 3: Advanced Iceberg (Time travel, Evolution, MERGE, OCC, Maintenance, Nessie branching)
- [ ] Phase 4: Kafka KRaft + Spark Structured Streaming
- [ ] Phase 5: Airflow DAGs & dbt-trino models
- [ ] Phase 6: Great Expectations Quality Gates & OpenMetadata Governance + RBAC
- [ ] Phase 7: FastAPI Backend & React/TypeScript Management Console
- [ ] Phase 8: Prometheus, Grafana & Apache Superset BI
- [ ] Phase 9: Fault-Injection Suite & Reproducible Benchmarks
- [ ] Phase 10: Final Documentation, Kubernetes Manifests, & Full Acceptance Verification
