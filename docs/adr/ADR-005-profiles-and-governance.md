# ADR-005: Modular Profiles, Metadata Governance, and Resource Budgeting

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
Running PostgreSQL, MinIO, Nessie, Spark (master + workers), Trino, Kafka, Airflow, OpenMetadata (with OpenSearch), Prometheus, Grafana, FastAPI, React, and Superset simultaneously requires 12–16 GiB of container RAM. Many developer laptops (including 16 GiB Apple Silicon Macs with default 6 GiB Docker VM allocation) cannot run all services simultaneously without OOM kills.

## Decision
1. Organize `compose.yaml` into composable **Docker Compose profiles**:
   - `core`: PostgreSQL, MinIO (`storage`), Nessie, Spark Master, Spark Worker, Trino.
   - `streaming`: Kafka (KRaft) + Streaming runner.
   - `orchestration`: Airflow (webserver, scheduler, init) backed by PostgreSQL.
   - `governance`: OpenMetadata Server + OpenSearch + OpenMetadata ingestion/sync.
   - `monitoring`: Prometheus + Grafana + exporters.
   - `application`: FastAPI management API + React/Vite frontend.
   - `bi`: Apache Superset + Valkey.
   - `full`: Convenience profile combining all services (requires >= 12 GiB Docker RAM).
2. Implement a **lightweight PostgreSQL-backed governance & lineage store** inside the FastAPI platform database synchronized with Nessie/Iceberg/Trino/Airflow/dbt metadata, and pair it with an **OpenMetadata sync adapter** (`governance/openmetadata_sync.py`) that pushes schemas, ownership, tags, lineage edges, and Great Expectations quality metrics to OpenMetadata when the `governance` profile is active.

## Consequences
- Developers on 6–8 GiB Docker VMs can run `core + streaming + orchestration + application + monitoring` reliably.
- Developers with 12–16+ GiB Docker RAM can run the entire `full` profile including OpenMetadata + OpenSearch + Superset.
- Platform UI (Data Explorer, Lineage, Data Quality) works cleanly in both lightweight and full modes without mocked data—querying live Nessie/Trino/Iceberg/PostgreSQL state and syncing to OpenMetadata when enabled.
