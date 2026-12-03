# ADR-005: Modular Profiles, Metadata Governance, and Resource Budgeting

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
Running PostgreSQL, MinIO, Nessie, Spark, Trino, Kafka, Airflow, OpenMetadata, Prometheus, Grafana, FastAPI, React, and Superset together has a planning estimate of 12–16 GiB of Docker RAM. Separate profiles let small development machines exercise individual integrations.

## Decision
1. Organize `compose.yaml` into composable **Docker Compose profiles**:
   - `core`: PostgreSQL, MinIO (`storage`), Nessie, Spark Master, Spark Worker, Trino.
   - `streaming`: Kafka (KRaft) + Streaming runner.
   - `orchestration`: Airflow (webserver, scheduler, init) backed by PostgreSQL.
   - `governance`: OpenMetadata Server + OpenSearch + OpenMetadata ingestion/sync.
   - `monitoring`: Prometheus and Grafana with the application and engine metrics endpoints.
   - `application`: FastAPI management API + React/Vite frontend.
   - `bi`: Apache Superset + Valkey.
   - `full`: Convenience profile combining all services (requires >= 12 GiB Docker RAM).
2. Store governance entries, declared lineage, and quality results in the PostgreSQL platform database. The OpenMetadata adapter reads live Trino schemas, applies registry metadata and lineage, and publishes stored rule outcomes as native OpenMetadata quality history. The Airflow batch also runs a separate Great Expectations sample check.

## Consequences
- On the measured 5.8 GiB Docker VM, the core and console ran together and resource-intensive profiles were verified separately.
- The console reads live Nessie, Trino, Iceberg, and PostgreSQL state. OpenMetadata synchronization is enabled through its Airflow configuration.
