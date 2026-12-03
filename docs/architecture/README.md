# Stratum — Distributed Lakehouse Platform Architecture

## 1. Overview
Stratum is an open-source, locally self-hostable Distributed Lakehouse Platform implementing the **Medallion Architecture (Bronze -> Silver -> Gold)** over **Apache Iceberg**, **Project Nessie**, **MinIO (S3-compatible object storage)**, **Apache Spark**, **Apache Kafka (KRaft)**, **Apache Trino**, **Apache Airflow**, **dbt Core**, **Great Expectations**, **OpenMetadata**, **FastAPI**, **React/TypeScript**, **Apache Superset**, **Prometheus**, and **Grafana**.

```mermaid
flowchart LR
  subgraph Sources["Data Sources & Generators"]
    TLC["NYC TLC Parquet"]
    WX["Weather & Taxi Zones"]
    GEN["Synthetic Event Generator"]
    API["REST / PostgreSQL / CSV / JSON"]
    LAND["NDJSON landing and quarantine"]
  end

  subgraph Streaming["Streaming Layer"]
    KAF["Apache Kafka (KRaft)"]
    SS["Spark Structured Streaming"]
  end

  subgraph Storage["Lakehouse Storage & Catalog"]
    S3["MinIO S3 Storage"]
    NES["Project Nessie Catalog (Git-like Refs)"]
    ICE["Apache Iceberg Tables (Bronze / Silver / Gold)"]
  end

  subgraph Compute["Compute & SQL"]
    SPK["Apache Spark Standalone Cluster"]
    TRN["Apache Trino SQL Engine"]
    DBT["dbt Core (dbt-trino)"]
  end

  subgraph Control["Orchestration, Quality & Governance"]
    AIR["Apache Airflow"]
    GX["Great Expectations"]
    OM["OpenMetadata + Platform Registry"]
  end

  subgraph App["Application, BI & Monitoring"]
    FAST["FastAPI Management API + RBAC"]
    UI["React + TypeScript Console"]
    SUP["Apache Superset"]
    PROM["Prometheus + Grafana"]
  end

  TLC --> SPK
  WX --> SPK
  GEN --> KAF
  API --> LAND
  LAND --> S3
  KAF --> SS
  SS --> ICE
  SPK --> ICE
  ICE --> S3
  ICE <--> NES
  TRN <--> NES
  TRN --> S3
  DBT --> TRN
  AIR --> SPK
  AIR --> DBT
  AIR --> GX
  AIR --> OM
  FAST --> TRN
  FAST --> NES
  FAST --> AIR
  FAST --> OM
  UI --> FAST
  SUP --> TRN
  PROM --> FAST
  PROM --> TRN
  PROM --> SS
```

### Data contracts

Iceberg keys below are enforced by the corresponding ingestion or transformation. Source code defines the full column types and table properties.

| Iceberg table | Row identity or grain | Partitioning and contents |
| --- | --- | --- |
| `bronze.taxi_trips_raw` | `event_id` | Pickup day. Raw trip JSON, source and schema version, ingestion run and timestamp, typed TLC fields. |
| `bronze.taxi_trips_stream` | `source_system`, `event_id` | Pickup day. Taxi events with Kafka topic, partition, offset, payload, and watermark eligibility. |
| `quarantine.records`, `quarantine.taxi_trips_stream` | `quarantine_id` | Quarantine day. Error reason and original payload. Streaming quarantine also preserves Kafka coordinates and raw bytes. |
| `silver.taxi_trips_clean` | `event_id` | UTC pickup day. Normalized timestamps, trip and financial measures, geographies, weather, and validation flags. |
| `silver.dim_taxi_zones_scd2` | `zone_sk` | Zone attributes with effective interval and current-version flag. |
| `gold.fact_trips` | `event_id` | UTC pickup day and 16 pickup-location buckets. Trip facts, measures, location and payment keys, and weather. |
| `gold.dim_zone`, `gold.dim_payment_method` | `location_id`, `payment_type` respectively | Zone and payment labels for joins. |
| `gold.agg_hourly_demand`, `gold.agg_daily_revenue` | Hourly demand groups and daily payment and airport groups | Trip counts and revenue for the console and BI. |
| `gold.stream_window_metrics` | Five-minute window and pickup zone | Window start day. Observed trip count, revenue, fare, and distance. |

Spark table definitions are in the [Bronze job](../../processing/bronze/ingest_bronze.py), [Silver job](../../processing/silver/transform_silver.py), [Gold job](../../processing/gold/build_gold.py), and [stream processor](../../ingestion/streaming/stream_processor.py). View a deployed table with `SHOW CREATE TABLE nessie.gold.fact_trips` in Trino.

PostgreSQL hosts separate databases for the catalog, Airflow, OpenMetadata, and Superset. The Stratum platform database stores connector checkpoints and ingestion history, quality runs and rule outcomes, the governance registry, and console sessions, roles, query history, and audit entries. See the [platform DDL](../../backend/schema.sql), [connector state](../../ingestion/connectors/checkpoint.py), [quality history](../../quality/validator.py), and [registry](../../governance/catalog_registry.py).

## 2. Verified Dependency & Service Version Matrix

The table records the versions selected for local deployment. The optional service image manifests were checked for ARM64 and AMD64. See the verification record for runtime coverage.

| Component | Image / Package | Pinned Version | License | Profile |
| :--- | :--- | :--- | :--- | :--- |
| Object Storage | `ghcr.io/coollabsio/minio` | `RELEASE.2025-10-15T17-29-55Z` with manifest digest | AGPL-3.0 (see ADR-002) | `core` |
| Versioned Catalog | `ghcr.io/projectnessie/nessie` | `0.102.5` | Apache-2.0 | `core` |
| Distributed Compute | `apache/spark` | `3.5.5-python3` distribution, Python 3.11.14 and Temurin 17.0.17 runtime | Apache-2.0 | `core` |
| Iceberg Spark Runtime | `org.apache.iceberg:iceberg-spark-runtime-3.5_2.12` | `1.7.1` | Apache-2.0 | `core` |
| Nessie Spark Extensions | `org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12` | `0.102.5` | Apache-2.0 | `core` |
| Reference-aware GC | `ghcr.io/projectnessie/nessie-gc` | `0.102.5` with manifest digest | Apache-2.0 | One-off maintenance |
| SQL Query Engine | `trinodb/trino` | `468` | Apache-2.0 | `core` |
| App & Orchestration DB | `postgres` | `16.16-alpine` | PostgreSQL | `core` |
| Event Streaming | `apache/kafka` (KRaft mode) | `3.9.0` | Apache-2.0 | `streaming` |
| Orchestration | `apache/airflow` | `2.10.5-python3.11` | Apache-2.0 | `orchestration` |
| Analytical Modeling | `dbt-core` + `dbt-trino` | `1.9.8` + `1.9.3` | Apache-2.0 | `orchestration` |
| Data Quality | `great-expectations` | `1.3.8` | Apache-2.0 | `orchestration` / `application` |
| Governance & Lineage | `docker.getcollate.io/openmetadata/server` + `opensearch` | `1.6.5` / `2.17.1` | Apache-2.0 | `governance` |
| Metrics & Dashboards | `prom/prometheus` + `grafana/grafana` | `v3.2.1` / `11.5.2` | Apache-2.0 / AGPL-3.0 | `monitoring` |
| Platform API | Python `3.11` + `fastapi` | `0.115.12` | MIT | `application` |
| Management Console | React `19` + TypeScript + Vite + Tailwind | React `19.3.0`, Vite `8.2.2` | MIT | `application` |
| Business Intelligence | `apache/superset` + `valkey/valkey` | `4.1.2` / `8.0.2-alpine` | Apache-2.0 / BSD-3-Clause | `bi` |

## 3. Estimated Local Resource Requirements

| Deployment Profile Combination | Containers | Recommended Docker RAM | Recommended CPUs |
| :--- | :--- | :--- | :--- |
| `core` | Postgres, MinIO, Nessie, Spark Master, Spark Worker, Trino | 5–6 GiB | 2–4 cores |
| `core` + `streaming` + `application` | + Kafka, Streaming runner, FastAPI, Frontend | 5.5 GiB | 4 cores |
| `core` + `streaming` + `orchestration` + `application` + `monitoring` | + Airflow, Prometheus, Grafana | 8.0 GiB | 4–6 cores |
| `full` (adds `governance` OpenMetadata+OpenSearch & `bi` Superset) | All services | 12.0–16.0 GiB | 6–8 cores |

> [!NOTE]
> The ARM64 verification VM reported 4 vCPUs and 5.8 GiB of memory. Optional profiles can be exercised separately. Allow 12–16 GiB for the combined stack. These values are planning estimates.

## 4. Implementation Roadmap

1. **Phase 1 — Architecture & Infrastructure:** Repo layout, ADRs, Docker Compose profiles, custom Spark image with Iceberg/Nessie/S3A/Kafka JARs, Trino Nessie catalog config, S3 bucket bootstrap, Spark <-> Iceberg <-> Nessie <-> MinIO <-> Trino interoperability smoke test.
2. **Phase 2 — Batch Lakehouse:** Pluggable ingestion framework (CSV, JSON, Parquet, REST, PostgreSQL, synthetic generator), NYC TLC + weather + zone lookup datasets, Bronze/Silver/Gold Spark jobs, Trino query verification.
3. **Phase 3 — Advanced Iceberg:** Time travel, snapshot rollback, schema evolution, partition evolution, row-level `MERGE`/`UPDATE`/`DELETE`, concurrent writes (OCC), compaction, manifest rewrite, snapshot expiration, orphan cleanup, Nessie branch/tag promotion workflow.
4. **Phase 4 — Streaming:** Kafka KRaft topics, deterministic real-time taxi trip producer (with duplicates, malformed payloads, late events, schema drift), Spark Structured Streaming with checkpoints, watermarks, windowed aggregations, quarantine sink, recovery verification.
5. **Phase 5 — Orchestration & Modeling:** Airflow DAGs delegating to modular Python packages, parameterized backfills, dbt-trino Gold star schema and incremental models.
6. **Phase 6 — Quality & Governance:** Great Expectations suites, freshness/volume/drift/reconciliation gates (`WARN`, `QUARANTINE`, `BLOCK`), PostgreSQL metadata/lineage registry + OpenMetadata sync adapter, RBAC enforcement.
7. **Phase 7 — Platform Application:** FastAPI backend (auth, RBAC, Trino SQL runner, Nessie/Iceberg explorer, quality, lineage, Airflow control, maintenance, metrics, audit logs) + React/TypeScript management console.
8. **Phase 8 — Observability & BI:** Prometheus metrics, Grafana dashboards & alert rules, Apache Superset Trino connection and analytical dashboards.
9. **Phase 9 — Reliability & Performance:** Reproducible fault-injection suite and multi-scale benchmark suite (`100k`, `1M`, `10M` configurable) comparing single vs multi-worker Spark, pruning, compression, compaction, and incremental vs full refresh.
10. **Phase 10 — Finalization:** Full test verification, clean install check, documentation polish, screenshots, and Kubernetes optional manifests.
