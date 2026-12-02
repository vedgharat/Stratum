# ADR-001: Lakehouse Table Format & Versioned Catalog (Apache Iceberg + Project Nessie)

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
The platform requires ACID transactions, snapshot isolation, time travel, schema/partition evolution, row-level mutations (`MERGE`, `UPDATE`, `DELETE`), and concurrent multi-engine access (Apache Spark and Apache Trino) over S3-compatible object storage without duplicating datasets. It also requires isolated branching/tagging workflows for safe data engineering promotion.

## Decision
Use **Apache Iceberg 1.7.1** (`iceberg-spark-runtime-3.5_2.12:1.7.1`) as the open table format and **Project Nessie 0.102.5** (`ghcr.io/projectnessie/nessie:0.102.5`) as the versioned catalog using Nessie's PostgreSQL/RocksDB-backed persistent store (configured with `IN_MEMORY` only for ephemeral unit tests, and persistent RocksDB volume or JDBC backend in Docker Compose).

## Catalog-Level Versioning vs. Iceberg Table Snapshot Semantics
- **Iceberg Table Snapshots** are per-table immutable states (`snapshot_id`) tracking data files and manifest lists at a point in time. Time travel (`VERSION AS OF` / `TIMESTAMP AS OF`) and `rollback_to_snapshot` operate independently on a single table.
- **Nessie Catalog Refs (Branches & Tags)** provide atomic, multi-table Git-like references (`main`, `etl/daily-load`, `release-v1`) over table metadata pointers. Changes committed on a branch are completely isolated from `main` until merged/promoted, enabling multi-table validation before production visibility.

## Consequences
- Spark 3.5.5 uses `NessieCatalog` + `NessieSparkSessionExtensions` + `IcebergSparkSessionExtensions`.
- Trino 468 uses the native `iceberg` connector with `iceberg.catalog.type=nessie` and `fs.native-s3.enabled=true`.
- Both engines share the exact same S3 warehouse (`s3://lakehouse/warehouse`) and Nessie v2/v1 endpoints with zero data duplication.
- **Limitation:** Trino Iceberg Nessie catalog reads/writes against the configured default branch (`main`) or branch-specific session catalog configs; multi-branch DDL/merge operations (`CREATE BRANCH`, `MERGE BRANCH`) are executed via Spark SQL Nessie extensions or Nessie REST API v2.
