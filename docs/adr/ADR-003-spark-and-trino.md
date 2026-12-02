# ADR-003: Distributed Processing & SQL Engines (Spark Standalone + Trino)

- **Status:** Accepted
- **Date:** 2026-12-02

## Context
The lakehouse requires distributed batch and streaming ETL (PySpark + Structured Streaming) alongside low-latency interactive SQL analytics (Trino) on local ARM64 and AMD64 hardware without Kubernetes.

## Decision
- **Apache Spark 3.5.5** (`apache/spark:3.5.5-python3` extended with pre-baked Iceberg 1.7.1, Nessie 0.102.5, Hadoop-AWS 3.3.4, Kafka 3.5.x SQL connector JARs, and Python packages) deployed in **Spark Standalone** mode (`spark-master` + scalable `spark-worker` replicas). Pre-baking Maven JARs into the image eliminates runtime Maven Central download failures and cuts job startup time dramatically.
- **Apache Trino 468** (`trinodb/trino:468`) configured as a combined coordinator/worker for local profiles, exposing HTTP `:8080` with query memory/timeout limits, read-only `analyst` session/role enforcement, and native S3 + Nessie Iceberg catalog support.

## Consequences
- `docker compose --profile core up -d --scale spark-worker=2` scales Spark workers horizontally.
- Pre-baked Spark JARs guarantee offline/airgapped test reproducibility after initial image build.
- **Limitation:** Single-node Trino coordinator/worker shares JVM heap in local Docker; query `query.max-memory` and `query.max-execution-time` are bounded appropriately for 6–16 GiB hosts.
