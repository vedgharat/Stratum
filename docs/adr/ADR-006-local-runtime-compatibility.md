# ADR-006 Local runtime compatibility

## Decision

Use the pinned Spark 3.5.5 distribution on Python 3.11.14 and Temurin Java 17.0.17. Spark's image shipped Python 3.8, which failed to import the project's type aliases. Keep the same Python minor version in the Spark driver, workers, and Airflow. Disable Iceberg Parquet vectorization by default on ARM64. On the verification machine, the vectorized Iceberg read crashed both Java 11 and Java 17 during the Silver transformation. The row reader completed the same workload.

Build dbt-trino incremental models with temporary tables because Trino 468's Nessie connector rejects views. Use Valkey as Superset's Redis-protocol cache. The Valkey service stores its cache in memory because the chart results are reproducible from Trino and older Redis disk images use an incompatible format. The pinned Valkey image is available for ARM64 and AMD64 and carries the BSD-3-Clause license. [Valkey 8.0.2 license](https://github.com/valkey-io/valkey/blob/8.0.2/COPYING)

Pin the community MinIO image to its multi-architecture index and bind published ports to loopback. Spark compacts data, rewrites manifests, and can shorten snapshot metadata history on one Nessie branch. Use the matching Nessie GC tool with deferred deletion to protect files shared across catalog references. [MinIO package](https://github.com/coollabsio/minio/pkgs/container/minio) · [Iceberg 1.7.1 Spark procedures](https://iceberg.apache.org/docs/1.7.1/spark-procedures/) · [Nessie GC](https://projectnessie.org/nessie-0-102-5-0-103-0-0-103-1/gc/)
