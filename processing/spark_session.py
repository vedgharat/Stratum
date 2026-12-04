"""SparkSession factory configured for Iceberg, Nessie, S3A, AQE, and shuffle tuning."""

from __future__ import annotations

import os
import platform
from pyspark.sql import SparkSession


def build_spark_session(
    app_name: str,
    master: str | None = None,
    shuffle_partitions: int | None = None,
    nessie_ref: str | None = None,
    extra_configs: dict[str, str] | None = None,
) -> SparkSession:
    """Create or retrieve a configured SparkSession."""
    builder = SparkSession.builder.appName(app_name)

    if master:
        builder = builder.master(master)
    elif os.getenv("SPARK_MASTER_URL"):
        builder = builder.master(os.environ["SPARK_MASTER_URL"])

    s3_endpoint = os.getenv("S3_ENDPOINT", "http://minio:9000")
    s3_access = os.getenv("S3_ACCESS_KEY", "")
    s3_secret = os.getenv("S3_SECRET_KEY", "")
    nessie_uri = os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")
    ref = nessie_ref or os.getenv("NESSIE_DEFAULT_REF", "main")
    warehouse = os.getenv("NESSIE_WAREHOUSE_URI", "s3a://lakehouse/warehouse")
    partitions = str(shuffle_partitions or os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))

    configs = {
        "spark.sql.extensions": (
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
            "org.projectnessie.spark.extensions.NessieSparkSessionExtensions"
        ),
        "spark.sql.catalog.nessie": "org.apache.iceberg.spark.SparkCatalog",
        "spark.sql.catalog.nessie.catalog-impl": "org.apache.iceberg.nessie.NessieCatalog",
        "spark.sql.catalog.nessie.uri": nessie_uri,
        "spark.sql.catalog.nessie.ref": ref,
        "spark.sql.catalog.nessie.authentication.type": "NONE",
        "spark.sql.catalog.nessie.warehouse": warehouse,
        "spark.sql.defaultCatalog": "nessie",
        "spark.sql.session.timeZone": "UTC",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.endpoint": s3_endpoint,
        "spark.hadoop.fs.s3a.access.key": s3_access,
        "spark.hadoop.fs.s3a.secret.key": s3_secret,
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": str(s3_endpoint.startswith("https://")).lower(),
        "spark.hadoop.fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
        # Distributed query & shuffle optimizations
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.autoBroadcastJoinThreshold": str(32 * 1024 * 1024),  # 32 MiB
        "spark.sql.shuffle.partitions": partitions,
        "spark.sql.parquet.compression.codec": "zstd",
        "spark.sql.iceberg.handle-timestamp-without-timezone": "true",
        "spark.sql.iceberg.vectorization.enabled": os.getenv("ICEBERG_VECTORIZATION_ENABLED")
        or str(platform.machine() not in {"aarch64", "arm64"}).lower(),
    }
    if write_partition_size := os.getenv("ICEBERG_ADVISORY_PARTITION_SIZE_BYTES"):
        configs["spark.sql.iceberg.advisory-partition-size"] = write_partition_size
    if extra_configs:
        configs.update(extra_configs)

    for k, v in configs.items():
        builder = builder.config(k, v)

    session = builder.getOrCreate()
    session.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return session
