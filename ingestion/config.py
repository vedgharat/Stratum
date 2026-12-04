"""Centralized configuration for Stratum ingestion and processing."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote


def secret_from_env(name: str) -> str:
    """Read a mounted single-line secret or the existing environment setting."""
    path = os.getenv(f"{name}_FILE")
    if path:
        return Path(path).read_text(encoding="utf-8").rstrip("\r\n")
    return os.getenv(name, "")


@dataclass(frozen=True)
class S3Settings:
    endpoint: str = os.getenv("S3_ENDPOINT", "http://minio:9000")
    external_endpoint: str = os.getenv("S3_EXTERNAL_ENDPOINT", "http://localhost:9000")
    access_key: str = os.getenv("S3_ACCESS_KEY", "")
    secret_key: str = os.getenv("S3_SECRET_KEY", "")
    region: str = os.getenv("S3_REGION", "us-east-1")
    bucket_warehouse: str = os.getenv("S3_BUCKET_WAREHOUSE", "lakehouse")
    bucket_quarantine: str = os.getenv("S3_BUCKET_QUARANTINE", "quarantine")
    bucket_checkpoints: str = os.getenv("S3_BUCKET_CHECKPOINTS", "checkpoints")
    bucket_backups: str = os.getenv("S3_BUCKET_BACKUPS", "backups")


@dataclass(frozen=True)
class NessieSettings:
    uri: str = os.getenv("NESSIE_URI", "http://nessie:19120/api/v2")
    uri_v1: str = os.getenv("NESSIE_URI_V1", "http://nessie:19120/api/v1")
    default_ref: str = os.getenv("NESSIE_DEFAULT_REF", "main")
    warehouse_uri: str = os.getenv("NESSIE_WAREHOUSE_URI", "s3a://lakehouse/warehouse")


@dataclass(frozen=True)
class PostgresSettings:
    host: str = os.getenv("POSTGRES_HOST", "postgres")
    port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    user: str = os.getenv("POSTGRES_USER", "stratum")
    password: str = os.getenv("POSTGRES_PASSWORD", "")
    database: str = os.getenv("POSTGRES_DB", "stratum_platform")

    @property
    def dsn(self) -> str:
        user = quote(self.user, safe="")
        password = quote(self.password, safe="")
        database = quote(self.database, safe="")
        return f"postgresql://{user}:{password}@{self.host}:{self.port}/{database}"

    @property
    def jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.host}:{self.port}/{self.database}"


@dataclass(frozen=True)
class SparkSettings:
    master_url: str = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))


@dataclass(frozen=True)
class TrinoSettings:
    host: str = os.getenv("TRINO_HOST", "trino")
    port: int = int(os.getenv("TRINO_PORT", "8080"))
    catalog: str = os.getenv("TRINO_CATALOG", "nessie")


@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic_taxi_trips: str = os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw")
    topic_dlq: str = os.getenv("KAFKA_TOPIC_DLQ", "taxi.trips.dlq")


@dataclass(frozen=True)
class PlatformSettings:
    s3: S3Settings = S3Settings()
    nessie: NessieSettings = NessieSettings()
    postgres: PostgresSettings = PostgresSettings()
    spark: SparkSettings = SparkSettings()
    trino: TrinoSettings = TrinoSettings()
    kafka: KafkaSettings = KafkaSettings()


def get_settings() -> PlatformSettings:
    return PlatformSettings(
        s3=S3Settings(
            endpoint=os.getenv("S3_ENDPOINT", "http://minio:9000"),
            external_endpoint=os.getenv("S3_EXTERNAL_ENDPOINT", "http://localhost:9000"),
            access_key=os.getenv("S3_ACCESS_KEY", ""),
            secret_key=os.getenv("S3_SECRET_KEY", ""),
            region=os.getenv("S3_REGION", "us-east-1"),
            bucket_warehouse=os.getenv("S3_BUCKET_WAREHOUSE", "lakehouse"),
            bucket_quarantine=os.getenv("S3_BUCKET_QUARANTINE", "quarantine"),
            bucket_checkpoints=os.getenv("S3_BUCKET_CHECKPOINTS", "checkpoints"),
            bucket_backups=os.getenv("S3_BUCKET_BACKUPS", "backups"),
        ),
        nessie=NessieSettings(
            uri=os.getenv("NESSIE_URI", "http://nessie:19120/api/v2"),
            uri_v1=os.getenv("NESSIE_URI_V1", "http://nessie:19120/api/v1"),
            default_ref=os.getenv("NESSIE_DEFAULT_REF", "main"),
            warehouse_uri=os.getenv("NESSIE_WAREHOUSE_URI", "s3a://lakehouse/warehouse"),
        ),
        postgres=PostgresSettings(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=int(os.getenv("POSTGRES_PORT", "5432")),
            user=os.getenv("POSTGRES_USER", "stratum"),
            password=secret_from_env("POSTGRES_PASSWORD"),
            database=os.getenv("POSTGRES_DB", "stratum_platform"),
        ),
        spark=SparkSettings(
            master_url=os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
            shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
        ),
        trino=TrinoSettings(
            host=os.getenv("TRINO_HOST", "trino"),
            port=int(os.getenv("TRINO_PORT", "8080")),
            catalog=os.getenv("TRINO_CATALOG", "nessie"),
        ),
        kafka=KafkaSettings(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
            topic_taxi_trips=os.getenv("KAFKA_TOPIC_TAXI_TRIPS", "taxi.trips.raw"),
            topic_dlq=os.getenv("KAFKA_TOPIC_DLQ", "taxi.trips.dlq"),
        ),
    )
