"""Validated runtime inputs and service commands for the Stratum DAGs."""

from __future__ import annotations

import os
import re
import signal
import subprocess
import sys
from contextlib import closing
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any, Literal

import psycopg2
import requests
from pydantic import BaseModel, ConfigDict, Field

from ingestion.config import get_settings
from ingestion.logging_utils import get_logger
from processing.trino import TrinoClient

logger = get_logger(__name__)
RawSource = Literal["synthetic", "tlc"]
BatchStage = Literal["bronze", "silver", "quality", "gold"]
TABLE_NAME = re.compile(r"[A-Za-z_]\w*\.[A-Za-z_]\w*\.[A-Za-z_]\w*", re.ASCII)
FILE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_. -]*")


class RunConfig(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class RefreshConfig(RunConfig):
    full_refresh: bool = False


class BatchConfig(RefreshConfig):
    source: RawSource = "synthetic"
    year: int = Field(default=2025, ge=1, le=9999)
    month: int = Field(default=1, ge=1, le=12)
    raw_dir: str | None = None
    trips_file: str | None = None
    weather_file: str | None = None
    limit_rows: int = Field(default=50_000, ge=0)


class MaintenanceConfig(RunConfig):
    action: Literal["maintain", "compact", "rollback", "expire_metadata"] = "maintain"
    table: str | None = None
    tables: list[str] | None = None
    snapshot_id: int | str | None = None
    expire_hours: int | None = Field(default=None, ge=0)
    retain_last: int | None = Field(default=None, ge=1)
    orphan_hours: int | None = Field(default=None, ge=0)


class HealthConfig(RunConfig):
    freshness_hours: int | None = Field(default=None, ge=1)


def _input_file(raw_dir: Path, name: str, root: Path, suffix: str) -> None:
    if not FILE_NAME.fullmatch(name) or Path(name).suffix.lower() != suffix:
        raise ValueError(f"Expected a raw input filename ending in {suffix}")
    path = (raw_dir / name).resolve()
    if not path.is_relative_to(root):
        raise ValueError("Input files must stay within the mounted raw data directory")
    if not path.is_file():
        raise FileNotFoundError(f"Missing prepared taxi input {path}")


def batch_args(
    conf: dict[str, Any], *, raw_root: Path, stage: BatchStage, run_id: str
) -> list[str]:
    config = BatchConfig.model_validate(conf)
    raw_root = raw_root.resolve()
    default_dir = "synthetic" if config.source == "synthetic" else "."
    raw_dir = (raw_root / (config.raw_dir or default_dir)).resolve()
    if not raw_dir.is_relative_to(raw_root):
        raise ValueError("raw_dir must stay within the mounted raw data directory")

    month = date(config.year, config.month, 1).isoformat()[:7]
    synthetic = config.source == "synthetic"
    prefix = "synthetic_" if synthetic else ""
    trips = config.trips_file or f"{prefix}yellow_tripdata_{month}.parquet"
    weather = config.weather_file or f"{prefix}nyc_weather_{month.replace('-', '_')}.json"
    if not synthetic and (trips.startswith("synthetic_") or weather.startswith("synthetic_")):
        raise ValueError("Synthetic fixtures require source=synthetic")
    _input_file(raw_dir, "taxi_zone_lookup.csv", raw_root, ".csv")
    _input_file(raw_dir, trips, raw_root, ".parquet")
    _input_file(raw_dir, weather, raw_root, ".json")

    source_system = "synthetic_taxi" if synthetic else "nyc_tlc_yellow"
    args = [
        "--stage", stage,
        "--run-id", run_id,
        "--raw-dir", str(raw_dir),
        "--trips-file", trips,
        "--weather-file", weather,
        "--source-system", source_system,
        "--limit-rows", str(config.limit_rows),
    ]
    if config.full_refresh:
        args.append("--full-refresh")
    return args


def maintenance_args(conf: dict[str, Any], *, run_id: str) -> list[str]:
    config = MaintenanceConfig.model_validate(conf)
    if config.table is not None and config.tables is not None:
        raise ValueError("Supply either table or tables")
    tables = [config.table] if config.table is not None else config.tables or []
    if any(not TABLE_NAME.fullmatch(table) for table in tables):
        raise ValueError("Use a qualified table name: catalog.schema.table")
    args = ["--action", config.action, "--run-id", run_id]
    if tables:
        args.extend(["--tables", *tables])
    if config.action == "rollback":
        snapshot_id = str(config.snapshot_id)
        if len(tables) != 1 or not re.fullmatch(r"[0-9]{1,19}", snapshot_id):
            raise ValueError("Rollback requires one table and a positive integer snapshot_id")
        if not 0 < int(snapshot_id) < 2**63:
            raise ValueError("snapshot_id must fit in a signed 64-bit integer")
        args.extend(["--snapshot-id", snapshot_id])
    elif config.snapshot_id is not None:
        raise ValueError("snapshot_id is only used for rollback")
    if config.action == "expire_metadata" and len(tables) != 1:
        raise ValueError("Expiring snapshot metadata requires one explicit table")

    for flag, value in (
        ("--expire-hours", config.expire_hours),
        ("--retain-last", config.retain_last),
        ("--orphan-hours", config.orphan_hours),
    ):
        if value is not None:
            args.extend([flag, str(value)])
    return args


def spark_command(script: str, args: list[str]) -> list[str]:
    return [
        str(Path(os.getenv("SPARK_HOME", "/opt/spark")) / "bin" / "spark-submit"),
        "--master", os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077"),
        "--driver-memory", os.getenv("SPARK_DRIVER_MEMORY", "768m"),
        "--executor-memory", os.getenv("SPARK_EXECUTOR_MEMORY", "1g"),
        "--executor-cores", "1",
        "--conf", "spark.cores.max=1",
        "--conf", f"spark.driver.host={os.getenv('STRATUM_SPARK_DRIVER_HOST', 'airflow-scheduler')}",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        str(Path(os.getenv("STRATUM_REPO_DIR", "/opt/stratum")) / script),
        *args,
    ]


def run_command(command: list[str], run_id: str) -> None:
    logger.info("Starting %s", Path(command[0]).name, extra={"run_id": run_id})
    with subprocess.Popen(command, start_new_session=True) as process:
        try:
            return_code = process.wait()
        except BaseException:
            _stop_process_group(process)
            raise
    if return_code:
        raise subprocess.CalledProcessError(return_code, command)


def _stop_process_group(process: subprocess.Popen) -> None:
    try:
        os.killpg(process.pid, signal.SIGTERM)
        process.wait(timeout=10)
    except ProcessLookupError:
        return
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)


def run_dbt(conf: dict[str, Any], run_id: str) -> None:
    config = RefreshConfig.model_validate(conf)
    project = Path(os.getenv("STRATUM_REPO_DIR", "/opt/stratum")) / "transformations" / "dbt"
    with TemporaryDirectory(prefix="stratum-dbt-") as directory:
        runtime = Path(directory)
        command = [
            os.getenv("STRATUM_DBT_BIN", "/opt/stratum-dbt/bin/dbt"),
            "--log-path", str(runtime / "logs"),
            "build",
            "--project-dir", str(project),
            "--profiles-dir", str(project),
            "--target-path", str(runtime / "target"),
        ]
        if config.full_refresh:
            command.append("--full-refresh")
        run_command(command, run_id)


def table_exists(table: str) -> bool:
    if not TABLE_NAME.fullmatch(table):
        raise ValueError("Use a qualified table name: catalog.schema.table")
    catalog, schema, name = table.split(".")
    rows = TrinoClient("data_engineer", timeout=20).run(
        f"SELECT 1 FROM {catalog}.information_schema.tables "
        f"WHERE table_schema = '{schema}' AND table_name = '{name}'"
    )
    return bool(rows)


def run_metadata_sync(run_id: str) -> None:
    run_command([sys.executable, "-m", "governance.openmetadata_sync", "--run-id", run_id], run_id)


def run_great_expectations(run_id: str) -> None:
    python = str(Path(os.getenv("STRATUM_DBT_BIN", "/opt/stratum-dbt/bin/dbt")).with_name("python"))
    run_command([python, "-m", "quality.great_expectations_check", "--run-id", run_id], run_id)


def check_pipeline_health(conf: dict[str, Any]) -> dict[str, Any]:
    config = HealthConfig.model_validate(conf)
    settings = get_settings()
    services: dict[str, Any] = {
        "postgres": "healthy",
        "trino": "healthy",
        "minio": "healthy",
        "nessie": "healthy",
    }
    with closing(psycopg2.connect(settings.postgres.dsn, connect_timeout=5)) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT 1")
            cursor.fetchone()
            if config.freshness_hours is not None:
                cursor.execute(
                    """SELECT EXISTS (
                        SELECT 1 FROM ingestion_audit_log
                        WHERE connector_name = 'spark_taxi_batch' AND status = 'success'
                          AND mode IN ('all', 'gold') AND finished_at >= NOW() - %s * INTERVAL '1 hour'
                    )""",
                    (config.freshness_hours,),
                )
                if not cursor.fetchone()[0]:
                    raise RuntimeError(f"No successful Gold batch in the last {config.freshness_hours} hours")

    TrinoClient("data_engineer", timeout=20).run("SELECT 1")
    for url in (
        f"{settings.s3.endpoint.rstrip('/')}/minio/health/ready",
        f"{settings.nessie.uri.rstrip('/')}/config",
    ):
        with requests.get(url, timeout=5) as response:
            response.raise_for_status()

    spark_url = os.getenv("SPARK_MASTER_STATUS_URL", "http://spark-master:8080/json/")
    with requests.get(spark_url, timeout=5) as response:
        response.raise_for_status()
        workers = response.json()["workers"]
    services["spark_workers_alive"] = sum(worker["state"] == "ALIVE" for worker in workers)
    if not services["spark_workers_alive"]:
        raise RuntimeError("Spark has no active worker")
    return services
