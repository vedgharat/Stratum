"""Airflow entry points for the Stratum lakehouse jobs."""

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path

from airflow import DAG
from airflow.decorators import task
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import get_current_context

from orchestration import runtime

DEFAULTS = {
    "owner": "stratum",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}
START = datetime(2025, 1, 1, tzinfo=timezone.utc)


def context() -> tuple[dict, str]:
    run = get_current_context()["dag_run"]
    return run.conf or {}, f"{run.dag_id}:{run.run_id}"


def batch_stage(stage: runtime.BatchStage) -> None:
    conf, run_id = context()
    raw_root = Path(os.getenv("STRATUM_RAW_DIR", "/opt/stratum/data/raw"))
    args = runtime.batch_args(conf, raw_root=raw_root, stage=stage, run_id=f"{run_id}:{stage}")
    runtime.run_command(runtime.spark_command("processing/batch_pipeline.py", args), run_id)
    if stage == "quality":
        runtime.run_great_expectations(run_id)


@task
def build_marts(use_batch_configuration: bool = False) -> None:
    conf, run_id = context()
    if not runtime.table_exists("nessie.silver.taxi_trips_clean"):
        raise AirflowSkipException("Run the taxi batch to publish Silver first.")
    if use_batch_configuration:
        conf = {"full_refresh": runtime.BatchConfig.model_validate(conf).full_refresh}
    runtime.run_dbt(conf, run_id)


def batch_dag(dag_id: str, description: str) -> DAG:
    with DAG(
        dag_id=dag_id, description=description, schedule=None, start_date=START, catchup=False,
        default_args=DEFAULTS, max_active_runs=1, max_active_tasks=1, tags=["stratum", "taxi"],
    ) as graph:
        bronze = task(task_id="ingest_bronze")(batch_stage)("bronze")
        silver = task(task_id="transform_silver")(batch_stage)("silver")
        validate = task(task_id="validate_silver")(batch_stage)("quality")
        gold = task(task_id="publish_gold")(batch_stage)("gold")
        bronze >> silver >> validate >> gold >> build_marts(True)
    return graph


taxi_batch = batch_dag("taxi_batch", "Ingest TLC-compatible files and publish validated Gold tables.")
taxi_backfill = batch_dag("taxi_backfill", "Replay a prepared historical month through the lakehouse.")

with DAG(
    "dbt_marts", description="Refresh and test the Trino analytics marts.",
    schedule="0 7 * * *", start_date=START, catchup=False, default_args=DEFAULTS, max_active_runs=1,
    tags=["stratum", "dbt"],
) as dbt_marts:
    build_marts()

with DAG(
    "iceberg_maintenance", description="Compact Iceberg tables and rewrite manifests.",
    schedule="0 3 * * 0", start_date=START, catchup=False, default_args=DEFAULTS, max_active_runs=1,
    tags=["stratum", "iceberg"],
) as iceberg_maintenance:

    @task
    def maintain() -> None:
        conf, run_id = context()
        if not conf and not runtime.table_exists("nessie.gold.fact_trips"):
            raise AirflowSkipException("Run the taxi batch to initialize the managed tables.")
        command = runtime.spark_command(
            "processing/maintenance/iceberg_ops.py", runtime.maintenance_args(conf, run_id=run_id),
        )
        runtime.run_command(command, run_id)

    maintain()

with DAG(
    "metadata_sync", description="Synchronize live lakehouse metadata with OpenMetadata.",
    schedule="0 8 * * *", start_date=START, catchup=False, default_args=DEFAULTS, max_active_runs=1,
    tags=["stratum", "governance"],
) as metadata_sync:

    @task
    def sync() -> None:
        _, run_id = context()
        if os.getenv("OPENMETADATA_ENABLED", "false").lower() != "true":
            raise AirflowSkipException("OpenMetadata synchronization is disabled.")
        runtime.run_metadata_sync(run_id)

    sync()

with DAG(
    "pipeline_health", description="Check the catalog, storage, query engine, and Spark workers.",
    schedule="*/30 * * * *", start_date=START, catchup=False, default_args=DEFAULTS, max_active_runs=1,
    tags=["stratum", "health"],
) as pipeline_health:

    @task
    def check() -> dict:
        conf, _ = context()
        return runtime.check_pipeline_health(conf)

    check()
