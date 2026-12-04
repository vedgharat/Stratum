"""Operational views over Airflow, PostgreSQL, and live service health."""

from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from typing import Annotated, Any
from urllib.parse import quote

import requests
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from prometheus_client.parser import text_string_to_metric_families
from pydantic import BaseModel, Field

from backend.auth import Role, User, current_user, require_roles
from backend.catalog import client_for, live_datasets
from backend.database import audit, transaction
from processing.trino import TrinoError

router = APIRouter(tags=["operations"])
SignedIn = Annotated[User, Depends(current_user)]
Engineer = Annotated[User, Depends(require_roles(Role.ADMIN, Role.ENGINEER))]
PAGE_LIMIT = Annotated[int, Query(ge=1, le=100)]
OFFSET = Annotated[int, Query(ge=0)]


class Dag(BaseModel):
    dag_id: str
    description: str | None = None
    is_paused: bool


class DagRun(BaseModel):
    dag_run_id: str
    state: str
    logical_date: datetime | None = None
    start_date: datetime | None = None
    end_date: datetime | None = None


class DagTask(BaseModel):
    task_id: str
    state: str | None = None
    try_number: int = 0
    downstream_task_ids: list[str] = Field(default_factory=list)


class Trigger(BaseModel):
    conf: dict[str, Any] = Field(default_factory=dict, max_length=20)


class Log(BaseModel):
    content: str


class Operation(BaseModel):
    accepted: bool


def airflow(method: str, path: str, **kwargs: Any) -> requests.Response:
    url = os.getenv("AIRFLOW_API_URL", "http://airflow-webserver:8080/api/v1").rstrip("/")
    auth = (os.getenv("AIRFLOW_ADMIN_USER", "airflow"), os.getenv("AIRFLOW_ADMIN_PASSWORD", ""))
    try:
        result = requests.request(method, url + "/" + path, auth=auth, timeout=4, allow_redirects=False, **kwargs)
        if result.status_code == 404:
            raise HTTPException(404, "The pipeline or run was not found.")
        if result.status_code == 409:
            raise HTTPException(409, "A pipeline run already exists with this ID.")
        result.raise_for_status()
        return result
    except requests.RequestException as exc:
        raise HTTPException(503, "The Airflow API is unavailable.") from exc


def path_component(value: str) -> str:
    if not value or value in (".", "..") or "/" in value or len(value) > 255:
        raise HTTPException(422, "Invalid resource identifier.")
    return quote(value, safe="")


@router.get("/pipelines", response_model=list[Dag])
def pipelines(user: SignedIn, limit: PAGE_LIMIT = 50, offset: OFFSET = 0) -> Any:
    return airflow("GET", "dags", params={"limit": limit, "offset": offset}).json()["dags"]


@router.get("/pipelines/{dag}/runs", response_model=list[DagRun])
def runs(dag: str, user: SignedIn, limit: PAGE_LIMIT = 25, offset: OFFSET = 0) -> Any:
    return airflow("GET", f"dags/{path_component(dag)}/dagRuns", params={
        "limit": limit, "offset": offset, "order_by": "-execution_date",
    }).json()["dag_runs"]


@router.post("/pipelines/{dag}/runs", response_model=DagRun, status_code=201)
def run_pipeline(dag: str, data: Trigger, request: Request, user: Engineer) -> Any:
    if dag not in {"taxi_batch", "taxi_backfill", "iceberg_maintenance", "metadata_sync", "pipeline_health", "dbt_marts"}:
        raise HTTPException(404, "Pipeline is outside the managed catalog.")
    if (dag == "iceberg_maintenance" and user.role != Role.ADMIN
            and data.conf.get("action") in ("rollback", "expire_metadata")):
        raise HTTPException(403, "Only administrators can roll back a table or expire snapshot metadata.")
    response = airflow("POST", f"dags/{path_component(dag)}/dagRuns", json={"conf": data.conf}).json()
    with transaction() as cursor:
        audit(cursor, user.username, "run_pipeline", dag, request.state.correlation_id)
    return response


@router.get("/pipelines/{dag}/runs/{run}/tasks", response_model=list[DagTask])
def tasks(dag: str, run: str, user: SignedIn) -> Any:
    dag_path = f"dags/{path_component(dag)}"
    path = f"{dag_path}/dagRuns/{path_component(run)}/taskInstances"
    instances = airflow("GET", path).json()["task_instances"]
    definitions = airflow("GET", f"{dag_path}/tasks").json()["tasks"]
    downstream = {item["task_id"]: item.get("downstream_task_ids", []) for item in definitions}
    return [{**item, "downstream_task_ids": downstream.get(item["task_id"], [])} for item in instances]


@router.get("/pipelines/{dag}/runs/{run}/tasks/{task}/logs", response_model=Log)
def task_log(dag: str, run: str, task: str, user: Engineer) -> Log:
    base = f"dags/{path_component(dag)}/dagRuns/{path_component(run)}/taskInstances/{path_component(task)}"
    instance = airflow("GET", base).json()
    attempt = max(1, instance["try_number"])
    response = airflow("GET", f"{base}/logs/{attempt}", headers={"Accept": "text/plain"})
    return Log(content=response.text[-200_000:])


@router.post("/pipelines/{dag}/runs/{run}/retry", response_model=Operation)
def retry(dag: str, run: str, request: Request, user: Engineer) -> Operation:
    if dag == "iceberg_maintenance" and user.role != Role.ADMIN:
        raise HTTPException(403, "Only administrators can retry maintenance runs.")
    path = f"dags/{path_component(dag)}/clearTaskInstances"
    airflow("POST", path, json={"dag_run_id": run, "dry_run": False, "only_failed": True, "reset_dag_runs": True})
    with transaction() as cursor:
        audit(cursor, user.username, "retry_run", f"{dag}/{run}", request.state.correlation_id)
    return Operation(accepted=True)


class RuleResult(BaseModel):
    rule_id: str
    rule_name: str
    passed: bool
    severity: str
    observed_value: str | None
    failed_records_count: int


class QualityResult(BaseModel):
    run_id: str
    dataset: str
    executed_at: datetime
    score_pct: float
    blocked: bool
    results: list[RuleResult]


@router.get("/quality", response_model=list[QualityResult])
def quality(user: SignedIn, limit: PAGE_LIMIT = 20, offset: OFFSET = 0) -> Any:
    with transaction() as cursor:
        cursor.execute("SELECT to_regclass('quality_runs') AS relation")
        if not cursor.fetchone()["relation"]:
            return []
        can_read_silver = user.role != Role.VIEWER
        cursor.execute(
            """
            SELECT q.run_id, q.dataset, q.executed_at, q.score_pct, q.blocked,
                   jsonb_agg(to_jsonb(r) ORDER BY r.rule_id) AS results
            FROM quality_runs q JOIN quality_rule_results r ON q.run_id = r.run_id
            WHERE (%s OR r.dataset LIKE 'nessie.gold.%%')
            GROUP BY q.run_id
            ORDER BY q.executed_at DESC LIMIT %s OFFSET %s
            """,
            (can_read_silver, limit, offset),
        )
        return cursor.fetchall()


class Service(BaseModel):
    name: str
    status: str


class SparkWorker(BaseModel):
    id: str
    state: str
    cores: int
    memory: int
    coresused: int | None = None
    memoryused: int | None = None


class Infrastructure(BaseModel):
    services: list[Service]
    spark_workers: list[SparkWorker]
    kafka_offset_lag: float | None = None
    stream_rows_per_second: float | None = None
    stream_batch_seconds: float | None = None


def _probe(item: tuple[str, str]) -> Service:
    name, url = item
    try:
        ca_cert = os.getenv("TRINO_CA_CERT") if name == "Trino" else None
        result = requests.get(url, timeout=2, allow_redirects=False, stream=True, verify=ca_cert)
        with result:
            return Service(name=name, status="healthy" if result.ok else "unavailable")
    except requests.RequestException:
        return Service(name=name, status="unavailable")


def _streaming_metrics() -> dict[str, float]:
    url = os.getenv("STREAM_METRICS_URL", "http://streaming:9108/metrics")
    names = {
        "stratum_stream_kafka_offset_lag": "kafka_offset_lag",
        "stratum_stream_records_per_second": "stream_rows_per_second",
        "stratum_stream_batch_seconds": "stream_batch_seconds",
    }
    try:
        response = requests.get(url, timeout=2, allow_redirects=False)
        response.raise_for_status()
        return {
            names[sample.name]: sample.value
            for family in text_string_to_metric_families(response.text)
            for sample in family.samples
            if sample.name in names and sample.labels.get("query") == "stratum_taxi_bronze"
        }
    except (requests.RequestException, ValueError):
        return {}


@router.get("/infrastructure", response_model=Infrastructure)
def infrastructure(user: Engineer) -> Infrastructure:
    spark = os.getenv("SPARK_MONITOR_URL", "http://spark-master:8080")
    targets = [
        ("Project Nessie", os.getenv("NESSIE_URI", "http://nessie:19120/api/v2") + "/config"),
        ("Trino", os.getenv("TRINO_URL", "http://trino:8080") + "/v1/info"),
        ("Spark master", spark),
        ("MinIO", os.getenv("S3_ENDPOINT", "http://minio:9000") + "/minio/health/ready"),
        ("Airflow", "http://airflow-webserver:8080/health"),
        ("OpenMetadata", "http://openmetadata-server:8586/healthcheck"),
        ("Prometheus", "http://prometheus:9090/-/ready"),
        ("Grafana", "http://grafana:3000/api/health"),
        ("Superset", "http://superset:8088/health"),
    ]
    workers = []
    with ThreadPoolExecutor(max_workers=5) as executor:
        progress = executor.submit(_streaming_metrics)
        services = list(executor.map(_probe, targets))
    try:
        response = requests.get(spark + "/json/", timeout=3, allow_redirects=False)
        response.raise_for_status()
        workers = [SparkWorker.model_validate(worker) for worker in response.json().get("workers", [])]
    except (requests.RequestException, ValueError):
        pass
    return Infrastructure(services=services, spark_workers=workers, **progress.result())


class RevenuePoint(BaseModel):
    date: str
    trips: int
    revenue: float


class Overview(BaseModel):
    datasets: int
    records: int | None = None
    storage_bytes: int | None = None
    latest_processed_at: str | None = None
    active_pipelines: int | None = None
    failed_pipelines: int | None = None
    quality_score: float | None = None
    processing_rows_per_second: float | None = None
    revenue_trend: list[RevenuePoint] = Field(default_factory=list)


@router.get("/overview", response_model=Overview)
def overview(user: SignedIn) -> Overview:
    existing = live_datasets(user)
    result = Overview(datasets=len(existing))
    visible = {dataset.fqn for dataset in existing}
    trino = client_for(user)
    if "nessie.gold.fact_trips" in visible:
        result.records = trino.run("SELECT count(*) FROM nessie.gold.fact_trips")[0][0]
        try:
            result.storage_bytes = trino.run('SELECT sum(total_size) FROM nessie.gold."fact_trips$partitions"')[0][0]
            result.latest_processed_at = trino.run(
                'SELECT CAST(max(committed_at) AS varchar) FROM nessie.gold."fact_trips$snapshots"'
            )[0][0]
        except TrinoError:
            pass
    if "nessie.gold.agg_daily_revenue" in visible:
        points = trino.run(
            """
            SELECT CAST(trip_date AS varchar), sum(trip_count), sum(total_revenue)
            FROM nessie.gold.agg_daily_revenue GROUP BY trip_date ORDER BY trip_date DESC LIMIT 14
            """
        )
        result.revenue_trend = [RevenuePoint(date=day, trips=trips, revenue=value) for day, trips, value in reversed(points)]
    with transaction() as cursor:
        cursor.execute("SELECT to_regclass('quality_runs') AS quality, to_regclass('ingestion_audit_log') AS ingestion")
        tables = cursor.fetchone()
        if tables["quality"]:
            cursor.execute(
                "SELECT score_pct FROM quality_runs WHERE (%s OR dataset IN ('all', 'nessie.gold.fact_trips')) "
                "ORDER BY executed_at DESC LIMIT 1",
                (user.role != Role.VIEWER,),
            )
            if row := cursor.fetchone():
                result.quality_score = row["score_pct"]
        if tables["ingestion"]:
            cursor.execute(
                """
                SELECT count(*) FILTER (WHERE status = 'failed') AS failed,
                       count(*) FILTER (WHERE status = 'running') AS active
                FROM ingestion_audit_log WHERE started_at > now() - interval '24 hours'
                """
            )
            counts = cursor.fetchone()
            result.failed_pipelines = counts["failed"]
            result.active_pipelines = counts["active"]
            cursor.execute(
                """
                SELECT records_read / NULLIF(duration_seconds, 0) AS rate
                FROM ingestion_audit_log
                WHERE records_read > 0 AND status IN ('success', 'partial')
                ORDER BY finished_at DESC LIMIT 1
                """
            )
            if row := cursor.fetchone():
                result.processing_rows_per_second = row["rate"]
    return result
