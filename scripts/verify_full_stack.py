"""Exercise batch, streaming, governance, BI, and monitoring on a fresh full profile."""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import requests

from processing.trino import TrinoClient

COMPOSE = ["docker", "compose", "--profile", "full"]
BATCH_ROWS = 1_000
STREAM_EVENTS = 200


def service_url(service: str, port: int) -> str:
    address = subprocess.check_output([*COMPOSE, "port", service, str(port)], text=True, timeout=20).strip()
    return f"http://{address}"


def credentials() -> dict[str, str]:
    from_file = {}
    for line in Path(".env").read_text().splitlines():
        key, separator, value = line.partition("=")
        if separator and not key.lstrip().startswith("#"):
            from_file[key.strip()] = value.strip().strip("'\"")
    return from_file | dict(os.environ)


def wait_for(description, read, timeout: int = 180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if value := read():
                return value
        except (requests.ConnectionError, requests.Timeout):
            pass
        time.sleep(3)
    raise TimeoutError(f"Timed out waiting for {description}")


def response_json(response: requests.Response):
    response.raise_for_status()
    return response.json()


def run_batch_and_stream(trino: TrinoClient, config: dict[str, str]) -> dict:
    has_fact = trino.run(
        "SELECT count(*) FROM nessie.information_schema.tables "
        "WHERE table_schema = 'gold' AND table_name = 'fact_trips'"
    )[0][0]
    if has_fact:
        raise ValueError("Use a fresh full Compose project with empty stream and Gold tables.")
    wait_for("the stream's Iceberg tables", lambda: trino.run(
        "SELECT count(*) FROM nessie.information_schema.tables "
        "WHERE table_schema = 'gold' AND table_name = 'stream_window_metrics'"
    )[0][0])
    assert trino.run("SELECT count(*) FROM nessie.bronze.taxi_trips_stream")[0][0] == 0
    origin = service_url("frontend", 8080)
    response = requests.get(origin, timeout=15)
    response.raise_for_status()
    assert "Stratum" in response.text
    api = origin + "/api/v1"
    raw = Path("data/raw/synthetic")
    raw.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()

    with requests.Session() as session, tempfile.TemporaryDirectory(prefix="release-", dir=raw) as fixture:
        # Airflow runs as a different user and reads this fixture through the read-only project mount.
        Path(fixture).chmod(0o755)
        subprocess.run(
            [sys.executable, "-m", "scripts.fetch_sample_data", "--synthetic", "--rows", str(BATCH_ROWS),
             "--raw-dir", fixture],
            check=True, timeout=120,
        )
        signed = response_json(session.post(f"{api}/session", json={
            "username": config.get("STRATUM_ADMIN_USERNAME", "admin"),
            "password": config["STRATUM_ADMIN_PASSWORD"],
        }, timeout=15))
        session.headers["Authorization"] = f"Bearer {signed['token']}"

        def pipelines():
            response = session.get(f"{api}/pipelines", timeout=15)
            if response.status_code == 503:
                return False
            return any(item["dag_id"] == "taxi_batch" for item in response_json(response))

        wait_for("the taxi_batch DAG", pipelines)
        run_url = f"{api}/pipelines/taxi_batch/runs"
        submitted = response_json(session.post(run_url, json={"conf": {
            "source": "synthetic", "raw_dir": str(Path(fixture).relative_to("data/raw")), "limit_rows": 0,
        }}, timeout=15))
        run_id = submitted["dag_run_id"]
        subprocess.run(
            [*COMPOSE, "exec", "-T", "streaming", "python", "-m", "ingestion.streaming.producer",
             "--count", str(STREAM_EVENTS), "--rate", "20",
             "--duplicate-rate", "0", "--malformed-rate", "0", "--late-rate", "0", "--schema-drift-rate", "0"],
            check=True, timeout=120,
        )

        def batch_finished():
            response = session.get(run_url, params={"limit": 20}, timeout=15)
            if response.status_code == 503:
                return False
            runs = response_json(response)
            state = next((run["state"] for run in runs if run["dag_run_id"] == run_id), None)
            if state == "failed":
                task_states = response_json(session.get(f"{run_url}/{run_id}/tasks", timeout=15))
                raise RuntimeError(f"Airflow taxi_batch failed: {task_states}")
            return state == "success"

        wait_for("the Airflow batch and dbt build", batch_finished, timeout=900)
        assert response_json(session.get(f"{api}/quality", timeout=15))
        assert response_json(session.get(f"{api}/lineage", timeout=15))["edges"]
        session.delete(f"{api}/session", timeout=15).raise_for_status()

    def streaming_committed():
        count, distinct, checksum = trino.run(
            "SELECT count(*), count(DISTINCT event_id), to_hex(checksum(event_id)) "
            "FROM nessie.bronze.taxi_trips_stream"
        )[0]
        assert count <= STREAM_EVENTS
        windows = trino.run("SELECT count(*) FROM nessie.gold.stream_window_metrics")[0][0]
        return (count, distinct, checksum, windows) if count == distinct == STREAM_EVENTS and windows else None

    stream_count, _, stream_checksum, windows = wait_for("streaming rows and Gold windows", streaming_committed)
    count, distinct, checksum, revenue = trino.run(
        "SELECT count(*), count(DISTINCT event_id), to_hex(checksum(event_id)), sum(total_amount) "
        "FROM nessie.gold.fact_trips"
    )[0]
    aggregate_count, aggregate_revenue = trino.run(
        "SELECT sum(trip_count), sum(total_revenue) FROM nessie.gold.agg_daily_revenue"
    )[0]
    assert count == distinct == BATCH_ROWS == aggregate_count
    assert abs(revenue - aggregate_revenue) < .10
    return {
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "batch_gold_rows": count, "batch_event_checksum": checksum,
        "stream_bronze_rows": stream_count, "stream_event_checksum": stream_checksum, "stream_gold_windows": windows,
    }


def verify_bi(config: dict[str, str]) -> dict[str, int]:
    base = service_url("superset", 8088) + "/api/v1"
    with requests.Session() as session:
        auth = response_json(session.post(base + "/security/login", json={
            "username": config.get("SUPERSET_ADMIN_USER", "admin"),
            "password": config["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db",
        }, timeout=15))
        session.headers["Authorization"] = f"Bearer {auth['access_token']}"
        csrf = response_json(session.get(base + "/security/csrf_token/", timeout=15))
        session.headers["X-CSRFToken"] = csrf["result"]
        charts = response_json(session.get(base + "/dashboard/stratum-nyc-taxi/charts", timeout=15))["result"]
        results = {}
        for chart in charts:
            form = chart["form_data"]
            dataset, kind = form["datasource"].split("__", 1)
            payload = {
                "datasource": {"id": int(dataset), "type": kind},
                "queries": [{"columns": [form["x_axis"]] if form.get("x_axis") else form["groupby"],
                             "metrics": form["metrics"], "row_limit": form["row_limit"]}],
                "result_format": "json", "result_type": "full", "force": True,
            }
            result = response_json(session.post(base + "/chart/data", json=payload, timeout=45))["result"][0]
            assert result["data"], chart["slice_name"]
            results[chart["slice_name"]] = len(result["data"])
        assert set(results) == {"Daily revenue", "Trips by payment method"}
        return results


def verify_governance(config: dict[str, str]) -> dict:
    base = service_url("openmetadata-server", 8585) + "/api/v1"
    version = response_json(requests.get(base + "/system/version", timeout=15))
    token = config.get("OPENMETADATA_JWT_TOKEN")
    if not token:
        auth = response_json(requests.post(base + "/users/login", json={
            "email": config["OPENMETADATA_VERIFY_EMAIL"],
            "password": base64.b64encode(config["OPENMETADATA_VERIFY_PASSWORD"].encode()).decode(),
        }, timeout=15))
        token = auth["accessToken"]
    subprocess.run(
        [*COMPOSE, "exec", "-T", "-e", "OPENMETADATA_JWT_TOKEN", "spark-master",
         "python", "-m", "governance.openmetadata_sync"],
        env=os.environ | {"OPENMETADATA_JWT_TOKEN": token},
        check=True, timeout=240,
    )
    fact = response_json(requests.get(
        base + "/tables/name/stratum_trino.nessie.gold.fact_trips",
        headers={"Authorization": f"Bearer {token}"}, timeout=15,
    ))
    assert fact["columns"]
    return {"version": version["version"], "fact_columns": len(fact["columns"])}


def verify_monitoring(config: dict[str, str]) -> dict:
    prometheus = service_url("prometheus", 9090)
    expected = {"stratum-api", "spark-master", "trino", "spark-streaming"}

    def healthy_scrapes():
        result = response_json(requests.get(prometheus + "/api/v1/query", params={"query": "up"}, timeout=15))
        jobs = {sample["metric"]["job"] for sample in result["data"]["result"] if float(sample["value"][1]) == 1}
        return jobs if expected <= jobs else None

    jobs = wait_for("Prometheus scrapes from all four services", healthy_scrapes)
    grafana = service_url("grafana", 3000)
    dashboard = response_json(requests.get(grafana + "/api/dashboards/uid/stratum-operations",
        auth=(config.get("GRAFANA_ADMIN_USER", "admin"), config["GRAFANA_ADMIN_PASSWORD"]), timeout=15))
    assert dashboard["dashboard"]["panels"]
    return {"jobs": sorted(jobs), "grafana_panels": len(dashboard["dashboard"]["panels"])}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("benchmarks/results/full-stack.json"))
    args = parser.parse_args()
    config = credentials()
    if not config.get("OPENMETADATA_JWT_TOKEN") and not all(
        config.get(name) for name in ("OPENMETADATA_VERIFY_EMAIL", "OPENMETADATA_VERIFY_PASSWORD")
    ):
        parser.error("Set OPENMETADATA_JWT_TOKEN or the fresh OpenMetadata verification account inputs.")
    trino = TrinoClient("data_analyst", base_url=service_url("trino", 8080))
    result = {"data": run_batch_and_stream(trino, config)}
    result["superset_chart_rows"] = verify_bi(config)
    result["openmetadata"] = verify_governance(config)
    result["monitoring"] = verify_monitoring(config)
    webserver = subprocess.check_output(
        [*COMPOSE, "ps", "--status", "running", "-q", "airflow-webserver"],
        text=True, timeout=20,
    ).strip()
    assert webserver, "The Airflow webserver must remain running throughout full-profile verification."
    assert subprocess.check_output(
        ["docker", "inspect", "--format", "{{.RestartCount}}", webserver], text=True, timeout=20,
    ).strip() == "0", "The Airflow webserver restarted during full-profile verification."
    result["docker"] = json.loads(subprocess.check_output([
        "docker", "info", "--format", '{"architecture":{{json .Architecture}},"cpus":{{.NCPU}},"memory_bytes":{{.MemTotal}}}',
    ], text=True, timeout=20))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    print(args.output.read_text(), flush=True)


if __name__ == "__main__":
    main()
