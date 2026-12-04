"""Acceptance checks against the actual local platform."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest
import requests

from processing.maintenance.iceberg_ops import nessie_get_reference
from processing.trino import TrinoClient
from quality.rules_config import QualityRule, RuleType

pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(os.getenv("STRATUM_RUN_DOCKER_TESTS") != "1", reason="requires a running local Compose stack"),
]


def published_url(service: str, port: int) -> str:
    output = subprocess.check_output(
        ["docker", "compose", "--profile", "full", "port", service, str(port)], text=True
    )
    return "http://" + output.strip()


def test_medallion_reconciles_in_trino():
    trino = TrinoClient("data_analyst", base_url=published_url("trino", 8080))
    bronze_count, bronze_unique = trino.run("SELECT count(*), count(DISTINCT event_id) FROM nessie.bronze.taxi_trips_raw")[0]
    silver_count, silver_unique, silver_total = trino.run(
        "SELECT count(*), count(DISTINCT event_id), sum(total_amount) FROM nessie.silver.taxi_trips_clean"
    )[0]
    gold_count, gold_unique, gold_total = trino.run(
        "SELECT count(*), count(DISTINCT event_id), sum(total_amount) FROM nessie.gold.fact_trips"
    )[0]
    aggregate_count, aggregate_total = trino.run(
        "SELECT sum(trip_count), sum(total_revenue) FROM nessie.gold.agg_daily_revenue"
    )[0]
    assert bronze_count == bronze_unique >= silver_count > 0
    assert silver_count == silver_unique == gold_count == gold_unique == aggregate_count
    assert float(silver_total) == pytest.approx(float(gold_total), abs=0.01)
    assert float(gold_total) == pytest.approx(float(aggregate_total), abs=0.1)


def admin_credentials() -> dict[str, str]:
    file_values = {}
    for line in Path(".env").read_text().splitlines():
        if line.startswith(("STRATUM_ADMIN_USERNAME=", "STRATUM_ADMIN_PASSWORD=")):
            name, _, value = line.partition("=")
            file_values[name] = value.strip('"\'')
    return {
        "username": os.getenv("STRATUM_ADMIN_USERNAME") or file_values.get("STRATUM_ADMIN_USERNAME", "admin"),
        "password": os.getenv("STRATUM_ADMIN_PASSWORD") or file_values.get("STRATUM_ADMIN_PASSWORD", ""),
    }


def login(base: str, credentials: dict[str, str]) -> requests.Session:
    session = requests.Session()
    response = session.post(f"{base}/session", json=credentials, timeout=10)
    assert response.status_code == 200, response.status_code
    session.headers["Authorization"] = "Bearer " + response.json()["token"]
    return session


def test_authenticated_api_data_and_roles():
    base = published_url("backend", 8000) + "/api/v1"
    assert requests.get(f"{base}/datasets", timeout=10).status_code == 401
    viewer_credentials = {"username": f"verify-{uuid.uuid4().hex[:10]}", "password": uuid.uuid4().hex}
    engineer_credentials = {"username": f"verify-{uuid.uuid4().hex[:10]}", "password": uuid.uuid4().hex}
    with login(base, admin_credentials()) as admin:
        assert admin.get(f"{base}/datasets", timeout=20).json()["total"] > 0
        response = admin.get(f"{base}/datasets/gold/fact_trips", timeout=20)
        assert response.status_code == 200, response.text
        detail = response.json()
        snapshots = detail["snapshots"]
        assert snapshots and isinstance(snapshots[0]["snapshot_id"], str)
        response = admin.get(
            f"{base}/datasets/gold/fact_trips/preview",
            params={"snapshot_id": snapshots[0]["snapshot_id"], "limit": 2}, timeout=20,
        )
        assert response.status_code == 200, response.text
        assert len(response.json()["rows"]) == 2

        response = admin.post(f"{base}/queries", json={"sql": "SELECT count(*) AS trips FROM nessie.gold.fact_trips"}, timeout=10)
        assert response.status_code == 201, response.text
        query = response.json()
        deadline = time.monotonic() + 15
        while query["status"] in ("queued", "running") and time.monotonic() < deadline:
            poll = admin.get(f"{base}/queries/{query['id']}", timeout=10)
            assert poll.status_code == 200, poll.text
            query = poll.json()
        assert query["status"] == "finished", query
        assert query["rows"][0][0] > 0
        exported = admin.get(f"{base}/queries/{query['id']}/csv", timeout=10)
        assert exported.status_code == 200 and exported.text.startswith("trips")
        assert admin.post(f"{base}/queries", json={"sql": "SELECT 1; SELECT 2"}, timeout=10).status_code == 422
        submitted = admin.post(
            f"{base}/queries", json={"sql": "SELECT * FROM nessie.gold.fact_trips"}, timeout=10,
        )
        assert submitted.status_code == 201, submitted.text
        cancel = admin.delete(f"{base}/queries/{submitted.json()['id']}", timeout=12)
        assert cancel.status_code == 200, cancel.text
        assert cancel.json()["status"] in ("canceled", "finished"), cancel.text
        assert admin.post(
            f"{base}/users", json={**viewer_credentials, "role": "viewer"}, timeout=10
        ).status_code == 201
        assert admin.post(
            f"{base}/users", json={**engineer_credentials, "role": "data_engineer"}, timeout=10
        ).status_code == 201

    with login(base, engineer_credentials) as engineer:
        expiry = engineer.post(f"{base}/pipelines/iceberg_maintenance/runs", json={
            "conf": {"table": "nessie.gold.fact_trips", "action": "expire_metadata"},
        }, timeout=10)
        assert expiry.status_code == 403, expiry.text

    with login(base, viewer_credentials) as viewer:
        response = viewer.get(f"{base}/datasets", timeout=20)
        assert response.status_code == 200, response.text
        assert response.json()["items"] and all(item["schema_name"] == "gold" for item in response.json()["items"])
        assert viewer.get(f"{base}/datasets/bronze/taxi_trips_raw", timeout=20).status_code == 404
        assert viewer.get(f"{base}/users", timeout=10).status_code == 403
        assert viewer.post(f"{base}/queries", json={"sql": "SELECT 1"}, timeout=10).status_code == 403
        assert viewer.delete(f"{base}/session", timeout=10).status_code == 204
        assert viewer.get(f"{base}/session", timeout=10).status_code == 401


def test_failed_silver_gate_prevents_gold_commit():
    trino = TrinoClient("data_analyst", base_url=published_url("trino", 8080))
    query = 'SELECT snapshot_id FROM nessie.gold."fact_trips$snapshots" ORDER BY committed_at DESC LIMIT 1'
    before = trino.run(query)
    run = subprocess.run(
        [
            "docker", "compose", "--profile", "core", "exec", "-T", "-e",
            "QUALITY_RULES_FILE=/opt/stratum/tests/fixtures/block_gold_rules.json", "spark-master",
            "/opt/spark/bin/spark-submit", "/opt/stratum/processing/batch_pipeline.py",
            "--stage", "gold", "--run-id", "verify-silver-gate-" + uuid.uuid4().hex[:10],
        ],
        capture_output=True, text=True, timeout=120,
    )
    assert run.returncode != 0
    output = run.stdout + run.stderr
    assert "Quality gate BLOCKED downstream publication" in output, output[-4000:]
    assert trino.run(query) == before


@pytest.mark.parametrize("entry_point", ["cli", "airflow"])
def test_blocked_gold_preserves_published_release(entry_point):
    if entry_point == "airflow" and not subprocess.check_output(
        ["docker", "compose", "--profile", "full", "ps", "--status", "running", "-q", "airflow-scheduler"],
        text=True,
    ).strip():
        pytest.skip("requires the orchestration profile")

    trino = TrinoClient("data_analyst", base_url=published_url("trino", 8080))
    query = 'SELECT snapshot_id FROM nessie.gold."agg_daily_revenue$snapshots" ORDER BY committed_at DESC LIMIT 1'
    before = trino.run(query)
    snapshot_id = int(before[0][0])
    nessie_uri = published_url("nessie", 19120) + "/api/v2"
    ref = subprocess.check_output(
        ["docker", "compose", "--profile", "core", "exec", "-T", "spark-master", "printenv", "NESSIE_DEFAULT_REF"],
        text=True,
    ).strip()
    original_head = nessie_get_reference(ref, nessie_uri)["hash"]

    # The rule passes on the published aggregate and blocks only after reading the staged overwrite.
    rule_id = "block_staged_gold_" + uuid.uuid4().hex[:12]
    rule = QualityRule(
        rule_id=rule_id, name="Detect a different Gold snapshot", rule_type=RuleType.CUSTOM_SQL,
        dataset="nessie.gold.agg_daily_revenue",
        params={"sql": "SELECT COUNT(*) FROM nessie.gold.agg_daily_revenue.refs "
                       f"WHERE name = 'main' AND snapshot_id <> {snapshot_id}"},
    )
    with TemporaryDirectory(dir="tests/fixtures", prefix="gold-rule-") as directory:
        fixture = Path(directory)
        fixture.chmod(0o755)
        (fixture / "rules.json").write_text(f"[{rule.model_dump_json()}]", encoding="utf-8")
        mounted = f"/opt/stratum/tests/fixtures/{fixture.name}"
        rules_env = f"QUALITY_RULES_FILE={mounted}/rules.json"
        if entry_point == "airflow":
            # The DAG validates raw input paths even when only its Gold task is invoked.
            subprocess.run(
                [sys.executable, "-m", "scripts.fetch_sample_data", "--synthetic", "--rows", "1",
                 "--raw-dir", str(fixture / "synthetic")],
                check=True, timeout=60,
            )
            command = [
                "docker", "compose", "--profile", "full", "exec", "-T", "-e", rules_env,
                "-e", f"STRATUM_RAW_DIR={mounted}",
                "airflow-scheduler", "airflow", "tasks", "test", "taxi_batch", "publish_gold",
                datetime.now(timezone.utc).isoformat(),
            ]
        else:
            command = [
                "docker", "compose", "--profile", "core", "exec", "-T", "-e", rules_env, "spark-master",
                "/opt/spark/bin/spark-submit", "/opt/stratum/processing/batch_pipeline.py",
                "--stage", "gold", "--run-id", rule_id,
            ]
        result = subprocess.run(command, capture_output=True, text=True, timeout=300)

    output = result.stdout + result.stderr
    assert result.returncode != 0 and "Quality gate BLOCKED downstream publication" in output, output[-5000:]
    assert rule_id in output, output[-5000:]
    statement = f"SELECT observed_value FROM quality_rule_results WHERE rule_id = '{rule_id}'"
    observed = subprocess.check_output(
        [
            "docker", "compose", "--profile", "core", "exec", "-T", "postgres", "sh", "-c",
            'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -At -c "$1"', "sh", statement,
        ],
        text=True,
    ).strip()
    assert observed == "violations=1"
    assert nessie_get_reference(ref, nessie_uri)["hash"] == original_head
    assert trino.run(query) == before


def test_gold_publish_recovers_from_partial_writes_and_checks_expected_head():
    result = subprocess.run(
        [
            "docker", "compose", "--profile", "core", "exec", "-T", "spark-master",
            "/opt/spark/bin/spark-submit", "--conf", "spark.cores.max=1",
            "/opt/stratum/tests/end_to_end/gold_publication_scenario.py",
        ],
        capture_output=True, text=True, timeout=600,
    )
    assert result.returncode == 0, (result.stdout + result.stderr)[-6000:]
