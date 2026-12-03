"""Restart a local worker and reconcile the already committed data."""

import os
import subprocess

import pytest


pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(os.getenv("STRATUM_RUN_FAULT_TESTS") != "1", reason="requires a disposable Compose stack"),
]
COMPOSE = ["docker", "compose", "--profile", "core"]


def fingerprint() -> str:
    return subprocess.check_output(
        [
            *COMPOSE, "exec", "-T", "trino", "trino", "--user", "data_analyst",
            "--output-format", "TSV", "--execute",
            "SELECT count(*), count(DISTINCT event_id), to_hex(checksum(event_id)) FROM nessie.gold.fact_trips",
        ],
        text=True, timeout=30,
    ).strip()


def test_worker_restart_preserves_gold_and_accepts_new_jobs() -> None:
    before = fingerprint()
    assert before and not before.startswith("0\t")
    subprocess.run([*COMPOSE, "restart", "spark-worker"], check=True, timeout=60)
    subprocess.run([*COMPOSE, "up", "-d", "--wait", "spark-worker"], check=True, timeout=120)
    subprocess.run(["bash", "scripts/smoke_core.sh"], check=True, timeout=120)
    assert fingerprint() == before


def test_object_storage_restart_preserves_committed_gold() -> None:
    before = fingerprint()
    assert before
    subprocess.run([*COMPOSE, "stop", "minio"], check=True, timeout=45)
    try:
        running = subprocess.check_output([*COMPOSE, "ps", "--status", "running", "--services"], text=True)
        assert "minio" not in running.splitlines()
    finally:
        subprocess.run([*COMPOSE, "up", "-d", "--wait", "minio"], check=True, timeout=90)
    assert fingerprint() == before
