"""Destructive recovery checks confined to newly created Compose projects."""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import subprocess
import time
import uuid
from contextlib import closing, contextmanager
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import ZipFile

import boto3
import pytest
from botocore.config import Config
from recovery_scenario import BACKUP_CHECKPOINT, BRONZE_CHECKPOINT_DIR, RESULT_PREFIX, WRITE_MARKER

pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(os.getenv("STRATUM_RUN_RECOVERY_TESTS") != "1", reason="requires isolated Docker projects"),
]

REPO_ROOT = Path(__file__).resolve().parents[2]
SCENARIO = "/opt/stratum/tests/fault_injection/recovery_scenario.py"
DATABASES = ("stratum_platform", "nessie")
BUCKETS = ("lakehouse", "quarantine", "checkpoints")
DOCKER_SETTINGS = (
    "PATH", "HOME", "TMPDIR", "XDG_RUNTIME_DIR", "SSH_AUTH_SOCK",
    "DOCKER_CONFIG", "DOCKER_CONTEXT", "DOCKER_HOST", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH",
)


class RecoveryProject:
    def __init__(self, directory: Path, name: str):
        self.name = f"stratum-recovery-{name}-{uuid.uuid4().hex[:12]}"
        self.s3_secret = secrets.token_urlsafe(32)
        self.pg_password = secrets.token_urlsafe(32)
        self.env_file = directory / f"{self.name}.env"
        self.env_file.write_text(
            f"S3_SECRET_KEY={self.s3_secret}\nPOSTGRES_PASSWORD={self.pg_password}\n"
            "POSTGRES_HOST_PORT=0\nS3_HOST_PORT=0\nMINIO_CONSOLE_HOST_PORT=0\n"
            "NESSIE_HOST_PORT=0\nSPARK_UI_HOST_PORT=0\nKAFKA_HOST_PORT=0\n"
        )
        self.env_file.chmod(0o600)
        self.docker_env = {key: os.environ[key] for key in DOCKER_SETTINGS if key in os.environ}
        self.options = (
            "--project-directory", str(REPO_ROOT), "--project-name", self.name,
            "--env-file", str(self.env_file), "-f", str(REPO_ROOT / "compose.yaml"),
            "--profile", "core", "--profile", "streaming",
        )

    def _redact(self, data: bytes) -> str:
        return data.decode(errors="replace").replace(self.s3_secret, "[redacted]").replace(
            self.pg_password, "[redacted]"
        )

    def docker(self, *args: str, timeout=120, stdin=None, stdout=subprocess.PIPE, stderr=subprocess.PIPE) -> str:
        result = subprocess.run(
            ["docker", *args], cwd=REPO_ROOT, env=self.docker_env,
            stdin=stdin, stdout=stdout, stderr=stderr, timeout=timeout,
        )
        if result.returncode:
            logs = self._redact((result.stdout or b"") + (result.stderr or b""))
            pytest.fail(f"Docker {args[0]} failed in {self.name} with code {result.returncode}\n{logs[-8_000:]}")
        return self._redact(result.stdout or b"").strip()

    def compose(self, *args: str, **options) -> str:
        return self.docker("compose", *self.options, *args, **options)

    def spark(self, action: str, *, detached: bool = False) -> str:
        service = "spark-master" if action.startswith("backup-") else "streaming"
        lifecycle = ("-d", "--name", f"{self.name}-driver") if detached else ("--rm",)
        submit = (
            'exec /opt/spark/bin/spark-submit --conf "spark.driver.host=$(hostname -i)" '
            '--conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=1 "$@"'
        )
        return self.compose("run", "--no-deps", "-T", *lifecycle, service,
                            "/bin/bash", "-ec", submit, "spark-submit", SCENARIO, action, timeout=360)

    def postgres(self, *args: str, **options) -> str:
        return self.compose(
            "exec", "-T", "postgres", "sh", "-ec",
            'PGPASSWORD="$POSTGRES_PASSWORD" exec "$@" --host 127.0.0.1 --username "$POSTGRES_USER"',
            "postgres-client", *args, **options,
        )

    def s3(self):
        endpoint = self.compose("port", "minio", "9000")
        assert urlsplit(f"http://{endpoint}").hostname == "127.0.0.1", endpoint
        return boto3.client(
            "s3", endpoint_url=f"http://{endpoint}", region_name="us-east-1",
            aws_access_key_id="stratum", aws_secret_access_key=self.s3_secret,
            config=Config(connect_timeout=5, read_timeout=15, proxies={}),
        )


@contextmanager
def isolated_project(directory: Path, name: str):
    project = RecoveryProject(directory, name)
    try:
        yield project
    finally:
        project.compose("down", "--volumes", "--remove-orphans", timeout=120)
        project.env_file.unlink()


def result_from(output: str) -> dict:
    assert (lines := [line for line in output.splitlines() if line.startswith(RESULT_PREFIX)]), output[-4_000:]
    assert len(lines) == 1, lines
    return json.loads(lines[0].removeprefix(RESULT_PREFIX))


def wait_for_uncommitted_batch(project: RecoveryProject, container: str) -> None:
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        output = project.docker("logs", "--tail", "120", container, timeout=10, stderr=subprocess.STDOUT)
        if WRITE_MARKER in output:
            return
        if project.docker("inspect", "--format", "{{.State.Running}}", container, timeout=10) != "true":
            break
        time.sleep(1)
    pytest.fail(f"Driver did not reach the checkpoint commit boundary\n{output[-4_000:]}")


def object_bytes(s3, bucket: str, key: str) -> bytes:
    with closing(s3.get_object(Bucket=bucket, Key=key)["Body"]) as body:
        return body.read()


def bronze_checkpoint_ledger(s3) -> dict[str, str]:
    prefix = f"{BRONZE_CHECKPOINT_DIR}/"
    ledger = {}
    result = s3.list_objects_v2(Bucket="checkpoints", Prefix=prefix)
    for item in result.get("Contents", []):
        key = item["Key"]
        entry = key.removeprefix(prefix)
        log, _, batch = entry.partition("/")
        if log in ("offsets", "commits") and batch.isdecimal():
            ledger[entry] = hashlib.sha256(object_bytes(s3, "checkpoints", key)).hexdigest()
    return ledger


def test_spark_and_kafka_crash_during_microbatch(tmp_path):
    started = time.monotonic()
    with isolated_project(tmp_path, "stream") as project:
        project.compose("up", "-d", "--wait", "spark-worker", "kafka", timeout=240)
        project.compose("exec", "-T", "spark-master", "python", SCENARIO, "produce-initial")
        baseline = result_from(project.spark("stream-initial"))
        s3 = project.s3()
        initial = bronze_checkpoint_ledger(s3)
        assert set(initial) == {"offsets/0", "commits/0"}, initial

        project.compose("exec", "-T", "spark-master", "python", SCENARIO, "produce-pending")
        container = project.spark("stream-interrupt", detached=True)
        try:
            wait_for_uncommitted_batch(project, container)
            interrupted = bronze_checkpoint_ledger(s3)
            assert set(interrupted) == {*initial, "offsets/1"}, interrupted
            assert {entry: interrupted[entry] for entry in initial} == initial
            kafka = project.compose("ps", "--quiet", "kafka")
            assert kafka
            project.compose("kill", "--signal", "SIGKILL", "kafka")
            project.docker("kill", "--signal", "SIGKILL", container)
            assert project.docker("wait", container) == "137"
            assert project.docker("wait", kafka) == "137"
        finally:
            project.docker("rm", "--force", container)

        assert bronze_checkpoint_ledger(s3) == interrupted
        project.compose("up", "-d", "--wait", "kafka", timeout=240)
        project.compose("exec", "-T", "spark-master", "python", SCENARIO, "produce-restarted")
        recovered = result_from(project.spark("stream-recover"))
        final = bronze_checkpoint_ledger(s3)
        assert set(final) == {f"{log}/{batch}" for log in ("offsets", "commits") for batch in range(4)}, final
        assert {entry: final[entry] for entry in interrupted} == interrupted
        print(json.dumps({"baseline": baseline, "recovered": recovered, "committed_batches": 4,
                          "elapsed_seconds": round(time.monotonic() - started, 2)}, sort_keys=True))


def object_inventory(s3, archive: ZipFile | None = None) -> dict[str, str]:
    checksums = {}
    for bucket in BUCKETS:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for entry in page.get("Contents", []):
                key = entry["Key"]
                name = f"{bucket}/{key}"
                payload = object_bytes(s3, bucket, key)
                checksums[name] = hashlib.sha256(payload).hexdigest()
                if archive is not None:
                    archive.writestr(name, payload)
    return checksums


def start_backup_storage(project: RecoveryProject):
    project.compose("up", "-d", "--wait", "postgres", "minio", timeout=180)
    project.compose("run", "--rm", "--no-deps", "-T", "minio-init")
    return project.s3()


def test_offline_backup_restore_preserves_references_snapshots_and_objects(tmp_path):
    started = time.monotonic()
    archive = tmp_path / "objects.zip"
    checkpoint_query = (
        "SELECT checkpoint_value FROM ingestion_checkpoints "
        "WHERE connector_name = 'offline-restore' AND dataset_name = 'probe'"
    )
    with isolated_project(tmp_path, "source") as source:
        s3 = start_backup_storage(source)
        source.compose("up", "-d", "--wait", "nessie", timeout=180)
        observed = result_from(source.spark("backup-seed"))
        s3.put_object(Bucket="quarantine", Key="restore/probe.bin", Body=b"rejected\x00\xff")
        s3.put_object(Bucket="checkpoints", Key="restore/probe/offset", Body=b"42\n")
        source.compose("stop", "nessie")
        assert set(source.compose("ps", "--status", "running", "--services").splitlines()) == {"postgres", "minio"}
        checkpoint = source.postgres("psql", "-XAt", "--dbname", DATABASES[0], "--command", checkpoint_query)
        assert checkpoint == BACKUP_CHECKPOINT
        for database in DATABASES:
            with (tmp_path / f"{database}.dump").open("wb") as dump:
                source.postgres("pg_dump", "--format=custom", "--no-owner", "--no-acl",
                                "--dbname", database, stdout=dump)
        with ZipFile(archive, "w") as backup:
            objects = object_inventory(s3, backup)
        assert {key.partition("/")[0] for key in objects} == set(BUCKETS)
        manifest = {"catalog": observed, "objects": objects, "platform_checkpoint": checkpoint}
        (tmp_path / "manifest.json").write_text(json.dumps(manifest, sort_keys=True))

    manifest = json.loads((tmp_path / "manifest.json").read_text())
    with isolated_project(tmp_path, "restore") as target:
        s3 = start_backup_storage(target)
        assert object_inventory(s3) == {}
        assert target.postgres(
            "psql", "-XAt", "--dbname", DATABASES[0], "--command",
            "SELECT to_regclass('public.ingestion_checkpoints') IS NULL",
        ) == "t"
        for database in DATABASES:
            with (tmp_path / f"{database}.dump").open("rb") as dump:
                target.postgres("pg_restore", "--exit-on-error", "--single-transaction", "--no-owner", "--no-acl",
                                "--dbname", database, stdin=dump)
        with ZipFile(archive) as backup:
            for name in backup.namelist():
                bucket, _, key = name.partition("/")
                s3.put_object(Bucket=bucket, Key=key, Body=backup.read(name))

        assert object_inventory(s3) == manifest["objects"]
        assert target.postgres("psql", "-XAt", "--dbname", DATABASES[0], "--command",
                               checkpoint_query) == manifest["platform_checkpoint"]
        target.compose("up", "-d", "--wait", "nessie", timeout=180)
        assert result_from(target.spark("backup-verify")) == manifest["catalog"]
        print(json.dumps({"catalog": manifest["catalog"], "restored_objects": len(manifest["objects"]),
                          "elapsed_seconds": round(time.monotonic() - started, 2)}, sort_keys=True))
