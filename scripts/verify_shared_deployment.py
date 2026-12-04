"""Verify a disposable shared deployment, or its Compose configuration alone."""

import argparse
import json
import os
import secrets
import ssl
import subprocess
import sys
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.request import HTTPSHandler, ProxyHandler, Request, build_opener

ROOT = Path(__file__).resolve().parents[1]
ADMIN = "stratum_admin"
GOLD = "nessie.gold.shared_role_check"
QUARANTINE = "nessie.quarantine.shared_role_check"
NETWORKS = {
    "postgres": {"platform-db", "catalog-db"},
    "minio": {"storage"},
    "minio-init": {"storage"},
    "nessie": {"catalog-db", "catalog"},
    "trino": {"catalog", "query", "storage"},
    "backend": {"console", "platform-db", "query"},
    "frontend": {"console", "edge"},
    "verify": {"query"},
}


def check_config(config: dict) -> None:
    services = config["services"]
    assert set(services) == set(NETWORKS)
    for service, networks in NETWORKS.items():
        entry = services[service]
        assert set(entry["networks"]) == networks
        assert "network_mode" not in entry
        assert not entry.get("privileged")
        if service != "frontend":
            assert not entry.get("ports"), f"{service} must stay internal"
    [port] = services["frontend"]["ports"]
    assert port["host_ip"] == "127.0.0.1"
    assert port["target"] == 8443
    assert port["protocol"] == "tcp"
    assert {name for name, net in config["networks"].items() if not net.get("internal")} == {"edge"}

    def service_secrets(name: str) -> set[str]:
        return {secret["source"] for secret in services[name]["secrets"]}

    assert service_secrets("frontend") == {"ingress_cert", "ingress_key"}
    assert service_secrets("backend") == {
        "platform_db_password", "bootstrap_admin_password", "trino_console_password", "trino_ca",
    }
    assert service_secrets("trino") == {
        "trino_ca", "trino_internal_secret", "trino_password_db", "trino_pem", "trino_s3_password",
    }
    assert service_secrets("minio") == {"minio_password"}
    assert service_secrets("nessie") == {"nessie_db_password"}
    assert services["backend"]["environment"]["TRINO_URL"] == "https://trino:8443"
    warehouse = json.loads((ROOT / "infrastructure/shared/warehouse-policy.json").read_text(encoding="ascii"))
    assert {statement["Resource"] for statement in warehouse["Statement"]} == {
        "arn:aws:s3:::lakehouse", "arn:aws:s3:::lakehouse/warehouse/*",
    }
    print("Shared deployment configuration checks passed.", flush=True)


class Console:
    def __init__(self, origin: str, ca: Path) -> None:
        self.origin = origin
        self.opener = build_opener(
            ProxyHandler({}), HTTPSHandler(context=ssl.create_default_context(cafile=str(ca))),
        )

    def call(
        self, path: str, *, method: str = "GET", status: int = 200, token: str = "", data: dict | None = None,
    ):
        headers = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        body = None
        if data is not None:
            body = json.dumps(data).encode()
            headers["Content-Type"] = "application/json"
        request = Request(self.origin + path, data=body, headers=headers, method=method)
        try:
            response = self.opener.open(request, timeout=15)
        except HTTPError as error:
            response = error
        with response:
            assert response.status == status, f"{method} {path} returned {response.status}, expected {status}"
            if response.headers.get_content_type() == "application/json":
                return json.load(response)

    def login(self, username: str, password: str, status: int = 200) -> dict:
        return self.call(
            "/api/v1/session", method="POST", status=status, data={"username": username, "password": password},
        )

    def query(self, token: str, sql: str) -> dict:
        result = self.call("/api/v1/queries", method="POST", status=201, token=token, data={"sql": sql})
        deadline = time.monotonic() + 100
        while result["status"] in {"queued", "running"}:
            assert time.monotonic() < deadline, "Console query timed out"
            result = self.call(f"/api/v1/queries/{result['id']}", token=token)
        return result


def check_api(console: Console, admin_token: str) -> None:
    console.call("/api/v1/datasets", status=401)
    tokens = {}
    for role in ("data_analyst", "viewer", "data_engineer"):
        username = f"check_{role}"
        password = secrets.token_urlsafe(32)
        created = console.call(
            "/api/v1/users", method="POST", status=201, token=admin_token,
            data={"username": username, "role": role, "password": password},
        )
        assert created["role"] == role
        login = console.login(username, password)
        assert login["user"]["role"] == role
        tokens[role] = login["token"]

    analyst = tokens["data_analyst"]
    viewer = tokens["viewer"]
    engineer = tokens["data_engineer"]
    console.call("/api/v1/users", token=admin_token)
    console.call("/api/v1/users", status=403, token=analyst)

    for token, identity in ((admin_token, "stratum_read"), (engineer, "stratum_read"), (analyst, "data_analyst")):
        result = console.query(token, "SELECT current_user")
        assert (result["status"], result["rows"]) == ("finished", [[identity]]), result["error"]
    result = console.query(analyst, f"SELECT id FROM {GOLD} ORDER BY id")
    assert (result["status"], result["rows"]) == ("finished", [[1], [2]]), result["error"]
    result = console.query(analyst, f"SELECT id FROM {QUARANTINE}")
    assert result["status"] == "failed" and "Access Denied" in result["error"]
    result = console.query(engineer, f"SELECT id FROM {QUARANTINE}")
    assert (result["status"], result["rows"]) == ("finished", [[1]]), result["error"]
    console.call(
        "/api/v1/queries", method="POST", status=422, token=admin_token, data={"sql": f"INSERT INTO {GOLD} VALUES (3)"},
    )

    console.call("/api/v1/queries", method="POST", status=403, token=viewer, data={"sql": "SELECT 1"})
    preview = console.call("/api/v1/datasets/gold/shared_role_check/preview", token=viewer)
    assert sorted(preview["rows"]) == [[1], [2]]
    console.call("/api/v1/datasets/silver/shared_role_check/preview", status=404, token=viewer)
    print("Management API role checks passed.", flush=True)


def verify(directory: Path, config_only: bool) -> None:
    folder = directory / "credentials"
    subprocess.run([sys.executable, ROOT / "infrastructure/shared/bootstrap.py", folder], check=True)
    for hostname, certificate in (("localhost", "ingress_cert"), ("trino", "trino_pem")):
        subprocess.run(
            ["openssl", "verify", "-x509_strict", "-verify_hostname", hostname,
             "-CAfile", folder / "trino_ca", folder / certificate],
            check=True, stdout=subprocess.DEVNULL,
        )
    print("Shared deployment TLS certificate validation passed.", flush=True)
    project = "stratum-shared-verify-" + secrets.token_hex(6)
    env = os.environ | {
        "COMPOSE_PROFILES": "",
        "STRATUM_SHARED_SECRETS_DIR": str(folder),
        "STRATUM_SHARED_BIND_ADDRESS": "127.0.0.1",
        "STRATUM_SHARED_HTTPS_PORT": "0",
    }
    command = ["docker", "compose", "--env-file", "/dev/null", "-f", "compose.shared.yaml", "-p", project]

    def compose(*args: str, check: bool = True, **kwargs):
        return subprocess.run([*command, *args], cwd=ROOT, env=env, check=check, text=True, **kwargs)

    config = compose("--profile", "verify", "config", "--format", "json", capture_output=True)
    check_config(json.loads(config.stdout))
    if config_only:
        return
    try:
        compose("up", "--build", "--wait", "--wait-timeout", "360")
        compose("--profile", "verify", "run", "--rm", "-T", "--no-deps", "verify")
        published = compose("port", "frontend", "8443", capture_output=True).stdout.strip()
        console = Console(f"https://{published}", folder / "trino_ca")
        console.call("/healthz")
        bootstrap = (folder / "bootstrap_admin_password").read_text(encoding="ascii").strip()
        old_token = console.login(ADMIN, bootstrap)["token"]
        next_password = secrets.token_urlsafe(48)
        compose("exec", "-T", "backend", "python", "-m", "backend.rotate_admin", "--stdin", input=next_password + "\n")
        console.login(ADMIN, bootstrap, status=401)
        console.call("/api/v1/session", status=401, token=old_token)
        admin = console.login(ADMIN, next_password)
        assert admin["user"]["role"] == "admin"
        print("Bootstrap password rotation and session revocation passed.", flush=True)
        check_api(console, admin["token"])
    except (AssertionError, OSError, subprocess.CalledProcessError):
        compose("ps", "--all", check=False)
        compose("logs", "--tail=50", check=False)
        raise
    finally:
        compose("--profile", "verify", "down", "--volumes", check=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config-only", action="store_true", help="Validate Compose without starting containers.")
    args = parser.parse_args()
    with TemporaryDirectory(prefix="stratum-shared-") as working:
        verify(Path(working), args.config_only)


if __name__ == "__main__":
    main()
