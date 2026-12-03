"""Bootstrap local secrets in an ignored .env without replacing configured values."""

import base64
import fcntl
import os
import secrets
import tempfile
from pathlib import Path


def configure(root: Path) -> None:
    target = root / ".env"
    current = target.read_text() if target.exists() else (root / ".env.example").read_text()
    values = {
        key.strip(): value.strip()
        for line in current.splitlines() if line.strip() and not line.lstrip().startswith("#") and "=" in line
        for key, value in [line.split("=", 1)]
    }
    generated = {
        "S3_SECRET_KEY": secrets.token_urlsafe(32),
        "POSTGRES_PASSWORD": secrets.token_urlsafe(32),
        "STRATUM_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "AIRFLOW__CORE__FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode(),
        "AIRFLOW__WEBSERVER__SECRET_KEY": secrets.token_urlsafe(32),
        "SUPERSET_SECRET_KEY": secrets.token_urlsafe(48),
        "SUPERSET_ADMIN_PASSWORD": secrets.token_urlsafe(24),
        "GRAFANA_ADMIN_PASSWORD": secrets.token_urlsafe(24),
    }
    missing = {name: value for name, value in generated.items() if not values.get(name)}
    if not target.exists() or missing:
        lines = [line for line in current.splitlines() if line.split("=", 1)[0].strip() not in missing]
        lines.extend(f"{name}={value}" for name, value in missing.items())
        with tempfile.NamedTemporaryFile(mode="w", dir=root, prefix=".env.", suffix=".local", delete=False) as stream:
            stream.write("\n".join(lines) + "\n")
        os.replace(stream.name, target)


def main() -> None:
    root = Path(__file__).resolve().parents[1]
    directory = os.open(root, os.O_RDONLY)
    try:
        fcntl.flock(directory, fcntl.LOCK_EX)
        configure(root)
    finally:
        os.close(directory)


if __name__ == "__main__":
    main()
