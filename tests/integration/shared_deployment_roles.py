"""Exercise authenticated Trino roles from the shared project's query network."""

import time
from pathlib import Path
from urllib.parse import urlsplit

import requests

TRINO = "https://trino:8443"
GOLD = "nessie.gold.shared_role_check"
SILVER = "nessie.silver.shared_role_check"
QUARANTINE = "nessie.quarantine.shared_role_check"
SECRETS = Path("/run/secrets")


def client(username: str | None = None, secret: str | None = None) -> requests.Session:
    session = requests.Session()
    session.trust_env = False
    session.verify = str(SECRETS / "trino_ca")
    if username and secret:
        session.auth = (username, (SECRETS / secret).read_text(encoding="ascii").strip())
        session.headers["X-Trino-User"] = username
    return session


def statement(session: requests.Session, sql: str, error: str | None = None) -> list:
    deadline = time.monotonic() + 100
    response = session.post(f"{TRINO}/v1/statement", data=sql, timeout=10, allow_redirects=False)
    rows = []
    while True:
        assert response.status_code == 200, f"Trino statement status was {response.status_code}"
        result = response.json()
        failure = result.get("error", {})
        if failure:
            assert failure["errorName"] == error, f"Unexpected Trino error: {failure['message']}"
            return rows
        rows.extend(result.get("data", []))
        next_uri = result.get("nextUri")
        if not next_uri:
            assert not error, "Trino accepted the statement that the policy should deny"
            return rows
        assert time.monotonic() < deadline, "Trino statement timed out"
        next_page = urlsplit(next_uri)
        assert next_page.path.startswith("/v1/statement/")
        query = f"?{next_page.query}" if next_page.query else ""
        response = session.get(TRINO + next_page.path + query, timeout=12, allow_redirects=False)


def main() -> None:
    with (
        client() as unauthenticated,
        client("data_engineer", "trino_engineer_password") as engineer,
        client("data_analyst", "trino_analyst_password") as analyst,
        client("viewer", "trino_viewer_password") as viewer,
    ):
        denied = unauthenticated.post(
            f"{TRINO}/v1/statement", data="SELECT 1", headers={"X-Trino-User": "data_engineer"},
            timeout=10, allow_redirects=False,
        )
        assert denied.status_code == 401, "Trino must authenticate the statement user"
        assert statement(engineer, "SELECT current_user") == [["data_engineer"]]
        assert statement(analyst, "SELECT current_user") == [["data_analyst"]]
        assert statement(viewer, "SELECT current_user") == [["viewer"]]

        for table in (GOLD, SILVER, QUARANTINE):
            statement(engineer, f"CREATE SCHEMA {table.rsplit('.', 1)[0]}")
            statement(engineer, f"CREATE TABLE {table} AS SELECT 1 AS id")
        statement(engineer, f"INSERT INTO {GOLD} VALUES (2)")
        assert statement(engineer, f"SELECT id FROM {QUARANTINE}") == [[1]]
        assert statement(analyst, f"SELECT id FROM {GOLD} ORDER BY id") == [[1], [2]]
        assert statement(analyst, f"SELECT id FROM {SILVER}") == [[1]]
        statement(analyst, f"INSERT INTO {GOLD} VALUES (3)", error="PERMISSION_DENIED")
        statement(analyst, f"SELECT id FROM {QUARANTINE}", error="PERMISSION_DENIED")
        assert statement(viewer, f"SELECT id FROM {GOLD} ORDER BY id") == [[1], [2]]
        statement(viewer, f"SELECT id FROM {SILVER}", error="PERMISSION_DENIED")
    print("Authenticated Trino role checks passed.")


if __name__ == "__main__":
    main()
