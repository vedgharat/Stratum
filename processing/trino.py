"""Trino statement client shared by pipeline checks and the platform API."""

from __future__ import annotations

import os
import time
from typing import Any
from urllib.parse import urlsplit

import requests

from ingestion.config import get_settings, secret_from_env


class TrinoError(RuntimeError):
    pass


class TrinoClient:
    def __init__(self, user: str, timeout: float = 130, base_url: str | None = None) -> None:
        config = get_settings().trino
        self.base_url = (base_url or os.getenv("TRINO_URL") or f"http://{config.host}:{config.port}").rstrip("/")
        self.user = user
        self.timeout = timeout
        self.ca_cert = os.getenv("TRINO_CA_CERT")
        username = os.getenv("TRINO_AUTH_USERNAME", "")
        password = secret_from_env("TRINO_AUTH_PASSWORD")
        if bool(username) != bool(password):
            raise TrinoError("Configure both the Trino authentication username and password.")
        if (username or self.ca_cert) and urlsplit(self.base_url).scheme != "https":
            raise TrinoError("Configure an HTTPS Trino URL when using TLS or authentication.")
        self.auth = (username, password) if username else None

    @property
    def headers(self) -> dict[str, str]:
        return {"X-Trino-User": self.user, "X-Trino-Source": "stratum", "X-Trino-Time-Zone": "UTC"}

    def _request(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        try:
            response = requests.request(
                method, url, headers=self.headers, auth=self.auth, verify=self.ca_cert,
                allow_redirects=False, **kwargs,
            )
            response.raise_for_status()
            return response
        except requests.RequestException as exc:
            raise TrinoError("The Trino coordinator did not accept the request.") from exc

    def _statement_url(self, next_uri: str) -> str:
        uri = urlsplit(next_uri)
        if not uri.path.startswith("/v1/statement/") or uri.fragment:
            raise TrinoError("Trino returned an invalid statement URL.")
        query = f"?{uri.query}" if uri.query else ""
        return self.base_url + uri.path + query

    def start(self, sql: str) -> dict[str, Any]:
        return self._request("POST", f"{self.base_url}/v1/statement", data=sql.encode(), timeout=10).json()

    def poll(self, next_uri: str) -> dict[str, Any]:
        return self._request("GET", self._statement_url(next_uri), timeout=12).json()

    def cancel(self, next_uri: str) -> None:
        self._request("DELETE", self._statement_url(next_uri), timeout=10)

    def run(self, sql: str, max_rows: int = 10_000) -> list[tuple[Any, ...]]:
        deadline = time.monotonic() + self.timeout
        page = self.start(sql)
        rows: list[tuple[Any, ...]] = []
        while True:
            if error := page.get("error"):
                raise TrinoError(error.get("message", "The query failed."))
            next_uri = page.get("nextUri")
            rows.extend(map(tuple, page.get("data", ())))
            if len(rows) >= max_rows or time.monotonic() >= deadline:
                if next_uri:
                    self.cancel(next_uri)
                if len(rows) >= max_rows:
                    return rows[:max_rows]
                raise TrinoError("The query exceeded the configured timeout.")
            if not next_uri:
                return rows
            page = self.poll(next_uri)
