"""Verify the Trino client's opt-in TLS and service authentication."""

from unittest.mock import Mock

import pytest
import requests

from processing.trino import TrinoClient, TrinoError


def test_shared_credentials_use_https_for_every_statement_request(monkeypatch, tmp_path):
    password = tmp_path / "password"
    password.write_text("fixture-console-password\n", encoding="utf-8")
    ca = tmp_path / "ca.pem"
    monkeypatch.setenv("TRINO_AUTH_USERNAME", "stratum_console")
    monkeypatch.setenv("TRINO_AUTH_PASSWORD_FILE", str(password))
    monkeypatch.setenv("TRINO_CA_CERT", str(ca))
    request = Mock(spec=requests.request)
    monkeypatch.setattr(requests, "request", request)

    client = TrinoClient("data_analyst", base_url="https://trino:8443")
    next_uri = "https://trino:8443/v1/statement/executing/query/token/1"
    client.start("SELECT 1")
    client.poll(next_uri)
    client.cancel(next_uri)
    assert [call.args[0] for call in request.call_args_list] == ["POST", "GET", "DELETE"]
    for call in request.call_args_list:
        assert call.args[1].startswith("https://trino:8443/v1/statement")
        assert call.kwargs["headers"]["X-Trino-User"] == "data_analyst"
        assert call.kwargs["auth"] == ("stratum_console", "fixture-console-password")
        assert call.kwargs["verify"] == str(ca)
        assert not call.kwargs["allow_redirects"]


def test_shared_credentials_reject_http(monkeypatch):
    monkeypatch.setenv("TRINO_AUTH_USERNAME", "stratum_console")
    monkeypatch.setenv("TRINO_AUTH_PASSWORD", "fixture-console-password")
    with pytest.raises(TrinoError, match="HTTPS Trino URL"):
        TrinoClient("data_analyst", base_url="http://trino:8080")


def test_local_http_keeps_header_identity(monkeypatch):
    for name in ("TRINO_AUTH_USERNAME", "TRINO_AUTH_PASSWORD", "TRINO_AUTH_PASSWORD_FILE", "TRINO_CA_CERT"):
        monkeypatch.delenv(name, raising=False)
    client = TrinoClient("data_analyst", base_url="http://trino:8080")
    assert client.headers["X-Trino-User"] == "data_analyst"
    assert client.auth is None
    assert client.ca_cert is None
