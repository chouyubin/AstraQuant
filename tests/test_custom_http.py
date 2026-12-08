from __future__ import annotations

from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread
from urllib.parse import parse_qs, urlparse

import pytest

from aq_next.data.custom_http import CustomHttpDataService, CustomHttpError
from aq_next.providers.secret_store import ProtectedSecretStore


@contextmanager
def _http_server(response_body, *, status=200):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.server.seen = {
                "method": "GET", "path": self.path,
                "headers": dict(self.headers.items()), "body": b"",
            }
            self._reply(response_body, status)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            self.server.seen = {
                "method": "POST", "path": self.path,
                "headers": dict(self.headers.items()), "body": self.rfile.read(length),
            }
            self._reply(response_body, status)

        def _reply(self, payload, code):
            if isinstance(payload, tuple) and payload[0] == "redirect":
                self.send_response(302)
                self.send_header("Location", payload[1])
                self.end_headers()
                return
            raw = payload if isinstance(payload, bytes) else json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server, f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.fixture
def service(tmp_path, monkeypatch, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    encrypted_values = {}

    def save(store, value):
        encrypted_values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"protected-test-placeholder")

    def read(store):
        return encrypted_values[str(store.path)]

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    return CustomHttpDataService(tmp_path, lease)


def _configuration(base_url, *, method="GET", max_bytes=262144, max_records=500):
    return {
        "base_url": base_url,
        "path": "/v1/bars",
        "method": method,
        "auth_mode": "api_key_header",
        "auth_header": "X-API-Key",
        "timeout_seconds": 5,
        "records_path": "data.items",
        "field_mapping": {
            "symbol": "ticker",
            "timestamp": "time",
            "open": "o",
            "high": "h",
            "low": "l",
            "close": "c",
            "volume": "v",
            "research_sector": "sector.name",
        },
        "timestamp_unit": "ISO8601",
        "timezone": "Asia/Shanghai",
        "price_unit": "CNY_PER_SHARE",
        "volume_unit": "SHARES",
        "max_response_bytes": max_bytes,
        "max_records": max_records,
    }


def _save(service, base_url, **overrides):
    config = _configuration(base_url, **overrides)
    return service.execute("save", {
        "command_key": "test-custom-http-save",
        "configuration": config,
        "credentials": {"api_key": "unit-test-secret"},
    })


def test_status_and_get_read_use_protected_credentials_and_map_records(service):
    payload = {
        "data": {"items": [{
            "ticker": "600000.SH", "time": "2026-10-19T09:30:00",
            "o": 10.2, "h": 10.5, "l": 10.1, "c": 10.4, "v": 1200,
            "sector": {"name": "finance"},
        }]},
    }
    with _http_server(payload) as (server, base_url):
        saved = _save(service, base_url)
        status = service.execute("status", {})
        result = service.execute("read", {"request": {"symbol": "600000.SH", "params": {"limit": 1}}})

    assert saved["state"] == "CONFIGURED"
    assert status["credentials_configured"] is True
    assert "unit-test-secret" not in json.dumps(saved)
    assert "unit-test-secret" not in json.dumps(status)
    assert "unit-test-secret" not in json.dumps(result)
    assert result["records"] == [{
        "symbol": "600000.SH", "timestamp": "2026-10-19T01:30:00Z",
        "open": 10.2, "high": 10.5, "low": 10.1, "close": 10.4,
        "volume": 1200, "research_sector": "finance", "missing_fields": [],
    }]
    assert result["source"]["origin"] == base_url
    assert result["source"]["http_status"] == 200
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False
    assert server.seen["method"] == "GET"
    assert {key.lower(): value for key, value in server.seen["headers"].items()}["x-api-key"] == "unit-test-secret"
    assert parse_qs(urlparse(server.seen["path"]).query) == {"limit": ["1"], "symbol": ["600000.SH"]}


def test_post_body_is_sent_and_redirect_is_not_followed_or_forwarded(service):
    payload = {"data": {"items": []}}
    with _http_server(payload) as (server, base_url):
        _save(service, base_url, method="POST")
        result = service.execute("read", {"request": {"body": {"symbol": "600000.SH", "limit": 3}}})
        assert server.seen["method"] == "POST"
        assert json.loads(server.seen["body"]) == {"symbol": "600000.SH", "limit": 3}
        assert {key.lower(): value for key, value in server.seen["headers"].items()}["x-api-key"] == "unit-test-secret"
        assert result["records"] == []

    with _http_server(("redirect", "http://127.0.0.1:1/collect")) as (server, base_url):
        _save(service, base_url)
        with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_HTTP_STATUS") as error:
            service.execute("read", {"request": {}})
        assert error.value.http_status == 302
        assert "unit-test-secret" not in str(error.value)
        assert {key.lower(): value for key, value in server.seen["headers"].items()}["x-api-key"] == "unit-test-secret"


def test_remote_plain_http_and_sensitive_request_parameters_are_rejected(service):
    with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_URL_SCHEME_INVALID"):
        _save(service, "http://example.com")

    with _http_server({"data": {"items": []}}) as (_server, base_url):
        _save(service, base_url)
        with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_PARAMS_INVALID"):
            service.execute("read", {"request": {"params": {"api_key": "leak"}}})
        with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_REQUEST_INVALID"):
            service.execute("read", {"request": {"params": {}, "headers": {"Authorization": "x"}}})


def test_response_and_record_counts_are_bounded(service):
    with _http_server({"data": {"items": [{"ticker": "x"}] * 2}}) as (_server, base_url):
        _save(service, base_url, max_records=1)
        with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_RECORD_LIMIT_EXCEEDED"):
            service.execute("read", {"request": {}})

    with _http_server(b" " * 2048) as (_server, base_url):
        _save(service, base_url, max_bytes=1024)
        with pytest.raises(CustomHttpError, match="CUSTOM_HTTP_RESPONSE_TOO_LARGE"):
            service.execute("read", {"request": {}})
