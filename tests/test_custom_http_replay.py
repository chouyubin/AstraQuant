from __future__ import annotations

from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import json
import re
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.data.custom_http import CustomHttpDataService
from aq_next.data.custom_http_replay import (
    CustomHttpReplayError,
    CustomHttpReplayPreviewStore,
)
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore


_FIELD_MAPPING = {
    "symbol": "ticker",
    "timestamp": "time",
    "open": "o",
    "high": "h",
    "low": "l",
    "close": "c",
    "volume": "v",
}


def _configuration(**overrides):
    value = {
        "base_url": "https://data.example.test",
        "path": "/v1/bars",
        "method": "GET",
        "auth_mode": "none",
        "auth_header": "X-Api-Key",
        "timeout_seconds": 5,
        "records_path": "data.items",
        "field_mapping": dict(_FIELD_MAPPING),
        "timestamp_unit": "ISO8601",
        "timezone": "Asia/Shanghai",
        "price_unit": "CNY_PER_SHARE",
        "volume_unit": "SHARES",
        "max_response_bytes": 262144,
        "max_records": 500,
    }
    value.update(overrides)
    return value


def _document(*, include_volume=True):
    row = {
        "ticker": "600519.SH",
        "time": "2026-10-19T09:30:00+08:00",
        "o": 1680.0,
        "h": 1682.0,
        "l": 1679.0,
        "c": 1681.0,
    }
    if include_volume:
        row["v"] = 1200
    return {"data": {"items": [row]}}


def _protect_secrets_for_test(monkeypatch):
    values = {}

    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"test-only-protected-store-placeholder")

    def read(store):
        return values[str(store.path)]

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)


@contextmanager
def _bootstrap_http(profile, lease, monkeypatch, user_data_root):
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.web import handler_for_bootstrap

    monkeypatch.setattr(
        "aq_next.runtime_paths.user_data_dir", lambda: user_data_root,
    )
    application = create_bootstrap_application(profile, lease)
    handler = handler_for_bootstrap(application)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=5) as response:
            boot = response.read().decode("utf-8")
        match = re.match(r'window\.__AQN_TOKEN=(".*?");', boot)
        assert match, "bootstrap entry must expose its issued CSRF token"
        yield root, json.loads(match.group(1)), bootstrap_workbench_for(application)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        application.close()


def _post(root, csrf, action, payload):
    request = Request(
        root + f"/api/workbench/{action}",
        data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": csrf},
        method="POST",
    )
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


def _save_config(root, csrf, **overrides):
    return _post(root, csrf, "custom_http_save", {
        "command_key": "custom-http-replay-test-save",
        "configuration": _configuration(**overrides),
        "credentials": {},
    })


def test_preview_import_is_idempotent_and_listable_without_client_records(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    _protect_secrets_for_test(monkeypatch)
    profile = tmp_path / "account-a"
    lease = isolated_profile_lease_factory(profile)
    document = _document()
    raw = json.dumps(document, separators=(",", ":")).encode("utf-8")

    requests = [0]

    def fake_request(_request, _config):
        requests[0] += 1
        return 200, raw

    monkeypatch.setattr(
        CustomHttpDataService,
        "_request",
        staticmethod(fake_request),
    )

    with _bootstrap_http(profile, lease, monkeypatch, tmp_path / "user-data") as (root, csrf, _workbench):
        status, saved = _save_config(root, csrf)
        assert status == 200 and saved["state"] == "CONFIGURED"

        status, preview = _post(root, csrf, "custom_http_read", {
            "request": {"symbol": "600519.SH"},
        })
        assert status == 200
        token = preview["replay_save_token"]
        assert type(token) is str and re.fullmatch(r"[A-Za-z0-9_-]{43}", token)
        assert preview["records"][0]["timestamp"] == "2026-10-19T01:30:00Z"
        assert preview["paper_data_eligible"] is False
        assert preview["execution_authority"] is False

        forged = _post(root, csrf, "custom_http_import_replay", {
            "replay_save_token": token,
            "label": "forged rows",
            "timestamp_basis": "START",
            "records": preview["records"],
        })
        assert forged == (400, {
            "error": "CUSTOM_HTTP_REPLAY_REQUEST_INVALID",
            "code": "CUSTOM_HTTP_REPLAY_REQUEST_INVALID",
        })

        request = {
            "replay_save_token": token,
            "label": "Custom HTTP 600519",
            "timestamp_basis": "START",
        }
        status, first = _post(root, csrf, "custom_http_import_replay", request)
        assert status == 200
        assert first["paper_data_eligible"] is False
        assert first["execution_authority"] is False
        assert first["dataset"]["symbols"] == ["600519.SH"]
        assert first["dataset"]["bar_count"] == 1
        assert first["dataset"]["source_provenance"]["response_sha256"] == (
            preview["source"]["response_sha256"]
        )
        provenance = first["dataset"]["source_provenance"]
        assert provenance["timestamp_basis"] == "START"
        assert provenance["normalized_mapping"] == _FIELD_MAPPING
        assert "url_without_secrets" not in provenance
        assert "credentials" not in provenance and "request" not in provenance

        status, repeated = _post(root, csrf, "custom_http_import_replay", request)
        assert status == 200 and repeated == first
        assert requests[0] == 1, "import and retry must reuse the preview without refetching"
        status, conflict = _post(root, csrf, "custom_http_import_replay", {
            **request, "timestamp_basis": "END",
        })
        assert status == 409
        assert conflict["code"] == "CUSTOM_HTTP_REPLAY_TOKEN_CONFLICT"

        status, listed = _post(root, csrf, "minute_replay_list", {})
        assert status == 200
        assert [row["dataset_id"] for row in listed["datasets"]] == [
            first["dataset"]["dataset_id"],
        ]
        assert listed["datasets"][0]["source_provenance"] == provenance


@pytest.mark.parametrize(
    ("overrides", "include_volume", "expected_code"),
    [
        ({"volume_unit": "UNSPECIFIED"}, True, "CUSTOM_HTTP_REPLAY_VOLUME_UNIT_UNSUPPORTED"),
        ({"price_unit": "USD_PER_SHARE"}, True, "CUSTOM_HTTP_REPLAY_PRICE_UNIT_UNSUPPORTED"),
        ({}, False, "CUSTOM_HTTP_REPLAY_RECORD_FIELDS_MISSING"),
    ],
)
def test_invalid_or_incomplete_preview_never_creates_a_dataset(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
    overrides, include_volume, expected_code,
):
    _protect_secrets_for_test(monkeypatch)
    profile = tmp_path / "account-a"
    lease = isolated_profile_lease_factory(profile)
    raw = json.dumps(_document(include_volume=include_volume), separators=(",", ":")).encode("utf-8")
    monkeypatch.setattr(
        CustomHttpDataService,
        "_request",
        staticmethod(lambda _request, _config: (200, raw)),
    )

    with _bootstrap_http(profile, lease, monkeypatch, tmp_path / "user-data") as (root, csrf, _workbench):
        status, saved = _save_config(root, csrf, **overrides)
        assert status == 200 and saved["state"] == "CONFIGURED"
        status, preview = _post(root, csrf, "custom_http_read", {"request": {}})
        assert status == 200
        status, result = _post(root, csrf, "custom_http_import_replay", {
            "replay_save_token": preview["replay_save_token"],
            "label": "Should be rejected",
            "timestamp_basis": "START",
        })
        assert status == 422
        assert result["code"] == expected_code
        status, listed = _post(root, csrf, "minute_replay_list", {})
        assert status == 200 and listed["datasets"] == []


def test_preview_token_capacity_and_expiry_are_bounded(
    tmp_path, isolated_profile_lease_factory,
):
    profile = tmp_path / "account-a"
    lease = isolated_profile_lease_factory(profile)
    now = [0.0]
    sequence = iter(f"{index:043d}" for index in range(1, 10))
    token_store = CustomHttpReplayPreviewStore(
        profile,
        lease,
        clock=lambda: now[0],
        token_factory=lambda: next(sequence),
    )
    source = {
        "origin": "https://data.example.test",
        "url_without_secrets": "https://data.example.test/v1/bars",
        "retrieved_at": "2026-10-19T00:00:00Z",
        "http_status": 200,
        "method": "GET",
        "response_sha256": "a" * 64,
    }
    configuration = {
        "field_mapping": dict(_FIELD_MAPPING),
        "timestamp_unit": "ISO8601",
        "timezone": "Asia/Shanghai",
        "price_unit": "CNY_PER_SHARE",
        "volume_unit": "SHARES",
    }
    tokens = [
        token_store.issue([], source, configuration)
        for _ in range(9)
    ]
    import_store = MinuteReplayImportStore(profile, profile_lease=lease)

    with pytest.raises(CustomHttpReplayError, match="CUSTOM_HTTP_REPLAY_TOKEN_EXPIRED"):
        token_store.import_preview({
            "replay_save_token": tokens[0],
            "label": "Expired by capacity",
            "timestamp_basis": "START",
        }, import_store)

    now[0] = 600.0
    with pytest.raises(CustomHttpReplayError, match="CUSTOM_HTTP_REPLAY_TOKEN_EXPIRED"):
        token_store.import_preview({
            "replay_save_token": tokens[-1],
            "label": "Expired by time",
            "timestamp_basis": "START",
        }, import_store)
