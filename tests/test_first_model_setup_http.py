"""Exercise first model setup through Bootstrap's authenticated HTTP routes."""

import json
import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from urllib.request import urlopen

import pytest

from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore, SecretStorageError
from aq_next.web import handler_for_bootstrap
from test_account_review_http import _csrf_token, _post


pytestmark = pytest.mark.skipif(os.name != "nt", reason="uses Windows DPAPI")
ACTION = "test_and_save_first_model_setup"
MODEL = "controlled-model"
KEY = "synthetic-first-setup-key"


@pytest.fixture(autouse=True)
def isolate_connection_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "app-data"))


@contextmanager
def _host(profile):
    with ProfileLease.acquire(profile) as lease:
        app = create_bootstrap_application(profile, lease)
        try:
            backend = start_backend(handler=handler_for_bootstrap(app))
            try:
                yield app, backend.url, _csrf_token(backend.url)
            finally:
                backend.close()
        finally:
            app.close()


@pytest.fixture
def directory():
    state = {"ids": [MODEL], "requests": []}

    class ModelDirectory(BaseHTTPRequestHandler):
        def do_GET(self):
            state["requests"].append((self.path, self.headers.get("Authorization")))
            if "pause" in state:
                started, release = state["pause"]
                started.set()
                if not release.wait(timeout=4):
                    self.send_error(503)
                    return
            body = json.dumps({"data": [{"id": model} for model in state["ids"]]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), ModelDirectory)
    worker = Thread(target=server.serve_forever, daemon=True)
    worker.start()
    state["url"] = f"http://127.0.0.1:{server.server_port}/v1"
    try:
        yield state
    finally:
        server.shutdown()
        server.server_close()
        worker.join(timeout=3)


def _status(url):
    with urlopen(url + "api/workbench", timeout=5) as response:
        return json.load(response)["first_model_setup"]


def _assert_state(url, status):
    assert _status(url) == {"status": status, "required": status == "REQUIRED"}


def _request(base_url):
    return {
        "command_key": "first-model-onboarding",
        "config": {
            "deployment": "USER_CONFIGURED_LOCAL",
            "protocol": "openai-chat-completions",
            "base_url": base_url,
            "model": MODEL,
            "api_key": KEY,
        },
    }


def test_only_a_genuinely_created_profile_is_required_after_reopen(tmp_path):
    profile = tmp_path / "new"
    with _host(profile) as (app, url, _token):
        assert app._profile_lease.created_profile_root
        _assert_state(url, "REQUIRED")
        assert app.paper_application is None
    with _host(profile) as (app, url, _token):
        assert not app._profile_lease.created_profile_root
        _assert_state(url, "REQUIRED")

    preexisting = tmp_path / "old"
    preexisting.mkdir()
    with _host(preexisting) as (app, url, token):
        _assert_state(url, "NOT_REQUIRED")
        assert _post(url, token, ACTION, _request("http://127.0.0.1:9/v1")) == (
            409, {"error": "FIRST_MODEL_SETUP_NOT_REQUIRED", "code": "FIRST_MODEL_SETUP_NOT_REQUIRED"},
        )
        assert not (preexisting / "secrets.dpapi").exists()


@pytest.mark.parametrize("only_binding", ["default", "named"])
def test_one_saved_binding_prevents_first_setup_even_offline(tmp_path, directory, only_binding):
    profile = tmp_path / "profile"
    with _host(profile) as (app, url, _token):
        _assert_state(url, "REQUIRED")
        settings = app._config6_settings_store()
        offline = {
            "provider_type": "openai-compatible", "display_name": "Saved offline connection",
            "protocol": "openai-chat-completions", "deployment": "USER_CONFIGURED_LOCAL",
            "base_url": "http://127.0.0.1:9/v1", "quick_model": MODEL, "deep_model": MODEL,
            "enabled": only_binding == "default",
        }
        if only_binding == "default":
            settings.save(offline)
            assert settings.named_chat_services() == []
        else:
            settings.save_named_chat_service("svc-" + "1" * 24, offline, create=True)
            assert not settings.connection_settings()[0].enabled
    with _host(profile) as (_app, url, token):
        _assert_state(url, "CONFIGURED")
        assert _post(url, token, ACTION, _request(directory["url"]))[0] == 409
    assert directory["requests"] == []


def test_existing_initialized_account_without_model_keeps_normal_settings(tmp_path):
    profile = tmp_path / "existing"
    profile.mkdir()
    with _host(profile) as (_app, url, token):
        status, body = _post(
            url, token, "initialize_account", {"command_key": "isolated-init", "initial_cash": "100000.00"},
        )
        assert status == 200, body
    with _host(profile) as (app, url, token):
        _assert_state(url, "NOT_REQUIRED")
        assert app.account_setup()["status"] == "INITIALIZED"
        assert _post(url, token, ACTION, _request("http://127.0.0.1:9/v1"))[0] == 409


def test_authenticated_save_sets_one_default_and_replays_without_another_probe(tmp_path, directory):
    profile = tmp_path / "profile"
    request = _request(directory["url"])
    with _host(profile) as (app, url, token):
        assert _post(url, "invalid-token", ACTION, request) == (403, {"error": "CSRF_REJECTED"})
        assert directory["requests"] == []
        status, receipt = _post(url, token, ACTION, request)
        default = {"service_id": "default", "model": MODEL}
        assert status == 200, receipt
        assert receipt == {
            "status": "SAVED",
            "first_model_setup": {"status": "CONFIGURED", "required": False},
            "connection_test": {"status": "CONNECTED", "model": MODEL},
            "defaults": {"personal_chat": default, "read_only_research": default},
        }
        _assert_state(url, "CONFIGURED")
        assert _post(url, token, ACTION, request) == (200, receipt)
        assert app.paper_application is None
        assert not (profile / "settings.json").exists()
        assert not (profile / "chat-model-services.dpapi").exists()
        assert not (profile / "paper.sqlite3").exists()
        assert KEY.encode() not in (profile / "secrets.dpapi").read_bytes()
    with _host(profile) as (app, url, token):
        status, picker = _post(url, token, "home_personal_chat_options", {})
        assert status == 200, picker
        model, = picker["models"]
        assert {"service_id": model["service_id"], "model": model["model"]} == default
        assert (model["connection_status"], model["connection_freshness"]) == ("CONNECTED", "RECENT")
        assert model["connection_checked_at"]

        _assert_state(url, "CONFIGURED")
        config, secret = app._config6_settings_store().connection_settings()
        assert config.quick_model == config.deep_model == MODEL
        assert secret == KEY
        assert not app._config6_settings_store().team_model_settings()[1]
        assert _post(url, token, ACTION, request) == (200, receipt)
        changed = request | {"config": request["config"] | {"api_key": "different-secret"}}
        status, rejected = _post(url, token, ACTION, changed)
        assert status == 409 and rejected["code"] == "FIRST_MODEL_SETUP_COMMAND_CONFLICT"

        status, changed_config = _post(url, token, "save_model_settings", {
            "command_key": "change-endpoint-after-first-setup",
            "config": {"base_url": directory["url"] + "/changed", "api_key": KEY},
        })
        assert status == 200, changed_config
        status, picker = _post(url, token, "home_personal_chat_options", {})
        assert status == 200, picker
        changed_model, = picker["models"]
        assert {"service_id": changed_model["service_id"], "model": changed_model["model"]} == default
        assert changed_model["connection_id"] != model["connection_id"]
        assert (changed_model["connection_status"], changed_model["connection_freshness"]) == (
            "UNVERIFIED", "UNVERIFIED",
        )
        assert changed_model["connection_checked_at"] is None
        print(json.dumps({
            "setup": receipt["connection_test"],
            "cold_pick": {key: model[key] for key in (
                "service_id", "model", "connection_status", "connection_freshness", "connection_checked_at",
            )},
            "after_endpoint_change": {key: changed_model[key] for key in (
                "service_id", "model", "connection_status", "connection_freshness", "connection_checked_at",
            )},
            "directory_gets": len(directory["requests"]),
        }))
    assert directory["requests"] == [("/v1/models", "Bearer " + KEY)]


def test_in_progress_does_not_offer_setup_or_probe_twice(tmp_path, directory):
    profile = tmp_path / "profile"
    request = _request(directory["url"])
    started, release = Event(), Event()
    directory["pause"] = started, release
    with _host(profile) as (_app, url, token), ThreadPoolExecutor(max_workers=1) as pool:
        saving = pool.submit(_post, url, token, ACTION, request)
        try:
            assert started.wait(timeout=3)
            _assert_state(url, "IN_PROGRESS")
            status, body = _post(url, token, ACTION, request)
            assert status == 409 and body["code"] == "FIRST_MODEL_SETUP_IN_PROGRESS"
        finally:
            release.set()
        assert saving.result(timeout=5)[0] == 200
    assert len(directory["requests"]) == 1


def test_unreadable_connection_state_never_offers_first_setup(tmp_path, directory):
    profile = tmp_path / "profile"
    with _host(profile) as (app, url, token):
        settings = app._config6_settings_store()
        settings.secret_store.save("invalid protected connection envelope")
        _assert_state(url, "UNVERIFIED")
        status, body = _post(url, token, ACTION, _request(directory["url"]))
        assert status == 503 and body["code"] == "FIRST_MODEL_SETUP_STORAGE_UNAVAILABLE"
    assert directory["requests"] == []


@pytest.mark.parametrize("failure", ["model-missing", "protected-commit"])
def test_failure_preserves_pending_state_after_close_and_allows_retry(tmp_path, directory, monkeypatch, failure):
    profile = tmp_path / "profile"
    request = _request(directory["url"])
    with _host(profile) as (app, url, token):
        pending = (profile / "secrets.dpapi").read_bytes()
        if failure == "model-missing":
            directory["ids"] = ["different-model"]
            expected = (422, "FIRST_MODEL_SETUP_CONNECTION_MODEL_NOT_FOUND")
        else:
            expected = (503, "FIRST_MODEL_SETUP_STORAGE_UNAVAILABLE")

        def cannot_write(_store, _data):
            raise SecretStorageError("synthetic write failure")

        with monkeypatch.context() as patch:
            if failure == "protected-commit":
                patch.setattr(ProtectedSecretStore, "save", cannot_write)
            status, result = _post(url, token, ACTION, request)
        assert (status, result["code"]) == expected
        assert KEY not in json.dumps(result)
        _assert_state(url, "REQUIRED")
        assert (profile / "secrets.dpapi").read_bytes() == pending
        assert not app._config6_settings_store().connection_settings()[0].enabled
    directory["ids"] = [MODEL]
    with _host(profile) as (_app, url, token):
        _assert_state(url, "REQUIRED")
        assert _post(url, token, ACTION, request)[0] == 200
        _assert_state(url, "CONFIGURED")
    assert len(directory["requests"]) == 2
