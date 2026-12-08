"""HTTP ingress tests for the Stage14 CONFIG6 wire discriminator."""

from __future__ import annotations

from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import json
import re
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

_CONFIGURE_SCHEMA = "AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1"
_CONFIGURE_RESULT_SCHEMA = "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1"
_REF = "A" * 43


@contextmanager
def _capture_http(profile):
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_profile
    from aq_next.workbench import Workbench

    lease = ProfileLease.acquire(profile)
    workbench = Workbench(profile, profile_lease=lease)
    calls = []

    def capture(action, payload):
        calls.append((action, payload))
        return {"ingress": "DISPATCHED", "action": action}

    workbench.execute = capture
    handler = handler_for_profile(
        profile,
        workbench=workbench,
        profile_lease=lease,
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=5) as response:
            boot = response.read().decode("utf-8")
        match = re.match(r"window\.__AQN_TOKEN=(\".*?\");", boot)
        assert match, "profile-bound entry must expose its server-issued CSRF token"
        token = json.loads(match.group(1))
        yield root, token, calls
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        lease.close()


@contextmanager
def _bootstrap_http(application):
    from aq_next.web import handler_for_bootstrap

    handler = handler_for_bootstrap(application)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=5) as response:
            boot = response.read().decode("utf-8")
        match = re.match(r"window\.__AQN_TOKEN=(\".*?\");", boot)
        assert match, "bootstrap entry must expose its server-issued CSRF token"
        token = json.loads(match.group(1))
        yield root, token
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def _post(root, token, body, *, headers=None, path="/api/workbench/configure_account"):
    request_headers = {
        "Content-Type": "application/json",
        "X-AQN-CSRF": token,
    }
    if headers:
        request_headers.update(headers)
    request = Request(
        root + path,
        data=body if isinstance(body, bytes) else body.encode("utf-8"),
        headers=request_headers,
        method="POST",
    )
    try:
        with urlopen(request, timeout=10) as response:
            return response.status, json.load(response)
    except HTTPError as error:
        return error.code, json.load(error)


def _config6_result(command_key):
    return {
        "schema": _CONFIGURE_RESULT_SCHEMA,
        "status": "REJECTED",
        "command_key": command_key,
        "code": "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
    }


def test_config6_configure_dto_reaches_existing_dispatcher(tmp_path):
    raw = json.dumps({
        "schema": _CONFIGURE_SCHEMA,
        "command_key": "config6-http-confirm-1",
        "derivation_ref": _REF,
    })

    with _capture_http(tmp_path / "config6-dto-profile") as (root, token, calls):
        status, result = _post(root, token, raw)

    assert status == 200
    assert result == {"ingress": "DISPATCHED", "action": "configure_account"}
    assert calls == [("configure_account", {
        "schema": _CONFIGURE_SCHEMA,
        "command_key": "config6-http-confirm-1",
        "derivation_ref": _REF,
    })]


def test_config6_derivation_request_uses_contract_workbench_route(tmp_path):
    payload = {
        "schema": "AQN-PAPER-CONFIG6-DERIVATION-REQUEST/2",
        "command_key": "config6-http-derive-1",
        "choices": {
            "model_name": "saved-model",
            "max_cash_fraction": "0.20",
            "max_position_lots": 1,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        },
    }

    with _capture_http(tmp_path / "config6-derive-profile") as (root, token, calls):
        status, result = _post(
            root,
            token,
            json.dumps(payload),
            path="/api/workbench/derive_config6_account_configuration",
        )

    assert status == 200
    assert result == {
        "ingress": "DISPATCHED",
        "action": "derive_config6_account_configuration",
    }
    assert calls == [("derive_config6_account_configuration", payload)]


@pytest.mark.parametrize(
    ("raw", "expected_command_key"),
    [
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"first","command_key":"second",'
            '"derivation_ref":"' + _REF + '"}',
            None,
        ),
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"schema":"legacy","command_key":"config6-duplicate-schema",'
            '"derivation_ref":"' + _REF + '"}',
            "config6-duplicate-schema",
        ),
        (
            '{"command_key":"first","derivation_ref":"' + _REF
            + '","command_key":"second"}',
            None,
        ),
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"","extra":1,"extra":2}',
            None,
        ),
    ],
)
def test_config6_top_level_duplicates_are_business_rejections_before_dispatch(
    tmp_path, raw, expected_command_key,
):
    with _capture_http(tmp_path / "duplicate-config6-profile") as (root, token, calls):
        status, result = _post(root, token, raw)

    assert status == 200
    assert result == _config6_result(expected_command_key)
    assert calls == []


def test_unmarked_legacy_configure_keeps_last_key_wins_and_dispatch(tmp_path):
    raw = (
        '{"command_key":"legacy-first","command_key":"legacy-last",'
        '"configuration":{"schema":"AQN-PAPER-ACCOUNT-CONFIG/5",'
        '"choice":"old","choice":"legacy-last"}}'
    )

    with _capture_http(tmp_path / "legacy-configure-profile") as (root, token, calls):
        status, result = _post(root, token, raw)

    assert status == 200
    assert result == {"ingress": "DISPATCHED", "action": "configure_account"}
    assert calls == [("configure_account", {
        "command_key": "legacy-last",
        "configuration": {
            "schema": "AQN-PAPER-ACCOUNT-CONFIG/5",
            "choice": "legacy-last",
        },
    })]


@pytest.mark.parametrize(
    ("raw", "headers", "expected_status", "expected_code"),
    [
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"a","command_key":"b"}',
            {"Host": "attacker.invalid"},
            403,
            "HOST_REJECTED",
        ),
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"a","command_key":"b"}',
            {"Origin": "https://attacker.invalid"},
            403,
            "ORIGIN_REJECTED",
        ),
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"a","command_key":"b"}',
            {"X-AQN-CSRF": "invalid"},
            403,
            "CSRF_REJECTED",
        ),
        (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"command_key":"a","command_key":"b"}',
            {"Content-Type": "text/plain"},
            415,
            "JSON_REQUIRED",
        ),
    ],
)
def test_config6_duplicate_result_stays_behind_http_security_fences(
    tmp_path, raw, headers, expected_status, expected_code,
):
    with _capture_http(tmp_path / "secure-configure-profile") as (root, token, calls):
        status, result = _post(root, token, raw, headers=headers)

    assert status == expected_status
    assert result["error"] == expected_code
    assert calls == []


def test_restore_fence_precedes_config6_duplicate_business_result(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.web import handler_for_profile
    from aq_next.workbench import Workbench

    profile = tmp_path / "restore-fenced-profile"
    lease = ProfileLease.acquire(profile)
    workbench = Workbench(profile, profile_lease=lease)
    calls = []
    workbench.execute = lambda action, payload: calls.append((action, payload))
    handler = handler_for_profile(profile, workbench=workbench, profile_lease=lease)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=5) as response:
            boot = response.read().decode("utf-8")
        match = re.match(r"window\.__AQN_TOKEN=(\".*?\");", boot)
        assert match
        token = json.loads(match.group(1))

        (profile / "restore_pending.json").write_bytes(
            b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/1",'
            b'"state":"RESTORE_PENDING","runtime_state":"STOPPED",'
            b'"activation_authorized":false,"source_manifest_sha256":"'
            + b"a" * 64 + b'"}'
        )
        raw = (
            '{"schema":"AQN-PAPER-CONFIG6-CONFIGURE-REQUEST/1",'
            '"schema":"legacy","command_key":"restore-fenced",'
            '"derivation_ref":"' + _REF + '"}'
        )
        status, result = _post(root, token, raw)

        assert status == 409
        assert result == {
            "error": "PROFILE_RESTORE_PENDING",
            "code": "PROFILE_RESTORE_PENDING",
        }
        assert calls == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        lease.close()


@pytest.mark.parametrize("raw", ["{", "[]"])
def test_malformed_json_and_non_object_root_remain_http_invalid_json(tmp_path, raw):
    with _capture_http(tmp_path / "invalid-configure-profile") as (root, token, calls):
        status, result = _post(root, token, raw)

    assert status == 400
    assert result == {"error": "INVALID_JSON"}
    assert calls == []


def test_controlled_config6_http_flow_saves_and_assembles_real_bootstrap_state(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.budgeted as budgeted
    from aq_next.paper_account_assembly import RECEIPT_NAME
    from aq_next.paper_account_config import (
        CONFIG6_CONFIGURE_REQUEST_SCHEMA,
        CONFIG6_DERIVATION_REQUEST_SCHEMA,
        FILE_NAME,
        inspect_account_configuration,
    )
    from test_config6_owner_admission_bridge import _choices, _controlled_workbench

    profile, lease, application, workbench, route_store, controlled = (
        _controlled_workbench(tmp_path, isolated_profile_lease_factory, monkeypatch)
    )
    model_calls = []

    def forbidden_opener(*_args, **_kwargs):
        model_calls.append("provider")
        raise AssertionError("controlled CONFIG/6 HTTP flow must not call an LLM")

    monkeypatch.setattr(budgeted, "_default_opener", forbidden_opener)
    try:
        derive_request = {
            "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
            "command_key": "derive-config6-controlled-http-flow",
            "choices": _choices("WINDOW_EVIDENCE_ONLY"),
        }
        with _bootstrap_http(application) as (root, token):
            derive_status, preview = _post(
                root,
                token,
                json.dumps(derive_request),
                path="/api/workbench/derive_config6_account_configuration",
            )
            duplicate_derive_status, duplicate_preview = _post(
                root,
                token,
                json.dumps(derive_request),
                path="/api/workbench/derive_config6_account_configuration",
            )

            assert derive_status == duplicate_derive_status == 200
            assert preview["schema"] == "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2"
            assert preview["status"] == "PREVIEW_AVAILABLE"
            assert len(preview["derivation_ref"]) == 43
            assert duplicate_preview["status"] == "PREVIEW_AVAILABLE"
            assert duplicate_preview["derivation_ref"] == preview["derivation_ref"]
            assert duplicate_preview["summary"] == preview["summary"]
            assert not (profile / FILE_NAME).exists()
            assert not (profile / "model-budget.sqlite3").exists()

            configure_request = {
                "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
                "command_key": "configure-config6-controlled-http-flow",
                "derivation_ref": preview["derivation_ref"],
            }
            configure_status, configured = _post(
                root, token, json.dumps(configure_request),
            )
            duplicate_configure_status, duplicate_configured = _post(
                root, token, json.dumps(configure_request),
            )

            expected_configured = {
                "schema": "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1",
                "status": "CONFIGURED",
                "command_key": configure_request["command_key"],
                "account_configuration_status": "CONFIGURED",
                "account_configuration_schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
            }
            assert configure_status == duplicate_configure_status == 200
            assert configured == duplicate_configured == expected_configured

            saved_path = profile / FILE_NAME
            saved_configuration = json.loads(saved_path.read_text(encoding="utf-8"))
            assert saved_configuration["schema"] == configured[
                "account_configuration_schema"
            ]
            assert saved_configuration["digest"]
            assert all(
                "selection_evidence" not in route
                for role in saved_configuration["team_role_routes"]
                for route in (role["primary"], *role["fallbacks"])
            )
            cold_read = inspect_account_configuration(profile)
            assert cold_read["status"] == "CONFIGURED"
            assert cold_read["configuration"] == saved_configuration

            assembly_status, assembled = _post(
                root,
                token,
                json.dumps({"command_key": "assemble-config6-controlled-http-flow"}),
                path="/api/workbench/assemble_account",
            )

        assembly_path = profile / RECEIPT_NAME
        saved_assembly = json.loads(assembly_path.read_text(encoding="utf-8"))
        assert assembly_status == 200
        assert assembled["status"] == saved_assembly["status"] == "ASSEMBLED"
        assert assembled == saved_assembly
        assert saved_assembly["configuration_digest"] == saved_configuration["digest"]
        assert assembled["configuration_digest"] == saved_configuration["digest"]
        assert application._config6_model_route_store is route_store
        assert application._config6_calendar_producer is controlled["calendar_owner"]
        assert all(callbacks == [] for callbacks in controlled["callbacks"])
        assert model_calls == []
        assert workbench is application._close_workbench
    finally:
        for restore in controlled["restore"]:
            restore()
        application.close()
        lease.close()
