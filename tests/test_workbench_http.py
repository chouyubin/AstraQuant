"""Exercise the actual HTTP boundary rather than a direct facade only."""
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.web import handler_for_bootstrap, handler_for_workbench
from aq_next.workbench import Workbench

import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path, request):
    """Publish a real Lease for the test's profile root.

    The two-profile token-isolation test acquires its two exact profile roots
    directly and therefore does not need a third Lease at the parent tmp_path.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = None
    if request.node.originalname != "test_bound_servers_do_not_share_workbench_tokens_or_legacy_profile":
        lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def _profile_tree(root, *, lease_paths=()):
    active_lease_paths = {Path(path).absolute() for path in lease_paths}
    entries = []
    for path in sorted(root.rglob("*")):
        relative = path.relative_to(root).as_posix()
        if path.absolute() in active_lease_paths:
            entries.append((relative, "lease-marker", None))
        elif path.is_dir():
            entries.append((relative, "directory", None))
        else:
            entries.append((relative, "file", hashlib.sha256(path.read_bytes()).hexdigest()))
    return tuple(entries)


@contextmanager
def serving(bench):
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(bench))
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"
    try:
        with urlopen(root + "/workbench.js", timeout=3) as response:
            token = json.loads(re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1])
        def request(action=None, payload=None, *, override_token=None):
            if action is None:
                request = Request(root + "/api/workbench")
            else:
                request = Request(root + "/api/workbench/" + action,
                    data=json.dumps(payload or {}).encode(),
                    headers={"Content-Type": "application/json", "X-AQN-CSRF": override_token or token})
            with urlopen(request, timeout=5) as response:
                return json.load(response)
        yield request, root, token
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@contextmanager
def bootstrap_serving(profile):
    """Serve the app the way the product does, so the account chain is present.

    ``Workbench`` is the legacy/status host: it has no account chain, and every
    action there dies at ``RUNTIME_RESOURCES_REQUIRED``.  A test that only ever
    sees "the write was not CSRF-rejected" cannot tell a working page from one
    whose only possible outcome is a business error.  The product serves
    ``BootstrapWorkbench`` (aq_next/web.py:472), so that is what this fixture
    stands up.

    The profile is leased through ``_lease_support`` (the single Lease object
    owned by exactly one root, whose root must *equal* the profile directory)
    instead of a private acquire.  Under a profile that holds no live Lease the
    shared holder materialises a nested root at the profile directory and
    ``_lease_support.clear()`` releases it with the test; under the credit
    tests, whose live ``PaperLedgerStore`` was opened through that same
    root-equal Lease, it reuses the owning object and this fixture never revokes
    it -- those tests keep using the ledger after this block exits.
    """
    from aq_next.paper_bootstrap import create_bootstrap_application

    profile.mkdir(parents=True, exist_ok=True)
    lease = _lease_support.at(profile)
    application = None
    server = None
    thread = None
    try:
        application = create_bootstrap_application(profile, lease)
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(application))
        server.daemon_threads = True
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        root = f"http://127.0.0.1:{server.server_port}"
        with urlopen(root + "/js/terminal.js", timeout=3) as response:
            token = json.loads(
                re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1]
            )

        def request(action=None, payload=None):
            body = (Request(root + "/api/workbench") if action is None else Request(
                root + "/api/workbench/" + action,
                data=json.dumps(payload or {}).encode(),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
            ))
            with urlopen(body, timeout=10) as response:
                return response.status, json.load(response)

        yield request, root, token
    finally:
        if server is not None:
            server.shutdown()
            server.server_close()
        if thread is not None:
            thread.join(timeout=5)
        if application is not None:
            application.close()


def test_bootstrap_http_reports_owner_unavailable_usage_dtos(tmp_path):
    profile = tmp_path / "profile"
    with bootstrap_serving(profile) as (request, _root, _token):
        status, state = request()
    assert status == 200
    assert "model_data_status" in state
    assert state["model_budget"]["status"] == "UNAVAILABLE"
    assert state["model_budget"]["execution_authority"] is False
    assert state["data_budget"] == {
        "status": "UNAVAILABLE",
        "reason": "DATA_BUDGET_OWNER_NOT_BOUND",
        "execution_authority": False,
    }
    assert state["validation"] is None
    assert state["test_call_budget"] == {
        "status": "UNAVAILABLE",
        "limit_origin": "TEST_CALL",
        "reason": "VALIDATION_SESSION_NOT_BOUND",
        "execution_authority": False,
    }


def test_bootstrap_http_returns_model_account_binding_before_open(tmp_path):
    profile = tmp_path / "profile"
    with bootstrap_serving(profile) as (request, _root, _token):
        lease_paths = (profile / ".aq-next-profile.lock",)
        before = _profile_tree(profile, lease_paths=lease_paths)
        status, verdict = request("model_account_binding", {"command_key": "read-model-binding"})

        assert status == 200
        assert verdict["schema"] == "AQN-MODEL-ACCOUNT-BINDING/1"
        assert verdict["status"] == "UNCONFIGURED"
        assert verdict["matches"] is None
        assert verdict["execution_authority"] is False
        assert _profile_tree(profile, lease_paths=lease_paths) == before


def test_model_service_preset_http_round_trip_keeps_route_and_credentials(tmp_path, record_property):
    from aq_next.providers.settings import LLMSettingsStore

    profile = tmp_path / "profile"
    address = "http://127.0.0.1:19345/v1"
    config = {
        "base_url": address, "provider_type": "openai-compatible",
        "deployment": "USER_CONFIGURED_LOCAL", "protocol": "openai-chat-completions",
        "quick_model": "test-local", "deep_model": "test-local", "enabled": True,
    }
    with bootstrap_serving(profile) as (request, _root, _token):
        status, initial = request("save_model_settings", {"command_key": "save-legacy", "config": config})
        assert status == 200 and initial["config"].get("service_preset") is None
        store = LLMSettingsStore(profile, profile_lease=_lease_support.at(profile))
        credential_binding = store._credential_binding_identity()
        route_projection = store._public_model_route_projection_locked()
        exchanges = []
        for preset in ("lm-studio", "ollama", "llama-cpp", "local-openai", None):
            save_http, saved = request("save_model_settings", {
                "command_key": f"display-preset-{preset}", "config": {**config, "service_preset": preset}})
            assert save_http == 200 and saved["config"]["service_preset"] == preset
            read_http, state = request()
            read = state["model_settings"]
            assert read_http == 200 and read["service_preset"] == preset
            assert read["base_url"] == address
            assert read["api_key_set"] is False
            assert store._credential_binding_identity() == credential_binding
            assert store._public_model_route_projection_locked() == route_projection
            exchanges.append({"preset": preset, "save_http": save_http, "read_http": read_http})
        with pytest.raises(HTTPError) as invalid:
            request("save_model_settings", {"command_key": "invalid-display-preset",
                                             "config": {"service_preset": "unknown"}})
        assert invalid.value.code == 422
        assert json.load(invalid.value)["error"] == "MODEL_SETTINGS_REQUEST_INVALID"
        assert store._credential_binding_identity() == credential_binding
        record_property("http_verdict", json.dumps({
            "exchanges": exchanges, "invalid_http": invalid.value.code,
            "credential_binding_unchanged": True, "route_projection_unchanged": True,
        }))


def test_workbench_handler_uses_workbench_profile_lease_for_preferences(tmp_path):
    lease = _lease_support.current()
    bench = Workbench(tmp_path, profile_lease=lease)
    bound_handler = handler_for_workbench(bench)
    assert bound_handler.display_preferences._lease is lease


def test_status_dto_aliases_validation_owner_test_budget_and_preserves_unknowns():
    from aq_next.web import _complete_usage_status_dto

    owner_budget = {"limit_origin": "TEST_CALL", "used_calls": 1, "max_calls": 5}
    state = _complete_usage_status_dto({
        "model_settings": {"provider_type": "offline-demo", "enabled": False},
        "data_sources": [],
        "validation": {"budget": owner_budget},
    })
    assert state["model_data_status"]["model"]["ready"] is False
    assert state["model_budget"]["status"] == "UNAVAILABLE"
    assert state["data_budget"]["status"] == "UNAVAILABLE"
    assert state["test_call_budget"] is owner_budget
    assert state["validation"]["budget"] is owner_budget


def test_bootstrap_http_exposes_only_validated_credit_read_model(tmp_path):
    from test_credit_ledger_short import _accept_short_command, _integrated_store
    from test_credit_reducer import _command, _event

    store, _path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(binding, "2026-09-23", price="10.00", row="http-ui-fill"),
        ),
    )
    profile = _path.parent

    with bootstrap_serving(profile) as (request, _root, _token):
        status, state = request()
        assert status == 200
        assert state["account_setup"]["account"]["account_type"] == "PAPER_CREDIT"
        assert state["account_configuration"]["status"] == "NOT_CONNECTED"
        assert state["account_assembly"]["status"] == "NOT_CONNECTED"
        assert state["portfolio"]["status"] == "INCOMPLETE"
        assert state["portfolio"]["credit"]["cash_balance"] != "100000.00"
        assert state["portfolio"]["credit"]["open_short_debt_count"] == 1
        assert state["portfolio"]["credit"]["orders"][0]["order_id"] == "short-1"
        assert state["portfolio"]["net_asset_estimate"] is None
        assert state["broker_enabled"] is False
        assert state["live_enabled"] is False


def test_bootstrap_http_previews_credit_policy_without_creating_account(tmp_path):
    from dataclasses import asdict
    from test_credit_account_genesis import _policy

    profile = tmp_path / "profile"
    policy = _policy()
    configuration = json.loads(json.dumps(asdict(policy)))
    with bootstrap_serving(profile) as (request, _root, _token):
        status, result = request(
            "validate_credit_policy", {"configuration": configuration}
        )
    assert status == 200
    assert result["status"] == "VALIDATED_ONLY"
    assert result["policy_digest"] == policy.digest
    assert result["inventory_symbols"] == ["CN.SH.600000"]
    assert result["credit_capability_status"] == "CONTRACT_ONLY_NOT_CONNECTED"
    assert result["execution_authority"] is False
    assert not any(
        (profile / name).exists()
        for name in (
            "paper.sqlite3", "jobs.sqlite3", "paper-session.sqlite3",
            "paper-scheduler.sqlite3", "paper-scheduler.anchor",
        )
    )


def test_bootstrap_credit_pause_is_versioned_idempotent_and_risk_reducing(tmp_path):
    from test_credit_ledger_short import _accept_short_command, _integrated_store

    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    profile = path.parent

    with bootstrap_serving(profile) as (request, _root, _token):
        status, before = request()
        assert status == 200
        controls = before["credit_controls"]
        account_before = before["account_setup"]["account"]
        credit_before = account_before["credit_short_state"]
        assert controls == {
            "schema": "AQN-CREDIT-RISK-CONTROLS/1",
            "account_id": before["account_setup"]["account"]["account_id"],
            "ledger_version": 2,
            "status": "ACTIVE",
            "new_risk_enabled": True,
            "paused": False,
            "can_pause": True,
            "can_stop": True,
            "resume_available": False,
            "trading_connected": False,
            "execution_authority": False,
            "reason": "NONE",
        }
        with pytest.raises(HTTPError) as error:
            request("credit_pause", {
                "command_key": "wrong-credit-account",
                "account_id": "forged-account-id",
                "expected_version": controls["ledger_version"],
            })
        assert json.load(error.value)["error"] == "CREDIT_ACCOUNT_IDENTITY_CHANGED"
        payload = {
            "command_key": "http-credit-pause-1",
            "account_id": controls["account_id"],
            "expected_version": controls["ledger_version"],
        }
        status, receipt = request("credit_pause", payload)
        assert status == 200
        assert receipt == {
            "status": "APPLIED",
            "action": "PAUSE_NEW_RISK",
            "account_id": controls["account_id"],
            "ledger_version": 3,
            "new_risk_enabled": False,
            "paused": True,
            "trading_connected": False,
            "execution_authority": False,
        }
        # A lost-response retry with the exact key and body recovers the same
        # persisted receipt and does not append a second ledger version.
        assert request("credit_pause", payload) == (200, receipt)
        status, after = request()
        assert status == 200
        assert after["credit_controls"]["status"] == "PAUSED"
        assert after["credit_controls"]["can_pause"] is False
        assert after["credit_controls"]["can_stop"] is False
        assert after["credit_controls"]["resume_available"] is False
        account_after = after["account_setup"]["account"]
        for field in ("cash", "initial_cash", "debts", "orders", "credit_resources"):
            assert account_after[field] == account_before[field], field
        credit_after = dict(account_after["credit_short_state"])
        credit_after.pop("new_risk_enabled")
        credit_after.pop("paused")
        credit_before_unchanged = dict(credit_before)
        credit_before_unchanged.pop("new_risk_enabled")
        credit_before_unchanged.pop("paused")
        assert credit_after == credit_before_unchanged
        with pytest.raises(HTTPError) as error:
            request("credit_stop", {
                **payload, "command_key": "new-credit-stop", "expected_version": 2,
            })
        assert json.load(error.value)["error"] == "VERSION_CONFLICT"
        with pytest.raises(HTTPError) as error:
            request("credit_stop", {
                "command_key": payload["command_key"],
                "account_id": controls["account_id"],
                "expected_version": controls["ledger_version"],
            })
        assert json.load(error.value)["error"] == "IDEMPOTENCY_CONFLICT"
        with pytest.raises(HTTPError) as error:
            request("credit_stop", {
                **payload, "command_key": "new-disabled-stop", "expected_version": 3,
            })
        assert json.load(error.value)["error"] == "CREDIT_RISK_ALREADY_DISABLED"

    snapshot = store.snapshot()
    assert snapshot["version"] == 3
    assert snapshot["cash"] == snapshot["initial_cash"] == "100000.00"
    assert snapshot["debts"] == []
    assert snapshot["credit_resources"] == account_before["credit_resources"]
    assert snapshot["new_enabled"] is False
    assert snapshot["credit_short_state"]["new_risk_enabled"] is False
    assert snapshot["credit_short_state"]["paused"] is True
    assert snapshot["credit_short_state"]["orders"]["short-1"]["status"] == "ACCEPTED"


def test_bootstrap_credit_stop_uses_same_non_liquidating_boundary(tmp_path):
    from test_credit_ledger_short import _accept_short_command, _integrated_store
    from test_credit_reducer import _command, _event

    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(binding, "2026-09-23", price="10.00", row="stop-control-short-fill"),
        ),
    )
    before = store.snapshot()
    nested_before = before["credit_short_state"]
    with bootstrap_serving(path.parent) as (request, _root, _token):
        _, state = request()
        controls = state["credit_controls"]
        assert controls["ledger_version"] == 3
        status, receipt = request("credit_stop", {
            "command_key": "http-credit-stop-1",
            "account_id": controls["account_id"],
            "expected_version": controls["ledger_version"],
        })
        assert status == 200
        assert receipt["action"] == "STOP_NEW_RISK"
        assert receipt["ledger_version"] == 4
        assert receipt["new_risk_enabled"] is False
        assert receipt["execution_authority"] is False
    snapshot = store.snapshot()
    assert snapshot["version"] == 4
    assert snapshot["credit_short_state"]["new_risk_enabled"] is False
    assert snapshot["credit_short_state"]["paused"] is True
    assert snapshot["credit_short_state"]["orders"]["short-1"]["status"] == "FILLED"
    nested_after = dict(snapshot["credit_short_state"])
    nested_after.pop("new_risk_enabled")
    nested_after.pop("paused")
    nested_before_unchanged = dict(nested_before)
    nested_before_unchanged.pop("new_risk_enabled")
    nested_before_unchanged.pop("paused")
    assert nested_after == nested_before_unchanged
    assert len(snapshot["credit_short_state"]["debts"]) == 1


def test_bootstrap_credit_control_refuses_uninitialized_state_and_extra_fields(tmp_path):
    from test_credit_ledger_short import _integrated_store

    store, path, _binding = _integrated_store(tmp_path)
    profile = path.parent
    with bootstrap_serving(profile) as (request, _root, _token):
        _, state = request()
        controls = state["credit_controls"]
        assert controls["status"] == "NOT_INITIALIZED"
        assert controls["can_pause"] is False
        assert controls["can_stop"] is False
        with pytest.raises(HTTPError) as error:
            request("credit_pause", {
                "command_key": "must-not-write",
                "account_id": controls["account_id"],
                "expected_version": controls["ledger_version"],
                "action": "resume",
            })
        assert error.value.code == 422
        for action in ("pause", "stop", "resume"):
            with pytest.raises(HTTPError) as error:
                request(action, {"command_key": f"generic-{action}"})
            assert json.load(error.value)["error"].startswith("PAPER_BOOTSTRAP_NOT_READY")
    assert store.snapshot()["version"] == 1


def test_bootstrap_credit_controls_refuse_host_files_sidecars_and_open_host(tmp_path):
    from test_credit_ledger_short import _accept_short_command, _integrated_store
    from aq_next.paper_account_assembly import RECEIPT_NAME
    from aq_next.paper_account_config import FILE_NAME
    from aq_next.paper_scheduler import PaperScheduler

    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    profile = path.parent
    markers = (
        "paper-session.sqlite3",
        "paper-session.sqlite3-wal",
        "jobs.sqlite3-shm",
        PaperScheduler.FILE_NAME,
        PaperScheduler.ANCHOR_FILE_NAME,
        FILE_NAME,
        RECEIPT_NAME,
    )
    with bootstrap_serving(profile) as (request, _root, _token):
        _, state = request()
        controls = state["credit_controls"]
        for marker in markers:
            marker_path = profile / marker
            marker_path.write_bytes(b"test marker")
            try:
                with pytest.raises(HTTPError) as error:
                    request("credit_pause", {
                        "command_key": f"blocked-by-{marker}",
                        "account_id": controls["account_id"],
                        "expected_version": controls["ledger_version"],
                    })
                assert json.load(error.value)["error"] == "CREDIT_CONTROL_HOST_OR_SESSION_PRESENT"
            finally:
                marker_path.unlink()
    assert store.snapshot()["version"] == 2
    assert store.snapshot()["credit_short_state"]["new_risk_enabled"] is True

    from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application

    # The exact Lease the store below was opened with; the test owns it through
    # this module's autouse fixture, so this application never revokes it.
    lease = _lease_support.at(profile)
    application = create_bootstrap_application(profile, lease)
    try:
        application._paper_application = object()
        with pytest.raises(BootstrapApplicationError, match="CREDIT_CONTROL_HOST_OR_SESSION_PRESENT"):
            application.control_credit_risk(
                command_key="blocked-by-open-host", account_id=controls["account_id"],
                expected_version=2, action="pause",
            )
        application._paper_application = None
    finally:
        application.close()
    assert store.snapshot()["version"] == 2


def test_bootstrap_credit_control_requires_current_profile_lease(tmp_path):
    from test_credit_ledger_short import _accept_short_command, _integrated_store
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.persistence.profile_lease import ProfileLeaseError

    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    # The exact Lease the store below was opened with.
    lease = _lease_support.at(path.parent)
    application = create_bootstrap_application(path.parent, lease)
    try:
        # Revoking it must take the control path's authority away.  The store
        # that was opened with the revoked Lease goes with it, so the command
        # account is read through a store reopened under the replacement Lease.
        lease.close()
        revoked = PaperLedgerStore(
            path, profile_lease=_lease_support.for_path(path),
            policies={binding.execution_policy.policy_id: binding.execution_policy},
            calendars={binding.calendar_id: binding.calendar_days},
        )
        with pytest.raises(ProfileLeaseError):
            application.control_credit_risk(
                command_key="without-profile-lease", account_id=revoked.snapshot()["account_id"],
                expected_version=2, action="pause",
            )
    finally:
        application.close()
    after = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path),
        policies={binding.execution_policy.policy_id: binding.execution_policy},
        calendars={binding.calendar_id: binding.calendar_days},
    ).snapshot()
    assert after["version"] == 2
    assert after["credit_short_state"]["new_risk_enabled"] is True
    assert after["credit_short_state"]["paused"] is False


def test_bootstrap_credit_control_rechecks_host_boundary_before_commit(tmp_path, monkeypatch):
    from test_credit_ledger_short import _accept_short_command, _integrated_store
    import aq_next.paper_bootstrap as bootstrap
    from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application

    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    # The exact Lease the store below was opened with; the test owns it, so this
    # application never revokes it and the store stays usable afterwards.
    lease = _lease_support.at(path.parent)
    application = create_bootstrap_application(path.parent, lease)
    checks = 0
    original = bootstrap._credit_host_state_present

    def host_appears_at_commit(profile):
        nonlocal checks
        checks += 1
        # The application performs two pre-write checks; simulate a session
        # appearing at Ledger's final before_commit callback.
        return checks >= 3 or original(profile)

    monkeypatch.setattr(bootstrap, "_credit_host_state_present", host_appears_at_commit)
    try:
        with pytest.raises(BootstrapApplicationError, match="CREDIT_CONTROL_HOST_OR_SESSION_PRESENT"):
            application.control_credit_risk(
                command_key="late-host-marker", account_id=store.snapshot()["account_id"],
                expected_version=2, action="pause",
            )
    finally:
        application.close()
    assert checks == 3
    assert store.snapshot()["version"] == 2
    assert store.snapshot()["credit_short_state"]["new_risk_enabled"] is True


def test_bound_servers_do_not_share_workbench_tokens_or_legacy_profile(tmp_path, monkeypatch):
    import aq_next.web as web
    def forbidden(*args, **kwargs):
        pytest.fail("isolated handler must never construct the default service")
    monkeypatch.setattr(web, "AstraQuantNextService", forbidden)
    one_root, two_root = tmp_path / "one", tmp_path / "two"
    one_lease, two_lease = _lease_support.at(one_root), _lease_support.at(two_root)
    one = Workbench(one_root, profile_lease=one_lease)
    two = Workbench(two_root, profile_lease=two_lease)
    lease_paths = (one_lease.lock_path, two_lease.lock_path)
    assert all(path.is_file() for path in lease_paths)
    baseline = _profile_tree(tmp_path, lease_paths=lease_paths)
    assert {entry[0] for entry in baseline} == {
        "one", f"one/{one_lease.lock_path.name}",
        "two", f"two/{two_lease.lock_path.name}",
    }
    with serving(one) as (request, root, token), serving(two) as (other, _, other_token):
        assert token != other_token
        assert request()["validation"] is None
        with pytest.raises(HTTPError) as error:
            request("research", override_token=other_token)
        assert error.value.code == 403
        for path in ("/api/llm/config", "/api/latest", "/api/market"):
            with pytest.raises(HTTPError) as error:
                urlopen(root + path, timeout=3)
            assert error.value.code == 410
        assert other()["snapshots"] == []
    assert all(path.is_file() for path in lease_paths)
    assert _profile_tree(tmp_path, lease_paths=lease_paths) == baseline


def test_http_payload_cannot_construct_or_inject_paper_application_resources(tmp_path):
    profile = tmp_path / "empty"
    lease = _lease_support.at(profile)
    bench = Workbench(profile, profile_lease=lease)
    assert lease.lock_path.is_file()
    baseline = _profile_tree(profile, lease_paths=(lease.lock_path,))
    forged = {
        "command_key": "forged-control",
        "application": {"profile": "outside", "policy": "allow", "calendar": "all"},
        "runtime": {"broker_capability": True},
        "clock": "2026-09-15T18:00:00+08:00",
        "schedule": {"plan_state": "ACTIVE"},
    }
    with serving(bench) as (request, _, _):
        with pytest.raises(HTTPError) as error:
            request("pause", forged)
        assert error.value.code == 422
    assert lease.lock_path.is_file()
    assert _profile_tree(profile, lease_paths=(lease.lock_path,)) == baseline


def test_handler_factories_reject_forged_and_closed_exact_application(tmp_path):
    from aq_next.paper_application import PaperApplication
    from aq_next.web import handler_for_profile
    from test_paper_application import _create, _spec, model_url

    server = model_url.__wrapped__()
    _unused, url = next(server)
    application, _profile, lease, _snapshots, _client, _clock = _create(
        tmp_path, url, spec=_spec()
    )
    try:
        forged = object.__new__(PaperApplication)
        forged.__dict__.update(application.__dict__)
        with pytest.raises(ValueError, match="TRUSTED_PAPER_APPLICATION_REQUIRED"):
            handler_for_profile(application.profile_dir, application=forged)

        bench = Workbench(application.profile_dir, application=application)
        application.close()
        with pytest.raises(ValueError, match="TRUSTED_PAPER_APPLICATION_REQUIRED"):
            handler_for_workbench(bench)
    finally:
        application.close()
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_not_ready_application_http_cannot_bypass_scheduler_or_call_model(tmp_path):
    from test_paper_application import _create, _snapshot_bytes, _spec, model_url

    server = model_url.__wrapped__()
    model, url = next(server)
    application, _profile, lease, _snapshots, _client, _clock = _create(tmp_path, url, spec=_spec())
    try:
        bench = Workbench(application.profile_dir, application=application)
        with serving(bench) as (request, _, _):
            for action, payload in (
                ("resume", {"command_key": "web-resume"}),
                ("import", {"cutoff": "2026-09-14T18:00:00+08:00", "document": _snapshot_bytes().decode()}),
                ("research", {"task_id": "forged-web-task", "clock": "forged"}),
            ):
                with pytest.raises(HTTPError) as error:
                    request(action, payload)
                assert error.value.code == 422
        assert model.requests == []
        assert application.status()["scheduler"]["plan_state"] == "PAUSED"
    finally:
        application.close()
        lease.close()
        try:
            next(server)
        except StopIteration:
            pass


def test_http_validation_session_five_actions_and_no_client_evidence_override(tmp_path):
    from aq_next.validation_session import create_validation_session
    session = create_validation_session(tmp_path / "sessions")
    bench = Workbench(
        session.profile_dir,
        validation_session=session,
        profile_lease=session.profile_lease,
    )
    try:
        with serving(bench) as (request, _, _):
            for action in ("BUY", "ADD", "REDUCE", "EXIT", "HOLD"):
                state = request()
                assert state["user_paper_uat"] == "NOT_READY"
                assert state["broker_enabled"] is state["live_enabled"] is False
                assert state["validation"]["action"] == action
                with pytest.raises(HTTPError) as failure:
                    request("validation_research", {"step": state["validation"]["step"],
                        "attempt": state["validation"]["attempt"], "action": "BUY"})
                assert failure.value.code == 422
                assert request() == state
                request("validation_research", {"step": state["validation"]["step"],
                    "attempt": state["validation"]["attempt"]})
                result = request()["validation"]["result"]
                assert result["intents"][0]["action"] == action
                assert result["provenance"]["model_origin"] == "TEST_SERVER"
                assert result["provenance"]["model_real_ai_verified"] is False
                request("validation_accept", {"result_id": result["result_id"],
                    "instrument_id": result["intents"][0]["instrument_id"]})
                if action != "HOLD":
                    accepted = request()["validation"]["acceptance"]
                    assert accepted["state"] == "ACCEPTED"
                    before = request()
                    for field in ("price", "origin", "available_at", "fee_parameters", "event_evidence"):
                        with pytest.raises(HTTPError) as failure:
                            request("validation_advance", {"order_id": accepted["order_id"], field: "forged"})
                        assert failure.value.code == 422
                        assert request() == before
                    request("validation_advance", {"order_id": accepted["order_id"]})
            state = request()
            assert state["validation"]["complete"] is True
            assert len(state["runtime"]["ledger"]["orders"]) == 4
            assert sum(lot["quantity"] for lot in state["runtime"]["ledger"]["lots"]) == 0
            for action in ("import", "research", "accept", "confirm"):
                with pytest.raises(HTTPError) as error:
                    request(action, {"synthetic": True, "price": "0.01"})
                assert error.value.code == 422
    finally:
        bench.close()


def test_bootstrap_user_uat_get_is_read_only_and_final_acceptance_stays_closed(tmp_path, monkeypatch):
    from aq_next import native_installer

    inspected = []
    candidate = {
        "schema": "AQN-INSTALLED-CANDIDATE-IDENTITY/1",
        "status": "IDENTITY_VERIFIED_ONLY",
        "candidate_fingerprint_sha256": "a" * 64,
        "installation_instance_fingerprint_sha256": "b" * 64,
        "technical_acceptance": "NOT_ESTABLISHED",
        "user_acceptance": "NOT_ESTABLISHED",
    }

    def inspect(directory):
        inspected.append(directory)
        return candidate

    monkeypatch.setattr(native_installer, "inspect_installed_candidate_identity", inspect)
    profile = tmp_path / "profile"
    with bootstrap_serving(profile) as (request, _root, _token):
        lease_marker = profile / ".aq-next-profile.lock"
        before = _profile_tree(profile, lease_paths=(lease_marker,))
        status, _state = request()
        after = _profile_tree(profile, lease_paths=(lease_marker,))
        assert status == 200
        assert before == after
        assert inspected == [], "status GET must not inspect or hash an installed package"

        with pytest.raises(HTTPError) as spoofed:
            request("user_uat_candidate_inspect", {
                "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1",
                "candidate_fingerprint_sha256": "c" * 64,
            })
        assert spoofed.value.code == 422
        assert inspected == [], "rejected client identity must never reach the candidate owner"

        status, result = request("user_uat_candidate_inspect", {
            "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1",
        })
        assert status == 200
        assert result["status"] == "IDENTITY_VERIFIED_ONLY"
        assert result["current_context"] == "NOT_ESTABLISHED"
        assert "PAPER_USER_UAT_PRE_SESSION_ACCOUNT_NOT_READY" in result["blockers"]
        assert len(inspected) == 1

        for action, payload in (
            ("user_uat_evidence_options", {
                "schema": "AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1",
                "task_id": "VIEW_ORDERS", "source_ref": "forged-ref",
            }),
            ("user_uat_confirm_task", {
                "schema": "AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1",
                "task_id": "VIEW_ORDERS", "outcome": "COMPLETED", "user_note": "",
                "evidence_token": "forged-token-123456", "account_id": "forged",
            }),
            ("user_uat_final_acceptance", {
                "schema": "AQN-PAPER-USER-UAT-FINAL-REQUEST/1", "decision": "ACCEPT",
                "candidate_fingerprint_sha256": "c" * 64,
            }),
        ):
            with pytest.raises(HTTPError) as invalid:
                request(action, payload)
            assert invalid.value.code == 422

        status, blocked = request("user_uat_final_acceptance", {
            "schema": "AQN-PAPER-USER-UAT-FINAL-REQUEST/1", "decision": "ACCEPT",
        })
        assert status == 200
        assert blocked["status"] == "BLOCKED"
        assert blocked["records_written"] is False
        assert "SAME_CANDIDATE_TECHNICAL_ACCEPTANCE_NOT_ESTABLISHED" in blocked["blockers"]
        assert "PAPER_USER_UAT_CANDIDATE_CONTEXT_REQUIRED" in blocked["blockers"]
        assert "FORMAL_FIVE_DAY_ACCEPTANCE_WINDOW_NOT_ESTABLISHED" in blocked["blockers"]
        assert blocked["technical_acceptance"] == "NOT_ESTABLISHED"
        assert blocked["eligible_days"] == "NOT_ESTABLISHED"
        assert blocked["natural_day_observation"]["status"] == "NOT_READY"
        assert "NATURAL_DAY_OBSERVATION_OWNER_NOT_READY" not in blocked["blockers"]


def test_bootstrap_user_uat_read_records_uses_bound_observation_and_rejects_candidate_change(monkeypatch):
    from threading import RLock
    from types import SimpleNamespace

    import aq_next.paper_application as paper_application_module
    import aq_next.paper_bootstrap as paper_bootstrap_module
    from aq_next.paper_bootstrap import BootstrapWorkbench
    from aq_next.paper_natural_observation import REPORT_SCHEMA
    from aq_next.paper_session import PaperSessionStore

    identity = {
        "schema": "AQN-PAPER-USER-UAT-IDENTITY/1",
        "account_id": "account-current",
        "session_id": "session-current",
        "profile_binding": "1" * 64,
        "configuration_digest": "2" * 64,
        "assembly_digest": "3" * 64,
        "strategy_digest": "4" * 64,
        "risk_digest": "5" * 64,
        "calendar_digest": "6" * 64,
        "model_digest": "7" * 64,
    }
    identity_digests = {
        name: identity[name] for name in (
            "configuration_digest", "assembly_digest", "strategy_digest",
            "risk_digest", "calendar_digest", "model_digest",
        )
    }
    context = {
        "candidate_fingerprint": "a" * 64,
        "installation_instance_fingerprint": "b" * 64,
        "identity": identity,
        "identity_digests": identity_digests,
    }
    task = {
        "task_id": "START", "outcome": "COMPLETED",
        "profile_binding_status": "CURRENT",
        "candidate_fingerprint": context["candidate_fingerprint"],
        "identity_digests": identity_digests,
        "origin_profile_binding": identity["profile_binding"],
    }
    stored_records = {
        "scope": {"account_id": identity["account_id"]},
        "integrity": {"session_chain": "VERIFIED"},
        "task_confirmations": [task], "final_acceptances": [],
    }
    store = PaperSessionStore.__new__(PaperSessionStore)
    monkeypatch.setattr(
        PaperSessionStore, "read_user_uat_records", lambda _store: stored_records,
    )
    report = {
        "schema": REPORT_SCHEMA,
        "status": "INCOMPLETE",
        "identity_context_sha256": BootstrapWorkbench._user_uat_digest(identity),
        "candidate": {
            "status": "IDENTITY_VERIFIED_ONLY",
            "candidate_fingerprint_sha256": context["candidate_fingerprint"],
            "installation_instance_fingerprint_sha256": context["installation_instance_fingerprint"],
        },
        "calendar_source": {"cache_sha256": "c" * 64},
        "observation_days": [{
            "trading_day": "2026-11-16", "status": "INCOMPLETE",
            "reasons": ["DAY_END_MISSING_OR_DUPLICATED"],
        }],
        "complete_natural_trading_days": 2,
        "required_natural_trading_days": 5,
        "technical_acceptance": "NOT_ESTABLISHED",
        "user_acceptance": "NOT_ESTABLISHED",
        "reasons": [],
    }
    reads = []

    def inspect_observation():
        reads.append(True)
        return report

    paper = SimpleNamespace(
        _runtime=SimpleNamespace(_session_store=store),
        inspect_natural_day_observation=inspect_observation,
    )
    application = SimpleNamespace(paper_application=paper)
    owner = {"paper_application": paper, "identity": identity, "records": stored_records}
    bench = BootstrapWorkbench.__new__(BootstrapWorkbench)
    bench.application = application
    bench._user_uat_lock = RLock()
    bench._user_uat_candidate_context = context
    bench._user_uat_tokens = {}
    bench._user_uat_review_snapshots = {}
    monkeypatch.setattr(
        paper_bootstrap_module, "require_issued_bootstrap_application",
        lambda issued: issued,
    )
    monkeypatch.setattr(
        paper_application_module, "require_issued_paper_application",
        lambda issued: issued,
    )
    monkeypatch.setattr(
        BootstrapWorkbench, "_user_uat_current_owner",
        lambda _self: (context, owner),
    )

    response = bench._user_uat_read_records({
        "schema": "AQN-PAPER-USER-UAT-READ-REQUEST/1",
    })
    assert response["status"] == "READ_ONLY"
    assert response["current"]["task_confirmations"] == [task]
    assert response["natural_day_observation"] is report
    assert response["readiness"]["recorded_complete_natural_trading_days"] == 2
    assert response["readiness"]["eligible_days"] == "NOT_ESTABLISHED"
    assert response["technical_acceptance"] == "NOT_ESTABLISHED"
    assert "DAY_END_MISSING_OR_DUPLICATED" in response["readiness"]["blockers"]
    assert reads == [True]

    report["candidate"]["candidate_fingerprint_sha256"] = "d" * 64
    changed = bench._user_uat_read_records({
        "schema": "AQN-PAPER-USER-UAT-READ-REQUEST/1",
    })
    assert changed["current"]["task_confirmations"] == []
    assert changed["history"]["task_confirmations"] == [task]
    assert changed["natural_day_observation"]["status"] == "NOT_READY"
    assert changed["natural_day_observation"]["reasons"] == [
        "CURRENT_CANDIDATE_CHANGED_OR_NOT_ESTABLISHED",
    ]
    assert changed["readiness"]["eligible_days"] == "NOT_ESTABLISHED"
    assert reads == [True, True]


def test_paper_app_observation_read_refreshes_candidate_identity(monkeypatch):
    from types import SimpleNamespace

    import aq_next.paper_application as paper_application_module
    import aq_next.paper_natural_observation as natural_observation_module
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_session import PaperSessionStore

    store = PaperSessionStore.__new__(PaperSessionStore)
    monkeypatch.setattr(
        PaperSessionStore, "read_natural_observation_records",
        lambda _store: {"records": []},
    )
    identity = {"account_id": "account-current"}
    monkeypatch.setattr(
        paper_application_module, "paper_user_uat_identity_context",
        lambda _application: identity,
    )
    reduced = {"status": "INCOMPLETE"}
    monkeypatch.setattr(
        natural_observation_module, "reduce_natural_observation",
        lambda _records, **_kwargs: reduced,
    )
    candidate_refreshes = []

    def candidate_owner(*, force_refresh=False):
        candidate_refreshes.append(force_refresh)
        return {"status": "IDENTITY_UNVERIFIED"}

    application = SimpleNamespace(
        _natural_observation_candidate_owner=candidate_owner,
        _natural_observation_calendar_snapshot=lambda _identity: None,
        _scheduler=SimpleNamespace(
            observation_facts=lambda *, cursor=None: {"schedule": {"id": "fixture"}},
        ),
        _natural_observation_schedule_context=lambda raw: raw,
        _runtime=SimpleNamespace(_session_store=store),
    )
    result = PaperApplication.inspect_natural_day_observation.__wrapped__(application)
    assert result is reduced
    assert candidate_refreshes == [True]


def test_bootstrap_user_uat_evidence_token_concurrent_replay_writes_once(monkeypatch):
    from collections import OrderedDict
    from concurrent.futures import ThreadPoolExecutor
    from datetime import datetime, timedelta, timezone
    from threading import RLock

    from aq_next.paper_bootstrap import BootstrapApplicationError, BootstrapWorkbench

    candidate_fingerprint = "a" * 64
    instance_fingerprint = "b" * 64
    identity_digests = {key: str(index) * 64 for index, key in enumerate((
        "configuration_digest", "assembly_digest", "strategy_digest",
        "risk_digest", "calendar_digest", "model_digest",
    ), start=1)}
    identity = {"schema": "AQN-PAPER-USER-UAT-IDENTITY/1", **identity_digests}
    context = {
        "context_id": "ctx-1", "candidate_fingerprint": candidate_fingerprint,
        "installation_instance_fingerprint": instance_fingerprint,
        "identity": identity, "identity_digests": identity_digests,
    }
    now = datetime.now(timezone.utc)
    time_evidence = {
        "schema": "AQN-PAPER-USER-UAT-TIME/1", "clock_origin": "TEST_TRUSTED_CLOCK",
        "lower": now.isoformat(), "upper": (now + timedelta(seconds=1)).isoformat(),
    }

    class Store:
        def __init__(self):
            self.writes = []

        def record_user_uat_task_confirmation(self, **kwargs):
            self.writes.append(kwargs)
            return {"status": "USER_REPORTED", "record_key": "uat-task:attempt-1"}

        def read_user_uat_records(self):
            return {"task_confirmations": [{
                "task_id": "VIEW_ORDERS", "attempt_id": "attempt-1",
                "profile_binding_status": "CURRENT",
                "candidate_fingerprint": candidate_fingerprint,
                "identity_digests": identity_digests, "record_sha256": "d" * 64,
            }]}

    store = Store()
    owner = {"store": store, "time_evidence": time_evidence}
    bench = BootstrapWorkbench.__new__(BootstrapWorkbench)
    bench._user_uat_lock = RLock()
    bench._user_uat_tokens = OrderedDict()
    bench._user_uat_candidate_context = context
    token = "selection-token-0123456789"
    bench._user_uat_tokens[token] = {
        "context_id": context["context_id"], "task_id": "VIEW_ORDERS",
        "attempt_id": "attempt-1", "candidate_fingerprint": candidate_fingerprint,
        "installation_instance_fingerprint": instance_fingerprint, "identity": identity,
        "identity_digests": identity_digests,
        "operation_receipt_ref": "ledger-snapshot:4", "operation_receipt_sha256": "e" * 64,
        "content_receipt_ref": None, "content_receipt_sha256": None,
        "allowed_outcomes": ["COMPLETED", "BLOCKED", "NEEDS_GUIDANCE"],
        "issued_time_evidence": {
            **time_evidence,
            "lower": (now - timedelta(seconds=1)).isoformat(),
            "upper": now.isoformat(),
        },
        "confirmed_payload_sha256": None, "confirmation_response": None,
    }
    monkeypatch.setattr(bench, "_user_uat_current_owner", lambda: (context, owner))
    monkeypatch.setattr(bench, "_user_uat_inspect_installed_candidate", lambda: {
        "status": "IDENTITY_VERIFIED_ONLY",
        "candidate_fingerprint_sha256": candidate_fingerprint,
        "installation_instance_fingerprint_sha256": instance_fingerprint,
    })
    monkeypatch.setattr(bench, "_user_uat_revalidate_source", lambda **_kwargs: None)
    payload = {
        "schema": "AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1",
        "task_id": "VIEW_ORDERS", "outcome": "COMPLETED", "user_note": "",
        "evidence_token": token,
    }
    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(lambda _n: bench._user_uat_confirm_task(payload), range(2)))
    assert responses[0] == responses[1]
    assert responses[0]["assessment"] == "USER_REPORTED_ONLY"
    assert len(store.writes) == 1

    conflicting = {**payload, "user_note": "不同内容"}
    with pytest.raises(BootstrapApplicationError) as conflict:
        bench._user_uat_confirm_task(conflicting)
    assert conflict.value.code == "PAPER_USER_UAT_EVIDENCE_TOKEN_REPLAY_CONFLICT"
    assert len(store.writes) == 1

    bench._user_uat_tokens.clear()
    with pytest.raises(BootstrapApplicationError) as unknown:
        bench._user_uat_confirm_task(payload)
    assert unknown.value.code == "PAPER_USER_UAT_EVIDENCE_TOKEN_UNKNOWN_OR_EVICTED"
    assert len(store.writes) == 1


def test_user_uat_owner_snapshot_accepts_profilelease_windows_path(monkeypatch, tmp_path):
    from types import SimpleNamespace

    import aq_next.paper_application as paper_application_module
    import aq_next.paper_bootstrap as paper_bootstrap_module
    import aq_next.paper_runtime_resources as resources_module
    from aq_next.paper_session import PaperSessionStore

    lease = _lease_support.current()
    profile = tmp_path.resolve()
    configuration_digest = "1" * 64
    assembly_digest = "2" * 64
    identity = {
        "schema": "AQN-PAPER-USER-UAT-IDENTITY/1",
        "account_id": "isolated-account", "session_id": "isolated-session",
        "profile_binding": "3" * 64, "configuration_digest": configuration_digest,
        "assembly_digest": assembly_digest, "strategy_digest": "4" * 64,
        "risk_digest": "5" * 64, "calendar_digest": "6" * 64,
        "model_digest": "7" * 64,
    }
    def controlled_ntp(command, **_kwargs):
        return resources_module.subprocess.CompletedProcess(
            command, 0, b"14:40:00, +0.125s\n", b"",
        )

    monkeypatch.setattr(resources_module.subprocess, "run", controlled_ntp)
    clock_owner = resources_module.WindowsNtpClock(
        clock_binding_id="PAPER-DEFAULT-CLOCK",
    )
    resources = resources_module.PaperRuntimeResources(
        snapshot_store=None, budget_client=None, ledger_clock=clock_owner,
        research_clock=clock_owner.research, snapshot_resolver=lambda _reference: None,
        trusted_clock_ready=True,
    )
    store = PaperSessionStore(
        profile, profile_lease=lease, configuration_digest=configuration_digest,
    )
    store._jobs_path = lease.assert_store_path(profile / "jobs.sqlite3")
    assert isinstance(store._jobs_path, Path)
    meta = {
        "account_id": identity["account_id"], "session_id": identity["session_id"],
        "profile_binding": identity["profile_binding"],
        "configuration_digest": configuration_digest,
    }
    monkeypatch.setattr(store, "verify_context", lambda **kwargs: meta)
    monkeypatch.setattr(store, "_read_verified", lambda: (meta, [], (0, "GENESIS"), None))
    monkeypatch.setattr(store, "read_user_uat_records", lambda: {
        "task_confirmations": [], "final_acceptances": [],
    })
    ledger = SimpleNamespace(
        snapshot=lambda: {"account_id": identity["account_id"]},
        clock=clock_owner,
    )
    spec = SimpleNamespace(
        trusted_clock_ready=True, clock_binding_id="PAPER-DEFAULT-CLOCK",
    )
    runtime = SimpleNamespace(
        _session_store=store, _ledger=ledger, _strategy_version="strategy-v1",
    )
    paper = SimpleNamespace(
        _runtime=runtime, _spec=spec, _runtime_qualification_resources=resources,
    )
    application = SimpleNamespace(
        paper_application=paper, _profile_lease=lease, profile_dir=profile,
        _paper_resources=resources,
        _require_restore_clear=lambda: None, _assert_profile=lambda: None,
        account_setup=lambda: {"status": "INITIALIZED", "account": {
            "account_id": identity["account_id"],
        }},
        account_configuration=lambda: {
            "status": "CONFIGURED", "configuration": {
                "digest": configuration_digest,
            },
        },
        account_assembly=lambda: {"status": "ASSEMBLED", "assembly": {
            "account_id": identity["account_id"],
            "configuration_digest": configuration_digest,
            "digest": assembly_digest,
        }},
    )
    monkeypatch.setattr(
        paper_bootstrap_module, "require_issued_bootstrap_application",
        lambda _application: application,
    )
    monkeypatch.setattr(
        paper_application_module, "require_issued_paper_application",
        lambda issued: issued,
    )
    monkeypatch.setattr(
        paper_application_module, "paper_user_uat_identity_context",
        lambda _issued: identity,
        raising=False,
    )
    bench = paper_bootstrap_module.BootstrapWorkbench.__new__(
        paper_bootstrap_module.BootstrapWorkbench,
    )
    bench.application = application

    owner = bench._user_uat_owner_snapshot()
    assert owner["store"] is store
    assert owner["identity"] == identity
    assert owner["session_sequence"] == 0
    assert owner["time_evidence"]["clock_origin"] == "WINDOWS_NTP_TIME_WINDOWS_COM@1"


def test_bootstrap_uat_first_start_can_record_real_blocker_from_issued_owner(tmp_path, monkeypatch):
    from copy import deepcopy

    import aq_next.native_installer as native_installer
    import aq_next.paper_runtime_resources as resources_module
    from aq_next.account_catalog import AccountCatalog
    from aq_next.paper_account_assembly import assemble_account_siblings
    from aq_next.paper_account_config import save_account_configuration
    from aq_next.paper_profile import calendar_binding_digest
    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from test_daily_account_config import request as daily_config_request
    from test_paper_account_config_v4 import _controlled_model_binding

    candidate = {
        "schema": "AQN-INSTALLED-CANDIDATE-IDENTITY/1",
        "status": "IDENTITY_VERIFIED_ONLY",
        "candidate_fingerprint_sha256": "a" * 64,
        "installation_instance_fingerprint_sha256": "b" * 64,
        "technical_acceptance": "NOT_ESTABLISHED",
        "user_acceptance": "NOT_ESTABLISHED",
    }
    monkeypatch.setattr(native_installer, "inspect_installed_candidate_identity", lambda _directory: candidate)
    def controlled_ntp(command, **_kwargs):
        return resources_module.subprocess.CompletedProcess(
            command, 0, b"14:40:00, +0.125s\n", b"",
        )

    monkeypatch.setattr(resources_module.subprocess, "run", controlled_ntp)

    def forbidden(*_args, **_kwargs):
        raise AssertionError("controlled UAT failure path must not dispatch a model or data provider")

    monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_args, **_kwargs: ())
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
    monkeypatch.setattr(resources_module.ObservedPaperMarketData, "probe", forbidden)
    catalog = AccountCatalog(tmp_path / "controlled-uat-catalog")
    created = catalog.create_account(
        name="CONTROLLED UAT first start", initial_cash="100000.00",
        command_key="controlled-uat-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    route, _ = _controlled_model_binding(profile, profile_lease=lease)
    routes = [{"role_id": role, "primary": deepcopy(route), "fallbacks": []} for role in MODEL_ROLE_IDS]
    config = daily_config_request(created["account_id"], routes=routes)
    config["clock_binding_id"] = "PAPER-DEFAULT-CLOCK"
    config["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
    config["calendar_id"] = "CN-EXCHANGE-SSE"
    config["calendar_digest"] = calendar_binding_digest(
        "CN-EXCHANGE-SSE", config["schedule"]["trading_days"],
    )
    saved = save_account_configuration(
        profile, profile_lease=lease, command_key="controlled-uat-save",
        configuration=config,
    )
    assembly = assemble_account_siblings(profile, lease, command_key="controlled-uat-assemble")
    assert assembly["configuration_digest"] == saved["digest"]

    with bootstrap_serving(profile) as (request, _root, _token):
        status, view = request()
        assert status == 200
        assert (
            view["account_setup"]["status"],
            view["account_configuration"]["status"],
            view["account_assembly"]["status"],
        ) == ("INITIALIZED", "CONFIGURED", "ASSEMBLED")
        status, inspection = request("user_uat_candidate_inspect", {
            "schema": "AQN-PAPER-USER-UAT-CANDIDATE-INSPECT-REQUEST/1",
        })
        assert status == 200
        assert inspection["current_context"] == "CANDIDATE_BOUND_SESSION_PENDING", inspection.get("blockers")
        assert (profile / "paper-session.sqlite3").exists(), "assembly prepared the original empty Session owner"

        status, start = request("start_paper_application", {
            "command_key": "terminal:start:controlled-uat-first-start",
        })
        assert status == 200
        assert start["status"] == "NOT_READY"
        assert (profile / "paper-session.sqlite3").exists()

        try:
            status, options = request("user_uat_evidence_options", {
                "schema": "AQN-PAPER-USER-UAT-EVIDENCE-OPTIONS-REQUEST/1",
                "task_id": "START",
            })
        except HTTPError as exc:
            pytest.fail(json.loads(exc.read()).get("error", "UAT evidence options rejected"))
        assert status == 200
        blocker = next(item for item in options["options"]
                       if item["source_ref"].startswith("paper-status-blocker:"))
        assert blocker["allowed_outcomes"] == ["BLOCKED", "NEEDS_GUIDANCE"]

        with pytest.raises(HTTPError) as completed:
            request("user_uat_confirm_task", {
                "schema": "AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1",
                "task_id": "START", "outcome": "COMPLETED", "user_note": "",
                "evidence_token": blocker["selection_token"],
            })
        assert completed.value.code == 422

        try:
            status, recorded = request("user_uat_confirm_task", {
                "schema": "AQN-PAPER-USER-UAT-TASK-CONFIRM-REQUEST/1",
                "task_id": "START", "outcome": "BLOCKED", "user_note": "启动未就绪，需查看原因。",
                "evidence_token": blocker["selection_token"],
            })
        except HTTPError as exc:
            pytest.fail(json.loads(exc.read()).get("error", "Blocked task report rejected"))
        assert status == 200
        assert recorded["status"] == "USER_REPORTED"
        status, readback = request("user_uat_read_records", {
            "schema": "AQN-PAPER-USER-UAT-READ-REQUEST/1",
        })
        assert status == 200
        assert readback["current"]["task_confirmations"][-1]["outcome"] == "BLOCKED"
        assert readback["current"]["task_confirmations"][-1]["task_id"] == "START"

    _lease_support.clear()


def test_retired_provider_gate_cannot_read_credentials_or_send_requests():
    script = Path(__file__).parents[1] / "packaging" / "verify_real_provider.py"
    command = """import runpy, sys
def audit(event, args):
    if event.startswith('socket.'):
        raise AssertionError('retired gate attempted networking')
sys.addaudithook(audit)
runpy.run_path(sys.argv[1], run_name='__main__')
"""
    result = subprocess.run([sys.executable, "-c", command, str(script)], capture_output=True, encoding="utf-8", errors="replace")
    assert result.returncode == 2
    assert "BLOCKED_VERIFIED_SERVICE_AND_BUDGET_REQUIRED" in result.stdout
    assert result.stderr == ""


def test_retired_phase1_gate_cannot_mislabel_current_acceptance():
    shell = shutil.which("pwsh") or shutil.which("powershell")
    if not shell:
        pytest.skip("PowerShell entrypoint requires PowerShell")
    script = Path(__file__).parents[1] / "packaging" / "verify_phase1.ps1"
    result = subprocess.run([shell, "-NoProfile", "-File", str(script)], capture_output=True, encoding="utf-8", errors="replace")
    assert result.returncode == 2
    assert "PHASE1_GATE=RETIRED_NO_CURRENT_UAT_EVIDENCE" in result.stdout
    assert "BLOCKED_VERIFIED_SERVICE_AND_BUDGET_REQUIRED" in result.stdout
    assert "BLOCKED_CONFIG" not in result.stdout


def test_ui_shell_pages_and_design_system_are_served(tmp_path):
    profile = tmp_path / "profile"
    lease = _lease_support.at(profile)
    bench = Workbench(profile, profile_lease=lease)
    try:
        with serving(bench) as (request, root, _token):
            for path in ("/ui/", "/ui/data.html", "/ui/research.html", "/ui/simulation.html",
                         "/ui/history.html", "/ui/settings.html"):
                with urlopen(root + path, timeout=3) as response:
                    body = response.read().decode()
                assert "QuantVista" in body
                if path == "/ui/settings.html":
                    assert "location.replace('/settings.html')" in body
                    assert '<a href="/settings.html">' in body
                else:
                    assert "/ui/app.js" in body
            with urlopen(root + "/settings.html", timeout=3) as response:
                settings_body = response.read().decode()
                assert "/js/pages/settings.js" in settings_body
                for control in (
                    'id="model-form"',
                    'id="model-quick-model"',
                    'id="model-model-choice"',
                    'id="fetch-models"',
                    'id="model-separate-deep"',
                    'id="model-deep-model"',
                    'id="save-model"',
                ):
                    assert control in settings_body
                assert 'id="model-deep-select"' not in settings_body
            with urlopen(root + "/ui/app.js", timeout=3) as response:
                script = response.read()
                assert b"normalizeState" in script
                assert b"__AQN_TOKEN" in script
            with urlopen(root + "/ui/simulation.html", timeout=3) as response:
                sim = response.read().decode()
            assert "init-form" in sim
            assert "config-form" in sim
            assert "assemble-form" in sim
            with urlopen(root + "/design-system/tokens.css", timeout=3) as response:
                assert response.status == 200
            with urlopen(root + "/js/workbench-state.js", timeout=3) as response:
                assert b"normalizeState" in response.read()
            # The terminal is the product homepage; legacy pages stay reachable.
            with urlopen(root + "/", timeout=3) as response:
                root_body = response.read()
            assert b"/js/terminal.js" in root_body
            assert b'data-nav="home"' in root_body
            with urlopen(root + "/workbench", timeout=3) as response:
                workbench_body = response.read()
            assert b"workbench.js" in workbench_body
            with urlopen(root + "/js/app.js", timeout=3) as response:
                assert b"__AQN_TOKEN" in response.read()
            with urlopen(root + "/simulation.html", timeout=3) as response:
                assert b"data-page" in response.read()
    finally:
        bench.close()


def test_single_page_terminal_is_served_and_can_write(tmp_path, monkeypatch):
    """The option-E /app terminal must be able to WRITE, not only to read.

    A page can load and render perfectly while every write it attempts is
    rejected before reaching the workbench: the CSRF token is injected per entry
    point, and an entry point that was not added to that injection reads fine but
    gets 403 CSRF_REJECTED on every POST.  So this asserts the write path, not
    just that the HTML is served.

    Two assertions here were deliberately strengthened after the audit found
    them weaker than they read:

      * the host is ``BootstrapWorkbench`` (what the product serves), not
        ``Workbench`` -- on the legacy host every chain action ends in
        ``RUNTIME_RESOURCES_REQUIRED``, so "not CSRF-rejected" was true even for
        a page that could never complete a single write;
      * the write must now SUCCEED (200), not merely clear the gate.
    """
    from datetime import date, datetime, timedelta

    from aq_next.data.trading_calendar import (
        GRADE_SYNTHETIC_TEST,
        TradingCalendarProducer,
        build_calendar,
    )

    def deterministic_calendar(self, *, as_of, horizon):
        first = as_of.date() if isinstance(as_of, datetime) else date.fromisoformat(str(as_of)[:10])
        days = []
        candidate = first
        while len(days) < horizon:
            if candidate.weekday() < 5:
                days.append(candidate.isoformat())
            candidate += timedelta(days=1)
        calendar = build_calendar(
            days=days,
            market=self.market,
            calendar_id=self.calendar_id,
            source="HTTP_TEST_CALENDAR_FIXTURE",
            source_grade=GRADE_SYNTHETIC_TEST,
            acquired_at=as_of.isoformat() if hasattr(as_of, "isoformat") else str(as_of),
        )
        return calendar, tuple(days)

    monkeypatch.setattr(TradingCalendarProducer, "upcoming", deterministic_calendar)
    with bootstrap_serving(tmp_path / "profile") as (request, root, token):
        with urlopen(root + "/app/?mode=paper", timeout=3) as response:
            page = response.read().decode()
        assert response.status == 200
        assert "QuantVista" in page
        # The single-page terminal boots its own module, not the shell's.
        assert "/js/terminal.js" in page
        assert "/ui/app.js" not in page
        # Only primary destinations belong in the terminal masthead.
        nav = re.search(r'<nav class="pillnav" id="nav"[\s\S]*?</nav>', page).group(0)
        assert ["home", "ledger", "quick"] == re.findall(r'data-nav="([^"]+)"', nav)
        assert all(label in nav for label in ("工作台", "账本", "设置"))
        assert "<details" not in nav
        # Its stylesheet must be served too, or the layout collapses.
        assert "/design-system/single-page.css" in page
        with urlopen(root + "/design-system/single-page.css", timeout=3) as response:
            assert response.status == 200

        # Every module the terminal imports must resolve, or the page loads
        # and then silently does nothing.
        for module in (
            "/js/terminal/store.js",
            "/js/terminal/format.js",
            "/js/terminal/command.js",
            "/js/terminal/account-chain.js",
            "/js/terminal/wiring.js",
            "/js/views/home.js",
            "/js/views/strategy.js",
            "/js/views/team.js",
            "/js/views/ledger.js",
            "/js/views/setup.js",
        ):
            with urlopen(root + module, timeout=3) as response:
                assert response.status == 200, module

        # The boot module must carry the CSRF token, and it must be the one the
        # server actually accepts.
        with urlopen(root + "/js/terminal.js", timeout=3) as response:
            boot = response.read().decode()
        match = re.search(r"window\.__AQN_TOKEN=(\".*?\"|\d+)", boot)
        assert match, "the terminal boot module must carry the CSRF token"
        assert json.loads(match.group(1)) == token

        # And the write itself must work -- not merely avoid a 403.  This walks
        # enough of the account chain to prove the page can actually change
        # state: initialize, then derive (the step the setup view performs).
        status, body = request("initialize_account",
                               {"command_key": "http:app:1", "initial_cash": "100000.00"})
        assert status == 200, body
        assert body["status"] == "INITIALIZED"

        status, derived = request("derive_account_configuration", {"minimal": {
            "symbols": ["600000.SH", "000001.SZ"],
            "strategy_version": "paper-default@1",
            "model_name": "qwen3-4b",
            "model_provider_id": "llama-cpp",
        }})
        assert status == 200, derived
        assert derived["status"] == "DERIVED"
        assert derived["calendar_provenance"]["trading_days"] == "SYNTHETIC_TEST"
        # The setup view hands this straight back to configure_account, so it
        # must be a complete request rather than a partial suggestion.
        assert len(derived["configuration"]) == 16

        # The six-page compatibility shell must still answer, unchanged.
        for path in ("/", "/ui/", "/ui/simulation.html"):
            with urlopen(root + path, timeout=3) as response:
                assert response.status == 200, path


def test_completed_restore_can_search_only_its_document_index_without_paper(tmp_path, monkeypatch):
    from aq_next import paper_bootstrap
    from aq_next.paper_account import inspect_account_identity
    from aq_next.persistence import profile_restore_stage
    from aq_next.persistence.document_library import DocumentLibrary

    profile = tmp_path / "profile"
    with bootstrap_serving(profile) as (request, _, _):
        status, result = request("initialize_account", {
            "command_key": "http:restored-documents:1", "initial_cash": "100000.00",
        })
        assert status == 200 and result["status"] == "INITIALIZED"
    account_id = inspect_account_identity(profile)["account"]["account_id"]
    database = profile / "research-documents.sqlite3"
    doc = DocumentLibrary(database, account_id=account_id).import_bytes("restored.md", b"sample facts\n")
    DocumentLibrary(database, account_id="other-account").import_bytes("unrelated.md", b"sample facts\n")

    # Exercise a cold Bootstrap and its HTTP fences without repeating bundle
    # creation, restore, or Authority replay in a document-scope test.
    proof = profile_restore_stage.ProfileRestoreCompletionResult(
        schema_id="AQN-PROFILE-RESTORE-COMPLETION-RESULT/1",
        status="COMPLETED_STOPPED", marker_status="COMPLETED", runtime_state="STOPPED",
        activation_authorized=False, completion_id="completion", migration_id="migration",
        cut_id="cut", grant_id="grant", profile_id="profile", account_id=account_id,
        target_profile_binding="1" * 64, source_manifest_sha256="2" * 64,
        owner_successor_sha256="3" * 64, completion_sha256="4" * 64,
    )
    monkeypatch.setattr(paper_bootstrap, "_profile_restore_marker_status", lambda _: "COMPLETED")
    monkeypatch.setattr(profile_restore_stage, "verify_profile_restore_completion", lambda **_: proof)
    monkeypatch.setattr(
        paper_bootstrap.BootstrapWorkbench, "_workbench_for_current_state",
        lambda _: pytest.fail("restored document search must not construct a live Workbench"),
    )

    with bootstrap_serving(profile) as (request, root, _):
        lease_paths = (_lease_support.at(profile).lock_path,)
        before = _profile_tree(profile, lease_paths=lease_paths)
        status, result = request("research_documents_search", {"query": "SAMPLE FACTS"})
        assert status == 200
        hit, = result["references"]
        assert (hit["document_id"], hit["title"], hit["snippet"]) == (
            doc.id, "restored.md", "sample facts",
        )
        for action, payload in (
            ("research_documents_delete", {"document_id": doc.id}),
            ("resume", {"command_key": "http:restored-documents:resume"}),
        ):
            with pytest.raises(HTTPError) as rejection:
                request(action, payload)
            assert rejection.value.code == 409
            assert json.load(rejection.value)["code"] == "PROFILE_RESTORE_COMPLETED_READ_ONLY"
        with urlopen(root + "/api/runtime-activity", timeout=3) as response:
            assert json.load(response) == {
                "schema": "AQN-RUNTIME-ACTIVITY/1", "application_open": False,
                "worker_running": False, "execution_authority": False,
            }
        assert _profile_tree(profile, lease_paths=lease_paths) == before


def test_paper_document_http_import_search_and_delete_without_model_or_path(tmp_path):
    from urllib.parse import quote

    from test_paper_application import _create, _spec, model_url

    with contextmanager(model_url.__wrapped__)() as (model, url):
        application, profile, lease, *_ = _create(tmp_path, url, spec=_spec())
        try:
            bench = Workbench(profile, application=application)
            with serving(bench) as (request, root, token):
                database = profile / "research-documents.sqlite3"
                assert request("research_documents_search", {"query": "002023.SZ"}) == {"references": []}
                assert not database.exists()

                def upload(name):
                    headers = {
                        "Content-Type": "application/octet-stream",
                        "X-AQN-CSRF": token,
                        "X-AQN-Document-Filename": quote(name),
                    }
                    body = "# Research\n\n\u6d77\u7279\u9ad8\u65b0 002023.SZ\n".encode()
                    with urlopen(Request(root + "/api/workbench/research_documents_import",
                                         data=body, headers=headers), timeout=5) as response:
                        return json.load(response)

                with pytest.raises(HTTPError) as rejection:
                    upload(r"C:\outside.txt")
                assert rejection.value.code == 400
                assert json.load(rejection.value)["code"] == "DOCUMENT_FILENAME_INVALID"
                assert not database.exists()

                title = "\u4e2a\u4eba\u7814\u7a76.md"
                doc = upload(title)["document"]
                hit, = request("research_documents_search", {"query": "002023.sz"})["references"]
                assert (doc["title"], hit["title"], hit["document_id"], hit["page"]) == (
                    title, title, doc["id"], None,
                )
                assert hit["first_line"] <= 3 <= hit["last_line"] and "002023.SZ" in hit["snippet"]
                assert request("research_documents_delete", {"document_id": doc["id"]}) == {"deleted": True}
                assert request("research_documents_search", {"query": "002023.SZ"}) == {"references": []}
                assert not (profile / title).exists() and database.is_file()
            assert model.requests == []
            assert application.status()["scheduler"]["plan_state"] == "PAUSED"
        finally:
            application.close()
            lease.close()
