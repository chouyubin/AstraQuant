"""Changed Bootstrap admission only; no migration/credentials/account fixtures."""
from contextlib import nullcontext
import json
from types import SimpleNamespace

import pytest

import aq_next.paper_bootstrap as bootstrap
import aq_next.persistence.profile_cut_authority as authority


@pytest.fixture
def retired(monkeypatch):
    calls = []
    app = object.__new__(bootstrap.BootstrapApplication)
    app._profile_lease = SimpleNamespace(operation=nullcontext)
    app._paper_application = None
    app.restore_marker_status = lambda: "ABSENT"

    def reject(*, profile_lease):
        assert profile_lease is app._profile_lease
        calls.append(profile_lease)
        raise authority.ProfileCutAuthorityError("PROFILE_TRANSFER_SOURCE_RETIRED")

    monkeypatch.setattr(authority, "assert_profile_transfer_execution_allowed", reject, raising=False)
    return app, calls


@pytest.mark.parametrize("action", ["RESUME", "START"])
def test_retired_profile_cannot_resume_or_start(retired, action):
    app, calls = retired
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.control_paper_application(command_key="control", action=action)
    assert exc.value.code == "PROFILE_TRANSFER_SOURCE_RETIRED"
    assert len(calls) == 1


@pytest.mark.parametrize("action", ["PAUSE", "STOP"])
def test_retirement_does_not_prevent_restricted_drain_controls(retired, action):
    app, calls = retired
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.control_paper_application(command_key="control", action=action)
    # The command reaches the existing host check, not the transfer fence.
    assert exc.value.code == "PAPER_APPLICATION_REQUIRED"
    assert calls == []


def test_transfer_remediation_does_not_override_pending_restore(retired):
    app, calls = retired
    app.restore_marker_status = lambda: "PENDING"
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.control_paper_application(command_key="stop", action="STOP")
    assert exc.value.code == "PROFILE_RESTORE_PENDING"
    assert calls == []


def test_transfer_does_not_allow_emergency_release(retired):
    app, calls = retired
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.release_emergency_stop_paper_application(command_key="release")
    assert exc.value.code == "PROFILE_TRANSFER_SOURCE_RETIRED"
    assert len(calls) == 1


def test_emergency_stop_remains_available_during_transfer(retired, monkeypatch):
    app, calls = retired
    def existing_issued_check(_app):
        raise bootstrap.BootstrapApplicationError("PAPER_APPLICATION_REQUIRED")
    monkeypatch.setattr(bootstrap, "require_issued_bootstrap_application", existing_issued_check)
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.emergency_stop_paper_application(command_key="stop", reason="user stop")
    assert exc.value.code == "PAPER_APPLICATION_REQUIRED"
    assert calls == []


def test_transfer_failure_status_is_readable_without_sensitive_details(retired, monkeypatch):
    app, _ = retired
    app._close_admission = SimpleNamespace(current_capabilities=lambda: (None, None))
    app._require_open = lambda: None
    app._assert_profile = lambda: None
    monkeypatch.setattr(bootstrap, "require_issued_bootstrap_application", lambda value: value)
    status = app.status()
    assert status["status"] == "NOT_READY"
    assert status["reasons"] == ["PROFILE_TRANSFER_SOURCE_RETIRED"]
    assert status["profile_transfer"]["execution_allowed"] is False


def test_authority_failure_is_not_treated_as_no_transfer(retired, monkeypatch, capsys):
    app, _ = retired
    def broken(**_kwargs):
        try:
            raise LookupError("private nested authority detail")
        except LookupError as exc:
            raise RuntimeError("private authority detail") from exc
    monkeypatch.setattr(authority, "assert_profile_transfer_execution_allowed", broken)
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app._require_restore_clear()
    assert exc.value.code == "PROFILE_TRANSFER_STATE_INVALID"
    assert "private" not in str(exc.value)
    diagnostic = capsys.readouterr().err
    assert "AQ_NEXT_BOOTSTRAP_FAILURE" in diagnostic
    assert "PROFILE_TRANSFER_STATE_INVALID" in diagnostic
    assert "RuntimeError" in diagnostic and "LookupError" in diagnostic
    assert "private" not in diagnostic and "nested authority detail" not in diagnostic
    payload = json.loads(diagnostic.partition(" ")[2])
    assert payload["code"] == "PROFILE_TRANSFER_STATE_INVALID"
    assert len(payload["chain"]) <= 6
    assert all(len(item["frames"]) <= 5 for item in payload["chain"])


def test_open_failure_logs_bounded_metadata_without_exception_text(retired, capsys, tmp_path):
    app, _ = retired
    app._require_restore_clear = lambda: None
    app._lock = nullcontext()
    app._profile_lease = SimpleNamespace(operation=nullcontext)
    app._require_open = lambda: None
    app._assert_profile = lambda: None
    app._require_transfer_execution = lambda: None
    app._paper_application = None
    app._profile_dir = tmp_path
    app._config6_data_source_settings_instance = None
    app._partial_resource_close_cursor = None
    app.account_configuration = lambda: {
        "status": "CONFIGURED",
        "configuration": {"schema": "AQN-PAPER-ACCOUNT-CONFIG/5"},
    }
    app.account_assembly = lambda: {"status": "ASSEMBLED"}

    def broken_factory(*_args, **_kwargs):
        try:
            raise LookupError("private deepest factory response")
        except LookupError as root:
            root.code = "bad private code"
            try:
                raise ValueError("private resource response") from root
            except ValueError as resource:
                resource.code = "RESOURCE_BUILD_FAILED"
                try:
                    raise RuntimeError("private authority response") from resource
                except RuntimeError as authority_error:
                    authority_error.code = "invalid private authority code"
                    raise RuntimeError("private factory response") from authority_error

    app._resource_factory = broken_factory
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        app.open_paper_application(command_key="open")
    assert exc.value.code == "PAPER_APPLICATION_OPEN_FAILED"
    assert app._paper_runtime_open_state == "UNKNOWN"
    diagnostic = capsys.readouterr().err
    assert "AQ_NEXT_BOOTSTRAP_FAILURE" in diagnostic
    assert "PAPER_APPLICATION_OPEN_FAILED" in diagnostic
    assert "LookupError" in diagnostic
    assert "private" not in diagnostic and "response" not in diagnostic
    payload = json.loads(diagnostic.partition(" ")[2])
    assert payload["code"] == "PAPER_APPLICATION_OPEN_FAILED"
    assert len(payload["chain"]) == 4
    assert [item["type"] for item in payload["chain"]] == [
        "RuntimeError", "RuntimeError", "ValueError", "LookupError",
    ]
    assert [item["code"] for item in payload["chain"]] == [
        None, None, "RESOURCE_BUILD_FAILED", None,
    ]
    assert len(payload["chain"]) <= 6
    assert all(len(item["frames"]) <= 5 for item in payload["chain"])


@pytest.mark.parametrize("action", ["activate_paper_preset", "manual_order_preview_confirm"])
def test_delegated_write_cannot_bypass_transfer_fence(retired, monkeypatch, action):
    app, _ = retired
    app._require_open = lambda: None
    app._assert_profile = lambda: None
    monkeypatch.setattr(bootstrap, "require_issued_bootstrap_application", lambda value: value)
    workbench = object.__new__(bootstrap.BootstrapWorkbench)
    workbench.application = app
    def forbidden(*_args):
        pytest.fail("retired source reached delegated mutation")
    workbench._execute_admitted = forbidden
    with pytest.raises(bootstrap.BootstrapApplicationError) as exc:
        bootstrap.BootstrapWorkbench.execute.__wrapped__(workbench, action, {})
    assert exc.value.code == "PROFILE_TRANSFER_SOURCE_RETIRED"


def test_readonly_archive_remains_queryable(retired, monkeypatch):
    app, calls = retired
    app._require_open = lambda: None
    app._assert_profile = lambda: None
    monkeypatch.setattr(bootstrap, "require_issued_bootstrap_application", lambda value: value)
    workbench = object.__new__(bootstrap.BootstrapWorkbench)
    workbench.application = app
    workbench._execute_admitted = lambda action, payload: {"items": []}
    assert bootstrap.BootstrapWorkbench.execute.__wrapped__(workbench, "research_archives", {}) == {"items": []}
    assert calls == []
