from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.paper_account import PaperAccountError, inspect_account_setup
from aq_next.paper_account_config import (
    FILE_NAME,
    PaperAccountConfigError,
    diagnose_account_configuration,
    expected_binding_digests,
    inspect_account_configuration,
    save_account_configuration,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease


def _payload(**overrides):
    body = {
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "a" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "b" * 64,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "schedule": {
            "schedule_id": "intraday-open",
            "version": 1,
            "calendar_id": "SSE-2026",
            "trading_days": ["2026-09-15", "2026-09-16"],
            "run_times": ["10:00:00"],
            "window_start": "09:30:00",
            "window_end": "15:00:00",
            "freeze_time": "15:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
            "schema": "AQN-PAPER-SCHEDULE/1",
        },
        "symbols": ["600000.SH", "000001.SZ"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    body.update(overrides)
    # The digests must describe the policy and calendar this body actually
    # names.  The write path now proves that instead of trusting a well-shaped
    # value, so a helper that hardcoded "a"*64 would simply be a configuration
    # that cannot be saved.  A test that deliberately wants a wrong digest can
    # still pass one in ``overrides`` and it is left untouched.
    expected_policy, expected_calendar = expected_binding_digests(
        policy_id=body["policy_id"],
        symbols=body["symbols"],
        calendar_id=body["calendar_id"],
        trading_days=body["schedule"]["trading_days"],
    )
    if "policy_digest" not in overrides:
        body["policy_digest"] = expected_policy
    if "calendar_digest" not in overrides:
        body["calendar_digest"] = expected_calendar
    return body


def _application(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


def _initialize(workbench, cash="125000.00"):
    return workbench.execute(
        "initialize_account", {"command_key": "init-cfg", "initial_cash": cash}
    )


def test_configure_requires_initialized_account_and_does_not_create_ledger(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        with pytest.raises(PaperAccountConfigError) as failure:
            save_account_configuration(
                profile,
                profile_lease=lease,
                command_key="cfg-1",
                configuration=_payload(),
            )
    finally:
        lease.close()
    assert failure.value.code == "ACCOUNT_NOT_INITIALIZED"
    assert not (profile / "paper.sqlite3").exists()
    assert not (profile / FILE_NAME).exists()


def test_configure_binds_existing_account_without_rewriting_history(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        receipt = _initialize(workbench)
        account_id = receipt["account_id"]
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        saved = workbench.execute(
            "configure_account",
            {"command_key": "cfg-bind", "configuration": _payload()},
        )
        assert saved["status"] == "CONFIGURED"
        assert saved["account_id"] == account_id
        assert saved["initial_cash"] == "125000.00"
        # Initialization history bytes must remain unchanged.
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
        inspected = inspect_account_configuration(profile)
        assert inspected["status"] == "CONFIGURED"
        assert inspected["configuration"]["command_key"] == "cfg-bind"
        assert inspect_account_setup(profile)["status"] == "COMPLETE"
        status = workbench.status()
        assert status["account_configuration"]["status"] == "CONFIGURED"
        assert status["application"]["reasons"]
        assert status["readiness"] == {
            "model": False,
            "data": False,
            "clock": False,
            "fill": False,
            "policy": False,
        }
    finally:
        application.close()
        lease.close()


def test_read_only_diagnostic_keeps_unknown_policy_binding_rejected(tmp_path):
    import json

    from aq_next.paper_account_config import _body_digest, _canonical
    from aq_next.paper_account_assembly import inspect_account_reassembly_candidate

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        workbench.execute(
            "configure_account",
            {"command_key": "cfg-diagnostic", "configuration": _payload()},
        )
        workbench.execute("assemble_account", {"command_key": "asm-diagnostic"})
        path = profile / FILE_NAME
        body = json.loads(path.read_text(encoding="utf-8"))
        body["policy_digest"] = "9" * 64
        body["digest"] = _body_digest(body)
        path.write_text(_canonical(body) + "\n", encoding="utf-8")

        config_before = path.read_bytes()
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        diagnostic = diagnose_account_configuration(profile)
        candidate = inspect_account_reassembly_candidate(profile)

        assert diagnostic["status"] == "REJECTED"
        assert diagnostic["reason"] == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        assert diagnostic["body_digest"] == "VALID"
        assert diagnostic["account_identity"] == "VERIFIED"
        assert diagnostic["policy_binding"] == "UNREPRODUCED"
        assert diagnostic["calendar_binding"] == "MATCH"
        assert diagnostic["ledger_binding"] == "NOT_READ"
        assert diagnostic["model_grant"] == "NOT_QUERIED"
        assert diagnostic["credential_binding"] == "NOT_READ"
        assert diagnostic["source_qualification"] == "NOT_QUERIED"
        assert diagnostic["migration_candidate"] == {
            "status": "NOT_ISSUED",
            "payload": None,
            "reason": "LEDGER_BINDING_NOT_VERIFIED",
        }
        assert candidate["status"] == "BLOCKED"
        assert candidate["candidate"] is None
        assert candidate["assembly"] == {
            "status": "REJECTED",
            "reason": "ACCOUNT_ASSEMBLY_RECEIPT_STALE",
        }
        assert candidate["ledger_binding"] == "NOT_QUERIED"
        assert candidate["profile_mutation"] == "NONE"
        state = workbench.status()
        assert state["account_configuration"]["status"] == (
            "STALE_DIGEST_REQUIRES_RECONFIGURE"
        )
        assert state["account_configuration"]["policy_binding"] == "UNREPRODUCED"
        assert state["account_configuration"]["calendar_binding"] == "MATCH"
        assert state["account_configuration"]["body_digest"] == "VALID"
        assert state["account_configuration"]["profile_mutation"] == "NONE"
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        assert path.read_bytes() == config_before
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
    finally:
        application.close()
        lease.close()


def test_read_only_diagnostic_rejects_account_identity_tampering(tmp_path):
    import json

    from aq_next.paper_account_config import _body_digest, _canonical

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        workbench.execute(
            "configure_account",
            {"command_key": "cfg-identity-diagnostic", "configuration": _payload()},
        )
        path = profile / FILE_NAME
        body = json.loads(path.read_text(encoding="utf-8"))
        body["account_id"] = "TEST-FOREIGN-ACCOUNT"
        body["digest"] = _body_digest(body)
        path.write_text(_canonical(body) + "\n", encoding="utf-8")

        config_before = path.read_bytes()
        diagnostic = diagnose_account_configuration(profile)
        assert diagnostic["status"] == "REJECTED"
        assert diagnostic["reason"] == "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"
        assert diagnostic["account_identity"] == "MISMATCH"
        assert diagnostic["migration_candidate"]["status"] == "NOT_ISSUED"
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"
        assert path.read_bytes() == config_before
    finally:
        application.close()
        lease.close()


def test_configure_is_idempotent_for_same_key_and_rejects_conflict(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        first = workbench.execute(
            "configure_account",
            {"command_key": "cfg-same", "configuration": _payload()},
        )
        second = workbench.execute(
            "configure_account",
            {"command_key": "cfg-same", "configuration": _payload()},
        )
        assert first == second
        config_bytes_before_conflict = (profile / FILE_NAME).read_bytes()
        ledger_bytes_before_conflict = (profile / "paper.sqlite3").read_bytes()
        account_before_conflict = inspect_account_setup(profile)["account"]
        # A conflicting configuration must still be rejected, but it now has to
        # be one the digest rule accepts: "c"*64 would be refused earlier as a
        # digest mismatch and never reach the conflict check.  strategy_version
        # is outside the policy/calendar digests, so changing it produces a
        # genuinely different configuration that is still digest-valid.
        conflicting = _payload(strategy_version="paper-default@2")
        with pytest.raises(BootstrapApplicationError) as conflict:
            workbench.execute(
                "configure_account",
                {"command_key": "cfg-other", "configuration": conflicting},
            )
        assert conflict.value.code == "ACCOUNT_ALREADY_CONFIGURED"
        assert (profile / FILE_NAME).read_bytes() == config_bytes_before_conflict
        assert (profile / "paper.sqlite3").read_bytes() == ledger_bytes_before_conflict
        assert inspect_account_setup(profile)["account"] == account_before_conflict
        assert inspect_account_configuration(profile)["configuration"]["command_key"] == "cfg-same"
        with pytest.raises(BootstrapApplicationError) as idempotency:
            workbench.execute(
                "configure_account",
                {"command_key": "cfg-same", "configuration": conflicting},
            )
        assert idempotency.value.code == "ACCOUNT_CONFIG_IDEMPOTENCY_CONFLICT"
        assert (profile / FILE_NAME).read_bytes() == config_bytes_before_conflict
        assert (profile / "paper.sqlite3").read_bytes() == ledger_bytes_before_conflict
        assert inspect_account_setup(profile)["account"] == account_before_conflict
    finally:
        application.close()
        lease.close()


def test_configure_rejects_account_mismatch_and_unknown_fields(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        with pytest.raises(BootstrapApplicationError) as invalid:
            workbench.execute(
                "configure_account",
                {
                    "command_key": "cfg-bad",
                    "configuration": _payload(**{"extra": 1}),
                },
            )
        assert invalid.value.code == "ACCOUNT_CONFIG_REQUEST_INVALID"
        assert not (profile / FILE_NAME).exists()
    finally:
        application.close()
        lease.close()


def test_failed_publish_cleanup_does_not_leave_partial_configuration(tmp_path, monkeypatch):
    import aq_next.paper_account_config as config

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        original_inspect = config.inspect_account_configuration

        def failing_inspect(_profile):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_VERIFY_FAILED")

        monkeypatch.setattr(config, "inspect_account_configuration", failing_inspect)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account",
                {"command_key": "cfg-fail", "configuration": _payload()},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_VERIFY_FAILED"
        assert not (profile / FILE_NAME).exists()
        monkeypatch.setattr(config, "inspect_account_configuration", original_inspect)
        saved = workbench.execute(
            "configure_account",
            {"command_key": "cfg-fail", "configuration": _payload()},
        )
        assert saved["command_key"] == "cfg-fail"
        assert inspect_account_setup(profile)["status"] == "COMPLETE"
    finally:
        application.close()
        lease.close()


def test_configuration_survives_application_restart(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        workbench.execute(
            "configure_account",
            {"command_key": "cfg-restart", "configuration": _payload()},
        )
    finally:
        application.close()
        lease.close()

    application, lease, workbench = _application(profile)
    try:
        status = workbench.status()
        assert status["account_setup"]["status"] == "INITIALIZED"
        assert status["account_configuration"]["status"] == "CONFIGURED"
        assert status["account_configuration"]["configuration"]["command_key"] == "cfg-restart"
        # Initialization remains single-shot after configuration exists.
        with pytest.raises(BootstrapApplicationError) as again:
            workbench.execute(
                "initialize_account",
                {"command_key": "other", "initial_cash": "1.00"},
            )
        assert again.value.code == "ACCOUNT_ALREADY_INITIALIZED"
    finally:
        application.close()
        lease.close()


def test_unknown_configuration_bytes_are_preserved_and_block(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        path = profile / FILE_NAME
        path.write_bytes(b"not json")
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_FILE_INVALID"
        assert path.read_bytes() == b"not json"
    finally:
        application.close()
        lease.close()


def test_crafted_body_with_recomputed_digest_is_rejected(tmp_path):
    import hashlib
    import json

    from aq_next.paper_account_config import _body_digest, _canonical

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        body = {
            # Current schema: the point of this test is that re-applying the
            # field grammar rejects a hand-crafted body even when its own
            # ``digest`` was recomputed over the garbage.  A /2 header would be
            # refused earlier, by name, and never exercise that rule.
            "schema": "AQN-PAPER-ACCOUNT-CONFIG/3",
            "status": "CONFIGURED",
            "command_key": "crafted",
            "account_id": "paper-account-" + "0" * 32,
            "initial_cash": "125000.00",
            "strategy_version": "paper-default@1",
            "policy_id": "has space",
            "policy_digest": "a" * 64,
            "calendar_id": "SSE-2026",
            "calendar_digest": "b" * 64,
            "schedule_id": "intraday-open",
            "schedule_version": 10**12,
            "schedule": {
                "schedule_id": "intraday-open",
                "version": 10**12,
                "calendar_id": "SSE-2026",
                "trading_days": ["2026-09-15"],
                "run_times": ["10:00:00"],
                "window_start": "09:30:00",
                "window_end": "15:00:00",
                "freeze_time": "15:00:00",
                "max_lateness_seconds": 60,
                "max_clock_uncertainty_seconds": 1,
                "timezone": "Asia/Shanghai",
                "schema": "AQN-PAPER-SCHEDULE/1",
            },
            "symbols": ["600000.SH"],
            "model_grant_id": "local-qwen3-4b",
            "model_grant_version": 1,
            "model_account_id": "local-model",
            "model_name": "",
            "model_provider_id": "llama-cpp",
            "data_binding_id": "hithink-contract",
            "clock_binding_id": 123,
        }
        body["digest"] = _body_digest(body)
        path = profile / FILE_NAME
        path.write_bytes((_canonical(body) + "\n").encode("utf-8"))
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code in {
            "ACCOUNT_CONFIG_FILE_INVALID",
            "ACCOUNT_CONFIG_FIELD_INVALID",
        }
        assert path.exists()
    finally:
        application.close()
        lease.close()


def test_invalid_command_key_is_config_error_not_account_error(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account",
                {"command_key": "", "configuration": _payload()},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_FIELD_INVALID"
    finally:
        application.close()
        lease.close()


def _write_config1(profile: Path, account_id: str, initial_cash: str) -> None:
    import hashlib
    import json

    def canonical(value):
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)

    body = {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/1",
        "status": "CONFIGURED",
        "command_key": "cfg-v1",
        "account_id": account_id,
        "initial_cash": initial_cash,
        "strategy_version": "paper-default@1",
        "policy_id": "PAPER_DEFAULT_POLICY",
        "policy_digest": "a" * 64,
        "calendar_id": "SSE-2026",
        "calendar_digest": "b" * 64,
        "schedule_id": "intraday-open",
        "schedule_version": 1,
        "symbols": ["600000.SH"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    body["digest"] = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
    (profile / FILE_NAME).write_text(canonical(body) + "\n", encoding="utf-8")


def test_config1_inspect_is_unsupported_and_upgrade_rewrites_to_current_schema(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        setup = inspect_account_setup(profile)
        account = setup["account"]
        _write_config1(profile, account["account_id"], account["initial_cash"])
        with pytest.raises(PaperAccountConfigError) as failure:
            inspect_account_configuration(profile)
        assert failure.value.code == "ACCOUNT_CONFIG_SCHEMA_UNSUPPORTED"

        upgraded = workbench.execute(
            "configure_account",
            {"command_key": "cfg-upgrade", "configuration": _payload()},
        )
        assert upgraded["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/3"
        assert upgraded["command_key"] == "cfg-upgrade"
        assert upgraded["schedule"]["schedule_id"] == "intraday-open"
        current = inspect_account_configuration(profile)
        assert current["status"] == "CONFIGURED"
        assert current["configuration"]["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/3"
    finally:
        application.close()
        lease.close()


def test_config1_upgrade_rejects_account_mismatch(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _initialize(workbench)
        _write_config1(profile, "other-account@1", "125000.00")
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "configure_account",
                {"command_key": "cfg-bad-upgrade", "configuration": _payload()},
            )
        assert failure.value.code == "ACCOUNT_CONFIG_ACCOUNT_MISMATCH"
        assert (profile / FILE_NAME).exists()
    finally:
        application.close()
        lease.close()


def test_open_paper_status_returns_read_only_config3_diagnostic(tmp_path, monkeypatch):
    import json

    from aq_next.paper_account_config import _body_digest, _canonical
    from test_paper_start_application import _ready_resource_factory

    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = ProfileLease.acquire(profile)
    application = create_bootstrap_application(
        profile, lease, resource_factory=_ready_resource_factory(),
    )
    workbench = bootstrap_workbench_for(application)
    try:
        _initialize(workbench)
        workbench.execute(
            "configure_account",
            {"command_key": "cfg-open-diagnostic", "configuration": _payload()},
        )
        workbench.execute(
            "assemble_account", {"command_key": "asm-open-diagnostic"},
        )
        opened = workbench.execute(
            "open_paper_application", {"command_key": "open-config-diagnostic"},
        )
        assert opened["host_origin"] == "OPENED_NOW"
        assert application.paper_application is not None
        risk_before = application.paper_application.status()["runtime"]["ledger"]
        assert risk_before["new_enabled"] is False

        def forbidden_restore_call(*_args, **_kwargs):
            raise AssertionError("normal status attempted a restore-authority operation")

        for name in (
            "load_restore_target_grant",
            "revalidate_profile_restore_target",
            "record_profile_restore_adoption",
        ):
            monkeypatch.setattr(application, name, forbidden_restore_call)

        path = profile / FILE_NAME
        body = json.loads(path.read_text(encoding="utf-8"))
        body["policy_digest"] = "9" * 64
        body["digest"] = _body_digest(body)
        path.write_text(_canonical(body) + "\n", encoding="utf-8")
        config_before = path.read_bytes()
        ledger_before = (profile / "paper.sqlite3").read_bytes()

        status = workbench.status()
        diagnostic = status["account_configuration"]
        assert diagnostic["status"] == "STALE_DIGEST_REQUIRES_RECONFIGURE"
        assert diagnostic["reason"] == "ACCOUNT_CONFIG_DIGEST_MISMATCH"
        assert diagnostic["body_digest"] == "VALID"
        assert diagnostic["account_identity"] == "VERIFIED"
        assert diagnostic["policy_binding"] == "UNREPRODUCED"
        assert diagnostic["calendar_binding"] == "MATCH"
        assert diagnostic["ledger_binding"] == "NOT_READ"
        assert diagnostic["model_grant"] == "NOT_QUERIED"
        assert diagnostic["credential_binding"] == "NOT_READ"
        assert diagnostic["source_qualification"] == "NOT_QUERIED"
        assert diagnostic["profile_mutation"] == "NONE"
        assert diagnostic["configuration"] is None
        assert status["account_assembly"]["status"] == "NEEDS_REASSEMBLY"
        assert path.read_bytes() == config_before
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before

        # Status must expose the existing opened host without enabling new
        # commitments or replacing its captured risk fence.
        risk_after = application.paper_application.status()["runtime"]["ledger"]
        assert risk_after["new_enabled"] is False
        assert risk_after == risk_before
    finally:
        application.close()
        lease.close()
