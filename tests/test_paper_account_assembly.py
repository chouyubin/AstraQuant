from __future__ import annotations

from pathlib import Path

import pytest

from aq_next.paper_account_assembly import (
    PaperAccountAssemblyError,
    assemble_account_siblings,
    inspect_account_assembly,
)
from aq_next.paper_account_config import expected_binding_digests
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import ProfileLease


def _config_payload():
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
        "symbols": ["600000.SH"],
        "model_grant_id": "local-qwen3-4b",
        "model_grant_version": 1,
        "model_account_id": "local-model",
        "model_name": "qwen3-4b",
        "model_provider_id": "llama-cpp",
        "data_binding_id": "hithink-contract",
        "clock_binding_id": "system-clock",
    }
    # The write path proves the digests describe the policy and calendar the
    # body actually names, so a hardcoded placeholder can no longer be saved.
    body["policy_digest"], body["calendar_digest"] = expected_binding_digests(
        policy_id=body["policy_id"],
        symbols=body["symbols"],
        calendar_id=body["calendar_id"],
        trading_days=body["schedule"]["trading_days"],
    )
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


def _bootstrap_ready(workbench, cash="88000.00"):
    workbench.execute(
        "initialize_account", {"command_key": "init-asm", "initial_cash": cash}
    )
    workbench.execute(
        "configure_account",
        {"command_key": "cfg-asm", "configuration": _config_payload()},
    )


def test_assemble_requires_configured_account(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as missing:
            workbench.execute("assemble_account", {"command_key": "asm-1"})
        assert missing.value.code == "ACCOUNT_NOT_INITIALIZED"
        workbench.execute(
            "initialize_account", {"command_key": "init-x", "initial_cash": "10.00"}
        )
        with pytest.raises(BootstrapApplicationError) as unconfigured:
            workbench.execute("assemble_account", {"command_key": "asm-1"})
        assert unconfigured.value.code == "ACCOUNT_NOT_CONFIGURED"
        assert not (profile / "jobs.sqlite3").exists()
        assert not (profile / "paper-session.sqlite3").exists()
        assert not (profile / "paper-scheduler.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_assemble_creates_siblings_without_touching_ledger(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        ledger_before = (profile / "paper.sqlite3").read_bytes()
        receipt = workbench.execute("assemble_account", {"command_key": "asm-bind"})
        assert receipt["status"] == "ASSEMBLED"
        assert receipt["account_id"].startswith("paper-account-")
        assert receipt["initial_cash"] == "88000.00"
        assert receipt["jobs_created"] is True
        assert receipt["session_created"] is True
        assert receipt["scheduler_created"] is True
        assert receipt["schedule_id"] == "intraday-open"
        assert (profile / "jobs.sqlite3").exists()
        assert (profile / "paper-session.sqlite3").exists()
        assert (profile / "paper-scheduler.sqlite3").exists()
        assert (profile / "paper-scheduler.anchor").exists()
        assert (profile / "paper-account-assembly.json").exists()
        assert (profile / "paper.sqlite3").read_bytes() == ledger_before
        status = workbench.status()
        assert status["account_assembly"]["status"] == "ASSEMBLED"
        assert status["readiness"]["policy"] is False
        assert status["broker_enabled"] is False
        assembled = status["assembled_runtime"]
        assert assembled["assembled"] is True
        assert assembled["broker_enabled"] is False
        assert assembled["live_enabled"] is False
        assert "PAPER_APPLICATION_RUNTIME_NOT_ASSEMBLED" in assembled["gaps"]
        assert "PAPER_DEFAULT_POLICY_NOT_BOUND" in assembled["gaps"]
        assert "MODEL_CAPABILITY_NOT_READY" in assembled["gaps"]
        assert "PAPER_DEFAULT_POLICY_NOT_BOUND" in status["resource_gaps"]
        again = workbench.execute("assemble_account", {"command_key": "asm-bind"})
        assert again == receipt
        with pytest.raises(BootstrapApplicationError) as other:
            workbench.execute("assemble_account", {"command_key": "asm-other"})
        assert other.value.code == "ACCOUNT_ALREADY_ASSEMBLED"
    finally:
        application.close()
        lease.close()


def test_partial_sibling_without_receipt_is_fail_closed(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        (profile / "jobs.sqlite3").write_bytes(b"partial")
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("assemble_account", {"command_key": "asm-partial"})
        assert failure.value.code == "ACCOUNT_ASSEMBLY_PARTIAL_STATE"
        assert (profile / "paper.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_assembly_survives_restart(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        workbench.execute("assemble_account", {"command_key": "asm-restart"})
    finally:
        application.close()
        lease.close()

    application, lease, workbench = _application(profile)
    try:
        status = workbench.status()
        assert status["account_setup"]["status"] == "INITIALIZED"
        assert status["account_configuration"]["status"] == "CONFIGURED"
        assert status["account_assembly"]["status"] == "ASSEMBLED"
        assert status["account_assembly"]["assembly"]["command_key"] == "asm-restart"
    finally:
        application.close()
        lease.close()


def test_invalid_command_key_is_assembly_error(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("assemble_account", {"command_key": ""})
        assert failure.value.code == "ACCOUNT_ASSEMBLY_FIELD_INVALID"
    finally:
        application.close()
        lease.close()


def test_same_key_replay_requires_siblings_to_still_exist(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        workbench.execute("assemble_account", {"command_key": "asm-lose"})
        (profile / "jobs.sqlite3").unlink()
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("assemble_account", {"command_key": "asm-lose"})
        assert failure.value.code == "ACCOUNT_ASSEMBLY_SIBLING_MISSING"
    finally:
        application.close()
        lease.close()


def test_runtime_gaps_report_policy_not_bound_and_no_readiness(tmp_path):
    from aq_next.paper_account_assembly import inspect_assembled_runtime_gaps

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        workbench.execute("assemble_account", {"command_key": "asm-gaps"})
        gaps = inspect_assembled_runtime_gaps(profile)
        assert gaps["assembled"] is True
        assert gaps["user_paper_uat"] == "NOT_READY"
        assert gaps["broker_enabled"] is False
        assert "PAPER_DEFAULT_POLICY_NOT_BOUND" in gaps["gaps"]
        assert "REAL_DATA_NOT_READY" in gaps["gaps"]
        assert "PAPER_APPLICATION_RUNTIME_NOT_ASSEMBLED" in gaps["gaps"]
    finally:
        application.close()
        lease.close()


def test_max_length_command_key_assembles_without_partial_state(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        key = "K" * 256
        receipt = workbench.execute("assemble_account", {"command_key": key})
        assert receipt["status"] == "ASSEMBLED"
        assert receipt["command_key"] == key
        assert receipt["scheduler_created"] is True
        assert (profile / "paper-scheduler.sqlite3").exists()
        assert (profile / "paper-scheduler.anchor").exists()
        assert (profile / "paper-account-assembly.json").exists()
    finally:
        application.close()
        lease.close()


def test_orphan_jobs_sidecar_blocks_assembly(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        (profile / "jobs.sqlite3-wal").write_bytes(b"orphan")
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute("assemble_account", {"command_key": "asm-orphan"})
        assert failure.value.code == "ACCOUNT_ASSEMBLY_PARTIAL_STATE"
        assert not (profile / "paper-account-assembly.json").exists()
        assert not (profile / "jobs.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_inspect_reports_partial_when_siblings_exist_without_receipt(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        (profile / "paper-session.sqlite3").write_bytes(b"leftover")
        with pytest.raises(PaperAccountAssemblyError) as failure:
            inspect_account_assembly(profile)
        assert failure.value.code == "ACCOUNT_ASSEMBLY_PARTIAL_STATE"
    finally:
        application.close()
        lease.close()


def test_receipt_schema_is_v2(tmp_path):
    import json

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        _bootstrap_ready(workbench)
        workbench.execute("assemble_account", {"command_key": "asm-v2"})
        body = json.loads((profile / "paper-account-assembly.json").read_text(encoding="utf-8"))
        assert body["schema"] == "AQN-PAPER-ACCOUNT-ASSEMBLY/2"
    finally:
        application.close()
        lease.close()
