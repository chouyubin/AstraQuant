from __future__ import annotations

from dataclasses import replace
from datetime import datetime
import json
from pathlib import Path

import pytest

from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_restore_stage import (
    ProfileRestoreStageError,
    complete_profile_restore_adoption,
    resume_interrupted_profile_restore_completion,
    restore_pending_blocks_execution,
    restore_profile_backup_to_stage,
    verify_profile_restore_completion,
    verify_restore_pending_marker,
)


class _ControlledC70Clock:
    def __init__(self, value: str) -> None:
        self.value = value

    def __call__(self):
        from aq_next.persistence.ledger import ClockReading

        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "CONTROLLED_C70")


def _ledger_snapshot(profile: Path, lease: ProfileLease) -> tuple[dict, object]:
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={},
        calendars={},
        profile_lease=lease,
    )
    return ledger.snapshot(), ledger.event_facts()


def _prepare_controlled_restore(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from aq_next import runtime_paths
    from aq_next.persistence.profile_backup import capture_profile_backup_v8
    from aq_next.persistence.ledger import OrderTerms
    from aq_next.providers.budgeted import BudgetStore
    from test_transaction_ledger import SyntheticFixedFee, evidence

    run = tmp_path / "restore-completion-flow"
    run.mkdir()
    user_data = run / "user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)

    authority = ProfileCutAuthority.open(run / "authority")
    authority.initialize()
    source = run / "source-profile"
    source.mkdir()
    bundles = run / "bundles"
    bundles.mkdir()
    target = run / "profiles" / "restored-profile"
    target.parent.mkdir()

    with ProfileLease.acquire(source) as source_lease:
        application = create_bootstrap_application(source, source_lease)
        try:
            workbench = bootstrap_workbench_for(application)
            initialized = workbench.execute(
                "initialize_account",
                {"command_key": "d5-completion-init", "initial_cash": "100000.00"},
            )
            assert initialized["status"] == "INITIALIZED"
            account_id = initialized["account_id"]
            derived = workbench.execute(
                "derive_account_configuration",
                {"minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-no-inference",
                    "model_provider_id": "openai-compatible",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                }},
            )
            assert derived["status"] == "DERIVED"
            configured = workbench.execute(
                "configure_account",
                {"command_key": "d5-completion-config",
                 "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = workbench.execute(
                "assemble_account", {"command_key": "d5-completion-assemble"}
            )
            assert assembled["status"] == "ASSEMBLED"

            # Seed the disposable source with one controlled, fee-bearing buy.
            # This gives the cold restore a nonzero position and immutable
            # execution history to compare without using a live provider.
            policy = SyntheticFixedFee()
            policy.policy_id = policy.manifest()["id"]
            calendar_days = ("2026-09-28", "2026-09-29")
            calendar_id = "d5-controlled-calendar@1"
            clock = _ControlledC70Clock("2026-09-28T09:00:00+08:00")
            ledger = PaperLedgerStore(
                source / "paper.sqlite3",
                policies={policy.policy_id: policy},
                calendars={calendar_id: calendar_days},
                profile_lease=source_lease,
                clock=clock,
            )
            bound = ledger.bind_execution_policy(
                "d5-completion-policy-bind",
                ledger.snapshot()["version"],
                policy=policy,
                calendar_id=calendar_id,
                calendar_days=calendar_days,
            )
            resumed = ledger.control(
                "d5-completion-resume", bound["version"], "resume",
            )
            order_terms = OrderTerms(
                instrument_id="600519.SH",
                side="BUY",
                quantity=100,
                target_date="2026-09-28",
                decision_at="2026-09-28T08:59:00+08:00",
                knowledge_cutoff="2026-09-28T08:58:00+08:00",
                policy_id=policy.policy_id,
                calendar_id=calendar_id,
                strategy_id="paper-default@1",
                limit_price="10.20",
            )
            accepted = ledger.accept(
                "d5-completion-buy",
                resumed["version"],
                order_terms,
            )
            clock.value = "2026-09-28T16:01:00+08:00"
            ledger.confirm(
                "d5-completion-buy-fill",
                ledger.snapshot()["version"],
                accepted["order_id"],
                evidence(order_terms),
            )
            ledger.control(
                "d5-completion-stop",
                ledger.snapshot()["version"],
                "stop",
            )

            budget = BudgetStore(
                source / "model-budget.sqlite3",
                profile_lease=source_lease,
            )
            budget.ensure_data_usage_grant(
                "d5-completion-data@1",
                1,
                account_id,
                source_config={"source": "controlled-d5-restore-completion"},
            )
            source_state, source_history = _ledger_snapshot(source, source_lease)
            assert source_state["account_id"] == account_id
            assert source_state["cash"] == "98995.00"
            assert sum(lot["quantity"] for lot in source_state["lots"]) == 100
            assert source_state["lots"][0]["cost"] == "1005.00"
            assert source_history

            backup = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=20,
            )
            assert backup.cut_receipt is not None, backup.issues
        finally:
            application.close()

    bundle = Path(backup.bundle_path)
    restore_profile_backup_to_stage(
        target_profile_id=backup.cut_receipt.profile_id,
        bundle_dir=bundle,
        destination_profile_root=target,
        profile_cut_authority=authority,
        cut_receipt=backup.cut_receipt,
    )
    target_lease = ProfileLease.acquire(target)
    marker = json.loads((target / "restore_pending.json").read_bytes())
    grant = authority.load_restore_target_grant(
        marker["restore_grant_id"],
        bundle_dir=bundle,
        target_profile_lease=target_lease,
    )
    migration = authority.record_restore_adoption(
        grant,
        backup.cut_receipt,
        bundle_dir=bundle,
        target_profile_lease=target_lease,
    )
    return {
        "authority": authority,
        "authority_root": run / "authority",
        "bundle": bundle,
        "cut_receipt": backup.cut_receipt,
        "grant": grant,
        "migration": migration,
        "source": source,
        "source_state": source_state,
        "source_history": source_history,
        "target": target,
        "target_lease": target_lease,
        "account_id": account_id,
    }


@pytest.mark.skipif(__import__("os").name != "nt", reason="production cut authority uses Windows DPAPI")
def test_restore_completion_is_durable_idempotent_and_cold_readable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _prepare_controlled_restore(tmp_path, monkeypatch)
    import aq_next.persistence.profile_restore_stage as restore_stage

    authority = case["authority"]
    target_lease = case["target_lease"]
    target = case["target"]
    migration = case["migration"]
    try:
        replayed_migration = authority.record_restore_adoption(
            case["grant"],
            case["cut_receipt"],
            bundle_dir=case["bundle"],
            target_profile_lease=target_lease,
        )
        assert replayed_migration == migration

        wrong_identity = replace(migration, account_id="different-account")
        with pytest.raises(ProfileRestoreStageError):
            complete_profile_restore_adoption(
                profile_cut_authority=authority,
                target_profile_lease=target_lease,
                bundle_dir=case["bundle"],
                migration_record=wrong_identity,
            )
        assert verify_restore_pending_marker(target) == "PENDING"
        assert restore_pending_blocks_execution(target) is True
        assert resume_interrupted_profile_restore_completion(
            profile_cut_authority=authority,
            target_profile_lease=target_lease,
            bundle_dir=case["bundle"],
        ) is None

        original_replace = restore_stage._write_stage_replacement

        def interrupt_after_authority_event(path, raw, *, expected_sha256=None):
            if path.name == "restore_pending.json":
                marker_body = json.loads(raw)
                if marker_body.get("state") == "RESTORE_COMPLETED":
                    raise OSError("controlled interruption after durable authority event")
            return original_replace(path, raw, expected_sha256=expected_sha256)

        monkeypatch.setattr(
            restore_stage, "_write_stage_replacement", interrupt_after_authority_event,
        )
        with pytest.raises(ProfileRestoreStageError):
            complete_profile_restore_adoption(
                profile_cut_authority=authority,
                target_profile_lease=target_lease,
                bundle_dir=case["bundle"],
                migration_record=migration,
            )
        assert verify_restore_pending_marker(target) == "PENDING"
        assert restore_pending_blocks_execution(target) is True
        authority.revoke_profile_cut(
            case["cut_receipt"],
            reason_code="C70_POST_COMPLETION_EVENT_TEST",
        )
        monkeypatch.setattr(
            restore_stage, "_write_stage_replacement", original_replace,
        )
        completed = resume_interrupted_profile_restore_completion(
            profile_cut_authority=authority,
            target_profile_lease=target_lease,
            bundle_dir=case["bundle"],
        )
        assert completed is not None
        assert completed.status == "COMPLETED_STOPPED"
        assert completed.marker_status == "COMPLETED"
        assert completed.profile_id == migration.profile_id
        assert completed.account_id == case["account_id"]
        assert completed.runtime_state == "STOPPED"
        assert completed.activation_authorized is False
        assert verify_restore_pending_marker(target) == "COMPLETED"
        assert restore_pending_blocks_execution(target) is True

        terminal_bytes = (target / "restore_pending.json").read_bytes()
        terminal = json.loads(terminal_bytes)
        terminal["completion_sha256"] = "0" * 64
        (target / "restore_pending.json").write_text(
            json.dumps(terminal, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        assert verify_restore_pending_marker(target) == "INVALID"
        with pytest.raises(ProfileRestoreStageError):
            verify_profile_restore_completion(
                profile_cut_authority=authority,
                target_profile_lease=target_lease,
            )
        (target / "restore_pending.json").write_bytes(terminal_bytes)

        replay = complete_profile_restore_adoption(
            profile_cut_authority=authority,
            target_profile_lease=target_lease,
            bundle_dir=case["bundle"],
            migration_record=migration,
        )
        assert replay == completed
        target_state, target_history = _ledger_snapshot(target, target_lease)
        assert target_state == case["source_state"]
        assert target_history == case["source_history"]
    finally:
        target_lease.close()

    # A new Lease and Authority instance prove cold, same-account read admission.
    cold_authority = ProfileCutAuthority.open(case["authority_root"])
    with ProfileLease.acquire(target) as cold_lease:
        reopened = verify_profile_restore_completion(
            profile_cut_authority=cold_authority,
            target_profile_lease=cold_lease,
        )
        assert reopened == completed
        cold_state, cold_history = _ledger_snapshot(target, cold_lease)
        assert cold_state == case["source_state"]
        assert cold_history == case["source_history"]
        assert cold_state["account_id"] == case["account_id"]
        assert cold_state["cash"] == "98995.00"
        assert verify_restore_pending_marker(target) == "COMPLETED"
        assert restore_pending_blocks_execution(target) is True

    with ProfileLease.acquire(case["source"]) as original_lease:
        original_state, original_history = _ledger_snapshot(
            case["source"], original_lease,
        )
        assert original_state == case["source_state"]
        assert original_history == case["source_history"]


@pytest.mark.skipif(__import__("os").name != "nt", reason="production cut authority uses Windows DPAPI")
def test_restore_completion_rejects_tampered_pending_marker(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _prepare_controlled_restore(tmp_path, monkeypatch)
    target = case["target"]
    lease = case["target_lease"]
    try:
        marker_path = target / "restore_pending.json"
        marker = json.loads(marker_path.read_bytes())
        marker["account_id"] = "different-account"
        marker_path.write_text(
            json.dumps(marker, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )
        assert verify_restore_pending_marker(target) == "INVALID"
        with pytest.raises(ProfileRestoreStageError):
            complete_profile_restore_adoption(
                profile_cut_authority=case["authority"],
                target_profile_lease=lease,
                bundle_dir=case["bundle"],
                migration_record=case["migration"],
            )
        assert restore_pending_blocks_execution(target) is True
    finally:
        lease.close()
