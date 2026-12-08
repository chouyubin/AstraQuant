"""Controlled persistence seam; synthetic identity, no model/provider calls."""
from datetime import datetime

import pytest

from aq_next.paper_scheduler import BoundedClock, PaperSchedulerError
from test_paper_application import _create, _recover


def prepare(app, clock, monkeypatch, *, failure=False, commit=True):
    # Direct synthetic profiles lack CONFIG6 assembly. Supply only the identity
    # seam explicitly; Scheduler/Ledger receipts and mutations remain original.
    monkeypatch.setattr(app, "_safe15_identity", lambda: {"profile_id": "controlled-profile"})
    app.control("operator-pause", "PAUSE")
    subject = app._scheduler.team_recovery_status()["subject"]["subject_id"]
    attempt = "a" * 32
    task = f"paper-recovery-{subject[:16]}-{attempt}"
    identity = {
        "schema": "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1",
        "run_id": "TEAMRUN2-controlled", "task_id": task,
        "team_binding_hash": "b" * 64, "account_id": app._spec.account_id,
        "profile_id": app._safe15_identity()["profile_id"],
        "role_record_ids": ["role-a", "role-b", "role-c", "role-d", "role-e"],
    }
    monkeypatch.setattr(app._runtime, "team_recovery_identity", lambda *a, **k: identity)
    point = datetime.fromisoformat(clock.value)
    with app._intervention_gate.team_recovery_run(
        subject_id=subject, attempt_id=attempt, task_id=task,
        ledger_version=app._runtime._ledger.snapshot()["version"],
    ):
        app._scheduler.begin_team_recovery_evaluation(
            app, subject_id=subject, attempt_id=attempt, task_id=task,
            clock=BoundedClock(point, point, origin="CONTROLLED", trusted=True),
        )
        app._scheduler.record_team_recovery_evaluation(
            app, subject_id=subject, attempt_id=attempt, task_id=task,
            result_id="c" * 64, team_run_id=identity["run_id"], decision="RESUME",
            reason="Controlled complete team recommendation", decided_at=clock.value,
        )
        key = "team-recovery-resume-" + attempt
        if commit:
            app._runtime.resume(key)
        if failure:
            app._scheduler.fail_team_recovery_evaluation(
                app, subject_id=subject, attempt_id=attempt, task_id=task,
                reason_code="CONTROLLED_ACTIVATION_INTERRUPTED", failed_at=clock.value,
            )
    return {"subject_id": subject, "attempt_id": attempt, "task_id": task}, key


@pytest.mark.parametrize("failure", [False, True])
def test_original_receipt_finishes_after_reopen_without_model_or_ledger_write(tmp_path, monkeypatch, failure):
    app, profile, lease, snapshots, client, clock = _create(tmp_path, "http://127.0.0.1:1/v1")
    try:
        identifiers, key = prepare(app, clock, monkeypatch, failure=failure)
        before = app._runtime._ledger.snapshot()
        app.close()
        app = _recover(profile, lease, snapshots, client, clock)
        monkeypatch.setattr(app, "_safe15_identity", lambda: {"profile_id": "controlled-profile"})
        monkeypatch.setattr(app, "_observe_worker_research_scope", lambda *_: pytest.fail("no source refresh"))
        monkeypatch.setattr(app, "_run_team_recovery_assessment", lambda *_a, **_k: pytest.fail("no new model assessment"))
        point = datetime.fromisoformat(clock.value)
        result = app.tick(BoundedClock(point, point, origin="CONTROLLED", trusted=True))
        assert result["status"] == "TEAM_RECOVERY_RESUMED"
        assert result["resumed_from_receipt"] is True
        assert app._runtime._ledger.snapshot() == before
        assert app._scheduler.control_receipt(key, "ACTIVATE")["plan_state"] == "ACTIVE"
        recovery = app._scheduler.team_recovery_status()
        assert recovery["status"] == "RESUMED"
        assert recovery["attempt"]["attempt_id"] == identifiers["attempt_id"]
        assert recovery["notification"]["decision"] == "RESUME"
        if failure:
            assert recovery["attempt"]["failed_at"] == clock.value
    finally:
        app.close()
        lease.close()


@pytest.mark.parametrize("change", ["at_commit", "emergency"])
def test_activation_commit_rechecks_and_never_clears_emergency(tmp_path, monkeypatch, change):
    app, _, lease, _, _, clock = _create(tmp_path, "http://127.0.0.1:1/v1")
    try:
        ids, key = prepare(app, clock, monkeypatch)
        if change == "emergency":
            app._scheduler.assert_emergency_stop("operator-emergency", "Controlled emergency")
            outcome = app._continue_committed_team_recovery()
            assert outcome is None
            assert app._scheduler.emergency_stop_status()["active"] is True
        else:
            original = app._scheduler.control
            def interrupted_control(command_key, action, **kwargs):
                app._runtime.pause("new-user-pause-before-scheduler-commit")
                return original(command_key, action, **kwargs)
            monkeypatch.setattr(app._scheduler, "control", interrupted_control)
            outcome = app._continue_committed_team_recovery()
            assert outcome["status"] == "TEAM_RECOVERY_RESUME_GATE_BLOCKED"
            assert outcome["reason_code"] == "TEAM_RECOVERY_RESUME_RECEIPT_STALE"
            assert app._runtime._ledger.snapshot()["new_enabled"] is False
        assert app._scheduler.control_receipt(key, "ACTIVATE") is None
        assert app._scheduler.status()["plan_state"] in {"PAUSED", "STOPPED"}
    finally:
        app.close()
        lease.close()


@pytest.mark.parametrize("intervention", ["ledger_pause", "new_subject", "ledger_version", "different_resume"])
def test_new_control_or_changed_ledger_never_replays_old_decision(tmp_path, monkeypatch, intervention):
    app, _, lease, _, _, clock = _create(tmp_path, "http://127.0.0.1:1/v1")
    try:
        ids, key = prepare(app, clock, monkeypatch, commit=intervention != "different_resume")
        if intervention == "ledger_pause":
            app._runtime.pause("new-operator-pause")  # Interrupted before Scheduler journal.
        elif intervention == "new_subject":
            app.control("new-operator-pause", "PAUSE")
        elif intervention == "ledger_version":
            ledger = app._runtime._ledger
            ledger.control("new-tail-revocation", ledger.snapshot()["version"], "revoke_tail")
        else:
            app._runtime.resume("other-operator-resume")
        before = app._runtime._ledger.snapshot()
        with app._intervention_gate.team_recovery_run(**ids, ledger_version=before["version"]):
            with pytest.raises(PaperSchedulerError, match="TEAM_RECOVERY_(ATTEMPT_SUPERSEDED|RESUME_RECEIPT_STALE)"):
                app._scheduler.assert_committed_team_recovery_resume(app, **ids)
        outcome = app._continue_committed_team_recovery()
        assert outcome is None or outcome["status"] == "TEAM_RECOVERY_RESUME_GATE_BLOCKED"
        assert app._scheduler.control_receipt(key, "ACTIVATE") is None
        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()

