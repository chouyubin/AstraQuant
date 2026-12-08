from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
import json
import shutil
import sqlite3
from threading import Event, Thread
from types import SimpleNamespace

import pytest

import aq_next.paper_scheduler as paper_scheduler_module
from aq_next.paper_profile import profile_binding as paper_profile_binding
from aq_next.paper_scheduler import (
    BoundedClock,
    PaperScheduler,
    PaperSchedulerError,
    ScheduleManifest,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence.profile_backup import (
    ProfileBackupError,
    _v8_source_root_identity,
)


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")


def _manifest(version=1):
    return ScheduleManifest(
        schedule_id="paper-daily",
        version=version,
        calendar_id="SSE-fixture-v1",
        trading_days=("2026-09-15", "2026-09-16"),
        run_times=("09:00:00", "09:10:00"),
        window_start="08:55:00",
        window_end="09:14:00",
        freeze_time="09:15:00",
        max_lateness_seconds=30,
        max_clock_uncertainty_seconds=2,
    )


def _clock(text, *, width=1, trusted=True):
    lower = datetime.fromisoformat(text).replace(tzinfo=SHANGHAI)
    return BoundedClock(
        lower=lower,
        upper=lower.replace(microsecond=width * 1000),
        origin="trusted-test-clock",
        trusted=trusted,
    )


def _new(tmp_path, runner=None):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = ProfileLease.acquire(profile)
    calls = []
    if runner is None:
        def runner(task):
            calls.append(task)
            return {"research": "HOLD", "task_key": task.task_key}
    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=_manifest(),
        command_key="create-1",
        runner=runner,
    )
    return profile, lease, scheduler, calls


def test_observation_segment_summarizes_verified_scheduler_interval(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        baseline = scheduler.observation_facts(cursor=None)
        cursor_start = baseline["cursor_after"]
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert len(calls) == 1
        scheduler.tick(_clock("2026-09-15T09:00:02"))

        segment = scheduler.observation_segment(cursor_start=cursor_start)
        assert segment["schema"] == "AQN-PAPER-SCHEDULER-OBSERVATION-SEGMENT/1"
        assert segment["cursor_start"] == cursor_start
        assert segment["cursor_end"]["seq"] > cursor_start["seq"]
        assert segment["event_count"] == segment["cursor_end"]["seq"] - cursor_start["seq"]
        assert segment["range_digest"]
        assert segment["clock_event_count"] >= 1
        assert segment["schedule_versions"] == [
            {"schedule_id": "paper-daily", "manifest_version": 1},
        ]
        assert segment["task_events"][-1]["status"] == "SUCCEEDED"

        with pytest.raises(PaperSchedulerError, match="SCHEDULER_OBSERVATION_CURSOR_INVALID"):
            scheduler.observation_segment(cursor_start={
                "seq": cursor_start["seq"], "digest": "f" * 64,
            })
    finally:
        scheduler.close()
        lease.close()


def _team_reference_history(tmp_path):
    profile = tmp_path / "team-reference-profile"
    profile.mkdir(parents=True)
    lease = ProfileLease.acquire(profile)
    expected = ("TEAMRUN2-" + "a" * 24, "b" * 64)
    result_id = "c" * 64

    def resolver(value):
        return expected if value == result_id else None

    runner = lambda _task: {"result_id": result_id, "status": "SUCCEEDED"}
    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, manifest=_manifest(),
        command_key="create-team-reference-test", runner=runner,
        team_reference_resolver=resolver,
    )
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert (result["outcome"]["team_run_id"], result["outcome"]["team_binding_hash"]) == expected
    finally:
        scheduler.close()
    return profile, lease, runner, resolver


def test_due_task_is_persisted_and_same_task_never_reruns(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert len(calls) == 1
        assert calls[0].mode == "PAPER_RESEARCH"
        status = scheduler.status()
        assert status["plan_state"] == "ACTIVE"
        assert status["process_state"] == "RUNNING"
        assert status["last_task_key"] == result["task_key"]
        assert status["last_outcome"]["status"] == "SUCCEEDED"
        assert status["next_run_at"].endswith("09:10:00+08:00")

        assert scheduler.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        scheduler.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: calls.append(task) or {})
        assert reopened.tick(_clock("2026-09-15T09:00:03"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        lease.close()


def test_team_recovery_subject_replays_after_reopen_and_emergency_clears_it(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    reopened = None
    try:
        scheduler.control("recovery-pause", "PAUSE")
        pending = scheduler.team_recovery_status()
        assert pending["status"] == "PENDING"
        assert pending["subject"]["requested_action"] == "PAUSE"
        assert pending["subject"]["subject_id"]
        assert pending["notification"]["status"] == "PENDING"
        scheduler.close()

        reopened = PaperScheduler.open(
            profile, profile_lease=lease, runner=lambda _task: {},
        )
        assert reopened.team_recovery_status() == pending
        reopened.control("recovery-activate", "ACTIVATE")
        cleared = reopened.team_recovery_status()
        assert cleared["status"] == "CLEARED_BY_OPERATOR"
        assert cleared["subject"] is None
        assert cleared["next_attempt_at"] is None

        reopened.control("recovery-stop", "STOP")
        assert reopened.team_recovery_status()["subject"]["requested_action"] == "STOP"
        reopened.assert_emergency_stop("recovery-emergency", "operator emergency")
        emergency = reopened.team_recovery_status()
        assert emergency["status"] == "EMERGENCY_STOP_BLOCKED"
        assert emergency["subject"] is None
        assert emergency["attempt"] is None
    finally:
        if reopened is not None:
            reopened.close()
        else:
            scheduler.close()
        lease.close()


def test_team_recovery_backoff_is_durable_and_grows_after_failure():
    projection = paper_scheduler_module._team_recovery_projection()
    pause = {"key": "pause", "request": {"action": "PAUSE"}, "result": {}}
    paper_scheduler_module.PaperScheduler._fold_team_recovery_event(
        projection, seq=1, kind="CONTROLLED", command=pause,
        state={"plan_state": "PAUSED"},
    )
    subject_id = projection["subject"]["subject_id"]
    first_attempt = "a" * 32
    first_task = f"paper-recovery-{subject_id[:16]}-{first_attempt}"
    first_start = "2026-09-15T09:00:00+08:00"
    first_request = {
        "action": "TEAM_RECOVERY_EVALUATION_START",
        "subject_id": subject_id, "attempt_id": first_attempt,
        "task_id": first_task, "attempt_number": 1,
        "started_at": first_start, "schedule_id": "paper-daily",
        "manifest_version": 1, "manifest_digest": "b" * 64,
        "calendar_id": "SSE-fixture-v1", "clock_lower": first_start,
        "clock_upper": first_start, "clock_origin": "trusted-test-clock",
    }
    first_result = {
        "status": "STARTED", "subject_id": subject_id,
        "attempt_id": first_attempt, "task_id": first_task,
        "attempt_number": 1, "next_attempt_at": "2026-09-15T09:01:00+08:00",
    }
    paper_scheduler_module.PaperScheduler._fold_team_recovery_event(
        projection, seq=2, kind="TEAM_RECOVERY_EVALUATION_STARTED",
        command={
            "key": "team-recovery-start-" + first_attempt,
            "request": first_request, "result": first_result,
        },
        state={"plan_state": "PAUSED"},
    )
    assert projection["next_attempt_at"] == first_result["next_attempt_at"]

    failed_at = "2026-09-15T09:00:10+08:00"
    failed_next = "2026-09-15T09:01:10+08:00"
    failure_request = {
        "action": "TEAM_RECOVERY_EVALUATION_FAILURE",
        "subject_id": subject_id, "attempt_id": first_attempt,
        "task_id": first_task, "reason_code": "TEAM_ROLE_TIMEOUT",
        "failed_at": failed_at,
    }
    failure_result = {
        "status": "FAILED", "subject_id": subject_id,
        "attempt_id": first_attempt, "task_id": first_task,
        "reason_code": "TEAM_ROLE_TIMEOUT", "next_attempt_at": failed_next,
    }
    paper_scheduler_module.PaperScheduler._fold_team_recovery_event(
        projection, seq=3, kind="TEAM_RECOVERY_EVALUATION_FAILED",
        command={
            "key": "team-recovery-failure-" + first_attempt,
            "request": failure_request, "result": failure_result,
        },
        state={"plan_state": "PAUSED"},
    )
    assert projection["status"] == "WAITING"
    assert projection["next_attempt_at"] == failed_next

    second_attempt = "c" * 32
    second_task = f"paper-recovery-{subject_id[:16]}-{second_attempt}"
    second_start = failed_next
    second_request = {
        **first_request,
        "attempt_id": second_attempt, "task_id": second_task,
        "attempt_number": 2, "started_at": second_start,
        "clock_lower": second_start, "clock_upper": second_start,
    }
    second_result = {
        "status": "STARTED", "subject_id": subject_id,
        "attempt_id": second_attempt, "task_id": second_task,
        "attempt_number": 2, "next_attempt_at": "2026-09-15T09:03:10+08:00",
    }
    paper_scheduler_module.PaperScheduler._fold_team_recovery_event(
        projection, seq=4, kind="TEAM_RECOVERY_EVALUATION_STARTED",
        command={
            "key": "team-recovery-start-" + second_attempt,
            "request": second_request, "result": second_result,
        },
        state={"plan_state": "PAUSED"},
    )
    assert projection["attempt"]["attempt_number"] == 2
    assert projection["next_attempt_at"] == second_result["next_attempt_at"]


def test_activation_not_before_skips_slots_before_the_armed_upper_bound(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        floor = datetime(2026, 9, 15, 9, 5, tzinfo=SHANGHAI)
        activated = scheduler.control("activate-after-start", "ACTIVATE", not_before=floor)
        assert activated["plan_state"] == "ACTIVE"
        assert scheduler.status()["next_run_at"].endswith("09:10:00+08:00")
        result = scheduler.tick(_clock("2026-09-15T09:10:01"))
        assert result["status"] == "SUCCEEDED"
        assert calls[0].scheduled_for == "2026-09-15T09:10:00+08:00"
        assert scheduler.tick(_clock("2026-09-15T09:10:02"))["status"] == "NO_DUE_TASK"
    finally:
        scheduler.close()
        lease.close()

@pytest.mark.parametrize(
    ("instant", "expected"),
    [
        ("2026-09-14T09:00:01", "SKIPPED_NON_TRADING_DAY"),
        ("2026-09-15T08:54:59", "SKIPPED_OUTSIDE_WINDOW"),
        ("2026-09-15T09:14:00", "SKIPPED_OUTSIDE_WINDOW"),
        ("2026-09-15T09:15:00", "SKIPPED_FREEZE_REACHED"),
    ],
)
def test_calendar_window_and_freeze_guards_never_call_runner(tmp_path, instant, expected):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        assert scheduler.tick(_clock(instant))["status"] == expected
        assert calls == []
    finally:
        lease.close()


def test_late_or_ambiguous_clock_does_not_catch_up(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        crossing = BoundedClock(
            datetime(2026, 9, 15, 8, 59, 59, tzinfo=SHANGHAI),
            datetime(2026, 9, 15, 9, 0, 1, tzinfo=SHANGHAI),
            "trusted-test-clock",
        )
        assert scheduler.tick(crossing)["status"] == "NO_DUE_TASK"
        assert scheduler.tick(_clock("2026-09-15T09:00:31"))["status"] == "NO_DUE_TASK"
        assert calls == []
        with pytest.raises(PaperSchedulerError, match="CLOCK_REGRESSION"):
            scheduler.tick(_clock("2026-09-15T09:00:01"))
    finally:
        lease.close()


def test_untrusted_or_too_wide_clock_fails_closed(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        with pytest.raises(PaperSchedulerError, match="CLOCK_NOT_TRUSTED"):
            scheduler.tick(_clock("2026-09-15T09:00:01", trusted=False))
        with pytest.raises(PaperSchedulerError, match="CLOCK_UNCERTAINTY_EXCEEDED"):
            scheduler.tick(BoundedClock(
                datetime(2026, 9, 15, 9, 0, 1, tzinfo=SHANGHAI),
                datetime(2026, 9, 15, 9, 0, 4, tzinfo=SHANGHAI),
                "trusted-test-clock",
            ))
        assert calls == []
    finally:
        lease.close()


def test_pause_and_stop_persist_without_automatic_resume(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    try:
        assert scheduler.control("pause-1", "PAUSE") == {
            "plan_state": "PAUSED", "manifest_version": 1,
        }
        scheduler.close()
        paused = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: calls.append(task) or {})
        assert paused.status()["plan_state"] == "PAUSED"
        assert paused.tick(_clock("2026-09-15T09:00:01"))["status"] == "SKIPPED_PLAN_PAUSED"
        assert paused.control("resume-1", "ACTIVATE")["plan_state"] == "ACTIVE"
        assert paused.control("stop-1", "STOP")["plan_state"] == "STOPPED"
        paused.close()
        stopped = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: calls.append(task) or {})
        assert stopped.status()["plan_state"] == "STOPPED"
        assert stopped.tick(_clock("2026-09-15T09:00:01"))["status"] == "SKIPPED_PLAN_STOPPED"
        with pytest.raises(PaperSchedulerError, match="SCHEDULE_STOPPED_TERMINAL"):
            stopped.install_manifest("install-after-stop", _manifest(2))
        assert stopped.control("resume-after-stop", "ACTIVATE")["plan_state"] == "ACTIVE"
        assert calls == []
    finally:
        lease.close()


def test_emergency_stop_persists_across_restart_and_is_profile_scoped(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path / "primary")
    other_profile, other_lease, other, _other_calls = _new(tmp_path / "other")
    try:
        assert scheduler.assert_emergency_stop(
            "emergency-one", "operator requested stop",
        ) == {
            "active": True,
            "plan_state": "STOPPED",
            "command_key": "emergency-one",
        }
        assert scheduler.emergency_stop_status()["active"] is True
        assert scheduler.status()["plan_state"] == "STOPPED"
        assert scheduler.tick(_clock("2026-09-15T09:00:01"))["status"] == "SKIPPED_EMERGENCY_STOP"
        with pytest.raises(PaperSchedulerError, match="PAPER_EMERGENCY_STOP_ACTIVE"):
            scheduler.control("emergency-resume", "ACTIVATE")
        assert other.emergency_stop_status()["active"] is False
        assert other.status()["plan_state"] == "ACTIVE"

        scheduler.close()
        reopened = PaperScheduler.open(
            profile, profile_lease=lease, runner=lambda task: calls.append(task) or {},
        )
        try:
            assert reopened.emergency_stop_status()["active"] is True
            assert reopened.tick(_clock("2026-09-15T09:00:02"))["status"] == "SKIPPED_EMERGENCY_STOP"
            with pytest.raises(PaperSchedulerError, match="PAPER_EMERGENCY_STOP_ACTIVE"):
                reopened.control("emergency-resume-after-open", "ACTIVATE")
            assert calls == []
        finally:
            reopened.close()
    finally:
        other.close()
        other_lease.close()
        lease.close()


def test_latch_read_inside_a_lease_scope_does_not_invert_the_lock_order(tmp_path):
    """A latch read nested in a Ledger commit must not queue behind this store.

    The paper round trip froze with the committing thread holding the SQLite
    scope while it waited for ``self._lock``, held by a reader that was itself
    waiting for that same scope.  The latch is only ever read, and the Lease
    scope already excludes every other writer, so the nested read must keep
    the re-entrant Lease scopes alone and finish while the scope is held.
    """
    profile, lease, scheduler, _calls = _new(tmp_path)
    in_scope = Event()
    release = Event()
    scoped: dict[str, object] = {}
    observed: dict[str, object] = {}

    def committing_thread() -> None:
        with lease.operation(), lease.sqlite_connection_scope():
            scoped["holds_scope"] = lease.holds_scope()
            in_scope.set()
            release.wait(20.0)
            scoped["status"] = scheduler.emergency_stop_status()
        scoped["returned"] = True

    def concurrent_reader() -> None:
        assert in_scope.wait(20.0)
        observed["status"] = scheduler.status()
        observed["returned"] = True

    committer = Thread(target=committing_thread, name="lease-scope-holder")
    reader = Thread(target=concurrent_reader, name="scheduler-reader")
    try:
        assert lease.holds_scope() is False
        committer.start()
        reader.start()
        assert in_scope.wait(20.0)
        release.set()
        committer.join(30.0)
        reader.join(30.0)
        assert committer.is_alive() is False
        assert reader.is_alive() is False
        assert scoped["holds_scope"] is True
        assert scoped["returned"] is True
        assert scoped["status"] == {"active": False, "record": None, "plan_state": "ACTIVE"}
        assert observed["status"]["plan_state"] == "ACTIVE"
        assert lease.holds_scope() is False
    finally:
        release.set()
        scheduler.close()
        lease.close()


def test_team_recovery_identity_is_closed_set_and_unissued_calls_fail_closed(tmp_path):
    _profile, lease, scheduler, _calls = _new(tmp_path)
    try:
        scheduler.control("team-recovery-pause", "PAUSE")
        identity = {
            "schema": "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1",
            "run_id": "TEAMRUN2-fixture",
            "task_id": "task-fixture",
            "team_binding_hash": "a" * 64,
            "account_id": "account-fixture",
            "profile_id": "profile-fixture",
            "role_record_ids": ["role-a", "role-b", "role-c", "role-d", "role-e"],
        }
        assert scheduler._validated_team_recovery_identity(identity) == identity
        with pytest.raises(PaperSchedulerError, match="TEAM_RECOVERY_SOURCE_INVALID"):
            scheduler.record_team_recovery_decision(
                object(), "team-recovery-decision", team_run_id="TEAMRUN2-fixture",
                reason="reviewed completed role outputs",
            )
        assert scheduler.status()["plan_state"] == "PAUSED"
        with pytest.raises(PaperSchedulerError, match="TEAM_RECOVERY_IDENTITY_INVALID"):
            scheduler._validated_team_recovery_identity({**identity, "role_record_ids": ["only-one"]})
        scheduler.assert_emergency_stop("team-recovery-emergency", "operator stop")
        assert scheduler.status()["plan_state"] == "STOPPED"
    finally:
        lease.close()


def test_schedule_commands_are_idempotent_and_conflicts_are_rejected(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    try:
        first = scheduler.control("control-key", "PAUSE")
        assert scheduler.control("control-key", "PAUSE") == first
        with pytest.raises(PaperSchedulerError, match="IDEMPOTENCY_CONFLICT"):
            scheduler.control("control-key", "STOP")

        second = scheduler.install_manifest("manifest-key", _manifest(2))
        assert scheduler.install_manifest("manifest-key", _manifest(2)) == second
        with pytest.raises(PaperSchedulerError, match="IDEMPOTENCY_CONFLICT"):
            scheduler.install_manifest("manifest-key", ScheduleManifest(
                **{**_manifest(2).__dict__, "run_times": ("09:01:00",)}
            ))
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            assert db.execute("SELECT COUNT(*) FROM manifests").fetchone()[0] == 2
    finally:
        lease.close()


def test_manifest_versions_are_immutable_and_must_be_consecutive(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    try:
        with pytest.raises(PaperSchedulerError, match="SCHEDULE_VERSION_CONFLICT"):
            scheduler.install_manifest("skip-version", _manifest(3))
        scheduler.install_manifest("v2", _manifest(2))
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            first = db.execute("SELECT body FROM manifests WHERE version=1").fetchone()[0]
        assert '"version":1' in first
    finally:
        lease.close()


def test_runner_failure_is_terminal_and_not_replayed(tmp_path):
    calls = []
    def failing(task):
        calls.append(task)
        raise RuntimeError("secret text must not be persisted")
    profile, lease, scheduler, _unused = _new(tmp_path, failing)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        # The stable code keeps its old value; the diagnostic runner_reason is
        # additive.  A plain exception has no stable code, so only its type
        # name is persisted -- never the message text.
        assert result["outcome"]["code"] == "PAPER_RESEARCH_RUNNER_FAILED"
        assert result["outcome"]["runner_reason"] == "RuntimeError"
        assert "secret text" not in (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
        scheduler.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=failing)
        assert reopened.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        lease.close()


def test_runner_stable_code_is_preserved_in_runner_reason(tmp_path):
    class Boom(Exception):
        code = "PAPER_APPLICATION_NOT_READY"

    def failing(_task):
        raise Boom("not ready: endpoint http://internal-provider.invalid must not leak")

    profile, lease, scheduler, _calls = _new(tmp_path, failing)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_RUNNER_FAILED"
        assert result["outcome"]["runner_reason"] == "PAPER_APPLICATION_NOT_READY"
        # The stable code is diagnostic; the free-form message must never be
        # persisted because it can carry endpoint/provider material.
        assert "internal-provider" not in (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
    finally:
        scheduler.close()
        lease.close()


def test_runner_cannot_reenter_scheduler_control(tmp_path):
    holder = {}
    def runner(_task):
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_REENTRANT_OPERATION"):
            holder["scheduler"].control("callback-pause", "PAUSE")
        return {"research": "HOLD"}
    profile, lease, scheduler, _calls = _new(tmp_path, runner)
    holder["scheduler"] = scheduler
    try:
        assert scheduler.tick(_clock("2026-09-15T09:00:01"))["status"] == "SUCCEEDED"
        assert scheduler.status()["plan_state"] == "ACTIVE"
        scheduler.close()
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_NOT_RUNNING"):
            scheduler.tick(_clock("2026-09-15T09:10:01"))
    finally:
        lease.close()


def test_running_task_is_sealed_on_recovery_and_never_replayed(tmp_path, monkeypatch):
    profile, lease, scheduler, calls = _new(tmp_path)
    original = scheduler._append_event
    def crash_after_started(kind, state, **kwargs):
        original(kind, state, **kwargs)
        if kind == "TASK_STARTED":
            raise SystemExit("simulated process loss")
    monkeypatch.setattr(scheduler, "_append_event", crash_after_started)
    with pytest.raises(SystemExit):
        scheduler.tick(_clock("2026-09-15T09:00:01"))
    assert calls == []
    scheduler.close()
    reopened = PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: calls.append(task) or {})
    try:
        status = reopened.status()
        assert status["last_outcome"]["status"] == "INTERRUPTED"
        assert status["last_task"]["outcome"] == {"code": "PROCESS_INTERRUPTED_NO_REPLAY"}
        assert status["team_reference_validation"] == {
            "status": "NONE", "reference_count": 0, "unverified_count": 0, "code": None,
        }
        assert reopened.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert calls == []
    finally:
        lease.close()


def test_unresolved_team_reference_is_readable_but_never_schedulable(tmp_path):
    profile, lease, runner, resolver = _team_reference_history(tmp_path)
    database = profile / PaperScheduler.FILE_NAME
    anchor = profile / PaperScheduler.ANCHOR_FILE_NAME
    before = (database.read_bytes(), anchor.read_bytes())
    unresolved = None
    verified = None
    try:
        unresolved = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        status = unresolved.status()
        assert status["process_state"] == "READ_ONLY_UNVERIFIED"
        assert status["team_reference_validation"] == {
            "status": "UNVERIFIED", "reference_count": 1,
            "unverified_count": 1, "code": "TEAM_REFERENCE_UNVERIFIED",
        }
        cold_copy = tmp_path / "scheduler-cold-copy.sqlite3"
        shutil.copy2(database, cold_copy)
        cold_status = PaperScheduler.inspect_cold_copy(
            cold_copy,
            expected_profile_binding=unresolved._profile_binding(),
            anchor_bytes=before[1],
        )
        assert cold_status["result"] == "UNVERIFIED"
        assert cold_status["detail_code"] == "SCHEDULER_TEAM_REFERENCES_UNVERIFIED"
        assert cold_status["facts"]["unverified_team_reference_count"] == 1
        assert unresolved.current_round_key(_clock("2026-09-15T09:00:02")) is None
        with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_UNVERIFIED"):
            unresolved.tick(_clock("2026-09-15T09:00:02"))
        with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_UNVERIFIED"):
            unresolved.control("unverified-pause", "PAUSE")
        assert (database.read_bytes(), anchor.read_bytes()) == before

        # The read-only view is not registered as an active scheduler peer.
        verified = PaperScheduler.open(
            profile, profile_lease=lease, runner=runner,
            team_reference_resolver=resolver,
        )
        assert verified.status()["process_state"] == "RUNNING"
        assert verified.status()["team_reference_validation"] == {
            "status": "VERIFIED", "reference_count": 1,
            "unverified_count": 0, "code": None,
        }
        verified.close()
        verified = None

        # A resolver that no longer finds the persisted reference is a real
        # mismatch, not the resolver-absent UNVERIFIED read-only case.
        with pytest.raises(PaperSchedulerError, match="TEAM_REFERENCE_MISMATCH"):
            PaperScheduler.open(
                profile, profile_lease=lease, runner=runner,
                team_reference_resolver=lambda _result_id: None,
            )
        assert (database.read_bytes(), anchor.read_bytes()) == before
    finally:
        if verified is not None:
            verified.close()
        if unresolved is not None:
            unresolved.close()
        lease.close()


def test_missing_corrupt_and_database_rollback_fail_closed(tmp_path):
    missing = tmp_path / "missing"
    missing.mkdir()
    with ProfileLease.acquire(missing) as missing_lease:
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_STATE_MISSING"):
            PaperScheduler.open(missing, profile_lease=missing_lease, runner=lambda task: {})
        assert not (missing / PaperScheduler.FILE_NAME).exists()
        assert not (missing / PaperScheduler.ANCHOR_FILE_NAME).exists()

    profile, lease, scheduler, _calls = _new(tmp_path / "rollback")
    try:
        old = tmp_path / "old-scheduler.sqlite3"
        shutil.copy2(profile / PaperScheduler.FILE_NAME, old)
        scheduler.control("pause-before-rollback", "PAUSE")
        shutil.copy2(old, profile / PaperScheduler.FILE_NAME)
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_ROLLBACK_OR_FORK"):
            PaperScheduler.open(profile, profile_lease=lease, runner=lambda task: {})
    finally:
        lease.close()

    corrupt_profile = tmp_path / "corrupt"
    corrupt_profile.mkdir()
    with ProfileLease.acquire(corrupt_profile) as corrupt_lease:
        (corrupt_profile / PaperScheduler.FILE_NAME).write_bytes(b"not sqlite")
        (corrupt_profile / PaperScheduler.ANCHOR_FILE_NAME).write_text("bad", encoding="utf-8")
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_ANCHOR_INVALID"):
            PaperScheduler.open(corrupt_profile, profile_lease=corrupt_lease, runner=lambda task: {})


def test_profile_path_and_lease_authority_are_enforced(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    other = tmp_path / "other"
    other.mkdir()
    other_lease = ProfileLease.acquire(other)
    try:
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_MISMATCH"):
            PaperScheduler.open(profile, profile_lease=other_lease, runner=lambda task: {})
        lease.close()
        with pytest.raises(ProfileLeaseError, match="PROFILE_LEASE_NOT_OWNER"):
            scheduler.status()
    finally:
        lease.close()
        other_lease.close()


def test_metadata_exposes_no_ledger_broker_or_live_capability(tmp_path):
    profile, lease, _scheduler, _calls = _new(tmp_path)
    try:
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            metadata = db.execute("SELECT body FROM metadata").fetchone()[0]
        assert '"mode":"PAPER_RESEARCH"' in metadata
        assert '"ledger_capability":false' in metadata
        assert '"broker_capability":false' in metadata
        assert '"live_capability":false' in metadata
    finally:
        lease.close()


def test_two_scheduler_instances_claim_one_task_once(tmp_path):
    entered, release = Event(), Event()
    calls, results = [], []
    def runner(task):
        calls.append(task.task_key)
        entered.set()
        assert release.wait(5)
        return {"research": "HOLD"}
    profile, lease, first, _unused = _new(tmp_path, runner)
    second = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
    worker = Thread(target=lambda: results.append(first.tick(_clock("2026-09-15T09:00:01"))))
    try:
        worker.start()
        assert entered.wait(5)
        duplicate = second.tick(_clock("2026-09-15T09:00:01"))
        assert duplicate["status"] == "TASK_ALREADY_RUNNING"
        assert duplicate["task_key"] == calls[0]
        release.set()
        worker.join(5)
        assert not worker.is_alive()
        assert len(calls) == 1
        assert results[0]["status"] == "SUCCEEDED"
    finally:
        release.set()
        worker.join(5)
        first.close()
        second.close()
        lease.close()


def test_stop_returns_during_runner_and_finish_preserves_stopped_state(tmp_path):
    entered, release, stopped = Event(), Event(), Event()
    tick_results, control_results = [], []
    def runner(_task):
        entered.set()
        assert release.wait(5)
        return {"research": "HOLD"}
    profile, lease, first, _unused = _new(tmp_path, runner)
    second = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
    tick_thread = Thread(target=lambda: tick_results.append(first.tick(_clock("2026-09-15T09:00:01"))))
    def stop():
        control_results.append(second.control("concurrent-stop", "STOP"))
        stopped.set()
    stop_thread = Thread(target=stop)
    try:
        tick_thread.start()
        assert entered.wait(5)
        stop_thread.start()
        assert stopped.wait(5), "STOP was blocked by the research runner"
        assert control_results[0]["plan_state"] == "STOPPED"
        release.set()
        tick_thread.join(5)
        stop_thread.join(5)
        status = second.status()
        assert status["plan_state"] == "STOPPED"
        assert status["manifest_version"] == 1
        assert status["last_task"]["status"] == "SUCCEEDED"
        assert second.tick(_clock("2026-09-15T09:10:01"))["status"] == "SKIPPED_PLAN_STOPPED"
    finally:
        release.set()
        tick_thread.join(5)
        stop_thread.join(5)
        first.close()
        second.close()
        lease.close()


def test_manifest_install_returns_during_runner_and_finish_preserves_v2(tmp_path):
    entered, release = Event(), Event()
    results = []
    def runner(_task):
        entered.set()
        assert release.wait(5)
        return {"research": "HOLD"}
    profile, lease, first, _unused = _new(tmp_path, runner)
    second = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
    worker = Thread(target=lambda: results.append(first.tick(_clock("2026-09-15T09:00:01"))))
    try:
        worker.start()
        assert entered.wait(5)
        assert second.install_manifest("concurrent-v2", _manifest(2))["manifest_version"] == 2
        release.set()
        worker.join(5)
        assert not worker.is_alive()
        status = second.status()
        assert status["manifest_version"] == 2
        assert status["plan_state"] == "ACTIVE"
        assert status["last_task"]["manifest_version"] == 1
        assert status["last_task"]["status"] == "SUCCEEDED"
    finally:
        release.set()
        worker.join(5)
        first.close()
        second.close()
        lease.close()


def test_close_rejects_while_runner_is_active_and_peer_does_not_seal(tmp_path):
    entered, release = Event(), Event()
    holder, results = {}, []
    def runner(_task):
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_BUSY"):
            holder["scheduler"].close()
        entered.set()
        assert release.wait(5)
        return {"research": "HOLD"}
    profile, lease, first, _unused = _new(tmp_path, runner)
    holder["scheduler"] = first
    worker = Thread(target=lambda: results.append(first.tick(_clock("2026-09-15T09:00:01"))))
    peer = None
    reopened = None
    try:
        worker.start()
        assert entered.wait(5)
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_PROCESS_BUSY"):
            first.close()
        assert first.status()["process_state"] == "RUNNING"

        peer = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _task: {})
        assert peer.status()["last_task"]["status"] == "RUNNING"
        assert peer.tick(_clock("2026-09-15T09:00:01"))["status"] == "TASK_ALREADY_RUNNING"

        release.set()
        worker.join(5)
        assert not worker.is_alive()
        assert results[0]["status"] == "SUCCEEDED"
        assert peer.status()["last_task"]["status"] == "SUCCEEDED"

        first.close()
        peer.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _task: {})
        assert reopened.status()["last_task"]["status"] == "SUCCEEDED"
    finally:
        release.set()
        worker.join(5)
        first.close()
        if peer is not None:
            peer.close()
        if reopened is not None:
            reopened.close()
        lease.close()


def test_oversized_or_deep_runner_outcome_is_bounded_and_rejected(tmp_path):
    huge = "x" * 2_000_000
    profile, lease, scheduler, _unused = _new(tmp_path, lambda _task: {"research": huge})
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["task_key"]
        assert result["outcome"]["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert result["outcome"]["runner_reason"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert (profile / PaperScheduler.FILE_NAME).stat().st_size < 256_000
        assert huge[:1000].encode() not in (profile / PaperScheduler.FILE_NAME).read_bytes()
        last = scheduler.status()["last_task"]["outcome"]
        assert last["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert last["runner_reason"] == "PAPER_RESEARCH_OUTCOME_INVALID"
    finally:
        scheduler.close()
        lease.close()

    deep = {"value": "HOLD"}
    for _ in range(8):
        deep = {"nested": deep}
    profile, lease, scheduler, _unused = _new(tmp_path / "deep", lambda _task: deep)
    try:
        outcome = scheduler.tick(_clock("2026-09-15T09:00:01"))["outcome"]
        assert outcome["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert outcome["runner_reason"] == "PAPER_RESEARCH_OUTCOME_INVALID"
    finally:
        scheduler.close()
        lease.close()


def test_recreated_table_without_constraints_fails_schema_check(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    try:
        with sqlite3.connect(profile / PaperScheduler.FILE_NAME) as db:
            body = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()[0]
            db.execute("DROP TABLE metadata")
            db.execute("CREATE TABLE metadata(id INTEGER, body TEXT)")
            db.execute("INSERT INTO metadata VALUES(1,?)", (body,))
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_SCHEMA_INVALID"):
            scheduler.status()
    finally:
        scheduler.close()
        lease.close()


def test_clock_origin_and_manifest_cardinality_are_bounded_before_write(tmp_path):
    profile, lease, scheduler, calls = _new(tmp_path)
    database = profile / PaperScheduler.FILE_NAME
    anchor = profile / PaperScheduler.ANCHOR_FILE_NAME
    try:
        before = (database.read_bytes(), anchor.read_bytes())
        instant = datetime(2026, 9, 15, 9, 0, 1, tzinfo=SHANGHAI)
        with pytest.raises(PaperSchedulerError, match="CLOCK_ORIGIN_INVALID"):
            scheduler.tick(BoundedClock(instant, instant, "x" * 2_000_000))
        assert calls == []
        assert (database.read_bytes(), anchor.read_bytes()) == before

        days = tuple(
            (datetime(2026, 1, 1) + timedelta(days=index)).date().isoformat()
            for index in range(101)
        )
        run_times = tuple(
            f"{index // 3600:02d}:{index % 3600 // 60:02d}:{index % 60:02d}"
            for index in range(1000)
        )
        oversized = ScheduleManifest(
            schedule_id="paper-daily",
            version=2,
            calendar_id="bounded-calendar",
            trading_days=days,
            run_times=run_times,
            window_start="00:00:00",
            window_end="23:59:59",
            freeze_time="23:59:59",
        )
        with pytest.raises(PaperSchedulerError, match="SCHEDULE_RUN_TIMES_INVALID"):
            scheduler.install_manifest("oversized-slots", oversized)
        assert (database.read_bytes(), anchor.read_bytes()) == before

        huge_identifier = ScheduleManifest(
            **{**_manifest(2).__dict__, "schedule_id": "s" * 2_000_000}
        )
        with pytest.raises(PaperSchedulerError, match="SCHEDULE_MANIFEST_INVALID"):
            scheduler.install_manifest("oversized-id", huge_identifier)
        assert (database.read_bytes(), anchor.read_bytes()) == before
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_v8_owner_row_recomputes_database_anchor_and_history(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    cold_root = tmp_path / "scheduler-cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / PaperScheduler.FILE_NAME
    cold_anchor = cold_root / PaperScheduler.ANCHOR_FILE_NAME
    expected_account_id = "paper-account-v8-test"
    from aq_next.persistence.profile_backup import _v8_source_root_identity

    try:
        with lease.snapshot_barrier() as cut:
            source_row = scheduler.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id=expected_account_id,
            )
            shutil.copy2(scheduler.path, cold_path)
            shutil.copy2(scheduler.anchor_path, cold_anchor)
            root_identity = _v8_source_root_identity(lease)

        cold_row = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
        assert cold_row == source_row
        assert set(source_row) == {
            "owner_id", "schema_id", "schema_version", "owned_paths",
            "disposition", "head_sha256", "validation_result",
        }
        assert source_row["owner_id"] == "PaperScheduler"
        assert source_row["schema_id"] == "AQN-SQLITE-OWNER-SCHEMA/PAPER-SCHEDULER/1"
        assert source_row["schema_version"] == 1
        assert source_row["owned_paths"] == [PaperScheduler.FILE_NAME]
        assert source_row["disposition"] == "INITIALIZED"
        assert source_row["validation_result"] == "PASS"
        assert len(source_row["head_sha256"]) == 64

        wrong_account_row = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="different-paper-account",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
        assert wrong_account_row != source_row

        tampered_root = tmp_path / "scheduler-tampered-copy"
        tampered_root.mkdir()
        tampered_path = tampered_root / PaperScheduler.FILE_NAME
        tampered_anchor = tampered_root / PaperScheduler.ANCHOR_FILE_NAME
        shutil.copy2(cold_path, tampered_path)
        shutil.copy2(cold_anchor, tampered_anchor)
        with sqlite3.connect(tampered_path) as db:
            db.execute("UPDATE manifests SET body='{}'")
        with pytest.raises(PaperSchedulerError, match="SCHEDULE_MANIFEST_INVALID"):
            PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=tampered_path,
                expected_account_id=expected_account_id,
                source_root_identity=root_identity,
                profile_lease_generation=cut.generation,
            )

        tampered_anchor.write_bytes(b"bad anchor")
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_ANCHOR_INVALID"):
            PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=tampered_path,
                expected_account_id=expected_account_id,
                source_root_identity=root_identity,
                profile_lease_generation=cut.generation,
            )
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_v8_owner_row_proves_file_absence_without_creating_store(tmp_path):
    profile = tmp_path / "scheduler-absent-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    scheduler = PaperScheduler(profile, profile_lease=lease, runner=lambda _task: {})
    cold_root = tmp_path / "scheduler-absent-cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / PaperScheduler.FILE_NAME
    expected_account_id = "paper-account-v8-absent"
    from aq_next.persistence.profile_backup import _v8_source_root_identity

    try:
        with lease.snapshot_barrier() as cut:
            source_row = scheduler.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id=expected_account_id,
            )
            root_identity = _v8_source_root_identity(lease)
        cold_row = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id=expected_account_id,
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
        assert source_row == cold_row
        assert source_row["disposition"] == "NOT_INITIALIZED"
        assert source_row["owned_paths"] == []
        assert source_row["validation_result"] == "PASS"
        assert not scheduler.path.exists()
        assert not scheduler.anchor_path.exists()
        assert not cold_path.exists()

        source_sidecar = Path(str(scheduler.path) + "-wal")
        source_sidecar.write_bytes(b"orphan sidecar")
        try:
            with lease.snapshot_barrier() as sidecar_cut:
                with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE"):
                    scheduler.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut,
                        expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)

        cold_sidecar = Path(str(cold_path) + "-journal")
        cold_sidecar.write_bytes(b"orphan sidecar")
        try:
            with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE"):
                PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)

        scheduler.anchor_path.write_bytes(b"orphan scheduler anchor")
        try:
            with lease.snapshot_barrier() as partial_cut:
                with pytest.raises(PaperSchedulerError, match="PARTIAL_STORE"):
                    scheduler.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=partial_cut,
                        expected_account_id=expected_account_id,
                    )
        finally:
            scheduler.anchor_path.unlink(missing_ok=True)
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize(
    "marker",
    [
        {
            "schema_id": "AQN-PROFILE-RESTORE-PENDING/1",
            "state": "RESTORE_PENDING",
            "runtime_state": "STOPPED",
            "activation_authorized": False,
            "source_manifest_sha256": "a" * 64,
        },
        {},
    ],
    ids=("pending", "invalid"),
)
def test_restore_pending_blocks_direct_scheduler_tick_and_new_activation(tmp_path, marker):
    profile, lease, scheduler, calls = _new(tmp_path)
    marker_path = profile / "restore_pending.json"
    try:
        prior_activation = scheduler.control("prior-activation", "ACTIVATE")
        prior_receipt = scheduler.control_receipt("prior-activation", "ACTIVATE")
        marker_path.write_text(json.dumps(marker), encoding="utf-8")
        before = (scheduler.path.read_bytes(), scheduler.anchor_path.read_bytes())

        # Exact prior receipts remain readable and idempotent while restore is pending.
        assert scheduler.control("prior-activation", "ACTIVATE") == prior_activation
        assert scheduler.control_receipt("prior-activation", "ACTIVATE") == prior_receipt
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESTORE_PENDING"):
            scheduler.control("new-activation", "ACTIVATE")
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESTORE_PENDING"):
            scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert calls == []
        assert (scheduler.path.read_bytes(), scheduler.anchor_path.read_bytes()) == before

        # Pause and STOP retain their existing behavior under a pending marker.
        assert scheduler.control("pause-during-restore", "PAUSE")["plan_state"] == "PAUSED"
        assert scheduler.control("stop-during-restore", "STOP")["plan_state"] == "STOPPED"
    finally:
        scheduler.close()
        lease.close()


def test_activation_restore_guard_rechecks_after_existing_commit_guard(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    marker_path = profile / "restore_pending.json"
    marker = {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/1",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": "b" * 64,
    }
    before = (scheduler.path.read_bytes(), scheduler.anchor_path.read_bytes())

    def issue_pending_marker():
        marker_path.write_text(json.dumps(marker), encoding="utf-8")

    try:
        with pytest.raises(PaperSchedulerError, match="SCHEDULER_RESTORE_PENDING"):
            scheduler.control(
                "activation-guard-race", "ACTIVATE",
                activation_guard=issue_pending_marker,
            )
        assert (scheduler.path.read_bytes(), scheduler.anchor_path.read_bytes()) == before
        assert scheduler.control_receipt("activation-guard-race", "ACTIVATE") is None
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_successor_projection_reads_full_persisted_state_and_same_cut(
    tmp_path,
):
    profile, lease, scheduler, _calls = _new(tmp_path)
    cold_root = tmp_path / "scheduler-successor-source"
    cold_root.mkdir()
    cold_path = cold_root / PaperScheduler.FILE_NAME
    try:
        shutil.copy2(scheduler.path, cold_path)
        shutil.copy2(scheduler.anchor_path, cold_root / PaperScheduler.ANCHOR_FILE_NAME)
        binding = scheduler._profile_binding()
        source = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
            owned_path=cold_path,
            expected_account_id="scheduler-successor-account",
        )
        with lease.snapshot_barrier() as target_cut:
            target_before = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=scheduler.path,
                expected_account_id="scheduler-successor-account",
                expected_profile_binding=binding,
                target_profile_lease=lease,
                target_snapshot_cut=target_cut,
            )
            assert target_before == source
            assert target_before["events"][0]["kind"] == "CREATED"
            assert target_before["anchor"]["records"]

        scheduler.control("scheduler-successor-pause", "PAUSE")
        with lease.snapshot_barrier() as current_cut:
            target_after = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=scheduler.path,
                expected_account_id="scheduler-successor-account",
                expected_profile_binding=binding,
                target_profile_lease=lease,
                target_snapshot_cut=current_cut,
            )
        assert target_after["events"] != source["events"]
        assert target_after["anchor"]["records"] != source["anchor"]["records"]
        assert target_after["current_state"] != source["current_state"]

        with lease.snapshot_barrier():
            with pytest.raises(ProfileLeaseError):
                PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                    owned_path=scheduler.path,
                    expected_account_id="scheduler-successor-account",
                    expected_profile_binding=binding,
                    target_profile_lease=lease,
                    target_snapshot_cut=target_cut,
                )
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_successor_absence_projection_excludes_profile_context(tmp_path):
    profile = tmp_path / "scheduler-successor-absent-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    scheduler = PaperScheduler(profile, profile_lease=lease, runner=lambda _task: {})
    cold_root = tmp_path / "scheduler-successor-absent-source"
    cold_root.mkdir()
    try:
        with lease.snapshot_barrier() as target_cut:
            source = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=cold_root / PaperScheduler.FILE_NAME,
                expected_account_id="scheduler-absent-account",
            )
            target = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=scheduler.path,
                expected_account_id="scheduler-absent-account",
                expected_profile_binding=scheduler._profile_binding(),
                target_profile_lease=lease,
                target_snapshot_cut=target_cut,
            )

        assert source == {
            "owner_id": "PaperScheduler",
            "schema_id": "AQN-SQLITE-OWNER-SCHEMA/PAPER-SCHEDULER/1",
            "schema_version": 1,
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
        }
        assert {
            key: value for key, value in target.items() if key != "owner_row"
        } == source
        assert target["owner_row"]["disposition"] == "NOT_INITIALIZED"
        assert not scheduler.path.exists()
        assert not scheduler.anchor_path.exists()
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_successor_callbacks_reject_unissued_context_and_rows(tmp_path):
    profile = tmp_path / "scheduler-successor-unissued-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    scheduler = PaperScheduler(profile, profile_lease=lease, runner=lambda _task: {})
    try:
        with lease.snapshot_barrier() as target_cut:
            with pytest.raises(PaperSchedulerError, match="CONTEXT_INVALID"):
                PaperScheduler.verify_profile_backup_v8_owner_successor(
                    authority_verified_cut_evidence=object(),
                    authority_verified_owner_row=object(),
                    restore_target_grant=object(),
                    bundle_dir=tmp_path,
                    target_profile_lease=lease,
                    target_snapshot_cut=target_cut,
                )
            with pytest.raises(PaperSchedulerError, match="SUCCESSOR_STALE"):
                PaperScheduler.assert_profile_backup_v8_owner_successor_row_current(
                    object(),
                    authority_verified_cut_evidence=object(),
                    restore_target_grant=object(),
                    target_profile_lease=lease,
                    target_snapshot_cut=target_cut,
                )
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_v8_binding_uses_exact_lease_and_cold_owner_row(tmp_path):
    profile, lease, scheduler, _calls = _new(tmp_path)
    cold_root = tmp_path / "scheduler-binding-cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / PaperScheduler.FILE_NAME
    try:
        with lease.snapshot_barrier() as cut:
            scheduler_binding = PaperScheduler.profile_binding_for_lease(lease)
            manifest_binding = paper_profile_binding(profile)
            assert scheduler_binding != manifest_binding

            anchor_bytes = scheduler.anchor_path.read_bytes()
            db = sqlite3.connect(
                f"{scheduler.path.resolve().as_uri()}?mode=ro",
                uri=True,
            )
            db.row_factory = sqlite3.Row
            try:
                with pytest.raises(PaperSchedulerError, match="SCHEDULER_METADATA_INVALID"):
                    paper_scheduler_module.verify_profile_backup_captured_connection(
                        db,
                        expected_profile_binding=manifest_binding,
                        anchor_bytes=anchor_bytes,
                    )
                validation = PaperScheduler.verify_profile_backup_captured_connection_for_lease(
                    db,
                    profile_lease=lease,
                    anchor_bytes=anchor_bytes,
                )
            finally:
                db.close()

            assert validation["result"] == "PASS"
            assert validation["facts"]["profile_binding"] == scheduler_binding
            source_row = scheduler.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut,
                expected_account_id="scheduler-binding-account",
            )
            shutil.copy2(scheduler.path, cold_path)
            shutil.copy2(
                scheduler.anchor_path,
                cold_root / PaperScheduler.ANCHOR_FILE_NAME,
            )
            from aq_next.persistence.profile_backup import _v8_source_root_identity

            root_identity = _v8_source_root_identity(lease)

        cold_row = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="scheduler-binding-account",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
        assert cold_row == source_row

        changed_binding = "f" * 64
        assert changed_binding != scheduler_binding
        cold_db = sqlite3.connect(cold_path)
        try:
            metadata_row = cold_db.execute(
                "SELECT body FROM metadata WHERE id=1",
            ).fetchone()
            metadata = json.loads(metadata_row[0])
            metadata["profile_binding"] = changed_binding
            metadata["binding_hash"] = paper_scheduler_module._digest({
                key: value for key, value in metadata.items()
                if key != "binding_hash"
            })
            cold_db.execute(
                "UPDATE metadata SET body=? WHERE id=1",
                (paper_scheduler_module._canonical(metadata),),
            )
            cold_db.commit()
        finally:
            cold_db.close()

        changed_cold_row = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="scheduler-binding-account",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
        assert changed_cold_row["head_sha256"] != source_row["head_sha256"]
        assert changed_cold_row != source_row
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_v8_rebinding_is_durable_idempotent_and_revalidated_on_fresh_lease(
    tmp_path, monkeypatch,
):
    from dataclasses import asdict
    import json as json_module
    import os
    import subprocess
    import sys
    import textwrap

    from aq_next.persistence import profile_cut_authority as authority_module
    from aq_next.persistence.profile_backup import (
        MANIFEST_SCHEMA_V8,
        ProfileBackupCutEvidence,
        ProfileBackupOwnerEvidence,
        ProfileBackupRootIdentity,
        _canonical as backup_canonical,
        _sha256_bytes,
    )
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthorityFence,
        ProfileCutReceipt,
        ProfileCutRevalidation,
        ProfileRestoreTargetGrant,
    )

    account_id = "scheduler-rebind-account"
    _source_profile, source_lease, scheduler, _calls = _new(tmp_path)
    target_profile = tmp_path / "scheduler-rebind-target"
    target_profile.mkdir()
    bundle_dir = tmp_path / "scheduler-rebind-bundle"
    bundle_dir.mkdir()
    target_lease = ProfileLease.acquire(target_profile)
    monkeypatch.setattr(
        authority_module,
        "_assert_profile_cut_revalidation_issued",
        lambda value: value,
    )
    monkeypatch.setattr(
        authority_module,
        "_assert_profile_cut_authority_fence_current",
        lambda *_args, **_kwargs: None,
    )

    try:
        source_path = scheduler.path
        source_anchor_path = scheduler.anchor_path
        target_path = target_profile / PaperScheduler.FILE_NAME
        target_anchor_path = target_profile / PaperScheduler.ANCHOR_FILE_NAME
        source_bytes_before = source_path.read_bytes()
        source_anchor_before = source_anchor_path.read_bytes()
        source_root_record = _v8_source_root_identity(source_lease)
        with source_lease.snapshot_barrier() as source_cut:
            source_generation = source_cut.generation
            source_owner_payload = scheduler.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=source_cut,
                expected_account_id=account_id,
            )
            source_projection = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=source_path,
                expected_account_id=account_id,
            )
            shutil.copy2(source_path, bundle_dir / PaperScheduler.FILE_NAME)
            shutil.copy2(
                source_anchor_path,
                bundle_dir / PaperScheduler.ANCHOR_FILE_NAME,
            )
            shutil.copy2(source_path, target_path)
            shutil.copy2(source_anchor_path, target_anchor_path)

        owner_row = ProfileBackupOwnerEvidence(
            owner_id=source_owner_payload["owner_id"],
            schema_id=source_owner_payload["schema_id"],
            schema_version=source_owner_payload["schema_version"],
            owned_paths=tuple(source_owner_payload["owned_paths"]),
            head_sha256=source_owner_payload["head_sha256"],
            disposition=source_owner_payload["disposition"],
            validation_result=source_owner_payload["validation_result"],
        )
        source_root = ProfileBackupRootIdentity(**source_root_record)
        evidence = ProfileBackupCutEvidence(
            manifest_schema=MANIFEST_SCHEMA_V8,
            manifest_sha256="c" * 64,
            inventory_sha256="d" * 64,
            profile_id="scheduler-rebind-profile",
            account_id=account_id,
            profile_binding_sha256=source_root.profile_binding_sha256,
            source_root_identity=source_root,
            lease_cut_generation=source_generation,
            owners=(owner_row,),
            owner_evidence_sha256="e" * 64,
        )
        receipt = ProfileCutReceipt(
            schema_id="AQN-PROFILE-CUT-RECEIPT/1",
            scope="PRODUCTION",
            authority_id="controlled-authority-id",
            key_id="controlled-key-id",
            cut_id="scheduler-rebind-cut",
            cut_generation=1,
            issued_sequence=1,
            manifest_schema=MANIFEST_SCHEMA_V8,
            manifest_sha256=evidence.manifest_sha256,
            inventory_sha256=evidence.inventory_sha256,
            profile_id=evidence.profile_id,
            account_id=evidence.account_id,
            profile_binding_sha256=evidence.profile_binding_sha256,
            source_volume_id=source_root.volume_id,
            source_file_id=source_root.file_id,
            lease_cut_generation=evidence.lease_cut_generation,
            owner_evidence_sha256=evidence.owner_evidence_sha256,
            signature="controlled-test-signature",
        )
        revalidation = ProfileCutRevalidation(
            receipt=receipt,
            source_evidence=evidence,
            authority_sequence=2,
            cut_generation=receipt.cut_generation,
            _issuer_key=authority_module._PROFILE_CUT_REVALIDATION_ISSUER,
        )
        target_root_record = _v8_source_root_identity(target_lease)
        target_root = ProfileBackupRootIdentity(**target_root_record)
        receipt_sha256 = _sha256_bytes(backup_canonical(asdict(receipt)))
        grant = ProfileRestoreTargetGrant(
            schema_id="AQN-PROFILE-RESTORE-TARGET-GRANT/1",
            scope="PRODUCTION",
            authority_id=receipt.authority_id,
            key_id=receipt.key_id,
            grant_id="scheduler-rebind-grant",
            cut_id=receipt.cut_id,
            cut_receipt_sha256=receipt_sha256,
            cut_generation=receipt.cut_generation,
            source_manifest_sha256=evidence.manifest_sha256,
            profile_id=evidence.profile_id,
            account_id=evidence.account_id,
            source_profile_binding=source_root.profile_binding_sha256,
            target_profile_binding=target_root.profile_binding_sha256,
            staging_root_device=int(target_root.volume_id),
            staging_root_file_id=int(target_root.file_id),
            destination_path_sha256="a" * 64,
            destination_parent_device=int(target_root.volume_id),
            destination_parent_file_id=int(target_root.file_id),
            marker_sha256="b" * 64,
            issued_sequence=2,
            signature="controlled-test-signature",
        )

        def authority_fence_for(lease):
            return ProfileCutAuthorityFence(
                authority=object(),
                authority_lease=lease,
                secret_store=object(),
                state=object(),
                receipt=receipt,
                grant=grant,
                bundle_dir=bundle_dir.absolute(),
                target_profile_lease=lease,
                target_snapshot_cut=None,
                revalidation=revalidation,
                _issuer_key=authority_module._PROFILE_CUT_AUTHORITY_FENCE_ISSUER,
            )

        source_binding = source_projection["metadata"]["profile_binding"]
        target_binding = PaperScheduler.profile_binding_for_lease(target_lease)
        assert target_binding != source_binding
        assert PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=bundle_dir / PaperScheduler.FILE_NAME,
            expected_account_id=account_id,
            source_root_identity=asdict(source_root),
            profile_lease_generation=source_generation,
        ) == source_owner_payload
        for generation in (1, 2):
            with target_lease.snapshot_barrier() as prior_cut:
                assert prior_cut.generation == generation

        fence = authority_fence_for(target_lease)
        owner_rebinding = PaperScheduler.rebind_profile_backup_v8_owner_path(
            field_path="metadata.profile_binding",
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=owner_row,
            restore_target_grant=grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_lease,
            authority_fence=fence,
        )
        assert owner_rebinding.source_binding_sha256 == source_binding
        assert owner_rebinding.target_binding_sha256 == target_binding
        assert owner_rebinding.source_proof_sha256 == paper_scheduler_module._digest(
            source_owner_payload,
        )
        assert owner_rebinding.target_lease_generation == 2
        target_bytes_after_first_rebind = target_path.read_bytes()
        target_anchor_before = target_anchor_path.read_bytes()

        retry_rebinding = PaperScheduler.rebind_profile_backup_v8_owner_path(
            field_path="metadata.profile_binding",
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=owner_row,
            restore_target_grant=grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_lease,
            authority_fence=fence,
        )
        assert retry_rebinding == owner_rebinding
        assert target_path.read_bytes() == target_bytes_after_first_rebind
        assert target_anchor_path.read_bytes() == target_anchor_before

        with target_lease.snapshot_barrier() as target_cut:
            assert target_cut.generation == 3
            target_projection = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=target_path,
                expected_account_id=account_id,
                expected_profile_binding=target_binding,
                target_profile_lease=target_lease,
                target_snapshot_cut=target_cut,
            )
            assert target_projection["path_rebindings"] == (owner_rebinding,)
            assert target_projection["metadata"]["profile_binding"] == target_binding
            assert target_projection["owner_row"]["head_sha256"] != source_owner_payload[
                "head_sha256"
            ]
            assert PaperScheduler._profile_backup_v8_rebound_semantics_match(
                source_projection,
                target_projection,
                source_binding=source_binding,
                target_binding=target_binding,
                expected_rebinding=owner_rebinding,
            )
            for key in (
                "manifests", "events", "current_state", "commands", "tasks", "anchor",
            ):
                assert target_projection[key] == source_projection[key]
            successor = PaperScheduler.verify_profile_backup_v8_owner_successor(
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=owner_row,
                restore_target_grant=grant,
                bundle_dir=bundle_dir,
                target_profile_lease=target_lease,
                target_snapshot_cut=target_cut,
            )
            assert successor.checkpoint_row.path_rebindings == (owner_rebinding,)
            assert successor.target_lease_generation == target_cut.generation
            assert owner_rebinding.target_lease_generation != target_cut.generation
            PaperScheduler.assert_profile_backup_v8_owner_successor_row_current(
                successor,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=grant,
                target_profile_lease=target_lease,
                target_snapshot_cut=target_cut,
            )

        target_lease.close()
        target_lease = ProfileLease.acquire(target_profile)
        assert PaperScheduler.profile_binding_for_lease(target_lease) == target_binding
        fresh_fence = authority_fence_for(target_lease)
        fresh_lease_retry = PaperScheduler.rebind_profile_backup_v8_owner_path(
            field_path="metadata.profile_binding",
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=owner_row,
            restore_target_grant=grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_lease,
            authority_fence=fresh_fence,
        )
        assert fresh_lease_retry == owner_rebinding
        assert target_lease._snapshot_generation == 0
        with target_lease.snapshot_barrier() as fresh_cut:
            assert fresh_cut.generation == 1
            fresh_successor = PaperScheduler.verify_profile_backup_v8_owner_successor(
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=owner_row,
                restore_target_grant=grant,
                bundle_dir=bundle_dir,
                target_profile_lease=target_lease,
                target_snapshot_cut=fresh_cut,
            )
            assert fresh_successor.checkpoint_row.path_rebindings == (owner_rebinding,)
            assert fresh_successor.target_lease_generation == fresh_cut.generation
            assert owner_rebinding.target_lease_generation != fresh_cut.generation
            PaperScheduler.assert_profile_backup_v8_owner_successor_row_current(
                fresh_successor,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=grant,
                target_profile_lease=target_lease,
                target_snapshot_cut=fresh_cut,
            )

        target_lease.close()
        target_lease = None
        child_script = textwrap.dedent(
            """
            import json
            import sys
            from dataclasses import asdict
            from pathlib import Path

            sys.path.insert(0, sys.argv[2])
            from aq_next.paper_scheduler import PaperScheduler
            from aq_next.persistence import profile_cut_authority as authority_module
            from aq_next.persistence.profile_backup import (
                MANIFEST_SCHEMA_V8,
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupRootIdentity,
                _canonical,
                _sha256_bytes,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutReceipt,
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
            )
            from aq_next.persistence.profile_lease import ProfileLease

            authority_module._assert_profile_cut_revalidation_issued = lambda value: value
            arguments = json.loads(sys.argv[1])
            source_root = ProfileBackupRootIdentity(**arguments["source_root"])
            lease = ProfileLease.acquire(Path(arguments["target_profile"]))
            try:
                owner_payload = PaperScheduler.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=(Path(arguments["bundle_dir"]) / PaperScheduler.FILE_NAME),
                    expected_account_id=arguments["account_id"],
                    source_root_identity=asdict(source_root),
                    profile_lease_generation=arguments["source_generation"],
                )
                owner_row = ProfileBackupOwnerEvidence(
                    owner_id=owner_payload["owner_id"],
                    schema_id=owner_payload["schema_id"],
                    schema_version=owner_payload["schema_version"],
                    owned_paths=tuple(owner_payload["owned_paths"]),
                    head_sha256=owner_payload["head_sha256"],
                    disposition=owner_payload["disposition"],
                    validation_result=owner_payload["validation_result"],
                )
                evidence = ProfileBackupCutEvidence(
                    manifest_schema=MANIFEST_SCHEMA_V8,
                    manifest_sha256=arguments["manifest_sha256"],
                    inventory_sha256=arguments["inventory_sha256"],
                    profile_id=arguments["profile_id"],
                    account_id=arguments["account_id"],
                    profile_binding_sha256=source_root.profile_binding_sha256,
                    source_root_identity=source_root,
                    lease_cut_generation=arguments["source_generation"],
                    owners=(owner_row,),
                    owner_evidence_sha256=arguments["owner_evidence_sha256"],
                )
                receipt = ProfileCutReceipt(
                    schema_id="AQN-PROFILE-CUT-RECEIPT/1",
                    scope="PRODUCTION",
                    authority_id="controlled-authority-id",
                    key_id="controlled-key-id",
                    cut_id="scheduler-rebind-cut",
                    cut_generation=1,
                    issued_sequence=1,
                    manifest_schema=MANIFEST_SCHEMA_V8,
                    manifest_sha256=evidence.manifest_sha256,
                    inventory_sha256=evidence.inventory_sha256,
                    profile_id=evidence.profile_id,
                    account_id=evidence.account_id,
                    profile_binding_sha256=evidence.profile_binding_sha256,
                    source_volume_id=source_root.volume_id,
                    source_file_id=source_root.file_id,
                    lease_cut_generation=evidence.lease_cut_generation,
                    owner_evidence_sha256=evidence.owner_evidence_sha256,
                    signature="controlled-test-signature",
                )
                revalidation = ProfileCutRevalidation(
                    receipt=receipt,
                    source_evidence=evidence,
                    authority_sequence=2,
                    cut_generation=receipt.cut_generation,
                    _issuer_key=authority_module._PROFILE_CUT_REVALIDATION_ISSUER,
                )
                target_root = ProfileBackupRootIdentity(**_v8_source_root_identity(lease))
                grant = ProfileRestoreTargetGrant(
                    schema_id="AQN-PROFILE-RESTORE-TARGET-GRANT/1",
                    scope="PRODUCTION",
                    authority_id=receipt.authority_id,
                    key_id=receipt.key_id,
                    grant_id="scheduler-rebind-grant",
                    cut_id=receipt.cut_id,
                    cut_receipt_sha256=_sha256_bytes(_canonical(asdict(receipt))),
                    cut_generation=receipt.cut_generation,
                    source_manifest_sha256=evidence.manifest_sha256,
                    profile_id=evidence.profile_id,
                    account_id=evidence.account_id,
                    source_profile_binding=source_root.profile_binding_sha256,
                    target_profile_binding=target_root.profile_binding_sha256,
                    staging_root_device=int(target_root.volume_id),
                    staging_root_file_id=int(target_root.file_id),
                    destination_path_sha256="a" * 64,
                    destination_parent_device=int(target_root.volume_id),
                    destination_parent_file_id=int(target_root.file_id),
                    marker_sha256="b" * 64,
                    issued_sequence=2,
                    signature="controlled-test-signature",
                )
                with lease.snapshot_barrier() as cut:
                    successor = PaperScheduler.verify_profile_backup_v8_owner_successor(
                        authority_verified_cut_evidence=revalidation,
                        authority_verified_owner_row=owner_row,
                        restore_target_grant=grant,
                        bundle_dir=arguments["bundle_dir"],
                        target_profile_lease=lease,
                        target_snapshot_cut=cut,
                    )
                    mapping = successor.checkpoint_row.path_rebindings[0]
                    if mapping.target_lease_generation != arguments["mapping_generation"]:
                        raise AssertionError("durable mapping generation changed")
                    if successor.target_lease_generation != cut.generation:
                        raise AssertionError("proof generation is not the current cut")
                    if mapping.target_lease_generation == cut.generation:
                        raise AssertionError("mapping and current proof generations collapsed")
                    PaperScheduler.assert_profile_backup_v8_owner_successor_row_current(
                        successor,
                        authority_verified_cut_evidence=revalidation,
                        restore_target_grant=grant,
                        target_profile_lease=lease,
                        target_snapshot_cut=cut,
                    )
                    print(json.dumps({
                        "mapping_generation": mapping.target_lease_generation,
                        "current_proof_generation": cut.generation,
                        "path_rebindings": len(successor.checkpoint_row.path_rebindings),
                        "current_row_revalidated": True,
                    }, sort_keys=True))
            finally:
                lease.close()
            """
        )
        child_arguments = {
            "target_profile": str(target_profile),
            "bundle_dir": str(bundle_dir),
            "source_root": asdict(source_root),
            "source_generation": source_generation,
            "mapping_generation": owner_rebinding.target_lease_generation,
            "account_id": account_id,
            "profile_id": evidence.profile_id,
            "manifest_sha256": evidence.manifest_sha256,
            "inventory_sha256": evidence.inventory_sha256,
            "owner_evidence_sha256": evidence.owner_evidence_sha256,
        }
        child_env = dict(os.environ)
        child_env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1] / "src")
        child_result = subprocess.run(
            [
                sys.executable,
                "-c",
                child_script,
                json_module.dumps(child_arguments),
                str(Path(__file__).resolve().parents[1] / "src"),
            ],
            cwd=Path(__file__).resolve().parents[1],
            env=child_env,
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
        assert child_result.returncode == 0, child_result.stdout + child_result.stderr
        child_revalidation = json_module.loads(child_result.stdout.strip().splitlines()[-1])
        assert child_revalidation == {
            "current_proof_generation": 1,
            "current_row_revalidated": True,
            "mapping_generation": 2,
            "path_rebindings": 1,
        }

        target_lease = ProfileLease.acquire(target_profile)
        tampered = sqlite3.connect(target_path)
        try:
            tampered.execute(
                "UPDATE scheduler_owner_path_rebindings "
                "SET record_sha256=? WHERE operation_seq=1",
                ("0" * 64,),
            )
            tampered.commit()
        finally:
            tampered.close()
        with pytest.raises(PaperSchedulerError, match="REBINDING_HISTORY_INVALID"):
            PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                owned_path=target_path,
                expected_account_id=account_id,
                expected_profile_binding=target_binding,
            )
        assert source_path.read_bytes() == source_bytes_before
        assert source_anchor_path.read_bytes() == source_anchor_before
        assert source_owner_payload["head_sha256"] == source_projection["owner_row"][
            "head_sha256"
        ]
    finally:
        if target_lease is not None:
            target_lease.close()
        scheduler.close()
        source_lease.close()


def test_scheduler_v8_rebind_requires_completed_target_lease_generation(tmp_path):
    target_profile = tmp_path / "scheduler-rebind-no-generation"
    target_profile.mkdir()
    target_lease = ProfileLease.acquire(target_profile)
    try:
        target_entries_before = {path.name for path in target_profile.iterdir()}
        with pytest.raises(
            PaperSchedulerError,
            match="OWNER_REBIND_GENERATION_UNAVAILABLE",
        ):
            with target_lease.commit_operation():
                PaperScheduler._profile_backup_v8_target_lease_generation(
                    target_lease,
                )

        assert {path.name for path in target_profile.iterdir()} == target_entries_before
        assert target_lease._snapshot_generation == 0
    finally:
        target_lease.close()


def test_scheduler_successor_registry_is_thread_local_under_pressure_and_prunes_expired(
    tmp_path,
):
    profile_a = tmp_path / "scheduler-successor-registry-a"
    profile_b = tmp_path / "scheduler-successor-registry-b"
    profile_a.mkdir()
    profile_b.mkdir()
    a_registered = Event()
    b_registered = Event()
    observations = {}
    errors = []

    def _contains_row(row):
        with paper_scheduler_module._PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK:
            registered = paper_scheduler_module._profile_backup_scheduler_successor_rows().get(
                id(row),
            )
            return registered is not None and registered[0] is row

    def _owner_a():
        lease = ProfileLease.acquire(profile_a)
        row_a = None
        try:
            with lease.snapshot_barrier() as cut_a:
                row_a = SimpleNamespace(
                    _target_profile_lease=lease,
                    _target_snapshot_cut=cut_a,
                )
                paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                    row_a,
                    {"profile": "a"},
                )
                observations["row_a"] = row_a
                a_registered.set()
                if not b_registered.wait(timeout=5):
                    raise AssertionError("profile B did not register its successor row")
                observations["a_survived_b_registration"] = _contains_row(row_a)
                lease.assert_snapshot_cut(cut_a)

            try:
                lease.assert_snapshot_cut(cut_a)
            except ProfileLeaseError as error:
                observations["expired_cut_code"] = error.code
            else:
                raise AssertionError("expired profile A snapshot cut remained valid")

            with lease.snapshot_barrier() as next_cut:
                next_row_a = SimpleNamespace(
                    _target_profile_lease=lease,
                    _target_snapshot_cut=next_cut,
                )
                paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                    next_row_a,
                    {"profile": "a-next"},
                )
                observations["expired_a_row_pruned"] = not _contains_row(row_a)
                observations["next_a_row_registered"] = _contains_row(next_row_a)
                lease.assert_snapshot_cut(next_cut)
                observations["row_a_next"] = next_row_a
        except BaseException as error:
            errors.append(error)
        finally:
            b_registered.set()
            lease.close()

    def _owner_b():
        lease = None
        try:
            if not a_registered.wait(timeout=5):
                raise AssertionError("profile A did not register its successor row")
            lease = ProfileLease.acquire(profile_b)
            with lease.snapshot_barrier() as cut_b:
                row_b = None
                for index in range(257):
                    row_b = SimpleNamespace(
                        _target_profile_lease=lease,
                        _target_snapshot_cut=cut_b,
                    )
                    paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                        row_b,
                        {"profile": "b", "index": index},
                    )
                observations["row_b_registered"] = _contains_row(row_b)
                lease.assert_snapshot_cut(cut_b)
                observations["row_b"] = row_b
        except BaseException as error:
            errors.append(error)
        finally:
            b_registered.set()
            if lease is not None:
                lease.close()

    owner_a = Thread(target=_owner_a)
    owner_b = Thread(target=_owner_b)
    owner_a.start()
    owner_b.start()
    owner_a.join(timeout=10)
    owner_b.join(timeout=10)
    if owner_a.is_alive() or owner_b.is_alive():
        pytest.fail("successor registry concurrency probe did not finish")

    assert not errors, errors
    assert observations["a_survived_b_registration"] is True
    assert observations["expired_cut_code"] == "PROFILE_SNAPSHOT_CUT_INVALID"
    assert observations["expired_a_row_pruned"] is True
    assert observations["next_a_row_registered"] is True
    assert observations["row_b_registered"] is True


def test_scheduler_successor_registry_keeps_active_cross_profile_cut_until_expiry(
    tmp_path,
):
    profile_a = tmp_path / "scheduler-successor-active-a"
    profile_b = tmp_path / "scheduler-successor-active-b"
    profile_a.mkdir()
    profile_b.mkdir()
    lease_a = ProfileLease.acquire(profile_a)
    lease_b = ProfileLease.acquire(profile_b)
    rows = paper_scheduler_module._profile_backup_scheduler_successor_rows()
    rows_before = dict(rows)

    def _contains_row(row):
        with paper_scheduler_module._PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK:
            registered = rows.get(id(row))
            return registered is not None and registered[0] is row

    try:
        with lease_a.snapshot_barrier() as cut_a:
            row_a = SimpleNamespace(
                _target_profile_lease=lease_a,
                _target_snapshot_cut=cut_a,
            )
            paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                row_a,
                {"profile": "a"},
            )

            with lease_b.snapshot_barrier() as cut_b:
                row_b = None
                for index in range(257):
                    row_b = SimpleNamespace(
                        _target_profile_lease=lease_b,
                        _target_snapshot_cut=cut_b,
                    )
                    paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                        row_b,
                        {"profile": "b", "index": index},
                    )
                assert row_b is not None
                assert _contains_row(row_a) is True
                assert _contains_row(row_b) is True
                lease_a.assert_snapshot_cut(cut_a)
                lease_b.assert_snapshot_cut(cut_b)

            with pytest.raises(ProfileLeaseError):
                lease_b.assert_snapshot_cut(cut_b)

            with lease_b.snapshot_barrier() as next_cut_b:
                next_row_b = SimpleNamespace(
                    _target_profile_lease=lease_b,
                    _target_snapshot_cut=next_cut_b,
                )
                paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                    next_row_b,
                    {"profile": "b-next"},
                )
                assert _contains_row(row_b) is False
                assert _contains_row(row_a) is True
                lease_a.assert_snapshot_cut(cut_a)

        with pytest.raises(ProfileLeaseError):
            lease_a.assert_snapshot_cut(cut_a)

        with lease_a.snapshot_barrier() as next_cut_a:
            next_row_a = SimpleNamespace(
                _target_profile_lease=lease_a,
                _target_snapshot_cut=next_cut_a,
            )
            paper_scheduler_module._register_profile_backup_scheduler_successor_row(
                next_row_a,
                {"profile": "a-next"},
            )
            assert _contains_row(row_a) is False
            assert _contains_row(next_row_a) is True
            lease_a.assert_snapshot_cut(next_cut_a)
    finally:
        lease_b.close()
        lease_a.close()
        with paper_scheduler_module._PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK:
            rows.clear()
            rows.update(rows_before)
