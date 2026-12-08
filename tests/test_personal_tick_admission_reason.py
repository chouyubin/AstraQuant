"""Focused tick diagnostics on inert, in-memory owners; no provider or worker."""

from collections import Counter
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from threading import Event, RLock
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication, _AutomaticPermitGate
from aq_next.paper_runtime_resources import PaperRuntimeResourceError, PaperRuntimeResources
from aq_next.paper_scheduler import BoundedClock
from aq_next.runtime import ApplicationRuntimeError
from aq_next.runtime_activity import RuntimeActivity


_GLOBAL_REASONS = ["MODEL_CAPABILITY_NOT_READY", "REAL_DATA_NOT_READY", "TRUSTED_CLOCK_NOT_READY"]


@pytest.fixture
def case():
    app = PaperApplication.__new__(PaperApplication)
    app._lock = RLock()
    app._profile_lease = None  # the original bare-App component seam
    app._closed = app._closing = app._close_research_quiesced = False
    app._scheduler_thread = None
    app._active_research_dispatches = 0
    app._research_dispatch_idle = Event()
    app._research_dispatch_idle.set()
    app._activity = RuntimeActivity()
    app._intervention_gate = _AutomaticPermitGate()
    app._spec = SimpleNamespace(
        account_id="CONTROLLED-personal", account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
        policy=object(), schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    resources = PaperRuntimeResources.__new__(PaperRuntimeResources)
    resources.personal_research_policy_assert_current = lambda: None
    app._runtime_qualification_resources = resources

    book = {"account_id": app._spec.account_id, "version": 2, "new_enabled": True,
            "hard_lock": False, "timing_pending": False, "orders": {}, "lots": []}
    desk = {"plan_state": "ACTIVE", "process_state": "RUNNING", "last_task_key": None}
    projected = {"status": "NOT_READY", "reasons": list(_GLOBAL_REASONS)}
    at = datetime(2026, 10, 3, 2, tzinfo=timezone.utc)
    clock = BoundedClock(at, at + timedelta(seconds=1), "CONTROLLED-CLOCK", trusted=True)
    harness = SimpleNamespace(app=app, resources=resources, clock=clock, calls=Counter(), book=book, desk=desk,
                              projected=projected, report={"status": "ADMISSIBLE", "reason_codes": []},
                              error=None, emergency=False, before_status=lambda: None)

    def snapshot():
        harness.calls["read_book"] += 1
        return deepcopy(book)

    def emergency():
        if harness.emergency:
            raise ApplicationRuntimeError("PAPER_EMERGENCY_STOP_ACTIVE", "controlled-private-latch-detail")

    def status():
        harness.calls["status"] += 1
        harness.before_status()
        return projected

    def inspect(*, application, profile_lease, execution_policy):
        harness.calls["inspect"] += 1
        assert application is app and profile_lease is None and execution_policy is app._spec.policy
        if harness.error is not None:
            raise harness.error
        return harness.report

    check = app._assert_personal_research_admission

    def count_original_check():
        harness.calls["personal_guard"] += 1
        return check()

    def schedule_tick(supplied):
        harness.calls["scheduler_tick"] += 1
        assert supplied is clock and app._intervention_gate.current_permit() is not None
        return {"status": "SKIPPED_NON_TRADING_DAY", "task_key": None}

    resources.inspect_personal_research_admission = inspect
    app._assert_personal_research_admission = count_original_check
    app._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=snapshot), _assert_emergency_stop_clear=emergency,
                                   assert_restore_marker_absent=lambda: None)
    app._scheduler = SimpleNamespace(status=lambda: dict(desk), tick=schedule_tick)
    app.status = status
    app._prepare_host_recovery = lambda: {"validated": True}
    app._host_recovery_pending = lambda: False
    app._continue_committed_team_recovery = lambda: None
    app._observe_worker_research_scope = lambda _: False
    app._replay_limited_analysis_allowed = lambda _: False
    app._run_limited_analysis_if_due = lambda *_: None
    app._run_news_followup_if_due = lambda *_: None
    return harness


def _refused(case, reasons):
    before = deepcopy(case.book), dict(case.desk), deepcopy(case.projected)
    assert case.app.tick(case.clock) == {"status": "NOT_READY", "reasons": reasons, "task_key": None}
    assert (case.book, case.desk, case.projected) == before
    assert case.calls["scheduler_tick"] == 0
    assert case.app._active_research_dispatches == 0 and case.app._research_dispatch_idle.is_set()
    assert not case.app._intervention_gate.has_active_runs()


def test_fresh_tick_reports_only_its_refusal_then_admitted_tick_keeps_scheduler(case):
    for count, reason in enumerate(("PAPER_TRUSTED_CLOCK_REALIGNING", "PERSONAL_RESEARCH_POLICY_REVOKED"), 1):
        case.report = {"status": "NOT_READY", "reason_codes": [reason]}
        _refused(case, [reason])
        receipt = case.app._activity.snapshot()["last_completed"]
        assert (receipt["operation"], receipt["status"], receipt["error"]) == ("SCHEDULER_TICK", "NOT_READY", reason)
        assert case.calls["personal_guard"] == case.calls["inspect"] == case.calls["status"] == count

    case.report = {"status": "ADMISSIBLE", "reason_codes": []}
    assert case.app.tick(case.clock) == {"status": "SKIPPED_NON_TRADING_DAY", "task_key": None}
    assert case.app._activity.snapshot()["last_completed"]["error"] is None
    assert case.calls["personal_guard"] == case.calls["inspect"] == case.calls["status"] == 3
    assert case.calls["scheduler_tick"] == 1 and not case.app._intervention_gate.has_active_runs()


def test_pending_intervention_keeps_original_block_before_resource_read(case):
    with case.app._intervention_gate.intervention("controlled-resume", "RESUME", {}):
        _refused(case, ["PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"])
    assert case.calls["personal_guard"] == 1 and case.calls["inspect"] == 0


def test_close_latch_between_status_and_recheck_keeps_original_owner_refusal(case):
    case.before_status = lambda: setattr(case.app, "_closing", True)
    _refused(case, ["PERSONAL_RESEARCH_OWNER_INVALID"])
    assert case.calls["personal_guard"] == 1 and case.calls["inspect"] == 0


def test_emergency_refusal_keeps_code_without_original_private_detail(case):
    case.emergency = True
    _refused(case, ["PAPER_EMERGENCY_STOP_ACTIVE"])
    assert case.calls["personal_guard"] == 1 and case.calls["inspect"] == 0


def test_source_in_flight_emergency_result_and_guard_count_are_unchanged(case):
    case.app._source_refresh_running = True
    case.emergency = True
    assert case.app.tick(case.clock) == {"status": "SKIPPED_EMERGENCY_STOP", "task_key": None}
    assert case.calls["personal_guard"] == case.calls["inspect"] == case.calls["scheduler_tick"] == 0


def test_direct_clock_owner_exception_preserves_only_its_stable_code(case):
    case.error = PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_REFRESHING", "controlled-private-sample-detail")
    _refused(case, ["PAPER_TRUSTED_CLOCK_REFRESHING"])
    assert case.calls["personal_guard"] == case.calls["inspect"] == 1


class _UnhashableExceptionType(type):
    __hash__ = None


class _ForeignFailure(RuntimeError, metaclass=_UnhashableExceptionType):
    @property
    def code(self):
        raise AssertionError("foreign exception code must not be read")


@pytest.mark.parametrize("error", [
    RuntimeError("controlled-private-provider-response"),
    PaperRuntimeResourceError("UNRECOGNIZED_UPPERCASE_PROVIDER_CODE", "controlled-private-detail"),
    _ForeignFailure("controlled-private-detail"),
])
def test_unknown_error_diagnostic_is_only_generic_personal_code(case, error):
    case.error = error
    _refused(case, ["PERSONAL_RESEARCH_NOT_ADMISSIBLE"])
    assert case.calls["personal_guard"] == case.calls["inspect"] == 1


@pytest.mark.parametrize("next_schema,personal_source", [("AQN-PAPER-ACCOUNT-CONFIG/6", True),
                                                        ("AQN-PAPER-ACCOUNT-CONFIG/7", False)])
def test_new_nonpersonal_account_keeps_its_global_reasons_without_cached_personal_error(case, next_schema, personal_source):
    case.report = {"status": "NOT_READY", "reason_codes": ["PERSONAL_RESEARCH_POLICY_UNAVAILABLE"]}
    _refused(case, ["PERSONAL_RESEARCH_POLICY_UNAVAILABLE"])
    case.app._spec.account_id = case.book["account_id"] = "CONTROLLED-successor"
    case.app._spec.account_configuration_schema = next_schema
    if not personal_source:
        case.resources.personal_research_policy_assert_current = None
    _refused(case, _GLOBAL_REASONS)
    assert case.calls["personal_guard"] == case.calls["inspect"] == 1


def test_bool_wrapper_still_rechecks_without_publishing_diagnostics(case):
    assert case.app._personal_research_request_allowed() is True
    case.report = {"status": "NOT_READY", "reason_codes": ["PERSONAL_RESEARCH_POLICY_REVOKED"]}
    assert case.app._personal_research_request_allowed() is False
    assert case.calls["personal_guard"] == case.calls["inspect"] == 2
    assert case.projected["reasons"] == _GLOBAL_REASONS and case.calls["scheduler_tick"] == 0

def test_advisory_wait_does_not_preempt_due_personal_research(case, tmp_path):
    from dataclasses import replace

    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.profile_lease import ProfileLease
    from test_paper_scheduler import _clock, _manifest

    case.book["new_enabled"] = False
    case.app._run_limited_analysis_if_due = lambda *_: {
        "status": "LIMITED_ANALYSIS_WAITING", "task_key": None,
    }
    profile = tmp_path / "schedule"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    manifest = replace(
        _manifest(), trading_days=("2026-11-30", "2026-12-01"),
        run_times=("16:00:00",), window_start="15:59:00",
        window_end="16:05:00", freeze_time="16:10:00",
    )
    calls = []

    def research(task):
        calls.append(task.task_key)
        assert case.app._intervention_gate.current_permit() is not None
        return {"research": "HOLD", "task_key": task.task_key}

    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, manifest=manifest,
        command_key="advisory-priority-daily", runner=research,
    )
    case.app._scheduler = scheduler
    try:
        before = deepcopy(case.book)
        assert case.app.tick(_clock("2026-11-30T15:59:30"))["status"] == "LIMITED_ANALYSIS_WAITING"
        first_key = scheduler.status()["next_task_key"]
        result = case.app.tick(_clock("2026-11-30T16:00:01"))
        assert result["task_key"] == first_key
        assert calls == [first_key]
        assert scheduler.status()["last_task"]["task_key"] == first_key
        assert case.app.tick(_clock("2026-11-30T16:00:02"))["status"] == "LIMITED_ANALYSIS_WAITING"
        assert calls == [first_key] and case.book == before
    finally:
        scheduler.close()
        lease.close()


def test_refused_daily_slot_advances_after_admission_and_survives_reopen(case, tmp_path):
    from dataclasses import replace
    import os
    from pathlib import Path
    import subprocess
    import sys

    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.profile_lease import ProfileLease
    from test_paper_scheduler import _clock, _manifest

    profile = tmp_path / "schedule"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    manifest = replace(_manifest(), trading_days=("2026-11-30", "2026-12-01"),
                       run_times=("16:00:00",), window_start="15:59:00",
                       window_end="16:05:00", freeze_time="16:10:00")
    calls = []

    def research(task):
        calls.append(task.task_key)
        return {"research": "HOLD", "task_key": task.task_key}

    scheduler = PaperScheduler.create(profile, profile_lease=lease, manifest=manifest,
                                      command_key="daily", runner=research)
    case.app._scheduler = scheduler
    before = deepcopy(case.book)
    try:
        case.report = {"status": "NOT_READY", "reason_codes": ["PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"]}
        assert case.app.tick(_clock("2026-11-30T16:00:01"))["status"] == "NOT_READY"
        assert scheduler.status()["next_run_at"] == "2026-11-30T16:00:00+08:00"
        case.report = {"status": "ADMISSIBLE", "reason_codes": []}
        assert case.app.tick(_clock("2026-11-30T16:05:01"))["status"] == "SKIPPED_OUTSIDE_WINDOW"
        next_slot = "2026-12-01T16:00:00+08:00"
        assert scheduler.status()["next_run_at"] == next_slot
        assert calls == []
        scheduler.close()
        lease.close()
        read_in_new_process = """
import sys
from pathlib import Path
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_scheduler import PaperScheduler
profile = Path(sys.argv[1])
lease = ProfileLease.acquire(profile)
scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _: {})
try:
    print(scheduler.status()['next_run_at'])
finally:
    scheduler.close()
    lease.close()
"""
        env = dict(os.environ, PYTHONPATH=str(Path(__file__).resolve().parents[1] / "src"))
        cold = subprocess.run([sys.executable, "-c", read_in_new_process, str(profile)],
                              env=env, capture_output=True, text=True, check=True, timeout=30)
        assert cold.stdout.strip() == next_slot
        lease = ProfileLease.acquire(profile)
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=research)
        case.app._scheduler = scheduler
        result = case.app.tick(_clock("2026-12-01T16:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert case.app.tick(_clock("2026-12-01T16:00:02"))["status"] == "NO_DUE_TASK"
        assert calls == [result["task_key"]]
        assert case.book == before
    finally:
        scheduler.close()
        lease.close()
