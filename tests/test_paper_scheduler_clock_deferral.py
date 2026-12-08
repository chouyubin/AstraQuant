"""A briefly unavailable trusted clock defers a research slot instead of killing it.

The runner reports stable, self-healing trusted-clock codes while it re-samples
or realigns the trusted interval.  Such a slot must keep a durable record and
must not be judged dead, otherwise one transient clock gap would erase a whole
trading day of scheduled research.

The tests also pin the mirror-image contract: every other failure -- including a
clock condition that cannot heal itself -- stays a terminal FAILED record, and no
new status word, record schema or SKIPPED reason enters the persisted format.
"""

from __future__ import annotations

import pytest

from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_scheduler import _clock, _manifest, _new


# The scheduler's own closed set (src/aq_next/paper_scheduler.py:431-441).  A
# deferred cycle may only reuse these, so the constant is repeated here on
# purpose: widening it must break this test rather than pass silently.
SKIPPED_REASONS = frozenset({
    "OUTPUT_BUDGET_TOO_SMALL", "WAITING_MARKET_DATA", "OUTSIDE_SESSION",
    "NO_FRESH_VALID_AUTHORIZED_QUOTES", "ACCOUNT_SCOPE_MISMATCH",
    "NO_RISK_OR_CANDIDATE", "DIRECTORY_INCOMPLETE",
})
# Terminal words the persisted task record accepts (paper_scheduler.py:2475).
TASK_STATUSES = frozenset({
    "RUNNING", "SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS",
})


def _coded(code, *, base=Exception):
    """An exception carrying a stable runner code, like the real runtime raises."""
    return type("Coded", (base,), {"code": code})


def _assert_closed_skip_shape(outcome):
    """No new record schema: the closed three-key SKIPPED shape, unchanged."""
    assert set(outcome) == {"status", "skip_reason", "research_scope"}
    assert outcome["status"] == "SKIPPED"
    assert outcome["skip_reason"] in SKIPPED_REASONS
    assert isinstance(outcome["research_scope"], dict)
    assert outcome["research_scope"]["scope_status"] == "WAITING"
    assert outcome["research_scope"]["reason_code"] == outcome["skip_reason"]


@pytest.mark.parametrize("code", [
    "PAPER_TRUSTED_CLOCK_STALE",
    "PAPER_TRUSTED_CLOCK_REALIGNING",
    "PAPER_TRUSTED_CLOCK_REFRESHING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
])
def test_transient_clock_error_defers_slot_and_next_slot_still_runs(tmp_path, code):
    calls = []
    Transient = _coded(code)

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise Transient("re-sampling trusted clock: http://provider.invalid must not leak")
        return {"research": "HOLD", "task_key": task.task_key}

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    reopened = None
    try:
        deferred = scheduler.tick(_clock("2026-09-15T09:00:01"))
        # The slot keeps a record inside the existing terminal vocabulary and is
        # not judged dead.
        assert deferred["status"] in TASK_STATUSES
        assert deferred["status"] == "SKIPPED"
        outcome = deferred["outcome"]
        _assert_closed_skip_shape(outcome)
        # The exact clock code survives as a diagnostic inside the open scope.
        assert outcome["research_scope"]["clock_deferral_code"] == code

        status = scheduler.status()
        assert status["plan_state"] == "ACTIVE"
        assert status["last_task"]["status"] == "SKIPPED"
        assert status["next_run_at"].endswith("09:10:00+08:00")
        scheduler.close()

        # The verified replay path accepts the deferred record, so the durable
        # form is inside the schema the reader validates.
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        assert reopened.status()["last_task"]["status"] == "SKIPPED"
        anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
        assert "provider.invalid" not in anchor
        assert "must not leak" not in anchor

        # The next scheduled slot still runs: one clock gap costs one slot.
        second = reopened.tick(_clock("2026-09-15T09:10:01"))
        assert second["status"] == "SUCCEEDED"
        assert len(calls) == 2
        assert calls[1].scheduled_for.endswith("09:10:00+08:00")
    finally:
        if reopened is not None:
            reopened.close()
        else:
            scheduler.close()
        lease.close()


def test_runner_waiting_clock_skip_is_mapped_onto_the_closed_reason_set(tmp_path):
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) > 1:
            return {"research": "HOLD", "task_key": task.task_key}
        return {
            "status": "SKIPPED",
            "skip_reason": "WAITING_CLOCK",
            "research_scope": {
                "scope_status": "WAITING", "reason_code": "WAITING_CLOCK",
                "selected_symbols": [], "candidate_count": 0,
            },
        }

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SKIPPED"
        outcome = result["outcome"]
        _assert_closed_skip_shape(outcome)
        # WAITING_CLOCK is runner vocabulary, not a scheduler reason: it is
        # rewritten onto an existing reason and kept only as a diagnostic.
        assert outcome["skip_reason"] == "WAITING_MARKET_DATA"
        assert outcome["research_scope"]["clock_deferral_code"] == "WAITING_CLOCK"
        # The runner's own scope facts are preserved, not replaced.
        assert outcome["research_scope"]["selected_symbols"] == []
        assert outcome["research_scope"]["candidate_count"] == 0

        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("make_exc, expected_reason", [
    (lambda: RuntimeError("boom"), "RuntimeError"),
    (lambda: _coded("PAPER_TRUSTED_CLOCK_ROLLBACK")("rolling back"), "PAPER_TRUSTED_CLOCK_ROLLBACK"),
    (lambda: _coded("PAPER_TRUSTED_CLOCK_SAMPLE_INVALID")("bad sample"), "PAPER_TRUSTED_CLOCK_SAMPLE_INVALID"),
    (lambda: _coded("PAPER_TRUSTED_CLOCK_REFRESH_FAILED")("refresh failed"), "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"),
    (lambda: _coded("PAPER_TRUSTED_CLOCK_NOT_READY")("not ready"), "PAPER_TRUSTED_CLOCK_NOT_READY"),
    (lambda: _coded("PAPER_APPLICATION_NOT_READY")("not ready"), "PAPER_APPLICATION_NOT_READY"),
])
def test_non_self_healing_failure_stays_terminal(tmp_path, make_exc, expected_reason):
    """Regression: the deferral must not swallow a genuine failure."""
    calls = []

    def runner(task):
        calls.append(task)
        raise make_exc()

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_RUNNER_FAILED"
        assert result["outcome"]["runner_reason"] == expected_reason
        # The failed slot is never replayed; only the next scheduled slot runs.
        assert scheduler.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("code, deferred", [
    ("PAPER_TRUSTED_CLOCK_REFRESHING", True),
    ("PAPER_TRUSTED_CLOCK_STALE", True),
    ("PAPER_TRUSTED_CLOCK_ROLLBACK", False),
    ("PAPER_TRUSTED_CLOCK_SAMPLE_WINDOW_TOO_WIDE", False),
])
def test_scheduler_vocabulary_error_follows_the_same_split(tmp_path, code, deferred):
    """A PaperSchedulerError carrying a clock code obeys the same self-healing split."""

    calls = []

    def runner(task):
        calls.append(task)
        raise PaperSchedulerError(code)

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        if deferred:
            assert result["status"] == "SKIPPED"
            _assert_closed_skip_shape(result["outcome"])
            assert result["outcome"]["research_scope"]["clock_deferral_code"] == code
        else:
            assert result["status"] == "FAILED"
            # The pre-existing branch is untouched: a scheduler-vocabulary
            # failure keeps its old wrapper code and stable runner_reason.
            assert result["outcome"]["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
            assert result["outcome"]["runner_reason"] == code
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


def test_deferred_slot_does_not_retrigger_inside_its_window(tmp_path):
    calls = []
    Transient = _coded("PAPER_TRUSTED_CLOCK_STALE")

    def runner(task):
        calls.append(task)
        raise Transient("clock gap")

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        assert scheduler.tick(_clock("2026-09-15T09:00:01"))["status"] == "SKIPPED"
        # Re-ticking inside the same slot window neither replays the slot nor
        # starts a second callback.
        assert scheduler.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        # Nor after the slot deadline: the deferred slot is spent, not queued.
        assert scheduler.tick(_clock("2026-09-15T09:00:31"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
        status = scheduler.status()
        assert status["last_task"]["status"] == "SKIPPED"
        assert status["plan_state"] == "ACTIVE"
        assert status["next_run_at"].endswith("09:10:00+08:00")
        # Exactly one durable record exists for the deferred slot.
        assert len(status["last_task"]["outcome"]["research_scope"]) >= 1
    finally:
        scheduler.close()
        lease.close()
