"""A daily slot that loses the collector's lock race defers instead of dying.

The background source-refresh collector holds the per-owner analysis-snapshot
lock for its whole acquisition pass (data/paper_market_data.py:5217
refresh_analysis_snapshot, released only in its finally around :5292-5293), and
one measured pass ran 207 seconds.  The daily slice therefore refuses with
PAPER_DAILY_ACQUISITION_BUSY after a bounded 5-second wait
(data/paper_daily_acquisition.py:642, _ANALYSIS_LOCK_WAIT_SECONDS).  That
refusal is correct and stays a hard error in the acquisition layer; from the
scheduler's vantage point it is self-healing, because the collector finishes on
its own bounded cycle and the next scheduled slot takes the lock normally.

These tests pin that split: only the contention code defers, it reuses the
existing WAITING_MARKET_DATA skip reason instead of adding a new word to the
closed reason set, and every other refusal from the same acquisition family
stays a terminal FAILED record with no new status word, record schema or
diagnostic key entering the persisted format.
"""

from __future__ import annotations

import pytest

from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_scheduler import _clock, _manifest, _new


# The scheduler's own closed set (src/aq_next/paper_scheduler.py:493-504).  A
# deferred cycle may only reuse these, so the constant is repeated here on
# purpose: widening it must break this test rather than pass silently.
SKIPPED_REASONS = frozenset({
    "OUTPUT_BUDGET_TOO_SMALL", "WAITING_MARKET_DATA", "OUTSIDE_SESSION",
    "NO_FRESH_VALID_AUTHORIZED_QUOTES", "ACCOUNT_SCOPE_MISMATCH",
    "NO_RISK_OR_CANDIDATE", "DIRECTORY_INCOMPLETE",
})
# Terminal words the persisted task record accepts (paper_scheduler.py:2538).
TASK_STATUSES = frozenset({
    "RUNNING", "SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS",
})
BUSY_CODE = "PAPER_DAILY_ACQUISITION_BUSY"
# The rest of the acquisition layer's own refusal family.  Each one is a real
# defect that will not heal by waiting, so the collector deferral must not
# capture any of them (data/paper_daily_acquisition.py:642-700).
TERMINAL_ACQUISITION_CODES = (
    "PAPER_DAILY_ACQUISITION_HOST_INVALID",
    "PAPER_DAILY_ACQUISITION_TRUSTED_CLOCK_REQUIRED",
    "PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED",
    "PAPER_DAILY_ACQUISITION_CLOCK_INVALID",
    "PAPER_DAILY_ACQUISITION_RANGE_INVALID",
)
# The two neighbouring deferral families keep their own diagnostic keys.
CLOCK_CODE = "PAPER_TRUSTED_CLOCK_STALE"
RIGHTS_CODE = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"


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


def test_collector_busy_defers_slot_and_next_slot_still_runs(tmp_path):
    """The real runtime exception type: a lost lock race defers, it does not kill."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise PaperMarketDataError(
                BUSY_CODE,
                "collector holds the analysis snapshot: http://provider.invalid "
                "must not leak",
            )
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
        # The waiting reason is the pre-existing one: the closed set gains no
        # word for a contention the collector resolves by itself.
        assert outcome["skip_reason"] == "WAITING_MARKET_DATA"
        scope = outcome["research_scope"]
        # The contention code survives as a diagnostic inside the open scope,
        # under its own key: neither a clock gap nor a rights refusal.
        assert scope["collector_deferral_code"] == BUSY_CODE
        assert "clock_deferral_code" not in scope
        assert "source_rights_deferral_code" not in scope

        status = scheduler.status()
        assert status["plan_state"] == "ACTIVE"
        assert status["last_task"]["status"] == "SKIPPED"
        assert status["next_run_at"].endswith("09:10:00+08:00")
        scheduler.close()

        # The verified replay path accepts the deferred record, so the durable
        # form is inside the schema the reader validates.
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        reopened_status = reopened.status()
        assert reopened_status["last_task"]["status"] == "SKIPPED"
        durable_outcome = reopened_status["last_task"]["outcome"]
        assert durable_outcome["skip_reason"] == "WAITING_MARKET_DATA"
        durable_scope = durable_outcome["research_scope"]
        assert durable_scope["collector_deferral_code"] == BUSY_CODE
        assert "clock_deferral_code" not in durable_scope
        assert "source_rights_deferral_code" not in durable_scope
        anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
        assert "provider.invalid" not in anchor
        assert "must not leak" not in anchor

        # The next scheduled slot still runs: one racing collector pass costs
        # one slot, not the trading day.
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


@pytest.mark.parametrize("code", TERMINAL_ACQUISITION_CODES)
def test_other_acquisition_refusals_stay_terminal(tmp_path, code):
    """Only contention self-heals; host, clock, context and range defects do not."""
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperMarketDataError(code, "hard acquisition refusal")

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_RUNNER_FAILED"
        assert result["outcome"]["runner_reason"] == code
        # A terminal failure keeps no deferral diagnostic at all.
        assert "research_scope" not in result["outcome"]
        # The failed slot is never replayed; only the next scheduled slot runs.
        assert scheduler.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("code, expected_key", [
    (BUSY_CODE, "collector_deferral_code"),
    (CLOCK_CODE, "clock_deferral_code"),
    (RIGHTS_CODE, "source_rights_deferral_code"),
])
def test_each_deferral_family_keeps_its_own_diagnostic_key(tmp_path, code, expected_key):
    """Three families share the waiting reason but never share a diagnostic key."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise PaperSchedulerError(code)
        return {"research": "HOLD", "task_key": task.task_key}

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SKIPPED"
        _assert_closed_skip_shape(result["outcome"])
        assert result["outcome"]["skip_reason"] == "WAITING_MARKET_DATA"
        scope = result["outcome"]["research_scope"]
        assert scope[expected_key] == code
        for other in {"collector_deferral_code", "clock_deferral_code",
                      "source_rights_deferral_code"} - {expected_key}:
            assert other not in scope
        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("make_exc, expected_reason", [
    (lambda: RuntimeError("boom"), "RuntimeError"),
    (lambda: _coded("PAPER_APPLICATION_NOT_READY")("not ready"), "PAPER_APPLICATION_NOT_READY"),
    # A near-miss on the contention code is not contention: the set is exact.
    (lambda: PaperMarketDataError("PAPER_DAILY_ACQUISITION_BUSY_TIMEOUT", "busy-ish"),
     "PAPER_DAILY_ACQUISITION_BUSY_TIMEOUT"),
    (lambda: PaperMarketDataError("PAPER_DAILY_ACQUISITION_NOT_BUSY", "not busy"),
     "PAPER_DAILY_ACQUISITION_NOT_BUSY"),
])
def test_unrelated_failure_still_stays_terminal(tmp_path, make_exc, expected_reason):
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
        assert "research_scope" not in result["outcome"]
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


def test_deferred_collector_slot_does_not_retrigger_inside_its_window(tmp_path):
    """A deferred slot is spent, not queued: no replay and no second callback."""
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperMarketDataError(BUSY_CODE, "collector still holds the lock")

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
        assert len(status["last_task"]["outcome"]["research_scope"]) >= 1
    finally:
        scheduler.close()
        lease.close()
