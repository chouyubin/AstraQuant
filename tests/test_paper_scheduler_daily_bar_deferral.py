"""A daily slot whose research-day RAW bar is not acquired yet defers, not dies.

The daily slice needs exactly one complete RAW bar for the research input day:
the valuation bridge asks snapshots.py:390-394 for raw_bar, whose contract is
unique-or-LookupError, so a bar that the background collector has not landed yet
refuses the whole slice (data/paper_daily_decision_valuation.py:248) with
DAILY_DECISION_RAW_BAR_UNAVAILABLE.  That refusal is correct and stays a hard
error everywhere else; here it must only defer the slot, because the profile's
own collector acquires the bar on its own bounded cycle and one early scheduled
slot must not erase a whole trading day of scheduled research -- including a
non-session research day, where the declared calendar includes the current day.

These tests pin the split: only that exact code defers, it reuses the existing
WAITING_MARKET_DATA skip reason instead of adding a word to the closed reason
set, it keeps its own diagnostic key, and every neighbouring valuation or source
refusal -- a window error, a revoked-rights refusal, a near-miss spelling --
stays a terminal FAILED record with no new status word or record schema.
"""

from __future__ import annotations

import pytest

from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime import ApplicationRuntimeError
from test_paper_scheduler import _clock, _manifest, _new


# The scheduler's own closed set (src/aq_next/paper_scheduler.py:521-525).  A
# deferred cycle may only reuse these, so the constant is repeated here on
# purpose: widening it must break this test rather than pass silently.
SKIPPED_REASONS = frozenset({
    "OUTPUT_BUDGET_TOO_SMALL", "WAITING_MARKET_DATA", "OUTSIDE_SESSION",
    "NO_FRESH_VALID_AUTHORIZED_QUOTES", "ACCOUNT_SCOPE_MISMATCH",
    "NO_RISK_OR_CANDIDATE", "DIRECTORY_INCOMPLETE",
})
# Terminal words the persisted task record accepts (paper_scheduler.py:2565).
TASK_STATUSES = frozenset({
    "RUNNING", "SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS",
})
BAR_CODE = "DAILY_DECISION_RAW_BAR_UNAVAILABLE"
# The rest of the valuation bridge's own refusal family: waiting does not repair
# any of them, so the daily-bar deferral must not capture a single one
# (data/paper_daily_decision_valuation.py:243-261).
TERMINAL_VALUATION_CODES = (
    "DAILY_DECISION_WINDOW_INVALID",
    "DAILY_DECISION_SOURCE_EVIDENCE_INVALID",
    "DAILY_DECISION_SOURCE_FUTURE",
    "DAILY_DECISION_SNAPSHOT_INVALID",
)
# The three neighbouring deferral families keep their own diagnostic keys.
CLOCK_CODE = "PAPER_TRUSTED_CLOCK_STALE"
RIGHTS_CODE = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
BUSY_CODE = "PAPER_DAILY_ACQUISITION_BUSY"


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


def test_missing_research_day_raw_bar_defers_slot_and_next_slot_still_runs(tmp_path):
    """The real refusal path: a not-yet-acquired bar defers, it does not kill."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise PaperMarketDataError(
                BAR_CODE,
                "fresh RAW valuation marks are unavailable for the research day",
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
        # word for a bar the collector fills by itself.
        assert outcome["skip_reason"] == "WAITING_MARKET_DATA"
        scope = outcome["research_scope"]
        # The bar code survives as a diagnostic inside the open scope, under its
        # own key: neither a clock gap, a rights refusal nor a lock race.
        assert scope["daily_bar_deferral_code"] == BAR_CODE
        assert "clock_deferral_code" not in scope
        assert "source_rights_deferral_code" not in scope
        assert "collector_deferral_code" not in scope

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
        assert durable_scope["scope_status"] == "WAITING"
        assert durable_scope["daily_bar_deferral_code"] == BAR_CODE
        assert "clock_deferral_code" not in durable_scope
        assert "source_rights_deferral_code" not in durable_scope
        # A deferral is never a terminal failure, in either record.
        assert reopened_status["last_task"]["status"] != "FAILED"
        anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
        assert "fresh RAW valuation marks" not in anchor

        # The next scheduled slot still runs: an early slot costs one slot, not
        # the trading day.  This is the whole point of the deferral.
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


def test_application_runtime_error_with_the_bar_code_also_defers(tmp_path):
    """The runtime wraps the refusal: DAILY_DECISION_RAW_BAR_UNAVAILABLE still defers."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise ApplicationRuntimeError(
                BAR_CODE, "fresh RAW valuation marks are unavailable"
            )
        return {"research": "HOLD", "task_key": task.task_key}

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        deferred = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert deferred["status"] == "SKIPPED"
        outcome = deferred["outcome"]
        _assert_closed_skip_shape(outcome)
        assert outcome["skip_reason"] == "WAITING_MARKET_DATA"
        assert outcome["research_scope"]["daily_bar_deferral_code"] == BAR_CODE
        # The scheduler's terminal wrapper is not used for a self-healing code.
        assert "code" not in outcome
        status = scheduler.status()
        assert status["last_task"]["status"] == "SKIPPED"
        # And the slot is not terminal: the next scheduled slot runs.
        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_error_with_the_bar_code_defers_through_the_same_split(tmp_path):
    """A PaperSchedulerError carrying the bar code takes the deferral branch too."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise PaperSchedulerError(BAR_CODE)
        return {"research": "HOLD", "task_key": task.task_key}

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SKIPPED"
        _assert_closed_skip_shape(result["outcome"])
        assert result["outcome"]["skip_reason"] == "WAITING_MARKET_DATA"
        scope = result["outcome"]["research_scope"]
        assert scope["scope_status"] == "WAITING"
        assert scope["daily_bar_deferral_code"] == BAR_CODE
        # Not wrapped as a scheduler-vocabulary failure.
        assert "runner_reason" not in result["outcome"]
        assert scheduler.status()["last_task"]["status"] == "SKIPPED"
        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("code", TERMINAL_VALUATION_CODES)
def test_other_valuation_refusals_stay_terminal(tmp_path, code):
    """Only a missing bar self-heals; window, evidence and future defects do not."""
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperMarketDataError(code, "hard valuation refusal")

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


@pytest.mark.parametrize("code", [
    # Neighbouring families are not absorbed by the daily-bar set.
    "PAPER_DAILY_SOURCE_RIGHTS_REVOKED",
    "DAILY_DECISION_RAW_BAR_UNAVAILABLE_FOR_EVER",
    "DAILY_DECISION_RAW_BAR_MISSING",
])
def test_neighbouring_non_deferral_codes_still_fail(tmp_path, code):
    """The family stays narrow: a lookalike code is a terminal failure."""
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperSchedulerError(code)

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert result["outcome"]["runner_reason"] == code
        assert "research_scope" not in result["outcome"]
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("code, expected_key", [
    (BAR_CODE, "daily_bar_deferral_code"),
    (CLOCK_CODE, "clock_deferral_code"),
    (RIGHTS_CODE, "source_rights_deferral_code"),
    (BUSY_CODE, "collector_deferral_code"),
])
def test_each_deferral_family_keeps_its_own_diagnostic_key(tmp_path, code, expected_key):
    """Four families share the waiting reason but never share a diagnostic key."""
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
        for other in {"daily_bar_deferral_code", "clock_deferral_code",
                      "source_rights_deferral_code", "collector_deferral_code"} - {expected_key}:
            assert other not in scope
        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


def test_deferred_daily_bar_slot_does_not_retrigger_inside_its_window(tmp_path):
    """The deferred slot is spent, not queued: one record, one callback."""
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperMarketDataError(BAR_CODE, "bar not landed yet")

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
        assert status["last_task"]["status"] != "FAILED"
        assert status["plan_state"] == "ACTIVE"
        assert status["next_run_at"].endswith("09:10:00+08:00")
        deferred_scope = status["last_task"]["outcome"]["research_scope"]
        assert deferred_scope["daily_bar_deferral_code"] == BAR_CODE
    finally:
        scheduler.close()
        lease.close()
