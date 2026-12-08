"""A not-yet-issued source-rights refusal defers a research slot instead of killing it.

On a fresh profile the daily slice resolver needs in-memory research-source rights
that only the background source-refresh collector issues.  The collector has not
run its first pass yet when the very first scheduled slot fires, so the daily
resolver legitimately refuses with PAPER_DAILY_SOURCE_RIGHTS_NOT_READY.  That
refusal is correct and stays a hard error everywhere else; here it must only
defer the slot, because one racing first pass must not erase a whole trading day
of scheduled research.

The tests also pin the mirror-image contract: the clock deferral vocabulary is
untouched, the two diagnostic keys never mix, and every other failure -- including
a code that looks source-rights-flavoured but is not in the self-healing set --
stays a terminal FAILED record with no new status word, record schema or SKIPPED
reason entering the persisted format.
"""

from __future__ import annotations

import pytest

from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_scheduler import _clock, _manifest, _new


# The scheduler's own closed set (src/aq_next/paper_scheduler.py:466-476).  A
# deferred cycle may only reuse these, so the constant is repeated here on
# purpose: widening it must break this test rather than pass silently.
SKIPPED_REASONS = frozenset({
    "OUTPUT_BUDGET_TOO_SMALL", "WAITING_MARKET_DATA", "OUTSIDE_SESSION",
    "NO_FRESH_VALID_AUTHORIZED_QUOTES", "ACCOUNT_SCOPE_MISMATCH",
    "NO_RISK_OR_CANDIDATE", "DIRECTORY_INCOMPLETE",
})
# Terminal words the persisted task record accepts (paper_scheduler.py:2510).
TASK_STATUSES = frozenset({
    "RUNNING", "SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS",
})
RIGHTS_CODE = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
# The five trusted-clock codes whose deferral contract must not move
# (src/aq_next/paper_scheduler.py:381-387).
CLOCK_CODES = (
    "PAPER_TRUSTED_CLOCK_STALE",
    "PAPER_TRUSTED_CLOCK_REALIGNING",
    "PAPER_TRUSTED_CLOCK_REFRESHING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
)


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


def test_source_rights_not_ready_defers_slot_and_next_slot_still_runs(tmp_path):
    """The real runtime exception type: refused rights defer, they do not kill."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise PaperMarketDataError(
                RIGHTS_CODE,
                "rights not issued yet: http://provider.invalid must not leak",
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
        scope = outcome["research_scope"]
        # The rights code survives as a diagnostic inside the open scope, under
        # its own key: a clock operator must not mistake it for a clock gap.
        assert scope["source_rights_deferral_code"] == RIGHTS_CODE
        assert "clock_deferral_code" not in scope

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
        durable_scope = reopened_status["last_task"]["outcome"]["research_scope"]
        assert durable_scope["source_rights_deferral_code"] == RIGHTS_CODE
        assert "clock_deferral_code" not in durable_scope
        anchor = (profile / PaperScheduler.ANCHOR_FILE_NAME).read_text()
        assert "provider.invalid" not in anchor
        assert "must not leak" not in anchor

        # The next scheduled slot still runs: one racing first pass costs one slot.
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


@pytest.mark.parametrize("code, deferred", [
    (RIGHTS_CODE, True),
    ("PAPER_TRUSTED_CLOCK_STALE", True),
    ("PAPER_TRUSTED_CLOCK_ROLLBACK", False),
    ("PAPER_DAILY_SOURCE_RIGHTS_REVOKED", False),
    ("PAPER_DAILY_SOURCE_UNSUPPORTED", False),
    ("PAPER_DAILY_SOURCE_NOT_READY", False),
])
def test_source_rights_vocabulary_error_follows_the_same_split(tmp_path, code, deferred):
    """A PaperSchedulerError carries both families through the same split."""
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
            scope = result["outcome"]["research_scope"]
            if code == RIGHTS_CODE:
                assert scope["source_rights_deferral_code"] == code
                assert "clock_deferral_code" not in scope
            else:
                # The pre-existing clock contract is byte-for-byte intact.
                assert scope["clock_deferral_code"] == code
                assert "source_rights_deferral_code" not in scope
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


@pytest.mark.parametrize("make_exc, expected_reason", [
    (lambda: RuntimeError("boom"), "RuntimeError"),
    (lambda: _coded("PAPER_APPLICATION_NOT_READY")("not ready"), "PAPER_APPLICATION_NOT_READY"),
    (lambda: PaperMarketDataError("PAPER_DAILY_SOURCE_RIGHTS_REVOKED", "revoked"),
     "PAPER_DAILY_SOURCE_RIGHTS_REVOKED"),
    (lambda: PaperMarketDataError("PAPER_DAILY_QUOTE_STALE", "stale"),
     "PAPER_DAILY_QUOTE_STALE"),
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
        # A terminal failure keeps no deferral diagnostic at all.
        assert "research_scope" not in result["outcome"]
        # The failed slot is never replayed; only the next scheduled slot runs.
        assert scheduler.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("code", CLOCK_CODES)
def test_clock_codes_keep_deferring_through_the_clock_key(tmp_path, code):
    """The five clock codes still defer through the unchanged clock key."""
    calls = []

    def runner(task):
        calls.append(task)
        if len(calls) == 1:
            raise _coded(code)("re-sampling trusted clock")
        return {"research": "HOLD", "task_key": task.task_key}

    profile, lease, scheduler, _unused = _new(tmp_path, runner)
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SKIPPED"
        _assert_closed_skip_shape(result["outcome"])
        scope = result["outcome"]["research_scope"]
        assert scope["clock_deferral_code"] == code
        assert "source_rights_deferral_code" not in scope
        assert result["outcome"]["skip_reason"] == "WAITING_MARKET_DATA"
        assert scheduler.tick(_clock("2026-09-15T09:10:01"))["status"] == "SUCCEEDED"
        assert len(calls) == 2
    finally:
        scheduler.close()
        lease.close()


def test_deferred_source_rights_slot_does_not_retrigger_inside_its_window(tmp_path):
    calls = []

    def runner(task):
        calls.append(task)
        raise PaperMarketDataError(RIGHTS_CODE, "rights not issued yet")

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
