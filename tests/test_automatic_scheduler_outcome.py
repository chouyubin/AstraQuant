"""CONTROLLED scheduling receipts; these fixtures are not market/AI evidence."""
import pytest

from aq_next.paper_scheduler import PaperScheduler
from test_paper_scheduler import _new, _clock


def bind(outcome, task):
    outcome["actions"] = [row["action"] for row in outcome["automatic_acceptances"]]
    outcome["acceptance_binding"] = {"task_key": task.task_key, "schedule_id": task.schedule_id,
        "manifest_version": task.manifest_version, "calendar_id": task.calendar_id,
        "target_date": task.scheduled_for[:10], "policy_id": "controlled@1"}
    return outcome


@pytest.mark.parametrize("acceptance", ["PARTIAL", "FAILED"])
def test_partial_automatic_acceptance_is_failed_and_receipts_survive_restart(tmp_path, acceptance):
    calls = []
    outcome = {"automatic_acceptance": acceptance, "automatic_acceptances": [
        {"instrument_id": "CN.SH.600519", "action": "BUY", "status": "ACCEPTED", "receipt": {"state": "ACCEPTED", "order_id": "one", "version": 2}},
        {"instrument_id": "CN.SZ.000001", "action": "BUY", "status": "ERROR", "error": {"code": "NEW_COMMITMENTS_STOPPED"}},
    ]}
    if acceptance == "FAILED":
        outcome["automatic_acceptances"] = outcome["automatic_acceptances"][1:]
    def runner(task):
        calls.append(task.task_key)
        return bind(outcome, task)
    profile, lease, scheduler, _ = _new(tmp_path, runner)
    reopened = None
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"] == outcome
        scheduler.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        assert reopened.status()["last_task"]["outcome"] == outcome
        assert reopened.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert len(calls) == 1
    finally:
        if reopened:
            reopened.close()
        scheduler.close()
        lease.close()


def test_maximum_configured_symbol_count_retains_every_receipt(tmp_path):
    receipts = [{"instrument_id": f"CN.SH.{i:06d}", "action": "BUY", "status": "ACCEPTED",
                 "receipt": {"state": "ACCEPTED", "order_id": f"order-{i}", "version": i + 2,
                             "timing_status": "VERIFIED"}} for i in range(128)]
    profile, lease, scheduler, _ = _new(tmp_path, lambda task: bind({
        "automatic_acceptance": "COMPLETED", "automatic_acceptances": receipts}, task))
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SUCCEEDED"
        assert result["outcome"]["automatic_acceptances"] == receipts
    finally:
        scheduler.close()
        lease.close()


def test_receipt_count_still_bounded(tmp_path):
    profile, lease, scheduler, _ = _new(tmp_path, lambda _: {"automatic_acceptances": [{}] * 129})
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert result["outcome"]["runner_reason"] == "PAPER_RESEARCH_OUTCOME_INVALID"
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("reason", ["WAITING_MARKET_DATA", "OUTSIDE_SESSION",
                                    "OUTPUT_BUDGET_TOO_SMALL", "ACCOUNT_SCOPE_MISMATCH"])
def test_explicit_skipped_cycle_is_durable_and_not_a_success_or_hold(tmp_path, reason):
    calls = []
    outcome = {
        "status": "SKIPPED",
        "skip_reason": reason,
        "research_scope": {"scope_status": "WAITING", "reason_code": reason,
                           "selected_symbols": [], "candidate_count": 0},
    }

    def runner(_task):
        calls.append("called")
        return outcome

    profile, lease, scheduler, _ = _new(tmp_path, runner)
    reopened = None
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "SKIPPED"
        assert result["outcome"] == outcome
        scheduler.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        assert reopened.status()["last_task"]["status"] == "SKIPPED"
        assert reopened.status()["last_task"]["outcome"] == outcome
        assert reopened.tick(_clock("2026-09-15T09:00:02"))["status"] == "NO_DUE_TASK"
        assert calls == ["called"]
    finally:
        if reopened:
            reopened.close()
        scheduler.close()
        lease.close()


def test_clock_upper_regression_is_rejected_across_restart(tmp_path):
    from datetime import datetime
    from aq_next.paper_scheduler import BoundedClock, PaperSchedulerError
    profile, lease, scheduler, _ = _new(tmp_path)
    reopened = None
    try:
        scheduler.tick(BoundedClock(datetime.fromisoformat("2026-09-15T09:00:00+08:00"),
                                    datetime.fromisoformat("2026-09-15T09:00:02+08:00"), "CONTROLLED", True))
        scheduler.close()
        reopened = PaperScheduler.open(profile, profile_lease=lease, runner=lambda _: {})
        before = (profile / PaperScheduler.FILE_NAME).read_bytes()
        with pytest.raises(PaperSchedulerError, match="CLOCK_REGRESSION"):
            reopened.tick(BoundedClock(datetime.fromisoformat("2026-09-15T09:00:01+08:00"),
                                       datetime.fromisoformat("2026-09-15T09:00:01+08:00"), "CONTROLLED", True))
        assert (profile / PaperScheduler.FILE_NAME).read_bytes() == before
    finally:
        if reopened:
            reopened.close()
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("aggregate,rows", [
    ("COMPLETED", [{"instrument_id": "A", "action": "BUY", "status": "ERROR", "error": {"code": "FAIL"}}]),
    ("COMPLETED", []),
    ("PARTIAL", [{"instrument_id": "A", "action": "HOLD", "status": "HOLD", "receipt": {"state": "HOLD"}}]),
])
def test_inconsistent_automatic_results_never_succeed(tmp_path, aggregate, rows):
    profile, lease, scheduler, _ = _new(tmp_path, lambda task: bind({
        "automatic_acceptance": aggregate, "automatic_acceptances": rows}, task))
    try:
        result = scheduler.tick(_clock("2026-09-15T09:00:01"))
        assert result["status"] == "FAILED"
        assert result["outcome"]["code"] == "PAPER_RESEARCH_OUTCOME_INVALID"
        assert result["outcome"]["runner_reason"] == "PAPER_RESEARCH_OUTCOME_INVALID"
    finally:
        scheduler.close()
        lease.close()
