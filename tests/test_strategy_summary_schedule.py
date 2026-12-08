from __future__ import annotations

from datetime import datetime
import threading
import time
from zoneinfo import ZoneInfo

from aq_next.research.strategy_summary_schedule import StrategySummarySchedule


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_ACCOUNT_ID = "acct-weekly-summary"


class _Clock:
    def __init__(self, value: datetime) -> None:
        self.value = value

    def __call__(self) -> datetime:
        return self.value


def _account_setup():
    return {"status": "INITIALIZED", "account": {"account_id": _ACCOUNT_ID}}


def _summary(
    start_date: str,
    end_date: str,
    *,
    summary_id: str,
    summary_status: str = "COMPLETE",
    advice_status: str = "AVAILABLE",
    reason: str | None = None,
):
    advice = {"status": advice_status}
    if reason is not None:
        advice["reason"] = reason
    return {
        "summary": {
            "summary_id": summary_id,
            "account_id": _ACCOUNT_ID,
            "period": {
                "start_date": start_date,
                "end_date": end_date,
                "date_basis": "ASIA_SHANGHAI",
            },
            "status": summary_status,
            "advice": advice,
        }
    }


def _wait_idle(schedule: StrategySummarySchedule, timeout: float = 2.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not schedule.status()["in_flight"]:
            return
        time.sleep(0.005)
    raise AssertionError("strategy summary worker did not finish")


def _make_schedule(root, lease, clock, execute):
    return StrategySummarySchedule(
        root,
        lease,
        account_setup=_account_setup,
        execute_workbench=execute,
        clock=clock,
    )

def test_latest_completed_week_is_generated_once_and_persisted_across_restart(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 10, 19, 0, 5, tzinfo=_SHANGHAI))
    calls = []

    def execute(action, payload):
        calls.append((action, dict(payload)))
        return _summary(
            payload["start_date"], payload["end_date"], summary_id="STRATSUM-WEEK-1",
        )

    first = _make_schedule(root, lease, clock, execute)
    first.tick()
    _wait_idle(first)
    first.close(timeout=1)

    assert calls == [(
        "strategy_summary_generate",
        {"start_date": "2026-10-12", "end_date": "2026-10-18"},
    )]

    reopened = _make_schedule(root, lease, clock, execute)
    reopened.tick()
    status = reopened.status()
    assert len(calls) == 1
    assert status["current_period"] == {
        "start_date": "2026-10-12",
        "end_date": "2026-10-18",
        "due_at": "2026-10-19T00:00:00+08:00",
    }
    assert status["current_period_result"]["summary_id"] == "STRATSUM-WEEK-1"
    assert status["current_period_result"]["advice_complete"] is True
    assert status["state"] == "COMPLETE"
    reopened.close()


def test_transient_model_failures_stop_after_four_attempts_and_keep_latest_summary(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 10, 19, 8, 0, tzinfo=_SHANGHAI))
    calls = []

    def execute(action, payload):
        calls.append(dict(payload))
        return _summary(
            payload["start_date"],
            payload["end_date"],
            summary_id=f"STRATSUM-BUSY-{len(calls)}",
            summary_status="PARTIAL",
            advice_status="BUSY",
            reason="MODEL_BUSY_RETRY",
        )

    schedule = _make_schedule(root, lease, clock, execute)
    for attempt in range(1, 5):
        schedule.tick()
        _wait_idle(schedule)
        status = schedule.status()
        assert status["attempt_count"] == attempt
        if attempt < 4:
            assert status["state"] == "RETRY_WAIT"
            clock.value = datetime.fromisoformat(status["retry_after"])

    status = schedule.status()
    assert len(calls) == 4
    assert status["state"] == "MODEL_RETRY_EXHAUSTED"
    assert status["current_period_result"]["summary_id"] == "STRATSUM-BUSY-4"
    assert status["current_period_result"]["advice_status"] == "BUSY"
    assert status["current_period_result"]["advice_complete"] is False
    assert status["retry_after"] is None

    schedule.tick()
    assert len(calls) == 4
    schedule.close(timeout=1)

    reopened = _make_schedule(root, lease, clock, execute)
    reopened.tick()
    assert len(calls) == 4
    assert reopened.status()["state"] == "MODEL_RETRY_EXHAUSTED"
    reopened.close()


def test_model_not_configured_finishes_interval_without_retry_and_next_week_runs(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 10, 19, 0, 5, tzinfo=_SHANGHAI))
    calls = []

    def execute(action, payload):
        calls.append(dict(payload))
        if len(calls) == 1:
            return _summary(
                payload["start_date"],
                payload["end_date"],
                summary_id="STRATSUM-FACTS-ONLY",
                summary_status="PARTIAL",
                advice_status="UNAVAILABLE",
                reason="MODEL_NOT_CONFIGURED",
            )
        return _summary(
            payload["start_date"],
            payload["end_date"],
            summary_id="STRATSUM-NEXT-WEEK",
        )

    first = _make_schedule(root, lease, clock, execute)
    first.tick()
    _wait_idle(first)
    assert first.status()["state"] == "MODEL_NOT_CONFIGURED"
    assert first.status()["attempt_count"] == 1
    first.close(timeout=1)

    reopened = _make_schedule(root, lease, clock, execute)
    reopened.tick()
    assert len(calls) == 1
    assert reopened.status()["current_period_result"]["summary_id"] == "STRATSUM-FACTS-ONLY"

    clock.value = datetime(2026, 10, 26, 0, 5, tzinfo=_SHANGHAI)
    reopened.tick()
    _wait_idle(reopened)
    assert calls == [
        {"start_date": "2026-10-12", "end_date": "2026-10-18"},
        {"start_date": "2026-10-19", "end_date": "2026-10-25"},
    ]
    assert reopened.status()["current_period_result"]["summary_id"] == "STRATSUM-NEXT-WEEK"
    reopened.close(timeout=1)


def test_close_reports_closing_until_slow_callback_finishes_with_original_lease(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 10, 19, 0, 5, tzinfo=_SHANGHAI))
    entered = threading.Event()
    release = threading.Event()
    def execute(action, payload):
        entered.set()
        if not release.wait(3):
            raise AssertionError("test did not release the callback")
        return _summary(
            payload["start_date"], payload["end_date"], summary_id="STRATSUM-CLOSED",
        )

    schedule = _make_schedule(root, lease, clock, execute)
    schedule.tick()
    assert entered.wait(1)

    closing = schedule.close(timeout=0.01)
    assert closing["state"] == "CLOSING"
    assert closing["in_flight"] is True
    lease.assert_owner()

    release.set()
    closed = schedule.close(timeout=2)
    assert closed["state"] == "CLOSED"
    assert closed["in_flight"] is False
    assert closed["last_result"]["summary_id"] == "STRATSUM-CLOSED"
    lease.assert_owner()

def test_startup_after_multiple_missed_weeks_generates_only_latest_closed_week(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 11, 16, 0, 5, tzinfo=_SHANGHAI))
    calls = []

    def execute(action, payload):
        calls.append(dict(payload))
        return _summary(
            payload["start_date"], payload["end_date"], summary_id="STRATSUM-LATEST-ONLY",
        )

    schedule = _make_schedule(root, lease, clock, execute)
    schedule.tick()
    _wait_idle(schedule)
    assert calls == [{"start_date": "2026-11-09", "end_date": "2026-11-15"}]
    schedule.close(timeout=1)

def test_enabled_flag_persists_and_reenable_resumes_weekly_generation(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    lease = isolated_profile_lease_factory(root)
    clock = _Clock(datetime(2026, 10, 19, 0, 5, tzinfo=_SHANGHAI))
    calls = []

    def execute(action, payload):
        calls.append(dict(payload))
        return _summary(
            payload["start_date"], payload["end_date"], summary_id="STRATSUM-REENABLED",
        )

    first = _make_schedule(root, lease, clock, execute)
    assert first.set_enabled(False)["state"] == "DISABLED"
    first.close()

    reopened = _make_schedule(root, lease, clock, execute)
    reopened.tick()
    assert reopened.status()["enabled"] is False
    assert reopened.status()["state"] == "DISABLED"
    assert calls == []

    assert reopened.set_enabled(True)["enabled"] is True
    reopened.tick()
    _wait_idle(reopened)
    assert calls == [{"start_date": "2026-10-12", "end_date": "2026-10-18"}]
    reopened.close(timeout=1)
