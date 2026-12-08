"""Telemetry remains available while a serialized operation is blocked."""
from concurrent.futures import ThreadPoolExecutor
from threading import Event

from aq_next.runtime_activity import RuntimeActivity


def test_blocking_operation_is_observable_and_does_not_claim_financial_authority():
    activity = RuntimeActivity()
    entered, release = Event(), Event()

    def work():
        token = activity.begin("SCHEDULER_TICK")
        activity.phase(token, "RUNNING")
        entered.set()
        try:
            assert release.wait(3)
        finally:
            activity.finish(token, "SUCCEEDED")

    with ThreadPoolExecutor(max_workers=2) as pool:
        operation = pool.submit(work)
        assert entered.wait(1)
        try:
            status = pool.submit(activity.snapshot, worker_running=True).result(timeout=1)
            assert status["current"]["phase"] == "RUNNING"
            assert status["current"]["operation"] == "SCHEDULER_TICK"
            assert status["worker_running"] is True
            assert status["execution_authority"] is False
        finally:
            release.set()
        operation.result(timeout=1)
    assert activity.snapshot()["last_completed"]["status"] == "SUCCEEDED"


def test_queued_operation_does_not_hide_active_work_and_closure_overrides_worker():
    activity = RuntimeActivity()
    first = activity.begin("SCHEDULER_TICK")
    activity.phase(first, "RUNNING")
    second = activity.begin("CLOSE_AVAILABLE")
    assert activity.snapshot()["current"]["operation"] == "SCHEDULER_TICK"
    assert activity.snapshot()["queued_count"] == 1
    activity.finish(first, error="TIMEOUT")
    assert activity.snapshot()["current"]["phase"] == "QUEUED"
    activity.finish(second)
    assert activity.snapshot(worker_running=True, closed=True)["worker_running"] is False
