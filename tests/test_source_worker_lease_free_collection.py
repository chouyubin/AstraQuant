"""The real source worker releases outer Lease admission before collection."""
from threading import Event, Thread, current_thread, get_ident

from test_paper_source_refresh_worker import source_app, POINT, BOUNDARY, checkpoint
from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.ledger import ClockReading


def test_source_worker_collection_has_no_lease_operation_and_financial_pump_continues(source_app, monkeypatch):
    case = source_app
    entered, release, pump_again, lock_free = Event(), Event(), Event(), Event()
    observed = {"fills": 0, "safe": 0}
    admissions = []

    def collect(request):
        request["assert_current"]()
        thread_id = get_ident()
        admissions.append((current_thread().name, case.lease._active_operations.get(thread_id, 0),
                           case.lease._commit_operations.get(thread_id, 0)))
        assert admissions[-1] == ("aq-next-paper-source-refresh", 0, 0)
        entered.set()
        assert release.wait(8), "controlled source collection was not released"
        request["assert_wait_current"]()
        request["assert_current"]()
        return {"status": "NOT_READY", "reason_code": "CONTROLLED_IFIND_AUTHORITY_REQUIRED", **BOUNDARY}

    for key, name in (("fills", "_process_pending_fills"), ("safe", "_safe15_observe_due")):
        original = getattr(case.app, name)
        def run(*args, _key=key, _original=original, **kwargs):
            result = _original(*args, **kwargs)
            if entered.is_set() and not release.is_set():
                observed[_key] += 1
                if all(observed.values()): pump_again.set()
            return result
        monkeypatch.setattr(case.app, name, run)
    case.resources.refresh = collect
    case.app._scheduler._runner = lambda task: {"status": "SKIPPED", "skip_reason": "CONTROLLED_NO_MODEL"}
    case.app._auto_tick = True
    case.clock.value = POINT.isoformat()
    monkeypatch.setattr(case.app._runtime._ledger, "clock", lambda: ClockReading(POINT, POINT, "CONTROLLED_SOURCE_LEASE"))
    monkeypatch.setattr(case.app, "_research_observation_clock",
                        lambda: BoundedClock(POINT, POINT, "CONTROLLED_SOURCE_LEASE", trusted=True))
    try:
        case.app.start_scheduler()
        assert entered.wait(5), case.app._source_refresh_status
        assert checkpoint(case)["report"]["status"] == "RUNNING"
        def read_app():
            with case.app._lock:
                assert case.app._source_refresh_running
            lock_free.set()
        reader = Thread(target=read_app)
        reader.start()
        assert lock_free.wait(1)
        reader.join(1)
        case.app._scheduler_wake.set()
        assert pump_again.wait(3), "pending-fill or deterministic-risk pump waited for collection"
        assert len(case.resources.requests) == 1
    finally:
        release.set()
        assert case.app._source_dispatch_idle.wait(4)
    assert admissions == [("aq-next-paper-source-refresh", 0, 0)]
    assert case.app._source_refresh_status["status"] == "NOT_READY"
    assert case.client.budget_store.state("app-model@1").used_calls == 0
