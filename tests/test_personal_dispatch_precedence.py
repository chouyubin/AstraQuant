"""Controlled App dispatch admission with original Scheduler/Lease; no provider or model authority."""
from dataclasses import replace
from datetime import timedelta
from threading import Event, Thread, current_thread
from types import SimpleNamespace

import pytest

from aq_next.runtime import ApplicationRuntimeError
from test_paper_source_refresh_worker import (
    BOUNDARY, POINT, bounded, checkpoint, ready_status, run_refresh, source_app,
)


@pytest.fixture
def personal_dispatch_case(source_app, monkeypatch):
    case = source_app
    app = case.app
    # Scheduling-only CONFIG/7 projection. These fixtures issue no rights, no
    # model permit and no production source capability.
    monkeypatch.setattr(app, "_spec", replace(app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7"))
    case.resources.personal_research_policy_assert_current = lambda: None
    case.resources.ledger_clock = SimpleNamespace(commit_reading=case.clock)
    monkeypatch.setattr(app, "_run_news_followup_if_due", lambda *_args: None)

    def prepare(**request):
        request["assert_current"]()
        assert request["application"] is app and request["profile_lease"] is case.lease
        selected = list(request["instrument_ids"])
        return {"news_preparation": {
            "request_id": request["request_id"], "requested_instrument_ids": selected,
            "prepared": [], "unprepared_instrument_ids": selected,
            "reason_code": "CONTROLLED_NO_SOURCE",
        }}

    case.resources.prepare_personal_research_sources = prepare
    case.clock.value = POINT.isoformat()
    assert app._uses_personal_research_tasks() and not app._personal_research_request_allowed()
    return case


def _start_call(call, *, name=None):
    results, errors = [], []

    def run():
        try:
            results.append(call())
        except BaseException as exc:
            errors.append(exc)

    runner = Thread(target=run, name=name, daemon=True)
    runner.start()
    return runner, results, errors


@pytest.mark.parametrize("source_preflight", [False, True], ids=["collecting", "preflight-claimed"])
def test_personal_source_first_holds_unclaimed_slot_until_release(personal_dispatch_case, monkeypatch, source_preflight):
    case = personal_dispatch_case
    app, scheduler = case.app, case.app._scheduler
    entered, release = Event(), Event()
    calls = []

    def run(task):
        calls.append(task.task_key)
        return {"status": "SKIPPED", "skip_reason": "WAITING_MARKET_DATA", "research_scope": {}}

    def pause_source():
        entered.set()
        assert release.wait(5), "controlled source was not released"

    def collect(request):
        if not source_preflight:
            pause_source()
        request["assert_current"]()
        return {"status": "NOT_READY", "reason_code": "CONTROLLED_NO_SOURCE", **BOUNDARY}

    monkeypatch.setattr(scheduler, "_runner", run)
    case.resources.refresh = collect
    if source_preflight:
        def observe():
            pause_source()
            return bounded()

        monkeypatch.setattr(app, "_research_observation_clock", observe)
        source = Thread(target=app._source_refresh_worker_loop, daemon=True)
        app._source_thread = source
        source.start()
        app._source_wake.set()
    else:
        source, reports, errors = _start_call(lambda: run_refresh(case))

    try:
        assert entered.wait(3), "source did not obtain its original reservation"
        assert app._source_refresh_dispatch_claimed is source_preflight
        assert app._source_refresh_running is not source_preflight
        head = scheduler._read_verified()["head"]
        slot = scheduler.status()["next_task_key"]
        ledger = app._runtime._ledger.snapshot()
        assert app.tick(bounded()) == {
            "status": "WAITING_MARKET_DATA", "reason_code": "SOURCE_REFRESH_IN_FLIGHT", "task_key": None,
        }
        assert calls == [] and scheduler.status()["last_task_key"] is None
        assert scheduler.status()["next_task_key"] == slot and scheduler._read_verified()["head"] == head
        assert app._active_research_dispatches == 0 and not app._intervention_gate.has_active_runs()
        assert app._runtime._ledger.snapshot() == ledger
    finally:
        release.set()
        if source_preflight:
            assert app._source_dispatch_idle.wait(5)
            app._source_stop.set()
            app._source_wake.set()
        source.join(5)
        assert not source.is_alive()
    if not source_preflight:
        assert errors == [] and reports[0]["status"] == "NOT_READY"
    assert [request["instrument_ids"] for request in case.resources.requests] == [("CN.SH.600519",)]
    later = POINT + timedelta(seconds=1)
    case.clock.value = later.isoformat()
    result = app.tick(bounded(later))
    assert result["task_key"] == slot and result["status"] == "SKIPPED"
    assert calls == [slot] and app._runtime._ledger.snapshot() == ledger


def test_personal_research_first_blocks_direct_and_worker_reservation_before_permit(personal_dispatch_case, monkeypatch):
    case = personal_dispatch_case
    app, scheduler = case.app, case.app._scheduler
    entered, release = Event(), Event()
    denial_observed, next_source_clock = Event(), Event()
    reads = []

    class ObservedWake(Event):
        def __init__(self):
            super().__init__()
            self.waits = 0

        def wait(self, *args, **kwargs):
            self.waits += 1
            if self.waits == 2:
                denial_observed.set()
            return super().wait(*args, **kwargs)

    wake = ObservedWake()
    monkeypatch.setattr(app, "_source_wake", wake)

    def status():
        if current_thread().name == "CONTROLLED-research-before-permit":
            entered.set()
            assert release.wait(5), "controlled research was not released"
        return ready_status()

    def observe():
        reads.append(app._source_refresh_dispatch_claimed)
        next_source_clock.set()
        return bounded()

    monkeypatch.setattr(app, "status", status)
    monkeypatch.setattr(app, "_research_observation_clock", observe)
    monkeypatch.setattr(scheduler, "_runner", lambda _task: {
        "status": "SKIPPED", "skip_reason": "WAITING_MARKET_DATA", "research_scope": {},
    })
    ledger = app._runtime._ledger.snapshot()
    research, results, errors = _start_call(lambda: app.tick(bounded()), name="CONTROLLED-research-before-permit")
    source = Thread(target=app._source_refresh_worker_loop, daemon=True)
    app._source_thread = source
    source.start()
    try:
        assert entered.wait(3), "research did not reach its pre-permit admission"
        assert app._active_research_dispatches == 1 and not app._intervention_gate.has_active_runs()
        denied = run_refresh(case)
        assert denied == {
            "status": "WAITING", "reason_code": "SOURCE_REFRESH_RESEARCH_IN_FLIGHT",
            "next_run_at": None, **BOUNDARY,
        }
        wake.set()
        assert denial_observed.wait(3), "source worker did not process the blocked wake"
        assert reads == [] and case.resources.requests == [] and checkpoint(case) is None
        assert not app._source_refresh_dispatch_claimed and not app._source_refresh_running
        assert scheduler.status()["last_task_key"] is None and app._runtime._ledger.snapshot() == ledger

        release.set()
        research.join(5)
        assert not research.is_alive() and errors == []
        assert results[0]["status"] == "SKIPPED"
        wake.set()
        assert next_source_clock.wait(3) and app._source_dispatch_idle.wait(5)
        assert reads == [True] and len(case.resources.requests) == 1
        assert checkpoint(case)["report"]["status"] == "NOT_READY"
        assert app._runtime._ledger.snapshot() == ledger
    finally:
        release.set()
        app._source_stop.set()
        wake.set()
        research.join(5)
        source.join(5)
        assert not source.is_alive() and not research.is_alive()


def test_personal_source_wait_cannot_mask_active_emergency(personal_dispatch_case):
    case = personal_dispatch_case
    app, scheduler = case.app, case.app._scheduler
    scheduler.assert_emergency_stop("fixture-emergency", "controlled private emergency detail")
    head = scheduler._read_verified()["head"]
    with app._lock:
        app._source_refresh_dispatch_claimed = True
    try:
        # The real scheduler latch is checked without echoing its reason or
        # publishing a source wait as if it were the hard control state.
        assert app.tick(bounded()) == {"status": "SKIPPED_EMERGENCY_STOP", "task_key": None}
        with pytest.raises(ApplicationRuntimeError, match="PAPER_EMERGENCY_STOP_ACTIVE"):
            run_refresh(case)
        assert scheduler.emergency_stop_status()["active"] is True
        assert scheduler._read_verified()["head"] == head
        assert case.resources.requests == [] and scheduler.status()["last_task_key"] is None
    finally:
        with app._lock:
            app._source_refresh_dispatch_claimed = False


def test_personal_source_wait_does_not_gate_pending_fills_or_risk(personal_dispatch_case, monkeypatch):
    app = personal_dispatch_case.app
    order, outcomes = [], []
    for method, stage in (
        ("_process_pending_fills", "pending-fills"),
        ("_risk_settlement_tick", "risk-settlement"),
        ("_risk_next_day_recheck", "risk-next-day"),
    ):
        monkeypatch.setattr(app, method, lambda *args, _stage=stage, **kwargs: order.append(_stage))
    for method in (
        "_observe_natural_observation_clock_status", "_record_natural_observation_due",
        "_safe15_observe_due", "_catch_up_event_projection",
    ):
        monkeypatch.setattr(app, method, lambda *_args: None)
    tick = app.tick

    def observe_tick(clock):
        order.append("new-research")
        result = tick(clock)
        outcomes.append(result)
        return result

    monkeypatch.setattr(app, "tick", observe_tick)
    with app._lock:
        app._source_refresh_running = True
    try:
        app._scheduler_iteration()
        assert order == ["pending-fills", "risk-settlement", "risk-next-day", "new-research"]
        assert outcomes == [{
            "status": "WAITING_MARKET_DATA", "reason_code": "SOURCE_REFRESH_IN_FLIGHT", "task_key": None,
        }]
        assert app._scheduler.status()["last_task_key"] is None
    finally:
        with app._lock:
            app._source_refresh_running = False
