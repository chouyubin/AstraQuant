"""Controlled original App/Runtime/Lease/Scheduler; no network or real account."""
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import replace
from datetime import timedelta
from threading import Event, Thread
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplicationError
from aq_next.paper_scheduler import BoundedClock
from test_paper_source_refresh_worker import source_app, bounded, POINT


@pytest.fixture
def manual(source_app, monkeypatch):
    case = source_app
    app = case.app
    app._runtime.pause("manual-limited-disabled", cancel_pending=False)
    case.clock.value = POINT.isoformat()
    app._spec = replace(app._spec, trusted_clock_ready=False)
    # Explicit controlled clock owner seam, no Windows/NTP qualification claim.
    monkeypatch.setattr(app, "_research_observation_clock", bounded)
    case.resources.analysis_only_dispatcher = lambda **_: None
    case.reasons = ["PAPER_TEAM_MINUTE_SOURCE_NOT_READY", "PAPER_FILL_NOT_READY",
                    "MODEL_CAPABILITY_NOT_READY", "REAL_DATA_NOT_READY",
                    "TRUSTED_CLOCK_NOT_READY", "PAPER_RUNTIME_QUALIFICATION_REQUIRED"]
    monkeypatch.setattr(app, "status", lambda: {
        "status": "NOT_READY", "reasons": case.reasons,
        "runtime": {"ledger": app._runtime._ledger.snapshot()},
    })
    # A live event-only pump substitute lets the test inspect a wake without
    # executing any old probes or introducing a real background model call.
    done = Event()
    worker = Thread(target=done.wait, daemon=True)
    worker.start()
    app._scheduler_thread, app._auto_tick = worker, True
    app._scheduler_wake.clear()  # Discard the fixture's earlier RESUME wake.
    hub = app._ensure_risk_hub()
    hub["risk_store"].save(app.spec.account_id, 1,
        {"rules": {"trading_window": {"start": "18:00", "end": "19:00"}}}, confirmation="USER_INTENT")
    try:
        yield case
    finally:
        done.set()
        worker.join(2)
        app._scheduler_thread, app._auto_tick = None, False


def test_limited_manual_wake_keeps_original_disabled_ledger_and_no_task(manual):
    app = manual.app
    before = deepcopy(app._runtime._ledger.snapshot())
    result = app.request_research_now(command_key="read-only-request")
    assert result["status"] == "PENDING_TICK" and result["research_mode"] == "LIMITED_ANALYSIS"
    assert result["task_key"] is None and result["trade_eligible"] is False and result["orders_created"] == 0
    assert app._scheduler_wake.is_set()
    assert app._runtime._ledger.snapshot() == before and before["new_enabled"] is False
    assert app._scheduler.status()["last_task"] is None


def test_limited_manual_reuses_inflight_and_preserves_followup_cooldown(manual):
    app = manual.app
    app._limited_analysis_running = True
    assert app.request_research_now(command_key="inflight")["status"] == "LIMITED_ANALYSIS_RUNNING"
    assert not app._scheduler_wake.is_set()
    app._limited_analysis_running = False
    app._limited_analysis_due = POINT + timedelta(minutes=5)
    with pytest.raises(PaperApplicationError, match="ROUND_COOLDOWN_ACTIVE") as error:
        app.request_research_now(command_key="too-soon")
    assert error.value.next_run_at == app._limited_analysis_due.isoformat()
    assert not app._scheduler_wake.is_set()


def test_limited_manual_rejects_unknown_revoked_and_wrong_identity(manual):
    app = manual.app
    for code in ("UNRECOGNIZED_FAILURE", "PAPER_TEAM_CAPACITY_BINDING_MISMATCH",
                 "PAPER_RUNTIME_QUALIFICATION_REVOKED", "TRUSTED_CLOCK_STATUS_INVALID"):
        manual.reasons.append(code)
        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_NOT_READY"):
            app.request_research_now(command_key=code)
        manual.reasons.pop()
    app._spec = replace(app._spec, account_id="wrong-current-account")
    assert app._limited_analysis_request_allowed(app.status()) is False
    assert not app._scheduler_wake.is_set()


def test_limited_manual_clock_pause_and_emergency_are_not_readiness_exceptions(manual, monkeypatch):
    app = manual.app
    monkeypatch.setattr(app, "_research_observation_clock", lambda: BoundedClock(
        POINT, POINT, "UNTRUSTED_CONTROLLED", trusted=False))
    with pytest.raises(Exception, match="CLOCK"):
        app.request_research_now(command_key="untrusted")
    monkeypatch.setattr(app, "_research_observation_clock", bounded)
    def emergency():
        raise PaperApplicationError("PAPER_EMERGENCY_STOP_ACTIVE")
    with monkeypatch.context() as patch:
        patch.setattr(app._runtime, "_assert_emergency_stop_clear", emergency)
        with pytest.raises(PaperApplicationError, match="PAPER_EMERGENCY_STOP_ACTIVE"):
            app.request_research_now(command_key="stop")
    app._scheduler.control("manual-limited-pause", "PAUSE")
    with pytest.raises(PaperApplicationError, match="RESEARCH_NOW_NOT_RUNNING"):
        app.request_research_now(command_key="paused")
    assert not app._scheduler_wake.is_set()


def test_wake_does_not_bypass_original_limited_dispatch_authorization(manual):
    app = manual.app
    calls = []
    @contextmanager
    def deny(**request):
        calls.append(request)
        raise PaperApplicationError("CONTROLLED_MODEL_PERMISSION_DENIED")
        yield  # pragma: no cover
    manual.resources.analysis_only_dispatcher = deny
    app._research_team_runner_factory = SimpleNamespace(record_store=None, disclosure_registry=None)
    assert app.request_research_now(command_key="wake-denied")["research_mode"] == "LIMITED_ANALYSIS"
    with pytest.raises(PaperApplicationError, match="CONTROLLED_MODEL_PERMISSION_DENIED"):
        app.tick(bounded())
    assert len(calls) == 1 and calls[0]["application"] is app
    assert app._runtime._ledger.snapshot()["orders"] == {}
    assert app._scheduler.status()["last_task"] is None


def test_limited_manual_preempts_the_automatic_cadence_after_the_floor(manual):
    """A typed question is not the automatic cadence.

    The pump gates on _limited_analysis_due, so once the short floor has
    passed the request clears that marker and the next tick answers instead of
    telling the person to come back when the automatic run was scheduled.
    """
    from aq_next.paper_application import _LIMITED_ANALYSIS_CADENCE_SECONDS, _LIMITED_USER_MIN_GAP_SECONDS

    app = manual.app
    # Last run started just under the floor ago: still inside the double-click
    # window, so the request must keep reporting the cooldown.
    app._limited_analysis_due = POINT + timedelta(
        seconds=_LIMITED_ANALYSIS_CADENCE_SECONDS - _LIMITED_USER_MIN_GAP_SECONDS + 1)
    with pytest.raises(PaperApplicationError, match="ROUND_COOLDOWN_ACTIVE"):
        app.request_research_now(command_key="double-click")
    assert app._limited_analysis_due is not None

    # Past the floor: the question preempts the cadence and the pump is woken.
    before = deepcopy(app._runtime._ledger.snapshot())
    app._limited_analysis_due = POINT + timedelta(
        seconds=_LIMITED_ANALYSIS_CADENCE_SECONDS - _LIMITED_USER_MIN_GAP_SECONDS)
    result = app.request_research_now(command_key="asked-now")
    assert result["status"] == "PENDING_TICK" and result["research_mode"] == "LIMITED_ANALYSIS"
    assert result["next_run_at"] is None and result["task_key"] is None
    assert app._limited_analysis_due is None
    assert app._scheduler_wake.is_set()
    assert app._runtime._ledger.snapshot() == before
    assert result["trade_eligible"] is False and result["orders_created"] == 0
