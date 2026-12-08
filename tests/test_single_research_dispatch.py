from __future__ import annotations

from dataclasses import replace
from datetime import datetime
import threading

import aq_next.paper_application as paper_application
from aq_next.paper_scheduler import BoundedClock
from test_paper_application import _create


def _point(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _ready_status():
    return {
        "status": "READY",
        "reasons": [],
        "runtime": {"ledger": {"new_enabled": True}},
    }


def _start_active_app(app) -> None:
    app.status = _ready_status
    app.control("d13-test-resume", "RESUME")


def test_a_second_concurrent_tick_never_reserves_a_second_dispatch(tmp_path):
    """Only one research dispatch may be in flight per process.

    The intervention gate admits a personal research task only while the
    gate holds that task's own permit.  A second concurrent ``tick`` used to
    reserve a second dispatch (and therefore a second permit), which turned
    ``_active_runs`` into a two-element set: every control assertion inside
    the first task then failed with PERSONAL_RESEARCH_CONTROL_CHANGED and the
    morning's research round was thrown away.  The Scheduler itself answers
    TASK_ALREADY_RUNNING for the same situation, so the App must refuse the
    duplicate dispatch before it takes a permit of its own."""
    app, _profile, lease, _snapshots, _client, _clock = _create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    entered = threading.Event()
    release = threading.Event()
    results: dict[str, dict] = {}
    errors: list[BaseException] = []
    calls = {"runner": 0}
    guard = threading.Lock()

    def controlled_runner(_request):
        with guard:
            calls["runner"] += 1
        entered.set()
        assert release.wait(5.0)
        return {
            "status": "SKIPPED",
            "skip_reason": "WAITING_MARKET_DATA",
            "research_scope": {},
        }

    app._scheduler._runner = controlled_runner
    app._spec = replace(app._spec, trusted_clock_ready=True)
    app.status = _ready_status
    moment = _point("2026-09-15T18:02:01+08:00")
    app._runtime._ledger.clock = lambda: paper_application.ClockReading(
        moment, moment, "D13_SINGLE_DISPATCH_CLOCK"
    )
    _start_active_app(app)

    # A duplicate dispatch is only dangerous because it takes a second
    # intervention permit, so count the permits the gate actually issues.
    gate = app._intervention_gate
    original_automatic_run = gate.automatic_run
    permits = {"count": 0}

    def counted_automatic_run():
        permits["count"] += 1
        return original_automatic_run()

    gate.automatic_run = counted_automatic_run

    def fire(label: str) -> None:
        try:
            results[label] = dict(
                app.tick(BoundedClock(moment, moment, f"D13_DIRECT_{label}", trusted=True))
            )
        except BaseException as exc:  # noqa: BLE001 - surfaced by the assertions
            errors.append(exc)

    first = threading.Thread(target=fire, args=("first",), name="d13-first-tick")
    second = None
    try:
        first.start()
        assert entered.wait(5.0), "the first direct tick never reached the runner"

        # The first dispatch is still inside the runner.  A second caller must
        # be told the Scheduler is busy instead of reserving its own dispatch.
        second = threading.Thread(target=fire, args=("second",), name="d13-second-tick")
        second.start()
        second.join(timeout=5.0)
        assert not second.is_alive(), "the duplicate tick blocked on the runner"
        assert errors == []
        assert results["second"]["status"] == "TASK_ALREADY_RUNNING"
        assert calls["runner"] == 1
        assert app._active_research_dispatches == 1
        assert permits["count"] == 1
        assert app._research_dispatch_idle.is_set() is False
    finally:
        release.set()
        if second is not None:
            second.join(timeout=5.0)
        first.join(timeout=5.0)

    assert not first.is_alive()
    assert results["first"]["status"] == "SKIPPED"
    # The surviving dispatch released its reservation once the runner returned.
    assert app._active_research_dispatches == 0
    assert app._research_dispatch_idle.is_set() is True

    app.close()
    lease.close()
