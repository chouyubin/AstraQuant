from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from threading import Event, Thread, current_thread
from types import SimpleNamespace

from aq_next.paper_application import PaperApplicationError
from test_paper_application import _create
from test_paper_application_research_worker import _ready_status, _start_active_app


def test_directory_wait_uses_research_worker_and_preserves_financial_pump(tmp_path, monkeypatch):
    """Controlled directory I/O; original App worker/pump/Scheduler, no network."""
    app, _profile, lease, _snapshots, _client, clock = _create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    entered, release, pump_again, ran = Event(), Event(), Event(), Event()
    observations, requests = [], []
    counts = {"_process_pending_fills": 0, "_risk_settlement_tick": 0,
              "_risk_next_day_recheck": 0, "_safe15_observe_due": 0}

    def observe(ledger, *, reading, observation_epoch, epoch_is_current):
        observations.append((current_thread().name, reading, ledger["account_id"]))
        entered.set()
        assert release.wait(4), "test did not release controlled directory I/O"
        assert epoch_is_current(observation_epoch)
        clock.value = "2026-09-15T18:02:04+08:00"
        return {"status": "READY"}

    def run(request):
        requests.append(request)
        ran.set()
        return {"status": "SKIPPED", "skip_reason": "WAITING_MARKET_DATA"}

    for name in counts:
        original = getattr(app, name)
        def counted(*args, _name=name, _original=original, **kwargs):
            counts[_name] += 1
            if entered.is_set() and not release.is_set() and all(v >= 2 for v in counts.values()):
                pump_again.set()
            return _original(*args, **kwargs)
        monkeypatch.setattr(app, name, counted)
    app._research_scope_resolver = SimpleNamespace(observe_due=observe)
    app._scheduler._runner = run
    app._auto_tick = True
    app._spec = replace(app._spec, trusted_clock_ready=True,
                        universe_mode="ALL_MARKET", research_mode="LAYERED")
    clock.value = "2026-09-15T18:01:59+08:00"
    try:
        _start_active_app(app)
        # ALL_MARKET RESUME binds its original recovery floor to the current
        # clock. Resume before the slot, then reach it; do not relax that floor.
        clock.value = "2026-09-15T18:02:01+08:00"
        app.start_scheduler()
        assert entered.wait(4)
        app._scheduler_wake.set()
        assert pump_again.wait(4), "directory I/O blocked fills or deterministic risk pump"
        assert not ran.is_set()
        assert len(observations) == 1
        assert observations[0][0] == "aq-next-paper-research"
        assert observations[0][2] == app._spec.account_id
        assert observations[0][1].upper == datetime.fromisoformat("2026-09-15T18:02:01+08:00")
        release.set()
        assert ran.wait(4), (app._scheduler_error, app._scheduler.status())
        assert requests[0].clock_lower == "2026-09-15T18:02:04+08:00"
    finally:
        release.set()
        app.close()
        lease.close()


def test_directory_error_blocks_dispatch_but_worker_handles_next_wake(tmp_path):
    app, _profile, lease, _snapshots, _client, clock = _create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    failed, ran = Event(), Event()
    calls, requests = [], []
    record = app._record_scheduler_error

    def observe(_ledger, **_kwargs):
        calls.append(current_thread().name)
        if len(calls) == 1:
            raise PaperApplicationError("CONTROLLED_DIRECTORY_UNAVAILABLE")
        return {"status": "READY"}

    def record_error(code):
        record(code)
        if code == "CONTROLLED_DIRECTORY_UNAVAILABLE":
            failed.set()

    def run(request):
        requests.append(request)
        ran.set()
        return {"status": "SKIPPED", "skip_reason": "WAITING_MARKET_DATA"}

    app._record_scheduler_error = record_error
    app._research_scope_resolver = SimpleNamespace(observe_due=observe)
    app._scheduler._runner = run
    app._spec = replace(app._spec, trusted_clock_ready=True,
                        universe_mode="ALL_MARKET", research_mode="LAYERED")
    app.status = _ready_status
    clock.value = "2026-09-15T18:01:59+08:00"
    try:
        _start_active_app(app)
        # ALL_MARKET RESUME binds its original recovery floor to the current
        # clock. Resume before the slot, then reach it; do not relax that floor.
        clock.value = "2026-09-15T18:02:01+08:00"
        # Isolate two original worker wakes from the periodic timer. This is
        # the original loop/Lease/dispatch path, not an alternate execution.
        worker = Thread(target=app._research_worker_loop, name="aq-next-paper-research", daemon=True)
        app._research_thread = worker
        worker.start()
        app._research_wake.set()
        assert failed.wait(4)
        assert not requests
        assert app._scheduler.status().get("last_task_key") is None
        app._research_wake.set()
        assert ran.wait(4), (app._scheduler_error, app._scheduler.status())
        assert len(requests) == 1
        assert len(calls) == 2
        assert worker.is_alive()
    finally:
        app.close()
        lease.close()
