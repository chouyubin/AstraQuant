"""Controlled worker regression: operational retries never settle money."""
from datetime import datetime
from threading import Event
from types import SimpleNamespace

from aq_next.execution.evidence_backoff import EvidenceBackoff
from aq_next.persistence.ledger import ClockReading
from test_paper_pending_fill_closeout import _app, _order, _event


def _with_clock(app, at="2026-09-22T16:00:00+08:00"):
    ledger = app._runtime._ledger
    reading = ClockReading(datetime.fromisoformat(at), datetime.fromisoformat(at), "CONTROLLED")
    app._runtime.read_ledger = lambda: ledger
    app._runtime._ledger = SimpleNamespace(clock=lambda: reading)
    seconds = [0.0]
    app._evidence_backoff = EvidenceBackoff(timer=lambda: seconds[0])
    app._scheduler_thread = None
    app._auto_tick = True
    app._closed = False
    return ledger, seconds


def test_old_closed_order_queries_wait_after_restart_and_preserve_every_reservation():
    order = {**_order("legacy", "ACCEPTED"), "freeze_at": "2026-09-22T15:00:00+08:00",
             "reserved_cash": "910.01"}
    app = _app(orders={"legacy": order}, events={})
    ledger, seconds = _with_clock(app)
    original = repr(ledger)
    for second in range(4000):
        seconds[0] = second
        app._process_pending_fills()
    assert app._event_resolver.seen == ["legacy"] * 8
    assert app._runtime.confirms == []
    assert repr(ledger) == original
    diagnostic = app.activity_status()["evidence_polling"][0]
    assert diagnostic["status"] == "LEGACY_EVIDENCE_BLOCKED"
    assert diagnostic["attempt_count"] == 8
    app._evidence_backoff = EvidenceBackoff(timer=lambda: seconds[0])
    app._process_pending_fills()
    assert len(app._event_resolver.seen) == 8
    assert app.activity_status()["evidence_polling"][0]["next_retry_seconds"] == 300


def test_resolver_exception_is_isolated_and_successful_tick_does_not_erase_it():
    class Fault(Exception):
        code = "SOURCE_OFFLINE"

    app = _app(orders={"one": _order("one", "ACCEPTED"), "two": _order("two", "ACCEPTED")}, events={})
    ledger, _ = _with_clock(app)
    calls = []

    def resolve(order):
        calls.append(order["order_id"])
        if order["order_id"] == "one":
            raise Fault("private provider details must never be shown")
        return _event()

    app._event_resolver.resolve_order = resolve
    app._spec.trusted_clock_ready = True
    waits = iter((False, False, True))
    app._scheduler_stop = Event()

    class WakeAfterThree(Event):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def wait(self, _seconds):
            self.calls += 1
            should_stop = next(waits)
            if should_stop:
                app._scheduler_stop.set()
            return should_stop

    app._scheduler_wake = WakeAfterThree()
    app.tick = lambda _clock: {"status": "NO_DUE_TASK"}
    app._scheduler_loop()
    assert calls == ["one", "two"]
    assert [row[1] for row in app._runtime.confirms] == ["two"]
    status = app.activity_status()
    assert status["last_error"] == "SOURCE_OFFLINE"
    assert "private" not in repr(status)
    assert ledger["orders"]["one"]["state"] == "ACCEPTED"


def test_terminal_observation_clears_only_its_own_diagnostic():
    app = _app(orders={"one": _order("one", "ACCEPTED")}, events={})
    ledger, _ = _with_clock(app)
    app._process_pending_fills()
    assert len(app.activity_status()["evidence_polling"]) == 1
    ledger["orders"]["one"]["state"] = "FILLED"
    app._process_pending_fills()
    assert app.activity_status()["evidence_polling"] == []


def test_unreadable_book_is_observable_without_confirming_or_polling():
    app = _app(orders={"one": _order("one", "ACCEPTED")}, events={"one": _event()})
    _with_clock(app)

    def unreadable():
        raise RuntimeError("secret database path")

    app._runtime.read_ledger = unreadable
    app._process_pending_fills()
    assert app.activity_status()["last_error"] == "FILL_LEDGER_READ_FAILED"
    assert app._runtime.confirms == []
    assert app._event_resolver.seen == []
    assert "secret" not in repr(app.activity_status())
