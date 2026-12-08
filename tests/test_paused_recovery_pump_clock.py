"""Exercise the original pump dispatch without opening a Paper profile."""

from datetime import datetime, timedelta, timezone
from threading import Event, RLock, current_thread
from types import MappingProxyType, SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication
from aq_next.paper_scheduler import BoundedClock, PaperSchedulerError, _team_recovery_projection
from aq_next.persistence.ledger import ClockReading


_TIME = datetime(2026, 11, 24, 8, 55, tzinfo=timezone.utc)
_UPPER = _TIME + timedelta(seconds=1)
_ORIGIN = "CONTROLLED_PUMP_CLOCK"
_CONFIG7 = "AQN-PAPER-ACCOUNT-CONFIG/7"
_SUBJECT = MappingProxyType({"subject_id": "controlled-subject"})


class _RecoveryProjection(dict):
    def __init__(self, status, subject, due_at):
        super().__init__(_team_recovery_projection())
        self.update(status=status, subject=subject, next_attempt_at=due_at)
        self.reads = []

    def get(self, key, default=None):
        self.reads.append(key)
        return super().get(key, default)


def _pump_app(recovery, *, plan="PAUSED", new_enabled=False, schema=_CONFIG7):
    app = PaperApplication.__new__(PaperApplication)
    app._scheduler_thread = current_thread()
    app._lock = RLock()
    app._closed = app._closing = False
    app._active_research_dispatches = 0
    app._research_dispatch_claimed = False
    app._research_stop = Event()
    app._research_wake = Event()
    app._research_thread = SimpleNamespace(is_alive=lambda: True)
    app._prepare_host_recovery = lambda: {"validated": True}
    app._spec = SimpleNamespace(
        account_configuration_schema=schema, trusted_clock_ready=False,
        schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    book = MappingProxyType({"new_enabled": new_enabled, "tail_enabled": True, "version": 5})
    app._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: book))
    scheduler_reads = []

    def status():
        scheduler_reads.append("plan")
        return {"plan_state": plan}

    def team_recovery_status():
        scheduler_reads.append("recovery")
        return recovery

    app._scheduler = SimpleNamespace(status=status, team_recovery_status=team_recovery_status)
    return app, book, scheduler_reads


@pytest.mark.parametrize("status, subject", [
    ("INACTIVE", None), ("WAITING", None), ("PENDING", "not-a-mapping"),
    ("RESUMED", _SUBJECT), ("EMERGENCY_STOP_BLOCKED", None),
])
def test_paused_tick_without_eligible_subject_does_not_consult_due_time_or_trust(status, subject):
    recovery = _RecoveryProjection(status, subject, _TIME.isoformat())
    app, book, scheduler_reads = _pump_app(recovery)
    clock = BoundedClock(_TIME, _UPPER, _ORIGIN, trusted=False)

    assert app.tick(clock) == {"status": "PAUSED", "task_key": None}
    assert "next_attempt_at" not in recovery.reads
    assert scheduler_reads == ["plan", "recovery"]
    assert not app._research_wake.is_set()
    assert app._runtime._ledger.snapshot() is book


@pytest.mark.parametrize("trusted, bound_seconds, code", [
    (False, 1, "CLOCK_NOT_TRUSTED"), (True, 2, "CLOCK_UNCERTAINTY_EXCEEDED"),
])
def test_eligible_paused_recovery_still_checks_actual_clock_before_future_due_comparison(trusted, bound_seconds, code):
    recovery = _RecoveryProjection("WAITING", _SUBJECT, (_TIME + timedelta(minutes=5)).isoformat())
    app, _, _ = _pump_app(recovery, schema="AQN-PAPER-ACCOUNT-CONFIG/6")
    clock = BoundedClock(_TIME, _TIME + timedelta(seconds=bound_seconds), _ORIGIN, trusted=trusted)

    with pytest.raises(PaperSchedulerError) as rejected:
        app.tick(clock)
    assert rejected.value.code == code
    assert not app._research_wake.is_set()


@pytest.mark.parametrize("status", ["PENDING", "WAITING", "EVALUATING", "RESUME_RECOMMENDED"])
def test_every_original_eligible_status_wakes_at_exact_trusted_upper_bound(status):
    recovery = _RecoveryProjection(status, _SUBJECT, _UPPER.isoformat())
    app, _, _ = _pump_app(recovery, schema="AQN-PAPER-ACCOUNT-CONFIG/6")

    assert app.tick(BoundedClock(_TIME, _UPPER, _ORIGIN)) == {
        "status": "RESEARCH_DISPATCH_PENDING", "task_key": None,
    }
    assert app._research_wake.is_set()


@pytest.mark.parametrize("due_at, expected", [
    (None, "RESEARCH_DISPATCH_PENDING"),
    ((_UPPER + timedelta(microseconds=1)).isoformat(), "PAUSED"),
    ("not-an-iso-date", "PAUSED"), (_TIME.replace(tzinfo=None).isoformat(), "PAUSED"),
])
def test_eligible_recovery_retains_undated_future_and_malformed_due_behavior(due_at, expected):
    app, _, _ = _pump_app(_RecoveryProjection("PENDING", _SUBJECT, due_at), schema="AQN-PAPER-ACCOUNT-CONFIG/6")

    assert app.tick(BoundedClock(_TIME, _UPPER, _ORIGIN)) == {"status": expected, "task_key": None}
    assert app._research_wake.is_set() is (expected == "RESEARCH_DISPATCH_PENDING")


@pytest.mark.parametrize("schema, new_enabled, plan, expected_reads, expected", [
    (_CONFIG7, False, "ACTIVE", ["plan"], "RESEARCH_DISPATCH_PENDING"),
    ("AQN-PAPER-ACCOUNT-CONFIG/6", False, "ACTIVE", ["plan"], "RESEARCH_DISPATCH_PENDING"),
    (None, True, "PAUSED", [], "RESEARCH_DISPATCH_PENDING"),
    (None, False, "ACTIVE", ["recovery"], "PAUSED"),
])
def test_active_and_new_enabled_dispatch_unchanged(schema, new_enabled, plan, expected_reads, expected):
    app, _, scheduler_reads = _pump_app(
        _team_recovery_projection(), schema=schema, new_enabled=new_enabled, plan=plan,
    )

    assert app.tick(BoundedClock(_TIME, _UPPER, _ORIGIN, trusted=False))["status"] == expected
    assert scheduler_reads == expected_reads
    assert app._research_wake.is_set() is (expected == "RESEARCH_DISPATCH_PENDING")


@pytest.mark.parametrize("eligible, blocked, expected_error", [
    (False, False, None), (True, False, "CLOCK_NOT_TRUSTED"),
    (False, True, "PAPER_HOST_RECOVERY_SLEEP_PENDING"),
])
def test_original_pump_keeps_fill_lane_first_and_only_removes_irrelevant_clock_error(eligible, blocked, expected_error):
    recovery = _RecoveryProjection("PENDING", _SUBJECT, None) if eligible else _team_recovery_projection()
    app, book, scheduler_reads = _pump_app(recovery)
    app._natural_observation_day = app._risk_components = None
    app._scheduler_error = "CLOCK_NOT_TRUSTED"
    events = []
    reading = ClockReading(_TIME, _UPPER, _ORIGIN)

    def read_clock():
        events.append("clock")
        return reading

    def tick(clock):
        events.append(("tick", clock.trusted))
        result = PaperApplication.tick(app, clock)
        events.append(result["status"])
        return result

    app._host_recovery_pending = lambda: blocked
    app._ensure_host_recovery_current = lambda: {
        "validated": not blocked, "code": "PAPER_HOST_RECOVERY_SLEEP_PENDING",
    }
    app._process_pending_fills = lambda *, receipt_first_only=False: events.append(("fills", receipt_first_only))
    app._risk_settlement_tick = lambda *, allow_external: events.append(("risk", allow_external))
    app._risk_next_day_recheck = lambda: events.append("next-day")
    app._runtime._ledger.clock = read_clock
    app._record_natural_observation_due = lambda _: None
    app._safe15_observe_due = lambda observed: events.append(("safe15", observed))
    app._queue_source_refresh_worker_wake = lambda _: False
    app.tick = tick

    app._scheduler_iteration_body()

    if blocked:
        assert events == [("fills", True)]
        assert scheduler_reads == []
    else:
        assert events == [
            ("fills", False), ("risk", True), "next-day", "clock", ("safe15", reading),
            ("tick", False), *([] if eligible else ["PAUSED"]),
        ]
        assert scheduler_reads == ["plan", "recovery"]
        assert app._natural_observation_clock_trusted is False
    assert app._scheduler_error == expected_error
    assert app._scheduler_iteration_active == 0
    assert app._spec.trusted_clock_ready is False
    assert not app._research_wake.is_set()
    assert app._runtime._ledger.snapshot() is book
