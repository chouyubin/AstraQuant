from __future__ import annotations

import os
import threading
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication
from aq_next.paper_background_host import (
    BackgroundHostRecord,
    HostTransitionJournal,
    WindowsHostTransitionMonitor,
    _power_transition_kind,
    _session_transition_kind,
)


def _owner() -> BackgroundHostRecord:
    return BackgroundHostRecord(
        profile_digest="a" * 64,
        instance_id="b" * 32,
        process_id=os.getpid(),
        url="http://127.0.0.1:43127",
    )


def test_windows_power_and_session_events_remain_distinct():
    assert _power_transition_kind(0x0004) == "SUSPEND_BEGIN"
    assert _power_transition_kind(0x0006) == "RESUME"
    assert _power_transition_kind(0x0007) == "RESUME"
    assert _power_transition_kind(0x0012) == "RESUME"
    assert _power_transition_kind(0x000A) is None
    assert _power_transition_kind(True) is None

    assert _session_transition_kind(0x0007) == "SESSION_LOCK"
    assert _session_transition_kind(0x0008) == "SESSION_UNLOCK"
    assert _session_transition_kind(0x0004) is None
    assert _session_transition_kind(False) is None


def test_transition_journal_binds_events_to_one_host_and_latches_recovery():
    owner = _owner()
    journal = HostTransitionJournal(owner)

    initial = journal.snapshot()
    assert initial["schema"] == "AQN-PAPER-HOST-TRANSITIONS/1"
    assert initial["profile_digest"] == owner.profile_digest
    assert initial["instance_id"] == owner.instance_id
    assert initial["process_id"] == owner.process_id
    assert initial["startup_check_required"] is True
    assert initial["recovery_required"] is False
    assert initial["recovery_generation"] == 1
    assert initial["events"][0]["kind"] == "PROCESS_START"

    suspend = journal.observe(
        "SUSPEND_BEGIN", source_event="WM_POWERBROADCAST:0x4",
    )
    assert suspend is not None
    assert suspend.kind == "SUSPEND_BEGIN"
    assert journal.snapshot()["recovery_generation"] == 2
    assert journal.snapshot()["power_state"] == "SUSPEND_REQUESTED"

    resume = journal.observe(
        "RESUME", source_event="WM_POWERBROADCAST:0x12",
    )
    duplicate_resume = journal.observe(
        "RESUME", source_event="WM_POWERBROADCAST:0x7",
    )
    assert resume is not None
    assert duplicate_resume is None

    locked = journal.observe(
        "SESSION_LOCK", source_event="WM_WTSSESSION_CHANGE:0x7", session_id=3,
    )
    unlocked = journal.observe(
        "SESSION_UNLOCK", source_event="WM_WTSSESSION_CHANGE:0x8", session_id=3,
    )
    assert locked is not None and unlocked is not None

    snapshot = journal.snapshot()
    assert snapshot["power_state"] == "RECOVERY_REQUIRED"
    assert snapshot["recovery_required"] is True
    assert snapshot["recovery_generation"] == 3
    assert snapshot["session_locked"] is False
    assert [event["kind"] for event in snapshot["events"]] == [
        "PROCESS_START",
        "SUSPEND_BEGIN",
        "RESUME",
        "SESSION_LOCK",
        "SESSION_UNLOCK",
    ]
    assert all(
        event["profile_digest"] == owner.profile_digest
        and event["instance_id"] == owner.instance_id
        and event["process_id"] == owner.process_id
        for event in snapshot["events"]
    )


def test_resume_without_observed_suspend_still_requires_recovery():
    journal = HostTransitionJournal(_owner())

    # Critical power recovery may arrive without a prior suspend notification.
    resume = journal.observe(
        "RESUME", source_event="WM_POWERBROADCAST:0x6",
    )

    assert resume is not None
    assert journal.snapshot()["recovery_required"] is True
    assert journal.snapshot()["power_state"] == "RECOVERY_REQUIRED"
    assert journal.snapshot()["recovery_generation"] == 2


def test_session_lock_events_do_not_advance_recovery_generation():
    journal = HostTransitionJournal(_owner())
    before = journal.snapshot()["recovery_generation"]

    journal.observe("SESSION_LOCK", source_event="WM_WTSSESSION_CHANGE:0x7", session_id=1)
    journal.observe("SESSION_UNLOCK", source_event="WM_WTSSESSION_CHANGE:0x8", session_id=1)

    assert journal.snapshot()["recovery_generation"] == before
    assert journal.snapshot()["recovery_required"] is False


def test_transition_journal_rejects_invalid_owner_or_event():
    with pytest.raises(ValueError, match="TRANSITION_OWNER_INVALID"):
        HostTransitionJournal(
            BackgroundHostRecord("not-a-digest", "b" * 32, os.getpid(), "http://127.0.0.1:43127")
        )

    journal = HostTransitionJournal(_owner())
    with pytest.raises(ValueError, match="TRANSITION_KIND_INVALID"):
        journal.observe("RESUME_LEDGER", source_event="test")
    with pytest.raises(ValueError, match="TRANSITION_SESSION_INVALID"):
        journal.observe("SESSION_LOCK", source_event="test", session_id=-1)


def test_transition_history_is_bounded_and_reports_truncation():
    journal = HostTransitionJournal(_owner())

    for index in range(80):
        event = "SESSION_LOCK" if index % 2 == 0 else "SESSION_UNLOCK"
        journal.observe(event, source_event=f"test:{index}", session_id=1)

    snapshot = journal.snapshot()
    assert snapshot["history_truncated"] is True
    assert len(snapshot["events"]) == 64
    assert snapshot["sequence"] == 81


def test_native_monitor_owner_binding_and_cleanup_with_injected_runner():
    journal = HostTransitionJournal(_owner())
    ready = threading.Event()

    def runner(monitor):
        monitor._mark_native_ready()
        ready.set()
        monitor._stop.wait(2.0)

    monitor = WindowsHostTransitionMonitor(journal, native_runner=runner)
    monitor.start(timeout=1.0)
    assert ready.wait(0.5)
    assert monitor.status()["state"] == "RUNNING"

    monitor.close(timeout=1.0)

    assert monitor.status()["state"] == "STOPPED"
    assert journal.snapshot()["recovery_required"] is False


@pytest.mark.parametrize("plan_state", ["PAUSED", "STOPPED"])
def test_application_pump_runs_only_exact_receipts_before_a_failed_recovery_gate(plan_state):
    from aq_next.paper_application import PaperApplication

    app = PaperApplication.__new__(PaperApplication)
    actions = []
    app._host_recovery_pending = lambda: True
    app._process_pending_fills = lambda *, receipt_first_only=False: actions.append(
        ("fills", receipt_first_only)
    )
    app._ensure_host_recovery_current = lambda: {
        "validated": False, "code": "PAPER_HOST_RECOVERY_SLEEP_PENDING",
    }
    app._record_scheduler_error = lambda code: actions.append(("scheduler_error", code))
    app._risk_components = None
    app._safe15_observe_due = lambda reading: actions.append(("safe15", reading))

    class Scheduler:
        state = plan_state

        def control(self, *_args, **_kwargs):
            actions.append(("control", "must-not-run"))

        def tick(self, *_args, **_kwargs):
            actions.append(("tick", "must-not-run"))

    app._scheduler = Scheduler()

    PaperApplication._scheduler_iteration_body(app)

    assert actions == [
        ("fills", True),
        ("scheduler_error", "PAPER_HOST_RECOVERY_SLEEP_PENDING"),
    ]
    assert app._scheduler.state == plan_state


def test_recovery_barrier_preserves_accepted_order_terms_for_the_existing_fill_owner():
    from datetime import datetime, timedelta, timezone

    from aq_next.paper_application import PaperApplication
    from aq_next.persistence.ledger import ClockReading

    app = PaperApplication.__new__(PaperApplication)
    actions = []
    needs_check = [True]
    accepted_terms = {"limit_price": "10.00", "quantity": 100}
    pending_order = {"terms": accepted_terms}
    reading = ClockReading(
        datetime.now(timezone.utc),
        datetime.now(timezone.utc) + timedelta(milliseconds=1),
        "CONTROLLED_TEST_CLOCK",
    )
    app._host_recovery_pending = lambda: needs_check[0]

    def ensure_recovery():
        if needs_check[0]:
            actions.append("validate-host")
            needs_check[0] = False
        return {"validated": True, "code": None}

    def process_fills(*, receipt_first_only=False):
        if receipt_first_only:
            actions.append("receipt-first")
            return
        assert pending_order["terms"] is accepted_terms
        actions.append(("settle-existing", pending_order["terms"]["limit_price"]))

    app._ensure_host_recovery_current = ensure_recovery
    app._process_pending_fills = process_fills
    app._risk_settlement_tick = lambda **_kwargs: actions.append("risk-settlement")
    app._risk_next_day_recheck = lambda: actions.append("next-day-check")
    app._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(clock=lambda: reading),
    )
    app._spec = SimpleNamespace(trusted_clock_ready=True, universe_mode=None, research_mode=None)
    app._close_research_quiesced = True
    app._safe15_observe_due = lambda _reading: actions.append("safe15")
    app._risk_components = None

    PaperApplication._scheduler_iteration_body(app)

    assert actions == [
        "receipt-first",
        "validate-host",
        ("settle-existing", "10.00"),
        "risk-settlement",
        "next-day-check",
        "safe15",
    ]
    assert pending_order["terms"] is accepted_terms


def test_application_does_not_accept_a_generation_that_changes_during_preflight():
    from aq_next.paper_application import PaperApplication

    app = PaperApplication.__new__(PaperApplication)
    app._host_recovery_lock = threading.Lock()
    app._host_recovery_verified_generation = 0
    journal = object()
    state = {"snapshot": {"recovery_generation": 4, "recovery_required": True}}
    app._host_recovery_observation = lambda: (journal, state["snapshot"])

    def change_generation_during_check():
        state["snapshot"] = {"recovery_generation": 5, "recovery_required": True}

    app._host_recovery_preflight = change_generation_during_check
    result = PaperApplication._ensure_host_recovery_current(app)

    assert result["validated"] is False
    assert result["code"] == "PAPER_HOST_RECOVERY_GENERATION_CHANGED"
    assert app._host_recovery_verified_generation == 0


def test_receipt_only_fill_pass_reuses_the_original_key_without_reading_current_ledger():
    from aq_next.data.paper_market_data import PhaseOrderResolutionV2
    from aq_next.paper_application import PaperApplication

    app = PaperApplication.__new__(PaperApplication)
    app._lock = threading.RLock()
    app._fill_diagnostics_lock = threading.RLock()
    app._fill_errors = {}
    app._pending_fill_evidence = {}
    app._evidence_backoff = object()
    resolution = object.__new__(PhaseOrderResolutionV2)
    object.__setattr__(resolution, "order_id", "order-1")
    object.__setattr__(resolution, "evidence_result", SimpleNamespace(status="NO_EVENT"))
    app._pending_phase_confirmations = {"order-1": ("original-command-key", resolution)}
    calls = []

    class Runtime:
        def confirm_phase_order_v2(self, *, command_key, order_id, resolution):
            calls.append((command_key, order_id, resolution))
            return {"order_id": order_id, "result": {"status": "CONFIRMED"}}

        def read_ledger(self):
            raise AssertionError("receipt-only pass must stop before current Ledger state")

    app._runtime = Runtime()
    PaperApplication._process_pending_fills(app, receipt_first_only=True)

    assert len(calls) == 1
    assert calls[0][0] == "original-command-key"
    assert calls[0][1] == "order-1"
    assert app._pending_phase_confirmations == {}


