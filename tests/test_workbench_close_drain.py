from __future__ import annotations

from threading import Event, RLock, Thread
from uuid import uuid4

import pytest

from aq_next.paper_resource_close import PaperCloseAdmission
from aq_next.workbench import Workbench


class _Runner:
    def __init__(self, state):
        self.state = state

    def status(self, _run_id):
        return {"status": self.state}


def _workbench(gate, records):
    value = object.__new__(Workbench)
    value._close_admission = gate
    value._lock = RLock()
    value._close_workers = records
    value._profile_lease = None
    value._close_drain_latched = False
    return value


def test_drain_uses_one_generation_deadline_and_tracks_actual_thread_exit():
    gate = PaperCloseAdmission()
    generation, deadline = gate.begin_generation(str(uuid4()), 0.05)
    entered = Event()
    release = Event()
    stop = Event()
    runner = _Runner("RUNNING")

    def blocked_driver():
        entered.set()
        release.wait(2.0)
        runner.state = "STOPPED"

    thread = Thread(target=blocked_driver)
    thread.start()
    record = {
        "runner": runner,
        "backtest_id": "run-1",
        "thread": thread,
        "stop_event": stop,
        "stop_sent": False,
        "deduplicated": False,
        "submission_state": "COMMITTED",
        "lease_scope_status": "NOT_APPLICABLE",
    }
    workbench = _workbench(gate, {"run-1": record})
    assert entered.wait(1.0)

    first = workbench.drain_workers_bounded(close_generation=generation, deadline=deadline)
    assert first.state == "BUSY"
    assert first.running_threads == 1
    assert first.reason_code == "PAPER_CLOSE_DEADLINE"
    assert stop.is_set()
    assert record["stop_sent"] is True

    release.set()
    thread.join(timeout=1.0)
    retry_deadline = gate.issue_retry_deadline(generation, 1.0)
    final = workbench.drain_workers_bounded(
        close_generation=generation, deadline=retry_deadline
    )
    assert final.state == "DRAINED"
    assert final.running_threads == 0
    assert final.nonterminal_runs == 0
    assert final.worker_count == 1


def test_workbench_bounded_drain_requires_deadline_before_stop_or_latch():
    gate = PaperCloseAdmission()
    generation, _deadline = gate.begin_generation(str(uuid4()), 1.0)
    stop = Event()
    runner = _Runner("RUNNING")
    record = {
        "runner": runner,
        "backtest_id": "run-1",
        "thread": None,
        "stop_event": stop,
        "stop_sent": False,
        "deduplicated": False,
        "submission_state": "COMMITTED",
        "lease_scope_status": "NOT_APPLICABLE",
    }
    workbench = _workbench(gate, {"run-1": record})

    with pytest.raises(ValueError, match="PAPER_CLOSE_CAPABILITY_INVALID"):
        workbench.drain_workers_bounded(
            close_generation=generation, deadline=None
        )

    assert not stop.is_set()
    assert record["stop_sent"] is False
    assert workbench._close_drain_latched is False


def test_deduplicated_helper_exit_does_not_prove_original_run_terminal():
    gate = PaperCloseAdmission()
    generation, deadline = gate.begin_generation(str(uuid4()), 1.0)
    runner = _Runner("RUNNING")
    original_thread = Thread(target=lambda: None)
    original_thread.start()
    original_thread.join()
    helper_thread = Thread(target=lambda: None)
    helper_thread.start()
    helper_thread.join()
    records = {
        "original": {
            "runner": runner,
            "backtest_id": "same-run",
            "thread": original_thread,
            "stop_event": Event(),
            "stop_sent": True,
            "deduplicated": False,
            "submission_state": "COMMITTED",
            "lease_scope_status": "NOT_APPLICABLE",
        },
        "dedupe": {
            "runner": runner,
            "backtest_id": "same-run",
            "thread": helper_thread,
            "stop_event": Event(),
            "stop_sent": True,
            "deduplicated": True,
            "submission_state": "DEDUPLICATED",
            "lease_scope_status": "NOT_APPLICABLE",
        },
    }
    status = _workbench(gate, records).drain_workers_bounded(
        close_generation=generation, deadline=deadline
    )
    assert status.state == "BUSY"
    assert status.nonterminal_runs == 1
    assert status.reason_code == "RUNNER_NONTERMINAL"
