"""Collector/model concurrency: one live automatic research run must not revoke
the independent NEWS collector, while execution, manual orders and operator
interventions stay strict.

The collector ``check()`` inside ``prepare_personal_research_sources`` is the
single opt-in user of the gate's concurrent-research relaxation; every other
control check keeps the default and the original refusal.
"""
import socket
from threading import Event, Thread

import pytest

from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from aq_next.persistence.ledger import LedgerError
from test_personal_research_source import personal_source  # noqa: F401 (fixture)
from test_personal_research_task_permit import (  # noqa: F401 (fixtures)
    personal_task_case, personal_task_clock,
)
from test_personal_source_preparation import (  # noqa: F401 (shared controlled seam)
    PERSONAL_NEWS, SELECTED, _prepare, _transport,
)


@pytest.fixture(autouse=True)
def controlled_transports_only(monkeypatch):
    """No test here may reach a real socket."""
    attempts = []

    def forbidden(*_args, **_kwargs):
        attempts.append(True)
        raise AssertionError("External transport is forbidden in concurrency tests")

    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(socket, "getaddrinfo", forbidden)
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)
    monkeypatch.setattr(socket.socket, "sendto", forbidden)
    yield
    assert attempts == [], "An unconfigured transport attempted to leave the controlled fixture"


def _owner(case):
    return case.resources._issued_runtime_qualification_owner()


class _ConcurrentResearchRun:
    """Hold one real automatic research permit on a foreign thread.

    This reproduces the production arrangement: the scheduler tick owns the
    ``automatic_run()`` permit on its own thread while the source worker thread
    collects. The permit is thread-local, so the collector thread holds none.
    """

    HOLD_SECONDS = 180.0

    def __init__(self, gate):
        self.gate, self.permit = gate, None
        self.entered, self.release, self.finished = Event(), Event(), Event()
        self.failure = None
        self.thread = Thread(target=self._work, name="controlled-research-run")

    def _work(self):
        try:
            with self.gate.automatic_run() as permit:
                if permit is None:
                    raise AssertionError("gate refused the controlled research run")
                self.permit = permit
                self.entered.set()
                if not self.release.wait(self.HOLD_SECONDS):
                    raise AssertionError("controlled research run was not released")
                # The collector must not have revoked this permit: same epoch,
                # still the run id registered by this thread.
                self.gate.assert_permit(permit)
        except BaseException as exc:  # noqa: BLE001 - re-raised on the owner thread
            self.failure = exc
        finally:
            self.finished.set()

    def __enter__(self):
        self.thread.start()
        assert self.entered.wait(60), "controlled research run never started"
        assert self.failure is None, self.failure
        return self

    def __exit__(self, *_exc):
        self.release.set()
        assert self.finished.wait(60), "controlled research run did not finish"
        self.thread.join(60)
        if self.failure is not None:
            raise self.failure
        return False


@PERSONAL_NEWS
def test_original_collector_prepares_news_while_research_run_is_in_flight(personal_task_case, monkeypatch):
    case = personal_task_case
    gate, active = case.app._intervention_gate, []
    before = case.app._runtime._ledger.snapshot()

    def during_collection():
        # Reached from the acquisition seam, i.e. while NEWS is being fetched.
        assert gate.has_active_runs() is True, "the research run vanished during collection"
        assert gate.current_permit() is None, "the collector thread holds no permit"
        active.append(True)

    wire = _transport(case, monkeypatch, after_metadata=during_collection)
    with _ConcurrentResearchRun(gate) as run:
        epoch = run.permit.epoch
        assert gate.has_active_runs() is True
        assert gate.current_permit() is None  # this thread holds no permit
        result = _prepare(case)
    assert active == [True]
    report = result["news_preparation"]
    assert set(report) == {"request_id", "requested_instrument_ids", "prepared",
                           "unprepared_instrument_ids", "reason_code"}
    assert report["requested_instrument_ids"] == list(SELECTED)
    assert len(report["prepared"]) == 1 and report["prepared"][0]["instrument_id"] == SELECTED[0]
    assert report["unprepared_instrument_ids"] == [SELECTED[1]]
    assert wire.calls == ["fetch", "parse"]
    assert run.failure is None and gate.has_active_runs() is False
    assert gate._epoch == epoch, "collection must not advance the intervention epoch"
    assert case.app._runtime._ledger.snapshot() == before


@PERSONAL_NEWS
def test_gate_keeps_refusing_active_run_without_the_collector_opt_in(personal_task_case):
    case = personal_task_case
    gate = case.app._intervention_gate
    lifecycle = _owner(case)._inference_qualification

    def refused(**kwargs):
        with pytest.raises(LedgerError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            gate._assert_personal_control_current(None, require_automatic=False, **kwargs)

    with _ConcurrentResearchRun(gate):
        refused()  # unchanged default behaviour for a live foreign run
        refused(concurrent_research=False)
        # Only the collector's explicit opt-in ignores that run.
        gate._assert_personal_control_current(None, require_automatic=False,
                                              concurrent_research=True)
        # Execution still requires its own automatic permit.
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            lifecycle._personal_control(case.app, require_automatic=True)
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            lifecycle._personal_control(case.app, require_automatic=True, source_refresh_barrier=False)


@PERSONAL_NEWS
def test_manual_order_control_still_rejects_concurrent_research_run(personal_task_case):
    case = personal_task_case
    gate = case.app._intervention_gate
    owner = _owner(case)
    assert owner._personal_manual_control(case.app) is not None  # quiet baseline
    with _ConcurrentResearchRun(gate):
        with pytest.raises(PaperRuntimeQualificationError,
                           match="PERSONAL_MANUAL_ORDER_CONTROL_CHANGED"):
            owner._personal_manual_control(case.app)


@PERSONAL_NEWS
def test_collector_opt_in_does_not_ignore_a_pending_intervention(personal_task_case, monkeypatch):
    case = personal_task_case
    wire = _transport(case, monkeypatch)
    gate = case.app._intervention_gate
    before = case.app._runtime._ledger.snapshot()
    with gate.intervention("controlled-concurrency-pause", "PAUSE", {}):
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            _prepare(case)
    assert wire.calls == []  # refused before any acquisition started
    assert case.app._runtime._ledger.snapshot() == before
