from __future__ import annotations

from threading import Event, Thread
from types import SimpleNamespace
from types import MappingProxyType
from uuid import uuid4

import pytest

from aq_next.paper_application import PaperApplication, PaperApplicationError
from aq_next.paper_resource_close import (
    PaperApplicationCloseProgress,
    PaperCloseAdmission,
)


def _bare_app_for_snapshot(gate, generation):
    application = object.__new__(PaperApplication)
    application._close_admission = gate
    application._close_generation = generation
    application._close_progress = PaperApplicationCloseProgress(
        schema="AQN-PAPER-APPLICATION-CLOSE/1",
        close_id=generation.close_id,
        generation=generation.generation,
        state="BUSY",
        phase="QUIESCING_RESEARCH",
        active_research_dispatches=0,
        active_application_write_scopes=0,
        pending_paper_orders=None,
        scheduler_pump_alive=True,
        research_worker_alive=False,
        resource_cursor_state="READY",
        resource_action_index=0,
        resource_action_count=1,
        remaining_seconds=1.0,
        reason_code="APP_WRITE_SCOPES_ACTIVE",
    )
    return application


def test_retained_application_close_is_fenced_and_status_is_cached():
    gate = PaperCloseAdmission()
    generation, _deadline = gate.begin_generation(str(uuid4()), 1.0)
    application = _bare_app_for_snapshot(gate, generation)

    status = application.status()
    assert isinstance(status, MappingProxyType)
    assert status["phase"] == "QUIESCING_RESEARCH"
    with pytest.raises(TypeError):
        status["phase"] = "CLOSED"
    with pytest.raises(PaperApplicationError) as failure:
        application.close()
    assert failure.value.code == "PAPER_CLOSE_ADMISSION_LATCHED"


def test_bounded_application_entry_requires_issued_deadline_before_latching():
    gate = PaperCloseAdmission()
    generation, _deadline = gate.begin_generation(str(uuid4()), 1.0)
    application = _bare_app_for_snapshot(gate, generation)
    application._close_deadline = None

    with pytest.raises(PaperApplicationError) as failure:
        application.quiesce_research_bounded(
            close_generation=generation, deadline=None
        )

    assert failure.value.code == "PAPER_CLOSE_CAPABILITY_INVALID"
    assert not getattr(application, "_closing", False)
    assert not getattr(application, "_close_research_quiesced", False)


def test_bounded_generation_cannot_race_an_in_progress_legacy_app_close():
    gate = PaperCloseAdmission()
    entered = Event()
    release = Event()
    application = object.__new__(PaperApplication)
    application._close_admission = gate
    application._close_legacy_impl = lambda: (entered.set(), release.wait(2.0))
    worker = Thread(target=application.close)
    worker.start()
    assert entered.wait(1.0)
    with pytest.raises(Exception) as failure:
        gate.begin_generation(str(uuid4()), 1.0)
    assert getattr(failure.value, "code", None) == "PAPER_BOOTSTRAP_CLOSE_BUSY"
    release.set()
    worker.join(timeout=1.0)
    assert not worker.is_alive()


def test_queued_scope_loses_after_latch_but_already_admitted_scope_can_finish():
    gate = PaperCloseAdmission()
    entered = Event()
    resume = Event()
    side_effects = []
    failures = []

    def queued_writer():
        try:
            with gate.enter("APPLICATION", "APP_WRITE") as scope:
                entered.set()
                assert resume.wait(2.0)
                scope.validate_entry()
                side_effects.append("must-not-run")
        except Exception as exc:
            failures.append(getattr(exc, "code", type(exc).__name__))

    worker = Thread(target=queued_writer)
    worker.start()
    assert entered.wait(1.0)
    generation, deadline = gate.begin_generation(str(uuid4()), 1.0)
    resume.set()
    worker.join(timeout=1.0)
    assert not worker.is_alive()
    assert side_effects == []
    assert failures == ["PAPER_CLOSE_ADMISSION_LATCHED"]
    assert gate.wait_for_external_quiescence(deadline, generation)

    finishing_gate = PaperCloseAdmission()
    admitted = Event()
    finish = Event()
    completed = []

    def admitted_writer():
        with finishing_gate.enter("APPLICATION", "APP_WRITE") as scope:
            scope.recheck()
            admitted.set()
            assert finish.wait(2.0)
            # A scope that passed its original-lock recheck remains counted
            # until its real operation exits, even after the latch is set.
            scope.recheck()
            completed.append("finished")

    active_worker = Thread(target=admitted_writer)
    active_worker.start()
    assert admitted.wait(1.0)
    gen2, deadline2 = finishing_gate.begin_generation(str(uuid4()), 1.0)
    finish.set()
    active_worker.join(timeout=1.0)
    assert not active_worker.is_alive()
    assert completed == ["finished"]
    assert finishing_gate.wait_for_external_quiescence(deadline2, gen2)


@pytest.mark.parametrize('close_fails', [False, True])
def test_quiesce_releases_local_discovery_without_claiming_paper_work(monkeypatch, close_fails):
    from aq_next.paper_runtime_resources import PaperRuntimeResources

    app = object.__new__(PaperApplication)
    app._validate_close_capability = lambda *_a, **_k: None
    app._close_admission = SimpleNamespace(wait_for_external_quiescence=lambda *_a: True)
    app._research_stop, app._research_wake = Event(), Event()
    app._source_stop, app._source_wake = Event(), Event()
    app._research_thread = app._source_thread = None
    app._source_dispatch_idle = Event()
    app._source_dispatch_idle.set()
    app._set_close_progress = lambda **values: SimpleNamespace(**values)
    resource = object.__new__(PaperRuntimeResources)
    app._runtime_qualification_resources = resource
    calls = []

    def release(_owner):
        calls.append('local discovery')
        if close_fails:
            raise RuntimeError('unavailable')

    monkeypatch.setattr(PaperRuntimeResources, '_cancel_saved_ifind_discoveries', release)
    result = app.quiesce_research_bounded(
        close_generation=object(), deadline=SimpleNamespace(remaining_seconds=lambda: 1.0))
    assert calls == ['local discovery']
    assert app._research_stop.is_set() and app._source_stop.is_set()
    assert result.state == ('BUSY' if close_fails else 'QUIESCED')
    assert result.reason == ('SOURCE_DISCOVERY_CLOSE_FAILED' if close_fails else None)
