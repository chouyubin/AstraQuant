"""Config6 App inference probe forwarding; owner behavior remains authoritative."""
from dataclasses import replace
from threading import Event, Thread
from time import monotonic, sleep

import pytest

import aq_next.paper_runtime_resources as resources_module
from aq_next._paper_model_qualification import InferenceQualificationProbeReport
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
import aq_next.providers.budgeted as budgeted_module
from test_paper_application_config6_static_open import (
    _assert_profile_unchanged,
    _make_account,
    _profile_observation,
)


def _prepare_paused_static_app(tmp_path, monkeypatch, *, stop_workers):
    profile, lease, bootstrap, _body = _make_account(
        tmp_path, monkeypatch, "inference-probe-app",
    )
    calls = []

    def unavailable_clock(*args, **kwargs):
        del args, kwargs
        raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_TEST_UNAVAILABLE")

    def forbidden(*args, **kwargs):
        del args, kwargs
        calls.append("external")
        raise AssertionError("the probe bridge test must not call a model or data service")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
    monkeypatch.setattr(ObservedPaperMarketData, "probe", forbidden)
    monkeypatch.setattr(ObservedPaperMarketData, "snapshot", forbidden)
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry, "issue_phase_evidence", forbidden,
    )
    monkeypatch.setattr(budgeted_module, "_default_opener", forbidden)

    try:
        bootstrap.open_paper_application(command_key="inference-probe-open")
        app = bootstrap.paper_application
        if stop_workers:
            # Some cases need a deterministic no-write boundary. A separate
            # live-worker case proves that ordinary paused workers can remain
            # alive while the probe enters during an idle pump interval.
            app._scheduler_stop.set()
            app._scheduler_wake.set()
            app._research_stop.set()
            app._research_wake.set()
            for worker in (app._scheduler_thread, app._research_thread):
                if worker is not None and worker.is_alive():
                    worker.join(timeout=5)
                    assert not worker.is_alive()
        bootstrap.bind_execution_policy(command_key="inference-probe-bind")
        app.control(command_key="inference-probe-pause", action="PAUSE")
        assert app._scheduler.status()["plan_state"] == "PAUSED"
        return profile, lease, bootstrap, app, bootstrap._paper_resources, calls
    except BaseException:
        try:
            bootstrap.close()
        finally:
            lease.close()
        raise


def _close_static_fixture(prepared):
    _profile, lease, bootstrap, _app, _resources, _calls = prepared
    try:
        bootstrap.close()
    finally:
        lease.close()


@pytest.fixture
def paused_static_app(tmp_path, monkeypatch):
    prepared = _prepare_paused_static_app(tmp_path, monkeypatch, stop_workers=True)
    try:
        yield prepared
    finally:
        _close_static_fixture(prepared)


@pytest.fixture
def live_paused_static_app(tmp_path, monkeypatch):
    prepared = _prepare_paused_static_app(tmp_path, monkeypatch, stop_workers=False)
    try:
        yield prepared
    finally:
        _close_static_fixture(prepared)


def _report(state="UNKNOWN"):
    return InferenceQualificationProbeReport(
        state=state,
        task_id="probe-task",
        run_id=None,
        reason_codes=("PAPER_INFERENCE_QUALIFICATION_NOT_READY",),
    )


def test_probe_forwards_original_bindings_and_same_key_to_owner_without_profile_changes(
    paused_static_app, monkeypatch,
):
    profile, lease, _bootstrap, app, resources, forbidden_calls = paused_static_app
    report = _report()
    calls = []

    def owner_probe(**kwargs):
        calls.append(kwargs)
        return report

    monkeypatch.setattr(resources, "qualify_model_inference", owner_probe)
    monkeypatch.setattr(
        app, "status", lambda: pytest.fail("inference probe must not call App.status"),
    )
    monkeypatch.setattr(
        app, "_risk_settlement_tick",
        lambda **_kwargs: pytest.fail("inference probe must not settle risk"),
    )
    before = _profile_observation(profile, lease)

    first = app.qualify_model_inference(command_key="same-probe-key")
    second = app.qualify_model_inference(command_key="same-probe-key")

    assert first == report.as_dict() == second
    assert first["state"] == "UNKNOWN"
    assert first["broker_capability"] is False
    assert first["live_capability"] is False
    assert len(calls) == 2
    for forwarded in calls:
        assert forwarded["application"] is app
        assert forwarded["profile_lease"] is lease
        assert forwarded["execution_policy"] is app.spec.policy
        assert forwarded["command_key"] == "same-probe-key"
    _assert_profile_unchanged(profile, lease, before)
    assert forbidden_calls == []


def test_probe_can_enter_during_a_normal_live_paused_worker_idle_interval(
    live_paused_static_app, monkeypatch,
):
    _profile, _lease, _bootstrap, app, resources, forbidden_calls = live_paused_static_app
    pump = app._scheduler_thread
    research = app._research_thread
    assert pump is not None and pump.is_alive()
    assert research is not None and research.is_alive()
    assert not app._scheduler_stop.is_set()
    assert not app._research_stop.is_set()

    report = _report()
    calls = []

    def owner_probe(**kwargs):
        calls.append(kwargs)
        assert app._scheduler_iteration_active == 0
        assert app._active_research_dispatches == 0
        assert app._research_dispatch_claimed is False
        assert pump.is_alive() and research.is_alive()
        return report

    monkeypatch.setattr(resources, "qualify_model_inference", owner_probe)
    deadline = monotonic() + 5
    while True:
        try:
            result = app.qualify_model_inference(command_key="live-idle-worker")
            break
        except PaperApplicationError as exc:
            if exc.code != "PAPER_INFERENCE_QUALIFICATION_NOT_QUIESCENT":
                raise
            if monotonic() >= deadline:
                raise AssertionError("the normal paused workers never reached an idle interval") from exc
            sleep(0.02)

    assert result == report.as_dict()
    assert len(calls) == 1
    assert calls[0]["application"] is app
    assert calls[0]["profile_lease"] is app._profile_lease
    assert pump.is_alive() and research.is_alive()
    assert forbidden_calls == []


def test_probe_rejects_wrong_dto_and_preserves_owner_exception(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    monkeypatch.setattr(resources, "qualify_model_inference", lambda **_kwargs: {"state": "QUALIFIED"})
    with pytest.raises(PaperApplicationError) as rejected:
        app.qualify_model_inference(command_key="wrong-dto")
    assert rejected.value.code == "PAPER_INFERENCE_QUALIFICATION_REPORT_INVALID"

    failure = PaperRuntimeResourceError("OWNER_PROBE_FAILURE")

    def raise_owner_failure(**_kwargs):
        raise failure

    monkeypatch.setattr(resources, "qualify_model_inference", raise_owner_failure)
    with pytest.raises(PaperRuntimeResourceError) as raised:
        app.qualify_model_inference(command_key="original-exception")
    assert raised.value is failure


def test_probe_rejects_owner_config_and_inflight_dispatch_mismatches(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    forwarded = []
    monkeypatch.setattr(
        resources, "qualify_model_inference",
        lambda **kwargs: forwarded.append(kwargs) or _report("QUALIFIED"),
    )

    original_resources = app._runtime_qualification_resources
    app._runtime_qualification_resources = object()
    with pytest.raises(PaperApplicationError) as wrong_owner:
        app.qualify_model_inference(command_key="wrong-owner")
    assert wrong_owner.value.code == "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"
    app._runtime_qualification_resources = original_resources

    original_digest = app._account_configuration_digest
    app._account_configuration_digest = "0" * 64
    with pytest.raises(PaperApplicationError) as wrong_digest:
        app.qualify_model_inference(command_key="wrong-digest")
    assert wrong_digest.value.code == "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"
    app._account_configuration_digest = original_digest

    original_spec = app._spec
    app._spec = replace(original_spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/5")
    with pytest.raises(PaperApplicationError) as wrong_schema:
        app.qualify_model_inference(command_key="wrong-schema")
    assert wrong_schema.value.code == "PAPER_RUNTIME_QUALIFICATION_CONFIG_REQUIRED"
    app._spec = original_spec

    app._active_research_dispatches = 1
    with pytest.raises(PaperApplicationError) as in_flight:
        app.qualify_model_inference(command_key="dispatch-in-flight")
    assert in_flight.value.code == "PAPER_INFERENCE_QUALIFICATION_NOT_QUIESCENT"
    app._active_research_dispatches = 0
    assert forwarded == []


def test_probe_rejects_an_active_schedule_before_owner_call(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    forwarded = []
    monkeypatch.setattr(
        app._scheduler,
        "status",
        lambda: {"plan_state": "ACTIVE", "last_task": None},
    )
    monkeypatch.setattr(
        resources, "qualify_model_inference",
        lambda **kwargs: forwarded.append(kwargs) or _report("QUALIFIED"),
    )

    with pytest.raises(PaperApplicationError) as rejected:
        app.qualify_model_inference(command_key="active-schedule")

    assert rejected.value.code == "PAPER_INFERENCE_QUALIFICATION_SCHEDULE_NOT_PAUSED"
    assert forwarded == []


def test_control_waits_for_an_admitted_probe_then_runs(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    entered = Event()
    release = Event()
    control_done = Event()
    probe_results = []
    control_results = []
    control_errors = []

    def blocked_probe(**_kwargs):
        entered.set()
        assert release.wait(5)
        return _report()

    def control_application():
        try:
            control_results.append(
                app.control(command_key="serialized-control", action="PAUSE")
            )
        except Exception as exc:
            control_errors.append(exc)
        finally:
            control_done.set()

    monkeypatch.setattr(resources, "qualify_model_inference", blocked_probe)
    probe = Thread(
        target=lambda: probe_results.append(
            app.qualify_model_inference(command_key="control-race")
        ),
    )
    probe.start()
    try:
        assert entered.wait(5)
        control = Thread(target=control_application)
        control.start()
        assert not control_done.wait(0.1)
    finally:
        release.set()
        probe.join(timeout=5)
        if "control" in locals():
            control.join(timeout=5)

    assert not probe.is_alive()
    assert "control" in locals() and not control.is_alive()
    assert probe_results == [_report().as_dict()]
    assert control_results and control_errors == []


def test_probe_rejects_an_already_running_scheduler_pass(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    entered = Event()
    release = Event()

    def blocked_pass():
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr(app, "_scheduler_iteration_body_impl", blocked_pass)
    monkeypatch.setattr(
        resources, "qualify_model_inference",
        lambda **_kwargs: pytest.fail("in-flight scheduler pass reached owner probe"),
    )
    pump = Thread(target=app._scheduler_iteration_body)
    pump.start()
    try:
        assert entered.wait(5)
        with pytest.raises(PaperApplicationError) as rejected:
            app.qualify_model_inference(command_key="pump-in-flight")
        assert rejected.value.code == "PAPER_INFERENCE_QUALIFICATION_NOT_QUIESCENT"
    finally:
        release.set()
        pump.join(timeout=5)
    assert not pump.is_alive()


def test_close_waits_for_an_admitted_inference_probe(paused_static_app, monkeypatch):
    _profile, _lease, _bootstrap, app, resources, _calls = paused_static_app
    entered = Event()
    release = Event()
    close_done = Event()
    probe_results = []
    close_errors = []

    def blocked_probe(**_kwargs):
        entered.set()
        assert release.wait(5)
        return _report()

    def close_application():
        try:
            app.close()
        except Exception as exc:  # surfaced in the calling thread
            close_errors.append(exc)
        finally:
            close_done.set()

    monkeypatch.setattr(resources, "qualify_model_inference", blocked_probe)
    probe = Thread(
        target=lambda: probe_results.append(
            app.qualify_model_inference(command_key="close-race")
        ),
    )
    probe.start()
    try:
        assert entered.wait(5)
        close = Thread(target=close_application)
        close.start()
        assert not close_done.wait(0.1)
    finally:
        release.set()
        probe.join(timeout=5)
        if "close" in locals():
            close.join(timeout=5)
    assert not probe.is_alive()
    assert "close" in locals() and not close.is_alive()
    assert probe_results == [_report().as_dict()]
    assert close_errors == []
