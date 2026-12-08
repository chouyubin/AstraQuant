"""Original Config6 App/Bootstrap gates; isolated SOURCE/CONTROLLED evidence."""
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplicationError, _PolicyBoundGate
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
import aq_next.paper_runtime_resources as resources_module
import aq_next.providers.budgeted as budgeted_module
from aq_next.persistence.ledger import LedgerError
from aq_next.runtime import ApplicationRuntimeError
from test_paper_application_config6_static_open import _make_account


@pytest.fixture
def static_app(tmp_path, monkeypatch):
    profile, lease, bootstrap, body = _make_account(tmp_path, monkeypatch, 'qualification-app')
    calls = []

    def no_clock(*args, **kwargs):
        raise PaperRuntimeResourceError('PAPER_TRUSTED_CLOCK_TEST_UNAVAILABLE')

    def forbidden(*args, **kwargs):
        calls.append('external')
        raise AssertionError('static qualification must not probe a service')

    def forbidden_market_access(*args, **kwargs):
        del args, kwargs
        calls.append('market-read')
        raise AssertionError('static qualification must not read market data')

    monkeypatch.setattr(resources_module, 'WindowsNtpClock', no_clock)
    monkeypatch.setattr(resources_module, '_verify_model_inference', forbidden)
    # CONFIG/6 may bind its exact lazy owner at open; that is not source use.
    # Keep owner construction real, but turn every data/event/model transport
    # boundary into a sentinel so this fixture proves open/status stay local.
    monkeypatch.setattr(ObservedPaperMarketData, 'probe', forbidden_market_access)
    monkeypatch.setattr(ObservedPaperMarketData, 'snapshot', forbidden_market_access)
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry, 'issue_phase_evidence', forbidden_market_access,
    )
    monkeypatch.setattr(budgeted_module, '_default_opener', forbidden)
    try:
        bootstrap.open_paper_application(command_key='qualification-open')
        bootstrap.bind_execution_policy(command_key='qualification-bind')
        yield profile, lease, bootstrap, body, calls
    finally:
        bootstrap.close()
        lease.close()


def test_normal_start_reports_owner_gaps_without_resume_or_external_calls(static_app):
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    profile, lease, bootstrap, body, calls = static_app
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    market_owner = resources.snapshot_resolver.__self__
    assert type(market_owner) is ObservedPaperMarketData
    assert resources.snapshot_resolver.__func__ is ObservedPaperMarketData.snapshot
    assert market_owner._provider_factories == ()
    assert market_owner.provider is None
    assert market_owner.last_snapshot_provider_call_count == 0
    assert resources.event_resolver is None
    assert type(market_owner._phase_evidence_registry) is PhaseEvidenceProviderRegistry
    assert market_owner._phase_evidence_registry._contracts == ()
    before = app._runtime.read_ledger()
    budget_before = (profile/'model-budget.sqlite3').read_bytes()
    started = bootstrap.start_paper_application(command_key='qualification-start')
    assert started['status'] == 'NOT_READY'
    report = started['steps']['runtime_qualification']
    assert report['schema'] == 'AQN-PAPER-RUNTIME-QUALIFICATION/1'
    assert report['account_id'] == body['account_id']
    assert report['configuration_digest'] == body['digest']
    assert report['state'] == 'NOT_READY'
    assert 'PAPER_CONFIG6_ROLE_INFERENCE_NOT_QUALIFIED' in report['reason_codes']
    assert 'PAPER_CONFIG6_PIT_DATA_NOT_QUALIFIED' in report['reason_codes']
    assert app._runtime.read_ledger() == before
    assert app._runtime.read_ledger()['new_enabled'] is False
    assert app.spec.model_ready is False and app.spec.paper_fill_ready is False
    assert started['broker_capability'] is False and started['live_capability'] is False
    assert (profile/'model-budget.sqlite3').read_bytes() == budget_before
    assert resources.research_team_record_store.list_runs() == ()
    assert resources.research_team_record_store.list_roles() == ()
    assert calls == []


def test_status_never_publishes_qualification_or_runs_a_probe(static_app, monkeypatch):
    profile, lease, bootstrap, body, calls = static_app
    resources = bootstrap._paper_resources

    def forbidden(*args, **kwargs):
        calls.append('publication')
        raise AssertionError('status attempted publication')

    monkeypatch.setattr(resources, 'qualify_runtime', forbidden)
    status = bootstrap.paper_application.status()
    assert status['status'] == 'NOT_READY'
    assert status['runtime_qualification']['configuration_digest'] == body['digest']
    assert 'PAPER_RUNTIME_QUALIFICATION_REQUIRED' in status['reasons']

    from aq_next.workbench import Workbench

    app = bootstrap.paper_application
    assert app._runtime_qualification_resources is resources
    budget_path = profile / 'model-budget.sqlite3'
    budget_before = budget_path.read_bytes()
    workbench = object.__new__(Workbench)
    workbench.application = app
    data_budget = workbench._data_budget_status()
    assert data_budget['status'] == 'UNAVAILABLE'
    assert data_budget['execution_authority'] is False
    assert (profile / 'model-budget.sqlite3').read_bytes() == budget_before
    assert calls == []


def test_public_ready_flags_and_caller_dto_do_not_publish_app_capability(static_app, monkeypatch):
    _, _, bootstrap, _, calls = static_app
    resources = bootstrap._paper_resources
    app = bootstrap.paper_application
    resources.model_ready = resources.data_ready = resources.paper_fill_ready = True
    monkeypatch.setattr(resources, 'qualify_runtime', lambda **kwargs: {'state':'QUALIFIED'})
    before = app._runtime.read_ledger()
    with pytest.raises(PaperApplicationError) as rejected:
        app.qualify_runtime()
    assert rejected.value.code == 'PAPER_RUNTIME_QUALIFICATION_CAPABILITY_INVALID'
    with pytest.raises(LedgerError) as final:
        app._assert_runtime_qualified()
    assert final.value.code == 'PAPER_RUNTIME_QUALIFICATION_REQUIRED'
    assert app._runtime.read_ledger() == before
    assert app.spec.model_ready is False and calls == []


def test_resource_owner_cannot_be_replaced_or_rebound_to_other_handles(static_app):
    _, _, bootstrap, _, _ = static_app
    app = bootstrap.paper_application
    with pytest.raises(PaperApplicationError) as rejected:
        app._bind_runtime_qualification_owner(SimpleNamespace(state='QUALIFIED'))
    assert rejected.value.code == 'PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH'
    resources = bootstrap._paper_resources
    original = resources.snapshot_store
    resources.snapshot_store = object()
    try:
        with pytest.raises(PaperApplicationError) as changed:
            app._bind_runtime_qualification_owner(resources)
        assert changed.value.code == 'PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH'
    finally:
        resources.snapshot_store = original


def test_stale_phase_consumer_binding_is_rejected_without_partial_rewire(static_app):
    _, _, bootstrap, _, _ = static_app
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    runtime_binding = app._runtime._phase_valuation_binding
    app_resources = app._runtime_qualification_resources
    capability = app._runtime_qualified_capability
    app_event = app._event_resolver
    runner_event = app._scheduler._runner._event_resolver
    quote = coordinator._price_resolver
    stale_owner = object()
    stale_reader = lambda: "foreign-scope"
    coordinator._phase_selection_resolver = stale_owner
    coordinator._phase_selection_resources_scope_digest = stale_reader

    with pytest.raises((PaperApplicationError, ApplicationRuntimeError)) as rejected:
        app._bind_runtime_qualification_owner(resources)

    assert rejected.value.code in {
        "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH",
        "PHASE_VALUATION_BINDING_MISMATCH",
    }
    assert coordinator._phase_selection_resolver is stale_owner
    assert coordinator._phase_selection_resources_scope_digest is stale_reader
    assert coordinator._price_resolver is quote
    assert app._runtime._phase_valuation_binding is runtime_binding
    assert app._runtime_qualification_resources is app_resources is resources
    assert app._runtime_qualified_capability is capability
    assert app._event_resolver is app_event
    assert app._scheduler._runner._event_resolver is runner_event


def test_pause_stop_are_available_when_new_qualification_is_missing(static_app):
    _, _, bootstrap, _, calls = static_app
    app = bootstrap.paper_application
    paused = app.control('qualification-pause', 'PAUSE')
    assert paused['scheduler']['plan_state'] == 'PAUSED'
    stopped = app.control('qualification-stop', 'STOP')
    assert stopped['scheduler']['plan_state'] == 'STOPPED'
    assert app._runtime.read_ledger()['new_enabled'] is False
    assert app._runtime.read_ledger()['orders'] == {}
    assert calls == []


def test_original_risk_final_admission_checks_revocation_before_policy_or_commit():
    calls = []

    def revoked():
        calls.append('qualification')
        raise LedgerError('PAPER_RUNTIME_QUALIFICATION_REVOKED')

    class PolicyReader:
        def read(self, account_id):
            calls.append('policy')
            raise AssertionError('revocation should refuse before further admission')

    gate = _PolicyBoundGate(None, PolicyReader(), 'test-account', runtime_qualification_check=revoked)
    with pytest.raises(LedgerError) as rejected:
        gate.validate_admission(None, {}, action='ACCEPT')
    assert rejected.value.code == 'PAPER_RUNTIME_QUALIFICATION_REVOKED'
    assert calls == ['qualification']
