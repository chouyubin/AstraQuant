"""CONTROLLED original source-pin integration; not real-source qualification."""
from dataclasses import replace
from datetime import datetime
import threading

import pytest

from aq_next.data.daily_scope_source import DailyScopeSourceError, pin_daily_scope_proposals
from aq_next.data.trading_calendar import TradingCalendarError
from aq_next.data.snapshots import SnapshotStore
from aq_next.daily_scope_archive import archive_daily_scope_proposal, read_daily_scope_proposal
from test_config6_calendar_generation import _calendar, _controlled_directory, _owner_pair, _subject


def _request(subject, observation):
    return {
        "subject": subject, "observation": observation,
        "known_at": datetime.fromisoformat("2026-10-14T16:00:00+08:00"),
        "calendar_base_id": "CONTROLLED-CALENDAR", "calendar_current_id": "CONTROLLED-CALENDAR",
        "current_calendar_days": ("2026-10-14", "2026-10-15"),
        "universe_base_id": "CONTROLLED-UNIVERSE", "universe_current_id": "CONTROLLED-UNIVERSE",
        "current_symbols": ("600000.SH",), "eligibility_day": "2026-10-15",
        "minimum_listing_calendar_months": 12, "include_universe": False,
    }


def test_calendar_future_proposal_stays_inside_original_issued_pin(tmp_path):
    lease, producer, _directory = _owner_pair(tmp_path, directory=_controlled_directory())
    try:
        subject = _subject()
        observation = producer.observe_config6_generation(subject=subject)
        before = producer.cache_path.read_bytes()
        store = SnapshotStore(lease.profile_root / "imports" / "market_snapshots", profile_lease=lease)
        with producer.pin_daily_scope_proposals(**_request(subject, observation)) as bundle:
            assert producer._config6_pin_depth.get(threading.get_ident(), 0) >= 1
            assert bundle.calendar is not None and len(bundle.calendar.items) == 20
            assert bundle.universe is None
            assert bundle.subject_digest == subject.prospective_candidate_digest
            assert bundle.source_state_digest == observation.source_state_digest
            assert bundle.record()["source_authority"] is False
            assert bundle.record()["activation_authority"] is False
            with pytest.raises(TradingCalendarError, match="CALENDAR_OWNER_"):
                producer._write_cache(_calendar(23))
            assert producer.cache_path.read_bytes() == before
            reference = archive_daily_scope_proposal(
                store, bundle.calendar, account_id=subject.account_id, configuration_digest="c" * 64,
            )
            assert producer._config6_pin_depth.get(threading.get_ident(), 0) >= 1
        assert producer._config6_pin_depth.get(threading.get_ident(), 0) == 0
        cold = read_daily_scope_proposal(
            store, reference, expected_account_id=subject.account_id, expected_configuration_digest="c" * 64,
        )
        assert cold.record() == bundle.calendar.record()
    finally:
        lease.close()


def test_copied_foreign_and_stale_source_observation_do_not_authorize_proposals(tmp_path):
    lease, producer, _directory = _owner_pair(tmp_path, directory=_controlled_directory())
    try:
        subject = _subject()
        observation = producer.observe_config6_generation(subject=subject)
        for request in (
            _request(subject, replace(observation)),
            _request(_subject("paper-account-another-controlled"), observation),
        ):
            with pytest.raises((DailyScopeSourceError, TradingCalendarError)):
                with producer.pin_daily_scope_proposals(**request):
                    pytest.fail("a copied or foreign source observation must not yield")
        producer._write_cache(_calendar(23))
        with pytest.raises(TradingCalendarError, match="CALENDAR_OWNER_GENERATION_STALE"):
            with producer.pin_daily_scope_proposals(**_request(subject, observation)):
                pytest.fail("old observation must not survive real cache publication")
    finally:
        lease.close()


def test_source_not_ready_and_non_owner_fail_before_proposal_publication(tmp_path):
    lease, producer, _directory = _owner_pair(tmp_path, directory=None, calendar_days=None)
    try:
        subject = _subject()
        observation = producer.observe_config6_generation(subject=subject)
        assert observation.state == "NOT_READY"
        with pytest.raises(DailyScopeSourceError, match="SOURCE_NOT_READY"):
            with producer.pin_daily_scope_proposals(**_request(subject, observation)):
                pytest.fail("missing actual sources must not yield")
        with pytest.raises(DailyScopeSourceError, match="SOURCE_OWNER_INVALID"):
            with pin_daily_scope_proposals(object(), **_request(subject, observation)):
                pytest.fail("a data-shaped substitute must not yield")
    finally:
        lease.close()


@pytest.fixture
def personal_scoped_source(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import aq_next.paper_application as app_module
    from test_personal_research_source import personal_source

    original_open = app_module.open_assembled_paper_application
    monkeypatch.setattr(app_module, "open_assembled_paper_application",
                        lambda **kwargs: original_open(**{**kwargs, "auto_tick": False}))
    generator = personal_source.__wrapped__(tmp_path, monkeypatch, SimpleNamespace(param="PERSONAL_LOCAL_RESEARCH"))
    case = next(generator)
    case.application = case.app
    import test_daily_scope_task as task_fixture
    original_bind = task_fixture._register_and_bind
    # This test retains a live Runtime session. The older selector-only helper
    # registered directly with Ledger; use the original App-aware path here.
    monkeypatch.setattr(task_fixture, "_register_and_bind",
                        lambda *args, **kwargs: original_bind(*args, **{**kwargs, "application": case.app}))
    try:
        yield case
    finally:
        generator.close()


def test_personal_scoped_source_uses_original_typed_right_and_rejects_changed_binding(personal_scoped_source):
    from copy import copy
    from types import SimpleNamespace
    from aq_next.daily_scope_source import (
        daily_scope_account_source_view, daily_read_source_rights_binding, require_daily_account_source_rights,
    )
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError, PaperMarketQualificationSourceRights
    from test_daily_scope_source_view import _future_task

    case = personal_scoped_source
    _draft, _task = _future_task(case)
    before = case.app._runtime.read_ledger()
    # Account data reads remain available after model qualification revocation.
    case.resources._runtime_qualification_owner.revoke()
    with daily_scope_account_source_view(owner=case.market, resources=case.resources, application=case.app) as view:
        capability = require_daily_account_source_rights(case.market)
        assert type(capability) is PaperMarketQualificationSourceRights
        assert capability.qualification == "PERSONAL_RESEARCH"
        assert capability.account_id == case.app.spec.account_id
        assert capability.symbols == view.read_symbols
        assert capability._policy is view.spec.policy and capability._policy is not case.app.spec.policy
        binding = daily_read_source_rights_binding(case.market)
        assert require_daily_account_source_rights(case.market) is capability
        revalidate = ObservedPaperMarketData.revalidate_qualification_source_rights
        for value in (copy(capability), SimpleNamespace(qualification="PERSONAL_RESEARCH")):
            with pytest.raises(PaperMarketDataError):
                revalidate(case.market, value, **binding)
        for changes in ({"configuration_digest": "0" * 64}, {"purpose": "MODEL_QUALIFICATION"},
                        {"symbols": ("600000.SH",)}, {"execution_policy": case.app.spec.policy}):
            with pytest.raises(Exception):
                revalidate(case.market, capability, **{**binding, **changes})
        assert case.resources._runtime_qualification_owner._published is None
    case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
    with pytest.raises(Exception):
        with daily_scope_account_source_view(owner=case.market, resources=case.resources, application=case.app):
            require_daily_account_source_rights(case.market)
    assert case.app._runtime.read_ledger() == before


@pytest.fixture
def personal_committed_source(request, monkeypatch):
    import test_personal_research_source as source_fixture
    from aq_next.execution.coordinator import PaperCoordinator
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_session import PaperSessionStore, recover_paper_runtime
    from aq_next.persistence.ledger import PaperLedgerStore
    from test_daily_source_consumer_binding import ControlledClock
    from test_daily_listing_coordinator import _facts

    original_bootstrap = source_fixture.create_bootstrap_application
    orders = []

    def existing_order(profile, lease, **kwargs):
        configuration = inspect_account_configuration(profile)["configuration"]
        policy = paper_default_policy_from_manifest(configuration["daily_execution_bundle"]["policy_manifest"])
        days = tuple(configuration["schedule"]["trading_days"])
        clock = ControlledClock()
        clock.value = days[0] + "T16:30:00+08:00"
        ledger = PaperLedgerStore(profile / "paper.sqlite3", policies={policy.policy_id: policy},
            calendars={configuration["calendar_id"]: days}, profile_lease=lease, clock=clock)
        session = PaperSessionStore(profile, profile_lease=lease, configuration_digest=configuration["digest"])
        metadata, _rows, _head, _prior = session._read_verified()
        jobs = profile / metadata["jobs_file"]
        session.verify_context(ledger_state=ledger.snapshot(), strategy_version=metadata["strategy_version"], jobs_path=jobs)
        session.bind_runtime_state(ledger.snapshot(), jobs)
        receipt = ledger.bind_execution_policy("personal-old-order-bind", ledger.snapshot()["version"],
            policy=policy, calendar_id=configuration["calendar_id"], calendar_days=days)
        session.record_control(action="BIND_EXECUTION_POLICY", control_key="personal-old-order-bind",
                               receipt=receipt, ledger_state=ledger.snapshot())
        # Generate a genuine pre-App receipt through the original standalone
        # Runtime/Coordinator/Session. Direct ledger.accept leaves no durable
        # Runtime handle and correctly cannot be cold-opened as a Paper App.
        coordinator = PaperCoordinator(ledger, jobs, profile_lease=lease,
            daily_listing_resolver=lambda *_args, **_kwargs: _facts(observed_at=days[0] + "T15:59:00+08:00"))
        runtime = recover_paper_runtime(profile_dir=profile, profile_lease=lease,
            snapshot_store=SnapshotStore(profile / "imports" / "market_snapshots", profile_lease=lease),
            budget_client=object(), ledger=ledger, coordinator=coordinator,
            strategy_version=configuration["strategy_version"], configuration_digest=configuration["digest"],
            research_clock=lambda: clock().lower)
        runtime.resume("personal-old-order-resume")
        orders.append(runtime.submit_manual_order(command_key="personal-old-order-accept", instrument_id="CN.SH.600000",
            side="BUY", quantity=100, limit_price="10.00", policy_id=policy.policy_id,
            calendar_id=configuration["calendar_id"])["order_id"])
        return original_bootstrap(profile, lease, **kwargs)

    monkeypatch.setattr(source_fixture, "create_bootstrap_application", existing_order)
    case = request.getfixturevalue("personal_scoped_source")
    assert len(orders) == 1
    return case, orders[0], original_bootstrap


def test_personal_accepted_order_source_cold_reopens_without_model_task_capability(personal_committed_source):
    from aq_next.daily_scope_source import daily_scope_order_source_view, require_daily_order_source_rights
    from aq_next.persistence.profile_lease import ProfileLease

    case, order_id, bootstrap_factory = personal_committed_source
    profile = case.lease.profile_root
    before = case.app._runtime._ledger.snapshot()
    original_terms = before["orders"][order_id]["terms"]

    def read_original_tail(app, resources):
        market = resources.snapshot_resolver.__self__
        resources._runtime_qualification_owner.revoke()
        assert resources._runtime_qualification_owner._published is None
        with daily_scope_order_source_view(owner=market, resources=resources, application=app, order_id=order_id) as view:
            assert view.task is None and view.purpose == "COMMITTED_ORDER"
            assert view.spec.policy.policy_id == original_terms["policy_id"]
            capability = require_daily_order_source_rights(market)
            assert capability.qualification == "PERSONAL_RESEARCH" and capability.purpose == "DAILY_PAPER_FACTS"
            assert capability.symbols == ("600000.SH",)
            assert require_daily_order_source_rights(market) is capability

    read_original_tail(case.app, case.resources)
    assert case.app._runtime._ledger.snapshot() == before
    case.bootstrap.close()
    case.lease.close()
    lease = ProfileLease.acquire(profile)
    bootstrap = bootstrap_factory(profile, lease)
    try:
        bootstrap.open_paper_application(command_key="personal-tail-cold-open")
        app = bootstrap.paper_application
        assert app._runtime._ledger.require_risk_admission is True
        read_original_tail(app, bootstrap._paper_resources)
        assert app._runtime._ledger.snapshot() == before
        # No event was fetched or confirmed. This proves the accepted-order
        # source-use seam after cold open, not D+1 fill/ledger settlement.
    finally:
        bootstrap.close()
        lease.close()
