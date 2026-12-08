"""Focused CONTROLLED cases for Q6 source-rights owner lifecycle.

These cases use a temporary isolated Paper profile and synthetic source-owner
metadata. They do not access a market/news provider or qualify production.
"""

from __future__ import annotations

from types import MappingProxyType

import pytest

import aq_next.data.equity_disclosures as disclosures
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
import aq_next.paper_runtime_resources as resources_module
from aq_next.paper_runtime_resources import PaperRuntimeResources
import test_paper_application_config6_static_open as static_open
from test_paper_application_config6_static_open import _make_account, _profile_observation


@pytest.fixture
def opened_q6_config6(tmp_path, monkeypatch):
    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "q6-source-rights", explicit_grant=True,
    )
    bootstrap.open_paper_application(command_key="q6-source-rights-open")
    bootstrap.bind_execution_policy(command_key="q6-source-rights-bind")
    application = bootstrap.paper_application
    resources = bootstrap._paper_resources
    assert application is not None and resources is not None
    application._scheduler_stop.set()
    application._scheduler_wake.set()
    application._research_stop.set()
    application._research_wake.set()
    for worker in (application._scheduler_thread, application._research_thread):
        if worker is not None:
            worker.join(2)
            assert not worker.is_alive()
    yield profile, lease, bootstrap, body, application, resources
    bootstrap.close()
    lease.close()


def _news_contract(calls):
    class _Adapter:
        def fetch_disclosures(self, *_args, **_kwargs):
            calls.append("adapter")
            raise AssertionError("static rights must not fetch disclosures")

    def forbidden(name):
        def call(*_args, **_kwargs):
            calls.append(name)
            raise AssertionError("static rights must not read disclosure evidence")
        return call

    return disclosures.DisclosureProviderContract(
        provider_contract_id="CONTROLLED_Q6_DISCLOSURE/1",
        adapter_type=_Adapter,
        adapter=_Adapter(),
        read_evidence=forbidden("evidence"),
        read_artifact=forbidden("artifact"),
        extract_text=forbidden("extract"),
        extractor_contract_id="CONTROLLED_Q6_EXTRACTOR/1",
        verify_trusted_clock=forbidden("clock"),
        record_acquisition=forbidden("record"),
    )


def _controlled_news_source(*, source_generation=1, rights_generation=1, evidence_digest="a" * 64):
    return disclosures._StaticModelQualificationRightsSource(
        provider_contract_id="CONTROLLED_Q6_DISCLOSURE/1",
        source_generation=source_generation,
        rights_generation=rights_generation,
        evidence_digest=evidence_digest,
        permitted_uses=(disclosures.REMOTE_MODEL_INPUT,),
        supports_all_configured_equities=True,
        qualification="CONTROLLED",
        _token=disclosures._STATIC_MODEL_RIGHTS_SOURCE_TOKEN,
    )


def _rights_inputs(resources, application, profile_lease, policy):
    scope = PaperRuntimeResources.model_qualification_probe_scope(
        resources, application=application, profile_lease=profile_lease,
        execution_policy=policy,
    )
    return {
        "resources": resources,
        "application": application,
        "profile_lease": profile_lease,
        "execution_policy": policy,
        "configuration_digest": scope.configuration_digest,
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
        "purpose": "MODEL_QUALIFICATION",
    }


def _install_controlled_news_owner(resources, monkeypatch, calls):
    registry = resources.equity_disclosure_registry
    assert type(registry) is disclosures.EquityDisclosureProviderRegistry
    contract = _news_contract(calls)
    registry._contracts = MappingProxyType({contract.provider_contract_id: contract})
    monkeypatch.setattr(
        disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
        MappingProxyType({contract.provider_contract_id: _controlled_news_source()}),
    )
    return registry


def test_controlled_news_static_rights_are_exact_bound_revocable_and_transport_free(
    opened_q6_config6, monkeypatch,
):
    _profile, lease, _bootstrap, _body, application, resources = opened_q6_config6
    calls = []
    registry = _install_controlled_news_owner(resources, monkeypatch, calls)
    original_sources = disclosures._AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES
    inputs = _rights_inputs(resources, application, lease, application.spec.policy)
    capability = disclosures.EquityDisclosureProviderRegistry.issue_static_model_qualification_rights(
        registry, **inputs,
    )
    assert type(capability) is disclosures.StaticQualifiedDisclosureRightsCapability
    assert capability.qualification == "CONTROLLED"
    assert disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
        registry, capability, **inputs,
    ) is capability
    assert calls == []

    bad_inputs = (
        {**inputs, "resources": object()},
        {**inputs, "application": object()},
        {**inputs, "profile_lease": object()},
        {**inputs, "execution_policy": object()},
        {**inputs, "configuration_digest": "0" * 64},
        {**inputs, "resource_binding_digest": "1" * 64},
        {**inputs, "qualified_scope_digest": "2" * 64},
        {**inputs, "symbols": (*inputs["symbols"], "600001.SH")},
        {**inputs, "purpose": "PAPER_ORDER_SUBMISSION"},
    )
    for changed in bad_inputs:
        with pytest.raises(disclosures.DisclosureCoverageError):
            disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
                registry, capability, **changed,
            )

    with pytest.raises(TypeError, match="UNCOPYABLE"):
        import copy
        copy.copy(capability)
    foreign = disclosures.EquityDisclosureProviderRegistry(())
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
            foreign, capability, **inputs,
        )

    monkeypatch.setattr(
        disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES",
        MappingProxyType({
            capability.provider_contract_id: _controlled_news_source(
                source_generation=2, rights_generation=2, evidence_digest="b" * 64,
            ),
        }),
    )
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
            registry, capability, **inputs,
        )
    monkeypatch.setattr(
        disclosures, "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES", original_sources,
    )
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
            registry, capability, **inputs,
        )
    assert calls == []


def test_news_resource_close_bulk_revoke_is_permanent_idempotent_and_transport_free(
    opened_q6_config6, monkeypatch,
):
    _profile, lease, _bootstrap, _body, application, resources = opened_q6_config6
    calls = []
    registry = _install_controlled_news_owner(resources, monkeypatch, calls)
    inputs = _rights_inputs(resources, application, lease, application.spec.policy)
    capability = disclosures.EquityDisclosureProviderRegistry.issue_static_model_qualification_rights(
        registry, **inputs,
    )
    assert type(capability) is disclosures.StaticQualifiedDisclosureRightsCapability

    before_generation = registry._static_model_rights_generation
    before_revocation = registry._static_model_rights_revocation_generation
    bulk_revoke_calls = []
    original_bulk_revoke = (
        disclosures.EquityDisclosureProviderRegistry.revoke_all_static_model_qualification_rights
    )

    def tracked_bulk_revoke(owner):
        bulk_revoke_calls.append(owner)
        return original_bulk_revoke(owner)

    monkeypatch.setattr(
        disclosures.EquityDisclosureProviderRegistry,
        "revoke_all_static_model_qualification_rights", tracked_bulk_revoke,
    )
    PaperRuntimeResources.close(resources)
    assert bulk_revoke_calls == [registry]
    after_first = (
        registry._static_model_rights_generation,
        registry._static_model_rights_revocation_generation,
    )
    PaperRuntimeResources.close(resources)
    assert after_first == (before_generation + 1, before_revocation + 1)
    assert (
        registry._static_model_rights_generation,
        registry._static_model_rights_revocation_generation,
    ) == after_first
    assert bulk_revoke_calls == [registry, registry]
    assert registry._static_model_rights_closed is True
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
            registry, capability, **inputs,
        )
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.issue_static_model_qualification_rights(
            registry, **inputs,
        )
    assert calls == []


def test_controlled_news_right_does_not_satisfy_model_source_qualification(
    opened_q6_config6, monkeypatch,
):
    _profile, lease, _bootstrap, _body, application, resources = opened_q6_config6
    calls = []
    registry = _install_controlled_news_owner(resources, monkeypatch, calls)
    inputs = _rights_inputs(resources, application, lease, application.spec.policy)
    capability = disclosures.EquityDisclosureProviderRegistry.issue_static_model_qualification_rights(
        registry, **inputs,
    )
    inference_owner = resources._runtime_qualification_owner._inference_qualification
    inference_owner._source_rights["news"] = capability
    rows = inference_owner._static_source_dependencies(
        resources, application._runtime, application=application,
        profile_lease=lease, execution_policy=application.spec.policy,
        issue_rights=False,
    )
    by_key = {row.key: row for row in rows}
    assert by_key["news.source_rights"].state == "NOT_READY"
    assert by_key["news.source_rights"].reason_code == "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
    assert calls == []
    disclosures.EquityDisclosureProviderRegistry.revoke_static_model_qualification_rights(
        registry, capability,
    )
    with pytest.raises(disclosures.DisclosureCoverageError):
        disclosures.EquityDisclosureProviderRegistry.revalidate_static_model_qualification_rights(
            registry, capability, **inputs,
        )
    assert calls == []


def test_status_revalidates_but_never_issues_static_source_rights(
    opened_q6_config6, monkeypatch,
):
    profile, lease, _bootstrap, _body, application, resources = opened_q6_config6
    calls = []
    market_owner = resources.snapshot_resolver.__self__
    registry = resources.equity_disclosure_registry
    original_pit_issue = ObservedPaperMarketData.issue_qualification_source_rights
    original_news_issue = disclosures.EquityDisclosureProviderRegistry.issue_static_model_qualification_rights

    def tracked_pit_issue(owner, **kwargs):
        calls.append("PIT issuer")
        return original_pit_issue(owner, **kwargs)

    def tracked_news_issue(owner, **kwargs):
        calls.append("NEWS issuer")
        return original_news_issue(owner, **kwargs)

    monkeypatch.setattr(
        ObservedPaperMarketData, "issue_qualification_source_rights", tracked_pit_issue,
    )
    monkeypatch.setattr(
        disclosures.EquityDisclosureProviderRegistry,
        "issue_static_model_qualification_rights", tracked_news_issue,
    )
    before = _profile_observation(profile, lease)
    report = PaperRuntimeResources.inspect_runtime_qualification(
        resources, profile_lease=lease, execution_policy=application.spec.policy,
    )
    after = _profile_observation(profile, lease)
    assert report.state == "NOT_READY"
    rows = {row.key: row for row in report.dependencies}
    assert rows["market.pit.source_rights"].state == "NOT_READY"
    assert rows["news.source_rights"].state == "NOT_READY"
    assert calls == []
    assert market_owner.provider is None
    assert registry.provider_contract_ids == ()


@pytest.mark.parametrize(
    "symbol_count", [9, 10_000],
    ids=["larger-than-one-snapshot", "maximum-configured-universe"],
)
def test_qualification_scope_keeps_full_universe_separate_from_snapshot_limit(
    tmp_path, monkeypatch, symbol_count,
):
    import hashlib

    import aq_next.paper_account_config as account_config
    import test_paper_account_config_v6_static as config6_fixture

    # Use canonical symbols from the board prefixes already understood by the
    # deterministic account-policy rules. No listed-security claim is made:
    # this CONTROLLED account fixture only exercises a complete 10k scope and
    # still has EMPTY production data/model rights.
    controlled_codes = (
        *(f"{prefix}{index:03d}.SH" for prefix in ("600", "601", "603", "605", "606")
          for index in range(1000)),
        *(f"{prefix}{index:03d}.SZ" for prefix in ("000", "001", "002", "003")
          for index in range(1000)),
        *(f"{prefix}{index:03d}.SH" for prefix in ("688", "689")
          for index in range(1000)),
    )
    symbols = tuple(sorted(controlled_codes[:symbol_count]))

    def derive_full_universe(*, account_id, initial_cash="100000.00"):
        minimal = config6_fixture._minimal6(account_id=account_id)
        policy7 = config6_fixture.paper_default_policy_from_config(
            policy_id="CONFIG6-PAPER-POLICY",
            known_at=f"{config6_fixture.TRADING_DAYS[0]}T00:00:00+08:00",
            instruments=symbols,
            lower="0.01", upper="100000.00",
            max_position_lots=2, max_cash_fraction="0.30",
            simulation_closeout_policy_id=(
                config6_fixture.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            ),
            quantity_contract_id=config6_fixture.A_SHARE_QUANTITY_CONTRACT,
            max_order_quantity=1000,
            partial_fill_policy_id=config6_fixture.PAPER_PARTIAL_FILL,
            capacity_policy_id=config6_fixture.PAPER_MINUTE_PARTICIPATION,
            participation_rate="0.10",
            fee_policy_id=config6_fixture.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
            minute_bar_source_provider_contract_ids=(config6_fixture.SOURCE_ID,),
        )
        phase = config6_fixture.validate_phase_manifest_block(
            config6_fixture._phase_manifest(),
            expected_minute_source_ids=(config6_fixture.SOURCE_ID,),
            expected_minute_participation_rate="0.10",
        )
        execution_policy = config6_fixture.paper_default_policy_with_phase_execution(
            policy7, phase,
        )
        manifest = execution_policy.manifest()
        minimal["symbols"] = list(symbols)
        minimal["execution_bundle"]["policy_manifest"] = manifest
        minimal["phase_execution_binding"]["execution_policy_digest"] = (
            config6_fixture.policy_binding_digest(manifest)
        )
        minimal["phase_execution_binding"]["phase_manifest_digest"] = phase.manifest_digest
        minimal.update({
            "universe_mode": "ALL_MARKET",
            "research_mode": "LAYERED",
            "catalog_binding": {
                "schema": "AQN-SH-SZ-A-DIRECTORY/1",
                "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
                "market": "SH_SZ_A",
                "observed_at": "2026-10-05T00:00:00Z",
                "catalog_digest": hashlib.sha256(b"CONTROLLED_Q6_CATALOG").hexdigest(),
                "symbols_digest": account_config._symbols_digest(symbols),
                "reported_total": len(symbols),
                "retrieved_count": len(symbols),
                "eligible_count": len(symbols),
            },
        })
        return account_config.derive_account_request(
            minimal, account_id=account_id, initial_cash=initial_cash,
        )

    monkeypatch.setattr(static_open, "_derive6", derive_full_universe)

    def unavailable_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    # This case inspects a pure static scope binding. Do not start the normal
    # background scheduler/research workers while constructing the isolated
    # profile; their independent lifecycle is covered by application tests.
    monkeypatch.setattr(
        static_open.application_module.PaperApplication,
        "start_scheduler",
        lambda _self: None,
    )
    profile, lease, bootstrap, _body = _make_account(
        tmp_path, monkeypatch, "q6-full-universe", explicit_grant=True,
    )
    try:
        bootstrap.open_paper_application(command_key="q6-full-universe-open")
        bootstrap.bind_execution_policy(command_key="q6-full-universe-bind")
        application = bootstrap.paper_application
        resources = bootstrap._paper_resources
        assert application is not None and resources is not None
        application._scheduler_stop.set()
        application._scheduler_wake.set()
        application._research_stop.set()
        application._research_wake.set()
        for worker in (application._scheduler_thread, application._research_thread):
            if worker is not None:
                worker.join(2)
                assert not worker.is_alive()

        before = _profile_observation(profile, lease)
        scope = PaperRuntimeResources.model_qualification_probe_scope(
            resources,
            application=application,
            profile_lease=lease,
            execution_policy=application.spec.policy,
        )
        after = _profile_observation(profile, lease)
        assert scope.symbols == symbols
        assert len(scope.symbols) == symbol_count
        assert scope.probe_symbol in symbols
        market_owner = resources.snapshot_resolver.__self__
        # The consumer asks the original source owner for one bounded request;
        # the complete configured universe remains in the qualification digest.
        assert ObservedPaperMarketData._validate_scoped_symbols(
            market_owner, (scope.probe_symbol,),
        ) == (scope.probe_symbol,)
        with pytest.raises(PaperMarketDataError) as error:
            ObservedPaperMarketData._validate_scoped_symbols(market_owner, scope.symbols)
        assert getattr(error.value, "code", None) == "PAPER_DATA_SYMBOL_SCOPE_INVALID"
    finally:
        bootstrap.close()
        lease.close()
    assert after == before

