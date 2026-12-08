"""CONTROLLED/SYNTHETIC Q5 issuer lifecycle tests; never product qualification."""
from __future__ import annotations

from dataclasses import replace
import copy
from decimal import Decimal
from types import MappingProxyType
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from aq_next.contracts import digest
from aq_next.research import team_capacity
from aq_next.research.team_capacity import TeamCapacityError, TeamCapacityOwner
from aq_next.research.team_router import CapacityQualification, TrustedCapacityRegistry
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from aq_next.paper_runtime_qualification import (
    _phase_runtime_dependencies,
    _runtime_scope_dependency,
    _valuation_dependency,
)
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
import aq_next.paper_runtime_resources as resources_module
from test_paper_application_config6_static_open import _make_account
from test_team_role_router import _make_router


def _source(route, *, current_generation):
    capacity = route["capacity"]
    basis = capacity["capacity_basis"]
    method = capacity["token_count_method"]
    return team_capacity._AuditedCapacitySource(
        source_id="CONTROLLED_SYNTHETIC_CAPACITY_SOURCE",
        provider_id=route["provider_id"],
        requested_model_id=route["requested_model_id"],
        protocol=route["protocol"],
        endpoint_identity=route["endpoint_identity"],
        deployment=route["deployment"],
        basis_kind=basis["kind"],
        basis_source_ref=basis["source_ref"],
        basis_observed_at=basis["observed_at"],
        method_id=method["method_id"],
        method_source_ref=method["source_ref"],
        max_context_tokens=capacity["context_tokens"],
        max_output_tokens=capacity["output_tokens"],
        max_input_bytes=capacity["max_input_bytes"],
        max_response_bytes=capacity["max_response_bytes"],
        generation=7,
        counter=lambda wire: 17 if wire == b"controlled frozen wire" else 0,
        revalidate=lambda: current_generation[0],
    )


def _capacity_context(
    tmp_path, *, schema="AQN-PAPER-ACCOUNT-CONFIG/6", isolated_profile_lease_factory,
):
    binding, records, budget, _router, clients, openers = _make_router(
        tmp_path, qualify=False, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    # TeamCapacityOwner owns the normal route client whose cumulative MODEL
    # usage is recorded without enforcing historical limits. The shared
    # router helper defaults to budget enforcement, so rebuild only this
    # controlled fixture's clients with the exact same route/grant binding.
    route_rows = {
        digest(route): route
        for role in binding["roles"]
        for route in (role["primary"], *role["fallbacks"])
    }
    controlled_clients = {}
    grant_id = binding["usage_grant"]["grant_id"]
    for route_hash, route in route_rows.items():
        capacity = route["capacity"]
        config = LLMProviderConfig(
            provider_type="openai-compatible",
            base_url=route["endpoint_identity"],
            quick_model=route["requested_model_id"],
            deep_model=route["requested_model_id"],
            protocol=route["protocol"],
            deployment=route["deployment"],
            api_key_ref=route["credential_ref"],
            timeout=route["timeout_seconds"],
            max_retries=0,
            max_output_tokens=capacity["output_tokens"],
            max_input_bytes=capacity["max_input_bytes"],
            compatibility_profile="CONTROLLED_TEST",
        )
        controlled_clients[route_hash] = BudgetedModelClient(
            store=budget,
            grant_id=grant_id,
            provider_config=config,
            api_key=None,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"],
            ),
            request_worst_cost=Decimal("1"),
            max_output_tokens=capacity["output_tokens"],
            timeout_seconds=route["timeout_seconds"],
            max_response_bytes=capacity["max_response_bytes"],
            opener=openers[route_hash],
            enforce_budget=True,
        )
    clients = controlled_clients
    configuration = {
        "schema": schema,
        "digest": "d" * 64,
        "account_id": binding["account_id"],
        "model_grant_id": binding["usage_grant"]["grant_id"],
        "model_grant_version": binding["usage_grant"]["version"],
        "model_account_id": binding["usage_grant"]["account_id"],
        "team_role_routes": [
            {"role_id": row["role_id"], "primary": row["primary"], "fallbacks": row["fallbacks"]}
            for row in binding["roles"]
        ],
    }
    owner = team_capacity._create_team_capacity_owner(
        configuration, clients, _token=team_capacity._OWNER_TOKEN,
    )
    return binding, records, budget, clients, openers, configuration, owner


def test_empty_production_capacity_catalog_stays_not_ready(tmp_path, isolated_profile_lease_factory):
    assert not team_capacity._AUDITED_CAPACITY_SOURCES
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    route = config["team_role_routes"][0]["primary"]
    client = clients[digest(route)]
    status = owner.inspect_route(
        route, client, configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.state == "NOT_READY"
    assert status.code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
    assert owner.qualification(digest(route)) is None


def test_synthetic_issuer_revalidates_exact_wire_and_permanently_blocks_stale_generation(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    assert not team_capacity._AUDITED_CAPACITY_SOURCES
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    route = config["team_role_routes"][0]["primary"]
    route_hash = digest(route)
    client = clients[route_hash]
    current_generation = [7]
    source = _source(route, current_generation=current_generation)
    monkeypatch.setattr(
        team_capacity,
        "_AUDITED_CAPACITY_SOURCES",
        MappingProxyType({owner._source_key(route): source}),
    )

    initial = owner.reissue_route(route_hash)
    assert initial.state == "VERIFIED"
    qualification = owner.qualification(route_hash)
    assert type(qualification) is CapacityQualification
    assert qualification.counter(b"controlled frozen wire") == 17
    assert owner.revalidate_exact_wire(route_hash, b"controlled frozen wire", 17) is True
    assert owner.revalidate_exact_wire(route_hash, b"controlled frozen wire", 18) is False
    wrong_config = owner.inspect_route(
        route, client, configuration_digest="e" * 64,
        grant_identity=owner._grant_identity,
    )
    assert wrong_config.code == "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
    wrong_client = owner.inspect_route(
        route, object(), configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    )
    assert wrong_client.code == "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
    with pytest.raises(ValueError, match="CAPACITY_REGISTRY_OWNER_MIXED_WITH_CALLER_ROWS"):
        TrustedCapacityRegistry([qualification], _owner=owner)

    current_generation[0] = 8
    stale = owner.inspect_route(
        route, client, configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    )
    assert stale.state == "NOT_READY"
    assert stale.code == "PAPER_TEAM_CAPACITY_SOURCE_REVOKED"
    assert owner.qualification(route_hash) is None
    # An observed source-generation change cannot revive the old catalog fact.
    current_generation[0] = 7
    assert owner.reissue_route(route_hash).code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"


def test_controlled_config4_source_cannot_cross_account_or_clone_into_owner_row(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    """A controlled source may exercise this exact route owner only."""
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, schema="AQN-PAPER-ACCOUNT-CONFIG/4",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    route = config["team_role_routes"][0]["primary"]
    route_hash = digest(route)
    client = clients[route_hash]
    current_generation = [7]
    source = replace(
        _source(route, current_generation=current_generation),
        source_id="CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY",
        configuration_schema=config["schema"],
        account_id=config["account_id"],
    )
    monkeypatch.setattr(
        team_capacity,
        "_AUDITED_CAPACITY_SOURCES",
        MappingProxyType({owner._source_key(route): source}),
    )

    issued = owner.reissue_route(route_hash)
    assert issued.state == "VERIFIED"
    assert issued.source_id == "CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY"
    config6 = dict(config, schema="AQN-PAPER-ACCOUNT-CONFIG/6", digest="e" * 64)
    config6_owner = team_capacity._create_team_capacity_owner(
        config6, clients, _token=team_capacity._OWNER_TOKEN,
    )
    config6_status = config6_owner.reissue_route(route_hash)
    assert config6_status.state == "NOT_READY"
    assert config6_status.code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
    different_account = dict(
        config, account_id="different-paper-account",
        model_account_id="different-paper-account", digest="f" * 64,
    )
    with pytest.raises(TeamCapacityError, match="PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID"):
        team_capacity._create_team_capacity_owner(
            different_account, clients, _token=team_capacity._OWNER_TOKEN,
        )
    wrong_account_grant = (
        owner._grant_identity[0], owner._grant_identity[1],
        "different-paper-account", owner._grant_identity[3],
    )
    cross_account = owner.inspect_route(
        route, client, configuration_digest=config["digest"],
        grant_identity=wrong_account_grant,
    )
    assert cross_account.state == "NOT_READY"
    assert cross_account.code == "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"

    public_row = owner.qualification(route_hash)
    copied_row = type(public_row)(
        public_row.route_digest, public_row.capacity_basis_kind,
        public_row.capacity_basis_source_ref, public_row.capacity_basis_observed_at,
        public_row.token_count_method_id, public_row.token_count_source_ref,
        public_row.counter,
    )
    copied_registry = TrustedCapacityRegistry([copied_row])
    assert copied_registry.capacity_owner is None
    assert copied_registry.qualification(route_hash) is copied_row
    # A detached status/row does not mutate the original owner or its catalog.
    assert owner.inspect_route(
        route, client, configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    ).source_id == "CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY"


def test_synthetic_counter_generation_race_rejects_the_frozen_wire(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    route = config["team_role_routes"][0]["primary"]
    route_hash = digest(route)
    current_generation = [7]

    def revoke_while_counting(_wire):
        current_generation[0] = 8
        return 17

    source = replace(
        _source(route, current_generation=current_generation),
        counter=revoke_while_counting,
    )
    monkeypatch.setattr(
        team_capacity, "_AUDITED_CAPACITY_SOURCES",
        MappingProxyType({owner._source_key(route): source}),
    )
    assert owner.reissue_route(route_hash).state == "VERIFIED"
    qualification = owner.qualification(route_hash)
    with pytest.raises(TeamCapacityError, match="PAPER_TEAM_CAPACITY_SOURCE_REVOKED"):
        qualification.counter(b"controlled frozen wire")
    assert owner.qualification(route_hash) is None


def test_private_capacity_owner_and_retirement_reject_forged_or_stale_authority(
    tmp_path, isolated_profile_lease_factory,
):
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    with pytest.raises(TeamCapacityError, match="PAPER_TEAM_CAPACITY_OWNER_PRIVATE"):
        TeamCapacityOwner(
            configuration_digest=config["digest"], account_id=config["account_id"],
            configuration_schema=config["schema"],
            grant_identity=owner._grant_identity,
            routes=dict(owner._routes), clients=clients, _token=object(),
        )
    route = config["team_role_routes"][0]["primary"]
    route_hash = digest(route)
    owner.revoke_all()
    status = owner.inspect_route(
        route, clients[route_hash], configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.state == "NOT_READY"
    assert status.code == "PAPER_TEAM_CAPACITY_OWNER_RETIRED"
    with pytest.raises(TeamCapacityError, match="PAPER_TEAM_CAPACITY_OWNER_RETIRED"):
        owner.reissue_route(route_hash)


def test_resources_close_retires_original_capacity_owner(tmp_path, isolated_profile_lease_factory):
    _binding, _records, _budget, clients, _openers, config, owner = _capacity_context(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    registry = TrustedCapacityRegistry(_owner=owner)
    factory = SimpleNamespace(_capacity_registry=registry)
    resources = resources_module.PaperRuntimeResources(
        snapshot_store=object(), budget_client=object(), ledger_clock=object(),
        research_clock=lambda: None, snapshot_resolver=lambda _task: None,
        research_team_runner_factory=factory,
    )
    assert any(clients.values())
    resources.close()
    route = config["team_role_routes"][0]["primary"]
    status = owner.inspect_route(
        route, clients[digest(route)], configuration_digest=config["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.code == "PAPER_TEAM_CAPACITY_OWNER_RETIRED"


@pytest.fixture
def config6_application(tmp_path, monkeypatch):
    def no_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", no_clock)
    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch, "q5-source-profile", explicit_grant=True,
    )
    bootstrap.open_paper_application(command_key="q5-source-open")
    bootstrap.bind_execution_policy(command_key="q5-source-bind")
    application = bootstrap.paper_application
    resources = bootstrap._paper_resources
    assert application is not None and resources is not None
    yield profile, lease, bootstrap, body, application, resources
    bootstrap.close()
    lease.close()


def _config6_application_with_model_factory(tmp_path, monkeypatch, *, all_market=False):
    """Build a CONTROLLED-only CONFIG/6 factory fixture without dispatch."""
    import hashlib
    import test_paper_application_config6_static_open as config6_fixture
    from test_paper_account_config_v6_static import _minimal6
    import aq_next.paper_account_config as account_config
    import aq_next.providers.budgeted as budgeted_module
    import aq_next.providers.configured_model as configured_model
    import aq_next.providers.secret_store as secret_store
    from aq_next.providers.configured_model import public_connection_digest
    from aq_next.providers.settings import LLMSettingsStore
    from dataclasses import asdict

    def no_clock(**_kwargs):
        raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", no_clock)
    def derive_controlled(*, account_id, initial_cash):
        minimal = _minimal6(account_id=account_id)
        for role in minimal["team_role_routes"]:
            for route in (role["primary"], *role["fallbacks"]):
                route["public_connection_digest"] = public_connection_digest(
                    provider_id=route["provider_id"],
                    endpoint=route["endpoint_identity"],
                    protocol=route["protocol"],
                    deployment=route["deployment"],
                    credential_ref=route["credential_ref"],
                )
        if all_market:
            symbols = list(minimal["symbols"])
            minimal.update(
                universe_mode="ALL_MARKET",
                research_mode="LAYERED",
                catalog_binding={
                    "schema": "AQN-SH-SZ-A-DIRECTORY/1",
                    "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
                    "market": "SH_SZ_A",
                    "observed_at": "2026-10-05T00:00:00Z",
                    "catalog_digest": hashlib.sha256(b"CONTROLLED_Q5_CATALOG").hexdigest(),
                    "symbols_digest": account_config._symbols_digest(symbols),
                    "reported_total": len(symbols),
                    "retrieved_count": len(symbols),
                    "eligible_count": len(symbols),
                },
            )
        return account_config.derive_account_request(
            minimal, account_id=account_id, initial_cash=initial_cash,
        )

    monkeypatch.setattr(config6_fixture, "_derive6", derive_controlled)

    profile, lease, bootstrap, body = _make_account(
        tmp_path, monkeypatch,
        "q5-all-market-profile" if all_market else "q5-model-profile",
        explicit_grant=True,
    )
    route = body["team_role_routes"][0]["primary"]
    capacity = route["capacity"]
    capability_config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url=route["endpoint_identity"],
        quick_model=route["requested_model_id"],
        deep_model=route["requested_model_id"],
        timeout=route["timeout_seconds"],
        max_retries=0,
        protocol=route["protocol"],
        deployment=route["deployment"],
        api_key_ref=route["credential_ref"],
        max_output_tokens=capacity["output_tokens"],
        max_input_bytes=capacity["max_input_bytes"],
        enabled=True,
    )
    # A controlled temporary profile receives the same private settings-owner
    # receipt as the product loader. The synthetic cipher is scoped to this
    # pytest fixture; no credential is read from or written to a user profile.
    marker = b"CONTROLLED-Q5-ENVELOPE\0"

    def controlled_crypt(raw, *, decrypt):
        if decrypt:
            if not raw.startswith(marker):
                raise ValueError("controlled credential envelope mismatch")
            return raw[len(marker):]
        return marker + raw

    monkeypatch.setattr(secret_store, "_crypt", controlled_crypt)
    LLMSettingsStore(profile, profile_lease=lease).save({
        **asdict(capability_config),
        "api_key": "CONTROLLED_Q5_TEST_CREDENTIAL",
    })
    capability = configured_model.load_configured_model(
        profile, expected_model=route["requested_model_id"], profile_lease=lease,
    )

    def controlled_loader(_profile, *, expected_model, profile_lease):
        assert expected_model == route["requested_model_id"]
        assert profile_lease is lease
        return capability

    monkeypatch.setattr(configured_model, "load_configured_model", controlled_loader)
    budget_store = BudgetStore(
        profile / "model-budget.sqlite3", profile_lease=lease,
    )
    grant = budget_store.grant(str(body["model_grant_id"]))
    assert (
        grant.grant_version, grant.account_id, grant.kind, grant.currency,
    ) == (
        int(body["model_grant_version"]), str(body["model_account_id"]),
        BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
    )
    network_calls = []

    def forbidden_transport(*_args, **_kwargs):
        network_calls.append("model")
        raise AssertionError("Q5 static resource construction must not dispatch")

    monkeypatch.setattr(budgeted_module, "_default_opener", forbidden_transport)
    monkeypatch.setattr(
        resources_module, "_paper_provider_factories",
        lambda *_args, **_kwargs: (),
    )
    status = bootstrap.open_paper_application(command_key="q5-controlled-static-open")
    bootstrap.bind_execution_policy(command_key="q5-controlled-static-bind")
    application = bootstrap.paper_application
    resources = bootstrap._paper_resources
    assert application is not None and resources is not None
    assert status["status"] == "NOT_READY"
    assert resources.model_ready is False
    assert resources.data_ready is False
    assert resources.paper_fill_ready is False
    report = resources._runtime_qualification_owner.inspect(
        resources=resources,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    assert report.state == "NOT_READY"
    assert network_calls == []
    return profile, lease, bootstrap, body, application, resources, network_calls


@pytest.fixture
def config6_model_application(tmp_path, monkeypatch):
    context = _config6_application_with_model_factory(tmp_path, monkeypatch)
    yield context
    context[2].close()
    context[1].close()


@pytest.fixture
def config6_all_market_model_application(tmp_path, monkeypatch):
    context = _config6_application_with_model_factory(
        tmp_path, monkeypatch, all_market=True,
    )
    yield context
    context[2].close()
    context[1].close()


def test_scope_digest_and_phase_inspection_use_original_lazy_owner_without_collect_recursion(
    config6_application, monkeypatch,
):
    _profile, lease, _bootstrap, body, application, resources = config6_application
    market_owner = resources.snapshot_resolver.__self__
    registry = market_owner._phase_evidence_registry
    assert type(market_owner) is resources_module.ObservedPaperMarketData
    assert registry.contracts == ()
    qualification_owner = resources._runtime_qualification_owner

    def forbidden_collect(**_kwargs):
        raise AssertionError("scope digest must not recurse through _collect")

    monkeypatch.setattr(qualification_owner, "_collect", forbidden_collect)
    resource_digest = resources.phase_selection_resources_scope_digest(
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    assert type(resource_digest) is str and len(resource_digest) == 64
    with monkeypatch.context() as scoped_patch:
        scoped_patch.setattr(resources, "snapshot_resolver", lambda _task: None)
        with pytest.raises(
            resources_module.PaperRuntimeResourceError,
            match="PAPER_PHASE_SELECTION_RESOURCES_SCOPE_INVALID",
        ):
            resources.phase_selection_resources_scope_digest(
                application=application,
                profile_lease=lease,
                execution_policy=application.spec.policy,
            )
    assert resources.snapshot_resolver.__self__ is market_owner
    assert market_owner.provider is None
    assert market_owner._provider_factories == ()
    phase_rows = _phase_runtime_dependencies(
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
        configuration=body,
        manifest=body["execution_bundle"]["policy_manifest"],
    )
    assert phase_rows
    assert all(row.state == "NOT_READY" for row in phase_rows)
    assert all(row.reason_code == "PHASE_PROVIDER_NOT_READY" for row in phase_rows)
    assert market_owner.provider is None
    assert market_owner.last_snapshot_provider_call_count == 0


def test_public_capacity_rows_cannot_reduce_default_config6_runtime_guard(
    config6_model_application, monkeypatch,
):
    """Copied public rows cannot qualify even a controlled reliable-basis route."""
    assert not team_capacity._AUDITED_CAPACITY_SOURCES
    _profile, _lease, _bootstrap, body, _application, resources, network_calls = config6_model_application
    factory = resources.research_team_runner_factory
    assert factory is not None
    original_registry = factory._capacity_registry
    original_owner = original_registry.capacity_owner
    assert type(original_owner) is TeamCapacityOwner
    first_route_hash, first_route = next(iter(original_owner._routes.items()))
    test_only_source = replace(
        _source(first_route, current_generation=[7]),
        source_id="CONTROLLED_SYNTHETIC_CONFIG4_TEST_ONLY",
        configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/4",
        account_id=body["account_id"],
    )
    with monkeypatch.context() as scoped_patch:
        scoped_patch.setattr(
            team_capacity, "_AUDITED_CAPACITY_SOURCES",
            MappingProxyType({original_owner._source_key(first_route): test_only_source}),
        )
        status = original_owner.reissue_route(first_route_hash)
        assert status.state == "NOT_READY"
        assert status.code == "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
    assert not team_capacity._AUDITED_CAPACITY_SOURCES
    assert original_owner.inspect_route(
        first_route, original_owner._clients[first_route_hash],
        configuration_digest=body["digest"],
        grant_identity=original_owner._grant_identity,
    ).code == "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
    controlled_configuration = copy.deepcopy(body)
    clients = {}
    counter_calls = []
    public_rows = []
    for role in controlled_configuration["team_role_routes"]:
        for route in (role["primary"], *role["fallbacks"]):
            original_hash = digest(route)
            route["capacity"]["capacity_basis"] = {
                "kind": "RELIABLE_MANUAL",
                "source_ref": "CONTROLLED_Q5_PUBLIC_ROW_ONLY",
                "observed_at": "2026-10-05T00:00:00+00:00",
            }
            route["capacity"]["token_count_method"] = {
                "method_id": "controlled-q5-public-row-counter@1",
                "source_ref": "CONTROLLED_Q5_PUBLIC_ROW_ONLY",
            }
            route_hash = digest(route)
            if route_hash in clients:
                continue
            # These exact clients keep the configured provider/grant route; the
            # altered capacity basis is test-only and never saved or published.
            original_client = original_owner._clients.get(original_hash)
            if original_client is None:
                original_client = next(iter(original_owner._clients.values()))
            clients[route_hash] = original_client
            public_rows.append(CapacityQualification.for_bound_route(
                route, lambda wire: counter_calls.append(wire) or 1,
            ))
    monkeypatch.setattr(factory, "_route_clients", MappingProxyType(clients))
    monkeypatch.setattr(factory, "_capacity_registry", TrustedCapacityRegistry(public_rows))

    reading = ClockReading(
        datetime(2026, 10, 6, 2, 0, tzinfo=timezone.utc),
        datetime(2026, 10, 6, 2, 0, 1, tzinfo=timezone.utc),
        "CONTROLLED_Q5_CLOCK",
    )
    rows = resources._runtime_qualification_owner._route_dependencies(
        controlled_configuration, reading,
    )
    capacity_rows = [row for row in rows if row.key.endswith(".capacity")]
    assert capacity_rows
    assert all(row.state == "NOT_READY" for row in capacity_rows)
    assert all(
        row.reason_code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"
        for row in capacity_rows
    )
    assert counter_calls == []
    assert network_calls == []
    assert not team_capacity._AUDITED_CAPACITY_SOURCES


def test_all_market_scope_reader_owner_is_specific_read_only_and_cash_only_valuation_uses_ledger(
    config6_all_market_model_application, monkeypatch,
):
    _profile, lease, _bootstrap, body, application, resources, network_calls = config6_all_market_model_application
    assert body["universe_mode"] == "ALL_MARKET"
    assert body["research_mode"] == "LAYERED"
    assert type(resources.research_scope_resolver) is resources_module._AllMarketResearchScopeResolver
    actual_scope_owner = resources.research_scope_resolver
    actual_scope_calls = []

    def forbidden_actual_scope_source(*_args, **_kwargs):
        actual_scope_calls.append("source")
        raise AssertionError("read-only scope inspection must not fetch quotes or clock")

    monkeypatch.setattr(actual_scope_owner, "_clock", forbidden_actual_scope_source)
    monkeypatch.setattr(actual_scope_owner, "_quote_provider_factory", forbidden_actual_scope_source)
    actual_scope = _runtime_scope_dependency(
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
        configuration=body,
    )
    assert actual_scope.state == "NOT_READY"
    assert actual_scope.reason_code == "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
    assert actual_scope_calls == []
    assert not resources_module._AUDITED_ALL_MARKET_SCOPE_SOURCES
    issued_status = resources.inspect_all_market_source_rights(
        application=application, profile_lease=lease,
        execution_policy=application.spec.policy, issue_rights=True,
    )
    assert issued_status.state == "NOT_READY"
    assert issued_status.code == "PAPER_CONFIG6_ALL_MARKET_SOURCE_RIGHTS_NOT_READY"
    assert actual_scope_calls == []
    calls = []

    def forbidden_reader():
        calls.append("reader")
        raise AssertionError("scope inspection must not open a provider")

    resolver = resources_module._AllMarketResearchScopeResolver(
        symbols=tuple(body["symbols"]),
        catalog_binding={"schema": "CONTROLLED_CATALOG"},
        quote_provider_factory=forbidden_reader,
        clock=forbidden_reader,
        model_client=object(),
        research_universe_max=4,
        snapshot_ready=True,
    )
    scope = resolver.inspect_runtime_scope(
        catalog_binding={"schema": "CONTROLLED_CATALOG"},
        configuration_digest=body["digest"],
        resources_scope_digest="a" * 64,
        resources=resources,
        application=application,
        profile_lease=lease,
        execution_policy=application.spec.policy,
    )
    assert scope.state == "NOT_READY"
    assert scope.code == "PAPER_CONFIG6_ALL_MARKET_SCOPE_BINDING_MISMATCH"
    assert calls == []

    reading = ClockReading(
        datetime(2026, 10, 6, 2, 0, tzinfo=timezone.utc),
        datetime(2026, 10, 6, 2, 0, 1, tzinfo=timezone.utc),
        "CONTROLLED_Q5_CLOCK",
    )
    ledger = application._runtime._ledger
    state = ledger.snapshot()
    cash_only = _valuation_dependency(
        resources=resources,
        application=application,
        configuration=body,
        ledger_state=state,
        reading=reading,
    )
    valuation_inputs = {
        "reason_code": cash_only.reason_code,
        "account_type": state.get("account_type"),
        "origin": state.get("origin"),
        "read_enabled": state.get("read_enabled"),
        "hard_lock": state.get("hard_lock"),
        "timing_pending": bool(state.get("timing_pending")),
        "pending_changes": bool(state.get("pending_changes")),
        "available_cash_present": state.get("available_cash") is not None,
        "lots_type": type(state.get("lots")).__name__,
        "lot_count": len(state["lots"]) if type(state.get("lots")) is list else None,
        "ledger_version": state.get("version"),
        "reading_origin": reading.origin,
        "reading_is_bounded": reading.lower <= reading.upper,
    }
    assert cash_only.state == "VERIFIED", valuation_inputs
    assert cash_only.key == "valuation"

    credit_schema = dict(state)
    credit_schema.update({
        "account_type": "PAPER_CREDIT",
        "state_schema": "AQN-PAPER-CREDIT-STATE/1",
        "policy_binding": {},
        "debts": [],
        "credit_resources": {},
        "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
    })
    monkeypatch.setattr(PaperLedgerStore, "snapshot", lambda _ledger: credit_schema)
    credit_rejected = _valuation_dependency(
        resources=resources,
        application=application,
        configuration=body,
        ledger_state=state,
        reading=reading,
    )
    assert credit_rejected.state == "NOT_READY"
    assert credit_rejected.reason_code == "PAPER_CONFIG6_VALUATION_LEDGER_CHANGED"

    with_position = dict(state)
    with_position["lots"] = [{
        "instrument_id": "CN.SH.600000", "quantity": 100,
        "cost": "1000.00", "order_id": "CONTROLLED_POSITION",
        "sellable_date": "2026-10-07",
    }]
    monkeypatch.setattr(PaperLedgerStore, "snapshot", lambda _ledger: with_position)
    missing_marks = _valuation_dependency(
        resources=resources,
        application=application,
        configuration=body,
        ledger_state=state,
        reading=reading,
    )
    assert missing_marks.state == "NOT_READY"
    assert missing_marks.reason_code == "PAPER_CONFIG6_VALUATION_TASK_BOUND_MARKS_REQUIRED"
    assert network_calls == []
