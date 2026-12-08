"""CONTROLLED CONFIG/7 static capacity-owner identity; no network or model."""

from __future__ import annotations

from decimal import Decimal

import pytest

import aq_next.paper_account_config as account_config
from aq_next.contracts import digest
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
from aq_next.research import team_capacity

from test_daily_account_config import body as daily_body


def _forbidden_transport(*_args, **_kwargs):
    raise AssertionError("controlled CONFIG/7 owner must never dispatch a model call")


def _routes_by_digest(configuration):
    rows = {}
    for role in configuration["team_role_routes"]:
        for route in (role["primary"], *role["fallbacks"]):
            rows[digest(route)] = route
    return rows


def _single_route(configuration):
    route_hash, route = next(iter(_routes_by_digest(configuration).items()))
    return route_hash, route


def _budget_store(
    tmp_path, configuration, *, isolated_profile_lease_factory,
    grant_id=None, account_id=None, store_name="controlled-config7-budget",
):
    routes = list(_routes_by_digest(configuration).values())
    path = tmp_path / store_name / "model-budget.sqlite3"
    store = BudgetStore(
        path, profile_lease=isolated_profile_lease_factory(path, parent=True),
    )
    store.register_grant(BudgetGrant(
        configuration["model_grant_id"] if grant_id is None else grant_id,
        int(configuration["model_grant_version"]),
        configuration["model_account_id"] if account_id is None else account_id,
        BudgetKind.MODEL,
        "TEST_UNITS",
        Decimal("100"),
        Decimal("1"),
        100,
        max(route["capacity"]["output_tokens"] for route in routes),
        max(route["capacity"]["max_input_bytes"] for route in routes),
    ))
    return store


def _route_clients(configuration, store, *, model=None):
    clients = {}
    for route_hash, route in _routes_by_digest(configuration).items():
        provider_config = LLMProviderConfig(
            provider_type="openai-compatible",
            base_url=route["endpoint_identity"],
            quick_model=route["requested_model_id"] if model is None else model,
            deep_model=route["requested_model_id"] if model is None else model,
            protocol=route["protocol"],
            deployment=route["deployment"],
            api_key_ref=route["credential_ref"],
            timeout=route["timeout_seconds"],
            max_retries=0,
            max_output_tokens=route["capacity"]["output_tokens"],
            max_input_bytes=route["capacity"]["max_input_bytes"],
            compatibility_profile="CONTROLLED_TEST",
        )
        clients[route_hash] = BudgetedModelClient(
            store=store,
            grant_id=configuration["model_grant_id"],
            provider_config=provider_config,
            api_key=None,
            evidence=ModelServiceEvidence(
                EvidenceOrigin.TEST_SERVER,
                ModelLocation.LOCAL,
                route["provider_id"],
            ),
            request_worst_cost=Decimal("1"),
            max_output_tokens=route["capacity"]["output_tokens"],
            timeout_seconds=route["timeout_seconds"],
            max_response_bytes=route["capacity"]["max_response_bytes"],
            opener=_forbidden_transport,
            enforce_budget=True,
        )
    return clients


def _create_owner(configuration, clients):
    return team_capacity._create_team_capacity_owner(
        configuration, clients, _token=team_capacity._OWNER_TOKEN,
    )


def test_config7_saved_body_binds_the_original_owner_and_stays_closed(
    tmp_path, *, isolated_profile_lease_factory,
):
    configuration = daily_body()
    store = _budget_store(
        tmp_path, configuration,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    clients = _route_clients(configuration, store)
    owner = _create_owner(configuration, clients)

    assert type(owner) is team_capacity.TeamCapacityOwner
    assert team_capacity.is_team_capacity_owner(owner)
    assert owner._configuration_schema == account_config.SCHEMA_V7
    assert owner.configuration_digest == configuration["digest"]
    assert owner.owner_generation == 0
    assert owner._issued == {}
    assert not team_capacity._AUDITED_CAPACITY_SOURCES

    route_hash, route = _single_route(configuration)
    status = owner.inspect_route(
        route,
        clients[route_hash],
        configuration_digest=configuration["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.state == "NOT_READY"
    assert status.code == "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
    assert owner.qualification(route_hash) is None
    with pytest.raises(team_capacity.TeamCapacityError) as counting:
        owner.count_exact_wire(route_hash, b"controlled-config7-wire")
    assert counting.value.code == "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"


@pytest.mark.parametrize(
    "change",
    ("minute_field", "schema6", "daily_source", "model_account", "model_grant"),
)
def test_config7_owner_rejects_mixed_or_resigned_bodies(
    change, tmp_path, *, isolated_profile_lease_factory,
):
    configuration = daily_body()
    if change == "minute_field":
        configuration["minute_bar_source_provider_contract_ids"] = ["EFINANCE"]
    elif change == "schema6":
        configuration["schema"] = account_config.SCHEMA_V6
    elif change == "daily_source":
        configuration["daily_bar_source_provider_contract_ids"] = ["CONTROLLED-OTHER"]
    elif change == "model_account":
        configuration["model_account_id"] = "CONTROLLED-OTHER-ACCOUNT"
    else:
        configuration["model_grant_id"] = "paper-model-grant-" + "0" * 24
    configuration["digest"] = account_config._body_digest(configuration)

    store = _budget_store(
        tmp_path, configuration,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
        store_name="controlled-config7-tampered-budget",
    )
    clients = _route_clients(configuration, store)
    with pytest.raises(team_capacity.TeamCapacityError) as rejected:
        _create_owner(configuration, clients)
    assert rejected.value.code == "PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID"


@pytest.mark.parametrize(
    "mismatch",
    ("incomplete_body", "missing_client", "wrong_model_client", "wrong_grant_account"),
)
def test_config7_owner_rejects_incomplete_body_or_route_client_grant_mismatch(
    mismatch, tmp_path, *, isolated_profile_lease_factory,
):
    saved = daily_body()
    configuration = saved
    if mismatch == "incomplete_body":
        configuration = {
            "schema": account_config.SCHEMA_V7,
            "digest": "d" * 64,
            "account_id": saved["account_id"],
            "model_grant_id": saved["model_grant_id"],
            "model_grant_version": saved["model_grant_version"],
            "model_account_id": saved["model_account_id"],
            "team_role_routes": saved["team_role_routes"],
        }
        store = _budget_store(
            tmp_path, saved,
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
        clients = _route_clients(saved, store)
    elif mismatch == "missing_client":
        clients = {}
    elif mismatch == "wrong_model_client":
        store = _budget_store(
            tmp_path, saved,
            isolated_profile_lease_factory=isolated_profile_lease_factory,
        )
        clients = _route_clients(saved, store, model="controlled-other-model")
    else:
        store = _budget_store(
            tmp_path, saved,
            isolated_profile_lease_factory=isolated_profile_lease_factory,
            account_id="CONTROLLED-OTHER-ACCOUNT",
            store_name="controlled-config7-other-account-budget",
        )
        clients = _route_clients(saved, store)

    with pytest.raises(team_capacity.TeamCapacityError) as rejected:
        _create_owner(configuration, clients)
    assert rejected.value.code == "PAPER_TEAM_CAPACITY_OWNER_BINDING_INVALID"


def test_config6_static_owner_node_is_unchanged_after_the_config7_extension(
    tmp_path, *, isolated_profile_lease_factory,
):
    saved = daily_body()
    store = _budget_store(
        tmp_path, saved,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
        store_name="controlled-config6-compat-budget",
    )
    clients = _route_clients(saved, store)
    configuration = {
        "schema": account_config.SCHEMA_V6,
        "digest": "d" * 64,
        "account_id": saved["account_id"],
        "model_account_id": saved["model_account_id"],
        "model_grant_id": saved["model_grant_id"],
        "model_grant_version": saved["model_grant_version"],
        "team_role_routes": saved["team_role_routes"],
    }
    owner = _create_owner(configuration, clients)

    assert owner._configuration_schema == account_config.SCHEMA_V6
    assert owner.configuration_digest == "d" * 64
    route_hash, route = _single_route(configuration)
    status = owner.inspect_route(
        route,
        clients[route_hash],
        configuration_digest=configuration["digest"],
        grant_identity=owner._grant_identity,
    )
    assert status.state == "NOT_READY"
    assert status.code == "PAPER_TEAM_CAPACITY_BASIS_UNKNOWN"
    assert owner.qualification(route_hash) is None
