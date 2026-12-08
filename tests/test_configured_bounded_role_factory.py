"""Controlled factory seam: original saved-role producer, owners, no model I/O."""
from copy import deepcopy
from dataclasses import asdict
from types import SimpleNamespace
import pytest
from aq_next.contracts import digest
from aq_next.providers.budgeted import BudgetKind
from aq_next.providers.configured_model import (
    ConfiguredModelError, load_configured_model, _role_client_credential_dispatch_fence,
)
from aq_next.providers.model_fallback_discovery import ModelFallbackDiscovery, ModelFallbackDiscoveryError, create_discovered_role_usage_client, route_service_identity
from aq_next.providers.team_model_config import default_team_model_config
from aq_next.research.team_capacity import build_config4_team_role_routes
from test_model_credential_binding_q6 import _setup


@pytest.fixture
def configured_case(tmp_path, monkeypatch):
    profile, lease, config, settings, old_client, _, calls = _setup(tmp_path, monkeypatch)
    try:
        capability = load_configured_model(profile, expected_model=config.deep_model, profile_lease=lease)
        rows = build_config4_team_role_routes(
            asdict(config), default_team_model_config(), max_input_bytes=4096,
            max_output_tokens=1_536, timeout_seconds=2,
            unknown_observed_at="2026-10-31T00:00:00+00:00",
        )
        yield SimpleNamespace(capability=capability, lease=lease, config=config, settings=settings,
                              store=old_client.budget_store, rows=rows, calls=calls)
    finally:
        lease.close()


def bind(case, route, *, source=None):
    policy = source or {"team_role_routes": [
        {**row, "primary": deepcopy(route)} for row in case.rows
    ]}
    case.store.ensure_model_usage_grant(
        "bounded-factory@1", 1, "bounded-account", source_config=policy,
        max_output_tokens=1_536, max_input_bytes=4096,
    )
    return case.capability.create_role_usage_client(
        route, store=case.store, grant_id="bounded-factory@1", grant_version=1,
        account_id="bounded-account", usage_profile_lease=case.lease,
        usage_policy_source_config=policy,
    )


def test_saved_role_producer_bounded_route_constructs_without_qualification(configured_case):
    case = configured_case
    route = case.rows[0]["primary"]
    before = deepcopy(route)
    assert route["capacity"]["admission_mode"] == "BOUNDED"
    assert route["capacity"]["context_tokens"] is None
    client = bind(case, route)
    assert client.usage_grant_identity == ("bounded-factory@1", 1, "bounded-account", BudgetKind.MODEL)
    assert client.max_input_bytes == 4096 and client.max_output_tokens == 1_536
    assert route == before
    assert case.store.state("bounded-factory@1").used_calls == 0
    assert case.calls == []


def selected_route(case):
    route = case.rows[0]["primary"]
    # Actual directory producer, controlled metadata only, no discovery/network.
    return ModelFallbackDiscovery(lambda **_: {})._candidate_route(
        route, {"id": route["requested_model_id"]},
        service_hash=digest(route_service_identity(route)), listing_digest="b" * 64,
        policy_digest="c" * 64, observed_at="2026-10-31T00:00:00+00:00",
        price_status="UNKNOWN", price=None,
    )


def discover_client(case, route):
    return create_discovered_role_usage_client(
        capability=case.capability, route=route, store=case.store,
        grant_id="bounded-factory@1", grant_version=1, account_id="bounded-account",
        usage_profile_lease=case.lease,
        usage_policy_source_config={"team_role_routes": case.rows},
    )


def test_selected_route_metadata_remains_exactly_bound(configured_case):
    case = configured_case
    bind(case, case.rows[0]["primary"])
    route = selected_route(case)
    before = deepcopy(route)
    client = discover_client(case, route)
    assert client.model_id == route["requested_model_id"]
    assert route == before and route["selection_evidence"]["price_per_million_usd"] is None
    changed = deepcopy(route)
    changed["selection_evidence"]["service_digest"] = "e" * 64
    with pytest.raises(ModelFallbackDiscoveryError, match="MODEL_FALLBACK_EVIDENCE_BINDING_MISMATCH"):
        discover_client(case, changed)
    # Directory metadata never becomes a newly persisted grant policy.
    assert client.budget_status()["used_calls"] == 0 and case.calls == []


@pytest.mark.parametrize("change", ["mode", "limit", "evidence"])
def test_extended_route_invalid_values_never_construct(configured_case, change):
    case = configured_case
    route = selected_route(case)
    if change == "mode":
        route["capacity"]["admission_mode"] = "QUALIFIED"
    elif change == "limit":
        route["capacity"]["max_input_bytes"] = 100_000_001
    else:
        route["selection_evidence"]["listing_digest"] = "not-a-digest"
    bind(case, case.rows[0]["primary"])
    with pytest.raises(ModelFallbackDiscoveryError, match="MODEL_FALLBACK_ROUTE_INVALID"):
        discover_client(case, route)
    assert case.calls == []


def test_bounded_route_retains_original_credential_revocation(configured_case):
    case = configured_case
    client = bind(case, case.rows[0]["primary"])
    case.settings.save({**asdict(case.config), "clear_api_key": True})
    with pytest.raises(ConfiguredModelError, match="PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"):
        with _role_client_credential_dispatch_fence(client):
            client.complete("must-not-send", [{"role": "user", "content": "controlled"}])
    assert case.calls == [] and case.store.state("bounded-factory@1").used_calls == 0
