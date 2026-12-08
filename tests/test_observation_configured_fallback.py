"""Configured bounded fallback checks with real usage owners and test transport."""
from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.contracts import digest
from aq_next.providers.budgeted import (
    BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence, ReservationStatus,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.observation import ObservationModelDispatcher, ResearchObservationError
from aq_next.research.team import MODEL_ROLE_IDS
from test_limited_analysis_pipeline import make_limited_analysis_case
from test_team_role_router import _MESSAGES, _RESPONSE_FORMAT, _Opener, _StatusOpener, _TimeoutOpener, _route


def _chain_case(tmp_path, lease_factory, *, primary_opener, fallback_opener=None):
    case = make_limited_analysis_case(tmp_path, lease_factory, opener=primary_opener)
    route = _route("configured-fallback", provider="controlled-fallback", endpoint="http://127.0.0.1:9912/v1")
    route["capacity"]["max_input_bytes"] = 64_000
    route["capacity"]["output_tokens"] = 512
    opener = fallback_opener or _Opener()
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url=route["endpoint_identity"],
        quick_model=route["requested_model_id"], deep_model=route["requested_model_id"],
        protocol=route["protocol"], deployment=route["deployment"], api_key_ref=route["credential_ref"],
        timeout=route["timeout_seconds"], max_retries=0, max_output_tokens=512,
        max_input_bytes=64_000, compatibility_profile="CONTROLLED_TEST",
    )
    client = BudgetedModelClient(
        store=case.budget, grant_id="limited-test", provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"]),
        request_worst_cost=Decimal("1"), max_output_tokens=512, timeout_seconds=route["timeout_seconds"],
        max_response_bytes=route["capacity"]["max_response_bytes"], opener=opener,
    )
    original = case.dispatcher
    kwargs = {
        "role_routes": {role: (case.route, route) if role == "market_analyst" else (case.route,)
                        for role in MODEL_ROLE_IDS},
        "route_clients": {digest(case.route): case.client, digest(route): client},
        "capacity_registry": None, "observation_only": True,
        "record_store": case.records, "profile_lease": case.lease,
        "model_grant_identity": case.client.usage_grant_identity,
        "model_budget_store": case.budget, "configuration_digest": "c" * 64,
        "clock": original._clock, "clock_ready": original._clock_ready,
    }
    case.dispatcher = ObservationModelDispatcher(**kwargs)
    case.fallback_client, case.fallback_opener, case.fallback_route = client, opener, route
    case.dispatcher_kwargs = kwargs
    return case


def _complete(case):
    return case.dispatcher.complete_role("market_analyst", "controlled-logical-request", _MESSAGES, _RESPONSE_FORMAT)


def test_observation_uses_configured_fallback_after_recorded_http_failure(tmp_path, isolated_profile_lease_factory):
    primary = _StatusOpener(500)
    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=primary)
    envelope, usage = _complete(case)
    assert len(primary.calls) == len(case.fallback_opener.calls) == 1
    assert envelope.receipt.model == case.fallback_route["requested_model_id"]
    assert [(row["route_index"], row["provider_id"], row["status"]) for row in usage["routes"]] == [
        (0, case.route["provider_id"], "FAILED"), (1, case.fallback_route["provider_id"], "SUCCEEDED"),
    ]
    assert usage["routes"][0]["reservation_status"] == "FAILED"
    assert usage["routes"][1]["attempt_id"] == envelope.receipt.request_id
    assert all(row["logical_request_id"] == "controlled-logical-request" for row in usage["routes"])
    assert len(set(usage["request_ids"])) == 2
    assert usage["calls"] is None and usage["actual_cost_total"] is None
    assert usage["reserved_cost_status"] == "UNKNOWN"
    assert case.budget.state("limited-test").used_calls == 2


@pytest.mark.parametrize("status", [401, 403, 429])
def test_observation_does_not_fallback_after_auth_or_rate_refusal(tmp_path, isolated_profile_lease_factory, status):
    primary = _StatusOpener(status)
    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=primary)
    with pytest.raises(ResearchObservationError) as failure:
        _complete(case)
    assert len(primary.calls) == 1 and case.fallback_opener.calls == []
    assert failure.value.usage["routes"][0]["reservation_status"] == "FAILED"
    assert failure.value.usage["calls"] is None


def test_observation_does_not_fallback_after_unknown_timeout(tmp_path, isolated_profile_lease_factory):
    primary = _TimeoutOpener()
    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=primary)
    with pytest.raises(ResearchObservationError, match="TIMEOUT") as failure:
        _complete(case)
    assert len(primary.calls) == 1 and case.fallback_opener.calls == []
    assert case.client.reservation("controlled-logical-request").status is ReservationStatus.INDETERMINATE
    assert failure.value.usage["routes"][0]["status"] == "UNCONFIRMED"
    assert failure.value.usage["actual_cost_total"] is None


def test_observation_rechecks_revoked_grant_before_fallback_send(tmp_path, isolated_profile_lease_factory):
    primary = _StatusOpener(500)
    holder = {}

    def revoke_during_primary(request, *, timeout):
        holder["case"].budget.revoke_grant("limited-test")
        return primary(request, timeout=timeout)

    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=revoke_during_primary)
    holder["case"] = case
    with pytest.raises(ResearchObservationError, match="GRANT_REVOKED") as failure:
        _complete(case)
    assert len(primary.calls) == 1 and case.fallback_opener.calls == []
    assert len(failure.value.usage["routes"]) == 2
    assert failure.value.usage["routes"][1]["reservation_status"] is None


def test_observation_rechecks_guard_before_fallback_send(tmp_path, isolated_profile_lease_factory):
    primary = _StatusOpener(500)
    ready = [True]

    def invalidate_during_primary(request, *, timeout):
        ready[0] = False
        return primary(request, timeout=timeout)

    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=invalidate_during_primary)
    case.dispatcher._clock_ready = lambda: ready[0]
    with pytest.raises(ResearchObservationError, match="TRUSTED_CLOCK_NOT_READY"):
        _complete(case)
    assert len(primary.calls) == 1 and case.fallback_opener.calls == []


def test_observation_validates_fallback_client_binding_before_primary_call(tmp_path, isolated_profile_lease_factory):
    primary = _Opener()
    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=primary)
    kwargs = dict(case.dispatcher_kwargs)
    kwargs["route_clients"] = {digest(case.route): case.client, digest(case.fallback_route): case.client}
    with pytest.raises(ResearchObservationError, match="ROLE_CLIENT_BINDING_MISMATCH"):
        ObservationModelDispatcher(**kwargs)
    assert primary.calls == [] and case.fallback_opener.calls == []


def test_strict_dispatcher_does_not_admit_missing_capacity_authority(tmp_path, isolated_profile_lease_factory):
    case = _chain_case(tmp_path, isolated_profile_lease_factory, primary_opener=_Opener())
    kwargs = dict(case.dispatcher_kwargs)
    kwargs.pop("observation_only")
    with pytest.raises(ResearchObservationError, match="TEAM_OBSERVATION_BINDING_INVALID"):
        ObservationModelDispatcher(**kwargs)
    assert case.fallback_opener.calls == []
