"""Synthetic audited entry tests the real owner/router; never production authority."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
from types import MappingProxyType
import copy
import threading

import pytest

from aq_next.contracts import digest
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.configured_model import public_connection_digest
from aq_next.providers.budgeted import BudgetRequestType
from aq_next.research import team_capacity
from aq_next.research.openai_responses_input_tokens import OpenAIResponsesInputTokenCounter, OpenAIResponsesInputTokenError
from aq_next.research.team_binding import build_team_binding
from aq_next.research.team_capacity import TeamCapacityError
from aq_next.research.team_router import TrustedCapacityRegistry, TrustedTeamRoleRouter, TeamRoleRouterError
from test_team_capacity_owner_q5 import _source
from test_team_role_router import _binding, _make_router, _create_request, _MESSAGES, _RESPONSE_FORMAT, _POINT, _Response


def make_context(tmp_path, monkeypatch, lease_factory, *, guard, before_count=None, audited=True, personal_guard=None):
    binding = copy.deepcopy(_binding())
    binding.pop("binding_hash")
    for role in binding["roles"]:
        route = role["primary"]
        route.update(protocol="openai-responses", endpoint_identity="https://api.openai.com/v1",
                     deployment="USER_CONFIGURED_REMOTE")
        route["public_connection_digest"] = public_connection_digest(
            provider_id=route["provider_id"], endpoint=route["endpoint_identity"],
            protocol=route["protocol"], deployment=route["deployment"], credential_ref=route["credential_ref"],
        )
    binding = build_team_binding(binding)
    calls = []
    def transport(request, **_):
        calls.append(request)
        if request.full_url.endswith("input_tokens"):
            if before_count:
                before_count()
            return _Response({"object": "response.input_tokens", "input_tokens": 19}, request.full_url)
        return _Response({"output_text": '{"ok":true}', "usage": {"output_tokens": 3, "input_tokens": 19}},
                         request.full_url)
    routes = {digest(row["primary"]): row["primary"] for row in binding["roles"]}
    binding, records, budget, _, clients, _ = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        opener_overrides={key: transport for key in routes}, isolated_profile_lease_factory=lease_factory,
    )
    config = {"schema": "AQN-PAPER-ACCOUNT-CONFIG/6", "digest": binding["preset_digest"],
        "account_id": binding["account_id"], "model_account_id": binding["account_id"],
        "model_grant_id": binding["usage_grant"]["grant_id"],
        "model_grant_version": binding["usage_grant"]["version"],
        "team_role_routes": [{"role_id": row["role_id"], "primary": row["primary"], "fallbacks": []}
                             for row in binding["roles"]]}
    generation = [7]
    if audited:
        sources = {team_capacity.TeamCapacityOwner._source_key(route): replace(
            _source(route, current_generation=generation), counter=OpenAIResponsesInputTokenCounter,
        ) for route in routes.values()}
        monkeypatch.setattr(team_capacity, "_AUDITED_CAPACITY_SOURCES", MappingProxyType(sources))
    owner = team_capacity._create_team_capacity_owner(config, clients, _token=team_capacity._OWNER_TOKEN)
    router = TrustedTeamRoleRouter(binding=binding, record_store=records, route_clients=clients,
        capacity_registry=TrustedCapacityRegistry(_owner=owner),
        clock=lambda: ClockReading(_POINT, _POINT, "CONTROLLED"), clock_ready=lambda: True,
        input_count_dispatch_guard=guard, personal_research_dispatch_guard=personal_guard)
    return binding, records, budget, clients, owner, router, calls, generation


def test_original_router_counts_once_then_generation_only_replays_typed_receipt(tmp_path, monkeypatch, isolated_profile_lease_factory):
    contexts = []
    state = make_context(tmp_path, monkeypatch, isolated_profile_lease_factory,
                         guard=lambda context: contexts.append(context) or None)
    binding, records, budget, _, owner, router, calls, _ = state
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "QUALIFIED"
    assert preflight["routes"][0]["input_tokens"] == 19
    # The same preflight reuses the original account count, rather than sending again.
    router.preflight("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    original_reserve = budget.reserve
    def generation_only(*args, **kwargs):
        assert kwargs.get("request_type") is not BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
        return original_reserve(*args, **kwargs)
    monkeypatch.setattr(budget, "reserve", generation_only)
    result = router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert result.receipt.content == '{"ok":true}'
    assert len(calls) == 2 and calls[0].full_url.endswith("input_tokens") and calls[1].full_url.endswith("responses")
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 2
    assert all(context["account_id"] == binding["account_id"] and context["binding_hash"] == binding["binding_hash"]
               and context["configuration_digest"] == owner.configuration_digest for context in contexts)
    assert contexts[0]["wire_bytes"] and type(contexts[0]) is type(MappingProxyType({}))


@pytest.mark.parametrize("revocation", ["preflight", "before_count"])
def test_d041_remote_token_count_never_sends_research_when_personal_policy_denies(tmp_path, monkeypatch, isolated_profile_lease_factory, revocation):
    state = {"denied": revocation == "preflight"}
    def prior_guard(_context):
        state["denied"] = True
        return None
    binding, records, budget, _, _, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory, guard=prior_guard,
        personal_guard=lambda _: "PERSONAL_RESEARCH_MODEL_ROUTE_UNSUPPORTED" if state["denied"] else None,
    )
    _, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "REJECTED"
    assert calls == []
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0


@pytest.mark.parametrize("audited,guard", [(True, None), (False, lambda _: None), (True, lambda _: "SOURCE_RIGHTS_UNKNOWN")])
def test_no_original_authority_or_prior_source_guard_means_no_external_count(tmp_path, monkeypatch, isolated_profile_lease_factory, audited, guard):
    binding, records, budget, _, _, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory, guard=guard, audited=audited)
    _, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "REJECTED"
    assert calls == [] and budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0


def test_source_revoked_after_preflight_blocks_generation_without_new_count(tmp_path, monkeypatch, isolated_profile_lease_factory):
    allowed = [True]
    binding, records, _, _, _, router, calls, _ = make_context(tmp_path, monkeypatch, isolated_profile_lease_factory,
        guard=lambda _: None if allowed[0] else "SOURCE_RIGHTS_REVOKED")
    request, _ = _create_request(binding, records, router)
    allowed[0] = False
    with pytest.raises(TeamRoleRouterError):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert len(calls) == 1 and calls[0].full_url.endswith("input_tokens")


def test_owner_revocation_during_count_blocks_result_and_original_lock_is_free(tmp_path, monkeypatch, isolated_profile_lease_factory):
    entered, release = threading.Event(), threading.Event()
    def wait():
        assert budget._profile_lease._active_operations.get(threading.get_ident(), 0) == 0
        entered.set()
        assert release.wait(20)
    binding, records, budget, clients, owner, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory, guard=lambda _: None, before_count=wait)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(_create_request, binding, records, router)
        try:
            assert entered.wait(20)
            owner.revoke_route(next(iter(clients)))
            assert budget.reserve(binding["usage_grant"]["grant_id"], "independent", "c" * 64,
                                  Decimal("1"), 16).newly_created
        finally:
            release.set()
        _, preflight = future.result()
    assert preflight["routes"][0]["status"] == "REJECTED" and len(calls) == 1


def test_wrong_account_and_recheck_without_receipt_cannot_start_a_count(tmp_path, monkeypatch, isolated_profile_lease_factory):
    binding, _, _, clients, owner, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory, guard=lambda _: None)
    route_hash, client = next(iter(clients.items()))
    prepared = client.prepare_request(_MESSAGES, response_format=_RESPONSE_FORMAT)
    context = router._count_request_context("market_analyst", "never-counted", route_hash, prepared)
    with pytest.raises(TeamCapacityError) as error:
        owner.count_request_wire(route_hash, prepared.wire_bytes,
            request_context={**context, "account_id": "different"}, pre_dispatch_guard=lambda: None)
    assert error.value.code == "PAPER_TEAM_CAPACITY_BINDING_MISMATCH"
    with pytest.raises(TeamCapacityError) as error:
        owner.revalidate_request_wire(route_hash, prepared.wire_bytes, 19,
            request_context=context, pre_dispatch_guard=lambda: None)
    assert error.value.code == "PAPER_TEAM_CAPACITY_COUNT_RECEIPT_UNAVAILABLE"
    assert calls == []


def test_prior_source_capability_change_during_count_suppresses_preflight(tmp_path, monkeypatch, isolated_profile_lease_factory):
    allowed = [True]
    binding, records, _, _, _, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory,
        guard=lambda _: None if allowed[0] else "SOURCE_BINDING_CHANGED",
        before_count=lambda: allowed.__setitem__(0, False))
    _, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "REJECTED"
    assert len(calls) == 1 and calls[0].full_url.endswith("input_tokens")


def test_readonly_count_receipt_cannot_authorize_another_wire(tmp_path, monkeypatch, isolated_profile_lease_factory):
    binding, records, budget, clients, owner, router, calls, _ = make_context(
        tmp_path, monkeypatch, isolated_profile_lease_factory, guard=lambda _: None)
    request, _ = _create_request(binding, records, router)
    route_hash, client = next(iter(clients.items()))
    changed = client.prepare_request([{"role": "user", "content": "changed exact input"}], response_format=_RESPONSE_FORMAT)
    context = router._count_request_context("market_analyst", request["request_id"], route_hash, changed)
    def no_reserve(*_, **__):
        raise AssertionError("read-only receipt must not reserve")
    monkeypatch.setattr(budget, "reserve", no_reserve)
    with pytest.raises(OpenAIResponsesInputTokenError):
        owner.revalidate_request_wire(route_hash, changed.wire_bytes, 19,
                                      request_context=context, pre_dispatch_guard=lambda: None)
    assert len(calls) == 1
