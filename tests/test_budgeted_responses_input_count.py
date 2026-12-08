"""Controlled original-ledger count transport; no live credential or network."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
import json
import threading

import pytest

from aq_next.providers.budgeted import (
    BudgetGrant, BudgetKind, BudgetRequestType, BudgetStore, BudgetedModelClient, BudgetedProviderError,
    ConsumptionPolicy, EvidenceOrigin, ModelLocation, ModelServiceEvidence, ReservationStatus,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.openai_responses_input_tokens import (
    OpenAIResponsesInputTokenCounter, OpenAIResponsesInputTokenError,
)

ENDPOINT = "https://api.openai.com/v1/responses/input_tokens"


class Response:
    def __init__(self, payload=None, url=ENDPOINT):
        self.body = json.dumps(payload if payload is not None else {
            "object": "response.input_tokens", "input_tokens": 37,
        }).encode()
        self.url = url

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, limit=-1):
        return self.body if limit < 0 else self.body[:limit]

    def geturl(self):
        return self.url


def setup_client(tmp_path, lease_factory, transport, *, base="https://api.openai.com/v1"):
    path = tmp_path / "usage.sqlite3"
    lease = lease_factory(path, parent=True)
    store = BudgetStore(path, profile_lease=lease)
    store.register_grant(BudgetGrant(
        grant_id="count", grant_version=1, account_id="count-account", kind=BudgetKind.MODEL,
        currency="USD", total_limit=Decimal("8"), max_request_cost=Decimal("1"),
        max_calls=8, max_output_tokens=16, consumption_policy=ConsumptionPolicy.LIMITED,
    ))
    client = BudgetedModelClient(
        store=store, grant_id="count", provider_config=LLMProviderConfig(
            provider_type="openai-compatible", protocol="openai-responses", base_url=base,
            quick_model="controlled-count-model", deep_model="controlled-count-model",
        ), api_key="controlled-fixture-only", request_worst_cost="1", max_output_tokens=16,
        timeout_seconds=5, opener=transport,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "CONTROLLED_COUNT"),
    )
    route = {
        "requested_model_id": client.model_id, "provider_id": client.provider_id,
        "endpoint_identity": client.endpoint_identity, "protocol": client.protocol,
        "deployment": client.deployment, "credential_ref": client.credential_ref,
        "request_options": dict(client.request_options), "timeout_seconds": client.timeout_seconds,
        "capacity": {"max_input_bytes": client.max_input_bytes, "output_tokens": client.max_output_tokens,
                     "max_response_bytes": client.max_response_bytes},
    }
    prepared = client.prepare_request([{"role": "user", "content": "controlled source"}])
    captured = []
    OpenAIResponsesInputTokenCounter.for_route(route, transport=lambda request: (
        captured.append(request) or {"object": "response.input_tokens", "input_tokens": 1}
    ))(prepared.wire_bytes)
    return client, store, lease, route, prepared.wire_bytes, captured[0]


def test_original_account_counter_one_send_and_replay_preserve_cost_and_exact_wire(tmp_path, isolated_profile_lease_factory):
    calls = []
    client, store, lease, route, wire, request = setup_client(
        tmp_path, isolated_profile_lease_factory,
        lambda req, **kwargs: calls.append((req, kwargs)) or Response(),
    )
    counter = OpenAIResponsesInputTokenCounter.for_budgeted_client(
        route, client=client, request_id="run-role-1", pre_dispatch_guard=lambda: None,
    )
    assert counter(wire) == counter(wire) == 37
    assert len(calls) == 1 and calls[0][0].full_url == ENDPOINT
    assert calls[0][0].data == request.body
    assert "max_output_tokens" not in json.loads(calls[0][0].data)
    receipt = store.reservation("count", "INPUT-COUNT:run-role-1")
    assert receipt.status is ReservationStatus.SUCCEEDED
    assert receipt.request_type is BudgetRequestType.RESPONSES_INPUT_TOKEN_COUNT
    assert receipt.output_tokens is None and receipt.output is None and receipt.input_tokens == 37
    assert store.state("count").used_calls == 1
    assert store.state("count").reserved_cost == Decimal("1")
    # The count is not an audited context/capacity qualification.
    from aq_next.research.team_capacity import _AUDITED_CAPACITY_SOURCES
    assert not _AUDITED_CAPACITY_SOURCES


def test_pending_count_has_no_lease_or_store_lock_and_concurrent_retry_never_sends(tmp_path, isolated_profile_lease_factory):
    entered, release = threading.Event(), threading.Event()
    calls = []
    def transport(req, **_):
        calls.append(req)
        assert lease._active_operations.get(threading.get_ident(), 0) == 0
        assert lease._commit_operations.get(threading.get_ident(), 0) == 0
        entered.set()
        assert release.wait(3)
        return Response()
    client, store, lease, _, _, request = setup_client(tmp_path, isolated_profile_lease_factory, transport)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(client.count_responses_input_tokens, "pending", request, pre_dispatch_guard=lambda: None)
        try:
            assert entered.wait(2)
            with pytest.raises(BudgetedProviderError, match="already reserved") as error:
                client.count_responses_input_tokens("pending", request, pre_dispatch_guard=lambda: None)
            assert error.value.code == "REQUEST_IN_PROGRESS"
            # An independent original-ledger mutation progresses during the transport wait.
            other = store.reserve("count", "independent", "b" * 64, Decimal("1"), 16)
            assert other.newly_created
        finally:
            release.set()
        assert json.loads(future.result())["input_tokens"] == 37
    assert len(calls) == 1


@pytest.mark.parametrize("failure", ["timeout", "malformed", "redirect", "guard_revoked", "grant_revoked"])
def test_failed_or_unknown_count_is_not_reissued_or_exposed(tmp_path, isolated_profile_lease_factory, failure):
    calls = []
    allowed = [True]
    def transport(req, **_):
        calls.append(req)
        if failure == "timeout":
            raise TimeoutError("controlled")
        if failure == "malformed":
            return Response({"object": "response.input_tokens", "input_tokens": True})
        if failure == "redirect":
            return Response(url="https://api.openai.com/v1/responses")
        if failure == "guard_revoked":
            allowed[0] = False
        if failure == "grant_revoked":
            store.revoke_grant("count")
        return Response()
    client, store, _, _, _, request = setup_client(tmp_path, isolated_profile_lease_factory, transport)
    guard = lambda: None if allowed[0] else "SOURCE_RIGHTS_REVOKED"
    with pytest.raises(BudgetedProviderError):
        client.count_responses_input_tokens("failure", request, pre_dispatch_guard=guard)
    receipt = store.reservation("count", "INPUT-COUNT:failure")
    assert receipt.status is (ReservationStatus.INDETERMINATE if failure == "timeout" else ReservationStatus.FAILED)
    assert receipt.output is None
    with pytest.raises(BudgetedProviderError):
        client.count_responses_input_tokens("failure", request, pre_dispatch_guard=guard)
    assert len(calls) == 1 and store.state("count").reserved_cost == Decimal("1")


def test_replayed_count_still_checks_current_send_authority_and_exact_identity(tmp_path, isolated_profile_lease_factory):
    calls = []
    client, store, _, _, _, request = setup_client(tmp_path, isolated_profile_lease_factory,
        lambda req, **_: calls.append(req) or Response())
    client.count_responses_input_tokens("replay", request, pre_dispatch_guard=lambda: None)
    with pytest.raises(BudgetedProviderError) as error:
        client.count_responses_input_tokens("replay", request, pre_dispatch_guard=lambda: "SOURCE_CHANGED")
    assert error.value.code == "SOURCE_CHANGED"
    with pytest.raises(BudgetedProviderError) as error:
        client.count_responses_input_tokens("replay", replace(request, model_id="other"), pre_dispatch_guard=lambda: None)
    assert error.value.code == "INPUT_COUNT_REQUEST_INVALID"
    assert len(calls) == 1 and store.state("count").used_calls == 1


def test_caller_held_lease_and_wrong_route_rejected_without_reservation(tmp_path, isolated_profile_lease_factory):
    calls = []
    client, store, lease, route, _, request = setup_client(tmp_path, isolated_profile_lease_factory,
        lambda req, **_: calls.append(req) or Response())
    with lease.operation(), pytest.raises(BudgetedProviderError) as error:
        client.count_responses_input_tokens("held", request, pre_dispatch_guard=lambda: None)
    assert error.value.code == "INPUT_COUNT_LEASE_OPERATION_HELD"
    with pytest.raises(OpenAIResponsesInputTokenError) as error:
        OpenAIResponsesInputTokenCounter.for_budgeted_client(
            {**route, "credential_ref": "OTHER_REFERENCE"}, client=client, request_id="wrong",
            pre_dispatch_guard=lambda: None,
        )
    assert error.value.code == "OPENAI_RESPONSES_COUNTER_OWNER_INVALID"
    assert calls == [] and store.state("count").used_calls == 0


def test_same_count_key_different_exact_wire_conflicts_without_second_send(tmp_path, isolated_profile_lease_factory):
    calls = []
    client, store, _, route, _, first = setup_client(tmp_path, isolated_profile_lease_factory,
        lambda req, **_: calls.append(req) or Response())
    changed = client.prepare_request([{"role": "user", "content": "different controlled source"}])
    requests = []
    OpenAIResponsesInputTokenCounter.for_route(route, transport=lambda req: requests.append(req) or {
        "object": "response.input_tokens", "input_tokens": 1,
    })(changed.wire_bytes)
    client.count_responses_input_tokens("exact", first, pre_dispatch_guard=lambda: None)
    with pytest.raises(BudgetedProviderError) as error:
        client.count_responses_input_tokens("exact", requests[0], pre_dispatch_guard=lambda: None)
    assert error.value.code == "IDEMPOTENCY_CONFLICT"
    assert len(calls) == 1 and store.state("count").used_calls == 1


def test_nonofficial_endpoint_cannot_construct_original_count_transport(tmp_path, isolated_profile_lease_factory):
    calls = []
    with pytest.raises(OpenAIResponsesInputTokenError):
        setup_client(tmp_path, isolated_profile_lease_factory,
            lambda req, **_: calls.append(req) or Response(), base="https://example.invalid/v1")
    assert calls == []
