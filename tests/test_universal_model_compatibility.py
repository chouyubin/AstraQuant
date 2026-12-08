from __future__ import annotations

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

from aq_next.paper_runtime_resources import build_product_runtime_resources
from aq_next.research.controlled_graph import _GraphCallBudget
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
from aq_next.providers.openai_compatible import (
    ConnectionStatus,
    LLMProviderConfig,
    OpenAICompatibleProvider,
    effective_request_options,
    mimo_request_options,
)
from aq_next.providers.settings import LLMSettingsStore


class _Response:
    def __init__(self, payload: dict, url: str):
        self.body = json.dumps(payload).encode()
        self.url = url

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self, *args):
        return self.body

    def geturl(self):
        return self.url


class _Opener:
    def __init__(self, payload: dict):
        self.payload = payload
        self.requests = []

    def __call__(self, request, *, timeout):
        self.requests.append((request, timeout))
        return _Response(self.payload, request.full_url)


def test_responses_protocol_uses_responses_contract_and_parses_output_text():
    opener = _Opener({"output_text": "structured response"})
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://example.invalid/v1",
        quick_model="vendor-model-not-enumerated",
        deep_model="vendor-model-not-enumerated",
        protocol="openai-responses",
        deployment="USER_CONFIGURED_REMOTE",
        reasoning_effort="high",
        max_output_tokens=96,
    )
    result = OpenAICompatibleProvider(config, "memory-only-key", opener=opener).complete(
        [{"role": "user", "content": "return one result"}]
    )
    assert result == "structured response"
    request, _timeout = opener.requests[0]
    payload = json.loads(request.data)
    assert request.full_url == "https://example.invalid/v1/responses"
    assert payload == {
        "model": "vendor-model-not-enumerated",
        "input": [{"role": "user", "content": "return one result"}],
        "max_output_tokens": 96,
        "reasoning": {"effort": "high"},
    }
    assert request.get_header("Authorization") == "Bearer memory-only-key"


def test_mimo_chat_requests_disable_hidden_reasoning_for_bounded_json():
    assert mimo_request_options(
        "https://api.xiaomimimo.com/v1", "openai-chat-completions"
    ) == {"thinking": {"type": "disabled"}}
    assert mimo_request_options(
        "https://example.invalid/v1", "openai-chat-completions"
    ) == {}
    opener = _Opener({
        "choices": [{"message": {"content": "{}"}}],
        "usage": {"completion_tokens": 2},
    })
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.xiaomimimo.com/v1",
        quick_model="mimo-v2.5",
        deep_model="mimo-v2.5-pro",
        deployment="USER_CONFIGURED_REMOTE",
    )
    OpenAICompatibleProvider(config, "memory-only-key", opener=opener).complete(
        [{"role": "user", "content": "return JSON"}]
    )
    payload = json.loads(opener.requests[0][0].data)
    assert payload["thinking"] == {"type": "disabled"}


def test_effective_options_are_endpoint_and_protocol_bound():
    assert effective_request_options(
        "https://api.xiaomimimo.com/v1", "openai-chat-completions", {"temperature": 0.2},
    ) == {"thinking": {"type": "disabled"}, "temperature": 0.2}
    assert effective_request_options(
        "https://gateway.example/v1", "openai-chat-completions", {"temperature": 0.2},
    ) == {"temperature": 0.2}
    assert effective_request_options(
        "https://api.xiaomimimo.com/v1", "openai-responses", {"reasoning_effort": "high"},
    ) == {"reasoning": {"effort": "high"}}


def test_budgeted_client_hashes_and_sends_mimo_thinking_option(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    store.register_grant(BudgetGrant(
        "mimo@1", 1, "account", BudgetKind.MODEL, "TEST_UNITS",
        Decimal("2"), Decimal("1"), 2, 32,
    ))
    opener = _Opener({
        "choices": [{"message": {"content": "{}"}}],
        "usage": {"completion_tokens": 2},
    })
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://127.0.0.1:9999/v1",
        quick_model="mimo-v2.5", deep_model="mimo-v2.5-pro",
        deployment="USER_CONFIGURED_LOCAL",
    )
    client = BudgetedModelClient(
        store=store, grant_id="mimo@1", provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "TEST_MIMO"),
        request_worst_cost="1", max_output_tokens=32, timeout_seconds=1, opener=opener,
    )
    # The product's configured remote endpoint is what controls the provider
    # option; use the test server only for the transport fixture.
    client._endpoint = "https://api.xiaomimimo.com/v1/chat/completions"
    client.complete("mimo-1", [{"role": "user", "content": "return JSON"}])
    payload = json.loads(opener.requests[0][0].data)
    assert payload["thinking"] == {"type": "disabled"}


def test_model_directory_is_optional_but_inference_is_separate():
    opener = _Opener({})
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://example.invalid/v1",
        quick_model="manual-model-id",
        deep_model="manual-model-id",
        deployment="USER_CONFIGURED_REMOTE",
    )
    provider = OpenAICompatibleProvider(config, "key", opener=opener)
    result = provider.test_connection()

    assert result.status is ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY
    assert result.model == "manual-model-id"
    assert [(request.get_method(), request.full_url) for request, _ in opener.requests] == [
        ("GET", "https://example.invalid/v1/models"),
    ]

    opener.payload = {"choices": [{"message": {"content": "manual model response"}}]}
    assert provider.complete([{"role": "user", "content": "respond"}], model=result.model) == "manual model response"
    request, _ = opener.requests[1]
    assert (request.get_method(), request.full_url) == ("POST", "https://example.invalid/v1/chat/completions")
    assert json.loads(request.data)["model"] == "manual-model-id"


def test_budgeted_responses_client_preserves_protocol_and_account_budget(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    store.register_grant(BudgetGrant(
        "model@1", 1, "account", BudgetKind.MODEL, "TEST_UNITS",
        Decimal("2"), Decimal("1"), 2, 32,
    ))
    opener = _Opener({"output_text": "answer", "usage": {"output_tokens": 3}})
    config = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://127.0.0.1:9999/v1",
        quick_model="unlisted-model", deep_model="unlisted-model",
        protocol="openai-responses", deployment="USER_CONFIGURED_LOCAL",
        reasoning_effort="medium",
    )
    client = BudgetedModelClient(
        store=store, grant_id="model@1", provider_config=config, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "TEST_RESPONSES"),
        request_worst_cost="1", max_output_tokens=32, timeout_seconds=1, opener=opener,
    )
    result = client.complete("responses-1", [{"role": "user", "content": "research"}])
    payload = json.loads(opener.requests[0][0].data)
    assert result.content == "answer"
    assert payload["reasoning"] == {"effort": "medium"}
    assert payload["input"][0]["content"] == "research"
    assert store.state("model@1").used_calls == 1


def test_graph_callback_reserves_and_seals_the_same_account_budget(tmp_path, *, isolated_profile_lease_factory):
    store = BudgetStore(tmp_path / "budget.sqlite3", profile_lease=isolated_profile_lease_factory(tmp_path / "budget.sqlite3", parent=True))
    grant = BudgetGrant(
        "graph@1", 1, "account", BudgetKind.MODEL, "USER_MODEL_CALL_UNITS",
        Decimal("2"), Decimal("1"), 2, 32,
    )
    store.register_grant(grant)
    model_config = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://127.0.0.1:9999/v1",
        quick_model="local-test-model", deep_model="local-test-model",
        deployment="USER_CONFIGURED_LOCAL", enabled=True,
        max_output_tokens=32, max_input_bytes=64_000,
    )
    store.ensure_model_usage_grant(
        grant.grant_id, grant.grant_version, grant.account_id,
        source_config=model_config, max_output_tokens=32, max_input_bytes=64_000,
    )
    policy = store.effective_policy(grant.grant_id)
    callback = _GraphCallBudget(
        maximum=2, store=store, grant_id="graph@1", worst_case_cost="1",
        output_token_limit=32, run_id="research-run", enforce_budget=False,
        expected_policy_hash=policy.event_hash,
    )
    callback.on_llm_start({"name": "model"}, ["prompt"], run_id="call-1")

    class Generation:
        text = "graph output"

    class Response:
        generations = [[Generation()]]
        llm_output = {"token_usage": {"completion_tokens": 4}}

    callback.on_llm_end(Response(), run_id="call-1")
    reservation = store.reservation("graph@1", "research-run:llm:1")
    assert reservation.status.value == "SUCCEEDED"
    assert store.state("graph@1").used_calls == 1


def _configured_runtime_configuration(provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE"):
    return {
        "model_provider_id": provider_id,
        "model_name": "mimo-v2.5",
        "model_account_id": "account",
        "model_grant_id": "model@1",
        "model_grant_version": 1,
    }


@pytest.fixture()
def unavailable_external_clock(monkeypatch):
    # These tests qualify the model resource only; avoid real w32tm startup.
    from aq_next import paper_runtime_resources as runtime_resources

    def unavailable(*args, **kwargs):
        raise runtime_resources.PaperRuntimeResourceError("CONTROLLED_CLOCK_UNAVAILABLE")

    monkeypatch.setattr(runtime_resources, "WindowsNtpClock", unavailable)


@pytest.mark.parametrize(
    "provider_id",
    ["openai-compatible", "openai-responses", "USER_CONFIGURED_OPENAI_COMPATIBLE"],
)
def test_configured_remote_auth_failure_is_not_model_ready(
    tmp_path, monkeypatch, provider_id, unavailable_external_clock, *, isolated_profile_lease_factory,
):
    from aq_next import paper_runtime_resources as runtime_resources
    from aq_next.providers.budgeted import BudgetedProviderError
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError

    class AuthFailedClient:
        def complete(self, request_id, messages):
            raise BudgetedProviderError("AUTH_FAILED", "provider authentication failed")

    monkeypatch.setattr(
        runtime_resources,
        "_configured_model_client",
        lambda profile, configuration, **_kwargs: (AuthFailedClient(), object()),
    )
    resources = runtime_resources.build_product_runtime_resources(
        tmp_path, _configured_runtime_configuration(provider_id),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.model_ready is False
        assert resources.readiness_capability.model_ready is False
        with pytest.raises(PaperRuntimeResourceError) as failure:
            resources.ensure_model_ready()
        assert failure.value.code == "PAPER_MODEL_INFERENCE_NOT_READY"
        assert "AUTH_FAILED" in str(failure.value)
    finally:
        resources.close()


@pytest.mark.parametrize(
    "provider_id",
    ["openai-compatible", "openai-responses", "USER_CONFIGURED_OPENAI_COMPATIBLE"],
)
def test_configured_remote_inference_success_is_published_only_after_start_probe(
    tmp_path, monkeypatch, provider_id, unavailable_external_clock, *, isolated_profile_lease_factory,
):
    from aq_next import paper_runtime_resources as runtime_resources

    class ReadyClient:
        def complete(self, request_id, messages):
            return SimpleNamespace(content="READY")

    monkeypatch.setattr(
        runtime_resources,
        "_configured_model_client",
        lambda profile, configuration, **_kwargs: (ReadyClient(), object()),
    )
    resources = runtime_resources.build_product_runtime_resources(
        tmp_path, _configured_runtime_configuration(provider_id),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.model_ready is False
        assert resources.readiness_capability is not None
        assert resources.readiness_capability.model_ready is False
        resources.ensure_model_ready()
        assert resources.model_ready is True
        assert resources.readiness_capability.model_ready is True
        assert resources.readiness_capability.model_evidence == "USER_CONFIGURED_MODEL"
    finally:
        resources.close()


def test_configured_unknown_local_model_is_a_real_product_capability(
    tmp_path, monkeypatch, unavailable_external_clock, *, isolated_profile_lease_factory
):
    # This test exercises binding construction, not transport.  The dedicated
    # readiness tests above cover both probe failure and success.
    from aq_next import paper_runtime_resources as runtime_resources
    monkeypatch.setattr(runtime_resources, "_verify_model_inference", lambda client, provider_id: None)
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = LLMSettingsStore(
        tmp_path, profile_lease=profile_lease
    )
    saved = store.save({
        "provider_type": "openai-compatible",
        "display_name": "Local custom model",
        "base_url": "http://127.0.0.1:12345/v1",
        "quick_model": "new-vendor-model-42",
        "deep_model": "new-vendor-model-42",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_LOCAL",
        "enabled": True,
        "max_output_tokens": 64,
    })
    assert saved["api_key_set"] is False
    resources = build_product_runtime_resources(tmp_path, {
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "model_name": "new-vendor-model-42",
        "model_account_id": "account",
        "model_grant_id": "model@1",
        "model_grant_version": 1,
    }, profile_lease=profile_lease)
    try:
        assert resources.model_ready is False
        resources.ensure_model_ready()
        assert resources.model_ready is True
        assert resources.readiness_capability.model_evidence == "USER_CONFIGURED_MODEL"
        assert resources.budget_client._evidence.origin is EvidenceOrigin.USER_CONFIGURED_LOCAL
        assert resources.graph_runner is not None
        assert resources.budget_client._model == "new-vendor-model-42"
    finally:
        resources.close()


def test_user_endpoint_security_does_not_turn_http_cloud_into_local_or_remote():
    remote_http = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://cloud.example/v1",
        quick_model="model", deep_model="model", deployment="USER_CONFIGURED_REMOTE",
    )
    with pytest.raises(ConfiguredModelError) as remote_error:
        validate_user_endpoint(remote_http)
    assert remote_error.value.code == "MODEL_REMOTE_TLS_REQUIRED"

    public_local = LLMProviderConfig(
        provider_type="openai-compatible", base_url="http://cloud.example/v1",
        quick_model="model", deep_model="model", deployment="USER_CONFIGURED_LOCAL",
    )
    with pytest.raises(ConfiguredModelError) as local_error:
        validate_user_endpoint(public_local)
    assert local_error.value.code == "MODEL_LOCAL_ENDPOINT_NOT_ALLOWED"
