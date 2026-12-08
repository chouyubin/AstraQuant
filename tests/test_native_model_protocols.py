from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from http.client import HTTPMessage
from io import BytesIO
import json
from urllib.parse import parse_qs, urlsplit
from urllib.error import HTTPError

import pytest

from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    BudgetedProviderError,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
    ReservationStatus,
)
from aq_next.providers.native_protocols import (
    GOOGLE_GEMINI_GENERATE_CONTENT, NativeProtocolError, build_native_request_body,
)
from aq_next.providers.openai_compatible import (
    ConnectionStatus, LLMProviderConfig, OpenAICompatibleProvider, ProviderRequestError,
)
from aq_next.research.decision_pipeline import ResearchTask
from aq_next.research.team import research_team_v2_response_format
from aq_next.research.team_binding import MODEL_ROLE_IDS


_PROTOCOLS = (
    (
        "anthropic", "anthropic-messages", "claude-controlled",
        "http://127.0.0.1:9955/v1/messages",
    ),
    (
        "google-gemini", "google-gemini-generate-content", "gemini-controlled",
        "http://127.0.0.1:9955/v1beta/models/gemini-controlled:generateContent",
    ),
)
_MESSAGES = [
    {"role": "system", "content": "Return the requested JSON only."},
    {"role": "user", "content": "Reply with {\"ok\":true}."},
]
_FORMAT = {
    "type": "json_schema",
    "json_schema": {
        "name": "result", "strict": True,
        "schema": {
            "type": "object", "properties": {"ok": {"type": "boolean"}},
            "required": ["ok"],
        },
    },
}


class _Response:
    def __init__(self, payload, url):
        self.raw = json.dumps(payload, separators=(",", ":")).encode()
        self.url = url

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self, limit=-1):
        return self.raw if limit < 0 else self.raw[:limit]

    def geturl(self):
        return self.url


class _Opener:
    def __init__(self, payload):
        self.payload = payload
        self.calls = []

    def __call__(self, request, *, timeout):
        self.calls.append((request, timeout))
        return _Response(self.payload, request.full_url)


def _completion(protocol):
    if protocol == "anthropic-messages":
        return {
            "id": "msg_controlled", "type": "message", "role": "assistant",
            "model": "claude-controlled", "content": [{"type": "text", "text": '{"ok":true}'}],
            "stop_reason": "end_turn", "usage": {"input_tokens": 15, "output_tokens": 6},
        }
    return {
        "candidates": [{
            "content": {"role": "model", "parts": [{"text": '{"ok":true}'}]},
            "finishReason": "STOP",
        }],
        "usageMetadata": {
            "promptTokenCount": 15, "candidatesTokenCount": 4,
            "thoughtsTokenCount": 2, "totalTokenCount": 21,
        },
        "modelVersion": "gemini-controlled-v1",
    }


def _config(provider_type, protocol, model):
    return LLMProviderConfig(
        provider_type=provider_type,
        base_url="http://127.0.0.1:9955",
        quick_model=model,
        deep_model=model,
        protocol=protocol,
        deployment="USER_CONFIGURED_LOCAL",
        timeout=5,
        max_retries=0,
        max_output_tokens=32,
        max_input_bytes=100_000,
        reasoning_effort="high",
    )


@pytest.mark.parametrize(
    ("provider_type", "protocol", "model", "expected_url"), _PROTOCOLS,
)
def test_native_model_directory_uses_provider_auth_and_preserves_unknown_capabilities(
    provider_type, protocol, model, expected_url,
):
    if provider_type == "anthropic":
        response = {"data": [{
            "id": model, "max_input_tokens": 20_000, "max_tokens": 4_096,
            "capabilities": None,
        }]}
        directory_url = "http://127.0.0.1:9955/v1/models"
    else:
        response = {"models": [{
            "name": f"models/{model}", "inputTokenLimit": 16_384,
            "outputTokenLimit": 2_048,
            "supportedGenerationMethods": ["generateContent"],
            "thinking": False,
        }]}
        directory_url = "http://127.0.0.1:9955/v1beta/models"
    opener = _Opener(response)
    provider = OpenAICompatibleProvider(_config(provider_type, protocol, model), "fake-native-key", opener=opener)

    details = provider.list_model_details()

    assert len(opener.calls) == 1
    request, _timeout = opener.calls[0]
    parsed_url = urlsplit(request.full_url)
    assert parsed_url._replace(query="").geturl() == directory_url
    assert parse_qs(parsed_url.query) == (
        {"limit": ["1000"]}
        if provider_type == "anthropic"
        else {"pageSize": ["1000"]}
    )
    headers = {key.casefold(): value for key, value in request.header_items()}
    assert headers.get("x-api-key" if provider_type == "anthropic" else "x-goog-api-key") == "fake-native-key"
    assert "authorization" not in headers
    assert details[0]["id"] == model
    assert details[0]["context_window"] is None
    assert details[0]["pricing"] is None
    if provider_type == "anthropic":
        assert details[0]["input_token_limit"] == 20_000
        assert details[0]["max_output_tokens"] == 4_096
        assert details[0]["thinking"] is None
        assert details[0]["capabilities"] is None
    else:
        assert details[0]["input_token_limit"] == 16_384
        assert details[0]["max_output_tokens"] == 2_048
        assert details[0]["thinking"] is False
        assert details[0]["generate_content"] is True


def test_anthropic_model_directory_reads_nested_thinking_support():
    from aq_next.providers.native_protocols import native_model_details

    details = native_model_details("anthropic-messages", {"data": [{
        "id": "claude-thinking",
        "capabilities": {
            "thinking": {
                "supported": True,
                "types": {
                    "adaptive": {"supported": True},
                    "enabled": {"supported": False},
                },
            },
            "structured_outputs": {"supported": True},
            "unrecognized": "provider text is not forwarded",
        },
    }]})

    assert details[0]["thinking"] is True
    assert details[0]["capabilities"] == {
        "thinking": {
            "supported": True,
            "types": {
                "adaptive": {"supported": True},
                "enabled": {"supported": False},
            },
        },
        "structured_outputs": {"supported": True},
    }


@pytest.mark.parametrize(
    ("provider_type", "protocol", "model", "page_one", "page_two", "second_query"),
    [
        (
            "anthropic", "anthropic-messages", "claude-controlled",
            {"data": [{"id": "claude-controlled"}], "has_more": True, "last_id": "claude-controlled"},
            {"data": [{"id": "claude-next"}], "has_more": False, "last_id": "claude-next"},
            {"limit": ["1000"], "after_id": ["claude-controlled"]},
        ),
        (
            "google-gemini", "google-gemini-generate-content", "gemini-controlled",
            {"models": [{"name": "models/gemini-controlled", "supportedGenerationMethods": ["generateContent"]}], "nextPageToken": "next / page"},
            {"models": [{"name": "models/gemini-next", "supportedGenerationMethods": ["generateContent"]}]},
            {"pageSize": ["1000"], "pageToken": ["next / page"]},
        ),
    ],
)
def test_native_model_directory_follows_provider_pagination(
    provider_type, protocol, model, page_one, page_two, second_query,
):
    class PagedOpener:
        def __init__(self):
            self.calls = []

        def __call__(self, request, *, timeout):
            self.calls.append(request)
            return _Response((page_one, page_two)[len(self.calls) - 1], request.full_url)

    opener = PagedOpener()
    provider = OpenAICompatibleProvider(
        _config(provider_type, protocol, model), "fake-native-key", opener=opener,
    )

    details = provider.list_model_details()

    assert [item["id"] for item in details] == sorted((model, "claude-next" if provider_type == "anthropic" else "gemini-next"))
    assert len(opener.calls) == 2
    first_query = parse_qs(urlsplit(opener.calls[0].full_url).query)
    second = urlsplit(opener.calls[1].full_url)
    assert first_query == ({"limit": ["1000"]} if provider_type == "anthropic" else {"pageSize": ["1000"]})
    assert parse_qs(second.query) == second_query
    assert "fake-native-key" not in opener.calls[0].full_url


def test_native_model_directory_pagination_uses_one_aggregate_deadline(monkeypatch):
    from aq_next.providers import openai_compatible

    pages = [
        {"data": [{"id": "claude-controlled"}], "has_more": True, "last_id": "claude-controlled"},
        {"data": [{"id": "claude-next"}], "has_more": False, "last_id": "claude-next"},
    ]

    class PagedOpener:
        def __init__(self):
            self.timeouts = []

        def __call__(self, request, *, timeout):
            self.timeouts.append(timeout)
            return _Response(pages[len(self.timeouts) - 1], request.full_url)

    clock = iter((0.0, 0.0, 0.12, 0.12, 0.21))
    monkeypatch.setattr(openai_compatible, "monotonic", lambda: next(clock))
    opener = PagedOpener()
    provider = OpenAICompatibleProvider(
        _config("anthropic", "anthropic-messages", "claude-controlled"),
        "fake-native-key", opener=opener,
    )
    provider.config = replace(provider.config, timeout=0.2)

    with pytest.raises(ProviderRequestError) as failure:
        provider.list_model_details()

    assert failure.value.status is ConnectionStatus.TIMEOUT
    assert len(opener.timeouts) == 2
    assert opener.timeouts[0] == pytest.approx(0.2)
    assert opener.timeouts[1] == pytest.approx(0.08)


def test_native_model_directory_does_not_retry_past_aggregate_deadline():
    class TimeoutOpener:
        def __init__(self):
            self.calls = 0

        def __call__(self, _request, *, timeout):
            self.calls += 1
            raise TimeoutError("controlled directory timeout")

    opener = TimeoutOpener()
    config = replace(
        _config("anthropic", "anthropic-messages", "claude-controlled"),
        timeout=0.2,
        max_retries=3,
    )
    provider = OpenAICompatibleProvider(config, "fake-native-key", opener=opener)

    with pytest.raises(ProviderRequestError) as failure:
        provider.list_model_details()

    assert failure.value.status is ConnectionStatus.TIMEOUT
    assert opener.calls == 1


def test_gemini_connection_rejects_model_without_generate_content_support():
    payload = {"models": [
        {"name": "models/gemini-supported", "supportedGenerationMethods": ["generateContent"]},
        {"name": "models/gemini-embedding-only", "supportedGenerationMethods": ["embedContent"]},
    ]}
    provider = OpenAICompatibleProvider(
        _config("google-gemini", "google-gemini-generate-content", "gemini-embedding-only"),
        "fake-native-key", opener=_Opener(payload),
    )

    result = provider.test_connection()

    assert result.status is ConnectionStatus.MODEL_NOT_FOUND
    assert "GenerateContent" in result.message


@pytest.mark.parametrize(
    ("provider_type", "protocol", "model", "expected_url"), _PROTOCOLS,
)
def test_native_budget_client_builds_role_request_maps_usage_and_keeps_receipt(
    tmp_path, isolated_profile_lease_factory, provider_type, protocol, model, expected_url,
):
    budget_root = tmp_path / provider_type / "model-budget.sqlite3"
    lease = isolated_profile_lease_factory(budget_root, parent=True)
    store = BudgetStore(budget_root, profile_lease=lease)
    store.register_grant(BudgetGrant(
        grant_id=f"{provider_type}-usage", grant_version=1, account_id="controlled-account",
        kind=BudgetKind.MODEL, currency="TEST_UNITS", total_limit=Decimal("10"),
        max_request_cost=Decimal("1"), max_calls=2, max_output_tokens=32,
        max_input_bytes=100_000,
    ))
    opener = _Opener(_completion(protocol))
    client = BudgetedModelClient(
        store=store,
        grant_id=f"{provider_type}-usage",
        provider_config=_config(provider_type, protocol, model),
        api_key="fake-native-key",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "CONTROLLED_NATIVE"),
        request_worst_cost=Decimal("1"),
        max_output_tokens=32,
        timeout_seconds=5,
        opener=opener,
        enforce_budget=True,
    )

    prepared = client.prepare_request(_MESSAGES, response_format=_FORMAT)
    body = json.loads(prepared.wire_bytes)
    assert "thinking" not in body and "thinkingConfig" not in body
    if protocol == "anthropic-messages":
        assert body["model"] == model
        assert body["max_tokens"] == 32
        assert body["system"] == _MESSAGES[0]["content"]
        assert body["messages"] == [{"role": "user", "content": _MESSAGES[1]["content"]}]
        assert body["output_config"]["format"] == {
            "type": "json_schema", "schema": _FORMAT["json_schema"]["schema"],
        }
    else:
        assert body["systemInstruction"]["parts"][0]["text"] == _MESSAGES[0]["content"]
        assert body["contents"] == [{
            "role": "user", "parts": [{"text": _MESSAGES[1]["content"]}],
        }]
        assert body["generationConfig"]["maxOutputTokens"] == 32
        assert body["generationConfig"]["responseMimeType"] == "application/json"
        assert body["generationConfig"]["responseSchema"] == _FORMAT["json_schema"]["schema"]

    result = client.complete_with_metadata(
        "controlled-native-call", _MESSAGES, response_format=_FORMAT,
        expected_body_digest=prepared.body_digest,
    )

    assert len(opener.calls) == 1
    request, _timeout = opener.calls[0]
    assert request.full_url == expected_url
    headers = {key.casefold(): value for key, value in request.header_items()}
    assert headers.get("x-api-key" if provider_type == "anthropic" else "x-goog-api-key") == "fake-native-key"
    assert "authorization" not in headers
    assert result.receipt.content == '{"ok":true}'
    assert result.receipt.output_tokens == 6
    assert result.input_tokens == 15
    assert result.response_reported_model == (
        "claude-controlled" if provider_type == "anthropic" else "gemini-controlled-v1"
    )
    assert store.state(f"{provider_type}-usage").used_calls == 1


def _gemini_response_schema(schema):
    body = build_native_request_body(
        GOOGLE_GEMINI_GENERATE_CONTENT, model="gemini-controlled", messages=_MESSAGES,
        max_output_tokens=64, response_format={
            "type": "json_schema",
            "json_schema": {"name": "test_schema", "strict": True, "schema": schema},
        },
    )
    return body["generationConfig"]["responseSchema"]


def test_gemini_string_constant_translates_to_equivalent_typed_enum():
    const = {"const": "market_analyst", "minLength": 1}
    schema = {"type": "object", "properties": {"role_id": const}, "required": ["role_id"]}

    wire = _gemini_response_schema(schema)

    assert wire == {
        "type": "object", "properties": {
            "role_id": {"type": "string", "enum": ["market_analyst"], "minLength": 1},
        }, "required": ["role_id"],
    }
    assert const == {"const": "market_analyst", "minLength": 1}


@pytest.mark.parametrize("schema", [
    {"type": "object", "additionalProperties": False},
    {"type": "array", "items": {"type": "string"}, "uniqueItems": True},
    {"const": 1},
    {"type": "integer", "const": "market_analyst"},
    {"const": "market_analyst", "nullable": True},
    {"const": "market_analyst", "enum": ["fundamental_analyst"]},
])
def test_gemini_rejects_constraints_it_cannot_translate_losslessly(schema):
    with pytest.raises(NativeProtocolError, match="^GEMINI_RESPONSE_SCHEMA_UNSUPPORTED$"):
        _gemini_response_schema(schema)


@pytest.mark.parametrize("role_id", MODEL_ROLE_IDS)
def test_five_role_schema_is_not_sent_as_a_weaker_gemini_schema(role_id):
    task = ResearchTask(
        "native-role-task", "snapshot@1", "strategy@1", ("CN.SH.600000",), ("raw@1",),
        "2026-09-14T18:01:00+08:00", "2026-09-15T09:15:00+08:00", "SYNTHETIC",
        decision_schema_version=2,
    )
    response_format = research_team_v2_response_format(role_id, task, compact=True)

    with pytest.raises(NativeProtocolError, match="^GEMINI_RESPONSE_SCHEMA_UNSUPPORTED$"):
        build_native_request_body(
            GOOGLE_GEMINI_GENERATE_CONTENT, model="gemini-controlled", messages=_MESSAGES,
            max_output_tokens=64, response_format=response_format,
        )


@pytest.mark.parametrize(
    ("provider_type", "protocol", "model", "expected_url"), _PROTOCOLS,
)
@pytest.mark.parametrize(("http_status", "expected_code"), [
    (400, "PROVIDER_REQUEST_REJECTED"), (422, "PROVIDER_REQUEST_REJECTED"), (500, "HTTP_ERROR"),
])
def test_native_http_errors_are_sanitized(
    tmp_path, isolated_profile_lease_factory, provider_type, protocol, model, expected_url,
    http_status, expected_code,
):
    budget_root = tmp_path / f"{provider_type}-error" / "model-budget.sqlite3"
    lease = isolated_profile_lease_factory(budget_root, parent=True)
    store = BudgetStore(budget_root, profile_lease=lease)
    store.register_grant(BudgetGrant(
        grant_id="native-error", grant_version=1, account_id="controlled-account",
        kind=BudgetKind.MODEL, currency="TEST_UNITS", total_limit=Decimal("10"),
        max_request_cost=Decimal("1"), max_calls=1, max_output_tokens=32,
        max_input_bytes=100_000,
    ))

    class FailingOpener:
        def __call__(self, request, *, timeout):
            raise HTTPError(
                request.full_url, http_status, "controlled error", HTTPMessage(),
                BytesIO(b"body contains fake-native-key and must not escape"),
            )

    client = BudgetedModelClient(
        store=store, grant_id="native-error",
        provider_config=_config(provider_type, protocol, model),
        api_key="fake-native-key",
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, "CONTROLLED_NATIVE"),
        request_worst_cost=Decimal("1"), max_output_tokens=32, timeout_seconds=5,
        opener=FailingOpener(), enforce_budget=True,
    )
    prepared = client.prepare_request(_MESSAGES, response_format=_FORMAT)

    with pytest.raises(BudgetedProviderError) as failure:
        client.complete_with_metadata(
            "controlled-native-error", _MESSAGES, response_format=_FORMAT,
            expected_body_digest=prepared.body_digest,
        )
    # Keep the stable 400/422 refusal distinct from generic HTTP failures;
    # the original role router disallows fallback on provider refusal.
    assert failure.value.code == expected_code
    assert str(failure.value) == f"{expected_code}: provider returned HTTP {http_status}"
    reservation = client.reservation("controlled-native-error")
    assert reservation is not None
    assert reservation.status is ReservationStatus.FAILED
    assert reservation.error_code == expected_code
    assert reservation.output is None
    assert store.state("native-error").used_calls == 1
