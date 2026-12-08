from io import BytesIO
import json

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers import budgeted, openai_compatible
from aq_next.providers.model_capability_catalog import apply_catalog_capabilities
from aq_next.workbench import Workbench


def test_lm_studio_native_allowed_options_and_openrouter_gateway_metadata():
    studio = openai_compatible.OpenAICompatibleProvider._lm_studio_metadata([
        {"key": "local/qwen", "capabilities": {"reasoning": {"allowed_options": ["off", "low", "high"]}}},
        {"key": "local/gemma", "capabilities": {"reasoning": {"allowed_options": ["off", "on"]}}},
    ])
    assert studio["local/qwen"]["supported_reasoning_efforts"] == ["low", "high"]
    assert studio["local/gemma"]["reasoning_control"] == "switch"
    gateway = "https://openrouter.ai/api/v1"
    rows = openai_compatible.OpenAICompatibleProvider._model_details({"data": [
        {"id": "a", "reasoning": {"supported_efforts": ["max", "low"]}},
        {"id": "b", "reasoning": {"supported_efforts": None, "mandatory": True}},
    ]}, base_url=gateway)
    assert rows[0]["supported_reasoning_efforts"] == ["max", "low"]
    assert "none" not in rows[1]["supported_reasoning_efforts"] and "high" in rows[1]["supported_reasoning_efforts"]
    assert openai_compatible.effective_request_options(gateway, "openai-chat-completions", {"reasoning_effort": "max"}) == {"reasoning": {"effort": "max"}}


@pytest.mark.parametrize("base,protocol,model,effort", [
    ("https://api.deepseek.com/v1", "openai-chat-completions", "deepseek-v4-pro", "max"),
    ("https://api.moonshot.cn/v1", "openai-chat-completions", "kimi-k3", "high"),
    ("https://api.openai.com/v1", "openai-responses", "gpt-5.5", "xhigh"),
    ("https://generativelanguage.googleapis.com", "google-gemini-generate-content", "gemini-3.1-pro-preview", "medium"),
    ("https://api.anthropic.com", "anthropic-messages", "claude-sonnet-4-6", "high"),
])
def test_catalog_requires_exact_service_model_and_preserves_declared_fields(base, protocol, model, effort):
    def lookup(row, url=base):
        return apply_catalog_capabilities(row, base_url=url, protocol=protocol)

    catalog = lookup({"id": model})
    assert catalog["context_window"] >= 256_000
    assert effort in catalog["supported_reasoning_efforts"]
    assert catalog["reasoning_effort_source"] == "model_catalog"
    assert lookup({"id": model}, "https://other.example/v1") == {"id": model}
    assert lookup({"id": "custom-deployment"}) == {"id": "custom-deployment"}
    actual = {"id": model, "context_window": 4096, "supported_reasoning_efforts": []}
    assert lookup(actual) == actual


@pytest.mark.parametrize("provider,protocol,base,model,metadata,depth,origin", [
    ("anthropic", "anthropic-messages", "https://api.anthropic.com", "claude-fixture",
     {"data": [{"id": "claude-fixture", "max_input_tokens": 262144,
                "capabilities": {"effort": {"supported": True, "max": {"supported": True}, "low": {"supported": False}}}}]},
     "max", "PROVIDER_REPORTED"),
    ("google-gemini", "google-gemini-generate-content", "https://generativelanguage.googleapis.com",
     "gemini-3.1-pro-preview", {"models": [{"name": "models/gemini-3.1-pro-preview", "inputTokenLimit": 1048576,
                                            "supportedGenerationMethods": ["generateContent"]}]}, "high", "PRESET"),
])
def test_native_probe_selection_and_real_request_body(tmp_path, monkeypatch, provider, protocol, base,
                                                      model, metadata, depth, origin):
    def directory(req, *, timeout):
        assert req.get_method() == "GET" and "/models" in req.full_url
        return BytesIO(json.dumps(metadata).encode())

    bodies = []

    def complete(req, *, timeout, cancel_signal=None):
        body = json.loads(req.data)
        bodies.append(body)
        if provider == "anthropic":
            assert body["output_config"]["effort"] == depth
            data = {"model": model, "content": [{"type": "text", "text": "ok"}],
                    "usage": {"input_tokens": 6, "output_tokens": 2}}
        else:
            assert body["generationConfig"]["thinkingConfig"]["thinkingLevel"] == depth.upper()
            data = {"modelVersion": model, "candidates": [{"content": {"parts": [{"text": "ok"}]}}],
                    "usageMetadata": {"promptTokenCount": 6, "candidatesTokenCount": 2, "totalTokenCount": 8}}
        return BytesIO(json.dumps(data).encode())

    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    monkeypatch.setattr(budgeted, "_default_opener", complete)
    with ProfileLease.acquire(tmp_path) as lease:
        execute = Workbench(tmp_path, profile_lease=lease).execute
        execute("save_model_settings", {"command_key": "save", "config": {
            "provider_type": provider, "protocol": protocol, "base_url": base, "enabled": True,
            "deployment": "USER_CONFIGURED_REMOTE", "quick_model": model, "deep_model": model,
            "api_key": "fixture-key",
        }})
        result = execute("test_model_settings", {"command_key": "test", "model": model})
        assert result["status"] == "CONNECTED" and not bodies
        option, = execute("home_personal_chat_options", {})["models"]
        assert option["reasoning_effort_status"] == origin and depth in option["reasoning_levels"]
        assert option["context_limit"] >= 262144
        result = execute("home_personal_chat", {"command_key": "send", "model": model, "message": "hello",
                         "service_id": "default", "connection_id": option["connection_id"], "allow_remote": True,
                         "context_scope": "message-only", "reasoning_effort": depth, "context_tokens": 262144})
        assert result["reply"] == "ok" and result["context_tokens"] == 262144 and len(bodies) == 1
