from datetime import datetime, timedelta
from io import BytesIO
import json
from urllib.error import HTTPError

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers import budgeted, chat_connection_snapshot, openai_compatible
from aq_next.providers.chat_connection_snapshot import recent_checks
from aq_next.providers.configured_model import ConfiguredModelCapability, ConfiguredModelError
from aq_next.providers.model_directory import list_model_directory
from aq_next.providers.settings import LLMSettingsStore
from aq_next.sandbox_multi_agent import _invoke_sandbox_model
from aq_next.workbench import Workbench


@pytest.mark.parametrize("protocol", ["openai-chat-completions", "openai-responses"])
def test_saved_reasoning_options_round_trip_to_local_transport(tmp_path, monkeypatch, protocol):
    outbound = []
    model = "local-reasoning-fixture"
    messages = [{"role": "user", "content": "Reply with the fixture."}]
    path = "/responses" if protocol == "openai-responses" else "/chat/completions"

    def complete(request, *, timeout, cancel_signal=None):
        assert request.full_url == "http://127.0.0.1:19222/v1" + path
        outbound.append(json.loads(request.data))
        response = (
            {"output_text": "fixture", "usage": {"input_tokens": 5, "output_tokens": 3}}
            if protocol == "openai-responses" else
            {"choices": [{"message": {"content": "fixture"}}], "usage": {"prompt_tokens": 5, "completion_tokens": 3}}
        )
        return BytesIO(json.dumps({"model": model, **response}).encode())

    monkeypatch.setattr(budgeted, "_default_opener", complete)
    with ProfileLease.acquire(tmp_path) as lease:
        store = LLMSettingsStore(tmp_path, profile_lease=lease)
        options = {
            "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL", "enabled": True,
            "protocol": protocol, "base_url": "http://127.0.0.1:19222/v1", "quick_model": model, "deep_model": model,
        }
        budget = budgeted.BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=lease)
        for effort in openai_compatible.PROBED_REASONING_LEVELS:
            store.save({**options, "reasoning_effort": effort})
            reloaded = LLMSettingsStore(tmp_path, profile_lease=lease)
            assert reloaded.public_config()["reasoning_effort"] == effort
            config, key = reloaded.connection_settings()
            assert config.reasoning_effort == effort
            assert openai_compatible.OpenAICompatibleProvider(config, key, opener=complete).complete(messages) == "fixture"
            client = ConfiguredModelCapability(config, key).create_usage_client(
                store=budget, grant_id=f"saved-reasoning-{effort}", grant_version=1, account_id=f"local-fixture-{effort}",
            )
            prepared = client.prepare_request(messages)
            client.complete_with_metadata(f"saved-{effort}", messages, expected_body_digest=prepared.body_digest)
            if effort in {"enabled", "disabled"}:
                expected = {"thinking": {"type": effort}}
            elif protocol == "openai-responses":
                expected = {"reasoning": {"effort": effort}}
            else:
                expected = {"reasoning_effort": effort}
            for wire in outbound[-2:]:
                assert {name: value for name, value in wire.items()
                        if name in {"thinking", "reasoning", "reasoning_effort"}} == expected

        with pytest.raises(ValueError, match="reasoning_effort is invalid"):
            store.save({"reasoning_effort": "unreported-vendor-setting"})
        assert store.connection_settings()[0].reasoning_effort == "disabled"
        assert store.merged_config({}).reasoning_effort == "disabled"
        assert store.merged_config({"reasoning_effort": None}).reasoning_effort is None
        store.save({"reasoning_effort": None})
        reloaded = LLMSettingsStore(tmp_path, profile_lease=lease)
        assert reloaded.public_config()["reasoning_effort"] is None
        config, key = reloaded.connection_settings()
        assert config.reasoning_effort is None
        assert openai_compatible.OpenAICompatibleProvider(config, key, opener=complete).complete(messages) == "fixture"
        assert {"thinking", "reasoning", "reasoning_effort"}.isdisjoint(outbound[-1])


@pytest.mark.parametrize("provider_type, protocol, effort", [
    ("anthropic", "anthropic-messages", "max"),
    ("google-gemini", "google-gemini-generate-content", "enabled"),
])
def test_saved_reasoning_options_do_not_leak_to_native_transport(tmp_path, provider_type, protocol, effort):
    model = "native-fixture"
    with ProfileLease.acquire(tmp_path) as lease:
        store = LLMSettingsStore(tmp_path, profile_lease=lease)
        store.save({
            "provider_type": provider_type, "deployment": "USER_CONFIGURED_LOCAL", "enabled": True,
            "protocol": protocol, "base_url": "http://127.0.0.1:19222", "quick_model": model,
            "deep_model": model, "reasoning_effort": effort,
        })
        config, key = LLMSettingsStore(tmp_path, profile_lease=lease).connection_settings()
        assert config.reasoning_effort == effort

        def complete(request, *, timeout):
            wire = json.loads(request.data)
            assert not ({"thinking", "reasoning", "reasoning_effort"} & wire.keys())
            if protocol == "anthropic-messages":
                assert request.full_url.endswith("/v1/messages") and wire["messages"]
                response = {"content": [{"type": "text", "text": "fixture"}],
                            "usage": {"input_tokens": 5, "output_tokens": 3}}
            else:
                assert request.full_url.endswith(f"/v1beta/models/{model}:generateContent") and wire["contents"]
                assert "thinkingConfig" not in wire.get("generationConfig", {})
                response = {"candidates": [{"content": {"parts": [{"text": "fixture"}]}}],
                            "usageMetadata": {"promptTokenCount": 5, "candidatesTokenCount": 3, "totalTokenCount": 8}}
            return BytesIO(json.dumps(response).encode())

        provider = openai_compatible.OpenAICompatibleProvider(config, key, opener=complete)
        assert provider.complete([{"role": "user", "content": "Reply with the fixture."}]) == "fixture"


@pytest.mark.parametrize("protocol", ["openai-chat-completions", "openai-responses"])
def test_remote_probe_overrides_preset_in_chat_and_sandbox_and_preserves_wire_effort(tmp_path, monkeypatch, protocol):
    model = "gpt-5-2025-08-07"
    toggle_model = "fixture-thinking-toggle"
    efforts = ["none", "low", "medium", "high", "xhigh", "max", "ultra"]
    advertised = list(efforts)
    requests = []

    def directory(request, *, timeout):
        assert request.get_method() == "GET" and request.full_url == "https://api.openai.com/v1/models"
        return BytesIO(json.dumps({"data": [
            {"id": model, "supported_reasoning_efforts": advertised, "context_window": 65536},
            {"id": toggle_model, "capabilities": {"reasoning_efforts": [
                {"effort": "enabled"}, {"effort": "unsupported"}, {"effort": "disabled"},
            ]}},
        ]}).encode())

    def complete(request, *, timeout, cancel_signal=None):
        wire = json.loads(request.data)
        requests.append((request.full_url, wire))
        if protocol == "openai-responses":
            response = {"output_text": "Reasoning fixture", "usage": {"input_tokens": 5, "output_tokens": 3}}
        else:
            response = {"choices": [{"message": {"content": "Reasoning fixture"}}],
                        "usage": {"prompt_tokens": 5, "completion_tokens": 3}}
        return BytesIO(json.dumps({"model": wire["model"], **response}).encode())

    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    monkeypatch.setattr(budgeted, "_default_opener", complete)

    with ProfileLease.acquire(tmp_path) as lease:
        execute = Workbench(tmp_path, profile_lease=lease).execute
        execute("save_model_settings", {"command_key": "save-probe-fixture", "config": {
            "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE", "enabled": True,
            "protocol": protocol, "base_url": "https://api.openai.com/v1", "quick_model": model,
            "deep_model": toggle_model, "api_key": "fixture-probe-key",
        }})
        store = LLMSettingsStore(tmp_path, profile_lease=lease)
        config, key = store.connection_settings()

        def options():
            return {row["model"]: row for row in execute("home_personal_chat_options", {})["models"]}

        assert options()[model]["reasoning_levels"] == ["minimal", "low", "medium", "high"]
        for chosen in (model, toggle_model):
            assert execute("test_model_settings", {"command_key": f"probe-{chosen}", "model": chosen})["status"] == "CONNECTED"
        selected = options()
        assert selected[model]["reasoning_levels"] == efforts
        assert selected[model]["reasoning_effort_status"] == "PROVIDER_REPORTED"
        assert selected[model]["connection_freshness"] == "RECENT" and selected[model]["context_limit"] == 65536
        assert selected[toggle_model]["reasoning_levels"] == ["enabled", "disabled"]
        assert sorted(len(row["detail"]["supported_reasoning_efforts"]) for row in recent_checks(store).values()) == [2, 7]
        assert not requests

        def chat(option, effort):
            return execute("home_personal_chat", {
                "command_key": f"personal-{option['model']}-{effort}", "model": option["model"],
                "message": "Explain the test fixture.", "reasoning_effort": effort, "context_scope": "message-only",
                "service_id": "default", "allow_remote": True, "connection_id": option["connection_id"],
            })

        request_path = "/responses" if protocol == "openai-responses" else "/chat/completions"
        messages = [{"role": "user", "content": "Explain the test fixture."}]
        for effort in [*efforts, "enabled", "disabled"]:
            option = selected[model] if effort in efforts else selected[toggle_model]
            result = chat(option, effort)
            assert result["reasoning_effort"] == effort and requests[-1][0].endswith(request_path)
            expected = ({"thinking": {"type": effort}} if effort in {"enabled", "disabled"} else
                        {"reasoning": {"effort": effort}} if protocol == "openai-responses" else {"reasoning_effort": effort})
            assert {name: value for name, value in requests[-1][1].items() if name in {"thinking", "reasoning", "reasoning_effort"}} == expected
            if effort in {"max", "low", "enabled", "disabled"}:
                sandbox_result = _invoke_sandbox_model(
                    profile_root=tmp_path, profile_lease=lease, settings_store=store, config=config, api_key=key,
                    option_row=option, messages=messages, command_key=f"wire-{effort}", reasoning_effort=effort,
                    model_grant={
                        "allow_remote": True, "connection_id": option["connection_id"],
                        "service_id": option["service_id"], "model": option["model"],
                    },
                )
                assert sandbox_result["reasoning_effort"] == effort
                assert {name: value for name, value in requests[-1][1].items() if name in {"thinking", "reasoning", "reasoning_effort"}} == expected

        capability = ConfiguredModelCapability(config, key)
        budget = budgeted.BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=lease)
        for effort in ("max", "low"):
            client = capability.create_usage_client(store=budget, grant_id="probe-fixture", grant_version=1,
                                                    account_id="probe-fixture", selected_model=model, selected_reasoning_effort=effort)
            prepared = json.loads(client.prepare_request(messages).wire_bytes)
            if protocol == "openai-responses":
                assert prepared["reasoning"] == {"effort": effort}
            else:
                assert prepared["reasoning_effort"] == effort
        with pytest.raises(ConfiguredModelError, match="PERSONAL_CHAT_REASONING_UNVERIFIED"):
            capability.create_usage_client(store=budget, grant_id="probe-fixture", grant_version=1, account_id="probe-fixture",
                                           selected_model=toggle_model, selected_reasoning_effort="enabled")

        advertised.clear()
        assert execute("test_model_settings", {"command_key": "probe-explicit-empty", "model": model})["status"] == "CONNECTED"
        empty = options()[model]
        assert empty["reasoning_effort_status"] == "PROVIDER_REPORTED" and empty["reasoning_levels"] == []
        assert empty["manual_reasoning_levels"] == []
        with pytest.raises(ValueError, match="PERSONAL_CHAT_REASONING_UNVERIFIED"):
            chat(empty, "low")


@pytest.mark.parametrize("metadata", [
    {"reasoning_efforts": [{"effort": "ultra"}, {"effort": "minimal"}, "ultra", "invalid"]},
    {"supported_reasoning_levels": ["ultra", "minimal"]},
])
def test_alternate_directory_fields_keep_supported_order(metadata):
    config = openai_compatible.LLMProviderConfig(provider_type="openai-compatible", base_url="https://models.example/v1",
                                                 quick_model="fixture", deep_model="fixture", deployment="USER_CONFIGURED_REMOTE")
    provider = openai_compatible.OpenAICompatibleProvider(
        config, "fixture-key", opener=lambda *args, **kwargs: BytesIO(json.dumps({"data": [{"id": "fixture", **metadata}]}).encode()),
    )
    row, = provider.list_model_details()
    assert row["supported_reasoning_efforts"] == ["ultra", "minimal"]


def test_named_lm_studio_probe_keeps_runtime_and_theoretical_context_distinct(tmp_path, monkeypatch):
    base = "http://127.0.0.1:1234"
    declared, silent = "provider/model-a:loaded", "provider/model-b"
    get_calls, post_calls = [], []

    def directory(request, *, timeout):
        assert request.get_method() == "GET"
        url = request.full_url
        get_calls.append(url)
        if url == f"{base}/v1/models":
            body = {"object": "list", "data": [
                {"id": declared, "object": "model", "owned_by": "organization_owner"},
                {"id": silent, "object": "model", "owned_by": "organization_owner"},
            ]}
        else:
            assert url == f"{base}/api/v1/models"
            body = {"models": [
                {"type": "llm", "key": "provider/model-a", "max_context_length": 32768,
                 "capabilities": {"reasoning": True, "supported_reasoning_efforts": ["high", "low"]},
                 "loaded_instances": [{"id": declared, "config": {"context_length": 8192}}]},
                {"type": "llm", "key": silent, "max_context_length": 65536,
                 "capabilities": {"reasoning": True}, "loaded_instances": []},
            ]}
        return BytesIO(json.dumps(body).encode())

    def complete(request, *, timeout, cancel_signal=None):
        assert request.full_url == f"{base}/v1/chat/completions"
        body = json.loads(request.data)
        post_calls.append(body)
        return BytesIO(json.dumps({
            "model": body["model"], "choices": [{"message": {"content": "Metadata fixture"}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 3},
        }).encode())

    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    monkeypatch.setattr(budgeted, "_default_opener", complete)
    with ProfileLease.acquire(tmp_path) as lease:
        execute = Workbench(tmp_path, profile_lease=lease).execute
        service_id = execute("save_named_model_service", {
            "command_key": "save-named-lm-studio", "service_id": None, "config": {
                "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_LOCAL",
                "enabled": True, "protocol": "openai-chat-completions", "base_url": f"{base}/v1",
                "display_name": "LM Studio fixture", "quick_model": declared, "deep_model": silent,
            },
        })["service"]["service_id"]
        initial = execute("home_personal_chat_options", {"service_id": service_id})
        assert all(not row["manual_reasoning_levels"] for row in initial["models"])
        for model in (declared, silent):
            assert execute("test_model_settings", {
                "command_key": f"probe-lm-studio-{model}", "service_id": service_id, "model": model,
            })["status"] == "CONNECTED"
        reopened = Workbench(tmp_path, profile_lease=lease).execute
        options = {row["model"]: row for row in reopened("home_personal_chat_options", {"service_id": service_id})["models"]}
        assert get_calls == [f"{base}/v1/models", f"{base}/api/v1/models"] * 2
        assert options[declared]["context_limit"] == 8192
        assert options[declared]["context_origin"] == "detected"
        assert options[declared]["theoretical_context"] == 32768
        assert options[declared]["reasoning_levels"] == ["high", "low"]
        assert options[declared]["manual_reasoning_levels"] == []
        assert options[silent]["context_limit"] is None
        assert options[silent]["theoretical_context"] == 65536
        assert options[silent]["reasoning_levels"] == []
        assert options[silent]["reasoning_effort_status"] == "UNKNOWN"
        assert "xhigh" in options[silent]["manual_reasoning_levels"]

        def chat(model, effort, **extra):
            return reopened("home_personal_chat", {
                "command_key": f"lm-studio-request-{len(post_calls)}", "model": model, "service_id": service_id,
                "connection_id": options[model]["connection_id"], "message": "Explain the metadata fixture.",
                "context_scope": "message-only", "reasoning_effort": effort, **extra,
            })

        with pytest.raises(ValueError, match="PERSONAL_CHAT_REASONING_UNVERIFIED"):
            chat(silent, "xhigh")
        with pytest.raises(ValueError, match="PERSONAL_CHAT_REASONING_UNVERIFIED"):
            chat(declared, "medium", reasoning_effort_manual=True)
        assert chat(declared, "low")["reasoning_effort"] == "low"
        assert chat(silent, "xhigh", reasoning_effort_manual=True)["reasoning_effort_manual"] is True
        assert [row["reasoning_effort"] for row in post_calls] == ["low", "xhigh"]
        assert LLMSettingsStore(tmp_path, profile_lease=lease).named_chat_service(service_id)[0].reasoning_effort is None
        assert get_calls == [f"{base}/v1/models", f"{base}/api/v1/models"] * 2

        class Later(datetime):
            @classmethod
            def now(cls, tz=None):
                return datetime.now(tz) + timedelta(minutes=3)

        monkeypatch.setattr(chat_connection_snapshot, "datetime", Later)
        aged = {row["model"]: row for row in reopened("home_personal_chat_options", {"service_id": service_id})["models"]}
        assert aged[declared]["connection_freshness"] == aged[declared]["capability_freshness"] == "STALE"
        assert aged[declared]["reasoning_levels"] == ["high", "low"]
        assert aged[declared]["context_limit"] is None and aged[declared]["theoretical_context"] == 32768
        assert aged[silent]["manual_reasoning_levels"]
        assert get_calls == [f"{base}/v1/models", f"{base}/api/v1/models"] * 2


def test_directory_before_save_survives_reopen_and_newer_probe_failure(tmp_path, monkeypatch):
    denied = False
    model = "custom-gateway-oai-model"
    options = {
        "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
        "protocol": "openai-chat-completions", "base_url": "https://gateway.example/v1",
        "api_key": "directory-fixture-key",
    }

    def directory(request, *, timeout):
        assert request.get_method() == "GET"
        assert request.full_url == f"{options['base_url']}/models"
        assert request.get_header("Authorization") == f"Bearer {options['api_key']}"
        if denied:
            raise HTTPError(request.full_url, 401, "Unauthorized", {}, None)
        return BytesIO(json.dumps({"data": [
            {"id": model, "max_context_length": 51200, "reasoning_efforts": ["medium", "low"]},
        ]}).encode())

    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    with ProfileLease.acquire(tmp_path) as lease:
        store = LLMSettingsStore(tmp_path, profile_lease=lease)
        listing = list_model_directory(store, options, remember_saved_models=True)
        assert listing["model_details"][0]["supported_reasoning_efforts"] == ["medium", "low"]
        store.save({**options, "quick_model": model, "deep_model": model, "enabled": True})
        execute = Workbench(tmp_path, profile_lease=lease).execute
        selected, = execute("home_personal_chat_options", {})["models"]
        assert selected["reasoning_levels"] == ["medium", "low"]
        assert selected["context_limit"] == 51200
        assert selected["connection_freshness"] == "UNVERIFIED" and selected["capability_freshness"] == "RECENT"
        store.save({"api_key": "different-fixture-key"})
        switched, = execute("home_personal_chat_options", {})["models"]
        assert switched["capability_freshness"] == "UNVERIFIED" and switched["reasoning_levels"] == []
        store.save({"api_key": options["api_key"]})

        denied = True
        assert execute("test_model_settings", {"command_key": "probe-denial", "model": model})["status"] == "AUTH_FAILED"
        selected, = execute("home_personal_chat_options", {})["models"]
        assert selected["connection_status"] == "AUTH_FAILED"
        assert selected["capability_freshness"] == "UNVERIFIED"
        assert not selected["reasoning_levels"] and not selected["manual_reasoning_levels"]
