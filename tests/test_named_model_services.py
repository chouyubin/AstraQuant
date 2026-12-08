import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import SecretStorageError
from aq_next.providers.settings import LLMSettingsStore
from aq_next.workbench import Workbench


def test_named_services_own_credentials_preserve_default_and_isolate_profiles(tmp_path, monkeypatch):
    def unexpected_network(*args, **kwargs):
        pytest.fail("Named service configuration must not contact a provider")

    monkeypatch.setattr("aq_next.providers.openai_compatible.OpenAICompatibleProvider._request", unexpected_network)
    first = tmp_path / "first"
    second = tmp_path / "second"
    with ProfileLease.acquire(first) as lease:
        workbench = Workbench(first, profile_lease=lease)
        store = LLMSettingsStore(first, profile_lease=lease)
        original = {
            "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
            "deployment": "USER_CONFIGURED_LOCAL", "base_url": "http://127.0.0.1:1234/v1",
            "quick_model": "scheduled-model", "deep_model": "scheduled-model", "enabled": True,
        }
        workbench.execute("save_model_settings", {"command_key": "schedule-settings", "config": original})
        default_before = store.connection_settings()

        entry = {
            **original, "display_name": "Fixture cloud", "deployment": "USER_CONFIGURED_REMOTE",
            "base_url": "https://provider.example/v1", "quick_model": "chat-fast",
            "deep_model": "chat-deep", "api_key": "only-for-this-endpoint",
        }
        create = {"command_key": "fixture-create", "service_id": None, "config": entry}
        created = workbench.execute("save_named_model_service", create)["service"]
        assert workbench.execute("save_named_model_service", create)["service"] == created
        with pytest.raises(ValueError, match="NAMED_MODEL_SERVICE_COMMAND_CONFLICT"):
            workbench.execute("save_named_model_service", {**create, "config": {**entry, "display_name": "Different"}})
        service_id = created["service_id"]
        assert created["api_key_set"] is True
        assert "only-for-this-endpoint" not in str(workbench.execute("named_model_services", {}))
        assert store.named_chat_service(service_id)[1] == "only-for-this-endpoint"
        assert workbench.execute("save_named_model_service", {
            "command_key": "second-service", "service_id": None,
            "config": {**original, "display_name": "Fixture local"},
        })["service"]["service_id"] != service_id
        assert len(workbench.execute("named_model_services", {})["services"]) == 2
        with pytest.raises(ValueError, match="MODEL_REMOTE_TLS_REQUIRED"):
            workbench.execute("save_named_model_service", {"command_key": "rejected-edit", "service_id": service_id,
                                                         "config": {"base_url": "http://provider.example/v1"}})
        assert default_before == store.connection_settings()
        assert store.named_chat_service(service_id)[1] == "only-for-this-endpoint"
        same = workbench.execute("save_named_model_service", {"command_key": "same-target", "service_id": service_id,
            "config": {"display_name": "Renamed", "base_url": "https://PROVIDER.example:443/v1/", "api_key": ""}})
        assert same["service"]["api_key_set"] is True
        changed = workbench.execute("save_named_model_service", {"command_key": "changed-target", "service_id": service_id,
            "config": {"base_url": "https://other-provider.example/v1", "api_key": ""}})
        assert changed["service"]["api_key_set"] is False
        assert store.named_chat_service(service_id)[1] == ""
        assert default_before == store.connection_settings()

    with ProfileLease.acquire(first) as lease:
        store = LLMSettingsStore(first, profile_lease=lease)
        assert len(store.named_chat_services()) == 2
        assert store.named_chat_service(service_id)[0].base_url == "https://other-provider.example/v1"
        assert default_before == store.connection_settings()
    with ProfileLease.acquire(second) as lease:
        store = LLMSettingsStore(second, profile_lease=lease)
        assert store.named_chat_services() == []
        with pytest.raises(SecretStorageError, match="NAMED_MODEL_SERVICE_NOT_FOUND"):
            store.named_chat_service(service_id)
