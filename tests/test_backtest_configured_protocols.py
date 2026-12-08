"""Configured backtest factory admission; no credentials or service I/O."""
from dataclasses import replace

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers import settings, budgeted
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.workbench import Workbench


def factory_for(profile, lease, config, key, monkeypatch):
    class Settings:
        def __init__(self, root, *, profile_lease):
            assert root == profile
            assert profile_lease is lease
        def connection_settings(self):
            return config, key
    monkeypatch.setattr(settings, "LLMSettingsStore", Settings)
    def forbidden(*args, **kwargs):
        pytest.fail("constructing a configured backtest client must not call a model")
    monkeypatch.setattr(budgeted, "_default_opener", forbidden)
    bench = object.__new__(Workbench)
    bench.root, bench._profile_lease = profile, lease
    return bench._backtest_model_client_factory()


@pytest.mark.parametrize("provider,protocol,deployment,url,key", [
    ("anthropic", "anthropic-messages", "USER_CONFIGURED_REMOTE", "https://api.anthropic.com", "synthetic-unused"),
    ("google-gemini", "google-gemini-generate-content", "USER_CONFIGURED_REMOTE", "https://generativelanguage.googleapis.com", "synthetic-unused"),
    ("openai-compatible", "openai-chat-completions", "USER_CONFIGURED_LOCAL", "http://127.0.0.1:1234/v1", ""),
    ("openai-compatible", "openai-responses", "USER_CONFIGURED_LOCAL", "http://localhost:1234/v1", ""),
])
def test_backtest_reuses_native_and_local_usage_client(tmp_path, monkeypatch, provider, protocol, deployment, url, key):
    config = LLMProviderConfig(provider_type=provider, protocol=protocol,
        deployment=deployment, base_url=url, enabled=True,
        quick_model="controlled", deep_model="controlled")
    with ProfileLease.acquire(tmp_path) as lease:
        factory = factory_for(tmp_path, lease, config, key, monkeypatch)
        client = factory(tmp_path, None)
        assert client._protocol == protocol
        assert client.budget_status()["status"] == "TRACKING"
        store = budgeted.BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=lease)
        assert store.state("backtest-model@1").used_calls == 0
        store.revoke_grant("backtest-model@1")
        with pytest.raises(budgeted.BudgetedProviderError, match="GRANT_REVOKED"):
            factory(tmp_path, None)


@pytest.mark.parametrize("change,key,error", [
    ({"deployment": "USER_CONFIGURED_REMOTE", "base_url": "https://example.com/v1"}, "", "BACKTEST_MODEL_UNCONFIGURED"),
    ({"enabled": False}, "", "BACKTEST_MODEL_UNCONFIGURED"),
    ({"base_url": "http://example.com/v1"}, "", "BACKTEST_MODEL_BUDGET_INVALID"),
])
def test_backtest_keeps_remote_auth_enabled_and_local_endpoint_gates(tmp_path, monkeypatch, change, key, error):
    config = replace(LLMProviderConfig(provider_type="openai-compatible", enabled=True,
        deployment="USER_CONFIGURED_LOCAL", base_url="http://127.0.0.1:1234/v1"), **change)
    with ProfileLease.acquire(tmp_path) as lease:
        factory = factory_for(tmp_path, lease, config, key, monkeypatch)
        with pytest.raises(ValueError, match=error):
            factory(tmp_path, None)
