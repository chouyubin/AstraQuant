"""D6 model-owner binding tests; these do not dispatch model requests."""

from dataclasses import asdict
from pathlib import Path

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    _resolve_model_settings_owner,
)


def test_model_settings_owner_defaults_to_the_account_owner(tmp_path: Path):
    profile = tmp_path / "account-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        selected_profile, selected_lease = _resolve_model_settings_owner(
            profile.resolve(),
            lease,
            model_source_profile=None,
            model_source_lease=None,
            allow_config6=True,
        )
        assert selected_profile == profile.resolve()
        assert selected_lease is lease
    finally:
        lease.close()


def test_model_settings_owner_uses_original_profile_and_exact_lease(tmp_path: Path):
    account_profile = tmp_path / "d6-account"
    source_profile = tmp_path / "original-model-owner"
    account_profile.mkdir()
    source_profile.mkdir()
    account_lease = ProfileLease.acquire(account_profile)
    source_lease = ProfileLease.acquire(source_profile)
    try:
        selected_profile, selected_lease = _resolve_model_settings_owner(
            account_profile.resolve(),
            account_lease,
            model_source_profile=source_profile,
            model_source_lease=source_lease,
            allow_config6=True,
        )
        assert selected_profile == source_profile.resolve()
        assert selected_lease is source_lease
        assert selected_lease is not account_lease
    finally:
        source_lease.close()
        account_lease.close()


def test_model_settings_owner_rejects_missing_or_mismatched_lease(tmp_path: Path):
    account_profile = tmp_path / "d6-account"
    source_profile = tmp_path / "original-model-owner"
    account_profile.mkdir()
    source_profile.mkdir()
    account_lease = ProfileLease.acquire(account_profile)
    try:
        with pytest.raises(PaperRuntimeResourceError) as missing:
            _resolve_model_settings_owner(
                account_profile.resolve(),
                account_lease,
                model_source_profile=source_profile,
                model_source_lease=None,
                allow_config6=True,
            )
        assert missing.value.code == "PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID"

        with pytest.raises(PaperRuntimeResourceError) as mismatched:
            _resolve_model_settings_owner(
                account_profile.resolve(),
                account_lease,
                model_source_profile=source_profile,
                model_source_lease=account_lease,
                allow_config6=True,
            )
        assert mismatched.value.code == "PAPER_MODEL_CONFIGURATION_SOURCE_BINDING_INVALID"
    finally:
        account_lease.close()


def test_original_credential_owner_binds_separate_d6_usage_lease(tmp_path, monkeypatch):
    import aq_next.providers.budgeted as budgeted_module
    import aq_next.providers.secret_store as secret_store_module
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.providers.configured_model import (
        ConfiguredModelError,
        _role_client_credential_binding_code,
        _role_client_credential_dispatch_fence,
        load_configured_model,
        public_connection_digest,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.providers.settings import LLMSettingsStore

    source_profile = tmp_path / "original-model-owner"
    account_profile = tmp_path / "d6-account-owner"
    source_profile.mkdir()
    account_profile.mkdir()
    source_lease = ProfileLease.acquire(source_profile)
    account_lease = ProfileLease.acquire(account_profile)
    calls = []
    marker = b"D6-CONTROLLED-TEST-ENVELOPE\0"

    def controlled_crypt(raw: bytes, *, decrypt: bool) -> bytes:
        if decrypt:
            if not raw.startswith(marker):
                raise ValueError("controlled envelope mismatch")
            return raw[len(marker):]
        return marker + raw

    def forbidden_transport(*args, **kwargs):
        del args, kwargs
        calls.append("dispatch")
        raise AssertionError("controlled test reached model transport")

    monkeypatch.setattr(secret_store_module, "_crypt", controlled_crypt)
    monkeypatch.setattr(budgeted_module, "_default_opener", forbidden_transport)
    config = LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://d6-controlled.invalid/v1",
        quick_model="d6-controlled-model",
        deep_model="d6-controlled-model",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="D6_CONTROLLED_ONLY_REFERENCE",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    )
    settings = LLMSettingsStore(source_profile, profile_lease=source_lease)
    capability = None
    client = None
    try:
        settings.save({**asdict(config), "api_key": "CONTROLLED_TEST_ONLY_KEY"})
        capability = load_configured_model(
            source_profile,
            expected_model=config.deep_model,
            profile_lease=source_lease,
        )
        route = {
            "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
            "endpoint_identity": config.base_url.rstrip("/"),
            "protocol": config.protocol,
            "deployment": config.deployment,
            "credential_ref": config.api_key_ref,
            "requested_model_id": config.deep_model,
            "request_options": {},
            "capacity": {
                "context_tokens": 8192,
                "output_tokens": 32,
                "max_input_bytes": 4096,
                "max_response_bytes": 65536,
                "capacity_basis": {
                    "kind": "CONTROLLED_TEST_ONLY",
                    "source_ref": "controlled://d6/capacity",
                    "observed_at": "2026-10-16T00:00:00+00:00",
                },
                "token_count_method": {
                    "method_id": "CONTROLLED_TEST_ONLY",
                    "source_ref": "controlled://d6/tokenizer",
                },
            },
            "timeout_seconds": 2.0,
            "concurrency_limit": 1,
        }
        route["public_connection_digest"] = public_connection_digest(
            provider_id=route["provider_id"],
            endpoint=route["endpoint_identity"],
            protocol=route["protocol"],
            deployment=route["deployment"],
            credential_ref=route["credential_ref"],
        )
        budget = BudgetStore(
            account_profile / "model-budget.sqlite3",
            profile_lease=account_lease,
        )
        budget.ensure_model_usage_grant(
            "d6-model@1",
            1,
            "d6-account",
            source_config=settings.config(),
            max_output_tokens=32,
            max_input_bytes=4096,
        )
        with pytest.raises(ConfiguredModelError) as mismatched_usage_owner:
            capability.create_role_usage_client(
                route,
                store=budget,
                grant_id="d6-model@1",
                grant_version=1,
                account_id="d6-account",
                usage_profile_lease=source_lease,
            )
        assert mismatched_usage_owner.value.code == (
            "PAPER_MODEL_CREDENTIAL_BINDING_MISMATCH"
        )
        client = capability.create_role_usage_client(
            route,
            store=budget,
            grant_id="d6-model@1",
            grant_version=1,
            account_id="d6-account",
            usage_profile_lease=account_lease,
        )
        assert client.budget_store._profile_lease is account_lease
        assert _role_client_credential_binding_code(
            client, profile_lease=source_lease,
        ) is None
        assert _role_client_credential_binding_code(
            client, profile_lease=account_lease,
        ) is None
        assert client.budget_status()["used_calls"] == 0
        assert not (account_profile / "secrets.dpapi").exists()

        settings.save({**asdict(config), "api_key": "CONTROLLED_TEST_ONLY_REPLACEMENT"})
        assert _role_client_credential_binding_code(
            client, profile_lease=source_lease,
        ) == "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        with pytest.raises(ConfiguredModelError) as rejected:
            with _role_client_credential_dispatch_fence(client):
                client.complete(
                    "d6-cross-lease-stale-client",
                    [{"role": "user", "content": "controlled only"}],
                )
        assert rejected.value.code == "PAPER_MODEL_CREDENTIAL_BINDING_CHANGED"
        assert calls == []
        assert client.budget_status()["used_calls"] == 0

        account_lease.close()
        assert _role_client_credential_binding_code(
            client, profile_lease=source_lease,
        ) == "PAPER_MODEL_CREDENTIAL_BINDING_NOT_READY"
    finally:
        account_lease.close()
        source_lease.close()
