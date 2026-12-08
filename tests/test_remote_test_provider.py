from __future__ import annotations

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import EvidenceOrigin, ModelLocation
from aq_next.providers.remote_test import (
    REMOTE_PROVIDER_ID,
    RemoteTestContract,
    RemoteTestProviderError,
    remote_test_configuration_status,
)
from aq_next.paper_runtime_resources import (
    PaperRuntimeResourceError,
    build_product_runtime_resources,
)


def _env(monkeypatch):
    values = {
        "AQN_TEST_LLM_API_KEY": "memory-only-secret",
        "AQN_TEST_LLM_BASE_URL": "https://kekeshop.top/v1",
        "AQN_TEST_LLM_MODEL_ID": "account-advertised-luna-id",
        "AQN_TEST_LLM_PROTOCOL": "openai-chat-completions",
        "AQN_TEST_LLM_REASONING_EFFORT": "high",
        "AQN_TEST_LLM_BUDGET_UNITS": "2",
        "AQN_TEST_LLM_MAX_REQUEST_UNITS": "1",
        "AQN_TEST_LLM_MAX_CALLS": "2",
        "AQN_TEST_LLM_MAX_OUTPUT_TOKENS": "64",
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)


def test_remote_contract_requires_explicit_nonsecret_protocol_model_and_budget(monkeypatch):
    _env(monkeypatch)
    contract = RemoteTestContract.from_environment()
    assert contract.model_id == "account-advertised-luna-id"
    assert contract.reasoning_effort == "high"
    assert contract.public_status()["api_key_set"] is True
    assert "memory-only-secret" not in str(contract.public_status())


@pytest.mark.parametrize(
    ("name", "value", "code"),
    [
        ("AQN_TEST_LLM_MODEL_ID", "GPT-5.6 Luna", "REMOTE_MODEL_ID_UNVERIFIED"),
        ("AQN_TEST_LLM_PROTOCOL", "responses", "REMOTE_PROTOCOL_UNSUPPORTED"),
        ("AQN_TEST_LLM_REASONING_EFFORT", "medium", "REMOTE_REASONING_EFFORT_MISMATCH"),
    ],
)
def test_remote_contract_does_not_guess_or_downgrade_requested_route(monkeypatch, name, value, code):
    _env(monkeypatch)
    monkeypatch.setenv(name, value)
    with pytest.raises(RemoteTestProviderError) as failure:
        RemoteTestContract.from_environment()
    assert failure.value.code == code


def test_remote_status_missing_key_is_safe_and_nonready(monkeypatch):
    _env(monkeypatch)
    monkeypatch.delenv("AQN_TEST_LLM_API_KEY")
    status = remote_test_configuration_status()
    assert status["status"] == "NOT_CONFIGURED"
    assert status["code"] == "REMOTE_CONFIGURATION_MISSING"
    assert status["api_key_ref"] == "AQN_TEST_LLM_API_KEY"
    assert "memory-only-secret" not in str(status)


def test_remote_client_is_explicitly_remote_and_uses_dedicated_budget(tmp_path, monkeypatch):
    _env(monkeypatch)
    with ProfileLease.acquire(tmp_path) as lease:
        client = RemoteTestContract.from_environment().client(
            str(tmp_path), profile_lease=lease,
            account_id="remote-test-account", grant_id="remote-grant",
        )
        assert client._evidence.origin is EvidenceOrigin.REMOTE_TEST_SERVICE
        assert client._evidence.model_location is ModelLocation.REMOTE
        assert client._evidence.provider_id == REMOTE_PROVIDER_ID
        assert client._request_options == {"reasoning_effort": "high"}


def test_product_resources_select_remote_only_for_explicit_provider(tmp_path, monkeypatch):
    _env(monkeypatch)
    configuration = {
        "model_provider_id": REMOTE_PROVIDER_ID,
        "model_name": "account-advertised-luna-id",
        "model_account_id": "remote-test-account",
        "model_grant_id": "remote-test-grant",
        "model_grant_version": 1,
    }
    lease = ProfileLease.acquire(tmp_path)
    resources = build_product_runtime_resources(
        tmp_path, configuration, profile_lease=lease,
    )
    try:
        assert resources.budget_client._evidence.origin is EvidenceOrigin.REMOTE_TEST_SERVICE
        assert resources.budget_client._evidence.model_location is ModelLocation.REMOTE
        assert resources.budget_client._evidence.provider_id == REMOTE_PROVIDER_ID
    finally:
        resources.close()
        lease.close()


def test_product_resources_reject_remote_model_name_drift(tmp_path, monkeypatch):
    _env(monkeypatch)
    with ProfileLease.acquire(tmp_path) as lease:
        with pytest.raises(PaperRuntimeResourceError) as failure:
            build_product_runtime_resources(
                tmp_path,
                {
                    "model_provider_id": REMOTE_PROVIDER_ID,
                    "model_name": "wrong-model",
                    "model_account_id": "remote-test-account",
                    "model_grant_id": "remote-test-grant",
                    "model_grant_version": 1,
                },
                profile_lease=lease,
            )
        assert failure.value.code == "PAPER_REMOTE_MODEL_BINDING_MISMATCH"
