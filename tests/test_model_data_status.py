from __future__ import annotations

import json

from aq_next.providers.model_data_status import MAX_SOURCE_ROWS, build_model_data_status


def test_configured_model_is_not_claimed_ready_or_qualified() -> None:
    settings = {
        "provider_type": "openai-compatible",
        "base_url": "https://private-endpoint.example/v1",
        "quick_model": "private-quick-model",
        "deep_model": "private-deep-model",
        "enabled": True,
        "api_key_set": True,
        "api_key_ref": "PRIVATE_REFERENCE",
        "secret_status": "credential=PRIVATE_SECRET",
    }

    status = build_model_data_status(settings, [])

    assert status["model"] == {
        "snapshot_status": "PRESENT",
        "provider_kind": "OPENAI_COMPATIBLE",
        "configuration_status": "CONFIGURED",
        "configured": True,
        "enabled": True,
        "credential_present": True,
        "connection_status": "NOT_CHECKED",
        "qualification_status": "NOT_ASSESSED",
        "ready": False,
    }
    encoded = json.dumps(status)
    for private_value in (
        "private-endpoint.example",
        "private-quick-model",
        "private-deep-model",
        "PRIVATE_REFERENCE",
        "PRIVATE_SECRET",
    ):
        assert private_value not in encoded


def test_offline_demo_snapshot_is_present_but_not_a_configured_model() -> None:
    status = build_model_data_status(
        {
            "provider_type": "offline-demo",
            "base_url": "http://127.0.0.1:1234/v1",
            "quick_model": "demo",
            "deep_model": "demo",
            "enabled": False,
            "api_key_set": False,
        },
        None,
    )

    assert status["model"]["snapshot_status"] == "PRESENT"
    assert status["model"]["configuration_status"] == "NOT_CONFIGURED"
    assert status["model"]["configured"] is False
    assert status["model"]["enabled"] is False
    assert status["model"]["ready"] is False
    assert status["data"]["snapshot_status"] == "NOT_PROVIDED"
    assert status["data"]["truncation_status"] == "UNKNOWN"
    assert status["data"]["provider_count"] is None
    assert status["data"]["configuration_present_count"] is None


def test_data_source_presence_and_credential_presence_do_not_claim_readiness() -> None:
    sources = [
        {
            "provider_id": "IFIND",
            "display_name": "private-display-name",
            "base_url": "https://private-source.example",
            "connection_mode": "http",
            "auth_mode": "access_token",
            "auth_env": "PRIVATE_TOKEN_ENV",
            "credential_configured": {"access_token": True},
            "notes": "PRIVATE_NOTE",
            "configuration_error": None,
        },
        {
            "provider_id": "CUSTOM_PRIVATE_ID",
            "base_url": "https://custom.example",
            "connection_mode": "http",
            "auth_mode": "none",
            "credential_configured": {},
            "configuration_error": None,
        },
    ]

    status = build_model_data_status(None, sources)

    assert status["data"]["snapshot_status"] == "PRESENT"
    assert status["data"]["truncation_status"] == "NOT_TRUNCATED"
    assert status["data"]["provider_count"] == 2
    assert status["data"]["configuration_present_count"] == 2
    assert [source["provider_kind"] for source in status["data"]["sources"]] == [
        "IFIND",
        "CUSTOM",
    ]
    assert [source["credential_present"] for source in status["data"]["sources"]] == [
        True,
        False,
    ]
    assert all(source["connection_status"] == "NOT_CHECKED" for source in status["data"]["sources"])
    assert all(source["qualification_status"] == "NOT_ASSESSED" for source in status["data"]["sources"])
    assert all(source["ready"] is False for source in status["data"]["sources"])
    encoded = json.dumps(status)
    for private_value in (
        "private-display-name",
        "private-source.example",
        "PRIVATE_TOKEN_ENV",
        "PRIVATE_NOTE",
        "CUSTOM_PRIVATE_ID",
    ):
        assert private_value not in encoded


def test_source_rows_are_capped_and_truncation_is_explicit() -> None:
    sources = [
        {
            "provider_id": f"CUSTOM_PRIVATE_{index}",
            "base_url": "https://private.example",
            "connection_mode": "http",
            "auth_mode": "none",
            "credential_configured": {},
            "notes": "TAIL_SECRET_MARKER" if index >= MAX_SOURCE_ROWS else "private",
        }
        for index in range(MAX_SOURCE_ROWS + 9)
    ]

    status = build_model_data_status(None, sources)
    data = status["data"]

    assert data["truncation_status"] == "TRUNCATED"
    assert data["provider_count"] == MAX_SOURCE_ROWS
    assert data["configuration_present_count"] == MAX_SOURCE_ROWS
    assert len(data["sources"]) == MAX_SOURCE_ROWS
    assert all(source["provider_kind"] == "CUSTOM" for source in data["sources"])
    assert "TAIL_SECRET_MARKER" not in json.dumps(status)
    assert all(
        type(data[field]) is int and 0 <= data[field] <= MAX_SOURCE_ROWS
        for field in ("provider_count", "configuration_present_count")
    )

def test_invalid_or_unavailable_snapshots_are_redacted_and_not_ready() -> None:
    status = build_model_data_status(
        {"provider_type": "user-secret-provider-name", "secret_status": "SECRET_DETAIL"},
        [
            {
                "provider_id": "EFINANCE",
                "base_url": "https://private-url.example",
                "connection_mode": "http",
                "auth_mode": "none",
                "credential_configured": {},
                "configuration_error": "private exception text",
            },
            "private malformed row",
            {
                "provider_id": "EFINANCE",
                "base_url": "https://another-private-url.example",
                "connection_mode": [],
                "auth_mode": {},
                "credential_configured": {},
            },
        ],
    )

    assert status["model"]["provider_kind"] == "UNKNOWN"
    assert status["model"]["configuration_status"] == "UNKNOWN"
    assert status["model"]["ready"] is False
    assert status["data"]["sources"][0]["configuration_status"] == "UNAVAILABLE"
    assert status["data"]["sources"][1]["record_status"] == "UNREADABLE"
    assert status["data"]["sources"][2]["configuration_status"] == "UNKNOWN"
    assert all(source["ready"] is False for source in status["data"]["sources"])
    encoded = json.dumps(status)
    for private_value in (
        "user-secret-provider-name",
        "SECRET_DETAIL",
        "private-url.example",
        "private exception text",
        "private malformed row",
    ):
        assert private_value not in encoded


def test_input_snapshots_are_not_mutated() -> None:
    model = {
        "provider_type": "openai-compatible",
        "base_url": "https://example.invalid",
        "quick_model": "quick",
        "deep_model": "deep",
        "enabled": False,
        "api_key_set": False,
    }
    sources = [
        {
            "provider_id": "AKSHARE",
            "base_url": "local://akshare",
            "connection_mode": "sdk",
            "auth_mode": "none",
            "credential_configured": {},
        }
    ]
    before_model = dict(model)
    before_sources = [dict(source) for source in sources]

    build_model_data_status(model, sources)

    assert model == before_model
    assert sources == before_sources