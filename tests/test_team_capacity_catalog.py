from __future__ import annotations

import pytest

from aq_next.paper_account_config import _normalize_config4_team_routes
from aq_next.providers.team_model_config import (
    MODEL_ROLE_IDS,
    default_team_model_config,
    resolve_team_model_routes,
)
from aq_next.research import team_capacity
from aq_next.research.team_capacity import (
    TeamCapacityError,
    build_config4_team_role_routes,
    make_manual_capacity_evidence_candidate,
    model_capacity_catalog_status,
)


def _global_config(**overrides):
    return {
        "provider_type": "openai-compatible",
        "base_url": "https://api.xiaomimimo.com/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "api_key_ref": "AQN_MODEL_API_KEY",
        "quick_model": "mimo-v2.6-pro",
        "max_input_bytes": 64_000,
        "max_output_tokens": 512,
        "timeout": 30,
        **overrides,
    }


def _fallback(model_id: str):
    return {
        "provider_type": "openai-compatible",
        "base_url": "https://api.xiaomimimo.com/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "AQN_MODEL_API_KEY",
        "model_id": model_id,
    }


def test_official_catalog_limits_use_bounded_admission_without_qualifying_a_counter():
    team_config = default_team_model_config()
    routes = build_config4_team_role_routes(
        _global_config(), team_config,
        max_input_bytes=64_000,
        max_output_tokens=512,
        timeout_seconds=30,
    )

    assert [role["role_id"] for role in routes] == list(MODEL_ROLE_IDS)
    assert all(role["primary"]["concurrency_limit"] == 1 for role in routes)
    primary = routes[0]["primary"]
    assert primary["capacity"]["context_tokens"] == 1_048_576
    assert primary["capacity"]["output_tokens"] == 512
    assert primary["capacity"]["admission_mode"] == "BOUNDED"
    assert primary["capacity"]["capacity_basis"]["kind"] == "PROVIDER_REPORTED"
    assert primary["capacity"]["capacity_basis"]["source_ref"] == (
        "https://mimo.mi.com/docs/en-US/quick-start/model"
    )
    assert primary["capacity"]["capacity_basis"]["observed_at"] == (
        "2026-10-11T05:34:02+08:00"
    )
    assert primary["capacity"]["token_count_method"]["method_id"] == "TOKEN_COUNT_NOT_ESTIMATED"
    assert primary["capacity"]["token_count_method"]["source_ref"] == (
        "no-local-tokenizer-using-request-byte-and-output-bounds"
    )
    assert model_capacity_catalog_status(_fallback("mimo-v2.6-pro"))["reason"] == (
        "PAPER_TEAM_CAPACITY_COUNTER_NOT_QUALIFIED"
    )
    assert not team_capacity._AUDITED_CAPACITY_SOURCES

    # The route is a complete frozen CONFIG/4 binding, but capacity labels do
    # not create runtime authority or a callable token counter.
    normalized = _normalize_config4_team_routes(
        routes, account_id="test-account", grant_id="test-model-grant",
    )
    assert normalized == routes


def test_unknown_models_and_manual_route_fallbacks_stay_conservative_and_ordered():
    team_config = default_team_model_config()
    team_config["roles"][0]["override"] = {"model_id": "custom-model"}
    team_config["roles"][0]["fallbacks"] = [
        _fallback("mimo-v2.6-flash"),
        _fallback("mimo-v2.6-pro-ultraspeed"),
    ]
    routes = build_config4_team_role_routes(
        _global_config(), team_config,
        max_input_bytes=64_000,
        max_output_tokens=512,
        timeout_seconds=30,
        unknown_observed_at="2026-10-09T16:00:00+00:00",
    )

    first = routes[0]
    assert [route["requested_model_id"] for route in (first["primary"], *first["fallbacks"])] == [
        "custom-model", "mimo-v2.6-flash", "mimo-v2.6-pro-ultraspeed",
    ]
    unknown = first["primary"]["capacity"]
    assert unknown["capacity_basis"]["kind"] == "CONSERVATIVE_UNKNOWN"
    assert unknown["context_tokens"] is None
    assert unknown["admission_mode"] == "BOUNDED"
    assert unknown["output_tokens"] == 512
    assert unknown["max_input_bytes"] == 64_000
    assert unknown["max_response_bytes"] == 2 * 1024 * 1024
    assert unknown["token_count_method"]["method_id"] == "TOKEN_COUNT_NOT_ESTIMATED"
    assert first["primary"]["concurrency_limit"] == 1
    assert model_capacity_catalog_status(_fallback("mimo-v2.6-pro-ultraspeed"))["readiness"] == "NOT_READY"
    assert "api_key" not in first["primary"]
    assert "secret" not in first["primary"]


def test_manual_capacity_is_estimated_and_invalidated_when_the_model_id_changes():
    manual = default_team_model_config()
    manual["roles"][0]["override"] = {
        "model_id": "custom-model@1",
        "capacity_context_tokens": 8192,
        "capacity_context_source": "MANUAL_DECLARED",
        "capacity_context_source_ref": "USER_SETTINGS",
        "capacity_context_observed_at": "2026-10-18T10:00:00+08:00",
        "capacity_context_model_id": "custom-model@1",
    }
    routes = build_config4_team_role_routes(
        _global_config(), manual, max_input_bytes=64_000,
        max_output_tokens=512, timeout_seconds=30,
    )
    capacity = routes[0]["primary"]["capacity"]
    assert capacity["admission_mode"] == "BOUNDED"
    assert capacity["context_tokens"] == 8192
    assert capacity["capacity_basis"]["kind"] == "MANUAL_DECLARED"
    assert capacity["output_tokens"] == 512

    changed_role = default_team_model_config()
    changed_role["roles"][0]["override"] = {
        **manual["roles"][0]["override"],
        "model_id": "custom-model@2",
    }
    changed_role_route = resolve_team_model_routes(_global_config(), changed_role)[0]["primary"]
    assert changed_role_route["capacity_context_source"] == "UNKNOWN"
    assert changed_role_route["capacity_context_tokens"] is None
    assert changed_role_route["capacity_context_model_id"] is None

    stale_global = _global_config(
        quick_model="custom-model@2",
        capacity_context_tokens=8192,
        capacity_context_source="MANUAL_DECLARED",
        capacity_context_source_ref="USER_SETTINGS",
        capacity_context_observed_at="2026-10-18T10:00:00+08:00",
        capacity_context_model_id="custom-model@1",
    )
    changed = resolve_team_model_routes(stale_global, default_team_model_config())[0]["primary"]
    assert changed.get("capacity_context_source", "UNKNOWN") == "UNKNOWN"
    assert changed.get("capacity_context_tokens") is None
    changed_routes = build_config4_team_role_routes(
        stale_global, default_team_model_config(), max_input_bytes=64_000,
        max_output_tokens=512, timeout_seconds=30,
        unknown_observed_at="2026-10-19T00:00:00+00:00",
    )
    changed_capacity = changed_routes[0]["primary"]["capacity"]
    assert changed_capacity["capacity_basis"]["kind"] == "CONSERVATIVE_UNKNOWN"
    assert changed_capacity["context_tokens"] is None


def test_manual_capacity_candidate_is_digest_only_and_pending_review():
    candidate = make_manual_capacity_evidence_candidate({
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "requested_model_id": "custom-model",
        "protocol": "openai-chat-completions",
        "endpoint_identity": "http://127.0.0.1:1234/v1",
        "deployment": "USER_CONFIGURED_LOCAL",
        "context_tokens": 8192,
        "max_output_tokens": 512,
        "max_input_bytes": 64_000,
        "max_response_bytes": 4096,
        "capacity_source_ref": "local-review-material",
        "capacity_observed_at": "2026-10-09T16:00:00+00:00",
        "token_count_method_id": "local-tokenizer-v1",
        "token_count_source_ref": "local-review-material",
        "counter_artifact_ref": "local-review-counter-v1",
        "generation": 1,
    })

    assert candidate.schema == "AQN-CAPACITY-EVIDENCE-CANDIDATE/1"
    assert candidate.evidence_kind == "RELIABLE_MANUAL"
    assert candidate.review_status == "PENDING_REVIEW"
    assert len(candidate.payload_digest) == 64
    assert not team_capacity._AUDITED_CAPACITY_SOURCES
    with pytest.raises(TeamCapacityError, match="PAPER_TEAM_CAPACITY_CANDIDATE_INVALID"):
        make_manual_capacity_evidence_candidate({"api_key": "not-accepted"})


def test_bootstrap_role_producer_uses_public_settings_without_decrypting_credentials(
    tmp_path, monkeypatch,
):
    from aq_next.paper_bootstrap import _build_current_config4_team_role_routes
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.settings import LLMSettingsStore

    root = tmp_path / "profile"
    lease = ProfileLease.acquire(root)
    team_config = default_team_model_config()
    team_config["roles"][0]["override"] = {"model_id": "mimo-v2.6-flash"}
    team_config["roles"][0]["fallbacks"] = [_fallback("mimo-v2.6-pro-ultraspeed")]
    try:
        LLMSettingsStore(root, profile_lease=lease).save({
            **_global_config(),
            "display_name": "isolated capacity producer fixture",
            "deep_model": "mimo-v2.6-flash",
            "enabled": True,
            "api_key": "",
            "team_model_config": team_config,
        })

        def reject_secret_read(_self):
            pytest.fail("CONFIG/4 route construction must use public settings only")

        monkeypatch.setattr(LLMSettingsStore, "connection_settings", reject_secret_read)
        routes = _build_current_config4_team_role_routes(
            root, lease, observed_at="2026-10-09T16:00:00+00:00",
        )
        assert routes[0]["primary"]["requested_model_id"] == "mimo-v2.6-flash"
        assert routes[0]["fallbacks"][0]["requested_model_id"] == "mimo-v2.6-pro-ultraspeed"
        assert routes[0]["fallbacks"][0]["capacity"]["capacity_basis"]["kind"] == "CONSERVATIVE_UNKNOWN"
        assert all(route["concurrency_limit"] == 1 for role in routes for route in (role["primary"], *role["fallbacks"]))
        assert all("api_key" not in route for role in routes for route in (role["primary"], *role["fallbacks"]))
    finally:
        lease.close()


@pytest.mark.parametrize(
    ("provider_type", "protocol", "provider_id"),
    (
        ("anthropic", "anthropic-messages", "USER_CONFIGURED_ANTHROPIC"),
        ("google-gemini", "google-gemini-generate-content", "USER_CONFIGURED_GOOGLE_GEMINI"),
    ),
)
def test_bootstrap_native_role_producer_binds_exact_provider_without_decrypting(
    tmp_path, monkeypatch, provider_type, protocol, provider_id,
):
    from aq_next.paper_bootstrap import (
        BootstrapApplicationError,
        _assert_bindable_paper_model,
        _build_current_config4_team_role_routes,
    )
    from aq_next.paper_runtime_resources import _config4_routes_match_current_connection
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.configured_model import ConfiguredModelCapability
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.providers.settings import LLMSettingsStore

    root = tmp_path / "native-profile"
    lease = ProfileLease.acquire(root)
    model_id = f"{provider_type}-model"
    endpoint = "http://127.0.0.1:9971/v1" if provider_type == "anthropic" else "http://127.0.0.1:9972"
    connection = {
        "provider_type": provider_type,
        "base_url": endpoint,
        "protocol": protocol,
        "deployment": "USER_CONFIGURED_LOCAL",
        "api_key_ref": f"{provider_type}-credential-ref",
        "quick_model": model_id,
        "deep_model": model_id,
        "timeout": 10,
        "max_retries": 0,
        "max_output_tokens": 64,
        "max_input_bytes": 64_000,
        "enabled": True,
        "api_key": "",
    }
    try:
        store = LLMSettingsStore(root, profile_lease=lease)
        store.save(connection)
        _assert_bindable_paper_model(root, model_id, profile_lease=lease)
        with pytest.raises(BootstrapApplicationError) as unbound_model:
            _assert_bindable_paper_model(root, "not-the-saved-model", profile_lease=lease)
        assert unbound_model.value.code == "ACCOUNT_CONFIG_MODEL_NOT_CONFIGURED"

        def reject_secret_read(_self):
            pytest.fail("native CONFIG/4 route construction must remain public-settings only")

        monkeypatch.setattr(LLMSettingsStore, "connection_settings", reject_secret_read)
        routes = _build_current_config4_team_role_routes(
            root, lease, observed_at="2026-10-09T16:00:00+00:00",
        )
        assert [role["primary"]["provider_id"] for role in routes] == [provider_id] * 5
        assert [role["primary"]["protocol"] for role in routes] == [protocol] * 5
        assert all(
            role["primary"]["capacity"]["capacity_basis"]["kind"] == "CONSERVATIVE_UNKNOWN"
            for role in routes
        )

        capability = ConfiguredModelCapability(
            config=LLMProviderConfig(
                provider_type=provider_type,
                base_url=endpoint,
                quick_model=model_id,
                deep_model=model_id,
                protocol=protocol,
                deployment="USER_CONFIGURED_LOCAL",
                api_key_ref=f"{provider_type}-credential-ref",
                enabled=True,
                max_output_tokens=64,
                max_input_bytes=64_000,
            ),
            api_key="",
        )
        assert _config4_routes_match_current_connection(
            capability,
            {
                "model_provider_id": provider_id,
                "model_name": model_id,
                "team_role_routes": routes,
            },
            team_model_config=default_team_model_config(),
            team_model_config_saved=True,
        )
    finally:
        lease.close()
