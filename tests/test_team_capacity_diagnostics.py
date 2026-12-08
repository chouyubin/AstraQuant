"""Configuration-only capacity diagnostics; no provider/model calls or authority."""
from copy import deepcopy
from dataclasses import asdict
import json
from types import SimpleNamespace, MappingProxyType
from aq_next.research import team_capacity
from aq_next.research.team_capacity import build_team_capacity_diagnostics
from aq_next.providers.team_model_config import default_team_model_config
from test_team_capacity_catalog import _global_config
from test_model_credential_binding_q6 import _setup


def test_official_limits_are_display_metadata_not_role_qualification():
    config = _global_config(api_key="DO-NOT-EXPOSE", api_key_ref="PRIVATE-REFERENCE")
    team = default_team_model_config()
    before = deepcopy((config, team))
    report = build_team_capacity_diagnostics(config, team)
    assert len(report["rows"]) == 5
    assert report["scope"] == "CONFIGURATION_ONLY" and report["runtime_qualification"] == "NOT_CHECKED"
    for row in report["rows"]:
        assert row["metadata_status"] == "OFFICIAL_LIMITS_RECORDED"
        assert row["context_tokens"] == 1048576
        assert row["counter_status"] == "NOT_QUALIFIED"
        assert row["full_team_readiness"] == "NOT_ESTABLISHED"
        assert row["missing_evidence"] == ["AUDITED_TOKENIZER_TEMPLATE", "EXACT_WIRE_TOKEN_COUNTER", "CURRENT_ACCOUNT_ROUTE_OWNER_ISSUANCE"]
    text = json.dumps(report)
    assert all(value not in text for value in ("DO-NOT-EXPOSE", "PRIVATE-REFERENCE", "api.xiaomimimo.com"))
    assert (config, team) == before


def test_model_change_discards_inherited_manual_capacity_and_keeps_fallback_separate():
    config = _global_config(
        quick_model="manual-model", capacity_context_tokens=10000,
        capacity_context_source="MANUAL_DECLARED", capacity_context_source_ref="PRIVATE-SOURCE",
        capacity_context_observed_at="2026-10-31T00:00:00+00:00", capacity_context_model_id="manual-model",
    )
    team = default_team_model_config()
    team["roles"][0]["override"] = {"model_id": "other-model"}
    team["roles"][0]["fallbacks"] = [{
        "provider_type": "openai-compatible", "base_url": config["base_url"],
        "protocol": config["protocol"], "deployment": config["deployment"],
        "credential_ref": config["api_key_ref"], "model_id": "fallback-model",
    }]
    report = build_team_capacity_diagnostics(config, team)
    first, fallback, unchanged = report["rows"][:3]
    assert first["context_tokens"] is fallback["context_tokens"] is None
    assert first["metadata_status"] == fallback["metadata_status"] == "UNKNOWN"
    assert fallback["route_kind"] == "FALLBACK" and fallback["route_index"] == 1
    assert unchanged["context_tokens"] == 10000 and unchanged["metadata_status"] == "MANUAL_DECLARED"
    assert "PRIVATE-SOURCE" not in json.dumps(report)


def test_invalid_saved_configuration_never_diagnoses_default_routes():
    report = build_team_capacity_diagnostics(_global_config(), default_team_model_config(), configuration_valid=False)
    assert len(report["rows"]) == 5
    assert all(row["metadata_status"] == "INVALID_CONFIGURATION" and row["context_tokens"] is None for row in report["rows"])
    assert all(row["next_actions"] == ["REVIEW_ROLE_CONFIGURATION"] for row in report["rows"])


def test_catalog_registration_never_calls_counter_or_proves_current_owner(monkeypatch):
    def forbidden(*args):
        raise AssertionError("configuration read must not run a counter or revalidate owner")
    source = SimpleNamespace(
        provider_id="USER_CONFIGURED_OPENAI_COMPATIBLE", requested_model_id="mimo-v2.6-pro",
        protocol="openai-chat-completions", endpoint_identity="https://api.xiaomimimo.com/v1",
        deployment="USER_CONFIGURED_REMOTE", counter=forbidden, revalidate=forbidden,
    )
    monkeypatch.setattr(team_capacity, "_AUDITED_CAPACITY_SOURCES", MappingProxyType({("controlled",): source}))
    report = build_team_capacity_diagnostics(_global_config(), default_team_model_config())
    assert all(row["counter_status"] == "NOT_CHECKED" and row["full_team_readiness"] == "NOT_ESTABLISHED" for row in report["rows"])
    assert all(row["missing_evidence"] == ["CURRENT_ACCOUNT_ROUTE_OWNER_ISSUANCE"] for row in report["rows"])


def test_original_public_settings_response_contains_safe_diagnostics(tmp_path, monkeypatch):
    profile, lease, config, settings, client, _, calls = _setup(tmp_path, monkeypatch)
    try:
        result = settings.public_config()
        report = result["capacity_diagnostics"]
        assert len(report["rows"]) == 5 and report["runtime_qualification"] == "NOT_CHECKED"
        assert all(row["context_tokens"] is None for row in report["rows"])
        assert "CONTROLLED-KEY-A" not in json.dumps(result)
        assert "Q6_CONTROLLED_KEY_REF" not in json.dumps(report)
        assert result["api_key_set"] is True
        assert calls == [] and client.budget_status()["used_calls"] == 0
    finally:
        lease.close()
