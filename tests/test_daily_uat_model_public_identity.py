"""Controlled public metadata only; no model, credential or profile access."""

from copy import deepcopy

import pytest

from aq_next.providers.team_model_config import (
    default_team_model_config, resolve_team_model_routes, route_binding_identity,
)
from test_paper_user_uat import _DRIVER, _resume_fixture


def _daily_public_case(tmp_path, *, remote=False):
    symbols, evidence, before, _ = _resume_fixture(tmp_path / "unused-controlled-profile")
    configuration = before["account_configuration"]["configuration"]
    configuration["schema"] = "AQN-PAPER-ACCOUNT-CONFIG/7"
    configuration["model_provider_id"] = "USER_CONFIGURED_OPENAI_COMPATIBLE"
    configuration["model_name"] = evidence["model_name"] = "controlled-model"
    model = {
        "enabled": True, "api_key_set": False, "provider_type": "openai-compatible",
        "protocol": "openai-chat-completions", "api_key_ref": "primary",
        "deployment": "USER_CONFIGURED_REMOTE" if remote else "USER_CONFIGURED_LOCAL",
        "base_url": "https://api.example.invalid/v1" if remote else "http://127.0.0.1:1234/v1",
        "quick_model": "controlled-model", "deep_model": "controlled-model",
        "team_model_config": default_team_model_config(), "team_model_config_saved": False,
    }
    configuration["team_role_routes"] = [
        {"role_id": role["role_id"], "primary": route_binding_identity(role["primary"]),
         "fallbacks": [route_binding_identity(route) for route in role["fallbacks"]]}
        for role in resolve_team_model_routes(model, model["team_model_config"])
    ]
    before["model_settings"] = model
    return symbols, evidence, before


def test_daily_public_model_identity_accepts_local_without_key_without_mutation(tmp_path):
    symbols, evidence, before = _daily_public_case(tmp_path)
    untouched = deepcopy((evidence, before))
    identity = _DRIVER._resume_preflight(before, evidence, symbols)
    assert identity["model_provider_id"] == "USER_CONFIGURED_OPENAI_COMPATIBLE"
    assert identity["model_name"] == "controlled-model"
    assert before["model_settings"]["api_key_set"] is False
    assert (evidence, before) == untouched
    assert "resume_identity" not in evidence


@pytest.mark.parametrize("change", ["remote_missing_key", "different_role"])
def test_daily_public_model_identity_keeps_current_binding_refusals(tmp_path, change):
    symbols, evidence, before = _daily_public_case(tmp_path, remote=change == "remote_missing_key")
    if change == "different_role":
        before["account_configuration"]["configuration"]["team_role_routes"][0]["primary"]["requested_model_id"] = "foreign-model"
    untouched = deepcopy((evidence, before))
    with pytest.raises(RuntimeError, match="^UAT_RESUME_MODEL_BINDING_NOT_READY$"):
        _DRIVER._resume_preflight(before, evidence, symbols)
    assert (evidence, before) == untouched
