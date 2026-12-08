from __future__ import annotations

from dataclasses import asdict
import pytest

from aq_next.paper_account_config import (
    CONFIG6_CONFIGURE_REQUEST_SCHEMA,
    CONFIG6_DERIVATION_REQUEST_SCHEMA,
    PaperAccountConfigError,
    config6_blockers_in_contract_order,
    validate_config6_configure_request,
    validate_config6_derivation_request,
)
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)


def _choices(**overrides):
    return {
        "model_name": "saved-model",
        "max_cash_fraction": "0.20",
        "max_position_lots": 1,
        "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
        "closeout_choice": "AFTER_WINDOW_PLUS_2_MINUTES",
        **overrides,
    }


def _derive_request(command_key="config6-derive-1", choices=None):
    return {
        "schema": CONFIG6_DERIVATION_REQUEST_SCHEMA,
        "command_key": command_key,
        "choices": _choices() if choices is None else choices,
    }


def _configure_request(command_key="config6-confirm-1", reference=None):
    return {
        "schema": CONFIG6_CONFIGURE_REQUEST_SCHEMA,
        "command_key": command_key,
        "derivation_ref": "A" * 43 if reference is None else reference,
    }


def _initialized_workbench(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True, exist_ok=True)
    lease = isolated_profile_lease_factory(profile)
    application = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(application)
    initialized = workbench.execute("initialize_account", {
        "command_key": "initialize-config6-test",
        "initial_cash": "100000.00",
    })
    assert initialized["status"] == "INITIALIZED"
    return profile, application, workbench


def test_exact_config6_dtos_normalize_choices_and_reject_extra_fields():
    request = validate_config6_derivation_request(_derive_request())
    assert request["choices"] == _choices()
    assert request["command_key"] == "config6-derive-1"

    configure = validate_config6_configure_request(_configure_request())
    assert configure["derivation_ref"] == "A" * 43

    with pytest.raises(PaperAccountConfigError) as invalid_derive:
        validate_config6_derivation_request({
            **_derive_request(), "account_id": "client-owned",
        })
    assert invalid_derive.value.code == "ACCOUNT_CONFIG_DERIVATION_REQUEST_INVALID"

    with pytest.raises(PaperAccountConfigError) as invalid_confirm:
        validate_config6_configure_request({
            **_configure_request(), "configuration": {},
        })
    assert invalid_confirm.value.code == "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID"


def test_blockers_are_deduplicated_in_contract_owner_order():
    blockers = config6_blockers_in_contract_order([
        {"owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY"},
        {"owner": "TEAM_CAPACITY", "code": "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"},
        {"owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY"},
        {"owner": "PHASE_SOURCE", "code": "PHASE_PROVIDER_NOT_READY"},
    ])
    assert blockers == [
        {"owner": "PHASE_SOURCE", "code": "PHASE_PROVIDER_NOT_READY"},
        {"owner": "TEAM_CAPACITY", "code": "PAPER_TEAM_CAPACITY_AUTHORITY_NOT_QUALIFIED"},
        {"owner": "MODEL_GRANT", "code": "PAPER_MODEL_GRANT_NOT_READY"},
    ]


def test_first_flow_is_not_ready_without_saved_model_route_and_replays_without_writes(
    tmp_path, isolated_profile_lease_factory,
):
    profile, _application, workbench = _initialized_workbench(
        tmp_path, isolated_profile_lease_factory,
    )
    budget_path = profile / "model-budget.sqlite3"
    config_path = profile / "paper-account-config.json"
    before = {
        "budget_exists": budget_path.exists(),
        "config_exists": config_path.exists(),
    }

    first = workbench.execute(
        "derive_config6_account_configuration", _derive_request(),
    )
    replay = workbench.execute(
        "derive_config6_account_configuration", _derive_request(),
    )
    assert first == replay
    assert first == {
        "schema": "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2",
        "status": "NOT_READY",
        "command_key": "config6-derive-1",
        "blockers": [{
            "owner": "MODEL_ROUTE",
            "code": "ACCOUNT_CONFIG_MODEL_ROUTE_NOT_READY",
        }],
    }

    conflict = workbench.execute(
        "derive_config6_account_configuration",
        _derive_request(choices=_choices(max_position_lots=2)),
    )
    assert conflict == {
        "schema": "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2",
        "status": "REJECTED",
        "command_key": "config6-derive-1",
        "code": "ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT",
    }
    assert {
        "budget_exists": budget_path.exists(),
        "config_exists": config_path.exists(),
    } == before


def test_config6_confirm_rejects_unissued_reference_and_malformed_dto_is_versioned(
    tmp_path, isolated_profile_lease_factory,
):
    _profile, _application, workbench = _initialized_workbench(
        tmp_path, isolated_profile_lease_factory,
    )
    invalid = workbench.execute("configure_account", {
        **_configure_request(), "unexpected": True,
    })
    assert invalid == {
        "schema": "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1",
        "status": "REJECTED",
        "command_key": "config6-confirm-1",
        "code": "ACCOUNT_CONFIG_CONFIGURE_REQUEST_INVALID",
    }

    unknown = workbench.execute("configure_account", _configure_request())
    assert unknown == {
        "schema": "AQN-PAPER-CONFIG6-CONFIGURE-RESULT/1",
        "status": "REJECTED",
        "command_key": "config6-confirm-1",
        "code": "ACCOUNT_CONFIG_DERIVATION_REF_INVALID",
    }


def test_expired_operation_key_cannot_be_reused(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.paper_bootstrap as bootstrap_module

    _profile, _application, workbench = _initialized_workbench(
        tmp_path, isolated_profile_lease_factory,
    )
    clock = {"now": 10.0}
    monkeypatch.setattr(bootstrap_module, "monotonic", lambda: clock["now"])
    first = workbench.execute(
        "derive_config6_account_configuration", _derive_request("config6-expiring-key"),
    )
    assert first["status"] == "NOT_READY"

    clock["now"] += 300.001
    expired_reuse = workbench.execute(
        "derive_config6_account_configuration", _derive_request("config6-expiring-key"),
    )
    assert expired_reuse == {
        "schema": "AQN-PAPER-CONFIG6-DERIVATION-RESULT/2",
        "status": "REJECTED",
        "command_key": "config6-expiring-key",
        "code": "ACCOUNT_CONFIG_DERIVATION_COMMAND_KEY_CONFLICT",
    }


def test_config6_action_is_distinct_and_workbench_retains_exact_saved_route_owner(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    import aq_next.providers.secret_store as secret_store
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.providers.team_model_config import default_team_model_config

    # The profile and key are disposable CONTROLLED fixture data; no external
    # endpoint is contacted by this save or owner observation.
    monkeypatch.setattr(secret_store, "_crypt", lambda raw, *, decrypt: raw)
    _profile, application, workbench = _initialized_workbench(
        tmp_path, isolated_profile_lease_factory,
    )
    configuration = asdict(LLMProviderConfig(
        provider_type="openai-compatible",
        base_url="https://api.example.invalid/v1",
        quick_model="controlled-quick-model",
        deep_model="controlled-deep-model",
        timeout=2.0,
        max_retries=0,
        protocol="openai-chat-completions",
        deployment="USER_CONFIGURED_REMOTE",
        api_key_ref="CONTROLLED_MODEL_KEY_REF",
        max_output_tokens=32,
        max_input_bytes=4096,
        enabled=True,
    ))
    saved = workbench.execute("save_model_settings", {
        "command_key": "save-config6-route",
        "config": {
            **configuration,
            "team_model_config": default_team_model_config(),
            "api_key": "CONTROLLED-TEST-KEY-ONLY",
        },
    })
    assert saved["status"] == "SAVED"
    retained = application._config6_model_route_store
    assert retained is not None
    projection = retained.public_model_route_projection()
    assert projection["state"] == "READY"
    assert "CONTROLLED-TEST-KEY-ONLY" not in str(projection)

    with pytest.raises(BootstrapApplicationError) as legacy:
        workbench.execute("derive_account_configuration", _derive_request())
    assert legacy.value.code == "ACCOUNT_CONFIGURATION_REQUEST_INVALID"
    result = workbench.execute(
        "derive_config6_account_configuration", _derive_request("config6-route-owner"),
    )
    assert result["status"] == "NOT_READY"
    assert application._config6_model_route_store is retained


