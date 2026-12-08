"""Pure CONFIG/7 executable-preset derivation; no save, grant, host or UAT."""
from __future__ import annotations

import copy
import hashlib

import pytest

import aq_next.paper_account_config as account_config
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.execution.paper_default_policy import (
    paper_default_daily_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from aq_next.paper_profile import calendar_binding_digest, policy_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.research.team_binding import MODEL_ROLE_IDS, ROLE_SPEC_VERSION


ACCOUNT_ID = "CONTROLLED-CONFIG7-ACCOUNT"
INITIAL_CASH = "100000.00"
MINUTE_FIELDS = {
    "minute_bar_source_provider_contract_ids",
    "execution_bundle",
    "phase_execution_binding",
}
BOOKKEEPING_FIELDS = {"command_key", "digest"}


def _route(model: str = "quick-model") -> dict:
    # Exact controlled route shape of the original CONFIG/4 fixture; built
    # inline because that fixture module imports integration-only hosts.
    return {
        "provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "public_connection_digest": "1" * 64,
        "endpoint_identity": "https://models.example.invalid/v1",
        "protocol": "openai-chat-completions",
        "deployment": "USER_CONFIGURED_REMOTE",
        "credential_ref": "CONTROLLED_KEY_REF",
        "requested_model_id": model,
        "request_options": {},
        "capacity": {
            "context_tokens": 4096,
            "output_tokens": 128,
            "max_input_bytes": 8192,
            "max_response_bytes": 4096,
            "capacity_basis": {
                "kind": "CONSERVATIVE_UNKNOWN",
                "source_ref": "controlled-test-only",
                "observed_at": "2026-10-04T00:00:00+00:00",
            },
            "token_count_method": {
                "method_id": "controlled-unknown",
                "source_ref": "controlled-test-only",
            },
        },
        "timeout_seconds": 5,
        "concurrency_limit": 1,
    }


def _routes() -> list[dict]:
    return [
        {"role_id": role, "primary": _route(), "fallbacks": []}
        for role in MODEL_ROLE_IDS
    ]


def _strict_daily_request() -> dict:
    # Pure reconstruction of the controlled CONFIG/7 request fixture through
    # the original codecs only; no integration worker module is imported.
    days = ("2026-11-03", "2026-11-04", "2026-11-05")
    policy = paper_default_daily_policy_from_config(
        policy_id="CONTROLLED-CONFIG7-DAILY",
        known_at="2026-11-03T00:00:00+08:00",
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=2,
        max_cash_fraction="0.20",
        minimum_listing_calendar_months=12,
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    schedule = ScheduleManifest(
        schedule_id="CONTROLLED-DAILY-RESEARCH",
        version=1,
        calendar_id="CONTROLLED-CALENDAR",
        trading_days=days,
        run_times=("16:00:00",),
        window_start="15:05:00",
        window_end="17:00:00",
        freeze_time="17:00:00",
    ).body()
    return {
        "strategy_version": "controlled-strategy",
        "policy_id": policy.policy_id,
        "policy_digest": policy_binding_digest(policy.manifest()),
        "calendar_id": schedule["calendar_id"],
        "calendar_digest": calendar_binding_digest(schedule["calendar_id"], days),
        "schedule_id": schedule["schedule_id"],
        "schedule_version": 1,
        "schedule": schedule,
        "symbols": ["600000.SH"],
        "model_grant_version": 1,
        "model_grant_id": "paper-model-grant-" + hashlib.sha256(
            ACCOUNT_ID.encode()
        ).hexdigest()[:24],
        "model_account_id": ACCOUNT_ID,
        "model_name": "quick-model",
        "model_provider_id": "USER_CONFIGURED_OPENAI_COMPATIBLE",
        "data_binding_id": "EFINANCE-DAILY-CONTROLLED",
        "clock_binding_id": "system-clock",
        "research_team_role_spec_version": ROLE_SPEC_VERSION,
        "team_role_routes": _routes(),
        "daily_bar_source_provider_contract_ids": [EFINANCE_PROVIDER_ID],
        "daily_execution_bundle": build_daily_execution_bundle(policy),
        "max_position_lots": 2,
        "max_cash_fraction": "0.20",
        "minimum_listing_calendar_months": 12,
    }


def _daily_body(command_key: str = "daily-preset-test-base"):
    normalized = account_config._normalize_request(
        _strict_daily_request(),
        account_id=ACCOUNT_ID,
        initial_cash=INITIAL_CASH,
    )
    return account_config._build_body(command_key=command_key, request=normalized)


def _derive(base, changes, command_key: str = "daily-preset-test-edit"):
    return account_config.derive_executable_preset_configuration(
        base, changes, command_key=command_key,
    )


def test_daily_preset_risk_edit_rebuilds_daily_bundle_and_validates_binding():
    base = _daily_body()
    before = copy.deepcopy(base)

    derived = _derive(
        base,
        {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
    )

    assert base == before
    assert derived["schema"] == account_config.SCHEMA_V7
    assert account_config._parse_body(account_config._canonical(derived).encode()) == derived
    assert not MINUTE_FIELDS & set(derived)
    assert derived["daily_bar_source_provider_contract_ids"] == (
        base["daily_bar_source_provider_contract_ids"]
    )
    assert derived["policy_id"] != base["policy_id"]
    assert derived["policy_digest"] != base["policy_digest"]

    base_manifest = base["daily_execution_bundle"]["policy_manifest"]
    manifest = derived["daily_execution_bundle"]["policy_manifest"]
    assert manifest["implementation"] == "paper-default-policy/10"
    assert account_config._preset_policy_risk_terms(manifest) == (3, "0.25", 12)
    # Daily source ids, participation, fees, capacity and timing contracts are
    # not risk-envelope fields and must survive the rebuild byte for byte.
    assert manifest["daily_open_simulation"] == base_manifest["daily_open_simulation"]
    assert manifest["execution_timing"] == base_manifest["execution_timing"]
    assert manifest["fee_profiles"] == base_manifest["fee_profiles"]
    assert manifest["quantity_contract"] == base_manifest["quantity_contract"]
    assert manifest["partial_fill"] == base_manifest["partial_fill"]
    assert account_config._preset_policy_nonrisk_projection(
        base_manifest,
    ) == account_config._preset_policy_nonrisk_projection(manifest)

    target_policy = paper_default_policy_from_manifest(manifest)
    assert target_policy.policy_id == derived["policy_id"]
    assert policy_binding_digest(target_policy.manifest()) == derived["policy_digest"]
    result = account_config.validate_executable_preset_policy_binding(base, derived)
    assert result["risk_changed"] is True
    assert result["base_policy_id"] == base["policy_id"]
    assert result["target_policy_digest"] == derived["policy_digest"]


def test_daily_preset_risk_equivalent_and_empty_edits_preserve_identity():
    base = _daily_body()

    same_risk = _derive(
        base,
        {"risk_envelope": {"max_position_lots": 2, "max_cash_fraction": "0.2000"}},
        command_key="daily-preset-test-same-risk",
    )
    untouched = _derive(base, {}, command_key="daily-preset-test-untouched")

    for derived in (same_risk, untouched):
        assert derived["policy_id"] == base["policy_id"]
        assert derived["policy_digest"] == base["policy_digest"]
        assert derived["daily_execution_bundle"] == base["daily_execution_bundle"]
        assert {
            key: value for key, value in derived.items()
            if key not in BOOKKEEPING_FIELDS
        } == {
            key: value for key, value in base.items()
            if key not in BOOKKEEPING_FIELDS
        }
        result = account_config.validate_executable_preset_policy_binding(base, derived)
        assert result["risk_changed"] is False


def test_daily_preset_risk_edit_preserves_daily_schedule_and_calendar():
    base = _daily_body()

    derived = _derive(base, {"risk_envelope": {"max_position_lots": 4}})

    assert derived["schedule"] == base["schedule"]
    assert derived["schedule_version"] == base["schedule_version"]
    assert derived["schedule_id"] == base["schedule_id"]
    assert derived["schedule"]["run_times"] == ["16:00:00"]
    assert derived["schedule"]["window_start"] == "15:05:00"
    assert derived["schedule"]["window_end"] == "17:00:00"
    assert derived["schedule"]["freeze_time"] == "17:00:00"
    assert derived["calendar_id"] == base["calendar_id"]
    assert derived["calendar_digest"] == base["calendar_digest"]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("research_interval_minutes", 15),
        ("market_observation_interval_seconds", 60),
    ],
)
def test_daily_preset_refuses_minute_cadence_edit(field, value):
    base = _daily_body()
    before = copy.deepcopy(base)

    with pytest.raises(account_config.PaperAccountConfigError) as excinfo:
        _derive(base, {field: value}, command_key="daily-preset-test-cadence")

    assert excinfo.value.code == "PAPER_PRESET_DAILY_CADENCE_CHANGE_REFUSED"
    assert field in str(excinfo.value)
    assert base == before


def test_daily_preset_binding_refuses_missing_mixed_and_mutated_bundles():
    base = _daily_body()
    derived = _derive(base, {"risk_envelope": {"max_position_lots": 3}})

    missing = {key: value for key, value in derived.items() if key != "daily_execution_bundle"}
    with pytest.raises(account_config.PaperAccountConfigError) as excinfo:
        account_config.validate_executable_preset_policy_binding(base, missing)
    assert excinfo.value.code == "PAPER_PRESET_POLICY_BINDING_INVALID"

    mixed = dict(derived)
    mixed["execution_bundle"] = copy.deepcopy(base["daily_execution_bundle"])
    with pytest.raises(account_config.PaperAccountConfigError) as excinfo:
        account_config.validate_executable_preset_policy_binding(base, mixed)
    assert excinfo.value.code == "PAPER_PRESET_POLICY_BINDING_INVALID"

    mixed_base = dict(base)
    mixed_base["execution_bundle"] = copy.deepcopy(base["daily_execution_bundle"])
    with pytest.raises(account_config.PaperAccountConfigError) as excinfo:
        account_config.validate_executable_preset_policy_binding(mixed_base, derived)
    assert excinfo.value.code == "PAPER_PRESET_POLICY_BINDING_INVALID"

    def _mutate_source(manifest):
        manifest["daily_open_simulation"]["source_provider_contract_ids"] = [
            "CONTROLLED-OTHER",
        ]

    def _mutate_fees(manifest):
        manifest["fee_profiles"] = manifest["fee_profiles"][:-1]

    def _mutate_capacity(manifest):
        manifest["partial_fill"]["participation_rate"] = "0.90"

    def _mutate_timing(manifest):
        manifest["execution_timing"]["policy_id"] = "OTHER-TIMING"

    for name, mutate in (
        ("source", _mutate_source),
        ("fees", _mutate_fees),
        ("capacity", _mutate_capacity),
        ("timing", _mutate_timing),
    ):
        mutated = copy.deepcopy(derived)
        manifest = mutated["daily_execution_bundle"]["policy_manifest"]
        mutate(manifest)
        # An attacker who recomputes the target digest still cannot move any
        # non-risk contract through the preset policy rebind.
        mutated["policy_digest"] = account_config.policy_binding_digest(manifest)
        with pytest.raises(account_config.PaperAccountConfigError) as excinfo:
            account_config.validate_executable_preset_policy_binding(base, mutated)
        assert excinfo.value.code == "PAPER_PRESET_POLICY_NONRISK_CHANGE_REFUSED", name


def test_daily_preset_scope_edit_keeps_daily_bundle_schedule_and_identity():
    base = _daily_body()

    derived = _derive(
        base,
        {"exclude_symbols": ["000001.SZ"], "research_universe_max": 8},
        command_key="daily-preset-test-scope",
    )

    assert derived["exclude_symbols"] == ["000001.SZ"]
    assert derived["research_universe_max"] == 8
    assert derived["daily_execution_bundle"] == base["daily_execution_bundle"]
    assert derived["policy_id"] == base["policy_id"]
    assert derived["policy_digest"] == base["policy_digest"]
    assert derived["schedule"] == base["schedule"]
    assert derived["schedule_version"] == base["schedule_version"]
    assert not MINUTE_FIELDS & set(derived)
    assert account_config._parse_body(account_config._canonical(derived).encode()) == derived