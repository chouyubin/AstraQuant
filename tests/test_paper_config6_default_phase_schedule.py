from __future__ import annotations

import copy

import pytest

import aq_next.paper_account_config as config
from test_paper_account_config_v6_static import _minimal6


def _all_market_minimal() -> dict:
    minimal = _minimal6()
    symbols = minimal["symbols"]
    # A local DTO fixture for configuration-shape validation only.  It is not
    # a provider result, source-right grant, data capability, or replay source.
    minimal.update({
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "catalog_binding": {
            "schema": "AQN-SH-SZ-A-DIRECTORY/1",
            "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
            "market": "SH_SZ_A",
            "observed_at": "2026-10-02T00:00:00Z",
            "catalog_digest": "a" * 64,
            "symbols_digest": config._symbols_digest(symbols),
            "reported_total": len(symbols),
            "retrieved_count": len(symbols),
            "eligible_count": len(symbols),
        },
    })
    return minimal


def _derive(minimal: dict | None = None) -> dict:
    return config.derive_account_request(
        copy.deepcopy(minimal if minimal is not None else _all_market_minimal()),
        account_id="CONFIG6-PHASE-SCHEDULE-TEST",
        initial_cash="100000.00",
    )


def _restore(request: dict, minimal: dict, *, schedule: dict | None = None) -> dict:
    cadence = {
        key: request[key]
        for key in ("research_interval_minutes", "market_observation_interval_seconds")
        if key in request
    }
    team_fields = {
        key: minimal[key]
        for key in (
            "research_team_role_spec_version",
            "minute_bar_source_provider_contract_ids",
            "team_role_routes",
            "execution_bundle",
            "phase_execution_binding",
        )
    }
    return config.derive_request_from_ledger_bindings(
        policy_manifest=minimal["execution_bundle"]["policy_manifest"],
        calendar_id=request["calendar_id"],
        calendar_days=request["schedule"]["trading_days"],
        strategy_version=minimal["strategy_version"],
        model_name=minimal["model_name"],
        model_provider_id=minimal["model_provider_id"],
        schedule_overrides=_schedule_overrides(
            copy.deepcopy(schedule if schedule is not None else request["schedule"])
        ),
        universe_mode=minimal["universe_mode"],
        research_mode=minimal["research_mode"],
        catalog_binding=copy.deepcopy(minimal["catalog_binding"]),
        cadence_fields=cadence,
        team_configuration=team_fields,
        account_id="CONFIG6-PHASE-SCHEDULE-TEST",
    )


def _schedule_overrides(schedule: dict) -> dict:
    return {
        key: schedule[key]
        for key in config._DERIVATION_SCHEDULE_OVERRIDES
        if key in schedule
    }


def test_fresh_config6_uses_manifest_phase_wake_slots_and_exclusive_1530_boundary():
    original = _all_market_minimal()
    before = copy.deepcopy(original)
    request = _derive(original)
    schedule = request["schedule"]

    assert original == before
    assert request["research_interval_minutes"] == 15
    assert request["market_observation_interval_seconds"] == 60
    assert schedule["run_times"] == sorted(
        set(config._interval_run_times(15)) | {"09:15:00", "14:57:00", "15:05:00"}
    )
    assert schedule["window_start"] == "09:15:00"
    assert schedule["window_end"] == "15:30:00"
    assert schedule["freeze_time"] == "15:30:00"
    assert "15:30:00" not in schedule["run_times"]
    assert config._interval_run_times(15)[0] == "09:30:00"
    assert config._interval_run_times(15)[-1] == "14:45:00"
    assert config.validate_phase_execution_binding(
        request["phase_execution_binding"],
        policy_manifest=request["execution_bundle"]["policy_manifest"],
        policy_digest=request["policy_digest"],
        selected_source_ids=request["minute_bar_source_provider_contract_ids"],
    )["phase_id"] == "CONTINUOUS"


def test_explicit_schedule_run_times_and_bounds_remain_authoritative():
    minimal = _all_market_minimal()
    minimal["schedule"] = {
        "run_times": ["10:00:00"],
        "window_start": "09:30:00",
        "window_end": "15:00:00",
        "freeze_time": "15:00:00",
    }
    request = _derive(minimal)
    assert request["schedule"]["run_times"] == ["10:00:00"]
    assert request["schedule"]["window_start"] == "09:30:00"
    assert request["schedule"]["window_end"] == "15:00:00"
    assert request["schedule"]["freeze_time"] == "15:00:00"
    assert "research_interval_minutes" not in request


def test_explicit_window_filters_only_phase_wake_slots_outside_its_bounds():
    minimal = _all_market_minimal()
    minimal["schedule"] = {"window_end": "15:00:00", "freeze_time": "15:00:00"}
    schedule = _derive(minimal)["schedule"]
    assert schedule["window_start"] == "09:15:00"
    assert schedule["window_end"] == "15:00:00"
    assert schedule["freeze_time"] == "15:00:00"
    assert "09:15:00" in schedule["run_times"]
    assert "14:57:00" in schedule["run_times"]
    assert "15:05:00" not in schedule["run_times"]
    assert "15:30:00" not in schedule["run_times"]


def test_malformed_explicit_bound_fails_through_schedule_validation_not_comparison():
    minimal = _all_market_minimal()
    minimal["schedule"] = {"window_start": None}
    with pytest.raises(config.PaperAccountConfigError) as failure:
        _derive(minimal)
    assert failure.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"


def test_ledger_restore_preserves_legacy_cadence_without_adding_phase_slots():
    minimal = _all_market_minimal()
    # Model an older cadence-derived configuration by deriving its concrete
    # schedule before phase-aware CONFIG/6 defaults exist.
    legacy = config.derive_account_request(
        {
            **minimal,
            "research_interval_minutes": 15,
            "market_observation_interval_seconds": 60,
            "schedule": {
                "window_start": "09:30:00",
                "window_end": "15:00:00",
                "freeze_time": "15:00:00",
            },
        },
        account_id="CONFIG6-PHASE-SCHEDULE-TEST",
        initial_cash="100000.00",
        _apply_cadence_defaults=False,
    )
    old_schedule = legacy["schedule"]
    # The restoration helper must reproduce an older persisted schedule exactly
    # and must not infer phase wakeups merely from the manifest's capabilities.
    restored = _restore(legacy, minimal, schedule=old_schedule)
    assert restored["schedule"] == legacy["schedule"]
    assert restored["schedule"]["run_times"] == list(config._interval_run_times(15))
    assert restored["schedule"]["window_start"] == "09:30:00"
    assert restored["schedule"]["window_end"] == "15:00:00"
    assert "09:15:00" not in restored["schedule"]["run_times"]
    assert "14:57:00" not in restored["schedule"]["run_times"]
    assert "15:05:00" not in restored["schedule"]["run_times"]


def test_ledger_restore_reproduces_new_phase_aware_cadence_exactly():
    minimal = _all_market_minimal()
    fresh = _derive(minimal)
    restored = _restore(fresh, minimal)
    assert restored["schedule"] == fresh["schedule"]
    assert restored["policy_digest"] == fresh["policy_digest"]
    assert restored["calendar_digest"] == fresh["calendar_digest"]


def test_ledger_restore_rejects_near_match_phase_cadence_schedule():
    minimal = _all_market_minimal()
    fresh = _derive(minimal)
    tampered = copy.deepcopy(fresh["schedule"])
    tampered["run_times"].remove("09:15:00")
    with pytest.raises(config.PaperAccountConfigError) as failure:
        _restore(fresh, minimal, schedule=tampered)
    assert failure.value.code == "ACCOUNT_CONFIG_CADENCE_CONFLICT"


def test_direct_explicit_cadence_plus_phase_schedule_remains_a_conflict():
    minimal = _all_market_minimal()
    minimal.update({
        "research_interval_minutes": 15,
        "market_observation_interval_seconds": 60,
        "schedule": {
            "run_times": sorted(
                set(config._interval_run_times(15)) | {"09:15:00", "14:57:00", "15:05:00"}
            ),
        },
    })
    with pytest.raises(config.PaperAccountConfigError) as failure:
        _derive(minimal)
    assert failure.value.code == "ACCOUNT_CONFIG_CADENCE_CONFLICT"
