"""Pure CONFIG/7 daily derivation checks; no save, grant, source or UAT."""
from copy import deepcopy

import pytest

import aq_next.paper_account_config as cfg
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_daily_execution_bundle import build_daily_execution_bundle
from test_daily_account_config import request as strict_daily_request


ACCOUNT_ID = "CONTROLLED-CONFIG7-ACCOUNT"
INITIAL_CASH = "100000.00"
V7_FIELDS = {
    "research_team_role_spec_version",
    "team_role_routes",
    "daily_bar_source_provider_contract_ids",
    "daily_execution_bundle",
}
MINUTE_FIELDS = {
    "minute_bar_source_provider_contract_ids",
    "execution_bundle",
    "phase_execution_binding",
}


def _selection(*, include_risk=True, listing_months=None):
    full = strict_daily_request(ACCOUNT_ID)
    schedule = deepcopy(full["schedule"])
    selection = {
        "symbols": list(full["symbols"]),
        "strategy_version": full["strategy_version"],
        "model_name": full["model_name"],
        "model_provider_id": full["model_provider_id"],
        "schedule": schedule,
        "research_team_role_spec_version": full["research_team_role_spec_version"],
        "team_role_routes": deepcopy(full["team_role_routes"]),
        "daily_bar_source_provider_contract_ids": list(
            full["daily_bar_source_provider_contract_ids"]
        ),
        "daily_execution_bundle": deepcopy(full["daily_execution_bundle"]),
    }
    if include_risk:
        selection.update({
            "max_position_lots": full["max_position_lots"],
            "max_cash_fraction": full["max_cash_fraction"],
            "minimum_listing_calendar_months": (
                full["minimum_listing_calendar_months"]
                if listing_months is None else listing_months
            ),
        })
    elif listing_months is not None:
        selection["minimum_listing_calendar_months"] = listing_months
    return selection


def _bundle_with_listing_months(months):
    full = strict_daily_request(ACCOUNT_ID)
    manifest = full["daily_execution_bundle"]["policy_manifest"]
    policy = paper_default_daily_policy_from_config(
        policy_id=full["policy_id"],
        known_at=manifest["known_at"],
        instruments=tuple(full["symbols"]),
        max_order_quantity=1000,
        max_position_lots=2,
        max_cash_fraction="0.20",
        minimum_listing_calendar_months=months,
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    return build_daily_execution_bundle(policy)


def test_explicit_daily_selection_derives_complete_v7_and_round_trips():
    full = strict_daily_request(ACCOUNT_ID)
    selection = _selection()
    original = deepcopy(selection)

    derived = cfg.derive_account_request(
        selection, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
    )

    assert selection == original
    assert V7_FIELDS <= derived.keys()
    assert not MINUTE_FIELDS & derived.keys()
    assert not {"schema", "status", "command_key"} & derived.keys()
    assert derived["policy_id"] == full["policy_id"]
    assert derived["policy_digest"] == full["policy_digest"]
    assert derived["calendar_id"] == full["calendar_id"]
    assert derived["calendar_digest"] == full["calendar_digest"]
    assert derived["schedule"] == full["schedule"]
    assert derived["daily_execution_bundle"] == full["daily_execution_bundle"]
    assert derived["daily_bar_source_provider_contract_ids"] == (
        full["daily_bar_source_provider_contract_ids"]
    )
    assert derived["team_role_routes"] == full["team_role_routes"]
    assert derived["minimum_listing_calendar_months"] == 12

    normalized = cfg._normalize_request(
        derived, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
    )
    body = cfg._build_body(command_key="derived-daily-control", request=normalized)
    assert body["schema"] == cfg.SCHEMA_V7
    assert cfg._parse_body(cfg._canonical(body).encode("utf-8")) == body
    assert not MINUTE_FIELDS & body.keys()


@pytest.mark.parametrize("change", ["missing_schedule", "partial_schedule"])
def test_daily_derivation_refuses_absent_or_partial_explicit_schedule(change):
    selection = _selection()
    if change == "missing_schedule":
        selection.pop("schedule")
    else:
        selection["schedule"].pop("freeze_time")

    with pytest.raises(cfg.PaperAccountConfigError) as excinfo:
        cfg.derive_account_request(
            selection, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
        )

    assert excinfo.value.code == "ACCOUNT_CONFIG_DERIVATION_FIELD_INVALID"
    assert "schedule" in str(excinfo.value)


@pytest.mark.parametrize("change", ["mixed_minute", "incomplete_daily"])
def test_daily_derivation_refuses_minute_mix_or_incomplete_v7(change):
    selection = _selection()
    if change == "mixed_minute":
        selection["execution_bundle"] = {}
    else:
        selection.pop("daily_execution_bundle")

    with pytest.raises(cfg.PaperAccountConfigError) as excinfo:
        cfg.derive_account_request(
            selection, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
        )

    assert excinfo.value.code == "ACCOUNT_CONFIG_V7_FIELDS_INVALID"


@pytest.mark.parametrize("change", ["risk_mismatch", "source_mismatch"])
def test_daily_derivation_rejects_policy_risk_or_source_disagreement(change):
    selection = _selection()
    if change == "risk_mismatch":
        selection["max_cash_fraction"] = "0.21"
    else:
        selection["daily_bar_source_provider_contract_ids"] = ["CONTROLLED-OTHER"]

    with pytest.raises(cfg.PaperAccountConfigError) as excinfo:
        cfg.derive_account_request(
            selection, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
        )

    assert excinfo.value.code == "ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID"


def test_listing_age_follows_frozen_daily_manifest_and_explicit_match():
    selection = _selection(include_risk=False)
    selection["daily_execution_bundle"] = _bundle_with_listing_months(18)

    derived = cfg.derive_account_request(
        selection, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
    )
    assert derived["minimum_listing_calendar_months"] == 18

    explicit = deepcopy(selection)
    explicit["minimum_listing_calendar_months"] = 18
    assert cfg.derive_account_request(
        explicit, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
    ) == derived

    mismatched = deepcopy(selection)
    mismatched["minimum_listing_calendar_months"] = 12
    with pytest.raises(cfg.PaperAccountConfigError) as excinfo:
        cfg.derive_account_request(
            mismatched, account_id=ACCOUNT_ID, initial_cash=INITIAL_CASH,
        )
    assert excinfo.value.code == "ACCOUNT_CONFIG_DAILY_EXECUTION_BUNDLE_INVALID"
