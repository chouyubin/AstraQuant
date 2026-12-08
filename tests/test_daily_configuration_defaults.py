"""CONTROLLED daily first-configuration defaults; no source or model calls."""
from copy import deepcopy
from datetime import datetime

import pytest

from aq_next.data.trading_calendar import build_calendar, GRADE_USER_DECLARED
from aq_next.execution.paper_default_policy import _CONFIG6_POLICY_MAX_ORDER_QUANTITY, _CONFIG6_POLICY_PARTICIPATION_RATE
from aq_next.paper_account_config import PaperAccountConfigError, derive_account_request, _normalize_request, _build_body, _parse_body, _canonical
from aq_next.paper_daily_configuration import prepare_daily_derivation_selection, calendar_days_with_daily_reference
from test_daily_account_config import request


DAYS = ("2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06", "2026-11-09", "2026-11-10")


def _selection():
    body = request()
    return {key: deepcopy(body[key]) for key in (
        "symbols", "strategy_version", "model_name", "model_provider_id",
        "max_position_lots", "max_cash_fraction", "minimum_listing_calendar_months",
    )} | {"data_binding_id": "EFINANCE"}


def _prepare(selection):
    return prepare_daily_derivation_selection(
        selection, trading_days=DAYS, calendar_id="CONTROLLED-DAILY-CALENDAR",
        team_role_routes=request()["team_role_routes"],
    )


def test_daily_first_configuration_uses_approved_single_1600_slot_and_original_limits():
    selection = _selection()
    original = deepcopy(selection)
    prepared = _prepare(selection)
    complete = derive_account_request(prepared, account_id="CONTROLLED-CONFIG7-ACCOUNT", initial_cash="100000.00")
    normalized = _normalize_request(complete, account_id="CONTROLLED-CONFIG7-ACCOUNT", initial_cash="100000.00")
    body = _build_body(command_key="controlled-day-default", request=normalized)
    assert _parse_body(_canonical(body).encode()) == body
    assert body["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
    assert body["schedule"]["run_times"] == ["16:00:00"]
    assert body["schedule"]["max_lateness_seconds"] == 60
    assert body["schedule"]["max_clock_uncertainty_seconds"] == 1
    manifest = body["daily_execution_bundle"]["policy_manifest"]
    assert manifest["quantity_contract"]["max_order_quantity"] == _CONFIG6_POLICY_MAX_ORDER_QUANTITY
    assert manifest["daily_open_simulation"]["participation_rate"] == _CONFIG6_POLICY_PARTICIPATION_RATE
    assert selection == original


def test_explicit_daily_schedule_and_risk_are_preserved():
    selection = _selection()
    selection["schedule"] = {"run_times": ["16:15:00"], "window_start": "15:05:00", "window_end": "17:00:00", "freeze_time": "17:00:00"}
    selection["max_position_lots"] = 3
    prepared = _prepare(selection)
    assert prepared["schedule"]["run_times"] == ["16:15:00"]
    assert prepared["schedule"]["window_end"] == "17:00:00"
    assert prepared["max_position_lots"] == 3
    assert selection["schedule"]["run_times"] == ["16:15:00"]


def test_daily_source_is_explicit_and_minute_controls_do_not_enter_daily_derivation():
    for change in ({"data_binding_id": "PAPER-DEFAULT-DATA"}, {"execution_bundle": {}}, {"research_interval_minutes": 15}):
        with pytest.raises(PaperAccountConfigError):
            _prepare({**_selection(), **change})


def test_weekend_calendar_keeps_real_latest_complete_day_and_does_not_extrapolate():
    calendar = build_calendar(
        days=DAYS, market="CN_A", calendar_id="CONTROLLED-DAILY-CALENDAR",
        source="CONTROLLED_DECLARED", source_grade=GRADE_USER_DECLARED,
        acquired_at="2026-11-03T00:00:00+08:00",
    )
    assert calendar_days_with_daily_reference(
        calendar, DAYS[-2:], as_of=datetime.fromisoformat("2026-11-07T16:00:00+08:00"),
    ) == ("2026-11-06", "2026-11-09", "2026-11-10")
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_DAILY_CALENDAR_REFERENCE_MISSING"):
        calendar_days_with_daily_reference(calendar, DAYS, as_of=datetime.fromisoformat("2026-11-03T08:00:00+08:00"))
    with pytest.raises(PaperAccountConfigError, match="ACCOUNT_CONFIG_DAILY_CALENDAR_INVALID"):
        calendar_days_with_daily_reference(calendar, DAYS[-2:], as_of=datetime.fromisoformat("2027-01-01T16:00:00+08:00"))
