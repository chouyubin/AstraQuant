"""Controlled bare Ledger/Coordinator CLOSE_AVAILABLE date checks; not Source or UAT."""
from copy import deepcopy
from datetime import timedelta

import pytest

import _lease_support
import test_close_available as close_fixtures
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.execution.close_available_preview import (
    _record_digest, check_current, read_record,
)
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config


CALENDAR_ID = "calendar@close/1"
FRIDAY = "2026-11-06"
MONDAY = "2026-11-09"
TRADING_DAYS = ("2026-11-05", FRIDAY, MONDAY, "2026-11-10")


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    _lease_support.open_for(tmp_path)
    try:
        yield
    finally:
        _lease_support.clear()


def _daily_runtime(tmp_path, monkeypatch, *, clock_value):
    monkeypatch.setattr(close_fixtures, "TARGET", MONDAY)
    monkeypatch.setattr(close_fixtures, "CALENDAR", TRADING_DAYS)
    monkeypatch.setattr(close_fixtures._Clock, "value", clock_value)
    policy = paper_default_daily_policy_from_config(
        policy_id="paper@daily-close-date/1",
        known_at=f"{FRIDAY}T15:35:00+08:00",
        instruments=(close_fixtures.SYMBOL,),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    monkeypatch.setattr(close_fixtures, "_policy", lambda: policy)
    bundle = close_fixtures._runtime_bundle(
        tmp_path, lots=[close_fixtures._lot("daily-close-held", 200, sellable_date=FRIDAY)],
    )
    return bundle[2], bundle[3], bundle[5], bundle[6]


def _preview(runtime, policy, key):
    state = runtime._ledger.snapshot()
    response = runtime.preview_close_available(
        request={
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
            "command_key": key,
            "operation": "CLOSE_AVAILABLE",
            "account_id": state["account_id"],
            "expected_ledger_version": state["version"],
        },
        policy_id=policy.policy_id,
        calendar_id=CALENDAR_ID,
    )
    assert response["status"] == "PREVIEW_READY", response
    return response, read_record(runtime, key), state


def test_daily_close_freezes_next_open_and_expires_at_its_boundary(tmp_path, monkeypatch):
    clock, policy, ledger, runtime = _daily_runtime(
        tmp_path, monkeypatch, clock_value=f"{FRIDAY}T16:00:00+08:00",
    )
    raw = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    raw._MANUAL_PREVIEW_TTL = timedelta(days=4)
    response, record, before = _preview(runtime, policy, "daily-close-next-open")

    assert record["plan"]["target_date"] == MONDAY
    assert response["proposed_terms"]["target_date"] == MONDAY
    assert response["proposed_terms"]["timing_policy_id"] == "NEXT_TRADING_DAY_DAILY_OPEN@1"
    assert record["bindings"]["clock_lower"] == f"{FRIDAY}T16:00:00+08:00"
    assert record["bindings"]["clock_upper"] == f"{FRIDAY}T16:00:00+08:00"
    assert response["expires_at"] == f"{MONDAY}T09:30:00+08:00"
    assert ledger.snapshot() == before

    legacy_same_day = deepcopy(record)
    legacy_same_day["plan"]["target_date"] = FRIDAY
    legacy_same_day["response"]["preview_digest"] = None
    legacy_same_day["response"]["preview_digest"] = _record_digest(legacy_same_day)
    assert check_current(runtime, legacy_same_day, check_quotes=False) == (
        "STALE", "MANUAL_ORDER_PREVIEW_STALE",
    )

    clock.value = f"{MONDAY}T09:29:00+08:00"
    assert check_current(runtime, record, check_quotes=False) is None
    clock.value = f"{MONDAY}T09:30:00+08:00"
    assert check_current(runtime, record, check_quotes=False) == (
        "EXPIRED", "MANUAL_ORDER_PREVIEW_EXPIRED",
    )
    assert ledger.snapshot() == before


def test_minute_close_preview_keeps_same_day_target(tmp_path, monkeypatch):
    monkeypatch.setattr(close_fixtures, "TARGET", FRIDAY)
    monkeypatch.setattr(close_fixtures, "CALENDAR", TRADING_DAYS)
    monkeypatch.setattr(close_fixtures._Clock, "value", f"{FRIDAY}T10:00:00+08:00")
    bundle = close_fixtures._runtime_bundle(
        tmp_path, lots=[close_fixtures._lot("minute-close-held", 200)],
    )
    policy, ledger, runtime = bundle[3], bundle[5], bundle[6]
    _response, record, _before = _preview(runtime, policy, "minute-close-same-day")

    assert record["plan"]["target_date"] == FRIDAY
    assert record["bindings"]["clock_lower"] == f"{FRIDAY}T10:00:00+08:00"
    assert ledger.snapshot()["orders"] == {}
