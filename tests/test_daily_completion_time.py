"""Targeted D018 15:35 boundary checks; local PAPER facts only."""

from datetime import date, datetime, time, timedelta, timezone

import pytest

from aq_next.data.paper_daily_risk_observation import _select_reference
from aq_next.data.trading_calendar import GRADE_USER_DECLARED, build_calendar
from aq_next.execution.daily_data_time import (
    DAILY_COMPLETION_TIME,
    daily_completion_datetime,
)
from aq_next.execution.daily_open_policy import daily_order_window
from aq_next.execution.daily_open_simulation import (
    DailyOpenBar,
    daily_open_opportunity,
)
from aq_next.paper_daily_configuration import calendar_days_with_daily_reference
from aq_next.persistence.ledger import ClockReading, LedgerError


TZ = timezone(timedelta(hours=8))
DAYS = ("2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06")


def _at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _clock(text: str) -> ClockReading:
    point = _at(text)
    return ClockReading(point, point, "D018_BOUNDARY_CLOCK")


def _bar(received_at: str) -> DailyOpenBar:
    return DailyOpenBar(
        instrument_id="CN.SH.600000",
        trading_day="2026-11-04",
        open="10.00",
        high="11.00",
        low="9.00",
        close="10.50",
        volume=10000,
        amount_cny="105000.00",
        provider_contract_id="controlled-source-a/1",
        source_row_digest="a" * 64,
        response_digest="b" * 64,
        received_at=_at(received_at),
        daily_bar_complete=True,
    )


def test_shared_completion_constant_and_datetime_helper():
    assert DAILY_COMPLETION_TIME == time(15, 35)
    assert daily_completion_datetime(date(2026, 11, 4), TZ) == _at(
        "2026-11-04T15:35:00+08:00"
    )


def test_daily_order_window_rejects_before_1535_and_accepts_at_boundary():
    with pytest.raises(LedgerError):
        daily_order_window(
            trading_days=("2026-11-03", "2026-11-04"),
            knowledge_cutoff="2026-11-03T15:34:59+08:00",
            decision_at="2026-11-03T16:00:00+08:00",
            target_date="2026-11-04",
        )
    start, opening = daily_order_window(
        trading_days=("2026-11-03", "2026-11-04"),
        knowledge_cutoff="2026-11-03T15:35:00+08:00",
        decision_at="2026-11-03T16:00:00+08:00",
        target_date="2026-11-04",
    )
    assert start.isoformat() == "2026-11-03T15:35:00+08:00"
    assert opening.isoformat() == "2026-11-04T09:30:00+08:00"


def test_daily_open_opportunity_rejects_early_and_straddled_clocks():
    kwargs = dict(
        research_day="2026-11-03",
        target_day="2026-11-04",
        trading_days=("2026-11-03", "2026-11-04"),
        side="BUY",
        limit_price="10.00",
        participation_rate="0.10",
        consumed_quantity=0,
    )
    with pytest.raises(ValueError, match="DAILY_BAR_RECEIVED_TOO_EARLY"):
        daily_open_opportunity(
            _bar("2026-11-04T15:34:59+08:00"),
            observed_at=_clock("2026-11-04T15:34:59+08:00"),
            **kwargs,
        )
    accepted = daily_open_opportunity(
        _bar("2026-11-04T15:35:00+08:00"),
        observed_at=_clock("2026-11-04T15:35:00+08:00"),
        **kwargs,
    )
    assert accepted["received_at"] == _at("2026-11-04T15:35:00+08:00")
    straddled = ClockReading(
        _at("2026-11-04T15:34:59+08:00"),
        _at("2026-11-04T15:35:01+08:00"),
        "D018_STRADDLE_CLOCK",
    )
    with pytest.raises(ValueError, match="DAILY_BAR_RECEIVED_AFTER_OBSERVED"):
        daily_open_opportunity(
            _bar("2026-11-04T15:35:00+08:00"),
            observed_at=straddled,
            **kwargs,
        )


def test_reference_selection_and_expiry_follow_next_1535():
    calendar = (date(2026, 11, 3), date(2026, 11, 4), date(2026, 11, 5))
    before = ClockReading(
        _at("2026-11-04T15:34:59+08:00"),
        _at("2026-11-04T15:34:59+08:00"),
        "D018_REFERENCE_CLOCK",
    )
    market_day, valid_until = _select_reference(calendar, before)
    assert market_day == "2026-11-03"
    assert valid_until == _at("2026-11-04T15:35:00+08:00")

    at_boundary = ClockReading(
        _at("2026-11-04T15:35:00+08:00"),
        _at("2026-11-04T15:35:00+08:00"),
        "D018_REFERENCE_CLOCK",
    )
    market_day, valid_until = _select_reference(calendar, at_boundary)
    assert market_day == "2026-11-04"
    assert valid_until == _at("2026-11-05T15:35:00+08:00")


def test_compiler_keeps_prior_day_only_until_1535():
    calendar = build_calendar(
        days=DAYS,
        market="CN_A",
        calendar_id="D018-CONTROLLED-CALENDAR",
        source="CONTROLLED_DECLARED",
        source_grade=GRADE_USER_DECLARED,
        acquired_at="2026-11-03T00:00:00+08:00",
    )
    upcoming = ("2026-11-05", "2026-11-06")
    before = calendar_days_with_daily_reference(
        calendar,
        upcoming,
        as_of=_at("2026-11-04T15:34:59+08:00"),
    )
    at_boundary = calendar_days_with_daily_reference(
        calendar,
        upcoming,
        as_of=_at("2026-11-04T15:35:00+08:00"),
    )
    assert before == ("2026-11-03", "2026-11-05", "2026-11-06")
    assert at_boundary == ("2026-11-04", "2026-11-05", "2026-11-06")
