from __future__ import annotations

from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import json

import pytest

from aq_next.execution.daily_open_simulation import (
    LOCAL_DAILY_BAR_COMPLETE_RULE,
    SIMULATION_FACTS,
    DailyOpenBar,
    daily_open_opportunity,
    next_daily_trading_day,
)
from aq_next.persistence.ledger import ClockReading


SHANGHAI = timezone(timedelta(hours=8))
CALENDAR = ("2026-11-05", "2026-11-06", "2026-11-09", "2026-11-10")
RESEARCH_DAY = "2026-11-05"
TARGET_DAY = "2026-11-06"
ROW_DIGEST = "a" * 64
RESPONSE_DIGEST = "b" * 64


def _at(text: str) -> datetime:
    return datetime.fromisoformat(text)


def _clock(
    lower: str = "2026-11-06T15:36:00+08:00",
    upper: str = "2026-11-06T15:36:01+08:00",
    origin: str = "TEST_CLOCK",
) -> ClockReading:
    return ClockReading(_at(lower), _at(upper), origin)


def _bar(**overrides: object) -> DailyOpenBar:
    values: dict[str, object] = {
        "instrument_id": "CN.SH.600000",
        "trading_day": TARGET_DAY,
        "open": "10.00",
        "high": "10.20",
        "low": "9.80",
        "close": "10.10",
        "volume": 1000,
        "amount_cny": "10100.00",
        "provider_contract_id": "provider-a",
        "source_row_digest": ROW_DIGEST,
        "response_digest": RESPONSE_DIGEST,
        "received_at": _at("2026-11-06T15:35:00+08:00"),
        "daily_bar_complete": True,
    }
    values.update(overrides)
    return DailyOpenBar(**values)  # type: ignore[arg-type]


def _opportunity(bar: DailyOpenBar, **overrides: object) -> dict:
    values: dict[str, object] = {
        "bar": bar,
        "research_day": RESEARCH_DAY,
        "target_day": TARGET_DAY,
        "trading_days": CALENDAR,
        "side": "BUY",
        "limit_price": "10.00",
        "participation_rate": "0.10",
        "consumed_quantity": 40,
        "observed_at": _clock(),
    }
    values.update(overrides)
    return daily_open_opportunity(**values)  # type: ignore[arg-type]


def test_normal_open_returns_only_candidate_facts_with_exact_capacity():
    bar = _bar()
    result = _opportunity(bar)

    assert set(result) == {
        "limit_crossed",
        "simulation_price",
        "effective_at",
        "received_at",
        "observed_at",
        "capacity_identity",
        "bar_fingerprint",
        "total_capacity",
        "consumed_quantity",
        "available_capacity",
        "source_summary",
    }
    assert result["limit_crossed"] is True
    assert result["simulation_price"] == "10.00"
    assert result["effective_at"] == _at("2026-11-06T09:30:00+08:00")
    assert result["received_at"] == bar.received_at
    assert result["observed_at"] is not None
    assert result["total_capacity"] == 100
    assert result["consumed_quantity"] == 40
    assert result["available_capacity"] == 60

    identity = json.loads(result["capacity_identity"])
    assert identity == {
        "event": "DAILY_OPEN",
        "instrument_id": "CN.SH.600000",
        "interval": "1d",
        "price_basis": "RAW",
        "trading_day": TARGET_DAY,
    }
    assert len(result["bar_fingerprint"]) == 64
    assert result["source_summary"] == {
        "provider_contract_id": "provider-a",
        "source_row_digest": ROW_DIGEST,
        "response_digest": RESPONSE_DIGEST,
        "received_at": bar.received_at,
        "completion_rule": LOCAL_DAILY_BAR_COMPLETE_RULE,
    }
    assert LOCAL_DAILY_BAR_COMPLETE_RULE.startswith("LOCAL_")
    assert "PUBLICATION" in LOCAL_DAILY_BAR_COMPLETE_RULE
    assert SIMULATION_FACTS
    assert "source_authorized" not in {
        field.name for field in fields(DailyOpenBar)
    }


@pytest.mark.parametrize(
    ("side", "limit_price"),
    [("BUY", "9.90"), ("SELL", "10.10")],
)
def test_intraday_high_or_low_touch_never_fills_without_open_cross(
    side: str, limit_price: str
):
    result = _opportunity(
        _bar(), side=side, limit_price=limit_price
    )

    assert result["limit_crossed"] is False
    assert result["simulation_price"] is None
    assert result["total_capacity"] == 100


def test_original_calendar_skips_weekend_or_holiday_and_rejects_missing_tail():
    assert (
        next_daily_trading_day(
            "2026-11-06", ("2026-11-05", "2026-11-06", "2026-11-09")
        )
        == "2026-11-09"
    )

    with pytest.raises(ValueError, match="NO_NEXT_TRADING_DAY"):
        next_daily_trading_day("2026-11-10", CALENDAR)
    with pytest.raises(ValueError, match="RESEARCH_DAY_NOT_IN_CALENDAR"):
        next_daily_trading_day("2026-11-07", CALENDAR)


@pytest.mark.parametrize(
    "trading_days",
    [
        list(CALENDAR),
        ("2026-11-06", "2026-11-05", "2026-11-09"),
        ("2026-11-05", "2026-11-05", "2026-11-09"),
        ("2026-11-05", "2026-11-06", "20261109"),
    ],
)
def test_calendar_must_be_a_strictly_increasing_tuple_of_iso_dates(
    trading_days: object,
):
    with pytest.raises(ValueError, match="TRADING_CALENDAR_INVALID"):
        next_daily_trading_day("2026-11-05", trading_days)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("incomplete", "DAILY_BAR_INCOMPLETE"),
        ("early", "DAILY_BAR_RECEIVED_TOO_EARLY"),
        ("future", "DAILY_BAR_RECEIVED_AFTER_OBSERVED"),
        ("empty_origin", "OBSERVED_CLOCK_INVALID"),
    ],
)
def test_incomplete_early_or_future_capture_is_rejected(
    kind: str, expected: str
):
    if kind == "incomplete":
        bar = _bar(daily_bar_complete=False)
        observed = _clock()
    elif kind == "early":
        bar = _bar(received_at=_at("2026-11-06T15:34:59+08:00"))
        observed = _clock()
    elif kind == "future":
        bar = _bar(received_at=_at("2026-11-06T15:36:00+08:00"))
        observed = _clock(
            lower="2026-11-06T15:35:00+08:00",
            upper="2026-11-06T15:35:01+08:00",
        )
    else:
        bar = _bar()
        observed = _clock(origin="   ")

    with pytest.raises(ValueError, match=expected):
        _opportunity(bar, observed_at=observed)


def test_later_target_and_historical_capture_preserve_original_identity():
    bar = _bar(
        trading_day="2026-11-09",
        amount_cny=None,
        received_at=_at("2026-11-10T09:00:00+08:00"),
    )
    result = _opportunity(
        bar,
        target_day="2026-11-09",
        observed_at=_clock(
            lower="2026-11-10T10:00:00+08:00",
            upper="2026-11-10T10:00:01+08:00",
        ),
    )

    assert bar.amount_cny is None
    assert result["received_at"] == _at("2026-11-10T09:00:00+08:00")
    assert result["effective_at"] == _at("2026-11-09T09:30:00+08:00")
    assert result["capacity_identity"].endswith(
        '"trading_day":"2026-11-09"}'
    )

def test_provider_aliases_share_one_pool_but_cannot_change_bar_facts():
    other = _bar(
        provider_contract_id="provider-b",
        source_row_digest="c" * 64,
        response_digest="d" * 64,
    )
    first = _opportunity(_bar())
    second = _opportunity(other)

    assert first["capacity_identity"] == second["capacity_identity"]
    assert first["bar_fingerprint"] == second["bar_fingerprint"]
    assert first["source_summary"] != second["source_summary"]
    assert "provider" not in first["capacity_identity"]
    assert ROW_DIGEST not in first["capacity_identity"]

    with pytest.raises(ValueError, match="CAPACITY_CONFLICT"):
        _opportunity(_bar(), consumed_quantity=101)


@pytest.mark.parametrize(
    "overrides",
    [
        {"instrument_id": "600000.SH"},
        {"trading_day": "20261106"},
        {"open": Decimal("10.00")},
        {"open": "NaN"},
        {"volume": True},
        {"amount_cny": 0},
        {"source_row_digest": "A" * 64},
        {"received_at": "2026-11-06T15:35:00+08:00"},
        {"daily_bar_complete": 1},
    ],
)
def test_daily_open_bar_rejects_wrong_or_nonfinite_types(overrides: object):
    with pytest.raises(ValueError, match="DAILY_OPEN_BAR_INVALID"):
        _bar(**overrides)  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "rate",
    [True, "NaN", "Inf", "0", "1.01", "1e-1", " 0.1", "00.10"],
)
def test_participation_rate_requires_a_bounded_decimal_string(rate: object):
    with pytest.raises(ValueError, match="PARTICIPATION_RATE_INVALID"):
        _opportunity(_bar(), participation_rate=rate)  # type: ignore[arg-type]

