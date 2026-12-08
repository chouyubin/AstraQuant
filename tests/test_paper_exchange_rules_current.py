from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    PriceEvidence,
    PriceKind,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
    daily_price_band,
    validate_fixed_price_match,
)
from aq_next.execution.paper_phase_orders import phase_order_window, validate_phase_order_submission
from aq_next.persistence.ledger import ClockReading, LedgerError


DAY = "2026-07-06"
PREVIOUS_DAY = "2026-07-03"


def at(day: str, value: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{value}:00+08:00")


def _security(
    instrument_id: str,
    *,
    status: str,
    effective_from: datetime,
    effective_until: datetime,
    source_as_of: datetime,
    available_at: datetime,
) -> SecurityMarketEvidence:
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    return SecurityMarketEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        status=status,
        status_source_id="official.security.state@1",
        status_source_as_of=source_as_of,
        status_available_at=available_at,
        status_effective_from=effective_from,
        status_effective_until=effective_until,
        listing_date="2026-06-01",
        listing_source_id="official.listing@1",
        listing_source_as_of=at("2026-06-01", "09:00"),
        listing_available_at=at("2026-06-01", "09:01"),
        listing_effective_at=at("2026-06-01", "09:00"),
        listing_trading_days=25,
        listing_calendar_id="official.calendar@1",
        listing_calendar_source_id="official.calendar@1",
        listing_calendar_source_as_of=at(PREVIOUS_DAY, "16:00"),
        listing_calendar_available_at=at(PREVIOUS_DAY, "16:01"),
        listing_calendar_effective_from=at(DAY, "00:00"),
        listing_calendar_effective_until=at(next_day, "00:00"),
    )


def _resumed_szse_context(instrument_id: str = "000001.SZ") -> tuple[MarketContext, SecurityMarketEvidence]:
    now = at(DAY, "15:15")
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    current = _security(
        instrument_id,
        status="NORMAL",
        effective_from=at(DAY, "15:10"),
        effective_until=at(next_day, "00:00"),
        source_as_of=at(DAY, "15:10"),
        available_at=at(DAY, "15:11"),
    )
    close_status = replace(
        current,
        status="SUSPENDED",
        status_source_as_of=at(DAY, "15:10"),
        status_available_at=at(DAY, "15:11"),
        status_effective_from=at(DAY, "14:00"),
        status_effective_until=at(DAY, "15:10"),
    )
    calendar = CalendarEvidence(
        target_date=DAY,
        is_trading_day=True,
        calendar_id="official.calendar@1",
        source_id="official.calendar@1",
        source_as_of=at(PREVIOUS_DAY, "16:00"),
        available_at=at(PREVIOUS_DAY, "16:01"),
        effective_from=at(DAY, "00:00"),
        effective_until=at(next_day, "00:00"),
    )
    return (
        MarketContext(
            instrument_id=instrument_id,
            target_date=DAY,
            clock=ClockReading(now, now, "TEST_BOUND_CLOCK"),
            knowledge_cutoff=now,
            calendar=calendar,
            security=current,
            min_listing_trading_days=20,
            quote_max_age_s=300,
        ),
        close_status,
    )


def _paf_submission(
    context: MarketContext,
    close_status: SecurityMarketEvidence,
    *,
    quantity: int,
):
    return validate_phase_order_submission(
        context,
        phase_id="FIXED_PRICE_MATCH",
        order_kind="CLOSING_PRICE",
        side="BUY",
        effect="INCREASE",
        quantity=quantity,
        remaining_sellable=0,
        limit_price="10.00",
        close_status_at_15_00=close_status,
    )


def _bse_continuous_context() -> MarketContext:
    context, _close_status = _resumed_szse_context("430047.BJ")
    now = at(DAY, "10:00")
    security = replace(
        context.security,
        status_source_as_of=at(DAY, "09:55"),
        status_available_at=at(DAY, "09:56"),
        status_effective_from=at(DAY, "09:30"),
        status_effective_until=at(DAY, "11:30"),
    )
    return replace(
        context,
        clock=ClockReading(now, now, "TEST_BSE_CONTINUOUS_CLOCK"),
        knowledge_cutoff=now,
        security=security,
    )


def _bse_price_evidence(context: MarketContext, kind: PriceKind) -> PriceEvidence:
    if kind == PriceKind.PREVIOUS_CLOSE:
        quoted = at(PREVIOUS_DAY, "15:00")
        available = at(PREVIOUS_DAY, "15:01")
        reference_date = PREVIOUS_DAY
        valid_until = None
        semantics = None
    else:
        quoted = at(DAY, "09:59")
        available = quoted
        reference_date = DAY
        valid_until = at(DAY, "10:04")
        semantics = (
            "CURRENT_BEST_BID" if kind == PriceKind.BEST_BID
            else "CURRENT_BEST_ASK"
        )
    return PriceEvidence(
        instrument_id=context.instrument_id,
        target_date=DAY,
        kind=kind,
        price=Decimal("10.00"),
        raw_value="10.00",
        price_basis="RAW",
        source_id="official.bse.price@1",
        source_as_of=available,
        source_quote_time=quoted,
        available_at=available,
        reference_date=reference_date,
        valid_until=valid_until,
        snapshot_semantics=semantics,
    )


def test_bse_limit_phase_context_uses_current_quantity_price_and_session_rules() -> None:
    context = _bse_continuous_context()
    regime = PriceRegimeEvidence(
        instrument_id=context.instrument_id,
        target_date=DAY,
        regime="NORMAL_LIMIT",
        reason=None,
        source_id="official.bse.price-regime@1",
        source_as_of=at(DAY, "09:55"),
        available_at=at(DAY, "09:56"),
        effective_from=at(DAY, "09:30"),
        effective_until=at(DAY, "11:30"),
    )
    previous_close = _bse_price_evidence(context, PriceKind.PREVIOUS_CLOSE)
    best_bid = _bse_price_evidence(context, PriceKind.BEST_BID)
    best_ask = _bse_price_evidence(context, PriceKind.BEST_ASK)
    band = daily_price_band(context, previous_close, regime)
    assert (band.minimum, band.maximum) == (Decimal("7.00"), Decimal("13.00"))
    window = phase_order_window(
        "CONTINUOUS", DAY, context.clock, order_kind="LIMIT",
        instrument_id="CN.BJ.430047",
    )
    assert (window.status, window.session) == ("PLANNABLE", "MORNING_CONTINUOUS")

    opening = at(DAY, "09:20")
    opening_context = replace(
        context,
        clock=ClockReading(opening, opening, "TEST_BSE_OPEN_AUCTION_CLOCK"),
        knowledge_cutoff=opening,
        security=replace(
            context.security,
            status_source_as_of=at(DAY, "09:15"),
            status_available_at=at(DAY, "09:16"),
            status_effective_from=at(DAY, "09:15"),
            status_effective_until=at(DAY, "09:25"),
        ),
    )
    opening_regime = replace(
        regime,
        source_as_of=at(DAY, "09:15"),
        available_at=at(DAY, "09:16"),
        effective_from=at(DAY, "09:15"),
        effective_until=at(DAY, "09:25"),
    )
    open_buy = validate_phase_order_submission(
        opening_context,
        phase_id="OPEN_AUCTION",
        order_kind="LIMIT",
        side="BUY",
        effect="INCREASE",
        quantity=100,
        remaining_sellable=0,
        limit_price="10.00",
        previous_close=previous_close,
        regime=opening_regime,
    )
    assert open_buy.submission_phase_id == "OPEN_AUCTION"

    buy = validate_phase_order_submission(
        context,
        phase_id="CONTINUOUS",
        order_kind="LIMIT",
        side="BUY",
        effect="INCREASE",
        quantity=101,
        remaining_sellable=0,
        limit_price="10.50",
        previous_close=previous_close,
        regime=regime,
        best_ask=best_ask,
    )
    sell_tail = validate_phase_order_submission(
        context,
        phase_id="CONTINUOUS",
        order_kind="LIMIT",
        side="SELL",
        effect="REDUCE",
        quantity=1,
        remaining_sellable=1,
        limit_price="9.50",
        previous_close=previous_close,
        regime=regime,
        best_bid=best_bid,
    )
    assert buy.board == sell_tail.board == "BSE"

    closing = at(DAY, "14:58")
    closing_context = replace(
        context,
        clock=ClockReading(closing, closing, "TEST_BSE_CLOSE_AUCTION_CLOCK"),
        knowledge_cutoff=closing,
        security=replace(
            context.security,
            status_source_as_of=at(DAY, "14:55"),
            status_available_at=at(DAY, "14:56"),
            status_effective_from=at(DAY, "14:57"),
            status_effective_until=at(DAY, "15:00"),
        ),
    )
    closing_regime = replace(
        regime,
        source_as_of=at(DAY, "14:55"),
        available_at=at(DAY, "14:56"),
        effective_from=at(DAY, "14:57"),
        effective_until=at(DAY, "15:00"),
    )
    close_sell = validate_phase_order_submission(
        closing_context,
        phase_id="CLOSE_AUCTION",
        order_kind="LIMIT",
        side="SELL",
        effect="REDUCE",
        quantity=100,
        remaining_sellable=100,
        limit_price="10.00",
        previous_close=previous_close,
        regime=closing_regime,
    )
    assert close_sell.submission_phase_id == "CLOSE_AUCTION"

    with pytest.raises(LedgerError, match="ORDER_QUANTITY_BUY_LOT_INVALID"):
        validate_phase_order_submission(
            context,
            phase_id="CONTINUOUS",
            order_kind="LIMIT",
            side="BUY",
            effect="INCREASE",
            quantity=99,
            remaining_sellable=0,
            limit_price="10.00",
            previous_close=previous_close,
            regime=regime,
            best_ask=best_ask,
        )
    with pytest.raises(LedgerError, match="ORDER_QUANTITY_EXCEEDS_EXCHANGE_MAXIMUM"):
        validate_phase_order_submission(
            context,
            phase_id="CONTINUOUS",
            order_kind="LIMIT",
            side="BUY",
            effect="INCREASE",
            quantity=1_000_001,
            remaining_sellable=0,
            limit_price="10.00",
            previous_close=previous_close,
            regime=regime,
            best_ask=best_ask,
        )
    with pytest.raises(LedgerError, match="ORDER_KIND_NOT_SUPPORTED"):
        validate_phase_order_submission(
            context,
            phase_id="FIXED_PRICE_MATCH",
            order_kind="CLOSING_PRICE",
            side="BUY",
            effect="INCREASE",
            quantity=100,
            remaining_sellable=0,
            limit_price="10.00",
        )

    lunch = at(DAY, "12:00")
    lunch_context = replace(
        context,
        clock=ClockReading(lunch, lunch, "TEST_BSE_LUNCH_CLOCK"),
        knowledge_cutoff=lunch,
        security=replace(
            context.security,
            status_source_as_of=at(DAY, "11:55"),
            status_available_at=at(DAY, "11:56"),
            status_effective_from=at(DAY, "11:30"),
            status_effective_until=at(DAY, "13:00"),
        ),
    )
    with pytest.raises(LedgerError, match="SUBMISSION_WINDOW_CLOSED"):
        validate_phase_order_submission(
            lunch_context,
            phase_id="CONTINUOUS",
            order_kind="LIMIT",
            side="BUY",
            effect="INCREASE",
            quantity=100,
            remaining_sellable=0,
            limit_price="10.00",
        )


def test_szse_paf_acceptance_uses_historical_1500_status_without_extending_it_to_now() -> None:
    context, status_at_1500 = _resumed_szse_context()

    qualified = _paf_submission(context, status_at_1500, quantity=100)

    assert qualified.board == "SZ_MAIN"
    assert qualified.submission_phase_id == "FIXED_PRICE_ACCEPTANCE"
    assert qualified.qualification == "SOURCE_RULES_ONLY"


def test_gem_paf_acceptance_keeps_the_szse_halt_exception() -> None:
    context, status_at_1500 = _resumed_szse_context("300001.SZ")

    qualified = _paf_submission(context, status_at_1500, quantity=100)

    assert qualified.board == "CHINEXT"


@pytest.mark.parametrize(
    "instrument_id,quantity",
    [("600000.SH", 100), ("688001.SH", 200)],
)
def test_sse_paf_rejects_new_order_when_the_1500_status_was_suspended(
    instrument_id: str, quantity: int,
) -> None:
    context, status_at_1500 = _resumed_szse_context(instrument_id)

    with pytest.raises(LedgerError, match="FIXED_PRICE_SUSPENDED_AT_CLOSE"):
        _paf_submission(context, status_at_1500, quantity=quantity)


def test_historical_1500_status_still_requires_exact_security_time_and_availability() -> None:
    context, status_at_1500 = _resumed_szse_context()

    wrong_security = replace(status_at_1500, instrument_id="000002.SZ")
    with pytest.raises(LedgerError, match="FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN"):
        _paf_submission(context, wrong_security, quantity=100)

    wrong_interval = replace(
        status_at_1500,
        status_effective_from=at(DAY, "15:01"),
    )
    with pytest.raises(LedgerError, match="FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN"):
        _paf_submission(context, wrong_interval, quantity=100)

    unavailable = replace(status_at_1500, status_available_at=at(DAY, "15:16"))
    with pytest.raises(LedgerError, match="SECURITY_STATUS_EVIDENCE_NOT_AVAILABLE"):
        _paf_submission(context, unavailable, quantity=100)


def test_resumed_szse_security_still_cannot_match_if_the_qualified_1500_state_was_halted() -> None:
    context, status_at_1500 = _resumed_szse_context()
    official_close = PriceEvidence(
        instrument_id=context.instrument_id,
        target_date=DAY,
        kind=PriceKind.OFFICIAL_CLOSE,
        price=Decimal("10.00"),
        raw_value="10.00",
        price_basis="RAW",
        source_id="official.close@1",
        source_as_of=at(DAY, "15:01"),
        source_quote_time=at(DAY, "15:00"),
        available_at=at(DAY, "15:01"),
        reference_date=DAY,
    )

    with pytest.raises(LedgerError, match="FIXED_PRICE_SUSPENDED_AT_CLOSE"):
        validate_fixed_price_match(
            context,
            "BUY",
            "10.00",
            official_close,
            fixed_price_close_status=status_at_1500,
        )
