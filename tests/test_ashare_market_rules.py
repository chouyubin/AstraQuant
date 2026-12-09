from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from aq_next.data.eastmoney_catalog import AshareDirectory, CatalogRow
from aq_next.execution.ashare_market_rules import (
    AuctionKind,
    AuctionMatchEvidence,
    CalendarEvidence,
    MarketContext,
    MarketPhase,
    OrderEffect,
    OrderKind,
    OrderSide,
    PriceEvidence,
    PriceKind,
    PriceRegime,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
    SecurityStatus,
    SpecialRegimeReason,
    continuous_price_cage,
    daily_price_band,
    phase_for,
    security_evidence_from_catalog_row,
    validate_auction_match_event,
    validate_cancellation,
    validate_fixed_price_match,
    validate_limit_price,
    validate_submission,
)
from aq_next.persistence.ledger import ClockReading, LedgerError


DAY = "2026-07-06"
PREV_DAY = "2026-07-03"


def at(day: str, value: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{value}:00+08:00")


def clock_reading(day: str, low: str, high: str | None = None) -> ClockReading:
    return ClockReading(at(day, low), at(day, high or low), "UNTRUSTED_TEST_LABEL")


def calendar_evidence(day: str = DAY, *, trading: bool = True) -> CalendarEvidence:
    next_day = (date.fromisoformat(day) + timedelta(days=1)).isoformat()
    return CalendarEvidence(
        target_date=day,
        is_trading_day=trading,
        calendar_id="TEST-EXCHANGE-CALENDAR/1",
        source_id="official-calendar-fixture",
        source_as_of=at(PREV_DAY, "16:00"),
        available_at=at(PREV_DAY, "16:01"),
        effective_from=at(day, "00:00"),
        effective_until=at(next_day, "00:00"),
    )


def security_evidence(
    instrument_id: str = "600000.SH",
    day: str = DAY,
    *,
    status: str = "NORMAL",
    age: int | None = 25,
    listing_date: str = "2026-06-01",
) -> SecurityMarketEvidence:
    next_day = (date.fromisoformat(day) + timedelta(days=1)).isoformat()
    return SecurityMarketEvidence(
        instrument_id=instrument_id,
        target_date=day,
        status=status,
        status_source_id="official-security-state-fixture",
        status_source_as_of=at(PREV_DAY, "16:00"),
        status_available_at=at(PREV_DAY, "16:01"),
        status_effective_from=at(day, "00:00"),
        status_effective_until=at(next_day, "00:00"),
        listing_date=listing_date,
        listing_source_id="official-listing-fixture",
        listing_source_as_of=at("2026-06-01", "09:00"),
        listing_available_at=at("2026-06-01", "09:01"),
        listing_effective_at=at(listing_date, "09:00"),
        listing_trading_days=age,
        listing_calendar_id="TEST-EXCHANGE-CALENDAR/1" if age is not None else None,
        listing_calendar_source_id="official-calendar-fixture" if age is not None else None,
        listing_calendar_source_as_of=at(PREV_DAY, "16:00") if age is not None else None,
        listing_calendar_available_at=at(PREV_DAY, "16:01") if age is not None else None,
        listing_calendar_effective_from=at(day, "00:00") if age is not None else None,
        listing_calendar_effective_until=at(next_day, "00:00") if age is not None else None,
    )


def context(
    instrument_id: str = "600000.SH",
    *,
    day: str = DAY,
    low: str = "09:30",
    high: str | None = None,
    status: str = "NORMAL",
    age: int | None = 25,
    min_age: int = 20,
    trading: bool = True,
    listing_date: str = "2026-06-01",
) -> MarketContext:
    low_time = at(day, low)
    return MarketContext(
        instrument_id=instrument_id,
        target_date=day,
        clock=clock_reading(day, low, high),
        knowledge_cutoff=low_time,
        calendar=calendar_evidence(day, trading=trading),
        security=security_evidence(instrument_id, day, status=status, age=age,
                                   listing_date=listing_date),
        min_listing_trading_days=min_age,
        quote_max_age_s=300,
    )


def price(
    ctx: MarketContext,
    kind: PriceKind,
    value: str,
    *,
    source: str | None = None,
    quote_time: datetime | None = None,
    available: datetime | None = None,
    reference_date: str | None = None,
) -> PriceEvidence:
    if kind == PriceKind.PREVIOUS_CLOSE:
        reference_date = reference_date or PREV_DAY
        quote_time = quote_time or at(reference_date, "15:00")
        available = available or at(reference_date, "15:01")
    elif kind == PriceKind.OFFICIAL_CLOSE:
        quote_time = quote_time or at(ctx.target_date, "15:00")
        available = available or at(ctx.target_date, "15:01")
        reference_date = ctx.target_date
    else:
        quote_time = quote_time or (ctx.clock.lower - timedelta(seconds=30))
        available = available or quote_time
        reference_date = ctx.target_date
    return PriceEvidence(
        instrument_id=ctx.instrument_id,
        target_date=ctx.target_date,
        kind=kind,
        price=Decimal(value),
        raw_value=value,
        price_basis="RAW",
        source_id=source or f"source-{kind.value.lower()}",
        source_as_of=quote_time,
        source_quote_time=quote_time,
        available_at=available,
        reference_date=reference_date,
        valid_until=(quote_time + timedelta(seconds=60)
                     if kind not in {PriceKind.PREVIOUS_CLOSE, PriceKind.OFFICIAL_CLOSE} else None),
        snapshot_semantics={
            PriceKind.BEST_BID: "CURRENT_BEST_BID",
            PriceKind.BEST_ASK: "CURRENT_BEST_ASK",
            PriceKind.RECENT_TRADE: "LATEST_TRADE_AS_OF",
        }.get(kind),
    )


def regime(ctx: MarketContext, value: PriceRegime = PriceRegime.NORMAL_LIMIT,
           reason: SpecialRegimeReason | None = None) -> PriceRegimeEvidence:
    next_day = (date.fromisoformat(ctx.target_date) + timedelta(days=1)).isoformat()
    return PriceRegimeEvidence(
        instrument_id=ctx.instrument_id,
        target_date=ctx.target_date,
        regime=value,
        reason=reason,
        source_id="official-regime-fixture",
        source_as_of=at(PREV_DAY, "16:00"),
        available_at=at(PREV_DAY, "16:01"),
        effective_from=at(ctx.target_date, "00:00"),
        effective_until=at(next_day, "00:00"),
        special_rule_id=("official-exchange-notice-123" if reason in {
            SpecialRegimeReason.RELISTING_FIRST_DAY,
            SpecialRegimeReason.DELISTING_CONSOLIDATION_FIRST_DAY,
        } else None),
    )


def raises_code(code: str, fn, *args, **kwargs):
    with pytest.raises(LedgerError) as caught:
        fn(*args, **kwargs)
    assert caught.value.code == code


def test_phase_and_regular_submission_windows_are_half_open_and_exchange_bound():
    assert phase_for(context(low="09:15")) == MarketPhase.OPEN_AUCTION
    assert phase_for(context(low="09:25")) == MarketPhase.CLOSED
    assert phase_for(context(low="09:30")) == MarketPhase.CONTINUOUS
    assert phase_for(context(low="11:30")) == MarketPhase.CLOSED
    assert phase_for(context(low="13:00")) == MarketPhase.CONTINUOUS
    assert phase_for(context(low="14:57")) == MarketPhase.CLOSE_AUCTION
    assert phase_for(context(low="15:00")) == MarketPhase.CLOSED
    assert phase_for(context("000001.SZ", low="09:15")) == MarketPhase.OPEN_AUCTION
    raises_code("INSTRUMENT_MARKET_NOT_SUPPORTED", phase_for,
                context("600000.SZ", low="09:30"))
    prior_rule_day = context(day="2026-07-05", low="09:30")
    raises_code("EXCHANGE_RULE_VERSION_NOT_CERTIFIED", phase_for, prior_rule_day)


def test_shared_ledger_identity_matches_supported_aliases_without_granting_board():
    ctx = context("600000.SH")
    alias_state = replace(ctx.security, instrument_id="CN.SH.600000")
    alias_context = replace(ctx, security=alias_state)
    assert phase_for(alias_context) == MarketPhase.CONTINUOUS
    assert validate_submission(alias_context, "BUY", "INCREASE").board == "SH_MAIN"
    alias_close = replace(price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00"),
                          instrument_id="CN.SH.600000")
    assert daily_price_band(ctx, alias_close, regime(ctx)).maximum == Decimal("11.00")
    raises_code("INSTRUMENT_MARKET_NOT_SUPPORTED", phase_for,
                context("CN.SH.000001"))


def test_bounded_clock_crossing_open_or_cancel_boundary_is_not_midpointed():
    raises_code("CLOCK_PHASE_UNCERTAIN", phase_for,
                context(low="09:24", high="09:26"))
    cancel_window = context(low="09:19", high="09:20")
    raises_code("CANCELLATION_NOT_ACCEPTED_IN_AUCTION", validate_cancellation, cancel_window)
    raises_code("CANCELLATION_NOT_ACCEPTED_IN_AUCTION", validate_cancellation,
                context(low="09:20"))
    raises_code("CANCELLATION_NOT_ACCEPTED_IN_AUCTION", validate_cancellation,
                context(low="14:57"))


def test_calendar_and_security_evidence_are_mandatory():
    raises_code("MARKET_NOT_TRADING_DAY", phase_for, context(trading=False))
    unknown = context()
    unknown = replace(unknown, security=replace(unknown.security, status=SecurityStatus.UNKNOWN))
    raises_code("SECURITY_STATUS_UNKNOWN", validate_submission,
                unknown, OrderSide.BUY, OrderEffect.INCREASE)


def test_current_catalog_row_cannot_be_promoted_from_name_or_reported_status():
    row = CatalogRow("600000", "浦发银行", "600000.SH", "浦发银行", "SH_MAIN",
                     "10.00", "1", None, "1999-11-10", "NORMAL")
    directory = AshareDirectory(
        schema="fixture", provider_id="fixture", source_identity="OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1",
        observed_at="2026-10-04T09:00:00+08:00", source_as_of=None, market="A",
        reported_total=1, retrieved_count=1, eligible_count=1, complete=True, rows=(row,),
        exclusion_reasons=(), digest="0" * 64, listing_effective_at=None,
    )
    evidence = security_evidence_from_catalog_row(row, directory, DAY)
    assert evidence.status == SecurityStatus.UNKNOWN
    assert evidence.reported_status == "NORMAL"
    ctx = replace(context(), security=evidence)
    raises_code("SECURITY_STATUS_UNKNOWN", validate_submission,
                ctx, OrderSide.BUY, OrderEffect.INCREASE)


def test_side_controls_effect_st_and_delisting_risk_allow_only_reduction():
    raises_code("ORDER_SIDE_EFFECT_MISMATCH", validate_submission,
                context(), OrderSide.BUY, OrderEffect.REDUCE)
    raises_code("RISK_STATUS_BUY_FORBIDDEN", validate_submission,
                context(status="ST"), OrderSide.BUY, OrderEffect.INCREASE)
    reduced = validate_submission(context(status="ST"), OrderSide.SELL, OrderEffect.REDUCE)
    assert reduced.side == "SELL"
    assert validate_submission(context(status="DELISTING_RISK"), "SELL", "REDUCE").side == "SELL"


@pytest.mark.parametrize("status,code", [("SUSPENDED", "SECURITY_SUSPENDED"),
                                         ("DELISTED", "SECURITY_DELISTED")])
def test_suspended_and_delisted_securities_are_not_submittable(status, code):
    raises_code(code, validate_submission,
                context(status=status), OrderSide.SELL, OrderEffect.REDUCE)


def test_listing_age_requires_exact_configured_threshold_and_verified_day_count():
    raises_code("NEW_LISTING_MINIMUM_AGE_NOT_MET", validate_submission,
                context(age=19, min_age=20), OrderSide.BUY, OrderEffect.INCREASE)
    assert validate_submission(context(age=20, min_age=20), "BUY", "INCREASE").board == "SH_MAIN"
    no_age = context(age=None, min_age=0)
    raises_code("LISTING_AGE_UNKNOWN", validate_submission,
                no_age, OrderSide.BUY, OrderEffect.INCREASE)
    bad_threshold = replace(context(), min_listing_trading_days=True)
    raises_code("LISTING_AGE_THRESHOLD_INVALID", phase_for, bad_threshold)


@pytest.mark.parametrize("code,lower,upper", [
    ("600000.SH", Decimal("9.00"), Decimal("11.00")),
    ("000001.SZ", Decimal("9.00"), Decimal("11.00")),
    ("300001.SZ", Decimal("8.00"), Decimal("12.00")),
    ("688001.SH", Decimal("8.00"), Decimal("12.00")),
])
def test_dated_board_daily_price_bands(code, lower, upper):
    ctx = context(code)
    result = daily_price_band(ctx, price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00"), regime(ctx))
    assert (result.minimum, result.maximum) == (lower, upper)


def test_daily_band_rounding_uses_half_up_and_at_least_one_tick():
    ctx = context()
    close = price(ctx, PriceKind.PREVIOUS_CLOSE, "0.03")
    result = daily_price_band(ctx, close, regime(ctx))
    assert result.minimum == Decimal("0.02")
    assert result.maximum == Decimal("0.04")
    star = context("688001.SH")
    star_result = daily_price_band(star, price(star, PriceKind.PREVIOUS_CLOSE, "0.03"), regime(star))
    assert star_result.minimum == Decimal("0.02")
    assert star_result.maximum == Decimal("0.04")


def test_raw_price_identity_and_cutoff_are_required():
    ctx = context(low="09:30")
    prev = price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00")
    bad_source = replace(prev, source_id=None)
    raises_code("PRICE_SOURCE_MISSING", daily_price_band, ctx, bad_source, regime(ctx))
    late = replace(prev, available_at=at(DAY, "09:31"))
    raises_code("PRICE_EVIDENCE_NOT_AVAILABLE", daily_price_band, ctx, late, regime(ctx))
    revised = replace(prev, raw_value="10.01")
    raises_code("PRICE_RAW_IDENTITY_MISMATCH", daily_price_band, ctx, revised, regime(ctx))


def test_cross_security_and_cross_date_price_evidence_is_rejected():
    ctx = context()
    other = replace(price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00"), instrument_id="000001.SZ")
    raises_code("PRICE_INSTRUMENT_ID_MISMATCH", daily_price_band, ctx, other, regime(ctx))
    other_day = replace(price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00"), target_date="2026-07-07")
    raises_code("PRICE_DATE_MISMATCH", daily_price_band, ctx, other_day, regime(ctx))


def test_continuous_cage_uses_exchange_specific_formula_and_qualified_priority():
    ctx = context(low="09:30")
    bid = price(ctx, PriceKind.BEST_BID, "0.50", source="bid")
    ask = price(ctx, PriceKind.BEST_ASK, "0.51", source="ask")
    main = continuous_price_cage(ctx, "BUY", best_bid=bid, best_ask=ask)
    assert main.reference == Decimal("0.51")
    assert main.reference_source_id == "ask"
    assert main.boundary == Decimal("0.61")  # +10 ticks dominates 2%.
    star = context("688001.SH", low="09:30")
    star_bound = continuous_price_cage(star, "BUY", best_ask=price(star, PriceKind.BEST_ASK, "0.50"))
    assert star_bound.boundary == Decimal("0.51")
    assert star_bound.formula == "STAR_102_PERCENT"
    tiny_star = context("688001.SH", low="09:30")
    assert continuous_price_cage(
        tiny_star, "BUY", best_ask=price(tiny_star, PriceKind.BEST_ASK, "0.03")
    ).boundary == Decimal("0.04")
    assert continuous_price_cage(
        tiny_star, "SELL", best_bid=price(tiny_star, PriceKind.BEST_BID, "0.03")
    ).boundary == Decimal("0.02")


def test_counterparty_quote_must_remain_inside_its_explicit_ttl():
    morning = context(low="09:30")
    afternoon = context(low="13:00")
    morning_ask = price(morning, PriceKind.BEST_ASK, "10.00")
    expired_quote = replace(morning_ask, valid_until=at(DAY, "09:29"))
    raises_code("PRICE_QUOTE_EXPIRED", continuous_price_cage,
                morning, "BUY", best_ask=expired_quote)
    missing_ttl = replace(morning_ask, valid_until=None)
    raises_code("PRICE_QUOTE_EXPIRY_MISSING", continuous_price_cage,
                morning, "BUY", best_ask=missing_ttl)


def test_old_snapshot_cannot_self_grant_an_unbounded_expiry():
    morning = context(low="09:30")
    afternoon = context(low="13:00")
    old = replace(price(morning, PriceKind.BEST_ASK, "10.00"),
                  valid_until=at(DAY, "20:00"))
    raises_code("PRICE_QUOTE_STALE", continuous_price_cage,
                afternoon, "BUY", best_ask=old)
    fresh = replace(old, source_as_of=at(DAY, "12:59"),
                    source_quote_time=at(DAY, "12:58"),
                    available_at=at(DAY, "12:59"))
    # A caller cannot choose an expiry beyond the configured evidence age.
    raises_code("PRICE_QUOTE_EXPIRY_TOO_LONG", continuous_price_cage,
                afternoon, "BUY", best_ask=fresh)


def test_latest_trade_uses_fresh_snapshot_time_not_old_trade_time_for_ttl():
    ctx = context(low="13:00")
    old_trade_fresh_snapshot = price(
        ctx, PriceKind.RECENT_TRADE, "10.00", quote_time=at(DAY, "09:35"),
        available=at(DAY, "12:59"),
    )
    old_trade_fresh_snapshot = replace(
        old_trade_fresh_snapshot,
        source_as_of=at(DAY, "12:59"),
        valid_until=at(DAY, "13:04"),
    )
    cage = continuous_price_cage(ctx, "BUY", recent_trade=old_trade_fresh_snapshot)
    assert cage.reference == Decimal("10.00")
    no_latest_semantics = replace(old_trade_fresh_snapshot, snapshot_semantics=None)
    raises_code("PRICE_SNAPSHOT_SEMANTICS_UNKNOWN", continuous_price_cage,
                ctx, "BUY", recent_trade=no_latest_semantics)
    invalid_config = replace(ctx, quote_max_age_s=True)
    raises_code("QUOTE_MAX_AGE_INVALID", phase_for, invalid_config)


def test_continuous_limit_needs_raw_quote_evidence_and_enforces_daily_and_cage():
    ctx = context(low="09:30")
    close = price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00")
    ask = price(ctx, PriceKind.BEST_ASK, "10.00")
    assert validate_limit_price(ctx, "BUY", "10.20", previous_close=close,
                                regime=regime(ctx), best_ask=ask) == Decimal("10.20")
    raises_code("LIMIT_PRICE_OUTSIDE_CONTINUOUS_CAGE", validate_limit_price,
                ctx, "BUY", "10.21", previous_close=close,
                regime=regime(ctx), best_ask=ask)
    raises_code("PRICE_CAGE_REFERENCE_UNKNOWN", continuous_price_cage,
                ctx, "BUY")


def test_no_limit_open_auction_bounds_are_exchange_specific():
    sh = context("600000.SH", low="09:15")
    sz = context("000001.SZ", low="09:15")
    sh_prev = price(sh, PriceKind.PREVIOUS_CLOSE, "10.00")
    sz_prev = price(sz, PriceKind.PREVIOUS_CLOSE, "10.00")
    sh_no_limit = regime(sh, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.RELISTING_FIRST_DAY)
    sz_no_limit = regime(sz, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.RELISTING_FIRST_DAY)
    assert validate_limit_price(sh, "BUY", "5.00", previous_close=sh_prev,
                                regime=sh_no_limit) == Decimal("5.00")
    raises_code("LIMIT_PRICE_BELOW_EXCHANGE_RANGE", validate_limit_price,
                sh, "BUY", "4.99", previous_close=sh_prev, regime=sh_no_limit)
    assert validate_limit_price(sz, "BUY", "1.00", previous_close=sz_prev,
                                regime=sz_no_limit) == Decimal("1.00")
    assert validate_limit_price(sz, "BUY", "90.00", previous_close=sz_prev,
                                regime=sz_no_limit) == Decimal("90.00")
    raises_code("LIMIT_PRICE_ABOVE_EXCHANGE_RANGE", validate_limit_price,
                sz, "BUY", "90.01", previous_close=sz_prev, regime=sz_no_limit)


def test_no_limit_close_auction_fallback_is_sse_only():
    sh = context("600000.SH", low="14:57")
    sz = context("000001.SZ", low="14:57")
    sh_prev = price(sh, PriceKind.PREVIOUS_CLOSE, "10.00")
    sz_prev = price(sz, PriceKind.PREVIOUS_CLOSE, "10.00")
    sh_no_limit = regime(sh, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.RELISTING_FIRST_DAY)
    sz_no_limit = regime(sz, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.RELISTING_FIRST_DAY)
    assert validate_limit_price(sh, "BUY", "11.00", previous_close=sh_prev,
                                regime=sh_no_limit) == Decimal("11.00")
    raises_code("RECENT_TRADE_REQUIRED_FOR_SZ_NO_LIMIT_CLOSE_AUCTION", validate_limit_price,
                sz, "BUY", "10.00", previous_close=sz_prev, regime=sz_no_limit)
    recent = price(sz, PriceKind.RECENT_TRADE, "10.20")
    assert validate_limit_price(sz, "BUY", "11.22", previous_close=sz_prev,
                                regime=sz_no_limit, recent_trade=recent) == Decimal("11.22")


def test_ipo_no_limit_requires_qualified_age_and_unknown_special_regime_fails():
    ctx = context("688001.SH", low="09:15", age=5, listing_date="2026-07-01")
    prev = price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00")
    ipo = regime(ctx, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.IPO_FIRST_FIVE)
    assert validate_limit_price(ctx, "BUY", "100.00", previous_close=prev, regime=ipo) == Decimal("100.00")
    too_old = replace(ctx, security=replace(ctx.security, listing_trading_days=6))
    raises_code("PRICE_REGIME_REASON_MISMATCH", daily_price_band, too_old, prev, regime(too_old,
                PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.IPO_FIRST_FIVE))
    unsupported = regime(ctx, PriceRegime.UNSUPPORTED_SPECIAL)
    raises_code("PRICE_REGIME_SPECIAL_UNSUPPORTED", daily_price_band, ctx, prev, unsupported)


def test_unsupported_exchange_exception_and_unidentified_special_notice_fail_closed():
    ctx = context("600000.SH")
    prev = price(ctx, PriceKind.PREVIOUS_CLOSE, "10.00")
    relisting = regime(ctx, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.RELISTING_FIRST_DAY)
    raises_code("PRICE_REGIME_SPECIAL_RULE_ID_MISSING", daily_price_band,
                ctx, prev, replace(relisting, special_rule_id=None))
    other = regime(ctx, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.OTHER_EXCHANGE_EXCEPTION)
    raises_code("PRICE_REGIME_REASON_UNSUPPORTED", daily_price_band, ctx, prev, other)


@pytest.mark.parametrize("instrument,first,expected", [
    ("600000.SH", "09:29", "SUBMISSION_WINDOW_CLOSED"),
    ("000001.SZ", "09:15", None),
])
def test_fixed_price_submission_open_time_is_exchange_specific(instrument, first, expected):
    ctx = context(instrument, low=first)
    if expected:
        raises_code(expected, validate_submission, ctx, "BUY", "INCREASE", "CLOSING_PRICE")
    else:
        assert validate_submission(ctx, "BUY", "INCREASE", "CLOSING_PRICE").order_kind == "CLOSING_PRICE"
    if instrument == "600000.SH":
        assert validate_submission(context(instrument, low="09:30"),
                                   "BUY", "INCREASE", "CLOSING_PRICE").order_kind == "CLOSING_PRICE"


def test_fixed_price_cancel_is_not_blocked_by_regular_auction_cancel_ban():
    ctx = context("000001.SZ", low="09:20")
    assert validate_cancellation(ctx, "CLOSING_PRICE") == MarketPhase.FIXED_PRICE_ACCEPTANCE
    raises_code("CANCELLATION_NOT_ACCEPTED_IN_AUCTION", validate_cancellation, ctx, "LIMIT")


def test_fixed_price_match_requires_raw_official_close_and_correct_side_relation():
    ctx = context(low="15:05")
    assert phase_for(ctx, "CLOSING_PRICE") == MarketPhase.FIXED_PRICE_MATCH
    close = price(ctx, PriceKind.OFFICIAL_CLOSE, "10.05")
    assert validate_limit_price(ctx, "BUY", "10.05", order_kind=OrderKind.CLOSING_PRICE) == Decimal("10.05")
    assert validate_fixed_price_match(ctx, "BUY", "10.05", close) == Decimal("10.05")
    assert validate_limit_price(ctx, "BUY", "10.04", order_kind=OrderKind.CLOSING_PRICE) == Decimal("10.04")
    raises_code("FIXED_PRICE_LIMIT_BELOW_OFFICIAL_CLOSE", validate_fixed_price_match,
                ctx, "BUY", "10.04", close)
    wrong_time = context(low="15:00")
    raises_code("FIXED_PRICE_MATCH_WINDOW_CLOSED", validate_fixed_price_match,
                wrong_time, "SELL", "10.05", close)
    end_time = context(low="15:30")
    raises_code("FIXED_PRICE_MATCH_WINDOW_CLOSED", validate_fixed_price_match,
                end_time, "SELL", "10.05", close)
    raises_code("CLOCK_PHASE_UNCERTAIN", phase_for,
                context(low="15:04", high="15:06"), "CLOSING_PRICE")


def test_suspended_session_can_submit_fixed_order_but_close_state_must_be_proven():
    halted = context(low="13:00", status="SUSPENDED")
    assert validate_submission(halted, "BUY", "INCREASE", "CLOSING_PRICE").side == "BUY"
    assert validate_limit_price(halted, "BUY", "10.05", order_kind="CLOSING_PRICE") == Decimal("10.05")
    assert validate_cancellation(halted, "CLOSING_PRICE") == MarketPhase.FIXED_PRICE_ACCEPTANCE

    halted_at_close = context(low="15:05", status="SUSPENDED")
    close = price(halted_at_close, PriceKind.OFFICIAL_CLOSE, "10.00")
    raises_code("FIXED_PRICE_SUSPENDED_AT_CLOSE", validate_fixed_price_match,
                halted_at_close, "SELL", "9.99", close)
    raises_code("FIXED_PRICE_SUSPENDED_AT_CLOSE", validate_submission,
                halted_at_close, "BUY", "INCREASE", "CLOSING_PRICE")

    resumed_after_close = context(low="15:05")
    late_only = replace(resumed_after_close, security=replace(
        resumed_after_close.security,
        status_effective_from=at(DAY, "15:01"),
        status_effective_until=at("2026-07-07", "00:00"),
    ))
    close = price(late_only, PriceKind.OFFICIAL_CLOSE, "10.00")
    raises_code("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN", validate_fixed_price_match,
                late_only, "BUY", "10.00", close)
    raises_code("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN", validate_submission,
                replace(late_only, target_date=DAY), "BUY", "INCREASE", "CLOSING_PRICE")


def test_auction_event_requires_exact_event_time_raw_price_and_positive_volume():
    ctx = context(low="09:30")
    event_time = at(DAY, "09:25")
    event_price = price(ctx, PriceKind.OPEN_AUCTION_MATCH, "10.00",
                        source="exchange-auction-event", quote_time=event_time,
                        available=at(DAY, "09:25"))
    event = AuctionMatchEvidence(
        instrument_id=ctx.instrument_id, target_date=DAY, auction=AuctionKind.OPEN,
        event_at=event_time, price=event_price, volume=100, volume_raw="100",
        volume_source_id="exchange-auction-event", volume_source_as_of=event_time,
        volume_available_at=event_time,
    )
    assert validate_auction_match_event(event) == Decimal("10.00")
    with pytest.raises(TypeError):
        AuctionMatchEvidence(**{**event.__dict__, "bar_high": "10.50"})
    raises_code("AUCTION_EVENT_VOLUME_INVALID", validate_auction_match_event,
                replace(event, volume=0, volume_raw="0"))
    raises_code("AUCTION_EVENT_TIME_MISMATCH", validate_auction_match_event,
                replace(event, event_at=at(DAY, "09:24")))


def test_known_status_can_reduce_without_listing_age_but_new_buy_cannot():
    sell_ctx = context(status="ST", age=None)
    assert validate_submission(sell_ctx, "SELL", "REDUCE").side == "SELL"
    raises_code("RISK_STATUS_BUY_FORBIDDEN", validate_submission,
                sell_ctx, "BUY", "INCREASE")


@pytest.mark.parametrize("reason", [SpecialRegimeReason.IPO_FIRST_DAY, SpecialRegimeReason.IPO_FIRST_FIVE])
def test_beijing_ipo_is_exempt_only_on_first_session(reason):
    first = context("920001.BJ", age=1, listing_date=DAY, min_age=1)
    assert daily_price_band(first, None, regime(first, PriceRegime.NO_DAILY_LIMIT, reason)).minimum is None
    second = context("920001.BJ", age=2, listing_date=PREV_DAY, min_age=1)
    prior = price(second, PriceKind.PREVIOUS_CLOSE, "10.00")
    raises_code("PRICE_REGIME_REASON_MISMATCH", daily_price_band, second, prior,
                regime(second, PriceRegime.NO_DAILY_LIMIT, reason))
    band = daily_price_band(second, prior, regime(second))
    assert (band.minimum, band.maximum) == (Decimal("7.00"), Decimal("13.00"))


@pytest.mark.parametrize("symbol", ["600000.SH", "000001.SZ", "688001.SH", "300001.SZ"])
def test_shanghai_and_shenzhen_ipo_exempt_fifth_but_not_sixth_session(symbol):
    for age in (5, 6):
        ctx = context(symbol, age=age, min_age=1)
        exception = regime(ctx, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.IPO_FIRST_FIVE)
        if age == 5:
            assert daily_price_band(ctx, None, exception).maximum is None
        else:
            raises_code("PRICE_REGIME_REASON_MISMATCH", daily_price_band, ctx, None, exception)
    first = context(symbol, age=1, listing_date=DAY, min_age=1)
    raises_code("PRICE_REGIME_REASON_MISMATCH", daily_price_band, first, None,
                regime(first, PriceRegime.NO_DAILY_LIMIT, SpecialRegimeReason.IPO_FIRST_DAY))


def test_research_clock_only_phase_reuses_auction_boundaries():
    from aq_next.execution.ashare_market_rules import regular_auction_phase_at

    phases = [("09:20", MarketPhase.OPEN_AUCTION), ("09:30", MarketPhase.CONTINUOUS),
              ("11:30", MarketPhase.CLOSED), ("13:00", MarketPhase.CONTINUOUS),
              ("14:57", MarketPhase.CLOSE_AUCTION), ("15:00", MarketPhase.CLOSED)]
    for moment, expected in phases:
        assert regular_auction_phase_at(at(DAY, moment)) is expected
        assert phase_for(context(low=moment)) is expected
