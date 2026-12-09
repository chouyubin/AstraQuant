"""Pure, dated A-share market-rule checks for the SOURCE order path.

This module consumes already-qualified directory, calendar, clock, quote and
regime evidence.  It does not fetch data, establish trust, infer exchange state
from a name, or execute/match orders.  In particular, a complete-looking
``CatalogRow`` is not historical state evidence: the current directory schema
does not carry the effective/available provenance this module requires.

Times are interpreted in Asia/Shanghai and windows are half-open.  A bounded
clock must fit wholly inside one applicable window; its midpoint is never used.
The listing-day count is one-based (the first listing session is day 1).

The 2026 exchange rule texts are the SSE 2026-04-24 revision (effective
2026-07-06, https://www.sse.com.cn/lawandrules/sselawsrules2025/fund/trading/c/c_20260424_10817739.shtml)
and SZSE 2026-04-24 revision (https://docs.static.szse.cn/www/lawrules/rule/trade/W020260424690713155663.pdf).
Rule-specific formulas and the limits of this structural evidence consumer
are recorded in the isolated implementation evidence, not inferred from a
provider name.
"""

from __future__ import annotations

import calendar
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
import re
from typing import Any
from zoneinfo import ZoneInfo

from aq_next.execution.lot_rules import QuantityRule, quantity_rule_for
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    canonical_instrument_identity,
)


CN_TZ = ZoneInfo("Asia/Shanghai")
TICK = Decimal("0.01")
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")


class SecurityStatus(str, Enum):
    NORMAL = "NORMAL"
    UNKNOWN = "UNKNOWN"
    ST = "ST"
    DELISTING_RISK = "DELISTING_RISK"
    DELISTED = "DELISTED"
    SUSPENDED = "SUSPENDED"


class OrderSide(str, Enum):
    BUY = "BUY"
    SELL = "SELL"


class OrderEffect(str, Enum):
    INCREASE = "INCREASE"
    REDUCE = "REDUCE"


class OrderKind(str, Enum):
    LIMIT = "LIMIT"
    CLOSING_PRICE = "CLOSING_PRICE"


class MarketPhase(str, Enum):
    CLOSED = "CLOSED"
    OPEN_AUCTION = "OPEN_AUCTION"
    CONTINUOUS = "CONTINUOUS"
    CLOSE_AUCTION = "CLOSE_AUCTION"
    FIXED_PRICE_ACCEPTANCE = "FIXED_PRICE_ACCEPTANCE"
    FIXED_PRICE_MATCH = "FIXED_PRICE_MATCH"


class PriceRegime(str, Enum):
    NORMAL_LIMIT = "NORMAL_LIMIT"
    NO_DAILY_LIMIT = "NO_DAILY_LIMIT"
    UNSUPPORTED_SPECIAL = "UNSUPPORTED_SPECIAL"


class SpecialRegimeReason(str, Enum):
    IPO_FIRST_FIVE = "IPO_FIRST_FIVE"
    IPO_FIRST_DAY = "IPO_FIRST_DAY"
    RELISTING_FIRST_DAY = "RELISTING_FIRST_DAY"
    DELISTING_CONSOLIDATION_FIRST_DAY = "DELISTING_CONSOLIDATION_FIRST_DAY"
    OTHER_EXCHANGE_EXCEPTION = "OTHER_EXCHANGE_EXCEPTION"


class PriceKind(str, Enum):
    PREVIOUS_CLOSE = "PREVIOUS_CLOSE"
    BEST_BID = "BEST_BID"
    BEST_ASK = "BEST_ASK"
    RECENT_TRADE = "RECENT_TRADE"
    OFFICIAL_CLOSE = "OFFICIAL_CLOSE"
    OPEN_AUCTION_MATCH = "OPEN_AUCTION_MATCH"
    CLOSE_AUCTION_MATCH = "CLOSE_AUCTION_MATCH"


class AuctionKind(str, Enum):
    OPEN = "OPEN"
    CLOSE = "CLOSE"


@dataclass(frozen=True)
class CalendarEvidence:
    target_date: str
    is_trading_day: bool | None
    calendar_id: str | None
    source_id: str | None
    source_as_of: str | datetime | None
    available_at: str | datetime | None
    effective_from: str | datetime | None
    effective_until: str | datetime | None


@dataclass(frozen=True)
class SecurityMarketEvidence:
    instrument_id: str
    target_date: str
    status: str | SecurityStatus
    status_source_id: str | None
    status_source_as_of: str | datetime | None
    status_available_at: str | datetime | None
    status_effective_from: str | datetime | None
    status_effective_until: str | datetime | None
    listing_date: str | None
    listing_source_id: str | None
    listing_source_as_of: str | datetime | None
    listing_available_at: str | datetime | None
    listing_effective_at: str | datetime | None
    listing_trading_days: int | None
    listing_calendar_id: str | None
    listing_calendar_source_id: str | None
    listing_calendar_source_as_of: str | datetime | None
    listing_calendar_available_at: str | datetime | None
    listing_calendar_effective_from: str | datetime | None
    listing_calendar_effective_until: str | datetime | None
    # Kept only to make the current producer's weak claim visible in evidence.
    reported_status: str | None = None


@dataclass(frozen=True)
class MarketContext:
    instrument_id: str
    target_date: str
    clock: ClockReading
    knowledge_cutoff: str | datetime
    calendar: CalendarEvidence
    security: SecurityMarketEvidence
    min_listing_trading_days: int
    quote_max_age_s: int


@dataclass(frozen=True)
class PriceEvidence:
    instrument_id: str
    target_date: str
    kind: str | PriceKind
    price: Decimal
    raw_value: str
    price_basis: str
    source_id: str | None
    source_as_of: str | datetime | None
    source_quote_time: str | datetime | None
    available_at: str | datetime | None
    reference_date: str | None
    valid_until: str | datetime | None = None
    snapshot_semantics: str | None = None


@dataclass(frozen=True)
class PriceRegimeEvidence:
    instrument_id: str
    target_date: str
    regime: str | PriceRegime
    reason: str | SpecialRegimeReason | None
    source_id: str | None
    source_as_of: str | datetime | None
    available_at: str | datetime | None
    effective_from: str | datetime | None
    effective_until: str | datetime | None
    special_rule_id: str | None = None


@dataclass(frozen=True)
class PriceRange:
    minimum: Decimal | None
    maximum: Decimal | None
    reason: str


@dataclass(frozen=True)
class PriceBound:
    side: str
    boundary: Decimal
    reference: Decimal
    reference_source_id: str
    formula: str


@dataclass(frozen=True)
class AuctionMatchEvidence:
    instrument_id: str
    target_date: str
    auction: str | AuctionKind
    event_at: str | datetime
    price: PriceEvidence
    volume: int
    volume_raw: str
    volume_source_id: str | None
    volume_source_as_of: str | datetime | None
    volume_available_at: str | datetime | None


@dataclass(frozen=True)
class SubmissionQualification:
    instrument_id: str
    target_date: str
    side: str
    effect: str
    order_kind: str
    phase: MarketPhase
    board: str


@dataclass(frozen=True)
class _Window:
    name: MarketPhase
    start: time
    end: time


_REGULAR_AUCTION_WINDOWS = (
    _Window(MarketPhase.OPEN_AUCTION, time(9, 15), time(9, 25)),
    _Window(MarketPhase.CONTINUOUS, time(9, 30), time(11, 30)),
    _Window(MarketPhase.CONTINUOUS, time(13, 0), time(14, 57)),
    _Window(MarketPhase.CLOSE_AUCTION, time(14, 57), time(15, 0)),
)


@dataclass(frozen=True)
class ContinuousMinuteOpportunity:
    first_start: datetime
    first_end: datetime
    last_start: datetime
    last_end: datetime


def _fail(code: str) -> None:
    raise LedgerError(code)


def _same_instrument(left: Any, right: Any) -> bool:
    if type(left) is not str or type(right) is not str:
        return False
    left_key = canonical_instrument_identity(left)
    right_key = canonical_instrument_identity(right)
    return bool(left_key and right_key and left_key == right_key)


def _enum_value(value: Any, enum_type: type[Enum], code: str) -> str:
    if isinstance(value, enum_type):
        return str(value.value)
    if type(value) is str and value in {item.value for item in enum_type}:
        return value
    _fail(code)


def _target_date(value: Any) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        _fail("MARKET_RULE_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _fail("MARKET_RULE_DATE_INVALID")
    if parsed.isoformat() != value:
        _fail("MARKET_RULE_DATE_INVALID")
    return parsed


def _instant(value: str | datetime | None, code: str) -> datetime:
    if isinstance(value, datetime):
        parsed = value
    elif type(value) is str:
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            _fail(code)
    else:
        _fail(code)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        _fail(code)
    return parsed.astimezone(timezone.utc)


def _clock(context: MarketContext) -> tuple[datetime, datetime, datetime, date]:
    if (type(context) is not MarketContext or not isinstance(context.clock, ClockReading)
            or type(context.security) is not SecurityMarketEvidence
            or type(context.calendar) is not CalendarEvidence):
        _fail("MARKET_CONTEXT_INVALID")
    target = _target_date(context.target_date)
    if not _same_instrument(context.instrument_id, context.security.instrument_id):
        _fail("MARKET_SECURITY_ID_MISMATCH")
    if context.security.target_date != context.target_date:
        _fail("MARKET_SECURITY_DATE_MISMATCH")
    if context.calendar.target_date != context.target_date:
        _fail("MARKET_CALENDAR_DATE_MISMATCH")
    if type(context.min_listing_trading_days) is not int or not 0 <= context.min_listing_trading_days <= 252:
        _fail("LISTING_AGE_THRESHOLD_INVALID")
    if type(context.quote_max_age_s) is not int or not 1 <= context.quote_max_age_s <= 300:
        _fail("QUOTE_MAX_AGE_INVALID")
    low = _instant(context.clock.lower, "CLOCK_UNTRUSTED")
    high = _instant(context.clock.upper, "CLOCK_UNTRUSTED")
    cutoff = _instant(context.knowledge_cutoff, "KNOWLEDGE_CUTOFF_INVALID")
    if low > high or cutoff > low:
        _fail("KNOWLEDGE_CUTOFF_AFTER_CLOCK")
    low_local = low.astimezone(CN_TZ)
    high_local = high.astimezone(CN_TZ)
    if low_local.date() != target or high_local.date() != target:
        _fail("CLOCK_DATE_MISMATCH")
    return low_local, high_local, cutoff, target


def _interval_covers_day(start: datetime, end: datetime, target: date) -> bool:
    local_start = start.astimezone(CN_TZ)
    local_end = end.astimezone(CN_TZ)
    day_start = datetime.combine(target, time.min, CN_TZ)
    day_end = datetime.combine(target + timedelta(days=1), time.min, CN_TZ)
    return local_start <= day_start and local_end >= day_end


def _qualified_interval(
    *,
    source_id: str | None,
    source_as_of: str | datetime | None,
    available_at: str | datetime | None,
    effective_from: str | datetime | None,
    effective_until: str | datetime | None,
    cutoff: datetime,
    low: datetime,
    high: datetime,
    target: date,
    prefix: str,
    whole_day: bool = False,
) -> tuple[datetime, datetime]:
    if type(source_id) is not str or not source_id.strip():
        _fail(f"{prefix}_SOURCE_MISSING")
    as_of = _instant(source_as_of, f"{prefix}_SOURCE_TIME_INVALID")
    available = _instant(available_at, f"{prefix}_AVAILABLE_TIME_INVALID")
    start = _instant(effective_from, f"{prefix}_EFFECTIVE_INTERVAL_INVALID")
    end = _instant(effective_until, f"{prefix}_EFFECTIVE_INTERVAL_INVALID")
    if start >= end or as_of > available or available > cutoff or available > low:
        _fail(f"{prefix}_EVIDENCE_NOT_AVAILABLE")
    if whole_day and not _interval_covers_day(start, end, target):
        _fail(f"{prefix}_EFFECTIVE_DATE_MISMATCH")
    # Status must remain stable across the entire bounded action time.
    if start > low or end <= high:
        _fail(f"{prefix}_CLOCK_NOT_COVERED")
    return as_of, available


def _calendar(context: MarketContext) -> None:
    low, high, cutoff, target = _clock(context)
    evidence = context.calendar
    if type(evidence.is_trading_day) is not bool:
        _fail("MARKET_CALENDAR_UNKNOWN")
    if type(evidence.calendar_id) is not str or not evidence.calendar_id.strip():
        _fail("MARKET_CALENDAR_UNKNOWN")
    _qualified_interval(
        source_id=evidence.source_id,
        source_as_of=evidence.source_as_of,
        available_at=evidence.available_at,
        effective_from=evidence.effective_from,
        effective_until=evidence.effective_until,
        cutoff=cutoff, low=low, high=high, target=target, prefix="MARKET_CALENDAR",
        whole_day=True,
    )
    if not evidence.is_trading_day:
        _fail("MARKET_NOT_TRADING_DAY")


def _security(
    context: MarketContext,
    *,
    for_buy: bool = False,
    allow_suspended_submission: bool = False,
) -> str:
    low, high, cutoff, target = _clock(context)
    evidence = context.security
    if not _same_instrument(evidence.instrument_id, context.instrument_id):
        _fail("MARKET_SECURITY_ID_MISMATCH")
    if evidence.target_date != context.target_date:
        _fail("MARKET_SECURITY_DATE_MISMATCH")
    status = _enum_value(evidence.status, SecurityStatus, "SECURITY_STATUS_UNKNOWN")
    if status == SecurityStatus.UNKNOWN.value:
        _fail("SECURITY_STATUS_UNKNOWN")
    _qualified_interval(
        source_id=evidence.status_source_id,
        source_as_of=evidence.status_source_as_of,
        available_at=evidence.status_available_at,
        effective_from=evidence.status_effective_from,
        effective_until=evidence.status_effective_until,
        cutoff=cutoff, low=low, high=high, target=target, prefix="SECURITY_STATUS",
    )
    if status == SecurityStatus.DELISTED.value:
        _fail("SECURITY_DELISTED")
    if status == SecurityStatus.SUSPENDED.value and not allow_suspended_submission:
        _fail("SECURITY_SUSPENDED")
    if for_buy and status in {SecurityStatus.ST.value, SecurityStatus.DELISTING_RISK.value}:
        _fail("RISK_STATUS_BUY_FORBIDDEN")
    if for_buy:
        _listing_age(context)
    return status


def _listing_age(context: MarketContext) -> int:
    low, high, cutoff, target = _clock(context)
    evidence = context.security
    listing_date = _target_date(evidence.listing_date)
    if listing_date > target:
        _fail("LISTING_DATE_AFTER_TARGET")
    if type(evidence.listing_source_id) is not str or not evidence.listing_source_id.strip():
        _fail("LISTING_EVIDENCE_UNKNOWN")
    listing_as_of = _instant(evidence.listing_source_as_of, "LISTING_SOURCE_TIME_INVALID")
    listing_available = _instant(evidence.listing_available_at, "LISTING_AVAILABLE_TIME_INVALID")
    listing_effective = _instant(evidence.listing_effective_at, "LISTING_EFFECTIVE_TIME_INVALID")
    if (
        listing_as_of > listing_available or listing_available > cutoff or listing_available > low
        or listing_effective > low
        or listing_effective.astimezone(CN_TZ).date() != listing_date
    ):
        _fail("LISTING_EVIDENCE_NOT_AVAILABLE")
    if (
        type(evidence.listing_trading_days) is not int or evidence.listing_trading_days < 1
        or type(evidence.listing_calendar_id) is not str or not evidence.listing_calendar_id.strip()
    ):
        _fail("LISTING_AGE_UNKNOWN")
    _qualified_interval(
        source_id=evidence.listing_calendar_source_id,
        source_as_of=evidence.listing_calendar_source_as_of,
        available_at=evidence.listing_calendar_available_at,
        effective_from=evidence.listing_calendar_effective_from,
        effective_until=evidence.listing_calendar_effective_until,
        cutoff=cutoff, low=low, high=high, target=target, prefix="LISTING_AGE_CALENDAR",
        whole_day=True,
    )
    return evidence.listing_trading_days


def _calendar_month_deadline(listing_date: date, months: int) -> date | None:
    """Advance by whole calendar months, clamping to the target month's end."""
    month_index = listing_date.year * 12 + listing_date.month - 1 + months
    year, zero_based_month = divmod(month_index, 12)
    month = zero_based_month + 1
    if year > date.max.year:
        return None
    day = min(listing_date.day, calendar.monthrange(year, month)[1])
    return date(year, month, day)


def _quantity_rule(context: MarketContext, order_kind: str | OrderKind = OrderKind.LIMIT) -> QuantityRule:
    kind = _enum_value(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED")
    try:
        return quantity_rule_for(context.instrument_id, context.target_date, order_kind=kind)
    except LedgerError:
        raise
    except (TypeError, ValueError):
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")


def _windows(context: MarketContext, kind: OrderKind) -> tuple[_Window, ...]:
    if kind == OrderKind.CLOSING_PRICE:
        board = _quantity_rule(context, kind).board
        # This classification is submission/cancellation acceptance, not a
        # claim that a closing-price match occurs in the same interval.
        if board in {"SH_MAIN", "STAR"}:
            morning = (_Window(MarketPhase.FIXED_PRICE_ACCEPTANCE, time(9, 30), time(11, 30)),)
        else:
            morning = (_Window(MarketPhase.FIXED_PRICE_ACCEPTANCE, time(9, 15), time(11, 30)),)
        return morning + (_Window(MarketPhase.FIXED_PRICE_ACCEPTANCE, time(13, 0), time(15, 30)),)
    return _REGULAR_AUCTION_WINDOWS


def regular_auction_phase_at(moment: datetime) -> MarketPhase:
    """Classify the Shanghai clock time for research, not a trading-calendar grant."""
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("A timezone-aware market time is required")
    local_time = moment.astimezone(CN_TZ).time()
    return next((window.name for window in _REGULAR_AUCTION_WINDOWS
                 if window.start <= local_time < window.end), MarketPhase.CLOSED)


def _window_status(context: MarketContext, windows: tuple[_Window, ...]) -> tuple[MarketPhase, datetime, datetime]:
    _calendar(context)
    low, high, _, target = _clock(context)
    low_t, high_t = low.timetz().replace(tzinfo=None), high.timetz().replace(tzinfo=None)
    for window in windows:
        if window.start <= low_t and high_t < window.end:
            return window.name, low, high
    intersects = any(low_t < window.end and high_t >= window.start for window in windows)
    if intersects:
        _fail("CLOCK_PHASE_UNCERTAIN")
    return MarketPhase.CLOSED, low, high


def phase_for(context: MarketContext, order_kind: str | OrderKind = OrderKind.LIMIT) -> MarketPhase:
    """Return an exchange phase only when the complete bounded clock fits it."""
    kind = OrderKind(_enum_value(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED"))
    _quantity_rule(context, kind)
    phase, _, _ = _window_status(context, _windows(context, kind))
    if kind == OrderKind.CLOSING_PRICE and phase == MarketPhase.FIXED_PRICE_ACCEPTANCE:
        low, high, _, _ = _clock(context)
        low_t, high_t = low.timetz().replace(tzinfo=None), high.timetz().replace(tzinfo=None)
        start, end = time(15, 5), time(15, 30)
        if start <= low_t and high_t < end:
            return MarketPhase.FIXED_PRICE_MATCH
        if low_t < end and high_t >= start:
            _fail("CLOCK_PHASE_UNCERTAIN")
    return phase


def continuous_minute_bar_opportunity(
    accepted_at: str | datetime, freeze_at: str | datetime, target_date: str,
) -> ContinuousMinuteOpportunity:
    """Return the first and last whole continuous minute bars in an order window.

    A complete source interval must start strictly after durable acceptance
    and end strictly before the order freeze. The exchange's afternoon
    continuous session ends at 14:57; order freeze and settlement remain
    independent caller-supplied times.
    """
    target = _target_date(target_date)
    accepted = _instant(accepted_at, "CONTINUOUS_BAR_TIME_INVALID").astimezone(CN_TZ)
    freeze = _instant(freeze_at, "CONTINUOUS_BAR_TIME_INVALID").astimezone(CN_TZ)
    if accepted.date() != target or freeze.date() != target or accepted >= freeze:
        _fail("NO_PARTIAL_REFERENCE_OPPORTUNITY")
    segments = (
        (time(9, 30), time(11, 30)),
        (time(13, 0), time(14, 57)),
    )
    starts: list[tuple[datetime, datetime]] = []
    for segment_start, segment_end in segments:
        start = datetime.combine(target, segment_start, CN_TZ)
        end = datetime.combine(target, segment_end, CN_TZ)
        while start + timedelta(seconds=60) <= end:
            bar_end = start + timedelta(seconds=60)
            if start > accepted and bar_end < freeze:
                starts.append((start, bar_end))
            start += timedelta(seconds=60)
    if not starts:
        _fail("NO_PARTIAL_REFERENCE_OPPORTUNITY")
    return ContinuousMinuteOpportunity(
        first_start=starts[0][0], first_end=starts[0][1],
        last_start=starts[-1][0], last_end=starts[-1][1],
    )


def validate_continuous_minute_bar(
    *,
    target_date: str,
    bar_start: str | datetime,
    bar_end: str | datetime,
    occurred_at: str | datetime,
    source_quote_time: str | datetime,
    available_at: str | datetime,
    accepted_at: str | datetime,
    freeze_at: str | datetime,
    phase_contract_id: str,
    rule_version: str,
    volume_unit: str,
    price_basis: str,
    timestamp_basis: str,
    interval_seconds: int,
) -> tuple[datetime, datetime]:
    """Validate the /7 raw, share-denominated, complete continuous minute bar."""
    from aq_next.persistence.ledger import (
        PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        PAPER_CONTINUOUS_BAR_RULE_VERSION,
        PAPER_SIMULATION_REFERENCE_SECONDS,
    )

    if (
        phase_contract_id != PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID
        or rule_version != PAPER_CONTINUOUS_BAR_RULE_VERSION
        or volume_unit != "SHARE" or price_basis != "RAW"
        or timestamp_basis != "END"
        or type(interval_seconds) is not int
        or interval_seconds != PAPER_SIMULATION_REFERENCE_SECONDS
    ):
        _fail("CONTINUOUS_BAR_SOURCE_CONTRACT_INVALID")
    target = _target_date(target_date)
    try:
        start = _instant(bar_start, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        end = _instant(bar_end, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        occurred = _instant(occurred_at, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        quoted = _instant(source_quote_time, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        available = _instant(available_at, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        accepted = _instant(accepted_at, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
        freeze = _instant(freeze_at, "CONTINUOUS_BAR_EVIDENCE_INVALID").astimezone(CN_TZ)
    except (TypeError, ValueError, AttributeError):
        _fail("CONTINUOUS_BAR_EVIDENCE_INVALID")
    if (
        start.date() != target or end.date() != target
        or start.second != 0 or start.microsecond != 0
        or end.second != 0 or end.microsecond != 0
        or end - start != timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
        or occurred != end or quoted != end or available < end
        or start <= accepted or end >= freeze
    ):
        _fail("CONTINUOUS_BAR_EVIDENCE_INVALID")
    start_time = start.timetz().replace(tzinfo=None)
    end_time = end.timetz().replace(tzinfo=None)
    in_morning = time(9, 30) <= start_time and end_time <= time(11, 30)
    in_afternoon = time(13, 0) <= start_time and end_time <= time(14, 57)
    if not (in_morning or in_afternoon):
        _fail("CONTINUOUS_BAR_PHASE_INVALID")
    return start, end


def _side_effect(side: str | OrderSide, effect: str | OrderEffect) -> tuple[str, str]:
    side_value = _enum_value(side, OrderSide, "ORDER_SIDE_INVALID")
    effect_value = _enum_value(effect, OrderEffect, "ORDER_EFFECT_INVALID")
    expected = OrderEffect.INCREASE.value if side_value == OrderSide.BUY.value else OrderEffect.REDUCE.value
    if effect_value != expected:
        _fail("ORDER_SIDE_EFFECT_MISMATCH")
    return side_value, effect_value


def validate_submission(
    context: MarketContext,
    side: str | OrderSide,
    effect: str | OrderEffect,
    order_kind: str | OrderKind = OrderKind.LIMIT,
    *,
    fixed_price_close_status: SecurityMarketEvidence | None = None,
    allow_suspended_fixed_price_submission: bool = False,
    minimum_listing_calendar_months: int | None = None,
) -> SubmissionQualification:
    """Qualify a side-bound new order inside its exchange acceptance window."""
    side_value, effect_value = _side_effect(side, effect)
    kind_value = _enum_value(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED")
    kind = OrderKind(kind_value)
    _calendar(context)
    status = _security(
        context,
        for_buy=side_value == OrderSide.BUY.value,
        allow_suspended_submission=kind == OrderKind.CLOSING_PRICE,
    )
    rule = _quantity_rule(context, kind)
    phase, _, _ = _window_status(context, _windows(context, kind))
    if phase == MarketPhase.CLOSED:
        _fail("SUBMISSION_WINDOW_CLOSED")
    if kind == OrderKind.CLOSING_PRICE:
        _, high, _, _ = _clock(context)
        if high.timetz().replace(tzinfo=None) >= time(15, 0):
            _fixed_price_close_state(
                context,
                status_evidence=fixed_price_close_status,
                allow_suspended=allow_suspended_fixed_price_submission,
            )
        elif fixed_price_close_status is not None:
            _fail("FIXED_PRICE_CLOSE_STATUS_NOT_APPLICABLE")
    if side_value == OrderSide.BUY.value:
        if _listing_age(context) < context.min_listing_trading_days:
            _fail("NEW_LISTING_MINIMUM_AGE_NOT_MET")
        if minimum_listing_calendar_months is not None:
            if (
                isinstance(minimum_listing_calendar_months, bool)
                or type(minimum_listing_calendar_months) is not int
                or not 1 <= minimum_listing_calendar_months <= 120
            ):
                _fail("LISTING_AGE_POLICY_INVALID")
            listing_date = _target_date(context.security.listing_date)
            target = _target_date(context.target_date)
            deadline = _calendar_month_deadline(
                listing_date, minimum_listing_calendar_months,
            )
            if deadline is None or target < deadline:
                _fail("NEW_LISTING_CALENDAR_AGE_NOT_MET")
    return SubmissionQualification(context.instrument_id, context.target_date, side_value,
                                   effect_value, kind_value, phase, rule.board)


def validate_cancellation(
    context: MarketContext,
    order_kind: str | OrderKind = OrderKind.LIMIT,
) -> MarketPhase:
    """Qualify cancel acceptance; fixed-price orders do not use auction bans."""
    kind_value = _enum_value(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED")
    kind = OrderKind(kind_value)
    _quantity_rule(context, kind)
    phase, low, high = _window_status(context, _windows(context, kind))
    if phase == MarketPhase.CLOSED:
        _fail("CANCELLATION_WINDOW_CLOSED")
    if kind == OrderKind.LIMIT:
        for start, end in ((time(9, 20), time(9, 25)), (time(14, 57), time(15, 0))):
            if low.timetz().replace(tzinfo=None) < end and high.timetz().replace(tzinfo=None) >= start:
                _fail("CANCELLATION_NOT_ACCEPTED_IN_AUCTION")
    return phase


def _evidence_price(
    context: MarketContext,
    evidence: PriceEvidence,
    allowed_kinds: set[str],
) -> Decimal:
    low, high, cutoff, target = _clock(context)
    if type(evidence) is not PriceEvidence:
        _fail("PRICE_EVIDENCE_MISSING")
    if not _same_instrument(evidence.instrument_id, context.instrument_id):
        _fail("PRICE_INSTRUMENT_ID_MISMATCH")
    if evidence.target_date != context.target_date:
        _fail("PRICE_DATE_MISMATCH")
    kind = _enum_value(evidence.kind, PriceKind, "PRICE_KIND_INVALID")
    if kind not in allowed_kinds:
        _fail("PRICE_KIND_MISMATCH")
    if type(evidence.price) is not Decimal or not evidence.price.is_finite() or evidence.price <= 0:
        _fail("PRICE_VALUE_INVALID")
    if type(evidence.raw_value) is not str or type(evidence.price_basis) is not str or evidence.price_basis != "RAW":
        _fail("PRICE_RAW_IDENTITY_MISSING")
    try:
        raw = Decimal(evidence.raw_value)
    except Exception:
        _fail("PRICE_RAW_IDENTITY_INVALID")
    if raw != evidence.price or not _tick_aligned(raw):
        _fail("PRICE_RAW_IDENTITY_MISMATCH")
    if type(evidence.source_id) is not str or not evidence.source_id.strip():
        _fail("PRICE_SOURCE_MISSING")
    source_as_of = _instant(evidence.source_as_of, "PRICE_SOURCE_TIME_INVALID")
    quote_time = _instant(evidence.source_quote_time, "PRICE_QUOTE_TIME_INVALID")
    available = _instant(evidence.available_at, "PRICE_AVAILABLE_TIME_INVALID")
    if source_as_of < quote_time or available < source_as_of or available > cutoff or available > low:
        _fail("PRICE_EVIDENCE_NOT_AVAILABLE")
    if kind == PriceKind.PREVIOUS_CLOSE.value:
        ref_date = _target_date(evidence.reference_date)
        if ref_date >= target or quote_time.astimezone(CN_TZ).date() != ref_date:
            _fail("PREVIOUS_CLOSE_DATE_INVALID")
    elif kind == PriceKind.OFFICIAL_CLOSE.value:
        if (evidence.reference_date != context.target_date
                or quote_time.astimezone(CN_TZ).date() != target
                or quote_time.astimezone(CN_TZ).time().replace(tzinfo=None) != time(15, 0)):
            _fail("OFFICIAL_CLOSE_DATE_INVALID")
    else:
        if evidence.reference_date != context.target_date or quote_time.astimezone(CN_TZ).date() != target:
            _fail("PRICE_SESSION_DATE_INVALID")
        expected_semantics = {
            PriceKind.BEST_BID.value: "CURRENT_BEST_BID",
            PriceKind.BEST_ASK.value: "CURRENT_BEST_ASK",
            PriceKind.RECENT_TRADE.value: "LATEST_TRADE_AS_OF",
        }.get(kind)
        if expected_semantics is None or evidence.snapshot_semantics != expected_semantics:
            _fail("PRICE_SNAPSHOT_SEMANTICS_UNKNOWN")
        expiry = _instant(evidence.valid_until, "PRICE_QUOTE_EXPIRY_MISSING")
        max_age = timedelta(seconds=context.quote_max_age_s)
        if high.astimezone(timezone.utc) - source_as_of > max_age:
            _fail("PRICE_QUOTE_STALE")
        if expiry > source_as_of + max_age:
            _fail("PRICE_QUOTE_EXPIRY_TOO_LONG")
        if expiry <= quote_time or high.astimezone(timezone.utc) >= expiry:
            _fail("PRICE_QUOTE_EXPIRED")
    return evidence.price


def validate_official_close(
    context: MarketContext,
    evidence: PriceEvidence,
) -> Decimal:
    """Validate a same-session RAW official close without implying a match."""
    if type(context) is not MarketContext:
        _fail("MARKET_CONTEXT_INVALID")
    _calendar(context)
    return _evidence_price(context, evidence, {PriceKind.OFFICIAL_CLOSE.value})


def _regime(context: MarketContext, evidence: PriceRegimeEvidence) -> tuple[str, str | None]:
    low, high, cutoff, target = _clock(context)
    if type(evidence) is not PriceRegimeEvidence:
        _fail("PRICE_REGIME_UNKNOWN")
    if not _same_instrument(evidence.instrument_id, context.instrument_id) or evidence.target_date != context.target_date:
        _fail("PRICE_REGIME_BINDING_MISMATCH")
    regime = _enum_value(evidence.regime, PriceRegime, "PRICE_REGIME_UNKNOWN")
    _qualified_interval(
        source_id=evidence.source_id, source_as_of=evidence.source_as_of,
        available_at=evidence.available_at, effective_from=evidence.effective_from,
        effective_until=evidence.effective_until, cutoff=cutoff, low=low,
        high=high, target=target, prefix="PRICE_REGIME",
    )
    reason = None
    if evidence.reason is not None:
        reason = _enum_value(evidence.reason, SpecialRegimeReason, "PRICE_REGIME_REASON_UNSUPPORTED")
    if regime == PriceRegime.UNSUPPORTED_SPECIAL.value:
        _fail("PRICE_REGIME_SPECIAL_UNSUPPORTED")
    if regime == PriceRegime.NO_DAILY_LIMIT.value:
        if reason is None:
            _fail("PRICE_REGIME_REASON_UNSUPPORTED")
        if reason in {SpecialRegimeReason.IPO_FIRST_FIVE.value, SpecialRegimeReason.IPO_FIRST_DAY.value}:
            # Resolve the certified board by target date; never infer it from a bare prefix.
            # BSE 3.3.12: only the first public-offering session (both rule versions).
            # SSE/SZSE: five sessions within the certified registration-era rules.
            dated_rule = quantity_rule_for(context.instrument_id, target.isoformat(), allow_history=True)
            if dated_rule.board == "BSE":
                # Accept the legacy input tag on day 1 only; normalize the internal reason.
                reason = SpecialRegimeReason.IPO_FIRST_DAY.value
                allowed_sessions = 1
            elif reason == SpecialRegimeReason.IPO_FIRST_FIVE.value and dated_rule.board in {
                "SH_MAIN", "STAR", "SZ_MAIN", "CHINEXT",
            }:
                allowed_sessions = 5
            else:
                _fail("PRICE_REGIME_REASON_MISMATCH")
            if _listing_age(context) > allowed_sessions:
                _fail("PRICE_REGIME_REASON_MISMATCH")
        elif reason not in {
            SpecialRegimeReason.RELISTING_FIRST_DAY.value,
            SpecialRegimeReason.DELISTING_CONSOLIDATION_FIRST_DAY.value,
        }:
            _fail("PRICE_REGIME_REASON_UNSUPPORTED")
        if reason in {
            SpecialRegimeReason.RELISTING_FIRST_DAY.value,
            SpecialRegimeReason.DELISTING_CONSOLIDATION_FIRST_DAY.value,
        } and (type(evidence.special_rule_id) is not str or not evidence.special_rule_id.strip()):
            _fail("PRICE_REGIME_SPECIAL_RULE_ID_MISSING")
    elif reason is not None:
        _fail("PRICE_REGIME_REASON_MISMATCH")
    return regime, reason


def _round_tick(value: Decimal) -> Decimal:
    return value.quantize(TICK, rounding=ROUND_HALF_UP)


def _pct_band(reference: Decimal, lower_pct: Decimal | None, upper_pct: Decimal, *, tick: Decimal = TICK) -> PriceRange:
    lower = None
    if lower_pct is not None:
        lower_raw = reference * lower_pct
        lower = lower_raw.quantize(tick, rounding=ROUND_HALF_UP)
        if abs(lower_raw - reference) < tick:
            lower = max(tick, reference - tick)
        if lower < tick:
            lower = tick
    upper_raw = reference * upper_pct
    upper = upper_raw.quantize(tick, rounding=ROUND_HALF_UP)
    if abs(upper_raw - reference) < tick:
        upper = reference + tick
    if upper < tick:
        upper = tick
    return PriceRange(lower, upper, "EXCHANGE_EFFECTIVE_PRICE_RANGE")


def board_daily_price_band(
    previous_close: Decimal, board: str, target_date: str, security_status: str,
    *, tick: Decimal = TICK,
) -> PriceRange | None:
    if board == "ETF":
        return None  # ETF bands depend on the specific underlying and fund rules.
    if board == "BSE":
        fraction = Decimal("0.30")
    elif board in {"SH_MAIN", "SZ_MAIN"}:
        risk_warning = security_status in {"ST", "DELISTING_RISK"}
        fraction = Decimal("0.05") if risk_warning and target_date < "2026-07-06" else Decimal("0.10")
    else:
        fraction = Decimal("0.20")
    return _pct_band(previous_close, Decimal(1) - fraction, Decimal(1) + fraction, tick=tick)


def daily_price_band(
    context: MarketContext,
    previous_close: PriceEvidence | None,
    regime: PriceRegimeEvidence,
) -> PriceRange:
    """Compute the dated daily band; unsupported special regimes fail closed."""
    _calendar(context)
    status = _security(context)
    rule = quantity_rule_for(context.instrument_id, context.target_date, allow_history=True)
    regime_value, _ = _regime(context, regime)
    if regime_value == PriceRegime.NO_DAILY_LIMIT.value:
        return PriceRange(None, None, "NO_DAILY_LIMIT_QUALIFIED")
    if previous_close is None:
        _fail("PREVIOUS_CLOSE_REQUIRED_FOR_DAILY_BAND")
    prior = _evidence_price(context, previous_close, {PriceKind.PREVIOUS_CLOSE.value})
    band = board_daily_price_band(prior, rule.board, context.target_date, status)
    if band is None:
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    return band


def _select_reference(
    context: MarketContext,
    side: str,
    best_bid: PriceEvidence | None,
    best_ask: PriceEvidence | None,
    recent_trade: PriceEvidence | None,
    previous_close: PriceEvidence | None,
) -> PriceEvidence:
    if side == OrderSide.BUY.value:
        candidates = (
            (best_ask, {PriceKind.BEST_ASK.value}),
            (best_bid, {PriceKind.BEST_BID.value}),
            (recent_trade, {PriceKind.RECENT_TRADE.value}),
            (previous_close, {PriceKind.PREVIOUS_CLOSE.value}),
        )
    else:
        candidates = (
            (best_bid, {PriceKind.BEST_BID.value}),
            (best_ask, {PriceKind.BEST_ASK.value}),
            (recent_trade, {PriceKind.RECENT_TRADE.value}),
            (previous_close, {PriceKind.PREVIOUS_CLOSE.value}),
        )
    for candidate, allowed in candidates:
        if candidate is not None:
            _evidence_price(context, candidate, allowed)
            return candidate
    _fail("PRICE_CAGE_REFERENCE_UNKNOWN")


def continuous_price_cage(
    context: MarketContext,
    side: str | OrderSide,
    *,
    best_bid: PriceEvidence | None = None,
    best_ask: PriceEvidence | None = None,
    recent_trade: PriceEvidence | None = None,
    previous_close: PriceEvidence | None = None,
) -> PriceBound:
    """Return the side-specific continuous-auction price-cage boundary."""
    side_value = _enum_value(side, OrderSide, "ORDER_SIDE_INVALID")
    _calendar(context)
    _security(context, for_buy=side_value == OrderSide.BUY.value)
    phase = phase_for(context)
    if phase != MarketPhase.CONTINUOUS:
        _fail("CONTINUOUS_PRICE_CAGE_OUTSIDE_SESSION")
    rule = _quantity_rule(context)
    reference_evidence = _select_reference(context, side_value, best_bid, best_ask, recent_trade, previous_close)
    reference = _evidence_price(context, reference_evidence, {PriceKind(_enum_value(reference_evidence.kind, PriceKind, "PRICE_KIND_INVALID")).value})
    if rule.board == "STAR":
        pct = Decimal("0.02")
        tick_step = Decimal(0)
    elif rule.board == "BSE":
        pct = Decimal("0.05")  # BSE Trading Rules 3.3.13: 105%/95% or 10 ticks.
        tick_step = TICK * 10
    else:
        pct = Decimal("0.02")
        tick_step = TICK * 10
    if side_value == OrderSide.BUY.value:
        pct_limit = reference * (Decimal(1) + pct)
        tick_limit = reference + tick_step
        if rule.board == "STAR" and abs(pct_limit - reference) < TICK:
            boundary = reference + TICK
        else:
            boundary = _round_tick(max(pct_limit, tick_limit))
        formula = "STAR_102_PERCENT" if rule.board == "STAR" else "MAX_102_PERCENT_OR_PLUS_10_TICKS"
    else:
        pct_limit = reference * (Decimal(1) - pct)
        tick_limit = reference - tick_step
        if rule.board == "STAR" and abs(reference - pct_limit) < TICK:
            boundary = max(TICK, reference - TICK)
        else:
            boundary = _round_tick(min(pct_limit, tick_limit))
        boundary = max(TICK, boundary)
        formula = "STAR_98_PERCENT" if rule.board == "STAR" else "MIN_98_PERCENT_OR_MINUS_10_TICKS"
    return PriceBound(side_value, boundary, reference, reference_evidence.source_id or "", formula)


def _exchange(context: MarketContext) -> str:
    return {
        "SH_MAIN": "SH", "STAR": "SH", "SZ_MAIN": "SZ",
        "CHINEXT": "SZ", "BSE": "BJ",
    }[_quantity_rule(context).board]


def _no_limit_auction_range(
    context: MarketContext,
    side: str,
    phase: MarketPhase,
    previous_close: PriceEvidence | None,
    recent_trade: PriceEvidence | None,
) -> PriceRange:
    board = _quantity_rule(context).board
    if board == "BSE":
        # BSE 3.3.13's price cage applies in continuous auction, not call auctions.
        return PriceRange(None, None, "BSE_CALL_AUCTION_CAGE_NOT_APPLICABLE")
    if board == "STAR":
        # SSE STAR Rule 6.8 exempts call-auction/suspension phases from cage/range.
        return PriceRange(None, None, "STAR_CALL_AUCTION_RANGE_EXEMPT")
    if phase == MarketPhase.OPEN_AUCTION:
        if previous_close is None:
            _fail("PREVIOUS_CLOSE_REQUIRED_FOR_OPEN_AUCTION")
        ref = _evidence_price(context, previous_close, {PriceKind.PREVIOUS_CLOSE.value})
        if _exchange(context) == "SH":
            # SSE Rule 3.3.15(a): 50%-900% of prior close.
            return _pct_band(ref, Decimal("0.50"), Decimal("9.00"))
        # SZSE Rule 3.3.17(a) states only an upper limit of 900%.
        return _pct_band(ref, None, Decimal("9.00"))
    if phase == MarketPhase.CLOSE_AUCTION:
        exchange = _exchange(context)
        if recent_trade is None:
            if exchange == "SZ":
                _fail("RECENT_TRADE_REQUIRED_FOR_SZ_NO_LIMIT_CLOSE_AUCTION")
            if previous_close is None:
                _fail("PREVIOUS_CLOSE_REQUIRED_FOR_SH_NO_LIMIT_CLOSE_AUCTION")
            # SSE Rule 3.3.15: absent a trade, previous close is the latest trade.
            ref = _evidence_price(context, previous_close, {PriceKind.PREVIOUS_CLOSE.value})
        else:
            ref = _evidence_price(context, recent_trade, {PriceKind.RECENT_TRADE.value})
        return _pct_band(ref, Decimal("0.90"), Decimal("1.10"))
    _fail("NO_LIMIT_AUCTION_PHASE_UNSUPPORTED")


def _price_value(value: Decimal | str) -> Decimal:
    if type(value) is Decimal:
        parsed = value
    elif type(value) is str:
        try:
            parsed = Decimal(value)
        except Exception:
            _fail("LIMIT_PRICE_INVALID")
    else:
        _fail("LIMIT_PRICE_INVALID")
    if not parsed.is_finite() or parsed <= 0 or not _tick_aligned(parsed):
        _fail("LIMIT_PRICE_INVALID")
    return parsed


def _tick_aligned(value: Decimal) -> bool:
    try:
        return value.quantize(TICK, rounding=ROUND_HALF_UP) == value
    except ArithmeticError:
        return False


def _price_matches(value: Decimal, band: PriceRange) -> None:
    if band.minimum is not None and value < band.minimum:
        _fail("LIMIT_PRICE_BELOW_EXCHANGE_RANGE")
    if band.maximum is not None and value > band.maximum:
        _fail("LIMIT_PRICE_ABOVE_EXCHANGE_RANGE")


def _fixed_match_window(context: MarketContext) -> None:
    _calendar(context)
    low, high, _, _ = _clock(context)
    start, end = time(15, 5), time(15, 30)
    low_t, high_t = low.timetz().replace(tzinfo=None), high.timetz().replace(tzinfo=None)
    if start <= low_t and high_t < end:
        return
    if low_t < end and high_t >= start:
        _fail("CLOCK_PHASE_UNCERTAIN")
    _fail("FIXED_PRICE_MATCH_WINDOW_CLOSED")


def _fixed_price_close_state(
    context: MarketContext,
    *,
    status_evidence: SecurityMarketEvidence | None = None,
    allow_suspended: bool = False,
) -> None:
    """Require qualified status evidence for the exact 15:00 suspension check.

    Submission callers separately validate the security's current status over
    their bounded action clock. The historical 15:00 status may have ended
    before that action (for example, a SZSE security suspended at 15:00 and
    resumed at 15:10), so it must not be forced to cover both intervals.
    """
    low, _high, cutoff, target = _clock(context)
    evidence = context.security if status_evidence is None else status_evidence
    if (
        type(evidence) is not SecurityMarketEvidence
        or not _same_instrument(evidence.instrument_id, context.instrument_id)
        or evidence.target_date != context.target_date
    ):
        _fail("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN")
    status = _enum_value(evidence.status, SecurityStatus, "SECURITY_STATUS_UNKNOWN")
    if status == SecurityStatus.UNKNOWN.value:
        _fail("SECURITY_STATUS_UNKNOWN")
    if type(evidence.status_source_id) is not str or not evidence.status_source_id.strip():
        _fail("SECURITY_STATUS_SOURCE_MISSING")
    as_of = _instant(evidence.status_source_as_of, "SECURITY_STATUS_SOURCE_TIME_INVALID")
    available = _instant(evidence.status_available_at, "SECURITY_STATUS_AVAILABLE_TIME_INVALID")
    start = _instant(evidence.status_effective_from, "SECURITY_STATUS_EFFECTIVE_INTERVAL_INVALID")
    end = _instant(evidence.status_effective_until, "SECURITY_STATUS_EFFECTIVE_INTERVAL_INVALID")
    close = datetime.combine(target, time(15, 0), CN_TZ).astimezone(timezone.utc)
    if start >= end or as_of > available or available > cutoff or available > low.astimezone(timezone.utc):
        _fail("SECURITY_STATUS_EVIDENCE_NOT_AVAILABLE")
    if not start <= close < end:
        _fail("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN")
    if status == SecurityStatus.SUSPENDED.value and not allow_suspended:
        _fail("FIXED_PRICE_SUSPENDED_AT_CLOSE")


def validate_limit_price(
    context: MarketContext,
    side: str | OrderSide,
    limit_price: Decimal | str,
    *,
    order_kind: str | OrderKind = OrderKind.LIMIT,
    previous_close: PriceEvidence | None = None,
    regime: PriceRegimeEvidence | None = None,
    best_bid: PriceEvidence | None = None,
    best_ask: PriceEvidence | None = None,
    recent_trade: PriceEvidence | None = None,
    fixed_price_close_status: SecurityMarketEvidence | None = None,
    allow_suspended_at_close_for_submission: bool = False,
) -> Decimal:
    """Validate an ordinary limit or a daytime closing-price submission.

    Closing-price orders are checked only for tick/value and their acceptance
    window here.  The future official close belongs to
    ``validate_fixed_price_match``.
    """
    side_value = _enum_value(side, OrderSide, "ORDER_SIDE_INVALID")
    kind = OrderKind(_enum_value(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED"))
    value = _price_value(limit_price)
    _calendar(context)
    _security(context, for_buy=side_value == OrderSide.BUY.value,
              allow_suspended_submission=kind == OrderKind.CLOSING_PRICE)
    _quantity_rule(context, kind)
    if kind == OrderKind.CLOSING_PRICE:
        # The official close is not known at the order's daytime submission.
        # This validates only the submitted limit and the acceptance window.
        phase, _, _ = _window_status(context, _windows(context, OrderKind.CLOSING_PRICE))
        if phase == MarketPhase.CLOSED:
            _fail("SUBMISSION_WINDOW_CLOSED")
        _, high, _, _ = _clock(context)
        if high.timetz().replace(tzinfo=None) >= time(15, 0):
            _fixed_price_close_state(
                context,
                status_evidence=fixed_price_close_status,
                allow_suspended=allow_suspended_at_close_for_submission,
            )
        return value

    phase = phase_for(context, OrderKind.LIMIT)
    if phase not in {MarketPhase.OPEN_AUCTION, MarketPhase.CONTINUOUS, MarketPhase.CLOSE_AUCTION}:
        _fail("LIMIT_PRICE_SESSION_CLOSED")
    if regime is None:
        _fail("PRICE_BAND_EVIDENCE_MISSING")
    daily = daily_price_band(context, previous_close, regime)
    regime_value, _ = _regime(context, regime)
    if regime_value == PriceRegime.NO_DAILY_LIMIT.value:
        if phase == MarketPhase.CONTINUOUS:
            cage = continuous_price_cage(context, side_value, best_bid=best_bid, best_ask=best_ask,
                                         recent_trade=recent_trade, previous_close=previous_close)
            if side_value == OrderSide.BUY.value and value > cage.boundary:
                _fail("LIMIT_PRICE_OUTSIDE_CONTINUOUS_CAGE")
            if side_value == OrderSide.SELL.value and value < cage.boundary:
                _fail("LIMIT_PRICE_OUTSIDE_CONTINUOUS_CAGE")
        else:
            band = _no_limit_auction_range(context, side_value, phase, previous_close, recent_trade)
            _price_matches(value, band)
        return value
    _price_matches(value, daily)
    if phase == MarketPhase.CONTINUOUS:
        cage = continuous_price_cage(context, side_value, best_bid=best_bid, best_ask=best_ask,
                                     recent_trade=recent_trade, previous_close=previous_close)
        if side_value == OrderSide.BUY.value and value > cage.boundary:
            _fail("LIMIT_PRICE_OUTSIDE_CONTINUOUS_CAGE")
        if side_value == OrderSide.SELL.value and value < cage.boundary:
            _fail("LIMIT_PRICE_OUTSIDE_CONTINUOUS_CAGE")
    return value


def validate_fixed_price_match(
    context: MarketContext,
    side: str | OrderSide,
    limit_price: Decimal | str,
    official_close: PriceEvidence,
    *,
    fixed_price_close_status: SecurityMarketEvidence | None = None,
) -> Decimal:
    """Validate the after-hours match using its RAW close and 15:00 state.

    The caller must run this at the match path.  A daytime submission should
    use ``validate_submission``/``validate_limit_price`` and must not be made
    to depend on a future closing price.
    """
    side_value = _enum_value(side, OrderSide, "ORDER_SIDE_INVALID")
    value = _price_value(limit_price)
    _calendar(context)
    _security(context, for_buy=side_value == OrderSide.BUY.value,
              allow_suspended_submission=True)
    _quantity_rule(context, OrderKind.CLOSING_PRICE)
    _fixed_match_window(context)
    _fixed_price_close_state(context, status_evidence=fixed_price_close_status)
    closing = _evidence_price(context, official_close, {PriceKind.OFFICIAL_CLOSE.value})
    if side_value == OrderSide.BUY.value and value < closing:
        _fail("FIXED_PRICE_LIMIT_BELOW_OFFICIAL_CLOSE")
    if side_value == OrderSide.SELL.value and value > closing:
        _fail("FIXED_PRICE_LIMIT_ABOVE_OFFICIAL_CLOSE")
    return closing


def validate_auction_match_event(event: AuctionMatchEvidence) -> Decimal:
    """Validate an actual auction print; minute-bar extrema are not accepted."""
    if type(event) is not AuctionMatchEvidence:
        _fail("AUCTION_EVENT_EVIDENCE_MISSING")
    target = _target_date(event.target_date)
    try:
        quantity_rule_for(event.instrument_id, event.target_date)
    except LedgerError:
        raise
    except (TypeError, ValueError):
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    auction = AuctionKind(_enum_value(event.auction, AuctionKind, "AUCTION_KIND_INVALID"))
    event_at = _instant(event.event_at, "AUCTION_EVENT_TIME_INVALID").astimezone(CN_TZ)
    expected = time(9, 25) if auction == AuctionKind.OPEN else time(15, 0)
    if event_at.date() != target or event_at.timetz().replace(tzinfo=None) != expected:
        _fail("AUCTION_EVENT_TIME_MISMATCH")
    expected_kind = PriceKind.OPEN_AUCTION_MATCH if auction == AuctionKind.OPEN else PriceKind.CLOSE_AUCTION_MATCH
    if type(event.price) is not PriceEvidence:
        _fail("AUCTION_EVENT_EVIDENCE_MISSING")
    if not _same_instrument(event.price.instrument_id, event.instrument_id) or event.price.target_date != event.target_date:
        _fail("AUCTION_EVENT_BINDING_MISMATCH")
    if type(event.volume) is not int or event.volume <= 0 or type(event.volume_raw) is not str:
        _fail("AUCTION_EVENT_VOLUME_INVALID")
    try:
        raw_volume = int(event.volume_raw)
    except ValueError:
        _fail("AUCTION_EVENT_VOLUME_INVALID")
    if raw_volume != event.volume or raw_volume <= 0:
        _fail("AUCTION_EVENT_VOLUME_INVALID")
    if type(event.volume_source_id) is not str or not event.volume_source_id.strip():
        _fail("AUCTION_EVENT_SOURCE_MISSING")
    as_of = _instant(event.volume_source_as_of, "AUCTION_EVENT_SOURCE_TIME_INVALID")
    available = _instant(event.volume_available_at, "AUCTION_EVENT_AVAILABLE_TIME_INVALID")
    if as_of < event_at.astimezone(timezone.utc) or available < as_of:
        _fail("AUCTION_EVENT_EVIDENCE_NOT_AVAILABLE")
    # The price evidence itself is fully bound and RAW.  No bar-shaped payload
    # is accepted here; the caller must supply the exchange auction event.
    if _enum_value(event.price.kind, PriceKind, "PRICE_KIND_INVALID") != expected_kind.value:
        _fail("AUCTION_EVENT_PRICE_KIND_MISMATCH")
    if (type(event.price.price) is not Decimal or not event.price.price.is_finite()
            or event.price.price <= 0 or not _tick_aligned(event.price.price)):
        _fail("AUCTION_EVENT_PRICE_INVALID")
    try:
        raw_price = Decimal(event.price.raw_value)
    except Exception:
        _fail("AUCTION_EVENT_PRICE_RAW_INVALID")
    if event.price.price_basis != "RAW" or raw_price != event.price.price:
        _fail("AUCTION_EVENT_PRICE_RAW_INVALID")
    if event.price.source_id != event.volume_source_id:
        _fail("AUCTION_EVENT_SOURCE_MISMATCH")
    price_source_as_of = _instant(event.price.source_as_of, "AUCTION_EVENT_SOURCE_TIME_INVALID")
    price_available = _instant(event.price.available_at, "AUCTION_EVENT_AVAILABLE_TIME_INVALID")
    price_time = _instant(event.price.source_quote_time, "AUCTION_EVENT_PRICE_TIME_INVALID")
    if price_time != event_at.astimezone(timezone.utc) or price_source_as_of < price_time or price_available < price_source_as_of:
        _fail("AUCTION_EVENT_PRICE_TIME_INVALID")
    return event.price.price


def security_evidence_from_catalog_row(row: Any, directory: Any, target_date: str) -> SecurityMarketEvidence:
    """Thin adapter for the existing CatalogRow producer, preserving gaps.

    The current producer emits ``source_as_of=None`` and no state effective
    interval.  Accordingly this conversion leaves status UNKNOWN and leaves
    listing-age evidence absent even when ``product_status`` or listing text is
    present.  It never synthesizes source time from ``observed_at``.
    """
    day = _target_date(target_date)
    instrument_id = getattr(row, "instrument_id", None)
    if type(instrument_id) is not str or not instrument_id:
        _fail("MARKET_SECURITY_ID_MISMATCH")
    reported_status = getattr(row, "product_status", None)
    return SecurityMarketEvidence(
        instrument_id=instrument_id,
        target_date=day.isoformat(),
        status=SecurityStatus.UNKNOWN,
        status_source_id=getattr(directory, "source_identity", None),
        status_source_as_of=getattr(row, "source_as_of", None),
        status_available_at=None,
        status_effective_from=None,
        status_effective_until=None,
        listing_date=getattr(row, "listing_date", None),
        listing_source_id=getattr(directory, "source_identity", None),
        listing_source_as_of=getattr(row, "source_as_of", None),
        listing_available_at=None,
        listing_effective_at=getattr(directory, "listing_effective_at", None),
        listing_trading_days=None,
        listing_calendar_id=None,
        listing_calendar_source_id=None,
        listing_calendar_source_as_of=None,
        listing_calendar_available_at=None,
        listing_calendar_effective_from=None,
        listing_calendar_effective_until=None,
        reported_status=reported_status if type(reported_status) is str else None,
    )


__all__ = [
    "AuctionKind", "AuctionMatchEvidence", "CalendarEvidence", "ContinuousMinuteOpportunity", "MarketContext",
    "MarketPhase", "OrderEffect", "OrderKind", "OrderSide", "PriceBound",
    "PriceEvidence", "PriceKind", "PriceRange", "PriceRegime",
    "PriceRegimeEvidence", "SecurityMarketEvidence", "SecurityStatus",
    "SpecialRegimeReason", "SubmissionQualification", "continuous_price_cage",
    "continuous_minute_bar_opportunity", "daily_price_band", "phase_for",
    "security_evidence_from_catalog_row", "validate_continuous_minute_bar",
    "validate_auction_match_event", "validate_cancellation", "validate_limit_price",
    "validate_fixed_price_match", "validate_submission",
]
