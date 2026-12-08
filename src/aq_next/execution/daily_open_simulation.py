"""Pure D007 daily-open simulation facts.

This module only computes candidate SIMULATION_FACTS.  It has no order,
confirmation, storage, fee, risk, or rights capability and grants no execution
authority.  Production source/model/approval validation remains with the
original owners.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, fields
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import re

from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.persistence.ledger import (
    ClockReading,
    MAX_PARTIAL_BAR_NUMBER_DIGITS,
    _floor_participation_capacity,
    canonical,
    canonical_instrument_identity,
    money,
)


SIMULATION_FACTS = "NON_EXECUTION_AUTHORIZATION"
LOCAL_DAILY_BAR_COMPLETE_RULE = (
    "LOCAL_ASIA_SHANGHAI_15:35_NOT_PROVIDER_PUBLICATION"
)

_SHANGHAI = timezone(timedelta(hours=8))
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_DECIMAL_TEXT = re.compile(r"(?:\d+(?:\.\d+)?|\.\d+)\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


def _reject(code: str) -> None:
    raise ValueError(code)


def _parse_iso_date(value: object, code: str) -> date:
    if type(value) is not str or _ISO_DATE.fullmatch(value) is None:
        _reject(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _reject(code)
    if parsed.isoformat() != value:
        _reject(code)
    return parsed


def _parse_decimal(
    value: object,
    code: str,
    *,
    positive: bool,
    canonical_rate: bool = False,
) -> Decimal:
    if (
        type(value) is not str
        or not value
        or len(value) > MAX_PARTIAL_BAR_NUMBER_DIGITS + 2
        or value != value.strip()
        or _DECIMAL_TEXT.fullmatch(value) is None
    ):
        _reject(code)
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError):
        _reject(code)
    if not parsed.is_finite():
        _reject(code)
    if (len(parsed.as_tuple().digits) > MAX_PARTIAL_BAR_NUMBER_DIGITS
            or parsed.as_tuple().exponent < -MAX_PARTIAL_BAR_NUMBER_DIGITS):
        _reject(code)
    if positive and parsed <= 0:
        _reject(code)
    if not positive and parsed < 0:
        _reject(code)
    if canonical_rate and format(parsed, "f") != value:
        _reject(code)
    return parsed


def _validate_identifier(value: object, code: str) -> None:
    if (
        type(value) is not str
        or not value
        or len(value) > 256
        or value != value.strip()
        or any(ord(char) < 0x21 or ord(char) > 0x7E for char in value)
    ):
        _reject(code)


def _validate_sha256(value: object, code: str) -> None:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        _reject(code)


def _validate_aware_datetime(value: object, code: str) -> None:
    if (
        type(value) is not datetime
        or value.tzinfo is None
        or value.utcoffset() is None
    ):
        _reject(code)


def _validate_calendar(trading_days: object) -> tuple[date, ...]:
    if type(trading_days) is not tuple:
        _reject("TRADING_CALENDAR_INVALID")
    parsed: list[date] = []
    previous: date | None = None
    for day in trading_days:
        current = _parse_iso_date(day, "TRADING_CALENDAR_INVALID")
        if previous is not None and current <= previous:
            _reject("TRADING_CALENDAR_INVALID")
        parsed.append(current)
        previous = current
    return tuple(parsed)


def _validate_observed_clock(observed_at: object) -> ClockReading:
    if type(observed_at) is not ClockReading:
        _reject("OBSERVED_CLOCK_INVALID")
    lower, upper, origin = (
        observed_at.lower,
        observed_at.upper,
        observed_at.origin,
    )
    _validate_aware_datetime(lower, "OBSERVED_CLOCK_INVALID")
    _validate_aware_datetime(upper, "OBSERVED_CLOCK_INVALID")
    if lower > upper or type(origin) is not str or not origin.strip():
        _reject("OBSERVED_CLOCK_INVALID")
    return observed_at


@dataclass(frozen=True)
class DailyOpenBar:
    """One strictly validated, complete raw daily bar."""

    instrument_id: str
    trading_day: str
    open: str
    high: str
    low: str
    close: str
    volume: int
    amount_cny: str | None
    provider_contract_id: str
    source_row_digest: str
    response_digest: str
    received_at: datetime
    daily_bar_complete: bool

    def __post_init__(self) -> None:
        if (
            type(self.instrument_id) is not str
            or type(self.trading_day) is not str
            or _ISO_DATE.fullmatch(self.trading_day) is None
            or canonical_instrument_identity(self.instrument_id)
            != self.instrument_id
            or re.fullmatch(
                r"CN\.(?:SH|SZ|BJ)\.\d{6}", self.instrument_id
            )
            is None
        ):
            _reject("DAILY_OPEN_BAR_INVALID")

        _parse_iso_date(self.trading_day, "DAILY_OPEN_BAR_INVALID")

        prices = {}
        for name in ("open", "high", "low", "close"):
            prices[name] = _parse_decimal(
                getattr(self, name),
                "DAILY_OPEN_BAR_INVALID",
                positive=True,
            )
            try:
                money(prices[name])
            except ValueError:
                _reject("DAILY_OPEN_BAR_INVALID")
        if (
            prices["high"] < prices["low"]
            or prices["high"] < prices["open"]
            or prices["high"] < prices["close"]
            or prices["low"] > prices["open"]
            or prices["low"] > prices["close"]
        ):
            _reject("DAILY_OPEN_BAR_INVALID")

        if (type(self.volume) is not int or self.volume < 0
                or self.volume >= 10 ** MAX_PARTIAL_BAR_NUMBER_DIGITS):
            _reject("DAILY_OPEN_BAR_INVALID")
        if self.amount_cny is not None:
            _parse_decimal(
                self.amount_cny,
                "DAILY_OPEN_BAR_INVALID",
                positive=False,
            )

        _validate_identifier(
            self.provider_contract_id, "DAILY_OPEN_BAR_INVALID"
        )
        _validate_sha256(self.source_row_digest, "DAILY_OPEN_BAR_INVALID")
        _validate_sha256(self.response_digest, "DAILY_OPEN_BAR_INVALID")
        _validate_aware_datetime(self.received_at, "DAILY_OPEN_BAR_INVALID")
        if type(self.daily_bar_complete) is not bool:
            _reject("DAILY_OPEN_BAR_INVALID")


    def as_dict(self) -> dict:
        """Serialize actual receipt time explicitly for the original journal."""
        payload = asdict(self)
        payload["received_at"] = self.received_at.isoformat()
        return payload

    @classmethod
    def from_payload(cls, payload) -> DailyOpenBar:
        if (type(payload) is not dict
                or set(payload) != {field.name for field in fields(cls)}
                or type(payload["received_at"]) is not str
                or not 1 <= len(payload["received_at"]) <= 64):
            _reject("DAILY_OPEN_BAR_INVALID")
        values = dict(payload)
        try:
            values["received_at"] = datetime.fromisoformat(values["received_at"])
        except ValueError:
            _reject("DAILY_OPEN_BAR_INVALID")
        return cls(**values)


def daily_capacity_identity(bar: DailyOpenBar) -> str:
    if type(bar) is not DailyOpenBar:
        _reject("DAILY_OPEN_BAR_INVALID")
    return canonical({
        "event": "DAILY_OPEN", "instrument_id": bar.instrument_id,
        "interval": "1d", "price_basis": "RAW", "trading_day": bar.trading_day,
    })


def daily_bar_fingerprint(bar: DailyOpenBar) -> str:
    """Numeric facts identify a bar independently of producer formatting."""
    if type(bar) is not DailyOpenBar:
        _reject("DAILY_OPEN_BAR_INVALID")
    def number(value):
        if value is None:
            return None
        text = format(Decimal(value), "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    return hashlib.sha256(canonical({
        "amount_cny": number(bar.amount_cny), "close": number(bar.close),
        "high": number(bar.high), "low": number(bar.low),
        "open": number(bar.open), "volume": bar.volume,
    }).encode("utf-8")).hexdigest()


def next_daily_trading_day(
    research_day: str, trading_days: tuple[str, ...]
) -> str:
    """Return the caller calendar's next ISO trading day after research_day."""
    calendar = _validate_calendar(trading_days)
    research = _parse_iso_date(research_day, "RESEARCH_DAY_INVALID")
    try:
        index = calendar.index(research)
    except ValueError:
        _reject("RESEARCH_DAY_NOT_IN_CALENDAR")
    if index + 1 >= len(calendar):
        _reject("NO_NEXT_TRADING_DAY")
    return trading_days[index + 1]


def daily_open_opportunity(
    bar: DailyOpenBar,
    *,
    research_day: str,
    target_day: str,
    trading_days: tuple[str, ...],
    side: str,
    limit_price: str,
    participation_rate: str,
    consumed_quantity: int,
    observed_at: ClockReading,
) -> dict:
    """Return candidate D007 daily-open facts without execution authority."""
    if type(bar) is not DailyOpenBar:
        _reject("DAILY_OPEN_BAR_INVALID")

    calendar = _validate_calendar(trading_days)
    research = _parse_iso_date(research_day, "RESEARCH_DAY_INVALID")
    target = _parse_iso_date(target_day, "TARGET_DAY_INVALID")
    if research not in calendar:
        _reject("RESEARCH_DAY_NOT_IN_CALENDAR")
    if target not in calendar:
        _reject("TARGET_DAY_NOT_IN_CALENDAR")
    if target <= research:
        _reject("TARGET_DAY_NOT_AFTER_RESEARCH_DAY")
    if _parse_iso_date(bar.trading_day, "DAILY_OPEN_BAR_INVALID") != target:
        _reject("BAR_DAY_TARGET_MISMATCH")
    if not bar.daily_bar_complete:
        _reject("DAILY_BAR_INCOMPLETE")

    clock = _validate_observed_clock(observed_at)
    complete_not_before = datetime.combine(
        target, DAILY_COMPLETION_TIME, tzinfo=_SHANGHAI
    )
    if bar.received_at < complete_not_before:
        _reject("DAILY_BAR_RECEIVED_TOO_EARLY")
    if bar.received_at > clock.lower:
        _reject("DAILY_BAR_RECEIVED_AFTER_OBSERVED")

    if type(side) is not str or side not in {"BUY", "SELL"}:
        _reject("SIDE_INVALID")
    limit = _parse_decimal(limit_price, "LIMIT_PRICE_INVALID", positive=True)
    rate_text = participation_rate
    if (
        type(rate_text) is not str
        or not rate_text
        or rate_text != rate_text.strip()
        or "e" in rate_text.lower()
    ):
        _reject("PARTICIPATION_RATE_INVALID")
    rate = _parse_decimal(
        rate_text,
        "PARTICIPATION_RATE_INVALID",
        positive=True,
        canonical_rate=True,
    )
    if rate > 1:
        _reject("PARTICIPATION_RATE_INVALID")
    if (
        type(consumed_quantity) is not int
        or type(consumed_quantity) is bool
        or consumed_quantity < 0
    ):
        _reject("CONSUMED_QUANTITY_INVALID")

    total_capacity = _floor_participation_capacity(bar.volume, rate)
    if consumed_quantity > total_capacity:
        _reject("CAPACITY_CONFLICT")
    available_capacity = total_capacity - consumed_quantity

    open_price = Decimal(bar.open)
    if side == "BUY":
        limit_crossed = open_price <= limit
    else:
        limit_crossed = open_price >= limit

    capacity_identity = daily_capacity_identity(bar)
    bar_fingerprint = daily_bar_fingerprint(bar)

    return {
        "limit_crossed": limit_crossed,
        "simulation_price": bar.open if limit_crossed else None,
        "effective_at": datetime.combine(
            target, time(9, 30), tzinfo=_SHANGHAI
        ),
        "received_at": bar.received_at,
        "observed_at": clock,
        "capacity_identity": capacity_identity,
        "bar_fingerprint": bar_fingerprint,
        "total_capacity": total_capacity,
        "consumed_quantity": consumed_quantity,
        "available_capacity": available_capacity,
        "source_summary": {
            "provider_contract_id": bar.provider_contract_id,
            "source_row_digest": bar.source_row_digest,
            "response_digest": bar.response_digest,
            "received_at": bar.received_at,
            "completion_rule": LOCAL_DAILY_BAR_COMPLETE_RULE,
        },
    }

