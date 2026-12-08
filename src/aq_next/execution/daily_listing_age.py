"""Strict pure minimum-listing-age calculation for new daily BUY/ADD orders.

This module validates data-only listing facts and the approved calendar-month
threshold.  It does not grant source, READY, Paper, model, execution, phase,
session, trading-day-age, or order qualification.  The caller must first obtain
these facts from the exact source owner under its Lease and currentness rules
and retain the raw response or capture.

``observed_at`` is the actual aware acquisition-completion time, not a listing
publication time or an as-of value inferred from the payload.  Historical use
is valid only when acquisition actually occurred before the knowledge cutoff;
this function never backdates evidence.  Listing-date facts deliberately have
no 300-second quote-age test; currentness remains the source owner's separate
responsibility.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, timezone
import re

from aq_next.execution.ashare_market_rules import _calendar_month_deadline
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    canonical_instrument_identity,
)


SCHEMA_ID = "AQN-DAILY-LISTING-AGE/1"
_FACT_KEYS = frozenset({
    "schema",
    "instrument_id",
    "listing_date",
    "observed_at",
    "source_identity",
    "response_digest",
})
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_INSTRUMENT_RE = re.compile(r"CN\.(?:SH|SZ|BJ)\.\d{6}\Z")
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")


def _fail(code: str) -> None:
    raise LedgerError(code)


def _parse_date(value: object, code: str) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        _fail(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _fail(code)
    if parsed.isoformat() != value:
        _fail(code)
    return parsed


def _parse_instant(value: object, code: str) -> datetime:
    # Match the original market-rule instant contract: aware str or datetime,
    # ISO text with an optional trailing Z, normalized for ordered comparison.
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


def _bounded_source_identity(value: object) -> None:
    if (
        type(value) is not str
        or not value
        or len(value) > 256
        or value != value.strip()
        or any(ord(char) < 0x21 or ord(char) > 0x7E for char in value)
    ):
        _fail("LISTING_EVIDENCE_UNKNOWN")


def validate_daily_listing_age(
    facts: Mapping[str, object],
    *,
    instrument_id: str,
    target_date: str,
    minimum_listing_calendar_months: int,
    knowledge_cutoff: str,
    decision_at: str,
    reading: ClockReading,
) -> None:
    """Enforce the approved inclusive calendar-month maturity boundary.

    This is intentionally a pure calculation.  Returning ``None`` proves only
    that the supplied data-only facts satisfy this binding; it never proves
    source authority, READY status, Paper/model/execution qualification, or
    permission to place an order.
    """
    if not isinstance(facts, Mapping) or frozenset(facts) != _FACT_KEYS:
        _fail("DAILY_LISTING_FACTS_SCHEMA_MISMATCH")
    if facts["schema"] != SCHEMA_ID:
        _fail("DAILY_LISTING_FACTS_SCHEMA_MISMATCH")

    fact_instrument = facts["instrument_id"]
    if (
        type(fact_instrument) is not str
        or type(instrument_id) is not str
        or _INSTRUMENT_RE.fullmatch(fact_instrument) is None
        or _INSTRUMENT_RE.fullmatch(instrument_id) is None
        or fact_instrument != instrument_id
        or canonical_instrument_identity(fact_instrument) != fact_instrument
    ):
        _fail("DAILY_LISTING_INSTRUMENT_MISMATCH")

    if (
        type(minimum_listing_calendar_months) is not int
        or not 1 <= minimum_listing_calendar_months <= 120
    ):
        _fail("LISTING_AGE_POLICY_INVALID")

    target = _parse_date(target_date, "MARKET_RULE_DATE_INVALID")
    listing = _parse_date(facts["listing_date"], "LISTING_EVIDENCE_UNKNOWN")
    if listing > target:
        _fail("LISTING_DATE_AFTER_TARGET")

    _bounded_source_identity(facts["source_identity"])
    if type(facts["response_digest"]) is not str or _DIGEST_RE.fullmatch(
        facts["response_digest"]
    ) is None:
        _fail("LISTING_EVIDENCE_NOT_AVAILABLE")

    if type(reading) is not ClockReading:
        _fail("CLOCK_UNTRUSTED")
    cutoff = _parse_instant(knowledge_cutoff, "KNOWLEDGE_OR_FREEZE_VIOLATION")
    decision = _parse_instant(decision_at, "KNOWLEDGE_OR_FREEZE_VIOLATION")
    observed = _parse_instant(
        facts["observed_at"], "DAILY_LISTING_ACQUISITION_TIME_INVALID"
    )
    if not cutoff <= decision <= reading.lower:
        _fail("KNOWLEDGE_OR_FREEZE_VIOLATION")
    if observed > cutoff or observed > reading.lower:
        _fail("DAILY_LISTING_ACQUISITION_AFTER_CUTOFF")

    deadline = _calendar_month_deadline(listing, minimum_listing_calendar_months)
    if deadline is None or target < deadline:
        _fail("NEW_LISTING_CALENDAR_AGE_NOT_MET")
