"""FACTS_ONLY D013 daily RAW-close reference formatting and strict validation.

This module only formats and revalidates an already-built daily decision
valuation.  It performs no acquisition, persistence, source-owner lookup,
source grant, account qualification, model qualification, Paper eligibility,
or execution decision.  Caller-supplied provider metadata is checked as local
type/digest/generation metadata only; it is never interpreted as source
authority.  The embedded valuation retains the original snapshot content hash,
RAW row digests, response digests, receipt times, and decision clock so the
original body can be reconstructed and compared by the owner.
"""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import re
from typing import Any, Mapping

from aq_next.data.paper_daily_market_data import _SUPPORTED_DAILY_FACT_SOURCES
from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks
from aq_next.execution.daily_open_policy import daily_order_window
from aq_next.persistence.ledger import ClockReading, LedgerError


DAILY_PRICE_REFERENCE_SCHEMA = "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"

_REFERENCE_FIELDS = frozenset({
    "schema",
    "instrument_id",
    "target_date",
    "price",
    "event_time",
    "source",
    "provider_id",
    "provider_type",
    "provider_binding_digest",
    "raw_payload_sha256",
    "owner_generation",
    "source_rights_generation",
    "clock_origin",
    "clock_lower",
    "clock_upper",
    "valuation",
})
_VALUATION_FIELDS = frozenset({
    "schema",
    "account_id",
    "ledger_version",
    "target_date",
    "clock_origin",
    "clock_lower",
    "clock_upper",
    "provider_id",
    "instrument_ids",
    "daily_decision_contract_id",
    "valuation_purpose",
    "market_input_day",
    "knowledge_cutoff",
    "decision_at",
    "valid_until",
    "source_container_id",
    "snapshot_id",
    "revision_id",
    "content_hash",
    "marks",
    "digest",
})
_MARK_FIELDS = frozenset({
    "instrument_id",
    "price",
    "price_basis",
    "event_time",
    "provider_id",
    "raw_row_digest",
    "bar_interval",
    "daily_bar_complete",
    "received_at",
    "provider_contract_id",
    "response_body_sha256",
    "daily_bar",
})
_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_MAX_TEXT = 256


class DailyPriceReferenceError(ValueError):
    """Stable local refusal; the message never contains source secrets."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _reject(code: str) -> None:
    raise DailyPriceReferenceError(code)


def _parse_instant(value: object, code: str) -> datetime:
    if type(value) is not str or not 1 <= len(value) <= 64:
        _reject(code)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        _reject(code)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        _reject(code)
    return parsed


def _validate_reading(value: object, code: str) -> ClockReading:
    if (
        type(value) is not ClockReading
        or type(value.lower) is not datetime
        or type(value.upper) is not datetime
        or value.lower.tzinfo is None
        or value.lower.utcoffset() is None
        or value.upper.tzinfo is None
        or value.upper.utcoffset() is None
        or value.lower > value.upper
        or type(value.origin) is not str
        or not value.origin.strip()
    ):
        _reject(code)
    return value


def _validate_metadata(
    *,
    provider_type: object,
    provider_binding_digest: object,
    owner_generation: object,
    source_rights_generation: object,
) -> None:
    if (
        type(provider_type) is not str
        or not 1 <= len(provider_type) <= _MAX_TEXT
        or type(provider_binding_digest) is not str
        or _SHA256.fullmatch(provider_binding_digest) is None
        or type(owner_generation) is not int
        or type(owner_generation) is bool
        or owner_generation < 0
        or type(source_rights_generation) is not int
        or type(source_rights_generation) is bool
        or source_rights_generation < 0
    ):
        _reject("DAILY_PRICE_REFERENCE_METADATA_INVALID")


def _valuation_terms(valuation: object) -> dict[str, Any]:
    fields = set(valuation) if type(valuation) is dict else None
    if fields not in {_VALUATION_FIELDS, _VALUATION_FIELDS | {"replay_clock_contract_id"}}:
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    if "replay_clock_contract_id" in fields and valuation.get("replay_clock_contract_id") != "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1":
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    try:
        account_id = valuation["account_id"]
        ledger_version = valuation["ledger_version"]
        target_date = valuation["target_date"]
        instrument_ids = valuation["instrument_ids"]
        knowledge_cutoff = valuation["knowledge_cutoff"]
        decision_at = valuation["decision_at"]
    except (KeyError, TypeError):
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    if (
        type(account_id) is not str
        or not account_id
        or type(ledger_version) is not int
        or type(ledger_version) is bool
        or ledger_version < 0
        or type(target_date) is not str
        or type(instrument_ids) is not list
        or not instrument_ids
        or any(type(item) is not str for item in instrument_ids)
        or tuple(sorted(set(instrument_ids))) != tuple(instrument_ids)
        or type(knowledge_cutoff) is not str
        or type(decision_at) is not str
    ):
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    return {
        "account_id": account_id,
        "ledger_version": ledger_version,
        "target_date": target_date,
        "instrument_ids": tuple(instrument_ids),
        "knowledge_cutoff": knowledge_cutoff,
        "decision_at": decision_at,
    }


def _selected_mark(valuation: Mapping[str, Any], instrument_id: str) -> dict[str, Any]:
    marks = valuation.get("marks")
    if type(marks) is not list:
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    selected: list[dict[str, Any]] = []
    for mark in marks:
        if type(mark) is not dict or set(mark) != _MARK_FIELDS:
            _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
        if mark.get("instrument_id") == instrument_id:
            selected.append(mark)
    if len(selected) != 1:
        _reject("DAILY_PRICE_REFERENCE_SCOPE_INVALID")
    return selected[0]


def _source_identity(mark: Mapping[str, Any]) -> tuple[str, str]:
    provider_id = mark.get("provider_id")
    provider_contract_id = mark.get("provider_contract_id")
    if (
        type(provider_id) is not str
        or not provider_id
        or type(provider_contract_id) is not str
        or not provider_contract_id
    ):
        _reject("DAILY_PRICE_REFERENCE_SOURCE_INVALID")
    expected = _SUPPORTED_DAILY_FACT_SOURCES.get(provider_contract_id)
    if expected is None or expected[0] != provider_id:
        _reject("DAILY_PRICE_REFERENCE_SOURCE_INVALID")
    return provider_id, expected[1]


def _validate_nested(valuation: Mapping[str, Any], *, policy: Any, trading_days: object, reading: ClockReading) -> None:
    terms = _valuation_terms(valuation)
    if type(trading_days) is not tuple:
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    try:
        _start, opening = daily_order_window(
            trading_days=trading_days,
            knowledge_cutoff=terms["knowledge_cutoff"],
            decision_at=terms["decision_at"],
            target_date=terms["target_date"],
        )
    except (AttributeError, TypeError, ValueError, ArithmeticError, LedgerError):
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    replay_contract = valuation.get("replay_clock_contract_id")
    if replay_contract is None and reading.upper >= opening:
        _reject("DAILY_PRICE_REFERENCE_EXPIRED")
    try:
        validate_daily_decision_marks(
            dict(valuation),
            account_id=terms["account_id"],
            ledger_version=terms["ledger_version"],
            instrument_ids=terms["instrument_ids"],
            target_date=terms["target_date"],
            trading_days=trading_days,
            knowledge_cutoff=terms["knowledge_cutoff"],
            decision_at=terms["decision_at"],
            policy=policy,
            reading=reading,
            replay_clock_contract_id=replay_contract,
        )
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")


def build_daily_price_reference(
    valuation: dict,
    *,
    instrument_id: str,
    provider_type: str,
    provider_binding_digest: str,
    owner_generation: int,
    source_rights_generation: int,
    policy: Any,
    trading_days: tuple[str, ...],
    reading: ClockReading,
) -> dict[str, Any]:
    """Format one immutable D RAW-close reference from an existing valuation.

    The supplied valuation's account/version are integrity inputs only.  This
    function grants no account, source, model, research, or execution
    qualification and never reads or selects a new price.
    """
    if type(instrument_id) is not str or _INSTRUMENT_ID.fullmatch(instrument_id) is None:
        _reject("DAILY_PRICE_REFERENCE_SCOPE_INVALID")
    _validate_metadata(
        provider_type=provider_type,
        provider_binding_digest=provider_binding_digest,
        owner_generation=owner_generation,
        source_rights_generation=source_rights_generation,
    )
    clock = _validate_reading(reading, "DAILY_PRICE_REFERENCE_CLOCK_INVALID")
    terms = _valuation_terms(valuation)
    if instrument_id not in terms["instrument_ids"]:
        _reject("DAILY_PRICE_REFERENCE_SCOPE_INVALID")
    _validate_nested(valuation, policy=policy, trading_days=trading_days, reading=clock)
    mark = _selected_mark(valuation, instrument_id)
    provider_id, source = _source_identity(mark)
    if (
        mark.get("price_basis") != "RAW"
        or mark.get("bar_interval") != "1d"
        or mark.get("daily_bar_complete") is not True
        or type(mark.get("price")) is not str
        or type(mark.get("event_time")) is not str
        or type(mark.get("raw_row_digest")) is not str
        or _SHA256.fullmatch(mark["raw_row_digest"]) is None
    ):
        _reject("DAILY_PRICE_REFERENCE_VALUATION_INVALID")
    event_time = _parse_instant(mark["event_time"], "DAILY_PRICE_REFERENCE_MISMATCH")
    market_input_day = valuation.get("market_input_day")
    if (
        type(market_input_day) is not str
        or event_time.date().isoformat() != market_input_day
        or event_time.hour != 15
        or event_time.minute != 0
        or event_time.second != 0
    ):
        _reject("DAILY_PRICE_REFERENCE_MISMATCH")
    reference = {
        "schema": DAILY_PRICE_REFERENCE_SCHEMA,
        "instrument_id": instrument_id,
        "target_date": terms["target_date"],
        "price": mark["price"],
        "event_time": mark["event_time"],
        "source": source,
        "provider_id": provider_id,
        "provider_type": provider_type,
        "provider_binding_digest": provider_binding_digest,
        "raw_payload_sha256": mark["raw_row_digest"],
        "owner_generation": owner_generation,
        "source_rights_generation": source_rights_generation,
        "clock_origin": clock.origin,
        "clock_lower": clock.lower.isoformat(),
        "clock_upper": clock.upper.isoformat(),
        "valuation": deepcopy(valuation),
    }
    if set(reference) != _REFERENCE_FIELDS:
        _reject("DAILY_PRICE_REFERENCE_FIELDS_INVALID")
    return reference


def validate_daily_price_reference(
    reference: Mapping[str, Any],
    *,
    account_id: str,
    ledger_version: int,
    policy: Any,
    trading_days: tuple[str, ...],
    reading: ClockReading,
) -> dict[str, Any]:
    """Revalidate one reference without rewriting it or selecting a new price.

    External account/version bind the embedded valuation; the original D013
    validator remains authoritative for calendar, policy, RAW completeness,
    receipt timing, and target-open validity.  Current Clock time may advance,
    but it may not roll back, change origin, narrow/expand its interval, or
    outlive the target opening.
    """
    if type(reference) is not dict or set(reference) != _REFERENCE_FIELDS:
        _reject("DAILY_PRICE_REFERENCE_FIELDS_INVALID")
    if reference.get("schema") != DAILY_PRICE_REFERENCE_SCHEMA:
        _reject("DAILY_PRICE_REFERENCE_FIELDS_INVALID")
    if (
        type(account_id) is not str
        or not account_id
        or type(ledger_version) is not int
        or type(ledger_version) is bool
        or ledger_version < 0
    ):
        _reject("DAILY_PRICE_REFERENCE_INPUT_INVALID")
    clock = _validate_reading(reading, "DAILY_PRICE_REFERENCE_CLOCK_INVALID")
    instrument_id = reference.get("instrument_id")
    if type(instrument_id) is not str or _INSTRUMENT_ID.fullmatch(instrument_id) is None:
        _reject("DAILY_PRICE_REFERENCE_SCOPE_INVALID")
    _validate_metadata(
        provider_type=reference.get("provider_type"),
        provider_binding_digest=reference.get("provider_binding_digest"),
        owner_generation=reference.get("owner_generation"),
        source_rights_generation=reference.get("source_rights_generation"),
    )
    valuation = reference.get("valuation")
    terms = _valuation_terms(valuation)
    if account_id != terms["account_id"] or ledger_version != terms["ledger_version"]:
        _reject("DAILY_PRICE_REFERENCE_ACCOUNT_MISMATCH")
    if instrument_id not in terms["instrument_ids"]:
        _reject("DAILY_PRICE_REFERENCE_SCOPE_INVALID")
    if reference.get("target_date") != terms["target_date"]:
        _reject("DAILY_PRICE_REFERENCE_MISMATCH")
    mark = _selected_mark(valuation, instrument_id)
    provider_id, source = _source_identity(mark)
    try:
        event_time = _parse_instant(reference.get("event_time"), "DAILY_PRICE_REFERENCE_MISMATCH")
        reference_lower = _parse_instant(reference.get("clock_lower"), "DAILY_PRICE_REFERENCE_CLOCK_INVALID")
        reference_upper = _parse_instant(reference.get("clock_upper"), "DAILY_PRICE_REFERENCE_CLOCK_INVALID")
    except DailyPriceReferenceError:
        raise
    if (
        reference.get("clock_origin") != valuation.get("clock_origin")
        or type(reference.get("clock_origin")) is not str
        or not reference["clock_origin"]
        or reference_lower > reference_upper
        or clock.origin != reference["clock_origin"]
        or clock.lower < reference_lower
        or clock.upper < reference_upper
        or clock.upper - clock.lower != reference_upper - reference_lower
    ):
        _reject("DAILY_PRICE_REFERENCE_CLOCK_INVALID")
    _validate_nested(valuation, policy=policy, trading_days=trading_days, reading=clock)
    if (
        reference.get("source") != source
        or reference.get("provider_id") != provider_id
        or reference.get("provider_id") != mark.get("provider_id")
        or reference.get("price") != mark.get("price")
        or reference.get("event_time") != mark.get("event_time")
        or reference.get("raw_payload_sha256") != mark.get("raw_row_digest")
        or type(mark.get("raw_row_digest")) is not str
        or _SHA256.fullmatch(mark["raw_row_digest"]) is None
        or mark.get("price_basis") != "RAW"
        or mark.get("bar_interval") != "1d"
        or mark.get("daily_bar_complete") is not True
    ):
        _reject("DAILY_PRICE_REFERENCE_MISMATCH")
    if event_time.date().isoformat() != valuation.get("market_input_day"):
        _reject("DAILY_PRICE_REFERENCE_MISMATCH")
    return {
        "reference": reference,
        "valuation": valuation,
        "instrument_id": instrument_id,
        "target_date": terms["target_date"],
        "market_input_day": valuation["market_input_day"],
        "price": reference["price"],
        "event_time": reference["event_time"],
        "source": reference["source"],
        "provider_id": reference["provider_id"],
        "clock_origin": reference["clock_origin"],
        "clock_lower": reference["clock_lower"],
        "clock_upper": reference["clock_upper"],
        "valid_until": valuation["valid_until"],
    }
