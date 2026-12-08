"""FACTS_ONLY D013 daily-decision valuation assembly from one cold Snapshot.

This module performs no acquisition, persistence, registry, source-owner
qualification, model qualification, Paper eligibility, or execution decision.
It binds the original cold RAW daily bars, original source capture facts, and
the caller-supplied decision clock into the existing daily-decision valuation
contract.  The Snapshot root source may be a container; the producer identity
is read from the selected close evidence and must be consistent across the
requested scope.  No research or execution right is granted here.
"""
from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
import re
from typing import Any

from aq_next.data.paper_daily_market_data import (
    PaperDailyMarketDataError,
    build_daily_open_bar,
)
from aq_next.data.snapshot_source_evidence import (
    SnapshotSourceEvidenceError,
    project_snapshot_model_input_evidence,
)
from aq_next.data.snapshots import Snapshot
from aq_next.execution.daily_decision_valuation import (
    DAILY_DECISION_VALUATION_CONTRACT,
    DAILY_DECISION_VALUATION_PURPOSE,
    validate_daily_decision_marks,
)
from aq_next.execution.daily_open_policy import daily_order_window
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    SHANGHAI,
    canonical,
    daily_open_capability,
)


DAILY_DECISION_VALUATION_SCHEMA = "AQN-PAPER-VALUATION-MARKS/1"
_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")


class PaperDailyDecisionValuationError(ValueError):
    """A stable local refusal that leaves the requested valuation unknown."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _reject(code: str) -> None:
    raise PaperDailyDecisionValuationError(code)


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


def _parse_day(value: object, code: str) -> date:
    if type(value) is not str or len(value) != 10:
        _reject(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _reject(code)
    if parsed.isoformat() != value:
        _reject(code)
    return parsed


def _validate_clock(value: object) -> ClockReading:
    if type(value) is not ClockReading:
        _reject("DAILY_DECISION_CLOCK_INVALID")
    if (
        type(value.lower) is not datetime
        or type(value.upper) is not datetime
        or value.lower.tzinfo is None
        or value.lower.utcoffset() is None
        or value.upper.tzinfo is None
        or value.upper.utcoffset() is None
        or value.lower > value.upper
        or type(value.origin) is not str
        or not value.origin.strip()
    ):
        _reject("DAILY_DECISION_CLOCK_INVALID")
    return value


def _project_close(
    snapshot: Snapshot,
    *,
    instrument_id: str,
    input_day: str,
    value: str,
    available_at: str,
    cutoff: datetime,
) -> dict[str, Any]:
    record = {
        "value": value,
        "unit": "CNY_PER_SHARE",
        "trade_date": input_day,
        "available_at": available_at,
        "price_basis": "RAW",
    }
    try:
        projection = project_snapshot_model_input_evidence(
            snapshot,
            instrument_id=instrument_id,
            domain="MARKET",
            field="close",
            price_basis="RAW",
            records_json=json.dumps(
                [record],
                ensure_ascii=False,
                separators=(",", ":"),
            ),
            knowledge_cutoff=cutoff,
        )
    except SnapshotSourceEvidenceError as exc:
        if exc.code == "SOURCE_EVIDENCE_MANIFEST_MISSING":
            _reject("DAILY_DECISION_SOURCE_EVIDENCE_MISSING")
        if exc.code == "SOURCE_EVIDENCE_AFTER_CUTOFF":
            _reject("DAILY_DECISION_SOURCE_FUTURE")
        _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")

    if (
        type(projection) is not dict
        or type(projection.get("records")) is not list
        or len(projection["records"]) != 1
        or type(projection["records"][0]) is not dict
    ):
        _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")
    selected = projection["records"][0]
    source, capture = selected.get("source"), selected.get("capture")
    if (
        type(selected.get("record")) is not dict
        or selected["record"] != record
        or type(source) is not dict
        or type(capture) is not dict
    ):
        _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")
    return selected


def build_daily_decision_marks(
    snapshot: Snapshot,
    *,
    account_id: str,
    ledger_version: int,
    instrument_ids: tuple[str, ...],
    target_date: str,
    trading_days: tuple[str, ...],
    knowledge_cutoff: str,
    decision_at: str,
    policy: Any,
    reading: ClockReading,
    replay_clock_contract_id: str | None = None,
) -> dict:
    """Build the exact D013 daily-decision valuation from cold source facts.

    The caller must supply the exact cold Snapshot, complete sorted canonical
    holding scope, original calendar tuple, and the original decision clock.
    The result only binds immutable RAW facts and local acquisition times; it
    grants no source, model, Paper, research, or execution qualification.
    """
    if type(snapshot) is not Snapshot:
        _reject("DAILY_DECISION_SNAPSHOT_INVALID")
    if type(account_id) is not str or not account_id:
        _reject("DAILY_DECISION_ACCOUNT_INVALID")
    if type(ledger_version) is not int or ledger_version < 0:
        _reject("DAILY_DECISION_LEDGER_VERSION_INVALID")
    if (
        type(instrument_ids) is not tuple
        or not instrument_ids
        or tuple(sorted(set(instrument_ids))) != instrument_ids
        or any(
            type(item) is not str or _INSTRUMENT_ID.fullmatch(item) is None
            for item in instrument_ids
        )
    ):
        _reject("DAILY_DECISION_SCOPE_INVALID")
    if type(trading_days) is not tuple or not trading_days:
        _reject("DAILY_DECISION_TRADING_DAYS_INVALID")
    _parse_day(target_date, "DAILY_DECISION_TARGET_DATE_INVALID")
    cutoff = _parse_instant(knowledge_cutoff, "DAILY_DECISION_TIME_INVALID")
    decision = _parse_instant(decision_at, "DAILY_DECISION_TIME_INVALID")
    clock = _validate_clock(reading)
    if cutoff > decision or decision > clock.lower:
        _reject("DAILY_DECISION_TIME_INVALID")

    try:
        block = daily_open_capability(policy.manifest())
    except (AttributeError, TypeError, ValueError, LedgerError):
        _reject("DAILY_DECISION_POLICY_INVALID")
    if block is None or type(block) is not dict:
        _reject("DAILY_DECISION_POLICY_INVALID")

    try:
        start, opening = daily_order_window(
            trading_days=trading_days,
            knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at,
            target_date=target_date,
        )
    except (AttributeError, TypeError, ValueError, ArithmeticError, LedgerError):
        _reject("DAILY_DECISION_WINDOW_INVALID")
    input_day = start.astimezone(SHANGHAI).date().isoformat()
    if cutoff < start or cutoff > decision or decision >= opening:
        _reject("DAILY_DECISION_WINDOW_INVALID")

    if (
        type(snapshot.source.provider_id) is not str
        or not snapshot.source.provider_id
    ):
        _reject("DAILY_DECISION_SOURCE_CONTAINER_INVALID")
    if snapshot.source_evidence_json is None:
        _reject("DAILY_DECISION_SOURCE_EVIDENCE_MISSING")

    selected_day = date.fromisoformat(input_day)
    marks: list[dict[str, Any]] = []
    producer_id: str | None = None
    for instrument_id in instrument_ids:
        try:
            bar = build_daily_open_bar(
                snapshot,
                instrument_id=instrument_id,
                trading_day=input_day,
                observed_at=clock,
            )
        except PaperDailyMarketDataError as exc:
            if exc.code in {
                "DAILY_OPEN_RAW_BAR_UNAVAILABLE",
                "DAILY_OPEN_TRADING_DAY_INVALID",
            }:
                _reject("DAILY_DECISION_RAW_BAR_UNAVAILABLE")
            if exc.code == "DAILY_OPEN_FUTURE_REJECTED":
                _reject("DAILY_DECISION_SOURCE_FUTURE")
            if exc.code in {
                "DAILY_OPEN_SOURCE_EVIDENCE_MISSING",
                "DAILY_OPEN_SOURCE_EVIDENCE_INVALID",
                "DAILY_OPEN_SOURCE_CONTRACT_UNSUPPORTED",
                "DAILY_OPEN_SOURCE_INCONSISTENT",
                "DAILY_OPEN_SOURCE_TIME_INVALID",
                "DAILY_OPEN_CAPTURE_TOO_EARLY",
                "DAILY_OPEN_BAR_REJECTED",
            }:
                _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")
            _reject("DAILY_DECISION_RAW_BAR_UNAVAILABLE")

        try:
            raw_row = snapshot.raw_bar(instrument_id, selected_day)
        except LookupError:
            _reject("DAILY_DECISION_RAW_BAR_UNAVAILABLE")
        if (
            raw_row.basis.value != "RAW"
            or raw_row.available_at.tzinfo is None
            or raw_row.available_at.utcoffset() is None
        ):
            _reject("DAILY_DECISION_RAW_BAR_UNAVAILABLE")
        if raw_row.available_at > cutoff:
            _reject("DAILY_DECISION_SOURCE_FUTURE")
        selected = _project_close(
            snapshot,
            instrument_id=instrument_id,
            input_day=input_day,
            value=bar.close,
            available_at=raw_row.available_at.isoformat(),
            cutoff=cutoff,
        )

        source, capture = selected["source"], selected["capture"]
        provider_id = source.get("provider_id")
        provider_contract_id = source.get("provider_contract_id")
        raw_row_digest = source.get("source_row_sha256")
        response_body_sha256 = capture.get("body_sha256")
        acquired_at_end = capture.get("acquired_at_end")
        if (
            type(provider_id) is not str
            or not provider_id
            or type(provider_contract_id) is not str
            or provider_contract_id != bar.provider_contract_id
            or provider_contract_id not in block["source_provider_contract_ids"]
            or type(raw_row_digest) is not str
            or _SHA256.fullmatch(raw_row_digest) is None
            or raw_row_digest != bar.source_row_digest
            or type(response_body_sha256) is not str
            or _SHA256.fullmatch(response_body_sha256) is None
            or response_body_sha256 != bar.response_digest
            or capture.get("provider_id") != provider_id
        ):
            _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")
        received = _parse_instant(
            acquired_at_end, "DAILY_DECISION_SOURCE_TIME_INVALID"
        )
        if received != bar.received_at or received > cutoff or received < start:
            _reject("DAILY_DECISION_SOURCE_TIME_INVALID")
        if producer_id is None:
            producer_id = provider_id
        elif provider_id != producer_id:
            _reject("DAILY_DECISION_SOURCE_PROVIDER_MIXED")

        marks.append({
            "instrument_id": instrument_id,
            "price": bar.close,
            "price_basis": "RAW",
            "event_time": input_day + "T15:00:00+08:00",
            "provider_id": producer_id,
            "raw_row_digest": bar.source_row_digest,
            "bar_interval": "1d",
            "daily_bar_complete": True,
            "received_at": acquired_at_end,
            "provider_contract_id": bar.provider_contract_id,
            "response_body_sha256": bar.response_digest,
            "daily_bar": bar.as_dict(),
        })

    if producer_id is None:
        _reject("DAILY_DECISION_SOURCE_EVIDENCE_INVALID")

    body: dict[str, Any] = {
        "schema": DAILY_DECISION_VALUATION_SCHEMA,
        "account_id": account_id,
        "ledger_version": ledger_version,
        "target_date": target_date,
        "clock_origin": clock.origin,
        "clock_lower": clock.lower.isoformat(),
        "clock_upper": clock.upper.isoformat(),
        "provider_id": producer_id,
        "instrument_ids": list(instrument_ids),
        "daily_decision_contract_id": DAILY_DECISION_VALUATION_CONTRACT,
        "valuation_purpose": DAILY_DECISION_VALUATION_PURPOSE,
        "market_input_day": input_day,
        "knowledge_cutoff": knowledge_cutoff,
        "decision_at": decision_at,
        "valid_until": opening.isoformat(),
        "source_container_id": snapshot.source.provider_id,
        "snapshot_id": snapshot.snapshot_id,
        "revision_id": snapshot.revision_id,
        "content_hash": snapshot.content_hash,
        "marks": marks,
    }
    if replay_clock_contract_id is not None:
        if replay_clock_contract_id != "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1":
            _reject("DAILY_DECISION_TIME_INVALID")
        body["replay_clock_contract_id"] = replay_clock_contract_id
    body["digest"] = hashlib.sha256(
        canonical(body).encode("utf-8")
    ).hexdigest()

    try:
        validate_daily_decision_marks(
            body,
            account_id=account_id,
            ledger_version=ledger_version,
            instrument_ids=instrument_ids,
            target_date=target_date,
            trading_days=trading_days,
            knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at,
            policy=policy,
            reading=clock,
            replay_clock_contract_id=replay_clock_contract_id,
        )
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, LedgerError):
        _reject("DAILY_DECISION_VALIDATOR_INVALID")
    return body
