"""Pure daily-close valuation assembly from one cold Snapshot.

The assembly clock and every source receipt may fall after the target
trading day's 15:35 completion, including on a later calendar day (D012 late
RAW facts). The explicit trading day, the 15:00 event time and the original
receipt timestamps are preserved exactly and are never rewritten to the
target day.

This module performs no acquisition, persistence, registry, grant, model
qualification, source-owner qualification, or execution-eligibility decision.
A returned valuation only binds exact cold Snapshot fields and local acquisition
facts. It does not confirm source authenticity, rights, publication time, or
permission to use the data; a production caller must still hold the original
source owner's qualification.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import json
import re
from typing import Any

from aq_next.data.snapshot_source_evidence import (
    SnapshotSourceEvidenceError,
    project_snapshot_model_input_evidence,
)
from aq_next.data.snapshots import Snapshot
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.persistence.ledger import ClockReading, canonical


VALUATION_SCHEMA = "AQN-PAPER-VALUATION-MARKS/1"
DAILY_CLOSE_VALUATION_PURPOSE = "DAILY_CLOSE_NAV"
DAILY_CLOSE_CONTRACT_ID = "AQN-PAPER-DAILY-CLOSE-NAV/1"
_LOCAL_TZ = timezone(timedelta(hours=8))
_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_SHA256 = re.compile(r"[0-9a-f]{64}")


class PaperDailyValuationError(ValueError):
    """A stable local refusal that leaves the requested fact unknown."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _parse_instant(value: Any, code: str) -> datetime:
    if type(value) is not str or len(value) > 64:
        raise PaperDailyValuationError(code)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        raise PaperDailyValuationError(code) from None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise PaperDailyValuationError(code)
    return parsed


def build_daily_close_marks(
    snapshot: Snapshot,
    *,
    account_id: str,
    ledger_version: int,
    instrument_ids: tuple[str, ...] | list[str],
    trading_day: str,
    reading: ClockReading,
) -> dict:
    """Build the exact D007/D011 daily-close valuation from cold source facts.

    ``instrument_ids`` must already be the complete, sorted canonical holding
    scope required by the caller; this function cannot inspect a Ledger and
    therefore cannot prove that scope is complete. The returned evidence only
    says that each selected RAW field matches the cold Snapshot and records the
    original acquisition time. The reading and the receipts may be later than
    the target trading day's completion; they are never rewritten, and this
    function grants no daily-close eligibility and rebuilds no historical
    financial state. It is not source authenticity, rights, model
    input, source-owner, or execution qualification.
    """
    if type(snapshot) is not Snapshot:
        raise PaperDailyValuationError("DAILY_CLOSE_SNAPSHOT_INVALID")
    if type(account_id) is not str or not account_id:
        raise PaperDailyValuationError("DAILY_CLOSE_ACCOUNT_INVALID")
    if type(ledger_version) is not int or ledger_version < 0:
        raise PaperDailyValuationError("DAILY_CLOSE_LEDGER_VERSION_INVALID")
    if type(trading_day) is not str:
        raise PaperDailyValuationError("DAILY_CLOSE_TRADING_DAY_INVALID")
    try:
        selected_day = date.fromisoformat(trading_day)
    except ValueError:
        raise PaperDailyValuationError("DAILY_CLOSE_TRADING_DAY_INVALID") from None
    if selected_day.isoformat() != trading_day:
        raise PaperDailyValuationError("DAILY_CLOSE_TRADING_DAY_INVALID")
    if type(reading) is not ClockReading or type(reading.origin) is not str or not reading.origin:
        raise PaperDailyValuationError("DAILY_CLOSE_CLOCK_INVALID")

    complete_not_before = datetime.combine(selected_day, DAILY_COMPLETION_TIME, tzinfo=_LOCAL_TZ)
    if (
        type(reading.lower) is not datetime
        or type(reading.upper) is not datetime
        or reading.lower.tzinfo is None
        or reading.lower.utcoffset() is None
        or reading.upper.tzinfo is None
        or reading.upper.utcoffset() is None
        or reading.lower > reading.upper
    ):
        raise PaperDailyValuationError("DAILY_CLOSE_CLOCK_INVALID")
    # Only the completion instant is anchored to the explicit trading day;
    # the reading may be taken later, including on another calendar day. The
    # trading day itself is never guessed from the reading.
    if reading.lower.astimezone(_LOCAL_TZ) < complete_not_before:
        raise PaperDailyValuationError("DAILY_CLOSE_CLOCK_INVALID")

    if type(instrument_ids) not in (tuple, list) or not instrument_ids:
        raise PaperDailyValuationError("DAILY_CLOSE_SCOPE_MISSING")
    canonical_ids = list(instrument_ids)
    if (
        any(type(item) is not str or _INSTRUMENT_ID.fullmatch(item) is None for item in canonical_ids)
        or len(set(canonical_ids)) != len(canonical_ids)
        or canonical_ids != sorted(canonical_ids)
    ):
        raise PaperDailyValuationError("DAILY_CLOSE_SCOPE_INVALID")

    # The Snapshot root source may only be a container identity. The actual
    # producer is read per field from the original source evidence helper
    # below; this container label is never used as a producer or a grant.
    source_container_id = snapshot.source.provider_id
    if type(source_container_id) is not str or not source_container_id:
        raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_UNAVAILABLE")
    if snapshot.source_evidence_json is None:
        raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_MISSING")

    marks: list[dict[str, Any]] = []
    observed_providers: set[str] = set()
    for instrument_id in canonical_ids:
        try:
            bar = snapshot.raw_bar(instrument_id, selected_day)
        except LookupError:
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_BAR_UNAVAILABLE") from None
        if bar.basis.value != "RAW":
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_BAR_UNAVAILABLE")
        try:
            close = Decimal(str(bar.close))
        except Exception:
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_CLOSE_INVALID") from None
        if not close.is_finite() or close <= 0:
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_CLOSE_INVALID")
        if bar.available_at.tzinfo is None or bar.available_at.utcoffset() is None:
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_BAR_TIME_INVALID")
        if bar.available_at > reading.lower:
            raise PaperDailyValuationError("DAILY_CLOSE_RAW_BAR_FROM_FUTURE")

        records_json = json.dumps(
            [{
                "value": str(bar.close),
                "unit": "CNY_PER_SHARE",
                "trade_date": trading_day,
                "available_at": bar.available_at.isoformat(),
                "price_basis": "RAW",
            }],
            ensure_ascii=False,
            separators=(",", ":"),
        )
        try:
            projection = project_snapshot_model_input_evidence(
                snapshot,
                instrument_id=instrument_id,
                domain="MARKET",
                field="close",
                price_basis="RAW",
                records_json=records_json,
                knowledge_cutoff=reading.lower,
            )
        except SnapshotSourceEvidenceError:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_INVALID") from None
        if type(projection) is not dict or type(projection.get("records")) is not list or len(projection["records"]) != 1:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_INVALID")

        selected = projection["records"][0]
        if type(selected) is not dict:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_INVALID")
        source, capture = selected.get("source"), selected.get("capture")
        if type(source) is not dict or type(capture) is not dict:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_INVALID")

        provider_id = source.get("provider_id")
        provider_contract_id = source.get("provider_contract_id")
        raw_row_digest = source.get("source_row_sha256")
        body_sha256 = capture.get("body_sha256")
        received_at = capture.get("acquired_at_end")
        if (
            type(provider_id) is not str
            or not provider_id
            or type(provider_contract_id) is not str
            or not 1 <= len(provider_contract_id) <= 256
            or type(raw_row_digest) is not str
            or _SHA256.fullmatch(raw_row_digest) is None
            or type(body_sha256) is not str
            or _SHA256.fullmatch(body_sha256) is None
        ):
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_EVIDENCE_INVALID")
        observed_providers.add(provider_id)
        if capture.get("provider_id") != provider_id:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_PROVIDER_MISMATCH")

        received = _parse_instant(received_at, "DAILY_CLOSE_SOURCE_TIME_INVALID")
        if received < complete_not_before or received > reading.lower:
            raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_TIME_INVALID")

        marks.append({
            "instrument_id": instrument_id,
            "price": str(bar.close),
            "price_basis": "RAW",
            "event_time": trading_day + "T15:00:00+08:00",
            "provider_id": provider_id,
            "raw_row_digest": raw_row_digest,
            "bar_interval": "1d",
            "daily_bar_complete": True,
            "received_at": received_at,
            "provider_contract_id": provider_contract_id,
            "response_body_sha256": body_sha256,
        })

    if len(observed_providers) != 1:
        raise PaperDailyValuationError("DAILY_CLOSE_SOURCE_PROVIDER_MISMATCH")
    producer_id = next(iter(observed_providers))

    body: dict[str, Any] = {
        "schema": VALUATION_SCHEMA,
        "account_id": account_id,
        "ledger_version": ledger_version,
        "target_date": trading_day,
        "clock_origin": reading.origin,
        "provider_id": producer_id,
        "instrument_ids": canonical_ids,
        "marks": marks,
        "valuation_purpose": DAILY_CLOSE_VALUATION_PURPOSE,
        "daily_close_contract_id": DAILY_CLOSE_CONTRACT_ID,
        "snapshot_id": snapshot.snapshot_id,
        "revision_id": snapshot.revision_id,
        "content_hash": snapshot.content_hash,
    }
    body["digest"] = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
    return body