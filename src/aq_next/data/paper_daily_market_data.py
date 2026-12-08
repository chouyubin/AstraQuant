"""FACTS_ONLY assembly of one exact RAW daily bar from a cold Snapshot.

This module performs no acquisition, persistence, registry, grant, source-owner
qualification, Paper eligibility, model qualification, or execution decision.
It only normalizes already cold-validated RAW Snapshot facts. A returned bar
does not express source qualification or readiness, authenticity, licensing,
or permission to trade; a production caller must still bind the original
source owner's independent qualification. The Snapshot's root source may be
only a container identity, so the actual producer is read from the selected
row and per-field evidence.

The local 15:35 completion rule is a conservative local simulation rule, not a
provider publication timestamp or real queue finality. Rights and source
authenticity remain exactly the original UNKNOWN/UNVERIFIED states. This module
does not solve historical model PIT or physical logical-clock mapping.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
import re
from typing import Any

from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
)
from aq_next.data.free_market_data import (
    EASTMONEY_SOURCE,
    EFINANCE_PROVIDER_ID,
)
from aq_next.data.snapshot_source_evidence import (
    SnapshotSourceEvidenceError,
    project_snapshot_model_input_evidence,
)
from aq_next.data.snapshots import PriceBasis, Snapshot
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import ClockReading


_SHANGHAI = timezone(timedelta(hours=8))
_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")

_SUPPORTED_DAILY_FACT_CONTRACTS = (
    EFINANCE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
)
_SUPPORTED_DAILY_FACT_SOURCES = {
    EFINANCE_PROVIDER_ID: (EFINANCE_PROVIDER_ID, EASTMONEY_SOURCE),
    AKSHARE_TENCENT_CONTRACT_ID: (
        AKSHARE_PROVIDER_ID,
        AKSHARE_TENCENT_UPSTREAM,
    ),
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID: (
        AKSHARE_PROVIDER_ID,
        AKSHARE_EASTMONEY_UPSTREAM,
    ),
}
_FIELD_UNITS = {
    "open": "CNY_PER_SHARE",
    "high": "CNY_PER_SHARE",
    "low": "CNY_PER_SHARE",
    "close": "CNY_PER_SHARE",
    "volume": "SHARE",
    "amount_cny": "CNY",
}


class PaperDailyMarketDataError(ValueError):
    """A stable local refusal that leaves the requested fact unknown."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def supported_daily_fact_provider_contract_ids() -> tuple[str, ...]:
    """Return FACTS_ONLY daily contracts this function can normalize.

    This is a list of implemented cold-data field-normalization capabilities.
    It is not a registry entry, source grant, source-owner qualification,
    Paper eligibility, readiness, or any other claimed right.
    """
    return _SUPPORTED_DAILY_FACT_CONTRACTS


def _reject(code: str) -> None:
    raise PaperDailyMarketDataError(code)


def _parse_iso_day(value: object, code: str) -> date:
    if type(value) is not str or _ISO_DATE.fullmatch(value) is None:
        _reject(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _reject(code)
    if parsed.isoformat() != value:
        _reject(code)
    return parsed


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


def _validate_observed_clock(value: object) -> ClockReading:
    if type(value) is not ClockReading:
        _reject("DAILY_OPEN_OBSERVED_CLOCK_INVALID")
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
        _reject("DAILY_OPEN_OBSERVED_CLOCK_INVALID")
    return value


def _project_field(
    snapshot: Snapshot,
    *,
    instrument_id: str,
    trading_day: str,
    field: str,
    value: str,
    available_at: str,
    cutoff: datetime,
) -> dict[str, Any]:
    record = {
        "value": value,
        "unit": _FIELD_UNITS[field],
        "trade_date": trading_day,
        "available_at": available_at,
        "price_basis": "RAW",
    }
    try:
        projection = project_snapshot_model_input_evidence(
            snapshot,
            instrument_id=instrument_id,
            domain="MARKET",
            field=field,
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
            _reject("DAILY_OPEN_SOURCE_EVIDENCE_MISSING")
        if exc.code == "SOURCE_EVIDENCE_AFTER_CUTOFF":
            _reject("DAILY_OPEN_FUTURE_REJECTED")
        _reject("DAILY_OPEN_SOURCE_EVIDENCE_INVALID")

    if (
        type(projection) is not dict
        or type(projection.get("records")) is not list
        or len(projection["records"]) != 1
        or type(projection["records"][0]) is not dict
    ):
        _reject("DAILY_OPEN_SOURCE_EVIDENCE_INVALID")
    selected = projection["records"][0]
    source, capture = selected.get("source"), selected.get("capture")
    if (
        type(selected.get("record")) is not dict
        or selected["record"] != record
        or type(source) is not dict
        or type(capture) is not dict
        or type(source.get("field_sources")) is not dict
        or field not in source["field_sources"]
        or type(source["field_sources"][field]) is not dict
        or source["field_sources"][field].get("unit") != _FIELD_UNITS[field]
    ):
        _reject("DAILY_OPEN_SOURCE_EVIDENCE_INVALID")
    return selected


def build_daily_open_bar(
    snapshot: Snapshot,
    *,
    instrument_id: str,
    trading_day: str,
    observed_at: ClockReading,
) -> DailyOpenBar:
    """Build one exact D007/D012 RAW daily bar from a cold Snapshot.

    The caller must supply the exact ``Snapshot`` produced by the original
    cold ``SnapshotStore`` read. The result only states normalized raw facts
    and local acquisition time; it grants no source, model, Paper, or
    execution right. Real collection may occur after ``trading_day`` and keeps
    that actual time; ``observed_at`` must remain the real observation clock.
    """
    if type(snapshot) is not Snapshot:
        _reject("DAILY_OPEN_SNAPSHOT_INVALID")
    if type(instrument_id) is not str or _INSTRUMENT_ID.fullmatch(instrument_id) is None:
        _reject("DAILY_OPEN_INSTRUMENT_ID_INVALID")
    _parse_iso_day(trading_day, "DAILY_OPEN_TRADING_DAY_INVALID")
    clock = _validate_observed_clock(observed_at)
    if (
        type(snapshot.source.provider_id) is not str
        or not snapshot.source.provider_id
    ):
        _reject("DAILY_OPEN_SOURCE_CONTAINER_INVALID")
    if snapshot.source_evidence_json is None:
        _reject("DAILY_OPEN_SOURCE_EVIDENCE_MISSING")

    selected_day = date.fromisoformat(trading_day)
    try:
        bar = snapshot.raw_bar(instrument_id, selected_day)
    except LookupError:
        _reject("DAILY_OPEN_RAW_BAR_UNAVAILABLE")
    if (
        bar.basis is not PriceBasis.RAW
        or bar.available_at.tzinfo is None
        or bar.available_at.utcoffset() is None
        or bar.available_at > clock.lower
    ):
        _reject("DAILY_OPEN_RAW_BAR_UNAVAILABLE")

    available_at = bar.available_at.isoformat()
    field_values = {
        "open": str(bar.open),
        "high": str(bar.high),
        "low": str(bar.low),
        "close": str(bar.close),
        "volume": str(bar.volume),
    }
    if bar.amount_cny is not None:
        field_values["amount_cny"] = str(bar.amount_cny)

    baseline_source: dict[str, Any] | None = None
    baseline_capture: dict[str, Any] | None = None
    baseline_first_capture: Any = object()
    baseline_record: dict[str, Any] | None = None
    first_source: dict[str, Any] | None = None
    first_capture: dict[str, Any] | None = None

    for field, value in field_values.items():
        selected = _project_field(
            snapshot,
            instrument_id=instrument_id,
            trading_day=trading_day,
            field=field,
            value=value,
            available_at=available_at,
            cutoff=clock.lower,
        )
        source = selected["source"]
        capture = selected["capture"]
        selected_first_capture = selected.get("first_observation_capture")
        source_core = {
            key: item
            for key, item in source.items()
            if key != "field_sources"
        }
        record_common = {
            key: selected["record"][key]
            for key in ("trade_date", "available_at", "price_basis")
        }
        if baseline_source is None:
            baseline_source = source_core
            baseline_capture = capture
            baseline_first_capture = selected_first_capture
            baseline_record = record_common
            first_source = source
            first_capture = capture
        elif (
            source_core != baseline_source
            or capture != baseline_capture
            or selected_first_capture != baseline_first_capture
            or record_common != baseline_record
        ):
            _reject("DAILY_OPEN_SOURCE_INCONSISTENT")

    if first_source is None or first_capture is None:
        _reject("DAILY_OPEN_SOURCE_EVIDENCE_INVALID")

    provider_id = first_source.get("provider_id")
    provider_contract_id = first_source.get("provider_contract_id")
    upstream = first_source.get("upstream")
    source_row_digest = first_source.get("source_row_sha256")
    response_digest = first_capture.get("body_sha256")
    if (
        type(provider_id) is not str
        or not provider_id
        or type(provider_contract_id) is not str
        or type(upstream) is not str
        or not upstream
        or provider_contract_id not in _SUPPORTED_DAILY_FACT_CONTRACTS
        or _SUPPORTED_DAILY_FACT_SOURCES.get(provider_contract_id)
        != (provider_id, upstream)
        or type(source_row_digest) is not str
        or _SHA256.fullmatch(source_row_digest) is None
        or type(response_digest) is not str
        or _SHA256.fullmatch(response_digest) is None
    ):
        _reject("DAILY_OPEN_SOURCE_CONTRACT_UNSUPPORTED")

    received_at = _parse_instant(
        first_capture.get("acquired_at_end"),
        "DAILY_OPEN_SOURCE_TIME_INVALID",
    )
    capture_started_at = _parse_instant(
        first_capture.get("acquired_at_start"),
        "DAILY_OPEN_SOURCE_TIME_INVALID",
    )
    complete_not_before = datetime.combine(
        selected_day,
        DAILY_COMPLETION_TIME,
        tzinfo=_SHANGHAI,
    )
    if (
        capture_started_at > received_at
        or received_at < complete_not_before
        or received_at < bar.available_at
    ):
        _reject("DAILY_OPEN_CAPTURE_TOO_EARLY")
    if received_at > clock.lower:
        _reject("DAILY_OPEN_FUTURE_REJECTED")

    try:
        return DailyOpenBar(
            instrument_id=instrument_id,
            trading_day=trading_day,
            open=str(bar.open),
            high=str(bar.high),
            low=str(bar.low),
            close=str(bar.close),
            volume=bar.volume,
            amount_cny=None if bar.amount_cny is None else str(bar.amount_cny),
            provider_contract_id=provider_contract_id,
            source_row_digest=source_row_digest,
            response_digest=response_digest,
            received_at=received_at,
            daily_bar_complete=True,
        )
    except ValueError:
        _reject("DAILY_OPEN_BAR_REJECTED")