"""FACTS_ONLY D015 daily-risk observation valuation from cold RAW facts.

This module assembles and revalidates one immutable daily reference using the
original cold Snapshot, original calendar, original policy selection, and the
caller-supplied observation clock.  It performs no acquisition, persistence,
registry, source qualification, rights decision, model qualification, Paper
eligibility, runtime readiness, or network operation.  A digest binds the
exact body only; it grants no source, market-freshness, or execution right.
The reference proves state under the same daily close facts, never a newer
minute quote inside the continuous safety-recovery interval.
"""
from __future__ import annotations

from datetime import date, datetime, time
import hashlib
import json
import re
from typing import Any

from aq_next.data import paper_daily_market_data as _daily_market_data
from aq_next.data.paper_daily_market_data import (
    PaperDailyMarketDataError,
    build_daily_open_bar,
    supported_daily_fact_provider_contract_ids,
)
from aq_next.data.snapshot_source_evidence import (
    SnapshotSourceEvidenceError,
    project_snapshot_model_input_evidence,
)
from aq_next.data.snapshots import Snapshot
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import (
    ClockReading,
    LedgerError,
    SHANGHAI,
    canonical,
    daily_open_capability,
    money,
)


DAILY_RISK_OBSERVATION_CONTRACT = "AQN-PAPER-DAILY-RISK-OBSERVATION/1"
DAILY_RISK_OBSERVATION_PURPOSE = "DAILY_RISK_OBSERVATION"
DAILY_RISK_OBSERVATION_SCHEMA = "AQN-PAPER-VALUATION-MARKS/1"

_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_ISO_DATE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")

# The original normalizer owns this mapping.  Reusing it prevents this pure
# validator from inventing a second provider/upstream compatibility table.
_KNOWN_DAILY_FACT_SOURCES = _daily_market_data._SUPPORTED_DAILY_FACT_SOURCES


class PaperDailyRiskObservationError(ValueError):
    """A stable local refusal that leaves the requested facts unknown."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _reject(code: str) -> None:
    raise PaperDailyRiskObservationError(code)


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
    if type(value) is not str or _ISO_DATE.fullmatch(value) is None:
        _reject(code)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _reject(code)
    if parsed.isoformat() != value:
        _reject(code)
    return parsed


def _validate_scope(value: object) -> tuple[str, ...]:
    if (
        type(value) is not tuple
        or not value
        or tuple(sorted(set(value))) != value
        or any(
            type(item) is not str or _INSTRUMENT_ID.fullmatch(item) is None
            for item in value
        )
    ):
        _reject("DAILY_RISK_OBSERVATION_SCOPE_INVALID")
    return value


def _validate_calendar(value: object) -> tuple[date, ...]:
    if type(value) is not tuple or not value:
        _reject("DAILY_RISK_OBSERVATION_CALENDAR_INVALID")
    parsed: list[date] = []
    previous: date | None = None
    for item in value:
        current = _parse_day(item, "DAILY_RISK_OBSERVATION_CALENDAR_INVALID")
        if previous is not None and current <= previous:
            _reject("DAILY_RISK_OBSERVATION_CALENDAR_INVALID")
        parsed.append(current)
        previous = current
    return tuple(parsed)


def _validate_reading(value: object) -> tuple[ClockReading, str]:
    if type(value) is not ClockReading:
        _reject("DAILY_RISK_OBSERVATION_CLOCK_INVALID")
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
        _reject("DAILY_RISK_OBSERVATION_CLOCK_INVALID")
    lower_day = value.lower.astimezone(SHANGHAI).date()
    upper_day = value.upper.astimezone(SHANGHAI).date()
    if lower_day != upper_day:
        _reject("DAILY_RISK_OBSERVATION_CROSS_MIDNIGHT_REJECTED")
    return value, lower_day.isoformat()


def _policy_contract(policy: object) -> tuple[str, dict, set[str], set[str]]:
    try:
        manifest = policy.manifest()
        block = daily_open_capability(manifest)
    except (AttributeError, TypeError, ValueError, LedgerError):
        _reject("DAILY_RISK_OBSERVATION_POLICY_INVALID")
    if type(manifest) is not dict or type(block) is not dict:
        _reject("DAILY_RISK_OBSERVATION_POLICY_INVALID")
    policy_id = manifest.get("policy_id")
    declared_policy_id = getattr(policy, "policy_id", policy_id)
    if (
        type(policy_id) is not str
        or not policy_id
        or declared_policy_id != policy_id
    ):
        _reject("DAILY_RISK_OBSERVATION_POLICY_INVALID")
    selected_raw = block.get("source_provider_contract_ids")
    if type(selected_raw) is not list:
        _reject("DAILY_RISK_OBSERVATION_POLICY_INVALID")
    selected = set(selected_raw)
    supported = set(supported_daily_fact_provider_contract_ids())
    if not selected or not (selected & supported):
        _reject("DAILY_RISK_OBSERVATION_POLICY_SOURCE_SELECTION_UNSUPPORTED")
    return policy_id, block, selected, supported


def _select_reference(
    calendar: tuple[date, ...],
    reading: ClockReading,
) -> tuple[str, datetime]:
    completed = [
        day
        for day in calendar
        if datetime.combine(day, DAILY_COMPLETION_TIME, tzinfo=SHANGHAI)
        <= reading.lower
    ]
    if not completed:
        _reject("DAILY_RISK_OBSERVATION_COMPLETE_DAY_UNKNOWN")
    market_day = completed[-1]
    market_index = calendar.index(market_day)
    if market_index + 1 >= len(calendar):
        _reject("DAILY_RISK_OBSERVATION_CALENDAR_TAIL_UNKNOWN")
    valid_until = datetime.combine(
        calendar[market_index + 1],
        DAILY_COMPLETION_TIME,
        tzinfo=SHANGHAI,
    )
    if reading.upper >= valid_until:
        _reject("DAILY_RISK_OBSERVATION_REFERENCE_EXPIRED")
    return market_day.isoformat(), valid_until


def _project_close(
    snapshot: Snapshot,
    *,
    instrument_id: str,
    input_day: str,
    value: str,
    available_at: str,
    cutoff: datetime,
    bar: DailyOpenBar,
) -> tuple[dict[str, Any], dict[str, Any]]:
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
            _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_MISSING")
        if exc.code == "SOURCE_EVIDENCE_AFTER_CUTOFF":
            _reject("DAILY_RISK_OBSERVATION_SOURCE_FUTURE")
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")

    if (
        type(projection) is not dict
        or type(projection.get("records")) is not list
        or len(projection["records"]) != 1
        or type(projection["records"][0]) is not dict
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")
    selected = projection["records"][0]
    source, capture = selected.get("source"), selected.get("capture")
    if (
        type(selected.get("record")) is not dict
        or selected["record"] != record
        or type(source) is not dict
        or type(capture) is not dict
        or source.get("instrument_id") != instrument_id
        or source.get("record_date") != input_day
        or source.get("price_basis") != "RAW"
        or type(source.get("field_sources")) is not dict
        or "close" not in source["field_sources"]
        or type(source["field_sources"]["close"]) is not dict
        or source["field_sources"]["close"].get("unit") != "CNY_PER_SHARE"
        or source.get("source_row_sha256") != bar.source_row_digest
        or capture.get("instrument_id") != instrument_id
        or capture.get("price_basis") != "RAW"
        or capture.get("provider_id") != source.get("provider_id")
        or capture.get("provider_contract_id") != source.get("provider_contract_id")
        or capture.get("upstream") != source.get("upstream")
        or capture.get("body_sha256") != bar.response_digest
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")
    received = _parse_instant(
        capture.get("acquired_at_end"),
        "DAILY_RISK_OBSERVATION_SOURCE_TIME_INVALID",
    )
    if received != bar.received_at:
        _reject("DAILY_RISK_OBSERVATION_SOURCE_TIME_INVALID")
    return source, capture


def _map_bar_error(exc: PaperDailyMarketDataError) -> None:
    if exc.code in {
        "DAILY_OPEN_RAW_BAR_UNAVAILABLE",
        "DAILY_OPEN_TRADING_DAY_INVALID",
    }:
        _reject("DAILY_RISK_OBSERVATION_RAW_BAR_UNAVAILABLE")
    if exc.code == "DAILY_OPEN_FUTURE_REJECTED":
        _reject("DAILY_RISK_OBSERVATION_SOURCE_FUTURE")
    if exc.code in {
        "DAILY_OPEN_SOURCE_EVIDENCE_MISSING",
        "DAILY_OPEN_SOURCE_EVIDENCE_INVALID",
        "DAILY_OPEN_SOURCE_CONTRACT_UNSUPPORTED",
        "DAILY_OPEN_SOURCE_INCONSISTENT",
        "DAILY_OPEN_SOURCE_TIME_INVALID",
        "DAILY_OPEN_CAPTURE_TOO_EARLY",
        "DAILY_OPEN_BAR_REJECTED",
        "DAILY_OPEN_SNAPSHOT_INVALID",
        "DAILY_OPEN_INSTRUMENT_ID_INVALID",
        "DAILY_OPEN_OBSERVED_CLOCK_INVALID",
        "DAILY_OPEN_SOURCE_CONTAINER_INVALID",
    }:
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")
    _reject("DAILY_RISK_OBSERVATION_RAW_BAR_UNAVAILABLE")


def build_daily_risk_observation_marks(
    snapshot: Snapshot,
    *,
    account_id: str,
    ledger_version: int,
    instrument_ids: tuple[str, ...],
    calendar_id: str,
    trading_days: tuple[str, ...],
    policy: Any,
    reading: ClockReading,
) -> dict:
    """Build one exact D015 daily-risk observation from cold source facts.

    The caller supplies the original cold Snapshot, complete declared scope,
    original calendar, original policy, and real observation clock.  The
    function cannot prove that the supplied scope is the account's complete
    holding scope; source rights, current source qualification, ledger state,
    lock state, and runtime eligibility remain with their original owners.
    """
    if type(snapshot) is not Snapshot:
        _reject("DAILY_RISK_OBSERVATION_SNAPSHOT_INVALID")
    if type(account_id) is not str or not account_id:
        _reject("DAILY_RISK_OBSERVATION_ACCOUNT_INVALID")
    if type(ledger_version) is not int or ledger_version < 0:
        _reject("DAILY_RISK_OBSERVATION_LEDGER_VERSION_INVALID")
    if type(calendar_id) is not str or not calendar_id:
        _reject("DAILY_RISK_OBSERVATION_CALENDAR_ID_INVALID")
    scope = _validate_scope(instrument_ids)
    calendar = _validate_calendar(trading_days)
    clock, target_date = _validate_reading(reading)
    policy_id, _block, selected, supported = _policy_contract(policy)
    market_input_day, valid_until = _select_reference(calendar, clock)
    complete_not_before = datetime.combine(
        date.fromisoformat(market_input_day),
        DAILY_COMPLETION_TIME,
        tzinfo=SHANGHAI,
    )

    if (
        type(snapshot.source.provider_id) is not str
        or not snapshot.source.provider_id
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_CONTAINER_INVALID")
    if snapshot.source_evidence_json is None:
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_MISSING")

    selected_day = date.fromisoformat(market_input_day)
    mark_rows: list[dict[str, Any]] = []
    producer_id: str | None = None
    producer_contract: str | None = None
    producer_upstream: str | None = None

    for instrument_id in scope:
        try:
            bar = build_daily_open_bar(
                snapshot,
                instrument_id=instrument_id,
                trading_day=market_input_day,
                observed_at=clock,
            )
        except PaperDailyMarketDataError as exc:
            _map_bar_error(exc)

        try:
            raw_row = snapshot.raw_bar(instrument_id, selected_day)
        except LookupError:
            _reject("DAILY_RISK_OBSERVATION_RAW_BAR_UNAVAILABLE")
        if (
            raw_row.basis.value != "RAW"
            or raw_row.available_at.tzinfo is None
            or raw_row.available_at.utcoffset() is None
            or raw_row.available_at > clock.lower
        ):
            _reject("DAILY_RISK_OBSERVATION_RAW_BAR_UNAVAILABLE")

        source, capture = _project_close(
            snapshot,
            instrument_id=instrument_id,
            input_day=market_input_day,
            value=bar.close,
            available_at=raw_row.available_at.isoformat(),
            cutoff=clock.lower,
            bar=bar,
        )
        provider_id = source.get("provider_id")
        provider_contract_id = source.get("provider_contract_id")
        upstream = source.get("upstream")
        raw_row_digest = source.get("source_row_sha256")
        response_body_sha256 = capture.get("body_sha256")
        received = _parse_instant(
            capture.get("acquired_at_end"),
            "DAILY_RISK_OBSERVATION_SOURCE_TIME_INVALID",
        )
        if (
            type(provider_id) is not str
            or not provider_id
            or type(provider_contract_id) is not str
            or provider_contract_id != bar.provider_contract_id
            or provider_contract_id not in selected
            or provider_contract_id not in supported
            or type(upstream) is not str
            or not upstream
            or _KNOWN_DAILY_FACT_SOURCES.get(provider_contract_id)
            != (provider_id, upstream)
            or type(raw_row_digest) is not str
            or _SHA256.fullmatch(raw_row_digest) is None
            or raw_row_digest != bar.source_row_digest
            or type(response_body_sha256) is not str
            or _SHA256.fullmatch(response_body_sha256) is None
            or response_body_sha256 != bar.response_digest
            or received != bar.received_at
            or received < complete_not_before
            or received > clock.lower
        ):
            _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")

        if producer_id is None:
            producer_id = provider_id
            producer_contract = provider_contract_id
            producer_upstream = upstream
        elif (
            provider_id != producer_id
            or provider_contract_id != producer_contract
            or upstream != producer_upstream
        ):
            _reject("DAILY_RISK_OBSERVATION_SOURCE_PROVIDER_MIXED")

        mark_rows.append({
            "instrument_id": instrument_id,
            "price": bar.close,
            "price_basis": "RAW",
            "event_time": market_input_day + "T15:00:00+08:00",
            "provider_id": producer_id,
            "raw_row_digest": bar.source_row_digest,
            "bar_interval": "1d",
            "daily_bar_complete": True,
            "received_at": capture.get("acquired_at_end"),
            "provider_contract_id": bar.provider_contract_id,
            "response_body_sha256": bar.response_digest,
            "upstream": upstream,
            "daily_bar": bar.as_dict(),
        })

    if (
        producer_id is None
        or producer_contract is None
        or producer_upstream is None
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_EVIDENCE_INVALID")

    body: dict[str, Any] = {
        "schema": DAILY_RISK_OBSERVATION_SCHEMA,
        "account_id": account_id,
        "ledger_version": ledger_version,
        "target_date": target_date,
        "clock_origin": clock.origin,
        "clock_lower": clock.lower.isoformat(),
        "clock_upper": clock.upper.isoformat(),
        "provider_id": producer_id,
        "provider_contract_id": producer_contract,
        "upstream": producer_upstream,
        "instrument_ids": list(scope),
        "daily_observation_contract_id": DAILY_RISK_OBSERVATION_CONTRACT,
        "valuation_purpose": DAILY_RISK_OBSERVATION_PURPOSE,
        "policy_id": policy_id,
        "calendar_id": calendar_id,
        "market_input_day": market_input_day,
        "reference_valid_until": valid_until.isoformat(),
        "snapshot_id": snapshot.snapshot_id,
        "revision_id": snapshot.revision_id,
        "content_hash": snapshot.content_hash,
        "marks": mark_rows,
    }
    if snapshot.source.provider_id != producer_id:
        body["source_container_id"] = snapshot.source.provider_id
    body["digest"] = hashlib.sha256(
        canonical(body).encode("utf-8")
    ).hexdigest()

    validate_daily_risk_observation_marks(
        body,
        account_id=account_id,
        ledger_version=ledger_version,
        instrument_ids=scope,
        calendar_id=calendar_id,
        trading_days=trading_days,
        policy=policy,
        reading=clock,
    )
    return body


def _validate_body_and_rows(
    marks: Any,
    *,
    account_id: str,
    ledger_version: int,
    instrument_ids: tuple[str, ...],
    calendar_id: str,
    policy_id: str,
    selected: set[str],
    supported: set[str],
    reading: ClockReading,
    market_input_day: str,
    valid_until: datetime,
) -> dict[str, dict[str, Any]]:
    if type(marks) is not dict:
        _reject("DAILY_RISK_OBSERVATION_BODY_INVALID")
    body = {key: value for key, value in marks.items() if key != "digest"}
    try:
        digest = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
    except (TypeError, ValueError):
        _reject("DAILY_RISK_OBSERVATION_BODY_INVALID")

    if (
        marks.get("schema") != DAILY_RISK_OBSERVATION_SCHEMA
        or marks.get("daily_observation_contract_id")
        != DAILY_RISK_OBSERVATION_CONTRACT
        or marks.get("valuation_purpose") != DAILY_RISK_OBSERVATION_PURPOSE
        or marks.get("account_id") != account_id
        or marks.get("ledger_version") != ledger_version
        or marks.get("instrument_ids") != list(instrument_ids)
        or marks.get("policy_id") != policy_id
        or marks.get("calendar_id") != calendar_id
        or marks.get("market_input_day") != market_input_day
        or marks.get("reference_valid_until") != valid_until.isoformat()
        or marks.get("digest") != digest
        or type(marks.get("provider_id")) is not str
        or not marks["provider_id"]
        or type(marks.get("provider_contract_id")) is not str
        or type(marks.get("upstream")) is not str
        or not marks["upstream"]
        or type(marks.get("snapshot_id")) is not str
        or not marks["snapshot_id"]
        or type(marks.get("revision_id")) is not str
        or not marks["revision_id"]
        or type(marks.get("content_hash")) is not str
        or not marks["content_hash"]
        or type(marks.get("marks")) is not list
    ):
        _reject("DAILY_RISK_OBSERVATION_BODY_BINDING_INVALID")

    container = marks.get("source_container_id")
    if container is not None and (
        type(container) is not str
        or not container
        or container == marks["provider_id"]
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_CONTAINER_INVALID")

    body_lower = _parse_instant(
        marks.get("clock_lower"),
        "DAILY_RISK_OBSERVATION_CLOCK_INVALID",
    )
    body_upper = _parse_instant(
        marks.get("clock_upper"),
        "DAILY_RISK_OBSERVATION_CLOCK_INVALID",
    )
    body_target = marks.get("target_date")
    if (
        type(body_target) is not str
        or marks.get("clock_origin") != reading.origin
        or body_lower > body_upper
        or body_lower > reading.lower
        or body_upper > reading.upper
        or body_lower.astimezone(SHANGHAI).date().isoformat() != body_target
        or body_upper.astimezone(SHANGHAI).date().isoformat() != body_target
        or body_lower
        < datetime.combine(
            date.fromisoformat(market_input_day),
            DAILY_COMPLETION_TIME,
            tzinfo=SHANGHAI,
        )
    ):
        _reject("DAILY_RISK_OBSERVATION_CLOCK_BINDING_INVALID")

    known_source = _KNOWN_DAILY_FACT_SOURCES.get(
        marks["provider_contract_id"]
    )
    if (
        marks["provider_contract_id"] not in selected
        or marks["provider_contract_id"] not in supported
        or known_source
        != (marks["provider_id"], marks["upstream"])
    ):
        _reject("DAILY_RISK_OBSERVATION_SOURCE_CONTRACT_INVALID")

    rows: dict[str, dict[str, Any]] = {}
    required_row_fields = {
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
        "upstream",
        "daily_bar",
    }
    complete_not_before = datetime.combine(
        date.fromisoformat(market_input_day),
        DAILY_COMPLETION_TIME,
        tzinfo=SHANGHAI,
    )
    event_at = datetime.combine(
        date.fromisoformat(market_input_day),
        time(15, 0),
        tzinfo=SHANGHAI,
    )

    for row in marks["marks"]:
        if type(row) is not dict or not required_row_fields <= set(row):
            _reject("DAILY_RISK_OBSERVATION_ROW_INVALID")
        try:
            bar = DailyOpenBar.from_payload(row["daily_bar"])
        except (AttributeError, KeyError, TypeError, ValueError):
            _reject("DAILY_RISK_OBSERVATION_ROW_INVALID")
        symbol = row["instrument_id"]
        if (
            type(symbol) is not str
            or _INSTRUMENT_ID.fullmatch(symbol) is None
            or symbol in rows
            or symbol not in instrument_ids
            or bar.instrument_id != symbol
            or bar.trading_day != market_input_day
            or bar.daily_bar_complete is not True
            or bar.received_at < complete_not_before
            or bar.received_at > body_lower
            or bar.received_at > reading.lower
            or row.get("price_basis") != "RAW"
            or row.get("bar_interval") != "1d"
            or row.get("daily_bar_complete") is not True
            or row.get("provider_id") != marks["provider_id"]
            or row.get("provider_contract_id") != bar.provider_contract_id
            or row.get("provider_contract_id") != marks["provider_contract_id"]
            or row.get("upstream") != marks["upstream"]
            or row.get("raw_row_digest") != bar.source_row_digest
            or row.get("response_body_sha256") != bar.response_digest
            or _SHA256.fullmatch(row.get("raw_row_digest")) is None
            or _SHA256.fullmatch(row.get("response_body_sha256")) is None
        ):
            _reject("DAILY_RISK_OBSERVATION_ROW_BINDING_INVALID")
        try:
            if (
                money(row["price"]) != money(bar.close)
                or _parse_instant(
                    row["event_time"],
                    "DAILY_RISK_OBSERVATION_ROW_TIME_INVALID",
                ) != event_at
                or _parse_instant(
                    row["received_at"],
                    "DAILY_RISK_OBSERVATION_ROW_TIME_INVALID",
                ) != bar.received_at
            ):
                _reject("DAILY_RISK_OBSERVATION_ROW_BINDING_INVALID")
        except LedgerError:
            _reject("DAILY_RISK_OBSERVATION_ROW_BINDING_INVALID")
        rows[symbol] = row

    if set(rows) != set(instrument_ids):
        _reject("DAILY_RISK_OBSERVATION_SCOPE_INCOMPLETE")
    return rows


def validate_daily_risk_observation_marks(
    marks: dict,
    *,
    account_id: str,
    ledger_version: int,
    instrument_ids: tuple[str, ...],
    calendar_id: str,
    trading_days: tuple[str, ...],
    policy: Any,
    reading: ClockReading,
) -> dict[str, dict[str, Any]]:
    """Recheck one daily-risk observation against current original facts.

    This returns the original mark rows keyed by canonical instrument id.  It
    verifies fact completeness and time/reference binding only; it does not
    authenticate a source, grant rights, prove holding-scope completeness,
    verify ledger/lock state, or establish runtime/model/network readiness.
    """
    try:
        if type(marks) is not dict:
            _reject("DAILY_RISK_OBSERVATION_BODY_INVALID")
        scope = _validate_scope(instrument_ids)
        calendar = _validate_calendar(trading_days)
        clock, target_date = _validate_reading(reading)
        policy_id, _block, selected, supported = _policy_contract(policy)
        market_input_day, valid_until = _select_reference(calendar, clock)
        if type(calendar_id) is not str or not calendar_id:
            _reject("DAILY_RISK_OBSERVATION_CALENDAR_ID_INVALID")
        if type(account_id) is not str or not account_id:
            _reject("DAILY_RISK_OBSERVATION_ACCOUNT_INVALID")
        if type(ledger_version) is not int or ledger_version < 0:
            _reject("DAILY_RISK_OBSERVATION_LEDGER_VERSION_INVALID")
        return _validate_body_and_rows(
            marks,
            account_id=account_id,
            ledger_version=ledger_version,
            instrument_ids=scope,
            calendar_id=calendar_id,
            policy_id=policy_id,
            selected=selected,
            supported=supported,
            reading=clock,
            market_input_day=market_input_day,
            valid_until=valid_until,
        )
    except PaperDailyRiskObservationError:
        raise
    except (
        AttributeError,
        KeyError,
        TypeError,
        ValueError,
        ArithmeticError,
        LedgerError,
    ) as exc:
        raise PaperDailyRiskObservationError(
            "DAILY_RISK_OBSERVATION_INVALID"
        ) from exc
