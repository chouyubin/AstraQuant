"""Immutable, offline market-snapshot imports.

The importer accepts bytes already supplied by the caller or a path selected by
the user.  Locator strings inside a payload are retained as evidence only; this
module never opens them and contains no network client.

Schema ``AQN-MARKET-SNAPSHOT/0.1`` keeps execution prices (``prices.raw``),
research-adjusted prices (``prices.research_adjusted``), exchange calendars,
financial reports, and equity/corporate-action responses separate.  Every
time-bearing record must state when it became available.  Records later than a
knowledge cutoff are omitted and may make the resulting snapshot BLOCKED.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import tempfile
import threading
from typing import TYPE_CHECKING, Any, Callable, Iterable, Mapping
from urllib.parse import urlsplit

from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)


SCHEMA_VERSION = "AQN-MARKET-SNAPSHOT/0.1"
SCHEMA_VERSION_V2 = "AQN-MARKET-SNAPSHOT/0.2"
HISTORICAL_LINEAGE_SCHEMA_ID = "AQN-MARKET-SNAPSHOT-LINEAGE/1"
_SUPPORTED_SCHEMA_VERSIONS = frozenset({SCHEMA_VERSION, SCHEMA_VERSION_V2})
PROJECT_IMPORT_DIR = Path(__file__).resolve().parents[3] / "data" / "imports" / "market_snapshots"
_SHANGHAI_OFFSET = timezone(timedelta(hours=8)).utcoffset(None)
_STORED_VALIDATION_CUTOFF = datetime.max.replace(tzinfo=timezone(timedelta(hours=8)))
_INSTRUMENT_ID = re.compile(r"^CN\.(SH|SZ|BJ)\.([0-9]{6})$")
_DISCLOSURE_ARTIFACT_REF = re.compile(r"^snapshot-content:sha256:([0-9a-f]{64})$")
_DISCLOSURE_RECEIPT_REF = re.compile(r"^disclosure-evidence:sha256:([0-9a-f]{64})$")
_MAX_DISCLOSURE_ARTIFACT_BYTES = 32 * 1024 * 1024
_MAX_DISCLOSURE_RECEIPT_BYTES = 16 * 1024 * 1024
_IMPORT_CONTEXT_SCHEMA = "AQN-SNAPSHOT-IMPORT-CONTEXT/1"
_MODEL_INPUT_CANDIDATE_SCAN_LIMIT = 512
_SNAPSHOT_STORE_V8_OWNER_ID = "SnapshotStore"
_SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID = "SnapshotStore.profile_backup_v8_cut_owner/1"
_SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION = 1
_SNAPSHOT_STORE_V8_OWNER_PATH = "imports/.snapshot-store.sqlite3"
_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_CHECKPOINT_ROW_SCHEMA = (
    "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1"
)
_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_POLICY = (
    "AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1"
)
_SQLITE_SIDECAR_SUFFIXES = ("-wal", "-shm", "-journal")
_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_ISSUED = threading.local()
_VerifiedRevisionMemo = dict[Path, tuple[str, str, str, str | None]]

if TYPE_CHECKING:
    from aq_next.persistence.profile_backup import (
        ProfileBackupOwnerEvidence,
        ProfileBackupOwnerSuccessorRow,
    )
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutRevalidation,
        ProfileRestoreTargetGrant,
    )


@dataclass(frozen=True)
class _SnapshotStoreV8OwnerSuccessorFacts:
    checkpoint_row: object
    checkpoint_row_type: type
    owner_successor_row_type: type
    profile_backup_root_identity_type: type
    source_semantic_payload: dict[str, object]
    target_semantic_payload: dict[str, object]
    source_semantic_sha256: str
    target_semantic_sha256: str
    source_disposition: str
    source_absence_kind: str | None
    target_disposition: str
    target_absence_kind: str | None
    source_owner_head_sha256: str
    target_owner_head_sha256: str
    target_root_identity: object
    target_profile_id: str
    target_account_id: str
    target_profile_binding: str
    source_cut_id: str
    source_cut_receipt_sha256: str
    source_manifest_sha256: str
    grant_id: str
    grant_sha256: str
    stopped_marker_sha256: str
    target_lease_generation: int
    current_target_proof_head: str


@dataclass(frozen=True)
class _SnapshotStoreV8OwnerSuccessorIssue:
    row: object
    owner_seal: object
    facts: _SnapshotStoreV8OwnerSuccessorFacts
    authority_verified_cut_evidence: object
    source_owner_row: object
    restore_target_grant: object
    bundle_dir: Path
    target_profile_lease: ProfileLease
    target_snapshot_cut: object


def _snapshot_store_v8_owner_successor_registry(
) -> dict[tuple[int, int, str], _SnapshotStoreV8OwnerSuccessorIssue]:
    registry = getattr(_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_ISSUED.rows = registry
    for key, issue in tuple(registry.items()):
        try:
            issue.target_profile_lease.assert_snapshot_cut(issue.target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _snapshot_store_v8_owner_successor_registry_key(
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object,
) -> tuple[int, int, str]:
    return (
        id(target_profile_lease),
        id(target_snapshot_cut),
        _SNAPSHOT_STORE_V8_OWNER_ID,
    )


class SourceOrigin(str, Enum):
    SYNTHETIC = "SYNTHETIC"
    IMPORTED_UNVERIFIED = "IMPORTED_UNVERIFIED"
    OBSERVED_FREE = "OBSERVED_FREE"


class SnapshotStatus(str, Enum):
    READY = "READY"
    BLOCKED = "BLOCKED"


class PriceBasis(str, Enum):
    RAW = "RAW"
    RESEARCH_ADJUSTED = "RESEARCH_ADJUSTED"


class EventResponseStatus(str, Enum):
    PRESENT = "PRESENT"
    NO_EVENT = "NO_EVENT"
    EMPTY_RESPONSE = "EMPTY_RESPONSE"
    ERROR = "ERROR"


class SnapshotImportError(ValueError):
    """A structural import error with a stable machine-readable code."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


@dataclass(frozen=True)
class ValidationIssue:
    code: str
    path: str
    message: str


@dataclass(frozen=True)
class InstrumentRecord:
    instrument_id: str
    symbol: str
    name: str
    exchange: str


@dataclass(frozen=True)
class CalendarDay:
    exchange: str
    trade_date: date
    is_trading_day: bool
    available_at: datetime


@dataclass(frozen=True)
class PriceBar:
    instrument_id: str
    trade_date: date
    available_at: datetime
    basis: PriceBasis
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    adjustment_version: str | None = None
    amount_cny: Decimal | None = None
    turnover_rate_pct: Decimal | None = None


@dataclass(frozen=True)
class FinancialReport:
    instrument_id: str
    period_end: date
    published_at: datetime
    available_at: datetime
    fields: tuple[tuple[str, Decimal], ...]
    provenance: tuple[tuple[str, Any], ...] = ()


@dataclass(frozen=True)
class EquityEvent:
    event_id: str
    event_type: str
    effective_date: date
    record_date: date | None
    available_at: datetime
    fields: tuple[tuple[str, str], ...]


@dataclass(frozen=True)
class EventResponse:
    instrument_id: str
    status: EventResponseStatus
    available_at: datetime
    coverage_start: date | None
    coverage_end: date | None
    events: tuple[EquityEvent, ...]
    error: str | None


@dataclass(frozen=True)
class SnapshotSource:
    provider_id: str
    origin: SourceOrigin
    declared_origin: str | None
    locator: str | None
    selected_path: str | None
    research_input_issues: tuple[str, ...] = ()
    financial_fetch_status: tuple["FinancialFetchStatus", ...] = ()


@dataclass(frozen=True)
class FinancialFetchStatus:
    symbol: str
    instrument_id: str
    cache_status: str
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    failure_code: str | None
    cache_ttl_seconds: int
    max_response_bytes: int
    max_rows_per_response: int
    max_reports_per_symbol: int
    max_observations_per_symbol: int
    observations_retained: int
    observations_pruned: int
    available_record_count: int
    round_deadline_seconds: int
    pit_history_scope: str
    stale_fallback_policy: str


@dataclass(frozen=True)
class _SourceFinancialFetchStatus(FinancialFetchStatus):
    schema: str
    provider_id: str
    provider_contract_id: str


@dataclass(frozen=True, slots=True)
class HistoricalSnapshotLineageRecord:
    """Strictly parsed, non-authorizing PIT lineage declarations.

    Snapshot JSON is supplied by callers and this record is therefore only a
    structural candidate.  An admitted market-data owner must independently
    verify the source receipt, source/rights generations and clock before it
    can issue any opaque historical-lineage capability.
    """

    schema_id: str
    snapshot_id: str
    revision_id: str
    snapshot_content_hash: str
    market_as_of: datetime
    knowledge_cutoff: datetime
    scope_digest: str
    provider_contract_id: str
    provider_id: str
    source_revision_id: str
    source_revision_digest: str
    availability_manifest: tuple[tuple[str, str, datetime], ...]
    availability_manifest_digest: str
    source_acquisition_receipt_digest: str
    retrieved_at_lower: datetime
    retrieved_at_upper: datetime

    @property
    def record_digest(self) -> str:
        """Digest the exact normalized record and calculated snapshot hash."""
        return hashlib.sha256(_canonical_json_bytes({
            "schema_id": self.schema_id,
            "snapshot_id": self.snapshot_id,
            "revision_id": self.revision_id,
            "snapshot_content_hash": self.snapshot_content_hash,
            "market_as_of": self.market_as_of.isoformat(),
            "knowledge_cutoff": self.knowledge_cutoff.isoformat(),
            "scope_digest": self.scope_digest,
            "provider_contract_id": self.provider_contract_id,
            "provider_id": self.provider_id,
            "source_revision_id": self.source_revision_id,
            "source_revision_digest": self.source_revision_digest,
            "availability_manifest": [
                {"record_key": key, "revision_id": revision, "available_at": available.isoformat()}
                for key, revision, available in self.availability_manifest
            ],
            "availability_manifest_digest": self.availability_manifest_digest,
            "source_acquisition_receipt_digest": self.source_acquisition_receipt_digest,
            "retrieved_at_lower": self.retrieved_at_lower.isoformat(),
            "retrieved_at_upper": self.retrieved_at_upper.isoformat(),
        })).hexdigest()


@dataclass(frozen=True)
class Snapshot:
    schema: str
    snapshot_id: str
    revision_id: str
    supersedes: str | None
    snapshot_at: datetime
    timezone: str
    knowledge_cutoff: datetime
    source: SnapshotSource
    content_hash: str
    stored_path: Path
    instruments: tuple[InstrumentRecord, ...]
    calendar: tuple[CalendarDay, ...]
    raw_prices: tuple[PriceBar, ...]
    research_prices: tuple[PriceBar, ...]
    financials: tuple[FinancialReport, ...]
    event_responses: tuple[EventResponse, ...]
    issues: tuple[ValidationIssue, ...]
    lineage_record: HistoricalSnapshotLineageRecord | None = None
    source_evidence_json: str | None = None

    @property
    def status(self) -> SnapshotStatus:
        return SnapshotStatus.BLOCKED if self.issues else SnapshotStatus.READY

    @property
    def real_data_eligible(self) -> bool:
        """A provider-issued observed snapshot may qualify for its own use class."""
        return self.source.origin is SourceOrigin.OBSERVED_FREE and not self.issues

    @property
    def research_eligible(self) -> bool:
        """Allow scoped market research without inventing missing facts."""
        allowed = {"FINANCIALS_MISSING", "EQUITY_EVIDENCE_MISSING"}
        return (
            self.source.origin is SourceOrigin.OBSERVED_FREE
            and bool(self.raw_prices)
            and bool(self.research_prices)
            and bool(self.calendar)
            and bool(self.instruments)
            and all(issue.code in allowed for issue in self.issues)
        )

    def raw_bar(self, instrument_id: str, trade_date: date) -> PriceBar:
        matches = [x for x in self.raw_prices if x.instrument_id == instrument_id and x.trade_date == trade_date]
        if len(matches) != 1:
            raise LookupError(f"raw price is not uniquely available for {instrument_id} on {trade_date}")
        return matches[0]


def _required(obj: dict[str, Any], key: str, path: str) -> Any:
    if key not in obj:
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path}.{key} is required")
    return obj[key]


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")


def _sha256_text(value: Any, path: str) -> str:
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} must be lowercase SHA-256")
    return value


def _snapshot_scope_digest(instruments: tuple[InstrumentRecord, ...]) -> str:
    scope = [
        {"instrument_id": item.instrument_id, "symbol": item.symbol, "exchange": item.exchange}
        for item in sorted(instruments, key=lambda item: (item.instrument_id, item.symbol, item.exchange))
    ]
    return hashlib.sha256(_canonical_json_bytes(scope)).hexdigest()


def _snapshot_availability_rows(doc: dict[str, Any]) -> dict[str, datetime]:
    """Return every time-bearing source row, including rows excluded as future.

    The manifest keys are canonical and explicitly include both publication and
    availability times for financial reports.  Snapshot parsing remains the
    authority for the row shapes; this helper binds the lineage list to those
    same source bytes rather than trusting a declared row count or digest.
    """
    result: dict[str, datetime] = {}

    def add(key: str, raw_time: Any, path: str) -> None:
        if key in result:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"duplicate lineage row {key}")
        parsed = _instant(raw_time, path)
        _ensure_shanghai_time(parsed, path)
        result[key] = parsed

    for index, raw in enumerate(_list(doc.get("calendar", []), "calendar")):
        row = _object(raw, f"calendar[{index}]")
        exchange = _text(_required(row, "exchange", f"calendar[{index}]"), "calendar.exchange").upper()
        day = _date(_required(row, "trade_date", f"calendar[{index}]"), "calendar.trade_date").isoformat()
        add(
            f"calendar|{exchange}|{day}",
            _required(row, "available_at", f"calendar[{index}]"), f"calendar[{index}].available_at",
        )
    prices = _object(doc.get("prices", {}), "prices")
    for basis, key in (("raw", "RAW"), ("research_adjusted", "RESEARCH_ADJUSTED")):
        for index, raw in enumerate(_list(prices.get(basis, []), f"prices.{basis}")):
            row = _object(raw, f"prices.{basis}[{index}]")
            instrument = _text(_required(row, "instrument_id", f"prices.{basis}[{index}]"), "instrument_id").upper()
            day = _date(_required(row, "trade_date", f"prices.{basis}[{index}]"), "trade_date").isoformat()
            add(
                f"price|{key}|{instrument}|{day}",
                _required(row, "available_at", f"prices.{basis}[{index}]"),
                f"prices.{basis}[{index}].available_at",
            )
    for index, raw in enumerate(_list(doc.get("financials", []), "financials")):
        row = _object(raw, f"financials[{index}]")
        instrument = _text(_required(row, "instrument_id", f"financials[{index}]"), "instrument_id").upper()
        period_end = _date(_required(row, "period_end", f"financials[{index}]"), "period_end").isoformat()
        add(
            f"financial|{instrument}|{period_end}|PUBLISHED_AT",
            _required(row, "published_at", f"financials[{index}]"), f"financials[{index}].published_at",
        )
        add(
            f"financial|{instrument}|{period_end}|AVAILABLE_AT",
            _required(row, "available_at", f"financials[{index}]"), f"financials[{index}].available_at",
        )
    for index, raw in enumerate(_list(doc.get("event_responses", []), "event_responses")):
        row = _object(raw, f"event_responses[{index}]")
        instrument = _text(_required(row, "instrument_id", f"event_responses[{index}]"), "instrument_id").upper()
        add(
            f"event-response|{instrument}",
            _required(row, "available_at", f"event_responses[{index}]"), f"event_responses[{index}].available_at",
        )
        for event_index, raw_event in enumerate(_list(_required(row, "events", f"event_responses[{index}]"), "events")):
            event = _object(raw_event, f"event_responses[{index}].events[{event_index}]")
            event_id = _text(_required(event, "event_id", "event"), "event_id")
            add(
                f"event|{instrument}|{event_id}",
                _required(event, "available_at", "event"), f"event_responses[{index}].events[{event_index}].available_at",
            )
    return result


def _parse_historical_lineage_record(
    raw: Any,
    *,
    doc: dict[str, Any],
    snapshot_id: str,
    revision_id: str,
    snapshot_content_hash: str,
    knowledge_cutoff: datetime,
    source_provider_id: str,
    instruments: tuple[InstrumentRecord, ...],
) -> HistoricalSnapshotLineageRecord:
    path = "historical_lineage"
    try:
        item = _object(raw, path)
        expected_fields = {
            "schema_id", "snapshot_id", "revision_id", "market_as_of", "knowledge_cutoff",
            "scope_digest", "provider_contract_id", "provider_id", "source_revision_id",
            "source_revision_digest", "availability_manifest", "availability_manifest_digest",
            "source_acquisition_receipt_digest", "retrieved_at_lower", "retrieved_at_upper",
        }
        if set(item) != expected_fields or item.get("schema_id") != HISTORICAL_LINEAGE_SCHEMA_ID:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} fields/schema mismatch")
        if item["snapshot_id"] != snapshot_id or item["revision_id"] != revision_id:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} snapshot identity mismatch")
        provider_id = _text(item["provider_id"], f"{path}.provider_id")
        provider_contract_id = _text(item["provider_contract_id"], f"{path}.provider_contract_id")
        if provider_id != source_provider_id:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} provider mismatch")
        source_revision_id = _text(item["source_revision_id"], f"{path}.source_revision_id")
        source_revision_digest = _sha256_text(item["source_revision_digest"], f"{path}.source_revision_digest")
        source_acquisition_receipt_digest = _sha256_text(
            item["source_acquisition_receipt_digest"], f"{path}.source_acquisition_receipt_digest",
        )
        market_as_of = _instant(item["market_as_of"], f"{path}.market_as_of")
        declared_cutoff = _instant(item["knowledge_cutoff"], f"{path}.knowledge_cutoff")
        retrieved_lower = _instant(item["retrieved_at_lower"], f"{path}.retrieved_at_lower")
        retrieved_upper = _instant(item["retrieved_at_upper"], f"{path}.retrieved_at_upper")
        for name, value in (
            ("market_as_of", market_as_of), ("knowledge_cutoff", declared_cutoff),
            ("retrieved_at_lower", retrieved_lower), ("retrieved_at_upper", retrieved_upper),
        ):
            _ensure_shanghai_time(value, f"{path}.{name}")
        if declared_cutoff != knowledge_cutoff or market_as_of > declared_cutoff or retrieved_lower > retrieved_upper:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} time binding mismatch")
        expected_scope_digest = _snapshot_scope_digest(instruments)
        scope_digest = _sha256_text(item["scope_digest"], f"{path}.scope_digest")
        if scope_digest != expected_scope_digest:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} symbol scope mismatch")

        declared_rows = _list(item["availability_manifest"], f"{path}.availability_manifest")
        expected_rows = _snapshot_availability_rows(doc)
        manifest: list[tuple[str, str, datetime]] = []
        seen: set[str] = set()
        for index, raw_row in enumerate(declared_rows):
            row_path = f"{path}.availability_manifest[{index}]"
            row = _object(raw_row, row_path)
            if set(row) != {"record_key", "revision_id", "available_at"}:
                raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{row_path} fields mismatch")
            record_key = _text(row["record_key"], f"{row_path}.record_key")
            row_revision = _text(row["revision_id"], f"{row_path}.revision_id")
            available_at = _instant(row["available_at"], f"{row_path}.available_at")
            _ensure_shanghai_time(available_at, f"{row_path}.available_at")
            if record_key in seen or record_key not in expected_rows or available_at != expected_rows[record_key]:
                raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{row_path} row binding mismatch")
            seen.add(record_key)
            manifest.append((record_key, row_revision, available_at))
        if seen != set(expected_rows) or len(manifest) != len(expected_rows):
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} availability coverage incomplete")
        if [entry[0] for entry in manifest] != sorted(seen):
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} manifest ordering is not canonical")
        normalized_manifest = [
            {"record_key": key, "revision_id": row_revision, "available_at": available.isoformat()}
            for key, row_revision, available in manifest
        ]
        manifest_digest = _sha256_text(
            item["availability_manifest_digest"], f"{path}.availability_manifest_digest",
        )
        if hashlib.sha256(_canonical_json_bytes(normalized_manifest)).hexdigest() != manifest_digest:
            raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} availability digest mismatch")
        return HistoricalSnapshotLineageRecord(
            schema_id=HISTORICAL_LINEAGE_SCHEMA_ID,
            snapshot_id=snapshot_id,
            revision_id=revision_id,
            snapshot_content_hash=snapshot_content_hash,
            market_as_of=market_as_of,
            knowledge_cutoff=declared_cutoff,
            scope_digest=scope_digest,
            provider_contract_id=provider_contract_id,
            provider_id=provider_id,
            source_revision_id=source_revision_id,
            source_revision_digest=source_revision_digest,
            availability_manifest=tuple(manifest),
            availability_manifest_digest=manifest_digest,
            source_acquisition_receipt_digest=source_acquisition_receipt_digest,
            retrieved_at_lower=retrieved_lower,
            retrieved_at_upper=retrieved_upper,
        )
    except SnapshotImportError:
        raise
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        raise SnapshotImportError("SNAPSHOT_LINEAGE_INVALID", f"{path} is malformed") from exc


def _object(value: Any, path: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be an object")
    return value


def _list(value: Any, path: str) -> list[Any]:
    if not isinstance(value, list):
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be an array")
    return value


def _text(value: Any, path: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be a non-empty string")
    return value.strip()


def _optional_text(value: Any, path: str) -> str | None:
    if value is None:
        return None
    return _text(value, path)


def _date(value: Any, path: str) -> date:
    try:
        return date.fromisoformat(_text(value, path))
    except ValueError as exc:
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be an ISO date") from exc


def _instant(value: Any, path: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(_text(value, path).replace("Z", "+00:00"))
    except ValueError as exc:
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be an ISO timestamp") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise SnapshotImportError("TIMEZONE_REQUIRED", f"{path} must include a UTC offset")
    return parsed


def _decimal(value: Any, path: str, *, positive: bool = False) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal)):
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be an exact decimal string or integer")
    if isinstance(value, int) and value.bit_length() > 128:
        raise SnapshotImportError("NUMERIC_LIMIT", f"{path} exceeds numeric limits")
    text = str(value)
    if len(text) > 128:
        raise SnapshotImportError("NUMERIC_LIMIT", f"{path} exceeds numeric limits")
    try:
        parsed = Decimal(text)
    except InvalidOperation as exc:
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} is not a decimal") from exc
    if not parsed.is_finite() or (positive and parsed <= 0):
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be finite and positive")
    # Bound the *value* rather than its spelling: a free upstream can emit a
    # binary-float artefact such as 0.3400000000000000200 (19 digits,
    # exponent -19) for a turnover ratio scaled by 100.  normalize() only
    # strips trailing zeros, so the magnitude/scale limits stay identical
    # for every value that already passed before.
    parts = parsed.normalize().as_tuple()
    if len(parts.digits) > 38 or not -18 <= parts.exponent <= 18 or parsed.adjusted() > 24:
        raise SnapshotImportError("NUMERIC_LIMIT", f"{path} exceeds supported digits/scale/exponent")
    return parsed


def _volume(value: Any, path: str) -> int:
    parsed = _decimal(value, path)
    if parsed != parsed.to_integral_value() or not 0 <= parsed <= 10**15:
        raise SnapshotImportError("STRUCTURE_INVALID", f"{path} must be a non-negative integer")
    return int(parsed)


def _ensure_shanghai_time(value: datetime, path: str) -> None:
    if value.utcoffset() != _SHANGHAI_OFFSET:
        raise SnapshotImportError("TIMEZONE_MISMATCH", f"{path} must represent Asia/Shanghai time")


def _stored_snapshot_validation_cutoff(raw_bytes: bytes) -> datetime:
    """Choose the original PIT cutoff when rescanning a lineage-bound V2.

    The candidate is only used to re-run the normal parser.  That parser still
    validates the complete lineage record and rejects malformed timestamps,
    while using the bound cutoff keeps its row lookahead filtering in force.
    Legacy and no-lineage snapshots retain the historical sentinel behavior.
    """
    try:
        root = json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return _STORED_VALIDATION_CUTOFF
    if not isinstance(root, dict) or root.get("schema") != SCHEMA_VERSION_V2:
        return _STORED_VALIDATION_CUTOFF
    lineage = root.get("historical_lineage")
    if not isinstance(lineage, dict):
        return _STORED_VALIDATION_CUTOFF
    try:
        cutoff = _instant(lineage.get("knowledge_cutoff"), "historical_lineage.knowledge_cutoff")
        _ensure_shanghai_time(cutoff, "historical_lineage.knowledge_cutoff")
    except SnapshotImportError:
        return _STORED_VALIDATION_CUTOFF
    return cutoff


def _parse_instruments(items: list[Any]) -> tuple[InstrumentRecord, ...]:
    if not items:
        raise SnapshotImportError("STRUCTURE_INVALID", "instruments must not be empty")
    result: list[InstrumentRecord] = []
    seen_ids: set[str] = set()
    seen_symbols: set[str] = set()
    for index, raw in enumerate(items):
        path = f"instruments[{index}]"
        item = _object(raw, path)
        instrument_id = _text(_required(item, "instrument_id", path), f"{path}.instrument_id").upper()
        symbol = _text(_required(item, "symbol", path), f"{path}.symbol").upper()
        exchange = _text(_required(item, "exchange", path), f"{path}.exchange").upper()
        match = _INSTRUMENT_ID.fullmatch(instrument_id)
        market_code = match.group(1) if match else None
        code = match.group(2) if match else None
        expected_exchange = {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}.get(market_code)
        if market_code == "BJ" and (code is None or not code.startswith(("4", "8", "920"))):
            expected_exchange = None
        expected_symbol = f"{match.group(2)}.{match.group(1)}" if match else None
        if expected_exchange != exchange or expected_symbol != symbol:
            raise SnapshotImportError("SUBJECT_MISMATCH", f"{path} instrument_id, symbol and exchange disagree")
        if instrument_id in seen_ids or symbol in seen_symbols:
            raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate catalog entry at {path}")
        seen_ids.add(instrument_id)
        seen_symbols.add(symbol)
        result.append(InstrumentRecord(instrument_id, symbol, _text(_required(item, "name", path), f"{path}.name"), exchange))
    return tuple(result)


def _parse_calendar(items: list[Any], cutoff: datetime, issues: list[ValidationIssue]) -> tuple[CalendarDay, ...]:
    result: list[CalendarDay] = []
    seen: set[tuple[str, date]] = set()
    for index, raw in enumerate(items):
        path = f"calendar[{index}]"
        item = _object(raw, path)
        exchange = _text(_required(item, "exchange", path), f"{path}.exchange").upper()
        if exchange not in {"SSE", "SZSE", "BSE"}:
            raise SnapshotImportError("SUBJECT_MISMATCH", f"{path}.exchange is unsupported")
        day = _date(_required(item, "trade_date", path), f"{path}.trade_date")
        is_trading = _required(item, "is_trading_day", path)
        if not isinstance(is_trading, bool):
            raise SnapshotImportError("STRUCTURE_INVALID", f"{path}.is_trading_day must be boolean")
        available = _instant(_required(item, "available_at", path), f"{path}.available_at")
        _ensure_shanghai_time(available, f"{path}.available_at")
        key = (exchange, day)
        if key in seen:
            raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate calendar row at {path}")
        seen.add(key)
        if available > cutoff:
            issues.append(ValidationIssue("FUTURE_DATA_EXCLUDED", path, "calendar row was unavailable at the knowledge cutoff"))
            continue
        result.append(CalendarDay(exchange, day, is_trading, available))
    return tuple(result)


def _parse_prices(
    items: list[Any], basis: PriceBasis, cutoff: datetime, issues: list[ValidationIssue]
) -> tuple[PriceBar, ...]:
    result: list[PriceBar] = []
    seen: set[tuple[str, date]] = set()
    container = "prices.raw" if basis is PriceBasis.RAW else "prices.research_adjusted"
    for index, raw in enumerate(items):
        path = f"{container}[{index}]"
        item = _object(raw, path)
        declared_basis = item.get("basis")
        if declared_basis is not None and declared_basis != basis.value:
            raise SnapshotImportError("PRICE_BASIS_MIXED", f"{path}.basis does not match its container")
        instrument_id = _text(_required(item, "instrument_id", path), f"{path}.instrument_id").upper()
        day = _date(_required(item, "trade_date", path), f"{path}.trade_date")
        available = _instant(_required(item, "available_at", path), f"{path}.available_at")
        _ensure_shanghai_time(available, f"{path}.available_at")
        prices = tuple(_decimal(_required(item, key, path), f"{path}.{key}", positive=True) for key in ("open", "high", "low", "close"))
        if prices[2] > min(prices[0], prices[3]) or prices[1] < max(prices[0], prices[3]) or prices[2] > prices[1]:
            raise SnapshotImportError("PRICE_RANGE_INVALID", f"{path} OHLC values are inconsistent")
        adjustment_version = _optional_text(item.get("adjustment_version"), f"{path}.adjustment_version")
        if basis is PriceBasis.RAW and adjustment_version is not None:
            raise SnapshotImportError("PRICE_BASIS_MIXED", f"{path} raw data cannot carry adjustment_version")
        if basis is PriceBasis.RESEARCH_ADJUSTED and adjustment_version is None:
            raise SnapshotImportError("PRICE_BASIS_UNKNOWN", f"{path}.adjustment_version is required")
        amount_cny_value = item.get("amount_cny")
        amount_cny = (
            None if amount_cny_value is None
            else _decimal(amount_cny_value, f"{path}.amount_cny")
        )
        if amount_cny is not None and not Decimal("0") <= amount_cny <= Decimal("1000000000000000000"):
            raise SnapshotImportError("NUMERIC_LIMIT", f"{path}.amount_cny is outside its CNY range")
        turnover_rate_value = item.get("turnover_rate_pct")
        turnover_rate_pct = (
            None if turnover_rate_value is None
            else _decimal(turnover_rate_value, f"{path}.turnover_rate_pct")
        )
        if turnover_rate_pct is not None and not Decimal("0") <= turnover_rate_pct <= Decimal("10000"):
            raise SnapshotImportError("NUMERIC_LIMIT", f"{path}.turnover_rate_pct is outside its percent range")
        key = (instrument_id, day)
        if key in seen:
            raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate price row at {path}")
        seen.add(key)
        if available > cutoff:
            issues.append(ValidationIssue("FUTURE_DATA_EXCLUDED", path, "price row was unavailable at the knowledge cutoff"))
            continue
        result.append(PriceBar(
            instrument_id, day, available, basis, *prices,
            _volume(_required(item, "volume", path), f"{path}.volume"),
            adjustment_version, amount_cny, turnover_rate_pct,
        ))
    return tuple(result)


_FINANCIAL_FIELD_SOURCES = {
    "revenue": ("TOTALOPERATEREVE", "CNY", "IDENTITY"),
    "net_profit": ("PARENTNETPROFIT", "CNY", "IDENTITY"),
    "basic_eps": ("EPSJB", "CNY_PER_SHARE", "IDENTITY"),
    "weighted_roe_pct": ("ROEJQ", "PERCENT", "IDENTITY"),
    "gross_margin_pct": ("XSMLL", "PERCENT", "IDENTITY"),
    "net_margin_pct": ("XSJLL", "PERCENT", "IDENTITY"),
    "debt_to_assets_pct": ("ZCFZL", "PERCENT", "IDENTITY"),
    "operating_cash_per_share": ("MGJYXJJE", "CNY_PER_SHARE", "IDENTITY"),
}


def _optional_status_instant(value: Any, path: str, cutoff: datetime) -> datetime | None:
    if value is None:
        return None
    parsed = _instant(value, path)
    _ensure_shanghai_time(parsed, path)
    if parsed > cutoff:
        raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
    return parsed


def _parse_financial_fetch_status(items: Any, cutoff: datetime) -> tuple[FinancialFetchStatus, ...]:
    if items is None:
        return ()
    from aq_next.data import baostock_observed_financials as bs

    rows = _list(items, "source.financial_fetch_status")
    if len(rows) > 8:
        raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "too many status rows")
    expected_keys = {
        "schema", "symbol", "instrument_id", "cache_status", "last_success_at",
        "last_attempt_at", "failure_code", "cache_ttl_seconds", "max_response_bytes",
        "max_rows_per_response", "max_reports_per_symbol", "max_observations_per_symbol",
        "observations_retained", "observations_pruned", "available_record_count",
        "round_deadline_seconds", "pit_history_scope", "stale_fallback_policy",
    }
    result = []
    seen: set[str] = set()
    for index, raw in enumerate(rows):
        path = f"source.financial_fetch_status[{index}]"
        item = _object(raw, path)
        baostock = item.get("schema") == bs.FETCH_STATUS_SCHEMA
        identity = ({"schema": bs.FETCH_STATUS_SCHEMA, "provider_id": bs.PROVIDER_ID,
                     "provider_contract_id": bs.SOURCE_RESPONSE_CONTRACT} if baostock else {})
        if (set(item) != expected_keys | set(identity)
                or any(type(item[key]) is not str or item[key] != value for key, value in identity.items())
                or not baostock and item.get("schema") != "AQN-FINANCIAL-FETCH-STATUS/1"):
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        symbol = _text(item["symbol"], f"{path}.symbol").upper()
        instrument_id = _text(item["instrument_id"], f"{path}.instrument_id").upper()
        match = re.fullmatch(r"([0-9]{6})\.(SH|SZ)", symbol)
        expected_instrument = f"CN.{match.group(2)}.{match.group(1)}" if match else None
        if expected_instrument != instrument_id or symbol in seen:
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        seen.add(symbol)
        cache_status = _text(item["cache_status"], f"{path}.cache_status")
        if cache_status not in {"REFRESHED", "CACHE_HIT", "REFRESH_FAILED", "UNOBSERVED"}:
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        last_success = _optional_status_instant(item["last_success_at"], f"{path}.last_success_at", cutoff)
        last_attempt = _optional_status_instant(item["last_attempt_at"], f"{path}.last_attempt_at", cutoff)
        failure = item["failure_code"]
        if failure is not None:
            failure = _text(failure, f"{path}.failure_code")
            if re.fullmatch(r"FINANCIALS_MISSING|FINANCIAL_[A-Z0-9_]{1,64}", failure) is None:
                raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        if ((cache_status == "REFRESH_FAILED") != (failure is not None)
                or cache_status == "REFRESH_FAILED" and last_attempt is None
                or cache_status in {"REFRESHED", "CACHE_HIT"} and last_success is None
                or cache_status == "UNOBSERVED" and last_success is not None):
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        if (last_success is not None and last_attempt is not None
                and ((cache_status in {"REFRESHED", "CACHE_HIT"} and last_attempt > last_success)
                     or (cache_status == "REFRESH_FAILED" and last_success > last_attempt))):
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        integer_keys = (
            "cache_ttl_seconds", "max_response_bytes", "max_rows_per_response",
            "max_reports_per_symbol", "max_observations_per_symbol", "observations_retained",
            "observations_pruned", "available_record_count", "round_deadline_seconds",
        )
        values = {}
        for key in integer_keys:
            value = item[key]
            if type(value) is not int or value < 0:
                raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
            values[key] = value
        if baostock:
            exact_limits = {
                "cache_ttl_seconds": 0, "max_response_bytes": bs.MAX_RESPONSE_BYTES,
                "max_rows_per_response": bs.MAX_ROWS_PER_RESPONSE,
                "max_reports_per_symbol": bs.MAX_REPORTS_PER_SYMBOL,
                "max_observations_per_symbol": 1, "observations_pruned": 0,
                "round_deadline_seconds": bs.ROUND_DEADLINE_SECONDS,
            }
            count = 1 if cache_status == "REFRESHED" else 0
            if (any(values[key] != value for key, value in exact_limits.items())
                    or cache_status not in {"REFRESHED", "REFRESH_FAILED"}
                    or last_attempt is None
                    or cache_status == "REFRESH_FAILED" and last_success is not None
                    or values["observations_retained"] != count
                    or values["available_record_count"] != count
                    or item["pit_history_scope"] != bs.FETCH_HISTORY_SCOPE
                    or item["stale_fallback_policy"] != "FAIL_CLOSED"):
                raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        elif (values["cache_ttl_seconds"] > 86400
                or values["max_response_bytes"] != 1_048_576
                or values["max_rows_per_response"] != 16
                or values["max_reports_per_symbol"] != 4
                or values["max_observations_per_symbol"] != 16
                or values["observations_retained"] > 16
                or values["available_record_count"] > 4
                or values["round_deadline_seconds"] != 12
                or cache_status == "REFRESH_FAILED" and values["available_record_count"] != 0
                or item["pit_history_scope"] != "PROCESS_MEMORY_ONLY"
                or item["stale_fallback_policy"] != "FAIL_CLOSED"):
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", path)
        status_type = _SourceFinancialFetchStatus if baostock else FinancialFetchStatus
        result.append(status_type(
            symbol, instrument_id, cache_status, last_success, last_attempt, failure,
            *(values[key] for key in integer_keys),
            str(item["pit_history_scope"]), str(item["stale_fallback_policy"]),
            **identity,
        ))
    return tuple(result)


def _financial_provenance(item: dict, *, instrument_id: str, period_end: date,
                          published: datetime, available: datetime, cutoff: datetime,
                          fields: set[str], path: str) -> tuple[tuple[str, Any], ...]:
    if "provenance" not in item:
        return ()
    source = _object(item["provenance"], f"{path}.provenance")
    if source.get("schema") == "AQN-FINANCIAL-PROVENANCE/3":
        from aq_next.data import baostock_observed_financials as bs

        # This is an independent SDK contract, never an extension of F10's
        # metric aliases, update timestamps or historical availability.
        expected = {
            "schema": bs.PROVENANCE_SCHEMA, "instrument_id": instrument_id,
            "period_end": period_end.isoformat(), "provider_id": bs.PROVIDER_ID,
            "source": bs.SOURCE_NAME, "endpoint": bs.ENDPOINT,
            "sdk_method": "query_profit_data", "capture_kind": bs.CAPTURE_KIND,
            "pubDate": published.date().isoformat(), "statDate": period_end.isoformat(),
            "published_precision": bs.PUBLISHED_DAY_PRECISION,
            "point_in_time_policy": bs.POINT_IN_TIME_POLICY,
            "upstream_update_at": None, "publisher_available_at": None,
            "unverified_units": dict(bs.UNVERIFIED_UNITS),
            "research_input_only": True, "paper_confirmation": False,
            "broker_capability": False, "live_capability": False,
        }
        variable = {"raw_sha256", "row_sha256", "first_observed_at", "observed_at", "field_sources"}
        if (set(source) != set(expected) | variable
                or any(type(source[k]) is not type(v) or source[k] != v for k, v in expected.items())
                or not fields or not fields <= set(bs.FIELD_SOURCES)
                or published.timetz().replace(tzinfo=None) != datetime.min.time()
                or not re.fullmatch(r"CN\.(SH|SZ)\.[0-9]{6}", instrument_id)):
            raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
        for key in ("raw_sha256", "row_sha256"):
            if type(source[key]) is not str or re.fullmatch(r"[0-9a-f]{64}", source[key]) is None:
                raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
        lineage = {name: dict(zip(("upstream_field", "unit", "conversion"), bs.FIELD_SOURCES[name]))
                   for name in fields}
        if source["field_sources"] != lineage:
            raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
        first = _instant(source["first_observed_at"], path)
        observed = _instant(source["observed_at"], path)
        _ensure_shanghai_time(first, path)
        _ensure_shanghai_time(observed, path)
        if first != observed or available != observed or observed > cutoff or period_end > published.date():
            raise SnapshotImportError("FINANCIAL_PROVENANCE_TIME_INVALID", path)
        clean = dict(source)
        clean["field_sources"] = tuple((k, tuple(sorted(v.items()))) for k, v in sorted(lineage.items()))
        clean["unverified_units"] = tuple(sorted(bs.UNVERIFIED_UNITS.items()))
        return tuple(sorted(clean.items()))
    text_keys = {"schema", "instrument_id", "period_end", "provider_id", "source", "endpoint", "raw_sha256",
                 "row_sha256", "published_precision", "first_observed_at", "observed_at",
                 "upstream_update_at", "point_in_time_policy"}
    flags = {"research_input_only": True, "paper_confirmation": False,
             "broker_capability": False, "live_capability": False}
    schema = source.get("schema")
    expected = text_keys | set(flags) | ({"field_sources"} if schema == "AQN-FINANCIAL-PROVENANCE/2" else set())
    if set(source) != expected:
        raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
    for key in text_keys:
        value = _text(source[key], f"{path}.provenance.{key}")
        if len(value) > 512:
            raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
    if (schema not in {"AQN-FINANCIAL-PROVENANCE/1", "AQN-FINANCIAL-PROVENANCE/2"}
            or source["instrument_id"] != instrument_id
            or source["period_end"] != period_end.isoformat()
            or source["published_precision"] not in {"DAY_CONSERVATIVE_END_OF_DAY", "SECOND"}
            or source["point_in_time_policy"] != "FIRST_OBSERVED_ROW_REVISION"
            or any(source[key] is not expected for key, expected in flags.items())
            or any(re.fullmatch(r"[0-9a-f]{64}", source[key]) is None for key in ("raw_sha256", "row_sha256"))):
        raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
    clean_source = dict(source)
    if schema == "AQN-FINANCIAL-PROVENANCE/2":
        lineage = _object(source["field_sources"], f"{path}.provenance.field_sources")
        if set(lineage) != fields or not fields <= set(_FINANCIAL_FIELD_SOURCES):
            raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
        normalized_lineage = []
        for canonical in sorted(fields):
            meta = _object(lineage[canonical], f"{path}.provenance.field_sources.{canonical}")
            if set(meta) != {"upstream_field", "unit", "conversion"}:
                raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
            expected_upstream, expected_unit, expected_conversion = _FINANCIAL_FIELD_SOURCES[canonical]
            if (meta.get("upstream_field") != expected_upstream
                    or meta.get("unit") != expected_unit
                    or meta.get("conversion") != expected_conversion):
                raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
            normalized_lineage.append((canonical, tuple(sorted(meta.items()))))
        clean_source["field_sources"] = tuple(normalized_lineage)
    try:
        endpoint = urlsplit(source["endpoint"])
        valid_endpoint = (endpoint.scheme == "https" and bool(endpoint.hostname)
                          and not endpoint.username and not endpoint.password
                          and not endpoint.query and not endpoint.fragment
                          and endpoint.port in (None, 443))
    except ValueError:
        valid_endpoint = False
    if not valid_endpoint:
        raise SnapshotImportError("FINANCIAL_PROVENANCE_INVALID", path)
    observed_times = {}
    for key in ("first_observed_at", "observed_at", "upstream_update_at"):
        observed_times[key] = _instant(source[key], f"{path}.provenance.{key}")
        _ensure_shanghai_time(observed_times[key], f"{path}.provenance.{key}")
    first, observed, updated = (observed_times[key] for key in ("first_observed_at", "observed_at", "upstream_update_at"))
    if (first > observed or observed > cutoff or available != max(first, published, updated)
            or available > observed or period_end > published.date()):
        raise SnapshotImportError("FINANCIAL_PROVENANCE_TIME_INVALID", path)
    return tuple(sorted(clean_source.items()))


def _parse_financials(items: list[Any], cutoff: datetime, issues: list[ValidationIssue]) -> tuple[FinancialReport, ...]:
    result: list[FinancialReport] = []
    seen: set[tuple[str, date]] = set()
    for index, raw in enumerate(items):
        path = f"financials[{index}]"
        item = _object(raw, path)
        instrument_id = _text(_required(item, "instrument_id", path), f"{path}.instrument_id").upper()
        period_end = _date(_required(item, "period_end", path), f"{path}.period_end")
        published = _instant(_required(item, "published_at", path), f"{path}.published_at")
        available = _instant(_required(item, "available_at", path), f"{path}.available_at")
        _ensure_shanghai_time(published, f"{path}.published_at")
        _ensure_shanghai_time(available, f"{path}.available_at")
        if published > available:
            raise SnapshotImportError("TIME_ORDER_INVALID", f"{path}.published_at is later than available_at")
        raw_fields = _object(_required(item, "fields", path), f"{path}.fields")
        if not raw_fields:
            raise SnapshotImportError("FINANCIAL_FIELDS_MISSING", f"{path}.fields must not be empty")
        fields = tuple(sorted((_text(key, f"{path}.fields key"), _decimal(value, f"{path}.fields.{key}")) for key, value in raw_fields.items()))
        key = (instrument_id, period_end)
        if key in seen:
            raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate financial report at {path}")
        seen.add(key)
        if available > cutoff:
            issues.append(ValidationIssue("FUTURE_DATA_EXCLUDED", path, "financial report was unavailable at the knowledge cutoff"))
            continue
        provenance = _financial_provenance(item, instrument_id=instrument_id, period_end=period_end,
                                           published=published, available=available, cutoff=cutoff,
                                           fields=set(raw_fields), path=path)
        result.append(FinancialReport(instrument_id, period_end, published, available, fields, provenance))
    return tuple(result)


def _parse_event_responses(items: list[Any], cutoff: datetime, issues: list[ValidationIssue]) -> tuple[EventResponse, ...]:
    result: list[EventResponse] = []
    seen: set[str] = set()
    for index, raw in enumerate(items):
        path = f"event_responses[{index}]"
        item = _object(raw, path)
        instrument_id = _text(_required(item, "instrument_id", path), f"{path}.instrument_id").upper()
        if instrument_id in seen:
            raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate event response at {path}")
        seen.add(instrument_id)
        try:
            status = EventResponseStatus(_text(_required(item, "status", path), f"{path}.status"))
        except ValueError as exc:
            raise SnapshotImportError("STRUCTURE_INVALID", f"{path}.status is unsupported") from exc
        available = _instant(_required(item, "available_at", path), f"{path}.available_at")
        _ensure_shanghai_time(available, f"{path}.available_at")
        coverage_start = _date(item["coverage_start"], f"{path}.coverage_start") if item.get("coverage_start") is not None else None
        coverage_end = _date(item["coverage_end"], f"{path}.coverage_end") if item.get("coverage_end") is not None else None
        raw_events = _list(item.get("events", []), f"{path}.events")
        events: list[EquityEvent] = []
        event_ids: set[str] = set()
        for event_index, raw_event in enumerate(raw_events):
            event_path = f"{path}.events[{event_index}]"
            event = _object(raw_event, event_path)
            event_available = _instant(_required(event, "available_at", event_path), f"{event_path}.available_at")
            _ensure_shanghai_time(event_available, f"{event_path}.available_at")
            fields_obj = _object(_required(event, "fields", event_path), f"{event_path}.fields")
            if not fields_obj or any(value is None for value in fields_obj.values()):
                raise SnapshotImportError("EQUITY_FIELDS_MISSING", f"{event_path}.fields must be explicit and non-empty")
            fields = tuple(sorted((_text(key, f"{event_path}.fields key"), str(value)) for key, value in fields_obj.items()))
            event_id = _text(_required(event, "event_id", event_path), f"{event_path}.event_id")
            if event_id in event_ids:
                raise SnapshotImportError("STRUCTURE_INVALID", f"duplicate event_id at {event_path}")
            event_ids.add(event_id)
            if event_available > available:
                raise SnapshotImportError("TIME_ORDER_INVALID", f"{event_path}.available_at is later than its response")
            events.append(EquityEvent(
                event_id,
                _text(_required(event, "event_type", event_path), f"{event_path}.event_type"),
                _date(_required(event, "effective_date", event_path), f"{event_path}.effective_date"),
                _date(event["record_date"], f"{event_path}.record_date") if event.get("record_date") is not None else None,
                event_available,
                fields,
            ))
        error = _optional_text(item.get("error"), f"{path}.error")
        if status is EventResponseStatus.PRESENT and not events:
            raise SnapshotImportError("EQUITY_FIELDS_MISSING", f"{path} PRESENT requires at least one event")
        if status is not EventResponseStatus.PRESENT and events:
            raise SnapshotImportError("STRUCTURE_INVALID", f"{path} only PRESENT may contain events")
        if status is EventResponseStatus.NO_EVENT and (coverage_start is None or coverage_end is None or coverage_start > coverage_end):
            raise SnapshotImportError("COVERAGE_INCOMPLETE", f"{path} NO_EVENT requires a valid explicit coverage range")
        if status is EventResponseStatus.ERROR and error is None:
            raise SnapshotImportError("STRUCTURE_INVALID", f"{path} ERROR requires error text")
        if status is not EventResponseStatus.ERROR and error is not None:
            raise SnapshotImportError("STRUCTURE_INVALID", f"{path} error text is only valid for ERROR")
        if available > cutoff:
            issues.append(ValidationIssue("FUTURE_DATA_EXCLUDED", path, "event response was unavailable at the knowledge cutoff"))
            continue
        if any(event.available_at > cutoff for event in events):
            issues.append(ValidationIssue("FUTURE_DATA_EXCLUDED", path, "an event was unavailable at the knowledge cutoff"))
            continue
        result.append(EventResponse(instrument_id, status, available, coverage_start, coverage_end, tuple(events), error))
    return tuple(result)


def _catalog_check(records: Iterable[Any], catalog: set[str], category: str) -> None:
    for record in records:
        if record.instrument_id not in catalog:
            raise SnapshotImportError("SUBJECT_MISMATCH", f"{category} references uncatalogued instrument {record.instrument_id}")


def _completeness_issues(
    instruments: tuple[InstrumentRecord, ...],
    calendar: tuple[CalendarDay, ...],
    raw_prices: tuple[PriceBar, ...],
    research_prices: tuple[PriceBar, ...],
    financials: tuple[FinancialReport, ...],
    events: tuple[EventResponse, ...],
) -> list[ValidationIssue]:
    issues: list[ValidationIssue] = []
    calendar_map = {(row.exchange, row.trade_date): row for row in calendar}
    instrument_map = {row.instrument_id: row for row in instruments}
    raw_keys = {(row.instrument_id, row.trade_date) for row in raw_prices}
    research_keys = {(row.instrument_id, row.trade_date) for row in research_prices}
    for row in (*raw_prices, *research_prices):
        instrument = instrument_map[row.instrument_id]
        calendar_row = calendar_map.get((instrument.exchange, row.trade_date))
        if calendar_row is None:
            issues.append(ValidationIssue("CALENDAR_MISSING", "calendar", f"no explicit {instrument.exchange} calendar row for {row.trade_date}"))
        elif not calendar_row.is_trading_day:
            issues.append(ValidationIssue("CALENDAR_CONFLICT", "calendar", f"price exists on explicitly non-trading {row.trade_date}"))
    for instrument in instruments:
        identity = instrument.instrument_id
        if not any(row.instrument_id == identity for row in raw_prices):
            issues.append(ValidationIssue("RAW_PRICE_MISSING", "prices.raw", f"no cutoff-safe raw price for {identity}"))
        if not any(row.instrument_id == identity for row in research_prices):
            issues.append(ValidationIssue("RESEARCH_PRICE_MISSING", "prices.research_adjusted", f"no cutoff-safe adjusted research price for {identity}"))
        if not any(row.instrument_id == identity for row in financials):
            issues.append(ValidationIssue("FINANCIALS_MISSING", "financials", f"no cutoff-safe financial report for {identity}"))
        response = next((row for row in events if row.instrument_id == identity), None)
        if response is None:
            issues.append(ValidationIssue("EQUITY_EVIDENCE_MISSING", "event_responses", f"no cutoff-safe equity-event response for {identity}"))
        elif response.status is EventResponseStatus.EMPTY_RESPONSE:
            issues.append(ValidationIssue("EMPTY_RESPONSE", "event_responses", f"equity-event response was empty for {identity}"))
        elif response.status is EventResponseStatus.ERROR:
            issues.append(ValidationIssue("SOURCE_ERROR", "event_responses", f"equity-event source failed for {identity}: {response.error}"))
        elif response.status is EventResponseStatus.NO_EVENT:
            relevant_dates = [row.trade_date for row in raw_prices if row.instrument_id == identity]
            if any(
                response.coverage_start is None
                or response.coverage_end is None
                or not response.coverage_start <= day <= response.coverage_end
                for day in relevant_dates
            ):
                issues.append(ValidationIssue(
                    "EQUITY_COVERAGE_INCOMPLETE", "event_responses",
                    f"NO_EVENT coverage does not include every raw price date for {identity}",
                ))
    if raw_keys != research_keys:
        issues.append(ValidationIssue("PRICE_COVERAGE_MISMATCH", "prices", "raw and adjusted research series cover different instrument/date keys"))
    return issues


class SnapshotStore:
    """Validate JSON and retain the exact original bytes in an immutable store."""

    _LOCK_DATABASE = ".snapshot-store.sqlite3"
    _LOCK_TIMEOUT_SECONDS = 10

    def __init__(
        self,
        import_dir: str | Path = PROJECT_IMPORT_DIR,
        *,
        profile_lease: ProfileLease,
    ):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease, Path(import_dir) / self._LOCK_DATABASE
        )
        self._import_dir = self._profile_store_target.parent
        self._local_model_read = threading.local()
        self._local_model_revisions: _VerifiedRevisionMemo = {}
        self._local_model_revisions_lock = threading.Lock()

    @property
    def import_dir(self) -> Path:
        """The store root is fixed for the lifetime of this store instance."""
        return self._import_dir

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        """Capture SnapshotStore's semantic state under its exact source cut."""
        if type(self) is not SnapshotStore:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_REQUIRED",
                "V8 cut evidence requires the original SnapshotStore type",
            )
        lease = self._profile_lease
        if type(lease) is not ProfileLease:
            raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_LEASE_REQUIRED")
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            owner_path = lease.assert_store_path(self._profile_store_target)
            root = Path(lease.profile_root).absolute()
            try:
                relative = owner_path.relative_to(root).as_posix()
            except ValueError as exc:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                    "SnapshotStore path is outside its exact ProfileLease root",
                ) from exc
            if (
                relative != _SNAPSHOT_STORE_V8_OWNER_PATH
                or self._import_dir != owner_path.parent
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                    "SnapshotStore path does not match the registered owner path",
                )
            source_root_identity = _snapshot_store_v8_live_root_identity(lease)
            generation = getattr(snapshot_cut, "generation", None)
            row = _snapshot_store_v8_owner_row(
                owner_path=owner_path,
                expected_account_id=expected_account_id,
                source_root_identity=source_root_identity,
                profile_lease_generation=generation,
                profile_lease=lease,
            )
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        except SnapshotImportError:
            raise
        except ProfileLeaseError as exc:
            raise SnapshotImportError(
                exc.code, "SnapshotStore's source ProfileLease cut is invalid"
            ) from exc
        except Exception as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_CUT_INVALID",
                "SnapshotStore's cut state could not be verified",
            ) from exc

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls,
        *,
        cold_owned_path: str | Path,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        """Recompute SnapshotStore's row from a staged copy without a Lease."""
        if cls is not SnapshotStore:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_REQUIRED",
                "V8 cold evidence requires the original SnapshotStore type",
            )
        try:
            owner_path = Path(cold_owned_path).expanduser().absolute()
        except (TypeError, ValueError, OSError) as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                "staged SnapshotStore path is invalid",
            ) from exc
        if (
            owner_path.name != SnapshotStore._LOCK_DATABASE
            or owner_path.parent.name != "imports"
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                "staged SnapshotStore path does not match the registered owner path",
            )
        identity = _snapshot_store_v8_validate_root_identity(source_root_identity)
        return _snapshot_store_v8_owner_row(
            owner_path=owner_path,
            expected_account_id=expected_account_id,
            source_root_identity=identity,
            profile_lease_generation=profile_lease_generation,
            profile_lease=None,
        )

    def _capture_profile_backup_v8_owner_successor_state(
        self,
        *,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
        expected_account_id: str,
    ) -> tuple[dict[str, object], dict[str, object], dict[str, str]]:
        """Capture wrapper and stable semantics together under the exact target cut."""
        if type(self) is not SnapshotStore:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_REQUIRED",
                "successor projection requires the original SnapshotStore type",
            )
        if type(target_profile_lease) is not ProfileLease:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_LEASE_REQUIRED",
                "successor projection requires an exact ProfileLease",
            )
        if self._profile_lease is not target_profile_lease:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_LEASE_REQUIRED",
                "target SnapshotStore is bound to a different ProfileLease",
            )
        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            owner_path = target_profile_lease.assert_store_path(self._profile_store_target)
            target_root = Path(target_profile_lease.profile_root).absolute()
            try:
                relative = owner_path.relative_to(target_root).as_posix()
            except ValueError as exc:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                    "target SnapshotStore path is outside its exact ProfileLease root",
                ) from exc
            if (
                relative != _SNAPSHOT_STORE_V8_OWNER_PATH
                or self._import_dir != owner_path.parent
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                    "target SnapshotStore path does not match the registered owner path",
                )
            target_root_identity = _snapshot_store_v8_live_root_identity(target_profile_lease)
            target_generation = getattr(target_snapshot_cut, "generation", None)
            if type(target_generation) is not int or target_generation < 1:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_GENERATION_INVALID",
                    "target snapshot cut has no positive generation",
                )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            owner_row, projection = _snapshot_store_v8_owner_state(
                owner_path=owner_path,
                expected_account_id=expected_account_id,
                source_root_identity=target_root_identity,
                profile_lease_generation=target_generation,
                profile_lease=target_profile_lease,
                include_successor_projection=True,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if _snapshot_store_v8_live_root_identity(target_profile_lease) != target_root_identity:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_ROOT_INVALID",
                    "target profile root changed during successor verification",
                )
            return owner_row, projection, target_root_identity
        except SnapshotImportError:
            raise
        except ProfileLeaseError as exc:
            raise SnapshotImportError(
                exc.code, "SnapshotStore's target ProfileLease cut is invalid"
            ) from exc
        except Exception as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_CUT_INVALID",
                "SnapshotStore's target cut state could not be verified",
            ) from exc

    def capture_profile_backup_v8_owner_successor_semantic_projection(
        self,
        *,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
        expected_account_id: str,
    ) -> dict[str, object]:
        """Read target semantics under one exact target cut; this is not a proof."""
        return self._capture_profile_backup_v8_owner_successor_state(
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )[1]

    @classmethod
    def recompute_profile_backup_v8_owner_successor_semantic_projection(
        cls,
        *,
        cold_owned_path: str | Path,
        expected_account_id: str,
        source_root_identity: Mapping[str, str],
        profile_lease_generation: int,
    ) -> dict[str, object]:
        """Recompute source semantics from a cold owner copy; this is not a proof."""
        if cls is not SnapshotStore:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_REQUIRED",
                "successor projection requires the original SnapshotStore type",
            )
        try:
            owner_path = Path(cold_owned_path).expanduser().absolute()
        except (TypeError, ValueError, OSError) as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                "cold SnapshotStore owner path is invalid",
            ) from exc
        if (
            owner_path.name != SnapshotStore._LOCK_DATABASE
            or owner_path.parent.name != "imports"
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
                "cold SnapshotStore path does not match the registered owner path",
            )
        identity = _snapshot_store_v8_validate_root_identity(source_root_identity)
        return _snapshot_store_v8_owner_semantic_projection(
            owner_path=owner_path,
            expected_account_id=expected_account_id,
            source_root_identity=identity,
            profile_lease_generation=profile_lease_generation,
            profile_lease=None,
        )

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls,
        *,
        authority_verified_cut_evidence: ProfileCutRevalidation,
        authority_verified_owner_row: ProfileBackupOwnerEvidence,
        restore_target_grant: ProfileRestoreTargetGrant,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
    ) -> ProfileBackupOwnerSuccessorRow:
        """Issue this original owner's proof under one exact target snapshot cut."""
        if cls is not SnapshotStore:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_REQUIRED",
                "successor proof requires the original SnapshotStore type",
            )
        facts = _snapshot_store_v8_owner_successor_facts(
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            owner_seal = object()
            owner_row = facts.owner_successor_row_type(
                checkpoint_row=facts.checkpoint_row,
                stable_target_semantic_head=facts.target_semantic_sha256,
                current_target_proof_head=facts.current_target_proof_head,
                target_profile_id=facts.target_profile_id,
                target_account_id=facts.target_account_id,
                target_profile_binding=facts.target_profile_binding,
                target_root_identity=facts.target_root_identity,
                source_cut_id=facts.source_cut_id,
                source_cut_receipt_sha256=facts.source_cut_receipt_sha256,
                source_manifest_sha256=facts.source_manifest_sha256,
                grant_id=facts.grant_id,
                grant_sha256=facts.grant_sha256,
                stopped_marker_sha256=facts.stopped_marker_sha256,
                target_lease_generation=facts.target_lease_generation,
                owner_seal=owner_seal,
                _target_profile_lease=target_profile_lease,
                _target_snapshot_cut=target_snapshot_cut,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            registry = _snapshot_store_v8_owner_successor_registry()
            key = _snapshot_store_v8_owner_successor_registry_key(
                target_profile_lease, target_snapshot_cut,
            )
            registry[key] = _SnapshotStoreV8OwnerSuccessorIssue(
                row=owner_row,
                owner_seal=owner_seal,
                facts=facts,
                authority_verified_cut_evidence=authority_verified_cut_evidence,
                source_owner_row=authority_verified_owner_row,
                restore_target_grant=restore_target_grant,
                bundle_dir=Path(bundle_dir).expanduser().absolute(),
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            return owner_row
        except SnapshotImportError:
            raise
        except Exception as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_INVALID",
                "SnapshotStore could not seal a current owner proof",
            ) from exc

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value: object,
        *,
        authority_verified_cut_evidence: ProfileCutRevalidation,
        restore_target_grant: ProfileRestoreTargetGrant,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
    ) -> None:
        """Reject copied, replaced, stale, or foreign-context SnapshotStore proofs."""
        if cls is not SnapshotStore or type(target_profile_lease) is not ProfileLease:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_CONTEXT_INVALID",
                "current proof requires the original owner and exact target lease",
            )
        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            registry = _snapshot_store_v8_owner_successor_registry()
            key = _snapshot_store_v8_owner_successor_registry_key(
                target_profile_lease, target_snapshot_cut,
            )
            issue = registry.get(key)
            if (
                issue is None
                or type(value) is not issue.facts.owner_successor_row_type
                or issue.row is not value
                or issue.owner_seal is not getattr(value, "owner_seal", None)
                or issue.authority_verified_cut_evidence is not authority_verified_cut_evidence
                or issue.restore_target_grant is not restore_target_grant
                or issue.target_profile_lease is not target_profile_lease
                or issue.target_snapshot_cut is not target_snapshot_cut
                or getattr(value, "_target_profile_lease", None) is not target_profile_lease
                or getattr(value, "_target_snapshot_cut", None) is not target_snapshot_cut
                or getattr(value, "checkpoint_row", None) is not issue.facts.checkpoint_row
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_INVALID",
                    "owner proof was not issued for this exact context",
                )
            current = _snapshot_store_v8_owner_successor_facts(
                authority_verified_cut_evidence=authority_verified_cut_evidence,
                authority_verified_owner_row=issue.source_owner_row,
                restore_target_grant=restore_target_grant,
                bundle_dir=issue.bundle_dir,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            checkpoint_row = value.checkpoint_row
            source_payload = _snapshot_store_v8_thaw_owner_successor_json(
                checkpoint_row.source_semantic_payload,
            )
            target_payload = _snapshot_store_v8_thaw_owner_successor_json(
                checkpoint_row.target_semantic_payload,
            )
            if (
                value.owner_id != _SNAPSHOT_STORE_V8_OWNER_ID
                or value.stable_target_semantic_head != current.target_semantic_sha256
                or value.current_target_proof_head != current.current_target_proof_head
                or value.target_profile_id != current.target_profile_id
                or value.target_account_id != current.target_account_id
                or value.target_profile_binding != current.target_profile_binding
                or value.target_root_identity != current.target_root_identity
                or value.source_cut_id != current.source_cut_id
                or value.source_cut_receipt_sha256 != current.source_cut_receipt_sha256
                or value.source_manifest_sha256 != current.source_manifest_sha256
                or value.grant_id != current.grant_id
                or value.grant_sha256 != current.grant_sha256
                or value.stopped_marker_sha256 != current.stopped_marker_sha256
                or value.target_lease_generation != current.target_lease_generation
                or checkpoint_row.schema_id != current.checkpoint_row.schema_id
                or checkpoint_row.policy_id != current.checkpoint_row.policy_id
                or checkpoint_row.owner_id != _SNAPSHOT_STORE_V8_OWNER_ID
                or checkpoint_row.source_disposition != current.source_disposition
                or checkpoint_row.source_absence_kind != current.source_absence_kind
                or checkpoint_row.target_disposition != current.target_disposition
                or checkpoint_row.target_absence_kind != current.target_absence_kind
                or checkpoint_row.source_semantic_sha256 != current.source_semantic_sha256
                or checkpoint_row.target_semantic_sha256 != current.target_semantic_sha256
                or checkpoint_row.comparison_kind != "SEMANTIC_EQUAL"
                or checkpoint_row.source_owner_head_sha256 != current.source_owner_head_sha256
                or checkpoint_row.target_owner_head_sha256 != current.target_owner_head_sha256
                or checkpoint_row.path_rebindings != ()
                or source_payload != current.source_semantic_payload
                or target_payload != current.target_semantic_payload
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_STALE",
                    "SnapshotStore source or target semantics changed after proof issuance",
                )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except SnapshotImportError:
            raise
        except Exception as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_STALE",
                "SnapshotStore current proof could not be revalidated",
            ) from exc

    @profile_store_operation
    def import_selected_file(
        self, selected_path: str | Path, *, knowledge_cutoff: datetime
    ) -> Snapshot:
        """Read only the path explicitly selected by the caller."""
        path = Path(selected_path)
        if not path.is_file():
            raise SnapshotImportError("LOCAL_READ_FAILED", f"selected file does not exist: {path}")
        return self.import_json(path.read_bytes(), knowledge_cutoff=knowledge_cutoff, selected_path=path)

    @profile_store_commit
    def import_json(
        self,
        payload: str | bytes,
        *,
        knowledge_cutoff: datetime,
        selected_path: str | Path | None = None,
        synthetic: bool = False,
        source_origin: SourceOrigin | None = None,
    ) -> Snapshot:
        raw_bytes = self._payload_bytes(payload)
        content_hash = hashlib.sha256(raw_bytes).hexdigest()
        stored_path = self.import_dir / f"{content_hash}.json"
        snapshot = self._parse_snapshot(
            raw_bytes,
            knowledge_cutoff=knowledge_cutoff,
            selected_path=selected_path,
            synthetic=synthetic,
            source_origin=source_origin,
            stored_path=stored_path,
        )
        with self._store_transaction(write=True):
            self._cleanup_stale_temporaries()
            revisions = self._scan_revisions()
            self._check_revision_chain(
                snapshot.snapshot_id,
                snapshot.revision_id,
                snapshot.supersedes,
                content_hash,
                revisions,
            )
            self._publish_atomic(stored_path, raw_bytes)
            # Retain the caller's original parsing cutoff independently of a
            # successful research result. This is context, never source rights.
            context = _canonical_json_bytes({
                "schema_id": _IMPORT_CONTEXT_SCHEMA, "content_hash": content_hash,
                "snapshot_id": snapshot.snapshot_id, "revision_id": snapshot.revision_id,
                "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
            })
            context_dir = self.import_dir / "import_contexts"
            self._profile_lease.assert_store_path(context_dir)
            if assert_owned_directory(context_dir, allow_missing=True) is None:
                context_dir.mkdir()
            assert_owned_directory(context_dir)
            self._publish_atomic(context_dir / f"{hashlib.sha256(context).hexdigest()}.json", context)
        return snapshot

    @profile_store_operation
    def list_model_input_candidates(self, *, limit: int = 32) -> dict[str, Any]:
        """Discover saved candidates without fetching, writes, or permission.

        Legacy v1 imports without a recorded cutoff remain discoverable with
        CUTOFF_UNVERIFIED. Never substitute mtime, now, or snapshot_at for it.
        This bounded discovery path is independent of Runtime research results.
        """
        if type(limit) is not int or not 1 <= limit <= 64:
            raise SnapshotImportError("SNAPSHOT_CANDIDATE_LIMIT_INVALID", "limit must be 1..64")
        result: dict[str, Any] = {
            "schema_id": "AQN-SNAPSHOT-MODEL-INPUT-CANDIDATES/1", "status": "EMPTY",
            "reason_code": None, "candidates": [], "truncated": False,
        }
        if assert_owned_directory(self.import_dir, allow_missing=True) is None:
            return result
        # Bound work before the original revision scanner reads any bodies.
        paths = []
        for path in self.import_dir.glob("*.json"):
            paths.append(path)
            if len(paths) > _MODEL_INPUT_CANDIDATE_SCAN_LIMIT:
                return {**result, "status": "NOT_READY", "reason_code": "SNAPSHOT_CANDIDATE_SCAN_LIMIT_EXCEEDED"}
        context_root = self.import_dir / "import_contexts"
        count = 0
        if assert_owned_directory(context_root, allow_missing=True) is not None:
            for _ in context_root.iterdir():
                count += 1
                if count > _MODEL_INPUT_CANDIDATE_SCAN_LIMIT:
                    return {**result, "status": "NOT_READY", "reason_code": "SNAPSHOT_CANDIDATE_SCAN_LIMIT_EXCEEDED"}
        if not paths and count == 0:
            return result
        with self._store_transaction(write=False):
            self._scan_revisions()
            contexts, _ = _snapshot_store_import_contexts(self.import_dir, profile_lease=self._profile_lease)
            by_hash: dict[str, list[str]] = {}
            for context in contexts:
                by_hash.setdefault(context["content_hash"], []).append(context["knowledge_cutoff"])
            candidates = []
            for path in paths:
                raw = self._read_owned_file(path)
                if hashlib.sha256(raw).hexdigest() != path.stem:
                    raise SnapshotImportError("IMMUTABLE_STORE_CONFLICT", "candidate bytes changed")
                cutoffs = by_hash.get(path.stem, [])
                _, original_cutoff = _snapshot_store_v8_raw_cutoff_fact(raw)
                kind = "HISTORICAL_LINEAGE" if original_cutoff is not None else "CUTOFF_UNVERIFIED"
                if cutoffs:
                    original_cutoff = max(cutoffs, key=datetime.fromisoformat)
                    kind = "RECORDED"
                # The validation-only fallback never escapes as a known cutoff.
                cutoff = (datetime.fromisoformat(original_cutoff) if original_cutoff is not None
                          else _stored_snapshot_validation_cutoff(raw))
                snapshot = self._parse_snapshot(raw, knowledge_cutoff=cutoff, selected_path=None,
                                                synthetic=False, source_origin=None, stored_path=path)
                market_fields = sorted({name for row in (*snapshot.raw_prices, *snapshot.research_prices)
                                        for name in ("open", "high", "low", "close", "volume", "amount_cny", "turnover_rate_pct")
                                        if getattr(row, name) is not None})
                financial_fields = sorted({name for row in snapshot.financials for name, _ in row.fields})
                candidates.append({
                    "snapshot_id": snapshot.snapshot_id, "revision_id": snapshot.revision_id,
                    "content_hash": snapshot.content_hash, "snapshot_at": snapshot.snapshot_at.isoformat(),
                    "knowledge_cutoff": original_cutoff, "cutoff_status": kind,
                    "provider_id": snapshot.source.provider_id,
                    "instrument_ids": [item.instrument_id for item in snapshot.instruments],
                    "domain_fields": {"MARKET": market_fields, "FINANCIAL": financial_fields},
                    "model_input_authorized": False,
                })
            candidates.sort(key=lambda item: (item["snapshot_at"], item["knowledge_cutoff"] or "", item["content_hash"]), reverse=True)
            return {**result, "status": "AVAILABLE", "candidates": candidates[:limit],
                    "truncated": len(candidates) > limit}

    @contextmanager
    def _local_model_snapshot_read_scope(self, content_hash: str, knowledge_cutoff: datetime):
        """Share one immutable decoded snapshot within a single local proof rebuild."""
        key = (self._content_hash(content_hash), knowledge_cutoff.isoformat())
        previous = getattr(self._local_model_read, "entry", None)
        with self._local_model_revisions_lock:
            retained = self._local_model_revisions
            revision_memo = retained.copy()
        verified = False
        try:
            with self._profile_lease.operation():
                snapshot = self._read_imported_snapshot(key[0], knowledge_cutoff, revision_memo=revision_memo)
                self._local_model_read.entry = (key, snapshot)
                try:
                    yield
                    # Repeat the directory, path, byte and revision-chain checks.
                    # Only revision facts for the same validated bytes can be reused.
                    self._read_imported_snapshot(key[0], knowledge_cutoff, revision_memo=revision_memo)
                finally:
                    self._local_model_read.entry = previous
            verified = True
        finally:
            with self._local_model_revisions_lock:
                # A concurrent scope may have published a fresher directory view.
                if self._local_model_revisions is retained:
                    self._local_model_revisions = (
                        dict(list(revision_memo.items())[-_MODEL_INPUT_CANDIDATE_SCAN_LIMIT:]) if verified else {}
                    )

    @profile_store_operation
    def load_imported_snapshot(
        self, content_hash: str, *, knowledge_cutoff: datetime
    ) -> Snapshot:
        """Reload verified stored bytes without accepting a persisted trust claim."""
        normalized = self._content_hash(content_hash)
        entry = getattr(self._local_model_read, "entry", None)
        if entry is not None and entry[0] == (normalized, knowledge_cutoff.isoformat()):
            return entry[1]
        return self._read_imported_snapshot(normalized, knowledge_cutoff)

    def _read_imported_snapshot(
        self, normalized: str, knowledge_cutoff: datetime, *, revision_memo: _VerifiedRevisionMemo | None = None,
    ) -> Snapshot:
        try:
            directory = assert_owned_directory(self.import_dir, allow_missing=True)
        except PathGuardError as exc:
            raise SnapshotImportError("STORE_PATH_UNSAFE", "snapshot import directory is unsafe") from exc
        if directory is None:
            raise SnapshotImportError("IMPORT_NOT_FOUND", "snapshot import store does not exist")
        stored_path = self.import_dir / f"{normalized}.json"
        with self._store_transaction(write=False):
            revisions = self._scan_revisions(revision_memo=revision_memo)
            raw_bytes = self._read_owned_file(stored_path, missing_code="IMPORT_NOT_FOUND")
            if hashlib.sha256(raw_bytes).hexdigest() != normalized:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_CONFLICT", "stored snapshot bytes do not match content hash"
                )
            snapshot = self._parse_snapshot(
                raw_bytes,
                knowledge_cutoff=knowledge_cutoff,
                selected_path=None,
                synthetic=False,
                source_origin=None,
                stored_path=stored_path,
            )
            stored_revision = revisions.get(snapshot.revision_id)
            if stored_revision is None or stored_revision[0] != normalized:
                raise SnapshotImportError(
                    "STORE_CONCURRENT_CHANGE", "snapshot was not present in the validated store view"
                )
            self._check_revision_chain(
                snapshot.snapshot_id,
                snapshot.revision_id,
                snapshot.supersedes,
                normalized,
                revisions,
            )
            return snapshot

    @profile_store_commit
    def store_disclosure_artifact(self, raw_bytes: bytes) -> str:
        """Persist exact disclosure bytes in the profile-owned immutable store.

        Disclosure objects use a separate namespace so the original market
        Snapshot revision scanner continues to see only top-level ``*.json``
        snapshots. This method adds no database schema or second store.
        """
        if type(raw_bytes) is not bytes:
            raise SnapshotImportError("DISCLOSURE_ARTIFACT_INVALID", "artifact must be exact bytes")
        if len(raw_bytes) > _MAX_DISCLOSURE_ARTIFACT_BYTES:
            raise SnapshotImportError("DISCLOSURE_ARTIFACT_LIMIT_EXCEEDED", "artifact exceeds the non-truncating limit")
        content_hash = hashlib.sha256(raw_bytes).hexdigest()
        path = self._disclosure_object_path("artifacts", content_hash, suffix="", create=True)
        with self._store_transaction(write=True):
            self._publish_atomic(path, raw_bytes)
        return f"snapshot-content:sha256:{content_hash}"

    @profile_store_operation
    def load_disclosure_artifact(self, reference: str, expected_sha256: str) -> bytes | None:
        """Read one artifact by its original content reference and expected hash."""
        match = _DISCLOSURE_ARTIFACT_REF.fullmatch(reference) if type(reference) is str else None
        if (match is None or type(expected_sha256) is not str
                or re.fullmatch(r"[0-9a-f]{64}", expected_sha256) is None
                or match.group(1) != expected_sha256):
            raise SnapshotImportError("DISCLOSURE_ARTIFACT_REFERENCE_INVALID", "artifact reference/hash binding is invalid")
        path = self._disclosure_object_path("artifacts", match.group(1), suffix="", create=False)
        if path is None:
            return None
        try:
            with self._store_transaction(write=False):
                return self._read_owned_file(path, missing_code="DISCLOSURE_ARTIFACT_NOT_FOUND")
        except SnapshotImportError as exc:
            if exc.code == "DISCLOSURE_ARTIFACT_NOT_FOUND":
                return None
            raise

    @profile_store_commit
    def store_disclosure_receipt(self, raw_bytes: bytes) -> str:
        """Persist one exact disclosure receipt envelope without a side database."""
        if type(raw_bytes) is not bytes:
            raise SnapshotImportError("DISCLOSURE_RECEIPT_INVALID", "receipt must be exact bytes")
        if len(raw_bytes) > _MAX_DISCLOSURE_RECEIPT_BYTES:
            raise SnapshotImportError("DISCLOSURE_RECEIPT_LIMIT_EXCEEDED", "receipt exceeds the non-truncating limit")
        content_hash = hashlib.sha256(raw_bytes).hexdigest()
        path = self._disclosure_object_path("receipts", content_hash, suffix=".json", create=True)
        with self._store_transaction(write=True):
            self._publish_atomic(path, raw_bytes)
        return f"disclosure-evidence:sha256:{content_hash}"

    @profile_store_operation
    def load_disclosure_receipt(self, reference: str) -> bytes | None:
        """Read exact receipt bytes from the fixed disclosure receipt namespace."""
        match = _DISCLOSURE_RECEIPT_REF.fullmatch(reference) if type(reference) is str else None
        if match is None:
            raise SnapshotImportError("DISCLOSURE_RECEIPT_REFERENCE_INVALID", "receipt reference is invalid")
        path = self._disclosure_object_path("receipts", match.group(1), suffix=".json", create=False)
        if path is None:
            return None
        try:
            with self._store_transaction(write=False):
                return self._read_owned_file(path, missing_code="DISCLOSURE_RECEIPT_NOT_FOUND")
        except SnapshotImportError as exc:
            if exc.code == "DISCLOSURE_RECEIPT_NOT_FOUND":
                return None
            raise

    def _disclosure_object_path(
        self, namespace: str, content_hash: str, *, suffix: str, create: bool,
    ) -> Path | None:
        if namespace not in {"artifacts", "receipts"} or re.fullmatch(r"[0-9a-f]{64}", content_hash) is None:
            raise SnapshotImportError("DISCLOSURE_OBJECT_PATH_INVALID", "disclosure object path is invalid")
        if suffix not in {"", ".json"} or (namespace == "artifacts") != (suffix == ""):
            raise SnapshotImportError("DISCLOSURE_OBJECT_PATH_INVALID", "disclosure object suffix is invalid")
        try:
            root = assert_owned_directory(self.import_dir, allow_missing=True)
            if root is None:
                if not create:
                    return None
                self.import_dir.mkdir(parents=True, exist_ok=True)
                assert_owned_directory(self.import_dir)
            disclosure_root = self.import_dir / "disclosures"
            namespace_root = disclosure_root / namespace
            self._profile_lease.assert_store_path(disclosure_root)
            self._profile_lease.assert_store_path(namespace_root)
            for directory in (disclosure_root, namespace_root):
                existing = assert_owned_directory(directory, allow_missing=True)
                if existing is None:
                    if not create:
                        return None
                    directory.mkdir()
                    assert_owned_directory(directory)
            path = namespace_root / f"{content_hash}{suffix}"
            self._profile_lease.assert_store_path(path)
            return path
        except PathGuardError as exc:
            raise SnapshotImportError("DISCLOSURE_OBJECT_PATH_UNSAFE", "disclosure object path is linked or outside the profile") from exc
        except OSError as exc:
            raise SnapshotImportError("DISCLOSURE_OBJECT_PATH_UNSAFE", "cannot prepare disclosure object namespace") from exc

    @staticmethod
    def _payload_bytes(payload: str | bytes) -> bytes:
        if isinstance(payload, str):
            return payload.encode("utf-8")
        if isinstance(payload, bytes):
            return payload
        raise SnapshotImportError("STRUCTURE_INVALID", "payload must be str or bytes")

    @staticmethod
    def _content_hash(value: str) -> str:
        if not isinstance(value, str) or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise SnapshotImportError("CONTENT_HASH_INVALID", "content_hash must be lowercase SHA-256")
        return value

    def _parse_snapshot(
        self,
        raw_bytes: bytes,
        *,
        knowledge_cutoff: datetime,
        selected_path: str | Path | None,
        synthetic: bool,
        source_origin: SourceOrigin | None,
        stored_path: Path,
    ) -> Snapshot:
        if knowledge_cutoff.tzinfo is None or knowledge_cutoff.utcoffset() is None:
            raise SnapshotImportError("TIMEZONE_REQUIRED", "knowledge_cutoff must include a UTC offset")
        _ensure_shanghai_time(knowledge_cutoff, "knowledge_cutoff")
        try:
            decoded = raw_bytes.decode("utf-8")
            root = json.loads(decoded, parse_float=Decimal)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SnapshotImportError("PARSE_FAILED", "payload is not valid UTF-8 JSON") from exc
        doc = _object(root, "$payload")
        schema = _text(_required(doc, "schema", "$payload"), "schema")
        if schema not in _SUPPORTED_SCHEMA_VERSIONS:
            raise SnapshotImportError(
                "SCHEMA_UNSUPPORTED",
                f"expected one of {sorted(_SUPPORTED_SCHEMA_VERSIONS)}, got {schema}",
            )
        timezone_name = _text(_required(doc, "timezone", "$payload"), "timezone")
        if timezone_name != "Asia/Shanghai":
            raise SnapshotImportError("TIMEZONE_MISMATCH", "timezone must be Asia/Shanghai")
        snapshot_at = _instant(_required(doc, "snapshot_at", "$payload"), "snapshot_at")
        _ensure_shanghai_time(snapshot_at, "snapshot_at")
        snapshot_id = _text(_required(doc, "snapshot_id", "$payload"), "snapshot_id")
        revision_id = _text(_required(doc, "revision_id", "$payload"), "revision_id")
        supersedes = _optional_text(doc.get("supersedes"), "supersedes")
        if supersedes == revision_id:
            raise SnapshotImportError("REVISION_INVALID", "a revision cannot supersede itself")
        source_doc = _object(_required(doc, "source", "$payload"), "source")
        if source_origin is not None and not isinstance(source_origin, SourceOrigin):
            raise SnapshotImportError("SOURCE_ORIGIN_INVALID", "source_origin must use the controlled enum")
        raw_research_issues = source_doc.get("research_input_issues", [])
        research_input_issues = _list(raw_research_issues, "source.research_input_issues")
        if len(research_input_issues) > 32:
            raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "too many research input issues")
        parsed_research_issues = []
        for index, value in enumerate(research_input_issues):
            code = _text(value, f"source.research_input_issues[{index}]")
            if ((re.fullmatch(r"FINANCIAL_[A-Z0-9_]{1,64}", code) is None
                    and code != "FINANCIALS_MISSING") or code in parsed_research_issues):
                raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "invalid research input issue")
            parsed_research_issues.append(code)
        financial_fetch_status = _parse_financial_fetch_status(
            source_doc.get("financial_fetch_status"), knowledge_cutoff
        )
        source = SnapshotSource(
            provider_id=_text(_required(source_doc, "provider_id", "source"), "source.provider_id"),
            origin=(SourceOrigin.SYNTHETIC if synthetic else source_origin or SourceOrigin.IMPORTED_UNVERIFIED),
            declared_origin=_optional_text(source_doc.get("origin"), "source.origin"),
            locator=_optional_text(source_doc.get("locator"), "source.locator"),
            selected_path=str(Path(selected_path).resolve()) if selected_path is not None else None,
            research_input_issues=tuple(parsed_research_issues),
            financial_fetch_status=financial_fetch_status,
        )
        instruments = _parse_instruments(_list(_required(doc, "instruments", "$payload"), "instruments"))
        instrument_catalog = {item.instrument_id for item in instruments}
        baostock_status_scope = bool(financial_fetch_status) and all(
            isinstance(item, _SourceFinancialFetchStatus) for item in financial_fetch_status
        )
        supported_financial_catalog = {
            item for item in instrument_catalog if item.startswith(("CN.SH.", "CN.SZ."))
        }
        unsupported_financial_catalog = {
            item for item in instrument_catalog if item.startswith("CN.BJ.")
        }
        if financial_fetch_status:
            expected_status_catalog = (
                supported_financial_catalog if baostock_status_scope else instrument_catalog
            )
            if {item.instrument_id for item in financial_fetch_status} != expected_status_catalog:
                raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "status coverage differs from instruments")
            if (baostock_status_scope and unsupported_financial_catalog
                    and "FINANCIALS_MISSING" not in parsed_research_issues):
                raise SnapshotImportError(
                    "FINANCIAL_FETCH_STATUS_INVALID", "unsupported financial scope lacks missing-data issue",
                )
        issues: list[ValidationIssue] = [
            ValidationIssue(code, "source.financial_fetch_status", "financial research input reported a bounded failure")
            for code in parsed_research_issues
        ]
        calendar = _parse_calendar(_list(doc.get("calendar", []), "calendar"), knowledge_cutoff, issues)
        prices_doc = _object(doc.get("prices", {}), "prices")
        raw_prices = _parse_prices(_list(prices_doc.get("raw", []), "prices.raw"), PriceBasis.RAW, knowledge_cutoff, issues)
        research_prices = _parse_prices(_list(prices_doc.get("research_adjusted", []), "prices.research_adjusted"), PriceBasis.RESEARCH_ADJUSTED, knowledge_cutoff, issues)
        financials = _parse_financials(_list(doc.get("financials", []), "financials"), knowledge_cutoff, issues)
        if (baostock_status_scope
                and any(row.instrument_id in unsupported_financial_catalog for row in financials)):
            raise SnapshotImportError(
                "FINANCIAL_FETCH_STATUS_INVALID", "unsupported instrument has financial data",
            )
        if financial_fetch_status:
            counts = {
                item.instrument_id: sum(row.instrument_id == item.instrument_id for row in financials)
                for item in financial_fetch_status
            }
            for item in financial_fetch_status:
                if counts[item.instrument_id] != item.available_record_count:
                    raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "available record count mismatch")
                if item.cache_status == "REFRESH_FAILED" and counts[item.instrument_id] != 0:
                    raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "stale financial fallback detected")
                if item.failure_code is not None and item.failure_code not in parsed_research_issues:
                    raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "failure code is absent from issues")
                for row in financials:
                    if row.instrument_id != item.instrument_id:
                        continue
                    provenance = dict(row.provenance)
                    source_status = isinstance(item, _SourceFinancialFetchStatus)
                    if ((provenance.get("schema") == "AQN-FINANCIAL-PROVENANCE/3") != source_status
                            or source_status and (provenance.get("provider_id") != item.provider_id
                                                  or row.available_at != item.last_success_at)):
                        raise SnapshotImportError("FINANCIAL_FETCH_STATUS_INVALID", "financial source status mismatch")
        events = _parse_event_responses(_list(doc.get("event_responses", []), "event_responses"), knowledge_cutoff, issues)
        catalog = instrument_catalog
        _catalog_check(raw_prices, catalog, "prices.raw")
        _catalog_check(research_prices, catalog, "prices.research_adjusted")
        _catalog_check(financials, catalog, "financials")
        _catalog_check(events, catalog, "event_responses")
        issues.extend(_completeness_issues(instruments, calendar, raw_prices, research_prices, financials, events))
        content_hash = hashlib.sha256(raw_bytes).hexdigest()
        lineage_record = None
        if schema == SCHEMA_VERSION_V2 and doc.get("historical_lineage") is not None:
            lineage_record = _parse_historical_lineage_record(
                doc["historical_lineage"],
                doc=doc,
                snapshot_id=snapshot_id,
                revision_id=revision_id,
                snapshot_content_hash=content_hash,
                knowledge_cutoff=knowledge_cutoff,
                source_provider_id=source.provider_id,
                instruments=instruments,
            )
        from aq_next.data.snapshot_source_evidence import (
            SnapshotSourceEvidenceError, validate_snapshot_source_evidence,
        )
        try:
            source_evidence_json = validate_snapshot_source_evidence(doc)
        except SnapshotSourceEvidenceError as exc:
            raise SnapshotImportError(exc.code, "embedded source evidence is invalid") from exc
        except (TypeError, ValueError, KeyError, RecursionError) as exc:
            raise SnapshotImportError("SOURCE_EVIDENCE_MANIFEST_INVALID", "embedded source evidence is invalid") from exc
        return Snapshot(
            schema, snapshot_id, revision_id, supersedes, snapshot_at, timezone_name,
            knowledge_cutoff, source, content_hash, stored_path, instruments, calendar,
            raw_prices, research_prices, financials, events, tuple(issues), lineage_record,
            source_evidence_json,
        )

    class _Transaction:
        def __init__(self, store: "SnapshotStore", write: bool):
            self.store = store
            self.write = write
            self.connection: sqlite3.Connection | None = None
            self.lease_context = None

        def __enter__(self):
            self.lease_context = (
                self.store._profile_lease.commit_operation()
                if self.write
                else self.store._profile_lease.operation()
            )
            self.lease_context.__enter__()
            try:
                if self.write:
                    existing = assert_owned_directory(self.store.import_dir, allow_missing=True)
                    if existing is None:
                        self.store.import_dir.mkdir(parents=True, exist_ok=True)
                    assert_owned_directory(self.store.import_dir)
                else:
                    assert_owned_directory(self.store.import_dir)
                database = self.store.import_dir / self.store._LOCK_DATABASE
                self.store._profile_lease.assert_store_path(database)
                database_state = assert_sqlite_owned_paths(database, allow_missing=True)
                if database_state is None and not self.write:
                    raise SnapshotImportError(
                        "STORE_MIGRATION_REQUIRED",
                        "legacy snapshot store must be validated by an explicit import before reload",
                    )
                target = database
                options: dict[str, Any] = {}
                if not self.write:
                    target = database.resolve().as_uri() + "?mode=ro"
                    options = {"uri": True}
                self.connection = sqlite3.connect(
                    target, timeout=self.store._LOCK_TIMEOUT_SECONDS, isolation_level=None, **options
                )
                assert_sqlite_owned_paths(database)
                self.connection.execute(
                    "BEGIN IMMEDIATE" if self.write else "BEGIN"
                )
                if self.write:
                    self.connection.execute(
                        "CREATE TABLE IF NOT EXISTS store_lock "
                        "(singleton INTEGER PRIMARY KEY CHECK(singleton = 1))"
                    )
                else:
                    self.connection.execute("SELECT name FROM sqlite_master LIMIT 1").fetchone()
                assert_sqlite_owned_paths(database)
                return self
            except BaseException as exc:
                if self.connection is not None:
                    self.connection.close()
                if self.lease_context is not None:
                    self.lease_context.__exit__(type(exc), exc, exc.__traceback__)
                    self.lease_context = None
                if isinstance(exc, SnapshotImportError):
                    raise
                if isinstance(exc, PathGuardError):
                    raise SnapshotImportError(
                        "STORE_PATH_UNSAFE", "snapshot store path is linked or not privately owned"
                    ) from exc
                if isinstance(exc, (OSError, sqlite3.Error)):
                    raise SnapshotImportError(
                        "STORE_LOCK_FAILED", "cannot acquire snapshot store transaction"
                    ) from exc
                raise

        def __exit__(self, exc_type, exc, traceback):
            assert self.connection is not None
            try:
                assert_sqlite_owned_paths(self.store.import_dir / self.store._LOCK_DATABASE)
                if exc_type is None:
                    self.connection.commit()
                    assert_sqlite_owned_paths(self.store.import_dir / self.store._LOCK_DATABASE)
                else:
                    self.connection.rollback()
                    assert_sqlite_owned_paths(self.store.import_dir / self.store._LOCK_DATABASE)
            except PathGuardError as path_error:
                raise SnapshotImportError(
                    "STORE_PATH_UNSAFE", "snapshot SQLite path became linked or unsafe"
                ) from path_error
            except sqlite3.Error as database_error:
                if exc_type is None:
                    raise SnapshotImportError(
                        "STORE_LOCK_FAILED", "cannot finish snapshot store transaction"
                    ) from database_error
            finally:
                self.connection.close()
                if self.lease_context is not None:
                    self.lease_context.__exit__(exc_type, exc, traceback)
                    self.lease_context = None
            return False

    def _store_transaction(self, *, write: bool) -> "SnapshotStore._Transaction":
        return self._Transaction(self, write)

    def _cleanup_stale_temporaries(self) -> None:
        for path in self.import_dir.glob(".snapshot-pending-*.tmp"):
            try:
                self._profile_lease.assert_store_path(path)
                assert_regular_owned_file(path)
                path.unlink()
            except (PathGuardError, ProfileLeaseError) as exc:
                raise SnapshotImportError(
                    "STORE_PATH_UNSAFE", "unpublished snapshot path is linked or unsafe"
                ) from exc
            except OSError as exc:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_WRITE_FAILED", "cannot remove stale unpublished snapshot"
                ) from exc


    def _scan_revisions(
        self, *, revision_memo: _VerifiedRevisionMemo | None = None,
    ) -> dict[str, tuple[str, str, str | None]]:
        revisions, markers = _snapshot_store_v8_scan_revisions(
            self.import_dir, profile_lease=self._profile_lease, revision_memo=revision_memo,
        )
        if revision_memo is not None:
            for path in revision_memo.keys() - markers.keys():
                del revision_memo[path]
        return revisions

    @staticmethod
    def _read_owned_file(path: Path, *, missing_code: str = "IMMUTABLE_STORE_INVALID") -> bytes:
        try:
            state = assert_regular_owned_file(path, allow_missing=True)
            if state is None:
                raise SnapshotImportError(missing_code, "stored snapshot is missing")
            raw = path.read_bytes()
            assert_regular_owned_file(path)
            return raw
        except SnapshotImportError:
            raise
        except PathGuardError as exc:
            raise SnapshotImportError(
                "IMMUTABLE_STORE_INVALID", "stored snapshot path is linked or unsafe"
            ) from exc
        except FileNotFoundError as exc:
            raise SnapshotImportError(missing_code, "stored snapshot is missing") from exc
        except OSError as exc:
            raise SnapshotImportError("IMMUTABLE_STORE_INVALID", "cannot read stored snapshot") from exc

    @staticmethod
    def _check_revision_chain(
        snapshot_id: str,
        revision_id: str,
        supersedes: str | None,
        content_hash: str,
        revisions: dict[str, tuple[str, str, str | None]],
    ) -> None:
        old_record = revisions.get(revision_id)
        if old_record is not None and old_record[0] != content_hash:
            raise SnapshotImportError("REVISION_CONFLICT", f"revision_id {revision_id} already names different content")
        if supersedes is not None and supersedes not in revisions:
            raise SnapshotImportError("SUPERSEDES_NOT_FOUND", f"superseded revision is not present: {supersedes}")
        if supersedes is not None and revisions[supersedes][1] != snapshot_id:
            raise SnapshotImportError("REVISION_INVALID", "supersedes must refer to the same snapshot_id")

    def _publish_atomic(self, stored_path: Path, raw_bytes: bytes) -> None:
        try:
            self._profile_lease.assert_store_path(stored_path)
            existing_state = assert_regular_owned_file(stored_path, allow_missing=True)
        except PathGuardError as exc:
            raise SnapshotImportError(
                "IMMUTABLE_STORE_INVALID", "stored snapshot path is linked or unsafe"
            ) from exc
        if existing_state is not None:
            existing = self._read_owned_file(stored_path)
            if existing != raw_bytes:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_CONFLICT", "stored hash path contains different bytes"
                )
            return
        try:
            descriptor, temporary_name = tempfile.mkstemp(
                prefix=".snapshot-pending-", suffix=".tmp", dir=self.import_dir
            )
        except OSError as exc:
            raise SnapshotImportError(
                "IMMUTABLE_STORE_WRITE_FAILED", "cannot create unpublished snapshot"
            ) from exc
        temporary = Path(temporary_name)
        try:
            self._profile_lease.assert_store_path(temporary)
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(raw_bytes)
                handle.flush()
                os.fsync(handle.fileno())
            try:
                assert_regular_owned_file(temporary)
                destination_state = assert_regular_owned_file(stored_path, allow_missing=True)
            except PathGuardError as exc:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_INVALID", "snapshot publication path is linked or unsafe"
                ) from exc
            if destination_state is not None:
                published = self._read_owned_file(stored_path)
                if published != raw_bytes:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_CONFLICT", "stored hash path contains different bytes"
                    )
                return
            try:
                os.replace(temporary, stored_path)
                assert_regular_owned_file(stored_path)
            except OSError as exc:
                # A process can die after replace but before its SQLite commit.
                # If the complete immutable object is present, recovery is an
                # idempotent success rather than a second publication.
                try:
                    published = self._read_owned_file(stored_path)
                except SnapshotImportError:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_WRITE_FAILED", "cannot publish stored snapshot"
                    ) from exc
                if published != raw_bytes:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_CONFLICT", "stored hash path contains different bytes"
                    ) from exc
            except PathGuardError as exc:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_INVALID", "published snapshot path is linked or unsafe"
                ) from exc
        except SnapshotImportError:
            raise
        except OSError as exc:
            raise SnapshotImportError(
                "IMMUTABLE_STORE_WRITE_FAILED", "cannot write stored snapshot"
            ) from exc
        finally:
            try:
                temporary.unlink()
            except FileNotFoundError:
                pass
            except OSError:
                # A stale unpublished temporary is never considered a snapshot.
                pass
def _snapshot_store_v8_canonical_bytes(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, OverflowError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_HEAD_INVALID",
            "SnapshotStore semantic state is not canonical JSON",
        ) from exc


def _snapshot_store_v8_validate_account_id(value: object) -> str:
    if type(value) is not str or not value.strip():
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_ACCOUNT_INVALID",
            "V8 cut evidence requires the validated profile account ID",
        )
    return value


def _snapshot_store_v8_validate_root_identity(value: object) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_ROOT_INVALID")
    try:
        identity = dict(value)
    except Exception as exc:
        raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_ROOT_INVALID") from exc
    if (
        set(identity) != {"profile_binding_sha256", "volume_id", "file_id"}
        or type(identity.get("profile_binding_sha256")) is not str
        or re.fullmatch(r"[0-9a-f]{64}", identity["profile_binding_sha256"]) is None
        or any(type(identity.get(key)) is not str or not identity[key]
               for key in ("volume_id", "file_id"))
    ):
        raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_ROOT_INVALID")
    return {
        "profile_binding_sha256": identity["profile_binding_sha256"],
        "volume_id": identity["volume_id"],
        "file_id": identity["file_id"],
    }


def _snapshot_store_v8_live_root_identity(lease: ProfileLease) -> dict[str, str]:
    try:
        lease.assert_owner()
        root = Path(lease.profile_root)
        root_info = assert_owned_directory(root)
        if root_info is None or (root_info.st_dev, root_info.st_ino) != lease._root_identity:
            raise ValueError("leased profile root identity changed")
        from aq_next.paper_profile import profile_binding

        binding = profile_binding(root)
    except Exception as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_ROOT_INVALID",
            "SnapshotStore could not bind the source profile root",
        ) from exc
    return _snapshot_store_v8_validate_root_identity({
        "profile_binding_sha256": binding,
        "volume_id": str(int(root_info.st_dev)),
        "file_id": str(int(root_info.st_ino)),
    })


def _snapshot_store_v8_marker(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        value.st_dev, value.st_ino, value.st_nlink, value.st_size,
        value.st_mtime_ns, value.st_ctime_ns,
    )


def _snapshot_store_v8_read_file(
    path: Path, *, profile_lease: ProfileLease | None,
) -> tuple[bytes, tuple[int, int, int, int, int, int]]:
    try:
        if profile_lease is not None:
            profile_lease.assert_store_path(path)
        before = assert_regular_owned_file(path, allow_missing=True)
        if before is None:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_MISSING",
                "a SnapshotStore object disappeared during capture",
            )
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0) | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        descriptor = os.open(path, flags)
        try:
            opened = os.fstat(descriptor)
                # Windows may report a different st_ctime_ns from fstat than
                # lstat for the same open file; lstat-to-lstat still checks the
                # complete marker below.
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
                or _snapshot_store_v8_marker(opened)[:5]
                != _snapshot_store_v8_marker(before)[:5]
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
                    "a SnapshotStore object changed while opening",
                )
            chunks: list[bytes] = []
            total = 0
            while True:
                chunk = os.read(descriptor, 1024 * 1024)
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
            raw = b"".join(chunks)
        finally:
            os.close(descriptor)
        after = assert_regular_owned_file(path)
        if (
            after is None
            or _snapshot_store_v8_marker(after) != _snapshot_store_v8_marker(before)
            or len(raw) != before.st_size
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
                "a SnapshotStore object changed while reading",
            )
        if profile_lease is not None:
            profile_lease.assert_store_path(path)
        return raw, _snapshot_store_v8_marker(after)
    except SnapshotImportError:
        raise
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_UNVERIFIED",
            "a SnapshotStore object could not be read safely",
        ) from exc


def _snapshot_store_v8_sidecars(path: Path) -> dict[str, tuple[int, int, int, int, int, int] | None]:
    states: dict[str, tuple[int, int, int, int, int, int] | None] = {}
    try:
        for suffix in _SQLITE_SIDECAR_SUFFIXES:
            state = assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True)
            states[suffix] = None if state is None else _snapshot_store_v8_marker(state)
    except PathGuardError as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_SIDECAR_UNVERIFIED",
            "SnapshotStore SQLite sidecar path is unsafe",
        ) from exc
    return states


def _snapshot_store_v8_require_no_sidecars(path: Path) -> None:
    if any(value is not None for value in _snapshot_store_v8_sidecars(path).values()):
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_SIDECAR_UNVERIFIED",
            "SnapshotStore SQLite sidecars are unsupported at a profile cut",
        )


def _snapshot_store_v8_raw_cutoff_fact(raw: bytes) -> tuple[str, str | None]:
    """Return only a knowledge cutoff durably bound inside the stored bytes."""
    try:
        document = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_UNVERIFIED",
            "stored SnapshotStore revision is not valid UTF-8 JSON",
        ) from exc
    if type(document) is not dict or document.get("schema") != SCHEMA_VERSION_V2:
        return "NOT_PERSISTED_IN_SNAPSHOT", None
    lineage = document.get("historical_lineage")
    if type(lineage) is not dict:
        return "NOT_PERSISTED_IN_SNAPSHOT", None
    cutoff = lineage.get("knowledge_cutoff")
    if type(cutoff) is not str:
        return "NOT_PERSISTED_IN_SNAPSHOT", None
    return "HISTORICAL_LINEAGE", cutoff


def validate_snapshot_import_context(
    *, relative_path: str, raw_bytes: bytes,
    read_snapshot: Callable[[str], bytes | None],
) -> dict[str, Any]:
    """Validate a context and its original snapshot in a live or cold copy.

    ``read_snapshot`` is supplied by the existing path/Lease or backup owner.
    No paths from document content are followed; only a canonical hash path is
    requested. The return value is non-authorizing import metadata.
    """
    match = re.fullmatch(r"imports/import_contexts/([0-9a-f]{64})\.json", relative_path)
    if (match is None or type(raw_bytes) is not bytes or len(raw_bytes) > 16384
            or hashlib.sha256(raw_bytes).hexdigest() != match.group(1)):
        raise SnapshotImportError("SNAPSHOT_IMPORT_CONTEXT_INVALID", "context path/hash/size is invalid")
    try:
        context = json.loads(raw_bytes.decode("utf-8"))
        if (type(context) is not dict or set(context) != {
                "schema_id", "content_hash", "snapshot_id", "revision_id", "knowledge_cutoff"}
                or context.get("schema_id") != _IMPORT_CONTEXT_SCHEMA
                or _canonical_json_bytes(context) != raw_bytes):
            raise ValueError("context schema is invalid")
        content_hash = SnapshotStore._content_hash(context["content_hash"])
        cutoff = _instant(context["knowledge_cutoff"], "import_context.knowledge_cutoff")
        _ensure_shanghai_time(cutoff, "import_context.knowledge_cutoff")
        source_relative = f"imports/{content_hash}.json"
        source = read_snapshot(source_relative)
        if type(source) is not bytes or hashlib.sha256(source).hexdigest() != content_hash:
            raise ValueError("context's original snapshot is unavailable")
        snapshot = SnapshotStore._parse_snapshot(
            None, source, knowledge_cutoff=cutoff, selected_path=None, synthetic=False,
            source_origin=None, stored_path=Path(source_relative),
        )
        if (snapshot.snapshot_id != context["snapshot_id"]
                or snapshot.revision_id != context["revision_id"]):
            raise ValueError("context snapshot identity differs")
    except (ValueError, TypeError, KeyError, UnicodeError) as exc:
        raise SnapshotImportError("SNAPSHOT_IMPORT_CONTEXT_INVALID", "context or source binding is invalid") from exc
    return {**context, "relative_path": relative_path, "artifact_sha256": match.group(1),
            "artifact_bytes": len(raw_bytes), "source_relative_path": source_relative}


def _snapshot_store_import_contexts(
    import_dir: Path, *, profile_lease: ProfileLease | None,
) -> tuple[list[dict[str, Any]], dict[Path, tuple[int, int, int, int, int, int]]]:
    root = import_dir / "import_contexts"
    rows, markers = [], {}
    try:
        if assert_owned_directory(root, allow_missing=True) is None:
            return rows, markers
        if profile_lease is not None:
            profile_lease.assert_store_path(root)

        def read_snapshot(relative: str) -> bytes:
            raw, _ = _snapshot_store_v8_read_file(import_dir / Path(relative).name, profile_lease=profile_lease)
            return raw

        for path in sorted(root.iterdir(), key=lambda item: item.name):
            raw, marker = _snapshot_store_v8_read_file(path, profile_lease=profile_lease)
            row = validate_snapshot_import_context(
                relative_path=f"imports/import_contexts/{path.name}", raw_bytes=raw,
                read_snapshot=read_snapshot,
            )
            rows.append(row)
            markers[path] = marker
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise SnapshotImportError("SNAPSHOT_IMPORT_CONTEXT_INVALID", "context path is unsafe") from exc
    return rows, markers


def _snapshot_store_v8_scan_revisions(
    import_dir: Path, *, profile_lease: ProfileLease | None,
    revision_facts_out: dict[str, dict[str, object]] | None = None,
    revision_memo: _VerifiedRevisionMemo | None = None,
) -> tuple[
    dict[str, tuple[str, str, str | None]],
    dict[Path, tuple[int, int, int, int, int, int]],
]:
    revisions: dict[str, tuple[str, str, str | None]] = {}
    markers: dict[Path, tuple[int, int, int, int, int, int]] = {}
    try:
        directory = assert_owned_directory(import_dir, allow_missing=True)
        if directory is None:
            return revisions, markers
        if profile_lease is not None:
            try:
                profile_lease.assert_store_path(import_dir)
            except ProfileLeaseError as exc:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_INVALID",
                    "snapshot import directory is linked or unsafe",
                ) from exc
        for path in sorted(import_dir.glob("*.json"), key=lambda item: item.name):
            if profile_lease is not None:
                try:
                    profile_lease.assert_store_path(path)
                except ProfileLeaseError as exc:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_INVALID",
                        "snapshot import path is linked or unsafe",
                    ) from exc
            if re.fullmatch(r"[0-9a-f]{64}\.json", path.name) is None:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_INVALID",
                    "snapshot store contains a non-canonical JSON path",
                )
            raw, marker = _snapshot_store_v8_read_file(path, profile_lease=profile_lease)
            markers[path] = marker
            content_hash = hashlib.sha256(raw).hexdigest()
            if content_hash != path.stem:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_CONFLICT",
                    "stored content does not match its hash path",
                )
            cached = revision_memo.get(path) if revision_memo is not None else None
            if cached is None or cached[0] != content_hash:
                try:
                    parsed = SnapshotStore._parse_snapshot(
                        None,
                        raw,
                        knowledge_cutoff=_stored_snapshot_validation_cutoff(raw),
                        selected_path=None,
                        synthetic=False,
                        source_origin=None,
                        stored_path=path,
                    )
                except SnapshotImportError as exc:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_INVALID",
                        "stored import no longer passes snapshot validation",
                    ) from exc
                cached = (content_hash, parsed.revision_id, parsed.snapshot_id, parsed.supersedes)
                if revision_memo is not None:
                    revision_memo[path] = cached
            # Parser inputs are fixed here and the validation cutoff comes from
            # the verified bytes. Rebuild the revision graph on every scan.
            _, revision_id, snapshot_id, supersedes = cached
            if revision_id in revisions:
                raise SnapshotImportError(
                    "REVISION_CONFLICT",
                    f"revision_id {revision_id} has multiple stored contents",
                )
            revisions[revision_id] = (content_hash, snapshot_id, supersedes)
            if revision_facts_out is not None:
                cutoff_kind, stored_cutoff = _snapshot_store_v8_raw_cutoff_fact(raw)
                revision_facts_out[revision_id] = {
                    "content_sha256": content_hash,
                    "cutoff_kind": cutoff_kind,
                    "knowledge_cutoff": stored_cutoff,
                    "raw_size": len(raw),
                    "revision_id": revision_id,
                    "snapshot_id": snapshot_id,
                    "supersedes": supersedes,
                }
        for revision, (_, snapshot_id, supersedes) in revisions.items():
            if supersedes is None:
                continue
            parent = revisions.get(supersedes)
            if parent is None or parent[1] != snapshot_id:
                raise SnapshotImportError(
                    "IMMUTABLE_STORE_INVALID",
                    f"revision_id {revision} has a missing or cross-history predecessor",
                )
        for revision in revisions:
            seen: set[str] = set()
            current: str | None = revision
            while current is not None:
                if current in seen:
                    raise SnapshotImportError(
                        "IMMUTABLE_STORE_INVALID",
                        "stored revision chain contains a cycle",
                    )
                seen.add(current)
                current = revisions[current][2]
    except SnapshotImportError:
        raise
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_UNVERIFIED",
            "SnapshotStore imports directory could not be inspected safely",
        ) from exc
    return revisions, markers


def _snapshot_store_v8_disclosure_objects(
    import_dir: Path, *, profile_lease: ProfileLease | None,
) -> tuple[
    list[dict[str, object]],
    dict[Path, tuple[int, int, int, int, int, int]],
    dict[str, object] | None,
]:
    disclosure_root = import_dir / "disclosures"
    try:
        root_state = assert_owned_directory(disclosure_root, allow_missing=True)
        if root_state is None:
            return [], {}, None
        if profile_lease is not None:
            profile_lease.assert_store_path(disclosure_root)
        namespace_paths = sorted(disclosure_root.iterdir(), key=lambda item: item.name)
        if any(item.name not in {"artifacts", "receipts"} for item in namespace_paths):
            raise SnapshotImportError(
                "DISCLOSURE_OBJECT_PATH_INVALID",
                "SnapshotStore disclosure namespace contains an unknown directory",
            )
        raw_by_relative: dict[str, bytes] = {}
        markers: dict[Path, tuple[int, int, int, int, int, int]] = {}
        rows: list[dict[str, object]] = []
        for namespace_path in namespace_paths:
            assert_owned_directory(namespace_path)
            if profile_lease is not None:
                profile_lease.assert_store_path(namespace_path)
            for path in sorted(namespace_path.iterdir(), key=lambda item: item.name):
                relative = f"imports/disclosures/{namespace_path.name}/{path.name}"
                raw, marker = _snapshot_store_v8_read_file(path, profile_lease=profile_lease)
                markers[path] = marker
                raw_by_relative[relative] = raw
                rows.append({
                    "relative_path": relative,
                    "artifact_bytes": len(raw),
                    "artifact_sha256": hashlib.sha256(raw).hexdigest(),
                })
        if not rows:
            return [], markers, None
        from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive

        relatives = tuple(sorted(raw_by_relative))
        inspected = SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
            relative_paths=relatives,
            declared_lengths={relative: len(raw_by_relative[relative]) for relative in relatives},
            read_relative=lambda relative: raw_by_relative.get(relative),
        )
        if (
            type(inspected) is not dict
            or inspected.get("validator_id") != "SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy/1"
            or inspected.get("result") != "PASS"
            or type(inspected.get("facts")) is not dict
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_DISCLOSURE_UNVERIFIED",
                "SnapshotStore disclosure objects do not pass their original archive verifier",
            )
        rows.sort(key=lambda item: str(item["relative_path"]))
        return rows, markers, inspected["facts"]
    except SnapshotImportError:
        raise
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_DISCLOSURE_UNVERIFIED",
            "SnapshotStore disclosure objects could not be inspected safely",
        ) from exc


def _snapshot_store_v8_database_state(
    path: Path,
) -> tuple[dict[str, object], tuple[int, int, int, int, int, int]]:
    try:
        assert_sqlite_owned_paths(path, allow_missing=False)
        _snapshot_store_v8_require_no_sidecars(path)
        before = assert_regular_owned_file(path)
        assert before is not None
        uri = path.resolve(strict=True).as_uri() + "?mode=ro&immutable=1"
        db = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            quick_check = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
            if quick_check != [("ok",)]:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_INTEGRITY_INVALID",
                    "SnapshotStore SQLite quick_check did not return exactly ok",
                )
            verifier = verify_profile_backup_snapshot_store(db)
            if (
                type(verifier) is not dict
                or verifier.get("validator_id") != "SnapshotStore.readonly_lock_schema/1"
                or verifier.get("result") != "PASS"
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_SCHEMA_INVALID",
                    "SnapshotStore's existing schema verifier did not pass",
                )
            schema_rows = [tuple(row) for row in db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_schema ORDER BY type,name,tbl_name"
            )]
            if (
                len(schema_rows) != 1
                or schema_rows[0][0:3] != ("table", "store_lock", "store_lock")
                or type(schema_rows[0][3]) is not str
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_SCHEMA_INVALID",
                    "SnapshotStore has unexpected SQLite schema objects",
                )
            normalized_schema = "".join(schema_rows[0][3].casefold().split()).rstrip(";")
            expected_schema = "createtablestore_lock(singletonintegerprimarykeycheck(singleton=1))"
            columns = [tuple(row) for row in db.execute("PRAGMA table_info(store_lock)")]
            if (
                normalized_schema != expected_schema
                or columns != [(0, "singleton", "INTEGER", 0, None, 1)]
            ):
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_SCHEMA_INVALID",
                    "SnapshotStore lock schema is not the supported owner schema",
                )
            lock_rows = [tuple(row) for row in db.execute(
                "SELECT singleton FROM store_lock ORDER BY singleton"
            )]
            journal_mode_row = db.execute("PRAGMA journal_mode").fetchone()
            user_version_row = db.execute("PRAGMA user_version").fetchone()
            application_id_row = db.execute("PRAGMA application_id").fetchone()
            journal_mode = journal_mode_row[0].casefold() if journal_mode_row else None
            user_version = user_version_row[0] if user_version_row else None
            application_id = application_id_row[0] if application_id_row else None
            if lock_rows or journal_mode != "delete" or user_version != 0 or application_id != 0:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_STATE_UNSUPPORTED",
                    "SnapshotStore SQLite contains unsupported persistent state",
                )
            state: dict[str, object] = {
                "application_id": application_id,
                "integrity_check": [list(row) for row in quick_check],
                "journal_mode": journal_mode,
                "schema_objects": [{
                    "name": schema_rows[0][1],
                    "sql_normalized": normalized_schema,
                    "table_name": schema_rows[0][2],
                    "type": schema_rows[0][0],
                }],
                "store_lock_columns": [list(row) for row in columns],
                "store_lock_rows": [list(row) for row in lock_rows],
                "user_version": user_version,
            }
        finally:
            if db.in_transaction:
                db.rollback()
            db.close()
        after = assert_regular_owned_file(path)
        if (
            after is None
            or _snapshot_store_v8_marker(after) != _snapshot_store_v8_marker(before)
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
                "SnapshotStore SQLite changed during semantic verification",
            )
        _snapshot_store_v8_require_no_sidecars(path)
        return state, _snapshot_store_v8_marker(after)
    except SnapshotImportError:
        raise
    except (OSError, sqlite3.Error, PathGuardError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_DATABASE_UNVERIFIED",
            "SnapshotStore SQLite could not be verified read-only",
        ) from exc


def _snapshot_store_v8_thaw_owner_successor_json(value: object) -> object:
    if isinstance(value, Mapping):
        result: dict[str, object] = {}
        for key, item in value.items():
            if type(key) is not str:
                raise SnapshotImportError(
                    "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_ROW_INVALID",
                    "owner checkpoint contains a non-text JSON key",
                )
            result[key] = _snapshot_store_v8_thaw_owner_successor_json(item)
        return result
    if type(value) in {tuple, list}:
        return [_snapshot_store_v8_thaw_owner_successor_json(item) for item in value]
    if value is None or type(value) in {str, int, bool, float}:
        return value
    raise SnapshotImportError(
        "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_ROW_INVALID",
        "owner checkpoint contains a non-JSON value",
    )


def _snapshot_store_v8_owner_successor_facts(
    *,
    authority_verified_cut_evidence: object,
    authority_verified_owner_row: object,
    restore_target_grant: object,
    bundle_dir: str | Path,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object,
) -> _SnapshotStoreV8OwnerSuccessorFacts:
    try:
        from aq_next.persistence.profile_backup import (
            MANIFEST_SCHEMA_V8,
            ProfileBackupCutEvidence,
            ProfileBackupOwnerEvidence,
            ProfileBackupOwnerSuccessorCheckpointRow,
            ProfileBackupOwnerSuccessorRow,
            ProfileBackupRootIdentity,
        )
        from aq_next.persistence.profile_cut_authority import (
            ProfileCutReceipt,
            ProfileCutRevalidation,
            ProfileRestoreTargetGrant,
            _assert_profile_cut_revalidation_issued,
            _valid_grant_shape,
        )
    except Exception as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_SUCCESSOR_TYPES_UNAVAILABLE",
            "shared successor and Authority types are not importable",
        ) from exc

    if (
        type(authority_verified_cut_evidence) is not ProfileCutRevalidation
        or type(restore_target_grant) is not ProfileRestoreTargetGrant
        or type(target_profile_lease) is not ProfileLease
        or type(authority_verified_owner_row) is not ProfileBackupOwnerEvidence
    ):
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_CONTEXT_INVALID",
            "SnapshotStore successor context has an unexpected exact type",
        )
    try:
        revalidation = _assert_profile_cut_revalidation_issued(
            authority_verified_cut_evidence,
        )
        if revalidation is not authority_verified_cut_evidence:
            raise ValueError("Authority returned a different revalidation object")
        if (
            not _valid_grant_shape(restore_target_grant)
            or type(revalidation.receipt) is not ProfileCutReceipt
            or type(revalidation.source_evidence) is not ProfileBackupCutEvidence
        ):
            raise ValueError("Authority evidence or restore grant is malformed")
        evidence = revalidation.source_evidence
        receipt = revalidation.receipt
        if (
            evidence.manifest_schema != MANIFEST_SCHEMA_V8
            or receipt.manifest_schema != evidence.manifest_schema
            or evidence.manifest_sha256 != receipt.manifest_sha256
            or evidence.inventory_sha256 != receipt.inventory_sha256
            or evidence.profile_id != receipt.profile_id
            or evidence.account_id != receipt.account_id
            or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
            or evidence.lease_cut_generation != receipt.lease_cut_generation
            or evidence.owner_evidence_sha256 != receipt.owner_evidence_sha256
            or type(evidence.source_root_identity) is not ProfileBackupRootIdentity
            or type(evidence.owners) is not tuple
            or type(authority_verified_owner_row.owned_paths) is not tuple
            or authority_verified_owner_row.owner_id != _SNAPSHOT_STORE_V8_OWNER_ID
            or authority_verified_owner_row.validation_result != "PASS"
            or any(type(row) is not ProfileBackupOwnerEvidence for row in evidence.owners)
        ):
            raise ValueError("Source cut evidence is not the expected V8 owner evidence")
        owner_matches = tuple(
            row for row in evidence.owners
            if row.owner_id == _SNAPSHOT_STORE_V8_OWNER_ID
        )
        if len(owner_matches) != 1 or owner_matches[0] is not authority_verified_owner_row:
            raise ValueError("the supplied source row is not the exact signed SnapshotStore row")

        source_root_identity = _snapshot_store_v8_validate_root_identity(
            asdict(evidence.source_root_identity),
        )
        if (
            source_root_identity["profile_binding_sha256"]
            != evidence.profile_binding_sha256
            or source_root_identity["volume_id"] != receipt.source_volume_id
            or source_root_identity["file_id"] != receipt.source_file_id
        ):
            raise ValueError("source root identity does not match the signed cut")
        cut_receipt_sha256 = hashlib.sha256(
            _snapshot_store_v8_canonical_bytes(asdict(receipt))
        ).hexdigest()
        grant = restore_target_grant
        if (
            grant.scope != receipt.scope
            or grant.authority_id != receipt.authority_id
            or grant.key_id != receipt.key_id
            or grant.cut_id != receipt.cut_id
            or grant.cut_receipt_sha256 != cut_receipt_sha256
            or grant.cut_generation != receipt.cut_generation
            or grant.source_manifest_sha256 != evidence.manifest_sha256
            or grant.profile_id != evidence.profile_id
            or grant.account_id != evidence.account_id
            or grant.source_profile_binding != evidence.profile_binding_sha256
            or type(grant.marker_sha256) is not str
            or re.fullmatch(r"[0-9a-f]{64}", grant.marker_sha256) is None
        ):
            raise ValueError("restore target grant does not match the signed source cut")

        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        target_generation = getattr(target_snapshot_cut, "generation", None)
        if type(target_generation) is not int or target_generation < 1:
            raise ValueError("target snapshot cut has no positive generation")
        target_root_identity_dict = _snapshot_store_v8_live_root_identity(
            target_profile_lease,
        )
        if (
            target_root_identity_dict["profile_binding_sha256"]
            != grant.target_profile_binding
            or target_root_identity_dict["volume_id"] != str(grant.staging_root_device)
            or target_root_identity_dict["file_id"] != str(grant.staging_root_file_id)
        ):
            raise ValueError("target grant does not match the exact leased target root")
        target_root_identity = ProfileBackupRootIdentity(
            **target_root_identity_dict,
        )

        source_bundle = Path(bundle_dir).expanduser().absolute()
        source_owner_path = source_bundle / _SNAPSHOT_STORE_V8_OWNER_PATH
        if source_owner_path.relative_to(source_bundle).as_posix() != _SNAPSHOT_STORE_V8_OWNER_PATH:
            raise ValueError("source SnapshotStore path is outside the supplied bundle")
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        source_v8_row, source_projection = _snapshot_store_v8_owner_state(
            owner_path=source_owner_path,
            expected_account_id=evidence.account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=evidence.lease_cut_generation,
            profile_lease=None,
            include_successor_projection=True,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        if (
            set(source_v8_row) != {
                "owner_id", "schema_id", "schema_version", "owned_paths",
                "disposition", "head_sha256", "validation_result",
            }
            or authority_verified_owner_row.schema_id != source_v8_row["schema_id"]
            or authority_verified_owner_row.schema_version != source_v8_row["schema_version"]
            or tuple(authority_verified_owner_row.owned_paths)
            != tuple(source_v8_row["owned_paths"])
            or authority_verified_owner_row.disposition != source_v8_row["disposition"]
            or authority_verified_owner_row.head_sha256 != source_v8_row["head_sha256"]
            or source_v8_row["validation_result"] != "PASS"
        ):
            raise ValueError("cold SnapshotStore row differs from its signed V8 source row")

        target_store = SnapshotStore(
            Path(target_profile_lease.profile_root).absolute() / "imports",
            profile_lease=target_profile_lease,
        )
        target_v8_row, target_projection, captured_target_root_identity = (
            target_store._capture_profile_backup_v8_owner_successor_state(
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                expected_account_id=evidence.account_id,
            )
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        if (
            captured_target_root_identity != target_root_identity_dict
            or _snapshot_store_v8_live_root_identity(target_profile_lease)
            != target_root_identity_dict
            or set(target_v8_row) != {
                "owner_id", "schema_id", "schema_version", "owned_paths",
                "disposition", "head_sha256", "validation_result",
            }
            or target_v8_row["owner_id"] != _SNAPSHOT_STORE_V8_OWNER_ID
            or target_v8_row["schema_id"] != _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID
            or target_v8_row["schema_version"] != _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION
            or target_v8_row["validation_result"] != "PASS"
        ):
            raise ValueError("target SnapshotStore wrapper facts changed during verification")
        if (
            type(source_projection) is not dict
            or type(target_projection) is not dict
            or source_projection.get("owner_id") != _SNAPSHOT_STORE_V8_OWNER_ID
            or target_projection.get("owner_id") != _SNAPSHOT_STORE_V8_OWNER_ID
            or source_projection.get("account_id") != evidence.account_id
            or target_projection.get("account_id") != evidence.account_id
        ):
            raise ValueError("SnapshotStore semantic projection is incomplete")
        source_bytes = _snapshot_store_v8_canonical_bytes(source_projection)
        target_bytes = _snapshot_store_v8_canonical_bytes(target_projection)
        if source_bytes != target_bytes:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_MISMATCH",
                "source and target SnapshotStore semantics are not equal",
            )
        source_disposition = source_projection.get("disposition")
        target_disposition = target_projection.get("disposition")
        source_absence_kind = source_projection.get("absence_kind")
        target_absence_kind = target_projection.get("absence_kind")
        if (
            source_disposition not in {"INITIALIZED", "NOT_INITIALIZED"}
            or target_disposition != source_disposition
            or source_absence_kind != target_absence_kind
            or (
                source_disposition == "NOT_INITIALIZED"
                and source_absence_kind != "FILE_ABSENT"
            )
            or (
                source_disposition == "INITIALIZED"
                and (source_absence_kind is not None or target_absence_kind is not None)
            )
        ):
            raise ValueError("SnapshotStore disposition or absence kind is unsupported")

        source_semantic_sha256 = hashlib.sha256(source_bytes).hexdigest()
        target_semantic_sha256 = hashlib.sha256(target_bytes).hexdigest()
        for digest in (
            authority_verified_owner_row.head_sha256,
            target_v8_row["head_sha256"],
            source_semantic_sha256,
            target_semantic_sha256,
        ):
            if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
                raise ValueError("SnapshotStore proof contains an invalid digest")
        grant_sha256 = hashlib.sha256(
            _snapshot_store_v8_canonical_bytes(asdict(grant))
        ).hexdigest()
        checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
            schema_id=_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_CHECKPOINT_ROW_SCHEMA,
            policy_id=_SNAPSHOT_STORE_V8_OWNER_SUCCESSOR_POLICY,
            owner_id=_SNAPSHOT_STORE_V8_OWNER_ID,
            source_disposition=source_disposition,
            source_absence_kind=source_absence_kind,
            target_disposition=target_disposition,
            target_absence_kind=target_absence_kind,
            source_semantic_payload=source_projection,
            target_semantic_payload=target_projection,
            source_semantic_sha256=source_semantic_sha256,
            target_semantic_sha256=target_semantic_sha256,
            comparison_kind="SEMANTIC_EQUAL",
            source_owner_head_sha256=authority_verified_owner_row.head_sha256,
            target_owner_head_sha256=target_semantic_sha256,
            path_rebindings=(),
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return _SnapshotStoreV8OwnerSuccessorFacts(
            checkpoint_row=checkpoint_row,
            checkpoint_row_type=ProfileBackupOwnerSuccessorCheckpointRow,
            owner_successor_row_type=ProfileBackupOwnerSuccessorRow,
            profile_backup_root_identity_type=ProfileBackupRootIdentity,
            source_semantic_payload=source_projection,
            target_semantic_payload=target_projection,
            source_semantic_sha256=source_semantic_sha256,
            target_semantic_sha256=target_semantic_sha256,
            source_disposition=source_disposition,
            source_absence_kind=source_absence_kind,
            target_disposition=target_disposition,
            target_absence_kind=target_absence_kind,
            source_owner_head_sha256=authority_verified_owner_row.head_sha256,
            target_owner_head_sha256=target_semantic_sha256,
            target_root_identity=target_root_identity,
            target_profile_id=evidence.profile_id,
            target_account_id=evidence.account_id,
            target_profile_binding=grant.target_profile_binding,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=cut_receipt_sha256,
            source_manifest_sha256=evidence.manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=grant_sha256,
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=target_generation,
            current_target_proof_head=target_v8_row["head_sha256"],
        )
    except SnapshotImportError:
        raise
    except ProfileLeaseError as exc:
        raise SnapshotImportError(
            exc.code,
            "SnapshotStore's exact target lease or cut is invalid",
        ) from exc
    except Exception as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_CONTEXT_INVALID",
            "SnapshotStore source and target successor facts could not be verified",
        ) from exc


def _snapshot_store_v8_owner_row(
    *,
    owner_path: Path,
    expected_account_id: str,
    source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
    profile_lease: ProfileLease | None,
) -> dict[str, object]:
    return _snapshot_store_v8_owner_state(
        owner_path=owner_path,
        expected_account_id=expected_account_id,
        source_root_identity=source_root_identity,
        profile_lease_generation=profile_lease_generation,
        profile_lease=profile_lease,
        include_successor_projection=False,
    )[0]


def _snapshot_store_v8_owner_semantic_projection(
    *,
    owner_path: Path,
    expected_account_id: str,
    source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
    profile_lease: ProfileLease | None,
) -> dict[str, object]:
    return _snapshot_store_v8_owner_state(
        owner_path=owner_path,
        expected_account_id=expected_account_id,
        source_root_identity=source_root_identity,
        profile_lease_generation=profile_lease_generation,
        profile_lease=profile_lease,
        include_successor_projection=True,
    )[1]


def _snapshot_store_v8_owner_state(
    *,
    owner_path: Path,
    expected_account_id: str,
    source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
    profile_lease: ProfileLease | None,
    include_successor_projection: bool,
) -> tuple[dict[str, object], dict[str, object]]:
    account_id = _snapshot_store_v8_validate_account_id(expected_account_id)
    root_identity = _snapshot_store_v8_validate_root_identity(source_root_identity)
    if type(profile_lease_generation) is not int or profile_lease_generation < 1:
        raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_GENERATION_INVALID")
    try:
        import_dir = owner_path.parent
        import_dir_state = assert_owned_directory(import_dir, allow_missing=True)
        if profile_lease is not None:
            profile_lease.assert_store_path(import_dir)
        database_state = assert_sqlite_owned_paths(owner_path, allow_missing=True)
    except (OSError, PathGuardError, ProfileLeaseError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
            "SnapshotStore owner path is unsafe",
        ) from exc
    initial_sidecars = _snapshot_store_v8_sidecars(owner_path)
    revision_facts: dict[str, dict[str, object]] = {}
    revisions, revision_markers = _snapshot_store_v8_scan_revisions(
        import_dir, profile_lease=profile_lease,
        revision_facts_out=revision_facts if include_successor_projection else None,
    )
    disclosure_rows, disclosure_markers, disclosure_facts = _snapshot_store_v8_disclosure_objects(
        import_dir, profile_lease=profile_lease,
    )
    context_rows, context_markers = _snapshot_store_import_contexts(import_dir, profile_lease=profile_lease)
    try:
        stale_temporaries = tuple(import_dir.glob(".snapshot-pending-*.tmp"))
    except OSError as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID",
            "SnapshotStore temporary paths could not be inspected",
        ) from exc
    if stale_temporaries:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_STATE_UNSUPPORTED",
            "SnapshotStore has an unpublished temporary object",
        )
    import_marker = (
        None if import_dir_state is None else _snapshot_store_v8_marker(import_dir_state)
    )
    if database_state is None:
        if (
            any(value is not None for value in initial_sidecars.values())
            or revisions or disclosure_rows or context_rows
        ):
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_STATE_UNVERIFIED",
                "SnapshotStore data exists without its registered SQLite owner file",
            )
        try:
            if assert_regular_owned_file(owner_path, allow_missing=True) is not None:
                raise ValueError("owner file appeared during absence verification")
            if any(value is not None for value in _snapshot_store_v8_sidecars(owner_path).values()):
                raise ValueError("SQLite sidecar appeared during absence verification")
            current_dir = assert_owned_directory(import_dir, allow_missing=True)
            current_marker = None if current_dir is None else _snapshot_store_v8_marker(current_dir)
            if current_marker != import_marker:
                raise ValueError("imports directory changed during absence verification")
        except (OSError, PathGuardError, ValueError) as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_STATE_UNVERIFIED",
                "SnapshotStore absence changed during verification",
            ) from exc
        absence_record = {
            "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
            "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": _SNAPSHOT_STORE_V8_OWNER_PATH,
            "account_id": account_id,
            "source_root_identity": root_identity,
            "profile_lease_generation": profile_lease_generation,
        }
        owner_row = {
            "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
            "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
            "schema_version": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": hashlib.sha256(
                _snapshot_store_v8_canonical_bytes(absence_record)
            ).hexdigest(),
            "validation_result": "PASS",
        }
        semantic_projection = (
            {
                "account_id": account_id,
                "absence_kind": "FILE_ABSENT",
                "disposition": "NOT_INITIALIZED",
                "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
                "owned_path": _SNAPSHOT_STORE_V8_OWNER_PATH,
                "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
                "schema_version": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION,
            }
            if include_successor_projection else {}
        )
        return owner_row, semantic_projection
    if any(value is not None for value in initial_sidecars.values()):
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_SIDECAR_UNVERIFIED",
            "SnapshotStore has a SQLite sidecar at the profile cut",
        )
    sqlite_state, database_marker = _snapshot_store_v8_database_state(owner_path)
    if _snapshot_store_v8_marker(database_state) != database_marker:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
            "SnapshotStore SQLite changed before semantic verification",
        )
    if not revisions and not disclosure_rows:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_EMPTY",
            "an empty SnapshotStore database does not prove an initialized owner",
        )
    snapshot_rows = [
        {
            "content_sha256": content_hash,
            "revision_id": revision_id,
            "snapshot_id": snapshot_id,
            "supersedes": supersedes,
        }
        for revision_id, (content_hash, snapshot_id, supersedes) in sorted(revisions.items())
    ]
    owned_paths = sorted([
        _SNAPSHOT_STORE_V8_OWNER_PATH,
        *(f"imports/{path.name}" for path in revision_markers),
        *(str(row["relative_path"]) for row in disclosure_rows),
        *(str(row["relative_path"]) for row in context_rows),
    ])
    if len(owned_paths) != len(set(owned_paths)):
        raise SnapshotImportError("PROFILE_BACKUP_SNAPSHOT_STORE_PATH_INVALID")
    semantic_record = {
        "account_id": account_id,
        "disclosure_archive_facts": disclosure_facts,
        "disclosure_objects": disclosure_rows,
        "disposition": "INITIALIZED",
        "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
        "owned_paths": owned_paths,
        "profile_lease_generation": profile_lease_generation,
        "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
        "schema_version": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION,
        "snapshot_revisions": snapshot_rows,
        "source_root_identity": root_identity,
        "sqlite_state": sqlite_state,
    }
    if context_rows:
        semantic_record["import_contexts"] = context_rows
    for path, marker in {**revision_markers, **disclosure_markers, **context_markers}.items():
        try:
            if profile_lease is not None:
                profile_lease.assert_store_path(path)
            current = assert_regular_owned_file(path)
            if current is None or _snapshot_store_v8_marker(current) != marker:
                raise ValueError("SnapshotStore object changed after reading")
        except (OSError, PathGuardError, ProfileLeaseError, ValueError) as exc:
            raise SnapshotImportError(
                "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
                "SnapshotStore object changed during semantic verification",
            ) from exc
    try:
        current_dir = assert_owned_directory(import_dir, allow_missing=False)
        if current_dir is None or _snapshot_store_v8_marker(current_dir) != import_marker:
            raise ValueError("SnapshotStore imports directory changed during verification")
        current_db = assert_regular_owned_file(owner_path)
        if current_db is None or _snapshot_store_v8_marker(current_db) != database_marker:
            raise ValueError("SnapshotStore database changed during verification")
        _snapshot_store_v8_require_no_sidecars(owner_path)
    except (OSError, PathGuardError, ValueError) as exc:
        raise SnapshotImportError(
            "PROFILE_BACKUP_SNAPSHOT_STORE_OBJECT_CHANGED",
            "SnapshotStore state changed during semantic verification",
        ) from exc
    owner_row = {
        "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
        "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
        "schema_version": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION,
        "owned_paths": owned_paths,
        "disposition": "INITIALIZED",
        "head_sha256": hashlib.sha256(
            _snapshot_store_v8_canonical_bytes(semantic_record)
        ).hexdigest(),
        "validation_result": "PASS",
    }
    semantic_projection = (
        {
            "account_id": account_id,
            "disclosure_archive_facts": disclosure_facts,
            "disclosure_objects": disclosure_rows,
            "disposition": "INITIALIZED",
            "owner_id": _SNAPSHOT_STORE_V8_OWNER_ID,
            "owned_paths": owned_paths,
            "schema_id": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_ID,
            "schema_version": _SNAPSHOT_STORE_V8_OWNER_SCHEMA_VERSION,
            "snapshot_objects": [
                revision_facts[revision_id] for revision_id in sorted(revision_facts)
            ],
            "sqlite_state": sqlite_state,
        }
        if include_successor_projection else {}
    )
    if include_successor_projection and context_rows:
        semantic_projection["import_contexts"] = context_rows
    return owner_row, semantic_projection


def verify_profile_backup_snapshot_store(db: sqlite3.Connection) -> dict[str, Any]:
    """Validate the original import-store lock schema without running its writer transaction."""
    tables = {
        row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    }
    if "store_lock" not in tables:
        return {
            "validator_id": "SnapshotStore.readonly_lock_schema/1",
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_SNAPSHOT_STORE_UNINITIALIZED",
            "facts": {"table_names": sorted(tables)},
        }
    schema = db.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name='store_lock'"
    ).fetchone()
    columns = [tuple(row) for row in db.execute("PRAGMA table_info(store_lock)")]
    normalized_schema = "".join((schema[0] if schema else "").casefold().split()).rstrip(";")
    if (
        tables != {"store_lock"}
        or columns != [(0, "singleton", "INTEGER", 0, None, 1)]
        or normalized_schema != "createtablestore_lock(singletonintegerprimarykeycheck(singleton=1))"
    ):
        raise ValueError("PROFILE_BACKUP_SNAPSHOT_STORE_SCHEMA_INVALID")
    return {
        "validator_id": "SnapshotStore.readonly_lock_schema/1",
        "result": "PASS",
        "facts": {"table_names": sorted(tables)},
    }


__all__ = [
    "CalendarDay", "EquityEvent", "EventResponse", "EventResponseStatus",
    "FinancialFetchStatus", "FinancialReport", "InstrumentRecord", "PriceBar", "PriceBasis",
    "HISTORICAL_LINEAGE_SCHEMA_ID", "HistoricalSnapshotLineageRecord",
    "PROJECT_IMPORT_DIR", "SCHEMA_VERSION", "SCHEMA_VERSION_V2", "Snapshot",
    "SnapshotImportError", "SnapshotSource", "SnapshotStatus", "SnapshotStore", "SourceOrigin",
    "ValidationIssue",
]
