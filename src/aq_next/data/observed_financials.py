"""Bounded, point-in-time-safe observed A-share financial research input.

This adapter reads Eastmoney's public F10 main-financial-data endpoint.  The
endpoint is a public aggregator, not an exchange execution source and not a
historical revision archive.  A row therefore becomes usable only after this
process has actually observed that exact row revision.  A current response is
never backdated to its announcement date for a historical knowledge cutoff.

The upstream ``NOTICE_DATE`` values currently have day precision (their time
component is midnight).  Midnight is not treated as a real publication time:
day-only values are conservatively represented as the final microsecond of the
Shanghai calendar day.  This can delay same-day use, but cannot create an
invented intraday publication time.
"""

from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import multiprocessing as _multiprocessing
import re
import struct
import time as _time
from typing import TYPE_CHECKING, Any, Callable, ContextManager, Mapping, Protocol

if TYPE_CHECKING:
    from aq_next.data.snapshot_source_evidence import SourceResponseCapture


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
PROVIDER_ID = "eastmoney-f10-main-financials@public-v1"
SOURCE_NAME = "EASTMONEY_F10_PUBLIC_AGGREGATOR"
ENDPOINT = "https://datacenter.eastmoney.com/securities/api/data/get"
PUBLISHED_DAY_PRECISION = "DAY_CONSERVATIVE_END_OF_DAY"
POINT_IN_TIME_POLICY = "FIRST_OBSERVED_ROW_REVISION"

MAX_SYMBOLS = 8
MAX_ROWS_PER_RESPONSE = 16
MAX_REPORTS_PER_SYMBOL = 4
MAX_RESPONSE_BYTES = 1_048_576
CONNECT_TIMEOUT_SECONDS = 3.05
READ_TIMEOUT_SECONDS = 8.0
MAX_OBSERVATIONS_PER_SYMBOL = 16
ROUND_DEADLINE_SECONDS = 12
MAX_JSON_DEPTH = 64
MAX_JSON_NODES = 10_000
MAX_JSON_OBJECT_FIELDS = 256
MAX_JSON_STRING_LENGTH = 8_192
MAX_HTTP_HEADER_BYTES = 65_536
MAX_WORKER_MESSAGE_BYTES = MAX_RESPONSE_BYTES + MAX_HTTP_HEADER_BYTES + 4
WORKER_TERMINATE_GRACE_SECONDS = 0.2
WORKER_KILL_GRACE_SECONDS = 0.2
PROVENANCE_SCHEMA = "AQN-FINANCIAL-PROVENANCE/2"
FETCH_STATUS_SCHEMA = "AQN-FINANCIAL-FETCH-STATUS/1"
SOURCE_RESPONSE_CONTRACT = "AQN-EASTMONEY-F10-FINANCIAL-RESPONSE/1"
SOURCE_RESPONSE_CLOCK_BASIS = "PROVIDER_CLOCK_OBSERVATION"

_SYMBOL = re.compile(r"^(?P<code>[0-9]{6})\.(?P<exchange>SH|SZ)$")
_DATEISH = re.compile(
    r"^(?P<day>[0-9]{4}-[0-9]{2}-[0-9]{2})"
    r"(?:(?:[ T])00:00:00(?:\.0{1,6})?)?$"
)

_METRICS = {
    "revenue": "TOTALOPERATEREVE",
    "net_profit": "PARENTNETPROFIT",
    "basic_eps": "EPSJB",
    "weighted_roe_pct": "ROEJQ",
    "gross_margin_pct": "XSMLL",
    "net_margin_pct": "XSJLL",
    "debt_to_assets_pct": "ZCFZL",
    "operating_cash_per_share": "MGJYXJJE",
}
_FIELD_SOURCE_META = {
    "revenue": ("TOTALOPERATEREVE", "CNY", "IDENTITY"),
    "net_profit": ("PARENTNETPROFIT", "CNY", "IDENTITY"),
    "basic_eps": ("EPSJB", "CNY_PER_SHARE", "IDENTITY"),
    "weighted_roe_pct": ("ROEJQ", "PERCENT", "IDENTITY"),
    "gross_margin_pct": ("XSMLL", "PERCENT", "IDENTITY"),
    "net_margin_pct": ("XSJLL", "PERCENT", "IDENTITY"),
    "debt_to_assets_pct": ("ZCFZL", "PERCENT", "IDENTITY"),
    "operating_cash_per_share": ("MGJYXJJE", "CNY_PER_SHARE", "IDENTITY"),
}


class FinancialDataError(RuntimeError):
    """Stable fail-closed classification for one upstream operation."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


@dataclass(frozen=True)
class FinancialHttpResponse:
    status_code: int
    headers: Mapping[str, str]
    body: bytes
    final_url: str = ENDPOINT


class FinancialTransport(Protocol):
    def __call__(
        self, url: str, params: Mapping[str, str], *, deadline_monotonic: float
    ) -> FinancialHttpResponse: ...


@dataclass(frozen=True)
class FinancialIssue:
    code: str
    symbol: str
    detail: str = ""


@dataclass(frozen=True)
class FinancialRecord:
    instrument_id: str
    period_end: date
    published_at: datetime
    available_at: datetime
    fields: tuple[tuple[str, str], ...]

    def as_snapshot_record(self) -> dict[str, Any]:
        """Return an ``AQN-MARKET-SNAPSHOT/0.1`` financial row."""
        return {
            "instrument_id": self.instrument_id,
            "period_end": self.period_end.isoformat(),
            "published_at": self.published_at.isoformat(),
            "available_at": self.available_at.isoformat(),
            "fields": dict(self.fields),
        }


@dataclass(frozen=True)
class FinancialFieldSource:
    canonical_field: str
    upstream_field: str
    unit: str
    conversion: str = "IDENTITY"

    def as_dict(self) -> dict[str, str]:
        return {
            "upstream_field": self.upstream_field,
            "unit": self.unit,
            "conversion": self.conversion,
        }


@dataclass(frozen=True)
class FinancialProvenance:
    instrument_id: str
    period_end: date
    provider_id: str
    source: str
    raw_sha256: str
    row_sha256: str
    published_precision: str
    first_observed_at: datetime
    observed_at: datetime
    upstream_update_at: datetime
    field_sources: tuple[FinancialFieldSource, ...]
    point_in_time_policy: str = POINT_IN_TIME_POLICY

    def as_dict(self) -> dict[str, Any]:
        return {
            "instrument_id": self.instrument_id,
            "period_end": self.period_end.isoformat(),
            "schema": PROVENANCE_SCHEMA,
            "provider_id": self.provider_id,
            "source": self.source,
            "endpoint": ENDPOINT,
            "raw_sha256": self.raw_sha256,
            "row_sha256": self.row_sha256,
            "published_precision": self.published_precision,
            "first_observed_at": self.first_observed_at.isoformat(),
            "observed_at": self.observed_at.isoformat(),
            "upstream_update_at": self.upstream_update_at.isoformat(),
            "point_in_time_policy": self.point_in_time_policy,
            "field_sources": {
                item.canonical_field: item.as_dict() for item in self.field_sources
            },
            "research_input_only": True,
            "paper_confirmation": False,
            "broker_capability": False,
            "live_capability": False,
        }


@dataclass(frozen=True)
class FinancialFetchStatus:
    symbol: str
    instrument_id: str
    cache_status: str
    last_success_at: datetime | None
    last_attempt_at: datetime | None
    failure_code: str | None
    cache_ttl_seconds: int
    observations_retained: int
    observations_pruned: int
    available_record_count: int
    max_response_bytes: int = MAX_RESPONSE_BYTES
    max_rows_per_response: int = MAX_ROWS_PER_RESPONSE
    max_reports_per_symbol: int = MAX_REPORTS_PER_SYMBOL
    max_observations_per_symbol: int = MAX_OBSERVATIONS_PER_SYMBOL
    round_deadline_seconds: int = ROUND_DEADLINE_SECONDS
    pit_history_scope: str = "PROCESS_MEMORY_ONLY"
    stale_fallback_policy: str = "FAIL_CLOSED"

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema": FETCH_STATUS_SCHEMA,
            "symbol": self.symbol,
            "instrument_id": self.instrument_id,
            "cache_status": self.cache_status,
            "last_success_at": self.last_success_at.isoformat() if self.last_success_at else None,
            "last_attempt_at": self.last_attempt_at.isoformat() if self.last_attempt_at else None,
            "failure_code": self.failure_code,
            "cache_ttl_seconds": self.cache_ttl_seconds,
            "max_response_bytes": self.max_response_bytes,
            "max_rows_per_response": self.max_rows_per_response,
            "max_reports_per_symbol": self.max_reports_per_symbol,
            "max_observations_per_symbol": self.max_observations_per_symbol,
            "observations_retained": self.observations_retained,
            "observations_pruned": self.observations_pruned,
            "available_record_count": self.available_record_count,
            "round_deadline_seconds": self.round_deadline_seconds,
            "pit_history_scope": self.pit_history_scope,
            "stale_fallback_policy": self.stale_fallback_policy,
        }



@dataclass(frozen=True)
class ObservedFinancialBatch:
    records: tuple[FinancialRecord, ...]
    provenance: tuple[FinancialProvenance, ...]
    issues: tuple[FinancialIssue, ...]
    knowledge_cutoff: datetime
    latest_observed_at: datetime | None
    fetch_statuses: tuple[FinancialFetchStatus, ...]
    provider_id: str = PROVIDER_ID
    source_responses: tuple[SourceResponseCapture, ...] = ()

    @property
    def financials(self) -> tuple[dict[str, Any], ...]:
        return tuple(item.as_snapshot_record() for item in self.records)

    @property
    def provenance_records(self) -> tuple[dict[str, Any], ...]:
        return tuple(item.as_dict() for item in self.provenance)

    @property
    def fetch_status_records(self) -> tuple[dict[str, Any], ...]:
        return tuple(item.as_dict() for item in self.fetch_statuses)


@dataclass(frozen=True)
class _Candidate:
    symbol: str
    instrument_id: str
    period_end: date
    published_at: datetime
    update_at: datetime
    published_precision: str
    fields: tuple[tuple[str, str], ...]
    row_sha256: str


@dataclass(frozen=True)
class _ObservedCandidate:
    candidate: _Candidate
    first_observed_at: datetime


@dataclass(frozen=True)
class _Observation:
    observed_at: datetime
    raw_sha256: str
    candidates: tuple[_ObservedCandidate, ...]
    source_response: SourceResponseCapture


def _now(clock: Callable[[], datetime]) -> datetime:
    value = clock()
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise FinancialDataError("FINANCIAL_CLOCK_INVALID", "clock must return an aware datetime")
    return value.astimezone(SHANGHAI)


def _identity(symbol: str) -> tuple[str, str]:
    if not isinstance(symbol, str):
        raise FinancialDataError("FINANCIAL_SYMBOL_INVALID")
    normalized = symbol.strip().upper()
    match = _SYMBOL.fullmatch(normalized)
    if match is None:
        raise FinancialDataError("FINANCIAL_SYMBOL_INVALID", "use a six-digit code with .SH or .SZ")
    code = match.group("code")
    exchange = match.group("exchange")
    inferred_exchange = "SH" if code.startswith(("5", "6", "9")) else "SZ"
    if exchange != inferred_exchange:
        raise FinancialDataError(
            "FINANCIAL_SYMBOL_INVALID", "security suffix does not match its code prefix"
        )
    supported = (
        exchange == "SH" and code.startswith(("60", "68"))
    ) or (
        exchange == "SZ" and code.startswith(("00", "30"))
    )
    if not supported:
        raise FinancialDataError("FINANCIAL_SYMBOL_UNSUPPORTED")
    return normalized, f"CN.{exchange}.{code}"


def _cutoff(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise FinancialDataError("FINANCIAL_CUTOFF_INVALID")
    return value.astimezone(SHANGHAI)


def _source_date(value: Any, field: str) -> date:
    if not isinstance(value, str):
        raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field)
    match = _DATEISH.fullmatch(value.strip())
    if match is None:
        raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field)
    try:
        return date.fromisoformat(match.group("day"))
    except ValueError as exc:
        raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field) from exc


def _source_publication(value: Any, field: str) -> tuple[datetime, str]:
    """Parse a source time without turning a date into fictional midnight."""
    if not isinstance(value, str):
        raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field)
    text = value.strip()
    day_match = _DATEISH.fullmatch(text)
    if day_match is not None:
        try:
            day = date.fromisoformat(day_match.group("day"))
        except ValueError as exc:
            raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field) from exc
        return datetime.combine(day, time.max, tzinfo=SHANGHAI), PUBLISHED_DAY_PRECISION
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", field) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise FinancialDataError("FINANCIAL_TIMEZONE_REQUIRED", field)
    return parsed.astimezone(SHANGHAI), "SECOND"


def _decimal_text(value: Any, field: str) -> str:
    if isinstance(value, bool) or not isinstance(value, (str, int, Decimal, float)):
        raise FinancialDataError("FINANCIAL_VALUE_INVALID", field)
    text = str(value).strip()
    if len(text) > 128:
        raise FinancialDataError("FINANCIAL_NUMERIC_LIMIT", field)
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError) as exc:
        raise FinancialDataError("FINANCIAL_VALUE_INVALID", field) from exc
    if not parsed.is_finite():
        raise FinancialDataError("FINANCIAL_VALUE_INVALID", field)
    # Bound the *value* rather than its spelling, matching data/snapshots.py:646-653:
    # a free upstream float can carry binary artefacts (0.3400000000000000200).
    parts = parsed.normalize().as_tuple()
    if len(parts.digits) > 38 or not -18 <= parts.exponent <= 18 or parsed.adjusted() > 24:
        raise FinancialDataError("FINANCIAL_NUMERIC_LIMIT", field)
    return format(parsed, "f")


def _json_safe(value: Any) -> Any:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, Mapping):
        return {str(key): _json_safe(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_json_safe(item) for item in value]
    return value


def _row_hash(row: Mapping[str, Any]) -> str:
    canonical = json.dumps(
        _json_safe(row), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def _check_json_envelope(raw: bytes) -> None:
    """Reject excessive nesting before CPython's recursive decoder sees it."""
    depth = 0
    nodes = 0
    in_string = False
    escaped = False
    for byte in raw:
        if in_string:
            if escaped:
                escaped = False
            elif byte == 0x5C:
                escaped = True
            elif byte == 0x22:
                in_string = False
            continue
        if byte == 0x22:
            in_string = True
        elif byte in (0x7B, 0x5B):
            depth += 1
            nodes += 1
            if depth > MAX_JSON_DEPTH or nodes > MAX_JSON_NODES:
                raise FinancialDataError("FINANCIAL_JSON_COMPLEXITY")
        elif byte in (0x7D, 0x5D):
            depth -= 1
            if depth < 0:
                raise FinancialDataError("FINANCIAL_JSON_INVALID")
    if in_string or depth != 0:
        raise FinancialDataError("FINANCIAL_JSON_INVALID")


def _check_json_shape(root: Any) -> None:
    stack: list[tuple[Any, int]] = [(root, 1)]
    nodes = 0
    while stack:
        value, depth = stack.pop()
        nodes += 1
        if nodes > MAX_JSON_NODES or depth > MAX_JSON_DEPTH:
            raise FinancialDataError("FINANCIAL_JSON_COMPLEXITY")
        if isinstance(value, Mapping):
            if len(value) > MAX_JSON_OBJECT_FIELDS:
                raise FinancialDataError("FINANCIAL_JSON_COMPLEXITY")
            stack.extend((key, depth + 1) for key in value)
            stack.extend((item, depth + 1) for item in value.values())
        elif isinstance(value, list):
            if len(value) > MAX_JSON_NODES:
                raise FinancialDataError("FINANCIAL_JSON_COMPLEXITY")
            stack.extend((item, depth + 1) for item in value)
        elif isinstance(value, str) and len(value) > MAX_JSON_STRING_LENGTH:
            raise FinancialDataError("FINANCIAL_JSON_COMPLEXITY")


def _reject_sensitive_response_metadata(root: Any) -> None:
    """Do not retain credential-bearing bodies, including successful envelopes.

    The response itself stays exact; removing metadata would fabricate different
    source bytes. Headers, request parameters and final URLs are never captures.
    """
    sensitive = {
        "authorization", "proxyauthorization", "cookie", "setcookie", "password",
        "passwd", "pwd", "token", "accesstoken", "refreshtoken", "idtoken",
        "apikey", "secret", "secretkey", "clientsecret", "credentials",
        "accesskey", "accesskeyid", "accesskeysecret", "sessiontoken",
    }
    stack = [root]
    while stack:
        value = stack.pop()
        if isinstance(value, Mapping):
            for key, item in value.items():
                normalized = re.sub(r"[^a-z0-9]", "", str(key).lower())
                if normalized in sensitive:
                    raise FinancialDataError("FINANCIAL_SOURCE_SENSITIVE_METADATA")
                stack.append(item)
        elif isinstance(value, list):
            stack.extend(value)


def prepare_financial_worker_runtime() -> None:
    """Install multiprocessing's frozen-executable child dispatch hook."""
    _multiprocessing.freeze_support()


def _perform_financial_http_request(
    url: str, params: Mapping[str, str], timeout_seconds: float,
    *, authorization_channel: Any = None,
) -> FinancialHttpResponse:
    """Execute the whole HTTP transaction in the disposable worker."""
    try:
        from urllib3.util import Timeout

        from aq_next.data.market_transport import market_ca_bundle, market_session

        with market_session() as session:
            if authorization_channel is not None:
                # Only protocol bytes cross the process boundary. The live
                # owner/rights callback remains exclusively in the parent.
                authorization_channel.send_bytes(b"FINANCIAL_WIRE_READY/1")
                if not authorization_channel.poll(timeout_seconds):
                    raise FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
                if authorization_channel.recv_bytes(32) != b"FINANCIAL_WIRE_ALLOWED/1":
                    raise FinancialDataError("FINANCIAL_ATTEMPT_GUARD_REJECTED")
            response = session.get(
                url,
                params=dict(params),
                headers={
                    "User-Agent": "Mozilla/5.0 AstraQuant-Next/1",
                    "Accept": "application/json",
                },
                timeout=Timeout(
                    total=timeout_seconds,
                    connect=min(CONNECT_TIMEOUT_SECONDS, timeout_seconds),
                    read=min(READ_TIMEOUT_SECONDS, timeout_seconds),
                ),
                verify=market_ca_bundle(),
                allow_redirects=False,
                stream=True,
            )
            try:
                headers = {str(key): str(value) for key, value in response.headers.items()}
                header_bytes = sum(
                    len(key.encode("utf-8")) + len(value.encode("utf-8"))
                    for key, value in headers.items()
                )
                if header_bytes > MAX_HTTP_HEADER_BYTES:
                    raise FinancialDataError("FINANCIAL_HTTP_HEADERS_TOO_LARGE")
                length = response.headers.get("Content-Length")
                if length is not None:
                    try:
                        declared = int(length)
                    except ValueError as exc:
                        raise FinancialDataError(
                            "FINANCIAL_HTTP_INVALID", "invalid Content-Length"
                        ) from exc
                    if declared < 0 or declared > MAX_RESPONSE_BYTES:
                        raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
                body_parts: list[bytes] = []
                total = 0
                for chunk in response.iter_content(chunk_size=65_536):
                    if not chunk:
                        continue
                    total += len(chunk)
                    if total > MAX_RESPONSE_BYTES:
                        raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
                    body_parts.append(chunk)
                return FinancialHttpResponse(
                    int(response.status_code), headers, b"".join(body_parts), str(response.url)
                )
            finally:
                response.close()
    except FinancialDataError:
        raise
    except Exception as exc:
        raise FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE") from exc


def _encode_worker_message(response: FinancialHttpResponse) -> bytes:
    if len(response.body) > MAX_RESPONSE_BYTES:
        raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
    metadata = json.dumps(
        {
            "kind": "ok",
            "status_code": response.status_code,
            "headers": dict(response.headers),
            "final_url": response.final_url,
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    if len(metadata) > MAX_HTTP_HEADER_BYTES:
        raise FinancialDataError("FINANCIAL_HTTP_HEADERS_TOO_LARGE")
    return struct.pack("!I", len(metadata)) + metadata + response.body


def _encode_worker_error(code: str) -> bytes:
    metadata = json.dumps(
        {"kind": "error", "code": code}, sort_keys=True, separators=(",", ":")
    ).encode("ascii")
    return struct.pack("!I", len(metadata)) + metadata


def _financial_http_worker(
    shared_message: Any,
    shared_length: Any,
    shared_complete: Any,
    url: str,
    params: dict[str, str],
    timeout_seconds: float,
    authorization_channel: Any = None,
) -> None:
    """Spawn-safe worker entry; never returns upstream exception text."""
    try:
        response = _perform_financial_http_request(
            url, params, timeout_seconds, authorization_channel=authorization_channel,
        )
        message = _encode_worker_message(response)
    except FinancialDataError as exc:
        message = _encode_worker_error(exc.code)
    except BaseException:
        message = _encode_worker_error("FINANCIAL_UPSTREAM_UNAVAILABLE")
    finally:
        if authorization_channel is not None:
            authorization_channel.close()
    if len(message) > MAX_WORKER_MESSAGE_BYTES:
        message = _encode_worker_error("FINANCIAL_WORKER_PROTOCOL_INVALID")
    # Raw shared objects deliberately have no locks.  The completion flag is
    # written last, and the parent reads only after a successful process join,
    # so a killed worker can never strand the parent waiting for a lock/pipe.
    shared_message[: len(message)] = message
    shared_length.value = len(message)
    shared_complete.value = 1


def _stop_financial_worker(process: Any) -> bool:
    """Reap one worker without any unbounded join."""
    try:
        if process.is_alive():
            process.terminate()
        process.join(WORKER_TERMINATE_GRACE_SECONDS)
        if process.is_alive():
            process.kill()
            process.join(WORKER_KILL_GRACE_SECONDS)
        return not process.is_alive()
    except (OSError, RuntimeError, ValueError):
        return False


def _decode_worker_message(message: bytes) -> FinancialHttpResponse:
    if len(message) < 4:
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
    metadata_length = struct.unpack("!I", message[:4])[0]
    if metadata_length > MAX_HTTP_HEADER_BYTES or 4 + metadata_length > len(message):
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
    try:
        metadata = json.loads(message[4 : 4 + metadata_length].decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, MemoryError) as exc:
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID") from exc
    if not isinstance(metadata, Mapping):
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
    if metadata.get("kind") == "error":
        code = metadata.get("code")
        if not isinstance(code, str) or not re.fullmatch(r"FINANCIAL_[A-Z0-9_]+", code):
            raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
        raise FinancialDataError(code)
    if set(metadata) != {"kind", "status_code", "headers", "final_url"}:
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
    status_code = metadata.get("status_code")
    headers = metadata.get("headers")
    final_url = metadata.get("final_url")
    body = message[4 + metadata_length :]
    if (
        metadata.get("kind") != "ok"
        or type(status_code) is not int
        or not isinstance(headers, Mapping)
        or not all(
            isinstance(key, str) and isinstance(value, str)
            for key, value in headers.items()
        )
        or not isinstance(final_url, str)
        or len(body) > MAX_RESPONSE_BYTES
    ):
        raise FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
    return FinancialHttpResponse(status_code, dict(headers), body, final_url)


def _run_bounded_financial_request(
    url: str,
    params: Mapping[str, str],
    *,
    deadline_monotonic: float,
    monotonic: Callable[[], float] = _time.monotonic,
    assert_current: Callable[[], None] | None = None,
) -> FinancialHttpResponse:
    """Run DNS through body decoding behind one killable wall-clock boundary."""
    cleanup_reserve = WORKER_TERMINATE_GRACE_SECONDS + WORKER_KILL_GRACE_SECONDS
    if deadline_monotonic - monotonic() <= cleanup_reserve:
        raise FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
    operation_deadline = deadline_monotonic - cleanup_reserve
    context = _multiprocessing.get_context("spawn")
    shared_message = context.RawArray("B", MAX_WORKER_MESSAGE_BYTES)
    shared_length = context.RawValue("I", 0)
    shared_complete = context.RawValue("B", 0)
    parent_channel, child_channel = context.Pipe(duplex=True) if assert_current is not None else (None, None)
    process = context.Process(
        target=_financial_http_worker,
        args=(
            shared_message,
            shared_length,
            shared_complete,
            url,
            dict(params),
            max(READ_TIMEOUT_SECONDS, operation_deadline - monotonic() + 1.0),
            child_channel,
        ),
        name="aq-financial-http",
        daemon=True,
    )
    started = False
    outcome: FinancialHttpResponse | FinancialDataError | None = None
    try:
        process.start()
        started = True
        authorized = False
        if child_channel is not None:
            child_channel.close()
        if parent_channel is None:
            process.join(max(0.0, operation_deadline - monotonic()))
        else:
            while process.is_alive() and monotonic() < operation_deadline:
                if parent_channel.poll(min(0.02, max(0.0, operation_deadline - monotonic()))):
                    try:
                        request = parent_channel.recv_bytes(32)
                    except EOFError:
                        process.join(max(0.0, operation_deadline - monotonic()))
                        break
                    if authorized or request != b"FINANCIAL_WIRE_READY/1":
                        outcome = FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
                        break
                    try:
                        assert_current()
                    except Exception as exc:
                        outcome = FinancialDataError("FINANCIAL_ACQUISITION_NOT_READY")
                        outcome.__cause__ = exc
                        try:
                            parent_channel.send_bytes(b"FINANCIAL_WIRE_DENIED/1")
                        except (OSError, EOFError):
                            pass
                        break
                    if monotonic() >= operation_deadline:
                        outcome = FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
                        break
                    parent_channel.send_bytes(b"FINANCIAL_WIRE_ALLOWED/1")
                    authorized = True
        if outcome is not None:
            pass
        elif process.is_alive():
            outcome = FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
        else:
            length = int(shared_length.value)
            if shared_complete.value != 1 or not 4 <= length <= MAX_WORKER_MESSAGE_BYTES:
                outcome = FinancialDataError("FINANCIAL_WORKER_FAILED")
            else:
                message = bytes(shared_message[:length])
                try:
                    outcome = _decode_worker_message(message)
                    if parent_channel is not None and not authorized:
                        outcome = FinancialDataError("FINANCIAL_WORKER_PROTOCOL_INVALID")
                except FinancialDataError as exc:
                    outcome = exc
    except (OSError, RuntimeError, ValueError):
        outcome = FinancialDataError("FINANCIAL_WORKER_FAILED")
    finally:
        for channel in (parent_channel, child_channel):
            if channel is not None:
                channel.close()
        if not started:
            try:
                process.close()
            except ValueError:
                pass
        if started:
            reaped = _stop_financial_worker(process)
            if reaped:
                process.close()
            else:
                outcome = FinancialDataError("FINANCIAL_WORKER_TERMINATION_FAILED")
    if isinstance(outcome, FinancialDataError):
        raise outcome
    if not isinstance(outcome, FinancialHttpResponse):
        raise FinancialDataError("FINANCIAL_WORKER_FAILED")
    return outcome


class RequestsFinancialTransport:
    """One verified HTTPS request inside a killable spawned process."""

    def __init__(self, *, monotonic: Callable[[], float] = _time.monotonic) -> None:
        self._monotonic = monotonic
        self._worker_lifecycle_failed = False

    def __call__(
        self, url: str, params: Mapping[str, str], *, deadline_monotonic: float,
        assert_current: Callable[[], None] | None = None,
    ) -> FinancialHttpResponse:
        if url != ENDPOINT or not url.startswith("https://"):
            raise FinancialDataError("FINANCIAL_ENDPOINT_INVALID")
        if self._worker_lifecycle_failed:
            raise FinancialDataError("FINANCIAL_WORKER_LIFECYCLE_UNSAFE")
        try:
            return _run_bounded_financial_request(
                url,
                params,
                deadline_monotonic=deadline_monotonic,
                monotonic=self._monotonic,
                assert_current=assert_current,
            )
        except FinancialDataError as exc:
            if exc.code == "FINANCIAL_WORKER_TERMINATION_FAILED":
                self._worker_lifecycle_failed = True
            raise


class ObservedFinancialsProvider:
    """Current-response adapter with in-process revision observations.

    The cache is evidentiary, not merely a performance cache.  It retains the
    response versions actually seen by this instance so a later upstream
    revision cannot be presented as data that was known before it was fetched.
    Persistence across process restarts is intentionally left to the integrator.
    """

    def __init__(
        self,
        *,
        clock: Callable[[], datetime],
        transport: FinancialTransport | None = None,
        cache_ttl: timedelta = timedelta(minutes=15),
        monotonic: Callable[[], float] = _time.monotonic,
        attempt_guard: Callable[[Mapping[str, Any]], ContextManager[Callable[[], None]]] | None = None,
    ) -> None:
        if cache_ttl < timedelta(0) or cache_ttl > timedelta(days=1):
            raise ValueError("cache_ttl must be between zero and one day")
        if attempt_guard is not None and not callable(attempt_guard):
            raise ValueError("FINANCIAL_ATTEMPT_GUARD_INVALID")
        self._clock = clock
        self._monotonic = monotonic
        self._transport = transport or RequestsFinancialTransport(monotonic=monotonic)
        self._cache_ttl = cache_ttl
        self._attempt_guard = attempt_guard
        self._observations: dict[str, list[_Observation]] = {}
        self._first_seen: dict[tuple[str, date, str], datetime] = {}
        self._observations_pruned: dict[str, int] = {}
        self._last_attempt_at: dict[str, datetime] = {}
        self._last_failure: dict[str, str] = {}

    @staticmethod
    def _params(symbol: str) -> dict[str, str]:
        return {
            "type": "RPT_F10_FINANCE_MAINFINADATA",
            "sty": "APP_F10_MAINFINADATA",
            "quoteColumns": "",
            "filter": f'(SECUCODE="{symbol}")',
            "p": "1",
            "ps": str(MAX_ROWS_PER_RESPONSE),
            "sr": "-1",
            "st": "REPORT_DATE",
            "source": "HSF10",
            "client": "PC",
        }

    def _parse_response(
        self,
        symbol: str,
        instrument_id: str,
        response: FinancialHttpResponse,
        observed_at: datetime,
    ) -> tuple[str, tuple[_Candidate, ...], tuple[FinancialIssue, ...]]:
        headers = {str(key).lower(): str(value) for key, value in response.headers.items()}
        final_base = response.final_url.split("?", 1)[0]
        if (
            300 <= response.status_code < 400
            or "location" in headers
            or final_base != ENDPOINT
        ):
            raise FinancialDataError("FINANCIAL_REDIRECT_REJECTED")
        if response.status_code != 200:
            raise FinancialDataError("FINANCIAL_HTTP_STATUS", str(response.status_code))
        if type(response.body) is not bytes:
            raise FinancialDataError("FINANCIAL_TRANSPORT_CONTRACT_INVALID")
        if len(response.body) > MAX_RESPONSE_BYTES:
            raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
        if not response.body:
            raise FinancialDataError("FINANCIAL_EMPTY_RESPONSE")
        try:
            _check_json_envelope(response.body)
            payload = json.loads(
                response.body.decode("utf-8"),
                parse_float=Decimal,
                parse_constant=lambda value: (_ for _ in ()).throw(
                    ValueError(f"non-finite JSON constant {value}")
                ),
            )
            _check_json_shape(payload)
            _reject_sensitive_response_metadata(payload)
        except FinancialDataError:
            raise
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError, RecursionError, MemoryError) as exc:
            raise FinancialDataError("FINANCIAL_JSON_INVALID") from exc
        if not isinstance(payload, Mapping):
            raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", "root")
        if payload.get("success") is not True or type(payload.get("code")) is not int or payload.get("code") != 0:
            raise FinancialDataError("FINANCIAL_BUSINESS_REJECTED")
        result = payload.get("result")
        if not isinstance(result, Mapping):
            raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", "result")
        rows = result.get("data")
        if not isinstance(rows, list):
            raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", "result.data")
        if len(rows) > MAX_ROWS_PER_RESPONSE:
            raise FinancialDataError("FINANCIAL_ROW_LIMIT")
        raw_sha256 = hashlib.sha256(response.body).hexdigest()
        issues: list[FinancialIssue] = []
        parsed: list[_Candidate] = []
        seen_periods: set[date] = set()
        expected_code = symbol[:6]
        for row in rows:
            if not isinstance(row, Mapping):
                raise FinancialDataError("FINANCIAL_SCHEMA_INVALID", "row")
            secucode = str(row.get("SECUCODE") or "").strip().upper()
            security_code = str(row.get("SECURITY_CODE") or "").strip()
            if secucode != symbol or security_code != expected_code:
                raise FinancialDataError("FINANCIAL_SECURITY_MISMATCH")
            period_end = _source_date(row.get("REPORT_DATE"), "REPORT_DATE")
            if period_end in seen_periods:
                raise FinancialDataError("FINANCIAL_DUPLICATE_REPORT")
            seen_periods.add(period_end)
            published_at, published_precision = _source_publication(
                row.get("NOTICE_DATE"), "NOTICE_DATE"
            )
            update_value = row.get("UPDATE_DATE") or row.get("NOTICE_DATE")
            update_at, _update_precision = _source_publication(update_value, "UPDATE_DATE")
            if period_end > observed_at.date() or published_at > observed_at or update_at > observed_at:
                issues.append(FinancialIssue("FINANCIAL_FUTURE_ROW", symbol, period_end.isoformat()))
                continue
            if update_at < published_at:
                raise FinancialDataError("FINANCIAL_TIME_ORDER_INVALID")
            fields: list[tuple[str, str]] = []
            for output_name, source_name in _METRICS.items():
                value = row.get(source_name)
                if value is None or value == "":
                    continue
                fields.append((output_name, _decimal_text(value, source_name)))
            if not fields:
                issues.append(FinancialIssue("FINANCIAL_FIELDS_MISSING", symbol, period_end.isoformat()))
                continue
            parsed.append(_Candidate(
                symbol=symbol,
                instrument_id=instrument_id,
                period_end=period_end,
                published_at=published_at,
                update_at=update_at,
                published_precision=published_precision,
                fields=tuple(sorted(fields)),
                row_sha256=_row_hash(row),
            ))
        return raw_sha256, tuple(parsed), tuple(issues)

    def _refresh(
        self, symbol: str, instrument_id: str, before_request: datetime,
        deadline_monotonic: float,
    ) -> tuple[tuple[FinancialIssue, ...], bool]:
        public_request = {
            "provider_id": PROVIDER_ID, "provider_contract_id": SOURCE_RESPONSE_CONTRACT,
            "upstream": SOURCE_NAME, "domain": "FINANCIAL", "instrument_id": instrument_id,
            "price_basis": "FINANCIAL", "operation": "FETCH_FINANCIAL_REPORTS",
            "scope": {"report_order": "REPORT_DATE_DESC", "max_rows": MAX_ROWS_PER_RESPONSE,
                      "max_reports": MAX_REPORTS_PER_SYMBOL},
            "max_response_bytes": MAX_RESPONSE_BYTES,
        }
        try:
            context = self._attempt_guard(public_request) if self._attempt_guard is not None else nullcontext(None)
            with context as assert_current:
                if self._attempt_guard is not None and not callable(assert_current):
                    raise FinancialDataError("FINANCIAL_ATTEMPT_GUARD_INVALID")
                def check_current():
                    try:
                        assert_current()
                    except Exception as exc:
                        raise FinancialDataError("FINANCIAL_ACQUISITION_NOT_READY") from exc
                return self._refresh_attempt(
                    symbol, instrument_id, before_request, deadline_monotonic,
                    assert_current=check_current if assert_current is not None else None,
                )
        except FinancialDataError:
            raise
        except Exception as exc:
            raise FinancialDataError("FINANCIAL_ACQUISITION_NOT_READY") from exc

    def _refresh_attempt(
        self, symbol: str, instrument_id: str, before_request: datetime,
        deadline_monotonic: float, *, assert_current: Callable[[], None] | None,
    ) -> tuple[tuple[FinancialIssue, ...], bool]:
        if self._monotonic() >= deadline_monotonic:
            raise FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
        try:
            if type(self._transport) is RequestsFinancialTransport and assert_current is not None:
                # The parent runner calls this only when the child is ready
                # for HTTP. Starting a worker is not a network dispatch.
                response = self._transport(
                    ENDPOINT, self._params(symbol), deadline_monotonic=deadline_monotonic,
                    assert_current=assert_current,
                )
            else:
                if assert_current is not None:
                    assert_current()
                response = self._transport(
                    ENDPOINT, self._params(symbol), deadline_monotonic=deadline_monotonic,
                )
        except FinancialDataError:
            raise
        except Exception as exc:
            raise FinancialDataError("FINANCIAL_TRANSPORT_FAILURE") from exc
        if not isinstance(response, FinancialHttpResponse):
            raise FinancialDataError("FINANCIAL_TRANSPORT_CONTRACT_INVALID")
        if self._monotonic() > deadline_monotonic:
            raise FinancialDataError("FINANCIAL_DEADLINE_EXCEEDED")
        # This sample deliberately occurs after the full bounded response was
        # obtained.  Sampling before the request would backdate a slow fetch.
        observed_at = _now(self._clock)
        if observed_at < before_request:
            raise FinancialDataError("FINANCIAL_CLOCK_REGRESSION")
        existing = self._observations.get(symbol, [])
        if existing and observed_at < existing[-1].observed_at:
            raise FinancialDataError("FINANCIAL_CLOCK_REGRESSION")
        raw_hash, candidates, issues = self._parse_response(
            symbol, instrument_id, response, observed_at
        )
        if assert_current is not None:
            assert_current()
        observed_candidates: list[_ObservedCandidate] = []
        first_seen_updates: list[tuple[tuple[str, date, str], datetime]] = []
        for candidate in candidates:
            key = (symbol, candidate.period_end, candidate.row_sha256)
            first_seen = self._first_seen.get(key, observed_at)
            observed_candidates.append(_ObservedCandidate(candidate, first_seen))
            if key not in self._first_seen:
                first_seen_updates.append((key, observed_at))
        for key, first_seen in first_seen_updates:
            self._first_seen[key] = first_seen
        from aq_next.data.snapshot_source_evidence import SourceResponseCapture

        capture = SourceResponseCapture(
            provider_id=PROVIDER_ID, provider_contract_id=SOURCE_RESPONSE_CONTRACT,
            upstream=SOURCE_NAME, instrument_id=instrument_id, price_basis="FINANCIAL",
            body=response.body, acquired_at_start=before_request.isoformat(),
            acquired_at_end=observed_at.isoformat(), clock_basis=SOURCE_RESPONSE_CLOCK_BASIS,
        )
        existing.append(_Observation(observed_at, raw_hash, tuple(observed_candidates), capture))
        if len(existing) > MAX_OBSERVATIONS_PER_SYMBOL:
            removed = len(existing) - MAX_OBSERVATIONS_PER_SYMBOL
            self._observations_pruned[symbol] = self._observations_pruned.get(symbol, 0) + removed
            del existing[:-MAX_OBSERVATIONS_PER_SYMBOL]
        self._observations[symbol] = existing
        if not candidates and not issues:
            issues = (FinancialIssue("FINANCIAL_EMPTY_RESPONSE", symbol),)
        return issues, True

    def fetch(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        knowledge_cutoff: datetime | None = None,
        refresh: bool = False,
    ) -> ObservedFinancialBatch:
        explicit_cutoff = _cutoff(knowledge_cutoff) if knowledge_cutoff is not None else None
        if not isinstance(symbols, (tuple, list)) or not symbols or len(symbols) > MAX_SYMBOLS:
            raise FinancialDataError("FINANCIAL_SCOPE_INVALID")
        identities = tuple(_identity(item) for item in symbols)
        normalized = tuple(item[0] for item in identities)
        if len(set(normalized)) != len(normalized):
            raise FinancialDataError("FINANCIAL_SCOPE_INVALID")
        check_at = _now(self._clock)
        round_deadline = self._monotonic() + ROUND_DEADLINE_SECONDS
        issues: list[FinancialIssue] = []
        records: list[FinancialRecord] = []
        provenance: list[FinancialProvenance] = []
        source_responses: dict[tuple[str, str, datetime], SourceResponseCapture] = {}
        refreshed: set[str] = set()
        failed_refresh: dict[str, str] = {}

        # Complete every required response before selecting the realtime batch
        # cutoff.  That lets a first successful fetch participate immediately,
        # while an explicitly supplied historical cutoff remains immutable.
        for symbol, instrument_id in identities:
            observations = self._observations.get(symbol, [])
            stale = not observations or symbol in self._last_failure
            if observations:
                age = check_at - observations[-1].observed_at
                if age < timedelta(0):
                    issues.append(FinancialIssue("FINANCIAL_CLOCK_REGRESSION", symbol))
                    age = timedelta(0)
                stale = symbol in self._last_failure or age >= self._cache_ttl
            if refresh or stale:
                self._last_attempt_at[symbol] = check_at
                try:
                    new_issues, _updated = self._refresh(
                        symbol, instrument_id, check_at, round_deadline
                    )
                    issues.extend(new_issues)
                    refreshed.add(symbol)
                    self._last_failure.pop(symbol, None)
                except FinancialDataError as exc:
                    issues.append(FinancialIssue(exc.code, symbol))
                    failed_refresh[symbol] = exc.code
                    self._last_failure[symbol] = exc.code
        cutoff = explicit_cutoff if explicit_cutoff is not None else _now(self._clock)
        latest_observed_at = max(
            (
                observation.observed_at
                for symbol in normalized
                for observation in self._observations.get(symbol, [])
            ),
            default=None,
        )
        if explicit_cutoff is None and latest_observed_at is not None and cutoff < latest_observed_at:
            raise FinancialDataError("FINANCIAL_CLOCK_REGRESSION")

        record_counts: dict[str, int] = {}
        for symbol, instrument_id in identities:
            observations = self._observations.get(symbol, [])
            # Refresh failures are explicit fail-closed events.  Older cache
            # versions remain retained for auditable historical cutoffs, but
            # are not emitted as if this round had refreshed successfully.
            if symbol in failed_refresh:
                issues.append(FinancialIssue("FINANCIALS_MISSING", symbol))
                record_counts[symbol] = 0
                continue
            eligible_observations = [item for item in observations if item.observed_at <= cutoff]
            if not eligible_observations:
                issues.append(FinancialIssue("FINANCIAL_PIT_UNOBSERVED", symbol))
                record_counts[symbol] = 0
                continue
            selected = eligible_observations[-1]
            selected_rows: list[tuple[FinancialRecord, FinancialProvenance]] = []
            for item in selected.candidates:
                candidate = item.candidate
                available_at = max(
                    item.first_observed_at, candidate.published_at, candidate.update_at
                )
                if (
                    candidate.period_end > cutoff.date()
                    or candidate.published_at > cutoff
                    or available_at > cutoff
                ):
                    issues.append(FinancialIssue(
                        "FINANCIAL_FUTURE_AT_CUTOFF", symbol,
                        candidate.period_end.isoformat(),
                    ))
                    continue
                selected_rows.append((
                    FinancialRecord(
                        candidate.instrument_id, candidate.period_end,
                        candidate.published_at, available_at, candidate.fields,
                    ),
                    FinancialProvenance(
                        candidate.instrument_id, candidate.period_end,
                        PROVIDER_ID, SOURCE_NAME, selected.raw_sha256,
                        candidate.row_sha256, candidate.published_precision,
                        item.first_observed_at, selected.observed_at,
                        candidate.update_at,
                        tuple(
                            FinancialFieldSource(name, *_FIELD_SOURCE_META[name])
                            for name, _value in candidate.fields
                        ),
                    ),
                ))
            selected_rows.sort(key=lambda pair: pair[0].period_end, reverse=True)
            selected_rows = selected_rows[:MAX_REPORTS_PER_SYMBOL]
            records.extend(pair[0] for pair in selected_rows)
            provenance.extend(pair[1] for pair in selected_rows)
            if selected_rows:
                source_responses[(symbol, selected.raw_sha256, selected.observed_at)] = selected.source_response
            for _record, source in selected_rows:
                if source.first_observed_at == selected.observed_at:
                    continue
                first = next((observation for observation in observations
                              if observation.observed_at == source.first_observed_at
                              and any(item.candidate.row_sha256 == source.row_sha256
                                      for item in observation.candidates)), None)
                if first is None:
                    issues.append(FinancialIssue(
                        "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE", symbol, source.period_end.isoformat(),
                    ))
                else:
                    source_responses[(symbol, first.raw_sha256, first.observed_at)] = first.source_response
            record_counts[symbol] = len(selected_rows)
            if not selected_rows:
                issues.append(FinancialIssue("FINANCIALS_MISSING", symbol))
        order = {instrument_id: index for index, (_symbol, instrument_id) in enumerate(identities)}
        paired = sorted(
            zip(records, provenance, strict=True),
            key=lambda pair: (order[pair[0].instrument_id], -pair[0].period_end.toordinal()),
        )
        statuses = []
        cache_ttl_seconds = int(self._cache_ttl.total_seconds())
        for symbol, instrument_id in identities:
            observations = self._observations.get(symbol, [])
            if symbol in failed_refresh:
                cache_status = "REFRESH_FAILED"
            elif symbol in refreshed:
                cache_status = "REFRESHED"
            elif observations:
                cache_status = "CACHE_HIT"
            else:
                cache_status = "UNOBSERVED"
            statuses.append(FinancialFetchStatus(
                symbol=symbol,
                instrument_id=instrument_id,
                cache_status=cache_status,
                last_success_at=observations[-1].observed_at if observations else None,
                last_attempt_at=self._last_attempt_at.get(symbol),
                failure_code=failed_refresh.get(symbol),
                cache_ttl_seconds=cache_ttl_seconds,
                observations_retained=len(observations),
                observations_pruned=self._observations_pruned.get(symbol, 0),
                available_record_count=record_counts.get(symbol, 0),
            ))
        return ObservedFinancialBatch(
            tuple(item[0] for item in paired),
            tuple(item[1] for item in paired),
            tuple(issues),
            cutoff,
            latest_observed_at,
            tuple(statuses),
            source_responses=tuple(source_responses.values()),
        )


def validate_financial_source_capture(
    capture: SourceResponseCapture,
    *,
    record: FinancialRecord | Mapping[str, Any],
    provenance: FinancialProvenance | Mapping[str, Any],
    first_observation_capture: SourceResponseCapture | None = None,
) -> None:
    """Reparse exact retained bodies and verify one normalized financial row.

    This is pure local evidence validation. It neither performs transport nor
    establishes usage rights or a trusted-clock capability. An older first-seen
    claim requires its own retained observation; current bytes cannot prove it.
    """
    from aq_next.data.snapshot_source_evidence import SourceResponseCapture

    def parse(source):
        if (type(source) is not SourceResponseCapture
                or source.provider_id != PROVIDER_ID
                or source.provider_contract_id != SOURCE_RESPONSE_CONTRACT
                or source.upstream != SOURCE_NAME or source.price_basis != "FINANCIAL"
                or source.clock_basis != SOURCE_RESPONSE_CLOCK_BASIS
                or type(source.body) is not bytes or len(source.body) > MAX_RESPONSE_BYTES
                or type(source.instrument_id) is not str):
            raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
        parts = source.instrument_id.split(".")
        if len(parts) != 3 or parts[0] != "CN":
            raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
        symbol, instrument = _identity(f"{parts[2]}.{parts[1]}")
        if instrument != source.instrument_id:
            raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
        try:
            start = _cutoff(datetime.fromisoformat(source.acquired_at_start))
            end = _cutoff(datetime.fromisoformat(source.acquired_at_end))
        except (TypeError, ValueError) as exc:
            raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID") from exc
        if start > end:
            raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
        raw_hash, candidates, _ = ObservedFinancialsProvider._parse_response(
            None, symbol, instrument, FinancialHttpResponse(200, {}, source.body), end,
        )
        return raw_hash, candidates, end

    raw_hash, candidates, observed_at = parse(capture)
    try:
        record_doc = record.as_snapshot_record() if type(record) is FinancialRecord else dict(record)
        provenance_doc = provenance.as_dict() if type(provenance) is FinancialProvenance else dict(provenance)
    except (TypeError, ValueError) as exc:
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH") from exc
    candidate = next((item for item in candidates
                      if item.period_end.isoformat() == record_doc.get("period_end")
                      and item.row_sha256 == provenance_doc.get("row_sha256")), None)
    if candidate is None:
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH")
    try:
        first_observed_at = _cutoff(datetime.fromisoformat(provenance_doc["first_observed_at"]))
    except (KeyError, TypeError, ValueError) as exc:
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH") from exc
    if first_observed_at > observed_at:
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH")
    expected_record = FinancialRecord(
        candidate.instrument_id, candidate.period_end, candidate.published_at,
        max(first_observed_at, candidate.published_at, candidate.update_at), candidate.fields,
    )
    expected_provenance = FinancialProvenance(
        candidate.instrument_id, candidate.period_end, PROVIDER_ID, SOURCE_NAME,
        raw_hash, candidate.row_sha256, candidate.published_precision, first_observed_at,
        observed_at, candidate.update_at,
        tuple(FinancialFieldSource(name, *_FIELD_SOURCE_META[name]) for name, _ in candidate.fields),
    )
    if (record_doc != expected_record.as_snapshot_record()
            or provenance_doc != expected_provenance.as_dict()):
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH")
    # Only a fully matching current record may report a narrower historical
    # evidence gap. A missing old response cannot hide tampered current fields.
    if first_observed_at != observed_at:
        if first_observation_capture is None:
            raise FinancialDataError("FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE")
        _, first_candidates, first_end = parse(first_observation_capture)
        if (first_observation_capture.instrument_id != capture.instrument_id
                or first_end != first_observed_at
                or not any(item.row_sha256 == candidate.row_sha256 for item in first_candidates)):
            raise FinancialDataError("FINANCIAL_FIRST_OBSERVATION_MISMATCH")


def financial_failure_status_records(
    provider: Any,
    symbols: tuple[str, ...] | list[str],
    *,
    failure_code: str,
    attempted_at: datetime,
) -> tuple[dict[str, Any], ...]:
    """Build strict per-symbol status after ``fetch`` failed before a batch.

    ``attempted_at`` is supplied by the caller's trusted clock *after* it
    observes the failure.  It is the only newly asserted time.  Cached success
    state is retained only when this adapter can prove it is not later than
    that bound; unknown providers receive the conservative no-cache view.
    """
    if not isinstance(failure_code, str) or re.fullmatch(
        r"FINANCIALS_MISSING|FINANCIAL_[A-Z0-9_]{1,64}", failure_code
    ) is None:
        raise FinancialDataError("FINANCIAL_FAILURE_CODE_INVALID")
    failure_at = _cutoff(attempted_at)
    if not isinstance(symbols, (tuple, list)) or not symbols or len(symbols) > MAX_SYMBOLS:
        raise FinancialDataError("FINANCIAL_SCOPE_INVALID")
    identities = tuple(_identity(item) for item in symbols)
    if len({symbol for symbol, _instrument_id in identities}) != len(identities):
        raise FinancialDataError("FINANCIAL_SCOPE_INVALID")

    cache_ttl_seconds = 0
    if isinstance(provider, ObservedFinancialsProvider):
        cache_ttl_seconds = int(provider._cache_ttl.total_seconds())

    records = []
    for symbol, instrument_id in identities:
        safe_observations: tuple[_Observation, ...] = ()
        if isinstance(provider, ObservedFinancialsProvider):
            safe_observations = tuple(
                item
                for item in provider._observations.get(symbol, ())
                if item.observed_at <= failure_at
            )
        records.append(FinancialFetchStatus(
            symbol=symbol,
            instrument_id=instrument_id,
            cache_status="REFRESH_FAILED",
            last_success_at=(safe_observations[-1].observed_at if safe_observations else None),
            last_attempt_at=failure_at,
            failure_code=failure_code,
            cache_ttl_seconds=cache_ttl_seconds,
            observations_retained=len(safe_observations),
            # Pruned observations have no retained timestamp, so a provider-wide
            # clock failure cannot safely place them before this failure bound.
            observations_pruned=0,
            available_record_count=0,
        ).as_dict())
    return tuple(records)


# Concise integration name; the longer name remains descriptive in tests and
# diagnostics and is retained for compatibility with the initial work package.
ObservedFinancials = ObservedFinancialsProvider


__all__ = [
    "CONNECT_TIMEOUT_SECONDS",
    "ENDPOINT",
    "FinancialDataError",
    "FinancialFetchStatus",
    "FinancialFieldSource",
    "FinancialHttpResponse",
    "FinancialIssue",
    "FinancialProvenance",
    "FinancialRecord",
    "MAX_RESPONSE_BYTES",
    "ObservedFinancialBatch",
    "ObservedFinancials",
    "ObservedFinancialsProvider",
    "PROVIDER_ID",
    "PROVENANCE_SCHEMA",
    "SOURCE_RESPONSE_CONTRACT",
    "SOURCE_RESPONSE_CLOCK_BASIS",
    "READ_TIMEOUT_SECONDS",
    "ROUND_DEADLINE_SECONDS",
    "RequestsFinancialTransport",
    "financial_failure_status_records",
    "prepare_financial_worker_runtime",
    "validate_financial_source_capture",
]
