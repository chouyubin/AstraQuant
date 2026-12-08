"""Immutable, content-addressed evidence for bounded historical fetches.

The receipt distinguishes transport bytes from SDK-normalized row evidence.
It records only source timestamps actually supplied by the source; local
publication policy (including the 15:05 daily-bar policy) is deliberately not
represented as a source ``available_at`` value.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import math
import re
from typing import Any, Mapping, Sequence


HISTORICAL_SOURCE_RECEIPT_SCHEMA = "AQN-HISTORICAL-SOURCE-FETCH/1"
SOURCE_RECEIPT_CHAIN_SCHEMA = "AQN-HISTORICAL-SOURCE-RECEIPT-CHAIN/1"
SOURCE_EVIDENCE_KINDS = (
    "HTTP_RESPONSE_BYTES",
    "SDK_CANONICAL_ROW_BYTES",
    "NO_RESPONSE_BYTES",
)
SOURCE_OUTCOMES = (
    "SUCCESS",
    "EMPTY_RESPONSE",
    "TRANSPORT_ERROR",
    "HTTP_ERROR",
    "PERMISSION_DENIED",
    "PARSE_ERROR",
    "SCHEMA_ERROR",
    "OUT_OF_RANGE_RESPONSE",
)
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_DATE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_PROVIDERS = {"EFINANCE", "AKSHARE", "TUSHARE", "IFIND", "TICKFLOW"}
_ADJUSTMENTS = {"raw", "qfq"}
_SYMBOL = re.compile(r"^(?P<code>[0-9]{6})(?:\.(?P<exchange>SH|SZ|BJ))?$", re.IGNORECASE)
_TUSHARE_FIELDS = "ts_code,trade_date,open,high,low,close,vol,amount"
_TUSHARE_MAX_BODY_BYTES = 4 * 1024 * 1024
_IFIND_MAX_BODY_BYTES = 2_000_000
_CACHE_VALUE_FIELDS = ("open", "high", "low", "close", "volume", "amount")


class HistoricalSourceReceiptError(ValueError):
    """A source receipt is malformed, mismatched, or fails integrity checks."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _iso_date(value: object, field: str) -> str:
    if type(value) is not str or _DATE.fullmatch(value) is None:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", field)
    try:
        date.fromisoformat(value)
    except ValueError as exc:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", field) from exc
    return value


def _timestamp(value: object, field: str, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if type(value) is not str:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_TIME_INVALID", field)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_TIME_INVALID", field) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_TIME_INVALID", field)
    return parsed.isoformat()


def _json_value(value: Any, field: str = "value") -> Any:
    """Convert SDK scalars to deterministic JSON without inventing values."""
    if value is None or type(value) in {str, bool, int}:
        return value
    if type(value) is float:
        return value if math.isfinite(value) else str(value)
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Mapping):
        if any(type(key) is not str for key in value):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", field)
        return {key: _json_value(item, f"{field}.{key}") for key, item in value.items()}
    if isinstance(value, (tuple, list)):
        return [_json_value(item, f"{field}[{index}]") for index, item in enumerate(value)]
    # Pandas/numpy scalar objects expose item(); keep this narrow so the DTO
    # does not silently stringify arbitrary application objects.
    item = getattr(value, "item", None)
    if callable(item):
        try:
            converted = item()
        except Exception as exc:  # noqa: BLE001 - source evidence must fail closed
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", field) from exc
        if converted is not value:
            return _json_value(converted, field)
    raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", field)


def canonical_json_bytes(value: Any) -> bytes:
    try:
        safe = _json_value(value)
        return json.dumps(
            safe, sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False,
        ).encode("utf-8")
    except HistoricalSourceReceiptError:
        raise
    except (TypeError, ValueError, UnicodeError) as exc:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID") from exc


def canonical_source_rows_bytes(rows: Sequence[Mapping[str, Any]]) -> bytes:
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", "rows")
    if any(not isinstance(row, Mapping) for row in rows):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", "rows")
    return canonical_json_bytes([dict(row) for row in rows])


def cache_row_set_sha256(
    rows: Sequence[Mapping[str, Any]], *, symbol: str, adjustment: str,
) -> str:
    """Hash the normalized cache projection separately from source evidence."""
    projected: list[dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, Mapping):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID", "row")
        projected.append({
            "symbol": symbol,
            "date": row.get("date"),
            "adjust": adjustment,
            "open": row.get("open"),
            "high": row.get("high"),
            "low": row.get("low"),
            "close": row.get("close"),
            "volume": row.get("volume"),
            "amount": row.get("amount"),
        })
    projected.sort(key=lambda item: str(item["date"]))
    return hashlib.sha256(canonical_json_bytes(projected)).hexdigest()


def _request_body(
    *, provider_id: str, provider_contract_id: str, adapter_version: str,
    upstream: str, symbol: str, instrument_id: str, begin_date: str,
    end_date: str, adjustment: str, query: Mapping[str, Any],
) -> dict[str, Any]:
    return {
        "schema_id": HISTORICAL_SOURCE_RECEIPT_SCHEMA,
        "provider_id": provider_id,
        "provider_contract_id": provider_contract_id,
        "adapter_version": adapter_version,
        "upstream": upstream,
        "symbol": symbol,
        "instrument_id": instrument_id,
        "begin_date": begin_date,
        "end_date": end_date,
        "adjustment": adjustment,
        "query": dict(query),
    }


def _symbol_exchange(provider_id: str, match) -> str:
    suffix, code = match.group("exchange"), match.group("code")
    if suffix is not None:
        return suffix.upper()
    if code.startswith(("4", "8", "920")):
        return "BJ"
    if code.startswith(("5", "6")) or (provider_id in {"TUSHARE", "IFIND"} and code.startswith("9")):
        return "SH"
    return "SZ"


def tickflow_daily_observation_binding(symbol: str, adjustment: str) -> tuple[str, dict[str, Any]]:
    if adjustment == "raw":
        contract_id = "TICKFLOW-FREE-DAILY-OBSERVATION/1"
        source_adjustment = "none"
        volume_evidence = "TENCENT_SHARES_RATIO_1_TO_100_THREE_SYMBOL_FIVE_DAY_SAMPLE"
    elif adjustment == "qfq":
        contract_id = "TICKFLOW-FREE-DAILY-FORWARD-ADDITIVE-OBSERVATION/1"
        source_adjustment = "forward_additive"
        volume_evidence = "UNVERIFIED"
    else:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
    return contract_id, {
        "params": {"symbol": symbol, "period": "1d", "count": 5, "adjust": source_adjustment},
        "volume_unit": "UNKNOWN", "amount_unit": "UNKNOWN", "volume_evidence": volume_evidence,
    }


def _validate_query_binding(
    provider_id: str,
    query: Mapping[str, Any],
    *,
    symbol: str,
    begin_date: str,
    end_date: str,
    adjustment: str,
    provider_contract_id: str = "",
) -> None:
    match = _SYMBOL.fullmatch(symbol)
    if match is None:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "symbol")
    code = match.group("code")
    exchange = _symbol_exchange(provider_id, match)
    expected_begin = begin_date.replace("-", "")
    expected_end = end_date.replace("-", "")
    if provider_id == "EFINANCE":
        params = query.get("params")
        if params is None:
            params = query.get("provider_call")
        if not isinstance(params, Mapping):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "query")
        expected_quote_id = f"{'1' if exchange == 'SH' else '0'}.{code}"
        if (
            str(params.get("beg")) != expected_begin
            or str(params.get("end")) != expected_end
            or str(params.get("fqt")) != ("1" if adjustment == "qfq" else "0")
            or params.get("quote_id", params.get("secid")) != expected_quote_id
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
    elif provider_id == "TUSHARE":
        if (
            adjustment != "raw"
            or set(query) != {"api_name", "params", "fields"}
            or query.get("api_name") != "daily"
            or query.get("fields") != _TUSHARE_FIELDS
            or type(query.get("params")) is not dict
            or query["params"] != {
                "ts_code": f"{code}.{exchange}",
                "start_date": expected_begin, "end_date": expected_end,
            }
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
    elif provider_id == "IFIND":
        expected = {
            "codes": f"{code}.{exchange}",
            "indicators": "open,high,low,close",
            "startdate": begin_date, "enddate": end_date,
            "functionpara": {"Interval": "D", "Fill": "Omit", "Currency": "YSHB"},
        }
        if provider_contract_id == "ifind_daily_history":
            expected["functionpara"]["CPS"] = 1
            valid_types = (type(query.get("functionpara")) is dict
                           and type(query["functionpara"].get("CPS")) is int)
        elif provider_contract_id == "ifind_history_data":
            expected = {"reqBody": expected}
            valid_types = (type(query.get("reqBody")) is dict
                           and type(query["reqBody"].get("functionpara")) is dict)
        else:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
        if (
            exchange not in {"SH", "SZ"}
            or adjustment != "raw"
            or not valid_types
            or dict(query) != expected
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
    elif provider_id == "TICKFLOW":
        contract_id, expected = tickflow_daily_observation_binding(symbol, adjustment)
        if (
            provider_contract_id != contract_id
            or symbol not in {"002023.SZ", "601899.SH", "603992.SH"}
            or query != expected
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
    else:
        params = query.get("provider_call")
        if not isinstance(params, Mapping):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "query")
        expected_symbol = ("sh" if exchange == "SH" else "sz") + code
        if (
            str(params.get("start_date")) != expected_begin
            or str(params.get("end_date")) != expected_end
            or params.get("adjust") != ("qfq" if adjustment == "qfq" else "")
            or params.get("symbol") != expected_symbol
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")


@dataclass(frozen=True)
class HistoricalSourceFetchReceipt:
    """Immutable evidence for one request to one source and adjustment basis."""

    schema_id: str
    provider_id: str
    provider_contract_id: str
    adapter_version: str
    upstream: str
    symbol: str
    instrument_id: str
    begin_date: str
    end_date: str
    adjustment: str
    query_json: str
    request_digest: str
    outcome: str
    acquired_at_start: str
    acquired_at_end: str
    evidence_kind: str
    evidence_sha256: str | None
    http_status: int | None
    source_available_at: str | None
    source_available_at_status: str
    source_revision_id: str | None
    source_revision_status: str
    row_dates: tuple[str, ...]
    source_row_sha256: tuple[str, ...]
    normalized_row_set_sha256: str | None
    coverage_observation: str
    rights_status: str
    error_code: str | None
    error_type: str | None
    evidence_bytes: bytes | None

    @classmethod
    def create(
        cls,
        *,
        provider_id: str,
        provider_contract_id: str,
        adapter_version: str,
        upstream: str,
        symbol: str,
        instrument_id: str,
        begin_date: str,
        end_date: str,
        adjustment: str,
        query: Mapping[str, Any],
        outcome: str,
        acquired_at_start: str,
        acquired_at_end: str,
        evidence_kind: str = "NO_RESPONSE_BYTES",
        evidence_bytes: bytes | None = None,
        http_status: int | None = None,
        source_available_at: str | None = None,
        source_revision_id: str | None = None,
        row_dates: Sequence[str] = (),
        source_row_sha256: Sequence[str] = (),
        normalized_row_set_sha256: str | None = None,
        error_code: str | None = None,
        error_type: str | None = None,
        rights_status: str = "RIGHTS_UNKNOWN",
    ) -> "HistoricalSourceFetchReceipt":
        start = _iso_date(begin_date, "begin_date")
        end = _iso_date(end_date, "end_date")
        symbol_match = _SYMBOL.fullmatch(symbol) if type(symbol) is str else None
        if symbol_match is None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "symbol")
        expected_instrument = f"CN.{_symbol_exchange(provider_id, symbol_match)}.{symbol_match.group('code')}"
        if (
            provider_id not in _PROVIDERS or type(provider_contract_id) is not str
            or not provider_contract_id or type(adapter_version) is not str
            or not adapter_version or type(upstream) is not str or not upstream
            or type(symbol) is not str or type(instrument_id) is not str
            or not symbol or instrument_id != expected_instrument or start > end
            or adjustment not in _ADJUSTMENTS
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID")
        if outcome not in SOURCE_OUTCOMES:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_OUTCOME_INVALID")
        if evidence_kind not in SOURCE_EVIDENCE_KINDS:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_KIND_INVALID")
        if evidence_bytes is not None and type(evidence_bytes) is not bytes:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", "bytes")
        if evidence_kind == "NO_RESPONSE_BYTES" and evidence_bytes is not None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", "no_response_bytes")
        if evidence_kind != "NO_RESPONSE_BYTES" and evidence_bytes is None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID", "missing_bytes")
        if provider_id in {"TUSHARE", "IFIND"} and type(query) is not dict:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "query")
        query_bytes = canonical_json_bytes(query)
        query_json = query_bytes.decode("utf-8")
        _validate_query_binding(
            provider_id, json.loads(query_json), symbol=symbol,
            begin_date=start, end_date=end, adjustment=adjustment,
            provider_contract_id=provider_contract_id,
        )
        request_digest = hashlib.sha256(canonical_json_bytes(_request_body(
            provider_id=provider_id,
            provider_contract_id=provider_contract_id,
            adapter_version=adapter_version,
            upstream=upstream,
            symbol=symbol,
            instrument_id=instrument_id,
            begin_date=start,
            end_date=end,
            adjustment=adjustment,
            query=json.loads(query_json),
        ))).hexdigest()
        acquired_start = _timestamp(acquired_at_start, "acquired_at_start")
        acquired_end = _timestamp(acquired_at_end, "acquired_at_end")
        assert acquired_start is not None and acquired_end is not None
        if datetime.fromisoformat(acquired_end) < datetime.fromisoformat(acquired_start):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_TIME_INVALID", "acquired_interval")
        if http_status is not None and (type(http_status) is not int or not 100 <= http_status <= 599):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_HTTP_STATUS_INVALID")
        available = _timestamp(source_available_at, "source_available_at", optional=True)
        if source_revision_id is not None and (type(source_revision_id) is not str or not source_revision_id):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REVISION_INVALID")
        normalized_dates = tuple(_iso_date(day, "row_date") for day in row_dates)
        if len(set(normalized_dates)) != len(normalized_dates):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID", "duplicate_date")
        hashes = tuple(source_row_sha256)
        if any(type(item) is not str or _SHA256.fullmatch(item) is None for item in hashes):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID")
        if len(hashes) != len(normalized_dates):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID", "row_hash_count")
        if normalized_row_set_sha256 is not None and (
            type(normalized_row_set_sha256) is not str
            or _SHA256.fullmatch(normalized_row_set_sha256) is None
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID", "normalized_row_set")
        if type(rights_status) is not str or rights_status != "RIGHTS_UNKNOWN":
            # Source receipts are not a rights registry and cannot issue or
            # upgrade a rights finding.
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RIGHTS_STATUS_INVALID")
        if outcome == "SUCCESS":
            if not normalized_dates or normalized_row_set_sha256 is None:
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SUCCESS_SHAPE_INVALID")
            if any(day < start or day > end for day in normalized_dates):
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_OUT_OF_RANGE")
        if outcome == "EMPTY_RESPONSE" and normalized_dates:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EMPTY_SHAPE_INVALID")
        if outcome not in {"SUCCESS", "EMPTY_RESPONSE"} and normalized_row_set_sha256 is not None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID")
        if outcome == "SUCCESS":
            coverage = "ROWS_RETURNED_RANGE_UNASSESSED"
        elif outcome == "EMPTY_RESPONSE":
            coverage = "EMPTY_RESPONSE_OBSERVED"
        elif outcome == "TRANSPORT_ERROR":
            coverage = "TRANSPORT_OUTCOME_UNOBSERVED"
        elif outcome == "PERMISSION_DENIED":
            coverage = "PERMISSION_DENIED"
        else:
            coverage = "RESPONSE_NOT_QUALIFIED"
        if outcome not in {"SUCCESS", "EMPTY_RESPONSE"} and (
            type(error_code) is not str or not error_code
            or type(error_type) is not str or not error_type
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID", "error")
        payload_hash = hashlib.sha256(evidence_bytes).hexdigest() if evidence_bytes is not None else None
        receipt = cls(
            schema_id=HISTORICAL_SOURCE_RECEIPT_SCHEMA,
            provider_id=provider_id,
            provider_contract_id=provider_contract_id,
            adapter_version=adapter_version,
            upstream=upstream,
            symbol=symbol,
            instrument_id=instrument_id,
            begin_date=start,
            end_date=end,
            adjustment=adjustment,
            query_json=query_json,
            request_digest=request_digest,
            outcome=outcome,
            acquired_at_start=acquired_start,
            acquired_at_end=acquired_end,
            evidence_kind=evidence_kind,
            evidence_sha256=payload_hash,
            http_status=http_status,
            source_available_at=available,
            source_available_at_status="SOURCE_PROVIDED" if available is not None else "UNKNOWN",
            source_revision_id=source_revision_id,
            source_revision_status="SOURCE_PROVIDED" if source_revision_id is not None else "UNKNOWN",
            row_dates=normalized_dates,
            source_row_sha256=hashes,
            normalized_row_set_sha256=normalized_row_set_sha256,
            coverage_observation=coverage,
            rights_status=rights_status,
            error_code=error_code,
            error_type=error_type,
            evidence_bytes=evidence_bytes,
        )
        if provider_id == "TUSHARE":
            _validate_tushare_receipt_shape(receipt)
        elif provider_id == "IFIND":
            _validate_ifind_receipt_shape(receipt)
        return receipt

    @classmethod
    def from_record(
        cls, value: Mapping[str, Any], *, evidence_bytes: bytes | None,
    ) -> "HistoricalSourceFetchReceipt":
        """Rebuild and validate a receipt from its canonical durable record."""
        try:
            receipt = cls.create(
                provider_id=value["provider_id"],
                provider_contract_id=value["provider_contract_id"],
                adapter_version=value["adapter_version"],
                upstream=value["upstream"],
                symbol=value["symbol"],
                instrument_id=value["instrument_id"],
                begin_date=value["begin_date"],
                end_date=value["end_date"],
                adjustment=value["adjustment"],
                query=value["query"],
                outcome=value["outcome"],
                acquired_at_start=value["acquired_at_start"],
                acquired_at_end=value["acquired_at_end"],
                evidence_kind=value["evidence_kind"],
                evidence_bytes=evidence_bytes,
                http_status=value["http_status"],
                source_available_at=value["source_available_at"],
                source_revision_id=value["source_revision_id"],
                row_dates=value["row_dates"],
                source_row_sha256=value["source_row_sha256"],
                normalized_row_set_sha256=value["normalized_row_set_sha256"],
                error_code=value["error_code"],
                error_type=value["error_type"],
                rights_status=value["rights_status"],
            )
        except (KeyError, TypeError) as exc:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID") from exc
        if receipt.as_dict() != dict(value):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID")
        receipt.verify()
        return receipt

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_id": self.schema_id,
            "provider_id": self.provider_id,
            "provider_contract_id": self.provider_contract_id,
            "adapter_version": self.adapter_version,
            "upstream": self.upstream,
            "symbol": self.symbol,
            "instrument_id": self.instrument_id,
            "begin_date": self.begin_date,
            "end_date": self.end_date,
            "adjustment": self.adjustment,
            "query": json.loads(self.query_json),
            "query_digest": hashlib.sha256(self.query_json.encode("utf-8")).hexdigest(),
            "request_digest": self.request_digest,
            "outcome": self.outcome,
            "acquired_at_start": self.acquired_at_start,
            "acquired_at_end": self.acquired_at_end,
            "evidence_kind": self.evidence_kind,
            "evidence_sha256": self.evidence_sha256,
            "http_status": self.http_status,
            "source_available_at": self.source_available_at,
            "source_available_at_status": self.source_available_at_status,
            "source_revision_id": self.source_revision_id,
            "source_revision_status": self.source_revision_status,
            "row_dates": list(self.row_dates),
            "source_row_sha256": list(self.source_row_sha256),
            "normalized_row_set_sha256": self.normalized_row_set_sha256,
            "coverage_observation": self.coverage_observation,
            "rights_status": self.rights_status,
            "error_code": self.error_code,
            "error_type": self.error_type,
        }

    @property
    def content_digest(self) -> str:
        return hashlib.sha256(canonical_json_bytes(self.as_dict())).hexdigest()

    def verify(
        self,
        *,
        provider_id: str | None = None,
        symbol: str | None = None,
        begin_date: str | None = None,
        end_date: str | None = None,
        adjustment: str | None = None,
    ) -> None:
        if self.schema_id != HISTORICAL_SOURCE_RECEIPT_SCHEMA:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SCHEMA_INVALID")
        if self.provider_id == "TUSHARE":
            _validate_tushare_receipt_shape(self)
        elif self.provider_id == "IFIND":
            _validate_ifind_receipt_shape(self)
        try:
            begin = _iso_date(self.begin_date, "begin_date")
            end = _iso_date(self.end_date, "end_date")
            query = json.loads(self.query_json)
        except (TypeError, ValueError) as exc:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID") from exc
        if (
            type(query) is not dict or begin > end or self.adjustment not in _ADJUSTMENTS
            or self.provider_id not in _PROVIDERS
            or type(self.provider_contract_id) is not str or not self.provider_contract_id
            or type(self.adapter_version) is not str or not self.adapter_version
            or type(self.upstream) is not str or not self.upstream
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID")
        if self.provider_id == "IFIND" and canonical_json_bytes(query).decode("utf-8") != self.query_json:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_BINDING_INVALID")
        symbol_match = _SYMBOL.fullmatch(self.symbol) if type(self.symbol) is str else None
        if symbol_match is None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "symbol")
        expected_instrument = f"CN.{_symbol_exchange(self.provider_id, symbol_match)}.{symbol_match.group('code')}"
        if self.instrument_id != expected_instrument:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_INVALID", "instrument_id")
        _validate_query_binding(
            self.provider_id, query, symbol=self.symbol,
            begin_date=begin, end_date=end, adjustment=self.adjustment,
            provider_contract_id=self.provider_contract_id,
        )
        expected_request_digest = hashlib.sha256(canonical_json_bytes(_request_body(
            provider_id=self.provider_id,
            provider_contract_id=self.provider_contract_id,
            adapter_version=self.adapter_version,
            upstream=self.upstream,
            symbol=self.symbol,
            instrument_id=self.instrument_id,
            begin_date=begin,
            end_date=end,
            adjustment=self.adjustment,
            query=query,
        ))).hexdigest()
        if expected_request_digest != self.request_digest:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REQUEST_HASH_INVALID")
        if self.evidence_bytes is None:
            if self.evidence_sha256 is not None or self.evidence_kind != "NO_RESPONSE_BYTES":
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_HASH_INVALID")
        elif hashlib.sha256(self.evidence_bytes).hexdigest() != self.evidence_sha256:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_HASH_INVALID")
        acquired_start = _timestamp(self.acquired_at_start, "acquired_at_start")
        acquired_end = _timestamp(self.acquired_at_end, "acquired_at_end")
        assert acquired_start is not None and acquired_end is not None
        if datetime.fromisoformat(acquired_end) < datetime.fromisoformat(acquired_start):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_TIME_INVALID", "acquired_interval")
        if self.http_status is not None and (
            type(self.http_status) is not int or not 100 <= self.http_status <= 599
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_HTTP_STATUS_INVALID")
        if self.outcome not in SOURCE_OUTCOMES:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_OUTCOME_INVALID")
        if any(_iso_date(day, "row_date") != day for day in self.row_dates):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID")
        if len(set(self.row_dates)) != len(self.row_dates) or len(self.source_row_sha256) != len(self.row_dates):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID")
        if any(type(item) is not str or _SHA256.fullmatch(item) is None for item in self.source_row_sha256):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID")
        if self.normalized_row_set_sha256 is not None and (
            type(self.normalized_row_set_sha256) is not str
            or _SHA256.fullmatch(self.normalized_row_set_sha256) is None
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_HASH_INVALID")
        if self.outcome == "SUCCESS":
            if not self.row_dates or self.normalized_row_set_sha256 is None:
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SUCCESS_SHAPE_INVALID")
            if any(day < begin or day > end for day in self.row_dates):
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ROW_OUT_OF_RANGE")
        elif self.outcome == "EMPTY_RESPONSE":
            if self.row_dates or self.normalized_row_set_sha256 is not None:
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EMPTY_SHAPE_INVALID")
        elif (self.normalized_row_set_sha256 is not None
              or (self.row_dates and self.provider_id != "IFIND")):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID")
        if self.outcome not in {"SUCCESS", "EMPTY_RESPONSE"} and (
            type(self.error_code) is not str or not self.error_code
            or type(self.error_type) is not str or not self.error_type
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID", "error")
        _timestamp(self.source_available_at, "source_available_at", optional=True)
        if self.source_revision_id is not None and (
            type(self.source_revision_id) is not str or not self.source_revision_id
        ):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REVISION_INVALID")
        if self.source_available_at_status != ("SOURCE_PROVIDED" if self.source_available_at is not None else "UNKNOWN"):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_TIME_STATUS_INVALID")
        if self.source_revision_status != ("SOURCE_PROVIDED" if self.source_revision_id is not None else "UNKNOWN"):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_REVISION_STATUS_INVALID")
        if self.rights_status != "RIGHTS_UNKNOWN":
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RIGHTS_STATUS_INVALID")
        if hashlib.sha256(self.query_json.encode("utf-8")).hexdigest() != self.as_dict()["query_digest"]:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_QUERY_HASH_INVALID")
        if provider_id is not None and provider_id != self.provider_id:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
        if symbol is not None and symbol != self.symbol:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SCOPE_MISMATCH")
        if begin_date is not None and _iso_date(begin_date, "begin_date") != self.begin_date:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RANGE_MISMATCH")
        if end_date is not None and _iso_date(end_date, "end_date") != self.end_date:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RANGE_MISMATCH")
        if adjustment is not None and adjustment != self.adjustment:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_ADJUSTMENT_MISMATCH")
        if self.provider_id == "TUSHARE":
            _validate_tushare_daily_evidence(self)
        elif self.provider_id == "IFIND":
            _validate_ifind_daily_evidence(self)


def _validate_tushare_receipt_shape(receipt: HistoricalSourceFetchReceipt) -> None:
    """This extension records only the original successful raw daily API."""
    if (
        receipt.provider_id != "TUSHARE"
        or receipt.provider_contract_id != "tushare_daily_history"
        or receipt.adapter_version != "AQN-TUSHARE-DAILY/1"
        or receipt.upstream != "TUSHARE_PRO"
        or type(receipt.symbol) is not str
        or _SYMBOL.fullmatch(receipt.symbol) is None
        or receipt.adjustment != "raw"
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
    if (
        receipt.evidence_kind != "HTTP_RESPONSE_BYTES"
        or type(receipt.evidence_bytes) is not bytes
        or not 0 < len(receipt.evidence_bytes) <= _TUSHARE_MAX_BODY_BYTES
        or type(receipt.http_status) is not int or not 200 <= receipt.http_status < 300
        or receipt.outcome not in {"SUCCESS", "EMPTY_RESPONSE"}
        or receipt.error_code is not None or receipt.error_type is not None
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID")
    if (
        receipt.source_available_at is not None or receipt.source_available_at_status != "UNKNOWN"
        or receipt.source_revision_id is not None or receipt.source_revision_status != "UNKNOWN"
        or receipt.rights_status != "RIGHTS_UNKNOWN"
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_TIME_STATUS_INVALID")
    if receipt.outcome == "EMPTY_RESPONSE" and receipt.normalized_row_set_sha256 is not None:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EMPTY_SHAPE_INVALID")


def _tushare_cache_projection(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Use the existing configured-history/cache float projection exactly."""
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
    result = []
    try:
        for row in rows:
            if not isinstance(row, Mapping):
                raise ValueError
            item = {"date": _iso_date(row.get("date"), "row_date")}
            for field in _CACHE_VALUE_FIELDS:
                value = row[field]
                if type(value) not in (int, float, Decimal):
                    raise ValueError
                item[field] = float(value)
                if not math.isfinite(item[field]):
                    raise ValueError
            if "provider_id" in row and row["provider_id"] != "TUSHARE":
                raise ValueError
            result.append(item)
    except (KeyError, TypeError, ValueError, OverflowError):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID") from None
    return result


def _validate_tushare_daily_evidence(receipt: HistoricalSourceFetchReceipt) -> None:
    _validate_tushare_receipt_shape(receipt)
    from aq_next.data.tushare_history import parse_tushare_daily_response

    try:
        parsed = parse_tushare_daily_response(
            receipt.evidence_bytes,
            symbol=receipt.instrument_id.split(".")[2] + "." + receipt.instrument_id.split(".")[1],
            start=receipt.begin_date, end=receipt.end_date, retrieved_at=receipt.acquired_at_end,
        )
        projected = _tushare_cache_projection(parsed["rows"])
        dates = tuple(row["date"] for row in projected)
        hashes = tuple(parsed["source_row_sha256"])
    except Exception:
        # Never expose response fields or source error messages through a cold
        # cache failure. The pure parser also performs the original body scan.
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_EVIDENCE_INVALID") from None
    if dates != receipt.row_dates or hashes != receipt.source_row_sha256:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_ROW_BINDING_INVALID")
    expected_outcome = "SUCCESS" if projected else "EMPTY_RESPONSE"
    expected_digest = cache_row_set_sha256(
        projected, symbol=receipt.symbol, adjustment="raw",
    ) if projected else None
    if receipt.outcome != expected_outcome or receipt.normalized_row_set_sha256 != expected_digest:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")


def validate_tushare_daily_receipt(
    receipt: HistoricalSourceFetchReceipt,
    rows: Sequence[Mapping[str, Any]] | None = None,
) -> None:
    """Reparse original bytes and optionally bind the incoming cache rows.

    Existing cached successes are intentionally not the comparison target:
    a new response can legitimately be retained as CONFLICT_IGNORED.
    """
    if type(receipt) is not HistoricalSourceFetchReceipt or receipt.provider_id != "TUSHARE":
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
    receipt.verify()
    if rows is not None:
        projected = _tushare_cache_projection(rows)
        if tuple(row["date"] for row in projected) != receipt.row_dates:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
        digest = cache_row_set_sha256(
            projected, symbol=receipt.symbol, adjustment="raw",
        ) if projected else None
        if digest != receipt.normalized_row_set_sha256:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")


def _validate_ifind_receipt_shape(receipt: HistoricalSourceFetchReceipt) -> None:
    """Official OHLC response evidence never qualifies unknown volume units."""
    symbol_match = _SYMBOL.fullmatch(receipt.symbol) if type(receipt.symbol) is str else None
    if (
        receipt.provider_id != "IFIND"
        or (receipt.provider_contract_id, receipt.adapter_version, receipt.upstream) not in {
            ("ifind_daily_history", "AQN-IFIND-DAILY/1", "THS_QUANTAPI_CMD_HISTORY_QUOTATION"),
            ("ifind_history_data", "AQN-IFIND-HISTORY-DATA/1", "THS_QUANTAPI_HISTORY_DATA"),
        }
        or symbol_match is None
        or _symbol_exchange("IFIND", symbol_match) not in {"SH", "SZ"}
        or receipt.adjustment != "raw"
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
    if (
        receipt.evidence_kind != "HTTP_RESPONSE_BYTES"
        or type(receipt.evidence_bytes) is not bytes
        or not 0 < len(receipt.evidence_bytes) <= _IFIND_MAX_BODY_BYTES
        or type(receipt.http_status) is not int or not 200 <= receipt.http_status < 300
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_INVALID")
    if (
        receipt.source_available_at is not None or receipt.source_available_at_status != "UNKNOWN"
        or receipt.source_revision_id is not None or receipt.source_revision_status != "UNKNOWN"
        or receipt.rights_status != "RIGHTS_UNKNOWN"
    ):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_TIME_STATUS_INVALID")
    if receipt.normalized_row_set_sha256 is not None:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID")
    if receipt.outcome == "SCHEMA_ERROR":
        if (not receipt.row_dates
                or receipt.error_code != "IFIND_VOLUME_AMOUNT_UNVERIFIED"
                or receipt.error_type != "UNVERIFIED_UNITS"
                or receipt.coverage_observation != "RESPONSE_NOT_QUALIFIED"):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_FAILURE_SHAPE_INVALID")
    elif receipt.outcome == "EMPTY_RESPONSE":
        if (receipt.row_dates or receipt.source_row_sha256
                or receipt.error_code is not None or receipt.error_type is not None
                or receipt.coverage_observation != "EMPTY_RESPONSE_OBSERVED"):
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EMPTY_SHAPE_INVALID")
    else:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_OUTCOME_INVALID")


def _ifind_row_projection(rows: Sequence[Mapping[str, Any]]) -> list[dict[str, Any]]:
    """Keep original OHLC precision and require explicitly unavailable units."""
    if not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
    result = []
    try:
        for row in rows:
            if not isinstance(row, Mapping):
                raise ValueError
            if row["volume"] is not None or row["amount"] is not None:
                raise ValueError
            if "provider_id" in row and row["provider_id"] != "IFIND":
                raise ValueError
            item = {"date": _iso_date(row.get("date"), "row_date"), "volume": None, "amount": None}
            for field in ("open", "high", "low", "close"):
                value = row[field]
                if type(value) not in (int, float, Decimal):
                    raise ValueError
                if (not Decimal(str(value)).is_finite()) or value <= 0:
                    raise ValueError
                item[field] = value
            result.append(item)
    except (KeyError, TypeError, ValueError, ArithmeticError):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID") from None
    return result


def _validate_ifind_daily_evidence(receipt: HistoricalSourceFetchReceipt) -> list[dict[str, Any]]:
    _validate_ifind_receipt_shape(receipt)
    from aq_next.data.ifind_history import parse_ifind_daily_response

    try:
        parsed = parse_ifind_daily_response(
            receipt.evidence_bytes,
            symbol=receipt.instrument_id.split(".")[2] + "." + receipt.instrument_id.split(".")[1],
            start=receipt.begin_date, end=receipt.end_date, retrieved_at=receipt.acquired_at_end,
            history_protocol=("history_data" if receipt.provider_contract_id == "ifind_history_data"
                              else "cmd_history_quotation"),
        )
        projected = _ifind_row_projection(parsed["rows"])
        dates = tuple(row["date"] for row in projected)
        hashes = tuple(parsed["source_row_sha256"])
    except Exception:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_EVIDENCE_INVALID") from None
    if dates != receipt.row_dates or hashes != receipt.source_row_sha256:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_ROW_BINDING_INVALID")
    if receipt.outcome != ("SCHEMA_ERROR" if projected else "EMPTY_RESPONSE"):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_OUTCOME_INVALID")
    return projected


def validate_ifind_daily_receipt(
    receipt: HistoricalSourceFetchReceipt,
    rows: Sequence[Mapping[str, Any]] | None = None,
) -> None:
    """Reparse official response bytes without granting cache admission.

    Optional rows may be the original Decimal OHLC or the configured service's
    float projection. Volume and amount must remain explicitly unavailable.
    """
    if type(receipt) is not HistoricalSourceFetchReceipt or receipt.provider_id != "IFIND":
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_SOURCE_MISMATCH")
    receipt.verify()
    if rows is None:
        return
    incoming = _ifind_row_projection(rows)
    expected = _validate_ifind_daily_evidence(receipt)
    if len(incoming) != len(expected):
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
    for actual, original in zip(incoming, expected):
        if actual["date"] != original["date"]:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
        for field in ("open", "high", "low", "close"):
            source_value = original[field]
            if type(actual[field]) is float:
                # Match only the existing configured projection; source hashes
                # above still bind the original precision and JSON types.
                try:
                    source_value = float(source_value)
                except (OverflowError, ValueError):
                    raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID") from None
                if not math.isfinite(source_value):
                    raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")
            if actual[field] != source_value:
                raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CACHE_BINDING_INVALID")


def verify_chain_record(
    *,
    sequence: int,
    previous_digest: str | None,
    receipt_json: str,
    evidence_bytes: bytes | None,
    evidence_sha256: str | None,
    receipt_digest: str,
    expected_sequence: int,
    expected_previous_digest: str | None,
    row_links_json: str = "[]",
) -> dict[str, Any]:
    """Verify one durable chain envelope without performing any source I/O."""
    if sequence != expected_sequence or previous_digest != expected_previous_digest:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CHAIN_SEQUENCE_INVALID")
    try:
        body = json.loads(receipt_json)
    except (TypeError, ValueError) as exc:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID") from exc
    if canonical_json_bytes(body).decode("utf-8") != receipt_json:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID")
    try:
        row_links = json.loads(row_links_json)
    except (TypeError, ValueError) as exc:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID", "row_links") from exc
    if type(row_links) is not list or canonical_json_bytes(row_links).decode("utf-8") != row_links_json:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_RECORD_INVALID", "row_links")
    if body.get("evidence_sha256") != evidence_sha256:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_HASH_INVALID")
    if evidence_bytes is None:
        if evidence_sha256 is not None:
            raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_HASH_INVALID")
    elif hashlib.sha256(evidence_bytes).hexdigest() != evidence_sha256:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_EVIDENCE_HASH_INVALID")
    envelope = {
        "schema_id": SOURCE_RECEIPT_CHAIN_SCHEMA,
        "sequence": sequence,
        "previous_digest": previous_digest,
        "receipt": body,
        "row_links": row_links,
    }
    actual = hashlib.sha256(canonical_json_bytes(envelope)).hexdigest()
    if actual != receipt_digest:
        raise HistoricalSourceReceiptError("HISTORICAL_RECEIPT_CHAIN_DIGEST_INVALID")
    return body


__all__ = [
    "HISTORICAL_SOURCE_RECEIPT_SCHEMA",
    "SOURCE_EVIDENCE_KINDS",
    "SOURCE_OUTCOMES",
    "HistoricalSourceFetchReceipt",
    "HistoricalSourceReceiptError",
    "cache_row_set_sha256",
    "canonical_json_bytes",
    "canonical_source_rows_bytes",
    "_json_value",
    "verify_chain_record",
    "validate_tushare_daily_receipt",
    "validate_ifind_daily_receipt",
]
