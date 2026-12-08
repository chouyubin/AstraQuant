"""Strict, non-authorizing parser for the HiThink Finance REST contract.

This module does not perform network I/O and does not make a response eligible
for Paper execution.  It only binds one historical-price request to the exact
response bytes and converts the documented fields into bounded values.  A
later budgeted transport and trusted clock capability must establish dispatch,
account, cost, TLS origin, pagination, and acquisition-time evidence.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from types import MappingProxyType
from typing import Any, Mapping
from urllib.parse import urlencode
from zoneinfo import ZoneInfo


PROVIDER_ID = "HITHINK_FINANCE_API"
CONTRACT_ID = (
    "HITHINK-FINANCE-REST/4144c664/endpoints-prices@sha256:"
    "ba5d28a3078c63c7bbc46e8c96e84befbb9be720c1d0673aa5dfefc1ed6eaff9"
)
BASE_URL = "https://fuyao.aicubes.cn"
HISTORICAL_PRICE_PATH = "/api/a-share/prices/historical"
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_BARS = 4096
MAX_TIMESTAMP_MS = 253402300799999
_THSCODE = re.compile(r"^[0-9]{6}\.(SH|SZ)$")
_REQUEST_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_SHANGHAI = ZoneInfo("Asia/Shanghai")


class HithinkContractError(ValueError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _millis(value: datetime, field: str) -> int:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise HithinkContractError("HITHINK_TIME_INVALID", f"{field} must be timezone-aware")
    normalized = value.astimezone(timezone.utc)
    if normalized.microsecond % 1000:
        raise HithinkContractError("HITHINK_TIME_INVALID", f"{field} must have millisecond precision")
    try:
        return int(normalized.timestamp() * 1000)
    except (OSError, OverflowError, ValueError) as exc:
        raise HithinkContractError("HITHINK_TIME_INVALID", field) from exc


def _ten_year_limit(value: datetime) -> datetime:
    if value.year > 9989:
        return datetime.max.replace(tzinfo=value.tzinfo)
    try:
        return value.replace(year=value.year + 10)
    except ValueError:
        return value.replace(year=value.year + 10, day=28)


@dataclass(frozen=True)
class HistoricalPriceRequest:
    thscode: str
    start: datetime
    end: datetime
    adjust: str = "none"

    def __post_init__(self) -> None:
        if type(self.thscode) is not str or _THSCODE.fullmatch(self.thscode) is None:
            raise HithinkContractError("HITHINK_THSCODE_INVALID")
        if self.adjust not in {"none", "forward", "backward"}:
            raise HithinkContractError("HITHINK_ADJUST_INVALID")
        start_ms, end_ms = _millis(self.start, "start"), _millis(self.end, "end")
        if start_ms < 0 or end_ms > MAX_TIMESTAMP_MS or start_ms > end_ms:
            raise HithinkContractError("HITHINK_WINDOW_INVALID", "start is after end")
        if self.end > _ten_year_limit(self.start):
            raise HithinkContractError("HITHINK_WINDOW_TOO_LARGE")

    def canonical(self) -> Mapping[str, object]:
        return MappingProxyType(
            {
                "contract_id": CONTRACT_ID,
                "provider_id": PROVIDER_ID,
                "base_url": BASE_URL,
                "method": "GET",
                "path": HISTORICAL_PRICE_PATH,
                "thscode": self.thscode,
                "interval": "1d",
                "start": _millis(self.start, "start"),
                "end": _millis(self.end, "end"),
                "adjust": self.adjust,
                "offset": 0,
            }
        )

    @property
    def digest(self) -> str:
        raw = json.dumps(
            dict(self.canonical()), ensure_ascii=True, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    @property
    def path_and_query(self) -> str:
        body = self.canonical()
        query = urlencode(
            {
                "thscode": body["thscode"],
                "interval": body["interval"],
                "start": body["start"],
                "end": body["end"],
                "adjust": body["adjust"],
                "offset": body["offset"],
            }
        )
        return f"{HISTORICAL_PRICE_PATH}?{query}"


@dataclass(frozen=True)
class HistoricalPriceBar:
    date_ms: int
    open_price: Decimal
    high_price: Decimal
    low_price: Decimal
    close_price: Decimal
    volume: int
    turnover: Decimal


@dataclass(frozen=True)
class HistoricalPriceResponse:
    request_digest: str
    request_id: str
    series_latest_effective_ms: int
    payload_hash: str
    bars: tuple[HistoricalPriceBar, ...]
    completeness: str = "UNKNOWN"

    @property
    def empty(self) -> bool:
        return not self.bars

    @property
    def paper_data_eligible(self) -> bool:
        return False


def _pairs(values: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in values:
        if key in result:
            raise HithinkContractError("HITHINK_DUPLICATE_JSON_KEY", key)
        result[key] = value
    return result


def _constant(value: str) -> None:
    raise HithinkContractError("HITHINK_NUMBER_INVALID", value)


def _exact_keys(
    value: object,
    expected: set[str],
    path: str,
    *,
    optional: set[str] | frozenset[str] = frozenset(),
) -> dict[str, Any]:
    allowed = expected | set(optional)
    if (
        type(value) is not dict
        or not expected.issubset(value)
        or not set(value).issubset(allowed)
    ):
        raise HithinkContractError("HITHINK_STRUCTURE_INVALID", path)
    return value


def _integer(
    value: object, field: str, *, minimum: int = 0, maximum: int | None = None,
) -> int:
    if type(value) is not int or value < minimum or (maximum is not None and value > maximum):
        raise HithinkContractError("HITHINK_INTEGER_INVALID", field)
    return value


def _decimal(value: object, field: str, *, positive: bool) -> Decimal:
    if type(value) not in {int, Decimal}:
        raise HithinkContractError("HITHINK_NUMBER_INVALID", field)
    try:
        parsed = Decimal(value)
    except (InvalidOperation, ValueError) as exc:
        raise HithinkContractError("HITHINK_NUMBER_INVALID", field) from exc
    if not parsed.is_finite() or (parsed <= 0 if positive else parsed < 0):
        raise HithinkContractError("HITHINK_NUMBER_INVALID", field)
    integer_digits = 1 if parsed == 0 else max(1, parsed.adjusted() + 1)
    if (
        len(parsed.as_tuple().digits) > 38
        or integer_digits > 38
        or max(0, -parsed.as_tuple().exponent) > 12
    ):
        raise HithinkContractError("HITHINK_NUMBER_INVALID", field)
    return parsed


def parse_historical_price_response(
    request: HistoricalPriceRequest, payload: bytes,
) -> HistoricalPriceResponse:
    """Parse exact response bytes without granting source or clock authority."""
    if type(request) is not HistoricalPriceRequest:
        raise HithinkContractError("HITHINK_REQUEST_TYPE_INVALID")
    if type(payload) is not bytes or not payload or len(payload) > MAX_RESPONSE_BYTES:
        raise HithinkContractError("HITHINK_RESPONSE_SIZE_INVALID")
    try:
        document = json.loads(
            payload.decode("utf-8", errors="strict"),
            object_pairs_hook=_pairs,
            parse_float=Decimal,
            parse_int=int,
            parse_constant=_constant,
        )
    except HithinkContractError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError, ValueError, InvalidOperation) as exc:
        raise HithinkContractError("HITHINK_JSON_INVALID") from exc
    envelope = _exact_keys(document, {"code", "message", "request_id", "data"}, "envelope")
    if type(envelope["code"]) is not int:
        raise HithinkContractError("HITHINK_CODE_INVALID")
    if envelope["code"] != 0:
        raise HithinkContractError("HITHINK_UPSTREAM_ERROR", str(envelope["code"]))
    if type(envelope["message"]) is not str:
        raise HithinkContractError("HITHINK_MESSAGE_INVALID")
    request_id = envelope["request_id"]
    if type(request_id) is not str or _REQUEST_ID.fullmatch(request_id) is None:
        raise HithinkContractError("HITHINK_REQUEST_ID_INVALID")
    request_body = request.canonical()
    data = _exact_keys(
        envelope["data"],
        {"timestamp", "item"},
        "data",
        optional={"thscode", "interval", "adjust"},
    )
    expected_echoes = {
        "thscode": request_body["thscode"],
        "interval": request_body["interval"],
        "adjust": request_body["adjust"],
    }
    for field, expected in expected_echoes.items():
        if field in data and (type(data[field]) is not str or data[field] != expected):
            raise HithinkContractError("HITHINK_REQUEST_ECHO_MISMATCH", field)
    ready_ms = _integer(
        data["timestamp"], "data.timestamp", minimum=1, maximum=MAX_TIMESTAMP_MS
    )
    items = data["item"]
    if type(items) is not list or len(items) > MAX_BARS:
        raise HithinkContractError("HITHINK_BAR_COUNT_INVALID")
    bars: list[HistoricalPriceBar] = []
    seen_dates: set[int] = set()
    for index, raw in enumerate(items):
        item = _exact_keys(
            raw,
            {"date_ms", "open_price", "high_price", "low_price", "close_price", "volume", "turnover"},
            f"data.item[{index}]",
        )
        date_ms = _integer(
            item["date_ms"], f"data.item[{index}].date_ms",
            minimum=1, maximum=MAX_TIMESTAMP_MS,
        )
        try:
            date_in_shanghai = datetime.fromtimestamp(
                date_ms / 1000, timezone.utc
            ).astimezone(_SHANGHAI)
        except (OSError, OverflowError, ValueError) as exc:
            raise HithinkContractError("HITHINK_BAR_TIME_INVALID", str(index)) from exc
        if (
            date_in_shanghai.timetz().replace(tzinfo=None) != time(0)
            or date_ms < request_body["start"]
            or date_ms > request_body["end"]
            or date_ms in seen_dates
            or date_ms > ready_ms
        ):
            raise HithinkContractError("HITHINK_BAR_TIME_INVALID", str(index))
        seen_dates.add(date_ms)
        open_price = _decimal(item["open_price"], "open_price", positive=True)
        high_price = _decimal(item["high_price"], "high_price", positive=True)
        low_price = _decimal(item["low_price"], "low_price", positive=True)
        close_price = _decimal(item["close_price"], "close_price", positive=True)
        if low_price > min(open_price, close_price) or high_price < max(open_price, close_price) or low_price > high_price:
            raise HithinkContractError("HITHINK_OHLC_INVALID", str(index))
        volume_value = _decimal(item["volume"], "volume", positive=False)
        if volume_value != volume_value.to_integral_value() or volume_value > Decimal("1000000000000000"):
            raise HithinkContractError("HITHINK_VOLUME_INVALID", str(index))
        bars.append(
            HistoricalPriceBar(
                date_ms,
                open_price,
                high_price,
                low_price,
                close_price,
                int(volume_value),
                _decimal(item["turnover"], "turnover", positive=False),
            )
        )
    return HistoricalPriceResponse(
        request.digest,
        request_id,
        ready_ms,
        hashlib.sha256(payload).hexdigest(),
        tuple(bars),
    )


__all__ = [
    "BASE_URL",
    "CONTRACT_ID",
    "HISTORICAL_PRICE_PATH",
    "HithinkContractError",
    "HistoricalPriceBar",
    "HistoricalPriceRequest",
    "HistoricalPriceResponse",
    "PROVIDER_ID",
    "parse_historical_price_response",
]
