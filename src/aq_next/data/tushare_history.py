"""Bounded raw daily-history and adjustment-factor access to TuShare Pro.

The token is accepted only through the protected runtime credential binding.
This module does not load settings, persist credentials, or grant Paper or
execution authority to the returned research data.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from collections import deque
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, DecimalException, localcontext
import hashlib
import json
import math
import re
import socket
import ssl
from threading import Lock
from time import monotonic
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import unquote, urlsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener


PROVIDER_ID = "TUSHARE"
UPSTREAM = "TUSHARE_PRO"
PROVIDER_CONTRACT_ID = "tushare_daily_history"
DAILY_ADAPTER_VERSION = "AQN-TUSHARE-DAILY/1"
API_ENDPOINT = "https://api.tushare.pro"
API_NAME = "daily"
API_FIELDS = ("ts_code", "trade_date", "open", "high", "low", "close", "vol", "amount")
ADJ_FACTOR_API_NAME = "adj_factor"
ADJ_FACTOR_FIELDS = ("ts_code", "trade_date", "adj_factor")
ADJ_FACTOR_CONTRACT_ID = "tushare_adj_factor"
STOCK_BASIC_API_NAME = "stock_basic"
STOCK_BASIC_FIELDS = (
    "ts_code", "symbol", "name", "market", "exchange", "list_status",
    "list_date", "delist_date",
)
STOCK_BASIC_CONTRACT_ID = "tushare_stock_basic"
_STOCK_BASIC_EXCHANGE_SUFFIX = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}

MAX_TIMEOUT_SECONDS = 60
DEFAULT_TIMEOUT_SECONDS = 20
MAX_RESPONSE_BYTES = 4 * 1024 * 1024
MAX_ROWS_PER_REQUEST = 6000
MAX_TOTAL_ROWS = 9000
MAX_RANGE_DAYS = 30 * 366
SEGMENT_DAYS = 5 * 366
MAX_SEGMENTS = 6
MAX_LOCAL_CALLS_PER_MINUTE = 480
MAX_STOCK_BASIC_CALLS_PER_MINUTE = 50
_RATE_WINDOW_SECONDS = 60.0

_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_ISO_DATE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_PROVIDER_DATE = re.compile(r"^[0-9]{8}$")
_DECIMAL_TEXT = re.compile(r"^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")
_RATE_LIMIT_TERMS = (
    "每分钟", "频次", "频率", "限流", "请求过快", "调用过于频繁", "访问过于频繁",
    "超过调用", "调用次数", "rate limit", "too many", "throttl", "quota exceeded",
)
_RATE_LIMIT_LOCK = Lock()
_RATE_LIMIT_CALLS: deque[float] = deque()
_MAX_RESPONSE_DEPTH = 32
_MAX_RESPONSE_NODES = 100_000
_RESPONSE_SECRET_KEYS = frozenset({
    "auth", "authentication", "authorization", "proxyauthorization",
    "token", "accesstoken", "refreshtoken", "idtoken", "authtoken", "bearertoken",
    "password", "passwd", "pwd", "secret", "clientsecret", "credential", "credentials",
    "cookie", "setcookie", "session", "sessionid", "sessiontoken", "signature", "sig",
    "key", "apikey", "accesskey", "secretkey", "privatekey",
})
_RESPONSE_AUTH_VALUE = re.compile(
    r"\b(?:bearer|basic)\s+[A-Za-z0-9+/._~=-]+"
    r"|\b(?:authorization|proxy-authorization)\s*[:=]\s*\S+"
    r"|(?<![A-Za-z0-9_-])eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"
    r"|\b(?:sk-[A-Za-z0-9_-]{16,}|sk_(?:live|test)_[A-Za-z0-9]{8,}"
    r"|gh[pousr]_[A-Za-z0-9]{16,}|github_pat_[A-Za-z0-9_]{16,}|AKIA[0-9A-Z]{16})\b",
    re.I,
)
_RESPONSE_URL = re.compile(
    r"(?:[A-Za-z][A-Za-z0-9+.-]*://|(?:https?|file|ftp|data):|www\.)[^\s<>\"']+", re.I,
)


class TushareHistoryError(RuntimeError):
    """Safe provider adapter error with a stable, non-secret code."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True, slots=True)
class TushareTransportResponse:
    """Small injectable transport result used by controlled tests."""

    status_code: int
    headers: Mapping[str, str]
    body: bytes


class _TransportTimeout(Exception):
    pass


class _TransportFailure(Exception):
    pass


class _ResponseTooLarge(Exception):
    pass


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _read_bounded(response) -> bytes:
    raw = bytearray()
    while True:
        chunk = response.read(min(64 * 1024, MAX_RESPONSE_BYTES + 1 - len(raw)))
        if not chunk:
            break
        raw.extend(chunk)
        if len(raw) > MAX_RESPONSE_BYTES:
            raise _ResponseTooLarge()
    return bytes(raw)


def _default_transport(url: str, body: bytes, timeout: float) -> TushareTransportResponse:
    request = Request(
        url,
        data=body,
        headers={
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "Content-Type": "application/json; charset=utf-8",
        },
        method="POST",
    )
    opener = build_opener(
        ProxyHandler({}),
        HTTPSHandler(context=ssl.create_default_context()),
        _NoRedirectHandler(),
    )
    try:
        with opener.open(request, timeout=timeout) as response:
            return TushareTransportResponse(
                int(response.status),
                {},
                _read_bounded(response),
            )
    except HTTPError as response:
        # Do not follow redirects or read/error-log a body that might reflect
        # request details. Status alone is enough for safe classification.
        return TushareTransportResponse(int(response.code), {}, b"")
    except _ResponseTooLarge:
        raise
    except (socket.timeout, TimeoutError):
        raise _TransportTimeout() from None
    except URLError as exc:
        if isinstance(exc.reason, (socket.timeout, TimeoutError)):
            raise _TransportTimeout() from None
        raise _TransportFailure() from None
    except Exception:
        raise _TransportFailure() from None


def _reject_duplicate_object_keys(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _reject_json_constant(_value: str):
    raise ValueError("non-standard JSON number")


def _parse_json(raw: bytes) -> Any:
    if type(raw) is not bytes or len(raw) > MAX_RESPONSE_BYTES:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    try:
        return json.loads(
            raw.decode("utf-8"),
            parse_float=Decimal,
            object_pairs_hook=_reject_duplicate_object_keys,
            parse_constant=_reject_json_constant,
        )
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError, DecimalException, RecursionError):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None


def _provider_decimal(value: Any) -> Decimal:
    if type(value) is bool or value is None:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    try:
        if isinstance(value, Decimal):
            result = value
        elif type(value) is int:
            result = Decimal(value)
        elif type(value) is str and _DECIMAL_TEXT.fullmatch(value):
            result = Decimal(value)
        else:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    except (DecimalException, ValueError):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None
    decimal_tuple = result.as_tuple()
    if (
        not result.is_finite()
        or abs(result.adjusted()) > 30
        or len(decimal_tuple.digits) > 64
        or abs(decimal_tuple.exponent) > 64
    ):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    return result


def _provider_date(value: Any) -> date:
    if type(value) is not str or _PROVIDER_DATE.fullmatch(value) is None:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:8]))
    except ValueError:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None


def _parse_input_date(value: Any) -> date:
    if type(value) is not str or _ISO_DATE.fullmatch(value) is None:
        raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID") from None


def _rate_limited(message: Any) -> bool:
    if type(message) is not str:
        return False
    normalized = message.casefold()
    return any(term.casefold() in normalized for term in _RATE_LIMIT_TERMS)


def _reserve_api_call(max_calls_per_minute: int = MAX_LOCAL_CALLS_PER_MINUTE) -> None:
    """Apply a conservative process-wide rolling call budget without waiting."""
    now = monotonic()
    cutoff = now - _RATE_WINDOW_SECONDS
    if type(max_calls_per_minute) is not int or max_calls_per_minute < 1:
        raise TushareHistoryError("TUSHARE_RATE_LIMITED")
    with _RATE_LIMIT_LOCK:
        while _RATE_LIMIT_CALLS and _RATE_LIMIT_CALLS[0] <= cutoff:
            _RATE_LIMIT_CALLS.popleft()
        if len(_RATE_LIMIT_CALLS) >= max_calls_per_minute:
            raise TushareHistoryError("TUSHARE_RATE_LIMITED")
        _RATE_LIMIT_CALLS.append(now)


def _parse_binding(config: Mapping[str, Any], credentials: Mapping[str, Any]):
    if not isinstance(config, Mapping) or not isinstance(credentials, Mapping):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    if config.get("provider_id") != PROVIDER_ID:
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    if config.get("connection_mode") not in (None, "http"):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    if config.get("auth_mode") not in (None, "token"):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    endpoint = config.get("base_url")
    if type(endpoint) is not str or len(endpoint) > 2048:
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    try:
        parsed = urlsplit(endpoint.strip())
        port = parsed.port
    except ValueError:
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID") from None
    if (
        parsed.scheme.casefold() != "https"
        or parsed.hostname is None
        or parsed.hostname.casefold() != "api.tushare.pro"
        or port not in (None, 443)
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path not in ("", "/")
        or parsed.query
        or parsed.fragment
    ):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    timeout = config.get("timeout", DEFAULT_TIMEOUT_SECONDS)
    if type(timeout) not in (int, float):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    try:
        timeout_value = float(timeout)
    except (OverflowError, ValueError):
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID") from None
    if not math.isfinite(timeout_value) or not 1 <= timeout_value <= MAX_TIMEOUT_SECONDS:
        raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
    token = credentials.get("token")
    if (
        type(token) is not str
        or not token
        or len(token) > 4096
        or token != token.strip()
        or "\r" in token
        or "\n" in token
    ):
        raise TushareHistoryError("TUSHARE_CREDENTIALS_MISSING")
    try:
        encoded_token = token.encode("utf-8")
    except UnicodeEncodeError:
        raise TushareHistoryError("TUSHARE_CREDENTIALS_MISSING") from None
    if len(encoded_token) > 4096:
        raise TushareHistoryError("TUSHARE_CREDENTIALS_MISSING")
    return API_ENDPOINT, timeout_value, token


def _date_segments(start: date, end: date) -> tuple[tuple[date, date], ...]:
    segments = []
    current = start
    while current <= end:
        segment_end = min(end, current + timedelta(days=SEGMENT_DAYS - 1))
        segments.append((current, segment_end))
        current = segment_end + timedelta(days=1)
        if len(segments) > MAX_SEGMENTS:
            raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID")
    return tuple(segments)


def _safe_daily_response(raw: bytes, forbidden_values) -> Any:
    """Reject a whole unsafe response before returning rows or retaining bytes."""
    if (type(raw) is not bytes or not raw or len(raw) > MAX_RESPONSE_BYTES
            or type(forbidden_values) not in (tuple, list)
            or any(type(value) is not str or not value or len(value) > 4096
                   for value in forbidden_values)):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")

    def sensitive_text(value: str) -> bool:
        for _ in range(4):
            value.encode("utf-8", errors="strict")
            if (any(secret in value for secret in forbidden_values)
                    or _RESPONSE_AUTH_VALUE.search(value)
                    or _RESPONSE_URL.search(value) or value.startswith("/")):
                return True
            decoded = unquote(value, encoding="utf-8", errors="strict")
            if decoded == value:
                return False
            value = decoded
        return True  # Remaining encoding layers are not evidence of safety.

    try:
        if any(secret.encode("utf-8", errors="strict") in raw for secret in forbidden_values):
            raise TushareHistoryError("TUSHARE_RESPONSE_SENSITIVE_DATA")
        document = _parse_json(raw)
        pending, nodes = [(document, 0)], 0
        while pending:
            value, depth = pending.pop()
            nodes += 1
            if nodes > _MAX_RESPONSE_NODES or depth > _MAX_RESPONSE_DEPTH:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
            if type(value) is dict:
                for key, child in value.items():
                    normalized = re.sub(r"[^a-z0-9]", "", key.casefold())
                    if (normalized in _RESPONSE_SECRET_KEYS
                            or normalized.endswith(("token", "password", "secret", "credential",
                                                    "credentials", "authorization", "cookie",
                                                    "signature", "apikey", "accesskey", "privatekey"))
                            or sensitive_text(key)):
                        raise TushareHistoryError("TUSHARE_RESPONSE_SENSITIVE_DATA")
                    pending.append((child, depth + 1))
            elif type(value) is list:
                pending.extend((child, depth + 1) for child in value)
            elif type(value) is str:
                if sensitive_text(value):
                    raise TushareHistoryError("TUSHARE_RESPONSE_SENSITIVE_DATA")
            elif isinstance(value, Decimal):
                if not value.is_finite():
                    raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
                if any(secret in str(value) for secret in forbidden_values):
                    raise TushareHistoryError("TUSHARE_RESPONSE_SENSITIVE_DATA")
            elif type(value) is int:
                if any(secret in str(value) for secret in forbidden_values):
                    raise TushareHistoryError("TUSHARE_RESPONSE_SENSITIVE_DATA")
            elif value is not None and type(value) is not bool:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        return document
    except TushareHistoryError:
        raise
    except (UnicodeError, ValueError, TypeError, RecursionError, OverflowError, DecimalException):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None


def _daily_source_row_bytes(row: Mapping[str, Any]) -> bytes:
    """Hash original JSON number tokens separately from quoted numeric text.

    All daily row values have already passed their original field validators.
    Decimal must not be converted to a float or to a JSON string here.
    """
    parts = []
    for field in sorted(row):
        value = row[field]
        if isinstance(value, Decimal):
            encoded = str(value)
        elif type(value) in (str, int):
            encoded = json.dumps(value, ensure_ascii=False, allow_nan=False)
        else:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        parts.append(json.dumps(field, ensure_ascii=False) + ":" + encoded)
    return ("{" + ",".join(parts) + "}").encode("utf-8", errors="strict")


def parse_tushare_daily_response(
    raw: bytes, *, symbol: str, start: str, end: str, retrieved_at: str,
    forbidden_values=(),
) -> dict[str, Any]:
    """Pure original daily parser, shared by acquisition and cold evidence.

    The response contains its own ts_code/date and provider unit values. Local
    retrieval time is supplied by the caller and is never publication time.
    """
    if type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None:
        raise TushareHistoryError("TUSHARE_SYMBOL_INVALID")
    first, last = _parse_input_date(start), _parse_input_date(end)
    if first > last or (last - first).days + 1 > MAX_RANGE_DAYS:
        raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID")
    try:
        if type(retrieved_at) is not str or not retrieved_at or len(retrieved_at) > 128:
            raise ValueError
        fetched = datetime.fromisoformat(retrieved_at.replace("Z", "+00:00"))
        if fetched.tzinfo is None or fetched.utcoffset() != timedelta(0):
            raise ValueError
    except (ValueError, TypeError, OverflowError):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None
    body = _safe_daily_response(raw, forbidden_values)
    if type(body) is not dict or type(body.get("code")) is not int:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    if body["code"] != 0:
        if body["code"] == 429 or _rate_limited(body.get("msg")):
            raise TushareHistoryError("TUSHARE_RATE_LIMITED")
        raise TushareHistoryError("TUSHARE_PROVIDER_REJECTED")
    data = body.get("data")
    if type(data) is not dict:
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    fields, items = data.get("fields"), data.get("items")
    if (type(fields) is not list or any(type(field) is not str for field in fields)
            or len(fields) != len(set(fields)) or set(fields) != set(API_FIELDS)
            or type(items) is not list):
        raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
    if len(items) >= MAX_ROWS_PER_REQUEST:
        raise TushareHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
    rows_by_date, hashes_by_date = {}, {}
    for item in items:
        if type(item) is not list or len(item) != len(fields):
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        source_row = dict(zip(fields, item))
        if source_row.get("ts_code") != symbol:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        trade_date = _provider_date(source_row.get("trade_date"))
        if not first <= trade_date <= last or trade_date in rows_by_date:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        open_price = _provider_decimal(source_row.get("open"))
        high_price = _provider_decimal(source_row.get("high"))
        low_price = _provider_decimal(source_row.get("low"))
        close_price = _provider_decimal(source_row.get("close"))
        volume_lots = _provider_decimal(source_row.get("vol"))
        amount_thousand_yuan = _provider_decimal(source_row.get("amount"))
        if (min(open_price, high_price, low_price, close_price, volume_lots, amount_thousand_yuan) < 0
                or high_price < max(open_price, close_price)
                or low_price > min(open_price, close_price) or high_price < low_price):
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        with localcontext() as context:
            context.prec = 100
            volume_shares = volume_lots * Decimal(100)
            amount_yuan = amount_thousand_yuan * Decimal(1000)
        rows_by_date[trade_date] = {
            "date": trade_date.isoformat(), "open": open_price, "high": high_price,
            "low": low_price, "close": close_price, "volume": volume_shares,
            "amount": amount_yuan, "provider_id": PROVIDER_ID, "fetched_at": retrieved_at,
        }
        hashes_by_date[trade_date] = hashlib.sha256(_daily_source_row_bytes(source_row)).hexdigest()
    dates = sorted(rows_by_date)
    return {"rows": [rows_by_date[day] for day in dates],
            "source_row_sha256": tuple(hashes_by_date[day] for day in dates)}


class TushareHistoryAdapter:
    """Runtime-bound TuShare Pro raw daily reader.

    ``config`` and ``credentials`` are the in-memory values issued by the
    protected DataSourceSettings owner. ``transport`` exists for deterministic
    controlled tests and must return a TushareTransportResponse.
    """

    def __init__(
        self,
        config: Mapping[str, Any],
        credentials: Mapping[str, Any],
        *,
        transport: Callable[[str, bytes, float], TushareTransportResponse] | None = None,
    ) -> None:
        endpoint, timeout, token = _parse_binding(config, credentials)
        if transport is not None and not callable(transport):
            raise TushareHistoryError("TUSHARE_CONFIG_INVALID")
        self._endpoint = endpoint
        self._timeout = timeout
        self._token = token
        self._transport = transport or _default_transport

    def _request_rows(
        self,
        *,
        api_name: str,
        fields: tuple[str, ...],
        symbol: str,
        segment_start: date,
        segment_end: date,
    ) -> tuple[list[dict[str, Any]], str]:
        return self._request_table(
            api_name=api_name,
            fields=fields,
            params={
                "ts_code": symbol,
                "start_date": segment_start.strftime("%Y%m%d"),
                "end_date": segment_end.strftime("%Y%m%d"),
            },
        )

    def _request_table(
        self,
        *,
        api_name: str,
        fields: tuple[str, ...],
        params: Mapping[str, Any],
    ) -> tuple[list[dict[str, Any]], str]:
        request_body = json.dumps(
            {
                "api_name": api_name,
                "token": self._token,
                "params": dict(params),
                "fields": ",".join(fields),
            },
            ensure_ascii=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        try:
            _reserve_api_call(
                MAX_STOCK_BASIC_CALLS_PER_MINUTE
                if api_name == STOCK_BASIC_API_NAME
                else MAX_LOCAL_CALLS_PER_MINUTE
            )
            response = self._transport(self._endpoint, request_body, self._timeout)
        except TushareHistoryError:
            raise
        except _TransportTimeout:
            raise TushareHistoryError("TUSHARE_TIMEOUT") from None
        except _ResponseTooLarge:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None
        except (socket.timeout, TimeoutError):
            raise TushareHistoryError("TUSHARE_TIMEOUT") from None
        except Exception:
            raise TushareHistoryError("TUSHARE_REQUEST_FAILED") from None
        if not isinstance(response, TushareTransportResponse):
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        if type(response.status_code) is not int or not 100 <= response.status_code <= 599:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        if response.status_code == 429:
            raise TushareHistoryError("TUSHARE_RATE_LIMITED")
        if 300 <= response.status_code < 400:
            raise TushareHistoryError("TUSHARE_REDIRECT_REFUSED")
        if response.status_code in (408, 504):
            raise TushareHistoryError("TUSHARE_TIMEOUT")
        if response.status_code in (401, 403):
            raise TushareHistoryError("TUSHARE_PROVIDER_REJECTED")
        if not 200 <= response.status_code < 300:
            raise TushareHistoryError("TUSHARE_REQUEST_FAILED")
        fetched_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        body = _parse_json(response.body)
        if type(body) is not dict or type(body.get("code")) is not int:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        if body["code"] != 0:
            if body["code"] == 429 or _rate_limited(body.get("msg")):
                raise TushareHistoryError("TUSHARE_RATE_LIMITED")
            raise TushareHistoryError("TUSHARE_PROVIDER_REJECTED")
        data = body.get("data")
        if type(data) is not dict:
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        response_fields = data.get("fields")
        items = data.get("items")
        if (
            type(response_fields) is not list
            or any(type(field) is not str for field in response_fields)
            or len(response_fields) != len(set(response_fields))
            or set(response_fields) != set(fields)
            or type(items) is not list
        ):
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        if len(items) >= MAX_ROWS_PER_REQUEST:
            raise TushareHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
        if any(type(item) is not list or len(item) != len(response_fields) for item in items):
            raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
        return [dict(zip(response_fields, item)) for item in items], fetched_at

    def fetch_daily(
        self,
        symbol: str,
        start: str,
        end: str,
        adjust: str = "raw",
    ) -> dict[str, Any]:
        from aq_next.data.historical_source_receipts import (
            HistoricalSourceFetchReceipt, HistoricalSourceReceiptError,
            cache_row_set_sha256,
        )

        if type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None:
            raise TushareHistoryError("TUSHARE_SYMBOL_INVALID")
        if type(adjust) is not str or adjust != "raw":
            raise TushareHistoryError("TUSHARE_ADJUST_UNSUPPORTED")
        start_date = _parse_input_date(start)
        end_date = _parse_input_date(end)
        range_days = (end_date - start_date).days + 1
        if range_days < 1 or range_days > MAX_RANGE_DAYS:
            raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID")
        segments = _date_segments(start_date, end_date)

        retrieved_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        rows_by_date: dict[date, dict[str, Any]] = {}
        segment_receipts = []
        empty_segments = []
        source_fetch_receipts = []
        for segment_start, segment_end in segments:
            public_query = {
                "api_name": API_NAME,
                "params": {
                    "ts_code": symbol,
                    "start_date": segment_start.strftime("%Y%m%d"),
                    "end_date": segment_end.strftime("%Y%m%d"),
                },
                "fields": ",".join(API_FIELDS),
            }
            request_body = json.dumps(
                {
                    "api_name": public_query["api_name"],
                    "token": self._token,
                    "params": public_query["params"],
                    "fields": public_query["fields"],
                },
                ensure_ascii=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")
            try:
                _reserve_api_call()
                acquired_start = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
                response = self._transport(self._endpoint, request_body, self._timeout)
                acquired_end = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
            except TushareHistoryError:
                raise
            except _TransportTimeout:
                raise TushareHistoryError("TUSHARE_TIMEOUT") from None
            except _ResponseTooLarge:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None
            except (socket.timeout, TimeoutError):
                raise TushareHistoryError("TUSHARE_TIMEOUT") from None
            except Exception:
                raise TushareHistoryError("TUSHARE_REQUEST_FAILED") from None
            if not isinstance(response, TushareTransportResponse):
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
            if type(response.status_code) is not int or not 100 <= response.status_code <= 599:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
            if response.status_code == 429:
                raise TushareHistoryError("TUSHARE_RATE_LIMITED")
            if 300 <= response.status_code < 400:
                raise TushareHistoryError("TUSHARE_REDIRECT_REFUSED")
            if response.status_code in (408, 504):
                raise TushareHistoryError("TUSHARE_TIMEOUT")
            if response.status_code in (401, 403):
                raise TushareHistoryError("TUSHARE_PROVIDER_REJECTED")
            if not 200 <= response.status_code < 300:
                raise TushareHistoryError("TUSHARE_REQUEST_FAILED")
            parsed = parse_tushare_daily_response(
                response.body, symbol=symbol,
                start=segment_start.isoformat(), end=segment_end.isoformat(),
                retrieved_at=retrieved_at, forbidden_values=(self._token,),
            )
            segment_rows = parsed["rows"]
            if len(rows_by_date) + len(segment_rows) > MAX_TOTAL_ROWS:
                raise TushareHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
            for row in segment_rows:
                trade_date = date.fromisoformat(row["date"])
                if trade_date in rows_by_date:
                    raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
                rows_by_date[trade_date] = row
            segment_count = len(segment_rows)
            cache_rows = [{
                "date": row["date"],
                **{field: float(row[field]) for field in ("open", "high", "low", "close", "volume", "amount")},
            } for row in segment_rows]
            code, exchange = symbol.split(".")
            try:
                receipt = HistoricalSourceFetchReceipt.create(
                    provider_id=PROVIDER_ID, provider_contract_id=PROVIDER_CONTRACT_ID,
                    adapter_version=DAILY_ADAPTER_VERSION, upstream=UPSTREAM,
                    symbol=code, instrument_id=f"CN.{exchange}.{code}",
                    begin_date=segment_start.isoformat(), end_date=segment_end.isoformat(),
                    adjustment="raw", query=public_query,
                    outcome="SUCCESS" if segment_rows else "EMPTY_RESPONSE",
                    acquired_at_start=acquired_start, acquired_at_end=acquired_end,
                    evidence_kind="HTTP_RESPONSE_BYTES", evidence_bytes=response.body,
                    http_status=response.status_code,
                    row_dates=tuple(row["date"] for row in segment_rows),
                    source_row_sha256=parsed["source_row_sha256"],
                    normalized_row_set_sha256=(
                        cache_row_set_sha256(cache_rows, symbol=code, adjustment="raw")
                        if segment_rows else None
                    ),
                    rights_status="RIGHTS_UNKNOWN",
                )
            except HistoricalSourceReceiptError:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID") from None
            source_fetch_receipts.append(receipt)
            segment_receipts.append({
                "start": segment_start.isoformat(),
                "end": segment_end.isoformat(),
                "row_count": segment_count,
            })
            if segment_count == 0:
                empty_segments.append({
                    "start": segment_start.isoformat(),
                    "end": segment_end.isoformat(),
                })

        if not rows_by_date:
            raise TushareHistoryError("TUSHARE_DATA_EMPTY")
        return {
            "rows": [rows_by_date[day] for day in sorted(rows_by_date)],
            "source": {
                "provider_id": PROVIDER_ID,
                "provider_contract_id": PROVIDER_CONTRACT_ID,
                "upstream": UPSTREAM,
                "adjust": "raw",
                "volume_unit": "shares",
                "amount_unit": "CNY",
                "retrieved_at": retrieved_at,
                "endpoint": self._endpoint,
                "api_name": API_NAME,
                "symbol": symbol,
                "requested_start": start_date.isoformat(),
                "requested_end": end_date.isoformat(),
                "request_segments": segment_receipts,
                "no_rows_segments": empty_segments,
                "row_count": len(rows_by_date),
                "row_limit_per_request": MAX_ROWS_PER_REQUEST,
                "coverage_policy": "provider raw daily rows; suspended and non-trading dates may be omitted",
                "paper_data_eligible": False,
                "execution_authority": False,
            },
            "missing": [],
            "_source_fetch_receipts": tuple(source_fetch_receipts),
        }

    def fetch_adjustment_factors(self, symbol: str, start: str, end: str) -> dict[str, Any]:
        """Fetch provider-published factors; do not synthesize or fill factors.

        ``retrieved_at`` and row ``fetched_at`` describe this retrieval. They
        do not establish when a factor was historically available or support a
        point-in-time claim.
        """
        if type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None:
            raise TushareHistoryError("TUSHARE_SYMBOL_INVALID")
        start_date = _parse_input_date(start)
        end_date = _parse_input_date(end)
        range_days = (end_date - start_date).days + 1
        if range_days < 1 or range_days > MAX_RANGE_DAYS:
            raise TushareHistoryError("TUSHARE_DATE_RANGE_INVALID")
        segments = _date_segments(start_date, end_date)

        factors_by_date: dict[date, dict[str, Any]] = {}
        segment_receipts = []
        empty_segments = []
        for segment_start, segment_end in segments:
            raw_rows, fetched_at = self._request_rows(
                api_name=ADJ_FACTOR_API_NAME,
                fields=ADJ_FACTOR_FIELDS,
                symbol=symbol,
                segment_start=segment_start,
                segment_end=segment_end,
            )
            if len(factors_by_date) + len(raw_rows) > MAX_TOTAL_ROWS:
                raise TushareHistoryError("TUSHARE_ROW_LIMIT_EXCEEDED")
            segment_count = 0
            for raw in raw_rows:
                if raw.get("ts_code") != symbol:
                    raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
                trade_date = _provider_date(raw.get("trade_date"))
                if not segment_start <= trade_date <= segment_end or trade_date in factors_by_date:
                    raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
                factor = _provider_decimal(raw.get("adj_factor"))
                if factor <= 0:
                    raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
                factors_by_date[trade_date] = {
                    "date": trade_date.isoformat(),
                    "adj_factor": factor,
                    "provider_id": PROVIDER_ID,
                    "fetched_at": fetched_at,
                }
                segment_count += 1
            segment_receipts.append({
                "start": segment_start.isoformat(),
                "end": segment_end.isoformat(),
                "row_count": segment_count,
            })
            if segment_count == 0:
                empty_segments.append({
                    "start": segment_start.isoformat(),
                    "end": segment_end.isoformat(),
                })

        if not factors_by_date:
            raise TushareHistoryError("TUSHARE_DATA_EMPTY")
        retrieved_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        return {
            "rows": [factors_by_date[day] for day in sorted(factors_by_date)],
            "source": {
                "provider_id": PROVIDER_ID,
                "upstream": UPSTREAM,
                "api_name": ADJ_FACTOR_API_NAME,
                "contract_id": ADJ_FACTOR_CONTRACT_ID,
                "provider_contract_id": ADJ_FACTOR_CONTRACT_ID,
                "retrieved_at": retrieved_at,
                "endpoint": self._endpoint,
                "symbol": symbol,
                "requested_start": start_date.isoformat(),
                "requested_end": end_date.isoformat(),
                "request_segments": segment_receipts,
                "no_rows_segments": empty_segments,
                "row_count": len(factors_by_date),
                "row_limit_per_request": MAX_ROWS_PER_REQUEST,
                "coverage_policy": "provider adjustment-factor rows only; no factors are synthesized or filled",
                "point_in_time_claim": False,
                "paper_data_eligible": False,
                "execution_authority": False,
            },
            "missing": [],
        }

    def fetch_stock_basic(
        self, *, exchange: str, list_status: str = "L",
    ) -> dict[str, Any]:
        """Read one current stock_basic exchange partition.

        stock_basic has no offset/page parameters. Its published limit is 6,000
        rows per call, so callers must partition by exchange and treat an exact
        cap hit as incomplete rather than silently truncating the directory.
        This is current source state only and makes no historical PIT claim.
        """
        if type(exchange) is not str:
            raise TushareHistoryError("TUSHARE_DIRECTORY_REQUEST_INVALID")
        suffix = _STOCK_BASIC_EXCHANGE_SUFFIX.get(exchange)
        if suffix is None or list_status != "L":
            raise TushareHistoryError("TUSHARE_DIRECTORY_REQUEST_INVALID")
        raw_rows, retrieved_at = self._request_table(
            api_name=STOCK_BASIC_API_NAME,
            fields=STOCK_BASIC_FIELDS,
            params={"exchange": exchange, "list_status": list_status},
        )
        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        for raw in raw_rows:
            code = raw.get("symbol")
            ts_code = raw.get("ts_code")
            name = raw.get("name")
            if (
                type(code) is not str or re.fullmatch(r"[0-9]{6}", code) is None
                or ts_code != f"{code}.{suffix}"
                or raw.get("exchange") != exchange
                or raw.get("list_status") != list_status
                or type(name) is not str or not name.strip()
                or code in seen
            ):
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
            listed = _provider_date(raw.get("list_date"))
            delisted_raw = raw.get("delist_date")
            delisted = (
                None if delisted_raw in (None, "")
                else _provider_date(delisted_raw).strftime("%Y%m%d")
            )
            market = raw.get("market")
            if market is not None and type(market) is not str:
                raise TushareHistoryError("TUSHARE_RESPONSE_INVALID")
            seen.add(code)
            rows.append({
                "ts_code": ts_code,
                "symbol": code,
                "name": name.strip(),
                "market": market,
                "exchange": exchange,
                "list_status": list_status,
                "list_date": listed.strftime("%Y%m%d"),
                "delist_date": delisted,
            })
        rows.sort(key=lambda row: row["ts_code"])
        return {
            "rows": rows,
            "source": {
                "provider_id": PROVIDER_ID,
                "upstream": UPSTREAM,
                "api_name": STOCK_BASIC_API_NAME,
                "contract_id": STOCK_BASIC_CONTRACT_ID,
                "provider_contract_id": STOCK_BASIC_CONTRACT_ID,
                "endpoint": self._endpoint,
                "exchange": exchange,
                "list_status": list_status,
                "fields": list(STOCK_BASIC_FIELDS),
                "retrieved_at": retrieved_at,
                "row_count": len(rows),
                "row_limit_per_request": MAX_ROWS_PER_REQUEST,
                "pagination": "NONE; EXCHANGE_PARTITIONED; EXACT_LIMIT_IS_INCOMPLETE",
                "point_in_time_claim": False,
                "paper_data_eligible": False,
                "execution_authority": False,
            },
            "missing": [],
        }


__all__ = [
    "API_ENDPOINT",
    "DAILY_ADAPTER_VERSION",
    "ADJ_FACTOR_API_NAME",
    "ADJ_FACTOR_CONTRACT_ID",
    "STOCK_BASIC_API_NAME",
    "STOCK_BASIC_CONTRACT_ID",
    "STOCK_BASIC_FIELDS",
    "ADJ_FACTOR_FIELDS",
    "API_FIELDS",
    "API_NAME",
    "MAX_RANGE_DAYS",
    "MAX_RESPONSE_BYTES",
    "MAX_ROWS_PER_REQUEST",
    "MAX_LOCAL_CALLS_PER_MINUTE",
    "MAX_STOCK_BASIC_CALLS_PER_MINUTE",
    "MAX_SEGMENTS",
    "MAX_TOTAL_ROWS",
    "PROVIDER_ID",
    "PROVIDER_CONTRACT_ID",
    "TushareHistoryAdapter",
    "TushareHistoryError",
    "TushareTransportResponse",
    "parse_tushare_daily_response",
]
