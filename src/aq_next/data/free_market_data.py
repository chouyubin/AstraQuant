"""Small, read-only adapter for the selected free A-share source.

The selected client is efinance 0.5.9.  Its documented stock history API is
backed by Eastmoney, so this module records one source relationship instead of
pretending that AKShare and efinance are independent feeds.  Daily history can
support display/research after schema validation; it does not by itself certify
intraday event timing, settlement capacity, corporate-action completeness, or
Paper confirmation.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timezone, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import hashlib
import importlib.metadata
import json
import math
import re
from time import monotonic as _monotonic
from typing import TYPE_CHECKING, Any, Callable, ContextManager, Iterable, Mapping, Protocol

if TYPE_CHECKING:
    from aq_next.data.snapshot_source_evidence import SourceResponseCapture


SHANGHAI = timezone(timedelta(hours=8))
EFINANCE_VERSION = "0.5.9"
EFINANCE_COMMIT = "c8fd370a3109b2d14a121e3a32a86e9c8354b01b"
EFINANCE_PROVIDER_ID = "efinance-eastmoney@0.5.9"
EASTMONEY_SOURCE = "EASTMONEY"
BAOSTOCK_SOURCE_KEY = "BAOSTOCK"
BAOSTOCK_PROVIDER_ID = "baostock-python-sdk"
BAOSTOCK_PROVIDER_CONTRACT_ID = "baostock-a-share-daily-history-v1"
YAHOO_FINANCE_SOURCE_KEY = "YAHOO_FINANCE"
YAHOO_FINANCE_PROVIDER_ID = "yfinance-yahoo-finance@1.4.1"
YAHOO_FINANCE_PROVIDER_CONTRACT_ID = "yahoo-finance-ashare-daily-research-v1"
HITHINK_FINANCE_PROVIDER_ID = "HITHINK_FINANCE_API"
HITHINK_FINANCE_PROVIDER_CONTRACT_ID = (
    "HITHINK-FINANCE-REST/4144c664/endpoints-prices@sha256:"
    "ba5d28a3078c63c7bbc46e8c96e84befbb9be720c1d0673aa5dfefc1ed6eaff9"
)
_SYMBOL = re.compile(r"^([0-9]{6})(?:\.(SH|SZ|BJ))?$")
_DAILY_DATE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_INTRADAY_TIMESTAMP = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}(?::[0-9]{2})?$")
_EASTMONEY_HISTORY_URL = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
_EASTMONEY_REQUEST_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AstraQuant-Next/1",
    "Accept": "application/json,text/plain,*/*",
}
_EASTMONEY_HISTORY_FIELDS = (
    "日期", "开盘", "收盘", "最高", "最低", "成交量",
    "成交额", "振幅", "涨跌幅", "涨跌额", "换手率",
)
_FREE_DATA_TIMEOUT_SECONDS = 10.0


def _bounded_free_timeout(requested: float | None, *, default: float, maximum: float) -> float:
    value = default if requested is None else requested
    if type(value) not in {int, float} or not math.isfinite(value) or value <= 0:
        raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "a finite positive timeout is required")
    return min(float(value), float(maximum))

# The continuous auction closes at 15:00 and a completed daily bar is published
# shortly afterwards.  A bar for trading day D is therefore knowable only from
# that moment on, and it is stamped with its own publication time rather than
# the instant the snapshot happened to be taken.  Stamping it with the snapshot
# instant would let a snapshot taken at 14:50 on day D carry day D's closing
# price -- exactly the lookahead the knowledge cutoff exists to catch.
# tests/test_data_snapshots.py already models this: a bar for 2026-09-15 is
# available at 15:05.
DAILY_PUBLICATION_TIME = time(15, 5)


def daily_bar_available_at(trade_date: date) -> datetime:
    """When a completed daily bar for ``trade_date`` becomes knowable."""
    return datetime.combine(trade_date, DAILY_PUBLICATION_TIME, tzinfo=SHANGHAI)


def latest_available_trade_date(now: datetime) -> date:
    """The most recent day whose daily bar is already published at ``now``.

    The exchange calendar is deliberately not consulted: asking for a
    non-trading day simply yields no rows, while asking for a day whose bar is
    not out yet would produce a row the knowledge cutoff must then reject.
    """
    local = now.astimezone(SHANGHAI)
    if local.time().replace(tzinfo=None) >= DAILY_PUBLICATION_TIME:
        return local.date()
    return local.date() - timedelta(days=1)



class FreeMarketDataError(RuntimeError):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code


@dataclass(frozen=True)
class DailyQuote:
    instrument_id: str
    symbol: str
    name: str
    trade_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int
    adjustment: str
    source: str = EASTMONEY_SOURCE
    # Optional provenance tail keeps every existing positional constructor
    # source-compatible. New adapters must fill these from their actual
    # provider binding; source availability must never be inferred from the
    # local fetch time or from the row's trade date.
    provider_id: str = ""
    provider_contract_id: str = ""
    upstream: str = ""
    source_available_at: datetime | None = None
    raw_row_sha256: str | None = None
    amount_cny: Decimal | None = None
    turnover_rate_pct: Decimal | None = None
    # Capture only source market fields and safe response bytes. These are
    # integrity evidence, not transport credentials or permission declarations.
    source_row_json: str | None = None
    source_response: SourceResponseCapture | None = None


@dataclass(frozen=True)
class FreeDataCapabilities:
    display: bool
    research: bool
    paper_confirmation: bool
    reasons: tuple[str, ...]
    data_domains: tuple[str, ...] = ()
    delay_label: str = "UNKNOWN"


class DailyResearchProvider(Protocol):
    """Non-authorizing interface for daily history research/display adapters.

    Implementations return rows bound to one source and contract. This
    interface intentionally has no quote, execution, or Paper authority.
    ``begin`` and ``end`` are ISO calendar dates and both endpoints are
    inclusive; adapters translate that closed interval to their upstream's
    request convention.
    """

    @property
    def provider_id(self) -> str: ...

    @property
    def provider_contract_id(self) -> str: ...

    @property
    def capabilities(self) -> FreeDataCapabilities: ...

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[DailyQuote, ...]: ...


def canonical_row_sha256(raw_row: Mapping[str, Any]) -> str:
    """Hash one unnormalized provider row using a deterministic JSON encoding.

    This is a row identity digest, not a signature or proof of source rights.
    Callers must pass the row as received from the SDK/decoder before field
    normalization; transport-byte evidence remains a separate concern.
    """
    if not isinstance(raw_row, Mapping):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "source row must be a mapping")
    try:
        encoded = json.dumps(
            dict(raw_row), sort_keys=True, separators=(",", ":"),
            ensure_ascii=False, allow_nan=False, default=str,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeError) as exc:
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "source row cannot be hashed") from exc
    return hashlib.sha256(encoded).hexdigest()


def _symbol_identity(value: str) -> tuple[str, str]:
    if not isinstance(value, str):
        raise FreeMarketDataError("SECURITY_ID_INVALID", "A-share symbol must be a string")
    match = _SYMBOL.fullmatch(value.strip().upper())
    if match is None:
        raise FreeMarketDataError(
            "SECURITY_ID_INVALID", "A-share symbol must be six digits with optional .SH/.SZ/.BJ"
        )
    code, declared_exchange = match.groups()
    if code.startswith(("4", "8", "920")):
        inferred_exchange = "BJ"
    elif code.startswith(("5", "6", "900")):
        inferred_exchange = "SH"
    elif code.startswith(("0", "1", "2", "3")):
        inferred_exchange = "SZ"
    else:
        raise FreeMarketDataError("SECURITY_ID_UNSUPPORTED", "security prefix is outside the supported domain")
    if declared_exchange is not None and declared_exchange != inferred_exchange:
        raise FreeMarketDataError("SECURITY_ID_INVALID", "security suffix does not match its code prefix")
    supported_ashare = (
        (inferred_exchange == "SH" and code.startswith(("60", "68")))
        or (inferred_exchange == "SZ" and code.startswith(("00", "30")))
        or inferred_exchange == "BJ"
    )
    if not supported_ashare:
        # Eastmoney's market ids group equities, funds, bonds and B shares.  In
        # particular, their volume units are not uniform.  This provider's
        # contract and paper ledger are A-share/shares, so reject every other
        # security class before applying the A-share lot-to-share conversion.
        raise FreeMarketDataError("SECURITY_ID_UNSUPPORTED", "security is outside the supported A-share domain")
    return code, inferred_exchange


def _validated_symbol_scope(symbols: tuple[str, ...] | list[str]) -> tuple[tuple[str, str], ...]:
    if not symbols:
        raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty and unique")
    identities = tuple(_symbol_identity(item) for item in symbols)
    if len(set(identities)) != len(identities):
        raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty and unique")
    return identities


def _plain_symbol(value: str) -> str:
    return _symbol_identity(value)[0]


def _instrument_id(symbol: str) -> str:
    code, exchange = _symbol_identity(symbol)
    return f"CN.{exchange}.{code}"


def _quote_id(symbol: str) -> str:
    """Build Eastmoney's quote id locally so lookup retries are not implicit."""
    code, exchange = _symbol_identity(symbol)
    # Eastmoney's stock history endpoints use market 1 for Shanghai and
    # market 0 for Shenzhen and Beijing A-share codes.  The canonical
    # instrument remains CN.BJ for BSE; this transport market number is not an
    # exchange classification and must never be persisted as SZSE.
    market = {"SH": "1", "SZ": "0", "BJ": "0"}[exchange]
    return f"{market}.{code}"


def _api_date(value: str, field: str) -> str:
    """Normalize UI ISO dates to efinance's YYYYMMDD request grammar."""
    if not isinstance(value, str):
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field)
    candidate = value.strip()
    try:
        parsed = date.fromisoformat(candidate)
    except ValueError:
        if len(candidate) == 8 and candidate.isdigit():
            try:
                parsed = date(
                    int(candidate[:4]), int(candidate[4:6]), int(candidate[6:8])
                )
            except ValueError as exc:
                raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field) from exc
        else:
            raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field)
    return parsed.strftime("%Y%m%d")


def _value(row: Any, *names: str) -> Any:
    for name in names:
        if name in row:
            return row[name]
    raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", ",".join(names))


def _decimal(value: Any, field: str) -> Decimal:
    if value is None:
        raise FreeMarketDataError("FREE_DATA_VALUE_MISSING", field)
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed <= 0:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field)
    return parsed


def _quote_metric_decimal(value: Any, field: str, *, max_value: Decimal) -> Decimal:
    """Normalize a nonnegative source metric while preserving its declared unit."""
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field)
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed < 0 or parsed > max_value:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field)
    return parsed


# Free upstreams publish volume as a float64 column, so ``str`` on a value such
# as 14465954.0 can yield 14465954.999999998 or 14673298.000000002.  Measured on
# the Tencent daily series for 600000.SH over ten years, 160 of 2429 rows carry
# that noise.  Treating it as a fractional share count made the whole series
# unavailable (the display route answered 422 for every symbol), so a deviation
# only this small is read as representation noise.  A genuinely fractional or
# negative or non-finite volume is still rejected.
_VOLUME_INTEGRAL_TOLERANCE = Decimal("0.001")


def _volume(value: Any) -> int:
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VOLUME_INVALID", "volume") from exc
    if not parsed.is_finite() or parsed < 0:
        raise FreeMarketDataError("FREE_DATA_VOLUME_INVALID", "volume")
    integral = parsed.to_integral_value(rounding=ROUND_HALF_UP)
    if parsed != integral and abs(parsed - integral) > _VOLUME_INTEGRAL_TOLERANCE:
        raise FreeMarketDataError("FREE_DATA_VOLUME_INVALID", "volume")
    return int(integral)


def _frames(value: Any) -> Iterable[Any]:
    if isinstance(value, (list, tuple)):
        if all(isinstance(row, Mapping) for row in value):
            return value
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "history rows must be mappings")
    if isinstance(value, dict):
        # efinance returns one DataFrame per requested symbol for a list
        # request. Flatten those frames into row mappings; returning the
        # DataFrame objects themselves makes row[name] yield a Series and can
        # silently mis-bind the security identity.
        rows: list[Any] = []
        for frame in value.values():
            if hasattr(frame, "empty") and bool(frame.empty):
                continue
            if not hasattr(frame, "to_dict"):
                raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "efinance returned a non-DataFrame member")
            rows.extend(frame.to_dict(orient="records"))
        return rows
    if hasattr(value, "empty") and bool(value.empty):
        return ()
    if hasattr(value, "to_dict"):
        return value.to_dict(orient="records")
    raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "efinance did not return a DataFrame")


def _verified_https_get(url: str, **kwargs: Any) -> Any:
    """Read one bounded response without mutating global requests state.

    The deadline is checked around streaming reads, in addition to finite
    socket timeouts. This synchronous transport is not a killable worker.
    """
    from urllib3.util import Timeout

    from aq_next.data.market_transport import market_ca_bundle, market_session

    requested_timeout = kwargs.get("timeout", _FREE_DATA_TIMEOUT_SECONDS)
    timeout_values = requested_timeout if isinstance(requested_timeout, (tuple, list)) else (requested_timeout,)
    if not timeout_values or any(
        type(value) not in {int, float} or not math.isfinite(value) or value <= 0
        for value in timeout_values
    ):
        raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "a finite positive timeout is required")
    total_seconds = min(_FREE_DATA_TIMEOUT_SECONDS, *timeout_values)
    deadline = _monotonic() + total_seconds
    kwargs["timeout"] = Timeout(total=total_seconds, connect=min(3.0, total_seconds), read=min(2.0, total_seconds))
    kwargs["allow_redirects"] = False
    kwargs["stream"] = True
    kwargs["verify"] = market_ca_bundle()
    with market_session() as session:
        response = session.get(url, **kwargs)
        try:
            if _monotonic() >= deadline:
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "history request exceeded its deadline")
            declared = response.headers.get("Content-Length")
            if declared is not None:
                try:
                    declared_bytes = int(declared)
                except (TypeError, ValueError) as exc:
                    raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "invalid response length") from exc
                if declared_bytes < 0 or declared_bytes > 2 * 1024 * 1024:
                    raise FreeMarketDataError("FREE_DATA_RESPONSE_TOO_LARGE", "history response exceeds 2 MiB")
            chunks, size = [], 0
            for chunk in response.iter_content(chunk_size=65536):
                if _monotonic() >= deadline:
                    raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "history response exceeded its deadline")
                size += len(chunk)
                if size > 2 * 1024 * 1024:
                    raise FreeMarketDataError("FREE_DATA_RESPONSE_TOO_LARGE", "history response exceeds 2 MiB")
                chunks.append(chunk)
            if _monotonic() >= deadline:
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "history response exceeded its deadline")
            response._content = b"".join(chunks)
            response._content_consumed = True
            return response
        finally:
            response.close()


class _VerifiedEastmoneyHistoryClient:
    """The pinned efinance history wire contract with TLS verification on."""

    def __init__(
        self, get: Callable[..., Any] = _verified_https_get, *,
        attempt_guard: Callable[[Mapping[str, Any]], ContextManager[Callable[[], None]]] | None = None,
        timeout: float | None = None,
    ) -> None:
        if attempt_guard is not None and not callable(attempt_guard):
            raise ValueError("FREE_DATA_ATTEMPT_GUARD_INVALID")
        self._attempt_guard = attempt_guard
        self._get = get
        self._timeout_seconds = _bounded_free_timeout(
            timeout, default=_FREE_DATA_TIMEOUT_SECONDS,
            maximum=_FREE_DATA_TIMEOUT_SECONDS,
        )
        self.last_fetch: dict[str, Any] | None = None
        # Retain the narrow ``client.stock.get_quote_history`` seam used by the
        # provider and its existing deterministic test doubles.
        self.stock = self

    def get_quote_history(
        self,
        quote_id: str,
        *,
        beg: str,
        end: str,
        klt: int,
        fqt: int,
        suppress_error: bool,
        use_id_cache: bool,
        quote_id_mode: bool,
    ) -> tuple[dict[str, Any], ...]:
        arguments = dict(beg=beg, end=end, klt=klt, fqt=fqt, suppress_error=suppress_error,
                         use_id_cache=use_id_cache, quote_id_mode=quote_id_mode)
        if self._attempt_guard is None:
            return self._read_quote_history(quote_id, **arguments)
        if klt != 101 or fqt not in {0, 1} or not quote_id_mode:
            raise FreeMarketDataError("FREE_DATA_ANALYSIS_REQUEST_INVALID", "only bounded daily history is admitted")
        code = quote_id.split(".")[-1]
        if _quote_id(code) != quote_id:
            raise FreeMarketDataError("FREE_DATA_SECURITY_MISMATCH", "quote identity is invalid")
        public_request = {
            "provider_id": EFINANCE_PROVIDER_ID, "provider_contract_id": EFINANCE_PROVIDER_ID,
            "domain": "MARKET", "instrument_id": _instrument_id(code),
            "price_basis": "RESEARCH_ADJUSTED" if fqt == 1 else "RAW",
            "begin": date.fromisoformat(beg).isoformat(), "end": date.fromisoformat(end).isoformat(),
            "operation": "DAILY_HISTORY",
        }
        with self._attempt_guard(public_request) as assert_current:
            if not callable(assert_current):
                raise FreeMarketDataError("FREE_DATA_ATTEMPT_GUARD_INVALID", "guard must return a current-binding check")
            return self._read_quote_history(quote_id, **arguments, _assert_current=assert_current)

    def _read_quote_history(
        self, quote_id: str, *, beg: str, end: str, klt: int, fqt: int,
        suppress_error: bool, use_id_cache: bool, quote_id_mode: bool,
        _assert_current: Callable[[], None] | None = None,
    ) -> tuple[dict[str, Any], ...]:
        del suppress_error, use_id_cache
        if not quote_id_mode:
            raise ValueError("a locally derived quote id is required")
        query = {
            "fields1": "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13",
            "fields2": "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61",
            "beg": beg,
            "end": end,
            "rtntype": "6",
            "secid": quote_id,
            "klt": str(klt),
            "fqt": str(fqt),
        }
        started = datetime.now().astimezone().isoformat()
        capture: dict[str, Any] = {
            "upstream": _EASTMONEY_HISTORY_URL,
            "query": query,
            "acquired_at_start": started,
            "acquired_at_end": started,
            "evidence_kind": "NO_RESPONSE_BYTES",
            "evidence_bytes": None,
            "http_status": None,
            "error_type": None,
        }
        self.last_fetch = capture
        try:
            if _assert_current is not None:
                from aq_next.data.analysis_efinance_worker import fetch_efinance_response_guarded

                response = fetch_efinance_response_guarded(
                    query, before_wire=_assert_current,
                    check_current=getattr(_assert_current, "check_current", _assert_current),
                    timeout_seconds=self._timeout_seconds,
                )
                # Waiting only polls cancellation. Re-admit the returned
                # response with the original full source/DATA/host guard.
                getattr(_assert_current, "validate_result", _assert_current)()
            else:
                response = self._get(
                    _EASTMONEY_HISTORY_URL,
                    headers=_EASTMONEY_REQUEST_HEADERS,
                    params=query,
                    timeout=self._timeout_seconds,
                    verify=True,
                    allow_redirects=False,
                )
            status = getattr(response, "status_code", None)
            if type(status) is int and 300 <= status < 400:
                raise FreeMarketDataError("FREE_DATA_UPSTREAM_REDIRECT", "history redirects are disabled")
            content = getattr(response, "content", None)
            capture["http_status"] = status if type(status) is int else None
            if isinstance(content, bytes):
                capture["evidence_kind"] = "HTTP_RESPONSE_BYTES"
                capture["evidence_bytes"] = content
            elif isinstance(content, bytearray):
                capture["evidence_kind"] = "HTTP_RESPONSE_BYTES"
                capture["evidence_bytes"] = bytes(content)
            if status == 429:
                raise FreeMarketDataError("FREE_DATA_RATE_LIMITED", "Eastmoney history HTTP 429")
            response.raise_for_status()
            body = response.json()
            if not isinstance(body, Mapping):
                raise ValueError("Eastmoney history response is not an object")
            if type(body.get("rc")) is not int or body["rc"] != 0:
                raise ValueError("Eastmoney history request was rejected")
            data = body.get("data")
            if data is None:
                return ()
            if not isinstance(data, Mapping):
                raise ValueError("Eastmoney history data is not an object")
            expected_market_text, expected_code = quote_id.split(".", 1)
            response_code = str(data.get("code") or "").strip().zfill(6)
            response_market = data.get("market")
            if (
                response_code != expected_code
                or type(response_market) is not int
                or response_market != int(expected_market_text)
            ):
                raise ValueError("Eastmoney history identity does not match the requested security")
            klines = data.get("klines") or ()
            if not isinstance(klines, list) or any(not isinstance(row, str) for row in klines):
                raise ValueError("Eastmoney history rows are invalid")
            name = str(data.get("name") or "").strip()
            code = response_code
            rows: list[dict[str, Any]] = []
            for encoded in klines:
                values = encoded.split(",")
                if len(values) != len(_EASTMONEY_HISTORY_FIELDS):
                    raise ValueError("Eastmoney history row width changed")
                row = dict(zip(_EASTMONEY_HISTORY_FIELDS, values, strict=True))
                row["股票名称"] = name
                row["股票代码"] = code
                rows.append(row)
            return tuple(rows)
        except Exception as exc:
            capture["error_type"] = type(exc).__name__
            raise
        finally:
            capture["acquired_at_end"] = datetime.now().astimezone().isoformat()


class EfinanceAshareProvider:
    """Bounded efinance client; no automatic fallback or retry loop."""

    def __init__(
        self, *, expected_version: str = EFINANCE_VERSION,
        attempt_guard: Callable[[Mapping[str, Any]], ContextManager[Callable[[], None]]] | None = None,
        timeout: float | None = None,
    ) -> None:
        self._timeout_seconds = _bounded_free_timeout(
            timeout, default=_FREE_DATA_TIMEOUT_SECONDS,
            maximum=_FREE_DATA_TIMEOUT_SECONDS,
        )
        try:
            version = importlib.metadata.version("efinance")
        except importlib.metadata.PackageNotFoundError as exc:
            raise FreeMarketDataError("FREE_DATA_CLIENT_MISSING", "install the pinned efinance client") from exc
        if version != expected_version:
            raise FreeMarketDataError("FREE_DATA_CLIENT_VERSION_MISMATCH", f"expected {expected_version}, got {version}")
        # efinance 0.5.9 hard-codes ``verify=False`` in this exact history
        # request and disables urllib3 warnings at import time.  Keep its pinned
        # wire contract and provider identity, but execute it through a
        # project-owned stateless client that verifies certificates.
        self._client = _VerifiedEastmoneyHistoryClient(
            attempt_guard=attempt_guard, timeout=self._timeout_seconds,
        )

    @property
    def provider_id(self) -> str:
        return EFINANCE_PROVIDER_ID

    @property
    def provider_contract_id(self) -> str:
        return EFINANCE_PROVIDER_ID

    @property
    def upstream(self) -> str:
        return EASTMONEY_SOURCE

    @property
    def capabilities(self) -> FreeDataCapabilities:
        return FreeDataCapabilities(
            display=True,
            research=True,
            paper_confirmation=False,
            reasons=(
                "daily_history_only_for_this_path",
                "efinance_and_AKShare_are_not_independent_of_EASTMONEY",
                "no_verified_per_trade_event_time_or_executable_capacity",
                "financial_disclosure_and_corporate_action_completeness_not_proven",
            ),
            data_domains=(
                "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
                "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
            ),
            delay_label="UNKNOWN",
        )

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[DailyQuote, ...]:
        identities = _validated_symbol_scope(symbols)
        plain = tuple(code for code, _exchange in identities)
        api_begin = _api_date(begin, "begin")
        api_end = _api_date(end, "end")
        if api_end < api_begin:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "end precedes begin")
        first_day = date(int(api_begin[:4]), int(api_begin[4:6]), int(api_begin[6:8]))
        last_day = date(int(api_end[:4]), int(api_end[4:6]), int(api_end[6:8]))
        try:
            frames = []
            for symbol in plain:
                # efinance's list path adds worker and retry behavior.  The
                # product contract is one bounded request per security, so
                # use the single-security path with a locally derived quote id.
                frame = self._client.stock.get_quote_history(
                        _quote_id(symbol), beg=api_begin, end=api_end, klt=101,
                        fqt=1 if adjusted else 0, suppress_error=False,
                        use_id_cache=True, quote_id_mode=True,
                    )
                capture = None
                if type(self._client) is _VerifiedEastmoneyHistoryClient:
                    observed = self._client.last_fetch
                    if (isinstance(observed, Mapping) and observed.get("error_type") is None
                            and observed.get("http_status") == 200
                            and type(observed.get("evidence_bytes")) is bytes
                            and 0 < len(observed["evidence_bytes"]) <= 2 * 1024 * 1024):
                        from aq_next.data.snapshot_source_evidence import SourceResponseCapture

                        capture = SourceResponseCapture(
                            provider_id=EFINANCE_PROVIDER_ID, provider_contract_id=EFINANCE_PROVIDER_ID,
                            upstream=EASTMONEY_SOURCE, instrument_id=_instrument_id(symbol),
                            price_basis="RESEARCH_ADJUSTED" if adjusted else "RAW",
                            body=observed["evidence_bytes"],
                            acquired_at_start=observed["acquired_at_start"],
                            acquired_at_end=observed["acquired_at_end"], clock_basis="LOCAL_SYSTEM_CLOCK",
                        )
                # Capture now: last_fetch will change on the next security.
                frames.append((symbol, frame, capture))
        except Exception as exc:
            # Keep the upstream endpoint and provider exception out of product
            # records; callers get a stable classification and can stop without
            # retrying an unknown request.
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "efinance daily request failed") from exc
        rows: list[DailyQuote] = []
        seen: set[tuple[str, date]] = set()
        for requested_code, frame, capture in frames:
            for raw in _frames(frame):
                code = str(_value(raw, "股票代码", "股票代码 ")).strip().zfill(6)
                if code != requested_code:
                    raise FreeMarketDataError("FREE_DATA_SECURITY_MISMATCH", "response contains an unrequested symbol")
                response_date = str(_value(raw, "日期")).strip()
                if _DAILY_DATE.fullmatch(response_date) is None:
                    raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily response date is invalid")
                try:
                    trade_date = date.fromisoformat(response_date)
                except ValueError as exc:
                    raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily response date is invalid") from exc
                if not first_day <= trade_date <= last_day:
                    raise FreeMarketDataError(
                        "FREE_DATA_DATE_OUT_OF_RANGE", "daily response date is outside the requested interval"
                    )
                key = (code, trade_date)
                if key in seen:
                    raise FreeMarketDataError("FREE_DATA_DUPLICATE_ROW", f"duplicate {code} {trade_date}")
                seen.add(key)
                rows.append(
                    DailyQuote(
                        _instrument_id(code), code,
                        str(_value(raw, "股票名称")).strip(), trade_date,
                        _decimal(_value(raw, "开盘"), "open"),
                        _decimal(_value(raw, "最高"), "high"),
                        _decimal(_value(raw, "最低"), "low"),
                        _decimal(_value(raw, "收盘", " 收盘"), "close"),
                        _volume(_value(raw, "成交量")) * 100,
                        "EFINANCE_FQT1" if adjusted else "RAW_EFINANCE_FQT0",
                        provider_id=EFINANCE_PROVIDER_ID,
                        provider_contract_id=EFINANCE_PROVIDER_ID,
                        upstream=EASTMONEY_SOURCE,
                        source_available_at=None,
                        raw_row_sha256=canonical_row_sha256(raw),
                        amount_cny=_quote_metric_decimal(
                            _value(raw, "成交额"), "amount_cny",
                            max_value=Decimal("1000000000000000000"),
                        ),
                        turnover_rate_pct=_quote_metric_decimal(
                            _value(raw, "换手率"), "turnover_rate_pct",
                            max_value=Decimal("10000"),
                        ),
                        source_row_json=json.dumps(
                            {name: value for name, value in raw.items() if name in {
                                *_EASTMONEY_HISTORY_FIELDS, "股票名称", "股票代码", "股票代码 ", " 收盘",
                            }},
                            sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                            allow_nan=False, default=str,
                        ),
                        source_response=capture,
                    )
                )
        if not rows:
            if all(exchange == "BJ" for _code, exchange in identities):
                raise FreeMarketDataError(
                    "FREE_DATA_BSE_HISTORY_MISSING",
                    "Eastmoney returned no BSE daily rows for the requested interval",
                )
            raise FreeMarketDataError("FREE_DATA_EMPTY", "daily response contained no rows")
        for row in rows:
            if row.low > min(row.open, row.close) or row.high < max(row.open, row.close) or row.low > row.high:
                raise FreeMarketDataError("FREE_DATA_OHLC_INVALID", f"OHLC range invalid for {row.symbol}")
        return tuple(sorted(rows, key=lambda item: (item.instrument_id, item.trade_date)))

    def fetch_intraday(self, symbols: tuple[str, ...] | list[str], *, begin: str, end: str, minutes: int = 5) -> tuple[dict[str, Any], ...]:
        """Attempt a bounded intraday read, retaining an explicit qualification gap."""
        if minutes not in {1, 5, 15, 30, 60}:
            raise FreeMarketDataError("FREE_DATA_INTERVAL_INVALID", "unsupported efinance interval")
        identities = _validated_symbol_scope(symbols)
        plain = tuple(code for code, _exchange in identities)
        api_begin = _api_date(begin, "begin")
        api_end = _api_date(end, "end")
        if api_end < api_begin:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "end precedes begin")
        first_day = date(int(api_begin[:4]), int(api_begin[4:6]), int(api_begin[6:8]))
        last_day = date(int(api_end[:4]), int(api_end[4:6]), int(api_end[6:8]))
        try:
            frames = []
            for symbol in plain:
                frames.append((
                    symbol,
                    self._client.stock.get_quote_history(
                        _quote_id(symbol), beg=api_begin, end=api_end, klt=minutes,
                        fqt=0, suppress_error=False, use_id_cache=True,
                        quote_id_mode=True,
                    ),
                ))
        except FreeMarketDataError:
            raise
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            code = "FREE_DATA_RATE_LIMITED" if status == 429 else "FREE_DATA_INTRADAY_UNAVAILABLE"
            raise FreeMarketDataError(code, "efinance intraday request failed") from exc
        records = []
        seen: set[tuple[str, datetime]] = set()
        for requested_code, frame in frames:
            for raw in _frames(frame):
                code = str(_value(raw, "股票代码", "股票代码 ")).strip().zfill(6)
                if code != requested_code:
                    raise FreeMarketDataError("FREE_DATA_SECURITY_MISMATCH", "response contains an unrequested symbol")
                timestamp = str(_value(raw, "日期")).strip()
                if _INTRADAY_TIMESTAMP.fullmatch(timestamp) is None:
                    raise FreeMarketDataError("FREE_DATA_EVENT_TIME_INVALID", "intraday event timestamp is invalid")
                try:
                    event_time = datetime.fromisoformat(timestamp)
                except ValueError as exc:
                    raise FreeMarketDataError("FREE_DATA_EVENT_TIME_INVALID", "intraday event timestamp is invalid") from exc
                if event_time.tzinfo is not None:
                    raise FreeMarketDataError("FREE_DATA_EVENT_TIME_INVALID", "intraday event timestamp must be local")
                if not first_day <= event_time.date() <= last_day:
                    raise FreeMarketDataError(
                        "FREE_DATA_DATE_OUT_OF_RANGE", "intraday response date is outside the requested interval"
                    )
                key = (code, event_time)
                if key in seen:
                    raise FreeMarketDataError("FREE_DATA_DUPLICATE_ROW", f"duplicate {code} {timestamp}")
                seen.add(key)
                open_price = _decimal(_value(raw, "开盘"), "open")
                high_price = _decimal(_value(raw, "最高"), "high")
                low_price = _decimal(_value(raw, "最低"), "low")
                close_price = _decimal(_value(raw, "收盘", " 收盘"), "close")
                if (
                    low_price > min(open_price, close_price)
                    or high_price < max(open_price, close_price)
                    or low_price > high_price
                ):
                    raise FreeMarketDataError("FREE_DATA_OHLC_INVALID", f"OHLC range invalid for {code}")
                records.append({
                    "instrument_id": _instrument_id(code),
                    "event_time": timestamp,
                    "open": str(open_price),
                    "high": str(high_price),
                    "low": str(low_price),
                    "close": str(close_price),
                    "volume": _volume(_value(raw, "成交量")) * 100,
                    "amount_cny": str(_quote_metric_decimal(
                        _value(raw, "成交额"), "amount_cny",
                        max_value=Decimal("1000000000000000000"),
                    )),
                    "source": EASTMONEY_SOURCE,
                    "capacity_qualified": False,
                })
        if not records:
            if all(exchange == "BJ" for _code, exchange in identities):
                raise FreeMarketDataError(
                    "FREE_DATA_BSE_INTRADAY_MISSING",
                    "Eastmoney returned no BSE minute rows for the requested interval",
                )
            raise FreeMarketDataError("FREE_DATA_INTRADAY_EMPTY", "intraday response contained no rows")
        return tuple(records)

    @staticmethod
    def snapshot_document(
        raw_quotes: tuple[DailyQuote, ...],
        adjusted_quotes: tuple[DailyQuote, ...],
        *,
        snapshot_id: str,
        revision_id: str,
        snapshot_at: datetime,
        observed_at: datetime,
        provider_id: str = EFINANCE_PROVIDER_ID,
        locator: str = "efinance://eastmoney",
        adjusted_version: str = "EFINANCE_FQT1@0.5.9",
    ) -> bytes:
        """Build a source-labelled daily snapshot without filling absent facts."""
        if not raw_quotes or not adjusted_quotes or snapshot_at.tzinfo is None or observed_at.tzinfo is None:
            raise FreeMarketDataError("FREE_DATA_SNAPSHOT_CONTEXT_INVALID", "timestamps and both price bases are required")
        if observed_at > snapshot_at:
            raise FreeMarketDataError("FREE_DATA_SNAPSHOT_TIME_INVALID", "observed_at cannot be later than snapshot_at")
        raw_by_key = {(item.instrument_id, item.trade_date): item for item in raw_quotes}
        adjusted_by_key = {(item.instrument_id, item.trade_date): item for item in adjusted_quotes}
        if set(raw_by_key) != set(adjusted_by_key):
            raise FreeMarketDataError("FREE_DATA_PRICE_COVERAGE_MISMATCH", "raw and adjusted daily coverage differ")
        if any(
            raw_by_key[key].amount_cny != adjusted_by_key[key].amount_cny
            or raw_by_key[key].turnover_rate_pct != adjusted_by_key[key].turnover_rate_pct
            for key in raw_by_key
        ):
            raise FreeMarketDataError(
                "FREE_DATA_PRICE_COVERAGE_MISMATCH",
                "raw and adjusted daily turnover metadata differ",
            )

        def instrument_exchange(instrument_id: str) -> str:
            return instrument_id.split(".")[1]

        def exchange(instrument_id: str) -> str:
            return {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}[instrument_exchange(instrument_id)]

        def catalog_symbol(item: DailyQuote) -> str:
            """Return the ``<code>.<exchange>`` symbol the importer demands.

            The importer cross-checks this against ``instrument_id`` and
            rejects any disagreement (``SUBJECT_MISMATCH``), so it is derived
            from the canonical identifier rather than from ``item.symbol``.
            Appending the exchange to ``item.symbol`` assumed that field held a
            bare code; a caller passing the already-qualified ``600519.SH``
            produced ``600519.SH.SH`` and a hard rejection.  Deriving it here
            makes the document correct for either input, so the contract no
            longer rests on an undocumented caller convention.
            """
            parts = item.instrument_id.split(".")
            if len(parts) != 3 or parts[0] != "CN" or parts[1] not in {"SH", "SZ", "BJ"} or not parts[2]:
                raise FreeMarketDataError(
                    "FREE_DATA_SNAPSHOT_CONTEXT_INVALID",
                    f"unrecognised instrument identifier {item.instrument_id!r}",
                )
            return f"{parts[2]}.{parts[1]}"

        instruments = []
        seen = set()
        for item in raw_quotes:
            if item.instrument_id in seen:
                continue
            seen.add(item.instrument_id)
            instruments.append({
                "instrument_id": item.instrument_id,
                "symbol": catalog_symbol(item),
                # Some history SDKs return no display name. Retain the
                # security code as the label so the original catalog remains
                # valid without inventing a company name or making a lookup.
                "name": item.name.strip() or item.symbol,
                "exchange": exchange(item.instrument_id),
            })

        def price(item: DailyQuote, *, adjusted: bool) -> dict[str, Any]:
            row_adjustment_version = adjusted_version
            if item.provider_id and item.provider_id != provider_id:
                row_adjustment_version = item.adjustment + "@" + (item.provider_contract_id or item.provider_id)
            return {
                "instrument_id": item.instrument_id,
                "trade_date": item.trade_date.isoformat(),
                "available_at": daily_bar_available_at(item.trade_date).isoformat(),
                "open": str(item.open), "high": str(item.high),
                "low": str(item.low), "close": str(item.close),
                "volume": item.volume,
                **({"amount_cny": str(item.amount_cny)} if item.amount_cny is not None else {}),
                **({"turnover_rate_pct": str(item.turnover_rate_pct)} if item.turnover_rate_pct is not None else {}),
                **({"adjustment_version": row_adjustment_version} if adjusted else {}),
            }

        calendar = []
        seen_calendar: set[tuple[str, str]] = set()
        for item in raw_quotes:
            key = (exchange(item.instrument_id), item.trade_date.isoformat())
            if key in seen_calendar:
                continue
            seen_calendar.add(key)
            calendar.append({
                "exchange": key[0],
                "trade_date": key[1],
                "is_trading_day": True,
                "available_at": observed_at.isoformat(),
            })
        document = {
            "schema": "AQN-MARKET-SNAPSHOT/0.1",
            "snapshot_id": snapshot_id, "revision_id": revision_id, "supersedes": None,
            "snapshot_at": snapshot_at.isoformat(), "timezone": "Asia/Shanghai",
            "source": {"provider_id": provider_id, "origin": "OBSERVED_FREE", "locator": locator},
            "instruments": instruments, "calendar": calendar,
            "prices": {
                "raw": [price(item, adjusted=False) for item in raw_quotes],
                "research_adjusted": [price(item, adjusted=True) for item in adjusted_quotes],
            },
            "financials": [], "event_responses": [],
        }
        from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence

        document = attach_snapshot_source_evidence(document, raw_quotes, adjusted_quotes)
        return json.dumps(document, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")

    def status(self) -> dict[str, Any]:
        capabilities = self.capabilities
        return {
            "provider_id": self.provider_id,
            "client": "efinance",
            "version": EFINANCE_VERSION,
            "commit": EFINANCE_COMMIT,
            "upstream": EASTMONEY_SOURCE,
            "capabilities": {
                "DISPLAY": capabilities.display,
                "RESEARCH": capabilities.research,
                "PAPER_CONFIRMATION": capabilities.paper_confirmation,
            },
            "reasons": list(capabilities.reasons),
        }


__all__ = [
    "BAOSTOCK_SOURCE_KEY",
    "BAOSTOCK_PROVIDER_CONTRACT_ID",
    "BAOSTOCK_PROVIDER_ID",
    "DailyQuote",
    "DailyResearchProvider",
    "EfinanceAshareProvider",
    "EFINANCE_COMMIT",
    "EFINANCE_PROVIDER_ID",
    "EFINANCE_VERSION",
    "FreeDataCapabilities",
    "FreeMarketDataError",
    "HITHINK_FINANCE_PROVIDER_CONTRACT_ID",
    "HITHINK_FINANCE_PROVIDER_ID",
    "YAHOO_FINANCE_SOURCE_KEY",
    "YAHOO_FINANCE_PROVIDER_CONTRACT_ID",
    "YAHOO_FINANCE_PROVIDER_ID",
    "canonical_row_sha256",
]
