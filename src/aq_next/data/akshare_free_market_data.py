"""Minimal, source-explicit AKShare Tencent/Eastmoney/Sina adapter.

AKShare is a client wrapper, not an independent data source. The original
compatibility path uses Tencent for SH/SZ and Eastmoney for a scope with BSE,
with Sina for minutes. D041 personal daily research uses only fixed Tencent
endpoints with explicit SH/SZ/BJ prefixes. None of these paths grants Paper
confirmation or exchange capacity evidence; individual coverage may be missing.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
import importlib.metadata
import json
import math
import re
import time
from types import MappingProxyType
from typing import Any, Callable, ContextManager, Mapping

from aq_next.data.market_transport import call_akshare_market, market_ca_bundle, market_session
from aq_next.data.free_market_data import (
    DailyQuote, EfinanceAshareProvider, FreeDataCapabilities, FreeMarketDataError, canonical_row_sha256, _INTRADAY_TIMESTAMP,
    _api_date, _decimal, _instrument_id, _quote_metric_decimal, _symbol_identity,
    _validated_symbol_scope, _volume, _bounded_free_timeout,
)
from aq_next.data.personal_research_policy import (
    COMPATIBILITY_UPSTREAMS, PERSONAL_TENCENT_DAILY,
    PersonalResearchPolicyError, validate_personal_tencent_scope,
)


AKSHARE_VERSION = "1.18.95"
AKSHARE_PROVIDER_ID = "akshare-tencent-sina@1.18.95"
AKSHARE_TENCENT_UPSTREAM = "TENCENT"
AKSHARE_TENCENT_CONTRACT_ID = "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"
AKSHARE_EASTMONEY_UPSTREAM = "EASTMONEY"
AKSHARE_EASTMONEY_DAILY_CONTRACT_ID = "akshare-stock-zh-a-hist-eastmoney-daily@1.18.95"
AKSHARE_SINA_UPSTREAM = "SINA"
AKSHARE_SINA_MINUTE_CONTRACT_ID = "akshare-stock-zh-a-minute-sina@1.18.95"
_SINA_MINUTE_URL = "https://quotes.sina.cn/cn/api/jsonp_v2.php"
_SINA_MINUTE_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AstraQuant-Next/1",
    "Accept": "application/javascript,text/plain,*/*",
}
_SINA_CONNECT_TIMEOUT_SECONDS = 3.0
_SINA_READ_TIMEOUT_SECONDS = 2.0
_SINA_TOTAL_BODY_SECONDS = 8.0
_SINA_WORKER_WALL_SECONDS = 24.0
_SINA_MAX_BODY_BYTES = 2_000_000
_SINA_MAX_BATCH_BYTES = 8_000_000
_SINA_MAX_ROWS = 1970
_SINA_MAX_SYMBOLS = 128
_SINA_MAX_PREAMBLE_BYTES = 256
_SINA_SUPPORTED_CHARSETS = frozenset({"utf-8", "gbk"})
_SINA_JSONP_ARRAY = re.compile(
    r"\s*var\s+(?P<callback>[A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*"
    r"\(\s*(?P<payload>\[[\s\S]*\])\s*\)\s*;?\s*"
)
_SINA_MIME_TOKEN = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+\Z")
_SINA_MEDIA_TYPE = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+/[!#$%&'*+\-.^_`|~0-9A-Za-z]+\Z")


def _sina_content_type_parameters(content_type: str) -> tuple[tuple[str, str], ...]:
    """Parse MIME parameters without accepting quoted delimiters as syntax."""
    segments: list[str] = []
    start = 0
    quoted = False
    escaped = False
    for index, char in enumerate(content_type):
        codepoint = ord(char)
        if (codepoint < 0x20 and char != "\t") or codepoint == 0x7F:
            raise ValueError("Sina Content-Type contains a control character")
        if codepoint > 0x7E:
            raise ValueError("Sina Content-Type must use ASCII syntax")
        if escaped:
            escaped = False
        elif quoted and char == "\\":
            escaped = True
        elif char == '"':
            quoted = not quoted
        elif char == ";" and not quoted:
            segments.append(content_type[start:index])
            start = index + 1
    if quoted or escaped:
        raise ValueError("Sina Content-Type has malformed quoting")
    segments.append(content_type[start:])
    if not _SINA_MEDIA_TYPE.fullmatch(segments[0].strip()):
        raise ValueError("Sina Content-Type media type is malformed")

    parameters: list[tuple[str, str]] = []
    for segment in segments[1:]:
        part = segment.strip()
        if not part:
            raise ValueError("Sina Content-Type has an empty parameter")
        name, separator, raw_value = part.partition("=")
        name = name.strip()
        if not separator or not _SINA_MIME_TOKEN.fullmatch(name):
            raise ValueError("Sina Content-Type has a malformed parameter")
        value = raw_value.strip()
        if value.startswith('"'):
            if len(value) < 2 or not value.endswith('"'):
                raise ValueError("Sina Content-Type has malformed parameter quoting")
            value = value[1:-1]
            # MIME quoted-pairs are accepted, but control characters are not.
            unescaped: list[str] = []
            escaped_value = False
            for char in value:
                if escaped_value:
                    unescaped.append(char)
                    escaped_value = False
                elif char == "\\":
                    escaped_value = True
                elif char == '"':
                    raise ValueError("Sina Content-Type has malformed parameter quoting")
                else:
                    unescaped.append(char)
            if escaped_value:
                raise ValueError("Sina Content-Type has malformed parameter quoting")
            value = "".join(unescaped)
        elif not _SINA_MIME_TOKEN.fullmatch(value):
            raise ValueError("Sina Content-Type has a malformed token value")
        parameters.append((name.lower(), value))
    return tuple(parameters)


def _sina_response_encoding(response: Any) -> str:
    """Honor only the UTF-8/GBK encodings used by the Sina JSONP endpoint."""
    headers = getattr(response, "headers", None)
    if headers is None or not hasattr(headers, "get"):
        return "utf-8"
    content_type = headers.get("Content-Type")
    if content_type is None:
        content_type = headers.get("content-type")
    if content_type is None:
        return "utf-8"
    if type(content_type) is not str or len(content_type) > 256:
        raise ValueError("Sina Content-Type is invalid")
    parameters = _sina_content_type_parameters(content_type)
    charset_parameters = []
    for name, value in parameters:
        if name == "charset":
            charset_parameters.append(value)
        elif name.startswith("charset*"):
            raise ValueError("Sina Content-Type uses an unsupported extended charset")
    if len(charset_parameters) > 1:
        raise ValueError("Sina Content-Type repeats its charset")
    if not charset_parameters:
        return "utf-8"
    normalized = charset_parameters[0].strip().lower().replace("_", "-")
    if normalized not in _SINA_SUPPORTED_CHARSETS:
        raise ValueError("Sina response charset is unsupported")
    return normalized


def _sina_jsonp_text(response: Any, body: bytes) -> str:
    """Decode the bounded response and strip one inert, bounded JS comment."""
    text = body.decode(_sina_response_encoding(response), errors="strict").lstrip()
    if not text.startswith("/*"):
        return text
    end = text.find("*/", 2, _SINA_MAX_PREAMBLE_BYTES + 1)
    if end < 0 or end + 2 > _SINA_MAX_PREAMBLE_BYTES:
        raise ValueError("Sina JSONP preamble comment is missing its terminator")
    comment = text[2:end]
    if not comment.isascii() or "/*" in comment:
        raise ValueError("Sina JSONP preamble comment is not a bounded inert comment")
    return text[end + 2:].lstrip()


def _sina_session_factory():
    return market_session()


class _VerifiedSinaMinuteClient:
    """Bounded RAW Sina minute transport; avoids AKShare's unbounded wrapper."""

    supports_absolute_deadline = True

    def __init__(self, *, session_factory=None, monotonic=None) -> None:
        self._session_factory = session_factory or _sina_session_factory
        self._monotonic = monotonic or time.monotonic

    def fetch_many(
        self, symbols: tuple[str, ...], period: int, *, deadline: float | None = None,
    ) -> dict[str, tuple[dict[str, Any], ...]]:
        from aq_next.data.sina_minute_worker import fetch_sina_minute_batch

        if deadline is None:
            return fetch_sina_minute_batch(symbols, period)
        return fetch_sina_minute_batch(symbols, period, deadline=deadline)

    def fetch_direct(self, symbol: str, period: int) -> tuple[dict[str, Any], ...]:
        source_prefix = symbol[:2].lower() if symbol[:2].lower() in {"sh", "sz", "bj"} else None
        code, exchange = _symbol_identity(symbol[2:] if source_prefix is not None else symbol)
        expected_symbol = _ak_symbol(code)
        if (
            (source_prefix is not None and source_prefix != expected_symbol[:2])
            or symbol != expected_symbol
            or type(period) is not int
            or period not in {1, 5, 15, 30, 60}
        ):
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina symbol or interval is invalid")
        callback = f"_aqn_{symbol}_{period}"
        url = f"{_SINA_MINUTE_URL}/var%20{callback}=/CN_MarketDataService.getKLineData"
        started = self._monotonic()
        deadline = started + _SINA_TOTAL_BODY_SECONDS
        try:
            with self._session_factory() as session:
                response = session.get(
                    url,
                    params={"symbol": symbol, "scale": str(period), "ma": "no", "datalen": str(_SINA_MAX_ROWS)},
                    headers=_SINA_MINUTE_HEADERS,
                    timeout=(_SINA_CONNECT_TIMEOUT_SECONDS, _SINA_READ_TIMEOUT_SECONDS),
                    verify=market_ca_bundle(),
                    allow_redirects=False,
                    stream=True,
                )
                if getattr(response, "status_code", None) == 429:
                    raise FreeMarketDataError("FREE_DATA_RATE_LIMITED", "Sina minute HTTP 429")
                response.raise_for_status()
                content_length = response.headers.get("Content-Length")
                if content_length is not None:
                    try:
                        declared_length = int(content_length)
                    except (TypeError, ValueError) as exc:
                        raise FreeMarketDataError(
                            "FREE_DATA_INTRADAY_RESPONSE_INVALID", "Sina response length is invalid"
                        ) from exc
                    if declared_length < 0 or declared_length > _SINA_MAX_BODY_BYTES:
                        raise FreeMarketDataError(
                            "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE", "Sina response exceeds the configured limit"
                        )
                body = bytearray()
                for chunk in response.iter_content(chunk_size=64 * 1024):
                    if self._monotonic() > deadline:
                        raise FreeMarketDataError(
                            "FREE_DATA_INTRADAY_TIMEOUT", "Sina response exceeded the total read budget"
                        )
                    if not chunk:
                        continue
                    body.extend(chunk)
                    if len(body) > _SINA_MAX_BODY_BYTES:
                        raise FreeMarketDataError(
                            "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE", "Sina response exceeds the configured limit"
                        )
                if self._monotonic() > deadline:
                    raise FreeMarketDataError(
                        "FREE_DATA_INTRADAY_TIMEOUT", "Sina response exceeded the total read budget"
                    )
        except FreeMarketDataError:
            raise
        except Exception as exc:
            try:
                import requests

                timed_out = isinstance(exc, requests.exceptions.Timeout)
            except Exception:
                timed_out = False
            code = "FREE_DATA_INTRADAY_TIMEOUT" if timed_out else "FREE_DATA_INTRADAY_UNAVAILABLE"
            raise FreeMarketDataError(code, "bounded Sina minute request failed") from exc
        try:
            text = _sina_jsonp_text(response, bytes(body))
            match = _SINA_JSONP_ARRAY.fullmatch(text)
            if match is None or match.group("callback") != callback:
                raise ValueError("Sina JSONP callback does not match the request")
            rows = json.loads(match.group("payload"))
        except (LookupError, UnicodeDecodeError, ValueError, json.JSONDecodeError) as exc:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_RESPONSE_INVALID", "Sina minute response is not the requested JSONP array"
            ) from exc
        if type(rows) is not list or len(rows) > _SINA_MAX_ROWS:
            raise FreeMarketDataError("FREE_DATA_INTRADAY_RESPONSE_INVALID", "Sina minute row count is invalid")
        return tuple(rows)


def _bounded_decimal(value: Any, *, field: str, max_value: Decimal, error_code: str) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise FreeMarketDataError(error_code, field)
    text = str(value).strip()
    if not text or len(text) > 64:
        raise FreeMarketDataError(error_code, field)
    try:
        parsed = Decimal(text)
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError(error_code, field) from exc
    if not parsed.is_finite():
        raise FreeMarketDataError(error_code, field)
    parts = parsed.as_tuple()
    if (
        len(parts.digits) > 48
        or abs(parts.exponent) > 12
        or abs(parsed) > max_value
    ):
        raise FreeMarketDataError(error_code, field)
    return parsed


def _amount(value: Any) -> str:
    parsed = _bounded_decimal(
        value, field="amount", max_value=Decimal("1000000000000000000"),
        error_code="FREE_DATA_VALUE_INVALID",
    )
    if parsed < 0:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", "amount")
    return format(parsed, "f")


def _minute_quote(code: str, raw: Any) -> "MinuteQuote":
    if not isinstance(raw, dict):
        raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "Sina minute row must be an object")
    try:
        timestamp = str(raw["day"]).strip()
        if _INTRADAY_TIMESTAMP.fullmatch(timestamp) is None:
            raise FreeMarketDataError("FREE_DATA_EVENT_TIME_INVALID", "Sina minute timestamp is invalid")
        try:
            datetime.fromisoformat(timestamp)
        except ValueError as exc:
            raise FreeMarketDataError("FREE_DATA_EVENT_TIME_INVALID", "Sina minute timestamp is invalid") from exc
        max_price = Decimal("10000000")
        open_price = _bounded_decimal(
            raw["open"], field="open", max_value=max_price, error_code="FREE_DATA_VALUE_INVALID"
        )
        high_price = _bounded_decimal(
            raw["high"], field="high", max_value=max_price, error_code="FREE_DATA_VALUE_INVALID"
        )
        low_price = _bounded_decimal(
            raw["low"], field="low", max_value=max_price, error_code="FREE_DATA_VALUE_INVALID"
        )
        close_price = _bounded_decimal(
            raw["close"], field="close", max_value=max_price, error_code="FREE_DATA_VALUE_INVALID"
        )
        if min(open_price, high_price, low_price, close_price) <= 0:
            raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", "price")
        if low_price > min(open_price, close_price) or high_price < max(open_price, close_price) or low_price > high_price:
            raise FreeMarketDataError("FREE_DATA_OHLC_INVALID", "Sina minute OHLC range is invalid")
        volume = _bounded_decimal(
            raw["volume"], field="volume", max_value=Decimal("1000000000000"),
            error_code="FREE_DATA_VOLUME_INVALID",
        )
        return MinuteQuote(
            _instrument_id(code), code, timestamp, str(open_price), str(high_price), str(low_price),
            str(close_price), _volume(volume), _amount(raw["amount"]), "RAW_AKSHARE_SINA",
            raw_payload_sha256=canonical_row_sha256(raw),
        )
    except FreeMarketDataError:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "Sina minute schema changed") from exc


@dataclass(frozen=True)
class MinuteQuote:
    instrument_id: str
    symbol: str
    event_time: str
    open: str
    high: str
    low: str
    close: str
    volume: int
    amount: str
    adjustment: str
    source: str = AKSHARE_SINA_UPSTREAM
    raw_payload_sha256: str | None = None


def _ak_symbol(symbol: str) -> str:
    candidate = symbol.strip().lower()
    source_prefix = candidate[:2] if candidate[:2] in {"sh", "sz", "bj"} else None
    code, exchange = _symbol_identity(candidate[2:] if source_prefix is not None else candidate)
    if source_prefix is not None and source_prefix != exchange.lower():
        raise FreeMarketDataError("SECURITY_ID_INVALID", "AKShare market prefix does not match the security code")
    return {"SH": "sh", "SZ": "sz", "BJ": "bj"}[exchange] + code


class AkshareAshareProvider:
    def __init__(
        self, *, expected_version: str = AKSHARE_VERSION,
        attempt_guard: Callable[[Mapping[str, Any]], ContextManager[Callable[[], None]]] | None = None,
        timeout: float | None = None,
        upstream_policy: str = COMPATIBILITY_UPSTREAMS,
        _worker_requests=None,
    ) -> None:
        if type(upstream_policy) is not str or upstream_policy not in {COMPATIBILITY_UPSTREAMS, PERSONAL_TENCENT_DAILY}:
            raise ValueError("FREE_DATA_UPSTREAM_POLICY_INVALID")
        if _worker_requests is not None:
            from aq_next.data.analysis_akshare_worker import _personal_worker_requests_bound

            if (upstream_policy != PERSONAL_TENCENT_DAILY or attempt_guard is not None
                    or not _personal_worker_requests_bound(_worker_requests)):
                raise ValueError("FREE_DATA_POLICY_GUARD_REQUIRED")
        if upstream_policy == PERSONAL_TENCENT_DAILY and not callable(attempt_guard) and _worker_requests is None:
            raise ValueError("FREE_DATA_POLICY_GUARD_REQUIRED")
        self._worker_requests = _worker_requests
        self._upstream_policy = upstream_policy
        if attempt_guard is not None and not callable(attempt_guard):
            raise ValueError("FREE_DATA_ATTEMPT_GUARD_INVALID")
        self._attempt_guard = attempt_guard
        self._timeout_seconds = _bounded_free_timeout(
            timeout, default=5.0, maximum=5.0,
        )
        try:
            version = importlib.metadata.version("akshare")
        except importlib.metadata.PackageNotFoundError as exc:
            raise FreeMarketDataError("FREE_DATA_CLIENT_MISSING", "install the pinned AKShare client") from exc
        if version != expected_version:
            raise FreeMarketDataError("FREE_DATA_CLIENT_VERSION_MISMATCH", f"expected {expected_version}, got {version}")
        try:
            import akshare as client
        except Exception as exc:
            raise FreeMarketDataError("FREE_DATA_CLIENT_IMPORT_FAILED", "AKShare could not be imported") from exc
        self._client = client
        self._minute_client = None if upstream_policy == PERSONAL_TENCENT_DAILY else _VerifiedSinaMinuteClient()
        self._daily_upstream = AKSHARE_TENCENT_UPSTREAM
        self._daily_contract_id = AKSHARE_TENCENT_CONTRACT_ID

    @property
    def provider_id(self) -> str:
        return AKSHARE_PROVIDER_ID

    @property
    def provider_contract_id(self) -> str:
        return self._daily_contract_id

    @classmethod
    def sina_minute_source_descriptor(cls) -> Mapping[str, Any]:
        """Describe Sina minute fields without granting Paper source authority.

        The endpoint payload exposes a timestamp label, OHLC, volume and
        amount. It does not carry a publisher-availability time, a declared
        timestamp boundary or volume unit, order-book quotes, trade events,
        security status, calendar evidence or executable capacity.
        """
        return MappingProxyType({
            "schema_id": "AQN-SINA-MINUTE-SOURCE-DESCRIPTOR/1",
            "provider_id": AKSHARE_PROVIDER_ID,
            "provider_contract_id": AKSHARE_SINA_MINUTE_CONTRACT_ID,
            "upstream": AKSHARE_SINA_UPSTREAM,
            "interval_minutes": (1, 5, 15, 30, 60),
            "raw_fields": ("day", "open", "high", "low", "close", "volume", "amount"),
            "source_timestamp_field": "day",
            "timestamp_basis": None,
            "volume_unit": None,
            "publisher_available_at_field": None,
            "trade_events": False,
            "best_bid_ask": False,
            "security_status": False,
            "calendar_evidence": False,
            "executable_capacity": False,
            "paper_confirmation": False,
        })

    @property
    def upstream(self) -> str:
        return self._daily_upstream

    @property
    def supports_bounded_valuation(self) -> bool:
        return getattr(self._minute_client, "supports_absolute_deadline", False) is True

    @property
    def capabilities(self) -> FreeDataCapabilities:
        if getattr(self, "_upstream_policy", COMPATIBILITY_UPSTREAMS) == PERSONAL_TENCENT_DAILY:
            return FreeDataCapabilities(
                display=True, research=True, paper_confirmation=False,
                reasons=("personal_local_research_tencent_sh_sz_daily_only", "third_party_rights_unknown",
                         "eastmoney_and_sina_excluded", "no_verified_per_trade_event_time_or_executable_capacity"),
            )
        return FreeDataCapabilities(
            display=True, research=True, paper_confirmation=False,
            reasons=(
                "stock_zh_a_hist_tx_is_tencent_daily_history",
                "stock_zh_a_hist_eastmoney_for_scopes_containing_bse",
                "stock_zh_a_minute_is_sina_recent_trading_day_only",
                "akshare_wrappers_are_not_independent_of_their_upstreams",
                "no_verified_per_trade_event_time_or_executable_capacity",
            ),
        )

    def status(self) -> dict[str, Any]:
        capabilities = self.capabilities
        return {
            "provider_id": self.provider_id,
            "client": "akshare",
            "version": AKSHARE_VERSION,
            "upstream": {
                "daily": self._daily_upstream,
                "minute": None if getattr(self, "_upstream_policy", COMPATIBILITY_UPSTREAMS) == PERSONAL_TENCENT_DAILY else AKSHARE_SINA_UPSTREAM,
            },
            "upstream_policy": getattr(self, "_upstream_policy", COMPATIBILITY_UPSTREAMS),
            "capabilities": {
                "DISPLAY": capabilities.display,
                "RESEARCH": capabilities.research,
                "PAPER_CONFIRMATION": capabilities.paper_confirmation,
            },
            "reasons": list(capabilities.reasons),
        }

    def fetch_daily(self, symbols: tuple[str, ...] | list[str], *, begin: str, end: str, adjusted: bool = False) -> tuple[DailyQuote, ...]:
        if not symbols or len(set(symbols)) != len(symbols):
            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty and unique")
        start, finish = _api_date(begin, "begin"), _api_date(end, "end")
        if finish < start:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "end precedes begin")
        first_day = date.fromisoformat(f"{start[:4]}-{start[4:6]}-{start[6:8]}")
        last_day = date.fromisoformat(f"{finish[:4]}-{finish[4:6]}-{finish[6:8]}")
        identities = _validated_symbol_scope(symbols)
        personal = getattr(self, "_upstream_policy", COMPATIBILITY_UPSTREAMS) == PERSONAL_TENCENT_DAILY
        if personal:
            validate_personal_tencent_scope(symbols)
            if not callable(getattr(self, "_attempt_guard", None)):
                from aq_next.data.analysis_akshare_worker import _personal_worker_requests_bound

                if not _personal_worker_requests_bound(getattr(self, "_worker_requests", None)):
                    raise FreeMarketDataError("FREE_DATA_POLICY_GUARD_REQUIRED", "personal requests require parent-owned admission")
        use_eastmoney = not personal and any(exchange == "BJ" for _code, exchange in identities)
        self._daily_upstream = (
            AKSHARE_EASTMONEY_UPSTREAM if use_eastmoney else AKSHARE_TENCENT_UPSTREAM
        )
        self._daily_contract_id = (
            AKSHARE_EASTMONEY_DAILY_CONTRACT_ID if use_eastmoney
            else AKSHARE_TENCENT_CONTRACT_ID
        )
        if getattr(self, "_attempt_guard", None) is not None:
            from aq_next.data.analysis_akshare_worker import fetch_akshare_daily_guarded

            return fetch_akshare_daily_guarded(
                tuple(symbols), begin=begin, end=end, adjusted=adjusted,
                attempt_guard=self._attempt_guard,
                **({"upstream_policy": PERSONAL_TENCENT_DAILY} if personal else {}),
            )
        rows: list[DailyQuote] = []
        for code, _exchange in identities:
            try:
                if personal:
                    from aq_next.data.analysis_akshare_worker import _fetch_personal_tencent_window_frame

                    frame = _fetch_personal_tencent_window_frame(
                        self._worker_requests, symbol=_ak_symbol(f"{code}.{_exchange}"),
                        begin=first_day.isoformat(), end=last_day.isoformat(), adjusted=adjusted,
                        timeout=getattr(self, "_timeout_seconds", 5.0),
                    )
                elif use_eastmoney:
                    # Preserve the original strict/manual scope selection.
                    # Personal research uses Tencent's explicit bj prefix and
                    # never enters this Eastmoney compatibility branch.
                    frame = call_akshare_market(
                        self._client.stock_zh_a_hist, symbol=code, period="daily", start_date=start, end_date=finish,
                        adjust="qfq" if adjusted else "", timeout=getattr(self, "_timeout_seconds", 5.0),
                    )
                else:
                    frame = call_akshare_market(
                        self._client.stock_zh_a_hist_tx, symbol=_ak_symbol(code), start_date=start, end_date=finish,
                        adjust="qfq" if adjusted else "", timeout=getattr(self, "_timeout_seconds", 5.0),
                    )
            except Exception as exc:
                if personal and isinstance(exc, FreeMarketDataError):
                    raise
                upstream = "Eastmoney" if use_eastmoney else "Tencent"
                raise FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE", f"AKShare {upstream} daily request failed"
                ) from exc
            if frame is None or getattr(frame, "empty", True):
                if personal:
                    raise FreeMarketDataError("FREE_DATA_EMPTY", "Tencent returned no daily rows for a requested instrument")
                continue
            seen: set[date] = set()
            for raw in frame.to_dict(orient="records"):
                try:
                    if use_eastmoney:
                        returned_code = str(raw["股票代码"]).strip().zfill(6)
                        if returned_code != code:
                            raise FreeMarketDataError(
                                "FREE_DATA_SECURITY_MISMATCH", "Eastmoney daily row identity mismatch"
                            )
                        raw_date = raw["日期"]
                        open_value, high_value = raw["开盘"], raw["最高"]
                        low_value, close_value = raw["最低"], raw["收盘"]
                        # AKShare documents this Eastmoney endpoint's daily
                        # volume as lots; DailyQuote and the paper ledger use shares.
                        volume = _volume(raw["成交量"]) * 100
                        amount_cny = _quote_metric_decimal(
                            raw["成交额"], "amount_cny",
                            max_value=Decimal("1000000000000000000"),
                        )
                        turnover_rate_pct = _quote_metric_decimal(
                            raw["换手率"], "turnover_rate_pct", max_value=Decimal("10000")
                        )
                        source = AKSHARE_EASTMONEY_UPSTREAM
                        contract_id = AKSHARE_EASTMONEY_DAILY_CONTRACT_ID
                        adjustment = "AKSHARE_EM_QFQ" if adjusted else "RAW_AKSHARE_EM"
                    else:
                        raw_date = raw["date"]
                        open_value, high_value = raw["open"], raw["high"]
                        low_value, close_value = raw["low"], raw["close"]
                        volume = _volume(raw["volume"])
                        amount_cny = _quote_metric_decimal(
                            raw["amount"], "amount_cny",
                            max_value=Decimal("1000000000000000000"),
                        )
                        # Tencent documents turnover as a fractional ratio;
                        # normalize to percentage points, matching Eastmoney.
                        turnover_rate_pct = _quote_metric_decimal(
                            raw["turnover"], "turnover_rate_pct", max_value=Decimal("100")
                        ) * 100
                        source = AKSHARE_TENCENT_UPSTREAM
                        contract_id = AKSHARE_TENCENT_CONTRACT_ID
                        adjustment = "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX"
                    day = date.fromisoformat(str(raw_date)[:10])
                    if not first_day <= day <= last_day:
                        raise FreeMarketDataError(
                            "FREE_DATA_DATE_OUT_OF_RANGE", "AKShare daily row is outside the requested interval"
                        )
                    if day in seen:
                        raise FreeMarketDataError("FREE_DATA_DUPLICATE_ROW", f"duplicate {code} {day}")
                    seen.add(day)
                    rows.append(DailyQuote(
                        _instrument_id(code), code,
                        str(raw.get("股票名称") or code).strip() if use_eastmoney else code,
                        day,
                        _decimal(open_value, "open"), _decimal(high_value, "high"),
                        _decimal(low_value, "low"), _decimal(close_value, "close"),
                        volume, adjustment,
                        source=source,
                        provider_id=AKSHARE_PROVIDER_ID,
                        provider_contract_id=contract_id,
                        upstream=source,
                        source_available_at=None,
                        raw_row_sha256=canonical_row_sha256(raw),
                        amount_cny=amount_cny,
                        turnover_rate_pct=turnover_rate_pct,
                        # Keep only documented market fields from the SDK row.
                        # This is row evidence, not the unavailable HTTP body.
                        source_row_json=json.dumps(
                            {key: value for key, value in raw.items() if key in (
                                {"股票代码", "股票名称", "日期", "开盘", "最高", "最低", "收盘",
                                 "成交量", "成交额", "换手率", "振幅", "涨跌幅", "涨跌额"}
                                if use_eastmoney else
                                {"date", "open", "high", "low", "close", "volume", "amount", "turnover"}
                            )},
                            ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                            allow_nan=False, default=str,
                        ),
                    ))
                except FreeMarketDataError:
                    raise
                except (KeyError, ValueError, TypeError) as exc:
                    raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "AKShare daily schema changed") from exc
        if not rows:
            if use_eastmoney and all(exchange == "BJ" for _code, exchange in identities):
                raise FreeMarketDataError(
                    "FREE_DATA_BSE_HISTORY_MISSING",
                    "Eastmoney returned no BSE daily rows for the requested interval",
                )
            raise FreeMarketDataError("FREE_DATA_EMPTY", "AKShare daily response contained no rows")
        return tuple(sorted(rows, key=lambda item: (item.instrument_id, item.trade_date)))

    def fetch_intraday(
        self, symbols: tuple[str, ...] | list[str], *, minutes: int = 5,
        deadline: float | None = None,
    ) -> tuple[MinuteQuote, ...]:
        if getattr(self, "_upstream_policy", COMPATIBILITY_UPSTREAMS) == PERSONAL_TENCENT_DAILY:
            raise PersonalResearchPolicyError("PERSONAL_RESEARCH_UPSTREAM_EXCLUDED")
        if type(minutes) is not int or minutes not in {1, 5, 15, 30, 60}:
            raise FreeMarketDataError("FREE_DATA_INTERVAL_INVALID", "AKShare Sina period is 1/5/15/30/60")
        identities = _validated_symbol_scope(symbols)
        if len(identities) > _SINA_MAX_SYMBOLS:
            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "Sina minute scope exceeds 128 symbols")
        source_symbols = tuple(_ak_symbol(code) for code, _exchange in identities)
        batch_fetch = getattr(self._minute_client, "fetch_many", None)
        if deadline is not None:
            if (
                isinstance(deadline, bool)
                or not isinstance(deadline, (int, float))
            ):
                raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid")
            try:
                deadline = float(deadline)
            except (OverflowError, ValueError) as exc:
                raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid") from exc
            if not math.isfinite(deadline):
                raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid")
            if deadline <= time.monotonic():
                raise FreeMarketDataError("FREE_DATA_INTRADAY_TIMEOUT", "Sina deadline already expired")
            if not callable(batch_fetch) or getattr(
                self._minute_client, "supports_absolute_deadline", False
            ) is not True:
                raise FreeMarketDataError(
                    "FREE_DATA_INTRADAY_DEADLINE_UNSUPPORTED",
                    "Sina minute client does not provide an absolute batch deadline",
                )
        try:
            if deadline is not None:
                raw_by_symbol = batch_fetch(source_symbols, minutes, deadline=deadline)
            elif callable(batch_fetch):
                raw_by_symbol = batch_fetch(source_symbols, minutes)
                if (
                    not isinstance(raw_by_symbol, Mapping)
                    or set(raw_by_symbol) != set(source_symbols)
                ):
                    raise FreeMarketDataError("FREE_DATA_INTRADAY_RESPONSE_INVALID", "Sina batch response scope mismatch")
            else:
                raw_by_symbol = {
                    symbol: self._minute_client.fetch(symbol, minutes)
                    for symbol in source_symbols
                }
        except FreeMarketDataError:
            raise
        except Exception as exc:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_UNAVAILABLE", "Sina minute request failed"
            ) from exc
        rows: list[MinuteQuote] = []
        seen: set[tuple[str, str]] = set()
        for (code, _exchange), symbol in zip(identities, source_symbols, strict=True):
            raw_rows = raw_by_symbol[symbol]
            if type(raw_rows) is not tuple or len(raw_rows) > _SINA_MAX_ROWS:
                raise FreeMarketDataError("FREE_DATA_INTRADAY_RESPONSE_INVALID", "Sina minute rows are invalid")
            for raw in raw_rows:
                quote = _minute_quote(code, raw)
                key = (quote.instrument_id, quote.event_time)
                if key in seen:
                    raise FreeMarketDataError("FREE_DATA_DUPLICATE_ROW", "duplicate Sina minute timestamp")
                seen.add(key)
                rows.append(quote)
        if not rows:
            if all(exchange == "BJ" for _code, exchange in identities):
                raise FreeMarketDataError(
                    "FREE_DATA_BSE_INTRADAY_MISSING",
                    "Sina returned no BSE minute rows for the recent trading-day interval",
                )
            raise FreeMarketDataError("FREE_DATA_INTRADAY_EMPTY", "AKShare Sina minute response contained no rows")
        return tuple(sorted(rows, key=lambda item: (item.instrument_id, item.event_time)))

    @staticmethod
    def snapshot_document(raw_quotes, adjusted_quotes, **kwargs):
        upstreams = {item.upstream for item in (*raw_quotes, *adjusted_quotes)}
        if upstreams == {AKSHARE_EASTMONEY_UPSTREAM}:
            locator = "akshare://eastmoney-daily"
            adjusted_version = "AKSHARE_EM_QFQ@1.18.95"
        elif upstreams == {AKSHARE_TENCENT_UPSTREAM}:
            locator = "akshare://tencent-daily"
            adjusted_version = "AKSHARE_TX_QFQ@1.18.95"
        else:
            raise FreeMarketDataError(
                "FREE_DATA_SOURCE_MIX_INVALID", "AKShare snapshot price bases must share one daily upstream"
            )
        return EfinanceAshareProvider.snapshot_document(
            raw_quotes, adjusted_quotes, **kwargs,
            provider_id=AKSHARE_PROVIDER_ID,
            locator=locator,
            adjusted_version=adjusted_version,
        )


__all__ = [
    "AKSHARE_PROVIDER_ID", "AKSHARE_SINA_MINUTE_CONTRACT_ID", "AKSHARE_VERSION",
    "AkshareAshareProvider", "MinuteQuote",
]
