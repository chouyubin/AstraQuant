"""Read-only Tencent public minute-bar adapter for display and research.

Supplies 1m / 5m / 15m / 30m / 60m A-share bars via Tencent's public endpoints
as an independent failover tier alongside AKShare (Sina) and EFinance (Eastmoney).
Display/research only: never provides execution evidence or Paper fill authority.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import re
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request

from aq_next.data.free_market_data import (
    FreeDataCapabilities,
    FreeMarketDataError,
    _bounded_free_timeout,
    _validated_symbol_scope,
    canonical_row_sha256,
)
from aq_next.data.market_transport import market_opener


TENCENT_MINUTE_PROVIDER_ID = "TENCENT_MINUTE"
TENCENT_MINUTE_UPSTREAM = "TENCENT_MINUTE"
TENCENT_MINUTE_CONTRACT_ID = "TENCENT-MINUTE-DISPLAY/1"

_SHANGHAI = timezone(timedelta(hours=8))
_MINUTE_URL = "https://web.ifzq.gtimg.cn/appstock/app/minute/query"
_MKLINE_URL = "https://ifzq.gtimg.cn/appstock/app/kline/mkline"
_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AstraQuant-Next/1",
    "Accept": "application/json,text/plain,*/*",
}
_ALLOWED_MINUTES = frozenset({1, 5, 15, 30, 60})
_MAX_BODY_BYTES = 2_000_000
_MAX_LIMIT = 480
_DEFAULT_TIMEOUT_SECONDS = 8.0
_MAX_TIMEOUT_SECONDS = 15.0
_DATE_8 = re.compile(r"^[0-9]{8}$")
_HHMM_4 = re.compile(r"^[0-9]{4}$")
_TS_12 = re.compile(r"^([0-9]{4})([0-9]{2})([0-9]{2})([0-9]{2})([0-9]{2})$")
_TS_ISO = re.compile(r"^([0-9]{4}-[0-9]{2}-[0-9]{2})[ T]([0-9]{2}:[0-9]{2})(?::([0-9]{2}))?$")


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise FreeMarketDataError("FREE_DATA_REDIRECT_REFUSED", "Tencent minute endpoint redirected")


def _tencent_code(code: str, exchange: str) -> str:
    return f"{exchange.lower()}{code}"


def _positive_decimal(raw: Any, field: str) -> Decimal:
    try:
        value = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", f"invalid {field}") from exc
    if not value.is_finite() or value <= 0:
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", f"non-positive {field}")
    return value


def _non_negative_int_hands(raw: Any) -> int:
    try:
        value = Decimal(str(raw).strip())
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "invalid volume") from exc
    if not value.is_finite() or value < 0:
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "negative volume")
    return int(value)


def _format_event_time_12(raw: Any) -> str:
    text = str(raw or "").strip()
    m12 = _TS_12.fullmatch(text)
    if m12:
        yyyy, mm, dd, hh, mi = m12.groups()
        dt = datetime(int(yyyy), int(mm), int(dd), int(hh), int(mi), tzinfo=_SHANGHAI)
        return dt.isoformat()
    miso = _TS_ISO.fullmatch(text)
    if miso:
        day, hm, sec = miso.groups()
        dt = datetime.fromisoformat(f"{day}T{hm}:{sec or '00'}+08:00")
        return dt.isoformat()
    raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "malformed minute timestamp")


def _parse_1m_payload(
    payload: dict[str, Any],
    *,
    tx_key: str,
    code: str,
    exchange: str,
    limit: int,
) -> list[dict[str, Any]]:
    data_map = payload.get("data")
    if not isinstance(data_map, dict):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "missing data object")
    node = data_map.get(tx_key)
    if not isinstance(node, dict):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "missing symbol node")
    inner = node.get("data")
    if not isinstance(inner, dict):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "missing minute data block")
    raw_date = str(inner.get("date") or "").strip()
    if not _DATE_8.fullmatch(raw_date):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "invalid minute trading date")
    yyyy, mm, dd = raw_date[:4], raw_date[4:6], raw_date[6:8]
    rows = inner.get("data")
    if not isinstance(rows, list) or not rows:
        raise FreeMarketDataError("FREE_DATA_EMPTY", "no Tencent 1m bars returned")

    instrument_id = f"CN.{exchange}.{code}"
    symbol = f"{code}.{exchange}"
    parsed: list[dict[str, Any]] = []
    seen_times: set[str] = set()
    prev_cum_hands = 0
    for item in rows:
        if not isinstance(item, str) or not item.strip():
            continue
        parts = item.strip().split()
        if len(parts) < 3 or not _HHMM_4.fullmatch(parts[0]):
            continue
        hh, mi = parts[0][:2], parts[0][2:4]
        try:
            event_dt = datetime(int(yyyy), int(mm), int(dd), int(hh), int(mi), tzinfo=_SHANGHAI)
        except ValueError:
            continue
        event_iso = event_dt.isoformat()
        if event_iso in seen_times:
            continue
        price = _positive_decimal(parts[1], "price")
        cum_hands = _non_negative_int_hands(parts[2])
        delta_hands = max(0, cum_hands - prev_cum_hands) if parsed else cum_hands
        prev_cum_hands = max(prev_cum_hands, cum_hands)
        seen_times.add(event_iso)
        raw_row = {"date": raw_date, "hhmm": parts[0], "price": str(price), "cum_hands": cum_hands}
        parsed.append({
            "instrument_id": instrument_id,
            "symbol": symbol,
            "event_time": event_iso,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
            "volume": delta_hands * 100,
            "source": TENCENT_MINUTE_UPSTREAM,
            "provider_id": TENCENT_MINUTE_PROVIDER_ID,
            "provider_contract_id": TENCENT_MINUTE_CONTRACT_ID,
            "upstream": TENCENT_MINUTE_UPSTREAM,
            "raw_payload_sha256": canonical_row_sha256(raw_row),
        })
    if not parsed:
        raise FreeMarketDataError("FREE_DATA_EMPTY", "no valid Tencent 1m bars")
    parsed.sort(key=lambda row: row["event_time"])
    return parsed[-limit:]


def _parse_mkline_payload(
    payload: dict[str, Any],
    *,
    tx_key: str,
    code: str,
    exchange: str,
    minutes: int,
    limit: int,
) -> list[dict[str, Any]]:
    data_map = payload.get("data")
    if not isinstance(data_map, dict):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "missing data object")
    node = data_map.get(tx_key)
    if not isinstance(node, dict):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "missing symbol node")
    rows = node.get(f"m{minutes}")
    if not isinstance(rows, list) or not rows:
        raise FreeMarketDataError("FREE_DATA_EMPTY", f"no Tencent m{minutes} bars returned")

    instrument_id = f"CN.{exchange}.{code}"
    symbol = f"{code}.{exchange}"
    parsed: list[dict[str, Any]] = []
    seen_times: set[str] = set()
    for item in rows:
        if not isinstance(item, list) or len(item) < 6:
            continue
        event_iso = _format_event_time_12(item[0])
        if event_iso in seen_times:
            continue
        # Tencent mkline row layout: [time, open, close, high, low, volume_hands, ...]
        o = _positive_decimal(item[1], "open")
        c = _positive_decimal(item[2], "close")
        h = _positive_decimal(item[3], "high")
        lo = _positive_decimal(item[4], "low")
        if h < max(o, c, lo) or lo > min(o, c, h):
            raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "inconsistent OHLC bounds")
        hands = _non_negative_int_hands(item[5])
        seen_times.add(event_iso)
        raw_row = {
            "time": str(item[0]), "open": str(o), "close": str(c),
            "high": str(h), "low": str(lo), "hands": hands,
        }
        parsed.append({
            "instrument_id": instrument_id,
            "symbol": symbol,
            "event_time": event_iso,
            "open": o,
            "high": h,
            "low": lo,
            "close": c,
            "volume": hands * 100,
            "source": TENCENT_MINUTE_UPSTREAM,
            "provider_id": TENCENT_MINUTE_PROVIDER_ID,
            "provider_contract_id": TENCENT_MINUTE_CONTRACT_ID,
            "upstream": TENCENT_MINUTE_UPSTREAM,
            "raw_payload_sha256": canonical_row_sha256(raw_row),
        })
    if not parsed:
        raise FreeMarketDataError("FREE_DATA_EMPTY", f"no valid Tencent m{minutes} bars")
    parsed.sort(key=lambda row: row["event_time"])
    return parsed[-limit:]


class TencentMinuteAshareProvider:
    """Bounded, no-redirect Tencent minute display/research provider."""

    provider_id = TENCENT_MINUTE_PROVIDER_ID
    provider_contract_id = TENCENT_MINUTE_CONTRACT_ID
    upstream = TENCENT_MINUTE_UPSTREAM
    capabilities = FreeDataCapabilities(
        display=True,
        research=True,
        paper_confirmation=False,
        reasons=("DISPLAY_AND_RESEARCH_ONLY", "NO_EXECUTION_EVIDENCE"),
        data_domains=(
            "intraday_1m", "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
        ),
        delay_label="UNKNOWN",
    )

    def __init__(self, *, opener=None, timeout: float | None = None) -> None:
        self._opener = opener
        self._timeout = _bounded_free_timeout(
            timeout, default=_DEFAULT_TIMEOUT_SECONDS, maximum=_MAX_TIMEOUT_SECONDS,
        )

    def _get_json(self, url: str) -> dict[str, Any]:
        req = Request(url, headers=dict(_HEADERS), method="GET")
        opener = self._opener if self._opener is not None else market_opener(_NoRedirectHandler())
        try:
            with opener.open(req, timeout=self._timeout) as resp:
                status = getattr(resp, "status", None)
                if status is None and hasattr(resp, "getcode"):
                    status = resp.getcode()
                if status is not None and int(status) != 200:
                    raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", f"HTTP {status}")
                raw = resp.read(_MAX_BODY_BYTES + 1)
        except FreeMarketDataError:
            raise
        except HTTPError as exc:
            code = "FREE_DATA_RATE_LIMITED" if exc.code == 429 else "FREE_DATA_UPSTREAM_UNAVAILABLE"
            raise FreeMarketDataError(code, f"HTTP {exc.code}") from exc
        except (URLError, TimeoutError, OSError) as exc:
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "network error") from exc
        if len(raw) > _MAX_BODY_BYTES:
            raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "response exceeds size limit")
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "invalid JSON") from exc
        if not isinstance(parsed, dict):
            raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "JSON root must be object")
        return parsed

    def fetch_intraday(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        minutes: int | None = None,
        interval: str | None = None,
        limit: int = 240,
        begin: str | None = None,
        end: str | None = None,
    ) -> tuple[dict[str, Any], ...]:
        del begin, end
        if minutes is None and isinstance(interval, str) and interval.endswith("m") and interval != "1mo":
            try:
                minutes = int(interval[:-1])
            except ValueError as exc:
                raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "invalid interval") from exc
        if type(minutes) is not int or minutes not in _ALLOWED_MINUTES:
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "minutes must be 1, 5, 15, 30, or 60")
        if type(limit) is not int or not 1 <= limit <= _MAX_LIMIT:
            bound_limit = max(20, min(_MAX_LIMIT, int(limit) if isinstance(limit, int) else 240))
        else:
            bound_limit = limit

        identities = _validated_symbol_scope(symbols)
        collected: list[dict[str, Any]] = []
        for code, exchange in identities:
            tx_key = _tencent_code(code, exchange)
            if minutes == 1:
                url = f"{_MINUTE_URL}?{urlencode({'code': tx_key})}"
                payload = self._get_json(url)
                collected.extend(
                    _parse_1m_payload(
                        payload, tx_key=tx_key, code=code, exchange=exchange, limit=bound_limit,
                    )
                )
            else:
                req_count = max(60, min(_MAX_LIMIT, bound_limit))
                url = f"{_MKLINE_URL}?{urlencode({'param': f'{tx_key},m{minutes},,{req_count}'})}"
                payload = self._get_json(url)
                collected.extend(
                    _parse_mkline_payload(
                        payload, tx_key=tx_key, code=code, exchange=exchange,
                        minutes=minutes, limit=bound_limit,
                    )
                )
        return tuple(collected)


__all__ = [
    "TENCENT_MINUTE_CONTRACT_ID",
    "TENCENT_MINUTE_PROVIDER_ID",
    "TENCENT_MINUTE_UPSTREAM",
    "TencentMinuteAshareProvider",
]
