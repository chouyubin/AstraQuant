"""Read-only market terminal data for the product UI.

The terminal deliberately separates display data from execution evidence.  The
current product provider can supply observed daily/intraday bars for charting,
but it does not prove executable liquidity or a broker fill.  This module
therefore never creates orders, changes the Paper ledger, or promotes a data
response to execution readiness.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import json
import re
from threading import RLock
import time
from typing import Any

from aq_next.data.akshare_free_market_data import (
    AKSHARE_PROVIDER_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_SINA_UPSTREAM,
    AKSHARE_SINA_MINUTE_CONTRACT_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
    AkshareAshareProvider,
)
from aq_next.data.free_market_data import (
    BAOSTOCK_PROVIDER_CONTRACT_ID,
    BAOSTOCK_PROVIDER_ID,
    EFINANCE_PROVIDER_ID,
    FreeMarketDataError,
    HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
    HITHINK_FINANCE_PROVIDER_ID,
    YAHOO_FINANCE_PROVIDER_CONTRACT_ID,
    YAHOO_FINANCE_PROVIDER_ID,
    EfinanceAshareProvider,
    SHANGHAI,
    latest_available_trade_date,
)
from aq_next.data.market_source_selection import (
    MarketSourceCandidate, MarketSourceSelector, MarketSourceUnavailable, source_selection,
)
from aq_next.data.freshness import assess_market_freshness
from aq_next.data.source_settings import DEFAULT_MINUTE_SOURCE_ORDER, normalize_minute_source_order
from aq_next.data.tencent_minute_provider import (
    TENCENT_MINUTE_CONTRACT_ID,
    TENCENT_MINUTE_PROVIDER_ID,
    TENCENT_MINUTE_UPSTREAM,
    TencentMinuteAshareProvider,
)


_SYMBOL = re.compile(r"^[0-9]{6}(?:\.(SH|SZ|BJ))?$")
_INTERVALS = {"1d", "1w", "1mo", "1m", "5m", "15m", "30m", "60m"}
_LIMIT_MIN, _LIMIT_MAX = 20, 2000
_DAILY_LOOKBACK_DAYS_PER_BAR = 4
_DAILY_MAX_LOOKBACK_DAYS = 480
_CACHE_TTL_SECONDS = 5.0
_MAX_CACHE_ENTRIES = 64
_PUBLIC_FAILURE_CODE = re.compile(r"(?:MARKET|FREE_DATA|BAOSTOCK|YAHOO)_[A-Z0-9_]{1,80}")

# UI/settings keys remain stable while chart payloads carry the adapter's
# versioned public identity. Supplying either form selects exactly one source.
_SOURCE_KEY_TO_PROVIDER_ID = {
    "EFINANCE": EFINANCE_PROVIDER_ID,
    "AKSHARE": AKSHARE_PROVIDER_ID,
    "TENCENT_MINUTE": TENCENT_MINUTE_PROVIDER_ID,
    "BAOSTOCK": BAOSTOCK_PROVIDER_ID,
    "YAHOO_FINANCE": YAHOO_FINANCE_PROVIDER_ID,
    "HITHINK_FINANCE_API": HITHINK_FINANCE_PROVIDER_ID,
}
_PROVIDER_ID_TO_SOURCE_KEY = {
    provider_id.upper(): source_key
    for source_key, provider_id in _SOURCE_KEY_TO_PROVIDER_ID.items()
}
_PUBLIC_LOCKED_SOURCES = _SOURCE_KEY_TO_PROVIDER_ID.keys() - {"HITHINK_FINANCE_API"}
_SOURCE_KEY_TO_CONTRACT_ID = {
    "EFINANCE": EFINANCE_PROVIDER_ID,
    "AKSHARE": AKSHARE_PROVIDER_ID,
    "TENCENT_MINUTE": TENCENT_MINUTE_CONTRACT_ID,
    "BAOSTOCK": BAOSTOCK_PROVIDER_CONTRACT_ID,
    "YAHOO_FINANCE": YAHOO_FINANCE_PROVIDER_CONTRACT_ID,
    "HITHINK_FINANCE_API": HITHINK_FINANCE_PROVIDER_CONTRACT_ID,
}
_SOURCE_KEY_TO_DATA_DOMAINS = {
    "EFINANCE": (
        "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
        "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
    ),
    "AKSHARE": (
        "daily_ohlcv_raw", "daily_ohlcv_adjusted", "intraday_1m",
        "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
    ),
    "TENCENT_MINUTE": (
        "intraday_1m", "intraday_5m", "intraday_15m", "intraday_30m", "intraday_60m",
    ),
    "BAOSTOCK": ("historical_daily_bars",),
    "YAHOO_FINANCE": ("daily_ohlcv",),
    "HITHINK_FINANCE_API": ("historical_daily",),
}
_SOURCE_KEY_TO_UPSTREAM = {
    "EFINANCE": "EASTMONEY",
    "AKSHARE": "TENCENT_DAILY_SINA_MINUTE",
    "TENCENT_MINUTE": TENCENT_MINUTE_UPSTREAM,
    "BAOSTOCK": "BAOSTOCK",
    "YAHOO_FINANCE": "YAHOO_FINANCE",
    "HITHINK_FINANCE_API": "HITHINK_FUYAO",
}


def _source_key(value: str) -> str:
    normalized = value.strip().upper()
    return _PROVIDER_ID_TO_SOURCE_KEY.get(normalized, normalized)


def _is_hithink_cache_entry(key, payload) -> bool:
    if len(key) > 3 and key[3] == "HITHINK_FINANCE_API":
        return True
    data = payload.get("data") if type(payload) is dict else None
    if type(data) is not dict:
        return False
    return any(
        data.get(field) == HITHINK_FINANCE_PROVIDER_ID
        for field in ("provider", "provider_id", "source_key")
    )


def _intraday_label_lag_minutes(interval: str) -> int:
    minutes = int(interval[:-1])
    return max(5, minutes + min(minutes, 15))


class MarketTerminalError(ValueError):
    """Stable error returned to the local UI for a market read failure."""

    def __init__(self, code: str, message: str = "", *, selection=None) -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.selection = selection


def _normalize_symbol(value: object) -> str:
    if not isinstance(value, str):
        raise MarketTerminalError("MARKET_SYMBOL_INVALID")
    symbol = value.strip().upper()
    if _SYMBOL.fullmatch(symbol) is None:
        raise MarketTerminalError("MARKET_SYMBOL_INVALID")
    if "." in symbol:
        return symbol
    exchange = "SH" if symbol.startswith(("5", "6")) else "SZ"
    if symbol.startswith(("4", "8", "920")):
        exchange = "BJ"
    return f"{symbol}.{exchange}"


def _decimal(value: object, field: str) -> str:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise MarketTerminalError("MARKET_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed <= 0:
        raise MarketTerminalError("MARKET_VALUE_INVALID", field)
    return format(parsed, "f")


def _number(value: object, field: str) -> int:
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise MarketTerminalError("MARKET_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed < 0 or parsed != parsed.to_integral_value():
        raise MarketTerminalError("MARKET_VALUE_INVALID", field)
    return int(parsed)


def _as_iso(value: object, *, intraday: bool) -> str:
    if isinstance(value, date) and not isinstance(value, datetime):
        return value.isoformat()
    if not isinstance(value, str) or not value.strip():
        raise MarketTerminalError("MARKET_TIME_INVALID")
    text = value.strip()
    if not intraday:
        try:
            return date.fromisoformat(text[:10]).isoformat()
        except ValueError as exc:
            raise MarketTerminalError("MARKET_TIME_INVALID") from exc
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError as exc:
        raise MarketTerminalError("MARKET_TIME_INVALID") from exc
    if parsed.tzinfo is None:
        # efinance's intraday rows are Shanghai local time without an offset.
        from zoneinfo import ZoneInfo

        parsed = parsed.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
    return parsed.isoformat()


def _daily_bar(row: Any) -> dict[str, Any]:
    return {
        "time": _as_iso(row.trade_date, intraday=False),
        "open": _decimal(row.open, "open"),
        "high": _decimal(row.high, "high"),
        "low": _decimal(row.low, "low"),
        "close": _decimal(row.close, "close"),
        "volume": _number(row.volume, "volume"),
        "source": row.source,
        **({"provider_id": row.provider_id} if getattr(row, "provider_id", "") else {}),
        **({"provider_contract_id": row.provider_contract_id} if getattr(row, "provider_contract_id", "") else {}),
        **({"upstream": row.upstream} if getattr(row, "upstream", "") else {}),
        **({"source_available_at": row.source_available_at.isoformat()}
           if getattr(row, "source_available_at", None) is not None else {}),
        **({"raw_row_sha256": row.raw_row_sha256} if getattr(row, "raw_row_sha256", None) else {}),
    }


def _intraday_bar(row: dict[str, Any]) -> dict[str, Any]:
    def value(field: str):
        return row.get(field) if isinstance(row, dict) else getattr(row, field, None)

    return {
        "time": _as_iso(value("event_time"), intraday=True),
        "open": _decimal(value("open"), "open"),
        "high": _decimal(value("high"), "high"),
        "low": _decimal(value("low"), "low"),
        "close": _decimal(value("close"), "close"),
        "volume": _number(value("volume"), "volume"),
        "source": str(value("source") or "UNKNOWN"),
        **({"raw_row_sha256": value("raw_payload_sha256")} if value("raw_payload_sha256") else {}),
    }


def _period_bars(bars: list[dict[str, Any]], interval: str) -> list[dict[str, Any]]:
    """Reuse pandas calendar grouping; prices stay Decimal, volumes integers.

    Only observed RAW daily rows participate. Empty periods are not filled,
    and a period label is not substituted for the last actual observation.
    This is a display aggregation, with no completeness or execution attestation.
    """
    import pandas as pd

    if not bars:
        return []
    frame = pd.DataFrame(bars, dtype=object)
    for field in ("open", "high", "low", "close"):
        frame[field] = frame[field].map(Decimal)
    periods = pd.DatetimeIndex(frame["time"]).to_period("W-SUN" if interval == "1w" else "M")
    grouped = frame.groupby(periods, sort=True).agg(
        time=("time", "last"), first_observed=("time", "first"),
        open=("open", "first"), high=("high", "max"), low=("low", "min"),
        close=("close", "last"), volume=("volume", "sum"),
        sources=("source", lambda values: sorted(set(values))),
        daily_bar_count=("time", "size"),
    )
    return [
        {"time": row["time"], **{field: format(row[field], "f") for field in ("open", "high", "low", "close")},
         "volume": int(row["volume"]), "source": row["sources"][0] if len(row["sources"]) == 1 else "MIXED_OBSERVED",
         "sources": row["sources"], "period_start": period.start_time.date().isoformat(),
         "period_end": period.end_time.date().isoformat(), "first_observed": row["first_observed"],
         "daily_bar_count": int(row["daily_bar_count"])}
        for period, row in grouped.iterrows()
    ]


class MarketTerminal:
    """Bounded, cached read adapter used by the home-page terminal."""

    def __init__(self, provider: Any | None = None, *, clock=None, wall_clock=None) -> None:
        self._provider = provider
        self._configured_provider = provider
        self._providers = {}
        self._clock = clock or time.monotonic
        self._wall_clock = wall_clock or (lambda: datetime.now().astimezone())
        self._source_selector = MarketSourceSelector(self._clock)
        self._lock = RLock()
        self._cache: dict[tuple[str, str, int, str | None], tuple[float, dict[str, Any]]] = {}
        self._locked_failures: dict[tuple[str, str, int, str | None], str] = {}

    def _get_providers(self, provider_id: str | None = None, *, hithink_provider_factory=None):
        if provider_id is not None:
            if type(provider_id) is not str or not provider_id.strip():
                raise MarketTerminalError("MARKET_PROVIDER_INVALID")
            requested_id = provider_id.strip().upper()
            source_key = _source_key(provider_id)
            expected_id = _SOURCE_KEY_TO_PROVIDER_ID.get(source_key)
            if self._configured_provider is not None:
                actual_id = str(getattr(self._configured_provider, "provider_id", "")).upper()
                if actual_id not in {requested_id, str(expected_id or "").upper()}:
                    raise MarketTerminalError("MARKET_PROVIDER_NOT_FOUND")
                return (self._configured_provider,)
            if source_key == "EFINANCE":
                return (EfinanceAshareProvider(),)
            if source_key == "AKSHARE":
                return (AkshareAshareProvider(),)
            if source_key == "TENCENT_MINUTE":
                return (TencentMinuteAshareProvider(),)
            if source_key == "HITHINK_FINANCE_API":
                if not callable(hithink_provider_factory):
                    raise MarketTerminalError("HITHINK_PROFILE_BINDING_REQUIRED")
                try:
                    provider = hithink_provider_factory()
                    actual_provider_id = getattr(provider, "provider_id", None)
                except MarketTerminalError:
                    raise
                except FreeMarketDataError as exc:
                    raise MarketTerminalError(exc.code) from exc
                except Exception as exc:
                    raise MarketTerminalError("HITHINK_PROVIDER_NOT_READY") from exc
                if (
                    type(actual_provider_id) is not str
                    or actual_provider_id.upper() != HITHINK_FINANCE_PROVIDER_ID.upper()
                ):
                    raise MarketTerminalError("HITHINK_PROVIDER_ID_MISMATCH")
                return (provider,)
            try:
                if source_key == "BAOSTOCK":
                    from aq_next.data.baostock_free_market_data import BaoStockAshareProvider
                    return (BaoStockAshareProvider(),)
                if source_key == "YAHOO_FINANCE":
                    from aq_next.data.yahoo_free_market_data import YahooFinanceAshareProvider
                    return (YahooFinanceAshareProvider(),)
            except (ImportError, ModuleNotFoundError) as exc:
                raise MarketTerminalError("MARKET_ADAPTER_NOT_INSTALLED") from exc
            raise MarketTerminalError("MARKET_PROVIDER_NOT_FOUND")
        if self._configured_provider is not None:
            return (self._configured_provider,)
        raise MarketTerminalError("MARKET_PROVIDER_INVALID")

    def _builtin_provider(self, source_key):
        with self._lock:
            provider = self._providers.get(source_key)
            if provider is None:
                provider = self._get_providers(source_key)[0]
                self._providers[source_key] = provider
        return provider

    def _display_bars(self, provider, symbol, interval, requested_at, limit, *, check_freshness=False):
        intraday = interval.endswith("m") and interval != "1mo"
        market_now = requested_at.astimezone(SHANGHAI)
        bars = self._fetch(provider, symbol, interval, market_now.date(), limit)
        if intraday:
            bars = [bar for bar in bars if datetime.fromisoformat(bar["time"]) <= requested_at]
        if not bars:
            raise MarketTerminalError("MARKET_DATA_EMPTY")
        if check_freshness and getattr(provider, "provider_id", None) in {
            EFINANCE_PROVIDER_ID, AKSHARE_PROVIDER_ID, TENCENT_MINUTE_PROVIDER_ID,
        }:
            last = max(bar["time"] for bar in bars)
            if intraday:
                # Across a closure the last observed bar remains a legitimate
                # display mark. During the session allow two completed bars.
                local_minute = market_now.hour * 60 + market_now.minute
                start_minute = 570 if local_minute < 690 else 780
                max_lag = _intraday_label_lag_minutes(interval)
                if (market_now.weekday() < 5
                        and (570 <= local_minute < 690 or 780 <= local_minute < 897)
                        and local_minute >= start_minute + max_lag
                        and assess_market_freshness(
                            source=provider.provider_id, observed_at=last, now=market_now,
                            max_age_seconds=max_lag * 60,
                        )["freshness_status"] == "STALE"):
                    raise MarketTerminalError("MARKET_SOURCE_STALE")
            else:
                bound = latest_available_trade_date(market_now) - timedelta(days=7)
                if date.fromisoformat(last) < bound:
                    raise MarketTerminalError("MARKET_SOURCE_STALE")
        return bars

    def _auto_display(self, symbol, interval, requested_at, limit, *, minute_source_order=None):
        intraday = interval not in {"1d", "1w", "1mo"}
        akshare_upstream = (
            AKSHARE_SINA_UPSTREAM if intraday
            else AKSHARE_EASTMONEY_UPSTREAM if symbol.endswith(".BJ")
            else AKSHARE_TENCENT_UPSTREAM
        )

        def read(key):
            provider = self._builtin_provider(key)
            capabilities = getattr(provider, "capabilities", None)
            if capabilities is not None and capabilities.display is not True:
                raise MarketTerminalError("MARKET_PROVIDER_CAPABILITY_UNAVAILABLE")
            return provider, self._display_bars(
                provider, symbol, interval, requested_at, limit, check_freshness=True,
            )

        if intraday:
            try:
                order = (
                    normalize_minute_source_order(minute_source_order)
                    if minute_source_order is not None
                    else list(DEFAULT_MINUTE_SOURCE_ORDER)
                )
            except ValueError as exc:
                raise MarketTerminalError("MARKET_MINUTE_ORDER_INVALID") from exc
            candidate_map = {
                "AKSHARE": MarketSourceCandidate("AKSHARE", AKSHARE_SINA_UPSTREAM, lambda: read("AKSHARE")),
                "EFINANCE": MarketSourceCandidate("EFINANCE", "EASTMONEY", lambda: read("EFINANCE")),
                "TENCENT_MINUTE": MarketSourceCandidate("TENCENT_MINUTE", TENCENT_MINUTE_UPSTREAM, lambda: read("TENCENT_MINUTE")),
            }
            return self._source_selector.read(
                "QUOTE", (symbol, interval), tuple(candidate_map[k] for k in order),
                errors=(FreeMarketDataError, MarketTerminalError),
                data_at=lambda result: max(bar["time"] for bar in result[1]),
            )

        return self._source_selector.read(
            "QUOTE", (symbol, interval), (
                MarketSourceCandidate("EFINANCE", "EASTMONEY", lambda: read("EFINANCE")),
                MarketSourceCandidate("AKSHARE", akshare_upstream, lambda: read("AKSHARE")),
            ), errors=(FreeMarketDataError, MarketTerminalError),
            data_at=lambda result: max(bar["time"] for bar in result[1]),
        )

    def cached_source_selection(self, symbol, interval, limit, provider_id):
        normalized = _normalize_symbol(symbol)
        locked = _source_key(provider_id) if provider_id else None
        key = (normalized, interval, limit, locked)
        with self._lock:
            cached = self._cache.get(key)
            failure = self._locked_failures.get(key)
            if failure is not None:
                return source_selection(
                    "QUOTE", "UNAVAILABLE", locked=locked, reason=failure,
                    data_at=cached[1]["quote"]["as_of"] if cached is not None else None,
                )
            if cached is not None:
                selection = cached[1].get("source_selection")
                if selection is not None:
                    if self._clock() - cached[0] >= _CACHE_TTL_SECONDS:
                        return {**selection, "state": "STALE", "reason_code": "MARKET_DISPLAY_CACHE_EXPIRED"}
                    return dict(selection)
        return source_selection("QUOTE", "NOT_OBSERVED", locked=locked)

    def _remember_locked_failure(self, key: tuple[str, str, int, str | None], code: str) -> None:
        # The shared status route has no account-bound provider context.
        if key[3] not in _PUBLIC_LOCKED_SOURCES:
            return
        reason = code if type(code) is str and _PUBLIC_FAILURE_CODE.fullmatch(code) else "MARKET_UPSTREAM_UNAVAILABLE"
        with self._lock:
            self._locked_failures.pop(key, None)
            self._locked_failures[key] = reason
            if len(self._locked_failures) > _MAX_CACHE_ENTRIES:
                del self._locked_failures[next(iter(self._locked_failures))]

    def cached_marks(self) -> dict[str, dict[str, Any]]:
        """Project existing display quotes without fetching or extending TTL."""
        now = self._clock()
        with self._lock:
            stale_keys = [
                key for key, (_observed, payload) in self._cache.items()
                if _is_hithink_cache_entry(key, payload)
            ]
            for stale_key in stale_keys:
                self._cache.pop(stale_key, None)
            cached = sorted(self._cache.values(), key=lambda row: row[0])
            marks = {}
            for observed, payload in cached:
                quote, data = payload["quote"], payload["data"]
                instrument = payload["instrument_id"]
                marks[instrument] = {
                    "instrument_id": instrument, "price": quote["last"],
                    "as_of": quote["as_of"], "provider": data["provider"],
                    "observed_at": data["fresh_at"], "cache_age_seconds": max(0, now - observed),
                    "display_only": data["display_only"], "execution_evidence": data["execution_evidence"],
                }
            return marks

    @staticmethod
    def _fetch(provider, normalized, interval, today, limit):
        if interval in {"1d", "1w", "1mo"}:
            # This read path only feeds the display chart. Request enough
            # recent calendar days for the requested bars, with a hard source
            # quality bound: older Tencent history contains fractional-volume
            # rows that cannot safely be presented as integer share counts.
            lookback_days = min(
                _DAILY_MAX_LOOKBACK_DAYS,
                max(80, limit * _DAILY_LOOKBACK_DAYS_PER_BAR) if interval == "1d" else _DAILY_MAX_LOOKBACK_DAYS,
            )
            begin = today - timedelta(days=lookback_days)
            rows = provider.fetch_daily(
                [normalized], begin=begin.isoformat(), end=today.isoformat(), adjusted=False
            )
            instrument_id = _instrument_id(normalized)
            bars = [_daily_bar(row) for row in rows if row.instrument_id == instrument_id]
            if any(not begin.isoformat() <= bar["time"] <= today.isoformat() for bar in bars):
                raise MarketTerminalError("MARKET_TIME_INVALID")
            if len({bar["time"] for bar in bars}) != len(bars):
                raise MarketTerminalError("MARKET_TIME_INVALID")
            bars.sort(key=lambda bar: bar["time"])
            return bars if interval == "1d" else _period_bars(bars, interval)
        minutes = int(interval[:-1])
        if isinstance(provider, AkshareAshareProvider):
            rows = provider.fetch_intraday([normalized], minutes=minutes)
        elif isinstance(provider, TencentMinuteAshareProvider):
            rows = provider.fetch_intraday([normalized], minutes=minutes, limit=limit)
        else:
            begin = today - timedelta(days=10)
            rows = provider.fetch_intraday(
                [normalized], begin=begin.isoformat(), end=today.isoformat(), minutes=minutes
            )
        instrument_id = _instrument_id(normalized)
        return [
            _intraday_bar(row) for row in rows
            if (row.get("instrument_id") if isinstance(row, dict) else getattr(row, "instrument_id", None))
            == instrument_id
        ]

    def _read_ifind(self, symbol, interval, limit, reader, history_mode="REMOTE", security_query=None):
        if not callable(reader):
            raise MarketTerminalError("IFIND_PROFILE_BINDING_REQUIRED")
        try:
            now = self._wall_clock()
            if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
                raise MarketTerminalError("MARKET_TIME_INVALID")
            beijing = now.astimezone(timezone(timedelta(hours=8)))
            if interval == "1d":
                from aq_next.data.configured_history import MAX_RANGE_DAYS
                start = (beijing.date() - timedelta(days=min(MAX_RANGE_DAYS - 1, _DAILY_MAX_LOOKBACK_DAYS,
                           max(80, limit * _DAILY_LOOKBACK_DAYS_PER_BAR)))).isoformat()
                end = beijing.date().isoformat()
            else:
                end_time = beijing.replace(second=0, microsecond=0)
                begin_time = end_time.replace(hour=9, minute=30)
                if end_time < begin_time:
                    raise MarketTerminalError("IFIND_MINUTE_NO_SESSION")
                if end_time.hour * 60 + end_time.minute > 900:
                    end_time = end_time.replace(hour=15, minute=0)
                elif 690 < end_time.hour * 60 + end_time.minute < 780:
                    end_time = end_time.replace(hour=11, minute=30)
                start, end = begin_time.isoformat(), end_time.isoformat()
            local = history_mode == "LOCAL_HISTORY"
            response = reader(symbol, interval=interval, start=start, end=end,
                              **({"source_mode": "LOCAL_HISTORY"} if local else {}),
                              **({"security_query": security_query} if security_query is not None else {}))
            if (type(response) is not dict or response.get("provider_id") != "IFIND"
                    or response.get("symbol") != symbol or response.get("interval") != interval
                    or response.get("source_mode", "REMOTE") != history_mode
                    or any(response.get(key) is not False for key in (
                        "paper_data_eligible", "execution_authority", "model_input_authorized"))):
                raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
            security = None
            if security_query is not None:
                from aq_next.data.configured_history import _validated_ifind_security
                security = _validated_ifind_security(response.get("security"), security_query, symbol)
            source, rows = response.get("source"), response.get("rows")
            contracts = {"ifind_minute_ohlc"} if interval == "1m" else {"ifind_daily_history", "ifind_history_data"}
            local_contracts = source.get("contracts") if type(source) is dict else None
            contract_valid = (type(source) is dict and source.get("provider_contract_id") in contracts)
            if local:
                contract_valid = (type(local_contracts) is list and bool(local_contracts)
                    and all(type(item) is str and item in contracts for item in local_contracts)
                    and source.get("provider_contract_id") == (local_contracts[0] if len(local_contracts) == 1 else None))
            if (type(source) is not dict or source.get("provider_id") != "IFIND"
                    or not contract_valid
                    or type(rows) is not list or len(rows) > 5000):
                raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
            from aq_next.data.configured_history import _ifind_binding_revision
            binding_revision = ({"source_revision": None, "source_revision_status": "HISTORICAL_UNTRACKED"}
                                if local else _ifind_binding_revision(source))
            source = {key: value for key, value in source.items()
                      if key not in {"source_revision", "source_revision_status"}}
            retrieved = source.get("retrieved_at")
            if type(retrieved) is not str:
                raise MarketTerminalError("MARKET_TIME_INVALID")
            stamp = datetime.fromisoformat(retrieved.replace("Z", "+00:00"))
            if stamp.tzinfo is None or stamp.utcoffset() is None:
                raise MarketTerminalError("MARKET_TIME_INVALID")
            missing = response.get("missing")
            if type(missing) is not list:
                raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
            for item in missing:
                if (type(item) is not dict or type(item.get("code")) is not str
                        or re.fullmatch(r"[A-Z][A-Z0-9_]{1,100}", item["code"]) is None):
                    raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
            if not rows:
                status = source.get("status")
                code = status if type(status) is str and re.fullmatch(r"IFIND_[A-Z0-9_]{1,90}", status) else "IFIND_CHART_NO_DATA"
                raise MarketTerminalError(code)
            bars, seen = [], set()
            for row in rows:
                if (type(row) is not dict or row.get("provider_id") != "IFIND"
                        or row.get("volume") is not None or row.get("amount") is not None):
                    raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
                if local:
                    acquired = row.get("retrieved_at")
                    if (row.get("instrument_id") != _instrument_id(symbol)
                            or row.get("provider_contract_id") not in local_contracts
                            or type(row.get("receipt_digest")) is not str
                            or re.fullmatch(r"[0-9a-f]{64}", row["receipt_digest"]) is None
                            or type(acquired) is not str):
                        raise MarketTerminalError("MARKET_IFIND_SOURCE_INVALID")
                    acquired_stamp = datetime.fromisoformat(acquired.replace("Z", "+00:00"))
                    if acquired_stamp.tzinfo is None or acquired_stamp.utcoffset() is None:
                        raise MarketTerminalError("MARKET_TIME_INVALID")
                value = row.get("timestamp" if interval == "1m" else "date")
                if type(value) is not str:
                    raise MarketTerminalError("MARKET_TIME_INVALID")
                if interval == "1m":
                    from aq_next.data.ifind_history import _minute_time, _minute_session_time
                    value_time = _minute_time(value)
                    if (not datetime.fromisoformat(start) <= value_time <= datetime.fromisoformat(end)
                            or not _minute_session_time(value_time)):
                        raise MarketTerminalError("MARKET_TIME_INVALID")
                    value = value_time.isoformat()
                else:
                    value = date.fromisoformat(value).isoformat()
                    if not start <= value <= end:
                        raise MarketTerminalError("MARKET_TIME_INVALID")
                if value in seen:
                    raise MarketTerminalError("MARKET_TIME_INVALID")
                seen.add(value)
                prices = {field: _decimal(row.get(field), field) for field in ("open", "high", "low", "close")}
                if (Decimal(prices["high"]) < max(map(Decimal, prices.values()))
                        or Decimal(prices["low"]) > min(map(Decimal, prices.values()))):
                    raise MarketTerminalError("MARKET_VALUE_INVALID")
                bars.append({"time": value, **prices, "volume": None, "amount": None,
                             "source": "IFIND", "provider_id": "IFIND",
                             "provider_contract_id": row["provider_contract_id"] if local else source["provider_contract_id"],
                             "upstream": row.get("upstream") if local else source.get("upstream"), "source_available_at": None,
                             **({"retrieved_at": row["retrieved_at"], "receipt_digest": row["receipt_digest"]} if local else {})})
            gap_times = set()
            for item in missing:
                if item["code"] != "IFIND_MINUTE_PRICE_MISSING":
                    continue
                from aq_next.data.ifind_history import _minute_time, _minute_session_time
                gap = _minute_time(item.get("timestamp"))
                if (interval != "1m" or item.get("field") not in {"open", "high", "low", "close"}
                        or not datetime.fromisoformat(start) <= gap <= datetime.fromisoformat(end)
                        or not _minute_session_time(gap) or gap.isoformat() in seen):
                    raise MarketTerminalError("MARKET_TIME_INVALID")
                gap_times.add(gap.isoformat())
            bars = sorted(bars, key=lambda bar: bar["time"])[-limit:]
            return {"symbol": symbol, "instrument_id": _instrument_id(symbol), "interval": interval,
                    **({"source_mode": "LOCAL_HISTORY"} if local else {}),
                    **({"security": security} if security_query is not None else {}),
                    "bars": bars, "source": source, "missing": missing,
                    "quote": {"last": bars[-1]["close"], "price_basis": "BAR_CLOSE",
                              "previous_close": None, "change": None, "change_pct": None,
                              "high": format(max(Decimal(row["high"]) for row in bars), "f"),
                              "low": format(min(Decimal(row["low"]) for row in bars), "f"),
                              "volume": None, "amount": None, "as_of": bars[-1]["time"]},
                    "data": {"origin": "LOCAL_IFIND_HISTORY_UNVERIFIED" if local else "OBSERVED_PROVIDER_UNVERIFIED", "provider": "IFIND",
                             **binding_revision,
                             "provider_id": "IFIND", "source_key": "IFIND",
                             "provider_contract_id": source["provider_contract_id"],
                             "upstream": source.get("upstream"), "transport": "LOCAL_RECEIPT" if local else "HTTP_POLL",
                             "fresh_at": None if local else retrieved, "retrieved_at": retrieved,
                             "source_available_at": None, "volume_status": "UNVERIFIED",
                             "amount_status": "UNVERIFIED", "rights_status": "UNKNOWN",
                             "price_gap_count": len(gap_times),
                             "price_completeness": "PARTIAL" if gap_times else "UNATTESTED",
                             "freshness_status": "HISTORICAL" if local else "UNVERIFIED", "display_only": True, "display": True,
                             "execution_evidence": False, "paper_data_eligible": False,
                             "model_input_authorized": False, "execution_authority": False,
                             "paper_confirmation": False, "paper_eligibility": "NOT_QUALIFIED",
                             "cache_status": "STORED_PRICE_ONLY" if local else "NOT_STORED"}}
        except MarketTerminalError:
            raise
        except Exception as exc:
            from aq_next.data.configured_history import ConfiguredHistoryError
            from aq_next.persistence.profile_lease import ProfileLeaseError
            if isinstance(exc, (ConfiguredHistoryError, ProfileLeaseError)):
                raise MarketTerminalError(exc.code) from None
            raise MarketTerminalError("MARKET_IFIND_RESPONSE_INVALID") from None

    def read_daily_history(self, symbol, *, limit=120, adjustment="raw", provider_id=None, **options):
        """Research series only. Adjusted prices never enter live marks or execution caches."""
        if adjustment not in {"qfq", "raw"}:
            raise MarketTerminalError("MARKET_ADJUSTMENT_INVALID")
        raw = self.read(symbol, interval="1d", limit=limit, provider_id=provider_id, **options)
        series = {"symbol": raw["symbol"], "bars": raw["bars"], "adjustment_status": "RAW"}
        if adjustment == "raw":
            return series
        series["adjustment_status"] = "RAW_FALLBACK"
        if (provider_id or "").upper() == "IFIND":
            return series
        source = provider_id or raw["data"].get("source_key") or raw["data"].get("provider")
        try:
            provider = self._get_providers(source, hithink_provider_factory=options.get("hithink_provider_factory"))[0]
            rows = provider.fetch_daily([raw["symbol"]], begin=raw["bars"][0]["time"],
                                        end=raw["bars"][-1]["time"], adjusted=True)
            selected = [r for r in rows if r.instrument_id == raw["instrument_id"]]
            modes = {"AKSHARE_EM_QFQ", "AKSHARE_TX_QFQ", "EFINANCE_FQT1",
                     "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2", "HITHINK_FORWARD_ADJUSTED"}
            if selected and all(row.adjustment in modes for row in selected):
                bars = sorted((_daily_bar(row) for row in selected), key=lambda item: item["time"])
                if [bar["time"] for bar in bars] == [bar["time"] for bar in raw["bars"]]:
                    series.update(bars=bars, adjustment_status="QFQ")
        except (MarketTerminalError, FreeMarketDataError, OSError, ValueError, NotImplementedError):
            return series
        return series

    def read(
        self, symbol: object, *, interval: str = "1d", limit: int = 120,
        provider_id: str | None = None, hithink_provider_factory=None, ifind_history_reader=None,
        ifind_history_mode="REMOTE", ifind_security_query=None,
        minute_source_order: list[str] | tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        normalized = _normalize_symbol(symbol)
        ifind_requested = type(provider_id) is str and _source_key(provider_id) == "IFIND"
        if ifind_security_query is not None:
            if type(symbol) is not str or symbol != normalized:
                raise MarketTerminalError("IFIND_SYMBOL_FORMAT_INVALID")
            if not ifind_requested or ifind_history_mode != "REMOTE" or interval != "1m":
                raise MarketTerminalError("MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED")
            from aq_next.data.ifind_history import validate_security_query, IfindHistoryError
            try:
                validate_security_query(ifind_security_query)
            except IfindHistoryError as exc:
                raise MarketTerminalError(exc.code) from None
        if (ifind_history_mode not in {"REMOTE", "LOCAL_HISTORY"}
                or (ifind_history_mode != "REMOTE" and not ifind_requested)):
            raise MarketTerminalError("MARKET_IFIND_HISTORY_MODE_INVALID")
        if ifind_history_mode == "LOCAL_HISTORY" and interval != "1d":
            raise MarketTerminalError("MARKET_IFIND_LOCAL_INTERVAL_UNSUPPORTED")
        if ifind_requested and interval not in {"1d", "1m"}:
            raise MarketTerminalError("MARKET_IFIND_INTERVAL_UNSUPPORTED")
        if not ifind_requested and interval not in _INTERVALS:
            raise MarketTerminalError("MARKET_INTERVAL_INVALID")
        if type(limit) is not int or not _LIMIT_MIN <= limit <= _LIMIT_MAX:
            raise MarketTerminalError("MARKET_LIMIT_INVALID")
        if provider_id is not None:
            if type(provider_id) is not str or not provider_id.strip():
                raise MarketTerminalError("MARKET_PROVIDER_INVALID")
            provider_id = _source_key(provider_id)
        if ifind_requested:
            # Account-bound protected data must never enter the shared display
            # cache, provider slot, or marks projected to the ledger consumer.
            payload = self._read_ifind(
                normalized, interval, limit, ifind_history_reader, ifind_history_mode, ifind_security_query,
            )
            payload["source_selection"] = source_selection(
                "QUOTE", "READY", source="IFIND", upstream=payload["data"].get("upstream"),
                data_at=payload["quote"]["as_of"], locked="IFIND",
            )
            payload["freshness"] = assess_market_freshness(
                source=payload["data"].get("provider"), observed_at=payload["quote"]["as_of"],
                now=self._wall_clock(), max_age_seconds=7 * 86400 if interval == "1d" else 120,
            )
            return payload
        key = (normalized, interval, limit, provider_id)
        hithink_requested = provider_id == "HITHINK_FINANCE_API"
        if hithink_requested:
            # A HiThink selection must re-read the protected settings on every
            # request. Never serve an old display cache after a key change or
            # revocation, and never retain a provider instance containing a key.
            with self._lock:
                stale_keys = [
                    cached_key for cached_key in self._cache
                    if _is_hithink_cache_entry(
                        cached_key,
                        self._cache[cached_key][1],
                    )
                ]
                for stale_key in stale_keys:
                    self._cache.pop(stale_key, None)
                if self._configured_provider is None:
                    self._provider = None
        else:
            now_mono = self._clock()
            expected_minute_order = None
            if interval not in {"1d", "1w", "1mo"} and provider_id is None and self._configured_provider is None:
                try:
                    expected_minute_order = (
                        normalize_minute_source_order(minute_source_order)
                        if minute_source_order is not None
                        else list(DEFAULT_MINUTE_SOURCE_ORDER)
                    )
                except ValueError as exc:
                    raise MarketTerminalError("MARKET_MINUTE_ORDER_INVALID") from exc
            with self._lock:
                cached = self._cache.get(key)
                if cached is not None:
                    cached_order = (cached[1].get("data") or {}).get("minute_failover_order")
                    if _is_hithink_cache_entry(key, cached[1]):
                        self._cache.pop(key, None)
                    elif (now_mono - cached[0] < _CACHE_TTL_SECONDS
                          and (expected_minute_order is None or cached_order == expected_minute_order)):
                        return cached[1]
        try:
            requested_at = self._wall_clock().astimezone()
            if provider_id is None and self._configured_provider is None:
                (provider, bars), selection = self._auto_display(
                    normalized, interval, requested_at, limit, minute_source_order=minute_source_order,
                )
            else:
                provider = self._get_providers(
                    provider_id, hithink_provider_factory=hithink_provider_factory,
                )[0]
                if interval not in {"1d", "1w", "1mo"} and not callable(getattr(provider, "fetch_intraday", None)):
                    raise MarketTerminalError("MARKET_PROVIDER_CAPABILITY_UNAVAILABLE")
                bars = self._display_bars(
                    provider, normalized, interval, requested_at, limit, check_freshness=True,
                )
                selection = None
            if not hithink_requested:
                self._provider = provider
            actual_provider_id = str(getattr(provider, "provider_id", "UNKNOWN"))
            source_key = _source_key(actual_provider_id)
            capabilities = getattr(provider, "capabilities", None)
            bars = sorted(bars, key=lambda item: item["time"])[-limit:]
            if not bars:
                raise MarketTerminalError("MARKET_DATA_EMPTY")
            previous = bars[-2]["close"] if len(bars) > 1 else None
            last = bars[-1]
            upstream = (
                last.get("upstream")
                or last.get("source")
                or getattr(provider, "upstream", None)
                or _SOURCE_KEY_TO_UPSTREAM.get(source_key)
            )
            provider_contract_id = (
                last.get("provider_contract_id")
                or (AKSHARE_SINA_MINUTE_CONTRACT_ID
                    if source_key == "AKSHARE" and upstream == AKSHARE_SINA_UPSTREAM else None)
                or str(getattr(provider, "provider_contract_id", "") or "")
                or _SOURCE_KEY_TO_CONTRACT_ID.get(source_key, "")
            )
            if selection is None:
                selection = source_selection(
                    "QUOTE", "READY", source=source_key, upstream=upstream, data_at=last["time"],
                    locked=provider_id or source_key,
                )
            if provider_contract_id:
                for bar in bars:
                    bar.setdefault("provider_id", actual_provider_id)
                    bar.setdefault("provider_contract_id", provider_contract_id)
                    bar.setdefault("upstream", bar.get("source") or upstream)
                    bar.setdefault("source_available_at", None)
                    bar.setdefault("raw_row_sha256", None)
            last_value = Decimal(last["close"])
            previous_value = Decimal(previous) if previous is not None else None
            change = last_value - previous_value if previous_value is not None else None
            change_pct = (change / previous_value * Decimal("100")) if previous_value else None
            payload = {
                "symbol": normalized,
                "instrument_id": _instrument_id(normalized),
                "interval": interval,
                "bars": bars,
                "source_selection": selection,
                "quote": {
                    "last": last["close"],
                    "previous_close": previous,
                    "change": format(change, "f") if change is not None else None,
                    "change_pct": format(change_pct, "f") if change_pct is not None else None,
                    "high": max(Decimal(item["high"]) for item in bars).__format__("f"),
                    "low": min(Decimal(item["low"]) for item in bars).__format__("f"),
                    "volume": sum(item["volume"] for item in bars),
                    "as_of": last["time"],
                },
                "data": {
                    "origin": "OBSERVED_FREE",
                    "provider": actual_provider_id,
                    "transport": "HTTP_POLL",
                    "fresh_at": self._wall_clock().astimezone().isoformat(),
                    "display_only": True,
                    "execution_evidence": False,
                },
            }
            # Daily display keeps its existing seven-calendar-day tolerance.
            daily_bound = datetime.combine(
                latest_available_trade_date(requested_at) - timedelta(days=7),
                datetime.min.time(), tzinfo=SHANGHAI,
            )
            payload["freshness"] = assess_market_freshness(
                source=getattr(provider, "provider_id", None), observed_at=last["time"], now=requested_at,
                max_age_seconds=((requested_at - daily_bound).total_seconds()
                                 if interval in {"1d", "1w", "1mo"}
                                 else _intraday_label_lag_minutes(interval) * 60),
            )
            if interval == "1d":
                complete_through = latest_available_trade_date(requested_at).isoformat()
                for bar in bars:
                    bar["completion_status"] = (
                        "COMPLETED_BY_POLICY" if bar["time"] <= complete_through else "UNFINISHED"
                    )
                payload["quote"]["observation_status"] = last["completion_status"]
            elif interval not in {"1w", "1mo"}:
                payload["quote"]["observation_status"] = (
                    "STALE" if payload["freshness"]["age_seconds"] > _intraday_label_lag_minutes(interval) * 60
                    else "RECENT_LABEL"
                )
                market_day = datetime.fromisoformat(last["time"]).astimezone(SHANGHAI).date()
                session_bars = [bar for bar in bars if
                                datetime.fromisoformat(bar["time"]).astimezone(SHANGHAI).date() == market_day]
                high_bar = max(session_bars, key=lambda bar: Decimal(bar["high"]))
                # The label can mark the start or end of the source interval.
                # Use its earliest possible time when comparing against a position's opening fill.
                high_since = datetime.fromisoformat(high_bar["time"]) - timedelta(minutes=int(interval[:-1]))
                payload["quote"].update(day_high=high_bar["high"], day_high_since=high_since.isoformat())
            if provider_contract_id:
                payload["data"].update({
                    "provider_id": actual_provider_id,
                    "source_key": source_key,
                    "provider_contract_id": provider_contract_id,
                    "upstream": upstream,
                    "source_upstream": upstream,
                    "capabilities_available": capabilities is not None,
                    "data_domains": list(
                        getattr(capabilities, "data_domains", ())
                        or _SOURCE_KEY_TO_DATA_DOMAINS.get(source_key, ())
                    ),
                    "delay_label": getattr(capabilities, "delay_label", "UNKNOWN"),
                    "display": bool(getattr(capabilities, "display", False)),
                    "research": bool(getattr(capabilities, "research", False)),
                    "paper_confirmation": bool(getattr(capabilities, "paper_confirmation", False)),
                    "capability_reasons": list(getattr(capabilities, "reasons", ()) or ()),
                    "paper_eligibility": "NOT_QUALIFIED",
                    "paper_data_eligible": False,
                    "source_available_at": last.get("source_available_at"),
                    "raw_row_sha256": last.get("raw_row_sha256"),
                })
            if interval not in {"1d", "1w", "1mo"} and provider_id is None and self._configured_provider is None:
                payload["data"]["minute_failover_order"] = (
                    normalize_minute_source_order(minute_source_order)
                    if minute_source_order is not None
                    else list(DEFAULT_MINUTE_SOURCE_ORDER)
                )
            if interval in {"1w", "1mo"}:
                payload["data"]["aggregation"] = {
                    "base_interval": "1d", "period": "CALENDAR_WEEK" if interval == "1w" else "CALENDAR_MONTH",
                    "timezone": "Asia/Shanghai", "price_basis": "RAW",
                    "source_window_max_days": _DAILY_MAX_LOOKBACK_DAYS,
                    "first_observed": bars[0]["first_observed"], "last_observed": last["time"],
                    "completeness": "NOT_ATTESTED",
                }
        except MarketSourceUnavailable as exc:
            raise MarketTerminalError(exc.code, selection=exc.selection) from exc
        except (MarketTerminalError, FreeMarketDataError) as exc:
            self._remember_locked_failure(key, exc.code)
            raise MarketTerminalError(exc.code, selection=source_selection(
                "QUOTE", "UNAVAILABLE", reason=exc.code, locked=provider_id,
            )) from exc
        except Exception as exc:
            self._remember_locked_failure(key, "MARKET_UPSTREAM_UNAVAILABLE")
            raise MarketTerminalError("MARKET_UPSTREAM_UNAVAILABLE") from exc
        if not hithink_requested:
            with self._lock:
                self._locked_failures.pop(key, None)
                self._cache[key] = (self._clock(), payload)
                while len(self._cache) > _MAX_CACHE_ENTRIES:
                    oldest = min(self._cache, key=lambda item: self._cache[item][0])
                    del self._cache[oldest]
        return payload


def _instrument_id(symbol: str) -> str:
    code, exchange = symbol.split(".")
    return f"CN.{exchange}.{code}"


def read_retained_tencent_daily(symbol, *, limit, profile_root, profile_lease):
    """Read the account's last successful Tencent daily refresh for chart display."""
    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
    from aq_next.data.snapshots import SnapshotImportError, SnapshotStore
    from aq_next.data.source_settings import DataSourceSettings
    from aq_next.paper_account_config import PaperAccountConfigError, inspect_account_configuration
    from aq_next.paper_bootstrap import _research_read_only_runner
    from aq_next.paper_scheduler import PaperScheduler, PaperSchedulerError

    symbol = _normalize_symbol(symbol)
    if not symbol.endswith((".SH", ".SZ")):
        raise MarketTerminalError("MARKET_TENCENT_HISTORY_SYMBOL_INVALID")
    if type(limit) is not int or not _LIMIT_MIN <= limit <= _LIMIT_MAX:
        raise MarketTerminalError("MARKET_LIMIT_INVALID")
    instrument = _instrument_id(symbol)
    settings = DataSourceSettings(profile_root, profile_lease=profile_lease)
    try:
        account = inspect_account_configuration(profile_root)
        configuration = account["configuration"]
        policy = settings.research_policy_binding("AKSHARE")
        if (account["status"] != "CONFIGURED" or configuration.get("data_binding_id") != "AKSHARE"
                or policy["research_policy_mode"] != PERSONAL_LOCAL_RESEARCH):
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_SCOPE_UNAVAILABLE")
        scheduler = PaperScheduler(profile_root, profile_lease=profile_lease, runner=_research_read_only_runner)
        locator = scheduler.read_saved_daily_source_snapshot(
            configuration["account_id"], configuration["digest"], instrument,
        )
        if locator is None:
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_NOT_RETAINED")
        cutoff = datetime.fromisoformat(locator["knowledge_cutoff"])
        store = SnapshotStore(profile_root / "imports", profile_lease=profile_lease)
        snapshot = store.load_imported_snapshot(locator["snapshot_content_hash"], knowledge_cutoff=cutoff)
        day = date.fromisoformat(locator["market_input_day"])
        if (snapshot.snapshot_id != locator["snapshot_id"] or snapshot.snapshot_at != cutoff
                or cutoff > datetime.now(timezone.utc) or snapshot.source.provider_id != AKSHARE_PROVIDER_ID
                or snapshot.source_evidence_json is None):
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_EVIDENCE_UNAVAILABLE")
        rows = sorted(
            (bar for bar in snapshot.raw_prices if bar.instrument_id == instrument and bar.trade_date <= day),
            key=lambda bar: bar.trade_date,
        )[-limit:]
        if not rows or rows[-1].trade_date != day:
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_NOT_RETAINED")
        manifest = json.loads(snapshot.source_evidence_json)
        dates = {bar.trade_date.isoformat() for bar in rows}
        captures = {}
        for row in manifest["rows"]:
            if (row["domain"] == "MARKET" and row["instrument_id"] == instrument
                    and row["price_basis"] == "RAW" and row["record_date"] in dates
                    and row["verification_status"] == "RAW_RESPONSE_RENORMALIZED"
                    and row["provider_id"] == AKSHARE_PROVIDER_ID
                    and row["provider_contract_id"] == AKSHARE_TENCENT_CONTRACT_ID
                    and row["upstream"] == AKSHARE_TENCENT_UPSTREAM):
                captures[row["record_date"]] = row["response_id"]
        capture_ids = set(captures.values())
        if captures.keys() != dates or len(capture_ids) != 1:
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_EVIDENCE_UNAVAILABLE")
        capture = manifest["captures"][capture_ids.pop()]
        retrieved_at = capture["acquired_at_end"]
        if datetime.fromisoformat(retrieved_at) > cutoff:
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_EVIDENCE_UNAVAILABLE")
        if (inspect_account_configuration(profile_root) != account
                or settings.research_policy_binding("AKSHARE") != policy):
            raise MarketTerminalError("MARKET_TENCENT_HISTORY_SCOPE_UNAVAILABLE")
        profile_lease.assert_owner()
    except MarketTerminalError:
        raise
    except (PaperAccountConfigError, PaperSchedulerError, SnapshotImportError, OSError, ValueError) as exc:
        raise MarketTerminalError("MARKET_TENCENT_HISTORY_READ_UNAVAILABLE") from exc

    bars = [
        {"time": row.trade_date.isoformat(), "open": format(row.open, "f"), "high": format(row.high, "f"),
         "low": format(row.low, "f"), "close": format(row.close, "f"), "volume": row.volume,
         "amount": None if row.amount_cny is None else format(row.amount_cny, "f")}
        for row in rows
    ]
    last = bars[-1]
    return {
        "symbol": symbol, "instrument_id": instrument, "interval": "1d", "source_mode": "LOCAL_HISTORY",
        "freshness": assess_market_freshness(
            source=AKSHARE_PROVIDER_ID, observed_at=last["time"], max_age_seconds=7 * 86400,
        ),
        "bars": bars,
        "quote": {"last": last["close"], "as_of": last["time"], "price_basis": "BAR_CLOSE",
                  "previous_close": None, "change": None, "change_pct": None},
        "data": {
            "origin": "LOCAL_TENCENT_DAILY_HISTORY", "provider": "AKSHARE", "source_key": "AKSHARE",
            "provider_id": AKSHARE_PROVIDER_ID, "upstream": AKSHARE_TENCENT_UPSTREAM,
            "provider_contract_id": AKSHARE_TENCENT_CONTRACT_ID, "price_basis": "RAW",
            "transport": "LOCAL_RECEIPT", "cache_status": "STORED", "freshness_status": "HISTORICAL",
            "retrieved_at": retrieved_at, "clock_basis": capture["clock_basis"], "fresh_at": None,
            "source_available_at": None, "rights_status": "UNKNOWN",
            "snapshot_content_hash": snapshot.content_hash, "display_only": True,
            "model_input_authorized": False, "paper_data_eligible": False, "execution_authority": False,
        },
    }


def read_pingan_realtime_overlay(
    symbol: object, *, client: Any, minute_interval: str | None = None,
) -> dict[str, Any] | None:
    """Best-effort read-only Ping An real-time snapshot + fundflow overlay for Home display."""
    from aq_next.data.pingan_skill_contracts import PingAnSkillError, to_pingan_symbol

    normalized = _normalize_symbol(symbol)
    provider_symbol = to_pingan_symbol(normalized)
    try:
        quote_resp = client.query_quotes([normalized])
    except (PingAnSkillError, OSError, ValueError, TypeError):
        return None
    items = quote_resp.get("items") if isinstance(quote_resp, dict) else None
    if not isinstance(items, list):
        return None
    quote_row = next(
        (item for item in items if isinstance(item, dict) and item.get("code") in {provider_symbol, normalized}),
        None,
    )
    if not isinstance(quote_row, dict):
        return None
    try:
        price_str = _decimal(quote_row.get("price"), "price")
    except MarketTerminalError:
        return None

    main_net_inflow = None
    main_net_inflow_pct = None
    try:
        flow_resp = client.query_fundflow([normalized])
        flow_items = flow_resp.get("items") if isinstance(flow_resp, dict) else None
        if isinstance(flow_items, list):
            flow_row = next(
                (item for item in flow_items if isinstance(item, dict) and item.get("code") in {provider_symbol, normalized}),
                None,
            )
            if isinstance(flow_row, dict):
                if flow_row.get("main_net_inflow") is not None:
                    main_net_inflow = flow_row.get("main_net_inflow")
                if flow_row.get("main_net_inflow_pct") is not None:
                    main_net_inflow_pct = flow_row.get("main_net_inflow_pct")
    except (PingAnSkillError, OSError, ValueError, TypeError):
        pass

    note = (
        f"平安证券 AI Skill 提供实时快照与主力资金，官方暂不提供 {minute_interval} 分钟 K 线；当前分钟 K 线由内置公开分钟源提供。"
        if minute_interval else
        "平安证券 AI Skill 实时快照与主力资金（仅展示与投研参考，不作为实盘或 Paper 撮合依据）。"
    )
    return {
        "provider_id": "PINGAN_SKILL",
        "authority": "RESEARCH_INPUT_ONLY",
        "execution_evidence": False,
        "paper_data_eligible": False,
        "symbol": normalized,
        "name": str(quote_row.get("name") or "")[:80],
        "price": price_str,
        "change": quote_row.get("change"),
        "change_pct": quote_row.get("change_pct"),
        "open": quote_row.get("open"),
        "high": quote_row.get("high"),
        "low": quote_row.get("low"),
        "prev_close": quote_row.get("prev_close"),
        "volume": quote_row.get("volume"),
        "amount": quote_row.get("amount"),
        "turnover_pct": quote_row.get("turnover_pct"),
        "pe_ttm": quote_row.get("pe_ttm"),
        "pb": quote_row.get("pb"),
        "market_cap": quote_row.get("market_cap"),
        "circ_market_cap": quote_row.get("circ_market_cap"),
        "main_net_inflow": main_net_inflow,
        "main_net_inflow_pct": main_net_inflow_pct,
        "as_of": str(quote_row.get("as_of") or ""),
        "minute_kline_supported": False,
        "note": note,
    }


def read_pingan_display(
    symbol: object,
    *,
    interval: str = "1d",
    limit: int = 120,
    client: Any,
    locked: str | None = None,
    wall_clock=None,
) -> dict[str, Any]:
    """Read daily/weekly/monthly K-lines + live snapshot from Ping An AI Skill for display."""
    from aq_next.data.pingan_skill_contracts import PingAnSkillError, to_pingan_symbol

    normalized = _normalize_symbol(symbol)
    if interval not in {"1d", "1w", "1mo"}:
        raise MarketTerminalError("MARKET_PINGAN_INTERVAL_UNSUPPORTED")
    if type(limit) is not int or not _LIMIT_MIN <= limit <= _LIMIT_MAX:
        raise MarketTerminalError("MARKET_LIMIT_INVALID")
    provider_symbol = to_pingan_symbol(normalized)
    last_n = min(180, limit if interval == "1d" else 180)
    try:
        response = client.query_kline(normalized, last_n=last_n)
    except PingAnSkillError as exc:
        raise MarketTerminalError(f"PINGAN_{exc.code}", exc.message) from exc
    except OSError as exc:
        raise MarketTerminalError("PINGAN_NETWORK_UNAVAILABLE") from exc

    items = response.get("items") if isinstance(response, dict) else None
    item = (
        next(
            (row for row in items if isinstance(row, dict) and row.get("code") in {provider_symbol, normalized}),
            items[0] if isinstance(items, list) and items and isinstance(items[0], dict) else None,
        )
        if isinstance(items, list) else None
    )
    raw_bars = item.get("bars") if isinstance(item, dict) else None
    if not isinstance(raw_bars, list) or not raw_bars:
        raise MarketTerminalError("MARKET_DATA_EMPTY")

    daily_by_date: dict[str, dict[str, Any]] = {}
    for row in raw_bars:
        if not isinstance(row, dict):
            continue
        try:
            day = _as_iso(row.get("date") or row.get("trade_date"), intraday=False)
            o = _decimal(row.get("open"), "open")
            h = _decimal(row.get("high"), "high")
            lo = _decimal(row.get("low"), "low")
            c = _decimal(row.get("close"), "close")
            if Decimal(h) < max(Decimal(o), Decimal(c), Decimal(lo)) or Decimal(lo) > min(Decimal(o), Decimal(c), Decimal(h)):
                continue
            vol_raw = row.get("volume")
            vol = _number(vol_raw, "volume") if vol_raw not in (None, "") else 0
        except MarketTerminalError:
            continue
        daily_by_date[day] = {
            "time": day,
            "open": o,
            "high": h,
            "low": lo,
            "close": c,
            "volume": vol,
            "source": "PINGAN_SKILL",
            "provider_id": "PINGAN_SKILL",
            "provider_contract_id": "PINGAN-SKILL-RESEARCH/1",
            "upstream": "PINGAN_OFFICIAL_AI_SKILL",
            "source_available_at": None,
            "raw_row_sha256": None,
        }
    daily_bars = [daily_by_date[key] for key in sorted(daily_by_date)]
    if not daily_bars:
        raise MarketTerminalError("MARKET_DATA_EMPTY")

    bars = daily_bars if interval == "1d" else _period_bars(daily_bars, interval)
    bars = sorted(bars, key=lambda bar: bar["time"])[-limit:]
    if not bars:
        raise MarketTerminalError("MARKET_DATA_EMPTY")

    now = (wall_clock or (lambda: datetime.now().astimezone()))().astimezone()
    last = bars[-1]
    previous = bars[-2]["close"] if len(bars) > 1 else None
    last_value = Decimal(last["close"])
    previous_value = Decimal(previous) if previous is not None else None
    change = last_value - previous_value if previous_value is not None else None
    change_pct = (change / previous_value * Decimal("100")) if previous_value else None

    if interval == "1d":
        complete_through = latest_available_trade_date(now).isoformat()
        for bar in bars:
            bar["completion_status"] = (
                "COMPLETED_BY_POLICY" if bar["time"] <= complete_through else "UNFINISHED"
            )
    else:
        for bar in bars:
            bar.setdefault("provider_id", "PINGAN_SKILL")
            bar.setdefault("provider_contract_id", "PINGAN-SKILL-RESEARCH/1")
            bar.setdefault("upstream", "PINGAN_OFFICIAL_AI_SKILL")

    overlay = read_pingan_realtime_overlay(normalized, client=client)
    payload = {
        "symbol": normalized,
        "instrument_id": _instrument_id(normalized),
        "interval": interval,
        "bars": bars,
        "freshness": assess_market_freshness(
            source="PINGAN_SKILL", observed_at=last["time"], now=now, max_age_seconds=7 * 86400,
        ),
        "source_selection": source_selection(
            "QUOTE", "READY", source="PINGAN_SKILL", upstream="PINGAN_OFFICIAL_AI_SKILL",
            data_at=last["time"], locked=locked,
        ),
        "quote": {
            "last": last["close"],
            "previous_close": previous,
            "change": format(change, "f") if change is not None else None,
            "change_pct": format(change_pct, "f") if change_pct is not None else None,
            "high": format(max(Decimal(bar["high"]) for bar in bars), "f"),
            "low": format(min(Decimal(bar["low"]) for bar in bars), "f"),
            "volume": sum(bar["volume"] for bar in bars),
            "as_of": last["time"],
            **({"observation_status": last["completion_status"]} if interval == "1d" else {}),
        },
        "data": {
            "origin": "OBSERVED_PINGAN_SKILL",
            "provider": "PINGAN_SKILL",
            "provider_id": "PINGAN_SKILL",
            "source_key": "PINGAN_SKILL",
            "provider_contract_id": "PINGAN-SKILL-RESEARCH/1",
            "upstream": "PINGAN_OFFICIAL_AI_SKILL",
            "source_upstream": "PINGAN_OFFICIAL_AI_SKILL",
            "authority": "RESEARCH_INPUT_ONLY",
            "transport": "HTTP_POLL",
            "fresh_at": now.isoformat(),
            "display": True,
            "display_only": True,
            "research": True,
            "execution_evidence": False,
            "paper_confirmation": False,
            "paper_data_eligible": False,
            "paper_eligibility": "NOT_QUALIFIED",
            "delay_label": "UNKNOWN",
            "price_basis": str(item.get("adjust") or "qfq").upper() if isinstance(item, dict) else "QFQ",
        },
    }
    if interval in {"1w", "1mo"}:
        payload["data"]["aggregation"] = {
            "base_interval": "1d",
            "period": "CALENDAR_WEEK" if interval == "1w" else "CALENDAR_MONTH",
            "timezone": "Asia/Shanghai",
            "price_basis": payload["data"]["price_basis"],
            "source_window_max_days": 180,
            "first_observed": bars[0]["first_observed"],
            "last_observed": last["time"],
            "completeness": "NOT_ATTESTED",
        }
    if overlay is not None:
        payload["pingan_realtime"] = overlay
    return payload


__all__ = ["MarketTerminal", "MarketTerminalError", "read_pingan_display", "read_pingan_realtime_overlay"]
