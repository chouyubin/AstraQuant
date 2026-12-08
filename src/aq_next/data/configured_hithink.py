# -*- coding: utf-8 -*-
"""Manual 1d history delegation for the configured HiThink Fuyao source.

This module adds no endpoint, parser or service. It binds the product's
original configured-history entry to :mod:`aq_next.data.hithink_contract` and
:mod:`aq_next.data.hithink_transport`: one pinned ``GET`` to
``https://fuyao.aicubes.cn`` carrying the profile's ``X-api-key``, strictly
parsed into research-only daily rows.

The API key stays inside the ``HithinkTransport`` instance: it is never
returned, logged, echoed into a result or compared against any iFinD
``access_token``. A successful read grants no cache, model, Paper or
execution authority; caching is refused until a later task enables it.
"""

from __future__ import annotations

from datetime import date, datetime, time as datetime_time, timezone
import re
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.data.configured_history import ConfiguredHistoryError
from aq_next.data.hithink_contract import (
    BASE_URL,
    CONTRACT_ID,
    HithinkContractError,
    HistoricalPriceRequest,
    PROVIDER_ID,
)
from aq_next.data.hithink_transport import (
    HithinkTransport,
    HithinkTransportError,
    urllib_transport,
)


# Inclusive date span (days) accepted by this route. The configured-history
# contract rejects ranges of 366 days or more, so at most 366 calendar days
# and one HTTP response are ever requested per manual read.
MAX_DATE_SPAN_DAYS = 365
# hithink_contract.MAX_BARS: the pinned parser refuses anything larger.
MAX_ROWS = 4096

HITHINK_UPSTREAM = "HITHINK_FUYAO"
_AUTH_HEADER = "X-api-key"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SAFE_CODE = re.compile(r"HITHINK_[A-Z0-9_]{1,80}\Z")
_UPSTREAM_CODE = re.compile(r"HITHINK_UPSTREAM_ERROR: ([0-9]{1,10})\Z")


def _safe_code(value: Any, fallback: str) -> str:
    """Keep only a bounded machine code; adapter text never leaves this layer."""
    if type(value) is str and _SAFE_CODE.fullmatch(value):
        return value
    return fallback


def _contract_error_code(exc: HithinkContractError) -> str:
    return _safe_code(getattr(exc, "code", None), "HITHINK_REQUEST_INVALID")


def _transport_error_code(exc: HithinkTransportError) -> str:
    """Translate a transport failure into a stable, secret-free public code."""
    code = getattr(exc, "code", None)
    if code == "HITHINK_RESPONSE_REJECTED":
        inner = getattr(exc, "message", "")
        if type(inner) is str and _SAFE_CODE.fullmatch(inner):
            if inner == "HITHINK_UPSTREAM_ERROR":
                # The documented envelope carries the business error only in
                # ``code`` (HTTP stays 200); expose that bounded integer.
                match = _UPSTREAM_CODE.fullmatch(str(getattr(exc, "__cause__", None) or ""))
                if match is not None:
                    return "HITHINK_UPSTREAM_CODE_" + match.group(1)
            return inner
        return "HITHINK_RESPONSE_REJECTED"
    return _safe_code(code, "HITHINK_REQUEST_FAILED")


class ConfiguredHithinkAdapter:
    """One configured-history delegate over the existing pinned transport."""

    def __init__(
        self,
        config: Mapping[str, Any],
        credentials: Mapping[str, Any],
        *,
        clock: Callable[[], Any] | None = None,
        http_transport: Callable[..., Any] | None = None,
    ) -> None:
        if (
            type(config) is not dict
            or config.get("provider_id") != PROVIDER_ID
            or config.get("base_url") != BASE_URL
            or config.get("connection_mode") != "http"
            or config.get("auth_mode") != "api_key_header"
            or str(config.get("auth_header", "")).casefold() != _AUTH_HEADER.casefold()
        ):
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_CONFIG_INVALID")
        timeout = config.get("timeout")
        if (
            type(timeout) not in (int, float)
            or isinstance(timeout, bool)
            or not 1 <= timeout <= 60
        ):
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_CONFIG_INVALID")
        api_key = credentials.get("api_key") if type(credentials) is dict else None
        if type(api_key) is not str or not api_key.strip():
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_CREDENTIALS_MISSING")
        if clock is not None and not callable(clock):
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_CONFIG_INVALID")
        if http_transport is not None and not callable(http_transport):
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_CONFIG_INVALID")
        self._clock = clock if clock is not None else (lambda: datetime.now(timezone.utc))
        # The key lives only inside this transport instance; the instance is
        # never exposed and no evidence, row or error carries it.
        self._transport = HithinkTransport(
            api_key=api_key,
            clock=self._clock,
            timeout=float(timeout),
            transport=http_transport if http_transport is not None else urllib_transport,
        )

    def fetch_daily(
        self, symbol: str, start: str, end: str, *, adjust: str = "raw",
    ) -> dict[str, Any]:
        """Fetch one bounded raw 1d series and map the pinned contract rows.

        ``adjust`` must be ``raw``; the contract's unadjusted ``none``
        parameter is the only mapping used, so adjusted data can never be
        published under the raw label.
        """
        if adjust != "raw":
            raise ConfiguredHistoryError("HITHINK_FINANCE_API_ADJUST_UNSUPPORTED")
        if type(symbol) is not str or type(start) is not str or type(end) is not str:
            raise ConfiguredHistoryError("HITHINK_REQUEST_INVALID")
        try:
            first, last = date.fromisoformat(start), date.fromisoformat(end)
        except ValueError:
            raise ConfiguredHistoryError("HITHINK_REQUEST_INVALID") from None
        if first > last:
            raise ConfiguredHistoryError("HITHINK_REQUEST_INVALID")
        try:
            request = HistoricalPriceRequest(
                thscode=symbol,
                start=datetime.combine(first, datetime_time.min, tzinfo=_SHANGHAI),
                end=datetime.combine(last, datetime_time.min, tzinfo=_SHANGHAI),
                adjust="none",
            )
        except HithinkContractError as exc:
            raise ConfiguredHistoryError(_contract_error_code(exc)) from None
        try:
            # Dispatch evidence (status, timings, key reference) is discarded:
            # this manual read publishes rows only, never key-derived handles.
            response, _evidence = self._transport.fetch_historical(request)
        except HithinkTransportError as exc:
            raise ConfiguredHistoryError(_transport_error_code(exc)) from None
        acquired_at = self._acquired_at()
        rows: list[dict[str, Any]] = []
        for bar in response.bars:
            try:
                trade_date = datetime.fromtimestamp(
                    bar.date_ms / 1000, timezone.utc
                ).astimezone(_SHANGHAI).date()
            except (OSError, OverflowError, ValueError):
                raise ConfiguredHistoryError("HITHINK_BAR_TIME_INVALID") from None
            if not first <= trade_date <= last:
                raise ConfiguredHistoryError("HITHINK_DATE_OUT_OF_RANGE")
            rows.append({
                "symbol": symbol,
                "date": trade_date.isoformat(),
                "open": bar.open_price,
                "high": bar.high_price,
                "low": bar.low_price,
                "close": bar.close_price,
                # Documented units: volume is shares, turnover is original
                # currency (A-shares are CNY). Nothing is rescaled here.
                "volume": bar.volume,
                "amount": bar.turnover,
                "provider_id": PROVIDER_ID,
                # Acquisition time of this response, separate from ``date``.
                "fetched_at": acquired_at,
            })
        return {
            "rows": rows,
            "source": {
                "provider_id": PROVIDER_ID,
                "upstream": HITHINK_UPSTREAM,
                "contract_id": CONTRACT_ID,
                "interval": "1d",
                "symbol": symbol,
                "requested_start": start,
                "requested_end": end,
                "adjust": "raw",
                "status": "AVAILABLE" if rows else "NO_DATA",
            },
            "missing": [],
        }

    def _acquired_at(self) -> str:
        value = self._clock()
        lower = getattr(value, "lower", value)
        if not isinstance(lower, datetime) or lower.tzinfo is None or lower.utcoffset() is None:
            raise ConfiguredHistoryError("CONFIGURED_HISTORY_CLOCK_INVALID")
        return lower.isoformat()


__all__ = [
    "ConfiguredHithinkAdapter",
    "HITHINK_UPSTREAM",
    "MAX_DATE_SPAN_DAYS",
    "MAX_ROWS",
]