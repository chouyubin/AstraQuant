"""Non-authorizing daily-history adapter for the HiThink Fuyao API.

The adapter delegates wire validation and transport to the pinned HiThink
contract modules. It only exposes the documented 1d historical endpoint;
snapshot page timestamps are not per-symbol availability times and are never
copied onto daily rows. A valid response is research/display material only.
"""

from __future__ import annotations

from datetime import date, datetime, time as datetime_time, timezone
import math
import re
import threading
import time
from typing import Any, Callable
from zoneinfo import ZoneInfo

from aq_next.data.free_market_data import (
    DailyQuote,
    FreeDataCapabilities,
    FreeMarketDataError,
    _instrument_id,
    _validated_symbol_scope,
)
from aq_next.data.hithink_contract import (
    CONTRACT_ID,
    PROVIDER_ID,
    HistoricalPriceRequest,
    HistoricalPriceResponse,
)
from aq_next.data.hithink_transport import HithinkTransport, HithinkTransportError


HITHINK_UPSTREAM = "HITHINK_FUYAO"
RAW_ADJUSTMENT = "RAW_HITHINK_NONE"
FORWARD_ADJUSTMENT = "HITHINK_FORWARD_ADJUSTED"
SHANGHAI = ZoneInfo("Asia/Shanghai")

# This is a local bounded-request guard, not a claim about the provider's quota.
MAX_HISTORICAL_SYMBOLS = 128
DEFAULT_MAX_ATTEMPTS = 3
DEFAULT_BACKOFF_SECONDS = 0.5
MAX_BACKOFF_SECONDS = 8.0
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")


class HithinkAshareProvider:
    """Fetch bounded, sequential 1d history through the existing transport."""

    def __init__(
        self,
        transport: HithinkTransport | None = None,
        *,
        clock: Callable[[], datetime] | None = None,
        sleeper: Callable[[float], None] = time.sleep,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
    ) -> None:
        if type(max_attempts) is not int or not 1 <= max_attempts <= 5:
            raise FreeMarketDataError("HITHINK_RETRY_POLICY_INVALID", "max_attempts must be between 1 and 5")
        if (
            isinstance(backoff_seconds, bool)
            or not isinstance(backoff_seconds, (int, float))
            or not math.isfinite(float(backoff_seconds))
            or not 0 <= float(backoff_seconds) <= 30
        ):
            raise FreeMarketDataError("HITHINK_RETRY_POLICY_INVALID", "backoff_seconds is outside the safe range")
        if not callable(sleeper):
            raise FreeMarketDataError("HITHINK_RETRY_POLICY_INVALID", "sleeper must be callable")
        self._transport = transport
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._sleeper = sleeper
        self._max_attempts = max_attempts
        self._backoff_seconds = float(backoff_seconds)
        self._transport_lock = threading.Lock()

    @property
    def provider_id(self) -> str:
        return PROVIDER_ID

    @property
    def provider_contract_id(self) -> str:
        return CONTRACT_ID

    @property
    def capabilities(self) -> FreeDataCapabilities:
        return FreeDataCapabilities(
            display=True,
            research=True,
            paper_confirmation=False,
            reasons=(
                "historical_daily_1d_only",
                "snapshot_batch_timestamp_is_not_per_security_event_time",
                "source_availability_is_not_reported_per_bar",
                "security_status_and_corporate_action_completeness_are_not_proven",
                "high_frequency_access_is_not_in_scope",
                "hithink_finance_api_is_distinct_from_ifind",
            ),
            data_domains=("historical_daily",),
            delay_label="UNKNOWN",
        )

    def status(self) -> dict[str, Any]:
        """Return connection readiness without exposing any credential material."""
        try:
            client = self._get_transport()
        except FreeMarketDataError:
            return {
                "provider_id": self.provider_id,
                "provider_contract_id": self.provider_contract_id,
                "status": "CONFIGURATION_NOT_READY",
                "key_configured": False,
                "paper_data_eligible": False,
            }
        configured = getattr(client, "ready", False) is True
        return {
            "provider_id": self.provider_id,
            "provider_contract_id": self.provider_contract_id,
            "status": "CONFIGURED" if configured else "CONFIGURATION_NOT_READY",
            "key_configured": configured,
            "paper_data_eligible": False,
        }

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[DailyQuote, ...]:
        if type(adjusted) is not bool:
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "adjusted must be a boolean")
        start_date = _parse_iso_date(begin, "begin")
        end_date = _parse_iso_date(end, "end")
        if end_date < start_date:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "end precedes begin")

        if type(symbols) not in {tuple, list}:
            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be a non-empty tuple or list")
        identities = _validated_symbol_scope(symbols)
        if len(identities) > MAX_HISTORICAL_SYMBOLS:
            raise FreeMarketDataError(
                "SECURITY_SCOPE_INVALID",
                f"HiThink history is limited locally to {MAX_HISTORICAL_SYMBOLS} requested securities",
            )

        client = self._get_transport()
        if getattr(client, "ready", False) is not True:
            raise FreeMarketDataError(
                "HITHINK_CONFIGURATION_NOT_READY",
                "configure an authorized HiThink API key before requesting history",
            )

        start = datetime.combine(start_date, datetime_time.min.replace(tzinfo=SHANGHAI))
        finish = datetime.combine(end_date, datetime_time.min.replace(tzinfo=SHANGHAI))
        adjustment = "forward" if adjusted else "none"
        adjustment_label = FORWARD_ADJUSTMENT if adjusted else RAW_ADJUSTMENT
        rows: list[DailyQuote] = []
        symbols_without_history: list[str] = []

        # The historical contract is one security per request. Keep this loop
        # sequential and never substitute the all-market snapshot endpoint.
        for code, exchange in identities:
            thscode = f"{code}.{exchange}"
            request = HistoricalPriceRequest(
                thscode=thscode,
                start=start,
                end=finish,
                adjust=adjustment,
            )
            response = self._fetch_historical_with_backoff(client, request)
            if type(response) is not HistoricalPriceResponse:
                raise FreeMarketDataError("HITHINK_RESPONSE_INVALID", "historical response type changed")

            seen_dates: set[date] = set()
            for bar in response.bars:
                trade_date = _trade_date(bar.date_ms)
                if not start_date <= trade_date <= end_date:
                    raise FreeMarketDataError(
                        "HITHINK_DATE_OUT_OF_RANGE",
                        "historical row is outside the requested date interval",
                    )
                if trade_date in seen_dates:
                    raise FreeMarketDataError("FREE_DATA_DUPLICATE_ROW", "duplicate HiThink daily row")
                seen_dates.add(trade_date)
                rows.append(
                    DailyQuote(
                        instrument_id=_instrument_id(f"{code}.{exchange}"),
                        symbol=code,
                        name=code,
                        trade_date=trade_date,
                        open=bar.open_price,
                        high=bar.high_price,
                        low=bar.low_price,
                        close=bar.close_price,
                        volume=bar.volume,
                        adjustment=adjustment_label,
                        source=HITHINK_UPSTREAM,
                        provider_id=self.provider_id,
                        provider_contract_id=self.provider_contract_id,
                        upstream=HITHINK_UPSTREAM,
                        # The API's series timestamp is response-level and is
                        # not evidence of each historical row's availability.
                        source_available_at=None,
                        # The parser exposes a response hash, not the original
                        # per-row mapping required for a raw-row hash.
                        raw_row_sha256=None,
                        # HistoricalPriceResponse exposes parsed bars only.
                        # Re-serializing them would not recover the source row.
                        source_row_json=None,
                        source_response=None,
                    )
                )
            if not seen_dates:
                symbols_without_history.append(thscode)

        if symbols_without_history:
            raise FreeMarketDataError(
                "HITHINK_SYMBOL_NO_DATA",
                "one or more requested securities returned no daily history",
            )
        if not rows:
            raise FreeMarketDataError("FREE_DATA_EMPTY", "HiThink returned no daily history")
        return tuple(sorted(rows, key=lambda row: (row.instrument_id, row.trade_date)))

    def _get_transport(self) -> HithinkTransport:
        if self._transport is not None:
            return self._transport
        with self._transport_lock:
            if self._transport is None:
                try:
                    # Uses the existing key-bound transport configuration.
                    # The key stays inside that transport and is never returned.
                    self._transport = HithinkTransport.from_environment(clock=self._clock)
                except HithinkTransportError as exc:
                    raise FreeMarketDataError(
                        "HITHINK_CONFIGURATION_NOT_READY",
                        "HiThink connection configuration is not ready",
                    ) from exc
        return self._transport

    def _fetch_historical_with_backoff(
        self,
        client: HithinkTransport,
        request: HistoricalPriceRequest,
    ) -> HistoricalPriceResponse:
        for attempt in range(self._max_attempts):
            try:
                response, _dispatch_evidence = client.fetch_historical(request)
                return response
            except HithinkTransportError as exc:
                throttled = _is_rate_limited(exc)
                if throttled and attempt + 1 < self._max_attempts:
                    delay = min(self._backoff_seconds * (2**attempt), MAX_BACKOFF_SECONDS)
                    self._sleeper(delay)
                    continue
                if exc.code == "HITHINK_API_KEY_MISSING":
                    raise FreeMarketDataError(
                        "HITHINK_CONFIGURATION_NOT_READY",
                        "configure an authorized HiThink API key before requesting history",
                    ) from exc
                if throttled:
                    raise FreeMarketDataError(
                        "HITHINK_RATE_LIMITED",
                        "HiThink continued rate limiting after bounded backoff",
                    ) from exc
                if exc.code == "HITHINK_RESPONSE_REJECTED":
                    raise FreeMarketDataError(
                        "HITHINK_RESPONSE_REJECTED",
                        "HiThink historical response did not match the pinned contract",
                    ) from exc
                raise FreeMarketDataError(
                    "HITHINK_UPSTREAM_UNAVAILABLE",
                    "HiThink historical request failed",
                ) from exc
            except Exception as exc:
                # Keep transport diagnostics and any request metadata out of
                # user-facing records while retaining the causal exception.
                raise FreeMarketDataError(
                    "HITHINK_UPSTREAM_UNAVAILABLE",
                    "HiThink historical request failed",
                ) from exc
        raise FreeMarketDataError("HITHINK_UPSTREAM_UNAVAILABLE", "HiThink historical request failed")


def _parse_iso_date(value: object, field: str) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field)
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field) from exc


def _trade_date(value: int) -> date:
    if type(value) is not int or value <= 0:
        raise FreeMarketDataError("HITHINK_BAR_TIME_INVALID", "historical row timestamp is invalid")
    try:
        return datetime.fromtimestamp(value / 1000, timezone.utc).astimezone(SHANGHAI).date()
    except (OSError, OverflowError, ValueError) as exc:
        raise FreeMarketDataError("HITHINK_BAR_TIME_INVALID", "historical row timestamp is invalid") from exc


def _is_rate_limited(exc: HithinkTransportError) -> bool:
    if exc.code == "HITHINK_HTTP_STATUS":
        return str(exc).rsplit(":", 1)[-1].strip() == "429"
    if exc.code != "HITHINK_RESPONSE_REJECTED":
        return False
    cause = exc.__cause__
    while cause is not None:
        if getattr(cause, "code", None) == "HITHINK_UPSTREAM_ERROR":
            return str(cause).rsplit(":", 1)[-1].strip() == "4001"
        cause = cause.__cause__
    return False


__all__ = [
    "FORWARD_ADJUSTMENT",
    "HITHINK_UPSTREAM",
    "HithinkAshareProvider",
    "MAX_HISTORICAL_SYMBOLS",
    "RAW_ADJUSTMENT",
]

