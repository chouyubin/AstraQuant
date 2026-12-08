"""Daily, research-only Yahoo Finance data for mainland A shares.

This adapter deliberately does not expose intraday or real-time quotes. Yahoo
Finance's Shanghai and Shenzhen quote pages report a 30-minute delay; daily
history returned by yfinance.download is date-indexed, so this module does
not invent a per-symbol event or availability timestamp from the fetch time.
Use is limited to personal research and display.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
import importlib
from importlib import metadata
import json
import logging
import math
import multiprocessing
import os
import re
import shutil
import tempfile
import threading
import time
from typing import Any
from urllib.parse import urljoin, urlsplit

from aq_next.data.free_market_data import (
    DailyQuote,
    FreeDataCapabilities,
    FreeMarketDataError,
    SHANGHAI,
    _instrument_id,
    _symbol_identity,
    canonical_row_sha256,
)


YFINANCE_VERSION = "1.4.1"
YFINANCE_PROVIDER_ID = f"yfinance-yahoo-finance@{YFINANCE_VERSION}"
YFINANCE_PROVIDER_CONTRACT_ID = "yahoo-finance-ashare-daily-research-v1"
YAHOO_FINANCE_SOURCE = "YAHOO_FINANCE"
RAW_ADJUSTMENT = "RAW_YAHOO_FINANCE"
AUTO_ADJUSTMENT = "YAHOO_FINANCE_AUTO_ADJUSTED"

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_YAHOO_TICKER_RE = re.compile(r"^[0-9]{6}\.(?:SS|SZ)$", re.IGNORECASE)
_COLUMN_NAMES = {
    "open": "Open",
    "high": "High",
    "low": "Low",
    "close": "Close",
    "adj close": "Adj Close",
    "volume": "Volume",
    "dividends": "Dividends",
    "stock splits": "Stock Splits",
}
_REQUIRED_COLUMNS = ("Open", "High", "Low", "Close", "Volume", "Dividends", "Stock Splits")
_VOLUME_INTEGRAL_TOLERANCE = Decimal("0.001")
_DEFAULT_TIMEOUT_SECONDS = 10.0
_DEFAULT_OPERATION_TIMEOUT_SECONDS = 60.0
_YAHOO_REQUEST_INTERVAL_SECONDS = 1.0
_YAHOO_TRANSIENT_BACKOFF_SECONDS = 1.0
_YAHOO_TRANSIENT_RETRIES = 1
_YAHOO_QUERY_HOST = "query1.finance.yahoo.com"
_YAHOO_COOKIE_HOST = "fc.yahoo.com"
_YAHOO_CONSENT_HOSTS = frozenset({"guce.yahoo.com", "consent.yahoo.com"})
_YAHOO_RATE_LIMIT_LOCK = threading.Lock()
_YAHOO_LAST_REQUEST_STARTED: float | None = None
_YAHOO_WORKER_LOCK = threading.Lock()
_YAHOO_LAST_WORKER_FINISHED: float | None = None
_YAHOO_WORKER_PROTOCOL_VERSION = 1
_YAHOO_WORKER_RESULT_MAX_BYTES = 64 * 1024 * 1024
_YAHOO_WORKER_TERMINATE_GRACE_SECONDS = 1.0
_YAHOO_WORKER_KILL_GRACE_SECONDS = 1.0


@dataclass(frozen=True, slots=True)
class _YahooRequestFailure:
    code: str
    message: str
    endpoint: str
    status_code: int | None = None


class _YahooRequestAbort(RuntimeError):
    """Non-transient signal that prevents yfinance from issuing a fallback request."""

    def __init__(self, failure: _YahooRequestFailure) -> None:
        self.failure = failure
        super().__init__(failure.message)


class _YahooRequestTrace:
    """Safe per-operation transport evidence; never stores URLs, headers or bodies."""

    def __init__(self, allowed_tickers: tuple[str, ...], deadline: float) -> None:
        self.allowed_tickers = frozenset(ticker.casefold() for ticker in allowed_tickers)
        self.deadline = deadline
        self.transport_events: list[dict[str, Any]] = []
        self.blocked_actions: list[dict[str, str]] = []
        self.failure: _YahooRequestFailure | None = None
        self.retry_count = 0

    def fail(
        self,
        code: str,
        message: str,
        endpoint: str,
        status_code: int | None = None,
    ) -> _YahooRequestAbort:
        if self.failure is None:
            self.failure = _YahooRequestFailure(code, message, endpoint, status_code)
        return _YahooRequestAbort(self.failure)

    def block(self, method: str, endpoint: str, code: str) -> None:
        self.blocked_actions.append({"method": method, "endpoint": endpoint, "code": code})

    def summary(self) -> dict[str, Any]:
        response_count = sum(event["status_code"] is not None for event in self.transport_events)
        endpoint_counts: dict[str, int] = {}
        status_counts: dict[str, int] = {}
        for event in self.transport_events:
            endpoint = event["endpoint"]
            endpoint_counts[endpoint] = endpoint_counts.get(endpoint, 0) + 1
            status = event["status_code"]
            if status is not None:
                key = str(status)
                status_counts[key] = status_counts.get(key, 0) + 1
        failure = None
        if self.failure is not None:
            failure = {
                "code": self.failure.code,
                "endpoint": self.failure.endpoint,
                "status_code": self.failure.status_code,
            }
        return {
            "transport_call_count": len(self.transport_events),
            "http_response_count": response_count,
            "transient_retry_count": self.retry_count,
            "endpoint_call_counts": endpoint_counts,
            "http_status_counts": status_counts,
            "request_events": [dict(event) for event in self.transport_events],
            "blocked_actions": [dict(event) for event in self.blocked_actions],
            "failure": failure,
        }


def _pace_yahoo_request() -> None:
    """Space requests without imposing a daily or cumulative call quota."""
    global _YAHOO_LAST_REQUEST_STARTED
    with _YAHOO_RATE_LIMIT_LOCK:
        now = time.monotonic()
        if _YAHOO_LAST_REQUEST_STARTED is not None:
            delay = _YAHOO_REQUEST_INTERVAL_SECONDS - (now - _YAHOO_LAST_REQUEST_STARTED)
            if delay > 0:
                time.sleep(delay)
        _YAHOO_LAST_REQUEST_STARTED = time.monotonic()


def _classify_yahoo_endpoint(
    method: str,
    url: str,
    allowed_tickers: frozenset[str],
) -> tuple[str | None, str | None]:
    """Allow only the SDK's anonymous cookie, crumb and requested chart calls."""
    try:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").casefold()
        path = parsed.path or "/"
        port = parsed.port
    except (TypeError, ValueError):
        return None, "FREE_DATA_UPSTREAM_ENDPOINT_REJECTED"
    if parsed.scheme.casefold() != "https" or port not in (None, 443):
        return None, "FREE_DATA_UPSTREAM_ENDPOINT_REJECTED"
    if parsed.username is not None or parsed.password is not None:
        return None, "FREE_DATA_UPSTREAM_ENDPOINT_REJECTED"
    if host in _YAHOO_CONSENT_HOSTS:
        return "consent", "FREE_DATA_CONSENT_REQUIRED"
    if method != "GET":
        return None, "FREE_DATA_UPSTREAM_METHOD_REJECTED"
    if host == _YAHOO_COOKIE_HOST and path in ("", "/") and not parsed.query:
        return "cookie_bootstrap", None
    if host != _YAHOO_QUERY_HOST:
        return None, "FREE_DATA_UPSTREAM_ENDPOINT_REJECTED"
    if path == "/v1/test/getcrumb" and not parsed.query:
        return "crumb", None
    match = re.fullmatch(r"/v8/finance/chart/([0-9]{6}\.(?:SS|SZ))", path, re.IGNORECASE)
    if match is not None:
        if match.group(1).casefold() not in allowed_tickers:
            return "chart", "FREE_DATA_UPSTREAM_SCOPE_REJECTED"
        return "chart", None
    return None, "FREE_DATA_UPSTREAM_ENDPOINT_REJECTED"


def _is_transient_transport_error(exc: Exception) -> bool:
    if isinstance(exc, PermissionError):
        return False
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return True
    return type(exc).__name__ in {
        "ConnectTimeout",
        "ConnectionError",
        "DNSError",
        "ReadError",
        "ReadTimeout",
        "RemoteDisconnected",
        "Timeout",
    }


def _request_timeout(value: Any, *, default: float, remaining: float) -> float:
    candidates: list[float] = []
    if isinstance(value, (tuple, list)):
        for item in value:
            if isinstance(item, (int, float)) and not isinstance(item, bool) and math.isfinite(item) and item > 0:
                candidates.append(float(item))
    elif isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0:
        candidates.append(float(value))
    candidates.extend((default, remaining))
    return max(0.001, min(candidates))


def _redirect_failure(location: str, base_url: str) -> tuple[str, str]:
    target = urlsplit(urljoin(base_url, location))
    marker = f"{target.hostname or ''}{target.path}".casefold()
    if "consent" in marker or "guce." in marker:
        return "FREE_DATA_CONSENT_REQUIRED", "Yahoo requires a consent flow."
    if "login" in marker or "signin" in marker or "challenge" in marker:
        return "FREE_DATA_UPSTREAM_ACCESS_DENIED", "Yahoo redirected to an access or login flow."
    if "region" in marker or "country" in marker or "geo" in marker:
        return "FREE_DATA_UPSTREAM_REGION_DENIED", "Yahoo redirected to a region access flow."
    return "FREE_DATA_UPSTREAM_REDIRECT", "Yahoo returned a redirect; redirects are disabled."


def _install_yahoo_request_guard(
    session: Any,
    *,
    allowed_tickers: tuple[str, ...],
    timeout_seconds: float,
    operation_timeout_seconds: float,
    pace: Any = _pace_yahoo_request,
    sleep: Any = time.sleep,
    monotonic: Any = time.monotonic,
) -> _YahooRequestTrace:
    """Wrap one official yfinance Session instance; never patches a package class."""
    trace = _YahooRequestTrace(
        allowed_tickers,
        deadline=monotonic() + operation_timeout_seconds,
    )
    original_request = getattr(session, "request", None)
    if not callable(original_request):
        raise FreeMarketDataError("FREE_DATA_CLIENT_INVALID", "Yahoo session lacks request().")

    def guarded_request(method: str, url: str, *args: Any, **kwargs: Any) -> Any:
        normalized_method = str(method).upper()
        if trace.failure is not None:
            raise _YahooRequestAbort(trace.failure)
        endpoint, rejection = _classify_yahoo_endpoint(
            normalized_method,
            url,
            trace.allowed_tickers,
        )
        if rejection is not None:
            if endpoint == "consent" or rejection == "FREE_DATA_CONSENT_REQUIRED":
                message = "Yahoo consent submission is not authorized."
            elif rejection == "FREE_DATA_UPSTREAM_METHOD_REJECTED":
                message = "Only public Yahoo GET requests are allowed."
            else:
                message = "Yahoo request endpoint or symbol was outside this fetch scope."
            trace.block(normalized_method, endpoint or "unapproved", rejection)
            raise trace.fail(rejection, message, endpoint or "unapproved")

        remaining = trace.deadline - monotonic()
        if remaining <= 0:
            trace.block(normalized_method, endpoint or "unknown", "FREE_DATA_OPERATION_TIMEOUT")
            raise trace.fail(
                "FREE_DATA_OPERATION_TIMEOUT",
                "Yahoo request operation timed out.",
                endpoint or "unknown",
            )
        pace()
        remaining = trace.deadline - monotonic()
        if remaining <= 0:
            trace.block(normalized_method, endpoint or "unknown", "FREE_DATA_OPERATION_TIMEOUT")
            raise trace.fail(
                "FREE_DATA_OPERATION_TIMEOUT",
                "Yahoo request operation timed out.",
                endpoint or "unknown",
            )
        call_kwargs = dict(kwargs)
        # yfinance 1.4.1 requests redirects during cookie setup. Keep the SDK's
        # ordinary anonymous handshake, but never follow a policy redirect.
        call_kwargs["allow_redirects"] = False
        call_kwargs["timeout"] = _request_timeout(
            call_kwargs.get("timeout"),
            default=timeout_seconds,
            remaining=remaining,
        )

        for attempt in range(_YAHOO_TRANSIENT_RETRIES + 1):
            if trace.failure is not None:
                raise _YahooRequestAbort(trace.failure)
            if attempt:
                remaining = trace.deadline - monotonic()
                if remaining <= 0:
                    trace.block(normalized_method, endpoint or "unknown", "FREE_DATA_OPERATION_TIMEOUT")
                    raise trace.fail(
                        "FREE_DATA_OPERATION_TIMEOUT",
                        "Yahoo request operation timed out.",
                        endpoint or "unknown",
                    )
                pace()
                remaining = trace.deadline - monotonic()
                if remaining <= 0:
                    trace.block(normalized_method, endpoint or "unknown", "FREE_DATA_OPERATION_TIMEOUT")
                    raise trace.fail(
                        "FREE_DATA_OPERATION_TIMEOUT",
                        "Yahoo request operation timed out.",
                        endpoint or "unknown",
                    )
                call_kwargs["timeout"] = _request_timeout(
                    call_kwargs.get("timeout"),
                    default=timeout_seconds,
                    remaining=remaining,
                )

            event: dict[str, Any] = {
                "attempt": len(trace.transport_events) + 1,
                "method": normalized_method,
                "endpoint": endpoint or "unknown",
                "status_code": None,
                "outcome": "in_flight",
            }
            trace.transport_events.append(event)
            try:
                response = original_request(normalized_method, url, *args, **call_kwargs)
            except Exception as exc:
                if (
                    normalized_method == "GET"
                    and attempt < _YAHOO_TRANSIENT_RETRIES
                    and _is_transient_transport_error(exc)
                ):
                    trace.retry_count += 1
                    event["outcome"] = "transient_transport_retry"
                    sleep(_YAHOO_TRANSIENT_BACKOFF_SECONDS)
                    continue
                event["outcome"] = "transport_error"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE",
                    "Yahoo transport failed; no further SDK fallback is allowed.",
                    endpoint or "unknown",
                ) from None

            try:
                status = int(response.status_code)
            except (AttributeError, TypeError, ValueError):
                event["outcome"] = "invalid_response"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_RESPONSE_INVALID",
                    "Yahoo returned an invalid HTTP response.",
                    endpoint or "unknown",
                ) from None
            event["status_code"] = status

            if 300 <= status < 400:
                location = ""
                try:
                    location = str(response.headers.get("Location", ""))
                except Exception:
                    pass
                code, message = _redirect_failure(location, url)
                event["outcome"] = "redirect_blocked"
                raise trace.fail(code, message, endpoint or "unknown", status)

            if status == 429:
                event["outcome"] = "rate_limited"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_RATE_LIMITED",
                    "Yahoo rate limited this request; the source was stopped.",
                    endpoint or "unknown",
                    status,
                )
            if status in (401, 403):
                event["outcome"] = "access_denied"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_ACCESS_DENIED",
                    "Yahoo denied this request; the source was stopped.",
                    endpoint or "unknown",
                    status,
                )
            if status == 451:
                event["outcome"] = "region_denied"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_REGION_DENIED",
                    "Yahoo returned a region restriction; the source was stopped.",
                    endpoint or "unknown",
                    status,
                )
            if status >= 400 and not (endpoint == "cookie_bootstrap" and status == 404):
                event["outcome"] = "http_error"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_HTTP_ERROR",
                    "Yahoo returned an HTTP error; the source was stopped.",
                    endpoint or "unknown",
                    status,
                )

            response_url = getattr(response, "url", None)
            if isinstance(response_url, str):
                try:
                    original_host = (urlsplit(url).hostname or "").casefold()
                    returned_host = (urlsplit(response_url).hostname or "").casefold()
                except ValueError:
                    original_host = returned_host = ""
                if returned_host and returned_host != original_host:
                    event["outcome"] = "redirect_blocked"
                    code, message = _redirect_failure(response_url, url)
                    raise trace.fail(code, message, endpoint or "unknown", status)

            content_type = ""
            try:
                content_type = str(response.headers.get("content-type", "")).casefold()
            except Exception:
                pass
            if endpoint in ("crumb", "chart") and "html" in content_type:
                event["outcome"] = "access_challenge"
                raise trace.fail(
                    "FREE_DATA_UPSTREAM_ACCESS_CHALLENGE",
                    "Yahoo returned an HTML access or consent page; the source was stopped.",
                    endpoint,
                    status,
                )

            if endpoint == "crumb":
                text_value = getattr(response, "text", "")
                if isinstance(text_value, str) and "too many requests" in text_value.casefold():
                    event["outcome"] = "rate_limited"
                    raise trace.fail(
                        "FREE_DATA_UPSTREAM_RATE_LIMITED",
                        "Yahoo rate limited the crumb request; the source was stopped.",
                        endpoint,
                        status,
                    )

            if endpoint == "chart":
                try:
                    payload = response.json()
                except Exception:
                    event["outcome"] = "invalid_chart_json"
                    raise trace.fail(
                        "FREE_DATA_UPSTREAM_RESPONSE_INVALID",
                        "Yahoo chart response was not valid JSON.",
                        endpoint,
                        status,
                    ) from None
                chart = payload.get("chart") if isinstance(payload, dict) else None
                if not isinstance(chart, dict):
                    event["outcome"] = "invalid_chart_shape"
                    raise trace.fail(
                        "FREE_DATA_UPSTREAM_RESPONSE_INVALID",
                        "Yahoo chart response did not contain the expected envelope.",
                        endpoint,
                        status,
                    )
                if chart.get("error") is not None:
                    chart_error = chart.get("error")
                    if isinstance(chart_error, dict):
                        error_text = " ".join(
                            str(chart_error.get(key, ""))
                            for key in ("code", "description", "message")
                        ).casefold()
                    else:
                        error_text = str(chart_error).casefold()
                    if "too many requests" in error_text or "rate limit" in error_text:
                        event["outcome"] = "rate_limited"
                        raise trace.fail(
                            "FREE_DATA_UPSTREAM_RATE_LIMITED",
                            "Yahoo rate limited the chart request; the source was stopped.",
                            endpoint,
                            status,
                        )
                    if any(marker in error_text for marker in ("unauthorized", "forbidden", "access denied")):
                        event["outcome"] = "access_denied"
                        raise trace.fail(
                            "FREE_DATA_UPSTREAM_ACCESS_DENIED",
                            "Yahoo denied the chart request; the source was stopped.",
                            endpoint,
                            status,
                        )
                    if any(marker in error_text for marker in ("region", "country restriction", "geo restriction")):
                        event["outcome"] = "region_denied"
                        raise trace.fail(
                            "FREE_DATA_UPSTREAM_REGION_DENIED",
                            "Yahoo restricted the chart request by region; the source was stopped.",
                            endpoint,
                            status,
                        )
                    event["outcome"] = "chart_error"
                    raise trace.fail(
                        "FREE_DATA_UPSTREAM_ERROR",
                        "Yahoo chart returned an upstream error; the source was stopped.",
                        endpoint,
                        status,
                    )

            event["outcome"] = "cookie_bootstrap_404_allowed" if status == 404 else "response"
            return response

        # The fixed retry loop always returns or raises.
        raise trace.fail(
            "FREE_DATA_UPSTREAM_UNAVAILABLE",
            "Yahoo transport failed; no further SDK fallback is allowed.",
            endpoint or "unknown",
        )

    try:
        session.request = guarded_request
        setattr(session, "_aqn_yahoo_request_trace", trace)
    except Exception as exc:
        raise FreeMarketDataError(
            "FREE_DATA_CLIENT_INVALID",
            "Yahoo session does not support the scoped request guard.",
        ) from exc
    return trace


def _disable_session_retries(session: Any) -> None:
    """Disable retries on this ephemeral session only; do not change yfinance config."""
    retry = getattr(session, "retry", None)
    if retry is not None:
        try:
            session.retry = type(retry)(count=0)
        except Exception as exc:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_INVALID",
                "Yahoo transport retry policy cannot be bounded.",
            ) from exc
        if getattr(getattr(session, "retry", None), "count", None) != 0:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_INVALID",
                "Yahoo transport retry policy cannot be bounded.",
            )
        return

    adapters = getattr(session, "adapters", None)
    if not isinstance(adapters, dict) or not adapters:
        raise FreeMarketDataError(
            "FREE_DATA_CLIENT_INVALID",
            "Yahoo transport retry policy cannot be verified.",
        )
    for adapter in adapters.values():
        max_retries = getattr(adapter, "max_retries", None)
        total = getattr(max_retries, "total", 0)
        if total not in (0, None):
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_INVALID",
                "Yahoo transport retry policy cannot be bounded.",
            )


def _anonymous_auth_passthrough(request: Any) -> Any:
    """Keep requests from loading account credentials from ambient netrc files."""
    return request


class _SuppressYfinanceLogs(logging.Filter):
    """Prevent SDK debug output (including crumb values) during a scoped call."""

    def filter(self, _record: logging.LogRecord) -> bool:
        return False


@contextmanager
def _guarded_yfinance_session(
    *,
    tickers: tuple[str, ...],
    timeout_seconds: float,
    operation_timeout_seconds: float,
):
    """Create one ordinary anonymous requests session and guard its requests."""
    requests_module = importlib.import_module("requests")
    session_factory = getattr(requests_module, "Session", None)
    if not callable(session_factory):
        raise FreeMarketDataError("FREE_DATA_CLIENT_INVALID", "requests.Session is unavailable.")

    from aq_next.data.market_transport import market_session

    session = market_session(session_factory)
    logger = logging.getLogger("yfinance")
    log_filter = _SuppressYfinanceLogs()
    filter_installed = False
    try:
        # Keep the pinned SDK's anonymous, cookie-scoped session.
        session.auth = _anonymous_auth_passthrough
        _disable_session_retries(session)
        trace = _install_yahoo_request_guard(
            session,
            allowed_tickers=tickers,
            timeout_seconds=timeout_seconds,
            operation_timeout_seconds=operation_timeout_seconds,
        )
        logger.addFilter(log_filter)
        filter_installed = True
        yield session, trace
    except FreeMarketDataError:
        raise
    except Exception as exc:
        raise FreeMarketDataError(
            "FREE_DATA_CLIENT_INVALID",
            "Yahoo public session could not be prepared.",
        ) from exc
    finally:
        try:
            session.close()
        except Exception:
            pass
        if filter_installed:
            logger.removeFilter(log_filter)


def _worker_quote_payload(quote: DailyQuote) -> dict[str, Any]:
    return {
        "instrument_id": quote.instrument_id,
        "symbol": quote.symbol,
        "name": quote.name,
        "trade_date": quote.trade_date.isoformat(),
        "open": str(quote.open),
        "high": str(quote.high),
        "low": str(quote.low),
        "close": str(quote.close),
        "volume": quote.volume,
        "adjustment": quote.adjustment,
        "source": quote.source,
        "provider_id": quote.provider_id,
        "provider_contract_id": quote.provider_contract_id,
        "upstream": quote.upstream,
        "source_available_at": None,
        "raw_row_sha256": quote.raw_row_sha256,
        "source_row_json": quote.source_row_json,
    }


def _write_yahoo_worker_payload(path: str, payload: dict[str, Any]) -> None:
    """Write a bounded JSON result atomically inside the worker-owned temp dir."""
    try:
        encoded = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeError):
        encoded = b'{"protocol":1,"status":"error","error":{"code":"FREE_DATA_WORKER_IPC_INVALID","message":"Yahoo worker could not encode its result."},"trace":{"by_ticker":{}}}'
    if len(encoded) > _YAHOO_WORKER_RESULT_MAX_BYTES:
        encoded = json.dumps(
            {
                "protocol": _YAHOO_WORKER_PROTOCOL_VERSION,
                "status": "error",
                "error": {
                    "code": "FREE_DATA_WORKER_RESULT_TOO_LARGE",
                    "message": "Yahoo worker result exceeded its IPC size limit.",
                },
                "trace": {"by_ticker": {}},
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    temporary_path = f"{path}.tmp"
    with open(temporary_path, "wb") as result_file:
        result_file.write(encoded)
        result_file.flush()
        os.fsync(result_file.fileno())
    os.replace(temporary_path, path)


def _yahoo_worker_entry(request_json: str, result_path: str, cache_dir: str) -> None:
    """Spawn target: isolate the SDK, its public caches, and all transport state."""
    provider: YahooFinanceAshareProvider | None = None
    payload: dict[str, Any]
    try:
        request = json.loads(request_json)
        if not isinstance(request, dict) or request.get("protocol") != _YAHOO_WORKER_PROTOCOL_VERSION:
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker request is invalid.")
        symbols = request.get("symbols")
        if not isinstance(symbols, list) or not symbols or any(not isinstance(item, str) for item in symbols):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker symbols are invalid.")
        timeout_seconds = request.get("timeout_seconds")
        operation_timeout_seconds = request.get("operation_timeout_seconds")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
            or isinstance(operation_timeout_seconds, bool)
            or not isinstance(operation_timeout_seconds, (int, float))
            or not math.isfinite(operation_timeout_seconds)
            or operation_timeout_seconds <= 0
        ):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker timeouts are invalid.")

        try:
            installed_version = metadata.version("yfinance")
        except metadata.PackageNotFoundError as exc:
            raise FreeMarketDataError("FREE_DATA_CLIENT_MISSING", "pinned yfinance is not installed") from exc
        if installed_version != YFINANCE_VERSION:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_VERSION_MISMATCH",
                f"expected yfinance {YFINANCE_VERSION}, got {installed_version}",
            )
        client = importlib.import_module("yfinance")
        set_cache_location = getattr(client, "set_tz_cache_location", None)
        if not callable(set_cache_location):
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_INVALID",
                "Pinned yfinance lacks its public cache-location API.",
            )
        # This public setter is called in the disposable child before download
        # initializes any timezone or cookie cache.
        try:
            set_cache_location(cache_dir)
        except Exception as exc:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_INVALID",
                "The public yfinance cache location could not be isolated.",
            ) from exc

        provider = YahooFinanceAshareProvider(
            client=client,
            timeout_seconds=float(timeout_seconds),
            operation_timeout_seconds=float(operation_timeout_seconds),
        )
        identities = _validated_scope(tuple(symbols))
        begin_date = _request_date(request.get("begin"), "begin")
        end_date = _request_date(request.get("end"), "end")
        adjusted = request.get("adjusted")
        if end_date < begin_date or type(adjusted) is not bool:
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker date scope is invalid.")
        rows = provider._fetch_daily_in_process(
            identities,
            begin_date=begin_date,
            end_date=end_date,
            adjusted=adjusted,
            client=client,
            guarded_session=True,
        )
        payload = {
            "protocol": _YAHOO_WORKER_PROTOCOL_VERSION,
            "status": "ok",
            "rows": [_worker_quote_payload(row) for row in rows],
            "trace": provider._last_request_trace or {"by_ticker": {}},
        }
    except FreeMarketDataError as exc:
        message = str(exc)
        prefix = f"{exc.code}:"
        if message.startswith(prefix):
            message = message[len(prefix):].strip()
        payload = {
            "protocol": _YAHOO_WORKER_PROTOCOL_VERSION,
            "status": "error",
            "error": {"code": exc.code, "message": message[:512]},
            "trace": provider._last_request_trace if provider is not None else {"by_ticker": {}},
        }
    except Exception:
        payload = {
            "protocol": _YAHOO_WORKER_PROTOCOL_VERSION,
            "status": "error",
            "error": {
                "code": "FREE_DATA_UPSTREAM_UNAVAILABLE",
                "message": "Yahoo Finance daily request failed.",
            },
            "trace": provider._last_request_trace if provider is not None else {"by_ticker": {}},
        }
    try:
        _write_yahoo_worker_payload(result_path, payload)
    except Exception:
        # Parent will report a missing or invalid IPC result; no SDK exception
        # details are written to stdout or stderr.
        return


def _stop_yahoo_worker(process: Any) -> bool:
    """Terminate, escalate once if needed, and confirm the child was reaped."""
    try:
        if not process.is_alive():
            process.join(0)
            return True
        process.terminate()
        process.join(_YAHOO_WORKER_TERMINATE_GRACE_SECONDS)
        if process.is_alive():
            kill = getattr(process, "kill", None)
            if callable(kill):
                kill()
            else:
                process.terminate()
            process.join(_YAHOO_WORKER_KILL_GRACE_SECONDS)
        return not process.is_alive()
    except (OSError, RuntimeError, ValueError):
        return False


def _validate_worker_trace(value: Any, allowed_tickers: tuple[str, ...]) -> dict[str, Any]:
    if not isinstance(value, dict) or not isinstance(value.get("by_ticker"), dict):
        raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace is invalid.")
    expected = {ticker.casefold() for ticker in allowed_tickers}
    by_ticker: dict[str, Any] = {}
    for ticker, summary in value["by_ticker"].items():
        if not isinstance(ticker, str) or ticker.casefold() not in expected or not isinstance(summary, dict):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace scope is invalid.")
        counts = (
            summary.get("transport_call_count"),
            summary.get("http_response_count"),
            summary.get("transient_retry_count"),
        )
        if any(isinstance(count, bool) or not isinstance(count, int) or count < 0 for count in counts):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace counts are invalid.")
        endpoint_counts = summary.get("endpoint_call_counts")
        status_counts = summary.get("http_status_counts")
        request_events = summary.get("request_events")
        blocked_actions = summary.get("blocked_actions")
        failure = summary.get("failure")
        if (
            not isinstance(endpoint_counts, dict)
            or not isinstance(status_counts, dict)
            or not isinstance(request_events, list)
            or not isinstance(blocked_actions, list)
            or (failure is not None and not isinstance(failure, dict))
        ):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace fields are invalid.")
        if len(request_events) > 10000 or len(blocked_actions) > 10000:
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace is too large.")
        if any(
            not isinstance(key, str) or isinstance(count, bool) or not isinstance(count, int) or count < 0
            for key, count in endpoint_counts.items()
        ) or any(
            not isinstance(key, str) or isinstance(count, bool) or not isinstance(count, int) or count < 0
            for key, count in status_counts.items()
        ):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace counts are invalid.")
        if (
            sum(endpoint_counts.values()) != counts[0]
            or sum(status_counts.values()) != counts[1]
            or len(request_events) != counts[0]
        ):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace totals are inconsistent.")
        for event in request_events:
            if (
                not isinstance(event, dict)
                or set(event) != {"attempt", "method", "endpoint", "status_code", "outcome"}
                or not isinstance(event.get("attempt"), int)
                or isinstance(event.get("attempt"), bool)
                or not isinstance(event.get("method"), str)
                or not isinstance(event.get("endpoint"), str)
                or not isinstance(event.get("outcome"), str)
                or (event.get("status_code") is not None and (isinstance(event.get("status_code"), bool) or not isinstance(event.get("status_code"), int)))
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker request trace is invalid.")
        for event in blocked_actions:
            if (
                not isinstance(event, dict)
                or set(event) != {"method", "endpoint", "code"}
                or not isinstance(event.get("method"), str)
                or not isinstance(event.get("endpoint"), str)
                or not isinstance(event.get("code"), str)
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker blocked trace is invalid.")
        if failure is not None and (
            set(failure) != {"code", "endpoint", "status_code"}
            or not isinstance(failure.get("code"), str)
            or not isinstance(failure.get("endpoint"), str)
            or (failure.get("status_code") is not None and (isinstance(failure.get("status_code"), bool) or not isinstance(failure.get("status_code"), int)))
        ):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker failure trace is invalid.")
        by_ticker[ticker] = {
            "transport_call_count": counts[0],
            "http_response_count": counts[1],
            "transient_retry_count": counts[2],
            "endpoint_call_counts": dict(endpoint_counts),
            "http_status_counts": dict(status_counts),
            "request_events": [dict(event) for event in request_events if isinstance(event, dict)],
            "blocked_actions": [dict(event) for event in blocked_actions if isinstance(event, dict)],
            "failure": dict(failure) if failure is not None else None,
        }
        if len(by_ticker[ticker]["request_events"]) != len(request_events) or len(by_ticker[ticker]["blocked_actions"]) != len(blocked_actions):
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker trace events are invalid.")
    return {"by_ticker": by_ticker}


def _run_yahoo_worker(request: dict[str, Any], operation_timeout_seconds: float) -> dict[str, Any]:
    """Run one isolated worker with bounded wait, termination, reap, and JSON IPC."""
    global _YAHOO_LAST_WORKER_FINISHED
    deadline = time.monotonic() + operation_timeout_seconds
    with _YAHOO_WORKER_LOCK:
        if _YAHOO_LAST_WORKER_FINISHED is not None:
            delay = _YAHOO_REQUEST_INTERVAL_SECONDS - (time.monotonic() - _YAHOO_LAST_WORKER_FINISHED)
            if delay > 0:
                time.sleep(min(delay, max(0.0, deadline - time.monotonic())))
        if time.monotonic() >= deadline:
            raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "Yahoo fetch operation timed out.")

        worker_root = tempfile.mkdtemp(prefix="aqn-yahoo-worker-")
        cache_dir = os.path.join(worker_root, "cache")
        result_path = os.path.join(worker_root, "result.json")
        process: Any | None = None
        started = False
        reaped = True
        try:
            os.makedirs(cache_dir, exist_ok=True)
            request_json = json.dumps(request, sort_keys=True, separators=(",", ":"), allow_nan=False)
            context = multiprocessing.get_context("spawn")
            process = context.Process(
                target=_yahoo_worker_entry,
                args=(request_json, result_path, cache_dir),
                name="AstraQuant-Yahoo-Research-Worker",
            )
            try:
                process.start()
                started = True
                reaped = False
            except Exception:
                if getattr(process, "pid", None) is not None:
                    started = True
                    reaped = False
                raise
            process.join(max(0.0, deadline - time.monotonic()))
            if process.is_alive():
                reaped = _stop_yahoo_worker(process)
                if not reaped:
                    raise FreeMarketDataError(
                        "FREE_DATA_WORKER_REAP_FAILED",
                        "Yahoo worker did not stop after termination.",
                    )
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "Yahoo fetch operation timed out.")
            reaped = True
            if process.exitcode != 0:
                raise FreeMarketDataError(
                    "FREE_DATA_WORKER_EXIT",
                    "Yahoo worker exited without a successful result.",
                )
            try:
                size = os.path.getsize(result_path)
                if size <= 0 or size > _YAHOO_WORKER_RESULT_MAX_BYTES:
                    raise ValueError("invalid IPC size")
                with open(result_path, "rb") as result_file:
                    payload = json.loads(result_file.read(_YAHOO_WORKER_RESULT_MAX_BYTES + 1))
            except (OSError, UnicodeError, ValueError, json.JSONDecodeError):
                raise FreeMarketDataError(
                    "FREE_DATA_WORKER_IPC_INVALID",
                    "Yahoo worker did not return a valid result.",
                ) from None
            if (
                not isinstance(payload, dict)
                or payload.get("protocol") != _YAHOO_WORKER_PROTOCOL_VERSION
                or payload.get("status") not in ("ok", "error")
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker result is invalid.")
            return payload
        except FreeMarketDataError:
            raise
        except Exception:
            raise FreeMarketDataError("FREE_DATA_WORKER_START_FAILED", "Yahoo worker could not be started.") from None
        finally:
            if process is not None:
                if started and not reaped:
                    reaped = _stop_yahoo_worker(process)
                try:
                    if reaped:
                        process.close()
                except (OSError, RuntimeError, ValueError):
                    pass
            if reaped:
                try:
                    shutil.rmtree(worker_root)
                except OSError:
                    pass
            if started:
                _YAHOO_LAST_WORKER_FINISHED = time.monotonic()


def _request_date(value: str, field: str) -> date:
    if not isinstance(value, str):
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field)
    candidate = value.strip()
    if _DATE_RE.fullmatch(candidate) is None:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field)
    try:
        return date.fromisoformat(candidate)
    except ValueError as exc:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", field) from exc


def _yfinance_end_date(inclusive_end: date) -> date:
    """Convert the public inclusive end date to Yahoo's exclusive end date."""
    try:
        return inclusive_end + timedelta(days=1)
    except OverflowError as exc:
        raise FreeMarketDataError(
            "FREE_DATA_DATE_RANGE_INVALID",
            "inclusive end date cannot be advanced for Yahoo's exclusive end",
        ) from exc


def _validated_scope(symbols: tuple[str, ...] | list[str]) -> tuple[tuple[str, str], ...]:
    if not isinstance(symbols, (tuple, list)) or not symbols:
        raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty and unique")
    identities = tuple(_symbol_identity(symbol) for symbol in symbols)
    if len(set(identities)) != len(identities):
        raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty and unique")
    return identities


def _yahoo_symbol(identity: tuple[str, str]) -> str:
    code, exchange = identity
    suffix = {"SH": "SS", "SZ": "SZ"}.get(exchange)
    if suffix is None:
        raise FreeMarketDataError("SECURITY_ID_UNSUPPORTED", "Yahoo A-share suffix is unsupported")
    return f"{code}.{suffix}"


def _price(value: Any, field: str) -> Decimal:
    if value is None:
        raise FreeMarketDataError("FREE_DATA_VALUE_MISSING", field)
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed <= 0:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field)
    return parsed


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
    # Yahoo's daily Volume field is a share count. It is not a lot count and
    # must not receive the x100 conversion used by some A-share data sources.
    return int(integral)


def _action_value(value: Any, field: str) -> Decimal:
    try:
        parsed = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field) from exc
    if not parsed.is_finite() or parsed < 0:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", field)
    return parsed


def _trade_date(value: Any) -> date:
    if hasattr(value, "to_pydatetime"):
        try:
            value = value.to_pydatetime()
        except (OverflowError, TypeError, ValueError) as exc:
            raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily index") from exc
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            try:
                value = value.astimezone(SHANGHAI)
            except (OverflowError, TypeError, ValueError) as exc:
                raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily index") from exc
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        candidate = value.strip()
        try:
            parsed_datetime = datetime.fromisoformat(candidate.replace("Z", "+00:00"))
        except ValueError:
            try:
                return date.fromisoformat(candidate)
            except ValueError as exc:
                raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily index") from exc
        if parsed_datetime.tzinfo is not None:
            parsed_datetime = parsed_datetime.astimezone(SHANGHAI)
        return parsed_datetime.date()
    raise FreeMarketDataError("FREE_DATA_DATE_INVALID", "daily index")


def _column_name(raw_name: Any, requested_ticker: str) -> str | None:
    parts = raw_name if isinstance(raw_name, tuple) else (raw_name,)
    labels = [str(part).strip() for part in parts if part is not None]
    for label in labels:
        if _YAHOO_TICKER_RE.fullmatch(label) and label.upper() != requested_ticker.upper():
            raise FreeMarketDataError(
                "FREE_DATA_SECURITY_MISMATCH",
                "response contains a different Yahoo ticker",
            )
    matches = {
        _COLUMN_NAMES[" ".join(label.lower().replace("_", " ").split())]
        for label in labels
        if " ".join(label.lower().replace("_", " ").split()) in _COLUMN_NAMES
    }
    if len(matches) > 1:
        raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "ambiguous Yahoo response columns")
    return next(iter(matches)) if matches else None


def _digest_scalar(value: Any) -> Any:
    item = getattr(value, "item", None)
    if callable(item):
        try:
            value = item()
        except (OverflowError, TypeError, ValueError):
            pass
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _response_rows(frame: Any, requested_ticker: str):
    if frame is None or getattr(frame, "empty", False):
        raise FreeMarketDataError("FREE_DATA_EMPTY", "Yahoo daily response contained no rows")
    columns = getattr(frame, "columns", None)
    iterrows = getattr(frame, "iterrows", None)
    if columns is None or not callable(iterrows):
        raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "Yahoo response must be a daily DataFrame")

    selected_columns: list[tuple[Any, str]] = []
    seen_names: set[str] = set()
    for raw_name in columns:
        canonical = _column_name(raw_name, requested_ticker)
        if canonical is None:
            continue
        if canonical in seen_names:
            raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "duplicate Yahoo response column")
        seen_names.add(canonical)
        selected_columns.append((raw_name, canonical))
    if not all(name in seen_names for name in _REQUIRED_COLUMNS):
        missing = ",".join(name for name in _REQUIRED_COLUMNS if name not in seen_names)
        raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", f"missing Yahoo fields: {missing}")

    for raw_index, raw_values in iterrows():
        values_mapping = raw_values.to_dict() if callable(getattr(raw_values, "to_dict", None)) else raw_values
        if not isinstance(values_mapping, dict):
            raise FreeMarketDataError("FREE_DATA_RESPONSE_INVALID", "Yahoo daily row is invalid")
        values: dict[str, Any] = {}
        for raw_name, canonical in selected_columns:
            if raw_name not in values_mapping:
                raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "Yahoo row shape changed")
            values[canonical] = values_mapping[raw_name]
        digest_row = {name: _digest_scalar(value) for name, value in values.items()}
        digest_row["Date"] = _digest_scalar(raw_index)
        yield raw_index, values, digest_row


class YahooFinanceAshareProvider:
    """Lazy yfinance adapter for date-only A-share daily research/display."""

    def __init__(
        self,
        client: Any | None = None,
        *,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        operation_timeout_seconds: float = _DEFAULT_OPERATION_TIMEOUT_SECONDS,
    ) -> None:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds <= 0
        ):
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "timeout_seconds must be positive and finite")
        if (
            isinstance(operation_timeout_seconds, bool)
            or not isinstance(operation_timeout_seconds, (int, float))
            or not math.isfinite(operation_timeout_seconds)
            or operation_timeout_seconds <= 0
        ):
            raise FreeMarketDataError(
                "FREE_DATA_REQUEST_INVALID",
                "operation_timeout_seconds must be positive and finite",
            )
        # client is an injectable yfinance-compatible module/object exposing
        # download(). The optional package is not imported until the first fetch.
        self._client = client
        self._injected_client = client is not None
        self._timeout_seconds = float(timeout_seconds)
        self._operation_timeout_seconds = float(operation_timeout_seconds)
        self._last_request_trace: dict[str, Any] | None = None

    @property
    def provider_id(self) -> str:
        return YFINANCE_PROVIDER_ID

    @property
    def provider_contract_id(self) -> str:
        return YFINANCE_PROVIDER_CONTRACT_ID

    @property
    def capabilities(self) -> FreeDataCapabilities:
        return FreeDataCapabilities(
            display=True,
            research=True,
            paper_confirmation=False,
            reasons=(
                "personal_research_and_display_only",
                "daily_ohlcv_only_no_intraday_or_realtime_paper_quotes",
                "shanghai_and_shenzhen_quote_pages_report_a_30_minute_delay",
                "daily_rows_have_no_per_symbol_source_available_timestamp",
                "dividend_and_split_fields_do_not_prove_complete_ashare_corporate_actions",
            ),
            data_domains=("daily_ohlcv",),
            delay_label="DELAYED_30M",
        )

    def _resolve_client(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            installed_version = metadata.version("yfinance")
        except metadata.PackageNotFoundError as exc:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_MISSING",
                "install the existing optional yfinance dependency",
            ) from exc
        if installed_version != YFINANCE_VERSION:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_VERSION_MISMATCH",
                f"expected yfinance {YFINANCE_VERSION}, got {installed_version}",
            )
        try:
            self._client = importlib.import_module("yfinance")
        except ImportError as exc:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_MISSING",
                "the pinned yfinance module is not importable",
            ) from exc
        return self._client

    @property
    def last_request_trace(self) -> dict[str, Any] | None:
        """Sanitized transport counts from the most recent default-client fetch."""
        if self._last_request_trace is None:
            return None
        by_ticker = self._last_request_trace["by_ticker"]
        endpoint_counts: dict[str, int] = {}
        status_counts: dict[str, int] = {}
        request_events: list[dict[str, Any]] = []
        blocked_actions: list[dict[str, str]] = []
        failures: dict[str, dict[str, Any]] = {}
        transport_call_count = http_response_count = transient_retry_count = 0
        for ticker, trace in by_ticker.items():
            transport_call_count += trace["transport_call_count"]
            http_response_count += trace["http_response_count"]
            transient_retry_count += trace["transient_retry_count"]
            for endpoint, count in trace["endpoint_call_counts"].items():
                endpoint_counts[endpoint] = endpoint_counts.get(endpoint, 0) + count
            for status, count in trace["http_status_counts"].items():
                status_counts[status] = status_counts.get(status, 0) + count
            request_events.extend({**event, "ticker": ticker} for event in trace["request_events"])
            blocked_actions.extend({**event, "ticker": ticker} for event in trace["blocked_actions"])
            if trace["failure"] is not None:
                failures[ticker] = dict(trace["failure"])
        return {
            "transport_call_count": transport_call_count,
            "http_response_count": http_response_count,
            "transient_retry_count": transient_retry_count,
            "endpoint_call_counts": endpoint_counts,
            "http_status_counts": status_counts,
            "request_events": request_events,
            "blocked_actions": blocked_actions,
            "failures_by_ticker": failures,
            "by_ticker": {
                ticker: {
                    **trace,
                    "endpoint_call_counts": dict(trace["endpoint_call_counts"]),
                    "http_status_counts": dict(trace["http_status_counts"]),
                    "request_events": [dict(item) for item in trace["request_events"]],
                    "blocked_actions": [dict(item) for item in trace["blocked_actions"]],
                    "failure": dict(trace["failure"]) if trace["failure"] is not None else None,
                }
                for ticker, trace in by_ticker.items()
            },
        }

    def _download(
        self,
        ticker: str,
        begin: str,
        end: str,
        adjusted: bool,
        *,
        client: Any | None = None,
        operation_timeout_seconds: float | None = None,
        guarded_session: bool = False,
    ) -> Any:
        client = client or self._resolve_client()
        download = getattr(client, "download", None)
        if not callable(download):
            raise FreeMarketDataError("FREE_DATA_CLIENT_INVALID", "yfinance client must expose download()")
        call = {
            "tickers": ticker,
            "start": begin,
            "end": end,
            "interval": "1d",
            "actions": True,
            "auto_adjust": adjusted,
            "threads": False,
            "group_by": "column",
            "multi_level_index": False,
            "ignore_tz": True,
            "prepost": False,
            "progress": False,
            "rounding": False,
            "keepna": False,
            "timeout": self._timeout_seconds,
        }
        if self._injected_client and not guarded_session:
            try:
                return download(**call)
            except FreeMarketDataError:
                raise
            except Exception:
                raise FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE",
                    "Yahoo Finance daily request failed.",
                ) from None

        remaining_timeout = (
            self._operation_timeout_seconds
            if operation_timeout_seconds is None
            else operation_timeout_seconds
        )
        if remaining_timeout <= 0:
            raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "Yahoo fetch operation timed out.")
        with _guarded_yfinance_session(
            tickers=(ticker,),
            timeout_seconds=self._timeout_seconds,
            operation_timeout_seconds=remaining_timeout,
        ) as (session, trace):
            call["session"] = session
            try:
                result = download(**call)
            except Exception as exc:
                if trace.failure is not None:
                    raise FreeMarketDataError(trace.failure.code, trace.failure.message) from None
                if type(exc).__name__ == "YFRateLimitError":
                    raise FreeMarketDataError(
                        "FREE_DATA_UPSTREAM_RATE_LIMITED",
                        "Yahoo rate limited this request; the source was stopped.",
                    ) from None
                if isinstance(exc, FreeMarketDataError):
                    raise
                raise FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE",
                    "Yahoo Finance daily request failed.",
                ) from None
            finally:
                if self._last_request_trace is not None:
                    self._last_request_trace["by_ticker"][ticker] = trace.summary()
            if trace.failure is not None:
                raise FreeMarketDataError(trace.failure.code, trace.failure.message) from None
            return result

    def _fetch_daily_in_process(
        self,
        identities: tuple[tuple[str, str], ...],
        *,
        begin_date: date,
        end_date: date,
        adjusted: bool,
        client: Any,
        guarded_session: bool,
    ) -> tuple[DailyQuote, ...]:
        yahoo_end_date = _yfinance_end_date(end_date)
        self._last_request_trace = {"by_ticker": {}} if guarded_session else None
        operation_deadline = time.monotonic() + self._operation_timeout_seconds
        result: list[DailyQuote] = []
        for identity in identities:
            code, _exchange = identity
            ticker = _yahoo_symbol(identity)
            remaining_operation_time = operation_deadline - time.monotonic()
            frame = self._download(
                ticker,
                begin_date.isoformat(),
                yahoo_end_date.isoformat(),
                adjusted,
                client=client,
                operation_timeout_seconds=remaining_operation_time,
                guarded_session=guarded_session,
            )
            seen_dates: set[date] = set()
            for raw_index, raw_values, digest_row in _response_rows(frame, ticker):
                trade_date = _trade_date(raw_index)
                if not begin_date <= trade_date <= end_date:
                    raise FreeMarketDataError(
                        "FREE_DATA_DATE_OUT_OF_RANGE",
                        "Yahoo daily row is outside the requested inclusive [begin, end] interval",
                    )
                if trade_date in seen_dates:
                    raise FreeMarketDataError(
                        "FREE_DATA_DUPLICATE_ROW",
                        f"duplicate Yahoo row for {code} on {trade_date.isoformat()}",
                    )
                seen_dates.add(trade_date)

                open_price = _price(raw_values["Open"], "open")
                high_price = _price(raw_values["High"], "high")
                low_price = _price(raw_values["Low"], "low")
                close_price = _price(raw_values["Close"], "close")
                volume = _volume(raw_values["Volume"])
                _action_value(raw_values["Dividends"], "dividends")
                _action_value(raw_values["Stock Splits"], "stock_splits")
                if (
                    low_price > min(open_price, close_price)
                    or high_price < max(open_price, close_price)
                    or low_price > high_price
                ):
                    raise FreeMarketDataError(
                        "FREE_DATA_OHLC_INVALID",
                        f"Yahoo OHLC range invalid for {code}",
                    )

                result.append(
                    DailyQuote(
                        instrument_id=_instrument_id(f"{code}.{identity[1]}"),
                        symbol=code,
                        name="",
                        trade_date=trade_date,
                        open=open_price,
                        high=high_price,
                        low=low_price,
                        close=close_price,
                        volume=volume,
                        adjustment=AUTO_ADJUSTMENT if adjusted else RAW_ADJUSTMENT,
                        source=YAHOO_FINANCE_SOURCE,
                        provider_id=self.provider_id,
                        provider_contract_id=self.provider_contract_id,
                        upstream=YAHOO_FINANCE_SOURCE,
                        source_available_at=None,
                        raw_row_sha256=canonical_row_sha256(digest_row),
                        # auto_adjust replaces the source prices inside
                        # yfinance; its original prices/factors are unavailable
                        # at this seam. Never label those derived values raw.
                        source_row_json=None if adjusted else json.dumps(
                            digest_row, ensure_ascii=False, sort_keys=True,
                            separators=(",", ":"), allow_nan=False, default=str,
                        ),
                    )
                )

        if not result:
            raise FreeMarketDataError("FREE_DATA_EMPTY", "Yahoo daily response contained no rows")
        return tuple(sorted(result, key=lambda item: (item.instrument_id, item.trade_date)))

    def _decode_worker_rows(
        self,
        payload: Any,
        identities: tuple[tuple[str, str], ...],
        *,
        begin_date: date,
        end_date: date,
        adjusted: bool,
    ) -> tuple[DailyQuote, ...]:
        if not isinstance(payload, list) or not payload:
            raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker rows are invalid.")
        by_symbol = {code: exchange for code, exchange in identities}
        seen: set[tuple[str, date]] = set()
        result: list[DailyQuote] = []
        expected_adjustment = AUTO_ADJUSTMENT if adjusted else RAW_ADJUSTMENT
        required = {
            "instrument_id", "symbol", "name", "trade_date", "open", "high", "low", "close",
            "volume", "adjustment", "source", "provider_id", "provider_contract_id", "upstream",
            "source_available_at", "raw_row_sha256",
        }
        for raw in payload:
            if (
                not isinstance(raw, dict)
                or not required.issubset(raw)
                or not set(raw).issubset(required | {"source_row_json"})
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker row shape is invalid.")
            code = raw.get("symbol")
            exchange = by_symbol.get(code) if isinstance(code, str) else None
            if exchange is None:
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker row symbol is out of scope.")
            try:
                trade_date = _request_date(raw.get("trade_date"), "trade_date")
                open_price = _price(raw.get("open"), "open")
                high_price = _price(raw.get("high"), "high")
                low_price = _price(raw.get("low"), "low")
                close_price = _price(raw.get("close"), "close")
                volume = _volume(raw.get("volume"))
            except FreeMarketDataError as exc:
                raise FreeMarketDataError(
                    "FREE_DATA_WORKER_IPC_INVALID",
                    "Yahoo worker row values are invalid.",
                ) from exc
            if not begin_date <= trade_date <= end_date or (code, trade_date) in seen:
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker row date is invalid.")
            seen.add((code, trade_date))
            if low_price > min(open_price, close_price) or high_price < max(open_price, close_price) or low_price > high_price:
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker OHLC values are invalid.")
            raw_digest = raw.get("raw_row_sha256")
            if (
                raw.get("instrument_id") != _instrument_id(f"{code}.{exchange}")
                or raw.get("name") != ""
                or raw.get("adjustment") != expected_adjustment
                or raw.get("source") != YAHOO_FINANCE_SOURCE
                or raw.get("provider_id") != self.provider_id
                or raw.get("provider_contract_id") != self.provider_contract_id
                or raw.get("upstream") != YAHOO_FINANCE_SOURCE
                or raw.get("source_available_at") is not None
                or not isinstance(raw_digest, str)
                or re.fullmatch(r"[0-9a-f]{64}", raw_digest) is None
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker provenance is invalid.")
            source_row_json = raw.get("source_row_json")
            if source_row_json is not None:
                # Worker IPC must preserve a bounded, whitelisted original
                # SDK row without admitting arbitrary metadata or credentials.
                try:
                    if adjusted or type(source_row_json) is not str or len(source_row_json) > 16384:
                        raise ValueError("source row is unavailable or oversized")
                    source_row = json.loads(source_row_json)
                    if (
                        type(source_row) is not dict
                        or json.dumps(
                            source_row, ensure_ascii=False, sort_keys=True,
                            separators=(",", ":"), allow_nan=False,
                        ) != source_row_json
                        or not set(_REQUIRED_COLUMNS).union({"Date"}).issubset(source_row)
                        or not set(source_row).issubset(set(_COLUMN_NAMES.values()) | {"Date"})
                        or canonical_row_sha256(source_row) != raw_digest
                        or _trade_date(source_row["Date"]) != trade_date
                        or any(
                            _price(source_row[name], name) != expected
                            for name, expected in (
                                ("Open", open_price), ("High", high_price),
                                ("Low", low_price), ("Close", close_price),
                            )
                        )
                        or _volume(source_row["Volume"]) != volume
                    ):
                        raise ValueError("source row does not match normalized quote")
                    for field in ("Dividends", "Stock Splits"):
                        _action_value(source_row[field], field)
                    if "Adj Close" in source_row:
                        _price(source_row["Adj Close"], "Adj Close")
                except (TypeError, ValueError, KeyError, FreeMarketDataError) as exc:
                    raise FreeMarketDataError(
                        "FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker source row is invalid.",
                    ) from exc
            result.append(
                DailyQuote(
                    instrument_id=_instrument_id(f"{code}.{exchange}"),
                    symbol=code,
                    name="",
                    trade_date=trade_date,
                    open=open_price,
                    high=high_price,
                    low=low_price,
                    close=close_price,
                    volume=volume,
                    adjustment=expected_adjustment,
                    source=YAHOO_FINANCE_SOURCE,
                    provider_id=self.provider_id,
                    provider_contract_id=self.provider_contract_id,
                    upstream=YAHOO_FINANCE_SOURCE,
                    source_available_at=None,
                    raw_row_sha256=raw_digest,
                    source_row_json=source_row_json,
                )
            )
        return tuple(sorted(result, key=lambda item: (item.instrument_id, item.trade_date)))

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[DailyQuote, ...]:
        identities = _validated_scope(symbols)
        begin_date = _request_date(begin, "begin")
        end_date = _request_date(end, "end")
        if end_date < begin_date:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "inclusive end must not precede begin")
        yahoo_end_date = _yfinance_end_date(end_date)
        if type(adjusted) is not bool:
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "adjusted must be a boolean")

        if self._injected_client:
            client = self._resolve_client()
            return self._fetch_daily_in_process(
                identities,
                begin_date=begin_date,
                end_date=end_date,
                adjusted=adjusted,
                client=client,
                guarded_session=False,
            )

        try:
            installed_version = metadata.version("yfinance")
        except metadata.PackageNotFoundError as exc:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_MISSING",
                "install the existing optional yfinance dependency",
            ) from exc
        if installed_version != YFINANCE_VERSION:
            raise FreeMarketDataError(
                "FREE_DATA_CLIENT_VERSION_MISMATCH",
                f"expected yfinance {YFINANCE_VERSION}, got {installed_version}",
            )
        request = {
            "protocol": _YAHOO_WORKER_PROTOCOL_VERSION,
            "symbols": [f"{code}.{exchange}" for code, exchange in identities],
            "begin": begin_date.isoformat(),
            "end": end_date.isoformat(),
            "adjusted": adjusted,
            "timeout_seconds": self._timeout_seconds,
            "operation_timeout_seconds": self._operation_timeout_seconds,
        }
        self._last_request_trace = None
        payload = _run_yahoo_worker(request, self._operation_timeout_seconds)
        worker_tickers = tuple(_yahoo_symbol(identity) for identity in identities)
        self._last_request_trace = _validate_worker_trace(payload.get("trace"), worker_tickers)
        if payload["status"] == "error":
            error = payload.get("error")
            if not isinstance(error, dict):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker error is invalid.")
            code = error.get("code")
            message = error.get("message")
            if (
                not isinstance(code, str)
                or re.fullmatch(r"[A-Z][A-Z0-9_]{2,80}", code) is None
                or not isinstance(message, str)
                or len(message) > 512
            ):
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "Yahoo worker error fields are invalid.")
            raise FreeMarketDataError(code, message)
        return self._decode_worker_rows(
            payload.get("rows"),
            identities,
            begin_date=begin_date,
            end_date=end_date,
            adjusted=adjusted,
        )


__all__ = [
    "AUTO_ADJUSTMENT",
    "RAW_ADJUSTMENT",
    "YAHOO_FINANCE_SOURCE",
    "YFINANCE_PROVIDER_CONTRACT_ID",
    "YFINANCE_PROVIDER_ID",
    "YFINANCE_VERSION",
    "YahooFinanceAshareProvider",
]
