"""Backtest history providers: fetch/fallback/replay over the B1 cache.

Provider layer of contract C2 (PLAN.md contract-2 history data service
fetch/cache/fallback).  This module owns exactly two protocol surfaces:

- fetch_daily -- startup replenishment.  Rows come from the real free
  sources (efinance/AKShare) through the existing pinned transports in
  free_market_data.py / akshare_free_market_data.py; every successful row
  is written to the B1 BacktestHistoryCache (append/merge, never
  overwriting an earlier successful bar).  On network failure/timeout the
  read path falls back to a physically read-only cache view and annotates
  gaps faithfully (CACHE_FALLBACK/UNCOVERED/NO_EVENT_CANDIDATE).  It raises
  BACKTEST_DATA_GAP only for the decidable pair covered=False AND
  cache_empty=True.  Prices are never fabricated for a gap day.

- replay_view -- backward-compatible date-only cache read, hard sliced to
  date <= as_of_date.  It does not claim a first-received cutoff.
- replay_view_as_known_at -- strict replay over verified historical-fetch
  receipts, selecting the latest version acquired by an explicit timestamp
  and enforcing the existing daily publication policy.  Missing receipt
  evidence is excluded.  Source availability, revision, rights, and Paper
  qualification remain separate and are not inferred by this local cutoff.

provider_id is stamped truthfully from the configured source
(EFINANCE/AKSHARE) and adjust (raw/qfq) is passed through verbatim into
the cache key.  Enum violations fail closed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import importlib.metadata
from functools import partial
from typing import Any, Callable, Iterable, Mapping

from aq_next.data import free_market_data as _fmd
from aq_next.data.backtest_history_cache import (
    ADJUST_VALUES,
    PROVIDER_IDS,
    BacktestHistoryCache,
    BacktestHistoryCacheError,
    _valid_iso8601,
    _validate_adjust,
    _validate_date_value,
    _validate_range,
    _validate_symbol,
)
from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    cache_row_set_sha256,
    canonical_source_rows_bytes,
)

PAPER_DATA_FUTURE_LEAK = "PAPER_DATA_FUTURE_LEAK"
BACKTEST_DATA_GAP = "BACKTEST_DATA_GAP"

ROW_FIELDS = (
    "date", "open", "high", "low", "close", "volume", "amount",
    "provider_id", "fetched_at",
)

_AKSHARE_VERSION = "1.18.95"
_AKSHARE_TIMEOUT_SECONDS = 5
_RECEIPT_ADAPTER_VERSION = "aqn-backtest-history-source-adapter/1"
_AKSHARE_CONTRACT_ID = "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"


class BacktestHistoryProviderError(RuntimeError):
    """Internal provider failure with a stable machine-readable code.

    These codes are provider-internal (style of the B1 storage codes); they
    are not entries of the PLAN refusal word list.
    """

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


class BacktestHistoryDataGapError(ValueError):
    """BACKTEST_DATA_GAP: requested range has no rows and the cache is empty.

    Raised only for the decidable pair covered=False AND cache_empty=True
    (contract C2 errors); the upper layer maps it to the HTTP refusal.
    """

    code = BACKTEST_DATA_GAP

    def __init__(self, message: str = "") -> None:
        super().__init__(
            f"{BACKTEST_DATA_GAP}: {message}" if message else BACKTEST_DATA_GAP
        )
        self.code = BACKTEST_DATA_GAP


@dataclass(frozen=True)
class FutureLeakMarker:
    """Decidable marker for an out-of-bounds replay_view attempt.

    Rows are never leaked; the marker only records that the request reached
    past the as-of boundary so the upper layer can refuse with
    ValueError(PAPER_DATA_FUTURE_LEAK) and let the HTTP layer map the code.
    """

    as_of_date: str
    cutoff: str
    requested_begin_date: str
    requested_end_date: str
    code: str = PAPER_DATA_FUTURE_LEAK

    def __bool__(self) -> bool:
        return True


def _parse_window(window: Any) -> tuple[str, str] | None:
    if window is None:
        return None
    if isinstance(window, Mapping):
        begin, end = window.get("begin_date"), window.get("end_date")
    elif isinstance(window, (tuple, list)) and len(window) == 2:
        begin, end = window[0], window[1]
    else:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_WINDOW_INVALID", repr(window)
        )
    begin = _validate_date_value(begin, "window.begin_date")
    end = _validate_date_value(end, "window.end_date")
    if begin > end:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_WINDOW_INVALID", begin + " > " + end
        )
    return begin, end


def _now_value(clock: Callable[[], Any] | None) -> str:
    if clock is None:
        return datetime.now().astimezone().isoformat()
    value = clock()
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, str) and _valid_iso8601(value):
        return value
    raise BacktestHistoryProviderError(
        "BACKTEST_HISTORY_PROVIDER_CLOCK_INVALID", repr(value)
    )


def _non_negative_number(value: Any, field: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_ROW_INVALID", field
        )
    try:
        number = float(str(value).strip())
    except ValueError as exc:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_ROW_INVALID", field
        ) from exc
    if number != number or number in (float("inf"), float("-inf")) or number < 0:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_ROW_INVALID", field
        )
    return number


def _project_row(row: Mapping[str, Any]) -> dict[str, Any]:
    missing = [field for field in ROW_FIELDS if field not in row]
    if missing:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_ROW_INVALID", ",".join(missing)
        )
    return {field: row[field] for field in ROW_FIELDS}


def _classify_failure(exc: Exception) -> str:
    if isinstance(exc, _fmd.FreeMarketDataError):
        return exc.code
    return type(exc).__name__


def _is_empty_response(exc: Exception) -> bool:
    return (
        isinstance(exc, _fmd.FreeMarketDataError)
        and exc.code == "FREE_DATA_EMPTY"
    )


def _default_efinance_transport() -> Any:
    """The pinned efinance wire contract (TLS-verified, project-owned)."""
    try:
        version = importlib.metadata.version("efinance")
    except importlib.metadata.PackageNotFoundError as exc:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_CLIENT_MISSING", "efinance"
        ) from exc
    if version != _fmd.EFINANCE_VERSION:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_CLIENT_VERSION_MISMATCH",
            f"expected {_fmd.EFINANCE_VERSION}, got {version}",
        )
    return _fmd._VerifiedEastmoneyHistoryClient()


def _default_akshare_transport() -> Callable[..., Any]:
    """The pinned AKShare Tencent daily function, version-gated."""
    try:
        version = importlib.metadata.version("akshare")
    except importlib.metadata.PackageNotFoundError as exc:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_CLIENT_MISSING", "akshare"
        ) from exc
    if version != _AKSHARE_VERSION:
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_CLIENT_VERSION_MISMATCH",
            f"expected {_AKSHARE_VERSION}, got {version}",
        )
    import akshare as client

    from aq_next.data.market_transport import call_akshare_market

    return partial(call_akshare_market, client.stock_zh_a_hist_tx)


class BacktestHistoryProvider:
    """One source binding (EFINANCE or AKSHARE) over one backtest profile cache."""

    def __init__(
        self,
        cache: BacktestHistoryCache,
        *,
        source: str,
        transport: Any = None,
        clock: Callable[[], Any] | None = None,
        configured_settings: Any = None,
        configured_adapter_factory: Callable[..., Any] | None = None,
    ) -> None:
        if source not in PROVIDER_IDS:
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_SOURCE_INVALID", repr(source)
            )
        if not isinstance(cache, BacktestHistoryCache):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_CACHE_INVALID", repr(type(cache))
            )
        self._cache = cache
        self._source = source
        self._transport = transport
        self._clock = clock
        self._configured_settings = configured_settings
        self._configured_adapter_factory = configured_adapter_factory
        self._skipped_rows: list[dict[str, str]] = []
        self._source_capture: dict[str, Any] | None = None
        # Ranges already replenished online this session: a repeated fetch of
        # the same (symbol, adjust, begin, end) is served from the cache and
        # must not re-hit the network (append/merge already made it durable).
        self._fetched_ranges: set[tuple[str, str, str, str]] = set()

    @property
    def source(self) -> str:
        return self._source

    @property
    def provider_id(self) -> str:
        return self._source

    # -- fetch (startup replenishment) ----------------------------------------

    def fetch_daily(
        self,
        symbol: str,
        begin_date: str,
        end_date: str,
        adjust: str,
        *,
        expected_dates: Iterable[str] | None = None,
        refresh: bool = False,
    ) -> dict[str, Any]:
        """Replenish one symbol range from the real source, then read back.

        refresh=True forces a network attempt even when this exact range was
        already replenished (used to refill or to exercise the offline
        fallback deliberately); the default serves an already-fetched range
        from the cache without a duplicate request.
        """
        symbol = _validate_symbol(symbol)
        if self._source == "AKSHARE" and _fmd._symbol_identity(symbol)[1] == "BJ":
            raise BacktestHistoryProviderError("AKSHARE_BSE_HISTORY_UNSUPPORTED")
        adjust = _validate_adjust(adjust)
        begin, end = _validate_range(begin_date, end_date)
        key = (symbol, adjust, begin, end)
        if not refresh and key in self._fetched_ranges:
            return self._cache_read_result(
                symbol, begin, end, adjust, expected_dates,
                source="CACHE_ONLY", fallback=False, provider_error=None,
            )
        if self._source in {"TUSHARE", "IFIND"}:
            return self._fetch_configured_daily(
                symbol, begin, end, adjust, expected_dates, key,
                refresh=refresh,
            )
        raw_rows: list[dict[str, Any]] | None
        failure: str | None
        fetch_error: Exception | None = None
        try:
            self._source_capture = None
            raw_rows = self._fetch_online(symbol, begin, end, adjust)
            failure = None
        except Exception as exc:  # noqa: BLE001 - classified below, never silent
            fetch_error = exc
            if _is_empty_response(exc):
                raw_rows, failure = [], None
            else:
                raw_rows, failure = None, _classify_failure(exc)
        receipt = self._build_source_receipt(
            symbol, begin, end, adjust, raw_rows, fetch_error,
        )
        if raw_rows is not None:
            return self._online_result(
                symbol, begin, end, adjust, raw_rows, expected_dates, key, receipt
            )
        receipt_write = self._cache.write_historical_fetch(receipt)
        return self._fallback_result(
            symbol, begin, end, adjust, expected_dates, failure,
            source_receipt=receipt_write,
        )

    def _fetch_configured_daily(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        expected_dates: Iterable[str] | None,
        key: tuple[str, str, str, str],
        *,
        refresh: bool,
    ) -> dict[str, Any]:
        """Use the deferred owner adapter for one raw configured-source range."""
        from aq_next.data.configured_history import (
            ConfiguredHistoryError,
            fetch_configured_history_range_rows,
            write_configured_history_result,
        )

        if adjust != "raw":
            raise BacktestHistoryProviderError(
                self._source + "_ADJUST_UNSUPPORTED",
            )
        expected_values = tuple(expected_dates) if expected_dates is not None else None
        if self._source == "IFIND":
            # The current owner contract does not verify daily volume or
            # amount. Stop before even a complete-cache fast path so cached
            # IFIND rows cannot appear qualified and no known unsupported
            # request is sent upstream. Reuse the configured source's exact
            # canonical exchange mapping for the more specific Beijing gap.
            try:
                from aq_next.data.configured_history import _canonical_symbol

                canonical_symbol, _ = _canonical_symbol(symbol)
                failure = (
                    "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"
                    if canonical_symbol.endswith(".BJ")
                    else "IFIND_VOLUME_AMOUNT_UNVERIFIED"
                )
            except ConfiguredHistoryError as exc:
                failure = exc.code
            # Old cache rows have no stronger unit contract than this source.
            # Keep their bytes untouched, but do not expose them as coverage.
            expected = sorted({
                _validate_date_value(day, "expected_date") for day in (expected_values or ())
                if begin <= day <= end
            })
            return {
                "symbol": symbol, "adjust": adjust, "begin_date": begin, "end_date": end,
                "rows": [], "gaps": [
                    {"symbol": symbol, "date": day, "reason": "UNCOVERED"} for day in expected
                ],
                "covered": False, "cache_empty": True, "source": "CACHE_ONLY",
                "fallback": True, "provider_error": failure, "write": None,
                "source_receipt": self._cache.read_ifind_source_evidence_summary(symbol, begin, end),
            }
        cached = self._cache.read_daily_bars(symbol, begin, end, adjust)
        if cached and not refresh:
            # A cache hit is complete only relative to the caller's known
            # trading dates. Keep the historical fast path when the caller
            # supplied no expected-date contract, but refill known local gaps.
            complete_for_expected = True
            if expected_values is not None:
                cached_view = self._cache.read_view(
                    symbol, begin, end, adjust,
                    expected_dates=expected_values,
                )
                complete_for_expected = not cached_view["gaps"]
        else:
            complete_for_expected = False
        if cached and not refresh and complete_for_expected:
            self._fetched_ranges.add(key)
            return self._cache_read_result(
                symbol, begin, end, adjust, expected_values,
                source="CACHE_ONLY", fallback=False, provider_error=None,
            )
        settings = self._configured_settings
        if settings is None:
            from aq_next.data.source_settings import DataSourceSettings

            settings = DataSourceSettings(
                self._cache.profile_lease.profile_root,
                profile_lease=self._cache.profile_lease,
            )
        try:
            result = fetch_configured_history_range_rows(
                provider_id=self._source,
                symbol=symbol,
                start=begin,
                end=end,
                adjust=adjust,
                settings=settings,
                adapter_factory=self._configured_adapter_factory,
                clock=self._clock,
            )
        except ConfiguredHistoryError as exc:
            # Adapter messages may contain credential-bearing response data;
            # the helper exports only stable codes. Keep an adapter outage
            # local to this symbol/range and return this provider partition's
            # physically read-only cache view with its gaps annotated.
            return self._fallback_result(
                symbol, begin, end, adjust, expected_values, exc.code,
                allow_empty_cache=True,
            )
        if self._source == "IFIND":
            status = result.get("source", {}).get("status")
            if status == "UNSUPPORTED_CODE_MAPPING":
                failure = "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"
            elif status == "IFIND_NO_DATA" or status == "NO_DATA":
                failure = "IFIND_DATA_EMPTY"
            elif type(status) is str and status.startswith("IFIND_"):
                failure = status
            elif any(
                row.get("volume") is None or row.get("amount") is None
                for row in result["rows"]
            ):
                failure = "IFIND_VOLUME_AMOUNT_UNVERIFIED"
            else:
                failure = None
            if failure is not None:
                return self._fallback_result(
                    symbol, begin, end, adjust, expected_values, failure,
                    allow_empty_cache=True,
                )
        rows = result["rows"]
        try:
            recorded = write_configured_history_result(self._cache, result, cache_symbol=symbol)
        except ConfiguredHistoryError as exc:
            raise BacktestHistoryProviderError(exc.code) from None
        write = recorded["write"]
        if write["rejected"]:
            raise BacktestHistoryProviderError(
                "CONFIGURED_HISTORY_CACHE_WRITE_INVALID",
            )
        expected = list(expected_values or ())
        expected.extend(row["date"] for row in rows)
        expected.extend(
            item["date"]
            for item in result["missing"]
            if type(item) is dict and type(item.get("date")) is str
        )
        self._cache.update_coverage(
            symbol, expected_dates=expected, provider_id=self._source,
        )
        self._fetched_ranges.add(key)
        return self._cache_read_result(
            symbol, begin, end, adjust, expected_values,
            source="NETWORK" if write["written"] else "CACHE_MIXED",
            fallback=False, provider_error=None, write=write,
            source_receipt={
                "provider_id": result["source"]["provider_id"],
                "provider_contract_id": result["source"]["contract_id"],
                "upstream": result["source"]["upstream"],
                "retrieved_at": result["source"]["retrieved_at"],
                "paper_data_eligible": False,
                **({
                    "response_evidence": result["source"]["response_evidence"],
                    "receipts": recorded["source_receipts"],
                } if self._source == "TUSHARE" else {}),
            },
        )

    def _build_source_receipt(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        rows: list[dict[str, Any]] | None,
        error: Exception | None,
    ) -> HistoricalSourceFetchReceipt:
        code, exchange = _fmd._symbol_identity(symbol)
        capture = self._source_capture or {}
        source_row_hashes = capture.get("source_row_hashes", {})
        row_dates = tuple(row["date"] for row in (rows or ()))
        row_hashes = tuple(
            source_row_hashes.get(day) for day in row_dates
        ) if rows else ()
        if rows and any(item is None for item in row_hashes):
            # A provider row must retain a hash of the source-shaped row it
            # was parsed from. Missing mapping is a contract error, not a
            # replacement with the normalized cache row.
            raise BacktestHistoryProviderError("BACKTEST_HISTORY_SOURCE_ROW_BINDING_MISSING")
        outcome = "SUCCESS" if rows else "EMPTY_RESPONSE" if rows == [] and error is None else None
        if error is not None and _is_empty_response(error):
            outcome = "EMPTY_RESPONSE"
        elif error is not None:
            status = capture.get("http_status")
            error_code = getattr(error, "code", type(error).__name__)
            if status in {401, 403}:
                outcome = "PERMISSION_DENIED"
            elif type(status) is int and status >= 400:
                outcome = "HTTP_ERROR"
            elif error_code == "FREE_DATA_DATE_OUT_OF_RANGE":
                outcome = "OUT_OF_RANGE_RESPONSE"
            elif error_code in {
                "FREE_DATA_SCHEMA_CHANGED", "FREE_DATA_SECURITY_MISMATCH",
                "FREE_DATA_DATE_INVALID", "FREE_DATA_DUPLICATE_ROW",
            }:
                outcome = "SCHEMA_ERROR"
            elif capture.get("evidence_bytes") is not None:
                outcome = "PARSE_ERROR"
            else:
                outcome = "TRANSPORT_ERROR"
        if outcome is None:
            outcome = "TRANSPORT_ERROR"
        evidence_kind = capture.get("evidence_kind", "NO_RESPONSE_BYTES")
        evidence_bytes = capture.get("evidence_bytes")
        if evidence_kind == "NO_RESPONSE_BYTES" and rows is not None:
            # Injected or SDK-backed transports do not expose HTTP wire bytes.
            # Preserve their exact source-shaped row projection with an honest
            # evidence label instead of calling it a raw response body.
            raw_rows = capture.get("source_rows", [])
            evidence_bytes = canonical_source_rows_bytes(raw_rows)
            evidence_kind = "SDK_CANONICAL_ROW_BYTES"
        if evidence_kind == "NO_RESPONSE_BYTES" and outcome == "EMPTY_RESPONSE" and self._source == "AKSHARE":
            evidence_bytes = canonical_source_rows_bytes([])
            evidence_kind = "SDK_CANONICAL_ROW_BYTES"
        query = capture.get("query") or {
            "provider_call": self._source,
            "symbol": symbol,
            "begin_date": begin,
            "end_date": end,
            "adjustment": adjust,
        }
        started = capture.get("acquired_at_start") or _now_value(self._clock)
        ended = capture.get("acquired_at_end") or _now_value(self._clock)
        try:
            return HistoricalSourceFetchReceipt.create(
                provider_id=self._source,
                provider_contract_id=(
                    _fmd.EFINANCE_PROVIDER_ID if self._source == "EFINANCE" else _AKSHARE_CONTRACT_ID
                ),
                adapter_version=_RECEIPT_ADAPTER_VERSION,
                upstream=(
                    _fmd._EASTMONEY_HISTORY_URL if self._source == "EFINANCE" else "TENCENT"
                ),
                symbol=symbol,
                instrument_id=f"CN.{exchange}.{code}",
                begin_date=begin,
                end_date=end,
                adjustment=adjust,
                query=query,
                outcome=outcome,
                acquired_at_start=started,
                acquired_at_end=ended,
                evidence_kind=evidence_kind,
                evidence_bytes=evidence_bytes,
                http_status=capture.get("http_status"),
                source_available_at=None,
                source_revision_id=None,
                row_dates=row_dates,
                source_row_sha256=row_hashes,
                normalized_row_set_sha256=(
                    cache_row_set_sha256(rows, symbol=symbol, adjustment=adjust)
                    if rows else None
                ),
                error_code=(
                    getattr(error, "code", type(error).__name__) if error is not None else None
                ),
                error_type=(type(error).__name__ if error is not None else None),
            )
        except HistoricalSourceReceiptError as exc:
            raise BacktestHistoryProviderError(exc.code) from exc

    def _finish_capture(
        self,
        capture: dict[str, Any],
        source_rows: list[Mapping[str, Any]],
        *,
        transport: Any = None,
        allow_sdk_evidence: bool = True,
    ) -> None:
        if transport is not None:
            actual = getattr(transport, "last_fetch", None)
            if isinstance(actual, Mapping):
                capture.update({
                    "query": {
                        "url": actual.get("upstream"),
                        "params": actual.get("query"),
                        "parser": "eastmoney-kline-map/1",
                    },
                    "acquired_at_start": actual.get("acquired_at_start") or capture["acquired_at_start"],
                    "acquired_at_end": actual.get("acquired_at_end") or _now_value(self._clock),
                    "evidence_kind": actual.get("evidence_kind", "NO_RESPONSE_BYTES"),
                    "evidence_bytes": actual.get("evidence_bytes"),
                    "http_status": actual.get("http_status"),
                    "transport_error_type": actual.get("error_type"),
                })
        try:
            source_bytes = canonical_source_rows_bytes(source_rows)
            capture["source_rows"] = [dict(row) for row in source_rows]
            capture["source_row_hashes"] = {
                str(row.get("日期"))[:10]: hashlib.sha256(
                    canonical_source_rows_bytes([row])
                ).hexdigest()
                for row in source_rows
                if row.get("日期") is not None
            }
            if allow_sdk_evidence and capture.get("evidence_kind") == "NO_RESPONSE_BYTES":
                capture["evidence_kind"] = "SDK_CANONICAL_ROW_BYTES"
                capture["evidence_bytes"] = source_bytes
        except HistoricalSourceReceiptError:
            # The parser will classify the malformed provider rows. Do not
            # stringify arbitrary objects as source evidence.
            capture["source_rows"] = []
            capture["source_row_hashes"] = {}
        capture["acquired_at_end"] = capture.get("acquired_at_end") or _now_value(self._clock)
        self._source_capture = capture

    def _fetch_online(
        self, symbol: str, begin: str, end: str, adjust: str
    ) -> list[dict[str, Any]]:
        if self._source == "EFINANCE":
            return self._fetch_efinance(symbol, begin, end, adjust)
        return self._fetch_akshare(symbol, begin, end, adjust)

    def _fetch_efinance(
        self, symbol: str, begin: str, end: str, adjust: str
    ) -> list[dict[str, Any]]:
        code, _exchange = _fmd._symbol_identity(symbol)
        api_begin = _fmd._api_date(begin, "begin_date")
        api_end = _fmd._api_date(end, "end_date")
        first_day, last_day = date.fromisoformat(begin), date.fromisoformat(end)
        call = {
            "quote_id": _fmd._quote_id(code), "beg": api_begin, "end": api_end,
            "klt": 101, "fqt": 1 if adjust == "qfq" else 0,
            "suppress_error": False, "use_id_cache": True, "quote_id_mode": True,
        }
        capture: dict[str, Any] = {
            "query": {"provider_call": call, "parser": "eastmoney-kline-map/1"},
            "acquired_at_start": _now_value(self._clock),
            "acquired_at_end": None,
            "evidence_kind": "NO_RESPONSE_BYTES",
            "evidence_bytes": None,
            "http_status": None,
            "source_rows": [],
            "source_row_hashes": {},
        }
        self._source_capture = capture
        transport = self._transport
        if transport is None:
            try:
                transport = _default_efinance_transport()
            except Exception:
                self._finish_capture(capture, [], allow_sdk_evidence=False)
                raise
        try:
            frame = transport.stock.get_quote_history(
                call["quote_id"],
                **{key: value for key, value in call.items() if key != "quote_id"},
            )
        except Exception:
            self._finish_capture(capture, [], transport=transport, allow_sdk_evidence=False)
            raise
        try:
            source_rows = list(_fmd._frames(frame))
        except Exception:
            self._finish_capture(capture, [], transport=transport, allow_sdk_evidence=False)
            raise
        self._finish_capture(capture, source_rows, transport=transport)
        return self._parse_efinance_rows(code, frame, first_day, last_day)

    def _parse_efinance_rows(
        self,
        code: str,
        frame: Any,
        first_day: date,
        last_day: date,
    ) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        for raw in _fmd._frames(frame):
            response_code = str(_fmd._value(raw, "股票代码", "股票代码 ")).strip().zfill(6)
            if response_code != code:
                # A response carrying an unrequested identity is a wire
                # contract break, not a bad day: abort the whole response.
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_SECURITY_MISMATCH", "unrequested symbol in response"
                )
            response_date = str(_fmd._value(raw, "日期")).strip()
            if _fmd._DAILY_DATE.fullmatch(response_date) is None:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_DATE_INVALID", "daily response date is invalid"
                )
            day = date.fromisoformat(response_date)
            if not first_day <= day <= last_day:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_DATE_OUT_OF_RANGE", response_date
                )
            if response_date in seen:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_DUPLICATE_ROW", f"duplicate {code} {response_date}"
                )
            seen.add(response_date)
            try:
                row = self._efinance_bar(raw, response_date)
            except _fmd.FreeMarketDataError as exc:
                # Per-row value problem (bad close/volume/OHLC): skip this
                # day explicitly -- the cache write summary reports it in
                # "rejected", the response-level contract stays intact.
                self._skipped_rows.append(
                    {"date": response_date, "reason": exc.code}
                )
                continue
            rows.append(row)
        if not rows:
            if seen:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_VALUE_INVALID", "daily response contained no valid rows"
                )
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_EMPTY", "daily response contained no rows"
            )
        return rows

    def _efinance_bar(self, raw: Mapping[str, Any], response_date: str) -> dict[str, Any]:
        open_price = _fmd._decimal(_fmd._value(raw, "开盘"), "open")
        high_price = _fmd._decimal(_fmd._value(raw, "最高"), "high")
        low_price = _fmd._decimal(_fmd._value(raw, "最低"), "low")
        close_price = _fmd._decimal(_fmd._value(raw, "收盘", " 收盘"), "close")
        volume = _fmd._volume(_fmd._value(raw, "成交量")) * 100
        amount = _non_negative_number(_fmd._value(raw, "成交额"), "amount")
        _validate_ohlc(open_price, high_price, low_price, close_price, response_date)
        return {
            "date": response_date,
            "open": float(open_price),
            "high": float(high_price),
            "low": float(low_price),
            "close": float(close_price),
            "volume": float(volume),
            "amount": amount,
        }

    def _fetch_akshare(
        self, symbol: str, begin: str, end: str, adjust: str
    ) -> list[dict[str, Any]]:
        code, exchange = _fmd._symbol_identity(symbol)
        if exchange == "BJ":
            raise _fmd.FreeMarketDataError(
                "AKSHARE_BSE_HISTORY_UNSUPPORTED",
                "the registered Tencent daily adapter has no Beijing source mapping",
            )
        ak_symbol = ("sh" if exchange == "SH" else "sz") + code
        call = {
            "symbol": ak_symbol,
            "start_date": _fmd._api_date(begin, "begin_date"),
            "end_date": _fmd._api_date(end, "end_date"),
            "adjust": "qfq" if adjust == "qfq" else "",
            "timeout": _AKSHARE_TIMEOUT_SECONDS,
        }
        capture: dict[str, Any] = {
            "query": {"provider_call": call, "parser": "akshare-tencent-daily-frame/1"},
            "acquired_at_start": _now_value(self._clock),
            "acquired_at_end": None,
            "evidence_kind": "NO_RESPONSE_BYTES",
            "evidence_bytes": None,
            "http_status": None,
            "source_rows": [],
            "source_row_hashes": {},
        }
        self._source_capture = capture
        transport = self._transport
        if transport is None:
            try:
                transport = _default_akshare_transport()
            except Exception:
                self._finish_capture(capture, [], allow_sdk_evidence=False)
                raise
        try:
            frame = transport(**call)
        except Exception:
            self._finish_capture(capture, [], allow_sdk_evidence=False)
            raise
        if frame is None or getattr(frame, "empty", True):
            source_rows: list[Mapping[str, Any]] = []
        else:
            try:
                source_rows = list(frame.to_dict(orient="records"))
            except Exception:
                self._finish_capture(capture, [], allow_sdk_evidence=False)
                raise
        capture["query"] = {"provider_call": call, "parser": "akshare-tencent-daily-frame/1"}
        try:
            capture["source_rows"] = [dict(row) for row in source_rows]
            capture["source_row_hashes"] = {
                str(row.get("date"))[:10]: hashlib.sha256(
                    canonical_source_rows_bytes([row])
                ).hexdigest()
                for row in source_rows
                if row.get("date") is not None
            }
            capture["evidence_kind"] = "SDK_CANONICAL_ROW_BYTES"
            capture["evidence_bytes"] = canonical_source_rows_bytes(source_rows)
        except HistoricalSourceReceiptError:
            capture["source_rows"] = []
            capture["source_row_hashes"] = {}
            capture["evidence_kind"] = "NO_RESPONSE_BYTES"
            capture["evidence_bytes"] = None
        capture["acquired_at_end"] = _now_value(self._clock)
        self._source_capture = capture
        if frame is None or getattr(frame, "empty", True):
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_EMPTY", "AKShare Tencent daily response contained no rows"
            )
        first_day, last_day = date.fromisoformat(begin), date.fromisoformat(end)
        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        for raw in frame.to_dict(orient="records"):
            response_date = str(raw["date"])[:10]
            day = date.fromisoformat(response_date)
            if not first_day <= day <= last_day:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_DATE_OUT_OF_RANGE", response_date
                )
            if response_date in seen:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_DUPLICATE_ROW", f"duplicate {code} {response_date}"
                )
            seen.add(response_date)
            try:
                open_price = _fmd._decimal(raw["open"], "open")
                high_price = _fmd._decimal(raw["high"], "high")
                low_price = _fmd._decimal(raw["low"], "low")
                close_price = _fmd._decimal(raw["close"], "close")
                volume = _fmd._volume(raw["volume"])
                amount = _non_negative_number(raw["amount"], "amount")
                _validate_ohlc(open_price, high_price, low_price, close_price, response_date)
            except _fmd.FreeMarketDataError as exc:
                # Per-row value problem: skip this day explicitly (recorded
                # in the write summary), never fabricate a replacement.
                self._skipped_rows.append(
                    {"date": response_date, "reason": exc.code}
                )
                continue
            rows.append({
                "date": response_date,
                "open": float(open_price),
                "high": float(high_price),
                "low": float(low_price),
                "close": float(close_price),
                "volume": float(volume),
                "amount": amount,
            })
        if not rows:
            if seen:
                raise _fmd.FreeMarketDataError(
                    "FREE_DATA_VALUE_INVALID", "AKShare response contained no valid rows"
                )
            raise _fmd.FreeMarketDataError(
                "FREE_DATA_EMPTY", "AKShare Tencent daily response contained no rows"
            )
        return rows

    def _online_result(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        raw_rows: list[dict[str, Any]],
        expected_dates: Iterable[str] | None,
        key: tuple[str, str, str, str],
        receipt: HistoricalSourceFetchReceipt,
    ) -> dict[str, Any]:
        fetched_at = _now_value(self._clock)
        stamped = [
            dict(row, provider_id=self._source, fetched_at=fetched_at)
            for row in raw_rows
        ]
        receipt_write = self._cache.write_historical_fetch(receipt, stamped)
        write = receipt_write["write"]
        self._fetched_ranges.add(key)
        # Parser-skipped rows are recorded next to cache-rejected rows; the
        # caller sees every dropped day with an explicit reason.
        for offset, skip in enumerate(self._skipped_rows):
            write["rejected"].append({"index": write["total"] + offset,
                                      "reason": skip["reason"] + ":" + skip["date"]})
        self._skipped_rows = []
        if write["written"] > 0:
            source = "NETWORK"
        else:
            source = "CACHE_MIXED"
        return self._cache_read_result(
            symbol, begin, end, adjust, expected_dates,
            source=source, fallback=False, provider_error=None, write=write,
            source_receipt={key: value for key, value in receipt_write.items() if key != "write"},
        )

    def _fallback_result(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        expected_dates: Iterable[str] | None,
        failure: str,
        *,
        source_receipt: Mapping[str, Any] | None = None,
        allow_empty_cache: bool = False,
    ) -> dict[str, Any]:
        # Offline fallback: physically read-only cache view, gaps annotated.
        read_only: BacktestHistoryCache | None
        try:
            read_only = BacktestHistoryCache(
                self._cache.path,
                profile_lease=self._cache.profile_lease,
                read_only=True,
            )
        except BacktestHistoryCacheError as exc:
            if exc.code != "BACKTEST_HISTORY_CACHE_MISSING":
                raise
            read_only = None
        if read_only is None:
            expected = sorted({
                _validate_date_value(day, "expected_date")
                for day in (expected_dates or ())
                if begin <= day <= end
            })
            view: dict[str, Any] = {
                "symbol": symbol,
                "adjust": adjust,
                "begin_date": begin,
                "end_date": end,
                "rows": [],
                "gaps": [
                    {"symbol": symbol, "date": day, "reason": "UNCOVERED"}
                    for day in expected
                ],
                "covered": False,
                "cache_empty": True,
            }
        else:
            try:
                view = read_only.read_view(
                    symbol, begin, end, adjust,
                    expected_dates=expected_dates, fallback=True,
                )
            finally:
                read_only.close()
        result = dict(view)
        result["rows"] = [_project_row(row) for row in view["rows"]]
        result["source"] = "CACHE_ONLY"
        result["fallback"] = True
        result["provider_error"] = failure
        result["write"] = None
        result["source_receipt"] = dict(source_receipt) if source_receipt is not None else None
        if not allow_empty_cache:
            self._raise_if_uncovered(result)
        return result

    def _cache_read_result(
        self,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        expected_dates: Iterable[str] | None,
        *,
        source: str,
        fallback: bool,
        provider_error: str | None,
        write: dict[str, Any] | None = None,
        source_receipt: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        view = self._cache.read_view(
            symbol, begin, end, adjust, expected_dates=expected_dates
        )
        result = dict(view)
        result["rows"] = [_project_row(row) for row in view["rows"]]
        result["source"] = source
        result["fallback"] = fallback
        result["provider_error"] = provider_error
        result["write"] = write
        result["source_receipt"] = dict(source_receipt) if source_receipt is not None else None
        self._raise_if_uncovered(result)
        return result

    @staticmethod
    def _raise_if_uncovered(result: Mapping[str, Any]) -> None:
        if not result["covered"] and result["cache_empty"]:
            raise BacktestHistoryDataGapError(
                f"{result['symbol']} {result['begin_date']}..{result['end_date']}"
                " has no rows and the cache is empty"
            )

    # -- backward-compatible date-only replay --------------------------------

    def replay_view(
        self,
        symbol: str,
        as_of_date: str,
        window: Any = None,
        *,
        adjust: str = "raw",
        expected_dates: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Read ordinary cache data, hard sliced to date <= as_of_date.

        This compatibility method does not enforce first-received timing;
        use ``replay_view_as_known_at`` for receipt-backed replay.
        """
        return self._replay_view(
            symbol, as_of_date, window, adjust=adjust,
            expected_dates=expected_dates, observation_replay=False,
        )

    def replay_view_as_known_at(
        self,
        symbol: str,
        knowledge_cutoff: str,
        window: Any = None,
        *,
        adjust: str = "raw",
        expected_dates: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Replay only evidence-backed row versions received by a timestamp.

        The local acquisition timestamp is a conservative knowledge bound;
        it does not establish when the publisher first made a value
        available, source revision identity, data rights, or Paper
        qualification.  ``replay_view`` keeps its older date-only contract.
        """
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        if not _valid_iso8601(knowledge_cutoff):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID",
                "knowledge_cutoff",
            )
        try:
            knowledge_at = datetime.fromisoformat(
                knowledge_cutoff.replace("Z", "+00:00")
            )
            if knowledge_at.tzinfo is None or knowledge_at.utcoffset() is None:
                raise ValueError
            knowledge_at = knowledge_at.astimezone(timezone.utc)
        except (AttributeError, TypeError, ValueError, OverflowError):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID",
                "knowledge_cutoff",
            ) from None
        if self._source == "IFIND":
            raise BacktestHistoryProviderError("IFIND_VOLUME_AMOUNT_UNVERIFIED")

        as_of = knowledge_at.astimezone(_fmd.SHANGHAI).date().isoformat()
        parsed_window = _parse_window(window)
        cutoff = _fmd.daily_bar_available_at(date.fromisoformat(as_of)).isoformat()
        marker: FutureLeakMarker | None = None
        if parsed_window is not None:
            begin, end = parsed_window
            if begin > as_of or end > as_of:
                marker = FutureLeakMarker(
                    as_of_date=as_of,
                    cutoff=cutoff,
                    requested_begin_date=begin,
                    requested_end_date=end,
                )
            read_begin, read_end = begin, min(end, as_of)
        else:
            read_begin, read_end = "1970-01-01", as_of

        if read_begin > read_end:
            receipt_selection = {
                "rows": (),
                "receipt_chain_status": "NOT_READ",
            }
        else:
            try:
                receipt_selection = self._cache.read_historical_rows_as_received(
                    symbol, read_begin, read_end, adjust,
                    knowledge_cutoff=knowledge_at,
                    provider_id=self._source,
                )
            except BacktestHistoryCacheError as exc:
                raise BacktestHistoryProviderError(exc.code, exc.message) from exc
        versions = receipt_selection["rows"]
        if any(item["row"].get("provider_id") == "IFIND" for item in versions):
            raise BacktestHistoryProviderError("IFIND_VOLUME_AMOUNT_UNVERIFIED")

        rows: list[dict[str, Any]] = []
        version_lineage: list[dict[str, Any]] = []
        for item in versions:
            row = item["row"]
            row_date = _validate_date_value(row.get("date"), "row.date")
            published_at = _fmd.daily_bar_available_at(
                date.fromisoformat(row_date)
            ).astimezone(timezone.utc)
            if published_at > knowledge_at:
                continue
            rows.append(_project_row(row))
            version_lineage.append({
                "date": row_date,
                "status": "LINKED",
                "version_id": item["receipt"]["version_id"],
                "receipt": dict(item["receipt"]),
            })

        gaps: list[dict[str, str]] = []
        if expected_dates is not None:
            visible_dates = {row["date"] for row in rows}
            for day in sorted({
                _validate_date_value(value, "expected_date")
                for value in expected_dates
            }):
                if (
                    read_begin <= day <= read_end
                    and _fmd.daily_bar_available_at(
                        date.fromisoformat(day)
                    ).astimezone(timezone.utc) <= knowledge_at
                    and day not in visible_dates
                ):
                    gaps.append({
                        "symbol": symbol,
                        "date": day,
                        "reason": "UNCOVERED",
                    })

        visible_receipt_count = len({
            item["receipt"]["version_id"] for item in version_lineage
        })
        source_lineage = {
            "schema_id": "AQN-HISTORICAL-FIRST-RECEIVED-REPLAY/1",
            "receipt_chain": {
                "status": receipt_selection["receipt_chain_status"],
                "visible_receipt_count": visible_receipt_count,
            },
            "qualification_status": "NOT_ESTABLISHED",
            "paper_data_eligible": False,
            "scope": {
                "symbol": symbol,
                "adjustment": adjust,
                "begin_date": read_begin,
                "end_date": read_end,
            },
            "rows": version_lineage,
        }
        return {
            "symbol": symbol,
            "adjust": adjust,
            "as_of_date": as_of,
            "cutoff": cutoff,
            "knowledge_cutoff": knowledge_at.isoformat(),
            "window": None if parsed_window is None else {
                "begin_date": parsed_window[0],
                "end_date": parsed_window[1],
            },
            "rows": rows,
            "gaps": gaps,
            "gap": bool(gaps),
            "from_cache": True,
            "source_receipts": source_lineage["receipt_chain"],
            "source_lineage": source_lineage,
            "replay_identity": "FIRST_RECEIVED/REPLAY",
            "paper_data_eligible": False,
            "future_leak": marker,
        }

    def observation_replay_view(
        self,
        symbol: str,
        as_of: str,
        backtest_range: Any,
        *,
        adjust: str = "raw",
        expected_dates: Iterable[str] | None = None,
    ) -> dict[str, Any]:
        """Explicitly replay research observations with their unqualified lineage.

        This is a pure cache read. It returns the ordinary replay view shape
        plus the source identity and Paper-ineligible marker.
        """
        result = self._replay_view(
            symbol, as_of, backtest_range, adjust=adjust,
            expected_dates=expected_dates, observation_replay=True,
        )
        result["replay_identity"] = "OBSERVATION/REPLAY"
        result["paper_data_eligible"] = False
        return result

    def _replay_view(
        self,
        symbol: str,
        as_of_date: str,
        window: Any,
        *,
        adjust: str,
        expected_dates: Iterable[str] | None,
        observation_replay: bool,
    ) -> dict[str, Any]:
        """Pure cache read, hard slice date <= as_of_date.

        window optionally narrows the slice to [begin_date, end_date]
        (tuple or mapping).  If the window reaches past the as-of boundary
        the rows are still hard-sliced and the returned view carries a
        decidable FutureLeakMarker (PAPER_DATA_FUTURE_LEAK) for the upper
        layer to refuse; this layer itself never raises the HTTP code.
        """
        symbol = _validate_symbol(symbol)
        adjust = _validate_adjust(adjust)
        as_of = _validate_date_value(as_of_date, "as_of_date")
        if not observation_replay and self._source == "IFIND":
            raise BacktestHistoryProviderError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
        parsed_window = _parse_window(window)
        cutoff = _fmd.daily_bar_available_at(date.fromisoformat(as_of)).isoformat()
        marker: FutureLeakMarker | None = None
        if parsed_window is not None:
            begin, end = parsed_window
            if begin > as_of or end > as_of:
                marker = FutureLeakMarker(
                    as_of_date=as_of,
                    cutoff=cutoff,
                    requested_begin_date=begin,
                    requested_end_date=end,
                )
            read_begin, read_end = begin, min(end, as_of)
        else:
            read_begin, read_end = "1970-01-01", as_of
        if read_begin > read_end:
            rows: list[dict[str, Any]] = []
            gaps: list[dict[str, str]] = []
        else:
            if observation_replay:
                view = self._cache.read_observation_replay_view(
                    symbol, read_begin, read_end, adjust,
                    expected_dates=expected_dates,
                )
            else:
                view = self._cache.read_view(
                    symbol, read_begin, read_end, adjust,
                    expected_dates=expected_dates,
                )
            rows, gaps = list(view["rows"]), list(view["gaps"])
            if not observation_replay and any(row.get("provider_id") == "IFIND" for row in rows):
                raise BacktestHistoryProviderError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
        source_lineage = self._cache.read_historical_row_source_lineage(
            symbol, read_begin, read_end, adjust,
            observation_replay=observation_replay,
        )
        return {
            "symbol": symbol,
            "adjust": adjust,
            "as_of_date": as_of,
            "cutoff": cutoff,
            "window": None if parsed_window is None else {
                "begin_date": parsed_window[0],
                "end_date": parsed_window[1],
            },
            "rows": rows,
            "gaps": gaps,
            "gap": bool(gaps),
            "from_cache": True,
            "source_receipts": source_lineage["receipt_chain"],
            "source_lineage": source_lineage,
            "future_leak": marker,
        }


def is_future_leak(view: Any) -> bool:
    """Decidable PAPER_DATA_FUTURE_LEAK predicate for a replay_view result.

    True when the view carries a future-leak marker, or when
    defense-in-depth finds any row date past the as-of boundary, a cutoff
    beyond the as-of daily publication time, or a daily bar not yet available
    by the explicit replay knowledge cutoff. ``fetched_at`` records real cache
    acquisition time; it is deliberately not treated as historical source
    availability. Views without a knowledge cutoff retain the older date-only
    contract.
    """
    if not isinstance(view, Mapping):
        raise BacktestHistoryProviderError(
            "BACKTEST_HISTORY_PROVIDER_VIEW_INVALID", repr(type(view))
        )
    if view.get("future_leak") is not None:
        return True
    as_of = view.get("as_of_date")
    if as_of is None:
        if (
            view.get("cutoff") is not None
            or view.get("knowledge_cutoff") is not None
            or view.get("rows")
        ):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_VIEW_INVALID", "as_of_date"
            )
        return False
    as_of = _validate_date_value(as_of, "as_of_date")
    boundary = _fmd.daily_bar_available_at(date.fromisoformat(as_of)).astimezone(
        timezone.utc
    )
    cutoff = view.get("cutoff")
    if cutoff is not None:
        if not _valid_iso8601(cutoff):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_CUTOFF_INVALID", "cutoff"
            )
        try:
            cutoff_at = datetime.fromisoformat(cutoff.replace("Z", "+00:00"))
            if cutoff_at.tzinfo is None or cutoff_at.utcoffset() is None:
                raise ValueError
            cutoff_at = cutoff_at.astimezone(timezone.utc)
        except (TypeError, ValueError):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_CUTOFF_INVALID", "cutoff"
            ) from None
        if cutoff_at > boundary:
            return True
    knowledge_cutoff_value = view.get("knowledge_cutoff")
    knowledge_cutoff = None
    if knowledge_cutoff_value is not None:
        if not _valid_iso8601(knowledge_cutoff_value):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID",
                "knowledge_cutoff",
            )
        try:
            knowledge_cutoff = datetime.fromisoformat(
                knowledge_cutoff_value.replace("Z", "+00:00")
            )
            if knowledge_cutoff.tzinfo is None or knowledge_cutoff.utcoffset() is None:
                raise ValueError
            knowledge_cutoff = knowledge_cutoff.astimezone(timezone.utc)
        except (TypeError, ValueError):
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID",
                "knowledge_cutoff",
            ) from None
    for row in view.get("rows") or ():
        if not isinstance(row, Mapping) or "date" not in row:
            raise BacktestHistoryProviderError(
                "BACKTEST_HISTORY_PROVIDER_VIEW_INVALID", "row"
            )
        row_date = _validate_date_value(row["date"], "row.date")
        if row_date > as_of:
            return True
        if knowledge_cutoff is not None:
            # This is the existing conservative daily-bar publication policy,
            # not a source-issued publisher timestamp. Actual retrieval time
            # remains separate and cannot backdate or disqualify the historical
            # event by itself.
            row_available_at = _fmd.daily_bar_available_at(
                date.fromisoformat(row_date)
            )
            if row_available_at.astimezone(timezone.utc) > knowledge_cutoff:
                return True
    return False


def _validate_ohlc(
    open_price: Any, high_price: Any, low_price: Any, close_price: Any, day: str
) -> None:
    if (
        low_price > min(open_price, close_price)
        or high_price < max(open_price, close_price)
        or low_price > high_price
    ):
        raise _fmd.FreeMarketDataError(
            "FREE_DATA_OHLC_INVALID", f"OHLC range invalid for {day}"
        )


__all__ = [
    "ADJUST_VALUES",
    "BACKTEST_DATA_GAP",
    "BacktestHistoryDataGapError",
    "BacktestHistoryProvider",
    "BacktestHistoryProviderError",
    "FutureLeakMarker",
    "PAPER_DATA_FUTURE_LEAK",
    "PROVIDER_IDS",
    "ROW_FIELDS",
    "is_future_leak",
]
