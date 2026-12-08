"""Explicit, profile-isolated daily-history fallback over the existing caches.

The run cache contains mixed-source rows only when its owner constructs it with
``provider_id=None``. Each upstream keeps its own provider-bound cache; the
chain copies only requested primary rows and missing-date backup rows into the
run cache, preserving the stored provider id and retrieval time on every bar.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, Callable

from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BACKTEST_DATA_GAP,
    BacktestHistoryDataGapError,
    BacktestHistoryProvider,
)
from aq_next.data.free_market_data import _symbol_identity
from aq_next.data.historical_source_receipts import cache_row_set_sha256
from aq_next.data.market_source_selection import can_switch_source, source_selection
from aq_next.data.source_settings import HISTORY_FALLBACKS, DataSourceSettings


_VALUE_UNITS = {
    "EFINANCE": {
        "price": "CNY_PER_SHARE",
        "volume": "SHARES",
        "amount": "CNY",
    },
    "AKSHARE": {
        "price": "CNY_PER_SHARE",
        "volume": "SHARES",
        "amount": "CNY",
    },
    "TUSHARE": {
        "price": "CNY_PER_SHARE",
        "volume": "SHARES",
        "amount": "CNY",
    },
}


def _upstream(provider_id: str, symbol: str) -> str | None:
    if provider_id == "AKSHARE":
        return "EASTMONEY" if _symbol_identity(symbol)[1] == "BJ" else "TENCENT"
    return {"EFINANCE": "EASTMONEY", "TUSHARE": "TUSHARE_PRO", "IFIND": "IFIND"}.get(provider_id)


class BacktestHistorySourceChainError(RuntimeError):
    """The source-chain binding is malformed or crosses profile caches."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _safe_error_code(exc: Exception) -> str:
    code = getattr(exc, "code", None)
    return code if type(code) is str and code.replace("_", "").isalnum() else "BACKTEST_HISTORY_SOURCE_FAILED"


_MAX_TRACE_SELECTED_ROWS = 50_000
_MAX_TRACE_RECEIPTS = 512


def _tushare_receipt_summary(
    cache: BacktestHistoryCache,
    rows: Iterable[Mapping[str, Any]],
    *, symbol: str, begin: str, end: str, adjust: str,
) -> dict[str, Any]:
    """Describe only cold-verified receipt links supporting selected run values."""
    selected = {
        row["date"]: row for row in rows
        if row.get("provider_id") == "TUSHARE" and begin <= row["date"] <= end
    }
    summary: dict[str, Any] = {
        "provider_id": "TUSHARE",
        "provider_contract_id": "tushare_daily_history",
        "upstream": "TUSHARE_PRO",
        "source_available_at_status": "UNKNOWN",
        "response_evidence": {
            "status": "RAW_RESPONSE_UNAVAILABLE",
            "receipt_count": 0,
            "selected_row_count": len(selected),
            "verified_row_count": 0,
            "rights_status": "RIGHTS_UNKNOWN",
            "source_authenticity": "UNVERIFIED",
        },
        "receipts": [],
        "selected_dates": [],
        "unverified_dates": [],
    }
    if len(selected) > _MAX_TRACE_SELECTED_ROWS:
        summary["response_evidence"]["summary_limit_reached"] = True
        return summary
    summary["selected_dates"] = sorted(selected)
    summary["unverified_dates"] = sorted(selected)
    if not selected or adjust != "raw":
        return summary
    lineage = cache.read_historical_row_source_lineage(symbol, begin, end, adjust)
    by_date = {row["date"]: row for row in lineage["rows"]}
    grouped: dict[str, dict[str, Any]] = {}
    verified_dates: set[str] = set()
    for day, row in sorted(selected.items()):
        linked = by_date.get(day)
        selected_hash = cache_row_set_sha256([row], symbol=symbol, adjustment=adjust)
        if linked is None or linked.get("cached_row_sha256") != selected_hash:
            continue
        # Conflicting receipts describe rejected incoming values, not this row.
        for item in linked.get("receipts", ()):
            receipt, link = item["receipt"], item["row_link"]
            if (
                receipt.get("provider_id") != "TUSHARE"
                or receipt.get("provider_contract_id") != "tushare_daily_history"
                or receipt.get("adapter_version") != "AQN-TUSHARE-DAILY/1"
                or receipt.get("upstream") != "TUSHARE_PRO"
                or receipt.get("symbol") != symbol
                or receipt.get("adjustment") != "raw"
                or receipt.get("outcome") != "SUCCESS"
                or receipt.get("evidence_kind") != "HTTP_RESPONSE_BYTES"
                or receipt.get("source_available_at") is not None
                or receipt.get("source_available_at_status") != "UNKNOWN"
                or receipt.get("rights_status") != "RIGHTS_UNKNOWN"
                or link.get("cache_disposition") not in {"INSERTED", "IDENTICAL_EXISTING"}
                or link.get("incoming_row_sha256") != selected_hash
                or link.get("stored_row_sha256") != selected_hash
            ):
                continue
            digest = item["receipt_digest"]
            if digest not in grouped:
                if len(grouped) >= _MAX_TRACE_RECEIPTS:
                    summary["response_evidence"]["summary_limit_reached"] = True
                    continue
                grouped[digest] = {
                    "receipt_sequence": item["receipt_sequence"],
                    "receipt_digest": digest,
                    "chain_digest": item["chain_digest"],
                    "evidence_sha256": receipt["evidence_sha256"],
                    "request_digest": receipt["request_digest"],
                    "selected_dates": [],
                }
            grouped[digest]["selected_dates"].append(day)
            verified_dates.add(day)
            # One original supporting receipt per selected date is sufficient.
            break
    summary["receipts"] = list(grouped.values())
    summary["unverified_dates"] = sorted(set(selected) - verified_dates)
    summary["response_evidence"].update({
        "status": (
            "RAW_RESPONSE_RENORMALIZED" if len(verified_dates) == len(selected)
            else "PARTIAL_RAW_RESPONSE" if verified_dates
            else "RAW_RESPONSE_UNAVAILABLE"
        ),
        "receipt_count": len(grouped),
        "verified_row_count": len(verified_dates),
    })
    return summary


def _receipt_summary(
    cache: BacktestHistoryCache, *, source: str, symbol: str, begin: str,
    end: str, adjust: str, selected_rows: Iterable[Mapping[str, Any]] = (),
) -> dict[str, Any] | None:
    try:
        if source == "IFIND":
            return cache.read_ifind_source_evidence_summary(symbol, begin, end) if adjust == "raw" else None
        if source == "TUSHARE":
            return _tushare_receipt_summary(
                cache, selected_rows, symbol=symbol, begin=begin, end=end, adjust=adjust,
            )
        receipts = cache.read_historical_source_receipts()
    except Exception:
        return None
    for entry in reversed(receipts):
        receipt = entry.get("receipt")
        if not isinstance(receipt, Mapping):
            continue
        if (
            receipt.get("provider_id") == source
            and receipt.get("symbol") == symbol
            and receipt.get("begin_date") == begin
            and receipt.get("end_date") == end
            and receipt.get("adjustment") == adjust
        ):
            return {
                "provider_id": receipt.get("provider_id"),
                "provider_contract_id": receipt.get("provider_contract_id"),
                "upstream": receipt.get("upstream"),
                "outcome": receipt.get("outcome"),
                "error_code": receipt.get("error_code"),
                "acquired_at_start": receipt.get("acquired_at_start"),
                "acquired_at_end": receipt.get("acquired_at_end"),
                "source_available_at": receipt.get("source_available_at"),
                "source_available_at_status": receipt.get("source_available_at_status"),
                "receipt_digest": entry.get("receipt_digest"),
                "chain_digest": entry.get("chain_digest"),
            }
    return None


class BacktestHistorySourceChain:
    """Fetch the selected daily source, then use its saved fallback order.

    ``settings`` owns the explicit ``history_fallback_sources`` order. All
    source caches must be provider-bound and lease-bound to the same profile;
    ``run_cache`` must be mixed-source so a backup row is never relabelled as
    the primary provider.
    """

    def __init__(
        self,
        run_cache: BacktestHistoryCache,
        *,
        primary_source: str,
        source_caches: Mapping[str, BacktestHistoryCache],
        settings: DataSourceSettings,
        transports: Mapping[str, Any] | None = None,
        clock: Callable[[], Any] | None = None,
        configured_adapter_factory: Callable[..., Any] | None = None,
    ) -> None:
        if type(run_cache) is not BacktestHistoryCache or run_cache._provider_id is not None:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_MIXED_RUN_CACHE_REQUIRED")
        if primary_source not in HISTORY_FALLBACKS:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_PRIMARY_INVALID")
        if type(settings) is not DataSourceSettings:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_SETTINGS_REQUIRED")
        if not isinstance(source_caches, Mapping):
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_CACHES_INVALID")
        if transports is not None and not isinstance(transports, Mapping):
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_TRANSPORTS_INVALID")
        copied_caches = dict(source_caches)
        for provider_id, cache in copied_caches.items():
            if (
                provider_id not in HISTORY_FALLBACKS
                or type(cache) is not BacktestHistoryCache
                or cache._provider_id != provider_id
                or cache.profile_lease is not run_cache.profile_lease
                or cache.path == run_cache.path
            ):
                raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CACHE_BINDING_INVALID")
        if primary_source not in copied_caches:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_PRIMARY_SOURCE_CACHE_REQUIRED")
        try:
            plan = settings.history_fallback_binding(primary_source)
        except Exception as exc:
            raise BacktestHistorySourceChainError(_safe_error_code(exc)) from exc
        if plan.get("primary_provider_id") != primary_source:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_SETTINGS_MISMATCH")
        configured = tuple(plan.get("configured_sources", ()))
        ready = tuple(plan.get("ready_sources", ()))
        blocked = tuple(plan.get("blocked_sources", ()))
        if any(item not in HISTORY_FALLBACKS[primary_source] for item in configured):
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_CHAIN_SETTINGS_INVALID")
        missing_caches = set(ready) - set(copied_caches)
        if missing_caches:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_FALLBACK_SOURCE_CACHE_REQUIRED")
        self._run_cache = run_cache
        self._primary_source = primary_source
        self._source_caches = copied_caches
        self._fallback_sources = ready
        self._configured_sources = configured
        self._blocked_sources = blocked
        self._settings = settings
        self._transports = dict(transports or {})
        self._clock = clock
        self._configured_adapter_factory = configured_adapter_factory

    def _provider(self, provider_id: str) -> BacktestHistoryProvider:
        return BacktestHistoryProvider(
            self._source_caches[provider_id],
            source=provider_id,
            transport=self._transports.get(provider_id),
            clock=self._clock,
            configured_settings=self._settings,
            configured_adapter_factory=self._configured_adapter_factory,
        )

    def _selected_receipt_summary(
        self, provider_id: str, *, symbol: str, begin: str, end: str, adjust: str,
    ) -> dict[str, Any] | None:
        if provider_id == "IFIND":
            return _receipt_summary(self._source_caches[provider_id], source=provider_id,
                                    symbol=symbol, begin=begin, end=end, adjust=adjust)
        if provider_id != "TUSHARE":
            return None
        try:
            selected = self._run_cache.read_daily_bars(symbol, begin, end, adjust)
            return _receipt_summary(
                self._source_caches[provider_id], source=provider_id,
                symbol=symbol, begin=begin, end=end, adjust=adjust,
                selected_rows=selected,
            )
        except Exception:
            # An unavailable lineage must never inherit a provider's claim.
            return None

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
        """Fetch one symbol range, filling only dates absent from the primary."""
        expected = None if expected_dates is None else tuple(expected_dates)
        # Existing mixed rows cannot establish a missing provider unit
        # contract. Refuse a previously polluted run without mutating it.
        existing_rows = self._run_cache.read_daily_bars(symbol, begin_date, end_date, adjust)
        existing_sources = {row["provider_id"] for row in existing_rows}
        if "IFIND" in existing_sources:
            raise BacktestHistorySourceChainError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
        if adjust != "raw" and len(existing_sources) > 1:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_ADJUSTMENT_SOURCE_MIXED")
        primary = self._primary_source
        if adjust != "raw" and existing_sources:
            primary = next(iter(existing_sources))
            if primary != self._primary_source and primary not in self._fallback_sources:
                raise BacktestHistorySourceChainError("BACKTEST_HISTORY_ADJUSTED_SOURCE_NO_LONGER_ELIGIBLE")
        attempts: list[dict[str, Any]] = []
        used_fallback = primary != self._primary_source
        primary_result: dict[str, Any] | None = None
        primary_error: str | None = None

        try:
            primary_result = self._provider(primary).fetch_daily(
                symbol, begin_date, end_date, adjust,
                expected_dates=expected, refresh=refresh,
            )
            primary_error = primary_result.get("provider_error")
            self._merge_rows(
                primary, primary_result.get("rows", ()),
                symbol=symbol, adjust=adjust, dates=None,
            )
            attempts.append(self._attempt_summary(
                primary, primary_result, None,
                symbol=symbol, begin=begin_date, end=end_date, adjust=adjust,
                receipt=self._selected_receipt_summary(
                    primary, symbol=symbol,
                    begin=begin_date, end=end_date, adjust=adjust,
                ),
            ))
        except BacktestHistorySourceChainError:
            raise
        except Exception as exc:
            primary_error = _safe_error_code(exc)
            receipt = self._selected_receipt_summary(
                primary, symbol=symbol,
                begin=begin_date, end=end_date, adjust=adjust,
            ) if primary == "TUSHARE" else _receipt_summary(
                self._source_caches[primary],
                source=primary, symbol=symbol,
                begin=begin_date, end=end_date, adjust=adjust,
            )
            attempts.append(self._attempt_summary(
                primary, None, primary_error,
                symbol=symbol, begin=begin_date, end=end_date, adjust=adjust,
                receipt=receipt,
            ))

        final_view = self._run_cache.read_view(
            symbol, begin_date, end_date, adjust,
            expected_dates=expected,
        )
        missing_dates = sorted({gap["date"] for gap in final_view["gaps"]}) if expected is not None else None
        should_try_fallback = (
            bool(missing_dates)
            if expected is not None
            else not final_view["rows"]
        )

        adjusted_pinned = adjust != "raw" and bool(final_view["rows"])
        # The legacy iFinD binding is known ineligible for raw replay
        # rows. Its saved fallback list remains eligible for this request.
        primary_unsupported = self._primary_source == "IFIND" and primary_error in {
            "IFIND_VOLUME_AMOUNT_UNVERIFIED", "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED",
            "IFIND_ADJUST_UNSUPPORTED",
        }
        if (should_try_fallback and not adjusted_pinned
                and (primary_error is None or primary_unsupported or can_switch_source(primary_error))):
            attempted_upstreams = {_upstream(primary, symbol)}
            for provider_id in self._fallback_sources:
                upstream = _upstream(provider_id, symbol)
                if upstream in attempted_upstreams:
                    attempts.append({
                        "provider_id": provider_id, "outcome": "SKIPPED",
                        "error_code": "MARKET_SOURCE_SAME_UPSTREAM", "row_count": 0,
                        "source_receipt": None,
                    })
                    continue
                if provider_id == "TUSHARE" and adjust != "raw":
                    attempts.append({
                        "provider_id": provider_id,
                        "outcome": "SKIPPED",
                        "error_code": "TUSHARE_ADJUST_UNSUPPORTED",
                        "row_count": 0,
                        "source_receipt": None,
                    })
                    continue
                if expected is not None and not missing_dates:
                    break
                attempted_upstreams.add(upstream)
                try:
                    backup_result = self._provider(provider_id).fetch_daily(
                        symbol, begin_date, end_date, adjust,
                        expected_dates=missing_dates if expected is not None else None,
                        refresh=refresh,
                    )
                    allowed = set(missing_dates or ()) if expected is not None else None
                    write = self._merge_rows(
                        provider_id, backup_result.get("rows", ()),
                        symbol=symbol, adjust=adjust, dates=allowed,
                    )
                    attempts.append(self._attempt_summary(
                        provider_id, backup_result, None,
                        symbol=symbol, begin=begin_date, end=end_date,
                        adjust=adjust, merged=write["written"],
                        receipt=self._selected_receipt_summary(
                            provider_id, symbol=symbol,
                            begin=begin_date, end=end_date, adjust=adjust,
                        ),
                    ))
                    used_fallback = used_fallback or write["written"] > 0
                except Exception as exc:
                    receipt = self._selected_receipt_summary(
                        provider_id, symbol=symbol,
                        begin=begin_date, end=end_date, adjust=adjust,
                    ) if provider_id == "TUSHARE" else _receipt_summary(
                        self._source_caches[provider_id],
                        source=provider_id, symbol=symbol,
                        begin=begin_date, end=end_date, adjust=adjust,
                    )
                    attempts.append(self._attempt_summary(
                        provider_id, None, _safe_error_code(exc),
                        symbol=symbol, begin=begin_date, end=end_date,
                        adjust=adjust, receipt=receipt,
                    ))
                final_view = self._run_cache.read_view(
                    symbol, begin_date, end_date, adjust,
                    expected_dates=expected,
                )
                if used_fallback and adjust != "raw":
                    adjusted_pinned = True
                    break
                if expected is not None:
                    missing_dates = sorted({gap["date"] for gap in final_view["gaps"]})
                    if not missing_dates:
                        break
                elif used_fallback:
                    break

        final_view = self._run_cache.read_view(
            symbol, begin_date, end_date, adjust,
            expected_dates=expected,
        )
        selected_sources = {row["provider_id"] for row in final_view["rows"]}
        single_source = next(iter(selected_sources)) if len(selected_sources) == 1 else None
        mixed = len(selected_sources) > 1
        if mixed and adjust != "raw":
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_ADJUSTMENT_SOURCE_MIXED")
        gap_reason = "BACKTEST_ADJUSTED_SOURCE_PINNED" if adjusted_pinned else "BACKTEST_DATA_GAP"
        reason = ("REPLAY_MULTIPLE_DISCLOSED_SOURCES" if mixed else primary_error
                  or (gap_reason if not final_view["covered"] else None))
        selection = source_selection(
            "HISTORICAL_REPLAY", "UNAVAILABLE" if not selected_sources else
            "DEGRADED" if reason or used_fallback else "READY",
            source=single_source, upstream=_upstream(single_source, symbol) if single_source else None,
            data_at=max((row["date"] for row in final_view["rows"]), default=None),
            reason=reason or ("MARKET_SOURCE_FALLBACK" if used_fallback else None),
            locked=self._primary_source if not self._configured_sources else None,
        )
        source_chain = {
            "schema_id": "AQN-HISTORICAL-SOURCE-CHAIN/1",
            "source_selection": selection,
            "primary_provider_id": self._primary_source,
            "configured_fallback_provider_ids": list(self._configured_sources),
            "attempts": attempts,
            "normalized_units": {
                provider_id: dict(_VALUE_UNITS[provider_id])
                for provider_id in dict.fromkeys(
                    row["provider_id"] for row in final_view["rows"]
                    if row.get("provider_id") in _VALUE_UNITS
                )
            },
            "blocked_sources": [dict(item) for item in self._blocked_sources],
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        if not final_view["covered"] and final_view["cache_empty"]:
            error = BacktestHistoryDataGapError(
                f"{symbol} {begin_date}..{end_date} has no rows after configured source attempts"
            )
            error.source_chain = source_chain
            raise error
        return {
            **final_view,
            "source": "SOURCE_CHAIN",
            "fallback": used_fallback,
            "provider_error": primary_error,
            "source_receipt": None,
            "source_chain": source_chain,
        }

    def _merge_rows(
        self,
        provider_id: str,
        rows: Iterable[Mapping[str, Any]],
        *,
        symbol: str,
        adjust: str,
        dates: set[str] | None,
    ) -> dict[str, Any]:
        selected = []
        for row in rows:
            if provider_id == "IFIND":
                raise BacktestHistorySourceChainError("IFIND_VOLUME_AMOUNT_UNVERIFIED")
            if not isinstance(row, Mapping) or row.get("provider_id") != provider_id:
                raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_ROW_IDENTITY_INVALID")
            if dates is None or row.get("date") in dates:
                selected.append(dict(row))
        write = self._run_cache.write_daily_bars(symbol, adjust, selected)
        if write["rejected"]:
            raise BacktestHistorySourceChainError("BACKTEST_HISTORY_SOURCE_ROW_MERGE_INVALID")
        return write

    @staticmethod
    def _attempt_summary(
        provider_id: str,
        result: Mapping[str, Any] | None,
        error_code: str | None,
        *,
        symbol: str,
        begin: str,
        end: str,
        adjust: str,
        receipt: Mapping[str, Any] | None = None,
        merged: int | None = None,
    ) -> dict[str, Any]:
        source_receipt = (
            receipt if provider_id in {"TUSHARE", "IFIND"}
            else result.get("source_receipt") if isinstance(result, Mapping) else receipt
        )
        source_rows = result.get("rows", ()) if isinstance(result, Mapping) else ()
        gaps = result.get("gaps", ()) if isinstance(result, Mapping) else ()
        if error_code is None and isinstance(result, Mapping):
            provider_error = result.get("provider_error")
            if type(provider_error) is str and provider_error.replace("_", "").isalnum():
                error_code = provider_error
        if error_code is not None:
            outcome = "CACHE_FALLBACK" if source_rows else "ERROR"
        elif gaps:
            outcome = "PARTIAL"
        else:
            outcome = "SUCCESS"
        summary = None
        if provider_id in {"TUSHARE", "IFIND"} and isinstance(source_receipt, Mapping):
            # This is constructed from selected cache values and verified links;
            # provider result summaries are deliberately not forwarded here.
            summary = dict(source_receipt)
        elif isinstance(source_receipt, Mapping):
            summary = {
                key: source_receipt.get(key)
                for key in (
                    "provider_id", "provider_contract_id", "upstream",
                    "retrieved_at", "receipt_sequence", "receipt_digest",
                    "chain_digest", "outcome", "error_code",
                    "source_available_at", "source_available_at_status",
                )
                if source_receipt.get(key) is not None
            }
        elif source_receipt is not None:
            summary = dict(source_receipt)
        return {
            "provider_id": provider_id,
            "outcome": outcome,
            "error_code": error_code,
            "row_count": len(source_rows),
            "merged_row_count": merged if merged is not None else 0,
            "gap_dates": [
                gap["date"] for gap in gaps
                if isinstance(gap, Mapping) and type(gap.get("date")) is str
            ],
            "source_receipt": summary,
            "request": {
                "symbol": symbol,
                "begin_date": begin,
                "end_date": end,
                "adjustment": adjust,
            },
        }


__all__ = ["BacktestHistorySourceChain", "BacktestHistorySourceChainError"]
