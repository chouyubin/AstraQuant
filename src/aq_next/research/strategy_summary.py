"""Read-only, profile-bound multi-day strategy performance summaries.

Financial facts come from the existing Ledger snapshot and immutable fill
receipts. Strategy attribution comes from the exact run binding and approved
preset reference; a current strategy snapshot is never used to relabel older
runs. Missing source links remain visible instead of being inferred.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from decimal import Decimal, InvalidOperation
import base64
import binascii
import hashlib
import json
from pathlib import Path
import re
import sqlite3
import threading
import uuid
from typing import Any, Callable, Iterator, Mapping
from zoneinfo import ZoneInfo

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import (
    ProfileLease,
    ProfileLeaseError,
    bind_profile_store_target,
)
from aq_next.research.fill_profit import LEDGER_REALIZED_PNL_FORMULA, sell_realized_pnl
from aq_next.research.strategy_source_attribution import (
    QUALIFIED_STATUS,
    collect_order_source_references,
    unavailable_references,
)


SCHEMA_ID = "AQN-STRATEGY-SUMMARY/1"
_FILE_NAME = "strategy-summaries.sqlite3"
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SECRET_KEY_RE = re.compile(
    r"(?:secret|token|password|passwd|credential|api.?key|authorization|private.?key)",
    re.I,
)
_SECRET_VALUE_RE = re.compile(
    r"(?i)(?:bearer\s+\S+|sk-[A-Za-z0-9_-]{12,}|"
    r"(?:api[_-]?key|access[_-]?token|secret|password)\s*[:=]\s*\S+)"
)
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_LOCKS: dict[tuple[str, str], threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


class StrategySummaryError(ValueError):
    """Stable, non-sensitive strategy-summary error."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _canonical(value: Any) -> str:
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    )


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _date_text(value: Any) -> str:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        raise StrategySummaryError("SUMMARY_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise StrategySummaryError("SUMMARY_DATE_INVALID") from exc
    if parsed.isoformat() != value:
        raise StrategySummaryError("SUMMARY_DATE_INVALID")
    return value


def _day_of(value: Any) -> str | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(_SHANGHAI).date().isoformat()


def _amount(value: Any) -> Decimal | None:
    if value is None or isinstance(value, bool) or isinstance(value, float):
        return None
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError, ArithmeticError):
        return None
    return result if result.is_finite() else None


def _safe(value: Any, *, depth: int = 0) -> Any:
    """Bound persisted owner facts and omit secret-bearing fields."""
    if depth > 8:
        return "[TRUNCATED]"
    if value is None or type(value) in (bool, int):
        return value
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if type(value) is float:
        return value if value == value and value not in (float("inf"), float("-inf")) else None
    if isinstance(value, str):
        return _SECRET_VALUE_RE.sub("[REDACTED]", value[:2000])
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 500:
                result["_truncated"] = True
                break
            if not isinstance(key, str) or _SECRET_KEY_RE.search(key):
                continue
            result[key[:120]] = _safe(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        return [_safe(item, depth=depth + 1) for item in value[:500]]
    return str(value)[:200]


def _safe_model_receipt(value: Any, *, depth: int = 0) -> Any:
    """Preserve bounded model usage receipts without retaining credentials."""
    if depth > 8:
        return "[TRUNCATED]"
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for index, (key, item) in enumerate(value.items()):
            if index >= 500:
                result["_truncated"] = True
                break
            if type(key) is not str:
                continue
            # Token counts are accounting evidence; credential tokens are not.
            usage_count = re.fullmatch(
                r"(?i)(?:input|output|prompt|completion|total)_tokens", key,
            ) is not None
            if _SECRET_KEY_RE.search(key) and not usage_count:
                continue
            result[key[:120]] = _safe_model_receipt(item, depth=depth + 1)
        return result
    if isinstance(value, (list, tuple)):
        return [_safe_model_receipt(item, depth=depth + 1) for item in value[:500]]
    return _safe(value, depth=depth)


def _owner_lease(owner: Any) -> Any:
    return getattr(owner, "_profile_lease", getattr(owner, "profile_lease", None))


def _owner_paths(owner: Any) -> tuple[Path, ...]:
    result = []
    for name in ("path", "db_path"):
        value = getattr(owner, name, None)
        if isinstance(value, (str, Path)):
            result.append(Path(value))
    return tuple(result)


def _page_value(owner: Any, *, limit: int, cursor: str | None) -> tuple[list[Any], str | None]:
    method = getattr(owner, "list_reports", None)
    if not callable(method):
        return [], None
    page = method(limit=limit, cursor=cursor)
    if not isinstance(page, Mapping) or not isinstance(page.get("reports"), list):
        raise StrategySummaryError("REPORT_OWNER_RESULT_INVALID")
    next_cursor = page.get("next_cursor")
    if next_cursor is not None and type(next_cursor) is not str:
        raise StrategySummaryError("REPORT_OWNER_RESULT_INVALID")
    return page["reports"], next_cursor


class StrategySummaryService:
    """Persist account-isolated performance summaries from existing owners.

    ``ledger.snapshot()``, ``strategy_store`` read methods, and ``report_owner``
    read methods are observations only. This service owns only its append-only
    summary journal. The optional model callback receives sanitized facts and
    can add advice text; it cannot change metrics, strategy, risk, or Ledger.
    """

    def __init__(
        self,
        profile_root: str | Path,
        profile_lease: ProfileLease,
        *,
        account_id: str,
        ledger: Any | None,
        strategy_store: Any | None,
        report_owner: Any | None,
        model_explainer: Callable[[Mapping[str, Any]], Any] | None = None,
        model_explainer_unavailable_reason: str | None = None,
        model_explainer_source: str = "CALLBACK",
        max_records: int = 5000,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise StrategySummaryError("PROFILE_LEASE_REQUIRED")
        if type(account_id) is not str or not account_id.strip() or len(account_id) > 200:
            raise StrategySummaryError("ACCOUNT_ID_INVALID")
        if type(max_records) is not int or isinstance(max_records, bool) or not 1 <= max_records <= 20000:
            raise StrategySummaryError("RECORD_LIMIT_INVALID")
        if model_explainer is not None and not callable(model_explainer):
            raise StrategySummaryError("MODEL_EXPLAINER_INVALID")
        if (model_explainer_unavailable_reason is not None
                and (type(model_explainer_unavailable_reason) is not str
                     or re.fullmatch(r"[A-Z0-9_]{1,100}", model_explainer_unavailable_reason) is None)):
            raise StrategySummaryError("MODEL_EXPLAINER_REASON_INVALID")
        if model_explainer is not None and model_explainer_unavailable_reason is not None:
            raise StrategySummaryError("MODEL_EXPLAINER_BINDING_INVALID")
        if (type(model_explainer_source) is not str
                or re.fullmatch(r"[A-Za-z0-9._-]{1,160}", model_explainer_source) is None):
            raise StrategySummaryError("MODEL_EXPLAINER_SOURCE_INVALID")

        root = Path(profile_root).expanduser().absolute()
        try:
            profile_lease.assert_owner()
            if root.resolve() != Path(profile_lease.profile_root).resolve():
                raise StrategySummaryError("PROFILE_BINDING_INVALID")
            db_path = bind_profile_store_target(
                profile_lease, root / _FILE_NAME, profile_root=root,
            )
        except StrategySummaryError:
            raise
        except (ProfileLeaseError, PathGuardError, OSError, ValueError) as exc:
            raise StrategySummaryError("PROFILE_BINDING_INVALID") from exc

        for owner, invalid_code in (
            (ledger, "LEDGER_OWNER_INVALID"),
            (strategy_store, "STRATEGY_OWNER_INVALID"),
            (report_owner, "REPORT_OWNER_INVALID"),
        ):
            if owner is None:
                continue
            owner_lease = _owner_lease(owner)
            if owner_lease is not None and owner_lease is not profile_lease:
                raise StrategySummaryError("OWNER_PROFILE_LEASE_MISMATCH")
            owner_root = getattr(owner, "profile_root", getattr(owner, "profile", None))
            if isinstance(owner_root, (str, Path)):
                try:
                    if Path(owner_root).expanduser().absolute().resolve() != root.resolve():
                        raise StrategySummaryError("OWNER_PROFILE_ROOT_MISMATCH")
                except (OSError, ValueError) as exc:
                    raise StrategySummaryError("OWNER_PROFILE_ROOT_MISMATCH") from exc
            try:
                for path in _owner_paths(owner):
                    profile_lease.assert_store_path(path)
            except (ProfileLeaseError, OSError, ValueError) as exc:
                raise StrategySummaryError("OWNER_PATH_OUTSIDE_PROFILE") from exc
            if owner is ledger and not callable(getattr(owner, "snapshot", None)):
                raise StrategySummaryError(invalid_code)
            if owner is strategy_store and not any(callable(getattr(owner, name, None)) for name in (
                "list_executable_presets", "get_executable_preset", "snapshot",
            )):
                raise StrategySummaryError(invalid_code)
            if owner is report_owner and not any(callable(getattr(owner, name, None)) for name in (
                "list_runs", "list_reports", "sources",
            )):
                raise StrategySummaryError(invalid_code)

        self.profile_root = root
        self.profile_lease = profile_lease
        self.db_path = db_path
        self.account_id = account_id
        self.ledger = ledger
        self.strategy_store = strategy_store
        self.report_owner = report_owner
        self._daily_nav_reader: Callable[..., Mapping[str, Any]] | None = None
        self.model_explainer = model_explainer
        self.model_explainer_unavailable_reason = model_explainer_unavailable_reason
        self.model_explainer_source = model_explainer_source
        self.max_records = max_records
        lock_key = (str(root.resolve()), account_id)
        with _LOCKS_GUARD:
            self._lock = _LOCKS.setdefault(lock_key, threading.RLock())

    def execute(self, action: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        if type(action) is not str or not isinstance(payload, Mapping):
            raise StrategySummaryError("REQUEST_INVALID")
        if action == "generate":
            if set(payload) != {"start_date", "end_date"}:
                raise StrategySummaryError("REQUEST_FIELDS_INVALID")
            return {"summary": self.generate(payload)}
        if action == "list":
            if set(payload) - {"limit", "cursor"}:
                raise StrategySummaryError("REQUEST_FIELDS_INVALID")
            return self.list(
                limit=payload.get("limit", 20), cursor=payload.get("cursor"),
            )
        if action == "get":
            if set(payload) != {"summary_id"} or type(payload.get("summary_id")) is not str:
                raise StrategySummaryError("REQUEST_FIELDS_INVALID")
            summary = self.get(payload["summary_id"])
            if summary is None:
                raise StrategySummaryError("SUMMARY_NOT_FOUND")
            return {"summary": summary}
        raise StrategySummaryError("ACTION_NOT_SUPPORTED")

    def generate(
        self, start_date: str | Mapping[str, Any], end_date: str | None = None,
    ) -> dict[str, Any]:
        if isinstance(start_date, Mapping):
            if end_date is not None or set(start_date) != {"start_date", "end_date"}:
                raise StrategySummaryError("REQUEST_FIELDS_INVALID")
            start_value, end_value = start_date["start_date"], start_date["end_date"]
        else:
            start_value, end_value = start_date, end_date
        start = _date_text(start_value)
        end = _date_text(end_value)
        if start > end:
            raise StrategySummaryError("SUMMARY_DATE_RANGE_INVALID")

        with self._lock:
            self.profile_lease.assert_owner()
            collected = self._collect(start, end)
            summary = self._build_summary(start, end, collected)
            reusable = self._find_reusable_success(
                start, end, summary["source_digest"],
            )
            if reusable is not None:
                return reusable
            summary = self._add_advice(summary)
            return self._append_summary(summary)

    def list(self, *, limit: int = 20, cursor: str | None = None) -> dict[str, Any]:
        if type(limit) is not int or isinstance(limit, bool) or not 1 <= limit <= 100:
            raise StrategySummaryError("PAGE_LIMIT_INVALID")
        boundary = self._decode_cursor(cursor) if cursor is not None else None
        with self.profile_lease.operation(), self.profile_lease.sqlite_connection_scope(self.db_path):
            with self._connect(write=False) as db:
                if db is None:
                    return {"summaries": [], "next_cursor": None}
                if boundary is None:
                    rows = db.execute(
                        "SELECT summary_id,generated_at,payload_json FROM strategy_summaries "
                        "WHERE account_id=? ORDER BY generated_at DESC,summary_id DESC LIMIT ?",
                        (self.account_id, limit + 1),
                    ).fetchall()
                else:
                    generated_at, summary_id = boundary
                    rows = db.execute(
                        "SELECT summary_id,generated_at,payload_json FROM strategy_summaries "
                        "WHERE account_id=? AND (generated_at < ? OR "
                        "(generated_at = ? AND summary_id < ?)) "
                        "ORDER BY generated_at DESC,summary_id DESC LIMIT ?",
                        (self.account_id, generated_at, generated_at, summary_id, limit + 1),
                    ).fetchall()
        has_more = len(rows) > limit
        selected = rows[:limit]
        summaries = [json.loads(row[2]) for row in selected]
        next_cursor = (
            self._encode_cursor(selected[-1][1], selected[-1][0])
            if has_more and selected else None
        )
        return {"summaries": summaries, "next_cursor": next_cursor}

    def get(self, summary_id: str) -> dict[str, Any] | None:
        if type(summary_id) is not str or not 1 <= len(summary_id) <= 100:
            raise StrategySummaryError("SUMMARY_ID_INVALID")
        with self.profile_lease.operation(), self.profile_lease.sqlite_connection_scope(self.db_path):
            with self._connect(write=False) as db:
                if db is None:
                    return None
                row = db.execute(
                    "SELECT payload_json FROM strategy_summaries "
                    "WHERE account_id=? AND summary_id=?",
                    (self.account_id, summary_id),
                ).fetchone()
        return None if row is None else json.loads(row[0])

    def _collect(self, start: str, end: str) -> dict[str, Any]:
        missing: list[dict[str, Any]] = []
        sources: list[dict[str, Any]] = []
        orders: list[dict[str, Any]] = []
        fills: list[dict[str, Any]] = []
        ledger_complete = True
        ledger_snapshot: Mapping[str, Any] | None = None
        round_evidence: dict[str, Mapping[str, Any]] = {}

        if self.ledger is None:
            missing.append({"source": "PaperLedgerStore", "reason": "OWNER_NOT_BOUND"})
            sources.append(self._source("PaperLedgerStore", "UNAVAILABLE", None, "ACCOUNT"))
            ledger_complete = False
        else:
            try:
                raw_snapshot = self.ledger.snapshot()
                if not isinstance(raw_snapshot, Mapping):
                    raise StrategySummaryError("LEDGER_SNAPSHOT_INVALID")
                if raw_snapshot.get("account_id") != self.account_id:
                    missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_ACCOUNT_MISMATCH"})
                    sources.append(self._source("PaperLedgerStore", "ACCOUNT_MISMATCH", None, "ACCOUNT"))
                    ledger_complete = False
                else:
                    ledger_snapshot = raw_snapshot
                    raw_orders = raw_snapshot.get("orders")
                    if not isinstance(raw_orders, Mapping):
                        missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_ORDER_PROJECTION_INVALID"})
                        ledger_complete = False
                    else:
                        if len(raw_orders) > self.max_records:
                            missing.append({"source": "PaperLedgerStore", "reason": "LEDGER_ORDER_SCAN_TRUNCATED"})
                            ledger_complete = False
                        for order_id, raw_order in list(raw_orders.items())[:self.max_records]:
                            if not isinstance(raw_order, Mapping):
                                missing.append({"source": "PaperLedgerStore", "reason": "ORDER_ROW_INVALID"})
                                ledger_complete = False
                                continue
                            terms = raw_order.get("terms")
                            if not isinstance(terms, Mapping):
                                missing.append({
                                    "source": "PaperLedgerStore", "reason": "ORDER_TERMS_UNAVAILABLE",
                                    "record_id": str(order_id)[:200],
                                })
                                ledger_complete = False
                                terms = {}
                            accepted_day = _day_of(raw_order.get("accepted_at"))
                            if accepted_day is None:
                                missing.append({
                                    "source": "PaperLedgerStore", "reason": "ORDER_ACCEPTANCE_TIME_UNKNOWN",
                                    "record_id": str(order_id)[:200],
                                })
                                ledger_complete = False
                            elif start <= accepted_day <= end:
                                orders.append({
                                    "order_id": str(order_id)[:200],
                                    "instrument_id": terms.get("instrument_id"),
                                    "side": terms.get("side"),
                                    "quantity": terms.get("quantity"),
                                    "state": raw_order.get("state"),
                                    "accepted_at": raw_order.get("accepted_at"),
                                    "target_date": terms.get("target_date"),
                                    "strategy_version": terms.get("strategy_id"),
                                })
                                round_evidence[str(order_id)[:200]] = raw_order
                            progress = raw_order.get("fill_progress")
                            raw_fills = progress.get("fills") if isinstance(progress, Mapping) else None
                            if raw_fills is None:
                                if raw_order.get("state") in {"FILLED", "PARTIALLY_FILLED", "CANCELLED"}:
                                    reason = (
                                        "LEGACY_FULL_SELL_SPLIT_UNAVAILABLE"
                                        if raw_order.get("state") == "FILLED"
                                        and terms.get("side") == "SELL"
                                        else "FILL_RECEIPTS_UNAVAILABLE"
                                    )
                                    missing.append({
                                        "source": "PaperLedgerStore", "reason": reason,
                                        "record_id": str(order_id)[:200],
                                    })
                                    ledger_complete = False
                                continue
                            if not isinstance(raw_fills, list):
                                missing.append({"source": "PaperLedgerStore", "reason": "FILL_PROJECTION_INVALID"})
                                ledger_complete = False
                                continue
                            for raw_fill in raw_fills:
                                if not isinstance(raw_fill, Mapping):
                                    missing.append({"source": "PaperLedgerStore", "reason": "FILL_ROW_INVALID"})
                                    ledger_complete = False
                                    continue
                                occurred_day = _day_of(raw_fill.get("occurred_at"))
                                if occurred_day is None:
                                    missing.append({
                                        "source": "PaperLedgerStore", "reason": "FILL_TIME_UNKNOWN",
                                        "record_id": str(order_id)[:200],
                                    })
                                    ledger_complete = False
                                    continue
                                if start <= occurred_day <= end:
                                    side = terms.get("side")
                                    realized_pnl = None
                                    realized_pnl_reason = None
                                    if side == "SELL":
                                        amount, realized_pnl_reason = sell_realized_pnl(raw_fill)
                                        if amount is None:
                                            ledger_complete = False
                                        else:
                                            realized_pnl = format(amount, "f")
                                    elif side != "BUY":
                                        realized_pnl_reason = "FILL_SIDE_UNKNOWN"
                                        ledger_complete = False
                                    fills.append({
                                        "order_id": str(order_id)[:200],
                                        "instrument_id": terms.get("instrument_id"),
                                        "side": side,
                                        "strategy_version": terms.get("strategy_id"),
                                        "quantity": raw_fill.get("quantity"),
                                        "gross": raw_fill.get("gross"),
                                        "fees": raw_fill.get("fees"),
                                        "cost_basis": raw_fill.get("cost_basis"),
                                        "realized_pnl": realized_pnl,
                                        "realized_pnl_reason": realized_pnl_reason,
                                        "price": raw_fill.get("price"),
                                        "occurred_at": raw_fill.get("occurred_at"),
                                        "evidence_sha256": raw_fill.get("raw_facts_digest"),
                                    })
                    sources.append(self._source(
                        "PaperLedgerStore", "AVAILABLE" if ledger_complete else "PARTIAL",
                        _digest({"orders": orders, "fills": fills}), "ACCOUNT",
                    ))
            except Exception as exc:
                ledger_snapshot = None
                orders.clear()
                fills.clear()
                ledger_complete = False
                missing.append({
                    "source": "PaperLedgerStore",
                    "reason": self._error_code(exc, "LEDGER_READ_UNAVAILABLE"),
                })
                sources.append(self._source("PaperLedgerStore", "UNAVAILABLE", None, "ACCOUNT"))

        report_runs, run_bindings, report_source, report_missing = self._read_report_runs(start, end)
        sources.append(report_source)
        missing.extend(report_missing)
        approved_presets, strategy_rows, strategy_sources, strategy_missing = self._read_strategy_versions(
            run_bindings,
        )
        sources.append(strategy_sources)
        missing.extend(strategy_missing)
        daily_nav_series, daily_nav_source, daily_nav_missing = self._read_daily_nav_series(
            start, end,
        )
        sources.append(daily_nav_source)
        missing.extend(daily_nav_missing)

        ledger_scan_truncated = any(
            row.get("reason") == "LEDGER_ORDER_SCAN_TRUNCATED" for row in missing
        )
        report_scan_truncated = any(
            row.get("reason") == "REPORT_SCAN_TRUNCATED" for row in missing
        )
        try:
            order_source_references = collect_order_source_references(
                account_id=self.account_id,
                orders=orders,
                round_evidence=round_evidence,
                report_runs=report_runs,
                run_bindings=run_bindings,
                ledger_scan_truncated=ledger_scan_truncated,
                report_scan_truncated=report_scan_truncated,
            )
        except Exception as exc:
            order_source_references = unavailable_references(
                ledger_scan_truncated=ledger_scan_truncated,
                report_scan_truncated=report_scan_truncated,
            )
            missing.append({
                "source": "StrategySourceAttribution",
                "reason": self._error_code(exc, "ORDER_SOURCE_REFERENCE_UNAVAILABLE"),
            })
            attribution_source = self._source(
                "StrategySourceAttribution", "UNAVAILABLE", None, "ACCOUNT",
            )
        else:
            attribution_source = self._source(
                "StrategySourceAttribution",
                "AVAILABLE" if ledger_snapshot is not None else "UNAVAILABLE",
                _digest({
                    "rows": order_source_references["rows"],
                    "coverage": order_source_references["coverage"],
                }),
                "ACCOUNT",
            )
        if ledger_snapshot is None:
            order_source_references = unavailable_references(
                ledger_scan_truncated=ledger_scan_truncated,
                report_scan_truncated=report_scan_truncated,
            )
            attribution_source = self._source("StrategySourceAttribution", "UNAVAILABLE", None, "ACCOUNT")
        sources.append(attribution_source)
        return {
            "orders": orders,
            "fills": fills,
            "ledger_complete": ledger_complete,
            "ledger_available": ledger_snapshot is not None,
            "report_runs": report_runs,
            "run_bindings": run_bindings,
            "approved_presets": approved_presets,
            "strategy_rows": strategy_rows,
            "daily_nav_series": daily_nav_series,
            "order_source_references": order_source_references,
            "sources": sources,
            "missing": self._dedupe_missing(missing),
            "source_digest": _digest({
                "sources": sources,
                "orders": orders,
                "fills": fills,
                "reports": report_runs,
                "bindings": run_bindings,
                "approved_presets": approved_presets,
                "strategy_rows": strategy_rows,
                "daily_nav_series": daily_nav_series,
                "order_source_references": order_source_references,
                "missing": self._dedupe_missing(missing),
            }),
        }

    def _read_daily_nav_series(
        self, start: str, end: str,
    ) -> tuple[dict[str, Any] | None, dict[str, Any], list[dict[str, Any]]]:
        reader = self._daily_nav_reader
        if not callable(reader):
            return None, self._source(
                "DailyNavSnapshotStore", "UNAVAILABLE", None, "ACCOUNT",
            ), [{"source": "DailyNavSnapshotStore", "reason": "OWNER_NOT_BOUND"}]
        try:
            raw = reader(start_date=start, end_date=end)
            if (not isinstance(raw, Mapping)
                    or raw.get("schema_id") != "AQN-PAPER-DAILY-NAV-SERIES/1"
                    or raw.get("account_id") != self.account_id
                    or raw.get("period") != {"start_date": start, "end_date": end}
                    or not isinstance(raw.get("calendar"), Mapping)
                    or type(raw.get("expected_trading_days")) is not list
                    or type(raw.get("observations")) is not list
                    or not isinstance(raw.get("baseline"), Mapping)
                    or type(raw.get("recovery_gaps")) is not list):
                raise StrategySummaryError("DAILY_NAV_SERIES_DTO_INVALID")
            calendar = raw["calendar"]
            if any(type(calendar.get(key)) is not bool for key in (
                "start_covered", "end_covered", "range_covered",
            )) or calendar["range_covered"] != (
                calendar["start_covered"] and calendar["end_covered"]
            ):
                raise StrategySummaryError("DAILY_NAV_SERIES_DTO_INVALID")
            expected = raw["expected_trading_days"]
            observations = raw["observations"]
            if (len(expected) > self.max_records or len(observations) != len(expected)
                    or any(type(day) is not str for day in expected)
                    or any(not isinstance(row, Mapping) for row in observations)
                    or [row.get("trading_day") for row in observations] != expected
                    or expected != sorted(set(expected))):
                raise StrategySummaryError("DAILY_NAV_SERIES_DTO_INVALID")
            for day in expected:
                if _date_text(day) != day or not start <= day <= end:
                    raise StrategySummaryError("DAILY_NAV_SERIES_DTO_INVALID")
            baseline = raw["baseline"]
            if type(baseline.get("qualification")) is not str:
                raise StrategySummaryError("DAILY_NAV_SERIES_DTO_INVALID")

            series = dict(raw)
            digest = _digest(series)
            missing: list[dict[str, Any]] = []
            if not calendar["start_covered"]:
                missing.append({
                    "source": "DailyNavSnapshotStore",
                    "reason": "CALENDAR_RANGE_START_OUTSIDE_COVERAGE",
                })
            if not calendar["end_covered"]:
                missing.append({
                    "source": "DailyNavSnapshotStore",
                    "reason": "CALENDAR_RANGE_END_OUTSIDE_COVERAGE",
                })
            for point in [baseline, *observations]:
                if point.get("qualification") == "QUALIFIED":
                    amount = _amount(point.get("nav"))
                    if amount is None:
                        missing.append({
                            "source": "DailyNavSnapshotStore",
                            "reason": "NAV_AMOUNT_UNVERIFIABLE",
                            "trading_day": point.get("trading_day"),
                        })
                    elif amount <= 0:
                        missing.append({
                            "source": "DailyNavSnapshotStore",
                            "reason": "NON_POSITIVE_NAV",
                            "trading_day": point.get("trading_day"),
                        })
                else:
                    missing.append({
                        "source": "DailyNavSnapshotStore",
                        "reason": point.get("reason_code") or "NAV_POINT_UNAVAILABLE",
                        "trading_day": point.get("trading_day"),
                    })
            for gap in raw["recovery_gaps"]:
                if isinstance(gap, Mapping):
                    missing.append({
                        "source": "DailyNavSnapshotStore",
                        "reason": "RECOVERY_DERIVED_RECORD",
                        "trading_day": gap.get("trading_day"),
                        "recovery_reason": gap.get("reason"),
                    })
            status = "AVAILABLE" if not missing else "PARTIAL"
            return series, self._source(
                "DailyNavSnapshotStore", status, digest, "ACCOUNT",
            ), missing
        except Exception as exc:
            reason = self._error_code(exc, "DAILY_NAV_READ_UNAVAILABLE")
            return None, self._source(
                "DailyNavSnapshotStore", "UNAVAILABLE", None, "ACCOUNT",
            ), [{"source": "DailyNavSnapshotStore", "reason": reason}]

    def _read_report_runs(self, start: str, end: str):
        missing: list[dict[str, Any]] = []
        owner = self.report_owner
        if owner is None:
            return [], {}, self._source("ResearchReportOwner", "UNAVAILABLE", None, "PROFILE"), [
                {"source": "ResearchReportOwner", "reason": "OWNER_NOT_BOUND"},
            ]
        if getattr(owner, "account_id", self.account_id) not in (None, self.account_id):
            return [], {}, self._source("ResearchReportOwner", "ACCOUNT_MISMATCH", None, "ACCOUNT"), [
                {"source": "ResearchReportOwner", "reason": "REPORT_OWNER_ACCOUNT_MISMATCH"},
            ]

        try:
            candidates: list[Mapping[str, Any]] = []
            list_runs = getattr(owner, "list_runs", None)
            if callable(list_runs):
                raw_runs = list_runs()
                if not isinstance(raw_runs, (list, tuple)):
                    raise StrategySummaryError("REPORT_OWNER_RESULT_INVALID")
                candidates.extend(row for row in raw_runs[:self.max_records] if isinstance(row, Mapping))
                if len(raw_runs) > self.max_records:
                    missing.append({"source": "ResearchReportOwner", "reason": "REPORT_SCAN_TRUNCATED"})
            elif callable(getattr(owner, "list_reports", None)):
                cursor = None
                seen_cursors: set[str] = set()
                while len(candidates) < self.max_records:
                    page, next_cursor = _page_value(owner, limit=min(100, self.max_records - len(candidates)), cursor=cursor)
                    for report in page:
                        if not isinstance(report, Mapping):
                            continue
                        if report.get("account_id") not in (None, self.account_id):
                            continue
                        section = report.get("sections")
                        research = section.get("strategy_and_research") if isinstance(section, Mapping) else None
                        runs = research.get("runs") if isinstance(research, Mapping) else None
                        if isinstance(runs, list):
                            candidates.extend(row for row in runs if isinstance(row, Mapping))
                    if next_cursor is None:
                        break
                    if next_cursor in seen_cursors:
                        raise StrategySummaryError("REPORT_CURSOR_STALLED")
                    seen_cursors.add(next_cursor)
                    cursor = next_cursor
                if cursor is not None and len(candidates) >= self.max_records:
                    missing.append({"source": "ResearchReportOwner", "reason": "REPORT_SCAN_TRUNCATED"})
            elif callable(getattr(owner, "sources", None)):
                sources_method = owner.sources
                try:
                    source_pairs = sources_method("TEAM")
                except TypeError:
                    source_pairs = sources_method(kind="TEAM")
                if not isinstance(source_pairs, (list, tuple)):
                    raise StrategySummaryError("REPORT_OWNER_RESULT_INVALID")
                for source, records in source_pairs[:self.max_records]:
                    if not isinstance(source, Mapping) or not isinstance(records, (list, tuple)):
                        continue
                    for item in records:
                        if isinstance(item, (list, tuple)) and len(item) == 3 and item[0] == "TEAM_RUN" and isinstance(item[2], Mapping):
                            candidates.append(item[2])
            else:
                raise StrategySummaryError("REPORT_OWNER_INTERFACE_UNSUPPORTED")

            runs: list[dict[str, Any]] = []
            bindings: dict[str, dict[str, Any]] = {}
            get_binding = getattr(owner, "get_binding", None)
            for raw in candidates[:self.max_records]:
                run_id = raw.get("run_id")
                version = raw.get("strategy_version")
                if type(run_id) is not str or not run_id:
                    missing.append({"source": "ResearchReportOwner", "reason": "REPORT_RUN_ID_UNKNOWN"})
                    continue
                if raw.get("account_id") not in (None, self.account_id):
                    missing.append({
                        "source": "ResearchReportOwner", "reason": "REPORT_RUN_ACCOUNT_MISMATCH",
                        "record_id": run_id[:200],
                    })
                    continue
                created_at = raw.get("completed_at") or raw.get("created_at")
                run_day = _day_of(created_at)
                if run_day is None:
                    missing.append({
                        "source": "ResearchReportOwner", "reason": "REPORT_RUN_TIME_UNKNOWN",
                        "record_id": run_id[:200],
                    })
                    continue
                if not start <= run_day <= end:
                    continue
                if type(version) is not str or not version:
                    missing.append({
                        "source": "ResearchReportOwner", "reason": "REPORT_STRATEGY_VERSION_UNKNOWN",
                        "record_id": run_id[:200],
                    })
                    version = None
                run = {
                    "run_id": run_id[:200],
                    "task_id": raw.get("task_id"),
                    "result_id": raw.get("result_id"),
                    "snapshot_hash": raw.get("snapshot_hash"),
                    "strategy_version": version,
                    "status": raw.get("status"),
                    "created_at": raw.get("created_at"),
                    "completed_at": raw.get("completed_at"),
                    "time_basis": "COMPLETED_AT" if raw.get("completed_at") else "CREATED_AT",
                    "intent_actions": _safe(raw.get("intent_actions", [])),
                    "source_sha256": _digest(_safe(raw)),
                }
                binding = None
                if callable(get_binding):
                    try:
                        candidate = get_binding(run_id)
                        if isinstance(candidate, Mapping):
                            if candidate.get("account_id") != self.account_id:
                                missing.append({
                                    "source": "ResearchReportOwner", "reason": "RUN_BINDING_ACCOUNT_MISMATCH",
                                    "record_id": run_id[:200],
                                })
                                continue
                            if candidate.get("run_id") != run_id or (
                                version is not None and candidate.get("strategy_version") != version
                            ):
                                missing.append({
                                    "source": "ResearchReportOwner", "reason": "RUN_BINDING_IDENTITY_MISMATCH",
                                    "record_id": run_id[:200],
                                })
                                continue
                            if (
                                type(candidate.get("preset_id")) is not str
                                or type(candidate.get("preset_version")) is not str
                                or type(candidate.get("preset_digest")) is not str
                                or re.fullmatch(r"[0-9a-f]{64}", candidate.get("preset_digest", "")) is None
                            ):
                                missing.append({
                                    "source": "ResearchReportOwner", "reason": "RUN_BINDING_PRESET_REFERENCE_INVALID",
                                    "record_id": run_id[:200],
                                })
                                continue
                            binding = {
                                key: candidate.get(key) for key in (
                                    "run_id", "task_id", "account_id", "strategy_version",
                                    "preset_id", "preset_version", "preset_digest",
                                    "binding_hash",
                                ) if candidate.get(key) is not None
                            }
                            bindings[run_id] = binding
                        else:
                            missing.append({
                                "source": "ResearchReportOwner", "reason": "RUN_BINDING_UNAVAILABLE",
                                "record_id": run_id[:200],
                            })
                    except Exception:
                        missing.append({
                            "source": "ResearchReportOwner", "reason": "RUN_BINDING_UNAVAILABLE",
                            "record_id": run_id[:200],
                        })
                run["binding_status"] = "EXACT_ACCOUNT_BOUND" if binding is not None else "PROFILE_ONLY"
                runs.append(run)

            status = "AVAILABLE" if runs or not missing else "PARTIAL"
            return runs, bindings, self._source(
                "ResearchReportOwner", status, _digest(runs), "ACCOUNT_OR_PROFILE",
            ), missing
        except Exception as exc:
            missing.append({
                "source": "ResearchReportOwner",
                "reason": self._error_code(exc, "REPORT_READ_UNAVAILABLE"),
            })
            return [], {}, self._source("ResearchReportOwner", "UNAVAILABLE", None, "PROFILE"), missing

    def _read_strategy_versions(self, bindings: Mapping[str, Mapping[str, Any]]):
        missing: list[dict[str, Any]] = []
        owner = self.strategy_store
        if owner is None:
            return {}, [], self._source("StrategyWorkspaceStore", "UNAVAILABLE", None, "PROFILE"), [
                {"source": "StrategyWorkspaceStore", "reason": "OWNER_NOT_BOUND"},
            ]
        presets: dict[tuple[str, str, str], dict[str, Any]] = {}
        rows: list[dict[str, Any]] = []
        try:
            referenced_versions = {
                binding.get("strategy_version")
                for binding in bindings.values()
                if type(binding.get("strategy_version")) is str
            }
            list_presets = getattr(owner, "list_executable_presets", None)
            if referenced_versions and callable(list_presets):
                raw_presets = list_presets(expected_account_id=self.account_id)
                if not isinstance(raw_presets, (list, tuple)):
                    raise StrategySummaryError("STRATEGY_OWNER_RESULT_INVALID")
                for item in raw_presets[:self.max_records]:
                    if not isinstance(item, Mapping) or item.get("account_id") != self.account_id:
                        continue
                    version = item.get("preset_version")
                    if type(version) is not int:
                        continue
                    key = (str(item.get("preset_id")), str(version), str(item.get("preset_digest")))
                    presets[key] = self._preset_projection(item)
                if len(raw_presets) > self.max_records:
                    missing.append({"source": "StrategyWorkspaceStore", "reason": "PRESET_SCAN_TRUNCATED"})
            snapshot_method = getattr(owner, "snapshot", None)
            if referenced_versions and callable(snapshot_method):
                snapshot = snapshot_method(model_ready=False)
                strategy = snapshot.get("strategy") if isinstance(snapshot, Mapping) else None
                raw_rows = strategy.get("versions") if isinstance(strategy, Mapping) else None
                if isinstance(raw_rows, list):
                    rows = [
                        self._strategy_version_projection(row)
                        for row in raw_rows[:self.max_records]
                        if isinstance(row, Mapping) and row.get("version_id") in referenced_versions
                    ]
            approved: dict[str, dict[str, Any]] = {}
            version_refs: dict[str, tuple[str, str, str]] = {}
            for run_id, binding in bindings.items():
                strategy_version = binding.get("strategy_version")
                preset_id = binding.get("preset_id")
                preset_version = binding.get("preset_version")
                preset_digest = binding.get("preset_digest")
                if not all(type(value) is str and value for value in (
                    strategy_version, preset_id, preset_version, preset_digest,
                )):
                    missing.append({
                        "source": "StrategyWorkspaceStore", "reason": "APPROVED_PRESET_REFERENCE_INCOMPLETE",
                        "record_id": run_id[:200],
                    })
                    continue
                key = (preset_id, preset_version, preset_digest)
                previous_ref = version_refs.get(strategy_version)
                if previous_ref is not None and previous_ref != key:
                    approved[strategy_version] = {
                        "status": "CONFLICTING_APPROVED_PRESET_REFERENCES",
                        "strategy_version": strategy_version,
                        "preset": None,
                        "strategy_description": None,
                        "description_source": "UNAVAILABLE",
                        "strategy_version_record": None,
                    }
                    missing.append({
                        "source": "StrategyWorkspaceStore", "reason": "STRATEGY_VERSION_PRESET_CONFLICT",
                        "record_id": run_id[:200],
                    })
                    continue
                version_refs[strategy_version] = key
                preset = presets.get(key)
                if preset is None:
                    get_preset = getattr(owner, "get_executable_preset", None)
                    if callable(get_preset) and preset_version.isdecimal():
                        try:
                            item = get_preset(
                                expected_account_id=self.account_id, preset_id=preset_id,
                                preset_version=int(preset_version), preset_digest=preset_digest,
                            )
                            if (
                                isinstance(item, Mapping)
                                and item.get("account_id") == self.account_id
                                and item.get("preset_id") == preset_id
                                and str(item.get("preset_version")) == preset_version
                                and item.get("preset_digest") == preset_digest
                            ):
                                preset = self._preset_projection(item)
                        except Exception:
                            preset = None
                if preset is not None and preset.get("strategy_version") != strategy_version:
                    preset = None
                    missing.append({
                        "source": "StrategyWorkspaceStore", "reason": "PRESET_STRATEGY_VERSION_MISMATCH",
                        "record_id": run_id[:200],
                    })
                exact_version = next((row for row in rows if row.get("version_id") == strategy_version), None)
                if preset is None:
                    missing.append({
                        "source": "StrategyWorkspaceStore", "reason": "APPROVED_PRESET_NOT_RESOLVED",
                        "record_id": run_id[:200],
                    })
                approved[strategy_version] = {
                    "status": "EXACT_APPROVED_PRESET" if preset is not None else "UNVERIFIED",
                    "strategy_version": strategy_version,
                    "preset": preset,
                    "strategy_description": (
                        exact_version.get("content") if preset is not None and exact_version is not None else
                        (preset.get("title") if preset is not None else None)
                    ),
                    "description_source": (
                        "EXACT_STRATEGY_VERSION" if preset is not None and exact_version is not None else
                        ("APPROVED_PRESET_TITLE" if preset is not None else "UNAVAILABLE")
                    ),
                    "strategy_version_record": exact_version if preset is not None else None,
                }
                if preset is not None and exact_version is None:
                    missing.append({
                        "source": "StrategyWorkspaceStore", "reason": "EXACT_STRATEGY_DESCRIPTION_UNAVAILABLE",
                        "record_id": run_id[:200],
                    })
            source_status = "AVAILABLE" if presets or rows else "EMPTY"
            referenced_presets = [
                approved[version]["preset"] for version in sorted(approved)
                if approved[version].get("preset") is not None
            ]
            return approved, rows, self._source(
                "StrategyWorkspaceStore", source_status,
                _digest({
                    "presets": referenced_presets,
                    "versions": rows,
                }),
                "ACCOUNT_APPROVED_AND_PROFILE_VERSIONS",
            ), missing
        except Exception as exc:
            missing.append({
                "source": "StrategyWorkspaceStore",
                "reason": self._error_code(exc, "STRATEGY_READ_UNAVAILABLE"),
            })
            return {}, [], self._source("StrategyWorkspaceStore", "UNAVAILABLE", None, "PROFILE"), missing

    @staticmethod
    def _preset_projection(value: Mapping[str, Any]) -> dict[str, Any]:
        preset = value.get("preset")
        body = preset if isinstance(preset, Mapping) else {}
        return {
            "preset_id": value.get("preset_id"),
            "preset_version": value.get("preset_version"),
            "preset_digest": value.get("preset_digest"),
            "strategy_version": body.get("strategy_version"),
            "title": value.get("title"),
            "created_at": value.get("created_at"),
            "account_id": value.get("account_id"),
        }

    @staticmethod
    def _strategy_version_projection(value: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "version_id": value.get("version_id"),
            "strategy_id": value.get("strategy_id"),
            "version": value.get("version"),
            "title": value.get("title"),
            "content": _safe(value.get("content")[:2000]) if isinstance(value.get("content"), str) else None,
            "content_hash": value.get("content_hash"),
            "state": value.get("state"),
            "created_at": value.get("created_at"),
        }

    @staticmethod
    def _daily_nav_metrics(
        series: Mapping[str, Any] | None,
    ) -> tuple[dict[str, Any], dict[str, Any], list[dict[str, Any]]]:
        unavailable = {
            "value": None,
            "status": "UNAVAILABLE",
            "reason": "DAILY_NAV_SERIES_UNAVAILABLE",
        }
        if not isinstance(series, Mapping):
            return dict(unavailable), dict(unavailable), []

        calendar = series.get("calendar")
        calendar = calendar if isinstance(calendar, Mapping) else {}
        baseline = series.get("baseline")
        baseline = baseline if isinstance(baseline, Mapping) else {}
        expected = series.get("expected_trading_days")
        observations = series.get("observations")
        expected = expected if type(expected) is list else []
        observations = observations if type(observations) is list else []
        rows_by_day = {
            row.get("trading_day"): row for row in observations
            if isinstance(row, Mapping) and type(row.get("trading_day")) is str
        }
        qualified_points = [
            row for row in observations
            if isinstance(row, Mapping) and row.get("qualification") == "QUALIFIED"
        ]
        valid_points: list[tuple[str, Decimal, Mapping[str, Any]]] = []
        missing: list[dict[str, Any]] = []
        for day in expected:
            row = rows_by_day.get(day)
            if row is None or row.get("qualification") != "QUALIFIED":
                continue
            amount = _amount(row.get("nav"))
            if amount is not None and amount > 0:
                valid_points.append((day, amount, row))

        baseline_amount = (
            _amount(baseline.get("nav"))
            if baseline.get("qualification") == "QUALIFIED" else None
        )
        sample_coverage_complete = bool(
            calendar.get("range_covered") is True
            and expected
            and len(valid_points) == len(expected)
            and [day for day, _, _ in valid_points] == expected
        )
        valuation_natures = sorted({
            row.get("valuation", {}).get("nature")
            for row in [baseline, *(point[2] for point in valid_points)]
            if isinstance(row.get("valuation"), Mapping)
            and type(row["valuation"].get("nature")) is str
        })
        shared = {
            "source_nature": "QUALIFIED_LEDGER_VALUATION",
            "calendar_id": calendar.get("calendar_id"),
            "calendar_source": calendar.get("source"),
            "calendar_source_grade": calendar.get("source_grade"),
            "valuation_nature": valuation_natures[0] if len(valuation_natures) == 1 else (
                "MIXED" if valuation_natures else "UNKNOWN"
            ),
            "baseline_date": baseline.get("trading_day"),
            "baseline_nav": baseline.get("nav"),
            "trading_days_expected": len(expected),
            "trading_days_observed": len(valid_points),
            "calendar_range_covered": calendar.get("range_covered") is True,
            "sample_coverage": (
                "COMPLETE_DAILY_CLOSE_SAMPLE"
                if sample_coverage_complete else "PARTIAL_DAILY_CLOSE_SAMPLE"
            ),
            "sample_start_date": valid_points[0][0] if valid_points else None,
            "sample_end_date": valid_points[-1][0] if valid_points else None,
            "cash_flow_basis": "INITIAL_CASH_BASIS_MATCHED_NO_FLOW_ADJUSTMENT",
            "fee_treatment": "FEES_ALREADY_REFLECTED_IN_NAV_NO_SECOND_DEDUCTION",
            "causal_attribution": "ACCOUNT_LEVEL_NOT_STRATEGY_CAUSAL",
        }
        unavailable_return = {**unavailable, **shared}
        unavailable_drawdown = {
            **unavailable,
            "basis": "QUALIFIED_DAILY_CLOSE_NAV_SAMPLE",
            "continuous_time_maximum": False,
            **shared,
        }

        if baseline.get("qualification") != "QUALIFIED":
            reason = baseline.get("reason_code") or "BASELINE_SNAPSHOT_UNAVAILABLE"
            return (
                {**unavailable_return, "reason": reason},
                {**unavailable_drawdown, "reason": reason},
                missing,
            )
        if baseline_amount is None:
            return (
                {**unavailable_return, "reason": "BASELINE_NAV_UNVERIFIABLE"},
                {**unavailable_drawdown, "reason": "BASELINE_NAV_UNVERIFIABLE"},
                missing,
            )
        if baseline_amount <= 0:
            missing.append({
                "source": "DailyNavSnapshotStore",
                "reason": "NON_POSITIVE_BASELINE_NAV",
                "trading_day": baseline.get("trading_day"),
            })
            return (
                {**unavailable_return, "reason": "NON_POSITIVE_BASELINE_NAV"},
                {**unavailable_drawdown, "reason": "NON_POSITIVE_BASELINE_NAV"},
                missing,
            )
        if not expected:
            return (
                {**unavailable_return, "reason": "NO_TRADING_DAYS_IN_RANGE"},
                {**unavailable_drawdown, "reason": "NO_TRADING_DAYS_IN_RANGE"},
                missing,
            )

        cash_basis = baseline.get("initial_cash_basis_sha256")
        basis_rows = [baseline, *qualified_points]
        basis_digests = [row.get("initial_cash_basis_sha256") for row in basis_rows]
        basis_unverifiable = any(
            type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None
            for value in basis_digests
        )
        if (basis_unverifiable or len(set(basis_digests)) != 1
                or cash_basis != basis_digests[0]):
            reason = (
                "CASH_FLOW_BASIS_UNVERIFIABLE"
                if basis_unverifiable else "INCOMPARABLE_INITIAL_CASH_BASIS"
            )
            missing.append({
                "source": "DailyNavSnapshotStore",
                "reason": reason,
                "trading_day": baseline.get("trading_day"),
            })
            return (
                {**unavailable_return, "reason": reason},
                {**unavailable_drawdown, "reason": reason},
                missing,
            )
        if not valid_points:
            reason = (
                "CALENDAR_RANGE_OUTSIDE_COVERAGE"
                if calendar.get("range_covered") is not True
                else "NO_QUALIFIED_PERIOD_SNAPSHOTS"
            )
            return (
                {**unavailable_return, "reason": reason},
                {**unavailable_drawdown, "reason": reason},
                missing,
            )

        return_metric: dict[str, Any]
        if not sample_coverage_complete:
            reason = (
                "CALENDAR_RANGE_OUTSIDE_COVERAGE"
                if calendar.get("range_covered") is not True
                else "TRADING_DAY_NAV_COVERAGE_INCOMPLETE"
            )
            return_metric = {**unavailable_return, "reason": reason}
        else:
            ending_day, ending_nav, _ = valid_points[-1]
            return_pct = ((ending_nav / baseline_amount) - Decimal("1")) * Decimal("100")
            return_metric = {
                "value": format(return_pct, ".4f"),
                "status": "KNOWN",
                "basis": "QUALIFIED_DAILY_CLOSE_NAV_RATIO",
                "reason": None,
                "end_date": ending_day,
                "end_nav": format(ending_nav, "f"),
                **shared,
            }

        peak = baseline_amount
        peak_day = baseline.get("trading_day")
        worst_pct = Decimal("0")
        worst_day = None
        worst_peak_day = peak_day
        for day, nav, _ in valid_points:
            if nav > peak:
                peak, peak_day = nav, day
            drawdown = ((peak - nav) / peak) * Decimal("100")
            if drawdown > worst_pct:
                worst_pct, worst_day, worst_peak_day = drawdown, day, peak_day
        drawdown_metric = {
            "value": format(worst_pct, ".4f"),
            "status": "OBSERVED_SAMPLE_ONLY",
            "basis": "QUALIFIED_DAILY_CLOSE_NAV_SAMPLE",
            "reason": None if sample_coverage_complete else "TRADING_DAY_NAV_COVERAGE_INCOMPLETE",
            "continuous_time_maximum": False,
            "worst_observed_date": worst_day,
            "observed_peak_date": worst_peak_day,
            "note": (
                "Computed only from the prior qualified baseline and available qualified daily closes; "
                "this is not an intraday or continuous-time maximum drawdown."
            ),
            **shared,
        }
        return return_metric, drawdown_metric, missing

    def _build_summary(self, start: str, end: str, facts: Mapping[str, Any]) -> dict[str, Any]:
        orders = list(facts["orders"])
        fills = list(facts["fills"])
        ledger_available = facts["ledger_available"]
        complete = facts["ledger_complete"]
        metrics = self._metrics(orders, fills, complete=complete, available=ledger_available)
        position_flow = self._position_flow(fills, complete=complete, available=ledger_available)
        order_source_references = facts["order_source_references"]
        qualified_references = int(
            order_source_references["coverage"]["qualified_references"] or 0
        )
        qualified_versions = {
            row.get("strategy_version")
            for row in order_source_references["rows"]
            if row.get("status") == QUALIFIED_STATUS
            and type(row.get("strategy_version")) is str
        }
        unverified_versions = {
            row.get("strategy_version") for row in order_source_references["rows"]
            if row.get("status") != QUALIFIED_STATUS and row.get("evidence_type") != "NONE"
        }

        groups: dict[str, dict[str, Any]] = {}
        for run in facts["report_runs"]:
            version = run.get("strategy_version")
            if type(version) is not str or not version:
                continue
            group = groups.setdefault(version, self._empty_group(version))
            group["research_runs"].append({
                key: run.get(key) for key in (
                    "run_id", "task_id", "status", "created_at", "completed_at",
                    "time_basis", "binding_status", "source_sha256",
                )
            })
            actions = run.get("intent_actions")
            if isinstance(actions, list):
                for action in actions:
                    if isinstance(action, Mapping):
                        normalized = self._intent_side(action.get("action"))
                        if normalized is not None and type(action.get("instrument_id")) is str:
                            group["intent_counts"][
                                (action["instrument_id"], normalized)
                            ] = group["intent_counts"].get((action["instrument_id"], normalized), 0) + 1
        for order in orders:
            version = order.get("strategy_version")
            key = version if type(version) is str and version else "UNATTRIBUTED"
            group = groups.setdefault(key, self._empty_group(key))
            group["orders"].append(order)
        for fill in fills:
            version = fill.get("strategy_version")
            key = version if type(version) is str and version else "UNATTRIBUTED"
            group = groups.setdefault(key, self._empty_group(key))
            group["fills"].append(fill)

        for version, group in groups.items():
            group["approved_strategy"] = facts["approved_presets"].get(version, {
                "status": "UNVERIFIED",
                "strategy_version": version,
                "preset": None,
                "strategy_description": None,
                "description_source": "UNAVAILABLE",
                "strategy_version_record": None,
            })
            group_orders = group.pop("orders")
            group_fills = group.pop("fills")
            group["metrics"] = self._metrics(
                group_orders, group_fills,
                complete=complete, available=ledger_available,
            )
            group["research_deviation"] = self._research_deviation(
                group.pop("intent_counts"), group_orders, group["metrics"],
                has_runs=bool(group["research_runs"]),
                source_reference_qualified=version in qualified_versions,
                source_reference_unknown=(
                    version in unverified_versions
                    or order_source_references["coverage"]["status"] != "COMPLETE"
                ),
            )
            group["research_run_ids"] = sorted(
                row["run_id"] for row in group["research_runs"]
                if isinstance(row, Mapping) and isinstance(row.get("run_id"), str)
            )
        strategy_groups = [groups[key] for key in sorted(groups)]

        missing = list(facts["missing"])
        for fill in fills:
            if type(fill.get("quantity")) is not int or fill["quantity"] <= 0:
                missing.append({
                    "source": "PaperLedgerStore", "reason": "FILL_QUANTITY_UNKNOWN",
                    "record_id": fill["order_id"],
                })
            if _amount(fill.get("fees")) is None:
                missing.append({
                    "source": "PaperLedgerStore", "reason": "FILL_FEE_UNKNOWN",
                    "record_id": fill["order_id"],
                })
            if fill.get("side") == "SELL" and _amount(fill.get("realized_pnl")) is None:
                reason = fill.get("realized_pnl_reason")
                missing.append({
                    "source": "PaperLedgerStore",
                    "reason": reason if type(reason) is str and reason else "SELL_REALIZED_PNL_UNKNOWN",
                    "record_id": fill["order_id"],
                })
            elif fill.get("side") not in {"BUY", "SELL"}:
                missing.append({
                    "source": "PaperLedgerStore", "reason": "FILL_SIDE_UNKNOWN",
                    "record_id": fill["order_id"],
                })
        if facts["report_runs"] and qualified_references == 0 and ledger_available:
            missing.append({
                "source": "ResearchReportOwner",
                "reason": (
                    "RUN_TO_ORDER_LINK_NOT_PERSISTED"
                    if order_source_references["coverage"]["status"] == "COMPLETE"
                    and order_source_references["coverage"]["orders_with_round_binding"] == 0
                    else "ORDER_SOURCE_REFERENCE_UNVERIFIED"
                ),
            })
        elif qualified_references:
            for row in order_source_references["rows"]:
                if row.get("status") == QUALIFIED_STATUS:
                    continue
                reason = row.get("reason")
                entry = {
                    "source": "StrategySourceAttribution",
                    "reason": (
                        reason if type(reason) is str and reason
                        else "ORDER_ROUND_REFERENCE_UNKNOWN"
                    ),
                }
                record_id = row.get("order_id")
                if record_id is not None:
                    entry["record_id"] = str(record_id)[:200]
                missing.append(entry)
        research_deviation = {
            "status": "AGGREGATE_OBSERVATION_ONLY" if facts["report_runs"] else "UNAVAILABLE",
            "causal_attribution": "NOT_PROVEN",
            "method": "EXACT_STRATEGY_VERSION_AND_INSTRUMENT_SIDE_AGGREGATES",
            "note": (
                "Research intents and Ledger orders are grouped by the exact strategy version, "
                "but no source reference is qualified from the available report facts. Differences are observations, "
                "not causal explanations."
            ) if facts["report_runs"] and qualified_references == 0 else (
                "Research intents and Ledger orders are grouped by the exact strategy version. "
                "Qualified order source references identify only which research round or result "
                "an order adopted; orders without such a reference remain unknown per order, and "
                "differences are observations, not causal explanations."
            ) if facts["report_runs"] else None,
            "by_strategy_version": [
                {"strategy_version": row["strategy_version"], "comparison": row["research_deviation"]}
                for row in strategy_groups if row["research_runs"]
            ],
        }
        return_pct, max_drawdown_pct, nav_metric_missing = self._daily_nav_metrics(
            facts.get("daily_nav_series"),
        )
        if not isinstance(facts.get("daily_nav_series"), Mapping):
            nav_reason = next((
                row.get("reason") for row in facts["missing"]
                if isinstance(row, Mapping)
                and row.get("source") == "DailyNavSnapshotStore"
                and type(row.get("reason")) is str
            ), "DAILY_NAV_SERIES_UNAVAILABLE")
            return_pct["reason"] = nav_reason
            max_drawdown_pct["reason"] = nav_reason
        missing.extend(nav_metric_missing)
        existing_nav_missing = {
            row.get("reason") for row in missing
            if isinstance(row, Mapping) and row.get("source") == "DailyNavSnapshotStore"
        }
        for metric in (return_pct, max_drawdown_pct):
            reason = metric.get("reason")
            if type(reason) is str and reason not in existing_nav_missing:
                missing.append({"source": "DailyNavSnapshotStore", "reason": reason})
                existing_nav_missing.add(reason)
        now = datetime.now(timezone.utc).isoformat()
        sources_digest = facts["source_digest"]
        source_rows = list(facts["sources"])
        status = "COMPLETE" if not missing else "PARTIAL"
        summary = {
            "schema_id": SCHEMA_ID,
            "account_id": self.account_id,
            "period": {"start_date": start, "end_date": end, "date_basis": "ASIA_SHANGHAI"},
            "generated_at": now,
            "status": status,
            "metrics": metrics,
            "position_changes": position_flow,
            "strategy_groups": strategy_groups,
            "research_deviation": research_deviation,
            "order_source_references": order_source_references,
            "return_pct": return_pct,
            "max_drawdown_pct": max_drawdown_pct,
            "sources": source_rows,
            "source_digest": sources_digest,
            "missing": self._dedupe_missing(missing),
            "advice": {"status": "NOT_REQUESTED", "authority": "ADVISORY_ONLY", "suggestions": []},
            "authority": "READ_ONLY_FINANCIAL_STRATEGY_AND_RISK",
        }
        advice_digest = _digest(summary["advice"])
        summary["summary_id"] = "STRATSUM-" + hashlib.sha256(
            _canonical([self.account_id, start, end, sources_digest, advice_digest]).encode("utf-8")
        ).hexdigest()[:24]
        summary["summary_digest"] = _digest(summary)
        return summary

    @staticmethod
    def _empty_group(version: str) -> dict[str, Any]:
        return {
            "strategy_version": version,
            "approved_strategy": None,
            "research_runs": [],
            "research_run_ids": [],
            "orders": [],
            "fills": [],
            "intent_counts": {},
        }

    @staticmethod
    def _metrics(orders: list[Mapping[str, Any]], fills: list[Mapping[str, Any]], *, complete: bool, available: bool):
        order_sides: dict[str, int] = {}
        for order in orders:
            side = order.get("side")
            if type(side) is str:
                order_sides[side] = order_sides.get(side, 0) + 1
        fill_sides: dict[str, int] = {}
        fill_quantity = 0
        quantity_complete = complete
        fees = Decimal("0")
        fees_complete = complete
        realized = Decimal("0")
        realized_complete = complete
        has_realized_fill = False
        for fill in fills:
            side = fill.get("side")
            if type(side) is str:
                fill_sides[side] = fill_sides.get(side, 0) + 1
            quantity = fill.get("quantity")
            if type(quantity) is int and quantity > 0:
                fill_quantity += quantity
            else:
                quantity_complete = False
            fee = _amount(fill.get("fees"))
            if fee is None:
                fees_complete = False
            else:
                fees += fee
            if side == "SELL":
                has_realized_fill = True
                pnl = _amount(fill.get("realized_pnl"))
                if pnl is None:
                    realized_complete = False
                else:
                    realized += pnl
            elif side != "BUY":
                realized_complete = False
        return {
            "orders": {
                "accepted_count": len(orders) if available else None,
                "status": "UNAVAILABLE" if not available else "KNOWN" if complete else "INCOMPLETE",
                "by_side": order_sides,
                "time_basis": "LEDGER_ACCEPTED_AT_ASIA_SHANGHAI",
            },
            "fills": {
                "count": len(fills) if available else None,
                "quantity": fill_quantity if quantity_complete and available else None,
                "quantity_status": "UNAVAILABLE" if not available else "KNOWN" if quantity_complete else "INCOMPLETE",
                "status": "UNAVAILABLE" if not available else "KNOWN" if complete else "INCOMPLETE",
                "by_side": fill_sides,
                "time_basis": "LEDGER_FILL_OCCURRED_AT_ASIA_SHANGHAI",
            },
            "actual_fees": {
                "value": format(fees, "f") if fees_complete and available else None,
                "currency": "CNY",
                "status": "UNAVAILABLE" if not available else "KNOWN" if fees_complete else "INCOMPLETE",
                "source_field": "Ledger.fill_progress.fills[].fees",
            },
            "realized_pnl": {
                "value": (
                    format(realized.quantize(Decimal("0.01")), "f")
                    if realized_complete and available else None
                ),
                "currency": "CNY",
                "status": "UNAVAILABLE" if not available else "KNOWN" if realized_complete else "INCOMPLETE",
                "basis": LEDGER_REALIZED_PNL_FORMULA,
                "source_fields": [
                    "Ledger.fill_progress.fills[].gross",
                    "Ledger.fill_progress.fills[].fees",
                    "Ledger.fill_progress.fills[].cost_basis",
                ],
                "includes_realized_fills": has_realized_fill,
            },
        }

    @staticmethod
    def _position_flow(fills: list[Mapping[str, Any]], *, complete: bool, available: bool) -> dict[str, Any]:
        by_instrument: dict[str, dict[str, int]] = {}
        valid = True
        for fill in fills:
            instrument = fill.get("instrument_id")
            quantity = fill.get("quantity")
            side = fill.get("side")
            if type(instrument) is not str or not instrument or type(quantity) is not int or quantity <= 0 or side not in {"BUY", "SELL"}:
                valid = False
                continue
            row = by_instrument.setdefault(instrument, {"buy_filled_quantity": 0, "sell_filled_quantity": 0})
            row["buy_filled_quantity" if side == "BUY" else "sell_filled_quantity"] += quantity
        for row in by_instrument.values():
            row["net_fill_quantity"] = row["buy_filled_quantity"] - row["sell_filled_quantity"]
        return {
            "status": "TRADE_FLOW_ONLY" if valid and complete and available else "PARTIAL_TRADE_FLOW",
            "method": "BUY_FILL_QUANTITY_MINUS_SELL_FILL_QUANTITY",
            "by_instrument": by_instrument,
            "opening_and_closing_holdings": "NOT_RECONSTRUCTED",
        }

    @staticmethod
    def _intent_side(value: Any) -> str | None:
        if type(value) is not str:
            return None
        action = value.upper()
        if action in {"BUY", "ADD", "INCREASE"}:
            return "BUY"
        if action in {"SELL", "REDUCE", "EXIT"}:
            return "SELL"
        return None

    @staticmethod
    def _research_deviation(
        intent_counts: Mapping[Any, int],
        orders: list[Mapping[str, Any]],
        metrics: Mapping[str, Any],
        *,
        has_runs: bool,
        source_reference_qualified: bool = False,
        source_reference_unknown: bool = False,
    ):
        if not has_runs:
            return {"status": "NO_RESEARCH_RUNS", "aggregate_differences": [], "causal_attribution": "NOT_APPLICABLE"}
        order_counts: dict[tuple[str, str], int] = {}
        for order in orders:
            instrument = order.get("instrument_id")
            side = order.get("side")
            if type(instrument) is str and side in {"BUY", "SELL"}:
                key = (instrument, side)
                order_counts[key] = order_counts.get(key, 0) + 1
        if not intent_counts:
            return {
                "status": "INTENTS_UNAVAILABLE",
                "aggregate_differences": [],
                "order_side_counts": dict(metrics.get("orders", {}).get("by_side", {})),
                "causal_attribution": "NOT_PROVEN",
            }
        differences = []
        for instrument, side in sorted(set(intent_counts) | set(order_counts)):
            intended = intent_counts.get((instrument, side), 0)
            observed = order_counts.get((instrument, side), 0)
            if intended != observed:
                differences.append({
                    "instrument_id": instrument,
                    "side": side,
                    "actionable_intent_count": intended,
                    "accepted_order_count": observed,
                    "difference": observed - intended,
                })
        return {
            "status": "AGGREGATE_DIFFERENCE_OBSERVED" if differences else "AGGREGATE_COUNTS_MATCH",
            "aggregate_differences": differences,
            "intent_action_count": sum(intent_counts.values()),
            "order_side_counts": dict(metrics.get("orders", {}).get("by_side", {})),
            "causal_attribution": "NOT_PROVEN",
            "reason": (
                "SOURCE_REFERENCE_ONLY_NOT_CAUSAL"
                if source_reference_qualified
                else "SOURCE_REFERENCE_UNVERIFIED_NOT_CAUSAL"
                if source_reference_unknown else "NO_DURABLE_RUN_TO_ORDER_REFERENCE"
            ),
        }

    def _add_advice(self, summary: dict[str, Any]) -> dict[str, Any]:
        if self.model_explainer is None and self.model_explainer_unavailable_reason is None:
            return summary
        advice_source = {
            "owner": self.model_explainer_source,
            "adapter": (
                "aq_next.research.strategy_summary_explainer.bind_strategy_summary_explainer"
                if self.model_explainer_source == "PaperApplication.explain_strategy_summary"
                else None
            ),
            "scope": "ACCOUNT",
            "method": "MODEL_ADVISORY_ONLY",
        }
        attempt_request_id: str | None = None
        if self.model_explainer is None:
            reason = self.model_explainer_unavailable_reason or "MODEL_EXPLANATION_UNAVAILABLE"
            retry_action = (
                "RETRY_AFTER_MODEL_RUNTIME_RECOVERY"
                if reason == "MODEL_RUNTIME_CLOSED"
                else "RETRY_AFTER_MODEL_CONFIGURATION"
            )
            summary["advice"] = {
                "status": "UNAVAILABLE",
                "authority": "ADVISORY_ONLY",
                "suggestions": [],
                "usage": None,
                "source": advice_source,
                "reason": reason,
                "retry_required": True,
                "retry_action": retry_action,
                "strategy_or_risk_changes_applied": False,
            }
            summary["missing"] = self._dedupe_missing([
                *summary["missing"],
                {"source": "ModelExplainer", "reason": reason},
            ])
            summary["status"] = "PARTIAL"
            return self._finalize_advice(summary)

        facts = {
            key: summary[key] for key in (
                "period", "metrics", "position_changes", "strategy_groups",
                "research_deviation", "return_pct", "max_drawdown_pct", "missing",
            )
        }
        references = summary.get("order_source_references")
        if isinstance(references, Mapping):
            source_rows = references.get("rows", [])
            source_rows = source_rows if isinstance(source_rows, list) else []
            projection = {key: references.get(key) for key in (
                "schema_id", "status", "boundary", "causal_attribution",
                "historical_risk_upgraded", "coverage",
            )}
            projection["rows"] = [
                {key: row.get(key) for key in (
                    "status", "reason", "evidence_type", "order_id", "round_key",
                    "strategy_version", "terms_digest", "run", "binding",
                )} for row in source_rows[:16] if isinstance(row, Mapping)
            ]
            projection["projection_truncated"] = len(source_rows) > 16
            projection["unshown_rows"] = max(0, len(source_rows) - 16)
            facts["research_deviation"] = {
                **facts["research_deviation"], "order_source_references": projection,
            }
        attempt_request_id = "strategy-summary-" + uuid.uuid4().hex
        facts["_strategy_summary_request_id"] = attempt_request_id
        try:
            raw = self.model_explainer(_safe(facts))
            if isinstance(raw, str):
                suggestions = [raw]
                usage = None
                receipt = None
            elif isinstance(raw, Mapping):
                suggestions = raw.get("suggestions", [])
                usage_raw = raw.get("usage")
                if usage_raw is not None and not isinstance(usage_raw, Mapping):
                    raise StrategySummaryError("MODEL_RECEIPT_INVALID")
                usage = (
                    _safe_model_receipt(usage_raw)
                    if isinstance(usage_raw, Mapping) else None
                )
                if isinstance(usage, Mapping):
                    usage_request_id = usage.get("request_id")
                    if usage_request_id is not None and usage_request_id != attempt_request_id:
                        raise StrategySummaryError("MODEL_RECEIPT_INVALID")
                    purpose = usage.get("purpose")
                    if purpose is not None and purpose != "STRATEGY_SUMMARY_ADVISORY":
                        raise StrategySummaryError("MODEL_RECEIPT_INVALID")
                receipt_raw = raw.get("receipt")
                receipt = (
                    _safe_model_receipt(receipt_raw)
                    if isinstance(receipt_raw, (Mapping, list, tuple)) else None
                )
            else:
                raise StrategySummaryError("MODEL_RESPONSE_INVALID")
            if not isinstance(suggestions, (list, tuple)):
                raise StrategySummaryError("MODEL_RESPONSE_INVALID")
            cleaned = [
                _safe(item) for item in suggestions[:10]
                if type(item) is str and item.strip()
            ]
            advice = {
                "status": "AVAILABLE" if cleaned else "EMPTY",
                "authority": "ADVISORY_ONLY",
                "suggestions": cleaned,
                "request_id": attempt_request_id,
                "usage": usage,
                "source": advice_source,
                "retry_required": False,
                "retry_action": None,
                "strategy_or_risk_changes_applied": False,
            }
            if receipt is not None:
                advice["receipt"] = receipt
            summary["advice"] = advice
        except Exception as exc:
            reason = self._error_code(exc, "MODEL_EXPLANATION_UNAVAILABLE")
            status = "BUSY" if reason == "MODEL_BUSY_RETRY" else "FAILED"
            summary["advice"] = {
                "status": status,
                "authority": "ADVISORY_ONLY",
                "suggestions": [],
                "request_id": attempt_request_id,
                "usage": None,
                "source": advice_source,
                "reason": reason,
                "retry_required": True,
                "retry_action": "RETRY_GENERATE_WITH_NEW_REQUEST_ID",
                "strategy_or_risk_changes_applied": False,
            }
            summary["missing"] = self._dedupe_missing([
                *summary["missing"],
                {"source": "ModelExplainer", "reason": reason},
            ])
            summary["status"] = "PARTIAL"
        return self._finalize_advice(summary)

    def _finalize_advice(self, summary: dict[str, Any]) -> dict[str, Any]:
        # Advice is not a source of accounting or strategy-approval facts.
        summary.pop("summary_digest", None)
        summary["summary_id"] = "STRATSUM-" + hashlib.sha256(
            _canonical([
                self.account_id, summary["period"], summary["source_digest"],
                _digest(summary["advice"]),
            ]).encode("utf-8")
        ).hexdigest()[:24]
        summary["summary_digest"] = _digest(summary)
        return summary

    def _find_reusable_success(
        self, start: str, end: str, source_digest: str,
    ) -> dict[str, Any] | None:
        """Reuse a successful model report for an unchanged period and source head."""
        with self.profile_lease.operation(), self.profile_lease.sqlite_connection_scope(self.db_path):
            with self._connect(write=False) as db:
                if db is None:
                    return None
                rows = db.execute(
                    "SELECT payload_json FROM strategy_summaries "
                    "WHERE account_id=? AND start_date=? AND end_date=? AND source_digest=? "
                    "ORDER BY generated_at DESC,summary_id DESC LIMIT ?",
                    (self.account_id, start, end, source_digest, self.max_records),
                ).fetchall()
        for row in rows:
            try:
                saved = json.loads(row[0])
            except (TypeError, ValueError, json.JSONDecodeError) as exc:
                raise StrategySummaryError("SUMMARY_STORE_INVALID") from exc
            if (not isinstance(saved, Mapping)
                    or saved.get("account_id") != self.account_id
                    or saved.get("source_digest") != source_digest
                    or saved.get("period") != {
                        "start_date": start, "end_date": end,
                        "date_basis": "ASIA_SHANGHAI",
                    }
                    or saved.get("summary_digest") != _digest({
                        key: value for key, value in saved.items()
                        if key != "summary_digest"
                    })):
                raise StrategySummaryError("SUMMARY_STORE_INVALID")
            advice = saved.get("advice")
            if (isinstance(advice, Mapping)
                    and advice.get("status") in {"AVAILABLE", "EMPTY"}):
                return dict(saved)
        return None

    def _append_summary(self, summary: Mapping[str, Any]) -> dict[str, Any]:
        payload = _canonical(summary)
        try:
            with self.profile_lease.commit_operation(), self.profile_lease.sqlite_connection_scope(self.db_path):
                with self._connect(write=True) as db:
                    assert db is not None
                    db.execute("BEGIN IMMEDIATE")
                    db.execute(
                        "CREATE TABLE IF NOT EXISTS strategy_summaries ("
                        "summary_id TEXT PRIMARY KEY, account_id TEXT NOT NULL, "
                        "start_date TEXT NOT NULL, end_date TEXT NOT NULL, generated_at TEXT NOT NULL, "
                        "source_digest TEXT NOT NULL, payload_json TEXT NOT NULL, "
                        "UNIQUE(account_id,start_date,end_date,source_digest,summary_id))"
                    )
                    db.execute(
                        "CREATE INDEX IF NOT EXISTS ix_strategy_summaries_account_time "
                        "ON strategy_summaries(account_id,generated_at DESC,summary_id DESC)"
                    )
                    db.execute(
                        "CREATE TRIGGER IF NOT EXISTS strategy_summaries_no_update "
                        "BEFORE UPDATE ON strategy_summaries BEGIN "
                        "SELECT RAISE(ABORT,'STRATEGY_SUMMARY_APPEND_ONLY'); END"
                    )
                    db.execute(
                        "CREATE TRIGGER IF NOT EXISTS strategy_summaries_no_delete "
                        "BEFORE DELETE ON strategy_summaries BEGIN "
                        "SELECT RAISE(ABORT,'STRATEGY_SUMMARY_APPEND_ONLY'); END"
                    )
                    existing = db.execute(
                        "SELECT account_id,payload_json FROM strategy_summaries WHERE summary_id=?",
                        (summary["summary_id"],),
                    ).fetchone()
                    if existing is not None:
                        existing_summary = json.loads(existing[1])
                        if (
                            existing[0] != self.account_id
                            or existing_summary.get("summary_id") != summary.get("summary_id")
                            or existing_summary.get("source_digest") != summary.get("source_digest")
                            or existing_summary.get("summary_digest") != _digest({
                                key: value for key, value in existing_summary.items()
                                if key != "summary_digest"
                            })
                        ):
                            raise StrategySummaryError("SUMMARY_ID_CONFLICT")
                        db.commit()
                        return existing_summary
                    db.execute(
                        "INSERT INTO strategy_summaries "
                        "(summary_id,account_id,start_date,end_date,generated_at,source_digest,payload_json) "
                        "VALUES(?,?,?,?,?,?,?)",
                        (
                            summary["summary_id"], self.account_id,
                            summary["period"]["start_date"], summary["period"]["end_date"],
                            summary["generated_at"], summary["source_digest"], payload,
                        ),
                    )
                    db.commit()
                    return json.loads(payload)
        except StrategySummaryError:
            raise
        except (ProfileLeaseError, PathGuardError, OSError, sqlite3.Error, ValueError) as exc:
            raise StrategySummaryError("SUMMARY_PERSISTENCE_FAILED") from exc

    @contextmanager
    def _connect(self, *, write: bool) -> Iterator[sqlite3.Connection | None]:
        try:
            self.profile_lease.assert_store_path(self.db_path)
            assert_owned_directory(self.profile_root)
            owned = assert_sqlite_owned_paths(self.db_path, allow_missing=True)
            if not write and owned is None:
                yield None
                return
            if write:
                db = sqlite3.connect(self.db_path, timeout=5, isolation_level=None)
                db.execute("PRAGMA foreign_keys=ON")
            else:
                db = sqlite3.connect(
                    self.db_path.as_uri() + "?mode=ro", uri=True,
                    timeout=5, isolation_level=None,
                )
                db.execute("PRAGMA query_only=ON")
            db.row_factory = sqlite3.Row
            try:
                self.profile_lease.assert_store_path(self.db_path)
                assert_sqlite_owned_paths(self.db_path, allow_missing=write)
                yield db
            finally:
                db.close()
        except (ProfileLeaseError, PathGuardError, OSError, sqlite3.Error) as exc:
            raise StrategySummaryError("SUMMARY_STORE_UNAVAILABLE") from exc

    def _encode_cursor(self, generated_at: str, summary_id: str) -> str:
        raw = _canonical([_digest(self.account_id), generated_at, summary_id]).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    def _decode_cursor(self, cursor: Any) -> tuple[str, str]:
        if type(cursor) is not str or not 1 <= len(cursor) <= 1024:
            raise StrategySummaryError("CURSOR_INVALID")
        try:
            raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
            value = json.loads(raw.decode("utf-8"))
        except (ValueError, UnicodeError, json.JSONDecodeError, binascii.Error):
            raise StrategySummaryError("CURSOR_INVALID") from None
        if (
            type(value) is not list or len(value) != 3
            or value[0] != _digest(self.account_id)
            or type(value[1]) is not str or type(value[2]) is not str
        ):
            raise StrategySummaryError("CURSOR_INVALID")
        return value[1], value[2]

    @staticmethod
    def _source(owner: str, status: str, head: str | None, scope: str) -> dict[str, Any]:
        return {
            "owner": owner,
            "status": status,
            "scope": scope,
            "method": "ORIGINAL_OWNER_READ_ONLY_API",
            "head_sha256": head,
        }

    @staticmethod
    def _dedupe_missing(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        result: list[dict[str, Any]] = []
        seen: set[str] = set()
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            item = _safe(dict(row))
            key = _canonical(item)
            if key not in seen:
                seen.add(key)
                result.append(item)
        return result

    @staticmethod
    def _error_code(exc: Exception, fallback: str) -> str:
        code = getattr(exc, "code", None)
        if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,100}", code):
            return code
        return fallback

    @classmethod
    def create_for_bound_host(
        cls,
        profile_root: str | Path,
        profile_lease: ProfileLease,
        account_id: str,
        *,
        paper_application: Any | None = None,
        ledger: Any | None = None,
        strategy_store: Any | None = None,
        report_owner: Any | None = None,
        model_explainer: Callable[[Mapping[str, Any]], Any] | None = None,
    ) -> "StrategySummaryService":
        """Bind existing host owners; a cold host only opens existing stores."""
        root = Path(profile_root).expanduser().absolute()
        if type(profile_lease) is not ProfileLease:
            raise StrategySummaryError("PROFILE_LEASE_REQUIRED")
        try:
            profile_lease.assert_owner()
            if root.resolve() != Path(profile_lease.profile_root).resolve():
                raise StrategySummaryError("PROFILE_BINDING_INVALID")
        except StrategySummaryError:
            raise
        except (ProfileLeaseError, OSError, ValueError) as exc:
            raise StrategySummaryError("PROFILE_BINDING_INVALID") from exc

        model_explainer_unavailable_reason: str | None = None
        model_explainer_source = "CALLBACK"
        if paper_application is not None:
            try:
                from aq_next.paper_application import require_issued_paper_application

                issued = require_issued_paper_application(paper_application)
            except Exception as exc:
                raise StrategySummaryError("PAPER_APPLICATION_OWNER_INVALID") from exc
            if (
                getattr(issued, "_profile_lease", None) is not profile_lease
                or Path(getattr(issued, "_profile_dir", root)).resolve() != root.resolve()
                or getattr(getattr(issued, "spec", None), "account_id", None) != account_id
            ):
                raise StrategySummaryError("PAPER_APPLICATION_OWNER_MISMATCH")
            runtime = getattr(issued, "_runtime", None)
            host_ledger = getattr(runtime, "_ledger", None)
            if ledger is None:
                ledger = host_ledger
            elif ledger is not host_ledger:
                raise StrategySummaryError("LEDGER_OWNER_MISMATCH")
            if model_explainer is None:
                try:
                    from aq_next.research.strategy_summary_explainer import (
                        bind_strategy_summary_explainer,
                    )

                    binding = bind_strategy_summary_explainer(issued)
                except Exception as exc:
                    raise StrategySummaryError("MODEL_EXPLAINER_BINDING_INVALID") from exc
                model_explainer = binding.model_explainer
                model_explainer_unavailable_reason = binding.model_explainer_unavailable_reason
                model_explainer_source = "PaperApplication.explain_strategy_summary"

        if ledger is None and (root / "paper.sqlite3").is_file():
            from aq_next.persistence.ledger import PaperLedgerStore

            # PaperLedgerStore construction is path-only; snapshot() is a
            # mode=ro observation and does not initialize a missing Ledger.
            ledger = PaperLedgerStore(
                root / "paper.sqlite3", policies={}, calendars={},
                profile_lease=profile_lease,
            )
        if strategy_store is None:
            from aq_next.strategy_workspace import StrategyWorkspaceStore

            strategy_store = StrategyWorkspaceStore(root, profile_lease=profile_lease)
        if report_owner is None:
            from aq_next.research.team_records import TeamRecordStore

            report_owner = TeamRecordStore(root, profile_lease=profile_lease)
        service = cls(
            root, profile_lease, account_id=account_id, ledger=ledger,
            strategy_store=strategy_store, report_owner=report_owner,
            model_explainer=model_explainer,
            model_explainer_unavailable_reason=model_explainer_unavailable_reason,
            model_explainer_source=model_explainer_source,
        )
        if paper_application is not None:
            reader = getattr(issued, "read_only_strategy_summary_daily_nav", None)
            if (not callable(reader) or getattr(reader, "__self__", None) is not issued):
                raise StrategySummaryError("DAILY_NAV_OWNER_BINDING_INVALID")
            service._daily_nav_reader = reader
        return service


def create_for_bound_host(
    profile_root: str | Path,
    profile_lease: ProfileLease,
    account_id: str,
    **owners: Any,
) -> StrategySummaryService:
    """Module-level adapter for host assembly without owning its lifecycle."""
    allowed = {"paper_application", "ledger", "strategy_store", "report_owner", "model_explainer"}
    if set(owners) - allowed:
        raise StrategySummaryError("FACTORY_FIELDS_INVALID")
    return StrategySummaryService.create_for_bound_host(
        profile_root, profile_lease, account_id, **owners,
    )


__all__ = [
    "SCHEMA_ID", "StrategySummaryError", "StrategySummaryService",
    "create_for_bound_host",
]
