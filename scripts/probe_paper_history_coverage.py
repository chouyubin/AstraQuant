"""D0-2 read-only probe of existing free-data history seams.

The probe calls only existing public-data producers. Returned rows are evidence
of source output, not a historical replay qualification. The script never opens
an account/profile, calls a model, or submits a trade.
"""
from __future__ import annotations

import argparse
from collections.abc import Mapping
from dataclasses import asdict, is_dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
import hashlib
import importlib.metadata
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
SHANGHAI = timezone(timedelta(hours=8))
SCHEMA = "aqn-free-history-coverage/3"
OBSERVATION_CLOCK_BASIS = "SYSTEM_CLOCK_UNVERIFIED"
OBSERVATION_CLOCK_LIMITATION = (
    "Diagnostic cutoff observations cannot qualify historical acquisition time or "
    "financial PIT under an unverified system clock."
)
JOBS = (
    "efinance_daily", "efinance_minute", "akshare_daily", "akshare_minute",
    "official_directory", "financials",
)
DAILY_JOBS = ("efinance_daily", "akshare_daily")
MINUTE_JOBS = ("efinance_minute", "akshare_minute")
DOMAINS = (
    "DAILY_RAW", "MINUTE_RAW", "HISTORICAL_MEMBERSHIP", "SECURITY_STATUS",
    "FINANCIALS_PIT", "NEWS_PIT", "CORPORATE_ACTIONS_PIT",
)
SOURCE_FILES = (
    "scripts/probe_paper_history_coverage.py",
    "src/aq_next/backtest_runner.py",
    "src/aq_next/data/paper_market_data.py",
    "src/aq_next/data/backtest_history_providers.py",
    "src/aq_next/data/backtest_history_cache.py",
    "src/aq_next/data/free_market_data.py",
    "src/aq_next/data/akshare_free_market_data.py",
    "src/aq_next/data/official_ashare_directory.py",
    "src/aq_next/data/observed_financials.py",
    "src/aq_next/data/snapshots.py",
    "src/aq_next/execution/lot_rules.py",
    "src/aq_next/execution/pretrade.py",
)
_STABLE_CODE = re.compile(r"^[A-Z0-9_]{1,96}$")


def _json(value: Any) -> Any:
    if is_dataclass(value):
        return asdict(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError(type(value).__name__)


def _requested_days(begin: date, end: date) -> tuple[date, ...]:
    return tuple(begin + timedelta(days=offset) for offset in range((end - begin).days + 1))


def _end_of_day(day: date) -> datetime:
    """Use the whole requested Shanghai date for financial PIT cutoffs."""
    return datetime.combine(day, time.max, SHANGHAI)


class _MemoizedFinancialTransport:
    """Make at most one upstream request per security in this probe process.

    ``ObservedFinancialsProvider`` retries a failed symbol on each explicit
    cutoff. Replaying the first bounded response/error prevents a 32-day
    diagnostic from turning one source failure into 32 network attempts.
    """

    def __init__(self, delegate):
        self._delegate = delegate
        self._responses = {}
        self._failures = {}

    def __call__(self, url, params, *, deadline_monotonic):
        from aq_next.data.observed_financials import FinancialDataError

        key = (url, tuple(sorted(params.items())))
        if key in self._failures:
            raise FinancialDataError(self._failures[key])
        if key in self._responses:
            return self._responses[key]
        try:
            response = self._delegate(url, params, deadline_monotonic=deadline_monotonic)
        except FinancialDataError as exc:
            self._failures[key] = exc.code
            raise
        self._responses[key] = response
        return response


def _normalise_symbols(values: list[str] | tuple[str, ...]) -> tuple[str, ...]:
    from aq_next.data.free_market_data import _validated_symbol_scope

    try:
        identities = _validated_symbol_scope(tuple(values))
    except Exception as exc:
        raise ValueError("symbols must be unique supported SH/SZ A-shares") from exc
    if not 1 <= len(identities) <= 10:
        raise ValueError("probe requires 1..10 unique securities")
    # The provider accepts bare codes, while the report always uses canonical
    # identities so rows can be joined without relying on caller spelling.
    return tuple(f"{code}.{exchange}" for code, exchange in identities)


def _validate_date_range(begin: date, end: date, *, today: date | None = None) -> tuple[date, ...]:
    if begin > end:
        raise ValueError("probe begin must not follow end")
    days = _requested_days(begin, end)
    if len(days) > 32:
        raise ValueError("probe range must be at most 32 requested calendar dates")
    local_today = today or datetime.now(SHANGHAI).date()
    if end >= local_today:
        raise ValueError("historical probe end must be before today in Asia/Shanghai")
    return days


def _is_within_build(path: Path) -> bool:
    build_root = (ROOT / "build").resolve()
    candidate = path.resolve()
    return candidate != build_root and candidate.is_relative_to(build_root)


def _probe(job: str, symbols: tuple[str, ...], begin: str, end: str) -> Any:
    if job == "official_directory":
        from aq_next.data.official_ashare_directory import OfficialAshareDirectoryProvider

        return OfficialAshareDirectoryProvider(deadline_seconds=30).fetch_directory().record()
    if job == "financials":
        from aq_next.data.observed_financials import (
            ObservedFinancialsProvider, RequestsFinancialTransport,
        )

        transport = _MemoizedFinancialTransport(RequestsFinancialTransport())
        provider = ObservedFinancialsProvider(
            clock=lambda: datetime.now(timezone.utc), transport=transport,
        )
        # Establish the actual current observation once, then query that same
        # in-process history at each full Shanghai-day cutoff. Never label a
        # current F10 response with a historical fetch clock. The memoized
        # transport also prevents a failed symbol from triggering one request
        # per requested date.
        historical_by_date = {}
        historical_cutoffs = {}
        first, last = date.fromisoformat(begin), date.fromisoformat(end)
        for day in _requested_days(first, last):
            cutoff = _end_of_day(day)
            batch = provider.fetch(symbols, knowledge_cutoff=cutoff)
            historical_cutoffs[day.isoformat()] = cutoff.isoformat()
            historical_by_date[day.isoformat()] = asdict(batch)
        current = provider.fetch(symbols)
        return {
            "historical_cutoffs": historical_cutoffs,
            "historical_by_date": historical_by_date,
            "current": asdict(current),
        }
    if job.startswith("efinance"):
        from aq_next.data.free_market_data import EfinanceAshareProvider

        provider = EfinanceAshareProvider()
    else:
        from aq_next.data.akshare_free_market_data import AkshareAshareProvider

        provider = AkshareAshareProvider()
    if job.endswith("daily"):
        return provider.fetch_daily(symbols, begin=begin, end=end, adjusted=False)
    if job.startswith("efinance"):
        return provider.fetch_intraday(symbols, begin=begin, end=end, minutes=1)
    # The existing Sina adapter has no begin/end argument. The result is
    # source-returned recent data and is filtered locally by requested date.
    return provider.fetch_intraday(symbols, minutes=1)


def _request_scope(job: str) -> str:
    if job in {"efinance_daily", "efinance_minute", "akshare_daily"}:
        return "SOURCE_REQUEST_BOUNDED_BY_BEGIN_END"
    if job == "akshare_minute":
        return "SOURCE_RECENT_ROWS_UNBOUNDED_LOCALLY_FILTERED_BY_DATE"
    if job == "financials":
        return "CURRENT_RESPONSE_REUSED_AT_EXPLICIT_HISTORICAL_CUTOFFS"
    if job == "official_directory":
        return "CURRENT_DIRECTORY_SNAPSHOT_ONLY"
    return "UNKNOWN"


def _safe_error_code(exc: Exception) -> str:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and _STABLE_CODE.fullmatch(code):
        return code
    name = type(exc).__name__
    return name if _STABLE_CODE.fullmatch(name) else "PROBE_SOURCE_ERROR"


def _write_json_new(path: Path, value: Any) -> None:
    encoded = json.dumps(value, default=_json, ensure_ascii=False, indent=2)
    with path.open("x", encoding="utf-8", newline="\n") as stream:
        stream.write(encoded)


def _worker(args: argparse.Namespace) -> None:
    target = args.output.resolve()
    if not _is_within_build(target) or not target.parent.is_dir() or target.is_dir():
        raise ValueError("worker output must be a new file inside an existing build subdirectory")
    started = datetime.now(timezone.utc).isoformat()
    try:
        value = _probe(args.worker, tuple(args.symbols), args.begin, args.end)
        result = {
            "job": args.worker,
            "request_scope": _request_scope(args.worker),
            "observation_clock_basis": OBSERVATION_CLOCK_BASIS,
            "observation_clock_limitation": OBSERVATION_CLOCK_LIMITATION,
            "probe_started_at": started,
            "probe_finished_at": datetime.now(timezone.utc).isoformat(),
            "status": "OBSERVED",
            "rows": value,
            "qualification": "NOT_GRANTED",
        }
    except Exception as exc:
        # Exception messages may contain request URLs, proxy details or source
        # payloads. Keep only stable provider classifications or the type.
        result = {
            "job": args.worker,
            "request_scope": _request_scope(args.worker),
            "observation_clock_basis": OBSERVATION_CLOCK_BASIS,
            "observation_clock_limitation": OBSERVATION_CLOCK_LIMITATION,
            "probe_started_at": started,
            "probe_finished_at": datetime.now(timezone.utc).isoformat(),
            "status": "UNAVAILABLE",
            "error_code": _safe_error_code(exc),
            "qualification": "NOT_GRANTED",
        }
    _write_json_new(target, result)


def _row_day(row: Mapping[str, Any]) -> str:
    value = row.get("trade_date", row.get("event_time"))
    if isinstance(value, (date, datetime)):
        return value.isoformat()[:10]
    if isinstance(value, str):
        return value[:10]
    return ""


def _job_results(results: list[dict[str, Any]], job: str) -> list[dict[str, Any]]:
    matches = [item for item in results if item.get("job") == job]
    if matches:
        return matches
    return [{"job": job, "status": "UNKNOWN", "error_code": "JOB_RESULT_MISSING"}]


def _status(result: Mapping[str, Any]) -> str:
    value = result.get("status")
    return value if value in {"OBSERVED", "UNAVAILABLE"} else "UNKNOWN"


def _bar_observation(result: Mapping[str, Any], symbol: str, day: str) -> dict[str, Any]:
    result_status = _status(result)
    request_scope = result.get("request_scope") or _request_scope(str(result.get("job", "")))
    if result_status != "OBSERVED":
        return {
            "job": result.get("job"), "status": result_status, "row_count": 0,
            "error_code": result.get("error_code"), "request_scope": request_scope,
            "first_returned_time": None, "last_returned_time": None,
        }
    rows = result.get("rows")
    if not isinstance(rows, (list, tuple)):
        return {
            "job": result.get("job"), "status": "UNKNOWN", "row_count": 0,
            "error_code": "RESULT_ROWS_INVALID", "request_scope": request_scope,
            "first_returned_time": None, "last_returned_time": None,
        }
    code, exchange = symbol.split(".")
    instrument_id = f"CN.{exchange}.{code}"
    matched = [
        row for row in rows
        if isinstance(row, Mapping)
        and row.get("instrument_id") == instrument_id
        and _row_day(row) == day
    ]
    timestamps = [
        str(row.get("event_time", row.get("trade_date")))
        for row in matched
        if row.get("event_time", row.get("trade_date")) is not None
    ]
    ordered = sorted(timestamps)
    return {
        "job": result.get("job"),
        "status": "OBSERVED",
        "row_count": len(matched),
        "error_code": None,
        "request_scope": request_scope,
        "first_returned_time": ordered[0] if ordered else None,
        "last_returned_time": ordered[-1] if ordered else None,
    }


def _bar_cell(domain: str, symbol: str, day: str, results: list[dict[str, Any]]) -> dict[str, Any]:
    jobs = DAILY_JOBS if domain == "DAILY_RAW" else MINUTE_JOBS
    observations = [
        _bar_observation(result, symbol, day)
        for job in jobs
        for result in _job_results(results, job)
    ]
    has_rows = any(item["status"] == "OBSERVED" and item["row_count"] > 0 for item in observations)
    has_success = any(item["status"] == "OBSERVED" for item in observations)
    has_failure = any(item["status"] == "UNAVAILABLE" for item in observations)
    if has_rows:
        status = "OBSERVED_UNQUALIFIED"
        if domain == "MINUTE_RAW" and any(
            item["row_count"] > 0
            and item["request_scope"] == "SOURCE_RECENT_ROWS_UNBOUNDED_LOCALLY_FILTERED_BY_DATE"
            for item in observations
        ):
            reason = "UNBOUNDED_SOURCE_ROWS_OVERLAP_REQUEST_RANGE_PHASE_AND_COMPLETENESS_UNVERIFIED"
        elif domain == "MINUTE_RAW":
            reason = "RAW_ROWS_OBSERVED_PHASE_AND_INTERVAL_COMPLETENESS_UNVERIFIED"
        else:
            reason = "RAW_ROWS_OBSERVED_NOT_REPLAY_QUALIFIED"
    elif has_success:
        status = "NO_ROWS_OBSERVED"
        reason = "NO_ROWS_FOR_REQUESTED_DATE_CALENDAR_AND_SECURITY_STATUS_UNKNOWN"
    elif has_failure:
        status = "SOURCE_UNAVAILABLE"
        reason = "ALL_AVAILABLE_SOURCE_JOBS_UNAVAILABLE"
    else:
        status = "UNKNOWN"
        reason = "SOURCE_RESULT_UNKNOWN_OR_MISSING"
    return {
        "symbol": symbol, "date": day, "domain": domain, "status": status,
        "reason": reason, "observations": observations,
        "replay_qualified": False,
    }


def _current_directory_evidence(result: Mapping[str, Any], symbol: str) -> dict[str, Any]:
    status = _status(result)
    base = {
        "job_status": status,
        "error_code": result.get("error_code"),
        "source_scope": "CURRENT_DIRECTORY_ONLY",
        "directory_observed_at": None,
        "source_as_of": None,
        "directory_complete": None,
        "cross_source_reconciliation": None,
        "current_row_status": "UNKNOWN",
        "listing_date": None,
        "product_status": None,
        "product_status_field_present": False,
    }
    if status != "OBSERVED":
        return base
    payload = result.get("rows")
    if not isinstance(payload, Mapping) or not isinstance(payload.get("rows"), list):
        base["current_row_status"] = "UNKNOWN_DIRECTORY_SHAPE"
        return base
    base.update({
        "directory_observed_at": payload.get("observed_at"),
        "source_as_of": payload.get("source_as_of"),
        "directory_complete": payload.get("complete"),
        "cross_source_reconciliation": payload.get("cross_source_reconciliation"),
    })
    rows = [row for row in payload["rows"] if isinstance(row, Mapping) and row.get("symbol") == symbol]
    if len(rows) > 1:
        base["current_row_status"] = "DUPLICATE_CURRENT_ROWS"
        return base
    if not rows:
        base["current_row_status"] = (
            "NOT_IN_COMPLETE_CURRENT_ROWS"
            if payload.get("complete") is True
            else "NOT_RETURNED_CURRENT_MEMBERSHIP_UNKNOWN"
        )
        return base
    row = rows[0]
    base.update({
        "current_row_status": "CURRENT_ROW_OBSERVED",
        "listing_date": row.get("listing_date"),
        "product_status": row.get("product_status"),
        "product_status_field_present": "product_status" in row,
    })
    return base


def _financial_rows(batch: Mapping[str, Any], key: str, instrument_id: str) -> list[Mapping[str, Any]]:
    value = batch.get(key)
    if not isinstance(value, (list, tuple)):
        return []
    return [row for row in value if isinstance(row, Mapping) and row.get("instrument_id") == instrument_id]


def _aware_datetime(value: Any) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo is not None else None


def _financial_cell(result: Mapping[str, Any], symbol: str, day: str) -> dict[str, Any]:
    clock_basis = result.get("observation_clock_basis", "UNKNOWN")
    base = {
        "symbol": symbol, "date": day, "domain": "FINANCIALS_PIT",
        "replay_qualified": False,
        "observation_clock_basis": clock_basis,
        "qualification_note": OBSERVATION_CLOCK_LIMITATION,
    }
    status = _status(result)
    if status == "UNAVAILABLE":
        return {**base, "status": "SOURCE_UNAVAILABLE", "reason": "FINANCIAL_SOURCE_FAILED",
                "observations": [{"job": "financials", "status": status,
                                  "error_code": result.get("error_code")}]} 
    if status != "OBSERVED":
        return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_JOB_STATUS_UNKNOWN",
                "observations": [{"job": "financials", "status": status,
                                  "error_code": result.get("error_code")}]} 
    payload = result.get("rows")
    if not isinstance(payload, Mapping):
        return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_RESULT_SHAPE_UNKNOWN",
                "observations": [{"job": "financials", "status": "OBSERVED"}]}
    if not any(key in payload for key in ("historical_by_date", "historical", "historical_cutoff", "current")):
        return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_RESULT_SHAPE_UNKNOWN",
                "observations": [{"job": "financials", "status": "OBSERVED"}]}
    by_date = payload.get("historical_by_date")
    batch = by_date.get(day) if isinstance(by_date, Mapping) else None
    if not isinstance(batch, Mapping):
        # Older captures stored only one cutoff. It cannot be projected across
        # other days or treated as end-of-day coverage.
        legacy = payload.get("historical")
        cutoff_text = legacy.get("knowledge_cutoff") if isinstance(legacy, Mapping) else payload.get("historical_cutoff")
        return {**base, "status": "UNKNOWN", "reason": "DATE_SPECIFIC_END_OF_DAY_CUTOFF_MISSING",
                "observations": [{"job": "financials", "status": "OBSERVED",
                                  "stored_cutoff": cutoff_text}]}
    cutoff = _aware_datetime(batch.get("knowledge_cutoff"))
    expected_cutoff = _end_of_day(date.fromisoformat(day))
    if cutoff is None or cutoff.astimezone(SHANGHAI) != expected_cutoff:
        return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_CUTOFF_NOT_REQUESTED_SHANGHAI_END_OF_DAY",
                "observations": [{"job": "financials", "status": "OBSERVED",
                                  "stored_cutoff": batch.get("knowledge_cutoff")}]}
    code, exchange = symbol.split(".")
    instrument_id = f"CN.{exchange}.{code}"
    fetch_statuses = batch.get("fetch_statuses")
    fetch_status = next((
        item for item in fetch_statuses
        if isinstance(item, Mapping) and item.get("symbol") == symbol
    ), None) if isinstance(fetch_statuses, (list, tuple)) else None
    if not isinstance(fetch_status, Mapping):
        return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_SYMBOL_FETCH_STATUS_MISSING",
                "observations": [{"job": "financials", "status": "OBSERVED",
                                  "knowledge_cutoff": cutoff.isoformat()}]}
    summary = {
        "job": "financials",
        "status": "OBSERVED",
        "observation_clock_basis": clock_basis,
        "knowledge_cutoff": cutoff.isoformat(),
        "cache_status": fetch_status.get("cache_status"),
        "last_success_at": fetch_status.get("last_success_at"),
        "failure_code": fetch_status.get("failure_code"),
        "available_record_count_at_cutoff": fetch_status.get("available_record_count"),
    }
    if fetch_status.get("failure_code") or fetch_status.get("cache_status") == "REFRESH_FAILED":
        return {**base, "status": "SOURCE_UNAVAILABLE", "reason": "FINANCIAL_SYMBOL_REFRESH_FAILED",
                "observations": [summary]}
    historical_records = _financial_rows(batch, "records", instrument_id)
    historical_provenance = _financial_rows(batch, "provenance", instrument_id)
    if historical_records or historical_provenance:
        if len(historical_records) != len(historical_provenance):
            return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_RECORD_PROVENANCE_MISMATCH",
                    "observations": [summary]}
        if clock_basis != OBSERVATION_CLOCK_BASIS:
            return {**base, "status": "UNKNOWN", "reason": "FINANCIAL_OBSERVATION_CLOCK_BASIS_UNKNOWN",
                    "observations": [summary]}
        summary["historical_record_count"] = len(historical_records)
        summary["historical_provenance_count"] = len(historical_provenance)
        return {**base, "status": "OBSERVED_UNQUALIFIED",
                "reason": "FINANCIAL_ROWS_RETURNED_BUT_OBSERVATION_CLOCK_UNTRUSTED",
                "observations": [summary]}
    current = payload.get("current")
    current_provenance = (
        _financial_rows(current, "provenance", instrument_id)
        if isinstance(current, Mapping) else []
    )
    summary["current_record_count"] = len(current_provenance)
    if clock_basis != OBSERVATION_CLOCK_BASIS:
        return {**base, "status": "UNKNOWN",
                "reason": "FINANCIAL_OBSERVATION_CLOCK_BASIS_UNKNOWN",
                "observations": [summary]}
    return {**base, "status": "UNKNOWN",
            "reason": "FINANCIAL_OBSERVATION_CLOCK_UNTRUSTED_NO_PIT_CONCLUSION",
            "observations": [summary]}


def _coverage(results: list[dict[str, Any]], symbols: tuple[str, ...] | list[str], days: list[str] | tuple[str, ...]) -> list[dict[str, Any]]:
    cells: list[dict[str, Any]] = []
    directory_results = _job_results(results, "official_directory")
    financial_results = _job_results(results, "financials")
    for symbol in symbols:
        directory = _current_directory_evidence(directory_results[0], symbol)
        for day in days:
            for domain in DOMAINS:
                if domain in {"DAILY_RAW", "MINUTE_RAW"}:
                    cells.append(_bar_cell(domain, symbol, day, results))
                elif domain == "FINANCIALS_PIT":
                    cells.append(_financial_cell(financial_results[0], symbol, day))
                elif domain in {"HISTORICAL_MEMBERSHIP", "SECURITY_STATUS"}:
                    if domain == "HISTORICAL_MEMBERSHIP":
                        reason = "CURRENT_DIRECTORY_CANNOT_ESTABLISH_HISTORICAL_MEMBERSHIP"
                    else:
                        reason = "CURRENT_OPTIONAL_PRODUCT_STATUS_CANNOT_ESTABLISH_HISTORICAL_STATUS"
                    cells.append({
                        "symbol": symbol, "date": day, "domain": domain,
                        "status": "HISTORICAL_UNKNOWN", "reason": reason,
                        "current_directory_evidence": directory,
                        "replay_qualified": False,
                    })
                else:
                    cells.append({
                        "symbol": symbol, "date": day, "domain": domain,
                        "status": "UNSUPPORTED", "reason": "NO_HISTORICAL_ADAPTER",
                        "observations": [], "replay_qualified": False,
                    })
    return cells


def _directory_summary(result: Mapping[str, Any], symbols: tuple[str, ...]) -> dict[str, Any]:
    status = _status(result)
    summary: dict[str, Any] = {
        "job_status": status,
        "error_code": result.get("error_code"),
        "temporal_scope": "CURRENT_DIRECTORY_SNAPSHOT_ONLY",
    }
    payload = result.get("rows")
    if status != "OBSERVED" or not isinstance(payload, Mapping):
        return summary
    rows = payload.get("rows")
    if not isinstance(rows, list):
        summary["directory_shape"] = "UNKNOWN"
        return summary
    statuses = [row.get("product_status") for row in rows if isinstance(row, Mapping) and "product_status" in row]
    summary.update({
        key: payload.get(key) for key in (
            "provider_id", "source_identity", "observed_at", "source_as_of", "market",
            "reported_total", "retrieved_count", "eligible_count", "complete",
            "listing_effective_at", "cross_source_reconciliation", "coverage_note",
        )
    })
    summary.update({
        "eligible_rows_with_listing_date": sum(
            1 for row in rows if isinstance(row, Mapping) and row.get("listing_date")
        ),
        "rows_with_product_status_field": len(statuses),
        "rows_with_non_null_product_status": sum(value is not None for value in statuses),
        "requested_current_rows": {
            symbol: _current_directory_evidence(result, symbol)
            for symbol in symbols
        },
    })
    return summary


def _dependency_version(name: str) -> str | None:
    try:
        return importlib.metadata.version(name)
    except importlib.metadata.PackageNotFoundError:
        return None


def _file_hashes(paths: tuple[str, ...]) -> dict[str, str | None]:
    result = {}
    for name in paths:
        path = ROOT / name
        try:
            result[name] = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            result[name] = None
    return result


def _load_worker_result(path: Path, expected_job: str) -> tuple[dict[str, Any], int | None, str | None]:
    try:
        result = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ({"job": expected_job, "request_scope": _request_scope(expected_job),
                 "status": "UNAVAILABLE", "error_code": "PROBE_WORKER_RESULT_INVALID",
                 "qualification": "NOT_GRANTED"}, None, "PROBE_WORKER_RESULT_INVALID")
    if not isinstance(result, dict) or result.get("job") != expected_job:
        return ({"job": expected_job, "request_scope": _request_scope(expected_job),
                 "status": "UNAVAILABLE", "error_code": "PROBE_WORKER_RESULT_INVALID",
                 "qualification": "NOT_GRANTED"}, None, "PROBE_WORKER_RESULT_INVALID")
    return result, None, None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--begin", required=True, type=date.fromisoformat)
    parser.add_argument("--end", required=True, type=date.fromisoformat)
    parser.add_argument("--symbols", nargs="+", default=["600000.SH", "300750.SZ", "688981.SH"])
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--worker", choices=JOBS)
    args = parser.parse_args(argv)
    try:
        days = _validate_date_range(args.begin, args.end)
        symbols = _normalise_symbols(args.symbols)
    except ValueError as exc:
        parser.error(str(exc))
    except Exception:
        parser.error("symbols are outside the supported SH/SZ A-share scope")
    args.begin, args.end = args.begin.isoformat(), args.end.isoformat()
    args.symbols = symbols
    if args.worker:
        _worker(args)
        return
    output = args.output.resolve()
    if not _is_within_build(output) or output.exists():
        parser.error("output must be a new directory inside the repository build directory")
    output.mkdir(parents=True, exist_ok=False)
    environment = dict(os.environ)
    environment["PYTHONPATH"] = str(ROOT / "src")
    environment["NO_PROXY"] = "127.0.0.1,localhost"
    environment["PYTHONDONTWRITEBYTECODE"] = "1"
    temp = output / "temp"
    temp.mkdir()
    environment["TEMP"] = environment["TMP"] = str(temp)
    results: list[dict[str, Any]] = []
    job_records = []
    for job in JOBS:
        target = output / f"{job}.json"
        command = [sys.executable, str(Path(__file__).resolve()), "--worker", job,
                   "--begin", args.begin, "--end", args.end,
                   "--symbols", *args.symbols, "--output", str(target)]
        returncode: int | None = None
        driver_error: str | None = None
        try:
            completed = subprocess.run(command, env=environment, cwd=ROOT,
                                       capture_output=True, timeout=55)
            returncode = completed.returncode
            if returncode != 0 or not target.is_file():
                driver_error = "PROBE_WORKER_FAILED"
                result = {
                    "job": job, "request_scope": _request_scope(job),
                    "status": "UNAVAILABLE", "error_code": driver_error,
                    "qualification": "NOT_GRANTED",
                }
                if not target.exists():
                    _write_json_new(target, result)
            else:
                result, _none, driver_error = _load_worker_result(target, job)
        except subprocess.TimeoutExpired:
            driver_error = "PROBE_WORKER_TIMEOUT"
            result = {
                "job": job, "request_scope": _request_scope(job),
                "status": "UNAVAILABLE", "error_code": driver_error,
                "qualification": "NOT_GRANTED",
            }
            if not target.exists():
                _write_json_new(target, result)
        except OSError:
            driver_error = "PROBE_WORKER_LAUNCH_FAILED"
            result = {
                "job": job, "request_scope": _request_scope(job),
                "status": "UNAVAILABLE", "error_code": driver_error,
                "qualification": "NOT_GRANTED",
            }
            if not target.exists():
                _write_json_new(target, result)
        results.append(result)
        file_hash = None
        try:
            file_hash = hashlib.sha256(target.read_bytes()).hexdigest()
        except OSError:
            pass
        job_records.append({
            "job": job,
            "status": result.get("status", "UNKNOWN"),
            "observation_clock_basis": result.get("observation_clock_basis", "UNKNOWN"),
            "observation_clock_limitation": result.get("observation_clock_limitation"),
            "error_code": result.get("error_code"),
            "request_scope": result.get("request_scope", _request_scope(job)),
            "worker_returncode": returncode,
            "driver_error": driver_error,
            "sha256": file_hash,
        })
        print(json.dumps({"job": job, "status": result.get("status", "UNKNOWN"),
                          "error_code": result.get("error_code")}), flush=True)
    days_as_text = [day.isoformat() for day in days]
    directory_result = _job_results(results, "official_directory")[0]
    manifest = {
        "schema": SCHEMA,
        "evidence_type": "REAL_SOURCE_PROBE",
        "observation_clock_basis": OBSERVATION_CLOCK_BASIS,
        "observation_clock_limitation": OBSERVATION_CLOCK_LIMITATION,
        "captured_at": datetime.now(timezone.utc).isoformat(),
        "scope": {
            "symbols": list(symbols),
            "requested_dates": days_as_text,
            "date_semantics": "Calendar dates requested; no trading calendar or suspension calendar is consulted.",
            "market": "SH_SZ_A_SHARE_PROVIDER_SCOPE",
            "all_market": False,
        },
        "permissions": {"profile_opened": False, "models_called": False,
                        "trading": False, "broker": False, "live": False},
        "dependencies": {name: _dependency_version(name) for name in ("akshare", "efinance")},
        "source_files": _file_hashes(SOURCE_FILES),
        "jobs": job_records,
        "current_directory": _directory_summary(directory_result, symbols),
        "coverage": _coverage(results, symbols, days_as_text),
        "formal_replay_qualified": False,
        "limitations": [
            "Current directory output has listing_date and optional product_status but no historical membership/state archive or listing_effective_at.",
            "Historical financial cutoffs query only this process's current F10 observation history; a current response first observed after a cutoff is not backdated.",
            "The probe timestamps financial acquisition with an unverified system wall clock; diagnostic cutoff observations cannot qualify historical acquisition time or financial PIT.",
            "Historical news/announcement and corporate-action adapters are absent; no empty response is treated as successful coverage.",
            "AKShare Sina minute fetch has no begin/end parameters; overlapping recent rows are filtered locally and do not prove requested-window coverage.",
            "Minute row counts and first/last returned timestamps do not establish session phase, expected cadence, auction coverage, or completeness.",
            "No rows for a requested calendar date do not establish a trading day, holiday, suspension, or no-news state.",
            "Snapshot imports are immutable to their own declared snapshot_at/revision and do not backfill a missing historical source archive.",
        ],
    }
    _write_json_new(output / "manifest.json", manifest)
    print(json.dumps({"manifest": str(output / "manifest.json"),
                      "formal_replay_qualified": False}), flush=True)


if __name__ == "__main__":
    main()
