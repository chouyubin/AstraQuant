"""Bounded, research-only Eastmoney SH/SZ A-share directory and screen.

This provider separates listing membership from quote eligibility.  A complete
directory may be frozen when its per-row quote timestamps are old; only a
separate screen call decides whether any row has a sufficiently fresh price and
turnover observation for new-opportunity research.  Neither result is Paper
execution or fill evidence.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time as clock_time, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request

from aq_next.data.market_transport import open_market_url as urlopen


SCHEMA = "AQN-SH-SZ-A-DIRECTORY/1"
SCREEN_SCHEMA = "AQN-SH-SZ-A-SCREEN/1"
AUTHORIZED_SCREEN_SCHEMA = "AQN-AUTHORIZED-QUOTE-SCREEN/1"
PROVIDER_ID = "EASTMONEY_SH_SZ_A_DIRECTORY"
MARKET = "SH_SZ_A"
ENDPOINT = "https://push2.eastmoney.com/api/qt/clist/get"
MAX_SYMBOLS = 10_000
MAX_PAGES = 100
PAGE_SIZE = 100
MAX_PAGE_BYTES = 1024 * 1024
PAGE_TIMEOUT_SECONDS = 3.0
FETCH_DEADLINE_SECONDS = 45.0
DEFAULT_QUOTE_MAX_AGE_SECONDS = 300
MAX_DIRECTORY_RESULT_BYTES = 8 * 1024 * 1024
WORKER_SCHEMA = "AQN-SH-SZ-A-WORKER/1"
_DIRECTORY_WORKER_ERRORS = frozenset({
    "DIRECTORY_DEADLINE_EXCEEDED", "DIRECTORY_EMPTY", "DIRECTORY_INCOMPLETE",
    "DIRECTORY_PAGE_LIMIT", "DIRECTORY_PAGE_SIZE_INVALID", "DIRECTORY_PAGE_UNAVAILABLE",
    "DIRECTORY_RESPONSE_INVALID", "DIRECTORY_ROWS_INVALID", "DIRECTORY_SIZE_LIMIT",
    "DIRECTORY_TOTAL_INVALID",
})

# Eastmoney's stock-board filter is fixed here; the client verifies the
# exchange and six-digit cash-equity identity again on every returned row.
_BOARD_FILTER = "m:0+t:6,m:1+t:2,m:1+t:23,m:0+t:80"
_FIELDS = "f12,f13,f14,f2,f6,f124"
_PAGE_PARAMS = {
    "po": "1",
    "np": "1",
    "fltt": "2",
    "invt": "2",
    "fid": "f12",
    "fs": _BOARD_FILTER,
    "fields": _FIELDS,
}


class EastmoneyCatalogError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise EastmoneyCatalogError("DIRECTORY_RECORD_INVALID") from exc


def _aware_iso(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise EastmoneyCatalogError("DIRECTORY_CLOCK_INVALID")
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _source_time(value: Any) -> str | None:
    """Parse only Eastmoney's per-row Unix-second timestamp; never page time."""
    if isinstance(value, bool) or value is None:
        return None
    try:
        raw = int(str(value).strip())
    except (TypeError, ValueError, OverflowError):
        return None
    # Current Eastmoney f124 values are Unix seconds.  Refuse milliseconds or
    # implausible values instead of guessing a different unit.
    if not 946_684_800 <= raw <= 4_102_444_800:
        return None
    try:
        return datetime.fromtimestamp(raw, timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")
    except (OverflowError, OSError, ValueError):
        return None


def _number_text(value: Any, *, max_abs: Decimal) -> str | None:
    if isinstance(value, bool) or value is None:
        return None
    raw = str(value).strip()
    if not raw or len(raw) > 64 or raw in {"-", "--", "N/A", "None"}:
        return None
    try:
        parsed = Decimal(raw)
    except (InvalidOperation, ValueError):
        return None
    if not parsed.is_finite() or parsed.copy_abs() > max_abs:
        return None
    if parsed and abs(parsed) < Decimal("1e-12"):
        return None
    # Keep the source's original representation for audit.  This function is
    # only used as a validity gate; ranking reparses the retained raw text.
    return raw


def _board(market: int, code: str) -> tuple[str, str] | None:
    if market == 1:
        if code.startswith(("600", "601", "603", "605")):
            return "SH_MAIN", f"{code}.SH"
        if code.startswith(("688", "689")):
            return "SH_STAR", f"{code}.SH"
    elif market == 0:
        if code.startswith(("000", "001", "002", "003")):
            return "SZ_MAIN", f"{code}.SZ"
        if code.startswith(("300", "301", "302")):
            return "SZ_CHINEXT", f"{code}.SZ"
    return None


@dataclass(frozen=True)
class CatalogRow:
    code: str
    symbol: str
    instrument_id: str
    name: str
    board: str
    # f2/f6 values remain source strings.  Missing or malformed observations
    # do not remove an otherwise valid directory member.
    last_price: str | None
    turnover: str | None
    source_as_of: str | None
    listing_date: str | None = None
    product_status: str | None = None

    def record(self) -> dict[str, Any]:
        result = {
            "code": self.code,
            "symbol": self.symbol,
            "instrument_id": self.instrument_id,
            "name": self.name,
            "board": self.board,
            "last_price": self.last_price,
            "turnover": self.turnover,
            "source_as_of": self.source_as_of,
        }
        if self.listing_date is not None:
            result["listing_date"] = self.listing_date
        if self.product_status is not None:
            result["product_status"] = self.product_status
        return result


@dataclass(frozen=True)
class DirectoryPartition:
    """Immutable source boundary for one independently complete list query."""

    partition_id: str
    provider_id: str
    domain: str
    query_identity: str
    observed_at: str
    reported_total: int | None
    retrieved_count: int
    eligible_count: int
    excluded_count: int
    exclusion_reasons: tuple[tuple[str, int], ...]
    coverage_basis: str

    def record(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "provider_id": self.provider_id,
            "domain": self.domain,
            "query_identity": self.query_identity,
            "observed_at": self.observed_at,
            "reported_total": self.reported_total,
            "retrieved_count": self.retrieved_count,
            "eligible_count": self.eligible_count,
            "excluded_count": self.excluded_count,
            "exclusion_reasons": [
                {"reason": reason, "count": count}
                for reason, count in self.exclusion_reasons
            ],
            "coverage_basis": self.coverage_basis,
        }


@dataclass(frozen=True)
class AshareDirectory:
    schema: str
    provider_id: str
    source_identity: str
    observed_at: str
    source_as_of: None
    market: str
    reported_total: int
    retrieved_count: int
    eligible_count: int
    complete: bool
    rows: tuple[CatalogRow, ...]
    exclusion_reasons: tuple[tuple[str, int], ...]
    digest: str
    partitions: tuple[DirectoryPartition, ...] | None = None
    listing_effective_at: str | None = None
    cross_source_reconciliation: str | None = None
    coverage_note: str | None = None

    def record(self) -> dict[str, Any]:
        """Return the small, JSON-safe read model; source time stays per row."""
        result = {
            "schema": self.schema,
            "provider_id": self.provider_id,
            "source_identity": self.source_identity,
            "observed_at": self.observed_at,
            # There is no single quote timestamp for a paginated directory.
            "source_as_of": None,
            "market": self.market,
            "reported_total": self.reported_total,
            "retrieved_count": self.retrieved_count,
            "eligible_count": self.eligible_count,
            "complete": self.complete,
            "rows": [row.record() for row in self.rows],
            "exclusion_reasons": [
                {"reason": reason, "count": count}
                for reason, count in self.exclusion_reasons
            ],
            "digest": self.digest,
        }
        # Optional provenance is emitted only by providers which establish it.
        # Eastmoney's historical record keys and digest remain byte-identical.
        if self.partitions is not None:
            result["partitions"] = [partition.record() for partition in self.partitions]
            result["listing_effective_at"] = self.listing_effective_at
            result["cross_source_reconciliation"] = self.cross_source_reconciliation
            result["coverage_note"] = self.coverage_note
        return result


@dataclass(frozen=True)
class CandidateScreen:
    schema: str
    provider_id: str
    observed_at: str
    catalog_digest: str
    complete: bool
    candidate_symbols: tuple[str, ...]
    candidate_count: int
    source_time_min: str | None
    source_time_max: str | None
    exclusion_reasons: tuple[tuple[str, int], ...]

    def record(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "provider_id": self.provider_id,
            "observed_at": self.observed_at,
            "catalog_digest": self.catalog_digest,
            "complete": self.complete,
            "candidate_symbols": list(self.candidate_symbols),
            "candidate_count": self.candidate_count,
            "source_time_min": self.source_time_min,
            "source_time_max": self.source_time_max,
            "exclusion_reasons": [
                {"reason": reason, "count": count}
                for reason, count in self.exclusion_reasons
            ],
        }


@dataclass(frozen=True)
class AuthorizedQuoteScreen:
    """Fresh candidate view tied separately to the frozen authorization set."""

    schema: str
    authorization_catalog_digest: str
    quote_snapshot_digest: str | None
    quote_provider_id: str
    quote_observed_at: str | None
    source_time_min: str | None
    source_time_max: str | None
    status: str
    reason_code: str | None
    coverage: str
    authorized_count: int
    quote_raw_count: int
    matched_count: int
    fresh_count: int
    missing_count: int
    stale_count: int
    invalid_count: int
    unauthorized_count: int
    candidate_symbols: tuple[str, ...]
    candidate_count: int
    missing_symbol_samples: tuple[str, ...]
    reason_counts: tuple[tuple[str, int], ...]

    def record(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "authorization_catalog_digest": self.authorization_catalog_digest,
            "quote_snapshot_digest": self.quote_snapshot_digest,
            "quote_provider_id": self.quote_provider_id,
            "quote_observed_at": self.quote_observed_at,
            "source_time_min": self.source_time_min,
            "source_time_max": self.source_time_max,
            "status": self.status,
            "reason_code": self.reason_code,
            "coverage": self.coverage,
            "authorized_count": self.authorized_count,
            "quote_raw_count": self.quote_raw_count,
            "matched_count": self.matched_count,
            "fresh_count": self.fresh_count,
            "missing_count": self.missing_count,
            "stale_count": self.stale_count,
            "invalid_count": self.invalid_count,
            "unauthorized_count": self.unauthorized_count,
            "candidate_symbols": list(self.candidate_symbols),
            "candidate_count": self.candidate_count,
            "missing_symbol_samples": list(self.missing_symbol_samples),
            "reason_counts": [
                {"reason": reason, "count": count}
                for reason, count in self.reason_counts
            ],
        }


PageFetcher = Callable[[Mapping[str, str]], Mapping[str, Any]]
WorkerProcessRunner = Callable[[list[str], float, dict[str, str]], int]


def _fetch_json(params: Mapping[str, str], *, timeout: float) -> Mapping[str, Any]:
    query = urlencode(params)
    request = Request(
        f"{ENDPOINT}?{query}",
        headers={
            "Accept": "application/json,text/plain,*/*",
            "Referer": "https://quote.eastmoney.com/",
            "User-Agent": "AstraQuant-Paper/1.0",
        },
        method="GET",
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read(MAX_PAGE_BYTES + 1)
    except (HTTPError, URLError, TimeoutError, OSError) as exc:
        raise EastmoneyCatalogError("DIRECTORY_PAGE_UNAVAILABLE") from exc
    if len(raw) > MAX_PAGE_BYTES:
        raise EastmoneyCatalogError("DIRECTORY_PAGE_SIZE_INVALID")
    try:
        payload = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise EastmoneyCatalogError("DIRECTORY_RESPONSE_INVALID") from exc
    if type(payload) is not dict:
        raise EastmoneyCatalogError("DIRECTORY_RESPONSE_INVALID")
    return payload


def _page_rows(payload: Mapping[str, Any]) -> tuple[int, list[Mapping[str, Any]]]:
    data = payload.get("data")
    if type(data) is not dict:
        raise EastmoneyCatalogError("DIRECTORY_RESPONSE_INVALID")
    raw_total = data.get("total")
    if type(raw_total) is int:
        total = raw_total
    elif type(raw_total) is str and re.fullmatch(r"[0-9]{1,5}", raw_total):
        total = int(raw_total)
    else:
        raise EastmoneyCatalogError("DIRECTORY_TOTAL_INVALID")
    raw_rows = data.get("diff")
    if type(raw_rows) is dict:
        # Eastmoney has returned either a list or an index-keyed object.  Only
        # accept a contiguous numeric key sequence; never silently reorder by
        # arbitrary object insertion order.
        try:
            keys = sorted(raw_rows, key=lambda key: int(key))
        except (TypeError, ValueError) as exc:
            raise EastmoneyCatalogError("DIRECTORY_ROWS_INVALID") from exc
        if [int(key) for key in keys] != list(range(len(keys))):
            raise EastmoneyCatalogError("DIRECTORY_ROWS_INVALID")
        raw_rows = [raw_rows[key] for key in keys]
    if type(raw_rows) is not list or any(type(row) is not dict for row in raw_rows):
        raise EastmoneyCatalogError("DIRECTORY_ROWS_INVALID")
    return total, raw_rows


def _member(row: Mapping[str, Any]) -> tuple[CatalogRow | None, str | None]:
    raw_code = row.get("f12")
    raw_market = row.get("f13")
    if type(raw_code) is not str or re.fullmatch(r"[0-9]{6}", raw_code) is None:
        return None, "INSTRUMENT_ID_INVALID"
    if isinstance(raw_market, bool) or str(raw_market) not in {"0", "1"}:
        return None, "UNSUPPORTED_MARKET"
    market = int(raw_market)
    board_symbol = _board(market, raw_code)
    if board_symbol is None:
        return None, "UNSUPPORTED_BOARD"
    board, symbol = board_symbol
    name = row.get("f14")
    if type(name) is not str or not name.strip() or len(name) > 80 or any(ord(c) < 32 for c in name):
        return None, "INSTRUMENT_NAME_INVALID"
    exchange = "SH" if market == 1 else "SZ"
    return CatalogRow(
        code=raw_code,
        symbol=symbol,
        instrument_id=f"CN.{exchange}.{raw_code}",
        name=name.strip(),
        board=board,
        last_price=_number_text(row.get("f2"), max_abs=Decimal("1e7")),
        turnover=_number_text(row.get("f6"), max_abs=Decimal("1e18")),
        source_as_of=_source_time(row.get("f124")),
    ), None


def _catalog_digest(rows: tuple[CatalogRow, ...]) -> str:
    membership = [
        {"code": row.code, "symbol": row.symbol, "instrument_id": row.instrument_id,
         "name": row.name, "board": row.board}
        for row in rows
    ]
    return hashlib.sha256(_canonical({
        "schema": SCHEMA, "provider_id": PROVIDER_ID, "market": MARKET,
        "rows": membership,
    })).hexdigest()


class EastmoneyAshareDirectoryProvider:
    """Fetch all pages sequentially under fixed count, size and time bounds."""

    def __init__(
        self,
        *,
        fetch_page: PageFetcher | None = None,
        clock: Callable[[], datetime] | None = None,
        page_size: int = PAGE_SIZE,
        max_symbols: int = MAX_SYMBOLS,
        page_timeout_seconds: float = PAGE_TIMEOUT_SECONDS,
        deadline_seconds: float = FETCH_DEADLINE_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
        worker_process_runner: WorkerProcessRunner | None = None,
    ) -> None:
        if type(page_size) is not int or not 1 <= page_size <= PAGE_SIZE:
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        if type(max_symbols) is not int or not 1 <= max_symbols <= MAX_SYMBOLS:
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        if (not math.isfinite(page_timeout_seconds) or not 0 < page_timeout_seconds <= PAGE_TIMEOUT_SECONDS
                or not math.isfinite(deadline_seconds) or not 0 < deadline_seconds <= FETCH_DEADLINE_SECONDS):
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        self._fetch_page = fetch_page
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._page_size = page_size
        self._max_symbols = max_symbols
        self._page_timeout_seconds = page_timeout_seconds
        self._deadline_seconds = deadline_seconds
        self._monotonic = monotonic
        self._worker_process_runner = worker_process_runner
        self.provider_id = PROVIDER_ID

    def fetch_directory(self) -> AshareDirectory:
        started = self._monotonic()
        deadline = started + self._deadline_seconds
        if self._fetch_page is None:
            return self._fetch_directory_in_worker(deadline=deadline)
        return self._fetch_directory_direct(started=started, deadline=deadline)

    def _fetch_directory_direct(self, *, started: float, deadline: float) -> AshareDirectory:
        source_identity = f"{ENDPOINT}?fs={_BOARD_FILTER}&fields={_FIELDS}"
        fetched_at = _aware_iso(self._clock())
        reported_total: int | None = None
        retrieved = 0
        complete = True
        issues: dict[str, int] = {}
        rows_by_symbol: dict[str, CatalogRow] = {}
        seen_source_ids: dict[tuple[str, str], CatalogRow | None] = {}
        expected_pages = 0
        for page in range(1, MAX_PAGES + 1):
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                complete = False
                issues["DIRECTORY_DEADLINE_EXCEEDED"] = 1
                break
            params = {
                **_PAGE_PARAMS,
                "pn": str(page),
                "pz": str(self._page_size),
            }
            # The production fetcher has a per-request timeout.  Test fetchers
            # remain synchronous but the deadline is checked between pages.
            if self._fetch_page is None:
                payload = _fetch_json(
                    params,
                    timeout=min(self._page_timeout_seconds, max(0.001, remaining)),
                )
            else:
                payload = self._fetch_page(params)
            fetch_expired = self._monotonic() >= deadline
            total, page_rows = _page_rows(payload)
            if fetch_expired or self._monotonic() >= deadline:
                complete = False
                issues["DIRECTORY_DEADLINE_EXCEEDED"] = 1
                page_expired = True
            else:
                page_expired = False
            if total <= 0:
                raise EastmoneyCatalogError("DIRECTORY_TOTAL_INVALID")
            if total > self._max_symbols:
                raise EastmoneyCatalogError("DIRECTORY_SIZE_LIMIT")
            if reported_total is None:
                reported_total = total
                expected_pages = (total + self._page_size - 1) // self._page_size
                if expected_pages > MAX_PAGES:
                    raise EastmoneyCatalogError("DIRECTORY_PAGE_LIMIT")
            elif total != reported_total:
                complete = False
                issues["DIRECTORY_TOTAL_CHANGED"] = issues.get("DIRECTORY_TOTAL_CHANGED", 0) + 1
            expected_count = max(0, min(self._page_size, total - (page - 1) * self._page_size))
            retrieved += len(page_rows)
            if len(page_rows) != expected_count:
                complete = False
                issues["DIRECTORY_PAGE_COUNT_MISMATCH"] = issues.get("DIRECTORY_PAGE_COUNT_MISMATCH", 0) + 1
            for raw in page_rows:
                member, reason = _member(raw)
                raw_code = raw.get("f12") if type(raw.get("f12")) is str else ""
                raw_market = str(raw.get("f13")) if not isinstance(raw.get("f13"), bool) else ""
                source_key = (raw_market, raw_code)
                if source_key in seen_source_ids:
                    previous = seen_source_ids[source_key]
                    same_identity = (
                        member is not None and previous is not None
                        and member.symbol == previous.symbol
                        and member.name == previous.name
                        and member.board == previous.board
                    )
                    reason_code = "DIRECTORY_DUPLICATE_ID" if same_identity else "DIRECTORY_DUPLICATE_CONFLICT"
                    issues[reason_code] = issues.get(reason_code, 0) + 1
                    complete = False
                    continue
                seen_source_ids[source_key] = member
                if member is None:
                    code = reason or "INSTRUMENT_ID_INVALID"
                    issues[code] = issues.get(code, 0) + 1
                    continue
                if member.symbol in rows_by_symbol:
                    issues["DIRECTORY_DUPLICATE_CONFLICT"] = issues.get("DIRECTORY_DUPLICATE_CONFLICT", 0) + 1
                    complete = False
                    continue
                rows_by_symbol[member.symbol] = member
            if page_expired:
                break
            if complete and page >= expected_pages:
                break
            if not complete and (page >= expected_pages or self._monotonic() >= deadline):
                break
        rows = tuple(rows_by_symbol[key] for key in sorted(rows_by_symbol))
        if reported_total is None:
            raise EastmoneyCatalogError("DIRECTORY_EMPTY")
        if retrieved != reported_total:
            complete = False
            issues["DIRECTORY_RETRIEVED_COUNT_MISMATCH"] = 1
        if len(rows) + sum(
            count for code, count in issues.items()
            if code in {"INSTRUMENT_ID_INVALID", "UNSUPPORTED_MARKET", "UNSUPPORTED_BOARD", "INSTRUMENT_NAME_INVALID"}
        ) < reported_total:
            complete = False
        if self._monotonic() >= deadline:
            complete = False
            issues["DIRECTORY_DEADLINE_EXCEEDED"] = 1
        return AshareDirectory(
            schema=SCHEMA,
            provider_id=PROVIDER_ID,
            source_identity=source_identity,
            observed_at=fetched_at,
            source_as_of=None,
            market=MARKET,
            reported_total=reported_total,
            retrieved_count=retrieved,
            eligible_count=len(rows),
            complete=complete,
            rows=rows,
            exclusion_reasons=tuple(sorted(issues.items())),
            digest=_catalog_digest(rows),
        )

    def _fetch_directory_in_worker(self, *, deadline: float) -> AshareDirectory:
        from aq_next.data.sina_minute_worker import _run_worker_process, _worker_environment

        if deadline - self._monotonic() <= 0:
            raise EastmoneyCatalogError("DIRECTORY_DEADLINE_EXCEEDED")
        with tempfile.TemporaryDirectory(prefix="aqn-eastmoney-directory-") as temp_name:
            work = Path(temp_name)
            request_path = work / "request.json"
            result_path = work / "result.json"
            request_path.write_bytes(_canonical({
                "schema": WORKER_SCHEMA,
                "page_size": self._page_size,
                "max_symbols": self._max_symbols,
                "page_timeout_seconds": self._page_timeout_seconds,
                "deadline_seconds": max(0.001, deadline - self._monotonic()),
            }))
            worker_args = ["--aqn-internal-eastmoney-catalog-worker", str(request_path), str(result_path)]
            if getattr(sys, "frozen", False):
                command = [sys.executable, *worker_args]
                environment = _worker_environment(frozen=True)
            else:
                command = [sys.executable, "-m", "aq_next.desktop", *worker_args]
                environment = _worker_environment(frozen=False)
            try:
                if self._worker_process_runner is None:
                    return_code = _run_worker_process(
                        command, deadline=deadline, environment=environment,
                    )
                else:
                    return_code = self._worker_process_runner(command, deadline, environment)
            except Exception as exc:
                if getattr(exc, "code", None) == "FREE_DATA_INTRADAY_TIMEOUT" or isinstance(
                    exc, subprocess.TimeoutExpired
                ):
                    raise EastmoneyCatalogError("DIRECTORY_DEADLINE_EXCEEDED") from exc
                if isinstance(exc, OSError):
                    raise EastmoneyCatalogError("DIRECTORY_WORKER_UNAVAILABLE") from exc
                raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED") from exc
            if self._monotonic() >= deadline:
                raise EastmoneyCatalogError("DIRECTORY_DEADLINE_EXCEEDED")
            if return_code != 0 or not result_path.is_file():
                raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
            try:
                if result_path.stat().st_size > MAX_DIRECTORY_RESULT_BYTES:
                    raise EastmoneyCatalogError("DIRECTORY_RESULT_SIZE_INVALID")
                result = json.loads(result_path.read_text(encoding="utf-8"))
            except EastmoneyCatalogError:
                raise
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED") from exc
        if self._monotonic() >= deadline:
            raise EastmoneyCatalogError("DIRECTORY_DEADLINE_EXCEEDED")
        if type(result) is not dict or set(result) != {"schema", "ok", "directory", "error_code"}:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        if result["schema"] != WORKER_SCHEMA or result["ok"] is not True:
            code = result.get("error_code")
            if code in _DIRECTORY_WORKER_ERRORS:
                raise EastmoneyCatalogError(code)
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        directory = _directory_from_record(result["directory"])
        if directory.reported_total > self._max_symbols:
            raise EastmoneyCatalogError("DIRECTORY_SIZE_LIMIT")
        if self._monotonic() >= deadline:
            raise EastmoneyCatalogError("DIRECTORY_DEADLINE_EXCEEDED")
        return directory


def _directory_from_record(value: Any) -> AshareDirectory:
    expected_fields = {
        "schema", "provider_id", "source_identity", "observed_at", "source_as_of",
        "market", "reported_total", "retrieved_count", "eligible_count", "complete",
        "rows", "exclusion_reasons", "digest",
    }
    if type(value) is not dict or set(value) != expected_fields:
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    if (
        value["schema"] != SCHEMA or value["provider_id"] != PROVIDER_ID
        or value["market"] != MARKET or value["source_as_of"] is not None
        or type(value["source_identity"]) is not str
        or type(value["observed_at"]) is not str
        or type(value["reported_total"]) is not int
        or type(value["retrieved_count"]) is not int
        or type(value["eligible_count"]) is not int
        or type(value["complete"]) is not bool
        or type(value["rows"]) is not list or len(value["rows"]) > MAX_SYMBOLS
        or type(value["exclusion_reasons"]) is not list
    ):
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    source_identity = f"{ENDPOINT}?fs={_BOARD_FILTER}&fields={_FIELDS}"
    if value["source_identity"] != source_identity:
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    try:
        observed_at = datetime.fromisoformat(value["observed_at"].replace("Z", "+00:00"))
        if _aware_iso(observed_at) != value["observed_at"]:
            raise ValueError
    except (TypeError, ValueError) as exc:
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED") from exc
    if (not value["complete"] or value["reported_total"] != value["retrieved_count"]
            or value["eligible_count"] != len(value["rows"])
            or not 1 <= value["reported_total"] <= MAX_SYMBOLS):
        raise EastmoneyCatalogError("DIRECTORY_INCOMPLETE")
    rows: list[CatalogRow] = []
    seen: set[str] = set()
    for raw in value["rows"]:
        fields = {"code", "symbol", "instrument_id", "name", "board", "last_price", "turnover", "source_as_of"}
        if type(raw) is not dict or set(raw) != fields:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        if type(raw["code"]) is not str or re.fullmatch(r"[0-9]{6}", raw["code"]) is None:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        market_id = 1 if type(raw["symbol"]) is str and raw["symbol"].endswith(".SH") else 0
        member, _reason = _member({
            "f12": raw["code"], "f13": market_id, "f14": raw["name"],
            "f2": raw["last_price"], "f6": raw["turnover"], "f124": None,
        })
        if member is None or (member.symbol, member.instrument_id, member.board) != (
            raw["symbol"], raw["instrument_id"], raw["board"]
        ):
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        source_time = raw["source_as_of"]
        if source_time is not None:
            if type(source_time) is not str:
                raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
            try:
                parsed = datetime.fromisoformat(source_time.replace("Z", "+00:00"))
                if _aware_iso(parsed) != source_time or _source_time(int(parsed.timestamp())) != source_time:
                    raise ValueError
            except (TypeError, ValueError, OverflowError, OSError) as exc:
                raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED") from exc
        if raw["symbol"] in seen:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        seen.add(raw["symbol"])
        rows.append(CatalogRow(
            code=raw["code"], symbol=raw["symbol"], instrument_id=raw["instrument_id"],
            name=member.name, board=member.board, last_price=member.last_price,
            turnover=member.turnover, source_as_of=source_time,
        ))
    if [row.symbol for row in rows] != sorted(seen):
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    reasons: list[tuple[str, int]] = []
    for item in value["exclusion_reasons"]:
        if (type(item) is not dict or set(item) != {"reason", "count"}
                or type(item["reason"]) is not str or type(item["count"]) is not int
                or item["count"] <= 0):
            raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
        reasons.append((item["reason"], item["count"]))
    if reasons != sorted(reasons):
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    membership_exclusion_count = sum(
        count for reason, count in reasons
        if reason in {"INSTRUMENT_ID_INVALID", "UNSUPPORTED_MARKET", "UNSUPPORTED_BOARD", "INSTRUMENT_NAME_INVALID"}
    )
    if len(rows) + membership_exclusion_count != value["reported_total"]:
        raise EastmoneyCatalogError("DIRECTORY_INCOMPLETE")
    rows_tuple = tuple(rows)
    digest = _catalog_digest(rows_tuple)
    if type(value["digest"]) is not str or digest != value["digest"]:
        raise EastmoneyCatalogError("DIRECTORY_WORKER_FAILED")
    return AshareDirectory(
        schema=SCHEMA, provider_id=PROVIDER_ID, source_identity=source_identity,
        observed_at=value["observed_at"], source_as_of=None, market=MARKET,
        reported_total=value["reported_total"], retrieved_count=value["retrieved_count"],
        eligible_count=len(rows_tuple), complete=True, rows=rows_tuple,
        exclusion_reasons=tuple(reasons), digest=digest,
    )


def screen_new_candidates(
    directory: AshareDirectory,
    *,
    as_of: datetime,
    max_candidates: int = 128,
    max_quote_age_seconds: int = DEFAULT_QUOTE_MAX_AGE_SECONDS,
    allowed_future_skew_seconds: int = 5,
) -> CandidateScreen:
    """Choose fresh, ranked new opportunities without claiming alpha."""
    now_text = _aware_iso(as_of)
    if (type(max_candidates) is not int or not 1 <= max_candidates <= 128
            or type(max_quote_age_seconds) is not int or max_quote_age_seconds < 0
            or type(allowed_future_skew_seconds) is not int or allowed_future_skew_seconds < 0):
        raise EastmoneyCatalogError("DIRECTORY_SCREEN_LIMIT_INVALID")
    now = as_of.astimezone(timezone.utc)
    reasons: dict[str, int] = {}
    ranked: list[tuple[Decimal, str]] = []
    times: list[datetime] = []

    def exclude(code: str) -> None:
        reasons[code] = reasons.get(code, 0) + 1

    if not directory.complete:
        exclude("DIRECTORY_INCOMPLETE")
        return CandidateScreen(
            schema=SCREEN_SCHEMA, provider_id=directory.provider_id,
            observed_at=now_text, catalog_digest=directory.digest,
            complete=False, candidate_symbols=(), candidate_count=0,
            source_time_min=None, source_time_max=None,
            exclusion_reasons=tuple(sorted(reasons.items())),
        )
    for row in directory.rows:
        if row.source_as_of is None:
            exclude("QUOTE_TIME_UNKNOWN")
            continue
        try:
            quote_time = datetime.fromisoformat(row.source_as_of.replace("Z", "+00:00")).astimezone(timezone.utc)
        except (TypeError, ValueError):
            exclude("QUOTE_TIME_UNKNOWN")
            continue
        times.append(quote_time)
        age = (now - quote_time).total_seconds()
        if age < -allowed_future_skew_seconds:
            exclude("QUOTE_TIME_FUTURE")
            continue
        if age > max_quote_age_seconds:
            exclude("QUOTE_STALE")
            continue
        price_text = _number_text(row.last_price, max_abs=Decimal("1e7"))
        turnover_text = _number_text(row.turnover, max_abs=Decimal("1e18"))
        if price_text is None or turnover_text is None:
            exclude("QUOTE_VALUE_INVALID")
            continue
        try:
            price = Decimal(price_text)
            turnover = Decimal(turnover_text)
        except (InvalidOperation, TypeError, ValueError):
            exclude("QUOTE_VALUE_INVALID")
            continue
        if not price.is_finite() or price <= 0 or not turnover.is_finite() or turnover <= 0:
            exclude("QUOTE_VALUE_INVALID")
            continue
        ranked.append((turnover, row.symbol))
    ranked.sort(key=lambda item: (item[0].copy_negate(), item[1]))
    symbols = tuple(symbol for _turnover, symbol in ranked[:max_candidates])
    return CandidateScreen(
        schema=SCREEN_SCHEMA, provider_id=directory.provider_id,
        observed_at=now_text, catalog_digest=directory.digest,
        complete=True, candidate_symbols=symbols, candidate_count=len(symbols),
        source_time_min=min(times).isoformat(timespec="seconds").replace("+00:00", "Z") if times else None,
        source_time_max=max(times).isoformat(timespec="seconds").replace("+00:00", "Z") if times else None,
        exclusion_reasons=tuple(sorted(reasons.items())),
    )


def screen_authorized_quotes(
    quote_directory: AshareDirectory,
    authorized_symbols: tuple[str, ...] | list[str],
    authorization_catalog_digest: str,
    *,
    as_of: datetime,
    max_candidates: int = 128,
    max_quote_age_seconds: int = DEFAULT_QUOTE_MAX_AGE_SECONDS,
    allowed_future_skew_seconds: int = 5,
    missing_sample_limit: int = 32,
) -> AuthorizedQuoteScreen:
    """Rank only fresh spot quotes inside a frozen account authorization.

    A complete but partially overlapping quote snapshot may produce candidates
    from its fresh authorized intersection. An incomplete spot batch produces
    no candidates. This screen carries separate digests for the frozen
    authorization and the current quote snapshot.
    """
    if (type(quote_directory) is not AshareDirectory
            or quote_directory.provider_id != PROVIDER_ID
            or quote_directory.schema != SCHEMA or quote_directory.market != MARKET):
        raise EastmoneyCatalogError("DIRECTORY_SCREEN_PROVIDER_INVALID")
    if (type(authorized_symbols) not in {tuple, list}
            or not 1 <= len(authorized_symbols) <= MAX_SYMBOLS
            or any(type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", symbol) is None
                   for symbol in authorized_symbols)
            or len(set(authorized_symbols)) != len(authorized_symbols)):
        raise EastmoneyCatalogError("DIRECTORY_SCREEN_AUTHORIZATION_INVALID")
    if (type(authorization_catalog_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", authorization_catalog_digest) is None):
        raise EastmoneyCatalogError("DIRECTORY_SCREEN_AUTHORIZATION_INVALID")
    if (not isinstance(as_of, datetime) or as_of.tzinfo is None or as_of.utcoffset() is None
            or type(max_candidates) is not int or not 1 <= max_candidates <= 128
            or type(max_quote_age_seconds) is not int or max_quote_age_seconds < 0
            or type(allowed_future_skew_seconds) is not int or allowed_future_skew_seconds < 0
            or type(missing_sample_limit) is not int or not 0 <= missing_sample_limit <= 32):
        raise EastmoneyCatalogError("DIRECTORY_SCREEN_LIMIT_INVALID")

    authorized = frozenset(authorized_symbols)
    now = as_of.astimezone(timezone.utc)
    now_text = _aware_iso(as_of)
    raw_count = quote_directory.retrieved_count
    source_complete = (
        quote_directory.complete is True
        and type(raw_count) is int and 0 <= raw_count <= MAX_SYMBOLS
        and quote_directory.reported_total == raw_count
        and raw_count >= len(quote_directory.rows)
        and quote_directory.eligible_count == len(quote_directory.rows)
    )
    rows_by_symbol: dict[str, CatalogRow] = {}
    reasons: dict[str, int] = {}
    matched_rows: list[CatalogRow] = []
    unauthorized_count = 0
    duplicate_count = 0

    def exclude(reason: str, count: int = 1) -> None:
        reasons[reason] = reasons.get(reason, 0) + count

    for row in quote_directory.rows:
        if type(row) is not CatalogRow:
            source_complete = False
            exclude("QUOTE_ROW_INVALID")
            continue
        if (type(row.symbol) is not str
                or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", row.symbol) is None):
            exclude("QUOTE_SYMBOL_INVALID")
            continue
        if row.symbol in rows_by_symbol:
            duplicate_count += 1
            source_complete = False
            exclude("QUOTE_SYMBOL_DUPLICATE")
            continue
        rows_by_symbol[row.symbol] = row
        if row.symbol not in authorized:
            unauthorized_count += 1
            continue
        matched_rows.append(row)

    matched_symbols = {row.symbol for row in matched_rows}
    missing_symbols = sorted(authorized - matched_symbols)
    missing_count = len(missing_symbols)
    if missing_count:
        exclude("AUTHORIZED_QUOTE_MISSING", missing_count)
    if unauthorized_count:
        exclude("QUOTE_UNAUTHORIZED", unauthorized_count)

    ranked: list[tuple[Decimal, str]] = []
    valid_source_times: list[datetime] = []
    fresh_count = stale_count = invalid_count = 0
    for row in matched_rows:
        source_time: datetime | None = None
        try:
            if type(row.source_as_of) is str:
                parsed = datetime.fromisoformat(row.source_as_of.replace("Z", "+00:00"))
                if parsed.tzinfo is not None and parsed.utcoffset() is not None:
                    source_time = parsed.astimezone(timezone.utc)
        except (TypeError, ValueError, OverflowError):
            source_time = None
        if source_time is None:
            invalid_count += 1
            exclude("QUOTE_TIME_UNKNOWN")
            continue
        valid_source_times.append(source_time)
        age = (now - source_time).total_seconds()
        if age < -allowed_future_skew_seconds:
            invalid_count += 1
            exclude("QUOTE_TIME_FUTURE")
            continue
        if age > max_quote_age_seconds:
            stale_count += 1
            exclude("QUOTE_STALE")
            continue
        fresh_count += 1
        price_text = _number_text(row.last_price, max_abs=Decimal("1e7"))
        turnover_text = _number_text(row.turnover, max_abs=Decimal("1e18"))
        try:
            price = Decimal(price_text) if price_text is not None else None
            turnover = Decimal(turnover_text) if turnover_text is not None else None
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            price = turnover = None
        if (price is None or turnover is None or not price.is_finite() or price <= 0
                or not turnover.is_finite() or turnover <= 0):
            invalid_count += 1
            exclude("QUOTE_VALUE_INVALID")
            continue
        ranked.append((turnover, row.symbol))

    ranked.sort(key=lambda item: (item[0].copy_negate(), item[1]))
    candidate_symbols = tuple(symbol for _turnover, symbol in ranked[:max_candidates])
    try:
        observed = datetime.fromisoformat(quote_directory.observed_at.replace("Z", "+00:00"))
        observed_at = _aware_iso(observed)
    except (AttributeError, TypeError, ValueError, EastmoneyCatalogError):
        source_complete = False
        observed_at = None
    quote_snapshot_digest = hashlib.sha256(_canonical({
        "schema": SCHEMA,
        "provider_id": PROVIDER_ID,
        "market": MARKET,
        "observed_at": observed_at,
        "reported_total": quote_directory.reported_total,
        "retrieved_count": raw_count,
        "eligible_count": quote_directory.eligible_count,
        "rows": [rows_by_symbol[symbol].record() for symbol in sorted(rows_by_symbol)],
    })).hexdigest() if source_complete else None

    # Paper slots use the bound Shanghai market session. Avoid depending on the
    # workstation's local timezone; convert explicitly to UTC+08:00.
    from datetime import timedelta
    market_now = as_of.astimezone(timezone(timedelta(hours=8)))
    local_time = market_now.time().replace(tzinfo=None)
    in_session = (
        clock_time(9, 30) <= local_time < clock_time(11, 30)
        or clock_time(13, 0) <= local_time < clock_time(15, 0)
    )

    if not source_complete:
        status, reason_code, coverage = "WAITING_MARKET_DATA", "DIRECTORY_INCOMPLETE", "INCOMPLETE"
        candidate_symbols = ()
    elif not in_session:
        status, reason_code = "OUTSIDE_SESSION", "OUTSIDE_SESSION"
        coverage = "COMPLETE" if missing_count == 0 else "PARTIAL"
        candidate_symbols = ()
    elif not candidate_symbols:
        status, reason_code = "WAITING_MARKET_DATA", "NO_FRESH_VALID_AUTHORIZED_QUOTES"
        coverage = "COMPLETE" if missing_count == 0 else "PARTIAL"
    else:
        coverage = "COMPLETE" if missing_count == 0 else "PARTIAL"
        status = "COMPLETE" if coverage == "COMPLETE" else "PARTIAL"
        reason_code = None if coverage == "COMPLETE" else "AUTHORIZED_QUOTE_COVERAGE_PARTIAL"

    iso = lambda value: value.isoformat(timespec="seconds").replace("+00:00", "Z")
    return AuthorizedQuoteScreen(
        schema=AUTHORIZED_SCREEN_SCHEMA,
        authorization_catalog_digest=authorization_catalog_digest,
        quote_snapshot_digest=quote_snapshot_digest,
        quote_provider_id=quote_directory.provider_id,
        quote_observed_at=observed_at,
        source_time_min=iso(min(valid_source_times)) if valid_source_times else None,
        source_time_max=iso(max(valid_source_times)) if valid_source_times else None,
        status=status,
        reason_code=reason_code,
        coverage=coverage,
        authorized_count=len(authorized),
        quote_raw_count=raw_count,
        matched_count=len(matched_symbols),
        fresh_count=fresh_count,
        missing_count=missing_count,
        stale_count=stale_count,
        invalid_count=invalid_count + duplicate_count,
        unauthorized_count=unauthorized_count,
        candidate_symbols=candidate_symbols,
        candidate_count=len(candidate_symbols),
        missing_symbol_samples=tuple(missing_symbols[:missing_sample_limit]),
        reason_counts=tuple(sorted(reasons.items())),
    )


__all__ = [
    "AshareDirectory", "AuthorizedQuoteScreen", "CandidateScreen", "CatalogRow", "DirectoryPartition", "EastmoneyCatalogError",
    "EastmoneyAshareDirectoryProvider", "MARKET", "MAX_SYMBOLS", "PROVIDER_ID",
    "screen_authorized_quotes", "screen_new_candidates", "worker_main",
]


def worker_main(argv: list[str]) -> int:
    """Internal desktop child: one bounded directory batch, no account access."""
    if len(argv) != 2:
        return 2
    request_path, result_path = (Path(item) for item in argv)
    try:
        if request_path.stat().st_size > 64 * 1024:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_REQUEST_INVALID")
        request = json.loads(request_path.read_text(encoding="utf-8"))
        fields = {
            "schema", "page_size", "max_symbols", "page_timeout_seconds", "deadline_seconds",
        }
        if type(request) is not dict or set(request) != fields or request.get("schema") != WORKER_SCHEMA:
            raise EastmoneyCatalogError("DIRECTORY_WORKER_REQUEST_INVALID")
        if (
            type(request["page_size"]) is not int or not 1 <= request["page_size"] <= PAGE_SIZE
            or type(request["max_symbols"]) is not int or not 1 <= request["max_symbols"] <= MAX_SYMBOLS
            or isinstance(request["page_timeout_seconds"], bool)
            or type(request["page_timeout_seconds"]) not in {int, float}
            or not math.isfinite(request["page_timeout_seconds"])
            or not 0 < request["page_timeout_seconds"] <= PAGE_TIMEOUT_SECONDS
            or isinstance(request["deadline_seconds"], bool)
            or type(request["deadline_seconds"]) not in {int, float}
            or not math.isfinite(request["deadline_seconds"])
            or not 0 < request["deadline_seconds"] <= FETCH_DEADLINE_SECONDS
        ):
            raise EastmoneyCatalogError("DIRECTORY_WORKER_REQUEST_INVALID")
        provider = EastmoneyAshareDirectoryProvider(
            page_size=request["page_size"],
            max_symbols=request["max_symbols"],
            page_timeout_seconds=request["page_timeout_seconds"],
            deadline_seconds=request["deadline_seconds"],
        )
        started = time.monotonic()
        directory = provider._fetch_directory_direct(
            started=started, deadline=started + request["deadline_seconds"],
        )
        if not directory.complete:
            code = dict(directory.exclusion_reasons).get("DIRECTORY_DEADLINE_EXCEEDED")
            raise EastmoneyCatalogError(
                "DIRECTORY_DEADLINE_EXCEEDED" if code else "DIRECTORY_INCOMPLETE"
            )
        result: dict[str, Any] = {
            "schema": WORKER_SCHEMA, "ok": True,
            "directory": directory.record(), "error_code": None,
        }
    except EastmoneyCatalogError as exc:
        result = {
            "schema": WORKER_SCHEMA, "ok": False,
            "directory": None, "error_code": exc.code,
        }
    except Exception:
        result = {
            "schema": WORKER_SCHEMA, "ok": False,
            "directory": None, "error_code": "DIRECTORY_WORKER_FAILED",
        }
    encoded = _canonical(result)
    if len(encoded) > MAX_DIRECTORY_RESULT_BYTES:
        encoded = _canonical({
            "schema": WORKER_SCHEMA, "ok": False,
            "directory": None, "error_code": "DIRECTORY_RESULT_SIZE_INVALID",
        })
    result_path.write_bytes(encoded)
    return 0
