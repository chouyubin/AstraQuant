"""Bounded four-board Eastmoney spot quotes for research-only screening.

The legacy SH/SZ directory and screen stay unchanged.  This adapter adds a
separate BSE query and a composite snapshot whose completeness requires both
the original SH/SZ partition and the BSE partition.  Authorization is always
supplied separately to ``screen_four_board_authorized_quotes``; quote rows do
not grant directory membership or execution authority.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, time as clock_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import re
import time
from typing import Any, Callable, Mapping

from aq_next.execution.daily_data_time import daily_completion_datetime

from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
    ENDPOINT,
    EastmoneyAshareDirectoryProvider,
    EastmoneyCatalogError,
    MAX_PAGES,
    MAX_SYMBOLS,
    PAGE_SIZE,
    PAGE_TIMEOUT_SECONDS,
    PROVIDER_ID as SH_SZ_PROVIDER_ID,
    SCHEMA as SH_SZ_SCHEMA,
    MARKET as SH_SZ_MARKET,
    _PAGE_PARAMS,
    _BOARD_FILTER as SH_SZ_BOARD_FILTER,
    _FIELDS as SH_SZ_FIELDS,
    _aware_iso,
    _fetch_json,
    _number_text,
    _page_rows,
    _source_time,
)


FOUR_BOARD_SPOT_SCHEMA = "AQN-CN-A-FOUR-BOARD-SPOT/1"
FOUR_BOARD_SPOT_PROVIDER_ID = "EASTMONEY_FOUR_BOARD_SPOT_QUOTES"
FOUR_BOARD_SPOT_MARKET = "CN_A_FOUR_BOARD_SPOT"
FOUR_BOARD_SCREEN_SCHEMA = "AQN-CN-A-FOUR-BOARD-AUTHORIZED-QUOTE-SCREEN/1"
BJ_SPOT_SCHEMA = "AQN-BJ-A-SPOT-QUOTES/1"
BJ_SPOT_PROVIDER_ID = "EASTMONEY_BJ_A_SPOT_QUOTES"
BJ_SPOT_MARKET = "BJ_A_SPOT"
SH_SZ_PARTITION_ID = "SH_SZ_A_SPOT"
BJ_PARTITION_ID = "BJ_A_SPOT"
BJ_BOARD_FILTER = "m:0+t:81+s:2048"
BJ_FIELDS = "f12,f14,f2,f6,f124"
BJ_SOURCE_IDENTITY = f"{ENDPOINT}?fs={BJ_BOARD_FILTER}&fields={BJ_FIELDS}"
FOUR_BOARD_SPOT_SOURCE_IDENTITY = (
    f"SH_SZ:{ENDPOINT}?fs={SH_SZ_BOARD_FILTER}&fields={SH_SZ_FIELDS}"
    f"|BJ:{BJ_SOURCE_IDENTITY}"
)
FOUR_BOARD_SPOT_PARTITION_IDS = (SH_SZ_PARTITION_ID, BJ_PARTITION_ID)
FOUR_BOARD_MAX_SYMBOLS = MAX_SYMBOLS * 2
FOUR_BOARD_PARTITION_DEADLINE_SECONDS = 20.0
QUOTE_MAX_AGE_SECONDS = 300

_SYMBOL = re.compile(r"^[0-9]{6}\.(?:SH|SZ|BJ)$")
_DIGEST = re.compile(r"^[0-9a-f]{64}$")
_ERROR_CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_BOARD_PREFIXES = {
    "SH_MAIN": ("600", "601", "603", "605"),
    "SH_STAR": ("688", "689"),
    "SZ_MAIN": ("000", "001", "002", "003"),
    "SZ_CHINEXT": ("300", "301", "302"),
}
_SOURCE_IDENTITY_BY_PARTITION = {
    SH_SZ_PARTITION_ID: (
        SH_SZ_PROVIDER_ID,
        f"{ENDPOINT}?fs={SH_SZ_BOARD_FILTER}&fields={SH_SZ_FIELDS}",
    ),
    BJ_PARTITION_ID: (BJ_SPOT_PROVIDER_ID, BJ_SOURCE_IDENTITY),
}


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise EastmoneyCatalogError("FOUR_BOARD_SNAPSHOT_INVALID") from exc


def _snapshot_digest(directory: AshareDirectory) -> str:
    payload = {
        "schema": directory.schema,
        "provider_id": directory.provider_id,
        "source_identity": directory.source_identity,
        "observed_at": directory.observed_at,
        "market": directory.market,
        "reported_total": directory.reported_total,
        "retrieved_count": directory.retrieved_count,
        "eligible_count": directory.eligible_count,
        "complete": directory.complete,
        "partitions": [item.record() for item in directory.partitions or ()],
        "rows": [item.record() for item in directory.rows],
        "exclusion_reasons": [
            {"reason": reason, "count": count}
            for reason, count in directory.exclusion_reasons
        ],
    }
    return hashlib.sha256(_canonical(payload)).hexdigest()


def _error_code(exc: BaseException, default: str) -> str:
    value = getattr(exc, "code", None)
    if type(value) is str and _ERROR_CODE.fullmatch(value):
        return value
    return default


def _row_identity_is_valid(
    row: CatalogRow,
    *,
    expected_exchange: str | tuple[str, ...] | None = None,
) -> bool:
    if (
        type(row.code) is not str
        or re.fullmatch(r"[0-9]{6}", row.code) is None
        or type(row.symbol) is not str
        or type(row.instrument_id) is not str
        or type(row.board) is not str
        or type(row.name) is not str
        or not row.name.strip()
        or len(row.name) > 80
        or any(ord(char) < 32 for char in row.name)
    ):
        return False
    exchange = row.symbol.rsplit(".", 1)[-1] if "." in row.symbol else ""
    if expected_exchange is not None:
        allowed_exchanges = {expected_exchange} if type(expected_exchange) is str else set(expected_exchange)
        if exchange not in allowed_exchanges:
            return False
    if row.symbol != f"{row.code}.{exchange}" or row.instrument_id != f"CN.{exchange}.{row.code}":
        return False
    if exchange == "BJ":
        return row.board == "BSE_MAIN"
    return row.board in _BOARD_PREFIXES and row.board.startswith(f"{exchange}_") and row.code.startswith(
        _BOARD_PREFIXES[row.board]
    )


def _source_row(raw: Mapping[str, Any]) -> tuple[CatalogRow | None, str | None]:
    """Map a row returned by the dedicated BSE filter, without interpreting f13."""
    code = raw.get("f12")
    name = raw.get("f14")
    if type(code) is not str or re.fullmatch(r"[0-9]{6}", code) is None:
        return None, "INSTRUMENT_ID_INVALID"
    if (
        type(name) is not str
        or not name.strip()
        or len(name.strip()) > 80
        or any(ord(char) < 32 for char in name)
    ):
        return None, "INSTRUMENT_NAME_INVALID"
    return CatalogRow(
        code=code,
        symbol=f"{code}.BJ",
        instrument_id=f"CN.BJ.{code}",
        name=name.strip(),
        board="BSE_MAIN",
        last_price=_number_text(raw.get("f2"), max_abs=Decimal("1e7")),
        turnover=_number_text(raw.get("f6"), max_abs=Decimal("1e18")),
        source_as_of=_source_time(raw.get("f124")),
    ), None


PageFetcher = Callable[[Mapping[str, str]], Mapping[str, Any]]
Clock = Callable[[], datetime]


class EastmoneyBeijingSpotQuoteProvider:
    """Fetch the Eastmoney BSE spot partition using its dedicated board filter."""

    def __init__(
        self,
        *,
        fetch_page: PageFetcher | None = None,
        clock: Clock | None = None,
        page_size: int = PAGE_SIZE,
        max_symbols: int = MAX_SYMBOLS,
        page_timeout_seconds: float = PAGE_TIMEOUT_SECONDS,
        deadline_seconds: float = FOUR_BOARD_PARTITION_DEADLINE_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if type(page_size) is not int or not 1 <= page_size <= PAGE_SIZE:
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        if type(max_symbols) is not int or not 1 <= max_symbols <= MAX_SYMBOLS:
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        if (
            not math.isfinite(page_timeout_seconds)
            or not 0 < page_timeout_seconds <= PAGE_TIMEOUT_SECONDS
            or not math.isfinite(deadline_seconds)
            or not 0 < deadline_seconds <= FOUR_BOARD_PARTITION_DEADLINE_SECONDS
        ):
            raise EastmoneyCatalogError("DIRECTORY_LIMIT_INVALID")
        self._fetch_page = fetch_page
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._page_size = page_size
        self._max_symbols = max_symbols
        self._page_timeout_seconds = page_timeout_seconds
        self._deadline_seconds = deadline_seconds
        self._monotonic = monotonic

    def fetch_directory(self) -> AshareDirectory:
        started = self._monotonic()
        deadline = started + self._deadline_seconds
        observed_at = _aware_iso(self._clock())
        retrieved = 0
        reported_total: int | None = None
        complete = True
        issues: dict[str, int] = {}
        rows_by_symbol: dict[str, CatalogRow] = {}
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
                "fs": BJ_BOARD_FILTER,
                "fields": BJ_FIELDS,
            }
            try:
                if self._fetch_page is None:
                    payload = _fetch_json(
                        params,
                        timeout=min(self._page_timeout_seconds, max(0.001, remaining)),
                    )
                else:
                    payload = self._fetch_page(params)
                total, page_rows = _page_rows(payload)
            except Exception as exc:
                complete = False
                code = _error_code(exc, "DIRECTORY_PAGE_UNAVAILABLE")
                issues[code] = issues.get(code, 0) + 1
                break

            if total <= 0:
                complete = False
                issues["DIRECTORY_EMPTY"] = 1
                break
            if total > self._max_symbols:
                complete = False
                issues["DIRECTORY_SIZE_LIMIT"] = 1
                break
            if reported_total is None:
                reported_total = total
                expected_pages = (total + self._page_size - 1) // self._page_size
                if expected_pages > MAX_PAGES:
                    complete = False
                    issues["DIRECTORY_PAGE_LIMIT"] = 1
                    break
            elif total != reported_total:
                complete = False
                issues["DIRECTORY_TOTAL_CHANGED"] = issues.get("DIRECTORY_TOTAL_CHANGED", 0) + 1

            retrieved += len(page_rows)
            expected_count = max(0, min(self._page_size, total - (page - 1) * self._page_size))
            if len(page_rows) != expected_count:
                complete = False
                issues["DIRECTORY_PAGE_COUNT_MISMATCH"] = issues.get(
                    "DIRECTORY_PAGE_COUNT_MISMATCH", 0
                ) + 1
            for raw in page_rows:
                row, reason = _source_row(raw)
                if row is None:
                    issue = reason or "QUOTE_ROW_INVALID"
                    issues[issue] = issues.get(issue, 0) + 1
                    complete = False
                    continue
                if row.symbol in rows_by_symbol:
                    issues["DIRECTORY_DUPLICATE_ID"] = issues.get("DIRECTORY_DUPLICATE_ID", 0) + 1
                    complete = False
                    continue
                rows_by_symbol[row.symbol] = row

            if self._monotonic() >= deadline:
                complete = False
                issues["DIRECTORY_DEADLINE_EXCEEDED"] = 1
                break
            if reported_total is not None and retrieved >= reported_total:
                break
            if page >= expected_pages:
                complete = False
                issues["DIRECTORY_RETRIEVED_COUNT_MISMATCH"] = 1
                break

        if reported_total is None:
            reported_total = 0
            complete = False
        if retrieved != reported_total:
            complete = False
            issues["DIRECTORY_RETRIEVED_COUNT_MISMATCH"] = 1
        if len(rows_by_symbol) != retrieved:
            complete = False
        rows = tuple(rows_by_symbol[key] for key in sorted(rows_by_symbol))
        return AshareDirectory(
            schema=BJ_SPOT_SCHEMA,
            provider_id=BJ_SPOT_PROVIDER_ID,
            source_identity=BJ_SOURCE_IDENTITY,
            observed_at=observed_at,
            source_as_of=None,
            market=BJ_SPOT_MARKET,
            reported_total=reported_total,
            retrieved_count=retrieved,
            eligible_count=len(rows),
            complete=complete,
            rows=rows,
            exclusion_reasons=tuple(sorted(issues.items())),
            digest="",
        )


@dataclass(frozen=True)
class _FetchedPartition:
    partition_id: str
    provider_id: str
    query_identity: str
    observed_at: str
    reported_total: int | None
    retrieved_count: int
    rows: tuple[CatalogRow, ...]
    complete: bool
    error_code: str | None
    exclusion_reasons: tuple[tuple[str, int], ...]


def _validate_source_directory(
    value: Any,
    *,
    partition_id: str,
    expected_schema: str,
    expected_provider: str,
    expected_market: str,
    expected_identity: str,
    expected_exchange: str | tuple[str, ...],
    fallback_observed_at: str,
) -> _FetchedPartition:
    unavailable = lambda code: _FetchedPartition(
        partition_id=partition_id,
        provider_id=expected_provider,
        query_identity=expected_identity,
        observed_at=fallback_observed_at,
        reported_total=None,
        retrieved_count=0,
        rows=(),
        complete=False,
        error_code=code,
        exclusion_reasons=((code, 1),),
    )
    if type(value) is not AshareDirectory:
        return unavailable("QUOTE_SOURCE_RESULT_INVALID")
    metadata_ok = (
        value.schema == expected_schema
        and value.provider_id == expected_provider
        and value.market == expected_market
        and value.source_identity == expected_identity
        and value.source_as_of is None
        and type(value.observed_at) is str
        and type(value.rows) is tuple
        and type(value.reported_total) is int
        and value.reported_total >= 0
        and type(value.retrieved_count) is int
        and value.retrieved_count >= 0
        and type(value.eligible_count) is int
        and value.eligible_count >= 0
        and type(value.complete) is bool
        and type(value.exclusion_reasons) is tuple
    )
    if not metadata_ok:
        return unavailable("QUOTE_SOURCE_RESULT_INVALID")
    try:
        parsed = datetime.fromisoformat(value.observed_at.replace("Z", "+00:00"))
        observed_at = _aware_iso(parsed)
    except (AttributeError, TypeError, ValueError, EastmoneyCatalogError):
        return unavailable("QUOTE_SOURCE_RESULT_INVALID")
    reasons: list[tuple[str, int]] = []
    for item in value.exclusion_reasons:
        if (
            type(item) is not tuple
            or len(item) != 2
            or type(item[0]) is not str
            or _ERROR_CODE.fullmatch(item[0]) is None
            or type(item[1]) is not int
            or item[1] <= 0
        ):
            return unavailable("QUOTE_SOURCE_RESULT_INVALID")
        reasons.append(item)
    rows: list[CatalogRow] = []
    row_error = False
    for row in value.rows:
        if type(row) is not CatalogRow or not _row_identity_is_valid(row, expected_exchange=expected_exchange):
            row_error = True
            continue
        rows.append(row)
    if len(rows) != value.eligible_count or len(rows) != len(value.rows):
        row_error = True
    complete = (
        value.complete is True
        and value.reported_total == value.retrieved_count
        and value.eligible_count == value.retrieved_count
        and not reasons
        and not row_error
    )
    error_code = None
    if row_error:
        error_code = "QUOTE_SOURCE_ROW_INVALID"
        reasons.append((error_code, max(1, len(value.rows) - len(rows))))
    elif not complete:
        error_code = next((code for code, _count in reasons), "QUOTE_PARTITION_INCOMPLETE")
    return _FetchedPartition(
        partition_id=partition_id,
        provider_id=expected_provider,
        query_identity=expected_identity,
        observed_at=observed_at,
        reported_total=value.reported_total,
        retrieved_count=value.retrieved_count,
        rows=tuple(rows),
        complete=complete,
        error_code=error_code,
        exclusion_reasons=tuple(sorted(reasons)),
    )


def _failed_partition(partition_id: str, code: str, observed_at: str) -> _FetchedPartition:
    provider_id, identity = _SOURCE_IDENTITY_BY_PARTITION[partition_id]
    return _FetchedPartition(
        partition_id=partition_id,
        provider_id=provider_id,
        query_identity=identity,
        observed_at=observed_at,
        reported_total=None,
        retrieved_count=0,
        rows=(),
        complete=False,
        error_code=code,
        exclusion_reasons=((code, 1),),
    )


def _partition_record(source: _FetchedPartition) -> DirectoryPartition:
    if source.complete:
        coverage = "SOURCE_COMPLETE"
    elif source.reported_total is None and not source.rows:
        coverage = f"SOURCE_UNAVAILABLE:{source.error_code or 'QUOTE_SOURCE_UNAVAILABLE'}"
    else:
        coverage = f"SOURCE_PARTIAL:{source.error_code or 'QUOTE_PARTITION_INCOMPLETE'}"
    return DirectoryPartition(
        partition_id=source.partition_id,
        provider_id=source.provider_id,
        domain="SPOT_QUOTES",
        query_identity=source.query_identity,
        observed_at=source.observed_at,
        reported_total=source.reported_total,
        retrieved_count=source.retrieved_count,
        eligible_count=len(source.rows),
        excluded_count=sum(count for _reason, count in source.exclusion_reasons),
        exclusion_reasons=source.exclusion_reasons,
        coverage_basis=coverage,
    )


class FourBoardSpotQuoteProvider:
    """Combine independent SH/SZ and BSE quote partitions under one DTO."""

    def __init__(
        self,
        *,
        sh_sz_provider_factory: Callable[[], Any] | None = None,
        bj_provider_factory: Callable[[], Any] | None = None,
        clock: Clock | None = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._monotonic = monotonic
        self._sh_sz_provider_factory = sh_sz_provider_factory or (
            lambda: EastmoneyAshareDirectoryProvider(
                clock=self._clock,
                page_timeout_seconds=PAGE_TIMEOUT_SECONDS,
                deadline_seconds=FOUR_BOARD_PARTITION_DEADLINE_SECONDS,
                monotonic=self._monotonic,
            )
        )
        self._bj_provider_factory = bj_provider_factory or (
            lambda: EastmoneyBeijingSpotQuoteProvider(
                page_timeout_seconds=PAGE_TIMEOUT_SECONDS,
                deadline_seconds=FOUR_BOARD_PARTITION_DEADLINE_SECONDS,
                monotonic=self._monotonic,
            )
        )
        self.provider_id = FOUR_BOARD_SPOT_PROVIDER_ID

    def fetch_directory(self) -> AshareDirectory:
        observed_at = _aware_iso(self._clock())
        sources: list[_FetchedPartition] = []
        for partition_id, factory, schema, provider, market, identity, exchange in (
            (
                SH_SZ_PARTITION_ID,
                self._sh_sz_provider_factory,
                SH_SZ_SCHEMA,
                SH_SZ_PROVIDER_ID,
                SH_SZ_MARKET,
                _SOURCE_IDENTITY_BY_PARTITION[SH_SZ_PARTITION_ID][1],
                ("SH", "SZ"),
            ),
            (
                BJ_PARTITION_ID,
                self._bj_provider_factory,
                BJ_SPOT_SCHEMA,
                BJ_SPOT_PROVIDER_ID,
                BJ_SPOT_MARKET,
                BJ_SOURCE_IDENTITY,
                "BJ",
            ),
        ):
            try:
                source_directory = factory().fetch_directory()
            except Exception as exc:
                sources.append(_failed_partition(
                    partition_id,
                    _error_code(exc, "QUOTE_SOURCE_UNAVAILABLE"),
                    observed_at,
                ))
                continue
            sources.append(_validate_source_directory(
                source_directory,
                partition_id=partition_id,
                expected_schema=schema,
                expected_provider=provider,
                expected_market=market,
                expected_identity=identity,
                expected_exchange=exchange,
                fallback_observed_at=observed_at,
            ))

        rows_by_symbol: dict[str, CatalogRow] = {}
        duplicate_symbols: set[str] = set()
        partition_conflicts: set[str] = set()
        issues: dict[str, int] = {}
        partitions: list[DirectoryPartition] = []
        for source in sources:
            for reason, count in source.exclusion_reasons:
                issues[reason] = issues.get(reason, 0) + count
            for row in source.rows:
                previous = rows_by_symbol.get(row.symbol)
                if previous is not None:
                    duplicate_symbols.add(row.symbol)
                    partition_conflicts.add(source.partition_id)
                    partition_conflicts.update(
                        item.partition_id
                        for item in sources
                        if any(existing.symbol == row.symbol for existing in item.rows)
                    )
                    issues["QUOTE_SYMBOL_DUPLICATE"] = issues.get("QUOTE_SYMBOL_DUPLICATE", 0) + 1
                    continue
                rows_by_symbol[row.symbol] = row
        for symbol in duplicate_symbols:
            rows_by_symbol.pop(symbol, None)
        if partition_conflicts:
            sources = [
                _FetchedPartition(
                    partition_id=item.partition_id,
                    provider_id=item.provider_id,
                    query_identity=item.query_identity,
                    observed_at=item.observed_at,
                    reported_total=item.reported_total,
                    retrieved_count=item.retrieved_count,
                    rows=tuple(row for row in item.rows if row.symbol not in duplicate_symbols),
                    complete=False if item.partition_id in partition_conflicts else item.complete,
                    error_code=("QUOTE_SYMBOL_DUPLICATE" if item.partition_id in partition_conflicts else item.error_code),
                    exclusion_reasons=(
                        tuple(sorted((*item.exclusion_reasons, ("QUOTE_SYMBOL_DUPLICATE", 1))))
                        if item.partition_id in partition_conflicts
                        else item.exclusion_reasons
                    ),
                )
                for item in sources
            ]
        partitions = [_partition_record(item) for item in sources]
        rows = tuple(rows_by_symbol[key] for key in sorted(rows_by_symbol))
        known_totals = [item.reported_total for item in sources if item.reported_total is not None]
        reported_total = sum(known_totals)
        retrieved_count = sum(item.retrieved_count for item in sources)
        complete = (
            len(sources) == len(FOUR_BOARD_SPOT_PARTITION_IDS)
            and {item.partition_id for item in sources} == set(FOUR_BOARD_SPOT_PARTITION_IDS)
            and all(item.complete for item in sources)
            and not partition_conflicts
            and retrieved_count == reported_total
            and len(rows) == retrieved_count
        )
        result = AshareDirectory(
            schema=FOUR_BOARD_SPOT_SCHEMA,
            provider_id=FOUR_BOARD_SPOT_PROVIDER_ID,
            source_identity=FOUR_BOARD_SPOT_SOURCE_IDENTITY,
            observed_at=observed_at,
            source_as_of=None,
            market=FOUR_BOARD_SPOT_MARKET,
            reported_total=reported_total,
            retrieved_count=retrieved_count,
            eligible_count=len(rows),
            complete=complete,
            rows=rows,
            exclusion_reasons=tuple(sorted(issues.items())),
            digest="",
            partitions=tuple(partitions),
            coverage_note=(
                "Research spot snapshot only. SH/SZ and BSE quote partitions are independently sourced; "
                "complete requires both. BSE identity comes from its dedicated board-filter query; f13 is not interpreted."
            ),
        )
        return AshareDirectory(
            schema=result.schema,
            provider_id=result.provider_id,
            source_identity=result.source_identity,
            observed_at=result.observed_at,
            source_as_of=None,
            market=result.market,
            reported_total=result.reported_total,
            retrieved_count=result.retrieved_count,
            eligible_count=result.eligible_count,
            complete=result.complete,
            rows=result.rows,
            exclusion_reasons=result.exclusion_reasons,
            digest=_snapshot_digest(result),
            partitions=result.partitions,
            coverage_note=result.coverage_note,
        )


@dataclass(frozen=True)
class FourBoardAuthorizedQuoteScreen:
    schema: str
    authorization_catalog_digest: str
    quote_snapshot_digest: str
    quote_provider_id: str
    quote_observed_at: str
    source_time_min: str | None
    source_time_max: str | None
    status: str
    reason_code: str | None
    coverage: str
    source_coverage: tuple[tuple[str, str], ...]
    source_gaps: tuple[tuple[str, str], ...]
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
    paper_data_eligible: bool = False
    execution_authority: bool = False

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
            "source_coverage": [
                {"partition_id": partition_id, "coverage": coverage}
                for partition_id, coverage in self.source_coverage
            ],
            "source_gaps": [
                {"partition_id": partition_id, "error_code": code}
                for partition_id, code in self.source_gaps
            ],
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
            "paper_data_eligible": self.paper_data_eligible,
            "execution_authority": self.execution_authority,
        }


FOUR_BOARD_DAILY_CLOSE_SCREEN_SCHEMA = "AQN-FOUR-BOARD-DAILY-CLOSE-QUOTE-SCREEN/1"


@dataclass(frozen=True)
class DailyCloseQuoteScreen:
    """Date-qualified postclose spot turnover screening result.

    This wrapper nests the unchanged four-board spot screen and grants no
    Source, READY, execution, or input entitlement: a separately qualified
    complete daily bar stays a later research/sizing/fill requirement.
    """

    market_input_day: str
    knowledge_cutoff: str
    screen: FourBoardAuthorizedQuoteScreen

    def record(self) -> dict[str, Any]:
        return {
            "schema": FOUR_BOARD_DAILY_CLOSE_SCREEN_SCHEMA,
            "market_input_day": self.market_input_day,
            "knowledge_cutoff": self.knowledge_cutoff,
            "screen": self.screen.record(),
            "complete_daily_bar": False,
            "paper_data_eligible": False,
            "execution_authority": False,
        }


def _validate_composite_directory(directory: Any) -> tuple[DirectoryPartition, ...]:
    from aq_next.data.tencent_spot_quotes import TencentQuoteSnapshot, validate_tencent_quote_snapshot

    if type(directory) is TencentQuoteSnapshot:
        return validate_tencent_quote_snapshot(directory)
    if (
        type(directory) is not AshareDirectory
        or directory.schema != FOUR_BOARD_SPOT_SCHEMA
        or directory.provider_id != FOUR_BOARD_SPOT_PROVIDER_ID
        or directory.market != FOUR_BOARD_SPOT_MARKET
        or directory.source_identity != FOUR_BOARD_SPOT_SOURCE_IDENTITY
        or directory.source_as_of is not None
        or type(directory.observed_at) is not str
        or type(directory.partitions) is not tuple
        or type(directory.rows) is not tuple
        or type(directory.complete) is not bool
        or type(directory.reported_total) is not int
        or directory.reported_total < 0
        or type(directory.retrieved_count) is not int
        or directory.retrieved_count < 0
        or type(directory.eligible_count) is not int
        or directory.eligible_count < 0
        or type(directory.exclusion_reasons) is not tuple
        or type(directory.digest) is not str
        or _DIGEST.fullmatch(directory.digest) is None
    ):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    try:
        observed = datetime.fromisoformat(directory.observed_at.replace("Z", "+00:00"))
        if _aware_iso(observed) != directory.observed_at:
            raise ValueError
    except (AttributeError, TypeError, ValueError, EastmoneyCatalogError) as exc:
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID") from exc
    for reason in directory.exclusion_reasons:
        if (
            type(reason) is not tuple
            or len(reason) != 2
            or type(reason[0]) is not str
            or _ERROR_CODE.fullmatch(reason[0]) is None
            or type(reason[1]) is not int
            or reason[1] <= 0
        ):
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    if tuple(directory.exclusion_reasons) != tuple(sorted(directory.exclusion_reasons)):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    by_id: dict[str, DirectoryPartition] = {}
    for item in directory.partitions:
        if (
            type(item) is not DirectoryPartition
            or type(item.partition_id) is not str
            or item.partition_id in by_id
        ):
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        expected_provider, expected_identity = _SOURCE_IDENTITY_BY_PARTITION.get(
            item.partition_id, (None, None)
        )
        if (
            expected_provider is None
            or item.provider_id != expected_provider
            or item.domain != "SPOT_QUOTES"
            or item.query_identity != expected_identity
            or type(item.observed_at) is not str
            or type(item.coverage_basis) is not str
            or type(item.retrieved_count) is not int
            or item.retrieved_count < 0
            or type(item.eligible_count) is not int
            or item.eligible_count < 0
            or type(item.excluded_count) is not int
            or item.excluded_count < 0
            or (
                item.coverage_basis not in {"SOURCE_COMPLETE", "SOURCE_PARTIAL"}
                and not item.coverage_basis.startswith(("SOURCE_PARTIAL:", "SOURCE_UNAVAILABLE:"))
            )
            or type(item.exclusion_reasons) is not tuple
        ):
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        try:
            partition_observed = datetime.fromisoformat(item.observed_at.replace("Z", "+00:00"))
            if _aware_iso(partition_observed) != item.observed_at:
                raise ValueError
        except (AttributeError, TypeError, ValueError, EastmoneyCatalogError) as exc:
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID") from exc
        if item.coverage_basis == "SOURCE_COMPLETE":
            if (
                type(item.reported_total) is not int
                or item.reported_total != item.retrieved_count
                or item.eligible_count != item.retrieved_count
                or item.excluded_count != 0
            ):
                raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        else:
            if item.reported_total is not None and (
                type(item.reported_total) is not int or item.reported_total < 0
            ):
                raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
            if item.coverage_basis.startswith("SOURCE_UNAVAILABLE:") and (
                item.reported_total is not None or item.retrieved_count != 0
            ):
                raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        for reason in item.exclusion_reasons:
            if (
                type(reason) is not tuple
                or len(reason) != 2
                or type(reason[0]) is not str
                or _ERROR_CODE.fullmatch(reason[0]) is None
                or type(reason[1]) is not int
                or reason[1] <= 0
            ):
                raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        if sum(count for _code, count in item.exclusion_reasons) != item.excluded_count:
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
        by_id[item.partition_id] = item
    if set(by_id) != set(FOUR_BOARD_SPOT_PARTITION_IDS):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    partition_total = sum(item.reported_total or 0 for item in by_id.values())
    partition_retrieved = sum(item.retrieved_count for item in by_id.values())
    if (
        directory.reported_total != partition_total
        or directory.retrieved_count != partition_retrieved
        or directory.eligible_count != len(directory.rows)
        or len(directory.rows) > FOUR_BOARD_MAX_SYMBOLS
        or any(type(row) is not CatalogRow or not _row_identity_is_valid(row) for row in directory.rows)
        or tuple(row.symbol for row in directory.rows)
        != tuple(sorted({row.symbol for row in directory.rows}))
    ):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    rows_by_partition = {item: 0 for item in FOUR_BOARD_SPOT_PARTITION_IDS}
    for row in directory.rows:
        partition_id = BJ_PARTITION_ID if row.symbol.endswith(".BJ") else SH_SZ_PARTITION_ID
        rows_by_partition[partition_id] += 1
    if any(
        rows_by_partition[item] != by_id[item].eligible_count
        or (by_id[item].coverage_basis.startswith("SOURCE_UNAVAILABLE:") and rows_by_partition[item] != 0)
        for item in FOUR_BOARD_SPOT_PARTITION_IDS
    ):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    every_partition_complete = all(
        by_id[item].coverage_basis == "SOURCE_COMPLETE" for item in FOUR_BOARD_SPOT_PARTITION_IDS
    )
    if directory.complete is not every_partition_complete:
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    if directory.complete and len(directory.rows) != directory.retrieved_count:
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    if _snapshot_digest(directory) != directory.digest:
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_SNAPSHOT_INVALID")
    return tuple(by_id[item] for item in FOUR_BOARD_SPOT_PARTITION_IDS)


def _resolve_quote_status(
    candidates: tuple[str, ...],
    coverage: str,
    gaps: list[tuple[str, str]],
) -> tuple[str, str | None]:
    """Shared post-coverage status for intraday and daily-close screening."""
    if not candidates:
        return (
            "WAITING_MARKET_DATA",
            "QUOTE_SOURCES_UNAVAILABLE"
            if coverage == "UNAVAILABLE"
            else "NO_FRESH_VALID_AUTHORIZED_QUOTES",
        )
    if coverage == "COMPLETE":
        return "COMPLETE", None
    return (
        "PARTIAL",
        "QUOTE_SOURCE_COVERAGE_PARTIAL" if gaps else "AUTHORIZED_QUOTE_COVERAGE_PARTIAL",
    )


def screen_four_board_authorized_quotes(
    quote_directory: AshareDirectory,
    authorized_symbols: tuple[str, ...] | list[str],
    authorization_catalog_digest: str,
    *,
    as_of: datetime,
    max_candidates: int = 128,
    max_quote_age_seconds: int = QUOTE_MAX_AGE_SECONDS,
    allowed_future_skew_seconds: int = 5,
    missing_sample_limit: int = 32,
) -> FourBoardAuthorizedQuoteScreen:
    """Screen current spot quotes only within a separately frozen authorization.

    Partial source snapshots may rank their usable authorized rows, but their
    coverage stays PARTIAL/UNAVAILABLE and the record names each failed source.
    An all-board COMPLETE result requires both independent query partitions.
    """
    return _screen_four_board_authorized_quotes_common(
        quote_directory,
        authorized_symbols,
        authorization_catalog_digest,
        as_of=as_of,
        max_candidates=max_candidates,
        max_quote_age_seconds=max_quote_age_seconds,
        allowed_future_skew_seconds=allowed_future_skew_seconds,
        missing_sample_limit=missing_sample_limit,
    )


def _market_input_day_start(market_input_day: Any) -> datetime:
    """Return China midnight of an exact canonical YYYY-MM-DD market input day."""
    if type(market_input_day) is not str:
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_LIMIT_INVALID")
    try:
        parsed_day = datetime.fromisoformat(market_input_day)
    except (TypeError, ValueError, OverflowError):
        parsed_day = None
    if parsed_day is None or parsed_day.isoformat() != market_input_day + "T00:00:00":
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_LIMIT_INVALID")
    return parsed_day.replace(tzinfo=timezone(timedelta(hours=8)))


def _screen_four_board_authorized_quotes_common(
    quote_directory: AshareDirectory,
    authorized_symbols: tuple[str, ...] | list[str],
    authorization_catalog_digest: str,
    *,
    as_of: datetime,
    max_candidates: int,
    missing_sample_limit: int,
    max_quote_age_seconds: int | None = None,
    allowed_future_skew_seconds: int | None = None,
    market_day_start: datetime | None = None,
) -> FourBoardAuthorizedQuoteScreen:
    """Shared implementation behind the intraday and daily-close screens.

    Intraday keeps the real clock/session/max-age gates unchanged.  The
    explicit daily-close mode (market_day_start set) never reports
    OUTSIDE_SESSION and admits a row only when its actual source timestamp
    falls on the caller-qualified market day in China at or before the actual
    observation cutoff.
    """
    partitions = _validate_composite_directory(quote_directory)
    if (
        type(authorized_symbols) not in {tuple, list}
        or not 1 <= len(authorized_symbols) <= FOUR_BOARD_MAX_SYMBOLS
        or any(type(symbol) is not str or _SYMBOL.fullmatch(symbol) is None for symbol in authorized_symbols)
        or len(set(authorized_symbols)) != len(authorized_symbols)
        or type(authorization_catalog_digest) is not str
        or _DIGEST.fullmatch(authorization_catalog_digest) is None
    ):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_AUTHORIZATION_INVALID")
    if (
        not isinstance(as_of, datetime)
        or as_of.tzinfo is None
        or as_of.utcoffset() is None
        or type(max_candidates) is not int
        or not 1 <= max_candidates <= 128
        or type(missing_sample_limit) is not int
        or not 0 <= missing_sample_limit <= 32
        or (
            market_day_start is None
            and (
                type(max_quote_age_seconds) is not int
                or max_quote_age_seconds < 0
                or type(allowed_future_skew_seconds) is not int
                or allowed_future_skew_seconds < 0
            )
        )
    ):
        raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_LIMIT_INVALID")

    daily_cutoff: datetime | None = None
    market_day_end: datetime | None = None
    if market_day_start is not None:
        # Actual acquisition must be at or after the day's 15:35 China close
        # bound and no later than the actual aware as_of clock; unknown or
        # future directory timestamps never reach this branch (snapshot check).
        observed = datetime.fromisoformat(quote_directory.observed_at.replace("Z", "+00:00"))
        day_close_bound = daily_completion_datetime(market_day_start.date(), market_day_start.tzinfo)
        if observed < day_close_bound or observed > as_of:
            raise EastmoneyCatalogError("FOUR_BOARD_SCREEN_DAILY_OBSERVATION_INVALID")
        daily_cutoff = min(observed, as_of).astimezone(timezone.utc)
        market_day_end = market_day_start + timedelta(days=1)

    authorized = frozenset(authorized_symbols)
    rows_by_symbol: dict[str, CatalogRow] = {}
    reason_counts: dict[str, int] = {}
    unauthorized_count = 0
    duplicate_count = 0

    def exclude(reason: str, count: int = 1) -> None:
        reason_counts[reason] = reason_counts.get(reason, 0) + count

    for row in quote_directory.rows:
        if row.symbol in rows_by_symbol:
            duplicate_count += 1
            exclude("QUOTE_SYMBOL_DUPLICATE")
            continue
        rows_by_symbol[row.symbol] = row
        if row.symbol not in authorized:
            unauthorized_count += 1
            exclude("QUOTE_UNAUTHORIZED")
    matched_rows = [rows_by_symbol[symbol] for symbol in sorted(authorized & rows_by_symbol.keys())]
    missing_symbols = sorted(authorized - rows_by_symbol.keys())
    if missing_symbols:
        exclude("AUTHORIZED_QUOTE_MISSING", len(missing_symbols))

    now = as_of.astimezone(timezone.utc)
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
            exclude(
                "DAILY_QUOTE_TIME_UNKNOWN"
                if market_day_start is not None
                else "QUOTE_TIME_UNKNOWN"
            )
            continue
        valid_source_times.append(source_time)
        if market_day_start is None:
            age = (now - source_time).total_seconds()
            if age < -allowed_future_skew_seconds:
                invalid_count += 1
                exclude("QUOTE_TIME_FUTURE")
                continue
            if age > max_quote_age_seconds:
                stale_count += 1
                exclude("QUOTE_STALE")
                continue
        else:
            # Date-qualified turnover screening: earlier trades inside the
            # same China market day stay eligible; no 300-second gate here.
            source_local = source_time.astimezone(timezone(timedelta(hours=8)))
            if source_local < market_day_start:
                stale_count += 1
                exclude("DAILY_QUOTE_DAY_PRIOR")
                continue
            if source_local >= market_day_end:
                invalid_count += 1
                exclude("DAILY_QUOTE_DAY_FUTURE")
                continue
            if source_time > daily_cutoff:
                invalid_count += 1
                exclude("DAILY_QUOTE_TIME_FUTURE")
                continue
        fresh_count += 1
        price_text = _number_text(row.last_price, max_abs=Decimal("1e7"))
        turnover_text = _number_text(row.turnover, max_abs=Decimal("1e18"))
        try:
            price = Decimal(price_text) if price_text is not None else None
            turnover = Decimal(turnover_text) if turnover_text is not None else None
        except (InvalidOperation, TypeError, ValueError, OverflowError):
            price = turnover = None
        if (
            price is None
            or turnover is None
            or not price.is_finite()
            or price <= 0
            or not turnover.is_finite()
            or turnover <= 0
        ):
            invalid_count += 1
            exclude("QUOTE_VALUE_INVALID")
            continue
        ranked.append((turnover, row.symbol))
    ranked.sort(key=lambda item: (item[0].copy_negate(), item[1]))
    candidates = tuple(symbol for _turnover, symbol in ranked[:max_candidates])

    partition_status = tuple((item.partition_id, item.coverage_basis) for item in partitions)
    gaps: list[tuple[str, str]] = []
    for item in partitions:
        if item.coverage_basis == "SOURCE_COMPLETE":
            continue
        if item.coverage_basis.startswith(("SOURCE_UNAVAILABLE:", "SOURCE_PARTIAL:")):
            code = item.coverage_basis.split(":", 1)[1]
        elif item.exclusion_reasons:
            code = item.exclusion_reasons[0][0]
        else:
            code = "QUOTE_PARTITION_INCOMPLETE"
        if type(code) is not str or _ERROR_CODE.fullmatch(code) is None:
            code = "QUOTE_PARTITION_INCOMPLETE"
        gaps.append((item.partition_id, code))
        exclude(f"{item.partition_id}_SOURCE_GAP")

    all_sources_complete = quote_directory.complete
    if not all_sources_complete and not rows_by_symbol:
        coverage = "UNAVAILABLE"
    elif all_sources_complete and not missing_symbols:
        coverage = "COMPLETE"
    else:
        coverage = "PARTIAL"

    if market_day_start is None:
        market_now = as_of.astimezone(timezone(timedelta(hours=8)))
        local_time = market_now.time().replace(tzinfo=None)
        in_session = (
            clock_time(9, 30) <= local_time < clock_time(11, 30)
            or clock_time(13, 0) <= local_time < clock_time(15, 0)
        )
        if not in_session:
            status, reason_code, candidates = "OUTSIDE_SESSION", "OUTSIDE_SESSION", ()
        else:
            status, reason_code = _resolve_quote_status(candidates, coverage, gaps)
    else:
        # The daily-close path never reports the intraday OUTSIDE_SESSION
        # verdict; it still waits/refuses when no usable facts exist.
        status, reason_code = _resolve_quote_status(candidates, coverage, gaps)

    source_time_iso = lambda value: value.isoformat(timespec="seconds").replace("+00:00", "Z")
    return FourBoardAuthorizedQuoteScreen(
        schema=FOUR_BOARD_SCREEN_SCHEMA,
        authorization_catalog_digest=authorization_catalog_digest,
        quote_snapshot_digest=quote_directory.digest,
        quote_provider_id=quote_directory.provider_id,
        quote_observed_at=quote_directory.observed_at,
        source_time_min=source_time_iso(min(valid_source_times)) if valid_source_times else None,
        source_time_max=source_time_iso(max(valid_source_times)) if valid_source_times else None,
        status=status,
        reason_code=reason_code,
        coverage=coverage,
        source_coverage=partition_status,
        source_gaps=tuple(gaps),
        authorized_count=len(authorized),
        quote_raw_count=quote_directory.retrieved_count,
        matched_count=len(matched_rows),
        fresh_count=fresh_count,
        missing_count=len(missing_symbols),
        stale_count=stale_count,
        invalid_count=invalid_count + duplicate_count,
        unauthorized_count=unauthorized_count,
        candidate_symbols=candidates,
        candidate_count=len(candidates),
        missing_symbol_samples=tuple(missing_symbols[:missing_sample_limit]),
        reason_counts=tuple(sorted(reason_counts.items())),
    )


def screen_four_board_authorized_daily_close_quotes(
    quote_directory: AshareDirectory,
    authorized_symbols: tuple[str, ...] | list[str],
    authorization_catalog_digest: str,
    *,
    market_input_day: str,
    as_of: datetime,
    max_candidates: int = 128,
    missing_sample_limit: int = 32,
) -> DailyCloseQuoteScreen:
    """Screen postclose spot turnover for one caller-qualified complete day.

    The caller supplies the calendar-qualified latest complete day and the
    actual aware as_of clock; this pure helper cannot prove calendar, Source,
    DATA, or rights facts and grants no READY, execution, or daily-bar
    entitlement.  The directory must be an actual acquisition at or after
    market_input_day 15:35 China and no later than as_of, and every admitted
    row's actual source_as_of must fall on that market day in China at or
    before that observation cutoff.  Earlier trades inside the same day stay
    eligible: this is date-qualified turnover screening, not a fresh
    execution quote, so no 300-second gate and no OUTSIDE_SESSION verdict
    applies, and no OHLC, fill, or input entitlement follows from spot.
    """
    market_day_start = _market_input_day_start(market_input_day)
    screen = _screen_four_board_authorized_quotes_common(
        quote_directory,
        authorized_symbols,
        authorization_catalog_digest,
        as_of=as_of,
        max_candidates=max_candidates,
        missing_sample_limit=missing_sample_limit,
        market_day_start=market_day_start,
    )
    # knowledge_cutoff records the actual acquisition timestamp that bounded
    # every admitted row; it is not a calendar, Source, or data entitlement.
    return DailyCloseQuoteScreen(
        market_input_day=market_input_day,
        knowledge_cutoff=quote_directory.observed_at,
        screen=screen,
    )


__all__ = [
    "BJ_BOARD_FILTER",
    "BJ_FIELDS",
    "BJ_PARTITION_ID",
    "BJ_SOURCE_IDENTITY",
    "BJ_SPOT_PROVIDER_ID",
    "BJ_SPOT_SCHEMA",
    "FOUR_BOARD_SCREEN_SCHEMA",
    "FOUR_BOARD_SPOT_MARKET",
    "FOUR_BOARD_SPOT_PROVIDER_ID",
    "FOUR_BOARD_SPOT_SCHEMA",
    "DailyCloseQuoteScreen",
    "EastmoneyBeijingSpotQuoteProvider",
    "FourBoardAuthorizedQuoteScreen",
    "FourBoardSpotQuoteProvider",
    "screen_four_board_authorized_daily_close_quotes",
    "screen_four_board_authorized_quotes",
]
