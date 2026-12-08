"""Anonymous Eastmoney BSE current-directory acquisition.

This module implements the fixed, non-authoritative public directory contract
specified for AQN-M1-FREE-BSE-DIRECTORY-049B.  It performs no network activity
during construction and returns a complete snapshot only after both the current
BSE membership list and every member's explicit listing-date metadata validate.
The page callback receives (page, page_size, timeout); response byte limits
are enforced separately by this provider for callbacks and default transport.
"""

from __future__ import annotations

import hashlib
import json
import math
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Optional
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request

from aq_next.data.market_transport import market_opener as build_opener
from zoneinfo import ZoneInfo

from aq_next.data.eastmoney_catalog import CatalogRow, DirectoryPartition, MAX_SYMBOLS


PROVIDER_ID = "EASTMONEY_BSE_CURRENT_DIRECTORY"
SOURCE_IDENTITY = "EASTMONEY_BSE_CURRENT_DIRECTORY/1"

LIST_ENDPOINT = "https://push2.eastmoney.com/api/qt/clist/get"
META_ENDPOINT = "https://push2.eastmoney.com/api/qt/stock/get"
BSE_SELECTOR = "m:0+t:81+s:2048"
LIST_FIELDS = "f12,f13,f14"
META_FIELDS = "f57,f58,f189"

BSE_BOARD = "BSE_MAIN"
SYMBOL_SUFFIX = ".BJ"
INSTRUMENT_PREFIX = "CN.BJ."
PRODUCT_STATUS = "L"

USER_AGENT = "AstraQuant-Next/EASTMONEY_BSE_CURRENT_DIRECTORY/1"

QUERY_IDENTITY = (
    "eastmoney-bse-current-directory/v1"
    "|list=https://push2.eastmoney.com/api/qt/clist/get"
    "?po=1&np=1&fltt=2&invt=2&fid=f12&fs=m:0+t:81+s:2048"
    "&fields=f12,f13,f14&pn=<1-based-page>&pz=<bounded-page-size>"
    "|metadata=https://push2.eastmoney.com/api/qt/stock/get"
    "?fltt=2&invt=2&secid=0.<code>&fields=f57,f58,f189"
)

COVERAGE_BASIS = (
    "Current BSE membership from the fixed Eastmoney clist selector "
    "m:0+t:81+s:2048 plus an explicit per-stock f189 listing date for every "
    "returned member. Coverage is limited to the members returned by that "
    "current public list and their metadata at acquisition time; it is not a "
    "historical point-in-time archive, provider-finality statement, or "
    "authority/eligibility claim."
)


class EastmoneyBseDirectoryError(Exception):
    """Stable, payload-free error for the BSE directory contract."""

    def __init__(self, code: str) -> None:
        if not isinstance(code, str) or not code:
            code = "internal_error"
        self.code = code
        super().__init__(f"eastmoney_bse_directory_error:{code}")


@dataclass(frozen=True)
class BseResponseCapture:
    """Exact raw response bytes and acquisition timing for one request."""

    kind: str
    key: str
    raw_bytes: bytes
    sha256: str
    observed_at_start: str
    observed_at_end: str


@dataclass(frozen=True)
class BseDirectorySnapshot:
    """Complete current-directory result with a labelled normalized digest."""

    rows: tuple[CatalogRow, ...]
    partition: DirectoryPartition
    captures: tuple[BseResponseCapture, ...]
    observed_at_start: str
    observed_at_end: str
    digest: str


class _NoRedirectHandler(HTTPRedirectHandler):
    """Refuse every redirect instead of following it."""

    def redirect_request(
        self,
        req: Any,
        fp: Any,
        code: Any,
        msg: Any,
        headers: Any,
        newurl: str,
    ) -> None:
        return None


def _callback_identity(callback: Optional[Callable[..., Any]]) -> tuple:
    """Return a non-callable, stable identity descriptor for a callback."""
    if callback is None:
        return ("none",)
    module = getattr(callback, "__module__", None)
    qualname = getattr(callback, "__qualname__", None)
    if module is None or qualname is None:
        callback_type = type(callback)
        module = getattr(callback_type, "__module__", None)
        qualname = getattr(callback_type, "__qualname__", None)
    return (id(callback), module, qualname)


def _is_exact_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_six_digit_code(value: Any) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 6
        and value.isascii()
        and all(char in "0123456789" for char in value)
    )


def _iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _canonical_projection(
    rows: tuple[CatalogRow, ...],
    partition: DirectoryPartition,
    captures: tuple[BseResponseCapture, ...],
    observed_at_start: str,
    observed_at_end: str,
) -> bytes:
    """Canonical labelled projection; raw bodies are represented only by hash."""
    payload = {
        "projection": "eastmoney_bse_directory.snapshot/v1",
        "rows": [row.record() for row in rows],
        "partition": partition.record(),
        "captures": [
            {
                "kind": capture.kind,
                "key": capture.key,
                "sha256": capture.sha256,
                "raw_size": len(capture.raw_bytes),
                "observed_at_start": capture.observed_at_start,
                "observed_at_end": capture.observed_at_end,
            }
            for capture in captures
        ],
        "observed_at_start": observed_at_start,
        "observed_at_end": observed_at_end,
    }
    return json.dumps(
        payload,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def _snapshot_digest(
    rows: tuple[CatalogRow, ...],
    partition: DirectoryPartition,
    captures: tuple[BseResponseCapture, ...],
    observed_at_start: str,
    observed_at_end: str,
) -> str:
    projection = _canonical_projection(
        rows,
        partition,
        captures,
        observed_at_start,
        observed_at_end,
    )
    return hashlib.sha256(projection).hexdigest()


class EastmoneyBseDirectoryProvider:
    """Lazy, bounded provider for the fixed public BSE directory contract."""

    def __init__(
        self,
        *,
        page_fetcher: Optional[Callable[[int, int, float], bytes]] = None,
        metadata_fetcher: Optional[Callable[[str, float], bytes]] = None,
        clock: Optional[Callable[[], datetime]] = None,
        monotonic: Optional[Callable[[], float]] = None,
        page_size: int = 100,
        max_pages: int = 10_000,
        max_symbols: Optional[int] = None,
        max_metadata_calls: Optional[int] = None,
        list_read_limit: int = 1 * 1024 * 1024,
        metadata_read_limit: int = 64 * 1024,
        request_timeout: float = 3.0,
        overall_deadline_seconds: float = 120.0,
    ) -> None:
        default_max_symbols = (
            MAX_SYMBOLS
            if _is_exact_int(MAX_SYMBOLS) and MAX_SYMBOLS > 0
            else 10_000
        )
        if max_symbols is None:
            max_symbols = default_max_symbols
        if max_metadata_calls is None:
            max_metadata_calls = default_max_symbols

        self._validate_configuration(
            page_size=page_size,
            max_pages=max_pages,
            max_symbols=max_symbols,
            max_metadata_calls=max_metadata_calls,
            list_read_limit=list_read_limit,
            metadata_read_limit=metadata_read_limit,
            request_timeout=request_timeout,
            overall_deadline_seconds=overall_deadline_seconds,
            default_max_symbols=default_max_symbols,
        )
        self._validate_callback(page_fetcher, "page_fetcher")
        self._validate_callback(metadata_fetcher, "metadata_fetcher")
        self._validate_callback(clock, "clock")
        self._validate_callback(monotonic, "monotonic")

        self._page_fetcher = (
            page_fetcher if page_fetcher is not None else self._default_page_fetcher
        )
        self._metadata_fetcher = (
            metadata_fetcher
            if metadata_fetcher is not None
            else self._default_metadata_fetcher
        )
        self._clock = clock if clock is not None else self._default_clock
        self._monotonic = (
            monotonic if monotonic is not None else self._default_monotonic
        )

        self._page_size = page_size
        self._max_pages = max_pages
        self._max_symbols = max_symbols
        self._max_metadata_calls = max_metadata_calls
        self._list_read_limit = list_read_limit
        self._metadata_read_limit = metadata_read_limit
        self._request_timeout = request_timeout
        self._overall_deadline_seconds = overall_deadline_seconds

        self._last_clock: Optional[datetime] = None
        self._last_monotonic: Optional[float] = None

    @staticmethod
    def _validate_callback(callback: Optional[Callable[..., Any]], name: str) -> None:
        if callback is not None and not callable(callback):
            raise EastmoneyBseDirectoryError("invalid_configuration")

    @staticmethod
    def _validate_positive_int(value: Any) -> bool:
        return _is_exact_int(value) and value > 0

    @classmethod
    def _validate_configuration(
        cls,
        *,
        page_size: int,
        max_pages: int,
        max_symbols: int,
        max_metadata_calls: int,
        list_read_limit: int,
        metadata_read_limit: int,
        request_timeout: float,
        overall_deadline_seconds: float,
        default_max_symbols: int,
    ) -> None:
        if not cls._validate_positive_int(page_size) or page_size > 5000:
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if not cls._validate_positive_int(max_pages):
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if not cls._validate_positive_int(max_symbols):
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if max_symbols > default_max_symbols:
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if not cls._validate_positive_int(max_metadata_calls):
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if max_metadata_calls > default_max_symbols:
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if not cls._validate_positive_int(list_read_limit):
            raise EastmoneyBseDirectoryError("invalid_configuration")
        if not cls._validate_positive_int(metadata_read_limit):
            raise EastmoneyBseDirectoryError("invalid_configuration")
        for value in (request_timeout, overall_deadline_seconds):
            if (
                isinstance(value, bool)
                or not isinstance(value, (int, float))
                or not math.isfinite(float(value))
                or float(value) <= 0.0
            ):
                raise EastmoneyBseDirectoryError("invalid_configuration")

    @staticmethod
    def _default_clock() -> datetime:
        return datetime.now(timezone.utc)

    @staticmethod
    def _default_monotonic() -> float:
        return time.monotonic()

    def _tick_clock(self) -> datetime:
        try:
            value = self._clock()
        except EastmoneyBseDirectoryError:
            raise
        except Exception:
            raise EastmoneyBseDirectoryError("clock_failure")
        if not isinstance(value, datetime):
            raise EastmoneyBseDirectoryError("clock_not_aware")
        try:
            offset = value.utcoffset()
        except Exception:
            raise EastmoneyBseDirectoryError("clock_not_aware")
        if offset is None:
            raise EastmoneyBseDirectoryError("clock_not_aware")
        if self._last_clock is not None and value < self._last_clock:
            raise EastmoneyBseDirectoryError("clock_rollback")
        self._last_clock = value
        return value

    def _tick_monotonic(self) -> float:
        try:
            value = self._monotonic()
        except EastmoneyBseDirectoryError:
            raise
        except Exception:
            raise EastmoneyBseDirectoryError("monotonic_failure")
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
            or float(value) < 0.0
        ):
            raise EastmoneyBseDirectoryError("monotonic_invalid")
        numeric = float(value)
        if self._last_monotonic is not None and numeric < self._last_monotonic:
            raise EastmoneyBseDirectoryError("monotonic_rollback")
        self._last_monotonic = numeric
        return numeric

    def _remaining_timeout(self, deadline: float) -> float:
        current = self._tick_monotonic()
        remaining = deadline - current
        if remaining <= 0.0:
            raise EastmoneyBseDirectoryError("deadline_exceeded")
        return min(float(self._request_timeout), remaining)

    def _check_deadline(self, deadline: float) -> None:
        current = self._tick_monotonic()
        if current > deadline:
            raise EastmoneyBseDirectoryError("deadline_exceeded")

    @staticmethod
    def _open_bytes(url: str, timeout: float, size: int) -> bytes:
        request = Request(
            url,
            headers={
                "User-Agent": USER_AGENT,
                "Accept": "application/json",
            },
            method="GET",
        )
        opener = build_opener(_NoRedirectHandler())
        try:
            with opener.open(request, timeout=timeout) as response:
                status = getattr(response, "status", None)
                if status is not None and status != 200:
                    raise EastmoneyBseDirectoryError("http_status")
                raw = response.read(size + 1)
        except EastmoneyBseDirectoryError:
            raise
        except Exception:
            raise EastmoneyBseDirectoryError("fetch_failed")
        if not isinstance(raw, bytes):
            raise EastmoneyBseDirectoryError("response_type")
        if len(raw) > size:
            raise EastmoneyBseDirectoryError("response_size_limit")
        return raw

    def _default_page_fetcher(self, page: int, size: int, timeout: float) -> bytes:
        params = [
            ("po", "1"),
            ("np", "1"),
            ("fltt", "2"),
            ("invt", "2"),
            ("fid", "f12"),
            ("fs", BSE_SELECTOR),
            ("fields", LIST_FIELDS),
            ("pn", str(page)),
            ("pz", str(size)),
        ]
        url = f"{LIST_ENDPOINT}?{urlencode(params)}"
        return self._open_bytes(url, timeout, self._list_read_limit)

    def _default_metadata_fetcher(self, code: str, timeout: float) -> bytes:
        params = [
            ("fltt", "2"),
            ("invt", "2"),
            ("secid", f"0.{code}"),
            ("fields", META_FIELDS),
        ]
        url = f"{META_ENDPOINT}?{urlencode(params)}"
        return self._open_bytes(url, timeout, self._metadata_read_limit)

    @staticmethod
    def _checked_raw(raw: Any, size_limit: int) -> bytes:
        if not isinstance(raw, bytes):
            raise EastmoneyBseDirectoryError("response_type")
        if len(raw) == 0:
            raise EastmoneyBseDirectoryError("response_empty")
        if len(raw) > size_limit:
            raise EastmoneyBseDirectoryError("response_size_limit")
        return raw

    @classmethod
    def _decode_envelope(cls, raw: Any, size_limit: int) -> dict:
        checked = cls._checked_raw(raw, size_limit)
        try:
            parsed = json.loads(checked.decode("utf-8"))
        except Exception:
            raise EastmoneyBseDirectoryError("invalid_json")
        if not isinstance(parsed, dict):
            raise EastmoneyBseDirectoryError("invalid_envelope")
        if "rc" in parsed:
            rc = parsed["rc"]
            if not _is_exact_int(rc) or rc != 0:
                raise EastmoneyBseDirectoryError("invalid_envelope")
        data = parsed.get("data")
        if not isinstance(data, dict):
            raise EastmoneyBseDirectoryError("invalid_envelope")
        return data

    def _parse_list_page(
        self,
        raw: Any,
        *,
        page_size: int,
        expected_total: Optional[int],
        expected_count: Optional[int],
    ) -> tuple[int, list[tuple[str, str]]]:
        data = self._decode_envelope(raw, self._list_read_limit)
        total = data.get("total")
        if not _is_exact_int(total) or total <= 0:
            raise EastmoneyBseDirectoryError("list_total_invalid")
        if expected_total is not None and total != expected_total:
            raise EastmoneyBseDirectoryError("list_total_changed")

        diff = data.get("diff")
        if isinstance(diff, list):
            source_rows = diff
        elif isinstance(diff, dict):
            source_rows = list(diff.values())
        else:
            raise EastmoneyBseDirectoryError("list_page_invalid")

        actual_expected = (
            expected_count
            if expected_count is not None
            else min(page_size, total)
        )
        if len(source_rows) != actual_expected:
            raise EastmoneyBseDirectoryError("list_page_size")

        parsed: list[tuple[str, str]] = []
        for row in source_rows:
            if not isinstance(row, dict):
                raise EastmoneyBseDirectoryError("list_row_invalid")
            code = row.get("f12")
            market = row.get("f13")
            raw_name = row.get("f14")
            if not _is_six_digit_code(code):
                raise EastmoneyBseDirectoryError("list_row_invalid")
            if not _is_exact_int(market) or market != 0:
                raise EastmoneyBseDirectoryError("list_row_foreign")
            if not isinstance(raw_name, str):
                raise EastmoneyBseDirectoryError("list_row_invalid")
            name = raw_name.strip()
            if not name:
                raise EastmoneyBseDirectoryError("list_row_invalid")
            parsed.append((code, name))
        return total, parsed


    def _parse_metadata(
        self,
        raw: Any,
        *,
        code: str,
        expected_name: str,
        observed_end: datetime,
    ) -> str:
        data = self._decode_envelope(raw, self._metadata_read_limit)
        listed_code = data.get("f57")
        if not isinstance(listed_code, str) or listed_code != code:
            raise EastmoneyBseDirectoryError("metadata_code_mismatch")
        listed_name = data.get("f58")
        if not isinstance(listed_name, str) or not listed_name:
            raise EastmoneyBseDirectoryError("metadata_name_mismatch")
        if listed_name != expected_name:
            raise EastmoneyBseDirectoryError("metadata_name_mismatch")
        if "f189" not in data:
            raise EastmoneyBseDirectoryError("metadata_listing_missing")
        raw_listing = data.get("f189")
        if _is_exact_int(raw_listing):
            listing_text = str(raw_listing)
        elif isinstance(raw_listing, str):
            listing_text = raw_listing
        else:
            raise EastmoneyBseDirectoryError("metadata_listing_invalid")
        if len(listing_text) != 8 or not listing_text.isascii():
            raise EastmoneyBseDirectoryError("metadata_listing_invalid")
        if not all(char in "0123456789" for char in listing_text):
            raise EastmoneyBseDirectoryError("metadata_listing_invalid")
        try:
            parsed_listing = datetime.strptime(listing_text, "%Y%m%d").date()
        except ValueError:
            raise EastmoneyBseDirectoryError("metadata_listing_invalid")
        observed_date = observed_end.astimezone(ZoneInfo("Asia/Shanghai")).date()
        if parsed_listing > observed_date:
            raise EastmoneyBseDirectoryError("metadata_listing_future")
        return parsed_listing.isoformat()

    def binding_snapshot(self) -> tuple:
        """Pure-read fixed contract and callback identity tuple."""
        return (
            ("provider_id", PROVIDER_ID),
            ("source_identity", SOURCE_IDENTITY),
            ("query_identity", QUERY_IDENTITY),
            ("coverage_basis", COVERAGE_BASIS),
            ("list_endpoint", LIST_ENDPOINT),
            ("list_selector", BSE_SELECTOR),
            ("list_fields", LIST_FIELDS),
            ("meta_endpoint", META_ENDPOINT),
            ("meta_fields", META_FIELDS),
            ("user_agent", USER_AGENT),
            ("row_board", BSE_BOARD),
            ("row_symbol_suffix", SYMBOL_SUFFIX),
            ("row_instrument_prefix", INSTRUMENT_PREFIX),
            ("row_product_status", PRODUCT_STATUS),
            ("page_size", self._page_size),
            ("max_pages", self._max_pages),
            ("max_symbols", self._max_symbols),
            ("max_metadata_calls", self._max_metadata_calls),
            ("list_read_limit", self._list_read_limit),
            ("metadata_read_limit", self._metadata_read_limit),
            ("request_timeout", self._request_timeout),
            ("overall_deadline_seconds", self._overall_deadline_seconds),
            ("page_fetcher", _callback_identity(self._page_fetcher)),
            ("metadata_fetcher", _callback_identity(self._metadata_fetcher)),
            ("clock", _callback_identity(self._clock)),
            ("monotonic", _callback_identity(self._monotonic)),
            ("transport", _callback_identity(self._open_bytes)),
            ("provider_class", type(self)),
            ("provider_module", type(self).__module__),
            ("provider_qualname", type(self).__qualname__),
        )

    def _invoke_page_fetcher(
        self,
        page: int,
        timeout: float,
        deadline: float,
    ) -> tuple[bytes, datetime, datetime]:
        started = self._tick_clock()
        try:
            raw = self._page_fetcher(page, self._page_size, timeout)
        except EastmoneyBseDirectoryError:
            raise
        except Exception:
            raise EastmoneyBseDirectoryError("fetch_failed")
        ended = self._tick_clock()
        self._check_deadline(deadline)
        return self._checked_raw(raw, self._list_read_limit), started, ended

    def _invoke_metadata_fetcher(
        self,
        code: str,
        timeout: float,
        deadline: float,
    ) -> tuple[bytes, datetime, datetime]:
        started = self._tick_clock()
        try:
            raw = self._metadata_fetcher(code, timeout)
        except EastmoneyBseDirectoryError:
            raise
        except Exception:
            raise EastmoneyBseDirectoryError("fetch_failed")
        ended = self._tick_clock()
        self._check_deadline(deadline)
        return self._checked_raw(raw, self._metadata_read_limit), started, ended

    def fetch_directory(self) -> BseDirectorySnapshot:
        """Fetch and validate the complete current BSE directory."""
        start_monotonic = self._tick_monotonic()
        deadline = start_monotonic + float(self._overall_deadline_seconds)
        started = self._tick_clock()

        members: list[tuple[str, str]] = []
        seen_codes: set[str] = set()
        page_captures: list[BseResponseCapture] = []
        total: Optional[int] = None
        collected = 0
        page_number = 1

        while total is None or collected < total:
            if page_number > self._max_pages:
                raise EastmoneyBseDirectoryError("page_limit")
            timeout = self._remaining_timeout(deadline)
            expected_count: Optional[int] = None
            if total is not None:
                expected_count = min(self._page_size, total - collected)
            raw, request_started, request_ended = self._invoke_page_fetcher(
                page_number,
                timeout,
                deadline,
            )
            page_total, parsed = self._parse_list_page(
                raw,
                page_size=self._page_size,
                expected_total=total,
                expected_count=expected_count,
            )
            if total is None:
                total = page_total
                if total > self._max_symbols:
                    raise EastmoneyBseDirectoryError("symbol_limit")
                if total > self._max_metadata_calls:
                    raise EastmoneyBseDirectoryError("metadata_limit")
                expected_pages = (
                    total + self._page_size - 1
                ) // self._page_size
                if expected_pages > self._max_pages:
                    raise EastmoneyBseDirectoryError("page_limit")
            elif page_total < collected:
                raise EastmoneyBseDirectoryError("list_total_changed")

            for code, name in parsed:
                if code in seen_codes:
                    raise EastmoneyBseDirectoryError("list_duplicate")
                seen_codes.add(code)
                members.append((code, name))

            collected += len(parsed)
            if collected > total:
                raise EastmoneyBseDirectoryError("list_page_size")
            page_captures.append(
                BseResponseCapture(
                    kind="list_page",
                    key=str(page_number),
                    raw_bytes=raw,
                    sha256=hashlib.sha256(raw).hexdigest(),
                    observed_at_start=_iso_z(request_started),
                    observed_at_end=_iso_z(request_ended),
                )
            )
            page_number += 1

        if total is None or collected != total:
            raise EastmoneyBseDirectoryError("list_incomplete")
        if len(members) > self._max_metadata_calls:
            raise EastmoneyBseDirectoryError("metadata_limit")

        rows: list[CatalogRow] = []
        metadata_captures: list[BseResponseCapture] = []
        for code, name in sorted(members, key=lambda item: item[0]):
            timeout = self._remaining_timeout(deadline)
            raw, request_started, request_ended = self._invoke_metadata_fetcher(
                code,
                timeout,
                deadline,
            )
            listing_date = self._parse_metadata(
                raw,
                code=code,
                expected_name=name,
                observed_end=request_ended,
            )
            metadata_captures.append(
                BseResponseCapture(
                    kind="metadata",
                    key=code,
                    raw_bytes=raw,
                    sha256=hashlib.sha256(raw).hexdigest(),
                    observed_at_start=_iso_z(request_started),
                    observed_at_end=_iso_z(request_ended),
                )
            )
            rows.append(
                CatalogRow(
                    code=code,
                    symbol=f"{code}{SYMBOL_SUFFIX}",
                    instrument_id=f"{INSTRUMENT_PREFIX}{code}",
                    name=name,
                    board=BSE_BOARD,
                    last_price=None,
                    turnover=None,
                    source_as_of=None,
                    listing_date=listing_date,
                    product_status=PRODUCT_STATUS,
                )
            )

        rows_tuple = tuple(sorted(rows, key=lambda row: row.symbol))
        if len({row.symbol for row in rows_tuple}) != len(rows_tuple):
            raise EastmoneyBseDirectoryError("list_duplicate")

        self._check_deadline(deadline)
        completed = self._tick_clock()
        observed_at_start = _iso_z(started)
        observed_at_end = _iso_z(completed)
        partition = DirectoryPartition(
            partition_id="BSE_A",
            provider_id=PROVIDER_ID,
            domain="CURRENT_LISTED_SECURITIES",
            query_identity=QUERY_IDENTITY,
            observed_at=observed_at_end,
            reported_total=len(rows_tuple),
            retrieved_count=len(rows_tuple),
            eligible_count=len(rows_tuple),
            excluded_count=0,
            exclusion_reasons=(),
            coverage_basis=COVERAGE_BASIS,
        )
        captures = tuple(page_captures) + tuple(metadata_captures)
        digest = _snapshot_digest(
            rows_tuple,
            partition,
            captures,
            observed_at_start,
            observed_at_end,
        )
        self._check_deadline(deadline)
        return BseDirectorySnapshot(
            rows=rows_tuple,
            partition=partition,
            captures=captures,
            observed_at_start=observed_at_start,
            observed_at_end=observed_at_end,
            digest=digest,
        )


__all__ = [
    "PROVIDER_ID",
    "SOURCE_IDENTITY",
    "QUERY_IDENTITY",
    "COVERAGE_BASIS",
    "LIST_ENDPOINT",
    "META_ENDPOINT",
    "BSE_SELECTOR",
    "LIST_FIELDS",
    "META_FIELDS",
    "BseResponseCapture",
    "BseDirectorySnapshot",
    "EastmoneyBseDirectoryError",
    "EastmoneyBseDirectoryProvider",
]
