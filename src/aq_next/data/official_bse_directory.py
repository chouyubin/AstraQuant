"""Bounded current-company directory from the Beijing Stock Exchange website.

This is a current public-list observation, not SOURCE/NEWS qualification. The
official ``fxssrq`` label and its Select Tier transfer footnote are retained;
the date is never silently replaced by incorporation or another listing date.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timezone
import hashlib
import json
import math
import re
import time
from typing import Any, Callable
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request

from aq_next.data.market_transport import market_opener as build_opener
from zoneinfo import ZoneInfo

from aq_next.data.eastmoney_catalog import CatalogRow, DirectoryPartition, MAX_SYMBOLS


PROVIDER_ID = "OFFICIAL_BSE_CURRENT_DIRECTORY"
SOURCE_IDENTITY = "OFFICIAL_BSE_CURRENT_DIRECTORY/1"
LIST_ENDPOINT = "https://www.bse.cn/nqxxController/nqxxCnzq.do"
USER_AGENT = "AstraQuant-PersonalResearch/1.0"
LISTING_DATE_NOTE = (
    '官方字段 fxssrq 为“上市日期*”；'
    '*精选层挂牌公司平移为本所上市公司的，本列表显示的上市日期为其在精选层挂牌日期。'
)
QUERY_IDENTITY = (
    "official-bse-current-directory/v1|POST=" + LIST_ENDPOINT
    + "|page=<0-based-page>&typejb=T&xxfcbj[]=2&xxzqdm=&sortfield=xxzqdm&sorttype=asc"
    "|fields=xxzqdm,xxzqjc,fxssrq,xxzqjb,xxfcbj"
)
COVERAGE_BASIS = (
    "Current listed-company directory from the official BSE website; all pages "
    "must reconcile to the observed pagination totals with unique securities. "
    "Acquisition time is a local observation, not an effective-date or finality "
    "receipt. No historical point-in-time, model-use or execution authority is "
    "claimed. " + LISTING_DATE_NOTE
)
COMPOSITE_SOURCE_CLAIM = (
    "Shanghai/Shenzhen came from the original official directory; Beijing came "
    "from the official BSE current-company list. " + LISTING_DATE_NOTE
)


class OfficialBseDirectoryError(Exception):
    """Stable payload-free failure; never return a partial directory."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(f"official_bse_directory_error:{code}")


@dataclass(frozen=True)
class OfficialBseResponseCapture:
    page_number: int
    raw_bytes: bytes
    sha256: str
    observed_at_start: str
    observed_at_end: str


@dataclass(frozen=True)
class OfficialBseDirectorySnapshot:
    rows: tuple[CatalogRow, ...]
    partition: DirectoryPartition
    captures: tuple[OfficialBseResponseCapture, ...]
    observed_at_start: str
    observed_at_end: str
    digest: str


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _callback_identity(callback: Callable) -> tuple:
    # Bound method objects are transient; bind both the instance and function.
    return (id(getattr(callback, "__self__", None)),
            id(getattr(callback, "__func__", callback)))


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate field")
        result[key] = value
    return result


def _reject_constant(_value: str) -> None:
    raise ValueError("nonfinite number")


def _snapshot_digest(rows, partition, captures, start, end) -> str:
    raw = json.dumps({
        "projection": "official_bse_directory.snapshot/v1",
        "provider_id": PROVIDER_ID, "source_identity": SOURCE_IDENTITY,
        "rows": [row.record() for row in rows], "partition": partition.record(),
        "captures": [{
            "page_number": item.page_number, "sha256": item.sha256,
            "raw_size": len(item.raw_bytes),
            "observed_at_start": item.observed_at_start,
            "observed_at_end": item.observed_at_end,
        } for item in captures],
        "observed_at_start": start, "observed_at_end": end,
    }, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(raw).hexdigest()


class OfficialBseDirectoryProvider:
    """Lazy fixed POST owner; each page is fetched once, without redirects/retry.

    The injected page callback receives (zero-based page, remaining timeout).
    Production uses bounded stdlib HTTP reads. All pages share a monotonic
    deadline; callbacks must respect their supplied I/O timeout as well.
    """

    def __init__(
        self, *, page_fetcher: Callable[[int, float], bytes] | None = None,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
        max_pages: int = 500, max_symbols: int = MAX_SYMBOLS,
        read_limit: int = 1024 * 1024, total_read_limit: int = 8 * 1024 * 1024,
        request_timeout: float = 8.0, overall_deadline_seconds: float = 120.0,
    ) -> None:
        for value, upper in ((max_pages, 500), (max_symbols, MAX_SYMBOLS),
                             (read_limit, 1024 * 1024),
                             (total_read_limit, 8 * 1024 * 1024)):
            if type(value) is not int or not 1 <= value <= upper:
                raise OfficialBseDirectoryError("configuration_invalid")
        for value, upper in ((request_timeout, 8.0), (overall_deadline_seconds, 120.0)):
            if type(value) not in (int, float) or not math.isfinite(value) or not 0 < value <= upper:
                raise OfficialBseDirectoryError("configuration_invalid")
        for callback in (page_fetcher, clock, monotonic):
            if callback is not None and not callable(callback):
                raise OfficialBseDirectoryError("configuration_invalid")
        self._page_fetcher = page_fetcher if page_fetcher is not None else self._default_page_fetcher
        self._clock = clock if clock is not None else lambda: datetime.now(timezone.utc)
        self._monotonic = monotonic if monotonic is not None else time.monotonic
        self._max_pages, self._max_symbols = max_pages, max_symbols
        self._read_limit, self._total_read_limit = read_limit, total_read_limit
        self._request_timeout = float(request_timeout)
        self._overall_deadline_seconds = float(overall_deadline_seconds)

    def binding_snapshot(self) -> tuple:
        return (
            PROVIDER_ID, SOURCE_IDENTITY, LIST_ENDPOINT, QUERY_IDENTITY,
            COVERAGE_BASIS, USER_AGENT, self._max_pages, self._max_symbols,
            self._read_limit, self._total_read_limit, self._request_timeout,
            self._overall_deadline_seconds,
            *(_callback_identity(callback) for callback in (
                self._page_fetcher, self._clock, self._monotonic,
                self._open_bytes, self.fetch_directory,
            )),
        )

    def _now(self) -> datetime:
        value = self._clock()
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise OfficialBseDirectoryError("clock_invalid")
        return value.astimezone(timezone.utc)

    def _tick(self) -> float:
        value = self._monotonic()
        if type(value) not in (int, float) or not math.isfinite(value):
            raise OfficialBseDirectoryError("clock_invalid")
        return value

    def _remaining(self, deadline: float) -> float:
        remaining = deadline - self._tick()
        if remaining <= 0 or remaining > self._overall_deadline_seconds:
            raise OfficialBseDirectoryError("deadline_exceeded")
        return min(self._request_timeout, remaining)

    def _default_page_fetcher(self, page: int, timeout: float) -> bytes:
        body = urlencode({
            "page": str(page), "typejb": "T", "xxfcbj[]": "2", "xxzqdm": "",
            "sortfield": "xxzqdm", "sorttype": "asc",
        }).encode("ascii")
        return self._open_bytes(body, timeout)

    def _open_bytes(self, body: bytes, timeout: float) -> bytes:
        request = Request(LIST_ENDPOINT, data=body, method="POST", headers={
            "User-Agent": USER_AGENT,
            "Content-Type": "application/x-www-form-urlencoded; charset=UTF-8",
            "Accept": "application/json,text/html",
            "Accept-Encoding": "identity",
        })
        deadline = self._tick() + timeout
        try:
            with build_opener(_NoRedirectHandler()).open(request, timeout=timeout) as response:
                if response.status != 200 or response.geturl() != LIST_ENDPOINT:
                    raise OfficialBseDirectoryError("http_response_invalid")
                length = response.headers.get("Content-Length")
                if length is not None:
                    if not re.fullmatch(r"[0-9]{1,12}", length):
                        raise OfficialBseDirectoryError("http_response_invalid")
                    if int(length) > self._read_limit:
                        raise OfficialBseDirectoryError("response_size_limit")
                chunks: list[bytes] = []
                size = 0
                while True:
                    remaining = self._remaining(deadline)
                    socket = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
                    if socket is not None:
                        socket.settimeout(remaining)
                    # read1 returns after one underlying read, allowing the total
                    # deadline to be checked even when the source trickles bytes.
                    chunk = response.read1(min(64 * 1024, self._read_limit - size + 1))
                    self._remaining(deadline)
                    if not chunk:
                        break
                    chunks.append(chunk)
                    size += len(chunk)
                    if size > self._read_limit:
                        raise OfficialBseDirectoryError("response_size_limit")
                if length is not None and size != int(length):
                    raise OfficialBseDirectoryError("response_incomplete")
                return b"".join(chunks)
        except OfficialBseDirectoryError:
            raise
        except Exception:
            raise OfficialBseDirectoryError("fetch_failed") from None

    def _parse_page(self, raw: bytes, page: int) -> dict[str, Any]:
        try:
            text = raw.decode("utf-8").strip()
            # Exact wrapper observed from the official POST, never evaluated.
            if not text.startswith("null(") or not text.endswith(")"):
                raise ValueError("wrapper")
            value = json.loads(text[5:-1], object_pairs_hook=_unique_object,
                               parse_constant=_reject_constant)
        except (UnicodeError, ValueError, RecursionError):
            raise OfficialBseDirectoryError("response_invalid") from None
        if type(value) is not list or len(value) != 1 or type(value[0]) is not dict:
            raise OfficialBseDirectoryError("response_invalid")
        result = value[0]
        for key in ("number", "numberOfElements", "size", "totalElements", "totalPages"):
            if type(result.get(key)) is not int:
                raise OfficialBseDirectoryError("pagination_invalid")
        total, pages, size = result["totalElements"], result["totalPages"], result["size"]
        if not 0 < total <= self._max_symbols or not 0 < pages <= self._max_pages:
            raise OfficialBseDirectoryError("pagination_limit")
        rows = result.get("content")
        if (
            not 0 < size <= self._max_symbols or pages != (total + size - 1) // size
            or result["number"] != page or not 0 <= page < pages
            or type(rows) is not list or len(rows) != min(size, total - page * size)
            or result["numberOfElements"] != len(rows)
            or result.get("firstPage") is not (page == 0)
            or result.get("lastPage") is not (page == pages - 1)
        ):
            raise OfficialBseDirectoryError("pagination_invalid")
        return result

    @staticmethod
    def _row(value: Any, observed_day: date) -> CatalogRow:
        if type(value) is not dict:
            raise OfficialBseDirectoryError("row_invalid")
        code, name, listed = value.get("xxzqdm"), value.get("xxzqjc"), value.get("fxssrq")
        if (
            type(code) is not str or re.fullmatch(r"[0-9]{6}", code) is None
            or type(name) is not str or not name.strip() or len(name) > 80
            or value.get("xxzqjb") != "T" or value.get("xxfcbj") != "2"
        ):
            raise OfficialBseDirectoryError("row_invalid")
        try:
            name.encode("utf-8")
        except UnicodeError:
            raise OfficialBseDirectoryError("row_invalid") from None
        if type(listed) is not str or re.fullmatch(r"[0-9]{8}", listed) is None:
            raise OfficialBseDirectoryError("listing_date_invalid")
        try:
            listing_day = datetime.strptime(listed, "%Y%m%d").date()
        except ValueError:
            raise OfficialBseDirectoryError("listing_date_invalid") from None
        if listing_day > observed_day:
            raise OfficialBseDirectoryError("listing_date_invalid")
        return CatalogRow(
            code=code, symbol=f"{code}.BJ", instrument_id=f"CN.BJ.{code}",
            name=name.strip(), board="BSE_MAIN", last_price=None, turnover=None,
            source_as_of=None, listing_date=listing_day.isoformat(), product_status="L",
        )

    def fetch_directory(self) -> OfficialBseDirectorySnapshot:
        deadline = self._tick() + self._overall_deadline_seconds
        start = previous_end = self._now()
        rows: list[CatalogRow] = []
        captures: list[OfficialBseResponseCapture] = []
        total_bytes, page, pages = 0, 0, 1
        pagination = None
        while page < pages:
            timeout = self._remaining(deadline)
            before = self._now()
            if before < previous_end:
                raise OfficialBseDirectoryError("clock_rollback")
            try:
                raw = self._page_fetcher(page, timeout)
            except OfficialBseDirectoryError:
                raise
            except Exception:
                raise OfficialBseDirectoryError("fetch_failed") from None
            self._remaining(deadline)
            after = self._now()
            if after < before:
                raise OfficialBseDirectoryError("clock_rollback")
            if type(raw) is not bytes or not raw:
                raise OfficialBseDirectoryError("response_invalid")
            total_bytes += len(raw)
            if len(raw) > self._read_limit or total_bytes > self._total_read_limit:
                raise OfficialBseDirectoryError("response_size_limit")
            parsed = self._parse_page(raw, page)
            current = (parsed["totalElements"], parsed["totalPages"], parsed["size"])
            if pagination is not None and current != pagination:
                raise OfficialBseDirectoryError("pagination_changed")
            pagination = current
            pages = current[1]
            for value in parsed["content"]:
                row = self._row(value, before.astimezone(ZoneInfo("Asia/Shanghai")).date())
                if rows and row.code <= rows[-1].code:
                    raise OfficialBseDirectoryError("duplicate_or_unordered_member")
                rows.append(row)
            captures.append(OfficialBseResponseCapture(
                page, raw, hashlib.sha256(raw).hexdigest(),
                before.isoformat().replace("+00:00", "Z"),
                after.isoformat().replace("+00:00", "Z"),
            ))
            previous_end = after
            page += 1
            self._remaining(deadline)
        if pagination is None or len(rows) != pagination[0]:
            raise OfficialBseDirectoryError("directory_incomplete")
        end = self._now()
        if end < previous_end:
            raise OfficialBseDirectoryError("clock_rollback")
        start_text, end_text = (value.isoformat().replace("+00:00", "Z") for value in (start, end))
        partition = DirectoryPartition(
            partition_id="BSE_A", provider_id=PROVIDER_ID,
            domain="CURRENT_LISTED_SECURITIES", query_identity=QUERY_IDENTITY,
            observed_at=end_text, reported_total=len(rows), retrieved_count=len(rows),
            eligible_count=len(rows), excluded_count=0, exclusion_reasons=(),
            coverage_basis=COVERAGE_BASIS,
        )
        digest = _snapshot_digest(rows, partition, captures, start_text, end_text)
        self._remaining(deadline)
        return OfficialBseDirectorySnapshot(
            tuple(rows), partition, tuple(captures), start_text, end_text, digest,
        )
