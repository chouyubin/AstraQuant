"""Bounded official-exchange directory for cash A-share membership only.

The Shanghai partitions use the exchange's paginated commonQuery endpoint; the
Shenzhen partition uses the exchange's published A-share XLSX. The entire
three-part batch runs in one killable worker in production. This module never
turns directory facts into quotes, trading readiness, or fill evidence.
"""

from __future__ import annotations

# ``importlib.reload`` reuses this module dictionary.  Fence the current load
# before any fallible provider imports, and retain the condition/counts so
# operations entered through old class references drain before the epoch moves.
if "_MODULE_LIFECYCLE_CONDITION" not in globals():
    import threading as _module_lifecycle_threading

    _MODULE_LIFECYCLE_THREADING = _module_lifecycle_threading
    _MODULE_LIFECYCLE_CONDITION = _module_lifecycle_threading.Condition(
        _module_lifecycle_threading.RLock(),
    )
    _MODULE_LIFECYCLE_ACTIVE_BY_THREAD: dict[int, int] = {}
    _MODULE_LIFECYCLE_ACTIVE_COUNT = 0
    _MODULE_LIFECYCLE_RELOAD_PENDING = False
    _MODULE_LIFECYCLE_READY = False
    _MODULE_LIFECYCLE_TOKEN = object()

with _MODULE_LIFECYCLE_CONDITION:
    _lifecycle_thread_id = _MODULE_LIFECYCLE_THREADING.get_ident()
    if _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(_lifecycle_thread_id, 0):
        raise RuntimeError("DIRECTORY_OWNER_RELOAD_DURING_ACTIVE_SCOPE")
    _MODULE_LIFECYCLE_RELOAD_PENDING = True
    _MODULE_LIFECYCLE_CONDITION.notify_all()
    while _MODULE_LIFECYCLE_ACTIVE_COUNT:
        _MODULE_LIFECYCLE_CONDITION.wait()
    _MODULE_LIFECYCLE_TOKEN = object()
    _MODULE_LIFECYCLE_READY = False
    _MODULE_LIFECYCLE_RELOAD_PENDING = False
    _MODULE_LIFECYCLE_CONDITION.notify_all()

from contextlib import contextmanager
from datetime import date, datetime, timezone
from functools import wraps
from io import BytesIO
import hashlib
import json
import math
import re
import secrets
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request

from aq_next.data.market_transport import open_market_url as urlopen
import zipfile
from zoneinfo import ZoneInfo

from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
    MARKET,
    MAX_SYMBOLS,
    SCHEMA,
)


PROVIDER_ID = "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY"
SOURCE_IDENTITY = "OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1"
SH_ENDPOINT = "https://query.sse.com.cn/sseQuery/commonQuery.do"
SZ_ENDPOINT = "https://www.szse.cn/api/report/ShowReport"
SH_SQL_ID = "COMMON_SSE_CP_GPJCTPZ_GPLB_GP_L"
SH_PAGE_SIZE = 2_000
MAX_PAGE_SIZE = 2_000
MAX_PAGES = 100
MAX_JSON_BYTES = 4 * 1024 * 1024
MAX_XLSX_BYTES = 4 * 1024 * 1024
MAX_XLSX_EXPANDED_BYTES = 32 * 1024 * 1024
MAX_XLSX_ENTRIES = 256
MAX_WORKER_RESULT_BYTES = 8 * 1024 * 1024
PAGE_TIMEOUT_SECONDS = 4.0
# The Shenzhen workbook is one ~545 KiB XLSX download whose own timeout=
# argument does not bound it: the TLS handshake and the per-read timers
# reset.  Measured on this machine (2026-11-20): a complete download of
# 545178 bytes took 40.1 s / 41.5 s / 52.7 s wall clock, a call passed
# timeout=4.0 still ran 41.5 s before returning success, and one failing
# attempt raised DIRECTORY_SOURCE_UNAVAILABLE after 27.9 s.  The Shanghai
# pages that precede it succeed in ~1.6 s per page, so one SZSE attempt
# costs tens of seconds, not the 4 s page timeout.  Two attempts (one
# retry) cover a transient TLS stall.
SZ_XLSX_TIMEOUT_SECONDS = 55.0
SZ_XLSX_ATTEMPTS = 2
# One SSE round (~3 s for both Shanghai partitions) plus two SZSE attempts
# of ~55 s must fit: 3 + 2 * 55 = 113 s, so 150 s leaves ~37 s of margin
# for slow handshakes and the local worker round trip.  This is only the
# default; every constructor argument keeps working unchanged.
FETCH_DEADLINE_SECONDS = 150.0
WORKER_SCHEMA = "AQN-OFFICIAL-SH-SZ-A-DIRECTORY-WORKER/1"
PARTITION_IDS = ("SZ_A", "SH_MAIN_A", "SH_STAR_A")
COVERAGE_NOTE = "当前仅含沪深三分区，不含北交所；不得视为四板全市场目录。"
CROSS_SOURCE_RECONCILIATION = "UNKNOWN"
_DIGEST_RE = re.compile(r"[0-9a-f]{64}")
_ASCII_CODE_RE = re.compile(r"[0-9]{6}")
_BASE_ROW_FIELDS = {
    "code", "symbol", "instrument_id", "name", "board", "last_price",
    "turnover", "source_as_of", "listing_date",
}
_OPTIONAL_ROW_FIELDS = {"product_status"}
_TRANSPORT_BYTE_COUNTS: dict[str, int] = {}


class OfficialDirectoryError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


@contextmanager
def _directory_module_lifecycle_scope(owner: object | None = None):
    """Keep this exact module load alive across one provider operation or pin."""
    global _MODULE_LIFECYCLE_ACTIVE_COUNT
    thread_id = _MODULE_LIFECYCLE_THREADING.get_ident()
    condition = _MODULE_LIFECYCLE_CONDITION
    with condition:
        depth = _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(thread_id, 0)
        if depth == 0 and _MODULE_LIFECYCLE_RELOAD_PENDING:
            raise OfficialDirectoryError("DIRECTORY_OWNER_MODULE_RELOADING")
        if depth == 0 and not _MODULE_LIFECYCLE_READY:
            raise OfficialDirectoryError("DIRECTORY_OWNER_MODULE_UNAVAILABLE")
        if owner is not None:
            if getattr(type(owner), "_config6_lifecycle_token", None) is not _MODULE_LIFECYCLE_TOKEN:
                raise OfficialDirectoryError("DIRECTORY_OWNER_MODULE_STALE")
            owner_token = getattr(owner, "_config6_lifecycle_token", None)
            if owner_token is not None and owner_token is not _MODULE_LIFECYCLE_TOKEN:
                raise OfficialDirectoryError("DIRECTORY_OWNER_MODULE_STALE")
        _MODULE_LIFECYCLE_ACTIVE_BY_THREAD[thread_id] = depth + 1
        _MODULE_LIFECYCLE_ACTIVE_COUNT += 1
        token = _MODULE_LIFECYCLE_TOKEN
    try:
        yield token
    finally:
        with condition:
            remaining = _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(thread_id, 0) - 1
            if remaining:
                _MODULE_LIFECYCLE_ACTIVE_BY_THREAD[thread_id] = remaining
            else:
                _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.pop(thread_id, None)
            _MODULE_LIFECYCLE_ACTIVE_COUNT -= 1
            condition.notify_all()


def _directory_lifecycle_method(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        with _directory_module_lifecycle_scope(self):
            return method(self, *args, **kwargs)
    return wrapped


def _directory_lifecycle_context(method):
    @wraps(method)
    @contextmanager
    def wrapped(self, *args, **kwargs):
        with _directory_module_lifecycle_scope(self):
            with method(self, *args, **kwargs) as value:
                yield value
    return wrapped


PageFetcher = Callable[[str, int, int, float], Mapping[str, Any]]
XlsxFetcher = Callable[[float], bytes]
WorkerProcessRunner = Callable[[list[str], float, dict[str, str]], int]


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise OfficialDirectoryError("DIRECTORY_RECORD_INVALID") from exc


def _utc_iso(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise OfficialDirectoryError("DIRECTORY_CLOCK_INVALID")
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _parse_source_date(value: Any) -> str | None:
    if isinstance(value, datetime):
        parsed = value.date()
    elif isinstance(value, date):
        parsed = value
    elif type(value) is str:
        text = value.strip()
        parsed = None
        for fmt in ("%Y-%m-%d", "%Y/%m/%d", "%Y%m%d", "%Y-%m-%d %H:%M:%S"):
            try:
                parsed = datetime.strptime(text, fmt).date()
                break
            except ValueError:
                pass
        if parsed is None:
            return None
    else:
        return None
    return parsed.isoformat()


def _source_int(value: Any, code: str) -> int:
    if type(value) is int and value >= 0:
        return value
    if type(value) is str and re.fullmatch(r"[0-9]{1,8}", value):
        return int(value)
    raise OfficialDirectoryError(code)


def _sse_params(stock_type: str, page: int, page_size: int) -> dict[str, str]:
    return {
        "STOCK_TYPE": stock_type,
        "REG_PROVINCE": "",
        "CSRC_CODE": "",
        "STOCK_CODE": "",
        "sqlId": SH_SQL_ID,
        "COMPANY_STATUS": "2,4,5,7,8",
        "type": "inParams",
        "isPagination": "true",
        "pageHelp.cacheSize": "1",
        "pageHelp.beginPage": str(page),
        "pageHelp.pageSize": str(page_size),
        "pageHelp.pageNo": str(page),
        "pageHelp.endPage": str(page),
    }


def _fetch_sse_page(stock_type: str, page: int, page_size: int, timeout: float) -> Mapping[str, Any]:
    request = Request(
        SH_ENDPOINT + "?" + urlencode(_sse_params(stock_type, page, page_size)),
        headers={
            "Accept": "application/json, text/plain, */*",
            "Host": "query.sse.com.cn",
            "Pragma": "no-cache",
            "Referer": "https://www.sse.com.cn/assortment/stock/list/share/",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        },
        method="GET",
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read(MAX_JSON_BYTES + 1)
    except (HTTPError, URLError, TimeoutError, OSError) as exc:
        raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SSE") from exc
    if len(raw) > MAX_JSON_BYTES:
        raise OfficialDirectoryError("DIRECTORY_RESPONSE_SIZE_INVALID", "SSE")
    partition_id = "SH_MAIN_A" if stock_type == "1" else "SH_STAR_A"
    _TRANSPORT_BYTE_COUNTS[partition_id] = (
        _TRANSPORT_BYTE_COUNTS.get(partition_id, 0) + len(raw)
    )
    try:
        result = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise OfficialDirectoryError("DIRECTORY_RESPONSE_INVALID", "SSE") from exc
    if type(result) is not dict:
        raise OfficialDirectoryError("DIRECTORY_RESPONSE_INVALID", "SSE")
    return result


def _fetch_sz_xlsx(timeout: float) -> bytes:
    params = {
        "SHOWTYPE": "xlsx",
        "CATALOGID": "1110",
        "TABKEY": "tab1",
        "random": "0.6935816432433362",
    }
    request = Request(
        SZ_ENDPOINT + "?" + urlencode(params),
        headers={
            "Accept": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet,*/*",
            "Referer": "https://www.szse.cn/market/product/stock/list/index.html",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36",
        },
        method="GET",
    )
    try:
        with urlopen(request, timeout=timeout) as response:
            raw = response.read(MAX_XLSX_BYTES + 1)
    except (HTTPError, URLError, TimeoutError, OSError) as exc:
        raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SZSE") from exc
    if len(raw) > MAX_XLSX_BYTES:
        raise OfficialDirectoryError("DIRECTORY_XLSX_SIZE_INVALID")
    _TRANSPORT_BYTE_COUNTS["SZ_A"] = len(raw)
    return raw


# Snapshot of the pristine network fetcher, taken before any test or
# embedder can substitute one.  An identity mismatch against this snapshot
# means "this path was injected" and keeps the original page-timeout
# contract instead of the measured SZSE budget.
_PRISTINE_SZ_XLSX_FETCHER = _fetch_sz_xlsx


def _records_from_xlsx(raw: bytes) -> list[dict[str, Any]]:
    if type(raw) is not bytes or not raw or len(raw) > MAX_XLSX_BYTES:
        raise OfficialDirectoryError("DIRECTORY_XLSX_SIZE_INVALID")
    try:
        with zipfile.ZipFile(BytesIO(raw)) as workbook:
            infos = workbook.infolist()
            if len(infos) > MAX_XLSX_ENTRIES or sum(item.file_size for item in infos) > MAX_XLSX_EXPANDED_BYTES:
                raise OfficialDirectoryError("DIRECTORY_XLSX_SIZE_INVALID")
            if not any(item.filename == "xl/workbook.xml" for item in infos):
                raise OfficialDirectoryError("DIRECTORY_XLSX_INVALID")
            bad_member = workbook.testzip()
            if bad_member is not None:
                raise OfficialDirectoryError("DIRECTORY_XLSX_INVALID")
    except OfficialDirectoryError:
        raise
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise OfficialDirectoryError("DIRECTORY_XLSX_INVALID") from exc

    try:
        import pandas as pd

        frame = pd.read_excel(
            BytesIO(raw), engine="openpyxl", dtype=str, nrows=MAX_SYMBOLS + 1
        )
    except Exception as exc:
        raise OfficialDirectoryError("DIRECTORY_XLSX_INVALID") from exc
    required = {"板块", "A股代码", "A股简称", "A股上市日期"}
    if not required <= set(frame.columns):
        raise OfficialDirectoryError("DIRECTORY_XLSX_COLUMNS_INVALID")
    if len(frame) > MAX_SYMBOLS:
        raise OfficialDirectoryError("DIRECTORY_SIZE_LIMIT")
    return frame.to_dict(orient="records")


def _board_for_code(exchange: str, code: str) -> tuple[str, str] | None:
    if exchange == "SH":
        if code.startswith(("600", "601", "603", "605")):
            return "SH_MAIN", "SH_MAIN_A"
        if code.startswith("688"):
            return "SH_STAR", "SH_STAR_A"
        return None
    if exchange == "SZ":
        if code.startswith(("000", "001", "002", "003")):
            return "SZ_MAIN", "SZ_A"
        if code.startswith(("300", "301", "302")):
            return "SZ_CHINEXT", "SZ_A"
    return None


def _status_text(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or len(text) > 120 or any(ord(char) < 32 for char in text):
        return None
    return text


def _member(
    *, exchange: str, code_value: Any, name_value: Any, board_value: Any,
    listing_value: Any, product_status_value: Any, partition_id: str,
    observed_day: date, delist_value: Any = None,
) -> tuple[CatalogRow | None, str | None]:
    if (type(code_value) is not str or code_value != code_value.strip()
            or _ASCII_CODE_RE.fullmatch(code_value) is None):
        return None, "INSTRUMENT_ID_INVALID"
    code = code_value
    classification = _board_for_code(exchange, code)
    if classification is None:
        return None, "SECURITY_TYPE_UNVERIFIED"
    board, expected_partition = classification
    if partition_id != expected_partition:
        # STOCK_TYPE and the export tab are source-level evidence. A returned
        # instrument that contradicts that query is excluded rather than
        # silently moved between source partitions.
        return None, "SECURITY_TYPE_UNVERIFIED"
    if exchange == "SZ":
        board_text = str(board_value).strip() if board_value is not None else ""
        expected_board = "创业板" if board == "SZ_CHINEXT" else "主板"
        if board_text not in {expected_board, expected_board + "A股"}:
            return None, "SECURITY_TYPE_UNVERIFIED"
    if exchange == "SH" and partition_id == "SH_STAR_A" and code.startswith("689"):
        return None, "SECURITY_TYPE_UNVERIFIED"

    name = str(name_value).strip() if name_value is not None else ""
    if not name or len(name) > 80 or any(ord(char) < 32 for char in name):
        return None, "INSTRUMENT_NAME_INVALID"
    listing_date = _parse_source_date(listing_value)
    if listing_date is None:
        return None, "LISTING_DATE_UNKNOWN"
    listed_on = date.fromisoformat(listing_date)
    if listed_on > observed_day:
        return None, "NOT_YET_LISTED"
    delist_date = _parse_source_date(delist_value)
    if delist_date is not None and date.fromisoformat(delist_date) <= observed_day:
        return None, "DELISTED_ON_OR_BEFORE_OBSERVED_AT"
    exchange_suffix = "SH" if exchange == "SH" else "SZ"
    status = _status_text(product_status_value)
    return CatalogRow(
        code=code,
        symbol=f"{code}.{exchange_suffix}",
        instrument_id=f"CN.{exchange_suffix}.{code}",
        name=name,
        board=board,
        last_price=None,
        turnover=None,
        source_as_of=None,
        listing_date=listing_date,
        product_status=status,
    ), None


def _page_value(page_help: Mapping[str, Any], field: str, page: int) -> int:
    for key in (field, f"page{field[0].upper()}{field[1:]}"):
        if key in page_help:
            return _source_int(page_help[key], "DIRECTORY_PAGINATION_INVALID")
    # Common SSE payload uses pageNo/pageSize/pageCount and total. Keep the
    # mapping explicit; absence is a broken coverage proof, not a default.
    raise OfficialDirectoryError("DIRECTORY_PAGINATION_INVALID", f"{field}:{page}")


def _query_identity(partition_id: str) -> tuple[str, str, str]:
    if partition_id == "SZ_A":
        return (
            "www.szse.cn",
            "SHOWTYPE=xlsx;CATALOGID=1110;TABKEY=tab1;A股列表",
            "OFFICIAL_EXPORT",
        )
    stock_type = "1" if partition_id == "SH_MAIN_A" else "8"
    return (
        "query.sse.com.cn",
        f"sqlId={SH_SQL_ID};STOCK_TYPE={stock_type};COMPANY_STATUS=2,4,5,7,8",
        "OFFICIAL_PAGINATION",
    )


def _directory_digest(
    *, rows: tuple[CatalogRow, ...], partitions: tuple[DirectoryPartition, ...], observed_at: str
) -> str:
    return hashlib.sha256(_canonical({
        "schema": SCHEMA,
        "provider_id": PROVIDER_ID,
        "source_identity": SOURCE_IDENTITY,
        "market": MARKET,
        "observed_at": observed_at,
        "source_as_of": None,
        "listing_effective_at": None,
        "cross_source_reconciliation": CROSS_SOURCE_RECONCILIATION,
        "coverage_note": COVERAGE_NOTE,
        "partitions": [item.record() for item in partitions],
        "rows": [item.record() for item in rows],
    })).hexdigest()


class OfficialAshareDirectoryProvider:
    """Fetch the complete fixed SZ/SH-main/SH-STAR membership batch."""

    _config6_lifecycle_token = _MODULE_LIFECYCLE_TOKEN

    @_directory_lifecycle_method
    def __init__(
        self,
        *,
        page_size: int = SH_PAGE_SIZE,
        page_timeout_seconds: float = PAGE_TIMEOUT_SECONDS,
        deadline_seconds: float = FETCH_DEADLINE_SECONDS,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] = time.monotonic,
        sh_page_fetcher: PageFetcher | None = None,
        sz_xlsx_fetcher: XlsxFetcher | None = None,
        worker_process_runner: WorkerProcessRunner | None = None,
    ) -> None:
        self._config6_lifecycle_token = _MODULE_LIFECYCLE_TOKEN
        if type(page_size) is not int or not 1 <= page_size <= MAX_PAGE_SIZE:
            raise OfficialDirectoryError("DIRECTORY_LIMIT_INVALID")
        if (isinstance(page_timeout_seconds, bool) or type(page_timeout_seconds) not in {int, float}
                or not math.isfinite(page_timeout_seconds) or not 0 < page_timeout_seconds <= PAGE_TIMEOUT_SECONDS
                or isinstance(deadline_seconds, bool) or type(deadline_seconds) not in {int, float}
                or not math.isfinite(deadline_seconds) or not 0 < deadline_seconds <= FETCH_DEADLINE_SECONDS):
            raise OfficialDirectoryError("DIRECTORY_LIMIT_INVALID")
        if (sh_page_fetcher is None) != (sz_xlsx_fetcher is None):
            raise OfficialDirectoryError("DIRECTORY_TEST_TRANSPORT_INVALID")
        self._page_size = page_size
        self._page_timeout_seconds = float(page_timeout_seconds)
        self._deadline_seconds = float(deadline_seconds)
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._monotonic = monotonic
        self._sh_page_fetcher = sh_page_fetcher
        self._sz_xlsx_fetcher = sz_xlsx_fetcher
        self._worker_process_runner = worker_process_runner
        self.last_response_bytes: dict[str, int] | None = None
        self.provider_id = PROVIDER_ID
        # This is the original provider's in-memory publication fence.  It
        # retains only the last fully validated result from this exact object;
        # it is not a directory registry or a durable cache.
        self._config6_lock = threading.RLock()
        self._config6_owner_nonce = secrets.token_hex(32)
        self._config6_generation = 1
        self._config6_directory: AshareDirectory | None = None
        self._config6_failure_code: str | None = "DIRECTORY_SOURCE_UNAVAILABLE"
        self._config6_pin_depth: dict[int, int] = {}
        self._config6_mutation_depth: dict[int, int] = {}

    @property
    def provider_id(self) -> str:
        return self._provider_id

    @provider_id.setter
    def provider_id(self, value: str) -> None:
        if not hasattr(self, "_config6_lock"):
            self._provider_id = value
            return
        with self._config6_mutation_scope():
            if self._provider_id != value:
                self._provider_id = value
                self._config6_generation += 1

    @_directory_lifecycle_context
    @contextmanager
    def _config6_mutation_scope(self):
        """Serialize directory publications and reject same-thread pin writes."""
        thread_id = threading.get_ident()
        self._config6_lock.acquire()
        if self._config6_pin_depth.get(thread_id, 0):
            self._config6_lock.release()
            raise OfficialDirectoryError("DIRECTORY_OWNER_MUTATION_PINNED")
        self._config6_mutation_depth[thread_id] = (
            self._config6_mutation_depth.get(thread_id, 0) + 1
        )
        try:
            yield None
        finally:
            remaining = self._config6_mutation_depth.get(thread_id, 0) - 1
            if remaining:
                self._config6_mutation_depth[thread_id] = remaining
            else:
                self._config6_mutation_depth.pop(thread_id, None)
            self._config6_lock.release()

    def _config6_snapshot_locked(self) -> tuple[str, int, str, bool, str | None]:
        """Return source facts while the caller holds ``_config6_lock``."""
        directory = self._config6_directory
        blocker = self._config6_failure_code
        directory_digest: str | None = None
        directory_metadata: dict[str, Any] | None = None
        coverage: list[dict[str, Any]] = []
        ready = False
        if directory is not None:
            try:
                partitions = directory.partitions
                if type(directory) is not AshareDirectory:
                    blocker = "DIRECTORY_RECORD_INVALID"
                elif not directory.rows:
                    blocker = "DIRECTORY_EMPTY"
                elif (
                    directory.schema != SCHEMA
                    or directory.provider_id != PROVIDER_ID
                    or self.provider_id != PROVIDER_ID
                    or directory.source_identity != SOURCE_IDENTITY
                    or directory.market != MARKET
                    or directory.complete is not True
                    or type(directory.rows) is not tuple
                    or type(partitions) is not tuple
                    or len(partitions) != len(PARTITION_IDS)
                    or any(type(item) is not DirectoryPartition for item in partitions)
                    or {item.partition_id for item in partitions} != set(PARTITION_IDS)
                    or any(
                        item.provider_id != PROVIDER_ID
                        or item.retrieved_count != item.eligible_count + item.excluded_count
                        for item in partitions
                    )
                    or sum(item.eligible_count for item in partitions) != len(directory.rows)
                ):
                    blocker = "DIRECTORY_INCOMPLETE"
                else:
                    expected_digest = _directory_digest(
                        rows=directory.rows,
                        partitions=partitions,
                        observed_at=directory.observed_at,
                    )
                    if (
                        type(directory.digest) is not str
                        or re.fullmatch(r"[0-9a-f]{64}", directory.digest) is None
                        or directory.digest != expected_digest
                    ):
                        blocker = "DIRECTORY_RECORD_INVALID"
                    else:
                        directory_digest = directory.digest
                        record = directory.record()
                        directory_metadata = {
                            key: value for key, value in record.items()
                            if key not in {"rows", "partitions"}
                        }
                        coverage = [item.record() for item in partitions]
                        blocker = None
                        ready = True
            except (AttributeError, TypeError, ValueError, OfficialDirectoryError):
                blocker = "DIRECTORY_RECORD_INVALID"
        source_digest = hashlib.sha256(_canonical({
            "owner_instance_nonce": self._config6_owner_nonce,
            "owner_generation": self._config6_generation,
            "provider_id": (
                self.provider_id if type(self.provider_id) is str else None
            ),
            "provider_identity_supported": self.provider_id == PROVIDER_ID,
            "source_identity": SOURCE_IDENTITY,
            "market": MARKET,
            "directory_digest": directory_digest,
            "directory_metadata": directory_metadata,
            "coverage": coverage,
            "blocker": blocker,
        })).hexdigest()
        return (
            self._config6_owner_nonce,
            self._config6_generation,
            source_digest,
            ready,
            blocker,
        )

    @_directory_lifecycle_context
    @contextmanager
    def _config6_read_scope(self):
        """Hold the original provider fence while a paired owner reads facts."""
        with self._config6_lock:
            if self._config6_mutation_depth.get(threading.get_ident(), 0):
                raise OfficialDirectoryError("DIRECTORY_OWNER_MUTATION_ACTIVE")
            yield self._config6_snapshot_locked()

    @_directory_lifecycle_context
    @contextmanager
    def _config6_pin_scope(self):
        """Hold this exact provider's publication fence for a calendar pin."""
        thread_id = threading.get_ident()
        with self._config6_lock:
            if self._config6_mutation_depth.get(thread_id, 0):
                raise OfficialDirectoryError("DIRECTORY_OWNER_MUTATION_ACTIVE")
            self._config6_pin_depth[thread_id] = (
                self._config6_pin_depth.get(thread_id, 0) + 1
            )
            try:
                snapshot = self._config6_snapshot_locked()
                try:
                    yield snapshot
                finally:
                    if self._config6_snapshot_locked() != snapshot:
                        raise OfficialDirectoryError(
                            "DIRECTORY_OWNER_GENERATION_STALE",
                        )
            finally:
                remaining = self._config6_pin_depth.get(thread_id, 0) - 1
                if remaining:
                    self._config6_pin_depth[thread_id] = remaining
                else:
                    self._config6_pin_depth.pop(thread_id, None)

    @_directory_lifecycle_method
    def fetch_directory(self) -> AshareDirectory:
        with self._config6_mutation_scope():
            try:
                started = self._monotonic()
                deadline = started + self._deadline_seconds
                if self._sh_page_fetcher is not None:
                    self.last_response_bytes = None
                    directory = self._fetch_batch_direct(deadline)
                else:
                    directory = self._fetch_in_worker(deadline)
                if type(directory) is not AshareDirectory:
                    raise OfficialDirectoryError("DIRECTORY_RESPONSE_INVALID")
            except BaseException as exc:
                self._config6_directory = None
                code = getattr(exc, "code", None)
                self._config6_failure_code = (
                    code if type(code) is str and code.startswith("DIRECTORY_")
                    else "DIRECTORY_SOURCE_UNAVAILABLE"
                )
                self._config6_generation += 1
                raise
            self._config6_directory = directory
            self._config6_failure_code = None
            self._config6_generation += 1
            return directory

    def _fetch_batch_direct(self, deadline: float) -> AshareDirectory:
        observed_at = _utc_iso(self._clock())
        observed_day = datetime.fromisoformat(observed_at.replace("Z", "+00:00")).astimezone(
            ZoneInfo("Asia/Shanghai")
        ).date()
        raw_groups: dict[str, list[Mapping[str, Any]]] = {}
        partition_meta: dict[str, DirectoryPartition] = {}

        for partition_id in ("SH_MAIN_A", "SH_STAR_A"):
            stock_type = "1" if partition_id == "SH_MAIN_A" else "8"
            rows, reported_total = self._fetch_sse_partition(
                partition_id, stock_type, deadline
            )
            raw_groups[partition_id] = rows
            partition_meta[partition_id] = self._classify_partition(
                partition_id, rows, reported_total, observed_day, observed_at
            )

        xlsx = self._fetch_sz_xlsx_bytes(deadline)
        if self._monotonic() >= deadline:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        sz_rows = _records_from_xlsx(xlsx)
        if self._monotonic() >= deadline:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        raw_groups["SZ_A"] = sz_rows
        partition_meta["SZ_A"] = self._classify_partition(
            "SZ_A", sz_rows, None, observed_day, _utc_iso(self._clock())
        )
        return self._assemble(raw_groups, partition_meta, observed_at)

    def _fetch_sz_xlsx_bytes(self, deadline: float) -> bytes:
        """Fetch the Shenzhen workbook inside the caller's remaining deadline."""
        remaining = deadline - self._monotonic()
        if remaining <= 0:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        injected = self._sz_xlsx_fetcher
        if injected is not None:
            # A constructor-injected fetcher is a test or embedder transport:
            # keep one call with the original small page timeout.
            return injected(max(0.001, min(self._page_timeout_seconds, remaining)))
        if _fetch_sz_xlsx is not _PRISTINE_SZ_XLSX_FETCHER:
            # A patched module attribute is an injected fetcher as well.
            return _fetch_sz_xlsx(
                max(0.001, min(self._page_timeout_seconds, remaining))
            )
        return self._fetch_sz_xlsx_pristine(deadline)

    def _fetch_sz_xlsx_pristine(self, deadline: float) -> bytes:
        """Run the real SZSE download with its own budget and one retry.

        SZ_XLSX_TIMEOUT_SECONDS records why this call needs tens of seconds.
        Because timeout= does not actually bound the call, the caller's
        deadline stays the only hard bound: every attempt is clamped to the
        remaining time, and a retry starts only while the whole budget still
        fits, so no attempt is started that cannot finish.
        """
        failure: OfficialDirectoryError | None = None
        for attempt in range(SZ_XLSX_ATTEMPTS):
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
            if attempt and remaining < SZ_XLSX_TIMEOUT_SECONDS:
                break
            try:
                return _fetch_sz_xlsx(
                    max(0.001, min(SZ_XLSX_TIMEOUT_SECONDS, remaining))
                )
            except OfficialDirectoryError as exc:
                if exc.code != "DIRECTORY_SOURCE_UNAVAILABLE":
                    raise
                failure = exc
        if failure is not None:
            raise failure
        raise OfficialDirectoryError("DIRECTORY_SOURCE_UNAVAILABLE", "SZSE")

    def _fetch_sse_partition(
        self, partition_id: str, stock_type: str, deadline: float
    ) -> tuple[list[Mapping[str, Any]], int]:
        all_rows: list[Mapping[str, Any]] = []
        expected_total = expected_page_count = actual_page_size = None
        page = 1
        while page <= MAX_PAGES:
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
            if self._sh_page_fetcher is not None:
                payload = self._sh_page_fetcher(
                    partition_id, page, self._page_size,
                    max(0.001, min(self._page_timeout_seconds, remaining)),
                )
            else:
                payload = _fetch_sse_page(
                    stock_type, page, self._page_size,
                    max(0.001, min(self._page_timeout_seconds, remaining)),
                )
            if self._monotonic() >= deadline:
                raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
            if type(payload) is not dict or type(payload.get("result")) is not list or type(payload.get("pageHelp")) is not dict:
                raise OfficialDirectoryError("DIRECTORY_RESPONSE_INVALID", partition_id)
            help_data = payload["pageHelp"]
            total = _page_value(help_data, "total", page)
            page_count = _page_value(help_data, "pageCount", page)
            returned_size = _page_value(help_data, "pageSize", page)
            returned_page = _page_value(help_data, "pageNo", page)
            if (
                total <= 0 or total > MAX_SYMBOLS or page_count <= 0 or page_count > MAX_PAGES
                or returned_size <= 0 or returned_size > MAX_PAGE_SIZE
                or returned_page != page
                or page_count != (total + returned_size - 1) // returned_size
            ):
                raise OfficialDirectoryError("DIRECTORY_PAGINATION_INVALID", partition_id)
            if expected_total is None:
                expected_total, expected_page_count, actual_page_size = total, page_count, returned_size
            elif (total, page_count, returned_size) != (
                expected_total, expected_page_count, actual_page_size
            ):
                raise OfficialDirectoryError("DIRECTORY_PAGINATION_CHANGED", partition_id)
            expected_rows = min(returned_size, total - (page - 1) * returned_size)
            page_rows = payload["result"]
            if len(page_rows) != expected_rows or any(type(item) is not dict for item in page_rows):
                raise OfficialDirectoryError("DIRECTORY_PAGE_COUNT_MISMATCH", partition_id)
            all_rows.extend(page_rows)
            if len(all_rows) > MAX_SYMBOLS:
                raise OfficialDirectoryError("DIRECTORY_SIZE_LIMIT")
            if page == page_count:
                break
            page += 1
        else:
            raise OfficialDirectoryError("DIRECTORY_PAGE_LIMIT", partition_id)
        if len(all_rows) != expected_total:
            raise OfficialDirectoryError("DIRECTORY_RETRIEVED_COUNT_MISMATCH", partition_id)
        return all_rows, int(expected_total)

    def _classify_partition(
        self, partition_id: str, rows: list[Mapping[str, Any]], reported_total: int | None,
        observed_day: date, observed_at: str,
    ) -> DirectoryPartition:
        eligible = 0
        reasons: dict[str, int] = {}
        for raw in rows:
            if partition_id == "SZ_A":
                exchange = "SZ"
                code = raw.get("A股代码")
                name = raw.get("A股简称")
                board_value = raw.get("板块")
                listing_value = raw.get("A股上市日期")
                status = raw.get("PRODUCT_STATUS", raw.get("产品状态"))
                delist = raw.get("退市日期", raw.get("终止上市日期"))
            else:
                exchange = "SH"
                code = raw.get("A_STOCK_CODE")
                name = raw.get("SEC_NAME_CN")
                board_value = None
                listing_value = raw.get("LIST_DATE")
                status = raw.get("PRODUCT_STATUS", raw.get("COMPANY_STATUS"))
                delist = raw.get("DELIST_DATE", raw.get("退市日期"))
            # Exchange JSON can encode a six-digit code as an integer, while
            # the XLSX reader is asked for strings. Do not pad or normalize a
            # malformed/non-ASCII code into a different identity.
            if type(code) is int and not isinstance(code, bool) and 0 <= code <= 999_999:
                code = f"{code:06d}"
            member, reason = _member(
                exchange=exchange,
                code_value=code,
                name_value=name,
                board_value=board_value,
                listing_value=listing_value,
                product_status_value=status,
                partition_id=partition_id,
                observed_day=observed_day,
                delist_value=delist,
            )
            if member is None:
                reason = reason or "SECURITY_TYPE_UNVERIFIED"
                reasons[reason] = reasons.get(reason, 0) + 1
            else:
                eligible += 1
        if eligible + sum(reasons.values()) != len(rows):
            raise OfficialDirectoryError("DIRECTORY_PARTITION_COUNT_INVALID", partition_id)
        domain, query, coverage = _query_identity(partition_id)
        if partition_id != "SZ_A" and reported_total != len(rows):
            raise OfficialDirectoryError("DIRECTORY_RETRIEVED_COUNT_MISMATCH", partition_id)
        if partition_id == "SZ_A" and reported_total is not None:
            raise OfficialDirectoryError("DIRECTORY_PARTITION_COUNT_INVALID", partition_id)
        if partition_id == "SZ_A" and not rows:
            raise OfficialDirectoryError("DIRECTORY_EMPTY", partition_id)
        return DirectoryPartition(
            partition_id=partition_id,
            provider_id=PROVIDER_ID,
            domain=domain,
            query_identity=query,
            observed_at=observed_at,
            reported_total=reported_total,
            retrieved_count=len(rows),
            eligible_count=eligible,
            excluded_count=sum(reasons.values()),
            exclusion_reasons=tuple(sorted(reasons.items())),
            coverage_basis=coverage,
        )

    def _assemble(
        self, raw_groups: Mapping[str, list[Mapping[str, Any]]],
        partition_meta: Mapping[str, DirectoryPartition], observed_at: str,
    ) -> AshareDirectory:
        if any(partition_id not in raw_groups or partition_id not in partition_meta for partition_id in PARTITION_IDS):
            raise OfficialDirectoryError("DIRECTORY_INCOMPLETE")
        rows_by_symbol: dict[str, CatalogRow] = {}
        raw_identity: set[str] = set()
        all_reasons: dict[str, int] = {}
        observed_day = datetime.fromisoformat(observed_at.replace("Z", "+00:00")).astimezone(
            ZoneInfo("Asia/Shanghai")
        ).date()
        for partition_id in PARTITION_IDS:
            partition_rows = raw_groups[partition_id]
            for raw in partition_rows:
                if partition_id == "SZ_A":
                    exchange = "SZ"
                    code = raw.get("A股代码")
                    name = raw.get("A股简称")
                    board_value = raw.get("板块")
                    listing_value = raw.get("A股上市日期")
                    status = raw.get("PRODUCT_STATUS", raw.get("产品状态"))
                    delist = raw.get("退市日期", raw.get("终止上市日期"))
                else:
                    exchange = "SH"
                    code = raw.get("A_STOCK_CODE")
                    name = raw.get("SEC_NAME_CN")
                    board_value = None
                    listing_value = raw.get("LIST_DATE")
                    status = raw.get("PRODUCT_STATUS", raw.get("COMPANY_STATUS"))
                    delist = raw.get("DELIST_DATE", raw.get("退市日期"))
                if type(code) is int and not isinstance(code, bool) and 0 <= code <= 999_999:
                    code = f"{code:06d}"
                raw_code_identity = code.strip() if type(code) is str else (
                    f"{code:06d}" if type(code) is int and not isinstance(code, bool)
                    and 0 <= code <= 999_999 else None
                )
                if raw_code_identity:
                    raw_key = f"{exchange}:{raw_code_identity}"
                    if raw_key in raw_identity:
                        raise OfficialDirectoryError("DIRECTORY_DUPLICATE_CONFLICT", raw_key)
                    raw_identity.add(raw_key)
                member, reason = _member(
                    exchange=exchange,
                    code_value=code,
                    name_value=name,
                    board_value=board_value,
                    listing_value=listing_value,
                    product_status_value=status,
                    partition_id=partition_id,
                    observed_day=observed_day,
                    delist_value=delist,
                )
                if member is None:
                    reason = reason or "SECURITY_TYPE_UNVERIFIED"
                    all_reasons[reason] = all_reasons.get(reason, 0) + 1
                    continue
                prior = rows_by_symbol.get(member.symbol)
                if prior is not None:
                    raise OfficialDirectoryError("DIRECTORY_DUPLICATE_CONFLICT", member.symbol)
                rows_by_symbol[member.symbol] = member
        rows = tuple(rows_by_symbol[symbol] for symbol in sorted(rows_by_symbol))
        partitions = tuple(partition_meta[partition_id] for partition_id in PARTITION_IDS)
        retrieved = sum(item.retrieved_count for item in partitions)
        excluded = sum(item.excluded_count for item in partitions)
        if (
            retrieved <= 0 or retrieved > MAX_SYMBOLS or len(rows) + excluded != retrieved
            or sum(item.eligible_count for item in partitions) != len(rows)
            or tuple(sorted(all_reasons.items())) != tuple(
                sorted((reason, sum(dict(p.exclusion_reasons).get(reason, 0) for p in partitions))
                       for reason in {key for part in partitions for key, _ in part.exclusion_reasons})
            )
        ):
            raise OfficialDirectoryError("DIRECTORY_INCOMPLETE")
        digest = _directory_digest(rows=rows, partitions=partitions, observed_at=observed_at)
        return AshareDirectory(
            schema=SCHEMA,
            provider_id=PROVIDER_ID,
            source_identity=SOURCE_IDENTITY,
            observed_at=observed_at,
            source_as_of=None,
            market=MARKET,
            reported_total=retrieved,
            retrieved_count=retrieved,
            eligible_count=len(rows),
            complete=True,
            rows=rows,
            exclusion_reasons=tuple(sorted(all_reasons.items())),
            digest=digest,
            partitions=partitions,
            listing_effective_at=None,
            cross_source_reconciliation=CROSS_SOURCE_RECONCILIATION,
            coverage_note=COVERAGE_NOTE,
        )

    def _fetch_in_worker(self, deadline: float) -> AshareDirectory:
        from aq_next.data.sina_minute_worker import _run_worker_process, _worker_environment

        if deadline - self._monotonic() <= 0:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        with tempfile.TemporaryDirectory(prefix="aqn-official-directory-") as temp_name:
            work = Path(temp_name)
            request_path = work / "request.json"
            result_path = work / "result.json"
            request_path.write_bytes(_canonical({
                "schema": WORKER_SCHEMA,
                "deadline_seconds": max(0.001, deadline - self._monotonic()),
                "page_size": self._page_size,
                "page_timeout_seconds": self._page_timeout_seconds,
            }))
            worker_args = ["--aqn-internal-official-ashare-directory-worker", str(request_path), str(result_path)]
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
                if isinstance(exc, TimeoutError) or getattr(exc, "code", None) in {
                    "FREE_DATA_INTRADAY_TIMEOUT", "DIRECTORY_DEADLINE_EXCEEDED",
                }:
                    raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED") from exc
                raise OfficialDirectoryError("DIRECTORY_WORKER_UNAVAILABLE") from exc
            if self._monotonic() >= deadline:
                raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
            if return_code != 0 or not result_path.is_file():
                raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
            try:
                if result_path.stat().st_size > MAX_WORKER_RESULT_BYTES:
                    raise OfficialDirectoryError("DIRECTORY_RESULT_SIZE_INVALID")
                result = json.loads(result_path.read_text(encoding="utf-8"))
            except OfficialDirectoryError:
                raise
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED") from exc
        if self._monotonic() >= deadline:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        if type(result) is not dict or set(result) != {
            "schema", "ok", "directory", "error_code", "transport_bytes"
        }:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        if result["schema"] != WORKER_SCHEMA or result["ok"] is not True:
            code = result.get("error_code")
            if type(code) is str and code.startswith("DIRECTORY_"):
                raise OfficialDirectoryError(code)
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        directory = _directory_from_record(result["directory"])
        byte_counts = result["transport_bytes"]
        if (type(byte_counts) is not dict or set(byte_counts) != set(PARTITION_IDS)
                or any(type(value) is not int or value < 0 for value in byte_counts.values())):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        self.last_response_bytes = dict(byte_counts)
        if self._monotonic() >= deadline:
            raise OfficialDirectoryError("DIRECTORY_DEADLINE_EXCEEDED")
        return directory


def _directory_from_record(value: Any) -> AshareDirectory:
    fields = {
        "schema", "provider_id", "source_identity", "observed_at", "source_as_of",
        "market", "reported_total", "retrieved_count", "eligible_count", "complete",
        "rows", "exclusion_reasons", "digest", "partitions", "listing_effective_at",
        "cross_source_reconciliation", "coverage_note",
    }
    if type(value) is not dict or set(value) != fields:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    if (
        value["schema"] != SCHEMA or value["provider_id"] != PROVIDER_ID
        or value["source_identity"] != SOURCE_IDENTITY or value["market"] != MARKET
        or value["source_as_of"] is not None or value["listing_effective_at"] is not None
        or value["cross_source_reconciliation"] != CROSS_SOURCE_RECONCILIATION
        or value["coverage_note"] != COVERAGE_NOTE
        or type(value["complete"]) is not bool or value["complete"] is not True
        or any(type(value[field]) is not int for field in ("reported_total", "retrieved_count", "eligible_count"))
        or value["reported_total"] != value["retrieved_count"]
        or not 1 <= value["reported_total"] <= MAX_SYMBOLS
        or value["eligible_count"] != len(value["rows"])
        or type(value["rows"]) is not list or len(value["rows"]) > MAX_SYMBOLS
        or type(value["partitions"]) is not list or len(value["partitions"]) != 3
    ):
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    try:
        observed = datetime.fromisoformat(value["observed_at"].replace("Z", "+00:00"))
        if _utc_iso(observed) != value["observed_at"]:
            raise ValueError
    except (TypeError, ValueError, OfficialDirectoryError) as exc:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED") from exc
    row_list: list[CatalogRow] = []
    for raw in value["rows"]:
        if (type(raw) is not dict or set(raw) not in {
                frozenset(_BASE_ROW_FIELDS),
                frozenset(_BASE_ROW_FIELDS | _OPTIONAL_ROW_FIELDS),
        }):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        code, symbol, instrument_id, name, board = (
            raw.get("code"), raw.get("symbol"), raw.get("instrument_id"), raw.get("name"), raw.get("board")
        )
        if type(code) is not str or _ASCII_CODE_RE.fullmatch(code) is None:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        exchange = "SH" if type(symbol) is str and symbol.endswith(".SH") else "SZ"
        expected = _board_for_code(exchange, code)
        if expected is None or (expected[0], f"{code}.{exchange}", f"CN.{exchange}.{code}") != (
            board, symbol, instrument_id
        ):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        if (type(name) is not str or not name.strip() or len(name) > 80
                or type(raw["listing_date"]) is not str
                or _parse_source_date(raw["listing_date"]) != raw["listing_date"]
                or raw["last_price"] is not None or raw["turnover"] is not None
                or raw["source_as_of"] is not None
                or (raw.get("product_status") is not None
                    and _status_text(raw["product_status"]) != raw["product_status"])):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        row_list.append(CatalogRow(
            code=code, symbol=symbol, instrument_id=instrument_id, name=name,
            board=board, last_price=None, turnover=None, source_as_of=None,
            listing_date=raw["listing_date"], product_status=raw.get("product_status"),
        ))
    rows = tuple(row_list)
    if [row.symbol for row in rows] != sorted({row.symbol for row in rows}):
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    partitions: list[DirectoryPartition] = []
    for raw in value["partitions"]:
        expected_fields = {
            "partition_id", "provider_id", "domain", "query_identity", "observed_at",
            "reported_total", "retrieved_count", "eligible_count", "excluded_count",
            "exclusion_reasons", "coverage_basis",
        }
        if type(raw) is not dict or set(raw) != expected_fields:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        partition_id = raw["partition_id"]
        if partition_id not in PARTITION_IDS or raw["provider_id"] != PROVIDER_ID:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        domain, query, basis = _query_identity(partition_id)
        if (raw["domain"], raw["query_identity"], raw["coverage_basis"]) != (domain, query, basis):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        if (type(raw["observed_at"]) is not str or type(raw["retrieved_count"]) is not int
                or type(raw["eligible_count"]) is not int or type(raw["excluded_count"]) is not int
                or raw["retrieved_count"] < 0 or raw["eligible_count"] < 0
                or raw["excluded_count"] < 0 or raw["retrieved_count"] != raw["eligible_count"] + raw["excluded_count"]):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        if partition_id == "SZ_A":
            if raw["reported_total"] is not None:
                raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        elif type(raw["reported_total"]) is not int or raw["reported_total"] != raw["retrieved_count"]:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        raw_reasons = raw["exclusion_reasons"]
        if type(raw_reasons) is not list:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        reasons: list[tuple[str, int]] = []
        for entry in raw_reasons:
            if (type(entry) is not dict or set(entry) != {"reason", "count"}
                    or type(entry["reason"]) is not str or type(entry["count"]) is not int
                    or entry["count"] <= 0):
                raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
            reasons.append((entry["reason"], entry["count"]))
        if reasons != sorted(reasons) or sum(count for _, count in reasons) != raw["excluded_count"]:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        try:
            if _utc_iso(datetime.fromisoformat(raw["observed_at"].replace("Z", "+00:00"))) != raw["observed_at"]:
                raise ValueError
        except (TypeError, ValueError, OfficialDirectoryError) as exc:
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED") from exc
        partitions.append(DirectoryPartition(
            partition_id=partition_id, provider_id=PROVIDER_ID, domain=domain,
            query_identity=query, observed_at=raw["observed_at"],
            reported_total=raw["reported_total"], retrieved_count=raw["retrieved_count"],
            eligible_count=raw["eligible_count"], excluded_count=raw["excluded_count"],
            exclusion_reasons=tuple(reasons), coverage_basis=basis,
        ))
    parts = tuple(partitions)
    if tuple(part.partition_id for part in parts) != PARTITION_IDS:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    total = sum(part.retrieved_count for part in parts)
    if total != value["retrieved_count"] or sum(part.eligible_count for part in parts) != len(rows):
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    membership_count = sum(part.excluded_count for part in parts)
    if len(rows) + membership_count != total:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    reasons_map: dict[str, int] = {}
    for part in parts:
        for reason, count in part.exclusion_reasons:
            reasons_map[reason] = reasons_map.get(reason, 0) + count
    raw_reasons = value["exclusion_reasons"]
    if type(raw_reasons) is not list:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    parsed_reasons = []
    for entry in raw_reasons:
        if (type(entry) is not dict or set(entry) != {"reason", "count"}
                or type(entry["reason"]) is not str or type(entry["count"]) is not int):
            raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
        parsed_reasons.append((entry["reason"], entry["count"]))
    if tuple(parsed_reasons) != tuple(sorted(reasons_map.items())):
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    digest = _directory_digest(rows=rows, partitions=parts, observed_at=value["observed_at"])
    if type(value["digest"]) is not str or value["digest"] != digest:
        raise OfficialDirectoryError("DIRECTORY_WORKER_FAILED")
    return AshareDirectory(
        schema=SCHEMA, provider_id=PROVIDER_ID, source_identity=SOURCE_IDENTITY,
        observed_at=value["observed_at"], source_as_of=None, market=MARKET,
        reported_total=total, retrieved_count=total, eligible_count=len(rows),
        complete=True, rows=rows, exclusion_reasons=tuple(parsed_reasons), digest=digest,
        partitions=parts, listing_effective_at=None,
        cross_source_reconciliation=CROSS_SOURCE_RECONCILIATION,
        coverage_note=COVERAGE_NOTE,
    )


def worker_main(argv: list[str]) -> int:
    """One internal worker for the complete three-source batch."""
    if len(argv) != 2:
        return 2
    request_path, result_path = (Path(item) for item in argv)
    try:
        if request_path.stat().st_size > 64 * 1024:
            raise OfficialDirectoryError("DIRECTORY_WORKER_REQUEST_INVALID")
        request = json.loads(request_path.read_text(encoding="utf-8"))
        if type(request) is not dict or set(request) != {
            "schema", "deadline_seconds", "page_size", "page_timeout_seconds"
        }:
            raise OfficialDirectoryError("DIRECTORY_WORKER_REQUEST_INVALID")
        deadline = request["deadline_seconds"]
        page_size = request["page_size"]
        page_timeout = request["page_timeout_seconds"]
        if (request["schema"] != WORKER_SCHEMA or isinstance(deadline, bool)
                or type(deadline) not in {int, float} or not math.isfinite(deadline)
                or not 0 < deadline <= FETCH_DEADLINE_SECONDS
                or type(page_size) is not int or not 1 <= page_size <= MAX_PAGE_SIZE
                or isinstance(page_timeout, bool) or type(page_timeout) not in {int, float}
                or not math.isfinite(page_timeout) or not 0 < page_timeout <= PAGE_TIMEOUT_SECONDS):
            raise OfficialDirectoryError("DIRECTORY_WORKER_REQUEST_INVALID")
        _TRANSPORT_BYTE_COUNTS.clear()
        directory = OfficialAshareDirectoryProvider(
            deadline_seconds=float(deadline), page_size=page_size,
            page_timeout_seconds=float(page_timeout),
        )._fetch_batch_direct(time.monotonic() + float(deadline))
        result = {
            "schema": WORKER_SCHEMA, "ok": True, "directory": directory.record(),
            "error_code": None,
            "transport_bytes": {partition_id: _TRANSPORT_BYTE_COUNTS.get(partition_id, 0)
                                for partition_id in PARTITION_IDS},
        }
    except OfficialDirectoryError as exc:
        result = {"schema": WORKER_SCHEMA, "ok": False, "directory": None,
                  "error_code": exc.code, "transport_bytes": {}}
    except Exception:
        result = {"schema": WORKER_SCHEMA, "ok": False, "directory": None,
                  "error_code": "DIRECTORY_WORKER_FAILED", "transport_bytes": {}}
    try:
        payload = _canonical(result)
        if len(payload) > MAX_WORKER_RESULT_BYTES:
            payload = _canonical({
                "schema": WORKER_SCHEMA, "ok": False, "directory": None,
                "error_code": "DIRECTORY_RESULT_SIZE_INVALID", "transport_bytes": {},
            })
        result_path.parent.mkdir(parents=True, exist_ok=True)
        result_path.write_bytes(payload)
    except OSError:
        return 1
    return 0


__all__ = [
    "COVERAGE_NOTE", "OfficialAshareDirectoryProvider", "OfficialDirectoryError",
    "PROVIDER_ID", "worker_main",
]

with _MODULE_LIFECYCLE_CONDITION:
    _MODULE_LIFECYCLE_READY = True
    _MODULE_LIFECYCLE_CONDITION.notify_all()
