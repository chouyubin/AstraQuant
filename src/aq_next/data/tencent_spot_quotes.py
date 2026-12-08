"""Explicit-scope Tencent quote observations, never fill or daily-bar evidence.

Field pointers: official SuperData_v20260825.js (2/3/30/37) and
hs-fund/bundle.13362df9.js (37 in ten-thousand CNY), checked 2026-11-16.
Rights remain UNKNOWN. Every network page uses a disposable child, while
the original configuration/Lease check stays in its parent. The deadline
bounds network waits and page scheduling, plus bounded process cleanup;
the caller's policy check and OS process creation must themselves return.
"""
from __future__ import annotations

import base64
from collections import Counter
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import multiprocessing
from queue import Empty, Queue
import re
from threading import Thread
import time
from typing import Any, Callable
from urllib.parse import urlencode

from aq_next.data.eastmoney_catalog import CatalogRow, DirectoryPartition
from aq_next.data.personal_research_policy import (
    TENCENT_QUOTE_ENDPOINT, validate_personal_tencent_quote_endpoint,
    validate_personal_tencent_scope,
)


PROVIDER_ID = "TENCENT_EXPLICIT_SPOT_QUOTES"
SCHEMA = "AQN-TENCENT-EXPLICIT-SPOT/1"
MARKET = "CN_A_EXPLICIT_SPOT"
MAX_URL_LENGTH = 2083
MAX_SYMBOLS = 10000
MAX_PAGE_BYTES = 1048576
MAX_TOTAL_BYTES = 16777216
_SHANGHAI = timezone(timedelta(hours=8))
_ASSIGNMENT = re.compile(r'\s*v_((?:sh|sz|bj)[0-9]{6})="([^"\\\r\n]*)";\s*')
_CODE = re.compile(r"[A-Z][A-Z0-9_]{2,95}")


class TencentQuoteError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _utc(value: datetime) -> str:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise TencentQuoteError("TENCENT_QUOTE_CLOCK_INVALID")
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _time(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if _utc(parsed) != value:
            raise ValueError()
        return parsed
    except (AttributeError, ValueError, TypeError):
        raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID") from None


def _scope(symbols) -> tuple[str, ...]:
    if (type(symbols) not in {list, tuple} or not 1 <= len(symbols) <= MAX_SYMBOLS
            or any(type(item) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", item) is None for item in symbols)
            or len(set(symbols)) != len(symbols)):
        raise TencentQuoteError("TENCENT_QUOTE_SCOPE_INVALID")
    try:
        validate_personal_tencent_scope(symbols)
    except Exception:
        raise TencentQuoteError("TENCENT_QUOTE_SCOPE_INVALID") from None
    return tuple(symbols)


def _url(symbols: tuple[str, ...]) -> str:
    validate_personal_tencent_quote_endpoint(TENCENT_QUOTE_ENDPOINT)
    return TENCENT_QUOTE_ENDPOINT + "?" + urlencode({"q": ",".join(s[-2:].lower() + s[:6] for s in symbols)})


def _batches(symbols, size):
    if type(size) is not int or not 50 <= size <= 200:
        raise TencentQuoteError("TENCENT_QUOTE_LIMIT_INVALID")
    result, page = [], []
    for symbol in symbols:
        candidate = (*page, symbol)
        if page and (len(candidate) > size or len(_url(candidate)) > MAX_URL_LENGTH):
            result.append(tuple(page))
            page = []
        page.append(symbol)
    if page:
        result.append(tuple(page))
    return tuple(result)


def _decimal_text(value: str, *, multiplier=Decimal(1)) -> str | None:
    if type(value) is not str or len(value) > 40 or re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", value) is None:
        return None
    try:
        number = Decimal(value) * multiplier
        if not number.is_finite() or abs(number) > Decimal("1e18"):
            return None
        return format(number, "f")
    except InvalidOperation:
        return None


@dataclass(frozen=True)
class TencentQuotePage:
    index: int
    requested_symbols: tuple[str, ...]
    request_url: str
    observed_at_start: str
    observed_at_end: str
    http_status: int | None
    encoding: str
    raw_body: bytes
    error_code: str | None = None

    def record(self, *, include_raw=False):
        value = {"index": self.index, "requested_symbols": list(self.requested_symbols),
                 "request_url": self.request_url, "observed_at_start": self.observed_at_start,
                 "observed_at_end": self.observed_at_end, "http_status": self.http_status,
                 "encoding": self.encoding, "response_bytes": len(self.raw_body),
                 "body_sha256": hashlib.sha256(self.raw_body).hexdigest(), "error_code": self.error_code,
                 "body_complete": self.error_code is None}
        if include_raw:
            value["raw_body_base64"] = base64.b64encode(self.raw_body).decode("ascii")
        return value


@dataclass(frozen=True)
class TencentQuoteSnapshot:
    source_revision: str
    requested_symbols: tuple[str, ...]
    batch_size: int
    observed_at: str
    pages: tuple[TencentQuotePage, ...]
    rows: tuple[CatalogRow, ...]
    partitions: tuple[DirectoryPartition, ...]
    retrieved_count: int
    eligible_count: int
    complete: bool
    exclusion_reasons: tuple[tuple[str, int], ...]
    digest: str
    schema: str = SCHEMA
    provider_id: str = PROVIDER_ID
    source_identity: str = TENCENT_QUOTE_ENDPOINT
    market: str = MARKET
    source_as_of: None = None
    reported_total: None = None  # The quote endpoint reports no market/list total.

    def record(self, *, include_raw=False):
        return {"schema": self.schema, "provider_id": self.provider_id, "source_identity": self.source_identity,
                "market": self.market, "observed_at": self.observed_at, "source_as_of": None,
                "source_revision": self.source_revision, "requested_symbols": list(self.requested_symbols),
                "requested_count": len(self.requested_symbols), "reported_total": None,
                "batch_size": self.batch_size, "retrieved_count": self.retrieved_count,
                "eligible_count": self.eligible_count, "complete": self.complete, "digest": self.digest,
                "rows": [row.record() for row in self.rows], "partitions": [p.record() for p in self.partitions],
                "pages": [page.record(include_raw=include_raw) for page in self.pages],
                "exclusion_reasons": list(self.exclusion_reasons), "third_party_rights": "UNKNOWN",
                "coverage_scope": "EXPLICIT_REQUESTED_SYMBOLS_ONLY", "quote_input_kind": "SPOT_OBSERVATION",
                "complete_daily_bar": False, "paper_data_eligible": False, "execution_authority": False}


def _parse_page(page):
    if page.error_code is not None:
        return (), 0, ((page.error_code, 1),)
    if page.http_status != 200:
        return (), 0, (("TENCENT_QUOTE_HTTP_ERROR", 1),)
    try:
        text = page.raw_body.decode(page.encoding, errors="strict")
    except (UnicodeError, LookupError):
        return (), 0, (("TENCENT_QUOTE_ENCODING_INVALID", 1),)
    matches, position = [], 0
    while position < len(text):
        if not text[position:].strip():
            break
        match = _ASSIGNMENT.match(text, position)
        if match is None:
            return (), len(matches), (("TENCENT_QUOTE_FORMAT_INVALID", 1),)
        matches.append(match.groups())
        position = match.end()
    symbols = [ticker[2:] + "." + ticker[:2].upper() for ticker, _ in matches]
    duplicates = {s for s, count in Counter(symbols).items() if count > 1}
    unexpected = set(symbols) - set(page.requested_symbols)
    if unexpected or duplicates:
        issues = []
        if unexpected:
            issues.append(("TENCENT_QUOTE_UNEXPECTED_SYMBOL", len(unexpected)))
        if duplicates:
            issues.append(("TENCENT_QUOTE_DUPLICATE", len(duplicates)))
        return (), len(matches), tuple(sorted(issues))
    rows, reasons = [], Counter()
    from aq_next.data.four_board_spot_quotes import _row_identity_is_valid
    for (ticker, raw), symbol in zip(matches, symbols):
        fields = raw.split("~")
        if not 38 <= len(fields) <= 256 or fields[2] != symbol[:6]:
            reasons["TENCENT_QUOTE_ROW_INVALID"] += 1
            continue
        exchange, code = symbol[-2:], symbol[:6]
        board = ("BSE_MAIN" if exchange == "BJ" else "SH_STAR" if code.startswith(("688", "689"))
                 else "SZ_CHINEXT" if code.startswith(("300", "301", "302")) else f"{exchange}_MAIN")
        source_time = None
        try:
            if re.fullmatch(r"[0-9]{14}", fields[30]) is None:
                raise ValueError()
            source_time = _utc(datetime.strptime(fields[30], "%Y%m%d%H%M%S").replace(tzinfo=_SHANGHAI))
        except ValueError:
            reasons["TENCENT_QUOTE_TIME_INVALID"] += 1
        price = _decimal_text(fields[3])
        amount = _decimal_text(fields[37], multiplier=Decimal(10000))
        if price is None or amount is None:
            reasons["TENCENT_QUOTE_VALUE_INVALID"] += 1
        row = CatalogRow(code, symbol, f"CN.{exchange}.{code}", fields[1], board, price, amount, source_time)
        if not _row_identity_is_valid(row):
            reasons["TENCENT_QUOTE_ROW_INVALID"] += 1
            continue
        rows.append(row)
    missing = set(page.requested_symbols) - {row.symbol for row in rows}
    if missing:
        reasons["TENCENT_QUOTE_MISSING"] += len(missing)
    return tuple(rows), len(matches), tuple(sorted(reasons.items()))


def _snapshot(symbols, revision, batch_size, pages, observed_at):
    symbols = _scope(symbols)
    batches = _batches(symbols, batch_size)
    if (type(revision) is not str or re.fullmatch(r"dsr_[0-9a-f]{32}", revision) is None
            or type(pages) is not tuple or len(pages) != len(batches)):
        raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID")
    observed = _time(observed_at)
    rows, partitions, reasons = [], [], Counter()
    previous, total_bytes, raw_count = None, 0, 0
    for index, (page, expected) in enumerate(zip(pages, batches)):
        if (type(page) is not TencentQuotePage or page.index != index or page.requested_symbols != expected
                or page.request_url != _url(expected) or len(page.request_url) > MAX_URL_LENGTH
                or type(page.raw_body) is not bytes or len(page.raw_body) > MAX_PAGE_BYTES
                or type(page.encoding) is not str or page.encoding not in {"gb18030", "gbk", "utf-8"}
                or (page.http_status is not None and (type(page.http_status) is not int or not 100 <= page.http_status <= 599))
                or (page.error_code is not None and (type(page.error_code) is not str or _CODE.fullmatch(page.error_code) is None))):
            raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID")
        start, end = _time(page.observed_at_start), _time(page.observed_at_end)
        if start > end or end > observed or (previous is not None and start < previous):
            raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID")
        previous = end
        total_bytes += len(page.raw_body)
        if total_bytes > MAX_TOTAL_BYTES:
            raise TencentQuoteError("TENCENT_QUOTE_RESPONSE_LIMIT")
        page_rows, count, issues = _parse_page(page)
        rows.extend(page_rows)
        raw_count += count
        reasons.update(dict(issues))
        complete = not issues and len(page_rows) == len(expected)
        coverage = "SOURCE_COMPLETE" if complete else ("SOURCE_PARTIAL:" if page_rows else "SOURCE_UNAVAILABLE:") + (issues[0][0] if issues else "TENCENT_QUOTE_MISSING")
        partitions.append(DirectoryPartition(f"TENCENT_PAGE_{index:04d}", PROVIDER_ID, "SPOT_QUOTES", page.request_url,
            page.observed_at_end, None, count, len(page_rows), sum(n for _, n in issues), issues, coverage))
    value = TencentQuoteSnapshot(revision, symbols, batch_size, observed_at, pages,
        tuple(sorted(rows, key=lambda row: row.symbol)), tuple(partitions), raw_count, len(rows),
        all(p.coverage_basis == "SOURCE_COMPLETE" for p in partitions), tuple(sorted(reasons.items())), "")
    body = json.dumps(value.record(), ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    return replace(value, digest=hashlib.sha256(body.encode("utf-8")).hexdigest())


def validate_tencent_quote_snapshot(snapshot) -> tuple[DirectoryPartition, ...]:
    if type(snapshot) is not TencentQuoteSnapshot:
        raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID")
    expected = _snapshot(snapshot.requested_symbols, snapshot.source_revision, snapshot.batch_size,
                         snapshot.pages, snapshot.observed_at)
    if expected != snapshot:
        raise TencentQuoteError("TENCENT_QUOTE_SNAPSHOT_INVALID")
    return snapshot.partitions


def inspect_tencent_quote_snapshot(snapshot) -> dict[str, Any]:
    validate_tencent_quote_snapshot(snapshot)
    value = snapshot.record()
    value["source_time_min"] = min((r.source_as_of for r in snapshot.rows if r.source_as_of), default=None)
    value["source_time_max"] = max((r.source_as_of for r in snapshot.rows if r.source_as_of), default=None)
    return value


def _http_page_worker(connection, url, timeout_seconds, maximum):
    from aq_next.data.analysis_akshare_worker import _send, _receive
    import requests
    status, body, encoding, error = None, bytearray(), "gb18030", None
    try:
        _send(connection, ("BEGIN", None))
        if _receive(connection) != "BEGIN_ACK":
            return
        with requests.Session() as session:
            session.trust_env = False
            with session.get(url, headers={"Accept-Encoding": "identity"}, timeout=timeout_seconds,
                             allow_redirects=False, stream=True) as response:
                status = response.status_code
                content_type = response.headers.get("Content-Type", "")
                charset = re.search(r"charset\s*=\s*[\"']?([A-Za-z0-9_-]+)", content_type, re.I)
                if charset:
                    encoding = charset.group(1).lower().replace("utf8", "utf-8")
                if encoding not in {"gb18030", "gbk", "utf-8"}:
                    encoding, error = "gb18030", "TENCENT_QUOTE_ENCODING_INVALID"
                if response.headers.get("Content-Encoding", "identity").lower() not in {"", "identity"}:
                    error = "TENCENT_QUOTE_ENCODING_INVALID"
                if 300 <= status < 400:
                    error = "TENCENT_QUOTE_REDIRECT_REJECTED"
                for chunk in response.raw.stream(4096, decode_content=False):
                    if len(body) + len(chunk) > maximum:
                        body.extend(chunk[:maximum - len(body)])
                        error = "TENCENT_QUOTE_RESPONSE_LIMIT"
                        break
                    body.extend(chunk)
        _send(connection, ("RESULT", (status, bytes(body), encoding, error)))
    except BaseException:
        try:
            _send(connection, ("RESULT", (status, bytes(body), encoding, "TENCENT_QUOTE_TRANSPORT_FAILED")))
        except (OSError, EOFError):
            pass
    finally:
        connection.close()


def _fetch_page(url, *, timeout_seconds, max_response_bytes, deadline_monotonic, assert_current,
                _worker_target=_http_page_worker):
    # Reuse the existing bounded IPC receiver: a partial frame cannot pin the
    # parent in recv(). Only the disposable child opens HTTP.
    from aq_next.data.analysis_akshare_worker import _send, _read_messages
    page_deadline = min(deadline_monotonic, time.monotonic() + timeout_seconds)
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker_target, args=(child, url, timeout_seconds, max_response_bytes),
                              daemon=True, name="aq-tencent-quote-page")
    messages = Queue(maxsize=4)
    receiver = Thread(target=_read_messages, args=(parent, messages), daemon=True, name="aq-tencent-quote-ipc")
    started = receiving = admitted = False
    try:
        process.start()
        started = True
        child.close()
        receiver.start()
        receiving = True
        while True:
            remaining = page_deadline - time.monotonic()
            if remaining <= 0:
                raise TencentQuoteError("TENCENT_QUOTE_DEADLINE" if time.monotonic() >= deadline_monotonic
                                        else "TENCENT_QUOTE_PAGE_TIMEOUT")
            try:
                kind, value = messages.get(timeout=min(remaining, 0.05))
            except Empty:
                continue
            if kind == "BEGIN" and not admitted:
                assert_current()
                if time.monotonic() >= page_deadline:
                    raise TencentQuoteError("TENCENT_QUOTE_PAGE_TIMEOUT")
                _send(parent, "BEGIN_ACK")
                admitted = True
            elif kind == "RESULT" and admitted:
                assert_current()
                return value
            else:
                raise TencentQuoteError("TENCENT_QUOTE_WORKER_FAILED")
    finally:
        child.close()
        if started:
            if process.is_alive():
                process.terminate()
            process.join(timeout=0.5)
            if process.is_alive():
                process.kill()
                process.join(timeout=0.5)
        live = started and process.is_alive()
        if not live:
            process.close()
        if receiving:
            receiver.join(timeout=0.5)
        parent.close()
        if receiving and receiver.is_alive():
            receiver.join(timeout=0.5)
        if live or (receiving and receiver.is_alive()):
            raise TencentQuoteError("TENCENT_QUOTE_REAP_FAILED")


class TencentSpotQuoteProvider:
    provider_id = PROVIDER_ID

    def __init__(self, symbols, *, source_revision: str, assert_current: Callable[[], Any], clock=None,
                 batch_size=150, deadline_seconds=45.0, page_timeout_seconds=5.0,
                 max_response_bytes=MAX_PAGE_BYTES, max_total_response_bytes=MAX_TOTAL_BYTES,
                 _monotonic=time.monotonic, _page_fetch=None):
        self._symbols = _scope(symbols)
        self._batches = _batches(self._symbols, batch_size)
        if (not callable(assert_current) or type(source_revision) is not str
                or re.fullmatch(r"dsr_[0-9a-f]{32}", source_revision) is None):
            raise TencentQuoteError("TENCENT_QUOTE_POLICY_BINDING_INVALID")
        if (type(deadline_seconds) not in {int, float} or not 0 < deadline_seconds <= 60
                or type(page_timeout_seconds) not in {int, float} or not 0 < page_timeout_seconds <= 10
                or type(max_response_bytes) is not int or not 1 <= max_response_bytes <= MAX_PAGE_BYTES
                or type(max_total_response_bytes) is not int or not 1 <= max_total_response_bytes <= MAX_TOTAL_BYTES):
            raise TencentQuoteError("TENCENT_QUOTE_LIMIT_INVALID")
        self._source_revision = source_revision
        self._assert_current = assert_current
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._monotonic, self._page_fetch = _monotonic, _page_fetch or _fetch_page
        self._batch_size, self._deadline_seconds = batch_size, float(deadline_seconds)
        self._page_timeout = float(page_timeout_seconds)
        self._page_bytes, self._total_bytes = max_response_bytes, max_total_response_bytes

    @property
    def source_revision(self):
        return self._source_revision

    def inspect(self):
        return {"provider_id": PROVIDER_ID, "schema": SCHEMA, "source_identity": TENCENT_QUOTE_ENDPOINT,
                "source_revision": self.source_revision, "requested_count": len(self._symbols),
                "page_count": len(self._batches), "batch_size": self._batch_size, "max_url_length": MAX_URL_LENGTH,
                "deadline_seconds": self._deadline_seconds, "page_timeout_seconds": self._page_timeout,
                "max_response_bytes": self._page_bytes, "max_total_response_bytes": self._total_bytes,
                "deadline_scope": "KILLABLE_NETWORK_WAIT_AND_PAGE_SCHEDULING_PLUS_BOUNDED_REAP",
                "owner_callback_preemptible": False, "third_party_rights": "UNKNOWN",
                "complete_daily_bar": False, "paper_data_eligible": False, "execution_authority": False}

    def _current(self):
        try:
            self._assert_current()
        except Exception:
            raise TencentQuoteError("TENCENT_QUOTE_POLICY_REVOKED") from None

    def fetch_directory(self) -> TencentQuoteSnapshot:
        deadline = self._monotonic() + self._deadline_seconds
        pages, used, stopped = [], 0, None
        for index, symbols in enumerate(self._batches):
            self._current()
            start = _utc(self._clock())
            url = _url(symbols)
            status, body, encoding, error = None, b"", "gb18030", stopped
            remaining = deadline - self._monotonic()
            maximum = min(self._page_bytes, self._total_bytes - used)
            if remaining <= 0:
                error = stopped = "TENCENT_QUOTE_DEADLINE"
            elif maximum <= 0:
                error = stopped = "TENCENT_QUOTE_RESPONSE_LIMIT"
            if error is None:
                try:
                    value = self._page_fetch(url, timeout_seconds=min(self._page_timeout, remaining),
                        max_response_bytes=maximum, deadline_monotonic=deadline, assert_current=self._current)
                    self._current()
                    if (type(value) is not tuple or len(value) != 4 or type(value[1]) is not bytes
                            or len(value[1]) > maximum):
                        raise TencentQuoteError("TENCENT_QUOTE_RESPONSE_INVALID")
                    status, body, encoding, error = value
                except TencentQuoteError as exc:
                    if exc.code in {"TENCENT_QUOTE_POLICY_REVOKED", "TENCENT_QUOTE_REAP_FAILED"}:
                        raise
                    error = exc.code
                except Exception:
                    error = "TENCENT_QUOTE_TRANSPORT_FAILED"
                if self._monotonic() >= deadline:
                    error = stopped = "TENCENT_QUOTE_DEADLINE"
                if error == "TENCENT_QUOTE_RESPONSE_LIMIT":
                    stopped = error
            used += len(body)
            pages.append(TencentQuotePage(index, symbols, url, start, _utc(self._clock()), status, encoding, body, error))
        self._current()
        return _snapshot(self._symbols, self.source_revision, self._batch_size, tuple(pages), _utc(self._clock()))
