"""Bounded public news search. Results are untrusted metadata for observation."""
from __future__ import annotations

from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from contextlib import nullcontext
from contextvars import ContextVar
from datetime import date, datetime, timedelta, timezone
from hashlib import sha256
from html import unescape
from http.client import HTTPException
import json
import logging
import os
import sqlite3
import re
from threading import BoundedSemaphore, Event, Lock
from time import monotonic
from urllib.error import HTTPError
from urllib.parse import parse_qsl, urlencode, urlsplit
from urllib.request import Request, build_opener
from uuid import uuid4

from aq_next.data.eastmoney_content_observation import _NoRedirect
from aq_next.data.equity_disclosures import DisclosureCoverageError
from aq_next.data.free_market_data import FreeMarketDataError, _validated_symbol_scope
from aq_next.data.snapshots import SnapshotImportError
from aq_next.paper_resource_close import PaperCloseError
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_cut_authority import ProfileCutAuthorityError
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.persistence.repository import encode
from aq_next.runtime_paths import user_data_dir


PUBLIC_STOCK_NEWS_MAX_SYMBOLS = 16
_SYMBOLS_PER_BATCH = 3
_STOCK_SYMBOL = re.compile(r"[0-9]{6}\.(?:SH|SZ|BJ)")
_SHANGHAI = timezone(timedelta(hours=8))
_MAX_SEARCH_BYTES = 256 * 1024
_OFFICIAL_HOSTS = ("cninfo.com.cn", "szse.cn", "sse.com.cn", "bse.cn")


_NEWS_TIMEOUT_SECONDS = 30
_MAX_ACTIVE_SOURCE_LANES = 6
_SOURCE_POOL = ThreadPoolExecutor(max_workers=_MAX_ACTIVE_SOURCE_LANES, thread_name_prefix="stock-news")
_SOURCE_SLOTS = BoundedSemaphore(_MAX_ACTIVE_SOURCE_LANES)


_NEWS_DIAGNOSTIC = ContextVar("public_stock_news_diagnostic", default=None)
_DIAGNOSTIC_LOCK = Lock()
_DIAGNOSTIC_FILE_LIMIT = 256 * 1024
_STABLE_CODE = re.compile(r"[A-Z][A-Z0-9_]{1,95}")
_ADMISSION_ERRORS = (PaperCloseError, ProfileCutAuthorityError, ProfileLeaseError, PermissionError)
_STORAGE_ERRORS = (SnapshotImportError, sqlite3.Error, OSError)
_BOOTSTRAP_ADMISSION_CODES = {
    "PAPER_BOOTSTRAP_CLOSED", "PAPER_BOOTSTRAP_LEASE_PROFILE_MISMATCH",
    "PROFILE_TRANSFER_PENDING", "PROFILE_TRANSFER_SOURCE_RETIRED",
    "PROFILE_TRANSFER_TARGET_PENDING", "PROFILE_TRANSFER_STATE_INVALID",
}
_ARCHIVE_STAGES = {
    "record_unqualified_source_attempt": "ARCHIVE_WRITE",
    "store_disclosure_receipt": "ARCHIVE_WRITE",
    "store_disclosure_artifact": "ARCHIVE_WRITE",
    "read_unqualified_source_attempt": "ARCHIVE_READ",
    "_read_notice_payload": "ARCHIVE_READ",
    "load_disclosure_artifact": "ARCHIVE_READ",
}


# These refusals are scoped to one public issuer query or its own receipt.
# Store ownership, lease and unclassified integrity failures remain fatal.
_CNINFO_ATTEMPT_REFUSALS = {
    "SOURCE_ATTEMPT_INVALID", "SOURCE_ATTEMPT_UNAVAILABLE",
    "SOURCE_ATTEMPT_ARTIFACT_UNAVAILABLE", "CNINFO_QUERY_IDENTITY_MISMATCH",
    "CNINFO_RESPONSE_TOO_LARGE", "CNINFO_RECORD_LIMIT_EXCEEDED",
    "CNINFO_PUBLIC_QUERY_INVALID", "CNINFO_WINDOW_LIMIT_EXCEEDED",
    "CNINFO_SOURCE_TIME_INVALID", "CNINFO_SCOPE_UNSUPPORTED",
}


class _InvalidNewsRequest(ValueError):
    code = "STOCK_NEWS_QUERY_INVALID"


def _bootstrap_admission_code(exc):
    from aq_next.paper_bootstrap import BootstrapApplicationError

    if isinstance(exc, BootstrapApplicationError) and exc.code in _BOOTSTRAP_ADMISSION_CODES:
        return exc.code
    return None


def _fault_stage(exc, default):
    # Only recognize the original archive call sites. Never record frames,
    # paths, exception arguments, or provider-supplied text.
    frame = exc.__traceback__
    while frame is not None:
        if frame.tb_frame.f_globals.get("__name__") in {
            "aq_next.data.cninfo_disclosure_adapter", "aq_next.data.equity_disclosures",
            "aq_next.data.snapshots",
        }:
            stage = _ARCHIVE_STAGES.get(frame.tb_frame.f_code.co_name)
            if stage is not None:
                return stage
        frame = frame.tb_next
    if isinstance(exc, DisclosureCoverageError):
        if exc.location.startswith("archive."):
            return "ARCHIVE_VALIDATION"
        if exc.location.startswith("public_query"):
            return "SOURCE_QUERY_VALIDATION"
    if isinstance(exc, _ADMISSION_ERRORS) or _bootstrap_admission_code(exc):
        return "ADMISSION"
    if isinstance(exc, _InvalidNewsRequest):
        return "REQUEST_VALIDATION"
    return default


def _failure_code(exc, stage):
    if isinstance(exc, _InvalidNewsRequest):
        return 422, exc.code
    if isinstance(exc, _ADMISSION_ERRORS) or _bootstrap_admission_code(exc):
        return 503, "NEWS_SEARCH_ADMISSION_REFUSED"
    if isinstance(exc, PathGuardError) or (stage.startswith("ARCHIVE") and isinstance(exc, DisclosureCoverageError)):
        return 503, "NEWS_SEARCH_ARCHIVE_INTEGRITY_REFUSED"
    if stage.startswith("ARCHIVE") or isinstance(exc, _STORAGE_ERRORS):
        return 503, "NEWS_SEARCH_STORAGE_UNAVAILABLE"
    if stage == "SERIALIZE_RESPONSE":
        return 500, "NEWS_SEARCH_SERIALIZATION_FAILED"
    return 500, "NEWS_SEARCH_FAILED"


def _exception_summary(exc):
    if exc is None:
        return None, None
    name = type(exc).__name__
    if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", name) is None:
        name = "Exception"
    if isinstance(exc, (DisclosureCoverageError, SnapshotImportError, PaperCloseError,
                        ProfileCutAuthorityError, ProfileLeaseError)):
        code = exc.code
        if type(code) is str and _STABLE_CODE.fullmatch(code):
            return name, code
    if code := _bootstrap_admission_code(exc):
        return name, code
    if isinstance(exc, HTTPError) and type(exc.code) is int and 100 <= exc.code <= 599:
        return name, f"HTTP {exc.code}"
    if isinstance(exc, OSError) and type(exc.errno) is int and 0 <= exc.errno <= 65535:
        return name, f"errno {exc.errno}"
    if isinstance(exc, UnicodeError):
        return name, "Invalid Unicode encoding"
    if isinstance(exc, KeyError):
        return name, "Required key missing"
    if isinstance(exc, TimeoutError):
        return name, "Transport deadline exceeded"
    return name, "Exception details withheld"


class _NewsDiagnostic:
    def __init__(self, *, strict_source_integrity=False):
        self.strict_source_integrity = strict_source_integrity
        self.reference = uuid4().hex
        self.events = []
        self.faults = {}
        self.lock = Lock()
        self.closed = False

    def record(self, stage, *, provider=None, symbol=None, reason=None, exc=None, fatal=False, response_fault=False):
        with self.lock:
            outcome = None
            if fatal:
                if id(exc) in self.faults:
                    return self.faults[id(exc)]
                stage = _fault_stage(exc, stage)
                outcome = self.faults[id(exc)] = _failure_code(exc, stage)
                _, reason = outcome
            if not self.closed or response_fault:
                name, summary = _exception_summary(exc)
                event = {
                    "stage": stage, "provider": provider, "symbol": symbol, "code": reason,
                    "exception_type": name, "summary": summary, "fatal": fatal,
                }
                if exc is not None and exc.__cause__ is not None:
                    event["cause_type"], event["cause_summary"] = _exception_summary(exc.__cause__)
                self.events.append(event)
            return outcome

    def finish(self):
        with self.lock:
            self.closed = True
            return self.events


def _persist_diagnostic(profile_root, reference, status, events):
    # Separate host diagnostics from the account and its evidence archive.
    directory = user_data_dir().absolute() / "diagnostics"
    profile_key = sha256(os.fsencode(profile_root)).hexdigest()[:16]
    path = directory / f"public-stock-news-{profile_key}-{os.getpid()}.jsonl"
    row = {"schema": "AQN-PUBLIC-STOCK-NEWS-DIAGNOSTIC/1", "diagnostic_id": reference,
           "observed_at": _now().isoformat(), "http_status": status, "events": events}
    line = (json.dumps(row, ensure_ascii=True, allow_nan=False) + "\n").encode("ascii")
    with _DIAGNOSTIC_LOCK:
        assert_owned_directory(directory, allow_missing=True)
        directory.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(directory)
        existing = assert_regular_owned_file(path, allow_missing=True)
        if existing is not None and existing.st_size + len(line) > _DIAGNOSTIC_FILE_LIMIT:
            previous = path.with_suffix(".previous.jsonl")
            assert_regular_owned_file(previous, allow_missing=True)
            path.replace(previous)
        with path.open("ab") as stream:
            stream.write(line)
            stream.flush()
            os.fsync(stream.fileno())


def _save_diagnostic(profile_root, diagnostic, http_status=None):
    events = diagnostic.finish()
    if not events:
        return True
    try:
        _persist_diagnostic(profile_root, diagnostic.reference, http_status, events)
    except (OSError, PathGuardError) as exc:
        name, summary = _exception_summary(exc)
        logging.getLogger(__name__).error("PUBLIC_STOCK_NEWS_DIAGNOSTIC %s", json.dumps({
            "diagnostic_id": diagnostic.reference, "events": events,
            "stage": "DIAGNOSTIC_WRITE", "exception_type": name, "summary": summary,
        }, ensure_ascii=True))
        return False
    return True


def public_stock_news_http_response(workbench, payload):
    """Return public JSON and retain bounded, sanitized diagnostics for this command."""
    diagnostic = _NewsDiagnostic(strict_source_integrity=True)
    token = _NEWS_DIAGNOSTIC.set(diagnostic)
    stage = "COMMAND"
    try:
        result = workbench.execute("public_stock_news", payload)
        stage = "SERIALIZE_RESPONSE"
        source_events = diagnostic.finish()
        result = encode(result)
        if source_events:
            result["diagnostic_id"] = diagnostic.reference
        response = json.dumps(result, ensure_ascii=False, allow_nan=False).encode("utf-8")
        status = 200
    except Exception as exc:
        status, code = diagnostic.record(stage, exc=exc, fatal=True, response_fault=True)
        response = {"error": code, "code": code, "diagnostic_id": diagnostic.reference}
    finally:
        _NEWS_DIAGNOSTIC.reset(token)

    if not _save_diagnostic(workbench.root, diagnostic, status) and status == 200:
        code = "NEWS_SEARCH_DIAGNOSTIC_STORAGE_UNAVAILABLE"
        return 503, {"error": code, "code": code, "diagnostic_id": diagnostic.reference}
    return status, response


class _NewsDeadlineReached(Exception):
    """The source passed the deadline for its originating search."""


def _now():
    return datetime.now(timezone.utc)


def _title(value):
    if type(value) is not str or len(value) > 2048:
        return ""
    return " ".join(re.sub(r"<[^>]*>", "", unescape(value)).split())


def _url(value):
    if (type(value) is not str or not 0 < len(value) <= 4096 or "\\" in value
            or any(char.isspace() or ord(char) < 32 for char in value)):
        return None
    try:
        parts = urlsplit(value)
        if (parts.scheme in {"https", "http"} and parts.hostname and parts.username is None
                and parts.password is None and (parts.port is None or 1 <= parts.port <= 65535)):
            return parts
    except ValueError:
        pass
    return None


def _publication_date(value):
    if type(value) is not str or not re.fullmatch(
        r"\d{4}-\d{2}-\d{2}(?:[ T]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:\d{2})?)?", value,
    ):
        return None
    try:
        return date.fromisoformat(value[:10]).isoformat()
    except ValueError:
        return None


def _item(symbol, channel, title, link, observed_at, *, publication=None, publisher=None, receipt=None):
    url, title = _url(link), _title(title)
    if not title or url is None:
        return None
    code, exchange = symbol.split(".")
    instrument = f"CN.{exchange}.{code}"
    if channel == "CNINFO":
        kind, relevance = "OFFICIAL_ANNOUNCEMENT", "ISSUER_CODE_MATCH"
    else:
        official = any(url.hostname == host or url.hostname.endswith("." + host) for host in _OFFICIAL_HOSTS)
        kind = "OFFICIAL_LINK" if official else "MEDIA"
        title_matches = re.search(
            rf"(?<![0-9]){code}(?![0-9])", title,
        )
        relevance = "TITLE_MATCH" if title_matches else "SEARCH_QUERY_MATCH_ONLY"
    pairs = sorted((k, v) for k, v in parse_qsl(url.query)
                   if not k.lower().startswith("utm_") and k.lower() not in {"gclid", "fbclid", "spm"})
    # Keep the source-reported link itself. Only the deduplication key drops tracking.
    host = url.hostname.removeprefix("www.")
    if host.endswith(".eastmoney.com") and re.fullmatch(r"/a/[0-9]+.html", url.path):
        host = "eastmoney.com"
    key = (host, url.port if url.port not in {80, 443} else None,
           url.path.rstrip("/") or "/", pairs)
    return {
        "evidence_id": "stock-news:sha256:" + sha256(json.dumps(key).encode()).hexdigest(),
        "symbol": symbol, "instrument_id": instrument, "kind": kind, "title": title,
        "source_url": link, "source_host": url.hostname, "reported_publisher": _title(publisher) or None,
        "publication_date": publication, "publication_date_status": (
            "OFFICIAL_SOURCE_LABEL" if publication and channel == "CNINFO"
            else "INDEX_REPORTED" if publication else "UNKNOWN"
        ),
        "observed_at": observed_at, "relevance": relevance, "found_via": [channel],
        "notice_receipt_ref": receipt, "body_status": "NOT_FETCHED",
        "source_link_status": "OFFICIAL_DOCUMENT" if channel == "CNINFO" else "INDEX_LINK",
    }


def _deduplicate(items):
    result, by_link, by_title = [], {}, {}
    for item in items:
        link = item["symbol"], item["evidence_id"]
        headline = re.sub(r"[\W_]+", "", item["title"]).casefold()
        group = by_title.setdefault((item["symbol"], item["kind"], headline), [])
        duplicate = by_link.get(link)
        if duplicate is None and len(headline) >= 12:
            duplicate = next((other for other in group if (
                item["publication_date"] is None or other["publication_date"] is None
                or other["publication_date"] == item["publication_date"]
            )), None)
        if duplicate is None:
            group.append(item)
            result.append(item)
            by_link[link] = item
        else:
            by_link[link] = duplicate
            duplicate["found_via"] = list(dict.fromkeys(duplicate["found_via"] + item["found_via"]))
    return result


def _searxng(symbol, days, deadline, *, assert_current=None, report_error=None):
    endpoint = os.environ.get("AQ_NEXT_SEARXNG_URL")
    if not endpoint:
        return "NOT_CONFIGURED", "WEB_SEARCH_NOT_CONFIGURED", []
    url = _url(endpoint)
    if (url is None or url.query or url.fragment or url.path.rstrip("/") != "/search"
            or (url.scheme != "https" and url.hostname not in {"localhost", "127.0.0.1", "::1"})):
        return "UNAVAILABLE", "WEB_SEARCH_CONFIG_INVALID", []
    remaining = deadline - monotonic()
    if remaining <= 0:
        return "UNAVAILABLE", "NEWS_SEARCH_TIME_LIMIT", []
    query = urlencode({
        "q": symbol[:6], "format": "json",
        "categories": "news", "language": "zh-CN",
        "time_range": "day" if days == 1 else "week" if days <= 7 else "month",
    })
    request = Request(endpoint + "?" + query, headers={"Accept": "application/json"})
    if assert_current is not None:
        assert_current()
    remaining = deadline - monotonic()
    if remaining <= 0:
        return "UNAVAILABLE", "NEWS_SEARCH_TIME_LIMIT", []
    try:
        with build_opener(_NoRedirect()).open(request, timeout=min(remaining, 3)) as response:
            raw = bytearray()
            while len(raw) <= _MAX_SEARCH_BYTES and monotonic() < deadline:
                chunk = response.read1(min(65536, _MAX_SEARCH_BYTES + 1 - len(raw)))
                if not chunk:
                    break
                raw.extend(chunk)
    except HTTPError as exc:
        exc.close()
        code = f"WEB_SEARCH_HTTP_{exc.code}"
        if report_error is not None:
            report_error("SOURCE_TRANSPORT", code, exc)
        return "UNAVAILABLE", code, []
    except (OSError, HTTPException) as exc:
        if report_error is not None:
            report_error("SOURCE_TRANSPORT", "WEB_SEARCH_NETWORK_FAILURE", exc)
        return "UNAVAILABLE", "WEB_SEARCH_NETWORK_FAILURE", []
    observed = _now().isoformat()
    if monotonic() >= deadline:
        return "UNAVAILABLE", "NEWS_SEARCH_TIME_LIMIT", []
    try:
        if len(raw) > _MAX_SEARCH_BYTES:
            raise ValueError
        data = json.loads(raw)
        rows = data.get("results") if type(data) is dict else None
        if type(rows) is not list:
            raise ValueError
    except (ValueError, RecursionError) as exc:
        if report_error is not None:
            report_error("SOURCE_DECODE", "WEB_SEARCH_RESPONSE_INVALID", exc)
        return "UNAVAILABLE", "WEB_SEARCH_RESPONSE_INVALID", []
    items = [_item(symbol, "SEARXNG", row.get("title"), row.get("url"), observed)
             for row in rows[:30] if type(row) is dict]
    items = [item for item in items if item is not None]
    if data.get("unresponsive_engines") or (rows and not items):
        return "PARTIAL", "WEB_SEARCH_RESULTS_INCOMPLETE", items
    return ("OBSERVED" if items else "EMPTY"), None, items


def observe_public_stock_news(payload, *, notice_query, media_query, assert_current, source_scope=None):
    if type(payload) is not dict or not {"symbols"} <= set(payload) <= {"symbols", "days"}:
        raise _InvalidNewsRequest("STOCK_NEWS_QUERY_INVALID")
    symbols, days = payload["symbols"], payload.get("days", 30)
    if (type(symbols) is not list or not 1 <= len(symbols) <= PUBLIC_STOCK_NEWS_MAX_SYMBOLS
            or any(type(symbol) is not str or _STOCK_SYMBOL.fullmatch(symbol) is None for symbol in symbols)
            or type(days) is not int or not 1 <= days <= 30):
        raise _InvalidNewsRequest("STOCK_NEWS_QUERY_INVALID")
    try:
        identities = _validated_symbol_scope(symbols)
    except FreeMarketDataError:
        raise _InvalidNewsRequest("STOCK_NEWS_QUERY_INVALID") from None
    end = _now()
    local_day = end.astimezone(_SHANGHAI).date()
    start = datetime.combine(local_day - timedelta(days=days - 1), datetime.min.time(), _SHANGHAI)
    deadline = monotonic() + _NEWS_TIMEOUT_SECONDS
    cancelled = Event()
    result_lock = Lock()
    completed = {}
    diagnostic = _NEWS_DIAGNOSTIC.get()
    strict_source_integrity = diagnostic is not None and diagnostic.strict_source_integrity

    def check_deadline():
        if cancelled.is_set() or monotonic() >= deadline:
            raise _NewsDeadlineReached

    def check_source_current():
        check_deadline()
        assert_current()
        # Host or lease checks may have waited across the search deadline.
        check_deadline()

    def source_call(provider, symbol, call, *args, **kwargs):
        try:
            return call(*args, **kwargs)
        except _NewsDeadlineReached:
            raise
        except Exception as exc:
            if diagnostic is not None:
                diagnostic.record("SOURCE_QUERY", provider=provider, symbol=symbol, exc=exc, fatal=True)
            raise

    def collect_media(symbol, instrument):
        media = source_call("EASTMONEY_MEDIA", symbol, media_query, instrument,
                            deadline_monotonic=deadline, assert_current=check_source_current)
        if media["failure_code"] == "PUBLIC_CONTENT_REQUEST_IDENTITY_CHANGED":
            if strict_source_integrity:
                raise DisclosureCoverageError("PUBLIC_CONTENT_REQUEST_IDENTITY_CHANGED", "public_query",
                                              "observed identity differs from the request")
            return "UNAVAILABLE", media["failure_code"], [], {}
        items = []
        for row in media["records"]:
            day = _publication_date(row["date"])
            if day is not None and not start.date().isoformat() <= day <= local_day.isoformat():
                continue
            item = _item(symbol, "EASTMONEY_MEDIA", row["title"], row["url"],
                         media["observed_at"], publication=day, publisher=row["mediaName"])
            if item is not None:
                items.append(item)
        failure = media["failure_code"]
        status = "UNAVAILABLE" if failure else "OBSERVED" if items else "EMPTY"
        return status, failure, items, {"http_status": media["http_status"], "observed_at": media["observed_at"]}

    def collect_web(symbol, _instrument):
        def report_error(stage, code, exc):
            check_deadline()
            if diagnostic is not None:
                diagnostic.record(stage, provider="SEARXNG", symbol=symbol, reason=code, exc=exc)

        status, reason, items = _searxng(symbol, days, deadline, assert_current=check_source_current,
                                         report_error=report_error)
        return status, reason, items, {}

    def collect_notices(symbol, instrument):
        if symbol.endswith(".BJ"):
            return "UNAVAILABLE", "CNINFO_SCOPE_UNSUPPORTED", [], {}
        try:
            notice = notice_query(
                {"instrument_id": instrument, "start_at": start.isoformat(), "end_at": end.isoformat()},
                deadline_monotonic=deadline, assert_current=check_source_current,
                assert_wait_current=check_source_current,
            )
        except _NewsDeadlineReached:
            raise
        except Exception as exc:
            isolated = (not strict_source_integrity and isinstance(exc, DisclosureCoverageError)
                        and exc.code in _CNINFO_ATTEMPT_REFUSALS)
            if isolated:
                check_source_current()
            if diagnostic is not None:
                diagnostic.record(_fault_stage(exc, "SOURCE_QUERY"), provider="CNINFO", symbol=symbol,
                                  reason=exc.code if isolated else None, exc=exc, fatal=not isolated)
            if isolated:
                return "UNAVAILABLE", exc.code, [], {}
            raise
        items = []
        for row in notice["records"]:
            if row["source_security_code"] != symbol[:6] or set(row["issues"]).intersection({
                "SOURCE_ISSUER_MISMATCH", "OUTSIDE_REQUEST_WINDOW", "SOURCE_TIME_AFTER_CUTOFF",
                "SOURCE_TIME_AFTER_OBSERVATION",
            }):
                continue
            item = _item(symbol, "CNINFO", row["title"], row["document_url"], row["observed_at"],
                         publication=_publication_date(row["published_date"]),
                         publisher=row["source_security_name"], receipt=notice["receipt_ref"])
            if item is not None:
                items.append(item)
        status = notice["data_status"]
        incomplete = status not in {"OBSERVED", "EMPTY_OBSERVATION"}
        return status, notice["attempt_status"] if incomplete else None, items, {
            "notice_receipt_ref": notice["receipt_ref"], "observed_at": notice["observed_at"],
            "anomalies": notice["anomalies"],
        }

    collectors = {"EASTMONEY_MEDIA": collect_media, "SEARXNG": collect_web, "CNINFO": collect_notices}
    scope = source_scope or nullcontext

    def collect_source(provider, collect):
        # Serialize requests to this provider while other providers proceed.
        # A result completed before a later symbol stalls stays in this request.
        symbol = None
        stage = "ADMISSION"
        try:
            for offset in range(0, len(symbols), _SYMBOLS_PER_BATCH):
                if cancelled.is_set() or monotonic() >= deadline:
                    return
                end = offset + _SYMBOLS_PER_BATCH
                symbol, stage = symbols[offset], "ADMISSION"
                with scope():
                    for symbol, (code, exchange) in zip(symbols[offset:end], identities[offset:end]):
                        stage = "ADMISSION"
                        check_source_current()
                        stage = "PROJECT_SOURCE"
                        value = collect(symbol, f"CN.{exchange}.{code}")
                        check_deadline()
                        stage = "SERIALIZE_RESPONSE"
                        if strict_source_integrity:
                            json.dumps(value, ensure_ascii=False, allow_nan=False).encode("utf-8")
                        with result_lock:
                            if cancelled.is_set() or monotonic() >= deadline:
                                return
                            _status, reason, _items, _metadata = value
                            if (diagnostic is not None and provider != "SEARXNG" and reason is not None
                                    and reason not in _CNINFO_ATTEMPT_REFUSALS and reason != "RESPONSE_RECEIVED"):
                                diagnostic.record("SOURCE_RESULT", provider=provider, symbol=symbol,
                                                  reason=reason if type(reason) is str and _STABLE_CODE.fullmatch(reason)
                                                  else "NEWS_SEARCH_SOURCE_RESULT_INVALID")
                            completed[symbol, provider] = value
        except _NewsDeadlineReached:
            return
        except Exception as exc:
            if diagnostic is not None:
                diagnostic.record(stage, provider=provider, symbol=symbol, exc=exc, fatal=True)
            cancelled.set()
            raise

    assert_current()
    futures, busy = [], set()
    try:
        for provider, collect in collectors.items():
            if not _SOURCE_SLOTS.acquire(blocking=False):
                busy.add(provider)
                continue
            try:
                task = _SOURCE_POOL.submit(collect_source, provider, collect)
            except BaseException:
                _SOURCE_SLOTS.release()
                raise
            task.add_done_callback(lambda _: _SOURCE_SLOTS.release())
            futures.append(task)
        done, _ = wait(futures, timeout=max(0, deadline - monotonic()), return_when=FIRST_EXCEPTION)
        for task in futures:
            if task in done:
                task.result()
    finally:
        cancelled.set()
        for task in futures:
            task.cancel()

    assert_current()
    with result_lock:
        results, sources = [], []
        for symbol in symbols:
            for provider in collectors:
                missing = "NEWS_SEARCH_SOURCE_BUSY" if provider in busy else "NEWS_SEARCH_TIME_LIMIT"
                status, reason, items, metadata = completed.get((symbol, provider), ("UNAVAILABLE", missing, [], {}))
                results.extend(items)
                sources.append({"symbol": symbol, "search_provider": provider, "status": status,
                                "reason_code": reason, **metadata})
    complete = {"OBSERVED", "EMPTY", "EMPTY_OBSERVATION"}
    statuses = {row["status"] for row in sources}
    status = ("OBSERVED" if statuses <= complete else "PARTIAL"
              if statuses & (complete | {"PARTIAL", "PARTIAL_OBSERVATION"}) else "UNAVAILABLE")
    priority = {"ISSUER_CODE_MATCH": 0, "TITLE_MATCH": 1, "SEARCH_QUERY_MATCH_ONLY": 2}
    try:
        results.sort(key=lambda item: priority[item["relevance"]])
        items = _deduplicate(results)
    except Exception as exc:
        if diagnostic is not None:
            diagnostic.record("AGGREGATE_RESULTS", exc=exc, fatal=True)
        raise
    return {
        "schema_id": "AQN-PUBLIC-STOCK-NEWS/1", "status": status, "symbols": symbols,
        "window_start": start.isoformat(), "window_end": end.isoformat(), "checked_at": _now().isoformat(),
        "items": items, "sources": sources, "coverage_status": "UNKNOWN",
        "rights_status": "UNKNOWN", "model_input_authorized": False, "execution_authorized": False,
    }


def observe_profile_stock_news(payload, *, profile_root, profile_lease, close_admission=None):
    """Bind the same public collectors for Workbench and local report generation."""
    if _NEWS_DIAGNOSTIC.get() is not None:
        return _observe_profile_stock_news(payload, profile_root, profile_lease, close_admission)
    diagnostic = _NewsDiagnostic()
    token = _NEWS_DIAGNOSTIC.set(diagnostic)
    try:
        return _observe_profile_stock_news(payload, profile_root, profile_lease, close_admission)
    finally:
        _NEWS_DIAGNOSTIC.reset(token)
        _save_diagnostic(profile_root, diagnostic)


def _observe_profile_stock_news(payload, profile_root, profile_lease, close_admission):
    from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicNoticeService
    from aq_next.data.eastmoney_content_observation import CONTRACT_ID, PublicContentObservationAcquirer
    from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

    recheck_admission = close_admission.recheck_current_scope if close_admission is not None else None

    def source_scope():
        if close_admission is None:
            return nullcontext()
        # Thread-local admission cannot be borrowed from the request owner.
        return close_admission.enter("WORKBENCH", "PUBLIC_STOCK_NEWS_SOURCE")

    def current():
        with profile_lease.operation():
            if recheck_admission is not None:
                recheck_admission()
            assert_profile_transfer_execution_allowed(profile_lease=profile_lease)

    current()
    try:
        with profile_lease.operation():
            store = SnapshotStore(profile_root / "imports", profile_lease=profile_lease)
            notices = CNInfoPublicNoticeService(profile_lease=profile_lease, snapshot_store=store,
                                                recheck_admission=recheck_admission)
            media = PublicContentObservationAcquirer(
                SnapshotDisclosureEvidenceArchive(store, provider_contract_id=CONTRACT_ID),
            )
    except Exception as exc:
        if (diagnostic := _NEWS_DIAGNOSTIC.get()) is not None:
            diagnostic.record("ARCHIVE_OPEN", exc=exc, fatal=True)
        raise
    return observe_public_stock_news(payload, notice_query=notices.query_notices,
                                     media_query=media.observe_news_metadata, assert_current=current,
                                     source_scope=source_scope)
