"""Bounded, first-observed BaoStock profit reports; no F10 aliases or PIT claim.

The capture contains the SDK's selected string columns, not HTTP wire bytes.
Publication is a date, never a claim about when this installation had the row.
Only one completed quarter is requested; empty reports remain missing. There
is no earlier-quarter fallback, retry, installation, or private budget.
"""
from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass
from datetime import date, datetime, time as day_time, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import multiprocessing
from queue import Empty, Queue
import re
from threading import Thread
import time
from zoneinfo import ZoneInfo

from aq_next.data.observed_financials import (
    FinancialDataError, FinancialFetchStatus, FinancialIssue, FinancialRecord,
    ObservedFinancialBatch,
)
from aq_next.data.snapshot_source_evidence import SourceResponseCapture

PROVIDER_ID = "baostock-profit-observed@v1"
SOURCE_NAME = "BAOSTOCK_QUERY_PROFIT_DATA"
ENDPOINT = "https://baostock.com/helpdocs/api/markdown/seasonProfit.md"
SOURCE_RESPONSE_CONTRACT = "AQN-BAOSTOCK-PROFIT-SDK-RESPONSE/1"
PROVENANCE_SCHEMA = "AQN-FINANCIAL-PROVENANCE/3"
FETCH_STATUS_SCHEMA = "AQN-FINANCIAL-FETCH-STATUS/2"
FETCH_HISTORY_SCOPE = "CURRENT_OBSERVATION_ONLY"
CAPTURE_KIND = "SDK_SELECTED_STRING_COLUMNS"
PUBLISHED_DAY_PRECISION = "DAY_START_NOT_AVAILABILITY"
POINT_IN_TIME_POLICY = "FIRST_OBSERVED_CURRENT_REPORT"
SOURCE_RESPONSE_CLOCK_BASIS = "PROVIDER_CLOCK_OBSERVATION"
MAX_SYMBOLS = 8
MAX_ROWS_PER_RESPONSE = 1
MAX_REPORTS_PER_SYMBOL = 1
MAX_RESPONSE_BYTES = 65536
# Measured on the migration host against the live SDK: a daily-50 round of
# real per-symbol queries took 20.34s to 25.5s, so the previous 20s round bound
# aborted rounds that were making progress and turned every affected symbol
# into FINANCIALS_MISSING.  90s still bounds the round while leaving room for
# MAX_SYMBOLS real queries, and stays far below the 240s personal-source
# preparation budget in paper_runtime_resources.py
# (_PERSONAL_SOURCE_PREPARATION_SECONDS), so a stalled round is still stopped
# long before the outer refresh budget is spent.
ROUND_DEADLINE_SECONDS = 90
# A round may hold up to MAX_SYMBOLS symbols, so the round bound alone cannot
# tell one slow symbol from a stalled round.  Each symbol therefore also gets
# its own bounded budget.  One SDK round costs, at minimum, a worker spawn, an
# SDK import and login -> query -> logout under the daily owner's 1.0s minimum
# request spacing (BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS); measured on the
# migration host that floor is 0.16s + 0.22s + 2 x 1.0s ~= 2.4s, and a single
# completed query on the measured slow path needs well over the 5.0s the budget
# used to allow.  25.0s covers that floor plus one genuinely slow query,
# remains a per-symbol bound (a stalled symbol is still recorded and the round
# goes on) and is smaller than the round bound above.
SYMBOL_DEADLINE_SECONDS = 25.0
ROUND_DEADLINE_EXCEEDED = "FINANCIAL_ROUND_DEADLINE_EXCEEDED"
SYMBOL_DEADLINE_EXCEEDED = "FINANCIAL_SYMBOL_DEADLINE_EXCEEDED"
SHANGHAI = ZoneInfo("Asia/Shanghai")
SDK_FIELDS = ("code", "pubDate", "statDate", "roeAvg", "npMargin", "gpMargin",
              "netProfit", "epsTTM", "MBRevenue", "totalShare", "liqaShare")
FIELD_SOURCES = {
    "reported_net_profit": ("netProfit", "CNY", "IDENTITY"),
    "eps_ttm": ("epsTTM", "CNY_PER_SHARE", "IDENTITY"),
}
UNVERIFIED_UNITS = {"roeAvg": "UNKNOWN", "npMargin": "UNKNOWN", "gpMargin": "UNKNOWN"}
_SAFE_ERROR = re.compile(r"(?:FINANCIAL|BAOSTOCK|FREE_DATA|SECURITY)_[A-Z0-9_]{1,80}\Z")


@dataclass(frozen=True)
class BaoStockFinancialFetchStatus(FinancialFetchStatus):
    max_response_bytes: int = MAX_RESPONSE_BYTES
    max_rows_per_response: int = MAX_ROWS_PER_RESPONSE
    max_reports_per_symbol: int = MAX_REPORTS_PER_SYMBOL
    max_observations_per_symbol: int = 1
    round_deadline_seconds: int = ROUND_DEADLINE_SECONDS
    pit_history_scope: str = FETCH_HISTORY_SCOPE

    def as_dict(self):
        return {**super().as_dict(), "schema": FETCH_STATUS_SCHEMA,
                "provider_id": PROVIDER_ID, "provider_contract_id": SOURCE_RESPONSE_CONTRACT}


def _encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def _instant(value):
    if type(value) is str:
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            raise FinancialDataError("FINANCIAL_CLOCK_INVALID") from None
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise FinancialDataError("FINANCIAL_CLOCK_INVALID")
    return value.astimezone(SHANGHAI)


def current_report_period(now):
    """Explicit last completed quarter, not a claim that it is published."""
    now = _instant(now)
    last = date(now.year, ((now.month - 1) // 3) * 3 + 1, 1) - timedelta(days=1)
    return last.year, (last.month + 2) // 3


def request_scope(year, quarter):
    return {"method": "query_profit_data", "year": year, "quarter": quarter,
            "max_rows": MAX_ROWS_PER_RESPONSE, "max_reports": MAX_REPORTS_PER_SYMBOL}


def _identity(symbol):
    if type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(SH|SZ)", symbol) is None:
        raise FinancialDataError("FINANCIAL_SYMBOL_UNSUPPORTED")
    code, exchange = symbol.split(".")
    return f"CN.{exchange}.{code}", f"{exchange.lower()}.{code}"


def _sdk_rows(result):
    if str(getattr(result, "error_code", "")) != "0":
        raise FinancialDataError("FINANCIAL_BAOSTOCK_QUERY_FAILED")
    if tuple(getattr(result, "fields", ())) != SDK_FIELDS:
        raise FinancialDataError("FINANCIAL_BAOSTOCK_FIELDS_INVALID")
    rows = []
    while result.next():
        if len(rows) >= MAX_ROWS_PER_RESPONSE:
            raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
        values = result.get_row_data()
        if (type(values) not in {list, tuple} or len(values) != len(SDK_FIELDS)
                or any(type(v) is not str or len(v) > 256 for v in values)):
            raise FinancialDataError("FINANCIAL_BAOSTOCK_ROW_INVALID")
        rows.append(dict(zip(SDK_FIELDS, values)))
    if str(getattr(result, "error_code", "")) != "0":
        raise FinancialDataError("FINANCIAL_BAOSTOCK_QUERY_FAILED")
    return rows


def _fetch_profit_sdk(request, *, provider=None):
    """Use the daily owner's original DATA-root budget and session lock."""
    from aq_next.data.baostock_free_market_data import (
        BaoStockAshareProvider, _PROCESS_SESSION_LOCK, BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS,
    )
    provider = provider or BaoStockAshareProvider()
    with _PROCESS_SESSION_LOCK:
        sdk = provider._sdk()
        with provider._request_budget.session(
            request_count=3, clock=provider._clock, monotonic=provider._monotonic,
            sleeper=provider._sleeper, min_interval_seconds=BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS,
        ) as budget:
            attempted, confirmed, original = False, False, None
            try:
                budget.before_network_call()
                attempted = True
                if str(getattr(sdk.login(), "error_code", "")) != "0":
                    raise FinancialDataError("FINANCIAL_BAOSTOCK_LOGIN_FAILED")
                budget.before_network_call()
                rows = _sdk_rows(sdk.query_profit_data(
                    code=request["code"], year=request["year"], quarter=request["quarter"],
                ))
                return {"schema": SOURCE_RESPONSE_CONTRACT, "capture_kind": CAPTURE_KIND,
                        "request": request, "fields": list(SDK_FIELDS), "rows": rows}
            except BaseException as exc:
                original = exc
                raise
            finally:
                cleanup = None
                if attempted:
                    try:
                        budget.before_network_call(cleanup=True)
                        confirmed = str(getattr(sdk.logout(), "error_code", "")) == "0"
                        if not confirmed:
                            raise FinancialDataError("FINANCIAL_BAOSTOCK_LOGOUT_FAILED")
                    except Exception as exc:
                        cleanup = exc
                if not attempted or confirmed:
                    try:
                        budget.finish()
                    except Exception as exc:
                        cleanup = cleanup or exc
                if cleanup is not None and original is None:
                    raise cleanup


def _worker_entry(connection, request):
    try:
        # Admission remains on the parent owner immediately before any SDK I/O.
        connection.send_bytes(b"READY")
        if connection.recv_bytes(8) != b"SEND":
            return
        payload = _encode(_fetch_profit_sdk(request))
        if len(payload) > MAX_RESPONSE_BYTES:
            raise FinancialDataError("FINANCIAL_RESPONSE_TOO_LARGE")
        connection.send_bytes(payload)
    except Exception as exc:
        code = getattr(exc, "code", "")
        if type(code) is not str or _SAFE_ERROR.fullmatch(code) is None:
            code = "FINANCIAL_BAOSTOCK_CONNECTION_FAILED"
        # No SDK messages, cookies, credentials or raw exceptions cross IPC.
        connection.send_bytes(_encode({"error": code}))
    finally:
        connection.close()


def _receive(connection, queue):
    try:
        while True:
            queue.put(connection.recv_bytes(MAX_RESPONSE_BYTES))
    except Exception:
        queue.put(None)


def _fetch_guarded(request, *, deadline, before_send, _worker_target=None):
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker_target or _worker_entry, args=(child, request),
                              daemon=True, name="aq-baostock-financial")
    queue = Queue()
    receiver = Thread(target=_receive, args=(parent, queue), daemon=True)
    started, sent = False, False
    # The round keeps its own wider bound; no single symbol may consume it.
    symbol_deadline = min(deadline, time.monotonic() + SYMBOL_DEADLINE_SECONDS)

    def expired():
        now = time.monotonic()
        if now >= deadline:
            return ROUND_DEADLINE_EXCEEDED
        if now >= symbol_deadline:
            return SYMBOL_DEADLINE_EXCEEDED
        return None

    try:
        code = expired()
        if code is not None:
            raise FinancialDataError(code)
        process.start()
        started = True
        child.close()
        receiver.start()
        while True:
            code = expired()
            if code is not None:
                raise FinancialDataError(code)
            check = getattr(before_send, "check_current", None)
            if callable(check):
                check()
            try:
                payload = queue.get(timeout=min(max(symbol_deadline - time.monotonic(), 0.001), 0.05))
            except Empty:
                continue
            if payload == b"READY" and not sent:
                if before_send is not None:
                    before_send()
                parent.send_bytes(b"SEND")
                sent = True
                continue
            if not sent or payload is None:
                raise FinancialDataError("FINANCIAL_WORKER_RESPONSE_INVALID")
            code = expired()
            if code is not None:
                raise FinancialDataError(code)
            try:
                message = json.loads(payload)
            except (ValueError, TypeError):
                raise FinancialDataError("FINANCIAL_WORKER_RESPONSE_INVALID") from None
            if type(message) is dict and set(message) == {"error"}:
                code = message["error"]
                if type(code) is str and _SAFE_ERROR.fullmatch(code):
                    raise FinancialDataError(code if code.startswith("FINANCIAL_") else "FINANCIAL_" + code)
            return payload
    finally:
        child.close()
        if started:
            if process.is_alive():
                process.terminate()
            process.join(timeout=0.5)
            if process.is_alive():
                process.kill()
                process.join(timeout=0.5)
            if process.is_alive():
                raise FinancialDataError("FINANCIAL_WORKER_REAP_FAILED")
            process.close()
            receiver.join(timeout=0.5)
        parent.close()


@dataclass(frozen=True)
class BaoStockFinancialProvenance:
    value_json: str

    def as_dict(self):
        return json.loads(self.value_json)


def normalize_capture(capture):
    """Offline re-normalization of the exact bounded SDK capture."""
    if (type(capture) is not SourceResponseCapture or capture.provider_id != PROVIDER_ID
            or capture.provider_contract_id != SOURCE_RESPONSE_CONTRACT or capture.upstream != SOURCE_NAME
            or capture.price_basis != "FINANCIAL" or capture.clock_basis != SOURCE_RESPONSE_CLOCK_BASIS
            or type(capture.body) is not bytes or not 0 < len(capture.body) <= MAX_RESPONSE_BYTES):
        raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
    start, observed = _instant(capture.acquired_at_start), _instant(capture.acquired_at_end)
    if start > observed or re.fullmatch(r"CN\.(SH|SZ)\.[0-9]{6}", capture.instrument_id) is None:
        raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")
    try:
        body = json.loads(capture.body)
        request = body["request"]
        if (set(body) != {"schema", "capture_kind", "request", "fields", "rows"}
                or body["schema"] != SOURCE_RESPONSE_CONTRACT or body["capture_kind"] != CAPTURE_KIND
                or body["fields"] != list(SDK_FIELDS) or type(request) is not dict
                or set(request) != {"code", "year", "quarter"}
                or type(request["year"]) is not int or type(request["quarter"]) is not int
                or not 2007 <= request["year"] <= observed.year or not 1 <= request["quarter"] <= 4
                or request["code"] != ".".join(capture.instrument_id.split(".")[1:]).lower()
                or type(body["rows"]) is not list or len(body["rows"]) > MAX_ROWS_PER_RESPONSE):
            raise ValueError()
        if not body["rows"]:
            raise FinancialDataError("FINANCIALS_MISSING")
        row, = body["rows"]
        if (type(row) is not dict or set(row) != set(SDK_FIELDS)
                or any(type(v) is not str or len(v) > 256 for v in row.values())
                or row["code"] != request["code"]):
            raise ValueError()
        pub, period = date.fromisoformat(row["pubDate"]), date.fromisoformat(row["statDate"])
        quarter = request["quarter"]
        last = date(request["year"] + (quarter == 4), 1 if quarter == 4 else quarter * 3 + 1, 1) - timedelta(days=1)
        if (row["pubDate"] != pub.isoformat() or row["statDate"] != period.isoformat()
                or period != last or not period <= pub <= observed.date()):
            raise ValueError()
        # Validate every nonempty numeric raw value, without guessing its unit.
        for key in SDK_FIELDS[3:]:
            if row[key] and (not re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", row[key])
                             or not Decimal(row[key]).is_finite()):
                raise ValueError()
        values = tuple(sorted((name, row[meta[0]]) for name, meta in FIELD_SOURCES.items() if row[meta[0]]))
        if not values:
            raise FinancialDataError("FINANCIAL_FIELDS_MISSING")
    except FinancialDataError:
        raise
    except (ValueError, KeyError, TypeError, InvalidOperation):
        raise FinancialDataError("FINANCIAL_BAOSTOCK_RESPONSE_INVALID") from None
    record = FinancialRecord(capture.instrument_id, period, datetime.combine(pub, day_time.min, SHANGHAI), observed, values)
    provenance = {
        "schema": PROVENANCE_SCHEMA, "provider_id": PROVIDER_ID, "source": SOURCE_NAME,
        "endpoint": ENDPOINT, "sdk_method": "query_profit_data", "capture_kind": CAPTURE_KIND,
        "instrument_id": capture.instrument_id, "period_end": period.isoformat(),
        "pubDate": row["pubDate"], "statDate": row["statDate"],
        "raw_sha256": hashlib.sha256(capture.body).hexdigest(), "row_sha256": hashlib.sha256(_encode(row)).hexdigest(),
        "published_precision": PUBLISHED_DAY_PRECISION, "first_observed_at": observed.isoformat(),
        "observed_at": observed.isoformat(), "upstream_update_at": None,
        "publisher_available_at": None, "point_in_time_policy": POINT_IN_TIME_POLICY,
        "unverified_units": dict(UNVERIFIED_UNITS),
        "field_sources": {name: dict(zip(("upstream_field", "unit", "conversion"), FIELD_SOURCES[name])) for name, _ in values},
        "research_input_only": True, "paper_confirmation": False, "broker_capability": False, "live_capability": False,
    }
    return record, BaoStockFinancialProvenance(_encode(provenance).decode())


def validate_financial_source_capture(capture, *, record, provenance, first_observation_capture=None):
    expected, meta = normalize_capture(capture)
    actual = record.as_snapshot_record() if isinstance(record, FinancialRecord) else record
    source = provenance.as_dict() if isinstance(provenance, BaoStockFinancialProvenance) else provenance
    if actual != expected.as_snapshot_record() or source != meta.as_dict():
        raise FinancialDataError("FINANCIAL_SOURCE_RECORD_MISMATCH")
    if first_observation_capture is not None and first_observation_capture != capture:
        raise FinancialDataError("FINANCIAL_SOURCE_CAPTURE_INVALID")


class BaoStockObservedFinancialsProvider:
    """One round, no stale cache or retries; the immutable snapshot retains it."""
    def __init__(self, *, clock=None, attempt_guard=None):
        self._clock = clock or (lambda: datetime.now(SHANGHAI))
        self._attempt_guard = attempt_guard

    def fetch(self, symbols, *, knowledge_cutoff=None, refresh=False):
        if (type(symbols) not in {tuple, list} or not 1 <= len(symbols) <= MAX_SYMBOLS
                or len(set(symbols)) != len(symbols)):
            raise FinancialDataError("FINANCIAL_SYMBOLS_INVALID")
        identities = tuple(_identity(symbol) for symbol in symbols)
        deadline = time.monotonic() + ROUND_DEADLINE_SECONDS
        started = _instant(self._clock())
        year, quarter = current_report_period(started)
        records, provenance, captures, statuses, issues = [], [], [], [], []
        for symbol, (instrument, sdk_symbol) in zip(symbols, identities):
            before = _instant(self._clock())
            try:
                if time.monotonic() >= deadline:
                    raise FinancialDataError("FINANCIAL_ROUND_DEADLINE_EXCEEDED")
                request = dict(provider_id=PROVIDER_ID, provider_contract_id=SOURCE_RESPONSE_CONTRACT,
                    upstream=SOURCE_NAME, domain="FINANCIAL", instrument_id=instrument,
                    price_basis="FINANCIAL", operation="FETCH_FINANCIAL_REPORTS",
                    scope=request_scope(year, quarter), max_response_bytes=MAX_RESPONSE_BYTES)
                guard = self._attempt_guard(request) if self._attempt_guard is not None else nullcontext(None)
                with guard as before_send:
                    body = _fetch_guarded({"code": sdk_symbol, "year": year, "quarter": quarter},
                                          deadline=deadline, before_send=before_send)
                    observed = _instant(self._clock())
                    capture = SourceResponseCapture(PROVIDER_ID, SOURCE_RESPONSE_CONTRACT, SOURCE_NAME,
                        instrument, "FINANCIAL", body, before.isoformat(), observed.isoformat(), SOURCE_RESPONSE_CLOCK_BASIS)
                    record, source = normalize_capture(capture)
                    if knowledge_cutoff is not None and observed > _instant(knowledge_cutoff):
                        raise FinancialDataError("FINANCIAL_CAPTURE_AFTER_CUTOFF")
                    validate = getattr(before_send, "validate_result", None)
                    if callable(validate):
                        validate()
                    if time.monotonic() >= deadline:
                        raise FinancialDataError("FINANCIAL_ROUND_DEADLINE_EXCEEDED")
                records.append(record)
                provenance.append(source)
                captures.append(capture)
                failure = None
            except FinancialDataError as exc:
                if exc.code == ROUND_DEADLINE_EXCEEDED:
                    # The round really is out of budget: publish nothing that
                    # could be mistaken for a complete observed round.
                    raise
                if exc.code == SYMBOL_DEADLINE_EXCEEDED:
                    # One slow symbol is a bounded, recorded gap.  The stable
                    # research-input code stays FINANCIALS_MISSING (the only
                    # financial failure the research whitelist admits), while
                    # the exact cause stays on this in-memory issue.
                    issues.append(FinancialIssue("FINANCIALS_MISSING", symbol, SYMBOL_DEADLINE_EXCEEDED))
                    failure = "FINANCIALS_MISSING"
                else:
                    failure = exc.code
                    issues.append(FinancialIssue(failure, symbol))
                observed = None
            statuses.append(BaoStockFinancialFetchStatus(symbol, instrument,
                "REFRESH_FAILED" if failure else "REFRESHED", observed, before, failure,
                0, 0 if failure else 1, 0, 0 if failure else 1))
        cutoff = _instant(knowledge_cutoff) if knowledge_cutoff is not None else _instant(self._clock())
        if captures and max(_instant(c.acquired_at_end) for c in captures) > cutoff:
            raise FinancialDataError("FINANCIAL_CLOCK_ROLLBACK")
        # An immutable snapshot may carry each research-input code once, so a
        # code repeated across symbols is bounded here instead of failing the
        # later import of the round's own document.
        unique_issues = []
        for issue in issues:
            if not any(existing.code == issue.code for existing in unique_issues):
                unique_issues.append(issue)
        return ObservedFinancialBatch(tuple(records), tuple(provenance), tuple(unique_issues), cutoff,
            max((r.available_at for r in records), default=None), tuple(statuses), PROVIDER_ID, tuple(captures))
