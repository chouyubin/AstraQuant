"""One isolated AKShare daily fetch with parent-owned per-request admission.

Only public request identities, normalized quotes and bounded source bodies
cross the pipe.
The live source/Lease/DATA capability and its guard stay in the parent.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import hashlib
import importlib
import multiprocessing
import pickle
from queue import Empty, Full, Queue
import re
from threading import Thread
import time
from typing import Any, Callable, ContextManager, Mapping
from urllib.parse import urlsplit

from aq_next.data.free_market_data import DailyQuote, FreeMarketDataError, _instrument_id, _validated_symbol_scope
from aq_next.data.market_transport import market_ca_bundle, market_session
from aq_next.data.personal_research_policy import (
    COMPATIBILITY_UPSTREAMS, PERSONAL_TENCENT_DAILY,
    validate_personal_research_endpoint, validate_personal_research_attempt,
    validate_personal_tencent_scope,
)


MAX_MESSAGE_BYTES = 32 * 1024 * 1024
MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_CAPTURE_BYTES = 16 * 1024 * 1024
MAX_CAPTURES = 512
DEFAULT_TIMEOUT_SECONDS = 45.0
MAX_ATTEMPTS = 512
_POLL_SECONDS = 0.05


def _send(connection, value):
    encoded = pickle.dumps(value, protocol=4)
    if len(encoded) > MAX_MESSAGE_BYTES:
        raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "worker message exceeds the bound")
    connection.send_bytes(encoded)


def _receive(connection):
    return pickle.loads(connection.recv_bytes(MAX_MESSAGE_BYTES))


class _AttemptRequests:
    """A narrow SDK-module proxy, never a replacement for global requests."""

    def __init__(self, connection, request, *, session_factory=None):
        self.connection = connection
        self.request_scope = request
        self.session_factory = session_factory or market_session
        self.deadline = time.monotonic() + request["timeout_seconds"]
        self.attempt = 0
        self.failed = False
        self.captures = []
        self._capture_bodies = {}
        self._capture_bytes = 0

    def _retain_capture(self, identity, body, acquired_at_start, acquired_at_end):
        # Discovery replies do not establish a daily row. A capture is only
        # retained after its original transport END has been acknowledged.
        role = identity["endpoint_role"]
        if (role not in {"EASTMONEY_DAILY", "TENCENT_DAILY"}
                or type(body) is not bytes or not 0 < len(body) <= MAX_RESPONSE_BYTES
                or len(self.captures) >= MAX_CAPTURES):
            return
        digest = hashlib.sha256(body).hexdigest()
        previous = self._capture_bodies.get(digest)
        if previous is None:
            if self._capture_bytes + len(body) > MAX_CAPTURE_BYTES:
                return  # The SDK row remains available without body evidence.
        elif previous != body:
            return
        from aq_next.data.snapshot_source_evidence import SourceResponseCapture

        if previous is None:
            self._capture_bodies[digest] = body
            self._capture_bytes += len(body)
        else:
            body = previous
        self.captures.append(SourceResponseCapture(
            provider_id=identity["provider_id"],
            provider_contract_id=identity["provider_contract_id"],
            upstream="EASTMONEY" if role == "EASTMONEY_DAILY" else "TENCENT",
            instrument_id=identity["instrument_id"], price_basis=identity["price_basis"],
            body=body, acquired_at_start=acquired_at_start, acquired_at_end=acquired_at_end,
            clock_basis="LOCAL_SYSTEM_CLOCK",
        ))

    def _identity(self, url, params):
        from aq_next.data.akshare_free_market_data import (
            AKSHARE_PROVIDER_ID, AKSHARE_EASTMONEY_DAILY_CONTRACT_ID, AKSHARE_TENCENT_CONTRACT_ID,
        )

        personal = self.request_scope.get("upstream_policy", COMPATIBILITY_UPSTREAMS) == PERSONAL_TENCENT_DAILY
        if personal:
            validate_personal_research_endpoint(upstream="TENCENT", endpoint=url)
        parsed = urlsplit(url)
        if parsed.scheme != "https" or parsed.username or parsed.password or parsed.query or parsed.fragment:
            raise FreeMarketDataError("FREE_DATA_ANALYSIS_ENDPOINT_INVALID", "unexpected daily endpoint")
        endpoint = (parsed.hostname, parsed.path)
        wire_begin, wire_end = None, None
        if endpoint == ("push2his.eastmoney.com", "/api/qt/stock/kline/get"):
            role = "EASTMONEY_DAILY"
            code = str(params.get("secid", "")).split(".")[-1]
            basis = {"0": "RAW", "1": "RESEARCH_ADJUSTED"}.get(str(params.get("fqt")))
            contract = AKSHARE_EASTMONEY_DAILY_CONTRACT_ID
            wire_begin, wire_end = date.fromisoformat(params["beg"]).isoformat(), date.fromisoformat(params["end"]).isoformat()
        elif endpoint == ("web.ifzq.gtimg.cn", "/other/klineweb/klineWeb/weekTrends"):
            role, contract = "TENCENT_START_DATE", AKSHARE_TENCENT_CONTRACT_ID
            ticker = str(params.get("code", ""))
            code = ticker[2:]
            basis = "RESEARCH_ADJUSTED" if params.get("type") == "qfq" else None
        elif endpoint == ("proxy.finance.qq.com", "/ifzqgtimg/appstock/app/newfqkline/get"):
            role, contract = "TENCENT_DAILY", AKSHARE_TENCENT_CONTRACT_ID
            pieces = str(params.get("param", "")).split(",")
            if len(pieces) != 6 or pieces[1] != "day":
                raise FreeMarketDataError("FREE_DATA_ANALYSIS_REQUEST_INVALID", "unexpected Tencent request")
            ticker, code = pieces[0], pieces[0][2:]
            basis = {"": "RAW", "qfq": "RESEARCH_ADJUSTED"}.get(pieces[5])
            wire_begin = date.fromisoformat(pieces[2]).isoformat() if pieces[2] else None
            wire_end = date.fromisoformat(pieces[3]).isoformat() if pieces[3] else None
            if wire_begin is None or wire_end is None:
                role = "TENCENT_START_DATE_FALLBACK"
                if pieces[4] != "320" or basis != "RESEARCH_ADJUSTED":
                    raise FreeMarketDataError("FREE_DATA_ANALYSIS_REQUEST_INVALID", "unexpected discovery request")
        else:
            raise FreeMarketDataError("FREE_DATA_ANALYSIS_ENDPOINT_INVALID", "unexpected daily endpoint")
        instrument = _instrument_id(code)
        scope = {_instrument_id(f"{code}.{exchange}") for code, exchange in _validated_symbol_scope(self.request_scope["symbols"])}
        if instrument not in scope or basis is None:
            raise FreeMarketDataError("FREE_DATA_SECURITY_MISMATCH", "request exceeds the admitted output scope")
        if role.startswith("TENCENT") and ticker != instrument.split(".")[1].lower() + code:
            raise FreeMarketDataError("FREE_DATA_SECURITY_MISMATCH", "Tencent exchange identity mismatch")
        self.attempt += 1
        return {
            "provider_id": AKSHARE_PROVIDER_ID, "provider_contract_id": contract,
            "domain": "MARKET", "instrument_id": instrument, "price_basis": basis,
            "begin": date.fromisoformat(self.request_scope["begin"]).isoformat(),
            "end": date.fromisoformat(self.request_scope["end"]).isoformat(),
            "wire_begin": wire_begin, "wire_end": wire_end,
            "operation": "DAILY_HISTORY", "endpoint_role": role, "attempt": self.attempt,
            **({"endpoint_url": url} if personal else {}),
        }

    def _ack(self, expected):
        if not self.connection.poll(max(0.0, self.deadline - time.monotonic())):
            raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "attempt admission timed out")
        if _receive(self.connection) != expected:
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "attempt was not admitted")

    def get(self, url, **kwargs):
        if self.failed or time.monotonic() >= self.deadline:
            raise FreeMarketDataError("FREE_DATA_ATTEMPT_REJECTED", "worker cannot start another attempt")
        identity = self._identity(url, kwargs.get("params", {}))
        _send(self.connection, ("BEGIN", identity))
        self._ack("BEGIN_ACK")
        ended = False
        try:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "request deadline expired")
            kwargs["allow_redirects"] = False
            kwargs["verify"] = market_ca_bundle()
            kwargs["stream"] = True
            configured_timeout = kwargs.get("timeout")
            kwargs["timeout"] = min(remaining, 5.0, float(configured_timeout) if configured_timeout else 5.0)
            with self.session_factory() as session:
                # Calling the private session's request is the lowest HTTP
                # boundary. No requests function or Session class is patched.
                acquired_at_start = datetime.now(timezone.utc).isoformat()
                response = session.request("GET", url, **kwargs)
                try:
                    if 300 <= response.status_code < 400:
                        raise FreeMarketDataError("FREE_DATA_UPSTREAM_REDIRECT", "daily redirects are disabled")
                    response.raise_for_status()
                    chunks, size = [], 0
                    for chunk in response.iter_content(chunk_size=65536):
                        size += len(chunk)
                        if size > MAX_RESPONSE_BYTES or time.monotonic() >= self.deadline:
                            raise FreeMarketDataError("FREE_DATA_RESPONSE_LIMIT", "daily response exceeds its bound")
                        chunks.append(chunk)
                    response._content = b"".join(chunks)
                    response._content_consumed = True
                    acquired_at_end = datetime.now(timezone.utc).isoformat()
                finally:
                    response.close()
            ended = True
            _send(self.connection, ("END", None))
            self._ack("END_ACK")
            self._retain_capture(identity, response._content, acquired_at_start, acquired_at_end)
            return response
        except BaseException:
            self.failed = True
            if not ended:
                _send(self.connection, ("END", "FREE_DATA_UPSTREAM_UNAVAILABLE"))
                self._ack("END_ACK")
            raise


_ATTEMPT_REQUESTS_TYPE = _AttemptRequests


def _personal_worker_requests_bound(proxy) -> bool:
    """Only the disposable child's original proxy may use inline SDK calls.

    This is a transport check, not SOURCE authority. Every request still
    crosses the parent BEGIN_ACK admission before the proxy opens HTTP.
    """
    import sys

    return (
        type(proxy) is _ATTEMPT_REQUESTS_TYPE
        and proxy.request_scope.get("upstream_policy") == PERSONAL_TENCENT_DAILY
        and all(getattr(sys.modules.get(name), "requests", None) is proxy for name in (
            "akshare.stock_feature.stock_hist_em", "akshare.stock_feature.stock_hist_tx",
            "akshare.index.index_stock_zh",
        ))
    )


def _fetch_personal_tencent_window_frame(proxy, *, symbol, begin, end, adjusted, timeout):
    """Fetch only the requested window, without claiming a first available day.

    The pinned SDK's history helper unconditionally discovers a first date.
    That discovery is unnecessary here and may have no rows for an otherwise
    usable BJ window. Keep its documented row/unit conventions, while using
    the original child proxy and retained bodies for each bounded request.
    """
    if not _personal_worker_requests_bound(proxy):
        raise FreeMarketDataError("FREE_DATA_POLICY_GUARD_REQUIRED", "window requests require the original child proxy")
    sdk = importlib.import_module("akshare.stock_feature.stock_hist_tx")
    first, last = date.fromisoformat(begin), date.fromisoformat(end)
    frames = []
    current = first
    adjust = "qfq" if adjusted else ""
    while current <= last:
        # At most 366 calendar days fit below the endpoint's 640 row bound.
        finish = min(last, current + timedelta(days=365))
        response = proxy.get(
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
            params={"_var": f"kline_day{adjust}{current.year}",
                    "param": f"{symbol},day,{current.isoformat()},{finish.isoformat()},640,{adjust}"},
            timeout=timeout,
        )
        text = response.text
        payload = sdk.demjson.decode(text[text.find("={") + 1:])["data"][symbol]
        branch = "day" if "day" in payload else "qfqday" if adjusted else "day"
        rows = payload.get(branch)
        if type(rows) is not list:
            raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "Tencent window rows are unavailable")
        if rows:
            if any(type(row) is not list or len(row) < 9 for row in rows):
                raise FreeMarketDataError("FREE_DATA_SCHEMA_CHANGED", "Tencent window row is incomplete")
            frame = sdk.pd.DataFrame([row[:9] for row in rows]).iloc[:, [0, 1, 2, 3, 4, 5, 7, 8]]
            frame.columns = ["date", "open", "close", "high", "low", "volume", "turnover", "amount"]
            frame["date"] = sdk.pd.to_datetime(frame["date"], errors="coerce").dt.date
            for field in ("open", "close", "high", "low", "volume", "turnover", "amount"):
                frame[field] = sdk.pd.to_numeric(frame[field], errors="coerce")
            # Exactly the pinned SDK's normalization, once, from raw units.
            if not symbol.startswith(("sh688", "sz399", "sh000", "sz000")):
                frame["volume"] = frame["volume"] * 100
            frame["turnover"] = frame["turnover"] / 100
            frame["amount"] = frame["amount"] * 10000
            frames.append(frame[(frame["date"] >= current) & (frame["date"] <= finish)])
        current = finish + timedelta(days=1)
    if not frames:
        return sdk.pd.DataFrame()
    return sdk.pd.concat(frames, ignore_index=True).sort_values("date").reset_index(drop=True)


def _worker_entry(connection, request):
    try:
        from aq_next.data.akshare_free_market_data import AkshareAshareProvider

        proxy = _AttemptRequests(connection, request)
        # Each module keeps its own requests reference. Only the three pinned
        # daily SDK modules inside this disposable child receive the proxy.
        for module_name in (
            "akshare.stock_feature.stock_hist_em", "akshare.stock_feature.stock_hist_tx",
            "akshare.index.index_stock_zh",
        ):
            importlib.import_module(module_name).requests = proxy
        policy = request.get("upstream_policy", COMPATIBILITY_UPSTREAMS)
        if policy not in {COMPATIBILITY_UPSTREAMS, PERSONAL_TENCENT_DAILY}:
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_POLICY_INVALID", "invalid worker upstream policy")
        arguments = ({"upstream_policy": policy, "_worker_requests": proxy}
                     if policy == PERSONAL_TENCENT_DAILY else {})
        rows = AkshareAshareProvider(**arguments).fetch_daily(
            request["symbols"], begin=request["begin"], end=request["end"], adjusted=request["adjusted"],
        )
        from aq_next.data.snapshot_source_evidence import match_akshare_response_capture

        captures, row_cache = tuple(proxy.captures), {}
        rows = tuple(replace(
            quote, source_response=match_akshare_response_capture(quote, captures, row_cache=row_cache),
        ) for quote in rows)
        try:
            _send(connection, ("RESULT", rows))
        except FreeMarketDataError as exc:
            if exc.code != "FREE_DATA_WORKER_IPC_INVALID":
                raise
            # Capture evidence is optional; it must not make otherwise valid
            # SDK rows unusable merely by overflowing the original IPC limit.
            _send(connection, ("RESULT", tuple(replace(quote, source_response=None) for quote in rows)))
    except BaseException as exc:
        code = getattr(exc, "code", "FREE_DATA_UPSTREAM_UNAVAILABLE")
        if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{2,100}", code) is None:
            code = "FREE_DATA_UPSTREAM_UNAVAILABLE"
        try:
            _send(connection, ("ERROR", code))
        except (OSError, EOFError):
            pass
    finally:
        connection.close()


def _read_messages(connection, messages: Queue) -> None:
    # A readable pipe may contain only a frame prefix. Keep its potentially
    # blocking receive off the owner thread so cancellation remains bounded.
    try:
        while True:
            message = _receive(connection)
            messages.put_nowait(message)
            if type(message) is tuple and len(message) == 2 and message[0] in {"RESULT", "ERROR"}:
                return
    except Exception:
        try:
            messages.put_nowait(("ERROR", "FREE_DATA_WORKER_IPC_INVALID"))
        except Full:
            pass


def fetch_akshare_daily_guarded(
    symbols, *, begin, end, adjusted,
    attempt_guard: Callable[[Mapping[str, Any]], ContextManager[Callable[[], None]]],
    timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS, _worker_target=_worker_entry,
    upstream_policy: str = COMPATIBILITY_UPSTREAMS,
) -> tuple[DailyQuote, ...]:
    """Run a bounded child; every network attempt waits for its owner's ACK."""
    if not callable(attempt_guard) or type(timeout_seconds) not in {int, float} or not 0 < timeout_seconds <= 120:
        raise FreeMarketDataError("FREE_DATA_ATTEMPT_GUARD_INVALID", "invalid guarded worker context")
    _validated_symbol_scope(symbols)
    if type(upstream_policy) is not str or upstream_policy not in {COMPATIBILITY_UPSTREAMS, PERSONAL_TENCENT_DAILY}:
        raise FreeMarketDataError("FREE_DATA_UPSTREAM_POLICY_INVALID", "invalid guarded upstream policy")
    if upstream_policy == PERSONAL_TENCENT_DAILY:
        validate_personal_tencent_scope(symbols)
    # Production supplies a non-I/O host/owner/clock check for startup and
    # the gaps between requests. No admission is created by these checks.
    wait_current = getattr(attempt_guard, "check_wait_current", None)
    if not callable(wait_current):
        wait_current = getattr(attempt_guard, "current", None)
    if not callable(wait_current):
        wait_current = getattr(attempt_guard, "check_current", None)
    if callable(wait_current):
        wait_current()
    request = dict(symbols=tuple(symbols), begin=begin, end=end, adjusted=adjusted, timeout_seconds=timeout_seconds,
                   upstream_policy=upstream_policy)
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker_target, args=(child, request), daemon=True, name="aq-analysis-akshare")
    messages: Queue = Queue(maxsize=4)
    receiver = Thread(target=_read_messages, args=(parent, messages),
                      daemon=True, name="aq-analysis-akshare-ipc")
    deadline = time.monotonic() + timeout_seconds
    active_guard, active_check, active_result_check, attempts = None, None, None, 0
    started, receiving, result = False, False, None

    def check_wait():
        if active_check is not None:
            active_check()
        elif callable(wait_current):
            wait_current()

    try:
        process.start()
        started = True
        child.close()
        receiver.start()
        receiving = True
        while True:
            check_wait()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "guarded daily operation timed out")
            try:
                message = messages.get(timeout=min(_POLL_SECONDS, remaining))
            except Empty:
                continue
            check_wait()
            if time.monotonic() >= deadline:
                raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "guarded daily operation timed out")
            if type(message) is not tuple or len(message) != 2:
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "invalid attempt protocol")
            kind, value = message
            if kind == "BEGIN" and active_guard is None and type(value) is dict:
                attempts += 1
                if attempts > MAX_ATTEMPTS:
                    raise FreeMarketDataError("FREE_DATA_RESPONSE_LIMIT", "too many daily attempts")
                if upstream_policy == PERSONAL_TENCENT_DAILY:
                    validate_personal_research_attempt(value)
                guard = attempt_guard(value)
                check = guard.__enter__()
                active_guard = guard
                if not callable(check):
                    raise FreeMarketDataError("FREE_DATA_ATTEMPT_GUARD_INVALID", "guard must return a current-binding check")
                active_check = getattr(check, "check_current", None)
                if not callable(active_check):
                    active_check = check
                active_result_check = getattr(check, "validate_result", None)
                if not callable(active_result_check):
                    active_result_check = check
                check()
                _send(parent, "BEGIN_ACK")
            elif kind == "END" and active_guard is not None and (value is None or type(value) is str):
                guard = active_guard
                if value is None:
                    active_result_check()
                active_guard, active_check, active_result_check = None, None, None
                error = FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "guarded transport failed") if value else None
                guard.__exit__(type(error) if error else None, error, None)
                _send(parent, "END_ACK")
            elif kind == "RESULT" and active_guard is None:
                if type(value) is not tuple or not value or len(value) > 50000 or any(type(row) is not DailyQuote for row in value):
                    raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "invalid daily result")
                result = value
                break
            elif kind == "ERROR" and active_guard is None:
                code = value if type(value) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{2,100}", value) else "FREE_DATA_WORKER_FAILED"
                raise FreeMarketDataError(code, "guarded daily worker stopped")
            else:
                raise FreeMarketDataError("FREE_DATA_WORKER_IPC_INVALID", "attempt protocol order is invalid")
    finally:
        try:
            if active_guard is not None:
                failure = FreeMarketDataError("FREE_DATA_ATTEMPT_ABORTED", "guarded request was cancelled")
                active_guard.__exit__(type(failure), failure, None)
        finally:
            child.close()
            reap_failed = False
            if started:
                if process.is_alive():
                    process.terminate()
                process.join(timeout=0.5)
                if process.is_alive():
                    process.kill()
                    process.join(timeout=0.5)
                reap_failed = process.is_alive()
            if not reap_failed:
                process.close()
            if receiving:
                receiver.join(timeout=0.5)
            parent.close()
            if receiving and receiver.is_alive():
                receiver.join(timeout=0.5)
            if reap_failed or (receiving and receiver.is_alive()):
                raise FreeMarketDataError("FREE_DATA_WORKER_REAP_FAILED", "daily worker or receiver could not be stopped")
    check_wait()
    if time.monotonic() >= deadline:
        raise FreeMarketDataError("FREE_DATA_OPERATION_TIMEOUT", "guarded daily operation timed out")
    return result
