"""Bounded, research-only RAW daily history adapter for official iFinD QuantAPI.

The adapter accepts credentials from the caller's protected settings binding.
It never reads a settings or secret store, persists an access token, or changes
provider credentials. Public QuantAPI documentation confirms RAW OHLC, but does
not publish the daily volume/amount units or the Beijing market code grammar;
those fields stay explicitly unavailable until that contract is confirmed.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
from typing import Any, Callable, Mapping
from urllib.parse import unquote, urlsplit


PROVIDER_ID = "IFIND"
DAILY_ADAPTER_VERSION = "AQN-IFIND-DAILY/1"
UPSTREAM_ID = "THS_QUANTAPI_CMD_HISTORY_QUOTATION"
BASE_URL = "https://quantapi.51ifind.com/api/v1"
HISTORY_PATH = "/cmd_history_quotation"
HISTORY_DATA_PATH = "/history_data"
MINUTE_PATH = "/high_frequency"
# Official THS_HF defines the empty value as Beijing time. The historical
# spelling is accepted only by the original stored-response codec below.
_MINUTE_TIMEFORMAT = ""
_LEGACY_MINUTE_TIMEFORMAT = "BeiJingTime"
QUOTE_PATH = "/real_time_quotation"
REPORT_PATH = "/report_query"
MAX_REPORT_ROWS = 200
_REPORT_FIELDS = {"reportDate": "report_date", "thscode": "thscode", "secName": "sec_name",
                  "ctime": "ctime", "reportTitle": "report_title", "pdfURL": "pdf_url", "seq": "seq"}
_REPORT_TEXT_LIMITS = {"sec_name": 128, "ctime": 64, "report_title": 1000, "pdf_url": 2048, "seq": 40}
SECURITY_PATH = "/ds_service_basic/api/v1/get_entities"
SECURITY_URL = "https://quantapi.51ifind.com" + SECURITY_PATH
MAX_SECURITY_CANDIDATES = 20
TOKEN_PATH = "/get_access_token"
_DAILY_URLS = frozenset({BASE_URL + HISTORY_PATH, BASE_URL + HISTORY_DATA_PATH})
_HISTORY_URLS = _DAILY_URLS | {BASE_URL + MINUTE_PATH}
_PRICE_RESPONSE_URLS = _HISTORY_URLS | {BASE_URL + QUOTE_PATH}
MAX_RESPONSE_BYTES = 2_000_000
MAX_ROWS = 5_000
MAX_DATE_SPAN_DAYS = 20_000
MAX_TIMEOUT_SECONDS = 30
_SYMBOL_RE = re.compile(r"^(?P<code>[0-9]{6})\.(?P<market>SH|SZ|BJ)$")
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_PERMISSION_MARKERS = (
    "权限", "无权", "未授权", "permission", "not authorized",
    "unauthorized", "no permission", "entitlement",
)


class IfindHistoryError(ValueError):
    """Stable, non-sensitive request/configuration error."""

    def __init__(self, code: str, *, provider_error_code: int | None = None) -> None:
        super().__init__(code)
        self.code = code
        self.provider_error_code = provider_error_code


def history_protocol_contract(value: str = "cmd_history_quotation") -> dict[str, Any]:
    """Return a fresh public contract for one explicitly supported protocol."""
    if type(value) is not str or value not in {"cmd_history_quotation", "history_data"}:
        raise IfindHistoryError("IFIND_HISTORY_PROTOCOL_UNSUPPORTED")
    if value == "cmd_history_quotation":
        return {
            "history_protocol": value, "endpoint": HISTORY_PATH,
            "provider_contract_id": "ifind_daily_history",
            "adapter_version": DAILY_ADAPTER_VERSION, "upstream": UPSTREAM_ID,
            "adjust_parameter": {"CPS": 1},
        }
    return {
        "history_protocol": value, "endpoint": HISTORY_DATA_PATH,
        "provider_contract_id": "ifind_history_data",
        "adapter_version": "AQN-IFIND-HISTORY-DATA/1",
        "upstream": "THS_QUANTAPI_HISTORY_DATA", "adjust_parameter": {},
    }


def _daily_query(symbol: str, start: str, end: str, history_protocol: str) -> dict[str, Any]:
    contract = history_protocol_contract(history_protocol)
    body = {
        "codes": symbol, "indicators": "open,high,low,close",
        "startdate": start, "enddate": end,
        "functionpara": {
            "Interval": "D", **contract["adjust_parameter"],
            "Fill": "Omit", "Currency": "YSHB",
        },
    }
    return {"reqBody": body} if history_protocol == "history_data" else body


def _validate_history_data_echo(payload: Mapping[str, Any], query: Mapping[str, Any]) -> None:
    """Accept only the exact request echo subset supported by this adapter.

    The protocol describes an echo but does not specify its representation.
    Other forms are rejected rather than inferring an adjustment basis.
    """
    if "inputParams" not in payload:
        return
    echo = payload["inputParams"]
    if (not isinstance(echo, Mapping)
            or (echo != query and echo != query["reqBody"])):
        raise IfindHistoryError("IFIND_RESPONSE_REQUEST_MISMATCH")


@dataclass(frozen=True)
class _HttpReply:
    status_code: int
    payload: Mapping[str, Any] | None
    raw_body: bytes | None = None


class _FetchFailure(Exception):
    def __init__(
        self, code: str, *, http_status: int | None = None,
        provider_error_code: int | None = None,
    ) -> None:
        super().__init__(code)
        self.code = code
        self.http_status = http_status
        self.provider_error_code = provider_error_code


class _RequestsTransport:
    """HTTPS JSON transport with explicit redirect and response-size bounds."""

    def post(
        self, url: str, *, headers: Mapping[str, str], json_body: Mapping[str, Any],
        timeout: float, before_wire=None,
    ) -> _HttpReply:
        try:
            import requests
        except ImportError:
            raise _FetchFailure("IFIND_HTTP_CLIENT_UNAVAILABLE") from None

        try:
            with requests.Session() as session:
                session.trust_env = False
                if before_wire is not None:
                    before_wire()
                with session.post(
                    url,
                    headers=dict(headers),
                    json=dict(json_body),
                    timeout=timeout,
                    verify=True,
                    allow_redirects=False,
                    stream=True,
                ) as response:
                    status = response.status_code
                    if type(status) is not int:
                        raise _FetchFailure("IFIND_HTTP_RESPONSE_INVALID")
                    if 300 <= status < 400 or status in (401, 403) or not 200 <= status < 300:
                        return _HttpReply(status, None)
                    raw = bytearray()
                    for chunk in response.iter_content(chunk_size=65_536):
                        if before_wire is not None:
                            before_wire.check_current()
                        if not chunk:
                            continue
                        raw.extend(chunk)
                        if len(raw) > MAX_RESPONSE_BYTES:
                            raise _FetchFailure("IFIND_RESPONSE_TOO_LARGE")
                    try:
                        payload = json.loads(raw)
                    except (UnicodeError, ValueError, json.JSONDecodeError):
                        raise _FetchFailure("IFIND_RESPONSE_JSON_INVALID") from None
                    if not isinstance(payload, Mapping):
                        raise _FetchFailure("IFIND_RESPONSE_OBJECT_REQUIRED")
                    # Authentication responses may contain issued credentials.
                    # Only original history HTTP bodies can become source evidence.
                    return _HttpReply(
                        status, payload,
                        bytes(raw) if url in _PRICE_RESPONSE_URLS | {BASE_URL + REPORT_PATH} else None,
                    )
        except _FetchFailure:
            raise
        except Exception as exc:
            if before_wire is not None:
                from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
                if isinstance(exc, AnalysisSnapshotAcquisitionError):
                    raise
            # Requests exceptions can include URLs, headers, and response data.
            raise _FetchFailure("IFIND_NETWORK_ERROR") from None


    def get(self, url: str, *, headers: Mapping[str, str], params: Mapping[str, str], timeout: float, before_wire=None) -> _HttpReply:
        """Single fixed official entity search; no redirects, proxies or retries."""
        if url != SECURITY_URL:
            raise _FetchFailure("IFIND_SECURITY_ENDPOINT_INVALID")
        try:
            import requests
        except ImportError:
            raise _FetchFailure("IFIND_HTTP_CLIENT_UNAVAILABLE") from None
        try:
            with requests.Session() as session:
                session.trust_env = False
                if before_wire is not None:
                    before_wire()
                with session.get(url, headers=dict(headers), params=dict(params), timeout=timeout,
                                 verify=True, allow_redirects=False, stream=True) as response:
                    status = response.status_code
                    if type(status) is not int:
                        raise _FetchFailure("IFIND_HTTP_RESPONSE_INVALID")
                    if not 200 <= status < 300:
                        return _HttpReply(status, None)
                    raw = bytearray()
                    for chunk in response.iter_content(chunk_size=65_536):
                        if before_wire is not None:
                            before_wire.check_current()
                        if chunk:
                            raw.extend(chunk)
                            if len(raw) > MAX_RESPONSE_BYTES:
                                raise _FetchFailure("IFIND_RESPONSE_TOO_LARGE")
                    return _HttpReply(status, None, bytes(raw))
        except _FetchFailure:
            raise
        except Exception as exc:
            if before_wire is not None:
                from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
                if isinstance(exc, AnalysisSnapshotAcquisitionError):
                    raise
            raise _FetchFailure("IFIND_NETWORK_ERROR") from None


def _assert_ifind_analysis_network_unlocked(guard):
    import threading
    from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError, AnalysisSnapshotAttemptGuard
    if type(guard) is not AnalysisSnapshotAttemptGuard:
        raise AnalysisSnapshotAcquisitionError("IFIND_ANALYSIS_ATTEMPT_OWNER_REQUIRED")
    with guard.lease._close_lock:
        if guard.lease._active_operations.get(threading.get_ident(), 0):
            raise AnalysisSnapshotAcquisitionError("IFIND_ANALYSIS_NETWORK_LEASE_HELD")


class _IfindAnalysisTransport:
    """One original DATA guard admission per real fixed-endpoint wire send."""

    def __init__(self, *, guard, scope, assert_revision):
        self.guard, self.scope, self.assert_revision = guard, dict(scope), assert_revision
        self.transport = _RequestsTransport()

    def _call(self, method, url, *, headers, timeout, body):
        import time
        from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
        expected = {
            ("get", SECURITY_URL): ("ENTITY_LOOKUP", SECURITY_PATH),
            ("post", BASE_URL + MINUTE_PATH): ("MINUTE_OBSERVATION", MINUTE_PATH),
            ("post", BASE_URL + TOKEN_PATH): ("REFRESH_ACCESS_TOKEN", TOKEN_PATH),
        }
        try:
            operation, endpoint = expected[(method, url)]
            if operation == "ENTITY_LOOKUP":
                wanted = {"entities": json.dumps([self.scope["security_query"]], ensure_ascii=False), "market": "A股"}
                if self.scope["security_query"] is None or body != wanted:
                    raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_IFIND_SCOPE_INVALID")
            elif operation == "MINUTE_OBSERVATION":
                if body != _minute_observation_query(self.scope["symbol"], _minute_time(self.scope["start"]), _minute_time(self.scope["end"])):
                    raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_IFIND_SCOPE_INVALID")
            elif body != {}:
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_IFIND_SCOPE_INVALID")
            _assert_ifind_analysis_network_unlocked(self.guard)
            self.assert_revision()
            request = {**self.scope, "operation": operation, "endpoint": endpoint}
            with self.guard(request) as original_before_wire:
                def before_wire():
                    self.assert_revision()
                    original_before_wire()
                    _assert_ifind_analysis_network_unlocked(self.guard)
                before_wire.check_current = original_before_wire.check_current
                left = self.guard.deadline - time.monotonic()
                if left <= 0:
                    raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_REFRESH_EXPIRED")
                kwargs = {"headers": headers, "timeout": min(timeout, left), "before_wire": before_wire}
                reply = (self.transport.get(url, params=body, **kwargs) if method == "get"
                         else self.transport.post(url, json_body=body, **kwargs))
                original_before_wire.validate_result()
                self.assert_revision()
                return reply
        except (AnalysisSnapshotAcquisitionError, IfindHistoryError) as exc:
            raise _FetchFailure(exc.code) from None
        except KeyError:
            raise _FetchFailure("ANALYSIS_SOURCE_IFIND_SCOPE_INVALID") from None

    def post(self, url, *, headers, json_body, timeout):
        return self._call("post", url, headers=headers, timeout=timeout, body=json_body)

    def get(self, url, *, headers, params, timeout):
        return self._call("get", url, headers=headers, timeout=timeout, body=params)


def validate_security_query(query: Any) -> str:
    if (type(query) is not str or query != query.strip() or not 1 <= len(query) <= 30
            or any(ord(char) < 0x20 or ord(char) == 0x7f for char in query)
            or "://" in query or "www." in query.casefold()):
        raise IfindHistoryError("IFIND_SECURITY_QUERY_INVALID")
    return query


class IfindHistoryAdapter:
    """Fetch one bounded RAW daily series from the official iFinD QuantAPI."""

    def __init__(
        self,
        config: Mapping[str, Any],
        credentials: Mapping[str, Any],
        *,
        transport: Any | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if not isinstance(config, Mapping) or config.get("provider_id") != PROVIDER_ID:
            raise IfindHistoryError("IFIND_CONFIG_INVALID")
        contract = history_protocol_contract(config.get("history_protocol", "cmd_history_quotation"))
        if config.get("connection_mode", "http") != "http":
            raise IfindHistoryError("IFIND_CONNECTION_MODE_UNSUPPORTED")
        configured_base = config.get("base_url", BASE_URL)
        if type(configured_base) is not str or configured_base.rstrip("/") != BASE_URL:
            raise IfindHistoryError("IFIND_BASE_URL_UNSUPPORTED")
        auth_mode = config.get("auth_mode")
        if auth_mode not in {"access_token", "refresh_token"}:
            raise IfindHistoryError("IFIND_AUTH_MODE_UNSUPPORTED")
        if not isinstance(credentials, Mapping):
            raise IfindHistoryError("IFIND_CREDENTIALS_INVALID")
        required_key = auth_mode
        if set(credentials) != {required_key}:
            raise IfindHistoryError("IFIND_CREDENTIALS_INVALID")
        credential = credentials.get(required_key)
        if (type(credential) is not str or not credential.strip()
                or len(credential) > 4096 or "\r" in credential or "\n" in credential):
            raise IfindHistoryError("IFIND_CREDENTIALS_INVALID")
        timeout = config.get("timeout", 20)
        if (type(timeout) not in (int, float) or isinstance(timeout, bool)
                or timeout < 1 or timeout > 60):
            raise IfindHistoryError("IFIND_TIMEOUT_INVALID")
        if transport is not None and not callable(getattr(transport, "post", None)):
            raise IfindHistoryError("IFIND_TRANSPORT_INVALID")
        self._auth_mode = auth_mode
        self._history_protocol = contract["history_protocol"]
        # Keep only the active credential in memory for this adapter instance.
        # It is never included in result metadata or diagnostics.
        self._credential = credential
        self._timeout = min(float(timeout), MAX_TIMEOUT_SECONDS)
        self._transport = transport or _RequestsTransport()
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def fetch_daily(
        self, symbol: str, start: str, end: str, adjust: str = "raw",
    ) -> dict[str, Any]:
        """Return verified RAW OHLC rows and explicit unresolved data fields."""
        if type(adjust) is not str or adjust != "raw":
            raise IfindHistoryError("IFIND_ADJUSTMENT_UNSUPPORTED")
        start_date = _parse_date(start, "start")
        end_date = _parse_date(end, "end")
        if end_date < start_date:
            raise IfindHistoryError("IFIND_DATE_RANGE_INVALID")
        if (end_date - start_date).days > MAX_DATE_SPAN_DAYS:
            raise IfindHistoryError("IFIND_DATE_RANGE_LIMIT")
        match = _SYMBOL_RE.fullmatch(symbol) if type(symbol) is str else None
        if match is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")

        fetched_at = _timestamp(self._clock)
        source = self._source(fetched_at)
        missing = _unit_gaps(self._history_protocol)
        if match.group("market") == "BJ":
            source["status"] = "UNSUPPORTED_CODE_MAPPING"
            missing.append({
                "provider_id": PROVIDER_ID,
                "code": "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED",
                "field": "symbol",
            })
            return {"rows": [], "source": source, "missing": missing}

        try:
            token = self._access_token()
            contract = history_protocol_contract(self._history_protocol)
            query = _daily_query(
                symbol, start_date.isoformat(), end_date.isoformat(), self._history_protocol,
            )
            acquired_start = _timestamp(self._clock)
            reply = self._post_reply(
                BASE_URL + contract["endpoint"],
                headers={
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                    "access_token": token,
                    "ifindlang": "cn",
                },
                body=query,
            )
            acquired_end = _timestamp(self._clock)
            receipts = ()
            if reply.raw_body is not None:
                try:
                    parsed = parse_ifind_daily_response(
                        reply.raw_body, symbol=symbol, start=start, end=end,
                        retrieved_at=fetched_at, forbidden_values=(self._credential, token),
                        history_protocol=self._history_protocol,
                    )
                except IfindHistoryError as exc:
                    raise _FetchFailure(
                        exc.code, provider_error_code=exc.provider_error_code,
                    ) from None
                rows = parsed["rows"]
                from .historical_source_receipts import (
                    HistoricalSourceFetchReceipt, HistoricalSourceReceiptError,
                )
                try:
                    receipt = HistoricalSourceFetchReceipt.create(
                        provider_id=PROVIDER_ID,
                        provider_contract_id=contract["provider_contract_id"],
                        adapter_version=contract["adapter_version"], upstream=contract["upstream"],
                        symbol=match.group("code"),
                        instrument_id=f"CN.{match.group('market')}.{match.group('code')}",
                        begin_date=start, end_date=end, adjustment="raw", query=query,
                        outcome="SCHEMA_ERROR" if rows else "EMPTY_RESPONSE",
                        acquired_at_start=acquired_start, acquired_at_end=acquired_end,
                        evidence_kind="HTTP_RESPONSE_BYTES", evidence_bytes=reply.raw_body,
                        http_status=reply.status_code,
                        row_dates=tuple(row["date"] for row in rows),
                        source_row_sha256=parsed["source_row_sha256"],
                        normalized_row_set_sha256=None,
                        error_code="IFIND_VOLUME_AMOUNT_UNVERIFIED" if rows else None,
                        error_type="UNVERIFIED_UNITS" if rows else None,
                    )
                except HistoricalSourceReceiptError:
                    raise _FetchFailure("IFIND_RESPONSE_INVALID") from None
                receipts = (receipt,)
            else:
                # Legacy injected mappings retain their original semantics.
                # Encoding here only checks safety; it is never archived or
                # presented as the provider's original response bytes.
                payload = reply.payload
                assert isinstance(payload, Mapping)
                try:
                    _safe_ifind_daily_response(
                        json.dumps(dict(payload), ensure_ascii=False, separators=(",", ":"),
                                   allow_nan=False).encode("utf-8"),
                        forbidden_values=(self._credential, token),
                    )
                    if self._history_protocol == "history_data":
                        _validate_history_data_echo(payload, query)
                except IfindHistoryError as exc:
                    raise _FetchFailure(exc.code) from None
                self._check_provider_status(payload)
                rows = self._parse_rows(
                    payload, symbol=symbol, start=start_date, end=end_date,
                    fetched_at=fetched_at,
                )
        except _FetchFailure as exc:
            source["status"] = exc.code
            entry: dict[str, Any] = {"provider_id": PROVIDER_ID, "code": exc.code}
            if exc.http_status is not None:
                entry["http_status"] = exc.http_status
            if exc.provider_error_code is not None:
                entry["provider_error_code"] = exc.provider_error_code
            missing.append(entry)
            return {"rows": [], "source": source, "missing": missing}

        source["status"] = "AVAILABLE" if rows else "NO_DATA"
        if not rows:
            missing.append({"provider_id": PROVIDER_ID, "code": "IFIND_NO_DATA"})
        result = {"rows": rows, "source": source, "missing": missing}
        if receipts:
            result["_source_fetch_receipts"] = receipts
        return result

    def fetch_minutes(self, symbol: str, start: str, end: str, adjust: str = "raw") -> dict[str, Any]:
        return self._fetch_minutes(symbol, start, end, adjust)

    def fetch_minutes_by_security(self, query: str, symbol: str, start: str, end: str,
                                  *, selection_guard=None) -> dict[str, Any]:
        if type(symbol) is not str or _SYMBOL_RE.fullmatch(symbol) is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        result, token = self._search_security(query)
        if result["error_code"] is not None:
            raise IfindHistoryError(result["error_code"])
        matches = [row for row in result["candidates"] if row["symbol"] == symbol]
        if len(matches) != 1:
            raise IfindHistoryError("IFIND_SECURITY_SELECTION_MISMATCH")
        if selection_guard is not None:
            selection_guard()
        response = self._fetch_minutes(symbol, start, end, entity_verified=True, access_token=token)
        response["security"] = {"query": query, "name": matches[0]["name"], "symbol": symbol,
                                "verification": "IFIND_GET_ENTITIES_RECHECKED"}
        return response

    def _fetch_minutes(self, symbol: str, start: str, end: str, adjust: str = "raw",
                       *, entity_verified=False, access_token=None) -> dict[str, Any]:
        """Fetch one day of original one-minute OHLC without inventing liquidity.

        Official high_frequency uses CPS=no (not the daily endpoint's CPS=1).
        No volume/amount unit is established by the published contract, so this
        response is for price display/research and cannot qualify Paper fills.
        """
        if adjust != "raw":
            raise IfindHistoryError("IFIND_ADJUSTMENT_UNSUPPORTED")
        begin, finish = _minute_time(start), _minute_time(end)
        if (begin.date() != finish.date() or begin > finish
                or not _minute_session_time(begin) or not _minute_session_time(finish)):
            raise IfindHistoryError("IFIND_MINUTE_RANGE_INVALID")
        match = _SYMBOL_RE.fullmatch(symbol) if type(symbol) is str else None
        if match is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        fetched_at = _timestamp(self._clock)
        source = {
            "provider_id": PROVIDER_ID, "provider_contract_id": "ifind_minute_ohlc",
            "adapter_version": "AQN-IFIND-MINUTE-OHLC/1",
            "upstream": "THS_QUANTAPI_HIGH_FREQUENCY", "endpoint": MINUTE_PATH,
            "symbol": symbol, "interval": "1m", "adjust": "raw",
            "adjust_parameter": {"CPS": "no"}, "timezone": "Asia/Shanghai",
            "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
            "fetched_at": fetched_at, "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED",
            "paper_data_eligible": False, "execution_authority": False,
        }
        missing = [{"provider_id": PROVIDER_ID, "field": field,
                    "code": "IFIND_MINUTE_" + field.upper() + "_UNIT_UNDOCUMENTED"}
                   for field in ("volume", "amount")]
        if match.group("market") == "BJ" and not entity_verified:
            source["status"] = "UNSUPPORTED_CODE_MAPPING"
            missing.append({"provider_id": PROVIDER_ID, "field": "symbol",
                            "code": "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"})
            return {"rows": [], "source": source, "missing": missing}
        query = {
            "codes": symbol, "indicators": "open,high,low,close",
            "starttime": begin.strftime("%Y-%m-%d %H:%M:%S"),
            "endtime": finish.strftime("%Y-%m-%d %H:%M:%S"),
            "functionpara": {"Interval": "1", "Fill": "Original", "CPS": "no",
                             "Timeformat": _MINUTE_TIMEFORMAT},
        }
        try:
            token = access_token if access_token is not None else self._access_token()
            reply = self._post_reply(
                BASE_URL + MINUTE_PATH,
                headers={"Accept": "application/json", "Content-Type": "application/json",
                         "access_token": token, "ifindlang": "cn"}, body=query,
            )
            raw = reply.raw_body
            # Injected mappings are parsed but never called original HTTP bytes.
            inspection = _inspect_ifind_minute_response(
                raw if raw is not None else json.dumps(dict(reply.payload), ensure_ascii=False,
                    allow_nan=False, separators=(",", ":")).encode("utf-8"),
                symbol=symbol, start=start, end=end, retrieved_at=fetched_at,
                forbidden_values=(self._credential, token), entity_verified=entity_verified,
            )
            rows = inspection["rows"]
            missing.extend(inspection["missing"])
        except (IfindHistoryError, _FetchFailure) as exc:
            source["status"] = exc.code
            missing.append({"provider_id": PROVIDER_ID, "code": exc.code})
            return {"rows": [], "source": source, "missing": missing}
        gap_count = len({item["timestamp"] for item in missing if item.get("code") == "IFIND_MINUTE_PRICE_MISSING"})
        source["status"] = "AVAILABLE" if rows else ("IFIND_MINUTE_NO_COMPLETE_PRICES" if gap_count else "NO_DATA")
        source["price_gap_count"] = gap_count
        source["price_completeness"] = "PARTIAL" if gap_count else "UNATTESTED"
        source["response_evidence"] = {
            "kind": "HTTP_RESPONSE_BYTES" if raw is not None else "UNAVAILABLE",
            "sha256": hashlib.sha256(raw).hexdigest() if raw is not None else None,
        }
        result = {"rows": rows, "source": source, "missing": missing}
        if raw is not None:
            result["_source_response_bytes"] = raw
        return result

    def fetch_minute_observation(self, symbol: str, start: str, end: str) -> dict[str, Any]:
        return self._fetch_minute_observation(symbol, start, end)

    def fetch_minute_observation_by_security(self, query, symbol, start, end, *, selection_guard=None):
        captured = []
        first = _timestamp(self._clock)
        result, token = self._search_security(query, capture=captured)
        if result["error_code"] is not None:
            raise IfindHistoryError(result["error_code"])
        if len(captured) != 1:
            raise IfindHistoryError("IFIND_SECURITY_RESPONSE_EVIDENCE_UNAVAILABLE")
        security = parse_ifind_security_response(captured[0], query=query, symbol=symbol,
                                                forbidden_values=(self._credential, token))
        last = _timestamp(self._clock)
        if selection_guard is not None:
            selection_guard()
        response = self._fetch_minute_observation(symbol, start, end, access_token=token,
            security_response=captured[0], security_query=query)
        response["source"]["security"] = {**security, "response_sha256": hashlib.sha256(captured[0]).hexdigest(),
            "acquired_at_start": first, "retrieved_at": last}
        response["_security_response_bytes"] = captured[0]
        return response

    def _fetch_minute_observation(self, symbol, start, end, *, access_token=None,
                                  security_response=None, security_query=None):
        begin, finish = _minute_time(start), _minute_time(end)
        if (begin.date() != finish.date() or begin > finish
                or not _minute_session_time(begin) or not _minute_session_time(finish)):
            raise IfindHistoryError("IFIND_MINUTE_RANGE_INVALID")
        if security_response is not None:
            parse_ifind_security_response(security_response, query=security_query, symbol=symbol,
                                          forbidden_values=(self._credential, access_token))
        elif type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", symbol) is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        started = _timestamp(self._clock)
        source = {"provider_id": PROVIDER_ID, "provider_contract_id": "ifind_minute_observation",
            "adapter_version": "AQN-IFIND-MINUTE-OBSERVATION/2", "upstream": "THS_QUANTAPI_HIGH_FREQUENCY",
            "endpoint": MINUTE_PATH, "symbol": symbol, "interval": "1m", "adjust": "raw",
            "timezone": "Asia/Shanghai", "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
            "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED", "timestamp_basis": "UNVERIFIED",
            "rights_status": "UNKNOWN", "source_authenticity": "UNVERIFIED",
            "paper_data_eligible": False, "execution_authority": False, "model_input_authorized": False,
            "acquired_at_start": started, "status": "UNAVAILABLE"}
        query = _minute_observation_query(symbol, begin, finish)
        try:
            token = access_token or self._access_token()
            reply = self._post_reply(BASE_URL + MINUTE_PATH,
                headers={"Accept": "application/json", "Content-Type": "application/json", "access_token": token,
                         "ifindlang": "cn"}, body=query)
            if reply.raw_body is None:
                raise IfindHistoryError("IFIND_MINUTE_RESPONSE_EVIDENCE_UNAVAILABLE")
            rows, missing = parse_ifind_minute_observation_response(reply.raw_body, symbol=symbol, start=start,
                end=end, forbidden_values=(self._credential, token),
                security_response=security_response, security_query=security_query)
            finished = _timestamp(self._clock)
            if datetime.fromisoformat(finished.replace("Z", "+00:00")) < datetime.fromisoformat(started.replace("Z", "+00:00")):
                raise IfindHistoryError("IFIND_CLOCK_INVALID")
            source.update(acquired_at_end=finished, retrieved_at=finished,
                          status="AVAILABLE" if rows else "NO_DATA",
                          response_evidence={"kind": "HTTP_RESPONSE_BYTES", "sha256": hashlib.sha256(reply.raw_body).hexdigest()})
            return {"rows": rows, "missing": missing, "source": source, "_source_response_bytes": reply.raw_body}
        except (IfindHistoryError, _FetchFailure) as exc:
            source.update(status=exc.code, acquired_at_end=None, retrieved_at=None)
            return {"rows": [], "missing": [{"code": exc.code}], "source": source}

    def fetch_minute_raw_liquidity(self, symbol: str, start: str, end: str) -> dict[str, Any]:
        begin, finish = _minute_time(start), _minute_time(end)
        if (begin.date() != finish.date() or begin > finish
                or not _minute_session_time(begin) or not _minute_session_time(finish)):
            raise IfindHistoryError("IFIND_MINUTE_RANGE_INVALID")
        if type(symbol) is not str or _SYMBOL_RE.fullmatch(symbol) is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        if symbol.endswith(".BJ"):
            raise IfindHistoryError("IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED")
        source = {"provider_id": PROVIDER_ID, "provider_contract_id": "ifind_minute_raw_liquidity",
            "upstream": "THS_QUANTAPI_HIGH_FREQUENCY", "endpoint": MINUTE_PATH,
            "symbol": symbol, "requested_start": begin.isoformat(), "requested_end": finish.isoformat(),
            "volume_unit": "UNVERIFIED", "amount_unit": "UNVERIFIED", "rights_status": "UNKNOWN",
            "retrieved_at": _timestamp(self._clock), "status": "UNAVAILABLE"}
        query = {"codes": symbol, "indicators": "volume,amount",
            "starttime": begin.strftime("%Y-%m-%d %H:%M:%S"),
            "endtime": finish.strftime("%Y-%m-%d %H:%M:%S"),
            "functionpara": {"Interval": "1", "Fill": "Original", "CPS": "no", "Timeformat": _MINUTE_TIMEFORMAT}}
        rows, missing, error = [], [], None
        try:
            token = self._access_token()
            reply = self._post_reply(BASE_URL + MINUTE_PATH,
                headers={"Accept": "application/json", "Content-Type": "application/json",
                         "access_token": token, "ifindlang": "cn"}, body=query)
            raw = reply.raw_body
            if raw is None:
                raw = json.dumps(dict(reply.payload), ensure_ascii=False, allow_nan=False,
                                 separators=(",", ":")).encode("utf-8")
            document = _safe_ifind_daily_response(raw, forbidden_values=(self._credential, token))
            self._check_provider_status(document)
            if "inputParams" in document and document["inputParams"] != query:
                raise _FetchFailure("IFIND_RESPONSE_REQUEST_MISMATCH")
            rows, missing = _parse_minute_raw_liquidity(document, symbol=symbol, begin=begin, finish=finish)
            source["status"] = "NO_DATA" if not rows else "PARTIAL" if missing else "OK"
        except (IfindHistoryError, _FetchFailure) as exc:
            rows, missing, error = [], [], exc.code
        return {"provider_id": PROVIDER_ID, "operation": "minute_raw_liquidity", "symbol": symbol,
            "interval": "1m", "rows": rows, "source": source, "missing": missing, "error_code": error,
            "paper_data_eligible": False, "model_input_authorized": False,
            "execution_authority": False, "cache_status": "NOT_STORED"}

    def search_security(self, query: str) -> dict[str, Any]:
        return self._search_security(query)[0]

    def _search_security(self, query: str, *, capture=None) -> tuple[dict[str, Any], str | None]:
        query = validate_security_query(query)
        if self._credential in query:
            raise IfindHistoryError("IFIND_SECURITY_QUERY_INVALID")
        source = {
            "provider_id": PROVIDER_ID, "provider_contract_id": "ifind_security_search",
            "upstream": "THS_QUANTAPI_GET_ENTITIES", "endpoint": SECURITY_PATH,
            "market": "A股", "query": query, "retrieved_at": _timestamp(self._clock),
            "status": "UNAVAILABLE", "rights_status": "UNKNOWN",
        }
        token, candidates, error = None, [], None
        try:
            token = self._access_token()
            try:
                reply = self._transport.get(SECURITY_URL, headers={"Accept": "application/json", "access_token": token},
                    params={"entities": json.dumps([query], ensure_ascii=False), "market": "A股"}, timeout=self._timeout)
            except _FetchFailure:
                raise
            except Exception:
                raise _FetchFailure("IFIND_NETWORK_ERROR") from None
            if isinstance(reply, Mapping):
                reply = _HttpReply(200, reply)
            if not isinstance(reply, _HttpReply) or type(reply.status_code) is not int:
                raise _FetchFailure("IFIND_HTTP_RESPONSE_INVALID")
            status = reply.status_code
            if 300 <= status < 400:
                raise _FetchFailure("IFIND_REDIRECT_REJECTED")
            if status in (401, 403):
                raise _FetchFailure("IFIND_HTTP_AUTH_DENIED")
            if not 200 <= status < 300:
                raise _FetchFailure("IFIND_HTTP_ERROR")
            raw = reply.raw_body
            if raw is None:
                try:
                    raw = json.dumps(dict(reply.payload), ensure_ascii=False, allow_nan=False).encode("utf-8")
                except (ValueError, TypeError):
                    raise _FetchFailure("IFIND_RESPONSE_JSON_INVALID") from None
            payload = _safe_ifind_daily_response(raw, forbidden_values=(self._credential, token))
            if not isinstance(payload, Mapping):
                raise _FetchFailure("IFIND_RESPONSE_OBJECT_REQUIRED")
            candidates = _security_candidates(payload)
            if capture is not None:
                if reply.raw_body is None:
                    raise IfindHistoryError("IFIND_SECURITY_RESPONSE_EVIDENCE_UNAVAILABLE")
                capture.append(reply.raw_body)
            source["status"] = "OK" if candidates else "NO_MATCH"
        except (IfindHistoryError, _FetchFailure) as exc:
            candidates, error = [], exc.code
        source["retrieved_at"] = _timestamp(self._clock)
        return ({"provider_id": PROVIDER_ID, "operation": "search_security", "query": query,
                 "candidates": candidates, "source": source, "error_code": error,
                 "paper_data_eligible": False, "model_input_authorized": False,
                 "execution_authority": False, "cache_status": "NOT_STORED"}, token)

    def quote_by_security(self, query: str, symbol: str, *, selection_guard=None) -> dict[str, Any]:
        if type(symbol) is not str or _SYMBOL_RE.fullmatch(symbol) is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        result, token = self._search_security(query)
        if result["error_code"] is not None:
            raise IfindHistoryError(result["error_code"])
        matches = [row for row in result["candidates"] if row["symbol"] == symbol]
        if len(matches) != 1:
            raise IfindHistoryError("IFIND_SECURITY_SELECTION_MISMATCH")
        if selection_guard is not None:
            selection_guard()
        response = self._fetch_quote(symbol, entity_verified=True, access_token=token)
        response["security"] = {"query": query, "name": matches[0]["name"], "symbol": symbol,
                                "verification": "IFIND_GET_ENTITIES_RECHECKED"}
        return response

    def fetch_quote(self, symbol: str) -> dict[str, Any]:
        return self._fetch_quote(symbol)

    def fetch_reports(self, symbol: str, start: str, end: str, *, report_type=None, selection_guard=None) -> dict[str, Any]:
        """Explicit list read; no PDF retrieval, storage, model or trading grant."""
        query = report_query_request(symbol, start, end, report_type=report_type)
        result = report_query_result(symbol, start, end, report_type=report_type,
                                     retrieved_at=_timestamp(self._clock))
        try:
            if selection_guard is not None:
                selection_guard()
            token = self._access_token()
            if selection_guard is not None:
                selection_guard()
            reply = self._post_reply(BASE_URL + REPORT_PATH, headers={
                "Accept": "application/json", "Content-Type": "application/json",
                "access_token": token, "ifindlang": "cn"}, body=query)
            raw = reply.raw_body
            if raw is None:
                raw = json.dumps(dict(reply.payload), ensure_ascii=False, allow_nan=False).encode("utf-8")
            parsed = parse_ifind_report_response(raw, symbol=symbol, start=start, end=end,
                report_type=report_type, forbidden_values=(self._credential, token))
            result.update(parsed)
        except (IfindHistoryError, _FetchFailure) as exc:
            result["error_code"] = exc.code
        result["source"].update(status=result["status"], retrieved_at=_timestamp(self._clock))
        return result

    def _fetch_quote(self, symbol: str, *, entity_verified=False, access_token=None) -> dict[str, Any]:
        """Read one original quote; endpoint choice grants no freshness or trading authority."""
        match = _SYMBOL_RE.fullmatch(symbol) if type(symbol) is str else None
        if match is None:
            raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
        source = {
            "provider_id": PROVIDER_ID, "provider_contract_id": "ifind_realtime_quote",
            "upstream": "THS_QUANTAPI_REAL_TIME_QUOTATION", "endpoint": QUOTE_PATH,
            "symbol": symbol, "status": "UNAVAILABLE", "provider_time": None,
            "retrieved_at": _timestamp(self._clock), "freshness_status": "UNVERIFIED",
        }
        quote = dict.fromkeys(("open", "high", "low", "latest"))
        missing = []
        error_code = None
        try:
            if match.group("market") == "BJ" and not entity_verified:
                raise _FetchFailure("IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED")
            query = {"codes": symbol, "indicators": "open,high,low,latest"}
            token = access_token if access_token is not None else self._access_token()
            reply = self._post_reply(BASE_URL + QUOTE_PATH, headers={
                "Accept": "application/json", "Content-Type": "application/json",
                "access_token": token, "ifindlang": "cn"}, body=query)
            source["retrieved_at"] = _timestamp(self._clock)
            raw = reply.raw_body
            if raw is None:
                raw = json.dumps(dict(reply.payload), ensure_ascii=False, allow_nan=False).encode("utf-8")
            payload = _safe_ifind_daily_response(raw, forbidden_values=(self._credential, token))
            if not isinstance(payload, Mapping):
                raise _FetchFailure("IFIND_RESPONSE_OBJECT_REQUIRED")
            message = payload.get("errmsg")
            message = message.casefold() if type(message) is str else ""
            if (type(payload.get("errorcode")) is int and payload["errorcode"] != 0
                    and any(word in message for word in ("token", "令牌"))
                    and any(word in message for word in ("expired", "过期", "失效"))):
                raise _FetchFailure("IFIND_AUTH_EXPIRED")
            self._check_provider_status(payload)
            if "inputParams" in payload and payload["inputParams"] != query:
                raise _FetchFailure("IFIND_RESPONSE_REQUEST_MISMATCH")
            tables = payload.get("tables")
            if tables == []:
                raise _FetchFailure("IFIND_QUOTE_NO_DATA")
            if type(tables) is not list or len(tables) != 1 or not isinstance(tables[0], Mapping):
                raise _FetchFailure("IFIND_QUOTE_SHAPE_UNSUPPORTED")
            record = tables[0]
            if record.get("thscode") != symbol:
                raise _FetchFailure("IFIND_RESPONSE_SYMBOL_MISMATCH")
            columns = record.get("table")
            if not isinstance(columns, Mapping):
                raise _FetchFailure("IFIND_QUOTE_SHAPE_UNSUPPORTED")
            prices = {}
            for field in quote:
                column = columns.get(field)
                if column is None:
                    value = None
                elif type(column) is list and len(column) == 1:
                    value = column[0]
                else:
                    raise _FetchFailure("IFIND_QUOTE_SHAPE_UNSUPPORTED")
                if value is None:
                    prices[field] = None
                    missing.append({"field": field, "code": "IFIND_QUOTE_FIELD_MISSING"})
                else:
                    prices[field] = _price(value)
            available = [value for value in prices.values() if value is not None]
            if ((prices["high"] is not None and available and prices["high"] < max(available))
                    or (prices["low"] is not None and available and prices["low"] > min(available))):
                raise _FetchFailure("IFIND_OHLC_INVALID")
            times = record.get("time")
            if times is not None and times != [] and (type(times) is not list or len(times) != 1):
                raise _FetchFailure("IFIND_QUOTE_SHAPE_UNSUPPORTED")
            stamp = times[0] if times else None
            try:
                source["provider_time"] = _quote_time(stamp) if stamp is not None else None
            except ValueError:
                missing.append({"field": "provider_time", "code": "IFIND_QUOTE_TIME_UNSUPPORTED"})
            if stamp is None:
                missing.append({"field": "provider_time", "code": "IFIND_QUOTE_TIME_MISSING"})
            quote = prices
            source["status"] = "PARTIAL" if missing else "OK"
            if not available:
                source["status"] = "UNAVAILABLE"
                error_code = "IFIND_QUOTE_NO_PRICES"
        except (IfindHistoryError, _FetchFailure) as exc:
            quote = dict.fromkeys(quote)
            source["status"], source["provider_time"] = "UNAVAILABLE", None
            error_code = exc.code
            missing = [{"field": "quote", "code": exc.code}]
        return {"provider_id": PROVIDER_ID, "operation": "quote", "symbol": symbol,
                "quote": quote, "source": source, "missing": missing, "error_code": error_code,
                "paper_data_eligible": False, "model_input_authorized": False,
                "execution_authority": False, "cache_status": "NOT_STORED"}

    def _source(self, fetched_at: str) -> dict[str, Any]:
        return {
            "provider_id": PROVIDER_ID,
            **history_protocol_contract(self._history_protocol),
            "adjust": "raw",
            "currency_parameter": "YSHB",
            "price_currency": "PROVIDER_ORIGINAL_CURRENCY",
            "date_basis": "PROVIDER_TRADE_DATE",
            "requested_indicators": ["open", "high", "low", "close"],
            "volume_unit": "UNVERIFIED",
            "amount_unit": "UNVERIFIED",
            "retrieved_at": fetched_at,
            "paper_data_eligible": False,
        }

    def _access_token(self) -> str:
        if self._auth_mode == "access_token":
            return self._credential
        reply = self._post_json(
            BASE_URL + TOKEN_PATH,
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                "refresh_token": self._credential,
                "ifindlang": "cn",
            },
            body={},
        )
        if "errorcode" in reply:
            code = reply.get("errorcode")
            if type(code) is not int or code != 0:
                raise _FetchFailure("IFIND_AUTH_DENIED")
        data = reply.get("data")
        token = data.get("access_token") if isinstance(data, Mapping) else None
        if (type(token) is not str or not token.strip() or len(token) > 4096
                or "\r" in token or "\n" in token):
            raise _FetchFailure("IFIND_AUTH_DENIED")
        return token

    def _post_json(
        self, url: str, *, headers: Mapping[str, str], body: Mapping[str, Any],
    ) -> Mapping[str, Any]:
        reply = self._post_reply(url, headers=headers, body=body)
        if not isinstance(reply.payload, Mapping):
            raise _FetchFailure("IFIND_RESPONSE_OBJECT_REQUIRED")
        return reply.payload

    def _post_reply(
        self, url: str, *, headers: Mapping[str, str], body: Mapping[str, Any],
    ) -> _HttpReply:
        try:
            raw_reply = self._transport.post(
                url, headers=dict(headers), json_body=dict(body), timeout=self._timeout,
            )
        except _FetchFailure:
            raise
        except Exception:
            raise _FetchFailure("IFIND_NETWORK_ERROR") from None

        if isinstance(raw_reply, Mapping):
            status = 200
            payload = raw_reply
            raw_body = None
        elif isinstance(raw_reply, _HttpReply):
            status = raw_reply.status_code
            payload = raw_reply.payload
            raw_body = raw_reply.raw_body if url in _PRICE_RESPONSE_URLS | {BASE_URL + REPORT_PATH} else None
        else:
            raise _FetchFailure("IFIND_HTTP_RESPONSE_INVALID")
        if type(status) is not int:
            raise _FetchFailure("IFIND_HTTP_RESPONSE_INVALID")
        if 300 <= status < 400:
            raise _FetchFailure("IFIND_REDIRECT_REJECTED", http_status=status)
        if status in (401, 403):
            raise _FetchFailure("IFIND_HTTP_AUTH_DENIED", http_status=status)
        if not 200 <= status < 300:
            raise _FetchFailure("IFIND_HTTP_ERROR", http_status=status)
        if raw_body is not None:
            if type(raw_body) is not bytes or not raw_body:
                raise _FetchFailure("IFIND_RESPONSE_JSON_INVALID")
            if len(raw_body) > MAX_RESPONSE_BYTES:
                raise _FetchFailure("IFIND_RESPONSE_TOO_LARGE")
            # The pure parser reads the authoritative bytes, not this optional
            # transport projection, and checks the entire daily body.
            return _HttpReply(status, payload, raw_body)
        if not isinstance(payload, Mapping):
            raise _FetchFailure("IFIND_RESPONSE_OBJECT_REQUIRED")
        try:
            encoded = json.dumps(
                dict(payload), ensure_ascii=False, separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError):
            raise _FetchFailure("IFIND_RESPONSE_JSON_INVALID") from None
        if len(encoded) > MAX_RESPONSE_BYTES:
            raise _FetchFailure("IFIND_RESPONSE_TOO_LARGE")
        return _HttpReply(status, payload)

    @staticmethod
    def _check_provider_status(payload: Mapping[str, Any]) -> None:
        errorcode = payload.get("errorcode")
        if type(errorcode) is not int:
            raise _FetchFailure("IFIND_RESPONSE_INVALID")
        if errorcode == 0:
            return
        message = payload.get("errmsg")
        lowered = message.casefold() if type(message) is str else ""
        code = (
            "IFIND_PERMISSION_DENIED"
            if any(marker in lowered for marker in _PERMISSION_MARKERS)
            else "IFIND_PROVIDER_ERROR"
        )
        raise _FetchFailure(code, provider_error_code=errorcode)

    @staticmethod
    def _parse_rows(
        payload: Mapping[str, Any], *, symbol: str, start: date, end: date,
        fetched_at: str,
    ) -> list[dict[str, Any]]:
        tables = payload.get("tables")
        if type(tables) is not list:
            raise _FetchFailure("IFIND_RESPONSE_INVALID")
        if not tables:
            return []
        if len(tables) != 1 or not isinstance(tables[0], Mapping):
            raise _FetchFailure("IFIND_RESPONSE_INVALID")
        table_record = tables[0]
        if table_record.get("thscode") != symbol:
            raise _FetchFailure("IFIND_RESPONSE_SYMBOL_MISMATCH")
        times = table_record.get("time")
        data = table_record.get("table")
        if type(times) is not list or not isinstance(data, Mapping):
            raise _FetchFailure("IFIND_RESPONSE_INVALID")
        if not times:
            return []
        if len(times) > MAX_ROWS:
            raise _FetchFailure("IFIND_ROW_LIMIT_EXCEEDED")
        columns: dict[str, list[Any]] = {}
        for field in ("open", "high", "low", "close"):
            values = data.get(field)
            if type(values) is not list or len(values) != len(times):
                raise _FetchFailure("IFIND_RESPONSE_INVALID")
            columns[field] = values

        rows: list[dict[str, Any]] = []
        seen: set[str] = set()
        for index, raw_date in enumerate(times):
            trade_day = _provider_date(raw_date)
            if not start <= trade_day <= end:
                raise _FetchFailure("IFIND_DATE_OUT_OF_RANGE")
            day_text = trade_day.isoformat()
            if day_text in seen:
                raise _FetchFailure("IFIND_DUPLICATE_ROW")
            seen.add(day_text)
            prices = {
                field: _price(columns[field][index])
                for field in ("open", "high", "low", "close")
            }
            if (prices["high"] < max(prices["open"], prices["close"], prices["low"])
                    or prices["low"] > min(prices["open"], prices["close"], prices["high"])):
                raise _FetchFailure("IFIND_OHLC_INVALID")
            rows.append({
                "date": day_text,
                **prices,
                "volume": None,
                "amount": None,
                "provider_id": PROVIDER_ID,
                "fetched_at": fetched_at,
            })
        return sorted(rows, key=lambda row: row["date"])


def report_query_request(symbol, start, end, *, report_type=None):
    if type(symbol) is not str or _SYMBOL_RE.fullmatch(symbol) is None:
        raise IfindHistoryError("IFIND_REPORT_SYMBOL_INVALID")
    try:
        first, last = _parse_date(start, "start"), _parse_date(end, "end")
        if not 0 <= (last - first).days < 366:
            raise ValueError()
    except ValueError:
        raise IfindHistoryError("IFIND_REPORT_DATE_RANGE_INVALID") from None
    if report_type is not None and (type(report_type) is not str or re.fullmatch(r"[0-9]{1,9}", report_type) is None):
        raise IfindHistoryError("IFIND_REPORT_TYPE_INVALID")
    # Official HTTP example places dates at top level, not in functionpara.
    return {"codes": symbol, "beginrDate": start, "endrDate": end,
            "functionpara": {} if report_type is None else {"reportType": report_type},
            "outputpara": ",".join(field + ":Y" for field in _REPORT_FIELDS)}


def report_query_result(symbol, start, end, *, report_type, retrieved_at):
    return {"schema_id": "AQN-IFIND-REPORT-QUERY/1", "provider_id": "IFIND", "operation": "report_query",
        "symbol": symbol, "requested_start": start, "requested_end": end, "report_type": report_type,
        "records": [], "missing": [], "data_volume": None, "status": "UNAVAILABLE", "error_code": None,
        "source": {"provider_id": "IFIND", "provider_contract_id": "ifind_report_query",
            "upstream": "THS_QUANTAPI_REPORT_QUERY", "endpoint": REPORT_PATH, "symbol": symbol,
            "requested_start": start, "requested_end": end, "report_type": report_type,
            "retrieved_at": retrieved_at, "status": "UNAVAILABLE"},
        "limitations": ["IFIND_REPORT_COVERAGE_UNVERIFIED"] + (
            ["IFIND_REPORT_TYPE_FILTER_UNVERIFIED"] if report_type is not None else []), "rights_status": "UNKNOWN",
        "model_input_authorized": False, "paper_data_eligible": False, "execution_authority": False,
        "cache_status": "NOT_STORED", "coverage_status": "UNVERIFIED"}


def _report_display_url(value, forbidden_values=()):
    from .tushare_history import _RESPONSE_AUTH_VALUE
    if type(value) is not str or not 1 <= len(value) <= 2048:
        return None
    try:
        decoded = value
        for _ in range(4):
            if (any(ord(char) <= 0x20 or ord(char) == 0x7f for char in decoded)
                    or any(secret in decoded for secret in forbidden_values)
                    or _RESPONSE_AUTH_VALUE.search(decoded)):
                return None
            parsed = urlsplit(decoded)
            if (parsed.scheme not in {"http", "https"} or not parsed.hostname
                    or parsed.username is not None or parsed.password is not None
                    or parsed.query or parsed.fragment or "?" in decoded or "#" in decoded
                    or "\\" in decoded):
                return None
            parsed.port  # Reject malformed ports too.
            next_value = unquote(decoded, errors="strict")
            if next_value == decoded:
                return value
            decoded = next_value
    except (ValueError, UnicodeError):
        pass
    return None


def _report_records(rows, *, symbol, start, end, forbidden_values=()):
    if type(rows) is not list or len(rows) > MAX_REPORT_ROWS:
        raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
    records, missing = [], []
    for index, row in enumerate(rows):
        if type(row) is not dict or not set(row) <= set(_REPORT_FIELDS):
            raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
        if row.get("thscode") != symbol:
            raise IfindHistoryError("IFIND_RESPONSE_SYMBOL_MISMATCH")
        day = _parse_date(row.get("reportDate"), "report")
        if not start <= day.isoformat() <= end:
            raise IfindHistoryError("IFIND_REPORT_DATE_OUT_OF_RANGE")
        record = {"thscode": symbol, "report_date": day.isoformat()}
        for original, field in _REPORT_FIELDS.items():
            if field not in _REPORT_TEXT_LIMITS:
                continue
            value = row.get(original)
            reason = "IFIND_REPORT_FIELD_MISSING"
            if field == "pdf_url" and value is not None:
                value = _report_display_url(value, forbidden_values)
                reason = "IFIND_REPORT_LINK_WITHHELD"
            if value is not None and (type(value) is not str or not value.strip()
                    or len(value) > _REPORT_TEXT_LIMITS[field]
                    or any(ord(char) < 0x20 or ord(char) == 0x7f for char in value)
                    or (field == "seq" and re.fullmatch(r"[0-9]{1,40}", value) is None)):
                raise IfindHistoryError("IFIND_REPORT_FIELD_INVALID")
            record[field] = value
            if value is None:
                missing.append({"row_index": index, "field": field, "code": reason})
        records.append(record)
    return records, missing


def _report_table_rows(tables, *, symbol):
    """Bounded subset: flat named rows or explicit equal-length table columns."""
    if type(tables) is not list or len(tables) > MAX_REPORT_ROWS:
        raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
    rows = []
    for block in tables:
        if type(block) is not dict:
            raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
        if "table" not in block:
            rows.append(block)
        else:
            if (not set(block) <= {"thscode", "table"}
                    or "thscode" in block and block["thscode"] != symbol):
                raise IfindHistoryError("IFIND_RESPONSE_SYMBOL_MISMATCH")
            columns = block["table"]
            if (type(columns) is not dict or not set(columns) <= set(_REPORT_FIELDS)
                    or "reportDate" not in columns or type(columns["reportDate"]) is not list):
                raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
            count = len(columns["reportDate"])
            if (count > MAX_REPORT_ROWS - len(rows)
                    or any(type(values) is not list or len(values) != count for values in columns.values())
                    or "thscode" not in columns and block.get("thscode") != symbol):
                raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
            for index in range(count):
                row = {key: values[index] for key, values in columns.items()}
                if "thscode" not in row:
                    row["thscode"] = block["thscode"]
                rows.append(row)
        if len(rows) > MAX_REPORT_ROWS:
            raise IfindHistoryError("IFIND_REPORT_SHAPE_UNSUPPORTED")
    return rows


def parse_ifind_report_response(raw, *, symbol, start, end, report_type=None, forbidden_values=()):
    """Project-supported named rows/columns; unfamiliar shapes fail explicitly."""
    query = report_query_request(symbol, start, end, report_type=report_type)
    from .tushare_history import _parse_json, TushareHistoryError
    if type(raw) is not bytes or not raw or len(raw) > MAX_RESPONSE_BYTES:
        raise IfindHistoryError("IFIND_RESPONSE_TOO_LARGE" if type(raw) is bytes and len(raw) > MAX_RESPONSE_BYTES else "IFIND_RESPONSE_JSON_INVALID")
    try:
        payload = _parse_json(raw)
    except TushareHistoryError:
        raise IfindHistoryError("IFIND_RESPONSE_JSON_INVALID") from None
    if type(payload) is not dict:
        raise IfindHistoryError("IFIND_RESPONSE_OBJECT_REQUIRED")
    # Check the whole response through the existing secret/depth gate. PDF URLs
    # are the sole allowed URL field and never become retained raw evidence.
    safe = {key: value for key, value in payload.items() if key != "tables"}
    try:
        cleaned = json.dumps(safe, ensure_ascii=False, allow_nan=False, default=str).encode("utf-8")
        _safe_ifind_daily_response(cleaned, forbidden_values=forbidden_values)
        IfindHistoryAdapter._check_provider_status(payload)
        tables = _report_table_rows(payload.get("tables"), symbol=symbol)
        cleaned_rows = [{key: value for key, value in row.items() if key != "pdfURL"} for row in tables]
        _safe_ifind_daily_response(json.dumps(cleaned_rows, ensure_ascii=False, allow_nan=False,
                                            default=str).encode("utf-8"), forbidden_values=forbidden_values)
    except _FetchFailure as exc:
        raise IfindHistoryError(exc.code) from None
    except (TypeError, ValueError, RecursionError) as exc:
        if isinstance(exc, IfindHistoryError):
            raise
        raise IfindHistoryError("IFIND_RESPONSE_JSON_INVALID") from None
    if payload.get("inputParams") not in (None, "", {}) and payload["inputParams"] != query:
        raise IfindHistoryError("IFIND_RESPONSE_REQUEST_MISMATCH")
    records, missing = _report_records(tables, symbol=symbol, start=start, end=end, forbidden_values=forbidden_values)
    volume = payload.get("dataVol")
    if volume is not None:
        if type(volume) not in (str, int, Decimal):
            raise IfindHistoryError("IFIND_REPORT_DATA_VOLUME_INVALID")
        volume = str(volume)
        if len(volume) > 128 or re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,4})?", volume) is None:
            raise IfindHistoryError("IFIND_REPORT_DATA_VOLUME_INVALID")
    return {"records": records, "missing": missing, "data_volume": volume,
            "status": "EMPTY_UNVERIFIED" if not records else "PARTIAL" if missing else "AVAILABLE", "error_code": None}


def _safe_ifind_daily_response(raw: bytes, *, forbidden_values=()) -> Any:
    """Reuse the bounded whole-response safety gate without retaining secrets."""
    if type(raw) is not bytes or not raw:
        raise IfindHistoryError("IFIND_RESPONSE_JSON_INVALID")
    if len(raw) > MAX_RESPONSE_BYTES:
        raise IfindHistoryError("IFIND_RESPONSE_TOO_LARGE")
    from .tushare_history import TushareHistoryError, _safe_daily_response
    try:
        return _safe_daily_response(raw, forbidden_values)
    except TushareHistoryError as exc:
        code = (
            "IFIND_RESPONSE_SENSITIVE_DATA"
            if exc.code == "TUSHARE_RESPONSE_SENSITIVE_DATA"
            else "IFIND_RESPONSE_JSON_INVALID"
        )
        raise IfindHistoryError(code) from None


def parse_ifind_daily_response(
    raw: bytes, *, symbol: str, start: str, end: str, retrieved_at: str,
    forbidden_values=(), history_protocol: str = "cmd_history_quotation",
) -> dict[str, Any]:
    """Parse original daily bytes identically for acquisition and cold checks.

    Provider OHLC is preserved as Decimal; unknown volume and amount remain
    None. Source row hashes include the response's security/date and original
    typed OHLC scalars, not the normalized rows or a reconstructed HTTP body.
    """
    history_protocol_contract(history_protocol)
    match = _SYMBOL_RE.fullmatch(symbol) if type(symbol) is str else None
    if match is None:
        raise IfindHistoryError("IFIND_SYMBOL_FORMAT_INVALID")
    if match.group("market") == "BJ":
        raise IfindHistoryError("IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED")
    first, last = _parse_date(start, "start"), _parse_date(end, "end")
    if last < first:
        raise IfindHistoryError("IFIND_DATE_RANGE_INVALID")
    if (last - first).days > MAX_DATE_SPAN_DAYS:
        raise IfindHistoryError("IFIND_DATE_RANGE_LIMIT")
    try:
        if type(retrieved_at) is not str or not retrieved_at or len(retrieved_at) > 128:
            raise ValueError
        fetched = datetime.fromisoformat(retrieved_at.replace("Z", "+00:00"))
        if fetched.tzinfo is None or fetched.utcoffset() != timedelta(0):
            raise ValueError
    except (TypeError, ValueError, OverflowError):
        raise IfindHistoryError("IFIND_CLOCK_INVALID") from None
    payload = _safe_ifind_daily_response(raw, forbidden_values=forbidden_values)
    if not isinstance(payload, Mapping):
        raise IfindHistoryError("IFIND_RESPONSE_OBJECT_REQUIRED")
    if history_protocol == "history_data":
        _validate_history_data_echo(payload, _daily_query(symbol, start, end, history_protocol))
    try:
        IfindHistoryAdapter._check_provider_status(payload)
        rows = IfindHistoryAdapter._parse_rows(
            payload, symbol=symbol, start=first, end=last, fetched_at=retrieved_at,
        )
    except _FetchFailure as exc:
        raise IfindHistoryError(exc.code, provider_error_code=exc.provider_error_code) from None
    hashes_by_date = {}
    if rows:
        from .tushare_history import _daily_source_row_bytes
        table_record = payload["tables"][0]
        data = table_record["table"]
        for index, day in enumerate(table_record["time"]):
            source_row = {
                "thscode": table_record["thscode"], "time": day,
                **{field: data[field][index] for field in ("open", "high", "low", "close")},
            }
            hashes_by_date[day] = hashlib.sha256(_daily_source_row_bytes(source_row)).hexdigest()
    return {
        "rows": rows,
        "source_row_sha256": tuple(hashes_by_date[row["date"]] for row in rows),
    }


def _parse_date(value: Any, field: str) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        raise IfindHistoryError(f"IFIND_{field.upper()}_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise IfindHistoryError(f"IFIND_{field.upper()}_DATE_INVALID") from None
    if parsed.isoformat() != value:
        raise IfindHistoryError(f"IFIND_{field.upper()}_DATE_INVALID")
    return parsed


def _provider_date(value: Any) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        raise _FetchFailure("IFIND_RESPONSE_DATE_INVALID")
    try:
        result = date.fromisoformat(value)
    except ValueError:
        raise _FetchFailure("IFIND_RESPONSE_DATE_INVALID") from None
    if result.isoformat() != value:
        raise _FetchFailure("IFIND_RESPONSE_DATE_INVALID")
    return result


def _price(value: Any) -> Decimal:
    if value is None or isinstance(value, bool):
        raise _FetchFailure("IFIND_RESPONSE_PRICE_INVALID")
    try:
        result = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        raise _FetchFailure("IFIND_RESPONSE_PRICE_INVALID") from None
    if not result.is_finite() or result <= 0:
        raise _FetchFailure("IFIND_RESPONSE_PRICE_INVALID")
    return result


def _timestamp(clock: Callable[[], datetime]) -> str:
    try:
        current = clock()
    except Exception as exc:
        from .analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
        if isinstance(exc, AnalysisSnapshotAcquisitionError):
            raise IfindHistoryError(exc.code) from None
        raise IfindHistoryError("IFIND_CLOCK_INVALID") from None
    if (not isinstance(current, datetime) or current.tzinfo is None
            or current.utcoffset() is None):
        raise IfindHistoryError("IFIND_CLOCK_INVALID")
    return current.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _unit_gaps(history_protocol: str = "cmd_history_quotation") -> list[dict[str, str]]:
    return [
        {
            "provider_id": PROVIDER_ID,
            "code": ("IFIND_DAILY_VOLUME_UNIT_UNDOCUMENTED" if history_protocol == "history_data"
                     else "IFIND_DAILY_VOLUME_INDICATOR_AND_UNIT_UNDOCUMENTED"),
            "field": "volume",
        },
        {
            "provider_id": PROVIDER_ID,
            "code": "IFIND_DAILY_AMOUNT_INDICATOR_AND_UNIT_UNDOCUMENTED",
            "field": "amount",
        },
    ]


__all__ = [
    "IfindHistoryAdapter", "IfindHistoryError", "DAILY_ADAPTER_VERSION",
    "parse_ifind_daily_response", "history_protocol_contract",
]


def _minute_time(value: Any) -> datetime:
    if type(value) is not str or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:00(?:\+08:00)?", value) is None:
        raise IfindHistoryError("IFIND_MINUTE_TIME_INVALID")
    try:
        return datetime.strptime(value.removesuffix("+08:00").replace("T", " "), "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=timezone(timedelta(hours=8)))
    except ValueError:
        raise IfindHistoryError("IFIND_MINUTE_TIME_INVALID") from None


def _parse_minute_rows(payload, *, symbol, begin, finish, fetched_at, gaps=None):
    gaps = gaps if gaps is not None else []
    tables = payload.get("tables")
    if type(tables) is not list:
        raise _FetchFailure("IFIND_RESPONSE_INVALID")
    if not tables:
        return []
    if len(tables) != 1 or not isinstance(tables[0], Mapping):
        raise _FetchFailure("IFIND_RESPONSE_INVALID")
    table = tables[0]
    if table.get("thscode") != symbol:
        raise _FetchFailure("IFIND_RESPONSE_SYMBOL_MISMATCH")
    times, values = table.get("time"), table.get("table")
    if (type(times) is not list or len(times) > 1440 or not isinstance(values, Mapping)
            or any(type(values.get(field)) is not list or len(values[field]) != len(times)
                   for field in ("open", "high", "low", "close"))):
        raise _FetchFailure("IFIND_RESPONSE_INVALID")
    seen, rows = set(), []
    for index, value in enumerate(times):
        stamp = _minute_time(value)
        if not begin <= stamp <= finish or not _minute_session_time(stamp):
            raise _FetchFailure("IFIND_DATE_OUT_OF_RANGE")
        if stamp in seen:
            raise _FetchFailure("IFIND_DUPLICATE_ROW")
        seen.add(stamp)
        prices = {field: None if values[field][index] is None else _price(values[field][index])
                  for field in ("open", "high", "low", "close")}
        available = [value for value in prices.values() if value is not None]
        if ((prices["high"] is not None and prices["high"] < max(available))
                or (prices["low"] is not None and prices["low"] > min(available))):
            raise _FetchFailure("IFIND_OHLC_INVALID")
        if any(value is None for value in prices.values()):
            gaps.extend({"provider_id": PROVIDER_ID, "field": field,
                         "timestamp": stamp.isoformat(), "code": "IFIND_MINUTE_PRICE_MISSING"}
                        for field, value in prices.items() if value is None)
            continue
        rows.append({"timestamp": stamp.isoformat(), **prices, "volume": None, "amount": None,
                     "provider_id": PROVIDER_ID, "fetched_at": fetched_at})
    return sorted(rows, key=lambda row: row["timestamp"])


def _minute_session_time(value: datetime) -> bool:
    minute = value.hour * 60 + value.minute
    return 570 <= minute <= 690 or 780 <= minute <= 900


def parse_ifind_minute_response(raw: bytes, *, symbol: str, start: str, end: str,
                                retrieved_at: str, forbidden_values=()) -> list[dict[str, Any]]:
    """Compatibility projection of complete original price points only."""
    return inspect_ifind_minute_response(raw, symbol=symbol, start=start, end=end,
        retrieved_at=retrieved_at, forbidden_values=forbidden_values)["rows"]


def inspect_ifind_minute_response(raw: bytes, *, symbol: str, start: str, end: str,
                                  retrieved_at: str, forbidden_values=()) -> dict[str, Any]:
    """Reparse original prices without granting a new exchange mapping."""
    return _inspect_ifind_minute_response(raw, symbol=symbol, start=start, end=end,
        retrieved_at=retrieved_at, forbidden_values=forbidden_values)


def inspect_stored_ifind_minute_response(raw, *, symbol, start, end, retrieved_at, request_timeformat):
    if type(request_timeformat) is not str or request_timeformat not in {_MINUTE_TIMEFORMAT, _LEGACY_MINUTE_TIMEFORMAT}:
        raise IfindHistoryError("IFIND_STORED_MINUTE_CONTRACT_INVALID")
    return _inspect_ifind_minute_response(raw, symbol=symbol, start=start, end=end,
        retrieved_at=retrieved_at, _request_timeformat=request_timeformat)


def _inspect_ifind_minute_response(raw: bytes, *, symbol: str, start: str, end: str,
                                   retrieved_at: str, forbidden_values=(), entity_verified=False,
                                   _request_timeformat=_MINUTE_TIMEFORMAT):
    # Only the same-operation entity lookup can enable BJ in the private path.
    begin, finish = _minute_time(start), _minute_time(end)
    markets = r"[0-9]{6}\.(?:SH|SZ|BJ)" if entity_verified else r"[0-9]{6}\.(?:SH|SZ)"
    if (type(symbol) is not str or re.fullmatch(markets, symbol) is None
            or begin.date() != finish.date() or begin > finish
            or not _minute_session_time(begin) or not _minute_session_time(finish)):
        raise IfindHistoryError("IFIND_MINUTE_RANGE_INVALID")
    try:
        fetched = datetime.fromisoformat(retrieved_at.replace("Z", "+00:00"))
        if fetched.tzinfo is None or fetched.utcoffset() is None:
            raise ValueError("timezone")
    except (AttributeError, TypeError, ValueError):
        raise IfindHistoryError("IFIND_TIMESTAMP_INVALID") from None
    payload = _safe_ifind_daily_response(raw, forbidden_values=forbidden_values)
    try:
        IfindHistoryAdapter._check_provider_status(payload)
        query = {
            "codes": symbol, "indicators": "open,high,low,close",
            "starttime": begin.strftime("%Y-%m-%d %H:%M:%S"),
            "endtime": finish.strftime("%Y-%m-%d %H:%M:%S"),
            "functionpara": {"Interval": "1", "Fill": "Original", "CPS": "no",
                             "Timeformat": _request_timeformat},
        }
        if "inputParams" in payload and payload["inputParams"] != query:
            raise _FetchFailure("IFIND_RESPONSE_REQUEST_MISMATCH")
        gaps = []
        rows = _parse_minute_rows(payload, symbol=symbol, begin=begin, finish=finish,
                                  fetched_at=retrieved_at, gaps=gaps)
        return {"rows": rows, "missing": sorted(gaps, key=lambda item: (item["timestamp"], item["field"]))}
    except _FetchFailure as exc:
        raise IfindHistoryError(exc.code, provider_error_code=exc.provider_error_code) from None


def _security_candidates(payload):
    candidates = []
    code = payload.get("errorcode")
    if code is not None and not ((type(code) is int and code == 0) or (type(code) is str and code == "0")):
        message = payload.get("errmsg")
        message = message.casefold() if type(message) is str else ""
        if any(word in message for word in ("token", "令牌")) and any(word in message for word in ("expired", "过期", "失效")):
            raise _FetchFailure("IFIND_AUTH_EXPIRED")
        raise _FetchFailure("IFIND_PERMISSION_DENIED" if any(word in message for word in _PERMISSION_MARKERS) else "IFIND_PROVIDER_ERROR")
    codes, rows = payload.get("thscodes"), payload.get("datas")
    if type(codes) is not list or type(rows) is not list:
        raise _FetchFailure("IFIND_SECURITY_RESPONSE_INVALID")
    if max(len(codes), len(rows)) > MAX_SECURITY_CANDIDATES:
        raise _FetchFailure("IFIND_SECURITY_CANDIDATE_LIMIT_EXCEEDED")
    if (any(type(symbol) is not str or _SYMBOL_RE.fullmatch(symbol) is None for symbol in codes)
            or len(set(codes)) != len(codes)):
        raise _FetchFailure("IFIND_SECURITY_RESPONSE_INVALID")
    found = set()
    for row in rows:
        if not isinstance(row, Mapping):
            raise _FetchFailure("IFIND_SECURITY_RESPONSE_INVALID")
        symbol, name = row.get("thscode"), row.get("name")
        if (symbol not in codes or symbol in found or type(name) is not str or name != name.strip()
                or not 1 <= len(name) <= 128 or any(ord(char) < 0x20 or ord(char) == 0x7f for char in name)):
            raise _FetchFailure("IFIND_SECURITY_RESPONSE_INVALID")
        candidates.append({"name": name, "symbol": symbol})
        found.add(symbol)
    if found != set(codes):
        raise _FetchFailure("IFIND_SECURITY_RESPONSE_INVALID")
    return candidates


def parse_ifind_security_response(raw, *, query, symbol, forbidden_values=()):
    query = validate_security_query(query)
    payload = _safe_ifind_daily_response(raw, forbidden_values=forbidden_values)
    try:
        candidates = _security_candidates(payload)
    except _FetchFailure as exc:
        raise IfindHistoryError(exc.code) from None
    expected = {"entities": json.dumps([query], ensure_ascii=False), "market": "A股"}
    if "inputParams" in payload and payload["inputParams"] != expected:
        raise IfindHistoryError("IFIND_RESPONSE_REQUEST_MISMATCH")
    matches = [item for item in candidates if item["symbol"] == symbol]
    if len(matches) != 1:
        raise IfindHistoryError("IFIND_SECURITY_SELECTION_MISMATCH")
    return {"query": query, **matches[0], "verification": "IFIND_GET_ENTITIES_RECHECKED"}


def _minute_observation_query(symbol, begin, finish, *, _timeformat=_MINUTE_TIMEFORMAT):
    return {"codes": symbol, "indicators": "open,high,low,close,volume,amount",
        "starttime": begin.strftime("%Y-%m-%d %H:%M:%S"), "endtime": finish.strftime("%Y-%m-%d %H:%M:%S"),
        "functionpara": {"Interval": "1", "Fill": "Original", "CPS": "no", "Timeformat": _timeformat}}


def parse_ifind_minute_observation_response(raw, *, symbol, start, end, forbidden_values=(),
                                          security_response=None, security_query=None):
    return _parse_ifind_minute_observation_response(raw, symbol=symbol, start=start, end=end,
        forbidden_values=forbidden_values, security_response=security_response, security_query=security_query)


def parse_stored_ifind_minute_observation_response(raw, *, symbol, start, end, request_timeformat,
                                                  security_response=None, security_query=None):
    if type(request_timeformat) is not str or request_timeformat not in {_MINUTE_TIMEFORMAT, _LEGACY_MINUTE_TIMEFORMAT}:
        raise IfindHistoryError("IFIND_STORED_MINUTE_CONTRACT_INVALID")
    return _parse_ifind_minute_observation_response(raw, symbol=symbol, start=start, end=end,
        security_response=security_response, security_query=security_query, _request_timeformat=request_timeformat)


def _parse_ifind_minute_observation_response(raw, *, symbol, start, end, forbidden_values=(),
                                          security_response=None, security_query=None, _request_timeformat=_MINUTE_TIMEFORMAT):
    begin, finish = _minute_time(start), _minute_time(end)
    if security_response is not None:
        parse_ifind_security_response(security_response, query=security_query, symbol=symbol,
                                      forbidden_values=forbidden_values)
    if ((security_response is None and (type(symbol) is not str or re.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", symbol) is None))
            or begin.date() != finish.date() or begin > finish
            or not _minute_session_time(begin) or not _minute_session_time(finish)):
        raise IfindHistoryError("IFIND_MINUTE_RANGE_INVALID")
    payload = _safe_ifind_daily_response(raw, forbidden_values=forbidden_values)
    try:
        IfindHistoryAdapter._check_provider_status(payload)
    except _FetchFailure as exc:
        raise IfindHistoryError(exc.code) from None
    if "inputParams" in payload and payload["inputParams"] != _minute_observation_query(symbol, begin, finish, _timeformat=_request_timeformat):
        raise IfindHistoryError("IFIND_RESPONSE_REQUEST_MISMATCH")
    liquidity, _ = _parse_minute_raw_liquidity(payload, symbol=symbol, begin=begin, finish=finish)
    if not liquidity:
        return [], []
    table = payload["tables"][0]
    times, columns = table["time"], table["table"]
    for field in ("open", "high", "low", "close"):
        if field in columns and (type(columns[field]) is not list or len(columns[field]) != len(times)):
            raise IfindHistoryError("IFIND_RESPONSE_INVALID")
    by_time = {row["time"]: row for row in liquidity}
    rows, missing = [], []
    for index, timestamp in enumerate(times):
        stamp = _minute_time(timestamp).isoformat()
        row = {"timestamp": stamp}
        for field in ("open", "high", "low", "close"):
            value = columns[field][index] if field in columns else None
            row[field] = _raw_liquidity_value(value)
            if row[field] is not None and Decimal(row[field]) <= 0:
                raise IfindHistoryError("IFIND_RESPONSE_PRICE_INVALID")
        prices = [Decimal(row[field]) for field in ("open", "high", "low", "close") if row[field] is not None]
        if ((row["high"] is not None and Decimal(row["high"]) < max(prices))
                or (row["low"] is not None and Decimal(row["low"]) > min(prices))):
            raise IfindHistoryError("IFIND_OHLC_INVALID")
        row.update(volume_raw=by_time[stamp]["volume_raw"], amount_raw=by_time[stamp]["amount_raw"])
        for field in ("open", "high", "low", "close", "volume_raw", "amount_raw"):
            if row[field] is None:
                missing.append({"field": field, "timestamp": stamp, "code": "IFIND_MINUTE_OBSERVATION_FIELD_MISSING"})
        rows.append(row)
    return sorted(rows, key=lambda row: row["timestamp"]), sorted(missing, key=lambda row: (row["timestamp"], row["field"]))


_RAW_LIQUIDITY_NUMBER = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]{1,4})?")


def _raw_liquidity_value(value):
    if value is None:
        return None
    if type(value) not in (str, int, Decimal):
        raise IfindHistoryError("IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID")
    text = str(value)
    if len(text) > 128 or _RAW_LIQUIDITY_NUMBER.fullmatch(text) is None:
        raise IfindHistoryError("IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID")
    try:
        number = Decimal(text)
        if not number.is_finite() or number < 0 or abs(number.adjusted()) > 1000:
            raise ValueError()
    except (InvalidOperation, ValueError):
        raise IfindHistoryError("IFIND_MINUTE_RAW_LIQUIDITY_VALUE_INVALID") from None
    return text


def _parse_minute_raw_liquidity(document, *, symbol, begin, finish):
    tables = document.get("tables")
    if type(tables) is not list or len(tables) > 1:
        raise IfindHistoryError("IFIND_RESPONSE_INVALID")
    if not tables:
        return [], []
    record = tables[0]
    if not isinstance(record, Mapping) or record.get("thscode") != symbol:
        raise IfindHistoryError("IFIND_RESPONSE_SYMBOL_MISMATCH")
    times, columns = record.get("time"), record.get("table")
    if type(times) is not list or not isinstance(columns, Mapping):
        raise IfindHistoryError("IFIND_RESPONSE_INVALID")
    if len(times) > 1440:
        raise IfindHistoryError("IFIND_ROW_LIMIT_EXCEEDED")
    for field in ("volume", "amount"):
        if field in columns and (type(columns[field]) is not list or len(columns[field]) != len(times)):
            raise IfindHistoryError("IFIND_RESPONSE_INVALID")
    seen, rows, missing = set(), [], []
    for index, raw_time in enumerate(times):
        stamp = _minute_time(raw_time)
        if not begin <= stamp <= finish or not _minute_session_time(stamp):
            raise IfindHistoryError("IFIND_DATE_OUT_OF_RANGE")
        if stamp in seen:
            raise IfindHistoryError("IFIND_DUPLICATE_ROW")
        seen.add(stamp)
        row = {"time": stamp.isoformat()}
        for field in ("volume", "amount"):
            value = _raw_liquidity_value(columns[field][index] if field in columns else None)
            row[field + "_raw"] = value
            if value is None:
                missing.append({"field": field + "_raw", "time": row["time"],
                                "code": "IFIND_MINUTE_RAW_LIQUIDITY_MISSING"})
        rows.append(row)
    return sorted(rows, key=lambda row: row["time"]), sorted(missing, key=lambda item: (item["time"], item["field"]))


def _quote_time(value: Any) -> str:
    # Only the explicit date+time Beijing form is supported; epochs and bare
    # intraday times have no verified unit/date contract and remain unknown.
    if type(value) is not str or re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\+08:00)?", value) is None:
        raise ValueError("IFIND_QUOTE_TIME_UNSUPPORTED")
    return datetime.strptime(value.removesuffix("+08:00").replace("T", " "),
                             "%Y-%m-%d %H:%M:%S").replace(
                                 tzinfo=timezone(timedelta(hours=8))).isoformat()
