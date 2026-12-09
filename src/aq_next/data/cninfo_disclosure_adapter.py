"""Bounded CNINFO adapter and explicitly unqualified public observation.

``CNInfoDisclosureAdapter`` still requires an injected trusted transport and
only maps normalized envelopes into the existing
``AQN-EQUITY-DISCLOSURE-COVERAGE/1`` provider batch shape. The separate
``CNInfoPublicObservationAcquirer`` follows the current public browser page to
capture real request/response bytes, but its dedicated attempt receipt cannot
be used as coverage or as source permission. The registered
``EquityDisclosureProviderRegistry`` remains responsible for re-reading and
verifying every qualifying receipt and artifact reference.

Fixtures for this interface are synthetic unless their source bytes and
provenance are explicitly preserved elsewhere. Public availability of CNINFO
notices is not treated as a license or a source-admission decision.
"""

from __future__ import annotations

from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import math
import os
import re
import time
from typing import Any, Callable, Mapping, Protocol
from urllib.parse import parse_qsl, urlencode, urlsplit
from zoneinfo import ZoneInfo
import urllib.error
import urllib.request

from aq_next.data.equity_disclosures import (
    MAX_COVERAGE_JSON_BYTES,
    MAX_DISCLOSURE_BODY_TEXT_BYTES,
    MAX_PAGES_PER_COVERAGE,
    MAX_RECORDS_PER_COVERAGE,
    REQUIRED_LOCAL_USES,
    DisclosureCoverageError,
    DisclosureCoverageRequest,
    DisclosureProviderContract,
    EquityDisclosureProviderRegistry,
    ProviderDisclosureBatch,
    SnapshotDisclosureEvidenceArchive,
    # Share the @1 contract's bounded JSON/UTF-8 preflight before any clone.
    _bounded_json_size,
    _utf8_size_bounded,
)

from aq_next.data.market_source_selection import MarketUpstreamBudget, PUBLIC_MARKET_UPSTREAM_BUDGET


_OPAQUE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_CONTENT_REF_RE = re.compile(r"^snapshot-content:sha256:([0-9a-f]{64})$")
_PUBLISHER_REF_RE = re.compile(
    r"^publisher-version:([A-Za-z0-9._-]{1,100}):([A-Za-z0-9._:-]{1,180})$"
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
MAX_SOURCE_TIMESTAMP_BYTES = 128
_REQUIRED_RECORD_FIELDS = {
    "document_id",
    "revision_id",
    "issuer_ref",
    "instrument_id",
    "document_type",
    "title",
    "source_url",
    "published_at",
    "upstream_updated_at",
    "available_at",
    "time_precision",
    "supersedes_revision_id",
    "withdrawn_at",
    "content_ref",
    "content_sha256",
    "body_text",
    "body_text_sha256",
    "extractor_contract_id",
}
_CNINFO_WEB_ROOT = "https://www.cninfo.com.cn"
_CNINFO_STOCK_PAGE = _CNINFO_WEB_ROOT + "/new/disclosure/stock"
_CNINFO_ANNOUNCEMENT_QUERY = _CNINFO_WEB_ROOT + "/new/hisAnnouncement/query"
_CNINFO_PAGE_SIZE = 30
_CNINFO_MAX_PAGES = 10
_CNINFO_MAX_WINDOW_DAYS = 31
_CNINFO_MAX_RESPONSE_BYTES = 4 * 1024 * 1024
_CNINFO_MAX_TOTAL_RESPONSE_BYTES = 8 * 1024 * 1024
# Per-request only. daily55 on 2026-11-23 spent the old 8s on the landing page
# and never reached pagination. The 30s acquisition bound stays: tests and the
# caller both treat it as the fail-closed wall. A timeout is still
# NETWORK_FAILURE, never NO_EVENT or source qualification.
_CNINFO_TIMEOUT_SECONDS = 20.0
_CNINFO_MAX_ELAPSED_SECONDS = 30.0
_CNINFO_SOURCE_TIMEZONE = ZoneInfo("Asia/Shanghai")
CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID = "CNINFO-PUBLIC-OBSERVATION/1"


def _fail(code: str, location: str, message: str) -> None:
    raise DisclosureCoverageError(code, location, message)


def _reference(value: Any, location: str) -> str:
    if (
        type(value) is not str
        or _OPAQUE_REF_RE.fullmatch(value) is None
        or ".." in value
        or "\\" in value
        or value.startswith("/")
        or re.match(r"^[A-Za-z]:", value) is not None
        or "://" in value
    ):
        _fail("CNINFO_REFERENCE_INVALID", location, "expected a bounded opaque reference")
    return value


def _aware_instant(value: Any, location: str) -> datetime:
    if type(value) is not str or not value:
        _fail("CNINFO_SOURCE_TIME_INVALID", location, "expected a timezone-aware source timestamp")
    try:
        _utf8_size_bounded(value, MAX_SOURCE_TIMESTAMP_BYTES, location)
    except DisclosureCoverageError:
        _fail("CNINFO_SOURCE_TIME_INVALID", location, "source timestamp exceeds the bounded text size")
    text = value[:-1] + "+00:00" if value.endswith("Z") else value
    try:
        result = datetime.fromisoformat(text)
    except (TypeError, ValueError, OverflowError):
        _fail("CNINFO_SOURCE_TIME_INVALID", location, "expected a timezone-aware source timestamp")
    if result.tzinfo is None or result.utcoffset() is None:
        _fail("CNINFO_SOURCE_TIME_INVALID", location, "source timestamp must include an offset")
    return result


def _reject_duplicate_json_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON object key")
        result[key] = value
    return result


def _cninfo_timestamp(value: Any) -> datetime | None:
    if type(value) is int and not isinstance(value, bool):
        # The public page currently supplies wall-clock text. Accept numeric
        # epoch milliseconds only as an observed source representation.
        try:
            return datetime.fromtimestamp(value / 1000, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if type(value) is not str or len(value) > MAX_SOURCE_TIMESTAMP_BYTES:
        return None
    text = value.strip().replace("/", "-")
    for pattern in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%Y-%m-%d"):
        try:
            return datetime.strptime(text, pattern).replace(tzinfo=_CNINFO_SOURCE_TIMEZONE)
        except ValueError:
            pass
    try:
        parsed = datetime.fromisoformat(text[:-1] + "+00:00" if text.endswith("Z") else text)
    except (TypeError, ValueError, OverflowError):
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return parsed.replace(tzinfo=_CNINFO_SOURCE_TIMEZONE)
    return parsed


@dataclass(frozen=True)
class CNInfoPublicAcquisitionResult:
    """Durable observation result; it never represents qualified coverage."""

    receipt_ref: str
    attempt_status: str
    pagination_observation: str
    anomalies: tuple[str, ...]
    reported_total: int | None
    received_page_count: int
    record_ids: tuple[str, ...]


@dataclass(frozen=True)
class _CNInfoHttpObservation:
    status: int | None
    content_type: str | None
    response_bytes: bytes | None
    failure: str | None
    final_url: str | None


class CNInfoPublicObservationAcquirer:
    """Fetch one short public CNINFO stock-notice window into the audit archive.

    This explicit owner follows the currently observed official browser page
    and makes no login, cookie, token, access-control, or qualification claim.
    It is intentionally separate from ``CNInfoDisclosureAdapter``: returned
    source bytes are an unqualified observation, not a ProviderDisclosureBatch.
    """

    def __init__(
        self,
        source_archive: SnapshotDisclosureEvidenceArchive,
        *,
        _opener: object | None = None,
        _monotonic: Callable[[], float] | None = None,
        _admission_scope: Callable[[], Any] | None = None,
        _wait_current: Callable[[], Any] | None = None,
        _deadline_monotonic: float | None = None,
        _upstream_budget: MarketUpstreamBudget | None = None,
    ):
        if type(source_archive) is not SnapshotDisclosureEvidenceArchive:
            _fail("DISCLOSURE_ARCHIVE_INVALID", "cninfo_public.archive", "exact SnapshotStore-backed archive required")
        if _opener is not None and not callable(_opener):
            _fail("CNINFO_TRANSPORT_INVALID", "cninfo_public.opener", "test opener must be callable")
        if _monotonic is not None and not callable(_monotonic):
            _fail("CNINFO_TRANSPORT_INVALID", "cninfo_public.monotonic", "clock must be callable")
        if _admission_scope is not None and not callable(_admission_scope):
            _fail("CNINFO_TRANSPORT_INVALID", "cninfo_public.admission", "host admission scope must be callable")
        if _wait_current is not None and not callable(_wait_current):
            _fail("CNINFO_TRANSPORT_INVALID", "cninfo_public.admission", "host wait guard must be callable")
        if _deadline_monotonic is not None and (
                type(_deadline_monotonic) not in (int, float) or not math.isfinite(_deadline_monotonic)):
            _fail("CNINFO_TRANSPORT_INVALID", "cninfo_public.deadline", "finite host deadline required")
        self._archive = source_archive
        self._opener = _opener or self._open_https
        self._monotonic = _monotonic or time.monotonic
        self._admission_scope = _admission_scope or nullcontext
        self._wait_current = _wait_current
        self._deadline_monotonic = _deadline_monotonic
        self._budget = (_upstream_budget if _upstream_budget is not None else
                        MarketUpstreamBudget(self._monotonic) if _opener is not None or _monotonic is not None
                        else PUBLIC_MARKET_UPSTREAM_BUDGET)

    def query_notices(self, request: DisclosureCoverageRequest) -> dict[str, Any]:
        """Acquire once and return public metadata, never qualified NEWS input.

        Uses the original bounded HTTP acquisition and SnapshotStore archive.
        No document body is downloaded or extracted. Titles are untrusted text;
        a UI must escape them, not insert them as HTML.
        """
        with self._admission_scope():
            pass
        result = self.read_notices(self.acquire(request).receipt_ref)
        with self._admission_scope():
            return result

    def read_notices(self, receipt_ref: str) -> dict[str, Any]:
        """Read verified original bytes without network or a new observation time."""
        payload = self._archive.read_unqualified_source_attempt(receipt_ref)
        if payload is None:
            _fail("SOURCE_ATTEMPT_UNAVAILABLE", "cninfo_public.receipt_ref", "original observation receipt is unavailable")
        return self._read_notice_payload(receipt_ref, payload, self._archive.read_artifact)

    @staticmethod
    def _read_notice_payload(receipt_ref: str, payload: dict, read_artifact: Callable) -> dict[str, Any]:
        """Shared original-row projection for live reads and verified cold copies."""
        from aq_next.data.paper_phase_evidence import SourceObservationVersion

        query = payload["query_identity"]
        request = DisclosureCoverageRequest(
            instrument_id=query["instrument_id"], issuer_ref=query["issuer_ref"],
            knowledge_cutoff=query["knowledge_cutoff"], scope_ref=query["scope_ref"],
            start_at=query["start_at"], end_at=query["end_at"],
            document_types=tuple(query["document_types"]),
        )
        if not request.instrument_id.startswith(("CN.SH.", "CN.SZ.")):
            _fail("CNINFO_SCOPE_UNSUPPORTED", "cninfo_public.receipt", "unsupported public stock scope")
        start = _aware_instant(request.start_at, "cninfo_public.start_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
        end = _aware_instant(request.end_at, "cninfo_public.end_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
        expected_window = f"{start.date().isoformat()}~{(end - timedelta(microseconds=1)).date().isoformat()}"
        records: list[dict[str, Any]] = []
        page_errors: list[dict[str, Any]] = []
        captures = payload["captures"]
        for capture in captures:
            if capture["role"] != "ANNOUNCEMENT_PAGE":
                continue
            if capture["http_status"] != 200 or capture["response_ref"] is None:
                page_errors.append({"page_number": capture["page_number"], "code": "ANNOUNCEMENT_PAGE_UNAVAILABLE"})
                continue
            raw = read_artifact(capture["response_ref"], capture["response_sha256"])
            request_bytes = read_artifact(capture["request_ref"], capture["request_sha256"])
            if type(raw) is not bytes or type(request_bytes) is not bytes:
                _fail("SOURCE_ATTEMPT_ARTIFACT_UNAVAILABLE", "cninfo_public.page", "original page bytes are unavailable")
            try:
                form_pairs = parse_qsl(request_bytes.decode("utf-8"), strict_parsing=True, max_num_fields=20)
                form = dict(form_pairs)
                stock, org_id = form["stock"].split(",")
                if (
                    len(form) != len(form_pairs) or stock != request.instrument_id[-6:]
                    or re.fullmatch(r"[A-Za-z0-9_-]{1,80}", org_id) is None
                    or capture["url"] != _CNINFO_ANNOUNCEMENT_QUERY
                    or capture["method"] != "POST" or form["seDate"] != expected_window
                    or form["column"] != ("sse" if request.instrument_id.startswith("CN.SH.") else "szse")
                    or form["pageSize"] != str(_CNINFO_PAGE_SIZE)
                    or form["pageNum"] != str(capture["page_number"])
                ):
                    raise ValueError
            except (ValueError, KeyError, UnicodeDecodeError):
                _fail("CNINFO_QUERY_IDENTITY_MISMATCH", "cninfo_public.page", "archived page does not match the requested security")
            if len(raw) > _CNINFO_MAX_RESPONSE_BYTES:
                _fail("CNINFO_RESPONSE_TOO_LARGE", "cninfo_public.page", "original page exceeds the public query bound")
            try:
                _, _, _, rows = CNInfoPublicObservationAcquirer._decode_page(raw)
            except ValueError as exc:
                page_errors.append({"page_number": capture["page_number"], "code": str(exc)})
                continue
            if len(rows) > _CNINFO_PAGE_SIZE or len(records) + len(rows) > _CNINFO_PAGE_SIZE * _CNINFO_MAX_PAGES:
                _fail("CNINFO_RECORD_LIMIT_EXCEEDED", "cninfo_public.records", "public metadata exceeds the acquisition bound")
            for index, row in enumerate(rows):
                record = CNInfoPublicObservationAcquirer._notice_metadata(row, request, org_id, payload["observed_at"])
                record.update(
                    page_number=capture["page_number"], row_index=index,
                    response_ref=capture["response_ref"], response_sha256=capture["response_sha256"],
                )
                recorded = _aware_instant(payload["observed_at"], "cninfo_public.observed_at")
                published = record["published_at"]
                record.update(SourceObservationVersion(
                    published_at=_aware_instant(published, "cninfo_public.published_at") if published else None,
                    observed_at=recorded, ingested_at=recorded,
                    revision=f"observed:{capture['response_sha256']}:{index}",
                    source="CNINFO", use_scope="DISPLAY_ONLY",
                ).as_dict())
                record["ingestion_time_basis"] = "ARCHIVE_RECEIPT_RECORDED_AT"
                record["revision_basis"] = "OBSERVED_BYTES_NOT_PUBLISHER_REVISION"
                records.append(record)
        incomplete = (
            payload["attempt_status"] != "RESPONSE_RECEIVED"
            or payload["pagination_observation"] != "CLOSED_AS_OBSERVED"
            or bool(payload["anomalies"] or page_errors)
            or any(row["missing_fields"] or row["issues"] for row in records)
        )
        # This status describes returned metadata only. An empty page is not
        # NO_EVENT, and closed observed pagination is not coverage evidence.
        if records:
            data_status = "PARTIAL_OBSERVATION" if incomplete else "OBSERVED"
        elif not incomplete and payload["reported_total"] == 0:
            data_status = "EMPTY_OBSERVATION"
        else:
            data_status = "UNAVAILABLE"
        result = {
            "schema_id": "AQN-CNINFO-PUBLIC-NOTICE-QUERY/1",
            "provider_id": "CNINFO", "upstream": _CNINFO_ANNOUNCEMENT_QUERY,
            "receipt_ref": receipt_ref, "query": request.query_identity(),
            "observed_at": payload["observed_at"], "clock_basis": "LOCAL_SYSTEM_CLOCK_UNVERIFIED",
            "data_status": data_status, "attempt_status": payload["attempt_status"],
            "pagination_observation": payload["pagination_observation"],
            "reported_total": payload["reported_total"], "row_count": len(records),
            "records": records, "anomalies": list(payload["anomalies"]), "page_errors": page_errors,
            "qualification": payload["qualification"], "coverage_status": "UNKNOWN",
            "rights_status": payload["rights_status"], "revision_status": payload["revision_status"],
            "retraction_status": payload["retraction_status"], "stable_view_status": payload["stable_view_status"],
            "body_status": "NOT_FETCHED", "model_input_authorized": False, "execution_authorized": False,
        }
        _bounded_json_size(result, MAX_COVERAGE_JSON_BYTES, "cninfo_public.result")
        return result

    @staticmethod
    def _notice_metadata(
        row: Mapping[str, Any], request: DisclosureCoverageRequest, org_id: str, observed_at: str,
    ) -> dict[str, Any]:
        missing: list[str] = []
        issues: list[str] = []

        def text_field(name: str, limit: int) -> str | None:
            value = row.get(name)
            if value is None or value == "":
                missing.append(name)
                return None
            try:
                valid = type(value) is str and bool(value.strip()) and len(value.encode("utf-8")) <= limit
            except UnicodeEncodeError:
                valid = False
            if not valid:
                issues.append("INVALID_FIELD:" + name)
                return None
            return value

        document_id = CNInfoPublicObservationAcquirer._record_id(row)
        if document_id is None:
            if row.get("announcementId") in (None, ""):
                missing.append("announcementId")
            else:
                issues.append("INVALID_FIELD:announcementId")
        code = text_field("secCode", 6)
        name = text_field("secName", 256)
        issuer = text_field("orgId", 80)
        title = text_field("announcementTitle", 8192)
        if code is not None and code != request.instrument_id[-6:]:
            issues.append("SOURCE_SECURITY_MISMATCH")
        if issuer is not None and issuer != org_id:
            issues.append("SOURCE_ISSUER_MISMATCH")
        source_time = row.get("announcementTime")
        published = _cninfo_timestamp(source_time)
        date_only = type(source_time) is str and re.fullmatch(
            r"[0-9]{4}[-/][0-9]{2}[-/][0-9]{2}", source_time.strip(),
        ) is not None
        if published is None:
            issues.append("SOURCE_TIME_UNAVAILABLE")
            # Keep invalid representations in the original byte artifact only.
            source_time = None
        elif date_only:
            issues.append("SOURCE_TIME_DATE_ONLY")
        else:
            start = _aware_instant(request.start_at, "cninfo_public.start_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
            end = _aware_instant(request.end_at, "cninfo_public.end_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
            query_end = end - timedelta(microseconds=1)
            published_date = published.astimezone(_CNINFO_SOURCE_TIMEZONE).date()
            if not start.date() <= published_date <= query_end.date():
                issues.append("OUTSIDE_REQUEST_WINDOW")
            if published > _aware_instant(request.knowledge_cutoff, "cninfo_public.cutoff"):
                issues.append("SOURCE_TIME_AFTER_CUTOFF")
            if published > _aware_instant(observed_at, "cninfo_public.observed_at"):
                issues.append("SOURCE_TIME_AFTER_OBSERVATION")
        adjunct = text_field("adjunctUrl", 2048)
        document_url = None
        if adjunct is not None:
            if re.fullmatch(r"finalpage/[0-9]{4}-[0-9]{2}-[0-9]{2}/[A-Za-z0-9_-]+\.[Pp][Dd][Ff]", adjunct):
                document_url = "https://static.cninfo.com.cn/" + adjunct
            else:
                issues.append("UNSAFE_OR_UNSUPPORTED_DOCUMENT_URL")
        return {
            "document_id": document_id, "source_security_code": code, "source_security_name": name,
            "source_issuer_id": issuer, "title": title,
            "source_time_value": source_time,
            "source_time_encoding": "UNIX_MILLISECONDS" if type(source_time) is int else "SOURCE_TEXT" if type(source_time) is str else "UNKNOWN",
            "published_at": published.isoformat() if published is not None and not date_only else None,
            "published_date": published.astimezone(_CNINFO_SOURCE_TIMEZONE).date().isoformat() if published is not None else None,
            "source_time_precision": "DATE" if date_only and published is not None else "UNKNOWN",
            "observed_at": observed_at, "source_available_at": None,
            "document_url": document_url, "missing_fields": missing, "issues": issues,
        }

    @staticmethod
    def _open_https(request: urllib.request.Request, timeout: float):
        # Do not follow redirects. Even same-host, same-path redirects can
        # change a query parameter or convert POST to GET, breaking the
        # request/response identity bound by the archive receipt.
        class NoRedirect(urllib.request.HTTPRedirectHandler):
            def redirect_request(self, req, fp, code, msg, headers, newurl):
                return None

        opener = urllib.request.build_opener(NoRedirect())
        return opener.open(request, timeout=timeout)

    @staticmethod
    def _request_capture(
        *, role: str, url: str, method: str, request_bytes: bytes,
        request_encoding: str, page_number: int | None,
    ) -> dict[str, Any]:
        return {
            "role": role,
            "url": url,
            "method": method,
            "request_encoding": request_encoding,
            "request_bytes": request_bytes,
            "response_bytes": None,
            "http_status": None,
            "content_type": None,
            "page_number": page_number,
            "reported_total": None,
            "record_ids": [],
        }

    @staticmethod
    def _set_response_read_timeout(response: object, timeout_seconds: float) -> None:
        """Refresh urllib's underlying socket timeout before each body read."""
        fp = getattr(response, "fp", None)
        raw = getattr(fp, "raw", None)
        sock = getattr(raw, "_sock", None)
        setter = getattr(sock, "settimeout", None)
        if callable(setter):
            setter(timeout_seconds)

    def _send(self, capture, **kwargs):
        blocked, _ = self._budget.admit("CNINFO")
        if blocked:
            return _CNInfoHttpObservation(None, None, None, blocked, capture["url"])
        result = None
        try:
            result = self._send_bounded(capture, **kwargs)
            return result
        finally:
            self._budget.finish("CNINFO", rate_limited=result is not None and result.status == 429)

    def _send_bounded(
        self,
        capture: dict[str, Any],
        *,
        body: bytes | None,
        deadline_monotonic: float,
        remaining_bytes: int,
        referer: str,
    ) -> _CNInfoHttpObservation:
        if self._deadline_monotonic is not None:
            deadline_monotonic = min(deadline_monotonic, self._deadline_monotonic)
        headers = {
            "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
            "User-Agent": "AstraQuant CNINFO public disclosure observer/1.0",
            "Referer": referer,
            "Origin": _CNINFO_WEB_ROOT,
        }
        if body is not None:
            headers["Content-Type"] = "application/x-www-form-urlencoded; charset=UTF-8"
        req = urllib.request.Request(capture["url"], data=body, headers=headers, method=capture["method"])
        remaining_seconds = deadline_monotonic - self._monotonic()
        if remaining_seconds <= 0:
            return _CNInfoHttpObservation(None, None, None, "ACQUISITION_TIME_BOUND_EXCEEDED", capture["url"])
        byte_limit = min(_CNINFO_MAX_RESPONSE_BYTES, remaining_bytes)
        if byte_limit <= 0:
            return _CNInfoHttpObservation(None, None, None, "RESPONSE_TOO_LARGE", capture["url"])
        response = None
        # Lifecycle rejection is not a supplier failure. Recheck outside the
        # transport exception handler, without holding the lease during HTTP.
        with self._admission_scope():
            pass
        if self._wait_current is not None:
            self._wait_current()
        remaining_seconds = deadline_monotonic - self._monotonic()
        if remaining_seconds <= 0:
            return _CNInfoHttpObservation(None, None, None, "ACQUISITION_TIME_BOUND_EXCEEDED", capture["url"])
        try:
            response = self._opener(req, min(_CNINFO_TIMEOUT_SECONDS, remaining_seconds))
        except urllib.error.HTTPError as exc:
            # HTTP errors are still actual source responses. Read a bounded
            # error body and retain its status when possible.
            response = exc
        except (urllib.error.URLError, TimeoutError, OSError, ValueError):
            failure = "ACQUISITION_TIME_BOUND_EXCEEDED" if self._monotonic() >= deadline_monotonic else "NETWORK_FAILURE"
            return _CNInfoHttpObservation(None, None, None, failure, None)
        except Exception:
            failure = "ACQUISITION_TIME_BOUND_EXCEEDED" if self._monotonic() >= deadline_monotonic else "NETWORK_FAILURE"
            return _CNInfoHttpObservation(None, None, None, failure, None)
        finally:
            if response is None:
                with self._admission_scope():
                    pass
                if self._wait_current is not None:
                    self._wait_current()

        status = None
        content_type = None
        final_url: str | None = capture["url"]
        checking_host = False
        try:
            status = getattr(response, "status", None)
            if status is None:
                status = getattr(response, "code", None)
            content_type = response.headers.get("Content-Type") if getattr(response, "headers", None) is not None else None
            content_length = response.headers.get("Content-Length") if getattr(response, "headers", None) is not None else None
            final_url = response.geturl() if callable(getattr(response, "geturl", None)) else capture["url"]
            if type(final_url) is not str:
                final_url = None
            if final_url != capture["url"]:
                return _CNInfoHttpObservation(status, content_type, None, "REQUEST_IDENTITY_CHANGED", final_url)
            declared_length: int | None = None
            if type(content_length) is str and content_length.isdigit():
                declared_length = int(content_length)
            if declared_length is not None and declared_length > byte_limit:
                return _CNInfoHttpObservation(status, content_type, None, "RESPONSE_TOO_LARGE", final_url)
            if declared_length is None and type(content_length) is str and content_length:
                return _CNInfoHttpObservation(status, content_type, None, "SOURCE_RESPONSE_INVALID", final_url)
            if self._monotonic() >= deadline_monotonic:
                return _CNInfoHttpObservation(status, content_type, None, "ACQUISITION_TIME_BOUND_EXCEEDED", final_url)

            raw = bytearray()
            host_checks = 0
            while True:
                # The scheduler thread holds the same App lock every second.
                # Checking the host before every 8 KiB chunk spent the 30s
                # acquisition bound on lock waits (daily88–daily91, 2026-11-23)
                # before pagination. Recheck at start, every 8 chunks, and on
                # completion. A closed or changed host still fails closed.
                if self._wait_current is not None and host_checks % 8 == 0:
                    checking_host = True
                    self._wait_current()
                    checking_host = False
                    host_checks += 1
                remaining_seconds = deadline_monotonic - self._monotonic()
                if remaining_seconds <= 0:
                    complete = declared_length is not None and len(raw) == declared_length
                    return _CNInfoHttpObservation(
                        status, content_type, bytes(raw) if complete else None,
                        "ACQUISITION_TIME_BOUND_EXCEEDED", final_url,
                    )
                self._set_response_read_timeout(response, remaining_seconds)
                read_size = min(64 * 1024, byte_limit + 1 - len(raw))
                if read_size <= 0:
                    return _CNInfoHttpObservation(status, content_type, None, "RESPONSE_TOO_LARGE", final_url)
                # HTTPResponse.read(n) may wait for n bytes through multiple
                # recv calls; a per-recv socket timeout can restart on each
                # fragment. read1 returns after at most one underlying read,
                # letting this loop reapply the absolute deadline between
                # network chunks.
                read_once = getattr(response, "read1", None)
                if not callable(read_once):
                    return _CNInfoHttpObservation(status, content_type, None, "SOURCE_RESPONSE_INVALID", final_url)
                chunk = read_once(read_size)
                if type(chunk) is not bytes:
                    return _CNInfoHttpObservation(status, content_type, None, "SOURCE_RESPONSE_INVALID", final_url)
                host_checks += 1
                if not chunk:
                    if self._wait_current is not None:
                        checking_host = True
                        self._wait_current()
                        checking_host = False
                    complete = declared_length is None or len(raw) == declared_length
                    if not complete:
                        return _CNInfoHttpObservation(status, content_type, None, "INCOMPLETE_RESPONSE", final_url)
                    late_failure = "ACQUISITION_TIME_BOUND_EXCEEDED" if self._monotonic() >= deadline_monotonic else None
                    return _CNInfoHttpObservation(status, content_type, bytes(raw), late_failure, final_url)
                raw.extend(chunk)
                if len(raw) > byte_limit:
                    return _CNInfoHttpObservation(status, content_type, None, "RESPONSE_TOO_LARGE", final_url)
                if declared_length is not None and len(raw) > declared_length:
                    return _CNInfoHttpObservation(status, content_type, None, "SOURCE_RESPONSE_INVALID", final_url)
                if declared_length is not None and len(raw) == declared_length:
                    late_failure = "ACQUISITION_TIME_BOUND_EXCEEDED" if self._monotonic() >= deadline_monotonic else None
                    return _CNInfoHttpObservation(status, content_type, bytes(raw), late_failure, final_url)
                if self._monotonic() >= deadline_monotonic:
                    return _CNInfoHttpObservation(status, content_type, None, "ACQUISITION_TIME_BOUND_EXCEEDED", final_url)
        except Exception:
            if checking_host:
                raise
            failure = "ACQUISITION_TIME_BOUND_EXCEEDED" if self._monotonic() >= deadline_monotonic else "NETWORK_FAILURE"
            return _CNInfoHttpObservation(status, content_type, None, failure, final_url)
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()
            with self._admission_scope():
                pass
            if self._wait_current is not None:
                self._wait_current()

    @staticmethod
    def _capture_result(capture: dict[str, Any], response: _CNInfoHttpObservation) -> None:
        capture["http_status"] = response.status
        capture["content_type"] = response.content_type
        capture["response_bytes"] = response.response_bytes

    @staticmethod
    def _decode_page(raw: bytes) -> tuple[int, int, bool, list[dict[str, Any]]]:
        try:
            text = raw.decode("utf-8")
            value = json.loads(text, object_pairs_hook=_reject_duplicate_json_keys)
        except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, RecursionError) as exc:
            raise ValueError("CNINFO_RESPONSE_JSON_INVALID") from exc
        if type(value) is not dict:
            raise ValueError("CNINFO_RESPONSE_SHAPE_INVALID")
        total = value.get("totalAnnouncement")
        if type(total) is str and re.fullmatch(r"[0-9]{1,10}", total):
            total = int(total)
        if type(total) is not int or isinstance(total, bool) or total < 0:
            raise ValueError("CNINFO_RESPONSE_TOTAL_INVALID")
        total_pages = value.get("totalpages")
        if type(total_pages) is str and re.fullmatch(r"[0-9]{1,10}", total_pages):
            total_pages = int(total_pages)
        if type(total_pages) is not int or isinstance(total_pages, bool) or total_pages < 0:
            raise ValueError("CNINFO_RESPONSE_TOTAL_PAGES_INVALID")
        has_more = value.get("hasMore")
        if type(has_more) is not bool:
            raise ValueError("CNINFO_RESPONSE_HAS_MORE_INVALID")
        announcements = value.get("announcements")
        # The official frontend treats a falsey `announcements` field as an
        # empty UI result. Preserve that observed convention only when the
        # source's own reported total is zero; null with a positive total is
        # incomplete/malformed and cannot close pagination.
        if announcements is None and total == 0:
            announcements = []
        if type(announcements) is not list:
            raise ValueError("CNINFO_RESPONSE_SHAPE_INVALID")
        rows: list[dict[str, Any]] = []
        for item in announcements:
            if type(item) is not dict:
                raise ValueError("CNINFO_RESPONSE_RECORD_INVALID")
            rows.append(item)
        return total, total_pages, has_more, rows

    @staticmethod
    def _record_id(row: Mapping[str, Any]) -> str | None:
        value = row.get("announcementId")
        if type(value) is str:
            try:
                return value if value and len(value.encode("utf-8")) <= 256 else None
            except UnicodeEncodeError:
                return None
        if type(value) is int and not isinstance(value, bool) and value >= 0:
            return str(value)
        return None

    @staticmethod
    def _is_future(row: Mapping[str, Any], cutoff: datetime) -> bool:
        published = _cninfo_timestamp(row.get("announcementTime"))
        return published is not None and published > cutoff

    def acquire(self, request: DisclosureCoverageRequest) -> CNInfoPublicAcquisitionResult:
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "cninfo_public.request", "exact immutable disclosure request required")
        if request.instrument_id.startswith("CN.SH."):
            plate, column = "sh", "sse"
        elif request.instrument_id.startswith("CN.SZ."):
            plate, column = "sz", "szse"
        else:
            _fail("CNINFO_SCOPE_UNSUPPORTED", "cninfo_public.request", "only Shanghai and Shenzhen equities are exposed by this observed page")
        stock_code = request.instrument_id[-6:]
        start = _aware_instant(request.start_at, "cninfo_public.start_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
        end = _aware_instant(request.end_at, "cninfo_public.end_at").astimezone(_CNINFO_SOURCE_TIMEZONE)
        cutoff = _aware_instant(request.knowledge_cutoff, "cninfo_public.knowledge_cutoff")
        query_end = end - timedelta(microseconds=1)
        if query_end < start or (query_end.date() - start.date()).days + 1 > _CNINFO_MAX_WINDOW_DAYS:
            _fail("CNINFO_WINDOW_LIMIT_EXCEEDED", "cninfo_public.request", "public observer accepts at most a 31-day date window")
        date_window = f"{start.date().isoformat()}~{query_end.date().isoformat()}"
        landing_url = f"{_CNINFO_STOCK_PAGE}?plate={column}&stockCode={stock_code}"
        landing_capture = self._request_capture(
            role="ISSUER_PAGE", url=landing_url, method="GET",
            request_bytes=landing_url.encode("utf-8"), request_encoding="GET_URL_UTF8", page_number=None,
        )
        captures: list[dict[str, Any]] = [landing_capture]
        anomalies: list[str] = []
        record_ids: list[str] = []
        reported_total: int | None = None
        page_totals: list[int] = []
        page_total_pages_seen: list[int] = []
        fetched_rows = 0
        expected_pages: int | None = None
        page_number = 1
        attempt_status = "RESPONSE_RECEIVED"
        pagination_observation = "NOT_REACHED"
        start_mono = self._monotonic()
        deadline_monotonic = start_mono + _CNINFO_MAX_ELAPSED_SECONDS
        total_response_bytes = 0
        landing_response = self._send(
            landing_capture,
            body=None,
            deadline_monotonic=deadline_monotonic,
            remaining_bytes=_CNINFO_MAX_TOTAL_RESPONSE_BYTES - total_response_bytes,
            referer=landing_url,
        )
        self._capture_result(landing_capture, landing_response)
        if landing_response.response_bytes is not None:
            total_response_bytes += len(landing_response.response_bytes)
        issuer_org_id: str | None = None
        frontend_bundle_version: str | None = None
        if landing_response.failure is not None:
            if landing_response.failure == "RESPONSE_TOO_LARGE":
                attempt_status = "RESPONSE_TOO_LARGE"
            elif landing_response.failure in {"REQUEST_IDENTITY_CHANGED", "INCOMPLETE_RESPONSE", "SOURCE_RESPONSE_INVALID"}:
                attempt_status = "SOURCE_RESPONSE_INVALID"
            else:
                attempt_status = "NETWORK_FAILURE"
            anomalies.append(landing_response.failure)
        elif landing_response.status != 200 or landing_response.response_bytes is None:
            attempt_status = "SOURCE_RESPONSE_INVALID"
            anomalies.append("ISSUER_PAGE_HTTP_FAILURE")
        else:
            try:
                html = landing_response.response_bytes.decode("utf-8")
                page_stock = re.search(r'\bvar\s+stockCode\s*=\s*["\']([0-9]{6})["\']', html)
                org = re.search(r'\bvar\s+orgId\s*=\s*["\']([A-Za-z0-9_-]{1,80})["\']', html)
                bundle = re.search(r"person-stock-news\.js\?v=([0-9]{14})", html)
                if page_stock is None or page_stock.group(1) != stock_code or org is None or bundle is None:
                    raise ValueError("issuer mapping absent or mismatched")
                issuer_org_id = org.group(1)
                frontend_bundle_version = bundle.group(1)
            except (UnicodeDecodeError, ValueError):
                attempt_status = "SOURCE_RESPONSE_INVALID"
                anomalies.append("ISSUER_MAPPING_NOT_OBSERVED")

        if attempt_status == "RESPONSE_RECEIVED" and issuer_org_id is not None and frontend_bundle_version is not None:
            page_number = 1
            prior_total: int | None = None
            prior_total_pages: int | None = None
            while page_number <= _CNINFO_MAX_PAGES:
                remaining_seconds = deadline_monotonic - self._monotonic()
                remaining_bytes = _CNINFO_MAX_TOTAL_RESPONSE_BYTES - total_response_bytes
                if remaining_seconds <= 0:
                    attempt_status = "NETWORK_FAILURE"
                    anomalies.append("ACQUISITION_TIME_BOUND_EXCEEDED")
                    pagination_observation = "INCOMPLETE"
                    break
                if remaining_bytes <= 0:
                    attempt_status = "RESPONSE_TOO_LARGE"
                    anomalies.append("ACQUISITION_BYTE_BOUND_EXCEEDED")
                    pagination_observation = "INCOMPLETE"
                    break
                fields = [
                    ("stock", f"{stock_code},{issuer_org_id}"),
                    ("tabName", "fulltext"),
                    ("pageSize", str(_CNINFO_PAGE_SIZE)),
                    ("pageNum", str(page_number)),
                    ("column", column),
                    ("category", ""),
                    ("plate", plate),
                    ("seDate", date_window),
                    ("searchkey", ""),
                    ("secid", ""),
                    ("sortName", ""),
                    ("sortType", ""),
                    ("isHLtitle", "true"),
                ]
                body = urlencode(fields).encode("utf-8")
                capture = self._request_capture(
                    role="ANNOUNCEMENT_PAGE", url=_CNINFO_ANNOUNCEMENT_QUERY,
                    method="POST", request_bytes=body,
                    request_encoding="FORM_URLENCODED_UTF8", page_number=page_number,
                )
                captures.append(capture)
                response = self._send(
                    capture, body=body,
                    deadline_monotonic=deadline_monotonic,
                    remaining_bytes=remaining_bytes,
                    referer=landing_url,
                )
                self._capture_result(capture, response)
                if response.response_bytes is not None:
                    total_response_bytes += len(response.response_bytes)
                if response.failure is not None:
                    if response.failure == "RESPONSE_TOO_LARGE":
                        attempt_status = "RESPONSE_TOO_LARGE"
                        anomalies.append(response.failure)
                    elif response.failure in {"REQUEST_IDENTITY_CHANGED", "INCOMPLETE_RESPONSE", "SOURCE_RESPONSE_INVALID"}:
                        attempt_status = "SOURCE_RESPONSE_INVALID"
                        anomalies.append(response.failure)
                        if page_number > 1:
                            anomalies.append("MISSING_PAGE")
                    elif response.failure == "ACQUISITION_TIME_BOUND_EXCEEDED":
                        attempt_status = "NETWORK_FAILURE"
                        anomalies.append(response.failure)
                        if page_number > 1:
                            anomalies.append("MISSING_PAGE")
                    else:
                        attempt_status = "NETWORK_FAILURE"
                        anomalies.extend([response.failure if response.failure in {
                            "FREE_DATA_RATE_LIMITED", "MARKET_SOURCE_UPSTREAM_BUSY",
                        } else "NETWORK_FAILURE", "MISSING_PAGE"])
                    pagination_observation = "INCOMPLETE"
                    break
                if response.status != 200 or response.response_bytes is None:
                    attempt_status = "SOURCE_RESPONSE_INVALID"
                    anomalies.append("ANNOUNCEMENT_PAGE_HTTP_FAILURE")
                    pagination_observation = "INCOMPLETE"
                    break
                try:
                    page_total, page_total_pages, page_has_more, rows = self._decode_page(response.response_bytes)
                except ValueError as exc:
                    attempt_status = "SOURCE_RESPONSE_INVALID"
                    anomalies.append(str(exc) if str(exc).isupper() else "SOURCE_RESPONSE_INVALID")
                    pagination_observation = "INCOMPLETE"
                    break
                if len(rows) > _CNINFO_PAGE_SIZE:
                    attempt_status = "SOURCE_RESPONSE_INVALID"
                    anomalies.append("PAGE_SIZE_EXCEEDED")
                    pagination_observation = "UNSTABLE"
                    break
                if prior_total is None:
                    reported_total = prior_total = page_total
                    prior_total_pages = page_total_pages
                    calculated_pages = (page_total + _CNINFO_PAGE_SIZE - 1) // _CNINFO_PAGE_SIZE
                    expected_pages = max(1, calculated_pages)
                    if expected_pages > _CNINFO_MAX_PAGES:
                        anomalies.append("PAGINATION_BOUND_EXCEEDED")
                        pagination_observation = "INCOMPLETE"
                        break
                else:
                    if page_total != prior_total or page_total_pages != prior_total_pages:
                        anomalies.append("PAGINATION_CHANGED")
                        pagination_observation = "UNSTABLE"
                    calculated_pages = (page_total + _CNINFO_PAGE_SIZE - 1) // _CNINFO_PAGE_SIZE
                # The current CNINFO frontend derives its page count from
                # totalAnnouncement. An archived positive response has six
                # rows, totalAnnouncement=6, hasMore=false, and totalpages=0.
                # Preserve that unavailable field as an anomaly, then use the
                # reported total plus hasMore to verify observed pagination.
                total_pages_unavailable = page_total_pages == 0 and page_total > 0
                if total_pages_unavailable:
                    anomalies.append("PAGINATION_TOTAL_PAGES_UNAVAILABLE")
                indicator_mismatch = (
                    (
                        page_total_pages != calculated_pages
                        and not total_pages_unavailable
                    )
                    or page_has_more != (page_number < expected_pages)
                )
                if indicator_mismatch:
                    anomalies.append("PAGINATION_INDICATOR_MISMATCH")
                    pagination_observation = "UNSTABLE"
                page_totals.append(page_total)
                page_total_pages_seen.append(page_total_pages)
                ids: list[str] = []
                for row in rows:
                    document_id = self._record_id(row)
                    if document_id is None:
                        anomalies.append("SOURCE_RECORD_ID_MISSING")
                        attempt_status = "SOURCE_RESPONSE_INVALID"
                        continue
                    ids.append(document_id)
                    record_ids.append(document_id)
                    if self._is_future(row, cutoff):
                        anomalies.append("FUTURE_KNOWLEDGE")
                capture["reported_total"] = page_total
                capture["record_ids"] = ids
                fetched_rows += len(rows)
                if indicator_mismatch:
                    break
                if expected_pages is None or page_number >= expected_pages:
                    break
                page_number += 1

            if attempt_status == "RESPONSE_RECEIVED" and expected_pages is not None:
                if self._monotonic() >= deadline_monotonic:
                    attempt_status = "NETWORK_FAILURE"
                    anomalies.append("ACQUISITION_TIME_BOUND_EXCEEDED")
                    pagination_observation = "INCOMPLETE"
                elif "PAGINATION_INDICATOR_MISMATCH" in anomalies or "PAGINATION_CHANGED" in anomalies:
                    pagination_observation = "UNSTABLE"
                elif (
                    len(page_totals) != expected_pages
                    or len(page_total_pages_seen) != expected_pages
                    or fetched_rows != reported_total
                ):
                    if "PAGINATION_CHANGED" not in anomalies:
                        anomalies.append("MISSING_PAGE")
                    pagination_observation = "INCOMPLETE"
                else:
                    pagination_observation = "CLOSED_AS_OBSERVED"
                seen_ids: set[str] = set()
                duplicate = False
                for value in record_ids:
                    if value in seen_ids:
                        duplicate = True
                        break
                    seen_ids.add(value)
                if duplicate:
                    anomalies.append("DUPLICATE_RECORD_IDS")
                    pagination_observation = "UNSTABLE"

        # Preserve the first-occurrence order of anomalies; it is part of the
        # auditable attempt outcome and is bounded by the archive contract.
        anomalies = list(dict.fromkeys(anomalies))[:32]
        observed_at = datetime.now(timezone.utc).isoformat()
        with self._admission_scope():
            receipt = self._archive.record_unqualified_source_attempt(
                request,
                observed_at=observed_at,
                captures=tuple(captures),
                attempt_status=attempt_status,
                anomalies=tuple(anomalies),
                frontend_reference_url=_CNINFO_STOCK_PAGE,
                frontend_bundle_version=frontend_bundle_version,
                pagination_observation=pagination_observation,
                reported_total=reported_total,
                record_ids=tuple(record_ids),
            )
        return CNInfoPublicAcquisitionResult(
            receipt.reference,
            attempt_status,
            pagination_observation,
            tuple(anomalies),
            reported_total,
            sum(1 for item in captures if item["role"] == "ANNOUNCEMENT_PAGE" and item["response_bytes"] is not None),
            tuple(record_ids),
        )


class CNInfoPublicNoticeService:
    """Profile-bound manual query/read over the original disclosure archive.

    These methods return unqualified public metadata and original references.
    They never register a source or resolve NEWS coverage. PDF acquisition is a
    separate explicit personal-only call with a host-bound current-policy check.
    Input windows are explicit timezone-aware instants, with an exclusive end.
    """

    def __init__(
        self, *, profile_lease: object, snapshot_store: object,
        recheck_admission: Callable[[], None] | None = None,
        document_admission: Callable[[], Mapping[str, Any]] | None = None,
    ) -> None:
        from aq_next.data.snapshots import SnapshotStore
        from aq_next.persistence.profile_lease import ProfileLease

        if (
            type(profile_lease) is not ProfileLease
            or type(snapshot_store) is not SnapshotStore
            or getattr(snapshot_store, "_profile_lease", None) is not profile_lease
            or snapshot_store.import_dir.resolve() != profile_lease.profile_root.resolve() / "imports"
        ):
            _fail("DISCLOSURE_PROFILE_LEASE_INVALID", "public_service", "original SnapshotStore must share the exact profile lease and imports root")
        if recheck_admission is not None and not callable(recheck_admission):
            _fail("CNINFO_PUBLIC_ADMISSION_INVALID", "public_service", "host admission must be callable")
        if document_admission is not None and not callable(document_admission):
            _fail("CNINFO_DOCUMENT_ADMISSION_REQUIRED", "public_service", "document admission must be a host callback")
        profile_lease.assert_owner()
        self._profile_lease = profile_lease
        self._recheck_admission = recheck_admission
        self._document_admission = document_admission
        self._archive = SnapshotDisclosureEvidenceArchive(
            snapshot_store, provider_contract_id=CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID,
        )

    @contextmanager
    def _scope(self, *, executing: bool = True):
        with self._profile_lease.operation():
            if self._recheck_admission is not None:
                self._recheck_admission()
            if executing:
                from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

                assert_profile_transfer_execution_allowed(profile_lease=self._profile_lease)
            yield

    def query_notices(
        self, payload: Mapping[str, Any], *, assert_current: Callable[[], Any] | None = None,
        assert_wait_current: Callable[[], Any] | None = None, deadline_monotonic: float | None = None,
    ) -> dict[str, Any]:
        """Explicit acquisition; callers cannot supply clocks, rights or receipts."""
        if type(payload) is not dict or set(payload) != {"instrument_id", "start_at", "end_at"}:
            _fail("CNINFO_PUBLIC_QUERY_INVALID", "public_query", "expected instrument_id, start_at and exclusive end_at only")
        if any(guard is not None and not callable(guard) for guard in (assert_current, assert_wait_current)):
            _fail("CNINFO_PUBLIC_ADMISSION_INVALID", "public_query", "host guards must be callable")

        @contextmanager
        def admission():
            with self._scope():
                if assert_current is not None:
                    assert_current()
                yield
                if assert_current is not None:
                    assert_current()
        instrument = payload["instrument_id"]
        if type(instrument) is not str or re.fullmatch(r"CN\.(SH|SZ)\.[0-9]{6}", instrument) is None:
            _fail("CNINFO_SCOPE_UNSUPPORTED", "public_query.instrument_id", "only canonical Shanghai and Shenzhen securities are supported")
        start = _aware_instant(payload["start_at"], "public_query.start_at")
        end = _aware_instant(payload["end_at"], "public_query.end_at")
        cutoff = datetime.now(timezone.utc)
        if end > cutoff:
            _fail("CNINFO_PUBLIC_QUERY_INVALID", "public_query.end_at", "query end must not be in the future")
        if start >= end:
            _fail("CNINFO_WINDOW_LIMIT_EXCEEDED", "public_query", "expected an ordered window")
        try:
            start_day = start.astimezone(_CNINFO_SOURCE_TIMEZONE).date()
            last_day = (end.astimezone(_CNINFO_SOURCE_TIMEZONE) - timedelta(microseconds=1)).date()
        except (OverflowError, ValueError):
            _fail("CNINFO_SOURCE_TIME_INVALID", "public_query", "window cannot be represented in the source timezone")
        if not 1 <= (last_day - start_day).days + 1 <= _CNINFO_MAX_WINDOW_DAYS:
            _fail("CNINFO_WINDOW_LIMIT_EXCEEDED", "public_query", "expected an ordered window spanning at most 31 Shanghai dates")
        with admission():
            identity = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            request = DisclosureCoverageRequest(
                instrument_id=instrument, issuer_ref="unverified:cninfo-public:" + instrument,
                knowledge_cutoff=cutoff.isoformat(),
                scope_ref="cninfo-public-query:" + hashlib.sha256(identity.encode()).hexdigest(),
                start_at=start.isoformat(), end_at=end.isoformat(),
                document_types=("CNINFO_FULLTEXT_ANNOUNCEMENTS",),
            )
        acquirer = CNInfoPublicObservationAcquirer(
            self._archive, _admission_scope=admission, _wait_current=assert_wait_current,
            _deadline_monotonic=deadline_monotonic,
        )
        result = acquirer.query_notices(request)
        with admission():
            return result

    def read_notices(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Read this profile's receipt without network or a new observation time."""
        if (
            type(payload) is not dict or set(payload) != {"receipt_ref"}
            or type(payload["receipt_ref"]) is not str
            or re.fullmatch(r"disclosure-evidence:sha256:[0-9a-f]{64}", payload["receipt_ref"]) is None
        ):
            _fail("CNINFO_PUBLIC_READ_INVALID", "public_read", "expected an original disclosure observation receipt reference")
        with self._scope(executing=False):
            return CNInfoPublicObservationAcquirer(self._archive).read_notices(payload["receipt_ref"])

    def _document_acquirer(self, *, executing: bool):
        from aq_next.data.cninfo_public_documents import CNInfoPublicDocumentAcquirer
        return CNInfoPublicDocumentAcquirer(
            self._archive, document_admission=self._document_admission,
            admission_scope=lambda: self._scope(executing=executing),
        )

    def query_documents(
        self, payload: Mapping[str, Any], *, assert_current: Callable[[], Any] | None = None,
        assert_wait_current: Callable[[], Any] | None = None, deadline_monotonic: float | None = None,
    ) -> dict[str, Any]:
        """Only explicit IDs from this profile's original notice receipt; no URL input."""
        if type(payload) is not dict or set(payload) != {"notice_receipt_ref", "document_ids"}:
            _fail("CNINFO_DOCUMENT_QUERY_INVALID", "public_documents", "expected original notice receipt and document IDs only")
        if any(guard is not None and not callable(guard) for guard in (assert_current, assert_wait_current)):
            _fail("CNINFO_PUBLIC_ADMISSION_INVALID", "public_documents", "host guards must be callable")
        from aq_next.data.cninfo_public_documents import CNInfoPublicDocumentAcquirer

        @contextmanager
        def admission():
            with self._scope():
                if assert_current is not None:
                    assert_current()
                if assert_wait_current is not None:
                    assert_wait_current()
                yield
                if assert_current is not None:
                    assert_current()

        reader = CNInfoPublicDocumentAcquirer(
            self._archive, document_admission=self._document_admission, admission_scope=admission,
        )
        return reader.query_documents(payload["notice_receipt_ref"], payload["document_ids"],
                                      deadline_monotonic=deadline_monotonic)

    def read_documents(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        """Verify this profile's original document receipt without network or re-dating."""
        if type(payload) is not dict or set(payload) != {"document_receipt_ref"}:
            _fail("CNINFO_DOCUMENT_READ_INVALID", "public_documents", "expected original document receipt only")
        return self._document_acquirer(executing=False).read_documents(payload["document_receipt_ref"])

    def read_documents_for_notice(self, notice_receipt_ref: str, knowledge_cutoff: str) -> dict[str, Any]:
        """Bounded read seam for the owner; it does not refresh or fill missing bodies."""
        from aq_next.data.cninfo_public_documents import DOCUMENT_KIND
        if type(notice_receipt_ref) is not str or re.fullmatch(r"disclosure-evidence:sha256:[0-9a-f]{64}", notice_receipt_ref) is None:
            _fail("CNINFO_DOCUMENT_READ_INVALID", "public_documents", "expected original notice receipt")
        cutoff = _aware_instant(knowledge_cutoff, "public_documents.cutoff")
        reader = self._document_acquirer(executing=False)
        selected, scanned, byte_count, limited = None, 0, 0, False
        excluded = 0
        with self._scope(executing=False):
            reader._check()
            # Validate the parent before scanning this same immutable namespace.
            self.read_notices({"receipt_ref": notice_receipt_ref})
            store = self._archive._snapshot_store
            probe = store._disclosure_object_path("receipts", "0" * 64, suffix=".json", create=False)
            if probe is not None:
                with os.scandir(probe.parent) as entries:
                    for entry in entries:
                        if scanned == 128:
                            limited = True
                            break
                        scanned += 1
                        if re.fullmatch(r"[0-9a-f]{64}\.json", entry.name) is None:
                            continue
                        reference = "disclosure-evidence:sha256:" + entry.name[:-5]
                        raw = store.load_disclosure_receipt(reference)
                        if raw is None:
                            continue
                        byte_count += len(raw)
                        if byte_count > 16 * 1024 * 1024:
                            limited = True
                            break
                        receipt = self._archive.read_evidence(reference)
                        if receipt is None or receipt.kind != DOCUMENT_KIND:
                            continue
                        value = receipt.payload()
                        if value.get("notice_receipt_ref") != notice_receipt_ref:
                            continue
                        completed = _aware_instant(value.get("completed_at"), "public_documents.completed_at")
                        if completed > cutoff:
                            excluded += 1
                            continue
                        if selected is None or (completed, reference) > selected:
                            selected = (completed, reference)
            observation = None if selected is None else reader.read_documents(selected[1])
            reader._check()
        return {"observation": observation, "scanned_receipts": scanned, "scan_limit_reached": limited,
                "excluded_after_cutoff": excluded, "selection": "LATEST_DOCUMENT_OBSERVATION_WITHIN_BOUNDED_SCAN"}


    def read_document_observations_for_notice(
        self, notice_receipt_ref: str, knowledge_cutoff: str, *,
        document_receipt_refs: tuple[str, ...] | None = None,
    ) -> dict[str, Any]:
        """Read explicit original batches; never loop acquisition to evade limits."""
        if document_receipt_refs is None:
            latest = self.read_documents_for_notice(notice_receipt_ref, knowledge_cutoff)
            return {key: value for key, value in latest.items() if key != "observation"} | {
                "observations": [] if latest["observation"] is None else [latest["observation"]],
            }
        if (type(document_receipt_refs) is not tuple or len(document_receipt_refs) > 4
                or any(type(ref) is not str or re.fullmatch(r"disclosure-evidence:sha256:[0-9a-f]{64}", ref) is None
                       for ref in document_receipt_refs)
                or len(set(document_receipt_refs)) != len(document_receipt_refs)):
            _fail("CNINFO_DOCUMENT_READ_INVALID", "personal_documents", "at most four exact original batch references required")
        cutoff = _aware_instant(knowledge_cutoff, "personal_documents.cutoff")
        reader = self._document_acquirer(executing=False)
        result = {"observations": [], "scanned_receipts": 0, "scan_limit_reached": False,
                  "excluded_after_cutoff": 0, "selection": "EXPLICIT_ORIGINAL_RECEIPTS"}
        with self._scope(executing=False):
            reader._check()
            self.read_notices({"receipt_ref": notice_receipt_ref})
            for reference in document_receipt_refs:
                value = reader.read_documents(reference)
                result["scanned_receipts"] += 1
                if value["notice_receipt_ref"] != notice_receipt_ref:
                    _fail("CNINFO_DOCUMENT_PARENT_MISMATCH", "personal_documents", "batch belongs to another original request")
                if _aware_instant(value["completed_at"], "personal_documents.completed_at") > cutoff:
                    result["excluded_after_cutoff"] += 1
                    continue
                result["observations"].append(value)
                _bounded_json_size(result, MAX_COVERAGE_JSON_BYTES, "personal_documents")
            reader._check()
        return result

    def read_observations_before(self, instrument_id: str, knowledge_cutoff: str) -> dict[str, Any]:
        """Read at most 128 original receipt envelopes; never fetch or re-date.

        The selected latest observation is only latest within this bounded
        scan. Even a complete scan proves neither issuer nor event coverage.
        """
        if type(instrument_id) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument_id) is None:
            _fail("CNINFO_SCOPE_UNSUPPORTED", "public_read.instrument", "canonical security required")
        cutoff = _aware_instant(knowledge_cutoff, "public_read.cutoff")
        from aq_next.data.paper_phase_evidence import SourceObservationVersion, select_source_version_before

        versions = []
        scanned = 0
        after_cutoff = 0
        scan_limit = False
        envelope_bytes = 0
        with self._scope(executing=False):
            store = self._archive._snapshot_store
            # Use the original namespace/path owner, without creating a path.
            probe = store._disclosure_object_path("receipts", "0" * 64, suffix=".json", create=False)
            if probe is not None:
                with os.scandir(probe.parent) as entries:
                    for entry in entries:
                        if scanned == 128:
                            scan_limit = True
                            break
                        scanned += 1
                        if not re.fullmatch(r"[0-9a-f]{64}\.json", entry.name):
                            continue
                        reference = "disclosure-evidence:sha256:" + entry.name[:-5]
                        raw = store.load_disclosure_receipt(reference)
                        if raw is None:
                            continue
                        envelope_bytes += len(raw)
                        if envelope_bytes > 16 * 1024 * 1024:
                            scan_limit = True
                            break
                        if hashlib.sha256(raw).hexdigest() != entry.name[:-5]:
                            _fail("SOURCE_RECEIPT_DIGEST_INVALID", "personal_news.receipt", "original receipt hash differs")
                        try:
                            envelope = json.loads(raw)
                            if type(envelope) is not dict:
                                raise ValueError()
                        except (ValueError, UnicodeError, RecursionError):
                            _fail("SOURCE_RECEIPT_INVALID", "personal_news.receipt", "invalid original receipt envelope")
                        if (envelope.get("provider_contract_id") != CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID
                                or envelope.get("kind") != "UNQUALIFIED_SOURCE_ATTEMPT"):
                            continue
                        receipt = self._archive.read_evidence(reference)
                        if receipt is None:
                            continue
                        value = receipt.payload()
                        if value["query_identity"]["instrument_id"] != instrument_id:
                            continue
                        observed = _aware_instant(value["observed_at"], "public_read.observed_at")
                        version = SourceObservationVersion(None, observed, observed, reference, "CNINFO", "DISPLAY_ONLY")
                        if not version.known_at(cutoff):
                            after_cutoff += 1
                        else:
                            versions.append(version)
            # Re-open raw page bytes only for the selected bounded observation.
            selected = select_source_version_before(versions, cutoff)
            observation = None if selected is None else self.read_notices({"receipt_ref": selected.revision})
        return {
            "observation": observation, "scanned_receipts": scanned,
            "scan_limit_reached": scan_limit, "excluded_after_cutoff": after_cutoff,
            "selection": "LATEST_OBSERVED_WITHIN_BOUNDED_SCAN",
        }


_PERSONAL_OBSERVATION_OWNER_TOKEN = object()


class CNInfoPersonalObservationOwner:
    """Resources-bound current request observations, never a SOURCE issuer."""

    provider_contract_id = CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID
    qualification = "PERSONAL_RESEARCH"
    rights_generation = 1
    # The limited personal grant covers reading for the paper loop and feeding
    # a model.  It no longer implies which model: a user-configured cloud API
    # is admitted exactly like a local runtime, so REMOTE_MODEL_INPUT belongs
    # to the grant instead of being refused downstream.
    permitted_uses = ("LOCAL_PAPER_RESEARCH", "LOCAL_MODEL_INPUT", "REMOTE_MODEL_INPUT")
    supports_all_configured_equities = False

    def __init__(self, resources, *, _token):
        if _token is not _PERSONAL_OBSERVATION_OWNER_TOKEN:
            raise TypeError("PERSONAL_NEWS_OWNER_PRIVATE")
        from aq_next.paper_runtime_resources import PaperRuntimeResources

        if type(resources) is not PaperRuntimeResources or type(resources.cninfo_public_notices) is not CNInfoPublicNoticeService:
            _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "original Resources and notice service required")
        self._resources = resources
        self._service = resources.cninfo_public_notices
        self._profile_lease = self._service._profile_lease
        self._policy_assert_current = resources.personal_research_policy_assert_current
        if not callable(self._policy_assert_current) or self._service._archive._snapshot_store is not resources.snapshot_store:
            _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "current policy and original store required")
        owner = resources._issued_runtime_qualification_owner()
        configuration = json.loads(owner._configuration_json)
        self.account_id = configuration["account_id"]
        self.configuration_digest = configuration["digest"]
        self._symbols = tuple(configuration["symbols"])
        market = resources.snapshot_resolver.__self__
        self.source_generation = market._qualification_source_rights_generation + 1
        self.source_revision = market._provider_factories[0].source_revision
        self._prepared_observation = None
        policy = self._policy_assert_current()
        self.evidence_digest = hashlib.sha256(json.dumps({
            "schema": "AQN-CNINFO-PERSONAL-OBSERVATION-USE/1",
            "account_id": self.account_id, "configuration_digest": self.configuration_digest,
            "source_revision": market._provider_factories[0].source_revision,
            "policy": policy, "qualification": self.qualification,
            "coverage_status": "UNKNOWN", "body_status": "NOT_FETCHED",
        }, sort_keys=True, separators=(",", ":")).encode()).hexdigest()

    @classmethod
    def _from_runtime_resources(cls, resources):
        return cls(resources, _token=_PERSONAL_OBSERVATION_OWNER_TOKEN)

    def assert_current(self):
        resources = self._resources
        if (resources.personal_research_policy_assert_current is not self._policy_assert_current
                or resources.cninfo_public_notices is not self._service
                or resources.snapshot_store is not self._service._archive._snapshot_store):
            _fail("PERSONAL_RESEARCH_POLICY_REVOKED", "personal_news", "original owner changed")
        self._profile_lease.assert_owner()
        self._policy_assert_current()
        return self

    def _check_scope(self, instrument_id, cutoff, required_uses):
        self.assert_current()
        if (type(instrument_id) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument_id) is None
                or f"{instrument_id.split('.')[2]}.{instrument_id.split('.')[1]}" not in self._symbols):
            _fail("PERSONAL_NEWS_SCOPE_INVALID", "personal_news", "security is outside the original account")
        _aware_instant(cutoff, "personal_news.cutoff")
        # The two local research uses are the floor of this grant; a model
        # input use is admitted in either destination, but nothing outside the
        # declared grant (for example a commercial or execution use) is.
        required = None
        if isinstance(required_uses, tuple) and all(type(use) is str for use in required_uses):
            required = frozenset(required_uses)
        if (required is None or not frozenset(REQUIRED_LOCAL_USES).issubset(required)
                or not required.issubset(frozenset(self.permitted_uses))):
            _fail("PERSONAL_RESEARCH_USE_SCOPE_UNSUPPORTED", "personal_news",
                  "personal research use is outside the limited observation grant")

    def _envelope(self, instrument_id, cutoff, observed):
        return {
            "schema_id": "AQN-CNINFO-PERSONAL-OBSERVATION/1",
            "account_id": self.account_id, "configuration_digest": self.configuration_digest,
            "instrument_id": instrument_id, "knowledge_cutoff": cutoff,
            "qualification": "PERSONAL_RESEARCH", "rights_status": "UNKNOWN",
            "coverage_status": "UNKNOWN", "body_status": "NOT_FETCHED",
            "usage_scope": "PERSONAL_LOCAL_LIMITED_ANALYSIS", **observed,
        }

    def bind_prepared_observation(
        self, *, instrument_id: str, notice_receipt_ref: str,
        document_receipt_refs: tuple[str, ...] = (), requested_window: tuple[str, str],
    ) -> dict[str, Any]:
        """Bind one current preparation by original refs, not a directory index.

        Resources supplies refs from its existing bounded refresh/checkpoint.
        No payload authority, new store or acquisition is created here.
        """
        from aq_next.persistence.ledger import ClockReading

        self.assert_current()
        reading = None
        for _attempt in range(3):
            try:
                reading = self._resources.ledger_clock()
                break
            except Exception as exc:
                if getattr(exc, "code", None) != "PAPER_TRUSTED_CLOCK_REALIGNING" or _attempt == 2:
                    raise
                time.sleep(0.3)
        if type(reading) is not ClockReading or self._resources.trusted_clock_ready is not True:
            _fail("PERSONAL_NEWS_CLOCK_INVALID", "personal_news", "original resource clock required")
        self._check_scope(instrument_id, reading.upper.isoformat(), self.permitted_uses)
        if type(requested_window) is not tuple or len(requested_window) != 2:
            _fail("PERSONAL_NEWS_PREPARATION_INVALID", "personal_news", "original requested window required")
        start, end = (_aware_instant(value, "personal_news.window") for value in requested_window)
        with self._service._scope(executing=False):
            self.assert_current()
            original = self._service.read_notices({"receipt_ref": notice_receipt_ref})
            query = original["query"]
            observed = _aware_instant(original["observed_at"], "personal_news.observed_at")
            if (query["instrument_id"] != instrument_id
                    or start != _aware_instant(query["start_at"], "personal_news.window")
                    or end != _aware_instant(query["end_at"], "personal_news.window")
                    or end - start != timedelta(days=30)
                    or not end <= observed <= reading.upper
                    or (reading.upper - end).total_seconds() > 86400):
                _fail("PERSONAL_NEWS_PREPARATION_INVALID", "personal_news", "original scope, window or freshness differs")
            self._service.read_document_observations_for_notice(
                notice_receipt_ref, reading.upper.isoformat(), document_receipt_refs=document_receipt_refs,
            )
            self.assert_current()
            self._prepared_observation = (instrument_id, notice_receipt_ref, document_receipt_refs, requested_window)
        return {
            "schema_id": "AQN-CNINFO-PERSONAL-PREPARATION/1", "instrument_id": instrument_id,
            "notice_receipt_ref": notice_receipt_ref, "document_receipt_refs": list(document_receipt_refs),
            "requested_window": list(requested_window), "account_id": self.account_id,
            "configuration_digest": self.configuration_digest, "source_generation": self.source_generation,
            "source_revision": self.source_revision,
        }

    def _current_observation(self, instrument_id, cutoff):
        from aq_next.data.cninfo_public_documents import assess_personal_request_observation

        prepared = self._prepared_observation
        with self._service._scope(executing=False):
            self.assert_current()
            explicit = prepared is not None and prepared[0] == instrument_id
            if explicit:
                original = self._service.read_notices({"receipt_ref": prepared[1]})
                future = _aware_instant(original["observed_at"], "personal_news.observed_at") > _aware_instant(cutoff, "personal_news.cutoff")
                observed = {"observation": None if future else original, "scanned_receipts": 0,
                            "scan_limit_reached": False, "excluded_after_cutoff": int(future),
                            "selection": "EXPLICIT_ORIGINAL_PREPARATION"}
            else:
                observed = self._service.read_observations_before(instrument_id, cutoff)
            original = observed["observation"]
            documents = {"observations": [], "scanned_receipts": 0, "scan_limit_reached": False,
                         "excluded_after_cutoff": 0, "selection": "NOT_AVAILABLE"}
            pages = []
            if original is not None:
                if self._service._document_admission is not None:
                    documents = self._service.read_document_observations_for_notice(
                        original["receipt_ref"], cutoff,
                        document_receipt_refs=prepared[2] if explicit else None,
                    )
                else:
                    documents["selection"] = "NOT_CONFIGURED"
                payload = self._service._archive.read_unqualified_source_attempt(original["receipt_ref"])
                for capture in payload["captures"]:
                    if capture["role"] != "ANNOUNCEMENT_PAGE" or capture["http_status"] != 200 or capture["response_ref"] is None:
                        continue
                    raw = self._service._archive.read_artifact(capture["response_ref"], capture["response_sha256"])
                    try:
                        total, total_pages, has_more, rows = CNInfoPublicObservationAcquirer._decode_page(raw)
                    except ValueError:
                        continue
                    pages.append({"page_number": capture["page_number"], "reported_total": total,
                                  "total_pages": total_pages, "has_more": has_more,
                                  "document_ids": [CNInfoPublicObservationAcquirer._record_id(row) for row in rows]})
            facts = assess_personal_request_observation(
                original, documents, instrument_id=instrument_id, knowledge_cutoff=cutoff,
                page_facts=tuple(pages), metadata_scan_limited=observed["scan_limit_reached"],
            )
            self.assert_current()
            if self._prepared_observation is not prepared:
                _fail("PERSONAL_NEWS_PREPARATION_CHANGED", "personal_news", "current preparation changed during read")
        value = self._envelope(instrument_id, cutoff, observed)
        body_status = "NOT_FETCHED"
        if facts["status"] == "EMPTY_OBSERVATION":
            body_status = "EMPTY_OBSERVATION"
        elif facts["usable_document_ids"]:
            body_status = "OBSERVED_TEXT" if not facts["missing_document_ids"] else "PARTIAL_TEXT_OBSERVATION"
        elif documents["observations"]:
            body_status = "TEXT_UNAVAILABLE"
        value.update(schema_id="AQN-CNINFO-PERSONAL-OBSERVATION/2", body_status=body_status,
                     document_observations=documents, request_observation=facts)
        return value

    @staticmethod
    def resolution_error_code(value):
        if value["observation"] is None:
            return "PERSONAL_NEWS_OBSERVATION_MISSING"
        if value["schema_id"] == "AQN-CNINFO-PERSONAL-OBSERVATION/1":
            return "PERSONAL_NEWS_METADATA_ONLY"
        if value["request_observation"]["task_sufficiency"] == "SUFFICIENT":
            return "PERSONAL_NEWS_REQUEST_OBSERVED"
        return "PERSONAL_NEWS_METADATA_ONLY" if value["body_status"] == "NOT_FETCHED" else "PERSONAL_NEWS_REQUEST_INCOMPLETE"

    def resolve(self, instrument_id, cutoff, *, source_clock, required_uses):
        from aq_next.data.equity_disclosures import DisclosureCoverageResolution, DISCLOSURE_RESOLUTION_SCHEMA
        from aq_next.persistence.ledger import ClockReading

        self._check_scope(instrument_id, cutoff, required_uses)
        if (source_clock is not self._resources.ledger_clock
                or self._resources.trusted_clock_ready is not True):
            _fail("PERSONAL_NEWS_CLOCK_INVALID", "personal_news", "original resource clock required")
        reading = source_clock()
        if type(reading) is not ClockReading or _aware_instant(cutoff, "personal_news.cutoff") > reading.lower:
            _fail("PERSONAL_NEWS_CUTOFF_INVALID", "personal_news", "snapshot cutoff is not currently visible")
        value = self._current_observation(instrument_id, cutoff)
        self.validate(value, instrument_id=instrument_id, knowledge_cutoff=cutoff, required_uses=required_uses)
        return DisclosureCoverageResolution(
            schema_id=DISCLOSURE_RESOLUTION_SCHEMA, status="COVERAGE_GAP",
            instrument_id=instrument_id, knowledge_cutoff=cutoff,
            provider_contract_id=self.provider_contract_id, coverage=None,
            error_code=self.resolution_error_code(value),
            limitations=(
                "Personal local request observations only; request sufficiency does not guarantee supplier-wide coverage or full PDF semantics.",
                "Third-party rights, revision history and the local observation clock remain unverified; empty observation is not NO_EVENT or execution authority.",
            ),
            personal_observation_json=json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False),
        )

    def validate(self, value, *, instrument_id, knowledge_cutoff, required_uses):
        self._check_scope(instrument_id, knowledge_cutoff, required_uses)
        if type(value) is not dict:
            _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "original metadata envelope required")
        if value.get("schema_id") == "AQN-CNINFO-PERSONAL-OBSERVATION/2":
            expected = self._current_observation(instrument_id, knowledge_cutoff)
            if value != expected:
                _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "original prepared refs, document facts or scope differ")
            self.assert_current()
            return value
        observed = {key: value.get(key) for key in (
            "observation", "scanned_receipts", "scan_limit_reached", "excluded_after_cutoff", "selection",
        )}
        if (type(observed["scanned_receipts"]) is not int or not 0 <= observed["scanned_receipts"] <= 128
                or type(observed["scan_limit_reached"]) is not bool
                or type(observed["excluded_after_cutoff"]) is not int
                or not 0 <= observed["excluded_after_cutoff"] <= observed["scanned_receipts"]
                or observed["selection"] != "LATEST_OBSERVED_WITHIN_BOUNDED_SCAN"):
            _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "bounded scan identity invalid")
        observation = observed["observation"]
        if observation is not None:
            if type(observation) is not dict:
                _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "original observation required")
            original = self._service.read_notices({"receipt_ref": observation.get("receipt_ref")})
            if (original != observation or original["query"]["instrument_id"] != instrument_id
                    or _aware_instant(original["observed_at"], "personal_news.observed_at")
                        > _aware_instant(knowledge_cutoff, "personal_news.cutoff")):
                _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "original bytes, scope or visible time differ")
        if value != self._envelope(instrument_id, knowledge_cutoff, observed):
            _fail("PERSONAL_NEWS_OBSERVATION_INVALID", "personal_news", "foreign account or changed observation envelope")
        self.assert_current()
        return value


@dataclass(frozen=True)
class CNInfoPage:
    """One normalized page plus its already-persisted source receipt reference.

    ``records`` must contain complete ``equity_disclosures`` record mappings,
    including notice/revision identity, the original artifact reference and
    hash, and extracted-text hash/contract. The registry remains the authority
    for their exact schema and proof.
    """

    page_number: int
    page_count: int
    records: tuple[Mapping[str, Any], ...]
    reported_total: int
    cursor_in: str | None
    cursor_out: str
    stable_view_ref: str
    source_as_of: str
    terminal: bool
    receipt_ref: str
    # Exact source request-parameter and response-body bytes. These are
    # optional for the legacy injected adapter seam; a durable archive-enabled
    # registration requires both fields for every page.
    raw_request_bytes: bytes | None = None
    raw_response_bytes: bytes | None = None


@dataclass(frozen=True)
class CNInfoTransportBatch:
    """Complete page set and receipt references from an injected transport.

    Reference values are never minted by this adapter. They must resolve via
    the original registered source reader and be bound to the query digest.
    """

    pages: tuple[CNInfoPage, ...]
    issuer_mapping_receipt_ref: str
    rights_receipt_ref: str
    revision_ledger_ref: str | None = None
    revision_ledger_receipt_ref: str | None = None
    # ``raw_query_bytes`` and each page's raw bytes contain request parameters
    # and response bodies only; transports must never include auth headers,
    # cookies, tokens, or credentials in the archive input.
    raw_query_bytes: bytes | None = None
    document_artifacts: tuple[tuple[str, bytes], ...] = ()


class CNInfoDisclosureTransport(Protocol):
    """Injected transport boundary for qualified adapter envelopes.

    The unqualified public observer below is intentionally not an implementation
    of this protocol and cannot issue a ProviderDisclosureBatch.
    """

    def fetch_pages(self, request: DisclosureCoverageRequest) -> CNInfoTransportBatch:
        """Fetch one closed issuer/window view and durably record its receipts."""
        ...


class CNInfoDisclosureAdapter:
    """Validate bounded normalized page closure and emit the existing batch.

    The constructor has no default transport. An approved resource owner must
    inject its trusted transport; this class makes no network calls itself.
    """

    def __init__(
        self,
        transport: CNInfoDisclosureTransport | None = None,
        *,
        source_archive: SnapshotDisclosureEvidenceArchive | None = None,
    ):
        self._transport = transport
        if source_archive is not None and type(source_archive) is not SnapshotDisclosureEvidenceArchive:
            _fail("DISCLOSURE_ARCHIVE_INVALID", "adapter.source_archive", "source archive must use the exact SnapshotStore-backed owner")
        self._source_archive = source_archive

    def fetch_disclosures(self, request: DisclosureCoverageRequest) -> ProviderDisclosureBatch:
        if type(self) is not CNInfoDisclosureAdapter:
            _fail("DISCLOSURE_ADAPTER_UNREGISTERED", "adapter", "adapter subclasses are not accepted")
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "request", "request must use the exact immutable request type")
        if request.instrument_id.startswith("CN.BJ."):
            _fail("CNINFO_SCOPE_UNSUPPORTED", "request.instrument_id", "the registered CNINFO contract does not establish Beijing issuer coverage")
        if self._transport is None:
            _fail("CNINFO_TRANSPORT_NOT_CONFIGURED", "adapter.transport", "no approved source transport was injected")
        fetch_pages = getattr(self._transport, "fetch_pages", None)
        if not callable(fetch_pages):
            _fail("CNINFO_TRANSPORT_INVALID", "adapter.transport", "transport must provide fetch_pages")
        try:
            supplied = fetch_pages(request)
        except DisclosureCoverageError:
            raise
        except Exception as exc:
            failure_capture_ref = None
            if self._source_archive is not None:
                try:
                    failure_receipt, _ = self._source_archive.record_source_capture(
                        request,
                        raw_query_bytes=None,
                        pages=(),
                        records=(),
                        document_artifacts={},
                        capture_status="NETWORK_FAILURE",
                        failure_code="CNINFO_TRANSPORT_FAILED",
                    )
                    failure_capture_ref = failure_receipt.reference
                except Exception:
                    # The acquisition error remains primary; failure-receipt
                    # persistence cannot turn a failed fetch into a success.
                    pass
            raise DisclosureCoverageError(
                "CNINFO_TRANSPORT_FAILED",
                "adapter.transport",
                "injected source transport failed",
                source_capture_ref=failure_capture_ref,
            ) from exc
        if type(supplied) is not CNInfoTransportBatch:
            _fail("CNINFO_TRANSPORT_RESPONSE_INVALID", "adapter.response", "expected the exact transport batch type")

        pages = supplied.pages
        if type(pages) is not tuple or not pages:
            _fail("QUERY_NOT_CLOSED", "adapter.pages", "a non-empty immutable page sequence is required")
        if len(pages) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "adapter.pages", "page count exceeds the non-truncating bound")
        record_count = 0
        for index, page in enumerate(pages):
            if type(page) is not CNInfoPage:
                _fail("CNINFO_PAGE_INVALID", f"adapter.pages[{index}]", "pages must use the exact immutable page type")
            if type(page.records) is not tuple:
                _fail("CNINFO_PAGE_INVALID", f"adapter.pages[{index}].records", "page records must be an immutable tuple")
            record_count += len(page.records)
            if record_count > MAX_RECORDS_PER_COVERAGE:
                _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "adapter.records", "record count exceeds the non-truncating bound")
        if (supplied.revision_ledger_ref is None) != (supplied.revision_ledger_receipt_ref is None):
            _fail("REVISION_LEDGER_INVALID", "adapter.revision_ledger", "ledger artifact and receipt references must be supplied together")

        issuer_ref = _reference(supplied.issuer_mapping_receipt_ref, "adapter.issuer_mapping_receipt_ref")
        rights_ref = _reference(supplied.rights_receipt_ref, "adapter.rights_receipt_ref")
        revision_ref = supplied.revision_ledger_ref
        revision_receipt_ref = supplied.revision_ledger_receipt_ref
        if revision_ref is not None:
            revision_ref = _reference(revision_ref, "adapter.revision_ledger_ref")
            revision_receipt_ref = _reference(revision_receipt_ref, "adapter.revision_ledger_receipt_ref")

        if type(pages[0]) is not CNInfoPage:
            _fail("CNINFO_PAGE_INVALID", "adapter.pages[0]", "pages must use the exact immutable page type")
        source_as_of = pages[0].source_as_of
        source_as_of_dt = _aware_instant(source_as_of, "adapter.pages[0].source_as_of")
        cutoff_dt = _aware_instant(request.knowledge_cutoff, "request.knowledge_cutoff")
        if source_as_of_dt > cutoff_dt and revision_ref is None:
            _fail(
                "REVISION_HISTORY_REQUIRED",
                "adapter.revision_ledger",
                "a source view later than the requested cutoff needs publisher revision evidence",
            )

        total: int | None = None
        expected_cursor: str | None = None
        stable_view_ref: str | None = None
        seen_cursor_out: set[str] = set()
        seen_receipts: set[str] = set()
        record_ids: list[str] = []
        records: list[dict[str, Any]] = []
        encoded_total = 2  # canonical JSON array brackets for normalized records
        for index, page in enumerate(pages, start=1):
            location = f"adapter.pages[{index - 1}]"
            if type(page) is not CNInfoPage:
                _fail("CNINFO_PAGE_INVALID", location, "pages must use the exact immutable page type")
            if type(page.page_number) is not int or type(page.page_count) is not int:
                _fail("CNINFO_PAGE_INVALID", location, "page numbering must use strict integers")
            if page.page_number != index or page.page_count != len(pages):
                _fail("QUERY_PAGE_SEQUENCE_INVALID", location, "page numbering must be contiguous and closed")
            if type(page.terminal) is not bool or page.terminal != (index == len(pages)):
                _fail("QUERY_NOT_CLOSED", f"{location}.terminal", "only the final supplied page may be terminal")
            if type(page.records) is not tuple:
                _fail("CNINFO_PAGE_INVALID", f"{location}.records", "page records must be an immutable tuple")
            if type(page.reported_total) is not int or page.reported_total < 0 or page.reported_total > MAX_RECORDS_PER_COVERAGE:
                _fail("QUERY_TOTAL_INVALID", f"{location}.reported_total", "reported total is outside the bounded strict-integer range")
            if total is None:
                total = page.reported_total
            elif page.reported_total != total:
                _fail("QUERY_TOTAL_MISMATCH", "adapter.reported_total", "reported total changed between pages")
            receipt_ref = _reference(page.receipt_ref, f"{location}.receipt_ref")
            if receipt_ref in seen_receipts:
                _fail("QUERY_PAGE_DUPLICATE", f"{location}.receipt_ref", "page receipt references must be unique")
            seen_receipts.add(receipt_ref)
            if expected_cursor is None:
                if page.cursor_in is not None:
                    _fail("QUERY_CURSOR_MISMATCH", f"{location}.cursor_in", "first page must not claim a predecessor cursor")
            elif type(page.cursor_in) is not str or page.cursor_in != expected_cursor:
                _fail("QUERY_CURSOR_MISMATCH", f"{location}.cursor_in", "page cursor chain is broken")
            cursor_out = _reference(page.cursor_out, f"{location}.cursor_out")
            if cursor_out in seen_cursor_out or cursor_out == page.cursor_in:
                _fail("QUERY_CURSOR_CYCLE", f"{location}.cursor_out", "page cursor must advance without repeating")
            seen_cursor_out.add(cursor_out)
            expected_cursor = cursor_out

            view_ref = _reference(page.stable_view_ref, f"{location}.stable_view_ref")
            if stable_view_ref is None:
                stable_view_ref = view_ref
            elif view_ref != stable_view_ref:
                _fail("QUERY_VIEW_UNSTABLE", f"{location}.stable_view_ref", "all pages must share one stable source view")
            page_as_of_dt = _aware_instant(page.source_as_of, f"{location}.source_as_of")
            if page_as_of_dt != source_as_of_dt:
                _fail("QUERY_VIEW_UNSTABLE", f"{location}.source_as_of", "all pages must share one source timestamp")

            if not page.records and index < len(pages):
                _fail("CNINFO_PAGE_NO_PROGRESS", location, "a nonterminal page cannot be empty")
            for row_index, raw_row in enumerate(page.records):
                row_location = f"{location}.records[{row_index}]"
                if type(raw_row) is not dict:
                    _fail("CNINFO_RECORD_INVALID", row_location, "source records must be plain JSON objects")
                if len(raw_row) > len(_REQUIRED_RECORD_FIELDS):
                    _fail("CNINFO_RECORD_FIELDS_INVALID", row_location, "source record exceeds the exact contract field count")
                if any(type(key) is not str for key in raw_row):
                    _fail("CNINFO_RECORD_INVALID", row_location, "source record keys must be strings")
                missing = _REQUIRED_RECORD_FIELDS - set(raw_row)
                if missing:
                    _fail("CNINFO_RECORD_FIELDS_MISSING", row_location, f"notice/as-of fields are missing: {sorted(missing)}")
                extra = set(raw_row) - _REQUIRED_RECORD_FIELDS
                if extra:
                    _fail("CNINFO_RECORD_FIELDS_INVALID", row_location, f"unexpected fields are present: {sorted(extra)}")
                for field in (
                    "document_id", "revision_id", "issuer_ref", "instrument_id", "document_type",
                    "title", "source_url", "published_at", "available_at", "time_precision",
                    "content_ref", "content_sha256", "body_text", "body_text_sha256", "extractor_contract_id",
                ):
                    if type(raw_row[field]) is not str:
                        _fail("CNINFO_RECORD_INVALID", f"{row_location}.{field}", "record field must be text")
                for field in ("upstream_updated_at", "supersedes_revision_id", "withdrawn_at"):
                    if raw_row[field] is not None and type(raw_row[field]) is not str:
                        _fail("CNINFO_RECORD_INVALID", f"{row_location}.{field}", "optional source field must be text or null")
                separator_bytes = 1 if records else 0
                row_size_limit = MAX_COVERAGE_JSON_BYTES - encoded_total - separator_bytes
                try:
                    row_size = _bounded_json_size(raw_row, row_size_limit, row_location)
                except DisclosureCoverageError as exc:
                    if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED":
                        raise
                    raise DisclosureCoverageError("CNINFO_RECORD_INVALID", row_location, "source record is not bounded canonical JSON") from exc
                encoded_total += row_size + separator_bytes
                if (
                    raw_row["instrument_id"] != request.instrument_id
                    or raw_row["issuer_ref"] != request.issuer_ref
                    or raw_row["document_type"] not in request.document_types
                ):
                    _fail("DISCLOSURE_SCOPE_MISMATCH", row_location, "record differs from the requested security, issuer, or document types")
                if type(raw_row["document_id"]) is not str or not raw_row["document_id"]:
                    _fail("CNINFO_RECORD_IDENTITY_INVALID", f"{row_location}.document_id", "document identity must be non-empty")
                if type(raw_row["revision_id"]) is not str or not raw_row["revision_id"]:
                    _fail("CNINFO_RECORD_IDENTITY_INVALID", f"{row_location}.revision_id", "revision identity must be non-empty")
                for field in ("title", "source_url", "extractor_contract_id"):
                    if type(raw_row[field]) is not str or not raw_row[field]:
                        _fail("CNINFO_RECORD_IDENTITY_INVALID", f"{row_location}.{field}", "notice metadata must be non-empty text")
                published = _aware_instant(raw_row["published_at"], f"{row_location}.published_at")
                available = _aware_instant(raw_row["available_at"], f"{row_location}.available_at")
                cutoff = _aware_instant(request.knowledge_cutoff, "request.knowledge_cutoff")
                start = _aware_instant(request.start_at, "request.start_at")
                end = _aware_instant(request.end_at, "request.end_at")
                if published > available or available > cutoff or published < start or published >= end:
                    _fail("DISCLOSURE_TIME_INVALID", row_location, "publication/availability time is outside the closed as-of query")
                if type(raw_row["time_precision"]) is not str or raw_row["time_precision"] not in {"EXACT", "DATE"}:
                    _fail("TIME_PRECISION_INVALID", f"{row_location}.time_precision", "expected EXACT or DATE")
                if raw_row["time_precision"] == "DATE":
                    next_day = datetime.combine(published.date() + timedelta(days=1), datetime.min.time(), published.tzinfo)
                    if available < next_day:
                        _fail("DATE_PRECISION_NOT_CONSERVATIVE", f"{row_location}.available_at", "DATE-only publication is unavailable until the next local-date boundary")
                if raw_row["upstream_updated_at"] is not None:
                    upstream = _aware_instant(raw_row["upstream_updated_at"], f"{row_location}.upstream_updated_at")
                    if upstream > cutoff:
                        _fail("FUTURE_REVISION_LEAK", f"{row_location}.upstream_updated_at", "future update time cannot enter an as-of result")
                if raw_row["withdrawn_at"] is not None:
                    withdrawn = _aware_instant(raw_row["withdrawn_at"], f"{row_location}.withdrawn_at")
                    if withdrawn < available or withdrawn > cutoff:
                        _fail("FUTURE_REVISION_LEAK", f"{row_location}.withdrawn_at", "withdrawal must be at or before the requested cutoff and not precede availability")
                if raw_row["supersedes_revision_id"] is not None and (
                    type(raw_row["supersedes_revision_id"]) is not str
                    or not raw_row["supersedes_revision_id"]
                ):
                    _fail("CNINFO_REVISION_LINK_INVALID", f"{row_location}.supersedes_revision_id", "revision link must be null or non-empty text")
                try:
                    split_url = urlsplit(raw_row["source_url"])
                except ValueError:
                    _fail("CNINFO_RECORD_URL_INVALID", f"{row_location}.source_url", "source notice URL is malformed")
                if (
                    split_url.scheme != "https" or not split_url.hostname
                    or split_url.username or split_url.password or split_url.query or split_url.fragment
                ):
                    _fail("CNINFO_RECORD_URL_INVALID", f"{row_location}.source_url", "source URL must be HTTPS provenance without credentials, query, or fragment")
                for field in ("content_sha256", "body_text_sha256"):
                    if type(raw_row[field]) is not str or _SHA256_RE.fullmatch(raw_row[field]) is None:
                        _fail("CNINFO_RECORD_HASH_INVALID", f"{row_location}.{field}", "notice and extracted-text hashes must be lowercase SHA-256")
                content_ref = _reference(raw_row["content_ref"], f"{row_location}.content_ref")
                content_match = _CONTENT_REF_RE.fullmatch(content_ref)
                publisher_match = _PUBLISHER_REF_RE.fullmatch(content_ref)
                if content_match is None and publisher_match is None:
                    _fail("CNINFO_RECORD_ARTIFACT_INVALID", f"{row_location}.content_ref", "raw document must use a content or publisher-version reference")
                if content_match is not None and content_match.group(1) != raw_row["content_sha256"]:
                    _fail("CNINFO_RECORD_HASH_INVALID", f"{row_location}.content_ref", "content reference does not bind the declared raw-document hash")
                try:
                    _utf8_size_bounded(raw_row["body_text"], MAX_DISCLOSURE_BODY_TEXT_BYTES, f"{row_location}.body_text")
                except DisclosureCoverageError as exc:
                    if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED":
                        _fail("DISCLOSURE_BODY_LIMIT_EXCEEDED", f"{row_location}.body_text", "extracted text exceeds the non-truncating bound")
                    _fail("CNINFO_RECORD_TEXT_INVALID", f"{row_location}.body_text", "extracted text contains invalid Unicode")
                body_bytes = raw_row["body_text"].encode("utf-8")
                if hashlib.sha256(body_bytes).hexdigest() != raw_row["body_text_sha256"]:
                    _fail("CNINFO_RECORD_HASH_INVALID", f"{row_location}.body_text_sha256", "extracted text hash does not match the supplied text")
                try:
                    encoded = json.dumps(
                        raw_row, ensure_ascii=False, sort_keys=True,
                        separators=(",", ":"), allow_nan=False,
                    ).encode("utf-8")
                except (TypeError, ValueError, UnicodeEncodeError, RecursionError):
                    _fail("CNINFO_RECORD_INVALID", row_location, "source record is not bounded canonical JSON")
                try:
                    row = json.loads(encoded.decode("utf-8"))
                except (ValueError, RecursionError):
                    _fail("CNINFO_RECORD_INVALID", row_location, "source record is not valid JSON")
                records.append(row)
                record_ids.append(row["document_id"])
                if len(records) > MAX_RECORDS_PER_COVERAGE:
                    _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "adapter.records", "record count exceeds the non-truncating bound")

        if record_ids != sorted(record_ids) or len(set(record_ids)) != len(record_ids):
            _fail("DISCLOSURE_RECORD_ORDER_INVALID", "adapter.records", "records must be unique and sorted by document_id")
        if total != len(records):
            _fail("QUERY_TOTAL_MISMATCH", "adapter.reported_total", "reported total differs from returned unique documents")
        if total == 0 and (len(pages) != 1 or not pages[0].terminal):
            _fail("QUERY_NOT_CLOSED", "adapter.pages", "an empty result requires one explicit terminal page")

        source_capture_ref = None
        if self._source_archive is not None:
            if type(supplied.raw_query_bytes) is not bytes:
                _fail("CNINFO_SOURCE_BYTES_MISSING", "adapter.raw_query_bytes", "durable capture requires exact raw query parameter bytes")
            if type(supplied.document_artifacts) is not tuple:
                _fail("CNINFO_SOURCE_BYTES_MISSING", "adapter.document_artifacts", "durable capture requires an immutable document-byte sequence")
            artifact_bytes: dict[str, bytes] = {}
            for index, item in enumerate(supplied.document_artifacts):
                if type(item) is not tuple or len(item) != 2 or type(item[0]) is not str or type(item[1]) is not bytes:
                    _fail("CNINFO_SOURCE_BYTES_MISSING", f"adapter.document_artifacts[{index}]", "document artifacts require exact ID/byte pairs")
                if item[0] in artifact_bytes:
                    _fail("CNINFO_SOURCE_BYTES_INVALID", f"adapter.document_artifacts[{index}]", "duplicate document artifact ID")
                artifact_bytes[item[0]] = item[1]

            captured_pages: list[dict[str, Any]] = []
            for index, page in enumerate(pages):
                if type(page.raw_request_bytes) is not bytes or type(page.raw_response_bytes) is not bytes:
                    _fail("CNINFO_SOURCE_BYTES_MISSING", f"adapter.pages[{index}]", "durable capture requires exact per-page request and response bytes")
                captured_pages.append({
                    "page_number": page.page_number,
                    "page_receipt_ref": page.receipt_ref,
                    "request_bytes": page.raw_request_bytes,
                    "response_bytes": page.raw_response_bytes,
                    "cursor_in": page.cursor_in,
                    "cursor_out": page.cursor_out,
                    "stable_view_ref": page.stable_view_ref,
                    "source_as_of": page.source_as_of,
                    "record_ids": [row["document_id"] for row in page.records if type(row) is dict and type(row.get("document_id")) is str],
                })
            capture_status = "EMPTY_RESULT" if not records else "RESPONSE_RECEIVED"
            capture_receipt, artifact_refs = self._source_archive.record_source_capture(
                request,
                raw_query_bytes=supplied.raw_query_bytes,
                pages=captured_pages,
                records=records,
                document_artifacts=artifact_bytes,
                capture_status=capture_status,
            )
            for row in records:
                if artifact_refs.get(row["document_id"]) != row["content_ref"]:
                    _fail("CNINFO_RECORD_ARTIFACT_INVALID", f"records[{row['document_id']}].content_ref", "record must already reference the archive's exact original document bytes")
            source_capture_ref = capture_receipt.reference

        result = ProviderDisclosureBatch(
            source_as_of=source_as_of,
            records=tuple(records),
            page_receipt_refs=tuple(page.receipt_ref for page in pages),
            issuer_mapping_receipt_ref=issuer_ref,
            rights_receipt_ref=rights_ref,
            revision_ledger_ref=revision_ref,
            revision_ledger_receipt_ref=revision_receipt_ref,
            source_capture_ref=source_capture_ref,
        )
        _bounded_json_size(
            {
                "source_as_of": result.source_as_of,
                "records": result.records,
                "page_receipt_refs": result.page_receipt_refs,
                "issuer_mapping_receipt_ref": result.issuer_mapping_receipt_ref,
                "rights_receipt_ref": result.rights_receipt_ref,
                "revision_ledger_ref": result.revision_ledger_ref,
                "revision_ledger_receipt_ref": result.revision_ledger_receipt_ref,
            },
            MAX_COVERAGE_JSON_BYTES,
            "adapter.response",
        )
        return result


@dataclass(frozen=True)
class CNInfoDisclosureRegistration:
    """Host-provided dependencies; a saved selection cannot supply these."""

    provider_contract_id: str
    transport: CNInfoDisclosureTransport
    resolve_request: Callable[[str, str], DisclosureCoverageRequest | None]
    extract_text: Callable[[bytes], str]
    extractor_contract_id: str
    verify_trusted_clock: Callable[[Any], bool]
    preflight_data_usage: Callable[[DisclosureCoverageRequest], Mapping[str, Any]]
    data_usage_capability_factory: Callable[..., Any]


@dataclass(frozen=True)
class CNInfoDisclosureHost:
    """One profile archive, separate public observation and qualified owners."""

    registry: EquityDisclosureProviderRegistry
    readiness: Mapping[str, Any]
    public_notices: CNInfoPublicNoticeService


def create_configured_cninfo_disclosure_host(
    *, settings: object, profile_lease: object, snapshot_store: object,
    registrations: Mapping[str, CNInfoDisclosureRegistration] | None = None,
    document_admission: Callable[[], Mapping[str, Any]] | None = None,
) -> CNInfoDisclosureHost:
    """Assemble formal registration and public query, without network I/O.

    The public path remains usable when formal NEWS is disabled or unknown.
    It is never inserted into the qualified registry or advertised as READY.
    """
    public_notices = CNInfoPublicNoticeService(
        profile_lease=profile_lease, snapshot_store=snapshot_store,
        document_admission=document_admission,
    )
    registry, readiness = create_configured_cninfo_disclosure_registry(
        settings=settings, profile_lease=profile_lease, snapshot_store=snapshot_store,
        registrations=registrations,
    )
    return CNInfoDisclosureHost(registry, readiness, public_notices)


def create_configured_cninfo_disclosure_registry(
    *, settings: object, profile_lease: object, snapshot_store: object,
    registrations: Mapping[str, CNInfoDisclosureRegistration] | None = None,
) -> tuple[EquityDisclosureProviderRegistry, dict[str, Any]]:
    """Select a trusted host registration using the original saved settings.

    Never imports user modules or performs network I/O. An unavailable source
    returns the original empty registry so v2 can describe every symbol's gap.
    """
    from aq_next.data.source_settings import DataSourceSettings
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.profile_lease import ProfileLease

    if (type(settings) is not DataSourceSettings or type(profile_lease) is not ProfileLease
            or getattr(settings, "_profile_lease", None) is not profile_lease
            or type(snapshot_store) is not SnapshotStore
            or getattr(snapshot_store, "_profile_lease", None) is not profile_lease):
        _fail("DISCLOSURE_PROFILE_LEASE_INVALID", "factory", "original settings and SnapshotStore owners must share the exact lease")
    profile_lease.assert_owner()
    registry = EquityDisclosureProviderRegistry(
        (), profile_lease=profile_lease,
    )
    selection = settings.disclosure_binding()
    errors: list[str] = []
    registration_id = selection["registration_id"]
    if not selection["enabled"]:
        errors.append("CNINFO_SOURCE_DISABLED")
    elif not registration_id:
        errors.append("CNINFO_REGISTRATION_NOT_SELECTED")
    elif registrations is None or registration_id not in registrations:
        errors.append("CNINFO_PRODUCTION_REGISTRATION_NOT_CONFIGURED")
    else:
        registered = registrations[registration_id]
        if type(registered) is not CNInfoDisclosureRegistration:
            errors.append("CNINFO_PRODUCTION_REGISTRATION_INVALID")
        else:
            try:
                registry = create_profile_bound_cninfo_disclosure_registry(
                    profile_lease=profile_lease, snapshot_store=snapshot_store,
                    provider_contract_id=registered.provider_contract_id,
                    transport=registered.transport, resolve_request=registered.resolve_request,
                    extract_text=registered.extract_text,
                    extractor_contract_id=registered.extractor_contract_id,
                    verify_trusted_clock=registered.verify_trusted_clock,
                    preflight_data_usage=registered.preflight_data_usage,
                    data_usage_capability_factory=registered.data_usage_capability_factory,
                )
            except DisclosureCoverageError as exc:
                errors.append(exc.code)
    readiness = registry.configuration_readiness()
    return registry, {
        **readiness,
        "state": "NOT_READY" if errors else readiness["state"],
        "provider_id": "CNINFO", "enabled": selection["enabled"],
        "registration_id": registration_id,
        "blockers": list(dict.fromkeys((*errors, *readiness["blockers"]))),
    }


def create_profile_bound_cninfo_disclosure_registry(
    *,
    profile_lease: object,
    snapshot_store: object,
    provider_contract_id: str,
    transport: CNInfoDisclosureTransport,
    resolve_request: Callable[[str, str], DisclosureCoverageRequest | None],
    extract_text: Callable[[bytes], str],
    extractor_contract_id: str,
    verify_trusted_clock: Callable[[Any], bool],
    preflight_data_usage: Callable[[DisclosureCoverageRequest], Mapping[str, Any]],
    data_usage_capability_factory: Callable[..., Any],
) -> EquityDisclosureProviderRegistry:
    """Build the production CNINFO registry over the original profile owners.

    The transport must already be configured to return source-issued page,
    issuer, rights, and revision evidence. This factory binds those exact
    receipts and original document bytes to the same ProfileLease and
    SnapshotStore, then requires the existing DATA grant before provider I/O.
    It never creates source rights or a ``NO_EVENT`` result.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.profile_lease import ProfileLease

    if type(profile_lease) is not ProfileLease:
        _fail("DISCLOSURE_PROFILE_LEASE_INVALID", "factory.profile_lease", "exact profile lease required")
    if type(snapshot_store) is not SnapshotStore:
        _fail("DISCLOSURE_ARCHIVE_STORE_INVALID", "factory.snapshot_store", "exact original SnapshotStore required")
    try:
        profile_lease.assert_owner()
        if getattr(snapshot_store, "_profile_lease", None) is not profile_lease:
            raise ValueError("store lease differs")
        if snapshot_store.import_dir.resolve(strict=True) != profile_lease.profile_root.resolve(strict=True) / "imports":
            raise ValueError("store path differs")
    except Exception as exc:
        raise DisclosureCoverageError("DISCLOSURE_PROFILE_LEASE_INVALID", "factory.snapshot_store", "SnapshotStore must be bound to the same current profile lease") from exc
    if type(provider_contract_id) is not str or not provider_contract_id.strip() or len(provider_contract_id) > 160:
        _fail("DISCLOSURE_PROVIDER_CONTRACT_INVALID", "factory.provider_contract_id", "explicit source contract identity required")
    if not callable(getattr(transport, "fetch_pages", None)):
        _fail("CNINFO_TRANSPORT_NOT_CONFIGURED", "factory.transport", "approved configured source transport is required")
    if any(not callable(value) for value in (
        resolve_request, extract_text, verify_trusted_clock,
        preflight_data_usage, data_usage_capability_factory,
    )):
        _fail("CNINFO_PRODUCTION_BINDING_INCOMPLETE", "factory", "source resolver, extractor, trusted clock, rights preflight, and DATA factory are required")

    archive = SnapshotDisclosureEvidenceArchive(
        snapshot_store, provider_contract_id=provider_contract_id,
    )
    adapter = CNInfoDisclosureAdapter(transport, source_archive=archive)
    contract = DisclosureProviderContract(
        provider_contract_id=provider_contract_id,
        adapter_type=CNInfoDisclosureAdapter,
        adapter=adapter,
        read_evidence=archive.read_evidence,
        read_artifact=archive.read_artifact,
        extract_text=extract_text,
        extractor_contract_id=extractor_contract_id,
        verify_trusted_clock=verify_trusted_clock,
        record_acquisition=archive.record_acquisition,
        resolve_request=resolve_request,
        preflight_data_usage=preflight_data_usage,
    )
    registry = EquityDisclosureProviderRegistry(
        (contract,),
        profile_lease=profile_lease,
        data_usage_capability_factory=data_usage_capability_factory,
        require_data_usage=True,
    )
    readiness = registry.configuration_readiness()
    if readiness["state"] != "READY":
        blockers = ",".join(readiness["blockers"])
        raise DisclosureCoverageError(
            readiness["blockers"][0] if readiness["blockers"] else "CNINFO_PRODUCTION_REGISTRY_NOT_READY",
            "factory.readiness",
            "CNINFO source, rights, and DATA owner readiness is incomplete: " + blockers,
        )
    return registry
