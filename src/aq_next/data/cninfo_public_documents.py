"""Bounded, unqualified CNINFO documents selected from original notice receipts.

No URL, credentials, clock or authorization claim is accepted from a query.
Network and PDF work run in separate killable children; the live profile and
the host's current-policy callback never cross the process boundary.
"""
from __future__ import annotations

import base64
from datetime import date, datetime, timedelta, timezone
import hashlib
from io import BytesIO
import json
import logging
import math
import multiprocessing
import os
from queue import Empty, Queue
import re
from threading import Thread
import time
from typing import Any, Callable
import urllib.error
import urllib.request


DOCUMENT_KIND = "UNQUALIFIED_DOCUMENT_OBSERVATION"
DOCUMENT_SCHEMA = "AQN-CNINFO-UNQUALIFIED-DOCUMENT-OBSERVATION/1"
RESULT_SCHEMA = "AQN-CNINFO-PUBLIC-DOCUMENTS/1"
EXTRACTOR_CONTRACT = "PYPDF-7.1.0-BOUNDED-TEXT/1"
MAX_DOCUMENTS = 4
MAX_DOCUMENT_BYTES = 8 * 1024 * 1024
MAX_TOTAL_BYTES = 16 * 1024 * 1024
MAX_TEXT_BYTES = 1024 * 1024
MAX_PDF_PAGES = 64
MAX_STREAM_BYTES = 16 * 1024 * 1024
MAX_PROCESS_MEMORY = 512 * 1024 * 1024
MAX_METADATA_AGE_SECONDS = 24 * 60 * 60
# Per-request only. The 30s document bound stays, because the caller clamps the
# body stage to 30s and old receipts compare limits exactly. A timeout still
# fails closed as DOWNLOAD_TIMEOUT/NETWORK_FAILURE with no document evidence.
MAX_ELAPSED_SECONDS = 90.0
NETWORK_SECONDS = 20.0
PARSER_SECONDS = 20.0
_MAX_IPC_BYTES = 12 * 1024 * 1024
_HASH = re.compile(r"^[0-9a-f]{64}$")
_RECEIPT = re.compile(r"^disclosure-evidence:sha256:([0-9a-f]{64})$")
_URL = re.compile(r"^https://static\.cninfo\.com\.cn/finalpage/([0-9]{4}-[0-9]{2}-[0-9]{2})/[A-Za-z0-9_-]{1,180}\.[Pp][Dd][Ff]$")
_TEXT_SUCCESS = {"EXTRACTED_TEXT", "PARTIAL_TEXT"}
_TEXT_STATUSES = _TEXT_SUCCESS | {
    "NOT_ATTEMPTED", "NOT_PDF", "ENCRYPTED", "NO_TEXT", "INVALID_PDF",
    "PAGE_LIMIT", "STREAM_LIMIT", "TEXT_LIMIT", "PARSER_TIMEOUT", "PARSER_FAILED",
    "WORKER_LIMIT_UNAVAILABLE",
}
_DOWNLOAD_STATUSES = {
    "RESPONSE_RECEIVED", "NETWORK_FAILURE", "HTTP_ERROR", "REDIRECT_REJECTED",
    "RESPONSE_TOO_LARGE", "INCOMPLETE_RESPONSE", "INVALID_RESPONSE",
    "DOWNLOAD_TIMEOUT", "TOTAL_LIMIT", "NOT_ATTEMPTED", "WORKER_LIMIT_UNAVAILABLE",
}
_LIMITATIONS = [
    "PUBLIC_AVAILABILITY_IS_NOT_SOURCE_AUTHORIZATION", "CURRENT_OBSERVATION_NOT_HISTORICAL_AVAILABILITY",
    "TEXT_EXTRACTION_DOES_NOT_PROVE_FULL_DOCUMENT_CONTENT", "NO_OCR",
    "NO_REVISION_OR_RETRACTION_GUARANTEE", "FIRST_OBSERVED_IN_THIS_RECEIPT",
]
_PAYLOAD_KEYS = {
    "schema_id", "notice_receipt_ref", "notice_payload_sha256", "query_identity",
    "metadata_observed_at", "attempted_at", "completed_at", "requested_document_ids", "documents",
    "policy_mode", "decision_id", "qualification", "coverage_status", "rights_status",
    "revision_status", "retraction_status", "stable_view_status", "clock_basis", "limitations", "limits",
}
_DOCUMENT_KEYS = {
    "document_id", "document_url", "page_number", "row_index", "response_ref", "response_sha256",
    "published_at", "published_date", "source_time_precision", "metadata_observed_at",
    "request_started_at", "request_finished_at", "first_observed_at", "download_status", "http_status",
    "content_type", "raw_ref", "raw_sha256", "raw_size", "text_status", "text_ref", "text_sha256",
    "text_size", "page_count", "pages_without_text", "body_kind", "extractor_contract_id",
}
_ROW_BINDING_KEYS = {
    "document_id", "document_url", "page_number", "row_index", "response_ref", "response_sha256",
    "published_at", "published_date", "source_time_precision",
}


def _fail(code: str, location: str = "cninfo_documents") -> None:
    from aq_next.data.equity_disclosures import DisclosureCoverageError
    raise DisclosureCoverageError(code, location, "public document observation rejected")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _instant(value: Any) -> datetime:
    if type(value) is not str or len(value) > 128:
        _fail("CNINFO_DOCUMENT_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value)
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError()
        return parsed
    except (ValueError, OverflowError):
        _fail("CNINFO_DOCUMENT_TIME_INVALID")


def _limits() -> dict:
    return {
        "documents": MAX_DOCUMENTS, "document_bytes": MAX_DOCUMENT_BYTES, "total_bytes": MAX_TOTAL_BYTES,
        "text_bytes_per_document": MAX_TEXT_BYTES, "pdf_pages": MAX_PDF_PAGES,
        "stream_bytes": MAX_STREAM_BYTES, "process_memory_bytes": MAX_PROCESS_MEMORY,
        "elapsed_seconds": MAX_ELAPSED_SECONDS, "metadata_age_seconds": MAX_METADATA_AGE_SECONDS,
    }


def validate_document_url(value: Any) -> str:
    match = _URL.fullmatch(value) if type(value) is str else None
    if match is None:
        _fail("CNINFO_DOCUMENT_URL_REJECTED")
    try:
        date.fromisoformat(match.group(1))
    except ValueError:
        _fail("CNINFO_DOCUMENT_URL_REJECTED")
    return value


def _ids(values: Any) -> list[str]:
    if type(values) is not list or not 1 <= len(values) <= MAX_DOCUMENTS:
        _fail("CNINFO_DOCUMENT_LIMIT_EXCEEDED")
    try:
        valid = all(type(item) is str and item and len(item.encode("utf-8")) <= 256 for item in values)
    except UnicodeError:
        valid = False
    if not valid:
        _fail("CNINFO_DOCUMENT_ID_INVALID")
    if len(set(values)) != len(values):
        _fail("CNINFO_DOCUMENT_ID_AMBIGUOUS")
    return values


def select_notice_rows(notice: dict, document_ids: list[str]) -> list[dict]:
    selected = []
    for document_id in _ids(document_ids):
        rows = [row for row in notice["records"] if row["document_id"] == document_id]
        if len(rows) != 1:
            _fail("CNINFO_DOCUMENT_ID_AMBIGUOUS" if rows else "CNINFO_DOCUMENT_NOT_IN_RECEIPT")
        row = rows[0]
        if (row["source_security_code"] != notice["query"]["instrument_id"][-6:]
                or not row["source_issuer_id"] or set(row["issues"]) & {
                    "SOURCE_SECURITY_MISMATCH", "SOURCE_ISSUER_MISMATCH", "OUTSIDE_REQUEST_WINDOW",
                    "SOURCE_TIME_AFTER_CUTOFF", "SOURCE_TIME_AFTER_OBSERVATION",
                }):
            _fail("CNINFO_DOCUMENT_METADATA_MISMATCH")
        validate_document_url(row["document_url"])
        selected.append(row)
    return selected


def assess_personal_request_observation(
    notice: dict | None, document_observations: dict, *, instrument_id: str,
    knowledge_cutoff: str, page_facts: tuple[dict, ...], metadata_scan_limited: bool = False,
) -> dict:
    """Classify this request's original observations, never rights or execution.

    The original owner must re-open receipts and raw pages before calling this
    pure helper. A caller-supplied projection is not an admission capability.
    """
    cutoff = _instant(knowledge_cutoff)
    reasons, required, usable, refs = [], [], [], []
    result = {
        "status": "MISSING", "task_sufficiency": "INSUFFICIENT", "reported_total": None,
        "row_count": 0, "unique_document_count": 0, "terminal_observed": False,
        "required_document_ids": required, "usable_document_ids": usable,
        "missing_document_ids": [], "document_receipt_refs": refs, "reason_codes": reasons,
        "scope_start_at": None, "scope_end_at": None,
    }
    if metadata_scan_limited or document_observations["scan_limit_reached"]:
        reasons.append("OBSERVATION_SCAN_LIMIT")
    if notice is None:
        reasons.append("NOTICE_OBSERVATION_MISSING")
        return result
    query, rows = notice["query"], notice["records"]
    result.update(reported_total=notice["reported_total"], row_count=len(rows),
                  scope_start_at=query["start_at"], scope_end_at=query["end_at"])
    start, end, observed = (_instant(query[key]) for key in ("start_at", "end_at", "knowledge_cutoff"))
    captured = _instant(notice["observed_at"])
    if query["instrument_id"] != instrument_id or end - start != timedelta(days=30):
        reasons.append("REQUEST_SCOPE_MISMATCH")
    if not end <= observed <= captured <= cutoff:
        reasons.append("REQUEST_TIME_NOT_VISIBLE")
    if not (0 <= (cutoff - captured).total_seconds() <= MAX_METADATA_AGE_SECONDS
            and 0 <= (cutoff - end).total_seconds() <= MAX_METADATA_AGE_SECONDS):
        reasons.append("REQUEST_OBSERVATION_STALE")
    if notice["attempt_status"] != "RESPONSE_RECEIVED" or notice["page_errors"]:
        reasons.append("METADATA_REQUEST_FAILED")
    if set(notice["anomalies"]) - {"PAGINATION_TOTAL_PAGES_UNAVAILABLE"}:
        reasons.append("METADATA_ANOMALY")
    for row in rows:
        identity = row["document_id"]
        if type(identity) is not str or not identity:
            reasons.append("DOCUMENT_ID_MISSING")
        elif identity not in required:
            required.append(identity)
        if row["missing_fields"] or row["issues"]:
            reasons.append("METADATA_ROW_INCOMPLETE")
    result["unique_document_count"] = len(required)
    total = notice["reported_total"]
    if type(total) is not int or not 0 <= total <= 300 or total != len(rows) or len(required) != len(rows):
        reasons.append("REQUEST_ROW_COUNT_MISMATCH")
    # Facts are decoded from every original page response by the owner. A
    # missing totalpages field alone is not a missing page or a coverage claim.
    expected_pages = max(1, (total + 29) // 30) if type(total) is int and 0 <= total <= 300 else 0
    ordered = sorted(page_facts, key=lambda value: value["page_number"])
    page_ids = [identity for page in ordered for identity in page["document_ids"]]
    terminal = bool(
        expected_pages and len(ordered) == expected_pages
        and [page["page_number"] for page in ordered] == list(range(1, expected_pages + 1))
        and all(page["reported_total"] == total
                and page["total_pages"] in ({expected_pages, 0} if total else {0})
                and page["has_more"] is (page["page_number"] < expected_pages) for page in ordered)
        and page_ids == [row["document_id"] for row in rows]
        and len(page_ids) == total and len(set(page_ids)) == len(page_ids)
        and notice["pagination_observation"] == "CLOSED_AS_OBSERVED"
    )
    result["terminal_observed"] = terminal
    if not terminal:
        reasons.append("REQUEST_PAGINATION_INCOMPLETE")
    latest = {}
    for batch in sorted(document_observations["observations"], key=lambda value: (
            _instant(value["completed_at"]), value["document_receipt_ref"])):
        if batch["notice_receipt_ref"] != notice["receipt_ref"] or _instant(batch["completed_at"]) > cutoff:
            reasons.append("DOCUMENT_REQUEST_BINDING_MISMATCH")
            continue
        refs.append(batch["document_receipt_ref"])
        for row in batch["documents"]:
            if row["document_id"] not in required:
                reasons.append("DOCUMENT_NOT_IN_REQUEST")
            # A later failed observation must not fall back to earlier success.
            latest[row["document_id"]] = row
    for identity in required:
        row = latest.get(identity)
        if (row is not None and row["download_status"] == "RESPONSE_RECEIVED"
                and row["text_status"] == "EXTRACTED_TEXT" and row["page_count"]
                and not row["pages_without_text"] and row["raw_ref"] and row["text_ref"]
                and type(row["body_text"]) is str and row["body_text"].strip()):
            usable.append(identity)
    result["missing_document_ids"] = [identity for identity in required if identity not in usable]
    if result["missing_document_ids"]:
        reasons.append("REQUIRED_DOCUMENT_TEXT_MISSING")
    result["reason_codes"] = list(dict.fromkeys(reasons))
    if not result["reason_codes"]:
        result["status"] = "EMPTY_OBSERVATION" if total == 0 else "AVAILABLE_FOR_REQUEST"
        result["task_sufficiency"] = "SUFFICIENT"
    else:
        result["status"] = "INCOMPLETE"
    return result


def _artifact_pair(row: dict, prefix: str, limit: int) -> None:
    reference, digest, size = (row[prefix + suffix] for suffix in ("_ref", "_sha256", "_size"))
    if reference is None and digest is None and size is None:
        return
    if (type(digest) is not str or _HASH.fullmatch(digest) is None
            or reference != "snapshot-content:sha256:" + digest
            or type(size) is not int or not 0 <= size <= limit):
        _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")


def validate_document_payload(payload: Any) -> None:
    """Strict historical structure only. This never grants current admission."""
    if type(payload) is not dict or set(payload) != _PAYLOAD_KEYS or payload["schema_id"] != DOCUMENT_SCHEMA:
        _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
    if (type(payload["notice_receipt_ref"]) is not str or _RECEIPT.fullmatch(payload["notice_receipt_ref"]) is None
            or type(payload["notice_payload_sha256"]) is not str or _HASH.fullmatch(payload["notice_payload_sha256"]) is None):
        _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
    from aq_next.data.equity_disclosures import _cold_query_identity
    _cold_query_identity(payload["query_identity"], "cninfo_documents.query")
    metadata_at, began, completed = (_instant(payload[key]) for key in ("metadata_observed_at", "attempted_at", "completed_at"))
    if metadata_at > began or began > completed:
        _fail("CNINFO_DOCUMENT_TIME_INVALID")
    if (payload["policy_mode"] != "PERSONAL_LOCAL_RESEARCH" or payload["decision_id"] != "D041"
            or payload["qualification"] != "NOT_ESTABLISHED"
            or any(payload[key] != "UNKNOWN" for key in (
                "coverage_status", "rights_status", "revision_status", "retraction_status", "stable_view_status"))
            or payload["clock_basis"] != "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
            or payload["limitations"] != _LIMITATIONS or payload["limits"] != _limits()):
        _fail("CNINFO_DOCUMENT_QUALIFICATION_CLAIM_REJECTED")
    wanted = _ids(payload["requested_document_ids"])
    documents = payload["documents"]
    if type(documents) is not list or len(documents) != len(wanted):
        _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
    total = 0
    for index, row in enumerate(documents):
        if type(row) is not dict or set(row) != _DOCUMENT_KEYS or row["document_id"] != wanted[index]:
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        validate_document_url(row["document_url"])
        if (row["metadata_observed_at"] != payload["metadata_observed_at"]
                or type(row["page_number"]) is not int or not 1 <= row["page_number"] <= 10
                or type(row["row_index"]) is not int or not 0 <= row["row_index"] < 30
                or type(row["response_sha256"]) is not str or _HASH.fullmatch(row["response_sha256"]) is None
                or row["response_ref"] != "snapshot-content:sha256:" + row["response_sha256"]):
            _fail("CNINFO_DOCUMENT_METADATA_MISMATCH")
        if (type(row["download_status"]) is not str or row["download_status"] not in _DOWNLOAD_STATUSES
                or type(row["text_status"]) is not str or row["text_status"] not in _TEXT_STATUSES
                or row["extractor_contract_id"] not in (None, EXTRACTOR_CONTRACT)):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        if row["http_status"] is not None and (type(row["http_status"]) is not int or not 100 <= row["http_status"] <= 599):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        if row["content_type"] is not None and (type(row["content_type"]) is not str or len(row["content_type"].encode()) > 256):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        _artifact_pair(row, "raw", MAX_DOCUMENT_BYTES)
        _artifact_pair(row, "text", MAX_TEXT_BYTES)
        if (row["download_status"] in {"RESPONSE_RECEIVED", "HTTP_ERROR"}) != (row["raw_ref"] is not None):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        if (row["download_status"] == "RESPONSE_RECEIVED" and row["http_status"] != 200
                or row["download_status"] == "HTTP_ERROR" and (row["http_status"] is None or row["http_status"] == 200)):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        total += row["raw_size"] or 0
        if row["raw_ref"] is not None:
            observed = _instant(row["first_observed_at"])
            if not began <= observed <= completed or row["request_finished_at"] != row["first_observed_at"]:
                _fail("CNINFO_DOCUMENT_TIME_INVALID")
        elif row["first_observed_at"] is not None:
            _fail("CNINFO_DOCUMENT_TIME_INVALID")
        for key in ("request_started_at", "request_finished_at"):
            if row[key] is not None and not began <= _instant(row[key]) <= completed:
                _fail("CNINFO_DOCUMENT_TIME_INVALID")
        if row["request_started_at"] is not None and (
                row["request_finished_at"] is None or _instant(row["request_started_at"]) > _instant(row["request_finished_at"])):
            _fail("CNINFO_DOCUMENT_TIME_INVALID")
        if row["text_status"] in _TEXT_SUCCESS:
            if (row["raw_ref"] is None or row["text_ref"] is None or not row["text_size"]
                    or row["download_status"] != "RESPONSE_RECEIVED" or row["http_status"] != 200
                    or row["body_kind"] != "PDF_TEXT_EXTRACTION" or row["extractor_contract_id"] != EXTRACTOR_CONTRACT):
                _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        elif any(row[key] is not None for key in ("text_ref", "text_sha256", "text_size")) or row["body_kind"] != "UNAVAILABLE":
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        pages = row["page_count"]
        if pages is not None and (type(pages) is not int or not 0 <= pages <= MAX_PDF_PAGES):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        blanks = row["pages_without_text"]
        if (type(blanks) is not list or any(type(page) is not int or pages is None or not 1 <= page <= pages for page in blanks)
                or blanks != sorted(set(blanks))):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        if row["text_status"] == "EXTRACTED_TEXT" and (not pages or blanks):
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
        if row["text_status"] == "PARTIAL_TEXT" and not blanks:
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID")
    if total > MAX_TOTAL_BYTES:
        _fail("CNINFO_DOCUMENT_LIMIT_EXCEEDED")


def validate_document_parent(payload: dict, parent_receipt: Any, read_artifact: Callable) -> dict:
    """Re-open the parent's actual rows; caller URLs or rewritten metadata fail."""
    from aq_next.data.cninfo_disclosure_adapter import CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID, CNInfoPublicObservationAcquirer
    validate_document_payload(payload)
    if (parent_receipt is None or parent_receipt.kind != "UNQUALIFIED_SOURCE_ATTEMPT"
            or parent_receipt.provider_contract_id != CNINFO_PUBLIC_OBSERVATION_CONTRACT_ID
            or parent_receipt.reference != payload["notice_receipt_ref"]
            or parent_receipt.payload_sha256 != payload["notice_payload_sha256"]):
        _fail("CNINFO_DOCUMENT_PARENT_MISMATCH")
    parent = parent_receipt.payload()
    if parent["query_identity"] != payload["query_identity"] or parent["observed_at"] != payload["metadata_observed_at"]:
        _fail("CNINFO_DOCUMENT_PARENT_MISMATCH")
    notice = CNInfoPublicObservationAcquirer._read_notice_payload(parent_receipt.reference, parent, read_artifact)
    rows = select_notice_rows(notice, payload["requested_document_ids"])
    for original, document in zip(rows, payload["documents"]):
        if any(original[key] != document[key] for key in _ROW_BINDING_KEYS):
            _fail("CNINFO_DOCUMENT_PARENT_MISMATCH")
    return notice


def read_document_artifacts(payload: dict, read_artifact: Callable) -> list[dict]:
    documents = []
    for row in payload["documents"]:
        value = dict(row, body_text=None)
        for prefix in ("raw", "text"):
            if row[prefix + "_ref"] is None:
                continue
            raw = read_artifact(row[prefix + "_ref"], row[prefix + "_sha256"])
            if type(raw) is not bytes or len(raw) != row[prefix + "_size"] or _sha(raw) != row[prefix + "_sha256"]:
                _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH")
            if prefix == "text":
                try:
                    value["body_text"] = raw.decode("utf-8")
                except UnicodeDecodeError:
                    _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH")
                if not value["body_text"].strip():
                    _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH")
        documents.append(value)
    return documents


def validate_cold_document_closure(relative_paths: tuple[str, ...], read_relative: Callable) -> None:
    """After the original V8 inventory check, verify actual parent rows too."""
    from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt, _cold_inventory_kind
    locations = {}
    for relative in relative_paths:
        kind, digest = _cold_inventory_kind(relative)
        locations[(kind, digest)] = relative

    def artifact(reference, expected):
        if reference != "snapshot-content:sha256:" + expected:
            _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH")
        path = locations.get(("ARTIFACT", expected))
        raw = read_relative(path) if path is not None else None
        if type(raw) is not bytes or _sha(raw) != expected:
            _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH")
        return raw

    def receipt(reference):
        match = _RECEIPT.fullmatch(reference) if type(reference) is str else None
        path = locations.get(("RECEIPT", match.group(1))) if match else None
        raw = read_relative(path) if path is not None else None
        if type(raw) is not bytes or _sha(raw) != match.group(1):
            _fail("CNINFO_DOCUMENT_PARENT_MISMATCH")
        envelope = json.loads(raw)
        return DisclosureEvidenceReceipt(reference, envelope["provider_contract_id"], envelope["kind"],
                                         envelope["payload_json"], envelope["payload_sha256"])

    for kind, digest in locations:
        if kind != "RECEIPT":
            continue
        value = receipt("disclosure-evidence:sha256:" + digest)
        if value.kind != DOCUMENT_KIND:
            continue
        if value.provider_contract_id != "CNINFO-PUBLIC-OBSERVATION/1":
            _fail("CNINFO_DOCUMENT_PARENT_MISMATCH")
        payload = value.payload()
        validate_document_payload(payload)
        validate_document_parent(payload, receipt(payload["notice_receipt_ref"]), artifact)
        read_document_artifacts(payload, artifact)


class _WorkerFailure(Exception):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _send(connection, value: dict) -> None:
    raw = json.dumps(value, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    if len(raw) > _MAX_IPC_BYTES:
        raise _WorkerFailure("WORKER_IPC_INVALID")
    connection.send_bytes(raw)


def _receive(connection) -> dict:
    from aq_next.data.cninfo_disclosure_adapter import _reject_duplicate_json_keys
    raw = connection.recv_bytes(_MAX_IPC_BYTES)
    value = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
    if type(value) is not dict:
        raise _WorkerFailure("WORKER_IPC_INVALID")
    return value


def _download(url: str, byte_limit: int, timeout: float, *, _opener=None) -> dict:
    """One exact anonymous GET, no cookies, auth, proxies, redirects or retry."""
    validate_document_url(url)
    result = {"status": "NETWORK_FAILURE", "http_status": None, "content_type": None, "body": None}
    if type(byte_limit) is not int or not 1 <= byte_limit <= MAX_DOCUMENT_BYTES:
        raise _WorkerFailure("WORKER_IPC_INVALID")
    if type(timeout) not in {int, float} or not 0 < timeout <= NETWORK_SECONDS:
        raise _WorkerFailure("WORKER_IPC_INVALID")

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            return None

    opener = _opener or urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open
    request = urllib.request.Request(url, method="GET", headers={
        "Accept": "application/pdf", "Accept-Encoding": "identity",
        "User-Agent": "AstraQuant CNINFO public document observer/1.0",
    })
    response = None
    deadline = time.monotonic() + timeout
    try:
        try:
            response = opener(request, timeout=timeout)
        except urllib.error.HTTPError as exc:
            response = exc
        status = getattr(response, "status", getattr(response, "code", None))
        if type(status) is not int or not 100 <= status <= 599:
            result["status"] = "INVALID_RESPONSE"
            return result
        result["http_status"] = status
        content_type = response.headers.get("Content-Type")
        if content_type is not None and (type(content_type) is not str or len(content_type.encode()) > 256):
            result["status"] = "INVALID_RESPONSE"
            return result
        result["content_type"] = content_type
        if response.geturl() != url or 300 <= status <= 399:
            result["status"] = "REDIRECT_REJECTED"
            return result
        if response.headers.get("Content-Encoding", "identity").lower() != "identity":
            result["status"] = "INVALID_RESPONSE"
            return result
        length = response.headers.get("Content-Length")
        if length is not None and (not re.fullmatch(r"[0-9]{1,12}", length)):
            result["status"] = "INVALID_RESPONSE"
            return result
        length = int(length) if length is not None else None
        if length is not None and length > byte_limit:
            result["status"] = "RESPONSE_TOO_LARGE"
            return result
        raw = bytearray()
        while time.monotonic() < deadline:
            chunk = response.read(min(64 * 1024, byte_limit + 1 - len(raw)))
            if type(chunk) is not bytes:
                result["status"] = "INVALID_RESPONSE"
                return result
            if not chunk:
                if length is not None and len(raw) != length:
                    result["status"] = "INCOMPLETE_RESPONSE"
                else:
                    result["body"] = base64.b64encode(raw).decode("ascii")
                    result["status"] = "RESPONSE_RECEIVED" if status == 200 else "HTTP_ERROR"
                return result
            raw.extend(chunk)
            if len(raw) > byte_limit:
                result["status"] = "RESPONSE_TOO_LARGE"
                return result
        result["status"] = "DOWNLOAD_TIMEOUT"
    except (TimeoutError, OSError, ValueError):
        result["status"] = "DOWNLOAD_TIMEOUT" if time.monotonic() >= deadline else "NETWORK_FAILURE"
    finally:
        if response is not None:
            response.close()
    return result


def _parse_pdf(raw: bytes) -> dict:
    """Only called in the supervised child (direct calls are tiny test fixtures)."""
    result = {"status": "INVALID_PDF", "text": None, "page_count": None, "pages_without_text": []}
    if type(raw) is not bytes or len(raw) > MAX_DOCUMENT_BYTES:
        return result
    if not raw.startswith(b"%PDF-"):
        result["status"] = "NOT_PDF"
        return result
    from pypdf import PdfReader, apply_configuration
    from pypdf.errors import LimitReachedError
    try:
        with apply_configuration(
            maximum_declared_stream_length=MAX_STREAM_BYTES,
            array_based_stream_maximum_output_length=MAX_STREAM_BYTES,
            lzw_maximum_output_length=MAX_STREAM_BYTES, zlib_maximum_output_length=MAX_STREAM_BYTES,
            run_length_maximum_output_length=MAX_STREAM_BYTES, image_maximum_buffer_size=MAX_STREAM_BYTES,
            jbig2_maximum_output_length=MAX_STREAM_BYTES, brotli_maximum_output_length=MAX_STREAM_BYTES,
        ):
            reader = PdfReader(BytesIO(raw), strict=True)
            if reader.is_encrypted:
                result["status"] = "ENCRYPTED"
                return result
            count = len(reader.pages)
            if count > MAX_PDF_PAGES:
                result["status"] = "PAGE_LIMIT"
                return result
            result["page_count"] = count
            parts, size, content_size = [], 0, 0
            for index, page in enumerate(reader.pages):
                contents = page.get_contents()
                content_size += len(contents.get_data()) if contents is not None else 0
                if content_size > MAX_STREAM_BYTES:
                    result["status"] = "STREAM_LIMIT"
                    return result
                text = page.extract_text()
                if type(text) is not str:
                    return result
                size += len(text.encode("utf-8")) + (3 if index else 0)
                if size > MAX_TEXT_BYTES:
                    result["status"] = "TEXT_LIMIT"
                    return result
                if not text.strip():
                    result["pages_without_text"].append(index + 1)
                parts.append(text)
            text = "\n\f\n".join(parts)
            if not text.strip():
                result["status"] = "NO_TEXT"
                return result
            result["text"] = text
            result["status"] = "PARTIAL_TEXT" if result["pages_without_text"] else "EXTRACTED_TEXT"
    except LimitReachedError:
        result["status"] = "STREAM_LIMIT"
    except (MemoryError, RecursionError):
        result["status"] = "PARSER_FAILED"
    except Exception:
        result["status"] = "INVALID_PDF"
    return result


def _worker_entry(connection, request: dict) -> None:
    logging.disable(logging.CRITICAL)
    try:
        if os.name != "nt":
            import resource
            resource.setrlimit(resource.RLIMIT_AS, (MAX_PROCESS_MEMORY, MAX_PROCESS_MEMORY))
        operation = request.get("operation")
        if operation == "fetch" and set(request) == {"operation", "url", "byte_limit", "timeout"}:
            identity = validate_document_url(request["url"])
        elif operation == "parse" and set(request) == {"operation", "raw"}:
            raw = base64.b64decode(request["raw"], validate=True)
            if len(raw) > MAX_DOCUMENT_BYTES:
                raise _WorkerFailure("WORKER_IPC_INVALID")
            identity = _sha(raw)
        else:
            raise _WorkerFailure("WORKER_IPC_INVALID")
        _send(connection, {"kind": "BEGIN", "operation": operation, "identity": identity})
        if _receive(connection) != {"kind": "BEGIN_ACK"}:
            raise _WorkerFailure("WORKER_IPC_INVALID")
        value = (_download(identity, request["byte_limit"], request["timeout"]) if operation == "fetch" else _parse_pdf(raw))
        _send(connection, {"kind": "RESULT", "value": value})
    except Exception:
        try:
            _send(connection, {"kind": "FAILED", "code": "WORKER_FAILED"})
        except Exception:
            pass
    finally:
        connection.close()


def _limit_windows_child(process):
    """Reuse original Win32 ABI types; no AppContainer, token or ACL changes."""
    if os.name != "nt":
        return lambda: None
    import ctypes
    from aq_next.providers.windows_appcontainer import _kernel32, _JOBOBJECT_EXTENDED_LIMIT_INFORMATION
    job = _kernel32.CreateJobObjectW(None, None)
    if not job:
        raise _WorkerFailure("WORKER_LIMIT_UNAVAILABLE")
    limits = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
    limits.BasicLimitInformation.LimitFlags = 0x100 | 0x2000 | 0x8  # memory, kill-on-close, one child
    limits.BasicLimitInformation.ActiveProcessLimit = 1
    limits.ProcessMemoryLimit = MAX_PROCESS_MEMORY
    if (not _kernel32.SetInformationJobObject(job, 9, ctypes.byref(limits), ctypes.sizeof(limits))
            or not _kernel32.AssignProcessToJobObject(job, process.sentinel)):
        _kernel32.CloseHandle(job)
        raise _WorkerFailure("WORKER_LIMIT_UNAVAILABLE")
    return lambda: _kernel32.CloseHandle(job)


def _run_worker(request: dict, *, deadline: float, current: Callable, _worker_target=None) -> dict:
    """Bound parent waits and partial IPC reads; children cannot outlive a call."""
    current()
    if time.monotonic() >= deadline:
        raise _WorkerFailure("WORKER_TIMEOUT")
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker_target or _worker_entry, args=(child, request),
                              daemon=True, name="aq-cninfo-document")
    messages = Queue(maxsize=3)
    receiver = None
    close_limit = lambda: None
    started, began = False, False

    def receive():
        try:
            while True:
                message = _receive(parent)
                messages.put_nowait(message)
                if message.get("kind") != "BEGIN":
                    return
        except Exception:
            try:
                messages.put_nowait({"kind": "FAILED", "code": "WORKER_IPC_INVALID"})
            except Exception:
                pass

    try:
        try:
            process.start()
        except (OSError, RuntimeError):
            raise _WorkerFailure("WORKER_START_FAILED") from None
        started = True
        child.close()
        try:
            close_limit = _limit_windows_child(process)
        except (OSError, ImportError, AttributeError):
            raise _WorkerFailure("WORKER_LIMIT_UNAVAILABLE") from None
        receiver = Thread(target=receive, daemon=True, name="aq-cninfo-document-ipc")
        receiver.start()
        last_host_check = 0.0
        while True:
            # current() takes the App lock. The scheduler holds that lock
            # about once a second, so a 50ms poll spent the 20s document
            # network bound waiting (daily92, 2026-11-23). Recheck at most
            # every 2s. The deadline and a failed current() still fail closed.
            now = time.monotonic()
            if now - last_host_check >= 5.0:
                current()
                last_host_check = now
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _WorkerFailure("WORKER_TIMEOUT")
            try:
                message = messages.get(timeout=min(0.05, remaining))
            except Empty:
                continue
            if time.monotonic() >= deadline:
                raise _WorkerFailure("WORKER_TIMEOUT")
            if message.get("kind") == "BEGIN" and not began:
                identity = request["url"] if request["operation"] == "fetch" else _sha(base64.b64decode(request["raw"], validate=True))
                if message != {"kind": "BEGIN", "operation": request["operation"], "identity": identity}:
                    raise _WorkerFailure("WORKER_IPC_INVALID")
                _send(parent, {"kind": "BEGIN_ACK"})
                began = True
            elif message.get("kind") == "RESULT" and began and set(message) == {"kind", "value"} and type(message["value"]) is dict:
                return message["value"]
            else:
                raise _WorkerFailure("WORKER_FAILED")
    finally:
        if started:
            if process.is_alive():
                process.terminate()
            process.join(timeout=0.3)
            if process.is_alive():
                process.kill()
                process.join(timeout=0.3)
        close_limit()
        parent.close()
        child.close()
        if receiver is not None:
            receiver.join(timeout=0.1)
        if started and not process.is_alive():
            process.close()


class CNInfoPublicDocumentAcquirer:
    """Personal-only receipt selection; original host checks remain in-process."""

    def __init__(self, source_archive, *, document_admission: Callable,
                 admission_scope: Callable | None = None, _clock: Callable | None = None,
                 _worker_runner: Callable | None = None):
        from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive
        if (type(source_archive) is not SnapshotDisclosureEvidenceArchive
                or source_archive.provider_contract_id != "CNINFO-PUBLIC-OBSERVATION/1"):
            _fail("CNINFO_DOCUMENT_ARCHIVE_INVALID")
        if not callable(document_admission):
            _fail("CNINFO_DOCUMENT_ADMISSION_REQUIRED")
        self._archive = source_archive
        self._admission = document_admission
        self._scope = admission_scope or source_archive._snapshot_store._profile_lease.operation
        self._clock = _clock or (lambda: datetime.now(timezone.utc))
        self._worker = _worker_runner or _run_worker

    def _check(self) -> None:
        from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
        with self._scope():
            actual = self._admission()
            if type(actual) is not dict or actual != research_policy_metadata(PERSONAL_LOCAL_RESEARCH):
                _fail("CNINFO_DOCUMENT_PERSONAL_POLICY_REQUIRED")

    def _now(self) -> datetime:
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            _fail("CNINFO_DOCUMENT_TIME_INVALID")
        return now.astimezone(timezone.utc)

    def _fresh(self, observed_at: str) -> None:
        age = (self._now() - _instant(observed_at)).total_seconds()
        if not 0 <= age <= MAX_METADATA_AGE_SECONDS:
            _fail("CNINFO_DOCUMENT_METADATA_EXPIRED")

    @staticmethod
    def inspect() -> dict:
        return {"limits": _limits(), "extractor_contract_id": EXTRACTOR_CONTRACT,
                "upstream": "https://static.cninfo.com.cn/finalpage/", "selection": "ORIGINAL_RECEIPT_ROWS_ONLY",
                "qualification": "NOT_ESTABLISHED", "rights_status": "UNKNOWN", "coverage_status": "UNKNOWN",
                "limitations": list(_LIMITATIONS)}

    def _result(self, reference: str, payload: dict, notice: dict) -> dict:
        documents = read_document_artifacts(payload, self._archive.read_artifact)
        observed = [row["first_observed_at"] for row in documents if row["first_observed_at"] is not None]
        text_count = sum(row["text_status"] in _TEXT_SUCCESS for row in documents)
        return {
            "schema_id": RESULT_SCHEMA, "provider_id": "CNINFO", "document_receipt_ref": reference,
            "notice_receipt_ref": payload["notice_receipt_ref"], "query": payload["query_identity"],
            "notice_observation": notice, "metadata_observed_at": payload["metadata_observed_at"],
            "attempted_at": payload["attempted_at"], "completed_at": payload["completed_at"],
            "first_observed_at": min(observed, key=_instant) if observed else None,
            "clock_basis": payload["clock_basis"], "requested_document_ids": list(payload["requested_document_ids"]),
            "documents": documents, "requested_document_count": len(documents),
            "downloaded_document_count": sum(row["download_status"] == "RESPONSE_RECEIVED" for row in documents),
            "text_document_count": text_count, "selection": "EXPLICIT_SUBSET_OF_ORIGINAL_NOTICE_ROWS",
            "data_status": "OBSERVATION_AVAILABLE" if text_count else "NO_USABLE_TEXT",
            "qualification": "NOT_ESTABLISHED", "coverage_status": "UNKNOWN", "rights_status": "UNKNOWN",
            "revision_status": "UNKNOWN", "retraction_status": "UNKNOWN", "stable_view_status": "UNKNOWN",
            "model_input_authorized": False, "execution_authorized": False,
            "limits": _limits(), "limitations": list(_LIMITATIONS),
        }

    def query_documents(
        self, notice_receipt_ref: str, document_ids: list[str], *, deadline_monotonic: float | None = None,
    ) -> dict:
        from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicObservationAcquirer
        if type(notice_receipt_ref) is not str or _RECEIPT.fullmatch(notice_receipt_ref) is None:
            _fail("CNINFO_DOCUMENT_QUERY_INVALID")
        _ids(document_ids)
        deadline = time.monotonic() + MAX_ELAPSED_SECONDS
        if deadline_monotonic is not None:
            if type(deadline_monotonic) not in (int, float) or not math.isfinite(deadline_monotonic):
                _fail("CNINFO_DOCUMENT_QUERY_INVALID")
            deadline = min(deadline, deadline_monotonic)
        self._check()
        with self._scope():
            self._check()
            notice = CNInfoPublicObservationAcquirer(self._archive).read_notices(notice_receipt_ref)
            parent = self._archive.read_evidence(notice_receipt_ref)
            selected = select_notice_rows(notice, document_ids)
            self._fresh(notice["observed_at"])
        attempted_at = self._now().isoformat()
        artifacts, documents, received_bytes = {}, [], 0

        def current():
            self._check()
            self._fresh(notice["observed_at"])

        for original in selected:
            current()
            row = {key: original[key] for key in _ROW_BINDING_KEYS}
            row.update(
                metadata_observed_at=notice["observed_at"], request_started_at=None, request_finished_at=None,
                first_observed_at=None, download_status="NOT_ATTEMPTED", http_status=None, content_type=None,
                raw_ref=None, raw_sha256=None, raw_size=None, text_status="NOT_ATTEMPTED", text_ref=None,
                text_sha256=None, text_size=None, page_count=None, pages_without_text=[], body_kind="UNAVAILABLE",
                extractor_contract_id=None,
            )
            documents.append(row)
            byte_limit = min(MAX_DOCUMENT_BYTES, MAX_TOTAL_BYTES - received_bytes)
            if byte_limit <= 0:
                row["download_status"] = "TOTAL_LIMIT"
                continue
            if time.monotonic() >= deadline:
                row["download_status"] = "DOWNLOAD_TIMEOUT"
                continue
            row["request_started_at"] = self._now().isoformat()
            network_deadline = min(deadline, time.monotonic() + NETWORK_SECONDS)
            try:
                fetched = self._worker(
                    {"operation": "fetch", "url": original["document_url"], "byte_limit": byte_limit,
                     "timeout": min(NETWORK_SECONDS, max(0.001, network_deadline - time.monotonic()))},
                    deadline=network_deadline, current=current,
                )
            except _WorkerFailure as exc:
                fetched = {"status": "DOWNLOAD_TIMEOUT" if exc.code == "WORKER_TIMEOUT" else
                           "WORKER_LIMIT_UNAVAILABLE" if exc.code == "WORKER_LIMIT_UNAVAILABLE" else "NETWORK_FAILURE",
                           "http_status": None, "content_type": None, "body": None}
            row["request_finished_at"] = self._now().isoformat()
            if (type(fetched) is not dict or set(fetched) != {"status", "http_status", "content_type", "body"}
                    or fetched["status"] not in _DOWNLOAD_STATUSES):
                _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
            row.update(download_status=fetched["status"], http_status=fetched["http_status"], content_type=fetched["content_type"])
            if fetched["body"] is None:
                continue
            try:
                raw = base64.b64decode(fetched["body"], validate=True)
            except (ValueError, TypeError):
                _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
            if len(raw) > byte_limit or fetched["status"] not in {"RESPONSE_RECEIVED", "HTTP_ERROR"}:
                _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
            received_bytes += len(raw)
            row.update(raw_sha256=_sha(raw), raw_size=len(raw), first_observed_at=row["request_finished_at"])
            row["raw_ref"] = "snapshot-content:sha256:" + row["raw_sha256"]
            artifacts[row["raw_ref"]] = raw
            if fetched["status"] != "RESPONSE_RECEIVED" or fetched["http_status"] != 200:
                continue
            row["extractor_contract_id"] = EXTRACTOR_CONTRACT
            try:
                parsed = self._worker(
                    {"operation": "parse", "raw": base64.b64encode(raw).decode("ascii")},
                    deadline=min(deadline, time.monotonic() + PARSER_SECONDS), current=current,
                )
            except _WorkerFailure as exc:
                parsed = {"status": "PARSER_TIMEOUT" if exc.code == "WORKER_TIMEOUT" else
                          "WORKER_LIMIT_UNAVAILABLE" if exc.code == "WORKER_LIMIT_UNAVAILABLE" else "PARSER_FAILED",
                          "text": None, "page_count": None, "pages_without_text": []}
            if (type(parsed) is not dict or set(parsed) != {"status", "text", "page_count", "pages_without_text"}
                    or parsed["status"] not in _TEXT_STATUSES):
                _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
            row.update(text_status=parsed["status"], page_count=parsed["page_count"], pages_without_text=parsed["pages_without_text"])
            if parsed["status"] in _TEXT_SUCCESS:
                text = parsed["text"]
                if type(text) is not str or not text.strip():
                    _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
                text_raw = text.encode("utf-8")
                if len(text_raw) > MAX_TEXT_BYTES:
                    _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
                row.update(text_sha256=_sha(text_raw), text_size=len(text_raw), body_kind="PDF_TEXT_EXTRACTION")
                row["text_ref"] = "snapshot-content:sha256:" + row["text_sha256"]
                artifacts[row["text_ref"]] = text_raw
            elif parsed["text"] is not None:
                _fail("CNINFO_DOCUMENT_WORKER_RESULT_INVALID")
        payload = {
            "schema_id": DOCUMENT_SCHEMA, "notice_receipt_ref": notice_receipt_ref,
            "notice_payload_sha256": parent.payload_sha256, "query_identity": notice["query"],
            "metadata_observed_at": notice["observed_at"], "attempted_at": attempted_at,
            "completed_at": self._now().isoformat(), "requested_document_ids": list(document_ids), "documents": documents,
            "policy_mode": "PERSONAL_LOCAL_RESEARCH", "decision_id": "D041", "qualification": "NOT_ESTABLISHED",
            "coverage_status": "UNKNOWN", "rights_status": "UNKNOWN", "revision_status": "UNKNOWN",
            "retraction_status": "UNKNOWN", "stable_view_status": "UNKNOWN",
            "clock_basis": "LOCAL_SYSTEM_CLOCK_UNVERIFIED", "limitations": list(_LIMITATIONS), "limits": _limits(),
        }
        with self._scope():
            current()
            receipt = self._archive.record_unqualified_document_observation(payload, artifacts=artifacts)
            current()
            return self._result(receipt.reference, payload, notice)

    def read_documents(self, document_receipt_ref: str) -> dict:
        if type(document_receipt_ref) is not str or _RECEIPT.fullmatch(document_receipt_ref) is None:
            _fail("CNINFO_DOCUMENT_READ_INVALID")
        with self._scope():
            self._check()
            payload = self._archive.read_unqualified_document_observation(document_receipt_ref)
            if payload is None:
                _fail("CNINFO_DOCUMENT_RECEIPT_UNAVAILABLE")
            self._fresh(payload["metadata_observed_at"])
            if _instant(payload["completed_at"]) > self._now():
                _fail("CNINFO_DOCUMENT_TIME_INVALID")
            notice = validate_document_parent(payload, self._archive.read_evidence(payload["notice_receipt_ref"]), self._archive.read_artifact)
            self._check()
            return self._result(document_receipt_ref, payload, notice)
