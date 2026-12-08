"""Qualified, point-in-time issuer-disclosure evidence.

This module does not contain a production provider.  A resource-owned registry
must supply an exact adapter registration and readers that resolve durable,
source-qualified receipts and protected source artifacts.  The pure validators
below distinguish byte integrity from source authority; recomputing a JSON
digest never creates a qualified disclosure.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import wraps
import hashlib
import json
import os
import re
import secrets
import sys
from threading import RLock, get_ident
import weakref
from types import FunctionType, MappingProxyType, SimpleNamespace
from typing import Any, Callable, Mapping, Protocol, Sequence
from urllib.parse import urlparse

from aq_next.contracts import digest
from aq_next.core.event import _covers, _interval
from aq_next.core.decimal_math import IRValidationError
from aq_next.persistence.ledger import ClockReading


_NEWS_RIGHTS_MODULE_STATE = globals().get("_NEWS_RIGHTS_MODULE_STATE")
if type(_NEWS_RIGHTS_MODULE_STATE) is not SimpleNamespace:
    _NEWS_RIGHTS_MODULE_STATE = SimpleNamespace(
        lock=RLock(), initialized=False, reloading=False, reload_failed=False,
        reload_epoch=object(), reload_count=0, active_operations=0,
        class_identities={},
    )
_NEWS_RIGHTS_RELOAD_PREVIOUS_CLASSES = dict(
    _NEWS_RIGHTS_MODULE_STATE.class_identities
    if _NEWS_RIGHTS_MODULE_STATE.initialized else {}
)
_NEWS_RIGHTS_RELOAD_ACTIVE = False
_NEWS_RIGHTS_RELOAD_GUARD = None
if _NEWS_RIGHTS_MODULE_STATE.initialized:
    _NEWS_RIGHTS_MODULE_STATE.lock.acquire()
    try:
        if _NEWS_RIGHTS_MODULE_STATE.reload_failed:
            raise RuntimeError("NEWS_RIGHTS_MODULE_RELOAD_FAILED")
        if _NEWS_RIGHTS_MODULE_STATE.active_operations:
            raise RuntimeError("NEWS_RIGHTS_RELOAD_DURING_OWNER_OPERATION")
        _NEWS_RIGHTS_MODULE_STATE.reloading = True
        _NEWS_RIGHTS_RELOAD_ACTIVE = True
    finally:
        _NEWS_RIGHTS_MODULE_STATE.lock.release()


def _news_rights_install_reload_abort_guard(state: SimpleNamespace) -> dict[str, Any]:
    """Fail closed and restore retained class names if reload exits mid-module."""
    frame = sys._getframe(1)
    context: dict[str, Any] = {
        "frame": frame, "global_trace": sys.gettrace(),
        "local_trace": frame.f_trace, "pending_exception": False,
        "armed": True,
    }
    module_globals = frame.f_globals

    def restore_trace() -> None:
        if not context["armed"]:
            return
        context["armed"] = False
        frame.f_trace = context["local_trace"]
        sys.settrace(context["global_trace"])
        module_globals["_NEWS_RIGHTS_RELOAD_GUARD"] = None

    def abort_reload() -> None:
        try:
            state.lock.acquire()
            try:
                state.reload_failed = True
                state.reloading = False
                state.reload_epoch = object()
                for name, original in _NEWS_RIGHTS_RELOAD_PREVIOUS_CLASSES.items():
                    module_globals[name] = original
            finally:
                state.lock.release()
        except BaseException:
            state.reload_failed = True
            state.reloading = False
        finally:
            restore_trace()

    def local_trace(target_frame, event, argument):
        if event == "exception":
            context["pending_exception"] = True
        elif event == "line":
            context["pending_exception"] = False
        previous_local_trace = context["local_trace"]
        if previous_local_trace is not None:
            try:
                context["local_trace"] = previous_local_trace(
                    target_frame, event, argument,
                )
            except BaseException:
                abort_reload()
                raise
        if event == "return":
            if context["pending_exception"]:
                abort_reload()
            else:
                restore_trace()
            return context["local_trace"]
        return local_trace

    def global_trace(target_frame, event, argument):
        if target_frame is frame:
            return local_trace
        if context["global_trace"] is not None:
            return context["global_trace"](target_frame, event, argument)
        return None

    frame.f_trace = local_trace
    sys.settrace(global_trace)
    context["restore_trace"] = restore_trace
    return context


def _news_rights_finish_reload_abort_guard() -> None:
    context = globals().get("_NEWS_RIGHTS_RELOAD_GUARD")
    if type(context) is dict and context.get("armed") is True:
        restore_trace = context.get("restore_trace")
        if callable(restore_trace):
            restore_trace()


if _NEWS_RIGHTS_RELOAD_ACTIVE:
    _NEWS_RIGHTS_RELOAD_GUARD = _news_rights_install_reload_abort_guard(
        _NEWS_RIGHTS_MODULE_STATE,
    )


DISCLOSURE_COVERAGE_SCHEMA = "AQN-EQUITY-DISCLOSURE-COVERAGE/1"
DISCLOSURE_RESOLUTION_SCHEMA = "AQN-ISSUER-DISCLOSURE-RESOLUTION/1"
DISCLOSURE_RESOLUTION_STATUSES = frozenset({
    "PRESENT", "NO_EVENT", "SOURCE_NOT_CONFIGURED", "SOURCE_UNAVAILABLE",
    "RIGHTS_UNAVAILABLE", "COVERAGE_GAP",
})
DISCLOSURE_DOMAIN = "EXCHANGE_ISSUER_DISCLOSURES"
REVISION_LEDGER_SCHEMA = "AQN-EQUITY-DISCLOSURE-REVISION-LEDGER/1"
REQUIRED_LOCAL_USES = ("LOCAL_PAPER_RESEARCH", "LOCAL_MODEL_INPUT")
REMOTE_MODEL_INPUT = "REMOTE_MODEL_INPUT"
RUNTIME_NEWS_EVIDENCE_SCHEMA = "AQN-RUNTIME-NEWS-EVIDENCE/1"
RUNTIME_NEWS_RESOLUTION_SCHEMA = "AQN-RUNTIME-NEWS-EVIDENCE/2"
DISCLOSURE_SOURCE_CAPTURE_SCHEMA = "AQN-CNINFO-SOURCE-CAPTURE/1"
DISCLOSURE_EVIDENCE_OBJECT_SCHEMA = "AQN-DISCLOSURE-EVIDENCE-OBJECT/1"
# Envelope bounds reject oversized evidence; they never truncate source facts.
MAX_COVERAGE_JSON_BYTES = 16 * 1024 * 1024
MAX_RECORDS_PER_COVERAGE = 10_000
MAX_PAGES_PER_COVERAGE = 256
MAX_DISCLOSURE_BODY_TEXT_BYTES = 4 * 1024 * 1024
MAX_DISCLOSURE_ARTIFACT_BYTES = 32 * 1024 * 1024
MAX_JSON_STRING_BYTES = MAX_COVERAGE_JSON_BYTES
MAX_JSON_DEPTH = 64
MAX_JSON_NODES = 300_000
MAX_JSON_ARRAY_ITEMS = 100_000
MAX_JSON_OBJECT_KEYS = 1_024
MAX_JSON_INTEGER_DIGITS = 256

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")
_INSTRUMENT_RE = re.compile(r"^CN\.(?:SH|SZ|BJ)\.[0-9]{6}$")
_CONTENT_REF_RE = re.compile(r"^snapshot-content:sha256:([0-9a-f]{64})$")
_PUBLISHER_REF_RE = re.compile(r"^publisher-version:([A-Za-z0-9._-]{1,100}):([A-Za-z0-9._:-]{1,180})$")
_OPAQUE_REF_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}$")
_JSON_NUMBER_RE = re.compile(r"-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?")

_TOP_KEYS = {
    "schema_id", "provider_contract_id", "source_domain", "instrument_id",
    "issuer_ref", "knowledge_cutoff", "status", "time_basis", "query",
    "coverage", "records", "rights", "source_evidence_refs", "result_digest",
}
_TIME_BASIS_KEYS = {
    "kind", "acquired_at", "source_as_of", "revision_ledger_ref",
    "revision_ledger_sha256", "complete_through",
}
_QUERY_KEYS = {"scope_ref", "start_at", "end_at", "document_types", "query_digest", "pagination"}
_PAGINATION_KEYS = {
    "page_count", "record_count", "reported_total", "final_cursor_ref",
    "stable_view_ref", "closed",
}
_COVERAGE_KEYS = {
    "applicable_intervals", "covered_intervals", "uncovered_intervals", "method",
    "closure_refs", "contradiction_refs", "coverage_standard_ref",
}
_RECORD_KEYS = {
    "document_id", "revision_id", "issuer_ref", "instrument_id", "document_type",
    "title", "source_url", "published_at", "upstream_updated_at", "available_at",
    "time_precision", "supersedes_revision_id", "withdrawn_at", "content_ref",
    "content_sha256", "body_text", "body_text_sha256", "extractor_contract_id",
}
_RIGHTS_KEYS = {"basis_refs", "permitted_uses", "limitations"}
_PAGE_RECEIPT_KEYS = {
    "query_digest", "page_number", "page_count", "record_ids", "record_count",
    "reported_total", "cursor_in", "cursor_out", "stable_view_ref", "terminal",
    "records_sha256", "source_as_of",
}
_ACQUISITION_RECEIPT_KEYS = {
    "query_digest", "lower", "upper", "origin",
}
_ISSUER_RECEIPT_KEYS = {
    "query_digest", "instrument_id", "issuer_ref", "effective_from", "effective_until",
}
_RIGHTS_RECEIPT_KEYS = {
    "query_digest", "basis_refs", "permitted_uses", "limitations",
}
_REVISION_RECEIPT_KEYS = {
    "query_digest", "instrument_id", "issuer_ref", "ledger_ref", "ledger_sha256",
    "complete_through", "revisions_sha256",
}
_SOURCE_CAPTURE_KEYS = {
    "schema_id", "query_digest", "query_identity", "capture_status", "failure_code",
    "request_ref", "request_sha256", "pages", "documents", "source_times",
    "rights_status", "revision_status", "retraction_status",
}
_SOURCE_CAPTURE_PAGE_KEYS = {
    "page_number", "page_receipt_ref", "request_ref", "request_sha256",
    "response_ref", "response_sha256", "cursor_in", "cursor_out",
    "stable_view_ref", "source_as_of", "record_ids",
}
_SOURCE_CAPTURE_DOCUMENT_KEYS = {"document_id", "content_ref", "content_sha256"}
_SOURCE_CAPTURE_TIME_KEYS = {
    "document_id", "published_at", "available_at", "time_precision",
    "upstream_updated_at", "supersedes_revision_id", "withdrawn_at",
}
_UNQUALIFIED_SOURCE_ATTEMPT_KEYS = {
    "schema_id", "query_identity", "observed_at", "attempt_status", "anomalies",
    "frontend", "pagination_observation", "reported_total", "record_ids", "captures",
    "qualification", "rights_status", "stable_view_status", "revision_status",
    "retraction_status",
}
_UNQUALIFIED_SOURCE_ATTEMPT_FRONTEND_KEYS = {
    "reference_url", "bundle_version", "api_contract_status",
}
_UNQUALIFIED_SOURCE_ATTEMPT_CAPTURE_KEYS = {
    "role", "url", "method", "request_encoding", "request_ref", "request_sha256",
    "response_ref", "response_sha256", "http_status", "content_type", "page_number",
    "reported_total", "record_ids",
}
_DISCLOSURE_COLD_RECEIPT_KINDS = frozenset({
    "ACQUISITION", "ISSUER_MAPPING", "RIGHTS", "RIGHTS_BASIS", "QUERY_PAGE",
    "REVISION_LEDGER", "SOURCE_CAPTURE", "UNQUALIFIED_SOURCE_ATTEMPT",
    "UNQUALIFIED_DOCUMENT_OBSERVATION",
})
_UNQUALIFIED_ATTEMPT_STATUSES = frozenset({
    "RESPONSE_RECEIVED", "NETWORK_FAILURE", "RESPONSE_TOO_LARGE", "SOURCE_RESPONSE_INVALID",
})
_UNQUALIFIED_PAGINATION_OBSERVATIONS = frozenset({
    "NOT_REACHED", "CLOSED_AS_OBSERVED", "INCOMPLETE", "UNSTABLE", "UNKNOWN",
})
_DISCLOSURE_QUERY_IDENTITY_KEYS = {
    "source_domain", "instrument_id", "issuer_ref", "knowledge_cutoff",
    "scope_ref", "start_at", "end_at", "document_types",
}
_SOURCE_CAPTURE_SUCCESS_STATUSES = frozenset({"RESPONSE_RECEIVED", "EMPTY_RESULT"})
_SOURCE_CAPTURE_STATUSES = frozenset({
    "RESPONSE_RECEIVED", "EMPTY_RESULT", "NETWORK_FAILURE", "UNSTABLE_PAGINATION",
    "MISSING_PAGE", "SOURCE_BYTES_MISSING", "ADAPTER_REJECTED",
})
_LEDGER_KEYS = {
    "schema_id", "provider_contract_id", "instrument_id", "issuer_ref",
    "complete_through", "revisions",
}
_LEDGER_REVISION_KEYS = {
    "document_id", "revision_id", "document_type", "published_at", "available_at",
    "time_precision", "supersedes_revision_id", "withdrawn_at", "content_sha256",
}


class DisclosureCoverageError(ValueError):
    """Stable validation error for disclosure coverage and source proof."""

    def __init__(self, code: str, location: str, message: str, *, source_capture_ref: str | None = None):
        self.code = code
        self.location = location
        self.message = message
        # A failed acquisition may retain a source-attempt receipt even though
        # it cannot produce a coverage result. Keep its reference discoverable
        # without conflating the failure with successful source evidence.
        self.source_capture_ref = source_capture_ref
        super().__init__(f"{code} at {location}: {message}")


def _fail(code: str, location: str, message: str) -> None:
    raise DisclosureCoverageError(code, location, message)


def _canonical_json(value: Any) -> str:
    _bounded_json_size(value, MAX_COVERAGE_JSON_BYTES)
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise DisclosureCoverageError("JSON_VALUE_INVALID", "value", "value is not canonical JSON") from exc


def _clone_json(value: Any, location: str) -> Any:
    try:
        encoded = _canonical_json(value)
        if len(encoded.encode("utf-8")) > MAX_COVERAGE_JSON_BYTES:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "canonical JSON exceeds the non-truncating envelope bound")
        return json.loads(encoded)
    except DisclosureCoverageError as exc:
        raise DisclosureCoverageError(exc.code, location, exc.message) from exc


def _utf8_size_bounded(value: str, limit: int, location: str) -> int:
    size = 0
    for character in value:
        try:
            size += len(character.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise DisclosureCoverageError("JSON_VALUE_INVALID", location, "string contains an invalid Unicode scalar") from exc
        if size > limit:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "string exceeds the non-truncating byte bound")
    return size


def _preflight_json_text(value: str, byte_limit: int, location: str) -> None:
    """Bound a persisted JSON receipt before json.loads materializes it."""
    _utf8_size_bounded(value, byte_limit, location)
    index = 0
    nodes = 0

    def whitespace() -> None:
        nonlocal index
        while index < len(value) and value[index] in " \t\r\n":
            index += 1

    def string_token() -> str:
        nonlocal index
        try:
            decoded, index = json.decoder.scanstring(value, index + 1, True)
            decoded_size = _utf8_size_bounded(decoded, MAX_JSON_STRING_BYTES, location)
        except (ValueError, UnicodeEncodeError) as exc:
            raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt contains an invalid JSON string") from exc
        if decoded_size > MAX_JSON_STRING_BYTES:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON string exceeds the structural byte bound")
        return decoded

    def parse_value(depth: int) -> None:
        nonlocal index, nodes
        whitespace()
        if depth > MAX_JSON_DEPTH:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON nesting exceeds the structural bound")
        if index >= len(value):
            raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt JSON is truncated")
        nodes += 1
        if nodes > MAX_JSON_NODES:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON node count exceeds the structural bound")
        character = value[index]
        if character == '"':
            string_token()
            return
        if character == "{":
            index += 1
            whitespace()
            if index < len(value) and value[index] == "}":
                index += 1
                return
            members = 0
            while True:
                whitespace()
                if index >= len(value) or value[index] != '"':
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt object key is invalid")
                string_token()
                members += 1
                if members > MAX_JSON_OBJECT_KEYS:
                    _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON object key count exceeds the structural bound")
                whitespace()
                if index >= len(value) or value[index] != ":":
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt object separator is invalid")
                index += 1
                parse_value(depth + 1)
                whitespace()
                if index >= len(value):
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt object is truncated")
                if value[index] == "}":
                    index += 1
                    return
                if value[index] != ",":
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt object delimiter is invalid")
                index += 1
        if character == "[":
            index += 1
            whitespace()
            if index < len(value) and value[index] == "]":
                index += 1
                return
            items = 0
            while True:
                parse_value(depth + 1)
                items += 1
                if items > MAX_JSON_ARRAY_ITEMS:
                    _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON array item count exceeds the structural bound")
                whitespace()
                if index >= len(value):
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt array is truncated")
                if value[index] == "]":
                    index += 1
                    return
                if value[index] != ",":
                    raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt array delimiter is invalid")
                index += 1
        for token in ("true", "false", "null"):
            if value.startswith(token, index):
                index += len(token)
                return
        number = _JSON_NUMBER_RE.match(value, index)
        if number is not None:
            if len(number.group(0)) > MAX_JSON_INTEGER_DIGITS:
                _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "JSON number exceeds the structural byte bound")
            index += len(number.group(0))
            return
        raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt JSON value is invalid")

    parse_value(0)
    whitespace()
    if index != len(value):
        raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", location, "receipt JSON has trailing data")


def _quoted_json_string_size(value: str, limit: int, location: str) -> int:
    size = 2  # opening and closing quote
    short_escapes = {"\b", "\t", "\n", "\f", "\r"}
    for character in value:
        codepoint = ord(character)
        if character in {'"', "\\"} or character in short_escapes:
            size += 2
        elif codepoint < 0x20:
            size += 6  # \u00XX
        else:
            try:
                size += len(character.encode("utf-8"))
            except UnicodeEncodeError as exc:
                raise DisclosureCoverageError("JSON_VALUE_INVALID", location, "string contains an invalid Unicode scalar") from exc
        if size > limit:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "string exceeds the non-truncating byte bound")
    return size


def _bounded_json_size(value: Any, limit: int, location: str = "value") -> int:
    """Measure canonical JSON output without materializing it.

    The preflight counts repeated aliases every time they would serialize but
    memoizes their individual size, so a shared multi-megabyte string repeated
    thousands of times is rejected without constructing the expanded JSON.
    """
    active: set[int] = set()
    memo: dict[int, tuple[int, int]] = {}
    node_count = 0

    def visit(item: Any, depth: int, path: str) -> int:
        nonlocal node_count
        if depth > MAX_JSON_DEPTH:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "JSON nesting exceeds the structural bound")
        node_count += 1
        if node_count > MAX_JSON_NODES:
            _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "JSON node count exceeds the structural bound")
        item_type = type(item)
        if item is None:
            return 4
        if item_type is bool:
            return 4 if item else 5
        if item_type is str:
            identity = id(item)
            cached = memo.get(identity)
            if cached is not None:
                size, cached_nodes = cached
                node_count += cached_nodes - 1
                if node_count > MAX_JSON_NODES:
                    _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "expanded JSON node count exceeds the structural bound")
                return size
            size = _quoted_json_string_size(item, min(limit, MAX_JSON_STRING_BYTES + 2), path)
            memo[identity] = (size, 1)
            return size
        if item_type is int:
            bits = item.bit_length()
            estimated_digits = (bits * 30_103) // 100_000 + 1
            if estimated_digits + int(item < 0) > min(limit, MAX_JSON_INTEGER_DIGITS):
                _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "integer exceeds the bounded canonical number size")
            return len(str(item))
        if item_type is float:
            if not (item == item and item not in {float("inf"), float("-inf")}):
                _fail("JSON_VALUE_INVALID", path, "non-finite numbers are not canonical JSON")
            return len(repr(item))
        if item_type not in {dict, list, tuple}:
            _fail("JSON_VALUE_INVALID", path, "only exact JSON container and scalar types are accepted")
        identity = id(item)
        if identity in active:
            _fail("JSON_VALUE_INVALID", path, "cyclic JSON value")
        cached = memo.get(identity)
        if cached is not None:
            size, cached_nodes = cached
            node_count += cached_nodes - 1
            if node_count > MAX_JSON_NODES:
                _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "expanded JSON node count exceeds the structural bound")
            return size
        active.add(identity)
        initial_node_count = node_count
        try:
            if item_type is dict:
                if len(item) > MAX_JSON_OBJECT_KEYS:
                    _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "object key count exceeds the structural bound")
                if any(type(key) is not str for key in item):
                    _fail("JSON_VALUE_INVALID", path, "JSON object keys must be strings")
                total = 2
                for index, key in enumerate(sorted(item)):
                    if index:
                        total += 1
                    total += _quoted_json_string_size(key, min(limit, MAX_JSON_STRING_BYTES + 2), f"{path}.<key>") + 1
                    total += visit(item[key], depth + 1, f"{path}.{key}")
                    if total > limit:
                        _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "canonical JSON exceeds the non-truncating byte bound")
            else:
                if len(item) > MAX_JSON_ARRAY_ITEMS:
                    _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "array item count exceeds the structural bound")
                total = 2
                for index, child in enumerate(item):
                    if index:
                        total += 1
                    total += visit(child, depth + 1, f"{path}[{index}]")
                    if total > limit:
                        _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", path, "canonical JSON exceeds the non-truncating byte bound")
            memo[identity] = (total, node_count - initial_node_count + 1)
            return total
        finally:
            active.remove(identity)

    result = visit(value, 0, location)
    if result > limit:
        _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", location, "canonical JSON exceeds the non-truncating byte bound")
    return result


def _sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _object(value: Any, location: str) -> dict[str, Any]:
    if type(value) is not dict:
        _fail("STRUCTURE_INVALID", location, "expected a JSON object")
    return value


def _exact_keys(value: Mapping[str, Any], expected: set[str], location: str) -> None:
    missing = expected - set(value)
    unknown = set(value) - expected
    if missing or unknown:
        _fail("STRUCTURE_INVALID", location, f"missing={sorted(missing)} unknown={sorted(unknown)}")


def _string(value: Any, location: str, *, nonempty: bool = True) -> str:
    if not isinstance(value, str) or (nonempty and not value.strip()):
        _fail("STRING_INVALID", location, "expected a non-empty string" if nonempty else "expected a string")
    return value


def _strict_int(value: Any, location: str, *, minimum: int = 0) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value < minimum:
        _fail("INTEGER_INVALID", location, f"expected integer >= {minimum}")
    return value


def _digest(value: Any, location: str) -> str:
    if not isinstance(value, str) or _DIGEST_RE.fullmatch(value) is None:
        _fail("DIGEST_INVALID", location, "expected lowercase SHA-256")
    return value


def _instant(value: Any, location: str) -> datetime:
    if not isinstance(value, str):
        _fail("INSTANT_INVALID", location, "expected an ISO instant with offset")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise DisclosureCoverageError("INSTANT_INVALID", location, "expected an ISO instant with offset") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        _fail("INSTANT_INVALID", location, "explicit UTC offset is required")
    return parsed


def _reference(value: Any, location: str) -> str:
    if not isinstance(value, str) or _OPAQUE_REF_RE.fullmatch(value) is None or ".." in value or "\\" in value:
        _fail("REFERENCE_INVALID", location, "expected a safe opaque evidence reference")
    if value.startswith("/") or re.match(r"^[A-Za-z]:", value) or "://" in value:
        _fail("REFERENCE_INVALID", location, "paths and URLs are not evidence references")
    return value


def _artifact_reference(value: Any, contract_id: str, location: str) -> str:
    ref = _reference(value, location)
    local = _CONTENT_REF_RE.fullmatch(ref)
    if local:
        return ref
    publisher = _PUBLISHER_REF_RE.fullmatch(ref)
    if publisher and publisher.group(1) == contract_id:
        return ref
    _fail("REFERENCE_INVALID", location, "artifact reference is outside the protected content or registered publisher namespace")


def _parse_artifact_digest(ref: str) -> str | None:
    match = _CONTENT_REF_RE.fullmatch(ref)
    return match.group(1) if match else None


def _valid_https_url(value: Any, location: str) -> str:
    text = _string(value, location)
    try:
        parsed = urlparse(text)
    except ValueError as exc:
        raise DisclosureCoverageError("SOURCE_URL_INVALID", location, "invalid source URL") from exc
    if parsed.scheme != "https" or not parsed.hostname or parsed.username or parsed.password or parsed.query or parsed.fragment:
        _fail("SOURCE_URL_INVALID", location, "source URL must be a public HTTPS provenance URL without credentials/query/fragment")
    return text


def _same_instant(left: str, right: str) -> bool:
    return _instant(left, "time.left") == _instant(right, "time.right")


def _query_identity(
    *, instrument_id: str, issuer_ref: str, knowledge_cutoff: str, scope_ref: str,
    start_at: str, end_at: str, document_types: Sequence[str],
) -> dict[str, Any]:
    return {
        "source_domain": DISCLOSURE_DOMAIN,
        "instrument_id": instrument_id,
        "issuer_ref": issuer_ref,
        "knowledge_cutoff": knowledge_cutoff,
        "scope_ref": scope_ref,
        "start_at": start_at,
        "end_at": end_at,
        "document_types": list(document_types),
    }


def _query_digest(identity: Mapping[str, Any]) -> str:
    return _sha256_text(_canonical_json(identity))


@dataclass(frozen=True)
class DisclosureCoverageRequest:
    instrument_id: str
    issuer_ref: str
    knowledge_cutoff: str
    scope_ref: str
    start_at: str
    end_at: str
    document_types: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.instrument_id, str) or _INSTRUMENT_RE.fullmatch(self.instrument_id) is None:
            raise DisclosureCoverageError("INSTRUMENT_INVALID", "request.instrument_id", "expected canonical CN.SH/SZ/BJ security ID")
        _reference(self.issuer_ref, "request.issuer_ref")
        _reference(self.scope_ref, "request.scope_ref")
        cutoff = _instant(self.knowledge_cutoff, "request.knowledge_cutoff")
        start, end = _instant(self.start_at, "request.start_at"), _instant(self.end_at, "request.end_at")
        if start >= end or end > cutoff:
            _fail("QUERY_WINDOW_INVALID", "request", "query interval must be ordered and end no later than cutoff")
        if type(self.document_types) is not tuple or not self.document_types:
            _fail("DOCUMENT_TYPES_INVALID", "request.document_types", "expected a non-empty tuple")
        normalized = tuple(_string(item, "request.document_types[]").strip() for item in self.document_types)
        if tuple(sorted(set(normalized))) != normalized:
            _fail("DOCUMENT_TYPES_INVALID", "request.document_types", "document types must be unique and sorted")

    def query_identity(self) -> dict[str, Any]:
        return _query_identity(
            instrument_id=self.instrument_id,
            issuer_ref=self.issuer_ref,
            knowledge_cutoff=self.knowledge_cutoff,
            scope_ref=self.scope_ref,
            start_at=self.start_at,
            end_at=self.end_at,
            document_types=self.document_types,
        )


@dataclass(frozen=True)
class ProviderDisclosureBatch:
    """Adapter result; none of its status/closure claims are trusted directly."""

    source_as_of: str
    records: tuple[Mapping[str, Any], ...]
    page_receipt_refs: tuple[str, ...]
    issuer_mapping_receipt_ref: str
    rights_receipt_ref: str
    revision_ledger_ref: str | None = None
    revision_ledger_receipt_ref: str | None = None
    source_capture_ref: str | None = None


class EquityDisclosureProvider(Protocol):
    def fetch_disclosures(self, request: DisclosureCoverageRequest) -> ProviderDisclosureBatch: ...


@dataclass(frozen=True)
class DisclosureEvidenceReceipt:
    """Immutable record returned by the registered durable evidence reader."""

    reference: str
    provider_contract_id: str
    kind: str
    payload_json: str
    payload_sha256: str

    @classmethod
    def from_payload(
        cls, reference: str, provider_contract_id: str, kind: str, payload: Mapping[str, Any]
    ) -> "DisclosureEvidenceReceipt":
        payload_json = _canonical_json(payload)
        return cls(reference, provider_contract_id, kind, payload_json, _sha256_text(payload_json))

    def payload(self) -> dict[str, Any]:
        _reference(self.reference, "receipt.reference")
        if not isinstance(self.payload_json, str):
            _fail("SOURCE_RECEIPT_DIGEST_INVALID", "receipt", "receipt payload digest mismatch")
        try:
            _preflight_json_text(self.payload_json, MAX_COVERAGE_JSON_BYTES, "receipt.payload")
        except DisclosureCoverageError as exc:
            code = "SOURCE_RECEIPT_LIMIT_EXCEEDED" if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED" else exc.code
            raise DisclosureCoverageError(code, "receipt.payload", exc.message) from exc
        if _sha256_text(self.payload_json) != self.payload_sha256:
            _fail("SOURCE_RECEIPT_DIGEST_INVALID", "receipt", "receipt payload digest mismatch")
        try:
            payload = json.loads(self.payload_json)
        except (TypeError, ValueError, RecursionError) as exc:
            raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", "receipt", "receipt payload is not JSON") from exc
        payload = _object(payload, "receipt.payload")
        if _canonical_json(payload) != self.payload_json:
            _fail("SOURCE_RECEIPT_INVALID", "receipt.payload", "receipt payload is not canonical JSON")
        return payload


def _cold_json_object(raw: bytes, location: str) -> tuple[str, dict[str, Any]]:
    """Decode one bounded, duplicate-free canonical JSON object from a cold cut."""
    if type(raw) is not bytes or len(raw) > MAX_COVERAGE_JSON_BYTES:
        _fail("DISCLOSURE_ARCHIVE_COLD_OBJECT_LIMIT_EXCEEDED", location, "JSON object exceeds its non-truncating byte bound")
    try:
        text = raw.decode("utf-8")
        _preflight_json_text(text, MAX_COVERAGE_JSON_BYTES, location)
    except (UnicodeDecodeError, DisclosureCoverageError) as exc:
        raise DisclosureCoverageError("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "cold JSON is not bounded UTF-8") from exc

    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value: dict[str, Any] = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON object key")
            value[key] = item
        return value

    try:
        value = json.loads(text, object_pairs_hook=reject_duplicate_keys)
        value = _object(value, location)
        if _canonical_json(value) != text:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "cold JSON is not canonical")
    except DisclosureCoverageError:
        raise
    except (TypeError, ValueError, RecursionError) as exc:
        raise DisclosureCoverageError("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "cold JSON object is invalid") from exc
    return text, value


def _cold_artifact_pair(
    reference: Any,
    expected_sha256: Any,
    *,
    location: str,
    artifact_refs: set[str],
    artifact_size_limits: dict[str, int],
    required: bool,
    max_bytes: int = MAX_DISCLOSURE_ARTIFACT_BYTES,
) -> None:
    if reference is None and expected_sha256 is None and not required:
        return
    match = _CONTENT_REF_RE.fullmatch(reference) if type(reference) is str else None
    if (
        match is None
        or type(expected_sha256) is not str
        or _DIGEST_RE.fullmatch(expected_sha256) is None
        or match.group(1) != expected_sha256
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "artifact reference and digest pair is invalid")
    digest_value = match.group(1)
    artifact_refs.add(digest_value)
    previous_limit = artifact_size_limits.get(digest_value)
    artifact_size_limits[digest_value] = min(previous_limit, max_bytes) if previous_limit is not None else max_bytes


def _cold_receipt_reference(
    reference: Any, *, expected_kind: str, location: str, receipt_refs: dict[str, str],
) -> None:
    match = re.fullmatch(r"disclosure-evidence:sha256:([0-9a-f]{64})", reference) if type(reference) is str else None
    if match is None:
        _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "local receipt reference is invalid")
    digest_value = match.group(1)
    prior = receipt_refs.get(digest_value)
    if prior is not None and prior != expected_kind:
        _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", location, "receipt reference is used with conflicting expected kinds")
    receipt_refs[digest_value] = expected_kind


def _cold_query_identity(value: Any, location: str) -> None:
    identity = _object(value, location)
    _exact_keys(identity, _DISCLOSURE_QUERY_IDENTITY_KEYS, location)


def _cold_validate_unqualified_attempt(
    payload: dict[str, Any], *, artifact_refs: set[str], artifact_size_limits: dict[str, int],
) -> dict[str, Any]:
    _exact_keys(payload, _UNQUALIFIED_SOURCE_ATTEMPT_KEYS, "archive.attempt")
    if payload.get("schema_id") != "AQN-CNINFO-UNQUALIFIED-SOURCE-ATTEMPT/1":
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.schema_id", "unsupported source observation schema")
    if payload.get("attempt_status") not in _UNQUALIFIED_ATTEMPT_STATUSES:
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.attempt_status", "attempt status is unsupported")
    if payload.get("pagination_observation") not in _UNQUALIFIED_PAGINATION_OBSERVATIONS:
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.pagination_observation", "pagination observation is unsupported")
    if payload.get("qualification") != "NOT_ESTABLISHED" or any(
        payload.get(name) != "UNKNOWN"
        for name in ("rights_status", "stable_view_status", "revision_status", "retraction_status")
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt", "unqualified source semantics were changed")
    observed_at = payload.get("observed_at")
    observed = _instant(observed_at, "archive.attempt.observed_at")
    if observed.isoformat() != observed_at:
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.observed_at", "observation time is not canonical")
    _cold_query_identity(payload.get("query_identity"), "archive.attempt.query_identity")

    frontend = _object(payload.get("frontend"), "archive.attempt.frontend")
    _exact_keys(frontend, _UNQUALIFIED_SOURCE_ATTEMPT_FRONTEND_KEYS, "archive.attempt.frontend")
    if (
        frontend.get("reference_url") != "https://www.cninfo.com.cn/new/disclosure/stock"
        or frontend.get("api_contract_status") != "UNPUBLISHED_FRONTEND_OBSERVATION"
        or (frontend.get("bundle_version") is not None and (
            type(frontend.get("bundle_version")) is not str
            or re.fullmatch(r"[0-9]{14}", frontend["bundle_version"]) is None
        ))
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.frontend", "frontend observation identity is invalid")

    anomalies = payload.get("anomalies")
    if type(anomalies) is not list or len(anomalies) > 32 or any(
        type(value) is not str or re.fullmatch(r"[A-Z0-9_]{1,80}", value) is None for value in anomalies
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.anomalies", "anomaly list is invalid")
    reported_total = payload.get("reported_total")
    if reported_total is not None and (type(reported_total) is not int or reported_total < 0):
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.reported_total", "reported total is invalid")
    record_ids = payload.get("record_ids")
    if type(record_ids) is not list or len(record_ids) > MAX_RECORDS_PER_COVERAGE or any(
        type(value) is not str or not value or len(value.encode("utf-8")) > 256 for value in record_ids
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.record_ids", "observed record identities are invalid")

    captures = payload.get("captures")
    if type(captures) is not list or not captures or len(captures) > MAX_PAGES_PER_COVERAGE + 1:
        _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", "archive.attempt.captures", "capture list is empty or oversized")
    for index, raw_capture in enumerate(captures):
        location = f"archive.attempt.captures[{index}]"
        capture = _object(raw_capture, location)
        _exact_keys(capture, _UNQUALIFIED_SOURCE_ATTEMPT_CAPTURE_KEYS, location)
        role = capture.get("role")
        if role not in {"ISSUER_PAGE", "ANNOUNCEMENT_PAGE"}:
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.role", "capture role is unsupported")
        url = capture.get("url")
        if type(url) is not str or len(url) > 2048:
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.url", "capture URL is invalid")
        try:
            parsed_url = urlparse(url)
        except ValueError as exc:
            raise DisclosureCoverageError("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.url", "capture URL is invalid") from exc
        try:
            port = parsed_url.port
        except ValueError as exc:
            raise DisclosureCoverageError("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.url", "capture URL port is invalid") from exc
        expected_path = "/new/disclosure/stock" if role == "ISSUER_PAGE" else "/new/hisAnnouncement/query"
        expected_method = "GET" if role == "ISSUER_PAGE" else "POST"
        expected_encoding = "GET_URL_UTF8" if role == "ISSUER_PAGE" else "FORM_URLENCODED_UTF8"
        if (
            parsed_url.scheme != "https" or parsed_url.hostname != "www.cninfo.com.cn"
            or parsed_url.username or parsed_url.password or port not in (None, 443)
            or parsed_url.path != expected_path
            or capture.get("method") != expected_method
            or capture.get("request_encoding") != expected_encoding
        ):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", location, "capture route or request identity is invalid")
        _cold_artifact_pair(
            capture.get("request_ref"), capture.get("request_sha256"), location=f"{location}.request_ref",
            artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits,
            required=True, max_bytes=256 * 1024,
        )
        _cold_artifact_pair(
            capture.get("response_ref"), capture.get("response_sha256"), location=f"{location}.response_ref",
            artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits,
            required=False, max_bytes=MAX_DISCLOSURE_ARTIFACT_BYTES,
        )
        status = capture.get("http_status")
        content_type = capture.get("content_type")
        page_number = capture.get("page_number")
        capture_total = capture.get("reported_total")
        capture_ids = capture.get("record_ids")
        if status is not None and (type(status) is not int or not 100 <= status <= 599):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.http_status", "HTTP status is invalid")
        if content_type is not None and (type(content_type) is not str or len(content_type.encode("utf-8")) > 256):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.content_type", "content type is invalid")
        if page_number is not None and (type(page_number) is not int or not 1 <= page_number <= MAX_PAGES_PER_COVERAGE):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.page_number", "page number is invalid")
        if capture_total is not None and (type(capture_total) is not int or capture_total < 0):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.reported_total", "page total is invalid")
        if type(capture_ids) is not list or len(capture_ids) > MAX_RECORDS_PER_COVERAGE or any(
            type(value) is not str or not value or len(value.encode("utf-8")) > 256 for value in capture_ids
        ):
            _fail("DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID", f"{location}.record_ids", "page identities are invalid")
    return {
        "attempt_status": payload["attempt_status"],
        "pagination_observation": payload["pagination_observation"],
        "capture_count": len(captures),
    }


def _cold_collect_receipt_refs(
    kind: str,
    payload: dict[str, Any],
    *,
    artifact_refs: set[str],
    artifact_size_limits: dict[str, int],
    receipt_refs: dict[str, str],
) -> dict[str, Any] | None:
    if kind == "UNQUALIFIED_DOCUMENT_OBSERVATION":
        from aq_next.data.cninfo_public_documents import (
            MAX_DOCUMENT_BYTES, MAX_TEXT_BYTES, validate_document_payload,
        )
        validate_document_payload(payload)
        _cold_receipt_reference(
            payload["notice_receipt_ref"], expected_kind="UNQUALIFIED_SOURCE_ATTEMPT",
            location="archive.document.notice_receipt_ref", receipt_refs=receipt_refs,
        )
        for row in payload["documents"]:
            _cold_artifact_pair(
                row["response_ref"], row["response_sha256"], location="archive.document.metadata_response",
                artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits,
                required=True, max_bytes=4 * 1024 * 1024,
            )
            for prefix, limit in (("raw", MAX_DOCUMENT_BYTES), ("text", MAX_TEXT_BYTES)):
                _cold_artifact_pair(
                    row[prefix + "_ref"], row[prefix + "_sha256"], location="archive.document." + prefix,
                    artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits,
                    required=False, max_bytes=limit,
                )
        return None
    if kind == "UNQUALIFIED_SOURCE_ATTEMPT":
        return _cold_validate_unqualified_attempt(
            payload, artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits,
        )

    expected_keys = {
        "ACQUISITION": _ACQUISITION_RECEIPT_KEYS,
        "ISSUER_MAPPING": _ISSUER_RECEIPT_KEYS,
        "RIGHTS": _RIGHTS_RECEIPT_KEYS,
        "RIGHTS_BASIS": {"basis_id", "permitted_uses", "limitations"},
        "QUERY_PAGE": _PAGE_RECEIPT_KEYS,
        "REVISION_LEDGER": _REVISION_RECEIPT_KEYS,
        "SOURCE_CAPTURE": _SOURCE_CAPTURE_KEYS,
    }[kind]
    _exact_keys(payload, expected_keys, f"archive.receipt.{kind}")
    if kind != "RIGHTS_BASIS" and (
        type(payload.get("query_digest")) is not str or _DIGEST_RE.fullmatch(payload["query_digest"]) is None
    ):
        _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", f"archive.receipt.{kind}.query_digest", "query digest is invalid")

    if kind == "RIGHTS":
        basis_refs = payload.get("basis_refs")
        if type(basis_refs) is not list or len(basis_refs) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.RIGHTS.basis_refs", "rights basis reference list is invalid")
        for index, reference in enumerate(basis_refs):
            _cold_receipt_reference(reference, expected_kind="RIGHTS_BASIS", location=f"archive.receipt.RIGHTS.basis_refs[{index}]", receipt_refs=receipt_refs)
    elif kind == "REVISION_LEDGER":
        if type(payload.get("ledger_sha256")) is not str or _DIGEST_RE.fullmatch(payload["ledger_sha256"]) is None:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.REVISION_LEDGER.ledger_sha256", "revision ledger digest is invalid")
        _cold_artifact_pair(
            payload.get("ledger_ref"), payload.get("ledger_sha256"), location="archive.receipt.REVISION_LEDGER.ledger_ref",
            artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits, required=True,
        )
    elif kind == "SOURCE_CAPTURE":
        if payload.get("schema_id") != DISCLOSURE_SOURCE_CAPTURE_SCHEMA:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.SOURCE_CAPTURE.schema_id", "source capture schema is invalid")
        if payload.get("capture_status") not in _SOURCE_CAPTURE_STATUSES or any(
            payload.get(name) != "UNKNOWN" for name in ("rights_status", "revision_status", "retraction_status")
        ):
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.SOURCE_CAPTURE", "source capture status or qualification facts are invalid")
        _cold_query_identity(payload.get("query_identity"), "archive.receipt.SOURCE_CAPTURE.query_identity")
        _cold_artifact_pair(
            payload.get("request_ref"), payload.get("request_sha256"), location="archive.receipt.SOURCE_CAPTURE.request_ref",
            artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits, required=False, max_bytes=256 * 1024,
        )
        pages = payload.get("pages")
        documents = payload.get("documents")
        source_times = payload.get("source_times")
        if type(pages) is not list or len(pages) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.SOURCE_CAPTURE.pages", "source capture pages are invalid")
        if type(documents) is not list or len(documents) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.SOURCE_CAPTURE.documents", "source capture documents are invalid")
        time_keys = {
            "document_id", "published_at", "available_at", "time_precision",
            "upstream_updated_at", "supersedes_revision_id", "withdrawn_at",
        }
        if type(source_times) is not list or len(source_times) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", "archive.receipt.SOURCE_CAPTURE.source_times", "source time rows are invalid")
        for index, row in enumerate(source_times):
            _exact_keys(_object(row, f"archive.receipt.SOURCE_CAPTURE.source_times[{index}]"), time_keys, f"archive.receipt.SOURCE_CAPTURE.source_times[{index}]")
        page_keys = {
            "page_number", "page_receipt_ref", "request_ref", "request_sha256",
            "response_ref", "response_sha256", "cursor_in", "cursor_out",
            "stable_view_ref", "source_as_of", "record_ids",
        }
        for index, raw_page in enumerate(pages):
            location = f"archive.receipt.SOURCE_CAPTURE.pages[{index}]"
            page = _object(raw_page, location)
            _exact_keys(page, page_keys, location)
            _cold_receipt_reference(page.get("page_receipt_ref"), expected_kind="QUERY_PAGE", location=f"{location}.page_receipt_ref", receipt_refs=receipt_refs)
            _cold_artifact_pair(
                page.get("request_ref"), page.get("request_sha256"), location=f"{location}.request_ref",
                artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits, required=True, max_bytes=256 * 1024,
            )
            _cold_artifact_pair(
                page.get("response_ref"), page.get("response_sha256"), location=f"{location}.response_ref",
                artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits, required=True,
            )
        for index, raw_document in enumerate(documents):
            location = f"archive.receipt.SOURCE_CAPTURE.documents[{index}]"
            document = _object(raw_document, location)
            _exact_keys(document, _SOURCE_CAPTURE_DOCUMENT_KEYS, location)
            _cold_artifact_pair(
                document.get("content_ref"), document.get("content_sha256"), location=f"{location}.content_ref",
                artifact_refs=artifact_refs, artifact_size_limits=artifact_size_limits, required=True,
            )
    return None


def _cold_inventory_kind(relative_path: str) -> tuple[str, str] | None:
    if type(relative_path) is not str or "\\" in relative_path:
        return None
    parts = relative_path.split("/")
    if len(parts) != 4 or parts[:2] != ["imports", "disclosures"]:
        return None
    if parts[2] == "artifacts" and _DIGEST_RE.fullmatch(parts[3]) is not None:
        return "ARTIFACT", parts[3]
    match = re.fullmatch(r"([0-9a-f]{64})\.json", parts[3]) if parts[2] == "receipts" else None
    return ("RECEIPT", match.group(1)) if match is not None else None


def _inspect_disclosure_v8_cold_copy(
    *, relative_paths: tuple[str, ...], declared_lengths: dict[str, int],
    read_relative: Callable[[str], bytes | None],
) -> dict[str, Any]:
    """Inspect the V8 copied disclosure namespace without opening a live owner store."""
    if type(relative_paths) is not tuple or type(declared_lengths) is not dict or not callable(read_relative):
        raise TypeError("exact V8 disclosure cold-copy inputs are required")
    error_code: str | None = None
    artifacts: dict[str, str] = {}
    receipts: dict[str, str] = {}
    seen_paths: set[str] = set()
    if any(type(relative) is not str for relative in relative_paths):
        error_code = "DISCLOSURE_ARCHIVE_COLD_NAMESPACE_INVALID"
    elif len(relative_paths) != len(set(relative_paths)):
        error_code = "DISCLOSURE_ARCHIVE_COLD_NAMESPACE_INVALID"
    for relative in relative_paths:
        classified = _cold_inventory_kind(relative)
        if classified is None:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_NAMESPACE_INVALID"
            continue
        object_kind, object_digest = classified
        target = artifacts if object_kind == "ARTIFACT" else receipts
        if object_digest in target:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_NAMESPACE_INVALID"
        target[object_digest] = relative
        seen_paths.add(relative)
    if set(declared_lengths) != seen_paths:
        error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_DECLARED_LENGTH_INVALID"
    for relative in seen_paths:
        size = declared_lengths.get(relative)
        if type(size) is not int or size < 0:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_DECLARED_LENGTH_INVALID"

    artifact_size_by_digest: dict[str, int] = {}
    verified_artifacts: set[str] = set()
    for object_digest, relative in sorted(artifacts.items()):
        try:
            raw = read_relative(relative)
        except Exception:
            raw = None
        declared = declared_lengths.get(relative)
        if type(raw) is not bytes:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_OBJECT_MISSING"
        elif type(declared) is not int or len(raw) != declared:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_DECLARED_LENGTH_MISMATCH"
        elif len(raw) > MAX_DISCLOSURE_ARTIFACT_BYTES:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_OBJECT_LIMIT_EXCEEDED"
        elif _sha256_bytes(raw) != object_digest:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_HASH_MISMATCH"
        else:
            artifact_size_by_digest[object_digest] = len(raw)
            verified_artifacts.add(object_digest)

    artifact_refs: set[str] = set()
    artifact_size_limits: dict[str, int] = {}
    receipt_refs: dict[str, str] = {}
    provider_ids: set[str] = set()
    receipt_kind_counts: dict[str, int] = {}
    attempt_observations: list[dict[str, Any]] = []
    verified_receipts: dict[str, tuple[str, dict[str, Any]]] = {}
    for object_digest, relative in sorted(receipts.items()):
        try:
            raw = read_relative(relative)
        except Exception:
            raw = None
        declared = declared_lengths.get(relative)
        if type(raw) is not bytes:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_OBJECT_MISSING"
            continue
        if type(declared) is not int or len(raw) != declared:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_DECLARED_LENGTH_MISMATCH"
            continue
        if len(raw) > MAX_COVERAGE_JSON_BYTES:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_OBJECT_LIMIT_EXCEEDED"
            continue
        if _sha256_bytes(raw) != object_digest:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_HASH_MISMATCH"
            continue
        try:
            envelope_text, envelope = _cold_json_object(raw, f"archive.receipts[{object_digest}]")
            _exact_keys(envelope, {"schema_id", "provider_contract_id", "kind", "payload_json", "payload_sha256"}, f"archive.receipts[{object_digest}]")
            provider_id = envelope.get("provider_contract_id")
            kind = envelope.get("kind")
            payload_text = envelope.get("payload_json")
            payload_sha = envelope.get("payload_sha256")
            if (
                envelope_text != _canonical_json(envelope)
                or envelope.get("schema_id") != DISCLOSURE_EVIDENCE_OBJECT_SCHEMA
                or type(provider_id) is not str or not provider_id.strip() or len(provider_id) > 256
                or type(kind) is not str
            ):
                _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", f"archive.receipts[{object_digest}]", "receipt envelope fields are invalid")
            if kind not in _DISCLOSURE_COLD_RECEIPT_KINDS:
                _fail("DISCLOSURE_ARCHIVE_COLD_UNKNOWN_KIND", f"archive.receipts[{object_digest}].kind", "receipt kind is outside the V8 source archive contract")
            if (
                type(payload_text) is not str
                or type(payload_sha) is not str or _DIGEST_RE.fullmatch(payload_sha) is None
                or _sha256_text(payload_text) != payload_sha
            ):
                _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", f"archive.receipts[{object_digest}]", "receipt payload hash is invalid")
            payload_raw = payload_text.encode("utf-8")
            _, payload = _cold_json_object(payload_raw, f"archive.receipts[{object_digest}].payload")
            if _canonical_json(payload) != payload_text:
                _fail("DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID", f"archive.receipts[{object_digest}].payload", "receipt payload is not canonical")
            observation = _cold_collect_receipt_refs(
                kind, payload, artifact_refs=artifact_refs,
                artifact_size_limits=artifact_size_limits, receipt_refs=receipt_refs,
            )
            provider_ids.add(provider_id)
            verified_receipts[object_digest] = (kind, payload)
            receipt_kind_counts[kind] = receipt_kind_counts.get(kind, 0) + 1
            if observation is not None:
                attempt_observations.append({
                    "receipt_ref": f"disclosure-evidence:sha256:{object_digest}", **observation,
                })
        except DisclosureCoverageError as exc:
            if exc.code.startswith("DISCLOSURE_ARCHIVE_COLD_"):
                cold_code = exc.code
            elif ".attempt" in exc.location:
                cold_code = "DISCLOSURE_ARCHIVE_COLD_ATTEMPT_INVALID"
            else:
                cold_code = "DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID"
            error_code = error_code or cold_code
        except (TypeError, ValueError, UnicodeError, RecursionError):
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_RECEIPT_INVALID"

    for object_digest, max_bytes in artifact_size_limits.items():
        size = artifact_size_by_digest.get(object_digest)
        if size is not None and size > max_bytes:
            error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_ARTIFACT_LENGTH_INVALID"
    missing_artifact_count = len(artifact_refs - verified_artifacts)
    if missing_artifact_count:
        error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_ARTIFACT_MISSING"
    missing_receipts = {
        digest_value for digest_value in receipt_refs
        if digest_value not in verified_receipts
    }
    if missing_receipts:
        error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_RECEIPT_MISSING"
    if any(
        digest_value in verified_receipts
        and verified_receipts[digest_value][0] != expected_kind
        for digest_value, expected_kind in receipt_refs.items()
    ):
        error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_RECEIPT_KIND_MISMATCH"
    unreferenced_artifact_count = len(verified_artifacts - artifact_refs)
    if unreferenced_artifact_count:
        error_code = error_code or "DISCLOSURE_ARCHIVE_COLD_ARTIFACT_UNREFERENCED"
    attempt_observations.sort(key=lambda row: row["receipt_ref"])
    facts = {
        "artifact_count": len(artifacts),
        "receipt_count": len(receipts),
        "declared_length_count": len(seen_paths & set(declared_lengths)),
        "referenced_artifact_count": len(artifact_refs),
        "missing_artifact_count": missing_artifact_count,
        "unreferenced_artifact_count": unreferenced_artifact_count,
        "referenced_receipt_count": len(receipt_refs),
        "missing_receipt_count": len(missing_receipts),
        "provider_contract_ids": sorted(provider_ids),
        "receipt_kind_counts": dict(sorted(receipt_kind_counts.items())),
        "unqualified_source_attempt_count": len(attempt_observations),
        "unqualified_source_attempts": attempt_observations,
        "qualification": "NOT_GRANTED",
        "rights_status": "UNKNOWN",
        "stable_view_status": "UNKNOWN",
        "revision_status": "UNKNOWN",
        "retraction_status": "UNKNOWN",
        "structural_validation_only": True,
    }
    return {
        "validator_id": "SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy/1",
        "result": "FAIL" if error_code else "PASS",
        "detail_code": error_code,
        "facts": facts,
    }


class SnapshotDisclosureEvidenceArchive:
    """Durable disclosure receipt/artifact owner over the original SnapshotStore.

    The archive has no SQLite schema of its own. It stores content-addressed
    artifacts and canonical receipt envelopes in SnapshotStore's fixed
    ``disclosures`` namespace under the same ProfileLease.
    """

    def __init__(self, snapshot_store: object, *, provider_contract_id: str):
        from aq_next.data.snapshots import SnapshotStore

        if type(snapshot_store) is not SnapshotStore:
            _fail("DISCLOSURE_ARCHIVE_STORE_INVALID", "archive.snapshot_store", "the exact original SnapshotStore is required")
        self._snapshot_store = snapshot_store
        self._provider_contract_id = _string(provider_contract_id, "archive.provider_contract_id")

    @property
    def provider_contract_id(self) -> str:
        return self._provider_contract_id

    @staticmethod
    def inspect_v8_cold_copy(
        *,
        relative_paths: tuple[str, ...],
        declared_lengths: dict[str, int],
        read_relative: Callable[[str], bytes | None],
    ) -> dict[str, Any]:
        """Inspect copied V8 disclosure objects without opening SnapshotStore.

        `relative_paths` must contain only manifest-listed archive rows and
        `declared_lengths` must bind each such path to the manifest byte count.
        The callback reads only the already-copied bundle. A PASS means storage
        structure and local references were verified; it never grants rights,
        source completeness, NEWS qualification, or NO_EVENT.
        """
        report = _inspect_disclosure_v8_cold_copy(
            relative_paths=relative_paths,
            declared_lengths=declared_lengths,
            read_relative=read_relative,
        )
        if report["result"] == "PASS" and report["facts"]["receipt_kind_counts"].get("UNQUALIFIED_DOCUMENT_OBSERVATION"):
            from aq_next.data.cninfo_public_documents import validate_cold_document_closure
            try:
                validate_cold_document_closure(relative_paths, read_relative)
            except (DisclosureCoverageError, TypeError, ValueError, KeyError, UnicodeError):
                report["result"] = "FAIL"
                report["detail_code"] = "DISCLOSURE_ARCHIVE_COLD_DOCUMENT_INVALID"
        return report

    def put_artifact(self, raw_bytes: bytes) -> str:
        if type(raw_bytes) is not bytes:
            _fail("SOURCE_ARTIFACT_INVALID", "archive.artifact", "artifact must be exact bytes")
        try:
            return self._snapshot_store.store_disclosure_artifact(raw_bytes)
        except Exception as exc:
            if isinstance(exc, DisclosureCoverageError):
                raise
            raise DisclosureCoverageError("SOURCE_ARTIFACT_NOT_READY", "archive.artifact", "SnapshotStore could not persist the immutable artifact") from exc

    def read_artifact(self, reference: str, expected_sha256: str) -> bytes | None:
        try:
            return self._snapshot_store.load_disclosure_artifact(reference, expected_sha256)
        except Exception as exc:
            raise DisclosureCoverageError("SOURCE_ARTIFACT_NOT_READY", "archive.artifact", "SnapshotStore could not read the immutable artifact") from exc

    def put_evidence(self, kind: str, payload: Mapping[str, Any]) -> DisclosureEvidenceReceipt:
        if type(kind) is not str or not kind:
            _fail("SOURCE_RECEIPT_INVALID", "archive.kind", "receipt kind must be non-empty text")
        payload_json = _canonical_json(payload)
        payload_sha256 = _sha256_text(payload_json)
        envelope = {
            "schema_id": DISCLOSURE_EVIDENCE_OBJECT_SCHEMA,
            "provider_contract_id": self._provider_contract_id,
            "kind": kind,
            "payload_json": payload_json,
            "payload_sha256": payload_sha256,
        }
        envelope_bytes = _canonical_json(envelope).encode("utf-8")
        try:
            reference = self._snapshot_store.store_disclosure_receipt(envelope_bytes)
        except Exception as exc:
            raise DisclosureCoverageError("SOURCE_EVIDENCE_UNAVAILABLE", "archive.receipt", "SnapshotStore could not persist the immutable receipt") from exc
        return DisclosureEvidenceReceipt(reference, self._provider_contract_id, kind, payload_json, payload_sha256)

    def read_evidence(self, reference: str) -> DisclosureEvidenceReceipt | None:
        try:
            raw = self._snapshot_store.load_disclosure_receipt(reference)
        except Exception as exc:
            raise DisclosureCoverageError("SOURCE_EVIDENCE_UNAVAILABLE", "archive.receipt", "SnapshotStore could not read the immutable receipt") from exc
        if raw is None:
            return None
        match = re.fullmatch(r"disclosure-evidence:sha256:([0-9a-f]{64})", reference) if type(reference) is str else None
        if match is None:
            _fail("SOURCE_RECEIPT_INVALID", "archive.reference", "receipt reference is not content addressed")
        if _sha256_bytes(raw) != match.group(1):
            _fail("SOURCE_RECEIPT_DIGEST_INVALID", "archive.reference", "stored receipt bytes do not match their content address")
        if len(raw) > MAX_COVERAGE_JSON_BYTES:
            _fail("SOURCE_RECEIPT_LIMIT_EXCEEDED", "archive.receipt", "stored receipt exceeds the non-truncating envelope bound")
        try:
            text = raw.decode("utf-8")
            _preflight_json_text(text, MAX_COVERAGE_JSON_BYTES, "archive.receipt")
        except (UnicodeDecodeError, DisclosureCoverageError) as exc:
            raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", "archive.receipt", "stored receipt is not bounded UTF-8 JSON") from exc

        def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
            result: dict[str, Any] = {}
            for key, value in pairs:
                if key in result:
                    raise ValueError("duplicate JSON object key")
                result[key] = value
            return result

        try:
            envelope = json.loads(text, object_pairs_hook=reject_duplicate_keys)
        except (TypeError, ValueError, RecursionError) as exc:
            raise DisclosureCoverageError("SOURCE_RECEIPT_INVALID", "archive.receipt", "stored receipt is not valid canonical JSON") from exc
        envelope = _object(envelope, "archive.receipt")
        _exact_keys(envelope, {"schema_id", "provider_contract_id", "kind", "payload_json", "payload_sha256"}, "archive.receipt")
        if _canonical_json(envelope) != text or envelope.get("schema_id") != DISCLOSURE_EVIDENCE_OBJECT_SCHEMA:
            _fail("SOURCE_RECEIPT_INVALID", "archive.receipt", "stored receipt envelope is noncanonical or unsupported")
        if envelope.get("provider_contract_id") != self._provider_contract_id:
            _fail("SOURCE_EVIDENCE_MISMATCH", "archive.provider_contract_id", "stored receipt belongs to another source contract")
        receipt = DisclosureEvidenceReceipt(
            reference,
            envelope["provider_contract_id"],
            envelope["kind"],
            envelope["payload_json"],
            envelope["payload_sha256"],
        )
        receipt.payload()
        return receipt

    def record_acquisition(self, reading: ClockReading, query_digest: str) -> str:
        if type(reading) is not ClockReading:
            _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "archive.acquisition", "acquisition requires the original ClockReading type")
        payload = {
            "query_digest": _digest(query_digest, "archive.acquisition.query_digest"),
            "lower": reading.lower.isoformat(),
            "upper": reading.upper.isoformat(),
            "origin": reading.origin,
        }
        return self.put_evidence("ACQUISITION", payload).reference

    def record_unqualified_document_observation(
        self, payload: Mapping[str, Any], *, artifacts: Mapping[str, bytes],
    ) -> DisclosureEvidenceReceipt:
        """Keep document/text bytes in the original namespace, without granting rights."""
        from aq_next.data.cninfo_public_documents import (
            DOCUMENT_KIND, read_document_artifacts, validate_document_parent,
        )
        if self._provider_contract_id != "CNINFO-PUBLIC-OBSERVATION/1" or type(payload) is not dict or type(artifacts) is not dict:
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID", "archive.document", "original CNINFO observation archive required")
        self.read_unqualified_source_attempt(payload.get("notice_receipt_ref"))
        validate_document_parent(payload, self.read_evidence(payload.get("notice_receipt_ref")), self.read_artifact)
        expected = {row[prefix + "_ref"] for row in payload["documents"] for prefix in ("raw", "text")
                    if row[prefix + "_ref"] is not None}
        if set(artifacts) != expected:
            _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH", "archive.document", "exact document/text artifact closure required")
        read_document_artifacts(payload, lambda reference, _digest: artifacts.get(reference))
        for reference, raw in artifacts.items():
            if self.put_artifact(raw) != reference:
                _fail("CNINFO_DOCUMENT_ARTIFACT_MISMATCH", "archive.document", "artifact identity differs")
        return self.put_evidence(DOCUMENT_KIND, payload)

    def read_unqualified_document_observation(self, reference: str) -> dict[str, Any] | None:
        from aq_next.data.cninfo_public_documents import (
            DOCUMENT_KIND, read_document_artifacts, validate_document_parent,
        )
        receipt = self.read_evidence(reference)
        if receipt is None:
            return None
        if self._provider_contract_id != "CNINFO-PUBLIC-OBSERVATION/1" or receipt.kind != DOCUMENT_KIND:
            _fail("CNINFO_DOCUMENT_RECEIPT_INVALID", "archive.document", "original document observation required")
        payload = receipt.payload()
        self.read_unqualified_source_attempt(payload.get("notice_receipt_ref"))
        validate_document_parent(payload, self.read_evidence(payload.get("notice_receipt_ref")), self.read_artifact)
        read_document_artifacts(payload, self.read_artifact)
        return payload

    def record_source_capture(
        self,
        request: DisclosureCoverageRequest,
        *,
        raw_query_bytes: bytes | None,
        pages: Sequence[Mapping[str, Any]],
        records: Sequence[Mapping[str, Any]],
        document_artifacts: Mapping[str, bytes],
        capture_status: str,
        failure_code: str | None = None,
    ) -> tuple[DisclosureEvidenceReceipt, dict[str, str]]:
        """Capture query/page/document bytes and bind their hashes to the request.

        ``raw_query_bytes`` contains the exact source query parameter bytes only;
        transports must omit headers, cookies, tokens, and credentials.
        """
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "archive.request", "exact immutable request required")
        if capture_status not in _SOURCE_CAPTURE_STATUSES:
            _fail("SOURCE_CAPTURE_STATUS_INVALID", "archive.capture_status", "unsupported source capture status")
        if failure_code is not None and (type(failure_code) is not str or not re.fullmatch(r"[A-Z0-9_]{1,80}", failure_code)):
            _fail("SOURCE_CAPTURE_STATUS_INVALID", "archive.failure_code", "failure code must be a stable bounded identifier")
        if type(pages) not in {tuple, list} or len(pages) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "archive.pages", "source page capture exceeds the bounded page limit")
        if type(records) not in {tuple, list} or len(records) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "archive.records", "source record capture exceeds the bounded record limit")
        if type(document_artifacts) is not dict:
            _fail("SOURCE_ARTIFACT_INVALID", "archive.documents", "document artifacts must be a plain mapping")

        query_identity = request.query_identity()
        query_digest = _query_digest(query_identity)
        request_ref: str | None = None
        request_sha256: str | None = None
        if raw_query_bytes is not None:
            if type(raw_query_bytes) is not bytes or len(raw_query_bytes) > 256 * 1024:
                _fail("SOURCE_CAPTURE_BYTES_INVALID", "archive.raw_query_bytes", "raw query bytes exceed the bounded request size")
            request_ref = self.put_artifact(raw_query_bytes)
            request_sha256 = _sha256_bytes(raw_query_bytes)

        page_objects: list[dict[str, Any]] = []
        for index, page in enumerate(pages):
            if type(page) is not dict:
                _fail("SOURCE_CAPTURE_PAGE_INVALID", f"archive.pages[{index}]", "page capture must be a plain mapping")
            required = {
                "page_number", "page_receipt_ref", "request_bytes", "response_bytes",
                "cursor_in", "cursor_out", "stable_view_ref", "source_as_of", "record_ids",
            }
            if set(page) != required:
                _fail("SOURCE_CAPTURE_PAGE_INVALID", f"archive.pages[{index}]", "page capture fields do not match the exact contract")
            page_request = page["request_bytes"]
            page_response = page["response_bytes"]
            if type(page_request) is not bytes or len(page_request) > 256 * 1024:
                _fail("SOURCE_CAPTURE_BYTES_INVALID", f"archive.pages[{index}].request_bytes", "page request bytes are missing or oversized")
            if type(page_response) is not bytes or len(page_response) > MAX_DISCLOSURE_ARTIFACT_BYTES:
                _fail("SOURCE_CAPTURE_BYTES_INVALID", f"archive.pages[{index}].response_bytes", "page response bytes are missing or oversized")
            page_request_ref = self.put_artifact(page_request)
            page_response_ref = self.put_artifact(page_response)
            page_objects.append({
                "page_number": page["page_number"],
                "page_receipt_ref": _reference(page["page_receipt_ref"], f"archive.pages[{index}].page_receipt_ref"),
                "request_ref": page_request_ref,
                "request_sha256": _sha256_bytes(page_request),
                "response_ref": page_response_ref,
                "response_sha256": _sha256_bytes(page_response),
                "cursor_in": page["cursor_in"],
                "cursor_out": page["cursor_out"],
                "stable_view_ref": page["stable_view_ref"],
                "source_as_of": page["source_as_of"],
                "record_ids": page["record_ids"],
            })

        if type(document_artifacts) is not dict:
            _fail("SOURCE_ARTIFACT_INVALID", "archive.documents", "document artifacts must be a plain mapping")
        document_refs: dict[str, str] = {}
        document_rows: list[dict[str, Any]] = []
        record_by_id: dict[str, Mapping[str, Any]] = {}
        for index, row in enumerate(records):
            if type(row) is not dict or type(row.get("document_id")) is not str:
                _fail("SOURCE_CAPTURE_DOCUMENT_INVALID", f"archive.records[{index}]", "captured document identity is invalid")
            document_id = row["document_id"]
            if document_id in record_by_id:
                _fail("SOURCE_CAPTURE_DOCUMENT_INVALID", f"archive.records[{index}]", "duplicate document identity")
            record_by_id[document_id] = row
        for document_id, raw in document_artifacts.items():
            if type(document_id) is not str or type(raw) is not bytes:
                _fail("SOURCE_CAPTURE_DOCUMENT_INVALID", "archive.documents", "document ID and exact bytes are required")
            row = record_by_id.get(document_id)
            if row is None:
                _fail("SOURCE_CAPTURE_DOCUMENT_INVALID", "archive.documents", "artifact is not bound to a returned record")
            expected = row.get("content_sha256")
            if type(expected) is not str or _sha256_bytes(raw) != expected:
                _fail("SOURCE_ARTIFACT_DIGEST_INVALID", f"archive.documents[{document_id}]", "original document bytes differ from the declared source hash")
            ref = self.put_artifact(raw)
            document_refs[document_id] = ref
            document_rows.append({"document_id": document_id, "content_ref": ref, "content_sha256": expected})
        if capture_status in _SOURCE_CAPTURE_SUCCESS_STATUSES and set(document_refs) != set(record_by_id):
            _fail("SOURCE_ARTIFACT_NOT_READY", "archive.documents", "every returned source record needs exact original document bytes")
        document_rows.sort(key=lambda item: item["document_id"])
        source_times: list[dict[str, Any]] = []
        for document_id in sorted(record_by_id):
            row = record_by_id[document_id]
            source_times.append({
                "document_id": document_id,
                "published_at": row.get("published_at"),
                "available_at": row.get("available_at"),
                "time_precision": row.get("time_precision"),
                "upstream_updated_at": row.get("upstream_updated_at"),
                "supersedes_revision_id": row.get("supersedes_revision_id"),
                "withdrawn_at": row.get("withdrawn_at"),
            })
        payload = {
            "schema_id": DISCLOSURE_SOURCE_CAPTURE_SCHEMA,
            "query_digest": query_digest,
            "query_identity": query_identity,
            "capture_status": capture_status,
            "failure_code": failure_code,
            "request_ref": request_ref,
            "request_sha256": request_sha256,
            "pages": page_objects,
            "documents": document_rows,
            "source_times": source_times,
            "rights_status": "UNKNOWN",
            "revision_status": "UNKNOWN",
            "retraction_status": "UNKNOWN",
        }
        receipt = self.put_evidence("SOURCE_CAPTURE", payload)
        return receipt, document_refs

    def record_unqualified_source_attempt(
        self,
        request: DisclosureCoverageRequest,
        *,
        observed_at: str,
        captures: Sequence[Mapping[str, Any]],
        attempt_status: str,
        anomalies: Sequence[str],
        frontend_reference_url: str,
        frontend_bundle_version: str | None,
        pagination_observation: str,
        reported_total: int | None,
        record_ids: Sequence[str],
    ) -> DisclosureEvidenceReceipt:
        """Persist exact bytes from an observed public source attempt.

        This receipt deliberately cannot participate in coverage issuance. It
        accepts current frontend observations while preserving source rights,
        stable-view, revision, and retraction guarantees as unknown.
        """
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "archive.attempt.request", "exact immutable request required")
        observed = _instant(observed_at, "archive.attempt.observed_at")
        if observed.isoformat() != observed_at:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.observed_at", "observation time must be canonical ISO-8601")
        allowed_statuses = {"RESPONSE_RECEIVED", "NETWORK_FAILURE", "RESPONSE_TOO_LARGE", "SOURCE_RESPONSE_INVALID"}
        if attempt_status not in allowed_statuses:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.status", "unsupported public source attempt status")
        allowed_pagination = {"NOT_REACHED", "CLOSED_AS_OBSERVED", "INCOMPLETE", "UNSTABLE", "UNKNOWN"}
        if pagination_observation not in allowed_pagination:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.pagination", "unsupported pagination observation")
        if (
            type(frontend_reference_url) is not str
            or frontend_reference_url != "https://www.cninfo.com.cn/new/disclosure/stock"
            or (frontend_bundle_version is not None and (
                type(frontend_bundle_version) is not str
                or not re.fullmatch(r"[0-9]{14}", frontend_bundle_version)
            ))
        ):
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.frontend", "expected the observed official CNINFO frontend identity")
        if type(anomalies) not in {tuple, list} or len(anomalies) > 32:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.anomalies", "anomaly list is invalid or oversized")
        for anomaly in anomalies:
            if type(anomaly) is not str or re.fullmatch(r"[A-Z0-9_]{1,80}", anomaly) is None:
                _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.anomalies", "anomalies must be stable bounded identifiers")
        if type(captures) not in {tuple, list} or not captures or len(captures) > MAX_PAGES_PER_COVERAGE + 1:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.captures", "capture list is empty or exceeds the bound")
        if reported_total is not None and (type(reported_total) is not int or reported_total < 0):
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.reported_total", "reported total must be a non-negative integer or unknown")
        if type(record_ids) not in {tuple, list} or len(record_ids) > MAX_RECORDS_PER_COVERAGE:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.record_ids", "observed record identities exceed the bound")
        if any(type(value) is not str or not value or len(value.encode("utf-8")) > 256 for value in record_ids):
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.record_ids", "observed record identities are invalid")

        capture_rows: list[dict[str, Any]] = []
        for index, capture in enumerate(captures):
            location = f"archive.attempt.captures[{index}]"
            if type(capture) is not dict:
                _fail("SOURCE_ATTEMPT_INVALID", location, "capture must be a plain mapping")
            expected = {
                "role", "url", "method", "request_encoding", "request_bytes",
                "response_bytes", "http_status", "content_type", "page_number",
                "reported_total", "record_ids",
            }
            if set(capture) != expected:
                _fail("SOURCE_ATTEMPT_INVALID", location, "capture fields do not match the exact contract")
            role = capture["role"]
            url = capture["url"]
            method = capture["method"]
            request_encoding = capture["request_encoding"]
            if role not in {"ISSUER_PAGE", "ANNOUNCEMENT_PAGE"}:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.role", "capture role is unsupported")
            if type(url) is not str or len(url) > 2048:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.url", "source URL is invalid")
            parsed_url = urlparse(url)
            if parsed_url.scheme != "https" or parsed_url.hostname != "www.cninfo.com.cn" or parsed_url.username or parsed_url.password:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.url", "only the official HTTPS CNINFO web host is accepted")
            try:
                port = parsed_url.port
            except ValueError:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.url", "source URL port is malformed")
            if port not in (None, 443):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.url", "nonstandard HTTPS ports are not accepted")
            expected_path = "/new/disclosure/stock" if role == "ISSUER_PAGE" else "/new/hisAnnouncement/query"
            if parsed_url.path != expected_path:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.url", "source route does not match the capture role")
            if method != ("GET" if role == "ISSUER_PAGE" else "POST"):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.method", "source method does not match the observed frontend route")
            if request_encoding != ("GET_URL_UTF8" if method == "GET" else "FORM_URLENCODED_UTF8"):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.request_encoding", "request byte representation is invalid")
            request_bytes = capture["request_bytes"]
            response_bytes = capture["response_bytes"]
            if type(request_bytes) is not bytes or len(request_bytes) > 256 * 1024:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.request_bytes", "request bytes are missing or oversized")
            if response_bytes is not None and (type(response_bytes) is not bytes or len(response_bytes) > MAX_DISCLOSURE_ARTIFACT_BYTES):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.response_bytes", "response bytes exceed the non-truncating artifact bound")
            status = capture["http_status"]
            if status is not None and (type(status) is not int or not 100 <= status <= 599):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.http_status", "HTTP status is invalid")
            content_type = capture["content_type"]
            if content_type is not None and (type(content_type) is not str or len(content_type.encode("utf-8")) > 256):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.content_type", "content type exceeds the bounded text size")
            page_number = capture["page_number"]
            if page_number is not None and (type(page_number) is not int or page_number < 1 or page_number > MAX_PAGES_PER_COVERAGE):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.page_number", "page number is invalid")
            page_total = capture["reported_total"]
            if page_total is not None and (type(page_total) is not int or page_total < 0):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.reported_total", "page total is invalid")
            page_ids = capture["record_ids"]
            if type(page_ids) not in {tuple, list} or len(page_ids) > MAX_RECORDS_PER_COVERAGE:
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.record_ids", "page identities exceed the bound")
            if any(type(value) is not str or not value or len(value.encode("utf-8")) > 256 for value in page_ids):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.record_ids", "page identities are invalid")

            request_ref = self.put_artifact(request_bytes)
            response_ref = self.put_artifact(response_bytes) if response_bytes is not None else None
            capture_rows.append({
                "role": role,
                "url": url,
                "method": method,
                "request_encoding": request_encoding,
                "request_ref": request_ref,
                "request_sha256": _sha256_bytes(request_bytes),
                "response_ref": response_ref,
                "response_sha256": _sha256_bytes(response_bytes) if response_bytes is not None else None,
                "http_status": status,
                "content_type": content_type,
                "page_number": page_number,
                "reported_total": page_total,
                "record_ids": list(page_ids),
            })

        payload = {
            "schema_id": "AQN-CNINFO-UNQUALIFIED-SOURCE-ATTEMPT/1",
            "query_identity": request.query_identity(),
            "observed_at": observed_at,
            "attempt_status": attempt_status,
            "anomalies": list(anomalies),
            "frontend": {
                "reference_url": frontend_reference_url,
                "bundle_version": frontend_bundle_version,
                "api_contract_status": "UNPUBLISHED_FRONTEND_OBSERVATION",
            },
            "pagination_observation": pagination_observation,
            "reported_total": reported_total,
            "record_ids": list(record_ids),
            "captures": capture_rows,
            "qualification": "NOT_ESTABLISHED",
            "rights_status": "UNKNOWN",
            "stable_view_status": "UNKNOWN",
            "revision_status": "UNKNOWN",
            "retraction_status": "UNKNOWN",
        }
        return self.put_evidence("UNQUALIFIED_SOURCE_ATTEMPT", payload)

    def read_unqualified_source_attempt(self, reference: str) -> dict[str, Any] | None:
        """Cold-read an observation receipt and verify every referenced byte artifact."""
        receipt = self.read_evidence(reference)
        if receipt is None:
            return None
        if receipt.kind != "UNQUALIFIED_SOURCE_ATTEMPT":
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.reference", "receipt is not an unqualified source attempt")
        payload = receipt.payload()
        _exact_keys(payload, _UNQUALIFIED_SOURCE_ATTEMPT_KEYS, "archive.attempt")
        if payload.get("schema_id") != "AQN-CNINFO-UNQUALIFIED-SOURCE-ATTEMPT/1":
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.schema_id", "unsupported public source attempt schema")
        if payload.get("qualification") != "NOT_ESTABLISHED" or any(
            payload.get(key) != "UNKNOWN"
            for key in ("rights_status", "stable_view_status", "revision_status", "retraction_status")
        ):
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt", "attempt receipt contains a forbidden qualification claim")
        _instant(payload.get("observed_at"), "archive.attempt.observed_at")
        frontend = _object(payload.get("frontend"), "archive.attempt.frontend")
        _exact_keys(frontend, _UNQUALIFIED_SOURCE_ATTEMPT_FRONTEND_KEYS, "archive.attempt.frontend")
        captures = payload.get("captures")
        if type(captures) is not list or len(captures) > MAX_PAGES_PER_COVERAGE + 1:
            _fail("SOURCE_ATTEMPT_INVALID", "archive.attempt.captures", "capture list is invalid or oversized")
        for index, capture in enumerate(captures):
            location = f"archive.attempt.captures[{index}]"
            capture = _object(capture, location)
            _exact_keys(capture, _UNQUALIFIED_SOURCE_ATTEMPT_CAPTURE_KEYS, location)
            request_ref = capture.get("request_ref")
            request_sha = capture.get("request_sha256")
            if (
                type(request_ref) is not str
                or re.fullmatch(r"snapshot-content:sha256:[0-9a-f]{64}", request_ref) is None
                or type(request_sha) is not str
                or _DIGEST_RE.fullmatch(request_sha) is None
            ):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.request_ref", "attempt request reference or hash is invalid")
            request_bytes = self.read_artifact(request_ref, request_sha)
            if type(request_bytes) is not bytes or _sha256_bytes(request_bytes) != request_sha:
                _fail("SOURCE_ATTEMPT_ARTIFACT_UNAVAILABLE", f"{location}.request_ref", "exact request bytes are unavailable")
            response_ref = capture.get("response_ref")
            response_sha = capture.get("response_sha256")
            if response_ref is None and response_sha is None:
                continue
            if (
                type(response_ref) is not str
                or re.fullmatch(r"snapshot-content:sha256:[0-9a-f]{64}", response_ref) is None
                or type(response_sha) is not str
                or _DIGEST_RE.fullmatch(response_sha) is None
            ):
                _fail("SOURCE_ATTEMPT_INVALID", f"{location}.response_ref", "attempt response reference or hash is invalid")
            response_bytes = self.read_artifact(response_ref, response_sha)
            if type(response_bytes) is not bytes or _sha256_bytes(response_bytes) != response_sha:
                _fail("SOURCE_ATTEMPT_ARTIFACT_UNAVAILABLE", f"{location}.response_ref", "exact response bytes are unavailable")
        return payload


@dataclass(frozen=True)
class DisclosureProviderContract:
    """Resources-owned adapter and durable proof readers for one source contract.

    `read_evidence` must re-resolve source-qualified receipts from durable
    evidence, not a registry-issued in-memory set. `record_acquisition` must
    persist the trusted clock reading through the host's approved evidence
    path. No production registrations are defined in this module.
    """

    provider_contract_id: str
    adapter_type: type
    adapter: object
    read_evidence: Callable[[str], DisclosureEvidenceReceipt | None]
    read_artifact: Callable[[str, str], bytes | None]
    extract_text: Callable[[bytes], str]
    extractor_contract_id: str
    verify_trusted_clock: Callable[[ClockReading], bool]
    record_acquisition: Callable[[ClockReading, str], str | None]
    # Optional exact issuer/query resolver.  It is intentionally source-owned:
    # callers provide only the canonical security and snapshot cutoff.
    resolve_request: Callable[[str, str], DisclosureCoverageRequest | None] | None = None
    # Production registration supplies a rights/configuration preflight that
    # returns the public source identity used to bind the existing DATA grant.
    preflight_data_usage: Callable[[DisclosureCoverageRequest], Mapping[str, Any]] | None = None


@dataclass(frozen=True)
class QualifiedDisclosureCoverage:
    """Detached immutable canonical coverage; callers receive fresh dictionaries."""

    _canonical_json: str
    status: str
    result_digest: str

    def as_dict(self) -> dict[str, Any]:
        return json.loads(self._canonical_json)

    def canonical_json(self) -> str:
        return self._canonical_json


@dataclass(frozen=True)
class DisclosureCoverageResolution:
    """Per-instrument NEWS result with explicit missing-source states.

    Only PRESENT and NO_EVENT carry validated coverage. Every other status is
    an explicit limitation and can never be interpreted as an empty result.
    """

    schema_id: str
    status: str
    instrument_id: str
    knowledge_cutoff: str
    provider_contract_id: str | None
    coverage: QualifiedDisclosureCoverage | None
    error_code: str | None
    limitations: tuple[str, ...]
    personal_observation_json: str | None = None

    def __post_init__(self) -> None:
        if self.personal_observation_json is not None:
            if (type(self.personal_observation_json) is not str
                    or self.status != "COVERAGE_GAP" or self.coverage is not None):
                raise ValueError("PERSONAL_NEWS_RESOLUTION_INVALID")
            personal = json.loads(self.personal_observation_json)
            if type(personal) is not dict or personal.get("schema_id") not in {
                    "AQN-CNINFO-PERSONAL-OBSERVATION/1", "AQN-CNINFO-PERSONAL-OBSERVATION/2"}:
                raise ValueError("PERSONAL_NEWS_RESOLUTION_INVALID")
            _bounded_json_size(personal, MAX_COVERAGE_JSON_BYTES, "personal_news")
        if self.schema_id != DISCLOSURE_RESOLUTION_SCHEMA:
            raise ValueError("DISCLOSURE_RESOLUTION_SCHEMA_INVALID")
        if self.status not in DISCLOSURE_RESOLUTION_STATUSES:
            raise ValueError("DISCLOSURE_RESOLUTION_STATUS_INVALID")
        if type(self.instrument_id) is not str or _INSTRUMENT_RE.fullmatch(self.instrument_id) is None:
            raise ValueError("DISCLOSURE_RESOLUTION_INSTRUMENT_INVALID")
        _instant(self.knowledge_cutoff, "resolution.knowledge_cutoff")
        if self.provider_contract_id is not None and (
            type(self.provider_contract_id) is not str or not self.provider_contract_id
        ):
            raise ValueError("DISCLOSURE_RESOLUTION_PROVIDER_INVALID")
        if type(self.limitations) is not tuple or any(
            type(item) is not str or not item for item in self.limitations
        ):
            raise ValueError("DISCLOSURE_RESOLUTION_LIMITATIONS_INVALID")
        if self.status in {"PRESENT", "NO_EVENT"}:
            if (
                type(self.coverage) is not QualifiedDisclosureCoverage
                or self.coverage.status != self.status
                or self.error_code is not None
                or self.provider_contract_id is None
            ):
                raise ValueError("DISCLOSURE_RESOLUTION_QUALIFIED_RESULT_INVALID")
            payload = self.coverage.as_dict()
            if (
                payload.get("instrument_id") != self.instrument_id
                or not _same_instant(payload.get("knowledge_cutoff"), self.knowledge_cutoff)
                or payload.get("provider_contract_id") != self.provider_contract_id
            ):
                raise ValueError("DISCLOSURE_RESOLUTION_SCOPE_MISMATCH")
        elif (
            self.coverage is not None
            or type(self.error_code) is not str
            or not self.error_code
            or not self.limitations
        ):
            raise ValueError("DISCLOSURE_RESOLUTION_LIMITATION_INVALID")

    def as_dict(self) -> dict[str, Any]:
        result = {
            "schema_id": self.schema_id,
            "status": self.status,
            "instrument_id": self.instrument_id,
            "knowledge_cutoff": self.knowledge_cutoff,
            "provider_contract_id": self.provider_contract_id,
            "coverage": None if self.coverage is None else self.coverage.as_dict(),
            "error_code": self.error_code,
            "limitations": list(self.limitations),
        }
        if self.personal_observation_json is not None:
            result["personal_observation"] = json.loads(self.personal_observation_json)
        return result


def build_runtime_news_resolution_entry(
    snapshot_hash: str,
    resolution: DisclosureCoverageResolution,
) -> dict[str, Any]:
    """Build the exact v2 sidecar entry bound to one instrument resolution."""
    _digest(snapshot_hash, "news.snapshot_hash")
    if type(resolution) is not DisclosureCoverageResolution:
        _fail("NEWS_RESOLUTION_INVALID", "news.resolution", "exact disclosure resolution DTO required")
    resolution_value = resolution.as_dict()
    reference = (
        f"news_announcement:{snapshot_hash}:{resolution.instrument_id}:"
        f"{digest(resolution_value)}"
    )
    return {
        "evidence_ref": reference,
        "kind": "NEWS_ANNOUNCEMENT",
        "instrument_id": resolution.instrument_id,
        "value": {
            "schema_id": RUNTIME_NEWS_RESOLUTION_SCHEMA,
            "snapshot_hash": snapshot_hash,
            "instrument_id": resolution.instrument_id,
            "knowledge_cutoff": resolution.knowledge_cutoff,
            "resolution": resolution_value,
        },
    }


_STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN = globals().get(
    "_STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN", object(),
)
_STATIC_MODEL_RIGHTS_SOURCE_TOKEN = globals().get(
    "_STATIC_MODEL_RIGHTS_SOURCE_TOKEN", object(),
)
_STATIC_MODEL_RIGHTS_SCHEMA = "AQN-STATIC-QUALIFIED-DISCLOSURE-RIGHTS/1"


@dataclass(frozen=True, init=False)
class _StaticModelQualificationRightsSource:
    provider_contract_id: str
    source_generation: int
    rights_generation: int
    evidence_digest: str
    permitted_uses: tuple[str, ...]
    supports_all_configured_equities: bool
    qualification: str

    def __init__(
        self, *, provider_contract_id: str, source_generation: int,
        rights_generation: int, evidence_digest: str,
        permitted_uses: tuple[str, ...], supports_all_configured_equities: bool,
        qualification: str, _token: object,
    ) -> None:
        if _token is not _STATIC_MODEL_RIGHTS_SOURCE_TOKEN:
            raise TypeError("STATIC_MODEL_QUALIFICATION_SOURCE_PRIVATE")
        if (
            type(provider_contract_id) is not str or not provider_contract_id
            or type(source_generation) is not int or source_generation < 1
            or type(rights_generation) is not int or rights_generation < 1
            or type(evidence_digest) is not str or _DIGEST_RE.fullmatch(evidence_digest) is None
            or type(permitted_uses) is not tuple
            or not all(type(value) is str and value for value in permitted_uses)
            or len(set(permitted_uses)) != len(permitted_uses)
            or type(supports_all_configured_equities) is not bool
            or type(qualification) is not str or qualification not in {"SOURCE", "CONTROLLED"}
        ):
            raise ValueError("STATIC_MODEL_QUALIFICATION_SOURCE_INVALID")
        for name, value in (
            ("provider_contract_id", provider_contract_id),
            ("source_generation", source_generation),
            ("rights_generation", rights_generation),
            ("evidence_digest", evidence_digest),
            ("permitted_uses", tuple(permitted_uses)),
            ("supports_all_configured_equities", supports_all_configured_equities),
            ("qualification", qualification),
        ):
            object.__setattr__(self, name, value)
        # Keep the issuing token on the exact immutable object so original
        # catalog projection can distinguish issued declarations from objects
        # assembled without the private constructor path.
        object.__setattr__(self, "_token", _token)


_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES: Mapping[
    str, _StaticModelQualificationRightsSource,
] = globals().get(
    "_AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES", MappingProxyType({}),
)

_NEWS_RIGHTS_OWNER_STATE_ATTR = "_news_rights_config6_owner_state"
_NEWS_RIGHTS_RLOCK_TYPE = type(RLock())


def _news_rights_fail(code: str, message: str):
    _fail(code, "rights.owner_generation", message)


def _news_rights_enter_module_operation() -> None:
    state = _NEWS_RIGHTS_MODULE_STATE
    with state.lock:
        if state.reload_failed:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_UNHEALTHY",
                "the disclosure module had an incomplete reload",
            )
        if state.reloading:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_RELOADING",
                "the disclosure module is reloading",
            )
        state.active_operations += 1


def _news_rights_leave_module_operation() -> None:
    state = _NEWS_RIGHTS_MODULE_STATE
    with state.lock:
        state.active_operations -= 1
        if state.active_operations < 0:
            state.active_operations = 0
            state.reload_failed = True
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_UNHEALTHY",
                "the disclosure module operation fence is inconsistent",
            )


def _news_rights_protect_module_operation(method):
    @wraps(method)
    def protected(*args, **kwargs):
        _news_rights_enter_module_operation()
        try:
            return method(*args, **kwargs)
        finally:
            _news_rights_leave_module_operation()
    return protected


def _news_rights_owner_state(owner: object) -> SimpleNamespace:
    try:
        state = object.__getattribute__(owner, _NEWS_RIGHTS_OWNER_STATE_ATTR)
    except AttributeError:
        state = SimpleNamespace(
            owner_identity=id(owner), process_id=os.getpid(),
            reload_epoch=_NEWS_RIGHTS_MODULE_STATE.reload_epoch,
            healthy=True, nonce=None, generation=None, last_digest=None,
            mutation_revision=0, last_mutation_revision=0,
            mutation_chain_digest=hashlib.sha256(
                b"AQN-PAPER-NEWS-RIGHTS-MUTATION-GENESIS/1"
            ).hexdigest(), observations={}, read_depth={}, pin_depth={},
            mutation_depth={},
        )
        object.__setattr__(owner, _NEWS_RIGHTS_OWNER_STATE_ATTR, state)
    if (
        type(state) is not SimpleNamespace
        or state.owner_identity != id(owner)
    ):
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_STATE_INVALID",
            "the attached owner state belongs to another registry instance",
        )
    return state


def _news_rights_check_owner_locked(
    owner: object, state: SimpleNamespace, *, reset_reload: bool,
) -> None:
    module_state = _NEWS_RIGHTS_MODULE_STATE
    if module_state.reload_failed:
        state.healthy = False
        state.nonce = None
        state.last_digest = None
        state.observations.clear()
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_UNHEALTHY",
            "the disclosure module had an incomplete reload",
        )
    if module_state.reloading:
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_RELOADING",
            "the disclosure module is reloading",
        )
    if type(owner) is not EquityDisclosureProviderRegistry:
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_INVALID",
            "the exact original disclosure registry is required",
        )
    if state.process_id != os.getpid():
        state.healthy = False
        state.nonce = None
        state.last_digest = None
        state.observations.clear()
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_PROCESS_MISMATCH",
            "the registry owner state belongs to another process",
        )
    if state.healthy is not True:
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_UNHEALTHY",
            "the registry owner state is unhealthy",
        )
    if state.reload_epoch is not module_state.reload_epoch:
        if not reset_reload:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
                "the registry owner observation predates module reload",
            )
        state.reload_epoch = module_state.reload_epoch
        state.nonce = None
        state.generation = None
        state.last_digest = None
        state.last_mutation_revision = state.mutation_revision
        state.observations.clear()


@contextmanager
def _news_rights_owner_scope(
    owner: object, *, mode: str, reset_reload: bool = False,
):
    _news_rights_enter_module_operation()
    lock = None
    locked = False
    state = None
    depth_added = False
    thread_id = get_ident()
    try:
        lock = object.__getattribute__(owner, "_static_model_rights_lock")
        if type(lock) is not _NEWS_RIGHTS_RLOCK_TYPE:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_STATE_INVALID",
                "the original rights owner lock is unavailable",
            )
        lock.acquire()
        locked = True
        state = _news_rights_owner_state(owner)
        _news_rights_check_owner_locked(owner, state, reset_reload=reset_reload)
        depth_name = "pin_depth" if mode == "pin" else "read_depth"
        depths = getattr(state, depth_name)
        depths[thread_id] = depths.get(thread_id, 0) + 1
        depth_added = True
        yield state
    finally:
        if depth_added:
            depths = getattr(state, depth_name)
            remaining = depths.get(thread_id, 0)
            if remaining <= 1:
                depths.pop(thread_id, None)
            else:
                depths[thread_id] = remaining - 1
        if locked:
            lock.release()
        _news_rights_leave_module_operation()


@contextmanager
def _news_rights_owner_mutation(owner: object):
    _news_rights_enter_module_operation()
    lock = None
    locked = False
    state = None
    mutation_added = False
    thread_id = get_ident()
    try:
        lock = object.__getattribute__(owner, "_static_model_rights_lock")
        if type(lock) is not _NEWS_RIGHTS_RLOCK_TYPE:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_STATE_INVALID",
                "the original rights owner lock is unavailable",
            )
        lock.acquire()
        locked = True
        state = _news_rights_owner_state(owner)
        _news_rights_check_owner_locked(owner, state, reset_reload=True)
        if (
            state.pin_depth.get(thread_id, 0)
            or state.read_depth.get(thread_id, 0)
            or state.mutation_depth.get(thread_id, 0)
        ):
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWNER_PINNED",
                "rights mutation is blocked by an owner read or pin",
            )
        state.mutation_depth[thread_id] = 1
        mutation_added = True
        yield state
    finally:
        if mutation_added:
            state.mutation_depth.pop(thread_id, None)
        if locked:
            lock.release()
        _news_rights_leave_module_operation()


def _news_rights_record_mutation_locked(
    state: SimpleNamespace, *, event: str, capability_id: int | None = None,
) -> None:
    revision = state.mutation_revision + 1
    payload = json.dumps({
        "event": event,
        "owner_identity": state.owner_identity,
        "capability_id": capability_id,
        "revision": revision,
    }, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    state.mutation_chain_digest = hashlib.sha256(
        (state.mutation_chain_digest + payload).encode("ascii")
    ).hexdigest()
    state.mutation_revision = revision


def _news_rights_digest_value(value: Any) -> Any:
    if value is None or type(value) in {str, int, bool}:
        return value
    return {"identity": id(value), "type_identity": id(type(value))}


def _news_rights_contract_projection_locked(
    owner: object,
) -> tuple[dict[str, Any], bool, int]:
    try:
        contracts = object.__getattribute__(owner, "_contracts")
    except Exception:
        contracts = None
    is_proxy = type(contracts) is type(MappingProxyType({}))
    valid = is_proxy
    rows: list[dict[str, Any]] = []
    if is_proxy:
        try:
            entries = tuple(contracts.items())
        except Exception:
            entries = ()
            valid = False
        for key, contract in entries:
            row: dict[str, Any] = {
                "key": key if type(key) is str else None,
                "key_type_identity": id(type(key)),
                "contract_identity": id(contract),
                "contract_type_identity": id(type(contract)),
                "verified": False,
            }
            if type(contract) is DisclosureProviderContract:
                try:
                    contract_id = object.__getattribute__(
                        contract, "provider_contract_id",
                    )
                    adapter_type = object.__getattribute__(contract, "adapter_type")
                    adapter = object.__getattribute__(contract, "adapter")
                    callbacks = tuple(
                        object.__getattribute__(contract, name)
                        for name in (
                            "read_evidence", "read_artifact", "extract_text",
                            "verify_trusted_clock", "record_acquisition",
                        )
                    )
                    resolver = object.__getattribute__(contract, "resolve_request")
                    data_preflight = object.__getattribute__(contract, "preflight_data_usage")
                    extractor_id = object.__getattribute__(
                        contract, "extractor_contract_id",
                    )
                    verified = (
                        type(key) is str and bool(key)
                        and type(contract_id) is str and contract_id == key
                        and isinstance(adapter_type, type)
                        and type(adapter) is adapter_type
                        and all(callable(callback) for callback in callbacks)
                        and (resolver is None or callable(resolver))
                        and (data_preflight is None or callable(data_preflight))
                        and type(extractor_id) is str and bool(extractor_id)
                    )
                    row.update({
                        "provider_contract_id": _news_rights_digest_value(contract_id),
                        "adapter_type_identity": id(adapter_type),
                        "adapter_identity": id(adapter),
                        "callbacks": [
                            {"identity": id(item), "type_identity": id(type(item))}
                            for item in callbacks
                        ],
                        "resolver_identity": None if resolver is None else id(resolver),
                        "data_preflight_identity": None if data_preflight is None else id(data_preflight),
                        "extractor_contract_id": _news_rights_digest_value(extractor_id),
                        "verified": verified,
                    })
                except Exception:
                    verified = False
            else:
                verified = False
            valid = valid and verified
            rows.append(row)
    rows.sort(key=lambda row: (
        row.get("key") or "", row["contract_identity"],
    ))
    keys = [row.get("key") for row in rows]
    valid = valid and len(keys) == len(set(keys)) and all(keys)
    return {
        "catalog_identity": id(contracts),
        "catalog_type_identity": id(type(contracts)),
        "is_mapping_proxy": is_proxy,
        "rows": rows,
        "verified_registry": valid,
    }, bool(valid and rows), len(rows)


def _news_rights_static_catalog_projection_locked(
    owner: object, contracts_projection: dict[str, Any],
) -> tuple[dict[str, Any], bool, bool]:
    catalog = _AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES
    is_proxy = type(catalog) is type(MappingProxyType({}))
    valid = is_proxy
    rows: list[dict[str, Any]] = []
    qualified_sources = 0
    contract_ids = {
        row["key"] for row in contracts_projection.get("rows", ())
        if type(row.get("key")) is str and row.get("verified") is True
    }
    if is_proxy:
        try:
            entries = tuple(catalog.items())
        except Exception:
            entries = ()
            valid = False
        for key, source in entries:
            row: dict[str, Any] = {
                "key": key if type(key) is str else None,
                "key_type_identity": id(type(key)),
                "source_identity": id(source),
                "source_type_identity": id(type(source)),
                "verified": False,
            }
            if type(source) is _StaticModelQualificationRightsSource:
                try:
                    provider_contract_id = object.__getattribute__(
                        source, "provider_contract_id",
                    )
                    source_generation = object.__getattribute__(
                        source, "source_generation",
                    )
                    rights_generation = object.__getattribute__(
                        source, "rights_generation",
                    )
                    evidence_digest = object.__getattribute__(
                        source, "evidence_digest",
                    )
                    permitted_uses = object.__getattribute__(source, "permitted_uses")
                    supports_all = object.__getattribute__(
                        source, "supports_all_configured_equities",
                    )
                    qualification = object.__getattribute__(source, "qualification")
                    verified = (
                        type(key) is str and bool(key)
                        and type(provider_contract_id) is str
                        and provider_contract_id == key and key in contract_ids
                        and type(source_generation) is int and source_generation >= 1
                        and type(rights_generation) is int and rights_generation >= 1
                        and type(evidence_digest) is str
                        and _DIGEST_RE.fullmatch(evidence_digest) is not None
                        and type(permitted_uses) is tuple
                        and all(type(use) is str and use for use in permitted_uses)
                        and type(supports_all) is bool
                        and type(qualification) is str
                        and qualification in {"SOURCE", "CONTROLLED"}
                        and source._token is _STATIC_MODEL_RIGHTS_SOURCE_TOKEN
                    )
                    row.update({
                        "provider_contract_id": _news_rights_digest_value(provider_contract_id),
                        "source_generation": _news_rights_digest_value(source_generation),
                        "rights_generation": _news_rights_digest_value(rights_generation),
                        "evidence_digest": _news_rights_digest_value(evidence_digest),
                        "permitted_uses": list(permitted_uses)
                            if type(permitted_uses) is tuple else None,
                        "supports_all_configured_equities": supports_all
                            if type(supports_all) is bool else None,
                        "qualification": _news_rights_digest_value(qualification),
                        "verified": verified,
                    })
                    if (
                        verified and qualification == "SOURCE"
                        and supports_all is True
                        and REMOTE_MODEL_INPUT in permitted_uses
                    ):
                        qualified_sources += 1
                except Exception:
                    verified = False
            else:
                verified = False
            valid = valid and verified
            rows.append(row)
    rows.sort(key=lambda row: (
        row.get("key") or "", row["source_identity"],
    ))
    keys = [row.get("key") for row in rows]
    valid = valid and len(keys) == len(set(keys)) and all(keys)
    projection = {
        "catalog_identity": id(catalog),
        "catalog_type_identity": id(type(catalog)),
        "is_mapping_proxy": is_proxy,
        "rows": rows,
        "verified_source_catalog": valid and bool(rows),
    }
    source_ready = bool(
        contracts_projection.get("verified_registry") is True
        and contracts_projection.get("rows")
    )
    rights_ready = bool(
        source_ready and projection["verified_source_catalog"]
        and qualified_sources == 1
    )
    return projection, source_ready, rights_ready


def _news_rights_owner_source_state_locked(
    owner: object, state: SimpleNamespace,
) -> tuple[str, bool, bool]:
    contracts_projection, _contracts_ready, _contract_count = (
        _news_rights_contract_projection_locked(owner)
    )
    catalog_projection, source_ready, catalog_rights_ready = (
        _news_rights_static_catalog_projection_locked(owner, contracts_projection)
    )
    scope_valid = True
    try:
        rights_generation = object.__getattribute__(
            owner, "_static_model_rights_generation",
        )
        revocation_generation = object.__getattribute__(
            owner, "_static_model_rights_revocation_generation",
        )
        issued = object.__getattribute__(owner, "_static_model_rights_issued")
        revoked = object.__getattribute__(owner, "_static_model_rights_revoked")
        closed = object.__getattribute__(owner, "_static_model_rights_closed")
        lock = object.__getattribute__(owner, "_static_model_rights_lock")
        if type(rights_generation) is not int or rights_generation < 1:
            scope_valid = False
        if type(revocation_generation) is not int or revocation_generation < 0:
            scope_valid = False
        if type(issued) is not dict or type(revoked) is not set:
            scope_valid = False
        if type(closed) is not bool or type(lock) is not _NEWS_RIGHTS_RLOCK_TYPE:
            scope_valid = False
    except Exception:
        rights_generation = revocation_generation = -1
        issued, revoked, closed, lock = {}, set(), False, None
        scope_valid = False

    issued_rows: list[dict[str, Any]] = []
    if type(issued) is dict:
        try:
            for capability_id, capability in issued.items():
                row: dict[str, Any] = {
                    "key": capability_id if type(capability_id) is int else None,
                    "capability_identity": id(capability),
                    "capability_type_identity": id(type(capability)),
                    "verified": False,
                }
                if (
                    type(capability_id) is int
                    and type(capability) is StaticQualifiedDisclosureRightsCapability
                ):
                    try:
                        provider_id = object.__getattribute__(
                            capability, "provider_contract_id",
                        )
                        row.update({
                            "provider_contract_id": _news_rights_digest_value(provider_id),
                            "source_generation": _news_rights_digest_value(
                                object.__getattribute__(capability, "source_generation"),
                            ),
                            "rights_generation": _news_rights_digest_value(
                                object.__getattribute__(capability, "rights_generation"),
                            ),
                            "capability_revocation_generation": _news_rights_digest_value(
                                object.__getattribute__(capability, "revocation_generation"),
                            ),
                            "capability_registry_generation": _news_rights_digest_value(
                                object.__getattribute__(capability, "registry_generation"),
                            ),
                            "purpose": _news_rights_digest_value(
                                object.__getattribute__(capability, "purpose"),
                            ),
                            "evidence_digest": _news_rights_digest_value(
                                object.__getattribute__(capability, "evidence_digest"),
                            ),
                            "qualification": _news_rights_digest_value(
                                object.__getattribute__(capability, "qualification"),
                            ),
                            "revoked": capability_id in revoked,
                        })
                        row["verified"] = (
                            capability_id == id(capability)
                            and object.__getattribute__(capability, "_token")
                                is _STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN
                            and type(provider_id) is str and bool(provider_id)
                            and type(object.__getattribute__(capability, "symbols")) is tuple
                        )
                    except Exception:
                        row["verified"] = False
                scope_valid = scope_valid and row["verified"]
                issued_rows.append(row)
        except Exception:
            scope_valid = False
    issued_rows.sort(key=lambda row: (
        -1 if row.get("key") is None else row["key"],
        row["capability_identity"],
    ))
    revoked_rows = (
        sorted(item for item in revoked if type(item) is int)
        if type(revoked) is set else []
    )
    if type(revoked) is set and len(revoked_rows) != len(revoked):
        scope_valid = False

    payload = {
        "schema": "AQN-PAPER-CONFIG6-NEWS-RIGHTS-STATE/1",
        "owner_identity": id(owner),
        "owner_type_identity": id(type(owner)),
        "process_id": state.process_id,
        "reload_epoch_identity": id(state.reload_epoch),
        "contracts": contracts_projection,
        "static_rights_catalog": catalog_projection,
        "rights_generation": _news_rights_digest_value(rights_generation),
        "revocation_generation": _news_rights_digest_value(revocation_generation),
        "rights_issued": issued_rows,
        "rights_revoked": revoked_rows,
        "rights_closed": closed if type(closed) is bool else None,
        "rights_lock_identity": None if lock is None else id(lock),
        "mutation_revision": state.mutation_revision,
        "mutation_chain_digest": state.mutation_chain_digest,
        "scope_valid": scope_valid,
    }
    source_digest = hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
        allow_nan=False,
    ).encode("ascii")).hexdigest()
    return (
        source_digest,
        bool(source_ready and scope_valid),
        bool(catalog_rights_ready and scope_valid and closed is not True),
    )


def _news_rights_new_owner_nonce() -> str:
    try:
        nonce = secrets.token_hex(32)
    except Exception as exc:
        raise DisclosureCoverageError(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_NONCE_UNAVAILABLE",
            "rights.owner_generation.nonce",
            "the original registry owner nonce could not be created",
        ) from exc
    if type(nonce) is not str or _DIGEST_RE.fullmatch(nonce) is None:
        _news_rights_fail(
            "PAPER_CONFIG6_NEWS_SOURCE_OWNER_NONCE_UNAVAILABLE",
            "the original registry owner nonce is invalid",
        )
    return nonce


def _news_rights_snapshot_locked(
    owner: object, state: SimpleNamespace,
) -> tuple[int, str, bool, bool]:
    _news_rights_check_owner_locked(owner, state, reset_reload=True)
    source_digest, source_ready, rights_ready = (
        _news_rights_owner_source_state_locked(owner, state)
    )
    if state.nonce is None:
        state.nonce = _news_rights_new_owner_nonce()
    mutation_revision = state.mutation_revision
    if state.generation is None:
        state.generation = 1
    elif (
        state.last_digest != source_digest
        or state.last_mutation_revision != mutation_revision
    ):
        mutation_delta = mutation_revision - state.last_mutation_revision
        state.generation += mutation_delta if mutation_delta > 0 else 1
    state.last_digest = source_digest
    state.last_mutation_revision = mutation_revision
    return state.generation, source_digest, source_ready, rights_ready


def _news_rights_observation_snapshot(observation: object) -> tuple[object, ...]:
    return (
        observation.schema, observation.owner_id, observation.owner_instance_nonce,
        observation.observation_generation, observation.subject_digest,
        observation.source_state_digest, observation.state,
        tuple((item.owner, item.code) for item in observation.blockers),
    )


def _news_rights_drop_observation(
    identity: int, reference: weakref.ReferenceType,
    observations: dict[int, tuple[weakref.ReferenceType, tuple[object, ...]]],
    lock: Any,
) -> None:
    try:
        with lock:
            current = observations.get(identity)
            if current is not None and current[0] is reference:
                observations.pop(identity, None)
    except Exception:
        return


def _news_rights_recorded_observation_locked(
    owner: object, state: SimpleNamespace, observation: object,
) -> None:
    identity = id(observation)
    lock = object.__getattribute__(owner, "_static_model_rights_lock")
    reference = weakref.ref(
        observation,
        lambda current, observation_id=identity, owner_state=state,
               owner_lock=lock:
            _news_rights_drop_observation(
                observation_id, current, owner_state.observations, owner_lock,
            ),
    )
    state.observations[identity] = (
        reference, _news_rights_observation_snapshot(observation),
    )


@dataclass(init=False)
class StaticQualifiedDisclosureRightsCapability:
    """Private static right to send configured equity inputs to a model.

    This capability proves only source-use permission. It contains no snapshot
    or disclosure coverage and cannot replace task-bound NEWS evidence.
    """

    _registry_ref: Callable[[], Any]
    _token: object
    _capability_id: int
    provider_contract_id: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    registry_generation: int
    configuration_digest: str
    resource_binding_digest: str
    qualified_scope_digest: str
    symbols: tuple[str, ...]
    purpose: str
    evidence_digest: str
    qualification: str
    schema: str

    def __init__(
        self, *, registry, source,
        revocation_generation: int, registry_generation: int,
        configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, symbols: tuple[str, ...],
        purpose: str, _token: object,
    ) -> None:
        if _token is not _STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN:
            raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_PRIVATE")
        object.__setattr__(self, "_registry_ref", weakref.ref(registry))
        object.__setattr__(self, "_token", _token)
        object.__setattr__(self, "_capability_id", id(self))
        object.__setattr__(self, "provider_contract_id", source.provider_contract_id)
        object.__setattr__(self, "source_generation", source.source_generation)
        object.__setattr__(self, "rights_generation", source.rights_generation)
        object.__setattr__(self, "revocation_generation", revocation_generation)
        object.__setattr__(self, "registry_generation", registry_generation)
        object.__setattr__(self, "configuration_digest", configuration_digest)
        object.__setattr__(self, "resource_binding_digest", resource_binding_digest)
        object.__setattr__(self, "qualified_scope_digest", qualified_scope_digest)
        object.__setattr__(self, "symbols", tuple(symbols))
        object.__setattr__(self, "purpose", purpose)
        object.__setattr__(self, "evidence_digest", source.evidence_digest)
        object.__setattr__(self, "qualification", source.qualification)
        object.__setattr__(self, "schema", _STATIC_MODEL_RIGHTS_SCHEMA)

    def __setattr__(self, _name, _value):
        raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_IMMUTABLE")

    def __delattr__(self, _name):
        raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_IMMUTABLE")

    def __copy__(self):
        raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("STATIC_MODEL_QUALIFICATION_RIGHTS_UNSERIALIZABLE")

_NEWS_DISPATCH_CAPABILITY_TOKEN = globals().get(
    "_NEWS_DISPATCH_CAPABILITY_TOKEN", object(),
)


@dataclass(frozen=True, init=False)
class QualifiedNewsDispatchCapability:
    """Factory-issued frozen disclosure evidence with live receipt rechecks.

    The capability is a constructor input to the formal Team runner and
    TrustedTeamRoleRouter. It binds one task's qualified coverage and explicit
    missing-source resolutions, then revalidates qualified source receipts
    before each model attempt. It never fetches new disclosures or changes
    the task cutoff.
    """

    _registry: "EquityDisclosureProviderRegistry"
    binding_hash: str
    evidence_digest: str
    snapshot_hash: str
    knowledge_cutoff: str
    instrument_ids: tuple[str, ...]
    required_uses: tuple[str, ...]
    _resolution_json: tuple[tuple[str, str], ...]
    _coverage_json: tuple[tuple[str, str], ...]

    def __init__(
        self,
        *,
        registry: "EquityDisclosureProviderRegistry",
        binding_hash: str,
        evidence_digest: str,
        snapshot_hash: str,
        knowledge_cutoff: str,
        instrument_ids: tuple[str, ...],
        required_uses: tuple[str, ...],
        resolution_json: tuple[tuple[str, str], ...],
        _token: object,
    ) -> None:
        if _token is not _NEWS_DISPATCH_CAPABILITY_TOKEN:
            raise TypeError("registry-issued NEWS dispatch capability required")
        if type(registry) is not EquityDisclosureProviderRegistry:
            raise TypeError("exact NEWS provider registry required")
        for value in (binding_hash, evidence_digest, snapshot_hash):
            if type(value) is not str or _DIGEST_RE.fullmatch(value) is None:
                raise TypeError("NEWS dispatch identity is invalid")
        _instant(knowledge_cutoff, "dispatch.knowledge_cutoff")
        if type(instrument_ids) is not tuple or not instrument_ids:
            raise TypeError("NEWS dispatch instruments are invalid")
        if type(required_uses) is not tuple or not set(REQUIRED_LOCAL_USES).issubset(required_uses):
            raise TypeError("NEWS dispatch uses are invalid")
        if (
            type(resolution_json) is not tuple
            or len(resolution_json) != len(instrument_ids)
            or any(
                type(item) is not tuple or len(item) != 2
                or type(item[0]) is not str or type(item[1]) is not str
                for item in resolution_json
            )
            or tuple(item[0] for item in resolution_json) != instrument_ids
        ):
            raise TypeError("NEWS dispatch resolutions are invalid")
        coverage_json = []
        for instrument_id, payload_json in resolution_json:
            try:
                payload = json.loads(payload_json)
            except Exception as exc:
                raise TypeError("NEWS dispatch resolution JSON is invalid") from exc
            if not isinstance(payload, Mapping) or payload.get("instrument_id") != instrument_id:
                raise TypeError("NEWS dispatch resolution scope is invalid")
            coverage = payload.get("coverage")
            if coverage is not None:
                coverage_json.append((instrument_id, _canonical_json(coverage)))
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "binding_hash", binding_hash)
        object.__setattr__(self, "evidence_digest", evidence_digest)
        object.__setattr__(self, "snapshot_hash", snapshot_hash)
        object.__setattr__(self, "knowledge_cutoff", knowledge_cutoff)
        object.__setattr__(self, "instrument_ids", instrument_ids)
        object.__setattr__(self, "required_uses", required_uses)
        object.__setattr__(self, "_resolution_json", resolution_json)
        object.__setattr__(self, "_coverage_json", tuple(coverage_json))
        object.__setattr__(self, "_personal_observation_owner", registry._personal_observation_owner)

    @property
    def registry(self) -> "EquityDisclosureProviderRegistry":
        return self._registry

    def assert_bound(self, *, binding_hash: str, evidence_digest: str) -> None:
        if binding_hash != self.binding_hash or evidence_digest != self.evidence_digest:
            _fail("NEWS_DISPATCH_BINDING_MISMATCH", "dispatch.binding", "capability belongs to another frozen task")
        if self._personal_observation_owner is not None and self._registry._current_personal_observation_owner() is not self._personal_observation_owner:
            _fail("PERSONAL_NEWS_OWNER_INVALID", "dispatch.binding", "personal observation owner changed")

    def validate_evidence(self, evidence: Mapping[str, Any], *, binding_hash: str) -> None:
        self.assert_bound(binding_hash=binding_hash, evidence_digest=digest(evidence))
        _validate_runtime_news_evidence(
            self._registry,
            evidence,
            snapshot_hash=self.snapshot_hash,
            knowledge_cutoff=self.knowledge_cutoff,
            instrument_ids=self.instrument_ids,
            required_uses=self.required_uses,
            expected_resolution_json=dict(self._resolution_json),
        )

    def revalidate_for_dispatch(self, *, binding_hash: str) -> None:
        self.assert_bound(binding_hash=binding_hash, evidence_digest=self.evidence_digest)
        for instrument_id, payload_json in self._resolution_json:
            try:
                value = json.loads(payload_json)
                _disclosure_resolution_from_dict(
                    self._registry,
                    value,
                    instrument_id=instrument_id,
                    knowledge_cutoff=self.knowledge_cutoff,
                    required_uses=self.required_uses,
                )
            except DisclosureCoverageError:
                raise
            except Exception as exc:
                raise DisclosureCoverageError(
                    "DISCLOSURE_SOURCE_EVIDENCE_UNAVAILABLE", "dispatch.coverage",
                    "registered source evidence could not be revalidated",
                ) from exc
            if _canonical_json(value) != payload_json:
                _fail("NEWS_DISPATCH_EVIDENCE_CHANGED", "dispatch.resolution", "frozen disclosure resolution changed")

    @property
    def resolutions(self) -> tuple[DisclosureCoverageResolution, ...]:
        """Return detached frozen per-instrument NEWS resolutions."""
        return tuple(
            _disclosure_resolution_from_dict(
                self._registry,
                json.loads(payload_json),
                instrument_id=instrument_id,
                knowledge_cutoff=self.knowledge_cutoff,
                required_uses=self.required_uses,
            )
            for instrument_id, payload_json in self._resolution_json
        )


def result_digest_for(value: Mapping[str, Any]) -> str:
    """Return the structural digest; this is integrity only, never authority."""
    cloned = _clone_json(value, "coverage")
    body = _object(cloned, "coverage")
    body.pop("result_digest", None)
    return _sha256_text(_canonical_json(body))


def _check_interval_coverage(raw: Any, status: str) -> dict[str, Any]:
    coverage = _object(raw, "coverage")
    _exact_keys(coverage, _COVERAGE_KEYS, "coverage")
    for key in ("applicable_intervals", "covered_intervals", "uncovered_intervals", "closure_refs", "contradiction_refs"):
        if type(coverage[key]) is not list:
            _fail("STRUCTURE_INVALID", f"coverage.{key}", "expected a JSON array")
    if not coverage["applicable_intervals"]:
        _fail("COVERAGE_INCOMPLETE", "coverage.applicable_intervals", "at least one applicable interval is required")
    try:
        applicable = [_interval(item, f"coverage.applicable_intervals[{i}]") for i, item in enumerate(coverage["applicable_intervals"])]
        covered = [_interval(item, f"coverage.covered_intervals[{i}]") for i, item in enumerate(coverage["covered_intervals"])]
        uncovered = [_interval(item, f"coverage.uncovered_intervals[{i}]") for i, item in enumerate(coverage["uncovered_intervals"])]
        complete = _covers(applicable, covered)
    except IRValidationError as exc:
        raise DisclosureCoverageError(exc.code, exc.location, exc.message) from exc
    _string(coverage["method"], "coverage.method")
    _string(coverage["coverage_standard_ref"], "coverage.coverage_standard_ref")
    for i, ref in enumerate(coverage["closure_refs"]):
        _reference(ref, f"coverage.closure_refs[{i}]")
    for i, ref in enumerate(coverage["contradiction_refs"]):
        _reference(ref, f"coverage.contradiction_refs[{i}]")
    if status in {"PRESENT", "NO_EVENT"}:
        if not complete or uncovered or coverage["uncovered_intervals"]:
            _fail("COVERAGE_INCOMPLETE", "coverage", "qualified results require full interval coverage")
        if not coverage["closure_refs"] or coverage["contradiction_refs"] or coverage["method"] == "UNKNOWN":
            _fail("COVERAGE_INCOMPLETE", "coverage", "qualified results require closed contradiction-free coverage")
        if status == "NO_EVENT" and not complete:
            _fail("COVERAGE_INCOMPLETE", "coverage", "NO_EVENT requires full coverage")
    return coverage


def _validate_record_shape(raw: Any, index: int, request: DisclosureCoverageRequest, contract: DisclosureProviderContract) -> dict[str, Any]:
    location = f"records[{index}]"
    row = _object(raw, location)
    _exact_keys(row, _RECORD_KEYS, location)
    for name in ("document_id", "revision_id", "issuer_ref", "instrument_id", "document_type", "title", "extractor_contract_id"):
        _string(row[name], f"{location}.{name}")
    if row["issuer_ref"] != request.issuer_ref or row["instrument_id"] != request.instrument_id:
        _fail("DISCLOSURE_SCOPE_MISMATCH", location, "record issuer or instrument differs from requested scope")
    if row["document_type"] not in request.document_types:
        _fail("DISCLOSURE_SCOPE_MISMATCH", f"{location}.document_type", "document type is outside the requested set")
    if row["extractor_contract_id"] != contract.extractor_contract_id:
        _fail("EXTRACTOR_CONTRACT_MISMATCH", f"{location}.extractor_contract_id", "extractor is not registered for this source")
    _valid_https_url(row["source_url"], f"{location}.source_url")
    published = _instant(row["published_at"], f"{location}.published_at")
    available = _instant(row["available_at"], f"{location}.available_at")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    start, end = _instant(request.start_at, "request.start_at"), _instant(request.end_at, "request.end_at")
    if published > available or available > cutoff or published < start or published >= end:
        _fail("DISCLOSURE_TIME_INVALID", location, "publication/availability time is outside the closed as-of query")
    if not isinstance(row["time_precision"], str) or row["time_precision"] not in {"EXACT", "DATE"}:
        _fail("TIME_PRECISION_INVALID", f"{location}.time_precision", "expected EXACT or DATE")
    if row["time_precision"] == "DATE":
        next_day = datetime.combine(published.date() + timedelta(days=1), datetime.min.time(), published.tzinfo)
        if available < next_day:
            _fail("DATE_PRECISION_NOT_CONSERVATIVE", f"{location}.available_at", "DATE-only publication is unavailable until the next local-date boundary")
    upstream = row["upstream_updated_at"]
    if upstream is not None and _instant(upstream, f"{location}.upstream_updated_at") > cutoff:
        _fail("FUTURE_REVISION_LEAK", f"{location}.upstream_updated_at", "future update time cannot enter an as-of result")
    withdrawn = row["withdrawn_at"]
    if withdrawn is not None:
        if _instant(withdrawn, f"{location}.withdrawn_at") < available or _instant(withdrawn, f"{location}.withdrawn_at") > cutoff:
            _fail("FUTURE_REVISION_LEAK", f"{location}.withdrawn_at", "withdrawal must be at or before the requested cutoff")
    body_text = _string(row["body_text"], f"{location}.body_text")
    if len(body_text.encode("utf-8")) > MAX_DISCLOSURE_BODY_TEXT_BYTES:
        _fail("DISCLOSURE_BODY_LIMIT_EXCEEDED", f"{location}.body_text", "body text exceeds the non-truncating evidence bound")
    content_hash = _digest(row["content_sha256"], f"{location}.content_sha256")
    body_hash = _digest(row["body_text_sha256"], f"{location}.body_text_sha256")
    if _sha256_text(row["body_text"]) != body_hash:
        _fail("BODY_TEXT_DIGEST_INVALID", f"{location}.body_text_sha256", "body text digest mismatch")
    artifact_ref = _artifact_reference(row["content_ref"], contract.provider_contract_id, f"{location}.content_ref")
    embedded_digest = _parse_artifact_digest(artifact_ref)
    if embedded_digest is not None and embedded_digest != content_hash:
        _fail("SOURCE_ARTIFACT_DIGEST_INVALID", f"{location}.content_ref", "content reference does not bind the declared raw digest")
    supersedes = row["supersedes_revision_id"]
    if supersedes is not None:
        _string(supersedes, f"{location}.supersedes_revision_id")
    return row


def _check_artifact(row: Mapping[str, Any], contract: DisclosureProviderContract) -> None:
    ref = _artifact_reference(row["content_ref"], contract.provider_contract_id, "record.content_ref")
    try:
        raw = contract.read_artifact(ref, row["content_sha256"])
    except Exception as exc:
        raise DisclosureCoverageError("SOURCE_ARTIFACT_NOT_READY", "record.content_ref", "registered source artifact reader failed") from exc
    if type(raw) is not bytes:
        _fail("SOURCE_ARTIFACT_NOT_READY", "record.content_ref", "registered reader did not resolve protected source bytes")
    if len(raw) > MAX_DISCLOSURE_ARTIFACT_BYTES:
        _fail("DISCLOSURE_ARTIFACT_LIMIT_EXCEEDED", "record.content_ref", "source artifact exceeds the non-truncating read bound")
    if _sha256_bytes(raw) != row["content_sha256"]:
        _fail("SOURCE_ARTIFACT_DIGEST_INVALID", "record.content_sha256", "source bytes do not match the declared hash")
    try:
        extracted = contract.extract_text(raw)
    except Exception as exc:
        raise DisclosureCoverageError("DISCLOSURE_EXTRACTION_FAILED", "record.body_text", "registered extractor failed") from exc
    if not isinstance(extracted, str) or extracted != row["body_text"]:
        _fail("DISCLOSURE_EXTRACTION_MISMATCH", "record.body_text", "visible body does not match the registered raw-source extractor")


def _validate_clock_reading(reading: Any, contract: DisclosureProviderContract) -> tuple[str, str]:
    if type(reading) is not ClockReading:
        _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "time_basis.acquired_at", "source acquisition requires the original ClockReading type")
    lower = reading.lower
    upper = reading.upper
    if lower.tzinfo is None or lower.utcoffset() is None or upper.tzinfo is None or upper.utcoffset() is None or lower > upper:
        _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "time_basis.acquired_at", "clock reading is invalid")
    try:
        trusted = contract.verify_trusted_clock(reading)
    except Exception as exc:
        raise DisclosureCoverageError("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "time_basis.acquired_at", "trusted clock validation failed") from exc
    if trusted is not True:
        _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "time_basis.acquired_at", "clock reading is not qualified by the owning resource")
    return lower.isoformat(), upper.isoformat()


def _evidence_receipt(contract: DisclosureProviderContract, reference: str, kind: str, query_digest: str) -> tuple[DisclosureEvidenceReceipt, dict[str, Any]]:
    _reference(reference, "source_evidence_refs[]")
    try:
        receipt = contract.read_evidence(reference)
    except Exception as exc:
        raise DisclosureCoverageError("SOURCE_EVIDENCE_UNAVAILABLE", "source_evidence_refs[]", "registered evidence reader failed") from exc
    if type(receipt) is not DisclosureEvidenceReceipt:
        _fail("SOURCE_EVIDENCE_UNAVAILABLE", "source_evidence_refs[]", "durable registered receipt was not found")
    if receipt.reference != reference or receipt.provider_contract_id != contract.provider_contract_id or receipt.kind != kind:
        _fail("SOURCE_EVIDENCE_MISMATCH", "source_evidence_refs[]", "receipt identity or type differs from the registered contract")
    payload = receipt.payload()
    if kind == "QUERY_PAGE":
        _exact_keys(payload, _PAGE_RECEIPT_KEYS, f"receipt[{reference}]")
    elif kind == "ACQUISITION":
        _exact_keys(payload, _ACQUISITION_RECEIPT_KEYS, f"receipt[{reference}]")
    elif kind == "ISSUER_MAPPING":
        _exact_keys(payload, _ISSUER_RECEIPT_KEYS, f"receipt[{reference}]")
    elif kind == "RIGHTS":
        _exact_keys(payload, _RIGHTS_RECEIPT_KEYS, f"receipt[{reference}]")
    elif kind == "RIGHTS_BASIS":
        _exact_keys(payload, {"basis_id", "permitted_uses", "limitations"}, f"receipt[{reference}]")
    elif kind == "REVISION_LEDGER":
        _exact_keys(payload, _REVISION_RECEIPT_KEYS, f"receipt[{reference}]")
    elif kind == "SOURCE_CAPTURE":
        _exact_keys(payload, _SOURCE_CAPTURE_KEYS, f"receipt[{reference}]")
    else:
        _fail("SOURCE_EVIDENCE_MISMATCH", "source_evidence_refs[]", "unsupported source receipt kind")
    if payload.get("query_digest") != query_digest and kind not in {"RIGHTS_BASIS"}:
        _fail("SOURCE_EVIDENCE_MISMATCH", f"receipt[{reference}].query_digest", "receipt is bound to another query")
    return receipt, payload


def _read_revision_ledger(
    contract: DisclosureProviderContract, artifact_ref: str, expected_sha256: str,
    receipt_payload: Mapping[str, Any], request: DisclosureCoverageRequest,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    ref = _artifact_reference(artifact_ref, contract.provider_contract_id, "time_basis.revision_ledger_ref")
    embedded_digest = _parse_artifact_digest(ref)
    if embedded_digest is not None and embedded_digest != expected_sha256:
        _fail("REVISION_LEDGER_DIGEST_INVALID", "time_basis.revision_ledger_ref", "ledger reference and digest differ")
    try:
        raw = contract.read_artifact(ref, expected_sha256)
    except Exception as exc:
        raise DisclosureCoverageError("REVISION_LEDGER_NOT_READY", "time_basis.revision_ledger_ref", "registered revision ledger reader failed") from exc
    if type(raw) is not bytes:
        _fail("REVISION_LEDGER_DIGEST_INVALID", "time_basis.revision_ledger_sha256", "registered reader did not return the proven ledger bytes")
    # Check the source-owned byte envelope before hashing, decoding, or parsing.
    # Revision ledgers are untrusted persisted input just like public receipts;
    # parsing first lets a tiny deeply nested document consume the JSON parser's
    # recursion budget before the domain validator can reject it.
    if len(raw) > MAX_DISCLOSURE_ARTIFACT_BYTES:
        _fail("DISCLOSURE_INPUT_LIMIT_EXCEEDED", "time_basis.revision_ledger_ref", "revision ledger exceeds the non-truncating byte bound")
    if _sha256_bytes(raw) != expected_sha256:
        _fail("REVISION_LEDGER_DIGEST_INVALID", "time_basis.revision_ledger_sha256", "registered reader did not return the proven ledger bytes")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise DisclosureCoverageError("REVISION_LEDGER_INVALID", "time_basis.revision_ledger_ref", "ledger is not UTF-8 JSON") from exc
    try:
        _preflight_json_text(text, MAX_DISCLOSURE_ARTIFACT_BYTES, "revision_ledger")
    except DisclosureCoverageError as exc:
        if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED":
            raise
        raise DisclosureCoverageError("REVISION_LEDGER_INVALID", "time_basis.revision_ledger_ref", "ledger JSON structure is invalid") from exc

    def reject_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON object key")
            result[key] = value
        return result

    try:
        ledger = json.loads(text, object_pairs_hook=reject_duplicate_keys)
        ledger = _object(ledger, "revision_ledger")
        _exact_keys(ledger, _LEDGER_KEYS, "revision_ledger")
    except DisclosureCoverageError as exc:
        raise DisclosureCoverageError("REVISION_LEDGER_INVALID", "time_basis.revision_ledger_ref", "ledger JSON shape is invalid") from exc
    except (ValueError, RecursionError) as exc:
        raise DisclosureCoverageError("REVISION_LEDGER_INVALID", "time_basis.revision_ledger_ref", "ledger JSON shape is invalid") from exc
    if ledger["schema_id"] != REVISION_LEDGER_SCHEMA or ledger["provider_contract_id"] != contract.provider_contract_id:
        _fail("REVISION_LEDGER_INVALID", "revision_ledger", "ledger schema or provider contract differs")
    if ledger["instrument_id"] != request.instrument_id or ledger["issuer_ref"] != request.issuer_ref:
        _fail("REVISION_LEDGER_SCOPE_MISMATCH", "revision_ledger", "ledger does not cover the requested instrument/issuer")
    complete = _instant(ledger["complete_through"], "revision_ledger.complete_through")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    if complete < cutoff or receipt_payload["complete_through"] != ledger["complete_through"]:
        _fail("REVISION_HISTORY_INCOMPLETE", "revision_ledger.complete_through", "revision ledger is not complete through the requested cutoff")
    if receipt_payload["ledger_ref"] != ref or receipt_payload["ledger_sha256"] != expected_sha256:
        _fail("REVISION_LEDGER_RECEIPT_MISMATCH", "revision_ledger", "source receipt does not bind the read ledger")
    if receipt_payload["instrument_id"] != request.instrument_id or receipt_payload["issuer_ref"] != request.issuer_ref:
        _fail("REVISION_LEDGER_RECEIPT_MISMATCH", "revision_ledger", "source receipt scope differs")
    revisions_raw = ledger["revisions"]
    if type(revisions_raw) is not list:
        _fail("REVISION_LEDGER_INVALID", "revision_ledger.revisions", "expected a JSON array")
    revisions: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for index, item in enumerate(revisions_raw):
        revision = _object(item, f"revision_ledger.revisions[{index}]")
        _exact_keys(revision, _LEDGER_REVISION_KEYS, f"revision_ledger.revisions[{index}]")
        for field in ("document_id", "revision_id", "document_type", "content_sha256"):
            _string(revision[field], f"revision_ledger.revisions[{index}].{field}")
        _digest(revision["content_sha256"], f"revision_ledger.revisions[{index}].content_sha256")
        if revision["document_type"] not in request.document_types:
            _fail("REVISION_LEDGER_SCOPE_MISMATCH", f"revision_ledger.revisions[{index}].document_type", "revision is outside requested document types")
        published = _instant(revision["published_at"], f"revision_ledger.revisions[{index}].published_at")
        available = _instant(revision["available_at"], f"revision_ledger.revisions[{index}].available_at")
        if published > available or available > complete:
            _fail("REVISION_LEDGER_INVALID", f"revision_ledger.revisions[{index}]", "revision chronology exceeds complete-through")
        if not isinstance(revision["time_precision"], str) or revision["time_precision"] not in {"EXACT", "DATE"}:
            _fail("REVISION_LEDGER_INVALID", f"revision_ledger.revisions[{index}].time_precision", "unknown precision")
        if revision["time_precision"] == "DATE":
            next_day = datetime.combine(published.date() + timedelta(days=1), datetime.min.time(), published.tzinfo)
            if available < next_day:
                _fail("DATE_PRECISION_NOT_CONSERVATIVE", f"revision_ledger.revisions[{index}].available_at", "DATE-only revision is unavailable before the next local-date boundary")
        supersedes = revision["supersedes_revision_id"]
        if supersedes is not None:
            _string(supersedes, f"revision_ledger.revisions[{index}].supersedes_revision_id")
        withdrawn = revision["withdrawn_at"]
        if withdrawn is not None:
            withdrawal_time = _instant(withdrawn, f"revision_ledger.revisions[{index}].withdrawn_at")
            if withdrawal_time < available or withdrawal_time > complete:
                _fail("REVISION_LEDGER_INVALID", f"revision_ledger.revisions[{index}].withdrawn_at", "withdrawal is outside the complete ledger interval")
        identity = (revision["document_id"], revision["revision_id"])
        if identity in seen:
            _fail("REVISION_LEDGER_INVALID", "revision_ledger.revisions", "duplicate document revision")
        seen.add(identity)
        revisions.append(revision)
    revisions_sha = _sha256_text(_canonical_json(revisions))
    if receipt_payload["revisions_sha256"] != revisions_sha:
        _fail("REVISION_LEDGER_RECEIPT_MISMATCH", "revision_ledger.revisions", "receipt does not bind complete revision rows")
    if not _linear_revision_chains(revisions):
        _fail("REVISION_CHAIN_INCOMPLETE", "revision_ledger.revisions", "supersedes chain is missing, cyclic, branched, or time-inconsistent")
    return ledger, revisions


def _linear_revision_chains(revisions: Sequence[Mapping[str, Any]]) -> bool:
    groups: dict[str, list[Mapping[str, Any]]] = {}
    for row in revisions:
        groups.setdefault(row["document_id"], []).append(row)
    for group in groups.values():
        ordered = sorted(group, key=lambda row: (_instant(row["available_at"], "revision.available_at"), row["revision_id"]))
        seen_ids: set[str] = set()
        previous: str | None = None
        for row in ordered:
            revision_id = row["revision_id"]
            if revision_id in seen_ids or row["supersedes_revision_id"] != previous:
                return False
            if previous is not None and _instant(row["available_at"], "revision.available_at") <= _instant(ordered[len(seen_ids) - 1]["available_at"], "revision.available_at"):
                return False
            seen_ids.add(revision_id)
            previous = revision_id
    return True


def select_as_of_versions(revisions: Sequence[Mapping[str, Any]], cutoff: str) -> dict[str, Mapping[str, Any]]:
    """Select the latest publisher-proven version available at `cutoff` per document."""
    point = _instant(cutoff, "knowledge_cutoff")
    if not isinstance(revisions, (list, tuple)):
        _fail("REVISION_LEDGER_INVALID", "revisions", "expected revision sequence")
    for index, row in enumerate(revisions):
        if not isinstance(row, Mapping):
            _fail("REVISION_LEDGER_INVALID", f"revisions[{index}]", "expected revision object")
        _exact_keys(row, _LEDGER_REVISION_KEYS, f"revisions[{index}]")
        for name in ("document_id", "revision_id", "document_type"):
            _string(row[name], f"revisions[{index}].{name}")
        _instant(row["available_at"], f"revisions[{index}].available_at")
        if row["supersedes_revision_id"] is not None:
            _string(row["supersedes_revision_id"], f"revisions[{index}].supersedes_revision_id")
    if not _linear_revision_chains(revisions):
        _fail("REVISION_CHAIN_INCOMPLETE", "revisions", "cannot select from an invalid supersedes chain")
    selected: dict[str, Mapping[str, Any]] = {}
    for row in revisions:
        if _instant(row["available_at"], "revision.available_at") <= point:
            current = selected.get(str(row["document_id"]))
            if current is None or _instant(row["available_at"], "revision.available_at") > _instant(current["available_at"], "revision.available_at"):
                selected[str(row["document_id"])] = row
    return {key: selected[key] for key in sorted(selected)}


def _check_pages(
    contract: DisclosureProviderContract,
    page_refs: Sequence[str],
    query_digest: str,
    request: DisclosureCoverageRequest,
    records: Sequence[Mapping[str, Any]],
    source_as_of: str,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if not page_refs:
        _fail("QUERY_NOT_CLOSED", "query.pagination", "at least one terminal page receipt is required")
    if len(page_refs) > MAX_PAGES_PER_COVERAGE:
        _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "query.pagination.page_count", "query exceeds the non-truncating page bound")
    if len(records) > MAX_RECORDS_PER_COVERAGE:
        _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "query.pagination.record_count", "query exceeds the non-truncating record bound")
    record_by_id = {row["document_id"]: row for row in records}
    if len(record_by_id) != len(records):
        _fail("DISCLOSURE_DUPLICATE", "records", "a query must return one as-of version per document")
    receipts: list[dict[str, Any]] = []
    all_ids: list[str] = []
    expected_cursor: str | None = None
    stable_view: str | None = None
    total: int | None = None
    final_cursor: str | None = None
    for index, reference in enumerate(page_refs, start=1):
        _, payload = _evidence_receipt(contract, reference, "QUERY_PAGE", query_digest)
        _strict_int(payload["page_number"], f"receipt[{reference}].page_number", minimum=1)
        _strict_int(payload["page_count"], f"receipt[{reference}].page_count", minimum=1)
        _strict_int(payload["record_count"], f"receipt[{reference}].record_count")
        if payload["page_number"] != index or payload["page_count"] != len(page_refs):
            _fail("QUERY_PAGE_SEQUENCE_INVALID", f"receipt[{reference}]", "page numbering is not contiguous")
        ids = payload["record_ids"]
        if type(ids) is not list or any(not isinstance(item, str) or not item for item in ids):
            _fail("QUERY_PAGE_INVALID", f"receipt[{reference}].record_ids", "page document IDs must be a string array")
        if len(set(ids)) != len(ids) or payload["record_count"] != len(ids):
            _fail("QUERY_PAGE_INVALID", f"receipt[{reference}].record_count", "page count does not match unique record IDs")
        _strict_int(payload["reported_total"], f"receipt[{reference}].reported_total")
        if total is None:
            total = payload["reported_total"]
        elif total != payload["reported_total"]:
            _fail("QUERY_TOTAL_MISMATCH", "query.pagination.reported_total", "page totals changed during query")
        _reference(payload["cursor_out"], f"receipt[{reference}].cursor_out")
        _reference(payload["stable_view_ref"], f"receipt[{reference}].stable_view_ref")
        if payload["cursor_in"] != expected_cursor:
            _fail("QUERY_CURSOR_MISMATCH", f"receipt[{reference}].cursor_in", "page cursor chain is broken")
        if stable_view is None:
            stable_view = payload["stable_view_ref"]
        elif stable_view != payload["stable_view_ref"]:
            _fail("QUERY_VIEW_UNSTABLE", f"receipt[{reference}].stable_view_ref", "source view changed between pages")
        if not _same_instant(payload["source_as_of"], source_as_of):
            _fail("QUERY_VIEW_UNSTABLE", f"receipt[{reference}].source_as_of", "page source time differs from batch")
        terminal = payload["terminal"]
        if type(terminal) is not bool or terminal != (index == len(page_refs)):
            _fail("QUERY_NOT_CLOSED", f"receipt[{reference}].terminal", "only the final page may close the query")
        page_rows = [record_by_id[document_id] for document_id in ids if document_id in record_by_id]
        if len(page_rows) != len(ids) or _sha256_text(_canonical_json(page_rows)) != payload["records_sha256"]:
            _fail("QUERY_PAGE_RECORD_MISMATCH", f"receipt[{reference}].records_sha256", "page receipt does not bind the returned records")
        if any(document_id not in record_by_id for document_id in ids):
            _fail("QUERY_PAGE_RECORD_MISMATCH", f"receipt[{reference}].record_ids", "page refers to a record absent from the batch")
        all_ids.extend(ids)
        expected_cursor = payload["cursor_out"]
        final_cursor = expected_cursor
        receipts.append(payload)
    if len(set(all_ids)) != len(all_ids) or set(all_ids) != set(record_by_id):
        _fail("QUERY_PAGE_RECORD_MISMATCH", "query.pagination", "pages do not cover every record exactly once")
    if total != len(records):
        _fail("QUERY_TOTAL_MISMATCH", "query.pagination.reported_total", "reported total differs from the deduplicated as-of records")
    if total is None or stable_view is None or final_cursor is None:
        _fail("QUERY_NOT_CLOSED", "query.pagination", "query lacks a stable view or terminal cursor")
    pagination = {
        "page_count": len(page_refs),
        "record_count": len(records),
        "reported_total": total,
        "final_cursor_ref": final_cursor,
        "stable_view_ref": stable_view,
        "closed": True,
    }
    return receipts, pagination


def _source_capture_read_artifact(
    contract: DisclosureProviderContract, reference: str, expected_sha256: str, location: str,
) -> bytes:
    ref = _artifact_reference(reference, contract.provider_contract_id, location)
    expected = _digest(expected_sha256, f"{location}.sha256")
    if _parse_artifact_digest(ref) != expected:
        _fail("SOURCE_CAPTURE_ARTIFACT_MISMATCH", location, "captured artifact reference and hash differ")
    try:
        raw = contract.read_artifact(ref, expected)
    except Exception as exc:
        raise DisclosureCoverageError("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", location, "registered source artifact reader failed") from exc
    if type(raw) is not bytes:
        _fail("SOURCE_CAPTURE_ARTIFACT_UNAVAILABLE", location, "registered reader did not resolve exact source bytes")
    if len(raw) > MAX_DISCLOSURE_ARTIFACT_BYTES:
        _fail("DISCLOSURE_ARTIFACT_LIMIT_EXCEEDED", location, "captured source object exceeds the non-truncating byte bound")
    if _sha256_bytes(raw) != expected:
        _fail("SOURCE_CAPTURE_ARTIFACT_DIGEST_INVALID", location, "captured source bytes do not match their hash")
    return raw


def _validate_source_capture(
    contract: DisclosureProviderContract,
    payload: Mapping[str, Any],
    *,
    request: DisclosureCoverageRequest,
    query_digest: str,
    page_refs: Sequence[str],
    records: Sequence[Mapping[str, Any]],
) -> None:
    """Re-open exact source request/page/document bytes through the registered reader."""
    _exact_keys(payload, _SOURCE_CAPTURE_KEYS, "source_capture")
    if payload.get("schema_id") != DISCLOSURE_SOURCE_CAPTURE_SCHEMA:
        _fail("SOURCE_CAPTURE_SCHEMA_INVALID", "source_capture.schema_id", "unsupported source capture schema")
    if payload.get("query_digest") != query_digest or payload.get("query_identity") != request.query_identity():
        _fail("SOURCE_CAPTURE_QUERY_MISMATCH", "source_capture.query_identity", "capture does not bind the exact request query")
    capture_status = payload.get("capture_status")
    if capture_status not in _SOURCE_CAPTURE_SUCCESS_STATUSES:
        _fail("SOURCE_CAPTURE_NOT_COMPLETE", "source_capture.capture_status", "failed or uncertain source attempts cannot qualify coverage")
    if payload.get("failure_code") is not None:
        _fail("SOURCE_CAPTURE_STATUS_INVALID", "source_capture.failure_code", "successful source capture cannot contain a failure code")
    if (capture_status == "EMPTY_RESULT") != (len(records) == 0):
        _fail("SOURCE_CAPTURE_STATUS_MISMATCH", "source_capture.capture_status", "empty and present source captures must remain distinct")
    if payload.get("rights_status") != "UNKNOWN":
        _fail("SOURCE_CAPTURE_STATUS_INVALID", "source_capture.rights_status", "archive cannot self-qualify source-use rights")
    if payload.get("revision_status") != "UNKNOWN" or payload.get("retraction_status") != "UNKNOWN":
        _fail("SOURCE_CAPTURE_STATUS_INVALID", "source_capture.revision_status", "archive cannot self-qualify revision or retraction completeness")

    request_ref = payload.get("request_ref")
    request_hash = payload.get("request_sha256")
    if type(request_ref) is not str or type(request_hash) is not str:
        _fail("SOURCE_CAPTURE_BYTES_MISSING", "source_capture.request_ref", "successful capture requires exact query parameter bytes")
    request_bytes = _source_capture_read_artifact(contract, request_ref, request_hash, "source_capture.request_ref")
    if len(request_bytes) > 256 * 1024:
        _fail("SOURCE_CAPTURE_BYTES_INVALID", "source_capture.request_ref", "captured query parameter bytes exceed the request bound")

    pages = payload.get("pages")
    if type(pages) is not list or len(pages) != len(page_refs) or not pages:
        _fail("SOURCE_CAPTURE_PAGE_MISMATCH", "source_capture.pages", "raw page capture count differs from the closed query")
    if len(pages) > MAX_PAGES_PER_COVERAGE:
        _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "source_capture.pages", "raw source capture exceeds the page bound")
    for index, (page, page_ref) in enumerate(zip(pages, page_refs, strict=True)):
        location = f"source_capture.pages[{index}]"
        page = _object(page, location)
        _exact_keys(page, _SOURCE_CAPTURE_PAGE_KEYS, location)
        if type(page.get("page_number")) is not int or page["page_number"] != index + 1 or page.get("page_receipt_ref") != page_ref:
            _fail("SOURCE_CAPTURE_PAGE_MISMATCH", location, "raw page capture is not bound to the exact ordered page receipt")
        _, page_payload = _evidence_receipt(contract, page_ref, "QUERY_PAGE", query_digest)
        if any(page.get(key) != page_payload.get(key) for key in (
            "cursor_in", "cursor_out", "stable_view_ref", "source_as_of", "record_ids",
        )):
            _fail("SOURCE_CAPTURE_PAGE_MISMATCH", location, "raw page metadata differs from the durable query-page receipt")
        page_request_bytes = _source_capture_read_artifact(
            contract, page["request_ref"], page["request_sha256"], f"{location}.request_ref"
        )
        if len(page_request_bytes) > 256 * 1024:
            _fail("SOURCE_CAPTURE_BYTES_INVALID", f"{location}.request_ref", "captured page request exceeds the request bound")
        _source_capture_read_artifact(contract, page["response_ref"], page["response_sha256"], f"{location}.response_ref")

    documents = payload.get("documents")
    if type(documents) is not list or len(documents) != len(records):
        _fail("SOURCE_CAPTURE_DOCUMENT_MISMATCH", "source_capture.documents", "raw document artifact set differs from source records")
    expected_document_rows = [
        {"document_id": row["document_id"], "content_ref": row["content_ref"], "content_sha256": row["content_sha256"]}
        for row in records
    ]
    expected_document_rows.sort(key=lambda item: item["document_id"])
    for index, row in enumerate(documents):
        row = _object(row, f"source_capture.documents[{index}]")
        _exact_keys(row, _SOURCE_CAPTURE_DOCUMENT_KEYS, f"source_capture.documents[{index}]")
        _artifact_reference(row["content_ref"], contract.provider_contract_id, f"source_capture.documents[{index}].content_ref")
    if documents != expected_document_rows:
        _fail("SOURCE_CAPTURE_DOCUMENT_MISMATCH", "source_capture.documents", "document artifacts do not bind the exact normalized source records")

    source_times = payload.get("source_times")
    if type(source_times) is not list or len(source_times) != len(records):
        _fail("SOURCE_CAPTURE_TIME_MISMATCH", "source_capture.source_times", "source time metadata differs from the record set")
    expected_times = [
        {
            "document_id": row["document_id"],
            "published_at": row["published_at"],
            "available_at": row["available_at"],
            "time_precision": row["time_precision"],
            "upstream_updated_at": row["upstream_updated_at"],
            "supersedes_revision_id": row["supersedes_revision_id"],
            "withdrawn_at": row["withdrawn_at"],
        }
        for row in records
    ]
    expected_times.sort(key=lambda item: item["document_id"])
    for index, row in enumerate(source_times):
        row = _object(row, f"source_capture.source_times[{index}]")
        _exact_keys(row, _SOURCE_CAPTURE_TIME_KEYS, f"source_capture.source_times[{index}]")
    if source_times != expected_times:
        _fail("SOURCE_CAPTURE_TIME_MISMATCH", "source_capture.source_times", "source publication/revision precision was altered")


class EquityDisclosureProviderRegistry:
    """Exact source adapter registry; production qualification is resource-owned."""

    def __init__(
        self,
        contracts: Sequence[DisclosureProviderContract],
        *,
        profile_lease: Any = None,
        data_usage_capability_factory: Callable[..., Any] | None = None,
        require_data_usage: bool = False,
    ):
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        if type(contracts) not in {tuple, list}:
            _fail("DISCLOSURE_REGISTRY_INVALID", "registry.contracts", "expected a sequence")
        if type(require_data_usage) is not bool:
            _fail("DISCLOSURE_REGISTRY_INVALID", "registry.data_usage", "expected a strict boolean")
        if require_data_usage and (not contracts or not callable(data_usage_capability_factory)):
            _fail("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "registry.data_usage", "production sources require the original DATA capability factory")
        if data_usage_capability_factory is not None and not callable(data_usage_capability_factory):
            _fail("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "registry.data_usage", "DATA capability factory must be callable")
        if profile_lease is not None:
            from aq_next.persistence.profile_lease import ProfileLease

            if type(profile_lease) is not ProfileLease:
                _fail("DISCLOSURE_PROFILE_LEASE_INVALID", "registry.profile_lease", "exact profile lease required")
            try:
                profile_lease.assert_owner()
            except Exception as exc:
                raise DisclosureCoverageError("DISCLOSURE_PROFILE_LEASE_INVALID", "registry.profile_lease", "profile lease is not current") from exc
        built: dict[str, DisclosureProviderContract] = {}
        for item in contracts:
            if type(item) is not DisclosureProviderContract:
                _fail("DISCLOSURE_REGISTRY_INVALID", "registry.contracts", "provider contracts must use the exact registered type")
            _string(item.provider_contract_id, "registry.provider_contract_id")
            if not isinstance(item.adapter_type, type) or type(item.adapter) is not item.adapter_type or not callable(getattr(item.adapter, "fetch_disclosures", None)):
                _fail("DISCLOSURE_ADAPTER_UNREGISTERED", "registry.adapter", "adapter must match its exact registered concrete type")
            if any(not callable(callback) for callback in (item.read_evidence, item.read_artifact, item.extract_text, item.verify_trusted_clock, item.record_acquisition)):
                _fail("DISCLOSURE_REGISTRY_INVALID", "registry.readers", "all registered source readers must be callable")
            if item.resolve_request is not None and not callable(item.resolve_request):
                _fail("DISCLOSURE_REGISTRY_INVALID", "registry.request_resolver", "request resolver must be callable")
            if item.preflight_data_usage is not None and not callable(item.preflight_data_usage):
                _fail("DISCLOSURE_REGISTRY_INVALID", "registry.data_usage_preflight", "DATA preflight must be callable")
            if require_data_usage and not callable(item.preflight_data_usage):
                _fail("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "registry.data_usage_preflight", "production source requires a rights/configuration preflight")
            _string(item.extractor_contract_id, "registry.extractor_contract_id")
            if item.provider_contract_id in built:
                _fail("DISCLOSURE_REGISTRY_INVALID", "registry.provider_contract_id", "duplicate provider contract")
            built[item.provider_contract_id] = item
        self._contracts = MappingProxyType(built)
        self._profile_lease = profile_lease
        self._data_usage_capability_factory = data_usage_capability_factory
        self._require_data_usage = require_data_usage
        self._static_model_rights_lock = RLock()
        self._static_model_rights_generation = 1
        self._static_model_rights_revocation_generation = 0
        self._static_model_rights_issued: dict[int, StaticQualifiedDisclosureRightsCapability] = {}
        self._static_model_rights_revoked: set[int] = set()
        self._static_model_rights_closed = False
        self._personal_observation_owner = None

    def _bind_personal_observation_owner(self, owner) -> None:
        """Attach an exact original Resources reader; never register SOURCE."""
        from aq_next.data.cninfo_disclosure_adapter import CNInfoPersonalObservationOwner

        if (type(owner) is not CNInfoPersonalObservationOwner
                or owner._profile_lease is not self._profile_lease
                or owner._resources.equity_disclosure_registry is not self):
            _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "same original resource/profile owner required")
        owner.assert_current()
        with _news_rights_owner_mutation(self):
            if self._personal_observation_owner is not None or self._static_model_rights_closed:
                _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "owner cannot be rebound or reopened")
            self._personal_observation_owner = owner

    def _current_personal_observation_owner(self):
        from aq_next.data.cninfo_disclosure_adapter import CNInfoPersonalObservationOwner

        owner = self._personal_observation_owner
        if (type(owner) is not CNInfoPersonalObservationOwner
                or owner._profile_lease is not self._profile_lease
                or owner._resources.equity_disclosure_registry is not self
                or self._static_model_rights_closed):
            _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "original observation owner is unavailable")
        return owner.assert_current()

    def admit_candidate(
        self, candidate: object, *, subject: object,
    ) -> dict[str, object]:
        """Admit a CONFIG/6 /2 seed using this registry's static NEWS catalog.

        This projects the exact original provider/right declarations only. It
        never calls a disclosure adapter, reader, extractor, clock, or network,
        and it does not issue a static-rights capability.
        """
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            dispatch_config6_prospective_candidate,
            validate_config6_candidate_admission,
            validate_config6_prospective_subject,
        )

        try:
            verified = dispatch_config6_prospective_candidate(candidate)
            if type(verified) is not Config6ProspectiveCandidateV2:
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_INVALID",
                )
            verified_subject = validate_config6_prospective_subject(subject)
            if (
                verified_subject.account_id != verified.account_id
                or verified_subject.initial_cash_minor != verified.initial_cash_minor
                or verified_subject.profile_binding_hash != verified.profile_binding_hash
                or verified_subject.prospective_candidate_digest
                != verified.prospective_candidate_digest
            ):
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID",
                )
        except PaperAccountConfigError as exc:
            raise DisclosureCoverageError(
                "PAPER_CONFIG6_NEWS_SOURCE_CANDIDATE_INVALID",
                "rights.owner_generation.candidate",
                "an exact /2 candidate and its issued subject are required",
            ) from exc

        with _news_rights_owner_scope(
            self, mode="read", reset_reload=True,
        ) as state:
            generation, source_digest, source_ready, rights_ready = (
                _news_rights_snapshot_locked(self, state)
            )
            contracts_projection, _contracts_ready, _contract_count = (
                _news_rights_contract_projection_locked(self)
            )
            rights_projection, projected_source_ready, projected_rights_ready = (
                _news_rights_static_catalog_projection_locked(
                    self, contracts_projection,
                )
            )
            qualified_ids = sorted({
                row["provider_contract_id"]
                for row in rights_projection["rows"]
                if row.get("verified") is True
                and row.get("qualification") == "SOURCE"
                and row.get("supports_all_configured_equities") is True
                and REMOTE_MODEL_INPUT in row.get("permitted_uses", ())
                and type(row.get("provider_contract_id")) is str
            })
            candidate_scope_valid = (
                verified.server_defaults.get("universe_mode") == "ALL_MARKET"
            )
            admissible = bool(
                source_ready and rights_ready
                and projected_source_ready and projected_rights_ready
                and len(qualified_ids) == 1 and candidate_scope_valid
            )
            if admissible:
                source_projection: dict[str, object] | None = {
                    "news_source_provider_contract_ids": qualified_ids,
                    "owner_source_state_digest": source_digest,
                }
                code = None
            else:
                source_projection = None
                code = (
                    "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY"
                    if not source_ready or not projected_source_ready
                    else "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
                )
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "NEWS_RIGHTS",
                "state": "ADMISSIBLE" if admissible else "NOT_READY",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": generation,
                "revocation_generation": self._static_model_rights_revocation_generation,
                "code": code,
                "source_projection": source_projection,
            }
            try:
                return validate_config6_candidate_admission(
                    result,
                    expected_candidate_digest=verified.prospective_candidate_digest,
                    expected_owner="NEWS_RIGHTS",
                )
            except PaperAccountConfigError as exc:
                raise DisclosureCoverageError(
                    "PAPER_CONFIG6_NEWS_SOURCE_ADMISSION_INVALID",
                    "rights.owner_generation.admission",
                    "the original registry emitted an invalid admission",
                ) from exc

    def observe_config6_generation(self, *, subject: object):
        """Observe this exact NEWS_RIGHTS owner without materializing source state."""
        from aq_next.paper_account_config import (
            AdmissionBlocker, CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation, PaperAccountConfigError,
            validate_config6_owner_generation_observation,
            validate_config6_prospective_subject,
        )

        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise DisclosureCoverageError(
                "PAPER_CONFIG6_NEWS_SOURCE_SUBJECT_INVALID",
                "rights.owner_generation.subject",
                "an exact issued Config6ProspectiveSubject is required",
            ) from exc
        with _news_rights_owner_scope(
            self, mode="read", reset_reload=True,
        ) as state:
            generation, source_digest, source_ready, rights_ready = (
                _news_rights_snapshot_locked(self, state)
            )
            blockers = []
            if not source_ready:
                blockers.append(AdmissionBlocker(
                    "NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY",
                ))
            if not rights_ready:
                blockers.append(AdmissionBlocker(
                    "NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
                ))
            observation = Config6OwnerGenerationObservation(
                schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                owner_id="NEWS_RIGHTS",
                owner_instance_nonce=state.nonce,
                observation_generation=generation,
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=source_digest,
                state="READY" if rights_ready else "NOT_READY",
                blockers=tuple(blockers),
            )
            try:
                validate_config6_owner_generation_observation(
                    observation, expected_owner="NEWS_RIGHTS",
                    expected_subject_digest=(
                        verified_subject.prospective_candidate_digest
                    ),
                )
            except PaperAccountConfigError as exc:
                raise DisclosureCoverageError(
                    "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
                    "rights.owner_generation.observation",
                    "the original registry emitted an invalid owner observation",
                ) from exc
            _news_rights_recorded_observation_locked(
                self, state, observation,
            )
            return observation

    @contextmanager
    def pin_config6_generation(
        self, observed: object, *, own_commit_continuation: object | None = None,
    ):
        """Pin one exact NEWS_RIGHTS observation through the owner commit scope."""
        from aq_next.paper_account_config import (
            PaperAccountConfigError, validate_config6_owner_generation_observation,
        )

        if own_commit_continuation is not None:
            _news_rights_fail(
                "PAPER_CONFIG6_NEWS_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED",
                "NEWS_RIGHTS does not accept an own-commit continuation",
            )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="NEWS_RIGHTS",
            )
        except PaperAccountConfigError as exc:
            raise DisclosureCoverageError(
                "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
                "rights.owner_generation.observation",
                "an exact NEWS_RIGHTS owner observation is required",
            ) from exc
        with _news_rights_owner_scope(
            self, mode="pin", reset_reload=False,
        ) as state:
            issued = state.observations.get(id(verified))
            exact_issued = (
                issued is not None and issued[0]() is verified
                and issued[1] == _news_rights_observation_snapshot(verified)
            )
            if not exact_issued:
                _news_rights_fail(
                    "PAPER_CONFIG6_NEWS_SOURCE_OBSERVATION_INVALID",
                    "the observation was not issued by this registry instance",
                )
            generation, source_digest, source_ready, rights_ready = (
                _news_rights_snapshot_locked(self, state)
            )
            expected_blockers = []
            if not source_ready:
                expected_blockers.append(
                    ("NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_NOT_READY"),
                )
            if not rights_ready:
                expected_blockers.append((
                    "NEWS_RIGHTS", "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY",
                ))
            exact_current = (
                verified.owner_instance_nonce == state.nonce
                and verified.observation_generation == generation
                and verified.source_state_digest == source_digest
                and verified.state == ("READY" if rights_ready else "NOT_READY")
                and tuple((item.owner, item.code) for item in verified.blockers)
                    == tuple(expected_blockers)
            )
            if not exact_current:
                _news_rights_fail(
                    "PAPER_CONFIG6_NEWS_SOURCE_GENERATION_STALE",
                    "the NEWS_RIGHTS state changed after observation",
                )
            yield None

    @property
    def provider_contract_ids(self) -> tuple[str, ...]:
        return tuple(sorted(self._contracts))

    @_news_rights_protect_module_operation
    def configuration_readiness(self) -> dict[str, Any]:
        """Report source-owner readiness without fetching or claiming coverage."""
        contracts_projection, source_ready, _count = (
            _news_rights_contract_projection_locked(self)
        )
        _rights_projection, projected_source_ready, rights_ready = (
            _news_rights_static_catalog_projection_locked(
                self, contracts_projection,
            )
        )
        data_ready = bool(
            self._require_data_usage
            and callable(self._data_usage_capability_factory)
            and all(callable(item.preflight_data_usage) for item in self._contracts.values())
        )
        blockers = []
        if not source_ready or not projected_source_ready:
            blockers.append("PAPER_CONFIG6_NEWS_SOURCE_NOT_READY")
        if not rights_ready:
            blockers.append("PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY")
        if not data_ready:
            blockers.append("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY")
        return {
            "schema_id": "AQN-EQUITY-DISCLOSURE-REGISTRY-READINESS/1",
            "state": "READY" if not blockers else "NOT_READY",
            "provider_contract_ids": list(self.provider_contract_ids),
            "profile_bound": self._profile_lease is not None,
            "data_usage_ready": data_ready,
            "source_ready": bool(source_ready and projected_source_ready),
            "static_rights_ready": rights_ready,
            "blockers": blockers,
            "coverage_issued": False,
        }

    def _validate_static_model_rights_binding(
        self, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, symbols: tuple[str, ...], purpose: str,
    ):
        from aq_next.paper_application import PaperApplication
        from aq_next.paper_runtime_resources import (
            ModelQualificationProbeScope, PaperRuntimeResources,
        )
        from aq_next.persistence.profile_lease import ProfileLease

        if (
            type(self) is not EquityDisclosureProviderRegistry
            or type(resources) is not PaperRuntimeResources
            or resources.equity_disclosure_registry is not self
            or type(application) is not PaperApplication
            or getattr(application, "_runtime_qualification_resources", None) is not resources
            or getattr(application, "_profile_lease", None) is not profile_lease
            or getattr(application, "_spec", None) is None
            or type(profile_lease) is not ProfileLease
            or purpose != "MODEL_QUALIFICATION"
            or type(symbols) is not tuple or not symbols
            or any(type(item) is not str or not item for item in symbols)
            or len(set(symbols)) != len(symbols)
            or type(configuration_digest) is not str or _DIGEST_RE.fullmatch(configuration_digest) is None
            or type(resource_binding_digest) is not str or _DIGEST_RE.fullmatch(resource_binding_digest) is None
            or type(qualified_scope_digest) is not str or _DIGEST_RE.fullmatch(qualified_scope_digest) is None
        ):
            _fail("STATIC_MODEL_QUALIFICATION_BINDING_INVALID", "rights.binding", "exact owner bindings are required")
        scope_options = {}
        if application._spec.policy is not execution_policy:
            from aq_next.daily_scope_source import current_daily_scope_source_view

            market = getattr(resources.snapshot_resolver, "__self__", None)
            view = current_daily_scope_source_view(market)
            if (view is None or view.application is not application
                    or view.resources is not resources
                    or view.spec.policy is not execution_policy):
                _fail("STATIC_MODEL_QUALIFICATION_BINDING_INVALID", "rights.binding", "the original selected task is required")
            scope_options["daily_scope_task"] = view.task
        try:
            profile_lease.assert_owner()
            if getattr(application, "_closed", False):
                raise ValueError("application closed")
            runtime = getattr(application, "_runtime", None)
            if runtime is None or getattr(runtime, "_closed", False):
                raise ValueError("runtime closed")
            binding = PaperRuntimeResources.runtime_qualification_binding(resources)
            if binding.get("configuration_digest") != configuration_digest:
                raise ValueError("configuration changed")
            scope = PaperRuntimeResources.model_qualification_probe_scope(
                resources,
                application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, **scope_options,
            )
            if (
                type(scope) is not ModelQualificationProbeScope
                or scope.qualified_scope_digest != qualified_scope_digest
                or scope.symbols != symbols
                or scope.configuration_digest != configuration_digest
                or scope.resource_binding_digest != resource_binding_digest
            ):
                raise ValueError("qualified universe changed")
            return runtime, scope
        except DisclosureCoverageError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            _fail(
                code if type(code) is str else "STATIC_MODEL_QUALIFICATION_BINDING_CHANGED",
                "rights.binding", "the original local Resources/App/Lease binding no longer matches",
            )

    @_news_rights_protect_module_operation
    def issue_static_model_qualification_rights(
        self, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, symbols: tuple[str, ...],
        purpose: str,
    ) -> StaticQualifiedDisclosureRightsCapability | None:
        """Issue a local-only static rights capability from the module-owned catalog."""
        EquityDisclosureProviderRegistry._validate_static_model_rights_binding(
            self,
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, configuration_digest=configuration_digest,
            resource_binding_digest=resource_binding_digest,
            qualified_scope_digest=qualified_scope_digest, symbols=symbols, purpose=purpose,
        )
        with self._static_model_rights_lock:
            if self._static_model_rights_closed:
                _fail(
                    "STATIC_MODEL_QUALIFICATION_RIGHTS_REVOKED",
                    "rights.registry", "the original resource owner is closed",
                )
        candidates = []
        for provider_id, source in _AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES.items():
            if (
                type(source) is _StaticModelQualificationRightsSource
                and provider_id == source.provider_contract_id
                and provider_id in self._contracts
                and source.supports_all_configured_equities is True
                and REMOTE_MODEL_INPUT in source.permitted_uses
            ):
                candidates.append(source)
        if self._personal_observation_owner is not None:
            source = self._current_personal_observation_owner()
            if (source._resources is not resources or source._profile_lease is not profile_lease
                    or source.configuration_digest != configuration_digest):
                _fail("PERSONAL_NEWS_OWNER_INVALID", "personal_news", "source belongs to another account binding")
        else:
            if len(candidates) != 1:
                return None
            source = candidates[0]
        with _news_rights_owner_mutation(self) as owner_state:
            if self._static_model_rights_closed:
                _fail(
                    "STATIC_MODEL_QUALIFICATION_RIGHTS_REVOKED",
                    "rights.registry", "the original resource owner is closed",
                )
            generation = self._static_model_rights_generation
            revocation_generation = self._static_model_rights_revocation_generation
            capability = StaticQualifiedDisclosureRightsCapability(
                registry=self, source=source,
                revocation_generation=revocation_generation,
                registry_generation=generation,
                configuration_digest=configuration_digest,
                resource_binding_digest=resource_binding_digest,
                qualified_scope_digest=qualified_scope_digest,
                symbols=symbols, purpose=purpose,
                _token=_STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN,
            )
            self._static_model_rights_issued[capability._capability_id] = capability
            if source is self._personal_observation_owner:
                object.__setattr__(capability, "_personal_observation_owner", source)
            _news_rights_record_mutation_locked(
                owner_state, event="STATIC_RIGHTS_ISSUED",
                capability_id=capability._capability_id,
            )
            return capability

    @_news_rights_protect_module_operation
    def revalidate_static_model_qualification_rights(
        self, capability, *, resources, application, profile_lease, execution_policy,
        configuration_digest: str, resource_binding_digest: str,
        qualified_scope_digest: str, symbols: tuple[str, ...],
        purpose: str,
    ) -> StaticQualifiedDisclosureRightsCapability:
        if (
            type(capability) is not StaticQualifiedDisclosureRightsCapability
            or capability._token is not _STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN
            or capability._registry_ref() is not self
            or capability.purpose != purpose
            or capability.configuration_digest != configuration_digest
            or capability.resource_binding_digest != resource_binding_digest
            or capability.qualified_scope_digest != qualified_scope_digest
            or capability.symbols != symbols
        ):
            _fail("STATIC_MODEL_QUALIFICATION_RIGHTS_MISMATCH", "rights.capability", "capability binding changed")
        try:
            EquityDisclosureProviderRegistry._validate_static_model_rights_binding(
                self,
                resources=resources, application=application, profile_lease=profile_lease,
                execution_policy=execution_policy, configuration_digest=configuration_digest,
                resource_binding_digest=resource_binding_digest,
                qualified_scope_digest=qualified_scope_digest, symbols=symbols, purpose=purpose,
            )
        except Exception:
            EquityDisclosureProviderRegistry._revoke_static_model_qualification_rights_after_owner_change(
                self, capability,
            )
            raise
        source = _AUDITED_STATIC_MODEL_QUALIFICATION_SOURCES.get(capability.provider_contract_id)
        personal = capability.qualification == "PERSONAL_RESEARCH"
        if personal:
            try:
                source = self._current_personal_observation_owner()
                if (source._resources is not resources or source.configuration_digest != configuration_digest
                        or getattr(capability, "_personal_observation_owner", None) is not source):
                    raise ValueError()
            except Exception:
                self._revoke_static_model_qualification_rights_after_owner_change(capability)
                _fail("STATIC_MODEL_QUALIFICATION_RIGHTS_REVOKED", "rights.capability", "personal observation policy changed")
        with self._static_model_rights_lock:
            if (
                self._static_model_rights_issued.get(capability._capability_id) is not capability
                or capability._capability_id in self._static_model_rights_revoked
                or capability.registry_generation != self._static_model_rights_generation
                or capability.revocation_generation != self._static_model_rights_revocation_generation
                or (not personal and type(source) is not _StaticModelQualificationRightsSource)
                or (not personal and source.provider_contract_id not in self._contracts)
                or source.provider_contract_id != capability.provider_contract_id
                or source.source_generation != capability.source_generation
                or source.rights_generation != capability.rights_generation
                or source.evidence_digest != capability.evidence_digest
                or source.qualification != capability.qualification
                or (not personal and source.supports_all_configured_equities is not True)
                or (not personal and REMOTE_MODEL_INPUT not in source.permitted_uses)
            ):
                EquityDisclosureProviderRegistry._revoke_static_model_qualification_rights_after_owner_change(
                    self, capability,
                )
                _fail("STATIC_MODEL_QUALIFICATION_RIGHTS_REVOKED", "rights.capability", "source rights are no longer current")
        return capability

    @_news_rights_protect_module_operation
    def _revoke_static_model_qualification_rights_after_owner_change(self, capability) -> None:
        """Permanently deny a known-issued right after exact-owner revalidation fails."""
        with _news_rights_owner_mutation(self) as owner_state:
            if self._static_model_rights_issued.get(capability._capability_id) is capability:
                if capability._capability_id not in self._static_model_rights_revoked:
                    self._static_model_rights_revoked.add(capability._capability_id)
                    self._static_model_rights_revocation_generation += 1
                    _news_rights_record_mutation_locked(
                        owner_state, event="STATIC_RIGHTS_REVOKED",
                        capability_id=capability._capability_id,
                    )

    @_news_rights_protect_module_operation
    def revoke_static_model_qualification_rights(
        self, capability: StaticQualifiedDisclosureRightsCapability,
    ) -> None:
        if (
            type(capability) is not StaticQualifiedDisclosureRightsCapability
            or capability._token is not _STATIC_MODEL_RIGHTS_CAPABILITY_TOKEN
            or capability._registry_ref() is not self
        ):
            _fail("STATIC_MODEL_QUALIFICATION_RIGHTS_INVALID", "rights.capability", "only this owner can revoke its capability")
        with _news_rights_owner_mutation(self) as owner_state:
            if self._static_model_rights_issued.get(capability._capability_id) is not capability:
                _fail("STATIC_MODEL_QUALIFICATION_RIGHTS_INVALID", "rights.capability", "capability was not issued here")
            if capability._capability_id not in self._static_model_rights_revoked:
                self._static_model_rights_revoked.add(capability._capability_id)
                self._static_model_rights_revocation_generation += 1

                _news_rights_record_mutation_locked(
                    owner_state, event="STATIC_RIGHTS_REVOKED",
                    capability_id=capability._capability_id,
                )

    @_news_rights_protect_module_operation
    def revoke_all_static_model_qualification_rights(self) -> None:
        with _news_rights_owner_mutation(self) as owner_state:
            if self._static_model_rights_closed:
                return
            self._static_model_rights_closed = True
            self._static_model_rights_generation += 1
            self._static_model_rights_revocation_generation += 1
            self._static_model_rights_revoked.update(self._static_model_rights_issued)
            _news_rights_record_mutation_locked(
                owner_state, event="STATIC_RIGHTS_REVOKE_ALL",
            )
    def resolve_request(
        self, instrument_id: str, knowledge_cutoff: str,
    ) -> tuple[str, DisclosureCoverageRequest]:
        """Resolve one unambiguous issuer/query contract for a snapshot security."""
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        if type(instrument_id) is not str or _INSTRUMENT_RE.fullmatch(instrument_id) is None:
            _fail("INSTRUMENT_INVALID", "request.instrument_id", "expected canonical CN.SH/SZ/BJ security ID")
        _instant(knowledge_cutoff, "request.knowledge_cutoff")
        resolvers = 0
        matches: list[tuple[str, DisclosureCoverageRequest]] = []
        for provider_id in sorted(self._contracts):
            contract = self._contracts[provider_id]
            resolver = contract.resolve_request
            if resolver is None:
                continue
            resolvers += 1
            try:
                request = resolver(instrument_id, knowledge_cutoff)
            except Exception as exc:
                raise DisclosureCoverageError(
                    "DISCLOSURE_REQUEST_RESOLUTION_FAILED", "request.resolver",
                    "registered issuer/query resolver failed",
                ) from exc
            if request is None:
                continue
            if type(request) is not DisclosureCoverageRequest:
                _fail("DISCLOSURE_REQUEST_INVALID", "request.resolver", "resolver must return the exact immutable request type")
            if request.instrument_id != instrument_id or not _same_instant(request.knowledge_cutoff, knowledge_cutoff):
                _fail("DISCLOSURE_SCOPE_MISMATCH", "request.resolver", "resolver returned a different security or cutoff")
            matches.append((provider_id, request))
        if resolvers == 0:
            _fail("DISCLOSURE_REQUEST_RESOLVER_NOT_READY", "request.resolver", "no registered issuer/query resolver is available")
        if not matches:
            _fail("DISCLOSURE_ISSUER_UNRESOLVED", "request.resolver", "no registered source resolves this security")
        if len(matches) != 1:
            _fail("DISCLOSURE_PROVIDER_AMBIGUOUS", "request.resolver", "more than one registered source resolves this security")
        return matches[0]

    @_news_rights_protect_module_operation
    def resolve_coverage_result(
        self,
        instrument_id: str,
        knowledge_cutoff: str,
        *,
        source_clock: Callable[[], ClockReading],
        required_uses: Sequence[str] = REQUIRED_LOCAL_USES,
    ) -> DisclosureCoverageResolution:
        """Return validated NEWS coverage or an explicit per-instrument gap.

        The only paths to PRESENT and NO_EVENT are a resolved exact source
        contract, successful acquisition, and a second registry validation of
        the returned durable coverage under the requested uses and cutoff.
        """
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        if type(instrument_id) is not str or _INSTRUMENT_RE.fullmatch(instrument_id) is None:
            _fail("INSTRUMENT_INVALID", "request.instrument_id", "expected canonical CN.SH/SZ/BJ security ID")
        _instant(knowledge_cutoff, "request.knowledge_cutoff")
        uses = _normalize_required_uses(required_uses)
        provider_contract_id: str | None = None
        if self._personal_observation_owner is not None:
            try:
                return self._current_personal_observation_owner().resolve(
                    instrument_id, knowledge_cutoff, source_clock=source_clock, required_uses=uses,
                )
            except DisclosureCoverageError as exc:
                return _disclosure_resolution_failure(
                    exc, instrument_id=instrument_id, knowledge_cutoff=knowledge_cutoff,
                    provider_contract_id=None,
                )
            except Exception:
                return _disclosure_resolution_failure(
                    DisclosureCoverageError("PERSONAL_NEWS_OBSERVATION_UNAVAILABLE", "personal_news", "original observation could not be read"),
                    instrument_id=instrument_id, knowledge_cutoff=knowledge_cutoff, provider_contract_id=None,
                )
        try:
            provider_contract_id, request = self.resolve_request(
                instrument_id, knowledge_cutoff,
            )
        except DisclosureCoverageError as exc:
            return _disclosure_resolution_failure(
                exc,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=None,
            )
        except Exception as exc:
            error = DisclosureCoverageError(
                "DISCLOSURE_REQUEST_RESOLUTION_FAILED", "request.resolver",
                "registered issuer/query resolver failed",
            )
            return _disclosure_resolution_failure(
                error,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=None,
            )
        try:
            value = self.issue_coverage(
                provider_contract_id, request, source_clock=source_clock,
            )
            qualified = self.validate_coverage(
                value,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                required_uses=uses,
            )
            payload = qualified.as_dict()
            return DisclosureCoverageResolution(
                schema_id=DISCLOSURE_RESOLUTION_SCHEMA,
                status=qualified.status,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=provider_contract_id,
                coverage=qualified,
                error_code=None,
                limitations=tuple(payload["rights"]["limitations"]),
            )
        except DisclosureCoverageError as exc:
            return _disclosure_resolution_failure(
                exc,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=provider_contract_id,
            )
        except Exception as exc:
            error = DisclosureCoverageError(
                "DISCLOSURE_PROVIDER_ERROR", "provider.fetch_disclosures",
                "registered provider failed",
            )
            return _disclosure_resolution_failure(
                error,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=provider_contract_id,
            )

    def issue_dispatch_capability(
        self,
        *,
        binding: Mapping[str, Any],
        evidence: Mapping[str, Any],
        instrument_ids: tuple[str, ...],
        required_uses: Sequence[str],
    ) -> QualifiedNewsDispatchCapability:
        """Freeze fully qualified sidecars for one binding and dispatch chain."""
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        if not isinstance(binding, Mapping) or not isinstance(evidence, Mapping):
            _fail("NEWS_DISPATCH_BINDING_INVALID", "dispatch", "binding and evidence mappings are required")
        binding_hash = binding.get("binding_hash")
        evidence_hash = binding.get("evidence_digest")
        snapshot_hash = binding.get("snapshot_hash")
        if (type(binding_hash) is not str or _DIGEST_RE.fullmatch(binding_hash) is None
                or type(evidence_hash) is not str or _DIGEST_RE.fullmatch(evidence_hash) is None
                or type(snapshot_hash) is not str or _DIGEST_RE.fullmatch(snapshot_hash) is None):
            _fail("NEWS_DISPATCH_BINDING_INVALID", "dispatch", "binding identity is invalid")
        if digest(evidence) != evidence_hash or evidence.get("snapshot_hash") != snapshot_hash:
            _fail("NEWS_DISPATCH_BINDING_MISMATCH", "dispatch.evidence", "evidence differs from frozen binding")
        cutoff = evidence.get("knowledge_cutoff")
        if type(cutoff) is not str:
            _fail("DISCLOSURE_CUTOFF_MISMATCH", "dispatch.knowledge_cutoff", "snapshot cutoff is missing")
        if type(instrument_ids) is not tuple or not instrument_ids or len(set(instrument_ids)) != len(instrument_ids):
            _fail("NEWS_DISPATCH_SCOPE_INVALID", "dispatch.instrument_ids", "instrument scope must be a unique tuple")
        uses = _normalize_required_uses(required_uses)
        entries = _validate_runtime_news_evidence(
            self,
            evidence,
            snapshot_hash=snapshot_hash,
            knowledge_cutoff=cutoff,
            instrument_ids=instrument_ids,
            required_uses=uses,
        )
        frozen_rows = tuple(
            (instrument_id, _canonical_json(resolution.as_dict()))
            for instrument_id, resolution in entries
        )
        return QualifiedNewsDispatchCapability(
            registry=self,
            binding_hash=binding_hash,
            evidence_digest=evidence_hash,
            snapshot_hash=snapshot_hash,
            knowledge_cutoff=cutoff,
            instrument_ids=instrument_ids,
            required_uses=uses,
            resolution_json=frozen_rows,
            _token=_NEWS_DISPATCH_CAPABILITY_TOKEN,
        )

    @_news_rights_protect_module_operation
    def issue_coverage(
        self,
        provider_contract_id: str,
        request: DisclosureCoverageRequest,
        *,
        source_clock: Callable[[], ClockReading],
    ) -> dict[str, Any]:
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        if not self._require_data_usage:
            return self._issue_coverage_unmetered(
                provider_contract_id, request, source_clock=source_clock,
            )
        contract = self._contracts.get(provider_contract_id)
        if contract is None:
            _fail("DISCLOSURE_PROVIDER_NOT_READY", "provider_contract_id", "provider contract is not registered")
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "request", "request must use the exact immutable request type")
        if type(contract.adapter) is not contract.adapter_type:
            _fail("DISCLOSURE_ADAPTER_UNREGISTERED", "registry.adapter", "adapter identity changed after registration")
        if not callable(source_clock):
            _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "source_clock", "source clock must be a trusted-reader callable")
        preflight = contract.preflight_data_usage
        if not callable(preflight):
            _fail("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "provider.preflight_data_usage", "source rights/configuration preflight is unavailable")
        try:
            source_config = preflight(request)
        except DisclosureCoverageError:
            raise
        except Exception as exc:
            raise DisclosureCoverageError("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "provider.preflight_data_usage", "source preflight failed") from exc
        if not isinstance(source_config, Mapping) or not source_config:
            _fail("DISCLOSURE_DATA_USAGE_OWNER_NOT_READY", "provider.preflight_data_usage", "source preflight must return a non-empty public configuration")
        try:
            from aq_next.providers.data import DataUsageCapability
            from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus

            capability = self._data_usage_capability_factory(
                source_config=source_config,
                max_input_bytes=MAX_COVERAGE_JSON_BYTES,
            )
        except DisclosureCoverageError:
            raise
        except Exception as exc:
            raise DisclosureCoverageError("DISCLOSURE_DATA_USAGE_POLICY_NOT_READY", "budget", "the original DATA grant could not be bound") from exc
        if (
            type(capability) is not DataUsageCapability
            or dict(capability.source_config) != dict(source_config)
            or capability.max_input_bytes != MAX_COVERAGE_JSON_BYTES
        ):
            _fail("DISCLOSURE_DATA_USAGE_CAPABILITY_INVALID", "budget", "DATA capability does not match the source preflight")

        query_digest = _query_digest(request.query_identity())
        request_identity = {
            "provider_contract_id": provider_contract_id,
            "instrument_id": request.instrument_id,
            "knowledge_cutoff": request.knowledge_cutoff,
            "query_digest": query_digest,
            "source_provider_id": source_config.get("provider_id"),
        }
        request_id = "issuer-disclosure:" + secrets.token_hex(16)
        try:
            reservation = capability.reserve_provider_call(
                request_id, request_identity=request_identity,
            )
        except Exception as exc:
            raise DisclosureCoverageError("DISCLOSURE_DATA_PROVIDER_RESERVATION_NOT_READY", "budget", "DATA provider-call reservation failed") from exc
        reserved = True
        settlement_attempted = False
        dispatch_state = {"started": False, "completed": False}
        try:
            if (
                type(reservation) is not Reservation
                or reservation.grant_id != capability.grant_id
                or reservation.request_id != request_id
                or reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                or reservation.status is not ReservationStatus.DISPATCHED
                or reservation.newly_created is not True
            ):
                _fail("DISCLOSURE_DATA_PROVIDER_RESERVATION_INVALID", "budget", "DATA reservation is not a new dispatched call")
            result = self._issue_coverage_unmetered(
                provider_contract_id,
                request,
                source_clock=source_clock,
                dispatch_state=dispatch_state,
            )
            settlement_attempted = True
            try:
                settled = capability.complete_provider_call(request_id)
            except Exception as exc:
                raise DisclosureCoverageError("DISCLOSURE_DATA_PROVIDER_SETTLEMENT_FAILED", "budget", "DATA grant could not record the validated provider result") from exc
            if (
                type(settled) is not Reservation
                or settled.grant_id != capability.grant_id
                or settled.request_id != request_id
                or settled.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                or settled.status is not ReservationStatus.SUCCEEDED
            ):
                _fail("DISCLOSURE_DATA_PROVIDER_SETTLEMENT_INVALID", "budget", "DATA reservation did not settle as success")
            reserved = False
            return result
        except DisclosureCoverageError as exc:
            if reserved and not settlement_attempted:
                try:
                    capability.fail_provider_call(
                        request_id,
                        exc.code,
                        indeterminate=(dispatch_state["started"] and not dispatch_state["completed"]),
                    )
                except Exception as settlement_exc:
                    raise DisclosureCoverageError("DISCLOSURE_DATA_PROVIDER_SETTLEMENT_FAILED", "budget", "failed DATA call could not be settled") from settlement_exc
            raise
        except Exception as exc:
            if reserved and not settlement_attempted:
                try:
                    capability.fail_provider_call(
                        request_id,
                        "DISCLOSURE_PROVIDER_ERROR",
                        indeterminate=(dispatch_state["started"] and not dispatch_state["completed"]),
                    )
                except Exception as settlement_exc:
                    raise DisclosureCoverageError("DISCLOSURE_DATA_PROVIDER_SETTLEMENT_FAILED", "budget", "failed DATA call could not be settled") from settlement_exc
            raise DisclosureCoverageError("DISCLOSURE_PROVIDER_ERROR", "provider.fetch_disclosures", "registered provider failed") from exc

    def _issue_coverage_unmetered(
        self,
        provider_contract_id: str,
        request: DisclosureCoverageRequest,
        *,
        source_clock: Callable[[], ClockReading],
        dispatch_state: dict[str, bool] | None = None,
    ) -> dict[str, Any]:
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        contract = self._contracts.get(provider_contract_id)
        if contract is None:
            _fail("DISCLOSURE_PROVIDER_NOT_READY", "provider_contract_id", "provider contract is not registered")
        if type(contract.adapter) is not contract.adapter_type:
            _fail("DISCLOSURE_ADAPTER_UNREGISTERED", "registry.adapter", "adapter identity changed after registration")
        if type(request) is not DisclosureCoverageRequest:
            _fail("DISCLOSURE_REQUEST_INVALID", "request", "request must use the exact immutable request type")
        identity = request.query_identity()
        query_digest = _query_digest(identity)
        if not callable(source_clock):
            _fail("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "source_clock", "source clock must be a trusted-reader callable")
        if dispatch_state is not None:
            dispatch_state["started"] = True
        try:
            batch = contract.adapter.fetch_disclosures(request)
        except DisclosureCoverageError:
            raise
        except Exception as exc:
            raise DisclosureCoverageError("DISCLOSURE_PROVIDER_ERROR", "provider.fetch_disclosures", "registered provider failed") from exc
        if dispatch_state is not None:
            dispatch_state["completed"] = True
        try:
            acquisition_reading = source_clock()
        except Exception as exc:
            raise DisclosureCoverageError("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "source_clock", "trusted clock reader failed after acquisition") from exc
        acquired_lower, acquired_at = _validate_clock_reading(acquisition_reading, contract)
        try:
            acquisition_ref = contract.record_acquisition(acquisition_reading, query_digest)
        except Exception as exc:
            raise DisclosureCoverageError("TRUSTED_ACQUISITION_CLOCK_REQUIRED", "source_clock", "trusted acquisition receipt could not be persisted") from exc
        if type(batch) is not ProviderDisclosureBatch:
            _fail("DISCLOSURE_PROVIDER_RESPONSE_INVALID", "provider.fetch_disclosures", "provider returned an unrecognized batch type")
        if type(batch.records) is not tuple or type(batch.page_receipt_refs) is not tuple:
            _fail("DISCLOSURE_PROVIDER_RESPONSE_INVALID", "provider.fetch_disclosures", "batch collections must be immutable tuples")
        if len(batch.records) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "provider.batch.records", "query exceeds the non-truncating record bound")
        if len(batch.page_receipt_refs) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "provider.batch.page_receipt_refs", "query exceeds the non-truncating page bound")
        batch_copy = _clone_json(
            {
                "source_as_of": batch.source_as_of,
                "records": list(batch.records),
                "page_receipt_refs": list(batch.page_receipt_refs),
                "issuer_mapping_receipt_ref": batch.issuer_mapping_receipt_ref,
                "rights_receipt_ref": batch.rights_receipt_ref,
                "revision_ledger_ref": batch.revision_ledger_ref,
                "revision_ledger_receipt_ref": batch.revision_ledger_receipt_ref,
                "source_capture_ref": batch.source_capture_ref,
            },
            "provider.batch",
        )
        source_as_of = _string(batch_copy["source_as_of"], "provider.batch.source_as_of")
        source_as_of_dt = _instant(source_as_of, "provider.batch.source_as_of")
        acquired_at_dt = _instant(acquired_at, "time_basis.acquired_at")
        if source_as_of_dt > acquired_at_dt:
            _fail("SOURCE_TIME_INVALID", "time_basis.source_as_of", "source view cannot be later than trusted acquisition")
        records_raw = batch_copy["records"]
        if type(records_raw) is not list:
            _fail("DISCLOSURE_PROVIDER_RESPONSE_INVALID", "provider.batch.records", "expected record array")
        if len(records_raw) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "provider.batch.records", "query exceeds the non-truncating record bound")
        records = [_validate_record_shape(item, index, request, contract) for index, item in enumerate(records_raw)]
        if [row["document_id"] for row in records] != sorted(row["document_id"] for row in records):
            _fail("DISCLOSURE_RECORD_ORDER_INVALID", "provider.batch.records", "records must be sorted by document_id")

        _reference(acquisition_ref, "time_basis.acquisition_receipt_ref")
        _, acquisition_payload = _evidence_receipt(contract, acquisition_ref, "ACQUISITION", query_digest)
        if acquisition_payload != {
            "query_digest": query_digest,
            "lower": acquired_lower,
            "upper": acquired_at,
            "origin": acquisition_reading.origin,
        }:
            _fail("TRUSTED_ACQUISITION_RECEIPT_MISMATCH", "time_basis.acquired_at", "durable receipt does not bind the trusted acquisition reading")

        issuer_ref = _reference(batch_copy["issuer_mapping_receipt_ref"], "provider.batch.issuer_mapping_receipt_ref")
        _, issuer_payload = _evidence_receipt(contract, issuer_ref, "ISSUER_MAPPING", query_digest)
        self._validate_issuer_receipt(issuer_payload, request)
        rights_ref = _reference(batch_copy["rights_receipt_ref"], "provider.batch.rights_receipt_ref")
        _, rights_payload = _evidence_receipt(contract, rights_ref, "RIGHTS", query_digest)
        rights = self._validate_rights_receipt(contract, rights_payload, query_digest)

        page_refs_raw = batch_copy["page_receipt_refs"]
        if type(page_refs_raw) is not list or any(not isinstance(item, str) for item in page_refs_raw):
            _fail("QUERY_NOT_CLOSED", "provider.batch.page_receipt_refs", "expected page receipt references")
        if len(page_refs_raw) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "provider.batch.page_receipt_refs", "query exceeds the non-truncating page bound")
        page_refs = [_reference(ref, "provider.batch.page_receipt_refs[]") for ref in page_refs_raw]
        _, pagination = _check_pages(contract, page_refs, query_digest, request, records, source_as_of)

        source_capture_refs: list[str] = []
        source_capture_ref = batch_copy["source_capture_ref"]
        if source_capture_ref is not None:
            source_capture_ref = _reference(source_capture_ref, "provider.batch.source_capture_ref")
            capture_receipt, capture_payload = _evidence_receipt(
                contract, source_capture_ref, "SOURCE_CAPTURE", query_digest
            )
            _validate_source_capture(
                contract,
                capture_payload,
                request=request,
                query_digest=query_digest,
                page_refs=page_refs,
                records=records,
            )
            source_capture_refs.append(source_capture_ref)

        revision_ref = batch_copy["revision_ledger_ref"]
        revision_receipt_ref = batch_copy["revision_ledger_receipt_ref"]
        if (revision_ref is None) != (revision_receipt_ref is None):
            _fail("REVISION_LEDGER_INVALID", "provider.batch", "ledger artifact and source receipt must be supplied together")
        if revision_ref is None:
            if acquired_at_dt > _instant(request.knowledge_cutoff, "request.knowledge_cutoff"):
                _fail("HISTORICAL_DISCLOSURE_UNPROVEN", "time_basis", "first-seen observations acquired after cutoff cannot be backdated")
            if any(row["available_at"] > request.knowledge_cutoff for row in records):
                _fail("HISTORICAL_DISCLOSURE_UNPROVEN", "records", "first-seen result contains a post-cutoff record")
            time_basis = {
                "kind": "TRUSTED_FIRST_SEEN",
                "acquired_at": acquired_at,
                "source_as_of": source_as_of,
                "revision_ledger_ref": None,
                "revision_ledger_sha256": None,
                "complete_through": None,
            }
            selected_records = records
            revision_refs: list[str] = []
        else:
            revision_ref = _artifact_reference(revision_ref, contract.provider_contract_id, "provider.batch.revision_ledger_ref")
            revision_receipt_ref = _reference(revision_receipt_ref, "provider.batch.revision_ledger_receipt_ref")
            _, ledger_payload = _evidence_receipt(contract, revision_receipt_ref, "REVISION_LEDGER", query_digest)
            ledger_hash = _digest(ledger_payload["ledger_sha256"], "revision_receipt.ledger_sha256")
            embedded_digest = _parse_artifact_digest(revision_ref)
            if embedded_digest is not None and embedded_digest != ledger_hash:
                _fail("REVISION_LEDGER_DIGEST_INVALID", "provider.batch.revision_ledger_ref", "ledger reference and source receipt digest differ")
            ledger, revisions = _read_revision_ledger(contract, revision_ref, ledger_hash, ledger_payload, request)
            if _instant(ledger["complete_through"], "revision_ledger.complete_through") > source_as_of_dt:
                _fail("REVISION_HISTORY_INCOMPLETE", "revision_ledger.complete_through", "ledger claims completeness beyond its source view")
            self._validate_as_of_records(records, revisions, request)
            time_basis = {
                "kind": "PUBLISHER_REVISION_HISTORY",
                "acquired_at": acquired_at,
                "source_as_of": source_as_of,
                "revision_ledger_ref": revision_ref,
                "revision_ledger_sha256": ledger_hash,
                "complete_through": ledger["complete_through"],
            }
            selected_records = records
            revision_refs = [revision_receipt_ref]

        # The content-addressed reader is reached only after a registered page
        # receipt (and, for replay, the revision receipt) binds these records.
        for row in selected_records:
            _check_artifact(row, contract)

        source_refs = [
            acquisition_ref, issuer_ref, rights_ref, *rights["basis_refs"],
            *page_refs, *revision_refs, *source_capture_refs,
        ]
        if len(set(source_refs)) != len(source_refs):
            _fail("SOURCE_EVIDENCE_DUPLICATE", "source_evidence_refs", "source evidence references must be unique")
        coverage = {
            "applicable_intervals": [{"start": request.start_at, "end": request.end_at, "bounds": "[)"}],
            "covered_intervals": [{"start": request.start_at, "end": request.end_at, "bounds": "[)"}],
            "uncovered_intervals": [],
            "method": "REGISTERED_PROVIDER_PAGE_RECEIPTS",
            "closure_refs": page_refs,
            "contradiction_refs": [],
            "coverage_standard_ref": provider_contract_id,
        }
        query = {
            "scope_ref": request.scope_ref,
            "start_at": request.start_at,
            "end_at": request.end_at,
            "document_types": list(request.document_types),
            "query_digest": query_digest,
            "pagination": pagination,
        }
        result: dict[str, Any] = {
            "schema_id": DISCLOSURE_COVERAGE_SCHEMA,
            "provider_contract_id": provider_contract_id,
            "source_domain": DISCLOSURE_DOMAIN,
            "instrument_id": request.instrument_id,
            "issuer_ref": request.issuer_ref,
            "knowledge_cutoff": request.knowledge_cutoff,
            "status": "PRESENT" if selected_records else "NO_EVENT",
            "time_basis": time_basis,
            "query": query,
            "coverage": coverage,
            "records": selected_records,
            "rights": rights,
            "source_evidence_refs": source_refs,
        }
        result["result_digest"] = result_digest_for(result)
        qualified = self.validate_coverage(
            result,
            instrument_id=request.instrument_id,
            knowledge_cutoff=request.knowledge_cutoff,
            required_uses=REQUIRED_LOCAL_USES,
        )
        return qualified.as_dict()

    def validate_coverage(
        self,
        value: Mapping[str, Any],
        *,
        instrument_id: str,
        knowledge_cutoff: str,
        required_uses: Sequence[str] = REQUIRED_LOCAL_USES,
    ) -> QualifiedDisclosureCoverage:
        if type(self) is not EquityDisclosureProviderRegistry:
            _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
        cloned = _clone_json(value, "coverage")
        coverage_value = _object(cloned, "coverage")
        _exact_keys(coverage_value, _TOP_KEYS, "coverage")
        if coverage_value["schema_id"] != DISCLOSURE_COVERAGE_SCHEMA:
            _fail("SCHEMA_ID_INVALID", "coverage.schema_id", "unsupported disclosure coverage schema")
        digest = _digest(coverage_value["result_digest"], "coverage.result_digest")
        if digest != result_digest_for(coverage_value):
            _fail("RESULT_DIGEST_INVALID", "coverage.result_digest", "canonical result digest mismatch")
        provider_contract_id = _string(coverage_value["provider_contract_id"], "coverage.provider_contract_id")
        contract = self._contracts.get(provider_contract_id)
        if contract is None or type(contract.adapter) is not contract.adapter_type:
            _fail("DISCLOSURE_PROVIDER_NOT_READY", "coverage.provider_contract_id", "registered source contract is unavailable")
        if coverage_value["source_domain"] != DISCLOSURE_DOMAIN:
            _fail("DISCLOSURE_DOMAIN_INVALID", "coverage.source_domain", "only official issuer disclosures are qualified in v1")
        if not isinstance(coverage_value["status"], str) or coverage_value["status"] not in {"PRESENT", "NO_EVENT"}:
            _fail("DISCLOSURE_NOT_QUALIFIED", "coverage.status", "PARTIAL/ERROR/UNKNOWN cannot enter a new formal task")
        if coverage_value["instrument_id"] != instrument_id:
            _fail("DISCLOSURE_SCOPE_MISMATCH", "coverage.instrument_id", "coverage is for another instrument")
        if not _same_instant(coverage_value["knowledge_cutoff"], knowledge_cutoff):
            _fail("DISCLOSURE_CUTOFF_MISMATCH", "coverage.knowledge_cutoff", "coverage cutoff differs from the caller")
        _reference(coverage_value["issuer_ref"], "coverage.issuer_ref")

        query_value = _object(coverage_value["query"], "coverage.query")
        _exact_keys(query_value, _QUERY_KEYS, "coverage.query")
        document_types_raw = query_value["document_types"]
        if type(document_types_raw) is not list or not document_types_raw:
            _fail("DOCUMENT_TYPES_INVALID", "coverage.query.document_types", "expected a non-empty list")
        document_types = tuple(_string(x, "coverage.query.document_types[]") for x in document_types_raw)
        if tuple(sorted(set(document_types))) != document_types:
            _fail("DOCUMENT_TYPES_INVALID", "coverage.query.document_types", "types must be unique and sorted")
        request = DisclosureCoverageRequest(
            instrument_id=coverage_value["instrument_id"],
            issuer_ref=coverage_value["issuer_ref"],
            knowledge_cutoff=coverage_value["knowledge_cutoff"],
            scope_ref=query_value["scope_ref"],
            start_at=query_value["start_at"],
            end_at=query_value["end_at"],
            document_types=document_types,
        )
        identity = request.query_identity()
        query_digest = _query_digest(identity)
        if query_value["query_digest"] != query_digest:
            _fail("QUERY_DIGEST_INVALID", "coverage.query.query_digest", "query digest does not bind the requested scope")
        time_basis = _object(coverage_value["time_basis"], "coverage.time_basis")
        _exact_keys(time_basis, _TIME_BASIS_KEYS, "coverage.time_basis")
        if not isinstance(time_basis["kind"], str) or time_basis["kind"] not in {"TRUSTED_FIRST_SEEN", "PUBLISHER_REVISION_HISTORY"}:
            _fail("TIME_BASIS_INVALID", "coverage.time_basis.kind", "unknown disclosure time basis")
        acquired_at = _string(time_basis["acquired_at"], "coverage.time_basis.acquired_at")
        acquired_dt = _instant(acquired_at, "coverage.time_basis.acquired_at")
        source_as_of = _string(time_basis["source_as_of"], "coverage.time_basis.source_as_of")
        if _instant(source_as_of, "coverage.time_basis.source_as_of") > acquired_dt:
            _fail("SOURCE_TIME_INVALID", "coverage.time_basis.source_as_of", "source view is later than trusted acquisition")
        cutoff_dt = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")

        source_refs_raw = coverage_value["source_evidence_refs"]
        if type(source_refs_raw) is not list or not source_refs_raw:
            _fail("SOURCE_EVIDENCE_UNAVAILABLE", "coverage.source_evidence_refs", "source evidence references are required")
        source_refs = [_reference(ref, "coverage.source_evidence_refs[]") for ref in source_refs_raw]
        if len(set(source_refs)) != len(source_refs):
            _fail("SOURCE_EVIDENCE_DUPLICATE", "coverage.source_evidence_refs", "duplicate evidence reference")
        receipts: dict[str, tuple[DisclosureEvidenceReceipt, dict[str, Any]]] = {}
        for reference in source_refs:
            try:
                raw_receipt = contract.read_evidence(reference)
            except Exception as exc:
                raise DisclosureCoverageError("SOURCE_EVIDENCE_UNAVAILABLE", "coverage.source_evidence_refs", "durable evidence reader failed") from exc
            if type(raw_receipt) is not DisclosureEvidenceReceipt or raw_receipt.reference != reference or raw_receipt.provider_contract_id != provider_contract_id:
                _fail("SOURCE_EVIDENCE_UNAVAILABLE", f"source_evidence_refs[{reference}]", "durable registered receipt is unavailable")
            payload = raw_receipt.payload()
            receipts[reference] = (raw_receipt, payload)
        by_kind: dict[str, list[tuple[str, dict[str, Any]]]] = {}
        for reference, (receipt, payload) in receipts.items():
            if not isinstance(receipt.kind, str):
                _fail("SOURCE_EVIDENCE_MISMATCH", f"source_evidence_refs[{reference}]", "receipt kind is invalid")
            if receipt.kind == "UNQUALIFIED_SOURCE_ATTEMPT":
                _exact_keys(payload, _UNQUALIFIED_SOURCE_ATTEMPT_KEYS, f"receipt[{reference}]")
                frontend = _object(payload["frontend"], f"receipt[{reference}].frontend")
                _exact_keys(frontend, _UNQUALIFIED_SOURCE_ATTEMPT_FRONTEND_KEYS, f"receipt[{reference}].frontend")
                captures = payload["captures"]
                if type(captures) is not list or any(type(item) is not dict for item in captures):
                    _fail("UNQUALIFIED_SOURCE_ATTEMPT_INVALID", f"receipt[{reference}].captures", "attempt captures are invalid")
                for capture_index, capture in enumerate(captures):
                    _exact_keys(capture, _UNQUALIFIED_SOURCE_ATTEMPT_CAPTURE_KEYS, f"receipt[{reference}].captures[{capture_index}]")
                if (
                    payload.get("schema_id") != "AQN-CNINFO-UNQUALIFIED-SOURCE-ATTEMPT/1"
                    or payload.get("qualification") != "NOT_ESTABLISHED"
                    or any(payload.get(key) != "UNKNOWN" for key in ("rights_status", "stable_view_status", "revision_status", "retraction_status"))
                ):
                    _fail("UNQUALIFIED_SOURCE_ATTEMPT_INVALID", f"receipt[{reference}]", "attempt receipt cannot claim source qualification")
                _fail("UNQUALIFIED_SOURCE_ATTEMPT_NOT_QUALIFYING", f"source_evidence_refs[{reference}]", "public source observations cannot be used as coverage evidence")
            by_kind.setdefault(receipt.kind, []).append((reference, payload))
        if len(by_kind.get("ACQUISITION", [])) != 1 or len(by_kind.get("ISSUER_MAPPING", [])) != 1 or len(by_kind.get("RIGHTS", [])) != 1:
            _fail("SOURCE_EVIDENCE_MISMATCH", "coverage.source_evidence_refs", "exactly one acquisition, issuer and rights receipt is required")
        acquisition_ref, acquisition_payload = by_kind["ACQUISITION"][0]
        self._check_receipt_shape(acquisition_payload, _ACQUISITION_RECEIPT_KEYS, acquisition_ref, query_digest)
        if not _same_instant(acquisition_payload["upper"], acquired_at) or _instant(acquisition_payload["lower"], "receipt.lower") > _instant(acquisition_payload["upper"], "receipt.upper"):
            _fail("TRUSTED_ACQUISITION_RECEIPT_MISMATCH", "coverage.time_basis.acquired_at", "receipt does not bind acquisition time")
        _string(acquisition_payload["origin"], "receipt.origin")
        if time_basis["kind"] == "TRUSTED_FIRST_SEEN":
            if acquired_dt > cutoff_dt:
                _fail("HISTORICAL_DISCLOSURE_UNPROVEN", "coverage.time_basis", "first-seen receipt cannot be backdated before acquisition")
            if time_basis["revision_ledger_ref"] is not None or time_basis["revision_ledger_sha256"] is not None or time_basis["complete_through"] is not None:
                _fail("TIME_BASIS_INVALID", "coverage.time_basis", "first-seen evidence cannot claim a publisher revision ledger")
        else:
            if time_basis["revision_ledger_ref"] is None or time_basis["revision_ledger_sha256"] is None or time_basis["complete_through"] is None:
                _fail("REVISION_HISTORY_INCOMPLETE", "coverage.time_basis", "publisher history requires ledger reference/hash/completeness")
            if _instant(time_basis["complete_through"], "coverage.time_basis.complete_through") < cutoff_dt:
                _fail("REVISION_HISTORY_INCOMPLETE", "coverage.time_basis.complete_through", "history does not close through cutoff")

        issuer_ref, issuer_payload = by_kind["ISSUER_MAPPING"][0]
        self._check_receipt_shape(issuer_payload, _ISSUER_RECEIPT_KEYS, issuer_ref, query_digest)
        self._validate_issuer_receipt(issuer_payload, request)
        rights_ref, rights_payload = by_kind["RIGHTS"][0]
        self._check_receipt_shape(rights_payload, _RIGHTS_RECEIPT_KEYS, rights_ref, query_digest)
        rights = self._validate_rights_receipt(contract, rights_payload, query_digest)
        if coverage_value["rights"] != rights:
            _fail("RIGHTS_EVIDENCE_MISMATCH", "coverage.rights", "rights fields differ from the registered source evidence")
        if type(required_uses) not in {tuple, list} or any(not isinstance(use, str) for use in required_uses):
            _fail("RIGHTS_USE_INVALID", "required_uses", "expected a sequence of use identifiers")
        missing_uses = set(required_uses) - set(rights["permitted_uses"])
        if missing_uses:
            _fail("RIGHTS_NOT_GRANTED", "coverage.rights.permitted_uses", f"required use is not source-qualified: {sorted(missing_uses)}")

        coverage_body = _check_interval_coverage(coverage_value["coverage"], coverage_value["status"])
        applicable = coverage_body["applicable_intervals"]
        if len(applicable) != 1 or not _same_instant(applicable[0]["start"], request.start_at) or not _same_instant(applicable[0]["end"], request.end_at) or applicable[0]["bounds"] != "[)":
            _fail("DISCLOSURE_SCOPE_MISMATCH", "coverage.coverage.applicable_intervals", "coverage interval differs from query window")
        page_refs = coverage_body["closure_refs"]
        if len(page_refs) > MAX_PAGES_PER_COVERAGE:
            _fail("DISCLOSURE_PAGE_LIMIT_EXCEEDED", "coverage.coverage.closure_refs", "coverage exceeds the non-truncating page bound")
        page_pairs = by_kind.get("QUERY_PAGE", [])
        if len(page_pairs) != len(page_refs) or {reference for reference, _ in page_pairs} != set(page_refs):
            _fail("QUERY_NOT_CLOSED", "coverage.coverage.closure_refs", "closure references do not match durable page receipts")
        records_raw = coverage_value["records"]
        if type(records_raw) is not list:
            _fail("STRUCTURE_INVALID", "coverage.records", "expected a JSON array")
        if len(records_raw) > MAX_RECORDS_PER_COVERAGE:
            _fail("DISCLOSURE_RECORD_LIMIT_EXCEEDED", "coverage.records", "coverage exceeds the non-truncating record bound")
        records = [_validate_record_shape(row, index, request, contract) for index, row in enumerate(records_raw)]
        if [row["document_id"] for row in records] != sorted(row["document_id"] for row in records):
            _fail("DISCLOSURE_RECORD_ORDER_INVALID", "coverage.records", "records must be sorted by document_id")
        if (coverage_value["status"] == "PRESENT") != bool(records):
            _fail("DISCLOSURE_STATUS_MISMATCH", "coverage.status", "PRESENT requires records and NO_EVENT requires zero records")
        page_receipts: list[dict[str, Any]] = []
        for reference in page_refs:
            _, payload = receipts[reference]
            self._check_receipt_shape(payload, _PAGE_RECEIPT_KEYS, reference, query_digest)
            page_receipts.append(payload)
        pagination = _pagination_from_receipts(page_receipts, page_refs, records, source_as_of)
        pagination_value = _object(query_value["pagination"], "coverage.query.pagination")
        _exact_keys(pagination_value, _PAGINATION_KEYS, "coverage.query.pagination")
        for number_name in ("page_count", "record_count", "reported_total"):
            _strict_int(pagination_value[number_name], f"coverage.query.pagination.{number_name}")
        if type(pagination_value["closed"]) is not bool:
            _fail("QUERY_NOT_CLOSED", "coverage.query.pagination.closed", "closed must be a boolean")
        if query_value["pagination"] != pagination:
            _fail("QUERY_PAGINATION_MISMATCH", "coverage.query.pagination", "pagination summary differs from durable page receipts")
        if coverage_body["coverage_standard_ref"] != provider_contract_id:
            _fail("COVERAGE_STANDARD_MISMATCH", "coverage.coverage.coverage_standard_ref", "coverage standard is not this registered contract")

        source_capture_pairs = by_kind.get("SOURCE_CAPTURE", [])
        if len(source_capture_pairs) > 1:
            _fail("SOURCE_EVIDENCE_MISMATCH", "coverage.source_evidence_refs", "at most one exact source-byte capture is permitted")
        source_capture_refs: list[str] = []
        if source_capture_pairs:
            source_capture_ref, source_capture_payload = source_capture_pairs[0]
            _validate_source_capture(
                contract,
                source_capture_payload,
                request=request,
                query_digest=query_digest,
                page_refs=page_refs,
                records=records,
            )
            source_capture_refs.append(source_capture_ref)

        revision_receipts = by_kind.get("REVISION_LEDGER", [])
        if time_basis["kind"] == "PUBLISHER_REVISION_HISTORY":
            if len(revision_receipts) != 1:
                _fail("REVISION_HISTORY_INCOMPLETE", "coverage.source_evidence_refs", "one revision ledger receipt is required")
            revision_receipt_ref, revision_payload = revision_receipts[0]
            self._check_receipt_shape(revision_payload, _REVISION_RECEIPT_KEYS, revision_receipt_ref, query_digest)
            ledger_ref = _artifact_reference(time_basis["revision_ledger_ref"], provider_contract_id, "coverage.time_basis.revision_ledger_ref")
            ledger, revisions = _read_revision_ledger(contract, ledger_ref, _digest(time_basis["revision_ledger_sha256"], "coverage.time_basis.revision_ledger_sha256"), revision_payload, request)
            if _instant(ledger["complete_through"], "revision_ledger.complete_through") > _instant(source_as_of, "coverage.time_basis.source_as_of"):
                _fail("REVISION_HISTORY_INCOMPLETE", "revision_ledger.complete_through", "ledger claims completeness beyond its source view")
            if ledger["complete_through"] != time_basis["complete_through"]:
                _fail("REVISION_HISTORY_INCOMPLETE", "coverage.time_basis.complete_through", "ledger completeness differs from coverage")
            self._validate_as_of_records(records, revisions, request)
        elif revision_receipts:
            _fail("TIME_BASIS_INVALID", "coverage.source_evidence_refs", "first-seen coverage cannot include publisher history receipts")

        # Readers are invoked only after durable page and, when applicable,
        # publisher-history receipts have bound each opaque content reference.
        for row in records:
            _check_artifact(row, contract)

        expected_refs = {acquisition_ref, issuer_ref, rights_ref, *rights["basis_refs"], *page_refs}
        expected_refs.update(reference for reference, _ in revision_receipts)
        expected_refs.update(source_capture_refs)
        if set(source_refs) != expected_refs:
            _fail("SOURCE_EVIDENCE_MISMATCH", "coverage.source_evidence_refs", "evidence references contain missing or unrelated receipts")
        return QualifiedDisclosureCoverage(_canonical_json(coverage_value), coverage_value["status"], digest)

    @staticmethod
    def _check_receipt_shape(payload: Mapping[str, Any], expected: set[str], reference: str, query_digest: str) -> None:
        _exact_keys(payload, expected, f"receipt[{reference}]")
        if payload.get("query_digest") != query_digest:
            _fail("SOURCE_EVIDENCE_MISMATCH", f"receipt[{reference}].query_digest", "receipt is bound to a different query")

    @staticmethod
    def _validate_issuer_receipt(payload: Mapping[str, Any], request: DisclosureCoverageRequest) -> None:
        if payload.get("instrument_id") != request.instrument_id or payload.get("issuer_ref") != request.issuer_ref:
            _fail("ISSUER_MAPPING_UNVERIFIED", "issuer_ref", "registered issuer mapping does not resolve this instrument")
        cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
        effective_from = _instant(payload["effective_from"], "issuer_mapping.effective_from")
        effective_until = payload["effective_until"]
        if effective_from > cutoff or (effective_until is not None and cutoff >= _instant(effective_until, "issuer_mapping.effective_until")):
            _fail("ISSUER_MAPPING_UNVERIFIED", "issuer_ref", "issuer mapping is not effective at cutoff")

    @staticmethod
    def _validate_rights_receipt(
        contract: DisclosureProviderContract, payload: Mapping[str, Any], query_digest: str
    ) -> dict[str, Any]:
        if payload.get("query_digest") != query_digest:
            _fail("RIGHTS_EVIDENCE_MISMATCH", "rights", "rights receipt is not bound to query")
        basis_refs = payload["basis_refs"]
        uses = payload["permitted_uses"]
        limitations = payload["limitations"]
        if type(basis_refs) is not list or not basis_refs or type(uses) is not list or type(limitations) is not list:
            _fail("RIGHTS_EVIDENCE_MISSING", "rights", "rights require basis references, permitted uses, and limitations")
        for index, ref in enumerate(basis_refs):
            _reference(ref, f"rights.basis_refs[{index}]")
        if len(set(basis_refs)) != len(basis_refs):
            _fail("RIGHTS_EVIDENCE_MISSING", "rights.basis_refs", "duplicate rights basis reference")
        if any(not isinstance(use, str) or not use for use in uses) or len(set(uses)) != len(uses):
            _fail("RIGHTS_EVIDENCE_INVALID", "rights.permitted_uses", "uses must be unique non-empty identifiers")
        if any(not isinstance(item, str) or not item for item in limitations):
            _fail("RIGHTS_EVIDENCE_INVALID", "rights.limitations", "limitations must be non-empty strings")
        for index, ref in enumerate(basis_refs):
            try:
                receipt = contract.read_evidence(ref)
            except Exception as exc:
                raise DisclosureCoverageError("RIGHTS_EVIDENCE_UNAVAILABLE", f"rights.basis_refs[{index}]", "rights evidence reader failed") from exc
            if type(receipt) is not DisclosureEvidenceReceipt or receipt.reference != ref or receipt.provider_contract_id != contract.provider_contract_id or receipt.kind != "RIGHTS_BASIS":
                _fail("RIGHTS_EVIDENCE_UNAVAILABLE", f"rights.basis_refs[{index}]", "registered rights basis is unavailable")
            basis = receipt.payload()
            _exact_keys(basis, {"basis_id", "permitted_uses", "limitations"}, f"rights.basis_refs[{index}]")
            _string(basis["basis_id"], f"rights.basis_refs[{index}].basis_id")
            if (
                type(basis["permitted_uses"]) is not list
                or type(basis["limitations"]) is not list
                or basis["permitted_uses"] != uses
                or basis["limitations"] != limitations
            ):
                _fail("RIGHTS_EVIDENCE_MISMATCH", f"rights.basis_refs[{index}]", "basis does not support the resolved rights")
        return {"basis_refs": list(basis_refs), "permitted_uses": list(uses), "limitations": list(limitations)}

    @staticmethod
    def _validate_as_of_records(
        records: Sequence[Mapping[str, Any]], revisions: Sequence[Mapping[str, Any]], request: DisclosureCoverageRequest
    ) -> None:
        selected = select_as_of_versions(revisions, request.knowledge_cutoff)
        expected: dict[str, Mapping[str, Any]] = {}
        start, end = _instant(request.start_at, "request.start_at"), _instant(request.end_at, "request.end_at")
        for document_id, revision in selected.items():
            published = _instant(revision["published_at"], "revision.published_at")
            if revision["document_type"] in request.document_types and start <= published < end:
                expected[document_id] = revision
        actual = {str(row["document_id"]): row for row in records}
        if set(actual) != set(expected):
            _fail("REVISION_SELECTION_MISMATCH", "coverage.records", "returned documents differ from publisher-proven as-of query")
        for document_id, expected_revision in expected.items():
            row = actual[document_id]
            if row["revision_id"] != expected_revision["revision_id"] or row["content_sha256"] != expected_revision["content_sha256"]:
                _fail("REVISION_SELECTION_MISMATCH", f"coverage.records[{document_id}]", "record is not the latest proven revision at cutoff")
            expected_withdrawn = expected_revision["withdrawn_at"]
            cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
            if expected_withdrawn is not None and _instant(expected_withdrawn, "revision.withdrawn_at") > cutoff:
                expected_withdrawn = None
            if row["withdrawn_at"] != expected_withdrawn:
                _fail("FUTURE_REVISION_LEAK", f"coverage.records[{document_id}].withdrawn_at", "record exposes withdrawal state not known at cutoff")
            if row["published_at"] != expected_revision["published_at"] or row["available_at"] != expected_revision["available_at"] or row["supersedes_revision_id"] != expected_revision["supersedes_revision_id"]:
                _fail("REVISION_SELECTION_MISMATCH", f"coverage.records[{document_id}]", "record times or predecessor differ from revision ledger")


def _normalize_required_uses(required_uses: Sequence[str]) -> tuple[str, ...]:
    if (type(required_uses) not in {tuple, list}
            or any(type(use) is not str or not use for use in required_uses)
            or len(set(required_uses)) != len(required_uses)):
        _fail("RIGHTS_USE_INVALID", "required_uses", "expected unique non-empty use identifiers")
    return tuple(sorted(set(REQUIRED_LOCAL_USES).union(required_uses)))


def _validate_runtime_news_evidence(
    registry: EquityDisclosureProviderRegistry,
    evidence: Mapping[str, Any],
    *,
    snapshot_hash: str,
    knowledge_cutoff: str,
    instrument_ids: tuple[str, ...],
    required_uses: Sequence[str],
    expected_resolution_json: Mapping[str, str] | None = None,
) -> tuple[tuple[str, DisclosureCoverageResolution], ...]:
    """Validate v1 qualified and v2 explicit-resolution NEWS sidecars."""
    if type(registry) is not EquityDisclosureProviderRegistry:
        _fail("DISCLOSURE_REGISTRY_TYPE_INVALID", "registry", "registry subclassing is not accepted")
    if not isinstance(evidence, Mapping) or type(evidence.get("entries")) is not list:
        _fail("NEWS_EVIDENCE_INVALID", "evidence.entries", "runtime evidence entries are required")
    if evidence.get("snapshot_hash") != snapshot_hash:
        _fail("NEWS_SNAPSHOT_MISMATCH", "evidence.snapshot_hash", "sidecar evidence belongs to another snapshot")
    if not _same_instant(evidence.get("knowledge_cutoff"), knowledge_cutoff):
        _fail("DISCLOSURE_CUTOFF_MISMATCH", "evidence.knowledge_cutoff", "sidecar cutoff differs from snapshot")
    if type(instrument_ids) is not tuple or not instrument_ids or len(set(instrument_ids)) != len(instrument_ids):
        _fail("NEWS_DISPATCH_SCOPE_INVALID", "dispatch.instrument_ids", "instrument scope must be a unique tuple")
    if any(type(item) is not str or _INSTRUMENT_RE.fullmatch(item) is None for item in instrument_ids):
        _fail("INSTRUMENT_INVALID", "dispatch.instrument_ids", "instrument scope is not canonical")
    uses = _normalize_required_uses(required_uses)
    expected = set(instrument_ids)
    selected: dict[str, DisclosureCoverageResolution] = {}
    for index, entry in enumerate(evidence["entries"]):
        if not isinstance(entry, Mapping) or entry.get("kind") != "NEWS_ANNOUNCEMENT":
            continue
        if set(entry) != {"evidence_ref", "kind", "instrument_id", "value"}:
            _fail("NEWS_EVIDENCE_INVALID", f"evidence.entries[{index}]", "NEWS sidecar keys are not exact")
        instrument_id = entry.get("instrument_id")
        if instrument_id not in expected or instrument_id in selected:
            _fail("NEWS_SCOPE_MISMATCH", f"evidence.entries[{index}].instrument_id", "NEWS sidecar is duplicated or out of scope")
        value = entry.get("value")
        if not isinstance(value, Mapping):
            _fail("NEWS_EVIDENCE_INVALID", f"evidence.entries[{index}].value", "NEWS wrapper object is required")
        wrapper_schema = value.get("schema_id")
        if wrapper_schema not in {RUNTIME_NEWS_EVIDENCE_SCHEMA, RUNTIME_NEWS_RESOLUTION_SCHEMA}:
            _fail("NEWS_SCHEMA_INVALID", f"evidence.entries[{index}].value.schema_id", "unsupported NEWS wrapper")
        expected_wrapper_keys = (
            {"schema_id", "snapshot_hash", "instrument_id", "knowledge_cutoff", "coverage"}
            if wrapper_schema == RUNTIME_NEWS_EVIDENCE_SCHEMA else
            {"schema_id", "snapshot_hash", "instrument_id", "knowledge_cutoff", "resolution"}
        )
        if set(value) != expected_wrapper_keys:
            _fail("NEWS_EVIDENCE_INVALID", f"evidence.entries[{index}].value", "NEWS wrapper does not match its schema")
        if value.get("snapshot_hash") != snapshot_hash or value.get("instrument_id") != instrument_id:
            _fail("NEWS_SCOPE_MISMATCH", f"evidence.entries[{index}].value", "NEWS wrapper identity differs")
        if not _same_instant(value.get("knowledge_cutoff"), knowledge_cutoff):
            _fail("DISCLOSURE_CUTOFF_MISMATCH", f"evidence.entries[{index}].value.knowledge_cutoff", "NEWS wrapper cutoff differs")
        if wrapper_schema == RUNTIME_NEWS_EVIDENCE_SCHEMA:
            coverage = value.get("coverage")
            if not isinstance(coverage, Mapping):
                _fail("NEWS_EVIDENCE_INVALID", f"evidence.entries[{index}].value.coverage", "qualified coverage object is required")
            result_digest = _digest(coverage.get("result_digest"), f"evidence.entries[{index}].value.coverage.result_digest")
            expected_ref = f"news_announcement:{snapshot_hash}:{instrument_id}:{result_digest}"
            qualified = registry.validate_coverage(
                coverage,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                required_uses=uses,
            )
            coverage_payload = qualified.as_dict()
            resolution = DisclosureCoverageResolution(
                schema_id=DISCLOSURE_RESOLUTION_SCHEMA,
                status=qualified.status,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                provider_contract_id=coverage_payload["provider_contract_id"],
                coverage=qualified,
                error_code=None,
                limitations=tuple(coverage_payload["rights"]["limitations"]),
            )
        else:
            resolution_value = value.get("resolution")
            resolution = _disclosure_resolution_from_dict(
                registry,
                resolution_value,
                instrument_id=instrument_id,
                knowledge_cutoff=knowledge_cutoff,
                required_uses=uses,
            )
            expected_ref = (
                f"news_announcement:{snapshot_hash}:{instrument_id}:"
                f"{digest(resolution.as_dict())}"
            )
        if entry.get("evidence_ref") != expected_ref:
            _fail("NEWS_EVIDENCE_REF_INVALID", f"evidence.entries[{index}].evidence_ref", "NEWS reference does not bind its source result")
        if expected_resolution_json is not None:
            expected_json = expected_resolution_json.get(instrument_id)
            if expected_json is None or _canonical_json(resolution.as_dict()) != expected_json:
                _fail("NEWS_DISPATCH_EVIDENCE_CHANGED", f"evidence.entries[{index}].value.resolution", "resolution differs from factory-frozen evidence")
        selected[instrument_id] = resolution
    if set(selected) != expected:
        missing = sorted(expected - set(selected))
        _fail("NEWS_EVIDENCE_MISSING", "evidence.entries", f"NEWS coverage is missing for {missing}")
    if expected_resolution_json is not None and set(expected_resolution_json) != expected:
        _fail("NEWS_DISPATCH_SCOPE_INVALID", "dispatch.resolutions", "frozen resolution scope differs")
    return tuple((instrument_id, selected[instrument_id]) for instrument_id in instrument_ids)


def _disclosure_resolution_from_dict(
    registry: EquityDisclosureProviderRegistry,
    value: Any,
    *,
    instrument_id: str,
    knowledge_cutoff: str,
    required_uses: Sequence[str],
) -> DisclosureCoverageResolution:
    """Validate a serialized /1 resolution and re-open successful coverage."""
    location = "evidence.resolution"
    value = _object(value, location)
    expected_keys = {
        "schema_id", "status", "instrument_id", "knowledge_cutoff",
        "provider_contract_id", "coverage", "error_code", "limitations",
    }
    if "personal_observation" in value:
        expected_keys.add("personal_observation")
    _exact_keys(value, expected_keys, location)
    if value.get("schema_id") != DISCLOSURE_RESOLUTION_SCHEMA:
        _fail("NEWS_RESOLUTION_SCHEMA_INVALID", f"{location}.schema_id", "unsupported disclosure resolution")
    status = value.get("status")
    if type(status) is not str or status not in DISCLOSURE_RESOLUTION_STATUSES:
        _fail("NEWS_RESOLUTION_STATUS_INVALID", f"{location}.status", "unsupported disclosure resolution status")
    if value.get("instrument_id") != instrument_id:
        _fail("NEWS_SCOPE_MISMATCH", f"{location}.instrument_id", "resolution is for another instrument")
    if not _same_instant(value.get("knowledge_cutoff"), knowledge_cutoff):
        _fail("DISCLOSURE_CUTOFF_MISMATCH", f"{location}.knowledge_cutoff", "resolution cutoff differs")
    provider_contract_id = value.get("provider_contract_id")
    if provider_contract_id is not None:
        provider_contract_id = _string(provider_contract_id, f"{location}.provider_contract_id")
    raw_limitations = value.get("limitations")
    if type(raw_limitations) is not list or any(type(item) is not str or not item for item in raw_limitations):
        _fail("NEWS_RESOLUTION_INVALID", f"{location}.limitations", "resolution limitations must be non-empty strings")
    error_code = value.get("error_code")
    if error_code is not None:
        error_code = _string(error_code, f"{location}.error_code")
    raw_coverage = value.get("coverage")
    qualified: QualifiedDisclosureCoverage | None = None
    if status in {"PRESENT", "NO_EVENT"}:
        if not isinstance(raw_coverage, Mapping):
            _fail("NEWS_RESOLUTION_INVALID", f"{location}.coverage", "qualified status requires coverage")
        qualified = registry.validate_coverage(
            raw_coverage,
            instrument_id=instrument_id,
            knowledge_cutoff=knowledge_cutoff,
            required_uses=required_uses,
        )
    elif raw_coverage is not None:
        _fail("NEWS_RESOLUTION_INVALID", f"{location}.coverage", "missing status cannot carry qualified coverage")
    personal_json = None
    if "personal_observation" in value:
        owner = registry._current_personal_observation_owner()
        if (status != "COVERAGE_GAP" or provider_contract_id != owner.provider_contract_id
                or error_code not in {"PERSONAL_NEWS_METADATA_ONLY", "PERSONAL_NEWS_OBSERVATION_MISSING",
                                      "PERSONAL_NEWS_REQUEST_OBSERVED", "PERSONAL_NEWS_REQUEST_INCOMPLETE"}):
            _fail("PERSONAL_NEWS_RESOLUTION_INVALID", location, "personal observations never qualify coverage")
        owner.validate(
            value["personal_observation"], instrument_id=instrument_id,
            knowledge_cutoff=knowledge_cutoff, required_uses=required_uses,
        )
        if error_code != owner.resolution_error_code(value["personal_observation"]):
            _fail("PERSONAL_NEWS_RESOLUTION_INVALID", location, "request observation and reason differ")
        personal_json = _canonical_json(value["personal_observation"])
    try:
        return DisclosureCoverageResolution(
            schema_id=DISCLOSURE_RESOLUTION_SCHEMA,
            status=status,
            instrument_id=instrument_id,
            knowledge_cutoff=knowledge_cutoff,
            provider_contract_id=provider_contract_id,
            coverage=qualified,
            error_code=error_code,
            limitations=tuple(raw_limitations),
            personal_observation_json=personal_json,
        )
    except (TypeError, ValueError, DisclosureCoverageError) as exc:
        raise DisclosureCoverageError(
            "NEWS_RESOLUTION_INVALID", location,
            "serialized disclosure resolution violates its exact status contract",
        ) from exc


def _disclosure_resolution_failure(
    error: DisclosureCoverageError,
    *,
    instrument_id: str,
    knowledge_cutoff: str,
    provider_contract_id: str | None,
) -> DisclosureCoverageResolution:
    """Map qualification failures to explicit model-facing domain states."""
    code = error.code
    if code in {
        "DISCLOSURE_REQUEST_RESOLVER_NOT_READY",
        "DISCLOSURE_ISSUER_UNRESOLVED",
        "DISCLOSURE_PROVIDER_NOT_READY",
        "DISCLOSURE_ADAPTER_UNREGISTERED",
        "DISCLOSURE_DATA_USAGE_OWNER_NOT_READY",
        "CNINFO_TRANSPORT_NOT_CONFIGURED",
        "CNINFO_TRANSPORT_INVALID",
        "CNINFO_PRODUCTION_BINDING_INCOMPLETE",
    }:
        status = "SOURCE_NOT_CONFIGURED"
        limitation = "No qualified disclosure source is configured for this instrument."
    elif (
        code.startswith("RIGHTS_")
        or code.startswith("STATIC_MODEL_QUALIFICATION_RIGHTS_")
        or code.startswith("DISCLOSURE_DATA_USAGE_")
        or code.startswith("DISCLOSURE_DATA_PROVIDER_RESERVATION_")
        or code.startswith("DISCLOSURE_DATA_PROVIDER_SETTLEMENT_")
        or code == "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY"
    ):
        status = "RIGHTS_UNAVAILABLE"
        limitation = "Required source or DATA use rights could not be established."
    elif code in {
        "DISCLOSURE_REQUEST_RESOLUTION_FAILED",
        "DISCLOSURE_PROVIDER_ERROR",
        "TRUSTED_ACQUISITION_CLOCK_REQUIRED",
        "CNINFO_TRANSPORT_FAILED",
    }:
        status = "SOURCE_UNAVAILABLE"
        limitation = "The configured disclosure source did not return a qualified result."
    else:
        # Once a source has been selected, any failed qualification means the
        # result cannot prove cutoff-complete coverage. It must not become an
        # empty-event answer.
        status = "COVERAGE_GAP"
        limitation = "Disclosure coverage could not be proven complete through the requested cutoff."
    return DisclosureCoverageResolution(
        schema_id=DISCLOSURE_RESOLUTION_SCHEMA,
        status=status,
        instrument_id=instrument_id,
        knowledge_cutoff=knowledge_cutoff,
        provider_contract_id=provider_contract_id,
        coverage=None,
        error_code=code,
        limitations=(limitation,),
    )
def _pagination_from_receipts(
    page_receipts: Sequence[Mapping[str, Any]],
    page_refs: Sequence[str],
    records: Sequence[Mapping[str, Any]],
    source_as_of: str,
) -> dict[str, Any]:
    if not page_receipts or len(page_receipts) != len(page_refs):
        _fail("QUERY_NOT_CLOSED", "query.pagination", "terminal page proof is missing")
    all_ids: list[str] = []
    record_by_id = {row["document_id"]: row for row in records}
    previous_cursor: str | None = None
    stable_view: str | None = None
    reported_total: int | None = None
    for index, payload in enumerate(page_receipts, start=1):
        _strict_int(payload["page_number"], f"receipt.page[{index}].page_number", minimum=1)
        _strict_int(payload["page_count"], f"receipt.page[{index}].page_count", minimum=1)
        _strict_int(payload["record_count"], f"receipt.page[{index}].record_count")
        _strict_int(payload["reported_total"], f"receipt.page[{index}].reported_total")
        if payload["page_number"] != index or payload["page_count"] != len(page_receipts):
            _fail("QUERY_PAGE_SEQUENCE_INVALID", "query.pagination", "page sequence is not contiguous")
        if payload["cursor_in"] != previous_cursor:
            _fail("QUERY_CURSOR_MISMATCH", "query.pagination", "cursor chain is broken")
        _reference(payload["cursor_out"], "query.pagination.cursor_out")
        _reference(payload["stable_view_ref"], "query.pagination.stable_view_ref")
        if stable_view is None:
            stable_view = payload["stable_view_ref"]
        elif stable_view != payload["stable_view_ref"]:
            _fail("QUERY_VIEW_UNSTABLE", "query.pagination.stable_view_ref", "source view changed during pagination")
        if not _same_instant(payload["source_as_of"], source_as_of):
            _fail("QUERY_VIEW_UNSTABLE", "query.pagination.source_as_of", "page source time differs")
        terminal = payload["terminal"]
        if type(terminal) is not bool or terminal != (index == len(page_receipts)):
            _fail("QUERY_NOT_CLOSED", "query.pagination.terminal", "final page closure is not proven")
        ids = payload["record_ids"]
        if type(ids) is not list or any(not isinstance(item, str) for item in ids) or len(ids) != payload["record_count"] or len(set(ids)) != len(ids):
            _fail("QUERY_PAGE_INVALID", "query.pagination.record_ids", "page record identifiers/count are invalid")
        page_rows = [record_by_id[item] for item in ids if item in record_by_id]
        if len(page_rows) != len(ids) or _sha256_text(_canonical_json(page_rows)) != payload["records_sha256"]:
            _fail("QUERY_PAGE_RECORD_MISMATCH", "query.pagination.records_sha256", "durable page receipt does not bind the returned records")
        if reported_total is None:
            reported_total = payload["reported_total"]
        elif reported_total != payload["reported_total"]:
            _fail("QUERY_TOTAL_MISMATCH", "query.pagination.reported_total", "reported total differs between pages")
        all_ids.extend(ids)
        previous_cursor = payload["cursor_out"]
    expected_ids = [row["document_id"] for row in records]
    if len(set(all_ids)) != len(all_ids) or set(all_ids) != set(expected_ids):
        _fail("QUERY_PAGE_RECORD_MISMATCH", "query.pagination", "page receipts do not cover every record exactly once")
    if reported_total != len(records) or stable_view is None or previous_cursor is None:
        _fail("QUERY_TOTAL_MISMATCH", "query.pagination", "reported total does not equal deduplicated returned records")
    return {
        "page_count": len(page_receipts),
        "record_count": len(records),
        "reported_total": reported_total,
        "final_cursor_ref": previous_cursor,
        "stable_view_ref": stable_view,
        "closed": True,
    }


def _news_rights_finalize_reload() -> None:
    """Commit module reload while retaining identities held by live owners."""
    state = _NEWS_RIGHTS_MODULE_STATE
    module_globals = globals()
    structural_names = {
        "__dict__", "__weakref__", "__module__", "__name__", "__qualname__",
        "__bases__", "__mro__", "__classcell__",
    }

    current_classes = {
        name: value
        for name, value in tuple(module_globals.items())
        if type(value) is type
        and value.__module__ == __name__
        and value.__qualname__ == name
    }

    with state.lock:
        if state.initialized and not _NEWS_RIGHTS_RELOAD_ACTIVE:
            raise RuntimeError("NEWS_RIGHTS_MODULE_STATE_INCONSISTENT")
        replacements = []
        for name, previous in _NEWS_RIGHTS_RELOAD_PREVIOUS_CLASSES.items():
            current = current_classes.get(name)
            if (
                type(previous) is not type
                or type(current) is not type
                or previous.__module__ != __name__
                or current.__module__ != __name__
                or previous.__qualname__ != current.__qualname__
                or previous.__bases__ != current.__bases__
                or previous.__basicsize__ != current.__basicsize__
                or previous.__itemsize__ != current.__itemsize__
                or previous.__dictoffset__ != current.__dictoffset__
                or previous.__weakrefoffset__ != current.__weakrefoffset__
                or getattr(previous, "__slots__", None)
                    != getattr(current, "__slots__", None)
            ):
                raise RuntimeError(
                    f"NEWS_RIGHTS_MODULE_CLASS_INCOMPATIBLE:{name}"
                )
            replacements.append((name, previous, current))

        originals = [
            (previous, dict(vars(previous)))
            for _, previous, current in replacements
        ]
        class_replacements = {
            id(current): previous for _, previous, current in replacements
        }
        rebound_functions: dict[int, FunctionType] = {}

        def make_cell(value: object):
            return (lambda: value).__closure__[0]

        def rebind_class_references(value):
            replacement = class_replacements.get(id(value))
            if replacement is not None:
                return replacement
            if type(value) is tuple:
                values = tuple(rebind_class_references(item) for item in value)
                return value if all(a is b for a, b in zip(values, value, strict=True)) else values
            if type(value) is list:
                values = [rebind_class_references(item) for item in value]
                return value if all(a is b for a, b in zip(values, value, strict=True)) else values
            if type(value) is dict:
                values = {
                    rebind_class_references(key): rebind_class_references(item)
                    for key, item in value.items()
                }
                if len(values) == len(value) and all(
                    key in value and values[key] is item
                    for key, item in value.items()
                ):
                    return value
                return values
            if type(value) is FunctionType:
                known = rebound_functions.get(id(value))
                if known is not None:
                    return known
                original_closure = value.__closure__
                rebound_closure = None
                changed = False
                if original_closure is not None:
                    cells = []
                    for cell in original_closure:
                        try:
                            content = cell.cell_contents
                        except ValueError:
                            cells.append(cell)
                            continue
                        rebound_content = rebind_class_references(content)
                        if rebound_content is content:
                            cells.append(cell)
                        else:
                            cells.append(make_cell(rebound_content))
                            changed = True
                    rebound_closure = tuple(cells)
                defaults = rebind_class_references(value.__defaults__)
                keyword_defaults = rebind_class_references(value.__kwdefaults__)
                annotations = rebind_class_references(value.__annotations__)
                attributes = rebind_class_references(value.__dict__)
                changed = changed or any(
                    current is not original
                    for current, original in (
                        (defaults, value.__defaults__),
                        (keyword_defaults, value.__kwdefaults__),
                        (annotations, value.__annotations__),
                        (attributes, value.__dict__),
                    )
                )
                if not changed:
                    return value
                rebound = FunctionType(
                    value.__code__, value.__globals__, value.__name__,
                    defaults, rebound_closure,
                )
                rebound_functions[id(value)] = rebound
                rebound.__kwdefaults__ = keyword_defaults
                rebound.__annotations__ = annotations
                rebound.__dict__.update(attributes)
                rebound.__doc__ = value.__doc__
                rebound.__module__ = value.__module__
                rebound.__qualname__ = value.__qualname__
                if hasattr(value, "__type_params__"):
                    rebound.__type_params__ = value.__type_params__
                return rebound
            if type(value) is staticmethod:
                function = rebind_class_references(value.__func__)
                return value if function is value.__func__ else staticmethod(function)
            if type(value) is classmethod:
                function = rebind_class_references(value.__func__)
                return value if function is value.__func__ else classmethod(function)
            if type(value) is property:
                accessors = tuple(
                    rebind_class_references(item)
                    for item in (value.fget, value.fset, value.fdel)
                )
                if all(a is b for a, b in zip(
                    accessors, (value.fget, value.fset, value.fdel), strict=True,
                )):
                    return value
                return property(*accessors, doc=value.__doc__)
            return value

        try:
            for _, previous, current in replacements:
                new_attributes = {
                    attribute: rebind_class_references(value)
                    for attribute, value in vars(current).items()
                }
                old_attributes = dict(vars(previous))
                for attribute in old_attributes.keys() - new_attributes.keys() - structural_names:
                    type.__delattr__(previous, attribute)
                for attribute, value in new_attributes.items():
                    if attribute not in structural_names:
                        type.__setattr__(previous, attribute, value)
            for name, previous, _ in replacements:
                module_globals[name] = previous
        except BaseException:
            for previous, attributes in reversed(originals):
                try:
                    current_attributes = dict(vars(previous))
                    for attribute in current_attributes.keys() - attributes.keys() - structural_names:
                        type.__delattr__(previous, attribute)
                    for attribute, value in attributes.items():
                        if attribute not in structural_names:
                            type.__setattr__(previous, attribute, value)
                except BaseException:
                    state.reload_failed = True
            raise

        state.class_identities = {
            name: module_globals[name]
            for name in current_classes
        }
        state.reload_epoch = object() if state.initialized else state.reload_epoch
        state.reload_count += 1 if state.initialized else 0
        state.initialized = True
        state.reloading = False


_news_rights_finalize_reload()
_news_rights_finish_reload_abort_guard()


