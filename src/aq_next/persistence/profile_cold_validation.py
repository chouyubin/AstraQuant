"""Read-only cold validation helpers for archived profile objects.

These functions accept only manifest rows and bytes from a staged/cold bundle.
They never open a live profile, acquire a profile lease, create owner stores,
or infer identity from a path outside the archive object names.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import PurePosixPath
import re
from typing import Any, Callable, Mapping


_BACKTEST_ID = re.compile(r"^bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$")
_REQUEST_KEY = re.compile(r"^btreq-[0-9a-f]{64}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_DISCLOSURE_ARTIFACT_BYTES_MAX = 32 * 1024 * 1024
_DISCLOSURE_RECEIPT_BYTES_MAX = 16 * 1024 * 1024
_DISCLOSURE_MANIFEST_SCHEMA = "AQN-PROFILE-BACKUP-MANIFEST/7"
_DISCLOSURE_MANIFEST_SCHEMA_V8 = "AQN-PROFILE-BACKUP-MANIFEST/8"
_DISCLOSURE_MANIFEST_SCHEMAS = frozenset({
    _DISCLOSURE_MANIFEST_SCHEMA, _DISCLOSURE_MANIFEST_SCHEMA_V8,
})
_DISCLOSURE_RECEIPT_SCHEMA = "AQN-DISCLOSURE-EVIDENCE-OBJECT/1"
_DISCLOSURE_CAPTURE_SCHEMA = "AQN-CNINFO-SOURCE-CAPTURE/1"
DISCLOSURE_COLD_VALIDATOR = "ProfileColdValidation.disclosure_cold_copy/1"
_DISCLOSURE_ARTIFACT_REF = re.compile(r"snapshot-content:sha256:([0-9a-f]{64})\Z")
_DISCLOSURE_RECEIPT_REF = re.compile(r"disclosure-evidence:sha256:([0-9a-f]{64})\Z")
_DISCLOSURE_SHA = re.compile(r"[0-9a-f]{64}\Z")
_DISCLOSURE_RECEIPT_KINDS = frozenset({
    "ACQUISITION", "ISSUER_MAPPING", "RIGHTS", "RIGHTS_BASIS",
    "QUERY_PAGE", "REVISION_LEDGER", "SOURCE_CAPTURE",
})


class _DisclosureObjectLimitExceeded(Exception):
    pass
_TERMINAL = frozenset({"COMPLETED", "FAILED", "STOPPED"})
_REPORT_SCHEMA_VALIDATOR = "BacktestRunner.archived_report_schema/1"
_RUN_SCHEMA_VALIDATOR = "BacktestCold.run_record_schema/1"
_RUN_REGISTRY_VALIDATOR = "BacktestRunner.profile_run_registry/1"
_REPORT_IDENTITY_VALIDATOR = "BacktestRunner.archived_report_identity/1"
_MARKDOWN_VALIDATOR = "BacktestRunner.archived_report_markdown/1"
_OBJECT_DIGEST_VALIDATOR = "profile-backup-archived-object-digest/1"
_ARCHIVE_CLOSURE_REFERENCE = "backtest-archive-run-report/1"
_ARCHIVE_REGISTRY_REFERENCE = "backtest-archive-registry-record/1"
_ARCHIVE_REPORT_REFERENCE = "backtest-archive-report-run/1"
_ARCHIVE_MARKDOWN_REFERENCE = "backtest-archive-markdown-report/1"
_ARCHIVE_HISTORY_REFERENCE = "backtest-archive-history-run/1"

# These are the archived-run object classes recognized here. The wider V1–V6
# inventory also contains the top-level owner stores, public profile files,
# immutable import payloads, and the V6 restore-attempt sidecar.
ARCHIVE_OBJECT_FORMATS = {
    "BACKTEST_RUN_RECORD": "REQ26_27_JSON",
    "BACKTEST_RUN_PROFILE_REGISTRY": "REQ26_27_JSON",
    "SQLITE_BACKTEST_HISTORY": "SQLITE",
    "BACKTEST_REPORT_JSON": "REQ26_27_JSON",
    "BACKTEST_REPORT_MARKDOWN": "REQ26_27_MARKDOWN",
}
ARCHIVE_PAYLOAD_CLASSES = frozenset({
    "BACKTEST_RUN_RECORD",
    "BACKTEST_RUN_PROFILE_REGISTRY",
    "BACKTEST_REPORT_JSON",
    "BACKTEST_REPORT_MARKDOWN",
})
PROFILE_BACKUP_OBJECT_CLASSES = frozenset({
    "SQLITE_LEDGER", "SQLITE_JOBS", "SQLITE_SESSION", "SQLITE_SCHEDULER",
    "SQLITE_MCP_RESEARCH_SOURCES", "SQLITE_ACCOUNT_REVIEW",
    "SQLITE_DATA_PLUGIN_SOURCES", "SQLITE_STRATEGY_SUMMARIES",
    "SQLITE_RISK_QUOTA_NAV", "SQLITE_MODEL_BUDGET", "SQLITE_TEAM_RECORDS",
    "SQLITE_GRAPH_RECORDS", "SQLITE_KNOWLEDGE", "SQLITE_STRATEGY_WORKSPACE",
    "SQLITE_IMPORT_VIEWS", "SQLITE_SNAPSHOT_STORE", "PAPER_PROFILE_MANIFEST",
    "PAPER_ACCOUNT_CONFIGURATION", "PAPER_ACCOUNT_CONFIGURATION_ARCHIVE",
    "PAPER_ACCOUNT_ASSEMBLY_RECEIPT", "PUBLIC_MODEL_SETTINGS",
    "PUBLIC_PROVIDER_CATALOG", "TRADING_CALENDAR", "SCHEDULER_ANCHOR",
    "BACKTEST_RUN_REGISTRY", "IMMUTABLE_IMPORT_PAYLOAD", "BACKTEST_RUN_RECORD",
    "SNAPSHOT_IMPORT_CONTEXT",
    "MINUTE_REPLAY_DATASET_MANIFEST", "MINUTE_REPLAY_CSV", "MINUTE_REPLAY_XLSX",
    "MINUTE_REPLAY_SOURCE_RESPONSE",
    "SQLITE_BACKTEST_HISTORY", "BACKTEST_REPORT_JSON", "BACKTEST_REPORT_MARKDOWN",
    "BACKTEST_RUN_PROFILE_REGISTRY", "RESTORE_ATTEMPT_HISTORY_SNAPSHOT",
    "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
    "PROFILE_HOST_PREFERENCES", "PROFILE_ACCOUNT_REVIEW_SCHEDULE",
    "PROFILE_STRATEGY_SUMMARY_SCHEDULE", "PROFILE_NOTIFICATION_CENTER",
    "PROFILE_NOTIFICATION_ARCHIVE_PAGE", "PROFILE_NOTIFICATION_ARCHIVE_ID",
    "PROFILE_ACCOUNT_CATALOG_ENTRY",
})
PROFILE_BACKUP_EXCLUDED_CLASSES = frozenset({
    "SECRET_MATERIAL", "LEASE_CONTROL", "LEASE_CHILD_FAMILY_CONTROL",
})
ARCHIVE_VALIDATOR_IDS = frozenset({
    "REQ26_27-backtest-artifact-classification/1",
    "profile-backup-owner-validator/1",
    _OBJECT_DIGEST_VALIDATOR,
    _RUN_SCHEMA_VALIDATOR,
    _RUN_REGISTRY_VALIDATOR,
    _REPORT_SCHEMA_VALIDATOR,
    _REPORT_IDENTITY_VALIDATOR,
    _MARKDOWN_VALIDATOR,
})

MINUTE_REPLAY_OBJECT_CLASSES = frozenset({
    "MINUTE_REPLAY_DATASET_MANIFEST", "MINUTE_REPLAY_CSV", "MINUTE_REPLAY_XLSX",
    "MINUTE_REPLAY_SOURCE_RESPONSE",
})
MINUTE_REPLAY_COLD_VALIDATOR = "MinuteReplayImportStore.cold_dataset/1"
_MINUTE_REPLAY_DATASET_ID = re.compile(r"mrd_[0-9a-f]{32}\Z")


def classify_minute_replay_object(relative_path: str, manifest_schema: str) -> tuple[str, str] | None:
    if (manifest_schema != _DISCLOSURE_MANIFEST_SCHEMA_V8
            or type(relative_path) is not str or "\\" in relative_path):
        return None
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if (pure.as_posix() != relative_path or len(parts) != 3
            or parts[0] != "minute-replay-datasets"
            or _MINUTE_REPLAY_DATASET_ID.fullmatch(parts[1]) is None):
        return None
    if parts[2] == "dataset.json":
        return "MINUTE_REPLAY_DATASET_MANIFEST", "MINUTE_REPLAY_JSON"
    if parts[2] in {"source-response.json", "security-response.json"}:
        # The data owner must prove each exact file is required by its manifest
        # and validate both the security binding and immutable source bytes.
        return "MINUTE_REPLAY_SOURCE_RESPONSE", "MINUTE_REPLAY_JSON"
    if re.fullmatch(r"entry-[0-9]{4}\.csv", parts[2]):
        return "MINUTE_REPLAY_CSV", "MINUTE_REPLAY_CSV"
    if re.fullmatch(r"workbook-[0-9]{4}\.xlsx", parts[2]):
        return "MINUTE_REPLAY_XLSX", "MINUTE_REPLAY_XLSX"
    return None


def is_minute_replay_directory(relative_path: str, manifest_schema: str) -> bool:
    if (manifest_schema != _DISCLOSURE_MANIFEST_SCHEMA_V8
            or type(relative_path) is not str or "\\" in relative_path):
        return False
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    return (pure.as_posix() == relative_path and (
        relative_path == "minute-replay-datasets"
        or len(parts) == 2 and parts[0] == "minute-replay-datasets"
        and _MINUTE_REPLAY_DATASET_ID.fullmatch(parts[1]) is not None))


def classify_archived_object(relative_path: str) -> tuple[str, str] | None:
    """Classify only exact owner-shaped files below ``backtest/_archive/<id>``."""
    if type(relative_path) is not str or "\\" in relative_path:
        return None
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if (
        pure.is_absolute() or pure.as_posix() != relative_path or ".." in parts
        or len(parts) < 4 or parts[0:2] != ("backtest", "_archive")
        or _BACKTEST_ID.fullmatch(parts[2]) is None
    ):
        return None
    backtest_id = parts[2]
    tail = parts[3:]
    if tail == ("backtest-run.json",):
        return "BACKTEST_RUN_RECORD", "REQ26_27_JSON"
    if tail == ("backtest-runs.json",):
        return "BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON"
    if tail == ("history-cache.sqlite3",):
        return "SQLITE_BACKTEST_HISTORY", "SQLITE"
    if tail == ("reports", f"report-{backtest_id}.json"):
        return "BACKTEST_REPORT_JSON", "REQ26_27_JSON"
    if tail == ("reports", f"report-{backtest_id}.md"):
        return "BACKTEST_REPORT_MARKDOWN", "REQ26_27_MARKDOWN"
    return None


def classify_backtest_object(relative_path: str) -> tuple[str, str] | None:
    """Classify a run object under either its live profile or retained archive."""
    archived = classify_archived_object(relative_path)
    if archived is not None:
        return archived
    if type(relative_path) is not str or "\\" in relative_path:
        return None
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if (
        pure.is_absolute() or pure.as_posix() != relative_path or ".." in parts
        or len(parts) < 3 or parts[0] != "backtest"
        or _BACKTEST_ID.fullmatch(parts[1]) is None
    ):
        return None
    backtest_id = parts[1]
    tail = parts[2:]
    if tail == ("backtest-run.json",):
        return "BACKTEST_RUN_RECORD", "REQ26_27_JSON"
    if tail == ("backtest-runs.json",):
        return "BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON"
    if tail == ("history-cache.sqlite3",):
        return "SQLITE_BACKTEST_HISTORY", "SQLITE"
    if tail == ("reports", f"report-{backtest_id}.json"):
        return "BACKTEST_REPORT_JSON", "REQ26_27_JSON"
    if tail == ("reports", f"report-{backtest_id}.md"):
        return "BACKTEST_REPORT_MARKDOWN", "REQ26_27_MARKDOWN"
    return None


def classify_disclosure_object(relative_path: str, manifest_schema: str) -> tuple[str, str] | None:
    """Classify only the two exact disclosure namespaces in backup manifest V7 or V8."""
    if (
        type(manifest_schema) is not str or manifest_schema not in _DISCLOSURE_MANIFEST_SCHEMAS
        or type(relative_path) is not str or "\\" in relative_path
    ):
        return None
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if pure.is_absolute() or pure.as_posix() != relative_path or ".." in parts or len(parts) != 4:
        return None
    if parts[:2] != ("imports", "disclosures"):
        return None
    if parts[2] == "artifacts" and _DISCLOSURE_SHA.fullmatch(parts[3]) is not None:
        return "DISCLOSURE_SOURCE_ARTIFACT", "CONTENT_ADDRESSED_BYTES"
    if parts[2] == "receipts" and re.fullmatch(r"[0-9a-f]{64}\.json", parts[3]) is not None:
        return "DISCLOSURE_SOURCE_RECEIPT", "CONTENT_ADDRESSED_JSON"
    return None


def is_disclosure_directory(relative_path: str, manifest_schema: str) -> bool:
    """Return true only for the explicit V7/V8 disclosure directory skeleton."""
    return (
        type(manifest_schema) is str and manifest_schema in _DISCLOSURE_MANIFEST_SCHEMAS
        and type(relative_path) is str and relative_path in {
            "imports/disclosures", "imports/disclosures/artifacts", "imports/disclosures/receipts",
        }
    )


def disclosure_object_byte_limit(class_id: str) -> int | None:
    if class_id == "DISCLOSURE_SOURCE_ARTIFACT":
        return _DISCLOSURE_ARTIFACT_BYTES_MAX
    if class_id == "DISCLOSURE_SOURCE_RECEIPT":
        return _DISCLOSURE_RECEIPT_BYTES_MAX
    return None


def _disclosure_json(raw: bytes, byte_limit: int) -> Any:
    if type(raw) is not bytes or not raw or len(raw) > byte_limit:
        raise ValueError("bounded disclosure JSON required")

    def pairs(values):
        result = {}
        for key, value in values:
            if key in result:
                raise ValueError("duplicate disclosure JSON key")
            result[key] = value
        return result

    def invalid_constant(_value):
        raise ValueError("non-finite disclosure JSON number")

    body = json.loads(
        raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid_constant,
    )
    canonical = json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    if canonical != raw:
        raise ValueError("noncanonical disclosure JSON")
    return body


def _disclosure_exact_keys(value: Any, expected: frozenset[str]) -> bool:
    return type(value) is dict and set(value) == expected


def _disclosure_digest(value: Any) -> bool:
    return type(value) is str and _DISCLOSURE_SHA.fullmatch(value) is not None


def _disclosure_artifact_pair(reference: Any, digest: Any) -> str | None:
    if type(reference) is not str or not _disclosure_digest(digest):
        return None
    match = _DISCLOSURE_ARTIFACT_REF.fullmatch(reference)
    if match is None or match.group(1) != digest:
        return None
    return match.group(1)


def _disclosure_receipt_digest(reference: Any) -> str | None:
    if type(reference) is not str:
        return None
    match = _DISCLOSURE_RECEIPT_REF.fullmatch(reference)
    return match.group(1) if match is not None else None


def _disclosure_receipt_payload(kind: str, payload: Any) -> tuple[set[str], set[str]]:
    """Validate the fixed receipt payload shape and collect only named local refs."""
    page_receipts: set[str] = set()
    artifact_refs: set[str] = set()
    common = {"query_digest"}
    payload_keys = {
        "ACQUISITION": common | {"lower", "upper", "origin"},
        "ISSUER_MAPPING": common | {"instrument_id", "issuer_ref", "effective_from", "effective_until"},
        "RIGHTS": common | {"basis_refs", "permitted_uses", "limitations"},
        "RIGHTS_BASIS": {"basis_id", "permitted_uses", "limitations"},
        "QUERY_PAGE": common | {
            "page_number", "page_count", "record_ids", "record_count", "reported_total",
            "cursor_in", "cursor_out", "stable_view_ref", "terminal", "records_sha256", "source_as_of",
        },
        "REVISION_LEDGER": common | {
            "instrument_id", "issuer_ref", "ledger_ref", "ledger_sha256",
            "complete_through", "revisions_sha256",
        },
        "SOURCE_CAPTURE": {
            "schema_id", "query_digest", "query_identity", "capture_status", "failure_code",
            "request_ref", "request_sha256", "pages", "documents", "source_times",
            "rights_status", "revision_status", "retraction_status",
        },
    }
    expected = payload_keys.get(kind)
    if expected is None or not _disclosure_exact_keys(payload, frozenset(expected)):
        raise ValueError("receipt payload shape invalid")
    if kind == "SOURCE_CAPTURE":
        if payload.get("schema_id") != _DISCLOSURE_CAPTURE_SCHEMA:
            raise ValueError("source capture schema invalid")
        if payload.get("capture_status") not in {
            "RESPONSE_RECEIVED", "EMPTY_RESULT", "NETWORK_FAILURE", "UNSTABLE_PAGINATION",
            "MISSING_PAGE", "SOURCE_BYTES_MISSING", "ADAPTER_REJECTED",
        }:
            raise ValueError("source capture status invalid")
        if any(payload.get(name) != "UNKNOWN" for name in (
            "rights_status", "revision_status", "retraction_status",
        )):
            raise ValueError("source qualification facts are not unknown")
        if not _disclosure_digest(payload.get("query_digest")):
            raise ValueError("source capture query digest invalid")
        identity = payload.get("query_identity")
        identity_keys = frozenset({
            "source_domain", "instrument_id", "issuer_ref", "knowledge_cutoff",
            "scope_ref", "start_at", "end_at", "document_types",
        })
        if not _disclosure_exact_keys(identity, identity_keys):
            raise ValueError("source capture query identity invalid")
        request_ref = payload.get("request_ref")
        request_hash = payload.get("request_sha256")
        if (request_ref is None) != (request_hash is None):
            raise ValueError("source capture query artifact pair invalid")
        if request_ref is not None:
            digest = _disclosure_artifact_pair(request_ref, request_hash)
            if digest is None:
                raise ValueError("source capture query artifact reference invalid")
            artifact_refs.add(digest)
        pages = payload.get("pages")
        documents = payload.get("documents")
        source_times = payload.get("source_times")
        if type(pages) is not list or len(pages) > 256:
            raise ValueError("source capture page list invalid")
        if type(documents) is not list or len(documents) > 10000:
            raise ValueError("source capture document list invalid")
        time_keys = frozenset({
            "document_id", "published_at", "available_at", "time_precision",
            "upstream_updated_at", "supersedes_revision_id", "withdrawn_at",
        })
        if type(source_times) is not list or len(source_times) > 10000 or any(
            not _disclosure_exact_keys(row, time_keys) for row in source_times
        ):
            raise ValueError("source capture time rows invalid")
        page_keys = frozenset({
            "page_number", "page_receipt_ref", "request_ref", "request_sha256",
            "response_ref", "response_sha256", "cursor_in", "cursor_out",
            "stable_view_ref", "source_as_of", "record_ids",
        })
        for page in pages:
            if not _disclosure_exact_keys(page, page_keys):
                raise ValueError("source capture page row invalid")
            receipt_digest = _disclosure_receipt_digest(page.get("page_receipt_ref"))
            if receipt_digest is None:
                raise ValueError("source capture page receipt reference invalid")
            page_receipts.add(receipt_digest)
            for ref_name, hash_name in (("request_ref", "request_sha256"), ("response_ref", "response_sha256")):
                digest = _disclosure_artifact_pair(page.get(ref_name), page.get(hash_name))
                if digest is None:
                    raise ValueError("source capture page artifact reference invalid")
                artifact_refs.add(digest)
        document_keys = frozenset({"document_id", "content_ref", "content_sha256"})
        for document in documents:
            if not _disclosure_exact_keys(document, document_keys):
                raise ValueError("source capture document row invalid")
            digest = _disclosure_artifact_pair(
                document.get("content_ref"), document.get("content_sha256"),
            )
            if digest is None:
                raise ValueError("source capture document artifact reference invalid")
            artifact_refs.add(digest)
    elif kind == "REVISION_LEDGER":
        if not _disclosure_digest(payload.get("query_digest")) or not _disclosure_digest(payload.get("ledger_sha256")):
            raise ValueError("revision ledger receipt digest invalid")
        digest = _disclosure_artifact_pair(payload.get("ledger_ref"), payload.get("ledger_sha256"))
        if digest is None:
            raise ValueError("revision ledger artifact reference invalid")
        artifact_refs.add(digest)
    elif kind in {"ACQUISITION", "ISSUER_MAPPING", "RIGHTS", "QUERY_PAGE"}:
        if not _disclosure_digest(payload.get("query_digest")):
            raise ValueError("receipt query digest invalid")
    return artifact_refs, page_receipts


def verify_disclosure_cold_copy(
    *, relative_paths: tuple[str, ...], read_relative: Callable[[str], bytes | None],
) -> dict[str, Any]:
    """Validate only the closed V7 namespace, canonical receipts and explicit local refs.

    This is storage-integrity validation. Rights, revision/retraction completeness,
    and source qualification are deliberately fixed to UNKNOWN/NOT_GRANTED.
    """
    if type(relative_paths) is not tuple or not callable(read_relative):
        raise TypeError("exact disclosure cold-copy inputs are required")
    if any(type(relative) is not str for relative in relative_paths):
        return {
            "validator_id": DISCLOSURE_COLD_VALIDATOR,
            "result": "FAIL",
            "detail_code": "PROFILE_BACKUP_DISCLOSURE_NAMESPACE_INVALID",
            "facts": {
                "artifact_count": 0, "receipt_count": 0,
                "referenced_artifact_count": 0, "missing_artifact_count": 0,
                "unreferenced_artifact_count": 0, "provider_contract_ids": [],
                "rights_status": "UNKNOWN", "revision_status": "UNKNOWN",
                "retraction_status": "UNKNOWN", "qualification": "NOT_GRANTED",
            },
        }
    ordered = tuple(sorted(relative_paths))
    artifact_paths: dict[str, str] = {}
    receipt_paths: dict[str, str] = {}
    error_code: str | None = None
    if len(set(ordered)) != len(ordered):
        error_code = "PROFILE_BACKUP_DISCLOSURE_NAMESPACE_INVALID"
    for relative in ordered:
        classification = classify_disclosure_object(relative, _DISCLOSURE_MANIFEST_SCHEMA)
        if classification is None:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_NAMESPACE_INVALID"
            continue
        parts = PurePosixPath(relative).parts
        digest = parts[3][:-5] if classification[0] == "DISCLOSURE_SOURCE_RECEIPT" else parts[3]
        target = receipt_paths if classification[0] == "DISCLOSURE_SOURCE_RECEIPT" else artifact_paths
        if digest in target:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_NAMESPACE_INVALID"
        target[digest] = relative
    verified_artifacts: set[str] = set()
    verified_receipts: dict[str, tuple[str, dict[str, Any]]] = {}
    for digest, relative in sorted(artifact_paths.items()):
        try:
            raw = read_relative(relative)
        except _DisclosureObjectLimitExceeded:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED"
            continue
        except Exception:
            raw = None
        if type(raw) is not bytes:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_MISSING"
        elif len(raw) > _DISCLOSURE_ARTIFACT_BYTES_MAX:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED"
        elif hashlib.sha256(raw).hexdigest() != digest:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_HASH_MISMATCH"
        else:
            verified_artifacts.add(digest)
    provider_ids: set[str] = set()
    referenced_artifacts: set[str] = set()
    referenced_receipts: set[str] = set()
    for digest, relative in sorted(receipt_paths.items()):
        try:
            raw = read_relative(relative)
            if type(raw) is not bytes:
                error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_MISSING"
                continue
            if len(raw) > _DISCLOSURE_RECEIPT_BYTES_MAX:
                error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED"
                continue
        except _DisclosureObjectLimitExceeded:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED"
            continue
        try:
            if hashlib.sha256(raw).hexdigest() != digest:
                error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_HASH_MISMATCH"
                continue
            envelope = _disclosure_json(raw, _DISCLOSURE_RECEIPT_BYTES_MAX)
            fields = frozenset({"schema_id", "provider_contract_id", "kind", "payload_json", "payload_sha256"})
            if not _disclosure_exact_keys(envelope, fields):
                raise ValueError("receipt envelope shape invalid")
            provider_id = envelope.get("provider_contract_id")
            kind = envelope.get("kind")
            payload_text = envelope.get("payload_json")
            payload_hash = envelope.get("payload_sha256")
            if (
                envelope.get("schema_id") != _DISCLOSURE_RECEIPT_SCHEMA
                or type(provider_id) is not str or not provider_id.strip() or len(provider_id) > 256
                or kind not in _DISCLOSURE_RECEIPT_KINDS
                or type(payload_text) is not str
                or not _disclosure_digest(payload_hash)
                or hashlib.sha256(payload_text.encode("utf-8")).hexdigest() != payload_hash
            ):
                raise ValueError("receipt envelope fields invalid")
            payload = _disclosure_json(payload_text.encode("utf-8"), _DISCLOSURE_RECEIPT_BYTES_MAX)
            if type(payload) is not dict:
                raise ValueError("receipt payload object required")
            artifact_refs, receipt_refs = _disclosure_receipt_payload(kind, payload)
            provider_ids.add(provider_id)
            referenced_artifacts.update(artifact_refs)
            referenced_receipts.update(receipt_refs)
            verified_receipts[digest] = (kind, payload)
        except Exception:
            error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_RECEIPT_INVALID"
    missing_artifact_count = len(referenced_artifacts - verified_artifacts)
    if missing_artifact_count:
        error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_ARTIFACT_MISSING"
    if referenced_receipts - set(verified_receipts):
        error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_RECEIPT_MISSING"
    if any(
        digest in verified_receipts and verified_receipts[digest][0] != "QUERY_PAGE"
        for digest in referenced_receipts
    ):
        error_code = error_code or "PROFILE_BACKUP_DISCLOSURE_RECEIPT_KIND_MISMATCH"
    facts = {
        "artifact_count": len(artifact_paths),
        "receipt_count": len(receipt_paths),
        "referenced_artifact_count": len(referenced_artifacts),
        "missing_artifact_count": missing_artifact_count,
        "unreferenced_artifact_count": len(set(artifact_paths) - referenced_artifacts),
        "provider_contract_ids": sorted(provider_ids),
        "rights_status": "UNKNOWN",
        "revision_status": "UNKNOWN",
        "retraction_status": "UNKNOWN",
        "qualification": "NOT_GRANTED",
    }
    return {
        "validator_id": DISCLOSURE_COLD_VALIDATOR,
        "result": "FAIL" if error_code else "PASS",
        "detail_code": error_code,
        "facts": facts,
    }


def is_archived_directory(relative_path: str) -> bool:
    """Return whether a directory is a permitted structural archive directory."""
    if type(relative_path) is not str or "\\" in relative_path:
        return False
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if pure.is_absolute() or pure.as_posix() != relative_path or ".." in parts:
        return False
    if parts == ("backtest", "_archive"):
        return True
    if len(parts) == 3 and parts[0:2] == ("backtest", "_archive"):
        return _BACKTEST_ID.fullmatch(parts[2]) is not None
    return (
        len(parts) == 4 and parts[0:2] == ("backtest", "_archive")
        and _BACKTEST_ID.fullmatch(parts[2]) is not None
        and parts[3] == "reports"
    )


def is_archive_payload_row(item: Mapping[str, Any]) -> bool:
    """Compatibility name for bytes-bearing direct or archived run artifacts."""
    return (
        type(item) is dict
        and type(item.get("relative_path")) is str
        and classify_backtest_object(item["relative_path"]) is not None
        and item.get("class_id") in ARCHIVE_PAYLOAD_CLASSES
    )


is_backtest_payload_row = is_archive_payload_row


def _failure(validator_id: str, code: str, result: str = "FAIL") -> dict[str, Any]:
    return {"validator_id": validator_id, "result": result, "detail_code": code}


def _json(raw: bytes) -> Any:
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value

    def invalid_constant(_value):
        raise ValueError("non-finite JSON number")

    return json.loads(
        raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=invalid_constant,
    )


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _digest_check(item: Mapping[str, Any], raw: bytes | None) -> dict[str, Any]:
    if (
        raw is None or type(item.get("artifact_bytes")) is not int
        or type(item.get("artifact_bytes")) is bool or item.get("artifact_bytes", -1) < 0
        or type(item.get("artifact_sha256")) is not str
        or _SHA256.fullmatch(item.get("artifact_sha256", "")) is None
    ):
        return _failure(
            _OBJECT_DIGEST_VALIDATOR,
            "PROFILE_BACKUP_BACKTEST_ARCHIVE_DIGEST_UNVERIFIED",
            "UNVERIFIED",
        )
    matches = (
        len(raw) == item["artifact_bytes"]
        and _sha256(raw) == item["artifact_sha256"]
    )
    return {
        "validator_id": _OBJECT_DIGEST_VALIDATOR,
        "result": "PASS" if matches else "FAIL",
        "detail_code": None if matches else "PROFILE_BACKUP_BACKTEST_ARCHIVE_HASH_MISMATCH",
        "facts": {"artifact_bytes": len(raw), "artifact_sha256": _sha256(raw)},
    }


def _valid_date(value: Any) -> bool:
    if type(value) is not str:
        return False
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return False
    return parsed.isoformat() == value


def _valid_run_record(value: Any, backtest_id: str, *, archived: bool) -> tuple[bool, str]:
    if type(value) is not dict:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_RECORD_INVALID"
    if value.get("backtest_id") != backtest_id:
        return False, "PROFILE_BACKUP_BACKTEST_ARCHIVE_IDENTITY_MISMATCH"
    statuses = _TERMINAL if archived else _TERMINAL | {"RUNNING", "PAUSED"}
    if value.get("status") not in statuses:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_STATUS_INVALID"
    request_key = value.get("request_key")
    if request_key is not None and (
        type(request_key) is not str or _REQUEST_KEY.fullmatch(request_key) is None
    ):
        return False, "PROFILE_BACKUP_BACKTEST_RUN_REQUEST_KEY_INVALID"
    if not _valid_date(value.get("start_date")) or not _valid_date(value.get("end_date")):
        return False, "PROFILE_BACKUP_BACKTEST_RUN_PERIOD_INVALID"
    if value["start_date"] > value["end_date"]:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_PERIOD_INVALID"
    cash = value.get("initial_cash")
    if type(cash) is not str:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_CASH_INVALID"
    try:
        parsed_cash = Decimal(cash)
    except InvalidOperation:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_CASH_INVALID"
    try:
        rounded_cash = parsed_cash.quantize(Decimal("0.01"))
    except InvalidOperation:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_CASH_INVALID"
    if not parsed_cash.is_finite() or parsed_cash <= 0 or parsed_cash != rounded_cash:
        return False, "PROFILE_BACKUP_BACKTEST_RUN_CASH_INVALID"
    for field in ("created_at", "finished_at"):
        if value.get(field) is not None and type(value.get(field)) is not str:
            return False, "PROFILE_BACKUP_BACKTEST_RUN_TIMESTAMP_INVALID"
    for field in ("failure_code", "data_binding_id"):
        if value.get(field) is not None and type(value.get(field)) is not str:
            return False, "PROFILE_BACKUP_BACKTEST_RUN_FIELD_INVALID"
    for field in ("days_total", "days_done", "research_calls", "orders_filled", "discarded_after_stop"):
        if field in value and (
            type(value[field]) is not int or value[field] < 0
        ):
            return False, "PROFILE_BACKUP_BACKTEST_RUN_COUNTER_INVALID"
    symbols = value.get("symbols")
    if symbols is not None and (
        type(symbols) is not list
        or any(type(symbol) is not str for symbol in symbols)
        or len(symbols) != len(set(symbols))
    ):
        return False, "PROFILE_BACKUP_BACKTEST_RUN_SYMBOLS_INVALID"
    return True, ""


def _owner_report_valid(report: Any, backtest_id: str, status: Any) -> tuple[bool | None, str]:
    try:
        from aq_next.backtest_runner import BacktestRunner

        valid = BacktestRunner._archived_report_is_valid(report, backtest_id, status)
    except Exception:
        return None, "PROFILE_BACKUP_BACKTEST_ARCHIVE_OWNER_VALIDATOR_UNAVAILABLE"
    return bool(valid), "PROFILE_BACKUP_BACKTEST_REPORT_SCHEMA_INVALID"


def _report_identity_matches(report: dict[str, Any], run: dict[str, Any]) -> bool:
    try:
        from aq_next.backtest_runner import BacktestRunner

        expected = BacktestRunner.build_report_body(run)
    except Exception:
        return False
    # Compare every field projected by the production report builder. The
    # owner validator separately checks the report schema and terminal state;
    # this binds all persisted report facts (including fills, fees, decisions,
    # coverage and equity) to the exact cold run record.
    return all(report.get(field) == value for field, value in expected.items())


def _reference(source: str, target: str, relation: str, validator_id: str,
               result: str, compared: dict[str, Any] | None = None) -> dict[str, Any]:
    return {
        "source_object": source,
        "target_object": target,
        "relation": relation,
        "compared": {} if compared is None else compared,
        "validator_id": validator_id,
        "result": result,
    }


def lazy_store_absence_issues(missing_store_paths: Any) -> list[str]:
    """Describe cut-observed absence without claiming owner initialization state."""
    if type(missing_store_paths) not in (list, tuple, set, frozenset):
        return ["PROFILE_BACKUP_LAZY_STORE_ABSENCE_STATE_UNKNOWN"]
    return [
        f"PROFILE_BACKUP_LAZY_STORE_ABSENCE_STATE_UNKNOWN:{path}"
        for path in sorted(missing_store_paths)
        if type(path) is str and path
    ]


def validate_archived_backtest_inventory(
    objects: list[dict[str, Any]],
    payloads: Mapping[str, bytes],
    *,
    archive_ids: tuple[str, ...] | list[str] = (),
) -> dict[str, Any]:
    """Validate all declared archived-run objects and their internal links.

    ``payloads`` contains only exact bytes read from copied bundle objects.
    SQLite history-cache rows continue through their existing owner validator;
    this helper checks only its path identity and manifest-bound digest metadata.
    """
    results: dict[str, list[dict[str, Any]]] = {}
    references: list[dict[str, Any]] = []
    issues: list[str] = []
    parsed: dict[str, Any] = {}
    groups: dict[str, dict[str, tuple[dict[str, Any], bytes | None]]] = {}
    scopes: dict[str, str] = {}

    for item in objects:
        if type(item) is not dict or type(item.get("relative_path")) is not str:
            continue
        classified = classify_backtest_object(item["relative_path"])
        if classified is None:
            continue
        relative = item["relative_path"]
        expected_class, expected_format = classified
        validators: list[dict[str, Any]] = []
        if (item.get("class_id"), item.get("format_id")) != (expected_class, expected_format):
            validators.append(_failure(
                "profile-backup-archived-object-class/1",
                "PROFILE_BACKUP_OBJECT_CLASS_INVALID",
            ))
            results[relative] = validators
            issues.append("PROFILE_BACKUP_OBJECT_CLASS_INVALID")
            continue
        payload = payloads.get(relative) if expected_class in ARCHIVE_PAYLOAD_CLASSES else None
        if expected_class in ARCHIVE_PAYLOAD_CLASSES:
            digest = _digest_check(item, payload)
            validators.append(digest)
            if digest["result"] == "FAIL":
                issues.append(digest["detail_code"])
        path_parts = PurePosixPath(relative).parts
        archived = path_parts[1] == "_archive"
        run_id = path_parts[2] if archived else path_parts[1]
        tail = path_parts[3:] if archived else path_parts[2:]
        scope = "archive" if archived else "direct"
        previous_scope = scopes.setdefault(run_id, scope)
        if previous_scope != scope:
            validators.append(_failure(
                "profile-backup-backtest-profile-unique/1",
                "PROFILE_BACKUP_BACKTEST_DUPLICATE_PROFILE_IDENTITY",
            ))
            issues.append("PROFILE_BACKUP_BACKTEST_DUPLICATE_PROFILE_IDENTITY")
        kind = (
            "run" if tail == ("backtest-run.json",)
            else "registry" if tail == ("backtest-runs.json",)
            else "history" if tail == ("history-cache.sqlite3",)
            else "report" if tail == ("reports", f"report-{run_id}.json")
            else "markdown" if tail == ("reports", f"report-{run_id}.md")
            else "unknown"
        )
        group = groups.setdefault(run_id, {})
        if kind in group:
            validators.append(_failure(
                "profile-backup-archived-object-unique/1",
                "PROFILE_BACKUP_BACKTEST_ARCHIVE_DUPLICATE_OBJECT",
            ))
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_DUPLICATE_OBJECT")
        else:
            group[kind] = (item, payload)

        if expected_class == "SQLITE_BACKTEST_HISTORY":
            results[relative] = validators
            continue
        if payload is None:
            validators.append(_failure(
                "profile-backup-archived-object-payload/1",
                "PROFILE_BACKUP_BACKTEST_ARCHIVE_PAYLOAD_UNVERIFIED",
                "UNVERIFIED",
            ))
            results[relative] = validators
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_PAYLOAD_UNVERIFIED")
            continue
        try:
            decoded = _json(payload) if expected_format == "REQ26_27_JSON" else payload.decode("utf-8")
        except (UnicodeDecodeError, ValueError, json.JSONDecodeError):
            validators.append(_failure(
                "profile-backup-archived-object-schema/1",
                "PROFILE_BACKUP_BACKTEST_ARCHIVE_JSON_INVALID"
                if expected_format == "REQ26_27_JSON"
                else "PROFILE_BACKUP_BACKTEST_ARCHIVE_MARKDOWN_INVALID",
            ))
            results[relative] = validators
            issues.append(validators[-1]["detail_code"])
            continue
        parsed[relative] = decoded
        if kind == "run":
            valid, code = _valid_run_record(decoded, run_id, archived=scope == "archive")
            validators.append({
                "validator_id": _RUN_SCHEMA_VALIDATOR,
                "result": "PASS" if valid else "FAIL",
                "detail_code": None if valid else code,
                "facts": {"backtest_id": run_id, "status": decoded.get("status") if type(decoded) is dict else None},
            })
        elif kind == "registry":
            valid = (
                type(decoded) is dict
                and set(decoded) == {"schema_version", "request_key_formula", "runs"}
                and decoded.get("schema_version") == 1
                and decoded.get("request_key_formula") == "v1"
                and type(decoded.get("runs")) is dict
                and set(decoded["runs"]) == {run_id}
                and type(decoded["runs"].get(run_id)) is dict
                and decoded["runs"][run_id].get("backtest_id") == run_id
            )
            validators.append({
                "validator_id": _RUN_REGISTRY_VALIDATOR,
                "result": "PASS" if valid else "FAIL",
                "detail_code": None if valid else "PROFILE_BACKUP_BACKTEST_RUN_REGISTRY_INVALID",
                "facts": {"backtest_id": run_id, "run_count": len(decoded.get("runs", {})) if type(decoded) is dict and type(decoded.get("runs")) is dict else None},
            })
        elif kind == "report":
            # Full owner/schema and run-record identity checks are completed
            # below after every run object has been read from the cold bundle.
            validators.append({
                "validator_id": _REPORT_SCHEMA_VALIDATOR,
                "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_BACKTEST_REPORT_RUN_REFERENCE_PENDING",
            })
        elif kind == "markdown":
            validators.append({
                "validator_id": _MARKDOWN_VALIDATOR,
                "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_BACKTEST_REPORT_JSON_REFERENCE_PENDING",
            })
        results[relative] = validators

    run_ids = set(groups)
    run_ids.update(run_id for run_id in archive_ids if _BACKTEST_ID.fullmatch(run_id))
    scopes.update({run_id: "archive" for run_id in archive_ids if _BACKTEST_ID.fullmatch(run_id)})
    for run_id in sorted(run_ids):
        group = groups.get(run_id, {})
        archived = scopes.get(run_id, "archive") == "archive"
        base = f"backtest/_archive/{run_id}" if archived else f"backtest/{run_id}"
        run_pair = group.get("run")
        registry_pair = group.get("registry")
        run_record = parsed.get(run_pair[0]["relative_path"]) if run_pair else None
        registry_body = parsed.get(registry_pair[0]["relative_path"]) if registry_pair else None
        registry_record = (
            registry_body.get("runs", {}).get(run_id)
            if type(registry_body) is dict and type(registry_body.get("runs")) is dict
            else None
        )
        if run_record is None and registry_record is not None:
            run_record = registry_record
            valid, code = _valid_run_record(run_record, run_id, archived=archived)
            registry_path = registry_pair[0]["relative_path"]
            result_list = results.setdefault(registry_path, [])
            result_list.append({
                "validator_id": _RUN_SCHEMA_VALIDATOR,
                "result": "PASS" if valid else "FAIL",
                "detail_code": None if valid else code,
                "facts": {"backtest_id": run_id, "status": run_record.get("status") if type(run_record) is dict else None},
            })
        if run_record is not None and registry_record is not None:
            if registry_record != run_record:
                code = "PROFILE_BACKUP_BACKTEST_ARCHIVE_IDENTITY_MISMATCH"
                for pair in (run_pair, registry_pair):
                    if pair:
                        results.setdefault(pair[0]["relative_path"], []).append(_failure(
                            _RUN_REGISTRY_VALIDATOR, code,
                        ))
                issues.append(code)

        run_valid, _run_code = _valid_run_record(run_record, run_id, archived=archived)
        report_pair = group.get("report")
        report_path = report_pair[0]["relative_path"] if report_pair else f"{base}/reports/report-{run_id}.json"
        report = parsed.get(report_path)
        report_result = "UNVERIFIED"
        if report is not None and run_valid:
            owner_valid, owner_code = _owner_report_valid(report, run_id, run_record.get("status"))
            path = report_path
            current = results.setdefault(path, [])
            # Replace the pending local result with the owner’s real shape check.
            current[:] = [item for item in current if item.get("validator_id") != _REPORT_SCHEMA_VALIDATOR]
            owner_validation = {
                "validator_id": _REPORT_SCHEMA_VALIDATOR,
                "result": "UNVERIFIED" if owner_valid is None else "PASS" if owner_valid else "FAIL",
                "detail_code": owner_code if owner_valid is None or not owner_valid else None,
                "facts": {"backtest_id": run_id, "status": report.get("status") if type(report) is dict else None},
            }
            current.append(owner_validation)
            identity_matches = bool(owner_valid and _report_identity_matches(report, run_record))
            current.append({
                "validator_id": _REPORT_IDENTITY_VALIDATOR,
                "result": "PASS" if identity_matches else "FAIL" if owner_valid else "UNVERIFIED",
                "detail_code": None if identity_matches else "PROFILE_BACKUP_BACKTEST_ARCHIVE_IDENTITY_MISMATCH" if owner_valid else "PROFILE_BACKUP_BACKTEST_REPORT_RUN_REFERENCE_UNVERIFIED",
                "facts": {"backtest_id": run_id, "run_record_sha256": run_pair[0].get("artifact_sha256") if run_pair else None,
                          "report_sha256": report_pair[0].get("artifact_sha256") if report_pair else None},
            })
            report_result = (
                "UNVERIFIED" if owner_valid is None
                else "MATCH" if identity_matches
                else "MISMATCH"
            )
        elif report is not None:
            results.setdefault(report_path, []).append(_failure(
                _REPORT_IDENTITY_VALIDATOR,
                "PROFILE_BACKUP_BACKTEST_REPORT_RUN_REFERENCE_UNVERIFIED",
                "UNVERIFIED",
            ))
        if archived and (report_pair is None or report is None):
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_UNVERIFIED")
        if archived:
            references.append(_reference(
                run_pair[0]["relative_path"] if run_pair else registry_pair[0]["relative_path"] if registry_pair else base,
                report_path,
                "archived-run.identity+terminal-state=report.identity+schema",
                _ARCHIVE_CLOSURE_REFERENCE,
                report_result if run_valid else "UNVERIFIED",
                {"backtest_id": run_id,
                 "run_record_sha256": run_pair[0].get("artifact_sha256") if run_pair else None,
                 "report_sha256": report_pair[0].get("artifact_sha256") if report_pair else None},
            ))

        if archived and run_pair is None and registry_pair is None:
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_UNVERIFIED")
        if archived and run_pair and registry_pair:
            registry_match = registry_record == run_record
            references.append(_reference(
                registry_pair[0]["relative_path"], run_pair[0]["relative_path"],
                "RunRegistry.runs[id]=flat-run-record", _ARCHIVE_REGISTRY_REFERENCE,
                "MATCH" if registry_match else "MISMATCH",
                {"backtest_id": run_id,
                 "registry_sha256": registry_pair[0].get("artifact_sha256"),
                 "run_record_sha256": run_pair[0].get("artifact_sha256")},
            ))
        if archived and report_pair and run_pair:
            references.append(_reference(
                report_pair[0]["relative_path"], run_pair[0]["relative_path"],
                "report.identity+fields=run-record.identity+fields", _ARCHIVE_REPORT_REFERENCE,
                report_result,
                {"backtest_id": run_id,
                 "report_sha256": report_pair[0].get("artifact_sha256"),
                 "run_record_sha256": run_pair[0].get("artifact_sha256")},
            ))
        markdown_pair = group.get("markdown")
        if markdown_pair:
            markdown_path = markdown_pair[0]["relative_path"]
            markdown = parsed.get(markdown_path)
            markdown_result = "UNVERIFIED"
            if type(report) is dict and markdown is not None:
                try:
                    from aq_next.backtest_runner import render_markdown_report

                    matches = markdown == render_markdown_report(report)
                    markdown_result = "MATCH" if matches else "MISMATCH"
                    results[markdown_path] = [
                        item for item in results.get(markdown_path, [])
                        if item.get("validator_id") != _MARKDOWN_VALIDATOR
                    ]
                    results.setdefault(markdown_path, []).append({
                        "validator_id": _MARKDOWN_VALIDATOR,
                        "result": "PASS" if matches else "FAIL",
                        "detail_code": None if matches else "PROFILE_BACKUP_BACKTEST_MARKDOWN_IDENTITY_MISMATCH",
                        "facts": {"backtest_id": run_id,
                                  "report_sha256": report_pair[0].get("artifact_sha256") if report_pair else None,
                                  "markdown_sha256": markdown_pair[0].get("artifact_sha256")},
                    })
                except Exception:
                    markdown_result = "UNVERIFIED"
            references.append(_reference(
                markdown_path, report_path, "render_markdown_report(report_json)=archived_markdown",
                _ARCHIVE_MARKDOWN_REFERENCE, markdown_result,
                {"backtest_id": run_id,
                 "report_sha256": report_pair[0].get("artifact_sha256") if report_pair else None,
                 "markdown_sha256": markdown_pair[0].get("artifact_sha256")},
            ))
        if archived and "history" in group:
            history_pair = group["history"]
            history_item = history_pair[0]
            owner_results = history_item.get("validator_results", [])
            history_owner_pass = any(
                type(validation) is dict and validation.get("result") == "PASS"
                for validation in owner_results
            )
            history_result = "MATCH" if run_valid and history_owner_pass else "UNVERIFIED"
            references.append(_reference(
                history_item["relative_path"],
                run_pair[0]["relative_path"] if run_pair else f"backtest/_archive/{run_id}/backtest-run.json",
                "history-cache.profile-run-id=archive-directory-run-id",
                _ARCHIVE_HISTORY_REFERENCE, history_result,
                {"backtest_id": run_id,
                 "history_cache_sha256": history_item.get("artifact_sha256"),
                 "run_record_sha256": run_pair[0].get("artifact_sha256") if run_pair else None},
            ))

    for validation_list in results.values():
        for validation in validation_list:
            if validation.get("result") in {"FAIL", "UNVERIFIED"}:
                detail = validation.get("detail_code") or "PROFILE_BACKUP_BACKTEST_ARCHIVE_UNVERIFIED"
                issues.append(detail)
    for reference in references:
        if reference["result"] == "MISMATCH":
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_MISMATCH")
        elif reference["result"] == "UNVERIFIED":
            issues.append("PROFILE_BACKUP_BACKTEST_ARCHIVE_REFERENCE_UNVERIFIED")
    return {
        "validator_results": results,
        "references": sorted(references, key=lambda item: (
            item["source_object"], item["target_object"], item["relation"],
        )),
        "issues": sorted(set(issues)),
    }


validate_backtest_inventory = validate_archived_backtest_inventory


__all__ = [
    "ARCHIVE_OBJECT_FORMATS", "ARCHIVE_PAYLOAD_CLASSES", "ARCHIVE_VALIDATOR_IDS",
    "PROFILE_BACKUP_OBJECT_CLASSES", "PROFILE_BACKUP_EXCLUDED_CLASSES",
    "DISCLOSURE_COLD_VALIDATOR", "classify_disclosure_object",
    "is_disclosure_directory", "disclosure_object_byte_limit",
    "verify_disclosure_cold_copy",
    "classify_archived_object", "classify_backtest_object", "is_archived_directory",
    "is_archive_payload_row", "is_backtest_payload_row",
    "lazy_store_absence_issues",
    "validate_archived_backtest_inventory", "validate_backtest_inventory",
]
