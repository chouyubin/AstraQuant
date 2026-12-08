"""Bounded, source-bound capture of one profile under its existing lease cut.

The capture format deliberately cannot authorize restoration.  Whole-profile
write admission has not yet been qualified, so successful local checks still
produce an INCOMPLETE manifest until that code-level capability is accepted.
"""

from __future__ import annotations

from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import stat
import threading
import time
from typing import Any, Callable, Iterable, Mapping
from urllib.parse import quote
import uuid
import weakref

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence import profile_restore_attempt_history as _restore_attempt_history
from aq_next.persistence import profile_cold_validation as _profile_cold_validation
from aq_next.persistence import profile_auxiliary_backup as _profile_auxiliary_backup


MANIFEST_SCHEMA = "AQN-PROFILE-BACKUP-MANIFEST/1"
MANIFEST_SCHEMA_V2 = "AQN-PROFILE-BACKUP-MANIFEST/2"
MANIFEST_SCHEMA_V3 = "AQN-PROFILE-BACKUP-MANIFEST/3"
MANIFEST_SCHEMA_V4 = "AQN-PROFILE-BACKUP-MANIFEST/4"
MANIFEST_SCHEMA_V5 = "AQN-PROFILE-BACKUP-MANIFEST/5"
MANIFEST_SCHEMA_V6 = "AQN-PROFILE-BACKUP-MANIFEST/6"
MANIFEST_SCHEMA_V7 = "AQN-PROFILE-BACKUP-MANIFEST/7"
MANIFEST_SCHEMA_V8 = "AQN-PROFILE-BACKUP-MANIFEST/8"
PROFILE_BACKUP_CUT_EVIDENCE_SCHEMA = "AQN-PROFILE-BACKUP-CUT-EVIDENCE/1"
_V6_RESTORE_ATTEMPT_HISTORY_PATH = "restore_attempt_history/attempt-history.json"
_V6_RESTORE_ATTEMPT_HISTORY_CLASS = "RESTORE_ATTEMPT_HISTORY_SNAPSHOT"
_V6_RESTORE_ATTEMPT_HISTORY_FORMAT = "CANONICAL_JSON"
_V6_RESTORE_ATTEMPT_HISTORY_CAPTURE = "OWNER_SNAPSHOT_API"
_V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR = "ProfileRestoreAttemptHistory.verify_backup_snapshot/1"
_V6_RESTORE_ATTEMPT_HISTORY_REFERENCE = "restore-attempt-history-profile-prefix/1"
_V6_MAX_RESTORE_ATTEMPT_HISTORY_BYTES = 16 * 1024 * 1024
_V6_RESTORE_ATTEMPT_HISTORY_FACTS = (
    "owner_id", "profile_id", "through_seq", "through_digest", "event_count",
    "attempt_count", "terminal_count", "outcome_counts", "snapshot_sha256",
)
INVENTORY_CONTRACT = "AQN-PROFILE-INVENTORY/1"
SNAPSHOT_BARRIER = "AQN-PROFILE-SNAPSHOT-BARRIER/1"
_SQLITE_OWNER_DISPATCH_V2 = "ProfileBackup.sqlite_owner_dispatch/2"
_SQLITE_OWNER_DISPATCH_V3 = "ProfileBackup.sqlite_owner_dispatch/3"
_SQLITE_OWNER_DISPATCH_V4 = "ProfileBackup.sqlite_owner_dispatch/4"
_SQLITE_OWNER_DISPATCH_V8 = "ProfileBackup.sqlite_owner_dispatch/8"
_RISK_CLOSED_NAMESPACE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
_RISK_V8_NAMESPACE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
_SQLITE_QUICK_CHECK_V2 = "SQLite.quick_check/2"
_V2_OWNER_SQLITE_RELATIVES = frozenset({"paper-session.sqlite3", "paper-risk.sqlite3"})
_V5_IMPORT_VIEW_VALIDATOR = "ProfileBackup.import_view_snapshot_closure/1"
_V5_SNAPSHOT_REVISION_VALIDATOR = "SnapshotStore.revision_reference/2"
_V5_IMPORT_VIEW_REFERENCE_VALIDATOR = "import-view-snapshot-content-reference/1"
_V5_MAX_IMPORT_VIEW_ROWS = 4096
_V5_MAX_IMPORT_VIEW_ROW_BYTES = 512
_ENTRY_CLOSURE_QUALIFIED = False
_CHUNK_BYTES = 1024 * 1024
_MAX_PUBLIC_JSON_BYTES = 32 * 1024 * 1024
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_BACKTEST_ID = re.compile(r"^bt-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$")
_CONTENT_ID = re.compile(r"^[0-9a-f]{64}$")
_SECRET_NAMES = {"secrets.dpapi", "secrets.json", "data-sources.dpapi", "mcp-secrets.dpapi", "chat-model-services.dpapi"}
_SECRET_NAMES_CASEFOLD = frozenset(name.casefold() for name in _SECRET_NAMES)
_SIDECARS = ("-journal", "-wal", "-shm")
_SQLITE_RELATIVES = {
    "paper.sqlite3",
    "jobs.sqlite3",
    "paper-session.sqlite3",
    "paper-scheduler.sqlite3",
    "paper-risk.sqlite3",
    "model-budget.sqlite3",
    "research-team-records.sqlite3",
    "research-graph-records.sqlite3",
    "research-knowledge.sqlite3",
    "strategy-workspace.sqlite3",
    "import_views.sqlite3",
    "imports/.snapshot-store.sqlite3",
}
_PUBLIC_RELATIVES = {
    "paper-profile.json": "PAPER_PROFILE_MANIFEST",
    "paper-account-config.json": "PAPER_ACCOUNT_CONFIGURATION",
    "paper-account-config.legacy.json": "PAPER_ACCOUNT_CONFIGURATION_ARCHIVE",
    "paper-account-assembly.json": "PAPER_ACCOUNT_ASSEMBLY_RECEIPT",
    "settings.json": "PUBLIC_MODEL_SETTINGS",
    "mcp-servers.json": "PUBLIC_MCP_SETTINGS",
    "providers.json": "PUBLIC_PROVIDER_CATALOG",
    "trading-calendar.json": "TRADING_CALENDAR",
    "paper-scheduler.anchor": "SCHEDULER_ANCHOR",
    "backtest/backtest-runs.json": "BACKTEST_RUN_REGISTRY",
}
_TOP_OBJECT_CLASSES = {
    "paper.sqlite3": "SQLITE_LEDGER",
    "jobs.sqlite3": "SQLITE_JOBS",
    "paper-session.sqlite3": "SQLITE_SESSION",
    "paper-scheduler.sqlite3": "SQLITE_SCHEDULER",
    "paper-risk.sqlite3": "SQLITE_RISK_QUOTA_NAV",
    "model-budget.sqlite3": "SQLITE_MODEL_BUDGET",
    "research-team-records.sqlite3": "SQLITE_TEAM_RECORDS",
    "research-graph-records.sqlite3": "SQLITE_GRAPH_RECORDS",
    "research-knowledge.sqlite3": "SQLITE_KNOWLEDGE",
    "strategy-workspace.sqlite3": "SQLITE_STRATEGY_WORKSPACE",
    "import_views.sqlite3": "SQLITE_IMPORT_VIEWS",
    "imports/.snapshot-store.sqlite3": "SQLITE_SNAPSHOT_STORE",
}
_PROVIDER_FIELDS = {
    "provider_id", "display_name", "kind", "base_url", "auth_env", "enabled",
    "authority", "capabilities", "notes",
}
_PROFILE_ORDER = {
    "paper-profile.json": 0,
    "paper.sqlite3": 1,
    "paper-account-config.json": 2,
    "paper-account-config.legacy.json": 3,
    "paper-account-assembly.json": 4,
    "backtest/backtest-runs.json": 5,
    "paper-scheduler.anchor": 6,
}


class ProfileBackupError(RuntimeError):
    """Stable API error for invalid caller or bundle input."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class ProfileBackupReceipt:
    status: str
    bundle_path: str
    manifest_installed: bool
    manifest_sha256: str | None
    issues: tuple[str, ...]
    completed_objects: tuple[tuple[str, str], ...] = ()
    # Only V8 capture can populate this detached authority receipt. Earlier
    # capture APIs keep the historical shape and always leave it empty.
    cut_receipt: object | None = None


@dataclass(frozen=True, kw_only=True)
class ProfileBackupOwnerEvidence:
    owner_id: str
    schema_id: str
    schema_version: int
    owned_paths: tuple[str, ...]
    head_sha256: str
    disposition: str = "INITIALIZED"
    validation_result: str = "PASS"


@dataclass(frozen=True)
class ProfileBackupRootIdentity:
    profile_binding_sha256: str
    volume_id: str
    file_id: str


@dataclass(frozen=True, kw_only=True)
class ProfileBackupCutEvidence:
    schema_id: str = PROFILE_BACKUP_CUT_EVIDENCE_SCHEMA
    manifest_schema: str
    manifest_sha256: str
    inventory_sha256: str
    profile_id: str
    account_id: str
    profile_binding_sha256: str
    source_root_identity: ProfileBackupRootIdentity
    lease_cut_generation: int
    owners: tuple[ProfileBackupOwnerEvidence, ...]
    owner_evidence_sha256: str

    @property
    def status(self) -> str:
        return (
            "PASS"
            if _profile_backup_cut_evidence_has_verified_origin(self)
            else "UNVERIFIED"
        )

    @property
    def issues(self) -> tuple[str, ...]:
        return (
            () if self.status == "PASS"
            else ("PROFILE_BACKUP_CUT_EVIDENCE_UNVERIFIED",)
        )


@dataclass
class _ProfileBackupCutAdmission:
    capture: ProfileBackupReceipt
    profile_lease: ProfileLease
    cut_token: object
    bundle_dir: Path
    manifest_sha256: str
    evidence: ProfileBackupCutEvidence
    consumed: bool = False


_PROFILE_BACKUP_CUT_ADMISSION_LOCK = threading.RLock()
_PROFILE_BACKUP_CUT_ADMISSIONS: dict[int, _ProfileBackupCutAdmission] = {}
_PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATION_LOCK = threading.RLock()
_PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATIONS: dict[
    int, tuple[weakref.ReferenceType, str]
] = {}


def _register_profile_backup_cut_evidence_verification(
    evidence: ProfileBackupCutEvidence,
) -> None:
    identity = id(evidence)
    digest = _sha256_bytes(_canonical(asdict(evidence)))

    def forget(reference: weakref.ReferenceType, *, key: int = identity) -> None:
        with _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATION_LOCK:
            current = _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATIONS.get(key)
            if current is not None and current[0] is reference:
                _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATIONS.pop(key, None)

    reference = weakref.ref(evidence, forget)
    with _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATION_LOCK:
        _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATIONS[identity] = (reference, digest)


def _profile_backup_cut_evidence_has_verified_origin(
    evidence: ProfileBackupCutEvidence,
) -> bool:
    with _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATION_LOCK:
        verified = _PROFILE_BACKUP_CUT_EVIDENCE_VERIFICATIONS.get(id(evidence))
    if verified is None or verified[0]() is not evidence:
        return False
    try:
        current_digest = _sha256_bytes(_canonical(asdict(evidence)))
    except Exception:
        return False
    return current_digest == verified[1]

_PROFILE_BACKUP_V8_OWNER_IDS = frozenset({
    "PaperLedgerStore", "PaperCoordinator", "PaperSessionStore", "PaperScheduler",
    "RiskLockStore", "RiskPolicyStore", "RiskEventStream", "DailyNavSnapshotStore",
    "RoundQuotaLedger", "BudgetStore", "TeamRecordStore", "GraphResearchRecordStore",
    "KnowledgeStore", "StrategyWorkspaceStore", "ImportViewIndex", "SnapshotStore",
})
_PROFILE_BACKUP_V8_RISK_OWNER_IDS = frozenset({
    "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
    "DailyNavSnapshotStore", "RoundQuotaLedger",
})
_PROFILE_BACKUP_V8_OWNER_PATHS = {
    "PaperLedgerStore": "paper.sqlite3",
    "PaperCoordinator": "jobs.sqlite3",
    "PaperSessionStore": "paper-session.sqlite3",
    "PaperScheduler": "paper-scheduler.sqlite3",
    "RiskLockStore": "paper-risk.sqlite3",
    "RiskPolicyStore": "paper-risk.sqlite3",
    "RiskEventStream": "paper-risk.sqlite3",
    "DailyNavSnapshotStore": "paper-risk.sqlite3",
    "RoundQuotaLedger": "paper-risk.sqlite3",
    "BudgetStore": "model-budget.sqlite3",
    "TeamRecordStore": "research-team-records.sqlite3",
    "GraphResearchRecordStore": "research-graph-records.sqlite3",
    "KnowledgeStore": "research-knowledge.sqlite3",
    "StrategyWorkspaceStore": "strategy-workspace.sqlite3",
    "ImportViewIndex": "import_views.sqlite3",
    "SnapshotStore": "imports/.snapshot-store.sqlite3",
}
_PROFILE_BACKUP_V8_OWNER_CLASS_SPECS = (
    ("BudgetStore", "aq_next.providers.budgeted", "BudgetStore"),
    ("DailyNavSnapshotStore", "aq_next.execution.daily_nav_snapshot", "DailyNavSnapshotStore"),
    ("GraphResearchRecordStore", "aq_next.research.graph_records", "GraphResearchRecordStore"),
    ("ImportViewIndex", "aq_next.persistence.import_views", "ImportViewIndex"),
    ("KnowledgeStore", "aq_next.persistence.knowledge", "KnowledgeStore"),
    ("PaperCoordinator", "aq_next.execution.coordinator", "PaperCoordinator"),
    ("PaperLedgerStore", "aq_next.persistence.ledger", "PaperLedgerStore"),
    ("PaperScheduler", "aq_next.paper_scheduler", "PaperScheduler"),
    ("PaperSessionStore", "aq_next.paper_session", "PaperSessionStore"),
    ("RiskEventStream", "aq_next.execution.risk_event_stream", "RiskEventStream"),
    ("RiskLockStore", "aq_next.execution.risk_lock_store", "RiskLockStore"),
    ("RiskPolicyStore", "aq_next.execution.risk_policy_store", "RiskPolicyStore"),
    ("RoundQuotaLedger", "aq_next.execution.round_quota_ledger", "RoundQuotaLedger"),
    ("SnapshotStore", "aq_next.data.snapshots", "SnapshotStore"),
    ("StrategyWorkspaceStore", "aq_next.strategy_workspace", "StrategyWorkspaceStore"),
    ("TeamRecordStore", "aq_next.research.team_records", "TeamRecordStore"),
)
_PROFILE_BACKUP_V8_OWNER_ROW_FIELDS = frozenset({
    "owner_id", "schema_id", "schema_version", "owned_paths", "disposition",
    "head_sha256", "validation_result",
})
_BUDGET_V8_REFERENCE_FACTS_SCHEMA = "AQN-BUDGET-PROFILE-BACKUP-REFERENCE-FACTS/1"
_BUDGET_V8_OWNER_HEAD_FIELDS = frozenset({
    "owner_id", "schema_id", "schema_version", "account_id",
    "budget_schema_version", "policy_schema_id", "usage_policy",
    "store_profile_binding_sha256", "grants", "source_root_identity",
    "profile_lease_generation",
})


def _budget_v8_reference_facts_valid(
    value: Any,
    *,
    expected_account_id: str,
    source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
    expected_owner_row: Mapping[str, Any] | None = None,
    expected_store_binding_sha256: str | None = None,
) -> bool:
    """Check the original BudgetStore's full row/head reference contract."""
    try:
        from aq_next.providers import budgeted

        owner_schema = budgeted._PROFILE_BACKUP_V8_OWNER_SCHEMA
        owner_version = budgeted._PROFILE_BACKUP_V8_OWNER_VERSION
        budget_schema_version = budgeted._BUDGET_SCHEMA_VERSION
    except Exception:
        return False
    try:
        identity = _v8_validate_cold_identity(
            source_root_identity, profile_lease_generation,
        )
    except ProfileBackupError:
        return False
    if (
        type(expected_account_id) is not str or not expected_account_id
        or type(value) is not dict
        or set(value) != {"schema_id", "owner_row", "owner_head"}
        or value.get("schema_id") != _BUDGET_V8_REFERENCE_FACTS_SCHEMA
    ):
        return False
    owner_row = value.get("owner_row")
    owner_head = value.get("owner_head")
    if (
        type(owner_row) is not dict
        or set(owner_row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
        or owner_row.get("owner_id") != "BudgetStore"
        or owner_row.get("schema_id") != owner_schema
        or type(owner_row.get("schema_version")) is not int
        or owner_row.get("schema_version") != owner_version
        or owner_row.get("owned_paths") != [_PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]]
        or owner_row.get("disposition") != "INITIALIZED"
        or owner_row.get("validation_result") != "PASS"
        or type(owner_row.get("head_sha256")) is not str
        or _SHA256.fullmatch(owner_row.get("head_sha256", "")) is None
        or type(owner_head) is not dict
        or frozenset(owner_head) not in {
            _BUDGET_V8_OWNER_HEAD_FIELDS,
            _BUDGET_V8_OWNER_HEAD_FIELDS | {"owner_path_rebindings"},
        }
    ):
        return False
    if expected_owner_row is not None:
        if (
            type(expected_owner_row) is not dict
            or set(expected_owner_row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
            or _canonical(owner_row) != _canonical(expected_owner_row)
        ):
            return False
    binding = owner_head.get("store_profile_binding_sha256")
    grants = owner_head.get("grants")
    usage_policy = owner_head.get("usage_policy")
    if (
        owner_head.get("owner_id") != "BudgetStore"
        or owner_head.get("schema_id") != owner_schema
        or type(owner_head.get("schema_version")) is not int
        or owner_head.get("schema_version") != owner_version
        or owner_head.get("schema_id") != owner_row.get("schema_id")
        or owner_head.get("schema_version") != owner_row.get("schema_version")
        or owner_head.get("account_id") != expected_account_id
        or type(owner_head.get("budget_schema_version")) is not int
        or type(owner_head.get("budget_schema_version")) is bool
        or owner_head.get("budget_schema_version") < budget_schema_version
        or type(owner_head.get("policy_schema_id")) is not str
        or not owner_head.get("policy_schema_id")
        or type(usage_policy) is not dict
        or set(usage_policy) != {"model_policy", "data_policy"}
        or type(grants) is not list or not grants
        or any(
            type(grant) is not dict or grant.get("account_id") != expected_account_id
            for grant in grants
        )
        or type(binding) is not str or _SHA256.fullmatch(binding) is None
        or (
            expected_store_binding_sha256 is not None
            and binding != expected_store_binding_sha256
        )
        or type(owner_head.get("source_root_identity")) is not dict
        or owner_head.get("source_root_identity") != identity
        or type(owner_head.get("profile_lease_generation")) is not int
        or type(owner_head.get("profile_lease_generation")) is bool
        or owner_head.get("profile_lease_generation") != profile_lease_generation
        or (
            "owner_path_rebindings" in owner_head
            and type(owner_head.get("owner_path_rebindings")) is not list
        )
        or hashlib.sha256(_canonical(owner_head)).hexdigest()
        != owner_row.get("head_sha256")
    ):
        return False
    return True


def _v8_source_root_identity(profile_lease: ProfileLease) -> dict[str, str]:
    """Return the exact three-key identity used by the V8 cut contract."""
    try:
        from aq_next.paper_profile import profile_binding

        root = Path(profile_lease.profile_root)
        info = assert_owned_directory(root)
        if info is None:
            raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
        binding = profile_binding(root)
        identity = {
            "profile_binding_sha256": binding,
            "volume_id": str(int(info.st_dev)),
            "file_id": str(int(info.st_ino)),
        }
    except Exception as exc:
        if isinstance(exc, ProfileBackupError):
            raise
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID") from exc
    if set(identity) != {"profile_binding_sha256", "volume_id", "file_id"}:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
    if _SHA256.fullmatch(identity["profile_binding_sha256"]) is None:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
    return identity


def _v8_validate_cold_identity(
    source_root_identity: Mapping[str, str], profile_lease_generation: int,
) -> dict[str, str]:
    if (
        not isinstance(source_root_identity, Mapping)
        or set(source_root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
        or type(source_root_identity.get("profile_binding_sha256")) is not str
        or _SHA256.fullmatch(source_root_identity.get("profile_binding_sha256", "")) is None
        or any(
            type(source_root_identity.get(key)) is not str or not source_root_identity[key]
            for key in ("volume_id", "file_id")
        )
        or type(profile_lease_generation) is not int
        or type(profile_lease_generation) is bool
        or profile_lease_generation < 1
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
    return {
        "profile_binding_sha256": source_root_identity["profile_binding_sha256"],
        "volume_id": source_root_identity["volume_id"],
        "file_id": source_root_identity["file_id"],
    }


def _v8_absence_head_sha256(
    *, owner_id: str, schema_id: str, owned_path: str, expected_account_id: str,
    absence_kind: str, source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
) -> str:
    root_identity = _v8_validate_cold_identity(
        source_root_identity, profile_lease_generation,
    )
    if absence_kind not in {"FILE_ABSENT", "SHARED_NAMESPACE_ABSENT"}:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
    record = {
        "schema_id": schema_id,
        "owner_id": owner_id,
        "disposition": "NOT_INITIALIZED",
        "absence_kind": absence_kind,
        "owned_path": owned_path,
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": profile_lease_generation,
    }
    return _sha256_bytes(_canonical(record))


def _v8_sqlite_path_state(path: Path) -> tuple[os.stat_result | None, tuple[str, ...]]:
    """Guard the main file and all standard SQLite sidecars without opening for write."""
    main = assert_regular_owned_file(path, allow_missing=True)
    sidecars: list[str] = []
    for suffix in _SIDECARS:
        candidate = Path(str(path) + suffix)
        marker = assert_regular_owned_file(candidate, allow_missing=True)
        if marker is not None:
            sidecars.append(suffix)
    return main, tuple(sidecars)


def _v8_sqlite_semantic_head(
    db: sqlite3.Connection,
    *,
    owner_id: str,
    schema_id: str,
    schema_version: int,
    table_names: Iterable[str] | None = None,
    object_names: Iterable[str] | None = None,
    sequence_table_names: Iterable[str] = (),
) -> str:
    """Hash a stable owner-scoped schema and row view from a read-only SQLite snapshot."""
    selected_tables = None if table_names is None else set(table_names)
    selected_objects = None if object_names is None else set(object_names)
    schema_rows = db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name,tbl_name"
    ).fetchall()
    if selected_tables is None:
        owned_schema = [tuple(row) for row in schema_rows if not str(row[1]).startswith("sqlite_")]
        tables = sorted(
            row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        )
    else:
        owned_schema = [
            tuple(row) for row in schema_rows
            if row[2] in selected_tables or (selected_objects is not None and row[1] in selected_objects)
        ]
        tables = sorted(name for name in selected_tables if name != "sqlite_sequence")
    table_rows: dict[str, list[list[Any]]] = {}
    for table in tables:
        quoted = '"' + table.replace('"', '""') + '"'
        rows = db.execute(f"SELECT * FROM main.{quoted}").fetchall()
        normalized = [_v8_normalize_sqlite_value(row) for row in rows]
        table_rows[table] = sorted(normalized, key=_canonical)
    sequence_names = set(sequence_table_names)
    if sequence_names:
        has_sequence = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchone() is not None
        if has_sequence:
            seq_rows = db.execute(
                "SELECT name,seq FROM sqlite_sequence ORDER BY name"
            ).fetchall()
            table_rows["sqlite_sequence(owner-scope)"] = [
                [name, seq] for name, seq in seq_rows if name in sequence_names
            ]
    try:
        user_version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
    except (sqlite3.Error, TypeError, IndexError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_READ_FAILED") from exc
    payload = {
        "schema": "AQN-PROFILE-BACKUP-OWNER-SEMANTIC-HEAD/1",
        "owner_id": owner_id,
        "schema_id": schema_id,
        "schema_version": schema_version,
        "sqlite_user_version": user_version,
        "sqlite_application_id": application_id,
        "schema_objects": sorted(owned_schema, key=_canonical),
        "table_rows": table_rows,
    }
    return _sha256_bytes(_canonical(payload))


def _v8_sqlite_semantic_payload(
    db: sqlite3.Connection,
    *,
    owner_id: str,
    schema_id: str,
    schema_version: int,
    table_names: Iterable[str] | None = None,
    object_names: Iterable[str] | None = None,
    sequence_table_names: Iterable[str] = (),
) -> dict[str, Any]:
    """Return the complete owner-scoped projection used by the V8 row head.

    This deliberately mirrors ``_v8_sqlite_semantic_head`` so an original
    owner can persist the full comparison facts in its successor checkpoint,
    then prove that the full projection still hashes to the signed/captured
    V8 owner head.  It grants no proof capability and performs no writes.
    """
    selected_tables = None if table_names is None else set(table_names)
    selected_objects = None if object_names is None else set(object_names)
    schema_rows = db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name,tbl_name"
    ).fetchall()
    if selected_tables is None:
        owned_schema = [tuple(row) for row in schema_rows if not str(row[1]).startswith("sqlite_")]
        tables = sorted(
            row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )
        )
    else:
        owned_schema = [
            tuple(row) for row in schema_rows
            if row[2] in selected_tables or (selected_objects is not None and row[1] in selected_objects)
        ]
        tables = sorted(name for name in selected_tables if name != "sqlite_sequence")
    table_rows: dict[str, list[list[Any]]] = {}
    for table in tables:
        quoted = '"' + table.replace('"', '""') + '"'
        rows = db.execute(f"SELECT * FROM main.{quoted}").fetchall()
        normalized = [_v8_normalize_sqlite_value(row) for row in rows]
        table_rows[table] = sorted(normalized, key=_canonical)
    sequence_names = set(sequence_table_names)
    if sequence_names:
        has_sequence = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='sqlite_sequence'"
        ).fetchone() is not None
        if has_sequence:
            seq_rows = db.execute(
                "SELECT name,seq FROM sqlite_sequence ORDER BY name"
            ).fetchall()
            table_rows["sqlite_sequence(owner-scope)"] = [
                [name, seq] for name, seq in seq_rows if name in sequence_names
            ]
    try:
        user_version = db.execute("PRAGMA user_version").fetchone()[0]
        application_id = db.execute("PRAGMA application_id").fetchone()[0]
    except (sqlite3.Error, TypeError, IndexError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_READ_FAILED") from exc
    return {
        "schema": "AQN-PROFILE-BACKUP-OWNER-SEMANTIC-HEAD/1",
        "owner_id": owner_id,
        "schema_id": schema_id,
        "schema_version": schema_version,
        "sqlite_user_version": user_version,
        "sqlite_application_id": application_id,
        "schema_objects": sorted(owned_schema, key=_canonical),
        "table_rows": table_rows,
    }


def _v8_normalize_sqlite_value(value: Any) -> Any:
    if type(value) is bytes:
        return {"sqlite_blob_hex": value.hex()}
    if type(value) in {tuple, list}:
        return [_v8_normalize_sqlite_value(item) for item in value]
    if type(value) is float and not math.isfinite(value):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_READ_FAILED")
    if value is None or type(value) in {str, int, float}:
        return value
    raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_READ_FAILED")


def _v8_open_readonly_database(path: Path, *, immutable: bool) -> sqlite3.Connection:
    try:
        resolved = path.resolve(strict=True)
        mode = "mode=ro&immutable=1" if immutable else "mode=ro"
        db = sqlite3.connect(f"{resolved.as_uri()}?{mode}", uri=True, timeout=5, isolation_level=None)
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        return db
    except (OSError, sqlite3.Error, ValueError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_READ_FAILED") from exc


def _v8_make_absent_owner_row(
    *, owner_id: str, schema_id: str, schema_version: int, owned_path: str,
    expected_account_id: str, absence_kind: str, source_root_identity: Mapping[str, str],
    profile_lease_generation: int,
) -> dict[str, Any]:
    return {
        "owner_id": owner_id,
        "schema_id": schema_id,
        "schema_version": schema_version,
        "owned_paths": [] if absence_kind == "FILE_ABSENT" else [owned_path],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": _v8_absence_head_sha256(
            owner_id=owner_id, schema_id=schema_id, owned_path=owned_path,
            expected_account_id=expected_account_id, absence_kind=absence_kind,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        ),
        "validation_result": "PASS",
    }


def _capture_profile_backup_v8_owner_row(
    *, owner_id: str, schema_id: str, schema_version: int, owned_path: str,
    expected_account_id: str, profile_lease: ProfileLease, snapshot_cut: object,
    validator: Callable[[sqlite3.Connection, str], Mapping[str, Any]],
    table_names: Iterable[str] | None = None, object_names: Iterable[str] | None = None,
    sequence_table_names: Iterable[str] = (),
    shared_namespace_absent: Callable[[sqlite3.Connection], bool] | None = None,
) -> dict[str, Any]:
    if type(profile_lease) is not ProfileLease or type(expected_account_id) is not str or not expected_account_id:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_CONTEXT_INVALID")
    profile_lease.assert_snapshot_cut(snapshot_cut)
    identity = _v8_source_root_identity(profile_lease)
    generation = getattr(snapshot_cut, "generation", None)
    identity_path = Path(profile_lease.profile_root).resolve(strict=True) / Path(*PurePosixPath(owned_path).parts)
    try:
        bound_path = profile_lease.assert_store_path(identity_path)
        relative = bound_path.relative_to(Path(profile_lease.profile_root).resolve(strict=True)).as_posix()
    except (ProfileLeaseError, OSError, ValueError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID") from exc
    if relative != owned_path:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID")
    main, sidecars = _v8_sqlite_path_state(bound_path)
    if main is None:
        if sidecars:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        row = _v8_make_absent_owner_row(
            owner_id=owner_id, schema_id=schema_id, schema_version=schema_version,
            owned_path=owned_path, expected_account_id=expected_account_id,
            absence_kind="FILE_ABSENT", source_root_identity=identity,
            profile_lease_generation=generation,
        )
        profile_lease.assert_snapshot_cut(snapshot_cut)
        return row
    # Immutable reads avoid creating transient -wal/-shm files for a stable
    # checkpointed database. Existing sidecars need normal read-only WAL
    # handling so committed frames remain visible to the owner validator.
    db = _v8_open_readonly_database(bound_path, immutable=not sidecars)
    try:
        integrity = db.execute("PRAGMA quick_check").fetchall()
        if integrity != [("ok",)]:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_DATABASE_INTEGRITY_FAILED")
        if shared_namespace_absent is not None and shared_namespace_absent(db):
            row = _v8_make_absent_owner_row(
                owner_id=owner_id, schema_id=schema_id, schema_version=schema_version,
                owned_path=owned_path, expected_account_id=expected_account_id,
                absence_kind="SHARED_NAMESPACE_ABSENT", source_root_identity=identity,
                profile_lease_generation=generation,
            )
        else:
            validation = validator(db, expected_account_id)
            if (
                not isinstance(validation, Mapping)
                or validation.get("result") != "PASS"
                or type(validation.get("schema_id", schema_id)) is not str
                or type(validation.get("schema_version", schema_version)) is not int
                or type(validation.get("schema_version", schema_version)) is bool
                or validation.get("schema_version", schema_version) < 1
            ):
                raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_VALIDATION_UNVERIFIED")
            row_schema_id = validation.get("schema_id", schema_id)
            row_schema_version = validation.get("schema_version", schema_version)
            head = _v8_sqlite_semantic_head(
                db, owner_id=owner_id, schema_id=row_schema_id,
                schema_version=row_schema_version, table_names=table_names,
                object_names=object_names, sequence_table_names=sequence_table_names,
            )
            row = {
                "owner_id": owner_id,
                "schema_id": row_schema_id,
                "schema_version": row_schema_version,
                "owned_paths": [owned_path],
                "disposition": "INITIALIZED",
                "head_sha256": head,
                "validation_result": "PASS",
            }
    finally:
        db.close()
    profile_lease.assert_snapshot_cut(snapshot_cut)
    return row


def _recompute_profile_backup_v8_owner_row(
    *, owner_id: str, schema_id: str, schema_version: int, owned_path: str,
    cold_owned_path: str | Path, expected_account_id: str,
    source_root_identity: Mapping[str, str], profile_lease_generation: int,
    validator: Callable[[sqlite3.Connection, str], Mapping[str, Any]],
    table_names: Iterable[str] | None = None, object_names: Iterable[str] | None = None,
    sequence_table_names: Iterable[str] = (),
    shared_namespace_absent: Callable[[sqlite3.Connection], bool] | None = None,
) -> dict[str, Any]:
    identity = _v8_validate_cold_identity(source_root_identity, profile_lease_generation)
    if type(expected_account_id) is not str or not expected_account_id:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_CONTEXT_INVALID")
    path = Path(cold_owned_path).expanduser().absolute()
    try:
        assert_owned_directory(path.parent, allow_missing=True)
        relative = path.name if path.parent.name != "imports" else f"imports/{path.name}"
        # The staged bundle root is selected by the verifier; its full prefix is
        # intentionally not compared with the source profile's unavailable path.
        if relative != owned_path and not (owned_path.endswith("/" + path.name) and relative == owned_path):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID")
    except (OSError, PathGuardError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID") from exc
    main, sidecars = _v8_sqlite_path_state(path)
    if main is None:
        if sidecars:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        return _v8_make_absent_owner_row(
            owner_id=owner_id, schema_id=schema_id, schema_version=schema_version,
            owned_path=owned_path, expected_account_id=expected_account_id,
            absence_kind="FILE_ABSENT", source_root_identity=identity,
            profile_lease_generation=profile_lease_generation,
        )
    if sidecars:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
    db = _v8_open_readonly_database(path, immutable=True)
    try:
        integrity = db.execute("PRAGMA quick_check").fetchall()
        if integrity != [("ok",)]:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_DATABASE_INTEGRITY_FAILED")
        if shared_namespace_absent is not None and shared_namespace_absent(db):
            return _v8_make_absent_owner_row(
                owner_id=owner_id, schema_id=schema_id, schema_version=schema_version,
                owned_path=owned_path, expected_account_id=expected_account_id,
                absence_kind="SHARED_NAMESPACE_ABSENT", source_root_identity=identity,
                profile_lease_generation=profile_lease_generation,
            )
        validation = validator(db, expected_account_id)
        if (
            not isinstance(validation, Mapping)
            or validation.get("result") != "PASS"
            or type(validation.get("schema_id", schema_id)) is not str
            or type(validation.get("schema_version", schema_version)) is not int
            or type(validation.get("schema_version", schema_version)) is bool
            or validation.get("schema_version", schema_version) < 1
        ):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_VALIDATION_UNVERIFIED")
        row_schema_id = validation.get("schema_id", schema_id)
        row_schema_version = validation.get("schema_version", schema_version)
        row = {
            "owner_id": owner_id,
            "schema_id": row_schema_id,
            "schema_version": row_schema_version,
            "owned_paths": [owned_path],
            "disposition": "INITIALIZED",
            "head_sha256": _v8_sqlite_semantic_head(
                db, owner_id=owner_id, schema_id=row_schema_id,
                schema_version=row_schema_version, table_names=table_names,
                object_names=object_names, sequence_table_names=sequence_table_names,
            ),
            "validation_result": "PASS",
        }
        return row
    finally:
        db.close()


def _capture_profile_backup_v8_owner_rows(
    *, profile_lease: ProfileLease, snapshot_cut: object,
    expected_account_id: str, configuration: Mapping[str, Any] | None,
    budget_reference_facts_out: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Call only original owner producers available to Maintenance at this stage."""
    root = Path(profile_lease.profile_root).resolve(strict=True)
    rows: list[dict[str, Any]] = []
    issues: list[str] = []

    def collect(owner_id: str, store: object) -> None:
        try:
            row = store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=snapshot_cut,
                expected_account_id=expected_account_id,
            )
            if type(row) is not dict or set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS:
                raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            if row.get("owner_id") != owner_id or row.get("validation_result") != "PASS":
                raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            rows.append(row)
            if (
                owner_id == "BudgetStore"
                and row.get("disposition") == "INITIALIZED"
                and budget_reference_facts_out is not None
            ):
                try:
                    facts = store.capture_profile_backup_v8_reference_facts(
                        snapshot_cut=snapshot_cut,
                        expected_account_id=expected_account_id,
                    )
                    from aq_next.providers.budgeted import BudgetStore

                    identity = _v8_source_root_identity(profile_lease)
                    expected_binding = BudgetStore.profile_binding_hash_for_path(
                        root / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
                    )
                    if not _budget_v8_reference_facts_valid(
                        facts,
                        expected_account_id=expected_account_id,
                        source_root_identity=identity,
                        profile_lease_generation=snapshot_cut.generation,
                        expected_owner_row=row,
                        expected_store_binding_sha256=expected_binding,
                    ):
                        raise ProfileBackupError(
                            "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_INVALID"
                        )
                    budget_reference_facts_out["BudgetStore"] = facts
                except Exception:
                    issues.append(
                        "PROFILE_BACKUP_OWNER_REFERENCE_CAPTURE_UNAVAILABLE:BudgetStore"
                    )
        except Exception:
            issues.append(f"PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:{owner_id}")

    ledger = None
    try:
        from aq_next.persistence.ledger import PaperLedgerStore

        ledger = PaperLedgerStore(
            root / "paper.sqlite3", policies={}, calendars={}, profile_lease=profile_lease,
        )
        profile_lease.assert_snapshot_cut(snapshot_cut)
        row = ledger.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=snapshot_cut,
            expected_account_id=expected_account_id,
        )
        if (
            type(row) is not dict
            or set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
            or row.get("owner_id") != "PaperLedgerStore"
            or row.get("validation_result") != "PASS"
        ):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
        rows.append(row)
    except Exception:
        issues.append("PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:PaperLedgerStore")

    # BudgetStore's ordinary constructor initializes/migrates the ledger. Use
    # its owner-provided read-only opener so profile capture cannot create or
    # alter the model budget database.
    try:
        from aq_next.providers.budgeted import BudgetStore

        budget_store = BudgetStore.open_existing_read_only(
            root / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"],
            profile_lease=profile_lease,
            allow_missing=True,
        )
        collect("BudgetStore", budget_store)
    except Exception:
        if not any(issue.endswith(":BudgetStore") for issue in issues):
            issues.append("PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:BudgetStore")

    if (
        type(configuration) is not dict
        or configuration.get("account_id") != expected_account_id
        or type(configuration.get("digest")) is not str
        or _SHA256.fullmatch(configuration.get("digest", "")) is None
    ):
        issues.append("PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:PaperSessionStore")
    else:
        try:
            from aq_next.paper_session import PaperSessionStore

            collect("PaperSessionStore", PaperSessionStore(
                root,
                profile_lease=profile_lease,
                configuration_digest=configuration["digest"],
            ))
        except Exception:
            issues.append("PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:PaperSessionStore")

    owner_specs = (
        ("PaperCoordinator", "aq_next.execution.coordinator", "PaperCoordinator"),
        ("PaperScheduler", "aq_next.paper_scheduler", "PaperScheduler"),
        ("RiskLockStore", "aq_next.execution.risk_lock_store", "RiskLockStore"),
        ("RiskPolicyStore", "aq_next.execution.risk_policy_store", "RiskPolicyStore"),
        ("RiskEventStream", "aq_next.execution.risk_event_stream", "RiskEventStream"),
        ("DailyNavSnapshotStore", "aq_next.execution.daily_nav_snapshot", "DailyNavSnapshotStore"),
        ("RoundQuotaLedger", "aq_next.execution.round_quota_ledger", "RoundQuotaLedger"),
        ("TeamRecordStore", "aq_next.research.team_records", "TeamRecordStore"),
        ("GraphResearchRecordStore", "aq_next.research.graph_records", "GraphResearchRecordStore"),
        ("KnowledgeStore", "aq_next.persistence.knowledge", "KnowledgeStore"),
        ("StrategyWorkspaceStore", "aq_next.strategy_workspace", "StrategyWorkspaceStore"),
        ("ImportViewIndex", "aq_next.persistence.import_views", "ImportViewIndex"),
        ("SnapshotStore", "aq_next.data.snapshots", "SnapshotStore"),
    )
    for owner_id, module_name, class_name in owner_specs:
        try:
            module = __import__(module_name, fromlist=[class_name])
            owner_type = getattr(module, class_name)
            if owner_id == "PaperCoordinator":
                if ledger is None:
                    raise ProfileBackupError("PROFILE_BACKUP_LEDGER_OWNER_UNAVAILABLE")
                store = owner_type(ledger, root / "jobs.sqlite3", profile_lease=profile_lease)
            elif owner_id == "PaperScheduler":
                def unavailable_scheduler_runner(*_args, **_kwargs):
                    raise ProfileBackupError("PROFILE_BACKUP_SCHEDULER_RUNNER_NOT_FOR_OWNER_CUT")

                store = owner_type(
                    root, profile_lease=profile_lease, runner=unavailable_scheduler_runner,
                )
            elif owner_id == "RiskLockStore":
                store = owner_type(root / "paper-risk.sqlite3", profile_lease=profile_lease)
            elif owner_id in {"RiskPolicyStore", "DailyNavSnapshotStore"}:
                store = owner_type(root / "paper-risk.sqlite3", profile_lease=profile_lease)
            elif owner_id == "RiskEventStream":
                store = owner_type(root / "paper-risk.sqlite3", profile_lease=profile_lease)
            elif owner_id == "RoundQuotaLedger":
                store = owner_type(
                    root / "paper-risk.sqlite3", profile_lease=profile_lease,
                )
            elif owner_id == "SnapshotStore":
                store = owner_type(root / "imports", profile_lease=profile_lease)
            elif owner_id == "ImportViewIndex":
                store = owner_type(root / "import_views.sqlite3", profile_lease=profile_lease)
            else:
                store = owner_type(root, profile_lease=profile_lease)
            collect(owner_id, store)
        except Exception:
            if not any(issue.endswith(f":{owner_id}") for issue in issues):
                issues.append(f"PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:{owner_id}")

    rows.sort(key=lambda row: row.get("owner_id", ""))
    return rows, sorted(set(issues))


def _recompute_profile_backup_v8_owner_rows(
    *, bundle_root: Path, body: dict[str, Any], deadline: _Deadline,
    cold_context: dict[str, Any] | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Recompute only through available original owners over exact staged paths."""
    source = body.get("source")
    cut = body.get("cut")
    supplied = body.get("owner_cut_rows")
    if (
        type(source) is not dict or type(cut) is not dict
        or type(supplied) is not list
    ):
        return [], ["PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID"]
    try:
        identity = _v8_validate_cold_identity(
            source.get("root_identity"), cut.get("lease_cut_generation"),
        )
    except ProfileBackupError:
        return [], ["PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID"]
    account_id = source.get("account_id")
    if type(account_id) is not str or not account_id:
        return [], ["PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID"]

    owner_types: dict[str, type] = {}
    import_issues: list[str] = []
    try:
        from aq_next.persistence.ledger import PaperLedgerStore
        owner_types["PaperLedgerStore"] = PaperLedgerStore
    except Exception:
        import_issues.append("PROFILE_BACKUP_OWNER_CUT_COLD_RECOMPUTE_UNAVAILABLE:PaperLedgerStore")
    for owner_id, module_name, class_name in (
        ("BudgetStore", "aq_next.providers.budgeted", "BudgetStore"),
        ("PaperSessionStore", "aq_next.paper_session", "PaperSessionStore"),
        ("PaperCoordinator", "aq_next.execution.coordinator", "PaperCoordinator"),
        ("PaperScheduler", "aq_next.paper_scheduler", "PaperScheduler"),
        ("RiskLockStore", "aq_next.execution.risk_lock_store", "RiskLockStore"),
        ("RiskPolicyStore", "aq_next.execution.risk_policy_store", "RiskPolicyStore"),
        ("RiskEventStream", "aq_next.execution.risk_event_stream", "RiskEventStream"),
        ("DailyNavSnapshotStore", "aq_next.execution.daily_nav_snapshot", "DailyNavSnapshotStore"),
        ("RoundQuotaLedger", "aq_next.execution.round_quota_ledger", "RoundQuotaLedger"),
        ("TeamRecordStore", "aq_next.research.team_records", "TeamRecordStore"),
        ("GraphResearchRecordStore", "aq_next.research.graph_records", "GraphResearchRecordStore"),
        ("KnowledgeStore", "aq_next.persistence.knowledge", "KnowledgeStore"),
        ("StrategyWorkspaceStore", "aq_next.strategy_workspace", "StrategyWorkspaceStore"),
        ("ImportViewIndex", "aq_next.persistence.import_views", "ImportViewIndex"),
        ("SnapshotStore", "aq_next.data.snapshots", "SnapshotStore"),
    ):
        try:
            module = __import__(module_name, fromlist=[class_name])
            owner_types[owner_id] = getattr(module, class_name)
        except Exception:
            import_issues.append(
                f"PROFILE_BACKUP_OWNER_CUT_COLD_RECOMPUTE_UNAVAILABLE:{owner_id}"
            )

    rows: list[dict[str, Any]] = []
    issues = list(import_issues)
    seen: set[str] = set()
    for supplied_row in supplied:
        deadline.check()
        if (
            type(supplied_row) is not dict
            or set(supplied_row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
            or type(supplied_row.get("owner_id")) is not str
        ):
            issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            continue
        owner_id = supplied_row["owner_id"]
        if owner_id in seen:
            issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            continue
        seen.add(owner_id)
        owned_path = _PROFILE_BACKUP_V8_OWNER_PATHS.get(owner_id)
        owner_type = owner_types.get(owner_id)
        if owned_path is None or owner_type is None:
            issues.append(
                f"PROFILE_BACKUP_OWNER_CUT_COLD_RECOMPUTE_UNAVAILABLE:{owner_id}"
            )
            continue
        cold_path = bundle_root.joinpath(*PurePosixPath(owned_path).parts)
        try:
            recompute_kwargs = {
                "cold_owned_path": cold_path,
                "expected_account_id": account_id,
                "source_root_identity": identity,
                "profile_lease_generation": cut["lease_cut_generation"],
            }
            if owner_id == "StrategyWorkspaceStore":
                strategy_context = dict(cold_context or {})
                strategy_context.update({
                    "bundle_root": bundle_root,
                    "declared_objects": body.get("objects"),
                    "source_profile": source,
                })
                recompute_kwargs["reference_context"] = (
                    _strategy_workspace_archive_reference_context(strategy_context)
                )
            from aq_next.persistence.sqlite_schema import _encode_v8_risk_witness_for_archive

            archived_version = (
                cold_context.get("archived_risk_sqlite_version")
                if owner_id in _PROFILE_BACKUP_V8_RISK_OWNER_IDS and cold_context is not None else None
            )
            with _encode_v8_risk_witness_for_archive(archived_version):
                row = owner_type.recompute_profile_backup_v8_cut_owner_row(**recompute_kwargs)
            if (
                type(row) is not dict
                or set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
                or row.get("owner_id") != owner_id
                or row.get("validation_result") != "PASS"
            ):
                raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            rows.append(row)
        except Exception:
            issues.append(
                f"PROFILE_BACKUP_OWNER_CUT_COLD_RECOMPUTE_UNAVAILABLE:{owner_id}"
            )
        deadline.check()
    rows.sort(key=lambda row: row["owner_id"])
    return rows, sorted(set(issues))


def _strategy_workspace_archive_reference_context(
    context: dict[str, Any] | None,
) -> dict[str, Any]:
    """Build the same archive validation context for capture and cold owner replay."""
    context = context if type(context) is dict else {}
    profile = context.get("profile")
    source_profile = context.get("source_profile")
    if type(source_profile) is not dict and profile is not None:
        source_profile = {
            "profile_id": getattr(profile, "profile_id", None),
            "account_id": getattr(profile, "account_id", None),
            "profile_binding_sha256": getattr(profile, "profile_binding", None),
        }

    archive_profile_binding_hash = None
    profile_root = context.get("profile_root")
    if profile_root is not None:
        from aq_next.research.archives import ResearchArchives

        archive_profile_binding_hash = ResearchArchives.profile_binding_for_path(
            profile_root
        )
    else:
        declared = context.get("declared_objects")
        if type(declared) is list:
            matches = [
                item for item in declared
                if type(item) is dict
                and item.get("relative_path") == "strategy-workspace.sqlite3"
            ]
            if len(matches) == 1 and type(matches[0].get("validator_results")) is list:
                validations = [
                    item for item in matches[0]["validator_results"]
                    if type(item) is dict
                    and item.get("validator_id")
                    == "StrategyWorkspaceStore+ResearchArchives.readonly/3"
                ]
                if len(validations) == 1:
                    validation = validations[0]
                    facts = (
                        validation.get("facts")
                        if type(validation.get("facts")) is dict
                        else validation
                    )
                    candidate = facts.get("archive_profile_binding_sha256") if type(facts) is dict else None
                    if (
                        validation.get("result") == "PASS"
                        and type(facts) is dict
                        and facts.get("archive_profile_binding_result") == "PASS"
                        and type(candidate) is str
                        and _SHA256.fullmatch(candidate) is not None
                    ):
                        archive_profile_binding_hash = candidate

    configuration_digest = getattr(profile, "digest", None)
    if configuration_digest is None:
        configuration_digest = context.get("configuration_digest")
    if (
        type(configuration_digest) is not str
        or _SHA256.fullmatch(configuration_digest) is None
    ):
        configuration_digest = None

    return {
        "owner_root": context.get("bundle_root") or profile_root,
        "declared_objects": context.get("declared_objects"),
        "source_profile": source_profile,
        "profile": profile,
        "configuration_digest": configuration_digest,
        "archive_profile_binding_hash": archive_profile_binding_hash,
    }


def _profile_backup_v8_session_configuration_digest(
    owner_records: object,
) -> str | None:
    """Read the configuration digest only from a passing Session owner result."""
    if type(owner_records) is not list:
        return None
    session_records = [
        item for item in owner_records
        if type(item) is dict
        and item.get("relative_path") == "paper-session.sqlite3"
    ]
    if len(session_records) != 1:
        return None
    validations = session_records[0].get("validator_results")
    if type(validations) is not list:
        return None
    dispatch_results = [
        item for item in validations
        if type(item) is dict
        and item.get("validator_id") == _SQLITE_OWNER_DISPATCH_V2
    ]
    if len(dispatch_results) != 1 or dispatch_results[0].get("result") != "PASS":
        return None
    facts = dispatch_results[0].get("facts")
    owner_validation = facts.get("owner_validation") if type(facts) is dict else None
    if (
        type(owner_validation) is not dict
        or owner_validation.get("validator_id") != "PaperSessionStore.backup/2"
        or owner_validation.get("result") != "PASS"
        or not _owner_v2_gates_pass(owner_validation)
    ):
        return None
    owner_facts = owner_validation.get("facts")
    row_facts = owner_facts.get("row_facts") if type(owner_facts) is dict else None
    row_values = row_facts.get("facts") if type(row_facts) is dict else None
    candidate = row_values.get("configuration_digest") if type(row_values) is dict else None
    if (
        type(candidate) is not str
        or _SHA256.fullmatch(candidate) is None
        or row_facts.get("result") != "PASS"
        or row_values.get("row_chain_result") != "PASS"
    ):
        return None
    return candidate


def _read_authority_bound_v8_manifest(
    bundle_root: str | Path,
    *,
    expected_manifest_sha256: str,
    expected_profile_id: str,
    expected_account_id: str,
    expected_profile_binding_sha256: str,
    expected_source_root_identity: dict[str, str],
) -> dict[str, Any]:
    """Read the same V8 manifest and source identity authenticated for restore."""
    root = Path(bundle_root).expanduser().absolute()
    try:
        assert_owned_directory(root)
        raw, _ = _json_file(root / "manifest.json", _Deadline(30.0))
    except (OSError, PathGuardError, ProfileBackupError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID") from exc
    if (
        type(expected_manifest_sha256) is not str
        or _SHA256.fullmatch(expected_manifest_sha256) is None
        or _sha256_bytes(raw) != expected_manifest_sha256
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_MANIFEST_MISMATCH")
    body = _parse_json(raw)
    source = body.get("source") if type(body) is dict else None
    objects = body.get("objects") if type(body) is dict else None
    expected_source_fields = {
        "profile_id", "account_id", "profile_binding_sha256", "root_identity",
    }
    if (
        type(body) is not dict
        or body.get("schema") != MANIFEST_SCHEMA_V8
        or type(source) is not dict
        or set(source) != expected_source_fields
        or source.get("profile_id") != expected_profile_id
        or source.get("account_id") != expected_account_id
        or source.get("profile_binding_sha256") != expected_profile_binding_sha256
        or source.get("root_identity") != expected_source_root_identity
        or type(objects) is not list
        or type(expected_source_root_identity) is not dict
        or set(expected_source_root_identity) != {
            "profile_binding_sha256", "volume_id", "file_id",
        }
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID")

    return body


def _strategy_workspace_archive_reference_context_from_bundle(
    bundle_root: str | Path,
    *,
    expected_manifest_sha256: str,
    expected_profile_id: str,
    expected_account_id: str,
    expected_profile_binding_sha256: str,
    expected_source_root_identity: dict[str, str],
) -> dict[str, Any]:
    """Rebuild successor replay context from the authority-bound V8 manifest."""
    root = Path(bundle_root).expanduser().absolute()
    body = _read_authority_bound_v8_manifest(
        root,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_profile_id=expected_profile_id,
        expected_account_id=expected_account_id,
        expected_profile_binding_sha256=expected_profile_binding_sha256,
        expected_source_root_identity=expected_source_root_identity,
    )
    source = body["source"]
    objects = body["objects"]
    profile_objects = [
        item for item in objects
        if type(item) is dict and item.get("relative_path") == "paper-profile.json"
    ]
    if len(profile_objects) != 1:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID")
    profile_object = profile_objects[0]
    profile_size = profile_object.get("artifact_bytes")
    profile_sha256 = profile_object.get("artifact_sha256")
    if (
        type(profile_size) is not int
        or profile_size <= 0
        or type(profile_sha256) is not str
        or _SHA256.fullmatch(profile_sha256) is None
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID")
    try:
        profile_raw, _ = _json_file(root / "paper-profile.json", _Deadline(30.0))
        from aq_next.paper_profile import parse_paper_profile

        profile = parse_paper_profile(profile_raw)
    except Exception as exc:
        raise ProfileBackupError(
            "PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID"
        ) from exc
    if (
        len(profile_raw) != profile_size
        or _sha256_bytes(profile_raw) != profile_sha256
        or profile.profile_id != expected_profile_id
        or profile.account_id != expected_account_id
        or profile.profile_binding != expected_profile_binding_sha256
        or type(profile.digest) is not str
        or _SHA256.fullmatch(profile.digest) is None
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID")
    return _strategy_workspace_archive_reference_context({
        "bundle_root": root,
        "declared_objects": objects,
        "source_profile": source,
        "profile": profile,
        "configuration_digest": profile.digest,
    })


def _v8_missing_store_paths_proven(
    missing_paths: Iterable[str], owner_rows: list[dict[str, Any]],
) -> bool:
    """Require every registered owner of an absent file to prove FILE_ABSENT."""
    rows_by_owner: dict[str, dict[str, Any]] = {}
    for row in owner_rows:
        if (
            type(row) is not dict
            or set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
            or type(row.get("owner_id")) is not str
            or row["owner_id"] in rows_by_owner
        ):
            return False
        rows_by_owner[row["owner_id"]] = row
    for path in missing_paths:
        owners = {
            owner_id for owner_id, owner_path in _PROFILE_BACKUP_V8_OWNER_PATHS.items()
            if owner_path == path
        }
        if not owners:
            return False
        for owner_id in owners:
            row = rows_by_owner.get(owner_id)
            if (
                type(row) is not dict
                or row.get("disposition") != "NOT_INITIALIZED"
                or row.get("owned_paths") != []
                or row.get("validation_result") != "PASS"
            ):
                return False
    return True


def _cut_owner_rows_from_value(value: Any) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    if type(value) is dict:
        if set(value) == _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS:
            rows.append(value)
            return rows
        for child in value.values():
            rows.extend(_cut_owner_rows_from_value(child))
    elif type(value) is list:
        for child in value:
            rows.extend(_cut_owner_rows_from_value(child))
    return rows


def _v8_owner_evidence_from_records(
    records: list[dict[str, Any]],
    *,
    owner_rows: list[dict[str, Any]] | None = None,
) -> tuple[tuple[ProfileBackupOwnerEvidence, ...] | None, tuple[str, ...]]:
    """Read exact per-owner cut facts emitted by original owner verifiers.

    An object hash or aggregate validator PASS is not an owner head. V8 only
    accepts the closed owner row contract, with every original owner present.
    """
    issues: set[str] = set()
    rows: list[dict[str, Any]] = []
    available_paths = {
        item.get("relative_path") for item in records
        if type(item) is dict and type(item.get("relative_path")) is str
    }
    if owner_rows is not None:
        if type(owner_rows) is not list:
            issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
        else:
            rows.extend(owner_rows)
            owner_order = [
                row.get("owner_id") if type(row) is dict else None
                for row in owner_rows
            ]
            if owner_order != sorted(
                owner_order, key=lambda value: value if type(value) is str else "",
            ):
                issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
    else:
        for record in records:
            if type(record) is not dict or type(record.get("validator_results")) is not list:
                issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
                continue
            rows.extend(_cut_owner_rows_from_value(record["validator_results"]))
    normalized: list[ProfileBackupOwnerEvidence] = []
    seen: set[str] = set()
    for row in rows:
        if type(row) is not dict or set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS:
            issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            continue
        owner_id = row.get("owner_id")
        schema_id = row.get("schema_id")
        schema_version = row.get("schema_version")
        owned_paths = row.get("owned_paths")
        disposition = row.get("disposition")
        head_sha256 = row.get("head_sha256")
        validation_result = row.get("validation_result")
        if (
            type(owner_id) is not str or not owner_id
            or owner_id in seen
            or type(schema_id) is not str or not schema_id
            or type(schema_version) is not int or type(schema_version) is bool or schema_version < 1
            or type(owned_paths) is not list
            or any(
                type(path) is not str or not path
                or "\\" in path
                or PurePosixPath(path).is_absolute()
                or PurePosixPath(path).as_posix() != path
                or any(part in {"", ".", ".."} for part in PurePosixPath(path).parts)
                for path in owned_paths
            )
            or len(set(owned_paths)) != len(owned_paths)
            or type(disposition) is not str
            or disposition not in {"INITIALIZED", "NOT_INITIALIZED"}
            or type(head_sha256) is not str or _SHA256.fullmatch(head_sha256) is None
            or type(validation_result) is not str
        ):
            issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
            continue
        expected_path = _PROFILE_BACKUP_V8_OWNER_PATHS.get(owner_id)
        if disposition == "INITIALIZED":
            if (
                not owned_paths
                or any(type(path) is not str or path not in available_paths for path in owned_paths)
                or (expected_path is not None and expected_path not in owned_paths)
            ):
                issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
                continue
        else:
            shared_namespace_owners = {
                "RiskLockStore", "RiskEventStream",
                "DailyNavSnapshotStore", "RoundQuotaLedger",
            }
            file_absent = owned_paths == [] and expected_path not in available_paths
            shared_namespace_absent = (
                owner_id in shared_namespace_owners
                and owned_paths == ["paper-risk.sqlite3"]
                and "paper-risk.sqlite3" in available_paths
            )
            if not (file_absent or shared_namespace_absent):
                issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
                continue
        seen.add(owner_id)
        if validation_result != "PASS":
            issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE")
        normalized.append(ProfileBackupOwnerEvidence(
            owner_id=owner_id,
            schema_id=schema_id,
            schema_version=schema_version,
            owned_paths=tuple(sorted(owned_paths)),
            disposition=disposition,
            head_sha256=head_sha256,
            validation_result=validation_result,
        ))
    missing = _PROFILE_BACKUP_V8_OWNER_IDS - seen
    extra = seen - _PROFILE_BACKUP_V8_OWNER_IDS
    if missing or extra:
        issues.add("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE")
    if issues:
        return None, tuple(sorted(issues))
    normalized.sort(key=lambda item: item.owner_id)
    return tuple(normalized), ()


def _owner_evidence_sha256(owners: tuple[ProfileBackupOwnerEvidence, ...]) -> str:
    return hashlib.sha256(_canonical([
        {
            "owner_id": item.owner_id,
            "schema_id": item.schema_id,
            "schema_version": item.schema_version,
            "owned_paths": list(item.owned_paths),
            "disposition": item.disposition,
            "head_sha256": item.head_sha256,
            "validation_result": item.validation_result,
        }
        for item in owners
    ])).hexdigest()


def _inventory_sha256(records: list[dict[str, Any]]) -> str:
    inventory = []
    for item in records:
        if type(item) is not dict:
            continue
        inventory.append({
            "relative_path": item.get("relative_path"),
            "artifact_bytes": item.get("artifact_bytes"),
            "artifact_sha256": item.get("artifact_sha256"),
        })
    inventory.sort(key=lambda item: (item["relative_path"] or ""))
    return hashlib.sha256(_canonical(inventory)).hexdigest()


def _profile_backup_cut_evidence(
    body: dict[str, Any],
    *,
    manifest_sha256: str,
    owner_records: list[dict[str, Any]],
    owner_rows: list[dict[str, Any]] | None = None,
) -> tuple[ProfileBackupCutEvidence | None, tuple[str, ...]]:
    if body.get("schema") != MANIFEST_SCHEMA_V8:
        return None, ("PROFILE_BACKUP_CUT_SCHEMA_UNSUPPORTED",)
    source = body.get("source")
    cut = body.get("cut")
    if type(source) is not dict or type(cut) is not dict:
        return None, ("PROFILE_BACKUP_CUT_EVIDENCE_INVALID",)
    root_value = source.get("root_identity")
    profile_binding_sha256 = source.get("profile_binding_sha256")
    if (
        type(root_value) is not dict
        or set(root_value) != {"profile_binding_sha256", "volume_id", "file_id"}
        or type(profile_binding_sha256) is not str
        or _SHA256.fullmatch(profile_binding_sha256) is None
        or root_value.get("profile_binding_sha256") != profile_binding_sha256
        or type(root_value.get("volume_id")) is not str or not root_value["volume_id"]
        or type(root_value.get("file_id")) is not str or not root_value["file_id"]
        or type(source.get("profile_id")) is not str or not source["profile_id"]
        or type(source.get("account_id")) is not str or not source["account_id"]
        or type(cut.get("lease_cut_generation")) is not int
        or type(cut.get("lease_cut_generation")) is bool
        or cut["lease_cut_generation"] < 1
    ):
        return None, ("PROFILE_BACKUP_CUT_EVIDENCE_INVALID",)
    owners, owner_issues = _v8_owner_evidence_from_records(
        owner_records, owner_rows=owner_rows,
    )
    if owners is None:
        return None, owner_issues
    root_identity = ProfileBackupRootIdentity(
        profile_binding_sha256=profile_binding_sha256,
        volume_id=root_value["volume_id"],
        file_id=root_value["file_id"],
    )
    evidence = ProfileBackupCutEvidence(
        manifest_schema=MANIFEST_SCHEMA_V8,
        manifest_sha256=manifest_sha256,
        inventory_sha256=_inventory_sha256(body["objects"]),
        profile_id=source["profile_id"],
        account_id=source["account_id"],
        profile_binding_sha256=profile_binding_sha256,
        source_root_identity=root_identity,
        lease_cut_generation=cut["lease_cut_generation"],
        owners=owners,
        owner_evidence_sha256=_owner_evidence_sha256(owners),
    )
    return evidence, ()


@dataclass(frozen=True)
class ProfileBackupVerification:
    status: str
    authenticity: str
    restore_eligible: bool
    manifest_sha256: str | None
    issues: tuple[str, ...]
    cut_evidence: ProfileBackupCutEvidence | None = None


@dataclass(frozen=True)
class ProfileBackupOwnerSuccessorVerification:
    """Diagnostic all-owner successor result; never an Authority capability."""

    status: str
    source_manifest_sha256: str
    verified_owner_ids: tuple[str, ...]
    issues: tuple[str, ...]
    ledger_successor: object | None = None


_OWNER_SUCCESSOR_CHECKPOINT_ROW_SCHEMA = (
    "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1"
)
_OWNER_SUCCESSOR_CHECKPOINT_SCHEMA = "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT/1"
_OWNER_SUCCESSOR_POLICY = "AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1"
_OWNER_SUCCESSOR_TRANSITION = "INITIAL_STOPPED_ADOPTION"
_OWNER_PATH_REBINDING_FIELDS = frozenset({
    "schema_id", "owner_id", "field_path", "relative_path",
    "source_binding_sha256", "target_binding_sha256", "owner_operation_id",
    "owner_operation_schema_id", "source_proof_sha256",
    "target_lease_generation", "owner_seal",
})
_OWNER_SUCCESSOR_CHECKPOINT_ROW_FIELDS = frozenset({
    "schema_id", "policy_id", "owner_id", "source_disposition",
    "source_absence_kind", "target_disposition", "target_absence_kind",
    "source_semantic_payload", "target_semantic_payload",
    "source_semantic_sha256", "target_semantic_sha256", "comparison_kind",
    "source_owner_head_sha256", "target_owner_head_sha256", "path_rebindings",
})
_OWNER_SUCCESSOR_CHECKPOINT_FIELDS = frozenset({
    "schema_id", "policy_id", "transition_kind", "cut_id",
    "cut_receipt_sha256", "source_manifest_sha256", "source_profile_id",
    "source_account_id", "source_profile_binding", "source_root_identity",
    "source_lease_generation", "target_profile_id", "target_account_id",
    "target_profile_binding", "target_root_identity", "grant_id", "grant_sha256",
    "stopped_marker_sha256", "stopped_state", "owner_rows",
})


class _FrozenJSONMap(Mapping[str, object]):
    """Small immutable mapping used for persisted owner semantic projections."""

    __slots__ = ("_items",)

    def __init__(self, items: tuple[tuple[str, object], ...]):
        self._items = items

    def __getitem__(self, key: str) -> object:
        for stored_key, value in self._items:
            if stored_key == key:
                return value
        raise KeyError(key)

    def __iter__(self):
        return (key for key, _ in self._items)

    def __len__(self) -> int:
        return len(self._items)


def _owner_successor_invalid() -> ProfileBackupError:
    return ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_CHECKPOINT_INVALID")


def _owner_successor_text(value: object) -> bool:
    return type(value) is str and bool(value.strip())


def _owner_successor_digest(value: object) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _owner_successor_owner_id(value: object) -> bool:
    return type(value) is str and value in _PROFILE_BACKUP_V8_OWNER_IDS


def _freeze_owner_successor_json(value: object) -> object:
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            raise _owner_successor_invalid()
        return _FrozenJSONMap(tuple(
            (key, _freeze_owner_successor_json(item))
            for key, item in sorted(value.items())
        ))
    if type(value) is list:
        return tuple(_freeze_owner_successor_json(item) for item in value)
    if isinstance(value, _FrozenJSONMap):
        return value
    if type(value) is tuple:
        return tuple(_freeze_owner_successor_json(item) for item in value)
    if value is None or type(value) in {str, int, bool}:
        return value
    if type(value) is float and math.isfinite(value):
        return value
    raise _owner_successor_invalid()


def _thaw_owner_successor_json(value: object) -> object:
    if isinstance(value, _FrozenJSONMap):
        return {key: _thaw_owner_successor_json(item) for key, item in value.items()}
    if type(value) is tuple:
        return [_thaw_owner_successor_json(item) for item in value]
    return value


def _owner_successor_root_identity_valid(
    value: object, *, binding: str,
) -> bool:
    return (
        type(value) is ProfileBackupRootIdentity
        and value.profile_binding_sha256 == binding
        and _owner_successor_digest(value.profile_binding_sha256)
        and _owner_successor_text(value.volume_id)
        and _owner_successor_text(value.file_id)
    )


@dataclass(frozen=True, slots=True)
class OwnerPathRebinding:
    """Durable historical description of one original-owner binding operation."""

    schema_id: str
    owner_id: str
    field_path: str
    relative_path: str
    source_binding_sha256: str
    target_binding_sha256: str
    owner_operation_id: str
    owner_operation_schema_id: str
    source_proof_sha256: str
    target_lease_generation: int
    owner_seal: str

    def __post_init__(self) -> None:
        if (
            not _owner_successor_text(self.schema_id)
            or not _owner_successor_owner_id(self.owner_id)
            or not _owner_successor_text(self.field_path)
            or any(mark in self.field_path for mark in ("*", "?", "[", "]"))
            or self.relative_path != _PROFILE_BACKUP_V8_OWNER_PATHS.get(self.owner_id)
            or not _owner_successor_digest(self.source_binding_sha256)
            or not _owner_successor_digest(self.target_binding_sha256)
            or self.source_binding_sha256 == self.target_binding_sha256
            or not _owner_successor_text(self.owner_operation_id)
            or not _owner_successor_text(self.owner_operation_schema_id)
            or not _owner_successor_digest(self.source_proof_sha256)
            or type(self.target_lease_generation) is not int
            or self.target_lease_generation < 1
            or not _owner_successor_text(self.owner_seal)
        ):
            raise _owner_successor_invalid()


@dataclass(frozen=True, slots=True)
class ProfileBackupOwnerSuccessorCheckpointRow:
    """Stable source/target semantic comparison; this row is data, not proof."""

    schema_id: str
    policy_id: str
    owner_id: str
    source_disposition: str
    source_absence_kind: str | None
    target_disposition: str
    target_absence_kind: str | None
    source_semantic_payload: object
    target_semantic_payload: object
    source_semantic_sha256: str
    target_semantic_sha256: str
    comparison_kind: str
    source_owner_head_sha256: str
    target_owner_head_sha256: str
    path_rebindings: tuple[OwnerPathRebinding, ...]

    def __post_init__(self) -> None:
        if (
            self.schema_id != _OWNER_SUCCESSOR_CHECKPOINT_ROW_SCHEMA
            or self.policy_id != _OWNER_SUCCESSOR_POLICY
            or not _owner_successor_owner_id(self.owner_id)
            or not _owner_successor_disposition_valid(
                self.source_disposition, self.source_absence_kind,
            )
            or not _owner_successor_disposition_valid(
                self.target_disposition, self.target_absence_kind,
            )
            or not _owner_successor_digest(self.source_semantic_sha256)
            or not _owner_successor_digest(self.target_semantic_sha256)
            or not _owner_successor_text(self.comparison_kind)
            or not _owner_successor_digest(self.source_owner_head_sha256)
            or not _owner_successor_digest(self.target_owner_head_sha256)
            or type(self.path_rebindings) is not tuple
            or any(
                type(item) is not OwnerPathRebinding or item.owner_id != self.owner_id
                for item in self.path_rebindings
            )
        ):
            raise _owner_successor_invalid()
        source_payload = _freeze_owner_successor_json(self.source_semantic_payload)
        target_payload = _freeze_owner_successor_json(self.target_semantic_payload)
        if not isinstance(source_payload, _FrozenJSONMap) or not isinstance(
            target_payload, _FrozenJSONMap,
        ):
            raise _owner_successor_invalid()
        if (
            _sha256_bytes(_canonical(_thaw_owner_successor_json(source_payload)))
            != self.source_semantic_sha256
            or _sha256_bytes(_canonical(_thaw_owner_successor_json(target_payload)))
            != self.target_semantic_sha256
        ):
            raise _owner_successor_invalid()
        object.__setattr__(self, "source_semantic_payload", source_payload)
        object.__setattr__(self, "target_semantic_payload", target_payload)


def _owner_successor_disposition_valid(
    disposition: object, absence_kind: object,
) -> bool:
    if type(disposition) is not str:
        return False
    if disposition == "INITIALIZED":
        return absence_kind is None
    if disposition == "NOT_INITIALIZED":
        return type(absence_kind) is str and absence_kind in {
            "FILE_ABSENT", "SHARED_NAMESPACE_ABSENT",
        }
    return False


@dataclass(frozen=True, slots=True)
class ProfileBackupOwnerSuccessorCheckpoint:
    """Full durable semantic checkpoint signed by Authority as structural data."""

    schema_id: str
    policy_id: str
    transition_kind: str
    cut_id: str
    cut_receipt_sha256: str
    source_manifest_sha256: str
    source_profile_id: str
    source_account_id: str
    source_profile_binding: str
    source_root_identity: ProfileBackupRootIdentity
    source_lease_generation: int
    target_profile_id: str
    target_account_id: str
    target_profile_binding: str
    target_root_identity: ProfileBackupRootIdentity
    grant_id: str
    grant_sha256: str
    stopped_marker_sha256: str
    stopped_state: str
    owner_rows: tuple[ProfileBackupOwnerSuccessorCheckpointRow, ...]

    def __post_init__(self) -> None:
        if (
            self.schema_id != _OWNER_SUCCESSOR_CHECKPOINT_SCHEMA
            or self.policy_id != _OWNER_SUCCESSOR_POLICY
            or self.transition_kind != _OWNER_SUCCESSOR_TRANSITION
            or not _owner_successor_text(self.cut_id)
            or not _owner_successor_digest(self.cut_receipt_sha256)
            or not _owner_successor_digest(self.source_manifest_sha256)
            or not _owner_successor_text(self.source_profile_id)
            or not _owner_successor_text(self.source_account_id)
            or not _owner_successor_digest(self.source_profile_binding)
            or not _owner_successor_root_identity_valid(
                self.source_root_identity, binding=self.source_profile_binding,
            )
            or type(self.source_lease_generation) is not int
            or self.source_lease_generation < 1
            or self.target_profile_id != self.source_profile_id
            or self.target_account_id != self.source_account_id
            or not _owner_successor_digest(self.target_profile_binding)
            or not _owner_successor_root_identity_valid(
                self.target_root_identity, binding=self.target_profile_binding,
            )
            or not _owner_successor_text(self.grant_id)
            or not _owner_successor_digest(self.grant_sha256)
            or not _owner_successor_digest(self.stopped_marker_sha256)
            or self.stopped_state != "STOPPED"
            or type(self.owner_rows) is not tuple
            or len(self.owner_rows) != len(_PROFILE_BACKUP_V8_OWNER_IDS)
            or any(type(row) is not ProfileBackupOwnerSuccessorCheckpointRow for row in self.owner_rows)
        ):
            raise _owner_successor_invalid()
        owner_ids = tuple(row.owner_id for row in self.owner_rows)
        if owner_ids != tuple(sorted(_PROFILE_BACKUP_V8_OWNER_IDS)):
            raise _owner_successor_invalid()


@dataclass(frozen=True, slots=True, weakref_slot=True)
class ProfileBackupOwnerSuccessorRow:
    """Original-owner current proof; valid only for its held lease and cut token."""

    checkpoint_row: ProfileBackupOwnerSuccessorCheckpointRow
    stable_target_semantic_head: str
    current_target_proof_head: str
    target_profile_id: str
    target_account_id: str
    target_profile_binding: str
    target_root_identity: ProfileBackupRootIdentity
    source_cut_id: str
    source_cut_receipt_sha256: str
    source_manifest_sha256: str
    grant_id: str
    grant_sha256: str
    stopped_marker_sha256: str
    target_lease_generation: int
    owner_seal: object = field(repr=False, compare=False)
    _target_profile_lease: ProfileLease = field(repr=False, compare=False)
    _target_snapshot_cut: object = field(repr=False, compare=False)

    @property
    def owner_id(self) -> str:
        return self.checkpoint_row.owner_id

    def __post_init__(self) -> None:
        if (
            type(self.checkpoint_row) is not ProfileBackupOwnerSuccessorCheckpointRow
            or self.stable_target_semantic_head != self.checkpoint_row.target_owner_head_sha256
            or not _owner_successor_digest(self.stable_target_semantic_head)
            or not _owner_successor_digest(self.current_target_proof_head)
            or not _owner_successor_text(self.target_profile_id)
            or not _owner_successor_text(self.target_account_id)
            or not _owner_successor_digest(self.target_profile_binding)
            or not _owner_successor_root_identity_valid(
                self.target_root_identity, binding=self.target_profile_binding,
            )
            or not _owner_successor_text(self.source_cut_id)
            or not _owner_successor_digest(self.source_cut_receipt_sha256)
            or not _owner_successor_digest(self.source_manifest_sha256)
            or not _owner_successor_text(self.grant_id)
            or not _owner_successor_digest(self.grant_sha256)
            or not _owner_successor_digest(self.stopped_marker_sha256)
            or type(self.target_lease_generation) is not int
            or self.target_lease_generation < 1
            or self.owner_seal is None
            or type(self._target_profile_lease) is not ProfileLease
            or self._target_snapshot_cut is None
        ):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_PROOF_INVALID")
        self._target_profile_lease.assert_snapshot_cut(self._target_snapshot_cut)
        if getattr(self._target_snapshot_cut, "generation", None) != self.target_lease_generation:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_PROOF_INVALID")


_OWNER_SUCCESSOR_EVIDENCE_ISSUER = object()
_OWNER_SUCCESSOR_EVIDENCE_LOCK = threading.RLock()
_OWNER_SUCCESSOR_EVIDENCE_ISSUED: dict[int, tuple[weakref.ReferenceType, tuple[object, ...]]] = {}


@dataclass(frozen=True, slots=True, init=False, weakref_slot=True)
class ProfileBackupOwnerSuccessorEvidence:
    """Composite current proof for one Authority fence and one target snapshot cut."""

    checkpoint: ProfileBackupOwnerSuccessorCheckpoint
    owner_rows: tuple[ProfileBackupOwnerSuccessorRow, ...]
    target_profile_id: str
    target_account_id: str
    target_profile_binding: str
    target_root_identity: ProfileBackupRootIdentity
    source_cut_id: str
    source_cut_receipt_sha256: str
    source_manifest_sha256: str
    grant_id: str
    grant_sha256: str
    stopped_marker_sha256: str
    target_lease_generation: int
    _profile_cut_authority: object = field(repr=False, compare=False)
    _authority_fence: object = field(repr=False, compare=False)
    _authority_verified_cut_evidence: object = field(repr=False, compare=False)
    _restore_target_grant: object = field(repr=False, compare=False)
    _bundle_dir: Path = field(repr=False, compare=False)
    _target_profile_lease: ProfileLease = field(repr=False, compare=False)
    _target_snapshot_cut: object = field(repr=False, compare=False)
    _composite_seal: object = field(repr=False, compare=False)

    def __init__(
        self,
        *,
        checkpoint: ProfileBackupOwnerSuccessorCheckpoint,
        owner_rows: tuple[ProfileBackupOwnerSuccessorRow, ...],
        target_profile_id: str,
        target_account_id: str,
        target_profile_binding: str,
        target_root_identity: ProfileBackupRootIdentity,
        source_cut_id: str,
        source_cut_receipt_sha256: str,
        source_manifest_sha256: str,
        grant_id: str,
        grant_sha256: str,
        stopped_marker_sha256: str,
        target_lease_generation: int,
        profile_cut_authority: object,
        authority_fence: object,
        authority_verified_cut_evidence: object,
        restore_target_grant: object,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object,
        _issuer_key: object | None = None,
    ) -> None:
        if _issuer_key is not _OWNER_SUCCESSOR_EVIDENCE_ISSUER:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_UNVERIFIED")
        values = {
            "checkpoint": checkpoint,
            "owner_rows": owner_rows,
            "target_profile_id": target_profile_id,
            "target_account_id": target_account_id,
            "target_profile_binding": target_profile_binding,
            "target_root_identity": target_root_identity,
            "source_cut_id": source_cut_id,
            "source_cut_receipt_sha256": source_cut_receipt_sha256,
            "source_manifest_sha256": source_manifest_sha256,
            "grant_id": grant_id,
            "grant_sha256": grant_sha256,
            "stopped_marker_sha256": stopped_marker_sha256,
            "target_lease_generation": target_lease_generation,
            "_profile_cut_authority": profile_cut_authority,
            "_authority_fence": authority_fence,
            "_authority_verified_cut_evidence": authority_verified_cut_evidence,
            "_restore_target_grant": restore_target_grant,
            "_bundle_dir": Path(bundle_dir).expanduser().absolute(),
            "_target_profile_lease": target_profile_lease,
            "_target_snapshot_cut": target_snapshot_cut,
            "_composite_seal": _OWNER_SUCCESSOR_EVIDENCE_ISSUER,
        }
        for name, value in values.items():
            object.__setattr__(self, name, value)
        _validate_profile_backup_owner_successor_evidence(self)
        _register_profile_backup_owner_successor_evidence(self)


def _profile_backup_owner_successor_checkpoint_payload(
    checkpoint: ProfileBackupOwnerSuccessorCheckpoint,
) -> dict[str, object]:
    """Serialize the exact stable checkpoint schema; this is not a proof API."""
    if type(checkpoint) is not ProfileBackupOwnerSuccessorCheckpoint:
        raise _owner_successor_invalid()
    return {
        "schema_id": checkpoint.schema_id,
        "policy_id": checkpoint.policy_id,
        "transition_kind": checkpoint.transition_kind,
        "cut_id": checkpoint.cut_id,
        "cut_receipt_sha256": checkpoint.cut_receipt_sha256,
        "source_manifest_sha256": checkpoint.source_manifest_sha256,
        "source_profile_id": checkpoint.source_profile_id,
        "source_account_id": checkpoint.source_account_id,
        "source_profile_binding": checkpoint.source_profile_binding,
        "source_root_identity": _profile_backup_root_identity_payload(
            checkpoint.source_root_identity,
        ),
        "source_lease_generation": checkpoint.source_lease_generation,
        "target_profile_id": checkpoint.target_profile_id,
        "target_account_id": checkpoint.target_account_id,
        "target_profile_binding": checkpoint.target_profile_binding,
        "target_root_identity": _profile_backup_root_identity_payload(
            checkpoint.target_root_identity,
        ),
        "grant_id": checkpoint.grant_id,
        "grant_sha256": checkpoint.grant_sha256,
        "stopped_marker_sha256": checkpoint.stopped_marker_sha256,
        "stopped_state": checkpoint.stopped_state,
        "owner_rows": [
            _profile_backup_owner_successor_checkpoint_row_payload(row)
            for row in checkpoint.owner_rows
        ],
    }


def _profile_backup_root_identity_payload(
    value: ProfileBackupRootIdentity,
) -> dict[str, str]:
    if type(value) is not ProfileBackupRootIdentity:
        raise _owner_successor_invalid()
    return {
        "profile_binding_sha256": value.profile_binding_sha256,
        "volume_id": value.volume_id,
        "file_id": value.file_id,
    }


def _profile_backup_owner_successor_checkpoint_row_payload(
    row: ProfileBackupOwnerSuccessorCheckpointRow,
) -> dict[str, object]:
    if type(row) is not ProfileBackupOwnerSuccessorCheckpointRow:
        raise _owner_successor_invalid()
    return {
        "schema_id": row.schema_id,
        "policy_id": row.policy_id,
        "owner_id": row.owner_id,
        "source_disposition": row.source_disposition,
        "source_absence_kind": row.source_absence_kind,
        "target_disposition": row.target_disposition,
        "target_absence_kind": row.target_absence_kind,
        "source_semantic_payload": _thaw_owner_successor_json(
            row.source_semantic_payload,
        ),
        "target_semantic_payload": _thaw_owner_successor_json(
            row.target_semantic_payload,
        ),
        "source_semantic_sha256": row.source_semantic_sha256,
        "target_semantic_sha256": row.target_semantic_sha256,
        "comparison_kind": row.comparison_kind,
        "source_owner_head_sha256": row.source_owner_head_sha256,
        "target_owner_head_sha256": row.target_owner_head_sha256,
        "path_rebindings": [
            _owner_path_rebinding_payload(item) for item in row.path_rebindings
        ],
    }


def _owner_path_rebinding_payload(value: OwnerPathRebinding) -> dict[str, object]:
    if type(value) is not OwnerPathRebinding:
        raise _owner_successor_invalid()
    return {
        "schema_id": value.schema_id,
        "owner_id": value.owner_id,
        "field_path": value.field_path,
        "relative_path": value.relative_path,
        "source_binding_sha256": value.source_binding_sha256,
        "target_binding_sha256": value.target_binding_sha256,
        "owner_operation_id": value.owner_operation_id,
        "owner_operation_schema_id": value.owner_operation_schema_id,
        "source_proof_sha256": value.source_proof_sha256,
        "target_lease_generation": value.target_lease_generation,
        "owner_seal": value.owner_seal,
    }


def _profile_backup_owner_successor_checkpoint_from_payload(
    value: object,
) -> ProfileBackupOwnerSuccessorCheckpoint:
    """Decode a signed checkpoint as untrusted structure, never as owner proof."""
    if type(value) is not dict or set(value) != _OWNER_SUCCESSOR_CHECKPOINT_FIELDS:
        raise _owner_successor_invalid()
    try:
        source_root = _profile_backup_root_identity_from_payload(value["source_root_identity"])
        target_root = _profile_backup_root_identity_from_payload(value["target_root_identity"])
        raw_rows = value["owner_rows"]
        if type(raw_rows) is not list:
            raise _owner_successor_invalid()
        rows = tuple(_profile_backup_owner_successor_checkpoint_row_from_payload(row) for row in raw_rows)
        return ProfileBackupOwnerSuccessorCheckpoint(
            schema_id=value["schema_id"],
            policy_id=value["policy_id"],
            transition_kind=value["transition_kind"],
            cut_id=value["cut_id"],
            cut_receipt_sha256=value["cut_receipt_sha256"],
            source_manifest_sha256=value["source_manifest_sha256"],
            source_profile_id=value["source_profile_id"],
            source_account_id=value["source_account_id"],
            source_profile_binding=value["source_profile_binding"],
            source_root_identity=source_root,
            source_lease_generation=value["source_lease_generation"],
            target_profile_id=value["target_profile_id"],
            target_account_id=value["target_account_id"],
            target_profile_binding=value["target_profile_binding"],
            target_root_identity=target_root,
            grant_id=value["grant_id"],
            grant_sha256=value["grant_sha256"],
            stopped_marker_sha256=value["stopped_marker_sha256"],
            stopped_state=value["stopped_state"],
            owner_rows=rows,
        )
    except ProfileBackupError:
        raise
    except (KeyError, TypeError, ValueError) as exc:
        raise _owner_successor_invalid() from exc


def _profile_backup_root_identity_from_payload(value: object) -> ProfileBackupRootIdentity:
    if type(value) is not dict or set(value) != {
        "profile_binding_sha256", "volume_id", "file_id",
    }:
        raise _owner_successor_invalid()
    return ProfileBackupRootIdentity(
        profile_binding_sha256=value["profile_binding_sha256"],
        volume_id=value["volume_id"],
        file_id=value["file_id"],
    )


def _profile_backup_owner_successor_checkpoint_row_from_payload(
    value: object,
) -> ProfileBackupOwnerSuccessorCheckpointRow:
    if type(value) is not dict or set(value) != _OWNER_SUCCESSOR_CHECKPOINT_ROW_FIELDS:
        raise _owner_successor_invalid()
    raw_rebindings = value["path_rebindings"]
    if type(raw_rebindings) is not list:
        raise _owner_successor_invalid()
    rebindings = tuple(_owner_path_rebinding_from_payload(item) for item in raw_rebindings)
    return ProfileBackupOwnerSuccessorCheckpointRow(
        schema_id=value["schema_id"],
        policy_id=value["policy_id"],
        owner_id=value["owner_id"],
        source_disposition=value["source_disposition"],
        source_absence_kind=value["source_absence_kind"],
        target_disposition=value["target_disposition"],
        target_absence_kind=value["target_absence_kind"],
        source_semantic_payload=value["source_semantic_payload"],
        target_semantic_payload=value["target_semantic_payload"],
        source_semantic_sha256=value["source_semantic_sha256"],
        target_semantic_sha256=value["target_semantic_sha256"],
        comparison_kind=value["comparison_kind"],
        source_owner_head_sha256=value["source_owner_head_sha256"],
        target_owner_head_sha256=value["target_owner_head_sha256"],
        path_rebindings=rebindings,
    )


def _owner_path_rebinding_from_payload(value: object) -> OwnerPathRebinding:
    if type(value) is not dict or set(value) != _OWNER_PATH_REBINDING_FIELDS:
        raise _owner_successor_invalid()
    return OwnerPathRebinding(
        schema_id=value["schema_id"],
        owner_id=value["owner_id"],
        field_path=value["field_path"],
        relative_path=value["relative_path"],
        source_binding_sha256=value["source_binding_sha256"],
        target_binding_sha256=value["target_binding_sha256"],
        owner_operation_id=value["owner_operation_id"],
        owner_operation_schema_id=value["owner_operation_schema_id"],
        source_proof_sha256=value["source_proof_sha256"],
        target_lease_generation=value["target_lease_generation"],
        owner_seal=value["owner_seal"],
    )


def _owner_successor_current_evidence_identity(
    value: ProfileBackupOwnerSuccessorEvidence,
) -> tuple[object, ...]:
    checkpoint_payload = _profile_backup_owner_successor_checkpoint_payload(
        value.checkpoint,
    )
    return (
        _sha256_bytes(_canonical(checkpoint_payload)),
        tuple((
            id(row),
            _profile_backup_owner_successor_checkpoint_row_payload(row.checkpoint_row),
            row.stable_target_semantic_head,
            row.current_target_proof_head,
            row.target_profile_id,
            row.target_account_id,
            row.target_profile_binding,
            _canonical(_profile_backup_root_identity_payload(row.target_root_identity)),
            row.source_cut_id,
            row.source_cut_receipt_sha256,
            row.source_manifest_sha256,
            row.grant_id,
            row.grant_sha256,
            row.stopped_marker_sha256,
            row.target_lease_generation,
            id(row.owner_seal),
            id(row._target_profile_lease),
            id(row._target_snapshot_cut),
        ) for row in value.owner_rows),
        value.target_profile_id,
        value.target_account_id,
        value.target_profile_binding,
        _canonical(_profile_backup_root_identity_payload(value.target_root_identity)),
        value.source_cut_id,
        value.source_cut_receipt_sha256,
        value.source_manifest_sha256,
        value.grant_id,
        value.grant_sha256,
        value.stopped_marker_sha256,
        value.target_lease_generation,
        id(value._profile_cut_authority),
        id(value._authority_fence),
        id(value._authority_verified_cut_evidence),
        id(value._restore_target_grant),
        str(value._bundle_dir),
        id(value._target_profile_lease),
        id(value._target_snapshot_cut),
    )


def _validate_profile_backup_owner_successor_evidence(
    value: ProfileBackupOwnerSuccessorEvidence,
) -> None:
    checkpoint = value.checkpoint
    lease = value._target_profile_lease
    cut = value._target_snapshot_cut
    if (
        type(checkpoint) is not ProfileBackupOwnerSuccessorCheckpoint
        or type(value.owner_rows) is not tuple
        or len(value.owner_rows) != len(_PROFILE_BACKUP_V8_OWNER_IDS)
        or any(type(row) is not ProfileBackupOwnerSuccessorRow for row in value.owner_rows)
        or tuple(row.owner_id for row in value.owner_rows)
        != tuple(sorted(_PROFILE_BACKUP_V8_OWNER_IDS))
        or type(lease) is not ProfileLease
        or cut is None
        or type(value.target_root_identity) is not ProfileBackupRootIdentity
        or value.target_profile_id != checkpoint.target_profile_id
        or value.target_account_id != checkpoint.target_account_id
        or value.target_profile_binding != checkpoint.target_profile_binding
        or value.target_root_identity != checkpoint.target_root_identity
        or value.source_cut_id != checkpoint.cut_id
        or value.source_manifest_sha256 != checkpoint.source_manifest_sha256
        or value.grant_id != checkpoint.grant_id
        or value.grant_sha256 != checkpoint.grant_sha256
        or value.stopped_marker_sha256 != checkpoint.stopped_marker_sha256
        or type(value.target_lease_generation) is not int
        or value.target_lease_generation < 1
        or getattr(cut, "generation", None) != value.target_lease_generation
        or not _owner_successor_digest(value.source_cut_receipt_sha256)
        or value.source_cut_receipt_sha256 != checkpoint.cut_receipt_sha256
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_INVALID")
    try:
        lease.assert_snapshot_cut(cut)
    except Exception as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_INVALID") from exc
    checkpoint_rows = {row.owner_id: row for row in checkpoint.owner_rows}
    for proof in value.owner_rows:
        if (
            type(proof) is not ProfileBackupOwnerSuccessorRow
            or proof.checkpoint_row != checkpoint_rows.get(proof.checkpoint_row.owner_id)
            or proof.target_profile_id != value.target_profile_id
            or proof.target_account_id != value.target_account_id
            or proof.target_profile_binding != value.target_profile_binding
            or proof.target_root_identity != value.target_root_identity
            or proof.source_cut_id != value.source_cut_id
            or proof.source_cut_receipt_sha256 != value.source_cut_receipt_sha256
            or proof.source_manifest_sha256 != value.source_manifest_sha256
            or proof.grant_id != value.grant_id
            or proof.grant_sha256 != value.grant_sha256
            or proof.stopped_marker_sha256 != value.stopped_marker_sha256
            or proof.target_lease_generation != value.target_lease_generation
            or proof._target_profile_lease is not lease
            or proof._target_snapshot_cut is not cut
        ):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_INVALID")


def _register_profile_backup_owner_successor_evidence(
    value: ProfileBackupOwnerSuccessorEvidence,
) -> None:
    identity = id(value)
    facts = _owner_successor_current_evidence_identity(value)

    def forget(reference: weakref.ReferenceType, *, key: int = identity) -> None:
        with _OWNER_SUCCESSOR_EVIDENCE_LOCK:
            current = _OWNER_SUCCESSOR_EVIDENCE_ISSUED.get(key)
            if current is not None and current[0] is reference:
                _OWNER_SUCCESSOR_EVIDENCE_ISSUED.pop(key, None)

    reference = weakref.ref(value, forget)
    with _OWNER_SUCCESSOR_EVIDENCE_LOCK:
        _OWNER_SUCCESSOR_EVIDENCE_ISSUED[identity] = (reference, facts)


def _issue_profile_backup_owner_successor_evidence(
    *,
    checkpoint: ProfileBackupOwnerSuccessorCheckpoint,
    owner_rows: tuple[ProfileBackupOwnerSuccessorRow, ...],
    target_profile_id: str,
    target_account_id: str,
    target_profile_binding: str,
    target_root_identity: ProfileBackupRootIdentity,
    source_cut_id: str,
    source_cut_receipt_sha256: str,
    source_manifest_sha256: str,
    grant_id: str,
    grant_sha256: str,
    stopped_marker_sha256: str,
    target_lease_generation: int,
    profile_cut_authority: object,
    authority_fence: object,
    authority_verified_cut_evidence: object,
    restore_target_grant: object,
    bundle_dir: str | Path,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object,
) -> ProfileBackupOwnerSuccessorEvidence:
    """Internal composite issuer; owner modules cannot issue aggregate evidence."""
    return ProfileBackupOwnerSuccessorEvidence(
        checkpoint=checkpoint,
        owner_rows=owner_rows,
        target_profile_id=target_profile_id,
        target_account_id=target_account_id,
        target_profile_binding=target_profile_binding,
        target_root_identity=target_root_identity,
        source_cut_id=source_cut_id,
        source_cut_receipt_sha256=source_cut_receipt_sha256,
        source_manifest_sha256=source_manifest_sha256,
        grant_id=grant_id,
        grant_sha256=grant_sha256,
        stopped_marker_sha256=stopped_marker_sha256,
        target_lease_generation=target_lease_generation,
        profile_cut_authority=profile_cut_authority,
        authority_fence=authority_fence,
        authority_verified_cut_evidence=authority_verified_cut_evidence,
        restore_target_grant=restore_target_grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
        _issuer_key=_OWNER_SUCCESSOR_EVIDENCE_ISSUER,
    )


def _assert_profile_backup_owner_successor_evidence_issued(
    value: object,
) -> ProfileBackupOwnerSuccessorEvidence:
    if (
        type(value) is not ProfileBackupOwnerSuccessorEvidence
        or value._composite_seal is not _OWNER_SUCCESSOR_EVIDENCE_ISSUER
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_UNVERIFIED")
    with _OWNER_SUCCESSOR_EVIDENCE_LOCK:
        registered = _OWNER_SUCCESSOR_EVIDENCE_ISSUED.get(id(value))
        if registered is None or registered[0]() is not value:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_UNVERIFIED")
        expected = registered[1]
    try:
        current = _owner_successor_current_evidence_identity(value)
        value._target_profile_lease.assert_snapshot_cut(value._target_snapshot_cut)
        from aq_next.persistence.profile_cut_authority import (
            _assert_profile_cut_authority_fence_current,
        )
        _assert_profile_cut_authority_fence_current(
            value._profile_cut_authority,
            value._authority_fence,
            authority_verified_cut_evidence=value._authority_verified_cut_evidence,
            restore_target_grant=value._restore_target_grant,
            target_profile_lease=value._target_profile_lease,
            target_snapshot_cut=value._target_snapshot_cut,
        )
    except Exception as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_STALE") from exc
    if current != expected:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_TAMPERED")
    return value


class _Deadline:
    def __init__(self, seconds: float):
        self.end = time.monotonic() + seconds

    def check(self) -> None:
        if time.monotonic() >= self.end:
            raise ProfileBackupError("PROFILE_BACKUP_TIMEOUT")

    def sqlite_progress(self) -> int:
        return 1 if time.monotonic() >= self.end else 0


def _canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _timeout(value: object) -> float:
    if type(value) not in {int, float}:
        raise ProfileBackupError("PROFILE_BACKUP_TIMEOUT_INVALID")
    seconds = float(value)
    if not math.isfinite(seconds) or seconds <= 0.0 or seconds > 60.0:
        raise ProfileBackupError("PROFILE_BACKUP_TIMEOUT_INVALID")
    return seconds


def _relative(path: Path, root: Path) -> str:
    try:
        value = path.relative_to(root).as_posix()
    except ValueError as exc:
        raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE") from exc
    pure = PurePosixPath(value)
    if pure.is_absolute() or ".." in pure.parts or "\\" in value:
        raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
    return value


def _marker(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        value.st_dev, value.st_ino, value.st_nlink, value.st_size,
        value.st_mtime_ns, value.st_ctime_ns,
    )


def _auxiliary_source_marker(source: _profile_auxiliary_backup.AuxiliarySource) -> tuple[object, ...]:
    if source.source_bytes is not None:
        return (
            0, 0, 0, len(source.source_bytes),
            hashlib.sha256(source.source_bytes).hexdigest(), "SYNTHETIC_BYTES",
        )
    if source.source_path is None:
        raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_INVALID")
    return _marker(source.source_path.lstat())


def _sqlite_marker_matches(
    relative: str, expected: tuple[int, ...] | None, observed: tuple[int, ...] | None,
) -> bool:
    if expected == observed:
        return True
    # SQLite may refresh the shared-memory wal-index while opening a database
    # for a read-only backup. Its bytes and timestamps are transient; the WAL
    # and main database remain the durable source and are still checked exactly.
    return bool(
        relative.endswith("-shm")
        and expected is not None and observed is not None
        and expected[:4] == observed[:4]
    )


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_file(path: Path, deadline: _Deadline) -> tuple[int, str]:
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as stream:
        while True:
            deadline.check()
            chunk = stream.read(_CHUNK_BYTES)
            if not chunk:
                break
            total += len(chunk)
            digest.update(chunk)
    return total, digest.hexdigest()


def _json_file(path: Path, deadline: _Deadline) -> tuple[bytes, os.stat_result]:
    before = assert_regular_owned_file(path)
    if before is None or before.st_size > _MAX_PUBLIC_JSON_BYTES:
        raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_OBJECT_SIZE_INVALID")
    raw = bytearray()
    with path.open("rb") as stream:
        while True:
            deadline.check()
            chunk = stream.read(_CHUNK_BYTES)
            if not chunk:
                break
            raw.extend(chunk)
            if len(raw) > _MAX_PUBLIC_JSON_BYTES:
                raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_OBJECT_SIZE_INVALID")
    after = assert_regular_owned_file(path)
    if after is None or _marker(before) != _marker(after):
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    return bytes(raw), after


def _parse_json(raw: bytes) -> Any:
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_JSON_INVALID") from exc


def _walk(root: Path, deadline: _Deadline) -> tuple[
    dict[str, Path], set[str], list[dict[str, str]], list[str], dict[str, tuple[int, ...]], set[str]
]:
    files: dict[str, Path] = {}
    directories: set[str] = set()
    excluded: list[dict[str, str]] = []
    issues: list[str] = []
    markers: dict[str, tuple[int, ...]] = {}
    unsafe: set[str] = set()
    stack = [root]
    while stack:
        deadline.check()
        directory = stack.pop()
        try:
            assert_owned_directory(directory)
            with os.scandir(directory) as entries:
                ordered = sorted(entries, key=lambda entry: entry.name)
        except (OSError, PathGuardError):
            rel = "" if directory == root else _relative(directory, root)
            issues.append("PROFILE_BACKUP_NAMESPACE_UNSAFE")
            if rel:
                directories.add(rel)
            continue
        for entry in ordered:
            deadline.check()
            path = Path(entry.path)
            rel = _relative(path, root)
            try:
                # DirEntry.stat() reports st_nlink == 0 on supported Windows
                # Python builds. lstat preserves the no-follow rule and gives
                # the authoritative single-link shape required by PathGuard.
                info = path.lstat()
            except OSError:
                issues.append("PROFILE_BACKUP_NAMESPACE_UNSAFE")
                continue
            if path.name.casefold() in _SECRET_NAMES_CASEFOLD:
                excluded.append({
                    "class_id": "SECRET_MATERIAL",
                    "relative_path": rel,
                    "presence": "PRESENT",
                    "disposition": "NOT_OPENED_NOT_HASHED_NOT_COPIED",
                })
                continue
            if rel == ".aq-next-profile.lock":
                excluded.append({
                    "class_id": "LEASE_CONTROL",
                    "relative_path": rel,
                    "presence": "PRESENT",
                    "disposition": "NOT_COPIED",
                })
                continue
            if rel == ".aqn-profile-child-family.json":
                # The active ProfileLease validates this path-bound marker at
                # both ends of the snapshot cut. It cannot be restored on a
                # different profile path, so retain only its control role.
                excluded.append({
                    "class_id": "LEASE_CHILD_FAMILY_CONTROL",
                    "relative_path": rel,
                    "presence": "PRESENT",
                    "disposition": "VALIDATED_NOT_COPIED",
                })
                continue
            if stat.S_ISLNK(info.st_mode) or _is_reparse(info):
                issues.append("PROFILE_BACKUP_LINK_UNSAFE")
                # Only the relative path is retained; never follow the link.
                files[rel] = path
                unsafe.add(rel)
                continue
            if (rel == "paper-scheduled-limit-buys.json"
                    and stat.S_ISREG(info.st_mode) and info.st_nlink == 1):
                # A restored account must not inherit authorization to
                # submit a scheduled buy on behalf of the old owner.
                excluded.append({
                    "class_id": "LOCAL_SCHEDULED_LIMIT_BUY_AUTHORIZATION",
                    "relative_path": rel,
                    "presence": "PRESENT",
                    "disposition": "NOT_COPIED",
                })
                continue
            if stat.S_ISDIR(info.st_mode):
                directories.add(rel)
                markers[rel] = _marker(info)
                stack.append(path)
                continue
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                issues.append("PROFILE_BACKUP_FILE_SHAPE_UNSAFE")
                files[rel] = path
                unsafe.add(rel)
                continue
            files[rel] = path
            markers[rel] = _marker(info)
    return files, directories, excluded, issues, markers, unsafe


def _is_reparse(value: os.stat_result) -> bool:
    attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(attribute and getattr(value, "st_file_attributes", 0) & attribute)


def _read_registry(raw: bytes) -> set[str]:
    body = _parse_json(raw)
    if type(body) is not dict or set(body) != {"schema_version", "request_key_formula", "runs"}:
        raise ProfileBackupError("PROFILE_BACKUP_BACKTEST_REGISTRY_INVALID")
    if body["schema_version"] != 1 or body["request_key_formula"] != "v1" or type(body["runs"]) is not dict:
        raise ProfileBackupError("PROFILE_BACKUP_BACKTEST_REGISTRY_INVALID")
    result = set()
    for run_id, record in body["runs"].items():
        if type(run_id) is not str or _BACKTEST_ID.fullmatch(run_id) is None or type(record) is not dict:
            raise ProfileBackupError("PROFILE_BACKUP_BACKTEST_REGISTRY_INVALID")
        result.add(run_id)
    return result


def _classify(
    relative: str, backtest_ids: set[str], manifest_schema: str = MANIFEST_SCHEMA,
) -> tuple[str, str] | None:
    if relative.startswith("minute-replay-datasets/"):
        return _profile_cold_validation.classify_minute_replay_object(relative, manifest_schema)
    if manifest_schema == MANIFEST_SCHEMA_V8:
        optional_sqlite = _profile_auxiliary_backup.optional_sqlite_class(relative)
        if optional_sqlite is not None:
            return optional_sqlite, "SQLITE"
    archived = _profile_cold_validation.classify_archived_object(relative)
    if archived is not None:
        return archived
    if relative in _TOP_OBJECT_CLASSES:
        return _TOP_OBJECT_CLASSES[relative], "SQLITE"
    if relative in _PUBLIC_RELATIVES:
        return _PUBLIC_RELATIVES[relative], "PUBLIC_FILE"
    if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8} and relative.startswith("imports/disclosures/"):
        return _profile_cold_validation.classify_disclosure_object(relative, manifest_schema)
    if relative.startswith("imports/import_contexts/"):
        # Context records are not snapshot payloads. Keep this namespace
        # closed even in older manifests and for malformed child paths.
        parts = PurePosixPath(relative).parts
        if (
            manifest_schema == MANIFEST_SCHEMA_V8
            and len(parts) == 3
            and PurePosixPath(relative).as_posix() == relative
            and "\\" not in relative
            and parts[2].endswith(".json")
            and _CONTENT_ID.fullmatch(parts[2][:-5]) is not None
        ):
            return "SNAPSHOT_IMPORT_CONTEXT", "SNAPSHOT_IMPORT_CONTEXT_JSON"
        return None
    if relative.startswith("imports/") and relative.endswith(".json"):
        name = PurePosixPath(relative).name[:-5]
        if _CONTENT_ID.fullmatch(name):
            return "IMMUTABLE_IMPORT_PAYLOAD", "CONTENT_ADDRESSED_JSON"
    parts = PurePosixPath(relative).parts
    if len(parts) == 3 and parts[0] == "backtest" and _BACKTEST_ID.fullmatch(parts[1]):
        if parts[2] == "backtest-run.json":
            return "BACKTEST_RUN_RECORD", "REQ26_27_JSON"
        if parts[2] == "backtest-runs.json":
            return "BACKTEST_RUN_PROFILE_REGISTRY", "REQ26_27_JSON"
        if parts[2] == "history-cache.sqlite3":
            return "SQLITE_BACKTEST_HISTORY", "SQLITE"
    if len(parts) == 4 and parts[0] == "backtest" and _BACKTEST_ID.fullmatch(parts[1]) and parts[2] == "reports":
        if parts[3] == f"report-{parts[1]}.json":
            return "BACKTEST_REPORT_JSON", "REQ26_27_JSON"
        if parts[3] == f"report-{parts[1]}.md":
            return "BACKTEST_REPORT_MARKDOWN", "REQ26_27_MARKDOWN"
    return None


def _structural_directory(
    relative: str, backtest_ids: set[str], manifest_schema: str = MANIFEST_SCHEMA,
) -> bool:
    if relative == "minute-replay-datasets" or relative.startswith("minute-replay-datasets/"):
        return _profile_cold_validation.is_minute_replay_directory(relative, manifest_schema)
    if manifest_schema == MANIFEST_SCHEMA_V8 and relative == "restore_attempt_history":
        return True
    if manifest_schema == MANIFEST_SCHEMA_V8 and relative == "imports/import_contexts":
        return True
    if _profile_cold_validation.is_archived_directory(relative):
        return True
    if _profile_cold_validation.is_disclosure_directory(relative, manifest_schema):
        return True
    parts = PurePosixPath(relative).parts
    if relative == "imports" or relative == "backtest":
        return True
    if len(parts) == 2 and parts[0] == "backtest" and _BACKTEST_ID.fullmatch(parts[1]):
        return True
    return len(parts) == 3 and parts[0] == "backtest" and _BACKTEST_ID.fullmatch(parts[1]) and parts[2] == "reports"


def _copy_exact(
    source: Path,
    destination: Path,
    deadline: _Deadline,
    expected_marker: tuple[int, ...] | None = None,
) -> dict[str, Any]:
    before = assert_regular_owned_file(source)
    if before is None:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_MISSING")
    if expected_marker is not None and _marker(before) != expected_marker:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    destination.parent.mkdir(parents=True, exist_ok=True)
    assert_owned_directory(destination.parent)
    descriptor = os.open(
        destination,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
        0o600,
    )
    digest = hashlib.sha256()
    size = 0
    try:
        with source.open("rb") as reader:
            while True:
                deadline.check()
                chunk = reader.read(_CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
                view = memoryview(chunk)
                while view:
                    written = os.write(descriptor, view)
                    if written <= 0:
                        raise OSError("backup write made no progress")
                    view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    after = assert_regular_owned_file(source)
    if after is None or _marker(before) != _marker(after) or size != before.st_size:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    target = assert_regular_owned_file(destination)
    if target is None or target.st_size != size:
        raise ProfileBackupError("PROFILE_BACKUP_CAPTURED_FILE_INVALID")
    return {"artifact_bytes": size, "artifact_sha256": digest.hexdigest()}


def _write_exact_bytes(destination: Path, raw: bytes, deadline: _Deadline) -> dict[str, Any]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    assert_owned_directory(destination.parent)
    descriptor = os.open(
        destination,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
        0o600,
    )
    try:
        view = memoryview(raw)
        while view:
            deadline.check()
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("backup write made no progress")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    copied = assert_regular_owned_file(destination)
    if copied is None or copied.st_size != len(raw):
        raise ProfileBackupError("PROFILE_BACKUP_CAPTURED_FILE_INVALID")
    return {"artifact_bytes": len(raw), "artifact_sha256": _sha256_bytes(raw)}


def _readonly_database(
    path: Path, deadline: _Deadline, *, immutable: bool = False
) -> sqlite3.Connection:
    assert_sqlite_owned_paths(path, allow_missing=False)
    uri_path = quote(path.resolve(strict=True).as_posix(), safe="/:\\")
    immutable_query = "&immutable=1" if immutable else ""
    db = sqlite3.connect(
        f"file:{uri_path}?mode=ro{immutable_query}",
        uri=True,
        timeout=0.25,
        isolation_level=None,
    )
    try:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA busy_timeout=250")
        db.set_progress_handler(deadline.sqlite_progress, 1000)
        return db
    except BaseException:
        db.close()
        raise


def _sqlite_markers(source: Path) -> dict[str, tuple[int, ...] | None]:
    result: dict[str, tuple[int, ...] | None] = {}
    for suffix in ("", *_SIDECARS):
        sidecar = Path(str(source) + suffix)
        value = assert_regular_owned_file(sidecar, allow_missing=True)
        result[suffix] = None if value is None else _marker(value)
    return result


def _backup_sqlite(
    source: Path,
    destination: Path,
    deadline: _Deadline,
    expected_marker: tuple[int, ...] | None = None,
    expected_sidecars: dict[str, tuple[int, ...] | None] | None = None,
) -> dict[str, Any]:
    before = assert_sqlite_owned_paths(source, allow_missing=False)
    if before is None:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_MISSING")
    before_sidecars = _sqlite_markers(source)
    if expected_marker is not None and _marker(before) != expected_marker:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    if expected_sidecars is not None and any(
        not _sqlite_marker_matches(suffix, expected_sidecars[suffix], before_sidecars[suffix])
        for suffix in _SIDECARS
    ):
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    destination.parent.mkdir(parents=True, exist_ok=True)
    assert_owned_directory(destination.parent)
    target_stat = assert_owned_directory(destination.parent)
    source_marker = _marker(before)
    # SQLite may create -wal/-shm while opening a checkpointed WAL-mode DB in
    # ordinary read-only mode. That would mutate the leased source namespace
    # during backup. Immutable mode is safe only when no WAL or hot rollback
    # journal exists; an orphan WAL without its shared-memory index is rejected
    # before opening so capture never manufactures source sidecars.
    if before_sidecars["-wal"] is not None and before_sidecars["-shm"] is None:
        raise ProfileBackupError("PROFILE_BACKUP_SQLITE_WAL_SHARED_MEMORY_MISSING")
    if before_sidecars["-journal"] is not None:
        raise ProfileBackupError("PROFILE_BACKUP_ROLLBACK_JOURNAL_PRESENT")
    src = _readonly_database(
        source,
        deadline,
        immutable=before_sidecars["-wal"] is None,
    )
    dst = None
    try:
        src.execute("BEGIN")
        dst = sqlite3.connect(destination, timeout=0.25, isolation_level=None)
        dst.execute("PRAGMA busy_timeout=250")
        dst.set_progress_handler(deadline.sqlite_progress, 1000)

        def progress(_status: int, _remaining: int, _total: int) -> None:
            deadline.check()

        src.backup(dst, pages=128, progress=progress, sleep=0.01)
        dst.commit()
    finally:
        if dst is not None:
            dst.close()
        try:
            src.rollback()
        except sqlite3.Error:
            pass
        src.close()
    deadline.check()
    after = assert_sqlite_owned_paths(source, allow_missing=False)
    after_sidecars = _sqlite_markers(source)
    if after is None or _marker(after) != source_marker or any(
        not _sqlite_marker_matches(suffix, before_sidecars[suffix], after_sidecars[suffix])
        for suffix in _SIDECARS
    ):
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
    assert_owned_directory(destination.parent)
    copied = assert_regular_owned_file(destination)
    if copied is None:
        raise ProfileBackupError("PROFILE_BACKUP_CAPTURED_FILE_INVALID")
    size, sha = _sha256_file(destination, deadline)
    if copied.st_size != size:
        raise ProfileBackupError("PROFILE_BACKUP_CAPTURED_FILE_INVALID")
    return {"artifact_bytes": size, "artifact_sha256": sha}


def _public_configuration_json(raw: bytes) -> dict[str, Any]:
    """Use the settings owner's duplicate-key rejection, without opening its store."""
    from aq_next.providers.settings import _model_route_unique_object

    try:
        if len(raw) > 1_048_576:
            raise ValueError()
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_model_route_unique_object)
        if type(body) is not dict:
            raise ValueError()
        _canonical(body)  # Non-finite numbers must not survive into exact-byte copies.
        return body
    except (ValueError, TypeError, OverflowError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED") from exc


def _validate_public_model_settings(raw: bytes) -> None:
    from aq_next.providers.settings import DEFAULT_LLM_SETTINGS, LLMSettingsStore
    from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
    from aq_next.providers.team_model_config import (
        normalize_team_model_config, resolve_team_model_routes, route_binding_identity,
        _ROUTE_IDENTITY_FIELDS, _route_field,
    )

    try:
        body = _public_configuration_json(raw)
        defaults = asdict(DEFAULT_LLM_SETTINGS)
        if set(body) - set(defaults) - {"team_model_config"}:
            raise ValueError()
        connection = {key: body.get(key, default) for key, default in defaults.items()}
        config = LLMSettingsStore._config(connection)
        # The original reader converts types. A backup must not bless those conversions.
        if _canonical(asdict(config)) != _canonical(connection):
            raise ValueError()
        _route_field("base_url", config.base_url)
        _route_field("credential_ref", config.api_key_ref)
        for model in (config.quick_model, config.deep_model):
            _route_field("model_id", model)
        for reference in (config.capacity_context_source_ref, config.capacity_context_model_id):
            if reference is not None:
                _route_field("credential_ref", reference)
        if config.deployment in {"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"}:
            validate_user_endpoint(config)
        # Other established deployment labels remain metadata, never runtime permission.
        if "team_model_config" in body:
            team = normalize_team_model_config(body["team_model_config"])
            if _canonical(team) != _canonical(body["team_model_config"]):
                raise ValueError()
            if (config.deployment in {"USER_CONFIGURED_LOCAL", "USER_CONFIGURED_REMOTE"}
                    and config.provider_type != "offline-demo"):
                resolve_team_model_routes(asdict(config), team)
            else:
                # Preserve legacy/offline inheritance as non-executable metadata.
                # Explicit complete routes still have the owner's endpoint contract.
                for role in team["roles"]:
                    for route in [role["override"], *role["fallbacks"]]:
                        if route is not None and _ROUTE_IDENTITY_FIELDS <= set(route):
                            route_binding_identity(route)
    except (ValueError, TypeError, KeyError, OverflowError, ConfiguredModelError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_MODEL_SETTINGS_INVALID") from exc


def _validate_public_mcp_settings(raw: bytes) -> None:
    from dataclasses import fields
    from aq_next.providers.mcp_config import (
        SCHEMA, McpConfigError, McpServerConfig, _config_from_dict, validate_server_config,
    )
    from aq_next.providers.mcp_workbench import (
        MAX_SERVERS, MAX_DISCOVERED_TOOLS, _SERVER_ID, _ENV_KEY,
        _strict_string, _sensitive_key, forbidden_token,
    )
    from aq_next.providers.team_model_config import _route_field

    try:
        body = _public_configuration_json(raw)
        if set(body) != {"schema", "servers"} or body["schema"] != SCHEMA:
            raise ValueError()
        servers = body["servers"]
        if type(servers) is not list or len(servers) > MAX_SERVERS:
            raise ValueError()
        allowed = {item.name for item in fields(McpServerConfig)}
        seen: set[str] = set()
        for item in servers:
            if (type(item) is not dict or not {"server_id", "transport"} <= set(item)
                    or set(item) - allowed):
                raise ValueError()
            config = _config_from_dict(item)
            public = asdict(config)
            if _canonical({key: public[key] for key in item}) != _canonical(item):
                raise ValueError()
            if not _SERVER_ID.fullmatch(config.server_id) or config.server_id in seen:
                raise ValueError()
            seen.add(config.server_id)
            for name, maximum in (
                ("display_name", 96), ("command", 1024), ("cwd", 1024),
                ("scope_root", 1024), ("base_url", 2048),
            ):
                _strict_string(public[name], "MCP_CONFIG_INVALID", maximum)
            if config.base_url:
                _route_field("base_url", config.base_url)
            if len(config.args) > 32 or len(config.env_keys) > 16:
                raise ValueError()
            for argument in config.args:
                _strict_string(argument, "MCP_ARGUMENT_INVALID", 512)
                # Reuse the MCP owner's sensitive-argument policy; credential values
                # belong in DPAPI, including when supplied as --token=value options.
                if _sensitive_key(argument.split("=", 1)[0]):
                    raise ValueError()
            if (len(set(config.env_keys)) != len(config.env_keys)
                    or any(not _ENV_KEY.fullmatch(key) for key in config.env_keys)
                    or (config.transport == "http" and config.env_keys)):
                raise ValueError()
            if (len(config.allowed_tools) > MAX_DISCOVERED_TOOLS
                    or len(set(config.allowed_tools)) != len(config.allowed_tools)
                    or any(not name or forbidden_token(name) is not None
                           for name in config.allowed_tools)):
                raise ValueError()
            validate_server_config(config)
    except (McpConfigError, ValueError, TypeError, KeyError, OverflowError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_MCP_SETTINGS_INVALID") from exc


def _validate_public_file(
    relative: str, raw: bytes, profile_root: Path | None, context: dict[str, Any]
) -> dict[str, Any]:
    result: dict[str, Any] = {"validator_id": "PROFILE_BACKUP_PUBLIC_SCHEMA/1", "result": "PASS"}
    try:
        if relative == "paper-profile.json":
            from aq_next.paper_profile import parse_paper_profile, profile_binding

            profile = parse_paper_profile(raw)
            if profile_root is not None and profile.profile_binding != profile_binding(profile_root):
                raise ProfileBackupError("PROFILE_BACKUP_PROFILE_BINDING_MISMATCH")
            context["profile"] = profile
            result["validator_id"] = (
                "parse_paper_profile+source_profile_binding"
                if profile_root is not None else "parse_paper_profile+captured_binding"
            )
            result["profile_id"] = profile.profile_id
            result["account_id"] = profile.account_id
            if profile_root is None:
                result.update(result="UNVERIFIED", detail_code="PROFILE_BACKUP_SOURCE_PATH_LINEAGE_UNVERIFIED")
        elif relative == "paper-account-config.json":
            from aq_next.paper_account_config import _parse_body

            body = _parse_body(raw)
            context["configuration"] = body
            result["validator_id"] = "paper_account_config._parse_body"
            result["account_id"] = body["account_id"]
            if context.get("ledger_state") is not None and (
                body["account_id"] != context["ledger_state"].get("account_id")
                or body["initial_cash"] != context["ledger_state"].get("initial_cash")
            ):
                raise ProfileBackupError("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
        elif relative == "paper-account-config.legacy.json":
            from aq_next.paper_account_config import (
                _BOOKKEEPING_FIELDS, _CONFIG_V4_FIELDS, _CONFIG_V5_FIELDS,
                _OPTIONAL_FIELDS, _REQUEST_FIELDS, _LEGACY_SCHEMAS,
                _require_legacy_identity,
            )

            state = context.get("ledger_state")
            if state is None:
                raise ProfileBackupError("PROFILE_BACKUP_ACCOUNT_REFERENCE_UNVERIFIED")
            body = _parse_json(raw)
            allowed = (
                _REQUEST_FIELDS | _BOOKKEEPING_FIELDS | _OPTIONAL_FIELDS
                | _CONFIG_V4_FIELDS | _CONFIG_V5_FIELDS | {"digest"}
            )
            if type(body) is not dict or body.get("schema") not in _LEGACY_SCHEMAS or not set(body) <= allowed:
                raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
            summary = {"account_id": state["account_id"], "initial_cash": state["initial_cash"]}
            _require_legacy_identity(raw, summary)
            result["validator_id"] = "paper_account._require_legacy_identity"
        elif relative == "paper-account-assembly.json":
            from aq_next.paper_account_assembly import _parse_receipt

            receipt = _parse_receipt(raw)
            context["assembly"] = receipt
            result["validator_id"] = "paper_account_assembly._parse_receipt"
            if context.get("ledger_state") is not None and receipt["account_id"] != context["ledger_state"].get("account_id"):
                raise ProfileBackupError("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
        elif relative == "settings.json":
            _validate_public_model_settings(raw)
            result["validator_id"] = "LLMSettingsStore.public_config_schema"
        elif relative == "mcp-servers.json":
            _validate_public_mcp_settings(raw)
            result["validator_id"] = "McpServerConfig.strict_public_schema/1"
        elif relative == "providers.json":
            body = _parse_json(raw)
            if type(body) is not list:
                raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
            from aq_next.data.provider_registry import ProviderConfig, _validate_base_url

            for item in body:
                if type(item) is not dict or set(item) != _PROVIDER_FIELDS:
                    raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
                config = ProviderConfig(**item)
                _validate_base_url(config.base_url)
                if config.auth_env is not None and type(config.auth_env) is not str:
                    raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
            result["validator_id"] = "ProviderRegistry.public_catalog_schema"
        elif relative == "trading-calendar.json":
            from aq_next.data.trading_calendar import TradingCalendar

            body = _parse_json(raw)
            expected = {
                "schema", "market", "calendar_id", "source", "source_grade",
                "coverage_start", "coverage_end", "acquired_at", "content_version", "days",
            }
            if type(body) is not dict or set(body) != expected:
                raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
            calendar = TradingCalendar.from_body(body)
            result["validator_id"] = "TradingCalendar.from_body"
            result["calendar_id"] = calendar.calendar_id
            result["coverage_start"] = calendar.coverage_start
            result["coverage_end"] = calendar.coverage_end
        elif relative == "backtest/backtest-runs.json":
            ids = _read_registry(raw)
            registry_body = _parse_json(raw)
            if any(
                registry_body["runs"][run_id].get("backtest_id") != run_id
                for run_id in ids
            ):
                raise ProfileBackupError("PROFILE_BACKUP_BACKTEST_REGISTRY_IDENTITY_MISMATCH")
            context["backtest_ids"] = ids
            result["validator_id"] = "RunRegistry.strict_snapshot_schema+identity/1"
            result["run_count"] = len(ids)
        elif relative == "paper-scheduler.anchor":
            from aq_next.paper_scheduler import verify_profile_backup_anchor_bytes

            facts = verify_profile_backup_anchor_bytes(raw)
            context["scheduler_anchor_bytes"] = raw
            context["scheduler_anchor_facts"] = facts
            result["validator_id"] = "PaperScheduler.anchor/1"
            result.update(facts)
        else:
            raise ProfileBackupError("PROFILE_BACKUP_PUBLIC_OBJECT_UNSUPPORTED")
        state = context.get("ledger_state")
        config = context.get("configuration")
        profile = context.get("profile")
        if state is not None and config is not None and (
            config["account_id"] != state.get("account_id")
            or config["initial_cash"] != state.get("initial_cash")
        ):
            raise ProfileBackupError("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
        if profile is not None and state is not None and profile.account_id != state.get("account_id"):
            raise ProfileBackupError("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
    except ProfileBackupError as exc:
        result.update(result="FAIL", detail_code=exc.code)
    except Exception as exc:
        result.update(result="FAIL", detail_code=f"PROFILE_BACKUP_VALIDATION_{type(exc).__name__.upper()}")
    return result


def _v6_restore_attempt_facts(result: dict[str, Any]) -> dict[str, Any]:
    return {field: result.get(field) for field in _V6_RESTORE_ATTEMPT_HISTORY_FACTS}


def _v6_restore_attempt_validator(
    object_path: Path, bundle_source: dict[str, Any]
) -> dict[str, Any]:
    """Recompute the V6 owner closure from the bounded canonical sidecar only."""
    failure = {
        "validator_id": _V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR,
        "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_INVALID",
        "facts": {},
    }
    try:
        metadata = _bundle_entry_metadata(object_path)
        if metadata is None:
            return {**failure, "detail_code": "PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_MISSING"}
        if metadata.st_size > _V6_MAX_RESTORE_ATTEMPT_HISTORY_BYTES:
            return {**failure, "detail_code": "PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_LIMIT_EXCEEDED"}
        raw, _metadata = _json_file(object_path, _Deadline(30.0))
        if len(raw) > _V6_MAX_RESTORE_ATTEMPT_HISTORY_BYTES or not raw.endswith(b"\n"):
            return failure
        snapshot = _parse_json(raw[:-1])
        if _canonical(snapshot) + b"\n" != raw:
            return failure
        owner_result = _restore_attempt_history.verify_backup_snapshot(
            snapshot, expected_profile_id=bundle_source.get("profile_id")
        )
        facts = _v6_restore_attempt_facts(owner_result)
        if (
            owner_result.get("status") == "PASS"
            and owner_result.get("restore_eligible") is False
            and facts["snapshot_sha256"] == hashlib.sha256(raw).hexdigest()
        ):
            return {
                "validator_id": _V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR,
                "result": "PASS",
                "detail_code": None,
                "facts": facts,
            }
        return {
            "validator_id": _V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR,
            "result": "FAIL",
            "detail_code": owner_result.get("detail_code")
            if type(owner_result.get("detail_code")) is str
            else "PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_INVALID",
            "facts": facts,
        }
    except Exception:
        return failure


def _cold_archived_backtest_validation(
    bundle_root: Path, objects: list[dict[str, Any]], deadline: _Deadline,
) -> dict[str, Any]:
    """Validate archive artifacts only after they have been copied into a bundle."""
    payloads: dict[str, bytes] = {}
    for item in objects:
        if not _profile_cold_validation.is_archive_payload_row(item):
            continue
        relative = item["relative_path"]
        try:
            raw, _ = _json_file(_object_path(bundle_root, relative), deadline)
            payloads[relative] = raw
        except ProfileBackupError as exc:
            if exc.code == "PROFILE_BACKUP_TIMEOUT":
                raise
            # The validator records this exact declared object as unverified.
        except (OSError, PathGuardError):
            # Do not follow or repair an object that changed after its first check.
            continue
    result = _profile_cold_validation.validate_archived_backtest_inventory(
        objects, payloads,
    )
    for item in objects:
        if type(item) is not dict or type(item.get("relative_path")) is not str:
            continue
        replacement = result["validator_results"].get(item["relative_path"])
        if replacement is None or item.get("class_id") not in _profile_cold_validation.ARCHIVE_PAYLOAD_CLASSES:
            continue
        existing = item.get("validator_results", [])
        if type(existing) is not list:
            existing = []
        retained = [
            validation for validation in existing
            if type(validation) is not dict
            or validation.get("validator_id") not in _profile_cold_validation.ARCHIVE_VALIDATOR_IDS
        ]
        item["validator_results"] = retained + replacement
    return result


def _cold_object_validators(
    relative: str,
    object_path: Path,
    item: dict[str, Any],
    context: dict[str, Any],
    bundle_source: dict[str, Any],
    deadline: _Deadline,
    manifest_schema: str = MANIFEST_SCHEMA,
) -> list[dict[str, Any]]:
    """Re-run DDL-free validators using captured objects only."""
    if (manifest_schema == MANIFEST_SCHEMA_V8
            and item.get("class_id") in _profile_cold_validation.MINUTE_REPLAY_OBJECT_CLASSES):
        # Validate the entire copied dataset after all files are hash checked.
        return []
    if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8} and item.get("class_id") in {
        "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
    }:
        # The closed V7 disclosure inventory is validated as one copied-byte
        # reference set after every object has passed its ordinary hash check.
        return []
    if (
        manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
        and relative == _V6_RESTORE_ATTEMPT_HISTORY_PATH
    ):
        return [_v6_restore_attempt_validator(object_path, bundle_source)]
    if (
        relative.startswith("backtest/_archive/")
        and item.get("class_id") != "SQLITE_BACKTEST_HISTORY"
    ):
        # Batch verification below binds the run registry, record, JSON report,
        # and rendered Markdown from this cold bundle.
        return []
    capture_method = item.get("capture_method")
    format_id = item.get("format_id")
    class_id = item.get("class_id")
    if manifest_schema == MANIFEST_SCHEMA_V8:
        if _profile_auxiliary_backup.optional_sqlite_class(relative) is not None:
            try:
                return [_profile_auxiliary_backup.validate_optional_sqlite(
                    object_path, relative,
                )]
            except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                return [{
                    "validator_id": "ProfileAuxiliaryBackup.sqlite_owner/1",
                    "result": "FAIL", "detail_code": exc.code,
                }]
        if _profile_auxiliary_backup.classify_bundle_relative(relative) is not None:
            if capture_method != "EXACT_BYTES" or format_id != "PROFILE_AUXILIARY_JSON":
                return [{
                    "validator_id": "ProfileAuxiliaryBackup.owner_json/1",
                    "result": "FAIL",
                    "detail_code": "PROFILE_BACKUP_AUXILIARY_CAPTURE_METHOD_INVALID",
                }]
            try:
                raw, _ = _json_file(object_path, deadline)
                return [_profile_auxiliary_backup.validate_auxiliary_json(
                    relative, raw, bundle_root=context["bundle_root"],
                )]
            except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                return [{
                    "validator_id": "ProfileAuxiliaryBackup.owner_json/1",
                    "result": "FAIL", "detail_code": exc.code,
                }]
    if (
        manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
        and relative == "import_views.sqlite3"
        and capture_method == "SQLITE_BACKUP_API"
    ):
        # The V5 composite is recomputed after every declared object has passed
        # path/hash checks, so it sees the exact complete copied-content set.
        return []
    if capture_method == "SQLITE_BACKUP_API":
        validation, state = _validate_sqlite_copy_for_manifest(
            relative, object_path, deadline, context, manifest_schema
        )
        if relative == "paper.sqlite3" and state is not None:
            context["ledger_state"] = state
        if (
            manifest_schema != MANIFEST_SCHEMA_V8
            and validation.get("result") == "PASS"
            and relative == "paper-scheduler.sqlite3"
        ):
            facts = validation
            if facts.get("profile_binding") != context.get("source_profile_binding"):
                return [{
                    "validator_id": validation.get("validator_id"),
                    "result": "FAIL",
                    "detail_code": "PROFILE_BACKUP_SCHEDULER_PROFILE_BINDING_MISMATCH",
                }]
        return [validation]
    if capture_method != "EXACT_BYTES":
        return [{"validator_id": "profile-backup-capture-method/1", "result": "FAIL",
                 "detail_code": "PROFILE_BACKUP_CAPTURE_METHOD_INVALID"}]
    if manifest_schema == MANIFEST_SCHEMA_V8 and class_id == "SNAPSHOT_IMPORT_CONTEXT":
        if format_id != "SNAPSHOT_IMPORT_CONTEXT_JSON":
            return [{"validator_id": "SnapshotStore.import_context/1", "result": "FAIL",
                     "detail_code": "PROFILE_BACKUP_OBJECT_CLASS_INVALID"}]
        return [_snapshot_import_context_validator(relative, object_path, context, deadline)]
    if format_id == "PUBLIC_FILE":
        raw, _ = _json_file(object_path, deadline)
        validation = _validate_public_file(relative, raw, None, context)
        if relative == "paper-profile.json" and validation.get("result") in {"PASS", "UNVERIFIED"}:
            profile = context.get("profile")
            expected_source_fields = {
                "profile_id", "account_id", "profile_binding_sha256",
            }
            if manifest_schema == MANIFEST_SCHEMA_V8:
                expected_source_fields.add("root_identity")
            source_identity_matches = (
                type(bundle_source) is dict
                and set(bundle_source) == expected_source_fields
                and bundle_source.get("profile_id") == getattr(profile, "profile_id", None)
                and bundle_source.get("account_id") == getattr(profile, "account_id", None)
                and bundle_source.get("profile_binding_sha256")
                == getattr(profile, "profile_binding", None)
            )
            if manifest_schema == MANIFEST_SCHEMA_V8:
                root_identity = bundle_source.get("root_identity") if type(bundle_source) is dict else None
                source_identity_matches = source_identity_matches and (
                    type(root_identity) is dict
                    and set(root_identity) == {
                        "profile_binding_sha256", "volume_id", "file_id",
                    }
                    and root_identity.get("profile_binding_sha256")
                    == getattr(profile, "profile_binding", None)
                )
            if profile is None or not source_identity_matches:
                return [{"validator_id": validation["validator_id"], "result": "FAIL",
                         "detail_code": "PROFILE_BACKUP_SOURCE_FACT_MISMATCH"}]
            context["source_profile_binding"] = profile.profile_binding
            if (
                manifest_schema == MANIFEST_SCHEMA_V8
                and validation.get("result") == "UNVERIFIED"
                and validation.get("detail_code")
                == "PROFILE_BACKUP_SOURCE_PATH_LINEAGE_UNVERIFIED"
            ):
                # The copied manifest and V8 root identity reproduce the
                # source facts, but a cold bundle cannot prove the original
                # directory path. Keep this explicitly hash-only for Authority.
                validation.update(
                    result="HASH_MATCH_ONLY",
                    detail_code="PROFILE_BACKUP_SOURCE_PATH_LINEAGE_UNVERIFIED",
                )
        return [validation]
    if format_id == "CONTENT_ADDRESSED_JSON" and class_id == "IMMUTABLE_IMPORT_PAYLOAD":
        raw, _ = _json_file(object_path, deadline)
        digest = _sha256_bytes(raw)
        matches = digest == PurePosixPath(relative).name[:-5]
        if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
            return [{
                "validator_id": "content-addressed-import-name/1",
                "result": "PASS" if matches else "FAIL",
                "detail_code": None if matches else "PROFILE_BACKUP_IMPORT_HASH_MISMATCH",
            }]
        return [
            {"validator_id": "content-addressed-import-name/1",
             "result": "PASS" if matches else "FAIL",
             "detail_code": None if matches else "PROFILE_BACKUP_IMPORT_HASH_MISMATCH"},
            {"validator_id": "SnapshotStore.revision_reference/1", "result": "UNVERIFIED",
             "detail_code": "PROFILE_BACKUP_SNAPSHOT_CROSS_REFERENCE_PENDING"},
        ]
    if class_id in {"BACKTEST_RUN_RECORD", "BACKTEST_REPORT_JSON", "BACKTEST_REPORT_MARKDOWN"}:
        raw = object_path.read_bytes()
        if format_id == "REQ26_27_JSON":
            try:
                _parse_json(raw)
            except ProfileBackupError as exc:
                return [{"validator_id": "REQ26_27-backtest-artifact-classification/1",
                         "result": "FAIL", "detail_code": exc.code}]
        result = [{"validator_id": "REQ26_27-backtest-artifact-classification/1", "result": "PASS"}]
        if class_id == "BACKTEST_RUN_RECORD":
            result.append({"validator_id": "BacktestRunner.profile_run_manifest/1", "result": "UNVERIFIED",
                           "detail_code": "PROFILE_BACKUP_BACKTEST_RUN_ADAPTER_PENDING"})
        return result
    return [{"validator_id": "profile-backup-owner-validator/1", "result": "UNVERIFIED",
             "detail_code": "PROFILE_BACKUP_VALIDATOR_MISSING"}]


def _minute_replay_cold_closure(
    bundle_root: Path, records: list[dict[str, Any]], deadline: _Deadline,
) -> dict[str, Any]:
    """Use the Data owner's parser on exact declared copied bytes only."""
    groups: dict[str, list[dict[str, Any]]] = {}
    for item in records:
        relative = item.get("relative_path") if type(item) is dict else None
        if type(relative) is str and relative.startswith("minute-replay-datasets/"):
            groups.setdefault(PurePosixPath(relative).parent.as_posix(), []).append(item)
    validations: dict[str, dict[str, Any]] = {}
    issues: list[str] = []
    for directory, rows in sorted(groups.items()):
        deadline.check()
        validation: dict[str, Any] = {
            "validator_id": _profile_cold_validation.MINUTE_REPLAY_COLD_VALIDATOR,
            "result": "FAIL",
        }
        try:
            from aq_next.data.minute_replay_imports import validate_minute_replay_dataset

            if (not _profile_cold_validation.is_minute_replay_directory(directory, MANIFEST_SCHEMA_V8)
                    or len(PurePosixPath(directory).parts) != 2 or len(rows) > 129):
                raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_INVENTORY_INVALID")
            declared = {PurePosixPath(row["relative_path"]).name: row for row in rows}
            if len(declared) != len(rows):
                raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_INVENTORY_INVALID")

            def read_payload(name: str) -> bytes:
                deadline.check()
                if type(name) is not str or name not in declared:
                    raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_PAYLOAD_MISSING")
                row = declared[name]
                relative = row["relative_path"]
                expected = _profile_cold_validation.classify_minute_replay_object(relative, MANIFEST_SCHEMA_V8)
                if (expected is None or expected != (row.get("class_id"), row.get("format_id"))
                        or row.get("capture_method") != "EXACT_BYTES"
                        or type(row.get("artifact_bytes")) is not int
                        or not 0 < row["artifact_bytes"] <= _MAX_PUBLIC_JSON_BYTES
                        or type(row.get("artifact_sha256")) is not str
                        or _SHA256.fullmatch(row["artifact_sha256"]) is None):
                    raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_OBJECT_INVALID")
                copied = bundle_root.joinpath(*PurePosixPath(relative).parts)
                try:
                    if not copied.resolve(strict=True).is_relative_to(bundle_root.resolve(strict=True)):
                        raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
                    _bundle_entry_metadata(copied)
                    raw, _ = _json_file(copied, deadline)
                except (OSError, PathGuardError) as exc:
                    raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_PAYLOAD_UNSAFE") from exc
                if len(raw) != row["artifact_bytes"] or _sha256_bytes(raw) != row["artifact_sha256"]:
                    raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_PAYLOAD_CHANGED")
                return raw

            owner = validate_minute_replay_dataset(
                PurePosixPath(directory).name, read_payload("dataset.json"), read_payload,
            )
            deadline.check()
            required = owner.get("required_files") if type(owner) is dict else None
            facts = owner.get("facts") if type(owner) is dict else None
            if (type(required) not in (tuple, list)
                    or any(type(name) is not str for name in required)
                    or len(required) != len(set(required)) or set(required) != set(declared)
                    or type(facts) is not dict or facts.get("paper_data_eligible") is not False
                    or facts.get("model_input_authorized") is not False
                    or facts.get("rights_status") != "UNKNOWN"):
                raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_INVENTORY_INVALID")
            validation.update(result="PASS", facts={
                key: facts[key] for key in (
                    "dataset_id", "content_digest", "entry_count", "bar_count", "symbols",
                    "trading_dates", "rights_status", "paper_data_eligible", "model_input_authorized",
                ) if key in facts
            })
            validation["facts"]["execution_authority"] = False
        except Exception as exc:
            deadline.check()
            code = getattr(exc, "code", None)
            if code == "PROFILE_BACKUP_TIMEOUT":
                raise
            code = code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,160}", code) else (
                "PROFILE_BACKUP_MINUTE_REPLAY_VALIDATOR_UNAVAILABLE" if isinstance(exc, ImportError)
                else "PROFILE_BACKUP_MINUTE_REPLAY_COLD_INVALID")
            validation["detail_code"] = code
            issues.append(code)
        for row in rows:
            validations[row["relative_path"]] = validation
    return {"validator_results": validations, "issues": sorted(set(issues))}


def _disclosure_cold_closure(
    bundle_root: Path,
    records: list[dict[str, Any]],
    deadline: _Deadline,
    *,
    manifest_schema: str = MANIFEST_SCHEMA_V7,
) -> dict[str, Any] | None:
    disclosure_records = [
        item for item in records
        if type(item) is dict and item.get("class_id") in {
            "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
        }
    ]
    if not disclosure_records:
        return None
    rows = {item.get("relative_path"): item for item in disclosure_records}

    def read_relative(relative: str) -> bytes | None:
        deadline.check()
        item = rows.get(relative)
        if type(item) is not dict:
            return None
        expected = _profile_cold_validation.classify_disclosure_object(
            relative, MANIFEST_SCHEMA_V7,
        )
        if expected != (item.get("class_id"), item.get("format_id")):
            return None
        pure = PurePosixPath(relative)
        object_path = bundle_root.joinpath(*pure.parts)
        try:
            if not object_path.resolve(strict=True).is_relative_to(bundle_root.resolve(strict=True)):
                return None
            limit = _profile_cold_validation.disclosure_object_byte_limit(item.get("class_id"))
            metadata = assert_regular_owned_file(object_path)
            if metadata is None:
                return None
            if limit is not None and metadata.st_size > limit:
                raise _profile_cold_validation._DisclosureObjectLimitExceeded()
            if manifest_schema == MANIFEST_SCHEMA_V8:
                raw = object_path.read_bytes()
            else:
                raw, _ = _json_file(object_path, deadline)
        except (OSError, PathGuardError, ProfileBackupError):
            return None
        if limit is not None and len(raw) > limit:
            raise _profile_cold_validation._DisclosureObjectLimitExceeded()
        if _sha256_bytes(raw) != item.get("artifact_sha256"):
            return None
        return raw

    relative_paths = tuple(sorted(rows))
    if manifest_schema == MANIFEST_SCHEMA_V8:
        from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive

        declared_lengths = {
            relative: rows[relative].get("artifact_bytes")
            for relative in relative_paths
        }
        return SnapshotDisclosureEvidenceArchive.inspect_v8_cold_copy(
            relative_paths=relative_paths,
            declared_lengths=declared_lengths,
            read_relative=read_relative,
        )
    return _profile_cold_validation.verify_disclosure_cold_copy(
        relative_paths=relative_paths, read_relative=read_relative,
    )


def _validate_sqlite_copy(
    relative: str, copied_path: Path, deadline: _Deadline, context: dict[str, Any],
    *, manifest_schema: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    result: dict[str, Any] = {"validator_id": "sqlite.quick_check+schema/1", "result": "PASS"}
    state = None
    context["current_sqlite_path"] = copied_path
    try:
        with closing(_readonly_database(copied_path, deadline, immutable=True)) as db:
            db.execute("BEGIN")
            check = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchall()]
            if check != [("ok",)]:
                raise ProfileBackupError("PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED")
            tables = sorted(
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            )
            result["table_names"] = tables
            if relative == "paper.sqlite3":
                from aq_next.persistence.ledger import PaperLedgerStore, canonical
                from aq_next.persistence.finance_archive_refs import finance_reference_facts_connection

                state = PaperLedgerStore._load(db)
                context["ledger_state"] = state
                result["validator_id"] = "PaperLedgerStore._load"
                result["account_id"] = state["account_id"]
                result["logical_head_sha256"] = hashlib.sha256(canonical(state).encode()).hexdigest()
                # V1-V4 manifest bytes are frozen; later schemas persist the added finance facts.
                if manifest_schema not in {
                    MANIFEST_SCHEMA, MANIFEST_SCHEMA_V2, MANIFEST_SCHEMA_V3, MANIFEST_SCHEMA_V4,
                }:
                    result["finance_reference_facts"] = finance_reference_facts_connection(db, state=state)
            elif relative == "jobs.sqlite3":
                from aq_next.execution.coordinator import PaperCoordinator

                count, head = PaperCoordinator._verify(db)
                result["validator_id"] = "PaperCoordinator._verify"
                result["event_count"] = count
                result["logical_head_sha256"] = head
            else:
                validator = _owner_sqlite_validator(
                    relative, context, manifest_schema=manifest_schema,
                )
                if validator is None:
                    result.update(result="UNVERIFIED", detail_code="PROFILE_BACKUP_VALIDATOR_MISSING")
                else:
                    facts = validator(db)
                    result["validator_id"] = facts["validator_id"]
                    result.update(facts.get("facts", {}))
                    if facts.get("result") in {"FAIL", "UNVERIFIED", "HASH_MATCH_ONLY"}:
                        result["result"] = facts["result"]
                        if facts.get("detail_code"):
                            result["detail_code"] = facts["detail_code"]
            db.commit()
    except ProfileBackupError as exc:
        result.update(result="FAIL", detail_code=exc.code)
    except Exception as exc:
        result.update(result="FAIL", detail_code=f"PROFILE_BACKUP_VALIDATION_{type(exc).__name__.upper()}")
    return result, state


def _v2_sqlite_quick_check(
    result: str, detail_code: str | None, rows_observed: int | None,
    bounded_read_complete: bool, single_ok_row: bool,
) -> dict[str, Any]:
    return {
        "validator_id": _SQLITE_QUICK_CHECK_V2,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "rows_observed": rows_observed,
            "bounded_read_complete": bounded_read_complete,
            "single_ok_row": single_ok_row,
        },
    }


def _v2_sqlite_owner_record(
    quick_check: dict[str, Any],
    result: str,
    detail_code: str | None,
    owner_validation: dict[str, Any] | None = None,
    peer_owner_results: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "validator_id": _SQLITE_OWNER_DISPATCH_V2,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "sqlite_quick_check": quick_check,
            "owner_validation": owner_validation,
            "peer_owner_results": [] if peer_owner_results is None else peer_owner_results,
        },
    }


_RISK_PEER_FAILURE_CODES = frozenset({
    "PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID",
    "PROFILE_BACKUP_RISK_POLICY_AUDIT_GUARD_INVALID",
    "PROFILE_BACKUP_RISK_POLICY_AUDIT_INVALID",
    "PROFILE_BACKUP_RISK_POLICY_PAYLOAD_INVALID",
    "PROFILE_BACKUP_RISK_POLICY_VERSION_INVALID",
    "PROFILE_BACKUP_RISK_POLICY_AUDIT_ORPHANED",
    "PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID",
    "PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID",
    "PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID",
    "PROFILE_BACKUP_RISK_EVENT_PROJECTION_INVALID",
    "PROFILE_BACKUP_NAV_ROW_INVALID",
    "PROFILE_BACKUP_NAV_AMOUNT_INVALID",
    "PROFILE_BACKUP_NAV_OBSERVATION_INVALID",
    "PROFILE_BACKUP_NAV_WATERMARK_INVALID",
    "PROFILE_BACKUP_QUOTA_SCHEMA_INVALID",
    "PROFILE_BACKUP_QUOTA_ROUND_INVALID",
    "PROFILE_BACKUP_QUOTA_AMOUNT_INVALID",
    "PROFILE_BACKUP_QUOTA_RESERVATION_INVALID",
})

_RISK_PEER_SPECS = (
    ("RiskPolicyStore", "RiskPolicyStore.read+recent_audit/1", "aq_next.execution.risk_policy_store"),
    ("RiskEventStream", "RiskEventStream._view+_cache_head/1", "aq_next.execution.risk_event_stream"),
    ("DailyNavSnapshotStore", "DailyNavSnapshotStore.readonly_rows/1", "aq_next.execution.daily_nav_snapshot"),
    ("RoundQuotaLedger", "RoundQuotaLedger.readonly_projection/1", "aq_next.execution.round_quota_ledger"),
)


def _normalized_peer_result(validator_id: str, result: str, detail_code: str) -> dict[str, Any]:
    return {
        "validator_id": validator_id,
        "result": result,
        "detail_code": detail_code,
        "facts": {},
    }


def _owner_v2_gates_pass(owner_validation: Any) -> bool:
    if type(owner_validation) is not dict:
        return False
    facts = owner_validation.get("facts")
    if type(facts) is not dict:
        return False
    schema = facts.get("schema")
    row_facts = facts.get("row_facts")
    return bool(
        type(schema) is dict and schema.get("result") == "PASS"
        and type(row_facts) is dict and row_facts.get("result") == "PASS"
    )


def _v2_owner_validation_shape(value: Any, relative: str) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    expected_id = "PaperSessionStore.backup/2" if relative == "paper-session.sqlite3" else "RiskLockStore.backup/2"
    if value.get("validator_id") != expected_id or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if value.get("detail_code") is not None and type(value.get("detail_code")) is not str:
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "schema", "row_facts", "database_scope_result", "database_scope_detail_code",
    }:
        return False
    schema = facts.get("schema")
    row_facts = facts.get("row_facts")
    expected_schema_id = (
        "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1"
        if relative == "paper-session.sqlite3"
        else "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"
    )
    if type(schema) is not dict or set(schema) != {"validator_id", "schema_id", "result", "detail_code", "facts"}:
        return False
    if schema.get("validator_id") != "SQLiteOwnerSchema/1" or schema.get("result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if (
        schema.get("schema_id") != expected_schema_id
        or (schema.get("detail_code") is not None and type(schema.get("detail_code")) is not str)
        or type(schema.get("facts")) is not dict
    ):
        return False
    if type(row_facts) is not dict or set(row_facts) != {"result", "detail_code", "facts"}:
        return False
    if row_facts.get("result") not in ("PASS", "FAIL", "UNVERIFIED", "NOT_RUN"):
        return False
    if row_facts.get("detail_code") is not None and type(row_facts.get("detail_code")) is not str:
        return False
    if type(row_facts.get("facts")) is not dict:
        return False
    if facts.get("database_scope_result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    return facts.get("database_scope_detail_code") is None or type(facts.get("database_scope_detail_code")) is str


def _v2_risk_policy_peer_three_key_shape(owner_id: Any, validation: Any) -> bool:
    """Accept only RiskPolicyStore's original successful /1 raw result shape."""
    if owner_id != "RiskPolicyStore" or type(validation) is not dict:
        return False
    if set(validation) != {"validator_id", "result", "facts"}:
        return False
    if (
        validation.get("validator_id") != "RiskPolicyStore.read+recent_audit/1"
        or validation.get("result") != "PASS"
    ):
        return False
    facts = validation.get("facts")
    if type(facts) is not dict or set(facts) != {"account_count", "audit_count"}:
        return False
    return all(type(facts[name]) is int and facts[name] >= 0 for name in ("account_count", "audit_count"))


def _nonnegative_int_fact_shape(facts: Any, names: set[str]) -> bool:
    return (
        type(facts) is dict
        and set(facts) == names
        and all(type(facts[name]) is int and facts[name] >= 0 for name in names)
    )


def _v3_peer_record_shape(owner_id: Any, validation: Any) -> bool:
    """Recognize only a peer's observed original /1 shape or a stable wrapper result."""
    spec_by_id = {item[0]: item[1] for item in _RISK_PEER_SPECS}
    if owner_id not in spec_by_id or type(validation) is not dict:
        return False
    validator_id = spec_by_id[owner_id]
    if validation.get("validator_id") != validator_id:
        return False

    if owner_id == "RiskPolicyStore" and _v2_risk_policy_peer_three_key_shape(owner_id, validation):
        return True

    if set(validation) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    result, detail, facts = validation.get("result"), validation.get("detail_code"), validation.get("facts")
    if result not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if detail is not None and type(detail) is not str:
        return False

    # Exceptions recognized by the existing owner readers are converted to
    # this stable, facts-free record. Unknown exceptions use the same shape but
    # are explicitly UNVERIFIED and terminate the observed prefix.
    if result == "FAIL":
        return detail in _RISK_PEER_FAILURE_CODES and type(facts) is dict and facts == {}
    if result == "PASS":
        # Only RiskPolicyStore has an original PASS result; it is the exact
        # three-key result handled above. Never promote a generic four-key PASS.
        return False
    if detail == "PROFILE_BACKUP_OBJECT_UNVERIFIED":
        return type(facts) is dict and facts == {}

    if owner_id == "RiskPolicyStore":
        return (
            detail == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN"
            and _nonnegative_int_fact_shape(facts, {"account_count", "audit_count"})
        )
    if owner_id == "RiskEventStream":
        if detail == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN":
            return _nonnegative_int_fact_shape(facts, {"event_count"})
        if detail not in {"PROFILE_BACKUP_LEGACY_EVENT_PROJECTION", "PROFILE_BACKUP_RISK_EVENT_SCHEMA_NOT_EXACT"}:
            return False
        if type(facts) is not dict or set(facts) != {"event_count", "generation", "head", "row_projection_result"}:
            return False
        return (
            all(type(facts[name]) is int and facts[name] >= 0 for name in ("event_count", "generation", "head"))
            and facts["row_projection_result"] in {"PASS", "UNVERIFIED"}
            and ((detail == "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION") == (facts["row_projection_result"] == "UNVERIFIED"))
        )
    if owner_id == "DailyNavSnapshotStore":
        if detail == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN":
            return _nonnegative_int_fact_shape(facts, {"snapshot_count"})
        if detail == "PROFILE_BACKUP_NAV_SCHEMA_VERSION_UNVERIFIED":
            return type(facts) is dict and facts == {}
        if detail != "PROFILE_BACKUP_NAV_SCHEMA_NOT_EXACT" or type(facts) is not dict:
            return False
        if set(facts) != {"snapshot_count", "recovery_count", "high_water_mark_count", "row_validation_result"}:
            return False
        return (
            all(type(facts[name]) is int and facts[name] >= 0
                for name in ("snapshot_count", "recovery_count", "high_water_mark_count"))
            and facts["row_validation_result"] == "PASS"
        )
    if owner_id == "RoundQuotaLedger":
        if detail == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN":
            return _nonnegative_int_fact_shape(facts, {"round_count", "reservation_count"})
        if detail == "PROFILE_BACKUP_QUOTA_SCHEMA_VERSION_UNVERIFIED":
            return type(facts) is dict and facts == {}
        if detail != "PROFILE_BACKUP_QUOTA_SCHEMA_NOT_EXACT" or type(facts) is not dict:
            return False
        if set(facts) != {"round_count", "reservation_count", "row_projection_result"}:
            return False
        return (
            all(type(facts[name]) is int and facts[name] >= 0 for name in ("round_count", "reservation_count"))
            and facts["row_projection_result"] == "PASS"
        )
    return False


def _v2_dispatch_record_shape(value: Any, relative: str) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if value.get("validator_id") != _SQLITE_OWNER_DISPATCH_V2 or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if value.get("detail_code") is not None and type(value.get("detail_code")) is not str:
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {"sqlite_quick_check", "owner_validation", "peer_owner_results"}:
        return False
    quick = facts.get("sqlite_quick_check")
    if type(quick) is not dict or set(quick) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if quick.get("validator_id") != _SQLITE_QUICK_CHECK_V2 or quick.get("result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if quick.get("detail_code") is not None and type(quick.get("detail_code")) is not str:
        return False
    quick_facts = quick.get("facts")
    if type(quick_facts) is not dict or set(quick_facts) != {
        "rows_observed", "bounded_read_complete", "single_ok_row",
    }:
        return False
    rows_observed = quick_facts.get("rows_observed")
    if rows_observed is not None and (type(rows_observed) is not int or not 0 <= rows_observed <= 2):
        return False
    if type(quick_facts.get("bounded_read_complete")) is not bool or type(quick_facts.get("single_ok_row")) is not bool:
        return False
    if quick.get("result") == "PASS":
        if not (rows_observed == 1 and quick_facts["bounded_read_complete"] and quick_facts["single_ok_row"] and quick.get("detail_code") is None):
            return False
    elif quick.get("result") == "FAIL":
        if (
            rows_observed is None
            or quick_facts["bounded_read_complete"] != (rows_observed < 2)
            or quick_facts["single_ok_row"]
            or quick.get("detail_code") != "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
        ):
            return False
    else:
        if (
            rows_observed is not None
            or quick.get("detail_code") != "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            or quick_facts["bounded_read_complete"]
            or quick_facts["single_ok_row"]
        ):
            return False

    owner_validation = facts.get("owner_validation")
    peers = facts.get("peer_owner_results")
    if type(peers) is not list:
        return False
    if quick.get("result") != "PASS":
        return (
            owner_validation is None and peers == []
            and value.get("result") == quick.get("result")
            and value.get("detail_code") == quick.get("detail_code")
        )
    if owner_validation is not None and not _v2_owner_validation_shape(owner_validation, relative):
        return False
    if relative == "paper-session.sqlite3" and peers:
        return False
    if relative == "paper-risk.sqlite3":
        owner_gate = _owner_v2_gates_pass(owner_validation)
        if peers and not owner_gate:
            return False
        expected_ids = [item[0] for item in _RISK_PEER_SPECS]
        peer_ids: list[str] = []
        for item in peers:
            if type(item) is not dict or set(item) != {"owner_id", "validation"}:
                return False
            owner_id = item.get("owner_id")
            peer_validation = item.get("validation")
            if owner_id not in expected_ids or type(peer_validation) is not dict:
                return False
            spec = _RISK_PEER_SPECS[expected_ids.index(owner_id)]
            if peer_validation.get("validator_id") != spec[1] or peer_validation.get("result") not in ("PASS", "FAIL", "UNVERIFIED"):
                return False
            if set(peer_validation) == {"validator_id", "result", "detail_code", "facts"}:
                if peer_validation["detail_code"] is not None and type(peer_validation["detail_code"]) is not str:
                    return False
                if type(peer_validation["facts"]) is not dict:
                    return False
            elif not _v2_risk_policy_peer_three_key_shape(owner_id, peer_validation):
                return False
            peer_ids.append(owner_id)
        if peer_ids != expected_ids[:len(peer_ids)]:
            return False
    elif peers:
        return False
    return True



def _v3_sqlite_owner_record(
    quick_check: dict[str, Any], result: str, detail_code: str | None,
    owner_validation: dict[str, Any] | None = None,
    peer_namespace_validation: dict[str, Any] | None = None,
    peer_owner_results: list[dict[str, Any]] | None = None,
    database_scope_result: str = "UNVERIFIED",
    database_scope_detail_code: str = "PROFILE_BACKUP_OBJECT_UNVERIFIED",
) -> dict[str, Any]:
    return {
        "validator_id": _SQLITE_OWNER_DISPATCH_V3,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "sqlite_quick_check": quick_check,
            "owner_validation": owner_validation,
            "peer_namespace_validation": peer_namespace_validation,
            "peer_owner_results": [] if peer_owner_results is None else peer_owner_results,
            "database_scope_result": database_scope_result,
            "database_scope_detail_code": database_scope_detail_code,
        },
    }


def _v3_schema_validation_shape(value: Any) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "schema_id", "result", "detail_code", "facts"}:
        return False
    if (value.get("validator_id") != "SQLiteOwnerSchema/1"
            or value.get("schema_id") != _RISK_CLOSED_NAMESPACE_SCHEMA_ID
            or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
            or type(value.get("detail_code")) is not str):
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "sqlite_version", "schema_objects_checked", "unexpected_owned_objects",
        "unclassified_objects", "owner_scope", "database_scope_result",
        "database_scope_detail_code",
    }:
        return False
    if (facts.get("sqlite_version") is not None and type(facts.get("sqlite_version")) is not str):
        return False
    if (type(facts.get("schema_objects_checked")) is not list
            or any(type(item) is not str for item in facts["schema_objects_checked"])):
        return False
    for key in ("unexpected_owned_objects", "unclassified_objects"):
        items = facts.get(key)
        if type(items) is not list or any(
            type(item) is not dict or set(item) != {"type", "name", "table_name"}
            or any(type(item.get(field)) is not str for field in ("type", "name", "table_name"))
            for item in items
        ):
            return False
    if facts.get("owner_scope") != "CLOSED":
        return False
    if facts.get("database_scope_result") != value.get("result"):
        return False
    if facts.get("database_scope_detail_code") != value.get("detail_code"):
        return False
    if value.get("result") == "PASS" and value.get("detail_code") != "SQLITE_SCHEMA_MATCH":
        return False
    return True


def _v3_dispatch_record_shape(value: Any, relative: str) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if (value.get("validator_id") != _SQLITE_OWNER_DISPATCH_V3
            or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
            or (value.get("detail_code") is not None and type(value.get("detail_code")) is not str)
            or relative != "paper-risk.sqlite3"):
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "sqlite_quick_check", "owner_validation", "peer_namespace_validation",
        "peer_owner_results", "database_scope_result", "database_scope_detail_code",
    }:
        return False
    quick = facts.get("sqlite_quick_check")
    if type(quick) is not dict or set(quick) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if (quick.get("validator_id") != _SQLITE_QUICK_CHECK_V2
            or quick.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
            or (quick.get("detail_code") is not None and type(quick.get("detail_code")) is not str)):
        return False
    qfacts = quick.get("facts")
    if type(qfacts) is not dict or set(qfacts) != {"rows_observed", "bounded_read_complete", "single_ok_row"}:
        return False
    observed = qfacts.get("rows_observed")
    if observed is not None and (type(observed) is not int or not 0 <= observed <= 2):
        return False
    if type(qfacts.get("bounded_read_complete")) is not bool or type(qfacts.get("single_ok_row")) is not bool:
        return False
    if quick["result"] == "PASS":
        if not (observed == 1 and qfacts["bounded_read_complete"] and qfacts["single_ok_row"] and quick.get("detail_code") is None):
            return False
    elif quick["result"] == "FAIL":
        if (observed is None or qfacts["bounded_read_complete"] != (observed < 2)
                or qfacts["single_ok_row"] or quick.get("detail_code") != "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"):
            return False
    elif observed is not None or qfacts["bounded_read_complete"] or qfacts["single_ok_row"] or quick.get("detail_code") != "PROFILE_BACKUP_OBJECT_UNVERIFIED":
        return False

    owner = facts.get("owner_validation")
    namespace = facts.get("peer_namespace_validation")
    peers = facts.get("peer_owner_results")
    if type(peers) is not list:
        return False
    if facts.get("database_scope_result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if facts.get("database_scope_detail_code") is not None and type(facts.get("database_scope_detail_code")) is not str:
        return False
    if quick["result"] != "PASS":
        return (owner is None and namespace is None and peers == []
                and facts["database_scope_result"] == "UNVERIFIED"
                and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and value.get("result") == quick["result"]
                and value.get("detail_code") == quick.get("detail_code"))
    if namespace is None:
        return (owner is None and peers == []
                and facts["database_scope_result"] == "UNVERIFIED"
                and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and value.get("result") == "UNVERIFIED"
                and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED")
    if not _v3_schema_validation_shape(namespace):
        return False
    if facts["database_scope_result"] != namespace["result"] or facts["database_scope_detail_code"] != namespace["detail_code"]:
        return False
    if namespace["result"] != "PASS":
        return (owner is None and peers == []
                and value.get("result") == namespace["result"]
                and value.get("detail_code") == namespace["detail_code"])
    if type(owner) is not dict or not _v2_owner_validation_shape(owner, "paper-risk.sqlite3"):
        return False
    owner_facts = owner["facts"]
    schema_gate = owner_facts["schema"].get("result")
    row_gate = owner_facts["row_facts"].get("result")
    gates_pass = schema_gate == "PASS" and row_gate == "PASS"
    if not gates_pass and peers:
        return False
    expected_ids = [item[0] for item in _RISK_PEER_SPECS]
    peer_ids: list[str] = []
    for item in peers:
        if type(item) is not dict or set(item) != {"owner_id", "validation"}:
            return False
        owner_id, validation = item.get("owner_id"), item.get("validation")
        if owner_id not in expected_ids or type(validation) is not dict:
            return False
        if not _v3_peer_record_shape(owner_id, validation):
            return False
        peer_ids.append(owner_id)
        if (validation.get("result") == "UNVERIFIED"
                and validation.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and validation.get("facts") == {} and len(peer_ids) != len(peers)):
            return False
    if peer_ids != expected_ids[:len(peer_ids)]:
        return False
    if any(item["validation"]["result"] == "FAIL" for item in peers):
        expected_result, expected_detail = "FAIL", "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
    elif owner["result"] == "FAIL" or schema_gate == "FAIL" or row_gate == "FAIL":
        expected_result = "FAIL"
        expected_detail = owner.get("detail_code") or owner_facts["schema"].get("detail_code") or owner_facts["row_facts"].get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    elif not gates_pass:
        expected_result = "UNVERIFIED"
        expected_detail = owner.get("detail_code") or owner_facts["schema"].get("detail_code") or owner_facts["row_facts"].get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    elif len(peers) != len(expected_ids) or any(item["validation"]["result"] != "PASS" for item in peers):
        expected_result = "UNVERIFIED"
        expected_detail = next((item["validation"].get("detail_code") for item in peers
                                if item["validation"].get("result") == "UNVERIFIED" and item["validation"].get("detail_code")),
                               "PROFILE_BACKUP_OBJECT_UNVERIFIED")
    else:
        expected_result, expected_detail = "PASS", None
    return value.get("result") == expected_result and value.get("detail_code") == expected_detail


_V4_PEER_SPECS = (
    ("RiskPolicyStore", "RiskPolicyStore.read+recent_audit/1", "aq_next.execution.risk_policy_store"),
    ("RiskEventStream", "RiskEventStream.backup_rows/2", "aq_next.execution.risk_event_stream"),
    ("DailyNavSnapshotStore", "DailyNavSnapshotStore.readonly_rows/2", "aq_next.execution.daily_nav_snapshot"),
    ("RoundQuotaLedger", "RoundQuotaLedger.readonly_projection/2", "aq_next.execution.round_quota_ledger"),
)
_V4_PEER_FAILURE_CODES = {
    "RiskPolicyStore": frozenset({
        "PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID", "PROFILE_BACKUP_RISK_POLICY_AUDIT_GUARD_INVALID",
        "PROFILE_BACKUP_RISK_POLICY_AUDIT_INVALID", "PROFILE_BACKUP_RISK_POLICY_PAYLOAD_INVALID",
        "PROFILE_BACKUP_RISK_POLICY_VERSION_INVALID", "PROFILE_BACKUP_RISK_POLICY_AUDIT_ORPHANED",
    }),
    "RiskEventStream": frozenset({
        "PROFILE_BACKUP_RISK_EVENT_SCHEMA_INVALID", "PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID",
        "PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID", "PROFILE_BACKUP_RISK_EVENT_PROJECTION_INVALID",
        "PROFILE_BACKUP_RISK_EVENT_ROW_INVALID", "PROFILE_BACKUP_RISK_EVENT_CURSOR_INVALID",
    }),
    "DailyNavSnapshotStore": frozenset({
        "PROFILE_BACKUP_NAV_ROW_INVALID", "PROFILE_BACKUP_NAV_AMOUNT_INVALID",
        "PROFILE_BACKUP_NAV_OBSERVATION_INVALID", "PROFILE_BACKUP_NAV_WATERMARK_INVALID",
        "PROFILE_BACKUP_NAV_RECOVERY_INVALID",
    }),
    "RoundQuotaLedger": frozenset({
        "PROFILE_BACKUP_QUOTA_SCHEMA_INVALID", "PROFILE_BACKUP_QUOTA_ROUND_INVALID",
        "PROFILE_BACKUP_QUOTA_AMOUNT_INVALID", "PROFILE_BACKUP_QUOTA_RESERVATION_INVALID",
        "PROFILE_BACKUP_QUOTA_COUNTER_PROJECTION_INVALID",
    }),
}
_V4_ROW_COUNT_KEYS = {
    "RiskEventStream": {"risk_events", "event_projection_meta", "event_projection_cursors",
                        "legacy_projection_rows", "legacy_time_basis_rows"},
    "DailyNavSnapshotStore": {"daily_nav_snapshot", "nav_snapshot_recovery", "high_water_mark"},
    "RoundQuotaLedger": {"round_quota", "round_quota_reservation", "active_reservation_rows",
                         "settled_reservation_rows", "unknown_reservation_rows", "released_reservation_rows",
                         "zero_quantity_rows", "blank_symbol_rows"},
}


def _v4_opaque_risklock_shape(value: Any) -> bool:
    return (
        type(value) is dict
        and set(value) == {"validator_id", "result", "detail_code", "facts"}
        and value.get("validator_id") == "RiskLockStore.backup/2"
        and value.get("result") == "UNVERIFIED"
        and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
        and type(value.get("facts")) is dict and value["facts"] == {}
    )


def _v4_peer_validation_shape(owner_id: Any, validation: Any) -> bool:
    if type(owner_id) is not str:
        return False
    spec = next((item for item in _V4_PEER_SPECS if item[0] == owner_id), None)
    if spec is None or type(validation) is not dict:
        return False
    validator_id = validation.get("validator_id")
    outcome = validation.get("result")
    detail = validation.get("detail_code")
    if (type(validator_id) is not str or validator_id != spec[1]
            or type(outcome) is not str or outcome not in ("PASS", "FAIL", "UNVERIFIED")
            or detail is not None and type(detail) is not str):
        return False
    if owner_id == "RiskPolicyStore":
        if _v2_risk_policy_peer_three_key_shape(owner_id, validation):
            return True
        if set(validation) != {"validator_id", "result", "detail_code", "facts"}:
            return False
        facts = validation.get("facts")
        if type(facts) is not dict or facts != {}:
            return False
        if outcome == "FAIL":
            return type(detail) is str and detail in _V4_PEER_FAILURE_CODES[owner_id]
        return outcome == "UNVERIFIED" and detail == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    if set(validation) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    facts = validation.get("facts")
    if outcome == "FAIL":
        return (type(detail) is str and detail in _V4_PEER_FAILURE_CODES[owner_id]
                and type(facts) is dict and facts == {})
    if detail == "PROFILE_BACKUP_OBJECT_UNVERIFIED":
        return outcome == "UNVERIFIED" and type(facts) is dict and facts == {}
    if type(facts) is not dict or set(facts) != {
        "schema_id", "row_counts", "row_validation_result", "anchor_result", "anchor_codes",
    } or facts.get("schema_id") != _RISK_CLOSED_NAMESPACE_SCHEMA_ID:
        return False
    counts = facts.get("row_counts")
    if type(counts) is not dict or set(counts) != _V4_ROW_COUNT_KEYS[owner_id]:
        return False
    if not all(type(value) is int and value >= 0 for value in counts.values()):
        return False
    codes = facts.get("anchor_codes")
    if type(codes) is not list or any(type(code) is not str for code in codes):
        return False
    if codes != sorted(set(codes)):
        return False
    allowed_anchor_codes = {
        "RiskEventStream": {
            "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION", "PROFILE_BACKUP_EVENT_REFERENCE_UNVERIFIED",
        },
        "DailyNavSnapshotStore": {
            "PROFILE_BACKUP_NAV_SOURCE_ANCHOR_UNVERIFIED", "PROFILE_BACKUP_NAV_ACCOUNT_REFERENCE_UNVERIFIED",
        },
        "RoundQuotaLedger": {
            "PROFILE_BACKUP_QUOTA_SYMBOL_ANCHOR_UNVERIFIED", "PROFILE_BACKUP_QUOTA_LEDGER_REFERENCE_UNVERIFIED",
            "PROFILE_BACKUP_QUOTA_DAY_ANCHOR_UNVERIFIED", "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
        },
    }[owner_id]
    if not set(codes) <= allowed_anchor_codes:
        return False
    row_result, anchor_result = facts.get("row_validation_result"), facts.get("anchor_result")
    if owner_id == "RoundQuotaLedger" and codes == ["PROFILE_BACKUP_LAZY_STORE_UNPROVEN"]:
        return (outcome == "UNVERIFIED" and detail == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN"
                and row_result == "NOT_RUN" and anchor_result == "NOT_RUN"
                and all(value == 0 for value in counts.values()))
    if row_result not in ("PASS", "UNVERIFIED") or anchor_result not in ("PASS", "UNVERIFIED"):
        return False
    if row_result == "UNVERIFIED":
        return (owner_id == "RiskEventStream" and outcome == "UNVERIFIED"
                and anchor_result == "UNVERIFIED"
                and "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION" in codes
                and detail == "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION")
    if anchor_result == "PASS":
        return outcome == "PASS" and detail is None and codes == []
    if not codes or outcome != "UNVERIFIED":
        return False
    expected_detail = ("PROFILE_BACKUP_LEGACY_EVENT_PROJECTION"
                       if owner_id == "RiskEventStream" and "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION" in codes
                       else codes[0])
    return detail == expected_detail


def _v4_sqlite_owner_record(
    quick_check: dict[str, Any], result: str, detail_code: str | None,
    owner_validation: dict[str, Any] | None = None,
    peer_namespace_validation: dict[str, Any] | None = None,
    peer_owner_results: list[dict[str, Any]] | None = None,
    database_scope_result: str = "UNVERIFIED",
    database_scope_detail_code: str = "PROFILE_BACKUP_OBJECT_UNVERIFIED",
) -> dict[str, Any]:
    return {
        "validator_id": _SQLITE_OWNER_DISPATCH_V4,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "sqlite_quick_check": quick_check,
            "owner_validation": owner_validation,
            "peer_namespace_validation": peer_namespace_validation,
            "peer_owner_results": [] if peer_owner_results is None else peer_owner_results,
            "database_scope_result": database_scope_result,
            "database_scope_detail_code": database_scope_detail_code,
        },
    }


def _v4_dispatch_record_shape(value: Any, relative: str) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if (value.get("validator_id") != _SQLITE_OWNER_DISPATCH_V4
            or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
            or value.get("detail_code") is not None and type(value.get("detail_code")) is not str
            or relative != "paper-risk.sqlite3"):
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "sqlite_quick_check", "owner_validation", "peer_namespace_validation", "peer_owner_results",
        "database_scope_result", "database_scope_detail_code",
    }:
        return False
    quick = facts.get("sqlite_quick_check")
    if type(quick) is not dict or set(quick) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    qfacts = quick.get("facts")
    if (quick.get("validator_id") != _SQLITE_QUICK_CHECK_V2
            or quick.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
            or quick.get("detail_code") is not None and type(quick.get("detail_code")) is not str
            or type(qfacts) is not dict or set(qfacts) != {"rows_observed", "bounded_read_complete", "single_ok_row"}):
        return False
    observed = qfacts.get("rows_observed")
    if observed is not None and (type(observed) is not int or not 0 <= observed <= 2):
        return False
    if type(qfacts.get("bounded_read_complete")) is not bool or type(qfacts.get("single_ok_row")) is not bool:
        return False
    if quick["result"] == "PASS":
        if not (observed == 1 and qfacts["bounded_read_complete"] and qfacts["single_ok_row"] and quick["detail_code"] is None):
            return False
    elif quick["result"] == "FAIL":
        if (observed is None or qfacts["bounded_read_complete"] != (observed < 2)
                or qfacts["single_ok_row"] or quick["detail_code"] != "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"):
            return False
    elif observed is not None or qfacts["bounded_read_complete"] or qfacts["single_ok_row"] or quick["detail_code"] != "PROFILE_BACKUP_OBJECT_UNVERIFIED":
        return False
    owner, namespace, peers = facts.get("owner_validation"), facts.get("peer_namespace_validation"), facts.get("peer_owner_results")
    if type(peers) is not list or facts.get("database_scope_result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if facts.get("database_scope_detail_code") is not None and type(facts.get("database_scope_detail_code")) is not str:
        return False
    if quick["result"] != "PASS":
        return (owner is None and namespace is None and peers == []
                and facts["database_scope_result"] == "UNVERIFIED"
                and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and value.get("result") == quick["result"] and value.get("detail_code") == quick.get("detail_code"))
    if namespace is None:
        return (owner is None and peers == [] and facts["database_scope_result"] == "UNVERIFIED"
                and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and value.get("result") == "UNVERIFIED" and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED")
    if not _v3_schema_validation_shape(namespace):
        return False
    if facts["database_scope_result"] != namespace["result"] or facts["database_scope_detail_code"] != namespace["detail_code"]:
        return False
    if namespace["result"] != "PASS":
        return (owner is None and peers == [] and value.get("result") == namespace["result"]
                and value.get("detail_code") == namespace["detail_code"])
    if _v4_opaque_risklock_shape(owner):
        return (peers == [] and value.get("result") == "UNVERIFIED"
                and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED")
    if not _v2_owner_validation_shape(owner, "paper-risk.sqlite3"):
        return False
    nested = owner["facts"]
    lock_gates_pass = nested["schema"]["result"] == "PASS" and nested["row_facts"]["result"] == "PASS"
    if not lock_gates_pass:
        if peers:
            return False
        if owner["result"] == "FAIL" or nested["schema"]["result"] == "FAIL" or nested["row_facts"]["result"] == "FAIL":
            expected = ("FAIL", owner.get("detail_code") or nested["schema"].get("detail_code")
                        or nested["row_facts"].get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED")
        else:
            expected = ("UNVERIFIED", owner.get("detail_code") or nested.get("database_scope_detail_code")
                        or "PROFILE_BACKUP_OBJECT_UNVERIFIED")
        return value.get("result") == expected[0] and value.get("detail_code") == expected[1]
    expected_ids = [item[0] for item in _V4_PEER_SPECS]
    ids: list[str] = []
    if not peers:
        return False
    for item in peers:
        if type(item) is not dict or set(item) != {"owner_id", "validation"}:
            return False
        owner_id, validation = item["owner_id"], item["validation"]
        if not _v4_peer_validation_shape(owner_id, validation):
            return False
        if len(ids) >= len(expected_ids) or owner_id != expected_ids[len(ids)]:
            return False
        ids.append(owner_id)
        if (validation.get("result") == "FAIL"
                or validation.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"):
            if len(ids) != len(peers):
                return False
    if len(peers) < len(expected_ids):
        last_validation = peers[-1]["validation"]
        observed_stop = (
            last_validation.get("result") == "FAIL"
            or (last_validation.get("result") == "UNVERIFIED"
                and last_validation.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                and last_validation.get("facts") == {})
        )
        if not observed_stop:
            return False
    if any(item["validation"]["result"] == "FAIL" for item in peers):
        expected = ("FAIL", "PROFILE_BACKUP_RISK_VALIDATION_FAILED")
    elif len(peers) != len(expected_ids) or any(item["validation"]["result"] != "PASS" for item in peers):
        expected = ("UNVERIFIED", next((item["validation"].get("detail_code") for item in peers
                                       if item["validation"]["result"] == "UNVERIFIED"),
                                      "PROFILE_BACKUP_OBJECT_UNVERIFIED"))
    else:
        expected = ("PASS", None)
    return value.get("result") == expected[0] and value.get("detail_code") == expected[1]


def _v8_namespace_schema_result_shape(value: Any) -> bool:
    if type(value) is not dict or set(value) != {
        "validator_id", "schema_id", "result", "detail_code", "facts",
    }:
        return False
    if (
        value.get("validator_id") != "SQLiteOwnerSchema/2"
        or value.get("schema_id") != _RISK_V8_NAMESPACE_SCHEMA_ID
        or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
        or type(value.get("detail_code")) is not str
    ):
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "sqlite_version", "schema_objects_checked", "unexpected_owned_objects",
        "unclassified_objects", "owner_scope", "database_scope_result",
        "database_scope_detail_code", "owner_namespace_states",
    }:
        return False
    if facts.get("sqlite_version") is not None and type(facts.get("sqlite_version")) is not str:
        return False
    if type(facts.get("schema_objects_checked")) is not list or any(
        type(item) is not str for item in facts["schema_objects_checked"]
    ):
        return False
    for key in ("unexpected_owned_objects", "unclassified_objects"):
        items = facts.get(key)
        if type(items) is not list or any(
            type(item) is not dict or set(item) != {"type", "name", "table_name"}
            or any(type(item.get(field)) is not str for field in ("type", "name", "table_name"))
            for item in items
        ):
            return False
    if facts.get("owner_scope") != "CLOSED_V8_OWNER_NAMESPACE_SET":
        return False
    if (
        facts.get("database_scope_result") != value.get("result")
    ):
        return False
    states = facts.get("owner_namespace_states")
    owner_ids = {
        "RiskLockStore", "RiskPolicyStore", "RiskEventStream",
        "DailyNavSnapshotStore", "RoundQuotaLedger",
    }
    if type(states) is not dict or set(states) not in (set(), owner_ids):
        return False
    if any(
        type(state) is not str or state not in {"PRESENT", "SHARED_NAMESPACE_ABSENT"}
        for state in states.values()
    ):
        return False
    if value.get("result") == "PASS":
        return (
            value.get("detail_code") == "SQLITE_SCHEMA_MATCH"
            and set(states) == owner_ids
            and states.get("RiskPolicyStore") == "PRESENT"
        )
    return True


def _sqlite_quick_check_v2_shape(value: Any) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    facts = value.get("facts")
    if (
        value.get("validator_id") != _SQLITE_QUICK_CHECK_V2
        or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
        or value.get("detail_code") is not None and type(value.get("detail_code")) is not str
        or type(facts) is not dict
        or set(facts) != {"rows_observed", "bounded_read_complete", "single_ok_row"}
    ):
        return False
    observed = facts.get("rows_observed")
    if observed is not None and (type(observed) is not int or not 0 <= observed <= 2):
        return False
    if type(facts.get("bounded_read_complete")) is not bool or type(facts.get("single_ok_row")) is not bool:
        return False
    if value["result"] == "PASS":
        return (
            observed == 1 and facts["bounded_read_complete"] and facts["single_ok_row"]
            and value.get("detail_code") is None
        )
    if value["result"] == "FAIL":
        return (
            observed is not None
            and facts["bounded_read_complete"] == (observed < 2)
            and not facts["single_ok_row"]
            and value.get("detail_code") == "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
        )
    return (
        observed is None and not facts["bounded_read_complete"] and not facts["single_ok_row"]
        and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    )


def _v8_dispatch_record_shape(value: Any, relative: str) -> bool:
    if type(value) is not dict or set(value) != {"validator_id", "result", "detail_code", "facts"}:
        return False
    if (
        value.get("validator_id") != _SQLITE_OWNER_DISPATCH_V8
        or value.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
        or value.get("detail_code") is not None and type(value.get("detail_code")) is not str
        or relative != "paper-risk.sqlite3"
    ):
        return False
    facts = value.get("facts")
    if type(facts) is not dict or set(facts) != {
        "sqlite_quick_check", "peer_namespace_validation",
        "database_scope_result", "database_scope_detail_code",
    }:
        return False
    quick = facts.get("sqlite_quick_check")
    if not _sqlite_quick_check_v2_shape(quick):
        return False
    namespace = facts.get("peer_namespace_validation")
    if facts.get("database_scope_result") not in ("PASS", "FAIL", "UNVERIFIED"):
        return False
    if facts.get("database_scope_detail_code") is not None and type(facts.get("database_scope_detail_code")) is not str:
        return False
    if quick["result"] != "PASS":
        return (
            namespace is None
            and facts["database_scope_result"] == "UNVERIFIED"
            and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            and value.get("result") == quick["result"]
            and value.get("detail_code") == quick.get("detail_code")
        )
    if namespace is None:
        return (
            facts["database_scope_result"] == "UNVERIFIED"
            and facts["database_scope_detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            and value.get("result") == "UNVERIFIED"
            and value.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
        )
    if not _v8_namespace_schema_result_shape(namespace):
        return False
    if (
        facts["database_scope_result"] != namespace["result"]
        or facts["database_scope_detail_code"] != namespace["detail_code"]
        or value.get("result") != namespace["result"]
    ):
        return False
    if namespace["result"] == "PASS":
        return value.get("detail_code") is None
    return value.get("detail_code") == namespace["detail_code"]


def _v8_sqlite_owner_record(
    quick_check: dict[str, Any],
    result: str,
    detail_code: str | None,
    *,
    namespace_validation: dict[str, Any] | None = None,
    database_scope_result: str = "UNVERIFIED",
    database_scope_detail_code: str | None = "PROFILE_BACKUP_OBJECT_UNVERIFIED",
) -> dict[str, Any]:
    return {
        "validator_id": _SQLITE_OWNER_DISPATCH_V8,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "sqlite_quick_check": quick_check,
            "peer_namespace_validation": namespace_validation,
            "database_scope_result": database_scope_result,
            "database_scope_detail_code": database_scope_detail_code,
        },
    }


def _v8_archived_risk_sqlite_version(objects: list[dict[str, Any]]) -> str | None:
    risk_rows = [
        row for row in objects
        if type(row) is dict and row.get("relative_path") == "paper-risk.sqlite3"
    ]
    if len(risk_rows) != 1:
        return None
    results = risk_rows[0].get("validator_results")
    if type(results) is not list or len(results) != 1:
        return None
    validation = results[0]
    if not _v8_dispatch_record_shape(validation, "paper-risk.sqlite3") or validation["result"] != "PASS":
        return None
    return validation["facts"]["peer_namespace_validation"]["facts"]["sqlite_version"]


def _validate_sqlite_owner_dispatch_v8(
    relative: str, copied_path: Path, deadline: _Deadline, *,
    archived_sqlite_version: str | None = None,
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if relative != "paper-risk.sqlite3":
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING", None, False, False)
        return _v8_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING"), None
    try:
        with closing(_readonly_database(copied_path, deadline, immutable=True)) as db:
            db.execute("BEGIN")
            try:
                rows = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
            except Exception:
                quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
                return _v8_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            if not (len(rows) == 1 and rows[0] == ("ok",)):
                quick = _v2_sqlite_quick_check("FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED", len(rows), len(rows) < 2, False)
                return _v8_sqlite_owner_record(quick, "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"), None
            quick = _v2_sqlite_quick_check("PASS", None, 1, True, True)
            try:
                from aq_next.persistence.sqlite_schema import (
                    _encode_v8_risk_witness_for_archive,
                    verify_registered_owner_schema,
                )

                with _encode_v8_risk_witness_for_archive(archived_sqlite_version):
                    namespace = verify_registered_owner_schema(db, _RISK_V8_NAMESPACE_SCHEMA_ID)
            except Exception:
                namespace = None
            if not _v8_namespace_schema_result_shape(namespace):
                return _v8_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            if namespace["result"] != "PASS":
                return _v8_sqlite_owner_record(
                    quick, namespace["result"], namespace["detail_code"],
                    namespace_validation=namespace,
                    database_scope_result=namespace["result"],
                    database_scope_detail_code=namespace["detail_code"],
                ), None
            # V8 row content is deliberately checked by the five original Risk owner cut rows.
            # This dispatcher accepts only the registered closed namespace/2 schema contract.
            return _v8_sqlite_owner_record(
                quick, "PASS", None,
                namespace_validation=namespace,
                database_scope_result="PASS",
                database_scope_detail_code="SQLITE_SCHEMA_MATCH",
            ), None
    except Exception:
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
        return _v8_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None


def _validate_sqlite_owner_dispatch_v4(
    relative: str, copied_path: Path, deadline: _Deadline
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if relative != "paper-risk.sqlite3":
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING", None, False, False)
        return _v4_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING"), None
    try:
        with closing(_readonly_database(copied_path, deadline, immutable=True)) as db:
            db.execute("BEGIN")
            try:
                rows = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
            except Exception:
                quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
                return _v4_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            if not (len(rows) == 1 and rows[0] == ("ok",)):
                quick = _v2_sqlite_quick_check("FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED", len(rows), len(rows) < 2, False)
                return _v4_sqlite_owner_record(quick, "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"), None
            quick = _v2_sqlite_quick_check("PASS", None, 1, True, True)
            try:
                from aq_next.persistence.sqlite_schema import verify_registered_owner_schema
                namespace = verify_registered_owner_schema(db, _RISK_CLOSED_NAMESPACE_SCHEMA_ID)
            except Exception:
                namespace = None
            if not _v3_schema_validation_shape(namespace):
                return _v4_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            if namespace["result"] != "PASS":
                return _v4_sqlite_owner_record(
                    quick, namespace["result"], namespace["detail_code"],
                    peer_namespace_validation=namespace,
                    database_scope_result=namespace["result"],
                    database_scope_detail_code=namespace["detail_code"],
                ), None
            try:
                from aq_next.execution.risk_lock_store import verify_profile_backup_connection_v2
                owner = verify_profile_backup_connection_v2(db)
            except Exception:
                owner = None
            if not _v2_owner_validation_shape(owner, "paper-risk.sqlite3"):
                owner = _normalized_peer_result(
                    "RiskLockStore.backup/2", "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED",
                )
            nested = owner["facts"]
            nested_schema = nested.get("schema") if type(nested) is dict else None
            nested_row = nested.get("row_facts") if type(nested) is dict else None
            lock_gates_pass = (type(nested_schema) is dict and nested_schema.get("result") == "PASS"
                               and type(nested_row) is dict and nested_row.get("result") == "PASS")
            peers: list[dict[str, Any]] = []
            if lock_gates_pass:
                peer_deadline = time.monotonic() + 5.0
                for owner_id, validator_id, module_name in _V4_PEER_SPECS:
                    try:
                        module = __import__(module_name, fromlist=["verify_profile_backup_connection"])
                        if owner_id == "RiskPolicyStore":
                            validation = module.verify_profile_backup_connection(db)
                        else:
                            validation = module.verify_profile_backup_connection_v2(
                                db, deadline_monotonic=peer_deadline, batch_size=128, max_rows=100000,
                            )
                    except Exception as exc:
                        code = None
                        if (owner_id == "RiskPolicyStore" and type(exc) is ValueError
                                and len(exc.args) == 1 and type(exc.args[0]) is str
                                and exc.args[0] in _V4_PEER_FAILURE_CODES[owner_id]):
                            code = exc.args[0]
                        elif owner_id != "RiskPolicyStore":
                            code = getattr(exc, "code", None)
                        if type(code) is str and code in _V4_PEER_FAILURE_CODES[owner_id]:
                            validation = _normalized_peer_result(validator_id, "FAIL", code)
                        else:
                            validation = _normalized_peer_result(
                                validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED",
                            )
                    if not _v4_peer_validation_shape(owner_id, validation):
                        validation = _normalized_peer_result(
                            validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED",
                        )
                        peers.append({"owner_id": owner_id, "validation": validation})
                        break
                    peers.append({"owner_id": owner_id, "validation": validation})
                    if (validation["result"] == "FAIL"
                            or validation.get("detail_code") == "PROFILE_BACKUP_OBJECT_UNVERIFIED"):
                        break

            if any(item["validation"].get("result") == "FAIL" for item in peers):
                result, detail = "FAIL", "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
            elif not lock_gates_pass:
                if (owner.get("result") == "FAIL"
                        or type(nested_schema) is dict and nested_schema.get("result") == "FAIL"
                        or type(nested_row) is dict and nested_row.get("result") == "FAIL"):
                    result = "FAIL"
                    detail = (owner.get("detail_code") or (nested_schema or {}).get("detail_code")
                              or (nested_row or {}).get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED")
                else:
                    result = "UNVERIFIED"
                    detail = owner.get("detail_code") or nested.get("database_scope_detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            elif len(peers) != len(_V4_PEER_SPECS) or any(item["validation"]["result"] != "PASS" for item in peers):
                result = "UNVERIFIED"
                detail = next((item["validation"].get("detail_code") for item in peers
                               if item["validation"]["result"] == "UNVERIFIED"), "PROFILE_BACKUP_OBJECT_UNVERIFIED")
            else:
                result, detail = "PASS", None
            return _v4_sqlite_owner_record(
                quick, result, detail, owner_validation=owner,
                peer_namespace_validation=namespace, peer_owner_results=peers,
                database_scope_result="PASS", database_scope_detail_code="SQLITE_SCHEMA_MATCH",
            ), None
    except Exception:
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
        return _v4_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None


def _validate_sqlite_owner_dispatch_v3(
    relative: str, copied_path: Path, deadline: _Deadline
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if relative != "paper-risk.sqlite3":
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING", None, False, False)
        return _v3_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING"), None
    try:
        with closing(_readonly_database(copied_path, deadline, immutable=True)) as db:
            db.execute("BEGIN")
            try:
                rows = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
            except Exception:
                quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
                return _v3_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            complete = len(rows) < 2
            if not (len(rows) == 1 and rows[0] == ("ok",)):
                quick = _v2_sqlite_quick_check("FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED", len(rows), complete, False)
                return _v3_sqlite_owner_record(quick, "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"), None
            quick = _v2_sqlite_quick_check("PASS", None, 1, True, True)
            try:
                from aq_next.persistence.sqlite_schema import verify_registered_owner_schema
                namespace = verify_registered_owner_schema(db, _RISK_CLOSED_NAMESPACE_SCHEMA_ID)
            except Exception:
                namespace = None
            if not _v3_schema_validation_shape(namespace):
                return _v3_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED",
                    peer_namespace_validation=None), None
            if namespace["result"] != "PASS":
                return _v3_sqlite_owner_record(
                    quick, namespace["result"], namespace["detail_code"],
                    peer_namespace_validation=namespace,
                    database_scope_result=namespace["result"],
                    database_scope_detail_code=namespace["detail_code"],
                ), None
            try:
                from aq_next.execution.risk_lock_store import verify_profile_backup_connection_v2
                owner = verify_profile_backup_connection_v2(db)
            except Exception:
                owner = None
            if not _v2_owner_validation_shape(owner, "paper-risk.sqlite3"):
                owner = {
                    "validator_id": "RiskLockStore.backup/2",
                    "result": "UNVERIFIED",
                    "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED",
                    "facts": {
                        "schema": {
                            "validator_id": "SQLiteOwnerSchema/1",
                            "schema_id": "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
                            "result": "PASS", "detail_code": "SQLITE_SCHEMA_MATCH",
                            "facts": {"sqlite_version": namespace["facts"]["sqlite_version"],
                                      "schema_objects_checked": [], "unexpected_owned_objects": [],
                                      "unclassified_objects": [], "owner_scope": "COMPONENT_ONLY",
                                      "database_scope_result": "UNVERIFIED",
                                      "database_scope_detail_code": "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"},
                        },
                        "row_facts": {"result": "NOT_RUN", "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {}},
                        "database_scope_result": "UNVERIFIED",
                        "database_scope_detail_code": "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED",
                    },
                }
            owner_facts = owner.get("facts", {})
            schema_gate = owner_facts.get("schema", {}).get("result") if type(owner_facts.get("schema")) is dict else None
            row_gate = owner_facts.get("row_facts", {}).get("result") if type(owner_facts.get("row_facts")) is dict else None
            peers: list[dict[str, Any]] = []
            if schema_gate == "PASS" and row_gate == "PASS":
                for owner_id, validator_id, module_name in _RISK_PEER_SPECS:
                    try:
                        module = __import__(module_name, fromlist=["verify_profile_backup_connection"])
                        validation = module.verify_profile_backup_connection(db)
                    except (ValueError, ProfileBackupError) as exc:
                        code = exc.code if isinstance(exc, ProfileBackupError) else str(exc)
                        if code not in _RISK_PEER_FAILURE_CODES:
                            validation = _normalized_peer_result(validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED")
                            peers.append({"owner_id": owner_id, "validation": validation})
                            break
                        validation = _normalized_peer_result(validator_id, "FAIL", code)
                    except Exception:
                        validation = _normalized_peer_result(validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED")
                        peers.append({"owner_id": owner_id, "validation": validation})
                        break
                    if not _v3_peer_record_shape(owner_id, validation):
                        validation = _normalized_peer_result(validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED")
                        peers.append({"owner_id": owner_id, "validation": validation})
                        break
                    peers.append({"owner_id": owner_id, "validation": validation})
            if owner.get("result") == "FAIL" or schema_gate == "FAIL" or row_gate == "FAIL":
                result = "FAIL"
                detail = owner.get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            elif schema_gate != "PASS" or row_gate != "PASS":
                result = "UNVERIFIED"
                detail = owner.get("detail_code") or owner_facts.get("database_scope_detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
            elif any(item["validation"].get("result") == "FAIL" for item in peers):
                result, detail = "FAIL", "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
            elif len(peers) != len(_RISK_PEER_SPECS) or any(item["validation"].get("result") != "PASS" for item in peers):
                result = "UNVERIFIED"
                detail = next((item["validation"].get("detail_code") for item in peers
                               if item["validation"].get("result") == "UNVERIFIED" and item["validation"].get("detail_code")),
                              "PROFILE_BACKUP_OBJECT_UNVERIFIED")
            else:
                result, detail = "PASS", None
            record = _v3_sqlite_owner_record(
                quick, result, detail, owner_validation=owner,
                peer_namespace_validation=namespace, peer_owner_results=peers,
                database_scope_result="PASS", database_scope_detail_code="SQLITE_SCHEMA_MATCH",
            )
            db.commit()
            return record, None
    except Exception:
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
        return _v3_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None

def _validate_sqlite_owner_dispatch_v2(
    relative: str, copied_path: Path, deadline: _Deadline
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    """Bounded /2 dispatch for the two owner stores with additive `/2` seams."""
    state = None
    try:
        with closing(_readonly_database(copied_path, deadline, immutable=True)) as db:
            db.execute("BEGIN")
            try:
                rows = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
            except Exception:
                quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
                return _v2_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None
            complete = len(rows) < 2
            single_ok = len(rows) == 1 and rows[0] == ("ok",)
            if not single_ok:
                quick = _v2_sqlite_quick_check(
                    "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED", len(rows), complete, False
                )
                return _v2_sqlite_owner_record(
                    quick, "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
                ), None
            quick = _v2_sqlite_quick_check("PASS", None, 1, True, True)

            owner_validation = None
            peers: list[dict[str, Any]] = []
            try:
                if relative == "paper-session.sqlite3":
                    from aq_next.paper_session import verify_profile_backup_connection_v2

                    owner_validation = verify_profile_backup_connection_v2(db)
                elif relative == "paper-risk.sqlite3":
                    from aq_next.execution.risk_lock_store import verify_profile_backup_connection_v2

                    owner_validation = verify_profile_backup_connection_v2(db)
                else:
                    return _v2_sqlite_owner_record(
                        quick, "UNVERIFIED", "PROFILE_BACKUP_VALIDATOR_MISSING"
                    ), None
            except Exception:
                return _v2_sqlite_owner_record(
                    quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                ), None

            if not _v2_owner_validation_shape(owner_validation, relative):
                return _v2_sqlite_owner_record(
                    quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                ), None

            if relative == "paper-risk.sqlite3" and _owner_v2_gates_pass(owner_validation):
                for owner_id, validator_id, module_name in _RISK_PEER_SPECS:
                    try:
                        module = __import__(module_name, fromlist=["verify_profile_backup_connection"])
                        validation = module.verify_profile_backup_connection(db)
                    except (ValueError, ProfileBackupError) as exc:
                        code = exc.code if isinstance(exc, ProfileBackupError) else str(exc)
                        if code not in _RISK_PEER_FAILURE_CODES:
                            validation = _normalized_peer_result(
                                validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                            )
                            peers.append({"owner_id": owner_id, "validation": validation})
                            break
                        validation = _normalized_peer_result(validator_id, "FAIL", code)
                    except Exception:
                        validation = _normalized_peer_result(
                            validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                        )
                        peers.append({"owner_id": owner_id, "validation": validation})
                        break
                    if (
                        type(validation) is not dict
                        or validation.get("validator_id") != validator_id
                        or validation.get("result") not in ("PASS", "FAIL", "UNVERIFIED")
                    ):
                        validation = _normalized_peer_result(
                            validator_id, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                        )
                        peers.append({"owner_id": owner_id, "validation": validation})
                        break
                    peers.append({"owner_id": owner_id, "validation": validation})

            statuses = [owner_validation.get("result")]
            statuses.extend(item["validation"].get("result") for item in peers)
            if any(status == "FAIL" for status in statuses):
                result = "FAIL"
                detail_code = (
                    "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
                    if any(item["validation"].get("result") == "FAIL" for item in peers)
                    else owner_validation.get("detail_code") or "PROFILE_BACKUP_OBJECT_UNVERIFIED"
                )
            else:
                owner_facts = owner_validation.get("facts", {})
                scope = owner_facts.get("database_scope_result")
                schema = owner_facts.get("schema", {})
                row_facts = owner_facts.get("row_facts", {})
                peers_complete = relative != "paper-risk.sqlite3" or (
                    len(peers) == len(_RISK_PEER_SPECS)
                    and all(item["validation"].get("result") == "PASS" for item in peers)
                )
                if (
                    owner_validation.get("result") == "PASS"
                    and schema.get("result") == "PASS"
                    and row_facts.get("result") == "PASS"
                    and scope == "PASS"
                    and peers_complete
                ):
                    result, detail_code = "PASS", None
                else:
                    result = "UNVERIFIED"
                    detail_code = (
                        owner_validation.get("detail_code")
                        or owner_facts.get("database_scope_detail_code")
                        or "PROFILE_BACKUP_RISK_COMPONENT_UNVERIFIED"
                    )
            db.commit()
            record = _v2_sqlite_owner_record(quick, result, detail_code, owner_validation, peers)
            if relative == "paper-session.sqlite3" and owner_validation.get("result") == "PASS":
                row_facts = owner_validation["facts"]["row_facts"]["facts"]
                state = {key: row_facts[key] for key in ("account_id",) if key in row_facts}
            return record, state
    except Exception:
        quick = _v2_sqlite_quick_check("UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED", None, False, False)
        return _v2_sqlite_owner_record(quick, "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"), None


def _validate_sqlite_copy_for_manifest(
    relative: str, copied_path: Path, deadline: _Deadline, context: dict[str, Any], manifest_schema: str
) -> tuple[dict[str, Any], dict[str, Any] | None]:
    if (
        manifest_schema == MANIFEST_SCHEMA_V8
        and _profile_auxiliary_backup.optional_sqlite_class(relative) is not None
    ):
        try:
            return _profile_auxiliary_backup.validate_optional_sqlite(
                copied_path, relative,
            ), None
        except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
            raise ProfileBackupError(exc.code) from exc
    if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8} and relative == "import_views.sqlite3":
        # The V5 composite below checks a small, bounded index prefix before it
        # calls the original owner, whose local verifier currently materializes
        # every row. Do not invoke that unbounded read on this early pass.
        return {
            "validator_id": _V5_IMPORT_VIEW_VALIDATOR,
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_IMPORT_CLOSURE_PENDING",
        }, None
    if manifest_schema == MANIFEST_SCHEMA_V8 and relative == "paper-risk.sqlite3":
        return _validate_sqlite_owner_dispatch_v8(
            relative, copied_path, deadline,
            archived_sqlite_version=context.get("archived_risk_sqlite_version"),
        )
    if manifest_schema in {MANIFEST_SCHEMA_V4, MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        if relative == "paper-risk.sqlite3":
            return _validate_sqlite_owner_dispatch_v4(relative, copied_path, deadline)
        if relative == "paper-session.sqlite3":
            return _validate_sqlite_owner_dispatch_v2(relative, copied_path, deadline)
    if manifest_schema == MANIFEST_SCHEMA_V3:
        if relative == "paper-risk.sqlite3":
            return _validate_sqlite_owner_dispatch_v3(relative, copied_path, deadline)
        if relative == "paper-session.sqlite3":
            return _validate_sqlite_owner_dispatch_v2(relative, copied_path, deadline)
    if manifest_schema == MANIFEST_SCHEMA_V2 and relative in _V2_OWNER_SQLITE_RELATIVES:
        return _validate_sqlite_owner_dispatch_v2(relative, copied_path, deadline)
    return _validate_sqlite_copy(
        relative, copied_path, deadline, context, manifest_schema=manifest_schema,
    )


def _budget_reference_api_unavailable(exc: Exception) -> bool:
    code = getattr(exc, "code", None)
    return code in {
        "BUDGET_PROFILE_BACKUP_OWNER_NOT_INITIALIZED",
        "BUDGET_PROFILE_BACKUP_OWNER_EMPTY",
        "BUDGET_PROFILE_BACKUP_SCHEMA_UNVERIFIED",
    }


def _budget_v8_owner_validation(
    db: sqlite3.Connection,
    context: dict[str, Any],
    *,
    manifest_schema: str | None,
) -> dict[str, Any]:
    from aq_next.providers.budgeted import (
        BudgetStore,
        verify_profile_backup_connection,
    )

    if manifest_schema != MANIFEST_SCHEMA_V8:
        return verify_profile_backup_connection(db)

    lease = context.get("profile_lease")
    snapshot_cut = context.get("snapshot_cut")
    source = context.get("source_profile")
    cut = context.get("cut")
    current_path = context.get("current_sqlite_path")
    is_live = type(lease) is ProfileLease and snapshot_cut is not None
    if is_live:
        profile = context.get("profile")
        ledger_state = context.get("ledger_state")
        expected_account_id = (
            getattr(profile, "account_id", None)
            or (ledger_state.get("account_id") if type(ledger_state) is dict else None)
        )
        identity = _v8_source_root_identity(lease)
        generation = getattr(snapshot_cut, "generation", None)
    else:
        expected_account_id = source.get("account_id") if type(source) is dict else None
        identity = source.get("root_identity") if type(source) is dict else None
        generation = cut.get("lease_cut_generation") if type(cut) is dict else None
    if (
        type(expected_account_id) is not str or not expected_account_id
        or not isinstance(current_path, Path)
        or type(generation) is not int or type(generation) is bool
    ):
        return {
            "validator_id": "BudgetStore.backup_connection/1",
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_BUDGET_REFERENCE_CONTEXT_UNAVAILABLE",
            "facts": {},
        }

    try:
        if is_live:
            root = Path(lease.profile_root).resolve(strict=True)
            source_path = root / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
            store = BudgetStore.open_existing_read_only(
                source_path, profile_lease=lease, allow_missing=True,
            )
            facts = store.capture_profile_backup_v8_reference_facts(
                snapshot_cut=snapshot_cut,
                expected_account_id=expected_account_id,
            )
            expected_binding = BudgetStore.profile_binding_hash_for_path(source_path)
            copied_facts = BudgetStore.recompute_profile_backup_v8_reference_facts(
                cold_owned_path=current_path,
                expected_account_id=expected_account_id,
                source_root_identity=identity,
                profile_lease_generation=generation,
            )
            if (
                not _budget_v8_reference_facts_valid(
                    facts,
                    expected_account_id=expected_account_id,
                    source_root_identity=identity,
                    profile_lease_generation=generation,
                    expected_store_binding_sha256=expected_binding,
                )
                or not _budget_v8_reference_facts_valid(
                    copied_facts,
                    expected_account_id=expected_account_id,
                    source_root_identity=identity,
                    profile_lease_generation=generation,
                    expected_owner_row=facts.get("owner_row") if type(facts) is dict else None,
                    expected_store_binding_sha256=expected_binding,
                )
                or _canonical(copied_facts) != _canonical(facts)
            ):
                raise ProfileBackupError(
                    "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_MISMATCH"
                )
        else:
            facts = BudgetStore.recompute_profile_backup_v8_reference_facts(
                cold_owned_path=current_path,
                expected_account_id=expected_account_id,
                source_root_identity=identity,
                profile_lease_generation=generation,
            )
            supplied_rows = context.get("owner_cut_rows")
            supplied_row = next((
                row for row in supplied_rows
                if type(row) is dict and row.get("owner_id") == "BudgetStore"
            ), None) if type(supplied_rows) is list else None
            if not _budget_v8_reference_facts_valid(
                facts,
                expected_account_id=expected_account_id,
                source_root_identity=identity,
                profile_lease_generation=generation,
                expected_owner_row=supplied_row,
            ):
                raise ProfileBackupError(
                    "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_MISMATCH"
                )

        owner_validation = verify_profile_backup_connection(
            db,
            expected_profile_binding_hash=facts["owner_head"][
                "store_profile_binding_sha256"
            ],
        )
        owner_facts = owner_validation.get("facts")
        if (
            owner_validation.get("validator_id") != "BudgetStore.backup_connection/1"
            or owner_validation.get("result") != "PASS"
            or type(owner_facts) is not dict
            or owner_facts.get("schema_result") != "PASS"
            or owner_facts.get("row_integrity_result") != "PASS"
            or owner_facts.get("profile_binding_result") != "PASS"
        ):
            raise ProfileBackupError("PROFILE_BACKUP_BUDGET_OWNER_VALIDATION_FAILED")
        context["budget_v8_reference_facts"] = facts
        return owner_validation
    except Exception as exc:
        context.pop("budget_v8_reference_facts", None)
        if _budget_reference_api_unavailable(exc):
            owner_validation = verify_profile_backup_connection(db)
            if owner_validation.get("result") == "PASS":
                return {
                    **owner_validation,
                    "result": "UNVERIFIED",
                    "detail_code": "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_UNAVAILABLE",
                }
            return owner_validation
        if isinstance(exc, ProfileBackupError):
            raise
        raise ProfileBackupError(
            "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_INVALID"
        ) from exc


def _owner_sqlite_validator(
    relative: str,
    context: dict[str, Any] | None = None,
    *,
    manifest_schema: str | None = None,
):
    context = context or {}
    if relative == "paper-risk.sqlite3":
        from aq_next.execution.risk_lock_store import verify_profile_backup_connection as verify_locks
        from aq_next.execution.risk_event_stream import verify_profile_backup_connection as verify_events
        from aq_next.execution.daily_nav_snapshot import verify_profile_backup_connection as verify_nav
        from aq_next.execution.round_quota_ledger import verify_profile_backup_connection as verify_quota
        from aq_next.execution.risk_policy_store import verify_profile_backup_connection as verify_policy

        def verify_risk(db):
            lock_facts = verify_locks(db)
            if lock_facts.get("result") == "PASS":
                # The owner verifier establishes its event facts and the
                # checked constraint/trigger families, but does not prove
                # absence of all additional core or optional-safety schema
                # objects. Keep those facts while withholding whole-schema
                # qualification until an exact DDL verifier is available.
                lock_facts = {
                    "validator_id": lock_facts.get("validator_id", "RiskLockStore.event_facts/1"),
                    "result": "UNVERIFIED",
                    "detail_code": "PROFILE_BACKUP_RISK_LOCK_EXACT_SCHEMA_NOT_QUALIFIED",
                    "facts": {
                        "event_facts_result": "PASS",
                        "event_facts": lock_facts.get("facts", {}),
                        "schema_qualification": "UNVERIFIED",
                        "schema_scope": "checked event facts and constraint families; exact core/optional DDL and absence of extra indexes/triggers are not proven",
                    },
                }
            parts = [verify_policy(db), lock_facts, verify_events(db), verify_nav(db), verify_quota(db)]
            if any(item["result"] == "FAIL" for item in parts):
                raise ProfileBackupError("PROFILE_BACKUP_RISK_VALIDATION_FAILED")
            status = "UNVERIFIED" if any(item["result"] == "UNVERIFIED" for item in parts) else "PASS"
            return {"validator_id": "risk-owner-readonly-validators/1", "result": status,
                    "detail_code": "PROFILE_BACKUP_RISK_COMPONENT_UNVERIFIED" if status == "UNVERIFIED" else None,
                    "facts": {"components": parts}}
        return verify_risk
    if relative == "research-graph-records.sqlite3":
        from aq_next.research.graph_records import verify_profile_backup_connection
        return lambda db: verify_profile_backup_connection(db)
    if relative == "research-knowledge.sqlite3":
        from aq_next.persistence.knowledge import verify_profile_backup_connection
        return lambda db: verify_profile_backup_connection(db)
    if relative == "strategy-workspace.sqlite3":
        from aq_next.strategy_workspace import verify_profile_backup_connection
        reference_context = _strategy_workspace_archive_reference_context(context)
        return lambda db: verify_profile_backup_connection(
            db, profile_root=context.get("profile_root"), reference_context=reference_context
        )
    if relative == "research-team-records.sqlite3":
        from aq_next.research.team_records import verify_profile_backup_connection
        return lambda db: verify_profile_backup_connection(db)
    if relative.startswith("backtest/") and relative.endswith("/history-cache.sqlite3"):
        from aq_next.backtest_runner import verify_profile_backup_history_cache
        return lambda db: verify_profile_backup_history_cache(db)
    if relative == "imports/.snapshot-store.sqlite3":
        from aq_next.data.snapshots import verify_profile_backup_snapshot_store
        return lambda db: verify_profile_backup_snapshot_store(db)
    if relative == "paper-scheduler.sqlite3":
        if context.get("scheduler_anchor_bytes") is not None:
            from aq_next.paper_scheduler import (
                PaperScheduler,
                verify_profile_backup_captured_connection,
            )

            profile = context.get("profile")
            anchor_bytes = context["scheduler_anchor_bytes"]
            if manifest_schema == MANIFEST_SCHEMA_V8:
                profile_lease = context.get("profile_lease")
                if type(profile_lease) is ProfileLease:
                    return lambda db: PaperScheduler.verify_profile_backup_captured_connection_for_lease(
                        db,
                        profile_lease=profile_lease,
                        anchor_bytes=anchor_bytes,
                    )

                def verify_cold_scheduler_owner(_db):
                    source = context.get("source_profile")
                    owner_rows = context.get("owner_cut_rows")
                    source_row = next((
                        row for row in owner_rows
                        if type(row) is dict and row.get("owner_id") == "PaperScheduler"
                    ), None) if type(owner_rows) is list else None
                    if (
                        type(source) is not dict
                        or type(source.get("account_id")) is not str
                        or type(source_row) is not dict
                    ):
                        return {
                            "validator_id": "PaperScheduler._verify_db+anchor/1",
                            "result": "UNVERIFIED",
                            "detail_code": "PROFILE_BACKUP_SCHEDULER_SOURCE_ROW_UNAVAILABLE",
                        }
                    try:
                        owned_path = Path(context["bundle_root"]) / PaperScheduler.FILE_NAME
                        projection = PaperScheduler.read_profile_backup_v8_successor_semantic_projection(
                            owned_path=owned_path,
                            expected_account_id=source["account_id"],
                        )
                        if projection.get("owner_row") != source_row:
                            return {
                                "validator_id": "PaperScheduler._verify_db+anchor/1",
                                "result": "FAIL",
                                "detail_code": "PROFILE_BACKUP_SCHEDULER_OWNER_ROW_MISMATCH",
                            }
                        metadata = projection.get("metadata")
                        state = projection.get("current_state")
                        if (
                            type(metadata) is not dict
                            or type(metadata.get("profile_binding")) is not str
                            or type(state) is not dict
                            or type(state.get("schedule_id")) is not str
                        ):
                            raise ProfileBackupError(
                                "PROFILE_BACKUP_SCHEDULER_COLD_FACTS_INVALID",
                            )
                        return {
                            "validator_id": "PaperScheduler._verify_db+anchor/1",
                            "result": "HASH_MATCH_ONLY",
                            "detail_code": None,
                            "facts": {
                                "profile_binding": metadata["profile_binding"],
                                "schedule_id": state["schedule_id"],
                            },
                        }
                    except Exception as exc:
                        code = getattr(exc, "code", None)
                        return {
                            "validator_id": "PaperScheduler._verify_db+anchor/1",
                            "result": "FAIL",
                            "detail_code": code if type(code) is str else (
                                "PROFILE_BACKUP_SCHEDULER_COLD_RECOMPUTE_FAILED"
                            ),
                        }

                return verify_cold_scheduler_owner
            expected_binding = (
                context.get("source_profile_binding")
                or (profile.profile_binding if profile is not None else None)
            )
            if type(expected_binding) is not str:
                return lambda _db: {
                    "validator_id": "PaperScheduler._verify_db+anchor/1",
                    "result": "UNVERIFIED",
                    "detail_code": "PROFILE_BACKUP_SCHEDULER_PROFILE_BINDING_UNAVAILABLE",
                }
            return lambda db: verify_profile_backup_captured_connection(
                db, expected_profile_binding=expected_binding, anchor_bytes=anchor_bytes
            )
        from aq_next.paper_scheduler import verify_profile_backup_connection

        return lambda db: verify_profile_backup_connection(
            db, profile_root=context["profile_root"], profile_lease=context["profile_lease"]
        )
    if relative == "paper-session.sqlite3":
        from aq_next.paper_session import verify_profile_backup_connection
        return lambda db: verify_profile_backup_connection(db)
    if relative == "model-budget.sqlite3":
        from aq_next.providers.budgeted import verify_profile_backup_connection

        if manifest_schema == MANIFEST_SCHEMA_V8:
            return lambda db: _budget_v8_owner_validation(
                db, context, manifest_schema=manifest_schema,
            )
        return lambda db: verify_profile_backup_connection(db)
    if relative == "import_views.sqlite3":
        from aq_next.persistence.import_views import verify_profile_backup_connection
        return lambda db: verify_profile_backup_connection(db)
    return None


def _v5_closure_facts(
    *, owner_local_result: str, schema_result: str, index_row_result: str,
    index_row_count: int | None, content_object_count: int | None,
    matched_view_count: int | None, distinct_referenced_content_count: int | None,
    unreferenced_content_count: int | None, cutoff_validation_result: str,
    revision_graph_result: str, references_sha256: str | None,
) -> dict[str, Any]:
    return {
        "owner_local_result": owner_local_result,
        "schema_result": schema_result,
        "index_row_result": index_row_result,
        "index_row_count": index_row_count,
        "content_object_count": content_object_count,
        "matched_view_count": matched_view_count,
        "distinct_referenced_content_count": distinct_referenced_content_count,
        "unreferenced_content_count": unreferenced_content_count,
        "cutoff_validation_result": cutoff_validation_result,
        "revision_graph_result": revision_graph_result,
        "references_sha256": references_sha256,
    }


def _v5_snapshot_revision_validation(
    result: str, detail_code: str | None = None, facts: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "validator_id": _V5_SNAPSHOT_REVISION_VALIDATOR,
        "result": result,
        "detail_code": detail_code,
        "facts": {} if facts is None else facts,
    }


def _v5_import_view_reference(
    *, view_id: str, content_hash: str, cutoff: str,
    content_sha256: str | None, snapshot_id: str | None,
    revision_id: str | None, supersedes: str | None,
    result: str,
) -> dict[str, Any]:
    return {
        "source_object": "import_views.sqlite3",
        "target_object": f"imports/{content_hash}.json",
        "relation": (
            f"ImportViewIndex.view_id={view_id} references "
            "SnapshotStore.content_hash+cutoff/1"
        ),
        "compared": {
            "view_id": view_id,
            "content_hash": content_hash,
            "cutoff": cutoff,
            "content_sha256": content_sha256,
            "snapshot_id": snapshot_id,
            "revision_id": revision_id,
            "supersedes": supersedes,
        },
        "validator_id": _V5_IMPORT_VIEW_REFERENCE_VALIDATOR,
        "result": result,
    }


def _v5_safe_copied_json(
    bundle_root: Path, relative: str, record: dict[str, Any], deadline: _Deadline,
) -> tuple[bytes | None, str | None, int | None]:
    """Read a declared copied SnapshotStore JSON object without following links."""
    pure = PurePosixPath(relative)
    if (
        pure.is_absolute() or pure.as_posix() != relative or ".." in pure.parts
        or "\\" in relative or not relative.startswith("imports/")
        or len(pure.parts) != 2 or pure.suffix != ".json"
        or _CONTENT_ID.fullmatch(pure.name[:-5]) is None
    ):
        return None, "PROFILE_BACKUP_PATH_ESCAPE", None
    if (
        record.get("class_id") != "IMMUTABLE_IMPORT_PAYLOAD"
        or record.get("format_id") != "CONTENT_ADDRESSED_JSON"
        or record.get("capture_method") != "EXACT_BYTES"
        or type(record.get("artifact_bytes")) is not int
        or type(record.get("artifact_bytes")) is bool
        or record.get("artifact_bytes") < 0
        or type(record.get("artifact_sha256")) is not str
        or _SHA256.fullmatch(record.get("artifact_sha256", "")) is None
    ):
        return None, "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED", None
    path = bundle_root.joinpath(*pure.parts)
    try:
        assert_owned_directory(bundle_root)
        info = _bundle_entry_metadata(path)
        if info is None:
            return None, "PROFILE_BACKUP_IMPORT_CONTENT_MISSING", None
        # Resolve only after lstat/path guards have excluded a link or reparse
        # point. The exact bytes are still read only from within this bundle.
        if not path.resolve(strict=True).is_relative_to(bundle_root.resolve(strict=True)):
            return None, "PROFILE_BACKUP_PATH_ESCAPE", None
        raw, _ = _json_file(path, deadline)
    except ProfileBackupError as exc:
        if exc.code == "PROFILE_BACKUP_TIMEOUT":
            raise
        if exc.code == "PROFILE_BACKUP_OBJECT_MISSING_OR_UNSAFE":
            return None, "PROFILE_BACKUP_BUNDLE_UNSAFE", None
        if exc.code == "PROFILE_BACKUP_PUBLIC_OBJECT_SIZE_INVALID":
            return None, "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED", None
        raise
    except (OSError, PathGuardError):
        return None, "PROFILE_BACKUP_BUNDLE_UNSAFE", None
    actual_sha = _sha256_bytes(raw)
    if (
        actual_sha != pure.name[:-5]
        or actual_sha != record.get("artifact_sha256")
        or len(raw) != record.get("artifact_bytes")
    ):
        return None, "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH", len(raw)
    return raw, None, len(raw)


def _v5_parse_snapshot_bytes(raw: bytes, *, cutoff: datetime, stored_path: Path):
    """Call the original pure parser directly; never construct a SnapshotStore."""
    from aq_next.data.snapshots import SnapshotStore

    # SnapshotStore._parse_snapshot currently has no `self` reads and performs
    # no filesystem/SQLite/network access. Tests pin that property. Passing
    # None is deliberate: a future instance dependency fails closed rather
    # than fabricating a Store or acquiring a second profile lease.
    return SnapshotStore._parse_snapshot(
        None,
        raw,
        knowledge_cutoff=cutoff,
        selected_path=None,
        synthetic=False,
        source_origin=None,
        stored_path=stored_path,
    )


def _v5_import_view_owner_preflight(db: sqlite3.Connection, deadline: _Deadline) -> str | None:
    """Bound row count and cell/schema bytes before the frozen owner's fetchall."""
    try:
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _V5_MAX_IMPORT_VIEW_ROW_BYTES)
    except (AttributeError, sqlite3.Error):
        return "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"

    try:
        # Read at most two schema rows. The connection length limit bounds the
        # SQL text, so a large sqlite_master.sql value cannot reach Python.
        schema_objects = db.execute(
            "SELECT type,name,sql FROM sqlite_master "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name LIMIT 2"
        ).fetchmany(2)
    except sqlite3.Error:
        deadline.check()
        return "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
    if len(schema_objects) > 1:
        return "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"
    if not schema_objects:
        return None  # The original owner reports an uninitialized empty database.
    schema_type, schema_name, schema_sql = schema_objects[0]
    if (
        schema_type != "table" or schema_name != "import_views"
        or type(schema_sql) is not str or "VIRTUAL TABLE" in schema_sql.upper()
    ):
        return "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"

    try:
        rows = db.execute(
            "SELECT 1 FROM import_views LIMIT ?",
            (_V5_MAX_IMPORT_VIEW_ROWS + 1,),
        ).fetchmany(_V5_MAX_IMPORT_VIEW_ROWS + 1)
    except sqlite3.Error as exc:
        deadline.check()
        return None  # Missing/unsupported table is adjudicated by the original owner.
    if len(rows) > _V5_MAX_IMPORT_VIEW_ROWS:
        return "PROFILE_BACKUP_IMPORT_VIEW_RESOURCE_LIMIT"

    try:
        fields = db.execute(
            "SELECT typeof(view_id),length(CAST(view_id AS BLOB)),"
            "typeof(content_hash),length(CAST(content_hash AS BLOB)),"
            "typeof(cutoff),length(CAST(cutoff AS BLOB)) "
            "FROM import_views LIMIT ?",
            (_V5_MAX_IMPORT_VIEW_ROWS,),
        ).fetchmany(_V5_MAX_IMPORT_VIEW_ROWS)
    except sqlite3.Error as exc:
        deadline.check()
        if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_TOOBIG:
            return "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
        return None  # The original owner handles other stable schema/row errors.
    for row in fields:
        deadline.check()
        if (
            len(row) != 6
            or (row[0], row[2], row[4]) != ("text", "text", "text")
            or any(type(size) is not int or size < 0 or size > 64 for size in (row[1], row[3], row[5]))
        ):
            return "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"

    try:
        quick_check = [tuple(row) for row in db.execute("PRAGMA quick_check").fetchmany(2)]
    except sqlite3.Error as exc:
        deadline.check()
        if getattr(exc, "sqlite_errorcode", None) == sqlite3.SQLITE_TOOBIG:
            return "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
        return "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
    if quick_check != [("ok",)]:
        return "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
    return None


def _snapshot_import_context_validator(
    relative: str, object_path: Path, context: dict[str, Any], deadline: _Deadline,
) -> dict[str, Any]:
    """Validate a context only against declared, hash-checked copied snapshots."""
    from aq_next.data.snapshots import SnapshotImportError, validate_snapshot_import_context

    try:
        raw, _ = _json_file(object_path, deadline)
        declared = context.get("declared_objects")
        if type(declared) is not list:
            raise ProfileBackupError("PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED")

        def read_snapshot(source_relative: str) -> bytes | None:
            matches = [item for item in declared if type(item) is dict
                       and item.get("relative_path") == source_relative]
            if len(matches) != 1:
                return None
            copied, error, _size = _v5_safe_copied_json(
                context["bundle_root"], source_relative, matches[0], deadline,
            )
            if error is not None:
                raise ProfileBackupError(error)
            return copied

        facts = validate_snapshot_import_context(
            relative_path=relative, raw_bytes=raw, read_snapshot=read_snapshot,
        )
        return {"validator_id": "SnapshotStore.import_context/1", "result": "PASS",
                "facts": {**facts, "execution_authority": False}}
    except (SnapshotImportError, ProfileBackupError) as exc:
        if exc.code == "PROFILE_BACKUP_TIMEOUT":
            raise
        return {"validator_id": "SnapshotStore.import_context/1", "result": "FAIL",
                "detail_code": exc.code}


def _v5_build_import_view_closure(
    bundle_root: Path,
    records: list[dict[str, Any]],
    deadline: _Deadline,
    *,
    manifest_schema: str = MANIFEST_SCHEMA_V5,
) -> dict[str, Any]:
    """Recompute import-view links and SnapshotStore revisions from copied bytes."""
    from aq_next.data import snapshots as snapshot_owner
    from aq_next.data.snapshots import SnapshotImportError
    from aq_next.persistence.import_views import view_id as original_view_id

    issues: list[str] = []
    references: list[dict[str, Any]] = []
    content_items: dict[str, dict[str, Any]] = {}
    content_records: dict[str, dict[str, Any]] = {}
    duplicate_content_path = False
    content_item_shape_invalid = False
    for item in records:
        deadline.check()
        if type(item) is not dict or type(item.get("relative_path")) is not str:
            continue
        relative = item["relative_path"]
        if relative.startswith("imports/import_contexts/"):
            # The original SnapshotStore context validator owns these V8
            # records; they must never become revision payload candidates.
            continue
        if item.get("class_id") in {
            "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
        }:
            # V7's strict cold-copy consumer owns this namespace; it must not
            # be reinterpreted by the V5 SnapshotStore closure.
            continue
        if not relative.startswith("imports/") or not relative.endswith(".json"):
            continue
        if _classify(relative, set()) != ("IMMUTABLE_IMPORT_PAYLOAD", "CONTENT_ADDRESSED_JSON"):
            continue
        if relative in content_items:
            duplicate_content_path = True
            continue
        content_items[relative] = item
        if (
            item.get("class_id") != "IMMUTABLE_IMPORT_PAYLOAD"
            or item.get("format_id") != "CONTENT_ADDRESSED_JSON"
            or item.get("capture_method") != "EXACT_BYTES"
            or type(item.get("artifact_bytes")) is not int
            or type(item.get("artifact_bytes")) is bool
            or item.get("artifact_bytes") < 0
            or type(item.get("artifact_sha256")) is not str
            or _SHA256.fullmatch(item.get("artifact_sha256", "")) is None
        ):
            content_item_shape_invalid = True
            continue
        content_records[relative] = item

    index_item = next((
        item for item in records
        if type(item) is dict and item.get("relative_path") == "import_views.sqlite3"
    ), None)
    index_owner_result = "UNVERIFIED"
    schema_result = "UNVERIFIED"
    index_row_result = "UNVERIFIED"
    index_detail = "PROFILE_BACKUP_IMPORT_VIEW_OWNER_UNVERIFIED"
    index_rows: list[tuple[str, str, str]] = []

    if index_item is not None:
        index_path = bundle_root / "import_views.sqlite3"
        try:
            assert_owned_directory(bundle_root)
            info = _bundle_entry_metadata(index_path)
            if info is None or not index_path.resolve(strict=True).is_relative_to(bundle_root.resolve(strict=True)):
                index_detail = "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"
                index_owner_result = "FAIL"
            elif (
                type(index_item.get("artifact_bytes")) is not int
                or type(index_item.get("artifact_bytes")) is bool
                or type(index_item.get("artifact_sha256")) is not str
                or _SHA256.fullmatch(index_item.get("artifact_sha256", "")) is None
            ):
                index_detail = "PROFILE_BACKUP_IMPORT_VIEW_OWNER_UNVERIFIED"
            else:
                size, digest = _sha256_file(index_path, deadline)
                if size != index_item.get("artifact_bytes") or digest != index_item.get("artifact_sha256"):
                    index_detail = "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"
                    index_owner_result = "FAIL"
                else:
                    with closing(_readonly_database(index_path, deadline, immutable=True)) as db:
                        db.execute("BEGIN")
                        owner = None
                        preflight_detail = _v5_import_view_owner_preflight(db, deadline)
                        if preflight_detail == "PROFILE_BACKUP_IMPORT_VIEW_RESOURCE_LIMIT":
                            index_detail = preflight_detail
                            index_owner_result = "UNVERIFIED"
                            schema_result = "UNVERIFIED"
                            index_row_result = "UNVERIFIED"
                        elif preflight_detail == "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED":
                            index_detail = preflight_detail
                            index_owner_result = "UNVERIFIED"
                            schema_result = "UNVERIFIED"
                            index_row_result = "UNVERIFIED"
                        elif preflight_detail == "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID":
                            index_detail = preflight_detail
                            index_owner_result = "FAIL"
                            schema_result = "FAIL"
                        elif preflight_detail == "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID":
                            index_detail = preflight_detail
                            index_owner_result = "FAIL"
                            index_row_result = "FAIL"
                        elif preflight_detail == "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED":
                            index_detail = preflight_detail
                            index_owner_result = "FAIL"
                            schema_result = "FAIL"
                        else:
                            try:
                                from aq_next.persistence.import_views import verify_profile_backup_connection
                                owner = verify_profile_backup_connection(db)
                            except ValueError as exc:
                                code = str(exc)
                                if code == "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID":
                                    index_detail = code
                                    index_owner_result = "FAIL"
                                    index_row_result = "FAIL"
                                elif code == "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID":
                                    index_detail = code
                                    index_owner_result = "FAIL"
                                    schema_result = "FAIL"
                                else:
                                    index_detail = "PROFILE_BACKUP_IMPORT_VIEW_OWNER_UNVERIFIED"
                            except Exception:
                                deadline.check()
                                index_detail = "PROFILE_BACKUP_IMPORT_VIEW_OWNER_UNVERIFIED"
                        if type(owner) is dict:
                            facts = owner.get("facts")
                            if (
                                set(owner) == {"validator_id", "result", "detail_code", "facts"}
                                and owner.get("validator_id") == "ImportViewIndex.backup_connection/1"
                                and owner.get("result") == "UNVERIFIED"
                                and owner.get("detail_code") == "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_CROSS_REFERENCE_PENDING"
                                and type(facts) is dict
                                and set(facts) == {
                                    "schema_result", "index_row_result",
                                    "snapshot_content_cross_reference", "view_count",
                                }
                                and facts.get("schema_result") == "PASS"
                                and facts.get("index_row_result") == "PASS"
                                and facts.get("snapshot_content_cross_reference") == "UNVERIFIED"
                                and type(facts.get("view_count")) is int
                                and type(facts.get("view_count")) is not bool
                                and facts.get("view_count") >= 0
                            ):
                                index_owner_result = owner["result"]
                                schema_result = facts["schema_result"]
                                index_row_result = facts["index_row_result"]
                                index_detail = None
                                cursor = db.execute(
                                    "SELECT view_id,content_hash,cutoff FROM import_views ORDER BY view_id"
                                )
                                while True:
                                    deadline.check()
                                    batch = cursor.fetchmany(128)
                                    if not batch:
                                        break
                                    for row in batch:
                                        deadline.check()
                                        if any(type(value) is not str for value in row):
                                            index_detail = "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
                                            index_owner_result = "FAIL"
                                            index_row_result = "FAIL"
                                            break
                                        key, content_hash, cutoff = row
                                        try:
                                            expected = original_view_id(content_hash, cutoff)
                                        except (TypeError, ValueError):
                                            index_detail = "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
                                            index_owner_result = "FAIL"
                                            index_row_result = "FAIL"
                                            break
                                        if key != expected:
                                            index_detail = "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
                                            index_owner_result = "FAIL"
                                            index_row_result = "FAIL"
                                            break
                                        index_rows.append((key, content_hash, cutoff))
                                    if index_owner_result == "FAIL":
                                        break
                                if (
                                    index_owner_result != "FAIL"
                                    and len(index_rows) != facts["view_count"]
                                ):
                                    index_detail = "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
                                    index_owner_result = "FAIL"
                                    index_row_result = "FAIL"
                            elif owner.get("result") == "UNVERIFIED" and owner.get("detail_code") == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN":
                                index_owner_result = "UNVERIFIED"
                                index_detail = "PROFILE_BACKUP_IMPORT_VIEW_OWNER_UNVERIFIED"
                                if type(facts) is dict and facts.get("schema_result") == "UNVERIFIED":
                                    schema_result = "UNVERIFIED"
                                if type(facts) is dict and facts.get("index_row_result") == "UNVERIFIED":
                                    index_row_result = "UNVERIFIED"
                        db.rollback()
        except ProfileBackupError as exc:
            if exc.code == "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED":
                index_detail = exc.code
                index_owner_result = "FAIL"
                schema_result = "FAIL"
            else:
                raise
        except (OSError, sqlite3.Error, PathGuardError):
            deadline.check()
            index_detail = "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"
            index_owner_result = "FAIL"

    # Rebuild the original SnapshotStore revision map from the complete copied
    # content-addressed object set. No input files outside this bundle are read.
    parsed_by_hash: dict[str, Any] = {}
    revisions: dict[str, tuple[str, str, str | None]] = {}
    content_failure: str | None = None
    content_unknown: str | None = None
    if duplicate_content_path:
        content_failure = "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"
    if content_item_shape_invalid:
        content_unknown = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
    for relative, item in sorted(content_records.items()):
        deadline.check()
        pure = PurePosixPath(relative)
        content_hash = pure.name[:-5]
        raw, error, _size = _v5_safe_copied_json(bundle_root, relative, item, deadline)
        if error is not None:
            if error in {"PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH", "PROFILE_BACKUP_PATH_ESCAPE"}:
                content_failure = (
                    "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH"
                    if error == "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH"
                    else "PROFILE_BACKUP_PATH_ESCAPE"
                )
            elif error == "PROFILE_BACKUP_IMPORT_CONTENT_MISSING":
                content_failure = error
            else:
                content_unknown = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
            continue
        if raw is None:
            content_unknown = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
            continue
        try:
            snapshot = _v5_parse_snapshot_bytes(
                raw,
                cutoff=(
                    snapshot_owner._stored_snapshot_validation_cutoff(raw)
                    if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
                    else snapshot_owner._STORED_VALIDATION_CUTOFF
                ),
                stored_path=bundle_root.joinpath(*pure.parts),
            )
        except ProfileBackupError:
            raise
        except SnapshotImportError:
            content_failure = "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID"
            continue
        except Exception:
            content_unknown = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
            continue
        if (
            snapshot.content_hash != content_hash
            or type(snapshot.snapshot_id) is not str
            or type(snapshot.revision_id) is not str
            or snapshot.supersedes is not None and type(snapshot.supersedes) is not str
            or snapshot.revision_id in revisions
        ):
            content_failure = "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"
            continue
        parsed_by_hash[content_hash] = snapshot
        revisions[snapshot.revision_id] = (content_hash, snapshot.snapshot_id, snapshot.supersedes)

    if content_failure is None and content_unknown is None:
        for revision_id, (_content_hash, snapshot_id, supersedes) in revisions.items():
            if supersedes is not None:
                parent = revisions.get(supersedes)
                if parent is None or parent[1] != snapshot_id:
                    content_failure = "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"
                    break
        if content_failure is None:
            for revision_id in revisions:
                visited: set[str] = set()
                current: str | None = revision_id
                while current is not None:
                    deadline.check()
                    if current in visited or current not in revisions:
                        content_failure = "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"
                        break
                    visited.add(current)
                    current = revisions[current][2]
                if content_failure is not None:
                    break

    graph_items = [
        {
            "content_sha256": content_hash,
            "snapshot_id": snapshot_id,
            "revision_id": revision_id,
            "supersedes": supersedes,
        }
        for revision_id, (content_hash, snapshot_id, supersedes) in sorted(revisions.items())
    ]
    graph_sha256 = _sha256_bytes(_canonical(graph_items)) if content_failure is None and content_unknown is None else None
    revision_graph_result = (
        "FAIL" if content_failure is not None else "UNVERIFIED" if content_unknown is not None else "PASS"
    )
    if content_failure is not None:
        issues.append(content_failure)
    if content_unknown is not None:
        issues.append(content_unknown)
    if index_item is not None and index_detail is not None:
        issues.append(index_detail)

    content_validations: dict[str, dict[str, Any]] = {}
    for relative, item in sorted(content_items.items()):
        content_hash = PurePosixPath(relative).name[:-5]
        if content_failure is not None:
            content_validations[relative] = _v5_snapshot_revision_validation(
                "FAIL", content_failure,
            )
        elif content_unknown is not None:
            content_validations[relative] = _v5_snapshot_revision_validation(
                "UNVERIFIED", content_unknown,
            )
        else:
            snapshot = parsed_by_hash.get(content_hash)
            if snapshot is None:
                content_validations[relative] = _v5_snapshot_revision_validation(
                    "UNVERIFIED", "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED",
                )
            else:
                content_validations[relative] = _v5_snapshot_revision_validation(
                    "PASS", None, {
                        "content_sha256": content_hash,
                        "snapshot_id": snapshot.snapshot_id,
                        "revision_id": snapshot.revision_id,
                        "supersedes": snapshot.supersedes,
                        "revision_graph_sha256": graph_sha256,
                    },
                )

    # V5 cross-references are built from actual copied index rows and actual
    # copied content bytes, never from captured manifest reference claims.
    referenced_hashes = {content_hash for _key, content_hash, _cutoff in index_rows}
    matched_view_count = 0
    cutoff_result = "UNVERIFIED" if index_detail is not None else "PASS"
    if index_detail is None:
        cutoff_result = "PASS"
        for key, content_hash, cutoff_text in index_rows:
            deadline.check()
            view_result = "MATCH"
            view_error: str | None = None
            content_sha: str | None = None
            snapshot_id: str | None = None
            revision_id: str | None = None
            supersedes: str | None = None
            expected_path = f"imports/{content_hash}.json"
            item = content_records.get(expected_path)
            if _SHA256.fullmatch(content_hash) is None or item is None:
                view_result = "MISMATCH"
                view_error = "PROFILE_BACKUP_IMPORT_CONTENT_MISSING"
            elif content_failure is not None:
                view_result = "MISMATCH"
                view_error = content_failure
            elif content_unknown is not None:
                view_result = "UNVERIFIED"
                view_error = content_unknown
            else:
                snapshot = parsed_by_hash.get(content_hash)
                try:
                    cutoff = datetime.fromisoformat(cutoff_text)
                    if cutoff.tzinfo is None or cutoff.utcoffset() is None:
                        raise ValueError("naive cutoff")
                    raw, error, _size = _v5_safe_copied_json(bundle_root, expected_path, item, deadline)
                    if error is not None or raw is None:
                        view_result = "MISMATCH" if error in {
                            "PROFILE_BACKUP_IMPORT_CONTENT_MISSING",
                            "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH",
                        } else "UNVERIFIED"
                        view_error = error or "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
                    else:
                        view_snapshot = _v5_parse_snapshot_bytes(
                            raw, cutoff=cutoff, stored_path=bundle_root / expected_path,
                        )
                        content_sha = view_snapshot.content_hash
                        snapshot_id = view_snapshot.snapshot_id
                        revision_id = view_snapshot.revision_id
                        supersedes = view_snapshot.supersedes
                        if (
                            view_snapshot.content_hash != content_hash
                            or view_snapshot.knowledge_cutoff.isoformat() != cutoff_text
                            or original_view_id(view_snapshot.content_hash, view_snapshot.knowledge_cutoff.isoformat()) != key
                            or snapshot is None
                            or (view_snapshot.snapshot_id, view_snapshot.revision_id, view_snapshot.supersedes)
                            != (snapshot.snapshot_id, snapshot.revision_id, snapshot.supersedes)
                        ):
                            view_result = "MISMATCH"
                            view_error = "PROFILE_BACKUP_IMPORT_VIEW_CUTOFF_MISMATCH"
                    if view_result == "MATCH":
                        content_sha = content_hash
                        if snapshot is not None:
                            snapshot_id = snapshot.snapshot_id
                            revision_id = snapshot.revision_id
                            supersedes = snapshot.supersedes
                except ProfileBackupError:
                    raise
                except SnapshotImportError:
                    view_result = "MISMATCH"
                    view_error = "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID"
                except (TypeError, ValueError, OverflowError):
                    view_result = "MISMATCH"
                    view_error = "PROFILE_BACKUP_IMPORT_VIEW_CUTOFF_MISMATCH"
                except Exception:
                    view_result = "UNVERIFIED"
                    view_error = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
            if view_result == "MATCH":
                matched_view_count += 1
            elif view_result == "MISMATCH":
                cutoff_result = "FAIL"
            elif cutoff_result != "FAIL":
                cutoff_result = "UNVERIFIED"
            reference = _v5_import_view_reference(
                view_id=key, content_hash=content_hash, cutoff=cutoff_text,
                content_sha256=content_sha, snapshot_id=snapshot_id,
                revision_id=revision_id, supersedes=supersedes,
                result=view_result,
            )
            references.append(reference)
            if view_error is not None:
                issues.append(view_error)

    references.sort(key=lambda item: (item["source_object"], item["target_object"], item["relation"]))
    reference_sha = _sha256_bytes(_canonical(references)) if index_detail is None else None
    content_count = len(content_items)
    distinct_referenced_count = len(referenced_hashes)
    unreferenced_count = len(set(PurePosixPath(value).name[:-5] for value in content_items) - referenced_hashes)
    index_row_count: int | None = len(index_rows) if index_detail is None else None
    matched_count: int | None = matched_view_count if index_detail is None else None
    closure_result = "PASS"
    closure_detail: str | None = None
    if index_owner_result == "FAIL":
        closure_result = "FAIL"
        closure_detail = index_detail
    elif index_detail is not None:
        closure_result = "UNVERIFIED"
        closure_detail = index_detail
    elif content_failure is not None:
        closure_result = "FAIL"
        closure_detail = content_failure
    elif content_unknown is not None:
        closure_result = "UNVERIFIED"
        closure_detail = content_unknown
    elif any(item["result"] == "MISMATCH" for item in references):
        closure_result = "FAIL"
        mismatch_codes = {
            "PROFILE_BACKUP_IMPORT_CONTENT_MISSING",
            "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH",
            "PROFILE_BACKUP_IMPORT_VIEW_CUTOFF_MISMATCH",
            "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID",
        }
        closure_detail = next((code for code in sorted(set(issues)) if code in mismatch_codes),
                              "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID")
    elif any(item["result"] == "UNVERIFIED" for item in references):
        closure_result = "UNVERIFIED"
        closure_detail = "PROFILE_BACKUP_IMPORT_CLOSURE_UNVERIFIED"
    elif duplicate_content_path:
        closure_result = "FAIL"
        closure_detail = "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"

    index_validation = None
    if index_item is not None:
        index_validation = {
            "validator_id": _V5_IMPORT_VIEW_VALIDATOR,
            "result": closure_result,
            "detail_code": closure_detail,
            "facts": _v5_closure_facts(
                owner_local_result=index_owner_result,
                schema_result=schema_result,
                index_row_result=index_row_result,
                index_row_count=index_row_count,
                content_object_count=content_count,
                matched_view_count=matched_count,
                distinct_referenced_content_count=(distinct_referenced_count if index_detail is None else None),
                unreferenced_content_count=(unreferenced_count if index_detail is None else None),
                cutoff_validation_result=cutoff_result,
                revision_graph_result=revision_graph_result,
                references_sha256=reference_sha,
            ),
        }

    return {
        "index_validation": index_validation,
        "content_validations": content_validations,
        "references": references,
        "issues": sorted(set(issues)),
        "result": closure_result,
    }


def _object_path(stage: Path, relative: str) -> Path:
    pure = PurePosixPath(relative)
    if pure.is_absolute() or not pure.parts or ".." in pure.parts or "\\" in relative:
        raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
    result = stage.joinpath(*pure.parts)
    result.parent.mkdir(parents=True, exist_ok=True)
    resolved_parent = result.parent.resolve(strict=True)
    stage_resolved = stage.resolve(strict=True)
    if not resolved_parent.is_relative_to(stage_resolved):
        raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
    assert_owned_directory(result.parent)
    return result


def _bundle_entry_metadata(path: Path) -> os.stat_result | None:
    """Inspect one declared bundle path without reading or following it."""
    assert_owned_directory(path.parent)
    try:
        value = path.lstat()
    except FileNotFoundError:
        return None
    if (
        stat.S_ISLNK(value.st_mode) or _is_reparse(value)
        or not stat.S_ISREG(value.st_mode) or value.st_nlink != 1
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OBJECT_MISSING_OR_UNSAFE")
    return value


def _atomic_manifest(stage: Path, payload: bytes, deadline: _Deadline) -> str:
    deadline.check()
    temporary = stage / "manifest.json.tmp"
    final = stage / "manifest.json"
    assert_owned_directory(stage)
    descriptor = os.open(
        temporary,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
        0o600,
    )
    try:
        view = memoryview(payload)
        while view:
            deadline.check()
            written = os.write(descriptor, view)
            if written <= 0:
                raise OSError("manifest write made no progress")
            view = view[written:]
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    deadline.check()
    assert_regular_owned_file(temporary)
    if final.exists():
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_EXISTS")
    os.replace(temporary, final)
    assert_regular_owned_file(final)
    return _sha256_bytes(payload)


def _v8_risk_owner_reference_facts(
    risk_record: object, owner_rows: object,
) -> dict[str, Any] | None:
    """Bind the V8 Risk namespace result to its five original owner rows."""
    if type(risk_record) is not dict or type(owner_rows) is not list:
        return None
    validators = risk_record.get("validator_results")
    if type(validators) is not list:
        return None
    dispatches = [
        item for item in validators
        if type(item) is dict
        and item.get("validator_id") == _SQLITE_OWNER_DISPATCH_V8
    ]
    if (
        len(dispatches) != 1
        or not _v8_dispatch_record_shape(dispatches[0], "paper-risk.sqlite3")
        or dispatches[0].get("result") != "PASS"
    ):
        return None
    namespace = dispatches[0].get("facts", {}).get("peer_namespace_validation")
    if (
        type(namespace) is not dict
        or namespace.get("schema_id") != _RISK_V8_NAMESPACE_SCHEMA_ID
        or namespace.get("result") != "PASS"
    ):
        return None
    states = namespace.get("facts", {}).get("owner_namespace_states")
    if type(states) is not dict or set(states) != set(_PROFILE_BACKUP_V8_RISK_OWNER_IDS):
        return None

    by_owner: dict[str, dict[str, Any]] = {}
    for row in owner_rows:
        if type(row) is not dict:
            continue
        owner_id = row.get("owner_id")
        if owner_id not in _PROFILE_BACKUP_V8_RISK_OWNER_IDS:
            continue
        if owner_id in by_owner:
            return None
        by_owner[owner_id] = row
    if set(by_owner) != set(_PROFILE_BACKUP_V8_RISK_OWNER_IDS):
        return None

    expected_disposition = {
        "PRESENT": "INITIALIZED",
        "SHARED_NAMESPACE_ABSENT": "NOT_INITIALIZED",
    }
    if states.get("RiskPolicyStore") != "PRESENT":
        return None
    for owner_id in _PROFILE_BACKUP_V8_RISK_OWNER_IDS:
        row = by_owner[owner_id]
        state = states.get(owner_id)
        if (
            set(row) != _PROFILE_BACKUP_V8_OWNER_ROW_FIELDS
            or row.get("owned_paths") != ["paper-risk.sqlite3"]
            or row.get("validation_result") != "PASS"
            or type(row.get("schema_id")) is not str
            or not row.get("schema_id")
            or type(row.get("schema_version")) is not int
            or type(row.get("schema_version")) is bool
            or row.get("schema_version") < 1
            or row.get("disposition") != expected_disposition.get(state)
            or type(row.get("head_sha256")) is not str
            or _SHA256.fullmatch(row.get("head_sha256", "")) is None
        ):
            return None
    if by_owner["RiskPolicyStore"].get("disposition") != "INITIALIZED":
        return None

    owner_payloads = [by_owner[owner_id] for owner_id in sorted(_PROFILE_BACKUP_V8_RISK_OWNER_IDS)]
    return {
        "namespace_schema_id": _RISK_V8_NAMESPACE_SCHEMA_ID,
        "owner_ids": sorted(_PROFILE_BACKUP_V8_RISK_OWNER_IDS),
        "owner_rows_sha256": _sha256_bytes(_canonical(owner_payloads)),
        "owner_namespace_states": {
            owner_id: states[owner_id]
            for owner_id in sorted(_PROFILE_BACKUP_V8_RISK_OWNER_IDS)
        },
        "owner_dispositions": {
            owner_id: by_owner[owner_id]["disposition"]
            for owner_id in sorted(_PROFILE_BACKUP_V8_RISK_OWNER_IDS)
        },
        "owner_heads": {
            owner_id: by_owner[owner_id]["head_sha256"]
            for owner_id in sorted(_PROFILE_BACKUP_V8_RISK_OWNER_IDS)
        },
    }


def _validate_cross_references(
    context: dict[str, Any], records: list[dict[str, Any]], issues: list[str],
    manifest_schema: str = MANIFEST_SCHEMA,
) -> list[dict[str, Any]]:
    references: list[dict[str, Any]] = []
    state = context.get("ledger_state")
    profile = context.get("profile")
    config = context.get("configuration")
    assembly = context.get("assembly")
    object_by_path = {record.get("relative_path"): record for record in records}
    if profile is not None and state is not None:
        match = profile.account_id == state.get("account_id")
        references.append({
            "source_object": "paper-profile.json", "target_object": "paper.sqlite3",
            "relation": "profile.account_id=ledger.account_id",
            "compared": {"source": profile.account_id, "target": state.get("account_id")},
            "validator_id": "profile-ledger-account-identity/1",
            "result": "MATCH" if match else "MISMATCH",
        })
        if not match:
            issues.append("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
    if config is not None and state is not None:
        match = config["account_id"] == state.get("account_id") and config["initial_cash"] == state.get("initial_cash")
        references.append({
            "source_object": "paper-account-config.json", "target_object": "paper.sqlite3",
            "relation": "config.account_and_initial_cash=ledger.identity",
            "compared": {"account_match": config["account_id"] == state.get("account_id"),
                         "initial_cash_match": config["initial_cash"] == state.get("initial_cash")},
            "validator_id": "config-ledger-account-identity/1",
            "result": "MATCH" if match else "MISMATCH",
        })
        if not match:
            issues.append("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
    if assembly is not None:
        if state is None or config is None:
            references.append({
                "source_object": "paper-account-assembly.json", "target_object": "paper.sqlite3",
                "relation": "assembly-to-ledger-config", "compared": {},
                "validator_id": "assembly-account-chain/1", "result": "UNVERIFIED",
            })
            issues.append("PROFILE_BACKUP_REFERENCE_UNVERIFIED")
        else:
            match = (
                assembly["account_id"] == state.get("account_id")
                and assembly["initial_cash"] == state.get("initial_cash")
                and assembly["configuration_digest"] == config.get("digest")
            )
            references.append({
                "source_object": "paper-account-assembly.json", "target_object": "paper-account-config.json",
                "relation": "assembly.account_and_config_digest", "compared": {"match": match},
                "validator_id": "assembly-config-account-chain/1",
                "result": "MATCH" if match else "MISMATCH",
            })
            if not match:
                issues.append("PROFILE_BACKUP_ACCOUNT_REFERENCE_MISMATCH")
    session_object = object_by_path.get("paper-session.sqlite3")
    if manifest_schema in {
        MANIFEST_SCHEMA_V2, MANIFEST_SCHEMA_V3, MANIFEST_SCHEMA_V4,
        MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8,
    }:
        session_was_copied = bool(
            type(session_object) is dict
            and session_object.get("capture_method") == "SQLITE_BACKUP_API"
            and type(session_object.get("artifact_bytes")) is int
            and type(session_object.get("artifact_sha256")) is str
            and _SHA256.fullmatch(session_object.get("artifact_sha256", "")) is not None
        )
        if session_was_copied:
            dispatch = next((item for item in session_object.get("validator_results", [])
                             if type(item) is dict and item.get("validator_id") == _SQLITE_OWNER_DISPATCH_V2), None)
            owner_validation = (dispatch or {}).get("facts", {}).get("owner_validation") if type(dispatch) is dict else None
            quick = (dispatch or {}).get("facts", {}).get("sqlite_quick_check") if type(dispatch) is dict else None
            owner_facts = owner_validation.get("facts") if type(owner_validation) is dict else None
            schema_facts = owner_facts.get("schema") if type(owner_facts) is dict else None
            row_facts = owner_facts.get("row_facts") if type(owner_facts) is dict else None
            eligible = bool(
                type(dispatch) is dict
                and _v2_dispatch_record_shape(dispatch, "paper-session.sqlite3")
                and dispatch.get("result") == "PASS"
                and type(quick) is dict and quick.get("result") == "PASS"
                and type(owner_validation) is dict
                and owner_validation.get("validator_id") == "PaperSessionStore.backup/2"
                and owner_validation.get("result") == "PASS"
                and type(schema_facts) is dict and schema_facts.get("result") == "PASS"
                and type(row_facts) is dict and row_facts.get("result") == "PASS"
                and owner_facts.get("database_scope_result") == "PASS"
            )
            session_facts = row_facts.get("facts", {}) if eligible else {}
            ref_specs = (
                ("account_id", "paper.sqlite3", state is not None,
                 state.get("account_id") if state is not None else None),
                ("profile_binding", "paper-profile.json", profile is not None,
                 profile.profile_binding if profile is not None else None),
                ("configuration_digest", "paper-account-config.json", config is not None,
                 config.get("digest") if config is not None else None),
            )
            for field, target, available, expected in ref_specs:
                if eligible and available:
                    matches = session_facts.get(field) == expected
                    result = "MATCH" if matches else "MISMATCH"
                    compared = {"match": bool(matches)}
                else:
                    result = "UNVERIFIED"
                    compared = {}
                references.append({
                    "source_object": "paper-session.sqlite3", "target_object": target,
                    "relation": f"session.{field}=source.{field}", "compared": compared,
                    "validator_id": "session-cross-reference/2", "result": result,
                })
                if result != "MATCH":
                    issues.append("PROFILE_BACKUP_REFERENCE_UNVERIFIED")
    else:
        session_validation = next((item for item in (session_object or {}).get("validator_results", [])
                                   if item.get("validator_id") == "PaperSessionStore._verify_db/1"), None)
        if session_validation is not None and session_validation.get("result") == "PASS":
            session_facts = session_validation.get("facts", session_validation)
            comparisons = {
                "account_id": state is not None and session_facts.get("account_id") == state.get("account_id"),
                "profile_binding": profile is not None and session_facts.get("profile_binding") == profile.profile_binding,
                "configuration_digest": config is not None and session_facts.get("configuration_digest") == config.get("digest"),
            }
            for field, matches in comparisons.items():
                target = "paper.sqlite3" if field == "account_id" else "paper-profile.json" if field == "profile_binding" else "paper-account-config.json"
                available = state is not None if field == "account_id" else profile is not None if field == "profile_binding" else config is not None
                references.append({
                    "source_object": "paper-session.sqlite3", "target_object": target,
                    "relation": f"session.{field}=source.{field}", "compared": {"match": bool(matches)},
                    "validator_id": "session-cross-reference/1",
                    "result": "MATCH" if matches else "MISMATCH" if available else "UNVERIFIED",
                })
                if not matches:
                    issues.append("PROFILE_BACKUP_REFERENCE_UNVERIFIED")
    scheduler_object = object_by_path.get("paper-scheduler.sqlite3")
    scheduler_validation = next((item for item in (scheduler_object or {}).get("validator_results", [])
                                 if item.get("validator_id") == "PaperScheduler._verify_db+anchor/1"), None)
    scheduler_validation_result = (
        scheduler_validation.get("result")
        if type(scheduler_validation) is dict else None
    )
    scheduler_validation_verified = (
        scheduler_validation_result == "PASS"
        or (
            manifest_schema == MANIFEST_SCHEMA_V8
            and scheduler_validation_result == "HASH_MATCH_ONLY"
        )
    )
    if scheduler_validation is not None and scheduler_validation_verified:
        scheduler_facts = scheduler_validation.get("facts", scheduler_validation)
        scheduler_schedule = scheduler_facts.get("schedule_id")
        configured_schedule = (config or {}).get("schedule", {}).get("schedule_id")
        matches = scheduler_schedule == configured_schedule if configured_schedule is not None else False
        references.append({
            "source_object": "paper-scheduler.sqlite3", "target_object": "paper-account-config.json",
            "relation": "scheduler.schedule_id=config.schedule_id",
            "compared": {"scheduler": scheduler_schedule, "configuration": configured_schedule},
            "validator_id": "scheduler-config-reference/1",
            "result": "MATCH" if matches else "MISMATCH" if configured_schedule is not None else "UNVERIFIED",
        })
        if not matches:
            issues.append("PROFILE_BACKUP_SCHEDULER_REFERENCE_UNVERIFIED")
        if manifest_schema != MANIFEST_SCHEMA_V8:
            if profile is None:
                profile_matches = False
                profile_result = "UNVERIFIED"
            else:
                profile_matches = scheduler_facts.get("profile_binding") == profile.profile_binding
                profile_result = "MATCH" if profile_matches else "MISMATCH"
            references.append({
                "source_object": "paper-scheduler.sqlite3", "target_object": "paper-profile.json",
                "relation": "scheduler.profile_binding=profile.profile_binding",
                "compared": {"match": bool(profile_matches)},
                "validator_id": "scheduler-profile-binding-reference/1",
                "result": profile_result,
            })
            if not profile_matches:
                issues.append("PROFILE_BACKUP_SCHEDULER_REFERENCE_UNVERIFIED")
    for record in records:
        relative = record.get("relative_path")
        if relative == "model-budget.sqlite3" and manifest_schema == MANIFEST_SCHEMA_V8:
            budget_facts = context.get("budget_v8_reference_facts")
            cut = context.get("cut")
            source = context.get("source_profile")
            identity = context.get("source_root_identity")
            generation = context.get("profile_lease_generation")
            if identity is None and type(source) is dict:
                identity = source.get("root_identity")
            if generation is None and type(cut) is dict:
                generation = cut.get("lease_cut_generation")
            supplied_rows = context.get("owner_cut_rows")
            budget_owner_row = next((
                row for row in supplied_rows
                if type(row) is dict and row.get("owner_id") == "BudgetStore"
            ), None) if type(supplied_rows) is list else None
            budget_validation = next((
                item for item in record.get("validator_results", [])
                if type(item) is dict
                and item.get("validator_id") == "BudgetStore.backup_connection/1"
            ), None) if type(record.get("validator_results")) is list else None
            validation_facts = (
                budget_validation.get("facts")
                if type(budget_validation) is dict
                and type(budget_validation.get("facts")) is dict
                else budget_validation
            )
            verified_budget_owner = bool(
                type(budget_validation) is dict
                and budget_validation.get("result") == "PASS"
                and type(validation_facts) is dict
                and validation_facts.get("schema_result") == "PASS"
                and validation_facts.get("row_integrity_result") == "PASS"
                and validation_facts.get("profile_binding_result") == "PASS"
            )
            if (
                verified_budget_owner
                and type(identity) is dict
                and type(generation) is int and type(generation) is not bool
                and type(source) is dict
                and _budget_v8_reference_facts_valid(
                    budget_facts,
                    expected_account_id=source.get("account_id"),
                    source_root_identity=identity,
                    profile_lease_generation=generation,
                    expected_owner_row=budget_owner_row,
                )
            ):
                references.append({
                    "source_object": relative,
                    "target_object": "profile-source-graph",
                    "relation": "producer-reference-closure",
                    "compared": {
                        "schema_id": budget_facts["schema_id"],
                        "owner_row": budget_facts["owner_row"],
                        "owner_head": budget_facts["owner_head"],
                    },
                    "validator_id": "BudgetStore.reference-facts/1",
                    "result": "MATCH",
                })
            else:
                references.append({
                    "source_object": relative, "target_object": "profile-source-graph",
                    "relation": "producer-reference-closure", "compared": {},
                    "validator_id": "profile-cross-store-closure/1", "result": "UNVERIFIED",
                })
        elif relative == "paper-risk.sqlite3" and manifest_schema == MANIFEST_SCHEMA_V8:
            risk_facts = _v8_risk_owner_reference_facts(
                record, context.get("owner_cut_rows"),
            )
            if risk_facts is not None:
                references.append({
                    "source_object": relative,
                    "target_object": "profile-source-graph",
                    "relation": "producer-reference-closure",
                    "compared": risk_facts,
                    "validator_id": "RiskOwnerCut.reference/1",
                    "result": "MATCH",
                })
            else:
                references.append({
                    "source_object": relative, "target_object": "profile-source-graph",
                    "relation": "producer-reference-closure", "compared": {},
                    "validator_id": "profile-cross-store-closure/1", "result": "UNVERIFIED",
                })
        elif relative in {"paper-risk.sqlite3", "model-budget.sqlite3"}:
            if not any(ref.get("source_object") == relative for ref in references):
                references.append({
                    "source_object": relative, "target_object": "profile-source-graph",
                    "relation": "producer-reference-closure", "compared": {},
                    "validator_id": "profile-cross-store-closure/1", "result": "UNVERIFIED",
                })
    if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        closure = context.get("v5_import_closure")
        if type(closure) is dict and type(closure.get("references")) is list:
            references.extend(closure["references"])
    if manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        profile_id = profile.profile_id if profile is not None else None
        owner_record = object_by_path.get(_V6_RESTORE_ATTEMPT_HISTORY_PATH)
        owner_validation = next((
            item for item in (owner_record or {}).get("validator_results", [])
            if type(item) is dict
            and item.get("validator_id") == _V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR
        ), None)
        facts = owner_validation.get("facts") if type(owner_validation) is dict else {}
        if type(facts) is not dict:
            facts = {}
        profile_match = profile_id is not None and facts.get("profile_id") == profile_id
        facts_complete = set(facts) == set(_V6_RESTORE_ATTEMPT_HISTORY_FACTS)
        owner_match = facts.get("owner_id") == _restore_attempt_history.OWNER_ID
        artifact_match = (
            type(owner_record) is dict
            and owner_record.get("artifact_sha256") == facts.get("snapshot_sha256")
        )
        pass_record = type(owner_validation) is dict and owner_validation.get("result") == "PASS"
        match = bool(profile_match and facts_complete and owner_match and artifact_match and pass_record)
        result = "MATCH" if match else (
            "MISMATCH" if type(owner_validation) is dict else "UNVERIFIED"
        )
        references.append({
            "source_object": "paper-profile.json",
            "target_object": _V6_RESTORE_ATTEMPT_HISTORY_PATH,
            "relation": "profile.profile_id=restore-attempt-history.profile_id+prefix",
            "compared": {
                "profile_id": {
                    "source": profile_id,
                    "target": facts.get("profile_id"),
                },
                "owner_id": facts.get("owner_id"),
                "through_seq": facts.get("through_seq"),
                "through_digest": facts.get("through_digest"),
            },
            "validator_id": _V6_RESTORE_ATTEMPT_HISTORY_REFERENCE,
            "result": result,
        })
        if result != "MATCH":
            issues.append("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_REFERENCE_UNVERIFIED")
    for record in records:
        if any(item.get("result") in {"FAIL", "UNVERIFIED"} for item in record.get("validator_results", [])):
            issues.append("PROFILE_BACKUP_OBJECT_UNVERIFIED")
    return references


def capture_profile_backup(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA,
    )


def capture_profile_backup_v2(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V2,
    )



def capture_profile_backup_v3(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V3,
    )


def capture_profile_backup_v4(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V4,
    )


def capture_profile_backup_v5(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V5,
    )

def capture_profile_backup_v6(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V6,
    )


def capture_profile_backup_v7(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float = 30.0,
) -> ProfileBackupReceipt:
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V7,
    )


def capture_profile_backup_v8(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    profile_cut_authority: object,
    timeout_seconds: float = 30.0,
    account_catalog_record: object = None,
    account_catalog_lease: ProfileLease | None = None,
    account_catalog_profile_identity: object = None,
) -> ProfileBackupReceipt:
    """Capture one V8 profile cut and obtain its detached original-owner receipt.

    The authority is deliberately imported locally to keep the existing
    ProfileBackup/authority dependency one-way until an exact live capture is
    issued. A V8 bundle without a signed cut receipt is retained but is not a
    successful V8 capture.
    """
    try:
        from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    except Exception as exc:
        raise ProfileBackupError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
    if type(profile_cut_authority) is not ProfileCutAuthority:
        raise ProfileBackupError("PROFILE_CUT_AUTHORITY_REQUIRED")
    if type(profile_lease) is not ProfileLease:
        raise ProfileBackupError("PROFILE_BACKUP_LEASE_REQUIRED")
    # Validate live transfer trust before entering the snapshot barrier: the
    # transfer owner reads the profile through its normal lease operation.
    # The marker itself is later captured only as historical auxiliary data.
    try:
        from aq_next.persistence.profile_transfer import (
            read_profile_transfer_state, read_transfer_binding,
        )

        if read_transfer_binding(profile_lease) is not None:
            read_profile_transfer_state(profile_lease=profile_lease)
    except Exception as exc:
        raise ProfileBackupError("PROFILE_TRANSFER_STATE_INVALID") from exc
    source_restore_completion_sha256 = None
    try:
        from aq_next.persistence.profile_restore_stage import read_profile_restore_completion_archive

        marker_path = Path(profile_lease.profile_root) / "restore_pending.json"
        if assert_regular_owned_file(marker_path, allow_missing=True) is not None:
            raw = read_profile_restore_completion_archive(
                profile_cut_authority=profile_cut_authority,
                target_profile_lease=profile_lease,
            )
            source_restore_completion_sha256 = hashlib.sha256(raw).hexdigest()
    except Exception as exc:
        raise ProfileBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_UNVERIFIED") from exc
    catalog_inputs_present = any(
        value is not None for value in (
            account_catalog_record, account_catalog_lease,
            account_catalog_profile_identity,
        )
    )
    if catalog_inputs_present and (
        account_catalog_record is None or account_catalog_lease is None
    ):
        raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    if account_catalog_lease is not None and type(account_catalog_lease) is not ProfileLease:
        raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    if catalog_inputs_present and account_catalog_profile_identity is None:
        try:
            from aq_next.paper_profile import load_paper_profile

            # Load through the existing owner before the snapshot barrier. The
            # copied paper-profile object is cross-checked again in V8 closure.
            account_catalog_profile_identity = load_paper_profile(profile_lease)
        except Exception as exc:
            raise ProfileBackupError(
                "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
            ) from exc
    return _capture_profile_backup_pipeline(
        profile_lease=profile_lease,
        destination_parent=destination_parent,
        timeout_seconds=timeout_seconds,
        manifest_schema=MANIFEST_SCHEMA_V8,
        profile_cut_authority=profile_cut_authority,
        account_catalog_record=account_catalog_record,
        account_catalog_lease=account_catalog_lease,
        account_catalog_profile_identity=account_catalog_profile_identity,
        source_restore_completion_sha256=source_restore_completion_sha256,
    )


def _capture_profile_backup_pipeline(
    *,
    profile_lease: ProfileLease,
    destination_parent: str | Path,
    timeout_seconds: float,
    manifest_schema: str,
    profile_cut_authority: object | None = None,
    account_catalog_record: object = None,
    account_catalog_lease: ProfileLease | None = None,
    account_catalog_profile_identity: object = None,
    source_restore_completion_sha256: str | None = None,
) -> ProfileBackupReceipt:
    """Capture a profile under the exact caller-owned lease's snapshot cut.

    The profile path comes only from the exact ProfileLease. A new staging
    bundle is retained on every capture failure and is never overwritten.
    """
    if type(profile_lease) is not ProfileLease:
        raise ProfileBackupError("PROFILE_BACKUP_LEASE_REQUIRED")
    if manifest_schema == MANIFEST_SCHEMA_V8 and profile_cut_authority is None:
        raise ProfileBackupError("PROFILE_CUT_AUTHORITY_REQUIRED")
    timeout = _timeout(timeout_seconds)
    profile_lease.assert_owner()
    root = Path(profile_lease.profile_root).absolute()
    try:
        assert_owned_directory(root)
        if root.resolve(strict=True) != root:
            raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
        parent = Path(destination_parent).expanduser().absolute()
        assert_owned_directory(parent)
        resolved_parent = parent.resolve(strict=True)
    except (OSError, PathGuardError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_DESTINATION_UNSAFE") from exc
    if resolved_parent == root or resolved_parent.is_relative_to(root):
        raise ProfileBackupError("PROFILE_BACKUP_DESTINATION_INSIDE_SOURCE")
    restore_attempt_profile_id = None
    if manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        try:
            from aq_next.paper_profile import load_paper_profile

            restore_attempt_profile_id = load_paper_profile(profile_lease).profile_id
        except Exception as exc:
            raise ProfileBackupError(
                "PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED"
            ) from exc
    backup_id = str(uuid.uuid4())
    stage = resolved_parent / f"profile-backup-{backup_id}"
    try:
        stage.mkdir(mode=0o700, exist_ok=False)
        assert_owned_directory(stage)
    except (OSError, PathGuardError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_STAGE_CREATE_FAILED") from exc

    deadline = _Deadline(timeout)
    issues: list[str] = []
    completed: list[tuple[str, str]] = []
    objects: list[dict[str, Any]] = []
    owner_cut_rows: list[dict[str, Any]] = []
    owner_cut_capture_issues: list[str] = []
    excluded: list[dict[str, str]] = []
    unclassified: list[dict[str, str]] = []
    references: list[dict[str, Any]] = []
    manifest_hash = None
    installed = False
    signed_capture: ProfileBackupReceipt | None = None
    source_profile = None
    context: dict[str, Any] = {
        "profile_root": root, "profile_lease": profile_lease,
        "bundle_root": stage,
        "declared_objects": objects,
    }
    try:
        with ExitStack() as cut_scopes:
            cut = cut_scopes.enter_context(
                profile_lease.snapshot_barrier(timeout_seconds=timeout)
            )
            context["snapshot_cut"] = cut
            profile_lease.assert_snapshot_cut(cut)
            if restore_attempt_profile_id is not None:
                cut_scopes.enter_context(
                    _restore_attempt_history.backup_snapshot_guard(
                        target_profile_id=restore_attempt_profile_id
                    )
                )
            files, directories, excluded, walk_issues, source_markers, unsafe = _walk(root, deadline)
            issues.extend(walk_issues)
            auxiliary_sources = ()
            auxiliary_markers: dict[str, tuple[object, ...]] = {}
            auxiliary_by_path: dict[str, _profile_auxiliary_backup.AuxiliarySource] = {}
            auxiliary_inventory_valid = manifest_schema == MANIFEST_SCHEMA_V8
            if manifest_schema == MANIFEST_SCHEMA_V8:
                try:
                    auxiliary_sources = _profile_auxiliary_backup.collect_profile_auxiliary_sources(
                        root, profile_lease,
                        account_catalog_record=account_catalog_record,
                        account_catalog_lease=account_catalog_lease,
                        account_catalog_profile_identity=account_catalog_profile_identity,
                        source_restore_completion_sha256=source_restore_completion_sha256,
                    )
                    for auxiliary in auxiliary_sources:
                        relative = auxiliary.relative_path
                        if relative in files:
                            raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_PATH_COLLISION")
                        auxiliary_markers[relative] = _auxiliary_source_marker(auxiliary)
                        auxiliary_by_path[relative] = auxiliary
                except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                    issues.append(exc.code)
                    auxiliary_inventory_valid = False

            registry_ids: set[str] = set()
            registry_entry = files.get("backtest/backtest-runs.json")
            if registry_entry is not None:
                try:
                    registry_raw, registry_stat = _json_file(registry_entry, deadline)
                    if source_markers.get("backtest/backtest-runs.json") != _marker(registry_stat):
                        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
                    registry_ids = _read_registry(registry_raw)
                except Exception:
                    issues.append("PROFILE_BACKUP_BACKTEST_REGISTRY_UNVERIFIED")
            for relative in sorted(directories):
                if not _structural_directory(relative, registry_ids, manifest_schema):
                    unclassified.append({"relative_path": relative, "reason_code": "PROFILE_BACKUP_UNKNOWN_DIRECTORY"})
                    issues.append("PROFILE_BACKUP_UNKNOWN_DIRECTORY")
                elif (_profile_cold_validation.is_minute_replay_directory(relative, manifest_schema)
                        and len(PurePosixPath(relative).parts) == 2
                        and relative + "/dataset.json" not in files):
                    code = "PROFILE_BACKUP_MINUTE_REPLAY_MANIFEST_MISSING"
                    unclassified.append({"relative_path": relative, "reason_code": code})
                    issues.append(code)

            entries: list[tuple[str, Path | None, str, str]] = []
            main_paths = set(_SQLITE_RELATIVES)
            if manifest_schema == MANIFEST_SCHEMA_V8:
                # An optional store is absent only when its main file and
                # sidecars are absent. Orphaned files stay unclassified.
                main_paths.update(_profile_auxiliary_backup.OPTIONAL_SQLITE_OBJECTS.keys() & files.keys())
            # Only standard sidecars of a classified main database are consumed
            # by SQLite backup. A rollback journal means the source is unsettled.
            for relative, source in sorted(files.items()):
                deadline.check()
                if manifest_schema == MANIFEST_SCHEMA_V8 and relative == "aqn-profile-transfer.json":
                    # Keep the active source path in the walk's before/after
                    # identity checks, but copy it only under the historical
                    # auxiliary namespace. A source marker is never an active
                    # target transfer permission.
                    if _profile_auxiliary_backup.TRANSFER_BINDING_ARCHIVE_PATH not in auxiliary_by_path:
                        issues.append("PROFILE_BACKUP_TRANSFER_BINDING_INVALID")
                    continue
                if manifest_schema == MANIFEST_SCHEMA_V8 and relative == "restore_pending.json":
                    if _profile_auxiliary_backup.RESTORE_COMPLETION_ARCHIVE_PATH not in auxiliary_by_path:
                        issues.append("PROFILE_BACKUP_RESTORE_COMPLETION_UNVERIFIED")
                    continue
                if manifest_schema == MANIFEST_SCHEMA_V8 and relative == _V6_RESTORE_ATTEMPT_HISTORY_PATH:
                    # Restored source history is archived separately. The
                    # current machine's original owner exports the canonical
                    # snapshot below; never overwrite it with this older file.
                    if _profile_auxiliary_backup.RESTORE_ATTEMPTS_ARCHIVE_PATH not in auxiliary_by_path:
                        issues.append("PROFILE_BACKUP_RESTORE_ATTEMPTS_INVALID")
                    continue
                if relative.endswith("-wal") or relative.endswith("-shm") or relative.endswith("-journal"):
                    main = relative.rsplit("-", 1)[0]
                    if main in main_paths or (main.startswith("backtest/") and main.endswith("/history-cache.sqlite3")):
                        if relative.endswith("-journal"):
                            issues.append("PROFILE_BACKUP_ROLLBACK_JOURNAL_PRESENT")
                            unclassified.append({"relative_path": relative, "reason_code": "PROFILE_BACKUP_ROLLBACK_JOURNAL_PRESENT"})
                        continue
                if Path(relative).name.startswith(".aqn-write-") or relative.endswith(".tmp") or Path(relative).name == ".paper-account-setup.pending.sqlite3":
                    unclassified.append({"relative_path": relative, "reason_code": "PROFILE_BACKUP_TRANSIENT_PRESENT"})
                    issues.append("PROFILE_BACKUP_TRANSIENT_PRESENT")
                    continue
                classification = _classify(relative, registry_ids, manifest_schema)
                if classification is None:
                    unclassified.append({"relative_path": relative, "reason_code": "PROFILE_BACKUP_UNKNOWN_FILE"})
                    issues.append("PROFILE_BACKUP_UNKNOWN_FILE")
                    continue
                object_class, format_id = classification
                entries.append((relative, source, object_class, format_id))
            for auxiliary in auxiliary_sources:
                entries.append((
                    auxiliary.relative_path, auxiliary.source_path,
                    auxiliary.class_id, auxiliary.format_id,
                ))

            # A main file without a clean validation receipt is still captured,
            # but its object result prevents a misleading complete status.
            missing_store_paths = sorted(_SQLITE_RELATIVES - set(files))
            if missing_store_paths and manifest_schema != MANIFEST_SCHEMA_V8:
                issues.append("PROFILE_BACKUP_STORE_STATE_UNVERIFIED")
                if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                    issues.extend(_profile_cold_validation.lazy_store_absence_issues(missing_store_paths))

            entries.sort(key=lambda item: (_PROFILE_ORDER.get(item[0], 100), item[0]))
            for relative, source, object_class, format_id in entries:
                deadline.check()
                if relative in unsafe:
                    unclassified.append({"relative_path": relative, "reason_code": "PROFILE_BACKUP_PATH_UNSAFE"})
                    issues.append("PROFILE_BACKUP_PATH_UNSAFE")
                    continue
                object_dest = _object_path(stage, relative)
                result: dict[str, Any] = {
                    "relative_path": relative,
                    "class_id": object_class,
                    "format_id": format_id,
                    "capture_method": "SQLITE_BACKUP_API" if format_id == "SQLITE" else "EXACT_BYTES",
                    "validator_results": [],
                }
                try:
                    if (object_class in _profile_cold_validation.MINUTE_REPLAY_OBJECT_CLASSES
                            and (source_markers.get(relative) is None
                                 or source_markers[relative][3] > _MAX_PUBLIC_JSON_BYTES)):
                        raise ProfileBackupError("PROFILE_BACKUP_MINUTE_REPLAY_OBJECT_SIZE_INVALID")
                    disclosure_limit = _profile_cold_validation.disclosure_object_byte_limit(
                        object_class,
                    ) if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8} else None
                    marker = source_markers.get(relative)
                    if marker is None:
                        marker = auxiliary_markers.get(relative)
                    if (
                        disclosure_limit is not None
                        and (marker is None or marker[3] > disclosure_limit)
                    ):
                        raise ProfileBackupError(
                            "PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED"
                        )
                    if format_id == "SQLITE":
                        sidecars = {
                            suffix: source_markers.get(relative + suffix)
                            for suffix in _SIDECARS
                        }
                        result.update(_backup_sqlite(
                            source, object_dest, deadline,
                            source_markers.get(relative), sidecars,
                        ))
                        # Owner-backed references resolve through the exact
                        # sibling copies already captured into this bundle.
                        # This keeps historical closure on one cold snapshot
                        # instead of reopening live mutable stores.
                        context["declared_objects"] = objects
                        validation, state = _validate_sqlite_copy_for_manifest(
                            relative, object_dest, deadline, context, manifest_schema
                        )
                        result["validator_results"].append(validation)
                        if relative == "paper.sqlite3" and state is not None:
                            context["ledger_state"] = state
                    else:
                        raw = None
                        if format_id in {"PUBLIC_FILE", "SNAPSHOT_IMPORT_CONTEXT_JSON"} or (
                            format_id == "CONTENT_ADDRESSED_JSON"
                            and object_class == "IMMUTABLE_IMPORT_PAYLOAD"
                        ):
                            raw, source_stat = _json_file(source, deadline)
                            if source_markers.get(relative) != _marker(source_stat):
                                raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
                        if format_id == "PUBLIC_FILE":
                            validation = _validate_public_file(relative, raw, root, context)
                            result["validator_results"].append(validation)
                            if validation["result"] == "FAIL":
                                reason = validation.get("detail_code", "PROFILE_BACKUP_PUBLIC_SCHEMA_UNSUPPORTED")
                                unclassified.append({"relative_path": relative, "reason_code": reason})
                                issues.append(reason)
                                continue
                        if format_id == "PROFILE_AUXILIARY_JSON":
                            auxiliary = auxiliary_by_path.get(relative)
                            if auxiliary is None:
                                raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_INVALID")
                            if auxiliary.source_bytes is not None:
                                copy_result = _write_exact_bytes(
                                    object_dest, auxiliary.source_bytes, deadline,
                                )
                            elif auxiliary.source_path is not None:
                                copy_result = _copy_exact(
                                    auxiliary.source_path, object_dest, deadline, marker,
                                )
                            else:
                                raise ProfileBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_INVALID")
                            result.update(copy_result)
                            try:
                                auxiliary_raw = object_dest.read_bytes()
                                result["validator_results"].append(
                                    _profile_auxiliary_backup.validate_auxiliary_json(
                                        relative, auxiliary_raw, bundle_root=stage,
                                    )
                                )
                            except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                                raise ProfileBackupError(exc.code) from exc
                        elif raw is None:
                            copy_result = _copy_exact(
                                source, object_dest, deadline, source_markers.get(relative)
                            )
                        else:
                            copy_result = _write_exact_bytes(object_dest, raw, deadline)
                        result.update(copy_result)
                        if format_id == "PROFILE_AUXILIARY_JSON":
                            pass
                        elif object_class == "SNAPSHOT_IMPORT_CONTEXT":
                            validation = _snapshot_import_context_validator(
                                relative, object_dest, context, deadline,
                            )
                            result["validator_results"].append(validation)
                            if validation["result"] == "FAIL":
                                issues.append(validation["detail_code"])
                        elif (
                            format_id == "CONTENT_ADDRESSED_JSON"
                            and object_class == "IMMUTABLE_IMPORT_PAYLOAD"
                        ):
                            matches = result["artifact_sha256"] == PurePosixPath(relative).name[:-5]
                            result["validator_results"].append({
                                "validator_id": "content-addressed-import-name/1",
                                "result": "PASS" if matches else "FAIL",
                                "detail_code": None if matches else "PROFILE_BACKUP_IMPORT_HASH_MISMATCH",
                            })
                            if not matches:
                                issues.append("PROFILE_BACKUP_IMPORT_HASH_MISMATCH")
                            if manifest_schema not in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                                # Preserve the exact prior /1–/4 placeholder.
                                result["validator_results"].append({
                                    "validator_id": "SnapshotStore.revision_reference/1",
                                    "result": "UNVERIFIED",
                                    "detail_code": "PROFILE_BACKUP_SNAPSHOT_CROSS_REFERENCE_PENDING",
                                })
                        elif object_class in {
                            "BACKTEST_RUN_RECORD", "BACKTEST_RUN_PROFILE_REGISTRY",
                            "BACKTEST_REPORT_JSON", "BACKTEST_REPORT_MARKDOWN",
                        }:
                            result["validator_results"].append({
                                "validator_id": "REQ26_27-backtest-artifact-classification/1",
                                "result": "PASS",
                            })
                            if (
                                object_class == "BACKTEST_RUN_RECORD"
                                and not relative.startswith("backtest/_archive/")
                            ):
                                result["validator_results"].append({
                                    "validator_id": "BacktestRunner.profile_run_manifest/1",
                                    "result": "UNVERIFIED",
                                    "detail_code": "PROFILE_BACKUP_BACKTEST_RUN_ADAPTER_PENDING",
                                })
                        elif format_id == "PUBLIC_FILE":
                            # The strict public schema validator was already
                            # recorded before the exact-byte copy.
                            pass
                        elif object_class in {
                            "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
                        }:
                            # V7 records these only after aggregate closure over
                            # the complete copied disclosure namespace.
                            pass
                        elif object_class in _profile_cold_validation.MINUTE_REPLAY_OBJECT_CLASSES:
                            # The owner's dataset parser requires all copied inputs.
                            pass
                        else:
                            result["validator_results"].append({
                                "validator_id": "profile-backup-owner-validator/1",
                                "result": "UNVERIFIED",
                                "detail_code": "PROFILE_BACKUP_VALIDATOR_MISSING",
                            })
                    completed.append((relative, result["artifact_sha256"]))
                except ProfileBackupError as exc:
                    result["validator_results"].append({
                        "validator_id": "profile-backup-capture/1",
                        "result": "FAIL", "detail_code": exc.code,
                    })
                    issues.append(exc.code)
                except Exception as exc:
                    result["validator_results"].append({
                        "validator_id": "profile-backup-capture/1",
                        "result": "FAIL",
                        "detail_code": f"PROFILE_BACKUP_CAPTURE_{type(exc).__name__.upper()}",
                    })
                    issues.append(f"PROFILE_BACKUP_CAPTURE_{type(exc).__name__.upper()}")
                objects.append(result)

            if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                disclosure_validation = _disclosure_cold_closure(
                    stage, objects, deadline, manifest_schema=manifest_schema,
                )
                if disclosure_validation is not None:
                    if disclosure_validation.get("result") == "FAIL":
                        issues.append(
                            disclosure_validation.get("detail_code")
                            or "PROFILE_BACKUP_DISCLOSURE_COLD_COPY_FAILED"
                        )
                    for record in objects:
                        if (
                            record.get("class_id") in {
                                "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
                            }
                            and type(record.get("artifact_sha256")) is str
                        ):
                            record["validator_results"] = [disclosure_validation]

            if manifest_schema == MANIFEST_SCHEMA_V8:
                minute_replay = _minute_replay_cold_closure(stage, objects, deadline)
                issues.extend(minute_replay["issues"])
                for record in objects:
                    validation = minute_replay["validator_results"].get(record["relative_path"])
                    if validation is not None:
                        record["validator_results"].append(validation)
                try:
                    _profile_auxiliary_backup.validate_auxiliary_bundle_closure(
                        stage, objects,
                    )
                except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                    issues.append(exc.code)

            if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                    closure = _v5_build_import_view_closure(
                        stage, objects, deadline, manifest_schema=manifest_schema,
                    )
                else:
                    closure = _v5_build_import_view_closure(stage, objects, deadline)
                context["v5_import_closure"] = closure
                issues.extend(closure["issues"])
                for record in objects:
                    relative = record.get("relative_path")
                    has_artifact = (
                        type(record.get("artifact_bytes")) is int
                        and type(record.get("artifact_sha256")) is str
                    )
                    if relative == "import_views.sqlite3" and has_artifact:
                        validation = closure.get("index_validation")
                        if type(validation) is dict:
                            record["validator_results"] = [validation]
                    elif relative in closure.get("content_validations", {}) and has_artifact:
                        content_name = relative.rsplit("/", 1)[-1][:-5]
                        hash_validation = {
                            "validator_id": "content-addressed-import-name/1",
                            "result": "PASS" if record["artifact_sha256"] == content_name else "FAIL",
                            "detail_code": None if record["artifact_sha256"] == content_name
                            else "PROFILE_BACKUP_IMPORT_HASH_MISMATCH",
                        }
                        record["validator_results"] = [
                            hash_validation, closure["content_validations"][relative],
                        ]

            if manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
                profile = context.get("profile")
                if (
                    profile is None
                    or type(profile.profile_id) is not str
                    or not profile.profile_id
                    or profile.profile_id != restore_attempt_profile_id
                ):
                    raise ProfileBackupError("PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED")
                snapshot = _restore_attempt_history.export_backup_snapshot(
                    target_profile_id=profile.profile_id
                )
                sidecar_raw = _canonical(snapshot) + b"\n"
                if len(sidecar_raw) > _V6_MAX_RESTORE_ATTEMPT_HISTORY_BYTES:
                    raise ProfileBackupError("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_LIMIT_EXCEEDED")
                owner_result = _restore_attempt_history.verify_backup_snapshot(
                    snapshot, expected_profile_id=profile.profile_id
                )
                if (
                    owner_result.get("status") != "PASS"
                    or owner_result.get("restore_eligible") is not False
                    or owner_result.get("snapshot_sha256") != hashlib.sha256(sidecar_raw).hexdigest()
                ):
                    raise ProfileBackupError("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_INVALID")
                sidecar_path = _object_path(stage, _V6_RESTORE_ATTEMPT_HISTORY_PATH)
                sidecar_result = _write_exact_bytes(sidecar_path, sidecar_raw, deadline)
                sidecar_facts = _v6_restore_attempt_facts(owner_result)
                objects.append({
                    "relative_path": _V6_RESTORE_ATTEMPT_HISTORY_PATH,
                    "class_id": _V6_RESTORE_ATTEMPT_HISTORY_CLASS,
                    "format_id": _V6_RESTORE_ATTEMPT_HISTORY_FORMAT,
                    "capture_method": _V6_RESTORE_ATTEMPT_HISTORY_CAPTURE,
                    "validator_results": [{
                        "validator_id": _V6_RESTORE_ATTEMPT_HISTORY_VALIDATOR,
                        "result": "PASS",
                        "detail_code": None,
                        "facts": sidecar_facts,
                    }],
                    **sidecar_result,
                })
                completed.append((
                    _V6_RESTORE_ATTEMPT_HISTORY_PATH,
                    sidecar_result["artifact_sha256"],
                ))

            archive_cold = _cold_archived_backtest_validation(stage, objects, deadline)
            issues.extend(archive_cold["issues"])
            profile = context.get("profile")
            if profile is not None:
                source_profile = {
                    "profile_id": profile.profile_id,
                    "account_id": profile.account_id,
                    "profile_binding_sha256": profile.profile_binding,
                }
            else:
                issues.append("PROFILE_BACKUP_PROFILE_MANIFEST_UNVERIFIED")
                source_profile = {
                    "profile_id": None,
                    "account_id": context.get("ledger_state", {}).get("account_id"),
                    "profile_binding_sha256": None,
                }
            source_root_identity = None
            if manifest_schema == MANIFEST_SCHEMA_V8:
                root_info = assert_owned_directory(root)
                if root_info is None:
                    raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
                source_root_identity = ProfileBackupRootIdentity(
                    profile_binding_sha256=(
                        source_profile.get("profile_binding_sha256")
                        if type(source_profile) is dict else ""
                    ),
                    volume_id=str(int(root_info.st_dev)),
                    file_id=str(int(root_info.st_ino)),
                )
                if profile is None or type(profile.account_id) is not str or not profile.account_id:
                    owner_cut_capture_issues.append(
                        "PROFILE_BACKUP_OWNER_CUT_CAPTURE_UNAVAILABLE:ValidatedProfile"
                    )
                else:
                    budget_reference_facts: dict[str, Any] = {}
                    owner_cut_rows, owner_cut_capture_issues = _capture_profile_backup_v8_owner_rows(
                        profile_lease=profile_lease,
                        snapshot_cut=cut,
                        expected_account_id=profile.account_id,
                        configuration=context.get("configuration"),
                        budget_reference_facts_out=budget_reference_facts,
                    )
                    context["source_profile"] = source_profile
                    context["source_root_identity"] = {
                        "profile_binding_sha256": source_root_identity.profile_binding_sha256,
                        "volume_id": source_root_identity.volume_id,
                        "file_id": source_root_identity.file_id,
                    }
                    context["profile_lease_generation"] = int(cut.generation)
                    context["cut"] = {
                        "lease_cut_generation": int(cut.generation),
                    }
                    context["owner_cut_rows"] = owner_cut_rows
                    budget_owner_row = next((
                        row for row in owner_cut_rows
                        if type(row) is dict and row.get("owner_id") == "BudgetStore"
                    ), None)
                    captured_budget_facts = budget_reference_facts.get("BudgetStore")
                    validated_budget_facts = context.get("budget_v8_reference_facts")
                    if type(budget_owner_row) is dict and budget_owner_row.get("disposition") == "INITIALIZED":
                        if (
                            type(captured_budget_facts) is not dict
                            or type(validated_budget_facts) is not dict
                            or _canonical(captured_budget_facts) != _canonical(validated_budget_facts)
                            or not _budget_v8_reference_facts_valid(
                                captured_budget_facts,
                                expected_account_id=profile.account_id,
                                source_root_identity=context["source_root_identity"],
                                profile_lease_generation=cut.generation,
                                expected_owner_row=budget_owner_row,
                            )
                        ):
                            context.pop("budget_v8_reference_facts", None)
                            owner_cut_capture_issues.append(
                                "PROFILE_BACKUP_BUDGET_REFERENCE_FACTS_NOT_REPRODUCED"
                            )
                        else:
                            context["budget_v8_reference_facts"] = captured_budget_facts
                    else:
                        context.pop("budget_v8_reference_facts", None)
                issues.extend(owner_cut_capture_issues)
                owner_evidence, owner_evidence_issues = _v8_owner_evidence_from_records(
                    objects, owner_rows=owner_cut_rows,
                )
                issues.extend(owner_evidence_issues)
                if owner_evidence is None:
                    issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE")
                if (
                    missing_store_paths
                    and not _v8_missing_store_paths_proven(
                        missing_store_paths, owner_cut_rows,
                    )
                ):
                    issues.append("PROFILE_BACKUP_STORE_STATE_UNVERIFIED")
                    issues.extend(
                        _profile_cold_validation.lazy_store_absence_issues(
                            missing_store_paths,
                        )
                    )
            references = _validate_cross_references(
                context, objects, issues, manifest_schema,
            )
            references.extend(archive_cold["references"])
            if not _ENTRY_CLOSURE_QUALIFIED and manifest_schema != MANIFEST_SCHEMA_V8:
                issues.append("PROFILE_BACKUP_ENTRY_CLOSURE_NOT_QUALIFIED")
            profile_lease.assert_snapshot_cut(cut)
            if manifest_schema == MANIFEST_SCHEMA_V8 and auxiliary_inventory_valid:
                try:
                    current_auxiliary_sources = (
                        _profile_auxiliary_backup.collect_profile_auxiliary_sources(
                            root, profile_lease,
                            account_catalog_record=account_catalog_record,
                            account_catalog_lease=account_catalog_lease,
                            account_catalog_profile_identity=account_catalog_profile_identity,
                            source_restore_completion_sha256=source_restore_completion_sha256,
                        )
                    )
                    current_auxiliary_markers = {
                        item.relative_path: _auxiliary_source_marker(item)
                        for item in current_auxiliary_sources
                    }
                except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
                    raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED") from exc
                original_auxiliary = {
                    item.relative_path: (item.class_id, auxiliary_markers[item.relative_path])
                    for item in auxiliary_sources
                }
                current_auxiliary = {
                    item.relative_path: (
                        item.class_id, current_auxiliary_markers[item.relative_path],
                    )
                    for item in current_auxiliary_sources
                }
                if original_auxiliary != current_auxiliary:
                    raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
            current_files, current_directories, current_excluded, current_walk_issues, current_markers, _current_unsafe = _walk(root, deadline)
            markers_match = (
                set(current_markers) == set(source_markers)
                and all(
                    _sqlite_marker_matches(relative, source_markers[relative], current_markers[relative])
                    for relative in source_markers
                )
            )
            if (
                set(current_files) != set(files)
                or current_directories != directories
                or not markers_match
                or current_excluded != excluded
                or current_walk_issues != walk_issues
            ):
                raise ProfileBackupError("PROFILE_BACKUP_SOURCE_CHANGED")
            profile_lease.assert_snapshot_cut(cut)
            profile_lease.assert_owner()

            # Missing root stores need a source-owned NOT_INITIALIZED proof.
            # Until Session/Scheduler/Risk/Budget/etc closure is accepted, they
            # remain unverified even when their file is absent.
            if "PROFILE_BACKUP_STORE_STATE_UNVERIFIED" in issues:
                references.append({
                    "source_object": "profile-namespace", "target_object": "lazy-stores",
                    "relation": "missing-store-disposition", "compared": {},
                    "validator_id": "profile-lazy-store-state/1", "result": "UNVERIFIED",
                })
            if any(item["result"] in {"UNVERIFIED", "MISMATCH"} for item in references):
                issues.append("PROFILE_BACKUP_REFERENCE_UNVERIFIED")

            manifest_source = dict(source_profile)
            manifest_cut = {
                "contract_id": SNAPSHOT_BARRIER,
                "asserted_before_inventory": True,
                "asserted_before_manifest": True,
                "token_serialized": False,
                "capture_time_basis": "PROCESS_DIAGNOSTIC_UNTRUSTED",
            }
            if manifest_schema == MANIFEST_SCHEMA_V8 and source_root_identity is not None:
                manifest_source["root_identity"] = {
                    "profile_binding_sha256": source_root_identity.profile_binding_sha256,
                    "volume_id": source_root_identity.volume_id,
                    "file_id": source_root_identity.file_id,
                }
                manifest_cut["lease_cut_generation"] = int(cut.generation)
            manifest = {
                "schema": manifest_schema,
                "status": "INCOMPLETE",
                "backup_id": backup_id,
                "captured_at_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                "inventory_contract_id": INVENTORY_CONTRACT,
                "source": manifest_source,
                "cut": manifest_cut,
                "objects": sorted(objects, key=lambda item: item["relative_path"]),
                "references": sorted(references, key=lambda item: (item["source_object"], item["target_object"], item["relation"])),
                "excluded": sorted(excluded, key=lambda item: item["relative_path"]),
                "unclassified": sorted(unclassified, key=lambda item: item["relative_path"]),
                "issues": sorted(set(issues)),
            }
            if manifest_schema == MANIFEST_SCHEMA_V8:
                manifest["owner_cut_rows"] = owner_cut_rows
            # Legacy versions remain tied to the existing global qualification
            # bit. V8 may be complete only when every original owner supplies
            # its exact cut evidence; no public readiness flag is consulted.
            complete_owner_evidence = (
                manifest_schema == MANIFEST_SCHEMA_V8
                and owner_evidence is not None
                and not owner_evidence_issues
            )
            legacy_closure = _ENTRY_CLOSURE_QUALIFIED and manifest_schema != MANIFEST_SCHEMA_V8
            if (legacy_closure or complete_owner_evidence) and not manifest["issues"]:
                if all(ref["result"] == "MATCH" for ref in manifest["references"]) and all(
                    result.get("result") == "PASS"
                    for obj in manifest["objects"] for result in obj["validator_results"]
                ):
                    manifest["status"] = "COMPLETE"
            payload = _canonical(manifest) + b"\n"
            manifest_hash = _atomic_manifest(stage, payload, deadline)
            installed = True
            if (
                manifest_schema == MANIFEST_SCHEMA_V8
                and manifest["status"] == "COMPLETE"
                and type(manifest_hash) is str
                and profile_cut_authority is not None
            ):
                preliminary = ProfileBackupReceipt(
                    status="COMPLETE",
                    bundle_path=str(stage),
                    manifest_installed=True,
                    manifest_sha256=manifest_hash,
                    issues=(),
                    completed_objects=tuple(completed),
                )
                try:
                    profile_lease.assert_snapshot_cut(cut)
                    evidence = verify_profile_backup_cut(
                        stage, expected_manifest_sha256=manifest_hash,
                    )
                    _register_profile_backup_cut_admission(
                        preliminary, profile_lease=profile_lease, cut_token=cut,
                        evidence=evidence,
                    )
                    signed = profile_cut_authority.issue_profile_cut(preliminary)
                    from aq_next.persistence.profile_cut_authority import ProfileCutReceipt

                    if type(signed) is not ProfileCutReceipt:
                        raise ProfileBackupError("PROFILE_CUT_AUTHORITY_RECEIPT_INVALID")
                    signed_capture = replace(preliminary, cut_receipt=signed)
                except Exception as exc:
                    _discard_profile_backup_cut_admission(preliminary)
                    code = getattr(exc, "code", None)
                    issues.append(
                        code if type(code) is str
                        else "PROFILE_CUT_AUTHORITY_ISSUE_FAILED"
                    )
    except ProfileLeaseError as exc:
        issues.append(exc.code)
    except ProfileBackupError as exc:
        issues.append(exc.code)
    except Exception as exc:
        issues.append(f"PROFILE_BACKUP_CAPTURE_{type(exc).__name__.upper()}")
    if signed_capture is not None:
        return signed_capture
    return ProfileBackupReceipt(
        status="INCOMPLETE",
        bundle_path=str(stage),
        manifest_installed=installed,
        manifest_sha256=manifest_hash,
        issues=tuple(sorted(set(issues))),
        completed_objects=tuple(completed),
    )


def _preflight_manifest_metadata(body: dict[str, Any]) -> None:
    """Reject ambiguous inventory declarations before opening any object.

    These are format checks, not evidence that a snapshot cut was qualified.
    Keep incomplete captures with explicitly unknown source facts readable.
    """
    source = body["source"]
    if body.get("schema") == MANIFEST_SCHEMA_V8:
        if set(source) != {
            "profile_id", "account_id", "profile_binding_sha256", "root_identity",
        }:
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        root_identity = source.get("root_identity")
        if (
            type(root_identity) is not dict
            or set(root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
            or type(root_identity.get("volume_id")) is not str or not root_identity["volume_id"]
            or type(root_identity.get("file_id")) is not str or not root_identity["file_id"]
        ):
            raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
    elif set(source) != {"profile_id", "account_id", "profile_binding_sha256"}:
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    binding = source["profile_binding_sha256"]
    if body.get("schema") == MANIFEST_SCHEMA_V8:
        if (
            any(type(source.get(key)) is not str or not source[key]
                for key in ("profile_id", "account_id"))
            or type(binding) is not str or _SHA256.fullmatch(binding) is None
        ):
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    else:
        if any(value is not None and (type(value) is not str or not value)
               for value in source.values()):
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if binding is not None and (type(binding) is not str or _SHA256.fullmatch(binding) is None):
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    cut = body["cut"]
    expected_cut_fields = {
        "contract_id", "asserted_before_inventory", "asserted_before_manifest",
        "token_serialized", "capture_time_basis",
    }
    if body.get("schema") == MANIFEST_SCHEMA_V8:
        expected_cut_fields.add("lease_cut_generation")
    if (
        set(cut) != expected_cut_fields
        or cut["contract_id"] != SNAPSHOT_BARRIER
        or cut["asserted_before_inventory"] is not True
        or cut["asserted_before_manifest"] is not True
        or cut["token_serialized"] is not False
        or cut["capture_time_basis"] != "PROCESS_DIAGNOSTIC_UNTRUSTED"
        or (body.get("schema") == MANIFEST_SCHEMA_V8 and (
            type(cut.get("lease_cut_generation")) is not int
            or type(cut.get("lease_cut_generation")) is bool
            or cut["lease_cut_generation"] < 1
        ))
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_INVALID")
    if body.get("schema") == MANIFEST_SCHEMA_V8 and (
        source["root_identity"].get("profile_binding_sha256") != binding
    ):
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
    seen: set[str] = set()
    for item in body["objects"]:
        if (
            type(item) is not dict
            or any(type(item.get(field)) is not str for field in
                   ("relative_path", "class_id", "format_id", "capture_method"))
            or type(item.get("validator_results")) is not list
            or any(type(result) is not dict for result in item["validator_results"])
        ):
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        relative = item["relative_path"]
        pure = PurePosixPath(relative)
        if (
            not relative or relative == "." or pure.is_absolute()
            or pure.as_posix() != relative or ".." in pure.parts
            or "\\" in relative or ":" in relative or "\x00" in relative
        ):
            raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
        # A portable inventory must not alias objects on case-insensitive hosts.
        key = relative.casefold()
        if key in seen:
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_DUPLICATE_OBJECT")
        seen.add(key)


def verify_profile_backup(
    bundle_dir: str | Path, *, expected_manifest_sha256: str | None = None
) -> ProfileBackupVerification:
    """Verify a retained bundle without opening it as a running profile.

    An absent independent manifest digest is explicitly unauthenticated. A
    matching digest proves only that the caller named these bytes; it does not
    grant restore authority or path lineage.
    """
    path = Path(bundle_dir).expanduser().absolute()
    try:
        assert_owned_directory(path)
        manifest_path = path / "manifest.json"
        assert_regular_owned_file(manifest_path)
    except (OSError, PathGuardError) as exc:
        raise ProfileBackupError("PROFILE_BACKUP_BUNDLE_UNSAFE") from exc
    if expected_manifest_sha256 is not None and (
        type(expected_manifest_sha256) is not str or _SHA256.fullmatch(expected_manifest_sha256) is None
    ):
        raise ProfileBackupError("PROFILE_BACKUP_EXPECTED_HASH_INVALID")
    raw, _ = _json_file(manifest_path, _Deadline(30.0))
    actual_manifest_sha = _sha256_bytes(raw)
    authenticity = "AUTHENTICITY_UNVERIFIED"
    issues: list[str] = []
    if expected_manifest_sha256 is not None:
        if actual_manifest_sha != expected_manifest_sha256:
            issues.append("PROFILE_BACKUP_MANIFEST_HASH_MISMATCH")
            authenticity = "MISMATCH"
        else:
            authenticity = "HASH_MATCH_ONLY"
    body = _parse_json(raw)
    if (
        type(body) is not dict
        or type(body.get("schema")) is not str
        or body.get("schema") not in {
            MANIFEST_SCHEMA, MANIFEST_SCHEMA_V2, MANIFEST_SCHEMA_V3,
            MANIFEST_SCHEMA_V4, MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7,
            MANIFEST_SCHEMA_V8,
        }
        or body.get("status") not in ("INCOMPLETE", "COMPLETE")
    ):
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    manifest_schema = body["schema"]
    expected_fields = {
        "schema", "status", "backup_id", "captured_at_utc", "inventory_contract_id",
        "source", "cut", "objects", "references", "excluded", "unclassified", "issues",
    }
    if manifest_schema == MANIFEST_SCHEMA_V8:
        expected_fields.add("owner_cut_rows")
    if set(body) != expected_fields or body["inventory_contract_id"] != INVENTORY_CONTRACT:
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    if (
        type(body["objects"]) is not list or type(body["references"]) is not list
        or type(body["issues"]) is not list or type(body["excluded"]) is not list
        or type(body["unclassified"]) is not list or type(body["source"]) is not dict
        or type(body["cut"]) is not dict
        or (manifest_schema == MANIFEST_SCHEMA_V8 and type(body.get("owner_cut_rows")) is not list)
    ):
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    expected_source_fields = {"profile_id", "account_id", "profile_binding_sha256"}
    if manifest_schema == MANIFEST_SCHEMA_V8:
        expected_source_fields.add("root_identity")
    if set(body["source"]) != expected_source_fields:
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    if any(type(issue) is not str for issue in body["issues"]):
        raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
    _preflight_manifest_metadata(body)
    # A manifest's own issue list is diagnostic input, never a qualification
    # signal. Carry it into the recomputed result so a caller cannot turn an
    # incomplete capture into PASS by changing only status and its digest.
    issues.extend(body["issues"])
    if (
        not _ENTRY_CLOSURE_QUALIFIED
        and manifest_schema != MANIFEST_SCHEMA_V8
        and body["status"] == "COMPLETE"
    ):
        issues.append("PROFILE_BACKUP_COMPLETE_NOT_QUALIFIED")
    if manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        history_rows = [
            item for item in body["objects"]
            if type(item) is dict
            and item.get("relative_path") == _V6_RESTORE_ATTEMPT_HISTORY_PATH
        ]
        if len(history_rows) != 1:
            issues.append("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_SIDECAR_INVALID")
    registry_ids: set[str] = set()
    registry_object = next(
        (item for item in body["objects"] if type(item) is dict and item.get("relative_path") == "backtest/backtest-runs.json"),
        None,
    )
    registry_declared_class = _classify("backtest/backtest-runs.json", set(), manifest_schema)
    registry_is_approved = (
        type(registry_object) is dict
        and registry_declared_class == ("BACKTEST_RUN_REGISTRY", "PUBLIC_FILE")
        and registry_object.get("class_id") == registry_declared_class[0]
        and registry_object.get("format_id") == registry_declared_class[1]
        and registry_object.get("capture_method") == "EXACT_BYTES"
        and type(registry_object.get("artifact_bytes")) is int
        and type(registry_object.get("artifact_sha256")) is str
        and _SHA256.fullmatch(registry_object.get("artifact_sha256", "")) is not None
    )
    if registry_object is not None and registry_is_approved:
        registry_path = path / "backtest" / "backtest-runs.json"
        try:
            # Registry classification runs before the normal object loop.
            # Guard its ancestors here too, before inspecting any payload bytes.
            _bundle_entry_metadata(registry_path)
        except (OSError, PathGuardError, ProfileBackupError) as exc:
            raise ProfileBackupError("PROFILE_BACKUP_BUNDLE_UNSAFE") from exc
        try:
            registry_raw, _registry_stat = _json_file(registry_path, _Deadline(30.0))
            registry_ids = _read_registry(registry_raw)
        except Exception:
            issues.append("PROFILE_BACKUP_BACKTEST_REGISTRY_UNVERIFIED")
    elif registry_object is not None:
        issues.append("PROFILE_BACKUP_OBJECT_CLASS_INVALID")
    seen: set[str] = set()
    expected_paths: set[str] = {"manifest.json"}
    deadline = _Deadline(30.0)
    context: dict[str, Any] = {
        "bundle_root": path,
        "declared_objects": body["objects"],
        "source_profile": body["source"],
    }
    if manifest_schema == MANIFEST_SCHEMA_V8:
        context["owner_cut_rows"] = body["owner_cut_rows"]
        context["cut"] = body["cut"]
        context["source_root_identity"] = body["source"].get("root_identity")
        context["profile_lease_generation"] = body["cut"].get("lease_cut_generation")
        if authenticity == "HASH_MATCH_ONLY":
            context["archived_risk_sqlite_version"] = _v8_archived_risk_sqlite_version(body["objects"])
    verified_records: list[dict[str, Any]] = []
    for item in sorted(
        body["objects"],
        key=lambda value: (_PROFILE_ORDER.get(value.get("relative_path", ""), 100), value.get("relative_path", ""))
        if type(value) is dict else (100, ""),
    ):
        deadline.check()
        core_object_fields = {
            "relative_path", "class_id", "format_id", "capture_method", "validator_results",
        }
        artifact_fields = {"artifact_bytes", "artifact_sha256"}
        if type(item) is not dict or not core_object_fields <= set(item) or type(item.get("relative_path")) is not str:
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if not set(item) <= core_object_fields | artifact_fields or (
            bool(artifact_fields & set(item)) and not artifact_fields <= set(item)
        ):
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if type(item.get("validator_results")) is not list:
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        relative = item["relative_path"]
        if relative in seen:
            raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_DUPLICATE_OBJECT")
        seen.add(relative)
        pure = PurePosixPath(relative)
        if pure.is_absolute() or ".." in pure.parts or "\\" in relative:
            raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
        object_path = path.joinpath(*pure.parts)
        if pure.name.casefold() in _SECRET_NAMES_CASEFOLD:
            issues.append("PROFILE_BACKUP_SECRET_OBJECT_FORBIDDEN")
            try:
                if _bundle_entry_metadata(object_path) is not None:
                    expected_paths.add(relative)
            except (OSError, PathGuardError, ProfileBackupError):
                issues.append("PROFILE_BACKUP_BUNDLE_UNSAFE")
            continue
        expected_class = (
            (_V6_RESTORE_ATTEMPT_HISTORY_CLASS, _V6_RESTORE_ATTEMPT_HISTORY_FORMAT)
            if manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
            and relative == _V6_RESTORE_ATTEMPT_HISTORY_PATH
            else _classify(relative, registry_ids, manifest_schema)
        )
        if expected_class is None and manifest_schema == MANIFEST_SCHEMA_V8:
            expected_class = _profile_auxiliary_backup.classify_bundle_relative(relative)
        if expected_class is None or (item.get("class_id"), item.get("format_id")) != expected_class:
            issues.append("PROFILE_BACKUP_OBJECT_CLASS_INVALID")
            try:
                if _bundle_entry_metadata(object_path) is not None:
                    expected_paths.add(relative)
            except (OSError, PathGuardError, ProfileBackupError):
                issues.append("PROFILE_BACKUP_BUNDLE_UNSAFE")
            continue
        if expected_class is None:
            continue
        if (
            manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
            and relative == _V6_RESTORE_ATTEMPT_HISTORY_PATH
            and item.get("capture_method") != _V6_RESTORE_ATTEMPT_HISTORY_CAPTURE
        ):
            issues.append("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_CAPTURE_INVALID")
            continue
        if manifest_schema == MANIFEST_SCHEMA_V8:
            optional_sqlite = _profile_auxiliary_backup.optional_sqlite_class(relative)
            auxiliary_json = _profile_auxiliary_backup.classify_bundle_relative(relative)
            if optional_sqlite is not None and item.get("capture_method") != "SQLITE_BACKUP_API":
                issues.append("PROFILE_BACKUP_AUXILIARY_CAPTURE_METHOD_INVALID")
            if auxiliary_json is not None and item.get("capture_method") != "EXACT_BYTES":
                issues.append("PROFILE_BACKUP_AUXILIARY_CAPTURE_METHOD_INVALID")
        if type(item.get("artifact_bytes")) is not int or item["artifact_bytes"] < 0 or type(item.get("artifact_sha256")) is not str or _SHA256.fullmatch(item["artifact_sha256"]) is None:
            # Capture failures deliberately retain a manifest row without a
            # content digest. Keep the path visible, but never inspect bytes.
            if artifact_fields & set(item):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
            if not any(type(result) is dict and result.get("result") == "FAIL" for result in item["validator_results"]):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
            issues.append("PROFILE_BACKUP_OBJECT_CAPTURE_INCOMPLETE")
            for validation in item["validator_results"]:
                if type(validation) is dict and type(validation.get("detail_code")) is str:
                    issues.append(validation["detail_code"])
            try:
                if _bundle_entry_metadata(object_path) is not None:
                    expected_paths.add(relative)
            except (OSError, PathGuardError, ProfileBackupError):
                issues.append("PROFILE_BACKUP_BUNDLE_UNSAFE")
            continue
        if manifest_schema == MANIFEST_SCHEMA_V2 and relative in _V2_OWNER_SQLITE_RELATIVES:
            if (
                item.get("capture_method") != "SQLITE_BACKUP_API"
                or item.get("format_id") != "SQLITE"
                or len(item["validator_results"]) != 1
                or not _v2_dispatch_record_shape(item["validator_results"][0], relative)
            ):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if manifest_schema == MANIFEST_SCHEMA_V3 and relative in _V2_OWNER_SQLITE_RELATIVES:
            validator_shape = (
                _v3_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-risk.sqlite3" and len(item["validator_results"]) == 1
                else _v2_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-session.sqlite3" and len(item["validator_results"]) == 1
                else False
            )
            if (item.get("capture_method") != "SQLITE_BACKUP_API"
                    or item.get("format_id") != "SQLITE" or not validator_shape):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if manifest_schema == MANIFEST_SCHEMA_V4 and relative in _V2_OWNER_SQLITE_RELATIVES:
            validator_shape = (
                _v4_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-risk.sqlite3" and len(item["validator_results"]) == 1
                else _v2_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-session.sqlite3" and len(item["validator_results"]) == 1
                else False
            )
            if (item.get("capture_method") != "SQLITE_BACKUP_API"
                    or item.get("format_id") != "SQLITE" or not validator_shape):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if manifest_schema == MANIFEST_SCHEMA_V8 and relative in _V2_OWNER_SQLITE_RELATIVES:
            validator_shape = (
                _v8_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-risk.sqlite3" and len(item["validator_results"]) == 1
                else _v2_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-session.sqlite3" and len(item["validator_results"]) == 1
                else False
            )
            if (item.get("capture_method") != "SQLITE_BACKUP_API"
                    or item.get("format_id") != "SQLITE" or not validator_shape):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7} and relative in _V2_OWNER_SQLITE_RELATIVES:
            validator_shape = (
                _v4_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-risk.sqlite3" and len(item["validator_results"]) == 1
                else _v2_dispatch_record_shape(item["validator_results"][0], relative)
                if relative == "paper-session.sqlite3" and len(item["validator_results"]) == 1
                else False
            )
            if (item.get("capture_method") != "SQLITE_BACKUP_API"
                    or item.get("format_id") != "SQLITE" or not validator_shape):
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_INVALID")
        try:
            if not object_path.resolve(strict=True).is_relative_to(path.resolve(strict=True)):
                raise ProfileBackupError("PROFILE_BACKUP_PATH_ESCAPE")
            file_stat = _bundle_entry_metadata(object_path)
        except FileNotFoundError:
            issues.append("PROFILE_BACKUP_OBJECT_MISSING_OR_UNSAFE")
            continue
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupError("PROFILE_BACKUP_OBJECT_MISSING_OR_UNSAFE") from exc
        if file_stat is None:
            issues.append("PROFILE_BACKUP_OBJECT_MISSING_OR_UNSAFE")
            continue
        expected_paths.add(relative)
        disclosure_limit = (
            _profile_cold_validation.disclosure_object_byte_limit(item.get("class_id"))
            if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8} else None
        )
        if disclosure_limit is not None and file_stat.st_size > disclosure_limit:
            issues.append("PROFILE_BACKUP_DISCLOSURE_OBJECT_LIMIT_EXCEEDED")
            continue
        size, digest = _sha256_file(object_path, deadline)
        if size != item.get("artifact_bytes") or digest != item.get("artifact_sha256"):
            issues.append("PROFILE_BACKUP_OBJECT_HASH_MISMATCH")
        try:
            validations = _cold_object_validators(
                relative, object_path, item, context, body["source"], deadline, manifest_schema
            )
        except Exception as exc:
            validations = [{
                "validator_id": "profile-backup-cold-validator/1",
                "result": "FAIL",
                "detail_code": f"PROFILE_BACKUP_VALIDATION_{type(exc).__name__.upper()}",
            }]
        if (manifest_schema in {MANIFEST_SCHEMA_V4, MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
                and relative == "paper-risk.sqlite3"
                and _canonical(item["validator_results"]) != _canonical(validations)):
            issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
        if (
            manifest_schema == MANIFEST_SCHEMA_V8
            and relative == "strategy-workspace.sqlite3"
            and _canonical(item["validator_results"]) != _canonical(validations)
        ):
            issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
        if (
            manifest_schema == MANIFEST_SCHEMA_V8
            and (
                _profile_auxiliary_backup.optional_sqlite_class(relative) is not None
                or _profile_auxiliary_backup.classify_bundle_relative(relative) is not None
            )
            and _canonical(item["validator_results"]) != _canonical(validations)
        ):
            issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
        if (manifest_schema in {MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
                and relative == _V6_RESTORE_ATTEMPT_HISTORY_PATH
                and _canonical(item["validator_results"]) != _canonical(validations)):
            issues.append("PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_VALIDATION_MISMATCH")
        if relative == "paper.sqlite3":
            captured_ledger_validator = next((
                value for value in item["validator_results"]
                if type(value) is dict and type(value.get("finance_reference_facts")) is dict
            ), None)
            current_ledger_validator = next((
                value for value in validations
                if type(value) is dict and type(value.get("finance_reference_facts")) is dict
            ), None)
            if captured_ledger_validator is not None and (
                current_ledger_validator is None
                or _canonical(captured_ledger_validator["finance_reference_facts"])
                != _canonical(current_ledger_validator["finance_reference_facts"])
            ):
                issues.append("PROFILE_BACKUP_LEDGER_FINANCE_REFERENCE_CHANGED")
        for validation in validations:
            if validation.get("result") == "FAIL":
                issues.append(validation.get("detail_code", "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED"))
            elif validation.get("result") == "UNVERIFIED":
                issues.append(validation.get("detail_code", "PROFILE_BACKUP_OBJECT_UNVERIFIED"))
        verified = dict(item)
        verified["validator_results"] = validations
        verified_records.append(verified)
    if manifest_schema == MANIFEST_SCHEMA_V8:
        minute_replay = _minute_replay_cold_closure(path, body["objects"], deadline)
        issues.extend(minute_replay["issues"])
        verified_by_path = {record["relative_path"]: record for record in verified_records}
        for supplied in body["objects"]:
            relative = supplied["relative_path"]
            validation = minute_replay["validator_results"].get(relative)
            if validation is None:
                continue
            expected = [validation]
            if _canonical(supplied.get("validator_results")) != _canonical(expected):
                issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
            if relative in verified_by_path:
                verified_by_path[relative]["validator_results"] = expected
        try:
            _profile_auxiliary_backup.validate_auxiliary_bundle_closure(
                path, body["objects"],
            )
        except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
            issues.append(exc.code)
    archive_cold = _cold_archived_backtest_validation(path, verified_records, deadline)
    issues.extend(archive_cold["issues"])
    if manifest_schema == MANIFEST_SCHEMA_V8:
        context["configuration_digest"] = (
            _profile_backup_v8_session_configuration_digest(verified_records)
        )
    if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
            closure = _v5_build_import_view_closure(
                path, body["objects"], deadline, manifest_schema=manifest_schema,
            )
        else:
            closure = _v5_build_import_view_closure(path, body["objects"], deadline)
        context["v5_import_closure"] = closure
        issues.extend(closure["issues"])
        supplied_by_path = {
            item.get("relative_path"): item
            for item in body["objects"] if type(item) is dict
        }
        for record in verified_records:
            relative = record.get("relative_path")
            if relative == "import_views.sqlite3" and type(closure.get("index_validation")) is dict:
                record["validator_results"] = [closure["index_validation"]]
            elif relative in closure.get("content_validations", {}):
                hash_validation = next((
                    item for item in record.get("validator_results", [])
                    if type(item) is dict and item.get("validator_id") == "content-addressed-import-name/1"
                ), None)
                validators = [] if hash_validation is None else [hash_validation]
                validators.append(closure["content_validations"][relative])
                record["validator_results"] = validators
            if relative in {"import_views.sqlite3", *closure.get("content_validations", {}).keys()}:
                supplied = supplied_by_path.get(relative)
                if (
                    type(supplied) is dict
                    and _canonical(supplied.get("validator_results"))
                    != _canonical(record.get("validator_results"))
                ):
                    issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
    if manifest_schema in {MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
        disclosure_validation = _disclosure_cold_closure(
            path, body["objects"], deadline, manifest_schema=manifest_schema,
        )
        if disclosure_validation is not None:
            if disclosure_validation.get("result") == "FAIL":
                issues.append(
                    disclosure_validation.get("detail_code")
                    or "PROFILE_BACKUP_DISCLOSURE_COLD_COPY_FAILED"
                )
            supplied_by_path = {
                item.get("relative_path"): item
                for item in body["objects"] if type(item) is dict
            }
            verified_by_path = {
                item.get("relative_path"): item for item in verified_records
            }
            for relative, supplied in supplied_by_path.items():
                if type(supplied) is not dict or supplied.get("class_id") not in {
                    "DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT",
                }:
                    continue
                if type(supplied.get("artifact_sha256")) is str:
                    expected_results = [disclosure_validation]
                    if _canonical(supplied.get("validator_results")) != _canonical(expected_results):
                        issues.append("PROFILE_BACKUP_OBJECT_VALIDATION_FAILED")
                    verified = verified_by_path.get(relative)
                    if type(verified) is dict:
                        verified["validator_results"] = expected_results
    if body["status"] == "COMPLETE":
        # Future capture builds may qualify local capture status, but a verifier
        # still cannot issue restore permission or path lineage.
        if not body["cut"].get("asserted_before_manifest"):
            issues.append("PROFILE_BACKUP_CUT_INVALID")
    profile = context.get("profile")
    if profile is not None and body["source"].get("profile_binding_sha256") != profile.profile_binding:
        issues.append("PROFILE_BACKUP_SOURCE_FACT_MISMATCH")
    ledger_state = context.get("ledger_state")
    if ledger_state is not None and body["source"]["account_id"] != ledger_state.get("account_id"):
        issues.append("PROFILE_BACKUP_SOURCE_FACT_MISMATCH")
    recomputed_references = _validate_cross_references(
        context, verified_records, issues, manifest_schema
    )
    recomputed_references.extend(archive_cold["references"])
    recomputed_owner_cut_rows: list[dict[str, Any]] = []
    if manifest_schema == MANIFEST_SCHEMA_V8:
        recomputed_owner_cut_rows, owner_recompute_issues = (
            _recompute_profile_backup_v8_owner_rows(
                bundle_root=path, body=body, deadline=deadline,
                cold_context=context,
            )
        )
        issues.extend(owner_recompute_issues)
        try:
            if _canonical(recomputed_owner_cut_rows) != _canonical(body["owner_cut_rows"]):
                issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_NOT_REPRODUCED")
        except (TypeError, ValueError):
            issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID")
    verified_paths = {record.get("relative_path") for record in verified_records}
    missing_store_paths = sorted(_SQLITE_RELATIVES - verified_paths)
    missing_store_proven = (
        manifest_schema == MANIFEST_SCHEMA_V8
        and _v8_missing_store_paths_proven(
            missing_store_paths, recomputed_owner_cut_rows,
        )
    )
    if missing_store_paths and not missing_store_proven:
        recomputed_references.append({
            "source_object": "profile-namespace", "target_object": "lazy-stores",
            "relation": "missing-store-disposition", "compared": {},
            "validator_id": "profile-lazy-store-state/1", "result": "UNVERIFIED",
        })
        issues.append("PROFILE_BACKUP_STORE_STATE_UNVERIFIED")
        if manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}:
            issues.extend(_profile_cold_validation.lazy_store_absence_issues(missing_store_paths))
    sort_key = lambda item: (item["source_object"], item["target_object"], item["relation"])
    recomputed_references.sort(key=sort_key)
    supplied_references = body["references"]
    if any(
        type(ref) is not dict
        or set(ref) != {"source_object", "target_object", "relation", "compared", "validator_id", "result"}
        or any(type(ref.get(field)) is not str for field in ("source_object", "target_object", "relation", "validator_id", "result"))
        or type(ref.get("compared")) is not dict
        for ref in supplied_references
    ):
        issues.append("PROFILE_BACKUP_REFERENCE_SCHEMA_INVALID")
    else:
        try:
            normalized_supplied = sorted(supplied_references, key=sort_key)
            if _canonical(normalized_supplied) != _canonical(recomputed_references):
                issues.append("PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED")
        except (KeyError, TypeError):
            issues.append("PROFILE_BACKUP_REFERENCE_SCHEMA_INVALID")
    if authenticity != "HASH_MATCH_ONLY":
        issues.append("PROFILE_BACKUP_AUTHENTICITY_UNVERIFIED")
    if body["status"] != "COMPLETE":
        issues.append("PROFILE_BACKUP_CAPTURE_INCOMPLETE")
    actual_paths: set[str] = set()
    actual_directories: set[str] = set()
    stack = [path]
    while stack:
        deadline.check()
        directory = stack.pop()
        assert_owned_directory(directory)
        with os.scandir(directory) as scan:
            for entry in scan:
                entry_path = Path(entry.path)
                relative = _relative(entry_path, path)
                info = entry_path.lstat()
                if stat.S_ISLNK(info.st_mode) or _is_reparse(info):
                    issues.append("PROFILE_BACKUP_BUNDLE_UNSAFE")
                elif stat.S_ISDIR(info.st_mode):
                    actual_directories.add(relative)
                    stack.append(entry_path)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    actual_paths.add(relative)
                else:
                    issues.append("PROFILE_BACKUP_BUNDLE_UNSAFE")
    expected_directories: set[str] = set()
    for relative in expected_paths - {"manifest.json"}:
        parent = PurePosixPath(relative).parent
        while parent.as_posix() != ".":
            expected_directories.add(parent.as_posix())
            parent = parent.parent
    if actual_paths != expected_paths or actual_directories != expected_directories:
        issues.append("PROFILE_BACKUP_BUNDLE_INVENTORY_MISMATCH")
    cut_evidence = None
    if manifest_schema == MANIFEST_SCHEMA_V8:
        supplied_cut_evidence, supplied_cut_issues = _profile_backup_cut_evidence(
            body, manifest_sha256=actual_manifest_sha, owner_records=body["objects"],
            owner_rows=body["owner_cut_rows"],
        )
        recomputed_cut_evidence, recomputed_cut_issues = _profile_backup_cut_evidence(
            body, manifest_sha256=actual_manifest_sha, owner_records=verified_records,
            owner_rows=recomputed_owner_cut_rows,
        )
        issues.extend(supplied_cut_issues)
        issues.extend(recomputed_cut_issues)
        if (
            supplied_cut_evidence is None
            or recomputed_cut_evidence is None
            or supplied_cut_evidence != recomputed_cut_evidence
        ):
            issues.append("PROFILE_BACKUP_OWNER_CUT_EVIDENCE_NOT_REPRODUCED")
        elif not supplied_cut_issues and not recomputed_cut_issues:
            cut_evidence = recomputed_cut_evidence
    integrity_failure = any(
        any(marker in code for marker in ("MISMATCH", "INVALID", "UNSAFE", "FAILED", "FORBIDDEN", "ESCAPE"))
        for code in issues
    ) or (
        any(code.startswith("PROFILE_BACKUP_DISCLOSURE_") for code in issues)
    ) or (
        manifest_schema in {MANIFEST_SCHEMA_V5, MANIFEST_SCHEMA_V6, MANIFEST_SCHEMA_V7, MANIFEST_SCHEMA_V8}
        and any(
            type(ref) is dict
            and ref.get("validator_id") == _V5_IMPORT_VIEW_REFERENCE_VALIDATOR
            and ref.get("result") == "MISMATCH"
            for ref in recomputed_references
        )
    )
    v8_cut_qualified = (
        manifest_schema == MANIFEST_SCHEMA_V8
        and cut_evidence is not None
        and body["status"] == "COMPLETE"
        and authenticity == "HASH_MATCH_ONLY"
        and not issues
    )
    legacy_cut_qualified = (
        manifest_schema != MANIFEST_SCHEMA_V8
        and _ENTRY_CLOSURE_QUALIFIED
        and body["status"] == "COMPLETE"
        and authenticity == "HASH_MATCH_ONLY"
        and not issues
    )
    status = "FAIL" if integrity_failure else (
        "PASS" if v8_cut_qualified or legacy_cut_qualified else "INCOMPLETE"
    )
    return ProfileBackupVerification(
        status=status,
        authenticity=authenticity,
        restore_eligible=False,
        manifest_sha256=actual_manifest_sha,
        issues=tuple(sorted(set(issues))),
        cut_evidence=cut_evidence if status == "PASS" else None,
    )


def verify_profile_backup_cut(
    bundle_dir: str | Path,
    *,
    expected_manifest_sha256: str,
) -> ProfileBackupCutEvidence:
    """Cold-recompute the owner-bound V8 cut; never create live admission."""
    if type(expected_manifest_sha256) is not str or _SHA256.fullmatch(
        expected_manifest_sha256
    ) is None:
        raise ProfileBackupError("PROFILE_BACKUP_EXPECTED_HASH_INVALID")
    result = verify_profile_backup(
        bundle_dir, expected_manifest_sha256=expected_manifest_sha256,
    )
    if (
        result.status != "PASS"
        or result.authenticity != "HASH_MATCH_ONLY"
        or result.restore_eligible is not False
        or type(result.cut_evidence) is not ProfileBackupCutEvidence
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_EVIDENCE_INCOMPLETE")
    _register_profile_backup_cut_evidence_verification(result.cut_evidence)
    return result.cut_evidence


def prepare_profile_backup_owner_successor_rebindings(
    *,
    profile_cut_authority: object,
    authority_fence: object,
    authority_verified_cut_evidence: object,
    restore_target_grant: object,
    bundle_dir: str | Path,
    target_profile_lease: ProfileLease,
) -> tuple[OwnerPathRebinding, ...]:
    """Dispatch only the exact profile-bound owner fields to original owners."""
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileCutAuthorityFence,
        ProfileCutRevalidation,
        ProfileRestoreTargetGrant,
        _assert_profile_cut_authority_fence_current,
        _assert_profile_cut_revalidation_issued,
    )

    if (
        type(profile_cut_authority) is not ProfileCutAuthority
        or type(authority_fence) is not ProfileCutAuthorityFence
        or type(authority_verified_cut_evidence) is not ProfileCutRevalidation
        or type(restore_target_grant) is not ProfileRestoreTargetGrant
        or type(target_profile_lease) is not ProfileLease
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_CONTEXT_INVALID")
    try:
        revalidation = _assert_profile_cut_revalidation_issued(
            authority_verified_cut_evidence,
        )
        target_profile_lease.assert_owner()
        _assert_profile_cut_authority_fence_current(
            profile_cut_authority,
            authority_fence,
            authority_verified_cut_evidence=revalidation,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=None,
        )
    except Exception as exc:
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_PREFLIGHT_FENCE_INVALID") from exc
    if (
        authority_fence.receipt is not revalidation.receipt
        or authority_fence.grant is not restore_target_grant
        or Path(bundle_dir).expanduser().absolute() != authority_fence.bundle_dir
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_CONTEXT_INVALID")
    source_rows = {row.owner_id: row for row in revalidation.source_evidence.owners}
    rebind_specs = (
        (
            "BudgetStore", "aq_next.providers.budgeted", "BudgetStore",
            "budget_policy_events.profile_binding_hash",
            "BUDGET_PROFILE_BACKUP_OWNER_REBIND_NOT_REQUIRED",
        ),
        (
            "PaperScheduler", "aq_next.paper_scheduler", "PaperScheduler",
            "metadata.profile_binding",
            "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_NOT_REQUIRED",
        ),
        (
            "PaperSessionStore", "aq_next.paper_session", "PaperSessionStore",
            "metadata.body.profile_binding",
            "PROFILE_BACKUP_SESSION_OWNER_REBIND_NOT_REQUIRED",
        ),
    )
    prepared: list[OwnerPathRebinding] = []
    for owner_id, module_name, class_name, field_path, not_required_code in rebind_specs:
        source_row = source_rows.get(owner_id)
        if source_row is None:
            raise ProfileBackupError(
                f"PROFILE_BACKUP_OWNER_REBIND_SOURCE_ROW_MISSING:{owner_id}",
            )
        if source_row.disposition != "INITIALIZED":
            continue
        try:
            owner_module = __import__(module_name, fromlist=[class_name])
            owner_type = getattr(owner_module, class_name)
            rebind = getattr(owner_type, "rebind_profile_backup_v8_owner_path", None)
            if not callable(rebind):
                raise ProfileBackupError(
                    f"PROFILE_BACKUP_OWNER_REBIND_UNIMPLEMENTED:{owner_id}",
                )
            mapping = rebind(
                field_path=field_path,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_row,
                restore_target_grant=restore_target_grant,
                bundle_dir=Path(bundle_dir).expanduser().absolute(),
                target_profile_lease=target_profile_lease,
                authority_fence=authority_fence,
            )
        except Exception as exc:
            if getattr(exc, "code", None) == not_required_code or str(exc) == not_required_code:
                continue
            raise ProfileBackupError(
                f"PROFILE_BACKUP_OWNER_REBIND_UNVERIFIED:{owner_id}:{exc}",
            ) from exc
        if type(mapping) is not OwnerPathRebinding or mapping.owner_id != owner_id:
            raise ProfileBackupError(
                f"PROFILE_BACKUP_OWNER_REBIND_RESULT_INVALID:{owner_id}",
            )
        prepared.append(mapping)
        target_profile_lease.assert_owner()
        _assert_profile_cut_authority_fence_current(
            profile_cut_authority,
            authority_fence,
            authority_verified_cut_evidence=revalidation,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=None,
        )
    return tuple(sorted(prepared, key=lambda item: (item.owner_id, item.field_path)))


def verify_profile_backup_owner_successor(
    *,
    profile_cut_authority: object,
    authority_fence: object,
    authority_verified_cut_evidence: object,
    restore_target_grant: object,
    bundle_dir: str | Path,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object,
) -> ProfileBackupOwnerSuccessorEvidence:
    """Issue a current all-owner proof while the exact cut and Authority fence are held."""
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileCutAuthorityFence,
        ProfileCutRevalidation,
        ProfileRestoreTargetGrant,
        _assert_profile_cut_authority_fence_current,
        _assert_profile_cut_revalidation_issued,
    )

    if (
        type(profile_cut_authority) is not ProfileCutAuthority
        or type(authority_fence) is not ProfileCutAuthorityFence
        or type(target_profile_lease) is not ProfileLease
        or type(authority_verified_cut_evidence) is not ProfileCutRevalidation
        or type(restore_target_grant) is not ProfileRestoreTargetGrant
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_CONTEXT_INVALID")
    try:
        revalidation = _assert_profile_cut_revalidation_issued(
            authority_verified_cut_evidence,
        )
        _assert_profile_cut_authority_fence_current(
            profile_cut_authority,
            authority_fence,
            authority_verified_cut_evidence=revalidation,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
    except ProfileBackupError:
        raise
    except Exception as exc:
        raise ProfileBackupError(
            "PROFILE_BACKUP_OWNER_SUCCESSOR_FENCE_INVALID",
        ) from exc

    evidence = revalidation.source_evidence
    receipt = revalidation.receipt
    if (
        type(evidence) is not ProfileBackupCutEvidence
        or evidence.manifest_schema != MANIFEST_SCHEMA_V8
        or evidence.manifest_sha256 != receipt.manifest_sha256
        or evidence.profile_id != receipt.profile_id
        or evidence.account_id != receipt.account_id
        or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
        or evidence.lease_cut_generation != receipt.lease_cut_generation
        or authority_fence.receipt is not receipt
        or authority_fence.grant is not restore_target_grant
        or Path(bundle_dir).expanduser().absolute() != authority_fence.bundle_dir
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_CUT_EVIDENCE_INVALID")

    grant_sha256 = _sha256_bytes(_canonical(asdict(restore_target_grant)))
    cut_receipt_sha256 = _sha256_bytes(_canonical(asdict(receipt)))
    try:
        target_root_identity = ProfileBackupRootIdentity(**_v8_source_root_identity(
            target_profile_lease,
        ))
        if (
            target_root_identity.profile_binding_sha256
            != restore_target_grant.target_profile_binding
            or target_root_identity.volume_id != str(restore_target_grant.staging_root_device)
            or target_root_identity.file_id != str(restore_target_grant.staging_root_file_id)
            or restore_target_grant.cut_id != receipt.cut_id
            or restore_target_grant.cut_receipt_sha256 != cut_receipt_sha256
            or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
            or restore_target_grant.profile_id != evidence.profile_id
            or restore_target_grant.account_id != evidence.account_id
            or restore_target_grant.source_profile_binding != evidence.profile_binding_sha256
            or not _owner_successor_digest(restore_target_grant.marker_sha256)
        ):
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_TARGET_BINDING_INVALID")
    except ProfileBackupError:
        raise
    except Exception as exc:
        raise ProfileBackupError(
            "PROFILE_BACKUP_OWNER_SUCCESSOR_TARGET_BINDING_INVALID",
        ) from exc

    source_rows = {owner.owner_id: owner for owner in evidence.owners}
    if (
        len(source_rows) != len(_PROFILE_BACKUP_V8_OWNER_IDS)
        or set(source_rows) != _PROFILE_BACKUP_V8_OWNER_IDS
        or tuple(source_rows) != tuple(sorted(source_rows))
    ):
        raise ProfileBackupError("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_ROWS_INVALID")

    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
    current_rows: list[ProfileBackupOwnerSuccessorRow] = []
    checkpoint_rows: list[ProfileBackupOwnerSuccessorCheckpointRow] = []
    session_owner_successor: ProfileBackupOwnerSuccessorRow | None = None
    verification_specs = tuple(sorted(
        _PROFILE_BACKUP_V8_OWNER_CLASS_SPECS,
        key=lambda spec: (0 if spec[0] == "PaperSessionStore" else 1, spec[0]),
    ))
    for owner_id, module_name, class_name in verification_specs:
        source_owner_row = source_rows[owner_id]
        try:
            owner_module = __import__(module_name, fromlist=[class_name])
            owner_type = getattr(owner_module, class_name)
            verifier = getattr(owner_type, "verify_profile_backup_v8_owner_successor", None)
            current_validator = getattr(
                owner_type, "assert_profile_backup_v8_owner_successor_row_current", None,
            )
            if not callable(verifier) or not callable(current_validator):
                raise ProfileBackupError(
                    f"PROFILE_BACKUP_OWNER_SUCCESSOR_VERIFIER_MISSING:{owner_id}",
                )
            owner_kwargs = {
                "authority_verified_cut_evidence": revalidation,
                "authority_verified_owner_row": source_owner_row,
                "restore_target_grant": restore_target_grant,
                "bundle_dir": Path(bundle_dir).expanduser().absolute(),
                "target_profile_lease": target_profile_lease,
                "target_snapshot_cut": target_snapshot_cut,
            }
            if owner_id == "PaperCoordinator":
                if (
                    type(session_owner_successor) is not ProfileBackupOwnerSuccessorRow
                    or session_owner_successor.owner_id != "PaperSessionStore"
                ):
                    raise ProfileBackupError(
                        "PROFILE_BACKUP_COORDINATOR_SESSION_SUCCESSOR_REQUIRED",
                    )
                owner_kwargs["paper_session_owner_successor"] = session_owner_successor
            owner_row = verifier(
                **owner_kwargs,
            )
            if type(owner_row) is not ProfileBackupOwnerSuccessorRow:
                raise ProfileBackupError(
                    f"PROFILE_BACKUP_OWNER_SUCCESSOR_ROW_INVALID:{owner_id}",
                )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            current_kwargs = {
                "authority_verified_cut_evidence": revalidation,
                "restore_target_grant": restore_target_grant,
                "target_profile_lease": target_profile_lease,
                "target_snapshot_cut": target_snapshot_cut,
            }
            if owner_id == "PaperCoordinator":
                current_kwargs["paper_session_owner_successor"] = session_owner_successor
            current_validator(owner_row, **current_kwargs)
            if owner_id == "PaperSessionStore":
                session_owner_successor = owner_row
            checkpoint_row = owner_row.checkpoint_row
            source_absence_kind = (
                None if source_owner_row.disposition == "INITIALIZED"
                else "FILE_ABSENT" if not source_owner_row.owned_paths
                else "SHARED_NAMESPACE_ABSENT"
            )
            if (
                owner_row.owner_id != owner_id
                or checkpoint_row.owner_id != owner_id
                or checkpoint_row.source_disposition != source_owner_row.disposition
                or checkpoint_row.source_absence_kind != source_absence_kind
                or checkpoint_row.source_owner_head_sha256 != source_owner_row.head_sha256
                or owner_row.stable_target_semantic_head
                != checkpoint_row.target_owner_head_sha256
                or owner_row.current_target_proof_head == ""
                or owner_row.target_profile_id != evidence.profile_id
                or owner_row.target_account_id != evidence.account_id
                or owner_row.target_profile_binding != target_root_identity.profile_binding_sha256
                or owner_row.target_root_identity != target_root_identity
                or owner_row.source_cut_id != receipt.cut_id
                or owner_row.source_cut_receipt_sha256 != cut_receipt_sha256
                or owner_row.source_manifest_sha256 != evidence.manifest_sha256
                or owner_row.grant_id != restore_target_grant.grant_id
                or owner_row.grant_sha256 != grant_sha256
                or owner_row.stopped_marker_sha256 != restore_target_grant.marker_sha256
                or owner_row.target_lease_generation
                != getattr(target_snapshot_cut, "generation", None)
                or owner_row._target_profile_lease is not target_profile_lease
                or owner_row._target_snapshot_cut is not target_snapshot_cut
            ):
                raise ProfileBackupError(
                    f"PROFILE_BACKUP_OWNER_SUCCESSOR_ROW_BINDING_INVALID:{owner_id}",
                )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            current_rows.append(owner_row)
            checkpoint_rows.append(checkpoint_row)
        except ProfileBackupError:
            raise
        except Exception as exc:
            raise ProfileBackupError(
                f"PROFILE_BACKUP_OWNER_SUCCESSOR_UNVERIFIED:{owner_id}",
            ) from exc

    checkpoint_rows = sorted(checkpoint_rows, key=lambda row: row.owner_id)
    current_rows = sorted(current_rows, key=lambda row: row.owner_id)
    checkpoint = ProfileBackupOwnerSuccessorCheckpoint(
        schema_id=_OWNER_SUCCESSOR_CHECKPOINT_SCHEMA,
        policy_id=_OWNER_SUCCESSOR_POLICY,
        transition_kind=_OWNER_SUCCESSOR_TRANSITION,
        cut_id=receipt.cut_id,
        cut_receipt_sha256=cut_receipt_sha256,
        source_manifest_sha256=evidence.manifest_sha256,
        source_profile_id=evidence.profile_id,
        source_account_id=evidence.account_id,
        source_profile_binding=evidence.profile_binding_sha256,
        source_root_identity=evidence.source_root_identity,
        source_lease_generation=evidence.lease_cut_generation,
        target_profile_id=restore_target_grant.profile_id,
        target_account_id=restore_target_grant.account_id,
        target_profile_binding=restore_target_grant.target_profile_binding,
        target_root_identity=target_root_identity,
        grant_id=restore_target_grant.grant_id,
        grant_sha256=grant_sha256,
        stopped_marker_sha256=restore_target_grant.marker_sha256,
        stopped_state="STOPPED",
        owner_rows=tuple(checkpoint_rows),
    )
    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
    _assert_profile_cut_authority_fence_current(
        profile_cut_authority,
        authority_fence,
        authority_verified_cut_evidence=revalidation,
        restore_target_grant=restore_target_grant,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
    )
    return _issue_profile_backup_owner_successor_evidence(
        checkpoint=checkpoint,
        owner_rows=tuple(current_rows),
        target_profile_id=restore_target_grant.profile_id,
        target_account_id=restore_target_grant.account_id,
        target_profile_binding=target_root_identity.profile_binding_sha256,
        target_root_identity=target_root_identity,
        source_cut_id=receipt.cut_id,
        source_cut_receipt_sha256=cut_receipt_sha256,
        source_manifest_sha256=evidence.manifest_sha256,
        grant_id=restore_target_grant.grant_id,
        grant_sha256=grant_sha256,
        stopped_marker_sha256=restore_target_grant.marker_sha256,
        target_lease_generation=getattr(target_snapshot_cut, "generation", None),
        profile_cut_authority=profile_cut_authority,
        authority_fence=authority_fence,
        authority_verified_cut_evidence=revalidation,
        restore_target_grant=restore_target_grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
    )


def _register_profile_backup_cut_admission(
    capture: ProfileBackupReceipt,
    *,
    profile_lease: ProfileLease,
    cut_token: object,
    evidence: ProfileBackupCutEvidence,
) -> None:
    if (
        type(capture) is not ProfileBackupReceipt
        or type(profile_lease) is not ProfileLease
        or type(evidence) is not ProfileBackupCutEvidence
        or capture.status != "COMPLETE"
        or capture.manifest_installed is not True
        or type(capture.manifest_sha256) is not str
        or capture.cut_receipt is not None
        or capture.issues
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_INVALID")
    profile_lease.assert_snapshot_cut(cut_token)
    root_info = assert_owned_directory(Path(profile_lease.profile_root))
    if root_info is None:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID")
    try:
        from aq_next.paper_profile import profile_binding

        live_binding = profile_binding(profile_lease.profile_root)
    except Exception as exc:
        raise ProfileBackupError("PROFILE_BACKUP_SOURCE_IDENTITY_INVALID") from exc
    if (
        evidence.source_root_identity.profile_binding_sha256 != live_binding
        or evidence.source_root_identity.volume_id != str(int(root_info.st_dev))
        or evidence.source_root_identity.file_id != str(int(root_info.st_ino))
        or evidence.lease_cut_generation != getattr(cut_token, "generation", None)
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISMATCH")
    fresh = verify_profile_backup_cut(
        capture.bundle_path,
        expected_manifest_sha256=capture.manifest_sha256,
    )
    if fresh != evidence:
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISMATCH")
    identity = id(capture)
    with _PROFILE_BACKUP_CUT_ADMISSION_LOCK:
        existing = _PROFILE_BACKUP_CUT_ADMISSIONS.get(identity)
        if existing is not None:
            raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_DUPLICATE")
        _PROFILE_BACKUP_CUT_ADMISSIONS[identity] = _ProfileBackupCutAdmission(
            capture=capture,
            profile_lease=profile_lease,
            cut_token=cut_token,
            bundle_dir=Path(capture.bundle_path).absolute(),
            manifest_sha256=capture.manifest_sha256,
            evidence=evidence,
        )


def _discard_profile_backup_cut_admission(capture: ProfileBackupReceipt) -> None:
    with _PROFILE_BACKUP_CUT_ADMISSION_LOCK:
        admission = _PROFILE_BACKUP_CUT_ADMISSIONS.get(id(capture))
        if admission is not None and admission.capture is capture:
            admission.consumed = True
            _PROFILE_BACKUP_CUT_ADMISSIONS.pop(id(capture), None)


def _consume_profile_backup_cut_admission(
    capture: ProfileBackupReceipt,
) -> ProfileBackupCutEvidence:
    """Consume the one-shot live admission minted by exact V8 capture."""
    if type(capture) is not ProfileBackupReceipt:
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_INVALID")
    identity = id(capture)
    with _PROFILE_BACKUP_CUT_ADMISSION_LOCK:
        admission = _PROFILE_BACKUP_CUT_ADMISSIONS.get(identity)
        if admission is None or admission.capture is not capture or admission.consumed:
            raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISSING")
        # Consume before revalidation/signing. Any subsequent failure requires
        # a fresh source cut and cannot replay this receipt object.
        admission.consumed = True
        _PROFILE_BACKUP_CUT_ADMISSIONS.pop(identity, None)
    if (
        capture.status != "COMPLETE"
        or capture.manifest_installed is not True
        or capture.manifest_sha256 != admission.manifest_sha256
        or Path(capture.bundle_path).absolute() != admission.bundle_dir
        or capture.issues
        or capture.cut_receipt is not None
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISMATCH")
    admission.profile_lease.assert_snapshot_cut(admission.cut_token)
    root_info = assert_owned_directory(Path(admission.profile_lease.profile_root))
    if (
        root_info is None
        or admission.evidence.source_root_identity.volume_id != str(int(root_info.st_dev))
        or admission.evidence.source_root_identity.file_id != str(int(root_info.st_ino))
        or admission.evidence.lease_cut_generation
        != getattr(admission.cut_token, "generation", None)
    ):
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISMATCH")
    evidence = verify_profile_backup_cut(
        admission.bundle_dir,
        expected_manifest_sha256=admission.manifest_sha256,
    )
    if evidence != admission.evidence:
        raise ProfileBackupError("PROFILE_BACKUP_CUT_ADMISSION_MISMATCH")
    return evidence


__all__ = [
    "MANIFEST_SCHEMA", "MANIFEST_SCHEMA_V2", "MANIFEST_SCHEMA_V3", "MANIFEST_SCHEMA_V4",
    "MANIFEST_SCHEMA_V5", "MANIFEST_SCHEMA_V6", "MANIFEST_SCHEMA_V7",
    "MANIFEST_SCHEMA_V8", "ProfileBackupCutEvidence",
    "ProfileBackupOwnerEvidence", "ProfileBackupRootIdentity",
    "OwnerPathRebinding", "ProfileBackupOwnerSuccessorCheckpointRow",
    "ProfileBackupOwnerSuccessorCheckpoint", "ProfileBackupOwnerSuccessorRow",
    "ProfileBackupOwnerSuccessorEvidence",
    "ProfileBackupError", "ProfileBackupReceipt",
    "ProfileBackupVerification", "capture_profile_backup", "capture_profile_backup_v2", "capture_profile_backup_v3",
    "capture_profile_backup_v4", "capture_profile_backup_v5",
    "capture_profile_backup_v6", "capture_profile_backup_v7", "capture_profile_backup_v8",
    "verify_profile_backup", "verify_profile_backup_cut",
]
