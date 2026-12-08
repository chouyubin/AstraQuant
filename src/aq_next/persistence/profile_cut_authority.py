"""Persistent, owner-bound authority for D5 profile-cut receipts.

This module owns signatures and the detached authority event chain only. The
profile backup/restore owners continue to own capture, copy, rebind, and
publication. A signed cut is evidence of a specific backup-owner cut; it is
not runtime, activation, or order authority.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, is_dataclass
import base64
import hashlib
import hmac
import importlib
import json
import os
from pathlib import Path
import re
import secrets
import threading
import uuid
from typing import Any, Iterator
import weakref

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import (
    LOCK_FILE_NAME,
    ProfileLease,
    ProfileLeaseError,
)
from aq_next.providers.secret_store import (
    ProtectedSecretStore,
    SecretStorageError,
    atomic_write,
)
from aq_next.runtime_paths import user_data_dir


_AUTHORITY_ROOT_NAME = "profile-cut-authority"
_KEY_FILE_NAME = "profile-cut-signing-key.dpapi"
_EVENTS_FILE_NAME = "profile-cut-events.json"
_PENDING_EVENT_FILE_NAME = "profile-cut-pending-event.json"
_ANCHOR_SCHEMA = "AQN-PROFILE-CUT-AUTHORITY-ANCHOR/2"
_JOURNAL_SCHEMA = "AQN-PROFILE-CUT-AUTHORITY-JOURNAL/2"
_EVENT_SCHEMA = "AQN-PROFILE-CUT-AUTHORITY-EVENT/2"
_PENDING_EVENT_BLOB_SCHEMA = "AQN-PROFILE-CUT-AUTHORITY-PENDING-BLOB/1"
_PENDING_EVENT_REF_SCHEMA = "AQN-PROFILE-CUT-AUTHORITY-PENDING-REF/1"
_RECEIPT_SCHEMA = "AQN-PROFILE-CUT-RECEIPT/1"
_REVOCATION_SCHEMA = "AQN-PROFILE-CUT-REVOCATION/1"
_MIGRATION_RECORD_SCHEMA = "AQN-PROFILE-MIGRATION-RECORD/2"
_RESTORE_COMPLETION_SCHEMA = "AQN-PROFILE-RESTORE-COMPLETION/1"
_SUCCESSOR_CHECKPOINT_SCHEMA = "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT/1"
_TEST_SCOPE = "CONTROLLED_TEST"
_PRODUCTION_SCOPE = "PRODUCTION"
_ZERO_DIGEST = "0" * 64
_MAX_JOURNAL_BYTES = 32 * 1024 * 1024
_MAX_PENDING_EVENT_BYTES = _MAX_JOURNAL_BYTES
_MAX_ANCHOR_CHARS = 16000
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")
_REASON = re.compile(r"^[A-Z0-9_]{1,96}$")
_SUCCESSOR_POLICY_ID = "AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1"
_PROFILE_BACKUP_V8_SHARED_NAMESPACE_OWNER_PATHS = {
    "RiskLockStore": "paper-risk.sqlite3",
    "RiskEventStream": "paper-risk.sqlite3",
    "DailyNavSnapshotStore": "paper-risk.sqlite3",
    "RoundQuotaLedger": "paper-risk.sqlite3",
}
_SUCCESSOR_CHECKPOINT_FIELDS = frozenset({
    "schema_id", "policy_id", "transition_kind", "cut_id",
    "cut_receipt_sha256", "source_manifest_sha256", "source_profile_id",
    "source_account_id", "source_profile_binding", "source_root_identity",
    "source_lease_generation", "target_profile_id", "target_account_id",
    "target_profile_binding", "target_root_identity", "grant_id",
    "grant_sha256", "stopped_marker_sha256", "stopped_state", "owner_rows",
})
_SUCCESSOR_CHECKPOINT_ROW_FIELDS = frozenset({
    "schema_id", "policy_id", "owner_id", "source_disposition",
    "source_absence_kind", "target_disposition", "target_absence_kind",
    "source_semantic_payload", "target_semantic_payload",
    "source_semantic_sha256", "target_semantic_sha256", "comparison_kind",
    "source_owner_head_sha256", "target_owner_head_sha256", "path_rebindings",
})
_OWNER_PATH_REBINDING_FIELDS = frozenset({
    "schema_id", "owner_id", "field_path", "relative_path",
    "source_binding_sha256", "target_binding_sha256", "owner_operation_id",
    "owner_operation_schema_id", "source_proof_sha256",
    "target_lease_generation", "owner_seal",
})
_PROFILE_CUT_REVALIDATION_ISSUER = object()
_PROFILE_CUT_REVALIDATION_LOCK = threading.RLock()
_PROFILE_CUT_REVALIDATIONS: dict[int, tuple[weakref.ReferenceType, str]] = {}
_PROFILE_MIGRATION_REVALIDATION_ISSUER = object()
_PROFILE_MIGRATION_REVALIDATION_LOCK = threading.RLock()
_PROFILE_MIGRATION_REVALIDATIONS: dict[int, tuple[weakref.ReferenceType, str]] = {}
_PROFILE_CUT_AUTHORITY_FENCE_ISSUER = object()
_PROFILE_CUT_AUTHORITY_FENCE_LOCK = threading.RLock()
_PROFILE_CUT_AUTHORITY_FENCES: dict[int, tuple[weakref.ReferenceType, tuple[object, ...]]] = {}
_PROFILE_CUT_AUTHORITY_ROOT_LOCKS_GUARD = threading.Lock()
_PROFILE_CUT_AUTHORITY_ROOT_LOCKS: dict[str, Any] = {}
_PROFILE_CUT_AUTHORITY_LOCAL_LOCK_TIMEOUT_SECONDS = 5.0


def _profile_cut_authority_root_lock(root: str | Path):
    key = os.path.normcase(os.path.normpath(str(Path(root).expanduser().absolute())))
    with _PROFILE_CUT_AUTHORITY_ROOT_LOCKS_GUARD:
        return _PROFILE_CUT_AUTHORITY_ROOT_LOCKS.setdefault(key, threading.Lock())


class ProfileCutAuthorityError(RuntimeError):
    """Stable fail-closed error raised by the D5 profile-cut owner."""

    def __init__(self, code: str, message: str | None = None):
        self.code = code
        super().__init__(message or code)


def assert_profile_transfer_execution_allowed(*, profile_lease: ProfileLease) -> None:
    """Check the original Authority before new execution or configuration writes.

    This read does not initialize an Authority and never opens model/data
    credentials. Read-only status and protective stop actions do not call it.
    Transfer decisions are replayed from the existing authenticated journal;
    a missing local hint cannot clear a source retirement.
    """
    from aq_next.persistence.profile_transfer import read_profile_transfer_state

    state = read_profile_transfer_state(profile_lease=profile_lease)
    if state["execution_allowed"] is not True:
        raise ProfileCutAuthorityError(state["reason_code"] or "PROFILE_TRANSFER_STATE_INVALID")


def _is_profile_backup_v8_shared_namespace_absence(
    owner_id: object,
    owned_paths: object,
    expected_path: object,
) -> bool:
    return (
        type(owner_id) is str
        and owner_id in _PROFILE_BACKUP_V8_SHARED_NAMESPACE_OWNER_PATHS
        and expected_path == _PROFILE_BACKUP_V8_SHARED_NAMESPACE_OWNER_PATHS[owner_id]
        and owned_paths == (expected_path,)
    )


def _successor_checkpoint_stability_payload(payload: object) -> object:
    """Project a freshly reissued owner checkpoint onto stable migration facts.

    ``owner_seal`` on a path rebinding authenticates that owner's current proof.
    Original-owner verifiers check each newly issued seal before this comparison;
    the seal can change when the proof is refreshed, while the binding and source
    proof facts stay the same. The migration record still commits to the complete
    originally issued checkpoint through its stored digest.
    """
    if type(payload) is not dict:
        return payload
    rows = payload.get("owner_rows")
    if type(rows) is not list:
        return payload
    stable = dict(payload)
    stable_rows = []
    for row in rows:
        if type(row) is not dict:
            stable_rows.append(row)
            continue
        stable_row = dict(row)
        rebindings = row.get("path_rebindings")
        if type(rebindings) is list:
            stable_row["path_rebindings"] = [
                ({key: value for key, value in mapping.items() if key != "owner_seal"}
                 if type(mapping) is dict else mapping)
                for mapping in rebindings
            ]
        stable_rows.append(stable_row)
    stable["owner_rows"] = stable_rows
    return stable


@dataclass(frozen=True, slots=True)
class AuthorityIdentity:
    schema_id: str
    authority_id: str
    key_id: str
    scope: str


@dataclass(frozen=True, slots=True)
class ProfileCutReceipt:
    schema_id: str
    scope: str
    authority_id: str
    key_id: str
    cut_id: str
    cut_generation: int
    issued_sequence: int
    manifest_schema: str
    manifest_sha256: str
    inventory_sha256: str
    profile_id: str
    account_id: str
    profile_binding_sha256: str
    source_volume_id: str
    source_file_id: str
    lease_cut_generation: int
    owner_evidence_sha256: str
    signature: str


@dataclass(frozen=True, slots=True)
class ProfileCutRevocation:
    schema_id: str
    scope: str
    authority_id: str
    key_id: str
    cut_id: str
    receipt_sha256: str
    previous_cut_generation: int
    cut_generation: int
    issued_sequence: int
    reason_code: str
    signature: str
    event_sha256: str


@dataclass(frozen=True, slots=True, init=False, weakref_slot=True)
class ProfileCutRevalidation:
    receipt: ProfileCutReceipt
    source_evidence: object
    authority_sequence: int
    cut_generation: int
    _authority_seal: object = field(init=False, repr=False, compare=False)

    def __init__(
        self,
        *,
        receipt: ProfileCutReceipt,
        source_evidence: object,
        authority_sequence: int,
        cut_generation: int,
        _issuer_key: object | None = None,
    ) -> None:
        if _issuer_key is not _PROFILE_CUT_REVALIDATION_ISSUER:
            raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
        object.__setattr__(self, "receipt", receipt)
        object.__setattr__(self, "source_evidence", source_evidence)
        object.__setattr__(self, "authority_sequence", authority_sequence)
        object.__setattr__(self, "cut_generation", cut_generation)
        object.__setattr__(self, "_authority_seal", _PROFILE_CUT_REVALIDATION_ISSUER)


def _profile_cut_revalidation_payload(value: ProfileCutRevalidation) -> bytes:
    evidence = value.source_evidence
    evidence_body = asdict(evidence) if is_dataclass(evidence) else evidence
    return _canonical({
        "receipt": asdict(value.receipt),
        "source_evidence": evidence_body,
        "authority_sequence": value.authority_sequence,
        "cut_generation": value.cut_generation,
    })


def _register_profile_cut_revalidation(value: ProfileCutRevalidation) -> None:
    identity = id(value)
    digest = _sha256(_profile_cut_revalidation_payload(value))

    def forget(reference: weakref.ReferenceType, *, key: int = identity) -> None:
        with _PROFILE_CUT_REVALIDATION_LOCK:
            current = _PROFILE_CUT_REVALIDATIONS.get(key)
            if current is not None and current[0] is reference:
                _PROFILE_CUT_REVALIDATIONS.pop(key, None)

    reference = weakref.ref(value, forget)
    with _PROFILE_CUT_REVALIDATION_LOCK:
        _PROFILE_CUT_REVALIDATIONS[identity] = (reference, digest)


def _make_profile_cut_revalidation(
    *,
    receipt: ProfileCutReceipt,
    source_evidence: object,
    authority_sequence: int,
    cut_generation: int,
    allow_controlled_test: bool = False,
) -> ProfileCutRevalidation:
    if (
        type(receipt) is not ProfileCutReceipt
        or (receipt.scope != _PRODUCTION_SCOPE and not (
            allow_controlled_test and receipt.scope == _TEST_SCOPE
        ))
        or type(authority_sequence) is not int
        or type(cut_generation) is not int
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
    try:
        value = ProfileCutRevalidation(
            receipt=receipt,
            source_evidence=source_evidence,
            authority_sequence=authority_sequence,
            cut_generation=cut_generation,
            _issuer_key=_PROFILE_CUT_REVALIDATION_ISSUER,
        )
        _register_profile_cut_revalidation(value)
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED") from exc
    return value


def _assert_profile_cut_revalidation_integrity(
    value: object,
) -> ProfileCutRevalidation:
    if (
        type(value) is not ProfileCutRevalidation
        or getattr(value, "_authority_seal", None)
        is not _PROFILE_CUT_REVALIDATION_ISSUER
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
    with _PROFILE_CUT_REVALIDATION_LOCK:
        registered = _PROFILE_CUT_REVALIDATIONS.get(id(value))
        if registered is None or registered[0]() is not value:
            raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
        expected_digest = registered[1]
    try:
        observed_digest = _sha256(_profile_cut_revalidation_payload(value))
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_TAMPERED") from exc
    if not hmac.compare_digest(expected_digest, observed_digest):
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_TAMPERED")
    return value


def _profile_cut_authority_fence_identity(
    value: ProfileCutAuthorityFence,
) -> tuple[object, ...]:
    return (
        id(value._authority),
        id(value._authority_lease),
        id(value._secret_store),
        id(value._state),
        id(value.receipt),
        id(value.grant),
        str(value.bundle_dir),
        id(value.target_profile_lease),
        None if value.target_snapshot_cut is None else id(value.target_snapshot_cut),
        id(value.revalidation),
        value._thread_id,
    )


def _register_profile_cut_authority_fence(value: ProfileCutAuthorityFence) -> None:
    identity = id(value)
    facts = _profile_cut_authority_fence_identity(value)

    def forget(reference: weakref.ReferenceType, *, key: int = identity) -> None:
        with _PROFILE_CUT_AUTHORITY_FENCE_LOCK:
            current = _PROFILE_CUT_AUTHORITY_FENCES.get(key)
            if current is not None and current[0] is reference:
                _PROFILE_CUT_AUTHORITY_FENCES.pop(key, None)

    reference = weakref.ref(value, forget)
    with _PROFILE_CUT_AUTHORITY_FENCE_LOCK:
        _PROFILE_CUT_AUTHORITY_FENCES[identity] = (reference, facts)


def _make_profile_cut_authority_fence(
    *,
    authority: ProfileCutAuthority,
    authority_lease: ProfileLease,
    secret_store: ProtectedSecretStore,
    state: _AuthorityState,
    receipt: ProfileCutReceipt,
    grant: ProfileRestoreTargetGrant,
    bundle_dir: Path,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object | None,
    revalidation: ProfileCutRevalidation,
) -> ProfileCutAuthorityFence:
    fence = ProfileCutAuthorityFence(
        authority=authority,
        authority_lease=authority_lease,
        secret_store=secret_store,
        state=state,
        receipt=receipt,
        grant=grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
        revalidation=revalidation,
        _issuer_key=_PROFILE_CUT_AUTHORITY_FENCE_ISSUER,
    )
    _register_profile_cut_authority_fence(fence)
    return fence


def _close_profile_cut_authority_fence(value: ProfileCutAuthorityFence) -> None:
    with _PROFILE_CUT_AUTHORITY_FENCE_LOCK:
        registered = _PROFILE_CUT_AUTHORITY_FENCES.get(id(value))
        if registered is not None and registered[0]() is value:
            _PROFILE_CUT_AUTHORITY_FENCES.pop(id(value), None)
    object.__setattr__(value, "_active", False)


def _assert_profile_cut_authority_fence_current(
    authority: ProfileCutAuthority,
    authority_fence: ProfileCutAuthorityFence,
    *,
    authority_verified_cut_evidence: ProfileCutRevalidation,
    restore_target_grant: ProfileRestoreTargetGrant,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object | None,
    require_target_commit: bool = False,
) -> None:
    if (
        type(authority_fence) is not ProfileCutAuthorityFence
        or authority_fence._authority_seal is not _PROFILE_CUT_AUTHORITY_FENCE_ISSUER
        or not authority_fence._active
        or authority_fence._thread_id != threading.get_ident()
        or authority_fence._authority is not authority
        or authority_fence.grant is not restore_target_grant
        or authority_fence.target_profile_lease is not target_profile_lease
        or authority_fence.target_snapshot_cut is not target_snapshot_cut
        or authority_fence._state.scope != _PRODUCTION_SCOPE
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID")
    with _PROFILE_CUT_AUTHORITY_FENCE_LOCK:
        registered = _PROFILE_CUT_AUTHORITY_FENCES.get(id(authority_fence))
        if (
            registered is None
            or registered[0]() is not authority_fence
            or registered[1] != _profile_cut_authority_fence_identity(authority_fence)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID")
    try:
        target_profile_lease.assert_owner()
        authority_fence._authority_lease.assert_owner()
    except ProfileLeaseError as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID") from exc
    if target_snapshot_cut is not None:
        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except ProfileLeaseError as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_SNAPSHOT_CUT_INVALID") from exc
    elif require_target_commit:
        caller = threading.get_ident()
        with target_profile_lease._operation_changed:
            if target_profile_lease._commit_operations.get(caller, 0) <= 0:
                raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_COMMIT_FENCE_REQUIRED")
    try:
        if type(authority_verified_cut_evidence) is not ProfileCutRevalidation:
            raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
        current_revalidation = _assert_profile_cut_revalidation_issued(
            authority_verified_cut_evidence,
        )
        fence_revalidation = _assert_profile_cut_revalidation_issued(
            authority_fence.revalidation,
        )
        if (
            _profile_cut_revalidation_payload(current_revalidation)
            != _profile_cut_revalidation_payload(fence_revalidation)
            or current_revalidation.receipt is not authority_fence.receipt
            or current_revalidation.cut_generation
            != authority_fence._state.cut_generations.get(authority_fence.receipt.cut_id)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
        known_receipt = authority._require_receipt(
            authority_fence._state, authority_fence.receipt,
        )
        known_grant = authority._require_grant(
            authority_fence._state, restore_target_grant,
        )
        _require_grant_receipt_link(
            authority_fence._state, known_grant, known_receipt,
        )
        authority._check_grant_target(
            known_grant, target_profile_lease.profile_root,
        )
        anchor = authority._current_anchor(authority_fence._secret_store)
        if (
            anchor["authority_id"] != authority_fence._state.authority_id
            or anchor["key_id"] != authority_fence._state.key_id
            or anchor["sequence"] != authority_fence._state.sequence
            or anchor["head_sha256"] != authority_fence._state.head_sha256
            or anchor["pending"] is not None
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID")
        _verify_restore_target_marker_context(
            owner=authority._load_profile_backup_owner(),
            grant=known_grant,
            receipt=known_receipt,
            bundle_dir=authority_fence.bundle_dir,
            target_root=Path(target_profile_lease.profile_root).absolute(),
            target_is_published=True,
        )
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID") from exc


def _assert_profile_cut_revalidation_issued(
    value: object,
) -> ProfileCutRevalidation:
    value = _assert_profile_cut_revalidation_integrity(value)
    if value.receipt.scope == _TEST_SCOPE:
        raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
    if value.receipt.scope != _PRODUCTION_SCOPE:
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
    try:
        from aq_next.persistence.profile_backup import ProfileBackupCutEvidence

        if (
            type(value.source_evidence) is not ProfileBackupCutEvidence
            or value.authority_sequence < value.receipt.issued_sequence
            or value.cut_generation != value.receipt.cut_generation
            or not _evidence_matches_receipt(value.source_evidence, value.receipt)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED")
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_REVALIDATION_UNVERIFIED") from exc
    return value


def _assert_controlled_test_profile_cut_revalidation(
    value: object,
) -> ProfileCutRevalidation:
    value = _assert_profile_cut_revalidation_integrity(value)
    if value.receipt.scope != _TEST_SCOPE:
        raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
    return value


@dataclass(frozen=True, slots=True)
class ProfileRestoreTargetGrant:
    schema_id: str
    scope: str
    authority_id: str
    key_id: str
    grant_id: str
    cut_id: str
    cut_receipt_sha256: str
    cut_generation: int
    source_manifest_sha256: str
    profile_id: str
    account_id: str
    source_profile_binding: str
    target_profile_binding: str
    staging_root_device: int
    staging_root_file_id: int
    destination_path_sha256: str
    destination_parent_device: int
    destination_parent_file_id: int
    marker_sha256: str
    issued_sequence: int
    signature: str


@dataclass(frozen=True, slots=True)
class ProfileMigrationRecord:
    schema_id: str
    scope: str
    authority_id: str
    key_id: str
    migration_id: str
    cut_id: str
    grant_id: str
    cut_receipt_sha256: str
    target_profile_binding: str
    target_root_device: int
    target_root_file_id: int
    destination_path_sha256: str
    destination_parent_device: int
    destination_parent_file_id: int
    marker_sha256: str
    profile_id: str
    account_id: str
    adoption_target_lease_generation: int
    owner_successor_checkpoint: object
    owner_successor_sha256: str
    issued_sequence: int
    cut_generation: int
    signature: str


@dataclass(frozen=True, slots=True)
class ProfileRestoreCompletionRecord:
    schema_id: str
    scope: str
    authority_id: str
    key_id: str
    completion_id: str
    migration_id: str
    cut_id: str
    grant_id: str
    cut_receipt_sha256: str
    grant_sha256: str
    migration_sha256: str
    source_manifest_sha256: str
    target_profile_binding: str
    target_root_device: int
    target_root_file_id: int
    destination_path_sha256: str
    destination_parent_device: int
    destination_parent_file_id: int
    pending_marker_sha256: str
    profile_id: str
    account_id: str
    owner_successor_sha256: str
    adoption_target_lease_generation: int
    issued_sequence: int
    signature: str


@dataclass(frozen=True, slots=True, init=False, weakref_slot=True)
class ProfileMigrationRevalidation:
    record: ProfileMigrationRecord
    owner_successor: object
    authority_sequence: int
    cut_generation: int
    target_lease_generation: int
    _authority_seal: object = field(init=False, repr=False, compare=False)

    def __init__(
        self,
        *,
        record: ProfileMigrationRecord,
        owner_successor: object,
        authority_sequence: int,
        cut_generation: int,
        target_lease_generation: int,
        _issuer_key: object | None = None,
    ) -> None:
        if _issuer_key is not _PROFILE_MIGRATION_REVALIDATION_ISSUER:
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_UNVERIFIED")
        object.__setattr__(self, "record", record)
        object.__setattr__(self, "owner_successor", owner_successor)
        object.__setattr__(self, "authority_sequence", authority_sequence)
        object.__setattr__(self, "cut_generation", cut_generation)
        object.__setattr__(self, "target_lease_generation", target_lease_generation)
        object.__setattr__(
            self, "_authority_seal", _PROFILE_MIGRATION_REVALIDATION_ISSUER,
        )


@dataclass(slots=True)
class _AuthorityState:
    authority_id: str
    key_id: str
    scope: str
    key: bytes
    sequence: int
    head_sha256: str
    events: list[dict[str, Any]]
    receipts: dict[str, ProfileCutReceipt]
    receipt_digests: dict[str, str]
    cut_evidence: dict[str, object]
    revocations: dict[str, ProfileCutRevocation]
    cut_generations: dict[str, int]
    grants: dict[str, ProfileRestoreTargetGrant]
    migrations: dict[str, ProfileMigrationRecord]
    restore_completions: dict[str, ProfileRestoreCompletionRecord]
    transfer_controls: dict[str, dict[str, Any]] = field(default_factory=dict)
    transfer_requests: dict[str, dict[str, Any]] = field(default_factory=dict)
    transfer_packages: dict[str, dict[str, Any]] = field(default_factory=dict)
    transfer_source_cuts: dict[str, dict[str, Any]] = field(default_factory=dict)
    transfer_supersessions: dict[str, str] = field(default_factory=dict)

    @property
    def identity(self) -> AuthorityIdentity:
        return AuthorityIdentity(
            schema_id=_ANCHOR_SCHEMA,
            authority_id=self.authority_id,
            key_id=self.key_id,
            scope=self.scope,
        )


@dataclass(frozen=True, slots=True, init=False, weakref_slot=True)
class ProfileCutAuthorityFence:
    """Opaque, same-thread proof that one Authority lock is already held."""

    _authority: "ProfileCutAuthority"
    _authority_lease: ProfileLease
    _secret_store: ProtectedSecretStore
    _state: _AuthorityState
    receipt: ProfileCutReceipt
    grant: ProfileRestoreTargetGrant
    bundle_dir: Path
    target_profile_lease: ProfileLease
    target_snapshot_cut: object | None
    revalidation: ProfileCutRevalidation
    _thread_id: int
    _active: bool
    _authority_seal: object = field(init=False, repr=False, compare=False)

    def __init__(
        self,
        *,
        authority: "ProfileCutAuthority",
        authority_lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        state: _AuthorityState,
        receipt: ProfileCutReceipt,
        grant: ProfileRestoreTargetGrant,
        bundle_dir: Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object | None,
        revalidation: ProfileCutRevalidation,
        _issuer_key: object | None = None,
    ) -> None:
        if _issuer_key is not _PROFILE_CUT_AUTHORITY_FENCE_ISSUER:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_FENCE_INVALID")
        object.__setattr__(self, "_authority", authority)
        object.__setattr__(self, "_authority_lease", authority_lease)
        object.__setattr__(self, "_secret_store", secret_store)
        object.__setattr__(self, "_state", state)
        object.__setattr__(self, "receipt", receipt)
        object.__setattr__(self, "grant", grant)
        object.__setattr__(self, "bundle_dir", bundle_dir)
        object.__setattr__(self, "target_profile_lease", target_profile_lease)
        object.__setattr__(self, "target_snapshot_cut", target_snapshot_cut)
        object.__setattr__(self, "revalidation", revalidation)
        object.__setattr__(self, "_thread_id", threading.get_ident())
        object.__setattr__(self, "_active", True)
        object.__setattr__(
            self, "_authority_seal", _PROFILE_CUT_AUTHORITY_FENCE_ISSUER,
        )


class ProfileCutAuthority:
    """Per-operation access to an independently leased authority root.

    The object itself owns no OS lock. Every operation acquires the original
    ProfileLease for this root and releases it before returning. The restore
    fence is the sole context that intentionally retains that lease across its
    caller's stage/publish sequence.
    """

    __slots__ = ("_root", "_scope")

    def __init__(self, root: str | Path | None = None, *, _scope: str = _PRODUCTION_SCOPE):
        if _scope not in {_PRODUCTION_SCOPE, _TEST_SCOPE}:
            raise ValueError("invalid authority scope")
        selected = (
            Path(root).expanduser().absolute()
            if root is not None
            else (user_data_dir() / _AUTHORITY_ROOT_NAME).expanduser().absolute()
        )
        self._root = selected
        self._scope = _scope

    @classmethod
    def open(cls, root: str | Path | None = None) -> "ProfileCutAuthority":
        """Open production scope without provisioning or changing authority state."""
        return cls(root)

    @classmethod
    def _open_controlled_test(cls, root: str | Path) -> "ProfileCutAuthority":
        """Isolated TEST-scope lane. Its records can never pass production checks."""
        return cls(root, _scope=_TEST_SCOPE)

    @property
    def root(self) -> Path:
        return self._root

    def initialize(self) -> AuthorityIdentity:
        """Provision an empty root, or return its already-valid identity.

        Existing partial, unreadable, or tampered state is never reseeded.
        """
        with self._locked() as (lease, secret_store):
            try:
                raw_anchor = secret_store.read()
            except SecretStorageError as exc:
                raise ProfileCutAuthorityError(
                    "PROFILE_CUT_AUTHORITY_TAMPERED"
                ) from exc
            if raw_anchor:
                return self._load_state(lease, secret_store).identity
            events_path = self._events_path(lease)
            if events_path.exists() or self._unexpected_root_entries(lease):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            key = secrets.token_bytes(32)
            authority_id = str(uuid.uuid4())
            key_id = hashlib.sha256(key).hexdigest()
            anchor = {
                "schema_id": _ANCHOR_SCHEMA,
                "scope": self._scope,
                "authority_id": authority_id,
                "key_id": key_id,
                "key_b64": base64.b64encode(key).decode("ascii"),
                "sequence": 0,
                "head_sha256": _ZERO_DIGEST,
                "pending": None,
            }
            initial_state = _empty_state(anchor, key)
            # Install an empty, authority-bound journal before the DPAPI anchor.
            # If provisioning stops between writes, the orphan journal makes
            # the root visibly partial and prevents a later call from reseeding.
            self._write_journal(lease, initial_state, [])
            try:
                secret_store.save(_canonical(anchor).decode("utf-8"))
            except (SecretStorageError, ProfileLeaseError, OSError) as exc:
                raise ProfileCutAuthorityError(
                    "PROFILE_CUT_AUTHORITY_UNAVAILABLE"
                ) from exc
            return AuthorityIdentity(_ANCHOR_SCHEMA, authority_id, key_id, self._scope)

    def identity(self) -> AuthorityIdentity:
        with self._locked() as (lease, secret_store):
            return self._load_state(lease, secret_store).identity

    @contextmanager
    def preassembly_empty_history(self):
        """Hold the authority owner while an identity-less genesis account is preserved."""
        with self._locked() as (lease, secret_store):
            anchor = self._current_anchor(secret_store)
            if (anchor["pending"] is not None or os.path.lexists(self._pending_event_path(lease))
                    or anchor["sequence"] != 0):
                raise ProfileCutAuthorityError("PREASSEMBLY_AUTHORITY_HISTORY_PRESENT")
            state = self._load_state(lease, secret_store)
            if state.sequence != 0:
                raise ProfileCutAuthorityError("PREASSEMBLY_AUTHORITY_HISTORY_PRESENT")
            yield state.identity

    def _issue_controlled_test_cut(self) -> ProfileCutReceipt:
        """Create synthetic signatures only in the explicitly isolated TEST scope."""
        if self._scope != _TEST_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            sequence = state.sequence + 1
            unsigned = {
                "schema_id": _RECEIPT_SCHEMA,
                "scope": _TEST_SCOPE,
                "authority_id": state.authority_id,
                "key_id": state.key_id,
                "cut_id": str(uuid.uuid4()),
                "cut_generation": 1,
                "issued_sequence": sequence,
                "manifest_schema": "AQN-PROFILE-BACKUP-MANIFEST/8",
                "manifest_sha256": "1" * 64,
                "inventory_sha256": "2" * 64,
                "profile_id": "controlled-test-profile",
                "account_id": "controlled-test-account",
                "profile_binding_sha256": "3" * 64,
                "source_volume_id": "controlled-volume",
                "source_file_id": "controlled-file",
                "lease_cut_generation": 1,
                "owner_evidence_sha256": "4" * 64,
            }
            receipt = ProfileCutReceipt(**unsigned, signature=_sign(state.key, unsigned))
            self._append_event(
                lease,
                secret_store,
                state,
                "CUT_ISSUED",
                {"receipt": asdict(receipt)},
            )
            return receipt

    def _revalidate_controlled_test_cut(self, receipt: ProfileCutReceipt) -> None:
        if self._scope != _TEST_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            known = self._require_receipt(state, receipt)
            if known.cut_id in state.revocations:
                raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
            if state.cut_generations.get(known.cut_id) != known.cut_generation:
                raise ProfileCutAuthorityError("PROFILE_CUT_GENERATION_STALE")

    def _issue_controlled_test_revalidation(
        self,
        receipt: ProfileCutReceipt,
        *,
        source_evidence: object,
    ) -> ProfileCutRevalidation:
        """Mint a TEST-only sealed wrapper for identity/tamper regression tests."""
        if self._scope != _TEST_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            known = self._require_receipt(state, receipt)
            if known.scope != _TEST_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            if known.cut_id in state.revocations:
                raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
            if state.cut_generations.get(known.cut_id) != known.cut_generation:
                raise ProfileCutAuthorityError("PROFILE_CUT_GENERATION_STALE")
            return _make_profile_cut_revalidation(
                receipt=known,
                source_evidence=source_evidence,
                authority_sequence=state.sequence,
                cut_generation=state.cut_generations[known.cut_id],
                allow_controlled_test=True,
            )

    def issue_profile_cut(self, capture: object) -> ProfileCutReceipt:
        """Consume the real Backup owner's one-shot live-cut admission and sign it.

        The private owner function is intentionally called here (not supplied
        by the caller). It checks the active ProfileLease snapshot token and
        consumes the registered capture object exactly once.
        """
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        if getattr(capture, "cut_receipt", None) is not None:
            raise ProfileCutAuthorityError("PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            if state.scope != _PRODUCTION_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            profile_backup = self._load_profile_backup_owner()
            consume = getattr(profile_backup, "_consume_profile_backup_cut_admission", None)
            if not callable(consume):
                raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
            # Preserve the exact live-admission Lease for handoff qualification;
            # the original backup owner still validates and consumes it below.
            transfer_source_lease = None
            if state.transfer_controls:
                with profile_backup._PROFILE_BACKUP_CUT_ADMISSION_LOCK:
                    admission = profile_backup._PROFILE_BACKUP_CUT_ADMISSIONS.get(id(capture))
                    if admission is not None and admission.capture is capture and not admission.consumed:
                        transfer_source_lease = admission.profile_lease
            try:
                evidence = consume(capture)
            except ProfileCutAuthorityError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", "")
                mapped = (
                    "PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID"
                    if code in {
                        "PROFILE_BACKUP_RECEIPT_TYPE_INVALID",
                        "PROFILE_BACKUP_CUT_ADMISSION_INVALID",
                        "PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID",
                    }
                    else "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE"
                )
                raise ProfileCutAuthorityError(mapped) from exc
            evidence = self._require_cut_evidence(profile_backup, evidence)
            manifest_sha = getattr(capture, "manifest_sha256", None)
            bundle_dir = getattr(capture, "bundle_path", None)
            if (
                type(manifest_sha) is not str
                or _SHA256.fullmatch(manifest_sha) is None
                or type(bundle_dir) is not str
                or not bundle_dir
                or getattr(capture, "manifest_installed", None) is not True
                or getattr(capture, "cut_receipt", None) is not None
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID")
            cold = self._verify_cold_cut(profile_backup, bundle_dir, manifest_sha)
            if _canonical(asdict(cold)) != _canonical(asdict(evidence)):
                raise ProfileCutAuthorityError("PROFILE_CUT_MANIFEST_MISMATCH")
            self._validate_cut_evidence(profile_backup, evidence, manifest_sha)
            cut_id = str(uuid.uuid4())
            sequence = state.sequence + 1
            unsigned = {
                "schema_id": _RECEIPT_SCHEMA,
                "scope": _PRODUCTION_SCOPE,
                "authority_id": state.authority_id,
                "key_id": state.key_id,
                "cut_id": cut_id,
                "cut_generation": 1,
                "issued_sequence": sequence,
                "manifest_schema": evidence.manifest_schema,
                "manifest_sha256": evidence.manifest_sha256,
                "inventory_sha256": evidence.inventory_sha256,
                "profile_id": evidence.profile_id,
                "account_id": evidence.account_id,
                "profile_binding_sha256": evidence.profile_binding_sha256,
                "source_volume_id": evidence.source_root_identity.volume_id,
                "source_file_id": evidence.source_root_identity.file_id,
                "lease_cut_generation": evidence.lease_cut_generation,
                "owner_evidence_sha256": evidence.owner_evidence_sha256,
            }
            receipt = ProfileCutReceipt(
                **unsigned,
                signature=_sign(state.key, unsigned),
            )
            self._append_event(
                lease,
                secret_store,
                state,
                "CUT_ISSUED",
                {
                    "receipt": asdict(receipt),
                    "source_evidence": json.loads(_canonical(asdict(evidence))),
                },
            )
            if transfer_source_lease is not None:
                from aq_next.persistence.profile_transfer import _bind_transfer_source_cut

                _bind_transfer_source_cut(self, lease, secret_store, state, transfer_source_lease, receipt)
            return receipt

    def load_profile_cut(self, cut_id: str) -> ProfileCutReceipt:
        if type(cut_id) is not str or _ID.fullmatch(cut_id) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_RECEIPT_TYPE_INVALID")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            try:
                return state.receipts[cut_id]
            except KeyError as exc:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    @staticmethod
    def _select_unique_profile_cut(
        state: _AuthorityState,
        manifest_sha256: str,
    ) -> ProfileCutReceipt:
        matches = tuple(
            receipt
            for receipt in state.receipts.values()
            if receipt.manifest_sha256 == manifest_sha256
        )
        if not matches:
            raise ProfileCutAuthorityError("PROFILE_CUT_RECEIPT_NOT_FOUND")
        if len(matches) != 1:
            raise ProfileCutAuthorityError("PROFILE_CUT_RECEIPT_AMBIGUOUS")
        return matches[0]

    def find_profile_cut_by_manifest_sha256(
        self,
        manifest_sha256: str,
    ) -> ProfileCutReceipt:
        """Find the unique current receipt for a verified bundle manifest.

        This is a bounded lookup in the original authenticated Authority journal.
        It returns no eligibility proof; callers must revalidate the returned
        receipt against the selected bundle with ``revalidate_profile_cut``.
        """
        if type(manifest_sha256) is not str or _SHA256.fullmatch(manifest_sha256) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_MANIFEST_HASH_INVALID")
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            if state.scope != _PRODUCTION_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            receipt = self._select_unique_profile_cut(state, manifest_sha256)
            known = self._require_receipt(state, receipt)
            if known.cut_id in state.revocations:
                raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
            if state.cut_generations.get(known.cut_id) != known.cut_generation:
                raise ProfileCutAuthorityError("PROFILE_CUT_GENERATION_STALE")
            return known

    def load_profile_migration(self, migration_id: str) -> ProfileMigrationRecord:
        """Load an issued migration record from the authenticated Authority journal.

        This returns the signed historical record only. Call
        ``revalidate_migration`` to establish current source and target evidence.
        """
        if type(migration_id) is not str or _ID.fullmatch(migration_id) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            if state.scope != _PRODUCTION_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            record = state.migrations.get(migration_id)
            if record is None:
                raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
            owner = self._load_profile_backup_owner()
            return _require_migration_record(owner, state, record)

    def load_restore_target_grant(
        self,
        grant_id: str,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
    ) -> ProfileRestoreTargetGrant:
        """Load an issued grant only after validating its current target lease.

        The marker supplies only the lookup ID. The returned grant is rebuilt
        from the authenticated journal event and rechecked against the live
        target root, marker bytes, and current cut generation/revocation state.
        """
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        try:
            target_profile_lease.assert_owner()
        except ProfileLeaseError as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED") from exc
        if type(grant_id) is not str or _ID.fullmatch(grant_id) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._locked() as (lease, secret_store):
                state = self._load_state(lease, secret_store)
                if state.scope != _PRODUCTION_SCOPE:
                    raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
                grant = state.grants.get(grant_id)
                if grant is None:
                    raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
                known = self._require_grant(state, grant)
                receipt = state.receipts.get(known.cut_id)
                if receipt is None:
                    raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
                _require_grant_receipt_link(state, known, receipt)
                self._revalidate_cut_locked(state, receipt, bundle_dir=bundle_dir)
                target_root = Path(target_profile_lease.profile_root).absolute()
                self._check_grant_target(known, target_root)
                _verify_restore_target_marker_context(
                    owner=self._load_profile_backup_owner(),
                    grant=known,
                    receipt=receipt,
                    bundle_dir=Path(bundle_dir).expanduser().absolute(),
                    target_root=target_root,
                    target_is_published=True,
                )
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                return known

    def revalidate_profile_cut(
        self,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
    ) -> ProfileCutRevalidation:
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            return self._revalidate_cut_locked(
                state, receipt, bundle_dir=bundle_dir
            )

    def revoke_profile_cut(
        self,
        receipt: ProfileCutReceipt,
        *,
        reason_code: str,
    ) -> ProfileCutRevocation:
        if type(reason_code) is not str or _REASON.fullmatch(reason_code) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_REVOCATION_REASON_INVALID")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            known = self._require_receipt(state, receipt)
            if known.scope != self._scope:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            if known.cut_id in state.revocations:
                raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
            previous_generation = state.cut_generations[known.cut_id]
            sequence = state.sequence + 1
            unsigned = {
                "schema_id": _REVOCATION_SCHEMA,
                "scope": state.scope,
                "authority_id": state.authority_id,
                "key_id": state.key_id,
                "cut_id": known.cut_id,
                "receipt_sha256": _sha256(_canonical(asdict(known))),
                "previous_cut_generation": previous_generation,
                "cut_generation": previous_generation + 1,
                "issued_sequence": sequence,
                "reason_code": reason_code,
            }
            signed = {**unsigned, "signature": _sign(state.key, unsigned)}
            event = self._append_event(
                lease,
                secret_store,
                state,
                "CUT_REVOKED",
                {"revocation": signed},
            )
            return ProfileCutRevocation(
                **signed,
                event_sha256=event["event_sha256"],
            )

    @contextmanager
    def restore_fence(
        self,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
    ) -> Iterator["ProfileCutRestoreFence"]:
        """Hold only the authority-root lease across revalidation and publish.

        A target ProfileLease cannot span the stage rename because it binds its
        exact root path and file identity. The unique unpublished stage remains
        owned by the original Restore consumer; this fence serializes against
        revocation and verifies the source/grant/published identities.
        """
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            checked = self._revalidate_cut_locked(
                state, receipt, bundle_dir=bundle_dir
            )
            fence = ProfileCutRestoreFence(
                authority=self,
                lease=lease,
                secret_store=secret_store,
                state=state,
                receipt=checked.receipt,
                revalidation=checked,
                bundle_dir=Path(bundle_dir).expanduser().absolute(),
            )
            try:
                yield fence
            finally:
                fence._close()

    def revalidate_restore_target(
        self,
        grant: ProfileRestoreTargetGrant,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
    ) -> ProfileCutRevalidation:
        """Cold target check; caller holds the target ProfileLease first."""
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        target_profile_lease.assert_owner()
        self._require_profile_backup_method("verify_profile_backup_owner_successor")
        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._locked() as (lease, secret_store):
                state = self._load_state(lease, secret_store)
                known_receipt = self._require_receipt(state, receipt)
                known_grant = self._require_grant(state, grant)
                self._check_grant_target(grant, target_profile_lease.profile_root)
                _require_grant_receipt_link(state, known_grant, known_receipt)
                _verify_restore_target_marker_context(
                    owner=self._load_profile_backup_owner(),
                    grant=known_grant,
                    receipt=known_receipt,
                    bundle_dir=Path(bundle_dir).expanduser().absolute(),
                    target_root=Path(target_profile_lease.profile_root).absolute(),
                    target_is_published=True,
                )
                checked = self._revalidate_cut_locked(
                    state, known_receipt, bundle_dir=bundle_dir,
                )
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                return checked

    @contextmanager
    def _restore_target_fence(
        self,
        grant: ProfileRestoreTargetGrant,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object | None,
    ) -> Iterator[tuple[ProfileCutAuthorityFence, ProfileCutRevalidation]]:
        """Hold one Authority lease while original owners use the verified context.

        The target lease is already held by the caller. A final read fence is
        entered only after its one whole-profile snapshot cut. A preflight
        rebind fence uses ``target_snapshot_cut=None`` and must be followed by
        a fresh whole-profile cut and final fence.
        """
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            fence, revalidation = self._make_restore_target_fence(
                lease,
                secret_store,
                state,
                grant,
                receipt,
                bundle_dir=bundle_dir,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            try:
                yield fence, revalidation
            finally:
                _close_profile_cut_authority_fence(fence)

    def _make_restore_target_fence(
        self,
        authority_lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        state: _AuthorityState,
        grant: ProfileRestoreTargetGrant,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object | None,
    ) -> tuple[ProfileCutAuthorityFence, ProfileCutRevalidation]:
        """Create the fence while the caller already owns ``_locked()``."""
        if (
            type(target_profile_lease) is not ProfileLease
            or type(receipt) is not ProfileCutReceipt
            or type(grant) is not ProfileRestoreTargetGrant
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        target_profile_lease.assert_owner()
        if target_snapshot_cut is not None:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        known_receipt = self._require_receipt(state, receipt)
        known_grant = self._require_grant(state, grant)
        _require_grant_receipt_link(state, known_grant, known_receipt)
        self._check_grant_target(known_grant, target_profile_lease.profile_root)
        checked = self._revalidate_cut_locked(
            state, known_receipt, bundle_dir=bundle_dir,
        )
        owner = self._load_profile_backup_owner()
        _verify_restore_target_marker_context(
            owner=owner,
            grant=known_grant,
            receipt=known_receipt,
            bundle_dir=Path(bundle_dir).expanduser().absolute(),
            target_root=Path(target_profile_lease.profile_root).absolute(),
            target_is_published=True,
        )
        if target_snapshot_cut is not None:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        fence = _make_profile_cut_authority_fence(
            authority=self,
            authority_lease=authority_lease,
            secret_store=secret_store,
            state=state,
            receipt=known_receipt,
            grant=known_grant,
            bundle_dir=Path(bundle_dir).expanduser().absolute(),
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            revalidation=checked,
        )
        return fence, checked

    def record_restore_adoption(
        self,
        grant: ProfileRestoreTargetGrant,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
    ) -> ProfileMigrationRecord:
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        target_profile_lease.assert_owner()
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")

        # Original owners may perform only explicitly declared rebindings in
        # this preflight fence. Their writes run under the target Lease's
        # commit_operation. The final snapshot cut below rereads all owners.
        with self._restore_target_fence(
            grant,
            receipt,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=None,
        ) as (preflight_fence, preflight_revalidation):
            owner = self._load_profile_backup_owner()
            prepare_rebindings = getattr(
                owner, "prepare_profile_backup_owner_successor_rebindings", None,
            )
            verifier = getattr(owner, "verify_profile_backup_owner_successor", None)
            if not callable(verifier):
                raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
            target_profile_lease.assert_owner()
            if callable(prepare_rebindings):
                try:
                    prepared = prepare_rebindings(
                        profile_cut_authority=self,
                        authority_fence=preflight_fence,
                        authority_verified_cut_evidence=preflight_revalidation,
                        restore_target_grant=preflight_fence.grant,
                        bundle_dir=preflight_fence.bundle_dir,
                        target_profile_lease=target_profile_lease,
                    )
                except ProfileCutAuthorityError:
                    raise
                except Exception as exc:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED",
                    ) from exc
            else:
                # Missing owner rebind APIs mean that any binding mismatch
                # remains blocked by the final read-only composite.
                prepared = ()
            _validate_prepared_owner_rebindings(
                owner,
                prepared,
                target_profile_lease=target_profile_lease,
            )
            self._assert_owner_successor_fence_current(
                preflight_fence,
                authority_verified_cut_evidence=preflight_revalidation,
                restore_target_grant=preflight_fence.grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=None,
            )

        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._restore_target_fence(
                grant,
                receipt,
                bundle_dir=bundle_dir,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            ) as (authority_fence, revalidation):
                try:
                    successor = verifier(
                        profile_cut_authority=self,
                        authority_fence=authority_fence,
                        authority_verified_cut_evidence=revalidation,
                        restore_target_grant=authority_fence.grant,
                        bundle_dir=authority_fence.bundle_dir,
                        target_profile_lease=target_profile_lease,
                        target_snapshot_cut=target_snapshot_cut,
                    )
                    successor = _assert_profile_backup_owner_successor_evidence_issued(
                        owner, successor,
                    )
                    checkpoint = successor.checkpoint
                    checkpoint_payload = _profile_backup_owner_successor_checkpoint_payload(
                        owner, checkpoint,
                    )
                    checkpoint = _validate_successor_checkpoint_payload(
                        owner,
                        checkpoint_payload,
                        receipt=authority_fence.receipt,
                        grant=authority_fence.grant,
                    )
                except ProfileCutAuthorityError:
                    raise
                except Exception as exc:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED",
                    ) from exc
                self._assert_owner_successor_fence_current(
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=authority_fence.grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=target_snapshot_cut,
                )
                state = authority_fence._state
                prior_for_grant = [
                    candidate
                    for candidate in state.migrations.values()
                    if candidate.grant_id == authority_fence.grant.grant_id
                ]
                if prior_for_grant:
                    if len(prior_for_grant) != 1:
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_MIGRATION_RECORD_INVALID",
                        )
                    prior = _require_migration_record(
                        owner, state, prior_for_grant[0],
                    )
                    prior_checkpoint_payload = (
                        _profile_backup_owner_successor_checkpoint_payload(
                            owner, prior.owner_successor_checkpoint,
                        )
                    )
                    if (
                        _successor_checkpoint_stability_payload(
                            checkpoint_payload,
                        )
                        != _successor_checkpoint_stability_payload(
                            prior_checkpoint_payload,
                        )
                        or _sha256(_canonical(prior_checkpoint_payload))
                        != prior.owner_successor_sha256
                    ):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_MIGRATION_CHECKPOINT_CHANGED",
                        )
                    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                    return prior

                unsigned = {
                    "schema_id": _MIGRATION_RECORD_SCHEMA,
                    "scope": _PRODUCTION_SCOPE,
                    "authority_id": state.authority_id,
                    "key_id": state.key_id,
                    "migration_id": str(uuid.uuid4()),
                    "cut_id": authority_fence.receipt.cut_id,
                    "grant_id": authority_fence.grant.grant_id,
                    "cut_receipt_sha256": state.receipt_digests[
                        authority_fence.receipt.cut_id
                    ],
                    "target_profile_binding": authority_fence.grant.target_profile_binding,
                    "target_root_device": authority_fence.grant.staging_root_device,
                    "target_root_file_id": authority_fence.grant.staging_root_file_id,
                    "destination_path_sha256": authority_fence.grant.destination_path_sha256,
                    "destination_parent_device": authority_fence.grant.destination_parent_device,
                    "destination_parent_file_id": authority_fence.grant.destination_parent_file_id,
                    "marker_sha256": authority_fence.grant.marker_sha256,
                    "profile_id": authority_fence.grant.profile_id,
                    "account_id": authority_fence.grant.account_id,
                    "adoption_target_lease_generation": target_snapshot_cut.generation,
                    "owner_successor_checkpoint": checkpoint,
                    "owner_successor_sha256": _sha256(_canonical(checkpoint_payload)),
                    "issued_sequence": state.sequence + 1,
                    "cut_generation": authority_fence.grant.cut_generation,
                }
                record_body = _migration_record_body_from_values(
                    unsigned, checkpoint_payload,
                )
                migration_record = ProfileMigrationRecord(
                    **unsigned,
                    signature=_sign(state.key, record_body),
                )
                if not _valid_migration_record_shape(migration_record, owner):
                    raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
                _validate_migration_record_bindings(owner, state, migration_record)
                self._append_event(
                    authority_fence._authority_lease,
                    authority_fence._secret_store,
                    state,
                    "RESTORE_ADOPTION_RECORDED",
                    {"migration_record": _migration_record_payload(
                        owner, migration_record,
                    )},
                )
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                stored = state.migrations.get(migration_record.migration_id)
                if stored is None:
                    raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
                return stored

    def revalidate_migration(
        self,
        migration_record: ProfileMigrationRecord,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
    ) -> ProfileMigrationRevalidation:
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        target_profile_lease.assert_owner()
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        owner = self._load_profile_backup_owner()
        verifier = getattr(owner, "verify_profile_backup_owner_successor", None)
        if not callable(verifier):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        if type(migration_record) is not ProfileMigrationRecord:
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")

        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._locked() as (lease, secret_store):
                state = self._load_state(lease, secret_store)
                known_record = _require_migration_record(
                    owner, state, migration_record,
                )
                receipt = state.receipts.get(known_record.cut_id)
                grant = state.grants.get(known_record.grant_id)
                if receipt is None or grant is None:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_MIGRATION_RECORD_INVALID",
                    )
                authority_fence, revalidation = self._make_restore_target_fence(
                    lease,
                    secret_store,
                    state,
                    grant,
                    receipt,
                    bundle_dir=bundle_dir,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=target_snapshot_cut,
                )
                try:
                    try:
                        successor = verifier(
                            profile_cut_authority=self,
                            authority_fence=authority_fence,
                            authority_verified_cut_evidence=revalidation,
                            restore_target_grant=authority_fence.grant,
                            bundle_dir=authority_fence.bundle_dir,
                            target_profile_lease=target_profile_lease,
                            target_snapshot_cut=target_snapshot_cut,
                        )
                        successor = _assert_profile_backup_owner_successor_evidence_issued(
                            owner, successor,
                        )
                        current_checkpoint = _profile_backup_owner_successor_checkpoint_payload(
                            owner, successor.checkpoint,
                        )
                        saved_checkpoint = _profile_backup_owner_successor_checkpoint_payload(
                            owner, known_record.owner_successor_checkpoint,
                        )
                        if (
                            _successor_checkpoint_stability_payload(current_checkpoint)
                            != _successor_checkpoint_stability_payload(saved_checkpoint)
                            or _sha256(_canonical(saved_checkpoint))
                            != known_record.owner_successor_sha256
                        ):
                            raise ProfileCutAuthorityError(
                                "PROFILE_CUT_MIGRATION_CHECKPOINT_CHANGED",
                            )
                        _validate_successor_checkpoint_payload(
                            owner,
                            current_checkpoint,
                            receipt=receipt,
                            grant=grant,
                        )
                    except ProfileCutAuthorityError:
                        raise
                    except Exception as exc:
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED",
                        ) from exc
                    self._assert_owner_successor_fence_current(
                        authority_fence,
                        authority_verified_cut_evidence=revalidation,
                        restore_target_grant=authority_fence.grant,
                        target_profile_lease=target_profile_lease,
                        target_snapshot_cut=target_snapshot_cut,
                    )
                    result = _make_profile_migration_revalidation(
                        record=known_record,
                        owner_successor=successor,
                        authority_sequence=state.sequence,
                        cut_generation=state.cut_generations[known_record.cut_id],
                        target_lease_generation=target_snapshot_cut.generation,
                        owner=owner,
                    )
                    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                    return result
                finally:
                    _close_profile_cut_authority_fence(authority_fence)

    def record_restore_completion(
        self,
        migration_record: ProfileMigrationRecord,
        *,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        pending_marker_sha256: str,
    ) -> ProfileRestoreCompletionRecord:
        """Persist completion only after the original migration is revalidated."""
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        target_profile_lease.assert_owner()
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        if (
            type(migration_record) is not ProfileMigrationRecord
            or not _is_digest(pending_marker_sha256)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_COMPLETION_INVALID")
        owner = self._load_profile_backup_owner()
        verifier = getattr(owner, "verify_profile_backup_owner_successor", None)
        if not callable(verifier):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")

        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._locked() as (lease, secret_store):
                state = self._load_state(lease, secret_store)
                known_record = state.migrations.get(migration_record.migration_id)
                if (
                    known_record is None
                    or not _valid_migration_record_shape(known_record, owner)
                ):
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_MIGRATION_RECORD_INVALID",
                    )
                receipt = state.receipts.get(known_record.cut_id)
                grant = state.grants.get(known_record.grant_id)
                if receipt is None or grant is None:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_MIGRATION_RECORD_INVALID",
                    )
                existing = state.restore_completions.get(known_record.migration_id)
                if existing is not None:
                    # A crash can occur after the authenticated Authority event
                    # is durable but before the pending marker is replaced. In
                    # that case the event itself proves that the source cut,
                    # grant, and owner successor all passed validation. Resume
                    # only against the same signed migration, unchanged pending
                    # marker, and exact physical target identity; do not require
                    # a source cut that may since have been revoked.
                    try:
                        supplied_migration = _migration_record_payload(
                            owner, migration_record,
                        )
                        saved_migration = _migration_record_payload(
                            owner, known_record,
                        )
                        migration_matches = (
                            _canonical(supplied_migration)
                            == _canonical(saved_migration)
                            and _sha256(_canonical(saved_migration))
                            == existing.migration_sha256
                        )
                    except Exception as exc:
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_MIGRATION_RECORD_INVALID",
                        ) from exc
                    if (
                        not migration_matches
                        or not _valid_migration_record_shape(migration_record, owner)
                        or pending_marker_sha256 != grant.marker_sha256
                        or pending_marker_sha256 != known_record.marker_sha256
                    ):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                        )
                    target_root = Path(
                        target_profile_lease.profile_root
                    ).expanduser().absolute()
                    target_root_device, target_root_file_id = _directory_identity(
                        target_root,
                    )
                    parent_device, parent_file_id = _directory_identity(
                        target_root.parent,
                    )
                    target_key = os.path.normcase(os.path.normpath(str(target_root)))
                    if (
                        (target_root_device, target_root_file_id)
                        != (
                            known_record.target_root_device,
                            known_record.target_root_file_id,
                        )
                        or (parent_device, parent_file_id)
                        != (
                            known_record.destination_parent_device,
                            known_record.destination_parent_file_id,
                        )
                        or not hmac.compare_digest(
                            _sha256(target_key.encode("utf-8")),
                            known_record.destination_path_sha256,
                        )
                    ):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_TARGET_IDENTITY_MISMATCH",
                        )
                    expected_existing = {
                        "schema_id": _RESTORE_COMPLETION_SCHEMA,
                        "scope": _PRODUCTION_SCOPE,
                        "authority_id": state.authority_id,
                        "key_id": state.key_id,
                        "completion_id": known_record.migration_id,
                        "migration_id": known_record.migration_id,
                        "cut_id": known_record.cut_id,
                        "grant_id": known_record.grant_id,
                        "cut_receipt_sha256": known_record.cut_receipt_sha256,
                        "grant_sha256": _sha256(_canonical(asdict(grant))),
                        "migration_sha256": _sha256(_canonical(saved_migration)),
                        "source_manifest_sha256": receipt.manifest_sha256,
                        "target_profile_binding": grant.target_profile_binding,
                        "target_root_device": target_root_device,
                        "target_root_file_id": target_root_file_id,
                        "destination_path_sha256": known_record.destination_path_sha256,
                        "destination_parent_device": parent_device,
                        "destination_parent_file_id": parent_file_id,
                        "pending_marker_sha256": pending_marker_sha256,
                        "profile_id": known_record.profile_id,
                        "account_id": known_record.account_id,
                        "owner_successor_sha256": known_record.owner_successor_sha256,
                        "adoption_target_lease_generation": (
                            known_record.adoption_target_lease_generation
                        ),
                    }
                    existing_body = {
                        name: getattr(existing, name)
                        for name in ProfileRestoreCompletionRecord.__dataclass_fields__
                        if name not in {"signature", "issued_sequence"}
                    }
                    if existing_body != expected_existing:
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                        )
                    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                    return existing

                known_record = _require_migration_record(
                    owner, state, migration_record,
                )
                authority_fence, revalidation = self._make_restore_target_fence(
                    lease,
                    secret_store,
                    state,
                    grant,
                    receipt,
                    bundle_dir=bundle_dir,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=target_snapshot_cut,
                )
                try:
                    try:
                        successor = verifier(
                            profile_cut_authority=self,
                            authority_fence=authority_fence,
                            authority_verified_cut_evidence=revalidation,
                            restore_target_grant=authority_fence.grant,
                            bundle_dir=authority_fence.bundle_dir,
                            target_profile_lease=target_profile_lease,
                            target_snapshot_cut=target_snapshot_cut,
                        )
                        successor = _assert_profile_backup_owner_successor_evidence_issued(
                            owner, successor,
                        )
                        current_checkpoint = _profile_backup_owner_successor_checkpoint_payload(
                            owner, successor.checkpoint,
                        )
                        saved_checkpoint = _profile_backup_owner_successor_checkpoint_payload(
                            owner, known_record.owner_successor_checkpoint,
                        )
                        if (
                            _successor_checkpoint_stability_payload(current_checkpoint)
                            != _successor_checkpoint_stability_payload(saved_checkpoint)
                            or _sha256(_canonical(saved_checkpoint))
                            != known_record.owner_successor_sha256
                        ):
                            raise ProfileCutAuthorityError(
                                "PROFILE_CUT_MIGRATION_CHECKPOINT_CHANGED",
                            )
                        _validate_successor_checkpoint_payload(
                            owner,
                            current_checkpoint,
                            receipt=receipt,
                            grant=grant,
                        )
                    except ProfileCutAuthorityError:
                        raise
                    except Exception as exc:
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED",
                        ) from exc

                    self._assert_owner_successor_fence_current(
                        authority_fence,
                        authority_verified_cut_evidence=revalidation,
                        restore_target_grant=authority_fence.grant,
                        target_profile_lease=target_profile_lease,
                        target_snapshot_cut=target_snapshot_cut,
                    )
                    if (
                        pending_marker_sha256 != grant.marker_sha256
                        or pending_marker_sha256 != known_record.marker_sha256
                    ):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                        )
                    target_root = Path(target_profile_lease.profile_root).expanduser().absolute()
                    target_root_device, target_root_file_id = _directory_identity(target_root)
                    parent_device, parent_file_id = _directory_identity(target_root.parent)
                    target_key = os.path.normcase(os.path.normpath(str(target_root)))
                    if (
                        (target_root_device, target_root_file_id)
                        != (known_record.target_root_device, known_record.target_root_file_id)
                        or (parent_device, parent_file_id)
                        != (
                            known_record.destination_parent_device,
                            known_record.destination_parent_file_id,
                        )
                        or not hmac.compare_digest(
                            _sha256(target_key.encode("utf-8")),
                            known_record.destination_path_sha256,
                        )
                    ):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_TARGET_IDENTITY_MISMATCH",
                        )

                    unsigned = {
                        "schema_id": _RESTORE_COMPLETION_SCHEMA,
                        "scope": _PRODUCTION_SCOPE,
                        "authority_id": state.authority_id,
                        "key_id": state.key_id,
                        "completion_id": known_record.migration_id,
                        "migration_id": known_record.migration_id,
                        "cut_id": known_record.cut_id,
                        "grant_id": known_record.grant_id,
                        "cut_receipt_sha256": known_record.cut_receipt_sha256,
                        "grant_sha256": _sha256(_canonical(asdict(grant))),
                        "migration_sha256": _sha256(_canonical(
                            _migration_record_payload(owner, known_record)
                        )),
                        "source_manifest_sha256": receipt.manifest_sha256,
                        "target_profile_binding": grant.target_profile_binding,
                        "target_root_device": target_root_device,
                        "target_root_file_id": target_root_file_id,
                        "destination_path_sha256": known_record.destination_path_sha256,
                        "destination_parent_device": parent_device,
                        "destination_parent_file_id": parent_file_id,
                        "pending_marker_sha256": pending_marker_sha256,
                        "profile_id": known_record.profile_id,
                        "account_id": known_record.account_id,
                        "owner_successor_sha256": known_record.owner_successor_sha256,
                        "adoption_target_lease_generation": (
                            known_record.adoption_target_lease_generation
                        ),
                        "issued_sequence": state.sequence + 1,
                    }
                    existing = state.restore_completions.get(known_record.migration_id)
                    if existing is not None:
                        existing_body = {
                            name: getattr(existing, name)
                            for name in ProfileRestoreCompletionRecord.__dataclass_fields__
                            if name not in {"signature", "issued_sequence"}
                        }
                        expected_body = {
                            name: value for name, value in unsigned.items()
                            if name != "issued_sequence"
                        }
                        if existing_body != expected_body:
                            raise ProfileCutAuthorityError(
                                "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                            )
                        return existing

                    record = ProfileRestoreCompletionRecord(
                        **unsigned,
                        signature=_sign(state.key, unsigned),
                    )
                    if not _valid_restore_completion_record_shape(record):
                        raise ProfileCutAuthorityError(
                            "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                        )
                    self._append_event(
                        authority_fence._authority_lease,
                        authority_fence._secret_store,
                        state,
                        "RESTORE_ADOPTION_COMPLETED",
                        {"completion_record": asdict(record)},
                    )
                    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                    stored = state.restore_completions.get(known_record.migration_id)
                    if stored is None:
                        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
                    return stored
                finally:
                    _close_profile_cut_authority_fence(authority_fence)

    def load_restore_completion(
        self,
        migration_id: str,
    ) -> ProfileRestoreCompletionRecord:
        """Load a signed terminal record from the authenticated Authority journal."""
        if type(migration_id) is not str or _ID.fullmatch(migration_id) is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_COMPLETION_INVALID")
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        with self._locked() as (lease, secret_store):
            state = self._load_state(lease, secret_store)
            record = state.restore_completions.get(migration_id)
            if record is None:
                raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_COMPLETION_NOT_FOUND")
            return record

    def load_pending_restore_completion_migration(
        self,
        grant_id: str,
        *,
        pending_marker_sha256: str,
        target_profile_lease: ProfileLease,
    ) -> ProfileMigrationRecord:
        """Resolve an interrupted completion only for its exact pending target.

        The authenticated completion event proves that the migration passed
        current cut/grant/owner checks when it was appended. This historical
        lookup lets the original Restore consumer finish an already-authorized
        marker transition after a process restart, even if the source cut was
        revoked after that event. It grants no read or execution authority.
        """
        if type(target_profile_lease) is not ProfileLease:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_LEASE_REQUIRED")
        target_profile_lease.assert_owner()
        if (
            type(grant_id) is not str
            or _ID.fullmatch(grant_id) is None
            or not _is_digest(pending_marker_sha256)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_COMPLETION_INVALID")
        if self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")

        with target_profile_lease.snapshot_barrier() as target_snapshot_cut:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            with self._locked() as (lease, secret_store):
                state = self._load_state(lease, secret_store)
                candidates = [
                    record
                    for record in state.restore_completions.values()
                    if record.grant_id == grant_id
                    and record.pending_marker_sha256 == pending_marker_sha256
                ]
                if not candidates:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_RESTORE_COMPLETION_NOT_FOUND",
                    )
                if len(candidates) != 1:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                    )

                completion = candidates[0]
                migration = state.migrations.get(completion.migration_id)
                grant = state.grants.get(grant_id)
                if migration is None or grant is None:
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_AUTHORITY_TAMPERED",
                    )
                target_root = Path(
                    target_profile_lease.profile_root
                ).expanduser().absolute()
                target_root_device, target_root_file_id = _directory_identity(
                    target_root,
                )
                parent_device, parent_file_id = _directory_identity(
                    target_root.parent,
                )
                target_key = os.path.normcase(os.path.normpath(str(target_root)))
                owner = self._load_profile_backup_owner()
                migration_payload = _migration_record_payload(owner, migration)
                if (
                    not _valid_migration_record_shape(migration, owner)
                    or _sha256(_canonical(migration_payload))
                    != completion.migration_sha256
                    or grant.marker_sha256 != pending_marker_sha256
                    or grant.grant_id != completion.grant_id
                    or grant.profile_id != completion.profile_id
                    or grant.account_id != completion.account_id
                    or (target_root_device, target_root_file_id)
                    != (
                        completion.target_root_device,
                        completion.target_root_file_id,
                    )
                    or (parent_device, parent_file_id)
                    != (
                        completion.destination_parent_device,
                        completion.destination_parent_file_id,
                    )
                    or not hmac.compare_digest(
                        _sha256(target_key.encode("utf-8")),
                        completion.destination_path_sha256,
                    )
                ):
                    raise ProfileCutAuthorityError(
                        "PROFILE_CUT_RESTORE_COMPLETION_INVALID",
                    )
                target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
                return migration

    def _assert_owner_successor_fence_current(
        self,
        authority_fence: ProfileCutAuthorityFence,
        *,
        authority_verified_cut_evidence: ProfileCutRevalidation,
        restore_target_grant: ProfileRestoreTargetGrant,
        target_profile_lease: ProfileLease,
        target_snapshot_cut: object | None,
    ) -> None:
        _assert_profile_cut_authority_fence_current(
            self,
            authority_fence,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )

    def _revalidate_cut_locked(
        self,
        state: _AuthorityState,
        receipt: ProfileCutReceipt,
        *,
        bundle_dir: str | Path,
    ) -> ProfileCutRevalidation:
        known = self._require_receipt(state, receipt)
        if known.scope != _PRODUCTION_SCOPE or self._scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        if known.cut_id in state.revocations:
            raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
        if state.cut_generations.get(known.cut_id) != known.cut_generation:
            raise ProfileCutAuthorityError("PROFILE_CUT_GENERATION_STALE")
        profile_backup = self._load_profile_backup_owner()
        evidence = self._verify_cold_cut(
            profile_backup, bundle_dir, known.manifest_sha256
        )
        self._validate_cut_evidence(profile_backup, evidence, known.manifest_sha256)
        if not _evidence_matches_receipt(evidence, known):
            raise ProfileCutAuthorityError("PROFILE_CUT_MANIFEST_MISMATCH")
        persisted_evidence = state.cut_evidence.get(known.cut_id)
        if (
            persisted_evidence is None
            or _canonical(asdict(persisted_evidence))
            != _canonical(asdict(evidence))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
        return _make_profile_cut_revalidation(
            receipt=known,
            source_evidence=evidence,
            authority_sequence=state.sequence,
            cut_generation=state.cut_generations[known.cut_id],
        )

    def _require_receipt(
        self,
        state: _AuthorityState,
        receipt: ProfileCutReceipt,
    ) -> ProfileCutReceipt:
        if type(receipt) is not ProfileCutReceipt:
            raise ProfileCutAuthorityError("PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID")
        known = state.receipts.get(receipt.cut_id)
        if known is None:
            if receipt.scope == _TEST_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            raise ProfileCutAuthorityError("PROFILE_CUT_SIGNATURE_INVALID")
        if asdict(known) != asdict(receipt):
            raise ProfileCutAuthorityError("PROFILE_CUT_SIGNATURE_INVALID")
        body = _receipt_body(receipt)
        if not hmac.compare_digest(receipt.signature, _sign(state.key, body)):
            raise ProfileCutAuthorityError("PROFILE_CUT_SIGNATURE_INVALID")
        return known

    def _require_grant(
        self,
        state: _AuthorityState,
        grant: object,
    ) -> ProfileRestoreTargetGrant:
        if type(grant) is not ProfileRestoreTargetGrant or not _valid_grant_shape(grant):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        if grant.scope != _PRODUCTION_SCOPE:
            raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
        known = state.grants.get(grant.grant_id)
        if known is None or asdict(known) != asdict(grant):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        receipt = state.receipts.get(grant.cut_id)
        if (
            receipt is None
            or grant.cut_id in state.revocations
            or state.cut_generations.get(grant.cut_id) != grant.cut_generation
            or grant.cut_receipt_sha256 != _sha256(_canonical(asdict(receipt)))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
        if not hmac.compare_digest(grant.signature, _sign(state.key, _grant_body(grant))):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        return known

    def _load_profile_backup_owner(self):
        try:
            return importlib.import_module("aq_next.persistence.profile_backup")
        except Exception as exc:
            raise ProfileCutAuthorityError(
                "PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE"
            ) from exc

    def _require_profile_backup_method(self, name: str):
        owner = self._load_profile_backup_owner()
        method = getattr(owner, name, None)
        if not callable(method):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
        return owner, method

    def _verify_cold_cut(self, owner: Any, bundle_dir: str | Path, expected: str):
        verifier = getattr(owner, "verify_profile_backup_cut", None)
        if not callable(verifier):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
        try:
            evidence = verifier(
                bundle_dir,
                expected_manifest_sha256=expected,
            )
        except ProfileCutAuthorityError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", "")
            mapped = (
                "PROFILE_CUT_MANIFEST_MISMATCH"
                if "MANIFEST" in str(code)
                else "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE"
            )
            raise ProfileCutAuthorityError(mapped) from exc
        return self._require_cut_evidence(owner, evidence)

    @staticmethod
    def _require_cut_evidence(owner: Any, evidence: object):
        evidence_type = getattr(owner, "ProfileBackupCutEvidence", None)
        if evidence_type is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
        if type(evidence) is not evidence_type:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
        owner_ids = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_IDS", None)
        owner_paths = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_PATHS", None)
        absence_head = getattr(owner, "_v8_absence_head_sha256", None)
        if (
            not isinstance(owner_ids, (set, frozenset))
            or len(owner_ids) != 16
            or type(owner_paths) is not dict
            or set(owner_paths) != set(owner_ids)
            or not callable(absence_head)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
        try:
            root_type = owner.ProfileBackupRootIdentity
            row_type = owner.ProfileBackupOwnerEvidence
            if type(evidence.source_root_identity) is not root_type:
                raise ValueError
            if type(evidence.owners) is not tuple or not evidence.owners:
                raise ValueError
            if any(type(row) is not row_type for row in evidence.owners):
                raise ValueError
            if tuple(sorted(evidence.owners, key=lambda row: row.owner_id)) != evidence.owners:
                raise ValueError
            if len({row.owner_id for row in evidence.owners}) != len(evidence.owners):
                raise ValueError
            if {row.owner_id for row in evidence.owners} != set(owner_ids):
                raise ValueError
            if any(
                not _is_text(row.owner_id)
                or row.owner_id not in owner_ids
                or not _is_text(row.schema_id)
                or type(row.schema_version) is not int
                or row.schema_version <= 0
                or type(row.owned_paths) is not tuple
                or tuple(sorted(row.owned_paths)) != row.owned_paths
                or len(set(row.owned_paths)) != len(row.owned_paths)
                or any(not _is_text(path) for path in row.owned_paths)
                or not _is_digest(row.head_sha256)
                or row.validation_result != "PASS"
                for row in evidence.owners
            ):
                raise ValueError
            shared_namespace_absence = False
            for row in evidence.owners:
                expected_path = owner_paths.get(row.owner_id)
                if not _is_text(expected_path):
                    raise ValueError
                if row.disposition == "INITIALIZED":
                    if not row.owned_paths or expected_path not in row.owned_paths:
                        raise ValueError
                    continue
                if row.disposition != "NOT_INITIALIZED":
                    raise ValueError
                if row.owned_paths == ():
                    absence_kind = "FILE_ABSENT"
                elif _is_profile_backup_v8_shared_namespace_absence(
                    row.owner_id, row.owned_paths, expected_path,
                ):
                    absence_kind = "SHARED_NAMESPACE_ABSENT"
                    shared_namespace_absence = True
                else:
                    raise ValueError
                if absence_kind == "FILE_ABSENT":
                    try:
                        expected_absence_head = absence_head(
                            owner_id=row.owner_id,
                            schema_id=row.schema_id,
                            owned_path=expected_path,
                            expected_account_id=evidence.account_id,
                            absence_kind=absence_kind,
                            source_root_identity=asdict(evidence.source_root_identity),
                            profile_lease_generation=evidence.lease_cut_generation,
                        )
                    except Exception as exc:
                        raise ValueError from exc
                    if not hmac.compare_digest(expected_absence_head, row.head_sha256):
                        raise ValueError
                # SHARED_NAMESPACE_ABSENT heads are owner-specific and include
                # each owner's cold-verified namespace witness; the global
                # FILE_ABSENT hash is not their proof format.
            if shared_namespace_absence:
                policy_row = next(
                    (row for row in evidence.owners if row.owner_id == "RiskPolicyStore"),
                    None,
                )
                if policy_row is None or policy_row.disposition != "INITIALIZED":
                    raise ValueError
            if (
                evidence.schema_id != "AQN-PROFILE-BACKUP-CUT-EVIDENCE/1"
                or evidence.manifest_schema != "AQN-PROFILE-BACKUP-MANIFEST/8"
                or not _is_digest(evidence.manifest_sha256)
                or not _is_digest(evidence.inventory_sha256)
                or not _is_digest(evidence.profile_binding_sha256)
                or evidence.source_root_identity.profile_binding_sha256 != evidence.profile_binding_sha256
                or not _is_digest(evidence.owner_evidence_sha256)
                or not _is_text(evidence.profile_id)
                or not _is_text(evidence.account_id)
                or type(evidence.lease_cut_generation) is not int
                or evidence.lease_cut_generation <= 0
            ):
                raise ValueError
            owner_rows_digest = _sha256(
                _canonical([asdict(row) for row in evidence.owners])
            )
            if not hmac.compare_digest(owner_rows_digest, evidence.owner_evidence_sha256):
                raise ValueError
            if not _is_text(evidence.source_root_identity.volume_id) or not _is_text(
                evidence.source_root_identity.file_id
            ):
                raise ValueError
        except (AttributeError, TypeError, ValueError) as exc:
            raise ProfileCutAuthorityError(
                "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE"
            ) from exc
        return evidence

    @staticmethod
    def _validate_cut_evidence(
        owner: Any,
        evidence: object,
        expected_manifest_sha256: str,
    ):
        """Bind a previously cold-verified V8 proof to its complete owner registry.

        Callers must first obtain this evidence from ``_verify_cold_cut``. This
        boundary then reuses the owner-type and digest checks and binds the
        proof to the exact expected manifest and closed owner/path registry.
        """
        checked = ProfileCutAuthority._require_cut_evidence(owner, evidence)
        if (
            not _is_digest(expected_manifest_sha256)
            or not hmac.compare_digest(
                checked.manifest_sha256, expected_manifest_sha256,
            )
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_MANIFEST_MISMATCH")

        owner_manifest_schema = getattr(owner, "MANIFEST_SCHEMA_V8", None)
        owner_ids = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_IDS", None)
        owner_paths = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_PATHS", None)
        if (
            type(owner_manifest_schema) is not str
            or not owner_manifest_schema
            or not isinstance(owner_ids, (set, frozenset))
            or len(owner_ids) != 16
            or not isinstance(owner_paths, dict)
            or set(owner_paths) != set(owner_ids)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE")
        if checked.manifest_schema != owner_manifest_schema:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")

        rows_by_id = {row.owner_id: row for row in checked.owners}
        if set(rows_by_id) != set(owner_ids):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
        for owner_id in owner_ids:
            expected_path = owner_paths.get(owner_id)
            row = rows_by_id[owner_id]
            if not _is_text(expected_path):
                raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
            if row.disposition == "INITIALIZED":
                if expected_path not in row.owned_paths:
                    raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
            elif row.owned_paths == ():
                continue
            elif not _is_profile_backup_v8_shared_namespace_absence(
                owner_id, row.owned_paths, expected_path,
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE")
        return checked

    def _events_path(self, lease: ProfileLease) -> Path:
        path = self._root / _EVENTS_FILE_NAME
        try:
            lease.assert_owner()
            return lease.assert_store_path(path)
        except (ProfileLeaseError, OSError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _unexpected_root_entries(self, lease: ProfileLease) -> tuple[str, ...]:
        try:
            lease.assert_owner()
            return tuple(sorted(
                child.name
                for child in self._root.iterdir()
                if child.name not in {LOCK_FILE_NAME}
            ))
        except (OSError, ProfileLeaseError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _unexpected_initialized_root_entries(self, lease: ProfileLease) -> tuple[str, ...]:
        known = {
            LOCK_FILE_NAME,
            _KEY_FILE_NAME,
            _EVENTS_FILE_NAME,
            _PENDING_EVENT_FILE_NAME,
        }
        try:
            lease.assert_owner()
            return tuple(sorted(
                child.name for child in self._root.iterdir() if child.name not in known
            ))
        except (OSError, ProfileLeaseError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _load_state(
        self,
        lease: ProfileLease,
        secret_store: ProtectedSecretStore,
    ) -> _AuthorityState:
        try:
            raw_anchor = secret_store.read()
        except (SecretStorageError, ProfileLeaseError, OSError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
        if not raw_anchor:
            if self._events_path(lease).exists() or self._unexpected_root_entries(lease):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNINITIALIZED")
        anchor = _parse_anchor(raw_anchor)
        if anchor["scope"] != self._scope:
            if anchor["scope"] == _TEST_SCOPE or self._scope == _TEST_SCOPE:
                raise ProfileCutAuthorityError("PROFILE_CUT_TEST_ISSUER_DENIED")
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        key = _decode_key(anchor["key_b64"])
        key_id = hashlib.sha256(key).hexdigest()
        if not hmac.compare_digest(key_id, anchor["key_id"]):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        if self._unexpected_initialized_root_entries(lease):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        journal_path = self._events_path(lease)
        journal_raw = self._read_journal_bytes(lease, journal_path)
        if journal_raw is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        events = _parse_journal(journal_raw, anchor)
        state = _derive_state(anchor, key, events)
        pending = anchor["pending"]
        if pending is not None:
            state = self._recover_pending(
                lease, secret_store, anchor, state, pending, journal_path
            )
            anchor = self._current_anchor(secret_store)
        else:
            state = self._recover_orphan_pending_event(
                lease, secret_store, anchor, state, journal_path,
            )
            anchor = self._current_anchor(secret_store)
        if (
            state.sequence != anchor["sequence"]
            or state.head_sha256 != anchor["head_sha256"]
            or anchor["pending"] is not None
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        return state

    def _read_journal_bytes(self, lease: ProfileLease, path: Path) -> bytes | None:
        try:
            lease.assert_owner()
            try:
                info = assert_regular_owned_file(path, allow_missing=True)
            except (PathGuardError, OSError) as exc:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
            if info is None:
                return None
            if info.st_size > _MAX_JOURNAL_BYTES:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            raw = path.read_bytes()
            lease.assert_owner()
            if len(raw) != info.st_size or len(raw) > _MAX_JOURNAL_BYTES:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            return raw
        except ProfileCutAuthorityError:
            raise
        except (OSError, ProfileLeaseError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _pending_event_path(self, lease: ProfileLease) -> Path:
        try:
            lease.assert_owner()
            return lease.assert_store_path(self._root / _PENDING_EVENT_FILE_NAME)
        except (ProfileLeaseError, OSError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _read_pending_event_blob(
        self,
        lease: ProfileLease,
    ) -> tuple[bytes, dict[str, Any]] | None:
        path = self._pending_event_path(lease)
        try:
            before = assert_regular_owned_file(path, allow_missing=True)
            if before is None:
                return None
            if before.st_size <= 0 or before.st_size > _MAX_PENDING_EVENT_BYTES:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            with path.open("rb") as stream:
                handle_before = os.fstat(stream.fileno())
                if _stable_file_identity(before) != _stable_file_identity(handle_before):
                    raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
                raw = stream.read(_MAX_PENDING_EVENT_BYTES + 1)
                handle_after = os.fstat(stream.fileno())
            after = assert_regular_owned_file(path, allow_missing=True)
            if (
                after is None
                or len(raw) > _MAX_PENDING_EVENT_BYTES
                or _stable_file_identity(after) != _stable_file_identity(handle_after)
                or _stat_identity(before) != _stat_identity(after)
                or _stat_identity(handle_before) != _stat_identity(handle_after)
                or len(raw) != before.st_size
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            return raw, _parse_pending_event_blob(raw)
        except ProfileCutAuthorityError:
            raise
        except PathGuardError as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
        except (OSError, ProfileLeaseError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _write_pending_event_blob(self, lease: ProfileLease, raw: bytes) -> None:
        if not raw or len(raw) > _MAX_PENDING_EVENT_BYTES:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_CAPACITY")
        path = self._pending_event_path(lease)
        try:
            if assert_regular_owned_file(path, allow_missing=True) is not None:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            atomic_write(path, raw, profile_lease=lease)
        except ProfileCutAuthorityError:
            raise
        except PathGuardError as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
        except (OSError, ProfileLeaseError, SecretStorageError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _remove_pending_event_blob(
        self,
        lease: ProfileLease,
        *,
        expected_raw: bytes,
        allow_missing: bool = False,
    ) -> None:
        path = self._pending_event_path(lease)
        current = self._read_pending_event_blob(lease)
        if current is None:
            if allow_missing:
                return
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        if current[0] != expected_raw:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        try:
            lease.assert_owner()
            path.unlink()
            lease.assert_owner()
        except FileNotFoundError as exc:
            if allow_missing:
                return
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
        except (OSError, ProfileLeaseError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _recover_orphan_pending_event(
        self,
        lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        anchor: dict[str, Any],
        state: _AuthorityState,
        journal_path: Path,
    ) -> _AuthorityState:
        candidate = self._read_pending_event_blob(lease)
        if candidate is None:
            if (
                state.sequence != anchor["sequence"]
                or state.head_sha256 != anchor["head_sha256"]
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            return state

        raw, blob = candidate
        event = blob["event"]
        if (
            state.sequence > 0
            and state.events
            and state.events[-1] == event
            and state.head_sha256 == event.get("event_sha256")
            and blob["previous_sequence"] == event.get("sequence", -1) - 1
            and blob["previous_head_sha256"] == event.get("previous_sha256")
        ):
            self._remove_pending_event_blob(
                lease, expected_raw=raw, allow_missing=True,
            )
            return state

        if (
            state.sequence != anchor["sequence"]
            or state.head_sha256 != anchor["head_sha256"]
            or blob["previous_sequence"] != state.sequence
            or blob["previous_head_sha256"] != state.head_sha256
            or event.get("sequence") != state.sequence + 1
            or event.get("previous_sha256") != state.head_sha256
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")

        # Verify the signed event before persisting its protected reference.
        candidate_state = _derive_state(anchor, state.key, state.events)
        _apply_event(candidate_state, event)
        reference = _pending_event_reference(raw, blob)
        pending_anchor = {**anchor, "pending": reference}
        self._save_anchor(secret_store, pending_anchor)
        return self._recover_pending(
            lease,
            secret_store,
            pending_anchor,
            state,
            reference,
            journal_path,
        )

    def _recover_pending(
        self,
        lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        anchor: dict[str, Any],
        state: _AuthorityState,
        pending: object,
        journal_path: Path,
    ) -> _AuthorityState:
        pending_blob_raw: bytes | None = None
        if type(pending) is not dict:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        if set(pending) == {"previous_sequence", "previous_head_sha256", "event"}:
            if (
                type(pending["previous_sequence"]) is not int
                or pending["previous_sequence"] != anchor["sequence"]
                or pending["previous_head_sha256"] != anchor["head_sha256"]
                or type(pending["event"]) is not dict
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            if self._read_pending_event_blob(lease) is not None:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            event = pending["event"]
        else:
            reference = _parse_pending_event_reference(pending, anchor)
            candidate = self._read_pending_event_blob(lease)
            if candidate is None:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            pending_blob_raw, blob = candidate
            if not _pending_event_matches_reference(pending_blob_raw, blob, reference):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
            event = blob["event"]
        if state.sequence == anchor["sequence"] and state.head_sha256 == anchor["head_sha256"]:
            _apply_event(state, event)
            state.events.append(event)
            self._write_journal(lease, state, state.events)
        elif (
            state.sequence == anchor["sequence"] + 1
            and state.events
            and state.events[-1] == event
            and state.head_sha256 == event.get("event_sha256")
        ):
            pass
        else:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        committed = {
            **anchor,
            "sequence": event["sequence"],
            "head_sha256": event["event_sha256"],
            "pending": None,
        }
        self._save_anchor(secret_store, committed)
        if pending_blob_raw is not None:
            self._remove_pending_event_blob(
                lease, expected_raw=pending_blob_raw, allow_missing=True,
            )
        return state

    def _append_event(
        self,
        lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        state: _AuthorityState,
        kind: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        if kind == "RESTORE_GRANT_ISSUED" and state.transfer_controls:
            from aq_next.persistence.profile_transfer import _assert_transfer_grant_allowed

            _assert_transfer_grant_allowed(state, payload.get("grant", {}))
        body = {
            "schema_id": _EVENT_SCHEMA,
            "scope": state.scope,
            "authority_id": state.authority_id,
            "key_id": state.key_id,
            "sequence": state.sequence + 1,
            "previous_sha256": state.head_sha256,
            "kind": kind,
            "payload": payload,
        }
        signed = {**body, "signature": _sign(state.key, body)}
        event = {**signed, "event_sha256": _sha256(_canonical(signed))}
        anchor = self._current_anchor(secret_store)
        if (
            anchor["authority_id"] != state.authority_id
            or anchor["key_id"] != state.key_id
            or anchor["sequence"] != state.sequence
            or anchor["head_sha256"] != state.head_sha256
            or anchor["pending"] is not None
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        if kind.startswith("PROFILE_TRANSFER_"):
            # Transfer events include portable JSON and state transitions.
            # Validate against a fresh replay before any journal/anchor write.
            checked = _derive_state(anchor, state.key, state.events)
            _apply_event(checked, event)
        events = [*state.events, event]
        journal_raw = _journal_bytes(state, events)
        if len(journal_raw) > _MAX_JOURNAL_BYTES:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_CAPACITY")
        inline_pending = {
            "previous_sequence": state.sequence,
            "previous_head_sha256": state.head_sha256,
            "event": event,
        }
        inline_anchor = {**anchor, "pending": inline_pending}
        inline_anchor_raw = _canonical(inline_anchor)
        pending_blob_raw: bytes | None = None
        if len(inline_anchor_raw) <= _MAX_ANCHOR_CHARS:
            pending_anchor = inline_anchor
            self._save_anchor(secret_store, pending_anchor)
        else:
            blob = {
                "schema_id": _PENDING_EVENT_BLOB_SCHEMA,
                "previous_sequence": state.sequence,
                "previous_head_sha256": state.head_sha256,
                "event": event,
            }
            pending_blob_raw = _canonical(blob) + b"\n"
            if len(pending_blob_raw) > _MAX_PENDING_EVENT_BYTES:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_CAPACITY")
            reference = _pending_event_reference(pending_blob_raw, blob)
            pending_anchor = {**anchor, "pending": reference}
            if len(_canonical(pending_anchor)) > _MAX_ANCHOR_CHARS:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_CAPACITY")
            self._write_pending_event_blob(lease, pending_blob_raw)
            self._save_anchor(secret_store, pending_anchor)
        self._write_journal(lease, state, events)
        committed_anchor = {
            **pending_anchor,
            "sequence": event["sequence"],
            "head_sha256": event["event_sha256"],
            "pending": None,
        }
        self._save_anchor(secret_store, committed_anchor)
        _apply_event(state, event)
        state.events.append(event)
        if pending_blob_raw is not None:
            self._remove_pending_event_blob(
                lease, expected_raw=pending_blob_raw, allow_missing=True,
            )
        return event

    def _current_anchor(self, secret_store: ProtectedSecretStore) -> dict[str, Any]:
        try:
            raw = secret_store.read()
        except (SecretStorageError, ProfileLeaseError, OSError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
        if not raw:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNINITIALIZED")
        return _parse_anchor(raw)

    def _save_anchor(
        self,
        secret_store: ProtectedSecretStore,
        anchor: dict[str, Any],
    ) -> None:
        try:
            raw = _canonical(anchor)
            if len(raw) > _MAX_ANCHOR_CHARS:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_CAPACITY")
            secret_store.save(raw.decode("utf-8"))
        except ProfileCutAuthorityError:
            raise
        except (SecretStorageError, ProfileLeaseError, OSError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _write_journal(
        self,
        lease: ProfileLease,
        state: _AuthorityState,
        events: list[dict[str, Any]],
    ) -> None:
        raw = _journal_bytes(state, events)
        try:
            atomic_write(self._events_path(lease), raw, profile_lease=lease)
        except (OSError, ProfileLeaseError, SecretStorageError, PathGuardError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    @contextmanager
    def _locked(self):
        # Serialize same-process instances before acquiring the original OS
        # Lease. Callers may already hold a target snapshot barrier; this scope
        # never acquires a target ProfileLease or snapshot barrier itself.
        process_lock = _profile_cut_authority_root_lock(self._root)
        if not process_lock.acquire(timeout=_PROFILE_CUT_AUTHORITY_LOCAL_LOCK_TIMEOUT_SECONDS):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_BUSY")
        try:
            try:
                lease = ProfileLease.acquire(self._root)
            except ProfileLeaseError as exc:
                code = (
                    "PROFILE_CUT_AUTHORITY_BUSY"
                    if exc.code in {"PROFILE_IN_USE", "PROFILE_LEASE_BUSY"}
                    else "PROFILE_CUT_AUTHORITY_UNAVAILABLE"
                )
                raise ProfileCutAuthorityError(code) from exc
            try:
                store = ProtectedSecretStore(
                    self._root,
                    file_name=_KEY_FILE_NAME,
                    profile_lease=lease,
                )
                yield lease, store
            except (SecretStorageError, ProfileLeaseError, PathGuardError, OSError) as exc:
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
            finally:
                try:
                    lease.close()
                except ProfileLeaseError as exc:
                    raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc
        finally:
            process_lock.release()

    def _check_grant_target(self, grant: ProfileRestoreTargetGrant, root: Path) -> None:
        try:
            grant_root = Path(root).absolute()
            device, file_id = _directory_identity(grant_root)
            parent_device, parent_file_id = _directory_identity(grant_root.parent)
            target_key = os.path.normcase(os.path.normpath(str(grant_root)))
        except (OSError, PathGuardError, ProfileCutAuthorityError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH") from exc
        if (
            (device, file_id) != (grant.staging_root_device, grant.staging_root_file_id)
            or (parent_device, parent_file_id)
            != (grant.destination_parent_device, grant.destination_parent_file_id)
            or not hmac.compare_digest(
                _sha256(target_key.encode("utf-8")), grant.destination_path_sha256
            )
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
        marker_raw = _read_marker(grant_root)
        if not hmac.compare_digest(_sha256(marker_raw), grant.marker_sha256):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")


class ProfileCutRestoreFence:
    """Authority lease held across the Restore owner's publish critical section."""

    __slots__ = (
        "_authority", "_lease", "_secret_store", "_state", "_receipt",
        "_revalidation", "_bundle_dir", "_active", "_allocated_ids",
    )

    def __init__(
        self,
        *,
        authority: ProfileCutAuthority,
        lease: ProfileLease,
        secret_store: ProtectedSecretStore,
        state: _AuthorityState,
        receipt: ProfileCutReceipt,
        revalidation: ProfileCutRevalidation,
        bundle_dir: Path,
    ):
        self._authority = authority
        self._lease = lease
        self._secret_store = secret_store
        self._state = state
        self._receipt = receipt
        self._revalidation = revalidation
        self._bundle_dir = bundle_dir
        self._active = True
        self._allocated_ids: set[str] = set()

    def allocate_restore_grant_id(self) -> str:
        self._assert_active()
        grant_id = str(uuid.uuid4())
        self._allocated_ids.add(grant_id)
        return grant_id

    def issue_restore_target_grant(
        self,
        *,
        staging_root: str | Path,
        destination_root: str | Path,
    ) -> ProfileRestoreTargetGrant:
        self._assert_active()
        stage = Path(staging_root).expanduser().absolute()
        destination = Path(destination_root).expanduser().absolute()
        marker_raw = _read_marker(stage)
        marker = _parse_pending_v3(marker_raw)
        grant_id = marker["restore_grant_id"]
        if grant_id not in self._allocated_ids:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        try:
            stage_real = stage.resolve(strict=True)
            destination_parent = destination.parent.resolve(strict=True)
            if stage_real.parent != destination_parent:
                raise ValueError
            try:
                destination.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
            stage_device, stage_file_id = _directory_identity(stage_real)
            parent_device, parent_file_id = _directory_identity(destination_parent)
            destination_key = os.path.normcase(os.path.normpath(str(destination_parent / destination.name)))
            expected_target_binding = _sha256(destination_key.encode("utf-8"))
        except ProfileCutAuthorityError:
            raise
        except (OSError, RuntimeError, ValueError, PathGuardError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH") from exc
        if marker["target_profile_binding"] != expected_target_binding:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
        self._authority._revalidate_cut_locked(
            self._state,
            self._receipt,
            bundle_dir=self._bundle_dir,
        )
        self._validate_marker_for_cut(
            marker,
            grant_id=grant_id,
            marker_raw=marker_raw,
            target_root=stage,
            expected_target_binding=expected_target_binding,
        )
        unsigned = {
            "schema_id": "AQN-PROFILE-RESTORE-TARGET-GRANT/1",
            "scope": _PRODUCTION_SCOPE,
            "authority_id": self._state.authority_id,
            "key_id": self._state.key_id,
            "grant_id": grant_id,
            "cut_id": self._receipt.cut_id,
            "cut_receipt_sha256": _sha256(_canonical(asdict(self._receipt))),
            "cut_generation": self._receipt.cut_generation,
            "source_manifest_sha256": self._receipt.manifest_sha256,
            "profile_id": self._receipt.profile_id,
            "account_id": self._receipt.account_id,
            "source_profile_binding": self._receipt.profile_binding_sha256,
            "target_profile_binding": marker["target_profile_binding"],
            "staging_root_device": stage_device,
            "staging_root_file_id": stage_file_id,
            "destination_path_sha256": _sha256(destination_key.encode("utf-8")),
            "destination_parent_device": parent_device,
            "destination_parent_file_id": parent_file_id,
            "marker_sha256": _sha256(marker_raw),
            "issued_sequence": self._state.sequence + 1,
        }
        grant = ProfileRestoreTargetGrant(
            **unsigned,
            signature=_sign(self._state.key, unsigned),
        )
        event = self._authority._append_event(
            self._lease,
            self._secret_store,
            self._state,
            "RESTORE_GRANT_ISSUED",
            {"grant": asdict(grant)},
        )
        self._state = self._authority._load_state(self._lease, self._secret_store)
        self._allocated_ids.remove(grant_id)
        return grant

    def assert_publish_allowed(
        self,
        grant: ProfileRestoreTargetGrant,
        *,
        staging_root: str | Path,
        destination_root: str | Path,
    ) -> None:
        self._assert_active()
        self._authority._require_grant(self._state, grant)
        self._authority._revalidate_cut_locked(
            self._state,
            self._receipt,
            bundle_dir=self._bundle_dir,
        )
        self._assert_stage_and_destination(grant, staging_root, destination_root)

    def assert_published(
        self,
        grant: ProfileRestoreTargetGrant,
        *,
        destination_root: str | Path,
    ) -> None:
        self._assert_active()
        self._authority._require_grant(self._state, grant)
        destination = Path(destination_root).expanduser().absolute()
        try:
            device, file_id = _directory_identity(destination)
            parent_device, parent_file_id = _directory_identity(destination.parent)
            destination_key = os.path.normcase(os.path.normpath(str(destination)))
        except (OSError, PathGuardError, ProfileCutAuthorityError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH") from exc
        if (
            (device, file_id) != (grant.staging_root_device, grant.staging_root_file_id)
            or (parent_device, parent_file_id)
            != (grant.destination_parent_device, grant.destination_parent_file_id)
            or not hmac.compare_digest(
                _sha256(destination_key.encode("utf-8")), grant.destination_path_sha256
            )
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
        marker_raw = _read_marker(destination)
        if not hmac.compare_digest(_sha256(marker_raw), grant.marker_sha256):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        receipt = self._state.receipts.get(grant.cut_id)
        if receipt is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        _verify_restore_target_marker_context(
            owner=self._authority._load_profile_backup_owner(),
            grant=grant,
            receipt=receipt,
            bundle_dir=self._bundle_dir,
            target_root=destination,
            target_is_published=True,
        )

    def _assert_stage_and_destination(
        self,
        grant: ProfileRestoreTargetGrant,
        staging_root: str | Path,
        destination_root: str | Path,
    ) -> None:
        stage = Path(staging_root).expanduser().absolute()
        destination = Path(destination_root).expanduser().absolute()
        try:
            stage_device, stage_file_id = _directory_identity(stage)
            parent_device, parent_file_id = _directory_identity(destination.parent)
            destination_key = os.path.normcase(os.path.normpath(str(destination)))
            try:
                destination.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
        except ProfileCutAuthorityError:
            raise
        except (OSError, PathGuardError) as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH") from exc
        if (
            (stage_device, stage_file_id)
            != (grant.staging_root_device, grant.staging_root_file_id)
            or (parent_device, parent_file_id)
            != (grant.destination_parent_device, grant.destination_parent_file_id)
            or not hmac.compare_digest(
                _sha256(destination_key.encode("utf-8")), grant.destination_path_sha256
            )
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
        if not hmac.compare_digest(_sha256(_read_marker(stage)), grant.marker_sha256):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        receipt = self._state.receipts.get(grant.cut_id)
        if receipt is None:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")
        _verify_restore_target_marker_context(
            owner=self._authority._load_profile_backup_owner(),
            grant=grant,
            receipt=receipt,
            bundle_dir=self._bundle_dir,
            target_root=stage,
            target_is_published=False,
        )

    def _validate_marker_for_cut(
        self,
        marker: dict[str, Any],
        *,
        grant_id: str,
        marker_raw: bytes,
        target_root: Path,
        expected_target_binding: str,
    ) -> None:
        if (
            marker["source_manifest_sha256"] != self._receipt.manifest_sha256
            or marker["source_profile_binding"] != self._receipt.profile_binding_sha256
            or marker["profile_id"] != self._receipt.profile_id
            or marker["account_id"] != self._receipt.account_id
            or marker["restore_grant_id"] != grant_id
            or marker["target_profile_binding"] != expected_target_binding
            or _read_marker(target_root) != marker_raw
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        _validate_marker_source_target_facts(
            owner=self._authority._load_profile_backup_owner(),
            marker=marker,
            receipt=self._receipt,
            bundle_dir=self._bundle_dir,
            target_root=target_root,
            expected_target_binding=expected_target_binding,
            target_is_published=False,
        )

    def _assert_active(self) -> None:
        if not self._active:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE")
        try:
            self._lease.assert_owner()
        except ProfileLeaseError as exc:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE") from exc

    def _close(self) -> None:
        self._active = False


def _parse_pending_v3(raw: bytes) -> dict[str, Any]:
    value = _parse_json(raw, code="PROFILE_CUT_RESTORE_MARKER_INVALID")
    required = {
        "schema_id", "state", "runtime_state", "activation_authorized",
        "restore_grant_id", "source_manifest_sha256",
        "source_profile_manifest_sha256", "restored_profile_manifest_sha256",
        "source_profile_binding", "target_profile_binding", "profile_id", "account_id",
    }
    if (
        type(value) is not dict
        or set(value) != required
        or value.get("schema_id") != "AQN-PROFILE-RESTORE-PENDING/3"
        or value.get("state") != "RESTORE_PENDING"
        or value.get("runtime_state") != "STOPPED"
        or value.get("activation_authorized") is not False
        or type(value.get("restore_grant_id")) is not str
        or _ID.fullmatch(value["restore_grant_id"]) is None
        or not all(_is_digest(value.get(name)) for name in (
            "source_manifest_sha256", "source_profile_manifest_sha256",
            "restored_profile_manifest_sha256", "source_profile_binding",
            "target_profile_binding",
        ))
        or not _is_text(value.get("profile_id"))
        or not _is_text(value.get("account_id"))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
    return value


def _read_marker(root: Path) -> bytes:
    path = root / "restore_pending.json"
    try:
        assert_owned_directory(root)
        info = assert_regular_owned_file(path)
        if info is None or info.st_size > 64 * 1024:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        raw = path.read_bytes()
        after = assert_regular_owned_file(path)
        if after is None or after.st_size != len(raw) or len(raw) != info.st_size:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        return raw
    except ProfileCutAuthorityError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID") from exc


def _stat_identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(value.st_mode),
        int(value.st_size),
        int(value.st_mtime_ns),
        int(value.st_ctime_ns),
        int(value.st_nlink),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _stable_file_identity(value: os.stat_result) -> tuple[int, ...]:
    """Compare a path stat and open handle while excluding Windows ctime noise."""
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(value.st_mode),
        int(value.st_size),
        int(value.st_mtime_ns),
        int(value.st_nlink),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _read_owned_file_bytes(path: Path, *, max_bytes: int) -> bytes:
    try:
        before = assert_regular_owned_file(path)
        if before is None or before.st_size > max_bytes:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        with path.open("rb") as stream:
            handle_before = os.fstat(stream.fileno())
            if _stable_file_identity(before) != _stable_file_identity(handle_before):
                raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
            raw = stream.read(max_bytes + 1)
            handle_after = os.fstat(stream.fileno())
        after = assert_regular_owned_file(path)
        if (
            after is None
            or len(raw) > max_bytes
            or _stable_file_identity(after) != _stable_file_identity(handle_after)
            or _stat_identity(before) != _stat_identity(after)
            or _stat_identity(handle_before) != _stat_identity(handle_after)
            or len(raw) != before.st_size
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        return raw
    except ProfileCutAuthorityError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID") from exc


def _validate_marker_source_target_facts(
    *,
    owner: Any,
    marker: dict[str, Any],
    receipt: ProfileCutReceipt,
    bundle_dir: Path,
    target_root: Path,
    expected_target_binding: str,
    target_is_published: bool,
) -> None:
    """Bind every PENDING/3 marker digest to the source/target profile bytes."""
    try:
        from aq_next.paper_profile import (
            FILE_NAME as paper_profile_name,
            MAX_BYTES as paper_profile_max_bytes,
            parse_paper_profile,
            profile_binding,
        )

        assert_owned_directory(bundle_dir)
        assert_owned_directory(target_root)
        manifest_path = bundle_dir / "manifest.json"
        manifest_raw = _read_owned_file_bytes(
            manifest_path,
            max_bytes=_MAX_JOURNAL_BYTES,
        )
        if _sha256(manifest_raw) != receipt.manifest_sha256:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        manifest = _parse_json(
            manifest_raw,
            code="PROFILE_CUT_RESTORE_MARKER_INVALID",
        )
        if (
            type(manifest) is not dict
            or manifest.get("schema") != receipt.manifest_schema
            or type(manifest.get("objects")) is not list
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        profile_rows = [
            row for row in manifest["objects"]
            if type(row) is dict and row.get("relative_path") == paper_profile_name
        ]
        if (
            len(profile_rows) != 1
            or type(profile_rows[0].get("artifact_bytes")) is not int
            or not _is_digest(profile_rows[0].get("artifact_sha256"))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        source_profile_raw = _read_owned_file_bytes(
            bundle_dir / paper_profile_name,
            max_bytes=paper_profile_max_bytes,
        )
        source_profile_sha256 = _sha256(source_profile_raw)
        if (
            len(source_profile_raw) != profile_rows[0]["artifact_bytes"]
            or source_profile_sha256 != profile_rows[0]["artifact_sha256"]
            or source_profile_sha256 != marker["source_profile_manifest_sha256"]
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        source_profile = parse_paper_profile(source_profile_raw)
        if (
            source_profile.profile_id != receipt.profile_id
            or source_profile.account_id != receipt.account_id
            or source_profile.profile_binding != receipt.profile_binding_sha256
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")

        target_profile_raw = _read_owned_file_bytes(
            target_root / paper_profile_name,
            max_bytes=paper_profile_max_bytes,
        )
        if _sha256(target_profile_raw) != marker["restored_profile_manifest_sha256"]:
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        target_profile = parse_paper_profile(target_profile_raw)
        if (
            target_profile.profile_id != receipt.profile_id
            or target_profile.account_id != receipt.account_id
            or target_profile.profile_binding != expected_target_binding
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
        if target_is_published and profile_binding(target_root) != expected_target_binding:
            raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH")
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        # Parsing/IO failures never degrade into a shape-only marker pass.
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID") from exc


def _verify_restore_target_marker_context(
    *,
    owner: Any,
    grant: ProfileRestoreTargetGrant,
    receipt: ProfileCutReceipt,
    bundle_dir: Path,
    target_root: Path,
    target_is_published: bool,
) -> dict[str, Any]:
    marker_raw = _read_marker(target_root)
    if not hmac.compare_digest(_sha256(marker_raw), grant.marker_sha256):
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
    marker = _parse_pending_v3(marker_raw)
    if (
        grant.scope != _PRODUCTION_SCOPE
        or marker["restore_grant_id"] != grant.grant_id
        or marker["source_manifest_sha256"] != receipt.manifest_sha256
        or marker["source_profile_binding"] != receipt.profile_binding_sha256
        or marker["target_profile_binding"] != grant.target_profile_binding
        or marker["target_profile_binding"] != grant.destination_path_sha256
        or marker["profile_id"] != receipt.profile_id
        or marker["account_id"] != receipt.account_id
        or grant.source_manifest_sha256 != receipt.manifest_sha256
        or grant.source_profile_binding != receipt.profile_binding_sha256
        or grant.profile_id != receipt.profile_id
        or grant.account_id != receipt.account_id
        or grant.cut_id != receipt.cut_id
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
    _validate_marker_source_target_facts(
        owner=owner,
        marker=marker,
        receipt=receipt,
        bundle_dir=bundle_dir,
        target_root=target_root,
        expected_target_binding=grant.target_profile_binding,
        target_is_published=target_is_published,
    )
    if not hmac.compare_digest(_sha256(_read_marker(target_root)), grant.marker_sha256):
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_MARKER_INVALID")
    return marker


def _directory_identity(root: Path) -> tuple[int, int]:
    try:
        info = assert_owned_directory(root)
        if info is None:
            raise PathGuardError("directory missing")
        return int(info.st_dev), int(info.st_ino)
    except (OSError, PathGuardError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_TARGET_IDENTITY_MISMATCH") from exc


def _parse_anchor(raw: str) -> dict[str, Any]:
    if type(raw) is not str or not raw or len(raw) > _MAX_ANCHOR_CHARS:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    value = _parse_json(raw.encode("utf-8"), code="PROFILE_CUT_AUTHORITY_TAMPERED")
    required = {
        "schema_id", "scope", "authority_id", "key_id", "key_b64",
        "sequence", "head_sha256", "pending",
    }
    if (
        type(value) is not dict
        or set(value) != required
        or value.get("schema_id") != _ANCHOR_SCHEMA
        or value.get("scope") not in {_PRODUCTION_SCOPE, _TEST_SCOPE}
        or not _valid_uuid(value.get("authority_id"))
        or not _is_digest(value.get("key_id"))
        or type(value.get("key_b64")) is not str
        or type(value.get("sequence")) is not int
        or value["sequence"] < 0
        or not _is_digest(value.get("head_sha256"))
        or (value.get("pending") is not None and type(value["pending"]) is not dict)
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return value


def _journal_bytes(
    state: _AuthorityState,
    events: list[dict[str, Any]],
) -> bytes:
    body = {
        "schema_id": _JOURNAL_SCHEMA,
        "scope": state.scope,
        "authority_id": state.authority_id,
        "key_id": state.key_id,
        "events": events,
    }
    return _canonical(body) + b"\n"


def _parse_pending_event_blob(raw: bytes) -> dict[str, Any]:
    if type(raw) is not bytes or not raw or len(raw) > _MAX_PENDING_EVENT_BYTES:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    value = _parse_json(raw, code="PROFILE_CUT_AUTHORITY_TAMPERED")
    if (
        type(value) is not dict
        or set(value) != {
            "schema_id", "previous_sequence", "previous_head_sha256", "event",
        }
        or value.get("schema_id") != _PENDING_EVENT_BLOB_SCHEMA
        or type(value.get("previous_sequence")) is not int
        or value["previous_sequence"] < 0
        or not _is_digest(value.get("previous_head_sha256"))
        or type(value.get("event")) is not dict
        or _canonical(value) + b"\n" != raw
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    event = value["event"]
    if (
        type(event.get("sequence")) is not int
        or event["sequence"] != value["previous_sequence"] + 1
        or event.get("previous_sha256") != value["previous_head_sha256"]
        or not _is_digest(event.get("event_sha256"))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return value


def _pending_event_reference(
    raw: bytes,
    blob: dict[str, Any],
) -> dict[str, Any]:
    event = blob["event"]
    return {
        "schema_id": _PENDING_EVENT_REF_SCHEMA,
        "previous_sequence": blob["previous_sequence"],
        "previous_head_sha256": blob["previous_head_sha256"],
        "event_sequence": event["sequence"],
        "event_sha256": event["event_sha256"],
        "blob_sha256": _sha256(raw),
        "blob_size": len(raw),
    }


def _parse_pending_event_reference(
    value: object,
    anchor: dict[str, Any],
) -> dict[str, Any]:
    required = {
        "schema_id", "previous_sequence", "previous_head_sha256",
        "event_sequence", "event_sha256", "blob_sha256", "blob_size",
    }
    if (
        type(value) is not dict
        or set(value) != required
        or value.get("schema_id") != _PENDING_EVENT_REF_SCHEMA
        or type(value.get("previous_sequence")) is not int
        or value["previous_sequence"] != anchor["sequence"]
        or value.get("previous_head_sha256") != anchor["head_sha256"]
        or type(value.get("event_sequence")) is not int
        or value["event_sequence"] != value["previous_sequence"] + 1
        or not _is_digest(value.get("event_sha256"))
        or not _is_digest(value.get("blob_sha256"))
        or type(value.get("blob_size")) is not int
        or not 1 <= value["blob_size"] <= _MAX_PENDING_EVENT_BYTES
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return value


def _pending_event_matches_reference(
    raw: bytes,
    blob: dict[str, Any],
    reference: dict[str, Any],
) -> bool:
    event = blob["event"]
    return (
        len(raw) == reference["blob_size"]
        and hmac.compare_digest(_sha256(raw), reference["blob_sha256"])
        and blob["previous_sequence"] == reference["previous_sequence"]
        and blob["previous_head_sha256"] == reference["previous_head_sha256"]
        and event["sequence"] == reference["event_sequence"]
        and event["event_sha256"] == reference["event_sha256"]
    )


def _decode_key(encoded: str) -> bytes:
    try:
        key = base64.b64decode(encoded.encode("ascii"), validate=True)
    except (ValueError, UnicodeError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
    if len(key) != 32:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return key


def _parse_journal(raw: bytes, anchor: dict[str, Any]) -> list[dict[str, Any]]:
    if not raw or len(raw) > _MAX_JOURNAL_BYTES:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    value = _parse_json(raw, code="PROFILE_CUT_AUTHORITY_TAMPERED")
    required = {"schema_id", "scope", "authority_id", "key_id", "events"}
    if (
        type(value) is not dict
        or set(value) != required
        or value.get("schema_id") != _JOURNAL_SCHEMA
        or value.get("scope") != anchor["scope"]
        or value.get("authority_id") != anchor["authority_id"]
        or value.get("key_id") != anchor["key_id"]
        or type(value.get("events")) is not list
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    key = _decode_key(anchor["key_b64"])
    state = _empty_state(anchor, key)
    for event in value["events"]:
        _apply_event(state, event)
        state.events.append(event)
    return state.events


def _empty_state(anchor: dict[str, Any], key: bytes) -> _AuthorityState:
    return _AuthorityState(
        authority_id=anchor["authority_id"],
        key_id=anchor["key_id"],
        scope=anchor["scope"],
        key=key,
        sequence=0,
        head_sha256=_ZERO_DIGEST,
        events=[],
        receipts={},
        receipt_digests={},
        cut_evidence={},
        revocations={},
        cut_generations={},
        grants={},
        migrations={},
        restore_completions={},
    )


def _derive_state(
    anchor: dict[str, Any],
    key: bytes,
    events: list[dict[str, Any]],
) -> _AuthorityState:
    state = _empty_state(anchor, key)
    for event in events:
        _apply_event(state, event)
        state.events.append(event)
    return state


def _apply_event(state: _AuthorityState, event: object) -> None:
    if type(event) is not dict:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    required = {
        "schema_id", "scope", "authority_id", "key_id", "sequence",
        "previous_sha256", "kind", "payload", "signature", "event_sha256",
    }
    if (
        set(event) != required
        or event.get("schema_id") != _EVENT_SCHEMA
        or event.get("scope") != state.scope
        or event.get("authority_id") != state.authority_id
        or event.get("key_id") != state.key_id
        or type(event.get("sequence")) is not int
        or event["sequence"] != state.sequence + 1
        or event.get("previous_sha256") != state.head_sha256
        or type(event.get("kind")) is not str
        or type(event.get("payload")) is not dict
        or not _is_digest(event.get("signature"))
        or not _is_digest(event.get("event_sha256"))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    body = {key: value for key, value in event.items() if key not in {"signature", "event_sha256"}}
    signed = {**body, "signature": event["signature"]}
    if (
        not hmac.compare_digest(event["signature"], _sign(state.key, body))
        or not hmac.compare_digest(event["event_sha256"], _sha256(_canonical(signed)))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    if event["kind"] == "CUT_ISSUED":
        payload = event["payload"]
        required_payload = {"receipt", "source_evidence"} if state.scope == _PRODUCTION_SCOPE else {"receipt"}
        if set(payload) != required_payload:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        receipt = _receipt_from_mapping(payload["receipt"])
        if (
            receipt.scope != state.scope
            or receipt.authority_id != state.authority_id
            or receipt.key_id != state.key_id
            or receipt.issued_sequence != event["sequence"]
            or receipt.cut_generation != 1
            or receipt.cut_id in state.receipts
            or not hmac.compare_digest(receipt.signature, _sign(state.key, _receipt_body(receipt)))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        state.receipts[receipt.cut_id] = receipt
        state.receipt_digests[receipt.cut_id] = _sha256(_canonical(asdict(receipt)))
        state.cut_generations[receipt.cut_id] = receipt.cut_generation
        if state.scope == _PRODUCTION_SCOPE:
            evidence = _cut_evidence_from_mapping(payload["source_evidence"], receipt)
            state.cut_evidence[receipt.cut_id] = evidence
    elif event["kind"] == "CUT_REVOKED":
        payload = event["payload"]
        if set(payload) != {"revocation"} or type(payload["revocation"]) is not dict:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        body = payload["revocation"]
        required_revocation = {
            "schema_id", "scope", "authority_id", "key_id", "cut_id", "receipt_sha256",
            "previous_cut_generation", "cut_generation", "issued_sequence", "reason_code", "signature",
        }
        if set(body) != required_revocation:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        cut_id = body["cut_id"]
        receipt = state.receipts.get(cut_id)
        unsigned = {key: value for key, value in body.items() if key != "signature"}
        if (
            receipt is None
            or cut_id in state.revocations
            or body.get("schema_id") != _REVOCATION_SCHEMA
            or body.get("scope") != state.scope
            or body.get("authority_id") != state.authority_id
            or body.get("key_id") != state.key_id
            or body.get("receipt_sha256") != state.receipt_digests[cut_id]
            or body.get("previous_cut_generation") != state.cut_generations[cut_id]
            or body.get("cut_generation") != state.cut_generations[cut_id] + 1
            or body.get("issued_sequence") != event["sequence"]
            or not _REASON.fullmatch(body.get("reason_code", ""))
            or not _is_digest(body.get("signature"))
            or not hmac.compare_digest(body["signature"], _sign(state.key, unsigned))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        state.cut_generations[cut_id] = body["cut_generation"]
        state.revocations[cut_id] = ProfileCutRevocation(
            **body,
            event_sha256=event["event_sha256"],
        )
    elif event["kind"] == "RESTORE_GRANT_ISSUED":
        payload = event["payload"]
        if set(payload) != {"grant"} or type(payload["grant"]) is not dict:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        grant = _grant_from_mapping(payload["grant"])
        if state.transfer_controls:
            from aq_next.persistence.profile_transfer import _assert_transfer_grant_allowed

            _assert_transfer_grant_allowed(state, payload["grant"])
        unsigned = _grant_body(grant)
        if (
            grant.scope != state.scope
            or grant.authority_id != state.authority_id
            or grant.key_id != state.key_id
            or grant.issued_sequence != event["sequence"]
            or grant.cut_id not in state.receipts
            or state.cut_generations.get(grant.cut_id) != grant.cut_generation
            or grant.cut_id in state.revocations
            or not hmac.compare_digest(grant.signature, _sign(state.key, unsigned))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        _remember_grant(state, grant)
    elif event["kind"] == "RESTORE_ADOPTION_RECORDED":
        if state.scope != _PRODUCTION_SCOPE or set(event["payload"]) != {"migration_record"}:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        owner = importlib.import_module("aq_next.persistence.profile_backup")
        record = _migration_record_from_payload(
            owner,
            state,
            event["payload"]["migration_record"],
            event_sequence=event["sequence"],
        )
        _remember_migration(state, record)
    elif event["kind"] == "RESTORE_ADOPTION_COMPLETED":
        if state.scope != _PRODUCTION_SCOPE or set(event["payload"]) != {"completion_record"}:
            raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
        owner = importlib.import_module("aq_next.persistence.profile_backup")
        record = _restore_completion_record_from_mapping(
            owner,
            state,
            event["payload"]["completion_record"],
            event_sequence=event["sequence"],
        )
        _remember_restore_completion(state, record)
    elif event["kind"].startswith("PROFILE_TRANSFER_"):
        from aq_next.persistence.profile_transfer import _apply_transfer_event

        _apply_transfer_event(state, event)
    else:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    state.sequence = event["sequence"]
    state.head_sha256 = event["event_sha256"]


def _remember_grant(state: _AuthorityState, grant: ProfileRestoreTargetGrant) -> None:
    if grant.grant_id in state.grants:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    state.grants[grant.grant_id] = grant


def _require_grant_receipt_link(
    state: _AuthorityState,
    grant: ProfileRestoreTargetGrant,
    receipt: ProfileCutReceipt,
) -> None:
    if (
        type(grant) is not ProfileRestoreTargetGrant
        or type(receipt) is not ProfileCutReceipt
        or grant.scope != _PRODUCTION_SCOPE
        or receipt.scope != _PRODUCTION_SCOPE
        or grant.authority_id != state.authority_id
        or receipt.authority_id != state.authority_id
        or grant.key_id != state.key_id
        or receipt.key_id != state.key_id
        or grant.cut_id != receipt.cut_id
        or grant.cut_receipt_sha256 != state.receipt_digests.get(receipt.cut_id)
        or grant.source_manifest_sha256 != receipt.manifest_sha256
        or grant.source_profile_binding != receipt.profile_binding_sha256
        or grant.profile_id != receipt.profile_id
        or grant.account_id != receipt.account_id
        or grant.cut_generation != state.cut_generations.get(receipt.cut_id)
        or receipt.cut_id in state.revocations
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_RESTORE_GRANT_INVALID")


def _profile_backup_owner_successor_checkpoint_payload(
    owner: Any,
    checkpoint: object,
) -> dict[str, Any]:
    serializer = getattr(owner, "_profile_backup_owner_successor_checkpoint_payload", None)
    if not callable(serializer):
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    try:
        payload = serializer(checkpoint)
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED") from exc
    if type(payload) is not dict:
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    return payload


def _profile_backup_owner_successor_checkpoint_from_payload(
    owner: Any,
    payload: object,
) -> object:
    parser = getattr(owner, "_profile_backup_owner_successor_checkpoint_from_payload", None)
    if not callable(parser):
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    try:
        return parser(payload)
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID") from exc


def _assert_profile_backup_owner_successor_evidence_issued(
    owner: Any,
    value: object,
) -> Any:
    validator = getattr(owner, "_assert_profile_backup_owner_successor_evidence_issued", None)
    if not callable(validator):
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    try:
        checked = validator(value)
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED") from exc
    if checked is not value:
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    return checked


def _validate_prepared_owner_rebindings(
    owner: Any,
    prepared: object,
    *,
    target_profile_lease: ProfileLease,
) -> tuple[object, ...]:
    """Accept only typed, owner-issued mapping records from the original composite."""
    if type(prepared) is not tuple:
        raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
    mapping_type = getattr(owner, "OwnerPathRebinding", None)
    owner_ids = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_IDS", None)
    owner_paths = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_PATHS", None)
    if type(mapping_type) is not type or type(owner_ids) is not frozenset or type(owner_paths) is not dict:
        if prepared:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        return ()
    seen: set[tuple[str, str]] = set()
    for mapping in prepared:
        if type(mapping) is not mapping_type:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        owner_id = getattr(mapping, "owner_id", None)
        field_path = getattr(mapping, "field_path", None)
        relative_path = getattr(mapping, "relative_path", None)
        if (
            owner_id not in owner_ids
            or type(field_path) is not str
            or not field_path
            or any(mark in field_path for mark in ("*", "?", "[", "]"))
            or relative_path != owner_paths.get(owner_id)
            or type(getattr(mapping, "target_lease_generation", None)) is not int
            or mapping.target_lease_generation < 1
            or not _is_digest(getattr(mapping, "source_binding_sha256", None))
            or not _is_digest(getattr(mapping, "target_binding_sha256", None))
            or mapping.source_binding_sha256 == mapping.target_binding_sha256
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        key = (owner_id, field_path)
        if key in seen:
            raise ProfileCutAuthorityError("PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED")
        seen.add(key)
    return prepared


def _validate_successor_checkpoint_payload(
    owner: Any,
    payload: object,
    *,
    receipt: ProfileCutReceipt,
    grant: ProfileRestoreTargetGrant,
) -> object:
    if type(payload) is not dict or set(payload) != _SUCCESSOR_CHECKPOINT_FIELDS:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
    checkpoint = _profile_backup_owner_successor_checkpoint_from_payload(owner, payload)
    canonical_payload = _profile_backup_owner_successor_checkpoint_payload(owner, checkpoint)
    if canonical_payload != payload:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
    try:
        owner_ids = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_IDS")
        owner_paths = getattr(owner, "_PROFILE_BACKUP_V8_OWNER_PATHS")
        rows = payload["owner_rows"]
        expected_source_root = {
            "profile_binding_sha256": receipt.profile_binding_sha256,
            "volume_id": receipt.source_volume_id,
            "file_id": receipt.source_file_id,
        }
        expected_target_root = {
            "profile_binding_sha256": grant.target_profile_binding,
            "volume_id": str(grant.staging_root_device),
            "file_id": str(grant.staging_root_file_id),
        }
        expected_grant_sha256 = _sha256(_canonical(asdict(grant)))
        if (
            payload["schema_id"] != _SUCCESSOR_CHECKPOINT_SCHEMA
            or payload["policy_id"] != _SUCCESSOR_POLICY_ID
            or payload["transition_kind"] != "INITIAL_STOPPED_ADOPTION"
            or payload["cut_id"] != receipt.cut_id
            or payload["cut_receipt_sha256"] != _sha256(_canonical(asdict(receipt)))
            or payload["source_manifest_sha256"] != receipt.manifest_sha256
            or payload["source_profile_id"] != receipt.profile_id
            or payload["source_account_id"] != receipt.account_id
            or payload["source_profile_binding"] != receipt.profile_binding_sha256
            or payload["source_root_identity"] != expected_source_root
            or payload["source_lease_generation"] != receipt.lease_cut_generation
            or payload["target_profile_id"] != receipt.profile_id
            or payload["target_account_id"] != receipt.account_id
            or payload["target_profile_binding"] != grant.target_profile_binding
            or payload["target_root_identity"] != expected_target_root
            or payload["grant_id"] != grant.grant_id
            or payload["grant_sha256"] != expected_grant_sha256
            or payload["stopped_marker_sha256"] != grant.marker_sha256
            or payload["stopped_state"] != "STOPPED"
            or type(rows) is not list
            or len(rows) != len(owner_ids)
            or tuple(row.get("owner_id") for row in rows) != tuple(sorted(owner_ids))
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
        shared_namespace_absence = False
        for row in rows:
            owner_id = row["owner_id"]
            source_disposition = row["source_disposition"]
            target_disposition = row["target_disposition"]
            source_absence = row["source_absence_kind"]
            target_absence = row["target_absence_kind"]
            rebindings = row["path_rebindings"]
            if type(rebindings) is not list:
                raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
            if source_disposition == "NOT_INITIALIZED":
                if (
                    target_disposition != "NOT_INITIALIZED"
                    or source_absence != target_absence
                    or source_absence not in {"FILE_ABSENT", "SHARED_NAMESPACE_ABSENT"}
                    or (
                        source_absence == "SHARED_NAMESPACE_ABSENT"
                        and not _is_profile_backup_v8_shared_namespace_absence(
                            owner_id,
                            (owner_paths.get(owner_id),),
                            owner_paths.get(owner_id),
                        )
                    )
                    or rebindings
                ):
                    raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
                if source_absence == "SHARED_NAMESPACE_ABSENT":
                    shared_namespace_absence = True
            elif source_disposition != "INITIALIZED" or target_disposition != "INITIALIZED":
                raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
            if owner_id == "PaperLedgerStore":
                if rebindings or row["comparison_kind"] not in {
                    "SAME_HEAD_IDENTICAL", "LEGAL_APPEND_DESCENDANT",
                }:
                    raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
            elif not rebindings and (
                row["source_semantic_payload"] != row["target_semantic_payload"]
                or row["source_semantic_sha256"] != row["target_semantic_sha256"]
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
            for mapping in rebindings:
                # BudgetStore bindings name its own SQLite path. Receipt and grant bindings name
                # the enclosing PaperProfile roots; the original BudgetStore verifier owns the
                # path-specific source/target proof.
                if (
                    type(mapping) is not dict
                    or mapping["owner_id"] != owner_id
                    or type(mapping["field_path"]) is not str
                    or not mapping["field_path"]
                    or any(
                        marker in mapping["field_path"]
                        for marker in ("*", "?", "[", "]")
                    )
                    or mapping["relative_path"] != owner_paths.get(owner_id)
                    or not _is_digest(mapping["source_binding_sha256"])
                    or not _is_digest(mapping["target_binding_sha256"])
                    or mapping["source_binding_sha256"]
                    == mapping["target_binding_sha256"]
                    or not _is_text(mapping["owner_operation_id"])
                    or not _is_text(mapping["owner_operation_schema_id"])
                    or not _is_digest(mapping["source_proof_sha256"])
                    or not _is_text(mapping["owner_seal"])
                    or type(mapping["target_lease_generation"]) is not int
                    or mapping["target_lease_generation"] < 1
                    or (
                        owner_id == "BudgetStore"
                        and (
                            mapping["field_path"]
                            != "budget_policy_events.profile_binding_hash"
                            or mapping["relative_path"] != "model-budget.sqlite3"
                        )
                    )
                ):
                    raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
        if shared_namespace_absence:
            policy_row = next(
                (row for row in rows if row["owner_id"] == "RiskPolicyStore"),
                None,
            )
            if (
                policy_row is None
                or policy_row["source_disposition"] != "INITIALIZED"
                or policy_row["source_absence_kind"] is not None
                or policy_row["target_disposition"] != "INITIALIZED"
                or policy_row["target_absence_kind"] is not None
            ):
                raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID")
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID") from exc
    return checkpoint


def _migration_record_body_from_values(
    values: dict[str, Any],
    checkpoint_payload: dict[str, Any],
) -> dict[str, Any]:
    body = dict(values)
    if "signature" in body or set(body) != set(ProfileMigrationRecord.__dataclass_fields__) - {"signature"}:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    body["owner_successor_checkpoint"] = checkpoint_payload
    _canonical(body)
    return body


def _migration_record_payload(owner: Any, record: ProfileMigrationRecord) -> dict[str, Any]:
    if type(record) is not ProfileMigrationRecord:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    checkpoint_payload = _profile_backup_owner_successor_checkpoint_payload(
        owner, record.owner_successor_checkpoint,
    )
    body = _migration_record_body_from_values(
        {
            name: getattr(record, name)
            for name in ProfileMigrationRecord.__dataclass_fields__
            if name != "signature"
        },
        checkpoint_payload,
    )
    return {**body, "signature": record.signature}


def _migration_record_from_payload(
    owner: Any,
    state: _AuthorityState,
    payload: object,
    *,
    event_sequence: int,
) -> ProfileMigrationRecord:
    fields = set(ProfileMigrationRecord.__dataclass_fields__)
    if type(payload) is not dict or set(payload) != fields:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    checkpoint = _validate_successor_checkpoint_payload(
        owner,
        payload.get("owner_successor_checkpoint"),
        receipt=state.receipts.get(payload.get("cut_id")),
        grant=state.grants.get(payload.get("grant_id")),
    ) if (
        type(state.receipts.get(payload.get("cut_id"))) is ProfileCutReceipt
        and type(state.grants.get(payload.get("grant_id"))) is ProfileRestoreTargetGrant
    ) else None
    if checkpoint is None:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    values = dict(payload)
    values["owner_successor_checkpoint"] = checkpoint
    try:
        record = ProfileMigrationRecord(**values)
    except (TypeError, ValueError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
    if (
        not _valid_migration_record_shape(record, owner)
        or record.issued_sequence != event_sequence
        or record.scope != state.scope
        or record.authority_id != state.authority_id
        or record.key_id != state.key_id
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    _validate_migration_record_bindings(owner, state, record)
    body = _migration_record_body_from_values(
        {
            name: getattr(record, name)
            for name in ProfileMigrationRecord.__dataclass_fields__
            if name != "signature"
        },
        _profile_backup_owner_successor_checkpoint_payload(owner, checkpoint),
    )
    if not hmac.compare_digest(record.signature, _sign(state.key, body)):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return record


def _valid_migration_record_shape(record: ProfileMigrationRecord, owner: Any) -> bool:
    checkpoint_type = getattr(owner, "ProfileBackupOwnerSuccessorCheckpoint", None)
    return (
        type(record) is ProfileMigrationRecord
        and record.schema_id == _MIGRATION_RECORD_SCHEMA
        and record.scope == _PRODUCTION_SCOPE
        and _valid_uuid(record.authority_id)
        and _is_digest(record.key_id)
        and _valid_uuid(record.migration_id)
        and _valid_uuid(record.cut_id)
        and _valid_uuid(record.grant_id)
        and _is_digest(record.cut_receipt_sha256)
        and _is_digest(record.target_profile_binding)
        and type(record.target_root_device) is int
        and type(record.target_root_file_id) is int
        and _is_digest(record.destination_path_sha256)
        and type(record.destination_parent_device) is int
        and type(record.destination_parent_file_id) is int
        and _is_digest(record.marker_sha256)
        and _is_text(record.profile_id)
        and _is_text(record.account_id)
        and type(record.adoption_target_lease_generation) is int
        and record.adoption_target_lease_generation > 0
        and checkpoint_type is not None
        and type(record.owner_successor_checkpoint) is checkpoint_type
        and _is_digest(record.owner_successor_sha256)
        and type(record.issued_sequence) is int
        and record.issued_sequence > 0
        and type(record.cut_generation) is int
        and record.cut_generation > 0
        and _is_digest(record.signature)
    )


def _validate_migration_record_bindings(
    owner: Any,
    state: _AuthorityState,
    record: ProfileMigrationRecord,
) -> None:
    raw_receipt = state.receipts.get(record.cut_id)
    raw_grant = state.grants.get(record.grant_id)
    if raw_receipt is None or raw_grant is None:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    receipt = raw_receipt
    grant = raw_grant
    if (
        receipt.scope != _PRODUCTION_SCOPE
        or receipt.authority_id != state.authority_id
        or receipt.key_id != state.key_id
        or not hmac.compare_digest(receipt.signature, _sign(state.key, _receipt_body(receipt)))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    if (
        grant.scope != _PRODUCTION_SCOPE
        or grant.authority_id != state.authority_id
        or grant.key_id != state.key_id
        or grant.cut_id in state.revocations
        or state.cut_generations.get(grant.cut_id) != grant.cut_generation
        or not hmac.compare_digest(grant.signature, _sign(state.key, _grant_body(grant)))
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_REVOKED")
    _require_grant_receipt_link(state, grant, receipt)
    checkpoint_payload = _profile_backup_owner_successor_checkpoint_payload(
        owner, record.owner_successor_checkpoint,
    )
    _validate_successor_checkpoint_payload(
        owner,
        checkpoint_payload,
        receipt=receipt,
        grant=grant,
    )
    if (
        state.scope != _PRODUCTION_SCOPE
        or record.cut_receipt_sha256 != state.receipt_digests.get(receipt.cut_id)
        or record.cut_generation != grant.cut_generation
        or state.cut_generations.get(receipt.cut_id) != record.cut_generation
        or receipt.cut_id in state.revocations
        or record.target_profile_binding != grant.target_profile_binding
        or record.target_root_device != grant.staging_root_device
        or record.target_root_file_id != grant.staging_root_file_id
        or record.destination_path_sha256 != grant.destination_path_sha256
        or record.destination_parent_device != grant.destination_parent_device
        or record.destination_parent_file_id != grant.destination_parent_file_id
        or record.marker_sha256 != grant.marker_sha256
        or record.profile_id != grant.profile_id
        or record.account_id != grant.account_id
        or not hmac.compare_digest(
            record.owner_successor_sha256,
            _sha256(_canonical(checkpoint_payload)),
        )
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")


def _remember_migration(
    state: _AuthorityState,
    record: ProfileMigrationRecord,
) -> None:
    if record.migration_id in state.migrations:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    state.migrations[record.migration_id] = record


def _require_migration_record(
    owner: Any,
    state: _AuthorityState,
    value: object,
) -> ProfileMigrationRecord:
    if type(value) is not ProfileMigrationRecord:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    known = state.migrations.get(value.migration_id)
    if known is None:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    try:
        if _canonical(_migration_record_payload(owner, value)) != _canonical(
            _migration_record_payload(owner, known)
        ):
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID") from exc
    if not _valid_migration_record_shape(value, owner):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    _validate_migration_record_bindings(owner, state, known)
    body = _migration_record_body_from_values(
        {
            name: getattr(known, name)
            for name in ProfileMigrationRecord.__dataclass_fields__
            if name != "signature"
        },
        _profile_backup_owner_successor_checkpoint_payload(
            owner, known.owner_successor_checkpoint,
        ),
    )
    if not hmac.compare_digest(known.signature, _sign(state.key, body)):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_RECORD_INVALID")
    return known


def _valid_restore_completion_record_shape(
    record: ProfileRestoreCompletionRecord,
) -> bool:
    return (
        type(record) is ProfileRestoreCompletionRecord
        and record.schema_id == _RESTORE_COMPLETION_SCHEMA
        and record.scope == _PRODUCTION_SCOPE
        and _valid_uuid(record.authority_id)
        and _is_digest(record.key_id)
        and _valid_uuid(record.completion_id)
        and _valid_uuid(record.migration_id)
        and record.completion_id == record.migration_id
        and _valid_uuid(record.cut_id)
        and _valid_uuid(record.grant_id)
        and all(_is_digest(getattr(record, name)) for name in (
            "cut_receipt_sha256", "grant_sha256", "migration_sha256",
            "source_manifest_sha256", "target_profile_binding",
            "destination_path_sha256", "pending_marker_sha256",
            "owner_successor_sha256",
        ))
        and type(record.target_root_device) is int
        and record.target_root_device >= 0
        and type(record.target_root_file_id) is int
        and record.target_root_file_id >= 0
        and type(record.destination_parent_device) is int
        and record.destination_parent_device >= 0
        and type(record.destination_parent_file_id) is int
        and record.destination_parent_file_id >= 0
        and _is_text(record.profile_id)
        and _is_text(record.account_id)
        and type(record.adoption_target_lease_generation) is int
        and record.adoption_target_lease_generation > 0
        and type(record.issued_sequence) is int
        and record.issued_sequence > 0
        and _is_digest(record.signature)
    )


def _restore_completion_record_from_mapping(
    owner: Any,
    state: _AuthorityState,
    payload: object,
    *,
    event_sequence: int,
) -> ProfileRestoreCompletionRecord:
    fields = set(ProfileRestoreCompletionRecord.__dataclass_fields__)
    if type(payload) is not dict or set(payload) != fields:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    try:
        record = ProfileRestoreCompletionRecord(**payload)
    except (TypeError, ValueError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
    if (
        not _valid_restore_completion_record_shape(record)
        or record.issued_sequence != event_sequence
        or record.authority_id != state.authority_id
        or record.key_id != state.key_id
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    _validate_restore_completion_record_bindings(owner, state, record)
    body = {
        name: getattr(record, name)
        for name in ProfileRestoreCompletionRecord.__dataclass_fields__
        if name != "signature"
    }
    if not hmac.compare_digest(record.signature, _sign(state.key, body)):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return record


def _validate_restore_completion_record_bindings(
    owner: Any,
    state: _AuthorityState,
    record: ProfileRestoreCompletionRecord,
) -> None:
    migration = state.migrations.get(record.migration_id)
    grant = state.grants.get(record.grant_id)
    receipt = state.receipts.get(record.cut_id)
    if migration is None or grant is None or receipt is None:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    if (
        state.scope != _PRODUCTION_SCOPE
        or record.migration_id in state.restore_completions
        or record.cut_id in state.revocations
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    migration_payload = _migration_record_payload(owner, migration)
    if (
        record.completion_id != migration.migration_id
        or record.cut_id != migration.cut_id
        or record.grant_id != migration.grant_id
        or record.cut_receipt_sha256 != migration.cut_receipt_sha256
        or record.grant_sha256 != _sha256(_canonical(asdict(grant)))
        or record.migration_sha256 != _sha256(_canonical(migration_payload))
        or record.source_manifest_sha256 != receipt.manifest_sha256
        or record.target_profile_binding != migration.target_profile_binding
        or record.target_root_device != migration.target_root_device
        or record.target_root_file_id != migration.target_root_file_id
        or record.destination_path_sha256 != migration.destination_path_sha256
        or record.destination_parent_device != migration.destination_parent_device
        or record.destination_parent_file_id != migration.destination_parent_file_id
        or record.pending_marker_sha256 != migration.marker_sha256
        or record.profile_id != migration.profile_id
        or record.account_id != migration.account_id
        or record.owner_successor_sha256 != migration.owner_successor_sha256
        or record.adoption_target_lease_generation
        != migration.adoption_target_lease_generation
        or grant.grant_id != record.grant_id
        or grant.cut_id != record.cut_id
        or grant.cut_receipt_sha256 != record.cut_receipt_sha256
        or grant.target_profile_binding != record.target_profile_binding
        or grant.profile_id != record.profile_id
        or grant.account_id != record.account_id
        or grant.marker_sha256 != record.pending_marker_sha256
        or receipt.cut_id != record.cut_id
        or receipt.profile_id != record.profile_id
        or receipt.account_id != record.account_id
        or receipt.manifest_sha256 != record.source_manifest_sha256
        or state.cut_generations.get(record.cut_id) != grant.cut_generation
        or not hmac.compare_digest(
            record.signature,
            _sign(
                state.key,
                {
                    name: getattr(record, name)
                    for name in ProfileRestoreCompletionRecord.__dataclass_fields__
                    if name != "signature"
                },
            ),
        )
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")


def _remember_restore_completion(
    state: _AuthorityState,
    record: ProfileRestoreCompletionRecord,
) -> None:
    if record.migration_id in state.restore_completions:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    state.restore_completions[record.migration_id] = record


def _profile_migration_revalidation_identity(
    value: ProfileMigrationRevalidation,
    owner: Any,
) -> bytes:
    return _canonical({
        "record": _migration_record_payload(owner, value.record),
        "owner_successor_identity": id(value.owner_successor),
        "authority_sequence": value.authority_sequence,
        "cut_generation": value.cut_generation,
        "target_lease_generation": value.target_lease_generation,
    })


def _register_profile_migration_revalidation(
    value: ProfileMigrationRevalidation,
    owner: Any,
) -> None:
    identity = id(value)
    digest = _sha256(_profile_migration_revalidation_identity(value, owner))

    def forget(reference: weakref.ReferenceType, *, key: int = identity) -> None:
        with _PROFILE_MIGRATION_REVALIDATION_LOCK:
            current = _PROFILE_MIGRATION_REVALIDATIONS.get(key)
            if current is not None and current[0] is reference:
                _PROFILE_MIGRATION_REVALIDATIONS.pop(key, None)

    reference = weakref.ref(value, forget)
    with _PROFILE_MIGRATION_REVALIDATION_LOCK:
        _PROFILE_MIGRATION_REVALIDATIONS[identity] = (reference, digest)


def _make_profile_migration_revalidation(
    *,
    record: ProfileMigrationRecord,
    owner_successor: object,
    authority_sequence: int,
    cut_generation: int,
    target_lease_generation: int,
    owner: Any,
) -> ProfileMigrationRevalidation:
    current = _assert_profile_backup_owner_successor_evidence_issued(
        owner, owner_successor,
    )
    checkpoint_payload = _profile_backup_owner_successor_checkpoint_payload(
        owner, current.checkpoint,
    )
    saved_payload = _profile_backup_owner_successor_checkpoint_payload(
        owner, record.owner_successor_checkpoint,
    )
    if (
        type(authority_sequence) is not int
        or authority_sequence < record.issued_sequence
        or cut_generation != record.cut_generation
        or type(target_lease_generation) is not int
        or target_lease_generation < 1
        or _successor_checkpoint_stability_payload(checkpoint_payload)
        != _successor_checkpoint_stability_payload(saved_payload)
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_UNVERIFIED")
    value = ProfileMigrationRevalidation(
        record=record,
        owner_successor=current,
        authority_sequence=authority_sequence,
        cut_generation=cut_generation,
        target_lease_generation=target_lease_generation,
        _issuer_key=_PROFILE_MIGRATION_REVALIDATION_ISSUER,
    )
    try:
        _register_profile_migration_revalidation(value, owner)
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_UNVERIFIED") from exc
    return value


def _assert_profile_migration_revalidation_issued(
    value: object,
    owner: Any,
) -> ProfileMigrationRevalidation:
    if (
        type(value) is not ProfileMigrationRevalidation
        or value._authority_seal is not _PROFILE_MIGRATION_REVALIDATION_ISSUER
    ):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_UNVERIFIED")
    with _PROFILE_MIGRATION_REVALIDATION_LOCK:
        registered = _PROFILE_MIGRATION_REVALIDATIONS.get(id(value))
        if registered is None or registered[0]() is not value:
            raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_UNVERIFIED")
        expected = registered[1]
    try:
        current = _sha256(_profile_migration_revalidation_identity(value, owner))
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_TAMPERED") from exc
    if not hmac.compare_digest(expected, current):
        raise ProfileCutAuthorityError("PROFILE_CUT_MIGRATION_REVALIDATION_TAMPERED")
    return value


def _receipt_from_mapping(value: object) -> ProfileCutReceipt:
    fields = set(ProfileCutReceipt.__dataclass_fields__)
    if type(value) is not dict or set(value) != fields:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    try:
        receipt = ProfileCutReceipt(**value)
    except TypeError as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
    if not _valid_receipt_shape(receipt):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return receipt


def _cut_evidence_from_mapping(
    value: object,
    receipt: ProfileCutReceipt,
) -> object:
    try:
        owner = importlib.import_module("aq_next.persistence.profile_backup")
        evidence_fields = set(owner.ProfileBackupCutEvidence.__dataclass_fields__)
        root_fields = set(owner.ProfileBackupRootIdentity.__dataclass_fields__)
        row_fields = set(owner.ProfileBackupOwnerEvidence.__dataclass_fields__)
        if (
            type(value) is not dict
            or set(value) != evidence_fields
            or type(value.get("source_root_identity")) is not dict
            or set(value["source_root_identity"]) != root_fields
            or type(value.get("owners")) is not list
        ):
            raise ValueError("source evidence schema invalid")
        rows = []
        for row in value["owners"]:
            if (
                type(row) is not dict
                or set(row) != row_fields
                or type(row.get("owned_paths")) is not list
            ):
                raise ValueError("owner row schema invalid")
            rows.append(owner.ProfileBackupOwnerEvidence(
                **{**row, "owned_paths": tuple(row["owned_paths"])}
            ))
        evidence = owner.ProfileBackupCutEvidence(
            **{
                **value,
                "source_root_identity": owner.ProfileBackupRootIdentity(
                    **value["source_root_identity"]
                ),
                "owners": tuple(rows),
            }
        )
        checked = ProfileCutAuthority._require_cut_evidence(owner, evidence)
        if not _evidence_matches_receipt(checked, receipt):
            raise ValueError("source evidence does not match its receipt")
        return checked
    except ProfileCutAuthorityError:
        raise
    except Exception as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc


def _valid_receipt_shape(receipt: ProfileCutReceipt) -> bool:
    return (
        receipt.schema_id == _RECEIPT_SCHEMA
        and receipt.scope in {_PRODUCTION_SCOPE, _TEST_SCOPE}
        and _valid_uuid(receipt.authority_id)
        and _is_digest(receipt.key_id)
        and _valid_uuid(receipt.cut_id)
        and type(receipt.cut_generation) is int
        and receipt.cut_generation > 0
        and type(receipt.issued_sequence) is int
        and receipt.issued_sequence > 0
        and receipt.manifest_schema == "AQN-PROFILE-BACKUP-MANIFEST/8"
        and _is_digest(receipt.manifest_sha256)
        and _is_digest(receipt.inventory_sha256)
        and _is_text(receipt.profile_id)
        and _is_text(receipt.account_id)
        and _is_digest(receipt.profile_binding_sha256)
        and _is_text(receipt.source_volume_id)
        and _is_text(receipt.source_file_id)
        and type(receipt.lease_cut_generation) is int
        and receipt.lease_cut_generation > 0
        and _is_digest(receipt.owner_evidence_sha256)
        and _is_digest(receipt.signature)
    )


def _receipt_body(receipt: ProfileCutReceipt) -> dict[str, Any]:
    return {key: value for key, value in asdict(receipt).items() if key != "signature"}


def _grant_from_mapping(value: object) -> ProfileRestoreTargetGrant:
    fields = set(ProfileRestoreTargetGrant.__dataclass_fields__)
    if type(value) is not dict or set(value) != fields:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    try:
        grant = ProfileRestoreTargetGrant(**value)
    except TypeError as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc
    if not _valid_grant_shape(grant):
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED")
    return grant


def _valid_grant_shape(grant: ProfileRestoreTargetGrant) -> bool:
    return (
        grant.schema_id == "AQN-PROFILE-RESTORE-TARGET-GRANT/1"
        and grant.scope in {_PRODUCTION_SCOPE, _TEST_SCOPE}
        and _valid_uuid(grant.authority_id)
        and _is_digest(grant.key_id)
        and _valid_uuid(grant.grant_id)
        and _valid_uuid(grant.cut_id)
        and _is_digest(grant.cut_receipt_sha256)
        and type(grant.cut_generation) is int
        and grant.cut_generation > 0
        and _is_digest(grant.source_manifest_sha256)
        and _is_text(grant.profile_id)
        and _is_text(grant.account_id)
        and _is_digest(grant.source_profile_binding)
        and _is_digest(grant.target_profile_binding)
        and type(grant.staging_root_device) is int
        and type(grant.staging_root_file_id) is int
        and _is_digest(grant.destination_path_sha256)
        and type(grant.destination_parent_device) is int
        and type(grant.destination_parent_file_id) is int
        and _is_digest(grant.marker_sha256)
        and type(grant.issued_sequence) is int
        and grant.issued_sequence > 0
        and _is_digest(grant.signature)
    )


def _grant_body(grant: ProfileRestoreTargetGrant) -> dict[str, Any]:
    return {key: value for key, value in asdict(grant).items() if key != "signature"}


def _parse_json(raw: bytes, *, code: str) -> Any:
    try:
        text = raw.decode("utf-8")
        value = json.loads(
            text,
            object_pairs_hook=_unique_pairs,
            parse_constant=lambda _value: (_ for _ in ()).throw(ValueError("invalid constant")),
        )
        if not isinstance(value, (dict, list)):
            raise ValueError("wrong JSON root")
        if _canonical(value).decode("utf-8") not in {text, text.removesuffix("\n")}:
            raise ValueError("non-canonical JSON")
        return value
    except (UnicodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
        raise ProfileCutAuthorityError(code) from exc


def _unique_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_TAMPERED") from exc


def _sign(key: bytes, value: dict[str, Any]) -> str:
    return hmac.new(key, _canonical(value), hashlib.sha256).hexdigest()


def _sha256(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _is_digest(value: object) -> bool:
    return type(value) is str and _SHA256.fullmatch(value) is not None


def _valid_uuid(value: object) -> bool:
    return type(value) is str and _ID.fullmatch(value) is not None


def _is_text(value: object) -> bool:
    return type(value) is str and bool(value) and value.strip() == value


def _evidence_matches_receipt(evidence: Any, receipt: ProfileCutReceipt) -> bool:
    try:
        return (
            evidence.manifest_schema == receipt.manifest_schema
            and evidence.manifest_sha256 == receipt.manifest_sha256
            and evidence.inventory_sha256 == receipt.inventory_sha256
            and evidence.profile_id == receipt.profile_id
            and evidence.account_id == receipt.account_id
            and evidence.profile_binding_sha256 == receipt.profile_binding_sha256
            and evidence.source_root_identity.volume_id == receipt.source_volume_id
            and evidence.source_root_identity.file_id == receipt.source_file_id
            and evidence.lease_cut_generation == receipt.lease_cut_generation
            and evidence.owner_evidence_sha256 == receipt.owner_evidence_sha256
        )
    except AttributeError:
        return False


__all__ = [
    "AuthorityIdentity",
    "ProfileCutAuthority",
    "ProfileCutAuthorityError",
    "ProfileCutAuthorityFence",
    "ProfileCutReceipt",
    "ProfileCutRevocation",
    "ProfileCutRevalidation",
    "ProfileCutRestoreFence",
    "ProfileMigrationRecord",
    "ProfileMigrationRevalidation",
    "ProfileRestoreCompletionRecord",
    "ProfileRestoreTargetGrant",
]
