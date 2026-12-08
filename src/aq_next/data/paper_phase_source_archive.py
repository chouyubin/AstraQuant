"""Profile-local phase-source archive candidate.

This module is storage only.  It is deliberately unable to admit a production
source, populate the phase catalog, issue a capability, or turn an archive
receipt into qualification.  The production path requires the exact audited
entry and private append/read callbacks on the original
``paper_phase_evidence`` owner.  The current catalog is empty and no audited
owner installs those callbacks, so production writes and reads fail closed
before opening SQLite.

The expected Data-owner extension is intentionally narrow:

* the catalog-owned ``_PhaseEvidenceOwnerBinding`` gains private
  ``admit_phase_source_archive_pair(request, profile_lease=...)``,
  ``revalidate_phase_source_archive_pair``,
  ``advance_phase_source_archive_floor``, and
  ``read_phase_source_archive_pair`` callbacks;
* the owner-minted ``_PhaseSourceArchiveAdmission`` contains the exact
  current/predecessor pair, original raw bytes, request and source-chain
  identities, original profile/account binding, rights/revocation/source
  generations, and a current Resources trusted-clock proof;
* ``_PhaseEvidenceOwnerBinding.read_phase_source_archive_pair`` verifies a
  single SQLite snapshot against current source, rights, revocation, clock,
  and the owner's durable anti-rollback floor, returning the V4
  ``PhaseCounterChainOwnerRead`` for that exact request.

Only the Data owner can construct the admission.  Archive-local CONTROLLED
helpers below exist solely to test the SQLite mechanics in an isolated
temporary profile; rows they write are labelled CONTROLLED and are never
accepted by the production methods.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import hashlib
import importlib
import json
from pathlib import Path
import re
import sqlite3
import stat as stat_module
import threading
from types import MappingProxyType
import uuid

from aq_next.clock_identities import is_trusted_ntp_origin
from typing import Any, Mapping


PHASE_SOURCE_ARCHIVE_FILENAME = "phase-source-archive.sqlite3"
PHASE_SOURCE_ARCHIVE_SCHEMA = "AQN-PAPER-PHASE-SOURCE-ARCHIVE/2"
PHASE_SOURCE_ARCHIVE_APPLICATION_ID = 0x41515048  # AQPH
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_CONTROLLED_TEST_TOKEN = object()


class PhaseSourceArchiveError(RuntimeError):
    """Base class for fail-closed archive errors."""

    def __init__(self, code: str, message: str = "phase source archive is not ready"):
        super().__init__(message)
        self.code = code


class PhaseSourceArchiveNotReady(PhaseSourceArchiveError):
    """Required profile, owner, catalog, clock, or source proof is absent."""


class PhaseSourceArchiveCorrupt(PhaseSourceArchiveError):
    """The immutable pair archive is inconsistent or has regressed."""


def _canonical(value: object) -> bytes:
    try:
        return json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_CANONICAL_JSON_INVALID") from exc


def _sha_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _require_digest(value: object, name: str) -> str:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_{name.upper()}_INVALID")
    return value


def _aware_instant(value: object, field: str) -> datetime:
    if type(value) is not str:
        raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_{field.upper()}_INVALID")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_{field.upper()}_INVALID") from exc
    if result.tzinfo is None or result.utcoffset() is None:
        raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_{field.upper()}_INVALID")
    return result


def _profile_lease_api():
    try:
        module = importlib.import_module("aq_next.persistence.profile_lease")
        lease_type = getattr(module, "ProfileLease")
        bind_target = getattr(module, "bind_profile_store_target")
        commit_decorator = getattr(module, "profile_store_sqlite_commit")
        operation_decorator = getattr(module, "profile_store_sqlite_operation")
    except Exception as exc:  # pragma: no cover - import environment failure
        raise PhaseSourceArchiveNotReady("PROFILE_LEASE_OWNER_NOT_AVAILABLE") from exc
    return module, lease_type, bind_target, commit_decorator, operation_decorator


def _owner_api():
    try:
        module = importlib.import_module("aq_next.data.paper_phase_evidence")
    except Exception as exc:  # pragma: no cover - import environment failure
        raise PhaseSourceArchiveNotReady("PHASE_SOURCE_OWNER_NOT_AVAILABLE") from exc
    return module


@dataclass(frozen=True)
class PhaseSourceArchivePairReceipt:
    """Storage receipt only; it carries no source or trading qualification."""

    schema_id: str
    evidence_class: str
    request_digest: str
    pair_digest: str
    archive_sequence: int
    archive_digest: str
    current_raw_sha256: str
    predecessor_raw_sha256: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    qualification: str = "NOT_ESTABLISHED"
    execution_authority: bool = False

    def __post_init__(self) -> None:
        if self.schema_id != PHASE_SOURCE_ARCHIVE_SCHEMA:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RECEIPT_SCHEMA_INVALID")
        if self.evidence_class not in {"SOURCE", "CONTROLLED"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RECEIPT_CLASS_INVALID")
        for name in ("request_digest", "pair_digest", "archive_digest", "current_raw_sha256", "predecessor_raw_sha256"):
            _require_digest(getattr(self, name), name)
        if any(type(value) is not int or value < 0 for value in (
            self.archive_sequence, self.source_generation,
            self.rights_generation, self.revocation_generation,
        )):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RECEIPT_GENERATION_INVALID")
        if self.qualification != "NOT_ESTABLISHED" or self.execution_authority is not False:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RECEIPT_AUTHORITY_INVALID")

    def as_dict(self) -> dict[str, object]:
        return {
            "schema_id": self.schema_id,
            "evidence_class": self.evidence_class,
            "request_digest": self.request_digest,
            "pair_digest": self.pair_digest,
            "archive_sequence": self.archive_sequence,
            "archive_digest": self.archive_digest,
            "current_raw_sha256": self.current_raw_sha256,
            "predecessor_raw_sha256": self.predecessor_raw_sha256,
            "source_generation": self.source_generation,
            "rights_generation": self.rights_generation,
            "revocation_generation": self.revocation_generation,
            "qualification": "NOT_ESTABLISHED",
            "execution_authority": False,
        }


@dataclass(frozen=True)
class PhaseSourceArchiveInventoryValidation:
    """DDL-free cold structural facts; never a source or execution receipt."""

    schema_id: str
    result: str
    detail_code: str | None
    archive_present: bool
    source_rows: int | None
    controlled_rows: int | None
    head_sequence: int | None
    head_digest: str | None
    owner_floor_binding: str
    phase_catalog_state: str = "NOT_INSPECTED"
    archive_file_sha256: str | None = None
    qualification: str = "NOT_ESTABLISHED"
    execution_authority: bool = False

    def __post_init__(self) -> None:
        if self.schema_id != "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1":
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_SCHEMA_INVALID")
        if self.result not in {"ABSENT", "COLD_STRUCTURAL_VALID", "UNVERIFIED", "FAIL"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_RESULT_INVALID")
        if self.owner_floor_binding not in {"NOT_APPLICABLE", "NOT_CHECKED", "MATCH_AS_OF_OWNER_PROOF", "MISMATCH"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_FLOOR_RESULT_INVALID")
        if self.phase_catalog_state != "NOT_INSPECTED":
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_CATALOG_STATE_INVALID")
        if self.qualification != "NOT_ESTABLISHED" or self.execution_authority is not False:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_AUTHORITY_INVALID")
        for name, value in (("source_rows", self.source_rows), ("controlled_rows", self.controlled_rows),
                            ("head_sequence", self.head_sequence)):
            if value is not None and (type(value) is not int or value < 0):
                raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_INVENTORY_{name.upper()}_INVALID")
        if self.head_digest is not None:
            _require_digest(self.head_digest, "inventory_head_digest")
        if self.archive_file_sha256 is not None:
            _require_digest(self.archive_file_sha256, "inventory_file_sha256")


@dataclass(frozen=True)
class PhaseSourceArchiveColdConnectionValidation:
    """Cold-copy facts from one exact read-only SQLite connection.

    The result binds either the copy's live ProfileLease/store path or its
    caller-validated backup object path independently from the original
    profile/account identity read from SOURCE owner rows. It never checks an
    external anti-rollback floor, current rights, or source qualification, so
    a SOURCE archive remains UNVERIFIED for current use.
    """

    schema_id: str
    result: str
    detail_code: str | None
    source_rows: int | None
    controlled_rows: int | None
    head_sequence: int | None
    head_digest: str | None
    copy_store_binding: str
    origin_binding: str
    external_floor_binding: str
    origin_profile_binding_sha256: str | None = None
    origin_account_id: str | None = None
    source_generation: int | None = None
    rights_generation: int | None = None
    revocation_generation: int | None = None
    trusted_time_floor: str | None = None
    qualification: str = "NOT_ESTABLISHED"
    execution_authority: bool = False

    def __post_init__(self) -> None:
        if self.schema_id != "AQN-PAPER-PHASE-SOURCE-ARCHIVE-COLD-CONNECTION/1":
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_SCHEMA_INVALID")
        if self.result not in {"COLD_STRUCTURAL_VALID", "UNVERIFIED", "FAIL"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_RESULT_INVALID")
        if self.copy_store_binding not in {"MATCH", "MISMATCH", "NOT_CHECKED"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_COPY_BINDING_INVALID")
        if self.origin_binding not in {"MATCH", "MISMATCH", "NOT_ESTABLISHED", "NOT_APPLICABLE"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_ORIGIN_BINDING_INVALID")
        if self.external_floor_binding not in {"UNVERIFIED", "NOT_APPLICABLE"}:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_FLOOR_INVALID")
        if self.qualification != "NOT_ESTABLISHED" or self.execution_authority is not False:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_COLD_AUTHORITY_INVALID")
        for name, value in (("source_rows", self.source_rows), ("controlled_rows", self.controlled_rows),
                            ("head_sequence", self.head_sequence), ("source_generation", self.source_generation),
                            ("rights_generation", self.rights_generation),
                            ("revocation_generation", self.revocation_generation)):
            if value is not None and (type(value) is not int or value < 0):
                raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_COLD_{name.upper()}_INVALID")
        if self.head_digest is not None:
            _require_digest(self.head_digest, "cold_head_digest")
        if self.origin_profile_binding_sha256 is not None:
            _require_digest(self.origin_profile_binding_sha256, "cold_origin_profile_binding")
        if self.trusted_time_floor is not None:
            _aware_instant(self.trusted_time_floor, "cold_trusted_time_floor")


@dataclass(frozen=True)
class _ControlledRawRecord:
    """Test-only adapter for an isolated synthetic record mapping."""

    provider_id: str
    record_id: str
    revision_id: str
    revision_parent_sha256: str | None
    raw_bytes: bytes
    raw_sha256: str
    event_at: str | None
    acquired_at: str | None
    source_available_at: str | None
    rights_receipt_digest: str

    def __init__(self, value: Mapping[str, Any]):
        for key in (
            "provider_id", "record_id", "revision_id", "revision_parent_sha256",
            "raw_bytes", "raw_sha256", "event_at", "acquired_at",
            "source_available_at", "rights_receipt_digest",
        ):
            object.__setattr__(self, key, value[key])


class PhaseSourceArchive:
    """Append-only phase source archive bound to one exact ProfileLease.

    Construction validates/binds the target but never connects to SQLite,
    creates directories, initializes schema, seeds rows, or reads a profile.
    """

    def __init__(self, profile_lease: object, registry: object | None = None):
        _, lease_type, bind_target, _, _ = _profile_lease_api()
        if type(profile_lease) is not lease_type:
            raise PhaseSourceArchiveNotReady("PROFILE_LEASE_REQUIRED")
        registry_type = getattr(_owner_api(), "PhaseEvidenceProviderRegistry", None)
        if registry is not None and type(registry) is not registry_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_REGISTRY_REQUIRED")
        try:
            profile_lease.assert_owner()
            root = Path(profile_lease.profile_root)
            target = bind_target(
                profile_lease, root / PHASE_SOURCE_ARCHIVE_FILENAME,
                profile_root=root,
            )
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PROFILE_LEASE_OR_TARGET_INVALID") from exc
        # Preserve the exact lease/root binding. No DB handle is kept open.
        self._profile_lease = profile_lease
        self._profile_store_target = target
        self._profile_root = root
        # The archive is created before the immutable provider contract and
        # registry so it can itself be the contract's snapshot source. The
        # audited registry factory binds the final catalog identity later.
        self._registry = registry
        self._catalog_entry = None
        self._owner_binding = None
        self._closed = False
        self._mutex = threading.RLock()

    def _bind_audited_catalog_context(
        self, registry: object, entry: object, owner: object, *, _token: object,
    ) -> None:
        """Bind once, only from the original audited Data registry factory."""
        module = _owner_api()
        if _token is not getattr(module, "_PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN", None):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_BINDING_PRIVATE")
        runtime_binding_type = getattr(module, "_PhaseSourceRuntimeBinding", None)
        runtime_binding = getattr(registry, "_runtime_source_binding", None)
        factory_catalog = getattr(module, "_AUDITED_PHASE_SOURCE_FACTORY_CATALOG", None)
        if (
            type(registry) is not getattr(module, "PhaseEvidenceProviderRegistry", None)
            or registry._identity is not getattr(module, "_PRODUCTION_REGISTRY_ID", None)
            or registry._evidence_entry is not entry
            or getattr(entry, "evidence_owner", None) is not owner
            or getattr(getattr(entry, "provider_contract", None), "counter_chain_snapshot_source", None) is not self
            or getattr(owner, "counter_chain_snapshot_source", None) is not self
            or type(runtime_binding) is not runtime_binding_type
            or runtime_binding._controlled
            or runtime_binding.catalog_entry is not entry
            or runtime_binding.provider_contract is not entry.provider_contract
            or runtime_binding.archive is not self
            or runtime_binding.profile_lease is not self._profile_lease
            or type(factory_catalog) is not type(MappingProxyType({}))
            or factory_catalog.get(runtime_binding.registration.provider_contract_id) is not runtime_binding.registration
            or getattr(owner, "_controlled", True) is not False
            or (self._registry is not None and self._registry is not registry)
            or self._catalog_entry is not None
            or self._owner_binding is not None
        ):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_BINDING_MISMATCH")
        self._registry = registry
        self._catalog_entry = entry
        self._owner_binding = owner

    @property
    def path(self) -> Path:
        return self._profile_store_target

    def close(self) -> None:
        """Close this adapter only; the caller remains owner of the ProfileLease."""
        with self._mutex:
            self._closed = True

    def _assert_open_lease(self) -> None:
        if self._closed:
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_CLOSED")
        try:
            self._profile_lease.assert_owner()
            actual = self._profile_lease.assert_store_path(self._profile_store_target)
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PROFILE_LEASE_CLOSED_OR_WRONG_ROOT") from exc
        if Path(actual) != self._profile_store_target:
            raise PhaseSourceArchiveNotReady("PROFILE_ARCHIVE_ROOT_MISMATCH")

    def _registered_production_owner(self):
        """Resolve only the exact current production catalog owner; no duck typing."""
        module = _owner_api()
        registry_type = getattr(module, "PhaseEvidenceProviderRegistry", None)
        entry_type = getattr(module, "_PhaseSelectionCatalogEntry", None)
        owner_type = getattr(module, "_PhaseEvidenceOwnerBinding", None)
        catalog = getattr(module, "_AUDITED_PHASE_SOURCE_FACTORY_CATALOG", None)
        production_id = getattr(module, "_PRODUCTION_REGISTRY_ID", None)
        runtime_binding_type = getattr(module, "_PhaseSourceRuntimeBinding", None)
        runtime_binding = getattr(self._registry, "_runtime_source_binding", None)
        if (
            type(self._registry) is not registry_type
            or production_id is None
            or self._registry._identity is not production_id
            or type(catalog) is not type(MappingProxyType({}))
            or not catalog
        ):
            return None
        entry = getattr(self._registry, "_evidence_entry", None)
        owner = getattr(entry, "evidence_owner", None)
        if (
            type(entry) is not entry_type
            or type(owner) is not owner_type
            or type(runtime_binding) is not runtime_binding_type
            or runtime_binding._controlled
            or self._catalog_entry is not entry
            or self._owner_binding is not owner
            or runtime_binding.catalog_entry is not entry
            or runtime_binding.archive is not self
            or runtime_binding.profile_lease is not self._profile_lease
            or catalog.get(runtime_binding.registration.provider_contract_id) is not runtime_binding.registration
            or self._registry._is_registered_evidence_entry(entry) is not True
            or owner._controlled is not False
        ):
            return None
        return module, entry, owner

    def validate_cold_inventory(self) -> PhaseSourceArchiveInventoryValidation:
        """Read a cold archive without DDL, mutation, provider, or clock I/O.

        The inventory reports archive structure only. It always leaves catalog
        state uninspected, never interprets a missing archive as an empty
        production catalog, and never turns controlled rows into qualification.
        SOURCE rows require the exact audited owner to return its typed durable
        floor snapshot; without that external proof the result is UNVERIFIED.
        """
        self._assert_open_lease()
        target = self._profile_store_target
        identity_before: tuple[int, int, int, int] | None = None
        file_sha_before: str | None = None
        try:
            with self._profile_lease.operation():
                self._assert_open_lease()
                try:
                    stat_before = target.stat()
                except FileNotFoundError:
                    return PhaseSourceArchiveInventoryValidation(
                        "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", "ABSENT", None,
                        False, None, None, None, None, "NOT_CHECKED",
                    )
                if not stat_module.S_ISREG(stat_before.st_mode):
                    return PhaseSourceArchiveInventoryValidation(
                        "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", "FAIL",
                        "ARCHIVE_TARGET_NOT_REGULAR_FILE", True, None, None, None, None,
                        "NOT_CHECKED",
                    )
                sidecar_present = False
                for suffix in ("-journal", "-wal", "-shm"):
                    try:
                        Path(str(target) + suffix).stat()
                        sidecar_present = True
                    except FileNotFoundError:
                        pass
                if sidecar_present:
                    return PhaseSourceArchiveInventoryValidation(
                        "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", "UNVERIFIED",
                        "COLD_SQLITE_SIDECAR_PRESENT", True, None, None, None, None,
                        "NOT_CHECKED",
                    )
                identity_before = (
                    int(stat_before.st_dev), int(stat_before.st_ino),
                    int(stat_before.st_size), int(stat_before.st_mtime_ns),
                )
                file_sha_before = self._file_sha256(target)
                owner_binding = self._registered_production_owner()
                floor_snapshot = self._read_external_floor_for_inventory(owner_binding)
                uri = target.as_uri() + "?mode=ro"
                with self._mutex, self._profile_lease.sqlite_connection_scope():
                    connection = sqlite3.connect(uri, uri=True, timeout=5.0, isolation_level=None)
                    try:
                        connection.execute("PRAGMA query_only=ON")
                        if connection.execute("PRAGMA query_only").fetchone() != (1,):
                            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INVENTORY_NOT_QUERY_ONLY")
                        connection.execute("PRAGMA busy_timeout=5000")
                        connection.execute("PRAGMA trusted_schema=OFF")
                        connection.execute("BEGIN")
                        self._assert_existing_schema(connection)
                        self._verify_db(connection, writable=False)
                        head = connection.execute(
                            "SELECT last_sequence,last_digest,source_generation_floor,rights_generation_floor,"
                            "revocation_generation_floor,trusted_time_floor FROM archive_head WHERE singleton=1"
                        ).fetchone()
                        counts = connection.execute(
                            "SELECT evidence_class,COUNT(*) FROM pair_snapshots GROUP BY evidence_class"
                        ).fetchall()
                        by_class = {str(kind): int(count) for kind, count in counts}
                        source_rows = by_class.get("SOURCE", 0)
                        controlled_rows = by_class.get("CONTROLLED", 0)
                        sequence, digest = int(head[0]), str(head[1])
                        head_values = tuple(head)
                        connection.commit()
                    except Exception:
                        if connection.in_transaction:
                            connection.rollback()
                        raise
                    finally:
                        connection.close()
                floor_after = self._read_external_floor_for_inventory(owner_binding)
                floor_binding = "NOT_APPLICABLE"
                result = "COLD_STRUCTURAL_VALID"
                detail = None
                if (
                    (floor_snapshot is None) != (floor_after is None)
                    or (
                        floor_snapshot is not None and floor_after is not None
                        and floor_snapshot.proof_digest != floor_after.proof_digest
                    )
                ):
                    floor_binding = "NOT_CHECKED"
                    result, detail = "UNVERIFIED", "OWNER_EXTERNAL_FLOOR_CHANGED_DURING_READ"
                elif floor_after is None:
                    if owner_binding is not None or source_rows:
                        floor_binding = "NOT_CHECKED"
                        result, detail = "UNVERIFIED", "OWNER_EXTERNAL_FLOOR_UNAVAILABLE"
                else:
                    module = _owner_api()
                    snapshot_type = getattr(module, "_PhaseSourceArchiveFloorSnapshot", None)
                    if type(floor_after) is not snapshot_type:
                        floor_binding = "MISMATCH"
                        result, detail = "FAIL", "OWNER_EXTERNAL_FLOOR_PROOF_INVALID"
                    elif floor_after.profile_lease is not self._profile_lease:
                        floor_binding = "MISMATCH"
                        result, detail = "FAIL", "OWNER_EXTERNAL_FLOOR_LEASE_MISMATCH"
                    elif (
                        floor_after.sequence != sequence
                        or floor_after.archive_digest != digest
                        or floor_after.source_generation != int(head_values[2])
                        or floor_after.rights_generation != int(head_values[3])
                        or floor_after.revocation_generation != int(head_values[4])
                        or floor_after.trusted_time_floor != str(head_values[5])
                        or not self._floor_snapshot_digest_valid(floor_after)
                    ):
                        floor_binding = "MISMATCH"
                        result, detail = "FAIL", "OWNER_EXTERNAL_FLOOR_MISMATCH"
                    else:
                        floor_binding = "MATCH_AS_OF_OWNER_PROOF"
                stat_after = target.stat()
                identity_after = (
                    int(stat_after.st_dev), int(stat_after.st_ino),
                    int(stat_after.st_size), int(stat_after.st_mtime_ns),
                )
                file_sha_after = self._file_sha256(target)
                if identity_before != identity_after or file_sha_before != file_sha_after:
                    result, detail, floor_binding = "UNVERIFIED", "COLD_FILE_CHANGED_DURING_READ", "NOT_CHECKED"
                return PhaseSourceArchiveInventoryValidation(
                    "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", result, detail,
                    True, source_rows, controlled_rows, sequence, digest, floor_binding,
                    archive_file_sha256=file_sha_after,
                )
        except PhaseSourceArchiveError as exc:
            return PhaseSourceArchiveInventoryValidation(
                "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", "FAIL", exc.code,
                identity_before is not None, None, None, None, None, "NOT_CHECKED",
                archive_file_sha256=file_sha_before,
            )
        except (OSError, sqlite3.Error) as exc:
            code = "COLD_ARCHIVE_READ_DENIED" if isinstance(exc, PermissionError) else "COLD_ARCHIVE_IO_FAILED"
            return PhaseSourceArchiveInventoryValidation(
                "AQN-PAPER-PHASE-SOURCE-ARCHIVE-INVENTORY/1", "UNVERIFIED", code,
                identity_before is not None, None, None, None, None, "NOT_CHECKED",
                archive_file_sha256=file_sha_before,
            )

    def _read_external_floor_for_inventory(self, binding: tuple[object, object, object] | None) -> object | None:
        if binding is None:
            return None
        module, entry, owner = binding
        read_floor = getattr(owner, "read_phase_source_archive_floor", None)
        snapshot_type = getattr(module, "_PhaseSourceArchiveFloorSnapshot", None)
        if not callable(read_floor) or snapshot_type is None:
            return None
        snapshot = read_floor(profile_lease=self._profile_lease, stage="inventory")
        if type(snapshot) is not snapshot_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_EXTERNAL_FLOOR_UNAVAILABLE")
        if (
            snapshot.owner is not owner or snapshot.registry is not self._registry
            or snapshot.catalog_entry is not entry or snapshot.profile_lease is not self._profile_lease
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_SOURCE_ARCHIVE_EXTERNAL_FLOOR_BINDING_MISMATCH")
        return snapshot

    @staticmethod
    def _floor_snapshot_digest_valid(snapshot: object) -> bool:
        body = {
            "schema_id": "AQN-PAPER-PHASE-ARCHIVE-FLOOR-SNAPSHOT/1",
            "sequence": snapshot.sequence, "archive_digest": snapshot.archive_digest,
            "source_generation": snapshot.source_generation,
            "rights_generation": snapshot.rights_generation,
            "revocation_generation": snapshot.revocation_generation,
            "trusted_time_floor": snapshot.trusted_time_floor,
            "store_generation": snapshot.store_generation,
        }
        return hashlib.sha256(_canonical(body)).hexdigest() == snapshot.proof_digest

    @staticmethod
    def _file_sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def append_admitted_pair(self, request: object) -> PhaseSourceArchivePairReceipt:
        """Append one owner-minted current/predecessor pair in a single transaction.

        No production catalog entry currently installs the archive callback
        set. With the production catalog empty, this stops before opening
        SQLite. The exact audited owner must revalidate the admission before
        and after the transaction.
        """
        binding = self._registered_production_owner()
        if binding is None:
            raise PhaseSourceArchiveNotReady("PHASE_PROVIDER_NOT_READY")
        self._assert_open_lease()
        module, entry, owner = binding
        request_type = getattr(module, "PhaseEvidenceRequest", None)
        if request_type is None or type(request) is not request_type:
            raise PhaseSourceArchiveNotReady("PHASE_REQUEST_TYPE_INVALID")
        admission_type = getattr(module, "_PhaseSourceArchiveAdmission", None)
        admit = getattr(owner, "admit_phase_source_archive_pair", None)
        validate = getattr(owner, "revalidate_phase_source_archive_pair", None)
        if admission_type is None or not callable(admit) or not callable(validate):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_ADMISSION_NOT_IMPLEMENTED")
        admission = admit(request, profile_lease=self._profile_lease)
        if type(admission) is not admission_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_ADMISSION_INVALID")
        if (
            getattr(admission, "registry", None) is not self._registry
            or getattr(admission, "catalog_entry", None) is not entry
            or getattr(admission, "owner", None) is not owner
            or getattr(admission, "request", None) is not request
        ):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_ADMISSION_BINDING_MISMATCH")
        # The original owner validates exact request/catalog/rights/revocation,
        # raw current+predecessor bytes, trusted clock, and all generations.
        # Its typed proof is not a caller-provided ready boolean.
        proof_type = getattr(module, "_PhaseSourceArchiveOwnerProof", None)
        before = validate(admission, profile_lease=self._profile_lease, stage="before")
        if proof_type is None or type(before) is not proof_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_INVALID")
        view = self._admission_view(admission, module)
        self._check_proof_matches_admission(before, view)
        advance_floor = getattr(owner, "advance_phase_source_archive_floor", None)
        if not callable(advance_floor):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_FLOOR_NOT_IMPLEMENTED")
        return self._append_view(
            view, evidence_class="SOURCE", entry=entry, owner=owner,
            validate=validate, admission=admission, proof_type=proof_type,
            advance_floor=advance_floor,
        )

    def _admission_view(self, admission: object, module: object) -> dict[str, Any]:
        """Read owner-minted immutable fields after exact owner type validation."""
        try:
            current = admission.current_raw_record
            previous = admission.predecessor_raw_record
            owner_read = admission.owner_read
            view = {
                "request_digest": admission.request_digest,
                "provider_id": admission.provider_id,
                "current": self._raw_record_view(current),
                "predecessor": self._raw_record_view(previous),
                "owner_read": owner_read,
                "rights_receipt_digest": admission.rights_receipt_digest,
                "rights_digest": admission.rights_digest,
                "revocation_digest": admission.revocation_digest,
                "counter_chain_digest": admission.counter_chain_digest,
                "generation_scope": admission.generation_scope,
                "source_generation": admission.source_generation,
                "rights_generation": admission.rights_generation,
                "revocation_generation": admission.revocation_generation,
                "origin_profile_binding_sha256": admission.origin_profile_binding_sha256,
                "origin_account_id": admission.origin_account_id,
                "trusted_clock_proof": admission.trusted_clock_proof.as_dict(),
                "clock_proof_digest": admission.trusted_clock_proof.proof_digest,
                "archive_floor_sequence": admission.archive_floor_sequence,
                "archive_floor_digest": admission.archive_floor_digest,
                "admission_digest": admission.admission_digest,
                "registry": admission.registry,
                "catalog_entry": admission.catalog_entry,
                "owner": admission.owner,
                "request": admission.request,
                "profile_lease": admission.profile_lease,
            }
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_ADMISSION_SHAPE_INVALID") from exc
        if type(owner_read) is not getattr(module, "PhaseCounterChainOwnerRead", None) or owner_read.status != "PRESENT":
            raise PhaseSourceArchiveNotReady("PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT")
        if owner_read.request_digest != view["request_digest"]:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_REQUEST_BINDING_MISMATCH")
        if (
            view["provider_id"] != view["current"]["provider_id"]
            or view["provider_id"] != view["predecessor"]["provider_id"]
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PROVIDER_BINDING_MISMATCH")
        self._check_pair_record_binding(owner_read, view["current"], view["predecessor"])
        for key in ("request_digest", "rights_receipt_digest", "rights_digest", "revocation_digest", "counter_chain_digest", "archive_floor_digest"):
            _require_digest(view[key], key)
        if view["generation_scope"] != owner_read.generation_scope:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_GENERATION_SCOPE_MISMATCH")
        generations = (
            view["source_generation"], view["rights_generation"], view["revocation_generation"],
        )
        if any(type(x) is not int or x < 0 for x in generations):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_GENERATION_INVALID")
        if generations != (
            owner_read.source_generation, owner_read.rights_generation,
            owner_read.revocation_generation,
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_GENERATION_MISMATCH")
        if type(view["archive_floor_sequence"]) is not int or view["archive_floor_sequence"] < 0:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_FLOOR_INVALID")
        proof = view["trusted_clock_proof"]
        if type(proof) is not dict:
            raise PhaseSourceArchiveNotReady("PHASE_TRUSTED_CLOCK_PROOF_REQUIRED")
        if (
            proof.get("schema_id") != "AQN-PAPER-PHASE-ARCHIVE-TRUSTED-CLOCK/1"
            or not is_trusted_ntp_origin(proof.get("origin"))
            or proof.get("proof_digest") != view["clock_proof_digest"]
        ):
            raise PhaseSourceArchiveNotReady("PHASE_TRUSTED_CLOCK_PROOF_INVALID")
        issued = _aware_instant(proof.get("issued_at"), "clock_issued_at")
        expires = _aware_instant(proof.get("expires_at"), "clock_expires_at")
        if expires <= issued:
            raise PhaseSourceArchiveNotReady("PHASE_TRUSTED_CLOCK_WINDOW_INVALID")
        return view

    @staticmethod
    def _check_pair_record_binding(owner_read: object, current: Mapping[str, Any], predecessor: Mapping[str, Any]) -> None:
        current_evidence = owner_read.current_evidence.as_dict()
        previous_baseline = owner_read.previous_baseline.as_dict()
        current_event = current_evidence.get("event")
        if type(current_event) is not dict:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_CURRENT_EVENT_INVALID")
        expected = (
            (current["provider_id"], current_evidence.get("provider_id")),
            (current["record_id"], current_evidence.get("source_record_id")),
            (current["revision_id"], current_evidence.get("source_revision_id")),
            (current["revision_parent_sha256"], current_evidence.get("source_revision_parent_sha256")),
            (current["raw_sha256"], current_evidence.get("raw_payload_sha256")),
            (current["event_at"], current_event.get("event_at")),
            (current["acquired_at"], current_evidence.get("acquired_at")),
            (predecessor["provider_id"], previous_baseline.get("provider_id")),
            (predecessor["record_id"], previous_baseline.get("source_record_id")),
            (predecessor["revision_id"], previous_baseline.get("source_revision_id")),
            (predecessor["revision_parent_sha256"], previous_baseline.get("source_revision_parent_sha256")),
            (predecessor["raw_sha256"], previous_baseline.get("raw_payload_sha256")),
            (predecessor["acquired_at"], previous_baseline.get("acquired_at")),
        )
        if any(actual != expected_value for actual, expected_value in expected):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_RAW_IDENTITY_MISMATCH")
        if (
            current["rights_receipt_digest"] != owner_read.rights_receipt_digest
            or predecessor["rights_receipt_digest"] != owner_read.rights_receipt_digest
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_RIGHTS_RECEIPT_MISMATCH")
        # The current /1 evidence contract has no source_available_at field.
        # Leave it unknown; publisher_available_at and acquired_at remain in
        # the raw bytes and are never substituted for it.
        if predecessor["event_at"] is not None:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PREDECESSOR_EVENT_TIME_INVALID")

    @staticmethod
    def _raw_record_view(value: object) -> dict[str, Any]:
        try:
            result = {
                "provider_id": value.provider_id,
                "record_id": value.record_id,
                "revision_id": value.revision_id,
                "revision_parent_sha256": value.revision_parent_sha256,
                "raw_bytes": value.raw_bytes,
                "raw_sha256": value.raw_sha256,
                "event_at": value.event_at,
                "acquired_at": value.acquired_at,
                "source_available_at": value.source_available_at,
                "rights_receipt_digest": value.rights_receipt_digest,
            }
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_RAW_RECORD_INVALID") from exc
        if type(result["provider_id"]) is not str or not result["provider_id"]:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PROVIDER_INVALID")
        for key in ("record_id", "revision_id"):
            if type(result[key]) is not str or not result[key]:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SOURCE_IDENTITY_INVALID")
        if result["revision_parent_sha256"] is not None:
            _require_digest(result["revision_parent_sha256"], "revision_parent_sha256")
        raw = result["raw_bytes"]
        if type(raw) is not bytes or not raw:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RAW_BYTES_INVALID")
        observed = _sha_bytes(raw)
        if _require_digest(result["raw_sha256"], "raw_sha256") != observed:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_RAW_DIGEST_MISMATCH")
        _require_digest(result["rights_receipt_digest"], "record_rights_receipt_digest")
        # Preserve distinct times as supplied; source_available_at remains
        # None/unknown when the original issuer provides no proof.
        for field in ("event_at", "acquired_at", "source_available_at"):
            if result[field] is not None:
                _aware_instant(result[field], field)
        if result["source_available_at"] is not None:
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_SOURCE_AVAILABILITY_UNPROVEN")
        return result

    @staticmethod
    def _check_proof_matches_admission(
        proof: object, view: Mapping[str, Any], *, check_floor: bool = True,
    ) -> None:
        try:
            pairs = (
                (proof.admission_digest, view["admission_digest"]),
                (proof.request_digest, view["request_digest"]),
                (proof.source_generation, view["source_generation"]),
                (proof.rights_generation, view["rights_generation"]),
                (proof.revocation_generation, view["revocation_generation"]),
                (proof.rights_receipt_digest, view["rights_receipt_digest"]),
                (proof.rights_digest, view["rights_digest"]),
                (proof.revocation_digest, view["revocation_digest"]),
                (proof.counter_chain_digest, view["counter_chain_digest"]),
                (proof.generation_scope, view["generation_scope"]),
                (proof.current_raw_sha256, view["current"]["raw_sha256"]),
                (proof.predecessor_raw_sha256, view["predecessor"]["raw_sha256"]),
                (proof.clock_proof_digest, view["clock_proof_digest"]),
                (proof.archive_floor_sequence, view["archive_floor_sequence"]),
                (proof.archive_floor_digest, view["archive_floor_digest"]),
            )
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_SHAPE_INVALID") from exc
        if not check_floor:
            pairs = pairs[:-2]
        if (
            proof.owner is not view["owner"]
            or proof.registry is not view["registry"]
            or proof.catalog_entry is not view["catalog_entry"]
            or proof.request is not view["request"]
            or proof.profile_lease is not view["profile_lease"]
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_PROOF_BINDING_MISMATCH")
        if any(actual != expected for actual, expected in pairs):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_PROOF_MISMATCH")

    @_profile_lease_api()[3]
    def _append_view(
        self,
        view: Mapping[str, Any],
        *,
        evidence_class: str,
        entry: object | None = None,
        owner: object | None = None,
        validate: object | None = None,
        admission: object | None = None,
        proof_type: type | None = None,
        advance_floor: object | None = None,
    ) -> PhaseSourceArchivePairReceipt:
        self._assert_open_lease()
        if evidence_class == "SOURCE":
            if not callable(validate) or admission is None or proof_type is None:
                raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_REVALIDATION_NOT_IMPLEMENTED")
            proof_before_commit = validate(admission, profile_lease=self._profile_lease, stage="precommit")
            if type(proof_before_commit) is not proof_type:
                raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_INVALID")
            self._check_proof_matches_admission(proof_before_commit, view)
        elif evidence_class != "CONTROLLED":
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_CLASS_INVALID")

        pair_payload = {
            "schema_id": PHASE_SOURCE_ARCHIVE_SCHEMA,
            "evidence_class": evidence_class,
            "request_digest": view["request_digest"],
            "provider_id": view["provider_id"],
            "current": self._record_identity(view["current"]),
            "predecessor": self._record_identity(view["predecessor"]),
            "owner_read": view["owner_read"].as_dict(),
            "rights_receipt_digest": view["rights_receipt_digest"],
            "rights_digest": view["rights_digest"],
            "revocation_digest": view["revocation_digest"],
            "counter_chain_digest": view["counter_chain_digest"],
            "generation_scope": view["generation_scope"],
            "source_generation": view["source_generation"],
            "rights_generation": view["rights_generation"],
            "revocation_generation": view["revocation_generation"],
            "origin_profile_binding_sha256": view.get("origin_profile_binding_sha256"),
            "origin_account_id": view.get("origin_account_id"),
            "trusted_clock_proof": view["trusted_clock_proof"],
        }
        pair_bytes = _canonical(pair_payload)
        pair_digest = _sha_bytes(pair_bytes)
        target = self._profile_store_target
        was_present = target.exists()
        db_committed = False
        with self._mutex, self._profile_lease.sqlite_connection_scope():
            self._assert_open_lease()
            connection: sqlite3.Connection | None = None
            try:
                connection = sqlite3.connect(target, timeout=5.0, isolation_level=None)
                connection.execute("PRAGMA busy_timeout=5000")
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute("PRAGMA trusted_schema=OFF")
                connection.execute("BEGIN IMMEDIATE")
                if was_present:
                    self._assert_existing_schema(connection)
                else:
                    self._initialize_schema(connection)
                self._verify_db(connection, writable=True)
                head_before = connection.execute(
                    "SELECT last_sequence,last_digest,source_generation_floor,rights_generation_floor,"
                    "revocation_generation_floor,trusted_time_floor FROM archive_head WHERE singleton=1"
                ).fetchone()
                if head_before is None:
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_MISSING")
                head_sequence, head_digest = int(head_before[0]), str(head_before[1])
                owner_floor = (view["archive_floor_sequence"], view["archive_floor_digest"])
                if owner_floor != (head_sequence, head_digest):
                    # Recover only the exact committed tail whose external CAS
                    # was interrupted after SQLite commit. The original owner
                    # must still revalidate this same raw pair and rights.
                    if evidence_class != "SOURCE" or head_sequence != owner_floor[0] + 1:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ROLLBACK_BELOW_OWNER_FLOOR")
                    if any(view[name] < int(head_before[index]) for name, index in (
                        ("source_generation", 2), ("rights_generation", 3), ("revocation_generation", 4),
                    )):
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_GENERATION_REGRESSION")
                    if _aware_instant(view["trusted_clock_proof"]["issued_at"], "clock_issued_at") < _aware_instant(
                        head_before[5], "trusted_time_floor",
                    ):
                        raise PhaseSourceArchiveCorrupt("PHASE_TRUSTED_CLOCK_ROLLBACK")
                    tail = connection.execute(
                        "SELECT seq, request_digest, pair_digest, pair_payload_json, previous_archive_digest, "
                        "archive_digest, evidence_class, owner_read_json, rights_receipt_digest, rights_digest, "
                        "revocation_digest, counter_chain_digest, generation_scope, source_generation, "
                        "rights_generation, revocation_generation, trusted_clock_proof_json, archive_floor_sequence, "
                        "archive_floor_digest, current_provider_id, current_record_id, current_revision_id, "
                        "current_raw_sha256, predecessor_provider_id, predecessor_record_id, predecessor_revision_id, "
                        "predecessor_raw_sha256 FROM pair_snapshots WHERE pair_digest=?",
                        (pair_digest,),
                    ).fetchone()
                    if tail is None:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PENDING_FLOOR_PAIR_MISSING")
                    record = self._row_mapping(tail)
                    record["head_sequence"], record["head_digest"] = head_sequence, head_digest
                    self._verify_pair_rows(connection, record)
                    if (
                        record["evidence_class"] != "SOURCE"
                        or int(record["seq"]) != head_sequence
                        or record["archive_digest"] != head_digest
                        or record["previous_archive_digest"] != owner_floor[1]
                        or record["request_digest"] != view["request_digest"]
                        or record["source_generation"] != view["source_generation"]
                        or record["rights_generation"] != view["rights_generation"]
                        or record["revocation_generation"] != view["revocation_generation"]
                        or record["current_raw_sha256"] != view["current"]["raw_sha256"]
                        or record["predecessor_raw_sha256"] != view["predecessor"]["raw_sha256"]
                    ):
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PENDING_FLOOR_PAIR_MISMATCH")
                    receipt = self._receipt_from_row(view["request_digest"], tail, evidence_class)
                    connection.rollback()
                    if not callable(advance_floor) or not callable(validate):
                        raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_FLOOR_NOT_IMPLEMENTED")
                    self._advance_external_floor(
                        view, owner=owner, admission=admission, validate=validate,
                        advance_floor=advance_floor, proof_type=proof_type,
                        expected_sequence=owner_floor[0], expected_digest=owner_floor[1],
                        new_sequence=head_sequence, new_digest=head_digest,
                    )
                    return receipt
                self._check_archive_floor(connection, view)
                current_key = self._insert_raw_record(connection, view["current"])
                previous_key = self._insert_raw_record(connection, view["predecessor"])
                existing = connection.execute(
                    "SELECT seq, archive_digest, pair_digest, current_raw_sha256, predecessor_raw_sha256, "
                    "source_generation, rights_generation, revocation_generation "
                    "FROM pair_snapshots WHERE pair_digest=?", (pair_digest,),
                ).fetchone()
                if existing is not None:
                    # Idempotent replay is read-only; it never overwrites a row.
                    receipt = self._receipt_from_row(view["request_digest"], existing, evidence_class)
                    connection.rollback()
                    return receipt
                head = connection.execute(
                    "SELECT last_sequence, last_digest FROM archive_head WHERE singleton=1"
                ).fetchone()
                if head is None:
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_MISSING")
                previous_seq, previous_digest = int(head[0]), str(head[1])
                if view["archive_floor_sequence"] != previous_seq:
                    # The owner's external floor is authoritative. Local SQLite
                    # cannot manufacture a missing earlier chain.
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ROLLBACK_BELOW_OWNER_FLOOR")
                if view["archive_floor_digest"] != previous_digest:
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_FLOOR_DIGEST_MISMATCH")
                sequence = previous_seq + 1
                archive_body = {
                    "sequence": sequence,
                    "previous_archive_digest": previous_digest,
                    "pair_digest": pair_digest,
                    "current_record_key": current_key,
                    "predecessor_record_key": previous_key,
                    "evidence_class": evidence_class,
                }
                archive_digest = _sha_bytes(_canonical(archive_body))
                current = view["current"]
                predecessor = view["predecessor"]
                connection.execute(
                    "INSERT INTO pair_snapshots (seq, request_digest, pair_digest, pair_payload_json, previous_archive_digest, "
                    "archive_digest, evidence_class, owner_read_json, rights_receipt_digest, rights_digest, "
                    "revocation_digest, counter_chain_digest, generation_scope, source_generation, "
                    "rights_generation, revocation_generation, trusted_clock_proof_json, "
                    "archive_floor_sequence, archive_floor_digest, current_provider_id, current_record_id, "
                    "current_revision_id, current_raw_sha256, predecessor_provider_id, predecessor_record_id, "
                    "predecessor_revision_id, predecessor_raw_sha256) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        sequence, view["request_digest"], pair_digest, pair_bytes.decode("utf-8"), previous_digest,
                        archive_digest, evidence_class,
                        _canonical(pair_payload["owner_read"]).decode("utf-8"),
                        view["rights_receipt_digest"], view["rights_digest"], view["revocation_digest"],
                        view["counter_chain_digest"], view["generation_scope"],
                        view["source_generation"], view["rights_generation"], view["revocation_generation"],
                        _canonical(view["trusted_clock_proof"]).decode("utf-8"),
                        view["archive_floor_sequence"], view["archive_floor_digest"],
                        current["provider_id"], current["record_id"], current["revision_id"], current["raw_sha256"],
                        predecessor["provider_id"], predecessor["record_id"], predecessor["revision_id"], predecessor["raw_sha256"],
                    ),
                )
                connection.execute(
                    "UPDATE archive_head SET last_sequence=?, last_digest=?, source_generation_floor=?, "
                    "rights_generation_floor=?, revocation_generation_floor=?, trusted_time_floor=? WHERE singleton=1",
                    (
                        sequence, archive_digest, view["source_generation"],
                        view["rights_generation"], view["revocation_generation"],
                        view["trusted_clock_proof"]["issued_at"],
                    ),
                )
                if evidence_class == "SOURCE":
                    if not callable(advance_floor):
                        raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_FLOOR_NOT_IMPLEMENTED")
                self._assert_open_lease()
                self._verify_db(connection, writable=True)
                connection.commit()
                db_committed = True
                if evidence_class == "SOURCE":
                    self._advance_external_floor(
                        view, owner=owner, admission=admission, validate=validate,
                        advance_floor=advance_floor, proof_type=proof_type,
                        expected_sequence=previous_seq, expected_digest=previous_digest,
                        new_sequence=sequence, new_digest=archive_digest,
                    )
                return PhaseSourceArchivePairReceipt(
                    schema_id=PHASE_SOURCE_ARCHIVE_SCHEMA,
                    evidence_class=evidence_class,
                    request_digest=view["request_digest"],
                    pair_digest=pair_digest,
                    archive_sequence=sequence,
                    archive_digest=archive_digest,
                    current_raw_sha256=current["raw_sha256"],
                    predecessor_raw_sha256=predecessor["raw_sha256"],
                    source_generation=view["source_generation"],
                    rights_generation=view["rights_generation"],
                    revocation_generation=view["revocation_generation"],
                )
            except Exception as exc:
                if connection is not None and connection.in_transaction:
                    connection.rollback()
                if not was_present and not db_committed:
                    self._remove_new_empty_database(target)
                if isinstance(exc, PhaseSourceArchiveError):
                    raise
                if isinstance(exc, sqlite3.DatabaseError):
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SQLITE_ERROR") from exc
                raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_APPEND_FAILED") from exc
            finally:
                if connection is not None:
                    connection.close()

    def _advance_external_floor(
        self, view: Mapping[str, Any], *, owner: object, admission: object,
        validate: object, advance_floor: object, proof_type: type | None,
        expected_sequence: int, expected_digest: str, new_sequence: int, new_digest: str,
    ) -> None:
        if proof_type is None or not callable(validate) or not callable(advance_floor):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_FLOOR_NOT_IMPLEMENTED")
        proof_before = validate(admission, profile_lease=self._profile_lease, stage="postcommit")
        if type(proof_before) is not proof_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_INVALID")
        self._check_proof_matches_admission(proof_before, view)
        floor_proof_type = getattr(_owner_api(), "_PhaseSourceArchiveFloorProof", None)
        floor_proof = advance_floor(
            admission,
            expected_sequence=expected_sequence,
            expected_digest=expected_digest,
            new_sequence=new_sequence,
            new_digest=new_digest,
            profile_lease=self._profile_lease,
        )
        if type(floor_proof) is not floor_proof_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_FLOOR_PROOF_INVALID")
        if (
            floor_proof.owner is not owner
            or floor_proof.profile_lease is not self._profile_lease
            or floor_proof.expected_sequence != expected_sequence
            or floor_proof.expected_digest != expected_digest
            or floor_proof.new_sequence != new_sequence
            or floor_proof.new_digest != new_digest
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_FLOOR_CAS_BINDING_MISMATCH")
        proof_after = validate(admission, profile_lease=self._profile_lease, stage="flooradvanced")
        if type(proof_after) is not proof_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_INVALID")
        self._check_proof_matches_admission(proof_after, view, check_floor=False)
        if (
            proof_after.archive_floor_sequence != new_sequence
            or proof_after.archive_floor_digest != new_digest
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_FLOOR_ADVANCE_MISMATCH")

    def read_atomic_phase_counter_chain_snapshot(self, request_digest: str):
        """Implement the DataV4 one-call request-bound snapshot interface.

        The original audited owner validates the returned pair and its current
        rights/revocation/source generations before this adapter forms the
        V4 immutable receipt. Empty catalog and missing owner read API return
        ``None`` without clock, filesystem, database, or reader I/O.
        """
        if type(request_digest) is not str or _SHA256.fullmatch(request_digest) is None:
            raise PhaseSourceArchiveNotReady("PHASE_COUNTER_CHAIN_REQUEST_INVALID")
        binding = self._registered_production_owner()
        if binding is None:
            return None
        try:
            with self._profile_lease.operation():
                return self._read_atomic_with_owner(request_digest, binding)
        except PhaseSourceArchiveError:
            raise
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PROFILE_LEASE_CLOSED_OR_WRONG_ROOT") from exc

    def _read_atomic_with_owner(self, request_digest: str, binding: tuple[object, object, object]):
        module, _entry, owner = binding
        read_owner = getattr(owner, "read_phase_source_archive_pair", None)
        read_proof_type = getattr(module, "_PhaseSourceArchiveReadProof", None)
        if not callable(read_owner) or read_proof_type is None:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_READ_NOT_IMPLEMENTED")
        self._assert_open_lease()
        if not self._profile_store_target.is_file():
            return None
        pre = self._trusted_now(module, owner, request_digest)
        try:
            uri = self._profile_store_target.as_uri() + "?mode=ro"
            with self._mutex, self._profile_lease.sqlite_connection_scope():
                connection = sqlite3.connect(uri, uri=True, timeout=5.0, isolation_level=None)
                try:
                    connection.execute("PRAGMA query_only=ON")
                    connection.execute("PRAGMA busy_timeout=5000")
                    connection.execute("PRAGMA trusted_schema=OFF")
                    connection.execute("BEGIN")
                    self._verify_db(connection, writable=False)
                    rows = connection.execute(
                        "SELECT seq, request_digest, pair_digest, pair_payload_json, previous_archive_digest, archive_digest, "
                        "evidence_class, owner_read_json, rights_receipt_digest, rights_digest, revocation_digest, "
                        "counter_chain_digest, generation_scope, source_generation, rights_generation, "
                        "revocation_generation, trusted_clock_proof_json, archive_floor_sequence, "
                        "archive_floor_digest, current_provider_id, current_record_id, current_revision_id, "
                        "current_raw_sha256, predecessor_provider_id, predecessor_record_id, "
                        "predecessor_revision_id, predecessor_raw_sha256 FROM pair_snapshots "
                        "WHERE request_digest=? AND evidence_class='SOURCE' ORDER BY seq DESC LIMIT 1",
                        (request_digest,),
                    ).fetchone()
                    if rows is None:
                        connection.rollback()
                        return None
                    record = self._row_mapping(rows)
                    head = connection.execute(
                        "SELECT last_sequence,last_digest FROM archive_head WHERE singleton=1"
                    ).fetchone()
                    if head is None:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_MISSING")
                    record["head_sequence"], record["head_digest"] = int(head[0]), str(head[1])
                    self._verify_pair_rows(connection, record)
                    if record["request_digest"] != request_digest:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_REQUEST_BINDING_MISMATCH")
                    # This callback is the exact original source owner. It must
                    # compare pair bytes with its current source, rights,
                    # revocation and persistent owner floor; the archive does
                    # not decide source eligibility itself.
                    owner_read, proof = read_owner(
                        request_digest, record, profile_lease=self._profile_lease,
                        stage="read",
                    )
                    if type(owner_read) is not getattr(module, "PhaseCounterChainOwnerRead", None):
                        raise PhaseSourceArchiveNotReady("PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
                    if type(proof) is not read_proof_type:
                        raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_READ_PROOF_INVALID")
                    if (
                        proof.owner is not owner
                        or proof.registry is not self._registry
                        or proof.catalog_entry is not self._catalog_entry
                        or proof.profile_lease is not self._profile_lease
                    ):
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_READ_PROOF_BINDING_MISMATCH")
                    if owner_read.as_dict() != record["pair_payload"].get("owner_read"):
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_PAIR_CHANGED")
                    self._check_read_proof(record, owner_read, proof, read_proof_type)
                    post = self._trusted_now(module, owner, request_digest)
                    if post < pre:
                        raise PhaseSourceArchiveCorrupt("PHASE_TRUSTED_CLOCK_ROLLBACK")
                    proof_now = _aware_instant(proof.trusted_clock_proof["issued_at"], "clock_issued_at")
                    expires = _aware_instant(proof.trusted_clock_proof["expires_at"], "clock_expires_at")
                    if post >= expires or proof_now > post:
                        raise PhaseSourceArchiveNotReady("PHASE_TRUSTED_CLOCK_PROOF_EXPIRED")
                    snapshot_module = importlib.import_module("aq_next.data.paper_phase_counter_chain_owner")
                    snapshot = snapshot_module.AtomicPhaseCounterChainSnapshot.from_single_read(
                        snapshot_id=uuid.uuid4().hex,
                        atomic_read_id=f"sqlite-read-{uuid.uuid4().hex}",
                        owner_read=owner_read,
                        archive_schema_id=PHASE_SOURCE_ARCHIVE_SCHEMA,
                        archive_sequence=int(record["seq"]),
                        archive_digest=str(record["archive_digest"]),
                        archive_pair_digest=str(record["pair_digest"]),
                    )
                    if snapshot.request_digest != request_digest:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_REQUEST_BINDING_MISMATCH")
                    connection.commit()
                    return snapshot
                except Exception:
                    if connection.in_transaction:
                        connection.rollback()
                    raise
                finally:
                    connection.close()
        except PhaseSourceArchiveError:
            raise
        except sqlite3.DatabaseError as exc:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SQLITE_ERROR") from exc
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_ATOMIC_READ_FAILED") from exc

    def _trusted_now(self, module: object, owner: object, request_digest: str) -> datetime:
        try:
            state = owner.preflight_archive_read(request_digest)
            if type(state) is not getattr(module, "_PhaseEvidenceOwnerState", None):
                raise TypeError("owner state type mismatch")
            if getattr(state, "_controlled", True) is not False or getattr(owner, "_controlled", True) is not False:
                raise TypeError("controlled source state is not production time authority")
            resources_module = importlib.import_module("aq_next.paper_runtime_resources")
            clock_type = getattr(resources_module, "WindowsNtpClock", None)
            source_clock = getattr(owner, "source_clock", None)
            clock_owner = getattr(source_clock, "__self__", None)
            if (
                type(clock_owner) is not clock_type
                or getattr(source_clock, "__func__", None) is not getattr(clock_type, "commit_reading", None)
                or getattr(source_clock, "__name__", None) != "commit_reading"
            ):
                raise TypeError("Resources commit_reading binding mismatch")
            reading = owner.source_clock()
            if (
                type(reading) is not getattr(module, "ClockReading", None)
                or not is_trusted_ntp_origin(reading.origin)
                or owner.acquisition_authority.verify_trusted_clock(reading) is not True
            ):
                raise ValueError("clock proof rejected")
            lower, upper = reading.lower, reading.upper
            if type(lower) is not datetime or type(upper) is not datetime:
                raise ValueError("clock reading lower edge invalid")
            if lower.tzinfo is None or upper.tzinfo is None or lower > upper:
                raise ValueError("clock reading interval invalid")
            valid_from = _aware_instant(state.valid_from, "owner_valid_from")
            valid_until = _aware_instant(state.valid_until, "owner_valid_until")
            if not valid_from <= lower < valid_until:
                raise ValueError("clock outside owner interval")
            return lower
        except Exception as exc:
            raise PhaseSourceArchiveNotReady("PHASE_TRUSTED_CLOCK_REQUIRED") from exc

    @staticmethod
    def _check_read_proof(record: Mapping[str, Any], owner_read: object, proof: object, proof_type: type) -> None:
        if type(proof) is not proof_type:
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_READ_PROOF_INVALID")
        expected = (
            (owner_read.request_digest, record["request_digest"]),
            (owner_read.source_generation, record["source_generation"]),
            (owner_read.rights_generation, record["rights_generation"]),
            (owner_read.revocation_generation, record["revocation_generation"]),
            (proof.archive_sequence, record["seq"]),
            (proof.archive_digest, record["archive_digest"]),
            (proof.source_generation, record["source_generation"]),
            (proof.rights_generation, record["rights_generation"]),
            (proof.revocation_generation, record["revocation_generation"]),
            (proof.rights_receipt_digest, record["rights_receipt_digest"]),
            (proof.rights_digest, record["rights_digest"]),
            (proof.revocation_digest, record["revocation_digest"]),
            (proof.counter_chain_digest, record["counter_chain_digest"]),
            (proof.generation_scope, record["generation_scope"]),
            (proof.archive_floor_sequence, record["head_sequence"]),
            (proof.archive_floor_digest, record["head_digest"]),
        )
        if any(actual != wanted for actual, wanted in expected):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_READ_MISMATCH")

    @staticmethod
    def _record_identity(record: Mapping[str, Any]) -> dict[str, Any]:
        return {
            "provider_id": record["provider_id"],
            "record_id": record["record_id"],
            "revision_id": record["revision_id"],
            "revision_parent_sha256": record["revision_parent_sha256"],
            "raw_sha256": record["raw_sha256"],
            "rights_receipt_digest": record["rights_receipt_digest"],
            "event_at": record["event_at"],
            "acquired_at": record["acquired_at"],
            "source_available_at": record["source_available_at"],
        }

    @staticmethod
    def _pair_record_columns_match(
        pair_payload: Mapping[str, Any], record: Mapping[str, Any], prefix: str,
    ) -> bool:
        payload_record = pair_payload.get(prefix)
        if type(payload_record) is not dict:
            return False
        return (
            payload_record.get("provider_id") == record.get(f"{prefix}_provider_id")
            and payload_record.get("record_id") == record.get(f"{prefix}_record_id")
            and payload_record.get("revision_id") == record.get(f"{prefix}_revision_id")
            and payload_record.get("raw_sha256") == record.get(f"{prefix}_raw_sha256")
        )

    @staticmethod
    def _initialize_schema(connection: sqlite3.Connection) -> None:
        connection.execute(f"PRAGMA application_id={PHASE_SOURCE_ARCHIVE_APPLICATION_ID}")
        connection.execute("PRAGMA user_version=2")
        connection.execute(
            "CREATE TABLE IF NOT EXISTS archive_head (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
            "last_sequence INTEGER NOT NULL, last_digest TEXT NOT NULL, source_generation_floor INTEGER NOT NULL, "
            "rights_generation_floor INTEGER NOT NULL, revocation_generation_floor INTEGER NOT NULL, "
            "trusted_time_floor TEXT NOT NULL)"
        )
        connection.execute(
            "INSERT OR IGNORE INTO archive_head VALUES (1,0,?,0,0,0,'1970-01-01T00:00:00+00:00')",
            ("0" * 64,),
        )
        connection.execute(
            "CREATE TABLE IF NOT EXISTS source_records (provider_id TEXT NOT NULL, record_id TEXT NOT NULL, "
            "revision_id TEXT NOT NULL, revision_parent_sha256 TEXT, raw_sha256 TEXT NOT NULL, raw_bytes BLOB NOT NULL, "
            "PRIMARY KEY(provider_id,record_id,revision_id))"
        )
        connection.execute(
            "CREATE TABLE IF NOT EXISTS pair_snapshots (seq INTEGER PRIMARY KEY, request_digest TEXT NOT NULL, "
            "pair_digest TEXT NOT NULL UNIQUE, pair_payload_json TEXT NOT NULL, previous_archive_digest TEXT NOT NULL, archive_digest TEXT NOT NULL UNIQUE, "
            "evidence_class TEXT NOT NULL CHECK(evidence_class IN ('SOURCE','CONTROLLED')), owner_read_json TEXT NOT NULL, "
            "rights_receipt_digest TEXT NOT NULL, rights_digest TEXT NOT NULL, revocation_digest TEXT NOT NULL, "
            "counter_chain_digest TEXT NOT NULL, generation_scope TEXT NOT NULL, source_generation INTEGER NOT NULL, "
            "rights_generation INTEGER NOT NULL, revocation_generation INTEGER NOT NULL, trusted_clock_proof_json TEXT NOT NULL, "
            "archive_floor_sequence INTEGER NOT NULL, archive_floor_digest TEXT NOT NULL, current_provider_id TEXT NOT NULL, "
            "current_record_id TEXT NOT NULL, current_revision_id TEXT NOT NULL, current_raw_sha256 TEXT NOT NULL, "
            "predecessor_provider_id TEXT NOT NULL, predecessor_record_id TEXT NOT NULL, predecessor_revision_id TEXT NOT NULL, "
            "predecessor_raw_sha256 TEXT NOT NULL)"
        )
        connection.execute("CREATE INDEX IF NOT EXISTS pair_snapshots_request_seq ON pair_snapshots(request_digest,seq DESC)")
        connection.execute(
            "CREATE TRIGGER IF NOT EXISTS source_records_no_update BEFORE UPDATE ON source_records "
            "BEGIN SELECT RAISE(ABORT,'immutable phase source record'); END"
        )
        connection.execute(
            "CREATE TRIGGER IF NOT EXISTS source_records_no_delete BEFORE DELETE ON source_records "
            "BEGIN SELECT RAISE(ABORT,'immutable phase source record'); END"
        )
        connection.execute(
            "CREATE TRIGGER IF NOT EXISTS pair_snapshots_no_update BEFORE UPDATE ON pair_snapshots "
            "BEGIN SELECT RAISE(ABORT,'immutable phase pair'); END"
        )
        connection.execute(
            "CREATE TRIGGER IF NOT EXISTS pair_snapshots_no_delete BEFORE DELETE ON pair_snapshots "
            "BEGIN SELECT RAISE(ABORT,'immutable phase pair'); END"
        )

    @staticmethod
    def _assert_existing_schema(connection: sqlite3.Connection) -> None:
        """Never relabel or initialize an existing unrelated/corrupt SQLite file."""
        app_id = connection.execute("PRAGMA application_id").fetchone()[0]
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if app_id != PHASE_SOURCE_ARCHIVE_APPLICATION_ID or version != 2:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_EXISTING_SCHEMA_MISMATCH")
        objects = {
            (str(row[0]), str(row[1])) for row in connection.execute(
                "SELECT type,name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            )
        }
        expected = {
            ("table", "archive_head"), ("table", "source_records"), ("table", "pair_snapshots"),
            ("index", "pair_snapshots_request_seq"),
            ("trigger", "source_records_no_update"), ("trigger", "source_records_no_delete"),
            ("trigger", "pair_snapshots_no_update"), ("trigger", "pair_snapshots_no_delete"),
        }
        if objects != expected:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_EXISTING_SCHEMA_MISMATCH")

    @staticmethod
    def _verify_db(connection: sqlite3.Connection, *, writable: bool) -> None:
        app_id = connection.execute("PRAGMA application_id").fetchone()[0]
        version = connection.execute("PRAGMA user_version").fetchone()[0]
        if app_id != PHASE_SOURCE_ARCHIVE_APPLICATION_ID or version != 2:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SCHEMA_MISMATCH")
        quick = connection.execute("PRAGMA quick_check").fetchone()
        if quick != ("ok",):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_INTEGRITY_CHECK_FAILED")
        head = connection.execute(
            "SELECT last_sequence,last_digest,source_generation_floor,rights_generation_floor,"
            "revocation_generation_floor,trusted_time_floor FROM archive_head WHERE singleton=1"
        ).fetchone()
        if head is None:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_MISSING")
        sequence, digest = int(head[0]), str(head[1])
        _require_digest(digest, "archive_head_digest")
        for row in connection.execute("SELECT raw_sha256,raw_bytes,revision_parent_sha256 FROM source_records"):
            raw_digest, raw_bytes, parent_digest = row
            if _sha_bytes(bytes(raw_bytes)) != raw_digest:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SOURCE_RECORD_DIGEST_INVALID")
            if parent_digest is not None:
                _require_digest(parent_digest, "revision_parent_sha256")
        if sequence == 0:
            if digest != "0" * 64:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_EMPTY_HEAD_INVALID")
            count = connection.execute("SELECT COUNT(*) FROM pair_snapshots").fetchone()[0]
            raw_count = connection.execute("SELECT COUNT(*) FROM source_records").fetchone()[0]
            if count != 0 or raw_count != 0:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_REGRESSION")
            if (int(head[2]), int(head[3]), int(head[4])) != (0, 0, 0):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_EMPTY_FLOOR_INVALID")
            return
        last = connection.execute(
            "SELECT seq,archive_digest FROM pair_snapshots ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        if last is None or int(last[0]) != sequence or last[1] != digest:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_REGRESSION")
        previous = "0" * 64
        expected_seq = 1
        previous_generations: tuple[int, int, int] | None = None
        previous_clock_issued: datetime | None = None
        source_origin: tuple[str, str] | None = None
        pair_fields = (
            "seq", "request_digest", "pair_digest", "pair_payload_json", "previous_archive_digest", "archive_digest",
            "evidence_class", "owner_read_json", "rights_receipt_digest", "rights_digest", "revocation_digest",
            "counter_chain_digest", "generation_scope", "source_generation", "rights_generation",
            "revocation_generation", "trusted_clock_proof_json", "archive_floor_sequence", "archive_floor_digest",
            "current_provider_id", "current_record_id", "current_revision_id", "current_raw_sha256",
            "predecessor_provider_id", "predecessor_record_id", "predecessor_revision_id", "predecessor_raw_sha256",
        )
        query = "SELECT " + ",".join(pair_fields) + " FROM pair_snapshots ORDER BY seq"
        last_row: dict[str, Any] | None = None
        for row in connection.execute(query):
            record = dict(zip(pair_fields, row, strict=True))
            seq = int(record["seq"])
            pair_digest = record["pair_digest"]
            parent = record["previous_archive_digest"]
            archive_digest = record["archive_digest"]
            if int(seq) != expected_seq or parent != previous:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_CHAIN_GAP_OR_ROLLBACK")
            body = {
                "sequence": int(seq), "previous_archive_digest": parent,
                "pair_digest": pair_digest,
                "current_record_key": (
                    record["current_provider_id"], record["current_record_id"], record["current_revision_id"],
                ),
                "predecessor_record_key": (
                    record["predecessor_provider_id"], record["predecessor_record_id"],
                    record["predecessor_revision_id"],
                ),
                "evidence_class": record["evidence_class"],
            }
            if _sha_bytes(_canonical(body)) != archive_digest:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_CHAIN_DIGEST_INVALID")
            try:
                pair_payload = json.loads(record["pair_payload_json"])
            except (TypeError, json.JSONDecodeError) as exc:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_PAYLOAD_INVALID") from exc
            record["pair_payload"] = pair_payload
            record["owner_read"] = json.loads(record["owner_read_json"])
            record["trusted_clock_proof"] = json.loads(record["trusted_clock_proof_json"])
            if (
                _canonical(pair_payload).decode("utf-8") != record["pair_payload_json"]
                or _sha_bytes(_canonical(pair_payload)) != pair_digest
                or record["owner_read"] != pair_payload.get("owner_read")
                or pair_payload.get("request_digest") != record["request_digest"]
                or pair_payload.get("evidence_class") != record["evidence_class"]
                or pair_payload.get("rights_receipt_digest") != record["rights_receipt_digest"]
                or pair_payload.get("rights_digest") != record["rights_digest"]
                or pair_payload.get("revocation_digest") != record["revocation_digest"]
                or pair_payload.get("counter_chain_digest") != record["counter_chain_digest"]
                or pair_payload.get("generation_scope") != record["generation_scope"]
                or pair_payload.get("source_generation") != record["source_generation"]
                or pair_payload.get("rights_generation") != record["rights_generation"]
                or pair_payload.get("revocation_generation") != record["revocation_generation"]
                or pair_payload.get("trusted_clock_proof") != record["trusted_clock_proof"]
                or int(record["archive_floor_sequence"]) != int(seq) - 1
                or record["archive_floor_digest"] != parent
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_DIGEST_INVALID")
            origin_binding = pair_payload.get("origin_profile_binding_sha256")
            origin_account = pair_payload.get("origin_account_id")
            if record["evidence_class"] == "CONTROLLED":
                if origin_binding is not None or origin_account is not None:
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_CONTROLLED_ORIGIN_INVALID")
            else:
                if (origin_binding is None) != (origin_account is None):
                    raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_PAIR_INCOMPLETE")
                if origin_binding is not None:
                    _require_digest(origin_binding, "origin_profile_binding_sha256")
                    if (
                        type(origin_account) is not str or not origin_account
                        or origin_account != origin_account.strip()
                        or len(origin_account) > 256
                        or any(ord(char) < 32 for char in origin_account)
                    ):
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_ACCOUNT_INVALID")
                    origin = (origin_binding, origin_account)
                    if source_origin is not None and source_origin != origin:
                        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_CHANGED")
                    source_origin = origin
            generations = tuple(int(record[name]) for name in (
                "source_generation", "rights_generation", "revocation_generation",
            ))
            if previous_generations is not None and any(
                current < prior for current, prior in zip(generations, previous_generations, strict=True)
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_GENERATION_REGRESSION")
            previous_generations = generations
            clock_issued = _aware_instant(record["trusted_clock_proof"].get("issued_at"), "clock_issued_at")
            if previous_clock_issued is not None and clock_issued < previous_clock_issued:
                raise PhaseSourceArchiveCorrupt("PHASE_TRUSTED_CLOCK_ROLLBACK")
            previous_clock_issued = clock_issued
            if not all(
                PhaseSourceArchive._pair_record_columns_match(pair_payload, record, prefix)
                for prefix in ("current", "predecessor")
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_IDENTITY_INVALID")
            PhaseSourceArchive._verify_pair_rows(connection, record)
            previous = archive_digest
            expected_seq += 1
            last_row = record
        if expected_seq - 1 != sequence:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SEQUENCE_ROLLBACK")
        assert last_row is not None
        if (
            int(head[2]) != int(last_row["source_generation"])
            or int(head[3]) != int(last_row["rights_generation"])
            or int(head[4]) != int(last_row["revocation_generation"])
            or head[5] != last_row["trusted_clock_proof"]["issued_at"]
        ):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_FLOOR_MISMATCH")
        orphan_count = connection.execute(
            "SELECT COUNT(*) FROM source_records AS s WHERE "
            "NOT EXISTS (SELECT 1 FROM pair_snapshots AS p WHERE "
            "(p.current_provider_id=s.provider_id AND p.current_record_id=s.record_id AND p.current_revision_id=s.revision_id) "
            "OR (p.predecessor_provider_id=s.provider_id AND p.predecessor_record_id=s.record_id AND p.predecessor_revision_id=s.revision_id))"
        ).fetchone()[0]
        if orphan_count:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORPHAN_SOURCE_RECORD")

    @staticmethod
    def _check_archive_floor(connection: sqlite3.Connection, view: Mapping[str, Any]) -> None:
        row = connection.execute(
            "SELECT last_sequence,last_digest,source_generation_floor,rights_generation_floor,"
            "revocation_generation_floor,trusted_time_floor FROM archive_head WHERE singleton=1"
        ).fetchone()
        if row is None:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_HEAD_MISSING")
        last_sequence, _last_digest, source_floor, rights_floor, revoke_floor, time_floor = row
        if view["archive_floor_sequence"] != int(last_sequence):
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_FLOOR_REGRESSION")
        if view["archive_floor_digest"] != _last_digest:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_OWNER_FLOOR_DIGEST_MISMATCH")
        for name, floor in (("source_generation", source_floor), ("rights_generation", rights_floor), ("revocation_generation", revoke_floor)):
            if view[name] < int(floor):
                raise PhaseSourceArchiveCorrupt(f"PHASE_ARCHIVE_{name.upper()}_REGRESSION")
        current_time = _aware_instant(view["trusted_clock_proof"]["issued_at"], "clock_issued_at")
        if current_time < _aware_instant(time_floor, "trusted_time_floor"):
            raise PhaseSourceArchiveCorrupt("PHASE_TRUSTED_CLOCK_ROLLBACK")

    @staticmethod
    def _insert_raw_record(connection: sqlite3.Connection, record: Mapping[str, Any]) -> tuple[str, str, str]:
        key = (record["provider_id"], record["record_id"], record["revision_id"])
        existing = connection.execute(
            "SELECT raw_sha256,raw_bytes,revision_parent_sha256 FROM source_records "
            "WHERE provider_id=? AND record_id=? AND revision_id=?", key,
        ).fetchone()
        if existing is not None:
            if (
                existing[0] != record["raw_sha256"]
                or bytes(existing[1]) != record["raw_bytes"]
                or existing[2] != record["revision_parent_sha256"]
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_SAME_RECORD_DIFFERENT_BYTES")
            return key
        connection.execute(
            "INSERT INTO source_records (provider_id,record_id,revision_id,revision_parent_sha256,raw_sha256,raw_bytes) "
            "VALUES (?,?,?,?,?,?)",
            (*key, record["revision_parent_sha256"], record["raw_sha256"], sqlite3.Binary(record["raw_bytes"])),
        )
        return key

    @staticmethod
    def _remove_new_empty_database(path: Path) -> None:
        # Called only under the exact ProfileLease after this method created a
        # previously absent DB and rolled back its transaction.
        for candidate in (path, Path(str(path) + "-journal"), Path(str(path) + "-wal"), Path(str(path) + "-shm")):
            try:
                if candidate.exists() and candidate.is_file() and candidate.stat().st_size == 0:
                    candidate.unlink()
            except OSError:
                # Keep the original failure; a leftover empty file remains
                # unreadable because every production read rechecks the owner.
                pass

    @staticmethod
    def _receipt_from_row(request_digest: str, row: tuple[Any, ...], evidence_class: str) -> PhaseSourceArchivePairReceipt:
        return PhaseSourceArchivePairReceipt(
            PHASE_SOURCE_ARCHIVE_SCHEMA, evidence_class, request_digest,
            row[2], int(row[0]), row[1], row[3], row[4],
            int(row[5]), int(row[6]), int(row[7]),
        )

    @staticmethod
    def _row_mapping(row: tuple[Any, ...]) -> dict[str, Any]:
        fields = (
            "seq", "request_digest", "pair_digest", "pair_payload_json", "previous_archive_digest", "archive_digest",
            "evidence_class", "owner_read_json", "rights_receipt_digest", "rights_digest", "revocation_digest",
            "counter_chain_digest", "generation_scope", "source_generation", "rights_generation",
            "revocation_generation", "trusted_clock_proof_json", "archive_floor_sequence", "archive_floor_digest",
            "current_provider_id", "current_record_id", "current_revision_id", "current_raw_sha256",
            "predecessor_provider_id", "predecessor_record_id", "predecessor_revision_id", "predecessor_raw_sha256",
        )
        result = dict(zip(fields, row, strict=True))
        result["owner_read"] = json.loads(result.pop("owner_read_json"))
        result["trusted_clock_proof"] = json.loads(result.pop("trusted_clock_proof_json"))
        result["pair_payload"] = json.loads(result.pop("pair_payload_json"))
        return result

    @staticmethod
    def _verify_pair_rows(connection: sqlite3.Connection, record: Mapping[str, Any]) -> None:
        for prefix in ("current", "predecessor"):
            key = (
                record[f"{prefix}_provider_id"], record[f"{prefix}_record_id"],
                record[f"{prefix}_revision_id"],
            )
            row = connection.execute(
                "SELECT revision_parent_sha256,raw_sha256,raw_bytes "
                "FROM source_records WHERE provider_id=? AND record_id=? AND revision_id=?",
                key,
            ).fetchone()
            if row is None:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_SOURCE_RECORD_MISSING")
            payload_record = record["pair_payload"].get(prefix)
            if type(payload_record) is not dict:
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_PAYLOAD_INVALID")
            raw = bytes(row[2])
            if (
                row[1] != record[f"{prefix}_raw_sha256"]
                or _sha_bytes(raw) != row[1]
                or row[0] != payload_record.get("revision_parent_sha256")
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_PAIR_RAW_DIGEST_MISMATCH")

    # Explicit CONTROLLED-only mechanics used by the isolated tests below.
    # This is not a production source admission API and it always writes rows
    # with evidence_class=CONTROLLED.
    def _append_controlled_pair_for_tests(
        self,
        *,
        _test_token: object,
        view: Mapping[str, Any],
    ) -> PhaseSourceArchivePairReceipt:
        if _test_token is not _CONTROLLED_TEST_TOKEN:
            raise PhaseSourceArchiveNotReady("PHASE_ARCHIVE_CONTROLLED_TEST_TOKEN_REQUIRED")
        module = _owner_api()
        if type(view.get("owner_read")) is not getattr(module, "PhaseCounterChainOwnerRead", None):
            raise PhaseSourceArchiveNotReady("PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        current = self._raw_record_view(_ControlledRawRecord(view["current"]))
        predecessor = self._raw_record_view(_ControlledRawRecord(view["predecessor"]))
        self._check_pair_record_binding(view["owner_read"], current, predecessor)
        if view["request_digest"] != view["owner_read"].request_digest:
            raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_REQUEST_BINDING_MISMATCH")
        return self._append_view(view, evidence_class="CONTROLLED")

    def _read_controlled_pair_for_tests(self, request_digest: str) -> tuple[dict[str, Any], bytes, bytes] | None:
        if type(request_digest) is not str or _SHA256.fullmatch(request_digest) is None:
            raise PhaseSourceArchiveNotReady("PHASE_COUNTER_CHAIN_REQUEST_INVALID")
        self._assert_open_lease()
        if not self._profile_store_target.is_file():
            return None
        uri = self._profile_store_target.as_uri() + "?mode=ro"
        with self._profile_lease.operation(), self._mutex, self._profile_lease.sqlite_connection_scope():
            connection = sqlite3.connect(uri, uri=True, timeout=5.0, isolation_level=None)
            try:
                connection.execute("PRAGMA query_only=ON")
                connection.execute("BEGIN")
                self._verify_db(connection, writable=False)
                row = connection.execute(
                    "SELECT seq, request_digest, pair_digest, pair_payload_json, previous_archive_digest, archive_digest, "
                    "evidence_class, owner_read_json, rights_receipt_digest, rights_digest, revocation_digest, "
                    "counter_chain_digest, generation_scope, source_generation, rights_generation, "
                    "revocation_generation, trusted_clock_proof_json, archive_floor_sequence, archive_floor_digest, "
                    "current_provider_id, current_record_id, current_revision_id, current_raw_sha256, "
                    "predecessor_provider_id, predecessor_record_id, predecessor_revision_id, predecessor_raw_sha256 "
                    "FROM pair_snapshots WHERE request_digest=? AND evidence_class='CONTROLLED' ORDER BY seq DESC LIMIT 1",
                    (request_digest,),
                ).fetchone()
                if row is None:
                    connection.rollback()
                    return None
                record = self._row_mapping(row)
                self._verify_pair_rows(connection, record)
                records = []
                for prefix in ("current", "predecessor"):
                    source_row = connection.execute(
                        "SELECT raw_bytes FROM source_records WHERE provider_id=? AND record_id=? AND revision_id=?",
                        (record[f"{prefix}_provider_id"], record[f"{prefix}_record_id"], record[f"{prefix}_revision_id"]),
                    ).fetchone()
                    records.append(bytes(source_row[0]))
                connection.commit()
                return record, records[0], records[1]
            finally:
                connection.close()


def _controlled_test_token() -> object:
    """Private test token accessor; importing this never creates production authority."""
    return _CONTROLLED_TEST_TOKEN


def _cold_archive_origin_state(
    origins: set[tuple[str, str]],
    *,
    origin_missing: bool,
    expected_profile_binding_hash: str,
    expected_account_id: str,
) -> tuple[str, str | None, str | None, str | None]:
    """Compare already-validated archive claims without granting authority."""

    if len(origins) > 1:
        raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_CHANGED")
    if origin_missing or not origins:
        return "NOT_ESTABLISHED", None, None, None
    origin_profile, origin_account = next(iter(origins))
    if (origin_profile, origin_account) != (expected_profile_binding_hash, expected_account_id):
        return "MISMATCH", "PHASE_ARCHIVE_ORIGIN_MISMATCH", origin_profile, origin_account
    return "MATCH", None, origin_profile, origin_account


def _verify_phase_source_archive_cold_connection(
    connection: sqlite3.Connection,
    *,
    expected_profile_binding_hash: str,
    expected_account_id: str,
    copy_profile_lease: object | None,
    copy_archive_path: str | Path,
    allow_caller_transaction: bool = False,
) -> PhaseSourceArchiveColdConnectionValidation:
    """Validate one archive copy using the archive's original validator.

    ``expected_profile_binding_hash`` and ``expected_account_id`` come from
    Maintenance's already-validated original-profile manifest/cold plan. They
    are compared with the archive's original SOURCE identity. For a live copy,
    ``copy_profile_lease`` and SQLite ``main`` independently bind the store.
    For a cold backup object, the caller has already bound the object path and
    bytes to its validated manifest; SQLite ``main`` is checked against that
    exact object path. In either case the same schema, chain, origin, and
    generation validator is used. This function performs only reads and never
    consults a source provider, trusted clock, catalog, profile writer, or
    external anti-rollback floor.

    A structurally valid SOURCE copy therefore returns ``UNVERIFIED`` until
    the original owner's durable floor and current rights/source proofs are
    checked by its live reader. Controlled-only copies prove structure only.
    """

    schema_id = "AQN-PAPER-PHASE-SOURCE-ARCHIVE-COLD-CONNECTION/1"

    def result(
        state: str, code: str | None, *, source_rows: int | None = None,
        controlled_rows: int | None = None, head_sequence: int | None = None,
        head_digest: str | None = None, copy_binding: str = "NOT_CHECKED",
        origin_binding: str = "NOT_ESTABLISHED", floor_binding: str = "UNVERIFIED",
        origin_profile: str | None = None, origin_account: str | None = None,
        source_generation: int | None = None, rights_generation: int | None = None,
        revocation_generation: int | None = None, trusted_time_floor: str | None = None,
    ) -> PhaseSourceArchiveColdConnectionValidation:
        return PhaseSourceArchiveColdConnectionValidation(
            schema_id, state, code, source_rows, controlled_rows, head_sequence,
            head_digest, copy_binding, origin_binding, floor_binding,
            origin_profile, origin_account, source_generation, rights_generation,
            revocation_generation, trusted_time_floor,
        )

    if (
        type(connection) is not sqlite3.Connection
        or type(expected_profile_binding_hash) is not str
        or _SHA256.fullmatch(expected_profile_binding_hash) is None
        or type(expected_account_id) is not str
        or not expected_account_id
        or expected_account_id != expected_account_id.strip()
        or len(expected_account_id) > 256
        or any(ord(char) < 32 for char in expected_account_id)
    ):
        return result("UNVERIFIED", "COLD_EXPECTED_ORIGIN_INVALID")

    copy_binding = "NOT_CHECKED"
    started_transaction = False
    try:
        supplied_copy_path = Path(copy_archive_path)
        if copy_profile_lease is not None:
            _lease_module, lease_type, _bind_target, _commit_decorator, _operation_decorator = _profile_lease_api()
            if type(copy_profile_lease) is not lease_type:
                return result("FAIL", "COLD_COPY_PROFILE_LEASE_REQUIRED")
            copy_profile_lease.assert_owner()
            expected_copy_path = Path(copy_profile_lease.assert_store_path(supplied_copy_path)).resolve(strict=True)
        else:
            # Maintenance supplies an object path only after its existing
            # manifest, relative-path, size, and SHA checks have succeeded.
            # Reject a symlink leaf and non-regular object here as a second
            # local binding check; no profile lease is acquired in this path.
            try:
                leaf_mode = supplied_copy_path.lstat().st_mode
                expected_copy_path = supplied_copy_path.resolve(strict=True)
                resolved_mode = expected_copy_path.stat().st_mode
            except OSError:
                return result("FAIL", "COLD_COPY_OBJECT_PATH_UNAVAILABLE")
            if stat_module.S_ISLNK(leaf_mode) or not stat_module.S_ISREG(leaf_mode) or not stat_module.S_ISREG(resolved_mode):
                return result("FAIL", "COLD_COPY_OBJECT_NOT_REGULAR")
        db_rows = connection.execute("PRAGMA database_list").fetchall()
        main_rows = [row for row in db_rows if row[1] == "main"]
        if len(main_rows) != 1 or not main_rows[0][2]:
            return result("FAIL", "COLD_COPY_DATABASE_PATH_UNAVAILABLE")
        actual_copy_path = Path(main_rows[0][2]).resolve(strict=True)
        if actual_copy_path != expected_copy_path:
            return result("FAIL", "COLD_COPY_STORE_PATH_MISMATCH", copy_binding="MISMATCH")
        copy_binding = "MATCH"
        caller_transaction = connection.in_transaction
        if caller_transaction and not allow_caller_transaction:
            return result("FAIL", "COLD_CONNECTION_TRANSACTION_ALREADY_ACTIVE", copy_binding=copy_binding)
        if connection.execute("PRAGMA query_only").fetchone() != (1,):
            return result("FAIL", "COLD_CONNECTION_NOT_QUERY_ONLY", copy_binding=copy_binding)
        if connection.execute("PRAGMA trusted_schema").fetchone() != (0,):
            return result("FAIL", "COLD_CONNECTION_TRUSTED_SCHEMA_ENABLED", copy_binding=copy_binding)

        if not caller_transaction:
            connection.execute("BEGIN")
            started_transaction = True
        PhaseSourceArchive._assert_existing_schema(connection)
        PhaseSourceArchive._verify_db(connection, writable=False)
        head = connection.execute(
            "SELECT last_sequence,last_digest,source_generation_floor,rights_generation_floor,"
            "revocation_generation_floor,trusted_time_floor FROM archive_head WHERE singleton=1"
        ).fetchone()
        counts = connection.execute(
            "SELECT evidence_class,COUNT(*) FROM pair_snapshots GROUP BY evidence_class"
        ).fetchall()
        by_class = {str(kind): int(count) for kind, count in counts}
        source_rows = by_class.get("SOURCE", 0)
        controlled_rows = by_class.get("CONTROLLED", 0)
        head_sequence, head_digest = int(head[0]), str(head[1])
        source_generation, rights_generation, revocation_generation = (
            int(head[2]), int(head[3]), int(head[4]),
        )
        trusted_time_floor = str(head[5])
        if source_rows == 0:
            return result(
                "COLD_STRUCTURAL_VALID", None,
                source_rows=source_rows, controlled_rows=controlled_rows,
                head_sequence=head_sequence, head_digest=head_digest,
                copy_binding=copy_binding, origin_binding="NOT_ESTABLISHED",
                floor_binding="NOT_APPLICABLE",
                source_generation=source_generation, rights_generation=rights_generation,
                revocation_generation=revocation_generation, trusted_time_floor=trusted_time_floor,
            )

        origins: set[tuple[str, str]] = set()
        origin_missing = False
        for (payload_text,) in connection.execute(
            "SELECT pair_payload_json FROM pair_snapshots WHERE evidence_class='SOURCE' ORDER BY seq"
        ):
            payload = json.loads(payload_text)
            profile_binding = payload.get("origin_profile_binding_sha256")
            account_id = payload.get("origin_account_id")
            if profile_binding is None and account_id is None:
                origin_missing = True
                continue
            if (profile_binding is None) != (account_id is None):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_PAIR_INCOMPLETE")
            _require_digest(profile_binding, "origin_profile_binding_sha256")
            if (
                type(account_id) is not str or not account_id
                or account_id != account_id.strip() or len(account_id) > 256
                or any(ord(char) < 32 for char in account_id)
            ):
                raise PhaseSourceArchiveCorrupt("PHASE_ARCHIVE_ORIGIN_ACCOUNT_INVALID")
            origins.add((profile_binding, account_id))
        origin_binding, origin_error, origin_profile, origin_account = _cold_archive_origin_state(
            origins,
            origin_missing=origin_missing,
            expected_profile_binding_hash=expected_profile_binding_hash,
            expected_account_id=expected_account_id,
        )
        if origin_binding == "NOT_ESTABLISHED":
            return result(
                "UNVERIFIED", "PHASE_ARCHIVE_ORIGIN_NOT_ESTABLISHED",
                source_rows=source_rows, controlled_rows=controlled_rows,
                head_sequence=head_sequence, head_digest=head_digest,
                copy_binding=copy_binding, origin_binding="NOT_ESTABLISHED",
                floor_binding="UNVERIFIED",
                source_generation=source_generation, rights_generation=rights_generation,
                revocation_generation=revocation_generation, trusted_time_floor=trusted_time_floor,
            )
        if origin_binding == "MISMATCH":
            return result(
                "FAIL", origin_error,
                source_rows=source_rows, controlled_rows=controlled_rows,
                head_sequence=head_sequence, head_digest=head_digest,
                copy_binding=copy_binding, origin_binding="MISMATCH",
                floor_binding="UNVERIFIED", origin_profile=origin_profile,
                origin_account=origin_account,
                source_generation=source_generation, rights_generation=rights_generation,
                revocation_generation=revocation_generation, trusted_time_floor=trusted_time_floor,
            )
        return result(
            "UNVERIFIED", "OWNER_EXTERNAL_FLOOR_NOT_VERIFIED",
            source_rows=source_rows, controlled_rows=controlled_rows,
            head_sequence=head_sequence, head_digest=head_digest,
            copy_binding=copy_binding, origin_binding="MATCH",
            floor_binding="UNVERIFIED", origin_profile=origin_profile,
            origin_account=origin_account,
            source_generation=source_generation, rights_generation=rights_generation,
            revocation_generation=revocation_generation, trusted_time_floor=trusted_time_floor,
        )
    except PhaseSourceArchiveError as exc:
        return result("FAIL", exc.code, copy_binding=copy_binding)
    except (OSError, sqlite3.Error, ValueError) as exc:
        code = "COLD_COPY_READ_DENIED" if isinstance(exc, PermissionError) else "COLD_ARCHIVE_READ_FAILED"
        return result("UNVERIFIED", code, copy_binding=copy_binding)
    except Exception:
        return result("UNVERIFIED", "COLD_COPY_OWNER_REVALIDATION_FAILED", copy_binding=copy_binding)
    finally:
        if started_transaction and connection.in_transaction:
            connection.rollback()


def verify_phase_source_archive_cold_connection(
    connection: sqlite3.Connection,
    *,
    expected_profile_binding_hash: str,
    expected_account_id: str,
    copy_profile_lease: object,
    copy_archive_path: str | Path,
) -> PhaseSourceArchiveColdConnectionValidation:
    """Validate a live cold copy through its exact read-only ProfileLease."""

    return _verify_phase_source_archive_cold_connection(
        connection,
        expected_profile_binding_hash=expected_profile_binding_hash,
        expected_account_id=expected_account_id,
        copy_profile_lease=copy_profile_lease,
        copy_archive_path=copy_archive_path,
    )


def verify_phase_source_archive_cold_copy_connection(
    connection: sqlite3.Connection,
    *,
    expected_profile_binding_hash: str,
    expected_account_id: str,
    copy_archive_path: str | Path,
) -> PhaseSourceArchiveColdConnectionValidation:
    """Validate a manifest-bound backup object without acquiring a lease.

    The caller must invoke this only after its existing cold-plan/object
    validator has checked the source manifest, relative object path, size, and
    object SHA. ``expected_profile_binding_hash`` and ``expected_account_id``
    are the original identity from that validated manifest, not the scanned
    copy's profile identity. The supplied connection must already point to
    the copied SQLite main object and be opened read-only/immutable. It may
    already be inside Maintenance's read-only snapshot transaction; in that
    case this validator preserves that transaction and never commits or rolls
    it back. Otherwise it opens and rolls back its own read transaction. It
    additionally checks query-only and trusted-schema settings and exact
    main-path equality. It never writes, acquires a ProfileLease,
    validates current SOURCE rights, or treats a matching origin as current
    market authority. External source rollback floor stays UNVERIFIED.
    """

    return _verify_phase_source_archive_cold_connection(
        connection,
        expected_profile_binding_hash=expected_profile_binding_hash,
        expected_account_id=expected_account_id,
        copy_profile_lease=None,
        copy_archive_path=copy_archive_path,
        allow_caller_transaction=True,
    )
