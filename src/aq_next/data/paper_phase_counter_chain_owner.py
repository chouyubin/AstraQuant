"""Read-only contract for one atomic phase-counter owner snapshot.

This module does not create or mutate a source archive or a user profile. A
qualified production owner must implement the one-call atomic read against its
already-owned archive and the original authority must still revalidate rights,
revocation, generations, and trusted time. A local receipt proves only that
the returned pair/generation envelope is internally consistent; it does not
establish source qualification or grant a capability.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import re
from typing import Protocol

from aq_next.data.paper_phase_evidence import (
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    PhaseCounterChainOwnerRead,
    PhaseEvidenceRequest,
)


ATOMIC_PHASE_COUNTER_SNAPSHOT_SCHEMA = "AQN-PAPER-ATOMIC-PHASE-COUNTER-SNAPSHOT/2"
PHASE_SOURCE_ARCHIVE_SCHEMA = "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")


class AtomicSnapshotContractError(ValueError):
    """An owner snapshot does not satisfy the read-only interface contract."""


def _canonical(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
    except (TypeError, ValueError) as exc:
        raise AtomicSnapshotContractError("snapshot is not canonical JSON") from exc


def _digest(value: str, field: str) -> None:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise AtomicSnapshotContractError(f"{field} must be a lowercase SHA-256 digest")


def _snapshot_body(
    *,
    snapshot_id: str,
    atomic_read_id: str,
    request_digest: str,
    generation_scope: str,
    source_generation: int,
    rights_generation: int,
    revocation_generation: int,
    owner_read: PhaseCounterChainOwnerRead,
    archive_schema_id: str | None = None,
    archive_sequence: int | None = None,
    archive_digest: str | None = None,
    archive_pair_digest: str | None = None,
) -> dict[str, object]:
    return {
        "schema_id": ATOMIC_PHASE_COUNTER_SNAPSHOT_SCHEMA,
        "snapshot_id": snapshot_id,
        "atomic_read_id": atomic_read_id,
        "request_digest": request_digest,
        "generation_scope": generation_scope,
        "source_generation": source_generation,
        "rights_generation": rights_generation,
        "revocation_generation": revocation_generation,
        "owner_read": owner_read.as_dict(),
        "archive_receipt": None if archive_schema_id is None else {
            "schema_id": archive_schema_id,
            "sequence": archive_sequence,
            "archive_digest": archive_digest,
            "pair_digest": archive_pair_digest,
        },
    }


@dataclass(frozen=True)
class AtomicPhaseCounterChainSnapshot:
    """Immutable result of a single owner read over the complete current pair."""

    schema_id: str
    snapshot_id: str
    atomic_read_id: str
    request_digest: str
    generation_scope: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    owner_read: PhaseCounterChainOwnerRead
    archive_schema_id: str | None
    archive_sequence: int | None
    archive_digest: str | None
    archive_pair_digest: str | None
    read_receipt_digest: str

    def __post_init__(self) -> None:
        if self.schema_id != ATOMIC_PHASE_COUNTER_SNAPSHOT_SCHEMA:
            raise AtomicSnapshotContractError("snapshot schema is invalid")
        for name in ("snapshot_id", "atomic_read_id"):
            value = getattr(self, name)
            if type(value) is not str or not value.strip():
                raise AtomicSnapshotContractError(f"{name} is required")
        _digest(self.request_digest, "request_digest")
        _digest(self.read_receipt_digest, "read_receipt_digest")
        if self.generation_scope != PHASE_COUNTER_CHAIN_GENERATION_SCOPE:
            raise AtomicSnapshotContractError("generation scope must cover current and predecessor pair")
        if type(self.owner_read) is not PhaseCounterChainOwnerRead or self.owner_read.status != "PRESENT":
            raise AtomicSnapshotContractError("snapshot requires one PRESENT owner pair read")
        if self.owner_read.request_digest != self.request_digest:
            raise AtomicSnapshotContractError("snapshot and owner read request differ")
        generations = (self.source_generation, self.rights_generation, self.revocation_generation)
        owner_generations = (
            self.owner_read.source_generation,
            self.owner_read.rights_generation,
            self.owner_read.revocation_generation,
        )
        if any(type(value) is not int or value < 0 for value in generations):
            raise AtomicSnapshotContractError("generation values must be non-negative integers")
        if generations != owner_generations:
            raise AtomicSnapshotContractError("snapshot generations do not bind the returned owner pair")
        archive_fields = (
            self.archive_schema_id, self.archive_sequence,
            self.archive_digest, self.archive_pair_digest,
        )
        if all(value is None for value in archive_fields):
            pass
        elif (
            self.archive_schema_id != PHASE_SOURCE_ARCHIVE_SCHEMA
            or type(self.archive_sequence) is not int
            or self.archive_sequence < 1
        ):
            raise AtomicSnapshotContractError("persistent archive receipt is incomplete")
        else:
            _digest(self.archive_digest, "archive_digest")
            _digest(self.archive_pair_digest, "archive_pair_digest")
        body = _snapshot_body(
            snapshot_id=self.snapshot_id,
            atomic_read_id=self.atomic_read_id,
            request_digest=self.request_digest,
            generation_scope=self.generation_scope,
            source_generation=self.source_generation,
            rights_generation=self.rights_generation,
            revocation_generation=self.revocation_generation,
            owner_read=self.owner_read,
            archive_schema_id=self.archive_schema_id,
            archive_sequence=self.archive_sequence,
            archive_digest=self.archive_digest,
            archive_pair_digest=self.archive_pair_digest,
        )
        expected = hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
        if expected != self.read_receipt_digest:
            raise AtomicSnapshotContractError("read receipt does not bind the complete owner pair")

    @classmethod
    def from_single_read(
        cls,
        *,
        snapshot_id: str,
        atomic_read_id: str,
        owner_read: PhaseCounterChainOwnerRead,
        archive_schema_id: str | None = None,
        archive_sequence: int | None = None,
        archive_digest: str | None = None,
        archive_pair_digest: str | None = None,
    ) -> "AtomicPhaseCounterChainSnapshot":
        if type(owner_read) is not PhaseCounterChainOwnerRead or owner_read.status != "PRESENT":
            raise AtomicSnapshotContractError("only a PRESENT owner pair can form a snapshot")
        body = _snapshot_body(
            snapshot_id=snapshot_id,
            atomic_read_id=atomic_read_id,
            request_digest=owner_read.request_digest,
            generation_scope=owner_read.generation_scope,
            source_generation=owner_read.source_generation,
            rights_generation=owner_read.rights_generation,
            revocation_generation=owner_read.revocation_generation,
            owner_read=owner_read,
            archive_schema_id=archive_schema_id,
            archive_sequence=archive_sequence,
            archive_digest=archive_digest,
            archive_pair_digest=archive_pair_digest,
        )
        receipt = hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
        return cls(
            schema_id=ATOMIC_PHASE_COUNTER_SNAPSHOT_SCHEMA,
            snapshot_id=snapshot_id,
            atomic_read_id=atomic_read_id,
            request_digest=owner_read.request_digest,
            generation_scope=owner_read.generation_scope,
            source_generation=owner_read.source_generation,
            rights_generation=owner_read.rights_generation,
            revocation_generation=owner_read.revocation_generation,
            owner_read=owner_read,
            archive_schema_id=archive_schema_id,
            archive_sequence=archive_sequence,
            archive_digest=archive_digest,
            archive_pair_digest=archive_pair_digest,
            read_receipt_digest=receipt,
        )

    def as_dict(self) -> dict[str, object]:
        return {
            **_snapshot_body(
                snapshot_id=self.snapshot_id,
                atomic_read_id=self.atomic_read_id,
                request_digest=self.request_digest,
                generation_scope=self.generation_scope,
                source_generation=self.source_generation,
                rights_generation=self.rights_generation,
                revocation_generation=self.revocation_generation,
                owner_read=self.owner_read,
                archive_schema_id=self.archive_schema_id,
                archive_sequence=self.archive_sequence,
                archive_digest=self.archive_digest,
                archive_pair_digest=self.archive_pair_digest,
            ),
            "read_receipt_digest": self.read_receipt_digest,
            "archive_schema_id": self.archive_schema_id,
            "archive_sequence": self.archive_sequence,
            "archive_digest": self.archive_digest,
            "archive_pair_digest": self.archive_pair_digest,
            "qualification": "NOT_ESTABLISHED",
        }


class AtomicPhaseCounterSnapshotSource(Protocol):
    """Read-only backend contract; implementation must read the whole pair once.

    A complete pair is returned as ``AtomicPhaseCounterChainSnapshot``.
    Missing or non-present outcomes may return a typed negative owner read so
    UNKNOWN and PARTIAL remain distinguishable from an absent row.
    """

    def read_atomic_phase_counter_chain_snapshot(
        self,
        request_digest: str,
    ) -> AtomicPhaseCounterChainSnapshot | PhaseCounterChainOwnerRead | None:
        """Return one immutable pair snapshot or a typed non-present outcome."""
        ...


class PhaseCounterChainOwnerCommitFence(Protocol):
    """Owner-local fence for state that can invalidate an issued pair.

    The owner holds its mutation lock for the lifetime of the surrounding
    context manager. This check must be local and non-blocking with respect to
    provider/network I/O; it compares the protected owner generations and
    validity against the exact issuance snapshot.
    """

    def validate_before_commit(self) -> None:
        """Raise when the protected source/rights/revocation state changed."""
        ...


@dataclass(frozen=True)
class AtomicSnapshotReadResult:
    status: str
    code: str
    snapshot: AtomicPhaseCounterChainSnapshot | None
    error_type: str | None = None
    qualification: str = "NOT_ESTABLISHED"
    owner_read: PhaseCounterChainOwnerRead | None = None

    def __post_init__(self) -> None:
        if self.status not in {"PRESENT", "NOT_READY", "UNKNOWN", "PARTIAL", "ERROR"}:
            raise AtomicSnapshotContractError("read result status is invalid")
        if (self.status == "PRESENT") != (self.snapshot is not None):
            raise AtomicSnapshotContractError("only PRESENT results may carry a snapshot")
        if self.owner_read is not None:
            if (
                type(self.owner_read) is not PhaseCounterChainOwnerRead
                or self.owner_read.status == "PRESENT"
                or self.owner_read.status != self.status
            ):
                raise AtomicSnapshotContractError("typed owner outcome must match the non-present result")

    def as_owner_read(self, request: PhaseEvidenceRequest) -> PhaseCounterChainOwnerRead:
        if type(request) is not PhaseEvidenceRequest:
            raise AtomicSnapshotContractError("request type is invalid")
        if self.status == "PRESENT":
            assert self.snapshot is not None
            if self.snapshot.request_digest != request.request_digest:
                return _empty_owner_read(request.request_digest, "ERROR")
            return self.snapshot.owner_read
        if self.owner_read is not None:
            if self.owner_read.request_digest != request.request_digest:
                return _empty_owner_read(request.request_digest, "ERROR")
            return self.owner_read
        return _empty_owner_read(request.request_digest, self.status)


def _empty_owner_read(request_digest: str, status: str) -> PhaseCounterChainOwnerRead:
    return PhaseCounterChainOwnerRead(
        schema_id=PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
        request_digest=request_digest,
        status=status,
        current_evidence=None,
        previous_request=None,
        previous_baseline=None,
        counter_chain_digest=None,
        rights_receipt_digest=None,
        coverage_digest=None,
        generation_scope=None,
        source_generation=None,
        rights_generation=None,
        revocation_generation=None,
    )


def read_atomic_phase_counter_chain_snapshot(
    source: AtomicPhaseCounterSnapshotSource,
    request: PhaseEvidenceRequest,
) -> AtomicSnapshotReadResult:
    """Perform exactly one call to the source's read-only atomic snapshot API."""
    if type(request) is not PhaseEvidenceRequest:
        return AtomicSnapshotReadResult("ERROR", "PHASE_REQUEST_TYPE_INVALID", None)
    try:
        reader = getattr(source, "read_atomic_phase_counter_chain_snapshot", None)
    except Exception as exc:
        return AtomicSnapshotReadResult(
            "ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR", None, type(exc).__name__,
        )
    if not callable(reader):
        return AtomicSnapshotReadResult("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_NOT_IMPLEMENTED", None)
    try:
        snapshot = reader(request.request_digest)
    except Exception as exc:
        return AtomicSnapshotReadResult(
            "ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR", None, type(exc).__name__,
        )
    if snapshot is None:
        return AtomicSnapshotReadResult("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT", None)
    if type(snapshot) is PhaseCounterChainOwnerRead:
        if snapshot.request_digest != request.request_digest:
            return AtomicSnapshotReadResult("ERROR", "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", None)
        if snapshot.status == "PRESENT":
            return AtomicSnapshotReadResult("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID", None)
        code = {
            "NOT_READY": "PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT",
            "UNKNOWN": "PHASE_COUNTER_CHAIN_OWNER_READ_UNKNOWN",
            "PARTIAL": "PHASE_COUNTER_CHAIN_OWNER_READ_PARTIAL",
            "ERROR": "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR",
        }[snapshot.status]
        return AtomicSnapshotReadResult(
            snapshot.status, code, None, owner_read=snapshot,
        )
    if type(snapshot) is not AtomicPhaseCounterChainSnapshot:
        return AtomicSnapshotReadResult("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID", None)
    if snapshot.request_digest != request.request_digest:
        return AtomicSnapshotReadResult("ERROR", "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", None)
    try:
        snapshot.__post_init__()
    except Exception as exc:
        return AtomicSnapshotReadResult(
            "ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID", None, type(exc).__name__,
        )
    return AtomicSnapshotReadResult("PRESENT", "ATOMIC_OWNER_PAIR_SNAPSHOT_READ", snapshot)
