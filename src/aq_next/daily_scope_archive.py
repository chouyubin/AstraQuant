"""Durable archive and cold read for immutable daily-scope proposals.

This module stores an already-validated ``DailyScopeVersionProposal`` as an
immutable, content-addressed JSON artifact in the original ``SnapshotStore``
disclosure namespace.  The archive is data integrity only: an archived
proposal never authorizes anything, never activates a version, never binds an
account or Ledger, and never supplies Source provenance, rights, current-owner
evidence or adoption.  Main must revalidate the original source and its
linkage before any future use.  This module does not perform renewal,
activation or PIT work and must not be reported as doing so.

The public functions require the exact original ``SnapshotStore`` and its
active original ``ProfileLease``; they do not construct stores, profiles or
leases.  Store path, lifecycle, deduplication and content-hash validation
remain owned by ``SnapshotStore``.  Cold reads establish only that the stored
bytes are the same immutable proposal facts supplied at archive time.
"""

from __future__ import annotations

import hashlib
import json
import re
import unicodedata
from typing import Any

from aq_next.daily_scope_versions import (
    DailyScopeVersionError,
    DailyScopeVersionProposal,
    PROPOSAL_SCHEMA,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.profile_lease import ProfileLease


ARCHIVE_SCHEMA_ID = "AQN-PAPER-DAILY-SCOPE-PROPOSAL-ARCHIVE/1"
REFERENCE_PATTERN = re.compile(r"^snapshot-content:sha256:([0-9a-f]{64})$")
MAX_ARCHIVE_BYTES = 2 * 1024 * 1024
MAX_PROPOSAL_ITEMS = 100_000

_ENVELOPE_KEYS = frozenset(
    {
        "schema_id",
        "account_id",
        "configuration_digest",
        "proposal",
        "activation_authority",
        "source_authority",
    }
)
_RECORD_KEYS = frozenset(
    {
        "schema",
        "kind",
        "base_id",
        "current_id",
        "version_id",
        "items",
        "effective_from",
        "source_provider_id",
        "source_digest",
        "source_observed_at",
        "minimum_listing_calendar_months",
        "activation_authority",
        "source_authority",
    }
)


class DailyScopeArchiveError(ValueError):
    """Archive refusal with a stable public ``code``."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


def _canonical_json_bytes(value: Any) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _reject_constant(value: str) -> None:
    raise ValueError(f"non-finite JSON constant {value!r} is forbidden")


def _object_without_duplicate_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise DailyScopeArchiveError(
                "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
                f"duplicate JSON key {key!r}",
            )
        result[key] = value
    return result


def _strict_json_bytes(raw_bytes: bytes) -> Any:
    try:
        text = raw_bytes.decode("utf-8")
        return json.loads(
            text,
            object_pairs_hook=_object_without_duplicate_keys,
            parse_constant=_reject_constant,
        )
    except DailyScopeArchiveError:
        raise
    except (json.JSONDecodeError, UnicodeDecodeError, TypeError, ValueError, RecursionError) as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            "archive bytes are not strict canonical JSON",
        ) from exc


def _validate_account_id(account_id: str, *, field_name: str) -> None:
    if type(account_id) is not str or not account_id or len(account_id) > 160:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ACCOUNT_ID_INVALID",
            f"{field_name} must be a nonempty string of at most 160 characters",
        )
    if any(ch.isspace() or unicodedata.category(ch).startswith("C") for ch in account_id):
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ACCOUNT_ID_INVALID",
            f"{field_name} contains whitespace or a control character",
        )


def _validate_configuration_digest(digest: str, *, field_name: str) -> None:
    if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_CONFIGURATION_DIGEST_INVALID",
            f"{field_name} must be 64 lowercase hexadecimal characters",
        )


def _validate_reference(reference: str) -> str:
    match = REFERENCE_PATTERN.fullmatch(reference) if type(reference) is str else None
    if match is None:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_REFERENCE_INVALID",
            "reference must be snapshot-content:sha256 plus 64 lowercase hex characters",
        )
    return match.group(1)


def _require_original_store(snapshot_store: SnapshotStore) -> ProfileLease:
    if type(snapshot_store) is not SnapshotStore:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_INVALID",
            "the exact original SnapshotStore type is required",
        )
    try:
        lease = getattr(snapshot_store, "_profile_lease", None)
    except Exception as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_INVALID",
            "SnapshotStore profile lease is unavailable",
        ) from exc
    if type(lease) is not ProfileLease:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_INVALID",
            "the original active ProfileLease is required; foreign substitutes are refused",
        )
    try:
        state = lease.lifecycle_state
    except Exception as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_INVALID",
            "ProfileLease lifecycle state cannot be observed",
        ) from exc
    if state != "ACTIVE":
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_INVALID",
            f"ProfileLease lifecycle state {state!r} is not ACTIVE",
        )
    return lease


def _validate_record(record: Any, *, require_json_list_items: bool) -> dict[str, Any]:
    if type(record) is not dict or frozenset(record) != _RECORD_KEYS:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal record must contain exactly the original record keys",
        )
    if record["schema"] != PROPOSAL_SCHEMA:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal record schema is not the original proposal schema",
        )
    if record["activation_authority"] is not False or record["source_authority"] is not False:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal authority flags must both be exactly false",
        )
    items = record["items"]
    if require_json_list_items and type(items) is not list:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal items must be a JSON list",
        )
    if type(items) not in (list, tuple):
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal items must be a list or tuple",
        )
    if len(items) > MAX_PROPOSAL_ITEMS:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            f"proposal items exceed the bound {MAX_PROPOSAL_ITEMS}",
        )
    return record


def _reconstruct_proposal(record: dict[str, Any]) -> DailyScopeVersionProposal:
    try:
        return DailyScopeVersionProposal(
            kind=record["kind"],
            base_id=record["base_id"],
            current_id=record["current_id"],
            version_id=record["version_id"],
            items=tuple(record["items"]),
            effective_from=record["effective_from"],
            source_provider_id=record["source_provider_id"],
            source_digest=record["source_digest"],
            source_observed_at=record["source_observed_at"],
            minimum_listing_calendar_months=record["minimum_listing_calendar_months"],
        )
    except (DailyScopeVersionError, TypeError, ValueError, KeyError) as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_RECORD_INVALID",
            "proposal record cannot reconstruct the frozen proposal",
        ) from exc


def _validate_envelope(
    envelope: Any,
    *,
    expected_account_id: str,
    expected_configuration_digest: str,
) -> dict[str, Any]:
    if type(envelope) is not dict or frozenset(envelope) != _ENVELOPE_KEYS:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            "archive envelope must contain exactly the approved keys",
        )
    if envelope["schema_id"] != ARCHIVE_SCHEMA_ID:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            "archive schema_id is not the approved archive schema",
        )
    account_id = envelope["account_id"]
    configuration_digest = envelope["configuration_digest"]
    if type(account_id) is not str or type(configuration_digest) is not str:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            "account_id and configuration_digest must be JSON strings",
        )
    if envelope["activation_authority"] is not False or envelope["source_authority"] is not False:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            "archive authority flags must both be exactly false",
        )
    if account_id != expected_account_id:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ACCOUNT_MISMATCH",
            "archived account_id does not match the expected account",
        )
    if configuration_digest != expected_configuration_digest:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_CONFIGURATION_MISMATCH",
            "archived configuration_digest does not match the expected configuration",
        )
    _validate_record(envelope["proposal"], require_json_list_items=True)
    return envelope


def archive_daily_scope_proposal(
    snapshot_store: SnapshotStore,
    proposal: DailyScopeVersionProposal,
    *,
    account_id: str,
    configuration_digest: str,
) -> str:
    """Store one exact proposal envelope in the original artifact namespace."""
    _require_original_store(snapshot_store)
    _validate_account_id(account_id, field_name="account_id")
    _validate_configuration_digest(configuration_digest, field_name="configuration_digest")
    if type(proposal) is not DailyScopeVersionProposal:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_PROPOSAL_INVALID",
            "the exact DailyScopeVersionProposal type is required",
        )
    try:
        record = proposal.record()
    except Exception as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_PROPOSAL_INVALID",
            "proposal record could not be produced",
        ) from exc
    _validate_record(record, require_json_list_items=False)
    envelope = {
        "schema_id": ARCHIVE_SCHEMA_ID,
        "account_id": account_id,
        "configuration_digest": configuration_digest,
        "proposal": record,
        "activation_authority": False,
        "source_authority": False,
    }
    try:
        raw_bytes = _canonical_json_bytes(envelope)
    except (TypeError, ValueError) as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_PROPOSAL_INVALID",
            "proposal envelope is not canonical JSON",
        ) from exc
    if len(raw_bytes) > MAX_ARCHIVE_BYTES:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_PROPOSAL_INVALID",
            f"proposal envelope exceeds {MAX_ARCHIVE_BYTES} bytes",
        )
    try:
        reference = snapshot_store.store_disclosure_artifact(raw_bytes)
    except Exception as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_FAILURE",
            "original SnapshotStore refused the artifact write",
        ) from exc
    if type(reference) is not str or REFERENCE_PATTERN.fullmatch(reference) is None:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_FAILURE",
            "original SnapshotStore returned an invalid artifact reference",
        )
    return reference


def read_daily_scope_proposal(
    snapshot_store: SnapshotStore,
    reference: str,
    *,
    expected_account_id: str,
    expected_configuration_digest: str,
) -> DailyScopeVersionProposal:
    """Read and strictly validate one immutable archived proposal."""
    _require_original_store(snapshot_store)
    _validate_account_id(expected_account_id, field_name="expected_account_id")
    _validate_configuration_digest(
        expected_configuration_digest,
        field_name="expected_configuration_digest",
    )
    expected_sha256 = _validate_reference(reference)
    try:
        raw_bytes = snapshot_store.load_disclosure_artifact(reference, expected_sha256)
    except Exception as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_FAILURE",
            "original SnapshotStore refused the artifact read",
        ) from exc
    if raw_bytes is None:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_NOT_FOUND",
            "the requested immutable proposal artifact is absent",
        )
    if type(raw_bytes) is not bytes:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_STORE_FAILURE",
            "original SnapshotStore returned non-bytes artifact content",
        )
    if len(raw_bytes) > MAX_ARCHIVE_BYTES:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ENVELOPE_INVALID",
            f"archive exceeds {MAX_ARCHIVE_BYTES} bytes",
        )
    # The original low-level artifact loader checks reference/path ownership.
    # Verify returned bytes too; a changed cold file cannot retain another
    # immutable proposal's identity merely by keeping its file name.
    if hashlib.sha256(raw_bytes).hexdigest() != expected_sha256:
        raise DailyScopeArchiveError("DAILY_SCOPE_ARCHIVE_CONTENT_HASH_MISMATCH")
    envelope = _strict_json_bytes(raw_bytes)
    validated = _validate_envelope(
        envelope,
        expected_account_id=expected_account_id,
        expected_configuration_digest=expected_configuration_digest,
    )
    record = _validate_record(validated["proposal"], require_json_list_items=True)
    proposal = _reconstruct_proposal(record)
    try:
        canonical_loaded = _canonical_json_bytes(record)
        canonical_rebuilt = _canonical_json_bytes(proposal.record())
    except (TypeError, ValueError) as exc:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ROUND_TRIP_INVALID",
            "archived proposal cannot be canonically round-tripped",
        ) from exc
    if canonical_loaded != canonical_rebuilt:
        raise DailyScopeArchiveError(
            "DAILY_SCOPE_ARCHIVE_ROUND_TRIP_INVALID",
            "archived record differs from the reconstructed proposal record",
        )
    return proposal


def archive_daily_scope_task_identity(snapshot_store, binding_json):
    """Store inert task identity before any account bind; issue no authority."""
    from aq_next.daily_scope_binding import parse_daily_scope_task_binding

    _require_original_store(snapshot_store)
    binding = parse_daily_scope_task_binding(binding_json)
    scope_id = binding.pop("scope_id")
    raw = _canonical_json_bytes(binding)
    digest = hashlib.sha256(raw).hexdigest()
    if scope_id != "daily-scope-" + digest:
        raise DailyScopeArchiveError("DAILY_SCOPE_TASK_IDENTITY_INVALID")
    reference = snapshot_store.store_disclosure_artifact(raw)
    if reference != "snapshot-content:sha256:" + digest:
        raise DailyScopeArchiveError("DAILY_SCOPE_TASK_IDENTITY_INVALID")
    return reference


def read_daily_scope_task_identity(
    snapshot_store, scope_id, *, expected_account_id, expected_configuration_digest,
):
    """Read only the exact content identity named by an original bind receipt."""
    from aq_next.daily_scope_binding import canonical_daily_scope_task_binding

    _require_original_store(snapshot_store)
    matched = re.fullmatch(r"daily-scope-([0-9a-f]{64})", scope_id) if type(scope_id) is str else None
    if matched is None:
        raise DailyScopeArchiveError("DAILY_SCOPE_TASK_IDENTITY_INVALID")
    digest = matched.group(1)
    raw = snapshot_store.load_disclosure_artifact("snapshot-content:sha256:" + digest, digest)
    if (type(raw) is not bytes or len(raw) > 16 * 1024
            or hashlib.sha256(raw).hexdigest() != digest):
        raise DailyScopeArchiveError("DAILY_SCOPE_TASK_IDENTITY_INVALID")
    body = _strict_json_bytes(raw)
    if (type(body) is not dict or "scope_id" in body or _canonical_json_bytes(body) != raw
            or body.get("account_id") != expected_account_id
            or body.get("root_configuration_digest") != expected_configuration_digest):
        raise DailyScopeArchiveError("DAILY_SCOPE_TASK_IDENTITY_INVALID")
    return canonical_daily_scope_task_binding(dict(body, scope_id=scope_id))


__all__ = [
    "ARCHIVE_SCHEMA_ID",
    "DailyScopeArchiveError",
    "archive_daily_scope_proposal",
    "read_daily_scope_proposal",
    "archive_daily_scope_task_identity",
    "read_daily_scope_task_identity",
]

