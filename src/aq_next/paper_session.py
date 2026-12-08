"""Durable Paper research and acceptance handles bound to one leased profile.

The ledger remains the sole authority for pause/stop and financial state.  This
store only remembers which immutable research results were issued and which
exact acceptance receipts were observed, so a recreated runtime can verify and
recover those handles without manufacturing new authority.
"""
from __future__ import annotations

from contextlib import closing
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
import base64
from datetime import datetime
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import tempfile
from threading import RLock, local
from typing import Any
from uuid import UUID, uuid4

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file, assert_sqlite_owned_paths
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence.ledger import anchor_state


class PaperSessionError(RuntimeError):
    pass


_SESSION_COLD_INSPECTION_SEAL = object()
_SESSION_COMPLETED_TEAM_REFERENCE_SEAL = object()
_CLOSE_PLAN_SCAN_LIMIT = 256
_CLOSE_PLAN_PAGE_SCHEMA = "AQN-CLOSE-AVAILABLE-PLAN-PAGE/1"
_CLOSE_PLAN_CURSOR_SCHEMA = "AQN-CLOSE-AVAILABLE-PLAN-CURSOR/1"
_ARCHIVE_CLOSE_PLAN_CURSOR_SCHEMA = "AQN-ARCHIVED-CLOSE-AVAILABLE-PLAN-CURSOR/1"
_ARCHIVE_CLOSE_PLAN_SCAN_LIMIT = 256
_ARCHIVE_CLOSE_PLAN_SQLITE_LENGTH_LIMIT = 256 * 1024
_ARCHIVE_CLOSE_PLAN_SQLITE_VM_STEP_LIMIT = 100_000
_ARCHIVE_CLOSE_PLAN_UNVERIFIED_REASONS = (
    "ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED",
)
_PROFILE_BACKUP_V8_SESSION_REBIND_FIELD = "metadata.body.profile_binding"
_PROFILE_BACKUP_V8_SESSION_REBIND_OPERATION = "PaperSessionStore.profile_binding_rebind"
_PROFILE_BACKUP_V8_SESSION_REBIND_SCHEMA = (
    "AQN-PAPER-SESSION-PROFILE-BINDING-REBIND/1"
)
_SESSION_OWNER_REBINDING_FIELDS = frozenset({
    "schema_id", "owner_id", "field_path", "relative_path",
    "source_binding_sha256", "target_binding_sha256", "owner_operation_id",
    "owner_operation_schema_id", "source_proof_sha256",
    "target_lease_generation", "owner_seal",
})

_SESSION_REBIND_COMMON_BINDING_FIELDS = frozenset({
    "session_id", "profile_binding", "account_id", "mode",
    "jobs_anchor_count", "jobs_anchor_digest",
})
_USER_UAT_REBIND_BINDING_FIELDS = _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
    "origin_profile_binding", "candidate_fingerprint", "attempt_id",
    "configuration_digest", "assembly_digest", "strategy_digest",
    "risk_digest", "calendar_digest", "model_digest",
})
_USER_UAT_TECHNICAL_REVIEW_BINDING_FIELDS = _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
    "origin_profile_binding", "candidate_fingerprint",
    "installation_instance_fingerprint", "attempt_id",
    "configuration_digest", "assembly_digest", "strategy_digest",
    "risk_digest", "calendar_digest", "model_digest",
})
_NATURAL_OBSERVATION_REBIND_BINDING_FIELDS = _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
    "origin_profile_binding", "candidate_fingerprint",
    "installation_instance_fingerprint", "configuration_digest",
    "assembly_digest", "strategy_digest", "risk_digest",
    "calendar_digest", "model_digest",
})
_SESSION_PRESET_ACTIVATION_BINDING_FIELDS = frozenset({"preset_activation_binding"})
_SESSION_REBIND_BINDING_FIELDS = {
    "RESEARCH": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "snapshot_ref", "snapshot_content_hash", "snapshot_id",
            "snapshot_revision_id", "snapshot_cutoff", "snapshot_origin",
            "strategy_version", "ledger_version", "result_id",
            "result_fingerprint",
        }),
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "snapshot_ref", "snapshot_content_hash", "snapshot_id",
            "snapshot_revision_id", "snapshot_cutoff", "snapshot_origin",
            "strategy_version", "ledger_version", "result_id",
            "result_fingerprint", "team_run_id", "team_binding_hash",
        }),
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "snapshot_ref", "snapshot_content_hash", "snapshot_id",
            "snapshot_revision_id", "snapshot_cutoff", "snapshot_origin",
            "strategy_version", "ledger_version", "result_id",
            "result_fingerprint",
        }) | _SESSION_PRESET_ACTIVATION_BINDING_FIELDS,
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "snapshot_ref", "snapshot_content_hash", "snapshot_id",
            "snapshot_revision_id", "snapshot_cutoff", "snapshot_origin",
            "strategy_version", "ledger_version", "result_id",
            "result_fingerprint", "team_run_id", "team_binding_hash",
        }) | _SESSION_PRESET_ACTIVATION_BINDING_FIELDS,
    ),
    "ACCEPTANCE_PREPARED": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "result_id", "research_binding_hash", "instrument_id",
            "target_date", "policy_id", "calendar_id", "acceptance_request",
            "expected_version",
        }),
    ),
    "ACCEPTANCE": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "result_id", "research_binding_hash", "instrument_id",
            "prepared_binding_hash", "target_date", "policy_id", "calendar_id",
            "acceptance_request", "expected_version", "command_version",
            "receipt_hash", "ledger_state_hash",
        }),
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "result_id", "research_binding_hash", "instrument_id",
            "prepared_binding_hash", "target_date", "policy_id", "calendar_id",
            "acceptance_request", "expected_version", "command_version",
            "receipt_hash", "ledger_state_hash", "sizing_hash",
        }),
    ),
    "CONTROL": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "action", "control_key", "ledger_version", "new_enabled",
            "receipt_hash", "ledger_state_hash",
        }),
    ),
    "CLOSE_AVAILABLE_PLAN": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "command_key", "plan_hash", "initial_ledger_version",
            "initial_ledger_state_hash",
        }),
    ),
    "CONFIRMATION": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "command_key", "order_id", "event_evidence_hash", "receipt_hash",
            "ledger_version", "ledger_state_hash",
        }),
    ),
    "ROUND_ATTRIBUTION_PREPARED": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "command_key", "order_id", "proof_digest", "expected_version",
            "before_state_hash",
        }),
    ),
    "ROUND_ATTRIBUTION": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "command_key", "order_id", "proof_digest", "expected_version",
            "prepared_binding_hash", "receipt_hash", "ledger_version",
            "ledger_state_hash",
        }),
    ),
    "EXPIRATION": (
        _SESSION_REBIND_COMMON_BINDING_FIELDS | frozenset({
            "command_key", "order_id", "receipt_hash", "ledger_version",
            "ledger_state_hash",
        }),
    ),
    "USER_UAT_TASK_CONFIRMATION": (
        _USER_UAT_REBIND_BINDING_FIELDS | frozenset({"task_id"}),
    ),
    "USER_UAT_FINAL_ACCEPTANCE": (_USER_UAT_REBIND_BINDING_FIELDS,),
    "USER_UAT_TECHNICAL_REVIEW": (_USER_UAT_TECHNICAL_REVIEW_BINDING_FIELDS,),
    "NATURAL_OBSERVATION": (_NATURAL_OBSERVATION_REBIND_BINDING_FIELDS,),
}
_SESSION_REBIND_BODY_FIELDS = {
    "RESEARCH": (frozenset({"result", "result_fingerprint", "binding"}),),
    "ACCEPTANCE_PREPARED": (frozenset({"binding"}),),
    "ACCEPTANCE": (
        frozenset({"receipt", "binding"}),
        frozenset({"receipt", "sizing", "binding"}),
    ),
    "CONTROL": (frozenset({"receipt", "binding"}),),
    "CLOSE_AVAILABLE_PLAN": (frozenset({"plan", "binding"}),),
    "CONFIRMATION": (frozenset({"receipt", "event_evidence", "binding"}),),
    "ROUND_ATTRIBUTION_PREPARED": (frozenset({"proof", "binding"}),),
    "ROUND_ATTRIBUTION": (frozenset({"receipt", "binding"}),),
    "EXPIRATION": (frozenset({"receipt", "binding"}),),
    "USER_UAT_TASK_CONFIRMATION": (frozenset({"report", "binding"}),),
    "USER_UAT_FINAL_ACCEPTANCE": (frozenset({"report", "binding"}),),
    "USER_UAT_TECHNICAL_REVIEW": (frozenset({"report", "binding"}),),
    "NATURAL_OBSERVATION": (frozenset({"report", "binding"}),),
}

# These identify user journey tasks only; they are not Research intents/actions.
_USER_UAT_TASK_IDS = (
    "START", "EXPLAIN_ROUND", "VIEW_ORDERS", "PAUSE_OR_EMERGENCY",
    "RESUME", "REVIEW",
)
_USER_UAT_TASK_OUTCOMES = frozenset({"COMPLETED", "BLOCKED", "NEEDS_GUIDANCE"})
_USER_UAT_FINAL_DECISIONS = frozenset({"ACCEPT", "REJECT", "DEFER"})
_USER_UAT_IDENTITY_FIELDS = frozenset({
    "schema", "account_id", "session_id", "profile_binding",
    "configuration_digest", "assembly_digest", "strategy_digest",
    "risk_digest", "calendar_digest", "model_digest",
})
_USER_UAT_IDENTITY_DIGEST_FIELDS = (
    "configuration_digest", "assembly_digest", "strategy_digest",
    "risk_digest", "calendar_digest", "model_digest",
)
_USER_UAT_TIME_FIELDS = frozenset({"schema", "clock_origin", "lower", "upper"})
_USER_UAT_TASK_REPORT_FIELDS = frozenset({
    "schema", "outcome", "operation_receipt_ref", "operation_receipt_sha256",
    "content_receipt_ref", "content_receipt_sha256", "user_note", "time_evidence",
})
_USER_UAT_FINAL_REPORT_FIELDS = frozenset({
    "schema", "task_attempt_refs", "technical_acceptance_sha256",
    "natural_observation_sha256", "installation_instance_fingerprint",
    "residuals", "decision", "time_evidence",
})
_USER_UAT_TECHNICAL_REVIEW_SCHEMA = "AQN-PAPER-ENGINEERING-REVIEW/1"
_USER_UAT_TECHNICAL_REVIEW_RECORD_SCHEMA = "AQN-PAPER-ENGINEERING-REVIEW-RECORD/1"
_USER_UAT_TECHNICAL_REVIEW_FIELDS = frozenset({
    "schema", "source", "conclusion", "review_id", "engineering_reviewer_id",
    "independent_reviewer_id", "candidate", "identity_context", "items",
    "independent_review",
})
_USER_UAT_TECHNICAL_REVIEW_RECORD_FIELDS = frozenset({
    "schema", "source", "review", "review_sha256", "report_file_sha256",
    "report_relative_path", "time_evidence",
})


def _user_uat_require_digest(value: object, code: str) -> str:
    if (
        type(value) is not str or len(value) != 64
        or any(char not in "0123456789abcdef" for char in value)
    ):
        raise PaperSessionError(code)
    return value


def _user_uat_validate_evidence_ref(value: object, code: str) -> dict[str, str]:
    if (type(value) is not dict or set(value) != {"path", "sha256"}
            or type(value.get("path")) is not str
            or not 1 <= len(value["path"]) <= 240
            or "\\" in value["path"] or ":" in value["path"]
            or value["path"].startswith("/")
            or any(part in {"", ".", ".."} for part in value["path"].split("/"))):
        raise PaperSessionError(code)
    return {
        "path": value["path"],
        "sha256": _user_uat_require_digest(value.get("sha256"), code),
    }


def _user_uat_require_attempt_id(value: object) -> str:
    try:
        if type(value) is not str or str(UUID(value)) != value:
            raise ValueError("attempt id is not a canonical UUID")
    except (ValueError, TypeError, AttributeError) as exc:
        raise PaperSessionError("PAPER_SESSION_USER_UAT_ATTEMPT_INVALID") from exc
    return value


def _user_uat_require_receipt_ref(value: object, code: str) -> str:
    if (
        type(value) is not str or not 1 <= len(value) <= 160
        or any(char not in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789._:-" for char in value)
    ):
        raise PaperSessionError(code)
    return value


def _user_uat_time_evidence(value: object) -> dict[str, str]:
    if type(value) is not dict or set(value) != _USER_UAT_TIME_FIELDS:
        raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID")
    if (
        value.get("schema") != "AQN-PAPER-USER-UAT-TIME/1"
        or type(value.get("clock_origin")) is not str
        or not 1 <= len(value["clock_origin"]) <= 128
        or not value["clock_origin"].isprintable()
    ):
        raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID")
    parsed = []
    for name in ("lower", "upper"):
        raw = value.get(name)
        if type(raw) is not str or not 1 <= len(raw) <= 64:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID")
        try:
            stamp = datetime.fromisoformat(raw.replace("Z", "+00:00"))
        except ValueError as exc:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID") from exc
        if stamp.tzinfo is None or stamp.utcoffset() is None:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID")
        parsed.append(stamp)
    if parsed[0] > parsed[1]:
        raise PaperSessionError("PAPER_SESSION_USER_UAT_TIME_INVALID")
    return {
        "schema": "AQN-PAPER-USER-UAT-TIME/1",
        "clock_origin": value["clock_origin"],
        "lower": value["lower"],
        "upper": value["upper"],
    }


def _user_uat_identity_context(
    value: object, *, meta: dict[str, Any], profile_binding: str,
) -> dict[str, str]:
    if type(value) is not dict or set(value) != _USER_UAT_IDENTITY_FIELDS:
        raise PaperSessionError("PAPER_SESSION_USER_UAT_IDENTITY_INVALID")
    if value.get("schema") != "AQN-PAPER-USER-UAT-IDENTITY/1":
        raise PaperSessionError("PAPER_SESSION_USER_UAT_IDENTITY_INVALID")
    for name in ("account_id", "session_id"):
        item = value.get(name)
        if (
            type(item) is not str or not 1 <= len(item) <= 128
            or not item.isprintable()
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_IDENTITY_INVALID")
    for name in ("profile_binding", *_USER_UAT_IDENTITY_DIGEST_FIELDS):
        _user_uat_require_digest(
            value.get(name), "PAPER_SESSION_USER_UAT_IDENTITY_INVALID",
        )
    if (
        value["account_id"] != meta.get("account_id")
        or value["session_id"] != meta.get("session_id")
        or value["profile_binding"] != profile_binding
        or value["configuration_digest"] != meta.get("configuration_digest")
    ):
        raise PaperSessionError("PAPER_SESSION_USER_UAT_IDENTITY_MISMATCH")
    return {name: value[name] for name in _USER_UAT_IDENTITY_FIELDS - {"schema"}}


@dataclass(frozen=True, slots=True)
class PaperSessionCompletedTeamReference:
    """Exact decoded Runtime research reference for Team cold validation.

    This is intentionally carried only inside a sealed Session inspection. It
    is not serialized into inspection facts or accepted as caller evidence.
    """

    result_id: str
    task: Any
    team_run_id: str
    team_binding_hash: str
    snapshot_hash: str
    intents: tuple[Any, ...]
    runtime_identity: tuple[tuple[str, str], ...]
    expected_created_at: str | None
    preset_activation_binding: dict[str, Any] | None
    _seal: object = field(repr=False, compare=False)


@dataclass(frozen=True, slots=True)
class PaperSessionColdCopyInspection:
    """Owner-minted, redacted facts from one immutable staged Session copy."""

    result: str
    detail_code: str | None
    account_id_digest: str
    profile_binding: str
    configuration_digest: str
    session_id_digest: str
    ledger_binding_hash: str
    handle_count: int
    event_head: tuple[int, str]
    team_result_bindings: tuple[tuple[str, str, str], ...]
    completed_team_tasks: tuple[PaperSessionCompletedTeamReference, ...]
    copy_sha256: str
    copy_size_bytes: int
    _seal: object = field(repr=False, compare=False)

    @property
    def facts(self) -> dict[str, Any]:
        return {
            "account_id_digest": self.account_id_digest,
            "profile_binding": self.profile_binding,
            "configuration_digest": self.configuration_digest,
            "session_id_digest": self.session_id_digest,
            "ledger_binding_hash": self.ledger_binding_hash,
            "handle_count": self.handle_count,
            "event_head": self.event_head,
            "team_result_bindings": self.team_result_bindings,
            "completed_team_task_count": len(self.completed_team_tasks),
            "copy_sha256": self.copy_sha256,
            "copy_size_bytes": self.copy_size_bytes,
        }


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _close_plan_cursor_encode(value: dict, token: str) -> str:
    body = base64.urlsafe_b64encode(_canonical(value).encode("utf-8")).decode("ascii").rstrip("=")
    signature = hmac.new(token.encode("utf-8"), body.encode("ascii"), hashlib.sha256).hexdigest()
    return body + "." + signature


def _close_plan_cursor_decode(value: object, token: str) -> dict:
    try:
        if type(value) is not str or not value or len(value) > 4096:
            raise ValueError("invalid cursor size")
        body, signature = value.split(".")
        expected = hmac.new(token.encode("utf-8"), body.encode("ascii"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(signature, expected):
            raise ValueError("invalid cursor signature")
        encoded = base64.b64decode(body + "=" * (-len(body) % 4), altchars=b"-_", validate=True)
        result = json.loads(encoded)
        if type(result) is not dict or _canonical(result).encode("utf-8") != encoded:
            raise ValueError("invalid cursor payload")
        return result
    except (ValueError, TypeError, UnicodeError) as exc:
        raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID") from exc


def _archived_close_plan_file_identity(profile_lease: ProfileLease, archive_path: Path) -> tuple[Path, tuple[int, ...]]:
    from aq_next.paper_account_assembly import reassembly_session_archive_kind

    if type(profile_lease) is not ProfileLease or not isinstance(archive_path, Path):
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_PATH_INVALID")
    profile_lease.assert_owner()
    root = profile_lease.profile_root.absolute()
    archive_path = archive_path.absolute()
    if (
        os.path.normcase(os.path.normpath(str(archive_path.parent)))
        != os.path.normcase(os.path.normpath(str(root)))
        or reassembly_session_archive_kind(archive_path.name) != "SESSION"
    ):
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_PATH_INVALID")
    # Inspect the lexical path before resolving it: resolving a symlink first
    # would discard exactly the unsafe path shape this reader must reject.
    # Archives are ephemeral read candidates, not financial stores. Do not
    # register each candidate in the Lease's persistent leaf-binding cache.
    assert_owned_directory(archive_path.parent)
    value = assert_regular_owned_file(archive_path)
    path = archive_path.resolve(strict=True)
    if os.path.normcase(str(path.parent)) != os.path.normcase(str(root.resolve(strict=True))):
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_PATH_INVALID")
    for suffix in ("-wal", "-shm", "-journal"):
        if os.path.lexists(str(archive_path) + suffix):
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_SIDECAR_UNRESOLVED")
    return path, (value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns, value.st_ctime_ns)


def _archived_close_plan_directory_identity(archive_path: Path, expected=None) -> tuple[int, ...]:
    from aq_next.paper_account_assembly import reassembly_session_archive_kind

    if not isinstance(archive_path, Path):
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_PATH_INVALID")
    if expected is not None and (
        type(expected) not in (tuple, list) or len(expected) != 4
        or any(type(value) is not int for value in expected)
    ):
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_DIRECTORY_IDENTITY_INVALID")
    value = assert_owned_directory(archive_path.parent)
    identity = (value.st_dev, value.st_ino, value.st_mtime_ns, value.st_ctime_ns)
    if expected is not None:
        if tuple(expected) != identity:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_DIRECTORY_CHANGED")
        return identity
    # A renamed WAL cannot be paired by suffix: original reassembly allocates
    # collision names independently. The caller's bounded catalog may prove
    # absence across a larger directory; a direct reader never guesses it.
    with os.scandir(archive_path.parent) as entries:
        for _ in range(256):
            entry = next(entries, None)
            if entry is None:
                after = assert_owned_directory(archive_path.parent)
                if (after.st_dev, after.st_ino, after.st_mtime_ns, after.st_ctime_ns) != identity:
                    raise PaperSessionError("PAPER_SESSION_ARCHIVE_DIRECTORY_CHANGED")
                return identity
            if reassembly_session_archive_kind(entry.name) == "SESSION_SIDECAR":
                raise PaperSessionError("PAPER_SESSION_ARCHIVE_SIDECAR_UNRESOLVED")
    raise PaperSessionError("PAPER_SESSION_ARCHIVE_DIRECTORY_SCAN_REQUIRED")


def _archived_close_plan_metadata(db, *, account_id: str) -> dict:
    tables = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' LIMIT 4"
    )}
    if tables != {"metadata", "handles", "handle_events"}:
        raise PaperSessionError("PAPER_SESSION_SCHEMA_INVALID")
    rows = db.execute("SELECT id,body FROM metadata LIMIT 2").fetchall()
    if len(rows) != 1 or rows[0][0] != 1:
        raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
    try:
        meta = json.loads(rows[0][1])
        fields = {
            "schema", "session_id", "profile_binding", "account_id", "mode",
            "strategy_version", "ledger_binding_hash", "jobs_file", "jobs_binding_token",
            "configuration_digest", "initial_ledger_version", "initial_ledger_state_hash",
            "broker_capability", "live_capability", "binding_hash",
        }
        if type(meta) is not dict or set(meta) not in (fields, fields | {"owner_path_rebindings"}):
            raise ValueError("invalid metadata fields")
        if "owner_path_rebindings" in meta:
            _session_validate_owner_rebinding_history(meta)
        if meta["binding_hash"] != _digest({key: value for key, value in meta.items() if key != "binding_hash"}):
            raise ValueError("invalid metadata digest")
        if any(type(meta[name]) is not str or not meta[name] for name in (
            "session_id", "account_id", "jobs_file", "jobs_binding_token", "profile_binding",
        )):
            raise ValueError("invalid metadata identity")
        if (meta["schema"] != PaperSessionStore.SCHEMA or meta["mode"] != "PAPER"
                or meta["broker_capability"] is not False or meta["live_capability"] is not False):
            raise ValueError("invalid archive metadata")
    except (ValueError, TypeError, KeyError) as exc:
        raise PaperSessionError("PAPER_SESSION_METADATA_INVALID") from exc
    if meta["account_id"] != account_id:
        raise PaperSessionError("PAPER_SESSION_ARCHIVE_ACCOUNT_MISMATCH")
    return meta


@contextmanager
def _archived_close_plan_connection(path: Path):
    """Bound both returned SQLite rows and work on untrusted archive schemas."""
    uri = path.as_uri() + "?mode=ro&immutable=1"
    with closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as db:
        if not callable(getattr(db, "setlimit", None)):
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_READ_BUDGET_UNAVAILABLE")
        db.setlimit(sqlite3.SQLITE_LIMIT_LENGTH, _ARCHIVE_CLOSE_PLAN_SQLITE_LENGTH_LIMIT)
        steps, exhausted = 0, False

        def progress():
            nonlocal steps, exhausted
            steps += 1000
            exhausted = steps >= _ARCHIVE_CLOSE_PLAN_SQLITE_VM_STEP_LIMIT
            return 1 if exhausted else 0

        db.set_progress_handler(progress, 1000)
        try:
            db.execute("PRAGMA query_only=ON")
            yield db
        except sqlite3.Error as exc:
            if exhausted or getattr(exc, "sqlite_errorcode", None) in (sqlite3.SQLITE_TOOBIG, sqlite3.SQLITE_INTERRUPT):
                raise PaperSessionError("PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED") from exc
            raise


def _staged_sqlite_identity(path: Path) -> tuple[int, int, int, int, int, str]:
    """Identity-check a consolidated, immutable backup copy only."""
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    after = path.stat()
    before_identity = (
        before.st_dev, before.st_ino, before.st_size,
        before.st_mtime_ns, before.st_ctime_ns,
    )
    after_identity = (
        after.st_dev, after.st_ino, after.st_size,
        after.st_mtime_ns, after.st_ctime_ns,
    )
    if before_identity != after_identity:
        raise RuntimeError("SQLITE_COLD_COPY_CHANGED")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    return (*after_identity, digest.hexdigest())


def _profile_binding(profile: Path) -> str:
    return hashlib.sha256(os.path.normcase(str(profile.resolve())).encode("utf-8")).hexdigest()


def _ledger_binding(state: dict) -> str:
    return _digest({
        "account_id": state["account_id"],
        "initial_cash": state["initial_cash"],
        "origin": state["origin"],
        "policy_bindings": state["policy_bindings"],
        "calendar_bindings": state["calendar_bindings"],
    })


def _session_owner_rebinding_payload(value: object) -> dict[str, Any]:
    from aq_next.persistence.profile_backup import OwnerPathRebinding

    if type(value) is not OwnerPathRebinding or value.owner_id != "PaperSessionStore":
        raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBINDING_INVALID")
    return asdict(value)


def _session_owner_rebinding_seal(fields: dict[str, object]) -> str:
    return _digest({
        "schema": _PROFILE_BACKUP_V8_SESSION_REBIND_SCHEMA,
        "owner_id": "PaperSessionStore",
        **fields,
    })


def _session_make_owner_rebinding(
    *, source_binding: str, target_binding: str, source_proof_sha256: str,
    target_lease_generation: int,
):
    from aq_next.persistence.profile_backup import OwnerPathRebinding

    fields: dict[str, object] = {
        "field_path": _PROFILE_BACKUP_V8_SESSION_REBIND_FIELD,
        "relative_path": PaperSessionStore.FILE_NAME,
        "source_binding_sha256": source_binding,
        "target_binding_sha256": target_binding,
        "owner_operation_id": _PROFILE_BACKUP_V8_SESSION_REBIND_OPERATION,
        "owner_operation_schema_id": _PROFILE_BACKUP_V8_SESSION_REBIND_SCHEMA,
        "source_proof_sha256": source_proof_sha256,
        "target_lease_generation": target_lease_generation,
    }
    return OwnerPathRebinding(
        schema_id=_PROFILE_BACKUP_V8_SESSION_REBIND_SCHEMA,
        owner_id="PaperSessionStore",
        field_path=str(fields["field_path"]),
        relative_path=str(fields["relative_path"]),
        source_binding_sha256=source_binding,
        target_binding_sha256=target_binding,
        owner_operation_id=_PROFILE_BACKUP_V8_SESSION_REBIND_OPERATION,
        owner_operation_schema_id=_PROFILE_BACKUP_V8_SESSION_REBIND_SCHEMA,
        source_proof_sha256=source_proof_sha256,
        target_lease_generation=target_lease_generation,
        owner_seal=_session_owner_rebinding_seal(fields),
    )


def _session_assert_owner_rebinding_current(
    value: object, *, source_binding: str, target_binding: str,
    source_proof_sha256: str,
) -> None:
    from aq_next.persistence.profile_backup import OwnerPathRebinding

    if type(value) is not OwnerPathRebinding:
        raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBINDING_INVALID")
    expected = _session_make_owner_rebinding(
        source_binding=source_binding,
        target_binding=target_binding,
        source_proof_sha256=source_proof_sha256,
        target_lease_generation=value.target_lease_generation,
    )
    if value != expected:
        raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBINDING_INVALID")


def _session_validate_owner_rebinding_history(meta: dict[str, Any]) -> tuple[object, ...]:
    if "owner_path_rebindings" not in meta:
        return ()
    from aq_next.persistence.profile_backup import OwnerPathRebinding

    history = meta.get("owner_path_rebindings")
    if type(history) is not list or not 1 <= len(history) <= 256:
        raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
    parsed = []
    previous_target = None
    for item in history:
        if type(item) is not dict or set(item) != _SESSION_OWNER_REBINDING_FIELDS:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
        try:
            record = OwnerPathRebinding(**item)
            _session_assert_owner_rebinding_current(
                record,
                source_binding=record.source_binding_sha256,
                target_binding=record.target_binding_sha256,
                source_proof_sha256=record.source_proof_sha256,
            )
        except Exception as exc:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID") from exc
        if previous_target is not None and record.source_binding_sha256 != previous_target:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
        parsed.append(record)
        previous_target = record.target_binding_sha256
    if previous_target != meta.get("profile_binding"):
        raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
    return tuple(parsed)


def _session_expected_binding_fields(kind: str, binding: object) -> bool:
    choices = _SESSION_REBIND_BINDING_FIELDS.get(kind)
    return type(binding) is dict and choices is not None and frozenset(binding) in {
        frozenset(value) for value in choices
    }


def _session_reference_for_rebinding(row: tuple) -> dict[str, object]:
    key, _kind, body, binding_hash, sequence = row
    return {
        "owner": "Session",
        "key": key,
        "seq": sequence,
        "binding_hash": binding_hash,
        "body_digest": _digest(body),
    }


def _session_rewrite_round_source_proof(
    value: object,
    *,
    source_binding: str,
    target_binding: str,
    source_rows: dict[str, tuple],
    target_rows: dict[str, tuple],
) -> dict[str, Any]:
    from aq_next.execution.round_attribution import validate_round_proof

    try:
        proof = validate_round_proof(value)
    except Exception as exc:
        raise PaperSessionError("PAPER_SESSION_REBIND_ROUND_PROOF_INVALID") from exc
    if proof.get("profile_binding") != source_binding:
        raise PaperSessionError("PAPER_SESSION_REBIND_ROUND_PROOF_BINDING_INVALID")

    references = ["research", "prepared", "accepted"]
    if proof.get("confirmation") is not None:
        references.append("confirmation.session")
    for name in references:
        if name == "confirmation.session":
            old_reference = proof["confirmation"]["session"]
        else:
            old_reference = proof[name]
        key = old_reference.get("key") if type(old_reference) is dict else None
        source_row = source_rows.get(key)
        target_row = target_rows.get(key)
        if (
            source_row is None or target_row is None
            or old_reference != _session_reference_for_rebinding(source_row)
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_ROUND_REFERENCE_INVALID")
        new_reference = _session_reference_for_rebinding(target_row)
        if name == "confirmation.session":
            proof["confirmation"]["session"] = new_reference
        else:
            proof[name] = new_reference

    proof["profile_binding"] = target_binding
    unsigned = {key: item for key, item in proof.items() if key != "proof_digest"}
    proof["proof_digest"] = _digest(unsigned)
    try:
        return validate_round_proof(proof)
    except Exception as exc:
        raise PaperSessionError("PAPER_SESSION_REBIND_ROUND_PROOF_INVALID") from exc


class PaperSessionStore:
    SCHEMA = "AQN-PAPER-SESSION/4"
    FILE_NAME = "paper-session.sqlite3"

    def __init__(self, profile_dir: Path, *, profile_lease: ProfileLease,
                 configuration_digest: str):
        if not isinstance(profile_dir, Path) or type(profile_lease) is not ProfileLease:
            raise PaperSessionError("PAPER_SESSION_PROFILE_INVALID")
        profile_lease.assert_owner()
        profile = profile_dir.resolve()
        if profile_lease.profile_root.resolve() != profile:
            raise ProfileLeaseError("PROFILE_LEASE_MISMATCH", "Paper session profile does not match the lease")
        self.profile_dir = profile
        self.path = profile / self.FILE_NAME
        self._profile_lease = profile_lease
        if (
            type(configuration_digest) is not str
            or len(configuration_digest) != 64
            or any(char not in "0123456789abcdef" for char in configuration_digest)
        ):
            raise PaperSessionError("PAPER_SESSION_CONFIGURATION_DIGEST_INVALID")
        self._configuration_digest = configuration_digest
        self._record_lock = RLock()
        self._pending_anchor_repairs: dict[
            str, tuple[tuple[int, str], tuple[int, str], tuple[int, str]]
        ] = {}
        self._provisional_ledger_anchor: tuple[int, str] | None = None

    def _connect(self, *, write: bool = False):
        self._profile_lease.assert_owner()
        path = self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.profile_dir)
        assert_sqlite_owned_paths(path, allow_missing=write)
        if not write and not path.is_file():
            raise PaperSessionError("PAPER_SESSION_MISSING")
        if write:
            db = sqlite3.connect(path, timeout=5, isolation_level=None)
        else:
            uri = path.resolve(strict=True).as_uri() + "?mode=ro"
            db = sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)
        try:
            assert_sqlite_owned_paths(path, allow_missing=write)
            if write:
                db.execute("PRAGMA synchronous=FULL")
            else:
                db.execute("PRAGMA query_only=ON")
            return db
        except BaseException:
            db.close()
            raise

    @classmethod
    def create(
        cls,
        profile_dir: Path,
        *,
        profile_lease: ProfileLease,
        ledger_state: dict,
        strategy_version: str,
        configuration_digest: str,
        jobs_path: Path,
        rebind: bool = False,
        archive_path: Path | None = None,
    ) -> "PaperSessionStore":
        # Fence the complete session and jobs-sentinel publication. Nested
        # helpers use this same Lease again around their own database and
        # anchor commits; they never open a second Lease.
        with profile_lease.commit_operation(), profile_lease.sqlite_connection_scope():
            return cls._create_under_lease(
                profile_dir,
                profile_lease=profile_lease,
                ledger_state=ledger_state,
                strategy_version=strategy_version,
                configuration_digest=configuration_digest,
                jobs_path=jobs_path,
                rebind=rebind,
                archive_path=archive_path,
            )

    @classmethod
    def _create_under_lease(
        cls,
        profile_dir: Path,
        *,
        profile_lease: ProfileLease,
        ledger_state: dict,
        strategy_version: str,
        configuration_digest: str,
        jobs_path: Path,
        rebind: bool = False,
        archive_path: Path | None = None,
    ) -> "PaperSessionStore":
        store = cls(
            profile_dir, profile_lease=profile_lease,
            configuration_digest=configuration_digest,
        )
        assert_owned_directory(store.profile_dir)
        store.path = profile_lease.assert_store_path(store.path)
        jobs_path = profile_lease.assert_store_path(jobs_path)
        assert_sqlite_owned_paths(store.path, allow_missing=True)
        target_exists = store.path.exists()
        if target_exists and archive_path is None:
            raise PaperSessionError("PAPER_SESSION_ALREADY_EXISTS")
        if archive_path is not None and not target_exists:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_TARGET_MISSING")
        try:
            jobs_file = str(jobs_path.resolve().relative_to(store.profile_dir))
        except ValueError as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_PATH_INVALID") from exc
        meta = {
            "schema": cls.SCHEMA,
            "session_id": "paper-" + uuid4().hex,
            "profile_binding": _profile_binding(store.profile_dir),
            "account_id": ledger_state["account_id"],
            "mode": "PAPER",
            "strategy_version": strategy_version,
            "configuration_digest": configuration_digest,
            "ledger_binding_hash": _ledger_binding(ledger_state),
            "initial_ledger_version": ledger_state["version"],
            "initial_ledger_state_hash": _digest(anchor_state(ledger_state)),
            "jobs_file": jobs_file,
            "jobs_binding_token": uuid4().hex,
            "broker_capability": False,
            "live_capability": False,
        }
        meta["binding_hash"] = _digest(meta)
        create_path = store.path
        staged_path: Path | None = None
        if archive_path is not None:
            descriptor, staged_name = tempfile.mkstemp(
                prefix=f".{cls.FILE_NAME}.reassembly-",
                suffix=".stage",
                dir=store.profile_dir,
            )
            os.close(descriptor)
            staged_path = Path(staged_name)
            create_path = staged_path
        try:
            with closing(sqlite3.connect(create_path, timeout=5, isolation_level=None)) as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                db.executescript("""
                    CREATE TABLE metadata(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL);
                    CREATE TABLE handles(key TEXT PRIMARY KEY, kind TEXT NOT NULL, body TEXT NOT NULL, binding_hash TEXT NOT NULL);
                    CREATE TABLE handle_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, kind TEXT NOT NULL,
                                               body TEXT NOT NULL, binding_hash TEXT NOT NULL,
                                               previous TEXT NOT NULL, digest TEXT NOT NULL);
                """)
                db.execute("INSERT INTO metadata VALUES(1,?)", (_canonical(meta),))
                db.commit()
            if archive_path is not None:
                with profile_lease.store_path_scope(
                    store.path, allow_leaf_replacement=True
                ):
                    profile_lease.replace_store_leaf(
                        store.path, staged_path, archive_path=archive_path
                    )
            assert_sqlite_owned_paths(store.path, allow_missing=False)
            store._install_jobs_binding(
                jobs_path, meta["jobs_binding_token"], replace_existing=rebind
            )
            store._read_verified()
            return store
        except BaseException:
            # Leave any partial file in place. A future create must fail closed
            # instead of treating interrupted initialization as a new profile.
            raise

    @classmethod
    def preflight(
        cls, profile_dir: Path, *, profile_lease: ProfileLease,
        configuration_digest: str,
    ) -> None:
        """Validate an existing session through a strictly read-only handle."""
        store = cls(
            profile_dir, profile_lease=profile_lease,
            configuration_digest=configuration_digest,
        )
        if not store.path.is_file():
            raise PaperSessionError("PAPER_SESSION_MISSING")
        try:
            uri = store.path.resolve(strict=True).as_uri() + "?mode=ro"
            with profile_lease.operation(), profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                meta, _rows, _head, _previous_head = cls._verify_db(db)
                db.commit()
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_UNAVAILABLE") from exc
        if meta["configuration_digest"] != configuration_digest:
            raise PaperSessionError("PAPER_SESSION_BINDING_MISMATCH")

    @classmethod
    def open(cls, profile_dir: Path, *, profile_lease: ProfileLease,
             configuration_digest: str) -> "PaperSessionStore":
        store = cls(
            profile_dir, profile_lease=profile_lease,
            configuration_digest=configuration_digest,
        )
        if not store.path.is_file():
            raise PaperSessionError("PAPER_SESSION_MISSING")
        meta, _rows, _head, _previous_head = store._read_verified()
        if meta["schema"] != cls.SCHEMA:
            raise PaperSessionError("PAPER_SESSION_SCHEMA_INVALID")
        if meta["configuration_digest"] != configuration_digest:
            raise PaperSessionError("PAPER_SESSION_BINDING_MISMATCH")
        return store

    @staticmethod
    def _verify_db(db):
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise PaperSessionError("PAPER_SESSION_INTEGRITY_FAILURE")
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )}
        if tables != {"metadata", "handles", "handle_events"}:
            raise PaperSessionError("PAPER_SESSION_SCHEMA_INVALID")
        row = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
        if row is None or db.execute("SELECT COUNT(*) FROM metadata").fetchone()[0] != 1:
            raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
        meta = json.loads(row[0])
        if type(meta) is not dict or meta.get("schema") != PaperSessionStore.SCHEMA:
            raise PaperSessionError("PAPER_SESSION_SCHEMA_INVALID")
        binding_hash = meta.pop("binding_hash", None) if type(meta) is dict else None
        base_metadata_fields = {
            "schema", "session_id", "profile_binding", "account_id", "mode",
            "strategy_version", "ledger_binding_hash", "jobs_file", "jobs_binding_token",
            "configuration_digest",
            "initial_ledger_version", "initial_ledger_state_hash",
            "broker_capability", "live_capability",
        }
        metadata_fields = set(meta)
        if metadata_fields not in (
            base_metadata_fields,
            base_metadata_fields | {"owner_path_rebindings"},
        ):
            raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
        if "owner_path_rebindings" in meta:
            _session_validate_owner_rebinding_history(meta)
        if binding_hash != _digest(meta):
            raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
        meta["binding_hash"] = binding_hash
        handles, previous = {}, "GENESIS"
        previous_head = (0, "GENESIS")
        for seq, key, kind, body, handle_hash, prior, event_hash in db.execute(
            "SELECT seq,key,kind,body,binding_hash,previous,digest FROM handle_events ORDER BY seq"
        ):
            event = [seq, key, kind, body, handle_hash, prior]
            if seq != len(handles) + 1 or key in handles or prior != previous or _digest(event) != event_hash:
                raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
            previous_head = (seq - 1, prior)
            handles[key] = (kind, body, handle_hash, seq)
            previous = event_hash
        actual = {
            key: (kind, body, handle_hash)
            for key, kind, body, handle_hash in db.execute("SELECT key,kind,body,binding_hash FROM handles")
        }
        if actual != {key: value[:3] for key, value in handles.items()}:
            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
        decoded = [(key, kind, json.loads(body), handle_hash, seq)
                   for key, (kind, body, handle_hash, seq) in handles.items()]
        return meta, decoded, (len(handles), previous), previous_head

    @classmethod
    def _profile_backup_v8_rebind_connection(
        cls,
        db: sqlite3.Connection,
        *,
        source_binding: str,
        target_binding: str,
        owner_rebinding: object,
        source_proof_sha256: str,
    ) -> tuple[tuple[int, str], tuple[int, str]]:
        """Rebind only the exact Session closure derived from profile_binding.

        Handle bodies remain business records. This routine changes the closed
        Session binding field, the typed Session-to-Session references that
        contain derived hashes, and the hashes in Session's own event chain.
        """
        if cls is not PaperSessionStore:
            raise PaperSessionError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if (
            type(source_binding) is not str or len(source_binding) != 64
            or any(char not in "0123456789abcdef" for char in source_binding)
            or type(target_binding) is not str or len(target_binding) != 64
            or any(char not in "0123456789abcdef" for char in target_binding)
            or source_binding == target_binding
        ):
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_BINDING_INVALID")

        meta, decoded_rows, old_head, _old_previous_head = cls._verify_db(db)
        if meta.get("profile_binding") != source_binding:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_SOURCE_MISMATCH")
        raw_metadata = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
        if raw_metadata is None or raw_metadata[0] != _canonical(meta):
            raise PaperSessionError("PROFILE_BACKUP_SESSION_METADATA_NOT_CANONICAL")

        original_events = list(db.execute(
            "SELECT seq,key,kind,body,binding_hash,previous,digest "
            "FROM handle_events ORDER BY seq"
        ))
        source_rows = {row[0]: row for row in decoded_rows}
        if len(source_rows) != len(decoded_rows) or len(original_events) != len(decoded_rows):
            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
        if tuple(event[0] for event in original_events) != tuple(
            row[4] for row in sorted(decoded_rows, key=lambda item: item[4])
        ):
            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")

        target_rows: dict[str, tuple] = {}
        target_events: list[tuple] = []
        previous = "GENESIS"
        for event in original_events:
            sequence, key, kind, encoded_body, old_binding_hash, _prior, _digest_value = event
            allowed_body_shapes = _SESSION_REBIND_BODY_FIELDS.get(kind)
            binding_choices = _SESSION_REBIND_BINDING_FIELDS.get(kind)
            if allowed_body_shapes is None or binding_choices is None:
                raise PaperSessionError("PAPER_SESSION_REBIND_HANDLE_KIND_UNSUPPORTED")
            try:
                body = json.loads(encoded_body)
            except (TypeError, ValueError) as exc:
                raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE") from exc
            if (
                type(body) is not dict or frozenset(body) not in allowed_body_shapes
                or _canonical(body) != encoded_body
            ):
                raise PaperSessionError("PAPER_SESSION_REBIND_HANDLE_BODY_INVALID")
            binding = body.get("binding")
            if (
                not _session_expected_binding_fields(kind, binding)
                or binding.get("profile_binding") != source_binding
                or binding.get("session_id") != meta["session_id"]
                or binding.get("account_id") != meta["account_id"]
                or binding.get("mode") != "PAPER"
                or type(binding.get("jobs_anchor_count")) is not int
                or binding["jobs_anchor_count"] < 0
                or type(binding.get("jobs_anchor_digest")) is not str
                or len(binding["jobs_anchor_digest"]) != 64
                or any(char not in "0123456789abcdef" for char in binding["jobs_anchor_digest"])
            ):
                raise PaperSessionError("PAPER_SESSION_REBIND_HANDLE_BINDING_INVALID")

            # These references are Session-owned digests, not payload fields.
            if kind == "ACCEPTANCE_PREPARED":
                research_key = "research:" + str(binding["result_id"])
                source_research = source_rows.get(research_key)
                target_research = target_rows.get(research_key)
                if (
                    source_research is None or target_research is None
                    or binding["research_binding_hash"] != source_research[3]
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_RESEARCH_REFERENCE_INVALID")
                binding["research_binding_hash"] = target_research[3]
            elif kind == "ACCEPTANCE":
                research_key = "research:" + str(binding["result_id"])
                prepared_key = (
                    "acceptance-prepared:" + str(binding["result_id"])
                    + ":" + str(binding["instrument_id"])
                )
                source_research = source_rows.get(research_key)
                source_prepared = source_rows.get(prepared_key)
                target_research = target_rows.get(research_key)
                target_prepared = target_rows.get(prepared_key)
                if (
                    source_research is None or source_prepared is None
                    or target_research is None or target_prepared is None
                    or binding["research_binding_hash"] != source_research[3]
                    or binding["prepared_binding_hash"] != source_prepared[3]
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_ACCEPTANCE_REFERENCE_INVALID")
                binding["research_binding_hash"] = target_research[3]
                binding["prepared_binding_hash"] = target_prepared[3]
            elif kind == "ROUND_ATTRIBUTION_PREPARED":
                body["proof"] = _session_rewrite_round_source_proof(
                    body["proof"],
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_rows=source_rows,
                    target_rows=target_rows,
                )
                binding["proof_digest"] = body["proof"]["proof_digest"]
            elif kind == "ROUND_ATTRIBUTION":
                prepared_key = "round-attribution-prepared:" + str(binding["command_key"])
                source_prepared = source_rows.get(prepared_key)
                target_prepared = target_rows.get(prepared_key)
                if (
                    source_prepared is None or target_prepared is None
                    or binding["prepared_binding_hash"] != source_prepared[3]
                    or body.get("receipt") is None
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_ATTRIBUTION_REFERENCE_INVALID")
                binding["prepared_binding_hash"] = target_prepared[3]
                binding["proof_digest"] = target_prepared[2]["proof"]["proof_digest"]
            elif kind == "NATURAL_OBSERVATION":
                cls._natural_observation_validate_binding(binding, meta)
                try:
                    from aq_next.paper_natural_observation import validate_observation_event

                    report = validate_observation_event(body.get("report"))
                except Exception as exc:
                    raise PaperSessionError(
                        "PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID"
                    ) from exc
                if key != "natural-observation:" + report["event_id"]:
                    raise PaperSessionError(
                        "PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID"
                    )
            elif kind == "USER_UAT_TASK_CONFIRMATION":
                task_id = binding.get("task_id")
                cls._user_uat_validate_binding(kind, binding, meta)
                if (
                    task_id not in _USER_UAT_TASK_IDS
                    or key != "user-uat-task:" + task_id + ":" + binding["attempt_id"]
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_RECORD_INVALID")
                cls._user_uat_validate_task_report(body.get("report"), task_id)
            elif kind == "USER_UAT_TECHNICAL_REVIEW":
                cls._user_uat_validate_binding(kind, binding, meta)
                cls._user_uat_require_digest(
                    binding.get("installation_instance_fingerprint"),
                    "PAPER_SESSION_REBIND_USER_UAT_RECORD_INVALID",
                )
                if key != "user-uat-technical-review:" + binding["attempt_id"]:
                    raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_RECORD_INVALID")
                cls._user_uat_validate_technical_review_record(body.get("report"))
            elif kind == "USER_UAT_FINAL_ACCEPTANCE":
                cls._user_uat_validate_binding(kind, binding, meta)
                if key != "user-uat-final:" + binding["attempt_id"]:
                    raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_RECORD_INVALID")
                final_report = body.get("report")
                refs = cls._user_uat_validate_final_report(final_report)["task_attempt_refs"]
                for ref in refs:
                    task_key = "user-uat-task:" + ref["task_id"] + ":" + ref["attempt_id"]
                    source_task = source_rows.get(task_key)
                    if (
                        source_task is None
                        or source_task[1] != "USER_UAT_TASK_CONFIRMATION"
                        or type(source_task[2]) is not dict
                    ):
                        raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_REFERENCE_INVALID")
                    task_binding = source_task[2].get("binding")
                    if task_binding is None:
                        raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_REFERENCE_INVALID")
                    cls._user_uat_validate_binding(
                        "USER_UAT_TASK_CONFIRMATION", task_binding, meta,
                    )
                    cls._user_uat_validate_task_report(
                        source_task[2].get("report"), ref["task_id"],
                    )
                    if (
                        source_task[4] >= sequence
                        or _digest(source_task[2]["report"]) != ref["report_sha256"]
                        or task_binding.get("candidate_fingerprint") != binding.get("candidate_fingerprint")
                        or task_binding.get("origin_profile_binding") != binding.get("origin_profile_binding")
                        or any(
                            task_binding.get(name) != binding.get(name)
                            for name in (
                                "session_id", "account_id", "profile_binding",
                                *_USER_UAT_IDENTITY_DIGEST_FIELDS,
                            )
                        )
                    ):
                        raise PaperSessionError("PAPER_SESSION_REBIND_USER_UAT_REFERENCE_INVALID")

            binding["profile_binding"] = target_binding
            new_binding_hash = _digest(binding)
            encoded_target_body = _canonical(body)
            event_digest = _digest([
                sequence, key, kind, encoded_target_body, new_binding_hash, previous,
            ])
            target_row = (key, kind, body, new_binding_hash, sequence)
            target_rows[key] = target_row
            target_events.append((
                sequence, key, kind, encoded_target_body, new_binding_hash,
                previous, event_digest,
            ))
            previous = event_digest

        next_meta = dict(meta)
        next_meta.pop("binding_hash", None)
        source_history = _session_validate_owner_rebinding_history(meta)
        if len(source_history) >= 256:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_LIMIT")
        _session_assert_owner_rebinding_current(
            owner_rebinding,
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=source_proof_sha256,
        )
        if source_history and source_history[-1].target_binding_sha256 != source_binding:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
        next_meta["owner_path_rebindings"] = [
            *[asdict(record) for record in source_history],
            _session_owner_rebinding_payload(owner_rebinding),
        ]
        next_meta["profile_binding"] = target_binding
        next_meta["binding_hash"] = _digest(next_meta)
        for name in (
            "session_id", "account_id", "mode", "strategy_version",
            "configuration_digest", "ledger_binding_hash", "initial_ledger_version",
            "initial_ledger_state_hash", "jobs_file", "jobs_binding_token",
            "broker_capability", "live_capability",
        ):
            if next_meta[name] != meta[name]:
                raise PaperSessionError("PAPER_SESSION_REBIND_METADATA_CHANGED")

        for target_row in target_rows.values():
            key, kind, body, binding_hash, _sequence = target_row
            encoded_body = _canonical(body)
            cursor = db.execute(
                "UPDATE handles SET body=?,binding_hash=? WHERE key=? AND kind=?",
                (encoded_body, binding_hash, key, kind),
            )
            if cursor.rowcount != 1:
                raise PaperSessionError("PAPER_SESSION_REBIND_HANDLE_WRITE_MISMATCH")
        for event in target_events:
            cursor = db.execute(
                "UPDATE handle_events SET body=?,binding_hash=?,previous=?,digest=? "
                "WHERE seq=? AND key=? AND kind=?",
                (event[3], event[4], event[5], event[6], event[0], event[1], event[2]),
            )
            if cursor.rowcount != 1:
                raise PaperSessionError("PAPER_SESSION_REBIND_EVENT_WRITE_MISMATCH")
        cursor = db.execute(
            "UPDATE metadata SET body=? WHERE id=1",
            (_canonical(next_meta),),
        )
        if cursor.rowcount != 1:
            raise PaperSessionError("PAPER_SESSION_REBIND_METADATA_WRITE_MISMATCH")

        verified_meta, verified_rows, new_head, _new_previous_head = cls._verify_db(db)
        if (
            verified_meta != next_meta
            or verified_meta["profile_binding"] != target_binding
            or len(verified_rows) != len(decoded_rows)
            or tuple((row[0], row[1], row[4]) for row in verified_rows)
            != tuple((row[0], row[1], row[4]) for row in sorted(decoded_rows, key=lambda item: item[4]))
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_CLOSURE_INVALID")

        attribution_rows = {row[0]: row for row in verified_rows}
        if any(row[1] in {"ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"} for row in verified_rows):
            from aq_next.execution.round_attribution import validate_attribution_handle

            for row in verified_rows:
                if row[1] == "ROUND_ATTRIBUTION_PREPARED":
                    validate_attribution_handle(row, verified_meta)
                elif row[1] == "ROUND_ATTRIBUTION":
                    command_key = row[2]["binding"]["command_key"]
                    prepared = attribution_rows.get("round-attribution-prepared:" + command_key)
                    validate_attribution_handle(row, verified_meta, prepared=prepared)
        return old_head, new_head

    @staticmethod
    def _profile_backup_v8_rebind_jobs_snapshot(db: sqlite3.Connection) -> dict[str, Any]:
        def columns(table: str) -> tuple[str, ...]:
            return tuple(row[1] for row in db.execute(
                f"PRAGMA coordinator.table_info({table})"
            ))

        if (
            columns("jobs") != ("key", "input", "plan")
            or columns("job_events") != (
                "seq", "key", "input", "plan", "previous", "digest",
            )
            or columns("paper_session_binding") != (
                "id", "token", "session_seq", "session_digest", "jobs_count",
                "jobs_digest",
            )
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_SCHEMA_INVALID")

        jobs = tuple(db.execute(
            "SELECT key,input,plan FROM coordinator.jobs ORDER BY key"
        ))
        events = tuple(db.execute(
            "SELECT seq,key,input,plan,previous,digest "
            "FROM coordinator.job_events ORDER BY seq"
        ))
        expected, digests, previous = {}, {0: "GENESIS"}, "GENESIS"
        for sequence, key, request, plan, prior, digest in events:
            event_hash = _digest([sequence, key, request, plan, prior])
            if (
                sequence != len(expected) + 1 or key in expected
                or prior != previous or digest != event_hash
            ):
                raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_CHAIN_INVALID")
            expected[key] = (request, plan)
            previous = digest
            digests[sequence] = digest
        actual = {key: (request, plan) for key, request, plan in jobs}
        if actual != expected:
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_PROJECTION_INVALID")
        pointer_rows = tuple(db.execute(
            "SELECT id,token,session_seq,session_digest,jobs_count,jobs_digest "
            "FROM coordinator.paper_session_binding ORDER BY id"
        ))
        if len(pointer_rows) != 1 or pointer_rows[0][0] != 1:
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")
        _row_id, token, session_sequence, session_digest, jobs_count, jobs_digest = pointer_rows[0]
        sentinel_key = "paper-session:" + token
        sentinel_input = _canonical({"session_binding": token})
        sentinel_plan = _canonical({"session_binding": token, "authority": False})
        if (
            type(token) is not str or len(token) != 32
            or any(char not in "0123456789abcdef" for char in token)
            or type(session_sequence) is not int or session_sequence < 0
            or type(session_digest) is not str
            or type(jobs_count) is not int or jobs_count < 0
            or jobs_count > len(events)
            or type(jobs_digest) is not str
            or digests.get(jobs_count) != jobs_digest
            or actual.get(sentinel_key) != (sentinel_input, sentinel_plan)
            or sum(1 for event in events if event[1] == sentinel_key) != 1
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")
        return {
            "jobs": jobs,
            "events": events,
            "pointer": tuple(pointer_rows[0]),
        }

    @classmethod
    def _profile_backup_v8_apply_path_rebind(
        cls,
        *,
        target_profile_lease: ProfileLease,
        source_binding: str,
        target_binding: str,
        owner_rebinding: object,
        source_proof_sha256: str,
    ) -> tuple[tuple[int, str], tuple[int, str]]:
        if cls is not PaperSessionStore or type(target_profile_lease) is not ProfileLease:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_CONTEXT_INVALID")
        target_profile_lease.assert_owner()
        _session_assert_owner_rebinding_current(
            owner_rebinding,
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=source_proof_sha256,
        )
        with target_profile_lease._operation_changed:
            if (
                target_profile_lease._snapshot_generation
                != owner_rebinding.target_lease_generation
                or target_profile_lease._active_snapshot_cut is not None
            ):
                raise PaperSessionError(
                    "PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_GENERATION_STALE",
                )
        target_root = Path(target_profile_lease.profile_root).resolve(strict=True)
        if _profile_binding(target_root) != target_binding:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_BINDING_INVALID")
        session_path = target_profile_lease.assert_store_path(
            target_root / cls.FILE_NAME,
        )
        if not session_path.is_file():
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_INVALID")

        with closing(sqlite3.connect(session_path, timeout=10, isolation_level=None)) as db:
            jobs_path = None
            attached = False
            try:
                raw_metadata = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
                if raw_metadata is None:
                    raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
                metadata = json.loads(raw_metadata[0])
                if (
                    type(metadata) is not dict
                    or metadata.get("profile_binding") != source_binding
                    or metadata.get("jobs_file") != "jobs.sqlite3"
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_SOURCE_BINDING_INVALID")
                jobs_path = target_profile_lease.assert_store_path(
                    target_root / metadata["jobs_file"],
                )
                assert_sqlite_owned_paths(session_path, allow_missing=False)
                assert_sqlite_owned_paths(jobs_path, allow_missing=False)
                for path in (session_path, jobs_path):
                    for suffix in ("-wal", "-shm", "-journal"):
                        sidecar = Path(str(path) + suffix)
                        if sidecar.exists() or sidecar.is_symlink():
                            raise PaperSessionError("PAPER_SESSION_REBIND_SQLITE_SIDECAR_PRESENT")
                db.execute("ATTACH DATABASE ? AS coordinator", (str(jobs_path),))
                attached = True
                if (
                    db.execute("PRAGMA main.journal_mode").fetchone()[0].lower() != "delete"
                    or db.execute("PRAGMA coordinator.journal_mode").fetchone()[0].lower() != "delete"
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_SQLITE_ATOMICITY_UNAVAILABLE")
                db.execute("PRAGMA synchronous=FULL")
                db.execute("PRAGMA coordinator.synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")

                before_meta, _before_rows, old_head, _previous = cls._verify_db(db)
                if (
                    before_meta.get("profile_binding") != source_binding
                    or before_meta.get("jobs_file") != "jobs.sqlite3"
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_SOURCE_BINDING_INVALID")
                jobs_before = cls._profile_backup_v8_rebind_jobs_snapshot(db)
                old_pointer = jobs_before["pointer"]
                if (
                    old_pointer[1] != before_meta["jobs_binding_token"]
                    or (old_pointer[2], old_pointer[3]) != old_head
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")

                _source_head, new_head = cls._profile_backup_v8_rebind_connection(
                    db,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    owner_rebinding=owner_rebinding,
                    source_proof_sha256=source_proof_sha256,
                )
                cursor = db.execute(
                    "UPDATE coordinator.paper_session_binding "
                    "SET session_seq=?,session_digest=? "
                    "WHERE id=1 AND token=? AND session_seq=? AND session_digest=? "
                    "AND jobs_count=? AND jobs_digest=?",
                    (
                        new_head[0], new_head[1], old_pointer[1], old_pointer[2],
                        old_pointer[3], old_pointer[4], old_pointer[5],
                    ),
                )
                if cursor.rowcount != 1:
                    raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")

                after_meta, _after_rows, verified_head, _after_previous = cls._verify_db(db)
                jobs_after = cls._profile_backup_v8_rebind_jobs_snapshot(db)
                expected_pointer = (
                    old_pointer[0], old_pointer[1], new_head[0], new_head[1],
                    old_pointer[4], old_pointer[5],
                )
                if (
                    verified_head != new_head
                    or after_meta["profile_binding"] != target_binding
                    or jobs_after["jobs"] != jobs_before["jobs"]
                    or jobs_after["events"] != jobs_before["events"]
                    or jobs_after["pointer"] != expected_pointer
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_CLOSURE_INVALID")
                db.commit()
                return old_head, new_head
            except BaseException:
                if db.in_transaction:
                    db.rollback()
                raise
            finally:
                if attached:
                    try:
                        db.execute("DETACH DATABASE coordinator")
                    except sqlite3.Error:
                        pass

    @classmethod
    def _profile_backup_v8_verify_existing_rebinding(
        cls,
        *,
        source_path: Path,
        source_jobs_path: Path,
        target_profile_lease: ProfileLease,
        source_binding: str,
        target_binding: str,
        source_owner_row: dict[str, object],
        source_root_identity: dict[str, str],
        source_lease_generation: int,
    ):
        """Cold-verify one already committed Session hop for safe same-hop retry."""
        from aq_next.persistence.profile_backup import (
            _canonical as backup_canonical,
            _sha256_bytes,
            _v8_open_readonly_database,
            _v8_sqlite_semantic_payload,
        )

        if cls is not PaperSessionStore or type(target_profile_lease) is not ProfileLease:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_CONTEXT_INVALID")
        if _profile_binding(
            Path(target_profile_lease.profile_root).resolve(strict=True),
        ) != target_binding:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_BINDING_INVALID")
        target_profile_lease.assert_owner()
        target_path = target_profile_lease.assert_store_path(
            Path(target_profile_lease.profile_root) / cls.FILE_NAME,
        )
        target_jobs_path = target_profile_lease.assert_store_path(
            Path(target_profile_lease.profile_root) / "jobs.sqlite3",
        )
        with closing(_v8_open_readonly_database(source_path, immutable=True)) as db:
            source_meta, _source_rows, _source_head, _source_previous = cls._verify_db(db)
        source_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=source_path,
            expected_account_id=source_meta["account_id"],
            source_root_identity=source_root_identity,
            profile_lease_generation=source_lease_generation,
        )
        if source_row != source_owner_row:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_SOURCE_MISMATCH")
        source_proof_sha256 = _sha256_bytes(backup_canonical(source_owner_row))

        def read_session_and_jobs(session_path: Path, jobs_path: Path):
            for path in (session_path, jobs_path):
                assert_sqlite_owned_paths(path, allow_missing=False)
                for suffix in ("-wal", "-shm", "-journal"):
                    sidecar = Path(str(path) + suffix)
                    if sidecar.exists() or sidecar.is_symlink():
                        raise PaperSessionError(
                            "PAPER_SESSION_REBIND_SQLITE_SIDECAR_PRESENT",
                        )
            with closing(sqlite3.connect(
                session_path.resolve(strict=True).as_uri() + "?mode=ro",
                uri=True,
                timeout=10,
                isolation_level=None,
            )) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute(
                    "ATTACH DATABASE ? AS coordinator",
                    (jobs_path.resolve(strict=True).as_uri() + "?mode=ro",),
                )
                db.execute("BEGIN")
                try:
                    meta, rows, head, previous_head = cls._verify_db(db)
                    jobs_snapshot = cls._profile_backup_v8_rebind_jobs_snapshot(db)
                    db.commit()
                except BaseException:
                    if db.in_transaction:
                        db.rollback()
                    raise
            return meta, rows, head, previous_head, jobs_snapshot

        source_meta, source_rows, source_head, _source_previous, source_jobs = (
            read_session_and_jobs(source_path, source_jobs_path)
        )
        target_meta, target_rows, target_head, _target_previous, target_jobs = (
            read_session_and_jobs(target_path, target_jobs_path)
        )
        if (
            source_meta.get("profile_binding") != source_binding
            or target_meta.get("profile_binding") != target_binding
            or source_meta.get("jobs_file") != "jobs.sqlite3"
            or target_meta.get("jobs_file") != source_meta.get("jobs_file")
        ):
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
        source_history = _session_validate_owner_rebinding_history(source_meta)
        target_history = _session_validate_owner_rebinding_history(target_meta)
        if (
            len(target_history) != len(source_history) + 1
            or target_history[:len(source_history)] != source_history
        ):
            raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
        rebinding = target_history[-1]
        _session_assert_owner_rebinding_current(
            rebinding,
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=source_proof_sha256,
        )

        invariant_fields = set(source_meta) - {
            "binding_hash", "profile_binding", "owner_path_rebindings",
        }
        if invariant_fields != set(target_meta) - {
            "binding_hash", "profile_binding", "owner_path_rebindings",
        } or any(source_meta[name] != target_meta[name] for name in invariant_fields):
            raise PaperSessionError("PAPER_SESSION_REBIND_METADATA_CHANGED")
        if (
            source_jobs["jobs"] != target_jobs["jobs"]
            or source_jobs["events"] != target_jobs["events"]
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_HISTORY_CHANGED")
        source_pointer = source_jobs["pointer"]
        target_pointer = target_jobs["pointer"]
        expected_target_pointer = (
            source_pointer[0], source_pointer[1], source_head[0], target_head[1],
            source_pointer[4], source_pointer[5],
        )
        if (
            (source_pointer[2], source_pointer[3]) != source_head
            or target_pointer != expected_target_pointer
            or target_pointer[1] != target_meta["jobs_binding_token"]
        ):
            raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")

        _staged_sqlite_identity(source_path)
        with tempfile.TemporaryDirectory(prefix="aqn-session-rebind-retry-") as scratch_dir:
            transformed_path = Path(scratch_dir) / cls.FILE_NAME
            shutil.copyfile(source_path, transformed_path)
            with closing(sqlite3.connect(
                transformed_path, timeout=10, isolation_level=None,
            )) as db:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
                try:
                    cls._profile_backup_v8_rebind_connection(
                        db,
                        source_binding=source_binding,
                        target_binding=target_binding,
                        owner_rebinding=rebinding,
                        source_proof_sha256=source_proof_sha256,
                    )
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            with closing(_v8_open_readonly_database(
                transformed_path, immutable=True,
            )) as db:
                expected_semantic = _v8_sqlite_semantic_payload(
                    db,
                    owner_id="PaperSessionStore",
                    schema_id=source_owner_row["schema_id"],
                    schema_version=source_owner_row["schema_version"],
                )
        with closing(_v8_open_readonly_database(target_path, immutable=False)) as db:
            actual_semantic = _v8_sqlite_semantic_payload(
                db,
                owner_id="PaperSessionStore",
                schema_id=source_owner_row["schema_id"],
                schema_version=source_owner_row["schema_version"],
            )
        if expected_semantic != actual_semantic:
            raise PaperSessionError("PAPER_SESSION_OWNER_REBIND_TARGET_MISMATCH")
        target_profile_lease.assert_owner()
        return rebinding

    @classmethod
    def inspect_cold_copy(
        cls,
        path: str | Path,
        *,
        expected_account_id: str,
        expected_profile_binding: str,
    ) -> PaperSessionColdCopyInspection:
        """Verify a staged Session database using the original pure decoder.

        This intentionally does not construct ``PaperSessionStore``: a cold
        copy has no live ProfileLease and must never trigger schema creation,
        repair, or a writable SQLite connection.
        """
        if (
            type(expected_account_id) is not str
            or not expected_account_id
            or type(expected_profile_binding) is not str
            or len(expected_profile_binding) != 64
            or any(char not in "0123456789abcdef" for char in expected_profile_binding)
        ):
            raise PaperSessionError("PAPER_SESSION_COLD_BINDING_INVALID")
        candidate = Path(path)
        if candidate.is_symlink() or not candidate.is_file():
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_INVALID")
        try:
            resolved = candidate.resolve(strict=True)
            before = _staged_sqlite_identity(resolved)
            db = sqlite3.connect(
                resolved.as_uri() + "?mode=ro&immutable=1", uri=True,
                timeout=5, isolation_level=None,
            )
        except RuntimeError as exc:
            code = (
                "PAPER_SESSION_COLD_COPY_SIDECAR_PRESENT"
                if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
                else "PAPER_SESSION_COLD_COPY_CHANGED"
                if str(exc) == "SQLITE_COLD_COPY_CHANGED"
                else "PAPER_SESSION_COLD_COPY_UNREADABLE"
            )
            raise PaperSessionError(code) from exc
        except (OSError, sqlite3.Error, ValueError) as exc:
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_UNREADABLE") from exc
        result = None
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            meta, rows, head, _previous_head = cls._verify_db(db)
            if meta.get("account_id") != expected_account_id:
                raise PaperSessionError("PAPER_SESSION_ACCOUNT_BINDING_MISMATCH")
            if meta.get("profile_binding") != expected_profile_binding:
                raise PaperSessionError("PAPER_SESSION_PROFILE_BINDING_MISMATCH")
            from aq_next.runtime import (
                ApplicationRuntime,
                _fingerprint,
                _research_result_fingerprint,
                _research_result_unsigned,
            )

            team_result_bindings: dict[str, tuple[str, str]] = {}
            completed_team_tasks: list[PaperSessionCompletedTeamReference] = []
            for key, kind, body, binding_hash, _sequence in rows:
                if kind != "RESEARCH":
                    continue
                binding = body.get("binding") if type(body) is dict else None
                if type(binding) is not dict:
                    raise PaperSessionError("PAPER_SESSION_RESEARCH_BINDING_INVALID")
                result = ApplicationRuntime._decode_research_result(body.get("result"))
                result_fingerprint = _research_result_fingerprint(result)
                if (
                    _fingerprint(binding) != binding_hash
                    or key != "research:" + result.result_id
                    or result.result_id != _fingerprint(_research_result_unsigned(result))
                    or body.get("result_fingerprint") != result_fingerprint
                    or binding.get("result_fingerprint") != result_fingerprint
                    or binding.get("result_id") != result.result_id
                    or binding.get("session_id") != meta["session_id"]
                    or binding.get("profile_binding") != meta["profile_binding"]
                    or binding.get("account_id") != meta["account_id"]
                    or binding.get("mode") != "PAPER"
                    or result.mode != "PAPER"
                    or binding.get("strategy_version") != meta["strategy_version"]
                    or result.task.strategy_version != meta["strategy_version"]
                    or binding.get("snapshot_ref") != result.provenance.snapshot_ref
                    or binding.get("snapshot_content_hash") != result.provenance.snapshot_content_hash
                    or binding.get("snapshot_origin") != result.provenance.data_origin
                    or binding.get("ledger_version") != result.ledger_version
                    or type(result.ledger_version) is not int
                    or type(binding.get("snapshot_cutoff")) is not str
                    or binding.get("preset_activation_binding")
                    != result.preset_activation_binding
                ):
                    raise PaperSessionError("PAPER_SESSION_RESEARCH_BINDING_INVALID")
                has_team_fields = (
                    "team_run_id" in binding or "team_binding_hash" in binding
                )
                if (result.team_run_id is None) != (result.team_binding_hash is None):
                    raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
                if result.team_run_id is None:
                    if has_team_fields:
                        raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
                    continue
                if (
                    not has_team_fields
                    or binding.get("team_run_id") != result.team_run_id
                    or binding.get("team_binding_hash") != result.team_binding_hash
                    or result.task.decision_schema_version != 2
                ):
                    raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
                pair = (result.team_run_id, result.team_binding_hash)
                previous = team_result_bindings.get(result.result_id)
                if previous is not None and previous != pair:
                    raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
                team_result_bindings[result.result_id] = pair
                from aq_next.research.team_runtime import trusted_runtime_identity

                try:
                    runtime_identity = tuple(sorted(
                        trusted_runtime_identity(meta).items()
                    ))
                except Exception as exc:
                    raise PaperSessionError(
                        "PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID"
                    ) from exc
                completed_team_tasks.append(PaperSessionCompletedTeamReference(
                    result_id=result.result_id,
                    task=result.task,
                    team_run_id=result.team_run_id,
                    team_binding_hash=result.team_binding_hash,
                    snapshot_hash=result.provenance.snapshot_content_hash,
                    intents=tuple(result.intents),
                    runtime_identity=runtime_identity,
                    expected_created_at=None,
                    preset_activation_binding=result.preset_activation_binding,
                    _seal=_SESSION_COMPLETED_TEAM_REFERENCE_SEAL,
                ))
            result = {
                "validator_id": "PaperSessionStore._verify_db/1",
                "result": "PASS",
                "facts": {
                    "schema": meta["schema"],
                    "account_id_digest": hashlib.sha256(
                        expected_account_id.encode("utf-8")
                    ).hexdigest(),
                    "profile_binding": expected_profile_binding,
                    "configuration_digest": meta["configuration_digest"],
                    "session_id_digest": hashlib.sha256(
                        meta["session_id"].encode("utf-8")
                    ).hexdigest(),
                    "ledger_binding_hash": meta["ledger_binding_hash"],
                    "handle_count": len(rows),
                    "event_head": {"sequence": head[0], "digest": head[1]},
                    "broker_capability": meta["broker_capability"],
                    "live_capability": meta["live_capability"],
                    "team_result_bindings": tuple(
                        (result_id, pair[0], pair[1])
                        for result_id, pair in sorted(team_result_bindings.items())
                    ),
                    "completed_team_tasks": tuple(completed_team_tasks),
                },
            }
        except PaperSessionError:
            raise
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_INVALID") from exc
        finally:
            db.close()
        try:
            after = _staged_sqlite_identity(resolved)
        except RuntimeError as exc:
            code = (
                "PAPER_SESSION_COLD_COPY_SIDECAR_PRESENT"
                if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
                else "PAPER_SESSION_COLD_COPY_CHANGED"
            )
            raise PaperSessionError(code) from exc
        except (OSError, ValueError) as exc:
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_CHANGED") from exc
        if before != after:
            raise PaperSessionError("PAPER_SESSION_COLD_COPY_CHANGED")
        facts = result["facts"]
        return PaperSessionColdCopyInspection(
            result=result["result"],
            detail_code=result.get("detail_code"),
            account_id_digest=facts["account_id_digest"],
            profile_binding=facts["profile_binding"],
            configuration_digest=facts["configuration_digest"],
            session_id_digest=facts["session_id_digest"],
            ledger_binding_hash=facts["ledger_binding_hash"],
            handle_count=facts["handle_count"],
            event_head=(
                facts["event_head"]["sequence"], facts["event_head"]["digest"]
            ),
            team_result_bindings=facts["team_result_bindings"],
            completed_team_tasks=facts["completed_team_tasks"],
            copy_sha256=after[-1],
            copy_size_bytes=after[2],
            _seal=_SESSION_COLD_INSPECTION_SEAL,
        )

    @staticmethod
    def owns_cold_inspection(value: object) -> bool:
        return (
            type(value) is PaperSessionColdCopyInspection
            and value._seal is _SESSION_COLD_INSPECTION_SEAL
        )

    @staticmethod
    def owns_completed_team_reference(value: object) -> bool:
        return (
            type(value) is PaperSessionCompletedTeamReference
            and value._seal is _SESSION_COMPLETED_TEAM_REFERENCE_SEAL
        )

    def _read_verified(self):
        try:
            with self._profile_lease.operation(), self._profile_lease.sqlite_connection_scope(), closing(self._connect()) as db:
                # Touch the projection before opening the authoritative read
                # snapshot. The result is deliberately discarded; all values
                # used below come from one BEGIN-protected database snapshot.
                db.execute("SELECT key,kind,body,binding_hash FROM handles").fetchall()
                db.execute("BEGIN")
                result = self._verify_db(db)
                db.commit()
                return result
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_UNAVAILABLE") from exc

    @staticmethod
    def _verify_jobs_db(db):
        expected, digests, previous = {}, {0: "GENESIS"}, "GENESIS"
        for seq, key, request, plan, prior, digest in db.execute(
            "SELECT seq,key,input,plan,previous,digest FROM job_events ORDER BY seq"
        ):
            event_hash = hashlib.sha256(_canonical([seq, key, request, plan, prior]).encode("utf-8")).hexdigest()
            if seq != len(expected) + 1 or key in expected or prior != previous or digest != event_hash:
                raise PaperSessionError("PAPER_SESSION_JOBS_INTEGRITY_FAILURE")
            expected[key] = (request, plan)
            previous = digest
            digests[seq] = digest
        actual = {key: (request, plan) for key, request, plan in db.execute("SELECT key,input,plan FROM jobs")}
        if actual != expected:
            raise PaperSessionError("PAPER_SESSION_JOBS_INTEGRITY_FAILURE")
        return len(expected), previous, digests

    def _install_jobs_binding(
        self, jobs_path: Path, token: str, *, replace_existing: bool = False
    ) -> None:
        self._profile_lease.assert_owner()
        jobs_path = self._profile_lease.assert_store_path(jobs_path)
        assert_sqlite_owned_paths(jobs_path, allow_missing=False)
        try:
            with self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(jobs_path, timeout=5, isolation_level=None)) as db:
                db.execute("BEGIN IMMEDIATE")
                jobs_count, jobs_digest, _ = self._verify_jobs_db(db)
                sentinel_key = "paper-session:" + token
                sentinel_input = _canonical({"session_binding": token})
                sentinel_plan = _canonical({"session_binding": token, "authority": False})
                sentinel_digest = hashlib.sha256(_canonical([
                    jobs_count + 1, sentinel_key, sentinel_input, sentinel_plan, jobs_digest,
                ]).encode("utf-8")).hexdigest()
                db.execute("INSERT INTO jobs VALUES(?,?,?)", (sentinel_key, sentinel_input, sentinel_plan))
                db.execute("INSERT INTO job_events VALUES(?,?,?,?,?,?)", (
                    jobs_count + 1, sentinel_key, sentinel_input, sentinel_plan, jobs_digest, sentinel_digest,
                ))
                jobs_count, jobs_digest = jobs_count + 1, sentinel_digest
                db.execute("CREATE TABLE IF NOT EXISTS paper_session_binding("
                           "id INTEGER PRIMARY KEY CHECK(id=1), token TEXT NOT NULL, "
                           "session_seq INTEGER NOT NULL, session_digest TEXT NOT NULL, "
                           "jobs_count INTEGER NOT NULL, jobs_digest TEXT NOT NULL)")
                existing = db.execute("SELECT 1 FROM paper_session_binding").fetchone()
                if existing is not None:
                    if not replace_existing:
                        raise PaperSessionError("PAPER_SESSION_JOBS_ALREADY_BOUND")
                    # Re-assembly: the superseded session is archived aside and
                    # this one takes over the same jobs chain.  The sentinel job
                    # appended just above is what makes the hand-over auditable
                    # instead of a silent rebinding -- the old binding is not
                    # erased from the chain, only superseded in the pointer row.
                    db.execute(
                        "UPDATE paper_session_binding SET token=?,session_seq=?,"
                        "session_digest=?,jobs_count=?,jobs_digest=? WHERE id=1",
                        (token, 0, "GENESIS", jobs_count, jobs_digest),
                    )
                else:
                    db.execute("INSERT INTO paper_session_binding VALUES(1,?,?,?,?,?)",
                               (token, 0, "GENESIS", jobs_count, jobs_digest))
                db.commit()
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_UNAVAILABLE") from exc

    def _verify_jobs_binding(self, jobs_path: Path, token: str, session_head: tuple[int, str]) -> None:
        self._profile_lease.assert_owner()
        jobs_path = self._profile_lease.assert_store_path(jobs_path)
        assert_sqlite_owned_paths(jobs_path, allow_missing=False)
        try:
            uri = jobs_path.resolve(strict=True).as_uri() + "?mode=ro"
            with self._profile_lease.operation(), self._profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
                    raise PaperSessionError("PAPER_SESSION_JOBS_INTEGRITY_FAILURE")
                jobs_count, _jobs_digest, digests = self._verify_jobs_db(db)
                row = db.execute(
                    "SELECT token,session_seq,session_digest,jobs_count,jobs_digest "
                    "FROM paper_session_binding WHERE id=1"
                ).fetchone()
                if (
                    row is None or db.execute("SELECT COUNT(*) FROM paper_session_binding").fetchone()[0] != 1
                    or row[:3] != (token, session_head[0], session_head[1])
                    or type(row[3]) is not int or row[3] < 0 or row[3] > jobs_count
                    or digests.get(row[3]) != row[4]
                ):
                    raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
                db.commit()
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH") from exc

    def _jobs_head(self) -> tuple[int, str]:
        self._profile_lease.assert_owner()
        self._jobs_path = self._profile_lease.assert_store_path(self._jobs_path)
        assert_sqlite_owned_paths(self._jobs_path, allow_missing=False)
        try:
            uri = self._jobs_path.resolve(strict=True).as_uri() + "?mode=ro"
            with self._profile_lease.operation(), self._profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                count, digest, _digests = self._verify_jobs_db(db)
                db.commit()
                return count, digest
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH") from exc

    def verify_context(self, *, ledger_state: dict, strategy_version: str, jobs_path: Path) -> dict:
        meta, _rows, session_head, _previous_head = self._read_verified()
        if (
            meta["schema"] != self.SCHEMA
            or meta["profile_binding"] != _profile_binding(self.profile_dir)
            or meta["account_id"] != ledger_state.get("account_id")
            or meta["mode"] != "PAPER"
            or meta["strategy_version"] != strategy_version
            or meta["configuration_digest"] != self._configuration_digest
            or meta["ledger_binding_hash"] != _ledger_binding(ledger_state)
            or meta["broker_capability"] is not False
            or meta["live_capability"] is not False
        ):
            raise PaperSessionError("PAPER_SESSION_BINDING_MISMATCH")
        try:
            jobs_file = str(jobs_path.resolve().relative_to(self.profile_dir))
        except ValueError as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_PATH_INVALID") from exc
        if jobs_file != meta["jobs_file"]:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
        self._verify_jobs_binding(jobs_path, meta["jobs_binding_token"], session_head)
        return dict(meta)

    def _record(self, key: str, kind: str, body: dict, binding: dict) -> str:
        binding = dict(binding)
        if "jobs_anchor_count" in binding or "jobs_anchor_digest" in binding:
            raise PaperSessionError("PAPER_SESSION_HANDLE_CONFLICT")
        with self._profile_lease.commit_operation(), self._record_lock, self._profile_lease.sqlite_connection_scope():
            pending = self._pending_anchor_repairs.get(key)
            # Read the exact jobs tail before changing the session database.
            # A transient read failure therefore leaves no new session head
            # that a same-key retry could mistake for an unrepairable rollback.
            expected_jobs = pending[2] if pending is not None else self._jobs_head()
            binding["jobs_anchor_count"], binding["jobs_anchor_digest"] = expected_jobs
            binding_hash = _digest(binding)
            payload = dict(body)
            payload["binding"] = binding
            encoded = _canonical(payload)
            previous_head = None
            with closing(self._connect(write=True)) as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    _meta, _rows, old_head, _old_previous = self._verify_db(db)
                    row = db.execute("SELECT kind,body,binding_hash FROM handles WHERE key=?", (key,)).fetchone()
                    if row is not None:
                        if row != (kind, encoded, binding_hash):
                            raise PaperSessionError("PAPER_SESSION_HANDLE_CONFLICT")
                        new_head = old_head
                        last = db.execute(
                            "SELECT seq,previous FROM handle_events ORDER BY seq DESC LIMIT 1"
                        ).fetchone()
                        previous_head = (last[0] - 1, last[1]) if last else (0, "GENESIS")
                    else:
                        seq, previous = old_head[0] + 1, old_head[1]
                        event_hash = _digest([seq, key, kind, encoded, binding_hash, previous])
                        db.execute("INSERT INTO handles VALUES(?,?,?,?)", (key, kind, encoded, binding_hash))
                        db.execute("INSERT INTO handle_events VALUES(?,?,?,?,?,?,?)",
                                   (seq, key, kind, encoded, binding_hash, previous, event_hash))
                        previous_head, new_head = old_head, (seq, event_hash)
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            if pending is None:
                pending = (previous_head, new_head, expected_jobs)
                self._pending_anchor_repairs[key] = pending
            elif pending[:2] != (previous_head, new_head):
                raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
            self._anchor_update_expected = pending[2]
            self._anchor_update_allow_prefix = kind in {"ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"}
            try:
                self._update_jobs_anchor(previous_head, new_head)
                self._pending_anchor_repairs.pop(key, None)
            except BaseException:
                raise
            finally:
                self._anchor_update_expected = None
                self._anchor_update_allow_prefix = False
            return binding_hash

    def _user_uat_verified_snapshot(self):
        meta, rows, head, _previous_head = self._read_verified()
        if (
            meta.get("schema") != self.SCHEMA
            or meta.get("profile_binding") != _profile_binding(self.profile_dir)
            or meta.get("configuration_digest") != self._configuration_digest
            or meta.get("mode") != "PAPER"
            or meta.get("broker_capability") is not False
            or meta.get("live_capability") is not False
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_STORE_BINDING_INVALID")
        try:
            jobs_path = (self.profile_dir / meta["jobs_file"]).resolve(strict=True)
            jobs_path.relative_to(self.profile_dir.resolve(strict=True))
        except (OSError, KeyError, TypeError, ValueError) as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH") from exc
        jobs_path = self._profile_lease.assert_store_path(jobs_path)
        self._verify_jobs_binding(jobs_path, meta["jobs_binding_token"], head)
        return meta, rows, head

    @staticmethod
    def _user_uat_binding(
        *, identity: dict[str, str], candidate_fingerprint: str,
        attempt_id: str, task_id: str | None = None,
    ) -> dict[str, str]:
        binding = {
            "session_id": identity["session_id"],
            "profile_binding": identity["profile_binding"],
            "origin_profile_binding": identity["profile_binding"],
            "account_id": identity["account_id"],
            "mode": "PAPER",
            "candidate_fingerprint": candidate_fingerprint,
            "attempt_id": attempt_id,
            **{name: identity[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS},
        }
        if task_id is not None:
            binding["task_id"] = task_id
        return binding

    @staticmethod
    def _user_uat_validate_binding(kind, binding, meta):
        if (
            not _session_expected_binding_fields(kind, binding)
            or binding.get("session_id") != meta.get("session_id")
            or binding.get("account_id") != meta.get("account_id")
            or binding.get("mode") != "PAPER"
            or binding.get("profile_binding") != meta.get("profile_binding")
            or binding.get("configuration_digest") != meta.get("configuration_digest")
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        _user_uat_require_digest(
            binding.get("candidate_fingerprint"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        _user_uat_require_attempt_id(binding.get("attempt_id"))
        _user_uat_require_digest(
            binding.get("origin_profile_binding"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        for name in _USER_UAT_IDENTITY_DIGEST_FIELDS:
            _user_uat_require_digest(
                binding.get(name), "PAPER_SESSION_USER_UAT_RECORD_INVALID",
            )
        if kind == "USER_UAT_TECHNICAL_REVIEW":
            _user_uat_require_digest(
                binding.get("installation_instance_fingerprint"),
                "PAPER_SESSION_USER_UAT_RECORD_INVALID",
            )
        if (
            type(binding.get("jobs_anchor_count")) is not int
            or binding["jobs_anchor_count"] < 0
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        _user_uat_require_digest(
            binding.get("jobs_anchor_digest"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        origin = binding["origin_profile_binding"]
        current = meta["profile_binding"]
        if origin == current:
            history_source = {
                "origin_profile_binding": origin,
                "verified": True,
                "rebind_hops": 0,
            }
        else:
            history = _session_validate_owner_rebinding_history(meta)
            start = next((index for index, item in enumerate(history)
                          if item.source_binding_sha256 == origin), None)
            chain = history[start:] if start is not None else ()
            linked = bool(chain) and chain[-1].target_binding_sha256 == current and all(
                left.target_binding_sha256 == right.source_binding_sha256
                for left, right in zip(chain, chain[1:])
            )
            history_source = {
                "origin_profile_binding": origin,
                "verified": linked,
                "rebind_hops": len(chain) if linked else 0,
            }
            if not linked:
                raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        return {
            "profile_binding_status": (
                "CURRENT" if origin == current else "NOT_CURRENT"
            ),
            "origin_profile_binding": origin,
            "rebind_history_source": history_source,
        }

    @staticmethod
    def _natural_observation_validate_binding(binding, meta):
        digest_fields = (
            "candidate_fingerprint", "installation_instance_fingerprint",
            "configuration_digest", "assembly_digest", "strategy_digest",
            "risk_digest", "calendar_digest", "model_digest",
            "origin_profile_binding", "jobs_anchor_digest",
        )
        if (
            not _session_expected_binding_fields("NATURAL_OBSERVATION", binding)
            or binding.get("session_id") != meta.get("session_id")
            or binding.get("account_id") != meta.get("account_id")
            or binding.get("mode") != "PAPER"
            or binding.get("profile_binding") != meta.get("profile_binding")
            or binding.get("configuration_digest") != meta.get("configuration_digest")
            or type(binding.get("jobs_anchor_count")) is not int
            or binding["jobs_anchor_count"] < 0
        ):
            raise PaperSessionError("PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID")
        for name in digest_fields:
            _user_uat_require_digest(
                binding.get(name), "PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID",
            )
        origin = binding["origin_profile_binding"]
        current = meta["profile_binding"]
        if origin == current:
            rebind_hops = 0
        else:
            history = _session_validate_owner_rebinding_history(meta)
            start = next((index for index, item in enumerate(history)
                          if item.source_binding_sha256 == origin), None)
            chain = history[start:] if start is not None else ()
            linked = bool(chain) and chain[-1].target_binding_sha256 == current and all(
                left.target_binding_sha256 == right.source_binding_sha256
                for left, right in zip(chain, chain[1:])
            )
            if not linked:
                raise PaperSessionError("PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID")
            rebind_hops = len(chain)
        return {
            "profile_binding_status": "CURRENT" if origin == current else "NOT_CURRENT",
            "origin_profile_binding": origin,
            "rebind_hops": rebind_hops,
        }

    def record_natural_observation_event(
        self, *, report, identity_context, candidate_identity,
    ) -> dict[str, str]:
        """Persist one bounded App observation event in the original Session chain."""
        try:
            from aq_next.paper_natural_observation import validate_observation_event

            normalized_report = validate_observation_event(report)
        except Exception as exc:
            raise PaperSessionError(
                "PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID"
            ) from exc
        if (
            type(candidate_identity) is not dict
            or candidate_identity.get("status") != "IDENTITY_VERIFIED_ONLY"
        ):
            raise PaperSessionError("PAPER_SESSION_NATURAL_OBSERVATION_CANDIDATE_INVALID")
        candidate_fingerprint = _user_uat_require_digest(
            candidate_identity.get("candidate_fingerprint_sha256"),
            "PAPER_SESSION_NATURAL_OBSERVATION_CANDIDATE_INVALID",
        )
        installation_fingerprint = _user_uat_require_digest(
            candidate_identity.get("installation_instance_fingerprint_sha256"),
            "PAPER_SESSION_NATURAL_OBSERVATION_CANDIDATE_INVALID",
        )
        with self._record_lock:
            meta, _rows, _head = self._user_uat_verified_snapshot()
            identity = _user_uat_identity_context(
                identity_context, meta=meta,
                profile_binding=_profile_binding(self.profile_dir),
            )
            binding = {
                "session_id": identity["session_id"],
                "profile_binding": identity["profile_binding"],
                "origin_profile_binding": identity["profile_binding"],
                "account_id": identity["account_id"],
                "mode": "PAPER",
                "candidate_fingerprint": candidate_fingerprint,
                "installation_instance_fingerprint": installation_fingerprint,
                **{name: identity[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS},
            }
            key = "natural-observation:" + normalized_report["event_id"]
            for row_key, row_kind, body, binding_hash, _sequence in _rows:
                if row_key != key:
                    continue
                existing_binding = body.get("binding") if type(body) is dict else None
                expected_binding = {
                    name: value for name, value in existing_binding.items()
                    if name not in {"jobs_anchor_count", "jobs_anchor_digest"}
                } if type(existing_binding) is dict else None
                if (
                    row_kind != "NATURAL_OBSERVATION"
                    or type(body) is not dict
                    or set(body) != {"report", "binding"}
                    or body.get("report") != normalized_report
                    or expected_binding != binding
                    or _digest(existing_binding) != binding_hash
                ):
                    raise PaperSessionError(
                        "PAPER_SESSION_NATURAL_OBSERVATION_IDEMPOTENCY_CONFLICT"
                    )
                return {
                    "schema": "AQN-PAPER-NATURAL-OBSERVATION-RECEIPT/1",
                    "status": "RECORDED",
                    "record_key": key,
                    "binding_sha256": binding_hash,
                }
            binding_hash = self._record(
                key, "NATURAL_OBSERVATION", {"report": normalized_report}, binding,
            )
            return {
                "schema": "AQN-PAPER-NATURAL-OBSERVATION-RECEIPT/1",
                "status": "RECORDED",
                "record_key": key,
                "binding_sha256": binding_hash,
            }

    def read_natural_observation_records(self) -> dict[str, Any]:
        """Read only integrity-checked observation events from the Session owner."""
        meta, rows, head = self._user_uat_verified_snapshot()
        records = []
        for key, kind, body, binding_hash, sequence in rows:
            if kind != "NATURAL_OBSERVATION":
                continue
            if (
                type(body) is not dict
                or set(body) != {"report", "binding"}
                or type(body.get("binding")) is not dict
                or _digest(body["binding"]) != binding_hash
            ):
                raise PaperSessionError("PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID")
            binding = body["binding"]
            self._natural_observation_validate_binding(binding, meta)
            try:
                from aq_next.paper_natural_observation import validate_observation_event

                report = validate_observation_event(body["report"])
            except Exception as exc:
                raise PaperSessionError(
                    "PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID"
                ) from exc
            if key != "natural-observation:" + report["event_id"]:
                raise PaperSessionError("PAPER_SESSION_NATURAL_OBSERVATION_RECORD_INVALID")
            records.append({
                "sequence": sequence,
                "binding": dict(binding),
                "report": report,
                "record_sha256": _digest(body),
            })
        return {
            "schema": "AQN-PAPER-NATURAL-OBSERVATION-RECORDS/1",
            "scope": {
                "account_id": meta["account_id"],
                "session_id": meta["session_id"],
                "profile_binding": meta["profile_binding"],
                "configuration_digest": meta["configuration_digest"],
            },
            "integrity": {
                "session_chain": "VERIFIED",
                "jobs_anchor": "VERIFIED",
                "head": {"sequence": head[0], "digest": head[1]},
            },
            "records": records,
        }

    @staticmethod
    def _user_uat_validate_task_report(report, task_id):
        if (
            type(report) is not dict
            or set(report) != _USER_UAT_TASK_REPORT_FIELDS
            or report.get("schema") != "AQN-PAPER-USER-UAT-TASK-REPORT/1"
            or type(report.get("outcome")) is not str
            or report.get("outcome") not in _USER_UAT_TASK_OUTCOMES
            or type(report.get("user_note")) is not str
            or len(report["user_note"]) > 500
            or (report["user_note"] and not report["user_note"].isprintable())
            or (
                report["outcome"] in {"BLOCKED", "NEEDS_GUIDANCE"}
                and not report["user_note"].strip()
            )
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        _user_uat_require_receipt_ref(
            report.get("operation_receipt_ref"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        _user_uat_require_digest(
            report.get("operation_receipt_sha256"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        content_ref = report.get("content_receipt_ref")
        content_digest = report.get("content_receipt_sha256")
        if task_id in {"EXPLAIN_ROUND", "VIEW_ORDERS", "REVIEW"}:
            _user_uat_require_receipt_ref(
                content_ref, "PAPER_SESSION_USER_UAT_RECORD_INVALID",
            )
            _user_uat_require_digest(
                content_digest, "PAPER_SESSION_USER_UAT_RECORD_INVALID",
            )
        elif content_ref is not None or content_digest is not None:
            if content_ref is None or content_digest is None:
                raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
            _user_uat_require_receipt_ref(
                content_ref, "PAPER_SESSION_USER_UAT_RECORD_INVALID",
            )
            _user_uat_require_digest(content_digest, "PAPER_SESSION_USER_UAT_RECORD_INVALID")
        return _user_uat_time_evidence(report.get("time_evidence"))

    @staticmethod
    def validate_technical_review_report(report):
        """Validate the bounded human-attested engineering review contract."""
        if (type(report) is not dict
                or set(report) != _USER_UAT_TECHNICAL_REVIEW_FIELDS
                or report.get("schema") != _USER_UAT_TECHNICAL_REVIEW_SCHEMA
                or report.get("source") != "REVIEWER_ATTESTED"
                or report.get("conclusion") != "POSITIVE"):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INVALID")
        review_id = _user_uat_require_attempt_id(report.get("review_id"))
        for name in ("engineering_reviewer_id", "independent_reviewer_id"):
            value = report.get(name)
            if (type(value) is not str or not 1 <= len(value) <= 120
                    or not value.isprintable()):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INVALID")
        if report["engineering_reviewer_id"] == report["independent_reviewer_id"]:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INDEPENDENCE_INVALID")
        candidate = report.get("candidate")
        if type(candidate) is not dict or set(candidate) != {
            "candidate_fingerprint_sha256", "installation_instance_fingerprint_sha256",
        }:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INVALID")
        candidate = {
            "candidate_fingerprint_sha256": _user_uat_require_digest(
                candidate.get("candidate_fingerprint_sha256"),
                "PAPER_SESSION_TECHNICAL_REVIEW_INVALID",
            ),
            "installation_instance_fingerprint_sha256": _user_uat_require_digest(
                candidate.get("installation_instance_fingerprint_sha256"),
                "PAPER_SESSION_TECHNICAL_REVIEW_INVALID",
            ),
        }
        identity = report.get("identity_context")
        if type(identity) is not dict or set(identity) != _USER_UAT_IDENTITY_FIELDS:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INVALID")
        if (identity.get("schema") != "AQN-PAPER-USER-UAT-IDENTITY/1"
                or any(type(identity.get(name)) is not str or not identity[name]
                       for name in ("account_id", "session_id", "profile_binding"))):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INVALID")
        for name in _USER_UAT_IDENTITY_DIGEST_FIELDS:
            _user_uat_require_digest(
                identity.get(name), "PAPER_SESSION_TECHNICAL_REVIEW_INVALID",
            )
        items = report.get("items")
        expected_ids = tuple(f"A{index:02d}" for index in range(1, 12))
        if type(items) is not list or len(items) != len(expected_ids):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_ITEMS_INVALID")
        normalized_items = []
        for expected_id, item in zip(expected_ids, items):
            if (type(item) is not dict
                    or set(item) != {"item_id", "status", "scope", "inspection", "evidence"}
                    or item.get("item_id") != expected_id
                    or item.get("status") != "PASS"):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_ITEMS_INVALID")
            text_fields = {}
            for name in ("scope", "inspection"):
                text = item.get(name)
                if (type(text) is not str or not 1 <= len(text) <= 1000
                        or not text.isprintable()):
                    raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_ITEMS_INVALID")
                text_fields[name] = text
            evidence = item.get("evidence")
            if type(evidence) is not list or not 1 <= len(evidence) <= 8:
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
            normalized_items.append({
                "item_id": expected_id, "status": "PASS", **text_fields,
                "evidence": [
                    _user_uat_validate_evidence_ref(ref, "PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
                    for ref in evidence
                ],
            })
        independent = report.get("independent_review")
        if (type(independent) is not dict
                or set(independent) != {"status", "reviewer_id", "findings", "evidence"}
                or independent.get("status") != "COMPLETE"
                or independent.get("reviewer_id") != report["independent_reviewer_id"]):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INDEPENDENCE_INVALID")
        independent_evidence = independent.get("evidence")
        if type(independent_evidence) is not list or not 1 <= len(independent_evidence) <= 8:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
        findings = independent.get("findings")
        if type(findings) is not list or len(findings) > 64:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INDEPENDENCE_INVALID")
        normalized_findings = []
        finding_ids = set()
        for finding in findings:
            if (type(finding) is not dict
                    or set(finding) != {"finding_id", "severity", "status", "evidence"}
                    or type(finding.get("finding_id")) is not str
                    or re.fullmatch(r"[A-Z0-9][A-Z0-9_.-]{0,63}", finding["finding_id"]) is None
                    or finding["finding_id"] in finding_ids
                    or finding.get("severity") not in {"P0", "P1", "P2"}
                    or finding.get("status") not in {"OPEN", "CLOSED"}):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_INDEPENDENCE_INVALID")
            finding_ids.add(finding["finding_id"])
            evidence = finding.get("evidence")
            if type(evidence) is not list or len(evidence) > 8:
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
            if finding["severity"] in {"P0", "P1"} and (
                finding["status"] != "CLOSED" or not evidence
            ):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_P0_P1_OPEN")
            normalized_findings.append({
                "finding_id": finding["finding_id"],
                "severity": finding["severity"], "status": finding["status"],
                "evidence": [
                    _user_uat_validate_evidence_ref(ref, "PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
                    for ref in evidence
                ],
            })
        normalized = {
            "schema": _USER_UAT_TECHNICAL_REVIEW_SCHEMA,
            "source": "REVIEWER_ATTESTED", "conclusion": "POSITIVE",
            "review_id": review_id,
            "engineering_reviewer_id": report["engineering_reviewer_id"],
            "independent_reviewer_id": report["independent_reviewer_id"],
            "candidate": candidate, "identity_context": dict(identity),
            "items": normalized_items,
            "independent_review": {
                "status": "COMPLETE", "reviewer_id": independent["reviewer_id"],
                "findings": normalized_findings,
                "evidence": [
                    _user_uat_validate_evidence_ref(ref, "PAPER_SESSION_TECHNICAL_REVIEW_EVIDENCE_INVALID")
                    for ref in independent_evidence
                ],
            },
        }
        return normalized

    @staticmethod
    def _user_uat_validate_technical_review_record(report):
        if (type(report) is not dict
                or set(report) != _USER_UAT_TECHNICAL_REVIEW_RECORD_FIELDS
                or report.get("schema") != _USER_UAT_TECHNICAL_REVIEW_RECORD_SCHEMA
                or report.get("source") != "REVIEWER_ATTESTED"):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID")
        review = PaperSessionStore.validate_technical_review_report(report.get("review"))
        digest = _user_uat_require_digest(
            report.get("review_sha256"), "PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID",
        )
        if _digest(review) != digest:
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_DIGEST_MISMATCH")
        report_file_sha256 = _user_uat_require_digest(
            report.get("report_file_sha256"), "PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID",
        )
        report_ref = _user_uat_validate_evidence_ref({
            "path": report.get("report_relative_path"),
            "sha256": report_file_sha256,
        }, "PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID")
        return {
            "schema": _USER_UAT_TECHNICAL_REVIEW_RECORD_SCHEMA,
            "source": "REVIEWER_ATTESTED", "review": review,
            "review_sha256": digest,
            "report_file_sha256": report_file_sha256,
            "report_relative_path": report_ref["path"],
            "time_evidence": _user_uat_time_evidence(report.get("time_evidence")),
        }

    @staticmethod
    def _user_uat_validate_final_report(report):
        if (
            type(report) is not dict
            or set(report) != _USER_UAT_FINAL_REPORT_FIELDS
            or report.get("schema") != "AQN-PAPER-USER-UAT-FINAL-REPORT/1"
            or type(report.get("decision")) is not str
            or report.get("decision") not in _USER_UAT_FINAL_DECISIONS
        ):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        _user_uat_require_digest(
            report.get("technical_acceptance_sha256"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        _user_uat_require_digest(
            report.get("natural_observation_sha256"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        _user_uat_require_digest(
            report.get("installation_instance_fingerprint"),
            "PAPER_SESSION_USER_UAT_RECORD_INVALID",
        )
        refs = report.get("task_attempt_refs")
        if type(refs) is not list or len(refs) != len(_USER_UAT_TASK_IDS):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
        normalized_refs = []
        for item in refs:
            if (
                type(item) is not dict
                or set(item) != {"task_id", "attempt_id", "report_sha256"}
                or item.get("task_id") not in _USER_UAT_TASK_IDS
            ):
                raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
            _user_uat_require_attempt_id(item.get("attempt_id"))
            _user_uat_require_digest(
                item.get("report_sha256"),
                "PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID",
            )
            normalized_refs.append({
                "task_id": item["task_id"],
                "attempt_id": item["attempt_id"],
                "report_sha256": item["report_sha256"],
            })
        if tuple(item["task_id"] for item in normalized_refs) != _USER_UAT_TASK_IDS:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
        if len({item["attempt_id"] for item in normalized_refs}) != len(_USER_UAT_TASK_IDS):
            raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
        residuals = report.get("residuals")
        if type(residuals) is not list or len(residuals) > 32:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
        normalized_residuals = []
        for item in residuals:
            if (
                type(item) is not dict or set(item) != {"code", "detail"}
                or type(item.get("code")) is not str
                or not 1 <= len(item["code"]) <= 64
                or any(char not in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-" for char in item["code"])
                or type(item.get("detail")) is not str
                or not 1 <= len(item["detail"]) <= 500
                or not item["detail"].isprintable()
            ):
                raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
            normalized_residuals.append({"code": item["code"], "detail": item["detail"]})
        return {
            "task_attempt_refs": normalized_refs,
            "residuals": normalized_residuals,
            "time_evidence": _user_uat_time_evidence(report.get("time_evidence")),
        }

    def read_user_uat_records(self) -> dict[str, Any]:
        """Read only integrity-checked user reports; this is not an A12 gate."""
        meta, rows, head = self._user_uat_verified_snapshot()
        tasks = []
        finals = []
        task_index = {}
        final_bindings = {}
        for key, kind, body, binding_hash, sequence in rows:
            if kind not in {"USER_UAT_TASK_CONFIRMATION", "USER_UAT_FINAL_ACCEPTANCE"}:
                continue
            expected_body_fields = _SESSION_REBIND_BODY_FIELDS[kind][0]
            if (
                type(body) is not dict or set(body) != expected_body_fields
                or type(body.get("binding")) is not dict
                or _digest(body["binding"]) != binding_hash
            ):
                raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
            context_status = self._user_uat_validate_binding(kind, body["binding"], meta)
            binding = body["binding"]
            report = body.get("report")
            common = {
                "record_key": key,
                "sequence": sequence,
                "attempt_id": binding["attempt_id"],
                "candidate_fingerprint": binding["candidate_fingerprint"],
                "identity_digests": {
                    name: binding[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS
                },
                **context_status,
            }
            if kind == "USER_UAT_TASK_CONFIRMATION":
                task_id = binding.get("task_id")
                if (
                    task_id not in _USER_UAT_TASK_IDS
                    or key != "user-uat-task:" + task_id + ":" + binding["attempt_id"]
                ):
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
                self._user_uat_validate_task_report(report, task_id)
                record = {
                    **common,
                    "task_id": task_id,
                    "outcome": report["outcome"],
                    "operation_receipt_ref": report["operation_receipt_ref"],
                    "operation_receipt_sha256": report["operation_receipt_sha256"],
                    "content_receipt_ref": report["content_receipt_ref"],
                    "content_receipt_sha256": report["content_receipt_sha256"],
                    "user_note": report["user_note"],
                    "time_evidence": report["time_evidence"],
                    "report_sha256": _digest(report),
                    "record_sha256": _digest(body),
                }
                identity_key = (task_id, binding["attempt_id"])
                if identity_key in task_index:
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
                task_index[identity_key] = record
                tasks.append(record)
            else:
                normalized = self._user_uat_validate_final_report(report)
                if key != "user-uat-final:" + binding["attempt_id"]:
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_RECORD_INVALID")
                final_bindings[key] = binding
                finals.append({
                    **common,
                    "decision": report["decision"],
                    "task_attempt_refs": normalized["task_attempt_refs"],
                    "technical_acceptance_sha256": report["technical_acceptance_sha256"],
                    "natural_observation_sha256": report["natural_observation_sha256"],
                    "installation_instance_fingerprint": report["installation_instance_fingerprint"],
                    "residuals": normalized["residuals"],
                    "time_evidence": normalized["time_evidence"],
                    "record_sha256": _digest(body),
                })
        for final in finals:
            final_binding = final_bindings[final["record_key"]]
            matching_reviews = [
                item for item in self.read_technical_review_records()["records"]
                if item.get("record_sha256") == final.get("technical_acceptance_sha256")
                and item.get("profile_binding_status") == final.get("profile_binding_status")
                and item.get("candidate_fingerprint") == final.get("candidate_fingerprint")
                and item.get("installation_instance_fingerprint")
                    == final.get("installation_instance_fingerprint")
                and item.get("identity_digests") == final.get("identity_digests")
                and item.get("sequence", final["sequence"]) < final["sequence"]
            ]
            if len(matching_reviews) != 1:
                raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_TECHNICAL_REFERENCE_INVALID")
            for ref in final["task_attempt_refs"]:
                task = task_index.get((ref["task_id"], ref["attempt_id"]))
                if (
                    task is None
                    or task["sequence"] >= final["sequence"]
                    or task["candidate_fingerprint"] != final["candidate_fingerprint"]
                    or task["identity_digests"] != final["identity_digests"]
                    or task["origin_profile_binding"] != final["origin_profile_binding"]
                    or task["report_sha256"] != ref["report_sha256"]
                ):
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
                if final["profile_binding_status"] == "CURRENT" and (
                    task["profile_binding_status"] != "CURRENT"
                    or final_binding.get("profile_binding") != meta["profile_binding"]
                ):
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
            if final["profile_binding_status"] == "CURRENT" and final_binding.get(
                "origin_profile_binding"
            ) != meta["profile_binding"]:
                raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
        return {
            "schema": "AQN-PAPER-USER-UAT-RECORDS/1",
            "scope": {
                "account_id": meta["account_id"],
                "session_id": meta["session_id"],
                "profile_binding": meta["profile_binding"],
                "configuration_digest": meta["configuration_digest"],
            },
            "integrity": {
                "session_chain": "VERIFIED",
                "jobs_anchor": "VERIFIED",
                "head": {"sequence": head[0], "digest": head[1]},
            },
            "assessment": "USER_REPORTED_ONLY",
            "candidate_verification": "NOT_PERFORMED_BY_SESSION_STORE",
            "task_confirmations": tasks,
            "final_acceptances": finals,
        }

    def read_technical_review_records(self) -> dict[str, Any]:
        """Read verified engineering-review records from the original Session chain."""
        meta, rows, head = self._user_uat_verified_snapshot()
        records = []
        for key, kind, body, binding_hash, sequence in rows:
            if kind != "USER_UAT_TECHNICAL_REVIEW":
                continue
            if (type(body) is not dict or set(body) != {"report", "binding"}
                    or type(body.get("binding")) is not dict
                    or _digest(body["binding"]) != binding_hash):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID")
            binding = body["binding"]
            context_status = self._user_uat_validate_binding(
                "USER_UAT_TECHNICAL_REVIEW", binding, meta,
            )
            review_record = self._user_uat_validate_technical_review_record(body["report"])
            if key != "user-uat-technical-review:" + binding["attempt_id"]:
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_RECORD_INVALID")
            review = review_record["review"]
            if (review["review_id"] != binding["attempt_id"]
                    or review["candidate"]["candidate_fingerprint_sha256"]
                        != binding["candidate_fingerprint"]
                    or review["candidate"]["installation_instance_fingerprint_sha256"]
                        != binding["installation_instance_fingerprint"]
                    or review["identity_context"].get("account_id") != binding["account_id"]
                    or review["identity_context"].get("session_id") != binding["session_id"]
                    or review["identity_context"].get("profile_binding")
                        != binding["origin_profile_binding"]
                    or any(review["identity_context"].get(name) != binding.get(name)
                           for name in _USER_UAT_IDENTITY_DIGEST_FIELDS)):
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_BINDING_MISMATCH")
            records.append({
                "record_key": key, "sequence": sequence,
                "attempt_id": binding["attempt_id"],
                "candidate_fingerprint": binding["candidate_fingerprint"],
                "installation_instance_fingerprint": binding[
                    "installation_instance_fingerprint"
                ],
                "identity_digests": {
                    name: binding[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS
                },
                **context_status,
                "source": "REVIEWER_ATTESTED",
                "conclusion": "POSITIVE_REVIEWER_ATTESTED",
                "reviewer_independence": "DECLARED_NOT_VERIFIED",
                "review_sha256": review_record["review_sha256"],
                "report_file_sha256": review_record["report_file_sha256"],
                "report_relative_path": review_record["report_relative_path"],
                "time_evidence": review_record["time_evidence"],
                "item_count": len(review["items"]),
                "p0_p1_open": 0,
                "record_sha256": _digest(body["report"]),
                "report": review_record,
            })
        return {
            "schema": "AQN-PAPER-ENGINEERING-REVIEW-RECORDS/1",
            "integrity": {
                "session_chain": "VERIFIED", "jobs_anchor": "VERIFIED",
                "head": {"sequence": head[0], "digest": head[1]},
            },
            "records": records,
        }

    def _record_user_uat_handle(self, *, key, kind, report, binding):
        with self._record_lock:
            _meta, rows, _head = self._user_uat_verified_snapshot()
            for row_key, row_kind, body, binding_hash, _sequence in rows:
                if row_key != key:
                    continue
                existing_binding = body.get("binding") if type(body) is dict else None
                expected_binding = {
                    name: value for name, value in existing_binding.items()
                    if name not in {"jobs_anchor_count", "jobs_anchor_digest"}
                } if type(existing_binding) is dict else None
                if (
                    row_kind != kind or type(body) is not dict
                    or set(body) != {"report", "binding"}
                    or body.get("report") != report
                    or expected_binding != binding
                    or _digest(existing_binding) != binding_hash
                ):
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_ATTEMPT_CONFLICT")
                return {
                    "schema": "AQN-PAPER-USER-UAT-RECORD/1",
                    "status": "USER_REPORTED",
                    "record_key": key,
                    "binding_sha256": binding_hash,
                }
            binding_hash = self._record(key, kind, {"report": report}, binding)
            return {
                "schema": "AQN-PAPER-USER-UAT-RECORD/1",
                "status": "USER_REPORTED",
                "record_key": key,
                "binding_sha256": binding_hash,
            }

    def record_user_uat_task_confirmation(
        self, *, task_id, attempt_id, candidate_fingerprint, identity_context,
        outcome, operation_receipt_ref, operation_receipt_sha256,
        content_receipt_ref, content_receipt_sha256, user_note, time_evidence,
    ) -> dict[str, str]:
        """Persist a bounded user report; this method does not authenticate its caller."""
        if type(task_id) is not str or task_id not in _USER_UAT_TASK_IDS:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_TASK_INVALID")
        attempt_id = _user_uat_require_attempt_id(attempt_id)
        candidate_fingerprint = _user_uat_require_digest(
            candidate_fingerprint, "PAPER_SESSION_USER_UAT_CANDIDATE_INVALID",
        )
        if type(outcome) is not str or outcome not in _USER_UAT_TASK_OUTCOMES:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_OUTCOME_INVALID")
        with self._record_lock:
            meta, _rows, _head = self._user_uat_verified_snapshot()
            identity = _user_uat_identity_context(
                identity_context, meta=meta,
                profile_binding=_profile_binding(self.profile_dir),
            )
            binding = self._user_uat_binding(
                identity=identity,
                candidate_fingerprint=candidate_fingerprint,
                attempt_id=attempt_id,
                task_id=task_id,
            )
            report = {
                "schema": "AQN-PAPER-USER-UAT-TASK-REPORT/1",
                "outcome": outcome,
                "operation_receipt_ref": _user_uat_require_receipt_ref(
                    operation_receipt_ref,
                    "PAPER_SESSION_USER_UAT_RECEIPT_INVALID",
                ),
                "operation_receipt_sha256": _user_uat_require_digest(
                    operation_receipt_sha256,
                    "PAPER_SESSION_USER_UAT_RECEIPT_INVALID",
                ),
                "content_receipt_ref": content_receipt_ref,
                "content_receipt_sha256": content_receipt_sha256,
                "user_note": user_note,
                "time_evidence": _user_uat_time_evidence(time_evidence),
            }
            self._user_uat_validate_task_report(report, task_id)
            key = "user-uat-task:" + task_id + ":" + attempt_id
            return self._record_user_uat_handle(
                key=key, kind="USER_UAT_TASK_CONFIRMATION",
                report=report, binding=binding,
            )

    def record_user_uat_technical_review(
        self, *, review_report, review_sha256, report_file_sha256,
        report_relative_path, candidate_fingerprint,
        installation_instance_fingerprint, identity_context, time_evidence,
    ) -> dict[str, str]:
        """Persist a reviewer-attested report in the original Session chain."""
        review = self.validate_technical_review_report(review_report)
        candidate_fingerprint = _user_uat_require_digest(
            candidate_fingerprint, "PAPER_SESSION_TECHNICAL_REVIEW_CANDIDATE_INVALID",
        )
        installation_instance_fingerprint = _user_uat_require_digest(
            installation_instance_fingerprint,
            "PAPER_SESSION_TECHNICAL_REVIEW_CANDIDATE_INVALID",
        )
        review_sha256 = _user_uat_require_digest(
            review_sha256, "PAPER_SESSION_TECHNICAL_REVIEW_DIGEST_INVALID",
        )
        if (_digest(review) != review_sha256
                or review["candidate"]["candidate_fingerprint_sha256"] != candidate_fingerprint
                or review["candidate"]["installation_instance_fingerprint_sha256"]
                    != installation_instance_fingerprint):
            raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_BINDING_MISMATCH")
        normalized_time = _user_uat_time_evidence(time_evidence)
        record_report = self._user_uat_validate_technical_review_record({
            "schema": _USER_UAT_TECHNICAL_REVIEW_RECORD_SCHEMA,
            "source": "REVIEWER_ATTESTED", "review": review,
            "review_sha256": review_sha256,
            "report_file_sha256": report_file_sha256,
            "report_relative_path": report_relative_path,
            "time_evidence": normalized_time,
        })
        with self._record_lock:
            meta, rows, _head = self._user_uat_verified_snapshot()
            identity = _user_uat_identity_context(
                identity_context, meta=meta,
                profile_binding=_profile_binding(self.profile_dir),
            )
            expected_review_identity = {
                "schema": "AQN-PAPER-USER-UAT-IDENTITY/1", **identity,
            }
            if review["identity_context"] != expected_review_identity:
                raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_IDENTITY_MISMATCH")
            binding = {
                "session_id": identity["session_id"],
                "profile_binding": identity["profile_binding"],
                "origin_profile_binding": identity["profile_binding"],
                "account_id": identity["account_id"], "mode": "PAPER",
                "candidate_fingerprint": candidate_fingerprint,
                "installation_instance_fingerprint": installation_instance_fingerprint,
                "attempt_id": review["review_id"],
                **{name: identity[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS},
            }
            key = "user-uat-technical-review:" + review["review_id"]
            for row_key, row_kind, body, binding_hash, _sequence in rows:
                if row_key != key:
                    continue
                existing_binding = body.get("binding") if type(body) is dict else None
                expected_binding = {
                    name: value for name, value in existing_binding.items()
                    if name not in {"jobs_anchor_count", "jobs_anchor_digest"}
                } if type(existing_binding) is dict else None
                if (row_kind != "USER_UAT_TECHNICAL_REVIEW"
                        or type(body) is not dict
                        or type(body.get("report")) is not dict
                        or body["report"].get("review") != review
                        or expected_binding != binding or _digest(existing_binding) != binding_hash):
                    raise PaperSessionError("PAPER_SESSION_TECHNICAL_REVIEW_ID_CONFLICT")
                return {
                    "schema": "AQN-PAPER-ENGINEERING-REVIEW-RECEIPT/1",
                    "status": "RECORDED", "record_key": key,
                    "technical_acceptance_sha256": _digest(body["report"]),
                }
            binding_hash = self._record(
                key, "USER_UAT_TECHNICAL_REVIEW",
                {"report": record_report}, binding,
            )
            return {
                "schema": "AQN-PAPER-ENGINEERING-REVIEW-RECEIPT/1",
                "status": "RECORDED", "record_key": key,
                "binding_sha256": binding_hash,
                "technical_acceptance_sha256": _digest(record_report),
            }

    def record_user_uat_final_acceptance(
        self, *, attempt_id, candidate_fingerprint, identity_context,
        installation_instance_fingerprint,
        task_attempt_refs, technical_acceptance_sha256,
        natural_observation_sha256, residuals, decision, time_evidence,
    ) -> dict[str, str]:
        """Persist a user decision report without granting A12 or Paper authority."""
        attempt_id = _user_uat_require_attempt_id(attempt_id)
        candidate_fingerprint = _user_uat_require_digest(
            candidate_fingerprint, "PAPER_SESSION_USER_UAT_CANDIDATE_INVALID",
        )
        installation_instance_fingerprint = _user_uat_require_digest(
            installation_instance_fingerprint,
            "PAPER_SESSION_USER_UAT_CANDIDATE_INVALID",
        )
        if type(decision) is not str or decision not in _USER_UAT_FINAL_DECISIONS:
            raise PaperSessionError("PAPER_SESSION_USER_UAT_DECISION_INVALID")
        with self._record_lock:
            meta, _rows, _head = self._user_uat_verified_snapshot()
            identity = _user_uat_identity_context(
                identity_context, meta=meta,
                profile_binding=_profile_binding(self.profile_dir),
            )
            technical_acceptance_sha256 = _user_uat_require_digest(
                technical_acceptance_sha256,
                "PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID",
            )
            natural_observation_sha256 = _user_uat_require_digest(
                natural_observation_sha256,
                "PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID",
            )
            matching_reviews = [
                item for item in self.read_technical_review_records()["records"]
                if item.get("record_sha256") == technical_acceptance_sha256
                and item.get("profile_binding_status") == "CURRENT"
                and item.get("candidate_fingerprint") == candidate_fingerprint
                and item.get("installation_instance_fingerprint")
                    == installation_instance_fingerprint
                and item.get("identity_digests") == {
                    name: identity[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS
                }
            ]
            if len(matching_reviews) != 1:
                raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_TECHNICAL_REFERENCE_INVALID")
            binding = self._user_uat_binding(
                identity=identity, candidate_fingerprint=candidate_fingerprint,
                attempt_id=attempt_id,
            )
            report = {
                "schema": "AQN-PAPER-USER-UAT-FINAL-REPORT/1",
                "task_attempt_refs": task_attempt_refs,
                "technical_acceptance_sha256": technical_acceptance_sha256,
                "natural_observation_sha256": natural_observation_sha256,
                "installation_instance_fingerprint": installation_instance_fingerprint,
                "residuals": residuals,
                "decision": decision,
                "time_evidence": time_evidence,
            }
            normalized = self._user_uat_validate_final_report(report)
            report["task_attempt_refs"] = normalized["task_attempt_refs"]
            report["residuals"] = normalized["residuals"]
            report["time_evidence"] = normalized["time_evidence"]
            observed = self.read_user_uat_records()
            by_ref = {
                (item["task_id"], item["attempt_id"]): item
                for item in observed["task_confirmations"]
            }
            for ref in normalized["task_attempt_refs"]:
                task = by_ref.get((ref["task_id"], ref["attempt_id"]))
                if (
                    task is None
                    or task["profile_binding_status"] != "CURRENT"
                    or task["candidate_fingerprint"] != candidate_fingerprint
                    or task["identity_digests"] != {
                        name: identity[name] for name in _USER_UAT_IDENTITY_DIGEST_FIELDS
                    }
                    or task["report_sha256"] != ref["report_sha256"]
                ):
                    raise PaperSessionError("PAPER_SESSION_USER_UAT_FINAL_REFERENCES_INVALID")
            key = "user-uat-final:" + attempt_id
            return self._record_user_uat_handle(
                key=key, kind="USER_UAT_FINAL_ACCEPTANCE",
                report=report, binding=binding,
            )

    def repair_interrupted_jobs_anchor(
        self, *, ledger_state: dict, strategy_version: str, jobs_path: Path, coordinator=None,
    ) -> dict:
        """Repair a narrowly proven trailing handle before its jobs pointer.

        Close children retain the exact jobs-head/current-receipt check.
        Attribution PREPARED/FINAL handles require their exact before-state or
        committed maintenance receipt and current financial anchor. Only these
        two kinds may retain a verified jobs prefix after a concurrent plan was
        appended. The session must remain exactly one event ahead; no plan is
        promoted to a completed financial command.
        """
        self._profile_lease.assert_owner()
        meta, rows, session_head, previous_head = self._read_verified()
        if (
            session_head[0] != previous_head[0] + 1
            or not rows
            or meta["schema"] != self.SCHEMA
            or meta["profile_binding"] != _profile_binding(self.profile_dir)
            or meta["account_id"] != ledger_state.get("account_id")
            or meta["mode"] != "PAPER"
            or meta["strategy_version"] != strategy_version
            or meta["configuration_digest"] != self._configuration_digest
            or meta["ledger_binding_hash"] != _ledger_binding(ledger_state)
            or meta["broker_capability"] is not False
            or meta["live_capability"] is not False
        ):
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
        try:
            jobs_file = str(jobs_path.resolve().relative_to(self.profile_dir))
        except ValueError as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH") from exc
        key, kind, body, binding_hash, seq = max(rows, key=lambda row: row[4])
        binding = body.get("binding") if type(body) is dict else None
        receipt = body.get("receipt") if type(body) is dict else None
        expected_jobs = (
            binding.get("jobs_anchor_count"), binding.get("jobs_anchor_digest")
        ) if type(binding) is dict else (None, None)
        attribution = kind in {"ROUND_ATTRIBUTION_PREPARED", "ROUND_ATTRIBUTION"}
        if (
            jobs_file != meta["jobs_file"]
            or seq != session_head[0]
            or type(binding) is not dict
            or _digest(binding) != binding_hash
            or type(expected_jobs[0]) is not int
            or not isinstance(expected_jobs[1], str)
            or (not attribution and (
                kind != "CONTROL" or not key.startswith("control:MANUAL_ORDER:close-available:")
                or binding.get("action") != "MANUAL_ORDER"
                or key != "control:MANUAL_ORDER:" + str(binding.get("control_key"))
                or type(receipt) is not dict or binding.get("receipt_hash") != _digest(receipt)
                or receipt.get("version") != binding.get("ledger_version")
                or binding.get("ledger_version") != ledger_state.get("version")
                or binding.get("ledger_state_hash") != _digest(anchor_state(ledger_state))
                or binding.get("new_enabled") is not True))
        ):
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
        if attribution:
            from aq_next.execution.round_attribution import validate_attribution_handle
            if coordinator is None or coordinator.jobs_path.resolve() != jobs_path.resolve():
                raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
            prepared = (max((row for row in rows if row[0] == "round-attribution-prepared:" + binding["command_key"]),
                            key=lambda row: row[4], default=None) if kind == "ROUND_ATTRIBUTION" else None)
            validate_attribution_handle((key, kind, body, binding_hash, seq), meta, prepared=prepared)
            current = coordinator.ledger.snapshot()
            if (current != ledger_state or current.get("hard_lock") or current.get("timing_pending")):
                raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
            if kind == "ROUND_ATTRIBUTION_PREPARED":
                if (current["version"] != binding["expected_version"]
                        or _digest(anchor_state(current)) != binding["before_state_hash"]
                        or coordinator.ledger.command_receipt(binding["command_key"])["status"] != "ABSENT"
                        or current["orders"][binding["order_id"]].get("historical_round_attribution") is not None):
                    raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
            else:
                proof = coordinator.reconcile_round_attribution(binding["command_key"])
                if (proof["proof"] != prepared[2]["proof"] or proof["receipt"] != receipt
                        or proof["expected_version"] != binding["expected_version"]
                        or binding["ledger_version"] != current["version"]
                        or binding["ledger_state_hash"] != proof["ledger_state_hash"]
                        or binding["ledger_state_hash"] != _digest(anchor_state(current))):
                    raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
        assert_sqlite_owned_paths(jobs_path, allow_missing=False)
        try:
            with self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(jobs_path, timeout=5, isolation_level=None)) as db:
                db.execute("BEGIN IMMEDIATE")
                jobs_count, jobs_digest, digests = self._verify_jobs_db(db)
                row = db.execute(
                    "SELECT token,session_seq,session_digest,jobs_count,jobs_digest "
                    "FROM paper_session_binding WHERE id=1"
                ).fetchone()
                if (
                    row is None
                    or db.execute("SELECT COUNT(*) FROM paper_session_binding").fetchone()[0] != 1
                    or row[:3] != (meta["jobs_binding_token"], previous_head[0], previous_head[1])
                    or (digests.get(expected_jobs[0]) != expected_jobs[1] if attribution
                        else (jobs_count, jobs_digest) != expected_jobs)
                    or type(row[3]) is not int
                    or row[3] < 0
                    or row[3] > jobs_count
                    or digests.get(row[3]) != row[4]
                ):
                    raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
                db.execute(
                    "UPDATE paper_session_binding SET session_seq=?,session_digest=?,"
                    "jobs_count=?,jobs_digest=? WHERE id=1",
                    (session_head[0], session_head[1], *expected_jobs),
                )
                db.commit()
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error) as exc:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH") from exc
        return self.verify_context(
            ledger_state=ledger_state, strategy_version=strategy_version, jobs_path=jobs_path,
        )

    def _update_jobs_anchor(self, previous_head: tuple[int, str], new_head: tuple[int, str]) -> None:
        self._profile_lease.assert_owner()
        self._jobs_path = self._profile_lease.assert_store_path(self._jobs_path)
        assert_sqlite_owned_paths(self._jobs_path, allow_missing=False)
        with self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope(), closing(sqlite3.connect(self._jobs_path, timeout=5, isolation_level=None)) as db:
            db.execute("BEGIN IMMEDIATE")
            try:
                jobs_count, jobs_digest, digests = self._verify_jobs_db(db)
                expected_jobs = getattr(self, "_anchor_update_expected", None)
                prefix = getattr(self, "_anchor_update_allow_prefix", False)
                row = db.execute(
                    "SELECT token,session_seq,session_digest,jobs_count,jobs_digest "
                    "FROM paper_session_binding WHERE id=1"
                ).fetchone()
                if (
                    row is None or row[0] != self._metadata["jobs_binding_token"]
                    or (row[1], row[2]) not in {previous_head, new_head}
                    or type(row[3]) is not int or digests.get(row[3]) != row[4]
                    or expected_jobs is None
                    or (digests.get(expected_jobs[0]) != expected_jobs[1] if prefix
                        else (jobs_count, jobs_digest) != expected_jobs)
                ):
                    raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
                db.execute(
                    "UPDATE paper_session_binding SET session_seq=?,session_digest=?,jobs_count=?,jobs_digest=? WHERE id=1",
                    (new_head[0], new_head[1], *expected_jobs),
                )
                db.commit()
            except BaseException:
                db.rollback()
                raise

    def record_research(
        self, result, *, snapshot_cutoff: str, snapshot_id: str,
        snapshot_revision_id: str, result_fingerprint: str,
    ) -> str:
        meta = self.verify_context(
            ledger_state=self._ledger_state,
            strategy_version=result.task.strategy_version,
            jobs_path=self._jobs_path,
        )
        from aq_next.runtime import research_result_payload

        body = {"result": research_result_payload(result), "result_fingerprint": result_fingerprint}
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": result.mode,
            "snapshot_ref": result.provenance.snapshot_ref,
            "snapshot_content_hash": result.provenance.snapshot_content_hash,
            "snapshot_id": snapshot_id, "snapshot_revision_id": snapshot_revision_id,
            "snapshot_cutoff": snapshot_cutoff, "snapshot_origin": result.provenance.data_origin,
            "strategy_version": result.task.strategy_version, "ledger_version": result.ledger_version,
            "result_id": result.result_id, "result_fingerprint": result_fingerprint,
        }
        activation_binding = getattr(result, "preset_activation_binding", None)
        if activation_binding is not None:
            from aq_next.runtime import _validate_preset_activation_binding
            try:
                activation_binding = _validate_preset_activation_binding(
                    activation_binding, task_key=result.task.task_id,
                )
            except Exception as exc:
                raise PaperSessionError("PAPER_SESSION_RESEARCH_ACTIVATION_BINDING_INVALID") from exc
            binding["preset_activation_binding"] = activation_binding
        team_run_id = getattr(result, "team_run_id", None)
        team_binding_hash = getattr(result, "team_binding_hash", None)
        if (team_run_id is None) != (team_binding_hash is None):
            raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
        if team_run_id is not None:
            if (getattr(result.task, "decision_schema_version", 1) != 2
                    or not isinstance(team_run_id, str) or not team_run_id
                    or not isinstance(team_binding_hash, str)
                    or len(team_binding_hash) != 64
                    or any(char not in "0123456789abcdef" for char in team_binding_hash)
                    or body["result"].get("team_run_id") != team_run_id
                    or body["result"].get("team_binding_hash") != team_binding_hash):
                raise PaperSessionError("PAPER_SESSION_RESEARCH_TEAM_REFERENCE_INVALID")
            binding["team_run_id"] = team_run_id
            binding["team_binding_hash"] = team_binding_hash
        return self._record("research:" + result.result_id, "RESEARCH", body, binding)

    def record_acceptance(self, *, result, instrument_id: str, target_date: str, policy_id: str,
                          calendar_id: str, acceptance_request: str, expected_version: int,
                          command_version: int | None, receipt: dict,
                          ledger_state: dict | None, sizing: dict | None = None) -> str:
        meta, rows, _head, _previous_head = self._read_verified()
        research = next((row for row in rows if row[0] == "research:" + result.result_id), None)
        prepared = next((row for row in rows if row[0] == "acceptance-prepared:" + result.result_id + ":" + instrument_id), None)
        if research is None:
            raise PaperSessionError("PAPER_SESSION_RESEARCH_HANDLE_MISSING")
        if prepared is None:
            raise PaperSessionError("PAPER_SESSION_ACCEPTANCE_PREPARED_MISSING")
        if sizing is not None and type(sizing) is not dict:
            raise PaperSessionError("PAPER_SESSION_ACCEPTANCE_SIZING_INVALID")
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": "PAPER", "result_id": result.result_id,
            "research_binding_hash": research[3], "instrument_id": instrument_id,
            "prepared_binding_hash": prepared[3],
            "target_date": target_date, "policy_id": policy_id, "calendar_id": calendar_id,
            "acceptance_request": acceptance_request, "expected_version": expected_version,
            "command_version": command_version, "receipt_hash": _digest(receipt),
            "ledger_state_hash": _digest(anchor_state(ledger_state)) if ledger_state is not None else None,
        }
        body = {"receipt": receipt}
        if sizing is not None:
            body["sizing"] = sizing
            binding["sizing_hash"] = _digest(sizing)
        key = "acceptance:" + result.result_id + ":" + instrument_id
        return self._record(key, "ACCEPTANCE", body, binding)

    def record_acceptance_prepared(
        self, *, result, instrument_id: str, target_date: str, policy_id: str,
        calendar_id: str, acceptance_request: str, expected_version: int,
    ) -> str:
        meta, rows, _head, _previous_head = self._read_verified()
        research = next((row for row in rows if row[0] == "research:" + result.result_id), None)
        if research is None:
            raise PaperSessionError("PAPER_SESSION_RESEARCH_HANDLE_MISSING")
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": "PAPER", "result_id": result.result_id,
            "research_binding_hash": research[3], "instrument_id": instrument_id,
            "target_date": target_date, "policy_id": policy_id, "calendar_id": calendar_id,
            "acceptance_request": acceptance_request, "expected_version": expected_version,
        }
        key = "acceptance-prepared:" + result.result_id + ":" + instrument_id
        return self._record(key, "ACCEPTANCE_PREPARED", {}, binding)

    def _existing_handle(self, key: str) -> str | None:
        """Return the persisted handle hash for ``key``, or ``None`` if absent.

        A strictly read-only lookup used only to recognise an idempotent replay
        at the ``record_control`` entry point.  It reuses the same verified read
        snapshot (``_read_verified`` -> ``_verify_db``) as every other lookup,
        so it cannot weaken ``_record``'s byte-level comparison or disturb the
        anchor chain.
        """
        self._profile_lease.assert_owner()
        _meta, rows, _head, _previous_head = self._read_verified()
        for row_key, _kind, _body, handle_hash, _seq in rows:
            if row_key == key:
                return handle_hash
        return None

    def record_control(self, *, action: str, control_key: str, receipt: dict, ledger_state: dict) -> str:
        key = "control:" + action + ":" + control_key
        # Idempotent replay: the command is already durably recorded.  A later
        # control may have advanced the ledger version since, so the binding is
        # deliberately *not* recomputed here: replaying an idempotent command is
        # not a conflict.  The key already encodes both action and control_key,
        # so an existing key guarantees an identical command identity.  A
        # pending anchor repair is left to the strict ``_record`` path below so
        # its jobs anchor is still reconciled.
        if key not in self._pending_anchor_repairs:
            existing = self._existing_handle(key)
            if existing is not None:
                if action == "BIND_EXECUTION_POLICY":
                    self._refresh_ledger_binding(ledger_state)
                return existing
        meta = (
            self._metadata
            if key in self._pending_anchor_repairs
            else self.verify_context(
                ledger_state=self._ledger_state,
                strategy_version=self._strategy_version,
                jobs_path=self._jobs_path,
            )
        )
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": "PAPER", "action": action,
            "control_key": control_key, "ledger_version": ledger_state["version"],
            "new_enabled": ledger_state["new_enabled"], "receipt_hash": _digest(receipt),
            "ledger_state_hash": _digest(anchor_state(ledger_state)),
        }
        handle = self._record(key, "CONTROL", {"receipt": receipt}, binding)
        if action == "BIND_EXECUTION_POLICY":
            self._refresh_ledger_binding(ledger_state)
        return handle

    def record_close_available_plan(
        self, *, command_key: str, plan: dict, ledger_state: dict,
    ) -> str:
        """Persist the immutable lot-bound plan before its first SELL command."""
        if not isinstance(command_key, str) or not command_key or type(plan) is not dict:
            raise PaperSessionError("PAPER_SESSION_CLOSE_PLAN_INVALID")
        meta = self.verify_context(
            ledger_state=self._ledger_state,
            strategy_version=self._strategy_version,
            jobs_path=self._jobs_path,
        )
        if (
            plan.get("schema") != "AQN-CLOSE-AVAILABLE/1"
            or plan.get("command_key") != command_key
            or plan.get("account_id") != ledger_state.get("account_id")
            or plan.get("initial_ledger_version") != ledger_state.get("version")
        ):
            raise PaperSessionError("PAPER_SESSION_CLOSE_PLAN_INVALID")
        binding = {
            "session_id": meta["session_id"],
            "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"],
            "mode": "PAPER",
            "command_key": command_key,
            "plan_hash": _digest(plan),
            "initial_ledger_version": ledger_state["version"],
            "initial_ledger_state_hash": _digest(anchor_state(ledger_state)),
        }
        return self._record(
            "close-available-plan:" + command_key,
            "CLOSE_AVAILABLE_PLAN",
            {"plan": plan},
            binding,
        )

    def _close_plan_page_metadata(self, db) -> dict:
        # This reader deliberately does not invoke quick_check/_verify_db:
        # those traverse the entire store. The page verifies its own bounded
        # reverse chain segment against the original cross-store head anchor.
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' "
            "AND name NOT LIKE 'sqlite_%' LIMIT 4"
        )}
        if tables != {"metadata", "handles", "handle_events"}:
            raise PaperSessionError("PAPER_SESSION_SCHEMA_INVALID")
        rows = db.execute("SELECT id,body FROM metadata LIMIT 2").fetchall()
        if len(rows) != 1 or rows[0][0] != 1:
            raise PaperSessionError("PAPER_SESSION_METADATA_INVALID")
        try:
            meta = json.loads(rows[0][1])
            fields = {
                "schema", "session_id", "profile_binding", "account_id", "mode",
                "strategy_version", "ledger_binding_hash", "jobs_file", "jobs_binding_token",
                "configuration_digest", "initial_ledger_version", "initial_ledger_state_hash",
                "broker_capability", "live_capability", "binding_hash",
            }
            if type(meta) is not dict or set(meta) not in (fields, fields | {"owner_path_rebindings"}):
                raise ValueError("invalid metadata fields")
            if "owner_path_rebindings" in meta:
                _session_validate_owner_rebinding_history(meta)
            if meta["binding_hash"] != _digest({key: value for key, value in meta.items() if key != "binding_hash"}):
                raise ValueError("invalid metadata digest")
            if any(type(meta[name]) is not str or not meta[name] for name in (
                "session_id", "account_id", "jobs_file", "jobs_binding_token",
            )):
                raise ValueError("invalid metadata identity")
        except (ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_METADATA_INVALID") from exc
        if (
            meta["schema"] != self.SCHEMA
            or meta["profile_binding"] != _profile_binding(self.profile_dir)
            or meta["configuration_digest"] != self._configuration_digest
            or meta["mode"] != "PAPER"
            or meta["broker_capability"] is not False
            or meta["live_capability"] is not False
        ):
            raise PaperSessionError("PAPER_SESSION_BINDING_MISMATCH")
        return meta

    @staticmethod
    def _close_plan_page_event(row, *, expected_sequence: int, expected_digest: str) -> None:
        if (
            row is None or type(row[0]) is not int or row[0] != expected_sequence
            or any(type(value) is not str for value in row[1:])
            or row[6] != expected_digest or _digest(list(row[:6])) != row[6]
            or (row[0] == 1 and row[5] != "GENESIS")
        ):
            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")

    @staticmethod
    def _close_plan_page_job_anchor(db, sequence: int) -> str:
        if type(sequence) is not int or sequence < 1:
            raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
        row = db.execute(
            "SELECT seq,key,input,plan,previous,digest FROM job_events WHERE seq=?", (sequence,),
        ).fetchone()
        if row is None or _digest(list(row[:5])) != row[5]:
            raise PaperSessionError("PAPER_SESSION_JOBS_INTEGRITY_FAILURE")
        actual = db.execute("SELECT input,plan FROM jobs WHERE key=?", (row[1],)).fetchone()
        if actual != row[2:4]:
            raise PaperSessionError("PAPER_SESSION_JOBS_INTEGRITY_FAILURE")
        return row[5]

    def list_close_available_plans(self, *, cursor=None, limit=20) -> dict:
        """Read a fixed-cut directory, verifying at most 256 original events.

        The signed cursor continues the already verified reverse chain from
        its original head. A page can be empty and still have a next cursor;
        unread segments are not represented as a complete-history audit.
        This is a plan directory, never current order or financial authority.
        """
        if type(limit) is not int or not 1 <= limit <= 50:
            raise PaperSessionError("PAPER_SESSION_CLOSE_PAGE_LIMIT_INVALID")
        if cursor is not None and (type(cursor) is not str or not cursor or len(cursor) > 4096):
            raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
        try:
            with self._profile_lease.operation(), self._record_lock, self._profile_lease.sqlite_connection_scope(), closing(self._connect()) as db:
                db.execute("BEGIN")
                meta = self._close_plan_page_metadata(db)
                head_row = db.execute(
                    "SELECT seq,key,kind,body,binding_hash,previous,digest "
                    "FROM handle_events ORDER BY seq DESC LIMIT 1"
                ).fetchone()
                head = (head_row[0], head_row[6]) if head_row else (0, "GENESIS")
                if head_row:
                    if type(head[0]) is not int or head[0] < 1:
                        raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                    self._close_plan_page_event(head_row, expected_sequence=head[0], expected_digest=head[1])
                elif db.execute("SELECT key FROM handles LIMIT 1").fetchone() is not None:
                    raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                jobs_path = self._profile_lease.assert_store_path(self.profile_dir / meta["jobs_file"])
                assert_sqlite_owned_paths(jobs_path, allow_missing=False)
                uri = jobs_path.resolve(strict=True).as_uri() + "?mode=ro"
                with closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as jobs:
                    jobs.execute("PRAGMA query_only=ON")
                    jobs.execute("BEGIN")
                    anchors = jobs.execute(
                        "SELECT id,token,session_seq,session_digest,jobs_count,jobs_digest "
                        "FROM paper_session_binding LIMIT 2"
                    ).fetchall()
                    if (len(anchors) != 1 or anchors[0][:4] != (1, meta["jobs_binding_token"], *head)):
                        raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
                    anchor = anchors[0]
                    if self._close_plan_page_job_anchor(jobs, anchor[4]) != anchor[5]:
                        raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
                    context = {
                        "schema": _CLOSE_PLAN_CURSOR_SCHEMA,
                        "metadata_binding_hash": meta["binding_hash"],
                        "account_id": meta["account_id"], "session_id": meta["session_id"],
                        "profile_binding": meta["profile_binding"],
                    }
                    if cursor is None:
                        through = {"sequence": head[0], "digest": head[1]}
                        before, expected = head[0] + 1, head[1]
                    else:
                        value = _close_plan_cursor_decode(cursor, meta["jobs_binding_token"])
                        if set(value) != set(context) | {"through", "before_sequence", "expected_digest"} or any(
                            value.get(key) != item for key, item in context.items()
                        ):
                            raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
                        through = value["through"]
                        before, expected = value["before_sequence"], value["expected_digest"]
                        if (
                            type(through) is not dict or set(through) != {"sequence", "digest"}
                            or type(through["sequence"]) is not int or not 1 <= through["sequence"] <= head[0]
                            or type(before) is not int or not 1 < before <= through["sequence"]
                            or type(expected) is not str or len(expected) != 64
                        ):
                            raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
                        cut_row = db.execute(
                            "SELECT seq,key,kind,body,binding_hash,previous,digest "
                            "FROM handle_events WHERE seq=?", (through["sequence"],),
                        ).fetchone()
                        self._close_plan_page_event(cut_row, expected_sequence=through["sequence"], expected_digest=through["digest"])
                    rows = db.execute(
                        "SELECT seq,key,kind,body,binding_hash,previous,digest FROM handle_events "
                        "WHERE seq>=? AND seq<? ORDER BY seq DESC LIMIT ?",
                        (max(1, before - _CLOSE_PLAN_SCAN_LIMIT), before, _CLOSE_PLAN_SCAN_LIMIT),
                    ).fetchall()
                    items, scanned = [], 0
                    for row in rows:
                        self._close_plan_page_event(row, expected_sequence=before - 1, expected_digest=expected)
                        sequence, key, kind, encoded, binding_hash, prior, _event_hash = row
                        actual = db.execute("SELECT kind,body,binding_hash FROM handles WHERE key=?", (key,)).fetchone()
                        before, expected = sequence, prior
                        scanned += 1
                        is_plan = kind == "CLOSE_AVAILABLE_PLAN" or key.startswith("close-available-plan:")
                        if not is_plan:
                            if actual != row[2:5]:
                                raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                            continue
                        command_key = key.removeprefix("close-available-plan:") if key.startswith("close-available-plan:") else None
                        item = {"sequence": sequence, "command_key": command_key,
                                "record_status": "CORRUPT", "error_code": "PAPER_SESSION_CLOSE_PLAN_INVALID"}
                        try:
                            body = json.loads(encoded)
                            plan, binding = body["plan"], body["binding"]
                            if (
                                actual != row[2:5] or kind != "CLOSE_AVAILABLE_PLAN" or not command_key
                                or type(body) is not dict or set(body) != {"plan", "binding"}
                                or type(plan) is not dict or type(binding) is not dict
                                or frozenset(binding) not in _SESSION_REBIND_BINDING_FIELDS["CLOSE_AVAILABLE_PLAN"]
                                or _digest(binding) != binding_hash or binding.get("plan_hash") != _digest(plan)
                                or binding.get("command_key") != command_key
                                or any(binding.get(name) != meta[name] for name in ("session_id", "profile_binding", "account_id", "mode"))
                                or plan.get("schema") != "AQN-CLOSE-AVAILABLE/1"
                                or plan.get("command_key") != command_key or plan.get("account_id") != meta["account_id"]
                                or plan.get("initial_ledger_version") != binding.get("initial_ledger_version")
                                or type(binding.get("jobs_anchor_count")) is not int
                                or not 1 <= binding["jobs_anchor_count"] <= anchor[4]
                            ):
                                raise ValueError("invalid close plan")
                            if self._close_plan_page_job_anchor(jobs, binding["jobs_anchor_count"]) != binding.get("jobs_anchor_digest"):
                                raise ValueError("invalid close plan jobs anchor")
                            item = {"sequence": sequence, "command_key": command_key,
                                    "record_status": "VALID", "plan": plan}
                        except (ValueError, TypeError, KeyError):
                            pass
                        items.append(item)
                        if len(items) == limit:
                            break
                    if (before > 1 and scanned == len(rows) and len(rows) < _CLOSE_PLAN_SCAN_LIMIT) or (before == 1 and expected != "GENESIS"):
                        raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                    next_cursor = None
                    if before > 1:
                        next_cursor = _close_plan_cursor_encode({
                            **context, "through": through, "before_sequence": before,
                            "expected_digest": expected,
                        }, meta["jobs_binding_token"])
                    jobs.commit()
                db.commit()
                return {"schema": _CLOSE_PLAN_PAGE_SCHEMA, "account_id": meta["account_id"],
                        "session_id": meta["session_id"], "through": through, "items": items,
                        "next_cursor": next_cursor, "limit": limit, "scanned_count": scanned,
                        "scan_limit": _CLOSE_PLAN_SCAN_LIMIT}
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_UNAVAILABLE") from exc

    @classmethod
    def list_archived_close_available_plans(
        cls, *, profile_lease: ProfileLease, account_id: str, archive_path: Path,
        cursor=None, limit=20, expected_file_identity=None, archive_directory_identity=None,
    ) -> dict:
        """Read an original archive without conferring current authority.

        The service caller owns archive discovery and authenticates the path,
        including unresolved renamed SQLite sidecars from reassembly. This
        reader additionally rejects ordinary sidecars, pins file identity and
        checks metadata plus a bounded local chain segment. No current jobs
        pointer can authenticate a superseded Session's historical head.
        """
        if type(profile_lease) is not ProfileLease or type(account_id) is not str or not account_id:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_BINDING_INVALID")
        if type(limit) is not int or not 1 <= limit <= 50:
            raise PaperSessionError("PAPER_SESSION_CLOSE_PAGE_LIMIT_INVALID")
        if cursor is not None and (type(cursor) is not str or not cursor or len(cursor) > 4096):
            raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
        if expected_file_identity is not None and (
            type(expected_file_identity) not in (tuple, list) or len(expected_file_identity) != 5
            or any(type(value) is not int for value in expected_file_identity)
        ):
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_INVALID")
        try:
            with profile_lease.operation(), profile_lease.sqlite_connection_scope():
                directory_identity = _archived_close_plan_directory_identity(archive_path, archive_directory_identity)
                path, identity = _archived_close_plan_file_identity(profile_lease, archive_path)
                if expected_file_identity is not None and tuple(expected_file_identity) != identity:
                    raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED")
                try:
                    # Immutable mode prevents SQLite from creating sidecars or
                    # attempting journal recovery for this isolated archive.
                    with _archived_close_plan_connection(path) as db:
                        db.execute("BEGIN")
                        meta = _archived_close_plan_metadata(db, account_id=account_id)
                        head_row = db.execute(
                            "SELECT seq,key,kind,body,binding_hash,previous,digest "
                            "FROM handle_events ORDER BY seq DESC LIMIT 1"
                        ).fetchone()
                        head = (head_row[0], head_row[6]) if head_row else (0, "GENESIS")
                        if head_row:
                            if type(head[0]) is not int or head[0] < 1:
                                raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                            cls._close_plan_page_event(head_row, expected_sequence=head[0], expected_digest=head[1])
                        elif db.execute("SELECT key FROM handles LIMIT 1").fetchone() is not None:
                            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                        through = {"sequence": head[0], "digest": head[1]}
                        context = {
                            "schema": _ARCHIVE_CLOSE_PLAN_CURSOR_SCHEMA,
                            "metadata_binding_hash": meta["binding_hash"],
                            "account_id": account_id, "session_id": meta["session_id"],
                            "profile_binding": meta["profile_binding"],
                            "reader_profile_binding": _profile_binding(profile_lease.profile_root),
                            "archive_path_digest": hashlib.sha256(os.path.normcase(str(path)).encode("utf-8")).hexdigest(),
                            "file_identity": list(identity), "through": through,
                        }
                        if cursor is None:
                            before, expected = head[0] + 1, head[1]
                        else:
                            value = _close_plan_cursor_decode(cursor, meta["jobs_binding_token"])
                            if set(value) != set(context) | {"before_sequence", "expected_digest"} or any(
                                value.get(key) != item for key, item in context.items()
                            ):
                                raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
                            before, expected = value["before_sequence"], value["expected_digest"]
                            if (type(before) is not int or not 1 < before <= head[0]
                                    or type(expected) is not str or len(expected) != 64):
                                raise PaperSessionError("PAPER_SESSION_CLOSE_CURSOR_INVALID")
                        rows = db.execute(
                            "SELECT seq,key,kind,body,binding_hash,previous,digest FROM handle_events "
                            "WHERE seq>=? AND seq<? ORDER BY seq DESC LIMIT ?",
                            (max(1, before - _ARCHIVE_CLOSE_PLAN_SCAN_LIMIT), before, _ARCHIVE_CLOSE_PLAN_SCAN_LIMIT),
                        ).fetchall()
                        items, scanned = [], 0
                        for row in rows:
                            cls._close_plan_page_event(row, expected_sequence=before - 1, expected_digest=expected)
                            sequence, key, kind, encoded, binding_hash, prior, _event_hash = row
                            actual = db.execute("SELECT kind,body,binding_hash FROM handles WHERE key=?", (key,)).fetchone()
                            before, expected = sequence, prior
                            scanned += 1
                            if kind != "CLOSE_AVAILABLE_PLAN" and not key.startswith("close-available-plan:"):
                                if actual != row[2:5]:
                                    raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                                continue
                            command_key = key.removeprefix("close-available-plan:") if key.startswith("close-available-plan:") else None
                            item = {"sequence": sequence, "command_key": command_key,
                                    "record_status": "CORRUPT", "error_code": "PAPER_SESSION_CLOSE_PLAN_INVALID"}
                            try:
                                body = json.loads(encoded)
                                plan, binding = body["plan"], body["binding"]
                                if (
                                    actual != row[2:5] or kind != "CLOSE_AVAILABLE_PLAN" or not command_key
                                    or type(body) is not dict or set(body) != {"plan", "binding"}
                                    or type(plan) is not dict or type(binding) is not dict
                                    or frozenset(binding) not in _SESSION_REBIND_BINDING_FIELDS["CLOSE_AVAILABLE_PLAN"]
                                    or _digest(binding) != binding_hash or binding.get("plan_hash") != _digest(plan)
                                    or binding.get("command_key") != command_key
                                    or any(binding.get(name) != meta[name] for name in ("session_id", "profile_binding", "account_id", "mode"))
                                    or plan.get("schema") != "AQN-CLOSE-AVAILABLE/1"
                                    or plan.get("command_key") != command_key or plan.get("account_id") != account_id
                                    or plan.get("initial_ledger_version") != binding.get("initial_ledger_version")
                                    or type(binding.get("jobs_anchor_count")) is not int or binding["jobs_anchor_count"] < 1
                                    or type(binding.get("jobs_anchor_digest")) is not str
                                    or len(binding["jobs_anchor_digest"]) != 64
                                ):
                                    raise ValueError("invalid archived close plan")
                                item = {"sequence": sequence, "command_key": command_key,
                                        "record_status": "VALID", "plan": plan}
                            except (ValueError, TypeError, KeyError):
                                pass
                            items.append(item)
                            if len(items) == limit:
                                break
                        if (before > 1 and scanned == len(rows) and len(rows) < _ARCHIVE_CLOSE_PLAN_SCAN_LIMIT) or (before == 1 and expected != "GENESIS"):
                            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                        next_cursor = None
                        if before > 1:
                            next_cursor = _close_plan_cursor_encode({
                                **context, "before_sequence": before, "expected_digest": expected,
                            }, meta["jobs_binding_token"])
                        db.commit()
                    reasons = list(_ARCHIVE_CLOSE_PLAN_UNVERIFIED_REASONS)
                    if meta["profile_binding"] != _profile_binding(profile_lease.profile_root):
                        reasons.append("ARCHIVE_PROFILE_BINDING_UNVERIFIED")
                    result = {
                        "schema": _CLOSE_PLAN_PAGE_SCHEMA, "source": "ARCHIVED_SESSION",
                        "account_id": account_id, "session_id": meta["session_id"],
                        "verification_status": "UNVERIFIED", "verification_reasons": reasons,
                        "financial_state": "UNKNOWN", "file_identity": list(identity),
                        "through": through, "items": items, "next_cursor": next_cursor,
                        "limit": limit, "scanned_count": scanned, "scan_limit": _ARCHIVE_CLOSE_PLAN_SCAN_LIMIT,
                    }
                finally:
                    after_path, after_identity = _archived_close_plan_file_identity(profile_lease, archive_path)
                    if after_path != path or after_identity != identity:
                        raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED")
                    _archived_close_plan_directory_identity(archive_path, directory_identity)
                return result
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_UNAVAILABLE") from exc

    @classmethod
    def inspect_archived_close_available_session(
        cls, *, profile_lease: ProfileLease, account_id: str, archive_path: Path,
        expected_file_identity=None, archive_directory_identity=None,
    ) -> dict:
        """Inspect only original archive metadata and its unanchored head.

        The result omits the old jobs token, filesystem path and plan bodies.
        An internally consistent head remains UNVERIFIED without the original
        independent history evidence; this method never consults current jobs.
        """
        if type(profile_lease) is not ProfileLease or type(account_id) is not str or not account_id:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_BINDING_INVALID")
        if expected_file_identity is not None and (
            type(expected_file_identity) not in (tuple, list) or len(expected_file_identity) != 5
            or any(type(value) is not int for value in expected_file_identity)
        ):
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_INVALID")
        try:
            with profile_lease.operation(), profile_lease.sqlite_connection_scope():
                directory_identity = _archived_close_plan_directory_identity(archive_path, archive_directory_identity)
                path, identity = _archived_close_plan_file_identity(profile_lease, archive_path)
                if expected_file_identity is not None and tuple(expected_file_identity) != identity:
                    raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED")
                try:
                    with _archived_close_plan_connection(path) as db:
                        db.execute("BEGIN")
                        meta = _archived_close_plan_metadata(db, account_id=account_id)
                        head_row = db.execute(
                            "SELECT seq,key,kind,body,binding_hash,previous,digest "
                            "FROM handle_events ORDER BY seq DESC LIMIT 1"
                        ).fetchone()
                        head = (head_row[0], head_row[6]) if head_row else (0, "GENESIS")
                        if head_row:
                            if type(head[0]) is not int or head[0] < 1:
                                raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                            cls._close_plan_page_event(head_row, expected_sequence=head[0], expected_digest=head[1])
                        elif db.execute("SELECT key FROM handles LIMIT 1").fetchone() is not None:
                            raise PaperSessionError("PAPER_SESSION_HANDLE_INTEGRITY_FAILURE")
                        db.commit()
                    profile_matched = meta["profile_binding"] == _profile_binding(profile_lease.profile_root)
                    reasons = list(_ARCHIVE_CLOSE_PLAN_UNVERIFIED_REASONS)
                    if not profile_matched:
                        reasons.append("ARCHIVE_PROFILE_BINDING_UNVERIFIED")
                    result = {
                        "schema": "AQN-ARCHIVED-CLOSE-AVAILABLE-SESSION/1", "source": "ARCHIVED_SESSION",
                        "account_id": account_id, "session_id": meta["session_id"],
                        "configuration_digest": meta["configuration_digest"],
                        "profile_binding_matched": profile_matched,
                        "through": {"sequence": head[0], "digest": head[1]}, "file_identity": list(identity),
                        "verification_status": "UNVERIFIED", "verification_reasons": reasons,
                        "financial_state": "UNKNOWN",
                    }
                finally:
                    after_path, after_identity = _archived_close_plan_file_identity(profile_lease, archive_path)
                    if after_path != path or after_identity != identity:
                        raise PaperSessionError("PAPER_SESSION_ARCHIVE_IDENTITY_CHANGED")
                    _archived_close_plan_directory_identity(archive_path, directory_identity)
                return result
        except PaperSessionError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError) as exc:
            raise PaperSessionError("PAPER_SESSION_ARCHIVE_UNAVAILABLE") from exc

    def load_close_available_plan(self, command_key: str) -> dict | None:
        """Return one integrity-checked close plan, if it was prepared."""
        if not isinstance(command_key, str) or not command_key:
            raise PaperSessionError("PAPER_SESSION_CLOSE_PLAN_INVALID")
        _meta, rows, _head, _previous_head = self._read_verified()
        key = "close-available-plan:" + command_key
        for row_key, kind, body, binding_hash, _seq in rows:
            if row_key == key:
                binding = body.get("binding") if type(body) is dict else None
                plan = body.get("plan") if type(body) is dict else None
                if (
                    kind != "CLOSE_AVAILABLE_PLAN"
                    or type(plan) is not dict
                    or type(binding) is not dict
                    or _digest(binding) != binding_hash
                    or binding.get("command_key") != command_key
                    or binding.get("plan_hash") != _digest(plan)
                ):
                    raise PaperSessionError("PAPER_SESSION_CLOSE_PLAN_INVALID")
                return json.loads(_canonical(plan))
        return None

    def load_control_receipt(self, *, action: str, control_key: str) -> dict | None:
        """Return an integrity-checked exact control receipt, if recorded."""
        if (
            type(action) is not str
            or not action
            or type(control_key) is not str
            or not control_key
        ):
            raise PaperSessionError("PAPER_SESSION_CONTROL_LOOKUP_INVALID")
        _meta, rows, _head, _previous_head = self._read_verified()
        key = "control:" + action + ":" + control_key
        for row_key, kind, body, binding_hash, _seq in rows:
            if row_key != key:
                continue
            receipt = body.get("receipt") if type(body) is dict else None
            binding = body.get("binding") if type(body) is dict else None
            if (
                kind != "CONTROL"
                or type(receipt) is not dict
                or type(binding) is not dict
                or _digest(binding) != binding_hash
                or binding.get("action") != action
                or binding.get("control_key") != control_key
                or binding.get("receipt_hash") != _digest(receipt)
            ):
                raise PaperSessionError("PAPER_SESSION_CONTROL_LOOKUP_INVALID")
            return json.loads(_canonical(receipt))
        return None

    def _refresh_ledger_binding(self, ledger_state: dict) -> None:
        """Re-anchor session metadata after an authorized bind mutates bindings."""
        self._profile_lease.assert_owner()
        new_hash = _ledger_binding(ledger_state)
        with self._profile_lease.commit_operation(), self._record_lock, self._profile_lease.sqlite_connection_scope():
            with closing(self._connect(write=True)) as db:
                db.execute("BEGIN IMMEDIATE")
                try:
                    meta, _rows, _head, _previous = self._verify_db(db)
                    if meta["ledger_binding_hash"] == new_hash:
                        db.commit()
                        return
                    meta["ledger_binding_hash"] = new_hash
                    meta.pop("binding_hash", None)
                    meta["binding_hash"] = _digest(meta)
                    db.execute(
                        "UPDATE metadata SET body=? WHERE id=1",
                        (_canonical(meta),),
                    )
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
            self._ledger_state = json.loads(_canonical(ledger_state))
            if hasattr(self, "_metadata") and self._metadata is not None:
                self._metadata = dict(meta)
                self._metadata["binding_hash"] = meta["binding_hash"]

    def record_confirmation(
        self, *, command_key: str, order_id: str, event_evidence: dict,
        receipt: dict, ledger_state: dict,
    ) -> str:
        meta = self.verify_context(
            ledger_state=self._ledger_state,
            strategy_version=self._strategy_version,
            jobs_path=self._jobs_path,
        )
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": "PAPER",
            "command_key": command_key, "order_id": order_id,
            "event_evidence_hash": _digest(event_evidence), "receipt_hash": _digest(receipt),
            "ledger_version": ledger_state["version"], "ledger_state_hash": _digest(anchor_state(ledger_state)),
        }
        return self._record(
            "confirmation:" + command_key, "CONFIRMATION",
            {"receipt": receipt, "event_evidence": event_evidence}, binding,
        )

    def record_round_attribution_prepared(self, *, command_key, proof, expected_version, before_state_hash):
        meta = self.verify_context(ledger_state=self._ledger_state, strategy_version=self._strategy_version,
                                   jobs_path=self._jobs_path)
        binding = {"session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
                   "account_id": meta["account_id"], "mode": "PAPER", "command_key": command_key,
                   "order_id": proof["order_id"], "proof_digest": proof["proof_digest"],
                   "expected_version": expected_version, "before_state_hash": before_state_hash}
        return self._record("round-attribution-prepared:" + command_key, "ROUND_ATTRIBUTION_PREPARED", {"proof": proof}, binding)

    def record_round_attribution(self, *, command_key, proof, expected_version, prepared_binding_hash, receipt, ledger_state):
        meta = self.verify_context(ledger_state=self._ledger_state, strategy_version=self._strategy_version,
                                   jobs_path=self._jobs_path)
        binding = {"session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
                   "account_id": meta["account_id"], "mode": "PAPER", "command_key": command_key,
                   "order_id": proof["order_id"], "proof_digest": proof["proof_digest"], "expected_version": expected_version,
                   "prepared_binding_hash": prepared_binding_hash, "receipt_hash": _digest(receipt),
                   "ledger_version": ledger_state["version"], "ledger_state_hash": _digest(anchor_state(ledger_state))}
        return self._record("round-attribution:" + command_key, "ROUND_ATTRIBUTION", {"receipt": receipt}, binding)

    def record_expiration(
        self, *, command_key: str, order_id: str, receipt: dict, ledger_state: dict,
    ) -> str:
        meta = self.verify_context(
            ledger_state=self._ledger_state,
            strategy_version=self._strategy_version,
            jobs_path=self._jobs_path,
        )
        binding = {
            "session_id": meta["session_id"], "profile_binding": meta["profile_binding"],
            "account_id": meta["account_id"], "mode": "PAPER",
            "command_key": command_key, "order_id": order_id,
            "receipt_hash": _digest(receipt),
            "ledger_version": ledger_state["version"],
            "ledger_state_hash": _digest(anchor_state(ledger_state)),
        }
        return self._record(
            "expiration:" + command_key, "EXPIRATION",
            {"receipt": receipt}, binding,
        )

    def bind_runtime_state(self, ledger_state: dict, jobs_path: Path) -> None:
        """Cache only the verified immutable account binding for record calls."""
        meta, _rows, _head, _previous_head = self._read_verified()
        self._metadata = meta
        self._ledger_state = json.loads(_canonical(ledger_state))
        self._jobs_path = jobs_path.resolve()
        self._strategy_version = meta["strategy_version"]

    def assert_active(self, *, repair_key: str | tuple[str, ...] | None = None) -> None:
        self._profile_lease.assert_owner()
        try:
            self.verify_context(
                ledger_state=self._ledger_state,
                strategy_version=self._strategy_version,
                jobs_path=self._jobs_path,
            )
        except PaperSessionError as exc:
            candidates = (repair_key,) if isinstance(repair_key, str) else repair_key or ()
            pending_key = next((key for key in candidates if key in self._pending_anchor_repairs), None)
            if (
                str(exc) != "PAPER_SESSION_JOBS_BINDING_MISMATCH"
                or pending_key is None
            ):
                raise
            _meta, _rows, session_head, _previous_head = self._read_verified()
            previous_head, expected_head, expected_jobs = self._pending_anchor_repairs[pending_key]
            prefix = pending_key.startswith(("round-attribution-prepared:", "round-attribution:"))
            if session_head != expected_head or (not prefix and self._jobs_head() != expected_jobs):
                raise PaperSessionError("PAPER_SESSION_JOBS_BINDING_MISMATCH")
            self._anchor_update_expected = expected_jobs
            self._anchor_update_allow_prefix = prefix
            try:
                self._update_jobs_anchor(previous_head, expected_head)
            finally:
                self._anchor_update_expected = None
                self._anchor_update_allow_prefix = False
            self._pending_anchor_repairs.pop(pending_key, None)
            self.verify_context(
                ledger_state=self._ledger_state,
                strategy_version=self._strategy_version,
                jobs_path=self._jobs_path,
            )

    @contextmanager
    def operation_guard(self):
        with self._profile_lease.operation():
            yield

    def assert_lease_owner(self) -> None:
        self._profile_lease.assert_owner()

    @contextmanager
    def coordinator_commit_guard(self):
        with self._profile_lease.commit_operation(), self._record_lock, self._profile_lease.sqlite_connection_scope():
            yield

    def note_provisional_ledger_state(self, ledger_state: dict) -> None:
        self._provisional_ledger_anchor = (ledger_state["version"], _digest(anchor_state(ledger_state)))

    def provisional_ledger_anchor(self) -> tuple[int, str] | None:
        return self._provisional_ledger_anchor

    def clear_provisional_ledger_anchor(self) -> None:
        self._provisional_ledger_anchor = None

    def load(self):
        """Return business handles; UAT reports use read_user_uat_records()."""
        meta, rows, _head, _previous_head = self._read_verified()
        return meta, [
            row for row in rows
            if row[1] not in {
                "USER_UAT_TASK_CONFIRMATION", "USER_UAT_FINAL_ACCEPTANCE",
                "USER_UAT_TECHNICAL_REVIEW", "NATURAL_OBSERVATION",
            }
        ]

    @classmethod
    def read_source_records(cls, profile_dir, *, profile_lease, configuration_digest):
        """Read original immutable evidence; never recover/authorize a Runtime.

        Reuses the owner's full chain/projection verifier. Current ledger, jobs,
        snapshot admission and runtime-issued handles remain financial recovery
        checks; a source report cannot stand in for those checks.
        """
        with profile_lease.operation(), profile_lease.sqlite_connection_scope():
            store = cls(profile_dir, profile_lease=profile_lease, configuration_digest=configuration_digest)
            assert_sqlite_owned_paths(store.path, allow_missing=False)
            with closing(sqlite3.connect(store.path.as_uri() + "?mode=ro", uri=True, timeout=5)) as db:
                assert_sqlite_owned_paths(store.path, allow_missing=False)
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                meta, rows, _head, _previous = cls._verify_db(db)
                if (meta["schema"] != cls.SCHEMA or meta["configuration_digest"] != configuration_digest
                        or meta["profile_binding"] != _profile_binding(store.profile_dir)):
                    raise PaperSessionError("PAPER_SESSION_BINDING_MISMATCH")
                return meta, rows

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not PaperSessionStore:
            raise PaperSessionError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection_v2(db)
            facts = result.get("facts", {})
            row_facts = facts.get("row_facts", {}) if type(facts) is dict else {}
            row_values = row_facts.get("facts", {}) if type(row_facts) is dict else {}
            if result.get("result") != "PASS" or row_values.get("account_id") != account_id:
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _capture_profile_backup_v8_owner_row(
            owner_id="PaperSessionStore",
            schema_id="AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1",
            schema_version=1,
            owned_path=self.FILE_NAME,
            expected_account_id=expected_account_id,
            profile_lease=self._profile_lease,
            snapshot_cut=snapshot_cut,
            validator=validate,
        )

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, object]:
        if cls is not PaperSessionStore:
            raise PaperSessionError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection_v2(db)
            facts = result.get("facts", {})
            row_facts = facts.get("row_facts", {}) if type(facts) is dict else {}
            row_values = row_facts.get("facts", {}) if type(row_facts) is dict else {}
            if result.get("result") != "PASS" or row_values.get("account_id") != account_id:
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _recompute_profile_backup_v8_owner_row(
            owner_id="PaperSessionStore",
            schema_id="AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1",
            schema_version=1,
            owned_path=cls.FILE_NAME,
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not PaperSessionStore:
            raise PaperSessionError("PAPER_SESSION_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="PaperSessionStore",
            owner_path=self.FILE_NAME,
            path=self.path,
            owner_row=row,
            immutable=False,
            error_cls=PaperSessionError,
        )
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, Any]:
        if cls is not PaperSessionStore:
            raise PaperSessionError("PAPER_SESSION_ORIGINAL_OWNER_REQUIRED")
        row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="PaperSessionStore",
            owner_path=cls.FILE_NAME,
            path=Path(cold_owned_path).expanduser().absolute(),
            owner_row=row,
            immutable=True,
            error_cls=PaperSessionError,
        )

    @classmethod
    def rebind_profile_backup_v8_owner_path(
        cls,
        *,
        field_path: str,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        authority_fence,
    ):
        """Rebind the full existing Session closure under the Authority fence."""
        if cls is not PaperSessionStore:
            raise PaperSessionError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if field_path != _PROFILE_BACKUP_V8_SESSION_REBIND_FIELD:
            raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_FIELD_INVALID")
        try:
            from aq_next.persistence.profile_backup import (
                MANIFEST_SCHEMA_V8,
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupRootIdentity,
                _canonical as backup_canonical,
                _sha256_bytes,
                _v8_open_readonly_database,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_backup_owner_successor import (
                owner_evidence_payload,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutAuthorityFence,
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_authority_fence_current,
                _assert_profile_cut_revalidation_issued,
            )

            if (
                type(authority_verified_cut_evidence) is not ProfileCutRevalidation
                or type(restore_target_grant) is not ProfileRestoreTargetGrant
                or type(target_profile_lease) is not ProfileLease
                or type(authority_fence) is not ProfileCutAuthorityFence
                or type(authority_verified_owner_row) is not ProfileBackupOwnerEvidence
            ):
                raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_CONTEXT_INVALID")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            receipt = revalidation.receipt
            source_owner_payload = owner_evidence_payload(
                authority_verified_owner_row,
                owner_id="PaperSessionStore",
                error_cls=PaperSessionError,
            )
            source_rows = [
                row for row in evidence.owners if row.owner_id == "PaperSessionStore"
            ]
            target_profile_lease.assert_owner()
            target_root_record = _v8_source_root_identity(target_profile_lease)
            target_root_identity = ProfileBackupRootIdentity(**target_root_record)
            bundle_root = Path(bundle_dir).expanduser().absolute()
            _assert_profile_cut_authority_fence_current(
                authority_fence._authority,
                authority_fence,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=None,
            )
            receipt_sha256 = _sha256_bytes(backup_canonical(asdict(receipt)))
            if (
                type(evidence) is not ProfileBackupCutEvidence
                or evidence.manifest_schema != MANIFEST_SCHEMA_V8
                or len(source_rows) != 1
                or owner_evidence_payload(
                    source_rows[0], owner_id="PaperSessionStore",
                    error_cls=PaperSessionError,
                ) != source_owner_payload
                or source_owner_payload["disposition"] != "INITIALIZED"
                or source_owner_payload["owned_paths"] != [cls.FILE_NAME]
                or receipt.scope != "PRODUCTION"
                or evidence.manifest_sha256 != receipt.manifest_sha256
                or evidence.inventory_sha256 != receipt.inventory_sha256
                or evidence.profile_id != receipt.profile_id
                or evidence.account_id != receipt.account_id
                or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
                or evidence.lease_cut_generation != receipt.lease_cut_generation
                or evidence.source_root_identity.volume_id != receipt.source_volume_id
                or evidence.source_root_identity.file_id != receipt.source_file_id
                or authority_fence.receipt is not receipt
                or authority_fence.grant is not restore_target_grant
                or authority_fence.target_profile_lease is not target_profile_lease
                or authority_fence.target_snapshot_cut is not None
                or bundle_root != authority_fence.bundle_dir
                or restore_target_grant.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.cut_receipt_sha256 != receipt_sha256
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding
                != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding
                != target_root_identity.profile_binding_sha256
                or restore_target_grant.staging_root_device
                != int(target_root_identity.volume_id)
                or restore_target_grant.staging_root_file_id
                != int(target_root_identity.file_id)
            ):
                raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_CONTEXT_INVALID")

            source_path = bundle_root / cls.FILE_NAME
            source_owner_recomputed = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=source_path,
                expected_account_id=evidence.account_id,
                source_root_identity=asdict(evidence.source_root_identity),
                profile_lease_generation=evidence.lease_cut_generation,
            )
            if source_owner_recomputed != source_owner_payload:
                raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_SOURCE_MISMATCH")
            source_binding = evidence.profile_binding_sha256
            target_binding = target_root_identity.profile_binding_sha256
            if source_binding == target_binding:
                raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_NOT_REQUIRED")
            source_proof_sha256 = _sha256_bytes(backup_canonical(source_owner_payload))
            target_path = target_profile_lease.assert_store_path(
                Path(target_profile_lease.profile_root) / cls.FILE_NAME,
            )
            if not target_path.is_file():
                raise PaperSessionError("PAPER_SESSION_COLD_COPY_INVALID")
            with closing(_v8_open_readonly_database(
                target_path, immutable=False,
            )) as target_db:
                target_meta, _target_rows, _target_head, _target_previous = cls._verify_db(
                    target_db,
                )
            if target_meta.get("profile_binding") == target_binding:
                rebinding = cls._profile_backup_v8_verify_existing_rebinding(
                    source_path=source_path,
                    source_jobs_path=bundle_root / "jobs.sqlite3",
                    target_profile_lease=target_profile_lease,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_owner_row=source_owner_payload,
                    source_root_identity=asdict(evidence.source_root_identity),
                    source_lease_generation=evidence.lease_cut_generation,
                )
                target_profile_lease.assert_owner()
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                )
                return rebinding
            if target_meta.get("profile_binding") != source_binding:
                raise PaperSessionError(
                    "PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_MISMATCH",
                )
            target_copy_row = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=target_path,
                expected_account_id=evidence.account_id,
                source_root_identity=asdict(evidence.source_root_identity),
                profile_lease_generation=evidence.lease_cut_generation,
            )
            if target_copy_row != source_owner_payload:
                raise PaperSessionError("PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_MISMATCH")

            with target_profile_lease.snapshot_barrier() as operation_cut:
                target_profile_lease.assert_snapshot_cut(operation_cut)
                operation_generation = operation_cut.generation
            if type(operation_generation) is not int or operation_generation < 1:
                raise PaperSessionError(
                    "PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_GENERATION_INVALID",
                )
            target_profile_lease.assert_owner()
            _assert_profile_cut_authority_fence_current(
                authority_fence._authority,
                authority_fence,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=None,
            )
            rebinding = _session_make_owner_rebinding(
                source_binding=source_binding,
                target_binding=target_binding,
                source_proof_sha256=source_proof_sha256,
                target_lease_generation=operation_generation,
            )
            with target_profile_lease.commit_operation():
                with target_profile_lease._operation_changed:
                    if (
                        target_profile_lease._snapshot_generation != operation_generation
                        or target_profile_lease._active_snapshot_cut is not None
                    ):
                        raise PaperSessionError(
                            "PROFILE_BACKUP_SESSION_OWNER_REBIND_TARGET_GENERATION_STALE",
                        )
                cls._profile_backup_v8_apply_path_rebind(
                    target_profile_lease=target_profile_lease,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    owner_rebinding=rebinding,
                    source_proof_sha256=source_proof_sha256,
                )
                target_profile_lease.assert_owner()
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                    require_target_commit=True,
                )
            _session_assert_owner_rebinding_current(
                rebinding,
                source_binding=source_binding,
                target_binding=target_binding,
                source_proof_sha256=source_proof_sha256,
            )
            return rebinding
        except PaperSessionError:
            raise
        except Exception as exc:
            raise PaperSessionError(
                "PROFILE_BACKUP_SESSION_OWNER_REBIND_UNVERIFIED",
            ) from exc

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    ):
        if cls is not PaperSessionStore:
            raise PaperSessionError("PAPER_SESSION_ORIGINAL_OWNER_REQUIRED")
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        target_store = _session_successor_target_store(target_profile_lease)
        return _session_issue_profile_backup_v8_owner_successor(
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store=target_store,
        )

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not PaperSessionStore:
            raise PaperSessionError("PAPER_SESSION_ORIGINAL_OWNER_REQUIRED")
        _session_assert_profile_backup_v8_owner_successor_row_current(
            value,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )


_PROFILE_BACKUP_V8_SESSION_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_SESSION_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_SESSION_SUCCESSOR_ISSUED = local()


def _paper_session_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune PaperSession proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_SESSION_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_SESSION_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _session_successor_target_store(
    profile_lease: ProfileLease, target_path: Path | None = None,
) -> PaperSessionStore:
    from aq_next.persistence.profile_backup import _v8_open_readonly_database

    profile = Path(profile_lease.profile_root)
    path = target_path or (profile / PaperSessionStore.FILE_NAME)
    if assert_sqlite_owned_paths(path, allow_missing=True) is None:
        configuration_digest = "0" * 64
    else:
        with closing(_v8_open_readonly_database(path, immutable=False)) as db:
            metadata, _rows, _head, _previous = PaperSessionStore._verify_db(db)
        configuration_digest = metadata["configuration_digest"]
    return PaperSessionStore(
        profile,
        profile_lease=profile_lease,
        configuration_digest=configuration_digest,
    )


def _session_profile_backup_v8_successor_material(
    *,
    authority_verified_cut_evidence,
    authority_verified_owner_row,
    restore_target_grant,
    bundle_dir,
    target_profile_lease,
    target_snapshot_cut,
    target_store: PaperSessionStore | None = None,
) -> dict[str, Any]:
    from aq_next.persistence.profile_backup import (
        ProfileBackupOwnerSuccessorCheckpointRow,
        _canonical as backup_canonical,
        _sha256_bytes,
        _v8_open_readonly_database,
        _v8_sqlite_semantic_payload,
    )
    from aq_next.persistence.profile_backup_owner_successor import (
        _source_target_context,
        _validate_projection,
        owner_semantic_projection,
    )

    context = _source_target_context(
        owner_id="PaperSessionStore",
        owner_path=PaperSessionStore.FILE_NAME,
        error_cls=PaperSessionError,
        authority_verified_cut_evidence=authority_verified_cut_evidence,
        authority_verified_owner_row=authority_verified_owner_row,
        restore_target_grant=restore_target_grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
    )
    evidence = context["evidence"]
    source_projection = PaperSessionStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=context["source_path"],
        expected_account_id=evidence.account_id,
        source_root_identity=asdict(evidence.source_root_identity),
        profile_lease_generation=evidence.lease_cut_generation,
    )
    source_projection = _validate_projection(
        source_projection,
        owner_id="PaperSessionStore",
        owner_path=PaperSessionStore.FILE_NAME,
        error_cls=PaperSessionError,
        allow_shared_namespace_absence=False,
    )
    if source_projection["owner_row"] != context["source_owner_row"]:
        raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH")

    target_path = target_profile_lease.assert_store_path(
        Path(target_profile_lease.profile_root) / PaperSessionStore.FILE_NAME,
    )
    target_store = target_store or _session_successor_target_store(
        target_profile_lease, target_path,
    )
    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
    target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
        expected_account_id=evidence.account_id,
        target_snapshot_cut=target_snapshot_cut,
    )
    target_projection = _validate_projection(
        target_projection,
        owner_id="PaperSessionStore",
        owner_path=PaperSessionStore.FILE_NAME,
        error_cls=PaperSessionError,
        allow_shared_namespace_absence=False,
    )
    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)

    path_rebindings: tuple[object, ...] = ()
    comparison_kind = (
        "EXACT_ABSENCE_MATCH"
        if source_projection["absence_kind"] is not None
        else "EXACT_SEMANTIC_MATCH"
    )
    if source_projection["disposition"] != target_projection["disposition"] or (
        source_projection["absence_kind"] != target_projection["absence_kind"]
    ):
        raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_DISPOSITION_MISMATCH")

    if source_projection["disposition"] == "INITIALIZED":
        with closing(_v8_open_readonly_database(context["source_path"], immutable=True)) as db:
            source_meta, _source_rows, _source_head, _source_previous = PaperSessionStore._verify_db(db)
        with closing(_v8_open_readonly_database(target_path, immutable=False)) as db:
            target_meta, _target_rows, _target_head, _target_previous = PaperSessionStore._verify_db(db)

        source_binding = evidence.profile_binding_sha256
        target_binding = context["target_root_identity"].profile_binding_sha256
        if (
            source_meta.get("profile_binding") != source_binding
            or target_meta.get("profile_binding") != target_binding
        ):
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_PROFILE_BINDING_INVALID")
        source_history = _session_validate_owner_rebinding_history(source_meta)
        target_history = _session_validate_owner_rebinding_history(target_meta)

        if source_binding == target_binding:
            if source_history != target_history:
                raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
            if source_projection["semantic_payload"] != target_projection["semantic_payload"]:
                raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_SEMANTIC_MISMATCH")
        else:
            if (
                len(target_history) != len(source_history) + 1
                or target_history[:len(source_history)] != source_history
            ):
                raise PaperSessionError("PAPER_SESSION_OWNER_REBINDING_HISTORY_INVALID")
            rebinding = target_history[-1]
            source_proof_sha256 = _sha256_bytes(backup_canonical(context["source_owner_row"]))
            _session_assert_owner_rebinding_current(
                rebinding,
                source_binding=source_binding,
                target_binding=target_binding,
                source_proof_sha256=source_proof_sha256,
            )
            path_rebindings = (rebinding,)

            _staged_sqlite_identity(context["source_path"])
            with tempfile.TemporaryDirectory(prefix="aqn-session-rebind-proof-") as scratch_dir:
                transformed_path = Path(scratch_dir) / PaperSessionStore.FILE_NAME
                shutil.copyfile(context["source_path"], transformed_path)
                with closing(sqlite3.connect(
                    transformed_path, timeout=10, isolation_level=None,
                )) as db:
                    db.execute("PRAGMA synchronous=FULL")
                    db.execute("BEGIN IMMEDIATE")
                    try:
                        PaperSessionStore._profile_backup_v8_rebind_connection(
                            db,
                            source_binding=source_binding,
                            target_binding=target_binding,
                            owner_rebinding=rebinding,
                            source_proof_sha256=source_proof_sha256,
                        )
                        db.commit()
                    except BaseException:
                        db.rollback()
                        raise
                with closing(_v8_open_readonly_database(
                    transformed_path, immutable=True,
                )) as db:
                    transformed_semantic = _v8_sqlite_semantic_payload(
                        db,
                        owner_id="PaperSessionStore",
                        schema_id=context["source_owner_row"]["schema_id"],
                        schema_version=context["source_owner_row"]["schema_version"],
                    )
            if backup_canonical(transformed_semantic) != backup_canonical(
                target_projection["semantic_payload"]
            ):
                raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_REBOUND_SEMANTIC_MISMATCH")
            comparison_kind = "OWNER_PATH_REBOUND_EXACT_SEMANTIC_MATCH"

        # The Coordinator pointer and its full jobs/event history are checked
        # through Session's original owner validator while both files are read-only.
        jobs_path = target_profile_lease.assert_store_path(
            Path(target_profile_lease.profile_root) / target_meta["jobs_file"],
        )
        assert_sqlite_owned_paths(target_path, allow_missing=False)
        assert_sqlite_owned_paths(jobs_path, allow_missing=False)
        for path in (target_path, jobs_path):
            for suffix in ("-wal", "-shm", "-journal"):
                sidecar = Path(str(path) + suffix)
                if sidecar.exists() or sidecar.is_symlink():
                    raise PaperSessionError("PAPER_SESSION_REBIND_SQLITE_SIDECAR_PRESENT")
        with closing(sqlite3.connect(
            target_path.resolve(strict=True).as_uri() + "?mode=ro",
            uri=True,
            timeout=10,
            isolation_level=None,
        )) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("ATTACH DATABASE ? AS coordinator", (str(jobs_path),))
            db.execute("BEGIN")
            try:
                jobs_snapshot = PaperSessionStore._profile_backup_v8_rebind_jobs_snapshot(db)
                pointer = jobs_snapshot["pointer"]
                _meta, _rows, target_head, _previous = PaperSessionStore._verify_db(db)
                if (
                    pointer[1] != target_meta["jobs_binding_token"]
                    or (pointer[2], pointer[3]) != target_head
                    or jobs_snapshot["jobs"] is None
                    or jobs_snapshot["events"] is None
                ):
                    raise PaperSessionError("PAPER_SESSION_REBIND_COORDINATOR_POINTER_INVALID")
                db.rollback()
            except BaseException:
                if db.in_transaction:
                    db.rollback()
                raise

    elif source_projection["semantic_payload"] != target_projection["semantic_payload"]:
        raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_ABSENCE_MISMATCH")

    source_payload = json.loads(backup_canonical(source_projection["semantic_payload"]))
    target_payload = json.loads(backup_canonical(target_projection["semantic_payload"]))
    source_semantic_sha256 = _sha256_bytes(backup_canonical(source_payload))
    target_semantic_sha256 = _sha256_bytes(backup_canonical(target_payload))
    checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
        schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
        policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
        owner_id="PaperSessionStore",
        source_disposition=source_projection["disposition"],
        source_absence_kind=source_projection["absence_kind"],
        target_disposition=target_projection["disposition"],
        target_absence_kind=target_projection["absence_kind"],
        source_semantic_payload=source_payload,
        target_semantic_payload=target_payload,
        source_semantic_sha256=source_semantic_sha256,
        target_semantic_sha256=target_semantic_sha256,
        comparison_kind=comparison_kind,
        source_owner_head_sha256=context["source_owner_row"]["head_sha256"],
        target_owner_head_sha256=target_projection["owner_row"]["head_sha256"],
        path_rebindings=path_rebindings,
    )
    return {
        "context": context,
        "source_projection": source_projection,
        "target_projection": target_projection,
        "source_semantic_payload": source_payload,
        "target_semantic_payload": target_payload,
        "checkpoint_row": checkpoint_row,
        "stable_target_semantic_head": target_semantic_sha256,
        "current_target_proof_head": target_projection["owner_row"]["head_sha256"],
        "target_store": target_store,
    }


def _session_issue_profile_backup_v8_owner_successor(
    *, authority_verified_cut_evidence, authority_verified_owner_row,
    restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    target_store: PaperSessionStore,
):
    from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
    from aq_next.persistence.profile_backup_owner_successor import issued_row_snapshot

    material = _session_profile_backup_v8_successor_material(
        authority_verified_cut_evidence=authority_verified_cut_evidence,
        authority_verified_owner_row=authority_verified_owner_row,
        restore_target_grant=restore_target_grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
        target_store=target_store,
    )
    context = material["context"]
    grant = restore_target_grant
    receipt = context["receipt"]
    root = context["target_root_identity"]
    row = ProfileBackupOwnerSuccessorRow(
        checkpoint_row=material["checkpoint_row"],
        stable_target_semantic_head=material["stable_target_semantic_head"],
        current_target_proof_head=material["current_target_proof_head"],
        target_profile_id=grant.profile_id,
        target_account_id=grant.account_id,
        target_profile_binding=root.profile_binding_sha256,
        target_root_identity=root,
        source_cut_id=receipt.cut_id,
        source_cut_receipt_sha256=context["receipt_sha256"],
        source_manifest_sha256=context["evidence"].manifest_sha256,
        grant_id=grant.grant_id,
        grant_sha256=context["grant_sha256"],
        stopped_marker_sha256=grant.marker_sha256,
        target_lease_generation=context["target_lease_generation"],
        owner_seal=_PROFILE_BACKUP_V8_SESSION_SUCCESSOR_SEAL,
        _target_profile_lease=target_profile_lease,
        _target_snapshot_cut=target_snapshot_cut,
    )
    facts = {
        "material": material,
        "authority_verified_cut_evidence": context["revalidation"],
        "restore_target_grant": grant,
        "bundle_dir": context["bundle_root"],
        "target_profile_lease": target_profile_lease,
        "target_snapshot_cut": target_snapshot_cut,
        "issued_row_snapshot": issued_row_snapshot(row),
    }
    with _PROFILE_BACKUP_V8_SESSION_SUCCESSOR_LOCK:
        _paper_session_successor_registry()[id(row)] = (row, facts)
    return row


def _session_assert_profile_backup_v8_owner_successor_row_current(
    value, *, authority_verified_cut_evidence, restore_target_grant,
    target_profile_lease, target_snapshot_cut,
) -> None:
    from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
    from aq_next.persistence.profile_backup_owner_successor import (
        assert_owner_successor_material_current,
        issued_row_snapshot,
    )
    from aq_next.persistence.profile_cut_authority import _assert_profile_cut_revalidation_issued

    try:
        if (
            type(value) is not ProfileBackupOwnerSuccessorRow
            or value.owner_id != "PaperSessionStore"
            or value.owner_seal is not _PROFILE_BACKUP_V8_SESSION_SUCCESSOR_SEAL
            or value._target_profile_lease is not target_profile_lease
            or value._target_snapshot_cut is not target_snapshot_cut
        ):
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE")
        with _PROFILE_BACKUP_V8_SESSION_SUCCESSOR_LOCK:
            issued = _paper_session_successor_registry().get(id(value))
        if issued is None or issued[0] is not value:
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE")
        facts = issued[1]
        if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE")
        revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
        evidence = revalidation.source_evidence
        source_rows = [row for row in evidence.owners if row.owner_id == "PaperSessionStore"]
        if (
            facts["authority_verified_cut_evidence"] is not revalidation
            or facts["restore_target_grant"] is not restore_target_grant
            or facts["target_profile_lease"] is not target_profile_lease
            or facts["target_snapshot_cut"] is not target_snapshot_cut
            or len(source_rows) != 1
        ):
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE")
        fresh_material = _session_profile_backup_v8_successor_material(
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=source_rows[0],
            restore_target_grant=restore_target_grant,
            bundle_dir=facts["bundle_dir"],
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        assert_owner_successor_material_current(
            value=value,
            owner_id="PaperSessionStore",
            error_cls=PaperSessionError,
            material=facts["material"],
            fresh_material=fresh_material,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
            raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE")
    except PaperSessionError:
        raise
    except Exception as exc:
        raise PaperSessionError("PAPER_SESSION_OWNER_SUCCESSOR_STALE") from exc

def _require_files(profile: Path, paths: tuple[Path, ...]) -> None:
    missing = []
    for path in paths:
        resolved = path.resolve()
        try:
            relative = resolved.relative_to(profile)
        except ValueError as exc:
            raise PaperSessionError("PAPER_SESSION_REQUIRED_FILE_OUTSIDE_PROFILE") from exc
        if not resolved.is_file():
            missing.append(str(relative))
    if missing:
        raise PaperSessionError("PAPER_SESSION_REQUIRED_FILE_MISSING: " + ",".join(missing))


def create_paper_runtime(
    *, profile_dir: Path, profile_lease: ProfileLease, snapshot_store, budget_client,
    ledger, coordinator, strategy_version: str, configuration_digest: str, research_clock,
    decision_schema_version: int = 1, team_runner=None, team_runner_factory=None,
    team_record_store=None, valuation_resolver=None,
):
    """Create the durable issuer store and assemble one paused-capable Paper runtime."""
    from aq_next.runtime import ApplicationRuntime

    profile = profile_dir.resolve()
    _require_files(profile, (ledger.path,))
    initialize_jobs = getattr(coordinator, "initialize_storage", None)
    if not callable(initialize_jobs):
        raise PaperSessionError("PAPER_SESSION_JOBS_INITIALIZER_REQUIRED")
    initialize_jobs()
    _require_files(profile, (ledger.path, coordinator.jobs_path))
    _validate_team_runtime_options(
        profile, decision_schema_version=decision_schema_version,
        team_runner=team_runner, team_runner_factory=team_runner_factory,
        team_record_store=team_record_store,
    )
    store = PaperSessionStore.create(
        profile, profile_lease=profile_lease, ledger_state=ledger.snapshot(),
        strategy_version=strategy_version, configuration_digest=configuration_digest,
        jobs_path=coordinator.jobs_path,
    )
    return ApplicationRuntime(
        profile_dir=profile, snapshot_store=snapshot_store, budget_client=budget_client,
        ledger=ledger, coordinator=coordinator, strategy_version=strategy_version,
        research_clock=research_clock, session_store=store, team_runner=team_runner,
        team_runner_factory=team_runner_factory, team_record_store=team_record_store,
        decision_schema_version=decision_schema_version,
        valuation_resolver=valuation_resolver,
    )


def recover_paper_runtime(
    *, profile_dir: Path, profile_lease: ProfileLease, snapshot_store, budget_client,
    ledger, coordinator, strategy_version: str, configuration_digest: str, research_clock,
    defer_repairs: bool = False, decision_schema_version: int = 1, team_runner=None,
    team_runner_factory=None, team_record_store=None, valuation_resolver=None,
):
    """Recreate a Paper runtime without creating any missing durable state."""
    from aq_next.runtime import ApplicationRuntime

    profile = profile_dir.resolve()
    _validate_team_runtime_options(
        profile, decision_schema_version=decision_schema_version,
        team_runner=team_runner, team_runner_factory=team_runner_factory,
        team_record_store=team_record_store,
    )
    _require_files(profile, (profile / PaperSessionStore.FILE_NAME, ledger.path, coordinator.jobs_path))
    store = PaperSessionStore.open(
        profile, profile_lease=profile_lease,
        configuration_digest=configuration_digest,
    )
    return ApplicationRuntime(
        profile_dir=profile, snapshot_store=snapshot_store, budget_client=budget_client,
        ledger=ledger, coordinator=coordinator, strategy_version=strategy_version,
        research_clock=research_clock, session_store=store,
        repair_prepared=not defer_repairs, team_runner=team_runner,
        team_runner_factory=team_runner_factory, team_record_store=team_record_store,
        decision_schema_version=decision_schema_version,
        valuation_resolver=valuation_resolver,
    )


def _validate_team_runtime_options(
    profile: Path, *, decision_schema_version: int, team_runner, team_runner_factory, team_record_store,
) -> None:
    """Validate new wrapper arguments before create mutates Session storage."""
    if team_runner is not None and team_runner_factory is not None:
        raise PaperSessionError("TEAM_RUNTIME_FACTORY_CONFLICT")
    if team_runner_factory is not None and decision_schema_version != 2:
        raise PaperSessionError("TEAM_RUNTIME_FACTORY_SCOPE_INVALID")
    if team_record_store is not None:
        if decision_schema_version != 2:
            raise PaperSessionError("TEAM_RUNTIME_STORE_SCOPE_INVALID")
        from aq_next.research.team_runtime import require_profile_team_store
        try:
            require_profile_team_store(team_record_store, str(profile))
        except Exception as exc:
            raise PaperSessionError("TEAM_RUNTIME_STORE_INVALID") from exc
    if team_runner_factory is not None and team_record_store is None:
        raise PaperSessionError("TEAM_RUNTIME_STORE_REQUIRED")


__all__ = [
    "PaperSessionError", "PaperSessionStore",
    "create_paper_runtime", "recover_paper_runtime", "verify_profile_backup_connection",
    "verify_profile_backup_connection_v2",
]


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Read-only backup seam over the Session owner's existing full-chain parser."""
    meta, handles, head, previous_head = PaperSessionStore._verify_db(db)
    return {
        "validator_id": "PaperSessionStore._verify_db/1",
        "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_SESSION_SCHEMA_NOT_EXACT",
        "facts": {
            "session_id": meta["session_id"],
            "account_id": meta["account_id"],
            "profile_binding": meta["profile_binding"],
            "configuration_digest": meta["configuration_digest"],
            "handle_count": len(handles),
            "head": {"sequence": head[0], "digest": head[1]},
            "previous_head": {"sequence": previous_head[0], "digest": previous_head[1]},
            "row_chain_result": "PASS",
        },
    }


def verify_profile_backup_connection_v2(db: sqlite3.Connection) -> dict[str, Any]:
    """Check the frozen Session DDL before delegating to its original row parser."""
    from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

    schema = verify_registered_owner_schema(
        db, "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1"
    )
    database_scope_result = schema["facts"]["database_scope_result"]
    database_scope_detail_code = schema["facts"]["database_scope_detail_code"]
    if schema["result"] != "PASS":
        gated_code = (
            "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_FAILED"
            if schema["result"] == "FAIL"
            else "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_UNVERIFIED"
        )
        return {
            "validator_id": "PaperSessionStore.backup/2",
            "result": schema["result"],
            "detail_code": schema["detail_code"],
            "facts": {
                "schema": schema,
                "row_facts": {"result": "NOT_RUN", "detail_code": gated_code, "facts": {}},
                "database_scope_result": database_scope_result,
                "database_scope_detail_code": database_scope_detail_code,
            },
        }

    try:
        meta, handles, head, previous_head = PaperSessionStore._verify_db(db)
    except PaperSessionError:
        row_facts = {
            "result": "FAIL",
            "detail_code": "SQLITE_SCHEMA_OWNER_FACTS_INVALID",
            "facts": {},
        }
    except sqlite3.Error:
        row_facts = {
            "result": "UNVERIFIED",
            "detail_code": "SQLITE_SCHEMA_READ_FAILED",
            "facts": {},
        }
    except Exception:
        row_facts = {
            "result": "UNVERIFIED",
            "detail_code": "SQLITE_SCHEMA_READ_FAILED",
            "facts": {},
        }
    else:
        row_facts = {
            "result": "PASS",
            "detail_code": "SQLITE_SCHEMA_MATCH",
            "facts": {
                "session_id": meta["session_id"],
                "account_id": meta["account_id"],
                "profile_binding": meta["profile_binding"],
                "configuration_digest": meta["configuration_digest"],
                "handle_count": len(handles),
                "head": {"sequence": head[0], "digest": head[1]},
                "previous_head": {"sequence": previous_head[0], "digest": previous_head[1]},
                "row_chain_result": "PASS",
            },
        }
    result = row_facts["result"]
    detail_code = row_facts["detail_code"]
    return {
        "validator_id": "PaperSessionStore.backup/2",
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "schema": schema,
            "row_facts": row_facts,
            "database_scope_result": database_scope_result,
            "database_scope_detail_code": database_scope_detail_code,
        },
    }
