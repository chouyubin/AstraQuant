"""Append-only, profile-bound restore-attempt history owner.

The journal records only fixed recovery outcomes and stable reason codes.  It
never stores source/destination paths, credentials, exception text, or financial
facts.  Its backup snapshot is an integrity closure only and cannot qualify a
profile backup or authorize a restore.
"""

from __future__ import annotations

import base64
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
import re
import sqlite3
import time
from pathlib import Path
from typing import Any
import uuid

from aq_next import runtime_paths
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease

OWNER_ID = "ProfileRestoreAttemptHistory/1"
SNAPSHOT_SCHEMA_ID = "AQN-PROFILE-RESTORE-ATTEMPT-SNAPSHOT/1"
_PAGE_SCHEMA_ID = "AQN-PROFILE-RESTORE-ATTEMPT-PAGE/1"
_MAX_EVENTS = 20_000
_MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024
_MAX_PAGE_SIZE = 200
_DEFAULT_PAGE_SIZE = 100
_SQLITE_TIMEOUT_SECONDS = 0.25
_OPERATION_TIMEOUT_SECONDS = 2.0
_PROFILE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:@+-]{0,127}\Z", re.ASCII)
_SHA256 = re.compile(r"[0-9a-f]{64}\Z", re.ASCII)
_ATTEMPT_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z", re.ASCII)
_TIMESTAMP = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z\Z", re.ASCII)

TERMINAL_OUTCOMES = ("SUCCEEDED", "FAILED", "REJECTED", "TIMED_OUT")
_REASON_CODES_BY_OUTCOME = {
    "SUCCEEDED": frozenset({"RESTORE_COMPLETED"}),
    "FAILED": frozenset({
        "RESTORE_SOURCE_CHANGED", "RESTORE_SOURCE_UNSAFE",
        "RESTORE_STAGE_CREATE_FAILED", "RESTORE_STAGE_FAILED",
        "RESTORE_PUBLISH_FAILED", "RESTORE_UNEXPECTED_FAILURE",
        "RESTORE_AUTHORITY_POST_PUBLISH_FAILED",
    }),
    "REJECTED": frozenset({
        "RESTORE_NOT_ELIGIBLE", "RESTORE_DESTINATION_EXISTS",
        "RESTORE_DESTINATION_INVALID", "RESTORE_DESTINATION_UNSAFE",
        "RESTORE_SOURCE_INVALID", "RESTORE_SOURCE_DESTINATION_OVERLAP",
        "RESTORE_AUTHORITY_REJECTED",
    }),
    "TIMED_OUT": frozenset({"RESTORE_TIMEOUT"}),
}
_EVENT_FIELDS = frozenset({
    "profile_id", "seq", "attempt_id", "event_type", "outcome",
    "reason_code", "source_manifest_sha256", "recorded_at_utc",
    "prev_digest", "digest",
})
_SNAPSHOT_FIELDS = frozenset({
    "schema_id", "owner_id", "profile_id", "through_seq",
    "through_digest", "events",
})
_EVENT_COLUMNS = (
    "profile_id", "seq", "attempt_id", "event_type", "outcome",
    "reason_code", "source_manifest_sha256", "recorded_at_utc",
    "prev_digest", "digest",
)


class ProfileRestoreAttemptHistoryError(RuntimeError):
    """Stable content-free error for journal-owner operations."""

    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


@dataclass(frozen=True)
class RestoreAttemptReceipt:
    attempt_id: str
    outcome: str
    seq: int
    digest: str


def _canonical_json(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def _profile_id(value: object) -> str:
    if type(value) is not str or _PROFILE_ID.fullmatch(value) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_PROFILE_ID_INVALID")
    return value


def _source_digest(value: object) -> str | None:
    if value is None:
        return None
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_SOURCE_DIGEST_INVALID")
    return value


def _event_digest(event_without_digest: dict[str, Any]) -> str:
    return hashlib.sha256(_canonical_json(event_without_digest)).hexdigest()


def _empty_snapshot(profile_id: str) -> dict[str, Any]:
    return {
        "schema_id": SNAPSHOT_SCHEMA_ID,
        "owner_id": OWNER_ID,
        "profile_id": profile_id,
        "through_seq": 0,
        "through_digest": None,
        "events": [],
    }


def _verification(
    *, status: str, detail_code: str | None, owner_id: str | None = None,
    profile_id: str | None = None, through_seq: int | None = None,
    through_digest: str | None = None, event_count: int | None = None,
    attempt_count: int | None = None, terminal_count: int | None = None,
    outcome_counts: dict[str, int] | None = None,
    snapshot_sha256: str | None = None,
) -> dict[str, Any]:
    return {
        "status": status,
        "detail_code": detail_code,
        "owner_id": owner_id,
        "profile_id": profile_id,
        "through_seq": through_seq,
        "through_digest": through_digest,
        "event_count": event_count,
        "attempt_count": attempt_count,
        "terminal_count": terminal_count,
        "outcome_counts": outcome_counts,
        "snapshot_sha256": snapshot_sha256,
        "restore_eligible": False,
    }
def _verify_backup_snapshot_unchecked(
    snapshot: object, *, expected_profile_id: str
) -> dict[str, Any]:
    """Pure-memory cold validator for one complete, profile-bound journal prefix.

    The result describes this owner closure only.  Even ``status == "PASS"``
    always carries ``restore_eligible=False`` and is never a restore gate.
    """
    try:
        expected = _profile_id(expected_profile_id)
    except ProfileRestoreAttemptHistoryError:
        return _verification(status="UNVERIFIED", detail_code="EXPECTED_PROFILE_INVALID")
    if type(snapshot) is not dict or set(snapshot) != _SNAPSHOT_FIELDS:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_SCHEMA_INVALID")
    if snapshot.get("schema_id") != SNAPSHOT_SCHEMA_ID:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_SCHEMA_INVALID")
    owner = snapshot.get("owner_id")
    if owner != OWNER_ID:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_OWNER_MISMATCH")
    try:
        profile_id = _profile_id(snapshot.get("profile_id"))
    except ProfileRestoreAttemptHistoryError:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_PROFILE_INVALID", owner_id=OWNER_ID)
    if profile_id != expected:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_PROFILE_MISMATCH", owner_id=OWNER_ID)

    through_seq = snapshot.get("through_seq")
    through_digest = snapshot.get("through_digest")
    events = snapshot.get("events")
    if type(through_seq) is not int or through_seq < 0:
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_SEQUENCE_INVALID",
            owner_id=OWNER_ID, profile_id=profile_id,
        )
    if through_seq > _MAX_EVENTS:
        return _verification(
            status="INCOMPLETE", detail_code="SNAPSHOT_LIMIT_EXCEEDED",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
        )
    if type(events) is not list:
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_EVENTS_INVALID",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
        )
    if len(events) > _MAX_EVENTS:
        return _verification(
            status="INCOMPLETE", detail_code="SNAPSHOT_LIMIT_EXCEEDED",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
        )
    if len(events) < through_seq:
        return _verification(
            status="INCOMPLETE", detail_code="SNAPSHOT_EVENTS_MISSING",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            event_count=len(events),
        )
    if len(events) > through_seq:
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_HEAD_MISMATCH",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            event_count=len(events),
        )
    if through_seq == 0:
        if through_digest is not None:
            return _verification(
                status="UNVERIFIED", detail_code="SNAPSHOT_HEAD_MISMATCH",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=0,
                through_digest=None, event_count=0,
            )
    elif type(through_digest) is not str or _SHA256.fullmatch(through_digest) is None:
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_HEAD_INVALID",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            event_count=len(events),
        )

    try:
        canonical_snapshot = _canonical_json(snapshot)
    except (TypeError, ValueError, OverflowError):
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_JSON_INVALID",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
        )
    if len(canonical_snapshot) + 1 > _MAX_SNAPSHOT_BYTES:
        return _verification(
            status="INCOMPLETE", detail_code="SNAPSHOT_LIMIT_EXCEEDED",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            event_count=len(events),
        )
    snapshot_sha256 = hashlib.sha256(canonical_snapshot + b"\n").hexdigest()

    previous_digest: str | None = None
    starts: dict[str, tuple[str | None, bool]] = {}
    outcome_counts = {outcome: 0 for outcome in TERMINAL_OUTCOMES}
    for expected_seq, raw_event in enumerate(events, 1):
        if type(raw_event) is not dict or set(raw_event) != _EVENT_FIELDS:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_SCHEMA_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        event = raw_event
        if event.get("profile_id") != profile_id:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_PROFILE_MISMATCH",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        seq = event.get("seq")
        if type(seq) is not int or seq < 1:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_SEQUENCE_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        if seq != expected_seq:
            return _verification(
                status="INCOMPLETE", detail_code="EVENT_SEQUENCE_GAP",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        attempt_id = event.get("attempt_id")
        if type(attempt_id) is not str or _ATTEMPT_ID.fullmatch(attempt_id) is None:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_ATTEMPT_ID_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        event_type = event.get("event_type")
        outcome = event.get("outcome")
        reason_code = event.get("reason_code")
        source_digest = event.get("source_manifest_sha256")
        recorded_at = event.get("recorded_at_utc")
        prev_digest = event.get("prev_digest")
        digest = event.get("digest")
        if source_digest is not None and (
            type(source_digest) is not str or _SHA256.fullmatch(source_digest) is None
        ):
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_SOURCE_DIGEST_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        if (
            type(recorded_at) is not str
            or _TIMESTAMP.fullmatch(recorded_at) is None
        ):
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_TIMESTAMP_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        try:
            datetime.strptime(recorded_at, "%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_TIMESTAMP_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        if prev_digest != previous_digest:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_CHAIN_MISMATCH",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        if event_type == "STARTED":
            if outcome != "STARTED" or reason_code is not None or attempt_id in starts:
                return _verification(
                    status="UNVERIFIED", detail_code="EVENT_ATTEMPT_PAIRING_INVALID",
                    owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                    event_count=len(events), snapshot_sha256=snapshot_sha256,
                )
        elif event_type == "TERMINAL":
            allowed_reasons = _REASON_CODES_BY_OUTCOME.get(outcome)
            if type(outcome) is not str or allowed_reasons is None or reason_code not in allowed_reasons:
                return _verification(
                    status="UNVERIFIED", detail_code="EVENT_OUTCOME_INVALID",
                    owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                    event_count=len(events), snapshot_sha256=snapshot_sha256,
                )
            if attempt_id not in starts or starts[attempt_id][1]:
                return _verification(
                    status="UNVERIFIED", detail_code="EVENT_ATTEMPT_PAIRING_INVALID",
                    owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                    event_count=len(events), snapshot_sha256=snapshot_sha256,
                )
            if starts[attempt_id][0] != source_digest:
                return _verification(
                    status="UNVERIFIED", detail_code="EVENT_ATTEMPT_BINDING_MISMATCH",
                    owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                    event_count=len(events), snapshot_sha256=snapshot_sha256,
                )
            starts[attempt_id] = (source_digest, True)
            outcome_counts[outcome] += 1
        else:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_TYPE_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        if type(digest) is not str or _SHA256.fullmatch(digest) is None:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_DIGEST_INVALID",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        without_digest = {key: value for key, value in event.items() if key != "digest"}
        if _event_digest(without_digest) != digest:
            return _verification(
                status="UNVERIFIED", detail_code="EVENT_DIGEST_MISMATCH",
                owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
                event_count=len(events), snapshot_sha256=snapshot_sha256,
            )
        previous_digest = digest
        if event_type == "STARTED":
            starts[attempt_id] = (source_digest, False)

    if previous_digest != through_digest:
        return _verification(
            status="UNVERIFIED", detail_code="SNAPSHOT_HEAD_MISMATCH",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            through_digest=through_digest, event_count=len(events),
            snapshot_sha256=snapshot_sha256,
        )
    terminal_count = sum(outcome_counts.values())
    attempt_count = len(starts)
    if terminal_count != attempt_count:
        return _verification(
            status="INCOMPLETE", detail_code="SNAPSHOT_TERMINAL_MISSING",
            owner_id=OWNER_ID, profile_id=profile_id, through_seq=through_seq,
            through_digest=through_digest, event_count=len(events),
            attempt_count=attempt_count, terminal_count=terminal_count,
            outcome_counts=outcome_counts, snapshot_sha256=snapshot_sha256,
        )
    return _verification(
        status="PASS", detail_code=None, owner_id=OWNER_ID, profile_id=profile_id,
        through_seq=through_seq, through_digest=through_digest,
        event_count=len(events), attempt_count=attempt_count,
        terminal_count=terminal_count, outcome_counts=outcome_counts,
        snapshot_sha256=snapshot_sha256,
    )
_OWNER_TABLE_SQL = """CREATE TABLE journal_owner (
    singleton INTEGER NOT NULL PRIMARY KEY CHECK (singleton = 1),
    schema_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    profile_id TEXT NOT NULL
) STRICT"""
_EVENTS_TABLE_SQL = """CREATE TABLE events (
    profile_id TEXT NOT NULL,
    seq INTEGER NOT NULL PRIMARY KEY CHECK (seq > 0),
    attempt_id TEXT NOT NULL,
    event_type TEXT NOT NULL CHECK (event_type IN ('STARTED', 'TERMINAL')),
    outcome TEXT NOT NULL CHECK (outcome IN ('STARTED', 'SUCCEEDED', 'FAILED', 'REJECTED', 'TIMED_OUT')),
    reason_code TEXT,
    source_manifest_sha256 TEXT,
    recorded_at_utc TEXT NOT NULL,
    prev_digest TEXT,
    digest TEXT NOT NULL,
    UNIQUE (attempt_id, event_type)
) STRICT"""
_TRIGGER_SQL = {
    "journal_owner_no_update": "CREATE TRIGGER journal_owner_no_update BEFORE UPDATE ON journal_owner BEGIN SELECT RAISE(ABORT, 'immutable'); END",
    "journal_owner_no_delete": "CREATE TRIGGER journal_owner_no_delete BEFORE DELETE ON journal_owner BEGIN SELECT RAISE(ABORT, 'immutable'); END",
    "journal_owner_no_insert": "CREATE TRIGGER journal_owner_no_insert BEFORE INSERT ON journal_owner WHEN EXISTS (SELECT 1 FROM journal_owner) BEGIN SELECT RAISE(ABORT, 'immutable'); END",
    "events_no_update": "CREATE TRIGGER events_no_update BEFORE UPDATE ON events BEGIN SELECT RAISE(ABORT, 'append-only'); END",
    "events_no_delete": "CREATE TRIGGER events_no_delete BEFORE DELETE ON events BEGIN SELECT RAISE(ABORT, 'append-only'); END",
}
_EXPECTED_TABLES = frozenset({"journal_owner", "events"})


def _journal_path(profile_id: str, *, create: bool) -> Path | None:
    data_root = Path(runtime_paths.user_data_dir()).expanduser().absolute()
    try:
        root_info = assert_owned_directory(data_root, allow_missing=True)
        if create:
            data_root.mkdir(parents=True, exist_ok=True)
            assert_owned_directory(data_root)
        elif root_info is None:
            return None
        history_dir = data_root / "restore_attempt_history"
        history_info = assert_owned_directory(history_dir, allow_missing=True)
        if create:
            history_dir.mkdir(parents=True, exist_ok=True)
            assert_owned_directory(history_dir)
        elif history_info is None:
            return None
        filename = hashlib.sha256(profile_id.encode("ascii")).hexdigest() + ".sqlite3"
        database = history_dir / filename
        assert_sqlite_owned_paths(database, allow_missing=True)
        if not create:
            try:
                database.lstat()
            except FileNotFoundError:
                for suffix in ("-journal", "-wal", "-shm"):
                    try:
                        Path(str(database) + suffix).lstat()
                    except FileNotFoundError:
                        continue
                    raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID") from None
                return None
        return database
    except ProfileRestoreAttemptHistoryError:
        raise
    except (OSError, PathGuardError, ValueError, RuntimeError):
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None


def _journal_guard_root(profile_id: str) -> Path:
    """Return the stable per-profile guard root shared by append and backup cut."""
    database = _journal_path(profile_id, create=True)
    assert database is not None
    data_root = Path(runtime_paths.user_data_dir()).expanduser().absolute()
    guard_parent = database.parent / ".profile-leases"
    guard_root = guard_parent / database.stem
    try:
        assert_owned_directory(guard_parent, allow_missing=True)
        guard_parent.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(guard_parent)
        assert_owned_directory(guard_root, allow_missing=True)
        guard_root.mkdir(exist_ok=True)
        before_resolve = assert_owned_directory(guard_root)
        # Runtime data directories may be redirected by the host OS (for
        # example, packaged Windows app storage). ProfileLease rejects an
        # alias whose ancestry resolves through a link, so pin the same stable
        # directory to its verified physical path before acquiring it.
        resolved_guard_root = guard_root.resolve(strict=True)
        after_resolve = assert_owned_directory(resolved_guard_root)
        resolved_data_root = data_root.resolve(strict=True)
        if (
            before_resolve is None
            or after_resolve is None
            or (before_resolve.st_dev, before_resolve.st_ino)
            != (after_resolve.st_dev, after_resolve.st_ino)
            or not resolved_guard_root.is_relative_to(resolved_data_root)
        ):
            raise PathGuardError("auxiliary profile lease root changed during resolution")
        return resolved_guard_root
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreAttemptHistoryError(
            "PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE"
        ) from exc


@contextmanager
def backup_snapshot_guard(*, target_profile_id: str):
    """Freeze this profile-ID journal while its bytes are part of a profile cut.

    This auxiliary lease is separate from the financial profile Lease because
    the journal lives in the user-data directory. All append entry points use
    the same lease root, so a backup cannot capture an older journal prefix
    while a restore attempt commits during the profile snapshot barrier.
    """
    profile_id = _profile_id(target_profile_id)
    lease = ProfileLease.acquire(_journal_guard_root(profile_id))
    try:
        yield lease
    finally:
        lease.close()


def _store_objects(db: sqlite3.Connection) -> tuple[set[str], set[str], set[str]]:
    rows = db.execute(
        "SELECT type, name FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
    ).fetchall()
    return (
        {name for kind, name in rows if kind == "table"},
        {name for kind, name in rows if kind == "trigger"},
        {name for kind, name in rows if kind not in {"table", "trigger"}},
    )


def _validate_store(db: sqlite3.Connection, profile_id: str) -> None:
    tables, triggers, other = _store_objects(db)
    if tables != _EXPECTED_TABLES or triggers != frozenset(_TRIGGER_SQL) or other:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_SCHEMA_INVALID")
    owner_columns = tuple(row[1] for row in db.execute("PRAGMA table_info(journal_owner)"))
    event_columns = tuple(row[1] for row in db.execute("PRAGMA table_info(events)"))
    if owner_columns != ("singleton", "schema_id", "owner_id", "profile_id") or event_columns != _EVENT_COLUMNS:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_SCHEMA_INVALID")
    owner_rows = db.execute(
        "SELECT singleton, schema_id, owner_id, profile_id FROM journal_owner"
    ).fetchall()
    if owner_rows != [(1, SNAPSHOT_SCHEMA_ID, OWNER_ID, profile_id)]:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_OWNER_MISMATCH")
    expected_triggers = set(_TRIGGER_SQL)
    actual_triggers = {
        row[0]: " ".join(str(row[1]).split()).casefold()
        for row in db.execute("SELECT name, sql FROM sqlite_master WHERE type='trigger'")
    }
    if set(actual_triggers) != expected_triggers or any(
        actual_triggers[name] != " ".join(sql.split()).casefold()
        for name, sql in _TRIGGER_SQL.items()
    ):
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_SCHEMA_INVALID")


def _initialize_store(db: sqlite3.Connection, profile_id: str) -> None:
    tables, triggers, other = _store_objects(db)
    if not tables and not triggers and not other:
        db.execute(_OWNER_TABLE_SQL)
        db.execute(_EVENTS_TABLE_SQL)
        for sql in _TRIGGER_SQL.values():
            db.execute(sql)
        db.execute(
            "INSERT INTO journal_owner(singleton, schema_id, owner_id, profile_id) VALUES(1, ?, ?, ?)",
            (SNAPSHOT_SCHEMA_ID, OWNER_ID, profile_id),
        )
    _validate_store(db, profile_id)


def _connect_writer(profile_id: str) -> sqlite3.Connection:
    path = _journal_path(profile_id, create=True)
    assert path is not None
    try:
        assert_sqlite_owned_paths(path, allow_missing=True)
        db = sqlite3.connect(path, timeout=_SQLITE_TIMEOUT_SECONDS, isolation_level=None)
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA synchronous=FULL")
        db.execute(f"PRAGMA busy_timeout={int(_SQLITE_TIMEOUT_SECONDS * 1000)}")
        deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        db.execute("BEGIN IMMEDIATE")
        _initialize_store(db, profile_id)
        assert_sqlite_owned_paths(path)
        return db
    except ProfileRestoreAttemptHistoryError:
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        raise
    except sqlite3.Error as exc:
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        if time.monotonic() >= locals().get("deadline", float("inf")) or getattr(exc, "sqlite_errorcode", None) in {
            sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT,
        }:
            code = "PROFILE_RESTORE_ATTEMPT_TIMEOUT"
        else:
            code = "PROFILE_RESTORE_ATTEMPT_STORE_INVALID"
        raise ProfileRestoreAttemptHistoryError(code) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None


def _connect_reader(profile_id: str) -> tuple[sqlite3.Connection | None, Path | None]:
    path = _journal_path(profile_id, create=False)
    if path is None:
        return None, None
    deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
    try:
        db = sqlite3.connect(
            path.resolve(strict=True).as_uri() + "?mode=ro",
            uri=True, timeout=_SQLITE_TIMEOUT_SECONDS, isolation_level=None,
        )
        db.execute("PRAGMA query_only=ON")
        db.execute(f"PRAGMA busy_timeout={int(_SQLITE_TIMEOUT_SECONDS * 1000)}")
        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
        db.execute("BEGIN")
        _validate_store(db, profile_id)
        return db, path
    except ProfileRestoreAttemptHistoryError:
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        raise
    except sqlite3.Error as exc:
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        if time.monotonic() >= deadline or getattr(exc, "sqlite_errorcode", None) in {
            sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT,
        }:
            code = "PROFILE_RESTORE_ATTEMPT_TIMEOUT"
        else:
            code = "PROFILE_RESTORE_ATTEMPT_STORE_INVALID"
        raise ProfileRestoreAttemptHistoryError(code) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        try:
            db.close()  # type: ignore[possibly-undefined]
        except Exception:
            pass
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None


def _event_from_row(row: tuple[Any, ...]) -> dict[str, Any]:
    return dict(zip(_EVENT_COLUMNS, row, strict=True))


def _read_all_events(db: sqlite3.Connection, profile_id: str) -> list[dict[str, Any]]:
    cursor = db.execute(
        "SELECT profile_id, seq, attempt_id, event_type, outcome, reason_code, "
        "source_manifest_sha256, recorded_at_utc, prev_digest, digest "
        "FROM events ORDER BY seq LIMIT ?", (_MAX_EVENTS + 1,),
    )
    rows = cursor.fetchmany(_MAX_EVENTS + 1)
    if len(rows) > _MAX_EVENTS:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_LIMIT_EXCEEDED")
    events = [_event_from_row(row) for row in rows]
    return events


def _snapshot_from_events(profile_id: str, events: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "schema_id": SNAPSHOT_SCHEMA_ID,
        "owner_id": OWNER_ID,
        "profile_id": profile_id,
        "through_seq": events[-1]["seq"] if events else 0,
        "through_digest": events[-1]["digest"] if events else None,
        "events": events,
    }
def _event_at(
    *, profile_id: str, seq: int, attempt_id: str, event_type: str,
    outcome: str, reason_code: str | None, source_manifest_sha256: str | None,
    prev_digest: str | None,
) -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    event: dict[str, Any] = {
        "profile_id": profile_id,
        "seq": seq,
        "attempt_id": attempt_id,
        "event_type": event_type,
        "outcome": outcome,
        "reason_code": reason_code,
        "source_manifest_sha256": source_manifest_sha256,
        "recorded_at_utc": now.strftime("%Y-%m-%dT%H:%M:%S.")
        + f"{now.microsecond:06d}Z",
        "prev_digest": prev_digest,
    }
    event["digest"] = _event_digest(event)
    return event


def _insert_event(db: sqlite3.Connection, event: dict[str, Any]) -> None:
    db.execute(
        "INSERT INTO events(profile_id, seq, attempt_id, event_type, outcome, reason_code, "
        "source_manifest_sha256, recorded_at_utc, prev_digest, digest) "
        "VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        tuple(event[column] for column in _EVENT_COLUMNS),
    )


def _snapshot_for_write(db: sqlite3.Connection, profile_id: str) -> dict[str, Any]:
    events = _read_all_events(db, profile_id)
    snapshot = _snapshot_from_events(profile_id, events)
    result = verify_backup_snapshot(snapshot, expected_profile_id=profile_id)
    if result["status"] == "UNVERIFIED":
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    if result["status"] == "INCOMPLETE" and result["detail_code"] != "SNAPSHOT_TERMINAL_MISSING":
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_HISTORY_INCOMPLETE")
    return snapshot


def _rollback_close(db: sqlite3.Connection | None) -> None:
    if db is None:
        return
    try:
        db.rollback()
    except sqlite3.Error:
        pass
    try:
        db.close()
    except sqlite3.Error:
        pass


def _sqlite_error(exc: sqlite3.Error, *, deadline: float | None = None) -> ProfileRestoreAttemptHistoryError:
    busy_codes = {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED, sqlite3.SQLITE_INTERRUPT}
    if (deadline is not None and time.monotonic() >= deadline) or getattr(exc, "sqlite_errorcode", None) in busy_codes:
        return ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_TIMEOUT")
    return ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID")


def begin_attempt(
    *, target_profile_id: str, source_manifest_sha256: str | None = None
) -> RestoreAttemptReceipt:
    """Append STARTED and return its opaque attempt identifier."""
    profile_id = _profile_id(target_profile_id)
    source_digest = _source_digest(source_manifest_sha256)
    db: sqlite3.Connection | None = None
    journal_lease: ProfileLease | None = None
    deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
    try:
        journal_lease = ProfileLease.acquire(_journal_guard_root(profile_id))
        db = _connect_writer(profile_id)
        snapshot = _snapshot_for_write(db, profile_id)
        events = snapshot["events"]
        verification = verify_backup_snapshot(snapshot, expected_profile_id=profile_id)
        open_count = int(verification["attempt_count"] or 0) - int(verification["terminal_count"] or 0)
        if len(events) + 1 + open_count + 1 > _MAX_EVENTS:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_LIMIT_EXCEEDED")
        seq = len(events) + 1
        prev_digest = events[-1]["digest"] if events else None
        attempt_id = str(uuid.uuid4())
        event = _event_at(
            profile_id=profile_id, seq=seq, attempt_id=attempt_id,
            event_type="STARTED", outcome="STARTED", reason_code=None,
            source_manifest_sha256=source_digest, prev_digest=prev_digest,
        )
        _insert_event(db, event)
        db.commit()
        return RestoreAttemptReceipt(attempt_id, "STARTED", seq, event["digest"])
    except ProfileRestoreAttemptHistoryError:
        _rollback_close(db)
        raise
    except sqlite3.Error as exc:
        _rollback_close(db)
        raise _sqlite_error(exc, deadline=deadline) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None
    except Exception:
        _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID") from None
    finally:
        if db is not None:
            try:
                db.close()
            except sqlite3.Error:
                pass
        if journal_lease is not None:
            journal_lease.close()


def append_outcome(
    *, target_profile_id: str, attempt_id: str, outcome: str, reason_code: str
) -> RestoreAttemptReceipt:
    """Append exactly one terminal result for a previously started attempt."""
    profile_id = _profile_id(target_profile_id)
    if type(attempt_id) is not str or _ATTEMPT_ID.fullmatch(attempt_id) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_ID_INVALID")
    allowed = _REASON_CODES_BY_OUTCOME.get(outcome) if type(outcome) is str else None
    if allowed is None or outcome not in TERMINAL_OUTCOMES or type(reason_code) is not str or reason_code not in allowed:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_OUTCOME_INVALID")
    db: sqlite3.Connection | None = None
    journal_lease: ProfileLease | None = None
    deadline = time.monotonic() + _OPERATION_TIMEOUT_SECONDS
    try:
        journal_lease = ProfileLease.acquire(_journal_guard_root(profile_id))
        db = _connect_writer(profile_id)
        snapshot = _snapshot_for_write(db, profile_id)
        events = snapshot["events"]
        start = next((event for event in events if event["attempt_id"] == attempt_id and event["event_type"] == "STARTED"), None)
        terminal = next((event for event in events if event["attempt_id"] == attempt_id and event["event_type"] == "TERMINAL"), None)
        if start is None:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_NOT_FOUND")
        if terminal is not None:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_ALREADY_TERMINAL")
        if len(events) >= _MAX_EVENTS:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_LIMIT_EXCEEDED")
        seq = len(events) + 1
        event = _event_at(
            profile_id=profile_id, seq=seq, attempt_id=attempt_id,
            event_type="TERMINAL", outcome=outcome, reason_code=reason_code,
            source_manifest_sha256=start["source_manifest_sha256"],
            prev_digest=events[-1]["digest"] if events else None,
        )
        _insert_event(db, event)
        db.commit()
        return RestoreAttemptReceipt(attempt_id, outcome, seq, event["digest"])
    except ProfileRestoreAttemptHistoryError:
        _rollback_close(db)
        raise
    except sqlite3.Error as exc:
        _rollback_close(db)
        raise _sqlite_error(exc, deadline=deadline) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None
    except Exception:
        _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID") from None
    finally:
        if db is not None:
            try:
                db.close()
            except sqlite3.Error:
                pass
        if journal_lease is not None:
            journal_lease.close()


def export_backup_snapshot(*, target_profile_id: str) -> dict[str, Any]:
    """Export one complete read-only SQLite snapshot for the requested profile."""
    profile_id = _profile_id(target_profile_id)
    db: sqlite3.Connection | None = None
    try:
        db, _path = _connect_reader(profile_id)
        if db is None:
            return _empty_snapshot(profile_id)
        events = _read_all_events(db, profile_id)
        snapshot = _snapshot_from_events(profile_id, events)
        result = verify_backup_snapshot(snapshot, expected_profile_id=profile_id)
        if result["status"] == "INCOMPLETE":
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_HISTORY_INCOMPLETE")
        if result["status"] != "PASS":
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
        if len(_canonical_json(snapshot)) + 1 > _MAX_SNAPSHOT_BYTES:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_LIMIT_EXCEEDED")
        db.commit()
        return snapshot
    except ProfileRestoreAttemptHistoryError:
        if db is not None:
            _rollback_close(db)
        raise
    except sqlite3.Error as exc:
        if db is not None:
            _rollback_close(db)
        raise _sqlite_error(exc) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        if db is not None:
            _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None
    except Exception:
        if db is not None:
            _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID") from None
    finally:
        if db is not None:
            try:
                db.close()
            except sqlite3.Error:
                pass
def _unique_cursor_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate cursor key")
        result[key] = value
    return result


def _encode_cursor(
    *, profile_id: str, through_seq: int, through_digest: str | None,
    after_seq: int, after_digest: str | None,
) -> str:
    body = {
        "schema_id": _PAGE_SCHEMA_ID,
        "profile_id": profile_id,
        "through_seq": through_seq,
        "through_digest": through_digest,
        "after_seq": after_seq,
        "after_digest": after_digest,
    }
    return base64.urlsafe_b64encode(_canonical_json(body)).decode("ascii").rstrip("=")


def _decode_cursor(value: object, profile_id: str) -> dict[str, Any]:
    if type(value) is not str or not value or len(value) > 2048:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    try:
        encoded = value.encode("ascii")
        raw = base64.b64decode(encoded + b"=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_cursor_object)
    except (ValueError, UnicodeError, json.JSONDecodeError):
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID") from None
    if type(body) is not dict or set(body) != {
        "schema_id", "profile_id", "through_seq", "through_digest", "after_seq", "after_digest",
    }:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    if body["schema_id"] != _PAGE_SCHEMA_ID or body["profile_id"] != profile_id:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    if (
        type(body["through_seq"]) is not int or body["through_seq"] < 1
        or body["through_seq"] > _MAX_EVENTS
        or type(body["after_seq"]) is not int or body["after_seq"] < 0
        or body["after_seq"] >= body["through_seq"]
    ):
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    for key in ("through_digest", "after_digest"):
        digest = body[key]
        if type(digest) is not str or _SHA256.fullmatch(digest) is None:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    if body["after_seq"] == 0 and body["after_digest"] is not None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
    return body


def _validate_page_event(
    event: dict[str, Any], *, profile_id: str, seq: int, prev_digest: str | None
) -> None:
    if set(event) != _EVENT_FIELDS or event.get("profile_id") != profile_id:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    if type(event.get("seq")) is not int or event["seq"] != seq:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_HISTORY_INCOMPLETE")
    attempt_id = event.get("attempt_id")
    if type(attempt_id) is not str or _ATTEMPT_ID.fullmatch(attempt_id) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    event_type = event.get("event_type")
    outcome = event.get("outcome")
    reason_code = event.get("reason_code")
    if event_type == "STARTED":
        valid = outcome == "STARTED" and reason_code is None
    elif event_type == "TERMINAL" and type(outcome) is str:
        valid = reason_code in _REASON_CODES_BY_OUTCOME.get(outcome, ())
    else:
        valid = False
    if not valid:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    source_digest = event.get("source_manifest_sha256")
    if source_digest is not None and (type(source_digest) is not str or _SHA256.fullmatch(source_digest) is None):
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    recorded_at = event.get("recorded_at_utc")
    if type(recorded_at) is not str or _TIMESTAMP.fullmatch(recorded_at) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    try:
        datetime.strptime(recorded_at, "%Y-%m-%dT%H:%M:%S.%fZ")
    except ValueError:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID") from None
    if event.get("prev_digest") != prev_digest:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    digest = event.get("digest")
    if type(digest) is not str or _SHA256.fullmatch(digest) is None:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
    if _event_digest({key: value for key, value in event.items() if key != "digest"}) != digest:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")


def query_attempts(
    *, target_profile_id: str, cursor: str | None = None,
    limit: int = _DEFAULT_PAGE_SIZE,
) -> dict[str, Any]:
    """Read one bounded, stable-prefix page using an opaque continuation cursor."""
    profile_id = _profile_id(target_profile_id)
    if type(limit) is not int or not 1 <= limit <= _MAX_PAGE_SIZE:
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_PAGE_LIMIT_INVALID")
    cursor_body = _decode_cursor(cursor, profile_id) if cursor is not None else None
    db: sqlite3.Connection | None = None
    try:
        db, _path = _connect_reader(profile_id)
        if db is None:
            return {
                "schema_id": _PAGE_SCHEMA_ID,
                "profile_id": profile_id,
                "through_seq": 0,
                "through_digest": None,
                "events": [],
                "next_cursor": None,
            }
        count = db.execute("SELECT COUNT(*) FROM events").fetchone()[0]
        head = db.execute("SELECT seq, digest FROM events ORDER BY seq DESC LIMIT 1").fetchone()
        if count > _MAX_EVENTS:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_LIMIT_EXCEEDED")
        if (head is None and count != 0) or (head is not None and (type(head[0]) is not int or head[0] != count)):
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_HISTORY_INCOMPLETE")
        current_seq = int(head[0]) if head is not None else 0
        current_digest = head[1] if head is not None else None
        if current_digest is not None and (type(current_digest) is not str or _SHA256.fullmatch(current_digest) is None):
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
        if cursor_body is None:
            through_seq = current_seq
            through_digest = current_digest
            after_seq = 0
            after_digest = None
        else:
            through_seq = cursor_body["through_seq"]
            through_digest = cursor_body["through_digest"]
            after_seq = cursor_body["after_seq"]
            after_digest = cursor_body["after_digest"]
            if through_seq > current_seq:
                raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
            if through_seq:
                row = db.execute("SELECT digest FROM events WHERE seq=?", (through_seq,)).fetchone()
                if row is None or row[0] != through_digest:
                    raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
            if after_seq:
                row = db.execute("SELECT digest FROM events WHERE seq=?", (after_seq,)).fetchone()
                if row is None or row[0] != after_digest:
                    raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CURSOR_INVALID")
        rows = db.execute(
            "SELECT profile_id, seq, attempt_id, event_type, outcome, reason_code, "
            "source_manifest_sha256, recorded_at_utc, prev_digest, digest "
            "FROM events WHERE seq > ? AND seq <= ? ORDER BY seq LIMIT ?",
            (after_seq, through_seq, limit + 1),
        ).fetchmany(limit + 1)
        has_more = len(rows) > limit
        page_rows = rows[:limit]
        events = [_event_from_row(row) for row in page_rows]
        prior_digest = after_digest
        for offset, event in enumerate(events, 1):
            _validate_page_event(
                event, profile_id=profile_id, seq=after_seq + offset,
                prev_digest=prior_digest,
            )
            prior_digest = event["digest"]
        if after_seq + len(events) == through_seq and prior_digest != through_digest:
            raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_CHAIN_INVALID")
        next_cursor = None
        if has_more and events:
            next_cursor = _encode_cursor(
                profile_id=profile_id, through_seq=through_seq,
                through_digest=through_digest, after_seq=events[-1]["seq"],
                after_digest=events[-1]["digest"],
            )
        db.commit()
        return {
            "schema_id": _PAGE_SCHEMA_ID,
            "profile_id": profile_id,
            "through_seq": through_seq,
            "through_digest": through_digest,
            "events": events,
            "next_cursor": next_cursor,
        }
    except ProfileRestoreAttemptHistoryError:
        if db is not None:
            _rollback_close(db)
        raise
    except sqlite3.Error as exc:
        if db is not None:
            _rollback_close(db)
        raise _sqlite_error(exc) from None
    except (OSError, PathGuardError, ValueError, RuntimeError):
        if db is not None:
            _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE") from None
    except Exception:
        if db is not None:
            _rollback_close(db)
        raise ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_STORE_INVALID") from None
    finally:
        if db is not None:
            try:
                db.close()
            except sqlite3.Error:
                pass


__all__ = [
    "OWNER_ID",
    "SNAPSHOT_SCHEMA_ID",
    "TERMINAL_OUTCOMES",
    "ProfileRestoreAttemptHistoryError",
    "RestoreAttemptReceipt",
    "begin_attempt",
    "append_outcome",
    "query_attempts",
    "export_backup_snapshot",
    "verify_backup_snapshot",
]
# Malformed in-memory objects fail closed without exposing parser/runtime text.
def verify_backup_snapshot(
    snapshot: object, *, expected_profile_id: str
) -> dict[str, Any]:
    try:
        return _verify_backup_snapshot_unchecked(
            snapshot, expected_profile_id=expected_profile_id
        )
    except Exception:
        return _verification(status="UNVERIFIED", detail_code="SNAPSHOT_INVALID")
