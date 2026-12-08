"""Bounded, ephemeral discovery of original reassembly Session archives.

The cache holds directory iterators and file locators, never financial state.
Archive plans remain unverified history because their old terminal anchor was
not preserved by the original reassembly protocol.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import secrets
from threading import RLock
import time

from aq_next.execution.close_available_directory import _project
from aq_next.paper_account_assembly import reassembly_session_archive_kind
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.ledger import canonical
from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLease


SCAN_LIMIT = 256
TTL_SECONDS = 120
MAX_SCANS = 16
MAX_ACCOUNT_SCANS = 4
MAX_REFS = 128
MAX_ACCOUNT_REFS = 64


class CloseAvailableArchiveError(RuntimeError):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _directory_identity(profile):
    state = assert_owned_directory(profile)
    return (state.st_dev, state.st_ino, state.st_mtime_ns, state.st_ctime_ns)


def _file_identity(path):
    state = assert_regular_owned_file(path)
    return (state.st_dev, state.st_ino, state.st_size, state.st_mtime_ns, state.st_ctime_ns)


def _context(profile_dir, lease, account_id):
    if type(lease) is not ProfileLease:
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_LEASE_REQUIRED")
    lease.assert_owner()
    profile = Path(profile_dir).absolute()
    try:
        identity = _directory_identity(profile)
    except (OSError, ValueError) as exc:
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_PATH_UNTRUSTED") from exc
    profile = profile.resolve(strict=True)
    if profile != lease.profile_root.resolve(strict=True):
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_PROFILE_MISMATCH")
    if type(account_id) is not str or not account_id:
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_ACCOUNT_INVALID")
    # Retain the exact bounded owner reference rather than its recyclable id;
    # a reopened lifecycle must rediscover its archive locators.
    return profile, identity, (str(profile), account_id, lease, lease.lifecycle_generation)


def _scandir(profile):
    try:
        return os.scandir(profile)
    except OSError as exc:
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_UNAVAILABLE") from exc


def _limit(value):
    if type(value) is not int or not 1 <= value <= 50:
        raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_LIMIT_INVALID")


def _token(value, code):
    if type(value) is not str or not value or len(value) > 4096:
        raise CloseAvailableArchiveError(code)


def _error_code(exc):
    code = getattr(exc, "code", None)
    if code is None and len(getattr(exc, "args", ())) == 1:
        code = exc.args[0]
    if type(code) is str and code.isascii() and code.replace("_", "").isalnum() and len(code) <= 96:
        return code
    return "CLOSE_AVAILABLE_ARCHIVE_UNREADABLE"


@dataclass
class _Scan:
    binding: tuple
    profile: Path
    directory_identity: tuple
    iterator: object
    expires: float
    limit: int
    pending: str
    phase: str = "SIDECAR_PREFLIGHT"
    sidecars: bool = False
    last_cursor: str | None = None
    last_page: dict | None = None


@dataclass
class _Reference:
    binding: tuple
    path: Path
    directory_identity: tuple
    file_identity: tuple
    session_id: str
    expires: float


class _ArchiveCatalog:
    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.lock = RLock()
        self.scans = []
        self.references = {}

    def _drop(self, scan):
        if scan.iterator is not None:
            scan.iterator.close()
            scan.iterator = None
        self.scans.remove(scan)

    def _expire(self, now):
        for scan in tuple(self.scans):
            if scan.expires <= now:
                self._drop(scan)
        for token, reference in tuple(self.references.items()):
            if reference.expires <= now:
                del self.references[token]

    def _reference(self, scan, path, identity, session_id, now):
        same = [key for key, ref in self.references.items() if ref.binding[:2] == scan.binding[:2]]
        while len(same) >= MAX_ACCOUNT_REFS:
            del self.references[same.pop(0)]
        while len(self.references) >= MAX_REFS:
            del self.references[next(iter(self.references))]
        token = "CAA-" + secrets.token_urlsafe(24)
        self.references[token] = _Reference(scan.binding, path, scan.directory_identity, identity, session_id, now + TTL_SECONDS)
        return token

    def discover(self, profile_dir, *, profile_lease, account_id, cursor=None, limit=20):
        _limit(limit)
        if cursor is not None:
            _token(cursor, "CLOSE_AVAILABLE_ARCHIVE_CURSOR_INVALID")
        with profile_lease.operation(), self.lock:
            profile, identity, binding = _context(profile_dir, profile_lease, account_id)
            now = self.clock()
            self._expire(now)
            if cursor is None:
                same = [scan for scan in self.scans if scan.binding[:2] == binding[:2]]
                while len(same) >= MAX_ACCOUNT_SCANS:
                    self._drop(same.pop(0))
                while len(self.scans) >= MAX_SCANS:
                    self._drop(self.scans[0])
                scan = _Scan(binding, profile, identity, _scandir(profile), now + TTL_SECONDS,
                             limit, "CAS-" + secrets.token_urlsafe(24))
                self.scans.append(scan)
                cursor = scan.pending
            else:
                scan = next((item for item in self.scans if cursor in {item.pending, item.last_cursor}), None)
                if scan is None:
                    raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_CURSOR_EXPIRED")
                if scan.binding != binding or scan.limit != limit:
                    raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_CURSOR_INVALID")
                if scan.directory_identity != identity:
                    self._drop(scan)
                    raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED")
                if cursor == scan.last_cursor:
                    # Only the most recent response is retained; older cursors
                    # expire explicitly instead of silently skipping entries.
                    return json.loads(canonical(scan.last_page))
            items, scanned = [], 0
            try:
                while scanned < SCAN_LIMIT and len(items) < limit and scan.phase != "COMPLETE":
                    try:
                        entry = next(scan.iterator)
                    except StopIteration:
                        scan.iterator.close()
                        scan.iterator = None
                        if _directory_identity(profile) != scan.directory_identity:
                            raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED")
                        if scan.phase == "SIDECAR_PREFLIGHT":
                            scan.phase = "ARCHIVES"
                            scan.iterator = _scandir(profile)
                            continue
                        scan.phase = "COMPLETE"
                        break
                    scanned += 1
                    kind = reassembly_session_archive_kind(entry.name)
                    if scan.phase == "SIDECAR_PREFLIGHT":
                        if kind == "SESSION_SIDECAR":
                            scan.sidecars = True
                        continue
                    if kind != "SESSION":
                        continue
                    item = {
                        "archive_ref": None, "archive_name": entry.name,
                        "account_id": account_id, "session_id": None,
                        "read_only": True, "plan_readable": False,
                        "verification_status": "UNVERIFIED", "verification_reasons": [],
                        "error_code": None,
                    }
                    if scan.sidecars:
                        item["error_code"] = "ARCHIVE_SIDECAR_UNRESOLVED"
                        item["verification_reasons"] = ["ARCHIVE_SIDECAR_UNRESOLVED"]
                    else:
                        try:
                            # Archive discovery must not permanently pin every
                            # historical leaf in the live financial Lease's
                            # store cache. The original Session reader checks
                            # this exact root child and its file identity.
                            path = profile / entry.name
                            file_identity = _file_identity(path)
                            details = PaperSessionStore.inspect_archived_close_available_session(
                                profile_lease=profile_lease, account_id=account_id, archive_path=path,
                                expected_file_identity=file_identity,
                                archive_directory_identity=scan.directory_identity,
                            )
                            item.update(
                                session_id=details["session_id"], plan_readable=True,
                                verification_reasons=details["verification_reasons"],
                            )
                            item["archive_ref"] = self._reference(scan, path, file_identity, details["session_id"], now)
                        except Exception as exc:
                            item["error_code"] = _error_code(exc)
                            item["verification_reasons"] = [item["error_code"]]
                    items.append(item)
                if _directory_identity(profile) != scan.directory_identity:
                    raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED")
            except BaseException:
                self._drop(scan)
                raise
            next_cursor = None if scan.phase == "COMPLETE" else "CAS-" + secrets.token_urlsafe(24)
            page = {
                "schema": "AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1",
                "account_id": account_id, "read_only": True,
                "source": "REASSEMBLY_SESSION_ARCHIVES", "discovery_scope": "IDENTITY_PINNED_DIRECTORY_SCAN",
                "scan_phase": scan.phase, "items": items, "next_cursor": next_cursor,
                "readiness": ("SCANNING" if scan.phase == "SIDECAR_PREFLIGHT" else
                              "UNVERIFIED_BLOCKED" if scan.sidecars else "READY"),
                "discovery_issues": ["ARCHIVE_SIDECAR_UNRESOLVED"] if scan.sidecars else [],
                "limit": limit, "scanned_count": scanned, "scan_limit": SCAN_LIMIT,
                "locator_ttl_seconds": TTL_SECONDS,
            }
            scan.last_cursor, scan.last_page, scan.pending = cursor, page, next_cursor
            return json.loads(canonical(page))

    def read(self, profile_dir, *, profile_lease, account_id, archive_ref, cursor=None, limit=20):
        _limit(limit)
        _token(archive_ref, "CLOSE_AVAILABLE_ARCHIVE_REF_INVALID")
        with profile_lease.operation(), self.lock:
            profile, directory_identity, binding = _context(profile_dir, profile_lease, account_id)
            self._expire(self.clock())
            ref = self.references.get(archive_ref)
            if ref is None:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED")
            if ref.binding != binding:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_REF_INVALID")
            if directory_identity != ref.directory_identity:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED")
            try:
                current_identity = _file_identity(ref.path)
            except (OSError, ValueError) as exc:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED") from exc
            if current_identity != ref.file_identity:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED")
            page = PaperSessionStore.list_archived_close_available_plans(
                profile_lease=profile_lease, account_id=account_id, archive_path=ref.path,
                cursor=cursor, limit=limit, expected_file_identity=ref.file_identity,
                archive_directory_identity=ref.directory_identity,
            )
            if page["session_id"] != ref.session_id or _directory_identity(profile) != ref.directory_identity:
                raise CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_FILE_CHANGED")
            items = []
            for row in page["items"]:
                item = _project(row, account_id, ref.session_id, None)
                item.update(
                    source="ARCHIVED_SESSION", verification_status="UNVERIFIED",
                    verification_reasons=page["verification_reasons"],
                    # The eight-instrument summary is for display only. Keep
                    # the original bounded Session payload for full exports;
                    # it is an unverified historical plan, not a fill result.
                    plan=row["plan"] if item["record_status"] == "VALID" else None,
                    result_locator=None,
                    archive_locator={"archive_ref": archive_ref, "session_id": ref.session_id,
                                     "sequence": row["sequence"], "command_key": row.get("command_key")},
                    error_code=row.get("error_code") or "ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE",
                )
                # Archive proof state is not an active recovery notification.
                for key in ("state_digest", "attention_digest"):
                    item[key] = hashlib.sha256(canonical({
                        "prior": item[key], "source": "ARCHIVED_SESSION",
                        "verification_reasons": page["verification_reasons"],
                    }).encode()).hexdigest()
                items.append(item)
            return {
                "schema": "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1", "account_id": account_id,
                "session_id": ref.session_id, "archive_ref": archive_ref,
                "source": "ARCHIVED_SESSION", "read_only": True, "order": "SEQUENCE_DESC",
                "verification_status": "UNVERIFIED", "verification_reasons": page["verification_reasons"],
                "financial_state_scope": "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN",
                "through": page["through"], "items": items, "next_cursor": page["next_cursor"],
                "limit": page["limit"], "scanned_count": page["scanned_count"], "scan_limit": page["scan_limit"],
            }


_CATALOG = _ArchiveCatalog()


def list_close_available_archives(profile_dir, *, profile_lease, account_id, cursor=None, limit=20):
    return _CATALOG.discover(profile_dir, profile_lease=profile_lease, account_id=account_id, cursor=cursor, limit=limit)


def list_archived_close_available_results(profile_dir, *, profile_lease, account_id, archive_ref, cursor=None, limit=20):
    return _CATALOG.read(profile_dir, profile_lease=profile_lease, account_id=account_id,
                         archive_ref=archive_ref, cursor=cursor, limit=limit)


__all__ = ["list_close_available_archives", "list_archived_close_available_results", "CloseAvailableArchiveError"]
