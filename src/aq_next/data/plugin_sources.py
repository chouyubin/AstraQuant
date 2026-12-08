"""Append-only, profile-bound history for successful local plugin reads.

Only validated result JSON and plugin identity are retained. Read parameters,
credentials, and filesystem paths are deliberately excluded.
"""

from __future__ import annotations

from contextlib import closing
from datetime import datetime, timezone
import base64
import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import uuid
from typing import Any

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)


DATABASE_NAME = "data-plugin-sources.sqlite3"
MAX_SOURCE_RESULT_BYTES = 64 * 1024
MAX_SOURCE_RESULT_DEPTH = 16
DEFAULT_SOURCE_PAGE_LIMIT = 32
MAX_SOURCE_PAGE_LIMIT = 64

_PLUGIN_ID = re.compile(r"^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$")
_VERSION = re.compile(
    r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:[-+][A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?)?$"
)
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_CURSOR_PART = re.compile(r"^[A-Za-z0-9_-]+$")
_SENSITIVE_MARKERS = (
    "account", "ledger", "order", "position", "cash", "credential",
    "password", "secret", "token", "apikey", "authorization", "cookie",
    "parameter", "request", "path",
)
_SENSITIVE_VALUE = re.compile(
    r"(?i)(?:\bbearer\s+\S+|\bsk-[A-Za-z0-9_-]{12,}|"
    r"(?:api[_-]?key|access[_-]?token|secret|password)\s*[:=]\s*\S+)"
)
_CURSOR_DOMAIN = b"AQN_DATA_PLUGIN_SOURCE_CURSOR_V1\0"


class PluginSourceError(RuntimeError):
    """Safe, stable error raised by the plugin source store."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _reject_constant(_value: str) -> None:
    raise ValueError("non-finite JSON number")


def _json_scalar_size(value: Any) -> int:
    try:
        return len(json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8"))
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError):
        raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID") from None


def _validate_result_tree(
    value: Any,
    *,
    depth: int = 0,
    ancestors: set[int] | None = None,
) -> int:
    if depth > MAX_SOURCE_RESULT_DEPTH:
        raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_TOO_DEEP")
    if value is None or type(value) in (str, bool, int):
        if type(value) is str and _SENSITIVE_VALUE.search(value):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_SENSITIVE_RESULT")
        size = _json_scalar_size(value)
        if size > MAX_SOURCE_RESULT_BYTES:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE")
        return size
    if type(value) is float:
        if not math.isfinite(value):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID")
        return _json_scalar_size(value)
    if ancestors is None:
        ancestors = set()
    if type(value) is dict:
        identity = id(value)
        if identity in ancestors:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID")
        ancestors.add(identity)
        try:
            size = 2
            for key, child in value.items():
                if type(key) is not str:
                    raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID")
                normalized = re.sub(r"[^a-z0-9]", "", key.casefold())
                if any(marker in normalized for marker in _SENSITIVE_MARKERS):
                    raise PluginSourceError("DATA_PLUGIN_SOURCE_SENSITIVE_RESULT")
                key_size = _json_scalar_size(key)
                child_size = _validate_result_tree(child, depth=depth + 1, ancestors=ancestors)
                size += key_size + 1 + child_size + (1 if size > 2 else 0)
                if size > MAX_SOURCE_RESULT_BYTES:
                    raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE")
        finally:
            ancestors.remove(identity)
        return size
    if type(value) is list:
        identity = id(value)
        if identity in ancestors:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID")
        ancestors.add(identity)
        try:
            size = 2
            for child in value:
                child_size = _validate_result_tree(child, depth=depth + 1, ancestors=ancestors)
                size += child_size + (1 if size > 2 else 0)
                if size > MAX_SOURCE_RESULT_BYTES:
                    raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE")
        finally:
            ancestors.remove(identity)
        return size
    raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID")


def _serialize_result(result: Any) -> tuple[str, str]:
    _validate_result_tree(result)
    try:
        encoded = json.dumps(
            result,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError, RecursionError):
        raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_INVALID") from None
    if len(encoded) > MAX_SOURCE_RESULT_BYTES:
        raise PluginSourceError("DATA_PLUGIN_SOURCE_RESULT_TOO_LARGE")
    return encoded.decode("utf-8"), hashlib.sha256(encoded).hexdigest()


def _aware_timestamp(value: Any) -> bool:
    if type(value) is not str or not value.endswith("Z"):
        return False
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _valid_record_identity(source_id: Any, plugin_id: Any, version: Any, result_digest: Any) -> bool:
    if (
        type(source_id) is not str
        or type(plugin_id) is not str
        or type(version) is not str
        or type(result_digest) is not str
        or not _PLUGIN_ID.fullmatch(plugin_id)
        or not _VERSION.fullmatch(version)
        or not _SHA256.fullmatch(result_digest)
    ):
        return False
    try:
        return str(uuid.UUID(source_id)) == source_id
    except ValueError:
        return False


class PluginSourceStore:
    """Unbounded append-only source records scoped to one exact ProfileLease."""

    def __init__(self, profile_root: str | os.PathLike[str], *, profile_lease: ProfileLease) -> None:
        if type(profile_lease) is not ProfileLease:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_PROFILE_LEASE_REQUIRED")
        try:
            root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            profile_lease.assert_owner()
            self._profile_lease = profile_lease
            self._profile_store_target = bind_profile_store_target(
                profile_lease,
                root / DATABASE_NAME,
                profile_root=root,
            )
            self.profile_root = root
            self.path = self._profile_store_target
        except PluginSourceError:
            raise
        except Exception:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_PROFILE_LEASE_INVALID") from None
        scope = os.path.normcase(os.path.normpath(str(root))).encode("utf-8")
        self._cursor_scope = hashlib.sha256(scope).hexdigest()
        self._cursor_key = hashlib.sha256(_CURSOR_DOMAIN + self._cursor_scope.encode("ascii")).digest()

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path)
        try:
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    def _connect_readonly(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            db.execute("PRAGMA query_only=ON")
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    def _ensure_schema(self, db: sqlite3.Connection) -> None:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute(
            "CREATE TABLE IF NOT EXISTS plugin_sources ("
            "source_id TEXT PRIMARY KEY, plugin_id TEXT NOT NULL, active_version TEXT NOT NULL, "
            "created_at TEXT NOT NULL, result_digest TEXT NOT NULL, result_json TEXT NOT NULL, "
            "source_state TEXT NOT NULL CHECK(source_state='UNVERIFIED_LOCAL_PLUGIN'), "
            "paper_data_eligible INTEGER NOT NULL CHECK(paper_data_eligible=0), "
            "execution_authority INTEGER NOT NULL CHECK(execution_authority=0), "
            "package_digest TEXT)"
        )
        db.execute(
            "CREATE INDEX IF NOT EXISTS plugin_sources_keyset "
            "ON plugin_sources(created_at DESC, source_id DESC)"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS plugin_sources_no_update "
            "BEFORE UPDATE ON plugin_sources BEGIN "
            "SELECT RAISE(ABORT, 'plugin source records are immutable'); END"
        )
        db.execute(
            "CREATE TRIGGER IF NOT EXISTS plugin_sources_no_delete "
            "BEFORE DELETE ON plugin_sources BEGIN "
            "SELECT RAISE(ABORT, 'plugin source records are immutable'); END"
        )

    @staticmethod
    def _record_from_row(row: tuple[Any, ...]) -> dict[str, Any]:
        (
            source_id,
            plugin_id,
            active_version,
            created_at,
            result_digest,
            result_json,
            source_state,
            paper_data_eligible,
            execution_authority,
            package_digest,
        ) = row
        try:
            result = json.loads(result_json, parse_constant=_reject_constant)
            encoded, expected_digest = _serialize_result(result)
        except (TypeError, ValueError, RecursionError, PluginSourceError):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_CORRUPT") from None
        if (
            not _valid_record_identity(source_id, plugin_id, active_version, result_digest)
            or type(result_json) is not str
            or encoded != result_json
            or expected_digest != result_digest
            or source_state != "UNVERIFIED_LOCAL_PLUGIN"
            or paper_data_eligible != 0
            or execution_authority != 0
            or not _aware_timestamp(created_at)
            or (package_digest is not None and (type(package_digest) is not str or not _SHA256.fullmatch(package_digest)))
        ):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_CORRUPT")
        source = {
            "source_id": source_id,
            "plugin_id": plugin_id,
            "active_version": active_version,
            "created_at": created_at,
            "result_digest": result_digest,
            "result": result,
            "source_state": source_state,
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        if package_digest is not None:
            source["package_digest"] = package_digest
        return source

    @staticmethod
    def _summary_from_row(row: tuple[Any, ...]) -> dict[str, Any]:
        source_id, plugin_id, active_version, created_at, result_digest, source_state, eligible, authority, package_digest = row
        if (
            not _valid_record_identity(source_id, plugin_id, active_version, result_digest)
            or source_state != "UNVERIFIED_LOCAL_PLUGIN"
            or eligible != 0
            or authority != 0
            or not _aware_timestamp(created_at)
            or (package_digest is not None and (type(package_digest) is not str or not _SHA256.fullmatch(package_digest)))
        ):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_CORRUPT")
        summary = {
            "source_id": source_id,
            "plugin_id": plugin_id,
            "active_version": active_version,
            "created_at": created_at,
            "result_digest": result_digest,
            "source_state": source_state,
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        if package_digest is not None:
            summary["package_digest"] = package_digest
        return summary

    @profile_store_sqlite_commit
    def save(
        self,
        plugin_id: str,
        active_version: str,
        result: Any,
        *,
        package_digest: str | None = None,
    ) -> dict[str, Any]:
        if type(plugin_id) is not str or len(plugin_id) > 128 or not _PLUGIN_ID.fullmatch(plugin_id):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RECORD_INVALID")
        if type(active_version) is not str or len(active_version) > 128 or not _VERSION.fullmatch(active_version):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RECORD_INVALID")
        if package_digest is not None and (type(package_digest) is not str or not _SHA256.fullmatch(package_digest)):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_RECORD_INVALID")
        result_json, result_digest = _serialize_result(result)
        source_id = str(uuid.uuid4())
        created_at = datetime.now(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        try:
            with closing(self._connect()) as db:
                self._ensure_schema(db)
                db.execute("BEGIN IMMEDIATE")
                db.execute(
                    "INSERT INTO plugin_sources (source_id,plugin_id,active_version,created_at,result_digest,"
                    "result_json,source_state,paper_data_eligible,execution_authority,package_digest) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?)",
                    (
                        source_id,
                        plugin_id,
                        active_version,
                        created_at,
                        result_digest,
                        result_json,
                        "UNVERIFIED_LOCAL_PLUGIN",
                        0,
                        0,
                        package_digest,
                    ),
                )
                db.commit()
        except PluginSourceError:
            raise
        except sqlite3.Error:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_STORE_FAILED") from None
        source = {
            "source_id": source_id,
            "plugin_id": plugin_id,
            "active_version": active_version,
            "created_at": created_at,
            "result_digest": result_digest,
            "result": result,
            "source_state": "UNVERIFIED_LOCAL_PLUGIN",
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        if package_digest is not None:
            source["package_digest"] = package_digest
        return source

    @profile_store_sqlite_operation
    def get_source(self, source_id: str) -> dict[str, Any]:
        try:
            normalized_id = str(uuid.UUID(source_id)) if type(source_id) is str else ""
        except (ValueError, AttributeError):
            normalized_id = ""
        if not normalized_id or normalized_id != source_id:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_ID_INVALID")
        if not self.path.is_file():
            raise PluginSourceError("DATA_PLUGIN_SOURCE_NOT_FOUND")
        try:
            with closing(self._connect_readonly()) as db:
                row = db.execute(
                    "SELECT source_id,plugin_id,active_version,created_at,result_digest,result_json,source_state,"
                    "paper_data_eligible,execution_authority,package_digest FROM plugin_sources WHERE source_id=?",
                    (source_id,),
                ).fetchone()
        except sqlite3.Error:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_STORE_FAILED") from None
        if row is None:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_NOT_FOUND")
        return self._record_from_row(row)

    def _decode_cursor(self, cursor: str) -> tuple[str, str]:
        try:
            if type(cursor) is not str or not 1 <= len(cursor) <= 2048:
                raise ValueError
            encoded, signature = cursor.split(".", 1)
            if not _CURSOR_PART.fullmatch(encoded) or not re.fullmatch(r"[0-9a-f]{64}", signature):
                raise ValueError
            padding = "=" * (-len(encoded) % 4)
            raw = base64.b64decode(encoded + padding, altchars=b"-_", validate=True)
            expected_signature = hmac.new(self._cursor_key, raw, hashlib.sha256).hexdigest()
            if not hmac.compare_digest(signature, expected_signature):
                raise ValueError
            payload = json.loads(raw.decode("utf-8"))
            if (
                type(payload) is not dict
                or set(payload) != {"version", "scope", "created_at", "source_id"}
                or payload["version"] != 1
                or payload["scope"] != self._cursor_scope
                or not _aware_timestamp(payload["created_at"])
                or type(payload["source_id"]) is not str
                or str(uuid.UUID(payload["source_id"])) != payload["source_id"]
            ):
                raise ValueError
            return payload["created_at"], payload["source_id"]
        except (ValueError, TypeError, UnicodeDecodeError, json.JSONDecodeError, AttributeError):
            raise PluginSourceError("DATA_PLUGIN_SOURCE_CURSOR_INVALID") from None

    def _encode_cursor(self, created_at: str, source_id: str) -> str:
        raw = json.dumps(
            {
                "version": 1,
                "scope": self._cursor_scope,
                "created_at": created_at,
                "source_id": source_id,
            },
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        encoded = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
        signature = hmac.new(self._cursor_key, raw, hashlib.sha256).hexdigest()
        return encoded + "." + signature

    @profile_store_sqlite_operation
    def list_sources(self, *, limit: int = DEFAULT_SOURCE_PAGE_LIMIT, cursor: str | None = None) -> dict[str, Any]:
        if type(limit) is not int or not 1 <= limit <= MAX_SOURCE_PAGE_LIMIT:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_LIMIT_INVALID")
        if cursor is not None and type(cursor) is not str:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_CURSOR_INVALID")
        after = self._decode_cursor(cursor) if cursor is not None else None
        if not self.path.is_file():
            return {"sources": [], "next_cursor": None}
        try:
            with closing(self._connect_readonly()) as db:
                if after is None:
                    rows = db.execute(
                        "SELECT source_id,plugin_id,active_version,created_at,result_digest,source_state,"
                        "paper_data_eligible,execution_authority,package_digest FROM plugin_sources "
                        "ORDER BY created_at DESC,source_id DESC LIMIT ?",
                        (limit + 1,),
                    ).fetchall()
                else:
                    rows = db.execute(
                        "SELECT source_id,plugin_id,active_version,created_at,result_digest,source_state,"
                        "paper_data_eligible,execution_authority,package_digest FROM plugin_sources "
                        "WHERE created_at < ? OR (created_at = ? AND source_id < ?) "
                        "ORDER BY created_at DESC,source_id DESC LIMIT ?",
                        (after[0], after[0], after[1], limit + 1),
                    ).fetchall()
        except sqlite3.Error:
            raise PluginSourceError("DATA_PLUGIN_SOURCE_STORE_FAILED") from None
        has_more = len(rows) > limit
        selected_rows = rows[:limit]
        sources = [self._summary_from_row(row) for row in selected_rows]
        next_cursor = None
        if has_more and selected_rows:
            last = selected_rows[-1]
            next_cursor = self._encode_cursor(last[3], last[0])
        return {"sources": sources, "next_cursor": next_cursor}


__all__ = [
    "DATABASE_NAME",
    "DEFAULT_SOURCE_PAGE_LIMIT",
    "MAX_SOURCE_PAGE_LIMIT",
    "MAX_SOURCE_RESULT_BYTES",
    "MAX_SOURCE_RESULT_DEPTH",
    "PluginSourceError",
    "PluginSourceStore",
]
