"""Source-only research archives in the existing strategy workspace database.

An archive contains immutable references, never a second research result or
financial command. Visibility is append-only and reversible. Source records
are read again and verified on load; missing/corrupt evidence is not cached as
a successful report. This service never creates a Runtime or model client.
"""
from contextlib import closing
from datetime import datetime
import hashlib
import base64
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import unicodedata
from threading import RLock
import time
from typing import Any
from weakref import WeakKeyDictionary

from aq_next.contracts import digest
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory, assert_sqlite_owned_paths
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.graph_records import GraphResearchRecordStore
from aq_next.research.team_records import TeamRecordStore
from aq_next.strategy_workspace import StrategyWorkspaceStore, StrategyWorkspaceError, _command_key, _now, _text

SCHEMA = "AQN-RESEARCH-ARCHIVES/1"
MAX_SOURCES = 200
SOURCE_PAGE_SIZE = 66
SOURCE_KINDS = ("DISCUSSION", "TEAM", "GRAPH", "RUNTIME")
MAX_REPORT_BYTES = 2_000_000
MAX_ARCHIVE_EXPORT_RECORDS = 100_000
MAX_ARCHIVE_EXPORT_BYTES = 64 * 1024 * 1024
MAX_ARCHIVE_EXPORT_PAGE_BYTES = 4 * 1024 * 1024
MAX_ARCHIVE_EXPORT_TTL_SECONDS = 600
ARCHIVE_EXPORT_SNAPSHOT_SCHEMA = "AQN-RESEARCH-ARCHIVE-EXPORT-SNAPSHOT/1"
ARCHIVE_EXPORT_PAGE_SCHEMA = "AQN-RESEARCH-ARCHIVE-EXPORT-PAGE/1"
ACTIONS = frozenset({"research_archives", "save_research_archive", "load_research_archive", "research_archive_visibility", "research_archive_write_read", "research_archive_write_list"})
_ARCHIVE_DISCOVERY_SECRET = secrets.token_bytes(32)
_ARCHIVE_DISCOVERY_LEASES = WeakKeyDictionary()
_ARCHIVE_DISCOVERY_SCAN_LIMIT = 50
_ARCHIVE_OWNER_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/RESEARCH-ARCHIVES/1"
_ARCHIVE_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ARCHIVE_SCHEMA_TABLES = frozenset({
    "research_archives", "research_archive_visibility",
    "research_archive_commands", "research_archive_heads",
})
_ARCHIVE_GUARDED_TABLES = (
    "research_archives", "research_archive_visibility", "research_archive_commands",
)
_ARCHIVE_SCHEMA_STATEMENTS = (
    "CREATE TABLE IF NOT EXISTS research_archives (archive_id TEXT PRIMARY KEY, manifest TEXT NOT NULL, manifest_digest TEXT NOT NULL, source_digest TEXT UNIQUE NOT NULL)",
    "CREATE TABLE IF NOT EXISTS research_archive_visibility (archive_id TEXT NOT NULL, version INTEGER NOT NULL, body TEXT NOT NULL, body_digest TEXT NOT NULL, PRIMARY KEY(archive_id,version))",
    "CREATE TABLE IF NOT EXISTS research_archive_commands (command_key TEXT PRIMARY KEY, request_digest TEXT NOT NULL, receipt TEXT NOT NULL, receipt_digest TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS research_archive_heads (archive_id TEXT PRIMARY KEY, version INTEGER NOT NULL, digest TEXT NOT NULL)",
) + tuple(
    f"CREATE TRIGGER IF NOT EXISTS {table}_no_{operation.lower()} BEFORE {operation} ON {table} BEGIN SELECT RAISE(ABORT,'RESEARCH_ARCHIVE_APPEND_ONLY'); END"
    for table in _ARCHIVE_GUARDED_TABLES
    for operation in ("UPDATE", "DELETE")
)
_ARCHIVE_SCHEMA_OBJECT_NAMES = frozenset({
    *_ARCHIVE_SCHEMA_TABLES,
    *(
        f"{table}_no_{operation}"
        for table in _ARCHIVE_GUARDED_TABLES
        for operation in ("update", "delete")
    ),
})
_ARCHIVE_MAX_SCHEMA_OBJECTS = 256
_ARCHIVE_MAX_MANIFEST_BYTES = MAX_REPORT_BYTES


def _hash(value):
    if type(value) is not str or len(value) != 64 or any(c not in "0123456789abcdef" for c in value):
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
    return value


def _json(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _offset(value):
    if type(value) is not int or not 0 <= value <= 2_147_483_647:
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
    return value


def _archive_query(value):
    if type(value) is not str:
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
    if any(0 <= ord(char) <= 0x1F or 0x7F <= ord(char) <= 0x9F for char in value):
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
    query = unicodedata.normalize("NFC", value).strip()
    if len(query) > 128:
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
    return query


def _archive_matches_query(item, query):
    if not query:
        return True
    manifest = item["manifest"]
    needle = query.casefold()
    values = (item.get("archive_id"), manifest.get("source_kind"), manifest.get("source_id"),
        manifest.get("title"), manifest.get("saved_at"))
    return any(type(value) is str and needle in unicodedata.normalize("NFC", value).casefold()
        for value in values)


def _source_error(exc):
    if isinstance(exc, PathGuardError):
        return "LOCAL_STORAGE_INTEGRITY_ERROR"
    if isinstance(exc, StrategyWorkspaceError):
        return exc.code
    known = {"GRAPH_RECORD_IMMUTABILITY_VIOLATION", "TEAM_RECORD_IMMUTABILITY_VIOLATION", "SOURCE_FACTS_INVALID"}
    return str(exc) if str(exc) in known else "RESEARCH_ARCHIVE_SOURCE_UNAVAILABLE"


class ResearchArchives:
    def __init__(self, profile, lease):
        if type(lease) is not ProfileLease:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_LEASE_REQUIRED")
        lease.assert_owner()
        self.store = StrategyWorkspaceStore(profile, profile_lease=lease)
        if self.store.profile != lease.profile_root.resolve():
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_PROFILE_MISMATCH")
        self.lease = lease
        self.binding = self.profile_binding_for_path(self.store.profile)
        self._discovery_lease = _ARCHIVE_DISCOVERY_LEASES.setdefault(lease, secrets.token_hex(16))
        self._export_lock = RLock()
        self._export_snapshots = {}
        self._export_cursors = {}

    @staticmethod
    def profile_binding_for_path(profile_root):
        root = Path(profile_root).expanduser().absolute().resolve(strict=True)
        return digest(os.path.normcase(str(root)))

    def _source_paths(self, kind=None):
        assert_owned_directory(self.store.profile)
        names = {"TEAM": "research-team-records.sqlite3", "GRAPH": "research-graph-records.sqlite3", "RUNTIME": "paper-session.sqlite3"}
        for name in (self.store.FILE_NAME, *([names[kind]] if kind in names else [])):
            assert_sqlite_owned_paths(self.store.profile / name, allow_missing=True)

    @staticmethod
    def _source(kind, identity, records, title):
        refs = [{"owner": owner, "id": key, "digest": digest(body)} for owner, key, body in records]
        descriptor = {"source_kind": kind, "source_id": identity, "references": refs}
        return {**descriptor, "source_digest": digest(descriptor), "title": title}, records

    def _runtime_sources(self):
        from aq_next.paper_profile import load_paper_profile
        from aq_next.paper_session import PaperSessionStore
        from aq_next.runtime import ApplicationRuntime, _research_result_fingerprint, _research_result_unsigned, _fingerprint
        path = self.store.profile / PaperSessionStore.FILE_NAME
        if not path.is_file():
            return []
        manifest = load_paper_profile(self.lease)
        meta, rows = PaperSessionStore.read_source_records(self.store.profile, profile_lease=self.lease, configuration_digest=manifest.digest)
        if (meta.get("account_id") != manifest.account_id or meta.get("profile_binding") != manifest.profile_binding
                or meta.get("mode") != "PAPER" or meta.get("strategy_version") != manifest.strategy_version):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
        sources = []
        for key, kind, body, binding_hash, _seq in rows:
            if kind != "RESEARCH":
                continue
            binding = body.get("binding")
            result = ApplicationRuntime._decode_research_result(body.get("result"))
            fingerprint = _research_result_fingerprint(result)
            if (type(binding) is not dict or _fingerprint(binding) != binding_hash
                    or key != "research:" + result.result_id
                    or result.result_id != _fingerprint(_research_result_unsigned(result))
                    or body.get("result_fingerprint") != fingerprint or binding.get("result_fingerprint") != fingerprint
                    or binding.get("result_id") != result.result_id
                    or any(binding.get(k) != meta[k] for k in ("session_id", "profile_binding", "account_id", "mode", "strategy_version"))
                    or result.mode != "PAPER" or result.task.strategy_version != binding["strategy_version"]
                    or binding.get("snapshot_ref") != result.provenance.snapshot_ref
                    or binding.get("snapshot_content_hash") != result.provenance.snapshot_content_hash
                    or binding.get("snapshot_origin") != result.provenance.data_origin
                    or binding.get("ledger_version") != result.ledger_version):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
            sources.append(self._source("RUNTIME", meta["session_id"] + ":" + key,
                [("PAPER_SESSION", key, body)], "研究：" + result.task.task_id))
        return sources

    def sources(self, kind=None):
        """Resolve only the requested original owner, retaining its integrity gate."""
        if kind is None:
            return [pair for owner in SOURCE_KINDS for pair in self.sources(owner)]
        if kind not in SOURCE_KINDS:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        self._source_paths(kind)
        if kind == "DISCUSSION":
            messages = self.store.messages()
            return ([self._source(kind, "default", [("STRATEGY_MESSAGE", m["message_id"], m) for m in messages],
                f"讨论：最近 {len(messages)} 条")] if messages else [])
        if kind == "TEAM":
            team = TeamRecordStore(
                self.store.profile, profile_lease=self.lease
            ).archive_records()
            roles = {}
            for record in team["roles"]:
                roles.setdefault(record["run_id"], []).append(record)
            return [self._source(kind, run["run_id"], [("TEAM_RUN", run["run_id"], run)] +
                [("TEAM_ROLE", r["record_id"], r) for r in roles.get(run["run_id"], [])], "团队研究：" + run["task_id"])
                for run in team["runs"]]
        if kind == "GRAPH":
            return [self._source(kind, graph["record_id"], [("GRAPH_RECORD", graph["record_id"], graph)],
                "图研究：" + graph["instrument_id"]) for graph in GraphResearchRecordStore(
                    self.store.profile, profile_lease=self.lease
                ).archive_records()]
        return self._runtime_sources()

    def _ensure(self):
        self.store._ensure()
        with self.lease.commit_operation(), self.lease.sqlite_connection_scope(), closing(self.store._connect()) as db:
            for statement in _ARCHIVE_SCHEMA_STATEMENTS:
                db.execute(statement)
            db.commit()

    def _archives(self, db):
        tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "research_archives" not in tables:
            return {}
        archives = {}
        for row in db.execute("SELECT archive_id,manifest,manifest_digest,source_digest FROM research_archives ORDER BY rowid"):
            manifest = json.loads(row[1])
            if (type(manifest) is not dict or digest(manifest) != row[2] or manifest.get("profile_binding") != self.binding
                    or manifest.get("schema") != SCHEMA or manifest.get("source_digest") != row[3]
                    or row[0] != "ARCH-" + row[3]):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
            versions = db.execute("SELECT version,body,body_digest FROM research_archive_visibility WHERE archive_id=? ORDER BY version", (row[0],)).fetchall()
            previous = None
            for expected, event in enumerate(versions, 1):
                body = json.loads(event[1])
                if (type(body) is not dict or event[0] != expected or digest(body) != event[2] or body.get("previous_digest") != previous
                        or body.get("archive_id") != row[0] or body.get("version") != expected
                        or type(body.get("visible")) is not bool):
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
                previous = event[2]
            if not versions:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
            head = db.execute("SELECT version,digest FROM research_archive_heads WHERE archive_id=?", (row[0],)).fetchone()
            if head is None or tuple(head) != (len(versions), previous):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
            archives[row[0]] = {"archive_id": row[0], "manifest": manifest, "manifest_digest": row[2],
                "version": len(versions), "visible": body["visible"], "visibility_digest": previous}
        if db.execute("SELECT COUNT(*) FROM research_archive_heads").fetchone()[0] != len(archives):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
        return archives

    def _selected_team_run(self, team_run_id):
        """Read one original run; selection never falls back to latest/history scans."""
        if (type(team_run_id) is not str
                or re.fullmatch(r"[A-Za-z0-9_.:/@+-]{1,512}", team_run_id) is None):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        response = {
            "schema": SCHEMA, "requested_team_run_id": team_run_id,
            "selected_team_run_status": "MISSING", "selected_team_run": None,
            "trace": [], "trace_scope": "SELECTED_TEAM_RUN",
            "verification_status": "UNVERIFIED",
            "reason": "RESEARCH_ARCHIVE_TEAM_RUN_MISSING", "execution_authority": False,
        }
        try:
            self._source_paths("TEAM")
            team = TeamRecordStore(self.store.profile, profile_lease=self.lease)
            run = team.get_run(team_run_id)
            if run is None:
                return response
            if (type(run) is not dict or run.get("run_id") != team_run_id
                    or type(run.get("task_id")) is not str or not run["task_id"]
                    or type(run.get("role_order")) is not list
                    or len(set(run["role_order"])) != len(run["role_order"])):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
            binding = team.get_binding(team_run_id)
            versioned = run.get("record_schema") == "AQN-TEAM-RUN-RECORD/2"
            if binding is None and (versioned or run.get("team_binding_hash") is not None):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_TEAM_BINDING_MISSING")
            if binding is not None:
                if (not versioned
                        or binding["run_id"] != team_run_id
                        or binding["task_id"] != run["task_id"]
                        or binding["binding_hash"] != run.get("team_binding_hash")
                        or binding["snapshot_id"] != run.get("snapshot_ref")
                        or binding["snapshot_hash"] != run.get("snapshot_hash")
                        or binding["strategy_version"] != run.get("strategy_version")
                        or binding["role_spec_version"] != run.get("role_spec_version")):
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
            roles = team.list_roles(team_run_id)
            seen = set()
            trace = []
            for record in roles:
                if type(record) is not dict:
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
                role_id = record.get("role_id")
                if (record.get("run_id") != team_run_id
                        or record.get("task_id") != run["task_id"]
                        or record.get("snapshot_hash") != run.get("snapshot_hash")
                        or type(role_id) is not str or role_id not in run["role_order"]
                        or role_id in seen
                        or (versioned and (record.get("team_binding_hash") != binding["binding_hash"]
                            or record.get("record_schema") != "AQN-TEAM-ROLE-RECORD/2"))):
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
                seen.add(role_id)
                trace.append({
                    "role_id": role_id, "source_kind": "TEAM", "source_id": record["record_id"],
                    "status": record["status"], "content": record.get("conclusion"),
                    "created_at": record["created_at"],
                    "evidence": {key: record.get(key) for key in (
                        "model_version", "role_kind", "usage", "evidence_refs",
                        "counter_evidence", "limitations", "error",
                    )},
                })
            selected = {key: run.get(key) for key in (
                "run_id", "task_id", "mode", "status", "error", "limitations", "created_at",
                "completed_at", "next_research", "snapshot_ref", "snapshot_hash", "team_binding_hash",
            )}
            selected["binding_hash"] = selected["team_binding_hash"]
            selected.update({key: binding.get(key) if binding else None for key in (
                "account_id", "profile_id", "account_profile_binding_id",
            )})
            # The Lease authenticates the local store path, not an old runtime's
            # external inputs or its account/session binding after migration.
            # Keep those distinct instead of certifying history from current config.
            response.update(selected_team_run_status="FOUND", selected_team_run=selected,
                trace=trace, reason=None if binding else "RESEARCH_ARCHIVE_TEAM_BINDING_UNVERIFIED")
            if len(_json(response).encode("utf-8")) > MAX_REPORT_BYTES:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REPORT_TOO_LARGE")
            return response
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, RuntimeError) as exc:
            response.update(selected_team_run_status="UNAVAILABLE", selected_team_run=None,
                trace=[], reason=_source_error(exc))
            return response

    def catalogue(self, *, source_offset=0, archive_offset=0, archive_query="", team_run_id=None):
        source_offset, archive_offset = _offset(source_offset), _offset(archive_offset)
        archive_query = _archive_query(archive_query)
        if team_run_id is not None:
            return self._selected_team_run(team_run_id)
        sources, owners, candidates = [], {}, []
        has_more = False
        for kind in SOURCE_KINDS:
            try:
                pairs = self.sources(kind)
                sources.extend(pairs)
                # Integrity is checked across the original owner's whole chain;
                # pagination affects discoverability, never that verification.
                owners[kind] = {"status": "AVAILABLE", "count": len(pairs), "error": None}
                page = pairs[::-1][source_offset:source_offset + SOURCE_PAGE_SIZE] if kind != "DISCUSSION" else pairs
                candidates.extend(source for source, _ in page)
                has_more |= kind != "DISCUSSION" and len(pairs) > source_offset + SOURCE_PAGE_SIZE
            except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, RuntimeError) as exc:
                owners[kind] = {"status": "UNAVAILABLE", "count": None, "error": _source_error(exc)}
        archives = {}
        if self.store.path.is_file():
            with self.lease.operation(), self.lease.sqlite_connection_scope(), closing(self.store._connect(read_only=True)) as db:
                db.execute("BEGIN")
                archives = self._archives(db)
        archive_items = list(archives.values())[::-1]
        archive_total_count = len(archive_items)
        archive_items = [item for item in archive_items if _archive_matches_query(item, archive_query)]
        archive_count = len(archive_items)
        archive_page = archive_items[archive_offset:archive_offset + MAX_SOURCES]
        trace = []
        for source, records in sources:
            if source["source_kind"] == "DISCUSSION":
                trace.extend({"role_id": b["sender_id"], "source_kind": "DISCUSSION", "source_id": b["message_id"],
                    "status": b["status"], "content": b["content"], "created_at": b["created_at"], "evidence": b["evidence"]} for _, _, b in records)
        team_sources = [pair for pair in sources if pair[0]["source_kind"] == "TEAM"]
        latest_team_run = None
        if team_sources:
            run = next(b for owner, _key, b in team_sources[-1][1] if owner == "TEAM_RUN")
            latest_team_run = {key: run.get(key) for key in (
                "run_id", "task_id", "mode", "status", "limitations", "created_at", "completed_at", "next_research",
            )}
            trace.extend({"role_id": b["role_id"], "source_kind": "TEAM", "source_id": key,
                "status": b["status"], "content": b.get("conclusion"), "created_at": b["created_at"],
                "evidence": {k: b.get(k) for k in ("model_version", "role_kind", "usage", "evidence_refs", "counter_evidence", "limitations", "error")}}
                for owner, key, b in team_sources[-1][1] if owner == "TEAM_ROLE")
        complete = all(owner["status"] == "AVAILABLE" for owner in owners.values())
        return {"schema": SCHEMA, "status": "AVAILABLE" if complete else "PARTIAL", "source_candidates": candidates,
            "source_status": owners, "source_count": len(sources) if complete else None, "known_source_count": len(sources),
            "candidate_limit": MAX_SOURCES, "source_offset": source_offset, "source_page_size": SOURCE_PAGE_SIZE, "source_has_more": has_more,
            "archives": archive_page,
            "archive_count": archive_count, "archive_total_count": archive_total_count, "archive_limit": MAX_SOURCES,
            "archive_offset": archive_offset, "archive_has_more": archive_count > archive_offset + MAX_SOURCES,
            "archive_query": archive_query,
            "trace": trace, "latest_team_run": latest_team_run,
            "trace_scope": "RECENT_DISCUSSION_AND_LATEST_TEAM_RUN", "execution_authority": False}

    def _resolve(self, manifest):
        # A discussion archive is an exact saved selection, independent of later
        # messages falling out of the 160-row display window.
        if manifest["source_kind"] == "DISCUSSION":
            records = []
            with self.lease.operation(), self.lease.sqlite_connection_scope(), closing(self.store._connect(read_only=True)) as db:
                db.execute("BEGIN")
                for ref in manifest["references"]:
                    row = db.execute("SELECT * FROM strategy_messages WHERE message_id=?", (ref["id"],)).fetchone()
                    if row is None:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_MISSING")
                    records.append(("STRATEGY_MESSAGE", ref["id"], self.store._message(row)))
            source, records = self._source("DISCUSSION", manifest["source_id"], records, manifest["title"])
        else:
            pair = next((p for p in self.sources(manifest["source_kind"]) if p[0]["source_id"] == manifest["source_id"]), None)
            if pair is None:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_MISSING")
            source, records = pair
        if source["source_digest"] != manifest["source_digest"] or source["references"] != manifest["references"]:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_CHANGED")
        return [{"owner": owner, "id": key, "digest": digest(body), "record": body} for owner, key, body in records]

    def load(self, archive_id):
        archive_id = _text(archive_id, "RESEARCH_ARCHIVE_REQUEST_INVALID", maximum=128)
        self._source_paths()
        if not self.store.path.is_file():
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_NOT_FOUND")
        with self.lease.operation(), self.lease.sqlite_connection_scope(), closing(self.store._connect(read_only=True)) as db:
            db.execute("BEGIN")
            item = self._archives(db).get(archive_id)
        if item is None:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_NOT_FOUND")
        if not item["visible"]:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_HIDDEN")
        report = {"schema": SCHEMA, "archive": item, "records": self._resolve(item["manifest"]),
            "evidence_scope": "SOURCE_ONLY", "execution_authority": False,
            "limitations": ["Saved source records; not a current risk admission, fill receipt or natural acceptance."]}
        if len(_json(report).encode("utf-8")) > MAX_REPORT_BYTES:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REPORT_TOO_LARGE")
        return report

    def prepare_export_snapshot(
        self, *, archive_query="", cancelled=None,
    ) -> dict[str, Any]:
        """Freeze complete archived source records for a bounded async export.

        The snapshot lives only on this service instance.  It captures the
        immutable archive manifests and their exact append-only visibility
        versions, then resolves every source through its original owner before
        issuing a cursor.  The export reader must retain this same instance.
        """
        if cancelled is not None and not callable(cancelled):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_REQUEST_INVALID")
        query = _archive_query(archive_query)
        self.lease.assert_owner()
        self._source_paths()
        account_id = self._archive_export_account_id()
        archive_items = []
        if self.store.path.is_file():
            with self.lease.operation(), self.lease.sqlite_connection_scope(), closing(
                self.store._connect(read_only=True)
            ) as db:
                db.execute("BEGIN")
                archives = self._archives(db)
                archive_items = [item for item in archives.values()][::-1]
        selected = [item for item in archive_items if _archive_matches_query(item, query)]
        if len(selected) > MAX_ARCHIVE_EXPORT_RECORDS:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_LIMIT")

        visibility_cut = [
            {
                "archive_id": item["archive_id"],
                "manifest_digest": item["manifest_digest"],
                "version": item["version"],
                "digest": item["visibility_digest"],
                "visible": item["visible"],
            }
            for item in selected
        ]
        header = {
            "schema": ARCHIVE_EXPORT_SNAPSHOT_SCHEMA,
            "profile_binding": self.binding,
            "account_id": account_id,
            "archive_query": query,
            "visibility_cut": visibility_cut,
        }
        header_bytes = _json(header).encode("utf-8")
        byte_count = len(header_bytes)
        if byte_count > MAX_ARCHIVE_EXPORT_BYTES:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_LIMIT")

        snapshot_hasher = hashlib.sha256()
        snapshot_hasher.update(b"AQN-RESEARCH-ARCHIVE-EXPORT-SNAPSHOT/1\n")
        snapshot_hasher.update(len(header_bytes).to_bytes(8, "big"))
        snapshot_hasher.update(header_bytes)
        frozen_items = []
        for archive in selected:
            self._check_export_cancelled(cancelled)
            manifest = archive["manifest"]
            records = self._resolve(manifest)
            if len(records) != len(manifest["references"]):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_INVALID")
            visibility = {
                "version": archive["version"],
                "digest": archive["visibility_digest"],
                "visible": archive["visible"],
            }
            for source_record in records:
                if len(frozen_items) % 200 == 0:
                    self._check_export_cancelled(cancelled)
                item = {
                    "archive_id": archive["archive_id"],
                    "manifest": manifest,
                    "manifest_digest": archive["manifest_digest"],
                    "visibility": visibility,
                    "owner": source_record["owner"],
                    "id": source_record["id"],
                    "record_digest": source_record["digest"],
                    "record": source_record["record"],
                }
                item_bytes = _json(item).encode("utf-8")
                if (len(frozen_items) >= MAX_ARCHIVE_EXPORT_RECORDS
                        or byte_count + len(item_bytes) > MAX_ARCHIVE_EXPORT_BYTES):
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_LIMIT")
                snapshot_hasher.update(len(item_bytes).to_bytes(8, "big"))
                snapshot_hasher.update(item_bytes)
                frozen_items.append(item)
                byte_count += len(item_bytes)
        self._check_export_cancelled(cancelled)

        snapshot_id = secrets.token_urlsafe(24)
        first_cursor = secrets.token_urlsafe(32)
        snapshot_digest = snapshot_hasher.hexdigest()
        state = {
            "profile_binding": self.binding,
            "account_id": account_id,
            "snapshot_id": snapshot_id,
            "snapshot_digest": snapshot_digest,
            "archive_query": query,
            "items": tuple(frozen_items),
            "record_count": len(frozen_items),
            "byte_count": byte_count,
            "expires_monotonic": time.monotonic() + MAX_ARCHIVE_EXPORT_TTL_SECONDS,
            "next_index": 0,
            "cursor": first_cursor,
        }
        with self._export_lock:
            self._expire_export_snapshots_locked(time.monotonic())
            if self._export_snapshots:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_CAPACITY")
            self._export_snapshots[snapshot_id] = state
            self._export_cursors[first_cursor] = snapshot_id
        return {
            "schema": ARCHIVE_EXPORT_SNAPSHOT_SCHEMA,
            "status": "READY",
            "account_id": account_id,
            "snapshot_id": snapshot_id,
            "snapshot_digest": snapshot_digest,
            "archive_query": query,
            "record_count": len(frozen_items),
            "byte_count": byte_count,
            "first_cursor": first_cursor,
        }

    def read_export_page(self, *, cursor, limit=200) -> dict[str, Any]:
        """Read the next page from one exact frozen archive snapshot."""
        if (type(cursor) is not str or not cursor or len(cursor) > 2048
                or type(limit) is not int or not 1 <= limit <= 200):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_CURSOR_INVALID")
        self.lease.assert_owner()
        with self.lease.operation(), self._export_lock:
            now = time.monotonic()
            self._expire_export_snapshots_locked(now)
            snapshot_id = self._export_cursors.get(cursor)
            state = self._export_snapshots.get(snapshot_id)
            if (state is None or state.get("cursor") != cursor
                    or state.get("profile_binding") != self.binding):
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_CURSOR_INVALID")
            if state["expires_monotonic"] <= now:
                self._drop_export_snapshot_locked(snapshot_id)
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_SNAPSHOT_EXPIRED")

            items = state["items"]
            start = state["next_index"]
            end = start
            page_bytes = 0
            while end < len(items) and end - start < limit:
                item_size = len(_json(items[end]).encode("utf-8"))
                if page_bytes + item_size > MAX_ARCHIVE_EXPORT_PAGE_BYTES:
                    if end == start:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_LIMIT")
                    break
                page_bytes += item_size
                end += 1

            next_cursor = None
            if end < len(items):
                next_cursor = secrets.token_urlsafe(32)
                self._export_cursors.pop(cursor, None)
                self._export_cursors[next_cursor] = snapshot_id
                state["cursor"] = next_cursor
                state["next_index"] = end
            else:
                self._drop_export_snapshot_locked(snapshot_id)
            return {
                "schema": ARCHIVE_EXPORT_PAGE_SCHEMA,
                "status": "AVAILABLE",
                "account_id": state["account_id"],
                "snapshot_id": state["snapshot_id"],
                "snapshot_digest": state["snapshot_digest"],
                "archive_query": state["archive_query"],
                "record_count": state["record_count"],
                "byte_count": state["byte_count"],
                "items": [json.loads(_json(item)) for item in items[start:end]],
                "next_cursor": next_cursor,
            }

    def _archive_export_account_id(self) -> str:
        try:
            from aq_next.paper_profile import load_paper_profile

            with self.lease.operation():
                manifest = load_paper_profile(self.lease)
            account_id = manifest.account_id
        except Exception:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_ACCOUNT_BINDING_UNAVAILABLE") from None
        if (type(account_id) is not str or not account_id.strip()
                or len(account_id) > 200 or any(ord(char) < 0x20 for char in account_id)):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_ACCOUNT_BINDING_INVALID")
        return account_id

    @staticmethod
    def _check_export_cancelled(cancelled):
        if cancelled is None:
            return
        try:
            stopped = cancelled()
        except Exception:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_CANCELLED") from None
        if stopped is True:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_EXPORT_CANCELLED")

    def _expire_export_snapshots_locked(self, now):
        for snapshot_id, state in tuple(self._export_snapshots.items()):
            if state["expires_monotonic"] <= now:
                self._drop_export_snapshot_locked(snapshot_id)

    def _drop_export_snapshot_locked(self, snapshot_id):
        state = self._export_snapshots.pop(snapshot_id, None)
        if state is not None:
            self._export_cursors.pop(state.get("cursor"), None)

    @staticmethod
    def _write_identity(action, payload):
        if action not in {"save_research_archive", "research_archive_visibility"}:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        fields = ({"command_key", "source_kind", "source_id", "source_digest"} if action == "save_research_archive"
            else {"command_key", "archive_id", "expected_version", "visible"})
        if type(payload) is not dict or set(payload) != fields:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        command = _command_key(payload["command_key"])
        if action == "save_research_archive":
            kind = payload["source_kind"]
            if type(kind) is not str or kind not in {"DISCUSSION", "TEAM", "GRAPH", "RUNTIME"}:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
            _text(payload["source_id"], "RESEARCH_ARCHIVE_REQUEST_INVALID", maximum=320)
            _hash(payload["source_digest"])
        elif (type(payload["visible"]) is not bool or type(payload["expected_version"]) is not int
                or payload["expected_version"] < 1):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        else:
            _text(payload["archive_id"], "RESEARCH_ARCHIVE_REQUEST_INVALID", maximum=128)
        request_hash = digest({"action": action, "body": payload})
        return command, request_hash

    def _verify_write_receipt(self, db, action, request, row):
        receipt = _strict_archive_json(row[1])
        if (type(receipt) is not dict or set(receipt) != {"status", "archive_id", "version", "visible", "manifest_digest", "execution_authority"}
                or digest(receipt) != row[2] or receipt["execution_authority"] is not False
                or type(receipt["version"]) is not int or receipt["version"] < 1
                or type(receipt["visible"]) is not bool):
            raise ValueError()
        if action == "save_research_archive":
            if receipt["status"] != "SAVED" or receipt["archive_id"] != "ARCH-" + request["source_digest"]:
                raise ValueError()
        elif (receipt["status"] != ("VISIBLE" if request["visible"] else "HIDDEN")
                or receipt["archive_id"] != request["archive_id"] or receipt["visible"] != request["visible"]
                or receipt["version"] not in (request["expected_version"], request["expected_version"] + 1)):
            raise ValueError()
        manifest = db.execute("SELECT manifest,manifest_digest FROM research_archives WHERE archive_id=?", (receipt["archive_id"],)).fetchone()
        visibility = db.execute("SELECT body,body_digest FROM research_archive_visibility WHERE archive_id=? AND version=?", (receipt["archive_id"], receipt["version"])).fetchone()
        if not manifest or not visibility:
            raise ValueError()
        body = _strict_archive_json(manifest[0])
        event = _strict_archive_json(visibility[0])
        if (digest(body) != manifest[1] or manifest[1] != receipt["manifest_digest"] or body.get("profile_binding") != self.binding
                or digest(event) != visibility[1] or event.get("archive_id") != receipt["archive_id"]
                or event.get("version") != receipt["version"] or event.get("visible") is not receipt["visible"]):
            raise ValueError()
        if action == "save_research_archive" and any(body.get(key) != request[key] for key in ("source_kind", "source_id", "source_digest")):
            raise ValueError()
        return receipt

    def _discovery_cursor(self, state):
        raw = _json(state).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=") + "." + hmac.new(_ARCHIVE_DISCOVERY_SECRET, raw, hashlib.sha256).hexdigest()

    def _read_discovery_cursor(self, cursor):
        try:
            if type(cursor) is not str or not 1 <= len(cursor) <= 2048:
                raise ValueError()
            encoded, signature = cursor.split(".")
            raw = base64.b64decode(encoded + "=" * (-len(encoded) % 4), altchars=b"-_", validate=True)
            if not hmac.compare_digest(signature, hmac.new(_ARCHIVE_DISCOVERY_SECRET, raw, hashlib.sha256).hexdigest()):
                raise ValueError()
            state = _strict_archive_json(raw.decode("utf-8"))
            if (type(state) is not dict or set(state) != {"binding", "lease", "through", "before", "expires"}
                    or state["binding"] != self.binding or state["lease"] != self._discovery_lease or type(state["before"]) is not int or state["before"] < 1
                    or type(state["expires"]) not in (int, float) or not time.monotonic() < state["expires"]
                    or type(state["through"]) is not dict or set(state["through"]) != {"rowid", "digest"}
                    or type(state["through"]["rowid"]) is not int or state["through"]["rowid"] < state["before"]
                    or type(state["through"]["digest"]) is not str or not _ARCHIVE_SHA256.fullmatch(state["through"]["digest"])):
                raise ValueError()
            return state
        except (TypeError, ValueError, KeyError, UnicodeError):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID") from None

    @staticmethod
    def _discovery_cut(row):
        return {"rowid": row[0], "digest": digest(list(row))} if row else {"rowid": 0, "digest": "GENESIS"}

    def _reconstruct_write(self, db, row):
        rowid, command, request_hash, raw_receipt, receipt_hash = row
        unavailable = {"rowid": rowid, "record_status": "UNAVAILABLE", "status": "UNKNOWN",
            "action": None, "command_key": None, "request": None, "error_code": "RESEARCH_ARCHIVE_WRITE_UNRECONSTRUCTABLE"}
        try:
            receipt = _strict_archive_json(raw_receipt)
            if type(receipt) is not dict or digest(receipt) != receipt_hash:
                raise ValueError()
            if receipt.get("status") == "SAVED":
                found = db.execute("SELECT manifest FROM research_archives WHERE archive_id=?", (receipt["archive_id"],)).fetchone()
                manifest = _strict_archive_json(found[0]) if found else {}
                action = "save_research_archive"
                candidates = [{"command_key": command, **{key: manifest[key] for key in ("source_kind", "source_id", "source_digest")}}]
            elif receipt.get("status") in {"VISIBLE", "HIDDEN"} and type(receipt.get("version")) is int:
                action = "research_archive_visibility"
                candidates = [{"command_key": command, "archive_id": receipt["archive_id"], "visible": receipt["visible"], "expected_version": version}
                    for version in (receipt["version"], receipt["version"] - 1) if version >= 1]
            else:
                raise ValueError()
            matched = [request for request in candidates if self._write_identity(action, request)[1] == request_hash]
            if len(matched) != 1:
                raise ValueError()
            request = matched[0]
            self._verify_write_receipt(db, action, request, (request_hash, raw_receipt, receipt_hash))
            return {"rowid": rowid, "record_status": "RECONSTRUCTED", "status": "NOT_QUERIED",
                "action": action, "command_key": command, "request": request, "error_code": None}
        except (TypeError, ValueError, KeyError, AttributeError, StrategyWorkspaceError):
            return unavailable

    def list_writes(self, payload):
        """Bounded original-command locators, not proof of unsubmitted requests."""
        if (type(payload) is not dict or set(payload) - {"cursor", "limit"}
                or type(payload.get("limit", 20)) is not int or not 1 <= payload.get("limit", 20) <= _ARCHIVE_DISCOVERY_SCAN_LIMIT):
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        state = self._read_discovery_cursor(payload["cursor"]) if "cursor" in payload else None
        limit = payload.get("limit", 20)
        result = {"schema": "AQN-RESEARCH-ARCHIVE-WRITE-PAGE/1", "profile_binding": self.binding,
            "through": {"rowid": 0, "digest": "GENESIS"}, "items": [], "next_cursor": None,
            "limit": limit, "scan_limit": _ARCHIVE_DISCOVERY_SCAN_LIMIT, "scanned_count": 0, "truncated": False,
            "read_only": True, "execution_authority": False, "order": "ROWID_DESC",
            "scope": "PERSISTED_COMMANDS_ONLY_NOT_COMPLETE_HISTORY_AUDIT",
            "absence_meaning": "NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION"}
        with self.lease.operation(), self.lease.sqlite_connection_scope():
            if not self.store.path.is_file():
                if state:
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID")
                return result
            with closing(self.store._connect(read_only=True)) as db:
                db.execute("BEGIN")
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_archive_commands'").fetchone() is None:
                    if state:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID")
                    return result
                if state:
                    anchor = db.execute("SELECT rowid,command_key,request_digest,receipt_digest,receipt FROM research_archive_commands WHERE rowid=?", (state["through"]["rowid"],)).fetchone()
                    if self._discovery_cut(anchor) != state["through"]:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_DISCOVERY_CURSOR_INVALID")
                else:
                    anchor = db.execute("SELECT rowid,command_key,request_digest,receipt_digest,receipt FROM research_archive_commands ORDER BY rowid DESC LIMIT 1").fetchone()
                    if not anchor:
                        return result
                    state = {"binding": self.binding, "lease": self._discovery_lease, "through": self._discovery_cut(anchor), "before": anchor[0] + 1, "expires": time.monotonic() + 600}
                rows = db.execute("SELECT rowid,command_key,request_digest,receipt,receipt_digest FROM research_archive_commands WHERE rowid<=? AND rowid<? ORDER BY rowid DESC LIMIT ?",
                    (state["through"]["rowid"], state["before"], limit)).fetchall()
                items = [self._reconstruct_write(db, row) for row in rows]
                has_more = bool(rows and db.execute("SELECT 1 FROM research_archive_commands WHERE rowid<? LIMIT 1", (rows[-1][0],)).fetchone())
                cursor = self._discovery_cursor({**state, "before": rows[-1][0]}) if has_more else None
                self.lease.assert_owner()
                return {**result, "through": state["through"], "items": items, "scanned_count": len(rows), "truncated": has_more, "next_cursor": cursor}

    def read_write(self, payload):
        """Look up the original command only; never ensure stores or replay writes."""
        if type(payload) is not dict or set(payload) != {"action", "request"}:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
        action, request = payload["action"], payload["request"]
        command, request_hash = self._write_identity(action, request)
        result = {"schema": "AQN-RESEARCH-ARCHIVE-WRITE-LOOKUP/1", "status": "UNKNOWN",
            "action": action, "command_key": command, "request": dict(request),
            "read_only": True, "execution_authority": False, "result": None,
            "error_code": "RESEARCH_ARCHIVE_WRITE_NOT_CONFIRMED"}
        with self.lease.operation(), self.lease.sqlite_connection_scope():
            if not self.store.path.is_file():
                return result
            with closing(self.store._connect(read_only=True)) as db:
                db.execute("BEGIN")
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='research_archive_commands'").fetchone() is None:
                    return result
                row = db.execute("SELECT request_digest,receipt,receipt_digest FROM research_archive_commands WHERE command_key=?", (command,)).fetchone()
                if row is None:
                    return result
                if row[0] != request_hash:
                    return {**result, "error_code": "RESEARCH_ARCHIVE_COMMAND_CONFLICT"}
                try:
                    receipt = self._verify_write_receipt(db, action, request, row)
                except (TypeError, ValueError, KeyError, AttributeError):
                    return {**result, "error_code": "RESEARCH_ARCHIVE_RECEIPT_UNVERIFIED"}
                self.lease.assert_owner()
                return {**result, "status": "RESOLVED", "error_code": None, "result": {**receipt, "idempotent": True}}

    def write(self, action, payload):
        command, request_hash = self._write_identity(action, payload)
        with self.lease.commit_operation():
            self._source_paths()
            self._ensure()
            with self.lease.sqlite_connection_scope(), closing(self.store._connect()) as db:
                db.execute("BEGIN IMMEDIATE")
                items = self._archives(db)
                replay = db.execute("SELECT request_digest,receipt,receipt_digest FROM research_archive_commands WHERE command_key=?", (command,)).fetchone()
                if replay:
                    if replay[0] != request_hash:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_COMMAND_CONFLICT")
                    receipt = json.loads(replay[1])
                    if digest(receipt) != replay[2]:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_INTEGRITY_ERROR")
                    return {**receipt, "idempotent": True}
                if action == "save_research_archive":
                    pair = next((p for p in self.sources(payload["source_kind"]) if p[0]["source_id"] == payload["source_id"]), None)
                    if pair is None:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_MISSING")
                    source = pair[0]
                    if source["source_digest"] != payload["source_digest"]:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_CHANGED")
                    report_records = [{"owner": owner, "id": key, "digest": digest(body), "record": body} for owner, key, body in pair[1]]
                    if len(_json({"source": source, "records": report_records}).encode("utf-8")) > MAX_REPORT_BYTES - 8192:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REPORT_TOO_LARGE")
                    archive_id = "ARCH-" + source["source_digest"]
                    item = items.get(archive_id)
                    if item is None:
                        manifest = {**source, "schema": SCHEMA, "profile_binding": self.binding, "saved_at": _now()}
                        db.execute("INSERT INTO research_archives VALUES(?,?,?,?)", (archive_id, _json(manifest), digest(manifest), source["source_digest"]))
                        item = {"archive_id": archive_id, "version": 0, "visibility_digest": None, "visible": True, "manifest_digest": digest(manifest)}
                        self._visibility(db, item, True)
                    receipt = {"status": "SAVED", **{k: item[k] for k in ("archive_id", "version", "visible", "manifest_digest")}}
                else:
                    item = items.get(payload["archive_id"])
                    if item is None:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_NOT_FOUND")
                    if item["version"] != payload["expected_version"]:
                        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_VERSION_CONFLICT")
                    if item["visible"] != payload["visible"]:
                        self._visibility(db, item, payload["visible"])
                    receipt = {"status": "VISIBLE" if item["visible"] else "HIDDEN", **{k: item[k] for k in ("archive_id", "version", "visible", "manifest_digest")}}
                receipt["execution_authority"] = False
                db.execute("INSERT INTO research_archive_commands VALUES(?,?,?,?)", (command, request_hash, _json(receipt), digest(receipt)))
                self.lease.assert_owner()
                db.commit()
                return {**receipt, "idempotent": False}

    @staticmethod
    def _visibility(db, item, visible):
        body = {"archive_id": item["archive_id"], "version": item["version"] + 1, "visible": visible,
            "previous_digest": item["visibility_digest"], "recorded_at": _now()}
        db.execute("INSERT INTO research_archive_visibility VALUES(?,?,?,?)", (body["archive_id"], body["version"], _json(body), digest(body)))
        db.execute("INSERT INTO research_archive_heads VALUES(?,?,?) ON CONFLICT(archive_id) DO UPDATE SET version=excluded.version,digest=excluded.digest", (body["archive_id"], body["version"], digest(body)))
        item.update(version=body["version"], visible=visible, visibility_digest=digest(body))


def dispatch(action, payload, *, profile, lease):
    if type(lease) is not ProfileLease:
        raise StrategyWorkspaceError("RESEARCH_ARCHIVE_LEASE_REQUIRED")
    with lease.operation():
        service = ResearchArchives(profile, lease)
        try:
            if action == "research_archives":
                if type(payload) is not dict or set(payload) - {"source_offset", "archive_offset", "archive_query", "team_run_id"}:
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
                if "team_run_id" in payload and payload["team_run_id"] is None:
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
                return service.catalogue(**payload)
            if action == "research_archive_write_list":
                return service.list_writes(payload)
            if action == "research_archive_write_read":
                return service.read_write(payload)
            if action == "load_research_archive":
                if type(payload) is not dict or set(payload) != {"archive_id"}:
                    raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
                return service.load(payload["archive_id"])
            if action not in ACTIONS:
                raise StrategyWorkspaceError("RESEARCH_ARCHIVE_REQUEST_INVALID")
            return service.write(action, payload)
        except StrategyWorkspaceError:
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, RuntimeError) as exc:
            raise StrategyWorkspaceError("RESEARCH_ARCHIVE_SOURCE_UNAVAILABLE") from exc


def _strict_archive_json(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value

    def invalid_constant(_value):
        raise ValueError("non-finite JSON number")

    if type(raw) is not str or len(raw.encode("utf-8")) > _ARCHIVE_MAX_MANIFEST_BYTES:
        raise ValueError("archive JSON size invalid")
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid_constant)


def _archive_validation(result, detail_code, *, schema_result="UNVERIFIED", row_result="NOT_RUN",
                         archive_count=0, visibility_event_count=0, command_count=0,
                         local_reference_count=0, external_reference_count=0,
                         profile_binding_result="UNVERIFIED", request_digest_result="NOT_RUN",
                         external_reference_result=None, owner_reference_results=None,
                         profile_binding_hash=None):
    return {
        "validator_id": "ResearchArchives.backup_connection/1",
        "schema_id": _ARCHIVE_OWNER_SCHEMA_ID,
        "result": result,
        "detail_code": detail_code,
        "facts": {
            "schema_result": schema_result,
            "row_integrity_result": row_result,
            "archive_count": archive_count,
            "visibility_event_count": visibility_event_count,
            "command_count": command_count,
            "local_reference_count": local_reference_count,
            "external_reference_count": external_reference_count,
            "reference_result": external_reference_result or (
                "UNVERIFIED" if external_reference_count else
                "PASS" if row_result == "PASS" else "NOT_RUN"
            ),
            "profile_binding_result": profile_binding_result,
            "profile_binding_sha256": profile_binding_hash,
            "request_digest_result": request_digest_result,
            "owner_reference_results": owner_reference_results or {},
        },
    }


def _expected_archive_schema_rows():
    with closing(sqlite3.connect(":memory:")) as expected_db:
        for statement in _ARCHIVE_SCHEMA_STATEMENTS:
            expected_db.execute(statement)
        return tuple(
            tuple(row) for row in expected_db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
            )
        )


def _archive_schema_validation(db):
    rows = db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name LIMIT ?",
        (_ARCHIVE_MAX_SCHEMA_OBJECTS + 1,),
    ).fetchmany(_ARCHIVE_MAX_SCHEMA_OBJECTS + 1)
    if len(rows) > _ARCHIVE_MAX_SCHEMA_OBJECTS:
        return "FAIL", "PROFILE_BACKUP_ARCHIVE_SCHEMA_LIMIT_EXCEEDED"
    expected = _expected_archive_schema_rows()
    actual = tuple(
        tuple(row) for row in rows
        if (
            row[1] in _ARCHIVE_SCHEMA_OBJECT_NAMES
            or row[1].startswith("research_archive_")
            or row[2] in _ARCHIVE_SCHEMA_TABLES
        )
    )
    if not actual:
        return "UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_LAZY_STORE_UNPROVEN"
    if tuple(sorted(actual, key=lambda row: (row[0], row[1]))) != expected:
        return "FAIL", "PROFILE_BACKUP_ARCHIVE_SCHEMA_INVALID"
    return "PASS", None


def _archive_source_shape(manifest):
    if type(manifest) is not dict or set(manifest) != {
        "source_kind", "source_id", "references", "source_digest", "title",
        "schema", "profile_binding", "saved_at",
    }:
        return None
    kind, source_id = manifest.get("source_kind"), manifest.get("source_id")
    refs, source_digest, title = manifest.get("references"), manifest.get("source_digest"), manifest.get("title")
    if (
        type(kind) is not str or kind not in SOURCE_KINDS
        or type(source_id) is not str or not source_id or len(source_id) > 320
        or type(refs) is not list or not refs
        or type(source_digest) is not str or _ARCHIVE_SHA256.fullmatch(source_digest) is None
        or type(title) is not str or not title
        or manifest.get("schema") != SCHEMA
        or type(manifest.get("profile_binding")) is not str
        or _ARCHIVE_SHA256.fullmatch(manifest["profile_binding"]) is None
        or type(manifest.get("saved_at")) is not str
    ):
        return None
    if not manifest["saved_at"]:
        return None
    try:
        saved_at = datetime.fromisoformat(manifest["saved_at"])
    except ValueError:
        return None
    if saved_at.tzinfo is None:
        return None
    allowed_owners = {
        "DISCUSSION": {"STRATEGY_MESSAGE"},
        "TEAM": {"TEAM_RUN", "TEAM_ROLE"},
        "GRAPH": {"GRAPH_RECORD"},
        "RUNTIME": {"PAPER_SESSION"},
    }[kind]
    seen = set()
    for ref in refs:
        if (
            type(ref) is not dict or set(ref) != {"owner", "id", "digest"}
            or type(ref.get("owner")) is not str or ref["owner"] not in allowed_owners
            or type(ref.get("id")) is not str or not ref["id"]
            or type(ref.get("digest")) is not str
            or _ARCHIVE_SHA256.fullmatch(ref["digest"]) is None
            or (ref["owner"], ref["id"]) in seen
        ):
            return None
        seen.add((ref["owner"], ref["id"]))
    if kind == "DISCUSSION" and source_id != "default":
        return None
    if kind == "TEAM" and not any(ref["owner"] == "TEAM_RUN" and ref["id"] == source_id for ref in refs):
        return None
    if kind == "GRAPH" and (
        len(refs) != 1 or refs[0]["owner"] != "GRAPH_RECORD" or refs[0]["id"] != source_id
    ):
        return None
    if kind == "RUNTIME" and (len(refs) != 1 or refs[0]["owner"] != "PAPER_SESSION"):
        return None
    source_descriptor = {key: manifest[key] for key in ("source_kind", "source_id", "references")}
    if digest(source_descriptor) != source_digest:
        return None
    return kind, source_id, refs


def _discussion_reference_matches(db, reference):
    row = db.execute(
        "SELECT message_id,session_id,channel,sender_type,sender_id,sender_name,content,evidence,status,created_at "
        "FROM strategy_messages WHERE message_id=?",
        (reference["id"],),
    ).fetchone()
    if row is None:
        return False
    try:
        evidence = _strict_archive_json(row[7])
    except (TypeError, ValueError, UnicodeError):
        return False
    if type(evidence) is not dict:
        return False
    record = {
        "message_id": row[0], "session_id": row[1], "channel": row[2],
        "sender_type": row[3], "sender_id": row[4], "sender_name": row[5],
        "content": row[6], "evidence": evidence, "status": row[8], "created_at": row[9],
    }
    return digest(record) == reference["digest"]


_ARCHIVE_EXTERNAL_DATABASES = {
    "TEAM": ("research-team-records.sqlite3", "SQLITE_TEAM_RECORDS"),
    "GRAPH": ("research-graph-records.sqlite3", "SQLITE_GRAPH_RECORDS"),
    "RUNTIME": ("paper-session.sqlite3", "SQLITE_SESSION"),
}


def _open_archive_owner_db(reference_context, kind):
    """Open one declared sibling store as a stable, immutable cold input."""
    relative, expected_class = _ARCHIVE_EXTERNAL_DATABASES[kind]
    root_value = reference_context.get("owner_root")
    if not isinstance(root_value, (str, Path)):
        return None, "UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_OWNER_ROOT_UNAVAILABLE"
    root = Path(root_value).absolute()
    try:
        assert_owned_directory(root)
        if root.resolve(strict=True) != root:
            raise PathGuardError("owner root is not canonical")
        path = root / relative
        if path.is_symlink() or not path.is_file():
            return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_MISSING"
        resolved = path.resolve(strict=True)
        if not resolved.is_relative_to(root):
            return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_PATH_INVALID"
        for suffix in ("-wal", "-shm", "-journal"):
            sidecar = Path(str(path) + suffix)
            if sidecar.exists() or sidecar.is_symlink():
                return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_SIDECAR_PRESENT"
        declared = reference_context.get("declared_objects")
        if declared is not None:
            if type(declared) is not list:
                return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_MANIFEST_INVALID"
            matches = [item for item in declared if type(item) is dict and item.get("relative_path") == relative]
            if len(matches) != 1:
                return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_UNDECLARED"
            entry = matches[0]
            if (entry.get("class_id") != expected_class or entry.get("format_id") != "SQLITE"
                    or type(entry.get("artifact_bytes")) is not int
                    or type(entry.get("artifact_sha256")) is not str
                    or _ARCHIVE_SHA256.fullmatch(entry.get("artifact_sha256", "")) is None):
                return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_INVALID"
            expected_size, expected_hash = entry["artifact_bytes"], entry["artifact_sha256"]
        else:
            expected_size = expected_hash = None
        before = resolved.stat()
        sha = hashlib.sha256()
        size = 0
        with resolved.open("rb") as source:
            for block in iter(lambda: source.read(1024 * 1024), b""):
                size += len(block)
                sha.update(block)
        after = resolved.stat()
        if ((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns, before.st_ctime_ns)
                != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns)):
            return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_CHANGED"
        file_hash = sha.hexdigest()
        if expected_size is not None and (size != expected_size or file_hash != expected_hash):
            return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_HASH_MISMATCH"
        db = sqlite3.connect(resolved.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=5, isolation_level=None)
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            db.close()
            return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_SQLITE_INVALID"
        return db, "PASS", None
    except (OSError, sqlite3.Error, PathGuardError, RuntimeError, ValueError):
        return None, "FAIL", "PROFILE_BACKUP_ARCHIVE_OWNER_OBJECT_UNREADABLE"


def _verify_runtime_archive_references(db, references, *, source_id, expected_account_id,
                                       expected_profile_id, expected_profile_binding,
                                       expected_configuration_digest):
    from aq_next.paper_session import PaperSessionStore, verify_profile_backup_connection_v2
    from aq_next.runtime import (
        ApplicationRuntime, _fingerprint, _research_result_fingerprint, _research_result_unsigned,
    )

    owner = verify_profile_backup_connection_v2(db)
    if owner.get("result") == "FAIL":
        return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_OWNER_SCHEMA_INVALID"}
    if owner.get("result") != "PASS":
        return {"result": "UNVERIFIED", "detail_code": "RUNTIME_ARCHIVE_OWNER_SCHEMA_UNVERIFIED"}
    meta, rows, _head, _previous_head = PaperSessionStore._verify_db(db)
    if (meta.get("account_id") != expected_account_id
            or meta.get("profile_binding") != expected_profile_binding
            or meta.get("configuration_digest") != expected_configuration_digest):
        return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_PROFILE_SCOPE_MISMATCH"}
    by_key = {key: (kind, body, binding_hash) for key, kind, body, binding_hash, _seq in rows}
    for reference in references:
        key = reference.get("id")
        row = by_key.get(key)
        if row is None:
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_REFERENCE_MISSING"}
        kind, body, binding_hash = row
        if kind != "RESEARCH" or digest(body) != reference.get("digest"):
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_REFERENCE_DIGEST_MISMATCH"}
        binding = body.get("binding") if type(body) is dict else None
        if (key != "research:" + str(body.get("result", {}).get("result_id", ""))
                or type(binding) is not dict or _fingerprint(binding) != binding_hash
                or any(binding.get(name) != meta.get(name) for name in
                       ("session_id", "profile_binding", "account_id", "mode", "strategy_version"))):
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_HANDLE_BINDING_INVALID"}
        if source_id != meta["session_id"] + ":" + key:
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_SOURCE_ID_MISMATCH"}
        try:
            result = ApplicationRuntime._decode_research_result(body.get("result"))
            fingerprint = _research_result_fingerprint(result)
        except Exception:
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_RESEARCH_RESULT_INVALID"}
        if (result.result_id != _fingerprint(_research_result_unsigned(result))
                or body.get("result_fingerprint") != fingerprint
                or binding.get("result_fingerprint") != fingerprint
                or binding.get("result_id") != result.result_id
                or result.mode != "PAPER" or result.task.strategy_version != binding.get("strategy_version")
                or binding.get("snapshot_ref") != result.provenance.snapshot_ref
                or binding.get("snapshot_content_hash") != result.provenance.snapshot_content_hash
                or binding.get("snapshot_origin") != result.provenance.data_origin
                or binding.get("ledger_version") != result.ledger_version):
            return {"result": "FAIL", "detail_code": "RUNTIME_ARCHIVE_RESEARCH_BINDING_INVALID"}
    return {"result": "PASS", "detail_code": None}


def _verify_external_archive_references(
    db, kind, source_id, references, reference_context,
):
    if reference_context is None:
        return {"result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_ARCHIVE_EXTERNAL_CONTEXT_UNAVAILABLE"}
    source_profile = reference_context.get("source_profile")
    if type(source_profile) is not dict:
        return {"result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_ARCHIVE_SOURCE_PROFILE_UNAVAILABLE"}
    expected_profile_id = source_profile.get("profile_id")
    expected_account_id = source_profile.get("account_id")
    expected_profile_binding = source_profile.get("profile_binding_sha256")
    profile = reference_context.get("profile")
    expected_configuration_digest = reference_context.get("configuration_digest")
    if expected_configuration_digest is None:
        expected_configuration_digest = getattr(profile, "digest", None)
    if (type(expected_profile_id) is not str or not expected_profile_id
            or type(expected_account_id) is not str or not expected_account_id
            or type(expected_profile_binding) is not str
            or _ARCHIVE_SHA256.fullmatch(expected_profile_binding) is None):
        return {"result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_ARCHIVE_SOURCE_PROFILE_INVALID"}
    owner_db, open_result, open_detail = _open_archive_owner_db(reference_context, kind)
    if owner_db is None:
        return {"result": open_result, "detail_code": open_detail}
    try:
        if kind == "TEAM":
            from aq_next.research.team_records import verify_archive_references
            return verify_archive_references(
                owner_db, references, expected_account_id=expected_account_id,
                expected_profile_id=expected_profile_id,
            )
        if kind == "GRAPH":
            from aq_next.research.graph_records import verify_archive_references
            return verify_archive_references(
                owner_db, references, expected_account_id=expected_account_id,
                expected_profile_id=expected_profile_id,
                expected_profile_binding=expected_profile_binding,
            )
        if (
            type(expected_configuration_digest) is not str
            or _ARCHIVE_SHA256.fullmatch(expected_configuration_digest) is None
        ):
            return {
                "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_ARCHIVE_RUNTIME_CONFIGURATION_UNAVAILABLE",
            }
        return _verify_runtime_archive_references(
            owner_db, references, source_id=source_id,
            expected_account_id=expected_account_id,
            expected_profile_id=expected_profile_id,
            expected_profile_binding=expected_profile_binding,
            expected_configuration_digest=expected_configuration_digest,
        )
    except Exception as error:
        return {
            "result": "FAIL",
            "detail_code": f"PROFILE_BACKUP_ARCHIVE_{kind}_OWNER_VALIDATION_FAILED",
            "owner_error_code": str(error)[:160],
        }
    finally:
        owner_db.close()


def verify_profile_backup_connection(
    db: sqlite3.Connection, *, expected_profile_binding_hash: str | None = None,
    reference_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Cold-verify only ResearchArchives-owned schema and rows on a read-only DB.

    The expected binding is the value produced by ``profile_binding_for_path``
    at capture time. When given a cold reference context, external rows are
    resolved through their original read-only stores. This function never
    creates schema or acquires a lease.
    """
    if not isinstance(db, sqlite3.Connection):
        return _archive_validation(
            "UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_CONNECTION_REQUIRED"
        )
    try:
        query_only = db.execute("PRAGMA query_only").fetchone()
        if query_only is None or query_only[0] != 1:
            return _archive_validation(
                "UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_QUERY_ONLY_REQUIRED"
            )
        schema_result, schema_detail = _archive_schema_validation(db)
    except sqlite3.Error:
        return _archive_validation("UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_SCHEMA_READ_FAILED")
    if schema_result != "PASS":
        return _archive_validation(
            "FAIL" if schema_result == "FAIL" else "UNVERIFIED",
            schema_detail,
            schema_result=schema_result,
        )

    archive_count = visibility_count = command_count = 0
    local_reference_count = external_reference_count = 0
    external_reference_result = "PASS"
    owner_reference_results: dict[str, dict[str, Any]] = {}
    profile_binding_result = "PASS"
    request_digest_result = "PASS"
    expected_binding_valid = (
        type(expected_profile_binding_hash) is str
        and _ARCHIVE_SHA256.fullmatch(expected_profile_binding_hash) is not None
    )
    if expected_profile_binding_hash is not None and not expected_binding_valid:
        return _archive_validation(
            "FAIL", "PROFILE_BACKUP_ARCHIVE_EXPECTED_BINDING_INVALID",
            schema_result="PASS",
        )
    archive_rows: dict[str, tuple[str, dict[str, Any]]] = {}
    previous_row_factory = db.row_factory
    db.row_factory = sqlite3.Row
    try:
        for archive_id, raw_manifest, stored_manifest_digest, source_digest in db.execute(
            "SELECT archive_id,manifest,manifest_digest,source_digest FROM research_archives ORDER BY archive_id"
        ):
            archive_count += 1
            try:
                manifest = _strict_archive_json(raw_manifest)
            except (TypeError, ValueError, UnicodeError):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_MANIFEST_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                )
            shaped = _archive_source_shape(manifest)
            if (
                shaped is None
                or type(archive_id) is not str
                or archive_id != "ARCH-" + source_digest
                or manifest.get("source_digest") != source_digest
                or digest(manifest) != stored_manifest_digest
            ):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_MANIFEST_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                )
            if expected_binding_valid:
                if manifest["profile_binding"] != expected_profile_binding_hash:
                    return _archive_validation(
                        "FAIL", "PROFILE_BACKUP_ARCHIVE_PROFILE_BINDING_MISMATCH",
                        schema_result="PASS", archive_count=archive_count,
                        profile_binding_result="FAIL",
                    )
            else:
                profile_binding_result = "UNVERIFIED"
            kind, source_id, references = shaped
            if kind == "DISCUSSION":
                for reference in references:
                    if not _discussion_reference_matches(db, reference):
                        return _archive_validation(
                            "FAIL", "PROFILE_BACKUP_ARCHIVE_SOURCE_REFERENCE_MISMATCH",
                            schema_result="PASS", archive_count=archive_count,
                            local_reference_count=local_reference_count,
                            external_reference_count=external_reference_count,
                            profile_binding_result=profile_binding_result,
                        )
                    local_reference_count += 1
            else:
                external_reference_count += len(references)
                owner_result = _verify_external_archive_references(
                    db, kind, source_id, references, reference_context,
                )
                owner_reference_results[kind] = owner_result
                if owner_result.get("result") == "FAIL":
                    return _archive_validation(
                        "FAIL", owner_result.get("detail_code", "PROFILE_BACKUP_ARCHIVE_EXTERNAL_REFERENCE_INVALID"),
                        schema_result="PASS", row_result="PASS", archive_count=archive_count,
                        visibility_event_count=visibility_count, command_count=command_count,
                        local_reference_count=local_reference_count,
                        external_reference_count=external_reference_count,
                        profile_binding_result=profile_binding_result,
                        request_digest_result=request_digest_result,
                        external_reference_result="FAIL", owner_reference_results=owner_reference_results,
                    )
                if owner_result.get("result") != "PASS":
                    external_reference_result = "UNVERIFIED"
            archive_rows[archive_id] = (stored_manifest_digest, manifest)

        for archive_id, in db.execute(
            "SELECT archive_id FROM research_archive_heads ORDER BY archive_id"
        ):
            if archive_id not in archive_rows:
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_HEAD_ORPHANED",
                    schema_result="PASS", archive_count=archive_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
        for archive_id, in db.execute(
            "SELECT archive_id FROM research_archive_visibility "
            "GROUP BY archive_id ORDER BY archive_id"
        ):
            if archive_id not in archive_rows:
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_VISIBILITY_ORPHANED",
                    schema_result="PASS", archive_count=archive_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )

        visibility_by_archive: dict[str, dict[int, dict[str, Any]]] = {}
        for archive_id in archive_rows:
            previous = None
            current_body = None
            expected_version = 0
            version_bodies: dict[int, dict[str, Any]] = {}
            for version, raw_body, body_digest in db.execute(
                "SELECT version,body,body_digest FROM research_archive_visibility "
                "WHERE archive_id=? ORDER BY version",
                (archive_id,),
            ):
                expected_version += 1
                try:
                    body = _strict_archive_json(raw_body)
                except (TypeError, ValueError, UnicodeError):
                    return _archive_validation(
                        "FAIL", "PROFILE_BACKUP_ARCHIVE_VISIBILITY_INVALID",
                        schema_result="PASS", archive_count=archive_count,
                        visibility_event_count=visibility_count,
                        local_reference_count=local_reference_count,
                        external_reference_count=external_reference_count,
                    )
                if (
                    type(version) is not int or type(version) is bool
                    or version != expected_version
                    or type(body) is not dict
                    or set(body) != {"archive_id", "version", "visible", "previous_digest", "recorded_at"}
                    or body.get("archive_id") != archive_id
                    or body.get("version") != expected_version
                    or type(body.get("visible")) is not bool
                    or body.get("previous_digest") != previous
                    or type(body.get("recorded_at")) is not str
                    or not body.get("recorded_at")
                    or digest(body) != body_digest
                ):
                    return _archive_validation(
                        "FAIL", "PROFILE_BACKUP_ARCHIVE_VISIBILITY_INVALID",
                        schema_result="PASS", archive_count=archive_count,
                        visibility_event_count=visibility_count,
                        local_reference_count=local_reference_count,
                        external_reference_count=external_reference_count,
                    )
                try:
                    recorded_at = datetime.fromisoformat(body["recorded_at"])
                except ValueError:
                    return _archive_validation(
                        "FAIL", "PROFILE_BACKUP_ARCHIVE_VISIBILITY_INVALID",
                        schema_result="PASS", archive_count=archive_count,
                        visibility_event_count=visibility_count,
                        local_reference_count=local_reference_count,
                        external_reference_count=external_reference_count,
                    )
                if recorded_at.tzinfo is None:
                    return _archive_validation(
                        "FAIL", "PROFILE_BACKUP_ARCHIVE_VISIBILITY_INVALID",
                        schema_result="PASS", archive_count=archive_count,
                        visibility_event_count=visibility_count,
                        local_reference_count=local_reference_count,
                        external_reference_count=external_reference_count,
                    )
                previous = body_digest
                current_body = body
                version_bodies[expected_version] = body
                visibility_count += 1
            head = db.execute(
                "SELECT version,digest FROM research_archive_heads WHERE archive_id=?",
                (archive_id,),
            ).fetchone()
            if (
                current_body is None or head is None
                or type(head[0]) is not int or type(head[0]) is bool
                or tuple(head) != (expected_version, previous)
            ):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_HEAD_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            visibility_by_archive[archive_id] = version_bodies

        for command_key, request_digest, raw_receipt, receipt_digest in db.execute(
            "SELECT command_key,request_digest,receipt,receipt_digest "
            "FROM research_archive_commands ORDER BY command_key"
        ):
            command_count += 1
            try:
                receipt = _strict_archive_json(raw_receipt)
            except (TypeError, ValueError, UnicodeError):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_COMMAND_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count, command_count=command_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            if (
                type(command_key) is not str or not command_key or len(command_key) > 128
                or type(request_digest) is not str or _ARCHIVE_SHA256.fullmatch(request_digest) is None
                or type(receipt_digest) is not str or _ARCHIVE_SHA256.fullmatch(receipt_digest) is None
                or type(receipt) is not dict
                or set(receipt) != {
                    "status", "archive_id", "version", "visible", "manifest_digest", "execution_authority",
                }
                or receipt.get("status") not in {"SAVED", "VISIBLE", "HIDDEN"}
                or type(receipt.get("archive_id")) is not str
                or receipt["archive_id"] not in archive_rows
                or type(receipt.get("version")) is not int
                or type(receipt.get("version")) is bool
                or receipt["version"] < 1
                or receipt["version"] not in visibility_by_archive.get(receipt.get("archive_id"), {})
                or type(receipt.get("visible")) is not bool
                or receipt.get("manifest_digest") != archive_rows[receipt["archive_id"]][0]
                or receipt.get("execution_authority") is not False
                or digest(receipt) != receipt_digest
            ):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_COMMAND_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count, command_count=command_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            if visibility_by_archive[receipt["archive_id"]][receipt["version"]]["visible"] != receipt["visible"]:
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_COMMAND_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count, command_count=command_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            if (
                receipt["status"] == "VISIBLE" and not receipt["visible"]
                or receipt["status"] == "HIDDEN" and receipt["visible"]
            ):
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_COMMAND_INVALID",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count, command_count=command_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            manifest = archive_rows[receipt["archive_id"]][1]
            if receipt["status"] == "SAVED":
                candidates = {
                    digest({
                        "action": "save_research_archive",
                        "body": {
                            "command_key": command_key,
                            "source_kind": manifest["source_kind"],
                            "source_id": manifest["source_id"],
                            "source_digest": manifest["source_digest"],
                        },
                    })
                }
            else:
                candidates = {
                    digest({
                        "action": "research_archive_visibility",
                        "body": {
                            "command_key": command_key,
                            "archive_id": receipt["archive_id"],
                            "expected_version": expected_version,
                            "visible": receipt["visible"],
                        },
                    })
                    for expected_version in {receipt["version"], receipt["version"] - 1}
                    if expected_version >= 1
                }
            if request_digest not in candidates:
                return _archive_validation(
                    "FAIL", "PROFILE_BACKUP_ARCHIVE_COMMAND_REQUEST_DIGEST_MISMATCH",
                    schema_result="PASS", archive_count=archive_count,
                    visibility_event_count=visibility_count, command_count=command_count,
                    local_reference_count=local_reference_count,
                    external_reference_count=external_reference_count,
                )
            request_digest_result = "PASS"
        if external_reference_count and external_reference_result != "PASS":
            detail_code = "PROFILE_BACKUP_ARCHIVE_EXTERNAL_SOURCE_REFERENCE_UNVERIFIED"
        elif profile_binding_result != "PASS":
            detail_code = "PROFILE_BACKUP_ARCHIVE_PROFILE_BINDING_UNVERIFIED"
        else:
            detail_code = None
        result = "UNVERIFIED" if detail_code else "PASS"
        return _archive_validation(
            result, detail_code, schema_result="PASS", row_result="PASS",
            archive_count=archive_count, visibility_event_count=visibility_count,
            command_count=command_count, local_reference_count=local_reference_count,
            external_reference_count=external_reference_count,
            profile_binding_result=profile_binding_result,
            request_digest_result=request_digest_result,
            external_reference_result=external_reference_result,
            owner_reference_results=owner_reference_results,
            profile_binding_hash=expected_profile_binding_hash if expected_binding_valid else None,
        )
    except (sqlite3.Error, ValueError, TypeError, KeyError, UnicodeError):
        return _archive_validation(
            "UNVERIFIED", "PROFILE_BACKUP_ARCHIVE_READ_FAILED",
            schema_result="PASS", archive_count=archive_count,
            visibility_event_count=visibility_count, command_count=command_count,
            local_reference_count=local_reference_count,
            external_reference_count=external_reference_count,
            profile_binding_result=profile_binding_result,
            request_digest_result=request_digest_result,
            external_reference_result=external_reference_result,
            owner_reference_results=owner_reference_results,
        )
    finally:
        db.row_factory = previous_row_factory


__all__ = [
    "ACTIONS", "MAX_REPORT_BYTES", "SCHEMA", "ResearchArchives",
    "dispatch", "verify_profile_backup_connection",
]

