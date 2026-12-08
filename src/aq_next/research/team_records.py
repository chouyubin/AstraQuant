"""Append-only persistence for research-team role and run records.

This store follows the same discipline as
:class:`aq_next.research.graph_records.GraphResearchRecordStore`: the payload and
its content hash are written in one SQLite transaction, an existing record id can
only be replayed byte-for-byte, and the store accepts no model secret.  Records
are never deleted (U-04); retention policy is a later, separate decision.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from contextlib import closing
import json
import hashlib
from datetime import datetime
from pathlib import Path
import re
import sqlite3
from threading import RLock, local
from typing import Any, Mapping

from aq_next.contracts import digest
from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)
from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths
from aq_next.research.team import RoleRecord, TeamRunRecord
from aq_next.research.team_binding import (
    canonical_team_binding_json,
    expected_role_wire_body,
    validate_team_binding,
    validate_role_capacity_preflight,
)
from aq_next.persistence.event_facts import ensure_record_sequence, next_record_sequence, source_page, verified_payload, verify_record_sequence


IMMUTABILITY_VIOLATION = "TEAM_RECORD_IMMUTABILITY_VIOLATION"
BINDING_IMMUTABILITY_VIOLATION = "TEAM_BINDING_IMMUTABILITY_VIOLATION"
REQUEST_IMMUTABILITY_VIOLATION = "TEAM_REQUEST_IMMUTABILITY_VIOLATION"
_TEAM_COLD_INSPECTION_SEAL = object()

_ROLE_REQUEST_SCHEMA = "AQN-TEAM-ROLE-REQUEST/2"
_ROLE_ATTEMPT_START_SCHEMA = "AQN-TEAM-ROLE-ATTEMPT-START/1"
_ROLE_ATTEMPT_START_SCHEMA_V2 = "AQN-TEAM-ROLE-ATTEMPT-START/2"
_ROLE_ATTEMPT_START_SCHEMA_V3 = "AQN-TEAM-ROLE-ATTEMPT-START/3"
_ROLE_ATTEMPT_RESULT_SCHEMA = "AQN-TEAM-ROLE-ATTEMPT-RESULT/1"
_ROLE_RESULT_SCHEMA = "AQN-TEAM-ROLE-RESULT/2"
_REQUEST_FIELDS = frozenset({
    "record_schema", "request_id", "run_id", "task_id", "binding_hash", "role_id",
    "instrument_id", "messages", "response_format", "input_digest", "preflight",
    "status", "preflight_error", "created_at",
})
_ATTEMPT_START_FIELDS = frozenset({
    "record_schema", "attempt_id", "request_id", "run_id", "task_id", "binding_hash",
    "role_id", "route_index", "route_digest", "provider_id", "requested_model_id", "created_at",
})
_ATTEMPT_START_V2_FIELDS = _ATTEMPT_START_FIELDS | frozenset({
    "wire_body", "body_digest", "budget_request_identity_hash",
})
_ATTEMPT_START_FIELDS_BY_SCHEMA = {
    _ROLE_ATTEMPT_START_SCHEMA: _ATTEMPT_START_FIELDS,
    _ROLE_ATTEMPT_START_SCHEMA_V2: _ATTEMPT_START_V2_FIELDS,
    _ROLE_ATTEMPT_START_SCHEMA_V3: _ATTEMPT_START_V2_FIELDS,
}
_ATTEMPT_RESULT_FIELDS = frozenset({
    "record_schema", "attempt_id", "request_id", "run_id", "task_id", "binding_hash",
    "role_id", "route_index", "route_digest", "status", "fallback_reason",
    "response_reported_model", "response_model_source", "response_model_verified",
    "input_tokens", "output_tokens", "reserved_cost", "response_content", "response_digest", "error_code",
    "completed_at",
})
_RESULT_FIELDS = frozenset({
    "record_schema", "request_id", "run_id", "task_id", "binding_hash", "role_id",
    "status", "selected_attempt_id", "response_content", "response_digest", "error_code",
    "completed_at",
})
_STABLE_ERROR_CODE = re.compile(r"^[A-Z][A-Z0-9_]{0,63}$")
_SHA256_LOWER = re.compile(r"^[0-9a-f]{64}$")
_LATE_RESPONSE_SCHEMA = "AQN-TEAM-ROLE-LATE-RESPONSE/1"
_LATE_RESPONSE_FIELDS = frozenset({
    "record_schema", "late_id", "request_id", "run_id", "task_id", "binding_hash",
    "role_id", "attempt_id", "route_index", "route_digest", "provider_id",
    "requested_model_id", "response_content", "response_digest", "response_reported_model",
    "response_model_source", "response_model_verified", "input_tokens", "output_tokens",
    "response_bytes", "reason", "observed_at",
})


class TeamRecordStore:
    """Profile-owned append-only store for research-team records."""

    def __init__(self, profile: Path, *, profile_lease: ProfileLease) -> None:
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease,
            Path(profile) / "research-team-records.sqlite3",
            profile_root=profile,
        )
        self.path = self._profile_store_target
        self._schema_ready = False
        self._v2_schema_ready = False

    @profile_store_sqlite_commit
    def _ensure(self, *, versioned: bool = False) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db:
            if not self._schema_ready:
                existing_tables = {row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )}
                if existing_tables:
                    verify_profile_backup_connection(db)
                db.execute("PRAGMA journal_mode=WAL")
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_role_records ("
                    "record_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, "
                    "payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_run_records ("
                    "run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, snapshot_hash TEXT NOT NULL, "
                    "payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
                )
                db.commit()
                for table in ("team_role_records", "team_run_records"):
                    ensure_record_sequence(db, table)
                self._schema_ready = True
            if versioned and not self._v2_schema_ready:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_binding_records ("
                    "run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL UNIQUE, "
                    "payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_request_records ("
                    "request_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, "
                    "binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, payload TEXT NOT NULL, "
                    "payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_request_attempt_start_records ("
                    "attempt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, "
                    "task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, "
                    "route_index INTEGER NOT NULL, route_digest TEXT NOT NULL, payload TEXT NOT NULL, "
                    "payload_hash TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE(request_id,route_index))"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_request_attempt_result_records ("
                    "attempt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, "
                    "task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, "
                    "route_index INTEGER NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, "
                    "created_at TEXT NOT NULL)"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_request_result_records ("
                    "request_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, "
                    "binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, payload TEXT NOT NULL, "
                    "payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
                )
                db.execute(
                    "CREATE TABLE IF NOT EXISTS team_late_response_records("
                    "late_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, "
                    "task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, "
                    "attempt_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, "
                    "created_at TEXT NOT NULL)"
                )
                db.commit()
                for table in (
                    "team_binding_records", "team_request_records", "team_request_attempt_start_records",
                    "team_request_attempt_result_records", "team_request_result_records",
                    "team_late_response_records",
                ):
                    ensure_record_sequence(db, table)
                self._v2_schema_ready = True

    def _connect(self, *, read_only: bool = False) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.path.parent)
        assert_sqlite_owned_paths(self.path, allow_missing=not read_only)
        target = self.path.as_uri() + "?mode=ro" if read_only else self.path
        db = sqlite3.connect(target, uri=read_only)
        try:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            if read_only:
                db.execute("PRAGMA query_only=ON")
        except BaseException:
            db.close()
            raise
        return db

    @staticmethod
    def _serialize(record: Any) -> tuple[str, str]:
        payload_dict = asdict(record)
        if isinstance(record, TeamRunRecord):
            if record.next_research is None:
                # Optional scheduling metadata must not rewrite older immutable rows.
                payload_dict.pop("next_research", None)
            else:
                from aq_next.research.team import validate_next_research
                payload_dict["next_research"] = validate_next_research(record.next_research)
        if isinstance(record, RoleRecord):
            is_v2 = (record.config_version == "research-team-roles@2"
                     or record.config_version.startswith("research-team-roles@2|"))
        elif isinstance(record, TeamRunRecord):
            is_v2 = record.role_spec_version == "research-team-roles@2"
        else:
            is_v2 = False
        binding_hash = payload_dict.get("team_binding_hash")
        if is_v2:
            if not isinstance(binding_hash, str) or len(binding_hash) != 64:
                raise ValueError("TEAM_BINDING_REQUIRED")
            payload_dict["record_schema"] = (
                "AQN-TEAM-ROLE-RECORD/2" if isinstance(record, RoleRecord)
                else "AQN-TEAM-RUN-RECORD/2"
            )
        else:
            # New optional dataclass fields must not alter legacy asdict payloads.
            payload_dict.pop("team_binding_hash", None)
        payload = json.dumps(payload_dict, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return payload, digest(payload_dict)

    @staticmethod
    def _json_payload(value: Any) -> tuple[str, str]:
        payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)
        return payload, digest(value)

    @profile_store_sqlite_operation
    def _table_exists(self, table: str) -> bool:
        if not self.path.is_file():
            return False
        with closing(self._connect(read_only=True)) as db:
            return db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,),
            ).fetchone() is not None

    @profile_store_sqlite_commit
    def put_binding(self, value: dict[str, Any]) -> dict[str, Any]:
        """Persist one complete @2 binding before the runner's first model call.

        A run id is bound to exactly one payload. Reopening the same bytes is
        idempotent; a different binding under that run id is an immutable
        conflict.
        """
        binding = validate_team_binding(value)
        payload = canonical_team_binding_json(binding)
        payload_hash = digest(binding)
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT binding_hash,payload FROM team_binding_records WHERE run_id=?",
                (binding["run_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != binding["binding_hash"] or row[1] != payload:
                    raise ValueError(BINDING_IMMUTABILITY_VIOLATION)
                return binding
            by_hash = db.execute(
                "SELECT run_id FROM team_binding_records WHERE binding_hash=?",
                (binding["binding_hash"],),
            ).fetchone()
            if by_hash is not None:
                raise ValueError(BINDING_IMMUTABILITY_VIOLATION)
            db.execute(
                "INSERT INTO team_binding_records(run_id,task_id,binding_hash,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?)",
                (binding["run_id"], binding["task_id"], binding["binding_hash"], payload,
                 payload_hash, binding["created_at"], next_record_sequence(db, "team_binding_records")),
            )
            db.commit()
        return binding

    @profile_store_sqlite_operation
    def get_binding(self, run_id: str) -> dict[str, Any] | None:
        if not self._table_exists("team_binding_records"):
            return None
        with closing(self._connect(read_only=True)) as db:
            row = db.execute(
                "SELECT task_id,binding_hash,payload,payload_hash FROM team_binding_records WHERE run_id=?",
                (run_id,),
            ).fetchone()
        if row is None:
            return None
        value = verified_payload(row[2], row[3], error=BINDING_IMMUTABILITY_VIOLATION)
        binding = validate_team_binding(value)
        if binding["task_id"] != row[0] or binding["binding_hash"] != row[1] or binding["run_id"] != run_id:
            raise ValueError(BINDING_IMMUTABILITY_VIOLATION)
        return binding

    @profile_store_sqlite_operation
    def list_bindings(self) -> tuple[dict[str, Any], ...]:
        if not self._table_exists("team_binding_records"):
            return ()
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT run_id,task_id,binding_hash,payload,payload_hash FROM team_binding_records "
                "ORDER BY created_at,run_id"
            ).fetchall()
        result = []
        for run_id, task_id, binding_hash, payload, payload_hash in rows:
            value = validate_team_binding(verified_payload(payload, payload_hash, error=BINDING_IMMUTABILITY_VIOLATION))
            if value["run_id"] != run_id or value["task_id"] != task_id or value["binding_hash"] != binding_hash:
                raise ValueError(BINDING_IMMUTABILITY_VIOLATION)
            result.append(value)
        return tuple(result)

    @profile_store_sqlite_commit
    def put_request(self, value: dict[str, Any]) -> dict[str, Any]:
        """Durably record the complete request and preflight before dispatch."""
        if not isinstance(value, dict) or set(value) != _REQUEST_FIELDS:
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        if value.get("record_schema") != _ROLE_REQUEST_SCHEMA:
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        for name in ("request_id", "run_id", "task_id", "role_id", "created_at"):
            if not isinstance(value.get(name), str) or not value[name].strip():
                raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        if not isinstance(value.get("binding_hash"), str) or len(value["binding_hash"]) != 64:
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        if value["binding_hash"] not in value["request_id"] or value["role_id"] not in value["request_id"]:
            raise ValueError("TEAM_REQUEST_ID_BINDING_MISMATCH")
        if value.get("status") not in {"PREFLIGHTED", "PREFLIGHT_FAILED"}:
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        if not isinstance(value.get("messages"), list) or not isinstance(value.get("response_format"), dict):
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        if not isinstance(value.get("input_digest"), str) or len(value["input_digest"]) != 64:
            raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        expected_input_digest = digest({"messages": value["messages"], "response_format": value["response_format"]})
        if value["input_digest"] != expected_input_digest:
            raise ValueError("TEAM_REQUEST_INPUT_DIGEST_MISMATCH")
        preflight_errors = {
            "ROLE_CAPACITY_PREFLIGHT_UNAVAILABLE", "ROLE_CAPACITY_PREFLIGHT_FAILED",
            "ROLE_CAPACITY_PREFLIGHT_INVALID", "ROLE_PRIMARY_CAPACITY_UNAVAILABLE",
        }
        if value["status"] == "PREFLIGHTED":
            if value.get("preflight_error") is not None or not isinstance(value.get("preflight"), dict):
                raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        else:
            if value.get("preflight_error") not in preflight_errors:
                raise ValueError("TEAM_REQUEST_RECORD_INVALID")
            if value.get("preflight") is not None and not isinstance(value.get("preflight"), dict):
                raise ValueError("TEAM_REQUEST_RECORD_INVALID")
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            binding_row = db.execute(
                "SELECT binding_hash,task_id FROM team_binding_records WHERE run_id=?",
                (value["run_id"],),
            ).fetchone()
            if binding_row is None or binding_row[0] != value["binding_hash"] or binding_row[1] != value["task_id"]:
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            binding_payload = db.execute(
                "SELECT payload,payload_hash FROM team_binding_records WHERE run_id=?", (value["run_id"],),
            ).fetchone()
            if binding_payload is None:
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            binding = validate_team_binding(verified_payload(
                binding_payload[0], binding_payload[1], error=BINDING_IMMUTABILITY_VIOLATION,
            ))
            if (binding["run_id"] != value["run_id"] or binding["task_id"] != value["task_id"]
                    or binding["binding_hash"] != value["binding_hash"]):
                raise ValueError(BINDING_IMMUTABILITY_VIOLATION)
            if value.get("preflight") is not None:
                validated = validate_role_capacity_preflight(
                    value["preflight"], binding=binding, role_id=value["role_id"], request_id=value["request_id"],
                    messages=value["messages"], response_format=value["response_format"],
                )
                primary_qualified = bool(validated["routes"]) and validated["routes"][0]["status"] in {
                    "QUALIFIED", "BOUNDED",
                }
                if value["status"] == "PREFLIGHTED" and not primary_qualified:
                    raise ValueError("TEAM_REQUEST_PRIMARY_CAPACITY_NOT_QUALIFIED")
                if value["status"] == "PREFLIGHT_FAILED" and primary_qualified:
                    raise ValueError("TEAM_REQUEST_PREFLIGHT_FAILURE_MISMATCH")
                if (value["status"] == "PREFLIGHT_FAILED"
                        and value["preflight_error"] != "ROLE_PRIMARY_CAPACITY_UNAVAILABLE"):
                    raise ValueError("TEAM_REQUEST_PREFLIGHT_FAILURE_MISMATCH")
                value = {**value, "preflight": validated}
            payload, payload_hash = self._json_payload(value)
            row = db.execute(
                "SELECT payload_hash,payload FROM team_request_records WHERE request_id=?",
                (value["request_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                return value
            db.execute(
                "INSERT INTO team_request_records(request_id,run_id,task_id,binding_hash,role_id,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (value["request_id"], value["run_id"], value["task_id"], value["binding_hash"],
                 value["role_id"], payload, payload_hash, value["created_at"],
                 next_record_sequence(db, "team_request_records")),
            )
            db.commit()
        return value

    @profile_store_sqlite_commit
    def put_attempt_started(self, value: dict[str, Any]) -> dict[str, Any]:
        record, _inserted = self._put_attempt_started(value, schema_version=1)
        return record

    @profile_store_sqlite_commit
    def put_attempt_started_once(self, value: dict[str, Any]) -> bool:
        """Atomically claim STARTED; false means the identical attempt already exists.

        A trusted router must dispatch only when this returns true. The public
        record itself remains unchanged, and conflicting replays still fail.
        """
        _record, inserted = self._put_attempt_started(value, schema_version=1)
        return inserted

    @profile_store_sqlite_commit
    def put_attempt_started_v2(self, value: dict[str, Any]) -> dict[str, Any]:
        record, _inserted = self._put_attempt_started(value, schema_version=2)
        return record

    @profile_store_sqlite_commit
    def put_attempt_started_v2_once(self, value: dict[str, Any]) -> bool:
        _record, inserted = self._put_attempt_started(value, schema_version=2)
        return inserted

    @profile_store_sqlite_commit
    def put_attempt_started_v3(self, value: dict[str, Any]) -> dict[str, Any]:
        record, _inserted = self._put_attempt_started(value, schema_version=3)
        return record

    @profile_store_sqlite_commit
    def put_attempt_started_v3_once(self, value: dict[str, Any]) -> bool:
        _record, inserted = self._put_attempt_started(value, schema_version=3)
        return inserted

    def _put_attempt_started(
        self, value: dict[str, Any], *, schema_version: int,
    ) -> tuple[dict[str, Any], bool]:
        """Durably journal the selected route before the provider sends it."""
        expected_fields = _ATTEMPT_START_FIELDS if schema_version == 1 else _ATTEMPT_START_V2_FIELDS
        expected_schema = {
            1: _ROLE_ATTEMPT_START_SCHEMA,
            2: _ROLE_ATTEMPT_START_SCHEMA_V2,
            3: _ROLE_ATTEMPT_START_SCHEMA_V3,
        }.get(schema_version)
        if not isinstance(value, dict) or set(value) != expected_fields:
            raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        if value.get("record_schema") != expected_schema:
            raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        for name in ("attempt_id", "request_id", "run_id", "task_id", "role_id", "provider_id",
                     "requested_model_id", "created_at"):
            if not isinstance(value.get(name), str) or not value[name].strip():
                raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        if not isinstance(value.get("binding_hash"), str) or len(value["binding_hash"]) != 64:
            raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        if type(value.get("route_index")) is not int or value["route_index"] < 0:
            raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        if not isinstance(value.get("route_digest"), str) or len(value["route_digest"]) != 64:
            raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        if schema_version in {2, 3}:
            if (not isinstance(value.get("wire_body"), dict)
                    or not isinstance(value.get("body_digest"), str)
                    or not _SHA256_LOWER.fullmatch(value["body_digest"])
                    or not isinstance(value.get("budget_request_identity_hash"), str)
                    or not _SHA256_LOWER.fullmatch(value["budget_request_identity_hash"])):
                raise ValueError("TEAM_REQUEST_ATTEMPT_START_INVALID")
        payload, payload_hash = self._json_payload(value)
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            request = db.execute(
                "SELECT task_id,binding_hash,role_id,payload,payload_hash FROM team_request_records WHERE request_id=?",
                (value["request_id"],),
            ).fetchone()
            if request is None or request[0] != value["task_id"] or request[1] != value["binding_hash"] or request[2] != value["role_id"]:
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            initial = verified_payload(request[3], request[4], error=REQUEST_IMMUTABILITY_VIOLATION)
            if (initial.get("request_id") != value["request_id"] or initial.get("run_id") != value["run_id"]
                    or initial.get("task_id") != request[0] or initial.get("binding_hash") != request[1]
                    or initial.get("role_id") != request[2]):
                raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
            preflight_routes = initial.get("preflight", {}).get("routes", ())
            route_index = value["route_index"]
            if (initial.get("status") != "PREFLIGHTED" or route_index >= len(preflight_routes)
                    or not isinstance(preflight_routes[route_index], dict)
                    or preflight_routes[route_index].get("status") not in {"QUALIFIED", "BOUNDED"}
                    or preflight_routes[route_index].get("route_digest") != value["route_digest"]):
                raise ValueError("TEAM_REQUEST_ROUTE_NOT_PREFLIGHTED")
            attempt_id_expected = f"{value['request_id']}:route:{route_index}:{value['route_digest'][:16]}"
            if value["attempt_id"] != attempt_id_expected:
                raise ValueError("TEAM_REQUEST_ATTEMPT_ID_INVALID")
            row = db.execute(
                "SELECT payload_hash,payload FROM team_request_attempt_start_records WHERE attempt_id=?",
                (value["attempt_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                return value, False
            binding_row = db.execute(
                "SELECT payload,payload_hash FROM team_binding_records WHERE run_id=?",
                (value["run_id"],),
            ).fetchone()
            if binding_row is None:
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            binding = validate_team_binding(verified_payload(
                binding_row[0], binding_row[1], error=BINDING_IMMUTABILITY_VIOLATION,
            ))
            bound_role = next((item for item in binding["roles"] if item["role_id"] == value["role_id"]), None)
            if bound_role is None or route_index > len(bound_role["fallbacks"]):
                raise ValueError("TEAM_REQUEST_ROUTE_NOT_BOUND")
            route = [bound_role["primary"], *bound_role["fallbacks"]][route_index]
            if (value["route_digest"] != digest(route) or value["provider_id"] != route["provider_id"]
                    or value["requested_model_id"] != route["requested_model_id"]):
                raise ValueError("TEAM_REQUEST_ROUTE_BINDING_MISMATCH")
            if schema_version == 2:
                self._validate_wire_body(value, initial, route, preflight_routes[route_index])
            elif schema_version == 3:
                self._validate_wire_body_v3(value, initial, route, preflight_routes[route_index])
            starts = db.execute(
                "SELECT route_index,attempt_id FROM team_request_attempt_start_records WHERE request_id=? ORDER BY route_index",
                (value["request_id"],),
            ).fetchall()
            if not starts and route_index != 0:
                raise ValueError("TEAM_REQUEST_PRIMARY_ATTEMPT_REQUIRED")
            if starts:
                prior_index, prior_id = starts[-1]
                if route_index <= prior_index:
                    raise ValueError("TEAM_REQUEST_ROUTE_ORDER_INVALID")
                prior_result = db.execute(
                    "SELECT payload,payload_hash FROM team_request_attempt_result_records WHERE attempt_id=?", (prior_id,),
                ).fetchone()
                if (prior_result is None or verified_payload(
                        prior_result[0], prior_result[1], error=REQUEST_IMMUTABILITY_VIOLATION,
                    ).get("status") not in {"FAILED", "INDETERMINATE"}):
                    raise ValueError("TEAM_REQUEST_FALLBACK_WITHOUT_FAILURE")
                if any(preflight_routes[index].get("status") in {"QUALIFIED", "BOUNDED"}
                       for index in range(prior_index + 1, route_index)):
                    raise ValueError("TEAM_REQUEST_FALLBACK_ORDER_INVALID")
            db.execute(
                "INSERT INTO team_request_attempt_start_records(attempt_id,request_id,run_id,task_id,binding_hash,role_id,route_index,route_digest,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (value["attempt_id"], value["request_id"], value["run_id"], value["task_id"],
                 value["binding_hash"], value["role_id"], route_index, value["route_digest"],
                 payload, payload_hash, value["created_at"],
                 next_record_sequence(db, "team_request_attempt_start_records")),
            )
            db.commit()
        return value, True

    @staticmethod
    def _validate_wire_body(
        value: dict[str, Any], request: dict[str, Any], route: dict[str, Any],
        preflight_route: dict[str, Any],
    ) -> None:
        """Bind a START/2 public wire body to its request and frozen route."""
        body = value["wire_body"]
        try:
            wire_bytes = json.dumps(
                body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise ValueError("TEAM_REQUEST_ATTEMPT_WIRE_BODY_INVALID") from exc
        if hashlib.sha256(wire_bytes).hexdigest() != value["body_digest"]:
            raise ValueError("TEAM_REQUEST_ATTEMPT_BODY_DIGEST_MISMATCH")
        capacity = route["capacity"]
        if len(wire_bytes) > capacity["max_input_bytes"]:
            raise ValueError("TEAM_REQUEST_ATTEMPT_WIRE_INPUT_LIMIT")
        if (preflight_route.get("status") not in {"QUALIFIED", "BOUNDED"}
                or preflight_route.get("reserved_output_tokens") != capacity["output_tokens"]):
            raise ValueError("TEAM_REQUEST_ATTEMPT_OUTPUT_CAPACITY_MISMATCH")
        protocol = route["protocol"]
        logical_format = request["response_format"]
        if protocol == "google-gemini-generate-content":
            # Gemini carries the selected model in the URL, not its JSON body.
            # The full canonical comparison below binds that URL-independent
            # body to the frozen model and route digest.
            pass
        elif body.get("model") != route["requested_model_id"]:
            raise ValueError("TEAM_REQUEST_ATTEMPT_MODEL_MISMATCH")
        if protocol in {"anthropic-messages", "google-gemini-generate-content"}:
            try:
                expected = expected_role_wire_body(
                    route, request["messages"], logical_format,
                )
            except (KeyError, TypeError, ValueError) as exc:
                raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH") from exc
            if body != expected:
                raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH")
            return
        if protocol == "openai-chat-completions":
            if "max_output_tokens" in body:
                raise ValueError("TEAM_REQUEST_ATTEMPT_OUTPUT_CAPACITY_MISMATCH")
            input_value = body.get("messages")
            output_cap = body.get("max_tokens")
            if body.get("response_format") != logical_format:
                raise ValueError("TEAM_REQUEST_ATTEMPT_SCHEMA_MISMATCH")
        elif protocol == "openai-responses":
            if "max_tokens" in body:
                raise ValueError("TEAM_REQUEST_ATTEMPT_OUTPUT_CAPACITY_MISMATCH")
            input_value = body.get("input")
            output_cap = body.get("max_output_tokens")
            if (not isinstance(logical_format, dict) or set(logical_format) - {"type", "json_schema"}
                    or logical_format.get("type") != "json_schema"
                    or not isinstance(logical_format.get("json_schema"), dict)):
                raise ValueError("TEAM_REQUEST_ATTEMPT_SCHEMA_UNSUPPORTED")
            source_schema = logical_format["json_schema"]
            if set(source_schema) - {"name", "schema", "strict", "description"}:
                raise ValueError("TEAM_REQUEST_ATTEMPT_SCHEMA_UNSUPPORTED")
            expected_format = {"type": "json_schema", **source_schema}
            text_value = body.get("text")
            if not isinstance(text_value, dict) or text_value.get("format") != expected_format:
                raise ValueError("TEAM_REQUEST_ATTEMPT_SCHEMA_MISMATCH")
        else:
            raise ValueError("TEAM_REQUEST_ATTEMPT_PROTOCOL_UNSUPPORTED")
        if input_value != request["messages"]:
            raise ValueError("TEAM_REQUEST_ATTEMPT_INPUT_MISMATCH")
        if type(output_cap) is not int or output_cap != capacity["output_tokens"]:
            raise ValueError("TEAM_REQUEST_ATTEMPT_OUTPUT_CAPACITY_MISMATCH")

        options = route["request_options"]
        for name, expected in options.items():
            if protocol == "openai-responses" and name == "reasoning_effort":
                reasoning = body.get("reasoning")
                if not isinstance(reasoning, dict) or reasoning.get("effort") != expected:
                    raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH")
            elif body.get(name) != expected:
                raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH")

    @staticmethod
    def _validate_wire_body_v3(
        value: dict[str, Any], request: dict[str, Any], route: dict[str, Any],
        preflight_route: dict[str, Any],
    ) -> None:
        """Bind START/3 to the complete canonical effective-options body."""
        TeamRecordStore._validate_wire_body(value, request, route, preflight_route)
        try:
            expected = expected_role_wire_body(route, request["messages"], request["response_format"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH") from exc
        if value["wire_body"] != expected:
            raise ValueError("TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH")

    @profile_store_sqlite_commit
    def put_attempt_result(self, value: dict[str, Any]) -> dict[str, Any]:
        """Append one terminal provider outcome for a previously journaled attempt."""
        if not isinstance(value, dict) or set(value) != _ATTEMPT_RESULT_FIELDS:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if value.get("record_schema") != _ROLE_ATTEMPT_RESULT_SCHEMA:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if value.get("status") not in {"SUCCEEDED", "FAILED", "INDETERMINATE"}:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if type(value.get("response_model_verified")) is not bool:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if value.get("response_reported_model") is None:
            if value.get("response_model_source") != "UNKNOWN" or value["response_model_verified"]:
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        else:
            if value.get("response_model_source") not in {"PROVIDER_RESPONSE_FIELD", "SIGNED_PROVIDER_ATTESTATION"}:
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
            if value["response_model_verified"] != (value["response_model_source"] == "SIGNED_PROVIDER_ATTESTATION"):
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if value.get("input_tokens") is not None and (type(value["input_tokens"]) is not int or value["input_tokens"] < 0):
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if type(value.get("output_tokens")) is not int or value["output_tokens"] < 0:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if not isinstance(value.get("reserved_cost"), str):
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        if value["status"] == "SUCCEEDED":
            if not isinstance(value.get("response_content"), str) or value.get("error_code") is not None:
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
            if value.get("response_digest") != digest(value["response_content"]):
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        elif (not isinstance(value.get("error_code"), str)
              or not _STABLE_ERROR_CODE.fullmatch(value["error_code"])):
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        elif value.get("response_content") is not None or value.get("response_digest") is not None:
            raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
        payload, payload_hash = self._json_payload(value)
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            start = db.execute(
                "SELECT payload_hash,payload FROM team_request_attempt_start_records WHERE attempt_id=? AND request_id=?",
                (value["attempt_id"], value["request_id"]),
            ).fetchone()
            if start is None:
                raise ValueError("TEAM_REQUEST_ATTEMPT_START_MISSING")
            start_value = verified_payload(start[1], start[0], error=REQUEST_IMMUTABILITY_VIOLATION)
            for key in ("run_id", "task_id", "binding_hash", "role_id", "route_index", "route_digest"):
                if start_value[key] != value[key]:
                    raise ValueError("TEAM_REQUEST_ATTEMPT_BINDING_MISMATCH")
            request_row = db.execute(
                "SELECT payload,payload_hash FROM team_request_records WHERE request_id=?", (value["request_id"],),
            ).fetchone()
            if request_row is None:
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            request_value = verified_payload(request_row[0], request_row[1], error=REQUEST_IMMUTABILITY_VIOLATION)
            if (request_value.get("request_id") != value["request_id"]
                    or request_value.get("run_id") != value["run_id"]
                    or request_value.get("task_id") != value["task_id"]
                    or request_value.get("binding_hash") != value["binding_hash"]
                    or request_value.get("role_id") != value["role_id"]):
                raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
            preflight_routes = request_value.get("preflight", {}).get("routes", ())
            if value["route_index"] >= len(preflight_routes):
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_INVALID")
            preflight_route = preflight_routes[value["route_index"]]
            if (value["output_tokens"] > preflight_route["reserved_output_tokens"]
                    or (preflight_route.get("status") != "BOUNDED"
                        and value["input_tokens"] is not None
                        and value["input_tokens"] > preflight_route["input_tokens"])):
                raise ValueError("TEAM_REQUEST_ATTEMPT_RESULT_CAPACITY_EXCEEDED")
            row = db.execute(
                "SELECT payload_hash,payload FROM team_request_attempt_result_records WHERE attempt_id=?",
                (value["attempt_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                return value
            db.execute(
                "INSERT INTO team_request_attempt_result_records(attempt_id,request_id,run_id,task_id,binding_hash,role_id,route_index,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (value["attempt_id"], value["request_id"], value["run_id"], value["task_id"],
                 value["binding_hash"], value["role_id"], value["route_index"], payload, payload_hash,
                 value["completed_at"], next_record_sequence(db, "team_request_attempt_result_records")),
            )
            db.commit()
        return value

    @profile_store_sqlite_commit
    def put_request_result(self, value: dict[str, Any]) -> dict[str, Any]:
        """Append one immutable terminal result for a preflighted role request."""
        if not isinstance(value, dict) or set(value) != _RESULT_FIELDS:
            raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        if value.get("record_schema") != _ROLE_RESULT_SCHEMA:
            raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        for name in ("request_id", "run_id", "task_id", "role_id", "completed_at"):
            if not isinstance(value.get(name), str) or not value[name].strip():
                raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        if not isinstance(value.get("binding_hash"), str) or len(value["binding_hash"]) != 64:
            raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        if value.get("status") not in {"SUCCEEDED", "FAILED", "INDETERMINATE"}:
            raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        if value["status"] == "SUCCEEDED":
            if not isinstance(value.get("selected_attempt_id"), str) or not isinstance(value.get("response_content"), str):
                raise ValueError("TEAM_REQUEST_RESULT_INVALID")
            if not isinstance(value.get("response_digest"), str) or len(value["response_digest"]) != 64:
                raise ValueError("TEAM_REQUEST_RESULT_INVALID")
            if value.get("error_code") is not None:
                raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        elif (value.get("selected_attempt_id") is not None or value.get("response_content") is not None
              or value.get("response_digest") is not None or not isinstance(value.get("error_code"), str)
              or not _STABLE_ERROR_CODE.fullmatch(value["error_code"])):
            raise ValueError("TEAM_REQUEST_RESULT_INVALID")
        payload, payload_hash = self._json_payload(value)
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            request = db.execute(
                "SELECT task_id,binding_hash,role_id,payload,payload_hash FROM team_request_records WHERE request_id=?",
                (value["request_id"],),
            ).fetchone()
            if (request is None or request[:3] != (value["task_id"], value["binding_hash"], value["role_id"])):
                raise ValueError("TEAM_REQUEST_BINDING_MISMATCH")
            request_payload = verified_payload(request[3], request[4], error=REQUEST_IMMUTABILITY_VIOLATION)
            if (request_payload.get("request_id") != value["request_id"]
                    or request_payload.get("run_id") != value["run_id"]
                    or request_payload.get("task_id") != request[0]
                    or request_payload.get("binding_hash") != request[1]
                    or request_payload.get("role_id") != request[2]):
                raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
            if value["status"] == "SUCCEEDED":
                attempt = db.execute(
                    "SELECT r.payload,r.payload_hash,s.payload,s.payload_hash FROM team_request_attempt_result_records r "
                    "JOIN team_request_attempt_start_records s ON s.attempt_id=r.attempt_id "
                    "WHERE r.attempt_id=? AND r.request_id=?",
                    (value["selected_attempt_id"], value["request_id"]),
                ).fetchone()
                if attempt is None:
                    raise ValueError("TEAM_REQUEST_SELECTED_ATTEMPT_MISSING")
                attempt_payload = verified_payload(attempt[0], attempt[1], error=REQUEST_IMMUTABILITY_VIOLATION)
                start_payload = verified_payload(attempt[2], attempt[3], error=REQUEST_IMMUTABILITY_VIOLATION)
                if start_payload.get("record_schema") not in {
                    _ROLE_ATTEMPT_START_SCHEMA_V2, _ROLE_ATTEMPT_START_SCHEMA_V3,
                }:
                    raise ValueError("TEAM_REQUEST_SELECTED_ATTEMPT_WIRE_EVIDENCE_MISSING")
                if attempt_payload.get("status") != "SUCCEEDED" or attempt_payload.get("response_content") != value["response_content"]:
                    raise ValueError("TEAM_REQUEST_SELECTED_ATTEMPT_MISMATCH")
                if attempt_payload.get("response_digest") != value["response_digest"]:
                    raise ValueError("TEAM_REQUEST_SELECTED_ATTEMPT_MISMATCH")
            starts = db.execute(
                "SELECT s.attempt_id,r.payload,r.payload_hash,s.payload,s.payload_hash FROM team_request_attempt_start_records s "
                "LEFT JOIN team_request_attempt_result_records r ON r.attempt_id=s.attempt_id "
                "WHERE s.request_id=? ORDER BY s.route_index",
                (value["request_id"],),
            ).fetchall()
            statuses = []
            for row in starts:
                start_payload = verified_payload(row[3], row[4], error=REQUEST_IMMUTABILITY_VIOLATION)
                if start_payload.get("attempt_id") != row[0] or start_payload.get("request_id") != value["request_id"]:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                if row[1] is None:
                    statuses.append(None)
                else:
                    attempt_payload = verified_payload(row[1], row[2], error=REQUEST_IMMUTABILITY_VIOLATION)
                    if attempt_payload.get("attempt_id") != row[0] or attempt_payload.get("request_id") != value["request_id"]:
                        raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                    statuses.append(attempt_payload.get("status"))
            if value["status"] == "SUCCEEDED":
                if any(status is None for status in statuses) or statuses[-1] != "SUCCEEDED" or starts[-1][0] != value["selected_attempt_id"]:
                    raise ValueError("TEAM_REQUEST_RESULT_ATTEMPT_CHAIN_INVALID")
                if any(status == "SUCCEEDED" for status in statuses[:-1]):
                    raise ValueError("TEAM_REQUEST_RESULT_ATTEMPT_CHAIN_INVALID")
            elif value["status"] == "INDETERMINATE":
                if (not statuses or statuses[-1] not in {None, "INDETERMINATE"}
                        or any(status not in {"FAILED", None, "INDETERMINATE"} for status in statuses[:-1])):
                    raise ValueError("TEAM_REQUEST_RESULT_ATTEMPT_CHAIN_INVALID")
            elif not statuses or any(status != "FAILED" for status in statuses):
                raise ValueError("TEAM_REQUEST_RESULT_ATTEMPT_CHAIN_INVALID")
            row = db.execute(
                "SELECT payload_hash,payload FROM team_request_result_records WHERE request_id=?",
                (value["request_id"],),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                return value
            db.execute(
                "INSERT INTO team_request_result_records(request_id,run_id,task_id,binding_hash,role_id,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?)",
                (value["request_id"], value["run_id"], value["task_id"], value["binding_hash"],
                 value["role_id"], payload, payload_hash, value["completed_at"],
                 next_record_sequence(db, "team_request_result_records")),
            )
            db.commit()
        return value

    @profile_store_sqlite_operation
    def list_requests(self, run_id: str) -> tuple[dict[str, Any], ...]:
        if not self._table_exists("team_request_records"):
            return ()
        with closing(self._connect(read_only=True)) as db:
            rows = db.execute(
                "SELECT request_id,payload,payload_hash FROM team_request_records WHERE run_id=? ORDER BY created_at,request_id",
                (run_id,),
            ).fetchall()
            result = []
            for request_id, payload, payload_hash in rows:
                request = verified_payload(payload, payload_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
                attempts = db.execute(
                "SELECT s.payload,s.payload_hash,r.payload,r.payload_hash FROM team_request_attempt_start_records s "
                "LEFT JOIN team_request_attempt_result_records r ON r.attempt_id=s.attempt_id "
                "WHERE s.request_id=? ORDER BY s.route_index",
                    (request_id,),
                ).fetchall()
                terminal = db.execute(
                    "SELECT payload,payload_hash FROM team_request_result_records WHERE request_id=?",
                    (request_id,),
                ).fetchone()
                result.append({
                    "request": request,
                    "attempts": tuple({
                        "start": verified_payload(row[0], row[1], error=REQUEST_IMMUTABILITY_VIOLATION),
                        "result": None if row[2] is None else verified_payload(
                            row[2], row[3], error=REQUEST_IMMUTABILITY_VIOLATION
                        ),
                    } for row in attempts),
                    "result": None if terminal is None else verified_payload(
                        terminal[0], terminal[1], error=REQUEST_IMMUTABILITY_VIOLATION
                    ),
                })
        return tuple(result)

    @profile_store_sqlite_commit
    def put_late_response(self, value: dict[str, Any]) -> dict[str, Any]:
        """Append a verified late provider response without changing selection."""
        if not isinstance(value, dict) or set(value) != _LATE_RESPONSE_FIELDS:
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if value.get("record_schema") != _LATE_RESPONSE_SCHEMA:
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        for name in ("request_id", "run_id", "task_id", "role_id", "attempt_id", "provider_id",
                     "requested_model_id", "observed_at"):
            if not isinstance(value.get(name), str) or not value[name].strip():
                raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if (not isinstance(value.get("binding_hash"), str) or not _SHA256_LOWER.fullmatch(value["binding_hash"])
                or not isinstance(value.get("route_digest"), str) or not _SHA256_LOWER.fullmatch(value["route_digest"])):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if (type(value.get("route_index")) is not int or value["route_index"] < 0
                or not isinstance(value.get("response_content"), str)
                or value.get("response_digest") != digest(value["response_content"])):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if value.get("response_reported_model") is None:
            if value.get("response_model_source") != "UNKNOWN" or value.get("response_model_verified") is not False:
                raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        elif (not isinstance(value.get("response_reported_model"), str)
              or value.get("response_model_source") not in {"PROVIDER_RESPONSE_FIELD", "SIGNED_PROVIDER_ATTESTATION"}
              or value.get("response_model_verified") is not (value.get("response_model_source") == "SIGNED_PROVIDER_ATTESTATION")):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if (value.get("input_tokens") is not None
                and (type(value["input_tokens"]) is not int or value["input_tokens"] < 0)):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if (type(value.get("output_tokens")) is not int or value["output_tokens"] < 0
                or type(value.get("response_bytes")) is not int or value["response_bytes"] < 0):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if value["response_bytes"] < len(value["response_content"].encode("utf-8")):
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        if value.get("reason") not in {"ATTEMPT_TERMINAL_SEALED", "TERMINAL_SELECTION_CLOSED"}:
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")
        try:
            observed = datetime.fromisoformat(value["observed_at"])
        except ValueError as exc:
            raise ValueError("TEAM_LATE_RESPONSE_INVALID") from exc
        if observed.tzinfo is None or observed.utcoffset() is None:
            raise ValueError("TEAM_LATE_RESPONSE_INVALID")

        late_identity = {key: item for key, item in value.items()
                         if key not in {"late_id", "observed_at", "reason"}}
        expected_late_id = digest(late_identity)
        if value.get("late_id") != expected_late_id:
            raise ValueError("TEAM_LATE_RESPONSE_ID_MISMATCH")
        self._ensure(versioned=True)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute(
                "SELECT payload,payload_hash FROM team_late_response_records WHERE late_id=?",
                (value["late_id"],),
            ).fetchone()
            if existing is not None:
                saved = verified_payload(existing[0], existing[1], error=REQUEST_IMMUTABILITY_VIOLATION)
                saved_identity = {key: item for key, item in saved.items()
                                  if key not in {"late_id", "observed_at", "reason"}}
                if saved_identity != late_identity:
                    raise ValueError(REQUEST_IMMUTABILITY_VIOLATION)
                return saved

            request_row = db.execute(
                "SELECT payload,payload_hash FROM team_request_records WHERE request_id=?", (value["request_id"],),
            ).fetchone()
            if request_row is None:
                raise ValueError("TEAM_LATE_RESPONSE_REQUEST_MISSING")
            request = verified_payload(request_row[0], request_row[1], error=REQUEST_IMMUTABILITY_VIOLATION)
            if (request.get("run_id") != value["run_id"] or request.get("task_id") != value["task_id"]
                    or request.get("binding_hash") != value["binding_hash"]
                    or request.get("role_id") != value["role_id"]):
                raise ValueError("TEAM_LATE_RESPONSE_BINDING_MISMATCH")
            start_row = db.execute(
                "SELECT payload,payload_hash FROM team_request_attempt_start_records WHERE attempt_id=? AND request_id=?",
                (value["attempt_id"], value["request_id"]),
            ).fetchone()
            result_row = db.execute(
                "SELECT payload,payload_hash FROM team_request_attempt_result_records WHERE attempt_id=? AND request_id=?",
                (value["attempt_id"], value["request_id"]),
            ).fetchone()
            if start_row is None or result_row is None:
                raise ValueError("TEAM_LATE_RESPONSE_ATTEMPT_MISSING")
            start = verified_payload(start_row[0], start_row[1], error=REQUEST_IMMUTABILITY_VIOLATION)
            attempt_result = verified_payload(result_row[0], result_row[1], error=REQUEST_IMMUTABILITY_VIOLATION)
            if start.get("record_schema") not in {
                _ROLE_ATTEMPT_START_SCHEMA_V2, _ROLE_ATTEMPT_START_SCHEMA_V3,
            }:
                raise ValueError("TEAM_LATE_RESPONSE_WIRE_EVIDENCE_MISSING")
            if attempt_result.get("status") not in {"FAILED", "INDETERMINATE"}:
                raise ValueError("TEAM_LATE_RESPONSE_ATTEMPT_NOT_SEALED")
            for name in ("run_id", "task_id", "binding_hash", "role_id", "route_index", "route_digest",
                         "provider_id", "requested_model_id"):
                expected = start.get(name) if name in start else None
                actual = value.get(name)
                if name in {"provider_id", "requested_model_id"}:
                    continue
                if actual != expected:
                    raise ValueError("TEAM_LATE_RESPONSE_ATTEMPT_BINDING_MISMATCH")
            binding_row = db.execute(
                "SELECT payload,payload_hash FROM team_binding_records WHERE run_id=?", (value["run_id"],),
            ).fetchone()
            if binding_row is None:
                raise ValueError("TEAM_LATE_RESPONSE_BINDING_MISMATCH")
            binding = validate_team_binding(verified_payload(
                binding_row[0], binding_row[1], error=BINDING_IMMUTABILITY_VIOLATION,
            ))
            bound_role = next((row for row in binding["roles"] if row["role_id"] == value["role_id"]), None)
            routes = [] if bound_role is None else [bound_role["primary"], *bound_role["fallbacks"]]
            if value["route_index"] >= len(routes):
                raise ValueError("TEAM_LATE_RESPONSE_ROUTE_MISMATCH")
            route = routes[value["route_index"]]
            if (value["route_digest"] != digest(route) or value["provider_id"] != route["provider_id"]
                    or value["requested_model_id"] != route["requested_model_id"]):
                raise ValueError("TEAM_LATE_RESPONSE_ROUTE_MISMATCH")
            preflight_routes = request.get("preflight", {}).get("routes", ())
            if value["route_index"] >= len(preflight_routes):
                raise ValueError("TEAM_LATE_RESPONSE_ROUTE_MISMATCH")
            preflight = preflight_routes[value["route_index"]]
            if (value["output_tokens"] > route["capacity"]["output_tokens"]
                    or value["response_bytes"] > route["capacity"]["max_response_bytes"]
                    or (value["input_tokens"] is not None
                        and value["input_tokens"] > preflight["input_tokens"])):
                raise ValueError("TEAM_LATE_RESPONSE_CAPACITY_EXCEEDED")
            terminal_row = db.execute(
                "SELECT payload,payload_hash FROM team_request_result_records WHERE request_id=?", (value["request_id"],),
            ).fetchone()
            terminal = None if terminal_row is None else verified_payload(
                terminal_row[0], terminal_row[1], error=REQUEST_IMMUTABILITY_VIOLATION,
            )
            if terminal is not None and terminal.get("selected_attempt_id") == value["attempt_id"]:
                raise ValueError("TEAM_LATE_RESPONSE_SELECTED_ATTEMPT")
            expected_reason = "ATTEMPT_TERMINAL_SEALED" if terminal is None else "TERMINAL_SELECTION_CLOSED"
            if value["reason"] != expected_reason:
                raise ValueError("TEAM_LATE_RESPONSE_REASON_MISMATCH")

            payload, payload_hash = self._json_payload(value)
            db.execute(
                "INSERT INTO team_late_response_records(late_id,request_id,run_id,task_id,binding_hash,role_id,attempt_id,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (value["late_id"], value["request_id"], value["run_id"], value["task_id"],
                 value["binding_hash"], value["role_id"], value["attempt_id"], payload, payload_hash,
                 value["observed_at"], next_record_sequence(db, "team_late_response_records")),
            )
            db.commit()
        return value

    @profile_store_sqlite_operation
    def list_late_responses(self, run_id: str) -> tuple[dict[str, Any], ...]:
        if not self._table_exists("team_late_response_records"):
            return ()
        with closing(self._connect()) as db:
            rows = db.execute(
                "SELECT payload,payload_hash FROM team_late_response_records WHERE run_id=? ORDER BY created_at,late_id",
                (run_id,),
            ).fetchall()
        return tuple(verified_payload(row[0], row[1], error=REQUEST_IMMUTABILITY_VIOLATION) for row in rows)

    @profile_store_sqlite_commit
    def put_role(self, record: RoleRecord) -> RoleRecord:
        self._ensure()
        payload, payload_hash = self._serialize(record)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT payload_hash, payload FROM team_role_records WHERE record_id=?",
                (record.record_id,),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return record
            db.execute(
                "INSERT INTO team_role_records(record_id,run_id,task_id,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?)",
                (record.record_id, record.run_id, record.task_id, payload, payload_hash, record.created_at,
                 next_record_sequence(db, "team_role_records")),
            )
            db.commit()
        return record

    @profile_store_sqlite_commit
    def put_run(self, record: TeamRunRecord) -> TeamRunRecord:
        self._ensure()
        payload, payload_hash = self._serialize(record)
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT payload_hash, payload FROM team_run_records WHERE run_id=?",
                (record.run_id,),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return record
            db.execute(
                "INSERT INTO team_run_records(run_id,task_id,snapshot_hash,payload,payload_hash,created_at,event_seq)"
                " VALUES(?,?,?,?,?,?,?)",
                (record.run_id, record.task_id, record.snapshot_hash, payload, payload_hash, record.created_at,
                 next_record_sequence(db, "team_run_records")),
            )
            db.commit()
        return record

    @profile_store_sqlite_commit
    def put_observation_bundle(
        self, run_record: TeamRunRecord, role_records: tuple[RoleRecord, ...],
    ) -> tuple[TeamRunRecord, tuple[RoleRecord, ...]]:
        """Atomically persist one explicitly non-executable observation run.

        This uses the existing append-only legacy record tables without an
        @2 Team binding or request journal. The distinct mode/schema markers,
        empty intent list, and exact five model-role inventory prevent this
        record from being mistaken for a qualified Paper Team run.
        """
        from aq_next.research.team_binding import MODEL_ROLE_IDS

        def contains_execution_fields(value: Any) -> bool:
            forbidden = {"action", "direction", "target_weight_bps", "intents"}
            if isinstance(value, Mapping):
                return bool(forbidden.intersection(value)) or any(
                    contains_execution_fields(child) for child in value.values()
                )
            if isinstance(value, (tuple, list)):
                return any(contains_execution_fields(child) for child in value)
            return False

        if (
            type(run_record) is not TeamRunRecord
            or type(role_records) is not tuple
            or len(role_records) != len(MODEL_ROLE_IDS)
            or run_record.role_spec_version != "research-observation-only@1"
            or run_record.mode != "OBSERVATION_ONLY"
            or run_record.status != "OBSERVATION_COMPLETED"
            or run_record.result_id is not None
            or run_record.intent_actions != ()
            or run_record.team_binding_hash is not None
            or run_record.error is not None
            or run_record.role_order != tuple(MODEL_ROLE_IDS)
            or not run_record.run_id.startswith("OBS-RUN-")
            or any(type(record) is not RoleRecord for record in role_records)
            or tuple(record.role_id for record in role_records) != tuple(MODEL_ROLE_IDS)
            or any(
                record.run_id != run_record.run_id
                or record.task_id != run_record.task_id
                or record.role_kind != "MODEL"
                or record.status != "COMPLETED"
                or record.error is not None
                or record.team_binding_hash is not None
                or record.config_version != f"research-observation-only@1|{record.role_id}"
                or type(record.conclusion) is not dict
                or contains_execution_fields(record.conclusion)
                or not record.record_id.startswith("OBS-ROLE-")
                for record in role_records
            )
        ):
            raise ValueError("RESEARCH_OBSERVATION_RECORD_INVALID")

        self._ensure()
        run_payload, run_hash = self._serialize(run_record)
        role_rows = [
            (record, *self._serialize(record)) for record in role_records
        ]
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            tables = {
                row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                )
            }
            if "team_binding_records" in tables and db.execute(
                "SELECT 1 FROM team_binding_records WHERE run_id=? LIMIT 1",
                (run_record.run_id,),
            ).fetchone() is not None:
                raise ValueError("RESEARCH_OBSERVATION_TEAM_BINDING_PRESENT")
            if "team_request_records" in tables and db.execute(
                "SELECT 1 FROM team_request_records WHERE run_id=? LIMIT 1",
                (run_record.run_id,),
            ).fetchone() is not None:
                raise ValueError("RESEARCH_OBSERVATION_TEAM_REQUEST_PRESENT")
            existing_run = db.execute(
                "SELECT payload_hash,payload FROM team_run_records WHERE run_id=?",
                (run_record.run_id,),
            ).fetchone()
            existing_roles = {
                record.record_id: db.execute(
                    "SELECT payload_hash,payload FROM team_role_records WHERE record_id=?",
                    (record.record_id,),
                ).fetchone()
                for record, _payload, _payload_hash in role_rows
            }
            if existing_run is not None or any(value is not None for value in existing_roles.values()):
                if (
                    existing_run != (run_hash, run_payload)
                    or any(
                        existing_roles[record.record_id] != (payload_hash, payload)
                        for record, payload, payload_hash in role_rows
                    )
                ):
                    raise ValueError(IMMUTABILITY_VIOLATION)
                db.commit()
                return run_record, role_records
            db.execute(
                "INSERT INTO team_run_records(run_id,task_id,snapshot_hash,payload,payload_hash,created_at,event_seq) "
                "VALUES(?,?,?,?,?,?,?)",
                (
                    run_record.run_id, run_record.task_id, run_record.snapshot_hash,
                    run_payload, run_hash, run_record.created_at,
                    next_record_sequence(db, "team_run_records"),
                ),
            )
            for record, payload, payload_hash in role_rows:
                db.execute(
                    "INSERT INTO team_role_records(record_id,run_id,task_id,payload,payload_hash,created_at,event_seq) "
                    "VALUES(?,?,?,?,?,?,?)",
                    (
                        record.record_id, record.run_id, record.task_id,
                        payload, payload_hash, record.created_at,
                        next_record_sequence(db, "team_role_records"),
                    ),
                )
            db.commit()
        return run_record, role_records

    @profile_store_sqlite_operation
    def list_roles(self, run_id: str | None = None) -> tuple[dict[str, Any], ...]:
        if not self.path.is_file():
            return ()
        with closing(self._connect(read_only=True)) as db:
            if run_id is None:
                rows = db.execute(
                    "SELECT payload,payload_hash FROM team_role_records ORDER BY created_at, record_id"
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT payload,payload_hash FROM team_role_records WHERE run_id=? ORDER BY created_at, record_id",
                    (run_id,),
                ).fetchall()
        return tuple(verified_payload(row[0], row[1], error=IMMUTABILITY_VIOLATION) for row in rows)

    @profile_store_sqlite_operation
    def get_run(self, run_id: str) -> dict[str, Any] | None:
        """Read one immutable run without scanning an account's permanent history."""
        if not isinstance(run_id, str) or not run_id:
            raise ValueError("TEAM_RUN_ID_INVALID")
        if not self.path.is_file() or not self._table_exists("team_run_records"):
            return None
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload,payload_hash FROM team_run_records WHERE run_id=?", (run_id,),
            ).fetchone()
        return None if row is None else verified_payload(row[0], row[1], error=IMMUTABILITY_VIOLATION)

    @profile_store_sqlite_operation
    def list_runs(self) -> tuple[dict[str, Any], ...]:
        if not self.path.is_file():
            return ()
        with closing(self._connect(read_only=True)) as db:
            rows = db.execute(
                "SELECT payload,payload_hash FROM team_run_records ORDER BY created_at, run_id"
            ).fetchall()
        return tuple(verified_payload(row[0], row[1], error=IMMUTABILITY_VIOLATION) for row in rows)

    @profile_store_sqlite_commit
    def event_facts(self, kind, *, cursor=None, limit=100):
        tables = {
            "ROLE": "team_role_records", "RUN": "team_run_records",
            "BINDING": "team_binding_records", "REQUEST": "team_request_records",
            "ATTEMPT_START": "team_request_attempt_start_records",
            "ATTEMPT_RESULT": "team_request_attempt_result_records",
            "REQUEST_RESULT": "team_request_result_records",
            "LATE_RESPONSE": "team_late_response_records",
        }
        if kind not in tables:
            raise ValueError("SOURCE_FACTS_INVALID")
        if not self.path.is_file():
            if cursor and cursor["seq"]:
                raise ValueError("SOURCE_FACTS_INVALID")
            return dict(rows=[], cursor={"seq": 0, "digest": None}, head_seq=0, has_more=False)
        table = tables[kind]
        if kind in {"BINDING", "REQUEST", "ATTEMPT_START", "ATTEMPT_RESULT", "REQUEST_RESULT", "LATE_RESPONSE"}:
            if not self._table_exists(table):
                if cursor and cursor["seq"]:
                    raise ValueError("SOURCE_FACTS_INVALID")
                return dict(rows=[], cursor={"seq": 0, "digest": None}, head_seq=0, has_more=False)
        else:
            self._ensure()
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            verify_record_sequence(db, table)
            return source_page(db, f"SELECT event_seq AS seq,payload_hash AS digest,payload AS body FROM {table}",
                cursor=cursor, limit=limit, decode=lambda row: dict(seq=row[0], digest=row[1],
                    body=verified_payload(row[2], row[1], error=(
                        BINDING_IMMUTABILITY_VIOLATION if kind == "BINDING" else
                        REQUEST_IMMUTABILITY_VIOLATION if kind in {"REQUEST", "ATTEMPT_START", "ATTEMPT_RESULT", "REQUEST_RESULT", "LATE_RESPONSE"}
                        else IMMUTABILITY_VIOLATION
                    ))))

    @profile_store_sqlite_operation
    def archive_binding_records(self):
        """Archive @2 binding/request journals without changing legacy archive shape."""
        if not self.path.is_file():
            return {"bindings": (), "requests": (), "attempt_starts": (), "attempt_results": (), "results": (), "late_responses": ()}
        from aq_next.persistence.path_guard import assert_sqlite_owned_paths
        assert_sqlite_owned_paths(self.path, allow_missing=False)
        if not self._table_exists("team_binding_records"):
            return {"bindings": (), "requests": (), "attempt_starts": (), "attempt_results": (), "results": (), "late_responses": ()}
        with closing(self._connect(read_only=True)) as db:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            result = {}
            archive_tables = [
                ("bindings", "team_binding_records", "run_id"),
                ("requests", "team_request_records", "request_id"),
                ("attempt_starts", "team_request_attempt_start_records", "attempt_id"),
                ("attempt_results", "team_request_attempt_result_records", "attempt_id"),
                ("results", "team_request_result_records", "request_id"),
            ]
            if self._table_exists("team_late_response_records"):
                archive_tables.append(("late_responses", "team_late_response_records", "late_id"))
            else:
                result["late_responses"] = ()
            for name, table, key in archive_tables:
                verify_record_sequence(db, table)
                rows = db.execute(f"SELECT payload,payload_hash FROM {table} ORDER BY created_at,{key}").fetchall()
                result[name] = tuple(verified_payload(row[0], row[1], error=(
                    BINDING_IMMUTABILITY_VIOLATION if name == "bindings" else REQUEST_IMMUTABILITY_VIOLATION
                )) for row in rows)
            return result

    @profile_store_sqlite_operation
    def archive_records(self):
        """Both record types from one immutable source snapshot, without migration.

        Legacy files may predate the sequence index; payload hashes still must
        verify. Archives prove selected source content, never completeness of a
        financial event stream or current permission to execute.
        """
        if not self.path.is_file():
            return {"runs": (), "roles": ()}
        from aq_next.persistence.path_guard import assert_sqlite_owned_paths
        assert_sqlite_owned_paths(self.path, allow_missing=False)
        with closing(self._connect(read_only=True)) as db:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            indexed = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_record_heads'").fetchone()
            result = {}
            for name, table, key in (("runs", "team_run_records", "run_id"), ("roles", "team_role_records", "record_id")):
                if indexed:
                    verify_record_sequence(db, table)
                rows = db.execute(f"SELECT payload,payload_hash FROM {table} ORDER BY created_at,{key}").fetchall()
                result[name] = tuple(verified_payload(row[0], row[1], error=IMMUTABILITY_VIOLATION) for row in rows)
            return result

    @classmethod
    def inspect_cold_copy(
        cls,
        path: str | Path,
        *,
        expected_account_id: str,
        expected_profile_id: str,
    ) -> "TeamColdCopyInspection":
        """Verify one consolidated Team copy without a Store, Lease, or DDL."""
        return _inspect_team_cold_copy(
            path,
            expected_account_id=expected_account_id,
            expected_profile_id=expected_profile_id,
        )

    @staticmethod
    def owns_cold_inspection(value: object) -> bool:
        """Check that a cold inspection was minted by this module's verifier."""
        return (
            type(value) is TeamColdCopyInspection
            and value._seal is _TEAM_COLD_INSPECTION_SEAL
        )

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not TeamRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            version = facts.get("schema_version") if type(facts) is dict else None
            if result.get("result") != "PASS" or type(version) is not int or version not in {1, 2}:
                return {"result": "UNVERIFIED"}
            return {
                "result": "PASS",
                "schema_id": f"AQN-TEAM-RECORDS/{version}",
                "schema_version": version,
            }

        return _capture_profile_backup_v8_owner_row(
            owner_id="TeamRecordStore",
            schema_id="AQN-TEAM-RECORDS",
            schema_version=2,
            owned_path="research-team-records.sqlite3",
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
        if cls is not TeamRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            version = facts.get("schema_version") if type(facts) is dict else None
            if result.get("result") != "PASS" or type(version) is not int or version not in {1, 2}:
                return {"result": "UNVERIFIED"}
            return {
                "result": "PASS",
                "schema_id": f"AQN-TEAM-RECORDS/{version}",
                "schema_version": version,
            }

        return _recompute_profile_backup_v8_owner_row(
            owner_id="TeamRecordStore",
            schema_id="AQN-TEAM-RECORDS",
            schema_version=2,
            owned_path="research-team-records.sqlite3",
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not TeamRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        owner_row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="TeamRecordStore",
            owner_path="research-team-records.sqlite3",
            path=self.path,
            owner_row=owner_row,
            immutable=False,
            error_cls=ValueError,
        )
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, Any]:
        if cls is not TeamRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="TeamRecordStore",
            owner_path="research-team-records.sqlite3",
            path=cold_owned_path,
            owner_row=owner_row,
            immutable=True,
            error_cls=ValueError,
        )

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    ):
        if cls is not TeamRecordStore:
            raise ValueError("TEAM_RECORD_ORIGINAL_OWNER_REQUIRED")
        return _team_issue_owner_successor(
            owner_cls=cls,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not TeamRecordStore:
            raise ValueError("TEAM_RECORD_ORIGINAL_OWNER_REQUIRED")
        _team_assert_owner_successor_current(
            owner_cls=cls,
            value=value,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )


_PROFILE_BACKUP_V8_TEAM_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_TEAM_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_TEAM_SUCCESSOR_ISSUED = local()


def _team_owner_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune Team proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_TEAM_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_TEAM_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _team_successor_target_store_factory(profile_lease: ProfileLease, target_path: Path):
    return TeamRecordStore(Path(profile_lease.profile_root), profile_lease=profile_lease)


def _team_issue_owner_successor(
    *, owner_cls, authority_verified_cut_evidence, authority_verified_owner_row,
    restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
):
    from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
    from aq_next.persistence.profile_backup_owner_successor import (
        issued_row_snapshot,
        prepare_owner_successor,
    )

    material = prepare_owner_successor(
        owner_cls=owner_cls,
        owner_id="TeamRecordStore",
        owner_path="research-team-records.sqlite3",
        error_cls=ValueError,
        authority_verified_cut_evidence=authority_verified_cut_evidence,
        authority_verified_owner_row=authority_verified_owner_row,
        restore_target_grant=restore_target_grant,
        bundle_dir=bundle_dir,
        target_profile_lease=target_profile_lease,
        target_snapshot_cut=target_snapshot_cut,
        target_store_factory=_team_successor_target_store_factory,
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
        owner_seal=_PROFILE_BACKUP_V8_TEAM_SUCCESSOR_SEAL,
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
    with _PROFILE_BACKUP_V8_TEAM_SUCCESSOR_LOCK:
        _team_owner_successor_registry()[id(row)] = (row, facts)
    return row


def _team_assert_owner_successor_current(
    *, owner_cls, value, authority_verified_cut_evidence, restore_target_grant,
    target_profile_lease, target_snapshot_cut,
):
    from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
    from aq_next.persistence.profile_backup_owner_successor import (
        assert_owner_successor_material_current,
        issued_row_snapshot,
        prepare_owner_successor,
    )
    from aq_next.persistence.profile_cut_authority import _assert_profile_cut_revalidation_issued

    try:
        if (
            type(value) is not ProfileBackupOwnerSuccessorRow
            or value.owner_id != "TeamRecordStore"
            or value.owner_seal is not _PROFILE_BACKUP_V8_TEAM_SUCCESSOR_SEAL
            or value._target_profile_lease is not target_profile_lease
            or value._target_snapshot_cut is not target_snapshot_cut
        ):
            raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE")
        with _PROFILE_BACKUP_V8_TEAM_SUCCESSOR_LOCK:
            issued = _team_owner_successor_registry().get(id(value))
        if issued is None or issued[0] is not value:
            raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE")
        facts = issued[1]
        if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
            raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE")
        revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
        evidence = revalidation.source_evidence
        source_rows = [row for row in evidence.owners if row.owner_id == "TeamRecordStore"]
        if (
            facts["authority_verified_cut_evidence"] is not revalidation
            or facts["restore_target_grant"] is not restore_target_grant
            or facts["target_profile_lease"] is not target_profile_lease
            or facts["target_snapshot_cut"] is not target_snapshot_cut
            or len(source_rows) != 1
        ):
            raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE")
        fresh = prepare_owner_successor(
            owner_cls=owner_cls,
            owner_id="TeamRecordStore",
            owner_path="research-team-records.sqlite3",
            error_cls=ValueError,
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=source_rows[0],
            restore_target_grant=restore_target_grant,
            bundle_dir=facts["bundle_dir"],
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_team_successor_target_store_factory,
        )
        assert_owner_successor_material_current(
            value=value,
            owner_id="TeamRecordStore",
            error_cls=ValueError,
            material=facts["material"],
            fresh_material=fresh,
            restore_target_grant=restore_target_grant,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
            raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE")
    except Exception as exc:
        if isinstance(exc, ValueError) and str(exc).startswith("TEAM_RECORD_OWNER_SUCCESSOR"):
            raise
        raise ValueError("TEAM_RECORD_OWNER_SUCCESSOR_STALE") from exc


@dataclass(frozen=True, slots=True)
class TeamColdCopyInspection:
    """Immutable, digest-bound facts emitted by the original Team cold decoder."""

    result: str
    detail_code: str | None
    account_id_digest: str
    profile_id_digest: str
    team_run_bindings: tuple[tuple[str, str], ...]
    table_counts: tuple[tuple[str, int], ...]
    copy_sha256: str
    copy_size_bytes: int
    _seal: object = field(repr=False, compare=False)

    @property
    def facts(self) -> dict[str, Any]:
        return {
            "account_id_digest": self.account_id_digest,
            "profile_id_digest": self.profile_id_digest,
            "team_run_bindings": self.team_run_bindings,
            "table_counts": dict(self.table_counts),
            "copy_sha256": self.copy_sha256,
            "copy_size_bytes": self.copy_size_bytes,
        }


__all__ = [
    "TeamRecordStore", "TeamColdCopyInspection", "IMMUTABILITY_VIOLATION", "BINDING_IMMUTABILITY_VIOLATION",
    "REQUEST_IMMUTABILITY_VIOLATION",
]


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Verify a recognized Team schema and its complete row graph without migration."""
    from aq_next.persistence.event_facts import ensure_record_sequence, verified_payload, verify_record_sequence

    actual = tuple(tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ))
    actual_tables = {row[1] for row in actual if row[0] == "table"}
    if not actual_tables:
        return {"validator_id": "TeamRecordStore.archive_records+archive_binding_records/2",
                "result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
                "facts": {"table_counts": {}, "schema_result": "UNVERIFIED"}}
    base = {"team_role_records", "team_run_records"}
    versioned = {
        "team_binding_records", "team_request_records", "team_request_attempt_start_records",
        "team_request_attempt_result_records", "team_request_result_records", "team_late_response_records",
    }
    if not base <= actual_tables or (actual_tables & versioned and not versioned <= actual_tables):
        raise ValueError("PROFILE_BACKUP_TEAM_SCHEMA_INVALID")
    schema_version = 2 if versioned <= actual_tables else 1
    schema_matched = False
    for sequenced in ((True, False) if schema_version == 1 else (True,)):
        with closing(sqlite3.connect(":memory:")) as expected_db:
            _create_expected_team_schema(expected_db, versioned=schema_version == 2)
            if sequenced:
                for table in sorted(base | (versioned if schema_version == 2 else set())):
                    ensure_record_sequence(expected_db, table)
            expected = tuple(tuple(row) for row in expected_db.execute(
                "SELECT type,name,tbl_name,sql FROM sqlite_master "
                "WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
            ))
        if actual == expected:
            schema_matched = True
            break
    if not schema_matched:
        raise ValueError("PROFILE_BACKUP_TEAM_SCHEMA_INVALID")

    counts: dict[str, int] = {}
    runs: dict[str, dict[str, Any]] = {}
    for run_id, task_id, snapshot_hash, raw, stored_hash, created_at in db.execute(
        "SELECT run_id,task_id,snapshot_hash,payload,payload_hash,created_at "
        "FROM team_run_records ORDER BY created_at,run_id"
    ):
        value = verified_payload(raw, stored_hash, error=IMMUTABILITY_VIOLATION)
        if (value.get("run_id") != run_id or value.get("task_id") != task_id
                or value.get("snapshot_hash") != snapshot_hash or value.get("created_at") != created_at):
            raise ValueError("PROFILE_BACKUP_TEAM_ROW_BINDING_INVALID")
        runs[run_id] = value
    counts["team_run_records"] = len(runs)
    roles: dict[str, dict[str, Any]] = {}
    for record_id, run_id, task_id, raw, stored_hash, created_at in db.execute(
        "SELECT record_id,run_id,task_id,payload,payload_hash,created_at "
        "FROM team_role_records ORDER BY created_at,record_id"
    ):
        value = verified_payload(raw, stored_hash, error=IMMUTABILITY_VIOLATION)
        if (value.get("record_id") != record_id or value.get("run_id") != run_id
                or value.get("task_id") != task_id or value.get("created_at") != created_at):
            raise ValueError("PROFILE_BACKUP_TEAM_ROW_BINDING_INVALID")
        run = runs.get(run_id)
        if run is None or run.get("task_id") != task_id:
            raise ValueError("PROFILE_BACKUP_TEAM_RUN_REFERENCE_INVALID")
        roles[record_id] = value
    counts["team_role_records"] = len(roles)

    bindings: dict[str, dict[str, Any]] = {}
    if schema_version == 2:
        for run_id, task_id, binding_hash, raw, stored_hash, created_at in db.execute(
            "SELECT run_id,task_id,binding_hash,payload,payload_hash,created_at "
            "FROM team_binding_records ORDER BY created_at,run_id"
        ):
            value = validate_team_binding(verified_payload(raw, stored_hash, error=BINDING_IMMUTABILITY_VIOLATION))
            if (value.get("run_id") != run_id or value.get("task_id") != task_id
                    or value.get("binding_hash") != binding_hash or value.get("created_at") != created_at):
                raise ValueError("PROFILE_BACKUP_TEAM_BINDING_ROW_INVALID")
            bindings[run_id] = value
        counts["team_binding_records"] = len(bindings)
        for run_id, run in runs.items():
            if run.get("role_spec_version") == "research-team-roles@2":
                binding = bindings.get(run_id)
                if binding is None or run.get("team_binding_hash") != binding.get("binding_hash"):
                    raise ValueError("PROFILE_BACKUP_TEAM_RUN_BINDING_INVALID")
        for record_id, role in roles.items():
            if role.get("config_version", "").startswith("research-team-roles@2"):
                binding = bindings.get(role.get("run_id"))
                if binding is None or role.get("team_binding_hash") != binding.get("binding_hash"):
                    raise ValueError("PROFILE_BACKUP_TEAM_ROLE_BINDING_INVALID")

        requests: dict[str, dict[str, Any]] = {}
        for request_id, run_id, task_id, binding_hash, role_id, raw, stored_hash, created_at in db.execute(
            "SELECT request_id,run_id,task_id,binding_hash,role_id,payload,payload_hash,created_at "
            "FROM team_request_records ORDER BY created_at,request_id"
        ):
            value = verified_payload(raw, stored_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            binding = bindings.get(run_id)
            if (set(value) != _REQUEST_FIELDS or value.get("record_schema") != _ROLE_REQUEST_SCHEMA
                    or value.get("request_id") != request_id or value.get("run_id") != run_id
                    or value.get("task_id") != task_id or value.get("binding_hash") != binding_hash
                    or value.get("role_id") != role_id or value.get("created_at") != created_at
                    or binding is None or binding.get("binding_hash") != binding_hash
                    or binding.get("task_id") != task_id):
                raise ValueError("PROFILE_BACKUP_TEAM_REQUEST_REFERENCE_INVALID")
            requests[request_id] = value
        counts["team_request_records"] = len(requests)

        starts: dict[str, dict[str, Any]] = {}
        for row in db.execute(
            "SELECT attempt_id,request_id,run_id,task_id,binding_hash,role_id,route_index,route_digest,payload,payload_hash,created_at "
            "FROM team_request_attempt_start_records ORDER BY created_at,attempt_id"
        ):
            attempt_id, request_id, run_id, task_id, binding_hash, role_id, route_index, route_digest, raw, stored_hash, created_at = row
            value = verified_payload(raw, stored_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            request = requests.get(request_id)
            record_schema = value.get("record_schema")
            expected_start_fields = (
                _ATTEMPT_START_FIELDS_BY_SCHEMA.get(record_schema)
                if isinstance(record_schema, str) else None
            )
            if (expected_start_fields is None or frozenset(value) != expected_start_fields
                    or value.get("attempt_id") != attempt_id or value.get("request_id") != request_id
                    or value.get("run_id") != run_id or value.get("task_id") != task_id
                    or value.get("binding_hash") != binding_hash or value.get("role_id") != role_id
                    or value.get("route_index") != route_index or value.get("route_digest") != route_digest
                    or value.get("created_at") != created_at or request is None
                    or any(value.get(key) != request.get(key) for key in ("run_id", "task_id", "binding_hash", "role_id"))):
                raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
            if record_schema == _ROLE_ATTEMPT_START_SCHEMA_V3:
                binding = bindings.get(run_id)
                if (binding is None or request.get("status") != "PREFLIGHTED"
                        or request.get("preflight_error") is not None or type(route_index) is not int
                        or not _SHA256_LOWER.fullmatch(value.get("budget_request_identity_hash", ""))
                        or request.get("input_digest") != digest({
                            "messages": request.get("messages"),
                            "response_format": request.get("response_format"),
                        })):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                bound_role = next(
                    (item for item in binding["roles"] if item["role_id"] == role_id), None,
                )
                if bound_role is None:
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                bound_routes = [bound_role["primary"], *bound_role["fallbacks"]]
                if route_index < 0 or route_index >= len(bound_routes):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                route = bound_routes[route_index]
                if (value.get("route_digest") != digest(route)
                        or value.get("provider_id") != route["provider_id"]
                        or value.get("requested_model_id") != route["requested_model_id"]):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                try:
                    validated_preflight = validate_role_capacity_preflight(
                        request.get("preflight"), binding=binding, role_id=role_id,
                        request_id=request_id, messages=request.get("messages"),
                        response_format=request.get("response_format"),
                    )
                except (TypeError, ValueError) as exc:
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID") from exc
                if validated_preflight != request.get("preflight"):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                preflight_routes = validated_preflight["routes"]
                if route_index >= len(preflight_routes):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID")
                TeamRecordStore._validate_wire_body_v3(
                    value, request, route, preflight_routes[route_index],
                )
            starts[attempt_id] = value
        counts["team_request_attempt_start_records"] = len(starts)

        attempt_results: dict[str, dict[str, Any]] = {}
        for row in db.execute(
            "SELECT attempt_id,request_id,run_id,task_id,binding_hash,role_id,route_index,payload,payload_hash,created_at "
            "FROM team_request_attempt_result_records ORDER BY created_at,attempt_id"
        ):
            attempt_id, request_id, run_id, task_id, binding_hash, role_id, route_index, raw, stored_hash, created_at = row
            value = verified_payload(raw, stored_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            start = starts.get(attempt_id)
            if (set(value) != _ATTEMPT_RESULT_FIELDS or value.get("record_schema") != _ROLE_ATTEMPT_RESULT_SCHEMA
                    or value.get("attempt_id") != attempt_id or value.get("request_id") != request_id
                    or value.get("run_id") != run_id or value.get("task_id") != task_id
                    or value.get("binding_hash") != binding_hash or value.get("role_id") != role_id
                    or value.get("route_index") != route_index or value.get("completed_at") != created_at
                    or start is None or any(value.get(key) != start.get(key) for key in
                        ("request_id", "run_id", "task_id", "binding_hash", "role_id", "route_index", "route_digest"))):
                raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_RESULT_REFERENCE_INVALID")
            if value.get("status") == "SUCCEEDED":
                if (type(value.get("response_content")) is not str
                        or value.get("response_digest") != digest(value["response_content"])
                        or value.get("error_code") is not None):
                    raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_RESULT_INVALID")
            elif value.get("status") not in {"FAILED", "INDETERMINATE"}:
                raise ValueError("PROFILE_BACKUP_TEAM_ATTEMPT_RESULT_INVALID")
            attempt_results[attempt_id] = value
        counts["team_request_attempt_result_records"] = len(attempt_results)

        terminal: dict[str, dict[str, Any]] = {}
        for request_id, run_id, task_id, binding_hash, role_id, raw, stored_hash, created_at in db.execute(
            "SELECT request_id,run_id,task_id,binding_hash,role_id,payload,payload_hash,created_at "
            "FROM team_request_result_records ORDER BY created_at,request_id"
        ):
            value = verified_payload(raw, stored_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            request = requests.get(request_id)
            if (set(value) != _RESULT_FIELDS or value.get("record_schema") != _ROLE_RESULT_SCHEMA
                    or value.get("request_id") != request_id or value.get("run_id") != run_id
                    or value.get("task_id") != task_id or value.get("binding_hash") != binding_hash
                    or value.get("role_id") != role_id or value.get("completed_at") != created_at
                    or request is None or any(value.get(key) != request.get(key) for key in
                        ("run_id", "task_id", "binding_hash", "role_id"))):
                raise ValueError("PROFILE_BACKUP_TEAM_TERMINAL_REFERENCE_INVALID")
            if value.get("status") == "SUCCEEDED":
                attempt = attempt_results.get(value.get("selected_attempt_id"))
                if (attempt is None or attempt.get("request_id") != request_id
                        or attempt.get("status") != "SUCCEEDED"
                        or attempt.get("response_content") != value.get("response_content")
                        or attempt.get("response_digest") != value.get("response_digest")
                        or value.get("response_digest") != digest(value.get("response_content"))):
                    raise ValueError("PROFILE_BACKUP_TEAM_TERMINAL_ATTEMPT_INVALID")
            elif (value.get("status") not in {"FAILED", "INDETERMINATE"}
                    or value.get("selected_attempt_id") is not None
                    or value.get("response_content") is not None
                    or value.get("response_digest") is not None):
                raise ValueError("PROFILE_BACKUP_TEAM_TERMINAL_INVALID")
            terminal[request_id] = value
        counts["team_request_result_records"] = len(terminal)

        late_count = 0
        for late_id, request_id, run_id, task_id, binding_hash, role_id, attempt_id, raw, stored_hash, created_at in db.execute(
            "SELECT late_id,request_id,run_id,task_id,binding_hash,role_id,attempt_id,payload,payload_hash,created_at "
            "FROM team_late_response_records ORDER BY created_at,late_id"
        ):
            value = verified_payload(raw, stored_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            request, start, attempt = requests.get(request_id), starts.get(attempt_id), attempt_results.get(attempt_id)
            if (set(value) != _LATE_RESPONSE_FIELDS or value.get("record_schema") != _LATE_RESPONSE_SCHEMA
                    or value.get("late_id") != late_id or value.get("request_id") != request_id
                    or value.get("run_id") != run_id or value.get("task_id") != task_id
                    or value.get("binding_hash") != binding_hash or value.get("role_id") != role_id
                    or value.get("attempt_id") != attempt_id or value.get("observed_at") != created_at
                    or request is None or start is None or attempt is None
                    or attempt.get("status") not in {"FAILED", "INDETERMINATE"}
                    or any(value.get(key) != request.get(key) for key in ("run_id", "task_id", "binding_hash", "role_id"))
                    or any(value.get(key) != start.get(key) for key in ("route_index", "route_digest"))
                    or value.get("response_digest") != digest(value.get("response_content"))):
                raise ValueError("PROFILE_BACKUP_TEAM_LATE_RESPONSE_REFERENCE_INVALID")
            late_count += 1
        counts["team_late_response_records"] = late_count

    table_columns = {row[1] for row in db.execute("PRAGMA table_info(team_role_records)")}
    if "event_seq" in table_columns:
        for table in sorted(base | (versioned if schema_version == 2 else set())):
            verify_record_sequence(db, table)
    return {"validator_id": "TeamRecordStore.archive_records+archive_binding_records/2", "result": "PASS",
            "facts": {"table_counts": counts, "schema_result": "PASS", "schema_version": schema_version,
                      "row_chain_result": "PASS"}}


def _create_expected_team_schema(db: sqlite3.Connection, *, versioned: bool) -> None:
    db.execute("CREATE TABLE IF NOT EXISTS team_role_records (record_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS team_run_records (run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, snapshot_hash TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    if not versioned:
        db.commit()
        return
    db.execute("CREATE TABLE IF NOT EXISTS team_binding_records (run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL UNIQUE, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS team_request_records (request_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS team_request_attempt_start_records (attempt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, route_index INTEGER NOT NULL, route_digest TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL, UNIQUE(request_id,route_index))")
    db.execute("CREATE TABLE IF NOT EXISTS team_request_attempt_result_records (attempt_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, route_index INTEGER NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS team_request_result_records (request_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS team_late_response_records(late_id TEXT PRIMARY KEY, request_id TEXT NOT NULL, run_id TEXT NOT NULL, task_id TEXT NOT NULL, binding_hash TEXT NOT NULL, role_id TEXT NOT NULL, attempt_id TEXT NOT NULL, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)")
    db.commit()


def verify_archive_references(
    db: sqlite3.Connection, references: list[dict[str, Any]], *,
    expected_account_id: str, expected_profile_id: str,
) -> dict[str, Any]:
    """Resolve exact Team archive rows using the original read-only Team owner."""
    validation = verify_profile_backup_connection(db)
    if validation.get("result") == "UNVERIFIED":
        if references:
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_REFERENCE_MISSING"}
        return {"result": "UNVERIFIED", "detail_code": "TEAM_ARCHIVE_OWNER_SCHEMA_UNVERIFIED"}
    if validation.get("result") != "PASS" or validation.get("facts", {}).get("schema_version") != 2:
        return {"result": "UNVERIFIED", "detail_code": "TEAM_ARCHIVE_PROFILE_SCOPE_UNAVAILABLE"}
    bindings = {}
    for run_id, raw, stored_hash in db.execute(
        "SELECT run_id,payload,payload_hash FROM team_binding_records"
    ):
        bindings[run_id] = validate_team_binding(verified_payload(
            raw, stored_hash, error=BINDING_IMMUTABILITY_VIOLATION
        ))
    for reference in references:
        owner, record_id = reference.get("owner"), reference.get("id")
        if owner == "TEAM_RUN":
            row = db.execute(
                "SELECT payload,payload_hash FROM team_run_records WHERE run_id=?", (record_id,)
            ).fetchone()
            table_key = "run_id"
        elif owner == "TEAM_ROLE":
            row = db.execute(
                "SELECT payload,payload_hash FROM team_role_records WHERE record_id=?", (record_id,)
            ).fetchone()
            table_key = "record_id"
        else:
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_OWNER_INVALID"}
        if row is None:
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_REFERENCE_MISSING"}
        value = verified_payload(row[0], row[1], error=IMMUTABILITY_VIOLATION)
        if value.get(table_key) != record_id or digest(value) != reference.get("digest"):
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_REFERENCE_DIGEST_MISMATCH"}
        run_id = value.get("run_id") if owner == "TEAM_ROLE" else record_id
        binding = bindings.get(run_id)
        if binding is None:
            return {"result": "UNVERIFIED", "detail_code": "TEAM_ARCHIVE_LEGACY_SCOPE_UNAVAILABLE"}
        if (binding.get("account_id") != expected_account_id
                or binding.get("profile_id") != expected_profile_id):
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_SCOPE_MISMATCH"}
        run_row = db.execute(
            "SELECT payload,payload_hash FROM team_run_records WHERE run_id=?", (run_id,)
        ).fetchone()
        if run_row is None:
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_RUN_REFERENCE_MISSING"}
        run = verified_payload(run_row[0], run_row[1], error=IMMUTABILITY_VIOLATION)
        if (run.get("team_binding_hash") != binding.get("binding_hash")
                or run.get("task_id") != binding.get("task_id")):
            return {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_RUN_SCOPE_MISMATCH"}
    return {"result": "PASS", "detail_code": None}


def _team_cold_copy_identity(path: Path) -> tuple[int, int, int, int, int, str]:
    """Return stable identity for a consolidated, immutable SQLite copy only."""
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    before = path.stat()
    content_hash = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            content_hash.update(block)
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
    return (*after_identity, content_hash.hexdigest())


def _inspect_team_cold_connection(
    db: sqlite3.Connection, *, expected_account_id: str, expected_profile_id: str,
) -> dict[str, Any]:
    """Verify Team rows and their exact profile/account bindings without writes."""
    tables = {
        row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
        )
    }
    base = {"team_role_records", "team_run_records"}
    if not base & tables:
        return {
            "validator_id": "TeamRecordStore.inspect_cold_copy/1",
            "result": "UNVERIFIED",
            "detail_code": "TEAM_COLD_STORE_LAZY_UNPROVEN",
            "facts": {"table_counts": {}, "team_run_bindings": ()},
        }
    if not base <= tables:
        raise ValueError("TEAM_COLD_SCHEMA_INVALID")

    # Reuse the original immutable payload, row-identity, and event-sequence
    # verifier.  It does not construct a store, repair schema, or write rows.
    verify_profile_backup_connection(db)

    if "team_binding_records" not in tables or "event_record_heads" not in tables:
        return {
            "validator_id": "TeamRecordStore.inspect_cold_copy/1",
            "result": "UNVERIFIED",
            "detail_code": "TEAM_COLD_BINDING_JOURNAL_UNAVAILABLE",
            "facts": {
                "table_counts": {},
                "team_run_bindings": (),
                "account_id_digest": hashlib.sha256(expected_account_id.encode("utf-8")).hexdigest(),
                "profile_id_digest": hashlib.sha256(expected_profile_id.encode("utf-8")).hexdigest(),
            },
        }

    binding_columns = {
        row[1] for row in db.execute("PRAGMA table_info(team_binding_records)")
    }
    if not {"run_id", "task_id", "binding_hash", "payload", "payload_hash", "created_at", "event_seq"} <= binding_columns:
        raise ValueError("TEAM_COLD_SCHEMA_INVALID")

    bindings: dict[str, str] = {}
    binding_tasks: dict[str, str] = {}
    rows = db.execute(
        "SELECT run_id,task_id,binding_hash,payload,payload_hash,created_at "
        "FROM team_binding_records ORDER BY created_at,run_id"
    ).fetchall()
    for run_id, task_id, binding_hash, raw, payload_hash, created_at in rows:
        value = validate_team_binding(
            verified_payload(raw, payload_hash, error=BINDING_IMMUTABILITY_VIOLATION)
        )
        if (
            value["run_id"] != run_id or value["task_id"] != task_id
            or value["binding_hash"] != binding_hash or value["created_at"] != created_at
        ):
            raise ValueError("TEAM_COLD_BINDING_ROW_MISMATCH")
        if value["account_id"] != expected_account_id:
            raise ValueError("TEAM_COLD_ACCOUNT_BINDING_MISMATCH")
        if value["profile_id"] != expected_profile_id:
            raise ValueError("TEAM_COLD_PROFILE_BINDING_MISMATCH")
        if run_id in bindings or binding_hash in bindings.values():
            raise ValueError("TEAM_COLD_BINDING_DUPLICATE")
        bindings[run_id] = binding_hash
        binding_tasks[run_id] = task_id

    counts: dict[str, int] = {"team_binding_records": len(rows)}
    for table in sorted(tables & {
        "team_role_records", "team_run_records", "team_request_records",
        "team_request_attempt_start_records", "team_request_attempt_result_records",
        "team_request_result_records", "team_late_response_records",
    }):
        counts[table] = db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

    if "team_request_records" in tables:
        for request_id, run_id, task_id, binding_hash, raw, payload_hash in db.execute(
            "SELECT request_id,run_id,task_id,binding_hash,payload,payload_hash FROM team_request_records"
        ):
            request = verified_payload(raw, payload_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            if (
                request.get("request_id") != request_id or request.get("run_id") != run_id
                or request.get("task_id") != task_id or request.get("binding_hash") != binding_hash
                or bindings.get(run_id) != binding_hash or binding_tasks.get(run_id) != task_id
            ):
                raise ValueError("TEAM_COLD_REQUEST_BINDING_MISMATCH")

    if "team_request_attempt_start_records" in tables:
        for attempt_id, request_id, run_id, task_id, binding_hash, role_id, route_index, route_digest, raw, payload_hash in db.execute(
            "SELECT attempt_id,request_id,run_id,task_id,binding_hash,role_id,route_index,route_digest,payload,payload_hash "
            "FROM team_request_attempt_start_records"
        ):
            value = verified_payload(raw, payload_hash, error=REQUEST_IMMUTABILITY_VIOLATION)
            if (
                value.get("attempt_id") != attempt_id or value.get("request_id") != request_id
                or value.get("run_id") != run_id or value.get("task_id") != task_id
                or value.get("binding_hash") != binding_hash or value.get("role_id") != role_id
                or value.get("route_index") != route_index or value.get("route_digest") != route_digest
                or bindings.get(run_id) != binding_hash
            ):
                raise ValueError("TEAM_COLD_ATTEMPT_BINDING_MISMATCH")

    return {
        "validator_id": "TeamRecordStore.inspect_cold_copy/1",
        "result": "PASS",
        "facts": {
            "account_id_digest": hashlib.sha256(expected_account_id.encode("utf-8")).hexdigest(),
            "profile_id_digest": hashlib.sha256(expected_profile_id.encode("utf-8")).hexdigest(),
            "table_counts": dict(sorted(counts.items())),
            "team_run_bindings": tuple(sorted(bindings.items())),
        },
    }


def _inspect_team_cold_copy(
    path: str | Path, *, expected_account_id: str, expected_profile_id: str,
) -> TeamColdCopyInspection:
    """Cold decoder shared by the original TeamRecordStore owner only."""
    if type(expected_account_id) is not str or not expected_account_id.strip():
        raise ValueError("TEAM_COLD_ACCOUNT_BINDING_INVALID")
    if type(expected_profile_id) is not str or not expected_profile_id.strip():
        raise ValueError("TEAM_COLD_PROFILE_BINDING_INVALID")
    candidate = Path(path)
    if candidate.is_symlink() or not candidate.is_file():
        raise ValueError("TEAM_COLD_COPY_INVALID")
    try:
        resolved = candidate.resolve(strict=True)
        before = _team_cold_copy_identity(resolved)
        db = sqlite3.connect(
            resolved.as_uri() + "?mode=ro&immutable=1", uri=True,
            timeout=5, isolation_level=None,
        )
    except RuntimeError as exc:
        code = (
            "TEAM_COLD_COPY_SIDECAR_PRESENT"
            if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
            else "TEAM_COLD_COPY_CHANGED"
            if str(exc) == "SQLITE_COLD_COPY_CHANGED"
            else "TEAM_COLD_COPY_UNREADABLE"
        )
        raise ValueError(code) from exc
    except (OSError, sqlite3.Error, ValueError) as exc:
        if isinstance(exc, ValueError) and str(exc).startswith("TEAM_COLD_"):
            raise
        raise ValueError("TEAM_COLD_COPY_UNREADABLE") from exc
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise ValueError("TEAM_COLD_SQLITE_INTEGRITY_FAILURE")
        result = _inspect_team_cold_connection(
            db, expected_account_id=expected_account_id, expected_profile_id=expected_profile_id,
        )
    except ValueError:
        raise
    except (sqlite3.Error, OSError, TypeError, KeyError) as exc:
        raise ValueError("TEAM_COLD_COPY_INVALID") from exc
    finally:
        db.close()
    try:
        after = _team_cold_copy_identity(resolved)
    except RuntimeError as exc:
        code = (
            "TEAM_COLD_COPY_SIDECAR_PRESENT"
            if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
            else "TEAM_COLD_COPY_CHANGED"
        )
        raise ValueError(code) from exc
    except (OSError, ValueError) as exc:
        raise ValueError("TEAM_COLD_COPY_CHANGED") from exc
    if before != after:
        raise ValueError("TEAM_COLD_COPY_CHANGED")
    facts = result.get("facts", {})
    return TeamColdCopyInspection(
        result=result["result"],
        detail_code=result.get("detail_code"),
        account_id_digest=facts.get(
            "account_id_digest", hashlib.sha256(expected_account_id.encode("utf-8")).hexdigest(),
        ),
        profile_id_digest=facts.get(
            "profile_id_digest", hashlib.sha256(expected_profile_id.encode("utf-8")).hexdigest(),
        ),
        team_run_bindings=tuple(facts.get("team_run_bindings", ())),
        table_counts=tuple(sorted(facts.get("table_counts", {}).items())),
        copy_sha256=after[-1],
        copy_size_bytes=after[2],
        _seal=_TEAM_COLD_INSPECTION_SEAL,
    )
