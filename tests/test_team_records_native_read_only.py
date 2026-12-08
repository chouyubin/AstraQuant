"""Completed Team reads use native SQLite read-only handles.

These tests build independent local journal records. No App, runtime process,
provider, model, network, credentials, or previous profile is involved.
"""
from contextlib import closing, contextmanager
from hashlib import sha256
import json
from os import fspath
from pathlib import Path
import sqlite3
import sys
from threading import get_ident

import pytest

from aq_next.contracts import digest
from aq_next.paper_profile import profile_binding
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.research.decision_pipeline import ResearchTask, research_task_payload
from aq_next.research.team import MODEL, PROGRAM_SERVICE, RoleRecord, TeamRunRecord
from aq_next.research.team_binding import (
    BINDING_SCHEMA_ID, CAPACITY_PREFLIGHT_SCHEMA_ID, MODEL_ROLE_IDS,
    ROLE_DEPENDENCIES, ROLE_SPEC_VERSION, build_team_binding, expected_role_wire_body,
)
from aq_next.research.team_records import TeamRecordStore, _create_expected_team_schema
from aq_next.research.team_runtime import (
    PaperTeamRuntimeError, expected_team_run_id, require_profile_team_store,
    trusted_runtime_identity, verify_completed_team_run,
)


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


@contextmanager
def _exact_sql_targets(path: Path, *, read_only=True):
    """Observe original sqlite3.connect calls, without replacing any method."""
    thread, calls, active = get_ident(), [], True

    def observe(event, args):
        if event != "sqlite3.connect" or not active or get_ident() != thread:
            return
        target = fspath(args[0])
        calls.append(target)
        if read_only:
            assert target == path.as_uri() + "?mode=ro", "original Team read attempted non-readonly SQLite"
        else:
            assert target == str(path)

    sys.addaudithook(observe)
    try:
        yield calls
    finally:
        active = False


def _database_pin(path):
    stat = path.stat()
    raw = path.read_bytes()
    return (stat.st_dev, stat.st_ino, len(raw), sha256(raw).hexdigest(), raw[:100])


def _logical_rows(path, *, read_only):
    target = path.as_uri() + "?mode=ro" if read_only else path
    with closing(sqlite3.connect(target, uri=read_only)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        layout = db.execute("SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name").fetchall()
        assert db.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        rows = {}
        for kind, name, _name, _sql in layout:
            if kind == "table":
                assert name.isidentifier()
                rows[name] = sorted(db.execute(f'SELECT * FROM "{name}"'), key=_canonical)
        db.rollback()
    return layout, rows


def _assert_only_readonly_wal_metadata(path):
    wal, shm = (path.with_name(path.name + suffix) for suffix in ("-wal", "-shm"))
    names = {p.name for p in path.parent.iterdir() if p.name.startswith(path.name + "-")}
    if names:
        # SQLite can leave shared-memory bookkeeping and an empty WAL after
        # the last read-only connection closes. Neither is a committed row.
        assert names == {wal.name, shm.name}
        assert all(p.is_file() and not p.is_symlink() and p.stat().st_nlink == 1 for p in (wal, shm))
        assert wal.read_bytes() == b"" and shm.stat().st_size > 0


def _role(task, run_id, role_id, binding_hash, *, sequence=(), input_digest=None):
    service = role_id == "evidence_service"
    return RoleRecord(
        record_id=f"TR-{run_id}-{role_id}", run_id=run_id, task_id=task.task_id, role_id=role_id,
        role_kind=PROGRAM_SERVICE if service else MODEL, snapshot_hash="b" * 64,
        depends_on=() if service else ROLE_DEPENDENCIES[role_id], input_digest=input_digest or "d" * 64,
        model_version=None, config_version=ROLE_SPEC_VERSION,
        created_at="2026-09-15T10:00:03+08:00", completed_at="2026-09-15T10:00:20+08:00",
        status="COMPLETED", conclusion={"fixture": "record-only"},
        evidence_refs=task.evidence_refs, counter_evidence=(), invalidation_conditions=(),
        limitations=("synthetic test records, no dispatch",), upstream_refs=(),
        usage={"calls": len(sequence), "receipts": len(sequence), "request_ids": list(sequence)},
        error=None, persisted_at="2026-09-15T10:00:21+08:00", team_binding_hash=binding_hash,
    )


def _seed_completed(store):
    task = ResearchTask("fixture-task@1", "fixture-snapshot@1", "fixture-strategy@1",
                        ("CN.SH.600000",), ("fixture-evidence@1",),
                        "2026-09-15T10:00:00+08:00", "2026-09-15T10:15:00+08:00",
                        "SYNTHETIC", decision_schema_version=2)
    identity = trusted_runtime_identity({
        "account_id": "fixture-account@1", "profile_binding": profile_binding(store.path.parent),
        "session_id": "fixture-session@1", "configuration_digest": "a" * 64,
    })
    route = {
        "provider_id": "fixture-record-protocol", "public_connection_digest": "c" * 64,
        "endpoint_identity": "inert-transcript-no-endpoint", "protocol": "openai-chat-completions",
        "deployment": "fixture", "credential_ref": None, "requested_model_id": "fixture-record-id",
        "request_options": {}, "timeout_seconds": 25, "concurrency_limit": 1,
        "capacity": {
            "context_tokens": 8192, "output_tokens": 128, "max_input_bytes": 10000, "max_response_bytes": 10000,
            "capacity_basis": {"kind": "TRUSTED_CATALOG", "source_ref": "fixture@1",
                               "observed_at": "2026-09-15T09:00:00+08:00"},
            "token_count_method": {"method_id": "fixture-tokenizer@1", "source_ref": "fixture@1"},
        },
    }
    run_id = expected_team_run_id(task)
    binding = build_team_binding({
        "schema_id": BINDING_SCHEMA_ID, "run_id": run_id, "task_id": task.task_id,
        "task_payload_digest": digest(research_task_payload(task)), "snapshot_id": task.snapshot_id,
        "snapshot_hash": "b" * 64, "evidence_digest": "d" * 64, **identity,
        "strategy_version": task.strategy_version, "preset_id": "fixture-preset", "preset_version": "1",
        "preset_digest": "a" * 64, "preset_qualification": "FIXED_CONFIGURATION_REFERENCE",
        "created_at": "2026-09-15T10:00:01+08:00", "expires_at": task.expires_at,
        "role_spec_version": ROLE_SPEC_VERSION,
        "roles": [{"role_id": name, "order": idx, "depends_on": list(ROLE_DEPENDENCIES[name]),
                   "prompt_digest": "1" * 64, "response_schema_digest": "2" * 64,
                   "primary": route, "fallbacks": []}
                  for idx, name in enumerate(MODEL_ROLE_IDS, 1)],
        "usage_grant": {"grant_id": "fixture-journal-not-a-grant", "version": 1, "account_id": identity["account_id"]},
    })
    bhash = binding["binding_hash"]
    assert store.put_binding(binding) == binding
    assert store.put_role(_role(task, run_id, "evidence_service", bhash)).role_kind == PROGRAM_SERVICE
    request_ids = []
    for rb in binding["roles"]:
        role, actual_route = rb["role_id"], rb["primary"]
        capacity = actual_route["capacity"]
        inst = "portfolio" if role == "synthesizer" else task.instrument_ids[0]
        rid = f"team:{task.task_id}:{role}:{inst}:{bhash}"
        request_ids.append(rid)
        request_identity = {"request_id": rid, "run_id": run_id, "task_id": task.task_id,
                            "binding_hash": bhash, "role_id": role}
        messages = [{"role": "user", "content": "inert persisted test text"}]
        response_format = {"type": "json_schema", "json_schema": {"name": "fixture", "strict": True, "schema": {}}}
        logical = dict(messages=messages, response_format=response_format)
        input_digest = digest(logical)
        route_digest = digest(actual_route)
        preflight = {
            "schema_id": CAPACITY_PREFLIGHT_SCHEMA_ID, "binding_hash": bhash, "role_id": role,
            "request_id": rid, "input_digest": input_digest,
            "routes": [{"route_index": 0, "route_digest": route_digest, "status": "QUALIFIED", "reason": None,
                        "input_bytes": len(_canonical(logical).encode()), "input_tokens": 30,
                        "reserved_output_tokens": capacity["output_tokens"], "context_tokens": capacity["context_tokens"],
                        "max_input_bytes": capacity["max_input_bytes"], "capacity_basis_kind": capacity["capacity_basis"]["kind"],
                        "token_count_method": capacity["token_count_method"]}],
        }
        store.put_request({
            **request_identity, "record_schema": "AQN-TEAM-ROLE-REQUEST/2", "instrument_id": inst, **logical,
            "input_digest": input_digest, "preflight": preflight, "status": "PREFLIGHTED", "preflight_error": None,
            "created_at": "2026-09-15T10:00:04+08:00",
        })
        attempt_id = f"{rid}:route:0:{route_digest[:16]}"
        outcome_identity = {**request_identity, "attempt_id": attempt_id, "route_index": 0, "route_digest": route_digest}
        wire = expected_role_wire_body(actual_route, messages, response_format)
        assert store.put_attempt_started_v3_once({
            **outcome_identity, "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/3",
            "provider_id": actual_route["provider_id"], "requested_model_id": actual_route["requested_model_id"],
            "wire_body": wire, "body_digest": sha256(_canonical(wire).encode()).hexdigest(),
            "budget_request_identity_hash": "e" * 64, "created_at": "2026-09-15T10:00:05+08:00",
        })
        result = {"status": "SUCCEEDED", "response_content": "{}", "response_digest": digest("{}"),
                  "error_code": None, "completed_at": "2026-09-15T10:00:07+08:00"}
        store.put_attempt_result({
            **outcome_identity, **result, "record_schema": "AQN-TEAM-ROLE-ATTEMPT-RESULT/1",
            "fallback_reason": None, "response_reported_model": None, "response_model_source": "UNKNOWN",
            "response_model_verified": False, "input_tokens": 12, "output_tokens": 3, "reserved_cost": "0",
        })
        store.put_request_result({
            **request_identity, **result, "record_schema": "AQN-TEAM-ROLE-RESULT/2", "selected_attempt_id": attempt_id,
        })
        store.put_role(_role(task, run_id, role, bhash, sequence=(rid,), input_digest=input_digest))

    result_id = digest({"run_id": run_id, "fixture": "result-no-orders"})
    store.put_run(TeamRunRecord(
        run_id=run_id, task_id=task.task_id, snapshot_ref=task.snapshot_id, snapshot_hash=binding["snapshot_hash"],
        strategy_version=task.strategy_version, data_origin=task.data_origin, mode="PAPER",
        role_spec_version=ROLE_SPEC_VERSION, role_order=("evidence_service", *MODEL_ROLE_IDS), status="COMPLETED",
        result_id=result_id, intent_actions=(), limitations=("synthetic",),
        total_usage={"calls": len(request_ids), "receipts": len(request_ids), "request_ids": request_ids},
        error=None, created_at="2026-09-15T10:00:03+08:00", completed_at="2026-09-15T10:00:22+08:00",
        team_binding_hash=bhash,
    ))
    return dict(task=task, result_id=result_id, team_run_id=run_id, binding_hash=bhash, snapshot_hash=binding["snapshot_hash"],
                runtime_identity=identity, intents=())


def _create_completed_team(tmp_path):
    profile = tmp_path / "disposable-team-only"
    with ProfileLease.acquire(profile) as lease:
        store = TeamRecordStore(profile, profile_lease=lease)
        with _exact_sql_targets(store.path, read_only=False) as writes:
            proof = _seed_completed(store)
        assert writes
    return profile, proof


@pytest.fixture
def completed_team(tmp_path):
    return _create_completed_team(tmp_path)


def test_completed_reference_reads_all_original_rows_read_only(completed_team):
    profile, proof = completed_team
    with ProfileLease.acquire(profile) as lease:
        store = TeamRecordStore(profile, profile_lease=lease)
        initial_rows = _logical_rows(store.path, read_only=False)
        before = _database_pin(store.path)
        assert require_profile_team_store(store, str(profile)) is store
        with _exact_sql_targets(store.path) as reads:
            result = verify_completed_team_run(store, **proof)
        assert len(reads) == 6  # binding + table, run, roles, requests + table
        assert result["result_id"] == proof["result_id"]
        assert result["total_usage"]["calls"] == len(MODEL_ROLE_IDS)
        assert result["intent_actions"] == []
        assert _database_pin(store.path) == before
        assert _logical_rows(store.path, read_only=True) == initial_rows
    assert lease.lifecycle_state == "CLOSED" and _database_pin(store.path) == before
    _assert_only_readonly_wal_metadata(store.path)


def test_original_identity_and_tampered_journal_fail_closed(completed_team):
    profile, proof = completed_team
    with ProfileLease.acquire(profile) as lease:
        store = TeamRecordStore(profile, profile_lease=lease)
        with _exact_sql_targets(store.path) as reads:
            with pytest.raises(PaperTeamRuntimeError, match="TEAM_RUNTIME_JOURNAL_MISMATCH"):
                verify_completed_team_run(object(), **proof)  # never substitutes a cold reader
            assert not reads
            with pytest.raises(PaperTeamRuntimeError, match="TEAM_RUNTIME_JOURNAL_MISMATCH"):
                verify_completed_team_run(store, **{**proof, "runtime_identity": {
                    **proof["runtime_identity"], "profile_id": "different-fixture-profile"}})
            assert len(reads) == 2  # only binding ownership was checked
        with closing(sqlite3.connect(store.path)) as db:
            db.execute("DROP TRIGGER trg_team_request_result_records_no_update")
            db.execute("UPDATE team_request_result_records SET payload_hash = ?", ("0" * 64,))
            db.commit()
        damaged_rows = _logical_rows(store.path, read_only=False)
        damaged = _database_pin(store.path)
        with _exact_sql_targets(store.path) as reads:
            with pytest.raises(PaperTeamRuntimeError, match="TEAM_RUNTIME_JOURNAL_MISMATCH"):
                verify_completed_team_run(store, **proof)
        assert len(reads) == 6  # reaches the tampered attempt/request dossier
        assert _database_pin(store.path) == damaged  # read didn't repair or rewrite
        assert _logical_rows(store.path, read_only=True) == damaged_rows
    assert lease.lifecycle_state == "CLOSED" and _database_pin(store.path) == damaged
    _assert_only_readonly_wal_metadata(store.path)


def test_absent_and_legacy_readers_do_not_create_or_migrate(tmp_path):
    profile = tmp_path / "legacy-team-only"
    with ProfileLease.acquire(profile) as lease:
        store = TeamRecordStore(profile, profile_lease=lease)
        with _exact_sql_targets(store.path) as reads:
            assert store.get_binding("unknown") is None
            assert store.list_requests("unknown") == store.list_roles("unknown") == store.list_runs() == ()
        assert not reads and not store.path.exists()
        run, role = {"run_id": "old-run"}, {"record_id": "old-role", "run_id": "old-run"}
        with closing(sqlite3.connect(store.path)) as db:
            _create_expected_team_schema(db, versioned=False)
            db.execute("INSERT INTO team_run_records VALUES (?,?,?,?,?,?)",
                       ("old-run", "old-task", "hash", _canonical(run), digest(run), "old-time"))
            db.execute("INSERT INTO team_role_records VALUES (?,?,?,?,?,?)",
                       ("old-role", "old-run", "old-task", _canonical(role), digest(role), "old-time"))
            db.commit()
        before = _database_pin(store.path)
        with _exact_sql_targets(store.path) as reads:
            assert store.get_binding("old-run") is None
            assert store.list_requests("old-run") == ()
            assert store.list_runs() == (run,)
            assert store.list_roles("old-run") == (role,)
            assert store.list_roles() == (role,)
        assert len(reads) == 5
        assert _database_pin(store.path) == before
        assert not any(p.name.startswith(store.path.name + "-") for p in profile.iterdir())
    with _exact_sql_targets(store.path) as reads:
        with pytest.raises(ProfileLeaseError):
            store.list_runs()
    assert not reads  # original closed Lease rejects before reaching SQLite


def test_native_reader_sees_committed_wal_without_changing_durable_bytes(completed_team):
    profile, proof = completed_team
    with ProfileLease.acquire(profile) as lease:
        store = TeamRecordStore(profile, profile_lease=lease)
        path = store.path
        wal = path.with_name(path.name + "-wal")
        with lease.commit_operation(), lease.sqlite_connection_scope(), closing(store._connect()) as writer:
            writer.execute("PRAGMA wal_autocheckpoint=0")
            writer.execute("BEGIN")
            old_count = writer.execute("SELECT COUNT(*) FROM team_run_records").fetchone()[0]
            original_main = _database_pin(path)
            record = TeamRunRecord(
                run_id="committed-in-wal", task_id=proof["task"].task_id,
                snapshot_ref=proof["task"].snapshot_id, snapshot_hash=proof["snapshot_hash"],
                strategy_version=proof["task"].strategy_version, data_origin="SYNTHETIC", mode="PAPER",
                role_spec_version="research-team-roles@1", role_order=(), status="COMPLETED", result_id=None,
                intent_actions=(), limitations=(), total_usage={}, error=None,
                created_at="2026-09-15T10:00:19+08:00", completed_at="2026-09-15T10:00:20+08:00",
            )
            assert store.put_run(record) == record
            saved_wal = wal.read_bytes()
            assert len(saved_wal) > 32 and _database_pin(path) == original_main
            with _exact_sql_targets(path) as reads:
                rows = store.list_runs()
            assert len(reads) == 1 and len(rows) == old_count + 1
            assert any(row["run_id"] == record.run_id and row["task_id"] == record.task_id for row in rows)
            assert writer.execute("SELECT COUNT(*) FROM team_run_records").fetchone() == (old_count,)
            assert wal.read_bytes() == saved_wal and _database_pin(path) == original_main
            writer.rollback()
            assert writer.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
