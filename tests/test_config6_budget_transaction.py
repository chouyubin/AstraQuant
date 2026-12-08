from __future__ import annotations

from contextlib import closing
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys

import pytest

import aq_next.providers.budgeted as budgeted
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore
from test_config6_budget_namespace import (
    ACCOUNT_ID,
    _config6_owner_commit_pin,
    _config6_owner_fixture,
)


def _read_schema(path):
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA query_only=ON")
        return budgeted._budget_schema_profile(connection)


_CHILD_IMPORT_AND_MARKER_HELPERS = r"""
import hashlib, json, os, sys
from pathlib import Path
import aq_next.providers.budgeted as budgeted
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import BudgetStore
from test_config6_budget_namespace import _config6_owner_commit_pin, _config6_owner_fixture
CANDIDATE_ROOT = Path(budgeted.__file__).resolve().parents[3]
def _candidate_imports():
    manifest_path = Path(os.environ["AQ_STAGE12_IMPORT_MANIFEST"]).resolve(strict=True)
    raw = manifest_path.read_bytes()
    manifest_sha = hashlib.sha256(raw).hexdigest()
    assert manifest_sha == os.environ["AQ_STAGE12_IMPORT_MANIFEST_SHA256"]
    manifest = json.loads(raw.decode("utf-8"))
    assert Path(manifest["root"]).resolve() == CANDIDATE_ROOT
    modules = []
    for name, module in sorted(tuple(sys.modules.items())):
        origin = getattr(module, "__file__", None)
        if not origin:
            continue
        path = Path(origin).resolve()
        if path.suffix == ".py":
            try:
                relative = path.relative_to(CANDIDATE_ROOT).as_posix()
            except ValueError:
                continue
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            assert manifest["files"].get(relative) == digest, relative
            modules.append({"name": name, "path": str(path), "sha256": digest})
    return {"manifest_path": str(manifest_path), "manifest_sha256": manifest_sha,
            "modules": modules}
def _write_marker(path, payload):
    with Path(path).open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(payload, stream, ensure_ascii=False, sort_keys=True)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())
def _lease_factory(root):
    return ProfileLease.acquire(root)
"""


def _run_config6_child(script: str, *args: object) -> subprocess.CompletedProcess[str]:
    candidate_root = Path(__file__).resolve().parents[1]
    allowed_env_names = (
        "PATH", "SystemRoot", "WINDIR", "TEMP", "TMP", "AQ_NEXT_DATA_DIR",
        "AQ_STAGE12_IMPORT_MANIFEST", "AQ_STAGE12_IMPORT_MANIFEST_SHA256",
        "PYTHONPATH", "PYTHONNOUSERSITE", "PYTHONDONTWRITEBYTECODE",
        "PYTEST_DISABLE_PLUGIN_AUTOLOAD",
    )
    env = {name: os.environ[name] for name in allowed_env_names if name in os.environ}
    prior_pythonpath = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = os.pathsep.join(
        part for part in (str(candidate_root / "src"), str(candidate_root / "tests"), prior_pythonpath)
        if part
    )
    env["PYTHONNOUSERSITE"] = "1"
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    return subprocess.run(
        [sys.executable, "-c", script, *(str(arg) for arg in args)],
        cwd=candidate_root,
        env=env,
        capture_output=True,
        text=True,
        timeout=45,
        check=False,
    )


def test_absent_confirm_creates_exact_schema4_and_exact_retry_is_no_write(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    assert namespace.namespace_state == "FILE_ABSENT"
    with _config6_owner_commit_pin(lease, owner, observation):
        created = owner.ensure_config6_model_usage_grant(
            candidate=candidate, expected_namespace=namespace,
        )

    assert type(created) is budgeted.Config6GrantEnsureResult
    assert created.schema == "AQN-PAPER-CONFIG6-GRANT-RESULT/3"
    assert created.status == "CREATED"
    assert created.account_id == candidate.account_id
    assert created.grant_id == candidate.model_grant_id
    assert created.own_commit_continuation is not None
    assert type(created.own_commit_continuation) is budgeted.Config6BudgetOwnerOwnCommitContinuation
    assert _read_schema(path) == 4

    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
                    connection.execute("PRAGMA query_only=ON")
                    connection.row_factory = sqlite3.Row
                    assert budgeted._budget_schema_profile(connection) == 4
                    owner._verify_all(connection, schema_version=4)
                    binding = dict(connection.execute(
                        f"SELECT * FROM {budgeted._CONFIG6_BINDINGS_TABLE} WHERE account_id=? AND grant_id=?",
                        (candidate.account_id, candidate.model_grant_id),
                    ).fetchone())
                    events = connection.execute(
                        "SELECT * FROM budget_policy_events WHERE grant_id=? ORDER BY event_seq",
                        (candidate.model_grant_id,),
                    ).fetchall()
                    assert len(events) == 2
                    assert events[0]["owner_id"] == budgeted._GRANT_POLICY_OWNER_ID
                    assert events[-1]["owner_id"] == budgeted._MODEL_USAGE_POLICY_OWNER_ID
                    assert set(binding) == {
                        "account_id", "grant_id", "grant_version", "candidate_id", "candidate_digest",
                        "prospective_candidate_digest", "operation_id", "source_config_hash", "policy_hash",
                        "origin_generation_digest", "current_profile_binding_hash", "current_policy_event_id",
                        "current_policy_event_hash", "binding_hash",
                    }
                    assert binding["current_policy_event_id"] == "sha256:" + events[-1]["event_hash"]
                    assert binding["current_policy_event_hash"] == events[-1]["event_hash"]
                    assert binding["current_profile_binding_hash"] == candidate.profile_binding_hash

    before_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    traced: list[str] = []
    original_connect = budgeted.sqlite3.connect

    def traced_connect(*args, **kwargs):
        connection = original_connect(*args, **kwargs)
        connection.set_trace_callback(traced.append)
        return connection

    monkeypatch.setattr(budgeted.sqlite3, "connect", traced_connect)
    continuation = created.own_commit_continuation
    with _config6_owner_commit_pin(
        lease, owner, observation, own_commit_continuation=continuation,
    ):
        replay = owner.ensure_config6_model_usage_grant(
            candidate=candidate,
            expected_namespace=namespace,
            own_commit_continuation=continuation,
        )

    assert replay.status == "EXACT_REPLAY"
    assert replay.current_policy_event_hash == created.current_policy_event_hash
    assert replay.own_commit_continuation is None
    assert sum(sql.strip().upper() == "BEGIN IMMEDIATE" for sql in traced) == 1
    writes = [
        sql for sql in traced
        if sql.lstrip().split(None, 1)[0].upper() in {
            "CREATE", "INSERT", "UPDATE", "DELETE", "REPLACE", "ALTER", "DROP", "VACUUM",
        }
    ]
    assert writes == []
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before_hash


@pytest.mark.parametrize(
    ("guard_call", "phase"),
    [(2, "after_open"), (3, "before_begin"), (5, "before_first_write")],
)
@pytest.mark.parametrize("sidecar_suffix", ("-wal", "-shm", "-super-journal", "-unexpected"))
def test_absent_create_rejects_sidecar_races_at_each_sqlite_guard(
    tmp_path, isolated_profile_lease_factory, monkeypatch, guard_call, phase, sidecar_suffix,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    sidecar = path.with_name(path.name + sidecar_suffix)
    original_guard = BudgetStore.__dict__["_config6_recheck_created_identity"].__func__
    guard_count = 0

    def inject_sidecar(
        cls, target, handle, expected_identity, *, phase, expected_journal_identity=None,
    ):
        nonlocal guard_count
        guard_count += 1
        if guard_count == guard_call:
            sidecar.write_bytes(b"controlled-external-sidecar")
        return original_guard(
            cls, target, handle, expected_identity, phase=phase,
            expected_journal_identity=expected_journal_identity,
        )

    original_connect = budgeted.sqlite3.connect
    opened = []
    traced: list[str] = []

    def trace_connect(database, *args, **kwargs):
        opened.append(str(database))
        connection = original_connect(database, *args, **kwargs)
        connection.set_trace_callback(traced.append)
        return connection

    monkeypatch.setattr(BudgetStore, "_config6_recheck_created_identity", classmethod(inject_sidecar))
    monkeypatch.setattr(budgeted.sqlite3, "connect", trace_connect)

    with _config6_owner_commit_pin(lease, owner, observation):
        with pytest.raises(budgeted.BudgetedProviderError) as caught:
            owner.ensure_config6_model_usage_grant(
                candidate=candidate, expected_namespace=namespace,
            )

    assert caught.value.code == "PAPER_MODEL_GRANT_ABSENT_BRIDGE_RACE"
    assert guard_count == guard_call, phase
    write_opens = [value.casefold() for value in opened if "?mode=rw" in value.casefold()]
    immutable_snapshot_opens = [
        value.casefold() for value in opened if "?mode=ro&immutable=1" in value.casefold()
    ]
    assert write_opens == [(path.as_uri() + "?mode=rw").casefold()]
    expected_snapshot_refresh = sidecar_suffix in {"-super-journal", "-unexpected"}
    assert len(immutable_snapshot_opens) == int(expected_snapshot_refresh)
    if expected_snapshot_refresh:
        assert immutable_snapshot_opens == [
            (path.as_uri() + "?mode=ro&immutable=1").casefold()
        ]
    assert sidecar.read_bytes() == b"controlled-external-sidecar"
    assert path.read_bytes() == b""
    statements = [sql.strip().upper() for sql in traced]
    assert ("BEGIN IMMEDIATE" in statements) == (phase == "before_first_write")
    assert ("PRAGMA SYNCHRONOUS=FULL" in statements) == (phase != "after_open")
    assert "PRAGMA JOURNAL_MODE=MEMORY" not in statements
    assert not any(sql.split(None, 1)[0] in {
        "CREATE", "INSERT", "UPDATE", "DELETE", "REPLACE", "ALTER", "DROP", "VACUUM",
    } for sql in statements)


def test_absent_durable_journal_identity_is_sampled_and_rechecked_through_commit(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    assert namespace.namespace_state == "FILE_ABSENT"
    original_guard = BudgetStore.__dict__["_config6_recheck_created_identity"].__func__
    original_connect = budgeted.sqlite3.connect
    observed = []
    traced = []

    def observe_guard(
        cls, target, handle, expected_identity, *, phase, expected_journal_identity=None,
    ):
        journal_identity = original_guard(
            cls, target, handle, expected_identity, phase=phase,
            expected_journal_identity=expected_journal_identity,
        )
        observed.append((phase, journal_identity))
        return journal_identity

    def trace_connect(database, *args, **kwargs):
        connection = original_connect(database, *args, **kwargs)
        connection.set_trace_callback(traced.append)
        return connection

    monkeypatch.setattr(BudgetStore, "_config6_recheck_created_identity", classmethod(observe_guard))
    monkeypatch.setattr(budgeted.sqlite3, "connect", trace_connect)
    with _config6_owner_commit_pin(lease, owner, observation):
        created = owner.ensure_config6_model_usage_grant(
            candidate=candidate, expected_namespace=namespace,
        )

    assert created.status == "CREATED"
    assert [phase for phase, _identity in observed] == [
        "before_sqlite_open", "before_begin", "before_begin", "after_begin",
        "before_first_ddl", "before_first_dml", "before_commit", "after_commit",
    ]
    sampled_identity = observed[3][1]
    assert sampled_identity is not None
    assert len(sampled_identity[1]) == 16
    assert observed[3:7] == [(phase, sampled_identity) for phase in (
        "after_begin", "before_first_ddl", "before_first_dml", "before_commit",
    )]
    assert observed[7] == ("after_commit", None)
    statements = [sql.strip().upper() for sql in traced]
    assert "BEGIN IMMEDIATE" in statements
    assert "PRAGMA JOURNAL_MODE=DELETE" in statements
    assert "PRAGMA SYNCHRONOUS=FULL" in statements
    assert "PRAGMA JOURNAL_MODE=MEMORY" not in statements
    assert path.exists() and path.stat().st_size > 0
    assert not any(Path(str(path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm"))


def test_process_exit_after_create_new_before_sqlite_open_preserves_zero_byte_artifact(
    tmp_path, isolated_profile_lease_factory,
):
    marker = tmp_path / "before-open-marker.json"
    script = _CHILD_IMPORT_AND_MARKER_HELPERS + r"""
import os
from pathlib import Path
base = Path(sys.argv[1])
marker = Path(sys.argv[2])
lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
    base, _lease_factory,
)
assert namespace.namespace_state == "FILE_ABSENT"
original = BudgetStore.__dict__["_config6_recheck_created_identity"].__func__
calls = 0
def stop_after_create_new(
    cls, target, handle, expected_identity, *, phase, expected_journal_identity=None,
):
    global calls
    calls += 1
    original(
        cls, target, handle, expected_identity, phase=phase,
        expected_journal_identity=expected_journal_identity,
    )
    if calls == 1:
        _write_marker(marker, {
            "phase": "after_CREATE_NEW_before_SQLite_open",
            "pid": os.getpid(),
            "path": str(target),
            "main_size": target.stat().st_size,
            "sidecars": {suffix: Path(str(target) + suffix).exists()
                         for suffix in ("-journal", "-wal", "-shm")},
            "imports": _candidate_imports(),
        })
        os._exit(86)
    return None
BudgetStore._config6_recheck_created_identity = classmethod(stop_after_create_new)
with _config6_owner_commit_pin(lease, owner, observation):
    owner.ensure_config6_model_usage_grant(candidate=candidate, expected_namespace=namespace)
raise SystemExit(4)
"""
    result = _run_config6_child(script, tmp_path, marker)
    assert result.returncode == 86, result.stderr
    evidence = json.loads(marker.read_text(encoding="utf-8"))
    assert evidence["pid"] > 0
    assert evidence["phase"] == "after_CREATE_NEW_before_SQLite_open"
    assert evidence["main_size"] == 0
    assert not any(evidence["sidecars"].values())
    path = tmp_path / "profile" / "model-budget.sqlite3"
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    assert before == hashlib.sha256(b"").hexdigest()

    lease = isolated_profile_lease_factory(path.parent)
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    namespace = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert namespace.namespace_state == "UNSUPPORTED"
    assert path.stat().st_size == 0
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert not any(Path(str(path) + suffix).exists() for suffix in ("-journal", "-wal", "-shm"))


def test_process_exit_during_schema3_migration_recovers_exact_prior_state(
    tmp_path, isolated_profile_lease_factory,
):
    marker = tmp_path / "midwrite-marker.json"
    script = _CHILD_IMPORT_AND_MARKER_HELPERS + r"""
import os
from pathlib import Path
base = Path(sys.argv[1])
marker = Path(sys.argv[2])
lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
    base, _lease_factory, existing_schema3=True,
)
before_sha = hashlib.sha256(path.read_bytes()).hexdigest()
original = BudgetStore.__dict__["_append_policy_event"].__func__
def stop_after_first_event(cls, connection, grant, **kwargs):
    event = original(cls, connection, grant, **kwargs)
    if kwargs.get("owner_id") == budgeted._GRANT_POLICY_OWNER_ID:
        _write_marker(marker, {
            "phase": "after_first_policy_event_before_commit",
            "pid": os.getpid(),
            "main_path": str(path),
            "baseline_sha256": before_sha,
            "in_transaction": connection.in_transaction,
            "journal_mode": connection.execute("PRAGMA journal_mode").fetchone()[0],
            "user_version": connection.execute("PRAGMA user_version").fetchone()[0],
            "grant_count": connection.execute("SELECT COUNT(*) FROM budget_grants").fetchone()[0],
            "event_count": connection.execute("SELECT COUNT(*) FROM budget_policy_events").fetchone()[0],
            "sidecars": {
                suffix: (Path(str(path) + suffix).stat().st_size if Path(str(path) + suffix).exists() else None)
                for suffix in ("-journal", "-wal", "-shm")
            },
            "imports": _candidate_imports(),
        })
        os._exit(87)
    return event
BudgetStore._append_policy_event = classmethod(stop_after_first_event)
with _config6_owner_commit_pin(lease, owner, observation):
    owner.ensure_config6_model_usage_grant(candidate=candidate, expected_namespace=namespace)
raise SystemExit(4)
"""
    result = _run_config6_child(script, tmp_path, marker)
    assert result.returncode == 87, result.stderr
    evidence = json.loads(marker.read_text(encoding="utf-8"))
    assert evidence["pid"] > 0
    assert evidence["phase"] == "after_first_policy_event_before_commit"
    assert evidence["in_transaction"] is True
    assert evidence["user_version"] == 4
    assert evidence["grant_count"] == 1 and evidence["event_count"] == 1
    path = tmp_path / "profile" / "model-budget.sqlite3"
    assert any(size is not None for size in evidence["sidecars"].values())

    lease = isolated_profile_lease_factory(path.parent)
    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=rw", uri=True, timeout=10, isolation_level=None,
                )) as connection:
                    connection.row_factory = sqlite3.Row
                    assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                    assert connection.execute("PRAGMA user_version").fetchone()[0] == 3
                    tables = {row[0] for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'",
                    )}
                    assert budgeted._CONFIG6_BINDINGS_TABLE not in tables
                    assert connection.execute("SELECT COUNT(*) FROM budget_grants").fetchone()[0] == 0
                    assert connection.execute("SELECT COUNT(*) FROM budget_policy_events").fetchone()[0] == 0
    # SQLite may retain WAL sidecars until a later checkpoint.
    assert hashlib.sha256(path.read_bytes()).hexdigest() == evidence["baseline_sha256"]
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    namespace = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert namespace.namespace_state == "EXISTING_NO_GRANT"


def test_process_exit_after_durable_commit_keeps_complete_schema4_binding(
    tmp_path, isolated_profile_lease_factory,
):
    marker = tmp_path / "after-commit-marker.json"
    script = _CHILD_IMPORT_AND_MARKER_HELPERS + r"""
import os
from pathlib import Path
base = Path(sys.argv[1])
marker = Path(sys.argv[2])
lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
    base, _lease_factory, existing_schema3=True,
)
original = owner._accept_config6_snapshot
def stop_after_committed_snapshot(digest):
    result = original(digest)
    _write_marker(marker, {
        "phase": "after_commit_before_continuation_return",
        "pid": os.getpid(),
        "main_path": str(path),
        "main_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "sidecars": {suffix: Path(str(path) + suffix).exists()
                     for suffix in ("-journal", "-wal", "-shm")},
        "imports": _candidate_imports(),
    })
    os._exit(88)
owner._accept_config6_snapshot = stop_after_committed_snapshot
with _config6_owner_commit_pin(lease, owner, observation):
    owner.ensure_config6_model_usage_grant(candidate=candidate, expected_namespace=namespace)
raise SystemExit(4)
"""
    result = _run_config6_child(script, tmp_path, marker)
    assert result.returncode == 88, result.stderr
    evidence = json.loads(marker.read_text(encoding="utf-8"))
    assert evidence["pid"] > 0
    assert evidence["phase"] == "after_commit_before_continuation_return"
    assert set(evidence["sidecars"]) == {"-journal", "-wal", "-shm"}
    assert len(evidence["main_sha256"]) == 64
    path = tmp_path / "profile" / "model-budget.sqlite3"
    lease = isolated_profile_lease_factory(path.parent)
    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(sqlite3.connect(
                    path.as_uri() + "?mode=rw", uri=True, timeout=10,
                    isolation_level=None,
                )) as connection:
                    connection.row_factory = sqlite3.Row
                    assert connection.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
                    assert connection.execute("PRAGMA user_version").fetchone()[0] == 4
                    assert connection.execute(
                        f"SELECT COUNT(*) FROM {budgeted._CONFIG6_BINDINGS_TABLE}"
                    ).fetchone()[0] == 1
                    assert connection.execute("SELECT COUNT(*) FROM budget_grants").fetchone()[0] == 1
                    assert connection.execute("SELECT COUNT(*) FROM budget_policy_events").fetchone()[0] == 2
                    checkpoint = connection.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                    assert checkpoint is not None and checkpoint[0] == 0
    # SQLite recovery checkpoints the already committed transaction before the owner reopens it.
    # surviving WAL/SHM files are ordinary SQLite recovery artifacts.
    owner = BudgetStore.acquire_config6_owner(path, profile_lease=lease)
    namespace = owner.inspect_config6_candidate_namespace(account_id=ACCOUNT_ID)
    assert namespace.namespace_state == "HAS_GRANT"


def test_schema3_candidate_confirm_migrates_only_inside_its_owner_transaction(
    tmp_path, isolated_profile_lease_factory,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory, existing_schema3=True,
    )
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    assert namespace.namespace_state == "EXISTING_NO_GRANT"
    assert _read_schema(path) == 3

    with _config6_owner_commit_pin(lease, owner, observation):
        result = owner.ensure_config6_model_usage_grant(
            candidate=candidate, expected_namespace=namespace,
        )

    assert result.status == "CREATED"
    assert _read_schema(path) == 4
    assert hashlib.sha256(path.read_bytes()).hexdigest() != before
    with lease.operation():
        with lease.store_path_scope(path):
            with lease.sqlite_connection_scope(target=path):
                with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
                    connection.execute("PRAGMA query_only=ON")
                    connection.row_factory = sqlite3.Row
                    owner._verify_all(connection, schema_version=4)
                    assert connection.execute(
                        f"SELECT COUNT(*) FROM {budgeted._CONFIG6_BINDINGS_TABLE}"
                    ).fetchone()[0] == 1


def test_schema3_migration_rolls_back_table_version_grant_event_and_binding(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory, existing_schema3=True,
    )
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    original_verifier = BudgetStore.__dict__["_verify_config6_bindings"]

    def fail_binding_verification(cls, _connection):
        raise budgeted.BudgetedProviderError(
            "BUDGET_CONFIG6_BINDING_INVALID", "controlled rollback injection",
        )

    with monkeypatch.context() as patcher:
        patcher.setattr(BudgetStore, "_verify_config6_bindings", classmethod(fail_binding_verification))
        with _config6_owner_commit_pin(lease, owner, observation):
            with pytest.raises(budgeted.BudgetedProviderError) as caught:
                owner.ensure_config6_model_usage_grant(
                    candidate=candidate, expected_namespace=namespace,
                )
        assert caught.value.code == "BUDGET_CONFIG6_BINDING_INVALID"

    assert BudgetStore.__dict__["_verify_config6_bindings"] is original_verifier
    assert _read_schema(path) == 3
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("PRAGMA query_only=ON")
        assert connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (budgeted._CONFIG6_BINDINGS_TABLE,),
        ).fetchone() is None
        assert connection.execute("SELECT COUNT(*) FROM budget_grants").fetchone()[0] == 0
        assert connection.execute("SELECT COUNT(*) FROM budget_policy_events").fetchone()[0] == 0


def test_operation_collision_for_another_account_is_rejected_before_namespace_comparison(
    tmp_path, isolated_profile_lease_factory,
):
    lease, path, owner, _subject, namespace, observation, first_candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
    )
    with _config6_owner_commit_pin(lease, owner, observation):
        owner.ensure_config6_model_usage_grant(
            candidate=first_candidate, expected_namespace=namespace,
        )

    lease2, _path2, owner2, _subject2, namespace2, observation2, colliding = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory,
        account_id="paper-account-9876543210",
        operation_id=first_candidate.operation_id,
    )
    assert owner2 is owner
    assert namespace2.namespace_state == "EXISTING_NO_GRANT"
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    with _config6_owner_commit_pin(lease2, owner, observation2):
        with pytest.raises(budgeted.BudgetedProviderError) as caught:
            owner.ensure_config6_model_usage_grant(
                candidate=colliding, expected_namespace=namespace2,
            )
    assert caught.value.code == "PAPER_MODEL_GRANT_CANDIDATE_CONFLICT"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before


def test_external_namespace_drift_after_derive_is_rejected_without_repair(
    tmp_path, isolated_profile_lease_factory,
):
    lease, path, owner, _subject, namespace, observation, candidate = _config6_owner_fixture(
        tmp_path, isolated_profile_lease_factory, existing_schema3=True,
    )
    with closing(sqlite3.connect(path)) as connection:
        connection.execute("CREATE TABLE controlled_drift(value TEXT)")
        connection.commit()
    drifted_hash = hashlib.sha256(path.read_bytes()).hexdigest()

    with _config6_owner_commit_pin(lease, owner, observation):
        with pytest.raises(budgeted.BudgetedProviderError):
            owner.ensure_config6_model_usage_grant(
                candidate=candidate, expected_namespace=namespace,
            )
    assert hashlib.sha256(path.read_bytes()).hexdigest() == drifted_hash
