from __future__ import annotations

import hashlib
import json
import sqlite3
from contextlib import closing
from pathlib import Path

import pytest

from aq_next.contracts import digest
from aq_next.persistence.event_facts import ensure_record_sequence
from aq_next.research.team_records import (
    TeamColdCopyInspection, TeamRecordStore,
    verify_archive_references, verify_profile_backup_connection,
)
from aq_next.research.team import ROLE_SPEC_VERSION
from test_team_binding_records_v2 import (
    _binding, _mimo_binding, _request_and_preflight, _start_v2, _start_v3,
)
from test_research_team_records import _role_record, _run_record


def _make_consolidated_copy(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    source_db = sqlite3.connect(source)
    target_db = sqlite3.connect(target)
    try:
        source_db.backup(target_db)
    finally:
        target_db.close()
        source_db.close()


def _rewrite_cold_start_record(cold_path: Path, attempt_id: str, payload: dict) -> None:
    serialized = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    payload_hash = digest(payload)
    table = "team_request_attempt_start_records"
    with closing(sqlite3.connect(cold_path)) as db:
        db.execute(f"DROP TRIGGER IF EXISTS trg_{table}_no_update")
        db.execute(
            f"UPDATE {table} SET payload=?,payload_hash=? WHERE attempt_id=?",
            (serialized, payload_hash, attempt_id),
        )
        db.execute("UPDATE event_record_heads SET digest=? WHERE source=?", (payload_hash, table))
        db.commit()
        ensure_record_sequence(db, table)


def test_team_cold_copy_returns_owner_checked_run_binding_map_without_mutation(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = TeamRecordStore(tmp_path, profile_lease=lease)
    binding = _binding(run_id="TEAMRUN2-cold-copy")
    store.put_binding(binding)
    cold_path = tmp_path / "staged" / "research-team-records.sqlite3"
    _make_consolidated_copy(store.path, cold_path)
    before = hashlib.sha256(cold_path.read_bytes()).hexdigest()

    inspected = TeamRecordStore.inspect_cold_copy(
        cold_path,
        expected_account_id=binding["account_id"],
        expected_profile_id=binding["profile_id"],
    )

    assert type(inspected) is TeamColdCopyInspection
    assert TeamRecordStore.owns_cold_inspection(inspected)
    assert inspected.result == "PASS"
    assert inspected.detail_code is None
    assert inspected.team_run_bindings == ((binding["run_id"], binding["binding_hash"]),)
    assert inspected.copy_sha256 == before
    assert inspected.copy_size_bytes == cold_path.stat().st_size
    assert hashlib.sha256(cold_path.read_bytes()).hexdigest() == before
    assert not any(Path(str(cold_path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal"))


@pytest.mark.parametrize(
    ("expected_account_id", "expected_profile_id", "error"),
    [
        ("other-account", "engineering-profile@1", "TEAM_COLD_ACCOUNT_BINDING_MISMATCH"),
        ("paper-account@1", "other-profile", "TEAM_COLD_PROFILE_BINDING_MISMATCH"),
    ],
)
def test_team_cold_copy_rejects_wrong_owner_binding(
    tmp_path: Path,
    expected_account_id: str,
    expected_profile_id: str,
    error: str,
    *,
    isolated_profile_lease_factory,
) -> None:
    lease = isolated_profile_lease_factory(tmp_path)
    store = TeamRecordStore(tmp_path, profile_lease=lease)
    binding = _binding(run_id="TEAMRUN2-cold-owner-mismatch")
    store.put_binding(binding)
    cold_path = tmp_path / "staged" / "research-team-records.sqlite3"
    _make_consolidated_copy(store.path, cold_path)

    with pytest.raises(ValueError, match=error):
        TeamRecordStore.inspect_cold_copy(
            cold_path,
            expected_account_id=expected_account_id,
            expected_profile_id=expected_profile_id,
        )


def test_team_cold_copy_rejects_sqlite_sidecars_before_open(tmp_path: Path) -> None:
    cold_path = tmp_path / "cold.sqlite3"
    with closing(sqlite3.connect(cold_path)) as db:
        db.execute("CREATE TABLE sample(value INTEGER)")
    Path(str(cold_path) + "-wal").write_bytes(b"sidecar")

    with pytest.raises(ValueError, match="TEAM_COLD_COPY_SIDECAR_PRESENT"):
        TeamRecordStore.inspect_cold_copy(
            cold_path,
            expected_account_id="paper-account@1",
            expected_profile_id="engineering-profile@1",
        )


def test_team_exact_owner_chain_resolves_archive_rows_by_account_and_profile(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = TeamRecordStore(tmp_path, profile_lease=lease)
    binding = _binding(run_id="TEAMRUN2-archive-ref")
    store.put_binding(binding)
    run = _run_record(
        run_id=binding["run_id"], task_id=binding["task_id"],
        snapshot_hash=binding["snapshot_hash"], role_spec_version=ROLE_SPEC_VERSION,
        team_binding_hash=binding["binding_hash"],
    )
    role = _role_record(
        record_id="TR-TEAMRUN2-archive-ref-market_analyst", run_id=binding["run_id"],
        task_id=binding["task_id"], snapshot_hash=binding["snapshot_hash"],
        config_version=ROLE_SPEC_VERSION, team_binding_hash=binding["binding_hash"],
    )
    store.put_run(run)
    store.put_role(role)
    with sqlite3.connect(store.path) as validation_db:
        validation = verify_profile_backup_connection(validation_db)
    assert validation["result"] == "PASS"
    assert validation["facts"]["schema_result"] == "PASS"
    records = store.archive_records()
    # The owner archive decoder's dataclass payload contains tuples normalized
    # by its serializer; use the exact decoded row body as the reference source.
    exact_run = records["runs"][0]
    exact_role = next(item for item in records["roles"] if item["record_id"] == role.record_id)
    refs = [
        {"owner": "TEAM_RUN", "id": exact_run["run_id"], "digest": digest(exact_run)},
        {"owner": "TEAM_ROLE", "id": exact_role["record_id"], "digest": digest(exact_role)},
    ]
    db = sqlite3.connect(store.path)
    try:
        resolved = verify_archive_references(
            db, refs, expected_account_id=binding["account_id"],
            expected_profile_id=binding["profile_id"],
        )
        assert resolved == {"result": "PASS", "detail_code": None}
        wrong_scope = verify_archive_references(
            db, refs, expected_account_id="other-account", expected_profile_id=binding["profile_id"],
        )
        assert wrong_scope == {"result": "FAIL", "detail_code": "TEAM_ARCHIVE_SCOPE_MISMATCH"}
        missing = verify_archive_references(
            db, [{"owner": "TEAM_RUN", "id": "missing-run", "digest": "d" * 64}],
            expected_account_id=binding["account_id"], expected_profile_id=binding["profile_id"],
        )
        assert missing["result"] == "FAIL"
    finally:
        db.close()


def test_team_historical_unbound_rows_stay_unverified_and_unknown_schema_fails(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = TeamRecordStore(tmp_path, profile_lease=lease)
    run = _run_record()
    role = _role_record()
    store.put_run(run)
    store.put_role(role)
    db = sqlite3.connect(store.path)
    try:
        assert verify_profile_backup_connection(db)["result"] == "PASS"
        records = store.archive_records()
        exact_run = records["runs"][0]
        resolved = verify_archive_references(
            db, [{"owner": "TEAM_RUN", "id": exact_run["run_id"], "digest": digest(exact_run)}],
            expected_account_id="paper-account@1", expected_profile_id="engineering-profile@1",
        )
        assert resolved["result"] == "UNVERIFIED"
        assert resolved["detail_code"] == "TEAM_ARCHIVE_PROFILE_SCOPE_UNAVAILABLE"
    finally:
        db.close()
    with sqlite3.connect(store.path) as db:
        db.execute("CREATE TABLE unknown_owner_object(value TEXT)")
    with sqlite3.connect(store.path) as db:
        with pytest.raises(ValueError, match="PROFILE_BACKUP_TEAM_SCHEMA_INVALID"):
            verify_profile_backup_connection(db)


@pytest.mark.parametrize("schema_version", [1, 2])
def test_team_cold_copy_preserves_legacy_attempt_start_schemas(
    tmp_path: Path, schema_version: int, *, isolated_profile_lease_factory,
) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _binding(run_id=f"TEAMRUN2-legacy-start-{schema_version}")
    store.put_binding(binding)
    request, _preflight = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v2(binding, request)
    if schema_version == 1:
        start = {
            key: value for key, value in start.items()
            if key not in {"wire_body", "body_digest", "budget_request_identity_hash"}
        }
        start["record_schema"] = "AQN-TEAM-ROLE-ATTEMPT-START/1"
        store.put_attempt_started_once(start)
    else:
        store.put_attempt_started_v2_once(start)

    cold_path = tmp_path / "staged" / f"team-start-v{schema_version}.sqlite3"
    _make_consolidated_copy(store.path, cold_path)
    inspected = TeamRecordStore.inspect_cold_copy(
        cold_path,
        expected_account_id=binding["account_id"],
        expected_profile_id=binding["profile_id"],
    )

    assert inspected.result == "PASS"
    assert dict(inspected.table_counts)["team_request_attempt_start_records"] == 1
    with sqlite3.connect(cold_path) as db:
        saved_payload = db.execute(
            "SELECT payload FROM team_request_attempt_start_records WHERE attempt_id=?",
            (start["attempt_id"],),
        ).fetchone()[0]
    assert saved_payload == store._json_payload(start)[0]


def _team_store_with_v3_attempt(tmp_path: Path, isolated_profile_lease_factory):
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _mimo_binding()
    store.put_binding(binding)
    request, _preflight = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v3(binding, request)
    assert start["wire_body"]["thinking"] == {"type": "disabled"}
    assert store.put_attempt_started_v3_once(start)
    return store, binding, start


def test_team_cold_copy_revalidates_start3_effective_options(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    store, binding, start = _team_store_with_v3_attempt(tmp_path, isolated_profile_lease_factory)
    cold_path = tmp_path / "staged" / "team-start-v3.sqlite3"
    _make_consolidated_copy(store.path, cold_path)

    inspected = TeamRecordStore.inspect_cold_copy(
        cold_path,
        expected_account_id=binding["account_id"],
        expected_profile_id=binding["profile_id"],
    )

    assert inspected.result == "PASS"
    assert dict(inspected.table_counts)["team_request_attempt_start_records"] == 1
    with sqlite3.connect(cold_path) as db:
        saved_payload = db.execute(
            "SELECT payload FROM team_request_attempt_start_records WHERE attempt_id=?",
            (start["attempt_id"],),
        ).fetchone()[0]
    assert json.loads(saved_payload) == start


def test_team_cold_copy_rejects_rehashed_start3_effective_option_drift(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    store, binding, start = _team_store_with_v3_attempt(tmp_path, isolated_profile_lease_factory)
    cold_path = tmp_path / "staged" / "team-start-v3-tampered.sqlite3"
    _make_consolidated_copy(store.path, cold_path)
    with closing(sqlite3.connect(cold_path)) as db:
        row = db.execute(
            "SELECT payload FROM team_request_attempt_start_records WHERE attempt_id=?",
            (start["attempt_id"],),
        ).fetchone()
        payload = json.loads(row[0])
    payload["wire_body"]["thinking"] = {"type": "enabled"}
    wire_bytes = json.dumps(
        payload["wire_body"], ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    payload["body_digest"] = hashlib.sha256(wire_bytes).hexdigest()
    _rewrite_cold_start_record(cold_path, start["attempt_id"], payload)

    with pytest.raises(ValueError, match="TEAM_REQUEST_ATTEMPT_OPTIONS_MISMATCH"):
        TeamRecordStore.inspect_cold_copy(
            cold_path,
            expected_account_id=binding["account_id"],
            expected_profile_id=binding["profile_id"],
        )


def test_team_cold_copy_rejects_v2_fields_claiming_start1_schema(
    tmp_path: Path, *, isolated_profile_lease_factory,
) -> None:
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    binding = _binding(run_id="TEAMRUN2-schema-shape-mismatch")
    store.put_binding(binding)
    request, _preflight = _request_and_preflight(binding)
    store.put_request(request)
    start = _start_v2(binding, request)
    assert store.put_attempt_started_v2_once(start)
    cold_path = tmp_path / "staged" / "team-start-schema-mismatch.sqlite3"
    _make_consolidated_copy(store.path, cold_path)
    payload = {**start, "record_schema": "AQN-TEAM-ROLE-ATTEMPT-START/1"}
    _rewrite_cold_start_record(cold_path, start["attempt_id"], payload)

    with pytest.raises(ValueError, match="PROFILE_BACKUP_TEAM_ATTEMPT_START_REFERENCE_INVALID"):
        TeamRecordStore.inspect_cold_copy(
            cold_path,
            expected_account_id=binding["account_id"],
            expected_profile_id=binding["profile_id"],
        )
