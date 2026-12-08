from __future__ import annotations

import inspect
import json
import sqlite3
from pathlib import Path

import pytest

from aq_next.execution import daily_nav_snapshot, risk_event_stream, risk_policy_store, round_quota_ledger
from aq_next.paper_session import verify_profile_backup_connection_v2 as _session_v2
from aq_next.persistence import profile_backup
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from test_paper_session_backup_v2 import _session_db
from test_profile_backup import _write_profile
from test_sqlite_schema_owner_verifier import RISK_CORE_ID, _build_db

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


_MANIFEST_FIELDS = {
    "schema", "status", "backup_id", "captured_at_utc", "inventory_contract_id",
    "source", "cut", "objects", "references", "excluded", "unclassified", "issues",
}


def _backup_connection(source: sqlite3.Connection, path: Path) -> None:
    target = sqlite3.connect(path)
    try:
        source.backup(target)
    finally:
        target.close()
        source.close()


def _controlled_profile(tmp_path: Path, *, with_owner_databases: bool) -> tuple[Path, ProfileLease, Path]:
    root = tmp_path / "profile"
    root.mkdir()
    lease = _lease_support.at(root)
    _write_profile(root)
    PaperLedgerStore(root / "paper.sqlite3", profile_lease=_lease_support.for_path(root / 'paper.sqlite3'), policies={}, calendars={}).initialize(
        "controlled-account@1", "100000.00", origin="SYNTHETIC"
    )
    if with_owner_databases:
        _backup_connection(_session_db(frozen=False), root / "paper-session.sqlite3")
        _backup_connection(_build_db(RISK_CORE_ID, frozen=False), root / "paper-risk.sqlite3")
    destination = tmp_path / "bundles"
    destination.mkdir()
    return root, lease, destination


def _manifest(receipt) -> tuple[Path, dict]:
    bundle = Path(receipt.bundle_path)
    return bundle, json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))


def _target_record(manifest: dict, relative: str) -> dict:
    row = next(item for item in manifest["objects"] if item["relative_path"] == relative)
    assert len(row["validator_results"]) == 1
    return row["validator_results"][0]


def test_v2_capture_and_cold_verify_keep_nested_owner_results_and_open_scope(tmp_path):
    _root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=True)
    try:
        receipt = profile_backup.capture_profile_backup_v2(
            profile_lease=lease, destination_parent=destination
        )
        bundle, body = _manifest(receipt)
        assert set(body) == _MANIFEST_FIELDS
        assert body["schema"] == profile_backup.MANIFEST_SCHEMA_V2
        assert body["status"] == "INCOMPLETE"
        assert receipt.status == "INCOMPLETE"

        session = _target_record(body, "paper-session.sqlite3")
        assert set(session) == {"validator_id", "result", "detail_code", "facts"}
        assert session["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/2"
        assert session["facts"]["sqlite_quick_check"] == {
            "validator_id": "SQLite.quick_check/2", "result": "PASS", "detail_code": None,
            "facts": {"rows_observed": 1, "bounded_read_complete": True, "single_ok_row": True},
        }
        session_owner = session["facts"]["owner_validation"]
        assert set(session_owner) == {"validator_id", "result", "detail_code", "facts"}
        assert session_owner["validator_id"] == "PaperSessionStore.backup/2"
        assert set(session_owner["facts"]) == {
            "schema", "row_facts", "database_scope_result", "database_scope_detail_code",
        }
        assert session_owner["facts"]["row_facts"]["result"] == "PASS"
        assert session["facts"]["peer_owner_results"] == []

        risk = _target_record(body, "paper-risk.sqlite3")
        risk_owner = risk["facts"]["owner_validation"]
        assert risk_owner["validator_id"] == "RiskLockStore.backup/2"
        assert risk_owner["facts"]["schema"]["result"] == "PASS"
        assert risk_owner["facts"]["row_facts"]["result"] == "PASS"
        assert risk_owner["facts"]["database_scope_result"] == "UNVERIFIED"
        assert [entry["owner_id"] for entry in risk["facts"]["peer_owner_results"]] == [
            "RiskPolicyStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger",
        ]
        assert risk["result"] == "UNVERIFIED"

        session_object = next(item for item in body["objects"] if item["relative_path"] == "paper-session.sqlite3")
        cold_dispatches = profile_backup._cold_object_validators(
            "paper-session.sqlite3", bundle / "paper-session.sqlite3", session_object,
            {}, body["source"], profile_backup._Deadline(5.0), profile_backup.MANIFEST_SCHEMA_V2,
        )
        assert len(cold_dispatches) == 1
        assert cold_dispatches[0]["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/2"
        assert cold_dispatches[0]["facts"]["owner_validation"]["facts"]["row_facts"]["result"] == "PASS"

        cold = profile_backup.verify_profile_backup(
            bundle, expected_manifest_sha256=receipt.manifest_sha256
        )
        assert cold.status == "INCOMPLETE"
        assert cold.authenticity == "HASH_MATCH_ONLY"
        assert cold.restore_eligible is False
        assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" not in cold.issues
        assert "PROFILE_BACKUP_OBJECT_CLASS_INVALID" not in cold.issues
        assert "PROFILE_BACKUP_VALIDATION_PROFILEBACKUPERROR" not in cold.issues
    finally:
        lease.close()


def test_v2_absent_session_keeps_inventory_disposition_without_fake_refs(tmp_path):
    _root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=False)
    try:
        receipt = profile_backup.capture_profile_backup_v2(
            profile_lease=lease, destination_parent=destination
        )
        _bundle, body = _manifest(receipt)
        assert not any(item["relative_path"] == "paper-session.sqlite3" for item in body["objects"])
        assert not any(item.get("validator_id") == "session-cross-reference/2" for item in body["references"])
        assert any(
            item.get("relation") == "missing-store-disposition"
            and item.get("source_object") == "profile-namespace"
            for item in body["references"]
        )
    finally:
        lease.close()


def test_v2_copied_session_with_unverified_gate_emits_three_unknown_refs(tmp_path):
    schema = {
        "validator_id": "SQLiteOwnerSchema/1",
        "schema_id": "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1",
        "result": "PASS", "detail_code": "SQLITE_SCHEMA_MATCH", "facts": {},
    }
    row_facts = {
        "result": "UNVERIFIED", "detail_code": "SQLITE_SCHEMA_READ_FAILED",
        "facts": {"account_id": "forged-account", "profile_binding": "f" * 64,
                  "configuration_digest": "e" * 64},
    }
    owner = {
        "validator_id": "PaperSessionStore.backup/2", "result": "UNVERIFIED",
        "detail_code": "SQLITE_SCHEMA_READ_FAILED",
        "facts": {"schema": schema, "row_facts": row_facts,
                  "database_scope_result": "PASS", "database_scope_detail_code": None},
    }
    dispatch = {
        "validator_id": "ProfileBackup.sqlite_owner_dispatch/2", "result": "UNVERIFIED",
        "detail_code": "SQLITE_SCHEMA_READ_FAILED",
        "facts": {"sqlite_quick_check": {
            "validator_id": "SQLite.quick_check/2", "result": "PASS", "detail_code": None,
            "facts": {"rows_observed": 1, "bounded_read_complete": True, "single_ok_row": True},
        }, "owner_validation": owner, "peer_owner_results": []},
    }
    session = {
        "relative_path": "paper-session.sqlite3", "capture_method": "SQLITE_BACKUP_API",
        "artifact_bytes": 1, "artifact_sha256": "a" * 64, "validator_results": [dispatch],
    }
    issues: list[str] = []
    references = profile_backup._validate_cross_references(
        {}, [session], issues, profile_backup.MANIFEST_SCHEMA_V2
    )
    session_refs = [item for item in references if item["validator_id"] == "session-cross-reference/2"]
    assert len(session_refs) == 3
    assert {item["result"] for item in session_refs} == {"UNVERIFIED"}
    assert all(item["compared"] == {} for item in session_refs)
    assert {item["relation"] for item in session_refs} == {
        "session.account_id=source.account_id",
        "session.profile_binding=source.profile_binding",
        "session.configuration_digest=source.configuration_digest",
    }


class _Cursor:
    def __init__(self, rows=None, *, error: Exception | None = None):
        self.rows = list(rows or [])
        self.error = error
        self.fetchmany_calls: list[int] = []

    def fetchmany(self, size):
        self.fetchmany_calls.append(size)
        if self.error:
            raise self.error
        return self.rows[:size]

    def fetchall(self):
        pytest.fail("the /2 quick-check path must not fetch an unbounded result")


class _ReadOnlyFakeConnection:
    def __init__(self, rows=None, *, execute_error: Exception | None = None, fetch_error: Exception | None = None):
        self.cursor = _Cursor(rows, error=fetch_error)
        self.execute_error = execute_error
        self.statements: list[str] = []
        self.closed = False
        self.commits = 0

    def execute(self, sql):
        self.statements.append(sql)
        if sql == "BEGIN":
            return self.cursor
        if sql == "PRAGMA quick_check":
            if self.execute_error:
                raise self.execute_error
            return self.cursor
        pytest.fail(f"unexpected query before quick-check gate: {sql}")

    def commit(self):
        self.commits += 1

    def close(self):
        self.closed = True


@pytest.mark.parametrize(
    ("rows", "expected_count", "complete"),
    [([], 0, True), ([ ("not ok",) ], 1, True), ([("ok",), ("second",)], 2, False)],
)
def test_v2_nonpassing_completed_quick_check_stops_before_owner_or_peers(
    tmp_path, monkeypatch, rows, expected_count, complete
):
    fake = _ReadOnlyFakeConnection(rows)
    monkeypatch.setattr(profile_backup, "_readonly_database", lambda *_args, **_kwargs: fake)
    monkeypatch.setattr(
        "aq_next.paper_session.verify_profile_backup_connection_v2",
        lambda _db: pytest.fail("owner helper ran after quick-check failed"),
    )

    record, state = profile_backup._validate_sqlite_owner_dispatch_v2(
        "paper-session.sqlite3", tmp_path / "ignored.sqlite3", profile_backup._Deadline(3.0)
    )
    quick = record["facts"]["sqlite_quick_check"]
    assert (record["result"], record["detail_code"]) == (
        "FAIL", "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
    )
    assert quick["facts"] == {
        "rows_observed": expected_count,
        "bounded_read_complete": complete,
        "single_ok_row": False,
    }
    assert fake.cursor.fetchmany_calls == [2]
    assert fake.statements == ["BEGIN", "PRAGMA quick_check"]
    assert record["facts"]["owner_validation"] is None
    assert record["facts"]["peer_owner_results"] == []
    assert state is None


@pytest.mark.parametrize("failure", ["open", "execute", "fetch"])
def test_v2_quick_check_read_failures_have_no_invented_rows_and_stop(failure, tmp_path, monkeypatch):
    fake = _ReadOnlyFakeConnection(
        [("ok",)],
        execute_error=sqlite3.OperationalError("private execute text") if failure == "execute" else None,
        fetch_error=sqlite3.OperationalError("private fetch text") if failure == "fetch" else None,
    )
    if failure == "open":
        monkeypatch.setattr(
            profile_backup, "_readonly_database",
            lambda *_args, **_kwargs: (_ for _ in ()).throw(sqlite3.OperationalError("private open text")),
        )
    else:
        monkeypatch.setattr(profile_backup, "_readonly_database", lambda *_args, **_kwargs: fake)
    monkeypatch.setattr(
        "aq_next.paper_session.verify_profile_backup_connection_v2",
        lambda _db: pytest.fail("owner helper ran after quick-check read failure"),
    )

    record, state = profile_backup._validate_sqlite_owner_dispatch_v2(
        "paper-session.sqlite3", tmp_path / "ignored.sqlite3", profile_backup._Deadline(3.0)
    )
    assert (record["result"], record["detail_code"]) == (
        "UNVERIFIED", "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    )
    assert record["facts"]["sqlite_quick_check"]["facts"] == {
        "rows_observed": None, "bounded_read_complete": False, "single_ok_row": False,
    }
    assert record["facts"]["owner_validation"] is None
    assert record["facts"]["peer_owner_results"] == []
    if failure != "open":
        assert fake.cursor.fetchmany_calls == ([] if failure == "execute" else [2])
    assert state is None


def test_v2_peer_read_error_is_normalized_and_stops_at_called_prefix(tmp_path, monkeypatch):
    db = _build_db(RISK_CORE_ID, frozen=False)
    path = tmp_path / "risk.sqlite3"
    _backup_connection(db, path)
    called: list[str] = []

    def read_error(_db):
        called.append("RiskPolicyStore")
        raise sqlite3.OperationalError("private peer read detail")

    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection", read_error)
    monkeypatch.setattr(
        risk_event_stream, "verify_profile_backup_connection",
        lambda _db: pytest.fail("peer after a read error was called"),
    )
    monkeypatch.setattr(
        daily_nav_snapshot, "verify_profile_backup_connection",
        lambda _db: pytest.fail("peer after a read error was called"),
    )
    monkeypatch.setattr(
        round_quota_ledger, "verify_profile_backup_connection",
        lambda _db: pytest.fail("peer after a read error was called"),
    )

    record, _state = profile_backup._validate_sqlite_owner_dispatch_v2(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0)
    )
    assert called == ["RiskPolicyStore"]
    assert record["result"] == "UNVERIFIED"
    assert record["facts"]["peer_owner_results"] == [{
        "owner_id": "RiskPolicyStore",
        "validation": {
            "validator_id": "RiskPolicyStore.read+recent_audit/1",
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED",
            "facts": {},
        },
    }]
    assert "private peer read detail" not in json.dumps(record)


def test_v2_returned_peer_fail_is_preserved_and_takes_precedence_over_unknown(tmp_path, monkeypatch):
    db = _build_db(RISK_CORE_ID, frozen=False)
    path = tmp_path / "risk.sqlite3"
    _backup_connection(db, path)
    raw_results = [
        {"validator_id": validator_id, "result": result, "detail_code": detail, "facts": {"observed": index}}
        for index, (owner_id, validator_id, _module) in enumerate(profile_backup._RISK_PEER_SPECS)
        for result, detail in [(
            ("FAIL", "PROFILE_BACKUP_RISK_POLICY_SCHEMA_INVALID")
            if index == 0 else ("UNVERIFIED", "PROFILE_BACKUP_LAZY_STORE_UNPROVEN")
        )]
    ]
    modules = (risk_policy_store, risk_event_stream, daily_nav_snapshot, round_quota_ledger)
    for module, raw in zip(modules, raw_results):
        monkeypatch.setattr(module, "verify_profile_backup_connection", lambda _db, value=raw: value)

    record, _state = profile_backup._validate_sqlite_owner_dispatch_v2(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0)
    )
    assert record["result"] == "FAIL"
    assert record["detail_code"] == "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
    assert record["facts"]["peer_owner_results"] == [
        {"owner_id": spec[0], "validation": raw}
        for spec, raw in zip(profile_backup._RISK_PEER_SPECS, raw_results)
    ]


def test_v2_rejects_unknown_manifest_schema_and_malformed_nested_wrapper(tmp_path):
    _root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=True)
    try:
        receipt = profile_backup.capture_profile_backup_v2(
            profile_lease=lease, destination_parent=destination
        )
        bundle, body = _manifest(receipt)
        body["schema"] = "AQN-PROFILE-BACKUP-MANIFEST/99"
        (bundle / "manifest.json").write_text(json.dumps(body), encoding="utf-8")
        with pytest.raises(profile_backup.ProfileBackupError, match="PROFILE_BACKUP_MANIFEST_INVALID"):
            profile_backup.verify_profile_backup(bundle)

        receipt = profile_backup.capture_profile_backup_v2(
            profile_lease=lease, destination_parent=destination
        )
        bundle, body = _manifest(receipt)
        session = next(item for item in body["objects"] if item["relative_path"] == "paper-session.sqlite3")
        session["validator_results"][0]["facts"]["sqlite_quick_check"]["facts"]["rows_observed"] = 3
        (bundle / "manifest.json").write_text(json.dumps(body), encoding="utf-8")
        with pytest.raises(profile_backup.ProfileBackupError, match="PROFILE_BACKUP_MANIFEST_INVALID"):
            profile_backup.verify_profile_backup(bundle)
    finally:
        lease.close()


def test_public_api_signatures_keep_v1_and_add_only_explicit_v2():
    v1 = inspect.signature(profile_backup.capture_profile_backup)
    v2 = inspect.signature(profile_backup.capture_profile_backup_v2)
    verify = inspect.signature(profile_backup.verify_profile_backup)
    assert list(v1.parameters) == ["profile_lease", "destination_parent", "timeout_seconds"]
    assert list(v2.parameters) == list(v1.parameters)
    assert list(verify.parameters) == ["bundle_dir", "expected_manifest_sha256"]
    assert all(parameter.kind is inspect.Parameter.KEYWORD_ONLY for parameter in v1.parameters.values())
    assert all(parameter.kind is inspect.Parameter.KEYWORD_ONLY for parameter in v2.parameters.values())
    assert verify.parameters["bundle_dir"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert verify.parameters["expected_manifest_sha256"].kind is inspect.Parameter.KEYWORD_ONLY
    assert profile_backup.MANIFEST_SCHEMA == "AQN-PROFILE-BACKUP-MANIFEST/1"
    assert profile_backup.MANIFEST_SCHEMA_V2 == "AQN-PROFILE-BACKUP-MANIFEST/2"
    assert "capture_profile_backup_v2" in profile_backup.__all__
    assert _session_v2.__name__ == "verify_profile_backup_connection_v2"
