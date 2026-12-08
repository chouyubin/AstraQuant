from __future__ import annotations

import ast
from datetime import datetime, timedelta, timezone
import hashlib
import inspect
import json
from pathlib import Path
import sqlite3
import textwrap
import time
import uuid

import pytest

from aq_next.data.snapshots import SCHEMA_VERSION, SnapshotStore
from aq_next.persistence.import_views import ImportViewIndex, _IMPORT_VIEWS_SCHEMA_DDL, view_id
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence import profile_backup
from aq_next.persistence.profile_backup import (
    MANIFEST_SCHEMA_V5,
    ProfileBackupError,
    capture_profile_backup,
    capture_profile_backup_v2,
    capture_profile_backup_v3,
    capture_profile_backup_v4,
    capture_profile_backup_v5,
    verify_profile_backup,
)
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_session_backup_v2 import _session_db
from test_profile_backup_owner_dispatch_v4 import _closed_risk_db


CUTOFF = datetime.fromisoformat("2026-10-01T16:00:00+08:00")
LEGACY_GOLDEN_SHA256 = {
    "1": "5ea509e8ba4da5494b19845b5d8c7242c1bf327f7d911c243462fc3f1f972202",
    "2": "6279ae1ec4f2f2aedcecf7e05a0ba3b5725e1b367919925357f24fd5ca2eb70c",
    "3": "ef282a10d66e9684559716bc74f079827db516bd1d2f490e52833b82650912f3",
    "4": "b2dcb1de260257104b90d4f830397b94afc1699f9a9786b02d6646477bf5ebbc",
}


@pytest.fixture
def isolated_profile(tmp_path):
    root = tmp_path / "profile"
    root.mkdir()
    lease = ProfileLease.acquire(str(root))
    PaperLedgerStore(
        root / "paper.sqlite3", profile_lease=lease, policies={}, calendars={},
    ).initialize("controlled-account@1", "100000.00", origin="SYNTHETIC")
    try:
        yield root, lease
    finally:
        lease.close()


def _snapshot_bytes(
    *, revision_id="controlled-revision-1", supersedes=None,
    snapshot_id="controlled-snapshot-1", snapshot_at="2026-10-01T15:00:00+08:00",
):
    body = {
        "schema": SCHEMA_VERSION,
        "snapshot_id": snapshot_id,
        "revision_id": revision_id,
        "supersedes": supersedes,
        "snapshot_at": snapshot_at,
        "timezone": "Asia/Shanghai",
        "source": {"provider_id": "controlled-snapshot-fixture"},
        "instruments": [{
            "instrument_id": "CN.SH.600519",
            "symbol": "600519.SH",
            "name": "Controlled Fixture",
            "exchange": "SSE",
        }],
        "calendar": [],
        "prices": {"raw": [], "research_adjusted": []},
        "financials": [],
        "event_responses": [],
    }
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _write_raw_content(root: Path, raw: bytes) -> str:
    content_hash = hashlib.sha256(raw).hexdigest()
    path = root / "imports" / f"{content_hash}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(raw)
    return content_hash


def _index(root: Path, lease: ProfileLease) -> ImportViewIndex:
    return ImportViewIndex(root / "import_views.sqlite3", profile_lease=lease)


def _install_dispatch_fixture_stores(root: Path) -> None:
    session = _session_db(frozen=False)
    try:
        with sqlite3.connect(root / "paper-session.sqlite3") as target:
            session.backup(target)
    finally:
        session.close()
    _closed_risk_db(root / "paper-risk.sqlite3")


def _capture(root: Path, lease: ProfileLease, tmp_path: Path):
    destination = tmp_path / "bundles"
    destination.mkdir(exist_ok=True)
    receipt = capture_profile_backup_v5(
        profile_lease=lease, destination_parent=destination,
    )
    assert receipt.manifest_installed, receipt.issues
    return receipt


def _manifest(path: str | Path) -> dict:
    return json.loads((Path(path) / "manifest.json").read_text(encoding="utf-8"))


def _object(body: dict, relative_path: str) -> dict:
    return next(item for item in body["objects"] if item["relative_path"] == relative_path)


def _view_refs(body: dict) -> list[dict]:
    return [item for item in body["references"]
            if item.get("validator_id") == "import-view-snapshot-content-reference/1"]


def test_v5_capture_and_cold_verify_recompute_copied_view_content_link(isolated_profile, tmp_path):
    root, lease = isolated_profile
    cutoff = CUTOFF
    raw = _snapshot_bytes()
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        raw, knowledge_cutoff=cutoff,
    )
    view = _index(root, lease).record(snapshot.content_hash, cutoff.isoformat())

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    assert body["schema"] == MANIFEST_SCHEMA_V5
    assert body["status"] == "INCOMPLETE"

    content = _object(body, f"imports/{snapshot.content_hash}.json")
    content_validation = next(
        item for item in content["validator_results"]
        if item["validator_id"] == "SnapshotStore.revision_reference/2"
    )
    assert content_validation == {
        "validator_id": "SnapshotStore.revision_reference/2",
        "result": "PASS",
        "detail_code": None,
        "facts": {
            "content_sha256": snapshot.content_hash,
            "snapshot_id": snapshot.snapshot_id,
            "revision_id": snapshot.revision_id,
            "supersedes": None,
            "revision_graph_sha256": content_validation["facts"]["revision_graph_sha256"],
        },
    }

    index_validation = next(
        item for item in _object(body, "import_views.sqlite3")["validator_results"]
        if item["validator_id"] == "ProfileBackup.import_view_snapshot_closure/1"
    )
    assert index_validation["result"] == "PASS"
    assert index_validation["facts"]["owner_local_result"] == "UNVERIFIED"
    assert index_validation["facts"]["schema_result"] == "PASS"
    assert index_validation["facts"]["index_row_result"] == "PASS"
    assert index_validation["facts"]["index_row_count"] == 1
    assert index_validation["facts"]["matched_view_count"] == 1
    assert index_validation["facts"]["distinct_referenced_content_count"] == 1
    assert index_validation["facts"]["references_sha256"] == hashlib.sha256(
        profile_backup._canonical(_view_refs(body))
    ).hexdigest()

    references = _view_refs(body)
    assert len(references) == 1
    assert references[0] == {
        "source_object": "import_views.sqlite3",
        "target_object": f"imports/{snapshot.content_hash}.json",
        "relation": f"ImportViewIndex.view_id={view} references SnapshotStore.content_hash+cutoff/1",
        "compared": {
            "view_id": view,
            "content_hash": snapshot.content_hash,
            "cutoff": cutoff.isoformat(),
            "content_sha256": snapshot.content_hash,
            "snapshot_id": snapshot.snapshot_id,
            "revision_id": snapshot.revision_id,
            "supersedes": None,
        },
        "validator_id": "import-view-snapshot-content-reference/1",
        "result": "MATCH",
    }
    assert body["source"]["profile_binding_sha256"] is None
    assert "PROFILE_BACKUP_ENTRY_CLOSURE_NOT_QUALIFIED" in body["issues"]

    cold = verify_profile_backup(
        receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "INCOMPLETE"
    assert cold.authenticity == "HASH_MATCH_ONLY"
    assert cold.restore_eligible is False
    assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" not in cold.issues


def test_v5_same_content_hash_has_separate_cutoff_references(isolated_profile, tmp_path):
    root, lease = isolated_profile
    raw = _snapshot_bytes()
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        raw, knowledge_cutoff=CUTOFF,
    )
    index = _index(root, lease)
    first = index.record(snapshot.content_hash, CUTOFF.isoformat())
    second_cutoff = datetime.fromisoformat("2026-10-01T16:05:00+08:00")
    second = index.record(snapshot.content_hash, second_cutoff.isoformat())
    assert first != second

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    refs = _view_refs(body)
    assert [item["compared"]["view_id"] for item in refs] == sorted((first, second))
    assert {item["compared"]["cutoff"] for item in refs} == {
        CUTOFF.isoformat(), second_cutoff.isoformat(),
    }
    assert all(item["result"] == "MATCH" for item in refs)
    closure = next(
        item for item in _object(body, "import_views.sqlite3")["validator_results"]
        if item["validator_id"] == "ProfileBackup.import_view_snapshot_closure/1"
    )
    assert closure["facts"]["index_row_count"] == 2
    assert closure["facts"]["matched_view_count"] == 2
    assert closure["facts"]["distinct_referenced_content_count"] == 1


def test_v5_missing_referenced_content_is_mismatch_and_cold_fail(isolated_profile, tmp_path):
    root, lease = isolated_profile
    raw = _snapshot_bytes()
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        raw, knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    (root / "imports" / f"{snapshot.content_hash}.json").unlink()

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    refs = _view_refs(body)
    assert len(refs) == 1
    assert refs[0]["result"] == "MISMATCH"
    assert refs[0]["compared"]["content_sha256"] is None
    assert "PROFILE_BACKUP_IMPORT_CONTENT_MISSING" in body["issues"]
    cold = verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256)
    assert cold.status == "FAIL"
    assert "PROFILE_BACKUP_IMPORT_CONTENT_MISSING" in cold.issues
    assert cold.restore_eligible is False


def test_v5_rejects_open_revision_graph(isolated_profile, tmp_path):
    root, lease = isolated_profile
    # A valid SnapshotStore lock DB is created first. The second raw file is a
    # synthetic adversarial item; it was never imported from a real source.
    baseline = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    raw = _snapshot_bytes(revision_id="controlled-revision-orphan", supersedes="missing-parent")
    orphan_hash = _write_raw_content(root, raw)
    _index(root, lease).record(orphan_hash, CUTOFF.isoformat())

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    orphan_validation = next(
        item for item in _object(body, f"imports/{orphan_hash}.json")["validator_results"]
        if item["validator_id"] == "SnapshotStore.revision_reference/2"
    )
    assert orphan_validation["result"] == "FAIL"
    assert orphan_validation["detail_code"] == "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"
    assert "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID" in body["issues"]
    assert baseline.revision_id == "controlled-revision-1"


@pytest.mark.parametrize(
    "contents",
    [
        (
            _snapshot_bytes(revision_id="controlled-duplicate"),
            _snapshot_bytes(revision_id="controlled-duplicate", snapshot_at="2026-10-01T15:00:01+08:00"),
        ),
        (
            _snapshot_bytes(snapshot_id="controlled-history-a", revision_id="controlled-a"),
            _snapshot_bytes(snapshot_id="controlled-history-b", revision_id="controlled-b", supersedes="controlled-a"),
        ),
        (
            _snapshot_bytes(revision_id="controlled-cycle-a", supersedes="controlled-cycle-b"),
            _snapshot_bytes(revision_id="controlled-cycle-b", supersedes="controlled-cycle-a", snapshot_at="2026-10-01T15:00:01+08:00"),
        ),
    ],
    ids=("duplicate-revision", "cross-history", "cycle"),
)
def test_v5_rejects_invalid_revision_graph_shapes(isolated_profile, tmp_path, contents):
    root, lease = isolated_profile
    hashes = [_write_raw_content(root, raw) for raw in contents]
    index = _index(root, lease)
    for content_hash in hashes:
        index.record(content_hash, CUTOFF.isoformat())

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    assert "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID" in body["issues"]
    for content_hash in hashes:
        validation = next(
            item for item in _object(body, f"imports/{content_hash}.json")["validator_results"]
            if item["validator_id"] == "SnapshotStore.revision_reference/2"
        )
        assert validation["result"] == "FAIL"
        assert validation["detail_code"] == "PROFILE_BACKUP_IMPORT_REVISION_GRAPH_INVALID"


def test_v5_invalid_index_row_has_stable_failure(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    view = _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    with sqlite3.connect(root / "import_views.sqlite3") as db:
        db.execute("UPDATE import_views SET cutoff=? WHERE view_id=?", ("not-a-cutoff", view))

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    closure = next(
        item for item in _object(body, "import_views.sqlite3")["validator_results"]
        if item["validator_id"] == "ProfileBackup.import_view_snapshot_closure/1"
    )
    assert closure["result"] == "FAIL"
    assert closure["detail_code"] == "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"
    assert "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID" in body["issues"]


def test_v5_unsupported_index_schema_has_stable_failure(isolated_profile, tmp_path):
    root, lease = isolated_profile
    index = _index(root, lease)
    index.record(hashlib.sha256(b"synthetic missing content").hexdigest(), CUTOFF.isoformat())
    with sqlite3.connect(root / "import_views.sqlite3") as db:
        db.execute("DROP TABLE import_views")
        db.execute("CREATE TABLE alien_index(value TEXT NOT NULL)")

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    closure = next(
        item for item in _object(body, "import_views.sqlite3")["validator_results"]
        if item["validator_id"] == "ProfileBackup.import_view_snapshot_closure/1"
    )
    assert closure["result"] == "FAIL"
    assert closure["detail_code"] == "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"
    assert "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID" in body["issues"]


def test_v5_cutoff_must_round_trip_exactly(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    index = _index(root, lease)
    original = index.record(snapshot.content_hash, CUTOFF.isoformat())
    noncanonical_cutoff = "2026-10-01 16:00:00+08:00"
    changed = view_id(snapshot.content_hash, noncanonical_cutoff)
    with sqlite3.connect(root / "import_views.sqlite3") as db:
        db.execute(
            "UPDATE import_views SET view_id=?,cutoff=? WHERE view_id=?",
            (changed, noncanonical_cutoff, original),
        )

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    reference = _view_refs(body)[0]
    assert reference["result"] == "MISMATCH"
    assert reference["compared"]["cutoff"] == noncanonical_cutoff
    assert "PROFILE_BACKUP_IMPORT_VIEW_CUTOFF_MISMATCH" in body["issues"]


def test_v5_corrupt_content_bytes_do_not_match_content_address(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    (root / "imports" / f"{snapshot.content_hash}.json").write_bytes(b"{}\n")

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    validation = next(
        item for item in _object(body, f"imports/{snapshot.content_hash}.json")["validator_results"]
        if item["validator_id"] == "SnapshotStore.revision_reference/2"
    )
    assert validation["result"] == "FAIL"
    assert validation["detail_code"] == "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH"
    assert "PROFILE_BACKUP_IMPORT_CONTENT_HASH_MISMATCH" in body["issues"]


def test_v5_invalid_payload_under_indexed_cutoff_is_not_matched(isolated_profile, tmp_path):
    root, lease = isolated_profile
    invalid = b'{"not":"a SnapshotStore payload"}'
    content_hash = _write_raw_content(root, invalid)
    _index(root, lease).record(content_hash, CUTOFF.isoformat())

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    reference = _view_refs(body)[0]
    assert reference["result"] == "MISMATCH"
    assert "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID" in body["issues"]


def test_v5_empty_initialized_index_is_distinct_from_missing_store(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    with sqlite3.connect(root / "import_views.sqlite3") as db:
        db.execute("DELETE FROM import_views")

    receipt = _capture(root, lease, tmp_path)
    body = _manifest(receipt.bundle_path)
    closure = next(
        item for item in _object(body, "import_views.sqlite3")["validator_results"]
        if item["validator_id"] == "ProfileBackup.import_view_snapshot_closure/1"
    )
    assert closure["result"] == "PASS"
    assert closure["facts"]["index_row_count"] == 0
    assert closure["facts"]["matched_view_count"] == 0
    assert closure["facts"]["unreferenced_content_count"] == 1
    assert _object(body, f"imports/{snapshot.content_hash}.json")["artifact_sha256"] == snapshot.content_hash


def test_v5_uninitialized_index_does_not_claim_empty_or_not_initialized(isolated_profile, tmp_path):
    _root, lease = isolated_profile
    # No ImportViewIndex or SnapshotStore was initialized in this profile.
    destination = tmp_path / "second-bundles"
    destination.mkdir()
    receipt = capture_profile_backup_v5(
        profile_lease=lease, destination_parent=destination,
    )
    assert receipt.manifest_installed
    body = _manifest(receipt.bundle_path)
    assert not any(item.get("relative_path") == "import_views.sqlite3" for item in body["objects"])
    assert "PROFILE_BACKUP_STORE_STATE_UNVERIFIED" in body["issues"]
    assert any(
        item.get("validator_id") == "profile-lazy-store-state/1"
        and item.get("result") == "UNVERIFIED"
        for item in body["references"]
    )
    assert not any(item.get("result") == "MATCH" for item in _view_refs(body))


def test_v5_cold_verification_uses_only_copied_objects(isolated_profile, tmp_path, monkeypatch):
    root, lease = isolated_profile
    raw = _snapshot_bytes()
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        raw, knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    receipt = _capture(root, lease, tmp_path)
    monkeypatch.setattr(
        SnapshotStore, "__init__",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("cold verifier must not construct SnapshotStore")),
    )
    cold_before_source_removal = verify_profile_backup(
        receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256,
    )

    # These are temporary-profile test files only. Cold verification must not
    # need them after the captured bundle has been installed.
    for relative in (
        "import_views.sqlite3", "imports/.snapshot-store.sqlite3",
        f"imports/{snapshot.content_hash}.json", "paper.sqlite3",
    ):
        path = root / relative
        if path.exists():
            path.unlink()
    cold = verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256)
    assert cold.status == "INCOMPLETE"
    assert cold.restore_eligible is False
    assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" not in cold.issues
    assert cold == cold_before_source_removal


def test_v5_cold_verifier_rejects_manifest_self_reported_view_reference(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    receipt = _capture(root, lease, tmp_path)
    manifest_path = Path(receipt.bundle_path) / "manifest.json"
    body = json.loads(manifest_path.read_text(encoding="utf-8"))
    body["references"] = []
    raw = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    manifest_path.write_bytes(raw)

    cold = verify_profile_backup(
        receipt.bundle_path, expected_manifest_sha256=hashlib.sha256(raw).hexdigest(),
    )
    assert cold.status == "INCOMPLETE"
    assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" in cold.issues
    assert cold.restore_eligible is False


def test_v5_cold_verifier_ignores_tampered_validator_reference_and_status(isolated_profile, tmp_path):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    receipt = _capture(root, lease, tmp_path)
    manifest_path = Path(receipt.bundle_path) / "manifest.json"
    body = json.loads(manifest_path.read_text(encoding="utf-8"))
    body["status"] = "COMPLETE"
    body["issues"] = []
    body["references"] = []
    for item in body["objects"]:
        if item["relative_path"] in {
            "import_views.sqlite3", f"imports/{snapshot.content_hash}.json",
        }:
            item["validator_results"] = []
    raw = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    manifest_path.write_bytes(raw)

    cold = verify_profile_backup(
        receipt.bundle_path, expected_manifest_sha256=hashlib.sha256(raw).hexdigest(),
    )
    assert cold.status == "FAIL"
    assert cold.restore_eligible is False
    assert "PROFILE_BACKUP_COMPLETE_NOT_QUALIFIED" in cold.issues
    assert "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED" in cold.issues
    assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" in cold.issues


def test_v5_populated_session_risk_validators_match_v4_and_cold_rejects_tampering(
    isolated_profile, tmp_path,
):
    root, lease = isolated_profile
    _install_dispatch_fixture_stores(root)
    legacy_parent = tmp_path / "legacy-v4"
    v5_parent = tmp_path / "candidate-v5"
    legacy_parent.mkdir()
    v5_parent.mkdir()
    legacy = capture_profile_backup_v4(
        profile_lease=lease, destination_parent=legacy_parent,
    )
    candidate = capture_profile_backup_v5(
        profile_lease=lease, destination_parent=v5_parent,
    )
    assert legacy.manifest_installed and candidate.manifest_installed
    v4_body = _manifest(legacy.bundle_path)
    v5_body = _manifest(candidate.bundle_path)
    assert v4_body["schema"] == profile_backup.MANIFEST_SCHEMA_V4
    assert v5_body["schema"] == MANIFEST_SCHEMA_V5
    for relative in ("paper-session.sqlite3", "paper-risk.sqlite3"):
        v4_record = _object(v4_body, relative)
        v5_record = _object(v5_body, relative)
        assert v4_record["validator_results"] == v5_record["validator_results"]
    valid_cold = verify_profile_backup(
        candidate.bundle_path, expected_manifest_sha256=candidate.manifest_sha256,
    )
    assert valid_cold.status == "INCOMPLETE"
    assert "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED" not in valid_cold.issues
    risk = _object(v5_body, "paper-risk.sqlite3")
    assert risk["validator_results"][0]["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/4"
    risk["validator_results"][0]["facts"]["peer_owner_results"][1]["validation"]["facts"]["row_counts"]["risk_events"] += 1
    manifest_path = Path(candidate.bundle_path) / "manifest.json"
    tampered = profile_backup._canonical(v5_body) + b"\n"
    manifest_path.write_bytes(tampered)

    cold = verify_profile_backup(
        candidate.bundle_path, expected_manifest_sha256=hashlib.sha256(tampered).hexdigest(),
    )
    assert cold.status == "FAIL"
    assert "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED" in cold.issues
    assert cold.restore_eligible is False


def test_v5_copied_payload_file_symlink_rejected_before_reads(
    isolated_profile, tmp_path, monkeypatch,
):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    receipt = _capture(root, lease, tmp_path)
    bundle = Path(receipt.bundle_path)
    relative = f"imports/{snapshot.content_hash}.json"
    record = _object(_manifest(receipt.bundle_path), relative)
    path = bundle / relative
    original = path.read_bytes()
    outside = tmp_path / "outside.json"
    outside.write_bytes(original)
    path.unlink()
    try:
        path.symlink_to(outside)
    except OSError as exc:
        if getattr(exc, "winerror", None) == 1314:
            pytest.skip(
                "FILE_SYMLINK_PENDING_PLATFORM_VERIFICATION: this Windows host "
                "lacks the symbolic-link privilege; verify on a permitted host"
            )
        raise
    opened: list[Path] = []
    original_json_file = profile_backup._json_file

    def observe_json_file(target, deadline):
        opened.append(Path(target))
        return original_json_file(target, deadline)

    monkeypatch.setattr(profile_backup, "_json_file", observe_json_file)
    payload, error, size = profile_backup._v5_safe_copied_json(
        bundle, relative, record, profile_backup._Deadline(5.0),
    )
    assert (payload, error, size) == (None, "PROFILE_BACKUP_BUNDLE_UNSAFE", None)
    assert opened == []


def test_v5_copied_payload_casefold_alias_rejected_before_reads(
    isolated_profile, tmp_path, monkeypatch,
):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    receipt = _capture(root, lease, tmp_path)
    bundle = Path(receipt.bundle_path)
    relative = f"imports/{snapshot.content_hash}.json"
    record = _object(_manifest(receipt.bundle_path), relative)
    opened: list[Path] = []
    original_json_file = profile_backup._json_file

    def observe_json_file(target, deadline):
        opened.append(Path(target))
        return original_json_file(target, deadline)

    monkeypatch.setattr(profile_backup, "_json_file", observe_json_file)
    uppercase_relative = f"imports/{snapshot.content_hash.upper()}.json"
    payload, error, size = profile_backup._v5_safe_copied_json(
        bundle, uppercase_relative, record, profile_backup._Deadline(5.0),
    )
    assert (payload, error, size) == (None, "PROFILE_BACKUP_PATH_ESCAPE", None)
    assert opened == []



def _write_bounded_index_bundle(tmp_path: Path, row_count: int) -> tuple[Path, dict]:
    bundle = tmp_path / f"index-{row_count}"
    bundle.mkdir()
    index_path = bundle / "import_views.sqlite3"
    content_hash = hashlib.sha256(b"intentionally absent synthetic content").hexdigest()
    base = datetime(2026, 10, 1, tzinfo=timezone.utc)
    with sqlite3.connect(index_path) as db:
        db.execute(_IMPORT_VIEWS_SCHEMA_DDL)
        rows = []
        for offset in range(row_count):
            cutoff = (base + timedelta(seconds=offset)).isoformat()
            rows.append((view_id(content_hash, cutoff), content_hash, cutoff))
        db.executemany("INSERT INTO import_views VALUES(?,?,?)", rows)
    record = {
        "relative_path": "import_views.sqlite3",
        "class_id": "SQLITE_IMPORT_VIEWS",
        "format_id": "SQLITE",
        "capture_method": "SQLITE_BACKUP_API",
        "artifact_bytes": index_path.stat().st_size,
        "artifact_sha256": hashlib.sha256(index_path.read_bytes()).hexdigest(),
    }
    return bundle, record


@pytest.mark.parametrize("over_limit", [False, True], ids=("at-limit", "over-limit"))
def test_v5_import_view_owner_preflight_is_bounded_and_fails_closed(tmp_path, monkeypatch, over_limit):
    limit = profile_backup._V5_MAX_IMPORT_VIEW_ROWS
    count = limit + 1 if over_limit else limit
    bundle, record = _write_bounded_index_bundle(tmp_path, count)
    import aq_next.persistence.import_views as owner_module
    original_owner = owner_module.verify_profile_backup_connection
    calls = 0

    def observe_owner(db):
        nonlocal calls
        calls += 1
        return original_owner(db)

    monkeypatch.setattr(owner_module, "verify_profile_backup_connection", observe_owner)
    closure = profile_backup._v5_build_import_view_closure(
        bundle, [record], profile_backup._Deadline(20.0),
    )
    validation = closure["index_validation"]
    assert validation is not None
    if over_limit:
        assert calls == 0
        assert validation["result"] == "UNVERIFIED"
        assert validation["detail_code"] == "PROFILE_BACKUP_IMPORT_VIEW_RESOURCE_LIMIT"
        assert validation["facts"]["schema_result"] == "UNVERIFIED"
        assert validation["facts"]["index_row_result"] == "UNVERIFIED"
        assert validation["facts"]["references_sha256"] is None
        assert closure["references"] == []
    else:
        assert calls == 1
        assert validation["facts"]["schema_result"] == "PASS"
        assert validation["facts"]["index_row_result"] == "PASS"
        assert validation["facts"]["index_row_count"] == limit
        assert validation["result"] == "FAIL"  # Controlled targets are absent, not a truncated PASS


def test_v5_owner_preflight_bounds_individual_row_bytes_before_owner_fetchall(tmp_path, monkeypatch):
    bundle = tmp_path / "oversized-row"
    bundle.mkdir()
    index_path = bundle / "import_views.sqlite3"
    content_hash = hashlib.sha256(b"synthetic absent content").hexdigest()
    with sqlite3.connect(index_path) as db:
        db.execute(_IMPORT_VIEWS_SCHEMA_DDL)
        db.execute(
            "INSERT INTO import_views VALUES(?,?,?)",
            ("not-a-canonical-view-id", content_hash, "x" * 100_000),
        )
    record = {
        "relative_path": "import_views.sqlite3",
        "class_id": "SQLITE_IMPORT_VIEWS",
        "format_id": "SQLITE",
        "capture_method": "SQLITE_BACKUP_API",
        "artifact_bytes": index_path.stat().st_size,
        "artifact_sha256": hashlib.sha256(index_path.read_bytes()).hexdigest(),
    }
    import aq_next.persistence.import_views as owner_module
    monkeypatch.setattr(
        owner_module, "verify_profile_backup_connection",
        lambda *_args: pytest.fail("oversized index row reached the unbounded owner"),
    )
    closure = profile_backup._v5_build_import_view_closure(
        bundle, [record], profile_backup._Deadline(5.0),
    )
    assert closure["index_validation"]["result"] == "FAIL"
    assert closure["index_validation"]["detail_code"] == "PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID"


def test_v5_owner_preflight_bounds_sqlite_master_object_count_before_owner_fetchall(tmp_path, monkeypatch):
    bundle = tmp_path / "many-schema-objects"
    bundle.mkdir()
    index_path = bundle / "import_views.sqlite3"
    with sqlite3.connect(index_path) as db:
        db.execute(_IMPORT_VIEWS_SCHEMA_DDL)
        for number in range(32):
            db.execute(f"CREATE TABLE extra_{number}(value TEXT)")
    record = {
        "relative_path": "import_views.sqlite3",
        "class_id": "SQLITE_IMPORT_VIEWS",
        "format_id": "SQLITE",
        "capture_method": "SQLITE_BACKUP_API",
        "artifact_bytes": index_path.stat().st_size,
        "artifact_sha256": hashlib.sha256(index_path.read_bytes()).hexdigest(),
    }
    import aq_next.persistence.import_views as owner_module
    monkeypatch.setattr(
        owner_module, "verify_profile_backup_connection",
        lambda *_args: pytest.fail("unsupported schema object set reached the unbounded owner"),
    )
    closure = profile_backup._v5_build_import_view_closure(
        bundle, [record], profile_backup._Deadline(5.0),
    )
    assert closure["index_validation"]["result"] == "FAIL"
    assert closure["index_validation"]["detail_code"] == "PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID"


def test_v5_owner_preflight_sqlite_length_limit_bounds_schema_sql(tmp_path):
    bundle = tmp_path / "oversized-schema-sql"
    bundle.mkdir()
    index_path = bundle / "import_views.sqlite3"
    huge_default = "x" * 10_000
    with sqlite3.connect(index_path) as db:
        db.execute(
            "CREATE TABLE import_views(view_id TEXT PRIMARY KEY,content_hash TEXT NOT NULL,"
            f"cutoff TEXT NOT NULL,extra TEXT DEFAULT '{huge_default}')"
        )
    record = {
        "relative_path": "import_views.sqlite3",
        "class_id": "SQLITE_IMPORT_VIEWS",
        "format_id": "SQLITE",
        "capture_method": "SQLITE_BACKUP_API",
        "artifact_bytes": index_path.stat().st_size,
        "artifact_sha256": hashlib.sha256(index_path.read_bytes()).hexdigest(),
    }
    closure = profile_backup._v5_build_import_view_closure(
        bundle, [record], profile_backup._Deadline(5.0),
    )
    assert closure["index_validation"]["result"] == "UNVERIFIED"
    assert closure["index_validation"]["facts"]["schema_result"] == "UNVERIFIED"
    assert closure["index_validation"]["facts"]["owner_local_result"] == "UNVERIFIED"


def test_v5_sqlite_preflight_deadline_preserves_timeout_code(tmp_path, monkeypatch):
    bundle, record = _write_bounded_index_bundle(tmp_path, 1)
    original_open = profile_backup._readonly_database
    deadline = profile_backup._Deadline(5.0)

    def interrupt_after_first_sqlite_opcode(path, supplied_deadline, *, immutable=False):
        db = original_open(path, supplied_deadline, immutable=immutable)

        def expire_and_interrupt():
            deadline.end = time.monotonic() - 1.0
            return 1

        db.set_progress_handler(expire_and_interrupt, 1)
        return db

    monkeypatch.setattr(profile_backup, "_readonly_database", interrupt_after_first_sqlite_opcode)
    with pytest.raises(ProfileBackupError) as error:
        profile_backup._v5_build_import_view_closure(bundle, [record], deadline)
    assert error.value.code == "PROFILE_BACKUP_TIMEOUT"


def test_v5_timeout_retains_stage_releases_barrier_and_leaves_source_unchanged(
    isolated_profile, tmp_path, monkeypatch,
):
    root, lease = isolated_profile
    snapshot = SnapshotStore(root / "imports", profile_lease=lease).import_json(
        _snapshot_bytes(), knowledge_cutoff=CUTOFF,
    )
    _index(root, lease).record(snapshot.content_hash, CUTOFF.isoformat())
    # The existing lease barrier may establish its one-time child-family
    # marker. Capture must leave source bytes unchanged after that precondition.
    with lease.snapshot_barrier(timeout_seconds=2.0):
        pass
    before = {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*") if path.is_file() and path != lease.lock_path
    }
    original = profile_backup._v5_build_import_view_closure

    def expire_before_closure(bundle_root, records, deadline):
        deadline.end = time.monotonic() - 1.0
        return original(bundle_root, records, deadline)

    monkeypatch.setattr(profile_backup, "_v5_build_import_view_closure", expire_before_closure)
    destination = tmp_path / "timeout-bundles"
    destination.mkdir()
    receipt = capture_profile_backup_v5(
        profile_lease=lease, destination_parent=destination,
    )
    assert receipt.manifest_installed is False
    assert receipt.manifest_sha256 is None
    assert "PROFILE_BACKUP_TIMEOUT" in receipt.issues
    stage = Path(receipt.bundle_path)
    assert stage.is_dir()
    assert not (stage / "manifest.json").exists()
    after = {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in root.rglob("*") if path.is_file() and path != lease.lock_path
    }
    assert after == before
    lease.assert_owner()
    with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
        lease.assert_snapshot_cut(cut)


def test_v5_reuses_snapshot_parser_without_constructing_store_or_io(isolated_profile, tmp_path, monkeypatch):
    root, _lease = isolated_profile
    source = textwrap.dedent(inspect.getsource(SnapshotStore._parse_snapshot))
    node = ast.parse(source).body[0]
    assert isinstance(node, ast.FunctionDef)
    self_name = node.args.args[0].arg
    assert not any(isinstance(item, ast.Name) and item.id == self_name for item in ast.walk(node))
    forbidden_calls = {"open", "connect", "urlopen", "urlretrieve"}
    assert not any(
        isinstance(item, ast.Call)
        and ((isinstance(item.func, ast.Name) and item.func.id in forbidden_calls)
             or (isinstance(item.func, ast.Attribute) and item.func.attr in {
                 "open", "read_bytes", "write_bytes", "connect", "urlopen", "urlretrieve",
             }))
        for item in ast.walk(node)
    )

    def fail(*_args, **_kwargs):
        raise AssertionError("parser performed forbidden instance/I/O operation")

    monkeypatch.setattr(SnapshotStore, "__init__", fail)
    monkeypatch.setattr(sqlite3, "connect", fail)
    parsed = profile_backup._v5_parse_snapshot_bytes(
        _snapshot_bytes(), cutoff=CUTOFF, stored_path=root / "copied" / "content.json",
    )
    assert parsed.snapshot_id == "controlled-snapshot-1"
    assert parsed.knowledge_cutoff == CUTOFF


def test_v1_to_v4_manifest_bytes_and_cold_results_match_prechange_goldens(isolated_profile, tmp_path, monkeypatch):
    root, lease = isolated_profile
    class FrozenDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 10, 8, 0, 0, 0, tzinfo=tz)

    monkeypatch.setattr("aq_next.persistence.profile_backup.datetime", FrozenDateTime)
    monkeypatch.setattr(uuid, "uuid4", lambda: uuid.UUID("00000000-0000-4000-8000-000000000001"))
    apis = {
        "1": capture_profile_backup,
        "2": capture_profile_backup_v2,
        "3": capture_profile_backup_v3,
        "4": capture_profile_backup_v4,
    }
    for version, api in apis.items():
        destination = tmp_path / f"legacy-v{version}"
        destination.mkdir()
        receipt = api(profile_lease=lease, destination_parent=destination)
        assert receipt.manifest_installed, receipt.issues
        raw = (Path(receipt.bundle_path) / "manifest.json").read_bytes()
        assert hashlib.sha256(raw).hexdigest() == LEGACY_GOLDEN_SHA256[version]
        cold = verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256)
        assert cold.status == "INCOMPLETE"
        assert cold.restore_eligible is False
        assert "PROFILE_BACKUP_CAPTURE_INCOMPLETE" in cold.issues
