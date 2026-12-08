"""V6 restores the separate attempt-history closure without qualifying restore."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path

from aq_next.persistence import profile_backup
from aq_next.persistence import profile_restore_attempt_history as history
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_profile_backup import _profile_body


_SIDECAR = "restore_attempt_history/attempt-history.json"
_MANIFEST_FIELDS = {
    "schema", "status", "backup_id", "captured_at_utc", "inventory_contract_id",
    "source", "cut", "objects", "references", "excluded", "unclassified", "issues",
}
_OWNER_FACT_FIELDS = {
    "owner_id", "profile_id", "through_seq", "through_digest", "event_count",
    "attempt_count", "terminal_count", "outcome_counts", "snapshot_sha256",
}


def _new_source_profile(tmp_path: Path):
    profile_root = tmp_path / "source-profile"
    profile_root.mkdir()
    lease = ProfileLease.acquire(str(profile_root))
    profile_raw = json.dumps(
        _profile_body(profile_root), sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    (profile_root / "paper-profile.json").write_bytes(profile_raw)
    PaperLedgerStore(
        profile_root / "paper.sqlite3",
        profile_lease=lease,
        policies={},
        calendars={},
    ).initialize("controlled-account@1", "100000.00", origin="SYNTHETIC")
    bundle_parent = tmp_path / "bundles"
    bundle_parent.mkdir()
    return profile_root, lease, bundle_parent


def _v6_capture(lease: ProfileLease, bundle_parent: Path):
    return profile_backup.capture_profile_backup_v6(
        profile_lease=lease,
        destination_parent=bundle_parent,
    )


def _write_canonical_json(path: Path, body: dict) -> bytes:
    raw = json.dumps(
        body, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8") + b"\n"
    path.write_bytes(raw)
    return raw


def _find_exact_owner_facts(value):
    if isinstance(value, dict):
        if set(value) == _OWNER_FACT_FIELDS:
            yield value
        for child in value.values():
            yield from _find_exact_owner_facts(child)
    elif isinstance(value, list):
        for child in value:
            yield from _find_exact_owner_facts(child)


def test_v6_captures_fixed_sidecar_and_cold_recomputes_owner_facts(tmp_path, monkeypatch):
    app_data = tmp_path / "application-data"
    monkeypatch.setattr(history.runtime_paths, "user_data_dir", lambda: app_data)
    started = history.begin_attempt(
        target_profile_id="controlled-backup@1",
        source_manifest_sha256="c" * 64,
    )
    history.append_outcome(
        target_profile_id="controlled-backup@1",
        attempt_id=started.attempt_id,
        outcome="SUCCEEDED",
        reason_code="RESTORE_COMPLETED",
    )
    profile_root, lease, bundle_parent = _new_source_profile(tmp_path)
    try:
        receipt = _v6_capture(lease, bundle_parent)
        assert receipt.manifest_installed
        manifest_path = Path(receipt.bundle_path) / "manifest.json"
        manifest_raw = manifest_path.read_bytes()
        manifest = json.loads(manifest_raw.decode("utf-8"))
        sidecar = Path(receipt.bundle_path) / _SIDECAR
        sidecar_raw = sidecar.read_bytes()
        snapshot = json.loads(sidecar_raw.decode("utf-8"))
        sidecar_row = next(row for row in manifest["objects"] if row["relative_path"] == _SIDECAR)

        assert manifest["schema"] == "AQN-PROFILE-BACKUP-MANIFEST/6"
        assert set(manifest) == _MANIFEST_FIELDS
        assert manifest["inventory_contract_id"] == "AQN-PROFILE-INVENTORY/1"
        assert sidecar.is_file()
        assert sidecar_row["artifact_bytes"] == len(sidecar_raw)
        assert sidecar_row["artifact_sha256"] == hashlib.sha256(sidecar_raw).hexdigest()
        assert snapshot["profile_id"] == "controlled-backup@1"
        assert snapshot["owner_id"] == "ProfileRestoreAttemptHistory/1"
        assert snapshot["through_seq"] == 2
        assert len(snapshot["events"]) == 2
        assert str(app_data) not in sidecar_raw.decode("utf-8")

        facts = list(_find_exact_owner_facts(manifest))
        assert len(facts) == 1
        assert facts[0] == {
            "owner_id": "ProfileRestoreAttemptHistory/1",
            "profile_id": "controlled-backup@1",
            "through_seq": 2,
            "through_digest": snapshot["through_digest"],
            "event_count": 2,
            "attempt_count": 1,
            "terminal_count": 1,
            "outcome_counts": {"SUCCEEDED": 1, "FAILED": 0, "REJECTED": 0, "TIMED_OUT": 0},
            "snapshot_sha256": hashlib.sha256(sidecar_raw).hexdigest(),
        }

        cold = profile_backup.verify_profile_backup(
            receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256
        )
        assert cold.status == "INCOMPLETE"
        assert cold.restore_eligible is False
        assert profile_backup._ENTRY_CLOSURE_QUALIFIED is False
        assert receipt.status == "INCOMPLETE"
        assert profile_root.joinpath("paper-profile.json").is_file()
    finally:
        lease.close()


def test_v6_cold_validation_does_not_trust_captured_attempt_pass_facts(tmp_path, monkeypatch):
    monkeypatch.setattr(
        history.runtime_paths, "user_data_dir", lambda: tmp_path / "application-data"
    )
    started = history.begin_attempt(target_profile_id="controlled-backup@1")
    history.append_outcome(
        target_profile_id="controlled-backup@1",
        attempt_id=started.attempt_id,
        outcome="REJECTED",
        reason_code="RESTORE_NOT_ELIGIBLE",
    )
    _profile_root, lease, bundle_parent = _new_source_profile(tmp_path)
    try:
        receipt = _v6_capture(lease, bundle_parent)
        assert receipt.manifest_installed
        bundle = Path(receipt.bundle_path)
        before = profile_backup.verify_profile_backup(bundle)
        manifest_path = bundle / "manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        sidecar = bundle / _SIDECAR
        snapshot = json.loads(sidecar.read_text(encoding="utf-8"))
        snapshot["through_digest"] = "0" * 64
        sidecar_raw = _write_canonical_json(sidecar, snapshot)
        row = next(item for item in manifest["objects"] if item["relative_path"] == _SIDECAR)
        row["artifact_bytes"] = len(sidecar_raw)
        row["artifact_sha256"] = hashlib.sha256(sidecar_raw).hexdigest()
        _write_canonical_json(manifest_path, manifest)

        cold = profile_backup.verify_profile_backup(bundle)

        assert cold.status != "PASS"
        assert cold.restore_eligible is False
        assert cold.issues != before.issues
        assert profile_backup._ENTRY_CLOSURE_QUALIFIED is False
    finally:
        lease.close()


def test_v6_owner_snapshot_timeout_does_not_install_a_partial_manifest(tmp_path, monkeypatch):
    app_data = tmp_path / "application-data"
    monkeypatch.setattr(history.runtime_paths, "user_data_dir", lambda: app_data)
    started = history.begin_attempt(target_profile_id="controlled-backup@1")
    history.append_outcome(
        target_profile_id="controlled-backup@1",
        attempt_id=started.attempt_id,
        outcome="SUCCEEDED",
        reason_code="RESTORE_COMPLETED",
    )
    database = history._journal_path("controlled-backup@1", create=False)
    assert database is not None
    lock = sqlite3.connect(database, timeout=0.1, isolation_level=None)
    lock.execute("BEGIN EXCLUSIVE")
    _profile_root, lease, bundle_parent = _new_source_profile(tmp_path)
    try:
        receipt = _v6_capture(lease, bundle_parent)
        assert receipt.manifest_installed is False
        assert receipt.status == "INCOMPLETE"
        assert not (Path(receipt.bundle_path) / "manifest.json").exists()
        assert profile_backup._ENTRY_CLOSURE_QUALIFIED is False
    finally:
        lock.rollback()
        lock.close()
        lease.close()