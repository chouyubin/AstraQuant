"""Controlled restore-stage mechanics; these tests do not qualify production restore."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

from aq_next.persistence import profile_backup
from aq_next.persistence import profile_restore_stage as restore_stage
from aq_next.persistence import profile_restore_attempt_history
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.paper_profile import (
    load_paper_profile,
    parse_paper_profile,
    profile_binding,
)
from aq_next.persistence.profile_backup import (
    MANIFEST_SCHEMA_V5,
    ProfileBackupVerification,
    capture_profile_backup_v5,
    capture_profile_backup_v6,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_restore_stage import (
    ProfileRestoreStageError,
    restore_profile_backup_to_stage,
)
from test_profile_backup import _profile_body, _v7_disclosure_fixture


def _controlled_bundle(tmp_path: Path) -> tuple[Path, str, dict[str, bytes]]:
    """Build simple copied-byte fixtures for the private verifier seam only."""
    bundle = tmp_path / "controlled-bundle"
    bundle.mkdir()
    source_profile = tmp_path / "source-profile"
    source_profile.mkdir()
    profile_bytes = json.dumps(
        _profile_body(source_profile), sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    (source_profile / "paper-profile.json").write_bytes(profile_bytes)
    payloads = {
        "paper-profile.json": profile_bytes,
        "paper.sqlite3": b"controlled-ledger-bytes-are-preserved-verbatim",
    }
    objects = []
    for relative, raw in payloads.items():
        path = bundle / relative
        path.write_bytes(raw)
        objects.append({
            "relative_path": relative,
            "artifact_bytes": len(raw),
            "artifact_sha256": hashlib.sha256(raw).hexdigest(),
        })
    manifest = {
        "schema": MANIFEST_SCHEMA_V5,
        "status": "COMPLETE",
        "source": {
            "profile_id": json.loads(profile_bytes)["profile_id"],
            "account_id": json.loads(profile_bytes)["account_id"],
            "profile_binding_sha256": json.loads(profile_bytes)["profile_binding"],
        },
        "objects": objects,
    }
    raw_manifest = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8") + b"\n"
    (bundle / "manifest.json").write_bytes(raw_manifest)
    return bundle, hashlib.sha256(raw_manifest).hexdigest(), payloads


def _controlled_verifier(bundle_dir: Path, *, expected_manifest_sha256: str | None = None):
    """Mechanics-only verifier seam; not the production backup verifier."""
    bundle = Path(bundle_dir)
    try:
        raw_manifest = (bundle / "manifest.json").read_bytes()
        digest = hashlib.sha256(raw_manifest).hexdigest()
        if expected_manifest_sha256 is not None and expected_manifest_sha256 != digest:
            return ProfileBackupVerification("FAIL", "MISMATCH", False, digest, ("CONTROLLED_DIGEST_MISMATCH",))
        body = json.loads(raw_manifest.decode("utf-8"))
        expected_paths = {"manifest.json"}
        for item in body["objects"]:
            relative = item["relative_path"]
            payload = (bundle / relative).read_bytes()
            expected_paths.add(relative)
            if len(payload) != item["artifact_bytes"] or hashlib.sha256(payload).hexdigest() != item["artifact_sha256"]:
                return ProfileBackupVerification("FAIL", "MISMATCH", False, digest, ("CONTROLLED_OBJECT_MISMATCH",))
        actual_paths = {
            path.relative_to(bundle).as_posix()
            for path in bundle.rglob("*")
            if path.is_file()
        }
        if actual_paths != expected_paths:
            return ProfileBackupVerification("FAIL", "MISMATCH", False, digest, ("CONTROLLED_INVENTORY_MISMATCH",))
        return ProfileBackupVerification("PASS", "HASH_MATCH_ONLY", True, digest, ())
    except Exception:
        return ProfileBackupVerification("FAIL", "MISMATCH", False, None, ("CONTROLLED_FIXTURE_INVALID",))


def _use_controlled_verifier(monkeypatch):
    monkeypatch.setattr(restore_stage, "_verify_profile_backup", _controlled_verifier)


def _use_controlled_attempt_history(monkeypatch, calls=None, *, failure_point=None):
    owner = restore_stage._restore_attempt_history
    events = calls if calls is not None else []
    attempt_id = "00000000-0000-4000-8000-000000000001"

    def begin_attempt(*, target_profile_id, source_manifest_sha256=None):
        events.append({
            "kind": "begin",
            "target_profile_id": target_profile_id,
            "source_manifest_sha256": source_manifest_sha256,
        })
        if failure_point == "begin":
            raise owner.ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_TIMEOUT")
        return owner.RestoreAttemptReceipt(attempt_id, "STARTED", 1, "a" * 64)

    def append_outcome(*, target_profile_id, attempt_id, outcome, reason_code):
        events.append({
            "kind": "terminal",
            "target_profile_id": target_profile_id,
            "attempt_id": attempt_id,
            "outcome": outcome,
            "reason_code": reason_code,
        })
        if failure_point == "append":
            raise owner.ProfileRestoreAttemptHistoryError("PROFILE_RESTORE_ATTEMPT_TIMEOUT")
        return owner.RestoreAttemptReceipt(attempt_id, outcome, 2, "b" * 64)

    monkeypatch.setattr(owner, "begin_attempt", begin_attempt)
    monkeypatch.setattr(owner, "append_outcome", append_outcome)
    original_preflight = restore_stage._preflight_paths
    def record_preflight(*args, **kwargs):
        events.append({"kind": "preflight"})
        return original_preflight(*args, **kwargs)
    monkeypatch.setattr(restore_stage, "_preflight_paths", record_preflight)
    return events


def test_controlled_mechanics_copy_exact_objects_and_write_stopped_pending_marker(tmp_path, monkeypatch):
    """The private seam exercises copy mechanics only, not restore qualification."""
    bundle, manifest_sha256, payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    _use_controlled_verifier(monkeypatch)
    destination = tmp_path / "restored-profile"

    result = restore_profile_backup_to_stage(
        target_profile_id="controlled@1",
        bundle_dir=bundle,
        destination_profile_root=destination,
        expected_manifest_sha256=manifest_sha256,
    )

    assert result == destination
    assert attempt_calls[0]["target_profile_id"] == "controlled@1"
    assert attempt_calls[0]["source_manifest_sha256"] == manifest_sha256
    assert attempt_calls[-1]["outcome"] == "SUCCEEDED"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_COMPLETED"
    assert [entry["kind"] for entry in attempt_calls] == ["begin", "preflight", "terminal"]
    assert not (destination / "manifest.json").exists()
    for relative, expected in payloads.items():
        if relative != "paper-profile.json":
            assert (destination / relative).read_bytes() == expected
    marker = json.loads((destination / "restore_pending.json").read_text(encoding="utf-8"))
    source_manifest = parse_paper_profile(payloads["paper-profile.json"])
    restored_raw = (destination / "paper-profile.json").read_bytes()
    restored_manifest = parse_paper_profile(restored_raw)
    assert restored_manifest.profile_id == source_manifest.profile_id
    assert restored_manifest.account_id == source_manifest.account_id
    assert restored_manifest.profile_binding == profile_binding(destination)
    assert marker == {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/2",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": manifest_sha256,
        "source_profile_manifest_sha256": hashlib.sha256(
            payloads["paper-profile.json"]
        ).hexdigest(),
        "restored_profile_manifest_sha256": hashlib.sha256(restored_raw).hexdigest(),
        "source_profile_binding": source_manifest.profile_binding,
        "target_profile_binding": profile_binding(destination),
        "profile_id": source_manifest.profile_id,
        "account_id": source_manifest.account_id,
    }
    assert restore_stage.verify_restore_pending_marker(destination) == "PENDING"
    assert len(list(tmp_path.glob(".restored-profile.restore-stage-*"))) == 0
    assert (bundle / "manifest.json").exists()
    assert all((bundle / relative).read_bytes() == raw for relative, raw in payloads.items())
    source_profile = tmp_path / "source-profile"
    source_profile_raw = (source_profile / "paper-profile.json").read_bytes()
    with ProfileLease.acquire(source_profile) as source_lease:
        source_manifest = load_paper_profile(source_lease)
        assert source_manifest.account_id == "controlled-account@1"
    with ProfileLease.acquire(destination) as restored_lease:
        restored_manifest = load_paper_profile(restored_lease)
        expected_body = source_manifest.body()
        expected_body["profile_binding"] = profile_binding(destination)
        assert restored_manifest.body() == expected_body
        assert restored_manifest.account_id == source_manifest.account_id
    assert (source_profile / "paper-profile.json").read_bytes() == source_profile_raw
    assert restore_stage.restore_pending_blocks_execution(destination) is True

    moved = tmp_path / "moved-profile"
    import shutil

    shutil.copytree(destination, moved)
    assert restore_stage.verify_restore_pending_marker(moved) == "INVALID"
    (destination / "paper-profile.json").write_bytes(restored_raw + b" ")
    assert restore_stage.verify_restore_pending_marker(destination) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(destination) is True


def test_restore_attempt_snapshot_guard_is_cross_process_and_exception_safe(tmp_path, monkeypatch):
    """The auxiliary ProfileLease fences journal writes across processes and releases on failure."""
    data_root = tmp_path / "user-data"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    profile_id = "controlled-stage3-journal-cut"
    expected_lock_name = hashlib.sha256(profile_id.encode("ascii")).hexdigest()
    guard_root = profile_restore_attempt_history._journal_guard_root(profile_id)
    requested_guard_root = (
        data_root / "restore_attempt_history" / ".profile-leases" / expected_lock_name
    )
    assert guard_root == requested_guard_root.resolve(strict=True)
    requested_identity = requested_guard_root.stat()
    resolved_identity = guard_root.stat()
    assert (requested_identity.st_dev, requested_identity.st_ino) == (
        resolved_identity.st_dev, resolved_identity.st_ino
    )
    assert guard_root.is_relative_to(data_root.resolve(strict=True))
    with pytest.raises(profile_restore_attempt_history.ProfileRestoreAttemptHistoryError) as invalid_id:
        with profile_restore_attempt_history.backup_snapshot_guard(
            target_profile_id="..\\..\\not-a-profile-id"
        ):
            pass
    assert invalid_id.value.code == "PROFILE_RESTORE_ATTEMPT_PROFILE_ID_INVALID"

    child_code = "\n".join((
        "import os",
        "from aq_next.persistence.profile_restore_attempt_history import begin_attempt, ProfileRestoreAttemptHistoryError",
        "profile_id = os.environ['AQ_TEST_PROFILE_ID']",
        "try:",
        "    begin_attempt(target_profile_id=profile_id)",
        "except ProfileRestoreAttemptHistoryError as exc:",
        "    print(exc.code)",
        "else:",
        "    print('UNEXPECTED_ACQUIRE')",
    ))
    with profile_restore_attempt_history.backup_snapshot_guard(
        target_profile_id=profile_id
    ):
        child = subprocess.run(
            [sys.executable, "-c", child_code],
            capture_output=True,
            text=True,
            timeout=15,
            env={**os.environ, "AQ_TEST_PROFILE_ID": profile_id},
            check=False,
        )
        assert child.returncode == 0, child.stderr
        assert child.stdout.strip() == "PROFILE_RESTORE_ATTEMPT_STORE_UNAVAILABLE"
        empty = profile_restore_attempt_history.export_backup_snapshot(
            target_profile_id=profile_id
        )
        assert empty["through_seq"] == 0

    with pytest.raises(RuntimeError, match="controlled guard exit"):
        with profile_restore_attempt_history.backup_snapshot_guard(
            target_profile_id=profile_id
        ):
            raise RuntimeError("controlled guard exit")

    started = profile_restore_attempt_history.begin_attempt(target_profile_id=profile_id)
    terminal = profile_restore_attempt_history.append_outcome(
        target_profile_id=profile_id,
        attempt_id=started.attempt_id,
        outcome="SUCCEEDED",
        reason_code="RESTORE_COMPLETED",
    )
    snapshot = profile_restore_attempt_history.export_backup_snapshot(
        target_profile_id=profile_id
    )
    verified = profile_restore_attempt_history.verify_backup_snapshot(
        snapshot, expected_profile_id=profile_id
    )
    assert terminal.seq == 2
    assert verified["status"] == "PASS"
    assert verified["through_seq"] == 2
    assert verified["restore_eligible"] is False


def test_transaction_bearing_test_profile_restores_stopped_and_reconciles_finance(tmp_path, monkeypatch, request):
    """Real isolated Paper history survives controlled restore mechanics; production stays gated."""
    from aq_next.core import FeeParameter, Fixed, Parameter
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
    from aq_next.persistence.ledger import OrderTerms
    from test_finite_policy_integration import event as ledger_event, profile as fee_profile
    from test_snapshot_lineage_record import CUTOFF as snapshot_cutoff
    from test_snapshot_lineage_record import _canonical as snapshot_canonical
    from test_snapshot_lineage_record import _payload as snapshot_payload
    from test_transaction_ledger import VirtualClock

    source_root = tmp_path / "financial-test-profile"
    source_root.mkdir()
    source_lease = ProfileLease.acquire(source_root)
    request.addfinalizer(source_lease.close)
    profile_raw = json.dumps(
        _profile_body(source_root), sort_keys=True, separators=(",", ":")
    ).encode("utf-8")
    (source_root / "paper-profile.json").write_bytes(profile_raw)

    buy = fee_profile("BUY", Parameter("fee"), (FeeParameter("fee", ("6.00", "8.00")),))
    sell = fee_profile("SELL", Fixed("6.00"))
    policy = SyntheticFinitePolicy(
        "restore-test-policy@1", buy, sell,
        (SimulationRule("600000.SH", "10.00", "10.20", 100, 100, 200),),
        "2026-09-14T18:00:00+08:00", "1.00",
    )
    clock = VirtualClock()
    calendar = {"controlled-calendar@1": ("2026-09-15", "2026-09-16")}
    ledger = PaperLedgerStore(
        source_root / "paper.sqlite3", profile_lease=source_lease,
        policies={policy.policy_id: policy}, calendars=calendar, clock=clock,
    )
    ledger.initialize("controlled-account@1", "100000.00", origin="SYNTHETIC")
    ledger.control("restore-test-resume", 0, "resume")
    terms = OrderTerms(
        "600000.SH", "BUY", 100, "2026-09-15",
        "2026-09-14T18:01:00+08:00", "2026-09-14T18:00:00+08:00",
        policy.policy_id, "controlled-calendar@1", "controlled-strategy@1", "10.20",
    )
    accepted = ledger.accept("restore-test-buy", 1, terms)
    clock.value = "2026-09-15T16:01:00+08:00"
    ledger.confirm(
        "restore-test-fill", 2, accepted["order_id"],
        ledger_event(terms, "10.00", fee_parameters={"fee": "6.00"}),
    )
    source_snapshot = ledger.snapshot()
    source_finance = ledger.event_facts(limit=100)["rows"]
    snapshot_raw = snapshot_canonical(snapshot_payload()).encode("utf-8")
    snapshot_hash = hashlib.sha256(snapshot_raw).hexdigest()
    assert snapshot_hash == "9427ad30301fcf8034fada3e5881c0e4168014db2554a930c5bdf59f36e37645"
    saved_snapshot = SnapshotStore(
        source_root / "imports", profile_lease=source_lease,
    ).import_json(snapshot_raw, knowledge_cutoff=snapshot_cutoff)
    assert saved_snapshot.content_hash == snapshot_hash
    assert saved_snapshot.stored_path.read_bytes() == snapshot_raw
    disclosure_payloads = _v7_disclosure_fixture()
    for relative, payload in disclosure_payloads.items():
        target = source_root.joinpath(*Path(relative).parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
    source_hashes = {
        name: hashlib.sha256(source_root.joinpath(*Path(name).parts).read_bytes()).hexdigest()
        for name in (
            "paper-profile.json", "paper.sqlite3", "imports/.snapshot-store.sqlite3",
            f"imports/{snapshot_hash}.json", *disclosure_payloads.keys(),
        )
    }

    bundle_parent = tmp_path / "financial-bundles"
    bundle_parent.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "restore-attempt-user-data"))
    observed_guard_profile_ids = []
    original_guard = profile_restore_attempt_history.backup_snapshot_guard

    def observe_guard(*, target_profile_id):
        observed_guard_profile_ids.append(target_profile_id)
        return original_guard(target_profile_id=target_profile_id)

    monkeypatch.setattr(
        profile_restore_attempt_history, "backup_snapshot_guard", observe_guard
    )
    v6_receipt = profile_backup.capture_profile_backup_v6(
        profile_lease=source_lease, destination_parent=bundle_parent,
    )
    assert v6_receipt.manifest_installed, v6_receipt.issues
    v6_cold = profile_backup.verify_profile_backup(
        v6_receipt.bundle_path, expected_manifest_sha256=v6_receipt.manifest_sha256,
    )
    assert v6_cold.restore_eligible is False
    receipt = profile_backup.capture_profile_backup_v7(
        profile_lease=source_lease, destination_parent=bundle_parent,
    )
    expected_profile_id = load_paper_profile(source_lease).profile_id
    assert observed_guard_profile_ids == [expected_profile_id, expected_profile_id]
    assert receipt.manifest_installed, receipt.issues
    backup_manifest = json.loads((Path(receipt.bundle_path) / "manifest.json").read_text(encoding="utf-8"))
    assert backup_manifest["schema"] == profile_backup.MANIFEST_SCHEMA_V7
    assert "restore_attempt_history/attempt-history.json" in {
        item["relative_path"] for item in backup_manifest["objects"]
    }
    assert all(".profile-leases" not in item["relative_path"] for item in backup_manifest["objects"])
    snapshot_object = next(
        item for item in backup_manifest["objects"]
        if item["relative_path"] == f"imports/{snapshot_hash}.json"
    )
    assert any(
        item.get("validator_id") == "SnapshotStore.revision_reference/2"
        and item.get("result") == "PASS"
        for item in snapshot_object["validator_results"]
    )
    disclosure_rows = [
        item for item in backup_manifest["objects"]
        if item["class_id"] in {"DISCLOSURE_SOURCE_ARTIFACT", "DISCLOSURE_SOURCE_RECEIPT"}
    ]
    assert disclosure_rows
    for item in disclosure_rows:
        validation = item["validator_results"][0]
        assert validation["validator_id"] == "ProfileColdValidation.disclosure_cold_copy/1"
        assert validation["result"] == "PASS"
        assert validation["facts"]["rights_status"] == "UNKNOWN"
        assert validation["facts"]["qualification"] == "NOT_GRANTED"
    cold = profile_backup.verify_profile_backup(
        receipt.bundle_path, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "INCOMPLETE"
    assert cold.authenticity == "HASH_MATCH_ONLY"
    assert cold.restore_eligible is False
    assert "PROFILE_BACKUP_ENTRY_CLOSURE_NOT_QUALIFIED" in cold.issues
    assert "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_INVALID" not in cold.issues

    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    denied_destination = tmp_path / "production-gated-profile"
    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled-backup@1",
            bundle_dir=receipt.bundle_path,
            destination_profile_root=denied_destination,
            expected_manifest_sha256=receipt.manifest_sha256,
        )
    assert raised.value.code == "PROFILE_RESTORE_NOT_ELIGIBLE"
    assert not denied_destination.exists()
    assert attempt_calls[-1]["reason_code"] == "RESTORE_NOT_ELIGIBLE"

    _use_controlled_verifier(monkeypatch)
    restored_root = tmp_path / "restored-financial-test-profile"
    result = restore_profile_backup_to_stage(
        target_profile_id="controlled-backup@1",
        bundle_dir=receipt.bundle_path,
        destination_profile_root=restored_root,
        expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert result == restored_root
    assert restore_stage.restore_pending_blocks_execution(restored_root) is True
    assert attempt_calls[-1]["outcome"] == "SUCCEEDED"
    assert [item["kind"] for item in attempt_calls].count("begin") == 2
    assert [item["kind"] for item in attempt_calls].count("terminal") == 2

    with ProfileLease.acquire(restored_root) as restored_lease:
        restored_profile = load_paper_profile(restored_lease)
        source_profile = parse_paper_profile(profile_raw)
        assert restored_profile.profile_id == source_profile.profile_id
        assert restored_profile.account_id == source_profile.account_id
        assert restored_profile.profile_binding == profile_binding(restored_root)
        assert restored_profile.profile_binding != source_profile.profile_binding
        assert profile_restore_attempt_history._journal_guard_root(
            restored_profile.profile_id
        ) == profile_restore_attempt_history._journal_guard_root(
            source_profile.profile_id
        )
        restore_marker = json.loads(
            (restored_root / "restore_pending.json").read_text(encoding="utf-8")
        )
        assert restore_marker["schema_id"] == "AQN-PROFILE-RESTORE-PENDING/2"
        assert restore_marker["source_manifest_sha256"] == receipt.manifest_sha256
        assert restore_marker["source_profile_manifest_sha256"] == source_hashes[
            "paper-profile.json"
        ]
        assert restore_marker["target_profile_binding"] == profile_binding(restored_root)
        assert restore_marker["account_id"] == source_snapshot["account_id"]
        restored_ledger = PaperLedgerStore(
            restored_root / "paper.sqlite3", profile_lease=restored_lease,
            policies={policy.policy_id: policy}, calendars=calendar, clock=clock,
        )
        restored_snapshot = restored_ledger.snapshot()
        restored_finance = restored_ledger.event_facts(limit=100)["rows"]
        assert restored_snapshot == source_snapshot
        assert restored_snapshot["account_id"] == "controlled-account@1"
        assert restored_finance == source_finance
        restored_market_snapshot = SnapshotStore(
            restored_root / "imports", profile_lease=restored_lease,
        ).load_imported_snapshot(snapshot_hash, knowledge_cutoff=snapshot_cutoff)
        assert restored_market_snapshot.content_hash == snapshot_hash
        assert restored_market_snapshot.lineage_record is not None
        assert restored_market_snapshot.lineage_record.knowledge_cutoff == snapshot_cutoff
        assert restored_market_snapshot.stored_path.read_bytes() == snapshot_raw
        from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application

        bootstrap = create_bootstrap_application(restored_root, restored_lease)
        try:
            assert bootstrap.status()["profile_restore"]["marker_status"] == "PENDING"
            with pytest.raises(BootstrapApplicationError, match="PROFILE_RESTORE_PENDING"):
                bootstrap.start_paper_application(command_key="restore-activation-not-authorized")
        finally:
            bootstrap.close()

    assert {
        name: hashlib.sha256(source_root.joinpath(*Path(name).parts).read_bytes()).hexdigest()
        for name in source_hashes
    } == source_hashes
    assert (source_root / "paper-profile.json").read_bytes() == profile_raw


def test_production_cold_verifier_gate_rejects_before_any_stage_creation(tmp_path, monkeypatch):
    """A real V5 capture remains unstageable while production eligibility is false."""
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    profile_root = tmp_path / "source-profile"
    profile_root.mkdir()
    lease = ProfileLease.acquire(str(profile_root))
    try:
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
        receipt = capture_profile_backup_v5(
            profile_lease=lease,
            destination_parent=bundle_parent,
        )
        assert receipt.manifest_installed
        cold = profile_backup.verify_profile_backup(
            receipt.bundle_path,
            expected_manifest_sha256=receipt.manifest_sha256,
        )
        assert profile_backup._ENTRY_CLOSURE_QUALIFIED is False
        assert cold.restore_eligible is False

        destination = tmp_path / "restored-profile"
        with pytest.raises(ProfileRestoreStageError) as raised:
            restore_profile_backup_to_stage(
                target_profile_id="controlled-backup@1",
                bundle_dir=receipt.bundle_path,
                destination_profile_root=destination,
            )
        assert raised.value.code == "PROFILE_RESTORE_NOT_ELIGIBLE"
        assert [entry["kind"] for entry in attempt_calls] == ["begin", "preflight", "terminal"]
        assert attempt_calls[0]["target_profile_id"] == "controlled-backup@1"
        assert attempt_calls[-1]["outcome"] == "REJECTED"
        assert attempt_calls[-1]["reason_code"] == "RESTORE_NOT_ELIGIBLE"
        assert raised.value.stage_path is None
        assert not destination.exists()
        assert not list(tmp_path.glob(".restored-profile.restore-stage-*"))
    finally:
        lease.close()


def test_existing_empty_destination_is_rejected_before_verification(tmp_path, monkeypatch):
    bundle, _manifest_sha256, _payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    destination = tmp_path / "restored-profile"
    destination.mkdir()
    calls = []
    monkeypatch.setattr(restore_stage, "_verify_profile_backup", lambda *_args, **_kwargs: calls.append(True))

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_DESTINATION_EXISTS"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_DESTINATION_EXISTS"
    assert attempt_calls[-1]["outcome"] == "REJECTED"
    assert calls == []
    assert [entry["kind"] for entry in attempt_calls] == ["begin", "preflight", "terminal"]
    assert list(destination.iterdir()) == []
    assert not list(tmp_path.glob(".restored-profile.restore-stage-*"))


def test_destination_dotdot_alias_is_rejected_before_verification(tmp_path, monkeypatch):
    bundle, _manifest_sha256, _payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    calls = []
    monkeypatch.setattr(restore_stage, "_verify_profile_backup", lambda *_args, **_kwargs: calls.append(True))
    destination = tmp_path / "unused" / ".." / "restored-profile"

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_DESTINATION_ALIAS"
    assert attempt_calls[-1]["outcome"] == "REJECTED"
    assert calls == []
    assert [entry["kind"] for entry in attempt_calls] == ["begin", "preflight", "terminal"]
    assert not (tmp_path / "restored-profile").exists()


def test_post_copy_cold_verification_failure_retains_stage_evidence(tmp_path, monkeypatch):
    bundle, manifest_sha256, payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    calls = 0

    def fail_second_verification(bundle_dir, *, expected_manifest_sha256=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            return _controlled_verifier(
                bundle_dir,
                expected_manifest_sha256=expected_manifest_sha256,
            )
        return ProfileBackupVerification(
            "INCOMPLETE", "HASH_MATCH_ONLY", False, manifest_sha256, ("CONTROLLED_RECHECK_FAILURE",)
        )

    monkeypatch.setattr(restore_stage, "_verify_profile_backup", fail_second_verification)
    destination = tmp_path / "restored-profile"

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_NOT_ELIGIBLE"
    assert attempt_calls[-1]["kind"] == "terminal"
    assert attempt_calls[-1]["outcome"] in {"REJECTED", "FAILED"}
    assert calls == 2
    assert attempt_calls[-1]["kind"] == "terminal"
    assert not destination.exists()
    assert raised.value.stage_path is not None
    stage = Path(raised.value.stage_path)
    assert stage.is_dir()
    for relative, expected in payloads.items():
        assert (stage / relative).read_bytes() == expected
    assert not (stage / "restore_pending.json").exists()
    assert hashlib.sha256((bundle / "manifest.json").read_bytes()).hexdigest() == manifest_sha256


def test_no_overwrite_publish_race_retains_stage_and_existing_target(tmp_path, monkeypatch):
    bundle, _manifest_sha256, _payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    _use_controlled_verifier(monkeypatch)
    destination = tmp_path / "restored-profile"

    def create_competing_empty_destination(stage, target):
        target.mkdir()
        raise FileExistsError(str(target))

    monkeypatch.setattr(restore_stage, "_publish_no_replace", create_competing_empty_destination)
    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_DESTINATION_EXISTS"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_DESTINATION_EXISTS"
    assert attempt_calls[-1]["outcome"] == "REJECTED"
    assert not (destination / "paper-profile.json").exists()
    assert list(destination.iterdir()) == []
    assert raised.value.stage_path is not None
    stage = Path(raised.value.stage_path)
    assert stage.is_dir()
    assert (stage / "restore_pending.json").is_file()


def _pending_marker_bytes(**updates) -> bytes:
    body = {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/1",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": "a" * 64,
    }
    body.update(updates)
    return (json.dumps(body, separators=(",", ":")) + "\n").encode("utf-8")


def test_attempt_journal_begin_failure_blocks_preflight_and_stage(tmp_path, monkeypatch):
    bundle, _manifest_sha256, _payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch, failure_point="begin")
    verifier_calls = []
    monkeypatch.setattr(
        restore_stage, "_verify_profile_backup",
        lambda *_args, **_kwargs: verifier_calls.append(True),
    )
    destination = tmp_path / "restored-profile"

    with pytest.raises(Exception) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_ATTEMPT_BEGIN_FAILED"
    assert str(tmp_path) not in str(raised.value)
    assert attempt_calls == [{
        "kind": "begin",
        "target_profile_id": "controlled@1",
        "source_manifest_sha256": None,
    }]
    assert verifier_calls == []
    assert not destination.exists()
    assert not list(tmp_path.glob(".restored-profile.restore-stage-*"))


def test_terminal_history_failure_before_publish_keeps_isolated_stage(tmp_path, monkeypatch):
    bundle, manifest_sha256, payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch, failure_point="append")
    calls = 0

    def fail_second_verification(bundle_dir, *, expected_manifest_sha256=None):
        nonlocal calls
        calls += 1
        if calls == 1:
            return _controlled_verifier(
                bundle_dir,
                expected_manifest_sha256=expected_manifest_sha256,
            )
        return ProfileBackupVerification(
            "INCOMPLETE", "HASH_MATCH_ONLY", False, manifest_sha256,
            ("CONTROLLED_RECHECK_FAILURE",),
        )

    monkeypatch.setattr(restore_stage, "_verify_profile_backup", fail_second_verification)
    destination = tmp_path / "restored-profile"

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_ATTEMPT_TERMINAL_FAILED"
    assert raised.value.destination_published is False
    assert raised.value.stage_path is not None
    assert calls == 2
    assert not destination.exists()
    stage = Path(raised.value.stage_path)
    assert stage.is_dir()
    for relative, expected in payloads.items():
        assert (stage / relative).read_bytes() == expected
    assert not (stage / "restore_pending.json").exists()
    assert attempt_calls[-1]["kind"] == "terminal"
    assert attempt_calls[-1]["outcome"] == "REJECTED"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_NOT_ELIGIBLE"


def test_success_terminal_history_failure_keeps_published_target_pending(tmp_path, monkeypatch):
    bundle, manifest_sha256, payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch, failure_point="append")
    _use_controlled_verifier(monkeypatch)
    destination = tmp_path / "restored-profile"

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
            expected_manifest_sha256=manifest_sha256,
        )

    assert raised.value.code == "PROFILE_RESTORE_ATTEMPT_TERMINAL_FAILED"
    assert raised.value.destination_published is True
    assert raised.value.stage_path is None
    assert destination.is_dir()
    for relative, expected in payloads.items():
        if relative != "paper-profile.json":
            assert (destination / relative).read_bytes() == expected
    marker = json.loads((destination / "restore_pending.json").read_text(encoding="utf-8"))
    source_manifest = parse_paper_profile(payloads["paper-profile.json"])
    restored_raw = (destination / "paper-profile.json").read_bytes()
    assert marker == {
        "schema_id": "AQN-PROFILE-RESTORE-PENDING/2",
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": manifest_sha256,
        "source_profile_manifest_sha256": hashlib.sha256(
            payloads["paper-profile.json"]
        ).hexdigest(),
        "restored_profile_manifest_sha256": hashlib.sha256(restored_raw).hexdigest(),
        "source_profile_binding": source_manifest.profile_binding,
        "target_profile_binding": profile_binding(destination),
        "profile_id": source_manifest.profile_id,
        "account_id": source_manifest.account_id,
    }
    assert restore_stage.verify_restore_pending_marker(destination) == "PENDING"
    assert restore_stage.restore_pending_blocks_execution(destination) is True
    assert attempt_calls[-1]["outcome"] == "SUCCEEDED"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_COMPLETED"
    assert not list(tmp_path.glob(".restored-profile.restore-stage-*"))


def test_pending_marker_write_failure_never_publishes_destination(tmp_path, monkeypatch):
    bundle, _manifest_sha256, payloads = _controlled_bundle(tmp_path)
    attempt_calls = _use_controlled_attempt_history(monkeypatch)
    _use_controlled_verifier(monkeypatch)
    original_write = restore_stage._write_exclusive

    def fail_pending_marker(path, raw):
        if Path(path).name == "restore_pending.json":
            raise OSError("controlled marker write failure")
        return original_write(path, raw)

    monkeypatch.setattr(restore_stage, "_write_exclusive", fail_pending_marker)
    destination = tmp_path / "restored-profile"

    with pytest.raises(ProfileRestoreStageError) as raised:
        restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=bundle,
            destination_profile_root=destination,
        )

    assert raised.value.code == "PROFILE_RESTORE_MARKER_WRITE_FAILED"
    assert raised.value.destination_published is False
    assert raised.value.stage_path is not None
    assert not destination.exists()
    stage = Path(raised.value.stage_path)
    assert stage.is_dir()
    for relative, expected in payloads.items():
        if relative != "paper-profile.json":
            assert (stage / relative).read_bytes() == expected
    staged_profile = parse_paper_profile((stage / "paper-profile.json").read_bytes())
    assert staged_profile.profile_binding == restore_stage._profile_binding_for_new_root(
        destination
    )
    assert not (stage / "restore_pending.json").exists()
    assert attempt_calls[-1]["kind"] == "terminal"
    assert attempt_calls[-1]["outcome"] == "FAILED"
    assert attempt_calls[-1]["reason_code"] == "RESTORE_STAGE_FAILED"
    assert restore_stage.verify_restore_pending_marker(destination) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(destination) is True


def test_restore_pending_marker_verifier_distinguishes_absent_and_exact_pending(tmp_path):
    profile_root = tmp_path / "profile"
    profile_root.mkdir()

    assert restore_stage.verify_restore_pending_marker(profile_root) == "ABSENT"
    assert restore_stage.restore_pending_blocks_execution(profile_root) is False

    (profile_root / "restore_pending.json").write_bytes(_pending_marker_bytes())
    assert restore_stage.verify_restore_pending_marker(profile_root) == "PENDING"
    assert restore_stage.restore_pending_blocks_execution(profile_root) is True


@pytest.mark.parametrize("raw", [
    b"{",
    _pending_marker_bytes(state="ACTIVE"),
    _pending_marker_bytes(runtime_state="RUNNING"),
    _pending_marker_bytes(activation_authorized=True),
    _pending_marker_bytes(source_manifest_sha256="short"),
    _pending_marker_bytes(extra="not-allowed"),
    b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/1","schema_id":"bad",'
    b'"state":"RESTORE_PENDING","runtime_state":"STOPPED",'
    b'"activation_authorized":false,"source_manifest_sha256":"' + b"a" * 64 + b'"}',
])
def test_malformed_restore_pending_marker_fails_closed(tmp_path, raw):
    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    (profile_root / "restore_pending.json").write_bytes(raw)

    assert restore_stage.verify_restore_pending_marker(profile_root) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(profile_root) is True


def test_unreadable_or_unsafe_restore_pending_marker_fails_closed(tmp_path, monkeypatch):
    profile_root = tmp_path / "profile"
    profile_root.mkdir()
    marker = profile_root / "restore_pending.json"
    marker.write_bytes(_pending_marker_bytes())
    original_open = Path.open

    def deny_marker_read(path, *args, **kwargs):
        if path == marker:
            raise PermissionError("controlled unreadable marker")
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", deny_marker_read)
    assert restore_stage.verify_restore_pending_marker(profile_root) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(profile_root) is True


def test_missing_profile_root_fails_closed_for_entry_predicate(tmp_path):
    missing_root = tmp_path / "missing-profile"
    assert restore_stage.verify_restore_pending_marker(missing_root) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(missing_root) is True
