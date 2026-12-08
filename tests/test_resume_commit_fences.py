"""Original Ledger/Scheduler commit boundaries; isolated SYNTHETIC controls only."""
import json
import hashlib
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path
import tempfile

import pytest

from aq_next.persistence.ledger import (
    LedgerCutEvidence, LedgerError, PaperLedgerStore, canonical,
)
from aq_next.persistence.profile_backup import (
    ProfileBackupCutEvidence, ProfileBackupOwnerEvidence,
    ProfileBackupRootIdentity, _owner_evidence_sha256,
)
from aq_next.persistence.profile_cut_authority import (
    ProfileCutReceipt,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.paper_profile import profile_binding
from aq_next.paper_scheduler import PaperSchedulerError
from test_transaction_ledger import (
    SyntheticFixedFee, VirtualClock, _ACTIVE_PROFILE_LEASE, evidence, make, terms,
)
from test_paper_scheduler import _new


@pytest.fixture(autouse=True)
def _isolated_transaction_ledger_profile_lease(tmp_path):
    """Pass an exact TEST ProfileLease to the reused original Ledger factory."""
    with ProfileLease.acquire(tmp_path) as lease:
        token = _ACTIVE_PROFILE_LEASE.set(lease)
        try:
            yield lease
        finally:
            _ACTIVE_PROFILE_LEASE.reset(token)


def test_ledger_revocation_at_original_fault_rolls_back_new_resume(tmp_path):
    ledger, _ = make(tmp_path)
    ledger.control('pause-for-fence', 1, 'pause')
    before = ledger.snapshot()
    revoked = []

    def final_check():
        if revoked:
            raise LedgerError('PAPER_RUNTIME_QUALIFICATION_REVOKED')

    def revoke(stage):
        if stage == 'before_commit':
            revoked.append(stage)

    ledger.fault = revoke
    with pytest.raises(LedgerError, match='PAPER_RUNTIME_QUALIFICATION_REVOKED'):
        ledger.control('resume-revoked', before['version'], 'resume', resume_mutation_guard=final_check)
    ledger.fault = lambda _: None
    assert ledger.snapshot() == before
    assert ledger.command_receipt('resume-revoked')['status'] == 'ABSENT'
    assert revoked == ['before_commit']


def test_durable_resume_replay_does_not_call_fresh_guard_or_restore_later_stop(tmp_path):
    ledger, _ = make(tmp_path)
    old = ledger.command_receipt('start')['result']
    ledger.control('later-stop', 1, 'stop')
    before = ledger.snapshot()

    def forbidden():
        raise AssertionError('old receipt was subjected to fresh qualification')

    assert ledger.control('start', 0, 'resume', resume_mutation_guard=forbidden) == old
    assert ledger.snapshot() == before
    assert ledger.snapshot()['new_enabled'] is False
    with pytest.raises(LedgerError, match='IDEMPOTENCY_CONFLICT'):
        ledger.control('start', before['version'], 'resume', resume_mutation_guard=forbidden)
    assert ledger.snapshot() == before


def test_scheduler_final_guard_rollback_keeps_pause_and_no_activation_receipt(tmp_path):
    _, lease, scheduler, _ = _new(tmp_path)
    try:
        scheduler.control('pause', 'PAUSE')
        before = scheduler.status()
        before_head = scheduler._read_verified()['head']
        calls = []

        def revoked():
            calls.append('final-activation')
            raise LedgerError('PAPER_RUNTIME_QUALIFICATION_REVOKED')

        with pytest.raises(LedgerError, match='PAPER_RUNTIME_QUALIFICATION_REVOKED'):
            scheduler.control('new-activation', 'ACTIVATE', activation_guard=revoked)
        assert calls == ['final-activation']
        assert scheduler.status() == before
        assert scheduler._read_verified()['head'] == before_head
        assert scheduler.control_receipt('new-activation', 'ACTIVATE') is None
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_old_receipt_is_pure_and_fresh_activation_uses_current_guard(tmp_path):
    _, lease, scheduler, _ = _new(tmp_path)
    try:
        old = scheduler.control('old-activation', 'ACTIVATE')
        scheduler.control('user-stop', 'STOP')
        before = scheduler.status()
        before_head = scheduler._read_verified()['head']
        assert before['plan_state'] == 'STOPPED'

        def forbidden():
            raise AssertionError('prior receipt needs no new activation authority')

        assert scheduler.control_receipt('old-activation', 'ACTIVATE') == old
        assert scheduler.control('old-activation', 'ACTIVATE', activation_guard=forbidden) == old
        with pytest.raises(PaperSchedulerError, match='IDEMPOTENCY_CONFLICT'):
            scheduler.control_receipt('user-stop', 'ACTIVATE')
        assert scheduler.status() == before
        assert scheduler._read_verified()['head'] == before_head

        calls = []

        def revoked():
            calls.append('revoked')
            raise LedgerError('PAPER_RUNTIME_QUALIFICATION_REVOKED')

        with pytest.raises(LedgerError, match='PAPER_RUNTIME_QUALIFICATION_REVOKED'):
            scheduler.control('revoked-activation', 'ACTIVATE', activation_guard=revoked)
        assert calls == ['revoked']
        assert scheduler.control_receipt('revoked-activation', 'ACTIVATE') is None
        assert scheduler.status() == before
        assert scheduler._read_verified()['head'] == before_head

        # Normal STOP persists until a distinct admitted start. It does not
        # permanently bar explicit activation, unlike an active emergency latch.
        result = scheduler.control(
            'approved-activation', 'ACTIVATE',
            activation_guard=lambda: calls.append('approved'),
        )
        assert calls == ['revoked', 'approved']
        assert result == {'plan_state': 'ACTIVE', 'manifest_version': before['manifest_version']}
        assert scheduler.status()['plan_state'] == 'ACTIVE'
        assert scheduler.control_receipt('approved-activation', 'ACTIVATE') == result
        assert scheduler.control('approved-activation', 'ACTIVATE', activation_guard=forbidden) == result
        after_head = scheduler._read_verified()['head']
        assert after_head[0] == before_head[0] + 1 and after_head[1] != before_head[1]
    finally:
        scheduler.close()
        lease.close()


def test_scheduler_emergency_latch_rejects_fresh_activation_before_guard(tmp_path):
    _, lease, scheduler, _ = _new(tmp_path)
    try:
        scheduler.assert_emergency_stop('emergency-stop', 'controlled emergency stop')
        before = scheduler.status()
        before_head = scheduler._read_verified()['head']

        def forbidden():
            raise AssertionError('an activation guard cannot release the emergency stop')

        with pytest.raises(PaperSchedulerError, match='PAPER_EMERGENCY_STOP_ACTIVE'):
            scheduler.control('emergency-activation', 'ACTIVATE', activation_guard=forbidden)
        assert scheduler.emergency_stop_status()['active'] is True
        assert scheduler.control_receipt('emergency-activation', 'ACTIVATE') is None
        assert scheduler.status() == before
        assert scheduler._read_verified()['head'] == before_head
    finally:
        scheduler.close()
        lease.close()


def test_original_ledger_writer_is_drained_by_snapshot_cut_and_rejected_inside_it(tmp_path):
    ledger, _ = make(tmp_path)
    lease = ledger.profile_lease
    initial = ledger.snapshot()
    writer_entered_commit = threading.Event()
    release_writer = threading.Event()
    cut_entered = threading.Event()
    release_cut = threading.Event()
    outcome = {}

    def hold_first_before_commit(stage):
        if stage == "before_commit" and not writer_entered_commit.is_set():
            writer_entered_commit.set()
            if not release_writer.wait(5.0):
                raise AssertionError("test did not release the admitted Ledger commit")

    ledger.fault = hold_first_before_commit

    def commit_before_cut():
        try:
            outcome["before"] = ledger.control(
                "snapshot-cut-before", initial["version"], "pause",
            )
        except BaseException as exc:  # surfaced in the parent assertion below
            outcome["before_error"] = exc

    def take_cut():
        try:
            with lease.snapshot_barrier(timeout_seconds=4.0) as cut:
                lease.assert_snapshot_cut(cut)
                facts = PaperLedgerStore.inspect_cold_copy(
                    ledger.path, expected_account_id=initial["account_id"],
                )["facts"]
                outcome["cut_version"] = facts["ledger_version"]
                outcome["cut_head"] = facts["audit_head"]
                try:
                    ledger.control(
                        "snapshot-cut-during", initial["version"] + 1, "pause",
                    )
                except LedgerError as exc:
                    outcome["during_code"] = exc.code
                else:
                    outcome["during_code"] = "COMMITTED"
                cut_entered.set()
                if not release_cut.wait(5.0):
                    raise AssertionError("test did not release the active Ledger cut")
        except BaseException as exc:  # surfaced in the parent assertion below
            outcome["cut_error"] = exc
            cut_entered.set()

    writer = threading.Thread(target=commit_before_cut, daemon=True)
    cutter = threading.Thread(target=take_cut, daemon=True)
    writer.start()
    try:
        assert writer_entered_commit.wait(2.0)
        cutter.start()
        deadline = time.monotonic() + 2.0
        while lease._snapshot_state != lease._SNAPSHOT_DRAINING and time.monotonic() < deadline:
            time.sleep(0.001)
        assert lease._snapshot_state == lease._SNAPSHOT_DRAINING
        assert not cut_entered.is_set()  # the admitted commit must finish first
        release_writer.set()
        assert cut_entered.wait(3.0)
        assert "before_error" not in outcome
        assert "cut_error" not in outcome
        assert outcome["before"]["version"] == outcome["cut_version"]
        assert outcome["during_code"] == "PROFILE_SNAPSHOT_BUSY"
        assert outcome["cut_head"]["sequence"] >= 1
    finally:
        release_writer.set()
        release_cut.set()
        writer.join(timeout=2.0)
        if cutter.ident is not None:
            cutter.join(timeout=2.0)

    assert not writer.is_alive()
    assert not cutter.is_alive()
    after = ledger.snapshot()
    assert after["version"] == outcome["cut_version"]
    committed = ledger.control("snapshot-cut-after", after["version"], "pause")
    assert committed["version"] == after["version"] + 1
    assert ledger.command_receipt("snapshot-cut-during")["status"] == "ABSENT"


def _owner_cut_ledger(root, lease, *, account_id="stage4-owner-account"):
    ledger = PaperLedgerStore(
        Path(root) / "paper.sqlite3",
        policies={"fixed@1": SyntheticFixedFee()},
        calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
        profile_lease=lease,
        clock=VirtualClock(),
    )
    ledger.initialize(account_id, "2000.00", origin="SYNTHETIC")
    ledger.control("stage4-start", 0, "resume")
    return ledger


def _cut_owner_evidence_context(cut):
    row = cut.to_owner_row()
    root = cut.source_root_identity
    owner = ProfileBackupOwnerEvidence(
        owner_id=row["owner_id"],
        schema_id=row["schema_id"],
        schema_version=row["schema_version"],
        owned_paths=tuple(row["owned_paths"]),
        disposition=row["disposition"],
        head_sha256=row["head_sha256"],
        validation_result=row["validation_result"],
    )
    source_evidence = ProfileBackupCutEvidence(
        manifest_schema="AQN-PROFILE-BACKUP-MANIFEST/8",
        manifest_sha256="a" * 64,
        inventory_sha256="b" * 64,
        profile_id="stage4-component-profile",
        account_id=cut.account_id,
        profile_binding_sha256=root["profile_binding_sha256"],
        source_root_identity=ProfileBackupRootIdentity(**root),
        lease_cut_generation=cut.profile_lease_generation,
        owners=(owner,),
        owner_evidence_sha256=_owner_evidence_sha256((owner,)),
    )
    receipt = ProfileCutReceipt(
        schema_id="AQN-PROFILE-CUT-RECEIPT/1",
        scope="PRODUCTION",
        authority_id="component-test-authority",
        key_id="component-test-key",
        cut_id="component-test-cut",
        cut_generation=1,
        issued_sequence=1,
        manifest_schema=source_evidence.manifest_schema,
        manifest_sha256=source_evidence.manifest_sha256,
        inventory_sha256=source_evidence.inventory_sha256,
        profile_id=source_evidence.profile_id,
        account_id=source_evidence.account_id,
        profile_binding_sha256=source_evidence.profile_binding_sha256,
        source_volume_id=source_evidence.source_root_identity.volume_id,
        source_file_id=source_evidence.source_root_identity.file_id,
        lease_cut_generation=source_evidence.lease_cut_generation,
        owner_evidence_sha256=source_evidence.owner_evidence_sha256,
        signature="component-only-not-verified",
    )
    # Component fixtures carry data only. They deliberately do not mint an
    # Authority revalidation wrapper or claim that these synthetic receipt
    # fields were signed or cold-verified.
    return receipt, source_evidence


def test_ledger_cut_evidence_requires_the_exact_active_snapshot_token(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    ledger.control("stage4-stop", 1, "pause")

    with pytest.raises(LedgerError, match="PROFILE_SNAPSHOT_CUT_INVALID"):
        ledger.capture_cut_evidence(object(), expected_account_id="stage4-owner-account")
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )
        assert type(cut) is LedgerCutEvidence
        assert cut.profile_lease_generation == cut_token.generation
        assert cut.verified_head["sequence"] == 3
        owner_row = cut.to_owner_row()
        assert cut.to_owner_row() == {
            "owner_id": "PaperLedgerStore",
            "schema_id": "PaperLedgerStore._load/1",
            "schema_version": 1,
            "owned_paths": ["paper.sqlite3"],
            "disposition": "INITIALIZED",
            "head_sha256": owner_row["head_sha256"],
            "validation_result": "PASS",
        }
        assert len(owner_row["head_sha256"]) == 64
        assert all(character in "0123456789abcdef" for character in owner_row["head_sha256"])
        with pytest.raises(LedgerError, match="LEDGER_OWNER_EVIDENCE_CONSTRUCTOR_PRIVATE"):
            LedgerCutEvidence(None, {})
    with pytest.raises(LedgerError, match="PROFILE_SNAPSHOT_CUT_INVALID"):
        ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )


def test_ledger_successor_accepts_same_stopped_head_and_legal_append(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    ledger.control("stage4-stop", 1, "pause")
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )

    same = ledger.verify_owner_successor(cut)
    same.assert_current(target_profile_lease=lease)
    assert same.to_owner_row()["head_sha256"] != cut.to_owner_row()["head_sha256"]
    assert same._record()["successor_kind"] == "SAME_HEAD_IDENTICAL"

    ledger.control("stage4-stop-again", 2, "stop")
    appended = ledger.verify_owner_successor(cut)
    assert appended._record()["successor_kind"] == "LEGAL_APPEND_DESCENDANT"
    assert appended._record()["verified_head"]["sequence"] > cut.verified_head["sequence"]
    appended.assert_current(target_profile_lease=lease)
    ledger.control("stage4-stop-once-more", 3, "stop")
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_STALE"):
        appended.assert_current(target_profile_lease=lease)


def test_ledger_successor_rejects_cross_account_and_tampered_chain(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    ledger.control("stage4-stop", 1, "pause")
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )

    with tempfile.TemporaryDirectory(prefix="aqn-stage4-other-account-") as other_root:
        with ProfileLease.acquire(other_root) as other_lease:
            other = _owner_cut_ledger(other_root, other_lease, account_id="different-account")
            other.control("other-stop", 1, "pause")
            with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_ACCOUNT_MISMATCH"):
                other.verify_owner_successor(cut)

    with lease.commit_operation(), lease.sqlite_connection_scope():
        with sqlite3.connect(ledger.path) as db:
            db.execute(
                "UPDATE audit SET digest=? WHERE seq=(SELECT MAX(seq) FROM audit)",
                ("f" * 64,),
            )
    with pytest.raises(LedgerError, match="AUDIT_CHAIN_INVALID"):
        ledger.verify_owner_successor(cut)


def test_ledger_successor_rejects_truncated_chain(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    ledger.control("stage4-stop", 1, "pause")
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )

    with lease.commit_operation(), lease.sqlite_connection_scope():
        with sqlite3.connect(ledger.path) as db:
            db.execute("DELETE FROM audit WHERE seq=(SELECT MAX(seq) FROM audit)")
    with pytest.raises(LedgerError, match="STATE_AUDIT_MISMATCH"):
        ledger.verify_owner_successor(cut)


def test_ledger_successor_rejects_an_expired_exact_lease():
    with tempfile.TemporaryDirectory(prefix="aqn-stage4-expired-lease-") as root:
        lease = ProfileLease.acquire(root)
        ledger = _owner_cut_ledger(root, lease)
        ledger.control("stage4-stop", 1, "pause")
        with lease.snapshot_barrier() as cut_token:
            cut = ledger.capture_cut_evidence(
                cut_token, expected_account_id="stage4-owner-account",
            )
        lease.close()
        with pytest.raises(LedgerError, match="PROFILE_LEASE_NOT_OWNER"):
            ledger.verify_owner_successor(cut)


def test_unsigned_cut_revalidation_wrapper_is_rejected_in_fresh_process(tmp_path):
    source_lease = _ACTIVE_PROFILE_LEASE.get()
    source = _owner_cut_ledger(tmp_path, source_lease)
    source.control("stage4-stop", 1, "pause")
    with source_lease.snapshot_barrier() as cut_token:
        cut = source.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )
        cut_bundle_ledger = tmp_path.parent / f"{tmp_path.name}-bundle" / "objects" / "paper.sqlite3"
        cut_bundle_ledger.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source.path, cut_bundle_ledger)
    recomputed_row = PaperLedgerStore.recompute_cut_owner_row_from_cold_copy(
        cut_ledger_path=cut_bundle_ledger,
        expected_account_id=cut.account_id,
        source_root_identity=cut.source_root_identity,
        profile_lease_generation=cut.profile_lease_generation,
    )
    assert recomputed_row == cut.to_owner_row()
    source.control("stage4-stop-after-cut", 2, "stop")

    target_root = tmp_path.parent / f"{tmp_path.name}-restored"
    target_root.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source.path, target_root / "paper.sqlite3")
    receipt, evidence = _cut_owner_evidence_context(cut)
    row = cut.to_owner_row()
    context_json = json.dumps({
        "account_id": evidence.account_id,
        "manifest_sha256": evidence.manifest_sha256,
        "inventory_sha256": evidence.inventory_sha256,
        "profile_id": evidence.profile_id,
        "profile_binding_sha256": evidence.profile_binding_sha256,
        "root": {
            "profile_binding_sha256": evidence.source_root_identity.profile_binding_sha256,
            "volume_id": evidence.source_root_identity.volume_id,
            "file_id": evidence.source_root_identity.file_id,
        },
        "lease_cut_generation": evidence.lease_cut_generation,
        "owner_row": row,
        "owner_evidence_sha256": evidence.owner_evidence_sha256,
        "receipt": {
            "schema_id": receipt.schema_id,
            "scope": receipt.scope,
            "authority_id": receipt.authority_id,
            "key_id": receipt.key_id,
            "cut_id": receipt.cut_id,
            "cut_generation": receipt.cut_generation,
            "issued_sequence": receipt.issued_sequence,
            "manifest_schema": receipt.manifest_schema,
            "manifest_sha256": receipt.manifest_sha256,
            "inventory_sha256": receipt.inventory_sha256,
            "profile_id": receipt.profile_id,
            "account_id": receipt.account_id,
            "profile_binding_sha256": receipt.profile_binding_sha256,
            "source_volume_id": receipt.source_volume_id,
            "source_file_id": receipt.source_file_id,
            "lease_cut_generation": receipt.lease_cut_generation,
            "owner_evidence_sha256": receipt.owner_evidence_sha256,
            "signature": receipt.signature,
        },
        "authority_sequence": 1,
        "cut_generation": receipt.cut_generation,
        "cut_ledger_path": str(cut_bundle_ledger),
        "target_root": str(target_root),
    })
    script = r'''
import json, os
from pathlib import Path
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore
from aq_next.persistence.profile_backup import (
    ProfileBackupCutEvidence, ProfileBackupOwnerEvidence, ProfileBackupRootIdentity,
)
from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthorityError, ProfileCutReceipt, ProfileCutRevalidation,
)
from aq_next.persistence.profile_lease import ProfileLease
c=json.loads(os.environ["AQN_LEDGER_CUT_CONTEXT"])
r=c["owner_row"]
o=ProfileBackupOwnerEvidence(
    owner_id=r["owner_id"], schema_id=r["schema_id"], schema_version=r["schema_version"],
    owned_paths=tuple(r["owned_paths"]), disposition=r["disposition"],
    head_sha256=r["head_sha256"], validation_result=r["validation_result"],
)
e=ProfileBackupCutEvidence(
    manifest_schema="AQN-PROFILE-BACKUP-MANIFEST/8", manifest_sha256=c["manifest_sha256"],
    inventory_sha256=c["inventory_sha256"], profile_id=c["profile_id"], account_id=c["account_id"],
    profile_binding_sha256=c["profile_binding_sha256"],
    source_root_identity=ProfileBackupRootIdentity(**c["root"]),
    lease_cut_generation=c["lease_cut_generation"], owners=(o,),
    owner_evidence_sha256=c["owner_evidence_sha256"],
)
try:
    ProfileCutRevalidation(
        receipt=ProfileCutReceipt(**c["receipt"]), source_evidence=e,
        authority_sequence=c["authority_sequence"], cut_generation=c["cut_generation"],
    )
except ProfileCutAuthorityError as exc:
    constructor_code=exc.code
else:
    raise SystemExit("public unsigned wrapper construction was accepted")
# Exercise the Ledger consumer against a caller-forged exact-type object even
# if a caller bypasses the dataclass constructor. The Authority verifier must
# reject before Ledger can mint its owner evidence.
r=object.__new__(ProfileCutRevalidation)
object.__setattr__(r, "receipt", ProfileCutReceipt(**c["receipt"]))
object.__setattr__(r, "source_evidence", e)
object.__setattr__(r, "authority_sequence", c["authority_sequence"])
object.__setattr__(r, "cut_generation", c["cut_generation"])
with ProfileLease.acquire(c["target_root"]) as lease:
    ledger=PaperLedgerStore(Path(c["target_root"])/"paper.sqlite3", policies={}, calendars={}, profile_lease=lease)
    try:
        PaperLedgerStore.reverify_cut_evidence(
            cut_ledger_path=c["cut_ledger_path"], authority_verified_cut_evidence=r,
            authority_verified_owner_row=o,
        )
    except LedgerError as exc:
        print(json.dumps({"constructor": constructor_code, "ledger": exc.code}))
    else:
        raise SystemExit("unsigned cut revalidation was accepted")
'''
    env = dict(**__import__("os").environ)
    env["AQN_LEDGER_CUT_CONTEXT"] = context_json
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).resolve().parents[1],
        env=env,
        text=True,
        capture_output=True,
        timeout=20,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    decoded = json.loads(result.stdout.strip())
    assert decoded == {
        "constructor": "PROFILE_CUT_REVALIDATION_UNVERIFIED",
        "ledger": "LEDGER_CUT_AUTHORITY_CONTEXT_INVALID",
    }


def test_ledger_v8_owner_row_proves_file_absence_and_rejects_sidecars(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    expected_account_id = "stage4-owner-account"
    path = tmp_path / "paper.sqlite3"
    ledger = PaperLedgerStore(
        path,
        policies={"fixed@1": SyntheticFixedFee()},
        calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
        profile_lease=lease,
        clock=VirtualClock(),
    )
    assert not path.exists()
    cold_root = tmp_path / "cold-absent-ledger"
    cold_root.mkdir()
    cold_path = cold_root / "paper.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = ledger.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = {
            "profile_binding_sha256": profile_binding(lease.profile_root),
            "volume_id": str(lease._root_identity[0]),
            "file_id": str(lease._root_identity[1]),
        }
    cold_row = PaperLedgerStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "PaperLedgerStore._load/1",
        "owner_id": "PaperLedgerStore",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "paper.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "PaperLedgerStore",
        "schema_id": "PaperLedgerStore._load/1",
        "schema_version": 1,
        "owned_paths": [],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest(),
        "validation_result": "PASS",
    }
    assert source_row == cold_row == expected_row
    assert not path.exists() and not cold_path.exists()
    for suffix in ("-journal", "-wal", "-shm"):
        source_sidecar = Path(str(path) + suffix)
        source_sidecar.write_bytes(b"sidecar-only")
        try:
            with lease.snapshot_barrier() as sidecar_cut:
                with pytest.raises(LedgerError):
                    ledger.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(LedgerError):
                PaperLedgerStore.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)


def test_ledger_v8_initialized_wrapper_preserves_specialized_owner_row(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    expected_account_id = "stage4-owner-account"
    with lease.snapshot_barrier() as cut:
        wrapper_row = ledger.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        specialized_row = ledger.capture_cut_evidence(
            cut, expected_account_id=expected_account_id,
        ).to_owner_row()
    assert wrapper_row == specialized_row
    assert wrapper_row["disposition"] == "INITIALIZED"
    assert wrapper_row["owned_paths"] == ["paper.sqlite3"]


def test_ledger_successor_rejects_post_cut_fill_even_if_finally_stopped(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )

    before = ledger.snapshot()
    order_terms = terms()
    accepted = ledger.accept("after-cut-buy", before["version"], order_terms)
    ledger.clock.value = "2026-09-15T16:01:00+08:00"
    filled = ledger.confirm(
        "after-cut-fill", accepted["version"], accepted["order_id"],
        evidence(order_terms),
    )
    stopped = ledger.control("after-cut-stop", filled["version"], "stop")
    after = ledger.snapshot()
    assert before["new_enabled"] is True
    assert after["new_enabled"] is False
    assert after["cash"] != before["cash"]
    assert after["orders"][accepted["order_id"]]["state"] == "FILLED"

    with lease.snapshot_barrier() as target_token:
        with pytest.raises(
            LedgerError, match="LEDGER_OWNER_SUCCESSOR_FINANCIAL_HISTORY_CHANGED",
        ):
            ledger.verify_owner_successor(cut, target_snapshot_cut=target_token)


def test_ledger_successor_allows_cut_order_cancel_and_stop_only(tmp_path):
    from aq_next.persistence.ledger import instant

    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    order_terms = terms()
    accepted = ledger.accept("before-cut-buy", 1, order_terms)
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )
    cut_record_before = canonical(cut._record())
    source_cash = ledger.snapshot()["cash"]
    source_realized_pnl = ledger.snapshot()["realized_pnl"]
    source_lots = ledger.snapshot()["lots"]
    source_freeze_at = ledger.snapshot()["orders"][accepted["order_id"]]["freeze_at"]
    assert type(source_freeze_at) is str
    source_freeze = instant(source_freeze_at)

    stopped = ledger.control("after-cut-stop", accepted["version"], "stop")
    cancelled = ledger.cancel(
        "after-cut-cancel", stopped["version"], accepted["order_id"],
    )
    assert cancelled["state"] == "CANCELLED"
    assert instant(cancelled["must_commit_before"]) <= source_freeze
    assert instant(cancelled["durable_at_upper"]) < instant(cancelled["must_commit_before"])
    target_before_replay = ledger.snapshot()
    assert target_before_replay["new_enabled"] is False
    assert target_before_replay["cash"] == source_cash
    assert target_before_replay["realized_pnl"] == source_realized_pnl
    assert target_before_replay["lots"] == source_lots
    assert target_before_replay["orders"][accepted["order_id"]]["state"] == "CANCELLED"

    def audit_marker():
        with ledger._read_connection() as db:
            db.execute("BEGIN")
            audit = db.execute(
                "SELECT COUNT(*),COALESCE(MAX(seq),0),"
                "COALESCE((SELECT digest FROM audit ORDER BY seq DESC LIMIT 1),'') "
                "FROM audit"
            ).fetchone()
            commands = db.execute("SELECT COUNT(*) FROM commands").fetchone()[0]
            return audit, commands

    audit_before_replay = audit_marker()
    assert ledger.cancel(
        "after-cut-cancel", stopped["version"], accepted["order_id"],
    ) == cancelled
    assert audit_marker() == audit_before_replay
    assert ledger.snapshot() == target_before_replay
    assert canonical(cut._record()) == cut_record_before

    with lease.snapshot_barrier() as target_token:
        proof = ledger.verify_owner_successor(cut, target_snapshot_cut=target_token)
        proof.assert_current(
            target_profile_lease=lease, target_snapshot_cut=target_token,
        )
    assert proof._record()["successor_kind"] == "LEGAL_APPEND_DESCENDANT"


def test_ledger_successor_rejects_durability_upper_before_precommit_lower(tmp_path):
    from datetime import timedelta

    from aq_next.persistence.ledger import (
        _validate_ledger_owner_successor_transition, instant,
    )

    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    accepted = ledger.accept("precommit-lower-buy", 1, terms())
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )
    stopped = ledger.control("precommit-lower-stop", accepted["version"], "stop")
    ledger.cancel("precommit-lower-cancel", stopped["version"], accepted["order_id"])
    cut_record = cut._record()
    with ledger._read_connection() as db:
        db.execute("BEGIN")
        target_state = ledger._load(db)
        suffix = db.execute(
            "SELECT seq,body FROM audit WHERE seq>? ORDER BY seq",
            (cut_record["verified_head"]["sequence"],),
        ).fetchall()

    precommit_index = next(
        index for index, (_sequence, raw) in enumerate(suffix)
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    )
    precommit = json.loads(suffix[precommit_index][1])
    assert precommit["details"]["upper"] == precommit["details"]["lower"]
    precommit_lower = instant(precommit["details"]["lower"])
    durability_index = next(
        index for index, (_sequence, raw) in enumerate(suffix)
        if json.loads(raw).get("action") == "DURABILITY_OBSERVATION"
    )
    baseline = cut_record["successor_baseline"]

    # A complete real Ledger API successor is the positive baseline.
    _validate_ledger_owner_successor_transition(baseline, target_state, suffix)

    # Equal lower/upper boundary is legal under _read_clock's non-regression
    # rule and remains accepted by successor validation.
    equal_suffix = _rewrite_owner_successor_command_result(
        suffix, durability_index,
        updates={"durable_at_upper": precommit_lower.isoformat()},
    )
    _validate_ledger_owner_successor_transition(baseline, target_state, equal_suffix)

    regressed_suffix = _rewrite_owner_successor_command_result(
        suffix, durability_index,
        updates={
            "durable_at_upper": (precommit_lower - timedelta(seconds=1)).isoformat(),
        },
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(
            baseline, target_state, regressed_suffix,
        )


def _ledger_two_cancel_owner_successor(
    tmp_path, *, first_lower, first_upper, second_lower, second_upper,
):
    from aq_next.persistence.ledger import ClockReading

    lease = _ACTIVE_PROFILE_LEASE.get()
    ledger = _owner_cut_ledger(tmp_path, lease)
    small_terms = terms(quantity=50)
    first = ledger.accept("clock-order-first-buy", 1, small_terms)
    second = ledger.accept(
        "clock-order-second-buy", first["version"], small_terms,
    )
    with lease.snapshot_barrier() as cut_token:
        cut = ledger.capture_cut_evidence(
            cut_token, expected_account_id="stage4-owner-account",
        )
    cut_record = cut._record()
    stopped = ledger.control("clock-order-stop", second["version"], "stop")

    class MutableIntervalClock:
        def __init__(self, lower, upper):
            self.lower = lower
            self.upper = upper

        def __call__(self):
            return ClockReading(self.lower, self.upper, "SYNTHETIC")

    clock = MutableIntervalClock(first_lower, first_upper)
    ledger.clock = clock
    first_cancel = ledger.cancel(
        "clock-order-cancel-first", stopped["version"], first["order_id"],
    )
    clock.lower = second_lower
    clock.upper = second_upper
    second_cancel = ledger.cancel(
        "clock-order-cancel-second", first_cancel["version"], second["order_id"],
    )
    with ledger._read_connection() as db:
        db.execute("BEGIN")
        target_state = ledger._load(db)
        suffix = db.execute(
            "SELECT seq,body FROM audit WHERE seq>? ORDER BY seq",
            (cut_record["verified_head"]["sequence"],),
        ).fetchall()
    with lease.snapshot_barrier() as target_cut:
        proof = ledger.verify_owner_successor(cut, target_snapshot_cut=target_cut)
        proof.assert_current(
            target_profile_lease=lease, target_snapshot_cut=target_cut,
        )
    assert first_cancel["state"] == second_cancel["state"] == "CANCELLED"
    assert proof._record()["successor_kind"] == "LEGAL_APPEND_DESCENDANT"
    return cut_record, target_state, suffix


def _capture_two_cancel_owner_successor(tmp_path, monkeypatch):
    from datetime import datetime, timedelta

    captured = {}
    original_factory = _owner_cut_ledger

    def capture_factory(*args, **kwargs):
        ledger = original_factory(*args, **kwargs)
        original_capture = ledger.capture_cut_evidence

        def capture(*capture_args, **capture_kwargs):
            cut = original_capture(*capture_args, **capture_kwargs)
            captured["cut"] = cut
            return cut

        ledger.capture_cut_evidence = capture
        captured["ledger"] = ledger
        return ledger

    monkeypatch.setattr(sys.modules[__name__], "_owner_cut_ledger", capture_factory)
    cut_time = datetime.fromisoformat("2026-09-15T09:14:00+08:00")
    reading = cut_time + timedelta(seconds=1)
    cut_record, target_state, suffix = _ledger_two_cancel_owner_successor(
        tmp_path,
        first_lower=reading, first_upper=reading,
        second_lower=reading, second_upper=reading,
    )
    return captured["ledger"], captured["cut"], cut_record, target_state, suffix


def _rewrite_final_state_hash(path, state):
    serialized = canonical(state)
    db = sqlite3.connect(path)
    try:
        db.execute("UPDATE state SET body=? WHERE id=1", (serialized,))
        sequence, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1",
        ).fetchone()
        event = json.loads(raw)
        assert event.get("action") == "DURABILITY_OBSERVATION"
        event["state_hash"] = hashlib.sha256(serialized.encode("utf-8")).hexdigest()
        body = canonical(event)
        digest = hashlib.sha256((previous + body).encode("utf-8")).hexdigest()
        db.execute(
            "UPDATE audit SET body=?,digest=? WHERE seq=?",
            (body, digest, sequence),
        )
        db.commit()
        return sequence, digest
    finally:
        db.close()


def _rewrite_owner_successor_clock_group(
    suffix, command_key, *, lower, upper, durable_at_upper,
):
    changed = []
    precommit_count = durability_count = 0
    for sequence, raw in suffix:
        event = json.loads(raw)
        if (event.get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
                and event.get("details", {}).get("key") == command_key):
            event["details"]["lower"] = lower.isoformat()
            event["details"]["upper"] = upper.isoformat()
            precommit_count += 1
        elif event.get("action") == "DURABILITY_OBSERVATION":
            command = event.get("details", {}).get("command", {})
            if command.get("key") == command_key:
                result = json.loads(command["result"])
                result["durable_at_upper"] = durable_at_upper.isoformat()
                command["result"] = canonical(result)
                durability_count += 1
        changed.append((sequence, canonical(event)))
    assert precommit_count == durability_count == 1
    return changed


def test_ledger_successor_rejects_cross_cancel_clock_lower_regression(tmp_path):
    from datetime import datetime, timedelta

    from aq_next.persistence.ledger import (
        _validate_ledger_owner_successor_transition, instant,
    )

    cut_time = datetime.fromisoformat("2026-09-15T09:14:00+08:00")
    first_time = cut_time + timedelta(seconds=1)
    cut_record, target_state, suffix = _ledger_two_cancel_owner_successor(
        tmp_path,
        first_lower=first_time, first_upper=first_time,
        second_lower=first_time, second_upper=first_time,
    )
    source_floor = instant(cut_record["successor_baseline"]["clock_lower_floor"])
    precommits = [
        (sequence, json.loads(raw)) for sequence, raw in suffix
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    ]
    precommits.sort(key=lambda item: item[0])
    first_event, second_event = precommits[0][1], precommits[1][1]
    first_lower = instant(first_event["details"]["lower"])
    second_key = second_event["details"]["key"]
    forged_lower = source_floor
    assert forged_lower >= source_floor
    assert forged_lower < first_lower
    forged = _rewrite_owner_successor_clock_group(
        suffix, second_key,
        lower=forged_lower, upper=forged_lower,
        durable_at_upper=forged_lower,
    )
    forged_precommit = next(
        json.loads(raw) for _sequence, raw in forged
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
        and json.loads(raw)["details"]["key"] == second_key
    )
    forged_durability = next(
        json.loads(raw) for _sequence, raw in forged
        if json.loads(raw).get("action") == "DURABILITY_OBSERVATION"
        and json.loads(raw)["details"]["command"]["key"] == second_key
    )
    forged_result = json.loads(
        forged_durability["details"]["command"]["result"],
    )
    forged_deadline = instant(forged_result["must_commit_before"])
    assert instant(forged_precommit["details"]["lower"]) == forged_lower
    assert instant(forged_precommit["details"]["upper"]) == forged_lower
    assert instant(forged_result["durable_at_upper"]) == forged_lower
    assert forged_lower >= source_floor
    assert forged_lower < forged_deadline
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(
            cut_record["successor_baseline"], target_state, forged,
        )


def test_ledger_successor_rejects_first_clock_lower_before_cut_floor(tmp_path):
    from datetime import datetime, timedelta

    from aq_next.persistence.ledger import (
        _validate_ledger_owner_successor_transition, instant,
    )

    cut_time = datetime.fromisoformat("2026-09-15T09:14:00+08:00")
    first_time = cut_time + timedelta(seconds=1)
    cut_record, target_state, suffix = _ledger_two_cancel_owner_successor(
        tmp_path,
        first_lower=first_time, first_upper=first_time,
        second_lower=first_time, second_upper=first_time,
    )
    source_floor = instant(cut_record["successor_baseline"]["clock_lower_floor"])
    first_key = next(
        json.loads(raw)["details"]["key"] for _sequence, raw in suffix
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    )
    forged_lower = source_floor - timedelta(seconds=1)
    forged = _rewrite_owner_successor_clock_group(
        suffix, first_key,
        lower=forged_lower, upper=forged_lower,
        durable_at_upper=forged_lower,
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(
            cut_record["successor_baseline"], target_state, forged,
        )


def test_ledger_successor_allows_equal_lower_and_legacy_private_baseline(tmp_path):
    from datetime import datetime, timedelta

    from aq_next.persistence.ledger import (
        _validate_ledger_owner_successor_transition, instant,
    )

    cut_time = datetime.fromisoformat("2026-09-15T09:14:00+08:00")
    same_lower = cut_time + timedelta(seconds=1)
    cut_record, target_state, suffix = _ledger_two_cancel_owner_successor(
        tmp_path,
        first_lower=same_lower, first_upper=same_lower,
        second_lower=same_lower, second_upper=same_lower,
    )
    baseline = cut_record["successor_baseline"]
    lowers = [
        instant(json.loads(raw)["details"]["lower"])
        for _sequence, raw in suffix
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    ]
    assert len(lowers) == 2 and lowers[0] == lowers[1]
    assert lowers[0] >= instant(baseline["clock_lower_floor"])
    legacy_baseline = {
        key: value for key, value in baseline.items()
        if key != "clock_lower_floor"
    }
    _validate_ledger_owner_successor_transition(
        baseline, target_state, suffix,
    )
    _validate_ledger_owner_successor_transition(
        legacy_baseline, target_state, suffix,
    )


def test_ledger_successor_allows_overlapping_nonregressing_clock_intervals(tmp_path):
    from datetime import datetime, timedelta

    from aq_next.persistence.ledger import (
        _validate_ledger_owner_successor_transition, instant,
    )

    cut_time = datetime.fromisoformat("2026-09-15T09:14:00+08:00")
    first_lower = cut_time + timedelta(seconds=1)
    first_upper = cut_time + timedelta(seconds=5)
    second_lower = cut_time + timedelta(seconds=2)
    second_upper = cut_time + timedelta(seconds=6)
    cut_record, target_state, suffix = _ledger_two_cancel_owner_successor(
        tmp_path,
        first_lower=first_lower, first_upper=first_upper,
        second_lower=second_lower, second_upper=second_upper,
    )
    precommits = [
        (sequence, json.loads(raw)) for sequence, raw in suffix
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    ]
    precommits.sort(key=lambda item: item[0])
    previous_lower = instant(precommits[0][1]["details"]["lower"])
    previous_upper = instant(precommits[0][1]["details"]["upper"])
    next_lower = instant(precommits[1][1]["details"]["lower"])
    assert next_lower >= previous_lower
    assert next_lower < previous_upper
    _validate_ledger_owner_successor_transition(
        cut_record["successor_baseline"], target_state, suffix,
    )


@pytest.mark.parametrize("regression", ["below_cut_floor", "below_final_precommit"])
def test_public_successor_rejects_rehashed_final_clock_lower_regression(
    tmp_path, monkeypatch, regression,
):
    from datetime import timedelta

    from aq_next.persistence.ledger import instant

    ledger, cut, cut_record, _target_state, suffix = (
        _capture_two_cancel_owner_successor(tmp_path, monkeypatch)
    )
    path = tmp_path / "paper.sqlite3"
    source_floor = instant(cut_record["successor_baseline"]["clock_lower_floor"])
    precommit_lowers = sorted(
        (
            sequence,
            instant(json.loads(raw)["details"]["lower"]),
        )
        for sequence, raw in suffix
        if json.loads(raw).get("action") == "PRECOMMIT_CLOCK_OBSERVATION"
    )
    assert len(precommit_lowers) == 2
    final_precommit_lower = precommit_lowers[-1][1]
    mutated_lower = (
        source_floor - timedelta(seconds=1)
        if regression == "below_cut_floor" else source_floor
    )
    assert (mutated_lower < source_floor) == (regression == "below_cut_floor")
    if regression == "below_final_precommit":
        assert mutated_lower >= source_floor
        assert mutated_lower < final_precommit_lower

    db = sqlite3.connect(path)
    try:
        raw = db.execute("SELECT body FROM state WHERE id=1").fetchone()[0]
        state = json.loads(raw)
    finally:
        db.close()
    state["last_clock_lower"] = mutated_lower.isoformat()
    _rewrite_final_state_hash(path, state)

    # The suffix is internally rehashed, so _load succeeds and the public
    # verifier itself must reject the target clock-floor regression.
    with ledger._read_connection() as db:
        db.execute("BEGIN")
        loaded = ledger._load(db)
    assert loaded["last_clock_lower"] == mutated_lower.isoformat()
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        ledger.verify_owner_successor(cut)


@pytest.mark.parametrize(
    "mutation, expected_exception, expected_message",
    [
        ("missing_lower", LedgerError, "INVALID_CLOCK_HISTORY"),
        ("missing_upper", LedgerError, "LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"),
        ("malformed_lower", ValueError, None),
        ("malformed_upper", ValueError, None),
        ("reversed", LedgerError, "INVALID_CLOCK_HISTORY"),
    ],
)
def test_public_successor_rejects_rehashed_invalid_final_clock_interval(
    tmp_path, monkeypatch, mutation, expected_exception, expected_message,
):
    from datetime import timedelta

    from aq_next.persistence.ledger import instant

    ledger, cut, _cut_record, _target_state, _suffix = (
        _capture_two_cancel_owner_successor(tmp_path, monkeypatch)
    )
    path = tmp_path / "paper.sqlite3"
    db = sqlite3.connect(path)
    try:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
    finally:
        db.close()
    original_lower = instant(state["last_clock_lower"])
    original_upper = instant(state["last_clock_upper"])
    if mutation == "missing_lower":
        state.pop("last_clock_lower")
    elif mutation == "missing_upper":
        state.pop("last_clock_upper")
    elif mutation == "malformed_lower":
        state["last_clock_lower"] = "not-a-timestamp"
    elif mutation == "malformed_upper":
        state["last_clock_upper"] = "not-a-timestamp"
    elif mutation == "reversed":
        state["last_clock_lower"] = (original_upper + timedelta(seconds=1)).isoformat()
    else:
        raise AssertionError(f"unrecognized clock mutation: {mutation}")
    _rewrite_final_state_hash(path, state)

    if mutation == "missing_upper":
        # _check keeps lower-only histories readable for legacy ledgers; the
        # successor must still reject omission after new PRECOMMIT events.
        with ledger._read_connection() as db:
            db.execute("BEGIN")
            assert ledger._load(db)["last_clock_lower"] == original_lower.isoformat()

    with pytest.raises(expected_exception, match=expected_message):
        ledger.verify_owner_successor(cut)


def test_ledger_successor_rejects_cancel_after_tail_revocation():
    from aq_next.persistence.ledger import (
        _ledger_owner_successor_baseline,
        _validate_ledger_owner_successor_transition,
    )

    order_id = "O-source-cut-pending"
    source_state = {
        "version": 1,
        "account_id": "stage4-owner-account",
        "initial_cash": "2000.00",
        "cash": "2000.00",
        "realized_pnl": "0.00",
        "lots": [],
        "orders": {
            order_id: {
                "terms": {"quantity": 100},
                "state": "ACCEPTED",
                "reserved_cash": "1025.00",
            },
        },
        "new_enabled": True,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
    }
    source_baseline = _ledger_owner_successor_baseline(source_state)
    target_state = json.loads(canonical(source_state))
    target_state.update(version=4, new_enabled=False, tail_enabled=False)
    target_state["orders"][order_id].update(
        state="CANCELLED", reserved_cash="0.00",
    )

    def command_event(action, key, expected_version, version, payload, result):
        request = {"payload": payload, "expected_version": expected_version}
        command = {"key": key, "body": canonical(request), "result": canonical(result)}
        return {
            "action": action,
            "version": version,
            "details": {"payload": payload, "command": command},
        }

    revoke_event = command_event(
        "revoke_tail", "after-cut-revoke", 1, 2,
        {"action": "revoke_tail"},
        {"action": "revoke_tail", "new_enabled": True,
         "tail_enabled": False, "version": 2},
    )
    stop_event = command_event(
        "stop", "after-cut-stop", 2, 3,
        {"action": "stop"},
        {"action": "stop", "new_enabled": False,
         "tail_enabled": False, "version": 3},
    )
    cancel_key = "after-cut-cancel"
    cancel_payload = {"action": "CANCEL", "order_id": order_id}
    cancel_result = {
        "order_id": order_id, "state": "CANCELLED", "version": 4,
        "must_commit_before": "2026-09-15T16:10:00+08:00",
        "timing_status": "PENDING_DURABILITY_CHECK",
    }
    cancel_event = command_event(
        "CANCEL", cancel_key, 3, 4, cancel_payload, cancel_result,
    )
    durable_result = {
        **cancel_result,
        "timing_status": "VERIFIED",
        "durable_at_upper": "2026-09-15T16:01:00+08:00",
    }
    durable_event = {
        "action": "DURABILITY_OBSERVATION",
        "version": 4,
        "details": {
            "command": {
                "key": cancel_key,
                "body": canonical({
                    "payload": cancel_payload, "expected_version": 3,
                }),
                "result": canonical(durable_result),
            },
        },
    }
    suffix_rows = [
        (2, canonical(revoke_event)),
        (3, canonical(stop_event)),
        (4, canonical({
            "action": "PRECOMMIT_CLOCK_OBSERVATION",
            "details": {
                "key": cancel_key,
                "lower": "2026-09-15T16:00:00+08:00",
                "upper": "2026-09-15T16:00:00+08:00",
            },
        })),
        (5, canonical(cancel_event)),
        (6, canonical(durable_event)),
    ]

    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(
            source_baseline, target_state, suffix_rows,
        )


def _synthetic_owner_cancel_successor(source_state, *, order_id, command_key):
    from aq_next.persistence.ledger import _ledger_owner_successor_baseline

    source_state = json.loads(canonical(source_state))
    source_order = source_state["orders"][order_id]
    source_order.setdefault("freeze_at", "2026-09-15T16:10:00+08:00")
    source_baseline = _ledger_owner_successor_baseline(source_state)
    target_state = json.loads(canonical(source_state))
    base_version = source_state["version"]
    stop_version = base_version + 1
    cancel_version = base_version + 2
    target_state["version"] = cancel_version
    # Model the clock fields persisted by the precommit and durability
    # observations below; a real _read_clock writes both bounds each time.
    target_state["last_clock_lower"] = "2026-09-15T16:00:00+08:00"
    target_state["last_clock_upper"] = "2026-09-15T16:01:00+08:00"
    target_state["new_enabled"] = False
    target_order = target_state["orders"][order_id]
    target_order["state"] = "CANCELLED"
    target_order["reserved_cash"] = "0.00"
    if type(target_order.get("fill_progress")) is dict:
        progress = target_order["fill_progress"]
        progress["cancelled_quantity"] = (
            target_order["terms"]["quantity"] - progress["filled_quantity"]
        )
        progress["remaining_quantity"] = 0
        target_order["lot_allocations"] = []

    def command_event(action, key, expected_version, version, payload, result):
        request = {"payload": payload, "expected_version": expected_version}
        command = {
            "key": key,
            "body": canonical(request),
            "result": canonical(result),
        }
        return {
            "action": action,
            "version": version,
            "details": {"payload": payload, "command": command},
        }

    stop_payload = {"action": "stop"}
    stop_event = command_event(
        "stop", "after-cut-stop-for-cancel-test", base_version, stop_version,
        stop_payload,
        {"action": "stop", "new_enabled": False,
         "tail_enabled": True, "version": stop_version},
    )
    precommit_event = {
        "action": "PRECOMMIT_CLOCK_OBSERVATION",
        "version": cancel_version,
        "details": {
            "key": command_key,
            "lower": "2026-09-15T16:00:00+08:00",
            "upper": "2026-09-15T16:00:00+08:00",
        },
    }
    cancel_payload = {"action": "CANCEL", "order_id": order_id}
    cancel_result = {
        "order_id": order_id,
        "state": "CANCELLED",
        "version": cancel_version,
        "must_commit_before": "2026-09-15T16:10:00+08:00",
        "timing_status": "PENDING_DURABILITY_CHECK",
    }
    cancel_event = command_event(
        "CANCEL", command_key, stop_version, cancel_version,
        cancel_payload, cancel_result,
    )
    durable_event = {
        "action": "DURABILITY_OBSERVATION",
        "version": cancel_version,
        "details": {
            "command": {
                "key": command_key,
                "body": canonical({
                    "payload": cancel_payload,
                    "expected_version": stop_version,
                }),
                "result": canonical({
                    **cancel_result,
                    "timing_status": "VERIFIED",
                    "durable_at_upper": "2026-09-15T16:01:00+08:00",
                }),
            },
        },
    }
    suffix_rows = [
        (2, canonical(stop_event)),
        (3, canonical(precommit_event)),
        (4, canonical(cancel_event)),
        (5, canonical(durable_event)),
    ]
    return source_baseline, target_state, suffix_rows


def _rewrite_owner_successor_command_result(suffix, row_index, *, updates=None, removals=()):
    changed = list(suffix)
    sequence, raw = changed[row_index]
    event = json.loads(raw)
    command = event["details"]["command"]
    result = json.loads(command["result"])
    for key in removals:
        result.pop(key, None)
    result.update(updates or {})
    command["result"] = canonical(result)
    changed[row_index] = (sequence, canonical(event))
    return changed


def _successor_deadline_test_source(*, freeze_at="2026-09-15T16:10:00+08:00"):
    order_id = "O-cut-pending-buy"
    return {
        "version": 5,
        "account_id": "stage4-owner-account",
        "initial_cash": "2000.00",
        "cash": "2000.00",
        "realized_pnl": "0.00",
        "lots": [],
        "orders": {
            order_id: {
                "terms": {"side": "BUY", "quantity": 100},
                "freeze_at": freeze_at,
                "state": "ACCEPTED",
                "reserved_cash": "1025.00",
                "lot_allocations": [],
            },
        },
        "new_enabled": True,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
    }


@pytest.mark.parametrize(
    "durable_at_upper,removals",
    [
        ("2026-09-15T16:10:00+08:00", ()),
        ("2026-09-15T16:10:01+08:00", ()),
        (None, ("durable_at_upper",)),
    ],
    ids=["equal-to-deadline", "after-deadline", "missing"],
)
def test_ledger_successor_requires_verified_durability_upper_strictly_before_deadline(
    durable_at_upper, removals,
):
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    source_state = _successor_deadline_test_source()
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state,
        order_id="O-cut-pending-buy",
        command_key="durability-deadline-boundary",
    )
    updates = {} if durable_at_upper is None else {"durable_at_upper": durable_at_upper}
    forged = _rewrite_owner_successor_command_result(
        suffix, -1, updates=updates, removals=removals,
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(baseline, target, forged)


def test_ledger_successor_binds_cancel_deadline_to_cut_order_freeze():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    source_state = _successor_deadline_test_source(
        freeze_at="2026-09-15T16:10:00+08:00",
    )
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state,
        order_id="O-cut-pending-buy",
        command_key="cancel-deadline-source-binding",
    )
    forged = _rewrite_owner_successor_command_result(
        suffix, -2,
        updates={"must_commit_before": "2026-09-15T16:20:00+08:00"},
    )
    forged = _rewrite_owner_successor_command_result(
        forged, -1,
        updates={"must_commit_before": "2026-09-15T16:20:00+08:00"},
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(baseline, target, forged)


def test_ledger_successor_rejects_cancel_when_cut_order_freeze_is_missing():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    source_state = _successor_deadline_test_source(freeze_at=None)
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state,
        order_id="O-cut-pending-buy",
        command_key="cancel-missing-source-freeze",
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID",
    ):
        _validate_ledger_owner_successor_transition(baseline, target, suffix)


def test_ledger_successor_rejects_unparseable_cut_order_freeze():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    source_state = _successor_deadline_test_source(freeze_at="not-a-timestamp")
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state,
        order_id="O-cut-pending-buy",
        command_key="cancel-invalid-source-freeze",
    )
    with pytest.raises(
        LedgerError, match="LEDGER_OWNER_SUCCESSOR_BASELINE_INVALID",
    ):
        _validate_ledger_owner_successor_transition(baseline, target, suffix)


def test_ledger_successor_requires_one_ordered_precommit_and_durability_per_cancel():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    order_id = "O-cut-pending-buy"
    source_state = {
        "version": 5,
        "account_id": "stage4-owner-account",
        "initial_cash": "2000.00",
        "cash": "2000.00",
        "realized_pnl": "0.00",
        "lots": [],
        "orders": {
            order_id: {
                "terms": {"side": "BUY", "quantity": 100},
                "state": "ACCEPTED",
                "reserved_cash": "1025.00",
                "lot_allocations": [],
            },
        },
        "new_enabled": True,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
    }
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state, order_id=order_id, command_key="after-cut-cancel-once",
    )
    _validate_ledger_owner_successor_transition(baseline, target, suffix)

    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            baseline, target, suffix + [(6, suffix[1][1])],
        )

    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            baseline, target, suffix + [(6, suffix[-1][1])],
        )

    wrong_precommit = json.loads(suffix[1][1])
    wrong_precommit["details"]["key"] = "unrelated-clock-observation"
    wrong_key = list(suffix)
    wrong_key[1] = (wrong_key[1][0], canonical(wrong_precommit))
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(baseline, target, wrong_key)

    cancel_before_clock = [
        (suffix[0][0], suffix[0][1]),
        (suffix[2][0] - 1, suffix[2][1]),
        (suffix[1][0] + 1, suffix[1][1]),
        (suffix[3][0], suffix[3][1]),
    ]
    _validate_ledger_owner_successor_transition(
        baseline, target, cancel_before_clock,
    )

    durability_before_clock = [
        (suffix[0][0], suffix[0][1]),
        (suffix[2][0] - 1, suffix[2][1]),
        (suffix[3][0] - 1, suffix[3][1]),
        (suffix[1][0] + 2, suffix[1][1]),
    ]
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            baseline, target, durability_before_clock,
        )


def test_ledger_successor_allows_only_exact_cut_sell_remainder_allocation_release():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    order_id = "O-cut-partial-sell"
    other_order_id = "O-cut-open-sell"
    source_state = {
        "version": 8,
        "account_id": "stage4-owner-account",
        "initial_cash": "10000.00",
        "cash": "8979.46",
        "realized_pnl": "-8.01",
        "lots": [
            {"order_id": "lot-1", "instrument_id": "CN.SH.TEST",
             "quantity": 101, "cost": "1002.50", "sellable_date": "2026-09-15"},
            {"order_id": "lot-2", "instrument_id": "CN.SH.TEST",
             "quantity": 50, "cost": "500.00", "sellable_date": "2026-09-15"},
        ],
        "orders": {
            order_id: {
                "terms": {"side": "SELL", "quantity": 201},
                "state": "PARTIALLY_FILLED",
                "reserved_cash": "0.00",
                "fill_progress": {
                    "filled_quantity": 100,
                    "remaining_quantity": 101,
                    "cancelled_quantity": 0,
                },
                "lot_allocations": [{"lot_id": "lot-1", "quantity": 101}],
            },
            other_order_id: {
                "terms": {"side": "SELL", "quantity": 50},
                "state": "ACCEPTED",
                "reserved_cash": "0.00",
                "lot_allocations": [{"lot_id": "lot-2", "quantity": 50}],
            },
        },
        "new_enabled": True,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
    }
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state, order_id=order_id, command_key="after-cut-cancel-sell",
    )
    _validate_ledger_owner_successor_transition(baseline, target, suffix)

    wrong_cancel_release = json.loads(canonical(target))
    wrong_cancel_release["orders"][order_id]["lot_allocations"] = [
        {"lot_id": "lot-1", "quantity": 1},
    ]
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            baseline, wrong_cancel_release, suffix,
        )

    wrong_other_order_release = json.loads(canonical(target))
    wrong_other_order_release["orders"][other_order_id]["lot_allocations"] = []
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            baseline, wrong_other_order_release, suffix,
        )

    invalid_source_allocation = json.loads(canonical(source_state))
    invalid_source_allocation["orders"][order_id]["lot_allocations"][0]["quantity"] = 100
    invalid_baseline, invalid_target, invalid_suffix = _synthetic_owner_cancel_successor(
        invalid_source_allocation, order_id=order_id,
        command_key="after-cut-cancel-underallocated-sell",
    )
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(
            invalid_baseline, invalid_target, invalid_suffix,
        )


def test_ledger_successor_keeps_legacy_buy_allocation_absence_empty():
    from aq_next.persistence.ledger import _validate_ledger_owner_successor_transition

    order_id = "O-cut-legacy-partial-buy"
    source_state = {
        "version": 5,
        "account_id": "stage4-owner-account",
        "initial_cash": "2000.00",
        "cash": "1500.00",
        "realized_pnl": "0.00",
        "lots": [],
        "orders": {
            order_id: {
                "terms": {"side": "BUY", "quantity": 100},
                "state": "PARTIALLY_FILLED",
                "reserved_cash": "615.00",
                "fill_progress": {
                    "filled_quantity": 40,
                    "remaining_quantity": 60,
                    "cancelled_quantity": 0,
                },
            },
        },
        "new_enabled": True,
        "tail_enabled": True,
        "read_enabled": True,
        "hard_lock": False,
    }
    baseline, target, suffix = _synthetic_owner_cancel_successor(
        source_state, order_id=order_id,
        command_key="after-cut-cancel-legacy-partial-buy",
    )
    _validate_ledger_owner_successor_transition(baseline, target, suffix)

    target["orders"][order_id].pop("lot_allocations")
    _validate_ledger_owner_successor_transition(baseline, target, suffix)

    target["orders"][order_id]["lot_allocations"] = [
        {"lot_id": "unexpected-sell-reservation", "quantity": 1},
    ]
    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_TRANSITION_INVALID"):
        _validate_ledger_owner_successor_transition(baseline, target, suffix)
