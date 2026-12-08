"""Independent bootstrap identity audit; all profiles are pytest temporaries.

Negative assertions describe required behavior and intentionally fail until
the corresponding identity-reader boundary is fixed. No runtime is started.
"""
from contextlib import closing
import hashlib
import json
import sqlite3
import subprocess

import pytest

from aq_next.paper_account import PaperAccountError, initialize_account, inspect_account_identity
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next import paper_runtime_resources as resources
from aq_next import paper_account as account_module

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


@pytest.fixture
def account(tmp_path):
    profile = tmp_path / "audit-profile"
    profile.mkdir()
    lease = _lease_support.at(profile)
    try:
        initialize_account(profile, lease, command_key="audit-initialize",
                           initial_cash="100000.00", precommit_guard=lease.assert_owner)
    finally:
        lease.close()
    return profile


def _read(profile):
    with closing(sqlite3.connect(profile / "paper.sqlite3")) as db:
        return json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])


def _trusted_fixture_state(profile, **updates):
    """Append an integrity-valid fixture event, without claiming order acceptance."""
    store = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={})
    with store._transaction() as db:
        state = store._load(db)
        state.update(updates)
        state["version"] += 1
        store._save(db, state, "AUDIT_FIXTURE", {})
    return store


def _reservation():
    return {"audit-order": {"state": "ACCEPTED", "reserved_cash": "910.01",
                            "terms": {"side": "BUY"}}}


def test_identity_reads_persisted_reservation_without_mutating_database(account):
    store = _trusted_fixture_state(account, orders=_reservation())
    expected = store.snapshot()
    path = account / "paper.sqlite3"
    before = hashlib.sha256(path.read_bytes()).hexdigest()
    result = inspect_account_identity(account)["account"]
    assert result["available_cash"] == expected["available_cash"] == "99089.99"
    assert hashlib.sha256(path.read_bytes()).hexdigest() == before
    assert not any((account / ("paper.sqlite3" + suffix)).exists()
                   for suffix in ("-journal", "-wal", "-shm"))


def test_identity_rejects_cash_not_bound_to_audit_chain(account):
    state = _read(account)
    state["cash"] = "999999.00"
    with sqlite3.connect(account / "paper.sqlite3") as db:
        db.execute("UPDATE state SET body=? WHERE id=1", (canonical(state),))
    store = PaperLedgerStore(account / "paper.sqlite3", profile_lease=_lease_support.for_path(account / 'paper.sqlite3'), policies={}, calendars={})
    with pytest.raises(LedgerError, match="STATE_AUDIT_MISMATCH"):
        store.snapshot()
    with pytest.raises(PaperAccountError):
        inspect_account_identity(account)


def test_identity_rejects_command_result_not_bound_to_audit_chain(account):
    with sqlite3.connect(account / "paper.sqlite3") as db:
        raw = db.execute("SELECT result FROM commands").fetchone()[0]
        result = json.loads(raw)
        result["untrusted_extra"] = True
        db.execute("UPDATE commands SET result=?", (canonical(result),))
    store = PaperLedgerStore(account / "paper.sqlite3", profile_lease=_lease_support.for_path(account / 'paper.sqlite3'), policies={}, calendars={})
    with pytest.raises(LedgerError, match="COMMAND_AUDIT_MISMATCH"):
        store.snapshot()
    with pytest.raises(PaperAccountError):
        inspect_account_identity(account)


def test_identity_honors_revoked_read_permission(account):
    store = _trusted_fixture_state(account, read_enabled=False, orders=_reservation())
    with pytest.raises(LedgerError, match="READ_REVOKED"):
        store.snapshot()
    with pytest.raises(PaperAccountError):
        inspect_account_identity(account)


def test_identity_rejects_summary_fields_in_persisted_state(account):
    _trusted_fixture_state(account, available_cash="100000.00")
    with pytest.raises(PaperAccountError, match="PAPER_ACCOUNT_STATE_INVALID"):
        inspect_account_identity(account)


def test_identity_does_not_publish_hard_locked_cash(account):
    _trusted_fixture_state(account, hard_lock=True, orders=_reservation())
    result = inspect_account_identity(account)["account"]
    assert result["available_cash"] is None
    assert result["execution_status"] == "RECOVERY_REQUIRED"


def test_identity_does_not_ignore_committed_wal_reservation(account):
    store = PaperLedgerStore(account / "paper.sqlite3", profile_lease=_lease_support.for_path(account / 'paper.sqlite3'), policies={}, calendars={})
    with closing(sqlite3.connect(account / "paper.sqlite3")) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone()[0] == "wal"
        db.execute("PRAGMA wal_autocheckpoint=0")
        db.execute("BEGIN IMMEDIATE")
        state = store._load(db)
        state["orders"] = _reservation()
        state["version"] += 1
        store._save(db, state, "AUDIT_FIXTURE", {})
        db.commit()
        assert store.snapshot()["available_cash"] == "99089.99"
        assert (account / "paper.sqlite3-wal").exists()
        # This immutable reader cannot safely consume WAL; it must refuse it.
        with pytest.raises(PaperAccountError):
            inspect_account_identity(account)


@pytest.mark.parametrize("output", [b"malformed", b"12:00:00, -300.001s\n"])
def test_clock_stops_at_invalid_sample_after_transient_failure(monkeypatch, output):
    calls = []
    def run(*args, **kwargs):
        calls.append((args, kwargs))
        if len(calls) == 1:
            raise subprocess.TimeoutExpired("w32tm", 5)
        return subprocess.CompletedProcess(args, 0, stdout=output, stderr=b"")
    monkeypatch.setattr(resources.subprocess, "run", run)
    monkeypatch.setattr(resources.time, "sleep", lambda _: None)
    with pytest.raises(resources.PaperRuntimeResourceError, match="PAPER_TRUSTED_CLOCK_NOT_READY"):
        resources.WindowsNtpClock()
    assert len(calls) == 2


@pytest.mark.parametrize("suffix", ["-journal", "-shm"])
def test_identity_rejects_remaining_sqlite_sidecars(account, suffix):
    (account / ("paper.sqlite3" + suffix)).write_bytes(b"unrecovered-sidecar")
    with pytest.raises(PaperAccountError, match="PAPER_ACCOUNT_SIDECAR_PRESENT"):
        inspect_account_identity(account)


@pytest.mark.parametrize("tamper", ["setup_digest", "setup_key", "audit_digest"])
def test_identity_rejects_broken_setup_or_history_binding(account, tamper):
    with sqlite3.connect(account / "paper.sqlite3") as db:
        if tamper == "setup_digest":
            db.execute("UPDATE account_setup SET digest=?", ("0" * 64,))
        elif tamper == "setup_key":
            request, account_id = db.execute("SELECT request,account_id FROM account_setup").fetchone()
            digest = account_module._setup_digest("COMPLETE", "nonexistent-key", request, account_id)
            db.execute("UPDATE account_setup SET command_key=?,digest=?", ("nonexistent-key", digest))
        else:
            db.execute("UPDATE audit SET digest=?", ("0" * 64,))
    with pytest.raises(PaperAccountError):
        inspect_account_identity(account)


def test_identity_rejects_file_changed_between_guard_and_open(account, monkeypatch):
    original = account_module._readonly_connection
    def changed(path):
        _trusted_fixture_state(account, orders=_reservation())
        return original(path)
    monkeypatch.setattr(account_module, "_readonly_connection", changed)
    with pytest.raises(PaperAccountError, match="PAPER_ACCOUNT_CHANGED_DURING_READ"):
        inspect_account_identity(account)
