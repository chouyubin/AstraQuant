from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
import os
import sqlite3
import shutil
from contextvars import ContextVar
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

from aq_next.persistence.ledger import (ClockReading, LedgerError, OrderTerms,
                                       PaperLedgerStore, Resources)
from aq_next.persistence.profile_lease import ProfileLease

_ACTIVE_PROFILE_LEASE = ContextVar("transaction_ledger_profile_lease", default=None)


@pytest.fixture(autouse=True)
def _isolated_profile_lease(tmp_path):
    """Every transaction test uses one real lease for its own temporary root."""
    with ProfileLease.acquire(tmp_path) as lease:
        token = _ACTIVE_PROFILE_LEASE.set(lease)
        try:
            yield lease
        finally:
            _ACTIVE_PROFILE_LEASE.reset(token)


class VirtualClock:
    value = "2026-09-15T09:14:00+08:00"
    def __call__(self):
        d = datetime.fromisoformat(self.value)
        return ClockReading(d, d, "SYNTHETIC")


class SyntheticFixedFee:
    def manifest(self):
        return {"id": "fixed@1", "origin": "SYNTHETIC", "fee": "5.00"}

    def resources(self, terms, account):
        if terms.quantity > 1000:
            raise LedgerError("RISK_QUANTITY_LIMIT")
        return Resources(Decimal(terms.limit_price) * terms.quantity + 5 if terms.side == "BUY" else Decimal("5"),
                         terms.quantity if terms.side == "SELL" else 0, "SYNTHETIC")

    def fee(self, terms, price, evidence):
        return Decimal(evidence.get("fee", "5.00"))

    def validate_event(self, terms, evidence):
        if (evidence.get("instrument_id") != terms.instrument_id or evidence.get("target_date") != terms.target_date
                or evidence.get("origin") != "SYNTHETIC" or evidence.get("price_basis") != "RAW"):
            raise LedgerError("EVENT_BINDING_INVALID")
        if evidence["kind"] == "NO_EVENT" and not evidence.get("closed_coverage"):
            raise LedgerError("COVERAGE_INCOMPLETE")


def _fixture_lease(root, profile_lease=None):
    profile_lease = profile_lease or _ACTIVE_PROFILE_LEASE.get()
    if profile_lease is not None:
        if type(profile_lease) is not ProfileLease:
            raise TypeError("test fixture requires the exact ProfileLease")
        return profile_lease, False
    raise AssertionError("test must acquire a ProfileLease for an isolated root")


def make(tmp_path, *, profile_lease=None):
    lease, owned = _fixture_lease(tmp_path, profile_lease)
    clock = VirtualClock()
    store = PaperLedgerStore(tmp_path / "paper.sqlite", policies={"fixed@1": SyntheticFixedFee()},
                           calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
                           profile_lease=lease, clock=clock)
    store.initialize("isolated-paper", "2000.00", origin="SYNTHETIC")
    store.control("start", 0, "resume")
    return store, clock


def _store_at(path, *, profile_lease=None):
    path = Path(path)
    fixture_root = path.parent.parent if path.parent.is_symlink() else path.parent
    lease, owned = _fixture_lease(fixture_root, profile_lease)
    store = PaperLedgerStore(
        path,
        policies={"fixed@1": SyntheticFixedFee()},
        calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
        profile_lease=lease,
        clock=VirtualClock(),
    )
    return store


def _link(source, target, kind, *, directory=False):
    if kind == "hardlink":
        os.link(source, target)
        return
    try:
        os.symlink(source, target, target_is_directory=directory)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlink: {exc}")


def terms(**kwargs):
    return replace(OrderTerms("CN.SH.TEST", "BUY", 100, "2026-09-15", "2026-09-14T18:00:00+08:00",
                              "2026-09-14T17:00:00+08:00", "fixed@1", "calendar@1", "B@1", "10.20"), **kwargs)


def evidence(t, **kwargs):
    return dict(instrument_id=t.instrument_id, target_date=t.target_date, origin="SYNTHETIC", price_basis="RAW",
                available_at=t.target_date+"T16:00:00+08:00", kind="EVENT", price="10.00", **kwargs)


@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
def test_ledger_rejects_linked_database_without_touching_external_file(tmp_path, kind):
    profile = tmp_path / "profile"
    profile.mkdir()
    external = tmp_path / "external.sqlite3"
    external.write_bytes(b"EXTERNAL-DATABASE-SENTINEL")
    before = external.read_bytes()
    _link(external, profile / "paper.sqlite3", kind)

    with pytest.raises(LedgerError, match="LEDGER_PATH_UNTRUSTED"):
        _store_at(profile / "paper.sqlite3")
    assert external.read_bytes() == before


@pytest.mark.parametrize("kind", ["hardlink", "symlink"])
@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
def test_ledger_rejects_linked_sqlite_sidecar_before_creating_database(tmp_path, kind, suffix):
    profile = tmp_path / "profile"
    profile.mkdir()
    external = tmp_path / ("external" + suffix)
    external.write_bytes(b"EXTERNAL-SIDECAR-SENTINEL")
    before = external.read_bytes()
    database = profile / "paper.sqlite3"
    _link(external, profile / (database.name + suffix), kind)

    with pytest.raises(LedgerError, match="LEDGER_PATH_UNTRUSTED"):
        _store_at(database)
    assert external.read_bytes() == before
    assert not database.exists()


def test_ledger_rejects_linked_parent_directory_without_creating_database(tmp_path):
    external = tmp_path / "external-profile"
    external.mkdir()
    marker = external / "marker"
    marker.write_bytes(b"EXTERNAL-DIRECTORY-SENTINEL")
    linked = tmp_path / "profile-link"
    _link(external, linked, "symlink", directory=True)

    with pytest.raises(LedgerError, match="LEDGER_PATH_UNTRUSTED"):
        _store_at(linked / "paper.sqlite3")
    assert marker.read_bytes() == b"EXTERNAL-DIRECTORY-SENTINEL"
    assert not (external / "paper.sqlite3").exists()


def test_full_buy_add_reduce_exit_and_reopen(tmp_path):
    store, clock = make(tmp_path)
    first = store.accept("buy", 1, terms())
    assert store.snapshot()["available_cash"] == "975.00"
    clock.value = "2026-09-15T16:01:00+08:00"
    store.confirm("buy-fill", 2, first["order_id"], evidence(terms()))
    assert store.snapshot()["cash"] == "995.00"
    same_day_sell = terms(side="SELL", limit_price="9.00")
    # No post-event order can be backdated to the completed day.
    with pytest.raises(LedgerError, match="FREEZE"):
        store.accept("late", 3, same_day_sell)
    add = terms(quantity=10, target_date="2026-09-16")
    second = store.accept("add", 3, add)
    reduce = terms(side="SELL", quantity=40, limit_price="9.00", target_date="2026-09-16")
    reduction = store.accept("reduce", 4, reduce)
    clock.value = "2026-09-16T16:01:00+08:00"
    store.confirm("add-fill", 5, second["order_id"], evidence(add))
    store.confirm("reduce-fill", 6, reduction["order_id"], evidence(reduce))
    assert sum(l["quantity"] for l in store.snapshot()["lots"]) == 70
    exit_terms = terms(side="SELL", quantity=70, limit_price="9.00", target_date="2026-09-17")
    exit_order = store.accept("exit", 7, exit_terms)
    clock.value = "2026-09-17T16:01:00+08:00"
    store.confirm("exit-fill", 8, exit_order["order_id"], evidence(exit_terms))
    assert store.snapshot()["cash"] == "1980.00"
    assert store.snapshot()["realized_pnl"] == "-20.00"
    assert sum(l["quantity"] for l in store.snapshot()["lots"]) == 0
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    assert reopened.snapshot() == store.snapshot()


def test_ledger_semantic_projection_matches_immutable_copy_under_target_cut(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    store = PaperLedgerStore(
        tmp_path / "paper.sqlite3",
        policies={"fixed@1": SyntheticFixedFee()},
        calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
        profile_lease=lease,
        clock=VirtualClock(),
    )
    store.initialize("projection-account", "2000.00", origin="SYNTHETIC")
    store.control("projection-start", 0, "resume")
    cold_root = tmp_path.parent / f"{tmp_path.name}-ledger-projection"
    cold_root.mkdir()
    cold_path = cold_root / "paper.sqlite3"

    with lease.snapshot_barrier() as cut:
        source = store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="projection-account",
            target_snapshot_cut=cut,
        )
        cut_evidence = store.capture_cut_evidence(
            cut, expected_account_id="projection-account",
        )
        shutil.copy2(store.path, cold_path)
        root_identity = cut_evidence.source_root_identity

    cold = PaperLedgerStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="projection-account",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert payload["ledger_state"]["account_id"] == "projection-account"
    assert {item["key"] for item in payload["commands"]} == {"projection-start"}
    assert payload["audit"]


def test_ledger_successor_proof_is_bound_to_exact_target_snapshot_token(tmp_path):
    lease = _ACTIVE_PROFILE_LEASE.get()
    store = PaperLedgerStore(
        tmp_path / "paper.sqlite3",
        policies={"fixed@1": SyntheticFixedFee()},
        calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
        profile_lease=lease,
        clock=VirtualClock(),
    )
    store.initialize("snapshot-token-account", "2000.00", origin="SYNTHETIC")
    store.control("token-start", 0, "resume")
    store.control("token-stop", 1, "stop")
    with lease.snapshot_barrier() as source_cut:
        cut = store.capture_cut_evidence(
            source_cut, expected_account_id="snapshot-token-account",
        )

    with lease.snapshot_barrier() as target_cut:
        proof = store.verify_owner_successor(cut, target_snapshot_cut=target_cut)
        proof.assert_current(
            target_profile_lease=lease,
            target_snapshot_cut=target_cut,
        )

    with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_STALE"):
        proof.assert_current(
            target_profile_lease=lease,
            target_snapshot_cut=target_cut,
        )

    foreign_root = tmp_path.parent / f"{tmp_path.name}-foreign-lease"
    foreign_root.mkdir()
    with ProfileLease.acquire(foreign_root) as foreign_lease:
        with foreign_lease.snapshot_barrier() as foreign_cut:
            with pytest.raises(LedgerError, match="LEDGER_OWNER_SUCCESSOR_STALE"):
                proof.assert_current(
                    target_profile_lease=lease,
                    target_snapshot_cut=foreign_cut,
                )


def test_idempotency_conflict_and_lost_response(tmp_path):
    store, _ = make(tmp_path)
    result = store.accept("buy", 1, terms())
    assert store.accept("buy", 1, terms()) == result
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.accept("buy", 1, terms(quantity=50))
    assert store.snapshot()["version"] == 2


def test_freeze_boundary_and_stop_persists_with_reservations(tmp_path):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    clock.value = "2026-09-15T09:15:00+08:00"
    with pytest.raises(LedgerError, match="FREEZE"):
        store.cancel("cancel", 2, order["order_id"])
    store.control("stop", 2, "stop")
    with pytest.raises(LedgerError, match="STOPPED"):
        store.accept("new", 3, terms(target_date="2026-09-16"))
    assert store.snapshot()["available_cash"] == "975.00"
    other = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    assert other.snapshot()["new_enabled"] is False
    clock.value = "2026-09-15T16:01:00+08:00"
    other.confirm("tail", 3, order["order_id"], evidence(terms()))
    assert other.snapshot()["new_enabled"] is False


@pytest.mark.parametrize("kind", ["EVENT", "NO_EVENT", "MISSING", "CONFLICT"])
def test_tail_revocation_blocks_all_business_outcomes(tmp_path, kind):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    store.control("revoke", 2, "revoke_tail")
    clock.value = "2026-09-15T16:01:00+08:00"
    event = evidence(terms()); event.update(kind=kind, closed_coverage=True)
    before = store.snapshot()
    with pytest.raises(LedgerError, match="TAIL_REVOKED"):
        store.confirm("tail", 3, order["order_id"], event)
    assert store.snapshot() == before


def test_atomic_replace_failure_does_not_release_original(tmp_path):
    store, _ = make(tmp_path)
    order = store.accept("buy", 1, terms())
    before = store.snapshot()
    with pytest.raises(LedgerError, match="INSUFFICIENT_CASH"):
        store.replace("replace", 2, order["order_id"], terms(quantity=300))
    assert store.snapshot() == before
    store.replace("replace-valid", 2, order["order_id"], terms(quantity=50))
    assert store.snapshot()["orders"][order["order_id"]]["state"] == "REPLACED"
    assert store.snapshot()["available_cash"] == "1485.00"


@pytest.mark.parametrize("point", ["after_state", "after_command", "before_commit"])
def test_fault_rolls_back_every_business_effect(tmp_path, point):
    store, _ = make(tmp_path)
    before = store.snapshot()
    def fail(stage):
        if stage == point:
            raise RuntimeError("simulated storage failure")
    store.fault = fail
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    store.fault = lambda _: None
    assert store.snapshot() == before
    assert store.accept("buy", 1, terms())["state"] == "ACCEPTED"


def test_two_writers_cannot_spend_same_account_version(tmp_path):
    store, clock = make(tmp_path)
    other = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    def accept(pair):
        target, key = pair
        try: return target.accept(key, 1, terms())["state"]
        except LedgerError as exc: return str(exc)
    with ThreadPoolExecutor(2) as pool:
        results = list(pool.map(accept, [(store, "one"), (other, "two")]))
    assert results.count("ACCEPTED") == 1
    assert next(r for r in results if r != "ACCEPTED") in {"VERSION_CONFLICT", "RECOVERY_TIMING_UNVERIFIED"}
    assert len(store.snapshot()["orders"]) == 1


def test_fee_conflict_missing_and_excess_do_not_fake_fill(tmp_path):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    clock.value = "2026-09-15T16:01:00+08:00"
    missing = evidence(terms()); missing["kind"] = "MISSING"
    store.confirm("missing", 2, order["order_id"], missing)
    assert store.snapshot()["available_cash"] == "975.00"
    conflict = evidence(terms()); conflict["kind"] = "CONFLICT"
    store.confirm("conflict", 3, order["order_id"], conflict)
    assert store.snapshot()["orders"][order["order_id"]]["state"] == "UNRESOLVED"
    excess = evidence(terms(), fee="30.00")
    store.confirm("excess", 4, order["order_id"], excess)
    assert store.snapshot()["cash"] == "2000.00"
    assert store.snapshot()["available_cash"] == "2000.00"
    assert store.snapshot()["orders"][order["order_id"]]["state"] == "NO_FILL"


def test_tampered_state_is_not_silently_recovered(tmp_path):
    store, _ = make(tmp_path)
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE state SET body=replace(body,'2000.00','9000.00')")
    with pytest.raises(LedgerError, match="AUDIT"):
        store.snapshot()


def test_command_result_tampering_is_detected(tmp_path):
    store, _ = make(tmp_path)
    store.accept("buy", 1, terms())
    with sqlite3.connect(store.path) as db:
        db.execute("UPDATE commands SET result=? WHERE key='buy'", ('{"state":"FILLED"}',))
    with pytest.raises(LedgerError, match="COMMAND_AUDIT_MISMATCH"):
        store.accept("buy", 1, terms())


@pytest.mark.parametrize("timing", ["ready", "pending", "hard_lock"])
def test_snapshot_reuses_verified_command_rows_and_cash_reply_parses(tmp_path, monkeypatch, timing):
    store, clock = make(tmp_path)
    key = "older-looking-command"  # SQL insertion order differs from key sort order.
    if timing == "ready":
        store.accept(key, 1, terms())
    else:
        def interrupt(stage):
            if stage != "after_commit":
                return
            if timing == "pending":
                raise RuntimeError("controlled lost commit acknowledgement")
            clock.value = "2026-09-15T09:15:01+08:00"

        store.fault = interrupt
        if timing == "pending":
            with pytest.raises(RuntimeError, match="controlled lost commit acknowledgement"):
                store.accept(key, 1, terms())
        else:
            with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
                store.accept(key, 1, terms())

    with store._read_connection() as db:
        db.execute("BEGIN")
        expected = store._snapshot_projection(db, store._load(db))
        results = [row[0] for row in db.execute("SELECT result FROM commands")]
    assert len(results) >= 2 and len(results) == len(set(results))

    statements = []
    decoded = []
    connect = store._connect
    loads = json.loads

    def traced_connect(*, write=False):
        db = connect(write=write)
        db.set_trace_callback(statements.append)
        return db

    def traced_loads(value, *args, **kwargs):
        if type(value) is str and value in results:
            decoded.append(value)
        return loads(value, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_connect", traced_connect)
        patch.setattr(json, "loads", traced_loads)
        snapshot = store.snapshot()

    assert snapshot == expected
    command_scans = [
        statement for statement in statements
        if "FROM commands" in statement and " WHERE " not in statement
    ]
    assert command_scans == ["SELECT key,body,result FROM commands"]
    assert statements.index("BEGIN") < statements.index(command_scans[0])
    assert sorted(decoded) == sorted(results)
    if timing == "ready":
        assert len(snapshot["orders"]) == 1
        assert snapshot["available_cash"] == "975.00" and not snapshot["hard_lock"]
        assert snapshot["timing_pending"] == []
    else:
        assert snapshot["orders"] == {}
        assert snapshot["available_cash"] is None
        assert snapshot["execution_status"] == "RECOVERY_REQUIRED"
        assert snapshot["pending_changes"]["key"] == key
        assert len(snapshot["pending_changes"]["orders"]) == 1
        assert snapshot["timing_pending"] == ([key] if timing == "pending" else [])
        assert snapshot["hard_lock"] is (timing == "hard_lock")


def test_next_snapshot_rejects_an_old_receipt_edit_without_head_change(tmp_path):
    store, _clock = make(tmp_path)
    store.accept("later-buy", 1, terms())
    before = store.snapshot()
    assert before["timing_pending"] == []

    # A fresh sqlite connection stands in for an external editor in this
    # fixture. It does not touch the newest audit head or the account state.
    with sqlite3.connect(store.path) as db:
        head_before = db.execute("SELECT seq,digest FROM audit ORDER BY seq DESC LIMIT 1").fetchone()
        state_before = db.execute("SELECT body FROM state WHERE id=1").fetchone()
        assert db.execute(
            "UPDATE commands SET result=? WHERE key='start'",
            ('{"timing_status":"PENDING_DURABILITY_CHECK"}',),
        ).rowcount == 1
    with sqlite3.connect(store.path) as db:
        assert db.execute("SELECT seq,digest FROM audit ORDER BY seq DESC LIMIT 1").fetchone() == head_before
        assert db.execute("SELECT body FROM state WHERE id=1").fetchone() == state_before

    with pytest.raises(LedgerError, match="^COMMAND_AUDIT_MISMATCH$"):
        store.snapshot()


def test_freeze_crossing_before_commit_rolls_back(tmp_path):
    store, clock = make(tmp_path)
    def delay(stage):
        if stage == "before_commit": clock.value = "2026-09-15T09:15:01+08:00"
    store.fault = delay
    with pytest.raises(LedgerError, match="FREEZE_REACHED"):
        store.accept("buy", 1, terms())
    assert store.snapshot()["orders"] == {}


def test_late_actual_commit_is_locked_and_not_reported_accepted(tmp_path):
    store, clock = make(tmp_path)
    def delay(stage):
        if stage == "after_commit": clock.value = "2026-09-15T09:15:01+08:00"
    store.fault = delay
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        store.accept("buy", 1, terms())
    snap = store.snapshot()
    assert snap["hard_lock"] and snap["available_cash"] is None
    assert not snap["orders"]
    assert len(snap["pending_changes"]["orders"]) == 1
    assert store.accept("buy", 1, terms())["state"] == "TIMING_UNCERTAIN"


def test_crash_after_commit_blocks_retries_and_resource_use(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit": raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError): store.accept("buy", 1, terms())
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    assert reopened.snapshot()["available_cash"] is None
    assert reopened.snapshot()["timing_pending"] == ["buy"]
    with pytest.raises(LedgerError, match="RECOVERY_TIMING_UNVERIFIED"):
        reopened.accept("buy", 1, terms())
    with pytest.raises(LedgerError, match="RECOVERY_TIMING_UNVERIFIED"):
        reopened.control("resume-again", 2, "resume")


def test_explicit_recovery_observes_surviving_commit_before_deadline(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError, match="process exited"):
        store.accept("buy", 1, terms())

    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    recovered = reopened.recover_pending_durability()
    assert recovered["timing_status"] == "VERIFIED"
    assert recovered["durable_at_upper"] == clock.value
    snap = reopened.snapshot()
    assert snap["timing_pending"] == [] and not snap["hard_lock"]
    assert snap["orders"][recovered["order_id"]]["accepted_at"] == clock.value
    assert reopened.accept("buy", 1, terms()) == recovered
    assert reopened.control("pause-after-recovery", 2, "pause")["new_enabled"] is False


def test_explicit_recovery_after_deadline_stays_hidden_and_hard_locked(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    clock.value = "2026-09-15T09:15:01+08:00"
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)

    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        reopened.recover_pending_durability()
    with sqlite3.connect(store.path) as db:
        observations = db.execute(
            "SELECT count(*) FROM audit WHERE body LIKE '%DURABILITY_OBSERVATION%'"
        ).fetchone()[0]
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        reopened.recover_pending_durability()
    with sqlite3.connect(store.path) as db:
        assert db.execute(
            "SELECT count(*) FROM audit WHERE body LIKE '%DURABILITY_OBSERVATION%'"
        ).fetchone()[0] == observations
    snap = reopened.snapshot()
    assert snap["hard_lock"] and snap["available_cash"] is None
    assert snap["orders"] == {}
    assert len(snap["pending_changes"]["orders"]) == 1
    assert reopened.accept("buy", 1, terms())["state"] == "TIMING_UNCERTAIN"




def test_explicit_abandon_rolls_back_unverified_commit_and_releases_lock(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    clock.value = "2026-09-15T09:15:01+08:00"
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars,
                                 profile_lease=store.profile_lease, clock=clock)

    # Recovery alone still refuses to unlock: abandoning is an explicit act.
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        reopened.recover_pending_durability()
    assert reopened.snapshot()["hard_lock"] is True

    abandoned = reopened.abandon_pending_durability("buy", "operator reviewed the window")
    assert abandoned["state"] == "ABANDONED"
    assert abandoned["timing_status"] == "ABANDONED"
    assert abandoned["abandon_reason"] == "operator reviewed the window"
    assert "must_commit_before" not in abandoned

    snap = reopened.snapshot()
    assert snap["hard_lock"] is False
    assert snap["timing_pending"] == []
    assert snap["orders"] == {}
    assert snap["cash"] == "2000.00"
    assert "pending_changes" not in snap
    assert snap["available_cash"] is not None
    assert reopened.command_receipt("buy")["status"] == "ABANDONED"

    # Event facts keep exactly one originating row per command key and mark
    # it abandoned, so no reader re-projects a rolled-back commit.
    page = reopened.event_facts(command_key="buy")
    rows = page["rows"]
    assert [row["body"]["action"] for row in rows] == ["ACCEPT"]
    assert rows[0]["command_abandoned"] is True

    # The lock is gone: a brand new command now reaches ordinary business
    # validation instead of being refused with LEDGER_LOCKED.
    with pytest.raises(LedgerError, match="KNOWLEDGE_OR_FREEZE_VIOLATION"):
        reopened.accept("buy-2", snap["version"], terms())
    assert reopened.snapshot()["orders"] == {}


def test_abandon_requires_an_unverified_pending_commit(tmp_path):
    store, clock = make(tmp_path)
    accepted = store.accept("buy", 1, terms())
    assert accepted["timing_status"] == "VERIFIED"
    with pytest.raises(LedgerError, match="PENDING_DURABILITY_ABSENT"):
        store.abandon_pending_durability("buy", "nothing pending")
    with pytest.raises(LedgerError, match="IDEMPOTENCY_KEY_REQUIRED"):
        store.abandon_pending_durability("", "nothing pending")
    with pytest.raises(LedgerError, match="PENDING_DURABILITY_ABANDON_REASON_INVALID"):
        store.abandon_pending_durability("buy", "")


def test_abandon_cannot_release_a_pending_commit_no_observer_ever_reached(tmp_path):
    """D17: the writer died between the command commit and its observation.

    The receipt is still PENDING_DURABILITY_CHECK, so it carries no
    durable_at_upper.  Abandoning refuses it (it is not *unverified*), and
    nothing else in the product called recover_pending_durability, so the
    account stayed locked with no operator action able to clear it.  Recovery
    is the only correct move: it observes the surviving commit now.
    """
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())

    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars,
                                profile_lease=store.profile_lease, clock=clock)
    snap = reopened.snapshot()
    assert snap["timing_pending"] == ["buy"] and snap["hard_lock"] is False
    assert snap["execution_status"] == "RECOVERY_REQUIRED"
    with pytest.raises(LedgerError, match="PENDING_DURABILITY_NOT_UNVERIFIED"):
        reopened.abandon_pending_durability("buy", "operator reviewed the window")

    recovered = reopened.recover_pending_durability()
    assert recovered["timing_status"] == "VERIFIED"
    cleared = reopened.snapshot()
    assert cleared["timing_pending"] == [] and cleared.get("execution_status") != "RECOVERY_REQUIRED"
    assert cleared["available_cash"] is not None
    assert cleared["orders"][recovered["order_id"]]["accepted_at"] == clock.value
    with sqlite3.connect(store.path) as db:
        receipt = json.loads(
            db.execute("SELECT result FROM commands WHERE key='buy'").fetchone()[0]
        )
    assert receipt["timing_status"] == "VERIFIED"
    assert receipt["durable_at_upper"] == clock.value


def test_startup_recovery_finishes_the_observation_the_writer_never_reached(tmp_path):
    """B4: open() must recover instead of relying on an operator entry."""
    from aq_next.paper_application import _recover_startup_durability
    from types import SimpleNamespace

    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())

    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars,
                                profile_lease=store.profile_lease, clock=clock)
    assert reopened.snapshot()["timing_pending"] == ["buy"]
    result = _recover_startup_durability(
        SimpleNamespace(_runtime=SimpleNamespace(_ledger=reopened)),
    )
    assert result["recovered"] is True and result["code"] is None
    assert result["result"]["timing_status"] == "VERIFIED"
    assert reopened.snapshot()["timing_pending"] == []

def test_recovery_retries_failed_observation_and_does_not_duplicate_committed_one(tmp_path):
    store, clock = make(tmp_path)
    before_commits = 0
    def fail_observation_commit(stage):
        nonlocal before_commits
        if stage == "before_commit":
            before_commits += 1
            if before_commits == 2:
                raise RuntimeError("observation commit failed")
    store.fault = fail_observation_commit
    with pytest.raises(RuntimeError, match="observation commit failed"):
        store.accept("buy", 1, terms())
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    assert reopened.snapshot()["timing_pending"] == ["buy"]
    recovered = reopened.recover_pending_durability()
    assert recovered["timing_status"] == "VERIFIED"

    lost = make(tmp_path / "lost")[0]
    def lose_observation_receipt(stage):
        if stage == "after_durability_observation":
            raise RuntimeError("observation receipt lost")
    lost.fault = lose_observation_receipt
    with pytest.raises(RuntimeError, match="observation receipt lost"):
        lost.accept("buy", 1, terms())
    lost_reopened = PaperLedgerStore(
        lost.path, policies=lost.policies, calendars=lost.calendars, profile_lease=lost.profile_lease, clock=clock,
    )
    assert lost_reopened.recover_pending_durability() is None
    assert lost_reopened.accept("buy", 1, terms())["timing_status"] == "VERIFIED"
    with sqlite3.connect(lost.path) as db:
        assert db.execute(
            "SELECT count(*) FROM audit WHERE body LIKE '%DURABILITY_OBSERVATION%'"
        ).fetchone()[0] == 1


def test_recovery_rejects_clock_regression_without_changing_pending_commit(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    clock.value = "2026-09-15T09:13:59+08:00"
    with pytest.raises(LedgerError, match="CLOCK_REGRESSION"):
        reopened.recover_pending_durability()
    assert reopened.snapshot()["timing_pending"] == ["buy"]
    clock.value = "2026-09-15T09:14:01+08:00"
    assert reopened.recover_pending_durability()["timing_status"] == "VERIFIED"


def test_recovery_rejects_regression_behind_persisted_precommit_clock_bound(tmp_path):
    store, _ = make(tmp_path)
    values = iter((
        "2026-09-15T09:14:00+08:00",
        "2026-09-15T09:14:59+08:00",
    ))
    def advancing_clock():
        value = datetime.fromisoformat(next(values))
        return ClockReading(value, value, "SYNTHETIC")
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.clock = advancing_clock
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())

    regressed = datetime.fromisoformat("2026-09-15T09:14:01+08:00")
    reopened = PaperLedgerStore(
        store.path,
        policies=store.policies,
        calendars=store.calendars,
        profile_lease=store.profile_lease,
        clock=lambda: ClockReading(regressed, regressed, "SYNTHETIC"),
    )
    with pytest.raises(LedgerError, match="CLOCK_REGRESSION"):
        reopened.recover_pending_durability()
    assert reopened.snapshot()["timing_pending"] == ["buy"]


def test_concurrent_explicit_recovery_appends_one_observation(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    readers = [
        PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
        for _ in range(2)
    ]
    with ThreadPoolExecutor(max_workers=2) as executor:
        outcomes = list(executor.map(lambda reader: reader.recover_pending_durability(), readers))
    assert sum(outcome is None for outcome in outcomes) == 1
    recovered = next(outcome for outcome in outcomes if outcome is not None)
    assert recovered["timing_status"] == "VERIFIED"
    with sqlite3.connect(store.path) as db:
        assert db.execute(
            "SELECT count(*) FROM audit WHERE body LIKE '%DURABILITY_OBSERVATION%'"
        ).fetchone()[0] == 1


def test_recovery_rejects_rewritten_pending_before_image_even_with_rehashed_state(tmp_path):
    store, clock = make(tmp_path)
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("process exited")
    store.fault = crash
    with pytest.raises(RuntimeError):
        store.accept("buy", 1, terms())
    with sqlite3.connect(store.path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        state["pending_commit"]["before_state"]["version"] = 0
        state_body = json.dumps(state, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        seq, audit_body, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(audit_body)
        event["state_hash"] = hashlib.sha256(state_body.encode()).hexdigest()
        audit_body = json.dumps(event, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256((previous + audit_body).encode()).hexdigest()
        db.execute("UPDATE state SET body=? WHERE id=1", (state_body,))
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (audit_body, digest, seq))
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    with pytest.raises(LedgerError, match="PENDING_COMMIT_INVALID"):
        reopened.recover_pending_durability()


def test_calendar_rebinding_cannot_change_accepted_settlement(tmp_path):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    clock.value = "2026-09-15T16:01:00+08:00"
    reopened = PaperLedgerStore(store.path, policies=store.policies,
                               calendars={"calendar@1": ("2026-09-15", "2026-09-17")}, profile_lease=store.profile_lease, clock=clock)
    with pytest.raises(LedgerError, match="HISTORICAL_BINDING_MISMATCH"):
        reopened.confirm("confirm", 2, order["order_id"], evidence(terms()))


def test_evidence_is_copied_before_validation(tmp_path):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    event = evidence(terms())
    clock.value = "2026-09-15T16:01:00+08:00"
    def concurrent_mutation():
        event["price"] = "11.00"
        return clock()
    store.clock = concurrent_mutation
    result = store.confirm("confirm", 2, order["order_id"], event)
    assert result["result"]["price"] == "10.00"
    assert result["state"] == "FILLED"


def test_default_clock_cannot_claim_trusted_time(tmp_path):
    from aq_next.persistence.ledger import system_clock
    store, _ = make(tmp_path)
    store.clock = system_clock
    with pytest.raises(LedgerError, match="CLOCK_UNTRUSTED"):
        store.accept("buy", 1, terms())


def test_later_sell_cannot_consume_earlier_sell_reserved_lot(tmp_path):
    store, clock = make(tmp_path)
    first = store.accept("buy", 1, terms(quantity=50))
    clock.value = "2026-09-15T16:01:00+08:00"
    store.confirm("fill", 2, first["order_id"], evidence(terms(quantity=50)))
    early_t = terms(side="SELL", quantity=50, limit_price="9.00", target_date="2026-09-16")
    early = store.accept("early-sell", 3, early_t)
    next_buy_t = terms(quantity=50, target_date="2026-09-16")
    next_buy = store.accept("next-buy", 4, next_buy_t)
    clock.value = "2026-09-16T16:01:00+08:00"
    store.confirm("next-fill", 5, next_buy["order_id"], evidence(next_buy_t))
    late_t = replace(early_t, target_date="2026-09-17")
    late = store.accept("late-sell", 6, late_t)
    clock.value = "2026-09-17T16:01:00+08:00"
    store.confirm("late-fill", 7, late["order_id"], evidence(late_t))
    store.confirm("early-fill-delayed", 8, early["order_id"], evidence(early_t))
    assert sum(l["quantity"] for l in store.snapshot()["lots"]) == 0


@pytest.mark.parametrize("action", ["cancel", "replace"])
def test_uncertain_release_preserves_exact_before_image(tmp_path, action):
    store, clock = make(tmp_path)
    order = store.accept("buy", 1, terms())
    def late(stage):
        if stage == "after_commit": clock.value = "2026-09-15T09:15:01+08:00"
    store.fault = late
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        if action == "cancel": store.cancel("release", 2, order["order_id"])
        else: store.replace("release", 2, order["order_id"], terms(quantity=50))
    snap = store.snapshot()
    old = snap["orders"][order["order_id"]]
    assert old["reserved_cash"] == "1025.00"
    assert snap["available_cash"] is None
    reopened = PaperLedgerStore(store.path, policies=store.policies, calendars=store.calendars, profile_lease=store.profile_lease, clock=clock)
    assert reopened.snapshot() == snap
