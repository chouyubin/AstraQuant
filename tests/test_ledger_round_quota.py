"""B contract: real Ledger transactions, no network/profile/market permissions."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import replace
import hashlib
import sqlite3
from threading import Barrier

import pytest

from aq_next.execution.round_quota_ledger import RoundQuotaAdmission, RoundQuotaLedger, RoundQuotaLedgerError
from aq_next.persistence.ledger import LedgerError
from test_transaction_ledger import make, terms, evidence, _store_at


def admission(store, t, *, version=None, caps=None, round_key="persistent-task-1"):
    state = store.snapshot()
    return RoundQuotaAdmission.from_payload(dict(
        account_id=state["account_id"], ledger_version=state["version"] if version is None else version,
        round_key=round_key, trading_day=t.target_date, risk_policy_version=1,
        caps=caps or {}, input_digest=hashlib.sha256(b"SYNTHETIC risk inputs").hexdigest(),
    ))


def accept(store, key="buy", t=None, *, caps=None):
    t = t or terms()
    a = admission(store, t, caps=caps)
    return store.accept(key, a.ledger_version, t, risk_admission=a), a


def test_acceptance_and_receipt_replay_do_not_double_count(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    t = terms()
    result, a = accept(store, caps={"round_max_orders": 1, "round_max_buy_qty": 100})
    assert store.accept("buy", 1, t, risk_admission=a) == result
    view = store.quota_view(a.round_key)
    assert (view["bought_qty"], view["orders_used"], view["buy_amount"]) == (100, 1, "1020.00")
    proof = store.command_receipt("buy", payload=dict(action="ACCEPT", terms=t.persisted(), risk_admission=a.persisted()), expected_version=1)
    assert proof["status"] == "COMMITTED"
    assert store.command_receipt("buy", expected_digest=proof["request_digest"]) == proof
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.accept("buy", 1, replace(t, quantity=50), risk_admission=a)
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.command_receipt("buy", expected_digest="0" * 64)


def test_initialization_command_receipt_preserves_request_and_version(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = _store_at(tmp_path / "paper.sqlite", profile_lease=profile_lease)
    result = store.initialize("isolated-paper", "100000.00", origin="PAPER_DEFAULT", command_key="init")
    store.control("start", 0, "resume")
    reopened = _store_at(store.path, profile_lease=profile_lease)
    before = reopened.snapshot()
    payload = {"action": "INITIALIZE_ACCOUNT", "initial_cash": "100000.00"}
    digest = hashlib.sha256(b'{"action":"INITIALIZE_ACCOUNT","initial_cash":"100000.00"}').hexdigest()

    proof = reopened.command_receipt("init")
    assert proof == {
        "status": "COMMITTED", "key": "init", "action": "INITIALIZE_ACCOUNT",
        "request_digest": digest, "request": payload, "result": result, "ledger_version": 1,
    }
    assert proof["result"]["version"] == 0
    assert reopened.command_receipt("init", payload=payload, expected_digest=digest) == proof
    for mismatch in (
        {"payload": {**payload, "initial_cash": "2000.00"}},
        {"expected_digest": "0" * 64},
        {"expected_version": 0},
        {"payload": payload, "expected_version": 1},
    ):
        with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
            reopened.command_receipt("init", **mismatch)
    assert reopened.snapshot() == before


def test_preaccept_rejections_do_not_consume_count_or_audit(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    before = store.snapshot()
    t = terms(quantity=300)
    a = admission(store, t)
    with pytest.raises(LedgerError, match="INSUFFICIENT_CASH"):
        store.accept("no-cash", 1, t, risk_admission=a)
    assert store.snapshot() == before
    assert store.command_receipt("no-cash")["status"] == "ABSENT"
    assert store.quota_view(a.round_key)["orders_used"] == 0


def test_cancel_releases_quantity_but_keeps_accepted_count(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    result, a = accept(store)
    store.cancel("cancel", 2, result["order_id"])
    view = store.quota_view(a.round_key)
    assert (view["bought_qty"], view["buy_amount"], view["orders_used"]) == (0, "0", 1)
    with pytest.raises(LedgerError, match="QUOTA_EXCEEDED_ORDER_COUNT"):
        accept(store, "second", caps={"round_max_orders": 1})


def test_filled_quantity_and_count_survive_reopen(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, clock = make(tmp_path, profile_lease=profile_lease)
    result, a = accept(store)
    clock.value = "2026-09-15T16:01:00+08:00"
    store.confirm("fill", 2, result["order_id"], evidence(terms()))
    reopened = _store_at(store.path, profile_lease=profile_lease)
    assert reopened.quota_view(a.round_key) == store.quota_view(a.round_key)
    assert reopened.quota_view(a.round_key)["bought_qty"] == 100
    assert reopened.command_receipt("buy")["status"] == "COMMITTED"


def test_replace_uses_delta_and_new_accepted_count(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    result, a = accept(store, caps={"round_max_buy_qty": 120})
    t = terms(quantity=120)
    newer = admission(store, t, caps={"round_max_buy_qty": 120, "round_max_orders": 2})
    replacement = store.replace("replace", 2, result["order_id"], t, risk_admission=newer)
    assert store.replace("replace", 2, result["order_id"], t, risk_admission=newer) == replacement
    view = store.quota_view(a.round_key)
    assert (view["bought_qty"], view["orders_used"]) == (120, 2)


@pytest.mark.parametrize("caps,quantity,code", [
    ({"round_max_buy_qty": 100}, 120, "QUOTA_EXCEEDED_ROUND_BUY"),
    ({"round_max_orders": 1}, 100, "QUOTA_EXCEEDED_ORDER_COUNT"),
    ({"round_max_amount": "1020"}, 120, "QUOTA_EXCEEDED_AMOUNT"),
])
def test_rejected_replace_retains_old_occupation(tmp_path, caps, quantity, code, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    result, a = accept(store)
    before = store.snapshot()
    t = terms(quantity=quantity)
    newer = admission(store, t, caps=caps)
    with pytest.raises(LedgerError, match=code):
        store.replace("replace", 2, result["order_id"], t, risk_admission=newer)
    assert store.snapshot() == before
    assert store.quota_view(a.round_key)["bought_qty"] == 100
    assert store.command_receipt("replace")["status"] == "ABSENT"


def test_replace_cannot_move_old_order_to_fresh_round(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    result, _ = accept(store)
    newer = admission(store, terms(), round_key="different-round")
    with pytest.raises(LedgerError, match="RISK_ROUND_BINDING_INVALID"):
        store.replace("replace", 2, result["order_id"], terms(), risk_admission=newer)


def test_cap_shrink_below_occupation_blocks_even_a_smaller_new_replacement(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    result, _ = accept(store)
    before = store.snapshot()
    t = terms(quantity=50)
    with pytest.raises(LedgerError, match="QUOTA_POLICY_SHRUNK"):
        store.replace("shrunk", before["version"], result["order_id"], t,
                      risk_admission=admission(store, t, caps={"round_max_buy_qty": 50}))
    assert store.snapshot() == before
    store.cancel("cancel", before["version"], result["order_id"])
    assert store.quota_view("persistent-task-1")["bought_qty"] == 0


def test_two_instances_near_cap_recheck_after_version_conflict(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    first, _ = make(tmp_path, profile_lease=profile_lease)
    second = _store_at(first.path, profile_lease=profile_lease)
    barrier = Barrier(2)
    def run(store, key):
        t = terms(quantity=50)
        a = admission(store, t, caps={"round_max_buy_qty": 50})
        barrier.wait()
        try:
            return store.accept(key, a.ledger_version, t, risk_admission=a)
        except LedgerError as exc:
            if exc.code == "VERSION_CONFLICT":
                try:
                    accept(store, key, t, caps={"round_max_buy_qty": 50})
                except LedgerError as final:
                    return final.code
            return exc.code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda item: run(*item), [(first, "one"), (second, "two")]))
    assert sum(isinstance(r, dict) for r in results) == 1
    assert "QUOTA_EXCEEDED_ROUND_BUY" in results
    assert first.quota_view("persistent-task-1")["bought_qty"] == 50


@pytest.mark.parametrize("stage", ["after_state", "after_command", "before_commit"])
def test_crash_before_commit_leaves_no_order_quota_or_receipt(tmp_path, stage, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    before = store.snapshot()
    def crash(point):
        if point == stage:
            raise RuntimeError("CRASH_BEFORE_COMMIT")
    store.fault = crash
    with pytest.raises(RuntimeError, match="CRASH_BEFORE_COMMIT"):
        accept(store)
    reopened = _store_at(store.path, profile_lease=profile_lease)
    assert reopened.snapshot() == before
    assert reopened.quota_view("persistent-task-1")["orders_used"] == 0
    assert reopened.command_receipt("buy")["status"] == "ABSENT"


@pytest.mark.parametrize("operation", ["ACCEPT", "CANCEL", "REPLACE"])
def test_pending_receipt_preserves_occupation_and_cannot_auto_release(tmp_path, operation, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, clock = make(tmp_path, profile_lease=profile_lease)
    old = None
    if operation != "ACCEPT":
        old, _ = accept(store)
    def crash(point):
        if point == "after_commit":
            raise RuntimeError("LOST_RECEIPT")
    store.fault = crash
    with pytest.raises(RuntimeError, match="LOST_RECEIPT"):
        if operation == "ACCEPT":
            accept(store, "pending")
        elif operation == "CANCEL":
            store.cancel("pending", 2, old["order_id"])
        else:
            t = terms(quantity=50)
            store.replace("pending", 2, old["order_id"], t, risk_admission=admission(store, t))
    reopened = _store_at(store.path, profile_lease=profile_lease)
    assert reopened.command_receipt("pending")["status"] == "PENDING"
    used = reopened.quota_view("persistent-task-1")
    assert used["unknown"] and used["bought_qty"] >= 100
    # A late trusted observation cannot manufacture a timely receipt.
    reopened.clock.value = "2026-09-15T09:16:00+08:00"
    with pytest.raises(LedgerError, match="COMMIT_TIME_UNCERTAIN"):
        reopened.recover_pending_durability()
    assert reopened.command_receipt("pending")["status"] == "UNVERIFIED"
    assert reopened.quota_view("persistent-task-1")["bought_qty"] >= 100
    assert reopened.snapshot()["hard_lock"]


def test_product_ledger_requires_admission_and_legacy_bytes_stay_unchanged(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    before = store.snapshot()
    store.require_risk_admission = True
    with pytest.raises(LedgerError, match="RISK_GATE_NOT_READY"):
        store.accept("missing-gate", 1, terms())
    assert store.snapshot() == before
    assert not any("risk_admission" in o for o in before["orders"].values())
    accept(store)


@pytest.mark.parametrize("operation,qty,count", [("ACCEPT", 100, 1), ("CANCEL", 0, 1), ("REPLACE", 50, 2)])
def test_timely_recovery_uses_committed_ledger_fact(operation, qty, count, tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    old = accept(store)[0] if operation != "ACCEPT" else None
    def crash(stage):
        if stage == "after_commit":
            raise RuntimeError("CONTROLLED_LOST_RECEIPT")
    store.fault = crash
    with pytest.raises(RuntimeError):
        if operation == "ACCEPT":
            accept(store, "pending")
        elif operation == "CANCEL":
            store.cancel("pending", 2, old["order_id"])
        else:
            t = terms(quantity=50)
            store.replace("pending", 2, old["order_id"], t, risk_admission=admission(store, t))
    reopened = _store_at(store.path, profile_lease=profile_lease)
    assert reopened.command_receipt("pending")["status"] == "PENDING"
    assert reopened.quota_view("persistent-task-1")["unknown"]
    reopened.recover_pending_durability()
    assert reopened.command_receipt("pending")["status"] == "COMMITTED"
    used = reopened.quota_view("persistent-task-1")
    assert not used["unknown"] and used["bought_qty"] == qty and used["orders_used"] == count


def test_legacy_schema_and_unknown_are_preserved_not_dropped(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    store, _ = make(tmp_path, profile_lease=profile_lease)
    path = tmp_path / "legacy-risk.sqlite3"
    with profile_lease.commit_operation(), closing(sqlite3.connect(path)) as db:
        with db:
            db.execute("CREATE TABLE round_quota_reservation (reservation_key TEXT, status TEXT)")
            db.execute("INSERT INTO round_quota_reservation VALUES ('old', 'UNKNOWN')")
    with profile_lease.operation():
        before = path.read_bytes()
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_MIGRATION_REQUIRED"):
        RoundQuotaLedger(path, ledger=store, profile_lease=profile_lease)
    with profile_lease.operation():
        assert path.read_bytes() == before
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_MIGRATION_REQUIRED"):
        RoundQuotaLedger(path, profile_lease=profile_lease)
    with profile_lease.operation(), closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM round_quota_reservation").fetchall() == [("old", "UNKNOWN")]
