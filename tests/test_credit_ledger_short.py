"""Fail-closed regression for the not-yet-bound PAPER_CREDIT execution slice."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
import hashlib
import json
import sqlite3

import pytest

from aq_next.execution.credit_contract import credit_policy_from_config
from aq_next.execution.credit_reducer import reduce_credit_short
from aq_next.execution.credit_execution import make_credit_price_floor_evidence
from aq_next.paper_account import initialize_account, inspect_account_identity
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from test_credit_reducer import _binding, _command, _event, _floor_event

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


def _source(revision):
    return {
        "revision": revision, "source": "CONTROLLED fixture evidence",
        "obtained_at": "2026-09-22T10:00:00+08:00",
        "available_at": "2026-09-22T10:05:00+08:00",
    }


def _policy(policy_id="CONTROLLED-CREDIT-POLICY@1"):
    return credit_policy_from_config({
        "policy_id": policy_id, "policy_version": "AQN-PAPER-CREDIT-POLICY/2",
        "investor_category": "CONTROLLED_GENERAL_INVESTOR",
        "financing_limit": "500000.00", "per_instrument_limit": "200000.00",
        "stock_loan_inventory": {
            "revision": "CONTROLLED-INVENTORY@1", "source": "PAPER_ASSUMPTION",
            "obtained_at": "2026-09-22T10:00:00+08:00",
            "available_at": "2026-09-22T10:05:00+08:00",
            "items": [{"instrument_id": "CN.SH.600000", "quantity": 100}],
        },
        "eligibility": {
            "evidence": _source("CONTROLLED-ELIGIBILITY@1"),
            "entries": [{"instrument_id": "CN.SH.600000", "financing_eligible": True,
                         "short_eligible": True}],
        },
        "initial_financing_margin_ratio": "1.00", "initial_short_margin_ratio": "1.00",
        "applicable_financing_margin_floor": "1.00", "applicable_short_margin_floor": "1.00",
        "maintenance_warning_ratio": "1.50", "maintenance_close_ratio": "1.30",
        "financing_annual_rate": "0.081", "stock_loan_annual_rate": "0.101",
        "max_contract_days": 180,
        "fee_policy": {
            "version": "CONTROLLED-FEE@1", "currency": "CNY",
            "day_count_basis": "ACTUAL_365_NATURAL_DAYS",
            "financing_charge_basis": "OUTSTANDING_PRINCIPAL",
            "stock_loan_charge_basis": "BOUND_OPEN_VALUE", "minimum_charge_days": 1,
            "rounding_quantum": "0.01", "rounding_mode": "CEILING",
            "source": _source("CONTROLLED-FEE-SOURCE@1"),
        },
        "repayment_order": ["INTEREST_AND_FEES", "PRINCIPAL"],
        "risk_disposition_permission": {
            "accepted_order_tail_while_paused": True, "debt_accrual_while_paused": True,
            "new_reducing_orders_while_paused": False,
            "forced_close_orders_while_paused": False,
        },
        "policy_source": _source("CONTROLLED-POLICY-SOURCE@1"),
        "market_rules": _source("CONTROLLED-MARKET-RULES@1"),
        "equity_coverage": {
            "evidence": _source("CONTROLLED-EQUITY@1"),
            "status": "INCOMPLETE_BLOCK_NEW_RISK", "covered_event_types": ["CASH_DIVIDEND"],
            "unsupported_event_types": ["COMPLEX_REORGANIZATION"],
        },
    })


def _store(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir(parents=True)
    lease = _lease_support.at(profile)
    initialize_account(
        profile, lease, command_key="credit-genesis", initial_cash="100000.00",
        precommit_guard=lambda: None, account_type="PAPER_CREDIT", credit_policy=_policy(),
    )
    lease.close()
    path = profile / "paper.sqlite3"
    days = ("2026-09-23", "2026-09-24")
    return PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={"CAL": days}), path


def _terms():
    return OrderTerms(
        instrument_id="CN.SH.600000", side="SELL", quantity=100,
        target_date="2026-09-23", decision_at="2026-09-23T09:59:00+08:00",
        knowledge_cutoff="2026-09-23T09:58:00+08:00", policy_id="UNTRUSTED",
        calendar_id="CAL", strategy_id="CONTROLLED", limit_price="10.00",
    )


def _db_rows(path):
    with sqlite3.connect(path) as db:
        return tuple(
            db.execute(f"SELECT * FROM {table} ORDER BY 1").fetchall()
            for table in ("state", "commands", "audit")
        )


def _rewrite_state_and_last_audit(path, change):
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        change(state)
        state_raw = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
        seq, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(raw)
        event["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
        event_raw = canonical(event)
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
            event_raw, hashlib.sha256((previous + event_raw).encode()).hexdigest(), seq,
        ))


def _rewrite_credit_receipt_and_chain(path, key, change):
    with sqlite3.connect(path) as db:
        rows = db.execute("SELECT seq,body FROM audit ORDER BY seq").fetchall()
        events = [(seq, json.loads(body)) for seq, body in rows]
        matched = False
        for _, event in events:
            command = event.get("details", {}).get("command")
            if type(command) is dict and command.get("key") == key:
                receipt = json.loads(command["result"])
                change(receipt)
                command["result"] = canonical(receipt)
                db.execute(
                    "UPDATE commands SET result=? WHERE key=?",
                    (command["result"], key),
                )
                matched = True
        assert matched
        previous = "0" * 64
        for seq, event in events:
            raw = canonical(event)
            digest = hashlib.sha256((previous + raw).encode()).hexdigest()
            db.execute(
                "UPDATE audit SET body=?,previous=?,digest=? WHERE seq=?",
                (raw, previous, digest, seq),
            )
            previous = digest


def _append_forged_credit_command(path, binding, command):
    """Build an internally coherent row set that bypasses the Ledger tail gate."""
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        expected_version = state["version"]
        reduced, credit_receipt = reduce_credit_short(
            state["credit_short_state"], command, binding,
        )
        state["credit_short_state"] = reduced
        state["version"] += 1
        request = canonical({
            "payload": {"action": "CREDIT_SHORT_COMMAND", "command": command},
            "expected_version": expected_version,
        })
        receipt = {
            "status": "APPLIED", "ledger_version": state["version"],
            "credit_receipt": credit_receipt,
            "credit_capability_status": "CONTRACT_ONLY_NOT_CONNECTED",
            "host_clock_status": "HOST_CLOCK_UNAUTHENTICATED",
        }
        result = canonical(receipt)
        stored_command = {
            "key": command["command_key"], "body": request, "result": result,
        }
        state_raw = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
        db.execute(
            "INSERT INTO commands VALUES(?,?,?)",
            (command["command_key"], request, result),
        )
        previous = db.execute(
            "SELECT digest FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()[0]
        body = canonical({
            "action": "CREDIT_SHORT_COMMAND", "version": state["version"],
            "state_hash": hashlib.sha256(state_raw.encode()).hexdigest(),
            "details": {"command": stored_command},
        })
        db.execute(
            "INSERT INTO audit(body,previous,digest) VALUES(?,?,?)",
            (body, previous, hashlib.sha256((previous + body).encode()).hexdigest()),
        )


def test_no_credit_order_api_and_control_cannot_open_initial_gate(tmp_path):
    store, path = _store(tmp_path)
    before = _db_rows(path)
    assert store.snapshot()["new_enabled"] is False
    for name in ("accept_credit_order", "confirm_credit_order", "cancel_credit_order"):
        assert not hasattr(store, name)
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        store.control("resume-credit", 0, "resume")
    assert _db_rows(path) == before


@pytest.mark.parametrize("operation", ["accept", "cancel", "replace", "confirm", "expire"])
def test_generic_order_paths_reject_credit_before_any_write(tmp_path, operation):
    store, path = _store(tmp_path)
    before, terms = _db_rows(path), _terms()
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        if operation == "accept":
            store.accept("untrusted-accept", 0, terms)
        elif operation == "cancel":
            store.cancel("untrusted-cancel", 0, "C-forged")
        elif operation == "replace":
            store.replace("untrusted-replace", 0, "C-forged", terms)
        elif operation == "confirm":
            store.confirm("untrusted-confirm", 0, "C-forged", {
                "kind": "EVENT", "price": "10.00", "fee": "0.00",
                "event_reference": "REUSED", "available_at": "2026-09-23T10:00:00+08:00",
            })
        else:
            store.expire_unfilled("untrusted-expire", 0, "C-forged")
    assert _db_rows(path) == before


@pytest.mark.parametrize("change", [
    lambda state: state.update({"new_enabled": True}),
    lambda state: state.update({"cash": "101000.00", "realized_pnl": "1000.00"}),
    lambda state: state["orders"].update({"C-forged": {"state": "FILLED"}}),
    lambda state: state["credit_resources"]["stock_loan_inventory"][0]["balance"].update(
        {"available": 0, "outstanding": 100}
    ),
])
def test_coherent_current_state_rewrite_is_rejected(tmp_path, change):
    _, path = _store(tmp_path)
    _rewrite_state_and_last_audit(path, change)
    with pytest.raises(LedgerError, match="CREDIT_GENESIS_STATE_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()


def test_pending_before_state_policy_swap_is_rejected_before_recovery(tmp_path):
    _, path = _store(tmp_path)
    other = _policy("CONTROLLED-OTHER-CREDIT-POLICY@1")

    def inject(state):
        before = json.loads(canonical(state))
        before["policy_binding"] = other.binding()
        state["pending_commit"] = {"key": "forged", "before_state": before}

    _rewrite_state_and_last_audit(path, inject)
    with pytest.raises(LedgerError, match="CREDIT_GENESIS_STATE_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).recover_pending_durability()


def test_untrusted_events_and_changed_calendar_never_create_credit_state(tmp_path):
    store, path = _store(tmp_path)
    before = _db_rows(path)
    changed = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path), policies={}, calendars={"CAL": ("2026-09-23", "2026-09-25")}
    )
    assert changed.snapshot() == store.snapshot()
    evidence_rows = (
        {"kind": "EVENT", "event_reference": "REUSED", "price": "10.00", "fee": "0.00"},
        {"kind": "EVENT", "event_reference": "REUSED", "price": "10.00", "fee": "999.00"},
        {"kind": "NO_EVENT", "event_reference": "REUSED"},
    )
    for index, evidence in enumerate(evidence_rows):
        with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
            changed.confirm(f"evidence-{index}", 0, "C-forged", evidence)
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        changed.accept("calendar-rewrite", 0, _terms())
    assert _db_rows(path) == before


def test_cash_ledger_remains_writable_and_unchanged(tmp_path):
    path = tmp_path / "cash.sqlite3"
    cash = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    cash.initialize("cash", "1000.00", origin="SYNTHETIC")
    assert cash.snapshot()["available_cash"] == "1000.00"
    assert cash.snapshot()["orders"] == {}


def _integrated_store(tmp_path, *, fault=None, inventory_quantity=100, simulated=False):
    binding, _ = _binding(inventory_quantity=inventory_quantity, simulated=simulated)
    profile = tmp_path / "integrated-profile"
    profile.mkdir(parents=True)
    lease = _lease_support.at(profile)
    initialize_account(
        profile, lease, command_key="credit-genesis", initial_cash="100000.00",
        precommit_guard=lambda: None, account_type="PAPER_CREDIT",
        credit_policy=binding.credit_policy,
    )
    lease.close()
    path = profile / "paper.sqlite3"
    store = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path),
        policies={binding.execution_policy.policy_id: binding.execution_policy},
        calendars={binding.calendar_id: binding.calendar_days},
        fault=fault,
    )
    store.bind_credit_execution_policy(
        "bind-credit-execution", 0,
        policy=binding.execution_policy,
        calendar_id=binding.calendar_id,
        calendar_days=binding.calendar_days,
    )
    return store, path, binding


def _accept_short_command(
    binding, *, key="accept-short", version=0, order="short-1",
    floor_basis="LATEST_TRADE", floor_record=None,
):
    return _command(
        "ACCEPT_SHORT", key, version,
        order_id=order, instrument_id="CN.SH.600000", quantity=100,
        limit_price="10.00", target_date="2026-09-23",
        decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis=floor_basis,
        price_floor_record=floor_record or _floor_event(binding, "2026-09-23", price="8.00"),
    )


def _apply_full_short_return(store, binding):
    accepted = store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    opened = store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(
                binding, "2026-09-23", price="10.00", row="short-fill",
            ),
        ),
    )
    return_accepted = store.apply_credit_short_command(
        "accept-return", 3,
        _command(
            "ACCEPT_RETURN", "accept-return", 2,
            order_id="return-1", debt_id="DEBT:short-1", quantity=100,
            limit_price="11.00", target_date="2026-09-24",
            decision_at="2026-09-24T10:05:00+08:00",
            knowledge_cutoff="2026-09-24T10:04:00+08:00",
        ),
    )
    closed = store.apply_credit_short_command(
        "execute-return", 4,
        _command(
            "EXECUTE_RETURN", "execute-return", 3, order_id="return-1",
            event_record=_event(
                binding, "2026-09-24", price="8.00", row="return-fill",
            ),
        ),
    )
    return accepted, opened, return_accepted, closed


def test_credit_short_and_full_return_are_one_authoritative_ledger_history(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    receipts = _apply_full_short_return(store, binding)
    assert [item["ledger_version"] for item in receipts] == [2, 3, 4, 5]
    assert [item["credit_receipt"]["status"] for item in receipts] == [
        "ACCEPTED", "FILLED", "ACCEPTED", "FILLED",
    ]
    assert {item["host_clock_status"] for item in receipts} == {
        "HOST_CLOCK_UNAUTHENTICATED",
    }
    state = store.snapshot()
    credit = state["credit_short_state"]
    assert state["version"] == 5
    assert state["execution_status"] == "CREDIT_NOT_CONNECTED"
    assert state["credit_capability_status"] == "CONTRACT_ONLY_NOT_CONNECTED"
    # The old STATE/1 account fields stay the immutable, disconnected genesis
    # envelope.  They are not a second live trading projection: all mutable
    # short cash/debt/inventory lives under the replay-validated reducer state.
    assert state["cash"] == state["initial_cash"] == "100000.00"
    assert state["orders"] == {}
    assert state["debts"] == []
    assert state["credit_resources"]["stock_loan_inventory"][0]["balance"] == {
        "total": 100, "available": 100, "reserved": 0, "outstanding": 0,
    }
    assert credit["cash_balance"] != state["cash"]
    assert credit["debts"]["DEBT:short-1"]["status"] == "CLOSED"
    assert credit["orders"]["short-1"]["accepted_at"] == "2026-09-23T10:05:00+08:00"
    assert credit["orders"]["short-1"]["event_occurred_at"] == "2026-09-23T10:06:00+08:00"
    assert credit["orders"]["short-1"]["event_available_at"] == "2026-09-23T10:07:00+08:00"
    assert credit["orders"]["short-1"]["observed_at"] == "2026-09-23T10:08:00+08:00"
    assert credit["inventory"]["CN.SH.600000"] == {
        "total": 100, "available": 100, "reserved": 0, "outstanding": 0,
    }

    identity = inspect_account_identity(path.parent)
    assert identity["status"] == "COMPLETE"
    assert identity["evolved"] is True
    assert identity["account"]["account_type"] == "PAPER_CREDIT"
    assert identity["account"]["credit_short_state"] == credit
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM state").fetchone()[0] == 1
        assert db.execute("SELECT count(*) FROM commands").fetchone()[0] == 6
        assert [json.loads(row[0])["action"] for row in db.execute(
            "SELECT body FROM audit ORDER BY seq"
        )] == [
            "INITIALIZE_CREDIT", "CREDIT_EXECUTION_BIND",
            "CREDIT_SHORT_COMMAND", "CREDIT_SHORT_COMMAND",
            "CREDIT_SHORT_COMMAND", "CREDIT_SHORT_COMMAND",
        ]
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot() == state


def test_credit_ledger_replays_new_capacity_free_simulated_price_floor(tmp_path):
    store, path, binding = _integrated_store(tmp_path, simulated=True)
    floor = make_credit_price_floor_evidence(
        binding,
        source_provider="akshare-tencent-sina@1.18.95",
        source_record_id="minute-bar-20260923-1003",
        source_payload_sha256="d" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:03:00+08:00",
        available_at="2026-09-23T10:04:00+08:00",
        price="8.00",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    ).record()
    accepted = store.apply_credit_short_command(
        "accept-short", 1,
        _accept_short_command(
            binding, floor_basis="PAPER_SIMULATED_BAR_CLOSE", floor_record=floor,
        ),
    )
    assert accepted["credit_receipt"]["status"] == "ACCEPTED"
    recovered = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert recovered["credit_short_state"]["orders"]["short-1"]["price_floor"] == "8.00"
    assert recovered["credit_capability_status"] == "CONTRACT_ONLY_NOT_CONNECTED"


def test_credit_short_command_idempotency_conflict_and_lost_receipt(tmp_path):
    class Fault:
        armed = False

        def __call__(self, point):
            if self.armed and point == "after_commit":
                raise RuntimeError("controlled lost receipt")

    fault = Fault()
    store, path, binding = _integrated_store(tmp_path, fault=fault)
    command = _accept_short_command(binding)
    fault.armed = True
    with pytest.raises(RuntimeError, match="lost receipt"):
        store.apply_credit_short_command("accept-short", 1, command)
    fault.armed = False
    reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    receipt = reopened.apply_credit_short_command("accept-short", 1, command)
    assert receipt["ledger_version"] == 2
    before = _db_rows(path)
    assert reopened.apply_credit_short_command("accept-short", 1, command) == receipt
    changed = deepcopy(command)
    changed["limit_price"] = "11.00"
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        reopened.apply_credit_short_command("accept-short", 1, changed)
    assert _db_rows(path) == before


def test_credit_short_failure_before_commit_rolls_back_all_tables(tmp_path):
    class Fault:
        armed = False

        def __call__(self, point):
            if self.armed and point == "after_command":
                raise RuntimeError("controlled rollback")

    fault = Fault()
    store, path, binding = _integrated_store(tmp_path, fault=fault)
    before = _db_rows(path)
    fault.armed = True
    with pytest.raises(RuntimeError, match="controlled rollback"):
        store.apply_credit_short_command(
            "accept-short", 1, _accept_short_command(binding),
        )
    assert _db_rows(path) == before
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["version"] == 1


def test_credit_control_and_short_commands_share_outer_order_and_tail_authority(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    paused = store.control("pause-credit", 2, "pause")
    assert paused["version"] == 3
    # This policy explicitly permits accepted-order tail while paused.
    filled = store.apply_credit_short_command(
        "execute-short", 3,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(
                binding, "2026-09-23", price="10.00", row="short-fill",
            ),
        ),
    )
    assert filled["ledger_version"] == 4
    assert filled["credit_receipt"]["status"] == "FILLED"
    reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert reopened["credit_short_state"]["paused"] is True
    assert reopened["credit_short_state"]["new_risk_enabled"] is False

    blocked, _, blocked_binding = _integrated_store(tmp_path / "blocked")
    blocked.control("revoke-first", 1, "revoke_tail")
    before = _db_rows(tmp_path / "blocked" / "integrated-profile" / "paper.sqlite3")
    with pytest.raises(LedgerError, match="CREDIT_REDUCER_NEW_RISK_DISABLED"):
        blocked.apply_credit_short_command(
            "accept-after-control", 2,
            _accept_short_command(blocked_binding, key="accept-after-control"),
        )
    assert _db_rows(tmp_path / "blocked" / "integrated-profile" / "paper.sqlite3") == before


def test_concurrent_credit_short_commands_commit_one_outer_version(tmp_path):
    store, path, binding = _integrated_store(tmp_path, inventory_quantity=200)
    commands = (
        _accept_short_command(binding, key="accept-a", order="short-a"),
        _accept_short_command(binding, key="accept-b", order="short-b"),
    )

    def apply(command):
        try:
            return store.apply_credit_short_command(
                command["command_key"], 1, command,
            )["status"]
        except LedgerError as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        outcomes = sorted(pool.map(apply, commands))
    assert outcomes == ["APPLIED", "VERSION_CONFLICT"]
    state = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert state["version"] == 2
    assert len(state["credit_short_state"]["orders"]) == 1


def test_inventory_and_event_capacity_competition_roll_back_without_partial_write(tmp_path):
    store, path, binding = _integrated_store(tmp_path, inventory_quantity=200)
    store.apply_credit_short_command(
        "accept-a", 1, _accept_short_command(binding, key="accept-a", order="short-a"),
    )
    store.apply_credit_short_command(
        "accept-b", 2,
        _accept_short_command(
            binding, key="accept-b", version=1, order="short-b",
        ),
    )
    event = _event(
        binding, "2026-09-23", price="10.00", row="shared-row", quantity=100,
    )
    store.apply_credit_short_command(
        "execute-a", 3,
        _command(
            "EXECUTE_SHORT", "execute-a", 2,
            order_id="short-a", event_record=event,
        ),
    )
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_REDUCER_EVENT_CAPACITY_EXHAUSTED"):
        store.apply_credit_short_command(
            "execute-b", 4,
            _command(
                "EXECUTE_SHORT", "execute-b", 3,
                order_id="short-b", event_record=event,
            ),
        )
    assert _db_rows(path) == before
    credit = store.snapshot()["credit_short_state"]
    assert credit["orders"]["short-b"]["status"] == "ACCEPTED"
    assert credit["inventory"]["CN.SH.600000"] == {
        "total": 200, "available": 0, "reserved": 100, "outstanding": 100,
    }
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot() == store.snapshot()


def test_ledger_rejects_acceptance_backdated_before_releasing_observation(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    _apply_full_short_return(store, binding)
    before_rows = _db_rows(path)
    before_state = store.snapshot()
    backdated = _command(
        "ACCEPT_SHORT", "reuse-before-return-observation", 4,
        order_id="short-2", instrument_id="CN.SH.600000", quantity=100,
        limit_price="10.00", target_date="2026-09-24",
        decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
        accepted_at="2026-09-24T10:05:00+08:00",
        price_floor_basis="LATEST_TRADE",
        price_floor_record=_floor_event(binding, "2026-09-24", price="8.00"),
    )
    with pytest.raises(LedgerError, match="CREDIT_REDUCER_COMMAND_ORDERING_INVALID"):
        store.apply_credit_short_command(
            "reuse-before-return-observation", 5, backdated,
        )
    assert _db_rows(path) == before_rows
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot() == before_state


def test_revoke_tail_blocks_an_accepted_credit_fill_atomically(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    store.control("revoke-tail", 2, "revoke_tail")
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_TAIL_REVOKED"):
        store.apply_credit_short_command(
            "execute-short", 3,
            _command(
                "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
                event_record=_event(
                    binding, "2026-09-23", price="10.00", row="blocked-fill",
                ),
            ),
        )
    assert _db_rows(path) == before


def test_revoke_tail_blocks_new_return_reservation_before_any_write(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(
                binding, "2026-09-23", price="10.00", row="short-fill",
            ),
        ),
    )
    store.control("revoke-tail", 3, "revoke_tail")
    before_rows = _db_rows(path)
    before_state = store.snapshot()
    command = _command(
        "ACCEPT_RETURN", "accept-return-after-revoke", 2,
        order_id="return-1", debt_id="DEBT:short-1", quantity=100,
        limit_price="11.00", target_date="2026-09-24",
        decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
    )
    with pytest.raises(LedgerError, match="CREDIT_TAIL_REVOKED"):
        store.apply_credit_short_command(
            "accept-return-after-revoke", 4, command,
        )
    assert _db_rows(path) == before_rows
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot() == before_state


def test_replay_rejects_return_accepted_after_tail_revocation(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(
                binding, "2026-09-23", price="10.00", row="short-fill",
            ),
        ),
    )
    store.control("revoke-tail", 3, "revoke_tail")
    forged_return = _command(
        "ACCEPT_RETURN", "forged-return-after-revoke", 2,
        order_id="return-1", debt_id="DEBT:short-1", quantity=100,
        limit_price="11.00", target_date="2026-09-24",
        decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
    )
    _append_forged_credit_command(path, binding, forged_return)
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_SHORT_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


def test_replay_rejects_coherently_rewritten_credit_short_projection(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    _rewrite_state_and_last_audit(
        path,
        lambda state: state["credit_short_state"]["inventory"]["CN.SH.600000"].update(
            {"available": 100, "reserved": 0}
        ),
    )
    forged = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_SHORT_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged


def test_replay_rejects_coherently_rewritten_credit_short_receipt(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding),
    )
    _rewrite_credit_receipt_and_chain(
        path, "accept-short",
        lambda receipt: receipt["credit_receipt"].update({"margin_reserved": "0.00"}),
    )
    forged = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_SHORT_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged


def test_credit_short_command_key_mismatch_rejects_before_write(tmp_path):
    store, path, binding = _integrated_store(tmp_path)
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_SHORT_COMMAND_KEY_MISMATCH"):
        store.apply_credit_short_command(
            "outer-key", 1, _accept_short_command(binding, key="inner-key"),
        )
    assert _db_rows(path) == before
