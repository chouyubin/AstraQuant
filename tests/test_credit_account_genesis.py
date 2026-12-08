"""Controlled, isolated proof of inert PAPER_CREDIT account genesis."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import hashlib
import json
import sqlite3

import pytest

from aq_next.execution.credit_contract import credit_policy_from_config, initial_credit_state
from aq_next.paper_account import (
    PaperAccountError, initialize_account, inspect_account_identity,
    inspect_initialized_account,
)
from aq_next.paper_account_assembly import PaperAccountAssemblyError, assemble_account_siblings
from aq_next.paper_account_config import PaperAccountConfigError, save_account_configuration
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError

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


def _policy():
    source = _source
    return credit_policy_from_config({
        "policy_id": "CONTROLLED-CREDIT-POLICY@1",
        "policy_version": "AQN-PAPER-CREDIT-POLICY/2",
        "investor_category": "CONTROLLED_GENERAL_INVESTOR",
        "financing_limit": "500000.00", "per_instrument_limit": "200000.00",
        "stock_loan_inventory": {
            "revision": "CONTROLLED-INVENTORY@1", "source": "PAPER_ASSUMPTION",
            "obtained_at": "2026-09-22T10:00:00+08:00",
            "available_at": "2026-09-22T10:05:00+08:00",
            "items": [{"instrument_id": "CN.SH.600000", "quantity": 100}],
        },
        "eligibility": {
            "evidence": source("CONTROLLED-ELIGIBILITY@1"),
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
            "stock_loan_charge_basis": "BOUND_OPEN_VALUE",
            "minimum_charge_days": 1, "rounding_quantum": "0.01",
            "rounding_mode": "CEILING", "source": source("CONTROLLED-FEE-SOURCE@1"),
        },
        "repayment_order": ["INTEREST_AND_FEES", "PRINCIPAL"],
        "risk_disposition_permission": {
            "accepted_order_tail_while_paused": True,
            "debt_accrual_while_paused": True,
            "new_reducing_orders_while_paused": False,
            "forced_close_orders_while_paused": False,
        },
        "policy_source": source("CONTROLLED-POLICY-SOURCE@1"),
        "market_rules": source("CONTROLLED-MARKET-RULES@1"),
        "equity_coverage": {
            "evidence": source("CONTROLLED-EQUITY@1"),
            "status": "INCOMPLETE_BLOCK_NEW_RISK",
            "covered_event_types": ["CASH_DIVIDEND"],
            "unsupported_event_types": ["COMPLEX_REORGANIZATION"],
        },
    })


def _open(tmp_path):
    profile = tmp_path / "controlled-profile"
    profile.mkdir()
    return profile, _lease_support.at(profile)


def _initialize(profile, lease, policy=None, key="credit-genesis", fault=None):
    return initialize_account(
        profile, lease, command_key=key, initial_cash="100000.00",
        precommit_guard=lambda: None, account_type="PAPER_CREDIT",
        credit_policy=policy or _policy(), fault=fault,
    )


def _rewrite_state_with_matching_audit(path, change):
    """Preserve the hash chain to test semantic checks, not just hash failures."""
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        change(state)
        state_raw = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
        seq, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        audit = json.loads(raw)
        audit["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
        audit_raw = canonical(audit)
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
            audit_raw, hashlib.sha256((previous + audit_raw).encode()).hexdigest(), seq,
        ))


def test_credit_genesis_is_one_audited_disabled_transaction_and_reopens(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        policy = _policy()
        receipt = _initialize(profile, lease, policy)
        assert receipt["account_type"] == "PAPER_CREDIT"
        assert receipt["credit_capability_status"] == "CONTRACT_ONLY_NOT_CONNECTED"
        assert receipt["policy_digest"] == policy.digest
        assert _initialize(profile, lease, policy) == receipt
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            assert [db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
                    for name in ("state", "commands", "audit")] == [1, 1, 1]
            assert json.loads(db.execute("SELECT body FROM audit").fetchone()[0])["action"] == "INITIALIZE_CREDIT"
        state = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
        pure = initial_credit_state(account_id=receipt["account_id"],
                                    initial_cash="100000.00", policy=policy).persisted()
        assert {key: state[key] for key in pure} == json.loads(canonical(pure))
        assert state["new_enabled"] is False
        assert state["available_cash"] is None
        assert state["execution_status"] == "CREDIT_NOT_CONNECTED"
        assert inspect_initialized_account(profile)["receipt"] == receipt
        assert inspect_account_identity(profile)["account"]["policy_binding"] == pure["policy_binding"]
        reopened = PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={})
        assert reopened.snapshot() == state
        with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
            reopened.control("resume-credit", 0, "resume")
        assert reopened.snapshot()["version"] == 0
    finally:
        lease.close()


def test_cash_genesis_keeps_exact_legacy_state_receipt_and_audit(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        receipt = initialize_account(profile, lease, command_key="cash-genesis",
                                     initial_cash="100000.00", precommit_guard=lambda: None)
        assert receipt == {"status": "INITIALIZED", "account_id": receipt["account_id"],
                           "initial_cash": "100000.00", "version": 0}
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            state_raw = db.execute("SELECT body FROM state").fetchone()[0]
            request_raw, result_raw = db.execute("SELECT body,result FROM commands").fetchone()
            audit_raw = db.execute("SELECT body FROM audit").fetchone()[0]
        assert set(json.loads(state_raw)) == {
            "account_id", "cash", "initial_cash", "version", "new_enabled",
            "tail_enabled", "read_enabled", "hard_lock", "origin", "orders", "lots",
            "realized_pnl", "policy_bindings", "calendar_bindings",
        }
        assert request_raw == canonical({"action": "INITIALIZE_ACCOUNT", "initial_cash": "100000.00"})
        assert result_raw == canonical(receipt)
        assert json.loads(audit_raw)["action"] == "INITIALIZE"
        assert inspect_initialized_account(profile)["receipt"] == receipt
    finally:
        lease.close()


def test_cash_account_cannot_become_credit_and_credit_cannot_be_configured(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        initialize_account(profile, lease, command_key="cash", initial_cash="100000.00",
                           precommit_guard=lambda: None)
        with pytest.raises(PaperAccountError, match="ACCOUNT_ALREADY_INITIALIZED"):
            _initialize(profile, lease)
    finally:
        lease.close()
    other = tmp_path / "credit-profile"
    other.mkdir()
    lease = _lease_support.at(other)
    try:
        _initialize(other, lease)
        with pytest.raises(PaperAccountConfigError, match="CREDIT_CONFIGURATION_NOT_CONNECTED"):
            save_account_configuration(
                other,
                profile_lease=lease,
                command_key="config",
                configuration={},
            )
        with pytest.raises(PaperAccountAssemblyError, match="CREDIT_ASSEMBLY_NOT_CONNECTED"):
            assemble_account_siblings(other, lease, command_key="assemble")
    finally:
        lease.close()


def test_credit_policy_is_revalidated_before_write_and_on_reopen(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        policy = _policy()
        object.__setattr__(policy, "initial_short_margin_ratio", "0.01")
        with pytest.raises(PaperAccountError, match="CREDIT_POLICY_INVALID"):
            _initialize(profile, lease, policy)
        assert not (profile / "paper.sqlite3").exists()
        _initialize(profile, lease)
        path = profile / "paper.sqlite3"
        _rewrite_state_with_matching_audit(path, lambda s: s["policy_binding"].update(
            {"policy_digest": "0" * 64}
        ))
        with pytest.raises(LedgerError, match="CREDIT_GENESIS_STATE_INVALID"):
            PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
        with pytest.raises(PaperAccountError, match="PAPER_ACCOUNT_STATE_INVALID"):
            inspect_initialized_account(profile)
    finally:
        lease.close()


def test_credit_policy_is_detached_before_profile_publication(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        policy = _policy()
        digest = policy.digest
        def mutate_caller_object():
            object.__setattr__(policy, "initial_short_margin_ratio", "0.01")
        receipt = initialize_account(
            profile, lease, command_key="detached-credit", initial_cash="100000.00",
            precommit_guard=mutate_caller_object, account_type="PAPER_CREDIT",
            credit_policy=policy,
        )
        assert receipt["policy_digest"] == digest
        assert inspect_initialized_account(profile)["receipt"] == receipt
    finally:
        lease.close()


def test_recomputed_digest_does_not_validate_an_illegal_margin(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        _initialize(profile, lease)
        def damage(state):
            binding = state["policy_binding"]
            binding["manifest"]["initial_short_margin_ratio"] = "0.01"
            binding["policy_digest"] = hashlib.sha256(
                canonical(binding["manifest"]).encode()
            ).hexdigest()
        _rewrite_state_with_matching_audit(profile / "paper.sqlite3", damage)
        with pytest.raises(LedgerError, match="CREDIT_POLICY_BINDING_INVALID"):
            PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
    finally:
        lease.close()


@pytest.mark.parametrize("damage", [
    lambda s: s.update(state_schema="AQN-PAPER-CREDIT-STATE/999"),
    lambda s: s.pop("account_type"),
    lambda s: s.update(cash="1.00"),
])
def test_corrupt_or_unknown_credit_state_fails_closed_with_matching_audit(tmp_path, damage):
    profile, lease = _open(tmp_path)
    try:
        _initialize(profile, lease)
        path = profile / "paper.sqlite3"
        _rewrite_state_with_matching_audit(path, damage)
        with pytest.raises(LedgerError):
            PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
        with pytest.raises(PaperAccountError):
            inspect_account_identity(profile)
    finally:
        lease.close()


def test_credit_genesis_cannot_be_downgraded_to_a_valid_cash_state(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        _initialize(profile, lease)
        def downgrade(state):
            preserved = {key: state[key] for key in (
                "account_id", "cash", "initial_cash", "version", "new_enabled",
                "tail_enabled", "read_enabled", "hard_lock", "origin", "orders",
                "lots", "realized_pnl", "policy_bindings", "calendar_bindings",
            )}
            state.clear()
            state.update(preserved)
        _rewrite_state_with_matching_audit(profile / "paper.sqlite3", downgrade)
        with pytest.raises(LedgerError, match="CREDIT_GENESIS_INVALID"):
            PaperLedgerStore(profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={}, calendars={}).snapshot()
    finally:
        lease.close()


def test_credit_genesis_relabelled_as_cash_still_rejects_credit_command(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        _initialize(profile, lease)
        path = profile / "paper.sqlite3"
        with sqlite3.connect(path) as db:
            state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
            cash_state = {key: state[key] for key in (
                "account_id", "cash", "initial_cash", "version", "new_enabled",
                "tail_enabled", "read_enabled", "hard_lock", "origin", "orders",
                "lots", "realized_pnl", "policy_bindings", "calendar_bindings",
            )}
            state_raw = canonical(cash_state)
            db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
            seq, raw, previous = db.execute(
                "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            audit = json.loads(raw)
            audit["action"] = "INITIALIZE"
            audit["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
            audit_raw = canonical(audit)
            db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
                audit_raw, hashlib.sha256((previous + audit_raw).encode()).hexdigest(), seq,
            ))
            assert json.loads(db.execute("SELECT body FROM commands").fetchone()[0])["action"] == "INITIALIZE_CREDIT_ACCOUNT"
            assert db.execute("SELECT status FROM account_setup").fetchone()[0] == "COMPLETE"
        reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
        with pytest.raises(LedgerError, match="CREDIT_GENESIS_INVALID"):
            reopened.snapshot()
        with pytest.raises(LedgerError, match="CREDIT_GENESIS_INVALID"):
            reopened.control("resume-after-downgrade", 0, "resume")
        with pytest.raises(PaperAccountError):
            inspect_account_identity(profile)
    finally:
        lease.close()


def test_credit_setup_rejects_coherent_cash_rewrite_of_state_command_and_audit(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        _initialize(profile, lease)
        path = profile / "paper.sqlite3"
        with sqlite3.connect(path) as db:
            state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
            cash_state = {key: state[key] for key in (
                "account_id", "cash", "initial_cash", "version", "new_enabled",
                "tail_enabled", "read_enabled", "hard_lock", "origin", "orders",
                "lots", "realized_pnl", "policy_bindings", "calendar_bindings",
            )}
            state_raw = canonical(cash_state)
            key = db.execute("SELECT key FROM commands").fetchone()[0]
            request = canonical({"action": "INITIALIZE_ACCOUNT", "initial_cash": state["initial_cash"]})
            result = canonical({
                "status": "INITIALIZED", "account_id": state["account_id"],
                "initial_cash": state["initial_cash"], "version": 0,
            })
            db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
            db.execute("UPDATE commands SET body=?,result=? WHERE key=?", (request, result, key))
            seq, raw, previous = db.execute(
                "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            audit = json.loads(raw)
            audit["action"] = "INITIALIZE"
            audit["details"] = {
                "account_id": state["account_id"], "origin": "PAPER_DEFAULT",
                "command": {"key": key, "body": request, "result": result},
            }
            audit["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
            audit_raw = canonical(audit)
            db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
                audit_raw, hashlib.sha256((previous + audit_raw).encode()).hexdigest(), seq,
            ))
        with pytest.raises(LedgerError, match="ACCOUNT_SETUP_INVALID"):
            PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    finally:
        lease.close()


@pytest.mark.parametrize("key", ["", "x" * 257, "invalid-\ud800"])
def test_direct_credit_api_rejects_invalid_keys_before_any_write(tmp_path, key):
    from aq_next.paper_account import _empty_database_bytes

    path = tmp_path / "paper.sqlite3"
    # Construction is a pure owner preflight and no longer creates the schema,
    # so seed the original empty account database the store opens onto. The
    # reject path must leave every original table at zero rows.
    path.write_bytes(_empty_database_bytes())
    store = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    with pytest.raises(LedgerError, match="CREDIT_INITIALIZATION_INVALID"):
        store.initialize_credit(
            "paper-account-" + "a" * 32, "100000.00", policy=_policy(),
            command_key=key, setup_marker=("AQN-PAPER-ACCOUNT-SETUP@1", "unused", "unused"),
        )
    with sqlite3.connect(path) as db:
        assert [db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in ("state", "commands", "audit")] == [0, 0, 0]


def test_direct_credit_api_accepts_256_character_key_and_reopens(tmp_path):
    from aq_next.paper_account import _empty_database_bytes, _setup_digest

    path = tmp_path / "paper.sqlite3"
    path.write_bytes(_empty_database_bytes())
    account_id = "paper-account-" + "a" * 32
    key = "k" * 256
    policy = _policy()
    pure = initial_credit_state(account_id=account_id, initial_cash="100000.00", policy=policy)
    request = canonical({
        "action": "INITIALIZE_CREDIT_ACCOUNT", "account_type": "PAPER_CREDIT",
        "initial_cash": "100000.00", "policy_digest": pure.persisted()["policy_binding"]["policy_digest"],
    })
    marker = (
        "AQN-PAPER-ACCOUNT-SETUP@1", _setup_digest("EMPTY", None, None, None),
        _setup_digest("COMPLETE", key, request, account_id),
    )
    store = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    receipt = store.initialize_credit(
        account_id, "100000.00", policy=policy, command_key=key, setup_marker=marker,
    )
    assert receipt["account_type"] == "PAPER_CREDIT"
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["available_cash"] is None


@pytest.mark.parametrize("key", [None, "legacy-command"])
def test_legacy_cash_ledger_without_setup_still_reopens(tmp_path, key):
    path = tmp_path / "legacy.sqlite3"
    store = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    store.initialize("legacy-cash", "100000.00", origin="SYNTHETIC", command_key=key)
    with sqlite3.connect(path) as db:
        assert db.execute(
            "SELECT 1 FROM sqlite_master WHERE name='account_setup'"
        ).fetchone() is None
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["available_cash"] == "100000.00"


def test_credit_genesis_rolls_back_and_retry_uses_same_empty_setup(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        def fault(stage):
            if stage == "after_command":
                raise RuntimeError("injected before commit")
        with pytest.raises(RuntimeError, match="injected"):
            _initialize(profile, lease, fault=fault)
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            assert [db.execute(f"SELECT count(*) FROM {name}").fetchone()[0]
                    for name in ("state", "commands", "audit")] == [0, 0, 0]
            assert db.execute("SELECT status FROM account_setup").fetchone()[0] == "EMPTY"
        assert _initialize(profile, lease)["status"] == "INITIALIZED"
    finally:
        lease.close()


def test_concurrent_credit_genesis_replays_one_receipt(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        policy = _policy()
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(_initialize, profile, lease, policy) for _ in range(2)]
            receipts = [future.result() for future in futures]
        assert receipts[0] == receipts[1]
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            assert db.execute("SELECT count(*) FROM audit").fetchone()[0] == 1
    finally:
        lease.close()


def test_credit_initialization_key_conflict_and_lost_receipt(tmp_path):
    profile, lease = _open(tmp_path)
    try:
        def lost_receipt(stage):
            if stage == "after_commit":
                raise RuntimeError("injected lost receipt")
        with pytest.raises(RuntimeError, match="lost receipt"):
            _initialize(profile, lease, fault=lost_receipt)
        committed = inspect_initialized_account(profile)["receipt"]
        assert _initialize(profile, lease) == committed
        with pytest.raises(PaperAccountError, match="ACCOUNT_INITIALIZATION_IDEMPOTENCY_CONFLICT"):
            _initialize(profile, lease, replace(_policy(), financing_limit="600000.00"))
        with pytest.raises(PaperAccountError, match="ACCOUNT_ALREADY_INITIALIZED"):
            _initialize(profile, lease, key="another-key")
        with sqlite3.connect(profile / "paper.sqlite3") as db:
            assert db.execute("SELECT count(*) FROM audit").fetchone()[0] == 1
    finally:
        lease.close()
