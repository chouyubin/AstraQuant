from __future__ import annotations

import json
import sqlite3

import pytest

from aq_next.execution.risk_lock_store import RiskLockStore, RiskLockStoreError
from aq_next.execution.risk_policy_store import (
    FORBIDDEN_RISK_WRITE,
    RISK_POLICY_FIELD_INVALID,
    RiskPolicyStore,
    RiskPolicyStoreError,
)
from aq_next.execution.risk_safety_contract import CONTRACT_ID, sha256_json


ACCOUNT = "paper-safe15-policy"
PROFILE = "paper-profile:policy"
CONFIG = "d" * 64


def _initial_policy(isolated_profile_lease_factory, path, *, enabled=True):
    store = RiskPolicyStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    first = store.save(
        ACCOUNT,
        1,
        {
            "rules": {
                "net_worth_floor": {"enabled": True, "threshold": "800.00"},
                "profit_target": {"enabled": True, "target": "500.00", "basis": "CUMULATIVE_NET"},
                "max_daily_loss": {"enabled": True, "max_daily_loss": "100.00"},
                "max_drawdown_pct": {"enabled": True, "max_drawdown_pct": "0.20"},
                "max_quote_age_s": 60,
            }
        },
        confirmation="USER_INTENT",
    )
    marker = store.save(
        ACCOUNT,
        first["risk_policy_version"],
        {"recovery_contract": {"contract_id": CONTRACT_ID, "enabled": enabled}},
        confirmation="USER_INTENT",
    )
    return store, marker["risk_policy_version"], marker["policy"]


def _contract(policy, version):
    return {
        "contract_id": CONTRACT_ID,
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": CONFIG,
        "risk_policy_version": version,
        "risk_policy_digest": sha256_json(policy),
        "policy_snapshot": policy,
        "trigger_input_digest": "e" * 64,
        "high_water_mark_baseline": "900.00",
    }


def _active_safe_lock(isolated_profile_lease_factory, path):
    store, version, policy = _initial_policy(isolated_profile_lease_factory, path)
    locks = RiskLockStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    lock = locks.trigger_with_safety_contract(
        safety_contract=_contract(policy, version),
        rule="R1",
        trading_day="2026-10-04",
        risk_policy_version=version,
        metric_value="700.00",
        threshold="800.00",
        snapshot_ref="e" * 64,
    )
    return store, locks, version, policy, lock["lock_id"]


def test_old_policy_views_and_storage_omit_new_optional_key(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    store = RiskPolicyStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    assert store.read(ACCOUNT)["policy"] == {"mode": "NORMAL", "rules": {}}
    saved = store.save(
        ACCOUNT,
        1,
        {"rules": {"max_quote_age_s": 30}},
        confirmation="USER_INTENT",
    )
    assert set(saved["policy"]) == {"mode", "rules"}
    with sqlite3.connect(path) as db:
        raw = db.execute("SELECT policy_json FROM risk_policy_store WHERE account_id=?", (ACCOUNT,)).fetchone()[0]
    assert raw == '{"rules":{"max_quote_age_s":30}}'


@pytest.mark.parametrize(
    "value",
    [
        None,
        {},
        {"contract_id": CONTRACT_ID},
        {"enabled": True},
        {"contract_id": CONTRACT_ID, "enabled": 1},
        {"contract_id": "AQN-RISK-SAFE-REDUCE-15M/2", "enabled": True},
        {"contract_id": CONTRACT_ID, "enabled": True, "extra": False},
    ],
)
def test_recovery_marker_rejects_partial_unknown_and_wrongly_typed_values(isolated_profile_lease_factory, tmp_path, value):
    store = RiskPolicyStore(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    with pytest.raises(RiskPolicyStoreError) as exc:
        store.save(
            ACCOUNT,
            1,
            {"recovery_contract": value},
            confirmation="USER_INTENT",
        )
    assert exc.value.code == RISK_POLICY_FIELD_INVALID


def test_only_user_intent_can_change_marker_even_with_system_recovery_actor(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    store, version, _ = _initial_policy(isolated_profile_lease_factory, path)
    with pytest.raises(RiskPolicyStoreError) as exc:
        store.save_system_recovery(
            ACCOUNT,
            version,
            {"recovery_contract": {"contract_id": CONTRACT_ID, "enabled": False}},
            actor="SYSTEM_RECOVERY_TIMER",
        )
    assert exc.value.code == FORBIDDEN_RISK_WRITE
    with pytest.raises(RiskPolicyStoreError) as exc:
        store.save_system_recovery(
            ACCOUNT,
            version,
            {"recovery_contract": None},
            actor="SYSTEM_RECOVERY_TIMER",
        )
    assert exc.value.code == FORBIDDEN_RISK_WRITE
    assert store.read(ACCOUNT)["risk_policy_version"] == version


def test_read_fails_closed_on_a_tampered_persisted_contract_marker(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    store, _, _ = _initial_policy(isolated_profile_lease_factory, path)
    with sqlite3.connect(path) as db:
        db.execute(
            "UPDATE risk_policy_store SET policy_json=? WHERE account_id=?",
            (json.dumps({"mode": "NORMAL", "rules": {}, "recovery_contract": {"enabled": True}}), ACCOUNT),
        )
    with pytest.raises(RiskPolicyStoreError) as exc:
        store.read(ACCOUNT)
    assert exc.value.code == RISK_POLICY_FIELD_INVALID


@pytest.mark.parametrize(
    "rule_patch",
    [
        {"net_worth_floor": {"threshold": "799.99"}},
        {"profit_target": {"target": "500.01"}},
        {"max_daily_loss": {"max_daily_loss": "100.01"}},
        {"max_drawdown_pct": {"max_drawdown_pct": "0.21"}},
        {"net_worth_floor": {"enabled": False}},
        {"profit_target": {"basis": "DAILY_NET"}},
    ],
)
def test_active_safe_lock_rejects_relaxing_or_changing_original_thresholds(isolated_profile_lease_factory, tmp_path, rule_patch):
    store, _, _, _, _ = _active_safe_lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    current = store.read(ACCOUNT)
    with pytest.raises(RiskPolicyStoreError) as exc:
        store.save(
            ACCOUNT,
            current["risk_policy_version"],
            {"rules": rule_patch},
            confirmation="USER_INTENT",
        )
    assert exc.value.code == "RISK_POLICY_SAFETY_THRESHOLD_RELAXED"


@pytest.mark.parametrize(
    "rule_patch",
    [
        {"net_worth_floor": {"threshold": "900.00"}},
        {"profit_target": {"target": "400.00"}},
        {"max_daily_loss": {"max_daily_loss": "90.00"}},
        {"max_drawdown_pct": {"max_drawdown_pct": "0.10"}},
    ],
)
def test_active_safe_lock_allows_tighter_threshold_and_keeps_contract_marker(isolated_profile_lease_factory, tmp_path, rule_patch):
    store, _, _, _, _ = _active_safe_lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    current = store.read(ACCOUNT)
    saved = store.save(
        ACCOUNT,
        current["risk_policy_version"],
        {"rules": rule_patch},
        confirmation="USER_INTENT",
    )
    assert saved["policy"]["recovery_contract"] == {"contract_id": CONTRACT_ID, "enabled": True}
    assert saved["risk_policy_version"] == current["risk_policy_version"] + 1


def test_disabling_timer_keeps_active_lock_and_does_not_create_legacy_release_path(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    store, locks, _, _, lock_id = _active_safe_lock(isolated_profile_lease_factory, path)
    current = store.read(ACCOUNT)
    disabled = store.save(
        ACCOUNT,
        current["risk_policy_version"],
        {"recovery_contract": {"contract_id": CONTRACT_ID, "enabled": False}},
        confirmation="USER_INTENT",
    )
    assert disabled["policy"]["recovery_contract"]["enabled"] is False
    assert locks.get(lock_id)["status"] == "ACTIVE"
    with pytest.raises(RiskLockStoreError) as exc:
        locks.release(lock_id=lock_id, released_by="USER_SESSION")
    assert getattr(exc.value, "code", None) == "SAFETY_PROOF_REQUIRED"

