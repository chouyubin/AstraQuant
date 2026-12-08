from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
import sqlite3

import pytest

from aq_next.execution.risk_lock_store import (
    MODE_REDUCE_ONLY,
    RECOVERY_EXPLICIT_RELEASE_RECHECK,
    RiskLockStore,
    RiskLockStoreError,
    SAFE_LOCK_PREFIX,
)
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.execution.risk_safety_contract import CONTRACT_ID, sha256_json


ACCOUNT = "paper-safe15"
PROFILE = "paper-profile:test"
CONFIG = "a" * 64
BASE_TIME = datetime(2026, 10, 4, 1, 0, tzinfo=timezone.utc)


def _policy(isolated_profile_lease_factory, db_path):
    store = RiskPolicyStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    saved = store.save(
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
    enabled = store.save(
        ACCOUNT,
        saved["risk_policy_version"],
        {"recovery_contract": {"contract_id": CONTRACT_ID, "enabled": True}},
        confirmation="USER_INTENT",
    )
    return store, enabled["risk_policy_version"], enabled["policy"]


def _contract(policy, version):
    return {
        "contract_id": CONTRACT_ID,
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": CONFIG,
        "risk_policy_version": version,
        "risk_policy_digest": sha256_json(policy),
        "policy_snapshot": policy,
        "trigger_input_digest": "b" * 64,
        "high_water_mark_baseline": "900.00",
    }


def _lock(isolated_profile_lease_factory, path):
    policy_store, version, policy = _policy(isolated_profile_lease_factory, path)
    store = RiskLockStore(path, clock=lambda: BASE_TIME.isoformat(), profile_lease=isolated_profile_lease_factory((path).parent))
    contract = _contract(policy, version)
    result = store.trigger_with_safety_contract(
        safety_contract=contract,
        rule="R1",
        trading_day="2026-10-04",
        risk_policy_version=version,
        metric_value="700.00",
        threshold="800.00",
        snapshot_ref="b" * 64,
        triggered_at=BASE_TIME.isoformat(),
    )
    assert result["created"] is True
    assert result["lock_id"].startswith(SAFE_LOCK_PREFIX)
    assert result["mode"] == MODE_REDUCE_ONLY
    assert result["recovery"] == RECOVERY_EXPLICIT_RELEASE_RECHECK
    return policy_store, store, version, policy, result["lock_id"]


def _rule_rows(policy, original_policy=None):
    rows = []
    for policy_name, snapshot in (
        ("ORIGINAL", original_policy or policy),
        ("CURRENT", policy),
    ):
        rules = snapshot["rules"]
        configured = (
            ("R1", "net_worth_floor", "threshold", "1000.00", "NET_ASSET_VALUE"),
            ("R2", "profit_target", "target", "100.00", rules.get("profit_target", {}).get("basis", "CUMULATIVE_NET")),
            ("R11", "max_daily_loss", "max_daily_loss", "0.00", "DAILY_REALIZED" if rules.get("profit_target", {}).get("basis") == "DAILY_REALIZED" else "DAILY_NET"),
            ("R12", "max_drawdown_pct", "max_drawdown_pct", "0.10", "HIGH_WATER_MARK"),
        )
        for rule_id, key, threshold_key, metric, basis in configured:
            setting = rules.get(key)
            if isinstance(setting, dict) and setting.get("enabled") is True:
                rows.append({
                    "policy": policy_name,
                    "rule_id": rule_id,
                    "rule_key": key,
                    "metric_value": metric,
                    "threshold": setting[threshold_key],
                    "triggered": False,
                    "basis": basis,
                })
    return rows


def _safe(policy, version, second, *, config=CONFIG, ledger_version=4, original_policy=None):
    lower = BASE_TIME + timedelta(seconds=second)
    upper = lower + timedelta(seconds=1)
    as_of = lower - timedelta(seconds=10)
    return {
        "kind": "SAFE_OBSERVATION",
        "clock": {"lower": lower.isoformat(), "upper": upper.isoformat(), "origin": "test-clock"},
        "boot_epoch": "boot-a",
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": config,
        "risk_policy_version": version,
        "risk_policy_digest": sha256_json(policy),
        "policy_snapshot": policy,
        "ledger_version": ledger_version,
        "input_digest": hashlib.sha256(f"input-{second}-{config}-{version}-{ledger_version}".encode()).hexdigest(),
        "high_water_mark": "1000.00",
        "required_valuation_instrument_ids": ["600000.SH"],
        "rule_results": _rule_rows(policy, original_policy),
        "quote_marks": [{"instrument_id": "600000.SH", "as_of": as_of.isoformat(), "max_age_seconds": 30}],
        "scheduler": {
            "plan_state": "ACTIVE",
            "process_state": "RUNNING",
            "new_enabled": True,
            "hard_lock": False,
            "timing_pending": False,
        },
        "guard": {"epoch": "guard-a", "current": True},
    }


def _sqlite_schema_and_rows(path):
    with sqlite3.connect(path) as db:
        schema = tuple(tuple(row) for row in db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master ORDER BY type,name,tbl_name"
        ))
        table_names = [row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"
        )]
        rows = {}
        for name in table_names:
            quoted = '"' + name.replace('"', '""') + '"'
            values = [tuple(row) for row in db.execute(f"SELECT * FROM {quoted}")]
            rows[name] = tuple(sorted(values, key=repr))
    return {"schema": schema, "rows": rows}


def _record(store, lock_id, obs, head):
    result = store.record_safety_observation(lock_id, obs, head)
    return result["head"]


def _release_evidence(obs, head):
    return {
        "kind": "SAFE_RELEASE",
        "proof_head": head,
        "observation": obs,
        "input_digest": obs["input_digest"],
        "risk_policy_version": obs["risk_policy_version"],
        "risk_policy_digest": obs["risk_policy_digest"],
        "configuration_digest": obs["configuration_digest"],
        "ledger_version": obs["ledger_version"],
    }


def _rewrite_valid_hash_chain(path, lock_id, observations):
    """Model a database rewrite that recomputes every public chain digest."""
    previous = None
    with sqlite3.connect(path) as db:
        db.execute("DROP TRIGGER trg_risk_lock_safety_observations_no_update")
        for ordinal, observation in enumerate(observations, start=1):
            payload = json.dumps(
                observation,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            digest = sha256_json(
                {
                    "lock_id": lock_id,
                    "ordinal": ordinal,
                    "previous_digest": previous,
                    "observation": observation,
                }
            )
            if ordinal == 1:
                db.execute(
                    "UPDATE risk_lock_safety_observations "
                    "SET previous_digest=?,payload=?,digest=? WHERE lock_id=? AND ordinal=1",
                    (previous, payload, digest, lock_id),
                )
            else:
                db.execute(
                    "INSERT INTO risk_lock_safety_observations "
                    "(lock_id,ordinal,previous_digest,payload,digest) VALUES(?,?,?,?,?)",
                    (lock_id, ordinal, previous, payload, digest),
                )
            previous = digest
        db.execute(
            "CREATE TRIGGER trg_risk_lock_safety_observations_no_update "
            "BEFORE UPDATE ON risk_lock_safety_observations "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
    return previous


def test_legacy_constructor_and_reads_do_not_create_safe15_tables(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    store = RiskLockStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    store.active()
    with sqlite3.connect(path) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "risk_lock_safety_contracts" not in tables
    assert "risk_lock_safety_observations" not in tables


def test_trigger_is_explicit_prefix_bound_and_legacy_release_cannot_bypass(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    lock = store.get(lock_id)
    assert lock["status"] == "ACTIVE"
    assert lock["mode"] == "REDUCE_ONLY"
    assert lock["recovery"] == "EXPLICIT_RELEASE_RECHECK"
    with pytest.raises(RiskLockStoreError) as exc:
        store.release(lock_id=lock_id, released_by="USER_SESSION")
    assert exc.value.code == "SAFETY_PROOF_REQUIRED"
    replay = store.trigger_with_safety_contract(
        safety_contract=_contract(policy, version),
        rule="R1",
        trading_day="2026-10-04",
        risk_policy_version=version,
        metric_value="700.00",
        threshold="800.00",
        snapshot_ref="b" * 64,
        triggered_at=BASE_TIME.isoformat(),
    )
    assert replay["created"] is False
    assert replay["lock_id"] == lock_id
    conflicting = _contract(policy, version)
    conflicting["configuration_digest"] = "c" * 64
    with pytest.raises(RiskLockStoreError) as exc:
        store.trigger_with_safety_contract(
            safety_contract=conflicting,
            rule="R1",
            trading_day="2026-10-04",
            risk_policy_version=version,
            metric_value="700.00",
            threshold="800.00",
            snapshot_ref="b" * 64,
            triggered_at=BASE_TIME.isoformat(),
        )
    assert exc.value.code == "SAFETY_TRIGGER_CONFLICT"


def test_new_trigger_preserves_an_existing_legacy_active_lock_without_tagging_it(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, version, policy = _policy(isolated_profile_lease_factory, path)
    store = RiskLockStore(path, clock=lambda: BASE_TIME.isoformat(), profile_lease=isolated_profile_lease_factory((path).parent))
    legacy = store.trigger(
        rule="R1",
        trading_day="2026-10-04",
        mode="RESEARCH_ONLY",
        risk_policy_version=version,
        metric_value="700.00",
        threshold="800.00",
        snapshot_ref="b" * 64,
        triggered_at=BASE_TIME.isoformat(),
    )
    result = store.trigger_with_safety_contract(
        safety_contract=_contract(policy, version),
        rule="R1",
        trading_day="2026-10-04",
        risk_policy_version=version,
        metric_value="700.00",
        threshold="800.00",
        snapshot_ref="b" * 64,
        triggered_at=BASE_TIME.isoformat(),
    )
    assert result["created"] is False
    assert result["lock_id"] == legacy["lock_id"]
    assert result["mode"] == "RESEARCH_ONLY"
    assert not result["lock_id"].startswith(SAFE_LOCK_PREFIX)
    with sqlite3.connect(path) as db:
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    assert "risk_lock_safety_contracts" not in tables


@pytest.mark.parametrize("initial_state", ["lazy", "existing-lock"])
def test_invalid_contract_rolls_back_lock_and_does_not_create_side_tables(
    isolated_profile_lease_factory, tmp_path, initial_state,
):
    path = tmp_path / "paper-risk.sqlite3"
    if initial_state == "lazy":
        _policy(isolated_profile_lease_factory, path)
        store = RiskLockStore(
            path, profile_lease=isolated_profile_lease_factory(path.parent),
        )
    else:
        _, store, _, _, lock_id = _lock(isolated_profile_lease_factory, path)
    before = _sqlite_schema_and_rows(path)
    bad = _contract({"mode": "NORMAL", "rules": {}, "recovery_contract": {"contract_id": CONTRACT_ID, "enabled": True}}, 2)
    bad["risk_policy_digest"] = sha256_json(bad["policy_snapshot"])
    with pytest.raises(RiskLockStoreError) as exc:
        store.trigger_with_safety_contract(
            safety_contract=bad,
            rule="R1",
            trading_day="2026-10-04",
            risk_policy_version=2,
            metric_value="700",
            threshold="800",
            snapshot_ref="b" * 64,
        )
    assert exc.value.code == "SAFETY_CONTRACT_INVALID"
    after = _sqlite_schema_and_rows(path)
    assert after == before

    schema_names = {name for _kind, name, _table, _sql in before["schema"]}
    side_tables = {
        name for name in schema_names
        if name in {"risk_lock_safety_contracts", "risk_lock_safety_observations"}
    }
    safety_triggers = {
        name for kind, name, _table, _sql in before["schema"]
        if kind == "trigger" and name.startswith("trg_risk_lock_safety_")
    }
    if initial_state == "lazy":
        assert "risk_lock" not in before["rows"]
        assert side_tables == set()
        assert safety_triggers == set()
    else:
        assert "risk_lock" in before["rows"]
        assert any(row[0] == lock_id for row in before["rows"]["risk_lock"])
        assert before["rows"]["risk_lock_events"]
        assert before["rows"]["risk_lock_safety_contracts"]
        assert side_tables == {
            "risk_lock_safety_contracts", "risk_lock_safety_observations",
        }
        assert safety_triggers == {
            "trg_risk_lock_safety_contracts_no_update",
            "trg_risk_lock_safety_contracts_no_delete",
            "trg_risk_lock_safety_observations_no_update",
            "trg_risk_lock_safety_observations_no_delete",
        }


def test_side_schema_failure_rolls_back_all_new_ddl_and_trigger_rows(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, version, policy = _policy(isolated_profile_lease_factory, path)
    store = RiskLockStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE risk_lock_safety_contracts (unexpected TEXT)")
    with pytest.raises(RiskLockStoreError) as exc:
        store.trigger_with_safety_contract(
            safety_contract=_contract(policy, version),
            rule="R1",
            trading_day="2026-10-04",
            risk_policy_version=version,
            metric_value="700.00",
            threshold="800.00",
            snapshot_ref="b" * 64,
        )
    assert exc.value.code == "SAFETY_SCHEMA_INVALID"
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM risk_lock").fetchone()[0] == 0
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        triggers = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='trigger'")}
    assert "risk_lock_safety_observations" not in tables
    assert not any(name.startswith("trg_risk_lock_safety_") for name in triggers)


def test_window_uses_conservative_lower_minus_first_upper_and_atomic_release(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    head = None
    for second in list(range(0, 841, 60)) + [900.999]:
        head = _record(store, lock_id, _safe(policy, version, second), head)
    status = store.safety_recovery_status(lock_id)
    assert status["sample_count"] == 16
    assert status["elapsed_seconds"] == pytest.approx(899.999)
    assert status["qualified"] is False
    with pytest.raises(RiskLockStoreError) as exc:
        store.release_after_safety_window(lock_id, head, _release_evidence(_safe(policy, version, 900.999), head))
    assert exc.value.code == "SAFETY_WINDOW_NOT_QUALIFIED"

    final_safe = _safe(policy, version, 901)
    head = _record(store, lock_id, final_safe, head)
    assert store.safety_recovery_status(lock_id)["qualified"] is True
    commit_safe = _safe(policy, version, 903)
    evidence = _release_evidence(commit_safe, head)
    first = store.release_after_safety_window(lock_id, head, evidence)
    assert first["released"] is True
    assert first["safety_release"]["released_by"] == "SYSTEM_RECOVERY"
    assert json.loads(first["release_evidence"])["released_by"] == "SYSTEM_RECOVERY"
    assert json.loads(first["release_evidence"])["sample_count"] == 17
    replay = store.release_after_safety_window(lock_id, head, evidence)
    assert replay["released"] is False
    assert replay["release_evidence"] == first["release_evidence"]
    reopened = RiskLockStore(path, profile_lease=isolated_profile_lease_factory((path).parent))
    assert reopened.safety_recovery_status(lock_id)["qualified"] is True
    replay_after_restart = reopened.release_after_safety_window(lock_id, head, evidence)
    assert replay_after_restart["released"] is False
    assert replay_after_restart["release_evidence"] == first["release_evidence"]
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM risk_lock_events WHERE lock_id=? AND phase='RELEASE'", (lock_id,)).fetchone()[0] == 1


def test_safe_observation_is_strict_about_rule_coverage_quotes_and_clocks(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    bad_cases = []
    missing_rule = _safe(policy, version, 0)
    missing_rule["rule_results"].pop()
    bad_cases.append((missing_rule, "SAFETY_RULE_COVERAGE_INVALID"))
    duplicate_quote = _safe(policy, version, 0)
    duplicate_quote["quote_marks"].append(dict(duplicate_quote["quote_marks"][0]))
    bad_cases.append((duplicate_quote, "SAFETY_QUOTE_INVALID"))
    no_quote = _safe(policy, version, 0)
    no_quote["quote_marks"] = []
    bad_cases.append((no_quote, "SAFETY_QUOTE_COVERAGE_INVALID"))
    stale_quote = _safe(policy, version, 0)
    stale_quote["quote_marks"][0]["max_age_seconds"] = 61
    bad_cases.append((stale_quote, "SAFETY_QUOTE_STALE"))
    asof_after_lower = _safe(policy, version, 0)
    asof_after_lower["quote_marks"][0]["as_of"] = (
        datetime.fromisoformat(asof_after_lower["clock"]["lower"]) + timedelta(seconds=1)
    ).isoformat()
    bad_cases.append((asof_after_lower, "SAFETY_QUOTE_STALE"))
    triggered = _safe(policy, version, 0)
    triggered["rule_results"][0]["metric_value"] = "700.00"
    bad_cases.append((triggered, "SAFETY_RULE_RESULT_INVALID"))
    for obs, code in bad_cases:
        with pytest.raises(RiskLockStoreError) as exc:
            store.record_safety_observation(lock_id, obs, None)
        assert exc.value.code == code
    good = _safe(policy, version, 0)
    head = _record(store, lock_id, good, None)
    regressed = _safe(policy, version, -1)
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, regressed, head)
    assert exc.value.code == "SAFETY_CLOCK_REGRESSION"


def test_safe_observation_before_trigger_is_rejected_but_equal_trigger_is_allowed(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    before = _safe(policy, version, -1)
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, before, None)
    assert exc.value.code == "SAFETY_OBSERVATION_PRE_TRIGGER"
    with sqlite3.connect(store.path) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM risk_lock_safety_observations WHERE lock_id=?",
            (lock_id,),
        ).fetchone()[0] == 0

    equal = _safe(policy, version, 0)
    _record(store, lock_id, equal, None)
    status = store.safety_recovery_status(lock_id)
    assert status["sample_count"] == 1
    assert status["qualified"] is False


def test_rehashed_pretrigger_history_is_rejected_by_status_and_release(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    _record(store, lock_id, _safe(policy, version, 0), None)
    rewritten = [_safe(policy, version, second) for second in range(-1020, -59, 60)]
    head = _rewrite_valid_hash_chain(path, lock_id, rewritten)

    with pytest.raises(RiskLockStoreError) as exc:
        store.safety_recovery_status(lock_id)
    assert exc.value.code == "SAFETY_CHAIN_INVALID"
    with pytest.raises(RiskLockStoreError) as exc:
        store.release_after_safety_window(
            lock_id, head, _release_evidence(_safe(policy, version, -29), head)
        )
    assert exc.value.code == "SAFETY_CHAIN_INVALID"
    assert store.get(lock_id)["status"] == "ACTIVE"
    with sqlite3.connect(path) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM risk_lock_events WHERE lock_id=? AND phase='RELEASE'",
            (lock_id,),
        ).fetchone()[0] == 0


def test_commit_observation_before_trigger_cannot_release_qualified_later_history(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    head = None
    for second in list(range(0, 841, 60)) + [901]:
        head = _record(store, lock_id, _safe(policy, version, second), head)
    assert store.safety_recovery_status(lock_id)["qualified"] is True

    before = _safe(policy, version, -2)
    assert datetime.fromisoformat(before["clock"]["upper"]) < BASE_TIME
    with pytest.raises(RiskLockStoreError) as exc:
        store.release_after_safety_window(lock_id, head, _release_evidence(before, head))
    assert exc.value.code == "SAFETY_COMMIT_OBSERVATION_PRE_TRIGGER"
    assert store.get(lock_id)["status"] == "ACTIVE"
    with sqlite3.connect(path) as db:
        assert db.execute(
            "SELECT COUNT(*) FROM risk_lock_events WHERE lock_id=? AND phase='RELEASE'",
            (lock_id,),
        ).fetchone()[0] == 0


def test_recovered_release_receipt_with_commit_and_release_before_trigger_is_rejected(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    head = None
    for second in list(range(0, 841, 60)) + [901]:
        head = _record(store, lock_id, _safe(policy, version, second), head)
    released = store.release_after_safety_window(
        lock_id, head, _release_evidence(_safe(policy, version, 903), head)
    )
    receipt = dict(released["safety_release"])
    before = _safe(policy, version, -2)
    receipt.update(
        released_at=before["clock"]["upper"],
        commit_observation=before,
        commit_observation_digest=sha256_json(before),
        input_digest=before["input_digest"],
        risk_policy_version=before["risk_policy_version"],
        risk_policy_digest=before["risk_policy_digest"],
        configuration_digest=before["configuration_digest"],
        ledger_version=before["ledger_version"],
    )
    with sqlite3.connect(path) as db:
        db.execute(
            "UPDATE risk_lock SET release_evidence=? WHERE lock_id=?",
            (json.dumps(receipt, sort_keys=True, separators=(",", ":")), lock_id),
        )

    with pytest.raises(RiskLockStoreError) as exc:
        store.safety_recovery_status(lock_id)
    assert exc.value.code == "SAFETY_RELEASE_RECEIPT_INVALID"


def test_reset_breaks_streak_and_requires_current_head_cas(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    head = _record(store, lock_id, _safe(policy, version, 0), None)
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, _safe(policy, version, 60), None)
    assert exc.value.code == "SAFETY_HEAD_CONFLICT"
    reset = {
        "kind": "RESET",
        "contract_id": CONTRACT_ID,
        "lock_id": lock_id,
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": CONFIG,
        "reason_code": "OBSERVATION_GAP",
    }
    head = _record(store, lock_id, reset, head)
    head = _record(store, lock_id, _safe(policy, version, 600), head)
    status = store.safety_recovery_status(lock_id)
    assert status["sample_count"] == 1
    assert status["qualified"] is False


def test_gap_and_context_changes_restart_from_the_new_safe_sample(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    head = _record(store, lock_id, _safe(policy, version, 0), None)
    head = _record(store, lock_id, _safe(policy, version, 120), head)
    assert store.safety_recovery_status(lock_id)["sample_count"] == 1
    changed = _safe(policy, version, 180, config="c" * 64)
    head = _record(store, lock_id, changed, head)
    assert store.safety_recovery_status(lock_id)["sample_count"] == 1
    changed_boot = _safe(policy, version, 240, config="c" * 64)
    changed_boot["boot_epoch"] = "boot-b"
    head = _record(store, lock_id, changed_boot, head)
    assert store.safety_recovery_status(lock_id)["sample_count"] == 1


def test_policy_version_change_starts_a_new_streak_without_rewriting_original_rules(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    policy_store, store, version, original, lock_id = _lock(isolated_profile_lease_factory, path)
    head = _record(store, lock_id, _safe(original, version, 0), None)
    current = policy_store.save(
        ACCOUNT,
        version,
        {"rules": {"net_worth_floor": {"threshold": "900.00"}}},
        confirmation="USER_INTENT",
    )
    current_policy = current["policy"]
    head = _record(
        store,
        lock_id,
        _safe(current_policy, current["risk_policy_version"], 60, original_policy=original),
        head,
    )
    status = store.safety_recovery_status(lock_id)
    assert status["sample_count"] == 1
    assert status["qualified"] is False


def test_exact_90_second_conservative_gap_is_allowed_and_90_001_resets(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    head = _record(store, lock_id, _safe(policy, version, 0), None)
    head = _record(store, lock_id, _safe(policy, version, 89), head)
    assert store.safety_recovery_status(lock_id)["sample_count"] == 2
    head = _record(store, lock_id, _safe(policy, version, 179.001), head)
    assert store.safety_recovery_status(lock_id)["sample_count"] == 1


def test_high_water_mark_cannot_decrease_even_across_explicit_reset(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    head = _record(store, lock_id, _safe(policy, version, 0), None)
    reset = {
        "kind": "RESET",
        "contract_id": CONTRACT_ID,
        "lock_id": lock_id,
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": CONFIG,
        "reason_code": "OBSERVATION_GAP",
    }
    head = _record(store, lock_id, reset, head)
    lower_hwm = _safe(policy, version, 60)
    lower_hwm["high_water_mark"] = "999.99"
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, lower_hwm, head)
    assert exc.value.code == "SAFETY_HIGH_WATER_MARK_REGRESSION"


def test_same_boot_clock_rollback_after_reset_is_still_rejected(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    head = _record(store, lock_id, _safe(policy, version, 0), None)
    reset = {
        "kind": "RESET",
        "contract_id": CONTRACT_ID,
        "lock_id": lock_id,
        "account_id": ACCOUNT,
        "profile_id": PROFILE,
        "configuration_digest": CONFIG,
        "reason_code": "CLOCK_REGRESSION",
    }
    head = _record(store, lock_id, reset, head)
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, _safe(policy, version, -1), head)
    assert exc.value.code == "SAFETY_CLOCK_REGRESSION"


@pytest.mark.parametrize(
    ("mutate", "code"),
    [
        (lambda o: o["scheduler"].update(plan_state="PAUSED"), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o["scheduler"].update(process_state="STOPPED"), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o["scheduler"].update(new_enabled=False), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o["scheduler"].update(hard_lock=True), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o["scheduler"].update(timing_pending=True), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o["guard"].update(current=False), "SAFETY_GUARD_BLOCKED"),
        (lambda o: o.update(high_water_mark="899.99"), "SAFETY_HIGH_WATER_MARK_INVALID"),
    ],
)
def test_non_safe_application_state_and_hwm_fail_closed(isolated_profile_lease_factory, tmp_path, mutate, code):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    observation = _safe(policy, version, 0)
    mutate(observation)
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, observation, None)
    assert exc.value.code == code


def test_zero_positions_may_use_an_exactly_empty_quote_set(isolated_profile_lease_factory, tmp_path):
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, tmp_path / "paper-risk.sqlite3")
    observation = _safe(policy, version, 0)
    observation["required_valuation_instrument_ids"] = []
    observation["quote_marks"] = []
    recorded = store.record_safety_observation(lock_id, observation, None)
    assert recorded["ordinal"] == 1


def test_observation_hash_chain_tampering_is_detected_on_read(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    _record(store, lock_id, _safe(policy, version, 0), None)
    with sqlite3.connect(path) as db:
        db.execute("DROP TRIGGER trg_risk_lock_safety_observations_no_update")
        db.execute("UPDATE risk_lock_safety_observations SET payload='{}' WHERE lock_id=?", (lock_id,))
        db.execute(
            "CREATE TRIGGER trg_risk_lock_safety_observations_no_update "
            "BEFORE UPDATE ON risk_lock_safety_observations "
            "BEGIN SELECT RAISE(ABORT,'SOURCE_FACTS_APPEND_ONLY'); END"
        )
    with pytest.raises(RiskLockStoreError) as exc:
        store.safety_recovery_status(lock_id)
    assert exc.value.code == "SAFETY_CHAIN_INVALID"


def test_missing_append_only_trigger_fails_closed_without_recreating_schema(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, version, policy, lock_id = _lock(isolated_profile_lease_factory, path)
    with sqlite3.connect(path) as db:
        db.execute("DROP TRIGGER trg_risk_lock_safety_observations_no_delete")
    with pytest.raises(RiskLockStoreError) as exc:
        store.record_safety_observation(lock_id, _safe(policy, version, 0), None)
    assert exc.value.code == "SAFETY_CONTRACT_MISSING"
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT COUNT(*) FROM risk_lock_safety_observations WHERE lock_id=?", (lock_id,)).fetchone()[0] == 0
        triggers = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='trigger'")}
    assert "trg_risk_lock_safety_observations_no_delete" not in triggers


def test_missing_sidecar_never_falls_back_to_legacy_release(isolated_profile_lease_factory, tmp_path):
    path = tmp_path / "paper-risk.sqlite3"
    _, store, _, _, lock_id = _lock(isolated_profile_lease_factory, path)
    with sqlite3.connect(path) as db:
        db.execute("DROP TABLE risk_lock_safety_contracts")
    with pytest.raises(RiskLockStoreError) as exc:
        store.release(lock_id=lock_id, released_by="USER_SESSION")
    assert exc.value.code == "SAFETY_PROOF_REQUIRED"
    with pytest.raises(RiskLockStoreError) as exc:
        store.safety_recovery_status(lock_id)
    assert exc.value.code == "SAFETY_CONTRACT_MISSING"

