"""RiskLockStore（T03）验收测试。

覆盖任务要点：DDL/lock_id 形状、trigger 幂等（ACTIVE 唯一 + 触发序号
防主键碰撞）、acknowledge/release 幂等、重启后 ACTIVE 原样生效（A2）、
recovery 缺省 NEXT_TRADING_DAY_RECHECK（沉默裁定 8）、
effective_restriction 纯函数取最严格（沉默裁定 9）、并发触发单行、
字段校验 fail-closed。
"""

from __future__ import annotations

import json
from pathlib import Path
import sqlite3
import threading

import pytest

from aq_next.execution.risk_lock_store import (
    LOCK_VIEW_FIELDS,
    MODE_REDUCE_ONLY,
    MODE_RESEARCH_ONLY,
    RECOVERY_EXPLICIT_RELEASE_RECHECK,
    RECOVERY_NEXT_TRADING_DAY_RECHECK,
    RECOVERY_USER_ACKNOWLEDGE,
    RiskLockStore,
    RiskLockStoreError,
    effective_restriction,
)

DAY1 = "2026-09-29"
DAY2 = "2026-09-30"
FIXED_CLOCK = "2026-09-29T07:00:00+00:00"


def _store(isolated_profile_lease_factory, tmp_path: Path, clock=...) -> RiskLockStore:
    # 缺省注入固定可信时钟，便于对 triggered_at / released_at 做精确断言。
    if clock is ...:
        clock = lambda: FIXED_CLOCK  # noqa: E731
    return RiskLockStore(Path(tmp_path) / "paper-risk.sqlite3", clock=clock, profile_lease=isolated_profile_lease_factory((Path(tmp_path) / "paper-risk.sqlite3").parent))


def _trigger(store: RiskLockStore, **overrides):
    kwargs = dict(
        rule="R1",
        trading_day=DAY1,
        mode=MODE_RESEARCH_ONLY,
        risk_policy_version=3,
        metric_value="980000.00",
        threshold="1000000.00",
        snapshot_ref="snapshot:" + DAY1,
    )
    kwargs.update(overrides)
    return store.trigger(**kwargs)


def _seq_row(db_path: Path, rule: str, day: str):
    with sqlite3.connect(db_path) as db:
        row = db.execute(
            "SELECT last_seq FROM risk_lock_trigger_seq WHERE rule=? AND trading_day=?",
            (rule, day),
        ).fetchone()
    return None if row is None else row[0]


# ---------------------------------------------------------------------------
# DDL 与 lock_id 形状
# ---------------------------------------------------------------------------


def test_schema_matches_plan_ddl(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _trigger(store)  # schema is created only by the first authorized mutation
    db_path = store.path
    with sqlite3.connect(db_path) as db:
        columns = db.execute("PRAGMA table_info(risk_lock)").fetchall()
        names = [c[1] for c in columns]
        assert names == [
            "lock_id", "rule", "mode", "metric_value", "threshold",
            "snapshot_ref", "risk_policy_version", "trading_day",
            "triggered_at", "recovery", "status", "released_at",
            "release_evidence",
        ]
        ddl = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='risk_lock'"
        ).fetchone()[0]
        # CHECK 约束逐字：mode / recovery / status 枚举
        assert "'RESEARCH_ONLY','REDUCE_ONLY'" in ddl.replace(" ", "")
        assert "'USER_ACKNOWLEDGE','NEXT_TRADING_DAY_RECHECK','EXPLICIT_RELEASE_RECHECK'" in ddl.replace(" ", "")
        assert "'ACTIVE','RELEASED'" in ddl.replace(" ", "")
        indexes = {
            row[0]
            for row in db.execute("SELECT name FROM sqlite_master WHERE type='index'")
        }
        assert "ix_risk_lock_status" in indexes
    assert set(LOCK_VIEW_FIELDS) == set(store.active()[0]) if store.active() else True


def test_view_fields_cover_row_dict(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    assert set(LOCK_VIEW_FIELDS) <= set(record)
    assert set(LOCK_VIEW_FIELDS) == {
        "lock_id", "rule", "mode", "metric_value", "threshold",
        "snapshot_ref", "risk_policy_version", "trading_day",
        "triggered_at", "recovery", "status", "released_at",
        "release_evidence",
    }


def test_lock_id_is_deterministic_sha256_prefix(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    assert record["created"] is True
    assert record["lock_id"].startswith("risk-lock-")
    # 首次触发无碰撞：lock_id = risk-lock- + 32 位十六进制摘要
    digest_part = record["lock_id"][len("risk-lock-"):]
    assert len(digest_part) == 32
    int(digest_part, 16)


def test_lock_id_same_inputs_same_id_across_stores(isolated_profile_lease_factory, tmp_path):
    # 确定性：同输入跨库（重启/重建实例）得到同一 lock_id。
    kwargs = dict(
        rule="R12",
        trading_day=DAY1,
        mode=MODE_REDUCE_ONLY,
        risk_policy_version=1,
        metric_value="0.31",
        threshold="0.30",
        snapshot_ref="snap-1",
        metric_digest_material="{\"net_worth\": \"980000\"}",
    )
    a = _store(isolated_profile_lease_factory, tmp_path / "a").trigger(**kwargs)
    b = _store(isolated_profile_lease_factory, tmp_path / "b").trigger(**kwargs)
    assert a["lock_id"] == b["lock_id"]
    # 摘要材料不同 → lock_id 不同（用独立库，避免命中同库 ACTIVE 幂等）。
    different = _store(isolated_profile_lease_factory, tmp_path / "c").trigger(
        **{**kwargs, "metric_digest_material": "x"}
    )
    assert different["lock_id"] != a["lock_id"]


# ---------------------------------------------------------------------------
# trigger 幂等（ACTIVE 唯一 + 触发序号）
# ---------------------------------------------------------------------------


def test_trigger_is_idempotent_while_active(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    first = _trigger(store)
    second = _trigger(store)
    assert first["created"] is True
    assert second["created"] is False
    assert second["lock_id"] == first["lock_id"]
    assert second["triggered_at"] == first["triggered_at"]
    assert len(store.active()) == 1
    assert len(store.history()) == 1
    # 幂等命中不推进触发序号
    assert _seq_row(store.path, "R1", DAY1) == 1


def test_retrigger_same_day_after_release_gets_sequence_suffix(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    first = _trigger(store)["lock_id"]
    store.release(lock_id=first, released_by="USER_SESSION")
    again = _trigger(store)
    assert again["created"] is True
    assert again["lock_id"] == first + "-2"
    # 再来一次：序号单调递增
    store.release(lock_id=again["lock_id"], released_by="USER_SESSION")
    third = _trigger(store)
    assert third["lock_id"] == first + "-3"
    assert len(store.history()) == 3
    assert len(store.active()) == 1


def test_same_day_different_rules_are_independent_locks(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    a = _trigger(store, rule="R1")
    b = _trigger(store, rule="R12", mode=MODE_REDUCE_ONLY,
                 metric_value="0.28", threshold="0.25")
    assert a["created"] and b["created"]
    assert a["lock_id"] != b["lock_id"]
    assert len(store.active()) == 2


# ---------------------------------------------------------------------------
# acknowledge / release 幂等
# ---------------------------------------------------------------------------


def test_acknowledge_is_informative_only_and_idempotent(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    first = store.acknowledge(lock_id=record["lock_id"], note="已知悉")
    second = store.acknowledge(lock_id=record["lock_id"])
    # 幂等：两次返回一致，不解除任何限制
    assert first == second
    assert first["status"] == "ACTIVE"
    assert len(store.active()) == 1
    assert len(store.history()) == 1
    # 未知名 → LOCK_NOT_FOUND
    with pytest.raises(RiskLockStoreError) as err:
        store.acknowledge(lock_id="risk-lock-missing")
    assert err.value.code == "LOCK_NOT_FOUND"


def test_release_transitions_once_and_is_idempotent(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    first = store.release(lock_id=record["lock_id"], released_by="USER_SESSION")
    assert first["released"] is True
    assert first["status"] == "RELEASED"
    assert first["released_at"] == FIXED_CLOCK
    second = store.release(lock_id=record["lock_id"], released_by="USER_SESSION")
    assert second["released"] is False
    assert second["released_at"] == first["released_at"]
    assert second["release_evidence"] == first["release_evidence"]
    evidence = json.loads(first["release_evidence"])
    assert evidence["released_by"] == "USER_SESSION"
    assert len(store.active()) == 0
    assert len(store.history()) == 1


def test_release_unknown_lock_raises_not_found(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        store.release(lock_id="risk-lock-none", released_by="USER_SESSION")
    assert err.value.code == "LOCK_NOT_FOUND"


# ---------------------------------------------------------------------------
# 重启恢复（A2：刷新/重启不解锁）
# ---------------------------------------------------------------------------


def test_reopen_keeps_active_locks_effective(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    reopened = RiskLockStore(store.path, profile_lease=isolated_profile_lease_factory((store.path).parent))
    rows = reopened.active()
    assert len(rows) == 1
    assert rows[0]["lock_id"] == record["lock_id"]
    assert rows[0]["status"] == "ACTIVE"
    # 重开实例（模拟重启）不自动解锁；显式释放才迁移
    later = reopened.release(lock_id=record["lock_id"], released_by="USER_SESSION")
    assert later["released"] is True
    assert RiskLockStore(store.path, profile_lease=isolated_profile_lease_factory((store.path).parent)).active() == []


def test_reopen_preserves_released_history(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    store.release(lock_id=record["lock_id"], released_by="USER_SESSION",
                  evidence="recheck:R1=PASS")
    reopened = RiskLockStore(store.path, profile_lease=isolated_profile_lease_factory((store.path).parent))
    assert reopened.active() == []
    rows = reopened.history()
    assert len(rows) == 1
    assert rows[0]["status"] == "RELEASED"
    assert json.loads(rows[0]["release_evidence"])["evidence"] == "recheck:R1=PASS"


# ---------------------------------------------------------------------------
# recovery 语义（沉默裁定 8）与解锁前置判定
# ---------------------------------------------------------------------------


def test_recovery_defaults_to_next_trading_day_recheck(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    record = _trigger(store)
    assert record["recovery"] == RECOVERY_NEXT_TRADING_DAY_RECHECK


def test_recovery_explicit_values_and_rejections(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    a = _trigger(store, rule="R1", recovery=RECOVERY_USER_ACKNOWLEDGE)
    b = _trigger(store, rule="R12", recovery=RECOVERY_EXPLICIT_RELEASE_RECHECK)
    assert a["recovery"] == RECOVERY_USER_ACKNOWLEDGE
    assert b["recovery"] == RECOVERY_EXPLICIT_RELEASE_RECHECK
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, rule="R2", recovery="AUTO")
    assert err.value.code == "LOCK_FIELD_INVALID"


def test_unlock_conditions_require_later_trading_day(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    daily = _trigger(store, rule="R2")  # NEXT_TRADING_DAY_RECHECK
    ack = _trigger(store, rule="R1", recovery=RECOVERY_USER_ACKNOWLEDGE)
    assert store.unlock_conditions_met(daily["lock_id"], trading_day=DAY1) is False
    assert store.unlock_conditions_met(daily["lock_id"], trading_day=DAY2) is True
    # 非 NEXT_TRADING_DAY_RECHECK 不因日序自动满足
    assert store.unlock_conditions_met(ack["lock_id"], trading_day=DAY2) is False
    # 已释放锁无可满足条件
    store.release(lock_id=daily["lock_id"], released_by="USER_SESSION")
    assert store.unlock_conditions_met(daily["lock_id"], trading_day=DAY2) is False
    with pytest.raises(RiskLockStoreError) as err:
        store.unlock_conditions_met("risk-lock-x", trading_day=DAY2)
    assert err.value.code == "LOCK_NOT_FOUND"


# ---------------------------------------------------------------------------
# effective_restriction 纯函数（沉默裁定 9）
# ---------------------------------------------------------------------------


def test_effective_restriction_takes_strictest():
    assert effective_restriction("NORMAL", []) == "NORMAL"
    assert effective_restriction("NORMAL", [{"status": "ACTIVE", "mode": MODE_REDUCE_ONLY}]) == "REDUCE_ONLY"
    assert effective_restriction("NORMAL", [{"status": "ACTIVE", "mode": MODE_RESEARCH_ONLY}]) == "RESEARCH_ONLY"
    # mode 与锁并存取最严格
    assert effective_restriction(MODE_REDUCE_ONLY, []) == "REDUCE_ONLY"
    assert effective_restriction(MODE_REDUCE_ONLY, [{"status": "ACTIVE", "mode": MODE_REDUCE_ONLY}]) == "REDUCE_ONLY"
    assert effective_restriction(MODE_RESEARCH_ONLY, [{"status": "ACTIVE", "mode": MODE_REDUCE_ONLY}]) == "RESEARCH_ONLY"
    assert effective_restriction(MODE_REDUCE_ONLY, [{"status": "ACTIVE", "mode": MODE_RESEARCH_ONLY}]) == "RESEARCH_ONLY"
    # 非 ACTIVE 锁不参与判定
    assert effective_restriction("NORMAL", [{"status": "RELEASED", "mode": MODE_RESEARCH_ONLY}]) == "NORMAL"


def test_effective_restriction_rejects_unknown_mode():
    with pytest.raises(RiskLockStoreError) as err:
        effective_restriction("NORMAL_WITH_EXCEPTIONS", [])
    assert err.value.code == "LOCK_FIELD_INVALID"


# ---------------------------------------------------------------------------
# 字段校验 fail-closed
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("rule", ["R0", "R15", "r1", "X1", "R1x"])
def test_trigger_rejects_unknown_rule(isolated_profile_lease_factory, tmp_path, rule):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, rule=rule)
    assert err.value.code == "LOCK_FIELD_INVALID"


@pytest.mark.parametrize("day", ["2026/09/29", "2026-9-1", "20260929", "", 20260929])
def test_trigger_rejects_malformed_trading_day(isolated_profile_lease_factory, tmp_path, day):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, trading_day=day)
    assert err.value.code == "LOCK_FIELD_INVALID"


@pytest.mark.parametrize("version", [0, -1, True, "3", None, 1.0])
def test_trigger_rejects_bad_risk_policy_version(isolated_profile_lease_factory, tmp_path, version):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, risk_policy_version=version)
    assert err.value.code == "LOCK_FIELD_INVALID"


@pytest.mark.parametrize("mode", ["NORMAL", "ACTIVE", "", None, 1])
def test_trigger_rejects_unknown_mode(isolated_profile_lease_factory, tmp_path, mode):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, mode=mode)
    assert err.value.code == "LOCK_FIELD_INVALID"


def test_trigger_rejects_non_string_optional_fields(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskLockStoreError) as err:
        _trigger(store, metric_value=980000.0)
    assert err.value.code == "LOCK_FIELD_INVALID"


# ---------------------------------------------------------------------------
# 并发：同实例多线程触发（gate 无状态重入、store 自身保证线程安全）
# ---------------------------------------------------------------------------


def test_concurrent_trigger_same_rule_writes_single_row(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    barrier = threading.Barrier(4)
    results: list = []
    errors: list = []

    def worker() -> None:
        try:
            barrier.wait(timeout=10)
            results.append(_trigger(store))
        except BaseException as exc:  # pragma: no cover - 仅失败诊断
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert errors == []
    assert len(results) == 4
    created = [row for row in results if row["created"]]
    assert len(created) == 1
    assert len({row["lock_id"] for row in results}) == 1
    assert len(store.active()) == 1
    assert len(store.history()) == 1
    assert _seq_row(store.path, "R1", DAY1) == 1


def test_concurrent_distinct_rules_write_both_rows(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    barrier = threading.Barrier(2)

    def worker(rule: str):
        barrier.wait(timeout=10)
        return _trigger(store, rule=rule, mode=MODE_REDUCE_ONLY)

    outcomes: list = []
    threads = [
        threading.Thread(target=lambda r=rule: outcomes.append(worker(r)))
        for rule in ("R1", "R12")
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert len(outcomes) == 2
    assert all(row["created"] for row in outcomes)
    assert len(store.active()) == 2
