"""RiskPolicyStore（T01）验收测试。

覆盖任务 verify 清单：读初值 / 保存自增 / 乐观锁冲突 / 0 拒绝 / 未知键拒绝 /
append-only 审计 / 重启可读；另补：null 拒绝、类型/枚举/格式 FIELD_INVALID、
两码分工（SPEC-R2）、FORBIDDEN_RISK_WRITE（fix SEC-3/C6）、SYSTEM_RECOVERY
通道、幂等重放（fix SEC-8）、子字段合并与 trading_window 原子替换、
并发保存由乐观锁裁决（实例级 RLock + base_version）。
"""

from __future__ import annotations

import json
import hashlib
from pathlib import Path
import shutil
import sqlite3
import threading
from types import MappingProxyType
from contextlib import closing

import pytest

from aq_next.execution.risk_policy_store import RiskPolicyStore, RiskPolicyStoreError
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_safety_runtime import activate_confirmed_policy_for_round


# ---------------------------------------------------------------------------
# 夹具与辅助
# ---------------------------------------------------------------------------
def _store(isolated_profile_lease_factory, tmp_path) -> RiskPolicyStore:
    return RiskPolicyStore(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))


def _save(store, account_id, base_version, patch, **kwargs):
    # 用户链固定携带人工操作证明（fix SEC-3/C6 (b) 项）。
    return store.save(
        account_id, base_version, patch, confirmation="USER_INTENT", **kwargs
    )


def _confirm_approved(store, account_id, base_version, patch, approval_id):
    preview = store.preview_next_round(account_id, base_version, patch)
    return store.confirm_next_round(
        account_id, base_version, patch, approval_id=approval_id,
        candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
    )


def _apply_round(store, account_id, round_key):
    return store.apply_pending_for_round(
        account_id, round_key,
        confirmation_cutoff_at="2030-01-01T00:00:00+00:00",
    )


def _raw_policy_json(db_path, account_id):
    """直接查库取存储体（验证「不把默认值写进存储」用）。"""
    with closing(sqlite3.connect(db_path)) as db:
        row = db.execute(
            "SELECT policy_json FROM risk_policy_store WHERE account_id = ?",
            (account_id,),
        ).fetchone()
    return None if row is None else json.loads(row[0])


def _audit_count(db_path) -> int:
    with closing(sqlite3.connect(db_path)) as db:
        return db.execute("SELECT COUNT(*) FROM risk_policy_audit").fetchone()[0]


def _lifecycle_event_count(db_path, account_id):
    with closing(sqlite3.connect(db_path)) as db:
        row = db.execute(
            "SELECT policy_json FROM risk_policy_store WHERE account_id=?", (account_id,),
        ).fetchone()
    if row is None:
        return 0
    return len(json.loads(row[0]).get("_risk_policy_activation_v1", {}).get("events", []))


def test_v8_owner_row_recomputes_policy_and_audit_semantics(isolated_profile_lease_factory, tmp_path):
    """CONTROLLED component row check; the cut remains unqualified until V8 integration."""
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "paper-uat-1", 1, {"mode": "RESEARCH_ONLY"})
    cold_root = tmp_path.parent / f"{tmp_path.name}-policy-cold"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    with store._profile_lease.snapshot_barrier() as cut:
        source_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="paper-uat-1",
        )
        shutil.copy2(store.path, cold_path)
        root_identity = store._profile_backup_v8_root_identity(store._profile_lease)

    cold_row = RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold_row == source_row
    sidecar = Path(str(cold_path) + "-wal")
    sidecar.write_bytes(b"untracked wal sidecar")
    with pytest.raises(RiskPolicyStoreError, match="PROFILE_BACKUP_RISK_POLICY_SIDECAR_UNVERIFIED"):
        RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
    sidecar.unlink()
    assert source_row["owner_id"] == "RiskPolicyStore"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]

    tampered_root = cold_root / "tampered"
    tampered_root.mkdir()
    tampered = tampered_root / "paper-risk.sqlite3"
    shutil.copy2(cold_path, tampered)
    with sqlite3.connect(tampered) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("UPDATE risk_policy_store SET policy_json=?", ('{"mode":"NORMAL"}',))
    assert not any(Path(str(tampered) + suffix).exists()
                   for suffix in ("-journal", "-wal", "-shm"))
    tampered_row = RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=tampered,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert tampered_row["head_sha256"] != source_row["head_sha256"]


def test_policy_semantic_projection_matches_immutable_copy(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "paper-uat-1", 1, {"mode": "RESEARCH_ONLY"})
    cold_root = tmp_path.parent / f"{tmp_path.name}-policy-semantic-projection"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with store._profile_lease.snapshot_barrier() as cut:
        source = store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        shutil.copy2(store.path, cold_path)
        root_identity = store._profile_backup_v8_root_identity(store._profile_lease)

    cold = RiskPolicyStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert len(payload["risk_policy_store"]) == 1
    assert len(payload["risk_policy_audit"]) == 1
    assert payload["risk_policy_audit"][0]["confirmation"] == "USER_INTENT"


def test_v8_owner_row_rejects_other_account_policy_and_audit_rows(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "paper-uat-1", 1, {"mode": "RESEARCH_ONLY"})
    _save(store, "paper-uat-2", 1, {"mode": "NORMAL"})
    cold_root = tmp_path / "cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    shutil.copy2(store.path, cold_path)
    with store._profile_lease.snapshot_barrier() as cut:
        with pytest.raises(RiskPolicyStoreError, match="PROFILE_BACKUP_RISK_POLICY_ACCOUNT_MISMATCH"):
            store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="paper-uat-1",
            )
        root_identity = store._profile_backup_v8_root_identity(store._profile_lease)
    with pytest.raises(RiskPolicyStoreError, match="PROFILE_BACKUP_RISK_POLICY_ACCOUNT_MISMATCH"):
        RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )


# ---------------------------------------------------------------------------
# 读初值 + 保存自增 + 部分合并
# ---------------------------------------------------------------------------
def test_read_initial_value_then_save_increments_and_partially_merges(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    # 读初值：v1 全关配置（mode=NORMAL、rules 空），且不写库
    assert store.read("acct-A") == {
        "policy": {"mode": "NORMAL", "rules": {}},
        "risk_policy_version": 1,
    }
    assert _raw_policy_json(store.path, "acct-A") is None

    saved = _save(
        store,
        "acct-A",
        1,
        {
            "mode": "RESEARCH_ONLY",
            "rules": {"round_max_buy_qty": 200, "max_order_amount": "50000"},
        },
    )
    assert saved["risk_policy_version"] == 2  # 隐式 v1 -> 首存 v2（旧+1）
    assert saved["policy"]["mode"] == "RESEARCH_ONLY"
    assert saved["policy"]["rules"]["round_max_buy_qty"] == 200

    again = _save(store, "acct-A", 2, {"rules": {"round_max_sell_qty": 100}})
    assert again["risk_policy_version"] == 3  # 每次保存自增 1
    # 部分对象：只更新出现的键；已存规则与 mode 保留
    assert again["policy"]["mode"] == "RESEARCH_ONLY"
    assert again["policy"]["rules"]["round_max_buy_qty"] == 200
    assert again["policy"]["rules"]["round_max_sell_qty"] == 100


# ---------------------------------------------------------------------------
# 乐观锁冲突
# ---------------------------------------------------------------------------
def test_optimistic_lock_conflict(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "acct-A", 1, {"rules": {"round_max_buy_qty": 100}})  # v2
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, {"rules": {"round_max_buy_qty": 300}})
    assert excinfo.value.code == "RISK_POLICY_VERSION_CONFLICT"
    # 冲突不落任何写入：版本不变、审计不增
    assert store.read("acct-A")["risk_policy_version"] == 2
    assert _audit_count(store.path) == 1
    # 并发页重读当前版本后可继续保存
    _save(store, "acct-A", 2, {"rules": {"round_max_buy_qty": 300}})
    assert store.read("acct-A")["risk_policy_version"] == 3


def test_v8_owner_row_proves_file_absence_and_rejects_sidecars(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    lease = store._profile_lease
    expected_account_id = "paper-uat-1"
    cold_root = tmp_path / "cold-absent-policy"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    assert not store.path.exists()
    with lease.snapshot_barrier() as cut:
        source_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = store._profile_backup_v8_root_identity(lease)
    cold_row = RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "RiskPolicyStore.audit-projection/2",
        "owner_id": "RiskPolicyStore",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "paper-risk.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "RiskPolicyStore",
        "schema_id": "RiskPolicyStore.audit-projection/2",
        "schema_version": 2,
        "owned_paths": [],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest(),
        "validation_result": "PASS",
    }
    assert source_row == cold_row == expected_row
    assert not store.path.exists() and not cold_path.exists()
    for suffix in ("-journal", "-wal", "-shm"):
        source_sidecar = Path(str(store.path) + suffix)
        source_sidecar.write_bytes(b"sidecar-only")
        try:
            with lease.snapshot_barrier() as sidecar_cut:
                with pytest.raises(RiskPolicyStoreError):
                    store.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(RiskPolicyStoreError):
                RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# 0/负数/数值越界 -> RISK_POLICY_VALUE_INVALID（0 不是关闭也不是无限制）
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "patch",
    [
        {"rules": {"round_max_buy_qty": 0}},
        {"rules": {"round_max_buy_qty": -100}},
        {"rules": {"round_max_sell_qty": 0}},
        {"rules": {"round_max_total_qty": 0}},
        {"rules": {"per_order_max_qty": 0}},
        {"rules": {"max_order_amount": "0"}},
        {"rules": {"max_order_amount": "-1"}},
        {"rules": {"round_max_amount": "0.00"}},
        {"rules": {"min_cash": "0"}},
        {"rules": {"max_position_pct": "0"}},
        {"rules": {"max_position_pct": "1.5"}},
        {"rules": {"max_total_position_pct": "1.0001"}},
        {"rules": {"max_position_lots": 0}},
        {"rules": {"max_drawdown_pct": {"enabled": True, "max_drawdown_pct": "0"}}},
        {"rules": {"max_drawdown_pct": {"enabled": True, "max_drawdown_pct": "1.5"}}},
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": "0"}}},
        {"rules": {"profit_target": {"enabled": True, "target": "-5"}}},
        {"rules": {"max_daily_loss": {"enabled": True, "max_daily_loss": "0"}}},
        {"rules": {"round_max_orders": 0}},
        {"rules": {"research_interval_minutes": 0}},
        {"rules": {"order_cooldown_seconds": -1}},
        {"rules": {"max_quote_age_s": 0}},
        {"rules": {"max_snapshot_age_s": 0}},
        {"rules": {"max_conclusion_age_s": 0}},
    ],
)
def test_zero_negative_and_out_of_range_rejected(isolated_profile_lease_factory, tmp_path, patch):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, patch)
    assert excinfo.value.code == "RISK_POLICY_VALUE_INVALID"
    # 被拒绝的保存不产生版本推进、不产生审计行
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert _audit_count(store.path) == 0


# ---------------------------------------------------------------------------
# 类型/枚举/格式 -> RISK_POLICY_FIELD_INVALID（两码分工，SPEC-R2）
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "patch",
    [
        {"rules": {"round_max_buy_qty": "100"}},  # 数量必须整数股，字符串=类型错
        {"rules": {"round_max_buy_qty": True}},  # bool 不是数量
        {"rules": {"round_max_buy_qty": 100.5}},
        {"rules": {"round_max_buy_qty": 100.0}},
        {"mode": "FREE"},  # 枚举外
        {"mode": "normal"},  # 大小写敏感
        {"rules": {"profit_target": {"enabled": True, "target": "100", "basis": "WEEKLY"}}},
        {"rules": {"max_position_basis": "PERCENT"}},
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": 100000}}},  # 金额必须字符串
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": "abc"}}},
        {"rules": {"max_position_pct": "abc"}},
        {"rules": {"trading_window": {"start": "9:30", "end": "15:00"}}},  # 必须 HH:MM
        {"rules": {"trading_window": {"start": "09:30"}}},  # 半窗拒绝（fail-closed）
        {"rules": {"trading_window": {"start": "24:00", "end": "15:00"}}},
        {"rules": {"trading_window": {"start": "09:30", "end": "15:00", "mid": "12:00"}}},
        {"rules": {"max_drawdown_pct": "0"}},  # R12 是对象键，标量=类型错（FIELD_INVALID）
        "not-a-dict",  # patch 本体非对象
        42,
    ],
)
def test_type_enum_format_rejected(isolated_profile_lease_factory, tmp_path, patch):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, patch)
    assert excinfo.value.code == "RISK_POLICY_FIELD_INVALID"


def test_details_field_points_at_exact_path(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, {"rules": {"net_worth_floor": {"threshold": "0"}}})
    assert excinfo.value.code == "RISK_POLICY_VALUE_INVALID"
    assert excinfo.value.details["field"] == "rules.net_worth_floor.threshold"


def test_base_version_and_account_id_validated(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    for bad_base in ("2", True, 1.0, None, 0):
        with pytest.raises(RiskPolicyStoreError) as excinfo:
            _save(store, "acct-A", bad_base, {"rules": {"round_max_buy_qty": 100}})
        assert excinfo.value.code == "RISK_POLICY_FIELD_INVALID"
        assert excinfo.value.details["field"] == "base_risk_policy_version"
    for bad_account in ("", "bad id", 7, None):
        with pytest.raises(RiskPolicyStoreError) as excinfo:
            _save(store, bad_account, 1, {"rules": {"round_max_buy_qty": 100}})
        assert excinfo.value.code == "RISK_POLICY_FIELD_INVALID"
        assert excinfo.value.details["field"] == "account_id"


# ---------------------------------------------------------------------------
# 未知键拒绝
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "patch",
    [
        {"rules": {"no_such_rule": 1}},
        {"rules": {"r3_round_max_buy_qty": 100}},  # 规则键逐字对齐，不带前缀
        {"rules": {"net_worth_floor": {"unknown_sub": 1}}},
        {"bogus_top": 1},
        {"mode": "NORMAL", "extra": 1},
        {"rules": {"round_max_buy_qty": 100, "round_max_buy_quantity": 100}},
    ],
)
def test_unknown_keys_rejected(isolated_profile_lease_factory, tmp_path, patch):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, patch)
    assert excinfo.value.code == "RISK_POLICY_FIELD_INVALID"


# ---------------------------------------------------------------------------
# null 一律拒绝
# ---------------------------------------------------------------------------
@pytest.mark.parametrize(
    "patch",
    [
        {"mode": None},
        {"rules": None},
        {"rules": {"round_max_buy_qty": None}},
        {"rules": {"net_worth_floor": None}},
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": None}}},
        {"rules": {"trading_window": None}},
    ],
)
def test_null_rejected(isolated_profile_lease_factory, tmp_path, patch):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, patch)
    assert excinfo.value.code == "RISK_POLICY_FIELD_INVALID"


# ---------------------------------------------------------------------------
# append-only 审计（用户链 actor/confirmation 恒定；触发器禁改删）
# ---------------------------------------------------------------------------
def test_audit_append_only_with_user_proof(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    for base, qty in ((1, 100), (2, 200), (3, 300)):
        _save(store, "acct-A", base, {"rules": {"round_max_buy_qty": qty}})
    rows = store.recent_audit("acct-A")
    assert [row["version"] for row in rows] == [4, 3, 2]  # 最新在前
    for row in rows:
        assert row["actor"] == "USER_SESSION"  # 用户链恒 USER_SESSION
        assert row["confirmation"] == "USER_INTENT"  # 恒 USER_INTENT
        assert len(row["patch_digest"]) == 64
    assert _audit_count(store.path) == 3
    # append-only 硬约束：触发器拒绝 UPDATE / DELETE
    with closing(sqlite3.connect(store.path)) as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("UPDATE risk_policy_audit SET version = 99")
        with pytest.raises(sqlite3.IntegrityError):
            db.execute("DELETE FROM risk_policy_audit")


# ---------------------------------------------------------------------------
# FORBIDDEN_RISK_WRITE：无人工证明的写一律拒绝（B11，fix SEC-3/C6）
# ---------------------------------------------------------------------------
def test_forbidden_risk_write_without_user_proof(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    for confirmation in (None, "", "user_intent", "USER_INTENT "):
        with pytest.raises(RiskPolicyStoreError) as excinfo:
            store.save(
                "acct-A",
                1,
                {"rules": {"round_max_buy_qty": 100}},
                confirmation=confirmation,
            )
        assert excinfo.value.code == "FORBIDDEN_RISK_WRITE"
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert _audit_count(store.path) == 0


# ---------------------------------------------------------------------------
# SYSTEM_RECOVERY 通道：内部组件专用，只产生系统审计行
# ---------------------------------------------------------------------------
def test_system_recovery_channel_writes_system_audit(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    # 无 SYSTEM_ 上下文 -> 拒绝
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        store.save_system_recovery(
            "acct-A", 1, {"rules": {"round_max_buy_qty": 100}}, actor="MODEL_AGENT"
        )
    assert excinfo.value.code == "FORBIDDEN_RISK_WRITE"
    assert _audit_count(store.path) == 0

    saved = store.save_system_recovery(
        "acct-A",
        1,
        {"rules": {"round_max_buy_qty": 100}},
        actor="SYSTEM_RECOVERY_ASSEMBLY",
    )
    assert saved["risk_policy_version"] == 2
    row = store.recent_audit("acct-A")[0]
    assert row["actor"] == "SYSTEM_RECOVERY"
    assert row["confirmation"] is None  # 内部组件不得伪造人工证明

    # 用户链在系统版本之上照常工作（mode 与规则并存）
    user_saved = _save(store, "acct-A", 2, {"mode": "REDUCE_ONLY"})
    assert user_saved["risk_policy_version"] == 3
    assert user_saved["policy"]["mode"] == "REDUCE_ONLY"
    assert user_saved["policy"]["rules"]["round_max_buy_qty"] == 100


# ---------------------------------------------------------------------------
# 重启可读
# ---------------------------------------------------------------------------
def test_restart_readable(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "acct-A", 1, {"mode": "REDUCE_ONLY", "rules": {"min_cash": "20000"}})
    _save(
        store,
        "acct-A",
        2,
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": "100000"}}},
    )
    reopened = RiskPolicyStore(store.path, profile_lease=isolated_profile_lease_factory((store.path).parent))  # 新实例 = 重启
    assert reopened.read("acct-A") == store.read("acct-A")
    view = reopened.read("acct-A")
    assert view["risk_policy_version"] == 3
    assert view["policy"]["mode"] == "REDUCE_ONLY"
    assert view["policy"]["rules"]["min_cash"] == "20000"
    assert view["policy"]["rules"]["net_worth_floor"] == {
        "enabled": True,
        "threshold": "100000",
    }


# ---------------------------------------------------------------------------
# omitted stays omitted：可选规则缺省=关闭，不把默认值写进存储
# ---------------------------------------------------------------------------
def test_omitted_stays_omitted(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    # mode 未出现 -> 存储体不物化 mode 默认
    _save(store, "acct-A", 1, {"rules": {"round_max_buy_qty": 100}})
    stored = _raw_policy_json(store.path, "acct-A")
    assert "mode" not in stored
    # enabled=false 关闭不物化参数默认；R2 basis 默认 CUMULATIVE_NET 属评估期，不落库
    _save(
        store,
        "acct-A",
        2,
        {
            "rules": {
                "net_worth_floor": {"enabled": False},
                "profit_target": {"enabled": True, "target": "1000"},
            }
        },
    )
    stored = _raw_policy_json(store.path, "acct-A")
    assert stored["rules"]["net_worth_floor"] == {"enabled": False}
    assert "threshold" not in stored["rules"]["net_worth_floor"]
    assert stored["rules"]["profit_target"] == {"enabled": True, "target": "1000"}
    assert "basis" not in stored["rules"]["profit_target"]
    # 读取视图回填 mode=NORMAL（仅视图，不写库）
    assert store.read("acct-A")["policy"]["mode"] == "NORMAL"
    # 读初值不写库：全新库无任何行
    fresh = RiskPolicyStore(tmp_path / "fresh" / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "fresh" / "paper-risk.sqlite3").parent))
    assert fresh.read("acct-B")["risk_policy_version"] == 1
    assert _raw_policy_json(fresh.path, "acct-B") is None


# ---------------------------------------------------------------------------
# 幂等重放（fix SEC-8）：同 base+同 patch 返回首次结果
# ---------------------------------------------------------------------------
def test_idempotent_replay_same_base_and_patch(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    patch = {"rules": {"round_max_buy_qty": 100}}
    first = _save(store, "acct-A", 1, patch)
    replay = _save(store, "acct-A", first["risk_policy_version"], patch)
    assert replay["risk_policy_version"] == first["risk_policy_version"]
    assert replay["policy"] == first["policy"]
    assert _audit_count(store.path) == 1  # 不产生重复审计行
    # 不同 patch 同 base -> 正常自增
    bumped = _save(store, "acct-A", 2, {"rules": {"round_max_buy_qty": 200}})
    assert bumped["risk_policy_version"] == 3


# ---------------------------------------------------------------------------
# 子字段级合并 + trading_window 原子替换
# ---------------------------------------------------------------------------
def test_rule_subfield_merge_and_window_atomic_replace(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(
        store,
        "acct-A",
        1,
        {"rules": {"net_worth_floor": {"enabled": True, "threshold": "100000"}}},
    )
    _save(store, "acct-A", 2, {"rules": {"net_worth_floor": {"enabled": False}}})
    policy = store.read("acct-A")["policy"]
    # 子字段级合并：enabled 翻转不丢 threshold
    assert policy["rules"]["net_worth_floor"] == {
        "enabled": False,
        "threshold": "100000",
    }
    _save(store, "acct-A", 3, {"rules": {"trading_window": {"start": "09:30", "end": "11:30"}}})
    _save(store, "acct-A", 4, {"rules": {"trading_window": {"start": "13:00", "end": "15:00"}}})
    window = store.read("acct-A")["policy"]["rules"]["trading_window"]
    # trading_window 整窗替换：不残留旧 end（避免半新半旧倒挂窗口）
    assert window == {"start": "13:00", "end": "15:00"}


# ---------------------------------------------------------------------------
# 并发保存：实例级 RLock 串行化 + 乐观锁裁决（恰好一胜一冲突）
# ---------------------------------------------------------------------------
def test_concurrent_saves_resolved_by_optimistic_lock(isolated_profile_lease_factory, tmp_path):
    store = _store(isolated_profile_lease_factory, tmp_path)
    patch = {"rules": {"round_max_buy_qty": 100}}
    barrier = threading.Barrier(2)
    outcomes = {}

    def _worker(name):
        barrier.wait()
        try:
            outcomes[name] = _save(store, "acct-A", 1, patch)
        except RiskPolicyStoreError as exc:  # 冲突是预期结果之一
            outcomes[name] = exc

    threads = [threading.Thread(target=_worker, args=(f"t{i}",)) for i in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    codes = sorted(
        outcome.code if isinstance(outcome, RiskPolicyStoreError) else "OK"
        for outcome in outcomes.values()
    )
    assert codes == ["OK", "RISK_POLICY_VERSION_CONFLICT"]
    assert store.read("acct-A")["risk_policy_version"] == 2
    assert _audit_count(store.path) == 1


def test_confirmed_policy_waits_for_one_round_and_retries_replay_receipt(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    patch = {"rules": {"round_max_buy_qty": 300}}
    preview = store.preview_next_round("acct-A", 1, patch)
    assert preview["base_risk_policy_version"] == 1
    assert preview["candidate_risk_policy_version"] == 2
    assert preview["changes"] == [{
        "path": "rules.round_max_buy_qty", "before": None, "after": 300,
    }]
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert _audit_count(store.path) == 0

    approval = store.confirm_next_round(
        "acct-A", 1, patch, approval_id="approval-a1",
        candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
    )
    assert approval["status"] == "PENDING"
    assert approval["risk_policy_version"] == 1
    assert approval["pending_activation"]["candidate_risk_policy_version"] == 2
    assert store.read("acct-A")["policy"] == {"mode": "NORMAL", "rules": {}}
    assert _audit_count(store.path) == 0
    event_count = _lifecycle_event_count(store.path, "acct-A")
    replayed_approval = store.confirm_next_round(
        "acct-A", 1, patch, approval_id="approval-a1",
        candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
    )
    assert replayed_approval["status"] == "PENDING"
    assert _lifecycle_event_count(store.path, "acct-A") == event_count

    applied = _apply_round(store, "acct-A", "paper-round-1")
    assert applied["status"] == "APPLIED"
    assert applied["risk_policy_version"] == 2
    assert applied["application_receipt"]["replayed"] is False
    assert store.read("acct-A")["policy"]["rules"]["round_max_buy_qty"] == 300
    assert _audit_count(store.path) == 1


def test_confirmation_must_match_the_reviewed_candidate_digest(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    preview = store.preview_next_round("acct-A", 1, {"mode": "REDUCE_ONLY"})
    with pytest.raises(RiskPolicyStoreError) as mismatch:
        store.confirm_next_round(
            "acct-A", 1, {"mode": "RESEARCH_ONLY"},
            approval_id="approval-wrong-review",
            candidate_digest=preview["candidate_digest"],
            confirmation="USER_INTENT",
        )
    assert mismatch.value.code == "RISK_POLICY_PREVIEW_MISMATCH"
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert store.activation_status("acct-A")["pending"] is None
    assert _audit_count(store.path) == 0


def test_round_checked_without_pending_cannot_absorb_midround_approval(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    first_boundary = _apply_round(store, "acct-A", "paper-round-current")
    assert first_boundary == {
        "status": "NO_PENDING", "round_key": "paper-round-current", "replayed": False,
    }
    _confirm_approved(
        store,
        "acct-A", 1, {"mode": "REDUCE_ONLY"},
        "approval-midround",
    )
    replayed_boundary = _apply_round(store, "acct-A", "paper-round-current")
    assert replayed_boundary == {
        "status": "NO_PENDING", "round_key": "paper-round-current", "replayed": True,
    }
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert store.activation_status("acct-A")["pending"]["status"] == "PENDING"
    next_round = _apply_round(store, "acct-A", "paper-round-next")
    assert next_round["risk_policy_version"] == 2
    assert store.read("acct-A")["policy"]["mode"] == "REDUCE_ONLY"


def test_stale_pending_fails_closed_and_other_account_is_independent(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _confirm_approved(
        store,
        "acct-A", 1, {"mode": "REDUCE_ONLY"},
        "approval-stale",
    )
    _confirm_approved(
        store,
        "acct-B", 1, {"rules": {"round_max_buy_qty": 700}},
        "approval-b",
    )
    store.save_system_recovery(
        "acct-A", 1, {"mode": "RESEARCH_ONLY"}, actor="SYSTEM_TEST_RECOVERY",
    )
    with pytest.raises(RiskPolicyStoreError) as conflict:
        _apply_round(store, "acct-A", "paper-round-a")
    assert conflict.value.code == "RISK_POLICY_VERSION_CONFLICT"
    assert store.activation_status("acct-A")["pending"]["status"] == "VERSION_CONFLICT"
    assert store.read("acct-A")["policy"]["mode"] == "RESEARCH_ONLY"

    applied_b = _apply_round(store, "acct-B", "paper-round-b")
    assert applied_b["risk_policy_version"] == 2
    assert store.read("acct-B")["policy"]["rules"]["round_max_buy_qty"] == 700
    assert store.read("acct-A")["risk_policy_version"] == 2
    assert store.activation_status("acct-A")["pending"]["status"] == "VERSION_CONFLICT"


def test_cold_policy_projection_preserves_pending_and_application_receipt(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _confirm_approved(
        store,
        "acct-A", 1, {"mode": "RESEARCH_ONLY"},
        "approval-cold",
    )
    cold_root = tmp_path.parent / f"{tmp_path.name}-approval-cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    with store._profile_lease.snapshot_barrier() as cut:
        source = store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="acct-A", target_snapshot_cut=cut,
        )
        shutil.copy2(store.path, cold_path)
        root_identity = store._profile_backup_v8_root_identity(store._profile_lease)
    cold = RiskPolicyStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="acct-A",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold == source
    cold_store = RiskPolicyStore(
        cold_path, profile_lease=isolated_profile_lease_factory(cold_root),
    )
    assert cold_store.activation_status("acct-A")["pending"]["approval_id"] == "approval-cold"
    applied = _apply_round(cold_store, "acct-A", "paper-round-cold")
    assert applied["risk_policy_version"] == 2
    assert _apply_round(cold_store, "acct-A", "paper-round-cold")["application_receipt"]["replayed"] is True


def test_runtime_round_owner_holds_pending_on_emergency_stop_and_preserves_lock(
    isolated_profile_lease_factory, tmp_path,
):
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = RiskPolicyStore(path, profile_lease=lease)
    locks = RiskLockStore(path, profile_lease=lease)
    lock = locks.trigger(
        rule="R1", trading_day="2026-10-19", mode="RESEARCH_ONLY",
        risk_policy_version=1, metric_value="80000", threshold="90000",
        snapshot_ref="controlled-test-lock",
    )
    _confirm_approved(
        store,
        "acct-A", 1, {"mode": "REDUCE_ONLY"},
        "approval-emergency",
    )

    class FakeScheduler:
        def __init__(self):
            self.stopped = True

        def status(self):
            return {
                "plan_state": "STOPPED" if self.stopped else "ACTIVE",
                "emergency_stop": {"command_key": "stop-1"} if self.stopped else None,
            "last_task": {
                "task_key": "paper-round-stop", "status": "RUNNING",
                "clock_lower": "2030-01-01T00:00:00+00:00",
            },
            }

        def emergency_stop_status(self):
            return {"active": self.stopped}

    scheduler = FakeScheduler()
    held = activate_confirmed_policy_for_round(
        store=store, account_id="acct-A", round_key="paper-round-stop",
        scheduler=scheduler, profile_lease=lease, commit_guard=lease.commit_operation,
        confirmation_cutoff_at="2030-01-01T00:00:00+00:00",
    )
    assert held["status"] == "HELD"
    assert store.read("acct-A")["risk_policy_version"] == 1
    assert store.activation_status("acct-A")["pending"]["approval_id"] == "approval-emergency"

    scheduler.stopped = False  # Simulate the original operator flow clearing the stop.
    before_locks = locks.active()
    applied = activate_confirmed_policy_for_round(
        store=store, account_id="acct-A", round_key="paper-round-stop",
        scheduler=scheduler, profile_lease=lease, commit_guard=lease.commit_operation,
        confirmation_cutoff_at="2030-01-01T00:00:00+00:00",
    )
    assert applied["risk_policy_version"] == 2
    assert locks.active() == before_locks
    assert any(item["lock_id"] == lock["lock_id"] for item in locks.active())


def test_max_holdings_approval_applies_at_next_round_and_survives_cold_read(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "acct-A", 1, {"rules": {"round_max_buy_qty": 100}})
    before = _raw_policy_json(store.path, "acct-A")
    assert "max_holdings" not in before["rules"]

    patch = {"rules": {"max_holdings": {"enabled": True, "limit": 2}}}
    preview = store.preview_next_round("acct-A", 2, patch)
    assert preview["candidate_policy"]["rules"]["max_holdings"] == {"enabled": True, "limit": 2}
    approval = store.confirm_next_round(
        "acct-A", 2, patch, approval_id="approval-max-holdings",
        candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
    )
    assert approval["status"] == "PENDING"
    assert store.read("acct-A")["risk_policy_version"] == 2
    assert "max_holdings" not in store.read("acct-A")["policy"]["rules"]

    applied = _apply_round(store, "acct-A", "paper-round-holdings")
    assert applied["status"] == "APPLIED"
    assert applied["risk_policy_version"] == 3
    cold_store = RiskPolicyStore(store.path, profile_lease=store._profile_lease)
    cold = cold_store.read("acct-A")
    assert cold["risk_policy_version"] == 3
    assert cold["policy"]["rules"]["max_holdings"] == {"enabled": True, "limit": 2}


@pytest.mark.parametrize(
    "setting, expected_code",
    [
        ({"enabled": True, "limit": 0}, "RISK_POLICY_VALUE_INVALID"),
        ({"enabled": True, "limit": -1}, "RISK_POLICY_VALUE_INVALID"),
        ({"enabled": True, "limit": 1.5}, "RISK_POLICY_FIELD_INVALID"),
        ({"enabled": True, "limit": True}, "RISK_POLICY_FIELD_INVALID"),
        ({"enabled": True}, "RISK_POLICY_FIELD_INVALID"),
        ({"limit": 2}, "RISK_POLICY_FIELD_INVALID"),
        ({"enabled": False, "unexpected": 1}, "RISK_POLICY_FIELD_INVALID"),
    ],
)
def test_max_holdings_requires_an_explicit_valid_positive_limit(
    isolated_profile_lease_factory, tmp_path, setting, expected_code,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    with pytest.raises(RiskPolicyStoreError) as excinfo:
        _save(store, "acct-A", 1, {"rules": {"max_holdings": setting}})
    assert excinfo.value.code == expected_code
    assert store.read("acct-A")["policy"]["rules"] == {}


def test_max_holdings_can_be_explicitly_disabled_without_materializing_a_limit(
    isolated_profile_lease_factory, tmp_path,
):
    store = _store(isolated_profile_lease_factory, tmp_path)
    _save(store, "acct-A", 1, {"rules": {"max_holdings": {"enabled": False}}})
    assert store.read("acct-A")["policy"]["rules"]["max_holdings"] == {"enabled": False}
