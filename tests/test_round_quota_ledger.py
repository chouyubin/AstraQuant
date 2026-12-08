"""T04 RoundQuotaLedger 测试：额度预占/生命周期/并发/原子替换/重启恢复。

验收锚点（PLAN v2）：
- A4 并发：双线程 Barrier 并发 reserve 合计不超限（调度任务与并发手动单两形态）；
- H1/沉默裁定 10：replace 原子转移，无窗口重复占用，不换轮；
- A4/A10 重启恢复：已用额度从表恢复；
- B16：上限收缩低于已用 → 剩余=0、禁新增、不出现负数；
- SPEC 占用语义：SETTLED 持续占用、明确拒绝不入账、UNKNOWN 不释放、
  撤单确认后 RELEASED、幂等重放不双扣。
"""

from __future__ import annotations

from decimal import Decimal
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import shutil
import sqlite3
import threading
from types import MappingProxyType

import pytest

from aq_next.execution.round_quota_ledger import RoundQuotaLedger, RoundQuotaLedgerError


CAPS_FULL = {
    "round_max_buy_qty": 1000,
    "round_max_sell_qty": 1000,
    "round_max_total_qty": 2000,
    "per_order_max_qty": 600,
    "round_max_orders": 10,
    "round_max_amount": "100000",
}


def _make(isolated_profile_lease_factory, tmp: TemporaryDirectory, name: str = "paper-risk.sqlite3") -> RoundQuotaLedger:
    return RoundQuotaLedger(Path(tmp.name) / name, profile_lease=isolated_profile_lease_factory((Path(tmp.name) / name).parent))


def test_v8_owner_row_recomputes_quota_values_and_rejects_counter_tamper(
    isolated_profile_lease_factory, tmp_path: Path,
):
    """CONTROLLED component row check; no native quota audit chain is claimed."""
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    ledger = RoundQuotaLedger(path, profile_lease=lease)
    ledger.reserve(
        "auto-20260930-0930-stage4", "BUY", 100, "1234.50", "stage4-reservation",
        symbol="600519.SH", trading_day="2026-09-30", risk_policy_version=3,
        caps=dict(CAPS_FULL),
    )
    cold_root = tmp_path.parent / f"{tmp_path.name}-quota-cold"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = ledger.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="paper-uat-1",
        )
        shutil.copy2(path, cold_path)
        root_identity = ledger._profile_backup_v8_root_identity(lease)

    cold_row = RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold_row == source_row
    sidecar = Path(str(cold_path) + "-wal")
    sidecar.write_bytes(b"untracked wal sidecar")
    with pytest.raises(RoundQuotaLedgerError, match="PROFILE_BACKUP_QUOTA_SIDECAR_UNVERIFIED"):
        RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
    sidecar.unlink()
    assert source_row["owner_id"] == "RoundQuotaLedger"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]

    tampered_root = cold_root / "tampered"
    tampered_root.mkdir()
    tampered = tampered_root / "paper-risk.sqlite3"
    shutil.copy2(cold_path, tampered)
    with sqlite3.connect(tampered) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("UPDATE round_quota_reservation SET amount='1235.50'")
    assert not any(Path(str(tampered) + suffix).exists()
                   for suffix in ("-journal", "-wal", "-shm"))
    with pytest.raises(RoundQuotaLedgerError, match="PROFILE_BACKUP_QUOTA_ROWS_UNVERIFIED"):
        RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=tampered,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )


def test_quota_semantic_projection_matches_immutable_copy(
    isolated_profile_lease_factory, tmp_path: Path,
):
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    owner = RoundQuotaLedger(path, profile_lease=lease)
    owner.reserve(
        "auto-20260930-projection", "BUY", 25, "250.00", "projection-reservation",
        symbol="600519.SH", trading_day="2026-09-30", risk_policy_version=3,
        caps=dict(CAPS_FULL),
    )
    cold_root = tmp_path.parent / f"{tmp_path.name}-quota-semantic-projection"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with lease.snapshot_barrier() as cut:
        source = owner.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        shutil.copy2(path, cold_path)
        root_identity = owner._profile_backup_v8_root_identity(lease)

    cold = RoundQuotaLedger.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert len(payload["round_quota"]) == 1
    assert len(payload["round_quota_reservation"]) == 1
    assert payload["round_quota_reservation"][0]["reservation_key"] == "projection-reservation"


# ------------------------------------------------------------------ 基础生命周期


def test_reserve_lifecycle_and_quota_view(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-0930-abc"
    caps = dict(CAPS_FULL)
    first = ledger.reserve(rk, "BUY", 500, "35000", "intent-a1", symbol="600519.SH",
                           trading_day="2026-09-30", risk_policy_version=3, caps=caps)
    assert first["state"] == "ACTIVE" and first["replayed"] is False
    view = ledger.quota_view(rk, caps)
    assert view is not None
    assert view["bought_qty"] == 500 and view["total_qty"] == 500
    assert view["orders_used"] == 1
    assert view["buy_amount_used"] == "35000"
    # remaining=min(buy 剩 500, total 剩 1500)；单笔 600 是单笔上限非轮剩余
    assert view["remaining"] == 500
    assert view["remaining_amount"] == "65000"

    # 明确拒绝不入账：预检失败后额度不变；一次评估返回全部阻断原因
    # （700 股超单笔 600、超轮买剩余 500；金额 70000 超剩余 65000）
    with pytest.raises(RoundQuotaLedgerError) as multi:
        ledger.reserve(rk, "BUY", 700, "70000", "intent-a2", caps=caps)
    assert set(multi.value.details["codes"]) == {
        "QUOTA_EXCEEDED_ROUND_BUY",
        "QUOTA_EXCEEDED_PER_ORDER",
        "QUOTA_EXCEEDED_AMOUNT",
    }
    assert multi.value.code == "QUOTA_EXCEEDED_ROUND_BUY"  # 词表序最前=对外主码
    assert ledger.quota_view(rk, caps)["bought_qty"] == 500

    # 撤单确认 → RELEASED，占用回退
    ledger.release("intent-a1")
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 0 and view["buy_amount_used"] == "0"
    # 释放不返还委托名额（orders 只增不减，防刷单）
    assert view["orders_used"] == 1
    assert ledger.reservation("intent-a1")["state"] == "RELEASED"

    # 卖出路径 + SETTLED 持续占用
    ledger.reserve(rk, "SELL", 300, "0", "intent-a3", caps=caps)
    settled = ledger.settle("intent-a3")
    assert settled["state"] == "SETTLED" and settled["replayed"] is False
    view = ledger.quota_view(rk, caps)
    assert view["sold_qty"] == 300 and view["total_qty"] == 300
    assert ledger.settle("intent-a3")["replayed"] is True  # 幂等重放


def test_round_total_independent_accumulation_and_order_amount_codes(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1000-def"
    caps = {"round_max_total_qty": 500, "round_max_orders": 2, "round_max_amount": "10000"}
    # 买卖独立累计、不净额抵消：买 400 + 卖 300 = total 700 > 500
    ledger.reserve(rk, "BUY", 400, "6000", "intent-b1", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_ROUND_TOTAL"):
        ledger.reserve(rk, "SELL", 300, "0", "intent-b2", caps=caps)
    assert ledger.quota_view(rk, caps)["remaining"] == 100

    # 每轮订单数超限（R8）
    ledger.reserve(rk, "BUY", 50, "1000", "intent-b3", caps=caps)
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_ORDER_COUNT"):
        ledger.reserve(rk, "BUY", 50, "1000", "intent-b4", caps=caps)

    # 金额超限（R7：委托金额=数量×限价，仅 BUY 维度）
    caps_amt = {"round_max_amount": "10000"}
    ledger.reserve("auto-20260930-1000-ghi", "BUY", 100, "6000", "intent-b5", caps=caps_amt,
                   trading_day="2026-09-30", risk_policy_version=1)
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_AMOUNT"):
        ledger.reserve("auto-20260930-1000-ghi", "BUY", 100, "5000", "intent-b6", caps=caps_amt)
    # 卖出不占 buy_amount
    ledger.reserve("auto-20260930-1000-ghi", "SELL", 100, "0", "intent-b7", caps=caps_amt)
    assert ledger.quota_view("auto-20260930-1000-ghi", caps_amt)["buy_amount_used"] == "6000"


def test_reserve_idempotent_replay_returns_first_result(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "manual-3f9d2c"
    caps = {"round_max_buy_qty": 500}
    ledger.reserve(rk, "BUY", 300, "15000", "intent-idem", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    # 同 reservation_key 重复提交：返回首次结果，不双扣
    replay = ledger.reserve(rk, "BUY", 300, "15000", "intent-idem", caps=caps)
    assert replay["replayed"] is True
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 300 and view["orders_used"] == 1
    # 同键不同输入也按首次结果重放（命令幂等语义，冲突裁定在 gate/账本层）
    replay2 = ledger.reserve(rk, "BUY", 100, "5000", "intent-idem", caps=caps)
    assert replay2["replayed"] is True
    assert ledger.quota_view(rk, caps)["bought_qty"] == 300


def test_decimal_amount_accumulates_exactly(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "manual-decimal"
    caps = {"round_max_amount": "1"}
    ledger.reserve(rk, "BUY", 100, "0.1", "intent-d1", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    ledger.reserve(rk, "BUY", 100, "0.2", "intent-d2", caps=caps)
    view = ledger.quota_view(rk, caps)
    assert isinstance(view["buy_amount_used"], str)  # 金额对外=字符串 Decimal
    assert Decimal(view["buy_amount_used"]) == Decimal("0.3")  # 无浮点累积误差
    assert Decimal(view["remaining_amount"]) == Decimal("0.7")
    # 0.1+0.2+0.7 在浮点下=1.0000000000000002 会误拒；Decimal 下=1.0 恰好收满
    ok = ledger.reserve(rk, "BUY", 100, "0.7", "intent-d3", caps=caps)
    assert ok["state"] == "ACTIVE"
    view = ledger.quota_view(rk, caps)
    assert Decimal(view["buy_amount_used"]) == Decimal("1.0")
    assert Decimal(view["remaining_amount"]) == 0  # 收满后剩余 0，不出现负数
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_AMOUNT"):
        ledger.reserve(rk, "BUY", 100, "0.1", "intent-d4", caps=caps)


# ------------------------------------------------------------------ 并发（A4）


def _worker(ledger, rk, caps, key, qty, results, barrier):
    bar = barrier
    try:
        bar.wait(timeout=10)  # 两线程入口同步后同时 reserve（模拟双开页双击）
        results.append(ledger.reserve(rk, "BUY", qty, "1000", key,
                                      trading_day="2026-09-30", risk_policy_version=1,
                                      caps=caps))
    except RoundQuotaLedgerError as exc:
        results.append(exc)


def test_two_threads_barrier_concurrent_reserve_never_exceeds_caps(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "manual-race-1"
    caps = {"round_max_buy_qty": 600, "round_max_total_qty": 600}
    barrier = threading.Barrier(2)
    results: list = []
    threads = [
        threading.Thread(target=_worker, args=(ledger, rk, caps, "intent-race-a", 600, results, barrier)),
        threading.Thread(target=_worker, args=(ledger, rk, caps, "intent-race-b", 600, results, barrier)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    assert len(results) == 2
    accepted = [r for r in results if isinstance(r, dict)]
    rejected = [r for r in results if isinstance(r, RoundQuotaLedgerError)]
    # 恰好一个成功、一个拒绝；已用合计精确等于单笔上限，绝不超发
    assert len(accepted) == 1 and len(rejected) == 1
    assert rejected[0].code == "QUOTA_EXCEEDED_ROUND_BUY"
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 600
    assert view["bought_qty"] <= caps["round_max_buy_qty"]


def test_two_threads_both_fit_exactly_fill_caps_without_overshoot(isolated_profile_lease_factory, tmp_path: Path):
    """两个并发手动单各 500、上限 1000：两笔都成功且合计精确等于上限（并发手动单形态）。"""
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "manual-race-2"
    caps = {"round_max_buy_qty": 1000, "round_max_total_qty": 1000, "round_max_orders": 2}
    barrier = threading.Barrier(2)
    results: list = []
    threads = [
        threading.Thread(target=_worker, args=(ledger, rk, caps, "intent-fit-a", 500, results, barrier)),
        threading.Thread(target=_worker, args=(ledger, rk, caps, "intent-fit-b", 500, results, barrier)),
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    accepted = [r for r in results if isinstance(r, dict)]
    assert len(accepted) == 2
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 1000
    assert view["orders_used"] == 2
    assert view["remaining"] == 0


# ------------------------------------------------------------------ replace 原子性（H1）


def test_replace_is_atomic_transfer_within_same_round(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1100-jkl"
    caps = {"round_max_buy_qty": 1000}
    ledger.reserve(rk, "BUY", 400, "24000", "intent-old", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=2)
    result = ledger.replace("intent-old", "replace-0001", 500, "30000")
    assert result["replayed"] is False
    assert result["old"]["state"] == "RELEASED"
    assert result["new"]["state"] == "ACTIVE"
    assert result["new"]["round_key"] == rk  # 随 reservation_key 记原轮，不换轮
    view = ledger.quota_view(rk, caps)
    # 原子转移：无窗口重复占用——终态只有新单占用（orders 名额只增不减=2）
    assert view["bought_qty"] == 500
    assert view["buy_amount_used"] == "30000"
    assert view["orders_used"] == 2
    states = {r["reservation_key"]: r["state"] for r in ledger.round_reservations(rk)}
    assert states == {"intent-old": "RELEASED", "replace-0001": "ACTIVE"}


def test_replace_replay_and_invalid_old_key(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1130-mno"
    caps = {"round_max_buy_qty": 1000}
    ledger.reserve(rk, "BUY", 200, "12000", "intent-r0", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    first = ledger.replace("intent-r0", "replace-r1", 300, "18000")
    assert first["replayed"] is False
    # 同新键重复 replace：返回首次结果，不重复转移、不双扣
    replay = ledger.replace("intent-r0", "replace-r1", 300, "18000")
    assert replay["replayed"] is True
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 300 and view["orders_used"] == 2
    # 旧键不存在 → 拒绝（不产生新占用）
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_RESERVATION_NOT_FOUND"):
        ledger.replace("intent-missing", "replace-r2", 100, "6000")
    # SETTLED 旧单也可被 replace（既有委托按现行合同收尾后的转移）
    ledger.settle("replace-r1")
    moved = ledger.replace("replace-r1", "replace-r3", 350, "21000")
    assert moved["old"]["state"] == "RELEASED" and moved["new"]["state"] == "ACTIVE"
    assert ledger.quota_view(rk, caps)["bought_qty"] == 350


# ------------------------------------------------------------------ B16 收缩


def test_policy_shrunk_below_used_remaining_zero_and_no_negative(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1200-pqr"
    caps_before = {"round_max_buy_qty": 1000, "round_max_total_qty": 1000}
    ledger.reserve(rk, "BUY", 800, "48000", "intent-s1", caps=caps_before,
                   trading_day="2026-09-30", risk_policy_version=4)
    ledger.settle("intent-s1")  # SETTLED 持续占用
    # 收紧到低于已用（历史不改）
    caps_shrunk = {"round_max_buy_qty": 500, "round_max_total_qty": 500}
    view = ledger.quota_view(rk, caps_shrunk)
    assert view["bought_qty"] == 800  # 历史不改
    assert view["remaining"] == 0  # 剩余按 0，不出现负数
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_POLICY_SHRUNK"):
        ledger.reserve(rk, "BUY", 1, "60", "intent-s2", caps=caps_shrunk)
    # 即使数量维度宽松，其他维度收缩同样禁新增
    caps_amount_shrunk = {"round_max_amount": "100"}
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_POLICY_SHRUNK"):
        ledger.reserve(rk, "SELL", 1, "0", "intent-s3", caps=caps_amount_shrunk)
    assert ledger.quota_view(rk, caps_shrunk)["bought_qty"] == 800


# ------------------------------------------------------------------ UNKNOWN 与对账


def test_unknown_keeps_occupancy_and_reconcile_resolves(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1300-stu"
    caps = {"round_max_buy_qty": 1000}
    ledger.reserve(rk, "BUY", 300, "18000", "intent-u1", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    ledger.reserve(rk, "BUY", 200, "12000", "intent-u2", caps=caps)
    ledger.mark_unknown("intent-u1")
    assert ledger.reservation("intent-u1")["state"] == "UNKNOWN"
    # 结果未知不释放（结果未知/超时 → UNKNOWN 不释放）
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_RESERVATION_NOT_FOUND"):
        ledger.release("intent-u1")
    # UNKNOWN 占用名额仍在：剩余按持续占用收紧
    assert ledger.quota_view(rk, caps)["bought_qty"] == 500

    # 启动对账语义：只处置 UNKNOWN 存量——intent-u2 先按超时转 UNKNOWN 再对账
    ledger.mark_unknown("intent-u2")
    # UNKNOWN → RELEASED 回退占用；SETTLED 持续占用
    report = ledger.reconcile([
        {"reservation_key": "intent-u1", "outcome": "RELEASED"},
        {"reservation_key": "intent-u2", "outcome": "SETTLED"},
    ])
    assert report["processed"] == ["intent-u1", "intent-u2"]
    view = ledger.quota_view(rk, caps)
    assert view["bought_qty"] == 200
    assert ledger.reservation("intent-u1")["state"] == "RELEASED"
    # 对账幂等：非 UNKNOWN 键跳过，不重复处置
    again = ledger.reconcile([
        {"reservation_key": "intent-u1", "outcome": "SETTLED"},
        {"reservation_key": "intent-missing", "outcome": "SETTLED"},
    ])
    assert again["processed"] == []
    assert again["skipped"][0]["reason"] == "STATE_RELEASED"
    assert again["skipped"][1]["reason"] == "NOT_FOUND"
    # 非法结论拒绝
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reconcile([{"reservation_key": "intent-u2", "outcome": "UNKNOWN"}])


def test_settle_on_released_rejected_and_release_replay(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    rk = "auto-20260930-1330-vwx"
    caps = {"round_max_buy_qty": 1000}
    ledger.reserve(rk, "BUY", 100, "6000", "intent-v1", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    ledger.release("intent-v1")
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_RESERVATION_NOT_FOUND"):
        ledger.settle("intent-v1")
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_RESERVATION_NOT_FOUND"):
        ledger.mark_unknown("intent-v1")
    assert ledger.release("intent-v1")["replayed"] is True


# ------------------------------------------------------------------ 重启恢复（A4/A10）


def test_restart_recovery_restores_used_quota_from_tables(isolated_profile_lease_factory, tmp_path: Path):
    db_path = tmp_path / "paper-risk.sqlite3"
    rk = "auto-20260930-1400-xyz"
    caps = {"round_max_buy_qty": 1000, "round_max_total_qty": 1000}
    with TemporaryDirectory() as _:
        first = RoundQuotaLedger(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
        first.reserve(rk, "BUY", 400, "24000", "intent-x1", caps=caps,
                      trading_day="2026-09-30", risk_policy_version=5)
        first.reserve(rk, "BUY", 200, "12000", "intent-x2", caps=caps)
        first.settle("intent-x1")  # SETTLED 持续占用
        first.release("intent-x2")  # RELEASED 已回退
    # 重启：新实例从表恢复已用额度（SETTLED 占 400，RELEASED 不占）
    reopened = RoundQuotaLedger(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    view = reopened.quota_view(rk, caps)
    assert view is not None
    assert view["bought_qty"] == 400 and view["orders_used"] == 2
    assert view["buy_amount_used"] == "24000"
    # 恢复后额度继续约束新提交
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_ROUND_BUY"):
        reopened.reserve(rk, "BUY", 700, "42000", "intent-x3", caps=caps)
    ok = reopened.reserve(rk, "BUY", 600, "36000", "intent-x4", caps=caps)
    assert ok["state"] == "ACTIVE"
    # 恢复后可继续对账（UNKNOWN 缺口先处置再放行的素材在 store 调用方）
    reopened.mark_unknown("intent-x4")
    assert reopened.reconcile([{"reservation_key": "intent-x4", "outcome": "SETTLED"}])[
        "processed"
    ] == ["intent-x4"]


def test_stop_period_keeps_conservative_occupancy(isolated_profile_lease_factory, tmp_path: Path):
    """停止/清账期间保守占用不释放（沉默裁定 5）：无释放动作，占用原样可查。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    rk = "manual-stop-1"
    caps = {"round_max_buy_qty": 500}
    ledger = RoundQuotaLedger(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    ledger.reserve(rk, "BUY", 500, "30000", "intent-z1", caps=caps,
                   trading_day="2026-09-30", risk_policy_version=1)
    # 停止（仅重建实例，不调用任何释放）
    reopened = RoundQuotaLedger(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    view = reopened.quota_view(rk, caps)
    assert view["bought_qty"] == 500 and view["remaining"] == 0
    # cap==used 属正常耗尽：拒绝码是 QUOTA_EXCEEDED_ROUND_BUY 而非收缩
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_EXCEEDED_ROUND_BUY"):
        reopened.reserve(rk, "BUY", 1, "60", "intent-z2", caps={"round_max_buy_qty": 500})
    reopened.reserve(rk, "SELL", 100, "0", "intent-z3", caps={"round_max_sell_qty": 500})
    assert reopened.quota_view(rk, caps)["sold_qty"] == 100


# ------------------------------------------------------------------ 入参校验


def test_input_validation_and_field_errors(isolated_profile_lease_factory, tmp_path: Path):
    ledger = RoundQuotaLedger(tmp_path / "paper-risk.sqlite3", profile_lease=isolated_profile_lease_factory((tmp_path / "paper-risk.sqlite3").parent))
    caps = {"round_max_buy_qty": 100}
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reserve("", "BUY", 10, "0", "k1", caps=caps)  # 空 round_key
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reserve("rk", "HOLD", 10, "0", "k2", caps=caps)  # 非法 side
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reserve("rk", "BUY", -10, "0", "k3", caps=caps)  # 负数量
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reserve("rk", "BUY", 10, "-5", "k4", caps=caps)  # 负金额
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.reserve("rk", "BUY", 10, "abc", "k5", caps=caps)  # 非法金额
    with pytest.raises(RoundQuotaLedgerError, match="QUOTA_RESERVATION_NOT_FOUND"):
        ledger.settle("k-missing")  # 未预留先结算（预留键不存在）
    with pytest.raises(RoundQuotaLedgerError, match="RISK_POLICY_FIELD_INVALID"):
        ledger.quota_view("rk", {"round_max_buy_qty": "many"})  # 数量上限非法
    assert ledger.quota_view("no-such-round", caps) is None  # 无活动轮返回 None


def test_v8_owner_row_proves_file_absence_and_rejects_sidecars(
    isolated_profile_lease_factory, tmp_path: Path,
):
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    owner = RoundQuotaLedger(path, profile_lease=lease)
    expected_account_id = "paper-uat-1"
    cold_root = tmp_path / "cold-absent-quota"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    assert not path.exists()
    with lease.snapshot_barrier() as cut:
        source_row = owner.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = owner._profile_backup_v8_root_identity(lease)
    cold_row = RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "RoundQuotaLedger.semantic-projection/2",
        "owner_id": "RoundQuotaLedger",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "paper-risk.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "RoundQuotaLedger",
        "schema_id": "RoundQuotaLedger.semantic-projection/2",
        "schema_version": 2,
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
                with pytest.raises(RoundQuotaLedgerError):
                    owner.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(RoundQuotaLedgerError):
                RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)


def _create_required_risk_namespaces_without_quota(path: Path, lease) -> None:
    """Create a valid shared Risk schema through its original owners."""
    from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
    from aq_next.execution.risk_event_stream import RiskEventStream
    from aq_next.execution.risk_lock_store import RiskLockStore
    from aq_next.execution.risk_policy_store import RiskPolicyStore

    RiskLockStore(path, profile_lease=lease)._ensure_schema()
    policy = RiskPolicyStore(path, profile_lease=lease)
    with policy._transaction():
        pass
    RiskEventStream(path, profile_lease=lease)._init_schema()
    snapshots = DailyNavSnapshotStore(path, profile_lease=lease)
    with snapshots._write():
        pass


def test_v8_owner_row_proves_shared_quota_namespace_absence_through_backup_dispatch(
    isolated_profile_lease_factory, tmp_path: Path,
):
    from contextlib import closing
    from aq_next.persistence.profile_backup import (
        _Deadline,
        _capture_profile_backup_v8_owner_rows,
        _recompute_profile_backup_v8_owner_rows,
    )
    from aq_next.persistence.sqlite_schema import (
        _RISK_CLOSED_NAMESPACE_SCHEMA_ID,
        _RISK_V8_NAMESPACE_SCHEMA_ID,
        verify_registered_owner_schema,
    )

    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    _create_required_risk_namespaces_without_quota(path, lease)
    cold_root = tmp_path.parent / f"{tmp_path.name}-cold-shared-quota-absent"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    quota_owner = RoundQuotaLedger(path, profile_lease=lease)
    expected_account_id = "paper-uat-1"
    configuration = {"account_id": expected_account_id, "digest": "a" * 64}

    with lease.snapshot_barrier() as cut:
        source_projection = quota_owner.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=expected_account_id,
            target_snapshot_cut=cut,
        )
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, isolation_level=None)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            assert verify_registered_owner_schema(
                db, _RISK_CLOSED_NAMESPACE_SCHEMA_ID,
            )["result"] == "PASS"
            v8_schema = verify_registered_owner_schema(db, _RISK_V8_NAMESPACE_SCHEMA_ID)
            assert v8_schema["result"] == "PASS"
            assert v8_schema["validator_id"] == "SQLiteOwnerSchema/2"
            db.commit()
        source_rows, _issues = _capture_profile_backup_v8_owner_rows(
            profile_lease=lease,
            snapshot_cut=cut,
            expected_account_id=expected_account_id,
            configuration=configuration,
        )
        quota_rows = [row for row in source_rows if row.get("owner_id") == "RoundQuotaLedger"]
        assert len(quota_rows) == 1
        quota_row = quota_rows[0]
        root_identity = RoundQuotaLedger._profile_backup_v8_root_identity(lease)

        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, isolation_level=None)) as source_db:
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)

    cold_projection = RoundQuotaLedger.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert source_projection == cold_projection
    assert source_projection["disposition"] == "NOT_INITIALIZED"
    assert source_projection["absence_kind"] == "SHARED_NAMESPACE_ABSENT"
    assert source_projection["semantic_payload"]["account_id"] == expected_account_id
    namespace_witness = source_projection["semantic_payload"]["namespace_witness"]
    assert namespace_witness["schema_id"] == _RISK_V8_NAMESPACE_SCHEMA_ID
    assert namespace_witness["validator_id"] == "SQLiteOwnerSchema/2"
    assert namespace_witness["owner_namespace_states"]["RoundQuotaLedger"] == (
        "SHARED_NAMESPACE_ABSENT"
    )
    assert len(namespace_witness["schema_validation_sha256"]) == 64

    assert quota_row["owned_paths"] == ["paper-risk.sqlite3"]
    assert quota_row["disposition"] == "NOT_INITIALIZED"
    absence_record = {
        "schema_id": "RoundQuotaLedger.semantic-projection/2",
        "owner_id": "RoundQuotaLedger",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "SHARED_NAMESPACE_ABSENT",
        "owned_path": "paper-risk.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
        "namespace_witness": namespace_witness,
    }
    expected_row = {
        "owner_id": "RoundQuotaLedger",
        "schema_id": "RoundQuotaLedger.semantic-projection/2",
        "schema_version": 2,
        "owned_paths": ["paper-risk.sqlite3"],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(json.dumps(
            absence_record, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")).hexdigest(),
        "validation_result": "PASS",
    }
    assert quota_row == expected_row

    body = {
        "source": {"account_id": expected_account_id, "root_identity": root_identity},
        "cut": {"lease_cut_generation": cut.generation},
        "owner_cut_rows": [quota_row],
    }
    assert RoundQuotaLedger.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    ) == expected_row
    cold_rows, cold_issues = _recompute_profile_backup_v8_owner_rows(
        bundle_root=cold_root, body=body, deadline=_Deadline(30.0),
    )
    assert cold_issues == []
    assert cold_rows == [expected_row]


@pytest.mark.parametrize(("invalid_schema", "error_code"), [
    ("missing-required-peer", "PROFILE_BACKUP_QUOTA_SHARED_SCHEMA_UNVERIFIED"),
    ("partial-quota", "PROFILE_BACKUP_QUOTA_ROWS_UNVERIFIED"),
])
def test_v8_owner_row_rejects_unverified_or_partial_shared_risk_namespace(
    isolated_profile_lease_factory, tmp_path: Path, invalid_schema: str, error_code: str,
):
    from contextlib import closing
    from aq_next.execution.risk_lock_store import RiskLockStore

    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    if invalid_schema == "missing-required-peer":
        RiskLockStore(path, profile_lease=lease)._ensure_schema()
    else:
        _create_required_risk_namespaces_without_quota(path, lease)
        owner = RoundQuotaLedger(path, profile_lease=lease)
        owner._ensure()
        with closing(sqlite3.connect(path)) as db:
            db.execute("DROP TABLE round_quota_reservation")
            db.commit()

    owner = RoundQuotaLedger(path, profile_lease=lease)
    with lease.snapshot_barrier() as cut:
        with pytest.raises(
            RoundQuotaLedgerError,
            match=error_code,
        ):
            owner.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="paper-uat-1",
            )
