"""T05 DailyNavSnapshot 验收：幂等/跨周末上一交易日/缺失 None/两态/重启可读。

隔离纪律：全部用例写 tmp_path 下的独立 paper-risk.sqlite3，不触碰真实
profile；交易日历用 build_calendar 合成夹具（GRADE_SYNTHETIC_TEST），覆盖
周末与 2026 国庆闭市窗口，区分「交易日历回溯」与「自然日减一」。
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
from types import MappingProxyType

import pytest

from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    TradingCalendar,
    build_calendar,
)
from aq_next.execution.daily_nav_snapshot import (
    PNL_MISSING_BASELINE,
    SOURCE_PORTFOLIO_VIEW,
    SOURCE_RECOVERY_DERIVED,
    STATUS_INCOMPLETE,
    STATUS_INDICATIVE,
    STATUS_UNAVAILABLE,
    DailyNavSnapshotError,
    DailyNavSnapshotStore,
    daily_pnl,
)

UTC = timezone.utc

# 2026-09-14..2026-10-16 真实发布的交易日窗口（test_trading_calendar 同源）：
# 含周六日休市、2026-09-25（周五假期）、2026-10-01..07 国庆闭市。
CALENDAR_DAYS = (
    "2026-09-14", "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
    "2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24",
    "2026-09-28", "2026-09-29", "2026-09-30",
    "2026-10-08", "2026-10-09",
    "2026-10-12", "2026-10-13", "2026-10-14", "2026-10-15", "2026-10-16",
)


def _calendar(**overrides) -> TradingCalendar:
    values = {
        "days": CALENDAR_DAYS,
        "market": "CN",
        "calendar_id": "CN-EXCHANGE-SSE",
        "source": "fixture-sina-20260914-20261016",
        "source_grade": GRADE_SYNTHETIC_TEST,
        "acquired_at": "2026-09-30T15:30:00+08:00",
    }
    values.update(overrides)
    return build_calendar(**values)


def _clock(day: str, hour: int = 16) -> datetime:
    """收盘结算后的可信时钟（Asia/Shanghai 换 UTC 存 ISO8601）。"""
    y, m, d = (int(part) for part in day.split("-"))
    return datetime(y, m, d, hour - 8, 0, tzinfo=UTC)  # 本地 hour 点 == UTC hour-8


def _snapshot_row(db_path, trading_day: str) -> tuple | None:
    with sqlite3.connect(db_path) as db:
        return db.execute(
            "SELECT trading_day, nav, cash, market_value, status, marks_digest,"
            " source, created_at FROM daily_nav_snapshot WHERE trading_day = ?",
            (trading_day,),
        ).fetchone()


def _portfolio(status: str, nav: str, cash: str, market_value: str) -> dict:
    """indicative_portfolio() 形状的夹具（字段名与 portfolio_view 一致）。"""
    return {
        "schema": "AQN-INDICATIVE-PORTFOLIO/1",
        "status": status,
        "net_asset_estimate": nav,
        "market_value_estimate": market_value,
        "cash_estimate": cash,
    }


def test_v8_owner_row_recomputes_full_nav_and_watermark_values(isolated_profile_lease_factory, tmp_path):
    """CONTROLLED component row check; account/source anchors remain separately unverified."""
    db_path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = DailyNavSnapshotStore(db_path, profile_lease=lease)
    store.store_snapshot(
        "2026-09-30", nav="1000.00", cash="1000.00", market_value="0.00",
        status=STATUS_INDICATIVE, source=SOURCE_PORTFOLIO_VIEW,
        now=datetime(2026, 9, 30, 8, 0, tzinfo=UTC),
    )
    store.update_high_water_mark(
        "paper-uat-1", "1000.00", now=datetime(2026, 9, 30, 8, 1, tzinfo=UTC),
    )
    cold_root = tmp_path.parent / f"{tmp_path.name}-nav-cold"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    with lease.snapshot_barrier() as cut:
        source_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="paper-uat-1",
        )
        shutil.copy2(db_path, cold_path)
        root_identity = store._profile_backup_v8_root_identity(lease)

    cold_row = DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert cold_row == source_row
    sidecar = Path(str(cold_path) + "-wal")
    sidecar.write_bytes(b"untracked wal sidecar")
    with pytest.raises(DailyNavSnapshotError, match="PROFILE_BACKUP_NAV_SIDECAR_UNVERIFIED"):
        DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )
    sidecar.unlink()
    assert source_row["owner_id"] == "DailyNavSnapshotStore"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]

    tampered_root = cold_root / "tampered"
    tampered_root.mkdir()
    tampered = tampered_root / "paper-risk.sqlite3"
    shutil.copy2(cold_path, tampered)
    with sqlite3.connect(tampered) as db:
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("UPDATE daily_nav_snapshot SET nav='1001.00'")
    assert not any(Path(str(tampered) + suffix).exists()
                   for suffix in ("-journal", "-wal", "-shm"))
    tampered_row = DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=tampered,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert tampered_row["head_sha256"] != source_row["head_sha256"]


def test_nav_semantic_projection_matches_immutable_copy(
    isolated_profile_lease_factory, tmp_path,
):
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = DailyNavSnapshotStore(path, profile_lease=lease)
    store.store_snapshot(
        "2026-09-30", nav="1000.00", cash="850.00", market_value="150.00",
        status=STATUS_INDICATIVE, source=SOURCE_PORTFOLIO_VIEW,
        now=datetime(2026, 9, 30, 8, 0, tzinfo=UTC),
    )
    store.update_high_water_mark(
        "paper-uat-1", "1000.00", now=datetime(2026, 9, 30, 8, 1, tzinfo=UTC),
    )
    cold_root = tmp_path.parent / f"{tmp_path.name}-nav-semantic-projection"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with lease.snapshot_barrier() as cut:
        source = store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        shutil.copy2(path, cold_path)
        root_identity = store._profile_backup_v8_root_identity(lease)

    cold = DailyNavSnapshotStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=MappingProxyType(root_identity),
        profile_lease_generation=cut.generation,
    )
    assert source == cold
    payload = source["semantic_payload"]
    assert len(payload["daily_nav_snapshot"]) == 1
    assert len(payload["high_water_mark"]) == 1
    assert payload["daily_nav_snapshot"][0]["nav"] == "1000.00"


def test_nav_owner_proves_shared_namespace_absence_from_v8_schema2(
    isolated_profile_lease_factory, tmp_path,
):
    from contextlib import closing
    from aq_next.execution.risk_policy_store import RiskPolicyStore

    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = DailyNavSnapshotStore(path, profile_lease=lease)
    policy = RiskPolicyStore(path, profile_lease=lease)
    policy._ensure_schema_initialized()
    cold_root = tmp_path / "cold-shared-nav-absent"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"

    with lease.snapshot_barrier() as cut:
        source_projection = store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id="paper-uat-1",
            target_snapshot_cut=cut,
        )
        source_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="paper-uat-1",
        )
        root_identity = store._profile_backup_v8_root_identity(lease)
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as source:
            with closing(sqlite3.connect(cold_path)) as target:
                source.backup(target)

    cold_projection = DailyNavSnapshotStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    cold_row = DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="paper-uat-1",
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    assert source_projection == cold_projection
    assert source_row == cold_row == source_projection["owner_row"]
    assert source_projection["disposition"] == "NOT_INITIALIZED"
    assert source_projection["absence_kind"] == "SHARED_NAMESPACE_ABSENT"
    assert source_row["owned_paths"] == ["paper-risk.sqlite3"]
    witness = source_projection["semantic_payload"]["namespace_witness"]
    assert witness["validator_id"] == "SQLiteOwnerSchema/2"
    assert witness["owner_namespace_states"]["RiskPolicyStore"] == "PRESENT"
    assert witness["owner_namespace_states"]["DailyNavSnapshotStore"] == (
        "SHARED_NAMESPACE_ABSENT"
    )
    assert len(witness["schema_validation_sha256"]) == 64


def test_v8_owner_row_rejects_other_account_high_water_mark(
    isolated_profile_lease_factory, tmp_path,
):
    db_path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = DailyNavSnapshotStore(db_path, profile_lease=lease)
    store.store_snapshot(
        "2026-09-30", nav="1000.00", cash="1000.00", market_value="0.00",
        status=STATUS_INDICATIVE, source=SOURCE_PORTFOLIO_VIEW,
        now=datetime(2026, 9, 30, 8, 0, tzinfo=UTC),
    )
    store.update_high_water_mark(
        "paper-uat-1", "1000.00", now=datetime(2026, 9, 30, 8, 1, tzinfo=UTC),
    )
    store.update_high_water_mark(
        "paper-uat-2", "1200.00", now=datetime(2026, 9, 30, 8, 2, tzinfo=UTC),
    )
    cold_root = tmp_path / "cold-copy"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    shutil.copy2(db_path, cold_path)
    with lease.snapshot_barrier() as cut:
        with pytest.raises(DailyNavSnapshotError, match="PROFILE_BACKUP_NAV_ACCOUNT_MISMATCH"):
            store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="paper-uat-1",
            )
        root_identity = store._profile_backup_v8_root_identity(lease)
    with pytest.raises(DailyNavSnapshotError, match="PROFILE_BACKUP_NAV_ACCOUNT_MISMATCH"):
        DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="paper-uat-1",
            source_root_identity=root_identity,
            profile_lease_generation=cut.generation,
        )


# --- 1. DDL 与建表 -----------------------------------------------------------


def test_schema_matches_plan_ddl(isolated_profile_lease_factory, tmp_path) -> None:
    """表结构逐字对齐 PLAN DDL：列名/类型/主键/CHECK。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(
        db_path, profile_lease=isolated_profile_lease_factory(db_path.parent)
    )
    assert not db_path.exists(), "construction must not create profile storage"
    store.store_snapshot(
        "2026-09-29", nav="", cash="", market_value="",
        status=STATUS_INCOMPLETE, now=_clock("2026-09-29"),
    )
    with sqlite3.connect(db_path) as db:
        columns = db.execute("PRAGMA table_info(daily_nav_snapshot)").fetchall()
    names = [row[1] for row in columns]
    types = [row[2] for row in columns]
    pk = [row[1] for row in columns if row[5]]
    notnull = {row[1] for row in columns if row[3]}
    assert names == [
        "trading_day", "nav", "cash", "market_value", "status",
        "marks_digest", "source", "created_at", "observation",
    ]
    assert types == ["TEXT"] * 9
    assert pk == ["trading_day"]
    # PLAN DDL：nav/cash/market_value/status/source/created_at 为 NOT NULL；
    # trading_day 仅 PRIMARY KEY（rowid 表主键列不自动带 NOT NULL），逐字对齐。
    assert notnull == {"nav", "cash", "market_value", "status", "source", "created_at"}
    with sqlite3.connect(db_path) as db:
        sql = db.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='daily_nav_snapshot'"
        ).fetchone()[0]
    assert "CHECK (status IN ('INDICATIVE','INCOMPLETE','UNAVAILABLE'))" in sql
    assert "DEFAULT 'PORTFOLIO_VIEW'" in sql


# --- 2. 幂等：同日重复落盘保留首行 --------------------------------------------


def test_store_snapshot_idempotent_same_day_keeps_first(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    first = store.store_snapshot(
        "2026-09-29", nav="100050.00", cash="40000.00", market_value="60050.00",
        status=STATUS_INDICATIVE, marks_digest="digest-1",
        now=_clock("2026-09-29"),
    )
    assert first is not None and first["nav"] == "100050.00"
    # 同日第二次（数值不同）→ 保留首个，不覆盖
    second = store.store_snapshot(
        "2026-09-29", nav="999999.99", cash="1.00", market_value="999998.99",
        status=STATUS_INDICATIVE, marks_digest="digest-2",
        now=_clock("2026-09-29", 17),
    )
    assert second is not None
    assert second["nav"] == "100050.00"
    assert second["marks_digest"] == "digest-1"
    assert second["created_at"] == first["created_at"]
    row = _snapshot_row(db_path, "2026-09-29")
    assert row is not None and row[1] == "100050.00" and row[5] == "digest-1"


# --- 3. UNAVAILABLE 不落行（两态裁定 7：未初始化不伪造基准） --------------------


def test_unavailable_portfolio_writes_no_row(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    result = store.capture_from_portfolio_view(
        "2026-09-29", _portfolio(STATUS_UNAVAILABLE, None, None, None),
        now=_clock("2026-09-29"),
    )
    assert result is None
    # 直接以 UNAVAILABLE 状态调用写入入口同样不落
    assert store.store_snapshot(
        "2026-09-29", nav="0.00", cash="0.00", market_value="0.00",
        status=STATUS_UNAVAILABLE, now=_clock("2026-09-29"),
    ) is None
    with sqlite3.connect(db_path) as db:
        count = db.execute("SELECT COUNT(*) FROM daily_nav_snapshot").fetchone()[0]
    assert count == 0


# --- 4. 空仓账户照常落 INDICATIVE（净值=现金，有效估值） ------------------------


def test_all_cash_account_still_records_indicative_snapshot(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    result = store.capture_from_portfolio_view(
        "2026-09-29",
        _portfolio(STATUS_INDICATIVE, "100000.00", "100000.00", "0.00"),
        now=_clock("2026-09-29"),
    )
    assert result is not None
    assert result["status"] == STATUS_INDICATIVE
    assert result["nav"] == "100000.00"
    assert result["cash"] == "100000.00"
    assert result["market_value"] == "0.00"
    row = _snapshot_row(db_path, "2026-09-29")
    assert row is not None and row[4] == "INDICATIVE"


# --- 5. INCOMPLETE：缺行情的持仓账户落行但不带金额（不伪造估值） -----------------


def test_incomplete_capture_omits_amounts(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    result = store.capture_from_portfolio_view(
        "2026-09-29", _portfolio(STATUS_INCOMPLETE, None, None, None),
        now=_clock("2026-09-29"),
    )
    assert result is not None and result["status"] == STATUS_INCOMPLETE
    assert result["nav"] == "" and result["cash"] == "" and result["market_value"] == ""
    # daily_pnl 对 INCOMPLETE 基准判缺失（fail-closed 同向）
    assert daily_pnl("123.45", result) is PNL_MISSING_BASELINE


# --- 6. 上一交易日回溯：跨周末/假期，用注入日历（非自然日减一） -------------------


def test_read_prior_trading_day_skips_weekend_and_holiday(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar()
    # 周五 09-25 是假期：周一 09-28 的上一交易日 = 周四 09-24（跳过周五假期+周末）
    store.store_snapshot(
        "2026-09-24", nav="99000.00", cash="39000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-24"),
    )
    store.store_snapshot(
        "2026-09-23", nav="98000.00", cash="38000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-23"),
    )
    prior = store.read_prior_trading_day("acct", "2026-09-28", calendar)
    assert prior is not None and prior["trading_day"] == "2026-09-24"
    assert prior["nav"] == "99000.00"
    # 普通隔日：09-29 的上一交易日 = 09-28（落了快照才有）
    store.store_snapshot(
        "2026-09-28", nav="100000.00", cash="40000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-28"),
    )
    prior = store.read_prior_trading_day("acct", "2026-09-29", calendar)
    assert prior is not None and prior["trading_day"] == "2026-09-28"


def test_read_prior_trading_day_skips_non_trading_saturday(isolated_profile_lease_factory, tmp_path) -> None:
    """周六落行只可能是脏数据，回溯窗口不读取；周一的基准=上一周五。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar()
    store.store_snapshot(
        "2026-09-18", nav="97000.00", cash="37000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-18"),
    )
    prior = store.read_prior_trading_day("acct", "2026-09-21", calendar)
    assert prior is not None and prior["trading_day"] == "2026-09-18"


def test_read_prior_trading_day_spans_national_day_closure(isolated_profile_lease_factory, tmp_path) -> None:
    """国庆闭市：10-08 的上一交易日 = 09-30（跨 7 个自然日）。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar()
    store.store_snapshot(
        "2026-09-30", nav="101000.00", cash="41000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-30"),
    )
    prior = store.read_prior_trading_day("acct", "2026-10-08", calendar)
    assert prior is not None and prior["trading_day"] == "2026-09-30"


def test_read_prior_trading_day_missing_returns_none(isolated_profile_lease_factory, tmp_path) -> None:
    """上一交易日有交易但无快照 → None（基准缺失，调用方 fail-closed）。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar()
    assert store.read_prior_trading_day("acct", "2026-09-28", calendar) is None
    # 覆盖范围之外（calendar 起点 09-14 之前）→ None，不猜
    assert store.read_prior_trading_day("acct", "2026-09-14", calendar) is None


def test_read_prior_trading_day_prior_not_indicative_is_still_returned(isolated_profile_lease_factory, tmp_path) -> None:
    """回溯返回上一交易日的行本身（含 INCOMPLETE）；缺失判定由 daily_pnl 承担。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar()
    store.store_snapshot(
        "2026-09-24", nav="", cash="", market_value="",
        status=STATUS_INCOMPLETE, source=SOURCE_RECOVERY_DERIVED,
        now=_clock("2026-09-24"),
    )
    prior = store.read_prior_trading_day("acct", "2026-09-28", calendar)
    assert prior is not None
    assert prior["status"] == STATUS_INCOMPLETE
    assert daily_pnl("105000.00", prior) is PNL_MISSING_BASELINE


# --- 7. daily_pnl 纯函数 ------------------------------------------------------


def test_daily_pnl_basic_and_missing_baseline() -> None:
    prior = {"status": "INDICATIVE", "nav": "100000.00"}
    assert daily_pnl("100050.00", prior) == Decimal("50.00")
    assert daily_pnl("99950.00", prior) == Decimal("-50.00")
    assert daily_pnl("100050.123", prior) == Decimal("50.12")  # 量化到分（50.123→50.12）
    assert daily_pnl("100000.00", None) is PNL_MISSING_BASELINE
    assert daily_pnl("100000.00", {"status": "INCOMPLETE", "nav": "1.00"}) is PNL_MISSING_BASELINE
    assert daily_pnl("100000.00", {"status": "UNAVAILABLE", "nav": "1.00"}) is PNL_MISSING_BASELINE
    assert daily_pnl("100000.00", {"status": "INDICATIVE", "nav": "bogus"}) is PNL_MISSING_BASELINE
    # 不得用初始本金冒充昨日净值：传 None 基准只能缺失，绝不算出 0
    assert daily_pnl("100000.00", None) is not Decimal("0.00")


def test_daily_pnl_empty_portfolio_baseline(tmp_path) -> None:
    """空仓日落的快照（净值=现金）也可作有效基准参与盈亏。"""
    prior = {"status": "INDICATIVE", "nav": "100000.00", "cash": "100000.00",
             "market_value": "0.00"}
    assert daily_pnl("100000.00", prior) == Decimal("0.00")


# --- 8. 启动回填：缺快照历史日 → INCOMPLETE + 缺口登记 -------------------------


def test_backfill_missing_days_marks_incomplete_and_gaps(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    # 小窗口日历：09-22/23/24/28 为交易日，today=09-29（09-29 当日不回填）
    calendar = _calendar(days=("2026-09-22", "2026-09-23", "2026-09-24", "2026-09-28", "2026-09-29"))
    # 已有 09-23 快照；09-22/24/28 缺快照（已过结算时点）
    store.store_snapshot(
        "2026-09-23", nav="98000.00", cash="38000.00", market_value="60000.00",
        status=STATUS_INDICATIVE, now=_clock("2026-09-23"),
    )
    filled = store.backfill_missing_days(
        calendar, today="2026-09-29", now=_clock("2026-09-29", 9),
    )
    assert filled == ["2026-09-22", "2026-09-24", "2026-09-28"]
    for day in filled:
        row = _snapshot_row(db_path, day)
        assert row is not None
        assert row[4] == STATUS_INCOMPLETE
        assert row[6] == SOURCE_RECOVERY_DERIVED
        assert row[1] == "" and row[2] == "" and row[3] == ""  # 无派生值不带金额
    # 幂等：再次回填不重复
    assert store.backfill_missing_days(
        calendar, today="2026-09-29", now=_clock("2026-09-29", 10),
    ) == []
    gaps = store.recovery_gaps()
    assert [g["trading_day"] for g in gaps] == ["2026-09-22", "2026-09-24", "2026-09-28"]
    assert all(g["reason"] == "MISSING_SNAPSHOT_BACKFILLED" for g in gaps)


def test_backfill_missing_days_with_ledger_derived_amounts(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    calendar = _calendar(days=("2026-09-22", "2026-09-23", "2026-09-24", "2026-09-28", "2026-09-29"))
    filled = store.backfill_missing_days(
        calendar, today="2026-09-29",
        derived={"2026-09-28": ("100000.00", "40000.00", "60000.00")},
        now=_clock("2026-09-29", 9),
    )
    assert filled == ["2026-09-22", "2026-09-23", "2026-09-24", "2026-09-28"]
    row = _snapshot_row(db_path, "2026-09-28")
    assert row is not None and row[1] == "100000.00"
    assert row[4] == STATUS_INCOMPLETE  # 派生值也标 INCOMPLETE：R11/R12 明示缺口
    plain = _snapshot_row(db_path, "2026-09-22")
    assert plain is not None and plain[1] == ""  # 无派生值不带金额


# --- 9. R12 high_water_mark：持久化、只升不降、重启续算 -------------------------


def test_high_water_mark_persists_across_restart(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    assert store.read_high_water_mark("acct") is None
    assert store.update_high_water_mark("acct", "100000.00", now=_clock("2026-09-28")) == "100000.00"
    assert store.update_high_water_mark("acct", "105500.55", now=_clock("2026-09-29")) == "105500.55"
    # 回撤不降锚
    assert store.update_high_water_mark("acct", "99000.00", now=_clock("2026-09-30")) == "105500.55"
    # 重启：新实例同库读回原点续算
    reopened = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    assert reopened.read_high_water_mark("acct") == "105500.55"


def test_high_water_mark_initial_covers_initial_cash(isolated_profile_lease_factory, tmp_path) -> None:
    """首次立锚含初始净值（账户 100000 初始本金立锚，而非 0）。"""
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    assert store.update_high_water_mark("acct", "100000.00") == "100000.00"


# --- 10. 输入纪律：非法状态/来源/金额/日期 -------------------------------------


def test_invalid_inputs_are_rejected(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    with pytest.raises(DailyNavSnapshotError):
        store.store_snapshot(
            "2026-09-29", nav="1.00", cash="1.00", market_value="1.00",
            status="BOGUS", now=_clock("2026-09-29"),
        )
    with pytest.raises(DailyNavSnapshotError):
        store.store_snapshot(
            "2026-09-29", nav="abc", cash="1.00", market_value="1.00",
            status=STATUS_INDICATIVE, now=_clock("2026-09-29"),
        )
    with pytest.raises(DailyNavSnapshotError):
        store.store_snapshot(
            "2026-09-29", nav="1.00", cash="1.00", market_value="1.00",
            status=STATUS_INDICATIVE, source="NOT_A_SOURCE", now=_clock("2026-09-29"),
        )
    with pytest.raises(DailyNavSnapshotError):
        store.store_snapshot(
            "not-a-day", nav="1.00", cash="1.00", market_value="1.00",
            status=STATUS_INDICATIVE, now=_clock("2026-09-29"),
        )
    with pytest.raises(DailyNavSnapshotError):
        store.capture_from_portfolio_view("2026-09-29", {"status": "WEIRD"})


def test_times_are_iso8601_utc(isolated_profile_lease_factory, tmp_path) -> None:
    db_path = tmp_path / "paper-risk.sqlite3"
    store = DailyNavSnapshotStore(db_path, profile_lease=isolated_profile_lease_factory((db_path).parent))
    result = store.store_snapshot(
        "2026-09-29", nav="1.00", cash="1.00", market_value="0.00",
        status=STATUS_INDICATIVE, source=SOURCE_PORTFOLIO_VIEW,
        now=datetime(2026, 9, 29, 8, 30, tzinfo=UTC),
    )
    assert result is not None
    assert result["created_at"] == "2026-09-29T08:30:00+00:00"


def test_v8_owner_row_proves_file_absence_and_rejects_sidecars(
    isolated_profile_lease_factory, tmp_path: Path,
):
    path = tmp_path / "paper-risk.sqlite3"
    lease = isolated_profile_lease_factory(tmp_path)
    store = DailyNavSnapshotStore(path, profile_lease=lease)
    expected_account_id = "paper-uat-1"
    cold_root = tmp_path / "cold-absent-nav"
    cold_root.mkdir()
    cold_path = cold_root / "paper-risk.sqlite3"
    assert not path.exists()
    with lease.snapshot_barrier() as cut:
        source_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=expected_account_id,
        )
        root_identity = store._profile_backup_v8_root_identity(lease)
    cold_row = DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id=expected_account_id,
        source_root_identity=root_identity,
        profile_lease_generation=cut.generation,
    )
    record = {
        "schema_id": "DailyNavSnapshotStore.semantic-nav/1",
        "owner_id": "DailyNavSnapshotStore",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "paper-risk.sqlite3",
        "account_id": expected_account_id,
        "source_root_identity": root_identity,
        "profile_lease_generation": cut.generation,
    }
    expected_row = {
        "owner_id": "DailyNavSnapshotStore",
        "schema_id": "DailyNavSnapshotStore.semantic-nav/1",
        "schema_version": 1,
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
                with pytest.raises(DailyNavSnapshotError):
                    store.capture_profile_backup_v8_cut_owner_row(
                        snapshot_cut=sidecar_cut, expected_account_id=expected_account_id,
                    )
        finally:
            source_sidecar.unlink(missing_ok=True)
        cold_sidecar = Path(str(cold_path) + suffix)
        cold_sidecar.write_bytes(b"sidecar-only")
        try:
            with pytest.raises(DailyNavSnapshotError):
                DailyNavSnapshotStore.recompute_profile_backup_v8_cut_owner_row(
                    cold_owned_path=cold_path,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=cut.generation,
                )
        finally:
            cold_sidecar.unlink(missing_ok=True)
