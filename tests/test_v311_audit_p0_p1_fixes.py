"""QuantVista v3.1.1 audit regression tests."""

from contextlib import closing
from datetime import datetime, timedelta
from decimal import Decimal
import os
import sqlite3
from threading import Event, Lock
from types import SimpleNamespace
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from aq_next.agent_task_dispatch import (
    drain_owned_dispatch_center,
    run_v2_team_stages,
    shared_dispatch_center,
)
from aq_next import sandbox_scheduled_tasks as schedules
from aq_next.execution_card import build_execution_card
from aq_next.home_conversation import contains_sensitive_home_text
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.paper_account import initialize_account, inspect_initialized_account
from aq_next.paper_resource_close import PaperCloseAdmission
from aq_next.personal_weixin import PersonalWeixin
from aq_next.persistence import preassembly_upgrade as upgrade
from aq_next.persistence.path_guard import PathGuardError
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.quant_toolkit import compute_technical_indicators, screen_candidates
from aq_next.sandbox_agent_tools import build_business_tools
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_intraday_alerts import evaluate_intraday_alerts, manage_intraday_alerts
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.workbench import Workbench


def test_safe_exit_waits_for_cancelled_dispatch_runner(tmp_path, monkeypatch):
    started, second_started, release = Event(), Event(), Event()
    with ProfileLease.acquire(tmp_path) as lease:
        center = shared_dispatch_center(tmp_path, profile_lease=lease)
        bench = object.__new__(Workbench)
        bench.root, bench._profile_lease = tmp_path, lease
        bench._lock, bench._close_workers = Lock(), {}
        bench._close_admission = gate = PaperCloseAdmission()
        bench.personal_weixin = Mock()
        bench.application, bench.validation_session = Mock(), None
        drain = bench._drain_agent_dispatch
        monkeypatch.setattr(bench, "_drain_agent_dispatch", lambda _timeout: drain(0))

        def runner(task, cancel, _progress):
            signal = started if task["goal"] == "研究" else second_started
            signal.set()
            if not release.wait(5):
                raise TimeoutError
            assert cancel.is_set()
            if signal is started:
                (tmp_path / "last-dispatch-write").touch()
            return {}

        task = center.submit_task(goal="研究", runner=runner)
        generation, deadline = gate.begin_generation("f1a-close", 5)
        try:
            assert started.wait(5)
            center.submit_task(goal="复盘", runner=runner)
            assert second_started.wait(5)
            queued_runner = Mock()
            queued = center.submit_task(goal="选股", runner=queued_runner)
            with pytest.raises(RuntimeError, match="AGENT_TASK_DISPATCH_SHUTDOWN_BUSY"):
                bench.close()
            bench.application.close.assert_not_called()
            assert center.get_task(task["task_id"])["status"] == "CANCELLED"
            assert center.get_task(queued["task_id"])["status"] == "CANCELLED"
            busy = bench.drain_workers_bounded(close_generation=generation, deadline=deadline)
            assert busy.state == "BUSY" and busy.reason_code == "PAPER_CLOSE_DEADLINE"
            assert shared_dispatch_center(tmp_path, profile_lease=lease) is center
        finally:
            release.set()
            assert drain_owned_dispatch_center(tmp_path, timeout=5)
        queued_runner.assert_not_called()
        assert bench.drain_workers_bounded(close_generation=generation, deadline=deadline).state == "DRAINED"
        bench.close()
        bench.application.close.assert_called_once()
        assert (tmp_path / "last-dispatch-write").exists()
        assert shared_dispatch_center(tmp_path, profile_lease=lease) is not center
        assert drain_owned_dispatch_center(tmp_path, timeout=5)


def test_dispatch_waits_for_role_thread_after_role_times_out(tmp_path):
    started, release = Event(), Event()
    center = shared_dispatch_center(tmp_path)

    def role(_context, _cancel):
        started.set()
        if not release.wait(5):
            raise TimeoutError
        return {}

    def runner(_task, cancel, report):
        return run_v2_team_stages(
            symbols=[], goal="研究", role_runners={"evidence_service": role},
            cancel_event=cancel, report_progress=report, role_timeout_seconds=0.05,
        )

    try:
        task = center.submit_task(goal="研究", runner=runner)
        assert started.wait(5)
        assert center.wait_task(task["task_id"], timeout=5)["status"] == "COMPLETED"
        assert not drain_owned_dispatch_center(tmp_path, timeout=0)
    finally:
        release.set()
        assert drain_owned_dispatch_center(tmp_path, timeout=5)


def test_backend_sandbox_resume_respects_scheduler_emergency_stop(tmp_path):
    bench = object.__new__(Workbench)
    bench.root = tmp_path
    bench.validation_session = None
    bench._model_settings_store = object()
    bench._sync_local_sandbox_autopilot = Mock()
    scheduler = Mock()
    scheduler.emergency_stop_status.return_value = {"record": {"reason": "test"}}
    bench.application = SimpleNamespace(_scheduler=scheduler)
    store = Mock(account_id="sandbox-default")

    with pytest.raises(LocalSandboxError, match="账户级急停已锁定") as raised:
        bench._execute_local_sandbox("local_sandbox_resume", {}, sandbox_store=store)
    assert raised.value.code == "PAPER_EMERGENCY_STOP_ACTIVE"
    store.resume.assert_not_called()
    bench._sync_local_sandbox_autopilot.assert_not_called()

    scheduler.emergency_stop_status.return_value = {"record": None}
    assert bench._execute_local_sandbox("local_sandbox_resume", {}, sandbox_store=store) is store.resume.return_value
    store.resume.assert_called_once()
    bench._sync_local_sandbox_autopilot.assert_called_once()


@pytest.mark.parametrize(("fields", "error"), [
    ({"trigger_zone": ("11", "9")}, "INVALID_TRIGGER_ZONE"),
    ({"trigger_zone": {"low": "11", "high": "9"}}, "INVALID_TRIGGER_ZONE"),
    ({"trigger_price": "10", "stop_loss_price": "10"}, "INVALID_STOP_LOSS_PRICE"),
    ({"trigger_price": "10", "stop_loss_price": "11"}, "INVALID_STOP_LOSS_PRICE"),
    ({"trailing_take_profit_pct": "0"}, "INVALID_TRAILING_TAKE_PROFIT"),
])
def test_execution_card_price_relationships(fields, error):
    with pytest.raises(ValueError, match=f"^{error}$"):
        build_execution_card(symbol="000001.SZ", direction="BUY", **fields)


def test_execution_card_archive_requires_a_directory_match(tmp_path):
    create = build_business_tools(
        None, None, {"profile_root": tmp_path}, {"message": "生成并归档执行卡"},
    )["build_execution_card"]

    assert create(symbol="609999.SH", direction="WATCH")["error_code"] == "SANDBOX_SYMBOL_INVALID"
    assert create(symbol="999999.SH", direction="WATCH")["error_code"] == "SANDBOX_SYMBOL_INVALID"
    assert not (tmp_path / "workspace").exists()
    assert create(symbol="000001.SZ", direction="WATCH")["ok"] is True


@pytest.mark.parametrize("count", [40, 60, 61])
def test_sixty_day_high_requires_sixty_bars(count):
    bars = [{"high": 12, "low": 9, "close": 10, "volume": 1000} for _ in range(count)]
    bars[0] = {**bars[0], "high": 100}
    indicators = compute_technical_indicators(bars)
    row = {"symbol": "000001.SZ", "is_st": False, "bars": bars}
    screened = screen_candidates([row], {"distance_to_60d_high_min_pct": -100})

    if count < 60:
        assert indicators["high_60d"] is None
        assert indicators["distance_to_60d_high_pct"] is None
        assert not screened["candidates"]
    else:
        expected_high = 100 if count == 60 else 12
        assert indicators["high_60d"] == expected_high
        assert indicators["distance_to_60d_high_pct"] == pytest.approx((10 / expected_high - 1) * 100)
        assert screened["candidates"]


@pytest.mark.skipif(os.name != "nt", reason="Windows current-user DPAPI")
def test_preassembly_upgrade_preserves_workspace_and_committed_wal(tmp_path, monkeypatch):
    root = tmp_path / "data"
    profile = root / "profile"
    profile.mkdir(parents=True)
    for key in ("AQ_NEXT_DATA_DIR", "LOCALAPPDATA", "APPDATA"):
        monkeypatch.setenv(key, str(root))

    # Copy a crash-like SQLite family while the producer keeps the WAL open.
    database_name = "model-budget.sqlite3"
    producer = tmp_path / database_name
    with ProfileLease.acquire(profile) as lease:
        initialize_account(profile, lease, command_key="first", initial_cash="100000.00",
                           precommit_guard=lambda: None)
        account = inspect_initialized_account(profile)
        account_id = account["account"]["account_id"]
        with closing(sqlite3.connect(producer)) as db:
            assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            db.execute("CREATE TABLE budget_grants (account_id TEXT, amount INTEGER)")
            db.execute("INSERT INTO budget_grants VALUES (?, 17)", (account_id,))
            db.commit()
            for suffix in ("", "-wal", "-shm"):
                (profile / (database_name + suffix)).write_bytes((tmp_path / (database_name + suffix)).read_bytes())

        note = profile / "workspace" / "memory" / "f1a.txt"
        note.parent.mkdir(parents=True)
        note.write_text("workspace evidence", encoding="utf-8")
        wal = profile / (database_name + "-wal")
        original_wal = wal.read_bytes()
        prepared = upgrade.capture_preassembly_upgrade(lease, _retry_delays=())
        assert prepared["can_continue"] is True
        assert wal.read_bytes() == original_wal

    profile.rename(root / "original")
    upgrade.restore_preassembly_upgrade(root / "preassembly-upgrade-backups" / prepared["bundle_ref"])
    assert inspect_initialized_account(profile) == account
    assert note.read_text(encoding="utf-8") == "workspace evidence"
    with closing(sqlite3.connect(profile / database_name)) as db:
        assert db.execute("SELECT * FROM budget_grants").fetchall() == [(account_id, 17)]


@pytest.mark.parametrize("name", [
    "unknown.txt",
    "paper.sqlite3-wal",
    "personal-weixin/managed-runtime/" + "a" * 32 + "/openclaw.json.bak.unknown",
])
def test_preassembly_inventory_still_rejects_unknown_paths(tmp_path, name):
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.touch()
    with pytest.raises(upgrade.PreassemblyUpgradeError, match="PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"):
        upgrade._inventory(tmp_path)


def test_preassembly_inventory_rejects_linked_workspace(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    try:
        (profile / "workspace").symlink_to(tmp_path, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"cannot create directory symlink: {exc}")
    with pytest.raises(PathGuardError):
        upgrade._inventory(profile)


_FRIDAY = datetime(2026, 12, 11, 10, tzinfo=ZoneInfo("Asia/Shanghai"))


def test_reschedule_uses_last_task_instead_of_matching_destination_time(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    old = schedules.manage_scheduled_tasks(
        team, {"action": "create", "goal": "尾盘研判", "run_time": "14:30"}, now=_FRIDAY,
    )["task"]
    new = schedules.manage_scheduled_tasks(
        team, {"action": "create", "goal": "早盘研判", "run_time": "09:25"}, now=_FRIDAY,
    )["task"]

    assert schedules.resolve_task_target(team, "改成 14:30")["task_id"] == new["task_id"]
    assert schedules.resolve_task_target(team, "调到 14:30")["task_id"] == new["task_id"]
    assert schedules.resolve_task_target(team, f"{old['task_id']} 改成 09:25")["task_id"] == old["task_id"]
    assert schedules.resolve_task_target(team, "尾盘研判任务改成 09:25")["task_id"] == old["task_id"]

    sandbox = LocalSandboxStore(tmp_path)
    edited = dispatch_sandbox_chat(
        sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
        payload={"message": "改成 14:30"}, allow_network_quotes=False,
    )["task"]
    assert (edited["task_id"], edited["run_time"]) == (new["task_id"], "14:30")
    tasks = {row["task_id"]: row for row in team.status()["scheduled_tasks"]}
    assert tasks[old["task_id"]]["run_time"] == "14:30"
    assert tasks[old["task_id"]]["updated_at"] == old["updated_at"]


def test_create_from_sentence_uses_trading_calendar_and_notification_options(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    result = schedules.manage_scheduled_tasks(
        team, {"action": "create", "sentence": "明天早上给我发股票信息", "notify_desktop": False},
        now=_FRIDAY,
    )
    task = result["task"]
    assert (task["schedule_kind"], task["run_date"], task["run_time"]) == ("once", "2026-12-14", "09:25")
    assert result["next_run_at"] == "2026-12-14T09:25:00+08:00"
    assert task["execution_tier"] == "research_only"
    assert task["notify_weixin"] is True and task["notify_desktop"] is False


def test_negated_cooldown_edit_leaves_task_unchanged(tmp_path):
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    task = schedules.manage_scheduled_tasks(team, {
        "action": "create", "goal": "早盘研判", "run_time": "09:25",
        "execution_tier": "notify_then_auto_cooldown", "cooldown_seconds": 120,
    }, now=_FRIDAY)["task"]
    manage_task = Mock(wraps=lambda payload: schedules.manage_scheduled_tasks(team, payload, now=_FRIDAY))

    dispatch_sandbox_chat(
        sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
        payload={"message": "不要把冷静期改成3分钟"}, allow_network_quotes=False, manage_task=manage_task,
    )
    manage_task.assert_not_called()
    stored, = team.status()["scheduled_tasks"]
    assert stored["cooldown_seconds"] == task["cooldown_seconds"] == 120


@pytest.mark.parametrize(("text", "sensitive"), [
    ("密码: Abc123456", True),
    ("口令：Test1234", True),
    ("密钥=Test1234", True),
    ("私钥: Test1234", True),
    ("令牌：Test1234", True),
    ("怎么修改密码", False),
    ("去设置里填 API Key", False),
])
def test_chinese_credential_assignments_are_filtered(text, sensitive):
    assert contains_sensitive_home_text(text) is sensitive


def test_cancel_all_delivery_fallbacks_cancels_armed_timer(tmp_path, monkeypatch):
    active = set()
    monkeypatch.setattr(schedules, "_ACTIVE_FALLBACK_TIMERS", active)
    callback = Mock()
    monkeypatch.setattr(schedules, "check_scheduled_delivery_fallbacks", callback)
    team = SimpleNamespace(profile_root=tmp_path.resolve())
    run = {"delivery_status": "PENDING",
           "fallback_check_at": (_FRIDAY + timedelta(minutes=15)).isoformat()}
    schedules._arm_delivery_fallback(team, run, _FRIDAY)
    timer, = active

    assert schedules.cancel_all_delivery_fallbacks(profile_root=tmp_path)
    try:
        assert timer.finished.is_set() and not timer.is_alive()
        schedules._arm_delivery_fallback(team, run, _FRIDAY)
        assert not active
        callback.assert_not_called()
    finally:
        schedules.enable_delivery_fallbacks(tmp_path)
        schedules.cancel_all_delivery_fallbacks()


def test_tier_quantity_counts_only_same_symbol_pending_buy_remainder():
    target = "000001.SZ"
    pending = {"state": "PENDING", "side": "BUY", "limit_price": "10",
               "quantity": 2500, "filled_quantity": 1500}
    sizing = {
        "side": "BUY", "symbol": target, "price": "10",
        "sandbox": {"total_equity": "100000", "available_cash": "30000"},
        "task": {"execution_tier": "notify_then_auto_cooldown"},
        "autopilot": {"max_single_order_amount": 20000, "max_position_pct": 25},
        "estimate_fees": lambda *_: {"total": Decimal("5")},
    }
    assert schedules.compute_tier_quantity(
        **sizing, pending_orders=[{**pending, "symbol": "600519.SH"}],
    ) == (2000, [])
    assert schedules.compute_tier_quantity(
        **sizing, pending_orders=[{**pending, "symbol": target}, {**pending, "symbol": "600519.SH"}],
    ) == (1500, [])


def test_stop_take_hit_requires_current_price_and_respects_cooldown(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    symbol = "600519.SH"
    sandbox = Mock()
    sandbox.status.return_value = {"positions": [
        {"symbol": symbol, "last_price": "1379.00", "stop_loss_price": "1380.00"},
    ]}
    manage_intraday_alerts(team, {"action": "create", "kind": "stop_take_hit", "symbol": symbol},
                           now=_FRIDAY)

    assert evaluate_intraday_alerts(
        team, sandbox_store=sandbox, quote_fetcher=lambda _: None, now=_FRIDAY,
    ) == []
    assert evaluate_intraday_alerts(
        team, sandbox_store=sandbox, quote_fetcher=lambda _: {"last_price": 0}, now=_FRIDAY,
    ) == []
    def quote(_):
        return {"last_price": "1379.50"}

    event, = evaluate_intraday_alerts(team, sandbox_store=sandbox, quote_fetcher=quote, now=_FRIDAY)
    assert event["kind"] == "stop_take_hit" and event["trigger_value"] == 1379.5
    assert evaluate_intraday_alerts(
        team, sandbox_store=sandbox, quote_fetcher=quote, now=_FRIDAY + timedelta(seconds=60),
    ) == []


@pytest.mark.parametrize("scenario", ["partial_ack", "full_ack", "active_proposal"])
def test_weixin_fallback_only_delivers_unacknowledged_content(tmp_path, monkeypatch, scenario):
    bridge = PersonalWeixin(tmp_path, None)
    state = {"binding": {"account_id": "demo", "sender_id": "owner"},
             "enabled": True, "notifications_enabled": True, "sandbox_account": "sandbox",
             "messages": {}, "orders": {}, "deliveries": {}, "seen_events": []}
    binding_key = bridge._scheduled_channel(state)["binding_key"]
    run = {
        "run_id": "RUN-1", "task_name": "早报", "delivery_status": "FALLBACK_SENT",
        "fallback_key": "RUN-1:fallback", "fallback_binding_key": binding_key,
        "fallback_delivery_status": "PENDING", "delivery_ready": True, "advisor_brief": True,
        "summary": "消息一【短线精灵】\n已签收候选\n消息二【持仓操作】\n持仓报告",
        "delivery_acknowledged": ["TASKRUN-RUN-1"],
    }
    events = {}
    if scenario == "full_ack":
        run["delivery_acknowledged"].append("TASKRUN-RUN-1-2")
    elif scenario == "active_proposal":
        run.update(delivery_acknowledged=[], summary="待审研判",
                   tier_outcome={"status": "PROPOSAL_STAGED", "proposal": {"proposal_id": "PROP-1"}})
        events["PROP-1"] = {"proposal_id": "PROP-1", "text": "待审研判"}
    team = SimpleNamespace(_lock=Lock(), _load_unlocked=lambda: {"scheduled_task_runs": [run]})
    monkeypatch.setattr(bridge, "_team_store", lambda _: team)
    monkeypatch.setattr(bridge, "_save", Mock())

    queued = bridge._poll(state, lambda: dict(events))["deliveries"]
    if scenario == "full_ack":
        assert queued == []
    elif scenario == "partial_ack":
        delivery, = queued
        assert delivery["id"] == "TASKRUN-RUN-1-2"
        assert "持仓报告" in delivery["text"] and "已签收候选" not in delivery["text"]
    else:
        delivery, = queued
        assert delivery["id"] == "PROP-1" and "回复「确认」" in delivery["text"]
        ticket, = state["orders"].values()
        assert ticket["proposal_id"] == "PROP-1"
        assert bridge._poll(state, lambda: dict(events))["deliveries"] == queued


