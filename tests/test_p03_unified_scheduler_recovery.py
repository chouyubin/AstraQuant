"""Offline recovery keeps expired sandbox trading windows closed."""

from datetime import datetime, timedelta
from threading import Event
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.notification_sources import sandbox_notification_events
from aq_next.sandbox_multi_agent import SandboxAutopilotWorker, SandboxMultiAgentStore
from aq_next import sandbox_scheduled_tasks as scheduler


_DAY = datetime(2026, 12, 11, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))
_AFTER_CLOSE = _DAY.replace(hour=16, minute=30)


def _create(team, **fields):
    return scheduler.manage_scheduled_tasks(
        team, {"action": "create", "goal": "观察持仓风险", "run_time": "09:50", **fields},
        now=_DAY - timedelta(hours=1),
    )["task"]


def test_expired_intraday_tiers_only_record_missed_and_keep_ledger_unchanged(tmp_path):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable()
    ledger = sandbox.path.read_bytes()
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    tasks = [_create(team, execution_tier=tier, role_key="watcher", notify_weixin=True) for tier in (1, 3, 4)]
    calls, notices = [], []
    recovered = scheduler.recover_missed_tasks_on_startup(
        team, run_agent=calls.append, now=_AFTER_CLOSE, notify=notices.append,
    )

    assert recovered["marked_missed"] == [task["task_id"] for task in tasks]
    assert recovered["auto_caught_up"] == calls == []
    assert [task["status"] for task in team.status()["scheduled_tasks"]] == ["MISSED"] * 3
    assert [run["status"] for run in notices] == ["MISSED"] * 3
    assert all(run["notify_weixin"] and run["notify_desktop"] for run in notices)
    assert [event["type"] for event in sandbox_notification_events(tmp_path, sandbox.account_id)] == [
        "SANDBOX_TASK_MISSED",
    ] * 3
    scheduler.recover_missed_tasks_on_startup(team, run_agent=calls.append, now=_AFTER_CLOSE, notify=notices.append)
    assert len(notices) == 3
    assert calls == []
    assert sandbox.path.read_bytes() == ledger


@pytest.mark.parametrize("fields", [{"role_key": "reviewer"}, {"auto_catch_up_after_close": True}])
def test_read_only_catch_up_is_claimed_once_on_next_day(tmp_path, fields):
    team = SandboxMultiAgentStore(tmp_path)
    task = _create(team, goal="归纳今日研究记录", run_time="16:00", **fields)
    now = _DAY + timedelta(days=1)
    calls = []

    def run_agent(request):
        calls.append(request)
        assert request["read_only"] is True
        assert scheduler.recover_missed_tasks_on_startup(team, run_agent=run_agent, now=now)["auto_caught_up"] == []
        return {"reply": "已汇总复盘记录"}

    assert task["auto_catch_up_after_close"] is True
    result = scheduler.recover_missed_tasks_on_startup(team, run_agent=run_agent, now=now)
    assert result["auto_caught_up"] == [task["task_id"]]
    reopened = SandboxMultiAgentStore(tmp_path)
    assert scheduler.recover_missed_tasks_on_startup(reopened, run_agent=run_agent, now=now)["auto_caught_up"] == []
    assert len(calls) == 1
    state = reopened.status()
    assert state["scheduled_tasks"][0]["status"] == "ACTIVE"
    missed, completed = state["scheduled_task_runs"]
    assert (missed["status"], completed["status"]) == ("MISSED", "COMPLETED")
    assert missed["scheduled_at"] == completed["scheduled_at"] == _DAY.replace(hour=16, minute=0).isoformat()
    assert completed["tier_outcome"]["read_only"] is True
    assert state["scheduled_cooldowns"] == state["pending_proposals"] == []


@pytest.mark.parametrize("tier", [2, 3, 4])
def test_trading_tiers_force_auto_catch_up_off_on_create_and_update(tmp_path, tier):
    team = SandboxMultiAgentStore(tmp_path)
    trade = _create(team, execution_tier=tier, role_key="reviewer", auto_catch_up_after_close=True)
    reviewer = _create(team, role_key="reviewer")
    updated = scheduler.manage_scheduled_tasks(
        team, {"action": "update", "task_id": reviewer["task_id"], "execution_tier": tier,
               "auto_catch_up_after_close": True}, now=_DAY,
    )["task"]
    assert trade["auto_catch_up_after_close"] is updated["auto_catch_up_after_close"] is False
    assert scheduler.classify_missed_policy({**trade, "auto_catch_up_after_close": True}) == "mark_missed_only"
    calls = []
    result = scheduler.recover_missed_tasks_on_startup(team, run_agent=calls.append, now=_AFTER_CLOSE)
    assert result["marked_missed"] == [trade["task_id"], updated["task_id"]]
    assert result["auto_caught_up"] == calls == []


def test_startup_interrupts_previous_process_claim_and_notifies_once(tmp_path, monkeypatch):
    team = SandboxMultiAgentStore(tmp_path)
    task = _create(team, role_key="watcher", notify_weixin=True)
    _, claimed = scheduler._claim_run(team, task["task_id"], _DAY + timedelta(minutes=14), "scheduled")
    now = _DAY + timedelta(minutes=15)
    calls, notices = [], []
    live = scheduler.recover_missed_tasks_on_startup(team, run_agent=calls.append, now=now, notify=notices.append)
    assert live["interrupted"] == notices == []

    monkeypatch.setattr(scheduler, "_RUN_OWNER", "replacement-process")
    recovered = scheduler.recover_missed_tasks_on_startup(
        team, run_agent=calls.append, now=now, notify=notices.append,
    )
    assert recovered["interrupted"] == [claimed["run_id"]]
    assert recovered["marked_missed"] == [task["task_id"]]
    assert [run["status"] for run in notices] == ["INTERRUPTED", "MISSED"]
    assert all(run["notify_weixin"] for run in notices)
    assert team.status()["scheduled_task_runs"][0]["error_code"] == "SANDBOX_TASK_INTERRUPTED"
    scheduler.recover_missed_tasks_on_startup(team, run_agent=calls.append, now=now, notify=notices.append)
    assert len(notices) == 2
    assert calls == []


def test_interrupted_catch_up_keeps_the_next_regular_slot_available(tmp_path, monkeypatch):
    team = SandboxMultiAgentStore(tmp_path)
    task = _create(team, role_key="reviewer", schedule_kind="daily", run_time="16:00")
    calls = []
    assert scheduler.run_due_scheduled_tasks(team, run_agent=calls.append, now=_AFTER_CLOSE) == []
    _, claimed = scheduler._claim_run(team, task["task_id"], _AFTER_CLOSE, "startup_catch_up")
    monkeypatch.setattr(scheduler, "_RUN_OWNER", "replacement-process")
    recovered = scheduler.recover_missed_tasks_on_startup(team, run_agent=calls.append, now=_AFTER_CLOSE)
    assert recovered["interrupted"] == [claimed["run_id"]]
    assert recovered["auto_caught_up"] == calls == []
    tomorrow = _DAY.replace(hour=16, minute=0) + timedelta(days=1)
    runs = scheduler.run_due_scheduled_tasks(team, run_agent=lambda _: {"reply": "复盘完成"}, now=tomorrow)
    assert [run["status"] for run in runs] == ["COMPLETED"]


@pytest.mark.parametrize("as_list", [False, True])
def test_unified_overview_projects_sandbox_and_paper_snapshots(tmp_path, as_list):
    team = SandboxMultiAgentStore(tmp_path)
    task = _create(team, role_key="reviewer", run_time="16:00")
    saved = team.file_path.read_bytes()
    paper = {"schedule_id": "paper-1", "plan_state": "ACTIVE", "next_run_at": _DAY.isoformat()}
    overview = scheduler.unified_schedule_overview(team, paper_schedule=[paper] if as_list else paper, now=_DAY)

    assert overview["as_of"] == _DAY.isoformat()
    assert overview["schedules"] == [
        {"source": "sandbox", "id": task["task_id"], "name": task["name"], "role_key": "reviewer",
         "status": "ACTIVE", "missed_policy": "safe_auto_catch_up",
         "next_run_at": _DAY.replace(hour=16, minute=0).isoformat()},
        {"source": "paper", "id": "paper-1", "name": "paper-1", "role_key": "researcher",
         "status": "ACTIVE", "missed_policy": "mark_missed_only", "next_run_at": _DAY.isoformat()},
    ]
    assert team.file_path.read_bytes() == saved


def test_worker_rechecks_after_a_polling_gap(tmp_path, monkeypatch):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    task = _create(team, role_key="reviewer", run_time="16:00")
    moment = _DAY
    first_scan, ran = Event(), Event()
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: moment)
    monkeypatch.setattr(scheduler, "_local_time", lambda now: now or moment)

    def recover(*args, **kwargs):
        result = scheduler.recover_missed_tasks_on_startup(*args, **kwargs)
        first_scan.set()
        return result

    def research(_ctx, request):
        assert request["task_id"] == task["task_id"] and request["read_only"] is True
        ran.set()
        return {"reply": "已完成盘后复盘"}

    monkeypatch.setattr("aq_next.sandbox_multi_agent.recover_missed_tasks_on_startup", recover)
    worker = SandboxAutopilotWorker(
        profile_root=tmp_path, account_id=sandbox.account_id,
        context_factory=lambda: (None, None, sandbox, team, []), scheduled_task_runner=research,
    )
    worker.start()
    try:
        assert first_scan.wait(3)
        worker._schedule_recovery_thread.join(3)
        moment = _AFTER_CLOSE
        worker.start()
        assert ran.wait(3)
        worker._schedule_recovery_thread.join(3)
        assert team.status()["scheduled_task_runs"][-1]["status"] == "COMPLETED"
    finally:
        worker.stop()
