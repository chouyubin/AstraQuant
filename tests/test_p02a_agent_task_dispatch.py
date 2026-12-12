from __future__ import annotations

import json
from threading import Event
from time import monotonic

import pytest

from aq_next.agent_task_dispatch import (
    AgentTaskDispatchCenter,
    assert_subagent_read_only_result,
    classify_route_mode,
    run_quant_team_pipeline,
    run_v2_team_stages,
    v2_research_roles,
)


def test_wave_b_recover_archived_card_before_final_commit(tmp_path):
    from aq_next.execution_card import archive_execution_card, build_execution_card

    task_id = "DISP-12345678"
    card = build_execution_card(symbol="600519.SH", direction="WATCH", task_id=task_id)
    paths = archive_execution_card(tmp_path, card)
    path = tmp_path / "workspace" / "dispatch_tasks.json"
    ref = {"symbol": card["symbol"], "card_id": card["card_id"], "disagreements": []}
    path.write_text(json.dumps([dict(task_id=task_id, stage="publishing", status="RUNNING",
                                     result=None, publication=[ref])]), encoding="utf-8")
    before = path.read_bytes()
    center = AgentTaskDispatchCenter(tmp_path)
    try:
        assert path.read_bytes() == before
        center.recover_interrupted()
        row = center.get_task(task_id)
        assert row["status"] == "FAILED" and row["result"]["weixin_brief"]
        assert row["result"]["execution_cards"][0]["paths"]["html"] == str(paths["html"])
    finally:
        center.close()


@pytest.mark.parametrize("publish_wins", [False, True])
def test_cancel_and_card_publication_have_one_winner(tmp_path, monkeypatch, publish_wins):
    from aq_next import execution_card
    from test_w2a_strategy_presets_and_pipeline import _bars, _quote

    symbols = ["600519.SH", "600000.SH"]
    previous = execution_card.build_execution_card(symbol=symbols[0], direction="WATCH")
    old_path = execution_card.archive_execution_card(tmp_path, previous)["latest_json"]
    original = old_path.read_bytes()
    paused, resume = Event(), Event()
    function = "archive_execution_card" if publish_wins else "build_execution_card"
    underlying = getattr(execution_card, function)

    def pause(*args, **kwargs):
        paused.set()
        assert resume.wait(5)
        return underlying(*args, **kwargs)

    monkeypatch.setattr(execution_card, function, pause)

    def run(task, cancel, report):
        return run_quant_team_pipeline(
            tmp_path, symbols=symbols, goal="逐票研究", quote_fetcher=_quote, bars_fetcher=lambda _: _bars(),
            task_id=task["task_id"], cancel_event=cancel, report_progress=report,
            begin_publish=lambda refs: report("publishing", 90, publication=refs),
        )

    center = AgentTaskDispatchCenter(tmp_path)
    try:
        task_id = center.submit_task(goal="逐票研究", symbols=symbols, runner=run)["task_id"]
        assert paused.wait(5)
        state = center.cancel_task(task_id)
        assert state["changed"] is not publish_wins
        if publish_wins:
            assert (state["status"], state["stage"]) == ("RUNNING", "publishing")
        else:
            assert state["status"] == "CANCELLED"
        resume.set()
        terminal = center.wait_task(task_id)
    finally:
        resume.set()
        center.close()
    if publish_wins:
        assert terminal["status"] == "COMPLETED" and terminal["research_status"] == "FAILED"
        assert len(terminal["result"]["execution_cards"]) == len(terminal["result"]["memory"]) == 2
        assert old_path.read_bytes() != original
    else:
        assert terminal["status"] == "CANCELLED" and old_path.read_bytes() == original
        assert len(list((tmp_path / "workspace").rglob("*_latest_card.json"))) == 1
        assert not list((tmp_path / "workspace").rglob("CARD-*.md"))


def test_shutdown_waits_for_timed_out_dispatch_call(tmp_path):
    from aq_next.sandbox_agent_runtime import _bounded

    started, release = Event(), Event()

    def blocked():
        started.set()
        release.wait(5)

    center = AgentTaskDispatchCenter(tmp_path)
    try:
        task = center.submit_task(goal="研究", runner=lambda *_: _bounded(blocked, monotonic() + 0.25))
        assert started.wait(2)
        assert center.wait_task(task["task_id"])["status"] == "FAILED"
        assert center.shutdown(wait=False) is False
    finally:
        release.set()
        center.close()


@pytest.mark.parametrize(("message", "expected"), [
    ("查贵州茅台的最新行情", "fast_tool"),
    ("我的持仓和可用余额", "fast_tool"),
    ("查看自选、记忆和提醒", "fast_tool"),
    ("Show my cash balance", "fast_tool"),
    ("深度研究自选股", "dispatched_team"),
    ("多角色分析当前持仓", "dispatched_team"),
    ("按估值筛选股票并生成执行卡", "dispatched_team"),
    ("盘后复盘我的余额和行情", "dispatched_team"),
])
def test_route_mode(message, expected):
    assert classify_route_mode(message) == expected


def test_v2_roles():
    roles = v2_research_roles()
    assert tuple(role["role_id"] for role in roles) == (
        "evidence_service", "market_analyst", "fundamental_analyst",
        "news_announcement_analyst", "counter_reviewer", "synthesizer",
    )
    assert all(role["read_only"] for role in roles)
    roles[0]["role_id"] = "changed"
    assert v2_research_roles()[0]["role_id"] == "evidence_service"


def test_async_progress_and_cold_reopen(tmp_path):
    center = AgentTaskDispatchCenter(tmp_path)
    reported = Event()
    release = Event()

    def runner(task, cancel, report):
        assert task["status"] == "RUNNING"
        task["symbols"].append("mutated")
        report("market_analyst", 40)
        reported.set()
        assert release.wait(5)
        return {"evidence": ["public quote"]}

    try:
        queued = center.submit_task(goal="研究贵州茅台", symbols=["600519.SH"], runner=runner)
        task_id = queued["task_id"]
        assert queued["status"] == "QUEUED"
        assert len(task_id) == 13 and task_id.startswith("DISP-")
        assert reported.wait(5)
        progress = center.wait_task(task_id, timeout=0)
        assert (progress["status"], progress["stage"], progress["progress"]) == ("RUNNING", "market_analyst", 40)
        assert progress["symbols"] == ["600519.SH"]
        assert '"progress": 40' in (tmp_path / "workspace" / "dispatch_tasks.json").read_text(encoding="utf-8")
        release.set()
        completed = center.wait_task(task_id)
        assert completed["status"] == "COMPLETED"
        assert completed["progress"] == 100
        assert completed["result"] == {"evidence": ["public quote"]}
    finally:
        release.set()
        center.close()

    reopened = AgentTaskDispatchCenter(tmp_path)
    try:
        assert reopened.get_task(task_id) == completed
        assert reopened.list_tasks(status="COMPLETED") == [completed]
    finally:
        reopened.close()


def test_batch3_completed_dispatch_reports_card(tmp_path):
    from aq_next.agent_task_dispatch import close_dispatch_center, dispatch_progress_reply, shared_dispatch_center

    center = shared_dispatch_center(tmp_path)
    try:
        task = center.submit_task(goal="研判", symbols=["600519.SH"], runner=lambda *_: {
            "weixin_brief": "已完成研判", "execution_cards": [{"card": {"card_id": "CARD-1"}}]})
        center.wait_task(task["task_id"])
        reply = dispatch_progress_reply(tmp_path, task["task_id"])
        assert all(value in reply["summary"] for value in ("COMPLETED", "100%", "已完成研判", "CARD-1"))
    finally:
        close_dispatch_center(tmp_path)


def test_cancel_running_and_queued(tmp_path):
    center = AgentTaskDispatchCenter(tmp_path, max_workers=1)
    started = Event()
    release = Event()
    cancelled = Event()
    queued_started = Event()

    def runner(task, cancel, report):
        started.set()
        assert release.wait(5)
        assert cancel.is_set()
        report("late", 99)
        cancelled.set()
        return {"opinion": "late"}

    try:
        running_id = center.submit_task(goal="研究", runner=runner)["task_id"]
        assert started.wait(5)
        queued_id = center.submit_task(goal="复盘", runner=lambda *_: queued_started.set())["task_id"]
        assert center.get_task(queued_id)["status"] == "QUEUED"
        for task_id in (queued_id, running_id):
            assert center.cancel_task(task_id)["status"] == "CANCELLED"
            assert center.wait_task(task_id, timeout=0)["status"] == "CANCELLED"
        release.set()
        assert cancelled.wait(5)
        drained = center.submit_task(goal="后续研究", runner=lambda *_: {"opinion": "done"})
        assert center.wait_task(drained["task_id"])["status"] == "COMPLETED"
        assert not queued_started.is_set()
        cancelled_task = center.get_task(running_id)
        assert (cancelled_task["status"], cancelled_task["result"], cancelled_task["progress"]) == ("CANCELLED", None, 0)
    finally:
        release.set()
        center.close()


@pytest.mark.parametrize("payload", [
    {"order_submitted": False},
    {"write_receipts": ["TASK-12345678"]},
    {"evidence": [{"ledger_written": True}]},
    {"broker_enabled": True},
    {"live_enabled": True},
    {"recommendation": {"direct_execute": "true"}},
    {"action": "order_submitted"},
])
def test_subagent_write_markers_are_rejected(payload):
    with pytest.raises(ValueError, match="^SUBAGENT_WRITE_FORBIDDEN$"):
        assert_subagent_read_only_result(payload)


def test_dispatch_rejects_unsafe_result_and_team_degrades(tmp_path):
    center = AgentTaskDispatchCenter(tmp_path)
    try:
        rejected = center.submit_task(goal="研究", runner=lambda *_: {"direct_execute": True}, sync=True)
        assert (rejected["status"], rejected["error"], rejected["result"]) == (
            "FAILED", "SUBAGENT_WRITE_FORBIDDEN", None,
        )
        assert center.get_task(rejected["task_id"]) == rejected
    finally:
        center.close()

    roles = [role["role_id"] for role in v2_research_roles()]
    seen = []

    def role_runner(context, cancel):
        role = context["role_id"]
        seen.append(role)
        if role == "fundamental_analyst":
            raise RuntimeError("upstream unavailable")
        if role == "news_announcement_analyst":
            cancel.wait(5)
        if role == "market_analyst":
            assert list(context["role_results"]) == ["evidence_service"]
        if role == "synthesizer":
            assert context["missing_roles"] == ["fundamental_analyst", "news_announcement_analyst"]
        return {"opinion": role, "live_enabled": False}

    progress = []
    team = run_v2_team_stages(
        symbols=["600519.SH"], goal="研究", role_runners=dict.fromkeys(roles, role_runner),
        cancel_event=Event(), report_progress=lambda stage, count: progress.append((stage, count)),
        role_timeout_seconds=0.25,
    )
    assert seen == [stage for stage, _ in progress] == roles
    assert team["missing_roles"] == ["fundamental_analyst", "news_announcement_analyst"]
    assert team["role_errors"] == {"fundamental_analyst": "RuntimeError", "news_announcement_analyst": "TimeoutError"}
    assert set(team["role_results"]) == set(roles) - set(team["missing_roles"])


def test_retains_latest_100_tasks(tmp_path):
    center = AgentTaskDispatchCenter(tmp_path)
    try:
        ids = [center.submit_task(goal="研究", runner=lambda *_: {}, sync=True)["task_id"] for _ in range(101)]
        expected = list(reversed(ids[1:]))
        assert [row["task_id"] for row in center.list_tasks(limit=101)] == expected
    finally:
        center.close()
    reopened = AgentTaskDispatchCenter(tmp_path)
    try:
        assert [row["task_id"] for row in reopened.list_tasks(limit=101)] == expected
    finally:
        reopened.close()


def test_team_cancellation_stops_later_roles():
    cancel = Event()
    progress = []

    def first_role(context, role_cancel):
        cancel.set()
        assert role_cancel.wait(5)
        return {"evidence": "discarded"}

    team = run_v2_team_stages(
        symbols=[], goal="研究", role_runners={"evidence_service": first_role}, cancel_event=cancel,
        report_progress=lambda stage, _: progress.append(stage),
    )
    assert progress == ["evidence_service"]
    assert team["cancelled"] and not team["role_results"]
    entry, = team["role_trace"]
    assert entry["role_id"] == "evidence_service" and entry["status"] == "CANCELLED"
