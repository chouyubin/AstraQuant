"""P0-1A contracts against existing profile stores and scheduler entry points."""

from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import sqlite3
from zoneinfo import ZoneInfo

import pytest

from aq_next.persistence.knowledge import KnowledgeStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.settings import LLMSettingsStore
from aq_next.sandbox_chat_knowledge import knowledge_command
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks, run_due_scheduled_tasks
from aq_next.strategy_workspace import StrategyWorkspaceError, StrategyWorkspaceStore
from aq_next.unified_memory import (
    ROLE_KEYS,
    assemble_unified_memory,
    ensure_workspace_layout,
    format_unified_memory_section,
    maybe_compact_thread_summary,
    write_workspace_note,
)
from aq_next.workbench import Workbench


ACCOUNT = "sandbox:memory-account"


@pytest.fixture
def workspace(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        yield StrategyWorkspaceStore(tmp_path, profile_lease=lease), lease


def _observation(store, thread_id, text):
    return store.append_message(
        session_id=thread_id, channel="room", sender_type="AGENT", sender_id="researcher",
        sender_name="研究员", content=text, home_account_id=ACCOUNT,
    )


def test_role_thread_is_idempotent_and_owned(workspace):
    store, lease = workspace
    roles = [store.ensure_role_thread(ACCOUNT, role) for role in ROLE_KEYS]
    reopened = StrategyWorkspaceStore(store.profile, profile_lease=lease)
    for role, record in zip(ROLE_KEYS, roles):
        assert record["thread_id"] == f"role:{ACCOUNT}:{role}"
        assert reopened.ensure_role_thread(ACCOUNT, role, title="不覆盖已有标题") == record
    thread = roles[0]["thread_id"]
    with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_NOT_FOUND"):
        reopened.open_home_thread(account_id="sandbox:other", thread_id=thread)
    with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_NOT_FOUND"):
        reopened.ensure_role_thread(ACCOUNT, "nested:researcher", title="未知角色")
    with pytest.raises(StrategyWorkspaceError, match="HOME_THREAD_OWNER_REQUIRED"):
        reopened.messages(session_id=thread)
    assert len(reopened.list_home_threads(account_id=ACCOUNT)) == len(ROLE_KEYS)


def test_assemble_account_memory_with_owned_notes_and_symbol_outcomes(workspace):
    store, lease = workspace
    root = store.profile
    thread = store.ensure_role_thread(ACCOUNT, "researcher")["thread_id"]
    first = _observation(store, thread, "前轮观察区间")
    store.save_home_thread_summary(account_id=ACCOUNT, thread_id=thread,
                                   through_message_id=first["message_id"], summary="留意波动")
    latest = _observation(store, thread, "本轮观察量能")
    store.save_account_preference(account_id=ACCOUNT, key="answer_style", value="concise")
    knowledge_command(root, ACCOUNT, "记住：对照行业中位数")
    knowledge_command(root, "sandbox:other", "记住：其他账户的笔记")
    team = SandboxMultiAgentStore(root, ACCOUNT.removeprefix("sandbox:"))
    team.update_config({"custom_guidance": "出现反证时重新验证"})

    def assemble(message):
        return assemble_unified_memory(store, profile_root=root, account_id=ACCOUNT, thread_id=thread,
                                       message=message, team_store=team)

    assert assemble("分析600000.SH")["symbol_lessons"] == []
    assert not (root / "research-knowledge.sqlite3").exists()
    knowledge = KnowledgeStore(root, profile_lease=lease)
    now = datetime.now(timezone.utc)
    for days in (45, 1):
        timestamp = (now - timedelta(days=days)).isoformat()
        lesson = knowledge.record_lesson(
            run_id=f"run-{days}", instrument_id="CN.SH.600000", response_hash=f"response-{days}",
            snapshot_hash="snapshot", strategy_version="v1", action="WATCH", rationale="缩量企稳",
            counter_evidence=("资金外流",), invalidation_conditions=("跌破前低",), created_at=timestamp,
        )
        knowledge.record_outcome(lesson_id=lesson.lesson_id, outcome="FILLED", realized_pnl="12.50",
                                 resolved_at=timestamp)

    memory = assemble("研究浦发银行 600000.SH")
    assert memory["preferences"][0]["value"] == "concise"
    assert "出现反证时重新验证" in [row["value"] for row in memory["discipline"]]
    assert memory["thread_summary"]["summary"] == "留意波动"
    assert memory["recent_messages"] == [latest]
    assert [row["text"] for row in memory["knowledge_notes"]] == ["对照行业中位数"]
    assert [row["stale"] for row in memory["symbol_lessons"]] == [False, True]
    assert assemble("研究 600519.SH")["symbol_lessons"] == []
    context = format_unified_memory_section(memory)
    for expected in ("CN.SH.600000", "WATCH", "缩量企稳", "资金外流", "跌破前低", "FILLED", "12.50"):
        assert expected in context
    assert context.count("陈旧") == 1
    assert "留意波动" not in context and "对照行业中位数" not in context


@pytest.mark.parametrize(("code", "status"), [(sqlite3.SQLITE_BUSY, "BUSY"), (sqlite3.SQLITE_CORRUPT, "FAILED")])
def test_optional_graph_read_failure_keeps_account_memory_available(workspace, monkeypatch, code, status):
    store, lease = workspace
    store.save_account_preference(account_id=ACCOUNT, key="answer_style", value="concise")
    knowledge = KnowledgeStore(store.profile, profile_lease=lease)
    knowledge.record_lesson(run_id="run", instrument_id="600000.SH", response_hash="response",
                            snapshot_hash="snapshot", strategy_version="v1", action="WATCH",
                            rationale="观察", created_at=datetime.now(timezone.utc).isoformat())

    def unavailable(*args, **kwargs):
        error = sqlite3.OperationalError()
        error.sqlite_errorcode = code
        raise error

    monkeypatch.setattr(KnowledgeStore, "causal_graph", unavailable)
    memory = assemble_unified_memory(store, profile_root=store.profile, account_id=ACCOUNT,
                                     symbols=("600000.SH",))
    assert memory["recall_status"] == status
    assert memory["symbol_lessons"] == []
    assert memory["preferences"][0]["value"] == "concise"


def test_manual_review_projects_pending_evidence_to_memory_workspace(workspace, monkeypatch):
    from sandbox_book_fixture import BOOK_SESSION, fill_at_book

    store, lease = workspace
    bench = Workbench(store.profile, profile_lease=lease)
    monkeypatch.setattr(bench, "_sync_local_sandbox_autopilot", lambda *_: False)
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", BOOK_SESSION.isoformat)
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", BOOK_SESSION.date().isoformat)
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: BOOK_SESSION + timedelta(hours=6))
    sandbox, team, _ = bench._sandbox_ui_stores()
    before = sandbox.enable()
    account = bench._sandbox_thread_account(sandbox)
    empty = bench.execute("sandbox_memory_workspace", {})
    assert empty["recall_status"] == "EMPTY"
    assert empty["symbol_scope"] == {"account_id": account, "mode": "ACCOUNT", "symbols": []}
    team.record_run({"run_id": "TEAM-test-risk", "symbol": "600000.SH",
                     "created_at": datetime.now(timezone.utc).isoformat(),
                     "risk_check": {"side": "BUY", "verdict": "BLOCKED", "reasons": ["RISK_CASH"]}})
    team.evaluate_circuit(before["sandbox_day"], before["total_equity"], snapshot=before)
    terms = {"symbol": "600000.SH", "side": "BUY", "quantity": 100, "limit_price": "8.00",
             "reference_price": "8.00", "quote_source": "TEAM_PROPOSAL", "execution_mode": "IMMEDIATE_OR_PENDING"}
    proposal = {**terms, "proposal_id": "PROP-research", "run_id": "TEAM-research", "status": "PENDING"}
    team.record_run({"run_id": proposal["run_id"], "symbol": terms["symbol"]}, proposal=proposal)
    approved = bench.execute("local_sandbox_proposal_decide", {"proposal_id": proposal["proposal_id"]})
    assert approved["order"]["trusted_decision_ref"] == proposal["run_id"]
    filled = fill_at_book(sandbox, {**terms, "command_key": "prop-PROP-research"}, price="8.00", at=BOOK_SESSION)
    assert filled["order"]["order_id"] == approved["order"]["order_id"]
    review = bench.execute("local_sandbox_eod_review", {})
    assert review["status"] == "COMPLETED" and not team.status()["pending_attribution"]
    graph = bench.execute("sandbox_memory_workspace", {})
    assert graph["recall_status"] == "READY"
    assert {row["relation"] for row in graph["causal_graph"]["edges"]} == {"prevented", "caused"}

    bench.strategy_store.create_home_thread(account_id=account, instrument_id="600519.SH")
    scoped = bench.execute("sandbox_memory_workspace", {})
    assert scoped["symbol_scope"] == {"account_id": account, "mode": "SYMBOLS", "symbols": ["600519.SH"]}
    assert scoped["causal_graph"] == {"nodes": [], "edges": []}
    assert scoped["recall_status"] == "EMPTY"


def test_chat_eod_reports_busy_index_and_only_review_repairs_it(workspace, monkeypatch):
    from contextlib import closing
    from sandbox_book_fixture import BOOK_SESSION
    from aq_next.sandbox_agent_tools import build_business_tools

    store, lease = workspace
    bench = Workbench(store.profile, profile_lease=lease)
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", BOOK_SESSION.isoformat)
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", BOOK_SESSION.date().isoformat)
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: BOOK_SESSION + timedelta(hours=6))
    sandbox, team, _ = bench._sandbox_ui_stores()
    sandbox.enable()
    team.record_run({"run_id": "TEAM-chat-risk", "symbol": "600000.SH", "created_at": BOOK_SESSION.isoformat(),
                     "risk_check": {"side": "BUY", "verdict": "BLOCKED", "reasons": ["RISK_CASH"]}})
    knowledge = KnowledgeStore(store.profile, profile_lease=lease)
    knowledge._ensure()
    review = build_business_tools(sandbox, team, {"profile_lease": lease},
                                  {"message": "生成收盘复盘"}, channel="weixin")["run_eod_review"]
    with closing(sqlite3.connect(knowledge.path)) as busy:
        busy.execute("BEGIN IMMEDIATE")
        result = review(force=True)["data"]
        assert result["status"] == "COMPLETED" and result["causal_index_status"] == "PENDING"
        assert team.status()["pending_attribution"]

    def disk_snapshot():
        return {path.relative_to(store.profile): (path.stat().st_mtime_ns, path.read_bytes())
                for path in store.profile.rglob("*") if path.is_file() and path.name != ".aq-next-profile.lock"}

    before = disk_snapshot()
    pending = bench.execute("sandbox_memory_workspace", {})
    assert pending["causal_index_status"] == "PENDING"
    assert pending["causal_graph"]["edges"] == []
    assert disk_snapshot() == before

    result = review(force=True)["data"]
    assert result["status"] == "COMPLETED" and result["causal_index_status"] == "CURRENT"
    repaired = bench.execute("sandbox_memory_workspace", {})
    assert repaired["causal_index_status"] == "CURRENT"
    assert [row["relation"] for row in repaired["causal_graph"]["edges"]] == ["prevented"]
    assert not team.status()["pending_attribution"]


def test_current_window_evidence_suppresses_only_matching_suggestions(workspace):
    store, lease = workspace
    knowledge = KnowledgeStore(store.profile, profile_lease=lease)
    observed = datetime.now(timezone.utc).isoformat()
    decisions = [
        knowledge.record_lesson(run_id=f"run-{i}", instrument_id="600000.SH", response_hash=f"r-{i}",
                                snapshot_hash="snapshot", strategy_version="v1", action=action,
                                rationale="研究结论", created_at=observed)
        for i, action in enumerate(("BUY", "BUY", "HOLD"))
    ]
    start = (datetime.fromisoformat(observed) - timedelta(minutes=5)).isoformat()
    edge = knowledge._record_verified_no_effect(
        account_id=ACCOUNT, ledger_source="PAPER_DEFAULT", decision_ref=decisions[0].lesson_id,
        instrument_id="600000.SH", outcome_ref="order-1", evidence_ref="e" * 64,
        observed_at=observed, weight=1.0, window_start=start, window_end=observed,
        coverage={"coverage_start": start, "coverage_end": observed, "complete": True,
                  "page_count": 1, "cursor_chain_sha256": "c" * 64,
                  "revision_ledger_through": observed, "publisher_available_at": observed},
    )

    def assemble(account):
        return assemble_unified_memory(store, profile_root=store.profile, account_id=account,
                                       symbols=("600000.SH",))

    memory = assemble(ACCOUNT)
    hold, *buys = memory["symbol_lessons"]
    assert hold["action"] == "HOLD" and not hold["suppressed"]
    assert all(row["suppressed"] and row["recall_weight"] < hold["recall_weight"] for row in buys)
    assert "同类建议已有抑制证据" in format_unified_memory_section(memory)
    assert all(not row["suppressed"] for row in assemble("sandbox:other")["symbol_lessons"])
    knowledge.invalidate_edge(account_id=ACCOUNT, edge_id=edge["edge_id"], invalidated_at=observed,
                              invalidated_by="review-1")
    current = assemble(ACCOUNT)
    assert current["causal_graph"] == {"edges": [], "nodes": []}
    assert all(not row["suppressed"] for row in current["symbol_lessons"])
    history = knowledge.causal_graph(ACCOUNT, include_invalidated=True)
    assert history["edges"][0]["invalidated_by"] == "review-1"


def test_compaction_threshold_cursor_budget_and_cas(workspace, monkeypatch):
    store, _ = workspace
    thread = store.ensure_role_thread(ACCOUNT, "researcher")["thread_id"]
    binding = {"account_id": ACCOUNT, "thread_id": thread}
    messages = [_observation(store, thread, f"600000.SH 观察 {i}") for i in range(11)]
    assert maybe_compact_thread_summary(store, **binding) is None
    messages.append(_observation(store, thread, "600000.SH 观察 11"))
    first = maybe_compact_thread_summary(store, **binding)
    assert first["revision"] == 1 and first["through_message_id"] == messages[7]["message_id"]
    assert store.read_home_thread_memory(**binding)["items"] == messages[-4:]
    assert messages[0]["created_at"] in first["summary"]
    assert "研究员 / 600000.SH" in first["summary"]
    assert maybe_compact_thread_summary(store, **binding) is None

    for i in range(8):
        _observation(store, thread, f"600000.SH 补充 {i}")
    second = maybe_compact_thread_summary(store, **binding)
    assert second["revision"] == 2
    assert "观察 0" in second["summary"] and "补充 3" in second["summary"]

    for _ in range(28):
        _observation(store, thread, "600000.SH " + "波动" * 300 + "结论仍需复核")
    original_save = store.save_home_thread_summary

    def racing_save(**kwargs):
        original_save(**{**kwargs, "summary": "其他写入者先完成摘要"})
        return original_save(**kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(store, "save_home_thread_summary", racing_save)
        assert maybe_compact_thread_summary(store, **binding) is None
    assert store.read_home_thread_memory(**binding)["summary"]["summary"] == "其他写入者先完成摘要"
    for _ in range(24):
        _observation(store, thread, "600000.SH " + "波动" * 300 + "结论仍需复核")
    compacted = maybe_compact_thread_summary(store, **binding)
    assert compacted["revision"] == 4 and 3000 < len(compacted["summary"]) <= 3800
    assert compacted["summary"].endswith("结论仍需复核")


def test_batch3_today_runs_only(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    due = datetime(2026, 12, 10, 10, tzinfo=ZoneInfo("Asia/Shanghai"))
    manage_scheduled_tasks(team, {"action": "create", "schedule_kind": "daily", "run_time": "10:00",
                                  "goal": "盯盘 600000.SH"}, now=due - timedelta(minutes=1))
    for moment in (due, due + timedelta(days=1)):
        latest, = run_due_scheduled_tasks(team, run_agent=lambda task: {"status": "SUCCESS", "reply": "观察"}, now=moment)
    today = manage_scheduled_tasks(team, {"action": "runs", "today_only": True}, now=moment)
    assert [row["run_id"] for row in today["runs"]] == [latest["run_id"]]
    assert latest["task_id"] in today["summary"]


def test_scheduled_runs_continue_the_same_role_session(workspace, monkeypatch):
    strategy, lease = workspace
    root = strategy.profile
    settings = LLMSettingsStore(root, profile_lease=lease)
    wb = Workbench(root, profile_lease=lease, model_settings_store=settings)
    sandbox = wb._local_sandbox_store()
    sandbox.enable()
    ledger_before = sandbox.path.read_bytes()
    team = SandboxMultiAgentStore(root, sandbox.account_id)
    due = datetime(2026, 12, 10, 10, tzinfo=ZoneInfo("Asia/Shanghai"))
    created = manage_scheduled_tasks(team, {"action": "create", "schedule_kind": "daily", "run_time": "10:00",
                                           "goal": "盯盘 600000.SH", "role_key": "reviewer"},
                                     now=due - timedelta(minutes=1))["task"]
    assert created["role_key"] == "reviewer"

    # Old persisted tasks have no role_key. Their inferred role must survive
    # both due runs and share the same account-scoped conversation.
    state = json.loads(team.file_path.read_text(encoding="utf-8"))
    state["scheduled_tasks"][0].pop("role_key")
    team.file_path.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")
    prompts = []

    def run_model(_message, *, unified_memory, read_only, task_mode, **_):
        assert read_only and task_mode == "scheduled"
        prompts.append([row["content"] for row in unified_memory["recent_messages"]])
        return {"status": "SUCCESS", "reply": f"第 {len(prompts)} 次观察：量能收缩。"}

    monkeypatch.setattr("aq_next.sandbox_agent_runtime.run_configured_sandbox_agent_turn", run_model)

    def run(task):
        assert task["role_key"] == "watcher"
        return wb._run_scheduled_research(sandbox, team, settings, task)

    first, = run_due_scheduled_tasks(team, run_agent=run, now=due, sandbox_store=sandbox)
    second, = run_due_scheduled_tasks(team, run_agent=run, now=due + timedelta(days=1), sandbox_store=sandbox)
    assert first["status"] == second["status"] == "COMPLETED"
    today = manage_scheduled_tasks(team, {"action": "runs", "today_only": True}, now=due + timedelta(days=1))
    assert [row["run_id"] for row in today["runs"]] == [second["run_id"]]
    assert created["task_id"] in today["summary"] and "COMPLETED" in today["summary"]
    assert prompts == [[], [first["summary"]]]
    account = "sandbox:" + sandbox.account_id
    thread, = wb.strategy_store.list_home_threads(account_id=account)
    assert thread["thread_id"] == f"role:{account}:watcher"
    rows = wb.strategy_store.open_home_thread(account_id=account, thread_id=thread["thread_id"])["items"]
    assert [row["content"] for row in rows] == [first["summary"], second["summary"]]
    assert [row["evidence"]["run_id"] for row in rows] == [first["run_id"], second["run_id"]]
    public_thread = wb._home_threads("home_thread_create", {"scope": "sandbox"})["thread"]
    assert wb._home_threads("home_thread_list", {"scope": "sandbox"})["items"] == [public_thread]
    assert sandbox.path.read_bytes() == ledger_before


def test_light_workspace_writes_readable_memory_and_symbol_notes(tmp_path):
    workspace = ensure_workspace_layout(tmp_path)
    assert workspace == tmp_path / "workspace"
    assert {path.name for path in workspace.iterdir() if path.is_dir()} == {"memory", "symbols", "factors"}
    memory = write_workspace_note(tmp_path, name="研究纪要", text="## 摘要\n继续观察")
    symbol = write_workspace_note(tmp_path, symbol="CN.SH.600000", text="## 最新观察\n成交量回落")
    assert memory.relative_to(workspace) == Path("memory/研究纪要.md")
    assert symbol.relative_to(workspace) == Path("symbols/600000.SH_latest.md")
    assert memory.read_text(encoding="utf-8") == "## 摘要\n继续观察\n"
    assert symbol.read_text(encoding="utf-8") == "## 最新观察\n成交量回落\n"
    with pytest.raises(ValueError):
        write_workspace_note(tmp_path, name="../其他文件", text="越界")
