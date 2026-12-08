from datetime import datetime, timedelta
from threading import Event
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks, parse_scheduled_task_command, run_due_scheduled_tasks


FRIDAY = datetime(2026, 12, 4, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))


def test_scheduler_updates_weekly_records_missed_and_catches_up(tmp_path):
    store = SandboxMultiAgentStore(tmp_path)
    request = parse_scheduled_task_command("每周五 09:50 复盘持仓")
    created = manage_scheduled_tasks(store, request, now=FRIDAY - timedelta(hours=1))["task"]
    assert created["weekday"] == 4
    assert created["schedule_kind"] == "weekly"
    task_id = created["task_id"]
    edited = manage_scheduled_tasks(store, {"action": "update", "task_id": task_id, "run_time": "10:00",
                                           "goal": "研判持仓风险", "notify_desktop": False},
                                    now=FRIDAY)["task"]
    assert edited["goal"] == "研判持仓风险"
    assert edited["notify_desktop"] is False
    missed_time = FRIDAY + timedelta(minutes=25)
    assert run_due_scheduled_tasks(store, now=missed_time, run_agent=lambda _: {}) == []
    missed = store.status()["scheduled_tasks"][0]
    assert (missed["status"], missed["missed_day"], missed["missed_time"]) == ("MISSED", "2026-12-04", "10:00")
    caught_up = manage_scheduled_tasks(store, {"action": "catch_up", "task_id": task_id},
                                     now=missed_time, run_agent=lambda task: {"reply": task["goal"]})
    assert caught_up["task"]["status"] == "ACTIVE"
    history = manage_scheduled_tasks(store, {"action": "runs", "task_id": task_id})["runs"]
    assert [run["status"] for run in history] == ["MISSED", "COMPLETED"]
    assert history[-1]["summary"] == "研判持仓风险"


def test_intraday_retries_preserve_slot_and_runs_are_concurrent(tmp_path, monkeypatch):
    store = SandboxMultiAgentStore(tmp_path)
    moment = FRIDAY.replace(minute=30)
    trade = manage_scheduled_tasks(store, parse_scheduled_task_command("盘中每30分钟 研究持仓"),
                                   now=moment - timedelta(minutes=1))["task"]
    parallel = manage_scheduled_tasks(store, {"action": "create", "goal": "观察风险", "run_time": "09:30"},
                                      now=moment - timedelta(minutes=1))["task"]
    other_started = Event()
    waits, attempts = [], []
    monkeypatch.setattr("aq_next.sandbox_scheduled_tasks.clock.sleep", waits.append)

    def research(task):
        assert task["read_only"] is True
        if task["task_id"] == parallel["task_id"]:
            other_started.set()
            return {"reply": "风险摘要"}
        assert other_started.wait(2)
        if len(attempts) < 2:
            assert next(row for row in store.status()["scheduled_tasks"]
                        if row["task_id"] == trade["task_id"])["last_run_day"] is None
            attempts.append(task["task_id"])
            return {"ok": False, "error_code": "HTTP_429_RATE_LIMIT"}
        return {"reply": "研判摘要", "model": "test-model", "usage": {"total_tokens": 15}}

    results = run_due_scheduled_tasks(store, now=moment, run_agent=research)
    assert [run["status"] for run in results] == ["COMPLETED", "COMPLETED"]
    assert waits == [1, 2]
    assert results[0]["model"] == "test-model"
    assert results[0]["usage"] == {"total_tokens": 15}
    results = run_due_scheduled_tasks(store, now=moment + timedelta(minutes=30),
                                      run_agent=lambda _: {"reply": "下一时段更新"})
    assert [run["task_id"] for run in results] == [trade["task_id"]]


def test_scheduler_history_keeps_ten_records_per_task(tmp_path):
    store = SandboxMultiAgentStore(tmp_path)
    tasks = [manage_scheduled_tasks(store, {"action": "create", "goal": goal, "run_time": "09:50"},
                                   now=FRIDAY)["task"] for goal in ("观察持仓", "研究资金")]
    for index in range(12):
        for task in tasks:
            manage_scheduled_tasks(store, {"action": "run_now", "task_id": task["task_id"]}, now=FRIDAY,
                                   run_agent=lambda _, value=index: {"reply": str(value)})
    reopened = SandboxMultiAgentStore(tmp_path)
    for task in tasks:
        rows = manage_scheduled_tasks(reopened, {"action": "runs", "task_id": task["task_id"]})["runs"]
        assert [row["summary"] for row in rows] == [str(value) for value in range(2, 12)]


def test_sandbox_desktop_notifications_use_delivery_receipt_and_deduplicate(tmp_path):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.notification_sources import sandbox_notification_events
    from aq_next.notifications import AccountNotificationCenter
    from aq_next.paper_background_host import BackgroundHostPreferences
    from aq_next.persistence.profile_lease import ProfileLease

    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    for desktop in (True, False):
        task = manage_scheduled_tasks(team, {"action": "create", "run_time": "09:50", "goal": "观察风险",
                                             "notify_desktop": desktop}, now=FRIDAY)["task"]
        manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]}, now=FRIDAY,
                               run_agent=lambda _: {"reply": "本地自选股内部研究摘要"})
    events = sandbox_notification_events(tmp_path, sandbox.account_id)
    assert [event["type"] for event in events] == ["SANDBOX_TASK_COMPLETED"]
    assert "内部研究摘要" not in repr(events)
    calls = []

    def notify(*args):
        calls.append(args)
        return {"state": "sent"}

    host = SimpleNamespace(_stop=Event(), _platform=SimpleNamespace(notify=notify))
    with ProfileLease.acquire(tmp_path) as lease:
        center = AccountNotificationCenter(tmp_path, lease, sandbox.account_id)
        assert center.ingest_source_notifications(events, now=FRIDAY, windows_enabled=True)["ingested_count"] == 1
        assert BackgroundHostPreferences._dispatch_notification_items(host, center, True) is False
        assert len(calls) == 1
        assert calls[0][1] == "定时研判已完成"
        reopened = AccountNotificationCenter(tmp_path, lease, sandbox.account_id)
        assert reopened.ingest_source_notifications(events, now=FRIDAY, windows_enabled=True)["ingested_count"] == 0
        assert BackgroundHostPreferences._dispatch_notification_items(host, reopened, True) is False
        assert len(calls) == 1
        other = AccountNotificationCenter(tmp_path, lease, "another-sandbox")
        assert other.ingest_source_notifications(events, now=FRIDAY, windows_enabled=False)["ingested_count"] == 1
        assert other.claim_windows_dispatches() == []



def test_agent_native_parallel_progress_and_final_synthesis():
    from contextvars import ContextVar
    from threading import Barrier

    from aq_next.sandbox_agent_runtime import MAX_AGENT_STEPS, run_sandbox_agent_turn

    admission = ContextVar("sandbox-test-admission", default=False)
    admission.set(True)
    barrier = Barrier(3, timeout=2)
    events = []
    tools = ["get_account_overview", "get_pre_market_brief", "get_post_close_brief"]

    def observe():
        assert admission.get() is True
        barrier.wait()
        return {"symbol": "000001.SZ", "price": 10.12}

    def native(history, schemas, timeout):
        if schemas is None:
            assert len([message for message in history if message["role"] == "tool"]) == MAX_AGENT_STEPS
            assert "阶段性结论" in history[-1]["content"]
            return {"content": "平安银行 000001.SZ，参考价 10.12。"}
        round_no = len(history)
        return {"tool_calls": [
            {"type": "function", "id": f"{round_no}:{index}", "function": {"name": name, "arguments": "{}"}}
            for index, name in enumerate(tools)
        ]}

    result = run_sandbox_agent_turn("研究平安银行", llm_invoker=None, native_invoker=native,
                                    tools=dict.fromkeys(tools, observe), on_event=events.append)
    assert result["status"] == "SUCCESS" and result["verified_symbols"] == ["000001.SZ"]
    assert [step["tool"] for step in result["tool_trace"]] == tools * 2
    started_early = [event for event in events[1:4] if event["type"] == "tool_start"]
    assert len(started_early) == 3
    assert [event["type"] for event in events[-2:]] == ["synthesis_start", "final"]
    assert all("10.12" not in str(event) for event in events)


def test_stream_http_csrf_progress_and_disconnect(tmp_path, monkeypatch):
    import json
    from http.client import HTTPConnection
    from urllib.parse import urlsplit

    from aq_next.sandbox_agent_runtime import AgentCancelled, agent_stream_hooks, run_sandbox_agent_turn
    from test_personal_weixin import http_sandbox

    released = Event()
    release_requested = Event()

    with http_sandbox(tmp_path) as (workbench, endpoint, csrf):
        def execute(action, payload):
            emit, signal = agent_stream_hooks()

            def model(messages):
                if len(messages) == 2:
                    return {"action": "tool", "tool": "get_account_overview", "arguments": {}}
                return {"action": "final", "reply": "账户检查完成。"}

            def observe():
                if payload["message"] == "停止":
                    try:
                        for _ in range(200):
                            if signal.is_set() or release_requested.wait(.01):
                                break
                    finally:
                        released.set()
                return {"positions": []}

            result = run_sandbox_agent_turn(payload["message"], llm_invoker=model,
                                            tools={"get_account_overview": observe}, on_event=emit,
                                            cancel_event=signal, emit_terminal=False)
            if result["status"] == "CANCELLED":
                raise AgentCancelled
            return result

        monkeypatch.setattr(workbench, "execute", execute)
        host = urlsplit(endpoint).netloc
        path = "/api/local-sandbox/chat/stream"

        def open_stream(message, headers):
            connection = HTTPConnection(host, timeout=3)
            connection.request("POST", path, json.dumps({"message": message}), headers)
            return connection, connection.getresponse()

        def event(response):
            line = response.readline()
            while line.startswith(b":"):
                assert response.readline() == b"\n"
                line = response.readline()
            name = line.decode().split(": ", 1)[1].strip()
            payload = json.loads(response.readline().decode().split(": ", 1)[1])
            assert response.readline() == b"\n"
            return name, payload

        connection, response = open_stream("检查", {})
        with response:
            assert response.status == 403
        connection.close()
        headers = {"X-AQN-CSRF": csrf, "Origin": endpoint.rstrip("/"), "Content-Type": "application/json"}
        connection, response = open_stream("检查", headers)
        with response:
            assert response.status == 200 and response.getheader("Content-Type").startswith("text/event-stream")
            assert [event(response)[0] for _ in range(3)] == ["dispatch_routed", "tool_start", "tool_end"]
            name, final = event(response)
            assert name == "final" and final["result"]["status"] == "SUCCESS"
        connection.close()

        connection, response = open_stream("停止", headers)
        try:
            assert event(response)[0] == "dispatch_routed"
            assert event(response)[0] == "tool_start"
            response.close()
            connection.close()
            assert released.wait(1.5)
        finally:
            release_requested.set()
            response.close()
            connection.close()


def test_agent_thread_memory_fts_and_verified_ordinal_followup(tmp_path, monkeypatch):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.document_library import DocumentLibrary
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat
    from aq_next import sandbox_multi_agent

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    database = tmp_path / "research-documents.sqlite3"
    account = "sandbox:" + store.account_id
    library = DocumentLibrary(database, account_id=account)
    uploads = DocumentLibrary(database, account_id=store.account_id)
    doc = uploads.import_bytes("利率报告.md", "000001.SZ 年报：存款利率下行，主要观察净息差。".encode())
    library.save_note("研究纪律：存款利率下行时先核对净息差")
    for index in range(10):
        library.save_note(f"相邻日期填充笔记 {index}")
    foreign = DocumentLibrary(database, account_id="other-account")
    foreign.import_bytes("外部未授权.md", "000001.SZ 存款利率下行，净息差异常。".encode())
    assert [row.document_id for row in uploads.search_relevant("净息差", symbol="000001.SZ")] == [doc.id]
    assert [row.title for row in library.search_relevant("存款利率", notes_only=True)] == ["沙盒研究笔记.md"]

    class Market:
        def query_quotes(self, symbols):
            assert symbols == ["000001.SZ"]
            return {"items": [{"symbol": "000001.SZ", "price": 10.12}]}
    monkeypatch.setattr(sandbox_multi_agent, "_pingan_research_client", lambda *_: Market())
    transcript = []

    def model(role, system, prompt, *_):
        if role == "session_dispatcher":
            op = "add_watchlist" if "第一只" in prompt else "agent_task"
            return {"speech_act": "ACTION" if op == "add_watchlist" else "ADVICE",
                    "constraints": {"no_order": False, "no_research": False, "only_advice": False},
                    "clarify_question": None,
                    "steps": [{"id": "s1", "op": op, "params": {"symbols": ["000001.SZ"]} if op == "add_watchlist" else {},
                               "depends_on": [], "on_error": "stop"}]}
        transcript.append(prompt)
        assert "跨模型摘要：控制集中度" in prompt
        assert "先核对净息差" in prompt
        assert "含密钥" not in prompt
        if len(transcript) == 1:
            return {"action": "tool", "tool": "search_research_documents", "arguments": {"query": "净息差", "symbol": "000001.SZ"}}
        if len(transcript) == 2:
            assert "利率报告.md" in prompt and "外部未授权.md" not in prompt
            return {"action": "tool", "tool": "pingan_quotes", "arguments": {"symbols": ["000001.SZ"]}}
        return {"action": "final", "reply": "第一只为平安银行 000001.SZ，参考价 10.12。"}

    def converse(message, context):
        return dispatch_sandbox_chat(sandbox_store=store, team_store=team, profile_root=tmp_path,
                                     payload={"message": message, "model": "new-model"}, thread_context=context,
                                     llm_invoker=model, allow_network_quotes=False)

    result = converse("综合我的研报和存款利率查找值得观察的标的", {
        "summary": {"summary": "跨模型摘要：控制集中度"},
        "preferences": [{"key": "answer_style", "value": "简明"}],
        "messages": [{"content": "含密钥 API Key: sk-1234567890123456789"}],
        "document_account": account,
    })
    assert result["status"] == "SUCCESS", result
    assert result["last_listed_items"] == [{"symbol": "000001.SZ", "name": "平安银行"}]
    assert team.status()["recent_runs"][-1]["run_kind"] == "AGENT"
    followup = converse("把刚才推荐的第一只加入自选", {"dispatch_context": {"last_listed_items": result["last_listed_items"]}})
    assert followup["kind"] == "ACTION_RECEIPT", followup
    assert [item["symbol"] for item in team.status()["watchlist_items"]] == ["000001.SZ"]
