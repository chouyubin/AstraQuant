import json
from pathlib import Path
import re
import time
from threading import Event
from concurrent.futures import ThreadPoolExecutor

import pytest
from datetime import datetime, timedelta
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks
from aq_next.workbench import Workbench
from test_personal_weixin import sandbox_market_clock


def test_weixin_trace_reads_persisted_diagnostics_without_dispatch(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "qa")
    now = datetime(2026, 12, 4, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))
    task = manage_scheduled_tasks(
        team, {"action": "create", "goal": "模拟诊断", "schedule_kind": "daily", "run_time": "09:50"}, now=now,
    )["task"]

    def research(_task):
        return {
            "reply": "失败", "status": "FAILED", "detail": "DISPATCH_PROVIDER_FAILED",
            "model_diagnostic": {"stage": "FINAL_SYNTHESIS", "error_code": "UPSTREAM_5XX"},
            "model_attempts": [
                {"trace_id": "sandbox-agent:" + "d" * 32, "phase": "DISPATCH", "latency_ms": 57,
                 "error_code": "UPSTREAM_5XX", "fallback_used": True,
                 "provider_id": "provider", "model_id": r"C:\Users\secret",
                 "raw_error": "Authorization: Bearer private-secret"},
            ],
        }

    run = manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]},
                                 now=now, run_agent=research)["run"]
    reopened = SandboxMultiAgentStore(tmp_path, "qa").status()["scheduled_task_runs"][-1]
    assert "model_id" not in reopened["model_attempts"][0]
    assert "raw_error" not in reopened["model_attempts"][0]
    workbench = SimpleNamespace(root=tmp_path)
    store = SimpleNamespace(account_id="qa", status=lambda: {"enabled": True})
    _, trace = Workbench._personal_weixin_chat(workbench, store, "test-thread", f"/trace #{run['run_id']}", "test-cmd")
    assert "最终报告合成：UPSTREAM_5XX" in trace["summary"]
    assert "备模调用 · UPSTREAM_5XX · 57ms" in trace["summary"]
    assert "secret" not in trace["summary"]
    _, last = Workbench._personal_weixin_chat(workbench, store, "test-thread", "/last", "test-last")
    assert f"#{run['run_id']} · 失败" in last["summary"]
    store.account_id = "other-qa"
    _, other = Workbench._personal_weixin_chat(workbench, store, "test-thread", f"/trace #{run['run_id']}", "test-other")
    assert other["summary"] == "当前账户没有对应的定时任务回执。"


@pytest.mark.parametrize(("succeeded", "notify"), [(True, True), (False, True), (True, False)])
def test_weixin_manual_research_returns_ack_then_one_terminal(tmp_path, monkeypatch, succeeded, notify):
    from test_personal_weixin import http_sandbox, post

    started, release = Event(), Event()
    attempts = []
    prefix = "/api/personal-weixin/"
    with http_sandbox(tmp_path) as (wb, url, csrf):
        def research(_store, _team, _settings, task):
            assert task["read_only"] is True
            attempts.append(task["task_id"])
            started.set()
            assert release.wait(8)
            if succeeded:
                return {"reply": "隔离研究报告\n|证券|行情|来源|时点|状态|\n|---|---|---|---|---|\n"
                                     "|002023.SZ|10.01|样本|15:00|只读|\n" + "分段正文" * 390,
                            "verified_symbols": ["002023.SZ"]}
            return {"status": "FAILED", "detail": "DISPATCH_FINAL_REQUEST_INVALID",
                    "reply": "最终合成请求未发出。"}

        monkeypatch.setattr(wb, "_run_scheduled_research", research)
        try:
            wb.execute("local_sandbox_enable", {"initial_cash": "100000.00"})
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            task = manage_scheduled_tasks(team, {"action": "create", "goal": "只研究隔离测试样本",
                                           "execution_tier": "research_only", "schedule_kind": "daily",
                                           "run_time": "09:50"})["task"]
            # Pause the calendar task; manual run must still be serviced by the worker.
            manage_scheduled_tasks(team, {"action": "pause", "task_id": task["task_id"]})
            status, enabled = post(url, prefix + "enable", {"notifications_enabled": notify}, **{"X-AQN-CSRF": csrf})
            assert status == 200, enabled
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
            bearer = {"Authorization": "Bearer " + token}

            def bridge(action, payload=None):
                code, result = post(url, prefix + "bridge/" + action, payload, **bearer)
                assert code == 200, result
                return result

            def send(mid, txt):
                return bridge("message", {"account_id": "wx-isolated", "sender_id": "owner",
                                         "message_id": mid, "text": txt})["text"]

            send("pair", "绑定 " + enabled["pairing_code"])
            ack = send("trigger", "立即运行定时任务")
            assert "已受理" in ack and not release.is_set()
            run_id = re.search(r"#([A-F0-9]{16})", ack)[1]
            assert send("trigger", "立即运行定时任务") == ack
            assert started.wait(4)
            assert bridge("poll")["deliveries"] == []
            if not notify:
                assert "不会推送" in ack
                assert "运行中" in send("running", f"详情 #{run_id}")

                def read_positions(i):
                    before = time.monotonic()
                    reply = send(f"positions-{i}", "查询持仓")
                    assert "持仓" in reply, reply
                    return time.monotonic() - before

                with ThreadPoolExecutor(max_workers=4) as pool:
                    latencies = sorted(pool.map(read_positions, range(20)))
                assert latencies[18] <= 2, latencies
                assert len(attempts) == 1 and not release.is_set()
            release.set()
            if not notify:
                until = time.monotonic() + 5
                while team.status()["scheduled_task_runs"][-1]["status"] != "COMPLETED" and time.monotonic() < until:
                    time.sleep(.03)
                assert not bridge("poll")["deliveries"]
                assert "隔离研究报告" in send("completed", f"详情 #{run_id}")
                assert wb.personal_weixin._read()["notifications_enabled"] is False
                [only] = team.status()["scheduled_task_runs"]
                assert only["run_id"] == run_id and only["status"] == "COMPLETED"
                assert not store.status()["orders"]
                return
            until = time.monotonic() + 5
            while not (deliveries := bridge("poll")["deliveries"]) and time.monotonic() < until:
                time.sleep(.03)
            assert len(deliveries) == 1, deliveries
            [delivery] = deliveries
            assert delivery["id"] == "TASKRUN-" + run_id
            assert ("隔离研究报告" if succeeded else "最终合成请求未发出") in delivery["text"]
            assert "#" + run_id in delivery["text"]
            if succeeded:
                assert len(delivery["text"]) <= 480 and "|---|" not in delivery["text"]
                assert f"详情 #{run_id}" in delivery["text"]
                first = send("page-1", f"详情 #{run_id}")
                assert "1/5" in first and "002023.SZ · 10.01" in first
                second = send("page-2", "下一页")
                assert "2/5" in second and send("page-2", "下一页") == second
                assert "3/5" in send("page-3", "下一页")
            bridge("ack", {"id": delivery["id"], "ok": True})
            assert all(not bridge("poll")["deliveries"] for _ in range(3))
            if succeeded:
                assert "002023.SZ" in send("follow", "把第1只加入自选")
                assert "002023.SZ" in {row["symbol"] for row in team.status()["watchlist_items"]}
            runs = team.status()["scheduled_task_runs"]
            assert len(runs) == len(attempts) == 1
            assert runs[0]["status"] == ("COMPLETED" if succeeded else "FAILED")
            assert store.status()["orders"] == []
        finally:
            release.set()
            wb.close()


def test_weixin_stale_run_is_not_replayed_or_forwarded_to_a_new_binding(tmp_path):
    from aq_next.sandbox_scheduled_tasks import _claim_queued_weixin_run, run_due_scheduled_tasks

    now = datetime(2026, 12, 4, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))
    team = SandboxMultiAgentStore(tmp_path, "qa")
    task = manage_scheduled_tasks(
        team, {"action": "create", "name": r"C:\Users\private",
               "goal": "模拟诊断", "schedule_kind": "daily", "run_time": "09:50"}, now=now,
    )["task"]
    tid = task["task_id"]
    manage_scheduled_tasks(team, {"action": "pause", "task_id": tid}, now=now)
    queue = manage_scheduled_tasks(
        team, {"action": "run_now", "task_id": tid}, now=now, origin_channel="weixin",
        weixin_delivery_thread="original-thread", run_agent=lambda _: pytest.fail("not inline"),
    )
    assert "private" not in queue["summary"]
    assert _claim_queued_weixin_run(team, now)[1]["status"] == "RUNNING"
    reopened = SandboxMultiAgentStore(tmp_path, "qa")
    run_due_scheduled_tasks(reopened, now=now + timedelta(minutes=5), run_agent=lambda _: pytest.fail("no replay"))
    [run] = reopened.status()["scheduled_task_runs"]
    assert run["status"] == "INTERRUPTED" and run["run_id"] == queue["run"]["run_id"]
    store = SimpleNamespace(account_id="qa", status=lambda: {"fills": []})
    state = SimpleNamespace(root=tmp_path, personal_weixin=SimpleNamespace(notification_thread=lambda _: "new-thread"))
    assert not Workbench._personal_weixin_events(state, store)
    state.personal_weixin.notification_thread = lambda _: "original-thread"
    [receipt] = Workbench._personal_weixin_events(state, store).values()
    assert "#" + run["run_id"] in receipt and "private" not in receipt


def test_unverified_channel_label_cannot_enable_background_weixin_push(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "qa")
    scheduled = manage_scheduled_tasks(
        team, {"action": "create", "goal": "只读研究", "schedule_kind": "daily", "run_time": "09:50"},
    )["task"]
    workbench = SimpleNamespace(
        root=tmp_path, _run_scheduled_research=lambda *_: {"reply": "同步结果"},
        _sync_local_sandbox_autopilot=lambda *_: None,
        personal_weixin=SimpleNamespace(notification_thread=lambda _: pytest.fail("unverified channel")),
    )
    store = SimpleNamespace(account_id="qa", status=lambda: {"active": True})
    out = Workbench._manage_sandbox_task(
        workbench, store, team, object(), {"action": "run_now", "task_id": scheduled["task_id"]},
        origin_channel="weixin",
    )
    assert out["summary"] == "同步结果" and not out["run"].get("weixin_delivery_thread")


def test_weixin_outer_task_id_locates_real_prepare_receipt(tmp_path, monkeypatch):
    from aq_next import sandbox_agent_runtime, sandbox_multi_agent
    from aq_next.providers import configured_model
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from test_personal_weixin import http_sandbox, post

    secret = "synthetic-prepare-marker-not-for-receipt"
    invocations = []

    def fail_constructor(_config, key):
        invocations.append(key)
        raise configured_model.ConfiguredModelError("MODEL_ENDPOINT_INVALID", secret)

    monkeypatch.setattr(configured_model, "ConfiguredModelCapability", fail_constructor)
    monkeypatch.setattr(SandboxMultiAgentStore, "bind_research_context",
                        lambda *_a, **_kw: {"model_route": {"model": "fixture"}})
    monkeypatch.setattr(sandbox_multi_agent, "_resolve_model_route", lambda *_a, **_kw: (
        LLMProviderConfig(timeout=30, provider_type="openai-compatible", protocol="openai-chat-completions"),
        secret, {"model": "fixture", "service_id": "default", "remote": False},
    ))
    monkeypatch.setattr(sandbox_agent_runtime, "_business_callbacks", lambda *_a, **_kw: {})
    monkeypatch.setattr(sandbox_agent_runtime, "_local_tools", lambda *_a, **_kw: {})

    with http_sandbox(tmp_path) as (wb, url, csrf):
        try:
            wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            prefix = "/api/personal-weixin/"
            code, enabled = post(url, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
            assert code == 200, enabled
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

            def send(mid, text):
                status, response = post(url, prefix + "bridge/message", {
                    "account_id": "isolated", "sender_id": "owner", "message_id": mid, "text": text,
                }, Authorization="Bearer " + token)
                assert status == 200, response
                return response["text"]

            send("bind", "绑定 " + enabled["pairing_code"])
            run_id = re.search(r"#([A-F0-9]{16})", send("research", "帮我找3支适合短线买入的股票"))[1]
            until = time.monotonic() + 5
            while time.monotonic() < until:
                [row] = team.status()["scheduled_task_runs"]
                if row["status"] == "FAILED":
                    break
                time.sleep(.02)
            assert row["status"] == "FAILED"
            [attempt] = row["model_attempts"]
            assert attempt["run_id"] == run_id == row["run_id"]
            assert attempt["stage"] == "PREPARE" and attempt["safe_code"] == "REQUEST_INVALID"
            trace = send("trace", f"/trace #{run_id}")
            assert f"#{run_id}" in trace and attempt["attempt_id"] in trace
            assert secret not in json.dumps([row, trace], ensure_ascii=False)
            assert invocations == [secret] and not store.status()["orders"]
        finally:
            wb.close()


def test_weixin_lost_confirmation_receipt_only_reads_ledger_and_unbind_rotates(
    tmp_path, monkeypatch, sandbox_market_clock,
):
    from aq_next import sandbox_chat_router
    from aq_next.local_sandbox_paper import LocalSandboxError
    from test_personal_weixin import confirm_text, http_sandbox, post

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_a, **_kw: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY", "as_of": "fixture",
    })
    prefix = "/api/personal-weixin/"
    with http_sandbox(tmp_path) as (wb, url, csrf):
        try:
            wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
            store = wb._local_sandbox_store()
            local_headers = {"X-AQN-CSRF": csrf}

            def enable():
                status, response = post(url, prefix + "enable", {"notifications_enabled": False}, **local_headers)
                assert status == 200
                token = json.loads(Path(response["connection_file"]).read_text())["token"]
                assert token not in json.dumps(response)
                return response, token

            enabled, token = enable()
            send_calls = []
            actual_submit = wb._personal_weixin_submit

            def lost_receipt(*args):
                send_calls.append(1)
                actual_submit(*args)
                raise LocalSandboxError("CONTROLLED_RESULT_UNKNOWN", "已受理，结果待核对。")

            monkeypatch.setattr(wb, "_personal_weixin_submit", lost_receipt)

            def send(mid, text, sender="owner", bearer=None):
                return post(url, prefix + "bridge/message",
                            {"account_id": "wx", "sender_id": sender, "message_id": mid, "text": text},
                            Authorization="Bearer " + (token if bearer is None else bearer))

            assert send("bind", "绑定 " + enabled["pairing_code"])[0] == 200
            confirmation = confirm_text(send("draft", "买入 海特高新 100股 限价10元")[1]["text"])
            before = store.path.read_bytes()
            assert send("wrong-owner", confirmation, sender="other")[0] == 403
            assert before == store.path.read_bytes() and not send_calls
            assert "待核对" in send("first", confirmation)[1]["text"]
            after = store.path.read_bytes()
            repeat = send("repeat", confirmation)[1]["text"]
            assert "从模拟账本核对" in repeat and "未重发" in repeat and "SBX-O-" in repeat
            assert token not in repeat and send_calls == [1] and after == store.path.read_bytes()
            assert post(url, prefix + "disable", {}, **local_headers)[0] == 200
            assert json.loads(Path(enabled["connection_file"]).read_text()) == {}
            _, rotated = enable()
            assert rotated != token and send("revoked", confirmation)[0] == 401
            assert after == store.path.read_bytes()
        finally:
            wb.close()
