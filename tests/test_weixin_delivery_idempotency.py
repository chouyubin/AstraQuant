from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks
from aq_next.workbench import Workbench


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
