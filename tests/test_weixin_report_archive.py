import pytest

from datetime import datetime, timedelta, timezone

from aq_next.research.weixin_report_archive import read_report, retain_read_only_report
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks, run_due_scheduled_tasks

NOW = datetime.now(timezone.utc)


def test_bound_report_survives_rolling_cache_and_reopen(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "qa")
    task = manage_scheduled_tasks(
        team, {"action": "create", "goal": "只读测试", "name": "只读测试",
               "schedule_kind": "daily", "run_time": "15:00"}, now=NOW,
    )["task"]
    manage_scheduled_tasks(team, {"action": "pause", "task_id": task["task_id"]}, now=NOW)
    ids = []
    first_summary = "第一份报告 " + "隔离长报告" * 300
    for i in range(12):
        at = NOW + timedelta(seconds=i)
        result = manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]}, now=at,
                                         origin_channel="weixin", weixin_delivery_thread="owned-thread",
                                         run_agent=lambda _: pytest.fail("must not run inline"))
        run_due_scheduled_tasks(team, run_agent=lambda _: {"reply": first_summary if i == 0 else "后续报告"}, now=at)
        ids.append(result["run"]["run_id"])
    reopened = SandboxMultiAgentStore(tmp_path, "qa")
    assert len(reopened.status()["scheduled_task_runs"]) == 10
    assert ids[0] not in {row["run_id"] for row in reopened.status()["scheduled_task_runs"]}
    assert read_report(reopened, ids[0], "owned-thread", now=NOW + timedelta(minutes=1)) == first_summary
    assert read_report(reopened, ids[0], "new-thread", now=NOW + timedelta(minutes=1)) is None
    assert read_report(reopened, ids[0], "owned-thread", now=NOW + timedelta(days=31)) is None
    assert read_report(SandboxMultiAgentStore(tmp_path, "other"), ids[0], "owned-thread") is None


def test_archive_cannot_accept_finance_or_sensitive_reports():
    state = {}
    candidate = {"run_id": "ABCDEF0101010101", "status": "COMPLETED",
                 "origin_mode": "scheduled", "notify_weixin": True, "summary": "正常摘要"}
    retain_read_only_report(state, candidate, research_only=False, now=NOW)
    retain_read_only_report(state, {**candidate, "summary": r"C:\Users\private\account"}, research_only=True, now=NOW)
    assert not state
    retain_read_only_report(state, candidate, research_only=True, now=NOW)
    retain_read_only_report(state, candidate, research_only=True, now=NOW)
    assert len(state["weixin_report_archive"]) == 1
