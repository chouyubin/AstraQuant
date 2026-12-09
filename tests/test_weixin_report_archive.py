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


def test_both_run_modes_share_account_archive_with_provenance_and_zero_read_writes(tmp_path):
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.research.weixin_report_archive import inspect_report
    from aq_next.workbench import Workbench

    with ProfileLease.acquire(tmp_path) as lease:
        wb = Workbench(tmp_path, profile_lease=lease)
        sandbox = wb._local_sandbox_store()
        team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
        at = NOW.replace(second=0, microsecond=0)
        task = manage_scheduled_tasks(team, {"action": "create", "goal": "隔离样本",
            "schedule_kind": "daily", "calendar": "calendar_day", "run_time": at.astimezone(
                __import__("zoneinfo").ZoneInfo("Asia/Shanghai")).strftime("%H:%M"),
            "notify_weixin": True}, now=at - timedelta(minutes=1))["task"]
        summary = f"002023.SZ 最新参考价 10.01 元（fixture，{at.isoformat()}）"
        result = {"reply": summary, "verified_prices": {"002023.SZ": "10.01"},
                  "tool_trace": [{"tool": "get_quote", "ok": True, "summary": "private payload discarded"}]}
        [timed] = run_due_scheduled_tasks(team, run_agent=lambda _: result, now=at)
        run_now = manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]}, now=at,
                                         origin_channel="weixin", weixin_delivery_thread="owner", notify_weixin=False,
                                         run_agent=lambda _: pytest.fail("should queue"))["run"]
        run_due_scheduled_tasks(team, run_agent=lambda _: result, now=at)
        capture = lambda: {p.relative_to(tmp_path): p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}
        before = capture()
        for run, mode in ((timed, "scheduled"), (run_now, "run_now")):
            rid = run["run_id"]
            assert read_report(team, rid, "owner", now=at) == summary
            out = wb.execute("local_sandbox_research_report_read", {"account_id": sandbox.account_id, "run_id": rid})
            assert out["status"] == "FOUND" and out["report"]["origin_mode"] == mode
            assert out["account_id"] == sandbox.account_id and out["execution_authority"] is False
            assert out["report"]["summary"] == summary
            [quote] = out["report"]["observations"]
            assert quote == {"symbol": "002023.SZ", "field": "最新参考价", "value": "10.01",
                             "source": "fixture", "observed_at": at.isoformat()}
            assert out["report"]["evidence"] == [{"tool": "get_quote", "ok": True}]
            assert inspect_report(team, rid, requested_account_id=sandbox.account_id,
                                  now=at + timedelta(days=31))["status"] == "EXPIRED"
        assert wb.execute("local_sandbox_research_report_read", {
            "account_id": "unowned", "run_id": timed["run_id"]}) == {"status": "ACCOUNT_MISMATCH"}
        assert inspect_report(SandboxMultiAgentStore(tmp_path, "other"), timed["run_id"],
                              requested_account_id="other", now=at)["status"] == "NOT_FOUND"
        assert read_report(team, run_now["run_id"], "different-thread", now=at) is None
        assert capture() == before
        wb.close()
