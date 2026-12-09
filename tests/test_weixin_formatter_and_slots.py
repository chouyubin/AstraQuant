import re

from aq_next.weixin_formatter import MOBILE_LIMIT, report_page, report_preview
from aq_next.weixin_session_state import resolve_reference


def test_mobile_report_preview_keeps_numbers_and_pages():
    run_id = "DEADBEEFDEADBEEF"
    report = ("### 只读结论\n|证券|价格|来源|时间|状态|\n|---|:---:|---|---|---|\n"
              "|002023.SZ|10.01|样本|15:00|只读|\n" + "长报告" * 500 + "\n最后一个风险")
    preview = report_preview("日线研究", run_id, report)
    assert len(preview) <= MOBILE_LIMIT and f"详情 #{run_id}" in preview
    assert "002023.SZ · 10.01 · 样本 · 15:00 · 只读" in preview
    assert "|---|" not in preview
    texts = []
    for i in range(10):
        page, more = report_page(run_id, report, i)
        assert page and len(page) <= MOBILE_LIMIT and re.search(r"\d+/\d+", page)
        texts.append(page)
        if not more:
            break
    assert "最后一个风险" in texts[-1] and "已到报告末页" in texts[-1]
    assert report_page(run_id, report, len(texts)) == (None, False)


def test_reference_explicit_reads_and_watchlist_do_not_rewrite_orders():
    pool = ["002023.SZ", "601899.SH"]
    assert resolve_reference("看下它走势", pool[:1]) == (pool[:1], "走势")
    assert resolve_reference("看下它走势", pool) == ([], "走势")
    assert resolve_reference("把第2只加自选", pool) == (pool[1:], "watchlist")
    assert resolve_reference("看下1,2行情", pool) == (pool, "行情")
    assert resolve_reference("把1,3加自选", pool) == ([], "watchlist")
    assert resolve_reference("买它100股", pool) is None
    for text in ("它还能拿吗", "还能拿吗？", "能拿吗", "还能持有吗", "这只还能持有吗？"):
        assert resolve_reference(text, pool[:1]) == (pool[:1], "持有风险")
        assert resolve_reference(text, pool) == ([], "持有风险")
        assert resolve_reference(text, []) == ([], "持有风险")
    for text in ("把它卖了", "它还能拿吗？帮我加仓", "把它加仓到10%"):
        assert resolve_reference(text, pool[:1]) is None


def test_report_pages_are_bound_to_thread():
    from aq_next.personal_weixin import PersonalWeixin

    state = {"thread": "bound"}
    run_id = "DEADBEEFDEADBEEF"

    def lookup(requested, thread):
        return "样本" * 500 if (requested, thread) == (run_id, "bound") else None

    first = PersonalWeixin._report_reply(state, f"详情 #{run_id}", lookup)
    assert "1/3" in first
    second = PersonalWeixin._report_reply(state, "下一页", lookup)
    assert "2/3" in second
    state["thread"] = "rebound"
    assert "没有正在阅读" in PersonalWeixin._report_reply(state, "下一页", lookup)
    assert "没有可回看" in PersonalWeixin._report_reply(state, f"详情 #{run_id}", lookup)


def test_authenticated_bridge_resolves_recent_watchlist_without_global_guess(tmp_path, monkeypatch):
    import json
    from datetime import datetime, timedelta, timezone
    from pathlib import Path

    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from test_personal_weixin import http_sandbox, post

    with http_sandbox(tmp_path) as (wb, url, csrf):
        wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
        store = wb._local_sandbox_store()
        team = SandboxMultiAgentStore(tmp_path, store.account_id)
        team.add_watchlist_items([{"symbol": "002023.SZ"}, {"symbol": "601899.SH"}])
        prefix = "/api/personal-weixin/"
        code, enabled = post(url, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert code == 200, enabled
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

        def send(mid, txt):
            status, body = post(url, prefix + "bridge/message",
                                {"account_id": "wx-fixture", "sender_id": "owner", "message_id": mid, "text": txt},
                                Authorization=f"Bearer {token}")
            assert status == 200, body
            return body["text"]

        send("pair", "绑定 " + enabled["pairing_code"])
        assert "无法确定" in send("before", "把第2只加自选")
        snapshot = send("list", "查询自选")
        assert "002023.SZ" in snapshot and "601899.SH" in snapshot
        assert "无法确定" in send("ambiguous", "看下它走势")
        team.remove_watchlist_items(["601899.SH"])
        assert "无法确定" not in send("add", "把第2只加自选")
        assert "601899.SH" in {row["symbol"] for row in team.status()["watchlist_items"]}
        assert "无法确定" in send("ambiguous-holding", "还能拿吗？")
        moment = [datetime.now(timezone.utc)]

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return moment[0].astimezone(tz) if tz else moment[0].replace(tzinfo=None)

        monkeypatch.setattr("aq_next.workbench.datetime", Clock)
        team.remove_watchlist_items(["601899.SH"])
        assert "002023.SZ" in send("record-single", "查询自选")
        actual = wb._execute_sandbox_console
        queries = []

        def console(action, body, *args, **kwargs):
            if body["message"].endswith("持有风险"):
                queries.append(body["message"])
                return {"kind": "STATUS", "summary": "只读持有风险"}
            return actual(action, body, *args, **kwargs)

        monkeypatch.setattr(wb, "_execute_sandbox_console", console)
        moment[0] += timedelta(minutes=29, seconds=59)
        assert "只读持有风险" in send("fresh-holding", "它还能拿吗")
        assert queries == ["查询002023.SZ的持有风险"]
        moment[0] += timedelta(seconds=2)
        assert "无法确定" in send("expired-holding", "还能持有吗")
        assert len(queries) == 1
        assert store.status()["orders"] == []
        wb.close()


def test_phone_card_prioritizes_time_scope_risk_and_read_only_even_for_long_report():
    run_id = "DEADBEEFDEADBEEF"
    report = ("长解释" * 600 + "\n未获全市场覆盖证明，本轮仅筛授权自选：有效行情覆盖 2/4 只。"
              "\n1. 样本（002023.SZ）· 参考价 10.01 元 · 量价时点 2026-12-08T14:57:00+08:00 · 隔离样本"
              "\n失效条件：来源资格未证，结论不可延用。")
    for clock, label in (("14:58", "盘中观察参考"), ("15:30", "盘后收盘参考（非现价）")):
        result = report_preview("短线研究", run_id, {
            "summary": report, "status": "COMPLETED", "executed_at": f"2026-12-08T{clock}:00+08:00",
        })
        before_body = result.split("长解释")[0]
        assert all(part in before_body for part in (
            f"#{run_id}", "14:57", label, "授权自选，行情覆盖 2/4", "只读研究，不下单", "来源资格未证",
        ))
        assert "止损" not in result and len(result) <= MOBILE_LIMIT
    no_evidence = report_preview("隔离报告", run_id, "无已确认数据。")
    assert "数据时点：未核实" in no_evidence and "失效／未证风险" in no_evidence


def test_phone_failure_card_is_one_action_without_debug_payload():
    run_id = "DEADBEEFDEADBEEF"
    result = report_preview(r"C:\Users\private", run_id, {
        "status": "FAILED", "summary": "Traceback (most recent call last): synthetic-super-secret",
        "model_diagnostic": {"error_code": "AUTH_INVALID"},
    })
    assert result.count("AUTH_INVALID") == 1 and result.count("核对该模型连接") == 1
    assert all(part in result for part in (run_id, "只读研究", "数据时点", "失效／未证风险"))
    assert not any(part in result for part in ("Traceback", "synthetic-super-secret", "private"))
