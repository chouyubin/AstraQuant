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
        assert store.status()["orders"] == []
        wb.close()
