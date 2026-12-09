import json
from pathlib import Path

from aq_next.weixin_confirmation_gate import begin_hard_confirmation, hard_ticket
from aq_next.weixin_intent_router import route_weixin
from test_personal_weixin import confirm_text, http_sandbox, post, sandbox_market_clock


def test_gate_has_literal_expiry_and_durable_claim():
    ticket = hard_ticket(10)
    calls = []
    assert begin_hard_confirmation(ticket, "0123", 99, lambda: calls.append(True)) is None
    assert "结果待核对" in begin_hard_confirmation(ticket, "0123", 99, lambda: calls.append(False))
    assert "过期" in begin_hard_confirmation(hard_ticket(10), "0123", 100, lambda: calls.append(False))
    assert calls == [True]


def test_intent_and_bridge_balance_read_order_confirmation(monkeypatch, tmp_path, sandbox_market_clock):
    from aq_next import sandbox_chat_router, sandbox_session_dispatcher

    assert route_weixin("查持仓") == "L0"
    assert route_weixin("查看海特高新现价") == "L0"
    assert route_weixin("分析海特高新公告") == "L1"
    assert route_weixin("立即运行定时任务") == "L2"

    def forbidden(*_, **__):
        raise AssertionError("Known L0 query must not call a model")

    monkeypatch.setattr(sandbox_session_dispatcher, "predict_dispatch", forbidden)
    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY", "as_of": "fixture",
    })
    with http_sandbox(tmp_path) as (wb, url, csrf):
        wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
        store = wb._local_sandbox_store()
        prefix = "/api/personal-weixin/"
        rc, enabled = post(url, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert rc == 200, enabled
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

        def send(mid, text):
            code, body = post(url, prefix + "bridge/message",
                              {"account_id": "wx", "sender_id": "owner", "message_id": mid, "text": text},
                              Authorization=f"Bearer {token}")
            assert code == 200, body
            return body["text"]

        send("bind", "绑定 " + enabled["pairing_code"])
        assert "100000.00" in send("balance", "查余额")
        assert "参考价" in send("quote", "查看海特高新现价")
        assert "持仓" in send("holdings", "查询持仓")
        assert "成交" in send("fills", "查询成交")
        denied = send("impossible", "买入 海特高新 100000股 限价10元")
        assert "回复：确认 " not in denied and not store.status()["orders"]
        expired = confirm_text(send("will-expire", "买入 海特高新 100股 限价10元"))
        from types import SimpleNamespace
        from aq_next import personal_weixin
        expires_at = wb.personal_weixin._read()["orders"][expired.split()[-1]]["expires_at"]
        with monkeypatch.context() as elapsed:
            elapsed.setattr(personal_weixin, "time", SimpleNamespace(time=lambda: expires_at + 1))
            assert "过期" in send("expired-test", expired)
        card = send("draft", "买入 海特高新 100股 限价10元")
        confirmation = confirm_text(card)
        assert not store.status()["orders"]
        assert "四位确认码" in send("bare", "确认")
        unknown = f"{(int(confirmation.split()[-1]) + 1) % 10000:04d}"
        while unknown in wb.personal_weixin._read()["orders"]:
            unknown = f"{(int(unknown) + 1) % 10000:04d}"
        assert "未找到确认码" in send("wrong", "确认 " + unknown)
        receipt = send("right", confirmation)
        assert "SBX-O-" in receipt and send("replay-new-id", confirmation) == receipt
        assert len(store.status()["orders"]) == 1 and not store.status()["fills"]
        wb.close()


def test_read_only_evidence_cannot_change_sandbox_control_or_money(tmp_path):
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.sandbox_agent_tools import build_business_tools
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    store = LocalSandboxStore(tmp_path, "fixture")
    store.enable(initial_cash="100000")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    controls = build_business_tools(store, team, {}, {"message": "生成公告研究报告"}, channel="weixin")
    before = store.path.read_bytes()
    team_before = team.status()
    # A research request remains research even if the planner suggests unrelated changes.
    checks = [
        controls["save_research_note_or_preference"](kind="note", text="普通合成笔记"),
        controls["sandbox_lifecycle_control"](action="pause"),
    ]
    assert all(row["ok"] is False for row in checks)
    assert before == store.path.read_bytes() and team.status() == team_before


def test_hard_confirmation_binds_account_pairing_and_immutable_command_scope():
    from aq_next.weixin_confirmation_gate import bind_hard_ticket

    scope = ("simulation", "weixin-account", "bound-owner", "pairing-generation")
    changed = [("other-account", *scope[1:]), (*scope[:2], "different-sender", scope[-1]),
               (*scope[:3], "new-pairing")]
    body = bind_hard_ticket({**hard_ticket(10), "command": "reviewed-command", "payload": {"quantity": 100}},
                            scope=scope)
    writes = []
    for other in changed:
        assert "未执行" in begin_hard_confirmation(dict(body), "0123", 30, lambda: writes.append("write"), scope=other)
    different = {**body, "payload": {"quantity": 200}}
    assert "未执行" in begin_hard_confirmation(different, "0123", 30, lambda: writes.append("write"), scope=scope)
    assert writes == []
    assert begin_hard_confirmation(body, "0123", 30, lambda: writes.append("claim"), scope=scope,
                                   request_id="confirmed-message") is None
    assert body["confirmation_request_id"] == "confirmed-message"
    assert "结果待核对" in begin_hard_confirmation(body, "0123", 200, lambda: writes.append("replay"), scope=scope)
    assert writes == ["claim"]
