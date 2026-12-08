from __future__ import annotations

import json
from pathlib import Path

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.workbench import Workbench
from test_personal_weixin import http_sandbox, post
from sandbox_book_fixture import fill_at_book


def _seed_long_history(profile):
    store = LocalSandboxStore(profile, "sandbox-default")
    store.enable(initial_cash="100000.00", t_plus_one=False)
    for index in range(115):
        symbol = "601899.SH" if index % 2 == 0 else "603992.SH"
        fill_at_book(store, {
            "symbol": symbol, "side": "BUY", "quantity": 100,
            "limit_price": "1.00", "reference_price": "1.00",
            "command_key": f"history-buy-{index:03d}",
        }, price="1.00")
    for index in range(3):
        fill_at_book(store, {
            "symbol": "601899.SH", "side": "SELL", "quantity": 100,
            "limit_price": "1.00", "reference_price": "1.00",
            "command_key": f"history-sell-{index:03d}",
        }, price="1.00")
    return store


def test_offline_weixin_queues_all_fills_since_cursor_and_does_not_resend_after_ack(tmp_path):
    from aq_next.personal_weixin import PersonalWeixin

    store = _seed_long_history(tmp_path / "offline")
    original = store.fills_since(None)
    assert len(original) == 118
    bridge = object.__new__(PersonalWeixin)
    persisted = []
    bridge._save = lambda state: persisted.append(len(state["deliveries"]))
    binding = {"sender_id": "owner", "account_id": "wx"}
    state = {"notifications_enabled": True, "binding": binding, "deliveries": {},
             "seen_events": [original[0]["fill_id"]]}
    def fetch(cursor):
        return {fill["fill_id"]: fill["symbol"] for fill in store.fills_since(cursor)}
    ready = bridge._poll(state, None, fetch)["deliveries"]
    assert len(ready) == 20 and len(state["deliveries"]) == 117
    first_id = ready[0]["id"]
    bridge._ack(state, {"id": first_id, "ok": True})
    bridge._poll(state, None, fetch)
    assert first_id not in state["deliveries"] and len(state["deliveries"]) == 116
    assert state["seen_events"] == [original[-1]["fill_id"]]


def test_full_order_and_fill_history_keyset_pages_filters_and_boundaries(tmp_path):
    profile = tmp_path / "profile"
    store = _seed_long_history(profile)
    raw = json.loads(store.path.read_text(encoding="utf-8"))
    assert len(raw["orders"]) == len(raw["fills"]) == 118
    assert len(store.status()["orders"]) == len(store.status()["fills"]) == 100

    page = store.history_page(kind="orders", limit=25)
    first_ids = [row["order_id"] for row in page["items"]]
    assert len(first_ids) == 25 and page["total_count"] == 118
    assert page["has_newer"] is False and page["has_older"] is True
    second = store.history_page(kind="orders", limit=25, cursor=page["older_cursor"])
    assert len(second["items"]) == 25 and second["has_newer"] is True
    assert not set(first_ids).intersection(row["order_id"] for row in second["items"])
    back = store.history_page(kind="orders", limit=25, cursor=second["newer_cursor"])
    assert [row["order_id"] for row in back["items"]] == first_ids

    all_ids = []
    cursor = None
    while True:
        current = store.history_page(kind="fills", limit=27, cursor=cursor)
        all_ids.extend(row["fill_id"] for row in current["items"])
        cursor = current["older_cursor"]
        if cursor is None:
            assert current["has_older"] is False
            break
    assert len(all_ids) == len(set(all_ids)) == 118
    assert set(all_ids) == {row["fill_id"] for row in raw["fills"]}

    filtered = store.history_page(kind="orders", limit=20, symbol="603992.SH", side="BUY")
    assert filtered["total_count"] == 57
    assert all(row["symbol"] == "603992.SH" and row["side"] == "BUY" for row in filtered["items"])
    sells = store.history_page(kind="fills", limit=20, side="SELL")
    assert sells["total_count"] == 3
    assert all(row["side"] == "SELL" for row in sells["items"])
    empty = store.history_page(kind="orders", limit=20, symbol="000001.SZ", side="SELL")
    assert empty["items"] == [] and empty["older_cursor"] is empty["newer_cursor"] is None

    # A shared opaque cursor keeps its record anchor when the caller changes page size.
    cross_client_page = store.history_page(kind="orders", limit=10, cursor=page["older_cursor"])
    assert len(cross_client_page["items"]) == 10
    with pytest.raises(LocalSandboxError) as cursor_error:
        store.history_page(kind="fills", limit=25, cursor=page["older_cursor"])
    assert cursor_error.value.code == "SANDBOX_HISTORY_CURSOR_INVALID"
    with pytest.raises(LocalSandboxError) as limit_error:
        store.history_page(kind="orders", limit=0)
    assert limit_error.value.code == "SANDBOX_HISTORY_LIMIT_INVALID"


def test_workbench_and_chat_share_the_same_history_cursor(tmp_path):
    profile = tmp_path / "profile"
    store = _seed_long_history(profile)
    with ProfileLease.acquire(profile) as lease:
        workbench = Workbench(profile, profile_lease=lease)
        ui_page = workbench.execute("local_sandbox_history", {"kind": "orders", "limit": 30})
        assert len(ui_page["items"]) == 30 and ui_page["older_cursor"]
        team = SandboxMultiAgentStore(profile, "sandbox-default")
        first = dispatch_sandbox_chat(
            sandbox_store=store, team_store=team, payload={"message": "查看成交历史"},
            profile_root=profile, allow_network_quotes=False,
            llm_invoker=lambda *_args, **_kwargs: pytest.fail("history read called a model"),
        )
        assert len(first["history_page"]["items"]) == 10
        assert first["history_page"]["total_count"] == 118
        older = dispatch_sandbox_chat(
            sandbox_store=store, team_store=team, payload={"message": "下一页"},
            profile_root=profile, allow_network_quotes=False,
            thread_context={"previous_sandbox_result": first},
            llm_invoker=lambda *_args, **_kwargs: pytest.fail("history read called a model"),
        )
        assert older["history_page"]["items"][-1]["fill_id"] != first["history_page"]["items"][-1]["fill_id"]
        newer = dispatch_sandbox_chat(
            sandbox_store=store, team_store=team, payload={"message": "上一页"},
            profile_root=profile, allow_network_quotes=False,
            thread_context={"previous_sandbox_result": older},
            llm_invoker=lambda *_args, **_kwargs: pytest.fail("history read called a model"),
        )
        assert [row["fill_id"] for row in newer["history_page"]["items"]] == [
            row["fill_id"] for row in first["history_page"]["items"]
        ]
        filtered = dispatch_sandbox_chat(
            sandbox_store=store, team_store=team,
            payload={"message": "查看 603992.SH 买入成交历史"},
            profile_root=profile, allow_network_quotes=False,
            llm_invoker=lambda *_args, **_kwargs: pytest.fail("history read called a model"),
        )
        assert filtered["history_page"]["total_count"] == 57
        assert all(row["symbol"] == "603992.SH" and row["side"] == "BUY"
                   for row in filtered["history_page"]["items"])


def test_personal_weixin_uses_shared_cursor_and_filters_without_external_messaging(tmp_path):
    profile = tmp_path / "profile"
    _seed_long_history(profile)
    prefix = "/api/personal-weixin/"
    with http_sandbox(profile) as (workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
        connection = json.loads(Path(enabled["connection_file"]).read_text())
        bearer = {"Authorization": f"Bearer {connection['token']}"}

        def message(command, text):
            return post(base, prefix + "bridge/message", {
                "account_id": "sandbox-history-test", "sender_id": "isolated-history-test",
                "message_id": command, "text": text,
            }, **bearer)

        assert message("pair", "绑定 " + enabled["pairing_code"])[0] == 200
        rc, first = message("history-first", "查看成交历史")
        assert rc == 200 and "共 118 条" in first["text"]
        rc, second = message("history-older", "下一页")
        assert rc == 200 and "共 118 条" in second["text"]
        thread = workbench.personal_weixin._read()["thread"]
        history = workbench.strategy_store.open_home_thread(
            account_id="sandbox:sandbox-default", thread_id=thread, limit=20,
        )
        pages = [
            row["evidence"]["sandbox_chat_result"]["history_page"]
            for row in history["items"]
            if isinstance(row["evidence"].get("sandbox_chat_result"), dict)
            and row["evidence"]["sandbox_chat_result"].get("history_page")
        ]
        assert len(pages) == 2
        assert pages[1]["items"][0]["fill_id"] != pages[0]["items"][0]["fill_id"]
        ui_page = workbench.execute("local_sandbox_history", {
            "kind": "fills", "limit": 30, "cursor": pages[0]["older_cursor"],
        })
        assert ui_page["items"][0]["fill_id"] == pages[1]["items"][0]["fill_id"]
        rc, filtered = message("history-filter", "查看 603992.SH 买入成交历史")
        assert rc == 200 and "603992.SH" in filtered["text"]
        filtered_page = workbench.strategy_store.open_home_thread(
            account_id="sandbox:sandbox-default", thread_id=thread, limit=20,
        )["items"][-1]["evidence"]["sandbox_chat_result"]["history_page"]
        assert filtered_page["total_count"] == 57
        assert all(row["symbol"] == "603992.SH" and row["side"] == "BUY"
                   for row in filtered_page["items"])
