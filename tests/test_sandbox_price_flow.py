from decimal import Decimal
import sqlite3
from datetime import datetime
from zoneinfo import ZoneInfo

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, fetch_market_context, run_observation_cycle
from aq_next.workbench import Workbench
from test_local_sandbox_paper import _observed_book
from test_personal_chat_connection_snapshot import _open_host
from test_sandbox_price_rule_engine import _freeze_price_rule_clock


def test_mark_and_chart_fallback_keep_original_quote_time():
    stock = "002023.SZ"
    options = {"symbol": stock, "allow_network": False}
    held = {"positions": [{"symbol": stock, "last_price": "8.18"}]}
    saved = fetch_market_context(**options, sandbox_snapshot=held)
    assert (saved["last_price"], saved["source"], saved["as_of"]) == ("8.18", "SANDBOX_LAST_MARK", "")
    hint = {"symbol": stock, "last_price": "8.20", "as_of": "2026-12-04T14:31:00+08:00"}
    chart = fetch_market_context(**options, market_hint=hint)
    assert (chart["last_price"], chart["as_of"]) == ("8.20", hint["as_of"])
    hint.pop("as_of")
    assert fetch_market_context(**options, market_hint=hint)["as_of"] == ""


def test_desktop_rule_preview_cold_confirm_weixin_notification_and_cross_thread_query(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    store = LocalSandboxStore(profile, "flow-account")
    monkeypatch.setattr(Workbench, "_local_sandbox_store", lambda _: store)

    def send(http, thread, key, message):
        code, result = http.post("local_sandbox_dispatch", {
            "thread_id": thread, "command_key": key, "message": message, "allow_network_quotes": False,
        })
        assert code == 200, result
        return result

    with _open_host(profile) as (http, _):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        first, second = [http.post("home_thread_create", {"scope": "sandbox", "title": title})[1]["thread"]["thread_id"]
                         for title in ("规则草稿", "跨端查账")]
        card = send(http, first, "preview-1", "今天 002023.SZ 跌破 8 元时提醒我一次")
        assert card["kind"] == "RULE_CONFIRM", card.get("summary")
        confirm = card["confirmation"]["confirmation_text"]
        assert send(http, second, "wrong-thread", confirm)["kind"] == "RULE_STATUS"
        assert not store.status()["orders"]

    with _open_host(profile) as (http, _):
        created = send(http, first, "confirm-1", confirm)
        assert created["kind"] == "RULE_RECEIPT", created.get("summary")
        rule_id = created["price_rule"]["rule"]["rule_id"]
        assert send(http, first, "confirm-1", confirm)["price_rule"]["rule"]["rule_id"] == rule_id
        queried = send(http, second, "list-1", "查看价格规则列表")
        assert rule_id in queried["summary"]
        team = SandboxMultiAgentStore(profile, store.account_id)
        moment = datetime.now(ZoneInfo("Asia/Shanghai"))
        for price in ("8.01", "7.99"):
            market = {"as_of": moment.isoformat(), "last_price": price, "source": "FIXTURE"}
            team.evaluate_price_rules("002023.SZ", Decimal(price), sandbox_store=store,
                                      market=market, moment=moment, allow_auto_trade=False)
        event_owner = type("Owner", (), {"root": profile})()
        notifications = Workbench._personal_weixin_events(event_owner, store)
        assert len([msg for msg in notifications.values() if rule_id in msg and "7.99" in msg]) == 1
        history = send(http, second, "history", f"查看规则 {rule_id} 执行记录")
        assert history["kind"] == "RULE_HISTORY"
        assert any(row["outcome"] == "ALERTED" and row["rule_id"] == rule_id for row in history["history"])
        assert not store.status()["orders"]


def test_confirmed_spoken_rule_through_patrol_to_one_fill_and_reopened_ledger(tmp_path, monkeypatch):
    moment = _freeze_price_rule_clock(monkeypatch)
    profile = tmp_path / "profile"
    owner = "patrol-flow"
    store = LocalSandboxStore(profile, owner)
    monkeypatch.setattr(Workbench, "_local_sandbox_store", lambda _: LocalSandboxStore(profile, owner))
    with _open_host(profile) as (http, _):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        thread = http.post("home_thread_create", {"scope": "sandbox", "title": "自动模拟"})[1]["thread"]["thread_id"]

        def send(key, text):
            code, result = http.post("local_sandbox_dispatch", {
                "thread_id": thread, "command_key": key, "message": text, "allow_network_quotes": False,
            })
            assert code == 200, result
            return result

        card = send("buy-draft", "今天 002023.SZ 跌破 8 元自动买一手，只做一次")
        assert card["kind"] == "RULE_CONFIRM", card["summary"]
        created = send("buy-confirm", card["confirmation"]["confirmation_text"])
        rule_id = created["price_rule"]["rule"]["rule_id"]
        assert not store.status()["orders"]

        # Drive the ordinary patrol synchronously, independent of the wall clock or external feeds.
        team = SandboxMultiAgentStore(profile, owner)
        team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO", "trading_hours_only": False}})
        for minute, price in enumerate(("8.01", "8.00", "7.99")):
            stamp = moment.replace(minute=minute)
            run_observation_cycle(
                profile_root=profile, sandbox_store=store, team_store=team, now_dt=stamp,
                quote_fetcher=lambda symbol: {"symbol": symbol, "last_price": price, "as_of": stamp.isoformat(),
                                             "source": "FIXTURE"},
                allow_network_quotes=False,
            )
        accepted = store.status(now_dt=stamp)
        assert [order["state"] for order in accepted["orders"]] == ["PENDING"]
        assert accepted["fills"] == []

        book_time = moment.replace(minute=3)
        run_observation_cycle(
            profile_root=profile, sandbox_store=store, team_store=team, now_dt=book_time,
            quote_fetcher=lambda symbol: _observed_book(symbol, "7.98", book_time, quantity=100),
            allow_network_quotes=False,
        )
        matched = store.status(now_dt=book_time)
        assert len(matched["fills"]) == 1

    with _open_host(profile) as (http, _):
        code, snapshot = http.post("local_sandbox_status", {})
        assert code == 200, snapshot
        assert len(snapshot["orders"]) == len(snapshot["fills"]) == 1
        assert snapshot["fills"][0]["fill_id"] == matched["fills"][0]["fill_id"]
        assert snapshot["fills"][0]["quantity"] == 100
        assert snapshot["fills"][0]["fill_price"] == "7.98"
        assert snapshot["fills"][0]["execution_quote"]["as_of"] == book_time.isoformat()
        assert snapshot["orders"][0]["price_rule"]["trigger_quote"]["price"] == "7.99"
        origin = snapshot["orders"][0]["price_rule"]["terms"]["origin"]
        assert origin["thread_id"] == thread and "跌破 8 元" in origin["message"]
        with sqlite3.connect(profile / "strategy-workspace.sqlite3") as db:
            assert db.execute("SELECT content FROM strategy_messages WHERE session_id=? AND request_id=?",
                              (thread, origin["request_id"])).fetchone() == (origin["message"],)
        assert snapshot["positions"][0]["available_quantity"] == 0
        logs = snapshot["multi_agent"]["price_rules"]["execution_log"]
        recorded = [row for row in logs if row["rule_id"] == rule_id and row["outcome"] == "ORDER_SUBMITTED"]
        assert [row["order_receipt"]["order_id"] for row in recorded] == [snapshot["orders"][0]["order_id"]]
