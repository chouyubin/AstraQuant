"""Tests for opt-in local sandbox simulated paper trading (no broker / no live capital)."""

from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from io import BytesIO
from threading import Thread
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlparse
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import pytest

from aq_next.desktop import start_backend
from aq_next.local_sandbox_paper import (
    LocalSandboxError,
    LocalSandboxStore,
    estimate_ashare_fees,
    normalize_ashare_symbol,
)
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.sandbox_execution_quote import read_execution_quote
from sandbox_book_fixture import fill_at_book
from aq_next.web import handler_for_bootstrap
from test_account_review_http import _csrf_token, _post


_STAGE_ONE_SESSION = datetime(2026, 12, 4, 10, 30, tzinfo=ZoneInfo("Asia/Shanghai"))


def _freeze_sandbox_clock(monkeypatch, at):
    clock = {"now": at}
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", lambda: clock["now"].isoformat())
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", lambda: clock["now"].date().isoformat())
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: clock["now"])
    return clock


def _observed_book(symbol, price, moment, *, side="BUY", quantity=1000):
    price = Decimal(str(price))
    tick = Decimal("0.01")
    bid = price if side == "SELL" else price - tick
    ask = price if side == "BUY" else price + tick
    return {
        "quote": {"last": str(price), "as_of": moment.isoformat()},
        "data": {"origin": "TEST_ORDER_BOOK", "execution_evidence": True, "sandbox_execution_authorized": True},
        "execution_quote": {
            "kind": "ORDER_BOOK", "quantity_unit": "SHARE", "price_unit": "CNY", "adjustment_mode": "RAW",
            "symbol": symbol, "source": "TEST_ORDER_BOOK", "as_of": moment.isoformat(),
            "trade_date": moment.date().isoformat(),
            "session": "CONTINUOUS_AM" if moment.hour < 12 else "CONTINUOUS_PM",
            "observation_id": f"{symbol}-{side}-{moment.isoformat()}",
            "bid": {"price": str(bid), "available_quantity": quantity},
            "ask": {"price": str(ask), "available_quantity": quantity},
        },
    }


def _match_approved_order(profile, result, price, clock):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_observation_cycle

    account = result["sandbox"]["account_id"]
    store = LocalSandboxStore(profile, account)
    order = result["order"]
    clock["now"] += timedelta(seconds=1)
    observation = run_observation_cycle(
        sandbox_store=store, team_store=SandboxMultiAgentStore(profile, account), pending_only=True,
        now_dt=clock["now"], allow_network_quotes=False,
        quote_fetcher=lambda symbol: _observed_book(
            symbol, price, clock["now"], side=order["side"], quantity=order["quantity"],
        ),
    )
    receipt = store.order_receipt(order["order_id"])
    assert receipt["status"] == "FILLED"
    return {**receipt, "sandbox": observation["sandbox"]}


def test_ashare_directory_extracts_only_evidenced_mentions_and_reports_unknowns():
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver, normalize_ashare_code_or_symbol

    resolver = AshareSymbolResolver(allow_network=False)
    for text in ("松霖科技 紫金矿业 海特高新帮我关注并添加这三只企业的股票", "帮我添加松霖科技、紫金矿业和002023.SZ"):
        mentions = resolver.extract_mentions_from_text(text)
        assert [row["symbol"] for row in mentions["resolved"]] == ["603992.SH", "601899.SH", "002023.SZ"]
        assert mentions["ambiguous"] == mentions["unresolved"] == []
    assert resolver.extract_mentions_from_text("把海特高新止损改到6%") == {
        "resolved": [{"symbol": "002023.SZ", "name": "海特高新", "board": "SZ"}], "ambiguous": [], "unresolved": [],
    }
    for text in ("帮我关注并添加这三只企业的股票", "帮我添加三只企业的股票", "把持仓止损改到6%", "600519.HK", "CN.HK.600519"):
        assert resolver.extract_mentions_from_text(text) == {"resolved": [], "ambiguous": [], "unresolved": []}
    mentions = resolver.extract_mentions_from_text("帮我添加松霖科技和火星智造科技有限公司")
    assert [row["symbol"] for row in mentions["resolved"]] == ["603992.SH"]
    assert mentions["unresolved"] == [resolver.resolve_query("火星智造科技有限公司")]
    assert mentions["unresolved"][0]["status"] == "UNRESOLVED"
    assert resolver.resolve_query(" 贵州・茅台 股份有限公司 ")["match"]["symbol"] == "600519.SH"
    assert resolver.lookup_name("CN.SH.603992") == "松霖科技"
    assert resolver.resolve_query("603992")["match"]["symbol"] == "603992.SH"
    assert resolver.resolve_query("600123.SH")["status"] == "UNRESOLVED"
    assert normalize_ashare_code_or_symbol("832566.BJ") == "832566.BJ"
    assert normalize_ashare_code_or_symbol("CN.SZ.603992") is None


def test_ashare_directory_cache_retains_coverage_aliases_and_equal_rank_ambiguity(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver

    resolver = AshareSymbolResolver(tmp_path, allow_network=False, directory_fetcher=lambda: [
        {"symbol": "600701.SH", "name": "海云科技", "aliases": ["云科"]},
        {"symbol": "600702.SH", "name": "海云设备"},
        {"symbol": "832566.BJ", "name": "测试北交"},
    ])
    result = resolver.resolve_query("海云")
    assert result["status"] == "AMBIGUOUS" and result["match"] is None
    assert {item["symbol"] for item in result["candidates"]} == {"600701.SH", "600702.SH"}
    assert resolver.extract_mentions_from_text("请添加海云")["ambiguous"] == [result]
    assert resolver.resolve_query("海云科技")["match"]["symbol"] == "600701.SH"
    assert resolver.search_by_keyword("云科", limit=1)[0]["symbol"] == "600701.SH"
    assert (tmp_path / "local-sandbox" / "ashare-directory-cache.json").is_file()
    restarted = AshareSymbolResolver(tmp_path, allow_network=False)
    assert restarted.lookup_name("832566") == "测试北交"
    assert restarted.resolve_query("云科")["match"]["symbol"] == "600701.SH"
    assert restarted.lookup_name("601899.SH") == "紫金矿业"


def test_ashare_directory_paginates_sh_sz_bj_before_publishing(tmp_path, monkeypatch):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.data import market_transport

    rows = [
        {"f12": "600701", "f13": 1, "f14": "测试上海"},
        {"f12": "300701", "f13": 0, "f14": "测试深圳"},
        {"f12": "832566", "f13": 0, "f14": "测试北交"},
        {"f12": "600702", "f13": 0, "f14": "交易所不匹配"},
        *({"f12": f"{601000 + index:06d}", "f13": 1, "f14": f"受控挂牌{index:04d}"} for index in range(5000)),
    ]
    requested = []

    def open_directory(request, *, timeout):
        url = urlparse(request.full_url)
        assert url.hostname == "push2.eastmoney.com" and url.path == "/api/qt/clist/get"
        assert 0 < timeout <= 12
        page = int(parse_qs(url.query)["pn"][0])
        requested.append(page)
        return BytesIO(json.dumps({"data": {"total": len(rows), "diff": rows[(page - 1) * 100:page * 100]}}).encode())

    monkeypatch.setattr(market_transport, "open_market_url", open_directory)
    resolver = AshareSymbolResolver(tmp_path)
    assert resolver.lookup_name("300701.SZ") == "测试深圳"
    assert resolver.lookup_name("832566.BJ") == "测试北交"
    restarted = AshareSymbolResolver(tmp_path)
    assert restarted.lookup_name("600701.SH") == "测试上海"
    assert restarted.lookup_name("605999.SH") == "受控挂牌4999"
    assert restarted.lookup_name("600702.SH") == ""
    assert sorted(requested) == list(range(1, 52))


def test_symbol_normalization_and_ashare_fees():
    assert normalize_ashare_symbol("002023.sz") == "002023.SZ"
    assert normalize_ashare_symbol("CN.SH.600519") == "600519.SH"
    assert normalize_ashare_symbol("600519") == "600519.SH"
    assert normalize_ashare_symbol("300750") == "300750.SZ"
    assert normalize_ashare_symbol("830799") == "830799.BJ"
    with pytest.raises(LocalSandboxError) as exc:
        normalize_ashare_symbol("AAPL")
    assert exc.value.code == "SANDBOX_SYMBOL_INVALID"

    buy_fees = estimate_ashare_fees("BUY", Decimal("10000.00"))
    assert buy_fees["commission"] == Decimal("5.00")  # min ¥5
    assert buy_fees["transfer_fee"] == Decimal("0.10")
    assert buy_fees["stamp_duty"] == Decimal("0.00")
    assert buy_fees["total"] == Decimal("5.10")

    sell_fees = estimate_ashare_fees("SELL", Decimal("10000.00"))
    assert sell_fees["stamp_duty"] == Decimal("5.00")
    assert sell_fees["total"] == Decimal("10.10")


def test_close_position_replays_after_reopen_and_rejects_conflicting_orders(tmp_path, monkeypatch):
    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION - timedelta(days=1))
    store = LocalSandboxStore(tmp_path, "acct-close")
    store.enable()
    purchase = {"command_key": "buy", "symbol": "002023.SZ", "side": "BUY",
                "quantity": 200, "limit_price": "8.00"}
    fill_at_book(store, purchase, price="8.00", at=clock["now"])
    clock["now"] = _STAGE_ONE_SESSION
    close = {"command_key": "close", "symbol": "002023.SZ", "limit_price": "8.20"}
    accepted = store.close_position(close)
    assert accepted["status"] == "PENDING" and accepted["cached"] is False
    filled = _match_approved_order(tmp_path, accepted, "8.20", clock)
    assert filled["status"] == "FILLED"
    assert filled["sandbox"]["positions"] == []

    reopened = LocalSandboxStore(tmp_path, "acct-close")
    for reader in (store, reopened):
        replay = reader.close_position(close)
        assert replay["cached"] is True
        assert replay["order"] == filled["order"]
        assert replay["fill"] == filled["fill"]
        assert replay["sandbox"] == filled["sandbox"]

    for conflicting in ({**close, "limit_price": "8.10"}, {**close, "command_key": "buy"}):
        with pytest.raises(LocalSandboxError) as error:
            reopened.close_position(conflicting)
        assert error.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"
    with pytest.raises(LocalSandboxError) as error:
        reopened.submit_order({**purchase, "command_key": "close"})
    assert error.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"
    assert reopened.status() == filled["sandbox"]


def test_local_sandbox_store_full_lifecycle_t1_pending_cancel_and_match(tmp_path, monkeypatch):
    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION)
    store = LocalSandboxStore(tmp_path, "acct-local-1", default_initial_cash="100000.00")
    initial = store.status()
    assert initial["status"] == "DISABLED"
    assert initial["enabled"] is False
    assert initial["broker_enabled"] is False
    assert initial["live_enabled"] is False
    assert initial["sandbox_only"] is True
    assert initial["available_cash"] == "100000.00"

    enabled = store.enable()
    assert enabled["status"] == "ACTIVE"
    assert enabled["enabled"] is True
    assert enabled["active"] is True

    # Preview BUY with qualified opposing liquidity without mutating the account.
    book = read_execution_quote(_observed_book("002023.SZ", "8.04", clock["now"]))
    preview = store.preview_order({
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 1000,
        "limit_price": "8.05",
        "reference_price": "8.04",
    }, execution_quote=book)
    assert preview["expected_state"] == "FILLED"
    assert preview["expected_fill_price"] == "8.04"
    assert preview["notional"] == "8040.00"
    assert preview["fees"]["commission"] == "5.00"
    assert store.status()["available_cash"] == "100000.00"

    # Lot size validation
    with pytest.raises(LocalSandboxError) as bad_lot:
        store.submit_order({"symbol": "002023.SZ", "side": "BUY", "quantity": 150, "limit_price": "8.05"})
    assert bad_lot.value.code == "SANDBOX_LOT_SIZE_REQUIRED"

    # Insufficient cash validation
    with pytest.raises(LocalSandboxError) as no_cash:
        store.submit_order({"symbol": "600519.SH", "side": "BUY", "quantity": 100, "limit_price": "1500.00"})
    assert no_cash.value.code == "SANDBOX_INSUFFICIENT_CASH"

    # Qualified ask improves the execution price for the accepted DAY order.
    buy_payload = {
        "command_key": "buy-1",
        "symbol": "CN.SZ.002023",
        "side": "BUY",
        "quantity": 1000,
        "limit_price": "8.05",
        "reference_price": "8.04",
        "quote_source": "LOCAL_RETAINED_DAILY",
    }
    accepted = store.submit_order(buy_payload)
    assert accepted["status"] == "PENDING" and accepted["cached"] is False
    buy_res = _match_approved_order(tmp_path, accepted, "8.04", clock)
    assert buy_res["status"] == "FILLED"
    assert buy_res["order"]["fill_price"] == "8.04"
    assert buy_res["sandbox"]["available_cash"] == "91954.92"  # 100000 - (8040 + 5.00 + 0.08)
    assert buy_res["sandbox"]["position_count"] == 1
    pos = buy_res["sandbox"]["positions"][0]
    assert pos["symbol"] == "002023.SZ"
    assert pos["quantity"] == 1000
    assert pos["available_quantity"] == 0
    assert pos["t1_locked_quantity"] == 1000

    # Idempotent replay on same command_key
    replay = store.submit_order({
        "command_key": "buy-1",
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 1000,
        "limit_price": "8.05",
        "reference_price": "8.04",
    })
    assert replay["cached"] is True
    assert replay["sandbox"]["positions"][0]["quantity"] == 1000

    # Same-day SELL blocked by T+1
    with pytest.raises(LocalSandboxError) as t1_err:
        store.submit_order({"symbol": "002023.SZ", "side": "SELL", "quantity": 500, "limit_price": "8.50"})
    assert t1_err.value.code == "SANDBOX_T1_LOCKED"

    # Resting limit BUY below reference price -> PENDING + cancel refunds reserved cash
    pending_buy = store.submit_order({
        "command_key": "buy-pending-1",
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 500,
        "limit_price": "7.50",
        "reference_price": "8.04",
    })
    assert pending_buy["status"] == "PENDING"
    assert pending_buy["sandbox"]["pending_order_count"] == 1
    assert Decimal(pending_buy["sandbox"]["reserved_cash"]) == Decimal("3755.04")
    cancelled = store.cancel_order(pending_buy["order"]["order_id"])
    assert cancelled["status"] == "CANCELLED"
    assert cancelled["sandbox"]["reserved_cash"] == "0.00"
    assert cancelled["sandbox"]["available_cash"] == "91954.92"

    # Resting limit BUY matched when price drops to/below limit
    pending_buy2 = store.submit_order({
        "command_key": "buy-pending-2",
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 500,
        "limit_price": "7.80",
        "reference_price": "8.04",
    })
    assert pending_buy2["status"] == "PENDING"
    clock["now"] += timedelta(seconds=1)
    matched = store.update_price_and_match(
        symbol="002023.SZ",
        execution_quote=read_execution_quote(_observed_book("002023.SZ", "7.70", clock["now"], quantity=500)),
    )
    assert len(matched["matched_orders"]) == 1
    assert matched["matched_orders"][0]["fill_price"] == "7.70"
    assert matched["sandbox"]["positions"][0]["quantity"] == 1500
    assert matched["sandbox"]["reserved_cash"] == "0.00"

    # Advance day unlocks T+1 -> close_position sells all 1500 shares @ 8.50
    advanced = store.advance_day()
    assert advanced["day_offset"] == 1
    assert advanced["positions"][0]["available_quantity"] == 1500

    clock["now"] += timedelta(days=3)
    accepted_close = store.close_position({"command_key": "close-1", "symbol": "002023.SZ", "reference_price": "8.50", "limit_price": "8.50"})
    closed = _match_approved_order(tmp_path, accepted_close, "8.50", clock)
    assert closed["status"] == "FILLED"
    assert closed["sandbox"]["position_count"] == 0
    assert Decimal(closed["sandbox"]["realized_pnl"]) > Decimal("0.00")
    assert Decimal(closed["sandbox"]["total_equity"]) == Decimal(closed["sandbox"]["available_cash"])

    # Pause / Resume / Disable / Reset
    paused = store.pause()
    assert paused["status"] == "PAUSED"
    with pytest.raises(LocalSandboxError) as paused_err:
        store.submit_order({"symbol": "002023.SZ", "side": "BUY", "quantity": 100, "limit_price": "8.00"})
    assert paused_err.value.code == "SANDBOX_NOT_ACTIVE"

    resumed = store.resume()
    assert resumed["status"] == "ACTIVE"
    disabled = store.disable()
    assert disabled["status"] == "DISABLED"
    assert disabled["enabled"] is False
    reset = store.reset(initial_cash="200000.00")
    assert reset["status"] == "ACTIVE"
    assert reset["available_cash"] == "200000.00"


def _post_json(url: str, token: str, payload: dict):
    req = Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
        method="POST",
    )
    try:
        with urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def test_local_sandbox_http_routes_and_research_without_ntp_or_strict_paper(tmp_path, monkeypatch):
    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION)
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "app-data"))
    # Minimal mock OpenAI endpoint simulating a configured model service
    class MockOpenAI(BaseHTTPRequestHandler):
        def log_message(self, *_args):
            return

        def do_GET(self):
            if self.path == "/v1/models":
                body = json.dumps({"object": "list", "data": [{"id": "sandbox-test-model"}]}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length).decode("utf-8")
            req = json.loads(raw) if raw else {}
            if self.path == "/v1/chat/completions":
                body = json.dumps({
                    "id": "chatcmpl-sbx-1",
                    "object": "chat.completion",
                    "created": 1700000000,
                    "model": req.get("model", "sandbox-test-model"),
                    "choices": [{
                        "index": 0,
                        "message": {"role": "assistant", "content": "1. 沙盒观察摘要：仅本地模拟练习参考。"},
                        "finish_reason": "stop",
                    }],
                    "usage": {"prompt_tokens": 20, "completion_tokens": 15, "total_tokens": 35},
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
                return
            self.send_response(404)
            self.end_headers()

    mock_server = ThreadingHTTPServer(("127.0.0.1", 0), MockOpenAI)
    mock_thread = Thread(target=mock_server.serve_forever, daemon=True)
    mock_thread.start()
    mock_url = f"http://127.0.0.1:{mock_server.server_address[1]}/v1"

    profile = tmp_path / "profile"
    try:
        with ProfileLease.acquire(profile) as lease:
            app = create_bootstrap_application(profile, lease)
            try:
                backend = start_backend(handler=handler_for_bootstrap(app))
                try:
                    base = backend.url.rstrip("/")
                    token = _csrf_token(backend.url)
                    # 1. GET /api/workbench includes local_sandbox (disabled initially)
                    with urlopen(f"{base}/api/workbench", timeout=10) as resp:
                        state0 = json.loads(resp.read().decode("utf-8"))
                    assert state0["local_sandbox"]["status"] == "DISABLED"
                    assert state0["broker_enabled"] is False
                    assert state0["live_enabled"] is False

                    # 2. Save first model setup pointing to mock server
                    rc, saved = _post(backend.url, token, "test_and_save_first_model_setup", {
                        "command_key": "first-setup-sbx",
                        "config": {
                            "deployment": "USER_CONFIGURED_LOCAL",
                            "protocol": "openai-chat-completions",
                            "base_url": mock_url,
                            "model": "sandbox-test-model",
                        },
                    })
                    assert rc == 200, saved
                    assert saved["status"] == "SAVED"

                    # 3. Enable local sandbox & place an order without starting strict Paper or NTP
                    rc, enabled = _post(backend.url, token, "local_sandbox_enable", {})
                    assert rc == 200, enabled
                    assert enabled["status"] == "ACTIVE"

                    rc, order = _post(backend.url, token, "local_sandbox_submit_order", {
                        "command_key": "http-buy-1",
                        "symbol": "002023.SZ",
                        "side": "BUY",
                        "quantity": 200,
                        "limit_price": "8.10",
                        "reference_price": "8.04",
                    })
                    assert rc == 200, order
                    assert order["status"] == "PENDING" and order["fill"] is None
                    assert order["order"]["pending_reason"] == "QUOTE_UNAVAILABLE"
                    assert order["sandbox"]["position_count"] == 0
                    matched = _match_approved_order(profile, order, "8.04", clock)
                    assert matched["order"]["fill_price"] == "8.04"
                    assert matched["sandbox"]["position_count"] == 1

                    # 4. Same-day sell returns clean HTTP 409 SANDBOX_T1_LOCKED
                    rc, t1_body = _post(backend.url, token, "local_sandbox_submit_order", {
                        "command_key": "http-sell-t1",
                        "symbol": "002023.SZ",
                        "side": "SELL",
                        "quantity": 200,
                        "limit_price": "8.20",
                    })
                    assert rc == 409, t1_body
                    assert t1_body["code"] == "SANDBOX_T1_LOCKED"

                    # 5. Sandbox quick research works without strict NTP clock
                    rc, research = _post(backend.url, token, "local_sandbox_research", {
                        "command_key": "http-res-1",
                        "symbol": "002023.SZ",
                        "reference_price": "8.04",
                    })
                    assert rc == 200, research
                    assert research["status"] == "COMPLETED"
                    assert research["execution_authority"] is False
                    assert research["sandbox_only"] is True
                    assert "沙盒观察摘要" in research["content"]

                    # 6. GET /api/workbench persists positions & last_research
                    with urlopen(f"{base}/api/workbench", timeout=10) as resp:
                        state1 = json.loads(resp.read().decode("utf-8"))
                    assert state1["local_sandbox"]["active"] is True
                    assert state1["local_sandbox"]["position_count"] == 1
                    assert state1["local_sandbox"]["last_research"]["model"] == "sandbox-test-model"
                finally:
                    backend.close()
            finally:
                app.close()
    finally:
        mock_server.shutdown()
        mock_server.server_close()


def test_qa_inplace_upgrade_backs_up_assembled_and_sandboxed_profile_without_paper_profile_json(tmp_path, monkeypatch):
    """QA overwrite upgrade succeeds cleanly on existing assembled C16 QA profiles lacking paper-profile.json."""
    import io
    import os
    import zipfile
    if os.name != "nt":
        pytest.skip("Windows DPAPI QA overwrite upgrade test")
    from aq_next import desktop
    from aq_next.providers.secret_store import _crypt

    isolated_local = tmp_path / "localappdata"
    qa_root = isolated_local / "AstraQuant-Next-QA"
    profile_root = qa_root / "profile"
    (profile_root / "imports").mkdir(parents=True, exist_ok=True)
    (profile_root / "local-sandbox-paper").mkdir(parents=True, exist_ok=True)
    (profile_root / "webview2-user-data").mkdir(parents=True, exist_ok=True)

    # Replicate the real C16 assembled QA layout (no paper-profile.json!)
    (profile_root / "paper-account-assembly.json").write_text('{"schema":"AQN-PAPER-ASSEMBLY/1"}', encoding="utf-8")
    (profile_root / "paper.sqlite3").write_bytes(b"SQLite format 3\x00dummy-paper")
    (profile_root / "paper-risk.sqlite3").write_bytes(b"SQLite format 3\x00dummy-risk")
    (profile_root / "paper-scheduler.sqlite3").write_bytes(b"SQLite format 3\x00dummy-sched")
    (profile_root / "imports" / "note.txt").write_text("user import note", encoding="utf-8")
    (profile_root / "local-sandbox-paper" / "acct-1.json").write_text('{"status":"ACTIVE","available_cash":"99190.99"}', encoding="utf-8")
    (profile_root / "webview2-user-data" / "cache.bin").write_bytes(b"skip-webview-cache")

    monkeypatch.setenv("LOCALAPPDATA", str(isolated_local))
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(qa_root))
    monkeypatch.setenv("AQN_QA_PACKAGE", "1")
    monkeypatch.setenv("AQN_ALLOW_INSECURE_ENV", "0")

    # 1. With AQN_QA_PACKAGE=1, _offline_prepare_upgrade succeeds and produces a verified encrypted backup
    res = desktop._offline_prepare_upgrade(profile_root.absolute())
    assert res["status"] == "succeeded", res
    assert res["can_continue"] is True
    assert res["capture_succeeded"] is True
    bundle_ref = res["bundle_ref"]
    bundle_path = qa_root / "preassembly-upgrade-backups" / bundle_ref
    assert bundle_path.is_file()

    with zipfile.ZipFile(io.BytesIO(_crypt(bundle_path.read_bytes(), decrypt=True))) as zf:
        manifest = json.loads(zf.read("manifest"))
        assert manifest["schema"] == "AQN-QA-INPLACE-UPGRADE/1"
        assert manifest["reference"] == bundle_ref
        backed_paths = set(manifest["sha256"].keys())
        assert "paper-account-assembly.json" in backed_paths
        assert "local-sandbox-paper/acct-1.json" in backed_paths
        assert "imports/note.txt" in backed_paths
        assert all(not p.startswith("webview2-user-data/") for p in backed_paths)
    # Profile data itself remains completely intact on disk
    assert (profile_root / "local-sandbox-paper" / "acct-1.json").exists()

    # 2. Without AQN_QA_PACKAGE=1, strict non-QA behavior still refuses assembled layout without paper-profile.json
    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    monkeypatch.delenv("AQ_NEXT_DATA_DIR", raising=False)
    strict_profile = isolated_local / "AstraQuant-Next" / "profile"
    strict_profile.mkdir(parents=True, exist_ok=True)
    (strict_profile / "paper.sqlite3").write_bytes(b"SQLite format 3\x00dummy-paper")
    (strict_profile / "paper-account-assembly.json").write_text('{"schema":"AQN-PAPER-ASSEMBLY/1"}', encoding="utf-8")
    strict_res = desktop._offline_prepare_upgrade(strict_profile.absolute())
    assert strict_res["status"] == "failed"
    assert strict_res["can_continue"] is False
    assert strict_res["error_code"] == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED"


def test_mimo_api_endpoint_exposes_thinking_levels_and_accepts_enabled_in_personal_chat(tmp_path, monkeypatch):
    """api.xiaomimimo.com/v1 mimo-v2.6-flash exposes thinking levels immediately and sends thinking: enabled."""
    from urllib.request import Request
    from aq_next.providers import budgeted

    captured_requests = []

    class MiMoMockHandler(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
            captured_requests.append((self.path, payload))
            body = json.dumps({
                "model": payload.get("model", "mimo-v2.6-flash"),
                "choices": [{"message": {"content": "已开启深度思考并完成策略分析。"}}],
                "usage": {"prompt_tokens": 10, "completion_tokens": 12, "total_tokens": 22},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), MiMoMockHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        original_opener = budgeted._default_opener
        dispatched_urls = []

        def contract_opener(req, *, timeout, cancel_signal=None):
            if not req.full_url.startswith("https://api.xiaomimimo.com/"):
                return original_opener(req, timeout=timeout, cancel_signal=cancel_signal)
            dispatched_urls.append(req.full_url)
            fixture = Request(
                f"http://127.0.0.1:{server.server_port}/v1/chat/completions",
                data=req.data,
                headers=dict(req.header_items()),
                method=req.get_method(),
            )
            response = original_opener(fixture, timeout=timeout, cancel_signal=cancel_signal)
            response.geturl = lambda: req.full_url
            return response

        monkeypatch.setattr(budgeted, "_default_opener", contract_opener)

        from aq_next.workbench import Workbench
        profile_mimo = tmp_path / "profile-mimo"
        with ProfileLease.acquire(profile_mimo) as lease:
            wb = Workbench(profile_mimo, profile_lease=lease)
            named = wb.execute("save_named_model_service", {
                "command_key": "save-mimo-api-named",
                "service_id": None,
                "config": {
                    "provider_type": "openai-compatible",
                    "deployment": "USER_CONFIGURED_REMOTE",
                    "protocol": "openai-chat-completions",
                    "base_url": "https://api.xiaomimimo.com/v1",
                    "quick_model": "mimo-v2.6-flash",
                    "deep_model": "mimo-v2.6-flash",
                    "display_name": "MiMo Official API",
                    "api_key": "fixture-mimo-key",
                    "enabled": True,
                },
            })
            service_id = named["service"]["service_id"]

            # Options call must NOT probe remote and must expose reasoning_levels immediately for named service
            options = wb.execute("home_personal_chat_options", {})
            assert dispatched_urls == []
            mimo_opt = next(row for row in options["models"] if row["service_id"] == service_id and row["model"] == "mimo-v2.6-flash")
            assert mimo_opt["reasoning_levels"] == ["enabled", "disabled"]
            assert mimo_opt["context_limit"] == 1048576

            # Personal chat with reasoning_effort='enabled' sends thinking: {'type': 'enabled'}
            res = wb.execute("home_personal_chat", {
                "command_key": "mimo-think-on",
                "message": "请分析 002023.SZ 趋势并给出策略",
                "model": "mimo-v2.6-flash",
                "service_id": service_id,
                "reasoning_effort": "enabled",
                "context_scope": "message-only",
                "allow_remote": True,
                "connection_id": mimo_opt["connection_id"],
            })
            assert res["reasoning_effort"] == "enabled"
            assert "深度思考" in res["reply"]
            assert dispatched_urls == ["https://api.xiaomimimo.com/v1/chat/completions"]
            assert len(captured_requests) == 1
            assert captured_requests[0][1]["thinking"] == {"type": "enabled"}
    finally:
        server.shutdown()
        server.server_close()


def test_personal_chat_does_not_intercept_order_intent_when_sandbox_enabled(tmp_path):
    """When local sandbox is enabled, chat buy+strategy prompts reach the AI model instead of ORDER_LIMIT_PRICE_REQUIRED."""
    received_prompts = []

    class StrategyMockHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"data": [{"id": "sandbox-strategy-model"}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
            received_prompts.append(payload["messages"][-1]["content"])
            body = json.dumps({
                "model": payload["model"],
                "choices": [{"message": {"content": "策略建议：002023.SZ 分批建仓，止损设于成本下方 5%。"}}],
                "usage": {"prompt_tokens": 12, "completion_tokens": 20, "total_tokens": 32},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), StrategyMockHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        mock_url = f"http://127.0.0.1:{server.server_port}/v1"
        profile_chat = tmp_path / "profile-chat-order"
        with ProfileLease.acquire(profile_chat) as lease:
            app = create_bootstrap_application(profile_chat, lease)
            try:
                backend = start_backend(handler=handler_for_bootstrap(app))
                try:
                    token = _csrf_token(backend.url)
                    rc, _ = _post(backend.url, token, "initialize_account", {
                        "command_key": "init-chat-order-acct",
                        "initial_cash": "100000.00",
                    })
                    assert rc == 200
                    rc, _ = _post(backend.url, token, "save_model_settings", {
                        "command_key": "setup-chat-order",
                        "config": {
                            "provider_type": "openai-compatible",
                            "deployment": "USER_CONFIGURED_LOCAL",
                            "protocol": "openai-chat-completions",
                            "base_url": mock_url,
                            "quick_model": "sandbox-strategy-model",
                            "deep_model": "sandbox-strategy-model",
                            "enabled": True,
                        },
                    })
                    assert rc == 200
                    rc, created_thread = _post(backend.url, token, "home_thread_create", {
                        "title": "沙盒策略协同测试",
                    })
                    assert rc == 200, created_thread
                    thread_id = created_thread["thread"]["thread_id"]
                    prompt = "买入002023.SZ100股并根据现有行情制定策略"

                    # 1. With sandbox DISABLED, strict personal thread chat still intercepts order text
                    rc, blocked = _post(backend.url, token, "home_personal_chat", {
                        "command_key": "order-chat-strict",
                        "thread_id": thread_id,
                        "message": prompt,
                        "model": "sandbox-strategy-model",
                        "service_id": "default",
                        "reasoning_effort": None,
                        "context_scope": "recent-personal",
                    })
                    assert rc == 200, blocked
                    assert "paper_action" in blocked
                    assert "ORDER_LIMIT_PRICE_REQUIRED" in blocked["paper_action"]["blockers"]
                    assert received_prompts == []

                    # 2. With sandbox ENABLED, the exact same prompt reaches the model for strategy discussion
                    rc, _ = _post(backend.url, token, "local_sandbox_enable", {})
                    assert rc == 200
                    rc, allowed = _post(backend.url, token, "home_personal_chat", {
                        "command_key": "order-chat-sandbox",
                        "thread_id": thread_id,
                        "message": prompt,
                        "model": "sandbox-strategy-model",
                        "service_id": "default",
                        "reasoning_effort": None,
                        "context_scope": "recent-personal",
                    })
                    assert rc == 200, allowed
                    assert "paper_action" not in allowed
                    assert "分批建仓" in allowed["reply"]
                    assert received_prompts == [prompt]
                finally:
                    backend.close()
            finally:
                app.close()
    finally:
        server.shutdown()
        server.server_close()


def test_sandbox_multi_agent_five_role_meeting_and_proposal_approval_flow(tmp_path, monkeypatch):
    """5-role A-share team executes Stage 1 (3 parallel) -> Stage 2 (counter-risk) -> Stage 3 (synthesizer), stages proposal in SEMI_AUTO, and approves into sandbox ledger."""
    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION)
    role_calls = []

    class FiveRoleMockHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"data": [{"id": "five-role-model"}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
            sys_prompt = payload["messages"][0]["content"]
            user_prompt = payload["messages"][-1]["content"]
            role_calls.append((sys_prompt, user_prompt))
            if "首席策略决策官" in sys_prompt:
                reply = (
                    "综合 4 位成员观点与反方质疑，建议先用小仓位试探性建仓 200 股，并严格执行 7.65 元止损。\n"
                    "```json\n"
                    '{"action":"BUY","symbol":"002023.SZ","suggested_price":"8.05","suggested_quantity":200,'
                    '"stop_loss_price":"7.65","take_profit_price":"9.00","confidence":0.82,'
                    '"rationale":"量价企稳且反方提示跳空风险，先200股试探建仓并设止损。"}\n'
                    "```"
                )
            elif "反方风控质疑官" in sys_prompt:
                reply = "反方质疑：成交量尚未持续放大，且 A 股 T+1 次日若低开将承受隔夜跳空风险，务必严控单笔仓位。"
            elif "行情技术分析师" in sys_prompt:
                reply = "技术面：002023.SZ 站稳 MA5，短期支撑 7.80，压力 8.50。"
            elif "基本面研究员" in sys_prompt:
                reply = "基本面：海特高新航空维修与低空经济业务具一定弹性，关注毛利率变化。"
            elif "公告与舆情情报员" in sys_prompt:
                reply = "舆情面：未见重大利空公告，低空经济政策催化持续。"
            else:
                reply = "通用回复"
            body = json.dumps({
                "model": payload["model"],
                "choices": [{"message": {"content": reply}}],
                "usage": {"prompt_tokens": 50, "completion_tokens": 60, "total_tokens": 110},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), FiveRoleMockHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        mock_url = f"http://127.0.0.1:{server.server_port}/v1"
        profile = tmp_path / "profile-5role"
        with ProfileLease.acquire(profile) as lease:
            app = create_bootstrap_application(profile, lease)
            try:
                backend = start_backend(handler=handler_for_bootstrap(app))
                try:
                    token = _csrf_token(backend.url)
                    rc, _ = _post(backend.url, token, "test_and_save_first_model_setup", {
                        "command_key": "setup-5role",
                        "config": {
                            "deployment": "USER_CONFIGURED_LOCAL",
                            "protocol": "openai-chat-completions",
                            "base_url": mock_url,
                            "model": "five-role-model",
                        },
                    })
                    assert rc == 200
                    rc, _ = _post(backend.url, token, "local_sandbox_enable", {})
                    assert rc == 200

                    rc, resp_run = _post(backend.url, token, "local_sandbox_team_run", {
                        "message": "买入002023.SZ100股并根据现有行情制定策略",
                        "allow_network_quotes": False,
                        "market_hint": {
                            "symbol": "002023.SZ",
                            "reference_price": "8.04",
                            "quote_source": "AKSHARE_TEST",
                            "bars": [
                                {"date": "2026-12-01", "close": 7.92, "high": 8.00, "low": 7.85, "volume": 100000},
                                {"date": "2026-12-02", "close": 7.98, "high": 8.05, "low": 7.90, "volume": 120000},
                                {"date": "2026-12-03", "close": 8.04, "high": 8.10, "low": 7.95, "volume": 150000},
                            ],
                        },
                    })
                    assert rc == 200, resp_run
                    assert resp_run["status"] == "COMPLETED"
                    run = resp_run["run"]
                    assert len(run["roles"]) == 5
                    assert {r["role_id"] for r in run["roles"]} == {
                        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
                        "counter_reviewer", "synthesizer",
                    }
                    # Verify Stage 2 (counter_reviewer) saw Stage 1 analysts, and Stage 3 (synthesizer) saw counter_reviewer
                    counter_prompt = next(u for s, u in role_calls if "反方风控质疑官" in s)
                    assert "站稳 MA5" in counter_prompt
                    synth_prompt = next(u for s, u in role_calls if "首席策略决策官" in s)
                    assert "隔夜跳空风险" in synth_prompt

                    assert run["decision"]["action"] == "BUY"
                    assert run["decision"]["suggested_quantity"] == 200
                    assert run["auto_executed"] is False
                    assert run["proposal_status"] == "PENDING"
                    assert resp_run["proposal"] is not None
                    prop_id = resp_run["proposal"]["proposal_id"]

                    # Approve through HTTP, then match on a later qualified observation.
                    rc, approved = _post(backend.url, token, "local_sandbox_proposal_decide", {
                        "command_key": "approve-prop-1",
                        "proposal_id": prop_id,
                        "decision": "APPROVE",
                    })
                    assert rc == 200, approved
                    assert approved["status"] == "PENDING" and approved["order"]["filled_quantity"] == 0
                    assert approved["proposal"]["status"] == "SUBMITTED"
                    matched = _match_approved_order(profile, approved, "8.04", clock)
                    assert matched["sandbox"]["position_count"] == 1
                    assert matched["sandbox"]["positions"][0]["quantity"] == 200
                    assert matched["sandbox"]["positions"][0]["t1_locked_quantity"] == 200

                    # Workbench reflects persisted multi_agent state and keeps broker/live closed
                    with urlopen(f"{backend.url.rstrip('/')}/api/workbench", timeout=10) as resp:
                        wb_state = json.loads(resp.read().decode("utf-8"))
                    assert wb_state["broker_enabled"] is False
                    assert wb_state["live_enabled"] is False
                    ma = wb_state["local_sandbox"]["multi_agent"]
                    assert len(ma["recent_runs"]) == 1
                    assert ma["pending_proposals"] == []
                finally:
                    backend.close()
            finally:
                app.close()
    finally:
        server.shutdown()
        server.server_close()


def test_sandbox_autopilot_full_auto_observation_risk_guardrails_and_stop_loss(tmp_path, monkeypatch):
    """FULL_AUTO autopilot caps oversized orders via hard risk guardrails, respects A-share T+1, and executes stop-loss exit after day advance."""
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_observation_cycle

    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION.replace(minute=15))
    sandbox_store = LocalSandboxStore(tmp_path / "profile-ap", "acct-ap")
    sandbox_store.enable(initial_cash="100000.00")
    ma_store = SandboxMultiAgentStore(tmp_path / "profile-ap", "acct-ap")
    ma_store.update_config({
        "strategy_style": "BALANCED_SWING",
        "autopilot": {
            "enabled": True,
            "execution_mode": "FULL_AUTO",
            "watchlist": ["002023.SZ"],
            "max_single_order_amount": "2000.00",
            "max_position_pct": 50.0,
            "stop_loss_pct": 5.0,
            "take_profit_pct": 12.0,
            "direct_stop_take_exit": False,
            "max_daily_auto_trades": 5,
            "min_confidence": 0.65,
            "cooldown_minutes": 0,
        },
    })

    price_state = {"price": "8.00"}
    action_state = {"action": "BUY", "qty": 1000}

    def fake_quote(symbol):
        return _observed_book(
            symbol, price_state["price"], clock["now"] - timedelta(milliseconds=100),
            side="BUY" if action_state["action"] == "BUY" else "SELL",
        )

    def fake_llm(role_id, _sys, _usr, _model, _svc, _effort):
        if role_id == "synthesizer":
            return {
                "content": (
                    f"执行建议：{action_state['action']}\n```json\n"
                    + json.dumps({
                        "action": action_state["action"],
                        "symbol": "002023.SZ",
                        "suggested_price": price_state["price"],
                        "suggested_quantity": action_state["qty"],
                        "stop_loss_price": "7.60",
                        "take_profit_price": "9.00",
                        "confidence": 0.88,
                        "rationale": "自动巡检决策",
                    }, ensure_ascii=False)
                    + "\n```"
                ),
                "model": "test-auto-model",
                "service_id": "default",
                "remote": False,
            }
        return {"content": f"{role_id} 正常分析", "model": "test-auto-model", "service_id": "default", "remote": False}

    # 1. FULL_AUTO caps the recommended 1000 shares to 200 and submits the BUY.
    cycle1 = run_observation_cycle(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        llm_invoker=fake_llm,
        quote_fetcher=fake_quote,
        force_research=True,
        allow_network_quotes=False,
        now_dt=clock["now"],
    )
    assert len(cycle1["triggered_runs"]) == 1
    run1 = cycle1["triggered_runs"][0]
    assert run1["auto_executed"] is False and run1["proposal_status"] == "AUTO_SUBMITTED"
    assert run1["risk_check"]["approved_quantity"] == 200
    first_order = cycle1["sandbox"]["orders"][-1]
    assert first_order["state"] == "PENDING"
    snap1 = _match_approved_order(
        sandbox_store.profile_root, {"order": first_order, "sandbox": cycle1["sandbox"]}, "8.00", clock,
    )["sandbox"]
    assert snap1["position_count"] == 1
    assert snap1["positions"][0]["quantity"] == 200
    assert snap1["positions"][0]["t1_locked_quantity"] == 200

    # 2. Price drops -8% same day -> STOP_LOSS_TRIGGERED wakes team, but A-share T+1 blocks same-day sell!
    clock["now"] += timedelta(minutes=1)
    price_state["price"] = "7.36"
    action_state["action"] = "EXIT"
    action_state["qty"] = 200
    cycle2 = run_observation_cycle(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        llm_invoker=fake_llm,
        quote_fetcher=fake_quote,
        force_research=False,
        allow_network_quotes=False,
        now_dt=clock["now"],
    )
    assert len(cycle2["triggered_runs"]) == 1
    assert cycle2["triggered_runs"][0]["trigger"] == "STOP_LOSS_TRIGGERED"
    assert cycle2["triggered_runs"][0]["auto_executed"] is False
    assert cycle2["triggered_runs"][0]["risk_check"]["approved"] is False
    assert sandbox_store.status()["position_count"] == 1

    # 3. Advance T+1 day -> STOP_LOSS_TRIGGERED auto-exits 200 shares cleanly!
    sandbox_store.advance_day()
    clock["now"] += timedelta(days=3)
    cycle3 = run_observation_cycle(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        llm_invoker=fake_llm,
        quote_fetcher=fake_quote,
        force_research=False,
        allow_network_quotes=False,
        now_dt=clock["now"],
    )
    assert len(cycle3["triggered_runs"]) == 1
    assert cycle3["triggered_runs"][0]["trigger"] == "STOP_LOSS_TRIGGERED"
    assert cycle3["triggered_runs"][0]["auto_executed"] is False
    assert cycle3["triggered_runs"][0]["proposal_status"] == "AUTO_SUBMITTED"
    exit_order = cycle3["sandbox"]["orders"][-1]
    assert exit_order["state"] == "PENDING"
    closed = _match_approved_order(
        sandbox_store.profile_root, {"order": exit_order, "sandbox": cycle3["sandbox"]}, "7.36", clock,
    )
    assert closed["sandbox"]["position_count"] == 0


def test_sandbox_single_chat_injects_sandbox_system_prompt_and_market_context(tmp_path):
    """local_sandbox_chat injects local sandbox system prompt + real market price/cash context so models never give generic broker-refusal boilerplate."""
    captured_messages = []

    class SandboxChatMockHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"data": [{"id": "sbx-chat-model"}]}).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])).decode("utf-8"))
            captured_messages.append(payload["messages"])
            body = json.dumps({
                "model": payload["model"],
                "choices": [{"message": {"content": "结合现价 8.04 元与 100,000 元沙盒资金，建议 100 股试探并设 7.64 元止损。"}}],
                "usage": {"prompt_tokens": 40, "completion_tokens": 30, "total_tokens": 70},
            }).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), SandboxChatMockHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        mock_url = f"http://127.0.0.1:{server.server_port}/v1"
        profile = tmp_path / "profile-sbx-chat"
        with ProfileLease.acquire(profile) as lease:
            app = create_bootstrap_application(profile, lease)
            try:
                backend = start_backend(handler=handler_for_bootstrap(app))
                try:
                    token = _csrf_token(backend.url)
                    rc, _ = _post(backend.url, token, "test_and_save_first_model_setup", {
                        "command_key": "setup-sbx-chat",
                        "config": {
                            "deployment": "USER_CONFIGURED_LOCAL",
                            "protocol": "openai-chat-completions",
                            "base_url": mock_url,
                            "model": "sbx-chat-model",
                        },
                    })
                    assert rc == 200
                    rc, _ = _post(backend.url, token, "local_sandbox_enable", {})
                    assert rc == 200

                    rc, chat_res = _post(backend.url, token, "local_sandbox_chat", {
                        "command_key": "sbx-chat-1",
                        "message": "买入002023.SZ100股并根据现有行情制定策略",
                        "include_context": True,
                        "allow_network_quotes": False,
                        "market_hint": {"symbol": "002023.SZ", "reference_price": "8.04", "quote_source": "AKSHARE"},
                    })
                    assert rc == 200, chat_res
                    assert chat_res["status"] == "COMPLETED"
                    assert "7.64" in chat_res["turn"]["reply"]
                    assert len(captured_messages) == 1
                    msgs = captured_messages[0]
                    assert msgs[0]["role"] == "system"
                    assert "本地模拟盘（Local Sandbox）" in msgs[0]["content"]
                    assert "不要" in msgs[0]["content"]
                    assert "8.04" in msgs[0]["content"]
                    assert "100000.00" in msgs[0]["content"]
                finally:
                    backend.close()
            finally:
                app.close()
    finally:
        server.shutdown()
        server.server_close()


def test_sandbox_auto_roll_day_unlocks_t1_across_natural_day(tmp_path, monkeypatch):
    """auto_roll_day rolls sandbox_day forward across natural trading days, unlocks T+1 shares, and never rolls backwards."""
    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION.replace(month=9, day=30))
    store = LocalSandboxStore(tmp_path / "profile-roll", "acct-roll")
    store.enable(initial_cash="100000.00")
    fill_at_book(store, {
        "command_key": "buy-roll-1",
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 300,
        "limit_price": "8.00",
        "reference_price": "8.00",
    }, price="8.00", at=clock["now"])
    snap0 = store.status()
    assert snap0["positions"][0]["available_quantity"] == 0
    assert snap0["positions"][0]["t1_locked_quantity"] == 300
    orig_day = snap0["sandbox_day"]

    # Same day -> no-op
    assert store.auto_roll_day(today=orig_day) is None
    assert store.status()["positions"][0]["available_quantity"] == 0

    # National Day week contains closed weekdays. The first October session unlocks the shares.
    assert store.auto_roll_day(today="2026-10-06") is None
    assert store.auto_roll_day(today="2099-01-05") is None
    rolled = store.auto_roll_day(today="2026-10-08")
    assert rolled is not None
    assert rolled["sandbox_day"] == "2026-10-08"
    assert rolled["positions"][0]["available_quantity"] == 300
    assert rolled["positions"][0]["t1_locked_quantity"] == 0

    # Earlier date must NEVER roll backwards
    assert store.auto_roll_day(today="2026-09-30") is None
    assert store.status()["sandbox_day"] == "2026-10-08"


def test_sandbox_autopilot_trading_hours_gate_and_drawdown_circuit_breaker(tmp_path, monkeypatch):
    """trading_hours_only skips after-hours/weekend patrols with 0 LLM calls; drawdown_circuit_pct downgrades FULL_AUTO -> SEMI_AUTO."""
    from datetime import datetime
    from zoneinfo import ZoneInfo
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, is_ashare_trading_session, run_observation_cycle

    sh = ZoneInfo("Asia/Shanghai")
    assert is_ashare_trading_session(datetime(2026, 12, 4, 10, 0, tzinfo=sh)) is True   # Fri 10:00
    assert is_ashare_trading_session(datetime(2026, 12, 4, 12, 15, tzinfo=sh)) is False  # Lunch break
    assert is_ashare_trading_session(datetime(2026, 12, 4, 14, 30, tzinfo=sh)) is True   # Fri 14:30
    assert is_ashare_trading_session(datetime(2026, 12, 4, 20, 30, tzinfo=sh)) is False  # Evening
    assert is_ashare_trading_session(datetime(2026, 12, 5, 10, 30, tzinfo=sh)) is False  # Saturday

    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION - timedelta(days=1))
    sandbox_store = LocalSandboxStore(tmp_path / "profile-cb", "acct-cb")
    sandbox_store.enable(initial_cash="100000.00")
    # Seed a large position (10000 shares @ 8.00 = 80000元, 80% of equity) so a 10% drop = 8% total equity drawdown
    fill_at_book(sandbox_store, {
        "command_key": "seed-pos-cb",
        "symbol": "002023.SZ",
        "side": "BUY",
        "quantity": 10000,
        "limit_price": "8.00",
        "reference_price": "8.00",
    }, price="8.00", at=clock["now"])
    clock["now"] = _STAGE_ONE_SESSION.replace(minute=0)

    ma_store = SandboxMultiAgentStore(tmp_path / "profile-cb", "acct-cb")
    ma_store.update_config({
        "autopilot": {
            "enabled": True,
            "execution_mode": "FULL_AUTO",
            "trading_hours_only": True,
            "drawdown_circuit_pct": 5.0,
            "watchlist": ["002023.SZ"],
            "cooldown_minutes": 0,
        },
    })

    llm_calls = []

    def fake_llm(role_id, _sys, _usr, _model, _svc, _effort):
        llm_calls.append(role_id)
        if role_id == "synthesizer":
            return {
                "content": '建议调仓\n```json\n{"action":"BUY","symbol":"002023.SZ","suggested_price":"7.20","suggested_quantity":100,"confidence":0.9}\n```',
                "model": "cb-model",
                "service_id": "default",
                "remote": False,
            }
        return {"content": "ok", "model": "cb-model", "service_id": "default", "remote": False}

    # 1. Evening (20:30) with trading_hours_only=True -> SKIPPED with 0 LLM calls!
    evening_res = run_observation_cycle(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        llm_invoker=fake_llm,
        quote_fetcher=lambda s: {"symbol": s, "last_price": "8.00", "source": "TEST"},
        force_research=False,
        allow_network_quotes=False,
        now_dt=datetime(2026, 12, 4, 20, 30, tzinfo=sh),
    )
    assert evening_res["status"] == "SKIPPED_OUTSIDE_TRADING_HOURS"
    assert llm_calls == []

    # 2. First trading-hours tick records day equity baseline (~99979元)
    trading_morning = datetime(2026, 12, 4, 10, 0, tzinfo=sh)
    ma_store.evaluate_circuit(sandbox_store.status()["sandbox_day"], sandbox_store.status()["total_equity"])

    # 3. Price crashes 10% to 7.20 -> equity drops ~8% (>= 5% circuit breaker) -> trips FULL_AUTO -> SEMI_AUTO BEFORE team auto-executes!
    crash_res = run_observation_cycle(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        llm_invoker=fake_llm,
        quote_fetcher=lambda s: _observed_book(s, "7.20", trading_morning, side="SELL"),
        force_research=False,
        allow_network_quotes=False,
        now_dt=trading_morning,
    )
    assert crash_res["status"] == "COMPLETED"
    assert crash_res["circuit"]["tripped"] is True
    assert crash_res["multi_agent"]["autopilot"]["execution_mode"] == "SEMI_AUTO"
    assert crash_res["multi_agent"]["autopilot"]["circuit_tripped_at"] is not None
    # The protective order still reaches the ledger. The book only has 1000 shares.
    run, = crash_res["triggered_runs"]
    assert run["trigger"] == "DIRECT_STOP_LOSS"
    assert run["proposal_status"] == "AUTO_SUBMITTED" and not run["auto_executed"]
    assert run["execution_receipt"]["filled_quantity"] == 1000
    assert run["execution_receipt"]["remaining_quantity"] == 9000
    assert llm_calls == []


def test_sandbox_multi_agent_injects_real_news_into_fundamental_and_news_roles(tmp_path):
    """Public CNINFO announcements and media titles are injected into fundamental, news, and counter_reviewer prompts and persisted on run."""
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_multi_agent_meeting

    sandbox_store = LocalSandboxStore(tmp_path / "profile-news", "acct-news")
    sandbox_store.enable(initial_cash="100000.00")
    ma_store = SandboxMultiAgentStore(tmp_path / "profile-news", "acct-news")

    captured_prompts = {}

    def fake_news(symbol):
        return {
            "status": "OBSERVED",
            "items": [
                {
                    "title": f"{symbol} 关于签订航空维修大额合同的公告",
                    "publication_date": "2026-12-03",
                    "kind": "OFFICIAL_ANNOUNCEMENT",
                    "reported_publisher": "海特高新",
                    "source_url": "https://www.cninfo.com.cn/notice/12345",
                },
                {
                    "title": "低空经济政策再迎催化，航空培训板块活跃",
                    "publication_date": "2026-12-04",
                    "kind": "MEDIA",
                    "reported_publisher": "东方财富",
                    "source_url": "https://finance.eastmoney.com/a/67890.html",
                },
            ],
        }

    def fake_llm(role_id, _sys, user_prompt, _model, _svc, _effort):
        captured_prompts[role_id] = user_prompt
        if role_id == "synthesizer":
            return {
                "content": '已综合公告与行情。\n```json\n{"action":"HOLD","symbol":"002023.SZ","confidence":0.6,"rationale":"观望"}\n```',
                "model": "news-model",
                "service_id": "default",
                "remote": False,
            }
        return {"content": f"{role_id} 分析完成", "model": "news-model", "service_id": "default", "remote": False}

    res = run_multi_agent_meeting(
        sandbox_store=sandbox_store,
        team_store=ma_store,
        payload={
            "symbol": "002023.SZ",
            "message": "评估 002023.SZ 最新公告影响",
            "market_hint": {"symbol": "002023.SZ", "reference_price": "8.04", "bars": [{"date": "2026-12-03", "close": 8.04}]},
        },
        llm_invoker=fake_llm,
        news_fetcher=fake_news,
        allow_network_quotes=False,
    )
    run = res["run"]
    assert run["news"]["status"] == "OBSERVED"
    assert run["news"]["count"] == 2
    assert run["news"]["items"][0]["kind"] == "OFFICIAL_ANNOUNCEMENT"
    for role_id in ("fundamental_analyst", "news_announcement_analyst", "counter_reviewer"):
        assert "航空维修大额合同" in captured_prompts[role_id]
        assert "低空经济政策" in captured_prompts[role_id]


def test_sandbox_watchlist_migration_crud_and_scoped_atomic_undo(tmp_path):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    team = SandboxMultiAgentStore(tmp_path)
    team.dir_path.mkdir()
    legacy = {
        "schema": "AQN-SANDBOX-MULTI-AGENT/1",
        "account_id": team.account_id,
        "version": 2,
        "updated_at": "2026-12-03T10:00:00+08:00",
        "autopilot": {"watchlist": ["603992.SH", "002023.SZ"]},
    }
    team.file_path.write_text(json.dumps(legacy), encoding="utf-8")
    assert [(item["symbol"], item["name"]) for item in team.status()["watchlist_items"]] == [
        ("002023.SZ", "海特高新"), ("603992.SH", "松霖科技"),
    ]
    reply = team.add_watchlist_items([{"symbol": "601899", "note": "黄金"}, {"symbol": "002023.SZ"}])
    assert [item["symbol"] for item in reply["added"]] == ["601899.SH"]
    assert [item["symbol"] for item in reply["existing"]] == ["002023.SZ"]
    assert reply["receipt"]["undoable"] is True and "undo_snapshot" not in reply["receipt"]
    changed = team.update_watchlist_item("002023", monitor_enabled=False, auto_trade_enabled=False,
                                         note="仅保留记录", name="海特高新", record_receipt=True)
    assert changed["item"]["note"] == "仅保留记录"
    assert set(team.status()["autopilot"]["watchlist"]) == {"603992.SH", "601899.SH"}
    team.update_config({"autopilot": {"eod_review_enabled": False}})
    team.undo_action_receipt(changed["receipt"]["receipt_id"])
    assert team.status()["autopilot"]["watchlist"] == ["603992.SH", "002023.SZ", "601899.SH"]
    assert team.status()["autopilot"]["eod_review_enabled"] is False
    removed = team.remove_watchlist_items(["601899", "603992.SH", "600519"])
    assert {row["symbol"] for row in removed["removed"]} == {"601899.SH", "603992.SH"}
    assert removed["missing"] == ["600519.SH"]
    team.add_watchlist_items([{"symbol": "600519.SH"}], record_receipt=False)
    undo = team.undo_action_receipt(removed["receipt"]["receipt_id"])
    assert undo["status"] == "UNDONE" and undo["receipt"]["undone_at"] is not None
    with pytest.raises(LocalSandboxError) as caught:
        team.undo_action_receipt(removed["receipt"]["receipt_id"])
    assert caught.value.code == "SANDBOX_ACTION_NOT_UNDOABLE"
    reloaded = SandboxMultiAgentStore(tmp_path).status()
    assert reloaded["autopilot"]["watchlist"] == ["603992.SH", "002023.SZ", "601899.SH", "600519.SH"]
    assert {item["symbol"] for item in reloaded["watchlist_items"]} == {"002023.SZ", "601899.SH", "603992.SH", "600519.SH"}


@pytest.mark.parametrize("overrides", [
    {"account_id": "different-account"},
    {"schema": "UNKNOWN"},
    {"version": None},
    {"autopilot": {"watchlist": {"symbol": "002023.SZ"}}},
])
def test_sandbox_watchlist_migration_refuses_invalid_files(tmp_path, overrides):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    team = SandboxMultiAgentStore(tmp_path)
    team.dir_path.mkdir()
    invalid = {
        "schema": "AQN-SANDBOX-MULTI-AGENT/1",
        "account_id": team.account_id,
        "version": 2,
        "autopilot": {"watchlist": ["002023.SZ"]},
        **overrides,
    }
    original = json.dumps(invalid).encode()
    team.file_path.write_bytes(original)

    for operation in (team.status, lambda: team.add_watchlist_items([{"symbol": "603992.SH"}])):
        with pytest.raises(LocalSandboxError) as caught:
            operation()
        assert caught.value.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED"
        assert team.file_path.read_bytes() == original


def test_sandbox_strategies_validate_merge_delete_and_undo_without_overwriting_later_changes(tmp_path):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    team = SandboxMultiAgentStore(tmp_path)
    saved = team.upsert_symbol_strategy("002023", {
        "status": "ACTIVE", "thesis": "验证支撑", "entry_low": "7.90", "entry_high": "8.10",
        "target_position_pct": 8, "stop_loss_pct": 6, "take_profit_price": 9,
        "batch_plan": [{"quantity": 100}], "invalidation_conditions": ["跌破支撑"],
    }, record_receipt=True)
    card = saved["strategy"]
    assert card["name"] == "海特高新" and card["entry_low"] == 7.9 and card["target_position_pct"] == 8
    assert card["updated_by"] == "USER_CHAT" and card["strategy_id"]
    with pytest.raises(LocalSandboxError):
        team.upsert_symbol_strategy("002023", {"entry_low": 9})
    assert team.status()["symbol_strategies"]["002023.SZ"] == card
    paused = team.upsert_symbol_strategy("002023", {"status": "PAUSED"})["strategy"]
    assert paused["strategy_id"] == card["strategy_id"] and paused["batch_plan"] == card["batch_plan"]
    with pytest.raises(LocalSandboxError) as caught:
        team.undo_action_receipt(saved["receipt"]["receipt_id"])
    assert caught.value.code == "SANDBOX_ACTION_UNDO_CONFLICT"
    deleted = team.delete_symbol_strategy("002023")
    assert deleted["deleted"] == paused and not team.status()["symbol_strategies"]
    team.undo_action_receipt(deleted["receipt"]["receipt_id"])
    assert team.status()["symbol_strategies"] == {"002023.SZ": paused}


@pytest.fixture
def sandbox_team_pair(tmp_path, monkeypatch):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    clock = _freeze_sandbox_clock(monkeypatch, _STAGE_ONE_SESSION - timedelta(days=1))
    sandbox = LocalSandboxStore(tmp_path, "stage-one")
    sandbox.enable(initial_cash="100000.00")
    clock["now"] = _STAGE_ONE_SESSION
    return sandbox, SandboxMultiAgentStore(tmp_path, "stage-one")


@pytest.mark.parametrize("failure,reason", [
    ({"content": " \n "}, "首席策略决策官返回空正文"),
    ({"status": "FAILED", "error": "测试服务超时"}, "测试服务超时"),
])
def test_synthesizer_retries_once_then_records_honest_nonblank_conclusion(sandbox_team_pair, failure, reason):
    from aq_next.sandbox_multi_agent import run_multi_agent_meeting

    sandbox, team = sandbox_team_pair
    prompts = []

    def model(role, system, prompt, *route):
        if role == "synthesizer":
            prompts.append(prompt)
            return {"content": ""} if len(prompts) == 1 else failure
        return {"content": "风险来自成交量不足" if role == "counter_reviewer" else "日线数据未齐全"}

    result = run_multi_agent_meeting(sandbox_store=sandbox, team_store=team, payload={"symbol": "002023.SZ"},
                                    llm_invoker=model, allow_network_quotes=False)
    decision = result["run"]["decision"]
    assert len(prompts) == 2 and len(prompts[1]) < len(prompts[0])
    assert decision["synth_failed"] is True and reason in decision["synth_error"]
    assert decision["action"] == "HOLD" and decision["confidence"] is None
    assert reason in decision["narrative"] and "风险来自成交量不足" in decision["narrative"]
    assert "40%" not in decision["narrative"] and result["proposal"] is None
    assert not team.status()["symbol_strategies"] and not sandbox.status()["orders"]


@pytest.mark.parametrize("persist_strategy", [True, False])
def test_successful_synthesizer_retry_persists_structured_card_unless_opted_out(sandbox_team_pair, persist_strategy):
    from aq_next.sandbox_multi_agent import run_multi_agent_meeting

    sandbox, team = sandbox_team_pair
    attempts = []

    def model(role, *args):
        if role != "synthesizer":
            return {"content": "盘面有待观察"}
        attempts.append(role)
        if len(attempts) == 1:
            return {"status": "FAILED", "error": "首轮无响应"}
        return {"content": "等待确认。\n```json\n" + json.dumps({
            "symbol": "002023.SZ", "action": "HOLD", "confidence": 0.81, "thesis": "区间试仓",
            "entry_low": 7.9, "entry_high": 8.2, "entry_trigger_note": "缩量企稳", "target_position_pct": 5,
            "batch_plan": [{"quantity": 100}], "stop_loss_price": 7.6, "take_profit_price": 9.2,
            "invalidation_conditions": ["收盘价失守支撑"],
        }, ensure_ascii=False) + "\n```"}

    run = run_multi_agent_meeting(sandbox_store=sandbox, team_store=team,
                                 payload={"symbol": "002023", "persist_strategy": persist_strategy},
                                 llm_invoker=model, allow_network_quotes=False)["run"]
    assert len(attempts) == 2 and run["decision"]["confidence"] == 0.81
    if persist_strategy:
        card = run["strategy_card"]
        assert card == team.status()["symbol_strategies"]["002023.SZ"]
        assert card["status"] == "ACTIVE" and card["last_run_id"] == run["run_id"]
        assert (card["entry_low"], card["entry_high"], card["target_position_pct"]) == (7.9, 8.2, 5)
        assert card["thesis"] == "区间试仓" and card["invalidation_conditions"] == ["收盘价失守支撑"]
        assert card["batch_plan"] == [{"quantity": 100}] and card["stop_loss_price"] == 7.6
    else:
        assert "strategy_card" not in run and not team.status()["symbol_strategies"]


def _seed_stage_one_holding(sandbox, *, available=True, quantity=100, symbol="002023.SZ"):
    entry_at = _STAGE_ONE_SESSION - (timedelta(days=1) if available else timedelta(minutes=1))
    return fill_at_book(
        sandbox, {"command_key": "seed-" + symbol, "symbol": symbol, "side": "BUY", "quantity": quantity,
                  "limit_price": "8.00", "reference_price": "8.00"}, price="8.00", at=entry_at,
    )


@pytest.mark.parametrize("price,thresholds,trigger,mode,auto_trade,expected", [
    ("7.90", {"stop_loss_price": 7.9}, "DIRECT_STOP_LOSS", "FULL_AUTO", True, "AUTO_EXECUTED"),
    ("8.60", {"take_profit_price": 8.6}, "DIRECT_TAKE_PROFIT", "FULL_AUTO", True, "AUTO_EXECUTED"),
    ("8.70", {"take_profit_pct": 6}, "DIRECT_TAKE_PROFIT", "SEMI_AUTO", True, "PENDING"),
    ("7.70", {"stop_loss_pct": 3}, "DIRECT_STOP_LOSS", "FULL_AUTO", False, "PENDING"),
])
def test_hybrid_hard_exits_do_not_wait_for_any_model(sandbox_team_pair, price, thresholds, trigger, mode, auto_trade, expected):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox)
    team.update_config({"autopilot": {"enabled": True, "execution_mode": mode}})
    team.add_watchlist_items([{"symbol": "002023.SZ", "monitor_enabled": True, "auto_trade_enabled": auto_trade}])
    team.upsert_symbol_strategy("002023.SZ", {"status": "ACTIVE", **thresholds})
    calls = []
    result = run_observation_cycle(sandbox_store=sandbox, team_store=team, now_dt=_STAGE_ONE_SESSION,
                                   quote_fetcher=lambda symbol: _observed_book(symbol, price, _STAGE_ONE_SESSION, side="SELL"),
                                   llm_invoker=lambda *args: calls.append(args), allow_network_quotes=False)
    run, = result["triggered_runs"]
    assert calls == [] and run["roles"] == [] and run["trigger"] == trigger
    assert run["proposal_status"] == expected and run["decision"]["confidence"] is None
    assert run["auto_executed"] == (expected == "AUTO_EXECUTED")
    assert (run["risk_check"]["side"], run["risk_check"]["approved_quantity"]) == ("SELL", 100)
    assert any(item["kind"] == trigger for item in result["multi_agent"]["activity_log"])
    assert result["sandbox"]["broker_enabled"] is False and result["sandbox"]["live_enabled"] is False
    if expected == "AUTO_EXECUTED":
        assert result["sandbox"]["position_count"] == 0 and result["sandbox"]["orders"][-1]["fill_price"] == price
    else:
        assert len(result["sandbox"]["orders"]) == 1 and result["multi_agent"]["pending_proposals"][0]["side"] == "SELL"


def test_hybrid_hard_exit_respects_t_plus_one_and_rejects_stale_reference(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox, available=False)
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    calls = []
    options = dict(sandbox_store=sandbox, team_store=team, now_dt=_STAGE_ONE_SESSION,
                   llm_invoker=lambda *args: calls.append(args), allow_network_quotes=False)
    stale = run_observation_cycle(**options, quote_fetcher=lambda symbol: {"last_price": "7.00", "as_of": "2026-12-03T15:00:00+08:00"})
    assert stale["triggered_runs"] == [] and stale["observed"][0]["current_quote"] is False
    assert stale["sandbox"]["positions"][0]["last_price"] == "8.00"
    quote_fetcher = lambda symbol: _observed_book(symbol, "7.00", _STAGE_ONE_SESSION, side="SELL")
    current = run_observation_cycle(**options, quote_fetcher=quote_fetcher)
    run, = current["triggered_runs"]
    assert calls == [] and run["trigger"] == "DIRECT_STOP_LOSS"
    assert "RISK_T1_LOCKED_DEFERRED" in run["risk_check"]["reasons"]
    assert run["proposal_status"] == "BLOCKED" and not current["multi_agent"]["pending_proposals"]
    deferred = run_observation_cycle(**options, quote_fetcher=quote_fetcher)
    assert deferred["triggered_runs"] == [] and calls == []


@pytest.mark.parametrize("event_time,current", [("2026-12-04 10:25:00", True), ("2026-12-03 15:00:00", False)])
def test_hybrid_uses_market_terminal_intraday_labels_only(sandbox_team_pair, monkeypatch, event_time, current):
    from aq_next import market_terminal
    from aq_next.sandbox_multi_agent import run_observation_cycle

    class IntradayProvider:
        provider_id = "fixture-intraday"

        def fetch_intraday(self, symbols, *, begin, end, minutes):
            assert symbols == ["002023.SZ"] and minutes == 5
            return ({"instrument_id": "CN.SZ.002023", "event_time": event_time, "open": "7.10",
                     "high": "7.20", "low": "7.00", "close": "7.00", "volume": 100, "source": self.provider_id},)

    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox)
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    terminal = market_terminal.MarketTerminal(IntradayProvider(), wall_clock=lambda: _STAGE_ONE_SESSION)
    monkeypatch.setattr(market_terminal, "MarketTerminal", lambda: terminal)
    result = run_observation_cycle(sandbox_store=sandbox, team_store=team, now_dt=_STAGE_ONE_SESSION)
    assert result["observed"][0]["current_quote"] is current
    if current:
        run, = result["triggered_runs"]
        assert run["trigger"] == "DIRECT_STOP_LOSS" and run["auto_executed"] is False
        assert run["proposal_status"] == "AUTO_SUBMITTED"
        order = result["sandbox"]["orders"][-1]
        assert order["state"] == "PENDING" and order["pending_reason"] == "QUOTE_UNAVAILABLE"
        assert order["fill_price"] is None and result["sandbox"]["positions"][0]["last_price"] == "7.00"
        assert result["observed"][0]["matching_status"] == "NO_QUALIFIED_COUNTERPARTY_QUOTE"
    else:
        assert result["triggered_runs"] == [] and result["sandbox"]["positions"][0]["last_price"] == "8.00"


def test_hybrid_entry_wakes_team_with_opt_out_cooldown_and_target(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO", "cooldown_minutes": 30}})
    team.add_watchlist_items([{"symbol": "002023.SZ", "auto_trade_enabled": False},
                              {"symbol": "603992.SH", "monitor_enabled": False}])
    team.upsert_symbol_strategy("002023.SZ", {"status": "ACTIVE", "entry_low": 7.9, "entry_high": 8.1, "target_position_pct": 5})
    quotes = []
    calls = []

    def quote(symbol):
        quotes.append(symbol)
        return {"last_price": "8.00"} if symbol == "002023.SZ" else None

    def model(role, *args):
        calls.append(role)
        if role == "synthesizer":
            return {"content": '验证建仓\n```json\n{"symbol":"002023.SZ","action":"BUY","confidence":0.9,"suggested_price":8,"suggested_quantity":100}\n```'}
        return {"content": "核验中"}

    options = dict(sandbox_store=sandbox, team_store=team, quote_fetcher=quote, llm_invoker=model,
                   allow_network_quotes=False, extra_watchlist=["CN.SH.601899", "002023.SZ"])
    first = run_observation_cycle(**options, now_dt=_STAGE_ONE_SESSION)
    assert quotes == ["002023.SZ", "601899.SH"] and len(calls) == 5
    run, = first["triggered_runs"]
    assert run["trigger"] == "ENTRY_ZONE_HIT" and run["proposal_status"] == "PENDING"
    assert run["risk_check"]["approved"] is True and not run["auto_executed"] and not sandbox.status()["orders"]
    assert run_observation_cycle(**options, now_dt=_STAGE_ONE_SESSION + timedelta(minutes=5))["triggered_runs"] == []
    assert len(calls) == 5
    team.upsert_symbol_strategy("002023.SZ", {"target_position_pct": 0})
    team.update_watchlist_item("002023", auto_trade_enabled=True)
    boundary = run_observation_cycle(**options, now_dt=_STAGE_ONE_SESSION + timedelta(minutes=31))["triggered_runs"]
    assert all(run["trigger"] != "ENTRY_ZONE_HIT" and not run["auto_executed"] for run in boundary)
    assert not sandbox.status()["orders"]


def test_hybrid_price_alert_and_manual_observation_continue(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "002023.SZ"}])
    team.update_config({"autopilot": {"cooldown_minutes": 1}})
    context = dict(sandbox_store=sandbox, team_store=team, allow_network_quotes=False,
                   llm_invoker=lambda *args: {"content": '无动作\n```json\n{"action":"HOLD"}\n```'})
    initial = run_observation_cycle(**context, now_dt=_STAGE_ONE_SESSION, quote_fetcher=lambda symbol: {"last_price": "8.00"},
                                    trigger="MANUAL_OBSERVATION", force_research=True)
    assert initial["triggered_runs"][0]["trigger"] == "MANUAL_OBSERVATION"
    changed = run_observation_cycle(**context, now_dt=_STAGE_ONE_SESSION + timedelta(minutes=2),
                                    quote_fetcher=lambda symbol: {"last_price": "8.30"})
    assert changed["triggered_runs"][0]["trigger"] == "PRICE_MOVE_ALERT"
    assert any(item["kind"] == "PRICE_ALERT_TRIGGERED" for item in changed["multi_agent"]["activity_log"])


def test_sandbox_eod_review_records_once_at_1505_and_supports_force(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_eod_review, run_observation_cycle

    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox)
    team.upsert_symbol_strategy("002023", {"status": "ACTIVE"})
    team.upsert_symbol_strategy("601899", {"status": "PAUSED"})
    close = _STAGE_ONE_SESSION.replace(hour=15, minute=5)
    options = dict(sandbox_store=sandbox, team_store=team)
    assert run_eod_review(**options, now_dt=close - timedelta(minutes=1))["status"] == "SKIPPED"
    cycle = run_observation_cycle(**options, now_dt=close, allow_network_quotes=False)
    assert cycle["status"] == "SKIPPED_OUTSIDE_TRADING_HOURS"
    review, = cycle["multi_agent"]["eod_reviews"]
    assert review["day"] == cycle["multi_agent"]["last_eod_review_day"] == "2026-12-04"
    assert review["total_equity"] == sandbox.status()["total_equity"] and "未重新核验" in review["summary"]
    assert review["strategy_counts"] == {"ACTIVE": 1, "PAUSED": 1, "DRAFT": 0}
    assert review["positions"][0]["strategy_status"] == "ACTIVE"
    assert run_eod_review(**options, now_dt=close + timedelta(minutes=2))["status"] == "SKIPPED"
    saturday = close + timedelta(days=1)
    assert run_eod_review(**options, now_dt=saturday)["status"] == "SKIPPED"
    assert run_eod_review(**options, now_dt=saturday, force=True)["status"] == "COMPLETED"
    team.update_config({"autopilot": {"eod_review_enabled": False}})
    assert run_eod_review(**options, now_dt=close + timedelta(days=3))["status"] == "SKIPPED"
    forced = run_eod_review(**options, now_dt=saturday, force=True)
    assert forced["status"] == "COMPLETED" and forced["review"] in team.status()["eod_reviews"]


def test_console_v4_http_watchlist_sync_undo_and_routes(tmp_path, monkeypatch):
    from aq_next import sandbox_session_dispatcher
    from aq_next.persistence.display_preferences import DisplayPreferences

    planned_symbols = ["603992.SH", "601899.SH", "002023.SZ"]
    classified_messages = []

    def classify(messages, payload, runtime, context, route_ready):
        classified_messages.append(json.loads(messages[1]["content"])["message"])
        return json.dumps({
            "speech_act": "ACTION",
            "constraints": {
                "no_order": False, "no_research": False, "only_advice": False, "allocation_mode": None,
            },
            "steps": [{
                "id": "s1", "op": "add_watchlist", "depends_on": [], "on_error": "stop",
                "params": {"symbols": planned_symbols},
            }],
            "clarify_question": None,
        })

    monkeypatch.setattr(sandbox_session_dispatcher, "_invoke_dispatch", classify)
    profile = tmp_path / "console-http"
    with ProfileLease.acquire(profile) as lease:
        prefs = DisplayPreferences(lease)
        prefs.save({"watchlist_symbol": "601899.SH", "watchlist_present": True})
        app = create_bootstrap_application(profile, lease)
        backend = start_backend(handler=handler_for_bootstrap(app))
        try:
            token = _csrf_token(backend.url)
            base = backend.url.rstrip("/") + "/api/local-sandbox/"

            def post(path, **payload):
                rc, body = _post_json(base + path, token, {"allow_network_quotes": False, **payload})
                assert rc == 200, body
                return body

            assert _post_json(base + "watchlist", "invalid", {})[0] == 403
            assert _post(backend.url, token, "local_sandbox_enable", {})[0] == 200
            assert post("symbols/resolve", query="紫金矿业")["match"]["symbol"] == "601899.SH"
            assert post("symbols/resolve", keyword="海特")["candidates"][0]["name"] == "海特高新"
            message = "松霖科技 紫金矿业 海特高新帮我关注并添加这三只企业的股票"
            result = post("chat/dispatch", message=message)
            assert classified_messages == [message]
            assert result["kind"] == "ACTION_RECEIPT" and result["undoable"]
            symbols = set(planned_symbols)
            assert set(result["followups"][0]["symbols"]) == symbols
            assert result["followups"][0]["action"] == "draft_strategies"
            assert set(prefs.read()["chart_watchlist"]) == symbols
            status = lambda: _post(backend.url, token, "local_sandbox_status", {})[1]
            assert {r["symbol"] for r in status()["multi_agent"]["watchlist_items"]} == symbols
            assert post("actions/undo", receipt_id=result["receipt_id"])["status"] == "UNDONE"
            assert prefs.read()["chart_watchlist"] == ["601899.SH"]
            assert status()["multi_agent"]["watchlist_items"] == []

            post("watchlist", action="add", symbols=["002023"])
            post("watchlist", action="toggle", symbols=["002023"], monitor_enabled=False)
            assert status()["multi_agent"]["autopilot"]["watchlist"] == []
            assert "002023.SZ" in prefs.read()["chart_watchlist"]
            post("watchlist", action="remove", symbols=["002023"])
            assert prefs.read()["chart_watchlist"] == ["601899.SH"]
            saved = post("strategies", action="upsert", symbol="002023", patch={"target_position_pct": 7})
            assert saved["strategy"]["target_position_pct"] == 7
            assert post("strategies", action="toggle", symbol="002023", enabled=False)["strategy"]["status"] == "PAUSED"
            post("strategies", action="delete", symbol="002023")
            assert not status()["multi_agent"]["symbol_strategies"]
            assert post("eod-review")["review"]["sandbox_only"] is True
            assert status()["broker_enabled"] is status()["live_enabled"] is False
            offline = post("symbols/resolve", query="300033")
            assert offline["match"]["symbol"] == "300033.SZ"
            codes = [f"{601100+i}.SH" for i in range(20)]
            batch = post("watchlist", action="add", symbols=codes)
            assert prefs.read()["chart_watchlist"] == ["601899.SH", *codes[:15]]
            assert {item["symbol"] for item in status()["multi_agent"]["watchlist_items"]} == set(codes)
            post("actions/undo", receipt_id=batch["receipt_id"])
            assert prefs.read()["chart_watchlist"] == ["601899.SH"]
            assert _post(backend.url, token, "local_sandbox_team_config", {"autopilot": {"eod_review_enabled": False}})[0] == 200
            assert post("eod-review")["status"] == "COMPLETED"
        finally:
            backend.close()
            app.close()


def _console_chat(pair, message, *, payload=None, **dependencies):
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox, team = pair
    return dispatch_sandbox_chat(
        sandbox_store=sandbox, team_store=team, profile_root=team.profile_root, allow_network_quotes=False,
        payload={"message": message, **(payload or {})}, **dependencies,
    )


def test_dispatch_enforces_budget_and_model_capabilities_on_wire(sandbox_team_pair, tmp_path, monkeypatch):
    from aq_next.providers import budgeted, openai_compatible
    from aq_next.providers.model_directory import list_model_directory
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.sandbox_session_dispatcher import SYSTEM_PROMPT

    requests = []
    dispatch_requests = []
    revoke_after_counter = False
    symbols = ["002023.SZ", "601899.SH"]

    def directory(request, *, timeout):
        return BytesIO(json.dumps({"data": [
            {"id": "unknown", "context_window": 16384},
            {"id": "known", "supported_reasoning_efforts": ["low"], "context_window": 16384},
        ]}).encode())

    def complete(request, *, timeout, cancel_signal=None):
        wire = json.loads(request.data)
        system = wire["messages"][0]["content"]
        if system == SYSTEM_PROMPT:
            dispatch_requests.append((wire, timeout))
            content = json.dumps({
                "speech_act": "ADVICE",
                "constraints": {
                    "no_order": False, "no_research": False, "only_advice": True, "allocation_mode": None,
                },
                "steps": [{
                    "id": "s1", "op": "single_chat", "depends_on": [], "on_error": "stop", "params": {},
                }],
                "clarify_question": None,
            })
        elif "模拟组合首席策略决策官" in system:
            content = json.dumps({"summary": "完成组合分析", "allocations": [
                {"symbol": symbol, "target_position_pct": 10, "reason": "样本"} for symbol in symbols
            ]})
        elif "首席策略决策官" in system:
            content = '{"action":"HOLD","confidence":0.8,"thesis":"观察","target_position_pct":10}'
        else:
            content = "a" * 1900
        if system != SYSTEM_PROMPT:
            requests.append((wire, len(request.data)))
        if revoke_after_counter and "唯一职责是挑刺" in system:
            team.cloud_grant({})  # Three analysts and the counter reviewer have already been sent.

        return BytesIO(json.dumps({
            "model": wire["model"], "choices": [{"message": {"content": content}}],
            "usage": {"prompt_tokens": 5, "completion_tokens": 5},
        }).encode())

    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    monkeypatch.setattr(budgeted, "_default_opener", complete)

    with ProfileLease.acquire(tmp_path) as lease:
        settings = LLMSettingsStore(tmp_path, profile_lease=lease)
        settings.save({
            "enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
            "base_url": "https://models.example/v1", "quick_model": "unknown", "deep_model": "known",
            "api_key": "fixture", "reasoning_effort": "low",
        })
        list_model_directory(settings, {}, remember_saved_models=True)
        _, team = sandbox_team_pair
        from aq_next.providers.personal_home_chat import chat_options
        models = {row["model"]: row for row in chat_options(settings, {})["models"]}

        def dispatch(message, **payload):
            route = models[payload["model"]]
            grant = {"connection_id": route["connection_id"], "service_id": route["service_id"], "allow_remote": True}
            return _console_chat(
                sandbox_team_pair, message, payload={**grant, **payload}, settings_store=settings, profile_lease=lease,
                quote_fetcher=lambda _: {"last_price": "10.00"}, news_fetcher=lambda _: {"items": []},
            )

        selection = {"model": "unknown", "service_id": "default", "reasoning_effort": "high",
                     "reasoning_effort_manual": True}
        dispatch("Explain the idea.", route_mode="single", include_context=False, model="known")
        assert requests[-1][0]["reasoning_effort"] == "low"
        classifier_wire, classifier_timeout = dispatch_requests[-1]
        assert classifier_wire["temperature"] == 0
        assert classifier_wire["reasoning_effort"] == "low"
        assert classifier_wire["max_tokens"] <= 1536
        assert 0 < classifier_timeout <= 8
        single = dispatch("Explain again.", route_mode="single", include_context=False,
                          context_tokens=3000, **selection)
        assert single["turn"]["reasoning_effort"] == "high"
        classifier_wire, _ = dispatch_requests[-1]
        assert "reasoning_effort" not in classifier_wire
        assert len(dispatch_requests) == 2
        wire, size = requests[-1]
        assert [row["role"] for row in wire["messages"]] == ["system", "user"]
        assert wire["reasoning_effort"] == "high" and "context_tokens" not in wire
        assert size + 32 * (1 + len(wire["messages"])) + wire["max_tokens"] <= 3000

        requests.clear()
        with pytest.raises(LocalSandboxError) as error:
            dispatch("Explain again.", route_mode="single", include_context=False, context_tokens=100, **selection)
        assert error.value.code == "SANDBOX_CONTEXT_TOO_SMALL" and not requests
        with pytest.raises(LocalSandboxError) as error:
            dispatch("Explain again.", route_mode="single", include_context=False,
                     **{**selection, "model": "known"})
        assert error.value.code == "SANDBOX_REASONING_UNVERIFIED" and not requests

        messages = [("海特高新制定策略", "TEAM"), ("海特高新和紫金矿业制定策略", "PORTFOLIO")]
        for message, kind in messages:
            requests.clear()
            selected = symbols if kind == "PORTFOLIO" else symbols[:1]
            result = dispatch(message, route_mode="team", symbols=selected, build_strategy=True,
                              context_tokens=12000, **selection)
            assert result["kind"] == kind
            run = result["run"]
            assert not (run["synth_failed"] if kind == "PORTFOLIO" else run["decision"]["synth_failed"])
            assert len(requests) == (11 if kind == "PORTFOLIO" else 5)
            for wire, size in requests:
                assert wire["reasoning_effort"] == ("high" if wire["model"] == "unknown" else "low")
                assert "context_tokens" not in wire
                assert size + 32 * (1 + len(wire["messages"])) + wire["max_tokens"] <= 12000

        requests.clear()
        result = dispatch(messages[-1][0], route_mode="team", symbols=symbols, build_strategy=True,
                          context_tokens=100, **selection)
        assert result["run"]["synth_failed"] and not requests

        team.sandbox_cloud_permissions(settings, {"enabled": True, "weixin": True, **{
            key: models["unknown"][key] for key in ("model", "connection_id", "service_id")
        }})
        bound = team.bind_cloud_context(settings, dict(selection), weixin=True)
        assert callable(bound["_cloud_grant_check"])
        requests.clear()
        revoke_after_counter = True
        revoked = dispatch(messages[0][0], route_mode="team", symbols=symbols[:1], build_strategy=True,
                           context_tokens=12000, **bound)
        assert revoked["run"]["decision"]["synth_failed"]
        assert len(requests) == 4
        assert not any("首席策略决策官" in wire["messages"][0]["content"] for wire, _ in requests)
        revoke_after_counter = False

        team.update_config({"role_models": {"synthesizer": {"model": "known", "service_id": "default"}}})
        changed = dispatch(messages[0][0], route_mode="team", symbols=symbols[:1], build_strategy=True,
                           context_tokens=12000, **selection)
        assert changed["run"]["decision"]["synth_failed"]  # override requires its own matching grant
        assert all(wire["model"] == "unknown" for wire, _ in requests)

        for name in ("unknown", "known"):
            team.sandbox_cloud_permissions(settings, {"enabled": True, **{
                k: models[name][k] for k in ("model", "connection_id", "service_id")
            }})
        requests.clear()
        mixed = dispatch(messages[0][0], route_mode="team", symbols=symbols[:1], build_strategy=True,
                         **team.bind_cloud_context(settings, selection, weixin=True))
        assert not mixed["run"]["decision"]["synth_failed"]
        assert sorted(wire["model"] for wire, _ in requests) == ["known"] + ["unknown"] * 4

        local_service = "svc-" + "a" * 24
        settings.save_named_chat_service(local_service, {
            "enabled": True, "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
            "deployment": "USER_CONFIGURED_LOCAL", "base_url": "http://127.0.0.1:1234/v1",
            "quick_model": "local", "deep_model": "local", "display_name": "local",
        }, create=True)
        requests.clear()
        mixed = _console_chat(sandbox_team_pair, messages[1][0], payload={
            "route_mode": "team", "service_id": local_service, "model": "local", "symbols": symbols,
            "build_strategy": True,
        }, settings_store=settings, profile_lease=lease, quote_fetcher=lambda _: {"last_price": "10.00"},
            news_fetcher=lambda _: {"items": []})
        assert mixed["kind"] == "PORTFOLIO" and not mixed["run"]["synth_failed"]
        assert sum(wire["model"] == "known" for wire, _ in requests) == 3
        assert all("可用资金 ¥" not in json.dumps(wire["messages"], ensure_ascii=False) for wire, _ in requests)



@pytest.mark.parametrize("suffix,quantity", [("", None), ("100股", 100)])
def test_compound_add_monitor_and_buy_keeps_the_named_stock(sandbox_team_pair, suffix, quantity):
    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "601899.SH", "monitor_enabled": False, "auto_trade_enabled": False}])
    display_changes = []

    def sync_display(desired):
        display_changes.append(desired)
        return {symbol: {"before": False, "after": present} for symbol, present in desired.items()}

    plan = (_dispatch_fixture(
        "ACTION", ("add_watchlist", {"symbols": ["601899.SH"]}, []),
        ("toggle_watchlist", {"symbols": ["601899.SH"], "monitor_enabled": True}, ["s1"]),
        ("stage_order", {"symbols": ["601899.SH"], "side": "buy", "quantity": quantity}, ["s2"]),
    ) if quantity is not None else _dispatch_fixture("CLARIFY", question="请填写委托股数。"))
    result = _console_chat(
        sandbox_team_pair, f"添加紫金矿业为自选并实行盯盘和买入{suffix}",
        payload={"symbol": "002023.SZ"}, sync_display_watchlist=sync_display,
        quote_fetcher=lambda symbol: {"last_price": "18.50"} if symbol == "601899.SH" else None,
        llm_invoker=_dispatch_model(plan),
    )
    if quantity is None:
        assert result["kind"] == "CLARIFY" and "请填写委托股数" in result["summary"]
        assert not display_changes and not team.status()["watchlist_items"][0]["monitor_enabled"]
        assert not sandbox.status()["orders"]
        return
    assert result["kind"] == "ACTION_CONFIRM" and result["action"] == "order"
    assert result["order"]["symbol"] == "601899.SH" and result["order"]["quantity"] == quantity
    assert display_changes and all(changes == {"601899.SH": True} for changes in display_changes)
    watched = team.status()["watchlist_items"][0]
    assert watched["symbol"] == "601899.SH" and watched["monitor_enabled"] is True
    assert watched["auto_trade_enabled"] is False
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO" and not sandbox.status()["orders"]
    repeated = _console_chat(sandbox_team_pair, "添加紫金矿业为自选并实行盯盘和买入100股",
                             payload={"symbol": "002023.SZ"}, llm_invoker=_dispatch_model(plan))
    assert repeated["order"]["symbol"] == "601899.SH" and not sandbox.status()["orders"]


def test_buy_without_quantity_and_compound_negation_or_ambiguity(sandbox_team_pair, tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver

    sandbox, team = sandbox_team_pair
    direct = _console_chat(sandbox_team_pair, "买入紫金矿业", quote_fetcher=lambda _: {"last_price": "18.50"})
    assert direct["action"] == "order" and direct["order"]["symbol"] == "601899.SH"
    assert direct["order"]["quantity"] is None and "请填写委托股数" in direct["summary"]
    for message in ("不要添加紫金矿业为自选并实行盯盘和买入", "添加紫金矿业为自选并实行盯盘和先别买入"):
        reply = _console_chat(sandbox_team_pair, message)
        assert reply["kind"] == "STATUS"
    assert not team.status()["watchlist_items"] and not sandbox.status()["orders"]
    resolver = AshareSymbolResolver(tmp_path, allow_network=False, directory_fetcher=lambda: [
        {"symbol": "600701.SH", "name": "海云科技"}, {"symbol": "600702.SH", "name": "海云设备"},
    ])
    no_match = _console_chat(
        sandbox_team_pair, "添加不存在的证券为自选并实行盯盘和买入",
        payload={"symbol": "002023.SZ"}, resolver=resolver,
        llm_invoker=_dispatch_model(_dispatch_fixture("CLARIFY", question="请核对证券简称。")),
    )
    assert no_match["kind"] == "CLARIFY"
    reply = _console_chat(
        sandbox_team_pair, "添加海云为自选并实行盯盘和买入", resolver=resolver,
        llm_invoker=_dispatch_model(_dispatch_fixture("CLARIFY", question="是海云科技还是海云设备？请提供股数。")),
    )
    assert reply["kind"] == "CLARIFY"
    assert all(name in reply["summary"] for name in ("海云科技", "海云设备"))
    assert not team.status()["watchlist_items"] and not sandbox.status()["orders"]
    plan = _dispatch_fixture(
        "ACTION", ("add_watchlist", {"symbols": ["600702.SH"]}, []),
        ("stage_order", {"symbols": ["600702.SH"], "side": "buy", "quantity": 100}, ["s1"]),
    )
    resumed = _console_chat(sandbox_team_pair, "添加海云设备为自选并买入100股", resolver=resolver,
                            llm_invoker=_dispatch_model(plan))
    assert resumed["order"]["symbol"] == "600702.SH"
    assert {row["symbol"] for row in team.status()["watchlist_items"]} == {"600702.SH"}


@pytest.mark.parametrize("message,price", [
    ("关注紫金矿业，并以每股10元买入100股", "10"),
    ("添加紫金矿业为自选并实行盯盘和按限价10.25元买入100股", "10.25"),
])
def test_compound_price_led_order_preserves_symbol_and_limit(sandbox_team_pair, message, price):
    plan = _dispatch_fixture(
        "ACTION", ("add_watchlist", {"symbols": ["601899.SH"]}, []),
        ("stage_order", {"symbols": ["601899.SH"], "side": "buy", "quantity": 100,
                         "limit_price": float(price)}, ["s1"]),
    )
    result = _console_chat(
        sandbox_team_pair, message, payload={"symbol": "002023.SZ"},
        quote_fetcher=lambda symbol: {"last_price": "18.50"} if symbol == "601899.SH" else None,
        llm_invoker=_dispatch_model(plan),
    )
    assert result["kind"] == "ACTION_CONFIRM" and result["action"] == "order"
    order = result["order"]
    assert order["symbol"] == "601899.SH" and order["side"] == "BUY"
    assert order["quantity"] == 100 and order["limit_price"] == price and order["reference_price"] == "18.50"
    assert f"限价 ¥{price}/股，100 股" in result["summary"]
    assert not sandbox_team_pair[0].status()["orders"]


def test_portfolio_intro_keeps_all_named_symbols_and_rejects_unknowns(sandbox_team_pair, monkeypatch):
    from aq_next import sandbox_chat_router
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver

    _, team = sandbox_team_pair
    resolver = AshareSymbolResolver(team.profile_root, allow_network=False)
    meetings = []

    def run_research(items, request, runtime, sandbox_store, team_store):
        meetings.append((request["message"], [item["symbol"] for item in items]))
        return {"kind": "PORTFOLIO"}

    monkeypatch.setattr(sandbox_chat_router, "_run_research", run_research)
    plan = _dispatch_fixture("ACTION", (
        "run_research", {"symbols": ["601899.SH", "002023.SZ", "603992.SH"]}, [],
    ))
    for prefix in ("为", "请为", "帮我给"):
        message = prefix + "紫金矿业、海特高新和松霖科技对比制定策略"
        result = _console_chat(sandbox_team_pair, message, resolver=resolver, llm_invoker=_dispatch_model(plan))
        assert result["kind"] == "PORTFOLIO"
        assert meetings[-1] == (message, ["601899.SH", "002023.SZ", "603992.SH"])

    result = _console_chat(
        sandbox_team_pair, "为紫金矿业、火星智造科技有限公司和松霖科技对比制定策略",
        resolver=resolver, payload={"market_hint": {"symbol": "002023.SZ"}},
        llm_invoker=_dispatch_model(_dispatch_fixture("CLARIFY", question="请核对火星智造科技有限公司的证券代码。")),
    )
    assert result["kind"] == "CLARIFY"
    assert "火星智造科技有限公司" in result["summary"]
    assert len(meetings) == 3


def test_console_v4_strategy_edits_config_undo_and_confirmations(sandbox_team_pair):
    from aq_next.sandbox_chat_actions import undo_sandbox_action

    sandbox, team = sandbox_team_pair
    team.upsert_symbol_strategy("002023", {"target_position_pct": 4, "status": "ACTIVE"})
    edited = _console_chat(sandbox_team_pair, "把海特高新止损改到 6%，目标仓位改 15%")
    card = team.status()["symbol_strategies"]["002023.SZ"]
    assert edited["kind"] == "ACTION_RECEIPT" and edited["undoable"]
    assert (card["stop_loss_pct"], card["target_position_pct"]) == (6, 15)
    undo_sandbox_action(team, edited["receipt_id"])
    assert team.status()["symbol_strategies"]["002023.SZ"]["target_position_pct"] == 4
    initial_interval = team.status()["autopilot"]["poll_interval_minutes"]
    updated = _console_chat(sandbox_team_pair, "把巡检间隔改 10 分钟")
    assert updated["undoable"] and team.status()["autopilot"]["poll_interval_minutes"] == 10
    undo_sandbox_action(team, updated["receipt_id"])
    assert team.status()["autopilot"]["poll_interval_minutes"] == initial_interval
    full = _console_chat(sandbox_team_pair, "开启全自动交易")
    assert full["kind"] == "ACTION_CONFIRM" and full["action"] == "full_auto"
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
    order = _console_chat(sandbox_team_pair, "买入海特高新 100 股",
                          payload={"market_hint": {"symbol": "601899.SH", "reference_price": "99.99"}})
    assert order["kind"] == "ACTION_CONFIRM" and order["order"]["symbol"] == "002023.SZ"
    assert order["order"]["quantity"] == 100 and order["order"].get("reference_price") != "99.99"
    assert not sandbox.status()["orders"]


def test_console_v4_ambiguous_and_unresolved_never_use_chart(sandbox_team_pair):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver

    resolver = AshareSymbolResolver(allow_network=False, directory_fetcher=lambda: [
        {"symbol": "600701.SH", "name": "海云科技"}, {"symbol": "600702.SH", "name": "海云设备"}])
    hints = {"market_hint": {"symbol": "601899.SH"}}
    ambiguous = _console_chat(sandbox_team_pair, "请添加海云", payload=hints, resolver=resolver)
    assert ambiguous["kind"] == "CANDIDATE_CONFIRM"
    assert {s["symbol"] for s in ambiguous["candidates"]} == {"600701.SH", "600702.SH"}
    unknown = _console_chat(sandbox_team_pair, "帮我关注火星智造科技有限公司", payload=hints, resolver=resolver)
    assert "火星智造" in unknown["summary"]
    assert sandbox_team_pair[1].status()["watchlist_items"] == []


def test_console_v4_per_stock_commands_and_status(sandbox_team_pair):
    _, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "601899.SH"}, {"symbol": "603992.SH"}])
    team.upsert_symbol_strategy("603992", {"status": "ACTIVE"})
    reply = _console_chat(sandbox_team_pair, "紫金矿业只观察不自动交易")
    assert reply["kind"] == "ACTION_RECEIPT"
    item = next(row for row in team.status()["watchlist_items"] if row["symbol"] == "601899.SH")
    assert item["monitor_enabled"] and not item["auto_trade_enabled"]
    assert _console_chat(sandbox_team_pair, "暂停松霖科技策略")["undoable"]
    assert team.status()["symbol_strategies"]["603992.SH"]["status"] == "PAUSED"
    summary = _console_chat(sandbox_team_pair, "看看我的自选、持仓和策略")["summary"]
    assert all(word in summary for word in ["松霖科技", "紫金矿业", "策略", "持仓"])
    assert _console_chat(sandbox_team_pair, "把紫金矿业移出关注")["undoable"]
    assert [r["symbol"] for r in team.status()["watchlist_items"]] == ["603992.SH"]


def _dispatch_fixture(speech_act, *operations, constraints=None, question=None):
    flags = {"no_order": False, "no_research": False, "only_advice": False, "allocation_mode": None}
    flags.update(constraints or {})
    return {
        "speech_act": speech_act, "constraints": flags, "clarify_question": question,
        "steps": [
            {"id": f"s{index}", "op": operation, "params": params,
             "depends_on": dependencies, "on_error": "stop"}
            for index, (operation, params, dependencies) in enumerate(operations, 1)
        ],
    }


def _dispatch_model(plan, calls=None):
    def model(role, system, prompt, *_):
        if calls is not None:
            calls.append(role)
        if role == "session_dispatcher":
            assert json.loads(prompt)["message"]
            return {"content": json.dumps(plan, ensure_ascii=False)}
        if role == "synthesizer":
            return {"content": '{"action":"HOLD","confidence":0.7}'}
        return {"content": "等待新证据"}
    return model

def test_console_v4_dispatch_mode_selects_chat_or_team(sandbox_team_pair):
    for mode, message, expected in [
        ("single", "分析紫金矿业", "SINGLE"), ("auto", "你好", "SINGLE"),
        ("auto", "看看紫金矿业的经营情况", "TEAM"), ("team", "分析当前标的", "TEAM"),
    ]:
        step = (("run_research", {"symbols": ["601899.SH"]}, []) if expected == "TEAM"
                else ("single_chat", {}, []))
        result = _console_chat(sandbox_team_pair, message,
                               llm_invoker=_dispatch_model(_dispatch_fixture("ADVICE", step)),
                               payload={"route_mode": mode, "symbol": "601899.SH"})
        assert result["kind"] == expected
        if expected == "TEAM":
            assert result["run"]["symbol"] == "601899.SH"

@pytest.mark.parametrize("message,watchlist,positions", [
    ("查询我当前仓位，选股持仓等信息", True, True),
    ("查询我当前选股持仓等信息", True, True),
    ("请问我的自选股里有哪些股票？", True, False),
    ("我的自选股都有哪些股票", True, False),
    ("当前持仓有哪些股票", False, True),
    ("查询我的自选和仓位", True, True),
    ("我的自选股和持仓怎么样", True, True),
])
def test_console_inventory_queries_use_local_status(sandbox_team_pair, message, watchlist, positions):
    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox, symbol="601899.SH")
    team.add_watchlist_items([{"symbol": "002023.SZ", "name": "海特高新"}])
    model_calls = []

    def model(role, *_):
        model_calls.append(role)
        return {"content": "{}"}

    reply = _console_chat(sandbox_team_pair, message, llm_invoker=model)

    assert reply["kind"] == "STATUS"
    assert ("海特高新" in reply["summary"]) is watchlist
    assert ("601899.SH" in reply["summary"] and "100 股" in reply["summary"]) is positions
    assert ("仓位占比 0.80%" in reply["summary"]) is positions
    assert set(model_calls) <= {"session_dispatcher"}


def test_console_add_to_my_watchlist_is_an_action(sandbox_team_pair):
    reply = _console_chat(sandbox_team_pair, "把紫金矿业加入我的自选股")

    assert reply["kind"] == "ACTION_RECEIPT"
    assert [row["symbol"] for row in sandbox_team_pair[1].status()["watchlist_items"]] == ["601899.SH"]


@pytest.mark.parametrize("prefix", ["", "查询我的自选，然后"])
def test_console_recommendation_using_holdings_runs_topic_discovery(sandbox_team_pair, prefix):
    model_calls = []
    _seed_stage_one_holding(sandbox_team_pair[0], symbol="601899.SH")
    operations = [("query_account", {"views": ["watchlist"], "set_op": "none"}, [])] if prefix else []
    operations.append(("discover_topic", {}, []))

    def model(role, system, prompt, *_):
        model_calls.append(role)
        if role == "session_dispatcher":
            return {"content": json.dumps(_dispatch_fixture("ADVICE", *operations))}
        assert "601899.SH" in prompt and "可用资金" not in prompt
        return {"content": '{"candidates":[{"symbol":"002023.SZ","name":"海特高新"}]}'}

    reply = _console_chat(sandbox_team_pair, prefix + "根据当前持仓推荐3只股票？", llm_invoker=model)

    assert reply["kind"] == "CANDIDATE_CONFIRM"
    assert reply["topic"] is True
    assert "002023.SZ" in {row["symbol"] for row in reply["candidates"]}
    assert model_calls == ["session_dispatcher", "topic_research"]
    if prefix:
        assert [row["kind"] for row in reply["sub_results"]] == ["STATUS", "CANDIDATE_CONFIRM"]


def test_console_v4_topic_candidates_check_code_and_name(sandbox_team_pair):
    def model(role, *args):
        if role == "session_dispatcher":
            return {"content": json.dumps(_dispatch_fixture("ADVICE", ("discover_topic", {}, [])))}
        assert role == "topic_research"
        return {"content": json.dumps({"candidates": [
            {"symbol": "002023.SZ", "name": "海特高新", "reason": "航空业务"},
            {"symbol": "600123.SH", "name": "虚构航空", "reason": "编造"},
            {"symbol": "601899.SH", "name": "虚构科技", "reason": "名称不符"},
        ]}, ensure_ascii=False)}

    result = _console_chat(sandbox_team_pair, "帮我找 3 只低空经济龙头关注", llm_invoker=model)
    assert result["kind"] == "CANDIDATE_CONFIRM"
    assert "002023.SZ" in {s["symbol"] for s in result["candidates"]}
    assert not {"600123.SH", "601899.SH"} & {s["symbol"] for s in result["candidates"]}
    assert not sandbox_team_pair[1].status()["watchlist_items"]


def test_console_v4_portfolio_ranking_and_each_persisted_card(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    ranked = ["601899.SH", "002023.SZ", "603992.SH"]
    quotes, notices = set(), set()

    def quote(symbol):
        quotes.add(symbol)
        return {"last_price": "10.00"}

    def news(symbol):
        notices.add(symbol)
        return {"status": "OBSERVED", "items": [{"title": f"{symbol} 经营公告", "publication_date": "2026-12-04",
                                                  "kind": "OFFICIAL_ANNOUNCEMENT"}]}

    def model(role, *args):
        if role == "session_dispatcher":
            value = _dispatch_fixture(
                "ACTION", ("add_watchlist", {"symbols": ["603992.SH", "002023.SZ", "601899.SH"]}, []),
                ("run_research", {"symbols": ["603992.SH", "002023.SZ", "601899.SH"]}, ["s1"]),
            )
        elif role == "portfolio_synthesizer":
            value = {"summary": "优先紫金，分散配置。", "allocations": [
                {"symbol": s, "target_position_pct": 80, "reason": "按确定性排序"} for s in ranked]}
        elif role == "synthesizer":
            value = {"action": "HOLD", "confidence": 0.8, "thesis": "分批观察", "target_position_pct": 10}
        else:
            return {"content": f"{role}：盘面观察"}
        return {"content": "```json\n" + json.dumps(value, ensure_ascii=False) + "\n```"}

    team.update_config({"autopilot": {"max_position_pct": 40}})
    result = _console_chat(sandbox_team_pair, "帮我关注松霖科技、海特高新和紫金矿业，并对比制定策略",
                           llm_invoker=model, quote_fetcher=quote, news_fetcher=news)
    assert result["kind"] == result["run"]["run_kind"] == "PORTFOLIO"
    run = result["run"]
    assert "紫金" in run["summary"] and [r["symbol"] for r in run["allocations"]] == ranked
    weights = {row["symbol"]: row["target_position_pct"] for row in run["allocations"]}
    assert max(weights.values()) <= 40 and sum(weights.values()) <= 100
    assert quotes == notices == set(ranked)
    state = team.status()
    assert set(state["symbol_strategies"]) == set(ranked) == {s["symbol"] for s in state["watchlist_items"]}
    for stock in run["stocks"]:
        assert len([role for role in stock["roles"] if role["role_id"] != "synthesizer"]) == 4
        assert stock["news"]["items"][0]["title"].startswith(stock["symbol"])
        assert state["symbol_strategies"][stock["symbol"]] == stock["strategy_card"]
        assert stock["strategy_card"]["target_position_pct"] == weights[stock["symbol"]]
    assert state["recent_runs"][-1]["run_id"] == run["run_id"] and not sandbox.status()["orders"]


def test_market_suggestions_and_chat_mentions_share_verified_identities(monkeypatch):
    from aq_next import ashare_symbol_resolver as directory

    calls = []

    def transport(request, *, timeout):
        url = urlparse(request.full_url)
        args = parse_qs(url.query or url.path.removeprefix("/suggest/"))
        query = (args.get("q") or args.get("input") or args["key"])[0]
        calls.append((url.hostname, query))
        if url.hostname == "smartbox.gtimg.cn":
            row = {
                "sls": "sh~601127~赛力斯~sls~GP-A", "赛力斯": "sh~601127~赛力斯~sls~GP-A",
                "dfcf": r"sz~300059~\u4e1c\u65b9\u8d22\u5bcc~dfcf~GP-A",
                "万科": "sz~000002~万科A~wka~GP-A",
                "小康股份": "sh~601127~赛力斯~sls~GP-A",
            }.get(query, "")
            return BytesIO(f'v="{row}"'.encode())
        if url.hostname == "searchapi.eastmoney.com":
            data = [{"Classify": "AStock", "Code": "300274", "Name": "阳光电源", "PinYin": "ygdy"}] if query == "阳光电源" else []
            return BytesIO(json.dumps({"QuotationCodeTable": {"Data": data}}).encode())
        assert url.hostname == "suggest3.sinajs.cn"
        row = {
            "小康股份": "赛力斯,11,601127,sh601127,赛力斯,sls,,,,,,小康股份",
            "832566": "北交测试,11,832566,bj832566,北交测试,bjcs",
            "同花顺": "同花顺,11,300033,sz300033,同花顺,ths",
        }.get(query, "")
        return BytesIO(f'v="{row}"'.encode("gbk"))

    monkeypatch.setattr(directory.market_transport, "open_market_url", transport)
    for message in ["sls 阳光电源 832566.BJ帮我关注", "帮我关注sls、阳光电源、832566.BJ"]:
        resolver = directory.AshareSymbolResolver(allow_network=False, suggest_fetcher=directory._online_suggest_lookup)
        found = resolver.extract_mentions_from_text(message)
        assert [(r["symbol"], r["name"]) for r in found["resolved"]] == [
            ("601127.SH", "赛力斯"), ("300274.SZ", "阳光电源"), ("832566.BJ", "北交测试")]
        assert found["ambiguous"] == found["unresolved"] == []
    for query, expected in [
        ("小康股份", "601127.SH"), ("dfcf", "300059.SZ"), ("万科", "000002.SZ"), ("同花顺", "300033.SZ"),
        ("宁王", "300750.SZ"), ("迪王", "002594.SZ"), ("京东方", "000725.SZ"),
        ("贵州茅台股份有限公司", "600519.SH"),
    ]:
        assert resolver.resolve_query(query)["match"]["symbol"] == expected
    assert [host for host, q in calls if q == "小康股份"] == [
        "smartbox.gtimg.cn", "searchapi.eastmoney.com", "suggest3.sinajs.cn"]
    assert resolver.resolve_query("火星不存在股份有限公司")["status"] == "UNRESOLVED"


@pytest.mark.parametrize("status,monitor", [("PAUSED", True), ("DRAFT", True), ("ACTIVE", False)])
def test_patrol_respects_card_and_per_stock_switch_even_for_holdings(sandbox_team_pair, status, monitor):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    _seed_stage_one_holding(sandbox)
    team.add_watchlist_items([{"symbol": "002023.SZ", "monitor_enabled": monitor}])
    team.upsert_symbol_strategy("002023", {"status": status, "entry_low": 6, "entry_high": 8, "stop_loss_price": 7.9})
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    quotes = []

    def quote(symbol):
        quotes.append(symbol)
        return {"last_price": "7.00"}

    result = run_observation_cycle(sandbox_store=sandbox, team_store=team, now_dt=_STAGE_ONE_SESSION,
                                   allow_network_quotes=False, quote_fetcher=quote, extra_watchlist=["002023"],
                                   llm_invoker=lambda role, *_: {"content": '{"action":"HOLD"}'})
    assert quotes == (["002023.SZ"] if monitor else [])
    assert not any(r["trigger"] in {"DIRECT_STOP_LOSS", "STOP_LOSS_TRIGGERED", "ENTRY_ZONE_HIT"}
                   for r in result["triggered_runs"])
    assert len(sandbox.status()["orders"]) == 1


def test_open_pending_patrol_without_book_updates_reason_and_preserves_remaining_reservation(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    opening = _STAGE_ONE_SESSION
    symbol = "002023.SZ"
    accepted = sandbox.submit_order(
        {"symbol": symbol, "side": "BUY", "limit_price": "8.00", "quantity": 200},
        now_dt=opening.replace(hour=9, minute=0),
    )
    assert accepted["order"]["pending_reason"] == "MARKET_CLOSED"
    order_id = accepted["order"]["order_id"]

    def patrol(moment, book=None):
        return run_observation_cycle(
            sandbox_store=sandbox, team_store=team, pending_only=True, now_dt=moment,
            allow_network_quotes=False, execution_quote_fetcher=lambda _: book,
        )["sandbox"]

    waiting = patrol(opening)
    assert waiting["orders"][-1]["pending_reason"] == "QUOTE_UNAVAILABLE"
    assert waiting["available_cash"] == accepted["sandbox"]["available_cash"]
    assert waiting["reserved_cash"] == accepted["sandbox"]["reserved_cash"]
    assert waiting["fills"] == []
    assert patrol(opening + timedelta(seconds=1))["version"] == waiting["version"]

    partial_at = opening + timedelta(seconds=2)
    partial = patrol(partial_at, _observed_book(symbol, "8.00", partial_at, quantity=100))
    assert partial["orders"][-1]["filled_quantity"] == 100
    outage = patrol(partial_at + timedelta(seconds=1))
    assert outage["orders"][-1]["pending_reason"] == "QUOTE_UNAVAILABLE"
    assert outage["orders"][-1]["remaining_quantity"] == 100
    for field in ("available_cash", "reserved_cash", "positions", "fills"):
        assert outage[field] == partial[field]

    expired = sandbox.order_receipt(order_id, now_dt=opening.replace(hour=15, minute=0))
    assert expired["status"] == "EXPIRED"
    assert expired["order"]["filled_quantity"] == 100
    assert sandbox.status(now_dt=opening.replace(hour=15, minute=0))["reserved_cash"] == "0.00"


@pytest.mark.parametrize("has_book", [False, True])
def test_strategy_patrol_keeps_display_context_and_matches_only_execution_book(sandbox_team_pair, monkeypatch, has_book):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    team.update_config({"execution_quote_mode": "STRICT_AUTHORIZED_BRIDGE_ONLY"})
    now = _STAGE_ONE_SESSION
    symbol = "002023.SZ"
    sandbox.submit_order({"symbol": symbol, "side": "BUY", "limit_price": "8.00", "quantity": 100},
                         now_dt=now - timedelta(seconds=1))
    team.add_watchlist_items([{"symbol": symbol}])
    chart_calls = []
    meetings = []

    def display_chart(_, requested, *, interval, limit):
        chart_calls.append((requested, interval))
        return {
            "quote": {"last": "7.90", "as_of": now.isoformat()},
            "data": {"origin": "TEST_DISPLAY_CHART", "display_only": True},
            "bars": [{"time": now.isoformat(), "close": "7.90"}],
        }

    def execution_book(requested):
        assert requested == symbol
        if has_book:
            packet = _observed_book(requested, "8.00", now, quantity=100)
            del packet["quote"]
            return packet
        return None

    def meeting(**kwargs):
        meetings.append(kwargs["observed_market"])
        return {"run": {}}

    monkeypatch.setattr("aq_next.market_terminal.MarketTerminal.read", display_chart)
    monkeypatch.setattr("aq_next.sandbox_multi_agent.run_multi_agent_meeting", meeting)
    result = run_observation_cycle(
        sandbox_store=sandbox, team_store=team, now_dt=now, force_research=True,
        execution_quote_fetcher=execution_book,
    )
    assert chart_calls == [(symbol, "5m")]
    assert len(meetings) == 1 and meetings[0]["last_price"] == "7.90"
    assert result["observed"][0]["source"] == "TEST_DISPLAY_CHART"
    order = result["sandbox"]["orders"][-1]
    if has_book:
        assert result["matched_orders_count"] == 1
        assert order["fill_price"] == "8.00"
    else:
        assert result["matched_orders_count"] == 0
        assert result["sandbox"]["fills"] == []
        assert order["pending_reason"] == "QUOTE_UNAVAILABLE"


def test_manual_patrol_outside_session_never_executes_and_paused_does_not_fetch(sandbox_team_pair):
    from aq_next.sandbox_multi_agent import run_observation_cycle

    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "002023.SZ"}])
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    args = dict(sandbox_store=sandbox, team_store=team, now_dt=_STAGE_ONE_SESSION.replace(hour=20),
                force_research=True, trigger="MANUAL_OBSERVATION", allow_network_quotes=False,
                llm_invoker=lambda *_: {"content": '{"action":"BUY","confidence":0.95,"suggested_quantity":100,"suggested_price":8}'})
    result = run_observation_cycle(**args, quote_fetcher=lambda s: {"last_price": 8})
    assert result["triggered_runs"][0]["auto_executed"] is False and not sandbox.status()["orders"]
    sandbox.pause()
    assert run_observation_cycle(**args, quote_fetcher=lambda s: pytest.fail(s))["reason"] == "SANDBOX_NOT_ACTIVE"


def test_reset_circuit_keeps_confirmation_and_reanchors_to_current_equity(sandbox_team_pair):
    _, team = sandbox_team_pair
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO", "drawdown_circuit_pct": 5}})
    team.evaluate_circuit("2026-12-04", 100000)
    assert team.evaluate_circuit("2026-12-04", 94000)["tripped"]
    team.reset_circuit("2026-12-04", "94000.00")
    ap = team.status()["autopilot"]
    assert ap["execution_mode"] == "SEMI_AUTO" and ap["circuit_tripped_at"] is None
    assert team.evaluate_circuit("2026-12-04", 94000)["drawdown_pct"] == 0


@pytest.mark.parametrize("message,qty,price", [
    ("拿 1 万块买海特高新", 1200, 8), ("用 5000 元试探买入", 600, 8),
    ("它买入2手", 200, 8), ("按 8.2 元限价买入海特高新 100 股", 100, 8.2),
    ("当前这只卖一半", 200, 8), ("减半仓", 200, 8), ("清仓", 400, 8),
])
def test_spoken_order_amount_lots_and_reference(sandbox_team_pair, message, qty, price):
    sandbox, _ = sandbox_team_pair
    _seed_stage_one_holding(sandbox, quantity=400)
    if "万" in message or "5000" in message:
        terms = {"side": "buy", "amount": 10000 if "万" in message else 5000}
    elif "半" in message or "清仓" in message:
        terms = {"side": "sell", "fraction": 1 if "清仓" in message else .5}
    else:
        terms = {"side": "buy", "quantity": qty}
        if "限价" in message:
            terms["limit_price"] = price
    plan = _dispatch_fixture("ACTION", ("stage_order", {"symbols": ["002023.SZ"], **terms}, []))
    result = _console_chat(sandbox_team_pair, message, payload={"market_hint": {"symbol": "002023.SZ"}},
                           quote_fetcher=lambda symbol: {"last_price": 8}, llm_invoker=_dispatch_model(plan))
    assert result["kind"] == "ACTION_CONFIRM" and result["action"] == "order"
    assert (result["order"]["symbol"], result["order"]["quantity"]) == ("002023.SZ", qty)
    assert float(result["order"]["limit_price"]) == price and len(sandbox.status()["orders"]) == 1


@pytest.mark.parametrize("message,side,size,expected_side,quantity", [
    ("把海特高新多拿两手", "buy", {"quantity": 200}, "BUY", 200),
    ("按最新价增持海特高新2手", "buy", {"quantity": 200, "price_mode": "market_ref"}, "BUY", 200),
    ("将002023.SZ减仓到100股", "sell", {"target_quantity": 100}, "SELL", 300),
    ("用1万元买紫金矿业", "buy", {"amount": 10000}, "BUY", 1200),
    ("把海特高新持仓调到5000元", "buy", {"target_amount": 5000}, "BUY", 200),
    ("把海特高新加到2成仓", "buy", {"target_fraction": .2}, "BUY", 2000),
    ("海特高新出一半", "sell", {"fraction": .5}, "SELL", 200),
    ("把海特高新的目标仓位调到0%", "sell", {"target_fraction": 0}, "SELL", 400),
])
def test_sprint2a_portfolio_primitives(sandbox_team_pair, message, side, size, expected_side, quantity):
    store, _ = sandbox_team_pair
    _seed_stage_one_holding(store, quantity=400)
    symbol = "601899.SH" if "紫金矿业" in message else "002023.SZ"
    params = {"symbols": [symbol], "side": side, **size}
    card = _console_chat(sandbox_team_pair, message, llm_invoker=_dispatch_model(
        _dispatch_fixture("ACTION", ("stage_order", params, []))), quote_fetcher=lambda _: {"last_price": 8})
    assert card["kind"] == "ACTION_CONFIRM", card["summary"]
    assert (card["order"]["symbol"], card["order"]["side"], card["order"]["quantity"]) == (symbol, expected_side, quantity)
    assert len(store.status()["orders"]) == 1


def test_sprint2a_target_noop_reverse_and_explicit_limit(sandbox_team_pair):
    store, _ = sandbox_team_pair
    _seed_stage_one_holding(store, quantity=200)
    for target in (100, 200):
        reply = _console_chat(sandbox_team_pair, f"将002023.SZ持仓追加到{target}股")
        assert reply["kind"] == "STATUS" and "目标" in reply["summary"]
    reply = _console_chat(sandbox_team_pair, "将002023.SZ持仓追加到300股限价7.60元")
    assert reply["order"]["quantity"] == 100 and Decimal(reply["order"]["limit_price"]) == Decimal("7.60")
    assert len(store.status()["orders"]) == 1


def test_sprint2a_frozen_cash_t1_and_book_reference(sandbox_team_pair):
    from aq_next.sandbox_chat_router import _sized_order
    store, _ = sandbox_team_pair
    _seed_stage_one_holding(store, quantity=100, available=False)
    store.submit_order({"command_key": "freeze", "symbol": "601899.SH", "side": "BUY", "quantity": 10000,
                        "limit_price": "9.00", "reference_price": "10.00"})
    item = {"symbol": "002023.SZ", "name": "海特高新"}
    def stage(text, terms, quote=None):
        return _sized_order(text, item, terms, store, {}, quote, False)
    weight = stage("把海特高新调到50%仓位", {"target_fraction": .5, "side": "buy"})
    assert weight["order"]["allocation_budget"] == store.status()["available_cash"]
    assert weight["order"]["quantity"] == 1100
    locked = stage("清仓", {"target_fraction": 0, "side": "sell"})
    assert locked["kind"] == "STATUS" and "可卖 0" in locked["summary"]
    order = stage("卖一价买入", {"quantity": 100, "side": "buy", "price_mode": "market_ref"},
                  lambda s: _observed_book(s, 8, _STAGE_ONE_SESSION, side="SELL"))
    assert Decimal(order["order"]["limit_price"]) == Decimal("8.01")
    missing = stage("卖一价买入", {"quantity": 100, "side": "buy", "price_mode": "market_ref"})
    assert missing["kind"] == "STATUS" and "限价" in missing["summary"]
    assert len(store.status()["orders"]) == 2


def test_sprint2a_rebalance_sells_first_without_advancing_on_unsettled_cash(sandbox_team_pair):
    from aq_next.sandbox_chat_router import _read_continuation
    store, _ = sandbox_team_pair
    _seed_stage_one_holding(store, quantity=200)
    plan = _dispatch_fixture("ACTION", ("stage_order", {"symbols": ["601899.SH"], "side": "buy", "quantity": 100}, []),
                             ("stage_order", {"symbols": ["002023.SZ"], "side": "sell", "quantity": 200}, []))
    card = _console_chat(sandbox_team_pair, "买入紫金矿业100股，同时卖出海特高新200股",
                         llm_invoker=_dispatch_model(plan), quote_fetcher=lambda _: {"last_price": 8})
    assert card["order"]["side"] == "SELL" and card["order"]["symbol"] == "002023.SZ"
    assert "per_symbol_results" not in card
    first = store.submit_order({**card["order"], "command_key": "rebalance-sell"})
    assert first["status"] == "PENDING"
    remaining = _read_continuation(card["resume"], store.account_id)["steps"]
    assert len(remaining) == 1 and remaining[0]["watchlist_item"]["symbol"] == "601899.SH"
    assert len(store.status()["orders"]) == 2 and store.status()["available_cash"] == first["sandbox"]["available_cash"]


@pytest.mark.parametrize("words,mode,terms,expected", [
    ("各卖100股", "per_symbol", {"side": "sell", "quantity": 100}, ("SELL", 100)),
    ("合计卖300股", "total", {"side": "sell", "quantity": 300}, ("SELL", 100)),
    ("各买一手", "per_symbol", {"side": "buy", "quantity": 100}, ("BUY", 100)),
    ("各调到10%仓位", "per_symbol", {"side": "buy", "target_fraction": .1}, ("BUY", 1100)),
    ("合计卖400股", "total", {"side": "sell", "quantity": 400}, None),
    ("卖100股", "unknown", {"side": "sell", "quantity": 100}, None),
])
def test_sprint2a_per_symbol_and_total_allocation(sandbox_team_pair, words, mode, terms, expected):
    sandbox, _ = sandbox_team_pair
    symbols = ["002023.SZ", "601899.SH"]
    _seed_stage_one_holding(sandbox, symbol=symbols[0], quantity=100)
    _seed_stage_one_holding(sandbox, symbol=symbols[1], quantity=200)
    plan = _dispatch_fixture("ACTION", ("stage_order", {"symbols": symbols, **terms}, []),
                             constraints={"allocation_mode": mode})
    result = _console_chat(sandbox_team_pair, f"把海特高新和紫金矿业{words}",
                           quote_fetcher=lambda _: {"last_price": 8}, llm_invoker=_dispatch_model(plan))
    if expected:
        order = result["order"]
        assert (order["side"], order["quantity"]) == expected and order["symbol"] == symbols[0]
        assert result["resume"]
    else:
        assert result["kind"] == "CLARIFY" and result["dispatch_reject_reason"] == "GROUNDING_ALLOCATION_MISSING"
    assert len(sandbox.status()["orders"]) == 2


def test_compound_watchlist_strategy_negation_and_undo(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "601899.SH"}])
    plan = _dispatch_fixture(
        "ACTION", ("add_watchlist", {"symbols": ["603992.SH"]}, []),
        ("remove_watchlist", {"symbols": ["601899.SH"]}, ["s1"]),
        ("update_strategy", {"symbols": ["002023.SZ"], "stop_loss_pct": 6}, ["s2"]),
    )
    _console_chat(sandbox_team_pair, "把松霖科技加自选，移出紫金矿业，顺便把海特高新止损改到6%",
                  llm_invoker=_dispatch_model(plan))
    assert {r["symbol"] for r in team.status()["watchlist_items"]} == {"603992.SH"}
    assert team.status()["symbol_strategies"]["002023.SZ"]["stop_loss_pct"] == 6
    _console_chat(sandbox_team_pair, "取消刚才操作")
    assert not team.status()["symbol_strategies"]
    add = _dispatch_fixture("ACTION", ("add_watchlist", {"symbols": ["002023.SZ"]}, []))
    _console_chat(sandbox_team_pair, "帮我关注海特高新，只观察不自动买", llm_invoker=_dispatch_model(add))
    assert not next(r for r in team.status()["watchlist_items"] if r["symbol"] == "002023.SZ")["auto_trade_enabled"]
    team.update_watchlist_item("603992.SH", auto_trade_enabled=True)
    _console_chat(sandbox_team_pair, "暂停全部自选自动交易")
    assert not any(r["auto_trade_enabled"] for r in team.status()["watchlist_items"])
    _console_chat(sandbox_team_pair, "撤回")
    assert next(r for r in team.status()["watchlist_items"] if r["symbol"] == "603992.SH")["auto_trade_enabled"]
    _console_chat(sandbox_team_pair, "开启全自动")
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO"}})
    _console_chat(sandbox_team_pair, "不要全自动")
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
    add_without_research = _dispatch_fixture(
        "ACTION", ("add_watchlist", {"symbols": ["002594.SZ"]}, []), constraints={"no_research": True},
    )
    _console_chat(sandbox_team_pair, "比亚迪只加自选先不分析", llm_invoker=_dispatch_model(add_without_research))
    assert "002594.SZ" in {row["symbol"] for row in team.status()["watchlist_items"]}
    assert not team.status()["recent_runs"] and not sandbox.status()["orders"]
    _console_chat(sandbox_team_pair, "风格调稳健点")
    _console_chat(sandbox_team_pair, "交易纪律：回踩再买")
    assert team.status()["strategy_style"] == "VALUE_DEFENSIVE"
    assert team.status()["custom_guidance"] == "回踩再买"
    payload = {"thread_id": "watchlist-long-session"}
    confirmation = _console_chat(sandbox_team_pair, "清空自选", payload=payload)
    assert confirmation["kind"] == "ACTION_CONFIRM" and team.status()["watchlist_items"]
    assert _console_chat(sandbox_team_pair, "确认清空自选", payload=payload)["kind"] == "STATUS"
    assert team.status()["watchlist_items"]
    _console_chat(sandbox_team_pair, "确认清空自选", payload=payload,
                  thread_context={"previous_sandbox_result": confirmation})
    assert team.status()["watchlist_items"] == []


def test_seven_implicit_stocks_build_two_portfolios(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    symbols = ["002023.SZ", "601899.SH", "603992.SH", "600519.SH", "000001.SZ", "300750.SZ", "002594.SZ"]
    team.add_watchlist_items([{"symbol": sym} for sym in symbols])
    groups = []

    def model(role, system, prompt, *_):
        if role == "session_dispatcher":
            plan = _dispatch_fixture(
                "ACTION", ("query_account", {"views": ["watchlist"], "set_op": "none"}, []),
                ("run_research", {}, ["s1"]),
            )
            return {"content": json.dumps(plan)}
        if role == "portfolio_synthesizer":
            batch = [r["symbol"] for r in json.loads(prompt)["stocks"]]
            groups.append(batch)
            return {"content": json.dumps({"summary": "分批观察", "allocations": [
                {"symbol": sym, "target_position_pct": 5} for sym in batch]})}
        return {"content": '{"action":"HOLD","confidence":0.8}' if role == "synthesizer" else "观察"}

    first = _console_chat(sandbox_team_pair, "为自选里的票都制定策略", llm_invoker=model)
    assert first["kind"] == "PORTFOLIO" and len(groups[0]) == 5
    remaining = first["followups"][0]["symbols"]
    assert len(remaining) == 2 and not set(remaining) & set(groups[0])
    second = _console_chat(sandbox_team_pair, "为剩余标的制定策略",
                           payload={"symbols": remaining, "route_mode": "team"}, llm_invoker=model)
    assert second["kind"] == "PORTFOLIO" and groups[1] == remaining
    assert set(team.status()["symbol_strategies"]) == set(symbols) and not sandbox.status()["orders"]


def test_dispatch_filters_losing_positions_and_composes_a_cash_query(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "002023.SZ"}, {"symbol": "601899.SH"}])
    for symbol, mark in [("002023.SZ", 7), ("601899.SH", 10)]:
        _seed_stage_one_holding(sandbox, available=False, symbol=symbol)
        sandbox.update_price_and_match(symbol=symbol, price=mark, quote_source="TEST")
    calls = []
    plan = _dispatch_fixture(
        "ACTION",
        ("query_account", {"views": ["positions"], "set_op": "filter", "filters": {"pnl_pct_lt": 0}}, []),
        ("toggle_watchlist", {"auto_trade_enabled": False}, ["s1"]),
        ("query_account", {"views": ["cash"], "set_op": "none"}, []),
    )
    before = sandbox.status()["orders"]
    reply = _console_chat(sandbox_team_pair, "找出浮亏的持仓并关掉其自动交易，顺便看看还剩多少现金",
                          llm_invoker=_dispatch_model(plan, calls))
    assert calls == ["session_dispatcher"] and "可用资金" in reply["summary"]
    assert {r["symbol"]: r["auto_trade_enabled"] for r in team.status()["watchlist_items"]} == {
        "002023.SZ": False, "601899.SH": True}
    assert sandbox.status()["orders"] == before


@pytest.mark.parametrize("message,operation,params,expected", [
    ("想把海特高新买入100股", "stage_order", {"symbols": ["002023.SZ"], "side": "buy", "quantity": 100},
     "ACTION_CONFIRM"),
    ("把松霖科技也加进自选", "add_watchlist", {"symbols": ["002023.SZ"]}, "STATUS"),
    ("不要把海特高新加入自选", "add_watchlist", {"symbols": ["002023.SZ"]}, "STATUS"),
    ("请把海特高新加入自选，再把松霖科技止损改到6%", "update_strategy",
     {"symbols": ["603992.SH"], "stop_loss_pct": 9}, "STATUS"),
])
def test_dispatch_plan_binds_symbols_and_parameters_before_writing(sandbox_team_pair, message, operation, params, expected):
    sandbox, team = sandbox_team_pair
    before = team.status()["action_receipts"]
    operations = [(operation, params, [])]
    if operation == "update_strategy":
        operations.insert(0, ("add_watchlist", {"symbols": ["002023.SZ"]}, []))
    plan = _dispatch_fixture("ACTION", *operations)
    calls = []
    reply = _console_chat(sandbox_team_pair, message, llm_invoker=_dispatch_model(plan, calls),
                          quote_fetcher=lambda _: {"last_price": 8})
    assert calls == ["session_dispatcher"]
    assert reply["kind"] == expected
    assert not sandbox.status()["orders"]
    assert not team.status()["watchlist_items"]
    assert team.status()["action_receipts"] == before


def test_malformed_or_unavailable_dispatch_leaves_state_untouched(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    calls = []
    def model(role, *_):
        calls.append(role)
        return {"content": "invalid json"}
    text = "帮我安排一下手里的交易"
    before_sandbox = sandbox.status()["orders"]
    before_team = team.status()["action_receipts"]
    reply = _console_chat(sandbox_team_pair, text, llm_invoker=model)
    assert reply["kind"] == "STATUS" and reply["dispatch_status"] == "INVALID_JSON"
    assert calls == ["session_dispatcher"]
    assert _console_chat(sandbox_team_pair, text)["dispatch_status"] == "MODEL_UNAVAILABLE"
    assert sandbox.status()["orders"] == before_sandbox
    assert team.status()["action_receipts"] == before_team


def test_advice_only_research_never_stages_order(sandbox_team_pair):
    plan = _dispatch_fixture(
        "ADVICE", ("run_research", {"symbols": ["002023.SZ"]}, []),
        constraints={"no_order": True, "only_advice": True},
    )
    result = _console_chat(sandbox_team_pair, "海特高新不要帮我下单只给建议", quote_fetcher=lambda _: {"last_price": 8},
                           llm_invoker=_dispatch_model(plan))
    assert result["kind"] == "TEAM" and not result["proposal"]
    assert not sandbox_team_pair[1].status()["pending_proposals"] and not sandbox_team_pair[0].status()["orders"]


def test_dispatch_reads_positions_before_recommending_with_empty_account(sandbox_team_pair):
    plan = _dispatch_fixture(
        "ADVICE", ("query_account", {"views": ["positions"], "set_op": "none"}, []),
        ("run_research", {"limit": 3}, ["s1"]), constraints={"no_order": True, "only_advice": True},
    )
    calls = []
    result = _console_chat(sandbox_team_pair, "先查仓位，再从持仓里推荐三只，先别买",
                           llm_invoker=_dispatch_model(plan, calls))
    assert calls == ["session_dispatcher"]
    assert "持仓：空" in result["sub_results"][0]["summary"]
    assert "请指定" in result["sub_results"][1]["summary"]
    assert not sandbox_team_pair[0].status()["orders"]

def test_saved_directory_efforts_sync_to_home_without_claiming_connection_test(tmp_path, monkeypatch):
    from aq_next.providers import openai_compatible
    from aq_next.providers.model_directory import list_model_directory
    from aq_next.providers.personal_home_chat import chat_options
    from aq_next.providers.settings import LLMSettingsStore

    efforts = ["none", "minimal", "low", "medium", "high", "xhigh", "max", "ultra", "enabled", "disabled"]
    model = "matrix-model"
    def directory(req, *, timeout):
        return BytesIO(json.dumps({"data": [{"id": model, "supported_reasoning_efforts": efforts}]}).encode())
    monkeypatch.setattr(openai_compatible, "_DEFAULT_OPENER", directory)
    with ProfileLease.acquire(tmp_path) as lease:
        store = LLMSettingsStore(tmp_path, profile_lease=lease)
        store.save({"enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
                    "protocol": "openai-chat-completions", "base_url": "https://models.example/v1",
                    "api_key": "fixture", "quick_model": model, "deep_model": model})
        list_model_directory(store, {"api_key": "another-fixture"}, remember_saved_models=True)
        assert chat_options(store, {})["models"][0]["reasoning_levels"] == []
        list_model_directory(store, {}, remember_saved_models=True)
        option = chat_options(store, {})["models"][0]
        assert option["reasoning_levels"] == efforts and option["connection_status"] == "UNVERIFIED"

def test_trade_aliases_respect_sellable_quantity_and_negative_intent(sandbox_team_pair):
    sandbox, _ = sandbox_team_pair
    _seed_stage_one_holding(sandbox, quantity=200)
    fetch_quote = lambda _: {"last_price": 8}
    for message, side, quantity in [("追仓海特高新100股", "BUY", 100), ("平仓海特高新", "SELL", 200)]:
        reply = _console_chat(sandbox_team_pair, message, quote_fetcher=fetch_quote)
        assert reply["kind"] == "ACTION_CONFIRM"
        assert (reply["order"]["side"], reply["order"]["quantity"]) == (side, quantity)
    cancelled = _console_chat(sandbox_team_pair, "先别平仓海特高新", quote_fetcher=fetch_quote,
                              llm_invoker=lambda *_: {"content": "保留持仓。"})
    assert cancelled["kind"] != "ACTION_CONFIRM"
    assert len(sandbox.status()["orders"]) == 1

@pytest.mark.parametrize("message", [
    "先不要清空自选",
    "如果清空自选会怎样",
    "不要开启自动盯盘",
    "如果把巡检间隔改成10分钟，会怎样",
    "怎么把巡检间隔改成10分钟",
    "把巡检间隔改成10分钟可以吗",
    "开启自动盯盘；先不要清空自选",
    "先别下单，然后清空自选",
    "如果暂停自动盯盘；清空自选会怎样",
    "先不要撤销海特高新的挂单",
])
def test_sandbox_control_discussion_never_executes(sandbox_team_pair, message):
    sandbox, team = sandbox_team_pair
    team.add_watchlist_items([{"symbol": "002023.SZ", "name": "海特高新"}])
    team.update_config({"autopilot": {"enabled": False, "poll_interval_minutes": 5}})
    previous = team.status()
    before_orders = sandbox.status()["orders"]

    roles = []

    def classify(role, *_):
        roles.append(role)
        return {"content": json.dumps({
            "speech_act": "CLARIFY",
            "constraints": {
                "no_order": False, "no_research": False, "only_advice": False, "allocation_mode": None,
            },
            "steps": [], "clarify_question": "请说明你想了解设置影响，还是明确要求执行操作？",
        })}

    reply = _console_chat(sandbox_team_pair, message, llm_invoker=classify)
    assert roles in ([], ["session_dispatcher"])
    assert reply["kind"] in {"STATUS", "CLARIFY"}
    assert team.status()["autopilot"] == previous["autopilot"]
    assert team.status()["watchlist_items"] == previous["watchlist_items"]
    assert team.status()["action_receipts"] == previous["action_receipts"]
    assert sandbox.status()["orders"] == before_orders


def test_conditional_market_analysis_uses_read_only_chat(sandbox_team_pair):
    sandbox, team = sandbox_team_pair
    message = "如果行业需求回升，海特高新的基本面怎么看"
    calls = []

    def model(role, *_):
        calls.append(role)
        if role == "session_dispatcher":
            return {"content": json.dumps(_dispatch_fixture("ADVICE", ("single_chat", {"symbols": ["002023.SZ"]}, [])))}
        return {"content": "行业需求回升时，应核对海特高新的订单、产能利用率及毛利率。"}

    previous = team.status()
    reply = _console_chat(sandbox_team_pair, message, payload={"route_mode": "team"}, llm_invoker=model)
    assert calls == ["session_dispatcher", "single_chat"]
    assert reply["kind"] == "SINGLE"
    assert reply["turn"]["symbol"] == "002023.SZ"
    assert "产能利用率" in reply["summary"]
    for key in ("watchlist_items", "action_receipts", "autopilot", "symbol_strategies", "recent_runs", "pending_proposals"):
        assert team.status()[key] == previous[key]
    assert sandbox.status()["orders"] == []


def test_research_shortcuts_and_account_check(sandbox_team_pair, monkeypatch):
    from aq_next import sandbox_chat_router

    calls = []

    def run_research(items, request, runtime, sandbox_store, team_store):
        calls.append((request["message"], [row["symbol"] for row in items]))
        return {"kind": "TEAM"}

    monkeypatch.setattr(sandbox_chat_router, "_run_research", run_research)
    shortcut = "请结合 002023.SZ 近期量价与均线走势，制定建仓与止损策略"
    researcher = _dispatch_model(_dispatch_fixture("ADVICE", ("run_research", {"symbols": ["002023.SZ"]}, [])))
    result = _console_chat(sandbox_team_pair, shortcut, payload={"symbol": "601899.SH"}, llm_invoker=researcher)
    assert result["kind"] == "TEAM"
    assert calls[-1] == (shortcut, ["002023.SZ"])
    followup = "帮我分析这只"
    result = _console_chat(sandbox_team_pair, followup, payload={"symbol": "002023.SZ"}, llm_invoker=researcher)
    assert result["kind"] == "TEAM"
    assert calls[-1] == (followup, ["002023.SZ"])
    result = _console_chat(
        sandbox_team_pair,
        "请全面体检我当前本地沙盒的持仓、T+1 解锁与可用资金，给出调仓或风控建议",
        llm_invoker=_dispatch_model(_dispatch_fixture("QUERY", ("query_account", {
            "views": ["positions", "sellable_positions", "cash"], "set_op": "none"}, []))),
    )
    assert result["kind"] == "STATUS"
    assert all(term in result["summary"] for term in ("T+1", "持仓", "可用资金"))
    assert len(calls) == 2

    result = _console_chat(sandbox_team_pair, "买入海特高新100股", quote_fetcher=lambda _: {"last_price": 8})
    assert result["kind"] == "ACTION_CONFIRM"
    assert (result["order"]["symbol"], result["order"]["quantity"]) == ("002023.SZ", 100)


def test_chart_reference_can_add_current_stock_but_never_substitutes_unknown_name(sandbox_team_pair):
    _, team = sandbox_team_pair
    hint = {"market_hint": {"symbol": "002023.SZ"}}
    unknown = _console_chat(sandbox_team_pair, "把火星智造科技有限公司加入自选", payload=hint)
    assert unknown["kind"] == "STATUS"
    assert team.status()["watchlist_items"] == []

    result = _console_chat(sandbox_team_pair, "把这只加入自选", payload=hint, llm_invoker=_dispatch_model(
        _dispatch_fixture("ACTION", ("add_watchlist", {"symbols": ["002023.SZ"]}, []))))
    assert result["kind"] == "ACTION_RECEIPT"
    assert [row["symbol"] for row in team.status()["watchlist_items"]] == ["002023.SZ"]


def test_cancel_registered_orders_requires_an_explicit_selection(sandbox_team_pair):
    sandbox, _ = sandbox_team_pair

    def order(key, symbol, limit):
        sandbox.submit_order({"command_key": key, "symbol": symbol, "side": "BUY", "quantity": 100,
                              "reference_price": "8.00", "limit_price": limit})
        return sandbox.status()["orders"][-1]["order_id"]

    filled = _seed_stage_one_holding(sandbox, available=False, symbol="601899.SH")["order"]["order_id"]
    first = order("pending1", "002023.SZ", "7.00")
    result = _console_chat(sandbox_team_pair, "撤销海特高新的挂单")
    assert result["action"] == "cancel_orders" and [row["order_id"] for row in result["orders"]] == [first]
    second = order("pending2", "002023.SZ", "7.10")
    for text in ("撤单", "撤销海特高新的挂单"):
        result = _console_chat(sandbox_team_pair, text)
        assert result["kind"] == "STATUS" and all(number in result["summary"] for number in (first, second))
    for text in ("撤销紫金矿业的挂单", f"撤销订单{filled}"):
        result = _console_chat(sandbox_team_pair, text)
        assert result["kind"] == "STATUS" and "已成交" in result["summary"]
    result = _console_chat(sandbox_team_pair, "取消待确认买单")
    assert result["kind"] == "STATUS"
    for text in ("撤销全部挂单", f"撤销{first}和{second}"):
        result = _console_chat(sandbox_team_pair, text)
        assert result["kind"] == "ACTION_CONFIRM" and result["action"] == "cancel_orders"
        assert {row["order_id"] for row in result["orders"]} == {first, second}
    assert [row["state"] for row in sandbox.status()["orders"]] == ["FILLED", "PENDING", "PENDING"]
    for row in result["orders"]:
        assert sandbox.cancel_order(row["order_id"])["status"] == "CANCELLED"
    assert [row["state"] for row in sandbox.status()["orders"]] == ["FILLED", "CANCELLED", "CANCELLED"]

def test_cold_model_selection_shared_by_weixin_and_scheduled_research(tmp_path, monkeypatch):
    from aq_next import sandbox_agent_runtime
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.workbench import Workbench

    selected = {"service_id": "default", "model": "second-model"}
    with ProfileLease.acquire(tmp_path) as lease:
        LLMSettingsStore(tmp_path, profile_lease=lease).save({
            "enabled": True, "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
            "deployment": "USER_CONFIGURED_REMOTE", "base_url": "https://models.example/v1",
            "api_key": "fixture", "quick_model": "first-model", "deep_model": selected["model"],
        })
        wb = Workbench(tmp_path, profile_lease=lease)
        try:
            saved = wb.execute("local_sandbox_team_config", {"default_chat_model": selected})
            assert saved["multi_agent"]["default_chat_model"] == selected
            assert "微信联动" in saved["model_notice"]
        finally:
            wb.close()
    with ProfileLease.acquire(tmp_path) as lease:
        settings = LLMSettingsStore(tmp_path, profile_lease=lease)
        wb = Workbench(tmp_path, profile_lease=lease)
        try:
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            assert team.status()["default_chat_model"] == selected
            monkeypatch.setattr(wb, "_sandbox_thread_dispatch", lambda body, *_args, **_kwargs: body)
            wx = wb._execute_local_sandbox("local_sandbox_dispatch", {"thread_id": "test"}, weixin_pending=[])
            assert wx["model"] == selected["model"] and not wx.get("allow_remote")
            denied = wb._run_scheduled_research(store, team, settings, {"goal": "分析热门板块"})
            assert denied["detail"] == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED"
            consent = wb.execute("local_sandbox_cloud_grant", {})["models"][0]
            wb.execute("local_sandbox_cloud_grant", {**consent, "enabled": True})
            monkeypatch.setattr(sandbox_agent_runtime, "run_configured_sandbox_agent_turn",
                                lambda *args, **kwargs: kwargs)
            scheduled = wb._run_scheduled_research(store, team, settings, {"goal": "分析热门板块"})
            assert scheduled["read_only"] and scheduled["payload"]["model"] == consent["model"]
            scheduled["payload"]["_cloud_grant_check"](*settings.connection_settings())
        finally:
            wb.close()


def test_sandbox_cloud_grant_is_channel_and_credential_bound(tmp_path, monkeypatch):
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.workbench import Workbench

    config = {"enabled": True, "provider_type": "openai-compatible",
              "deployment": "USER_CONFIGURED_REMOTE", "protocol": "openai-chat-completions",
              "base_url": "https://models.example/v1", "api_key": "fixture", "quick_model": "grant-test",
              "deep_model": "grant-test"}
    with ProfileLease.acquire(tmp_path) as lease:
        settings = LLMSettingsStore(tmp_path, profile_lease=lease)
        settings.save(config)
        wb = Workbench(tmp_path, profile_lease=lease)
        state = wb.execute("local_sandbox_cloud_grant", {})
        model = state["models"][0]
        assert state["grant"] == {}
        def dispatch(body, *args, **kwargs):
            return body
        monkeypatch.setattr(wb, "_sandbox_thread_dispatch", dispatch)
        def request(weixin=False):
            return wb._execute_local_sandbox("local_sandbox_dispatch", {"thread_id": "test"},
                                             weixin_pending=[] if weixin else None)
        first = wb.execute("local_sandbox_cloud_grant", {**model, "enabled": True})
        assert first["grant"] == {**model, "weixin": True}
        assert request()["connection_id"] == model["connection_id"]
        bound = request(weixin=True)
        assert bound["allow_remote"] is True
        assert bound["connection_id"] == model["connection_id"]
        saved_config, saved_key = settings.connection_settings()
        bound["_cloud_grant_check"](saved_config, saved_key)
        wb.execute("local_sandbox_cloud_grant", {**model, "enabled": False})
        with pytest.raises(LocalSandboxError, match="授权"):
            bound["_cloud_grant_check"](saved_config, saved_key)
        wb.execute("local_sandbox_cloud_grant", {**model, "enabled": True})
        wb.close()
    with ProfileLease.acquire(tmp_path) as lease:
        wb = Workbench(tmp_path, profile_lease=lease)
        try:
            assert wb.execute("local_sandbox_cloud_grant", {})["grant"] == {**model, "weixin": True}
            settings = LLMSettingsStore(tmp_path, profile_lease=lease)
            settings.save({**config, "api_key": "rotated-fixture"})
            assert wb.execute("local_sandbox_cloud_grant", {})["grant"] == {}
        finally:
            wb.close()
