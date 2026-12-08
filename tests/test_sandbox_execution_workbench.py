from aq_next import local_sandbox_paper
from aq_next.workbench import Workbench
from test_personal_chat_connection_snapshot import _open_host


def test_weekend_desktop_confirmation_keeps_original_all_in_budget(tmp_path, monkeypatch):
    from datetime import datetime

    sunday = datetime.fromisoformat("2026-12-06T02:22:00+08:00")
    monkeypatch.setattr(local_sandbox_paper, "_market_now", lambda value=None: value or sunday)
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: "2026-12-06")
    workers = []
    monkeypatch.setattr(
        "aq_next.sandbox_multi_agent.sync_autopilot_worker",
        lambda **args: workers.append(args["enabled"]) or args["enabled"],
    )
    with _open_host(tmp_path / "profile") as (http, _):
        def post(action, body):
            code, reply = http.post(action, body)
            assert code == 200, reply
            return reply

        post("local_sandbox_enable", {"start_automatic": False})
        thread = post("home_thread_create", {"scope": "sandbox", "title": "休市委托"})["thread"]["thread_id"]
        card = post("local_sandbox_dispatch", {
            "message": "用5000元买入海特高新，限价10元", "allow_network_quotes": False,
            "thread_id": thread, "command_key": "desk-draft",
        })
        assert card["order"]["quantity"] == 400
        assert card["order"]["allocation_budget"] == "5000.00"
        request = {
            "symbol": "002023.SZ", "side": "BUY", "quantity": 400, "limit_price": "10",
            "thread_id": thread, "chat_command_key": "desk-draft", "command_key": "desk-accept",
        }
        receipt = post("local_sandbox_submit_order", request)
        order = receipt["order"]
        assert order["state"] == "PENDING" and order["target_trade_date"] == "2026-12-07"
        assert order["allocation_budget"] == "5000.00"
        assert receipt["sandbox"]["fills"] == [] and workers[-1] is True
        post("local_sandbox_cancel_order", {"order_id": order["order_id"]})
        retry = post("local_sandbox_submit_order", request)
        assert retry["order"]["order_id"] == order["order_id"]
        assert retry["status"] == "CANCELLED"
        assert retry["sandbox"]["reserved_cash"] == "0.00"


def test_workbench_surfaces_damaged_ledger_without_a_balance(tmp_path):
    store = local_sandbox_paper.LocalSandboxStore(tmp_path)
    store.enable(initial_cash="175000")
    store.path.write_bytes(b"{truncated")
    wb = object.__new__(Workbench)
    wb._local_sandbox_store = lambda: store
    state = wb._local_sandbox_status()
    assert state["status"] == "RECOVERY_REQUIRED" and state["message"]
    assert "available_cash" not in state and "total_equity" not in state
    assert store.path.read_bytes() == b"{truncated"


def test_chat_cancel_all_includes_open_orders_outside_recent_window(tmp_path, monkeypatch):
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    monkeypatch.setattr(local_sandbox_paper, "_now_iso", lambda: "2026-12-06T02:22:00+08:00")
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: "2026-12-06")
    store = local_sandbox_paper.LocalSandboxStore(tmp_path)
    store.enable(initial_cash="1000000")
    ids = [store.submit_order({"symbol": "002023.SZ", "side": "BUY", "quantity": 100,
                               "limit_price": "7.75", "command_key": f"buy-{i}"})["order"]["order_id"]
           for i in range(101)]
    result = dispatch_sandbox_chat(
        sandbox_store=store, team_store=SandboxMultiAgentStore(tmp_path, store.account_id),
        profile_root=tmp_path, payload={"message": "撤销所有挂单"}, allow_network_quotes=False,
    )
    assert result["action"] == "cancel_orders"
    assert [order["order_id"] for order in result["orders"]] == ids
    assert store.status()["pending_order_count"] == 101


def test_worker_start_failure_keeps_accepted_order_receipt_and_id(tmp_path, monkeypatch):
    with _open_host(tmp_path / "profile") as (http, _):
        assert http.post("local_sandbox_enable", {"start_automatic": False})[0] == 200
        def unavailable(*args, **kwargs):
            raise RuntimeError("worker start unavailable")
        monkeypatch.setattr(Workbench, "_sync_local_sandbox_autopilot", unavailable)
        body = {"symbol": "002023.SZ", "side": "BUY", "quantity": 100,
                "limit_price": "7.75", "command_key": "lost-worker"}
        code, receipt = http.post("local_sandbox_submit_order", body)
        assert code == 200 and receipt["status"] == "PENDING"
        assert receipt["tracking_error"] == "worker start unavailable"
        code, replay = http.post("local_sandbox_submit_order", body)
        assert code == 200 and replay["cached"] and replay["order"]["order_id"] == receipt["order"]["order_id"]
        assert replay["sandbox"]["pending_order_count"] == 1
