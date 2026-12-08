"""Cash movements in the isolated sandbox ledger."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pytest

from aq_next.desktop import start_backend
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import LOCK_FILE_NAME, ProfileLease
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.web import handler_for_bootstrap
from test_account_review_http import _csrf_token, _post
from test_local_sandbox_paper import _post_json
from sandbox_book_fixture import fill_at_book


def test_cash_adjustments_keep_positions_orders_fills_and_frozen_cash(tmp_path):
    store = LocalSandboxStore(tmp_path, "cash-test")
    store.enable(initial_cash="20000")
    fill_at_book(store, {
        "symbol": "002023.SZ", "side": "BUY", "quantity": 1000,
        "limit_price": "8.05", "reference_price": "8.04",
    }, price="8.04")
    order = store.submit_order({
        "symbol": "002023.SZ", "side": "BUY", "quantity": 500,
        "limit_price": "7.50", "reference_price": "8.04",
    })["order"]
    before = store.pause()
    deposit = {"action": "deposit", "amount": "5000", "command_key": "deposit"}
    with ThreadPoolExecutor(max_workers=2) as executor:
        first, second = executor.map(store.adjust_cash, (deposit, deposit))
    assert first["adjustment"] == second["adjustment"]
    assert sorted((first["replayed"], second["replayed"])) == [False, True]
    funded = store.status()
    assert funded["contributed_capital"] == "25000.00"
    assert funded["net_cash_flows"] == "5000.00"
    assert Decimal(funded["total_equity"]) - Decimal(before["total_equity"]) == 5000

    with pytest.raises(LocalSandboxError, match="挂单冻结资金不能提取") as insufficient:
        store.adjust_cash({
            "action": "withdraw", "amount": Decimal(funded["available_cash"]) + Decimal("0.01"),
            "command_key": "too-much",
        })
    assert insufficient.value.code == "SANDBOX_INSUFFICIENT_CASH"
    assert store.status() == funded
    with pytest.raises(LocalSandboxError) as conflict:
        store.adjust_cash({**deposit, "amount": "6000"})
    assert conflict.value.code == "SANDBOX_CASH_COMMAND_CONFLICT"

    adjustment = store.adjust_cash({"action": "set_available", "amount": 0, "command_key": "zero"})
    reopened = LocalSandboxStore(tmp_path, "cash-test")
    after = reopened.status()
    assert after == adjustment["sandbox"]
    assert after["available_cash"] == "0.00"
    assert after["reserved_cash"] == before["reserved_cash"] == "3755.04"
    assert after["status"] == "PAUSED"
    for field in ("initial_cash", "positions", "orders", "fills", "realized_pnl", "unrealized_pnl",
                  "cumulative_pnl", "total_fees", "pending_order_count"):
        assert after[field] == before[field]
    events = [event for event in after["events"] if event["kind"] == "CASH_ADJUSTED"]
    assert [event["command_key"] for event in events] == ["deposit", "zero"]
    assert events[-1]["delta"] == adjustment["adjustment"]["delta"]
    assert reopened.adjust_cash({**deposit, "amount": "5000.00"})["sandbox"] == after
    reopened.resume()
    cancelled = reopened.cancel_order(order["order_id"])["sandbox"]
    assert cancelled["available_cash"] == before["reserved_cash"]
    assert cancelled["reserved_cash"] == "0.00"


@pytest.mark.parametrize("amount", [None, True, "NaN", "Infinity", "-1", "0", "1.001", "100000001"])
def test_deposit_rejects_invalid_amount_without_writing(tmp_path, amount):
    store = LocalSandboxStore(tmp_path)
    store.enable()
    before = store.path.read_bytes()
    with pytest.raises(LocalSandboxError) as error:
        store.adjust_cash({"action": "deposit", "amount": amount, "command_key": "invalid"})
    assert error.value.code == "SANDBOX_CASH_AMOUNT_INVALID"
    assert store.path.read_bytes() == before


def test_drawdown_excludes_cash_movements_but_counts_market_loss(tmp_path):
    store = LocalSandboxStore(tmp_path, "cash-circuit")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO", "drawdown_circuit_pct": 5}})
    store.enable(initial_cash="20000")
    fill_at_book(store, {
        "symbol": "002023.SZ", "side": "BUY", "quantity": 1000,
        "limit_price": "8.04", "reference_price": "8.04",
    }, price="8.04")

    def evaluate():
        snapshot = store.status()
        return team.evaluate_circuit(
            snapshot["sandbox_day"], snapshot["total_equity"], net_cash_flows=snapshot["net_cash_flows"],
        )

    snapshot = store.status()
    team.evaluate_circuit(snapshot["sandbox_day"], snapshot["total_equity"])
    store.adjust_cash({"action": "withdraw", "amount": "10000", "command_key": "withdraw"})
    assert evaluate()["drawdown_pct"] == 0
    assert team.status()["autopilot"]["execution_mode"] == "FULL_AUTO"
    store.adjust_cash({"action": "deposit", "amount": "11000", "command_key": "deposit"})
    assert evaluate()["drawdown_pct"] == 0
    store.update_price_and_match(symbol="002023.SZ", price="6.80")
    assert evaluate()["tripped"]
    snapshot = store.status()
    team.reset_circuit(snapshot["sandbox_day"], snapshot["total_equity"], net_cash_flows=snapshot["net_cash_flows"])
    assert team.status()["autopilot"]["execution_mode"] == "SEMI_AUTO"
    assert evaluate()["drawdown_pct"] == 0


def test_cash_adjustment_http_route_requires_csrf_and_uses_only_sandbox(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        app = create_bootstrap_application(tmp_path, lease)
        backend = start_backend(handler=handler_for_bootstrap(app))
        try:
            token = _csrf_token(backend.url)
            url = backend.url.rstrip("/") + "/api/local-sandbox/cash/adjust"
            payload = {"action": "deposit", "amount": "200.25", "command_key": "http-deposit"}
            assert _post_json(url, "invalid", payload)[0] == 403
            status, error = _post_json(url, token, payload)
            assert (status, error["code"]) == (409, "SANDBOX_NOT_ENABLED")
            status, initial = _post(backend.url, token, "local_sandbox_enable", {})
            assert status == 200, initial

            def other_files():
                return {path: path.read_bytes() for path in tmp_path.rglob("*")
                        if path.is_file() and path.name != LOCK_FILE_NAME
                        and "local-sandbox-paper" not in path.parts}

            before = other_files()
            status, result = _post_json(url, token, payload)
            assert status == 200, result
            assert result["sandbox"]["strict_paper_untouched"]
            assert result["sandbox"]["net_cash_flows"] == "200.25"
            assert result["adjustment"]["delta"] == "200.25"
            assert "multi_agent" in result["sandbox"]
            assert _post_json(url, token, payload)[1]["replayed"]
            status, error = _post_json(url, token, {**payload, "action": "withdraw"})
            assert (status, error["code"]) == (409, "SANDBOX_CASH_COMMAND_CONFLICT")
            assert other_files() == before
        finally:
            backend.close()
            app.close()
