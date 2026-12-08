from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal

import pytest

from aq_next.execution.broker import BrokerCapabilityProfile, LockedBrokerAdapter
from aq_next.execution.pingan_miniqmt_adapter import (
    AccountExecutionMode,
    OrderRateLimiter,
    OrderStatus,
    OrderTerms,
    PinganMiniQMTAdapter,
    Position,
    SimulatedMiniQMTGateway,
)


def order(key="example", **updates):
    return {"command_key": key, "symbol": "002023.SZ", "side": "BUY",
            "quantity": 100, "price": "7.80", **updates}


@pytest.fixture
def broker(tmp_path):
    gateway = SimulatedMiniQMTGateway("sim-test")
    gateway.seed_balances(asset={"cash": Decimal("2000")}, positions={})

    def open_adapter(mode=AccountExecutionMode.PINGAN_SIM, **kwargs):
        return PinganMiniQMTAdapter(
            mode, account_id=kwargs.pop("account_id", "sim-test"),
            gateway=gateway, state_path=tmp_path / "orders.sqlite3", **kwargs,
        )

    return gateway, open_adapter


@pytest.mark.parametrize("mode,options,status", [
    (AccountExecutionMode.PAPER, {}, "BROKER_LOCKED"),
    (AccountExecutionMode.PINGAN_LIVE, {}, "BROKER_LOCKED"),
    (AccountExecutionMode.PINGAN_LIVE, {"profile": BrokerCapabilityProfile(True, True, True)},
     "LIVE_AUTHORIZATION_REQUIRED"),
    (AccountExecutionMode.PINGAN_SIM, {"account_id": "other"}, "BROKER_LOCKED"),
    (AccountExecutionMode.PINGAN_LIVE, {
        "profile": BrokerCapabilityProfile(True, True, True), "filing_reference": "file-test",
        "manual_confirmation_token": "test", "confirm_manual_token": lambda token: token == "test",
    }, "BROKER_LOCKED"),
])
def test_environment_barriers(broker, mode, options, status):
    gateway, open_adapter = broker
    adapter = open_adapter(mode, **options)
    assert adapter.submit(order())["status"] == status
    assert adapter.cancel("1")["status"] == status
    assert adapter.reconcile_account().status == status
    assert gateway.call_count == 0
    assert LockedBrokerAdapter().submit(order())["status"] == "BROKER_LOCKED"


def test_concurrent_replay_conflict_and_remark_limit(broker):
    gateway, open_adapter = broker
    adapters = [open_adapter() for _ in range(8)]
    with ThreadPoolExecutor(max_workers=8) as pool:
        acks = list(pool.map(lambda adapter: adapter.submit(order()), adapters))
    assert sum(ack["external_call_count"] for ack in acks) == 1
    assert all(ack["status"] in {"REPORTED", "SUBMITTING", "LOCAL_RESERVED"} for ack in acks)
    assert adapters[0].submit(order(price=Decimal("7.8")))["broker_order_id"] == "1"
    assert adapters[0].submit(order(price="7.81"))["status"] == "IDEMPOTENT_CONFLICT"
    assert adapters[0].submit(order("a" * 25))["status"] == "INVALID_ORDER_REQUEST"
    assert gateway.call_count == 1


def test_order_transitions_and_out_of_order_reports(broker):
    gateway, open_adapter = broker
    adapter = open_adapter(limiter=OrderRateLimiter(per_second=10))
    assert adapter.submit(order("fill"))["status"] == "REPORTED"
    gateway.advance("1", OrderStatus.PARTIAL_FILLED, filled_quantity=40)
    assert adapter.reconcile_account().state_drift[0].status == "PARTIAL_FILLED"
    gateway.advance("1", OrderStatus.FILLED)
    for report in gateway.drain_reports(newest_first=True):
        assert adapter.apply_order_report(report)["status"] == "FILLED"
    assert adapter.submit(order("fill"))["status"] == "FILLED"
    assert adapter.submit(order("partial-cancel"))["status"] == "REPORTED"
    gateway.advance("2", OrderStatus.PARTIAL_FILLED, filled_quantity=50)
    report = gateway.advance("2", OrderStatus.CANCELLING)
    assert adapter.apply_order_report(report)["status"] == "CANCELLING"
    assert adapter.cancel("2")["status"] == "PARTIAL_CANCELLED"
    adapter.submit(order("cancel"))
    assert adapter.cancel("3")["status"] == "CANCELLED"
    gateway.reject_next_order = True
    assert adapter.submit(order("reject"))["status"] == "REJECTED"
    adapter.submit(order("expire"))
    gateway.advance("5", OrderStatus.EXPIRED)
    snapshot = adapter.reconcile_account().snapshot
    assert snapshot.orders[-1].status == "EXPIRED"
    assert [trade.quantity for trade in snapshot.trades] == [40, 60, 50]


def test_rate_limit_and_kill_switch(broker):
    gateway, open_adapter = broker
    now = [1800000000.0]
    limiter = OrderRateLimiter(per_second=1, per_day=2, clock=lambda: now[0])
    adapter = open_adapter(limiter=limiter)
    assert adapter.submit(order())["status"] == "REPORTED"
    assert adapter.cancel("1")["status"] == "RATE_LIMIT_EXCEEDED"
    adapter.kill_switch.activate()
    assert open_adapter(limiter=limiter).kill_switch.active
    assert open_adapter(limiter=limiter).submit(order("reopened"))["status"] == "KILL_SWITCH_ACTIVE"
    now[0] += 1
    assert adapter.submit(order("blocked", side="SELL"))["status"] == "KILL_SWITCH_ACTIVE"
    assert adapter.cancel("1")["status"] == "CANCELLED"
    assert adapter.reconcile_account().status == "RECONCILED"
    with pytest.raises(ValueError, match="MANUAL_UNLOCK_REASON_REQUIRED"):
        adapter.kill_switch.unlock(manual_reason=" ")
    adapter.kill_switch.unlock(manual_reason="operator cleared the incident")
    now[0] += 1
    assert open_adapter(limiter=limiter).submit(order("daily"))["status"] == "RATE_LIMIT_EXCEEDED"
    now[0] += 86400
    assert open_adapter(limiter=limiter).submit(order("tomorrow"))["status"] == "REPORTED"
    assert gateway.call_count == 7


def test_disconnection_lost_response_reopen_and_manual_orders(broker):
    gateway, open_adapter = broker
    adapter = open_adapter()
    gateway.seed_balances(asset={"cash": Decimal("2000")}, positions={"002023.SZ": Position(200, 200)})
    assert adapter.reconcile_account().status == "RECONCILED"
    gateway.lose_next_response = True
    assert adapter.submit(order())["status"] == "SUBMISSION_OUTCOME_UNKNOWN"
    gateway.advance("1", OrderStatus.FILLED)
    manual = gateway.add_manual_order(OrderTerms.normalize(order(side="SELL")))
    gateway.seed_balances(asset={"cash": Decimal("1220")}, positions={"002023.SZ": Position(300, 200)})
    gateway.disconnect()
    reopened = open_adapter()
    assert reopened.submit(order())["status"] == "SUBMITTING"
    assert reopened.reconcile_account().status == "GATEWAY_DISCONNECTED"
    gateway.reconnect()
    result = reopened.reconcile_account()
    assert result.external_call_count == 4
    assert result.asset_differences == {"cash": Decimal("-780")}
    assert result.position_differences == {"002023.SZ": Position(100, 0)}
    assert result.external_manual_orders == (manual,)
    assert result.state_drift[0].status == "FILLED"
    assert reopened.submit(order()) == {
        "status": "FILLED", "external_call_count": 0, "broker_order_id": "1",
    }
    assert len(result.snapshot.orders) == 2


def test_incomplete_snapshot_preserves_last_verified_balances(broker):
    gateway, open_adapter = broker
    adapter = open_adapter()
    assert adapter.reconcile_account().status == "RECONCILED"
    gateway.seed_balances(asset={"equity": Decimal("9999")}, positions={})
    result = adapter.reconcile_account()
    assert result.status == "INCOMPLETE_BROKER_SNAPSHOT"
    assert result.differences == ("ASSET_FIELD_MISSING:cash",)
    gateway.seed_balances(asset={"cash": Decimal("1950")}, positions={})
    assert open_adapter().reconcile_account().asset_differences == {"cash": Decimal("-50")}


@pytest.mark.parametrize("issue,expected", [
    ("missing", "LOCAL_ORDER_MISSING_AT_BROKER:example"),
    ("stale", "STALE_ORDER_REPORT:1"),
    ("broker_id", "BROKER_ORDER_MISMATCH:2"),
    ("terms", "BROKER_ORDER_MISMATCH:1"),
    ("revision", "INCONSISTENT_ORDER_REPORT:1"),
])
def test_unresolved_order_difference_preserves_baseline(broker, monkeypatch, issue, expected):
    gateway, open_adapter = broker
    adapter = open_adapter()
    assert adapter.reconcile_account().status == "RECONCILED"
    adapter.submit(order())
    reported = gateway.query_orders()[0]
    partial = gateway.advance("1", OrderStatus.PARTIAL_FILLED, filled_quantity=40)
    adapter.apply_order_report(partial)
    conflicting = {
        "missing": (),
        "stale": (reported,),
        "broker_id": (replace(partial, broker_order_id="2"),),
        "terms": (replace(partial, terms=replace(partial.terms, price=Decimal("8"))),),
        "revision": (replace(partial, status=OrderStatus.FILLED),),
    }
    gateway.seed_balances(asset={"cash": Decimal("1950")}, positions={})
    with monkeypatch.context() as patch:
        patch.setattr(gateway, "query_orders", lambda: conflicting[issue])
        result = adapter.reconcile_account()
    assert result.status == "RECONCILIATION_REQUIRED"
    assert result.unresolved_differences == (expected,)
    assert result.snapshot is None
    recovered = open_adapter().reconcile_account()
    assert recovered.status == "RECONCILED"
    assert recovered.asset_differences == {"cash": Decimal("-50")}
