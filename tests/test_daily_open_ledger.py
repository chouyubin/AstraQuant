"""CONTROLLED SQLite daily lifecycle; no live source/model/Paper acceptance."""
from datetime import datetime
from decimal import Decimal
import hashlib

import pytest

from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.persistence.ledger import (
    ClockReading, DAILY_NEXT_OPEN_TIMING, LedgerError, PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
    PAPER_DAILY_OPEN_CLOSEOUT, PAPER_DAILY_VOLUME_PARTICIPATION, PaperLedgerStore, canonical,
)
from aq_next.persistence.profile_lease import ProfileLease


DAYS = ("2026-11-03", "2026-11-04", "2026-11-05", "2026-11-06", "2026-11-09")


class ControlledClock:
    value = "2026-11-03T16:00:00+08:00"

    def __call__(self):
        now = datetime.fromisoformat(self.value)
        return ClockReading(now, now, "CONTROLLED_DAILY_LEDGER_CLOCK")

    def commit_reading(self):
        return self()


@pytest.fixture
def daily(tmp_path, monkeypatch):
    # This is a controlled adapter seam, never a production source grant.
    monkeypatch.setattr(
        "aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids",
        lambda: {"controlled-source-a/1", "controlled-source-b/1"},
    )
    lease = ProfileLease.acquire(tmp_path)
    policy = paper_default_daily_policy_from_config(
        policy_id="controlled-daily", known_at="2026-11-03T15:05:00+08:00",
        instruments=("600000.SH",), max_order_quantity=1000,
        max_position_lots=10, max_cash_fraction="0.20", participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-source-a/1", "controlled-source-b/1"),
    )
    clock = ControlledClock()
    store = PaperLedgerStore(
        tmp_path / "daily.sqlite", policies={policy.policy_id: policy},
        calendars={"controlled-calendar": DAYS}, clock=clock, profile_lease=lease,
    )
    store.initialize("controlled-daily-account", "100000.00", origin="PAPER_DEFAULT")
    store.control("start", 0, "resume")
    try:
        yield store, policy, clock
    finally:
        lease.close()


def terms(policy, *, quantity=100, side="BUY", target=DAYS[1], limit="10.00", decision=None):
    decision = decision or "2026-11-03T16:00:00+08:00"
    return daily_order_terms(
        policy, instrument_id="CN.SH.600000", side=side, quantity=quantity,
        target_date=target, decision_at=decision, knowledge_cutoff=decision,
        trading_days=DAYS, calendar_id="controlled-calendar", strategy_id="controlled-strategy",
        limit_price=limit,
    )


def event(policy, order_terms, *, volume=1500, opening="10.00", provider="controlled-source-a/1",
          received="2026-11-04T15:36:00+08:00"):
    bar = DailyOpenBar(
        instrument_id="CN.SH.600000", trading_day=order_terms.target_date,
        open=opening, high="15.00", low="9.00", close="11.00", volume=volume,
        amount_cny="15000.00", provider_contract_id=provider, source_row_digest="a" * 64,
        response_digest="b" * 64, received_at=datetime.fromisoformat(received), daily_bar_complete=True,
    )
    return {
        "kind": "EVENT", "origin": "OBSERVED_FREE", "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_DAILY_OPEN", "price_basis": "RAW",
        "instrument_id": bar.instrument_id, "target_date": bar.trading_day,
        "policy_id": policy.policy_id, "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
        "source_evidence_contract_id": PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
        "source_provider_contract_id": provider, "source_volume_unit": "SHARE",
        "simulation_capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
        "simulation_closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
        "participation_rate": "0.10", "simulation_quantity": volume // 10,
        "occurred_at": f"{bar.trading_day}T09:30:00+08:00", "available_at": received,
        "price": format(Decimal(opening), ".2f"), "fee_resolution": "DETERMINED",
        "daily_bar": bar.as_dict(),
        "execution_policy_digest": hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
    }


def accept(store, policy, key, order_terms):
    return store.accept(key, store.snapshot()["version"], order_terms)["order_id"]


def confirm(store, key, order_id, evidence):
    return store.confirm(key, store.snapshot()["version"], order_id, evidence)


def test_wait_after_open_stop_and_late_bar_keep_then_release_original_reservations(daily):
    store, policy, clock = daily
    order_terms = terms(policy, quantity=200)
    order_id = accept(store, policy, "buy", order_terms)
    reserved = store.snapshot()["orders"][order_id]["reserved_cash"]
    clock.value = "2026-11-05T16:00:00+08:00"
    missing = {
        "kind": "MISSING", "origin": "OBSERVED_FREE", "instrument_id": "CN.SH.600000",
        "target_date": order_terms.target_date, "policy_id": policy.policy_id,
        "timing_policy_id": DAILY_NEXT_OPEN_TIMING, "available_at": clock.value,
        "execution_policy_digest": hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
    }
    assert confirm(store, "missing", order_id, missing)["state"] == "AWAITING_EVIDENCE"
    store.control("stop", store.snapshot()["version"], "stop")
    assert store.snapshot()["orders"][order_id]["reserved_cash"] == reserved
    with pytest.raises(LedgerError, match="FREEZE_REACHED"):
        store.cancel("late-cancel", store.snapshot()["version"], order_id)
    with pytest.raises(LedgerError, match="DAILY_AWAIT_COMPLETE_BAR"):
        store.expire_unfilled("late-expiry", store.snapshot()["version"], order_id)
    clock.value = "2026-11-06T16:00:00+08:00"
    receipt = confirm(store, "late-confirm", order_id, event(
        policy, order_terms, received="2026-11-06T15:36:00+08:00",
    ))
    assert receipt["state"] == "EXPIRED_PARTIAL"
    assert receipt["result"]["fill_quantity"] == 150
    assert receipt["fill_progress"]["cancelled_quantity"] == 50
    snapshot = store.snapshot()  # Original cold audit/fee/cash/lot reconstruction.
    assert snapshot["orders"][order_id]["reserved_cash"] == "0.00"
    assert snapshot["lots"][0]["quantity"] == 150
    assert snapshot["lots"][0]["sellable_date"] == DAYS[2]
    assert snapshot["orders"][order_id]["fill_progress"]["fills"][0]["confirmed_at"] == clock.value
    assert receipt == store.confirm("late-confirm", receipt["version"] - 1, order_id, receipt["result"]["evidence"])


def test_source_alias_and_numeric_format_do_not_multiply_daily_open_capacity(daily):
    store, policy, clock = daily
    order_terms = terms(policy)
    ids = [accept(store, policy, f"buy-{i}", order_terms) for i in range(3)]
    clock.value = "2026-11-04T15:37:00+08:00"
    first = confirm(store, "first", ids[0], event(policy, order_terms))
    second = confirm(store, "second", ids[1], event(
        policy, order_terms, provider="controlled-source-b/1", opening="10",
    ))
    third = confirm(store, "third", ids[2], event(policy, order_terms))
    assert [x["state"] for x in (first, second, third)] == ["FILLED", "EXPIRED_PARTIAL", "EXPIRED_UNFILLED"]
    assert [x["result"]["fill_quantity"] for x in (first, second, third)] == [100, 50, 0]
    assert len({x["result"]["event_identity"] for x in (first, second, third)}) == 1
    snapshot = store.snapshot()
    assert sum(lot["quantity"] for lot in snapshot["lots"]) == 150
    assert all(order["reserved_cash"] == "0.00" for order in snapshot["orders"].values())


def test_next_trading_day_sell_uses_original_lot_cost_fees_and_realized_pnl(daily):
    store, policy, clock = daily
    buy_terms = terms(policy)
    buy_id = accept(store, policy, "buy", buy_terms)
    clock.value = "2026-11-04T15:37:00+08:00"
    buy = confirm(store, "buy-fill", buy_id, event(policy, buy_terms))["result"]
    sell_terms = terms(
        policy, side="SELL", target=DAYS[2], limit="12.00", decision=clock.value,
    )
    sell_id = accept(store, policy, "sell", sell_terms)
    clock.value = "2026-11-05T15:37:00+08:00"
    sell = confirm(store, "sell-fill", sell_id, event(
        policy, sell_terms, opening="13.00", received="2026-11-05T15:36:00+08:00",
    ))["result"]
    expected_cost = Decimal(buy["gross"]) + Decimal(buy["fees"])
    expected_pnl = Decimal(sell["gross"]) - Decimal(sell["fees"]) - expected_cost
    snapshot = store.snapshot()
    assert all(lot["quantity"] == 0 and Decimal(lot["cost"]) == 0 for lot in snapshot["lots"])
    assert Decimal(sell["cost_basis"]) == expected_cost
    assert Decimal(snapshot["cash"]) == Decimal("100000") + expected_pnl
    assert Decimal(snapshot["realized_pnl"]) == expected_pnl


def test_before_open_cancel_and_limit_not_met_both_close_without_fabricated_fill(daily):
    store, policy, clock = daily
    order_terms = terms(policy)
    cancelled = accept(store, policy, "cancel-me", order_terms)
    assert store.cancel("cancel", store.snapshot()["version"], cancelled)["state"] == "CANCELLED"
    order_id = accept(store, policy, "limit", order_terms)
    clock.value = "2026-11-04T15:37:00+08:00"
    result = confirm(store, "not-crossed", order_id, event(policy, order_terms, opening="11.00"))
    assert result["state"] == "EXPIRED_UNFILLED"
    assert result["result"]["reason"] == "LIMIT_PRICE_NOT_MET"
    assert result["fill_progress"]["cancelled_quantity"] == 100
    snapshot = store.snapshot()
    assert snapshot["lots"] == [] and snapshot["cash"] == "100000.00"


def test_adapter_removal_keeps_pending_reserve_and_cold_history_readable(daily, monkeypatch):
    store, policy, clock = daily
    order_terms = terms(policy)
    order_id = accept(store, policy, "admitted", order_terms)
    monkeypatch.setattr("aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids", lambda: set())
    from aq_next.execution.coordinator import PaperCoordinator
    with pytest.raises(LedgerError, match="PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE"):
        PaperCoordinator._require_current_partial_source(policy)
    with pytest.raises(LedgerError, match="PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE"):
        store.accept("unsupported-new", store.snapshot()["version"], order_terms)
    clock.value = "2026-11-04T15:37:00+08:00"
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE"):
        confirm(store, "removed", order_id, event(policy, order_terms))
    assert store.snapshot() == before
    monkeypatch.setattr("aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids", lambda: {"controlled-source-a/1"})
    assert confirm(store, "present", order_id, event(policy, order_terms))["state"] == "FILLED"
    monkeypatch.setattr("aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids", lambda: set())
    assert store.snapshot()["orders"][order_id]["state"] == "FILLED"


def test_dual_time_cancel_uses_market_cursor_not_wall_clock(daily):
    from dataclasses import replace

    from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT

    store, policy, clock = daily
    order_terms = replace(
        terms(policy),
        replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT,
        wall_valid_until="2026-11-08T20:00:00+08:00",
    )
    order_id = accept(store, policy, "dual-cancel", order_terms)
    version = store.snapshot()["version"]
    with pytest.raises(LedgerError, match="DAILY_REPLAY_MARKET_CURSOR_REQUIRED"):
        store.cancel("missing-cursor", version, order_id)
    clock.value = "2026-11-04T15:37:00+08:00"
    with pytest.raises(LedgerError, match="DAILY_REPLAY_MARKET_CURSOR_REQUIRED"):
        store.cancel("wall-does-not-fill-cursor", store.snapshot()["version"], order_id)
    with pytest.raises(LedgerError, match="FREEZE_REACHED"):
        store.cancel(
            "after-open", store.snapshot()["version"], order_id,
            market_cursor="2026-11-04T09:30:00+08:00",
        )
    assert store.snapshot()["orders"][order_id]["state"] == "ACCEPTED"
    cancelled = store.cancel(
        "before-open", store.snapshot()["version"], order_id,
        market_cursor="2026-11-03T16:00:00+08:00",
    )
    assert cancelled["state"] == "CANCELLED"
    assert store.snapshot()["orders"][order_id]["state"] == "CANCELLED"
    assert store.snapshot()["orders"][order_id]["reserved_cash"] == "0.00"
