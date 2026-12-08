"""D-035 controlled replay confirmations; no real source or account grants."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from threading import Event, Lock, Thread
from types import SimpleNamespace

import pytest

from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
from aq_next.persistence.ledger import ClockReading, LedgerError, PaperLedgerStore
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_daily_open_ledger import daily, event, terms


WALL = "2026-11-15T17:00:00+08:00"
DEADLINE = "2026-11-15T18:00:00+08:00"
DECISION = "2026-11-03T16:00:00+08:00"
CONFIRMATION = "2026-11-04T16:00:00+08:00"


def _replay_order(daily, *, quantity=200):
    store, policy, clock = daily
    clock.value = WALL
    order_terms = replace(
        terms(policy, quantity=quantity),
        replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT,
        wall_valid_until=DEADLINE,
    )
    receipt = store.accept("replay-accept", store.snapshot()["version"], order_terms)
    return store, policy, clock, order_terms, receipt["order_id"]


def test_dual_time_durable_confirmation_preserves_market_and_wall_history(daily, tmp_path):
    store, policy, clock, order_terms, order_id = _replay_order(daily)
    accepted = store.snapshot()
    assert accepted["orders"][order_id]["accepted_at"] == WALL
    evidence = event(policy, order_terms)
    evidence["replay_confirmation_at"] = CONFIRMATION
    clock.value = "2026-11-15T17:01:00+08:00"
    receipt = store.confirm("replay-confirm", accepted["version"], order_id, evidence)
    assert receipt["state"] == "EXPIRED_PARTIAL"
    assert receipt["result"]["fill_quantity"] == 150
    assert receipt["result"]["confirmed_at"] == clock.value
    assert receipt["result"]["evidence"]["replay_confirmation_at"] == CONFIRMATION
    state = store.snapshot()
    assert state["orders"][order_id]["terms"]["decision_at"] == DECISION
    assert state["orders"][order_id]["reserved_cash"] == "0.00"
    assert state["lots"][0]["sellable_date"] == "2026-11-05"
    # Use the original SQLite verifier on a fresh store object, retaining the lease.
    reopened = PaperLedgerStore(
        tmp_path / "daily.sqlite", policies={policy.policy_id: policy},
        calendars={"controlled-calendar": tuple(state["calendar_bindings"]["controlled-calendar"])},
        clock=clock, profile_lease=store.profile_lease,
    )
    assert reopened.snapshot() == state
    assert reopened.confirm("replay-confirm", accepted["version"], order_id, evidence) == receipt
    assert reopened.snapshot() == state


@pytest.mark.parametrize("cursor,code", [
    (None, "DAILY_REPLAY_CONFIRMATION_CURSOR_REQUIRED"),
    ("not-a-time", "DAILY_REPLAY_CONFIRMATION_CURSOR_INVALID"),
    ("2026-11-04T15:34:59+08:00", "DAILY_REPLAY_CONFIRMATION_CURSOR_TOO_EARLY"),
    ("2026-11-04T15:35:59+08:00", "DAILY_REPLAY_CONFIRMATION_CURSOR_TOO_EARLY"),
    ("2026-11-16T16:00:00+08:00", "DAILY_REPLAY_CONFIRMATION_CURSOR_IN_FUTURE"),
])
def test_confirmation_refuses_missing_early_or_future_cursor_without_book_changes(daily, cursor, code):
    store, policy, _clock, order_terms, order_id = _replay_order(daily)
    before = store.snapshot()
    evidence = event(policy, order_terms)
    if cursor is not None:
        evidence["replay_confirmation_at"] = cursor
    with pytest.raises(LedgerError) as raised:
        store.confirm("bad-confirm", before["version"], order_id, evidence)
    assert raised.value.code == code
    assert store.snapshot() == before


def test_runtime_confirmation_advances_without_changing_decision_or_wall_clock():
    wall = datetime.fromisoformat(WALL)
    runtime = ApplicationRuntime.__new__(ApplicationRuntime)
    runtime._daily_replay_time_lock = Lock()
    runtime._ledger = SimpleNamespace(clock=lambda: ClockReading(wall, wall, "CONTROLLED_WALL"))
    runtime._coordinator = SimpleNamespace()
    runtime.bind_daily_replay_market_time(
        knowledge_cutoff=DECISION, decision_at=DECISION, wall_valid_until=DEADLINE,
    )
    original = deepcopy(runtime._daily_replay_market_time)
    runtime.advance_daily_replay_confirmation_time(confirmation_at=CONFIRMATION)
    binding = runtime._daily_replay_market_time
    assert {k: binding[k] for k in original} == original
    assert binding["confirmation_at"] == CONFIRMATION
    assert runtime._coordinator._daily_replay_market_cursor == CONFIRMATION
    assert runtime._ledger.clock().lower == wall
    for cursor in ("2026-11-04T15:59:59+08:00", "2026-11-16T16:00:00+08:00"):
        before = deepcopy(binding)
        with pytest.raises(ApplicationRuntimeError):
            runtime.advance_daily_replay_confirmation_time(confirmation_at=cursor)
        assert runtime._daily_replay_market_time == before
    runtime.clear_daily_replay_market_time()
    with pytest.raises(ApplicationRuntimeError):
        runtime.advance_daily_replay_confirmation_time(confirmation_at=CONFIRMATION)
    assert runtime._coordinator._daily_replay_market_cursor is None


def test_replay_buy_then_next_day_sell_keeps_t1_fees_and_cash(daily):
    store, policy, clock, buy_terms, buy_id = _replay_order(daily)
    buy_evidence = event(policy, buy_terms)
    buy_evidence["replay_confirmation_at"] = CONFIRMATION
    buy = store.confirm("buy-confirm", store.snapshot()["version"], buy_id, buy_evidence)
    before_sell = store.snapshot()
    same_day_sell = replace(buy_terms, side="SELL", quantity=100)
    with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
        store.accept("same-day-sell", before_sell["version"], same_day_sell)
    assert store.snapshot() == before_sell
    clock.value = "2026-11-15T17:02:00+08:00"
    sell_terms = replace(
        terms(policy, side="SELL", quantity=100, target="2026-11-05",
              decision="2026-11-04T16:00:00+08:00"),
        replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT, wall_valid_until=DEADLINE,
    )
    sell_id = store.accept("next-day-sell", before_sell["version"], sell_terms)["order_id"]
    sell_evidence = event(policy, sell_terms, received="2026-11-05T15:36:00+08:00")
    sell_evidence["replay_confirmation_at"] = "2026-11-05T16:00:00+08:00"
    sell = store.confirm("sell-confirm", store.snapshot()["version"], sell_id, sell_evidence)
    final = store.snapshot()
    assert sell["state"] == "FILLED"
    assert sum(lot["quantity"] for lot in final["lots"]) == 50
    assert Decimal(final["cash"]) == (
        Decimal("100000.00") - Decimal(buy["result"]["gross"]) - Decimal(buy["result"]["fees"])
        + Decimal(sell["result"]["gross"]) - Decimal(sell["result"]["fees"])
    )


def test_concurrent_confirmation_advances_cannot_write_an_older_cursor_last():
    wall = datetime.fromisoformat(WALL)
    runtime = ApplicationRuntime.__new__(ApplicationRuntime)
    runtime._daily_replay_time_lock = Lock()
    runtime._ledger = SimpleNamespace(clock=lambda: ClockReading(wall, wall, "CONTROLLED_WALL"))
    runtime._coordinator = SimpleNamespace()
    runtime.bind_daily_replay_market_time(
        knowledge_cutoff=DECISION, decision_at=DECISION, wall_valid_until=DEADLINE,
    )
    entered, release, second_clock = Event(), Event(), Event()
    calls, failures = [], []

    def slow_clock():
        calls.append(1)
        if len(calls) == 1:
            entered.set()
            if not release.wait(3):
                raise AssertionError("first clock was not released")
        else:
            second_clock.set()
        return ClockReading(wall, wall, "CONTROLLED_WALL")

    runtime._ledger.clock = slow_clock

    def advance(cursor):
        try:
            runtime.advance_daily_replay_confirmation_time(confirmation_at=cursor)
        except Exception as exc:
            failures.append(exc)

    first = Thread(target=advance, args=(CONFIRMATION,))
    later = "2026-11-05T16:00:00+08:00"
    second = Thread(target=advance, args=(later,))
    first.start()
    try:
        assert entered.wait(2)
        second.start()
        assert not second_clock.wait(0.05)
    finally:
        release.set()
        first.join(3)
        if second.ident is not None:
            second.join(3)
    assert not first.is_alive() and not second.is_alive()
    assert failures == []
    assert runtime._daily_replay_market_time["confirmation_at"] == later
