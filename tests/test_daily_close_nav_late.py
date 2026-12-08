"""CONTROLLED late D011/D012 observations; actual clocks are never backdated."""
from copy import deepcopy
from datetime import datetime

import pytest

from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import RiskOrderContext
from test_daily_close_nav import DAY, daily_environment, _daily_marks, _rehash


def test_late_daily_close_is_stored_for_its_trade_day_with_actual_receipt_and_commit_time(daily_environment):
    ledger, clock, snapshots, lease = daily_environment
    valuation = _daily_marks(ledger, clock)
    valuation["marks"][0]["received_at"] = "2026-09-23T07:50:00+08:00"
    _rehash(valuation)
    before = ledger.snapshot()
    clock.value = "2026-09-23T08:00:00+08:00"
    inputs = RiskOrderContext.capture_daily_close(
        before, clock(), policy_version=1, valuation=valuation, trading_day=DAY,
    )
    original_snapshot_time = inputs.facts()["snapshot_at"]
    clock.value = "2026-09-23T08:00:01+08:00"
    committed = inputs.at_clock(clock())
    assert committed.facts()["snapshot_at"] == original_snapshot_time
    assert committed.facts()["valuation"] == valuation
    row = snapshots.store_risk_snapshot(committed)
    assert row["trading_day"] == DAY
    assert datetime.fromisoformat(row["created_at"]) == clock().upper
    assert snapshots.read("2026-09-23") is None
    cold = DailyNavSnapshotStore(snapshots.path, profile_lease=lease)
    facts = cold.qualified_facts(cold.read(DAY), "controlled-cycle")
    assert facts is not None
    assert facts["trading_day"] == DAY
    assert facts["clock_lower"] == clock.value
    assert facts["daily_close"]["recorded_at"] == clock.value
    assert facts["daily_close"]["source_received_at"] == {
        valuation["marks"][0]["instrument_id"]: "2026-09-23T07:50:00+08:00",
    }
    assert ledger.snapshot() == before
    mislabeled = deepcopy(row)
    mislabeled["trading_day"] = "2026-09-23"
    assert cold.qualified_facts(mislabeled) is None


def test_later_financial_fill_cannot_be_relabelled_as_an_earlier_close(daily_environment):
    ledger, clock, snapshots, _lease = daily_environment
    valuation = _daily_marks(ledger, clock)
    state = ledger.snapshot()
    # Negative boundary: an original filled order now belongs to a later day.
    # This is a controlled invalid projection, never a write into the Ledger.
    state["orders"][next(iter(state["orders"]))]["terms"]["target_date"] = "2026-09-23"
    clock.value = "2026-09-23T16:00:00+08:00"
    with pytest.raises(ValueError, match="DAILY_CLOSE_HISTORICAL_LEDGER_UNAVAILABLE"):
        RiskOrderContext.capture_daily_close(state, clock(), policy_version=1, valuation=valuation, trading_day=DAY)
    assert snapshots.read(DAY) is None


def test_late_observation_does_not_accept_future_source_or_extend_to_an_unclosed_day(daily_environment):
    ledger, clock, _snapshots, _lease = daily_environment
    valuation = _daily_marks(ledger, clock)
    clock.value = "2026-09-23T08:00:00+08:00"
    valuation["marks"][0]["received_at"] = "2026-09-23T08:00:01+08:00"
    _rehash(valuation)
    with pytest.raises(ValueError, match="DAILY_CLOSE_SOURCE_INVALID"):
        RiskOrderContext.capture_daily_close(ledger.snapshot(), clock(), policy_version=1, valuation=valuation, trading_day=DAY)
    with pytest.raises(ValueError, match="DAILY_CLOSE_NOT_READY"):
        RiskOrderContext.capture_daily_close(
            ledger.snapshot(), clock(), policy_version=1, valuation=None, trading_day="2026-09-23",
        )
