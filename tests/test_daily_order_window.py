"""CONTROLLED original-calendar term planning, not order admission."""
import pytest

from aq_next.execution.daily_open_policy import daily_order_terms, daily_order_window
from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, PAPER_DAILY_OPEN_CLOSEOUT, LedgerError
from test_daily_open_policy_contract import _daily


DAYS = ("2026-11-05", "2026-11-06", "2026-11-09", "2026-11-10")


@pytest.mark.parametrize("cutoff,decision", [
    ("2026-11-08T19:00:00+08:00", "2026-11-08T19:01:00+08:00"),
    ("2026-11-09T09:00:00+08:00", "2026-11-09T09:01:00+08:00"),
])
def test_weekend_and_preopen_decisions_use_completed_friday_and_original_terms(cutoff, decision):
    start, opening = daily_order_window(
        trading_days=DAYS, knowledge_cutoff=cutoff, decision_at=decision, target_date="2026-11-09",
    )
    assert start.isoformat() == "2026-11-06T15:35:00+08:00"
    assert opening.isoformat() == "2026-11-09T09:30:00+08:00"
    terms = daily_order_terms(
        _daily(), instrument_id="600000.SH", side="BUY", quantity=100,
        target_date="2026-11-09", decision_at=decision, knowledge_cutoff=cutoff,
        trading_days=DAYS, calendar_id="controlled-calendar", strategy_id="controlled-strategy",
        limit_price="10.00",
    )
    assert terms.instrument_id == "CN.SH.600000"
    assert terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING
    assert terms.market_session_start == start.isoformat()
    assert terms.expires_at == opening.isoformat()
    assert terms.simulation_closeout_policy_id == PAPER_DAILY_OPEN_CLOSEOUT
    assert terms.reference_interval_seconds is None and terms.settle_by is None


@pytest.mark.parametrize("days,cutoff,decision,target", [
    (DAYS, "2026-11-09T09:29:00+08:00", "2026-11-09T09:30:00+08:00", "2026-11-09"),
    (DAYS[:2], "2026-11-08T19:00:00+08:00", "2026-11-08T19:01:00+08:00", "2026-11-09"),
    (DAYS, "2026-11-06T16:00:00+08:00", "2026-11-06T16:01:00+08:00", "2026-11-06"),
])
def test_past_open_missing_calendar_tail_and_same_day_hindsight_are_rejected(days, cutoff, decision, target):
    with pytest.raises(LedgerError, match="DAILY_ORDER_WINDOW_INVALID"):
        daily_order_window(trading_days=days, knowledge_cutoff=cutoff, decision_at=decision, target_date=target)
