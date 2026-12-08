"""D-034 dual-time admission checks. Not a final replay acceptance."""
from datetime import datetime

import pytest

from aq_next.execution.daily_replay_time import (
    DAILY_REPLAY_DUAL_TIME_CONTRACT,
    is_daily_replay_dual_time,
)
from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING, ClockReading, LedgerError, OrderTerms


def test_live_order_terms_omit_replay_clock_fields():
    terms = OrderTerms(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        target_date="2026-09-22", decision_at="2026-09-21T16:00:00+08:00",
        knowledge_cutoff="2026-09-21T16:00:00+08:00",
        policy_id="policy", calendar_id="calendar", strategy_id="strategy",
        limit_price="10.00", timing_policy_id=DAILY_NEXT_OPEN_TIMING,
    )
    payload = terms.persisted()
    assert "replay_clock_contract_id" not in payload
    assert "wall_valid_until" not in payload
    assert OrderTerms(**payload).persisted() == payload


def test_replay_order_terms_keep_market_and_wall_fields_separate():
    terms = OrderTerms(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        target_date="2026-09-22", decision_at="2026-09-21T16:00:00+08:00",
        knowledge_cutoff="2026-09-21T16:00:00+08:00",
        policy_id="policy", calendar_id="calendar", strategy_id="strategy",
        limit_price="10.00", timing_policy_id=DAILY_NEXT_OPEN_TIMING,
        expires_at="2026-09-22T09:30:00+08:00",
        replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT,
        wall_valid_until="2026-11-08T18:00:00+08:00",
    )
    payload = terms.persisted()
    assert payload["decision_at"] == "2026-09-21T16:00:00+08:00"
    assert payload["expires_at"] == "2026-09-22T09:30:00+08:00"
    assert payload["replay_clock_contract_id"] == DAILY_REPLAY_DUAL_TIME_CONTRACT
    assert payload["wall_valid_until"] == "2026-11-08T18:00:00+08:00"
    assert is_daily_replay_dual_time(payload["replay_clock_contract_id"])
    assert OrderTerms(**payload).persisted() == payload


def test_replay_contract_cannot_be_partial():
    terms = OrderTerms(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        target_date="2026-09-22", decision_at="2026-09-21T16:00:00+08:00",
        knowledge_cutoff="2026-09-21T16:00:00+08:00",
        policy_id="policy", calendar_id="calendar", strategy_id="strategy",
        limit_price="10.00", replay_clock_contract_id="OTHER",
        wall_valid_until="2026-11-08T18:00:00+08:00",
    )
    with pytest.raises(LedgerError, match="REPLAY_CLOCK_CONTRACT_INVALID"):
        terms.persisted()


def test_wall_clock_is_not_built_from_the_historical_decision():
    market_decision = datetime.fromisoformat("2026-09-21T16:00:00+08:00")
    wall = ClockReading(
        datetime.fromisoformat("2026-11-08T10:00:00+08:00"),
        datetime.fromisoformat("2026-11-08T10:00:05+08:00"),
        "CONTROLLED_WALL",
    )
    assert wall.lower > market_decision
    assert wall.origin != "HISTORICAL_DATE"
from datetime import datetime

from aq_next.data.paper_daily_decision_valuation import build_daily_decision_marks
from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks
from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
from aq_next.persistence.ledger import ClockReading, LedgerError
from test_paper_daily_decision_valuation import (
    ACCOUNT_ID,
    CUTOFF_TEXT,
    INSTRUMENT_ID,
    TRADING_DAYS,
    _args,
    _cold_snapshot,
    _policy,
)


def test_dual_time_accepts_wall_clock_after_historical_open(
    tmp_path, isolated_profile_lease_factory,
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    wall = ClockReading(
        datetime.fromisoformat("2026-11-08T10:00:00+08:00"),
        datetime.fromisoformat("2026-11-08T10:00:05+08:00"),
        "CONTROLLED_WALL",
    )
    args = _args(reading=wall)
    args["replay_clock_contract_id"] = DAILY_REPLAY_DUAL_TIME_CONTRACT
    valuation = build_daily_decision_marks(cold, **args)
    assert valuation["decision_at"] == CUTOFF_TEXT
    assert valuation["clock_lower"] == wall.lower.isoformat()
    assert valuation["replay_clock_contract_id"] == DAILY_REPLAY_DUAL_TIME_CONTRACT
    assert valuation["valid_until"] == "2026-09-22T09:30:00+08:00"
    validate_daily_decision_marks(
        valuation,
        account_id=ACCOUNT_ID,
        ledger_version=7,
        instrument_ids=(INSTRUMENT_ID,),
        target_date="2026-09-22",
        trading_days=TRADING_DAYS,
        knowledge_cutoff=CUTOFF_TEXT,
        decision_at=CUTOFF_TEXT,
        policy=_policy(),
        reading=wall,
        replay_clock_contract_id=DAILY_REPLAY_DUAL_TIME_CONTRACT,
    )
    try:
        validate_daily_decision_marks(
            {key: value for key, value in valuation.items() if key != "replay_clock_contract_id"},
            account_id=ACCOUNT_ID,
            ledger_version=7,
            instrument_ids=(INSTRUMENT_ID,),
            target_date="2026-09-22",
            trading_days=TRADING_DAYS,
            knowledge_cutoff=CUTOFF_TEXT,
            decision_at=CUTOFF_TEXT,
            policy=_policy(),
            reading=wall,
        )
    except LedgerError as exc:
        assert exc.code == "DAILY_DECISION_VALUATION_INVALID"
    else:
        raise AssertionError("live validator accepted a wall clock after the historical open")


def test_cancel_cursor_keeps_wall_clock_out_of_dual_time_orders():
    from aq_next.execution.daily_replay_time import cancel_market_cursor

    assert cancel_market_cursor("LIVE", bound="2026-09-21T16:00:00+08:00") is None
    assert cancel_market_cursor(DAILY_REPLAY_DUAL_TIME_CONTRACT) is None
    assert cancel_market_cursor(
        DAILY_REPLAY_DUAL_TIME_CONTRACT, bound="2026-09-21T16:00:00+08:00",
    ) == "2026-09-21T16:00:00+08:00"
    assert cancel_market_cursor(
        DAILY_REPLAY_DUAL_TIME_CONTRACT,
        explicit="2026-09-22T09:29:00+08:00",
        bound="2026-09-21T16:00:00+08:00",
    ) == "2026-09-22T09:29:00+08:00"
