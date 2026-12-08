"""Known holdings remain visible when only their market valuation is missing."""
from copy import deepcopy
from datetime import datetime

import pytest

from aq_next.portfolio_view import indicative_portfolio


NOW = datetime.fromisoformat("2026-10-23T10:00:00+08:00")


@pytest.mark.parametrize("phase", [None, {"phase_uncertain": True}, {"phase_id": "OPEN_AUCTION"}])
def test_missing_market_preserves_bse_lots_and_existing_sell_reservations(phase):
    ledger = {
        "version": 7, "account_id": "controlled", "cash": "5000.00",
        "lots": [{"order_id": "buy1", "instrument_id": "920001.BJ", "quantity": 100,
                  "cost": "1005.00", "sellable_date": "2026-10-23"}],
        "orders": {"sell1": {"state": "ACCEPTED", "terms": {"side": "SELL"},
                             "lot_allocations": [{"lot_id": "buy1", "quantity": 40}]}},
    }
    before = deepcopy(ledger)
    clock = {"trusted": True, "provider": "CONTROLLED_CLOCK", "reading": {
        "lower": NOW.isoformat(), "upper": NOW.isoformat(), "origin": "CONTROLLED_CLOCK"}}
    result = indicative_portfolio(ledger, None, now=NOW, clock_status=clock, phase_context=phase)
    assert result["status"] == "INCOMPLETE"
    assert result["net_asset_estimate"] is result["market_value_estimate"] is None
    assert result["missing_instruments"] == ["CN.BJ.920001"]
    position, = result["positions"]
    assert (position["quantity"], position["cost"], position["available_quantity"],
            position["reserved_quantity"]) == (100, "1005.00", 60, 40)
    assert position["mark"] is position["unrealized_pnl_estimate"] is None
    assert ledger == before


def test_bse_mark_values_the_same_canonical_position_without_execution_authority():
    ledger = {"version": 1, "cash": "5000.00", "lots": [
        {"instrument_id": "920001.BJ", "quantity": 100, "cost": "1005.00"},
        {"instrument_id": "CN.BJ.920001", "quantity": 100, "cost": "1005.00"},
    ]}
    marks = {"CN.BJ.920001": {"instrument_id": "CN.BJ.920001", "price": "11.00",
        "as_of": NOW.isoformat(), "provider": "CONTROLLED", "cache_age_seconds": 0,
        "display_only": True, "execution_evidence": False}}
    result = indicative_portfolio(ledger, marks, now=NOW)
    assert result["status"] == "INDICATIVE"
    assert result["net_asset_estimate"] == "7200.00"
    assert result["unrealized_pnl_estimate"] == "190.00"
    assert len(result["positions"]) == 1
    assert result["positions"][0]["available_quantity"] is None
    assert result["execution_authority"] is False
