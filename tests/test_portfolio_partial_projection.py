"""Read-only partial-fee projection regressions against live or isolated overlay source."""
from datetime import datetime, timezone, timedelta
import copy
import importlib.util
import os
from pathlib import Path

import pytest

ROOT = Path.cwd()
SOURCE = Path(os.environ.get(
    "AQN_PARTIAL_UI_PORTFOLIO_SOURCE",
    ROOT / "src" / "aq_next" / "portfolio_view.py",
))
spec = importlib.util.spec_from_file_location("aqn_partial_ui_portfolio_under_test", SOURCE)
assert spec and spec.loader
portfolio = importlib.util.module_from_spec(spec)
spec.loader.exec_module(portfolio)

AT = datetime.fromisoformat("2026-10-05T16:00:00+08:00")
MARKS = {
    "CN.SH.600000": {
        "instrument_id": "CN.SH.600000", "price": "10.00",
        "as_of": "2026-10-05T15:00:00+08:00", "provider": "CONTROLLED",
        "cache_age_seconds": 0, "display_only": True, "execution_evidence": False,
    },
}


def _fill(quantity, fees, *, price="10.00", event="event-1", at="2026-10-05T10:01:00+08:00"):
    return {
        "event_identity": event, "quantity": quantity, "price": price,
        "gross": format(quantity * 10, ".2f"), "fees": fees,
        "occurred_at": at, "confirmed_at": "2026-10-05T10:01:02+08:00",
    }


def _order(state, fills, cumulative_fees, *, result_fees="8.88", quantity=100):
    filled = sum(fill["quantity"] for fill in fills)
    terminal_partial = state in {"CANCELLED", "REPLACED", "EXPIRED_PARTIAL"}
    return {
        "state": state,
        "terms": {"instrument_id": "CN.SH.600000", "side": "BUY", "quantity": quantity},
        "result": {"fees": result_fees},
        "fill_progress": {
            "filled_quantity": filled,
            "remaining_quantity": 0 if terminal_partial or state == "FILLED" else max(0, quantity - filled),
            "cancelled_quantity": max(0, quantity - filled) if terminal_partial else 0,
            "cumulative_gross": format(filled * 10, ".2f"),
            "cumulative_fees": cumulative_fees,
            "cumulative_fee_lines": {"commission": cumulative_fees},
            "fills": fills,
        },
    }


def _view(orders):
    ledger = {
        "version": 17, "cash": "90000.00", "available_cash": "90000.00",
        "realized_pnl": "0.00", "lots": [{
            "instrument_id": "CN.SH.600000", "quantity": 100,
            "cost": "1000.00", "order_id": "seed", "sellable_date": "2026-10-05",
        }],
        "orders": orders,
    }
    return portfolio.indicative_portfolio(ledger, MARKS, now=AT)


def test_paid_fees_project_cumulative_partial_totals_once_across_order_end_states():
    orders = {
        "open-partial": _order("PARTIALLY_FILLED", [_fill(10, "0.12", event="partial-a")], "0.12"),
        "cancelled-partial": _order("CANCELLED", [_fill(20, "0.24", event="partial-b")], "0.24"),
        "expired-partial": _order("EXPIRED_PARTIAL", [_fill(30, "0.36", event="partial-c")], "0.36"),
        "replaced-partial": _order("REPLACED", [_fill(40, "0.48", event="partial-d")], "0.48"),
        # A /6-/8 FILLED result holds only the last fee delta; progress is cumulative.
        "partial-then-filled": _order("FILLED", [_fill(10, "0.12", event="full-a"), _fill(10, "0.18", event="full-b")], "0.30", result_fees="0.18", quantity=20),
        # Legacy full fills have no progress and keep the original result fallback.
        "legacy-filled": {"state": "FILLED", "result": {"fees": "1.00"}},
        # This is a trial fee, not a paid cash charge.
        "no-fill": {"state": "NO_FILL", "result": {"fees": "99.00"}},
    }
    result = _view(orders)["paid_fees"]
    assert result == {"status": "COMPLETE", "total": "2.50", "filled_order_count": 6}


@pytest.mark.parametrize("mutation", ["missing_cumulative", "quantity_mismatch", "fee_mismatch"])
def test_partial_fee_projection_fails_closed_on_unverifiable_progress(mutation):
    order = _order("CANCELLED", [_fill(10, "0.25")], "0.25")
    progress = order["fill_progress"]
    if mutation == "missing_cumulative":
        progress.pop("cumulative_fees")
    elif mutation == "quantity_mismatch":
        progress["filled_quantity"] = 11
    else:
        progress["cumulative_fees"] = "9.99"
    result = _view({"partial": order})["paid_fees"]
    assert result["status"] == "INCOMPLETE"
    assert result["total"] is None


def test_empty_partial_progress_is_zero_and_trial_result_fee_is_ignored():
    order = _order("NO_FILL", [], "0.00", result_fees="77.00")
    result = _view({"no-fill": order})["paid_fees"]
    assert result == {"status": "COMPLETE", "total": "0.00", "filled_order_count": 0}


def test_cash_alias_and_canonical_lots_aggregate_under_one_read_only_mark():
    ledger = {
        "version": 73, "cash": "100000.00", "available_cash": "100000.00",
        "realized_pnl": "0.00", "orders": {}, "lots": [
            {"instrument_id": "688001.SH", "quantity": 40, "cost": "3000.00",
             "order_id": "lot-alias", "sellable_date": "2026-10-05"},
            {"instrument_id": "CN.SH.688001", "quantity": 60, "cost": "7200.00",
             "order_id": "lot-canonical", "sellable_date": "2026-10-05"},
        ],
    }
    before = copy.deepcopy(ledger)
    marks = {
        "CN.SH.688001": {
            "instrument_id": "CN.SH.688001", "price": "110.00",
            "as_of": "2026-10-05T15:00:00+08:00", "provider": "CONTROLLED",
            "cache_age_seconds": 0, "display_only": True, "execution_evidence": False,
        },
    }

    result = portfolio.indicative_portfolio(ledger, marks, now=AT)

    assert result["ledger_version"] == 73
    assert result["status"] == "INDICATIVE"
    assert len(result["positions"]) == 1
    position = result["positions"][0]
    assert position["instrument_id"] == "CN.SH.688001"
    assert position["quantity"] == 100
    assert position["cost"] == "10200.00"
    assert position["market_value_estimate"] == "11000.00"
    assert position["unrealized_pnl_estimate"] == "800.00"
    assert result["market_value_estimate"] == "11000.00"
    assert result["unrealized_pnl_estimate"] == "800.00"
    assert result["net_asset_estimate"] == "111000.00"
    assert [lot["lot_id"] for lot in position["lots"]] == ["lot-alias", "lot-canonical"]
    assert ledger == before, "display normalization must not rewrite authoritative Ledger IDs or fields"


def test_unsupported_cash_lot_symbol_stays_fail_closed_and_unchanged():
    ledger = {
        "version": 74, "cash": "100000.00", "orders": {}, "lots": [
            {"instrument_id": "688001.INVALID", "quantity": 100, "cost": "10000.00",
             "order_id": "lot-invalid", "sellable_date": "2026-10-05"},
        ],
    }
    before = copy.deepcopy(ledger)
    result = portfolio.indicative_portfolio(ledger, {}, now=AT)

    assert result["status"] == "UNAVAILABLE"
    assert result["positions"] == []
    assert ledger == before
