"""CONTROLLED distinction between metered daily market and financial work."""
from types import SimpleNamespace

import pytest

from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import (
    validate_daily_financial_snapshot_acquisition, validate_daily_snapshot_acquisition,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_acquisition_receipt import _controlled_host_clock, daily_source_host
from test_daily_preset_execution_scope import original_host_without_background_pump
from test_paper_daily_acquisition import (
    DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE, acquisition_case,
)


def test_a_real_market_only_receipt_does_not_prove_financial_acquisition(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="CONTROLLED-MARKET-NOT-FINANCIAL"),
    )
    receipt = validate_daily_snapshot_acquisition(
        case.market, snapshot, instrument_ids=("CN.SH.600000",),
    )
    assert len(receipt.data_usage_ids) == 2
    assert receipt.financial_scope == ()
    for selected in (("CN.SH.600000",), ()):
        with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED"):
            validate_daily_financial_snapshot_acquisition(case.market, snapshot, instrument_ids=selected)
    assert case.app._runtime._ledger.snapshot() == before
    assert case.app.spec.paper_fill_ready is False
