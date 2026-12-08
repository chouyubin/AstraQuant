"""CONTROLLED presentation/checkpoint plumbing, not CONFIG/7/SOURCE or UAT.

The original scheduling fixture deliberately supplies a synthetic Snapshot and
resource. Production source/rights/clock/model owners are not replaced by it.
"""
from dataclasses import replace

import pytest

from aq_next.paper_application import PaperApplication
from test_paper_source_refresh_worker import (
    BOUNDARY, POINT, checkpoint, run_refresh, saved_result, source_app,
)


def _daily(case):
    # Display-only scheduling projection, same fixture convention as CONFIG/6.
    # Include the original snapshot's reference day; no ledger/calendar write.
    case.app._spec = replace(
        case.app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
        calendar_days=("2026-09-14", *case.app._spec.calendar_days),
    )
    return {**saved_result(case), "source_kind": "DAILY_MARKET_SNAPSHOT",
            "market_input_day": "2026-09-14", "acquired": False}


def test_daily_metadata_reaches_original_live_and_durable_checkpoint(source_app):
    case = source_app
    raw = _daily(case)
    before = case.app._runtime._ledger.snapshot()
    case.resources.refresh = lambda _request: raw
    report = run_refresh(case)
    assert report["status"] == "SAVED"
    assert report["source_kind"] == "DAILY_MARKET_SNAPSHOT"
    assert report["market_input_day"] == "2026-09-14"
    assert report["knowledge_cutoff"] == POINT.isoformat()
    assert report["acquired"] is False
    for field, value in BOUNDARY.items():
        assert report[field] is value if type(value) is bool else report[field] == value
    persisted = checkpoint(case)["report"]
    for field in ("source_kind", "market_input_day", "knowledge_cutoff", "acquired"):
        assert persisted[field] == report[field]
    case.app._source_refresh_status = {}
    case.app._restore_research_followups()
    assert case.app._source_refresh_status["market_input_day"] == "2026-09-14"
    assert case.app._source_refresh_status["acquired"] is False
    assert case.app._source_refresh_status["restored_from_checkpoint"] is True
    assert case.app._runtime._ledger.snapshot() == before


@pytest.mark.parametrize("change", [
    {"market_input_day": "2026-02-30"}, {"acquired": 1},
    {"market_input_day": "2026-09-16"}, {"market_input_day": None},
])
def test_invalid_daily_metadata_cannot_become_saved_or_qualified(source_app, change):
    case = source_app
    raw = {**_daily(case), **change}
    before = case.app._runtime._ledger.snapshot()
    case.resources.refresh = lambda _request: raw
    report = run_refresh(case)
    assert report["status"] == "BACKOFF"
    assert report["reason_code"] == "SOURCE_REFRESH_RESULT_INVALID"
    assert report["trade_eligible"] is report["hold_eligible"] is False
    assert report["orders_created"] == 0
    assert "snapshot_content_hash" not in checkpoint(case)["report"]
    assert case.app._runtime._ledger.snapshot() == before


def test_daily_failure_and_old_checkpoint_remain_explicit_and_unknown(source_app):
    case = source_app
    _daily(case)
    case.resources.refresh = lambda _request: {
        "status": "FAILED", "source_kind": "DAILY_MARKET_SNAPSHOT",
        "reason_code": "PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY", **BOUNDARY,
    }
    report = run_refresh(case)
    assert report["status"] == "BACKOFF"
    persisted = checkpoint(case)["report"]
    assert persisted["source_kind"] == "DAILY_MARKET_SNAPSHOT"
    assert persisted["reason_code"] == "PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY"
    assert "market_input_day" not in persisted and "acquired" not in persisted
    old = PaperApplication._followup_checkpoint_report({"status": "SAVED", "snapshot_id": "old"})
    assert "source_kind" not in old and "market_input_day" not in old and "acquired" not in old


def test_daily_kind_rejected_for_original_minute_schema(source_app):
    case = source_app
    raw = {**saved_result(case), "source_kind": "DAILY_MARKET_SNAPSHOT",
           "market_input_day": "2026-09-14", "acquired": True}
    before = case.app._runtime._ledger.snapshot()
    case.resources.refresh = lambda _request: raw
    report = run_refresh(case)
    assert report["status"] == "BACKOFF"
    assert report["reason_code"] == "SOURCE_REFRESH_RESULT_INVALID"
    assert case.app._runtime._ledger.snapshot() == before
