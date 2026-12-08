"""CONTROLLED daily collector cache and actual-receipt/old-query separation."""
from datetime import date, datetime
import json
from types import SimpleNamespace

import pytest

from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_source_consumer_binding import DAILY_FACTS_PURPOSE, daily_source_host
from test_paper_daily_acquisition import MODEL_SOURCE_USE, acquisition_case
import test_paper_daily_acquisition as controlled_transport


def test_original_resource_refresh_reuses_current_day_receipt_and_reacquires_when_missing(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)

    def refresh(key):
        return case.resources.refresh_analysis_snapshot(
            application=case.app, profile_lease=case.app._profile_lease,
            instrument_ids=("CN.SH.600000",), request_id=key, assert_current=lambda: None,
        )

    first = refresh("CONTROLLED_DAILY_REFRESH_1")
    assert first["status"] == "SAVED", first
    assert first["source_kind"] == "DAILY_MARKET_SNAPSHOT" and first["acquired"] is True
    assert "FINANCIALS_MISSING" in first["limitations"]
    assert first["model_input_authorized"] is False and first["trade_eligible"] is False
    second = refresh("CONTROLLED_DAILY_REFRESH_2")
    assert second["status"] == "SAVED" and second["acquired"] is False
    assert second["snapshot_content_hash"] == first["snapshot_content_hash"]
    assert len(case.daily_calls) == 2 and case.resources.data_usage_status_reader()["used_calls"] == 2
    case.market._daily_acquisition_receipts.clear()
    third = refresh("CONTROLLED_DAILY_REFRESH_3")
    assert third["status"] == "SAVED" and third["acquired"] is True
    assert len(case.daily_calls) == 4 and case.resources.data_usage_status_reader()["used_calls"] == 4
    assert case.app.spec.paper_fill_ready is False


def test_late_target_query_keeps_real_acquisition_clock_after_ordinary_history_window(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    old_body = controlled_transport._daily_body
    day = "2025-01-07"

    def declared_old_day_body(query):
        body = json.loads(old_body(query))
        body["data"]["klines"] = [day + row[10:] for row in body["data"]["klines"]]
        return json.dumps(body).encode()

    monkeypatch.setattr(controlled_transport, "_daily_body", declared_old_day_body)
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="controlled-late-day-source"),
        symbols=("600000.SH",), daily_range=(day, day),
    )
    assert {(row["beg"], row["end"]) for row in case.daily_calls} == {("20250107", "20250107")}
    assert snapshot.raw_bar("CN.SH.600000", date.fromisoformat(day)).trade_date.isoformat() == day
    assert snapshot.knowledge_cutoff == datetime.fromisoformat(case.clock.value)
    assert snapshot.snapshot_at == snapshot.knowledge_cutoff
    manifest = json.loads(snapshot.source_evidence_json)
    assert all(row["acquired_at_end"].startswith("2026-09-21T16:30") for row in manifest["captures"].values())


def test_future_range_is_refused_without_provider_wire_or_runtime_receipt(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_RANGE_INVALID"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-future-source"),
            symbols=("600000.SH",), daily_range=("2026-09-22", "2026-09-22"),
        )
    assert case.daily_calls == [] and case.market._daily_acquisition_receipts == {}


def test_explicit_today_range_before_1535_is_refused_before_any_wire(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    case.clock.value = "2026-09-22T15:34:59+08:00"
    _controlled_host_clock(case, monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    budget_path = case.app._profile_dir / "model-budget.sqlite3"
    assert not budget_path.exists()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_RANGE_INVALID"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-unclosed-explicit-day"),
            symbols=("600000.SH",), daily_range=("2026-09-22", "2026-09-22"),
        )
    assert case.daily_calls == [] and case.market._daily_acquisition_receipts == {}
    assert not budget_path.exists()
    assert case.factory_calls == 0
    assert case.app._runtime._ledger.snapshot() == before
