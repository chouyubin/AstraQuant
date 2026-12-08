"""Research market input: label semantics and research-scoped acquisition codes."""
import pytest

from aq_next.research.limited_analysis import run_limited_analysis
from aq_next.research.market_acquisition import (
    ACQUIRED, SOURCE_FAILED, acquisition_limitation, acquisition_summary,
    SOURCE_REFRESH_PENDING, market_covered_symbols, market_gap_limitations,
    market_missing_symbols, source_refresh_acquisition,
)
from test_limited_analysis_pipeline import make_limited_analysis_case

SYMBOL = "CN.SZ.002023"
HASH = "a" * 64


def _market_row(symbol=SYMBOL):
    return {
        "evidence_ref": "saved-analysis:" + "b" * 64, "kind": "MARKET", "status": "AVAILABLE",
        "instrument_id": symbol, "model_input_authorized": True, "limitations": [],
        "value": {"domain": "MARKET", "fields": [{
            "domain": "MARKET", "field": "close", "instrument_id": symbol, "status": "AVAILABLE",
            "price_basis": "RAW", "reason_code": None,
            "records": [{"trade_date": "2026-12-01", "value": "7.82", "unit": "CNY_PER_SHARE",
                         "price_basis": "RAW", "available_at": "2026-12-01T15:05:00+08:00"}],
        }]},
    }


def _market_metadata(symbol=SYMBOL):
    return {
        "evidence_ref": "saved-analysis:" + "b" * 64, "kind": "MARKET", "status": "AVAILABLE",
        "instrument_id": symbol, "model_input_authorized": True, "limitations": [],
        "provider_id": "akshare-tencent-sina@1.18.95", "snapshot_id": "PAPER-OBSERVED-test",
        "snapshot_content_hash": HASH, "observed_at": "2026-12-02T01:20:39+08:00",
        "available_at": "2026-12-01T15:05:00+08:00",
        "field_status": [{"field": "close", "status": "AVAILABLE", "limitations": []}],
    }


def _minute_row(symbol=SYMBOL):
    return {
        "evidence_ref": "saved-minute-analysis:" + "c" * 64, "kind": "MARKET",
        "status": "NOT_PROVIDED", "instrument_id": symbol, "value": None,
        "model_input_authorized": False,
        "limitations": ["MINUTE_OBSERVATION_NOT_DAILY", "NOT_EXECUTION_QUALIFIED",
                        "MINUTE_OBSERVATION_NOT_FOUND_IN_BOUNDED_WINDOW"],
    }


def _minute_metadata(symbol=SYMBOL):
    return {"evidence_ref": "saved-minute-analysis:" + "c" * 64, "kind": "MARKET",
            "instrument_id": symbol, "status": "NOT_PROVIDED", "model_input_authorized": False,
            "limitations": ["MINUTE_OBSERVATION_NOT_DAILY"], "domain": "MINUTE_MARKET",
            "period": "1m", "discovery_scope": "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY"}


def test_authorized_market_row_keeps_minute_gap_from_labelling_the_kind_absent(
    tmp_path, isolated_profile_lease_factory,
):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    case.source_bundle["entries"] = [case.source_bundle["entries"][0], _market_row(),
                                     _minute_row(), *case.source_bundle["entries"][2:]]
    seed = case.source_bundle["entries"]
    summary = {"knowledge_cutoff": case.source_bundle["knowledge_cutoff"],
               "entries": [_market_metadata(), _minute_metadata(),
                           *[{"evidence_ref": row["evidence_ref"], "kind": row["kind"],
                               "status": row["status"], "instrument_id": row["instrument_id"],
                               "model_input_authorized": row["model_input_authorized"],
                               "limitations": row["limitations"]} for row in seed[3:]]]}
    result = run_limited_analysis(**case.arguments, source_summary=summary)

    assert "MARKET:NOT_PROVIDED" not in result["limitations"]
    market = [entry for entry in result["source_summary"]["entries"]
              if entry["kind"] == "MARKET" and entry["status"] == "AVAILABLE"]
    assert market and market[0]["instrument_id"] == SYMBOL
    assert market[0]["provider_id"] == "akshare-tencent-sina@1.18.95"
    assert market[0]["observed_at"] == "2026-12-02T01:20:39+08:00"
    assert market[0]["field_status"][0]["field"] == "close"
    # The minute gap is still visible where it belongs: on its own row.
    minute = [entry for entry in result["source_summary"]["entries"]
              if entry["kind"] == "MARKET" and entry["status"] != "AVAILABLE"]
    assert minute and "MINUTE_OBSERVATION_NOT_DAILY" in minute[0]["limitations"]


def test_missing_market_input_is_reported_as_not_provided(tmp_path, isolated_profile_lease_factory):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    result = run_limited_analysis(**case.arguments)

    assert "MARKET:NOT_PROVIDED" in result["limitations"]
    assert "FINANCIAL:NOT_PROVIDED" in result["limitations"]
    assert not [entry for entry in result["source_summary"]["entries"]
                if entry["kind"] == "MARKET" and entry["status"] == "AVAILABLE"]


def test_acquisition_codes_separate_a_broken_source_from_an_empty_day():
    failed = acquisition_limitation({"status": "FAILED", "reason_code": "PAPER_DAILY_ACQUISITION_BUSY"})
    empty_day = acquisition_limitation({"status": "NOT_READY", "market_input_day": "2026-12-02",
                                        "reason_code": "DAILY_OPEN_RAW_BAR_UNAVAILABLE"})
    saved = acquisition_limitation({"status": "SAVED", "market_input_day": "2026-12-01"})
    unknown = acquisition_limitation(None)

    assert failed == SOURCE_FAILED + ":PAPER_DAILY_ACQUISITION_BUSY"
    assert empty_day.startswith("RESEARCH_MARKET_NO_DATA_TODAY:2026-12-02:")
    assert empty_day.endswith("DAILY_OPEN_RAW_BAR_UNAVAILABLE")
    assert saved.startswith("RESEARCH_MARKET_SNAPSHOT_UNUSABLE:2026-12-01")
    assert unknown.startswith("RESEARCH_MARKET_NOT_ATTEMPTED:")


def test_gap_limitations_and_summary_only_cover_symbols_without_market_input():
    served = {"instrument_id": "CN.SZ.000001", "kind": "MARKET", "status": "AVAILABLE",
              "model_input_authorized": True, "value": {"domain": "MARKET"}}
    symbols = ("CN.SZ.000001", SYMBOL)
    assert market_covered_symbols([served], symbols) == ("CN.SZ.000001",)
    assert market_missing_symbols([served], symbols) == (SYMBOL,)

    acquisition = {"status": "SAVED", "snapshot_id": "PAPER-OBSERVED-test",
                   "snapshot_content_hash": HASH, "knowledge_cutoff": "2026-12-01T15:05:00+08:00",
                   "market_input_day": "2026-12-01", "acquired": True, "reason_code": None,
                   "provider_id": "akshare-tencent-sina@1.18.95"}
    gaps = market_gap_limitations(acquisition, (SYMBOL,))
    assert set(gaps) == {SYMBOL}
    assert gaps[SYMBOL][0].startswith("RESEARCH_MARKET_SNAPSHOT_UNUSABLE:2026-12-01")
    assert market_gap_limitations(acquisition, ()) == {}

    summary = acquisition_summary(acquisition, missing_before=(SYMBOL,), missing_after=())
    assert summary["attempted"] is True
    assert summary["status"] == "SAVED"
    assert summary["snapshot_id"] == "PAPER-OBSERVED-test"
    assert summary["as_of"] == "2026-12-01T15:05:00+08:00"
    assert summary["provider_id"] == "akshare-tencent-sina@1.18.95"
    assert summary["model_input_authorized"] is False and summary["trade_eligible"] is False
    assert summary["orders_created"] == 0
    assert summary["missing_before"] == [SYMBOL] and summary["missing_after"] == []
    assert acquisition_summary(None, missing_before=(SYMBOL,), missing_after=(SYMBOL,))["attempted"] is False


def test_source_refresh_disposition_separates_saved_empty_and_pending():
    as_of = "2026-12-02T01:20:39+08:00"
    saved = source_refresh_acquisition(
        {"status": "SAVED", "request_id": "SOURCE-REFRESH-new", "source_kind": "DAILY_MARKET_SNAPSHOT",
         "checked_at": "2026-12-02T01:21:00+08:00", "limitations": []},
        previous_request_id="SOURCE-REFRESH-old", waited_seconds=12.34, as_of=as_of)
    assert saved["status"] == "SAVED"
    assert saved["attempted"] is True
    assert saved["as_of"] == "2026-12-02T01:21:00+08:00"
    assert saved["waited_seconds"] == 12.3
    assert saved["model_input_authorized"] is False and saved["trade_eligible"] is False
    assert saved["orders_created"] == 0

    empty_day = source_refresh_acquisition(
        {"status": "NOT_READY", "request_id": "SOURCE-REFRESH-new",
         "reason_code": "DAILY_OPEN_RAW_BAR_UNAVAILABLE"},
        previous_request_id="SOURCE-REFRESH-old", waited_seconds=3.0, as_of=as_of)
    assert empty_day["status"] == "NOT_READY"
    assert empty_day["reason_code"] == "DAILY_OPEN_RAW_BAR_UNAVAILABLE"
    assert acquisition_limitation(empty_day).startswith("RESEARCH_MARKET_NO_DATA_TODAY:UNKNOWN_DAY:")

    broken = source_refresh_acquisition(
        {"status": "BACKOFF", "request_id": "SOURCE-REFRESH-new",
         "reason_code": "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY", "limitations": ["PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"]},
        previous_request_id="SOURCE-REFRESH-old", waited_seconds=8.0, as_of=as_of)
    assert broken["status"] == "FAILED"
    assert acquisition_limitation(broken).startswith("RESEARCH_MARKET_SOURCE_FAILED:")
    assert broken["limitations"] == ("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",)

    # Nothing new completed inside the wait budget: pending, never "broken".
    pending = source_refresh_acquisition(
        {"status": "SAVED", "request_id": "SOURCE-REFRESH-old"},
        previous_request_id="SOURCE-REFRESH-old", waited_seconds=90.0, as_of=as_of)
    assert pending["status"] == "NOT_ATTEMPTED"
    assert pending["reason_code"] == SOURCE_REFRESH_PENDING
    assert pending["attempted"] is False
    assert acquisition_limitation(pending) == "RESEARCH_MARKET_NOT_ATTEMPTED:RESEARCH_MARKET_SOURCE_REFRESH_PENDING"
    assert source_refresh_acquisition(None, previous_request_id=None, waited_seconds=1.0,
                                      as_of=as_of)["reason_code"] == SOURCE_REFRESH_PENDING
    assert ACQUIRED == "RESEARCH_MARKET_ACQUIRED"
