"""Bounded source-summary projection and original-record recovery only."""
from copy import deepcopy
import json

import pytest

from aq_next.contracts import digest
from aq_next.research.limited_analysis import (
    LimitedAnalysisError, SOURCE_SCHEMA, _result_from_records, run_limited_analysis,
)
from aq_next.research.team_records import TeamRecordStore
from test_limited_analysis_pipeline import make_limited_analysis_case


def test_final_input_overrides_stale_adapter_summary_and_original_record_is_reused(
    tmp_path, isolated_profile_lease_factory,
):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    case.source_bundle["entries"][0]["value"]["private_note"] = "SOURCE_VALUE_MUST_NOT_APPEAR"
    final_market = case.source_bundle["entries"][1]
    final_market.update(status="NOT_PROVIDED", instrument_id="CN.SH.600000",
                        limitations=["SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND"])
    metadata = {
        "knowledge_cutoff": "2099-01-01T00:00:00+08:00", "body": "BODY_MUST_NOT_APPEAR",
        "entries": [{
            "evidence_ref": final_market["evidence_ref"], "kind": "FINANCIAL",
            "instrument_id": "FOREIGN_SYMBOL", "status": "AVAILABLE",
            "model_input_authorized": True, "limitations": [], "value": "BODY_MUST_NOT_APPEAR",
            "provider_id": "controlled-snapshot-provider", "snapshot_id": "controlled-snapshot",
            "snapshot_content_hash": "a" * 64,
            "observed_at": "2026-10-01T09:00:00+08:00", "available_at": "2026-10-01T09:01:00+08:00",
            "field_status": [{"field": "close", "status": "AVAILABLE", "limitations": [],
                              "body": "FIELD_BODY_MUST_NOT_APPEAR", "value": 42},
                             {"field": "turnover", "status": "NOT_QUALIFIED", "limitations": ["USE_NOT_ALLOWED"]}],
            "arbitrary_metadata": {"body": "BODY_MUST_NOT_APPEAR"},
        }, {"evidence_ref": "not-in-final-input", "kind": "MARKET", "status": "AVAILABLE",
            "model_input_authorized": True, "provider_id": "PHANTOM_PROVIDER"}],
    }
    result = run_limited_analysis(**case.arguments, source_summary=metadata)
    summary = result["source_summary"]
    assert set(summary) == {"knowledge_cutoff", "entries"}
    assert summary["knowledge_cutoff"] == case.source_bundle["knowledge_cutoff"]
    assert len(summary["entries"]) == len(case.source_bundle["entries"])
    market = next(row for row in summary["entries"] if row["evidence_ref"] == final_market["evidence_ref"])
    for key in ("evidence_ref", "kind", "instrument_id", "status", "model_input_authorized", "limitations"):
        assert market[key] == final_market[key]
    assert market["provider_id"] == "controlled-snapshot-provider"
    assert market["field_status"] == [
        {"field": "close", "status": "NOT_PROVIDED", "limitations": ["SOURCE_INPUT_EXCEEDS_ANALYSIS_BOUND"]},
        {"field": "turnover", "status": "NOT_QUALIFIED", "limitations": ["USE_NOT_ALLOWED"]},
    ]
    encoded = json.dumps(summary)
    assert all(word not in encoded for word in (
        "SOURCE_VALUE_MUST_NOT_APPEAR", "BODY_MUST_NOT_APPEAR", "FIELD_BODY_MUST_NOT_APPEAR",
        "PHANTOM_PROVIDER", "FOREIGN_SYMBOL", "arbitrary_metadata", '"value"',
    ))
    assert len(encoded.encode("utf-8")) <= 32_000
    assert result["intents"] == [] and result["trade_eligible"] is False and result["orders_created"] == 0

    reopened = TeamRecordStore(case.lease.profile_root, profile_lease=case.lease)
    original_roles = reopened.list_roles(result["run_id"])
    inputs = [row for row in original_roles if row["conclusion"].get("phase") == "INPUT"]
    assert inputs[0]["conclusion"]["source_summary"] == summary
    assert sum("source_summary" in row["conclusion"] for row in original_roles) == 1
    assert _result_from_records(reopened.get_run(result["run_id"]), original_roles) == result
    metadata["entries"][0]["provider_id"] = "CHANGED_CALLER_METADATA"
    repeated = run_limited_analysis(**case.arguments, source_summary=metadata)
    assert repeated == result
    assert len(case.calls) == 5, "re-reading the run cannot dispatch roles again"
    assert all("source_summary" not in payload for payload in case.calls), "display metadata is not extra model input"


def test_legacy_input_request_derives_base_summary_from_earliest_record():
    bundle = {
        "schema_id": SOURCE_SCHEMA, "account_id": "legacy-account", "configuration_digest": "a" * 64,
        "knowledge_cutoff": "2026-10-01T09:00:00+08:00", "limitations": [],
        "entries": [{"evidence_ref": kind, "kind": kind, "instrument_id": None,
                     "status": "NOT_PROVIDED", "model_input_authorized": False, "value": None,
                     "limitations": ["NOT_PROVIDED_FOR_ANALYSIS"]}
                    for kind in ("ACCOUNT_SUMMARY", "MARKET", "FINANCIAL", "NEWS_ANNOUNCEMENT")],
    }
    source_digest = digest(bundle)
    run = {"run_id": "LIMITED-" + source_digest, "snapshot_hash": source_digest, "limitations": [], "error": None}
    first = {"record_id": "original-0-INPUT", "created_at": "2026-10-01T09:01:00+08:00",
             "snapshot_hash": source_digest, "conclusion": {
                 "phase": "INPUT", "account_id": bundle["account_id"],
                 "configuration_digest": bundle["configuration_digest"],
                 "request": {"messages": [{"role": "user", "content": json.dumps({"source_bundle": bundle})}]},
             }}
    later = deepcopy(first)
    later.update(record_id="original-1-INPUT", created_at="2026-10-01T09:02:00+08:00")
    later["conclusion"]["source_summary"] = {"entries": [{"evidence_ref": "MARKET", "provider_id": "LATER_METADATA"}]}
    result = _result_from_records(run, (later, first))
    assert result["source_summary"] == {
        "knowledge_cutoff": bundle["knowledge_cutoff"],
        "entries": [{key: value for key, value in row.items() if key != "value"} for row in bundle["entries"]],
    }
    assert "LATER_METADATA" not in json.dumps(result["source_summary"])
    assert _result_from_records(run, ())["source_summary"] is None


def test_summary_size_bound_precedes_any_model_or_role_record(
    tmp_path, isolated_profile_lease_factory,
):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    metadata = {"entries": [{
        "evidence_ref": row["evidence_ref"],
        "field_status": [{"field": f"field_{index}", "status": "NOT_QUALIFIED",
                          "limitations": ["X" * 400] * 4} for index in range(16)],
    } for row in case.source_bundle["entries"]]}
    with pytest.raises(LimitedAnalysisError, match="LIMITED_ANALYSIS_SOURCE_SUMMARY_TOO_LARGE"):
        run_limited_analysis(**case.arguments, source_summary=metadata)
    assert case.calls == []
    assert case.records.list_roles() == ()
