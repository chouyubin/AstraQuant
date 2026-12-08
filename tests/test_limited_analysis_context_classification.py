"""Whole-run context invalidation differs from an ordinary model failure."""
from copy import deepcopy
import json
from urllib.error import HTTPError
from aq_next.research.limited_analysis import run_limited_analysis, _result_from_records
from aq_next.research.team import MODEL_ROLE_IDS
from test_limited_analysis_pipeline import make_limited_analysis_case


def test_model_http_failure_preserves_only_historical_completed_roles(tmp_path, isolated_profile_lease_factory):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    original = case.client._opener
    attempts = []
    def transport(request, *, timeout):
        role_id = json.loads(json.loads(request.data)["messages"][1]["content"])["role_id"]
        attempts.append(role_id)
        if role_id == "news_announcement_analyst":
            raise HTTPError(request.full_url, 500, "controlled server failure", {}, None)
        return original(request, timeout=timeout)
    case.client._opener = transport
    result = run_limited_analysis(**case.arguments)
    assert result["analysis_context_status"] == "HISTORICAL_PARTIAL"
    assert result["state"] == "PARTIAL" and result["next_research"] is None
    # A failed analysis role no longer starves the lane: the remaining ordered
    # analysts are skipped (their premises are missing) but the synthesizer still
    # runs, so the run still yields a decision record that names the gap.
    assert [row["role_id"] for row in result["role_views"] if row["analysis"]] == [
        *MODEL_ROLE_IDS[:2], "synthesizer",
    ]
    assert result["role_views"][-1]["role_id"] == "synthesizer"
    assert result["role_views"][-1]["analysis"] is not None
    by_role = {row["role_id"]: row for row in result["role_views"]}
    assert by_role["news_announcement_analyst"]["analysis"] is None
    # The roles the lane skipped after the failure wrote no record at all.
    assert "counter_reviewer" not in by_role
    assert attempts == [*MODEL_ROLE_IDS[:3], "synthesizer"]
    decision = result["decisions"][0]
    assert decision["direction"] in {"ABSTAIN", "HOLD", "BUY", "ADD", "REDUCE", "EXIT"}
    assert any(item.startswith("role news_announcement_analyst did not execute")
               for item in decision["missing_inputs"])
    assert "LIMITED_ANALYSIS_CONTEXT_CHECKS_RECORDED" in result["limitations"]
    assert "LIMITED_ANALYSIS_CONTEXT_VALIDATION_FAILED" not in result["limitations"]
    before = case.records.list_roles(result["run_id"])
    assert run_limited_analysis(**case.arguments) == result
    assert attempts == [*MODEL_ROLE_IDS[:3], "synthesizer"] and case.records.list_roles(result["run_id"]) == before


def test_legacy_unambiguous_model_failure_remains_historical_partial():
    rows = tuple({"role_id":role,"record_id":str(i),"status":"LIMITED_ANALYSIS","error":None,
                  "conclusion":{"phase":"OUTPUT","analysis":{"summary":"saved historical analysis"}}}
                 for i, role in enumerate(MODEL_ROLE_IDS[:2]))
    run = {"run_id":"legacy-http", "error":"HTTP_ERROR", "limitations":[],"next_research":None}
    before = deepcopy((run, rows))
    result = _result_from_records(run, rows)
    assert result["analysis_context_status"] == "HISTORICAL_PARTIAL"
    assert len([row for row in result["role_views"] if row["analysis"]]) == 2
    assert (run, rows) == before


def test_original_checkpoint_keeps_context_classification_without_role_body():
    from aq_next.paper_application import PaperApplication
    for state in ("SNAPSHOT_BOUND", "HISTORICAL_PARTIAL", "VALIDATION_FAILED", "UNVERIFIED"):
        report = {"run_id": "recorded-run", "analysis_context_status": state,
                  "role_views": [{"role_id": "market_analyst", "status": "LIMITED_ANALYSIS",
                                  "error_code": None, "record_id": "original-role",
                                  "analysis": {"summary": "not in checkpoint"}, "raw_response": "private prose"}]}
        before = deepcopy(report)
        checkpoint = PaperApplication._followup_checkpoint_report(report)
        assert checkpoint["analysis_context_status"] == state
        assert checkpoint["role_views"] == [{"role_id": "market_analyst", "status": "LIMITED_ANALYSIS",
                                             "error_code": None, "record_id": "original-role"}]
        assert checkpoint["details_in_archive"] is True and report == before
    assert "analysis_context_status" not in PaperApplication._followup_checkpoint_report({"run_id": "old-run"})
