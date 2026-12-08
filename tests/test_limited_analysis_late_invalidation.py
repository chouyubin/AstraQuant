"""Late invalidation must remain an audited failure, never accepted analysis."""
from copy import deepcopy
import json
import pytest
from aq_next.research.limited_analysis import LimitedAnalysisError, run_limited_analysis, _result_from_records
from aq_next.research.team import MODEL_ROLE_IDS
from test_limited_analysis_pipeline import make_limited_analysis_case


def test_final_role_response_invalidated_after_wait_is_not_published_or_reissued(tmp_path, isolated_profile_lease_factory):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    original_transport = case.client._opener
    valid = [True]
    def transport(request, *, timeout):
        role_id = json.loads(json.loads(request.data)["messages"][1]["content"])["role_id"]
        response = original_transport(request, timeout=timeout)
        if role_id == "synthesizer":
            valid[0] = False
        return response
    case.client._opener = transport
    def guard():
        if not valid[0]:
            raise LimitedAnalysisError("CONTROLLED_SOURCE_RIGHTS_CHANGED")
    result = run_limited_analysis(**case.arguments, assert_current=guard)
    assert result["state"] == "PARTIAL" and result["next_research"] is None
    assert result["error_code"] == "CONTROLLED_SOURCE_RIGHTS_CHANGED"
    assert result["role_views"][-1]["status"] == "FAILED"
    assert result["role_views"][-1]["analysis"] is None
    assert result["analysis_context_status"] == "VALIDATION_FAILED"
    assert all(row["analysis"] is None for row in result["role_views"])
    records = case.records.list_roles(result["run_id"])
    output = next(row for row in records if row["role_id"] == "synthesizer" and row["conclusion"]["phase"] == "OUTPUT")
    assert output["conclusion"]["raw_response"] and output["conclusion"]["analysis"] is None
    assert output["usage"]["calls"] == 1
    assert case.budget.state("limited-test").used_calls == 5
    valid[0] = True
    replayed = run_limited_analysis(**case.arguments, assert_current=guard)
    assert replayed == result and len(case.calls) == 5
    assert case.records.list_roles(result["run_id"]) == records


@pytest.mark.parametrize("failure", ["role_error", "role_status", "run_error"])
def test_legacy_failed_projection_does_not_publish_stale_schedule(failure):
    run = {"run_id":"controlled-history", "error":None, "limitations":["LIMITED_ANALYSIS_ONLY"],
           "next_research":{"next_research_delay_seconds":600,"reason":"old recommendation"}}
    rows = tuple({"role_id":role_id,"record_id":f"record-{i}","status":"LIMITED_ANALYSIS","error":None,
                  "conclusion":{"phase":"OUTPUT","analysis":{"summary":f"saved-{role_id}"}}}
                 for i, role_id in enumerate(MODEL_ROLE_IDS))
    if failure == "role_error": rows[-1]["error"] = "OLD_GUARD_FAILURE"
    elif failure == "role_status": rows[-1]["status"] = "FAILED"
    else: run["error"] = "OLD_RUN_FAILURE"
    before = deepcopy((run, rows))
    result = _result_from_records(run, rows)
    assert result["state"] == "PARTIAL" and result["next_research"] is None
    if failure != "run_error": assert result["role_views"][-1]["analysis"] is None
    assert result["analysis_context_status"] == "UNVERIFIED"
    assert all(row["analysis"] is None for row in result["role_views"])
    assert result["trade_eligible"] is False and result["orders_created"] == 0
    assert (run, rows) == before


def test_guarded_clock_preserves_only_safe_failure_codes(tmp_path, isolated_profile_lease_factory):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    original = case.client._opener
    def transport(request, *, timeout):
        response = original(request, timeout=timeout)
        return response
    case.client._opener = transport
    calls = [0]
    def guard():
        calls[0] += 1
        if calls[0] > 1:
            raise RuntimeError("secret endpoint and key must never be recorded")
    with pytest.raises(Exception) as rejected:
        run_limited_analysis(**case.arguments, assert_current=guard)
    assert str(rejected.value) == "LIMITED_ANALYSIS_ROLE_FAILED"
    assert case.calls == []
    # Temporary callback is restored on early failure as on normal completion.
    assert case.dispatcher._clock_ready() is True
