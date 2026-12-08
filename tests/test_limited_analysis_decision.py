"""The research decision record: shape, citation resolution, and honesty.

Every scenario drives the real five-role pipeline through
``run_limited_analysis``; only the transport is controlled.  The point of these
tests is that the record can be trusted: it is exactly shaped, every citation
resolves to an input of this run, a role that did not execute is labelled, and
the channel never becomes order authority.
"""

from copy import deepcopy
import json

import pytest

from aq_next.research import limited_analysis
from aq_next.research.limited_analysis import (
    DECISION_SCHEMA, LimitedAnalysisError, assert_decision_records, run_limited_analysis,
)
from aq_next.research.observation import ResearchObservationError
from test_limited_analysis_pipeline import make_limited_analysis_case
from test_team_role_router import _Response

RECORD_KEYS = ("schema_id", "run_id", "instrument", "direction", "confidence", "rationale",
               "key_evidence", "invalidation", "missing_inputs", "roles",
               "trade_eligible", "orders_created")
MARKET_REF = "analysis-source:" + "a" * 64


def _with_market_evidence(case, instrument="002023.SZ"):
    """Give the fixture one authorized market row for a single instrument."""
    bundle = deepcopy(case.source_bundle)
    bundle["entries"][1] = {"evidence_ref": MARKET_REF, "kind": "MARKET", "status": "AVAILABLE",
                            "instrument_id": instrument, "value": {"last": "12.34", "currency": "CNY"},
                            "model_input_authorized": True, "limitations": []}
    arguments = dict(case.arguments)
    arguments["source_bundle"] = bundle
    return arguments, bundle


def _decision_opener(calls, *, direction="ADD", instrument="002023.SZ", ref="E2", failure=None,
                     invalidation=None, missing_inputs=None):
    """Controlled transport: analysts succeed, the synthesizer states a decision."""

    def opener(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        role_id = payload["role_id"]
        calls.append(payload)
        if failure is not None and role_id == failure[0]:
            raise failure[1]
        output = {
            "summary": role_id + " observes one supplied market print.",
            "observations": ["Last 12.34 CNY on 002023.SZ."],
            "concerns": ["Single print; no second source."],
            "evidence_refs": ["account:summary"],
            "limitations": ["Limited analysis grants no trading authority."],
            "next_research": None,
        }
        if role_id == "synthesizer":
            output["evidence_refs"] = [ref]
            output["decision"] = {
                "instrument_id": instrument,
                "direction": direction,
                "confidence": 42,
                "rationale": "One authorized print plus a flat account supports a small addition.",
                "key_evidence": [{"ref": ref, "claim": "Last 12.34 CNY quoted for 002023.SZ."}],
                "invalidation": (["The print is withdrawn or a later print contradicts it."]
                                 if invalidation is None else list(invalidation)),
                "missing_inputs": [] if missing_inputs is None else list(missing_inputs),
            }
        return _Response({
            "model": body["model"], "choices": [{"message": {"content": json.dumps(output)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 70},
        }, request.full_url)

    return opener


def test_decision_record_is_exactly_the_declared_shape(tmp_path, isolated_profile_lease_factory):
    calls = []
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory,
                                      opener=_decision_opener(calls))
    arguments, _bundle = _with_market_evidence(case)

    result = run_limited_analysis(**arguments)

    assert result["state"] == "COMPLETED"
    assert result["decision_schema_id"] == DECISION_SCHEMA
    assert len(result["decisions"]) == 1
    record = result["decisions"][0]
    assert tuple(record) == RECORD_KEYS
    assert record["schema_id"] == DECISION_SCHEMA
    assert record["run_id"] == result["run_id"] and record["run_id"].startswith("LIMITED-")
    assert record["instrument"] == "002023.SZ"
    assert record["direction"] == "ADD"
    assert record["confidence"] == 42
    assert 0 < len(record["rationale"]) <= 200
    assert [row["ref"] for row in record["key_evidence"]] == [MARKET_REF]
    assert set(record["key_evidence"][0]) == {"ref", "claim", "as_of"}
    assert record["invalidation"] == ["The print is withdrawn or a later print contradicts it."]
    # The model declared no gaps, but the two empty source domains are facts of
    # this run: the program adds them so a model cannot drop them by silence.
    gaps = record["missing_inputs"]
    assert any(item.startswith("FINANCIAL for account: NOT_PROVIDED") for item in gaps)
    assert any(item.startswith("NEWS_ANNOUNCEMENT for account: NOT_PROVIDED") for item in gaps)
    assert not any(item.startswith("MARKET") for item in gaps)
    assert [row["role_id"] for row in record["roles"]] == [
        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
        "counter_reviewer", "synthesizer",
    ]
    assert {row["status"] for row in record["roles"]} == {"OK"}
    assert all(tuple(row) == ("role_id", "status", "conclusion", "evidence_refs")
               for row in record["roles"])
    assert record["trade_eligible"] is False
    assert record["orders_created"] == 0
    # The guard the application layer calls accepts the real record.
    assert assert_decision_records(result["decisions"]) is result["decisions"]

    # The synthesizer saw the citation handles, not the 80 character ids.
    synthesizer_payload = calls[-1]
    assert [row["handle"] for row in synthesizer_payload["decision_scope"]["evidence"]] == [
        "E1", "E2", "E3", "E4",
    ]
    assert synthesizer_payload["decision_scope"]["instrument_ids"] == ["002023.SZ"]


def test_unknown_evidence_ref_is_refused_and_never_silently_dropped(
    tmp_path, isolated_profile_lease_factory,
):
    calls = []
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory,
                                      opener=_decision_opener(calls, ref="E9"))
    arguments, _bundle = _with_market_evidence(case)

    result = run_limited_analysis(**arguments)

    # The refusal is a code on the synthesizer's record, not a dropped citation.
    synthesizer = next(row for row in result["role_views"] if row["role_id"] == "synthesizer")
    assert result["state"] == "PARTIAL"
    assert synthesizer["status"] == "FAILED"
    assert synthesizer["error_code"] == "LIMITED_ANALYSIS_DECISION_EVIDENCE_REF_UNKNOWN"
    record = result["decisions"][0]
    # It ran and was refused, so the decision record must say FAILED — not
    # "never executed", which is what a runner-side failure looks like.
    assert {row["role_id"]: row["status"] for row in record["roles"]}["synthesizer"] == "FAILED"
    assert record["direction"] == "ABSTAIN"
    assert record["key_evidence"] == []
    assert any("synthesizer" in item for item in record["missing_inputs"])
    assert record["trade_eligible"] is False and record["orders_created"] == 0


def test_parse_refuses_an_invented_citation_directly():
    scope = {"handles": {"E1": "analysis-source:" + "b" * 64},
             "refs": frozenset({"analysis-source:" + "b" * 64}), "directions": ["BUY", "ABSTAIN"],
             "instrument_ids": [], "as_of": {"analysis-source:" + "b" * 64: "2026-12-01T00:00:00+08:00"}}
    body = {"summary": "s", "observations": [], "concerns": [], "evidence_refs": ["E1"],
            "limitations": ["l"], "next_research": None,
            "decision": {"instrument_id": "", "direction": "ABSTAIN", "confidence": 0,
                         "rationale": "r", "key_evidence": [{"ref": "E7", "claim": "c"}],
                         "invalidation": ["i"], "missing_inputs": []}}
    with pytest.raises(LimitedAnalysisError) as refusal:
        limited_analysis._parse_output(json.dumps(body), "synthesizer", set(scope["refs"]), scope=scope)
    assert refusal.value.code == "LIMITED_ANALYSIS_DECISION_EVIDENCE_REF_UNKNOWN"
    assert "E7" in refusal.value.detail


def test_timed_out_role_is_labelled_and_a_decision_is_still_produced(
    tmp_path, isolated_profile_lease_factory,
):
    calls = []
    case = make_limited_analysis_case(
        tmp_path, isolated_profile_lease_factory,
        opener=_decision_opener(calls, direction="REDUCE",
                               failure=("market_analyst",
                                        ResearchObservationError("ROLE_ROUTE_CONCURRENCY_TIMEOUT"))))
    arguments, _bundle = _with_market_evidence(case)

    result = run_limited_analysis(**arguments)

    assert result["state"] == "PARTIAL"
    statuses = {row["role_id"]: row["status"] for row in result["decisions"][0]["roles"]}
    assert statuses["market_analyst"] == "TIMEOUT"
    assert statuses["fundamental_analyst"] == "SKIPPED"
    assert statuses["counter_reviewer"] == "SKIPPED"
    assert statuses["synthesizer"] == "OK"
    record = result["decisions"][0]
    assert record["direction"] == "REDUCE"
    assert "role market_analyst did not execute (TIMEOUT)" in record["missing_inputs"]
    assert record["trade_eligible"] is False and record["orders_created"] == 0
    # The synthesizer still ran, so its own call is the last one.
    assert calls[-1]["role_id"] == "synthesizer"


def test_trade_eligible_and_orders_created_cannot_be_tampered(
    tmp_path, isolated_profile_lease_factory,
):
    calls = []
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory,
                                      opener=_decision_opener(calls, direction="EXIT"))
    arguments, _bundle = _with_market_evidence(case)
    result = run_limited_analysis(**arguments)
    record = result["decisions"][0]
    assert record["direction"] == "EXIT"
    assert record["trade_eligible"] is False and record["orders_created"] == 0

    for field, value in (("trade_eligible", True), ("orders_created", 1)):
        tampered = deepcopy(record)
        tampered[field] = value
        with pytest.raises(LimitedAnalysisError) as refusal:
            assert_decision_records([tampered])
        assert refusal.value.code == "LIMITED_ANALYSIS_DECISION_INVALID"


def test_decision_survives_the_followup_receipt_bound(tmp_path, isolated_profile_lease_factory):
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_scheduler import PaperScheduler

    calls = []
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory,
                                      opener=_decision_opener(calls))
    arguments, _bundle = _with_market_evidence(case)
    result = run_limited_analysis(**arguments)
    report = {**result, "next_run_at": "2026-12-01T23:30:00+08:00",
              "qualification_reasons": [], "research_scope": {"selected_symbols": ["002023.SZ"]}}

    bounded = PaperApplication._followup_checkpoint_report(report)
    assert bounded["decisions"] == result["decisions"]
    assert "receipt_bounded" not in bounded

    checkpoint = {"next_run_at": "2026-12-01T23:30:00+08:00", "cursor": 0,
                  "report": bounded, "observation_state": None}
    # The scheduler's own gate: depth, size, keys and the report byte bound.
    stored = PaperScheduler._research_followup_checkpoint(
        "ANALYSIS_ONLY", "limited-account", "c" * 64, checkpoint)
    assert stored["report"]["decisions"][0]["direction"] == "ADD"
    assert stored["report"]["decisions"][0]["key_evidence"][0]["ref"] == MARKET_REF
    assert {row["role_id"] for row in stored["report"]["decisions"][0]["roles"]} == {
        "market_analyst", "fundamental_analyst", "news_announcement_analyst",
        "counter_reviewer", "synthesizer",
    }


def test_bare_handles_in_free_text_are_expanded_to_the_source_domain(
    tmp_path, isolated_profile_lease_factory,
):
    """A model that answers invalidation with ``E2`` must not persist an opaque token.

    Only ``key_evidence[].ref`` is a citation that has to resolve.  A handle that
    appears in prose is expanded in place to the domain and status it stands for,
    so the stored sentence still says what it means without inventing evidence.
    """

    calls = []
    case = make_limited_analysis_case(
        tmp_path, isolated_profile_lease_factory,
        opener=_decision_opener(calls, invalidation=["E2"], missing_inputs=["E3"]))
    arguments, _bundle = _with_market_evidence(case)

    result = run_limited_analysis(**arguments)

    record = result["decisions"][0]
    assert record["invalidation"] == ["E2 (MARKET: AVAILABLE)"]
    assert "E3 (FINANCIAL: NOT_PROVIDED)" in record["missing_inputs"]
    assert_decision_records(result["decisions"]) is result["decisions"]
