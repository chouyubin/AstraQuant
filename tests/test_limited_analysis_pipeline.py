"""Reproducible controlled five-role MODEL pipeline; no external network.

The successful scenario was first run as an inline command on 2026-10-23.
This file retains that scenario and exposes its setup for focused regressions.
"""

from decimal import Decimal
import json
from types import SimpleNamespace

from aq_next.contracts import digest
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import (
    BudgetGrant, BudgetKind, BudgetStore, BudgetedModelClient,
    EvidenceOrigin, ModelLocation, ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.research.limited_analysis import SOURCE_SCHEMA, run_limited_analysis
from aq_next.research.observation import ObservationModelDispatcher
from aq_next.research.team import MODEL_ROLE_IDS
from aq_next.research.team_records import TeamRecordStore
from test_team_role_router import _POINT, _Response, _route


def make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, *, opener=None):
    """Return real dispatcher/owners plus a fully controlled transport fixture."""
    profile = tmp_path / "limited-analysis-profile"
    lease = isolated_profile_lease_factory(profile)
    records = TeamRecordStore(profile, profile_lease=lease)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(BudgetGrant(
        "limited-test", 1, "limited-account", BudgetKind.MODEL, "TEST_UNITS",
        Decimal("20"), Decimal("1"), 20, 512, 64_000,
    ))
    route = _route()
    route["capacity"]["max_input_bytes"] = 64_000
    route["capacity"]["output_tokens"] = 512
    calls = []

    def controlled_opener(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        role_id = payload["role_id"]
        calls.append(payload)
        output = {
            "summary": "Controlled limited analysis for " + role_id,
            "observations": ["Only supplied account facts were used."],
            "concerns": ["Other source domains are absent."],
            "evidence_refs": ["account:summary"],
            "limitations": ["This is limited analysis and grants no trading authority."],
            "next_research": ({"next_research_delay_seconds": 600, "reason": "Review observations again."}
                              if role_id == "synthesizer" else None),
        }
        if role_id == "synthesizer":
            output["evidence_refs"] = ["E1"]
            output["decision"] = {
                "instrument_id": "",
                "direction": "ABSTAIN",
                "confidence": 0,
                "rationale": "Only account cash was supplied; no market or news evidence exists.",
                "key_evidence": [{"ref": "E1", "claim": "Account cash 100000 and no positions."}],
                "invalidation": ["A later round supplies authorized market material."],
                "missing_inputs": ["MARKET, FINANCIAL and NEWS_ANNOUNCEMENT carried no material"],
            }
        return _Response({
            "model": body["model"], "choices": [{"message": {"content": json.dumps(output)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 70},
        }, request.full_url)

    provider = LLMProviderConfig(
        provider_type="openai-compatible", base_url=route["endpoint_identity"],
        quick_model=route["requested_model_id"], deep_model=route["requested_model_id"],
        protocol=route["protocol"], deployment=route["deployment"], api_key_ref=route["credential_ref"],
        timeout=route["timeout_seconds"], max_retries=0, max_output_tokens=512,
        max_input_bytes=64_000, compatibility_profile="CONTROLLED_TEST",
    )
    client = BudgetedModelClient(
        store=budget, grant_id="limited-test", provider_config=provider, api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, route["provider_id"]),
        request_worst_cost=Decimal("1"), max_output_tokens=512, timeout_seconds=route["timeout_seconds"],
        max_response_bytes=route["capacity"]["max_response_bytes"], opener=opener or controlled_opener,
    )
    dispatcher = ObservationModelDispatcher(
        role_routes={role_id: (route,) for role_id in MODEL_ROLE_IDS},
        route_clients={digest(route): client}, capacity_registry=None, observation_only=True,
        record_store=records, profile_lease=lease,
        model_grant_identity=("limited-test", 1, "limited-account", BudgetKind.MODEL),
        model_budget_store=budget, configuration_digest="c" * 64,
        clock=lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK"), clock_ready=lambda: True,
    )
    bundle = {
        "schema_id": SOURCE_SCHEMA, "account_id": "limited-account", "configuration_digest": "c" * 64,
        "knowledge_cutoff": _POINT.isoformat(),
        "entries": [{"evidence_ref": "account:summary", "kind": "ACCOUNT_SUMMARY", "status": "AVAILABLE",
                     "instrument_id": None, "value": {"positions": [], "cash": "100000"},
                     "model_input_authorized": True, "limitations": []}]
                   + [{"evidence_ref": "missing:" + kind, "kind": kind, "status": "NOT_PROVIDED",
                       "instrument_id": None, "value": None, "model_input_authorized": False,
                       "limitations": ["No authorized material was supplied for this run."]}
                      for kind in ("MARKET", "FINANCIAL", "NEWS_ANNOUNCEMENT")],
        "limitations": ["CONTROLLED source fixture"],
    }
    return SimpleNamespace(
        dispatcher=dispatcher, records=records, budget=budget, lease=lease,
        source_bundle=bundle, calls=calls, client=client, route=route,
        arguments={"dispatcher": dispatcher, "record_store": records, "profile_lease": lease,
                   "account_id": "limited-account", "configuration_digest": "c" * 64,
                   "source_bundle": bundle},
    )


def test_five_real_role_requests_persist_and_same_bundle_does_not_call_again(
    tmp_path, isolated_profile_lease_factory,
):
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory)
    result = run_limited_analysis(**case.arguments)

    assert result["state"] == "COMPLETED"
    assert result["status"] == "LIMITED_ANALYSIS"
    assert [payload["role_id"] for payload in case.calls] == list(MODEL_ROLE_IDS)
    assert [len(payload["upstream_role_outputs"]) for payload in case.calls] == list(range(5))
    assert len(case.records.list_roles(result["run_id"])) == 10
    assert case.records.get_run(result["run_id"])["intent_actions"] == []
    assert result["next_research"]["next_research_delay_seconds"] == 600
    assert result["orders_created"] == 0
    assert result["trade_eligible"] is False and result["hold_eligible"] is False

    reused = run_limited_analysis(**case.arguments)
    assert reused == result
    assert len(case.calls) == 5
    assert case.budget.state("limited-test").used_calls == 5


def test_news_permission_failure_stops_fallback_and_both_services_keep_usage(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    """A durable HTTP 401 failure must not dispatch the configured fallback."""
    from copy import deepcopy
    from aq_next.research import news_followup
    from aq_next.research.observation import ResearchObservationError
    from test_team_role_router import _Opener, _StatusOpener

    denied = _StatusOpener(401)
    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, opener=denied)
    fallback = deepcopy(case.route)
    fallback["requested_model_id"] = "model.fallback"
    fallback_transport = _Opener()
    fallback_client = BudgetedModelClient(
        store=case.budget, grant_id="limited-test",
        provider_config=LLMProviderConfig(
            provider_type="openai-compatible", base_url=fallback["endpoint_identity"],
            quick_model=fallback["requested_model_id"], deep_model=fallback["requested_model_id"],
            protocol=fallback["protocol"], deployment=fallback["deployment"],
            api_key_ref=fallback["credential_ref"], timeout=fallback["timeout_seconds"],
            max_retries=0, max_output_tokens=512, max_input_bytes=64_000,
            compatibility_profile="CONTROLLED_TEST",
        ), api_key=None,
        evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, fallback["provider_id"]),
        request_worst_cost=Decimal("1"), max_output_tokens=512, timeout_seconds=fallback["timeout_seconds"],
        max_response_bytes=fallback["capacity"]["max_response_bytes"], opener=fallback_transport,
    )
    configuration = {
        "model_account_id": "limited-account", "model_grant_id": "limited-test", "model_grant_version": 1,
        "digest": "c" * 64, "strategy_version": "CONTROLLED",
        "team_role_routes": [{"role_id": "news_announcement_analyst", "primary": case.route, "fallbacks": [fallback]}],
    }
    report = news_followup.run_news_followup(
        instrument_ids=("CN.SH.600000",), configuration=configuration, registry=None,
        route_clients={digest(case.route): case.client, digest(fallback): fallback_client},
        capacity_registry=None, clock=lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK"),
        clock_ready=lambda: True, record_store=case.records, profile_lease=case.lease,
    )
    assert report["analysis_status"] == "NOT_READY"
    assert len(denied.calls) == 1 and fallback_transport.calls == []

    assert case.budget.state("limited-test").used_calls == 1
    news_role = case.records.list_roles(report["run_id"])[0]
    usage = news_role["usage"]
    assert len(usage["routes"]) == 1
    assert usage["routes"][0]["error_code"] == "HTTP_ERROR"
    assert usage["routes"][0]["reservation_status"] == "FAILED"
    assert usage["request_ids"] == [usage["routes"][0]["attempt_id"]]
    assert usage["actual_cost_total"] is None and usage["actual_cost_status"] == "UNKNOWN"
    assert case.records.get_run(report["run_id"])["total_usage"] == usage

    # Exercise the second consumer with the same dispatcher-owned failure
    # metadata; no second transport call or fabricated zero-cost claim.
    failure = ResearchObservationError("HTTP_ERROR")
    failure.usage = usage

    def fail_role(*_args, **_kwargs):
        raise failure

    monkeypatch.setattr(case.dispatcher, "complete_role", fail_role)
    limited_report = run_limited_analysis(**case.arguments)
    output = next(row for row in case.records.list_roles(limited_report["run_id"])
                  if row["conclusion"]["phase"] == "OUTPUT")
    assert output["usage"] == usage
    # A failed analyst stops the analysis chain, but the synthesizer is still
    # attempted so this run can publish an honest ABSTAIN record; both calls
    # carry the same durable failure metadata.
    assert case.records.get_run(limited_report["run_id"])["total_usage"]["roles"] == [usage, usage]
    assert limited_report["state"] == "PARTIAL" and limited_report["orders_created"] == 0
    assert len(denied.calls) == 1 and fallback_transport.calls == []

def test_news_failed_event_retries_while_oversized_source_is_explicitly_skipped(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    """One failed event retries once; a large peer never blocks its real call."""
    from aq_next.research import news_followup
    from test_team_role_router import _StatusOpener

    large, small, unselected = "CN.SH.600000", "CN.SZ.000001", "CN.BJ.430047"
    first_batch, next_batch = "CN.SH.600001", "CN.SZ.000002"
    values = {
        symbol: {
            "schema_id": "CONTROLLED-DISCLOSURE", "status": "PRESENT", "instrument_id": symbol,
            "knowledge_cutoff": _POINT.isoformat(), "provider_contract_id": "CONTROLLED-SOURCE",
            "coverage": {"records": [{"body_text": body}], "rights": {"permitted_uses": ["REMOTE_MODEL_INPUT"]}},
            "error_code": None, "limitations": [],
        }
        for symbol, body in (
            (large, "large:" + "x" * 40_000), (small, "Small source retained in full."),
            (first_batch, "First entire body:" + "a" * 25_000),
            (next_batch, "Second entire body:" + "b" * 25_000),
        )
    }
    validated, payloads = [], []

    class FakeRegistry:
        def resolve_coverage_result(self, symbol, *_args, **_kwargs):
            return SimpleNamespace(status="PRESENT", as_dict=lambda: values[symbol])

        def validate_coverage(self, coverage, *, instrument_id, **_kwargs):
            assert coverage == values[instrument_id]["coverage"]
            validated.append(instrument_id)

    monkeypatch.setattr(news_followup, "EquityDisclosureProviderRegistry", FakeRegistry)
    fail_first = _StatusOpener(500)

    def transport(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        payloads.append(payload)
        request_input = {"messages": body["messages"], "response_format": body["response_format"]}
        assert len(news_followup._json(request_input).encode("utf-8")) < 40_000
        expected = (small, small, first_batch, next_batch)[len(payloads) - 1]
        assert [row["resolution"]["instrument_id"] for row in payload["sources"]] == [expected]
        assert payload["sources"][0]["resolution"] == values[expected]
        if len(payloads) == 1:
            return fail_first(request, timeout=timeout)
        output = {
            "findings": [{"instrument_id": expected, "summary": "Controlled source observation.",
                          "evidence_refs": [payload["sources"][0]["evidence_ref"]], "limitations": []}],
            "next_research": {"next_research_delay_seconds": 300, "reason": "Review later."},
        }
        return _Response({
            "model": body["model"], "choices": [{"message": {"content": json.dumps(output)}}],
            "usage": {"prompt_tokens": 100, "completion_tokens": 70},
        }, request.full_url)

    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, opener=transport)
    configuration = {
        "model_account_id": "limited-account", "model_grant_id": "limited-test", "model_grant_version": 1,
        "digest": "c" * 64, "strategy_version": "CONTROLLED",
        "team_role_routes": [{"role_id": "news_announcement_analyst", "primary": case.route, "fallbacks": []}],
    }
    arguments = {
        "instrument_ids": (large, small), "configuration": configuration, "registry": FakeRegistry(),
        "route_clients": {digest(case.route): case.client}, "capacity_registry": None,
        "clock": lambda: ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK"), "clock_ready": lambda: True,
        "record_store": case.records, "profile_lease": case.lease,
    }
    before = {"schema_id": news_followup.NEWS_FOLLOWUP_STATE_SCHEMA, "account_id": "limited-account",
              "configuration_digest": "c" * 64, "fingerprints": {small: "d" * 64, unselected: "e" * 64}}
    skipped = [{"instrument_id": large, "reason": "NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND"}]

    failed = news_followup.run_news_followup(**arguments, previous_state=before)
    assert set(failed["observation_state"]) == {"schema_id", "account_id", "configuration_digest", "fingerprints"}
    assert failed["analysis_status"] == "NOT_READY" and failed["model_invocation_attempted"]
    assert failed["analysis_skipped"] == skipped and failed["analyzed_instruments"] == []
    assert failed["observation_state"]["fingerprints"][small] == before["fingerprints"][small]
    assert failed["observation_state"]["fingerprints"][unselected] == before["fingerprints"][unselected]
    assert large in failed["observation_state"]["fingerprints"]
    assert before["fingerprints"] == {small: "d" * 64, unselected: "e" * 64}

    success = news_followup.run_news_followup(**arguments, previous_state=failed["observation_state"])
    assert success["analysis_status"] == "PARTIAL"
    assert success["changed_instruments"] == [small]
    assert success["analysis_skipped"] == skipped and success["analyzed_instruments"] == [small]
    assert success["observation_state"]["fingerprints"][small] != before["fingerprints"][small]
    record = case.records.list_roles(success["run_id"])[0]
    assert record["conclusion"]["analysis_skipped"] == skipped
    assert record["conclusion"]["analyzed_instruments"] == [small]

    unchanged = news_followup.run_news_followup(**arguments, previous_state=success["observation_state"])
    assert unchanged["analysis_status"] == "UNCHANGED" and unchanged["run_id"] is None
    assert unchanged["model_invocation_attempted"] is False and unchanged["analysis_skipped"] == skipped
    assert "NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND" in unchanged["limitations"]
    assert len(payloads) == 2 and case.budget.state("limited-test").used_calls == 2
    assert set(validated) == {small}
    assert all(report["trade_eligible"] is False and report["hold_eligible"] is False
               for report in (failed, success, unchanged))

    # Two sources fit individually, but the later one must remain pending
    # when their combined request exceeds the batch bound.
    batch_arguments = {**arguments, "instrument_ids": (first_batch, next_batch)}
    first = news_followup.run_news_followup(**batch_arguments, previous_state=unchanged["observation_state"])
    assert first["analysis_status"] == "PARTIAL" and first["analyzed_instruments"] == [first_batch]
    assert first["analysis_skipped"] == [{"instrument_id": next_batch, "reason": "NEWS_BATCH_INPUT_LIMIT"}]
    assert first_batch in first["observation_state"]["fingerprints"]
    assert next_batch not in first["observation_state"]["fingerprints"]

    second = news_followup.run_news_followup(**batch_arguments, previous_state=first["observation_state"])
    assert second["analysis_status"] == "LIMITED_ANALYSIS" and second["analyzed_instruments"] == [next_batch]
    assert second["analysis_skipped"] == [] and second["changed_instruments"] == [next_batch]
    third = news_followup.run_news_followup(**batch_arguments, previous_state=second["observation_state"])
    assert third["analysis_status"] == "UNCHANGED" and third["run_id"] is None
    assert third["model_invocation_attempted"] is False
    assert len(payloads) == 4 and case.budget.state("limited-test").used_calls == 4
    assert set(validated) == {small, first_batch, next_batch}


def test_market_only_uses_exact_source_schema_and_three_existing_model_routes(
    tmp_path, isolated_profile_lease_factory,
):
    import pytest
    from aq_next.research.limited_analysis import (
        LimitedAnalysisError, MARKET_ONLY_ROLES, MARKET_ONLY_SOURCE_SCHEMA, MARKET_ONLY_STRATEGY,
    )

    def opener(request, *, timeout):
        body = json.loads(request.data)
        payload = json.loads(body["messages"][1]["content"])
        case.calls.append(payload)
        role = payload["role_id"]
        output = {"summary": "A real route carried the controlled market evidence.",
                  "observations": ["Close is 10."], "concerns": [], "evidence_refs": ["E2" if role == "synthesizer" else "market:test"],
                  "limitations": ["One daily observation."], "next_research": None}
        if role == "synthesizer":
            output["decision"] = {
                "instrument_id": "CN.SZ.002023", "direction": "ABSTAIN", "confidence": 0,
                "rationale": "One daily close does not establish a signal.",
                "key_evidence": [{"ref": "E2", "claim": "The supplied daily close is 10."}],
                "invalidation": ["Additional market observations become available."], "missing_inputs": [],
            }
        return _Response({"model": body["model"], "choices": [{"message": {"content": json.dumps(output)}}],
                          "usage": {"prompt_tokens": 100, "completion_tokens": 70}}, request.full_url)

    case = make_limited_analysis_case(tmp_path, isolated_profile_lease_factory, opener=opener)
    source = case.source_bundle
    market = {"evidence_ref": "market:test", "kind": "MARKET", "status": "AVAILABLE",
              "instrument_id": "CN.SZ.002023", "value": {"close": "10"},
              "model_input_authorized": True, "limitations": []}
    market_bundle = {**source, "schema_id": MARKET_ONLY_SOURCE_SCHEMA, "entries": [source["entries"][0], market]}
    with pytest.raises(LimitedAnalysisError, match="LIMITED_ANALYSIS_SOURCE_ENTRY_INVALID"):
        run_limited_analysis(**(case.arguments | {"source_bundle": {
            **market_bundle, "entries": [*market_bundle["entries"], source["entries"][-1]],
        }}))
    with pytest.raises(LimitedAnalysisError, match="LIMITED_ANALYSIS_SOURCES_INVALID"):
        run_limited_analysis(**(case.arguments | {"source_bundle": {**market_bundle, "schema_id": SOURCE_SCHEMA}}))
    assert case.calls == []
    result = run_limited_analysis(**(case.arguments | {"source_bundle": market_bundle}))
    assert result["state"] == "COMPLETED", result["error_code"]
    assert result["strategy_version"] == MARKET_ONLY_STRATEGY
    assert result["announcement_influence"] is False and result["announcement_policy"] == "NOT_CONSUMED"
    assert [call["role_id"] for call in case.calls] == list(MARKET_ONLY_ROLES)
    assert all(call["source_bundle"] == market_bundle for call in case.calls)
    assert result["orders_created"] == 0 and result["trade_eligible"] is False and result["intents"] == []
    assert case.records.get_run(result["run_id"])["strategy_version"] == MARKET_ONLY_STRATEGY
    assert result == run_limited_analysis(**(case.arguments | {"source_bundle": market_bundle}))
    assert len(case.calls) == 3
