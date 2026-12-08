"""Controlled model fixtures for new limited-analysis and timing consumption."""
from __future__ import annotations

import json

import pytest

import test_research_team_v2_five_roles as fixture
from aq_next.data.equity_disclosures import (
    EquityDisclosureProviderRegistry,
    REQUIRED_LOCAL_USES,
    build_runtime_news_resolution_entry,
)
from aq_next.research.team import (
    ROLE_SPEC_VERSION, RUN_LIMITED_ANALYSIS, ResearchTeamError, ResearchTeamRunner,
    required_evidence_unavailable,
)
from aq_next.research.team_records import TeamRecordStore
from aq_next.research.team_runtime import (
    PaperTeamRuntimeError, inspect_limited_team_run, verify_completed_team_run,
)


def test_required_evidence_classification_keeps_per_security_market_financial_and_news_gaps():
    import test_team_news_dispatch_guard as disclosure_fixture

    evidence, task, second = fixture._multi_instrument_inputs()
    _registry, _adapter, _repository, request, _coverage, formal = disclosure_fixture._registry_evidence(
        evidence["snapshot_hash"],
    )
    evidence["knowledge_cutoff"] = request.knowledge_cutoff
    evidence["entries"] = [row for row in evidence["entries"] if row["kind"] != "NEWS_ANNOUNCEMENT"]
    evidence["entries"].append(formal["entries"][0])  # Real source-owner validated v1 coverage.
    missing = EquityDisclosureProviderRegistry(()).resolve_coverage_result(
        second, request.knowledge_cutoff, source_clock=lambda: None,
    )
    evidence["entries"].append(build_runtime_news_resolution_entry(evidence["snapshot_hash"], missing))
    before = json.dumps(evidence, sort_keys=True)
    assert required_evidence_unavailable(evidence, task.instrument_ids, request.knowledge_cutoff) == [
        {"instrument_id": second, "kind": "NEWS_ANNOUNCEMENT"},
    ]
    assert json.dumps(evidence, sort_keys=True) == before
    financial = next(row for row in evidence["entries"]
                     if row["kind"] == "FINANCIAL" and row["instrument_id"] == fixture.INSTRUMENT)
    financial["value"]["reports"][0]["available_at"] = "2026-10-05T18:00:00+08:00"
    evidence["entries"] = [row for row in evidence["entries"]
                           if not (row["instrument_id"] == second
                                   and row["kind"] in {"RAW_PRICE", "RESEARCH_PRICE"})]
    assert required_evidence_unavailable(evidence, task.instrument_ids, request.knowledge_cutoff) == [
        {"instrument_id": fixture.INSTRUMENT, "kind": "FINANCIAL"},
        {"instrument_id": second, "kind": "MARKET"},
        {"instrument_id": second, "kind": "NEWS_ANNOUNCEMENT"},
    ]


def test_model_timing_is_persisted_and_bound_to_synthesis(tmp_path, monkeypatch, isolated_profile_lease_factory):
    original_response = fixture._response
    suggestion = {"next_research_delay_seconds": 600, "reason": "Reassess after the next market observation."}

    def response(role_id, messages, task):
        payload = json.loads(original_response(role_id, messages, task))
        if role_id == "synthesizer":
            payload["next_research"] = suggestion
        return json.dumps(payload)

    monkeypatch.setattr(fixture, "_response", response)
    runner, result, store, router = fixture._run(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    assert result.next_research == suggestion
    assert len(result.intents) == 1
    assert len(router.external_calls) == 5
    runner.finalize_run(result.run_record, "result-timing")
    run = store.get_run(result.run_record.run_id)
    assert run["next_research"] == suggestion
    binding = store.get_binding(run["run_id"])
    verified = verify_completed_team_run(
        store, task=fixture._task(fixture._evidence()), result_id="result-timing",
        team_run_id=run["run_id"], binding_hash=binding["binding_hash"],
        snapshot_hash=binding["snapshot_hash"],
        runtime_identity={key: binding[key] for key in (
            "account_id", "profile_id", "account_profile_binding_id",
        )}, intents=result.intents,
    )
    assert verified["next_research"] == suggestion


def test_invalid_model_timing_fails_without_a_research_intent(tmp_path, monkeypatch, isolated_profile_lease_factory):
    original_response = fixture._response

    def response(role_id, messages, task):
        payload = json.loads(original_response(role_id, messages, task))
        if role_id == "synthesizer":
            payload["next_research"] = {"next_research_delay_seconds": True, "reason": "too soon"}
        return json.dumps(payload)

    monkeypatch.setattr(fixture, "_response", response)
    with pytest.raises(ResearchTeamError, match="invalid next research suggestion"):
        fixture._run(tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory)
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    run = store.list_runs()[0]
    assert run["status"] == "FAILED"
    assert run["intent_actions"] == []
    assert run["result_id"] is None


def test_missing_news_is_consumed_as_limited_analysis_without_synthesis(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    evidence = fixture._evidence(with_news=False)
    registry = EquityDisclosureProviderRegistry(())
    resolution = registry.resolve_coverage_result(
        fixture.INSTRUMENT, evidence["knowledge_cutoff"], source_clock=lambda: None,
    )
    assert resolution.status == "SOURCE_NOT_CONFIGURED"
    evidence["entries"].append(build_runtime_news_resolution_entry(evidence["snapshot_hash"], resolution))
    task = fixture._task(evidence)
    binding = fixture._binding(task, evidence)
    capability = registry.issue_dispatch_capability(
        binding=binding, evidence=evidence, instrument_ids=task.instrument_ids,
        required_uses=REQUIRED_LOCAL_USES,
    )
    store = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    router = fixture.SourceRoleRouter(store)
    router.news_dispatch_capability = capability
    # Exercise the real source-owner capability with the existing journalled
    # controlled model transport; no external provider is contacted.
    monkeypatch.setattr("aq_next.research.team_router.TrustedTeamRoleRouter", fixture.SourceRoleRouter)
    runner = ResearchTeamRunner(
        role_spec_version=ROLE_SPEC_VERSION, record_store=store, role_router=router,
        news_dispatch_capability=capability,
    )
    result = runner.run(
        task=task, evidence=evidence, evidence_refs=task.evidence_refs, complete=None,
        now=fixture.NOW, completion_clock=lambda: fixture.DONE, team_binding=binding, local_projection=None,
    )
    assert result.run_record.status == RUN_LIMITED_ANALYSIS
    assert result.intents == ()
    assert result.synthesis_receipt is None
    with pytest.raises(ResearchTeamError, match="only a completed synthesis"):
        runner.finalize_run(result.run_record, "forbidden-result")
    assert router.external_calls == list(fixture.MODEL_ROLE_IDS[:-1])
    run = store.get_run(result.run_record.run_id)
    assert run["status"] == RUN_LIMITED_ANALYSIS
    assert run["intent_actions"] == [] and run["result_id"] is None
    news_role = next(row for row in store.list_roles(run["run_id"]) if row["role_id"] == "news_announcement_analyst")
    assert news_role["status"] == RUN_LIMITED_ANALYSIS
    assert news_role["limitations"]
    assert "direction" not in news_role["conclusion"]["analyses"][0]
    assert news_role["conclusion"]["analyses"][0]["execution_eligible"] is False
    assert store.get_run("unknown-run") is None
    reopened = TeamRecordStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    inspected = inspect_limited_team_run(
        reopened, team_run_id=run["run_id"], expected_task_id=task.task_id,
        expected_snapshot_hash=evidence["snapshot_hash"], task=task,
    )
    assert inspected["instrument_ids"] == task.instrument_ids
    assert inspected["execution_authority"] is False
    assert inspected["unavailable"] == [{"instrument_id": fixture.INSTRUMENT, "kind": "NEWS_ANNOUNCEMENT"}]
    with pytest.raises(PaperTeamRuntimeError, match="TEAM_LIMITED_RECORD_INVALID"):
        inspect_limited_team_run(reopened, team_run_id=run["run_id"], expected_task_id="another-task")
    with pytest.raises(PaperTeamRuntimeError, match="TEAM_LIMITED_RECORD_INVALID"):
        inspect_limited_team_run(
            reopened, team_run_id=run["run_id"], expected_task_id=task.task_id,
            expected_snapshot_hash="b" * 64,
        )
