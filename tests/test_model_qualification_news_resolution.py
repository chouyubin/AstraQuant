"""Controlled regressions for qualification's source-owned NEWS v2 validation.

These exercise task evidence admission only. They do not issue a qualification,
dispatch a model, or create a Paper research/transaction result.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from types import SimpleNamespace

import pytest

import test_paper_team_runtime_v2 as runtime_fixtures
import test_runtime_qualified_news_v1 as news_fixtures
from test_paper_team_runtime_v2 import _isolated_test_lease  # noqa: F401
from test_team_news_dispatch_guard import _revoke_remote_input

from aq_next import paper_runtime_resources
from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
from aq_next.data.snapshots import SourceOrigin
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError


class _ControlledOwner:
    pass


class _ControlledResources:
    pass


@pytest.fixture
def qualification_inputs(tmp_path, request, monkeypatch):
    context = runtime_fixtures._build_runtime(tmp_path, runtime_fixtures._UNUSED_MODEL_URL)
    scenario = getattr(request, "param", False)
    missing = scenario is True
    resolved = news_fixtures._qualified_registry(context["clock"], empty=missing)
    registry, repository = (resolved, None) if missing else (resolved[0], resolved[2])
    opener = news_fixtures._RuntimeRoleOpener()
    factory, _route, _client = news_fixtures._install_real_factory(context, registry, opener)
    runtime = context["runtime"]
    # The content is controlled fixture data, imported through the original
    # SnapshotStore issuance path to exercise the actual immutable-source check.
    snapshot = runtime.import_snapshot(
        news_fixtures._one_security_snapshot_bytes(), cutoff=news_fixtures._CUTOFF,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    clock = context["clock"]
    monkeypatch.setattr(paper_runtime_resources, "WindowsNtpClock", type(clock))
    monkeypatch.setattr(clock, "provider_id", clock.commit_reading().origin, raising=False)
    task, evidence, refs = runtime.prepare_qualification_probe_inputs(
        snapshot, task_id="controlled-qualification-news-v2",
        symbols=(news_fixtures._INSTRUMENT,),
        expires_at=datetime.fromisoformat(runtime_fixtures._TASK_EXPIRY), include_formal_news=True,
    )
    resources = _ControlledResources()
    resources.ledger_clock = context["clock"]
    resources.research_team_runner_factory = factory
    owner = _ControlledOwner()
    lifecycle = _InferenceQualificationLifecycle(owner, resources, context["profile"])
    before_ledger = context["ledger"].snapshot()
    inputs = SimpleNamespace(
        lifecycle=lifecycle, resources=resources, runtime=runtime, snapshot=snapshot,
        task=task, evidence=evidence, refs=refs, registry=registry, repository=repository,
        opener=opener, store=context["store"], budget=context["budget_store"], lease=context["lease"],
    )
    try:
        yield inputs
        if scenario != "formal_roles":
            assert opener.calls == []
            assert context["budget_store"].state("runtime-model@1").used_calls == 0
            assert context["store"].list_runs() == ()
            assert context["store"].list_bindings() == ()
        assert context["ledger"].snapshot() == before_ledger
        assert lifecycle._receipt is None
        assert lifecycle._active_permit is None
    finally:
        context["lease"].close()


def _validate(inputs):
    return inputs.lifecycle._validate_task_evidence(
        inputs.resources, inputs.runtime, inputs.snapshot, inputs.task, inputs.evidence, inputs.refs,
    )


def _news_entry(inputs):
    return next(row for row in inputs.evidence["entries"] if row["kind"] == "NEWS_ANNOUNCEMENT")


def test_qualification_accepts_source_qualified_v2_no_event(qualification_inputs):
    entry = _news_entry(qualification_inputs)
    assert entry["value"]["schema_id"] == "AQN-RUNTIME-NEWS-EVIDENCE/2"
    assert entry["value"]["resolution"]["status"] == "NO_EVENT"
    assert entry["value"]["resolution"]["coverage"] is not None
    assert tuple(qualification_inputs.task.evidence_refs) == qualification_inputs.refs
    assert entry["evidence_ref"] in qualification_inputs.refs
    assert _validate(qualification_inputs) is None


@pytest.mark.parametrize("qualification_inputs", ["formal_roles"], indirect=True)
def test_news_strategy_retains_five_role_formal_receipt(qualification_inputs):
    from aq_next.research.team_binding import MODEL_ROLE_IDS

    case = qualification_inputs
    _validate(case)
    context, binding, _identity, now, clock, _readings = case.runtime._prepare_team_v2_context(
        case.task, case.evidence, case.refs,
    )
    result = context.runner.run(
        task=case.task, evidence=case.evidence, evidence_refs=case.refs,
        complete=None, now=now, completion_clock=clock,
        local_projection=case.runtime._team_v2_reference_projection, team_binding=binding,
    )
    final_id = "model-qualification-" + case.task.task_id
    context.runner.finalize_run(result.run_record, final_id)
    assert tuple(row[2] for row in case.opener.calls) == MODEL_ROLE_IDS
    assert case.lifecycle._validate_run_receipt(
        store=case.store, task=case.task, binding=binding, final_id=final_id,
        usage_store=case.budget, usage_grant_id="runtime-model@1", profile_lease=case.lease,
    )


def test_qualification_rejects_reference_missing_from_frozen_task(qualification_inputs):
    inputs = qualification_inputs
    inputs.refs = inputs.refs + ("controlled-unbound-reference",)
    with pytest.raises(PaperRuntimeQualificationError, match="PAPER_INFERENCE_PROBE_TASK_EVIDENCE_BINDING_INVALID"):
        _validate(inputs)


@pytest.mark.parametrize("qualification_inputs", [True], indirect=True)
def test_qualification_rejects_v2_explicit_missing(qualification_inputs):
    entry = _news_entry(qualification_inputs)
    assert entry["value"]["resolution"]["status"] == "SOURCE_NOT_CONFIGURED"
    with pytest.raises(PaperRuntimeQualificationError, match="PAPER_INFERENCE_PROBE_NEWS_COVERAGE_NOT_READY"):
        _validate(qualification_inputs)


def test_qualification_revalidates_v2_source_reference(qualification_inputs):
    inputs = qualification_inputs
    _news_entry(inputs)["evidence_ref"] += ":tampered"
    # Keep the outer task references consistent, so only source-owned NEWS
    # digest/reference validation can reject the changed binding.
    inputs.refs = tuple(row["evidence_ref"] for row in inputs.evidence["entries"])
    inputs.task = replace(inputs.task, evidence_refs=inputs.refs, decision_schema_version=2)
    with pytest.raises(PaperRuntimeQualificationError, match="NEWS_EVIDENCE_REF_INVALID"):
        _validate(inputs)


def test_qualification_revalidates_v2_current_source_rights(qualification_inputs):
    inputs = qualification_inputs
    _contract, request = inputs.registry.resolve_request(
        news_fixtures._INSTRUMENT, news_fixtures._CUTOFF.isoformat(),
    )
    _revoke_remote_input(inputs.repository, request)
    with pytest.raises(PaperRuntimeQualificationError, match="RIGHTS_EVIDENCE_MISMATCH"):
        _validate(inputs)
