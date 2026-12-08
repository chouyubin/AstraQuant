"""Exercise only Team's personal permit-call boundary; never grant or send."""
from types import SimpleNamespace

import pytest

from aq_next._paper_model_qualification import (
    _PERSONAL_TASK_TOKEN,
    _PersonalResearchTaskPermit,
)
from aq_next.data import equity_disclosures
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from aq_next.research.team import ResearchTeamRunner
from aq_next.research.team_binding import ROLE_SPEC_VERSION
from test_research_team_v2_five_roles import DONE, NOW, _binding, _evidence, _task


class _ReachedIndependentNewsCheck(Exception):
    pass


@pytest.mark.parametrize("case", ["current", "revoked", "foreign_refs"])
def test_personal_team_checks_bound_permit_once_before_independent_news(
    case, monkeypatch,
):
    evidence = _evidence(with_news=False)
    task = _task(evidence)
    binding = _binding(task, evidence)
    checks, next_boundary = [], []

    def current(permit):
        # Check the original permit/type orchestration, not the host's
        # authorization. Stop at NEWS and never expose any model transport.
        checks.append(permit)
        if case == "revoked":
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_TASK_REVOKED")

    registry = object()
    runtime_resources = SimpleNamespace(
        research_team_runner_factory=SimpleNamespace(disclosure_registry=registry),
    )
    application = object()
    scope = SimpleNamespace(
        _application_ref=lambda: application,
        _resources_ref=lambda: runtime_resources,
    )
    permit = _PersonalResearchTaskPermit(
        lifecycle=SimpleNamespace(_assert_personal_task_current=current),
        scope=scope, task=task, evidence=evidence, evidence_refs=task.evidence_refs,
        resolution=None, selections=(), automatic_permit=None, ledger_version=0,
        _token=_PERSONAL_TASK_TOKEN,
    )
    store = object()

    def fail_transport(*_args, **_kwargs):
        pytest.fail("the permit-boundary unit test must never start a model request")

    runner = ResearchTeamRunner(
        role_spec_version=ROLE_SPEC_VERSION, record_store=store,
        role_router=SimpleNamespace(
            record_store=store, preflight=fail_transport, complete_role=fail_transport,
        ),
        personal_research_context=permit,
    )

    def stop_at_news(actual_registry, actual_evidence, **kwargs):
        assert actual_registry is registry and actual_evidence is evidence
        assert kwargs["instrument_ids"] == task.instrument_ids
        next_boundary.append(kwargs["knowledge_cutoff"])
        raise _ReachedIndependentNewsCheck

    monkeypatch.setattr(equity_disclosures, "_validate_runtime_news_evidence", stop_at_news)
    refs = task.evidence_refs
    if case == "foreign_refs":
        refs += ("some-other-evidence",)
    expected = {
        "current": (_ReachedIndependentNewsCheck, ""),
        "revoked": (PaperRuntimeQualificationError, "^PERSONAL_RESEARCH_TASK_REVOKED$"),
        "foreign_refs": (PaperRuntimeQualificationError, "^PERSONAL_RESEARCH_TASK_BINDING_INVALID$"),
    }[case]
    with pytest.raises(expected[0], match=expected[1] or None):
        runner.run(task=task, evidence=evidence, evidence_refs=refs, complete=fail_transport,
                   now=NOW, completion_clock=lambda: DONE, local_projection=None, team_binding=binding)

    # One original Team entry proof and one distinct NEWS-owner entry proof.
    # A revoked/mismatched request cannot cross into the second owner.
    assert checks == {"current": [permit, permit], "revoked": [permit], "foreign_refs": []}[case]
    assert next_boundary == ([evidence["knowledge_cutoff"]] if case == "current" else [])
