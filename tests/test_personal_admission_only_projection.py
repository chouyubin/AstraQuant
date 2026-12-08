"""Controlled CONFIG/7 admission parity without provider or model calls."""
from collections import Counter
from time import perf_counter

import pytest

from aq_next import paper_runtime_qualification as qualification
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
from aq_next.paper_application import PaperApplicationError
from aq_next.providers.budgeted import BudgetStore
from test_paper_v2_two_symbol_daily import original_boundary_fixture
from test_personal_research_source import personal_source
from test_personal_research_task_permit import personal_task_case, personal_task_clock


pytestmark = [
    pytest.mark.parametrize("personal_task_clock", ["2026-11-05T16:26:00+08:00"], indirect=True),
    pytest.mark.parametrize("personal_source", [{
        "mode": PERSONAL_LOCAL_RESEARCH, "local_model": True, "model_grant": True,
        "all_market": True,
    }], indirect=True),
]

_DIAGNOSTICS = ("sources", "daily_sources", "scope", "valuation")
_REQUIRED = ("configuration", "account", "clock", "routes", "consumers", "session")


def _owner(case):
    return case.resources._issued_runtime_qualification_owner()


def _observe(case, monkeypatch):
    owner = _owner(case)
    inference = owner._inference_qualification
    calls = Counter()
    diagnostic_depth = 0

    def wrap(target, method, key):
        original = getattr(target, method)

        def observed(*args, **kwargs):
            nonlocal diagnostic_depth
            if key not in _DIAGNOSTICS:
                calls[f"{key}_inside_diagnostics" if diagnostic_depth else key] += 1
                return original(*args, **kwargs)
            calls[key] += 1
            diagnostic_depth += 1
            try:
                return original(*args, **kwargs)
            finally:
                diagnostic_depth -= 1

        monkeypatch.setattr(target, method, observed)

    for target, method, key in (
        (inference, "source_dependencies", "sources"),
        (owner, "_daily_source_dependencies", "daily_sources"),
        (qualification, "_runtime_scope_dependency", "scope"),
        (qualification, "_valuation_dependency", "valuation"),
        (qualification, "_read_bound_configuration", "configuration"),
        (qualification, "_account_authority_dependency", "account"),
        (owner, "_original_clock_reading", "clock"),
        (owner, "_route_dependencies", "routes"),
        (owner, "execution_consumers_binding", "consumers"),
        (inference, "_session_dependency", "session"),
    ):
        wrap(target, method, key)
    return calls


def _compare_projection(case, monkeypatch, check, *, full, repeats=1):
    # Use the same original collector, graph and gates. Suppress only the new
    # internal projection selector to obtain pre-change behavior.
    with monkeypatch.context() as patch:
        if full:
            owner = _owner(case)
            original = owner._collect

            def original_full(**kwargs):
                assert kwargs.pop("_personal_admission_only") is True
                return original(**kwargs)

            patch.setattr(owner, "_collect", original_full)
        start = perf_counter()
        outcomes = []
        for _ in range(repeats):
            try:
                outcomes.append(check())
            except PaperApplicationError as exc:
                outcomes.append(exc.code)
        return outcomes, perf_counter() - start


def test_resume_and_current_admission_omit_diagnostics_but_full_status_keeps_them(
    personal_task_case, monkeypatch,
):
    case = personal_task_case
    app = case.app
    assert app.spec.universe_mode == "ALL_MARKET"
    assert app._runtime_qualified_capability is None
    app.control("controlled-projection-first-pause", "PAUSE")
    calls = _observe(case, monkeypatch)
    repeats = 3

    def measure(label, check):
        before = app._runtime._ledger.snapshot()
        calls.clear()
        before_result, before_s = _compare_projection(case, monkeypatch, check, full=True, repeats=repeats)
        before_calls = calls.copy()
        calls.clear()
        after_result, after_s = _compare_projection(case, monkeypatch, check, full=False, repeats=repeats)
        after_calls = calls.copy()
        assert before_result == after_result == [{
            "schema": "AQN-PERSONAL-RESEARCH-ADMISSION/1",
            "purpose": "PERSONAL_CURRENT_RESEARCH",
            "status": "ADMISSIBLE", "reason_codes": [],
            "rights_status": "UNKNOWN", "execution_authority": False,
        }] * repeats
        assert [before_calls[key] for key in _DIAGNOSTICS] == [repeats] * len(_DIAGNOSTICS)
        assert [after_calls[key] for key in _DIAGNOSTICS] == [0] * len(_DIAGNOSTICS)
        assert [before_calls[key] for key in _REQUIRED] == [after_calls[key] for key in _REQUIRED]
        assert all(after_calls[key] >= repeats for key in _REQUIRED)
        assert app._runtime._ledger.snapshot() == before
        print("CONTROLLED_PERSONAL_ADMISSION_PROJECTION", label, repeats,
              {"legacy_ms": round(before_s * 1000, 1), "admission_ms": round(after_s * 1000, 1),
               "legacy_diagnostic_calls": sum(before_calls[key] for key in _DIAGNOSTICS),
               "admission_diagnostic_calls": sum(after_calls[key] for key in _DIAGNOSTICS),
               "configuration_reads_inside_legacy_diagnostics": before_calls["configuration_inside_diagnostics"],
               "retained_checks_in_each_path": {key: after_calls[key] for key in _REQUIRED}},
              flush=True)

    measure("resume", app._assert_personal_resume_admission)
    assert app.control("controlled-projection-resume", "RESUME")["scheduler"]["plan_state"] == "ACTIVE"
    measure("current", app._assert_personal_research_admission)

    # The original aggregate readiness reader still collects those diagnostics
    # and the model inference row; no shortened full-report mode is exposed.
    calls.clear()
    full = _owner(case)._checked_dependencies(
        resources=case.resources, profile_lease=case.lease, execution_policy=app.spec.policy,
    )
    keys = {row.key for row in full}
    assert {"market.pit.source_rights", "news.source_rights", "daily.source.binding",
            "research.scope", "valuation", "model.inference"} <= keys
    assert all(calls[key] > 0 for key in _DIAGNOSTICS)

    calls.clear()
    owner = _owner(case)
    assert owner._inference_qualification._preflight(case.resources, app, case.lease, app.spec.policy)
    assert all(calls[key] > 0 for key in _DIAGNOSTICS)
    assert case.market._qualification_source_rights_issued == {}
    assert app._runtime_qualified_capability is None
    assert case.resources.model_ready is case.resources.paper_fill_ready is False


@pytest.mark.parametrize(("change", "reason"), [
    ("saved-source-revision", "PERSONAL_RESEARCH_POLICY_REVOKED"),
    ("runtime-owner-revoked", "PERSONAL_RESEARCH_POLICY_REVOKED"),
    ("model-grant-revoked", "PAPER_MODEL_GRANT_REVOKED"),
    ("stop", "PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"),
    ("intervention", "PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"),
])
def test_current_admission_keeps_original_denial_after_previously_admissible(
    personal_task_case, monkeypatch, caplog, change, reason,
):
    case = personal_task_case
    app = case.app
    app.control("controlled-projection-denial-pause", "PAUSE")
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from test_paper_start_application import _reviewed_start_payload
    from test_personal_team_run import _park_start_workers

    _park_start_workers(monkeypatch)
    reviewed = _reviewed_start_payload(case.bootstrap.read_current_account_identity())
    started = bootstrap_workbench_for(case.bootstrap).execute("start_paper_application", reviewed)
    assert started["status"] == "STARTED", started
    from aq_next.data.personal_research_policy import _record_policy_refusal

    _record_policy_refusal.cache_clear()
    check = app._assert_personal_research_admission
    assert check()["status"] == "ADMISSIBLE"

    def tagged():
        return [r.getMessage() for r in caplog.records if r.name == "aq_next.personal_admission"]

    assert not tagged()

    def reservations():
        import sqlite3
        from contextlib import closing
        uri = (app._profile_dir / "model-budget.sqlite3").as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True)) as db:
            return db.execute("SELECT count(*) FROM budget_reservations").fetchone()[0]
    before_requests = reservations()

    if change == "saved-source-revision":
        case.settings.save({
            "provider_id": "AKSHARE", "timeout": 9, "research_policy_mode": PERSONAL_LOCAL_RESEARCH,
        })
    elif change == "runtime-owner-revoked":
        _owner(case).revoke()
    elif change == "model-grant-revoked":
        BudgetStore(app._profile_dir / "model-budget.sqlite3", profile_lease=case.lease).revoke_grant(
            app.spec.model_grant_id,
        )
    elif change == "stop":
        stopped = app.control("controlled-projection-denial-stop", "STOP")
        assert stopped["scheduler"]["plan_state"] == "STOPPED"

    def parity():
        before = app._runtime._ledger.snapshot()
        a, _ = _compare_projection(case, monkeypatch, check, full=True)
        b, _ = _compare_projection(case, monkeypatch, check, full=False)
        assert a == b == [reason]
        assert app._runtime._ledger.snapshot() == before

    if change == "intervention":
        with app.intervention_scope("PAUSE", {"command_key": "controlled-projection-pending-intervention"}):
            parity()
    else:
        parity()
    assert reservations() == before_requests
    expected = {"saved-source-revision": "SOURCE_REVISION", "runtime-owner-revoked": "OWNER_REVOKED"}
    if change in expected:
        assert "personal_policy_refusal=" + expected[change] in tagged()
    assert absent_authority(case)


def absent_authority(case):
    return (
        case.app._runtime_qualified_capability is None
        and _owner(case)._inference_qualification._active_permit is None
        and case.market._qualification_source_rights_issued == {}
    )


def test_projection_selector_rejects_ambiguous_or_publication_modes(personal_task_case):
    case = personal_task_case
    args = dict(resources=case.resources, lease=case.lease, execution_policy=case.app.spec.policy)
    for mode in (
        {"_personal_admission_only": 1, "include_model_inference": False},
        {"_personal_admission_only": True, "include_model_inference": True},
    ):
        with pytest.raises(qualification.PaperRuntimeQualificationError, match="^PERSONAL_RESEARCH_PURPOSE_INVALID$"):
            _owner(case)._collect(**args, **mode)
