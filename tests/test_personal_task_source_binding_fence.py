"""One controlled static D041 request fence under genuine persisted task owners.

The Scheduler creates a durable test task, but this is not a live-slot or
acquisition proof. No data/model transport, usage reservation or order occurs.
"""
from copy import deepcopy
from dataclasses import replace
from sys import getprofile, setprofile
from time import perf_counter

import pytest

from aq_next import daily_scope_source
from aq_next.data import paper_daily_source_rights as rights, personal_research_source
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
from aq_next.paper_runtime_resources import PaperRuntimeResources
from test_daily_scope_adoption import _source, _subject
from test_daily_scope_task import _due_tick, _request
from test_paper_v2_two_symbol_daily import original_boundary_fixture
from test_personal_research_source import _issue, personal_source
from test_personal_research_task_permit import personal_task_case, personal_task_clock


pytestmark = [
    pytest.mark.parametrize("personal_task_clock", ["2026-11-04T16:26:00+08:00"], indirect=True),
    pytest.mark.parametrize("personal_source", [{
        "mode": PERSONAL_LOCAL_RESEARCH, "local_model": True, "model_grant": True,
        "symbols": ["600000.SH", "000001.SZ"],
    }], indirect=True),
]


@pytest.fixture
def case_with_task(personal_task_case):
    case = personal_task_case
    app = case.app
    app.control("controlled-fence-pause", "PAUSE")
    app.control("controlled-fence-resume", "RESUME")
    root_right = _issue(case)
    published = app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, case.resources), include_universe=False,
    )
    assert published["status"] == "PUBLISHED_PENDING_EXECUTION_QUALIFICATION"
    assert case.market._qualification_source_rights_issued[id(root_right)][0] is root_right
    # This existing unit-test Scheduler input creates the real sealed record.
    # It never replaces the original advancing process clock. Task data
    # verification itself is read-only, not live callback/source admission.
    task = _request(app._scheduler, _due_tick(app._scheduler))
    assert task.daily_scope_binding_json
    return case, task, root_right


def _view(case, task):
    return daily_scope_source.daily_scope_source_view(
        owner=case.market, resources=case.resources, application=case.app, task=task,
    )


def _request_for(case, view):
    scope = PaperRuntimeResources.model_qualification_probe_scope(
        case.resources, application=case.app, profile_lease=case.lease,
        execution_policy=view.spec.policy, daily_scope_task=view.task,
    )
    request, selected = case.market._qualification_rights_binding(**{
        **case.inputs,
        "execution_policy": view.spec.policy,
        "configuration_digest": scope.configuration_digest,
        "resource_binding_digest": scope.resource_binding_digest,
        "qualified_scope_digest": scope.qualified_scope_digest,
        "symbols": scope.symbols,
    })
    return {**request, "symbols": selected}


def test_same_fence_static_request_uses_three_original_task_owner_checks(case_with_task):
    case, task, root = case_with_task
    issued = dict(case.market._qualification_source_rights_issued)
    ledger = case.app._runtime._ledger.snapshot()
    head = case.app._scheduler._read_verified()["head"]
    with _view(case, task) as view:
        request = _request_for(case, view)
        assert request["daily_source_binding"]["daily_read_purpose"] == "RESEARCH_TASK"
        counted_func = daily_scope_source._root_owners.__code__
        checks = 0
        previous = getprofile()

        def count(frame, event, arg):
            nonlocal checks
            if event == "call" and frame.f_code is counted_func:
                checks += 1
            if previous is not None:
                previous(frame, event, arg)

        before = rights._request_digest(request)
        start = perf_counter()
        setprofile(count)
        try:
            verified = rights._verify_request(case.market, request, personal=True)
        finally:
            setprofile(previous)
        elapsed = perf_counter() - start
        print("CONTROLLED_D041_STATIC_FENCE",
              {"original_task_owner_checks": checks, "instrumented_ms": round(elapsed * 1000, 1)},
              flush=True)
        assert checks == 3
        assert verified == request["daily_source_binding"]
        assert rights._request_digest(request) == before
    assert case.market.revalidate_qualification_source_rights(root, **case.inputs) is root
    assert case.app._runtime._ledger.snapshot() == ledger
    assert case.app._scheduler._read_verified()["head"] == head
    assert case.market._qualification_source_rights_issued == issued
    assert case.app._runtime_qualified_capability is None


def test_task_closing_fence_refuses_changes_after_initial_admission(
    case_with_task, monkeypatch, tmp_path, isolated_profile_lease_factory,
):
    case, task, root_right = case_with_task
    other = tmp_path / "foreign-profile"
    other.mkdir()
    other_lease = isolated_profile_lease_factory(other)
    market, app = case.market, case.app
    original = personal_research_source._validate_personal_source_metadata
    ledger = app._runtime._ledger
    scheduler = app._scheduler
    expected = {
        "foreign_view": {"PAPER_DAILY_SOURCE_BINDING_STALE"},
        "task": {"DAILY_SCOPE_TASK_MISSING"},
        "foreign_lease": {"PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"},
        "book": {"DAILY_SCOPE_RESEARCH_READ_CHANGED", "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"},
        "head": {"DAILY_SCOPE_RESEARCH_READ_CHANGED", "PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"},
        "revocation": {"PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"},
        "saved_revision": {"CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"},
    }

    # The underlying owners legitimately change on the isolated fixture. Open
    # a fresh read view for each mutation, never reuse one validated read.
    for change, reasons in expected.items():
        mutations = []
        with pytest.raises(Exception) as rejected:
            with _view(case, task) as view, monkeypatch.context() as patch:
                request = _request_for(case, view)
                before_book = ledger.snapshot()["version"]
                before_head = scheduler._read_verified()["head"]

                def change_after_initial_check(owner, actual_request, **kwargs):
                    original(owner, actual_request, **kwargs)
                    assert owner is market and actual_request is request
                    mutations.append(change)
                    if change == "foreign_view":
                        # Same spec/book/head, different exact selected view.
                        patch.setattr(daily_scope_source._SELECTIONS, "entry", (owner, replace(view)))
                    elif change == "task":
                        foreign = replace(view, task=replace(task, task_key="controlled-unregistered-task"))
                        patch.setattr(daily_scope_source._SELECTIONS, "entry", (owner, foreign))
                    elif change == "foreign_lease":
                        patch.setattr(app, "_profile_lease", other_lease)
                    elif change == "book":
                        app._runtime.pause(
                            "controlled-static-fence-book", cancel_pending=False,
                            cancellation_owner=app._paper_order_cancellation_owner,
                        )
                        assert ledger.snapshot()["version"] > before_book
                        assert scheduler._read_verified()["head"] == before_head
                    elif change == "head":
                        scheduler.control("controlled-static-fence-head", "PAUSE")
                        assert scheduler._read_verified()["head"] != before_head
                        assert ledger.snapshot()["version"] == before_book
                    elif change == "revocation":
                        before_generation = market._qualification_source_rights_generation
                        market.revoke_qualification_source_rights(root_right)
                        assert market._qualification_source_rights_generation == before_generation + 1
                    else:
                        # A same-value saved revision is still a new binding.
                        case.settings.save({
                            "provider_id": "AKSHARE", "timeout": 7,
                            "research_policy_mode": PERSONAL_LOCAL_RESEARCH,
                        })

                patch.setattr(personal_research_source, "_validate_personal_source_metadata", change_after_initial_check)
                rights._verify_request(market, request, personal=True)
                pytest.fail("the verifier returned without a fresh closing refusal")
        assert mutations == [change], "the mutation must land after initial verification"
        actual = getattr(rejected.value, "code", None)
        print("CONTROLLED_D041_CLOSING_REFUSAL", change, actual, flush=True)
        assert actual in reasons, change
        assert daily_scope_source.current_daily_scope_source_view(market) is None


def test_personal_task_cannot_turn_a_described_source_or_other_contract_into_permission(case_with_task):
    case, task, _right = case_with_task
    before = dict(case.market._qualification_source_rights_issued)
    with _view(case, task) as view:
        request = _request_for(case, view)
        for field, value in (
            ("daily_task_key", "caller-task"), ("daily_book_version", -1),
            ("daily_scheduler_head", ["caller-head"]), ("decision_id", "CALLER"),
        ):
            forged = deepcopy(request)
            forged["daily_source_binding"][field] = value
            code = "PERSONAL_RESEARCH_POLICY_UNAVAILABLE" if field == "decision_id" else "PAPER_DAILY_SOURCE_BINDING_STALE"
            with pytest.raises(PaperMarketDataError, match=f"^{code}$"):
                rights._verify_request(case.market, forged, personal=True)
    # The builder's AKShare identity alone is insufficient. The selected,
    # digest-checked policy must include the Tencent contract specifically.
    from aq_next.data.akshare_free_market_data import AKSHARE_EASTMONEY_DAILY_CONTRACT_ID

    with pytest.raises(PaperMarketDataError, match="^PERSONAL_RESEARCH_SOURCE_CONTRACT_UNSUPPORTED$"):
        personal_research_source._require_personal_tencent_contract((AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,))
    assert case.market._qualification_source_rights_issued == before
