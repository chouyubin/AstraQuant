"""Real bounded Router/Budget/Team journals, controlled local permit callbacks.

This isolates send orchestration, not permission issuance, account readiness,
market data, or any real transport.
"""
from types import SimpleNamespace

import pytest

from aq_next import _paper_model_qualification as qualification
from aq_next.contracts import digest
from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
from aq_next.persistence.ledger import canonical
from aq_next.research.team_router import TeamRoleRouterError
from test_team_role_router import (
    _MESSAGES,
    _RESPONSE_FORMAT,
    _bounded_binding,
    _create_request,
    _install_bounded_owner,
    _make_router,
)


@pytest.mark.parametrize("mode", ["current", "revoke_after_capacity", "news_revoked"])
def test_bounded_send_composes_only_the_leading_pair_at_each_budget_boundary(
    tmp_path, isolated_profile_lease_factory, monkeypatch, mode,
):
    binding = _bounded_binding()
    route = binding["roles"][0]["primary"]
    route_hash = digest(route)
    trace, checkpoints = [], []
    state = {"revoked": False, "boundary": None}

    def saved_personal_policy(context):
        trace.append(("policy", context["phase"]))
        return None  # This test isolates the local check's invocation only.

    _, records, _budget, router, clients, openers = _make_router(
        tmp_path, binding_override=binding, qualify=False,
        personal_research_dispatch_guard=saved_personal_policy,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    owner, _ = _install_bounded_owner(binding, clients, router)
    client = clients[route_hash]
    original_bounded_pair = router._check_bounded_model_policy_then_news

    def original_independent_news():
        trace.append(("news",))
        if mode == "news_revoked" and state["boundary"] == "DISPATCHED":
            raise TeamRoleRouterError("NEWS_DISPATCH_NOT_AUTHORIZED")

    monkeypatch.setattr(router, "_check_news_dispatch", original_independent_news)
    original_policy = router._check_personal_policy

    def current(_permit):
        trace.append(("full",))
        if state["revoked"]:
            raise PaperRuntimeQualificationError("PERSONAL_RESEARCH_TASK_REVOKED")

    # Give the real private composition a prepared, test-only task context.
    # The controlled lifecycle cannot authorize anything outside this harness.
    context = SimpleNamespace(runner=SimpleNamespace(_role_router=router))
    permit = qualification._PersonalResearchTaskPermit(
        lifecycle=SimpleNamespace(_assert_personal_task_current=current),
        scope=None, task=None, evidence={}, evidence_refs=(),
        resolution=None, selections=(), automatic_permit=None, ledger_version=0,
        _token=qualification._PERSONAL_TASK_TOKEN,
    )
    object.__setattr__(permit, "_context", context)
    object.__setattr__(permit, "_binding_json", canonical(binding))
    original_capacity = type(owner).revalidate_bounded_request

    def capacity(actual, *args, **kwargs):
        assert actual is owner
        trace.append(("bounded_capacity",))
        approved = original_capacity(actual, *args, **kwargs)
        if mode == "revoke_after_capacity" and state["boundary"] == "DISPATCHED":
            state["revoked"] = True
        return approved

    monkeypatch.setattr(type(owner), "revalidate_bounded_request", capacity)
    request, preflight = _create_request(binding, records, router)
    assert preflight["routes"][0]["status"] == "BOUNDED"
    attempt_id = f"{request['request_id']}:route:0:{route_hash[:16]}"
    verify_window = client._check_new_dispatch_window

    def observe_window(deadline, guard):
        receipt = client.reservation(attempt_id)
        observed = None if receipt is None else receipt.status.value
        state["boundary"] = observed
        start = len(trace)
        try:
            return verify_window(deadline, guard)
        finally:
            checkpoints.append((observed, trace[start:]))
            state["boundary"] = None

    monkeypatch.setattr(client, "_check_new_dispatch_window", observe_window)

    def run_request():
        with permit.dispatch_guard(context):
            return router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    full = ("full",)
    policy = ("policy", "MODEL_DISPATCH")
    news = ("news",)
    bounded = ("bounded_capacity",)
    normal = [full, policy, news, bounded, full, policy]
    if mode == "current":
        completion = run_request()
        assert completion.receipt.content
        expected_stage = normal
        failure = None
    elif mode == "revoke_after_capacity":
        with pytest.raises(PaperRuntimeQualificationError, match="^PERSONAL_RESEARCH_TASK_REVOKED$"):
            run_request()
        # The final full proof still runs after a same-boundary local change.
        expected_stage = [full, policy, news, bounded, full]
        failure = "PERSONAL_RESEARCH_POLICY_REVOKED"
    else:
        with pytest.raises(TeamRoleRouterError, match="^PERSONAL_RESEARCH_TASK_REVOKED$"):
            run_request()
        expected_stage = [full, policy, news]
        failure = "PERSONAL_RESEARCH_TASK_REVOKED"

    # One original completion guard each before reserve, after reserve, and
    # after the durable mark immediately before send. No phase is reused.
    assert checkpoints == [(None, normal), ("RESERVED", normal), ("DISPATCHED", expected_stage)]
    journal, = records.list_requests(binding["run_id"])
    attempt, = journal["attempts"]
    assert attempt["start"]["attempt_id"] == attempt_id
    assert len(openers[route_hash].calls) == int(failure is None)
    assert journal["result"]["error_code"] == failure
    assert journal["result"]["status"] == ("SUCCEEDED" if failure is None else "FAILED")
    assert client.reservation(attempt_id).status.value == ("SUCCEEDED" if failure is None else "FAILED")
    assert router._check_bounded_model_policy_then_news == original_bounded_pair
    assert router._check_personal_policy is original_policy
    assert router._check_news_dispatch is original_independent_news
