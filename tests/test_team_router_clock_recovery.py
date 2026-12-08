from __future__ import annotations

from datetime import timedelta

import pytest

from aq_next.persistence.ledger import ClockReading
from aq_next.research.team_router import TeamRoleRouterError
from aq_next.research import team_router as router_module
from test_team_role_router import (
    _MESSAGES,
    _POINT,
    _RESPONSE_FORMAT,
    _create_request,
    _make_router,
)


def test_clock_unavailable_durable_failure_cannot_authorize_fallback_after_recovery(
    tmp_path, *, isolated_profile_lease_factory
):
    binding, records, budget, router, clients, openers = _make_router(
        tmp_path, fallback=True,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    readiness = {"ready": True}
    clock_loss = {"injected": False}
    router._clock_ready = lambda: readiness["ready"]
    request, _ = _create_request(binding, records, router)
    primary_digest = router._routes_by_role["market_analyst"][0]
    primary_digest = router_module.digest(primary_digest)
    fallback_digest = router_module.digest(router._routes_by_role["market_analyst"][1])
    original_reserve = budget.reserve

    def reserve_then_lose_clock(*args, **kwargs):
        reservation = original_reserve(*args, **kwargs)
        if not clock_loss["injected"]:
            readiness["ready"] = False
            clock_loss["injected"] = True
        return reservation

    budget.reserve = reserve_then_lose_clock
    with pytest.raises(TeamRoleRouterError, match="TRUSTED_CLOCK_NOT_READY"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    entry = records.list_requests(binding["run_id"])[0]
    assert len(entry["attempts"]) == 1
    start = entry["attempts"][0]["start"]
    reservation = clients[start["route_digest"]].reservation(start["attempt_id"])
    assert entry["attempts"][0]["result"] is None
    assert entry["result"] is None
    assert reservation.status.value == "FAILED"
    assert reservation.error_code == "TRUSTED_CLOCK_NOT_READY"
    assert openers[primary_digest].calls == []
    assert openers[fallback_digest].calls == []
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 1

    readiness["ready"] = True
    recovered_error = None
    try:
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    except TeamRoleRouterError as exc:
        recovered_error = exc.code

    entry = records.list_requests(binding["run_id"])[0]
    assert recovered_error == "TRUSTED_CLOCK_NOT_READY"
    assert len(entry["attempts"]) == 1
    assert entry["attempts"][0]["result"]["error_code"] == "TRUSTED_CLOCK_NOT_READY"
    assert entry["result"]["status"] == "FAILED"
    assert entry["result"]["selected_attempt_id"] is None
    assert openers[primary_digest].calls == []
    assert openers[fallback_digest].calls == []
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 1


def test_router_rejects_clock_rollback_between_preflight_and_dispatch(
    tmp_path, *, isolated_profile_lease_factory
):
    state = {"reading": ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")}
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, fallback=True, clock_function=lambda: state["reading"],
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    state["reading"] = ClockReading(
        _POINT - timedelta(seconds=1), _POINT - timedelta(seconds=1), "CONTROLLED_TEST_CLOCK",
    )

    with pytest.raises(TeamRoleRouterError, match="TRUSTED_CLOCK_READING_ROLLBACK"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    entry = records.list_requests(binding["run_id"])[0]
    assert entry["attempts"] == ()
    assert entry["result"] is None
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_router_defends_against_malformed_clock_interval_from_injected_reader(
    tmp_path, *, isolated_profile_lease_factory
):
    state = {"reading": ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")}
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, fallback=True, clock_function=lambda: state["reading"],
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    malformed = object.__new__(ClockReading)
    object.__setattr__(malformed, "lower", _POINT + timedelta(seconds=1))
    object.__setattr__(malformed, "upper", _POINT)
    object.__setattr__(malformed, "origin", "CONTROLLED_TEST_CLOCK")
    state["reading"] = malformed

    with pytest.raises(TeamRoleRouterError, match="TRUSTED_CLOCK_READING_INVALID"):
        router.preflight("market_analyst", "malformed-clock-reading", _MESSAGES, _RESPONSE_FORMAT)

    assert records.list_requests(binding["run_id"]) == ()
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_route_timeout_covers_gap_before_budgeted_method_entry(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    binding, records, budget, router, clients, openers = _make_router(
        tmp_path, fallback=True, timeout=10,
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    primary_digest = router_module.digest(router._routes_by_role["market_analyst"][0])
    fallback_digest = router_module.digest(router._routes_by_role["market_analyst"][1])
    # Router starts one absolute timeout before semaphore acquisition, then
    # BudgetedModelClient begins later. The guard's fifth Router clock sample
    # simulates an OS scheduling pause before entering the client.
    ticks = iter((100.0, 100.0, 100.0, 100.0, 111.0))
    monkeypatch.setattr(router_module, "monotonic", lambda: next(ticks, 111.0))

    with pytest.raises(TeamRoleRouterError, match="REQUEST_TIMEOUT_BUDGET_EXHAUSTED"):
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)

    entry = records.list_requests(binding["run_id"])[0]
    assert len(entry["attempts"]) == 1
    start = entry["attempts"][0]["start"]
    reservation = clients[start["route_digest"]].reservation(start["attempt_id"])
    assert entry["attempts"][0]["result"]["error_code"] == "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"
    assert entry["result"]["status"] == "FAILED"
    assert reservation is None
    assert openers[primary_digest].calls == []
    assert openers[fallback_digest].calls == []
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0
