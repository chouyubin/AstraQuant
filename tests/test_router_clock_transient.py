from __future__ import annotations

import pytest

from aq_next import paper_runtime_resources as resources
from aq_next.persistence.ledger import ClockReading
from aq_next.research.team_router import TeamRoleRouterError
from test_team_role_router import (
    _MESSAGES,
    _POINT,
    _RESPONSE_FORMAT,
    _create_request,
    _make_router,
)


class _StatusClock:
    """Duck-typed clock exposing the same status()/reading pair WindowsNtpClock does."""

    def __init__(self, statuses, *, reading=None):
        self.statuses = list(statuses)
        self.calls = 0
        self._reading = reading or ClockReading(_POINT, _POINT, "CONTROLLED_TEST_CLOCK")

    def status(self):
        self.calls += 1
        if len(self.statuses) > 1:
            return self.statuses.pop(0)
        return self.statuses[0]

    def __call__(self):
        return self._reading

    def reset(self, statuses):
        self.statuses = list(statuses)
        self.calls = 0


def _refreshing():
    return {"trusted": False, "provider": "ntp", "code": "PAPER_TRUSTED_CLOCK_REFRESHING"}


def _realigning():
    return {"trusted": False, "provider": "ntp", "code": "PAPER_TRUSTED_CLOCK_REALIGNING"}


def _trusted():
    return {"trusted": True, "provider": "ntp", "code": None}


def _stale():
    return {"trusted": False, "provider": "ntp", "code": "PAPER_TRUSTED_CLOCK_STALE"}


def _record_sleeps(monkeypatch):
    delays = []
    monkeypatch.setattr(resources.time, "sleep", delays.append)
    return delays


def _router_ready_router(tmp_path, clock, isolated_profile_lease_factory):
    binding, records, budget, router, _clients, openers = _make_router(
        tmp_path, isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    router._clock_ready = resources._trusted_clock_ready_reader(
        clock, trusted_clock_ready=True,
    )
    return binding, records, budget, router, openers


def test_a_refresh_window_is_waited_out_and_the_role_request_completes(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    delays = _record_sleeps(monkeypatch)
    clock = _StatusClock([_refreshing(), _trusted()])
    reader = resources._trusted_clock_ready_reader(clock, trusted_clock_ready=True)

    assert reader() is True
    assert clock.calls == 2
    assert delays == [resources._TRUSTED_CLOCK_READY_DELAY_SECONDS]

    binding, records, budget, router, openers = _router_ready_router(
        tmp_path, _StatusClock([_trusted()]), isolated_profile_lease_factory,
    )
    flaky = _StatusClock([_trusted()])
    router._clock_ready = resources._trusted_clock_ready_reader(flaky, trusted_clock_ready=True)
    request, _ = _create_request(binding, records, router)
    # The window opens exactly when the dispatch path takes its next clock reading.
    flaky.reset([_refreshing(), _trusted()])

    result = router.complete_role(
        "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
    )

    assert flaky.calls >= 2
    entry = records.list_requests(binding["run_id"])[0]
    assert len(entry["attempts"]) == 1
    assert entry["attempts"][0]["result"]["status"] == "SUCCEEDED"
    assert result.logical_request_id == request["request_id"]
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 1
    assert sum(len(opener.calls) for opener in openers.values()) == 1


def test_received_response_uses_the_original_route_deadline(
    tmp_path, *, isolated_profile_lease_factory,
):
    from time import monotonic

    clock = _StatusClock([_trusted()])
    binding, records, budget, router, openers = _router_ready_router(
        tmp_path, clock, isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)
    calls = []

    def completed_reading(deadline):
        assert sum(len(opener.calls) for opener in openers.values()) == 1
        calls.append(deadline)
        return clock()

    router._record_model_response_clock = completed_reading
    started = monotonic()
    result = router.complete_role(
        "market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT,
    )

    timeout = binding["roles"][0]["primary"]["timeout_seconds"]
    assert len(calls) == 1 and started + timeout <= calls[0] <= monotonic() + timeout
    assert result.receipt.output_tokens > 0
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 1
    assert records.list_requests(binding["run_id"])[0]["result"]["status"] == "SUCCEEDED"


def test_response_recording_clock_requires_an_enabled_windows_owner():
    windows_owner = resources.WindowsNtpClock.__new__(resources.WindowsNtpClock)
    assert resources._trusted_model_response_clock(windows_owner, trusted_clock_ready=False) is None
    assert resources._trusted_clock_ready_reader(windows_owner, trusted_clock_ready=False)() is False
    assert resources._trusted_model_response_clock(
        resources.LocalBoundedClock(), trusted_clock_ready=True,
    ) is None
    assert resources._trusted_model_response_clock(
        windows_owner, trusted_clock_ready=True,
    ) == windows_owner.record_model_response_reading


@pytest.mark.parametrize(("clock_error", "router_error"), [
    ("REQUEST_TIMEOUT_BUDGET_EXHAUSTED", "REQUEST_TIMEOUT_BUDGET_EXHAUSTED"),
    ("PAPER_TRUSTED_CLOCK_STALE", "TRUSTED_CLOCK_NOT_READY"),
    ("PAPER_TRUSTED_CLOCK_ROLLBACK", "TRUSTED_CLOCK_NOT_READY"),
])
def test_response_recording_preserves_clock_failure_and_paid_receipt(
    tmp_path, clock_error, router_error, *, isolated_profile_lease_factory,
):
    clock = _StatusClock([_trusted()])
    binding, records, budget, router, openers = _router_ready_router(
        tmp_path, clock, isolated_profile_lease_factory,
    )
    request, _ = _create_request(binding, records, router)

    def completed_reading(_deadline):
        raise resources.PaperRuntimeResourceError(clock_error)

    router._record_model_response_clock = completed_reading
    with pytest.raises(TeamRoleRouterError, match=router_error) as error:
        router.complete_role("market_analyst", request["request_id"], _MESSAGES, _RESPONSE_FORMAT)
    assert error.value.code == router_error and error.value.__cause__.code == clock_error
    assert sum(len(opener.calls) for opener in openers.values()) == 1
    entry = records.list_requests(binding["run_id"])[0]
    assert entry["result"] is None and entry["attempts"][0]["result"] is None
    attempt_id = entry["attempts"][0]["start"]["attempt_id"]
    assert budget.reservation(binding["usage_grant"]["grant_id"], attempt_id).status.value == "SUCCEEDED"


def test_a_persistent_refresh_still_fails_after_the_bounded_attempts(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    delays = _record_sleeps(monkeypatch)
    clock = _StatusClock([_refreshing()])
    reader = resources._trusted_clock_ready_reader(clock, trusted_clock_ready=True)

    assert reader() is False
    assert clock.calls == resources._TRUSTED_CLOCK_READY_ATTEMPTS
    assert delays == [resources._TRUSTED_CLOCK_READY_DELAY_SECONDS] * (
        resources._TRUSTED_CLOCK_READY_ATTEMPTS - 1
    )

    binding, records, budget, router, openers = _router_ready_router(
        tmp_path, _StatusClock([_refreshing()]), isolated_profile_lease_factory,
    )
    with pytest.raises(TeamRoleRouterError, match="TRUSTED_CLOCK_NOT_READY"):
        _create_request(binding, records, router)

    assert records.list_requests(binding["run_id"]) == ()
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_a_realigning_sample_is_also_treated_as_transient(monkeypatch):
    delays = _record_sleeps(monkeypatch)
    clock = _StatusClock([_realigning(), _trusted()])
    reader = resources._trusted_clock_ready_reader(clock, trusted_clock_ready=True)

    assert reader() is True
    assert clock.calls == 2
    assert delays == [resources._TRUSTED_CLOCK_READY_DELAY_SECONDS]


def test_a_stale_sample_fails_immediately_without_retrying(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    delays = _record_sleeps(monkeypatch)
    clock = _StatusClock([_stale(), _trusted()])
    reader = resources._trusted_clock_ready_reader(clock, trusted_clock_ready=True)

    assert reader() is False
    assert clock.calls == 1
    assert delays == []

    stale_clock = _StatusClock([_stale(), _trusted()])
    binding, records, budget, router, openers = _router_ready_router(
        tmp_path, stale_clock, isolated_profile_lease_factory,
    )
    with pytest.raises(TeamRoleRouterError, match="TRUSTED_CLOCK_NOT_READY"):
        _create_request(binding, records, router)

    # One status read only: the stale sample is never re-polled.
    assert stale_clock.calls == 1
    assert records.list_requests(binding["run_id"]) == ()
    assert budget.state(binding["usage_grant"]["grant_id"]).used_calls == 0
    assert all(not opener.calls for opener in openers.values())


def test_a_disabled_trusted_clock_fails_immediately_without_a_status_read(monkeypatch):
    delays = _record_sleeps(monkeypatch)
    clock = _StatusClock([_refreshing(), _trusted()])
    reader = resources._trusted_clock_ready_reader(clock, trusted_clock_ready=False)

    assert reader() is False
    assert clock.calls == 0
    assert delays == []


def test_a_status_probe_that_raises_is_not_retried(monkeypatch):
    delays = _record_sleeps(monkeypatch)
    calls = []

    class _FailingClock:
        def status(self):
            calls.append(1)
            raise RuntimeError("probe unavailable")

    reader = resources._trusted_clock_ready_reader(_FailingClock(), trusted_clock_ready=True)

    assert reader() is False
    assert len(calls) == 1
    assert delays == []
