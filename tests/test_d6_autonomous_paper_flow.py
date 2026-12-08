"""Narrow D6 regressions for the existing autonomous Paper path.

These tests cover owner-interface dispatch only. They do not issue research
decisions, mutate a Ledger, or stand in for D6 real-history/model evidence.
"""

from contextlib import nullcontext
import hashlib
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.paper_application import (
    ApplicationRuntime,
    PaperApplication,
    PaperApplicationError,
    PAPER_PARTIAL_FILL,
    _ScheduledResearchRunner,
)
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.ledger import canonical
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.team_binding import MODEL_ROLE_IDS


def _runner(*, runtime, resolver):
    runner = object.__new__(_ScheduledResearchRunner)
    runner._runtime = runtime
    runner._event_resolver = resolver
    return runner


def test_initial_partial_order_fill_uses_partial_snapshot_owner():
    ledger_snapshot = {
        "version": 7,
        "orders": {"order-7": {"order_id": "order-7"}},
    }
    expected_event = {"kind": "PARTIAL_EVENT", "order_id": "order-7"}

    class Resolver:
        def __init__(self):
            self.partial_call = None
            self.full_calls = 0

        def resolve_partial_order(self, snapshot, order_id):
            self.partial_call = (snapshot, order_id)
            return expected_event

        def resolve_order(self, _order):
            self.full_calls += 1
            raise AssertionError("partial orders must not use resolve_order")

    resolver = Resolver()
    runtime = SimpleNamespace(read_ledger=lambda: ledger_snapshot)
    runner = _runner(runtime=runtime, resolver=resolver)
    order = {
        "order_id": "order-7",
        "terms": {"fill_policy_id": PAPER_PARTIAL_FILL},
    }

    result = runner._resolve_accepted_order_event("order-7", order)

    assert result == expected_event
    assert resolver.partial_call == (ledger_snapshot, "order-7")
    assert resolver.full_calls == 0


def test_initial_nonpartial_order_keeps_original_resolver_call():
    expected_event = {"kind": "EVENT", "order_id": "order-8"}
    order = {"order_id": "order-8", "terms": {"fill_policy_id": None}}

    class Resolver:
        def __init__(self):
            self.orders = []

        def resolve_order(self, current_order):
            self.orders.append(current_order)
            return expected_event

        def resolve_partial_order(self, *_args):
            raise AssertionError("nonpartial orders must keep resolve_order")

    resolver = Resolver()
    runner = _runner(
        runtime=SimpleNamespace(read_ledger=lambda: {}), resolver=resolver,
    )

    result = runner._resolve_accepted_order_event("order-8", order)

    assert result == expected_event
    assert resolver.orders == [order]


def _observation_report(*, command_key="observation-1"):
    return {
        "schema": "AQN-PAPER-RESEARCH-OBSERVATION/1",
        "state": "COMPLETED",
        "command_key": command_key,
        "task_id": "task-1",
        "run_id": "run-1",
        "input": {"display_only": True, "paper_data_eligible": False},
        "role_views": [
            {
                "role_id": role_id,
                "status": "COMPLETED",
                "conclusion": f"observation from {role_id}",
            }
            for role_id in MODEL_ROLE_IDS
        ],
        "paper_data_eligible": False,
        "broker_capability": False,
        "live_capability": False,
        "execution_evidence": False,
        "orders_created": False,
        "readiness_promoted": False,
    }


def _observation_app(
    *, report=None, ledger_orders=None, plan_state="PAUSED", task_statuses=(),
    active_dispatches=0, dispatch_claimed=False, pump_active=0,
):
    app = object.__new__(PaperApplication)
    profile_lease = object.__new__(ProfileLease)
    policy = SimpleNamespace(manifest=lambda: {"policy_id": "test-policy"})
    policy_digest = hashlib.sha256(canonical(policy.manifest()).encode("utf-8")).hexdigest()
    app._profile_lease = profile_lease
    app._profile_operation = lambda: nullcontext()
    app._spec = SimpleNamespace(
        account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
        account_configuration_digest="configuration-digest",
        account_id="paper-account",
        execution_bundle_json="{}",
        phase_execution_binding_json="{}",
        policy=policy,
    )
    app._account_configuration_digest = "configuration-digest"
    app._closed = False
    app._closing = False
    app._lock = RLock()
    app._active_research_dispatches = active_dispatches
    app._research_dispatch_claimed = dispatch_claimed
    app._scheduler_iteration_active = pump_active

    runtime = object.__new__(ApplicationRuntime)
    runtime.read_ledger = lambda: {"orders": ledger_orders or {}}
    # ``object.__new__`` skips ``__init__``, so the emergency-owner slot that
    # every trading-surface guard reads is absent.  A real runtime binds an
    # original ``PaperScheduler`` here; this seam stands in with an inactive
    # latch so the guard sees "clear" without reaching a real scheduler.
    runtime._emergency_control_owner = SimpleNamespace(
        emergency_stop_status=lambda: {"active": False, "record": None,
                                       "plan_state": "RUNNING"},
    )
    app._runtime = runtime

    scheduler = object.__new__(PaperScheduler)
    scheduler._lock = RLock()
    scheduler._profile_lock = RLock()
    scheduler._read_verified = lambda: {
        "state": {
            "plan_state": plan_state,
            "last_outcome": {"status": "SUCCEEDED"},
        },
        "tasks": {
            f"task-{index}": {"status": status}
            for index, status in enumerate(task_statuses)
        },
    }
    def forbidden_status():
        raise AssertionError("research observation must inspect the verified snapshot directly")
    scheduler.status = forbidden_status
    app._scheduler = scheduler

    resources = object.__new__(PaperRuntimeResources)
    resources.runtime_qualification_binding = lambda: {
        "schema": "AQN-PAPER-ACCOUNT-CONFIG/6",
        "account_id": "paper-account",
        "configuration_digest": "configuration-digest",
        "execution_bundle_canonical_json": "{}",
        "phase_execution_binding_canonical_json": "{}",
        "policy_digest": policy_digest,
    }
    calls = []
    result = report if report is not None else _observation_report()
    resources.research_observation_only = lambda **kwargs: calls.append(kwargs) or result
    app._runtime_qualification_resources = resources
    return app, resources, calls, result


@pytest.mark.parametrize("plan_state", ["PAUSED", "STOPPED"])
def test_research_observation_delegates_completed_five_role_dto_without_status_call(plan_state):
    app, _resources, calls, report = _observation_app(plan_state=plan_state)

    result = app.research_observation_only(command_key="observation-1")

    assert result is report
    assert calls == [{
        "application": app,
        "profile_lease": app._profile_lease,
        "command_key": "observation-1",
    }]


def test_research_observation_requires_quiescent_paused_schedule_and_no_active_orders():
    app, _resources, calls, _report = _observation_app(
        ledger_orders={"order-1": {"state": "PARTIALLY_FILLED"}},
    )

    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_OBSERVATION_ACTIVE_ORDERS"):
        app.research_observation_only(command_key="observation-1")
    assert calls == []

    app, _resources, calls, _report = _observation_app(task_statuses=("RUNNING",))
    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_OBSERVATION_NOT_QUIESCENT"):
        app.research_observation_only(command_key="observation-1")
    assert calls == []

    app, _resources, calls, _report = _observation_app(plan_state="ACTIVE")
    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_OBSERVATION_SCHEDULE_NOT_PAUSED"):
        app.research_observation_only(command_key="observation-1")
    assert calls == []


@pytest.mark.parametrize(
    "dispatch_state",
    [
        {"active_dispatches": 1},
        {"dispatch_claimed": True},
        {"pump_active": 1},
    ],
)
def test_research_observation_rejects_active_dispatch_or_scheduler_iteration(dispatch_state):
    app, _resources, calls, _report = _observation_app(**dispatch_state)

    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_OBSERVATION_NOT_QUIESCENT"):
        app.research_observation_only(command_key="observation-1")
    assert calls == []


def test_research_observation_does_not_return_incomplete_role_report_as_success():
    report = _observation_report()
    report["state"] = "NOT_READY"
    report["role_views"] = []
    app, _resources, calls, _report = _observation_app(report=report)

    with pytest.raises(PaperApplicationError, match="PAPER_RESEARCH_OBSERVATION_REPORT_INVALID"):
        app.research_observation_only(command_key="observation-1")
    assert len(calls) == 1
