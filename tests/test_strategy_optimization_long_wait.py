"""Long polling uses the original durable optimizer without external services."""

from contextlib import contextmanager
import json
import threading

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_optimization import MAX_OPTIMIZATIONS, StrategyOptimizationError, StrategyOptimizationService
from aq_next.strategy_workspace import StrategyWorkspaceStore
from test_strategy_optimization import ControlledRuns, _request
from test_strategy_optimization_selection import BoundPresets


class LongRunningBacktests(ControlledRuns):
    """Only the first committed backtest remains pending for many observations."""

    def __init__(self, polls=520):
        super().__init__()
        self.polls_remaining = polls
        self.first_run_polls = 0

    def status(self, backtest_id):
        if backtest_id == "BT-1":
            self.first_run_polls += 1
            if self.polls_remaining:
                self.polls_remaining -= 1
                return {"backtest_id": backtest_id, "status": "RUNNING"}
        return super().status(backtest_id)


def _service(workspace, presets, runs, proposal, **options):
    return StrategyOptimizationService(
        workspace=workspace,
        account_id="PAPER-ACCOUNT-1",
        preset_service=presets,
        submit_backtest=runs.submit,
        submission_status=runs.submission_status,
        backtest_status=runs.status,
        backtest_report=runs.report,
        propose_changes=proposal,
        background=options.pop("background", False),
        poll_interval_seconds=0.01,
        sleeper=options.pop("sleeper", lambda _seconds: None),
        **options,
    )


def _events(workspace, batch_id):
    return [
        row["evidence"]["strategy_optimization"]
        for row in workspace.messages(
            session_id="strategy-optimization:" + batch_id,
            channel="optimization",
        )
    ]


@pytest.mark.parametrize(
    ("goal", "expected_status", "expected_attempts"),
    [("0", "WAITING_FOR_APPROVAL", 0), ("99", "OPTIMIZATION_LIMIT_REACHED", 3)],
)
def test_same_backtest_survives_more_than_512_polls_without_resubmission(
    tmp_path, goal, expected_status, expected_attempts,
):
    proposals = []
    sleeps = []
    runs = LongRunningBacktests()
    presets = BoundPresets()

    def propose(request_id, _messages):
        proposals.append(request_id)
        assert len(proposals) <= MAX_OPTIMIZATIONS
        return json.dumps({"unsupported": [], "changes": {"exclude_symbols": [
            f"{number:06d}.SZ" for number in range(1, len(proposals) + 1)
        ]}})

    with ProfileLease.acquire(tmp_path) as lease:
        workspace = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        service = _service(workspace, presets, runs, propose, sleeper=sleeps.append)
        request = _request(goal_value=goal, symbols=[
            "000001.SZ", "000002.SZ", "000003.SZ", "000004.SZ",
        ])
        result = service.create_batch(request)

        assert result["status"] == expected_status
        assert result["reason_code"] != "OPTIMIZATION_WORKFLOW_STEP_LIMIT"
        assert runs.first_run_polls == 521
        assert len(sleeps) == 520
        assert all(seconds == 0.01 for seconds in sleeps)
        assert len(runs.requests) == 2 * (expected_attempts + 1)
        assert len({item["request_key"] for item in runs.requests}) == len(runs.requests)
        assert result["optimizations_used"] == len(proposals) == expected_attempts
        assert result["max_optimizations"] == MAX_OPTIMIZATIONS == 3
        assert all(
            item["status"] == "COMPLETED"
            for candidate in result["candidates"] for item in candidate["results"]
        )
        assert result["activated"] is False
        assert result["execution_authority"] is False
        assert presets.activate_calls == 0

        events = _events(workspace, result["batch_id"])
        waits = [event for event in events if event["event_type"] == "BATCH_STATE"
                 and event["data"].get("phase") == "WAITING_FOR_BACKTEST"]
        assert len(waits) == 1  # Polling must not grow the persistent journal.
        assert len(events) < 100
        before = (len(runs.requests), len(proposals), len(events))
        assert service.resume_batch(result["batch_id"])["status"] == expected_status
        assert service.create_batch(request)["batch_id"] == result["batch_id"]
        assert (len(runs.requests), len(proposals), len(_events(workspace, result["batch_id"]))) == before


def test_close_barrier_exits_wait_and_cold_resume_keeps_original_backtest(tmp_path):
    runs = LongRunningBacktests(polls=1000)
    presets = BoundPresets()
    sleeping = threading.Event()
    release_sleep = threading.Event()
    closed = threading.Event()
    lease = ProfileLease.acquire(tmp_path)
    workspace = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
    worker = None

    def forbidden_proposal(*_args):
        raise AssertionError("The completed baseline needs no model proposal")

    @contextmanager
    def worker_scope():
        if closed.is_set():
            raise StrategyOptimizationError("WORKBENCH_CLOSED")
        yield

    def hold_poll(_seconds):
        sleeping.set()
        assert release_sleep.wait(timeout=5)

    service = _service(
        workspace, presets, runs, forbidden_proposal,
        worker_scope=worker_scope, background=True, sleeper=hold_poll,
    )
    try:
        created = service.create_batch(_request(goal_value="0"))
        assert sleeping.wait(timeout=5)
        batch_id = created["batch_id"]
        worker = service._workers[batch_id]
        waiting = service.status(batch_id)
        assert waiting["phase"] == "WAITING_FOR_BACKTEST"
        before_close = _events(workspace, batch_id)
        assert len(runs.requests) == 1

        closed.set()
        release_sleep.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert runs.first_run_polls == 1
        assert _events(workspace, batch_id) == before_close
        assert service.status(batch_id)["phase"] == "WAITING_FOR_BACKTEST"
    finally:
        closed.set()
        release_sleep.set()
        if worker is not None:
            worker.join(timeout=5)
        lease.close()

    runs.polls_remaining = 0
    with ProfileLease.acquire(tmp_path) as reopened_lease:
        cold_workspace = StrategyWorkspaceStore(tmp_path, profile_lease=reopened_lease)
        reopened = _service(cold_workspace, presets, runs, forbidden_proposal)
        result = reopened.resume_batch(batch_id)
        assert result["status"] == "WAITING_FOR_APPROVAL"
        assert len(runs.requests) == 2
        submitted = [event["data"]["backtest_id"] for event in _events(cold_workspace, batch_id)
                     if event["event_type"] == "BACKTEST_SUBMITTED"]
        assert submitted == ["BT-1", "BT-2"]
        assert result["optimizations_used"] == 0
        assert result["activated"] is False
        assert presets.activate_calls == 0
