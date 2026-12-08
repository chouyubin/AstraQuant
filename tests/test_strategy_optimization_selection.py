"""Controlled selection recovery against the current strategy-binding API."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from aq_next.strategy_optimization import StrategyOptimizationError
from aq_next.backtest_runner import BacktestRunner
from test_strategy_optimization import (
    ControlledRuns, MemoryPresets, MemoryWorkspace, _request, _service,
)


class BoundWorkspace(MemoryWorkspace):
    def read_saved_strategy_version(self, version):
        return None


class BoundPresets(MemoryPresets):
    def inspect_current_strategy_version(self):
        return {
            "account_id": "PAPER-ACCOUNT-1",
            "strategy_version": "controlled-v1",
            "configuration_digest": "sha256:" + "d" * 64,
        }

    def create(self, request):
        record = super().create(request)
        record["typed_configuration"]["strategy_version"] = "controlled-v1"
        return record


class CompleteTeamSelectionRuns(ControlledRuns):
    """Synthetic completed-team projection for selection recovery only.

    The generic legacy ControlledRuns fixture deliberately stays unqualified.
    This fixture does not claim that a real model or research run executed.
    """
    def report(self, backtest_id):
        report = super().report(backtest_id)
        report["coverage"]["research_execution"] = BacktestRunner._research_execution_report(
            {"research_execution_mode": "FIVE_ROLE_TEAM", "research_team_readiness": "READY"},
            [{"status": "SUCCEEDED", "run_status": "COMPLETED", "record_status": "RECORDED",
              "five_role_execution_completed": True, "model_roles_completed": 5,
              "limitations": [], "team_run_id": "TEAMRUN2-" + "a" * 24}],
        )
        return report


def selection_fixture(workspace=None):
    workspace = workspace or BoundWorkspace()
    presets, runs = BoundPresets(), CompleteTeamSelectionRuns()

    def proposal(*_):
        raise AssertionError("selection must not invoke the model")

    service = _service(workspace, presets, runs, proposal)
    batch = service.create_batch(_request(goal_value="0"))
    assert batch["status"] == "WAITING_FOR_APPROVAL"
    request = {
        "command_key": "select-1", "batch_id": batch["batch_id"],
        "preset_digest": batch["candidates"][0]["preset_digest"],
    }
    return workspace, presets, runs, proposal, service, request


def selection_events(workspace):
    return [
        row["evidence"]["strategy_optimization"]
        for row in workspace._messages
        if row["evidence"]["strategy_optimization"]["event_type"] == "CANDIDATE_SELECTED"
    ]


def test_selection_replay_after_response_loss_or_service_reconstruction():
    workspace, presets, runs, proposal, service, request = selection_fixture()
    first = service.approve_candidate(request)
    assert first["target_met"] is True
    count = len(workspace._messages)
    assert service.approve_candidate(request) == first
    reconstructed = _service(workspace, presets, runs, proposal)
    assert reconstructed.approve_candidate(request) == first
    assert len(workspace._messages) == count
    assert len(selection_events(workspace)) == 1
    assert len(runs.requests) == 2
    assert presets.activate_calls == 0
    assert first["activated"] is False


def test_selection_command_cannot_be_reused_for_a_different_candidate():
    workspace, presets, runs, proposal, service, request = selection_fixture()
    service.approve_candidate(request)
    reconstructed = _service(workspace, presets, runs, proposal)
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_EVENT_COMMAND_CONFLICT"):
        reconstructed.approve_candidate({**request, "preset_digest": "sha256:" + "e" * 64})
    assert len(selection_events(workspace)) == 1


def test_selection_interrupted_before_state_write_recovers_only_original_choice(monkeypatch):
    workspace, presets, runs, proposal, service, request = selection_fixture()

    def interrupted(*_args, **_kwargs):
        raise RuntimeError("controlled interruption")

    monkeypatch.setattr(service, "_write_state", interrupted)
    with pytest.raises(RuntimeError, match="controlled interruption"):
        service.approve_candidate(request)
    reconstructed = _service(workspace, presets, runs, proposal)
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_CANDIDATE_NOT_READY_FOR_APPROVAL"):
        reconstructed.approve_candidate({**request, "command_key": "other-choice"})
    result = reconstructed.approve_candidate(request)
    assert result["status"] == "APPROVED_PENDING_ACTIVATION"
    assert result["target_met"] is True
    assert len(selection_events(workspace)) == 1
    assert presets.activate_calls == 0


def test_concurrent_different_selection_commands_preserve_single_choice():
    workspace, presets, runs, proposal, service, request = selection_fixture()
    barrier = Barrier(2)

    def select(command_key):
        barrier.wait()
        try:
            return service.approve_candidate({**request, "command_key": command_key})["status"]
        except StrategyOptimizationError as exc:
            return exc.code

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(select, ["choose-a", "choose-b"]))
    assert sorted(outcomes) == sorted([
        "APPROVED_PENDING_ACTIVATION", "OPTIMIZATION_CANDIDATE_NOT_READY_FOR_APPROVAL",
    ])
    assert len(selection_events(workspace)) == 1
    assert presets.activate_calls == 0


def test_separate_service_instances_share_one_durable_selection_slot():
    barrier = Barrier(2)

    class CompetingWorkspace(BoundWorkspace):
        def append_message(self, **request):
            if request["evidence"]["strategy_optimization"]["event_type"] == "CANDIDATE_SELECTED":
                barrier.wait(timeout=5)
            return super().append_message(**request)

    workspace, presets, runs, proposal, first, request = selection_fixture(CompetingWorkspace())
    second = _service(workspace, presets, runs, proposal)

    def select(item):
        service, command_key = item
        try:
            return service.approve_candidate({**request, "command_key": command_key})["status"]
        except StrategyOptimizationError as exc:
            return exc.code

    with ThreadPoolExecutor(2) as pool:
        outcomes = list(pool.map(select, [(first, "choose-a"), (second, "choose-b")]))
    assert sorted(outcomes) == sorted([
        "APPROVED_PENDING_ACTIVATION", "OPTIMIZATION_EVENT_COMMAND_CONFLICT",
    ])
    assert len(selection_events(workspace)) == 1
    assert presets.activate_calls == 0
