"""Changed optimization seam: a completed host is not completed research."""
from copy import deepcopy
import pytest
from aq_next.backtest_runner import BacktestRunner
from aq_next.strategy_optimization import (
    StrategyOptimizationError, StrategyOptimizationService, _evaluate_goal,
    _research_execution_issue,
)
from test_strategy_optimization import ControlledRuns, _service, _request
from test_strategy_optimization_selection import BoundWorkspace, BoundPresets


def execution(*, status="SUCCEEDED", run_status="COMPLETED", complete=True):
    # Use the actual report producer, with controlled original projection rows.
    return BacktestRunner._research_execution_report(
        {"research_execution_mode": "FIVE_ROLE_TEAM", "research_team_readiness": "READY"},
        [{"status": status, "run_status": run_status, "record_status": "RECORDED",
          "five_role_execution_completed": complete, "model_roles_completed": 5 if complete else 0,
          "limitations": [], "team_run_id": "TEAMRUN2-" + "a" * 24}],
    )


@pytest.mark.parametrize("kind,reason", [
    ("blocked", "BACKTEST_RESEARCH_NOT_COMPLETE"),
    ("failed", "BACKTEST_RESEARCH_NOT_COMPLETE"),
    ("limited", "BACKTEST_RESEARCH_NOT_COMPLETE"),
    ("missing", "BACKTEST_RESEARCH_EXECUTION_UNVERIFIED"),
    ("legacy", "BACKTEST_RESEARCH_EXECUTION_UNVERIFIED"),
    ("empty", "BACKTEST_RESEARCH_NOT_COMPLETE"),
    ("aggregate_lie", "BACKTEST_RESEARCH_EXECUTION_INVALID"),
])
def test_completed_host_cannot_qualify_failed_or_unknown_research(kind, reason):
    class Runs(ControlledRuns):
        def report(self, run_id):
            report = super().report(run_id)
            research = execution()
            if kind == "blocked": research = execution(status="FAILED", run_status="BLOCKED", complete=False)
            if kind == "failed": research = execution(status="FAILED", run_status="FAILED", complete=False)
            if kind == "limited": research = execution(status="LIMITED_ANALYSIS", run_status="LIMITED_ANALYSIS", complete=False)
            if kind == "legacy": research = {"mode": "LEGACY_SINGLE_CLIENT", "rounds": []}
            if kind == "empty": research["rounds"] = []
            if kind == "aggregate_lie": research["completed_team_rounds"] = 999
            if kind != "missing": report["coverage"]["research_execution"] = research
            return report
    runs = Runs(return_for_symbol_count={2: "100"})
    calls = []
    service = _service(BoundWorkspace(), BoundPresets(), runs, lambda *args: calls.append(args))
    request = _request(goal_value="5")
    batch = service.create_batch(request)
    assert batch["status"] == "BLOCKED"
    assert batch["reason_code"] == reason
    assert batch["target_met"] is None
    assert batch["candidates"][0]["selection"]["allowed"] is False
    assert batch["candidates"][0]["results"][0]["metrics"] is None
    assert batch["candidates"][0]["results"][0]["backtest_id"] == "BT-1"
    assert not calls and batch["optimizations_used"] == 0
    with pytest.raises(StrategyOptimizationError):
        service.approve_candidate({"batch_id": batch["batch_id"], "command_key": "choose",
                                   "preset_digest": batch["candidates"][0]["preset_digest"]})
    assert service.create_batch(request)["batch_id"] == batch["batch_id"]
    assert len(runs.requests) == 1 and not calls


def test_original_report_producer_complete_team_remains_selectable_without_activation():
    class Runs(ControlledRuns):
        def report(self, run_id):
            report = super().report(run_id)
            report["coverage"]["research_execution"] = execution()
            return report
    presets = BoundPresets()
    workspace = BoundWorkspace()
    service = _service(workspace, presets, Runs(return_for_symbol_count={2: "10"}),
                       lambda *args: pytest.fail("goal already met; do not optimize"))
    batch = service.create_batch(_request())
    assert batch["status"] == "WAITING_FOR_APPROVAL" and batch["target_met"] is True
    candidate = batch["candidates"][0]
    assert candidate["selection"]["allowed"] is True
    chosen = service.approve_candidate({"batch_id": batch["batch_id"], "command_key": "choose",
                                       "preset_digest": candidate["preset_digest"]})
    assert chosen["status"] == "APPROVED_PENDING_ACTIVATION"
    assert chosen["activated"] is False and presets.activate_calls == 0
    before = deepcopy(workspace._messages)
    assert service.assert_candidate_activation(batch["batch_id"], candidate["preset_digest"]) == {
        "account_id": "PAPER-ACCOUNT-1", "batch_id": batch["batch_id"], "preset_digest": candidate["preset_digest"],
    }
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_CANDIDATE_NOT_SELECTED"):
        service.assert_candidate_activation(batch["batch_id"], "sha256:" + "f" * 64)
    assert workspace._messages == before


def test_archived_metrics_remain_readable_but_cannot_mask_missing_research():
    intervals = _request()["intervals"]
    results = [{"interval_id": row["interval_id"], "status": "COMPLETED", "data_gap": [],
                "coverage": {"research_execution": execution(status="FAILED", run_status="BLOCKED", complete=False)},
                "metrics": {"return_pct": "100.00"}} for row in intervals]
    saved = deepcopy(results)
    assert not StrategyOptimizationService._candidate_results_complete({"results": results}, intervals)
    assert _evaluate_goal(_request()["goal"], intervals, {row["interval_id"]: row for row in results}) == (
        None, "BACKTEST_RESEARCH_NOT_COMPLETE")
    for row in results: row["coverage"] = {}
    assert not StrategyOptimizationService._candidate_results_complete({"results": results}, intervals)
    assert _research_execution_issue({}) == "BACKTEST_RESEARCH_EXECUTION_UNVERIFIED"
    assert saved[0]["metrics"] == results[0]["metrics"] == {"return_pct": "100.00"}
