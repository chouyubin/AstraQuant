"""New controlled resume cases over the original durable optimization archive.

Only presets, backtest callbacks and model replies are controlled. The profile
lease and StrategyWorkspaceStore are real; no provider or account is contacted.
"""

from __future__ import annotations

from copy import deepcopy
import json

import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_optimization import StrategyOptimizationError
from aq_next.strategy_workspace import StrategyWorkspaceStore
from test_strategy_optimization import MemoryPresets, _request, _service
from test_strategy_optimization_selection import CompleteTeamSelectionRuns


class BoundPresets(MemoryPresets):
    def __init__(self, *, baseline_failures=0, candidate_failure_at=None):
        super().__init__()
        self.baseline_failures = baseline_failures
        self.candidate_failure_at = candidate_failure_at
        self.commands = []
        self.current_digest = "sha256:" + "d" * 64

    def inspect_current_strategy_version(self):
        return {
            "account_id": "PAPER-ACCOUNT-1",
            "strategy_version": "controlled-v1",
            "configuration_digest": self.current_digest,
        }

    def create(self, request):
        self.commands.append(deepcopy(request))
        command = request["command_key"]
        if command.startswith("optimization-baseline-") and self.baseline_failures:
            self.baseline_failures -= 1
            raise StrategyOptimizationError("PRESET_OWNER_TEMPORARILY_UNAVAILABLE")
        if (
            self.candidate_failure_at is not None
            and command.startswith("optimization-candidate-")
            and command.endswith("-" + str(self.candidate_failure_at))
        ):
            self.candidate_failure_at = None
            raise StrategyOptimizationError("PRESET_OWNER_TEMPORARILY_UNAVAILABLE")
        record = super().create(request)
        record["typed_configuration"]["strategy_version"] = "controlled-v1"
        return record


class ReadFailures(CompleteTeamSelectionRuns):
    def __init__(self, *, status_failures=0, report_failures=0):
        super().__init__()
        self.status_failures = status_failures
        self.report_failures = report_failures
        self.status_reads = []
        self.report_reads = []

    def status(self, backtest_id):
        self.status_reads.append(backtest_id)
        if self.status_failures:
            self.status_failures -= 1
            raise StrategyOptimizationError("BACKTEST_STATUS_UNAVAILABLE")
        return super().status(backtest_id)

    def report(self, backtest_id):
        self.report_reads.append(backtest_id)
        if self.report_failures:
            self.report_failures -= 1
            raise StrategyOptimizationError("BACKTEST_REPORT_UNAVAILABLE")
        result = super().report(backtest_id)
        result["fees"] = {}
        result["fills"] = []
        return result


class CandidateReturns(CompleteTeamSelectionRuns):
    def __init__(self, successful_fraction):
        super().__init__()
        self.successful_fraction = successful_fraction

    def report(self, backtest_id):
        result = super().report(backtest_id)
        parameters = self.id_to_request[backtest_id]["strategy_config"]["parameters"]
        if parameters["max_cash_fraction"] == self.successful_fraction:
            result["return_pct"] = "9.00"
        return result


class DurableHarness:
    def __init__(self, path):
        self.path = path
        self.lease = ProfileLease.acquire(path)
        self.workspace = StrategyWorkspaceStore(path, profile_lease=self.lease)

    def reopen(self):
        self.lease.close()
        self.lease = ProfileLease.acquire(self.path)
        self.workspace = StrategyWorkspaceStore(self.path, profile_lease=self.lease)

    def service(self, presets, runs, proposal):
        return _service(self.workspace, presets, runs, proposal)

    def events(self, batch_id):
        return [
            row["evidence"]["strategy_optimization"]
            for row in self.workspace.messages(
                session_id="strategy-optimization:" + batch_id,
                channel="optimization",
            )
        ]


@pytest.fixture
def durable(tmp_path):
    harness = DurableHarness(tmp_path / "optimization-safe-resume")
    try:
        yield harness
    finally:
        harness.lease.close()


def no_model(*_args):
    raise AssertionError("this recovery must not call a model")


def assert_resume(snapshot, allowed):
    recovery = snapshot["resume"]
    assert recovery["allowed"] is allowed
    assert "mode" in recovery
    assert "reason_code" in recovery


def recovery_events(durable, batch_id):
    return [
        event for event in durable.events(batch_id)
        if event["event_type"] == "RECOVERY_REQUESTED"
    ]


def failure_events(durable, batch_id):
    return [
        deepcopy(event) for event in durable.events(batch_id)
        if event["event_type"] == "BACKTEST_RESULT"
        and event["data"]["status"] != "COMPLETED"
    ]


def test_baseline_owner_recovers_with_original_command_after_cold_reopen(durable):
    presets, runs = BoundPresets(baseline_failures=1), CompleteTeamSelectionRuns()
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    assert first["phase"] == "BASELINE_PRESET_FAILED"
    assert_resume(first, True)
    assert runs.requests == []
    original_command = deepcopy(presets.commands[0])
    durable.reopen()
    resumed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert presets.commands == [original_command, original_command]
    assert len(runs.requests) == 2
    assert len(recovery_events(durable, first["batch_id"])) == 1
    assert presets.activate_calls == 0


@pytest.mark.parametrize("read_kind", ["status", "report"])
def test_read_failure_rechecks_original_run_without_resubmission_or_fee_rewrite(durable, read_kind):
    presets = BoundPresets()
    runs = ReadFailures(**{read_kind + "_failures": 1})
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    assert first["phase"] == "BACKTEST_" + read_kind.upper() + "_UNAVAILABLE"
    assert_resume(first, True)
    failed = failure_events(durable, first["batch_id"])
    assert len(failed) == 1
    assert failed[0]["data"]["backtest_id"] == "BT-1"
    assert failed[0]["data"]["fee_status"] == "UNKNOWN"
    assert failed[0]["data"]["fees"] is None
    original_request = deepcopy(runs.requests[0])
    durable.reopen()
    resumed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert len(runs.requests) == 2
    assert runs.requests.count(original_request) == 1
    assert failure_events(durable, first["batch_id"]) == failed
    assert all(row["status"] == "COMPLETED" for row in resumed["candidates"][0]["results"])
    assert all(row["fee_status"] == "UNKNOWN" for row in resumed["candidates"][0]["results"])
    reads = runs.status_reads if read_kind == "status" else runs.report_reads
    assert reads[:2] == ["BT-1", "BT-1"]
    assert len(recovery_events(durable, first["batch_id"])) == 1


def test_repeated_read_recovery_stays_blocked_then_clears_only_recovered_failure(durable):
    presets, runs = BoundPresets(), ReadFailures(status_failures=2)
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    initial_failure = failure_events(durable, first["batch_id"])
    durable.reopen()
    service = durable.service(presets, runs, no_model)
    still_blocked = service.resume_batch(first["batch_id"])
    assert still_blocked["status"] == "BLOCKED"
    assert still_blocked["phase"] == "BACKTEST_STATUS_UNAVAILABLE"
    assert still_blocked["reason_code"] == "BACKTEST_STATUS_UNAVAILABLE"
    assert_resume(still_blocked, True)
    assert len(runs.requests) == 1
    assert still_blocked["candidates"][0]["results"][0]["status"] == "FAILED"
    assert still_blocked["candidates"][0]["results"][0]["fee_status"] == "UNKNOWN"
    durable.reopen()
    completed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert completed["status"] == "WAITING_FOR_APPROVAL"
    assert len(runs.requests) == 2
    recoveries = recovery_events(durable, first["batch_id"])
    assert len(recoveries) == 2
    assert len({event["event_key"] for event in recoveries}) == 2
    assert all(event in durable.events(first["batch_id"]) for event in initial_failure)


@pytest.mark.parametrize("failed_attempt", [1, 3])
def test_saved_proposal_is_consumed_without_new_attempt_even_at_limit(durable, failed_attempt):
    fractions = ["0.25", "0.20", "0.15"]
    presets = BoundPresets(candidate_failure_at=failed_attempt)
    runs = CandidateReturns(fractions[failed_attempt - 1])
    model_ids = []

    def propose(request_id, _messages):
        model_ids.append(request_id)
        return json.dumps({
            "changes": {"max_cash_fraction": fractions[len(model_ids) - 1]},
            "unsupported": [],
        })

    first = durable.service(presets, runs, propose).create_batch(_request())
    assert first["phase"] == "CANDIDATE_CREATE_FAILED"
    assert first["optimizations_used"] == failed_attempt
    assert len(model_ids) == failed_attempt
    assert_resume(first, True)
    original_command = deepcopy(presets.commands[-1])
    original_proposals = [
        deepcopy(event) for event in durable.events(first["batch_id"])
        if event["event_type"] in {"PROPOSAL_STARTED", "PROPOSAL_RESULT"}
    ]
    durable.reopen()
    resumed = durable.service(presets, runs, propose).resume_batch(first["batch_id"])
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert resumed["target_met"] is True
    assert resumed["optimizations_used"] == failed_attempt
    assert len(model_ids) == failed_attempt
    assert presets.commands[-1] == original_command
    assert presets.commands.count(original_command) == 2
    assert [
        event for event in durable.events(first["batch_id"])
        if event["event_type"] in {"PROPOSAL_STARTED", "PROPOSAL_RESULT"}
    ] == original_proposals
    assert len(runs.requests) == 2 * (failed_attempt + 1)
    assert presets.activate_calls == 0


@pytest.mark.parametrize("error_code", ["RESULT_UNKNOWN", "MODEL_CAPABILITY_NOT_READY"])
def test_failed_proposal_without_saved_result_never_resends_or_erases_attempt(durable, error_code):
    presets, runs, model_ids = BoundPresets(), CompleteTeamSelectionRuns(), []

    def propose(request_id, _messages):
        model_ids.append(request_id)
        raise StrategyOptimizationError(error_code)

    first = durable.service(presets, runs, propose).create_batch(_request())
    assert first["phase"] == "MODEL_PROPOSAL_FAILED"
    assert first["optimizations_used"] == 1
    assert_resume(first, False)
    original_events = deepcopy(durable.events(first["batch_id"]))
    durable.reopen()
    resumed = durable.service(presets, runs, propose).resume_batch(first["batch_id"])
    assert resumed["status"] == "BLOCKED"
    assert resumed["reason_code"] == error_code
    assert len(model_ids) == 1
    assert len(runs.requests) == 2
    assert durable.events(first["batch_id"]) == original_events


def test_process_exit_after_proposal_started_does_not_issue_replacement_call(durable):
    class ProcessExit(BaseException):
        pass

    presets, runs, model_ids = BoundPresets(), CompleteTeamSelectionRuns(), []

    def interrupted(request_id, _messages):
        model_ids.append(request_id)
        raise ProcessExit()

    service = durable.service(presets, runs, interrupted)
    with pytest.raises(ProcessExit):
        service.create_batch(_request())
    batch_id = model_ids[0].split(":")[1]
    events_before = durable.events(batch_id)
    assert sum(event["event_type"] == "PROPOSAL_STARTED" for event in events_before) == 1
    assert not any(event["event_type"] in {"PROPOSAL_RESULT", "PROPOSAL_FAILED"} for event in events_before)
    durable.reopen()
    resumed = durable.service(presets, runs, interrupted).resume_batch(batch_id)
    assert_resume(resumed, False)
    assert resumed["optimizations_used"] == 1
    assert len(model_ids) == 1
    assert len(runs.requests) == 2


def test_recovery_refuses_changed_original_strategy_binding(durable):
    presets, runs = BoundPresets(), ReadFailures(status_failures=1)
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    assert_resume(first, True)
    presets.current_digest = "sha256:" + "e" * 64
    durable.reopen()
    resumed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert resumed["status"] == "BLOCKED"
    assert_resume(resumed, False)
    assert "BINDING_CHANGED" in (resumed["reason_code"] or resumed["resume"]["reason_code"])
    assert runs.status_reads == ["BT-1"]
    assert len(runs.requests) == 1


def test_confirmed_pre_ticket_model_blocker_reuses_original_submission_request(durable):
    class UnconfiguredModel(CompleteTeamSelectionRuns):
        def __init__(self):
            super().__init__()
            self.attempted_requests = []

        def submit(self, request):
            self.attempted_requests.append(deepcopy(request))
            if len(self.attempted_requests) == 1:
                raise StrategyOptimizationError("BACKTEST_MODEL_UNCONFIGURED")
            return super().submit(request)

    presets, runs = BoundPresets(), UnconfiguredModel()
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    assert first["phase"] == "BACKTEST_SUBMISSION_FAILED"
    assert first["reason_code"] == "BACKTEST_MODEL_UNCONFIGURED"
    assert_resume(first, True)
    assert runs.requests == []
    original_request = deepcopy(runs.attempted_requests[0])
    original_failure = failure_events(durable, first["batch_id"])
    durable.reopen()
    resumed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert runs.attempted_requests[:2] == [original_request, original_request]
    assert len(runs.requests) == 2
    assert runs.requests[0] == original_request
    assert failure_events(durable, first["batch_id"]) == original_failure
    assert len(recovery_events(durable, first["batch_id"])) == 1


@pytest.mark.parametrize("failure_kind", ["actual_failure", "data_gap", "invalid_receipt"])
def test_permanent_run_failure_never_restarts_original_backtest(durable, failure_kind):
    presets = BoundPresets()
    if failure_kind == "actual_failure":
        runs = CompleteTeamSelectionRuns(fail_status="FAILED")
    elif failure_kind == "data_gap":
        runs = CompleteTeamSelectionRuns(data_gap=[{"instrument_id": "000001.SZ", "reason": "NO_SOURCE_BAR"}])
    else:
        class InvalidReceipt(CompleteTeamSelectionRuns):
            def submit(self, request):
                super().submit(request)
                return {}

        runs = InvalidReceipt()
    first = durable.service(presets, runs, no_model).create_batch(_request(goal_value="0"))
    assert first["status"] in {"BLOCKED", "FAILED"}
    assert_resume(first, False)
    original_events = deepcopy(durable.events(first["batch_id"]))
    original_requests = deepcopy(runs.requests)
    durable.reopen()
    resumed = durable.service(presets, runs, no_model).resume_batch(first["batch_id"])
    assert resumed["status"] == first["status"]
    assert resumed["reason_code"] == first["reason_code"]
    assert durable.events(first["batch_id"]) == original_events
    assert runs.requests == original_requests
