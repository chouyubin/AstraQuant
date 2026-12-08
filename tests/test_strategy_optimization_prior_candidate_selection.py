"""Select an already complete candidate after a later model attempt fails.

These cases use the real profile lease and strategy workspace archive. Original
backtest and preset callbacks are controlled; no execution account is opened.
"""

from __future__ import annotations

from copy import deepcopy

import pytest

from aq_next.strategy_optimization import StrategyOptimizationDirectory, StrategyOptimizationError
from test_strategy_optimization import ControlledRuns, _request
from test_strategy_optimization_safe_resume import (
    BoundPresets,
    DurableHarness,
    ReadFailures,
    no_model,
)


@pytest.fixture
def durable(tmp_path):
    harness = DurableHarness(tmp_path / "optimization-prior-selection")
    try:
        yield harness
    finally:
        harness.lease.close()


def selection_request(batch, *, command_key="select-complete-original"):
    return {
        "command_key": command_key,
        "batch_id": batch["batch_id"],
        "preset_digest": batch["candidates"][0]["preset_digest"],
    }


def selected_events(durable, batch_id):
    return [
        event for event in durable.events(batch_id)
        if event["event_type"] == "CANDIDATE_SELECTED"
    ]


def unknown_model_calls():
    calls = []

    def propose(request_id, _messages):
        calls.append(request_id)
        raise StrategyOptimizationError("RESULT_UNKNOWN")

    return calls, propose


def test_model_unknown_keeps_old_complete_candidate_selectable_and_replays_one_choice(durable):
    presets, runs = BoundPresets(), ReadFailures()
    calls, propose = unknown_model_calls()
    service = durable.service(presets, runs, propose)
    batch = service.create_batch(_request())
    assert batch["status"] == "BLOCKED"
    assert batch["phase"] == "MODEL_PROPOSAL_FAILED"
    assert batch["resume"]["allowed"] is False
    candidate = batch["candidates"][0]
    assert candidate["selection"]["allowed"] is True
    assert all(row["fee_status"] == "UNKNOWN" for row in candidate["results"])
    original_results = deepcopy(candidate["results"])
    original_events = deepcopy(durable.events(batch["batch_id"]))
    original_issue = deepcopy(batch["optimization_issue"])
    assert original_issue["reason_code"] == "RESULT_UNKNOWN"
    request = selection_request(batch)

    selected = service.approve_candidate(request)
    assert selected["status"] == "APPROVED_PENDING_ACTIVATION"
    assert selected["selected_preset_digest"] == request["preset_digest"]
    assert selected["optimizations_used"] == 1
    assert selected["optimization_issue"] == original_issue
    assert selected["candidates"][0]["results"] == original_results
    assert selected["activated"] is False
    assert selected["execution_authority"] is False
    assert selected["candidates"][0]["selection"]["allowed"] is False
    assert all(event in durable.events(batch["batch_id"]) for event in original_events)

    durable.reopen()
    reopened = durable.service(presets, runs, propose)
    before_replay = deepcopy(durable.events(batch["batch_id"]))
    assert reopened.approve_candidate(request) == selected
    assert durable.events(batch["batch_id"]) == before_replay
    assert len(selected_events(durable, batch["batch_id"])) == 1
    assert len(calls) == 1
    assert len(runs.requests) == 2
    assert presets.activate_calls == 0


@pytest.mark.parametrize("model_failed", [True, False])
def test_new_selection_rechecks_current_strategy_binding(durable, model_failed):
    presets, runs = BoundPresets(), ControlledRuns()
    calls, propose = unknown_model_calls()
    service = durable.service(presets, runs, propose if model_failed else no_model)
    batch = service.create_batch(_request(goal_value="5" if model_failed else "0"))
    assert batch["candidates"][0]["selection"]["allowed"] is True
    before_selection = deepcopy(durable.events(batch["batch_id"]))
    presets.current_digest = "sha256:" + "e" * 64
    durable.reopen()
    service = durable.service(presets, runs, propose if model_failed else no_model)
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_STRATEGY_BINDING_CHANGED"):
        service.approve_candidate(selection_request(batch))
    assert durable.events(batch["batch_id"]) == before_selection
    assert selected_events(durable, batch["batch_id"]) == []
    assert len(calls) == int(model_failed)
    assert len(runs.requests) == 2
    assert presets.activate_calls == 0


@pytest.mark.parametrize("failure_kind", ["incomplete", "data_gap"])
def test_incomplete_or_data_gap_candidate_cannot_be_selected(durable, failure_kind):
    presets = BoundPresets()
    runs = (
        ControlledRuns(fail_status="FAILED")
        if failure_kind == "incomplete"
        else ControlledRuns(data_gap=[{"instrument_id": "000001.SZ", "reason": "NO_SOURCE_BAR"}])
    )
    service = durable.service(presets, runs, no_model)
    batch = service.create_batch(_request(goal_value="0"))
    assert batch["status"] == "BLOCKED"
    assert batch["candidates"][0]["selection"]["allowed"] is False
    original_events = deepcopy(durable.events(batch["batch_id"]))
    original_requests = deepcopy(runs.requests)
    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_CANDIDATE_NOT_READY_FOR_APPROVAL"):
        service.approve_candidate(selection_request(batch))
    assert durable.events(batch["batch_id"]) == original_events
    assert runs.requests == original_requests
    assert selected_events(durable, batch["batch_id"]) == []
    assert presets.activate_calls == 0


def test_interrupted_model_attempt_is_marked_unresolved_then_old_candidate_is_selectable(durable):
    class ProcessExit(BaseException):
        pass

    presets, runs, calls = BoundPresets(), ControlledRuns(), []

    def interrupted(request_id, _messages):
        calls.append(request_id)
        raise ProcessExit()

    service = durable.service(presets, runs, interrupted)
    with pytest.raises(ProcessExit):
        service.create_batch(_request())
    batch_id = calls[0].split(":")[1]
    started_events = deepcopy(durable.events(batch_id))
    assert sum(event["event_type"] == "PROPOSAL_STARTED" for event in started_events) == 1
    assert not any(event["event_type"] in {"PROPOSAL_RESULT", "PROPOSAL_FAILED"} for event in started_events)
    durable.reopen()
    resumed_service = durable.service(presets, runs, interrupted)
    before_recording = resumed_service.status(batch_id)
    assert before_recording["status"] == "RUNNING"
    assert before_recording["resume"]["allowed"] is True
    assert before_recording["resume"]["mode"] == "RECORD_MODEL_OUTCOME"
    assert before_recording["resume"]["reason_code"] == "OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED"
    assert before_recording["candidates"][0]["selection"]["allowed"] is False
    assert durable.events(batch_id) == started_events
    blocked = resumed_service.resume_batch(batch_id)
    assert blocked["status"] == "BLOCKED"
    assert blocked["phase"] == "MODEL_OUTCOME_UNRESOLVED"
    assert blocked["resume"]["allowed"] is False
    assert blocked["candidates"][0]["selection"]["allowed"] is True
    assert blocked["optimization_issue"]["reason_code"] == "OPTIMIZATION_MODEL_OUTCOME_UNRESOLVED"
    selected = resumed_service.approve_candidate(selection_request(blocked))
    assert selected["status"] == "APPROVED_PENDING_ACTIVATION"
    assert selected["optimization_issue"] == blocked["optimization_issue"]
    assert selected["optimizations_used"] == 1
    assert selected["activated"] is False
    assert all(event in durable.events(batch_id) for event in started_events)
    assert len(selected_events(durable, batch_id)) == 1
    assert len(calls) == 1
    assert len(runs.requests) == 2
    assert presets.activate_calls == 0


def test_saved_proposal_failure_before_state_keeps_exact_reason_and_candidate_selection(durable):
    class ProcessExit(BaseException):
        pass

    presets, runs, calls = BoundPresets(), ReadFailures(), []

    def invalid_proposal(request_id, _messages):
        calls.append(request_id)
        return "This controlled reply is not JSON."

    service = durable.service(presets, runs, invalid_proposal)
    original_write_state = service._write_state

    def crash_before_failure_state(batch_id, status, phase, **kwargs):
        if phase == "MODEL_PROPOSAL_FAILED":
            raise ProcessExit()
        return original_write_state(batch_id, status, phase, **kwargs)

    service._write_state = crash_before_failure_state
    with pytest.raises(ProcessExit):
        service.create_batch(_request())
    batch_id = calls[0].split(":")[1]
    original_events = deepcopy(durable.events(batch_id))
    failed_event = original_events[-1]
    assert failed_event["event_type"] == "PROPOSAL_FAILED"
    assert failed_event["data"]["reason_code"] == "OPTIMIZATION_MODEL_PROPOSAL_INVALID"
    original_feedback = deepcopy(failed_event["data"]["proposal_feedback"])
    assert original_feedback["message"]
    assert not any(
        event["event_type"] == "BATCH_STATE" and event["data"].get("phase") == "MODEL_PROPOSAL_FAILED"
        for event in original_events
    )

    durable.reopen()
    reopened = durable.service(presets, runs, invalid_proposal)
    directory = StrategyOptimizationDirectory(
        workspace=durable.workspace, account_id="PAPER-ACCOUNT-1",
    ).list_batches_page({"cursor": None, "limit": 10})
    directory_item = next(item for item in directory["items"] if item["batch_id"] == batch_id)
    blocked = reopened.status(batch_id)
    assert directory_item["integrity_status"] == "VERIFIED"
    assert directory_item["status"] == blocked["status"] == "BLOCKED"
    assert directory_item["phase"] == blocked["phase"] == "MODEL_PROPOSAL_FAILED"
    assert directory_item["reason_code"] == blocked["reason_code"] == "OPTIMIZATION_MODEL_PROPOSAL_INVALID"
    assert blocked["optimization_issue"]["reason_code"] == "OPTIMIZATION_MODEL_PROPOSAL_INVALID"
    assert blocked["proposal_feedback"] == original_feedback
    assert blocked["resume"]["allowed"] is False
    assert blocked["resume"]["reason_code"] == "OPTIMIZATION_RECOVERY_NOT_SAFE"
    assert blocked["candidates"][0]["selection"]["allowed"] is True
    assert all(row["fee_status"] == "UNKNOWN" for row in blocked["candidates"][0]["results"])
    assert durable.events(batch_id) == original_events
    assert reopened.resume_batch(batch_id) == blocked
    assert durable.events(batch_id) == original_events

    selected = reopened.approve_candidate(selection_request(blocked))
    assert selected["status"] == "APPROVED_PENDING_ACTIVATION"
    assert selected["optimization_issue"] == blocked["optimization_issue"]
    assert selected["proposal_feedback"] == original_feedback
    assert selected["candidates"][0]["results"] == blocked["candidates"][0]["results"]
    assert selected["activated"] is False
    assert all(event in durable.events(batch_id) for event in original_events)
    assert len(selected_events(durable, batch_id)) == 1
    assert len(calls) == 1
    assert len(runs.requests) == 2
    assert presets.activate_calls == 0
