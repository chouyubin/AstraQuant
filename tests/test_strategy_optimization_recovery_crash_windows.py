"""Durable crash windows in recovery and backtest-result publication."""

from copy import deepcopy

import pytest

import aq_next.strategy_optimization as optimization_module
from aq_next.strategy_optimization import StrategyOptimizationDirectory, StrategyOptimizationError
from test_strategy_optimization import ControlledRuns, _request
from test_strategy_optimization_safe_resume import BoundPresets, DurableHarness, ReadFailures


class ProcessExit(BaseException):
    """Bypass worker Exception handling to leave the committed boundary intact."""


@pytest.fixture
def durable(tmp_path):
    harness = DurableHarness(tmp_path / "optimization-recovery-crash")
    try:
        yield harness
    finally:
        harness.lease.close()


def _crash_before_state(service, *, phase):
    original = service._write_state
    crashed_batches = []

    def publish(batch_id, status, state_phase, **kwargs):
        if state_phase == phase:
            crashed_batches.append(batch_id)
            raise ProcessExit()
        return original(batch_id, status, state_phase, **kwargs)

    service._write_state = publish
    return crashed_batches


def _model_recorder(calls):
    def forbidden(request_id, _messages):
        calls.append(request_id)
        raise AssertionError("A missing or incomplete backtest must not request a model proposal")
    return forbidden


def _assert_blocked_read_views(durable, service, batch_id, expected_phase):
    before = deepcopy(durable.events(batch_id))
    directory = StrategyOptimizationDirectory(
        workspace=durable.workspace, account_id="PAPER-ACCOUNT-1",
    ).list_batches_page({"cursor": None, "limit": 10})
    item = next(row for row in directory["items"] if row["batch_id"] == batch_id)
    detail = service.status(batch_id)
    assert item["integrity_status"] == "VERIFIED"
    assert item["status"] == detail["status"] == "BLOCKED"
    assert item["phase"] == detail["phase"] == expected_phase
    assert item["reason_code"] == detail["reason_code"]
    assert durable.events(batch_id) == before


def test_committed_recovery_without_resuming_state_reuses_authorization_after_reopen(durable):
    presets, runs, model_calls = BoundPresets(), ReadFailures(status_failures=1), []
    proposal = _model_recorder(model_calls)
    service = durable.service(presets, runs, proposal)
    blocked = service.create_batch(_request(goal_value="0"))
    batch_id = blocked["batch_id"]
    assert blocked["phase"] == "BACKTEST_STATUS_UNAVAILABLE"
    original_request = deepcopy(runs.requests[0])
    original_failure = next(
        deepcopy(event) for event in durable.events(batch_id)
        if event["event_type"] == "BACKTEST_RESULT"
    )
    _crash_before_state(service, phase="RESUMING")
    with pytest.raises(ProcessExit):
        service.resume_batch(batch_id)

    events = durable.events(batch_id)
    assert events[-1]["event_type"] == "RECOVERY_REQUESTED"
    assert sum(event["event_type"] == "RECOVERY_REQUESTED" for event in events) == 1
    assert len(runs.requests) == 1
    assert runs.status_reads == ["BT-1"]

    durable.reopen()
    resumed = durable.service(presets, runs, proposal).resume_batch(batch_id)
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert runs.status_reads[:2] == ["BT-1", "BT-1"]
    assert len(runs.requests) == 2
    assert runs.requests.count(original_request) == 1
    assert original_failure in durable.events(batch_id)
    assert sum(event["event_type"] == "RECOVERY_REQUESTED"
               for event in durable.events(batch_id)) == 1
    assert model_calls == []
    assert all(row["status"] == "COMPLETED" for row in resumed["candidates"][0]["results"])


def test_failure_result_before_blocked_state_is_rechecked_instead_of_skipped(durable):
    presets, runs, model_calls = BoundPresets(), ReadFailures(status_failures=1), []
    proposal = _model_recorder(model_calls)
    service = durable.service(presets, runs, proposal)
    crashed = _crash_before_state(service, phase="BACKTEST_STATUS_UNAVAILABLE")
    with pytest.raises(ProcessExit):
        service.create_batch(_request(goal_value="0"))
    batch_id = crashed[0]
    events = durable.events(batch_id)
    assert events[-1]["event_type"] == "BACKTEST_RESULT"
    original_failure = deepcopy(events[-1])
    assert original_failure["data"]["status"] == "FAILED"
    assert original_failure["data"]["backtest_id"] == "BT-1"
    assert original_failure["data"]["fee_status"] == "UNKNOWN"
    assert original_failure["data"]["fees"] is None
    assert len(runs.requests) == 1

    durable.reopen()
    reopened = durable.service(presets, runs, proposal)
    _assert_blocked_read_views(durable, reopened, batch_id, "BACKTEST_STATUS_UNAVAILABLE")
    assert runs.status_reads == ["BT-1"]
    assert len(runs.requests) == 1
    assert model_calls == []
    resumed = reopened.resume_batch(batch_id)
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert runs.status_reads[:2] == ["BT-1", "BT-1"]
    assert len(runs.requests) == 2
    assert len({request["request_key"] for request in runs.requests}) == 2
    assert original_failure in durable.events(batch_id)
    assert all(row["status"] == "COMPLETED" for row in resumed["candidates"][0]["results"])
    assert model_calls == []
    assert presets.activate_calls == 0


def test_completed_result_with_gap_before_blocked_state_stops_new_work(durable):
    gaps = [{"instrument_id": "000001.SZ", "reason": "NO_SOURCE_BAR"}]
    presets, runs, model_calls = BoundPresets(), ControlledRuns(data_gap=gaps), []
    proposal = _model_recorder(model_calls)
    service = durable.service(presets, runs, proposal)
    crashed = _crash_before_state(service, phase="BACKTEST_DATA_GAP")
    with pytest.raises(ProcessExit):
        service.create_batch(_request(goal_value="0"))
    batch_id = crashed[0]
    events = durable.events(batch_id)
    assert events[-1]["event_type"] == "BACKTEST_RESULT"
    original_result = deepcopy(events[-1])
    assert original_result["data"]["status"] == "COMPLETED"
    assert original_result["data"]["data_gap"] == gaps
    assert len(runs.requests) == 1

    durable.reopen()
    reopened = durable.service(presets, runs, proposal)
    _assert_blocked_read_views(durable, reopened, batch_id, "BACKTEST_DATA_GAP")
    assert len(runs.requests) == 1
    assert model_calls == []
    resumed = reopened.resume_batch(batch_id)
    assert resumed["status"] == "BLOCKED"
    assert resumed["phase"] == "BACKTEST_DATA_GAP"
    assert resumed["resume"]["allowed"] is False
    assert resumed["candidates"][0]["selection"]["allowed"] is False
    assert original_result in durable.events(batch_id)
    assert len(runs.requests) == 1
    assert resumed["candidates"][0]["results"][1]["status"] == "NOT_STARTED"
    assert model_calls == []
    assert presets.activate_calls == 0


def test_more_than_160_archived_events_remain_readable_and_resumable(durable):
    presets, runs, model_calls = BoundPresets(baseline_failures=1), ControlledRuns(), []
    proposal = _model_recorder(model_calls)
    service = durable.service(presets, runs, proposal)
    blocked = service.create_batch(_request(goal_value="0"))
    batch_id = blocked["batch_id"]
    for number in range(161):
        service._append_event(batch_id, f"archived-state:{number}", "BATCH_STATE", {
            "status": "BLOCKED", "phase": "BASELINE_PRESET_FAILED",
            "reason_code": "PRESET_OWNER_TEMPORARILY_UNAVAILABLE", "target_met": None,
            "controlled_observation": number,
        })
    before = service._read_events(batch_id)
    assert len(before) > 160
    assert before[0]["event_type"] == "BATCH_CREATED"
    assert service.status(batch_id)["resume"]["allowed"] is True

    durable.reopen()
    reopened = durable.service(presets, runs, proposal)
    assert reopened._read_events(batch_id) == before
    resumed = reopened.resume_batch(batch_id)
    assert resumed["status"] == "WAITING_FOR_APPROVAL"
    assert len(presets.commands) == 2
    assert presets.commands[0] == presets.commands[1]
    assert len(runs.requests) == 2
    assert model_calls == []


def test_archive_capacity_rejects_new_event_without_breaking_existing_batch(durable, monkeypatch):
    presets, runs, model_calls = BoundPresets(baseline_failures=1), ControlledRuns(), []
    service = durable.service(presets, runs, _model_recorder(model_calls))
    blocked = service.create_batch(_request(goal_value="0"))
    batch_id = blocked["batch_id"]
    limit = len(service._read_events(batch_id)) + 2
    monkeypatch.setattr(optimization_module, "_ARCHIVE_EVENT_LIMIT", limit)
    monkeypatch.setattr(optimization_module, "_RECOVERY_EVENT_RESERVE", 1)
    state = {
        "status": "BLOCKED", "phase": "BASELINE_PRESET_FAILED",
        "reason_code": "PRESET_OWNER_TEMPORARILY_UNAVAILABLE", "target_met": None,
    }
    for number in range(2):
        service._append_event(batch_id, f"capacity-state:{number}", "BATCH_STATE", state)
    events_at_limit = service._read_events(batch_id)
    assert len(events_at_limit) == limit
    before = service.status(batch_id)
    assert before["resume"]["allowed"] is False
    assert before["resume"]["reason_code"] == "OPTIMIZATION_ARCHIVE_CAPACITY_REACHED"

    with pytest.raises(StrategyOptimizationError, match="OPTIMIZATION_ARCHIVE_CAPACITY_REACHED"):
        service._append_event(batch_id, "capacity-overflow", "BATCH_STATE", state)
    assert service._append_event(batch_id, "capacity-state:1", "BATCH_STATE", state) == events_at_limit[-1]
    assert service._read_events(batch_id) == events_at_limit
    assert service.resume_batch(batch_id) == before
    assert service.status(batch_id) == before
    assert runs.requests == []
    assert model_calls == []
