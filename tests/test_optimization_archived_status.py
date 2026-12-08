"""Changed optimization/archive seam only; no provider or financial runtime."""
import pytest

from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.workbench import Workbench
from test_strategy_optimization import _request, _service
from test_strategy_optimization_safe_resume import BoundPresets, ReadFailures


def error(code):
    exc = ValueError(code)
    exc.code = code
    return exc


def bench_for(active, archived):
    bench = object.__new__(Workbench)
    bench._backtest_status = active
    bench._backtest_archived_report = archived
    return bench


@pytest.mark.parametrize("state", ["COMPLETED", "FAILED", "STOPPED"])
def test_terminal_archive_keeps_original_state_and_failure(state):
    reads = []

    def active(payload):
        raise error("BACKTEST_RUN_NOT_FOUND")

    def archived(payload):
        reads.append(payload)
        return {"backtest_id": "BT-original", "status": state,
                "failure_code": "SOURCE_UNAVAILABLE" if state == "FAILED" else None}

    result = bench_for(active, archived)._optimization_backtest_status("BT-original")
    assert result == archived({"backtest_id": "BT-original"})
    assert reads == [{"backtest_id": "BT-original"}] * 2


def test_active_status_and_nonabsence_errors_do_not_read_archive():
    def forbidden(payload):
        raise AssertionError("archive must not hide active state or owner failure")

    current = {"backtest_id": "BT-original", "status": "RUNNING"}
    bench = bench_for(lambda payload: current, forbidden)
    assert bench._optimization_backtest_status("BT-original") is current
    failure = error("PROFILE_LEASE_LOST")

    def unavailable(payload):
        raise failure

    bench._backtest_status = unavailable
    with pytest.raises(ValueError) as caught:
        bench._optimization_backtest_status("BT-original")
    assert caught.value is failure


@pytest.mark.parametrize("report", [None, {},
    {"backtest_id": "BT-other", "status": "COMPLETED"},
    {"backtest_id": "BT-original", "status": "RUNNING"},
])
def test_invalid_archive_never_infers_completion(report):
    def absent(payload):
        raise error("BACKTEST_RUN_NOT_FOUND")
    with pytest.raises(ValueError, match="BACKTEST_ARCHIVED_STATUS_INVALID"):
        bench_for(absent, lambda payload: report)._optimization_backtest_status("BT-original")


def test_missing_or_corrupt_archive_preserves_reader_error():
    def absent(payload):
        raise error("BACKTEST_RUN_NOT_FOUND")
    failure = error("BACKTEST_RUN_NOT_REPORTABLE")
    def broken(payload):
        raise failure
    with pytest.raises(ValueError) as caught:
        bench_for(absent, broken)._optimization_backtest_status("BT-original")
    assert caught.value is failure


def test_cold_optimizer_uses_original_archived_run_without_resubmission(tmp_path):
    runs = ReadFailures()
    runs.running_first = True
    presets = BoundPresets()
    def no_model(*args):
        raise AssertionError("baseline meets goal; no model call or activation")
    with ProfileLease.acquire(tmp_path) as lease:
        workspace = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        service = _service(workspace, presets, runs, no_model)
        # Stop the controlled driver at its first durable waiting checkpoint;
        # the production driver intentionally keeps polling a RUNNING owner.
        service._drive = service._advance
        first = service.create_batch(_request(goal_value="0"))
        batch_id = first["batch_id"]
        assert len(runs.requests) == 1
        original_id = next(iter(runs.id_to_request))
    # Simulate retention in the callback owner. The workspace/lease cold reopen
    # is real; the archived report is controlled, not a disk-retention test.
    reads = []
    original_status = runs.status
    def active(payload):
        if payload["backtest_id"] == original_id:
            raise error("BACKTEST_RUN_NOT_FOUND")
        return original_status(payload["backtest_id"])
    def archived(payload):
        reads.append(payload["backtest_id"])
        return runs.report(payload["backtest_id"])
    bench = bench_for(active, archived)
    runs.status = bench._optimization_backtest_status
    with ProfileLease.acquire(tmp_path) as lease:
        workspace = StrategyWorkspaceStore(tmp_path, profile_lease=lease)
        service = _service(workspace, presets, runs, no_model)
        result = service.resume_batch(batch_id)
        assert result["status"] == "WAITING_FOR_APPROVAL"
        assert len(runs.requests) == 2  # original in-sample + new out-of-sample
        assert reads == [original_id]
        assert presets.activate_calls == 0
