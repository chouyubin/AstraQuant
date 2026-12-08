"""Controlled child HTTP through original analysis, DATA and snapshot owners."""
import json
import multiprocessing

from aq_next.persistence.ledger import ClockReading

from test_analysis_snapshot_refresh import AT, _cold, _usage, refresh_case  # noqa: F401


def test_killable_efinance_worker_success_keeps_original_data_and_cold_snapshot_contract(refresh_case):
    case = refresh_case
    children_before = {child.pid for child in multiprocessing.active_children()}

    class SampleOnlyClock:
        samples = 0

        def __call__(self):
            raise AssertionError("guarded refresh must never invoke the synchronous clock refresh")

        def commit_reading(self):
            self.samples += 1
            return ClockReading(AT, AT, "CONTROLLED_ANALYSIS_CLOCK")

    source_clock = SampleOnlyClock()
    case.market._clock = source_clock

    result = case.refresh()

    assert result["status"] == "SAVED", result
    assert source_clock.samples > 3
    assert len(case.worker_markers) == 2 and all(path.is_file() for path in case.worker_markers)
    assert [request["fqt"] for request in case.daily_calls] == ["0", "1"]
    assert len(case.financial_transport.calls) == 1
    assert len(case.caps) == len(case.settled_after_save) == 3
    usage = _usage(case)
    assert usage.used_calls == usage.succeeded_calls == usage.unknown_cost_calls == 3
    assert usage.dispatched_calls == usage.failed_calls == usage.indeterminate_calls == 0
    assert usage.actual_cost_total is usage.actual_cost_currency is usage.remaining_cost is None
    cold = _cold(case, result)
    assert len(cold.raw_prices) == len(cold.research_prices) == len(cold.financials) == 1
    evidence = json.loads(cold.source_evidence_json)
    assert len(evidence["bodies"]) == 3
    assert {row["verification_status"] for row in evidence["rows"]} == {"RAW_RESPONSE_RENORMALIZED"}
    assert result["model_input_authorized"] is False
    assert case.market.provider is None
    assert case.market._financials_provider is case.execution_financial_provider
    assert {child.pid for child in multiprocessing.active_children()} <= children_before


def test_stalled_child_get_host_revocation_is_bounded_reaped_and_indeterminate(refresh_case):
    case = refresh_case
    case.worker_stall_seconds = 30.0
    case.revoke_on_worker_get = True
    children_before = {child.pid for child in multiprocessing.active_children()}

    result = case.refresh()

    assert result["status"] == "NOT_READY", result
    assert result["error_code"] == "CONTROLLED_HOST_REVOKED"
    assert len(case.worker_markers) == len(case.worker_elapsed) == 1
    assert case.worker_markers[0].is_file(), "the controlled child entered the actual Session.get seam"
    assert case.worker_elapsed[0] < 5.0, "parent cancellation must not wait for the blocked GET"
    assert [request["fqt"] for request in case.daily_calls] == ["0"]
    assert case.financial_transport.calls == case.settled_after_save == []
    assert case.runtime._issued_snapshots == {}
    assert list(case.store.import_dir.glob("*.json")) == []
    usage = _usage(case)
    assert usage.used_calls == usage.indeterminate_calls == 1
    assert usage.dispatched_calls == usage.failed_calls == usage.succeeded_calls == 0
    assert {child.pid for child in multiprocessing.active_children()} <= children_before
