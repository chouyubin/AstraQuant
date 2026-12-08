"""CONTROLLED_SYNTHETIC financial attempt guards; loopback only, no services."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta
import multiprocessing
import os
import threading
import time
from types import SimpleNamespace

import pytest

import aq_next.data.observed_financials as financials
from aq_next.data.observed_financials import (
    FinancialDataError, ObservedFinancials, _run_bounded_financial_request,
)
from test_observed_financials import _Transport, _at, _response, _row, _slow_http_server


class _Guard:
    def __init__(self, *, revoke_after_first=False):
        self.requests = []
        self.pending = []
        self.failures = []
        self.checks = []
        self.active = True
        self.revoke_after_first = revoke_after_first

    @contextmanager
    def __call__(self, request):
        self.requests.append(request)

        def assert_current():
            self.checks.append(request["instrument_id"])
            if not self.active:
                raise FinancialDataError("FINANCIAL_CONTROLLED_RIGHTS_REVOKED")

        try:
            yield assert_current
        except Exception as exc:
            self.failures.append(getattr(exc, "code", type(exc).__name__))
            raise
        else:
            # Only pending: the original snapshot owner settles after saving.
            self.pending.append(request["instrument_id"])
            if self.revoke_after_first:
                self.active = False


def test_cache_hit_does_not_enter_another_attempt_guard():
    now = [_at("2026-09-22T10:00:00")]
    guard = _Guard()
    transport = _Transport(_response())
    provider = ObservedFinancials(clock=lambda: now[0], transport=transport, attempt_guard=guard)
    first = provider.fetch(("600000.SH",))
    before = (len(guard.requests), len(guard.checks), len(guard.pending))
    now[0] += timedelta(minutes=1)

    cached = provider.fetch(("600000.SH",))

    assert cached.fetch_statuses[0].cache_status == "CACHE_HIT"
    assert cached.source_responses == first.source_responses
    assert (len(guard.requests), len(guard.checks), len(guard.pending)) == before
    assert before[0] == before[2] == 1
    assert len(transport.calls) == 1


def test_two_symbols_have_separate_public_attempt_scopes():
    now = _at("2026-09-22T10:00:00")
    guard = _Guard()
    transport = _Transport(_response(), _response([_row(SECUCODE="000001.SZ", SECURITY_CODE="000001")]))
    batch = ObservedFinancials(clock=lambda: now, transport=transport, attempt_guard=guard).fetch(
        ("600000.SH", "000001.SZ"),
    )

    assert len(batch.records) == len(transport.calls) == len(guard.requests) == 2
    assert guard.pending == ["CN.SH.600000", "CN.SZ.000001"]
    assert guard.failures == []
    for request in guard.requests:
        assert request["domain"] == request["price_basis"] == "FINANCIAL"
        assert request["operation"] == "FETCH_FINANCIAL_REPORTS"
        assert request["provider_id"] == financials.PROVIDER_ID
        assert request["provider_contract_id"] == financials.SOURCE_RESPONSE_CONTRACT
        assert request["scope"] == {"report_order": "REPORT_DATE_DESC", "max_rows": 16, "max_reports": 4}
        assert not {"headers", "params", "url", "token"}.intersection(request)


def test_revocation_between_symbols_prevents_second_transport_attempt():
    now = _at("2026-09-22T10:00:00")
    guard = _Guard(revoke_after_first=True)
    transport = _Transport(_response())
    batch = ObservedFinancials(clock=lambda: now, transport=transport, attempt_guard=guard).fetch(
        ("600000.SH", "000001.SZ"),
    )

    assert len(transport.calls) == 1
    assert guard.pending == ["CN.SH.600000"]
    assert guard.failures == ["FINANCIAL_ACQUISITION_NOT_READY"]
    assert {record.instrument_id for record in batch.records} == {"CN.SH.600000"}
    assert batch.fetch_statuses[1].failure_code == "FINANCIAL_ACQUISITION_NOT_READY"


def test_response_parse_failure_exits_guard_with_original_error_and_no_cache():
    now = _at("2026-09-22T10:00:00")
    guard = _Guard()
    provider = ObservedFinancials(
        clock=lambda: now, transport=_Transport(_response(raw=b"not-json")), attempt_guard=guard,
    )

    batch = provider.fetch(("600000.SH",))

    assert guard.pending == []
    assert guard.failures == ["FINANCIAL_JSON_INVALID"]
    assert batch.records == batch.source_responses == ()
    assert provider._observations == {}


def test_host_guard_entry_failure_becomes_financial_gap_without_exception_text():
    now = _at("2026-09-22T10:00:00")
    transport = _Transport()

    class HostRejected(RuntimeError):
        code = "CONTROLLED_OWNER_REVOKED"

    @contextmanager
    def reject(_request):
        raise HostRejected("CONTROLLED_SYNTHETIC-private-diagnostic")
        yield  # pragma: no cover

    batch = ObservedFinancials(clock=lambda: now, transport=transport, attempt_guard=reject).fetch(("600000.SH",))

    assert batch.records == ()
    assert batch.fetch_statuses[0].failure_code == "FINANCIAL_ACQUISITION_NOT_READY"
    assert "private-diagnostic" not in repr(batch)
    assert transport.calls == []


def test_default_transport_forwards_live_callback_only_to_parent_runner(monkeypatch):
    now = _at("2026-09-22T10:00:00")
    guard = _Guard()
    captured = []

    def parent_runner(url, params, *, deadline_monotonic, monotonic, assert_current):
        captured.append((url, deadline_monotonic, assert_current))
        assert callable(assert_current)
        assert_current()
        return _response()

    monkeypatch.setattr(financials, "_run_bounded_financial_request", parent_runner)
    batch = ObservedFinancials(clock=lambda: now, attempt_guard=guard).fetch(("600000.SH",))

    assert len(batch.records) == len(captured) == 1
    assert guard.pending == ["CN.SH.600000"]
    assert len(guard.checks) == 2  # Pre-wire handshake and after parse, never before spawn.


def _close_loopback(server, thread, stop):
    stop.set()
    server.shutdown()
    server.server_close()
    thread.join(1.0)


def test_spawn_worker_denied_parent_ack_has_no_wire_call_and_is_reaped():
    children_before = {child.pid for child in multiprocessing.active_children()}
    server, thread, stop, wire, _ = _slow_http_server("fast")
    callback_pids = []
    local_lock = threading.Lock()  # Deliberately not picklable into a spawned child.

    def reject():
        with local_lock:
            callback_pids.append(os.getpid())
        raise FinancialDataError("FINANCIAL_CONTROLLED_RIGHTS_REVOKED")

    try:
        with pytest.raises(FinancialDataError, match="FINANCIAL_ACQUISITION_NOT_READY"):
            _run_bounded_financial_request(
                f"http://127.0.0.1:{server.server_port}/financials", {},
                deadline_monotonic=time.monotonic() + 5.0, assert_current=reject,
            )
        assert callback_pids == [os.getpid()]
        assert not wire.is_set()
    finally:
        _close_loopback(server, thread, stop)
    assert {child.pid for child in multiprocessing.active_children()} <= children_before


def test_spawn_worker_calls_parent_check_before_single_allowed_wire_request():
    server, thread, stop, wire, _ = _slow_http_server("fast")
    checks = []
    local_lock = threading.Lock()

    def allow():
        with local_lock:
            assert not wire.is_set()
            checks.append(os.getpid())

    try:
        response = _run_bounded_financial_request(
            f"http://127.0.0.1:{server.server_port}/financials", {},
            deadline_monotonic=time.monotonic() + 5.0, assert_current=allow,
        )
        assert checks == [os.getpid()]
        assert wire.is_set()
        assert response.body == b"{}"
    finally:
        _close_loopback(server, thread, stop)


def test_deadline_expiring_during_parent_check_never_sends_ack_or_request():
    server, thread, stop, wire, _ = _slow_http_server("fast")
    deadline = time.monotonic() + 2.0
    checked = []

    def too_late():
        checked.append(True)
        time.sleep(max(0.0, deadline - time.monotonic()))

    try:
        with pytest.raises(FinancialDataError, match="FINANCIAL_DEADLINE_EXCEEDED"):
            _run_bounded_financial_request(
                f"http://127.0.0.1:{server.server_port}/financials", {},
                deadline_monotonic=deadline, assert_current=too_late,
            )
        assert checked == [True]
        assert not wire.is_set()
    finally:
        _close_loopback(server, thread, stop)


def test_default_worker_ack_rejection_settles_original_data_reservation_as_failed(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    from aq_next.data.analysis_snapshot_acquisition import (
        AnalysisSnapshotAcquisitionError, AnalysisSnapshotAttemptGuard,
    )
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.ledger import ClockReading
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.providers.data import DataUsageCapability
    from aq_next.runtime import _ResearchRuntime

    now = _at("2026-10-24T11:00:00")
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    runtime = object.__new__(_ResearchRuntime)
    runtime._snapshot_store = store
    runtime.profile_lease = lease
    clock = lambda: ClockReading(now, now, "CONTROLLED_FINANCIAL_ACK_CLOCK")
    owner = ObservedPaperMarketData(("600000.SH",), clock)
    owner.bind_runtime(runtime)
    budget = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=lease)
    state = SimpleNamespace(worker_started=False, preflights=0, parent_runs=0)
    account = "CONTROLLED_FINANCIAL_ACK_ACCOUNT"
    grant_id = account + ":data-source-usage"

    def preflight(_request):
        state.preflights += 1
        if state.worker_started:
            raise AnalysisSnapshotAcquisitionError("CONTROLLED_FINANCIAL_ACK_REVOKED")
        return {"provider_id": "CONTROLLED_SYNTHETIC_FINANCIAL", "configuration_digest": "c" * 64}

    def capability_factory(*, source_config, max_input_bytes):
        return DataUsageCapability.after_entitlement_preflight(
            store=budget, grant_id=grant_id, grant_version=1, account_id=account,
            source_config=source_config, max_input_bytes=max_input_bytes,
        )

    def verify_clock(reading):
        assert reading == clock()

    guard = AnalysisSnapshotAttemptGuard(
        owner=owner, instrument_ids=("CN.SH.600000",), request_id="CONTROLLED_FINANCIAL_ACK",
        assert_current=lease.assert_owner, preflight_data_usage=preflight,
        data_usage_capability_factory=capability_factory, verify_source_clock=verify_clock,
    )
    original_runner = financials._run_bounded_financial_request
    server, thread, stop, wire, _ = _slow_http_server("fast")
    children_before = {child.pid for child in multiprocessing.active_children()}

    def run_on_loopback(url, params, *, deadline_monotonic, monotonic, assert_current):
        assert url == financials.ENDPOINT
        state.worker_started = True
        state.parent_runs += 1
        return original_runner(
            f"http://127.0.0.1:{server.server_port}/financials", params,
            deadline_monotonic=min(deadline_monotonic, time.monotonic() + 5.0),
            monotonic=monotonic, assert_current=assert_current,
        )

    monkeypatch.setattr(financials, "_run_bounded_financial_request", run_on_loopback)
    try:
        batch = ObservedFinancials(clock=lambda: now, attempt_guard=guard).fetch(("600000.SH",))

        assert state.parent_runs == 1 and state.preflights == 3
        assert not wire.is_set()
        assert batch.records == batch.source_responses == ()
        assert batch.fetch_statuses[0].failure_code == "FINANCIAL_ACQUISITION_NOT_READY"
        usage = DataUsageCapability.read_persisted_usage_status(
            store=budget, grant_id=grant_id, grant_version=1, account_id=account,
        )
        assert usage.used_calls == usage.failed_calls == 1
        assert usage.dispatched_calls == usage.succeeded_calls == usage.indeterminate_calls == 0
        assert len(guard.pending) == 1
        assert guard.pending[0]["settled"] and not guard.pending[0]["started"]
        assert not store.import_dir.exists()
    finally:
        _close_loopback(server, thread, stop)
        guard.finish(success=False)
    assert {child.pid for child in multiprocessing.active_children()} <= children_before
