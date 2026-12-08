"""Controlled App cancellation of a real spawned EF source request.

Only the child HTTP transport, source time and explicit entitlement are
controlled. The original App worker, resource binding, DATA guard, producer
and child admission/reaping protocol remain in use.
"""
from datetime import datetime, timedelta
from functools import partial
import multiprocessing
import os
import subprocess
from threading import Event, Thread
import time

import pytest

import aq_next.data.free_market_data as daily
import aq_next.data.observed_financials as financial
import aq_next.paper_runtime_resources as resources_module
from test_source_refresh_first_use_integration import AT, SYMBOL, _open_original_app


def _blocked_wire_entry(connection, query, timeout_seconds, *, started, calls, child_pid):
    """Spawn imports this function; no live parent owner crosses the pipe."""
    child_pid.value = os.getpid()
    import requests
    from aq_next.data.analysis_efinance_worker import _efinance_worker_entry

    def blocked_get(_session, url, **kwargs):
        assert url == daily._EASTMONEY_HISTORY_URL
        assert kwargs["params"]["secid"] == "1.600000"
        assert kwargs["params"]["fqt"] == "0"
        assert kwargs["verify"] is True and kwargs["allow_redirects"] is False
        with calls.get_lock():
            calls.value += 1
        child_pid.value = os.getpid()
        started.set()  # Original parent ACK has admitted this wire attempt.
        Event().wait(60)
        raise AssertionError("the blocked child was not terminated")

    original_get = requests.Session.get
    requests.Session.get = blocked_get
    try:
        _efinance_worker_entry(connection, query, timeout_seconds)
    finally:
        requests.Session.get = original_get


@pytest.mark.parametrize("action", ["PAUSE", "CLOSE"])
def test_app_cancels_blocked_ef_child_before_any_following_source(tmp_path, monkeypatch, action):
    from aq_next.data import analysis_efinance_worker as ef_worker

    context = multiprocessing.get_context("spawn")
    entered, calls, child_pid = context.Event(), context.Value("i", 0), context.Value("i", 0)
    source_time = [0.0]

    class SourceDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = AT + timedelta(seconds=source_time[0])
            return value if tz is None else value.astimezone(tz)

    def ntp_transport(command, **kwargs):
        assert command[0] == "w32tm" and kwargs.get("shell") is False
        return subprocess.CompletedProcess(command, 0, stdout=b"11:00:00, +0.000s\n", stderr=b"")

    def no_financial_request(*_args, **_kwargs):
        raise AssertionError("cancellation allowed a later financial request")

    def entitlement(request):
        assert request["instrument_id"] == SYMBOL
        assert request["analysis_instrument_ids"] == [SYMBOL]
        return {"scope": "CONTROLLED_EF_LIFECYCLE_ONLY", "provider_id": request["provider_id"],
                "provider_contract_id": request["provider_contract_id"], "rights_generation": "controlled-1"}

    monkeypatch.setattr(resources_module.subprocess, "run", ntp_transport)
    monkeypatch.setattr(daily, "datetime", SourceDateTime)
    monkeypatch.setattr(financial, "_run_bounded_financial_request", no_financial_request)
    monkeypatch.setattr(ef_worker, "_efinance_worker_entry", partial(
        _blocked_wire_entry, started=entered, calls=calls, child_pid=child_pid,
    ))
    app, resources, lease, bootstrap = _open_original_app(tmp_path, monkeypatch, monotonic=source_time)
    resources.analysis_source_preflight = entitlement
    worker = Thread(target=app._source_refresh_worker_loop, daemon=True, name="controlled-real-source-worker")
    app._source_thread = worker
    try:
        assert app.status()["status"] == "NOT_READY"
        ledger_before = app._runtime._ledger.snapshot()
        assert ledger_before["new_enabled"] is False
        assert app._scheduler.status()["plan_state"] == "ACTIVE"
        assert app._research_observation_clock().trusted is True
        worker.start()
        app._source_wake.set()
        if not entered.wait(8):
            import sys
            import traceback
            frame = sys._current_frames().get(worker.ident)
            pytest.fail(str({"report": app._source_refresh_status, "child_pid": child_pid.value,
                             "children": [(item.pid, item.name) for item in multiprocessing.active_children()],
                             "source_stack": traceback.format_stack(frame) if frame else []}))
        pid = child_pid.value
        assert pid > 0 and calls.value == 1
        assert pid in {child.pid for child in multiprocessing.active_children()}
        assert app._source_refresh_dispatch_claimed and not app._source_dispatch_idle.is_set()
        lease.assert_owner()

        started_at = time.monotonic()
        if action == "PAUSE":
            app.control("controlled-blocked-ef-pause", "PAUSE")
            assert app._source_dispatch_idle.wait(4), app._source_refresh_status
        else:
            app.close()
            assert app._closed and not worker.is_alive()
        assert time.monotonic() - started_at < 5
        assert pid not in {child.pid for child in multiprocessing.active_children()}
        assert calls.value == 1
        assert app._source_refresh_status["status"] == "BACKOFF"
        assert app._source_refresh_status["reason_code"] == {
            "PAUSE": "AUTO_RESEARCH_SUPERSEDED", "CLOSE": "SOURCE_REFRESH_CONTEXT_CHANGED",
        }[action]
        assert app._source_refresh_status["orders_created"] == 0
        assert app._runtime._issued_snapshots == {}
        assert resources.snapshot_store.list_model_input_candidates()["candidates"] == []
        # App.close joins the source and closes its resources; the original
        # caller still owns the Lease until Bootstrap/caller cleanup below.
        lease.assert_owner()
        if action == "PAUSE":
            assert app._scheduler.status()["plan_state"] == "PAUSED"
            assert app._scheduler.status()["last_task_key"] is None
            after = app._runtime._ledger.snapshot()
            for field in ("cash", "lots", "orders", "new_enabled"):
                assert after[field] == ledger_before[field]
            usage = resources.data_usage_status_reader()
            assert usage["used_calls"] == usage["indeterminate_calls"] == 1
            assert usage["succeeded_calls"] == usage["dispatched_calls"] == 0
    finally:
        app._source_stop.set()
        app._source_wake.set()
        if worker.ident is not None:
            worker.join(5)
        app.close()
        bootstrap.close()
        lease.close()
