from __future__ import annotations

from datetime import datetime, timedelta, timezone
from http.client import HTTPConnection
import json
import threading
import time
from uuid import uuid4

import pytest

from aq_next.desktop import start_host_exit_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_runtime_resources import build_product_runtime_resources
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.workbench import Workbench
from test_paper_bootstrap_bounded_close import _ControlledBacktestRunner


def _shutdown_fixture_backend(backend):
    """Test-only cleanup; production Host exit uses its issued owner path."""
    if backend.thread.is_alive():
        backend.server.shutdown()
        backend.thread.join(timeout=2.0)
    backend.server.server_close()


def _post(port, path, payload, csrf):
    connection = HTTPConnection("127.0.0.1", port, timeout=12.0)
    try:
        raw = json.dumps(payload).encode()
        connection.request(
            "POST", path, body=raw,
            headers={
                "Host": f"127.0.0.1:{port}",
                "Origin": f"http://127.0.0.1:{port}",
                "X-AQN-CSRF": csrf,
                "Content-Type": "application/json",
                "Content-Length": str(len(raw)),
            },
        )
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


def test_pre_fence_waits_for_real_profile_handler_and_rejects_new_profile_route(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import bootstrap_workbench_for, create_bootstrap_application

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = None
    entered = threading.Event()
    release = threading.Event()
    connection = None
    try:
        backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        workbench = bootstrap_workbench_for(bootstrap)
        original_status = workbench.status

        def blocked_status():
            entered.set()
            assert release.wait(3.0)
            return original_status()

        monkeypatch.setattr(workbench, "status", blocked_status)
        port = backend.server.server_address[1]
        connection = HTTPConnection("127.0.0.1", port, timeout=4.0)

        first_response = {}

        def first_request():
            connection.request("GET", "/api/workbench", headers={"Host": f"127.0.0.1:{port}"})
            response = connection.getresponse()
            first_response["status"] = response.status
            first_response["body"] = response.read()

        request_thread = threading.Thread(target=first_request, daemon=True)
        request_thread.start()
        assert entered.wait(2.0)
        busy = owner.request_host_exit(timeout_seconds=0.2)
        close_id = busy["close_id"]
        assert busy["state"] in {"PREPARING", "BUSY"}
        assert busy["phase"] == "ROUTE_FENCE"
        assert busy["active_profile_handlers"] == 1
        assert busy["bootstrap"] is None

        second = HTTPConnection("127.0.0.1", port, timeout=2.0)
        try:
            second.request("GET", "/api/workbench", headers={"Host": f"127.0.0.1:{port}"})
            denied = second.getresponse()
            assert denied.status == 503
            assert json.loads(denied.read())["code"] == "PAPER_HOST_EXIT_FENCED"
        finally:
            second.close()
        release.set()
        request_thread.join(timeout=2.0)
        assert not request_thread.is_alive()
        assert first_response["status"] == 200

        retry = owner.retry_host_exit(close_id=close_id, timeout_seconds=2.0)
        assert retry["state"] == "BLOCKED_PRECONDITION"
        assert retry["bootstrap"]["generation"] is None
        assert retry["route_state"] == "OPEN"
        assert owner.cancel_before_generation(close_id=close_id)["state"] == "OPEN"
    finally:
        release.set()
        if connection is not None:
            connection.close()
        if backend is not None:
            _shutdown_fixture_backend(backend)
        bootstrap.close()
        lease.close()


def test_original_temp_profile_user_pause_lease_and_real_http_exit_chain(tmp_path, monkeypatch):
    """CONTROLLED: original Paper owners, same Lease ticket, real local HTTP shutdown."""
    profile = tmp_path / "controlled-temp-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_TEMP_PROFILE")

    def resource_factory(profile_path, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile_path,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    bootstrap = create_bootstrap_application(profile, lease, resource_factory=resource_factory)
    workbench = None
    backend = owner = None
    shutdown_release = threading.Event()
    unflushed_finish_entered = threading.Event()
    unflushed_finish_release = threading.Event()
    unflushed_confirm_threads = []
    try:
        workbench = __import__("aq_next.paper_bootstrap", fromlist=["bootstrap_workbench_for"]).bootstrap_workbench_for(bootstrap)
        workbench.execute("initialize_account", {"command_key": "host-exit-init", "initial_cash": "100000.00"})
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "controlled-unavailable-model",
            "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
            "trading_days": [
                (point.date() + timedelta(days=1)).isoformat(),
                (point.date() + timedelta(days=2)).isoformat(),
            ],
            "data_binding_id": "CONTROLLED_TEMP_PROFILE",
            "clock_binding_id": "system-clock",
        }
        derived = workbench.execute("derive_account_configuration", {"minimal": minimal})["configuration"]
        workbench.execute("configure_account", {"command_key": "host-exit-config", "configuration": derived})
        workbench.execute("assemble_account", {"command_key": "host-exit-assemble"})
        opened = workbench.execute("open_paper_application", {"command_key": "host-exit-open"})
        assert opened["host_origin"] == "OPENED_NOW"

        app = bootstrap.paper_application
        assert app._profile_lease is lease
        assert app._runtime._session_store._profile_lease is lease
        assert type(app._runtime._ledger).__name__ == "PaperLedgerStore"
        assert app._runtime._session_store.verify_context(
            ledger_state=app._runtime.read_ledger(),
            strategy_version=app._runtime._strategy_version,
            jobs_path=app._runtime._coordinator.jobs_path,
        ) == app._runtime._session_metadata
        close_calls = {"bootstrap": 0, "lease": 0}
        original_bootstrap_close = bootstrap.begin_close_bounded
        original_lease_close = lease.begin_close_bounded

        def counted_bootstrap_close(**kwargs):
            close_calls["bootstrap"] += 1
            return original_bootstrap_close(**kwargs)

        def counted_lease_close(**kwargs):
            close_calls["lease"] += 1
            return original_lease_close(**kwargs)

        monkeypatch.setattr(bootstrap, "begin_close_bounded", counted_bootstrap_close)
        monkeypatch.setattr(lease, "begin_close_bounded", counted_lease_close)

        workbench.status()
        delegated = workbench._delegated_workbench
        runner = _ControlledBacktestRunner()
        monkeypatch.setattr(delegated, "_backtest_runner", lambda: runner)
        ledger_reads = []
        worker_ref = {"record": None}
        original_read_ledger = app._runtime.read_ledger

        def traced_read_ledger():
            ledger = original_read_ledger()
            record = worker_ref["record"]
            worker_thread = record.get("thread") if type(record) is dict else None
            scope = record.get("lease_scope_status") if type(record) is dict else None
            ledger_reads.append({
                "ledger": ledger,
                "scheduler_alive": bool(app._scheduler_thread and app._scheduler_thread.is_alive()),
                "research_alive": bool(app._research_thread and app._research_thread.is_alive()),
                "workbench_alive": bool(worker_thread and worker_thread.is_alive()),
                "workbench_scope": scope,
                "scheduler_state": app._scheduler._process_state,
            })
            return ledger

        monkeypatch.setattr(app._runtime, "read_ledger", traced_read_ledger)
        app.start_scheduler()
        assert app._scheduler_thread is not None and app._scheduler_thread.is_alive()
        launched = workbench.execute(
            "backtest_run",
            {
                "symbols": ["600519"],
                "start_date": "2026-10-01",
                "end_date": "2026-10-02",
                "initial_cash": "10000.00",
                "clock_speed": 1,
            },
        )
        assert launched["backtest_id"] == runner._ticket.backtest_id
        assert runner.started.wait(2.0)
        worker_record = delegated._close_workers[runner._ticket.backtest_id]
        worker_ref["record"] = worker_record
        assert worker_record["thread"].is_alive()
        assert worker_record["lease_scope_status"] == "ACTIVE"
        paused = workbench.execute("pause", {"command_key": "host-exit-user-pause"})
        assert paused["runtime"]["new_enabled"] is False
        preclose = app._runtime.read_ledger()
        assert preclose["new_enabled"] is False
        assert app._close_hint_matches(preclose, app._scheduler.status())

        backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        port = backend.server.server_address[1]
        handler = backend.server.RequestHandlerClass
        csrf = handler._aqn_csrf_token
        request_status, raw = _post(port, "/api/host-exit/request", {"timeout_seconds": 20.0}, csrf)
        assert request_status == 200, raw
        host_status = json.loads(raw)
        close_id = host_status["close_id"]
        assert host_status["state"] == "READY_FOR_HOST_EXIT", json.dumps(host_status, sort_keys=True)
        assert host_status["lease_state"] == "RELEASED"
        assert host_status["route_state"] == "FENCED"
        assert host_status["active_profile_handlers"] == 0
        assert host_status["bootstrap"]["state"] == "CLOSED"
        assert host_status["bootstrap"]["pending_paper_orders"] == 0
        assert close_calls == {"bootstrap": 1, "lease": 1}
        assert app._scheduler_thread.is_alive() is False
        assert app._research_thread.is_alive() is False
        assert worker_record["thread"].is_alive() is False
        assert worker_record["lease_scope_status"] == "EXITED"
        assert runner.status(runner._ticket.backtest_id)["status"] == "STOPPED"
        assert any(
            row["scheduler_alive"] is False
            and row["research_alive"] is False
            and row["workbench_alive"] is False
            and row["workbench_scope"] == "EXITED"
            and row["scheduler_state"] == "RUNNING"
            and row["ledger"].get("new_enabled") is False
            for row in ledger_reads
        )
        assert app._runtime._session_store._profile_lease is lease

        from aq_next.paper_host_lifecycle import HostExitError
        with pytest.raises(HostExitError) as failure:
            owner.confirm_http_exit(
                close_id=close_id, timeout_seconds=5.0,
                request_thread=threading.current_thread(),
            )
        assert failure.value.code == "PAPER_HOST_EXIT_CONFIRM_CONTEXT_INVALID"
        assert owner.host_exit_status(close_id=close_id)["state"] == "READY_FOR_HOST_EXIT"
        replayed_ready = owner.retry_host_exit(close_id=close_id, timeout_seconds=2.0)
        assert replayed_ready["state"] == "READY_FOR_HOST_EXIT"
        assert close_calls == {"bootstrap": 1, "lease": 1}

        original_flush_witness = owner.confirm_response_flushed
        monkeypatch.setattr(owner, "confirm_response_flushed", lambda _thread: None)
        handler_class = backend.server.RequestHandlerClass
        original_handler_finish = handler_class.finish

        def hold_unflushed_confirmation_after_handler_finish(handler):
            original_handler_finish(handler)
            if (getattr(handler, "path", None) == "/api/host-exit/confirm"
                    and not unflushed_confirm_threads):
                unflushed_confirm_threads.append(threading.current_thread())
                unflushed_finish_entered.set()
                assert unflushed_finish_release.wait(3.0)

        monkeypatch.setattr(handler_class, "finish", hold_unflushed_confirmation_after_handler_finish)
        unobserved_status, unobserved_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 5.0}, csrf,
        )
        assert unobserved_status == 202, unobserved_raw
        assert unflushed_finish_entered.wait(2.0)
        original_unflushed_thread = unflushed_confirm_threads[0]
        assert original_unflushed_thread.is_alive()
        original_unflushed_deadline = owner._http_deadline.expires_at
        assert owner._confirm_thread is original_unflushed_thread
        assert owner._http_worker is None
        status_only, status_only_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 0.5}, csrf,
        )
        assert status_only == 202, status_only_raw
        with owner._guard:
            assert owner._confirm_thread is original_unflushed_thread
            assert owner._http_deadline.expires_at == original_unflushed_deadline
            assert owner._http_worker is None
            assert owner._http_shutdown_started is False
        assert original_unflushed_thread.is_alive()
        unflushed_finish_release.set()
        original_unflushed_thread.join(timeout=2.0)
        assert not original_unflushed_thread.is_alive()
        deadline = time.monotonic() + 2.0
        unobserved = owner.host_exit_status(close_id=close_id)
        while unobserved["active_http_handlers"] != 0 and time.monotonic() < deadline:
            time.sleep(0.02)
            unobserved = owner.host_exit_status(close_id=close_id)
        assert unobserved["state"] == "HTTP_DRAINING"
        assert unobserved["phase"] == "HTTP_REPLY_PENDING"
        assert unobserved["active_http_handlers"] == 0
        assert unobserved["http_worker_alive"] is False

        monkeypatch.setattr(handler_class, "finish", original_handler_finish)
        monkeypatch.setattr(owner, "confirm_response_flushed", original_flush_witness)
        original_shutdown = backend.server.shutdown
        shutdown_entered = threading.Event()
        shutdown_calls = []

        def delayed_shutdown():
            shutdown_calls.append(threading.current_thread())
            shutdown_entered.set()
            assert shutdown_release.wait(3.0)
            return original_shutdown()

        monkeypatch.setattr(backend.server, "shutdown", delayed_shutdown)
        confirm_status, confirm_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 0.3}, csrf,
        )
        assert confirm_status == 202, confirm_raw
        confirm_status_body = json.loads(confirm_raw)
        assert confirm_status_body["state"] == "HTTP_DRAINING"
        assert confirm_status_body["phase"] == "HTTP_REPLY_PENDING"
        assert shutdown_entered.wait(2.0)
        time.sleep(0.4)
        draining = owner.host_exit_status(close_id=close_id)
        assert draining["state"] == "HTTP_DRAINING"
        assert draining["http_worker_alive"] is True
        assert draining["remaining_seconds"] == 0.0
        assert backend.thread.is_alive()

        duplicate_status, duplicate_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 2.0}, csrf,
        )
        assert duplicate_status == 202, duplicate_raw
        assert len(shutdown_calls) == 1
        repeated = owner.host_exit_status(close_id=close_id)
        assert repeated["state"] == "HTTP_DRAINING"
        assert repeated["remaining_seconds"] == 0.0
        shutdown_release.set()

        previous_http_worker = owner._http_worker
        assert previous_http_worker is not None
        previous_http_worker.join(timeout=2.0)
        assert not previous_http_worker.is_alive()
        backend.thread.join(timeout=2.0)
        assert not backend.thread.is_alive()
        deadline = time.monotonic() + 2.0
        while owner._actual_request_threads() != () and time.monotonic() < deadline:
            time.sleep(0.01)
        assert owner._actual_request_threads() == ()
        continued = owner.retry_host_exit(close_id=close_id, timeout_seconds=2.0)
        assert continued["close_id"] == close_id
        assert len(shutdown_calls) == 1, "continuation must not call shutdown again"

        deadline = time.monotonic() + 7.0
        closed = owner.host_exit_status(close_id=close_id)
        while closed["state"] != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.02)
            closed = owner.host_exit_status(close_id=close_id)
        assert closed["state"] == "CLOSED", closed
        assert closed["route_state"] == "DRAINED"
        assert closed["lease_state"] == "RELEASED"
        assert closed["host_worker_alive"] is False
        assert closed["http_worker_alive"] is False
        assert closed["active_http_handlers"] == 0
        assert bootstrap._paper_application is None
        assert lease._fd == -1
    finally:
        shutdown_release.set()
        unflushed_finish_release.set()
        if backend is not None and owner is not None:
            try:
                status = owner.host_exit_status()
            except Exception:
                status = None
            if status is not None and status["state"] not in {"CLOSED", "READY_FOR_HOST_EXIT", "HTTP_DRAINING"}:
                try:
                    _shutdown_fixture_backend(backend)
                except Exception:
                    pass
        if lease._fd >= 0 and getattr(bootstrap, "_close_generation", None) is None:
            bootstrap.close()
            lease.close()


def test_dead_confirm_wait_driver_allows_explicit_pre_shutdown_retry(tmp_path, monkeypatch):
    """A dead timed-out driver may continue only after its real confirm handler exits."""
    profile = tmp_path / "confirm-timeout-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_CONFIRM_TIMEOUT")

    def resource_factory(profile_path, configuration, *, profile_lease):
        return build_product_runtime_resources(
            profile_path,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    bootstrap = create_bootstrap_application(profile, lease, resource_factory=resource_factory)
    backend = owner = None
    held_finish_entered = threading.Event()
    held_finish_release = threading.Event()
    held_confirm_threads = []
    shutdown_calls = []
    try:
        from aq_next.paper_bootstrap import bootstrap_workbench_for

        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute("initialize_account", {"command_key": "confirm-timeout-init", "initial_cash": "100000.00"})
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "controlled-unavailable-model",
            "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
            "trading_days": [
                (point.date() + timedelta(days=1)).isoformat(),
                (point.date() + timedelta(days=2)).isoformat(),
            ],
            "data_binding_id": "CONTROLLED_CONFIRM_TIMEOUT",
            "clock_binding_id": "system-clock",
        }
        derived = workbench.execute("derive_account_configuration", {"minimal": minimal})["configuration"]
        workbench.execute("configure_account", {"command_key": "confirm-timeout-config", "configuration": derived})
        workbench.execute("assemble_account", {"command_key": "confirm-timeout-assemble"})
        opened = workbench.execute("open_paper_application", {"command_key": "confirm-timeout-open"})
        assert opened["host_origin"] == "OPENED_NOW"
        paused = workbench.execute("pause", {"command_key": "confirm-timeout-user-pause"})
        assert paused["runtime"]["new_enabled"] is False

        backend, owner = start_host_exit_backend(bootstrap=bootstrap, profile_lease=lease)
        port = backend.server.server_address[1]
        handler_class = backend.server.RequestHandlerClass
        csrf = handler_class._aqn_csrf_token
        status, raw = _post(port, "/api/host-exit/request", {"timeout_seconds": 20.0}, csrf)
        assert status == 200, raw
        ready = json.loads(raw)
        assert ready["state"] == "READY_FOR_HOST_EXIT"
        assert ready["lease_state"] == "RELEASED"
        close_id = ready["close_id"]

        original_finish = handler_class.finish

        def hold_after_real_confirm_finish(handler):
            original_finish(handler)
            if (getattr(handler, "path", None) == "/api/host-exit/confirm"
                    and not held_confirm_threads):
                held_confirm_threads.append(threading.current_thread())
                held_finish_entered.set()
                assert held_finish_release.wait(3.0)

        monkeypatch.setattr(handler_class, "finish", hold_after_real_confirm_finish)
        original_shutdown = backend.server.shutdown

        def counted_shutdown():
            shutdown_calls.append(threading.current_thread())
            return original_shutdown()

        monkeypatch.setattr(backend.server, "shutdown", counted_shutdown)
        confirm_status, confirm_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 0.45}, csrf,
        )
        assert confirm_status == 202, confirm_raw
        assert held_finish_entered.wait(2.0)
        confirm_thread = held_confirm_threads[0]
        assert confirm_thread.is_alive()
        with owner._guard:
            original_deadline = owner._http_deadline.expires_at
            first_driver = owner._http_worker
            assert first_driver is not None and first_driver.is_alive()
            assert confirm_thread is owner._confirm_thread
            assert confirm_thread in owner._confirm_flushed
            assert owner._http_shutdown_started is False

        live_driver_retry = owner.retry_host_exit(close_id=close_id, timeout_seconds=2.0)
        assert live_driver_retry["state"] == "HTTP_DRAINING"
        with owner._guard:
            assert owner._http_worker is first_driver
            assert owner._http_deadline.expires_at == original_deadline
            assert owner._http_shutdown_started is False

        first_driver.join(timeout=2.0)
        assert not first_driver.is_alive()
        assert confirm_thread.is_alive()
        timed_out = owner.host_exit_status(close_id=close_id)
        assert timed_out["state"] == "HTTP_DRAINING"
        assert timed_out["reason_code"] == "PAPER_HOST_EXIT_TIMEOUT"
        assert timed_out["remaining_seconds"] == 0.0
        assert timed_out["http_worker_alive"] is False

        duplicate_status, duplicate_raw = _post(
            port, "/api/host-exit/confirm",
            {"close_id": close_id, "timeout_seconds": 2.0}, csrf,
        )
        assert duplicate_status == 202, duplicate_raw
        duplicate = json.loads(duplicate_raw)
        assert duplicate["state"] == "HTTP_DRAINING"
        with owner._guard:
            assert owner._confirm_thread is confirm_thread
            assert owner._http_worker is first_driver
            assert owner._http_deadline.expires_at == original_deadline
            assert owner._http_shutdown_started is False
            assert len(owner._http_workers) == 1
        assert confirm_thread.is_alive()
        assert shutdown_calls == []

        held_finish_release.set()
        confirm_thread.join(timeout=2.0)
        assert not confirm_thread.is_alive()
        monkeypatch.setattr(handler_class, "finish", original_finish)
        request_deadline = time.monotonic() + 2.0
        while owner._actual_request_threads() != () and time.monotonic() < request_deadline:
            time.sleep(0.01)
        assert owner._actual_request_threads() == ()

        continued = owner.retry_host_exit(close_id=close_id, timeout_seconds=2.0)
        assert continued["close_id"] == close_id
        assert len(shutdown_calls) == 1
        assert owner._http_worker is not first_driver
        assert not first_driver.is_alive()
        deadline = time.monotonic() + 5.0
        closed = owner.host_exit_status(close_id=close_id)
        while closed["state"] != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.01)
            closed = owner.host_exit_status(close_id=close_id)
        assert closed["state"] == "CLOSED", closed
        assert not backend.thread.is_alive()
        assert closed["route_state"] == "DRAINED"
        assert closed["lease_state"] == "RELEASED"
        assert closed["http_worker_alive"] is False
        assert closed["active_http_handlers"] == 0
        assert bootstrap._paper_application is None
        assert lease._fd == -1
    finally:
        held_finish_release.set()
        if backend is not None and owner is not None:
            try:
                status = owner.host_exit_status()
            except Exception:
                status = None
            if status is not None and status["state"] not in {"CLOSED", "READY_FOR_HOST_EXIT", "HTTP_DRAINING"}:
                try:
                    _shutdown_fixture_backend(backend)
                except Exception:
                    pass
        if lease._fd >= 0 and getattr(bootstrap, "_close_generation", None) is None:
            bootstrap.close()
            lease.close()

