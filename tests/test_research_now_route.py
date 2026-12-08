"""CONTROLLED real Bootstrap -> Workbench -> application -> scheduler seams.

Resources supply a bounded clock and no usable snapshot. These tests produce
no external model calls or natural Paper evidence.
"""
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
import json
import re
import sqlite3
from threading import Event, Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.paper_bootstrap import create_bootstrap_application, bootstrap_workbench_for
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_bootstrap
from aq_next.workbench import RoundCooldownError
from test_paper_start_application import _assembled_profile, _ready_resource_factory


@contextmanager
def started(tmp_path, *, block_snapshot=False):
    profile = _assembled_profile(tmp_path)
    lease = ProfileLease.acquire(profile)
    resources = []
    entered, finish = Event(), Event()
    factory = _ready_resource_factory()

    def controlled_factory(path, configuration, *, profile_lease):
        result = factory(path, configuration, profile_lease=profile_lease)
        result.ledger_clock.value = "2026-09-15T09:59:00+08:00"
        if block_snapshot:
            def missing_snapshot(_task):
                entered.set()
                assert finish.wait(5), "test must release the controlled snapshot callback"
                return None
            result.snapshot_resolver = missing_snapshot
        resources.append(result)
        return result

    bootstrap = create_bootstrap_application(profile, lease, resource_factory=controlled_factory)
    try:
        assert bootstrap.start_paper_application(command_key="start-controlled-request")["status"] == "STARTED"
        yield bootstrap, bootstrap_workbench_for(bootstrap), resources[0].ledger_clock, entered, finish
    finally:
        finish.set()
        bootstrap.close()
        lease.close()


def test_research_now_uses_trusted_clock_and_cooldown_without_graph_or_new_round(tmp_path):
    with started(tmp_path) as (bootstrap, bench, _clock, _entered, _finish):
        app = bootstrap.paper_application
        assert app.graph_runner is None
        before = app._scheduler.status()
        with pytest.raises(RoundCooldownError) as error:
            bench.execute("research_now", {"command_key": "early"})
        assert error.value.next_run_at == "2026-09-15T10:00:00+08:00"
        assert app._scheduler.status()["last_task"] is None
        assert app._runtime._ledger.snapshot()["orders"] == {}
        assert before["next_task_key"] == app._scheduler.status()["next_task_key"]


def test_repeated_due_requests_wake_one_existing_worker_then_reuse_its_durable_task(tmp_path):
    with started(tmp_path, block_snapshot=True) as (bootstrap, bench, clock, entered, finish):
        app = bootstrap.paper_application
        clock.value = "2026-09-15T10:00:01+08:00"
        with app._lock:
            first = bench.execute("research_now", {"command_key": "due-1"})
            second = bench.execute("research_now", {"command_key": "due-2"})
            assert first == second
            assert first["status"] == "PENDING_TICK"
            assert "round_key" not in first
        assert entered.wait(3)
        # A running request must not wait on the application lock held by research.
        bench = bootstrap_workbench_for(bootstrap)  # its first request, no cached delegate
        reused = bench.execute("research_now", {"command_key": "during-run"})
        persisted = app._scheduler.status()["last_task"]
        assert reused == {"reused": True, "round_key": persisted["task_key"], "status": "RUNNING"}
        assert reused["round_key"] == first["task_key"]
        with sqlite3.connect(app._scheduler.path) as db:
            assert db.execute("SELECT COUNT(*) FROM events WHERE kind='TASK_STARTED'").fetchone()[0] == 1
        assert app._runtime._ledger.snapshot()["orders"] == {}
        finish.set()


def test_research_now_validates_request_and_keeps_pause_and_window_effective(tmp_path):
    with started(tmp_path) as (bootstrap, bench, _clock, _entered, _finish):
        app = bootstrap.paper_application
        with pytest.raises(ValueError, match="RESEARCH_NOW_REQUEST_INVALID"):
            bench.execute("research_now", {"command_key": "shape", "task_id": "forged"})
        hub = app._ensure_risk_hub()
        account = app.spec.account_id
        hub["risk_store"].save(account, 1, {"rules": {"trading_window": {"start": "10:00", "end": "11:00"}}}, confirmation="USER_INTENT")
        with pytest.raises(RuntimeError, match="TRADING_WINDOW_CLOSED"):
            bench.execute("research_now", {"command_key": "outside"})
        app.control("pause-request", "PAUSE")
        with pytest.raises(RuntimeError, match="RESEARCH_NOW_NOT_RUNNING"):
            bench.execute("research_now", {"command_key": "paused"})
        assert app._scheduler.status()["last_task"] is None
        assert app._runtime._ledger.snapshot()["new_enabled"] is False


def test_actual_bootstrap_http_cooldown_has_409_and_next_time(tmp_path):
    with started(tmp_path) as (bootstrap, _bench, _clock, _entered, _finish):
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_bootstrap(bootstrap))
        worker = Thread(target=server.serve_forever, daemon=True)
        worker.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with urlopen(base + "/js/terminal.js", timeout=3) as response:
                token = json.loads(re.match(r"window\.__AQN_TOKEN=(.*?);", response.read().decode())[1])
            request = Request(base + "/api/workbench/research_now", data=json.dumps({"command_key": "http-early"}).encode(),
                              headers={"Content-Type": "application/json", "X-AQN-CSRF": token})
            with pytest.raises(HTTPError) as error:
                urlopen(request, timeout=3)
            assert error.value.code == 409
            assert json.load(error.value) == {"error": "ROUND_COOLDOWN_ACTIVE", "code": "ROUND_COOLDOWN_ACTIVE",
                                              "next_run_at": "2026-09-15T10:00:00+08:00"}
        finally:
            server.shutdown()
            server.server_close()
            worker.join(3)
