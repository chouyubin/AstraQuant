"""Adversarial checks for the nonblocking runtime-activity seam.

No real profile, model, provider, ledger, or scheduler is opened here. The
HTTP test installs a bounded fake workbench in the module singleton and uses an
ephemeral loopback port only for the duration of the test.
"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from threading import Event, RLock, Thread
from time import monotonic
from urllib.request import Request, urlopen

import aq_next.web as web
from aq_next.paper_application import PaperApplication
from aq_next.runtime_activity import RuntimeActivity


class _AliveWorker:
    @staticmethod
    def is_alive():
        return True


def _instrumented_application():
    """Build only the fields activity_status reads; bypass all product IO."""

    application = object.__new__(PaperApplication)
    application._lock = RLock()
    application._activity = RuntimeActivity()
    application._auto_tick = True
    application._scheduler_thread = _AliveWorker()
    application._scheduler_error = None
    application._closed = False
    return application


def test_activity_status_does_not_wait_for_the_serialized_trade_lock():
    application = _instrumented_application()
    token = application._activity.begin("SCHEDULER_TICK", "paper-task-review")
    application._activity.phase(token, "RUNNING")
    lock_held = Event()
    release = Event()

    def hold_trade_lock():
        with application._lock:
            lock_held.set()
            assert release.wait(3)

    with ThreadPoolExecutor(max_workers=2) as pool:
        holder = pool.submit(hold_trade_lock)
        assert lock_held.wait(1)
        started = monotonic()
        try:
            status = pool.submit(application.activity_status).result(timeout=0.5)
        finally:
            release.set()
        holder.result(timeout=1)

    assert monotonic() - started < 0.5
    assert status["current"]["operation"] == "SCHEDULER_TICK"
    assert status["current"]["task_key"] == "paper-task-review"
    assert status["current"]["phase"] == "RUNNING"
    assert status["worker_running"] is True
    assert status["execution_authority"] is False


class _BlockedWorkbench:
    def __init__(self):
        self.status_entered = Event()
        self.release_status = Event()

    def status(self):
        self.status_entered.set()
        assert self.release_status.wait(3)
        return {"status": "released"}

    @staticmethod
    def runtime_activity():
        return {
            "schema": "AQN-RUNTIME-ACTIVITY/1",
            "application_open": True,
            "worker_running": True,
            "execution_authority": False,
            "current": {
                "operation": "SCHEDULER_TICK",
                "task_key": "paper-task-http-review",
                "phase": "RUNNING",
                "started_at": "2026-09-22T07:00:00+00:00",
                "elapsed_seconds": 65,
            },
        }


def _get(port, path, *, timeout=2):
    request = Request(
        f"http://127.0.0.1:{port}{path}",
        headers={"Host": f"127.0.0.1:{port}", "Accept": "application/json"},
    )
    with closing(urlopen(request, timeout=timeout)) as response:
        return response.status, json.loads(response.read())


def test_runtime_activity_http_returns_while_full_workbench_get_is_blocked():
    fake = _BlockedWorkbench()
    previous = web.WORKBENCH
    server = web.ThreadingHTTPServer(("127.0.0.1", 0), web.Handler)
    port = server.server_address[1]
    thread = Thread(target=server.serve_forever, daemon=True)
    web.WORKBENCH = fake
    thread.start()
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            blocked = pool.submit(_get, port, "/api/workbench")
            assert fake.status_entered.wait(1)
            started = monotonic()
            status, activity = _get(port, "/api/runtime-activity", timeout=1)
            elapsed = monotonic() - started
            assert status == 200
            assert elapsed < 0.5
            assert activity["current"]["phase"] == "RUNNING"
            assert activity["execution_authority"] is False
            assert not blocked.done(), "full workbench request should still hold the serial seam"
            fake.release_status.set()
            assert blocked.result(timeout=1) == (200, {"status": "released"})
    finally:
        fake.release_status.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=1)
        web.WORKBENCH = previous
