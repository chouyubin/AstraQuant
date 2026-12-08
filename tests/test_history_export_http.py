"""Focused HTTP checks for bounded Paper history export preparation/download."""

from __future__ import annotations

from contextlib import contextmanager
from hashlib import sha256
from http.server import ThreadingHTTPServer
import json
from pathlib import Path
from threading import Event, Thread
import time
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.history_export import HistoryExportManager
from aq_next.paper_account import initialize_account
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import Handler


ACCOUNT_ID = "paper-account-" + "a" * 32
GENERATION = "c71-history-generation"
THROUGH_EVENT_ID = 5


class _Lease:
    def __init__(self, profile_root=None):
        self.available = True
        self.assertions = 0
        self.profile_root = Path(profile_root) if profile_root is not None else None

    def assert_owner(self):
        self.assertions += 1
        if not self.available:
            raise RuntimeError("PROFILE_LEASE_UNAVAILABLE")

    @contextmanager
    def operation(self):
        self.assert_owner()
        yield


class _EventStream:
    def __init__(self, events, *, page_hook=None):
        self.events = events
        self.page_hook = page_hook
        self.calls = []

    def query(
        self, *, since_event_id, filters=None, limit=200,
        through_event_id=None, generation=None,
    ):
        options = {
            "since_event_id": since_event_id,
            "filters": dict(filters or {}),
            "limit": limit,
            "through_event_id": through_event_id,
            "generation": generation,
        }
        self.calls.append(options)
        if self.page_hook is not None:
            self.page_hook(options)
        rows = [
            event for event in self.events
            if since_event_id < event["event_id"] <= through_event_id
            and all(
                (event.get("round_key") if key == "round_key" else
                 event.get("type") if key == "event_type" else
                 event.get("symbol") if key == "instrument_id" else
                 event.get("severity") if key == "severity" else None) == value
                for key, value in (filters or {}).items()
            )
        ]
        page = rows[:limit]
        has_more = len(rows) > limit
        return {
            "events": page,
            "next_since": page[-1]["event_id"] if has_more else None,
            "has_more": has_more,
            "latest_event_id": max((event["event_id"] for event in self.events), default=0),
            "generation": generation,
            "through_event_id": through_event_id,
        }


class _Projection:
    def __init__(self, stream, state):
        self.stream = stream
        self.state = state

    def query(self, **options):
        result = self.stream.query(**options)
        result["projection"] = dict(self.state)
        return result


class _Application:
    def __init__(self, profile_dir, stream, *, projection_state=None, restore_status="ABSENT"):
        self.profile_dir = Path(profile_dir)
        self.profile_dir.mkdir(parents=True, exist_ok=True)
        lease = ProfileLease.acquire(self.profile_dir)
        try:
            with patch("aq_next.paper_account.uuid.uuid4", return_value=UUID(hex="a" * 32)):
                initialized = initialize_account(
                    self.profile_dir, lease, command_key="history-export-fixture-init",
                    initial_cash="100000.00", precommit_guard=lease.assert_owner,
                )
            assert initialized["account_id"] == ACCOUNT_ID
        finally:
            lease.close()
        self._profile_lease = _Lease(self.profile_dir)
        self.spec = SimpleNamespace(account_id=ACCOUNT_ID)
        state = projection_state or {
            "code": None,
            "has_more": False,
            "status": "CAUGHT_UP",
        }
        self.risk_hub = {
            "event_stream": stream,
            "event_projection": _Projection(stream, state),
        }
        self.restore_status = restore_status
        self._restore_completion_result = None

    def restore_marker_status(self):
        return self.restore_status


class _StoppedApplication(_Application):
    def __init__(self, profile_dir, *, scheduler_state=None):
        super().__init__(profile_dir, _EventStream(_events()))
        self.risk_hub = None
        self.paper_application = None
        self.scheduler_state = scheduler_state or {
            "plan_state": "STOPPED",
            "schedule_id": "controlled-schedule",
            "manifest_version": 1,
            "next_task_key": None,
            "next_run_at": None,
        }

    def account_setup(self):
        return {
            "status": "INITIALIZED",
            "account": {"account_id": ACCOUNT_ID, "read_enabled": True},
        }

    def account_configuration(self):
        return {
            "status": "CONFIGURED",
            "configuration": {"account_id": ACCOUNT_ID, "digest": "config-digest"},
        }

    def account_assembly(self):
        return {
            "status": "ASSEMBLED",
            "assembly": {
                "account_id": ACCOUNT_ID,
                "configuration_digest": "config-digest",
            },
        }


class _HostExitFence:
    def register_handler(self, _thread):
        pass

    def handler_finished(self, _thread):
        pass

    def _register_route(self, *_args):
        return False, "PAPER_HOST_EXIT_FENCED"


def _events(count=THROUGH_EVENT_ID):
    result = []
    for event_id in range(1, count + 1):
        result.append({
            "event_id": event_id,
            "type": "SCHEDULE_TASK_FINISHED",
            "ts": "2026-10-16T01:00:00Z",
            "round_key": "c71-archive",
            "task_key": f"task-{event_id}",
            "trading_day": "20261016",
            "symbol": "600000.SH",
            "severity": "INFO",
            "payload": {"quantity": event_id * 100, "price": 10.25, "fee": 5},
            "digest": f"digest-{event_id}",
            "source": "CONTROLLED_FIXTURE",
            "source_seq": event_id,
            "account_id": ACCOUNT_ID,
            "time_basis": "CONTROLLED_FIXTURE",
            "occurred_at": "2026-10-16T01:00:00Z",
            "recorded_at": "2026-10-16T01:00:01Z",
            "references": {"order_id": f"order-{event_id}"},
        })
    return result


def _start_server(
    tmp_path,
    *,
    stream=None,
    projection_state=None,
    manager_options=None,
    host_exit_owner=None,
    use_projection=True,
    application=None,
):
    manager = HistoryExportManager(
        tmp_path / "export-tmp",
        page_size=2,
        **(manager_options or {}),
    )
    app = application or _Application(
        tmp_path / "profile",
        stream or _EventStream(_events()),
        projection_state=projection_state,
    )
    if not use_projection:
        app.risk_hub["event_projection"] = None
    csrf_token = "controlled-csrf-token"

    class ExportHandler(Handler):
        legacy_enabled = False
        _aqn_bootstrap = app
        _aqn_history_export_manager = manager
        _aqn_host_exit_owner = host_exit_owner

        @property
        def csrf_token(self):
            return csrf_token

        @property
        def workbench(self):
            return SimpleNamespace(application=app)

        @property
        def service(self):
            raise RuntimeError("LEGACY_SERVICE_UNAVAILABLE_IN_TEST")

    server = ThreadingHTTPServer(("127.0.0.1", 0), ExportHandler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_port}"
    return base, app, manager, server, thread, csrf_token


def _start_stopped_server(tmp_path, monkeypatch, *, stream=None, scheduler_state=None):
    from aq_next.execution import risk_event_stream
    from aq_next import paper_scheduler

    stream = stream or _EventStream(_events())
    app = _StoppedApplication(tmp_path / "profile", scheduler_state=scheduler_state)

    class _ReadOnlyScheduler:
        def __init__(self, profile_dir, *, profile_lease, runner):
            assert Path(profile_dir) == app.profile_dir
            assert profile_lease is app._profile_lease
            self.runner = runner

        def status(self):
            return dict(app.scheduler_state)

    monkeypatch.setattr(paper_scheduler, "PaperScheduler", _ReadOnlyScheduler)
    monkeypatch.setattr(
        risk_event_stream,
        "RiskEventStream",
        lambda _path, *, profile_lease: stream,
    )
    return _start_server(tmp_path, stream=stream, application=app)


def _request_json(base, path, *, method="GET", payload=None, csrf=None):
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if csrf is not None:
        headers["X-AQN-CSRF"] = csrf
    request = Request(base + path, data=data, headers=headers, method=method)
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.loads(response.read())
    except HTTPError as error:
        return error.code, json.loads(error.read())


def _close_server(server, thread, manager):
    server.shutdown()
    server.server_close()
    thread.join(timeout=3)
    manager.close()


def _payload(fmt="json", **overrides):
    body = {
        "format": fmt,
        "account_id": ACCOUNT_ID,
        "generation": GENERATION,
        "through_event_id": THROUGH_EVENT_ID,
        "filters": {"round_key": "c71-archive"},
    }
    body.update(overrides)
    return body


def _wait_ready(base, initial):
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        status, body = _request_json(base, initial["status_url"])
        assert status == 200, body
        if body["status"] != "PREPARING":
            return body
        time.sleep(0.01)
    raise AssertionError("history export did not reach a terminal state")


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_http_export_streams_fixed_pages_and_publishes_only_complete_file(tmp_path, fmt):
    stream = _EventStream(_events())
    base, app, manager, server, thread, csrf = _start_server(tmp_path, stream=stream)
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(fmt), csrf=csrf,
        )
        assert status == 202
        assert initial["schema"] == "AQN-HISTORY-EXPORT/1"
        assert initial["status"] == "PREPARING"
        assert initial["download_url"] is None

        ready = _wait_ready(base, initial)
        assert ready["status"] == "READY"
        assert ready["complete"] is True
        assert ready["record_count"] == THROUGH_EVENT_ID
        assert ready["progress"]["pages_read"] == 3
        assert app._profile_lease.assertions >= 4
        assert [call["since_event_id"] for call in stream.calls] == [0, 2, 4]
        assert all(call["limit"] == 2 for call in stream.calls)
        assert all(call["through_event_id"] == THROUGH_EVENT_ID for call in stream.calls)
        assert all(call["generation"] == GENERATION for call in stream.calls)
        assert all(call["filters"] == {"round_key": "c71-archive"} for call in stream.calls)

        assert manager.root is not None
        final_path = manager.root / f"{initial['export_id']}.{fmt}"
        assert final_path.is_file()
        assert not (manager.root / f"{initial['export_id']}.part").exists()
        with urlopen(base + ready["download_url"], timeout=5) as response:
            downloaded = response.read()
            assert response.status == 200
            assert int(response.headers["Content-Length"]) == len(downloaded)
            assert response.headers["Content-Disposition"].startswith("attachment;")
        assert sha256(downloaded).hexdigest() == ready["sha256"]
        if fmt == "json":
            view = json.loads(downloaded)
            assert view["account_id"] == ACCOUNT_ID
            assert view["generation"] == GENERATION
            assert view["through_event_id"] == THROUGH_EVENT_ID
            assert len(view["events"]) == THROUGH_EVENT_ID
            assert view["record_count"] == THROUGH_EVENT_ID
        else:
            assert downloaded.startswith(b"\xef\xbb\xbf")
            assert b"\"event_id\"" in downloaded
            assert downloaded.count(b"\r\n") == THROUGH_EVENT_ID + 1

        app.spec.account_id = "different-current-account"
        status, body = _request_json(base, ready["status_url"])
        assert (status, body["code"]) == (409, "HISTORY_EXPORT_SCOPE_CHANGED")
    finally:
        _close_server(server, thread, manager)


def test_http_export_rejects_bad_scope_csrf_and_opaque_id_as_path(tmp_path):
    base, app, manager, server, thread, csrf = _start_server(tmp_path)
    try:
        status, body = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(),
        )
        assert (status, body["error"]) == (403, "CSRF_REJECTED")

        status, body = _request_json(
            base, "/api/history/export", method="POST",
            payload=_payload(fmt=[]), csrf=csrf,
        )
        assert (status, body["code"]) == (400, "HISTORY_EXPORT_FORMAT_INVALID")

        status, body = _request_json(
            base, "/api/history/export", method="POST",
            payload=_payload(account_id="another-account"), csrf=csrf,
        )
        assert (status, body["code"]) == (409, "HISTORY_EXPORT_SCOPE_CHANGED")
        assert manager.root is None

        app._profile_lease.available = False
        status, body = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert (status, body["code"]) == (503, "PROFILE_LEASE_UNAVAILABLE")
        app._profile_lease.available = True

        missing_id = "A" * 43
        status, body = _request_json(base, f"/api/history/export/{missing_id}")
        assert (status, body["code"]) == (404, "HISTORY_EXPORT_NOT_FOUND")
        status, body = _request_json(
            base, "/api/history/export/%2e%2e%2fprofile%2fpaper-risk.sqlite3/download",
        )
        assert (status, body["code"]) == (404, "NOT_FOUND")
        assert manager.root is None
    finally:
        _close_server(server, thread, manager)


def test_http_export_uses_direct_stream_when_projection_is_absent(tmp_path):
    stream = _EventStream(_events())
    base, _app, manager, server, thread, csrf = _start_server(
        tmp_path, stream=stream, use_projection=False,
    )
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        ready = _wait_ready(base, initial)
        assert ready["status"] == "READY"
        with urlopen(base + ready["download_url"], timeout=5) as response:
            view = json.loads(response.read())
        assert view["source_projection"]["status"] == "DIRECT_RISK_EVENT_STREAM"
        assert len(view["events"]) == THROUGH_EVENT_ID
    finally:
        _close_server(server, thread, manager)


def test_http_export_revalidates_account_between_pages(tmp_path):
    holder = {}

    def change_account(options):
        if options["since_event_id"] == 0:
            holder["app"].spec.account_id = "changed-during-export"

    stream = _EventStream(_events(), page_hook=change_account)
    base, app, manager, server, thread, csrf = _start_server(tmp_path, stream=stream)
    holder["app"] = app
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        deadline = time.monotonic() + 3
        job = manager._jobs[initial["export_id"]]
        while time.monotonic() < deadline and job.thread is not None and job.thread.is_alive():
            time.sleep(0.01)
        assert job.thread is not None and not job.thread.is_alive()
        app.spec.account_id = ACCOUNT_ID
        status, failed = _request_json(base, initial["status_url"])
        assert status == 200
        assert failed["status"] == "FAILED"
        assert failed["error_code"] == "HISTORY_EXPORT_SCOPE_CHANGED"
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            status, failed = _request_json(base, initial["status_url"])
            assert status == 200
            if failed["cleanup_status"] == "COMPLETE":
                break
            time.sleep(0.01)
        assert failed["cleanup_status"] == "COMPLETE"
        assert manager.root is not None and list(manager.root.iterdir()) == []
    finally:
        _close_server(server, thread, manager)


def test_http_cancel_and_source_failure_never_publish_partial_download(tmp_path):
    entered = Event()
    release = Event()

    def block_first_page(_options):
        entered.set()
        release.wait(timeout=5)

    stream = _EventStream(_events(), page_hook=block_first_page)
    base, _app, manager, server, thread, csrf = _start_server(tmp_path, stream=stream)
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        assert entered.wait(timeout=2)

        status, cancelled = _request_json(
            base, initial["cancel_url"], method="POST", payload={}, csrf=csrf,
        )
        assert status == 200
        assert cancelled["status"] == "CANCELLED"
        assert cancelled["cleanup_status"] == "PENDING"
        manager_unlink = manager._unlink
        manager._unlink = lambda _path: False
        release.set()
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            job = manager._jobs[initial["export_id"]]
            if job.thread is None or not job.thread.is_alive():
                break
            time.sleep(0.01)
        status, cancelled_status = _request_json(base, initial["status_url"])
        assert status == 200
        assert cancelled_status["status"] == "CANCELLED"
        assert cancelled_status["cleanup_status"] == "FAILED"
        assert cancelled_status["cleanup_error_code"] == "HISTORY_EXPORT_CLEANUP_FAILED"
        status, body = _request_json(base, initial["download_url"] or f"/api/history/export/{initial['export_id']}/download")
        assert (status, body["code"]) == (409, "HISTORY_EXPORT_CANCELLED")
        manager._unlink = manager_unlink
        status, cleaned = _request_json(base, initial["status_url"])
        assert status == 200
        assert cleaned["cleanup_status"] == "COMPLETE"
        assert manager.root is not None
        assert list(manager.root.iterdir()) == []
    finally:
        release.set()
        _close_server(server, thread, manager)

    bad_state = {"code": None, "has_more": True, "status": "CATCHING_UP"}
    base, _app, manager, server, thread, csrf = _start_server(
        tmp_path / "failed", projection_state=bad_state,
    )
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        failed = _wait_ready(base, initial)
        assert failed["status"] == "FAILED"
        assert failed["error_code"] == "HISTORY_EXPORT_SOURCE_NOT_READY"
        assert failed["cleanup_status"] == "COMPLETE"
        status, body = _request_json(
            base, f"/api/history/export/{initial['export_id']}/download",
        )
        assert (status, body["code"]) == (409, "HISTORY_EXPORT_SOURCE_NOT_READY")
        assert manager.root is not None
        assert list(manager.root.iterdir()) == []
    finally:
        _close_server(server, thread, manager)


def test_restore_and_host_exit_fences_remain_at_http_boundary(tmp_path):
    base, app, manager, server, thread, csrf = _start_server(tmp_path)
    try:
        app.restore_status = "PENDING"
        status, body = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert (status, body["code"]) == (409, "PROFILE_RESTORE_PENDING")
        status, body = _request_json(base, f"/api/history/export/{'A' * 43}")
        assert (status, body["code"]) == (409, "PROFILE_RESTORE_PENDING")
        assert manager.root is None
    finally:
        _close_server(server, thread, manager)

    base, _app, manager, server, thread, csrf = _start_server(
        tmp_path / "host-exit", host_exit_owner=_HostExitFence(),
    )
    try:
        status, body = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert (status, body["code"]) == (503, "PAPER_HOST_EXIT_FENCED")
        assert manager.root is None
    finally:
        _close_server(server, thread, manager)


def test_record_limit_and_expiry_remove_the_prepared_file(tmp_path):
    base, _app, manager, server, thread, csrf = _start_server(
        tmp_path / "limited", manager_options={"max_records": 2},
    )
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        failed = _wait_ready(base, initial)
        assert failed["status"] == "FAILED"
        assert failed["error_code"] == "HISTORY_EXPORT_RECORD_LIMIT"
        assert manager.root is not None and list(manager.root.iterdir()) == []
    finally:
        _close_server(server, thread, manager)


def test_stopped_profile_owner_serves_read_only_events(tmp_path, monkeypatch):
    stream = _EventStream(_events())
    base, app, manager, server, thread, _csrf = _start_stopped_server(
        tmp_path, monkeypatch, stream=stream,
    )
    try:
        status, result = _request_json(
            base,
            f"/api/events?since=0&limit=3&through={THROUGH_EVENT_ID}&generation={GENERATION}",
        )
        assert status == 200
        assert result["account_id"] == ACCOUNT_ID
        assert result["projection"] == {
            "code": None,
            "has_more": False,
            "status": "STOPPED_PROFILE_OWNER_VERIFIED",
        }
        assert len(result["events"]) == 3
        assert all(event["account_id"] == ACCOUNT_ID for event in result["events"])
        assert len(stream.calls) == 1
        assert app._profile_lease.assertions >= 2
        assert manager.root is None
    finally:
        _close_server(server, thread, manager)


@pytest.mark.parametrize("fmt", ["json", "csv"])
def test_stopped_profile_owner_exports_all_bounded_pages(tmp_path, monkeypatch, fmt):
    stream = _EventStream(_events())
    base, app, manager, server, thread, csrf = _start_stopped_server(
        tmp_path, monkeypatch, stream=stream,
    )
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST",
            payload=_payload(fmt), csrf=csrf,
        )
        assert status == 202
        ready = _wait_ready(base, initial)
        assert ready["status"] == "READY"
        assert ready["record_count"] == THROUGH_EVENT_ID
        assert ready["progress"]["pages_read"] == 3
        assert [call["since_event_id"] for call in stream.calls] == [0, 2, 4]
        assert all(call["limit"] == 2 for call in stream.calls)
        assert all(call["through_event_id"] == THROUGH_EVENT_ID for call in stream.calls)
        assert all(call["generation"] == GENERATION for call in stream.calls)
        assert app._profile_lease.assertions >= 8

        with urlopen(base + ready["download_url"], timeout=5) as response:
            downloaded = response.read()
            assert response.status == 200
            assert int(response.headers["Content-Length"]) == len(downloaded)
        assert sha256(downloaded).hexdigest() == ready["sha256"]
        if fmt == "json":
            view = json.loads(downloaded)
            assert view["account_id"] == ACCOUNT_ID
            assert view["record_count"] == THROUGH_EVENT_ID
            assert len(view["events"]) == THROUGH_EVENT_ID
            assert view["source_projection"]["status"] == "STOPPED_PROFILE_OWNER_VERIFIED"
        else:
            assert downloaded.startswith(b"\xef\xbb\xbf")
            assert downloaded.count(b"\r\n") == THROUGH_EVENT_ID + 1
    finally:
        _close_server(server, thread, manager)


def test_stopped_profile_owner_rejects_nonstopped_scheduler_and_foreign_rows(
    tmp_path, monkeypatch,
):
    active_state = {
        "plan_state": "ACTIVE",
        "schedule_id": "controlled-schedule",
        "manifest_version": 1,
        "next_task_key": "task-1",
        "next_run_at": "2026-10-16T02:00:00+08:00",
    }
    base, _app, manager, server, thread, csrf = _start_stopped_server(
        tmp_path / "active", monkeypatch, scheduler_state=active_state,
    )
    try:
        status, body = _request_json(base, "/api/events?since=0")
        assert (status, body["code"]) == (503, "ACCOUNT_NOT_READY")
        status, body = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert (status, body["code"]) == (503, "ACCOUNT_NOT_READY")
        assert manager.root is None
    finally:
        _close_server(server, thread, manager)

    foreign_events = _events()
    foreign_events[0]["account_id"] = "other-account"
    base, _app, manager, server, thread, _csrf = _start_stopped_server(
        tmp_path / "foreign", monkeypatch, stream=_EventStream(foreign_events),
    )
    try:
        status, body = _request_json(base, "/api/events?since=0&through=5")
        assert (status, body["code"]) == (503, "HISTORY_EXPORT_ACCOUNT_MISMATCH")
    finally:
        _close_server(server, thread, manager)


def test_stopped_profile_owner_export_fails_if_scheduler_scope_changes_mid_page(
    tmp_path, monkeypatch,
):
    holder = {}

    def activate_during_read(options):
        if options["since_event_id"] == 0:
            holder["app"].scheduler_state["plan_state"] = "ACTIVE"

    stream = _EventStream(_events(), page_hook=activate_during_read)
    base, app, manager, server, thread, csrf = _start_stopped_server(
        tmp_path, monkeypatch, stream=stream,
    )
    holder["app"] = app
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        job = manager._jobs[initial["export_id"]]
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and job.thread is not None and job.thread.is_alive():
            time.sleep(0.01)
        assert job.thread is not None and not job.thread.is_alive()
        assert job.status == "FAILED"
        assert job.error_code == "HISTORY_EXPORT_SCOPE_CHANGED"
        assert manager.root is not None
        assert list(manager.root.iterdir()) == []
    finally:
        _close_server(server, thread, manager)

    base, app, manager, server, thread, csrf = _start_server(
        tmp_path / "ttl", manager_options={"ready_ttl_seconds": 1},
    )
    try:
        status, initial = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        ready = _wait_ready(base, initial)
        assert ready["status"] == "READY"
        final_path = manager.root / f"{initial['export_id']}.json"
        assert final_path.is_file()
        held_file, _metadata = manager.open_download(
            initial["export_id"], profile_root=app.profile_dir, account_id=ACCOUNT_ID,
        )
        status, second = _request_json(
            base, "/api/history/export", method="POST", payload=_payload(), csrf=csrf,
        )
        assert status == 202
        second_ready = _wait_ready(base, second)
        assert second_ready["status"] == "READY"
        second_path = manager.root / f"{second['export_id']}.json"
        assert second_path.is_file()
        time.sleep(1.05)
        assert manager._jobs[initial["export_id"]].status == "EXPIRED"
        assert not second_path.exists()
        assert final_path.is_file()
        status, body = _request_json(base, ready["status_url"])
        assert (status, body["code"]) == (410, "HISTORY_EXPORT_EXPIRED")
        assert final_path.is_file()
        held_file.close()
        manager.close_download(initial["export_id"])
        assert not final_path.exists()
    finally:
        _close_server(server, thread, manager)
