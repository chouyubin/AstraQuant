from __future__ import annotations

import http.client
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
import time
from types import SimpleNamespace

import pytest

from aq_next.desktop import start_host_exit_backend
from aq_next.execution.risk_event_stream import RiskEventStream
from aq_next.paper_background_host import (
    BackgroundHostPreferences,
    BackgroundHostRegistry,
    new_instance_id,
    profile_digest,
    request_safe_host_exit,
)
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.host_preferences import HostPreferences, HostPreferencesError
from aq_next.persistence.profile_lease import ProfileLease


_DEFAULTS = {
    "keep_awake": True,
    "login_autostart": False,
    "windows_notifications": False,
}


class _ExecutionAdapter:
    def __init__(self):
        self.calls: list[tuple[str, int]] = []

    def request_keep_awake(self):
        self.calls.append(("request", __import__("threading").get_ident()))
        return True

    def release_keep_awake(self):
        self.calls.append(("release", __import__("threading").get_ident()))
        return True


class _RegistryAdapter:
    def __init__(self):
        self.values: dict[str, str] = {}
        self.reads: list[str] = []
        self.writes: list[tuple[str, str]] = []
        self.removals: list[tuple[str, str]] = []

    def read_run_value(self, name):
        self.reads.append(name)
        return self.values.get(name)

    def write_run_value(self, name, command):
        self.writes.append((name, command))
        current = self.values.get(name)
        if current is not None and current != command:
            raise RuntimeError("injected registry conflict")
        self.values[name] = command

    def remove_run_value(self, name, expected_command):
        self.removals.append((name, expected_command))
        if self.values.get(name) != expected_command:
            raise RuntimeError("injected registry ownership mismatch")
        del self.values[name]


class _NotificationAdapter:
    def __init__(self):
        self.calls: list[tuple[str, str, str, float]] = []

    def show(self, notification_id, title, message, timeout_seconds):
        self.calls.append((notification_id, title, message, timeout_seconds))
        return True


def _launch_command(profile_root: Path) -> list[str]:
    return [
        sys.executable,
        "-m",
        "aq_next.desktop",
        "--profile-root",
        str(profile_root.resolve()),
    ]


def _http(port: int, path: str, *, method="GET", payload=None, csrf=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3.0)
    try:
        headers = {"Host": f"127.0.0.1:{port}"}
        body = None
        if payload is not None:
            body = json.dumps(payload).encode("utf-8")
            headers.update({
                "Content-Type": "application/json",
                "Origin": f"http://127.0.0.1:{port}",
                "X-AQN-CSRF": csrf or "",
                "Content-Length": str(len(body)),
            })
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def _wait_for(predicate, *, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(0.025)
    raise AssertionError("condition was not reached before timeout")


def test_host_preferences_are_lease_bound_and_keep_cursor_with_desired_state(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    preferences = HostPreferences(lease)
    generation = "7f4b7e9e-2a75-4daa-a155-4c26d2261c42"
    try:
        assert preferences.path.parent == profile.parent / HostPreferences.STORAGE_DIRECTORY
        initial = preferences.read()
        assert initial == {
            "desired": _DEFAULTS,
            "notification_cursor": {"generation": None, "event_id": 0},
            "persisted": False,
        }
        desired = {
            "keep_awake": False,
            "login_autostart": True,
            "windows_notifications": False,
        }
        preferences.save(desired)
        preferences.advance_notification_cursor(generation=generation, event_id=14)
        saved = preferences.save({**desired, "windows_notifications": True})
        assert not (profile / "host-preferences.json").exists()
        assert saved["desired"]["windows_notifications"] is True
        assert saved["notification_cursor"] == {
            "generation": generation,
            "event_id": 14,
        }
        with pytest.raises(HostPreferencesError, match="HOST_PREFERENCES_CURSOR_REGRESSION"):
            preferences.advance_notification_cursor(generation=generation, event_id=13)
        with pytest.raises(HostPreferencesError, match="HOST_PREFERENCES_INVALID"):
            preferences.save({"keep_awake": 1})
    finally:
        lease.close()

    with pytest.raises(Exception):
        preferences.read()


def test_host_preferences_http_applies_explicit_changes_and_reports_runtime_state(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    execution = _ExecutionAdapter()
    registry = _RegistryAdapter()
    notifications = _NotificationAdapter()
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=execution,
        registry_adapter=registry,
        notification_adapter=notifications,
        poll_interval_seconds=0.1,
    )
    backend = None
    try:
        service.start()
        assert registry.writes == []
        assert registry.removals == []
        backend, owner = start_host_exit_backend(
            bootstrap=bootstrap,
            profile_lease=lease,
            host_preferences_service=service,
        )
        port = backend.server.server_address[1]
        csrf = backend.server.RequestHandlerClass._aqn_csrf_token

        status, initial = _http(port, "/api/host-preferences")
        assert status == 200
        assert initial["desired"] == _DEFAULTS
        assert initial["persisted"] is False
        assert initial["runtime"]["keep_awake"]["state"] == "applied"
        assert initial["runtime"]["login_autostart"]["state"] == "disabled"
        assert initial["runtime"]["windows_notifications"]["state"] == "disabled"
        assert initial["notification_stream"]["state"] in {
            "STARTING", "UNAVAILABLE", "READY",
        }
        assert registry.writes == []

        desired = {
            "keep_awake": False,
            "login_autostart": True,
            "windows_notifications": True,
        }
        status, rejected = _http(
            port, "/api/host-preferences", method="POST", payload=desired, csrf="bad-token",
        )
        assert status == 403
        assert rejected["error"] == "CSRF_REJECTED"
        assert registry.writes == []

        status, updated = _http(
            port, "/api/host-preferences", method="POST", payload=desired, csrf=csrf,
        )
        assert status == 200
        assert updated["desired"] == desired
        assert updated["persisted"] is True
        assert updated["runtime"]["keep_awake"]["state"] == "disabled"
        assert updated["runtime"]["login_autostart"]["state"] == "applied"
        assert updated["runtime"]["windows_notifications"]["state"] == "applied"
        assert len(registry.writes) == 1
        assert registry.writes[0][0] == "AstraQuantNext"
        assert str(profile.resolve()) in registry.writes[0][1]
        assert execution.calls[0][1] == execution.calls[1][1]

        status, invalid = _http(
            port,
            "/api/host-preferences",
            method="POST",
            payload={**desired, "unexpected": False},
            csrf=csrf,
        )
        assert status == 400
        assert invalid["code"] == "HOST_PREFERENCES_REQUEST_INVALID"
        assert owner.host_preferences_status()["desired"] == desired
    finally:
        service.close(timeout_seconds=3.0)
        if backend is not None:
            backend.server.shutdown()
            backend.thread.join(timeout=2.0)
            backend.server.server_close()
        bootstrap.close()
        lease.close()


def test_notification_cursor_skips_history_and_disabled_interval_without_replay(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    stream = RiskEventStream(profile / "paper-risk.sqlite3", profile_lease=lease)
    notifications = _NotificationAdapter()
    preferences = HostPreferences(lease)
    preferences.save({**_DEFAULTS, "windows_notifications": True})

    def append_block(source_seq: int):
        return stream.append_event(
            "d4-controlled-source",
            source_seq,
            "ORDER_REJECTED",
            trading_day=None,
            account_id="controlled-paper",
            payload={
                "order_key": f"order-{source_seq}",
                "reservation_key": f"reservation-{source_seq}",
                "instrument_id": "600519.SH",
                "side": "BUY",
                "quantity": 100,
                "limit_price": "100.00",
                "decision_key": f"decision-{source_seq}",
                "codes": ["PRIVATE_RESEARCH_SENTENCE"],
            },
            severity="BLOCK",
        )

    historical = append_block(1)
    bootstrap._paper_application = SimpleNamespace(
        _risk_components={"event_stream": stream},
    )
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=notifications,
        poll_interval_seconds=0.05,
    )
    try:
        service.start()
        _wait_for(lambda: service.status()["notification_cursor"]["event_id"] == historical["event_id"])
        assert notifications.calls == []

        current = append_block(2)
        _wait_for(lambda: len(notifications.calls) == 1)
        _wait_for(lambda: service.status()["notification_cursor"]["event_id"] == current["event_id"])
        notification_id, title, message, _timeout = notifications.calls[0]
        assert notification_id.startswith("risk-")
        assert title == "AstraQuant Next Paper alert"
        assert "PRIVATE_RESEARCH_SENTENCE" not in message
        assert "ORDER_REJECTED" not in message

        service.update({**_DEFAULTS, "windows_notifications": False})
        suppressed = append_block(3)
        _wait_for(lambda: service.status()["notification_cursor"]["event_id"] == suppressed["event_id"])
        service.update({**_DEFAULTS, "windows_notifications": True})
        time.sleep(0.2)
        assert len(notifications.calls) == 1
        assert service.status()["notification_stream"]["state"] == "READY"
    finally:
        service.close(timeout_seconds=3.0)
        bootstrap._paper_application = None
        bootstrap.close()
        lease.close()


def test_controlled_host_subprocess_reconnects_to_same_identity(tmp_path):
    repo_root = Path(__file__).resolve().parents[1]
    profile = tmp_path / "subprocess-profile"
    ready_file = tmp_path / "host-ready.json"
    stop_file = tmp_path / "host-stop"
    script = r'''
import json, os, sys, time
from pathlib import Path
from aq_next.desktop import start_host_exit_backend
from aq_next.paper_background_host import BackgroundHostPreferences, BackgroundHostRegistry, new_instance_id
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease

class Execution:
    def request_keep_awake(self): return True
    def release_keep_awake(self): return True
class Registry:
    def __init__(self): self.values = {}
    def read_run_value(self, name): return self.values.get(name)
    def write_run_value(self, name, command): self.values[name] = command
    def remove_run_value(self, name, expected_command):
        if self.values.get(name) != expected_command: raise RuntimeError("ownership mismatch")
        del self.values[name]
class Notifications:
    def show(self, notification_id, title, message, timeout_seconds): return True

profile, ready_path, stop_path = map(Path, sys.argv[1:])
profile.mkdir(parents=True, exist_ok=True)
lease = ProfileLease.acquire(profile)
application = create_bootstrap_application(profile, lease)
preferences = BackgroundHostPreferences(
    application,
    [sys.executable, "-m", "aq_next.desktop", "--profile-root", str(profile.resolve())],
    execution_adapter=Execution(), registry_adapter=Registry(), notification_adapter=Notifications(),
    poll_interval_seconds=0.1,
)
preferences.start()
instance_id = new_instance_id()
backend, owner = start_host_exit_backend(
    bootstrap=application, profile_lease=lease, background_instance_id=instance_id,
    host_preferences_service=preferences,
)
record = BackgroundHostRegistry(profile).publish(backend.url, instance_id=instance_id)
ready_path.write_text(json.dumps({
    "url": record.url, "profile_digest": record.profile_digest,
    "instance_id": record.instance_id, "process_id": record.process_id,
    "csrf": backend.server.RequestHandlerClass._aqn_csrf_token,
}), encoding="utf-8")
while not stop_path.exists() and owner.host_exit_status()["state"] != "CLOSED":
    time.sleep(0.025)
status = owner.host_exit_status()
if status["state"] == "CLOSED":
    ready_path.with_suffix(".closed.json").write_text(json.dumps({
        "state": status["state"], "lease_state": status["lease_state"],
        "route_state": status["route_state"], "thread_alive": backend.thread.is_alive(),
    }), encoding="utf-8")
else:
    closed = preferences.close(timeout_seconds=3.0)
    backend.server.shutdown()
    backend.thread.join(timeout=2.0)
    backend.server.server_close()
    application.close()
    lease.close()
    if closed.get("state") != "CLOSED": raise SystemExit(3)
'''
    environment = os.environ.copy()
    source_path = str(repo_root / "src")
    existing_path = environment.get("PYTHONPATH")
    environment["PYTHONPATH"] = source_path + (
        os.pathsep + existing_path if existing_path else ""
    )
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            script,
            str(profile),
            str(ready_file),
            str(stop_file),
        ],
        cwd=repo_root,
        env=environment,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    try:
        _wait_for(lambda: ready_file.exists() or process.poll() is not None, timeout=15.0)
        if not ready_file.exists():
            stdout, stderr = process.communicate(timeout=2.0)
            raise AssertionError(f"controlled host failed to start: {stdout}\n{stderr}")
        ready = json.loads(ready_file.read_text(encoding="utf-8"))
        registry = BackgroundHostRegistry(profile)
        first = registry.lookup()
        second = registry.lookup()
        assert first is not None and second is not None
        assert first == second
        assert first.profile_digest == profile_digest(profile)
        assert first.profile_digest == ready["profile_digest"]
        assert first.instance_id == ready["instance_id"]
        # Popen.pid in this Windows runner identifies its launcher wrapper;
        # the child-reported PID is the one the registry independently probes.
        assert first.process_id == ready["process_id"]

        status, body = _http(
            int(first.url.rsplit(":", 1)[1].rstrip("/")),
            "/api/host-preferences",
        )
        assert status == 200
        assert body["desired"] == _DEFAULTS
        # Two foreground discovery attempts and requests use the same server,
        # Bootstrap, ProfileLease, and host instance.
        status_again, body_again = _http(
            int(second.url.rsplit(":", 1)[1].rstrip("/")),
            "/api/host-preferences",
        )
        assert status_again == 200
        assert body_again["notification_cursor"] == body["notification_cursor"]
        # A fresh host has no trading runtime to pause. Its original exit
        # protocol now proves absence of work and drains the same owner.
        exit_result = request_safe_host_exit(first.url, ready["csrf"])
        assert exit_result["state"] in {"HTTP_DRAINING", "CLOSED"}
        closed_file = ready_file.with_suffix(".closed.json")
        _wait_for(lambda: closed_file.exists() or process.poll() is not None, timeout=12.0)
        assert closed_file.exists()
        assert json.loads(closed_file.read_text(encoding="utf-8")) == {
            "state": "CLOSED", "lease_state": "RELEASED",
            "route_state": "DRAINED", "thread_alive": False,
        }
        assert registry.lookup() is None
    finally:
        stop_file.write_text("stop", encoding="utf-8")
        try:
            process.wait(timeout=12.0)
        except subprocess.TimeoutExpired:
            process.terminate()
            process.wait(timeout=3.0)
            pytest.fail("controlled background host did not close")
        if process.returncode != 0:
            stdout, stderr = process.communicate(timeout=2.0)
            pytest.fail(f"controlled background host exited {process.returncode}: {stdout}\n{stderr}")


@pytest.mark.parametrize("intent", ["PAUSE", "STOP"])
def test_cold_reopen_safe_exit_uses_original_persisted_user_control(tmp_path, intent):
    from datetime import datetime, timedelta, timezone

    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.paper_runtime_resources import build_product_runtime_resources
    from aq_next.persistence.ledger import ClockReading
    from test_paper_background_host import _seed_stopped_or_paused_original_account

    profile = tmp_path / f"original-{intent.lower()}-profile"
    expected, control_digests = _seed_stopped_or_paused_original_account(profile, intent)
    assert expected == ("PAUSED" if intent == "PAUSE" else "STOPPED")
    assert {"paper.sqlite3", "paper-scheduler.sqlite3"} <= set(control_digests)

    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_COLD_REOPEN_CLOSE")

    def resource_factory(root, configuration, *, profile_lease):
        return build_product_runtime_resources(
            root,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=resource_factory,
    )
    backend = service = owner = None
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        opened = workbench.execute(
            "open_paper_application",
            {"command_key": f"cold-reopen-{intent.lower()}"},
        )
        assert opened["host_origin"] == "OPENED_NOW"
        app = bootstrap.paper_application
        assert app is not None
        ledger = app._runtime.read_ledger()
        scheduler = app._scheduler.status()
        assert ledger["initial_cash"] == "100000.00"
        assert ledger["cash"] == "100000.00"
        assert ledger["new_enabled"] is False
        assert scheduler["plan_state"] == expected
        assert app._close_hint_matches(ledger, scheduler)

        service = BackgroundHostPreferences(
            bootstrap,
            _launch_command(profile),
            execution_adapter=_ExecutionAdapter(),
            registry_adapter=_RegistryAdapter(),
            notification_adapter=_NotificationAdapter(),
            poll_interval_seconds=60.0,
        )
        service.start()
        backend, owner = start_host_exit_backend(
            bootstrap=bootstrap,
            profile_lease=lease,
            host_preferences_service=service,
        )
        csrf = backend.server.RequestHandlerClass._aqn_csrf_token
        exit_result = request_safe_host_exit(
            backend.url, csrf, timeout_seconds=20.0,
        )
        assert exit_result.get("reason_code") not in {
            "PAPER_CONTROL_REQUIRED", "PAPER_USER_INTENT_UNKNOWN",
            "PAPER_USER_INTENT_CHANGED",
        }, exit_result

        deadline = time.monotonic() + 8.0
        closed = owner.host_exit_status()
        while closed.get("state") != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.02)
            closed = owner.host_exit_status()
        assert closed["state"] == "CLOSED", closed
        assert closed["lease_state"] == "RELEASED"
        assert closed["route_state"] == "DRAINED"
        assert bootstrap._paper_application is None
        assert service._closed is True
    finally:
        if backend is not None:
            if backend.thread.is_alive():
                backend.server.shutdown()
                backend.thread.join(timeout=3.0)
            backend.server.server_close()
        if service is not None and not service._closed:
            service.close(timeout_seconds=3.0)
        if bootstrap._paper_application is not None:
            bootstrap.close()
        if lease._fd >= 0:
            lease.close()


def test_profile_backup_schedule_is_independent_and_close_waits_for_capture(
    tmp_path, monkeypatch,
):
    from aq_next import profile_backup_http
    from aq_next.persistence import profile_backup_schedule

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    schedule_entered = threading.Event()
    release_capture = threading.Event()
    notification_polled = threading.Event()
    created = {}

    class _BackupService:
        def __init__(self, application):
            self.application = application
            created["service"] = self

    class _Schedule:
        def __init__(self, backup_service):
            self.backup_service = backup_service
            self.closed = False
            created["schedule"] = self

        def tick(self):
            if self.closed:
                return self.status()
            created["tick_thread"] = threading.get_ident()
            schedule_entered.set()
            release_capture.wait(5.0)
            return self.status()

        def status(self):
            return {
                "status": (
                    "busy" if schedule_entered.is_set() and not release_capture.is_set()
                    else "queued"
                ),
                "closed": self.closed,
            }

        def prepare_upgrade(self):
            return {"status": "busy", "can_continue": True}

        def close(self):
            self.closed = True

    monkeypatch.setattr(profile_backup_http, "ProfileBackupHttpService", _BackupService)
    monkeypatch.setattr(profile_backup_schedule, "ProfileBackupSchedule", _Schedule)
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
    )
    service._start_account_review_schedule = lambda: None
    service._poll_notifications = lambda: notification_polled.set()
    try:
        service.start()
        assert schedule_entered.wait(2.0)
        assert notification_polled.wait(2.0)
        assert service.profile_backup_service is created["service"]
        assert created["service"].application is bootstrap
        assert created["schedule"].backup_service is created["service"]
        assert created["tick_thread"] != threading.get_ident()
        assert service.status()["backup_schedule"]["status"] == "busy"
        with pytest.raises(ValueError, match="PROFILE_BACKUP_PREPARE_REQUEST_INVALID"):
            service.prepare_upgrade_backup({"unexpected": True})
        prepared = service.prepare_upgrade_backup({})
        assert prepared == {"status": "busy", "can_continue": False}

        closing = service.close(timeout_seconds=0.1)
        assert closing == {
            "state": "BUSY",
            "error": "PROFILE_BACKUP_SCHEDULE_WORKER_ACTIVE",
        }
        assert created["schedule"].closed is True
        assert lease._fd >= 0

        release_capture.set()
        assert service.close(timeout_seconds=3.0)["state"] == "CLOSED"
        assert service._closed is True
    finally:
        release_capture.set()
        if not service._closed:
            service.close(timeout_seconds=3.0)
        if bootstrap._paper_application is not None:
            bootstrap.close()
        if lease._fd >= 0:
            lease.close()


def test_profile_backup_close_waits_for_explicit_upgrade_capture(tmp_path, monkeypatch):
    from aq_next import profile_backup_http
    from aq_next.persistence import profile_backup_schedule

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    prepare_entered = threading.Event()
    release_prepare = threading.Event()
    created = {}

    class _BackupService:
        def __init__(self, application):
            self.application = application

    class _Schedule:
        def __init__(self, backup_service):
            self.backup_service = backup_service
            self.closed = False
            created["schedule"] = self

        def tick(self):
            return self.status()

        def status(self):
            return {"status": "queued", "closed": self.closed}

        def prepare_upgrade(self):
            prepare_entered.set()
            release_prepare.wait(5.0)
            return {
                "status": "succeeded",
                "capture_succeeded": True,
                "bundle_ref": "test-bundle-001",
                "can_continue": True,
            }

        def close(self):
            self.closed = True

    monkeypatch.setattr(profile_backup_http, "ProfileBackupHttpService", _BackupService)
    monkeypatch.setattr(profile_backup_schedule, "ProfileBackupSchedule", _Schedule)
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
    )
    service._start_account_review_schedule = lambda: None
    service._poll_notifications = lambda: None
    prepared_result = {}
    prepare_thread = None
    try:
        service.start()
        service.profile_backup_service
        prepare_thread = threading.Thread(
            target=lambda: prepared_result.update(
                service.prepare_upgrade_backup({}),
            ),
            daemon=True,
        )
        prepare_thread.start()
        assert prepare_entered.wait(2.0)

        closing = service.close(timeout_seconds=0.1)
        assert closing == {
            "state": "BUSY",
            "error": "PROFILE_BACKUP_CAPTURE_ACTIVE",
        }
        assert created["schedule"].closed is True
        assert lease._fd >= 0

        release_prepare.set()
        prepare_thread.join(timeout=3.0)
        assert not prepare_thread.is_alive()
        assert prepared_result["can_continue"] is True
        assert service.close(timeout_seconds=3.0)["state"] == "CLOSED"
    finally:
        release_prepare.set()
        if prepare_thread is not None:
            prepare_thread.join(timeout=3.0)
        if not service._closed:
            service.close(timeout_seconds=3.0)
        if bootstrap._paper_application is not None:
            bootstrap.close()
        if lease._fd >= 0:
            lease.close()


def test_strategy_summary_schedule_uses_independent_host_worker_and_close_fence(
    tmp_path, monkeypatch,
):
    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.research import strategy_summary_schedule

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(bootstrap)
    tick_entered = threading.Event()
    release_tick = threading.Event()
    tick_exited = threading.Event()
    notification_polled = threading.Event()
    created = {"close_calls": 0}

    class _StrategySummarySchedule:
        def __init__(
            self, profile_root, profile_lease, *, account_setup, execute_workbench,
        ):
            created["profile_root"] = Path(profile_root).resolve()
            created["profile_lease"] = profile_lease
            created["account_setup"] = account_setup
            created["execute_workbench"] = execute_workbench
            self.enabled = True

        def tick(self):
            created["tick_thread"] = threading.get_ident()
            tick_entered.set()
            release_tick.wait(5.0)
            tick_exited.set()

        def status(self):
            return {
                "enabled": self.enabled,
                "state": "RUNNING" if not tick_exited.is_set() else "WAITING",
                "in_flight": not tick_exited.is_set(),
            }

        def set_enabled(self, enabled):
            self.enabled = enabled
            return self.status()

        def close(self, timeout=None):
            created["close_calls"] += 1
            created.setdefault("close_timeouts", []).append(timeout)
            if created["close_calls"] == 1:
                return {"state": "CLOSING", "in_flight": True}
            return {"state": "CLOSED", "in_flight": False}

    monkeypatch.setattr(
        strategy_summary_schedule, "StrategySummarySchedule", _StrategySummarySchedule,
    )
    service = BackgroundHostPreferences(
        bootstrap,
        _launch_command(profile),
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=_RegistryAdapter(),
        notification_adapter=_NotificationAdapter(),
        poll_interval_seconds=0.05,
    )
    service._start_profile_backup_schedule = lambda: None
    service._start_account_review_schedule = lambda: None
    service._notification_source_loop = lambda: None
    service._poll_notifications = lambda: (
        created.setdefault("notification_thread", threading.get_ident()),
        notification_polled.set(),
    )
    try:
        service.start()
        assert tick_entered.wait(2.0)
        assert notification_polled.wait(2.0)
        assert created["profile_root"] == profile.resolve()
        assert created["profile_lease"] is lease
        assert created["account_setup"] == bootstrap.account_setup
        assert created["execute_workbench"] == workbench.execute
        assert created["tick_thread"] != threading.get_ident()
        assert created["tick_thread"] != created["notification_thread"]
        assert service.strategy_summary_schedule_status()["state"] == "RUNNING"
        assert service.status()["strategy_summary_schedule"]["in_flight"] is True
        assert service.configure_strategy_summary_schedule({"enabled": False}) == {
            "enabled": False, "state": "RUNNING", "in_flight": True,
        }
        with pytest.raises(ValueError, match="STRATEGY_SUMMARY_SCHEDULE_CONFIG_INVALID"):
            service.configure_strategy_summary_schedule({"enabled": 1})
        with pytest.raises(ValueError, match="STRATEGY_SUMMARY_SCHEDULE_CONFIG_INVALID"):
            service.configure_strategy_summary_schedule({"enabled": True, "extra": False})

        closing = service.close(timeout_seconds=0.05)
        assert closing == {
            "state": "BUSY",
            "error": "STRATEGY_SUMMARY_SCHEDULE_WORKER_ACTIVE",
        }
        assert created["close_calls"] == 0
        lease.assert_owner()
        assert service._closed is False

        release_tick.set()
        assert tick_exited.wait(2.0)
        closing = service.close(timeout_seconds=2.0)
        assert closing == {
            "state": "BUSY",
            "error": "STRATEGY_SUMMARY_SCHEDULE_CLOSE_UNCONFIRMED",
        }
        assert created["close_calls"] == 1
        lease.assert_owner()
        assert service._closed is False

        closed = service.close(timeout_seconds=2.0)
        assert closed["state"] == "CLOSED"
        assert created["close_calls"] == 2
        assert service._closed is True
    finally:
        release_tick.set()
        if not service._closed:
            service.close(timeout_seconds=3.0)
        if bootstrap._paper_application is not None:
            bootstrap.close()
        if lease._fd >= 0:
            lease.close()


@pytest.mark.parametrize("orders_pending", [False, True])
def test_user_safe_exit_records_pause_without_separate_control(tmp_path, monkeypatch, orders_pending):
    from datetime import datetime, timedelta, timezone

    from aq_next.paper_bootstrap import bootstrap_workbench_for
    from aq_next.paper_runtime_resources import build_product_runtime_resources
    from aq_next.persistence.ledger import ClockReading

    profile = tmp_path / "original-user-safe-exit-profile"

    point = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

    class ControlledClock:
        def __call__(self):
            return ClockReading(point, point, "CONTROLLED_COLD_REOPEN_CLOSE")

    def resource_factory(root, configuration, *, profile_lease):
        return build_product_runtime_resources(
            root,
            configuration,
            profile_lease=profile_lease,
            clock_override=ControlledClock(),
            trusted_clock_ready_override=False,
        )

    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(
        profile, lease, resource_factory=resource_factory,
    )
    backend = service = owner = None
    try:
        workbench = bootstrap_workbench_for(bootstrap)
        workbench.execute("initialize_account", {"command_key": "safe-exit-init", "initial_cash": "100000.00"})
        minimal = {
            "symbols": ["600519.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "controlled-unavailable-model",
            "model_provider_id": "CONTROLLED_NO_MODEL_PROVIDER",
            "trading_days": [(point.date() + timedelta(days=i)).isoformat() for i in (1, 2)],
            "data_binding_id": "CONTROLLED_COLD_REOPEN_CLOSE",
            "clock_binding_id": "system-clock",
        }
        derived = workbench.execute("derive_account_configuration", {"minimal": minimal})["configuration"]
        workbench.execute("configure_account", {"command_key": "safe-exit-config", "configuration": derived})
        workbench.execute("assemble_account", {"command_key": "safe-exit-assemble"})
        opened = workbench.execute(
            "open_paper_application",
            {"command_key": "open-user-safe-exit"},
        )
        assert opened["host_origin"] == "OPENED_NOW"
        app = bootstrap.paper_application
        assert app is not None
        ledger = app._runtime.read_ledger()
        scheduler = app._scheduler.status()
        assert ledger["initial_cash"] == "100000.00"
        assert ledger["cash"] == "100000.00"

        assert not app._close_hint_matches(ledger, scheduler)

        controls = []
        original_pause = app._runtime.pause

        def trace_pause(command_key, *, cancel_pending, cancellation_owner):
            controls.append(cancel_pending)
            return original_pause(command_key, cancel_pending=cancel_pending, cancellation_owner=cancellation_owner)

        monkeypatch.setattr(app._runtime, "pause", trace_pause)
        original_pending_count = app._close_pending_count
        if orders_pending:
            monkeypatch.setattr(app, "_close_pending_count", lambda: 1)
        service = BackgroundHostPreferences(
            bootstrap,
            _launch_command(profile),
            execution_adapter=_ExecutionAdapter(),
            registry_adapter=_RegistryAdapter(),
            notification_adapter=_NotificationAdapter(),
            poll_interval_seconds=60.0,
        )
        service.start()
        backend, owner = start_host_exit_backend(
            bootstrap=bootstrap,
            profile_lease=lease,
            host_preferences_service=service,
        )
        if orders_pending:
            # The owner works asynchronously. Observe the terminal rejection
            # over the same timeout granted to the request.
            deadline = time.monotonic() + 2.0
            status = owner.request_host_exit(timeout_seconds=2.0)
            while status["host_worker_alive"] and time.monotonic() < deadline:
                time.sleep(0.01)
                status = owner.host_exit_status()
            assert not status["host_worker_alive"], status
            assert status["state"] == "BUSY", status
            assert status["bootstrap"]["reason_code"] == "PAPER_ORDERS_PENDING", status
            assert status["bootstrap"]["pending_paper_orders"] == 1
            assert status["lease_state"] == "NOT_STARTED"
            lease.assert_owner()
            assert controls == [False]
            monkeypatch.setattr(app, "_close_pending_count", original_pending_count)

        csrf = backend.server.RequestHandlerClass._aqn_csrf_token
        exit_result = request_safe_host_exit(
            backend.url, csrf, timeout_seconds=20.0,
        )
        assert exit_result.get("reason_code") not in {
            "PAPER_CONTROL_REQUIRED", "PAPER_USER_INTENT_UNKNOWN",
            "PAPER_USER_INTENT_CHANGED",
        }, exit_result

        deadline = time.monotonic() + 8.0
        closed = owner.host_exit_status()
        while closed.get("state") != "CLOSED" and time.monotonic() < deadline:
            time.sleep(0.02)
            closed = owner.host_exit_status()
        assert closed["state"] == "CLOSED", json.dumps(closed, sort_keys=True)
        assert closed["lease_state"] == "RELEASED"
        assert closed["route_state"] == "DRAINED"
        assert bootstrap._paper_application is None
        assert service._closed is True
        assert controls == [False]
    finally:
        if backend is not None:
            if backend.thread.is_alive():
                backend.server.shutdown()
                backend.thread.join(timeout=3.0)
            backend.server.server_close()
        if service is not None and not service._closed:
            service.close(timeout_seconds=3.0)
        if bootstrap._paper_application is not None:
            bootstrap.close()
        if lease._fd >= 0:
            lease.close()
