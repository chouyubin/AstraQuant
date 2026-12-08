from __future__ import annotations

import hashlib
import json
import subprocess
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

import aq_next.windows_host_services as host_services
from aq_next.windows_host_services import WindowsHostServices


class _ExecutionAdapter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, int]] = []
        self.fail_request = False

    def request_keep_awake(self) -> bool:
        self.calls.append(("request", threading.get_ident()))
        if self.fail_request:
            raise OSError("injected execution-state failure")
        return True

    def release_keep_awake(self) -> bool:
        self.calls.append(("release", threading.get_ident()))
        return True


class _BlockingExecutionAdapter:
    def __init__(self) -> None:
        self.started = threading.Event()
        self.allow_request = threading.Event()
        self.calls: list[tuple[str, int]] = []

    def request_keep_awake(self) -> bool:
        self.calls.append(("request", threading.get_ident()))
        self.started.set()
        if not self.allow_request.wait(2):
            raise TimeoutError("injected blocking request was not released")
        return True

    def release_keep_awake(self) -> bool:
        self.calls.append(("release", threading.get_ident()))
        return True


class _RegistryAdapter:
    def __init__(self, values: dict[str, str] | None = None) -> None:
        self.values = dict(values or {})
        self.reads: list[str] = []
        self.writes: list[tuple[str, str]] = []
        self.removals: list[tuple[str, str]] = []

    def read_run_value(self, name: str) -> str | None:
        self.reads.append(name)
        return self.values.get(name)

    def write_run_value(self, name: str, command: str) -> None:
        self.writes.append((name, command))
        current = self.values.get(name)
        if current is not None and current != command:
            raise RuntimeError("injected registry conflict")
        self.values[name] = command

    def remove_run_value(self, name: str, expected_command: str) -> None:
        self.removals.append((name, expected_command))
        if self.values.get(name) != expected_command:
            raise RuntimeError("injected ownership mismatch")
        del self.values[name]


class _NotificationAdapter:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, str, float]] = []
        self.fail = False

    def show(
        self,
        notification_id: str,
        title: str,
        message: str,
        timeout_seconds: float,
    ) -> bool:
        self.calls.append((notification_id, title, message, timeout_seconds))
        if self.fail:
            raise TimeoutError("injected toast timeout")
        return True


def _launch_command(profile_root) -> list[str]:
    executable = Path(Path(profile_root).anchor) / "Program Files" / "AstraQuant" / "aqn.exe"
    return [str(executable), "--profile-root", str(profile_root)]


def _service(
    tmp_path,
    *,
    execution=None,
    registry=None,
    notifications=None,
    timeout=1.25,
) -> WindowsHostServices:
    profile_root = tmp_path / "Profile With Spaces"
    return WindowsHostServices(
        profile_root,
        _launch_command(profile_root),
        execution_adapter=execution if execution is not None else _ExecutionAdapter(),
        registry_adapter=registry if registry is not None else _RegistryAdapter(),
        notification_adapter=(
            notifications if notifications is not None else _NotificationAdapter()
        ),
        operation_timeout_seconds=timeout,
    )


def test_constructor_is_side_effect_free_and_defaults_are_conservative(tmp_path):
    execution = _ExecutionAdapter()
    registry = _RegistryAdapter()
    notifications = _NotificationAdapter()
    service = _service(
        tmp_path,
        execution=execution,
        registry=registry,
        notifications=notifications,
    )
    owned_command = subprocess.list2cmdline(_launch_command(service.profile_root))
    registry.values["AstraQuantNext"] = owned_command

    initial = service.status()
    assert initial["keep_awake"]["desired"] is True
    assert initial["login_autostart"]["desired"] is False
    assert initial["windows_notifications"]["desired"] is False
    assert initial["keep_awake"]["state"] == "not_applied"
    assert execution.calls == []
    assert registry.reads == []
    assert registry.writes == []
    assert registry.removals == []
    assert notifications.calls == []

    result = service.apply_preferences({"keep_awake": False})
    assert result["keep_awake"]["state"] == "disabled"
    assert result["login_autostart"]["state"] == "error"
    assert registry.values["AstraQuantNext"] == owned_command
    assert registry.writes == []
    assert registry.removals == []
    assert service.notify("event-1", "Title", "Body")["state"] == "disabled"
    assert notifications.calls == []
    service.close()


def test_keep_awake_request_and_release_use_the_same_long_lived_thread(tmp_path):
    execution = _ExecutionAdapter()
    service = _service(tmp_path, execution=execution)

    applied = service.apply_preferences({"keep_awake": True})
    refreshed = service.apply_preferences({"keep_awake": True})
    assert applied["keep_awake"]["state"] == "applied"
    assert refreshed["keep_awake"]["state"] == "applied"
    released = service.apply_preferences({"keep_awake": False})
    assert released["keep_awake"]["state"] == "disabled"
    assert [action for action, _ in execution.calls] == ["request", "request", "release"]
    assert len({thread_id for _, thread_id in execution.calls}) == 1

    closed = service.close()
    assert closed["closed"] is True
    assert [action for action, _ in execution.calls] == ["request", "request", "release"]
    assert service.close()["closed"] is True


def test_close_releases_an_active_keep_awake_request_on_its_owner_thread(tmp_path):
    execution = _ExecutionAdapter()
    service = _service(tmp_path, execution=execution)
    service.apply_preferences({"keep_awake": True})

    result = service.close()

    assert result["closed"] is True
    assert [action for action, _ in execution.calls] == ["request", "release"]
    assert execution.calls[0][1] == execution.calls[1][1]


def test_autostart_changes_only_for_explicit_setting_and_uses_exact_argv_quoting(tmp_path):
    registry = _RegistryAdapter()
    service = _service(tmp_path, registry=registry)
    command = subprocess.list2cmdline(_launch_command(service.profile_root))

    enabled = service.apply_preferences(
        {"keep_awake": False, "login_autostart": True},
        explicit_fields={"login_autostart"},
    )
    assert enabled["login_autostart"]["state"] == "applied"
    assert registry.writes == [("AstraQuantNext", command)]
    assert registry.values["AstraQuantNext"] == command

    disabled = service.apply_preferences(
        {"login_autostart": False}, explicit_fields={"login_autostart"}
    )
    assert disabled["login_autostart"]["state"] == "disabled"
    assert registry.removals == [("AstraQuantNext", command)]
    assert "AstraQuantNext" not in registry.values
    service.close()


def test_foreign_run_value_is_neither_overwritten_nor_deleted(tmp_path):
    foreign = '"C:\\Users\\user\\other.exe" --keep'
    registry = _RegistryAdapter({"AstraQuantNext": foreign})
    service = _service(tmp_path, registry=registry)

    enabled = service.apply_preferences(
        {"keep_awake": False, "login_autostart": True},
        explicit_fields={"login_autostart"},
    )
    disabled = service.apply_preferences(
        {"login_autostart": False}, explicit_fields={"login_autostart"}
    )

    assert enabled["login_autostart"]["state"] == "error"
    assert disabled["login_autostart"]["state"] == "error"
    assert registry.values["AstraQuantNext"] == foreign
    assert registry.writes == []
    assert registry.removals == []
    service.close()


def test_overlong_or_unbound_autostart_command_is_rejected_without_registry_write(tmp_path):
    profile_root = tmp_path / "Profile With Spaces"
    registry = _RegistryAdapter()
    service = WindowsHostServices(
        profile_root,
        _launch_command(profile_root) + ["x" * 300],
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=registry,
        notification_adapter=_NotificationAdapter(),
    )

    result = service.apply_preferences(
        {"keep_awake": False, "login_autostart": True},
        explicit_fields={"login_autostart"},
    )

    assert result["login_autostart"]["state"] == "error"
    assert "260 characters" in result["login_autostart"]["error"]
    assert registry.writes == []
    service.close()

    unbound_registry = _RegistryAdapter()
    other_profile = tmp_path / "Different Profile"
    unbound = WindowsHostServices(
        profile_root,
        [_launch_command(profile_root)[0], "--profile-root", str(other_profile)],
        execution_adapter=_ExecutionAdapter(),
        registry_adapter=unbound_registry,
        notification_adapter=_NotificationAdapter(),
    )
    unbound_result = unbound.apply_preferences(
        {"keep_awake": False, "login_autostart": True},
        explicit_fields={"login_autostart"},
    )
    assert unbound_result["login_autostart"]["state"] == "error"
    assert "exact absolute profile_root" in unbound_result["login_autostart"]["error"]
    assert unbound_registry.writes == []
    unbound.close()


def test_notifications_use_structured_text_deduplicate_and_allow_retry_after_error(tmp_path):
    notifications = _NotificationAdapter()
    service = _service(tmp_path, notifications=notifications)
    service.apply_preferences({"keep_awake": False, "windows_notifications": True})
    title = "Quote ' and <xml>"
    message = "$(Start-Process bad); <text>safe</text>\n研究文字"

    notifications.fail = True
    failed = service.notify("stable-event-17", title, message)
    assert failed["state"] == "error"
    notifications.fail = False
    sent = service.notify("stable-event-17", title, message)
    duplicate = service.notify("stable-event-17", "changed", "ignored")

    assert sent["state"] == "sent"
    assert duplicate["state"] == "duplicate"
    assert notifications.calls == [
        ("stable-event-17", title, message, 1.25),
        ("stable-event-17", title, message, 1.25),
    ]
    assert service.status()["windows_notifications"]["state"] == "applied"
    service.close()


def test_execution_adapter_failure_is_reported_without_claiming_applied(tmp_path):
    execution = _ExecutionAdapter()
    execution.fail_request = True
    service = _service(tmp_path, execution=execution)

    result = service.apply_preferences({"keep_awake": True})

    assert result["keep_awake"]["state"] == "error"
    assert "injected execution-state failure" in result["keep_awake"]["error"]
    service.close()
    assert service.status()["keep_awake"]["state"] == "error"

@pytest.mark.skipif(host_services.os.name != "nt", reason="Win32 adapter contract")
def test_set_thread_execution_state_uses_system_required_continuous_flags(monkeypatch):
    calls = []

    def fake_set_thread_execution_state(flags):
        calls.append(flags)
        return 1

    fake_dll = SimpleNamespace(SetThreadExecutionState=fake_set_thread_execution_state)
    loaded = []

    def fake_windll(name, *, use_last_error):
        loaded.append((name, use_last_error))
        return fake_dll

    monkeypatch.setattr(host_services.ctypes, "WinDLL", fake_windll)
    adapter = host_services._Win32ExecutionAdapter()

    assert adapter.request_keep_awake() is True
    assert adapter.release_keep_awake() is True
    assert calls == [0x80000001, 0x80000000]
    assert loaded == [("kernel32", True)]


@pytest.mark.skipif(host_services.os.name != "nt", reason="Windows toast transport")
def test_native_toast_uses_fixed_script_and_json_stdin(monkeypatch, tmp_path):
    title = "title with 'quote' and <xml>"
    message = "$(Start-Process bad); <text>safe</text>\n研究文字"
    captured = {}

    def fake_run(argv, **kwargs):
        captured["argv"] = argv
        captured.update(kwargs)
        return SimpleNamespace(returncode=0, stdout="sent\r\n", stderr="")

    monkeypatch.setenv("SystemRoot", str(tmp_path))
    monkeypatch.setattr(host_services.subprocess, "run", fake_run)
    adapter = host_services._WindowsToastAdapter()

    assert adapter.show("event-123", title, message, 2.5) is True
    assert captured["shell"] is False
    assert captured["timeout"] == 2.5
    assert json.loads(captured["input"]) == {
        "id": "event-123",
        "tag": hashlib.sha256(b"event-123").hexdigest(),
        "title": title,
        "message": message,
    }
    script = captured["argv"][-1]
    assert title not in script
    assert message not in script
    assert "CreateTextNode([string]$data.title)" in script
    assert "CreateTextNode([string]$data.message)" in script

    def timeout_run(argv, **kwargs):
        raise subprocess.TimeoutExpired(argv, kwargs["timeout"])

    monkeypatch.setattr(host_services.subprocess, "run", timeout_run)
    with pytest.raises(TimeoutError, match="dispatch timed out"):
        adapter.show("event-timeout", title, message, 0.1)



def test_keep_awake_operation_timeout_stays_bounded_and_close_releases_late_request(tmp_path):
    execution = _BlockingExecutionAdapter()
    service = _service(tmp_path, execution=execution, timeout=0.05)

    result = service.apply_preferences({"keep_awake": True})

    assert execution.started.is_set()
    assert result["keep_awake"]["state"] == "error"
    assert "timed out" in result["keep_awake"]["error"]
    execution.allow_request.set()
    closed = service.close()
    assert closed["closed"] is True
    assert [action for action, _ in execution.calls] == ["request", "release"]
    assert execution.calls[0][1] == execution.calls[1][1]



def test_relative_profile_root_is_rejected():
    try:
        WindowsHostServices(
            "relative-profile",
            [r"C:\Program Files\AstraQuant\aqn.exe", "--profile-root", "relative-profile"],
            execution_adapter=_ExecutionAdapter(),
            registry_adapter=_RegistryAdapter(),
            notification_adapter=_NotificationAdapter(),
        )
    except ValueError as exc:
        assert "absolute path" in str(exc)
    else:
        raise AssertionError("relative profile root must not be rebound to process cwd")
