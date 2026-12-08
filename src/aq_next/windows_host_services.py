from __future__ import annotations

import ctypes
import hashlib
import json
import os
import queue
import subprocess
import threading
import time
from collections import OrderedDict
from collections.abc import Iterable, Mapping, Sequence
from pathlib import Path
from typing import Any


DEFAULT_PREFERENCES: dict[str, bool] = {
    "keep_awake": True,
    "login_autostart": False,
    "windows_notifications": False,
}

_ES_CONTINUOUS = 0x80000000
_ES_SYSTEM_REQUIRED = 0x00000001
_RUN_KEY = r"Software\Microsoft\Windows\CurrentVersion\Run"
_RUN_VALUE_NAME = "AstraQuantNext"
_MAX_RUN_COMMAND_LENGTH = 260
_MAX_NOTIFICATION_IDS = 512
_MAX_NOTIFICATION_ID_LENGTH = 256
_MAX_TITLE_LENGTH = 128
_MAX_MESSAGE_LENGTH = 2048


class _RunValueConflict(RuntimeError):
    pass


class _Win32ExecutionAdapter:
    """Lazy SetThreadExecutionState binding; calls are made by the host worker."""

    def __init__(self) -> None:
        self._dll: Any | None = None
        self._function: Any | None = None

    def _load_function(self):
        if os.name != "nt" or not hasattr(ctypes, "WinDLL"):
            raise NotImplementedError("Windows execution state is unavailable")
        if self._function is None:
            self._dll = ctypes.WinDLL("kernel32", use_last_error=True)
            function = self._dll.SetThreadExecutionState
            function.argtypes = [ctypes.c_uint32]
            function.restype = ctypes.c_uint32
            self._function = function
        return self._function

    def _set(self, flags: int) -> bool:
        function = self._load_function()
        if int(function(flags)) == 0:
            error_code = ctypes.get_last_error()
            raise OSError(error_code, "SetThreadExecutionState failed")
        return True

    def request_keep_awake(self) -> bool:
        return self._set(_ES_CONTINUOUS | _ES_SYSTEM_REQUIRED)

    def release_keep_awake(self) -> bool:
        return self._set(_ES_CONTINUOUS)


class _WindowsRunRegistryAdapter:
    """Small HKCU Run adapter that verifies ownership before write or removal."""

    def read_run_value(self, name: str) -> str | None:
        import winreg

        try:
            with winreg.OpenKey(
                winreg.HKEY_CURRENT_USER,
                _RUN_KEY,
                0,
                winreg.KEY_QUERY_VALUE,
            ) as key:
                try:
                    value, value_type = winreg.QueryValueEx(key, name)
                except FileNotFoundError:
                    return None
        except FileNotFoundError:
            return None
        if value_type != winreg.REG_SZ or not isinstance(value, str):
            raise _RunValueConflict("The application Run value is not a string value")
        return value

    def write_run_value(self, name: str, command: str) -> None:
        import winreg

        with winreg.CreateKeyEx(
            winreg.HKEY_CURRENT_USER,
            _RUN_KEY,
            0,
            winreg.KEY_QUERY_VALUE | winreg.KEY_SET_VALUE,
        ) as key:
            try:
                current, value_type = winreg.QueryValueEx(key, name)
                exists = True
            except FileNotFoundError:
                current, value_type, exists = None, winreg.REG_SZ, False
            if exists and (
                value_type != winreg.REG_SZ
                or not isinstance(current, str)
                or current != command
            ):
                raise _RunValueConflict(
                    "A different value already uses the application Run entry"
                )
            winreg.SetValueEx(key, name, 0, winreg.REG_SZ, command)

    def remove_run_value(self, name: str, expected_command: str) -> None:
        import winreg

        try:
            with winreg.OpenKey(
                winreg.HKEY_CURRENT_USER,
                _RUN_KEY,
                0,
                winreg.KEY_QUERY_VALUE | winreg.KEY_SET_VALUE,
            ) as key:
                try:
                    current, value_type = winreg.QueryValueEx(key, name)
                except FileNotFoundError:
                    return
                if value_type != winreg.REG_SZ or current != expected_command:
                    raise _RunValueConflict(
                        "The application Run entry does not match this profile command"
                    )
                winreg.DeleteValue(key, name)
        except FileNotFoundError:
            return


_TOAST_SCRIPT = r"""
$ErrorActionPreference = 'Stop'
try {
    $raw = [Console]::In.ReadToEnd()
    $data = ConvertFrom-Json -InputObject $raw -ErrorAction Stop
    $null = [Windows.Data.Xml.Dom.XmlDocument, Windows.Data.Xml.Dom.XmlDocument, ContentType = WindowsRuntime]
    $null = [Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime]
    $xml = New-Object Windows.Data.Xml.Dom.XmlDocument
    $xml.LoadXml('<toast><visual><binding template="ToastGeneric"><text></text><text></text></binding></visual></toast>')
    $nodes = $xml.GetElementsByTagName('text')
    [void]$nodes.Item(0).AppendChild($xml.CreateTextNode([string]$data.title))
    [void]$nodes.Item(1).AppendChild($xml.CreateTextNode([string]$data.message))
    $toast = [Windows.UI.Notifications.ToastNotification]::new($xml)
    $toast.Tag = [string]$data.tag
    $toast.Group = 'AstraQuantNext'
    $notifier = [Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier('AstraQuantNext')
    $notifier.Show($toast)
    [Console]::Out.WriteLine('sent')
    exit 0
}
catch {
    [Console]::Error.WriteLine(($_.Exception.Message -replace '[\r\n]+', ' '))
    exit 2
}
"""


class _WindowsToastAdapter:
    """Data-only, fixed PowerShell/WinRT toast transport with a hard timeout."""

    def show(
        self,
        notification_id: str,
        title: str,
        message: str,
        timeout_seconds: float,
    ) -> bool:
        if os.name != "nt":
            raise NotImplementedError("Windows toast notifications are unavailable")
        system_root = Path(os.environ.get("SystemRoot", r"C:\Windows"))
        powershell = (
            system_root
            / "System32"
            / "WindowsPowerShell"
            / "v1.0"
            / "powershell.exe"
        )
        payload = json.dumps(
            {
                "id": notification_id,
                "tag": hashlib.sha256(notification_id.encode("utf-8")).hexdigest(),
                "title": title,
                "message": message,
            },
            ensure_ascii=True,
            separators=(",", ":"),
        )
        try:
            completed = subprocess.run(
                [
                    str(powershell),
                    "-NoLogo",
                    "-NoProfile",
                    "-NonInteractive",
                    "-Command",
                    _TOAST_SCRIPT,
                ],
                input=payload,
                text=True,
                encoding="utf-8",
                errors="replace",
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout_seconds,
                check=False,
                shell=False,
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired as exc:
            raise TimeoutError("Windows notification dispatch timed out") from exc
        if completed.returncode != 0:
            detail = (completed.stderr or completed.stdout or "toast transport failed")
            raise RuntimeError(detail.strip()[:300])
        if "sent" not in (completed.stdout or "").splitlines():
            raise RuntimeError("Windows notification transport returned no success receipt")
        return True


class _ExecutionWorker:
    """Owns the thread-local Windows execution-state request for its full lifetime."""

    def __init__(self, adapter: Any) -> None:
        self._adapter = adapter
        self._commands: queue.Queue[tuple[str, threading.Event, dict[str, Any]]] = (
            queue.Queue()
        )
        self._lock = threading.Lock()
        self._close_record: tuple[threading.Event, dict[str, Any]] | None = None
        self._stopped = threading.Event()
        self._thread = threading.Thread(
            target=self._run,
            name="AstraQuantWindowsExecutionState",
            daemon=True,
        )
        self._thread.start()

    @property
    def is_stopped(self) -> bool:
        return self._stopped.is_set()

    def execute(self, action: str, timeout_seconds: float) -> bool:
        with self._lock:
            if self._close_record is not None:
                raise RuntimeError("execution-state worker is closing")
            event = threading.Event()
            result: dict[str, Any] = {}
            self._commands.put((action, event, result))
        if not event.wait(timeout_seconds):
            raise TimeoutError("Windows execution-state operation timed out")
        if "error" in result:
            raise result["error"]
        return bool(result.get("value", False))

    def close(self, timeout_seconds: float) -> None:
        deadline = time.monotonic() + timeout_seconds
        with self._lock:
            if self._close_record is None:
                event = threading.Event()
                result: dict[str, Any] = {}
                self._close_record = (event, result)
                self._commands.put(("close", event, result))
            event, result = self._close_record
        remaining = max(0.0, deadline - time.monotonic())
        if not event.wait(remaining):
            raise TimeoutError("Windows execution-state worker did not release in time")
        remaining = max(0.0, deadline - time.monotonic())
        self._thread.join(remaining)
        if self._thread.is_alive():
            raise TimeoutError("Windows execution-state worker did not stop in time")
        if "error" in result:
            raise result["error"]

    def _run(self) -> None:
        active = False
        try:
            while True:
                action, event, result = self._commands.get()
                try:
                    if action == "request":
                        succeeded = self._adapter.request_keep_awake()
                        if succeeded is not True:
                            raise RuntimeError(
                                "execution-state adapter did not confirm the request"
                            )
                        active = True
                    elif action == "release":
                        if active:
                            succeeded = self._adapter.release_keep_awake()
                            if succeeded is not True:
                                raise RuntimeError(
                                    "execution-state adapter did not confirm release"
                                )
                            active = False
                    elif action == "close":
                        if active:
                            succeeded = self._adapter.release_keep_awake()
                            if succeeded is not True:
                                raise RuntimeError(
                                    "execution-state adapter did not confirm release"
                                )
                            active = False
                    else:
                        raise ValueError("unknown execution-state worker action")
                    result["value"] = True
                except BaseException as exc:
                    result["error"] = exc
                finally:
                    event.set()
                if action == "close":
                    return
        finally:
            self._stopped.set()


class WindowsHostServices:
    """Thin optional Windows services for the existing, single background host.

    Construction and import do not touch power state, registry, or notifications.
    OS-specific adapters are lazy and can be replaced by small test adapters.
    """

    def __init__(
        self,
        profile_root: str | os.PathLike[str],
        launch_command: Sequence[str],
        *,
        execution_adapter: Any | None = None,
        registry_adapter: Any | None = None,
        notification_adapter: Any | None = None,
        operation_timeout_seconds: float = 4.0,
    ) -> None:
        if isinstance(launch_command, (str, bytes)) or not isinstance(
            launch_command, Sequence
        ):
            raise TypeError("launch_command must be a non-empty argv sequence")
        argv = tuple(launch_command)
        if not argv or any(
            not isinstance(argument, str) or "\x00" in argument for argument in argv
        ):
            raise ValueError("launch_command must contain valid string arguments")
        if (
            isinstance(operation_timeout_seconds, bool)
            or not isinstance(operation_timeout_seconds, (int, float))
            or not 0 < float(operation_timeout_seconds) <= 30.0
        ):
            raise ValueError("operation_timeout_seconds must be between 0 and 30 seconds")

        selected_profile_root = Path(profile_root)
        if not selected_profile_root.is_absolute():
            raise ValueError("profile_root must be an absolute path")
        self.profile_root = Path(os.path.normpath(os.fspath(selected_profile_root)))
        self._launch_command = argv
        self._timeout = float(operation_timeout_seconds)
        self._execution_adapter = (
            execution_adapter
            if execution_adapter is not None
            else (_Win32ExecutionAdapter() if os.name == "nt" else None)
        )
        self._registry_adapter = (
            registry_adapter
            if registry_adapter is not None
            else (_WindowsRunRegistryAdapter() if os.name == "nt" else None)
        )
        self._notification_adapter = (
            notification_adapter
            if notification_adapter is not None
            else (_WindowsToastAdapter() if os.name == "nt" else None)
        )
        self._worker: _ExecutionWorker | None = None
        self._desired = dict(DEFAULT_PREFERENCES)
        self._states: dict[str, dict[str, Any]] = {
            name: {"desired": value, "state": "not_applied", "error": None}
            for name, value in self._desired.items()
        }
        self._lock = threading.RLock()
        self._operation_lock = threading.RLock()
        self._notification_ids: OrderedDict[str, None] = OrderedDict()
        self._closed = False
        self._closing = False

    def apply_preferences(
        self,
        preferences: Mapping[str, bool] | None = None,
        *,
        explicit_fields: Iterable[str] = (),
    ) -> dict[str, Any]:
        updates = {} if preferences is None else dict(preferences)
        unknown = set(updates) - set(DEFAULT_PREFERENCES)
        if unknown:
            raise ValueError(f"unknown Windows host preference: {sorted(unknown)!r}")
        for name, value in updates.items():
            if type(value) is not bool:
                raise TypeError(f"{name} must be a boolean")
        explicit = frozenset(explicit_fields)
        if not explicit <= set(DEFAULT_PREFERENCES):
            raise ValueError("explicit_fields contains an unknown preference")
        if not explicit <= set(updates):
            raise ValueError("every explicit field must be present in preferences")

        with self._operation_lock:
            with self._lock:
                self._ensure_open()
                desired = dict(self._desired)
                desired.update(updates)
                self._desired = desired
            self._apply_keep_awake(desired["keep_awake"])
            self._apply_autostart(
                desired["login_autostart"], "login_autostart" in explicit
            )
            self._apply_notifications(desired["windows_notifications"])
            return self.status()

    def status(self) -> dict[str, Any]:
        with self._lock:
            result = {name: dict(state) for name, state in self._states.items()}
            result["closed"] = self._closed
            return result

    def notify(self, notification_id: str, title: str, message: str) -> dict[str, str]:
        self._validate_notification(notification_id, title, message)
        with self._operation_lock:
            with self._lock:
                self._ensure_open()
                if not self._desired["windows_notifications"]:
                    return {"notification_id": notification_id, "state": "disabled"}
                if self._notification_adapter is None:
                    self._set_status(
                        "windows_notifications",
                        self._desired["windows_notifications"],
                        "unsupported",
                        "Windows notifications are unavailable on this platform",
                    )
                    return {"notification_id": notification_id, "state": "unsupported"}
                if notification_id in self._notification_ids:
                    self._notification_ids.move_to_end(notification_id)
                    return {"notification_id": notification_id, "state": "duplicate"}
                timeout_seconds = self._timeout

            try:
                succeeded = self._notification_adapter.show(
                    notification_id, title, message, timeout_seconds
                )
                if succeeded is not True:
                    raise RuntimeError("notification adapter did not confirm dispatch")
            except NotImplementedError as exc:
                error = self._error_text(exc)
                with self._lock:
                    self._set_status(
                        "windows_notifications",
                        self._desired["windows_notifications"],
                        "unsupported",
                        error,
                    )
                return {"notification_id": notification_id, "state": "unsupported", "error": error}
            except Exception as exc:
                error = self._error_text(exc)
                with self._lock:
                    self._set_status(
                        "windows_notifications",
                        self._desired["windows_notifications"],
                        "error",
                        error,
                    )
                return {"notification_id": notification_id, "state": "error", "error": error}

            with self._lock:
                self._notification_ids[notification_id] = None
                self._notification_ids.move_to_end(notification_id)
                while len(self._notification_ids) > _MAX_NOTIFICATION_IDS:
                    self._notification_ids.popitem(last=False)
                self._set_status(
                    "windows_notifications",
                    self._desired["windows_notifications"],
                    "applied",
                    None,
                )
            return {"notification_id": notification_id, "state": "sent"}

    def close(self) -> dict[str, Any]:
        with self._operation_lock:
            with self._lock:
                if self._closed:
                    return self.status()
                self._closing = True
                worker = self._worker
            if worker is not None:
                try:
                    worker.close(self._timeout)
                except Exception as exc:
                    error = self._error_text(exc)
                    with self._lock:
                        if worker.is_stopped:
                            self._closed = True
                            self._closing = False
                        self._set_status(
                            "keep_awake",
                            self._desired["keep_awake"],
                            "error",
                            error,
                        )
                    return self.status()
            with self._lock:
                self._closed = True
                self._closing = False
                prior_keep_awake = self._states["keep_awake"]
                if not self._desired["keep_awake"]:
                    keep_awake_state, keep_awake_error = "disabled", None
                elif prior_keep_awake["state"] in {"error", "unsupported"}:
                    keep_awake_state = prior_keep_awake["state"]
                    keep_awake_error = prior_keep_awake["error"]
                else:
                    keep_awake_state, keep_awake_error = "not_applied", None
                self._set_status(
                    "keep_awake",
                    self._desired["keep_awake"],
                    keep_awake_state,
                    keep_awake_error,
                )
                return self.status()

    def _apply_keep_awake(self, desired: bool) -> None:
        adapter = self._execution_adapter
        if adapter is None:
            state = "unsupported"
            error = "Windows execution state is unavailable on this platform"
            with self._lock:
                self._set_status("keep_awake", desired, state, error)
            return
        if not desired and self._worker is None:
            with self._lock:
                self._set_status("keep_awake", desired, "disabled", None)
            return
        try:
            if desired:
                if self._worker is None:
                    self._worker = _ExecutionWorker(adapter)
                self._worker.execute("request", self._timeout)
                state, error = "applied", None
            else:
                assert self._worker is not None
                self._worker.execute("release", self._timeout)
                state, error = "disabled", None
        except NotImplementedError as exc:
            state, error = "unsupported", self._error_text(exc)
        except Exception as exc:
            state, error = "error", self._error_text(exc)
        with self._lock:
            self._set_status("keep_awake", desired, state, error)

    def _apply_autostart(self, desired: bool, explicit: bool) -> None:
        adapter = self._registry_adapter
        if adapter is None:
            with self._lock:
                self._set_status(
                    "login_autostart",
                    desired,
                    "unsupported",
                    "Per-user Windows startup is unavailable on this platform",
                )
            return
        try:
            current = adapter.read_run_value(_RUN_VALUE_NAME)
            if desired:
                command = self._format_launch_command()
                if current == command:
                    state, error = "applied", None
                elif not explicit:
                    state, error = (
                        "error",
                        "Startup is desired but the exact application command is not registered",
                    )
                elif current is not None:
                    raise _RunValueConflict(
                        "A different value already uses the application Run entry"
                    )
                else:
                    adapter.write_run_value(_RUN_VALUE_NAME, command)
                    if adapter.read_run_value(_RUN_VALUE_NAME) != command:
                        raise RuntimeError("The application Run value did not persist exactly")
                    state, error = "applied", None
            elif explicit:
                if current is None:
                    state, error = "disabled", None
                else:
                    command = self._format_launch_command()
                    if current != command:
                        raise _RunValueConflict(
                            "The application Run entry does not match this profile command"
                        )
                    adapter.remove_run_value(_RUN_VALUE_NAME, command)
                    if adapter.read_run_value(_RUN_VALUE_NAME) is not None:
                        raise RuntimeError("The application Run value could not be removed")
                    state, error = "disabled", None
            elif current is None:
                state, error = "disabled", None
            else:
                try:
                    command = self._format_launch_command()
                except Exception:
                    command = None
                if command is not None and current == command:
                    state, error = (
                        "error",
                        "A matching startup value remains while startup is disabled; an explicit setting change is required to remove it",
                    )
                else:
                    state, error = (
                        "error",
                        "A foreign or unmatched startup value was left untouched",
                    )
        except NotImplementedError as exc:
            state, error = "unsupported", self._error_text(exc)
        except Exception as exc:
            state, error = "error", self._error_text(exc)
        with self._lock:
            self._set_status("login_autostart", desired, state, error)

    def _apply_notifications(self, desired: bool) -> None:
        if not desired:
            state, error = "disabled", None
        elif self._notification_adapter is None:
            state, error = (
                "unsupported",
                "Windows notifications are unavailable on this platform",
            )
        else:
            state, error = "applied", None
        with self._lock:
            self._set_status("windows_notifications", desired, state, error)

    def _format_launch_command(self) -> str:
        if not os.path.isabs(self._launch_command[0]):
            raise ValueError("launch executable must be an absolute path")
        profile = os.path.normcase(os.path.normpath(os.fspath(self.profile_root)))
        profile_is_bound = False
        for argument in self._launch_command:
            candidate = argument
            if argument.startswith("--") and "=" in argument:
                candidate = argument.split("=", 1)[1]
            if os.path.isabs(candidate) and os.path.normcase(
                os.path.normpath(candidate)
            ) == profile:
                profile_is_bound = True
                break
        if not profile_is_bound:
            raise ValueError("launch_command must include the exact absolute profile_root argument")
        command = subprocess.list2cmdline(list(self._launch_command))
        utf16_length = len(command.encode("utf-16-le")) // 2
        if utf16_length > _MAX_RUN_COMMAND_LENGTH:
            raise ValueError("the quoted startup command exceeds 260 characters")
        return command

    def _set_status(
        self,
        name: str,
        desired: bool,
        state: str,
        error: str | None,
    ) -> None:
        self._states[name] = {
            "desired": desired,
            "state": state,
            "error": error,
        }

    def _ensure_open(self) -> None:
        if self._closed or self._closing:
            raise RuntimeError("Windows host services are closing or closed")

    @staticmethod
    def _error_text(exc: BaseException) -> str:
        if isinstance(exc, TimeoutError):
            return str(exc)[:240]
        detail = str(exc).replace("\r", " ").replace("\n", " ").strip()
        return f"{type(exc).__name__}: {detail[:200]}" if detail else type(exc).__name__

    @staticmethod
    def _validate_notification(notification_id: str, title: str, message: str) -> None:
        if not isinstance(notification_id, str) or not notification_id.strip():
            raise ValueError("notification_id must be a non-empty stable string")
        if len(notification_id) > _MAX_NOTIFICATION_ID_LENGTH or "\x00" in notification_id:
            raise ValueError("notification_id exceeds its safe length")
        if not isinstance(title, str) or len(title) > _MAX_TITLE_LENGTH or "\x00" in title:
            raise ValueError("notification title exceeds its safe length")
        if not isinstance(message, str) or len(message) > _MAX_MESSAGE_LENGTH or "\x00" in message:
            raise ValueError("notification message exceeds its safe length")
