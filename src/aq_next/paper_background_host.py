"""Small, non-financial rendezvous helpers for the single Paper desktop host.

The original desktop process keeps the ProfileLease, Bootstrap, Backend, and
HostExitOwner.  A second foreground window may only discover and display that
same loopback backend; this module never creates a Paper owner or changes run
state.
"""

from __future__ import annotations

from contextlib import contextmanager
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any, Callable, Mapping
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import Request
import uuid

from aq_next.weixin_watchdog import PreopenCanary


RECORD_SCHEMA = "AQN-PAPER-BACKGROUND-HOST/1"
IDENTITY_PATH = "/api/desktop/background-host/identity"
RESTORE_STATUS_PATH = "/api/desktop/background-host/restore-status"
_RECORD_FIELDS = frozenset({
    "schema", "profile_digest", "instance_id", "process_id", "url",
})
_INSTANCE_ID = re.compile(r"^[0-9a-f]{32}$")
_MAX_RECORD_BYTES = 4096
_METADATA_LOCK_TIMEOUT_SECONDS = 2.0
_NOTIFICATION_SOURCE_NAMES = (
    "strategy_optimization", "risk_policy", "team_recovery", "research_followup", "close_available",
)


class _LoopbackResponse:
    def __init__(self, connection: http.client.HTTPConnection, response: http.client.HTTPResponse):
        self._connection = connection
        self._response = response
        self.status = response.status

    def read(self, amount: int = -1) -> bytes:
        return self._response.read(amount)

    def __enter__(self) -> "_LoopbackResponse":
        return self

    def __exit__(self, *_args: object) -> None:
        self._response.close()
        self._connection.close()


def loopback_open(url_or_request: str | Request, *, timeout: float = 5.0) -> _LoopbackResponse:
    """Make direct HTTP calls to 127.0.0.1 without proxy or TLS-store setup."""
    if isinstance(url_or_request, Request):
        url = url_or_request.full_url
        method = url_or_request.get_method()
        body = url_or_request.data
        headers = dict(url_or_request.header_items())
    else:
        url = url_or_request
        method = "GET"
        body = None
        headers = {}
    parsed = urlsplit(url)
    try:
        port = parsed.port
    except ValueError:
        port = None
    if (parsed.scheme != "http" or parsed.hostname != "127.0.0.1"
            or type(port) is not int or not 1 <= port <= 65535
            or parsed.username is not None or parsed.password is not None
            or parsed.fragment):
        raise ValueError("PAPER_BACKGROUND_LOOPBACK_URL_INVALID")
    path = parsed.path or "/"
    if parsed.query:
        path += "?" + parsed.query
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        connection.request(method, path, body=body, headers=headers)
        response = connection.getresponse()
    except BaseException:
        connection.close()
        raise
    return _LoopbackResponse(connection, response)


def new_instance_id() -> str:
    return uuid.uuid4().hex


def profile_digest(profile_root: str | Path) -> str:
    path = Path(profile_root).expanduser().resolve(strict=False)
    canonical = os.path.normcase(os.path.normpath(str(path)))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


@contextmanager
def _metadata_lock(record_path: Path):
    """Serialize record publication and owner cleanup across processes.

    The lock protects only this disposable discovery metadata. It never locks
    or replaces the financial profile, Paper ledger, Bootstrap, or Lease.
    """
    lock_path = record_path.with_name(record_path.name + ".lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    flags = os.O_CREAT | os.O_RDWR | getattr(os, "O_BINARY", 0) | os.O_APPEND
    descriptor = os.open(lock_path, flags, 0o600)
    acquired = False
    deadline = time.monotonic() + _METADATA_LOCK_TIMEOUT_SECONDS
    try:
        # Ensure byte zero exists for the Windows byte-range lock. Concurrent
        # first openers may each append one harmless byte; all use byte zero.
        if os.fstat(descriptor).st_size == 0:
            os.write(descriptor, b"\0")
            os.fsync(descriptor)
        if os.name == "nt":
            import msvcrt

            while True:
                os.lseek(descriptor, 0, os.SEEK_SET)
                try:
                    msvcrt.locking(descriptor, msvcrt.LK_NBLCK, 1)
                    acquired = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("PAPER_BACKGROUND_METADATA_LOCK_TIMEOUT") from None
                    time.sleep(0.01)
        else:
            import fcntl

            while True:
                try:
                    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    acquired = True
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise TimeoutError("PAPER_BACKGROUND_METADATA_LOCK_TIMEOUT") from None
                    time.sleep(0.01)
        yield
    finally:
        if acquired:
            try:
                if os.name == "nt":
                    import msvcrt

                    os.lseek(descriptor, 0, os.SEEK_SET)
                    msvcrt.locking(descriptor, msvcrt.LK_UNLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(descriptor, fcntl.LOCK_UN)
            finally:
                os.close(descriptor)
        else:
            os.close(descriptor)


def _valid_url(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        return False
    return bool(
        parsed.scheme == "http"
        and parsed.hostname == "127.0.0.1"
        and type(port) is int and 1 <= port <= 65535
        and parsed.username is None and parsed.password is None
        and parsed.path in {"", "/"}
        and not parsed.query and not parsed.fragment
    )


@dataclass(frozen=True, slots=True)
class BackgroundHostRecord:
    profile_digest: str
    instance_id: str
    process_id: int
    url: str


_HOST_TRANSITION_KINDS = frozenset({
    "PROCESS_START",
    "SUSPEND_BEGIN",
    "RESUME",
    "SESSION_LOCK",
    "SESSION_UNLOCK",
})
_HOST_TRANSITION_HISTORY_LIMIT = 64
_POWER_EVENT_KINDS = {
    0x0004: "SUSPEND_BEGIN",  # PBT_APMSUSPEND
    0x0006: "RESUME",  # Legacy PBT_APMRESUMECRITICAL
    0x0007: "RESUME",  # PBT_APMRESUMESUSPEND
    0x0012: "RESUME",  # PBT_APMRESUMEAUTOMATIC
}
_WTS_SESSION_EVENT_KINDS = {
    0x0007: "SESSION_LOCK",  # WTS_SESSION_LOCK
    0x0008: "SESSION_UNLOCK",  # WTS_SESSION_UNLOCK
}


@dataclass(frozen=True, slots=True)
class HostTransitionEvent:
    """A bounded, process-local host event; it carries no Paper authority."""

    sequence: int
    kind: str
    source_event: str
    observed_monotonic_ns: int
    profile_digest: str
    instance_id: str
    process_id: int
    session_id: int | None = None


class HostTransitionJournal:
    """Retain lifecycle notifications for the exact existing desktop owner.

    The journal is process-local observation only. It does not persist to the
    profile, inspect or mutate the Ledger, pause/resume the Scheduler, or
    qualify recovery. PaperApplication consumes this signal through the exact
    ProfileLease before its pump can provide a financial recovery barrier.
    """

    def __init__(self, owner: BackgroundHostRecord):
        if (
            type(owner) is not BackgroundHostRecord
            or not re.fullmatch(r"[0-9a-f]{64}", owner.profile_digest)
            or not _INSTANCE_ID.fullmatch(owner.instance_id)
            or type(owner.process_id) is not int
            or owner.process_id < 1
            or not _valid_url(owner.url)
        ):
            raise ValueError("PAPER_BACKGROUND_HOST_TRANSITION_OWNER_INVALID")
        self._owner = owner
        self._lock = threading.Lock()
        self._events: deque[HostTransitionEvent] = deque(
            maxlen=_HOST_TRANSITION_HISTORY_LIMIT
        )
        self._sequence = 0
        # Generation changes only when the host observes a process start or
        # sleep/wake boundary. Session lock/unlock remains telemetry and never
        # triggers a Paper recovery check by itself.
        self._recovery_generation = 1
        self._power_state = "NO_TRANSITION_OBSERVED"
        self._recovery_required = False
        self._resume_seen_since_suspend = False
        self._session_locked: bool | None = None
        self._startup_check_required = True
        self._append_locked("PROCESS_START", "HOST_ENTRY")

    def _append_locked(
        self,
        kind: str,
        source_event: str,
        *,
        session_id: int | None = None,
    ) -> HostTransitionEvent:
        self._sequence += 1
        event = HostTransitionEvent(
            sequence=self._sequence,
            kind=kind,
            source_event=source_event[:96],
            observed_monotonic_ns=time.monotonic_ns(),
            profile_digest=self._owner.profile_digest,
            instance_id=self._owner.instance_id,
            process_id=self._owner.process_id,
            session_id=session_id,
        )
        self._events.append(event)
        return event

    def observe(
        self,
        kind: str,
        *,
        source_event: str,
        session_id: int | None = None,
    ) -> HostTransitionEvent | None:
        """Record a recognized OS event without changing Paper state."""
        if type(kind) is not str or kind not in _HOST_TRANSITION_KINDS - {"PROCESS_START"}:
            raise ValueError("PAPER_BACKGROUND_HOST_TRANSITION_KIND_INVALID")
        if type(source_event) is not str or not source_event or len(source_event) > 256:
            raise ValueError("PAPER_BACKGROUND_HOST_TRANSITION_SOURCE_INVALID")
        if session_id is not None and (type(session_id) is not int or session_id < 0):
            raise ValueError("PAPER_BACKGROUND_HOST_TRANSITION_SESSION_INVALID")
        with self._lock:
            if kind == "SUSPEND_BEGIN":
                if self._power_state == "SUSPEND_REQUESTED":
                    return None
                self._power_state = "SUSPEND_REQUESTED"
                self._recovery_required = True
                self._recovery_generation += 1
                self._resume_seen_since_suspend = False
            elif kind == "RESUME":
                # Windows may send RESUMEAUTOMATIC followed by RESUMESUSPEND.
                # They describe one return from sleep; dedupe that pair until
                # a later suspend begins. SUSPEND_BEGIN and RESUME each retain
                # their own generation boundary.
                if self._resume_seen_since_suspend:
                    return None
                # Sleep begin and wake are separate recovery boundaries. The
                # pre-sleep generation stays held while power_state is
                # SUSPEND_REQUESTED; this second increment makes the post-wake
                # check a distinct generation. Unpaired resumes still count.
                self._recovery_generation += 1
                self._power_state = "RECOVERY_REQUIRED"
                self._recovery_required = True
                self._resume_seen_since_suspend = True
            elif kind == "SESSION_LOCK":
                if self._session_locked is True:
                    return None
                self._session_locked = True
            elif kind == "SESSION_UNLOCK":
                if self._session_locked is False:
                    return None
                self._session_locked = False
            return self._append_locked(kind, source_event, session_id=session_id)

    def snapshot(self) -> dict[str, Any]:
        """Return immutable-owner facts for the Application recovery barrier."""
        with self._lock:
            events = tuple(self._events)
            return {
                "schema": "AQN-PAPER-HOST-TRANSITIONS/1",
                "profile_digest": self._owner.profile_digest,
                "instance_id": self._owner.instance_id,
                "process_id": self._owner.process_id,
                "sequence": self._sequence,
                "recovery_generation": self._recovery_generation,
                "power_state": self._power_state,
                "recovery_required": self._recovery_required,
                "session_locked": self._session_locked,
                "startup_check_required": self._startup_check_required,
                "history_truncated": self._sequence > len(events),
                "events": [
                    {
                        "sequence": event.sequence,
                        "kind": event.kind,
                        "source_event": event.source_event,
                        "observed_monotonic_ns": event.observed_monotonic_ns,
                        "profile_digest": event.profile_digest,
                        "instance_id": event.instance_id,
                        "process_id": event.process_id,
                        "session_id": event.session_id,
                    }
                    for event in events
                ],
            }


def _power_transition_kind(event_type: object) -> str | None:
    if type(event_type) is not int:
        return None
    return _POWER_EVENT_KINDS.get(event_type)


def _session_transition_kind(event_type: object) -> str | None:
    if type(event_type) is not int:
        return None
    return _WTS_SESSION_EVENT_KINDS.get(event_type)


class WindowsHostTransitionMonitor:
    """Listen for suspend/resume and lock/unlock in a hidden native window.

    Notifications feed only the process-local HostTransitionJournal. The
    original Application must revalidate before its scheduler pump can run.
    """

    _WM_POWERBROADCAST = 0x0218
    _WM_WTSSESSION_CHANGE = 0x02B1
    _WM_QUIT = 0x0012
    _NOTIFY_FOR_THIS_SESSION = 0

    def __init__(
        self,
        journal: HostTransitionJournal,
        *,
        native_runner: Callable[["WindowsHostTransitionMonitor"], None] | None = None,
    ):
        if type(journal) is not HostTransitionJournal:
            raise TypeError("PAPER_BACKGROUND_HOST_TRANSITION_JOURNAL_REQUIRED")
        self._journal = journal
        self._native_runner = native_runner
        self._ready = threading.Event()
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._thread_id: int | None = None
        self._startup_error: str | None = None

    def start(self, *, timeout: float = 5.0) -> None:
        if self._native_runner is None and os.name != "nt":
            raise RuntimeError("PAPER_BACKGROUND_HOST_TRANSITION_WINDOWS_REQUIRED")
        with self._lock:
            if self._thread is not None:
                raise RuntimeError("PAPER_BACKGROUND_HOST_TRANSITION_ALREADY_STARTED")
            self._thread = threading.Thread(
                target=self._run,
                name="aqn-background-host-transition-monitor",
                daemon=True,
            )
            self._thread.start()
        if not self._ready.wait(max(0.0, timeout)):
            self.close(timeout=timeout)
            raise RuntimeError("PAPER_BACKGROUND_HOST_TRANSITION_START_TIMEOUT")
        if self._startup_error is not None:
            error = self._startup_error
            self.close(timeout=timeout)
            raise RuntimeError(
                "PAPER_BACKGROUND_HOST_TRANSITION_START_FAILED:" + error
            )

    def _run(self) -> None:
        try:
            if self._native_runner is not None:
                self._native_runner(self)
            else:
                self._run_windows_message_loop()
        except BaseException as exc:
            self._startup_error = type(exc).__name__
            self._ready.set()

    def _run_windows_message_loop(self) -> None:
        import ctypes
        from ctypes import wintypes

        LRESULT = ctypes.c_ssize_t
        WNDPROC = ctypes.WINFUNCTYPE(
            LRESULT,
            wintypes.HWND,
            wintypes.UINT,
            wintypes.WPARAM,
            wintypes.LPARAM,
        )

        class POINT(ctypes.Structure):
            _fields_ = [("x", wintypes.LONG), ("y", wintypes.LONG)]

        class MSG(ctypes.Structure):
            _fields_ = [
                ("hwnd", wintypes.HWND),
                ("message", wintypes.UINT),
                ("wParam", wintypes.WPARAM),
                ("lParam", wintypes.LPARAM),
                ("time", wintypes.DWORD),
                ("pt", POINT),
            ]

        class WNDCLASSW(ctypes.Structure):
            _fields_ = [
                ("style", wintypes.UINT),
                ("lpfnWndProc", WNDPROC),
                ("cbClsExtra", ctypes.c_int),
                ("cbWndExtra", ctypes.c_int),
                ("hInstance", wintypes.HINSTANCE),
                ("hIcon", wintypes.HANDLE),
                ("hCursor", wintypes.HANDLE),
                ("hbrBackground", wintypes.HANDLE),
                ("lpszMenuName", wintypes.LPCWSTR),
                ("lpszClassName", wintypes.LPCWSTR),
            ]

        user32 = ctypes.WinDLL("user32", use_last_error=True)
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        wtsapi32 = ctypes.WinDLL("wtsapi32", use_last_error=True)
        kernel32.GetModuleHandleW.argtypes = (wintypes.LPCWSTR,)
        kernel32.GetModuleHandleW.restype = wintypes.HMODULE
        kernel32.GetCurrentThreadId.argtypes = ()
        kernel32.GetCurrentThreadId.restype = wintypes.DWORD
        user32.DefWindowProcW.argtypes = (
            wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM,
        )
        user32.DefWindowProcW.restype = LRESULT
        user32.RegisterClassW.argtypes = (ctypes.POINTER(WNDCLASSW),)
        user32.RegisterClassW.restype = wintypes.ATOM
        user32.CreateWindowExW.argtypes = (
            wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
            ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
            wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, wintypes.LPVOID,
        )
        user32.CreateWindowExW.restype = wintypes.HWND
        user32.GetMessageW.argtypes = (
            ctypes.POINTER(MSG), wintypes.HWND, wintypes.UINT, wintypes.UINT,
        )
        user32.GetMessageW.restype = ctypes.c_int
        user32.TranslateMessage.argtypes = (ctypes.POINTER(MSG),)
        user32.TranslateMessage.restype = wintypes.BOOL
        user32.DispatchMessageW.argtypes = (ctypes.POINTER(MSG),)
        user32.DispatchMessageW.restype = LRESULT
        user32.DestroyWindow.argtypes = (wintypes.HWND,)
        user32.DestroyWindow.restype = wintypes.BOOL
        user32.UnregisterClassW.argtypes = (wintypes.LPCWSTR, wintypes.HINSTANCE)
        user32.UnregisterClassW.restype = wintypes.BOOL
        user32.PostThreadMessageW.argtypes = (
            wintypes.DWORD, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM,
        )
        user32.PostThreadMessageW.restype = wintypes.BOOL
        wtsapi32.WTSRegisterSessionNotification.argtypes = (
            wintypes.HWND, wintypes.DWORD,
        )
        wtsapi32.WTSRegisterSessionNotification.restype = wintypes.BOOL
        wtsapi32.WTSUnRegisterSessionNotification.argtypes = (wintypes.HWND,)
        wtsapi32.WTSUnRegisterSessionNotification.restype = wintypes.BOOL

        thread_id = kernel32.GetCurrentThreadId()
        self._thread_id = int(thread_id)
        class_name = (
            "AqnHostTransition_"
            + str(self._journal.snapshot()["process_id"])
            + "_"
            + self._journal.snapshot()["instance_id"]
        )

        def window_proc(hwnd, message, wparam, lparam):
            try:
                if message == self._WM_POWERBROADCAST:
                    kind = _power_transition_kind(int(wparam))
                    if kind is not None:
                        self._journal.observe(
                            kind,
                            source_event=f"WM_POWERBROADCAST:{int(wparam):#x}",
                        )
                        return 1
                elif message == self._WM_WTSSESSION_CHANGE:
                    kind = _session_transition_kind(int(wparam))
                    if kind is not None:
                        self._journal.observe(
                            kind,
                            source_event=f"WM_WTSSESSION_CHANGE:{int(wparam):#x}",
                            session_id=int(lparam),
                        )
                        return 0
            except BaseException:
                # Never unwind a Python exception through a native WndProc.
                self._startup_error = "CALLBACK_FAILED"
            return user32.DefWindowProcW(hwnd, message, wparam, lparam)

        callback = WNDPROC(window_proc)
        window_class = WNDCLASSW()
        window_class.lpfnWndProc = callback
        window_class.hInstance = kernel32.GetModuleHandleW(None)
        window_class.lpszClassName = class_name
        atom = user32.RegisterClassW(ctypes.byref(window_class))
        if not atom:
            raise ctypes.WinError(ctypes.get_last_error())
        hwnd = None
        session_registered = False
        try:
            hwnd = user32.CreateWindowExW(
                0, class_name, class_name, 0,
                0, 0, 0, 0, None, None, window_class.hInstance, None,
            )
            if not hwnd:
                raise ctypes.WinError(ctypes.get_last_error())
            if not wtsapi32.WTSRegisterSessionNotification(
                hwnd, self._NOTIFY_FOR_THIS_SESSION,
            ):
                raise ctypes.WinError(ctypes.get_last_error())
            session_registered = True
            self._ready.set()
            message_record = MSG()
            while not self._stop.is_set():
                result = user32.GetMessageW(
                    ctypes.byref(message_record), None, 0, 0,
                )
                if result == 0:
                    break
                if result == -1:
                    raise ctypes.WinError(ctypes.get_last_error())
                user32.TranslateMessage(ctypes.byref(message_record))
                user32.DispatchMessageW(ctypes.byref(message_record))
        finally:
            if session_registered:
                wtsapi32.WTSUnRegisterSessionNotification(hwnd)
            if hwnd:
                user32.DestroyWindow(hwnd)
            user32.UnregisterClassW(class_name, window_class.hInstance)

    def _mark_native_ready(self) -> None:
        """Test seam for an injected native runner; no OS calls are made."""
        self._ready.set()

    def close(self, *, timeout: float = 2.0) -> None:
        self._stop.set()
        with self._lock:
            thread = self._thread
            thread_id = self._thread_id
        if thread is None:
            return
        if thread.is_alive() and thread_id is not None and self._native_runner is None:
            try:
                import ctypes
                from ctypes import wintypes

                user32 = ctypes.WinDLL("user32", use_last_error=True)
                user32.PostThreadMessageW.argtypes = (
                    wintypes.DWORD, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM,
                )
                user32.PostThreadMessageW.restype = wintypes.BOOL
                user32.PostThreadMessageW(thread_id, self._WM_QUIT, 0, 0)
            except (AttributeError, OSError):
                pass
        thread.join(max(0.0, timeout))
        if thread.is_alive():
            raise RuntimeError("PAPER_BACKGROUND_HOST_TRANSITION_CLOSE_TIMEOUT")
        with self._lock:
            self._thread = None

    def status(self) -> dict[str, Any]:
        with self._lock:
            thread = self._thread
            running = thread is not None and thread.is_alive()
        return {
            "state": "RUNNING" if running else "STOPPED",
            "startup_error": self._startup_error,
        }


_HOST_ALERT_MESSAGES = {
    "RISK_BLOCKED": "A Paper risk control blocked an action. Review the local status page.",
    "RISK_LOCK_TRIGGERED": "A Paper risk lock was triggered. Review the local status page.",
    "RISK_PROMPT_INJECTION_BLOCKED": "A research instruction was blocked by a safety control.",
    "ORDER_REJECTED": "A Paper order was rejected. Review the local status page.",
    "QUOTA_RESERVATION_REJECTED": "A Paper capacity check rejected an action. Review the local status page.",
    "ERROR_RECOVERABLE": "The Paper host recorded a recoverable error. Review the local status page.",
}


class BackgroundHostPreferences:
    """Keep nonfinancial host preferences with the existing Bootstrap owner.

    This component has no Paper authority. It persists only desired desktop
    flags and a cursor into the original RiskEventStream. Platform state is
    returned separately and is never inferred from the persisted flags.
    """

    def __init__(
        self,
        application: object,
        launch_command: list[str] | tuple[str, ...],
        *,
        execution_adapter: object | None = None,
        registry_adapter: object | None = None,
        notification_adapter: object | None = None,
        poll_interval_seconds: float = 1.0,
        account_review_clock: Callable[[], Any] | None = None,
        notification_clock: Callable[[], datetime] | None = None,
    ) -> None:
        from aq_next.paper_bootstrap import (
            require_issued_bootstrap_application,
        )
        from aq_next.persistence.host_preferences import HostPreferences
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.windows_host_services import WindowsHostServices

        application = require_issued_bootstrap_application(application)
        lease = getattr(application, "_profile_lease", None)
        if type(lease) is not ProfileLease:
            raise ValueError("PAPER_BACKGROUND_HOST_PREFERENCES_LEASE_REQUIRED")
        lease.assert_owner()
        root = Path(application.profile_dir).expanduser().absolute().resolve(strict=True)
        if lease.profile_root.expanduser().absolute().resolve(strict=True) != root:
            raise ValueError("PAPER_BACKGROUND_HOST_PREFERENCES_BINDING_INVALID")
        if (
            isinstance(poll_interval_seconds, bool)
            or not isinstance(poll_interval_seconds, (int, float))
            or not 0.05 <= float(poll_interval_seconds) <= 60.0
        ):
            raise ValueError("PAPER_BACKGROUND_HOST_PREFERENCES_POLL_INTERVAL_INVALID")
        if notification_clock is not None and not callable(notification_clock):
            raise ValueError("PAPER_BACKGROUND_HOST_NOTIFICATION_CLOCK_INVALID")

        self._application = application
        self._lease = lease
        self._root = root
        self._account_review_clock = account_review_clock
        self._notification_clock = notification_clock or (
            lambda: datetime.now(timezone.utc)
        )
        self._store = HostPreferences(lease)
        self._platform = WindowsHostServices(
            root,
            launch_command,
            execution_adapter=execution_adapter,
            registry_adapter=registry_adapter,
            notification_adapter=notification_adapter,
        )
        self._poll_interval = float(poll_interval_seconds)
        self._guard = threading.RLock()
        self._operation_lock = threading.RLock()
        self._started = False
        self._closing = False
        self._closed = False
        self._start_error: str | None = None
        self._apply_error: str | None = None
        self._stream_state = "STARTING"
        self._stream_error: str | None = None
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._notification_source_threads: dict[str, threading.Thread] = {}
        self._notification_dispatch_thread: threading.Thread | None = None
        self._notification_dispatch_state = "STARTING"
        self._notification_dispatch_error: str | None = None
        self._review_thread: threading.Thread | None = None
        self._preopen_thread: threading.Thread | None = None
        self._preopen_canary = PreopenCanary()
        self._local_research_preparation = "LOCAL_RESEARCH_PREPARATION_PENDING"
        self._backup_thread: threading.Thread | None = None
        self._strategy_summary_thread: threading.Thread | None = None
        self._backup_init_lock = threading.Lock()
        self._backup_initialization_attempted = False
        self._backup_service = None
        self._backup_schedule = None
        self._backup_schedule_error: str | None = None
        self._backup_prepare_inflight = 0
        self._backup_prepare_condition = threading.Condition(self._guard)
        self._review_schedule = None
        self._review_schedule_error: str | None = None
        self._strategy_summary_init_lock = threading.Lock()
        self._strategy_summary_initialization_attempted = False
        self._strategy_summary_schedule = None
        self._strategy_summary_schedule_error: str | None = None
        self._notification_center = None
        self._notification_center_account_id: str | None = None
        self._notification_center_error: str | None = None
        self._notification_source_states = {
            name: {"state": "STARTING", "error": None, "updated_at": None}
            for name in _NOTIFICATION_SOURCE_NAMES
        }

    def matches(self, application: object, lease: object) -> bool:
        return (
            application is self._application
            and lease is self._lease
            and Path(getattr(application, "profile_dir", ""))
            .expanduser().resolve(strict=False) == self._root
        )

    def start(self) -> dict[str, Any]:
        with self._operation_lock:
            with self._guard:
                if self._started or self._closing or self._closed:
                    raise RuntimeError("PAPER_BACKGROUND_HOST_PREFERENCES_ALREADY_STARTED")
                self._started = True
            try:
                stored = self._store.read()
                runtime = self._platform.apply_preferences(
                    stored["desired"], explicit_fields=(),
                )
                if type(runtime) is not dict:
                    raise RuntimeError("WINDOWS_HOST_SERVICE_STATUS_INVALID")
            except Exception as exc:
                self._start_error = self._error_code(
                    exc, "HOST_PREFERENCES_START_UNAVAILABLE",
                )
                self._stream_state = "UNAVAILABLE"
                self._stream_error = self._start_error
            if not self._stop.is_set():
                thread = threading.Thread(
                    target=self._notification_loop,
                    name="aqn-background-host-notifications",
                    daemon=True,
                )
                with self._guard:
                    if not self._closing and not self._closed:
                        try:
                            thread.start()
                            self._thread = thread
                        except Exception:
                            self._stream_state = "UNAVAILABLE"
                            self._stream_error = "HOST_NOTIFICATION_WORKER_UNAVAILABLE"
                dispatch_thread = threading.Thread(
                    target=self._notification_dispatch_loop,
                    name="aqn-background-host-notification-delivery",
                    daemon=True,
                )
                with self._guard:
                    if not self._closing and not self._closed:
                        try:
                            dispatch_thread.start()
                            self._notification_dispatch_thread = dispatch_thread
                        except Exception:
                            self._notification_dispatch_state = "UNAVAILABLE"
                            self._notification_dispatch_error = "HOST_NOTIFICATION_DISPATCH_WORKER_UNAVAILABLE"
                for source_name in _NOTIFICATION_SOURCE_NAMES:
                    source_thread = threading.Thread(
                        target=self._notification_source_loop,
                        args=(source_name,),
                        name=f"aqn-background-host-notification-{source_name}",
                        daemon=True,
                    )
                    start_failed = False
                    with self._guard:
                        if self._closing or self._closed:
                            break
                        try:
                            source_thread.start()
                            self._notification_source_threads[source_name] = source_thread
                        except Exception:
                            start_failed = True
                    if start_failed:
                        self._set_notification_source_state(
                            source_name,
                            "UNAVAILABLE",
                            "NOTIFICATION_SOURCE_WORKER_UNAVAILABLE",
                            0,
                        )
            self._start_profile_backup_schedule()
            self._start_account_review_schedule()
            self._start_strategy_summary_schedule()
            with self._guard:
                if not (self._closing or self._closed):
                    self._preopen_thread = threading.Thread(
                        target=self._preopen_loop, name="aqn-weixin-preopen", daemon=True,
                    )
                    self._preopen_thread.start()
            try:
                return self.status()
            except Exception:
                return {
                    "schema": "AQN-HOST-PREFERENCES/1",
                    "state": "UNAVAILABLE",
                    "error": self._start_error or "HOST_PREFERENCES_UNAVAILABLE",
                    "runtime": self._platform.status(),
                }

    def status(self) -> dict[str, Any]:
        stored = self._store.read()
        notification_config = self._store.read_notification_config()
        with self._guard:
            stream_state = self._stream_state
            stream_error = self._stream_error
            start_error = self._start_error
            apply_error = self._apply_error
            closing = self._closing
            closed = self._closed
            backup_schedule = self._backup_schedule
            backup_schedule_error = self._backup_schedule_error
            review_schedule = self._review_schedule
            review_schedule_error = self._review_schedule_error
            local_research_preparation = self._local_research_preparation
            strategy_summary_schedule = self._strategy_summary_schedule
            strategy_summary_schedule_error = self._strategy_summary_schedule_error
            notification_center = self._notification_center
            notification_center_error = self._notification_center_error
            notification_source_states = {
                name: {
                    **value,
                    "state": "CLOSED" if closed else "CLOSING" if closing else value["state"],
                    "worker_alive": (
                        self._notification_source_threads[name].is_alive()
                        if name in self._notification_source_threads else False
                    ),
                }
                for name, value in self._notification_source_states.items()
            }
            dispatch_status = {
                "state": "CLOSED" if closed else "CLOSING" if closing else self._notification_dispatch_state,
                "error": self._notification_dispatch_error,
                "worker_alive": bool(
                    self._notification_dispatch_thread
                    and self._notification_dispatch_thread.is_alive()
                ),
            }
            stream_worker_alive = bool(self._thread and self._thread.is_alive())
        if notification_center is None:
            notification_center_status = {
                "state": "UNAVAILABLE" if notification_center_error else "STARTING",
                "error": notification_center_error,
                "digest_interval_minutes": notification_config["digest_interval_minutes"],
                "unread_count": 0,
                "item_count": 0,
                "pending_trade_count": 0,
                "windows_pending_count": 0,
                "cursor": None,
            }
        else:
            try:
                notification_center_status = notification_center.status(
                    digest_interval_minutes=notification_config["digest_interval_minutes"],
                )
                notification_center_status["error"] = None
            except Exception as exc:
                notification_center_status = {
                    "state": "ERROR",
                    "error": self._error_code(
                        exc, "NOTIFICATION_CENTER_UNAVAILABLE",
                    ),
                    "digest_interval_minutes": notification_config["digest_interval_minutes"],
                    "unread_count": 0,
                    "item_count": 0,
                    "pending_trade_count": 0,
                    "windows_pending_count": 0,
                    "cursor": None,
                }
        return {
            "schema": "AQN-HOST-PREFERENCES/1",
            "desired": stored["desired"],
            "persisted": stored["persisted"],
            "runtime": self._platform.status(),
            "notification_cursor": stored["notification_cursor"],
            "notification_stream": {
                "state": "CLOSED" if closed else "CLOSING" if closing else stream_state,
                "error": stream_error,
                "worker_alive": stream_worker_alive,
            },
            "notification_delivery": dispatch_status,
            "notification_center": notification_center_status,
            "notification_sources": notification_source_states,
            "notification_config": {
                "digest_interval_minutes": notification_config["digest_interval_minutes"],
                "persisted": notification_config["persisted"],
            },
            "backup_schedule": self._backup_schedule_projection(
                backup_schedule, backup_schedule_error,
                closed=closed,
            ),
            "weixin_preopen": self._preopen_canary.status(datetime.now(timezone.utc)),
            "start_error": start_error,
            "apply_error": apply_error,
            "local_research_preparation": local_research_preparation,
            "account_review_schedule": (
                review_schedule.status()
                if review_schedule is not None
                else {
                    "enabled": True,
                    "state": "UNAVAILABLE" if review_schedule_error else "STARTING",
                    "timezone": "Asia/Shanghai",
                    "daily_time": "16:00",
                    "next_due": None,
                    "last_success": None,
                    "last_error": review_schedule_error,
                    "in_flight": False,
                }
            ),
            "strategy_summary_schedule": self._strategy_summary_schedule_projection(
                strategy_summary_schedule,
                strategy_summary_schedule_error,
                closing=closing,
                closed=closed,
            ),
            "closed": closed,
        }

    def update(self, payload: object) -> dict[str, Any]:
        desired = self._validated_desired(payload)
        with self._operation_lock:
            with self._guard:
                if not self._started or self._closing or self._closed:
                    raise RuntimeError("PAPER_BACKGROUND_HOST_PREFERENCES_UNAVAILABLE")
            current = self._store.read()["desired"]
            changed = {
                key for key, value in desired.items()
                if current.get(key) is not value
            }
            stored = self._store.save(desired)
            try:
                runtime = self._platform.apply_preferences(
                    stored["desired"], explicit_fields=changed,
                )
                if type(runtime) is not dict:
                    raise RuntimeError("WINDOWS_HOST_SERVICE_STATUS_INVALID")
                self._apply_error = None
            except Exception as exc:
                # The desired value is durable even when Windows could not
                # apply it; the HTTP DTO reports both pieces independently.
                self._apply_error = self._error_code(
                    exc, "HOST_PREFERENCES_APPLY_UNAVAILABLE",
                )
            if not desired["windows_notifications"]:
                self._baseline_notification_cursor()
            return self.status()

    def list(self, payload: object) -> dict[str, Any]:
        if type(payload) is not dict or set(payload) - {"limit", "cursor"}:
            raise ValueError("NOTIFICATION_LIST_REQUEST_INVALID")
        limit = payload.get("limit", 50)
        cursor = payload.get("cursor")
        with self._operation_lock:
            center = self._require_notification_center()
            result = center.list_notifications(limit=limit, cursor=cursor)
            with self._guard:
                account_id = self._notification_center_account_id
            if type(account_id) is not str or not account_id:
                raise RuntimeError("NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE")
            return {"account_id": account_id, **result}

    def ack(self, payload: object) -> dict[str, Any]:
        if type(payload) is not dict or set(payload) != {"notification_ids"}:
            raise ValueError("NOTIFICATION_ACK_REQUEST_INVALID")
        with self._operation_lock:
            center = self._require_notification_center()
            result = center.ack(payload["notification_ids"])
            with self._guard:
                account_id = self._notification_center_account_id
            if type(account_id) is not str or not account_id:
                raise RuntimeError("NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE")
            return {"account_id": account_id, **result}

    def config(self, payload: object = None) -> dict[str, Any]:
        if payload is not None and (
            type(payload) is not dict
            or set(payload) != {"digest_interval_minutes"}
        ):
            raise ValueError("NOTIFICATION_CONFIG_REQUEST_INVALID")
        with self._operation_lock:
            self._require_notification_center()
            with self._guard:
                account_id = self._notification_center_account_id
            if type(account_id) is not str or not account_id:
                raise RuntimeError("NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE")
            if payload is None:
                result = self._store.read_notification_config()
            else:
                result = self._store.save_notification_config(payload)
            return {
                "account_id": account_id,
                "digest_interval_minutes": result["digest_interval_minutes"],
            }

    def strategy_summary_schedule_status(self) -> dict[str, Any]:
        with self._guard:
            schedule = self._strategy_summary_schedule
            error = self._strategy_summary_schedule_error
            closing = self._closing
            closed = self._closed
        return self._strategy_summary_schedule_projection(
            schedule, error, closing=closing, closed=closed,
        )

    def configure_strategy_summary_schedule(self, payload: object) -> dict[str, Any]:
        if (
            type(payload) is not dict
            or set(payload) != {"enabled"}
            or type(payload.get("enabled")) is not bool
        ):
            raise ValueError("STRATEGY_SUMMARY_SCHEDULE_CONFIG_INVALID")
        with self._operation_lock:
            with self._guard:
                if not self._started or self._closing or self._closed:
                    raise RuntimeError("PAPER_BACKGROUND_HOST_PREFERENCES_UNAVAILABLE")
            schedule = self._ensure_strategy_summary_schedule()
            if schedule is None:
                with self._guard:
                    error = self._strategy_summary_schedule_error
                raise RuntimeError(error or "STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE")
            return schedule.set_enabled(payload["enabled"])

    def _ensure_strategy_summary_schedule(self):
        with self._strategy_summary_init_lock:
            with self._guard:
                if self._strategy_summary_initialization_attempted:
                    return self._strategy_summary_schedule
                if self._closing or self._closed:
                    return None
                self._strategy_summary_initialization_attempted = True
            try:
                from aq_next.paper_bootstrap import bootstrap_workbench_for
                from aq_next.research.strategy_summary_schedule import (
                    StrategySummarySchedule,
                )

                workbench = bootstrap_workbench_for(self._application)
                schedule = StrategySummarySchedule(
                    self._root,
                    self._lease,
                    account_setup=self._application.account_setup,
                    execute_workbench=workbench.execute,
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                error = (
                    code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
                    else "STRATEGY_SUMMARY_SCHEDULE_UNAVAILABLE"
                )
                with self._guard:
                    self._strategy_summary_schedule_error = error
                return None
            with self._guard:
                self._strategy_summary_schedule = schedule
                self._strategy_summary_schedule_error = None
            return schedule

    @staticmethod
    def _strategy_summary_schedule_projection(
        schedule, error: str | None, *, closing: bool, closed: bool,
    ) -> dict[str, Any]:
        if schedule is not None:
            try:
                result = schedule.status()
                if type(result) is dict:
                    return result
            except Exception as exc:
                code = getattr(exc, "code", None)
                error = (
                    code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
                    else error or "STRATEGY_SUMMARY_SCHEDULE_STATUS_UNAVAILABLE"
                )
        state = "CLOSED" if closed else "CLOSING" if closing else (
            "UNAVAILABLE" if error else "STARTING"
        )
        return {
            "enabled": True,
            "state": state,
            "timezone": "Asia/Shanghai",
            "cadence": "WEEKLY",
            "week_start": "MONDAY",
            "week_end": "SUNDAY",
            "account_id": None,
            "current_period": None,
            "current_period_result": None,
            "last_result": None,
            "next_due": None,
            "attempt_count": 0,
            "max_attempts": 4,
            "retry_after": None,
            "last_error": error,
            "in_flight": False,
        }

    @property
    def profile_backup_service(self):
        """Return the single backup HTTP service shared with the web host."""
        self._ensure_profile_backup_schedule()
        with self._guard:
            return self._backup_service

    def backup_schedule_status(self) -> dict[str, Any]:
        """Return the original schedule status DTO for host-owned routes."""
        self._ensure_profile_backup_schedule()
        with self._guard:
            schedule = self._backup_schedule
            error = self._backup_schedule_error
            closed = self._closed
        return self._backup_schedule_projection(schedule, error, closed=closed)

    def prepare_upgrade_backup(self, payload: object) -> dict[str, Any]:
        if type(payload) is not dict or payload:
            raise ValueError("PROFILE_BACKUP_PREPARE_REQUEST_INVALID")
        schedule = self._ensure_profile_backup_schedule()
        if schedule is None:
            with self._guard:
                error = self._backup_schedule_error
            return {
                "status": "failed",
                "error_code": error or "PROFILE_BACKUP_SCHEDULE_UNAVAILABLE",
                "can_continue": False,
            }
        with self._guard:
            if not self._started or self._closing or self._closed:
                return {
                    "status": "busy",
                    "error_code": "PROFILE_BACKUP_SCHEDULE_HOST_CLOSING",
                    "can_continue": False,
                }
            self._backup_prepare_inflight += 1
        try:
            result = schedule.prepare_upgrade()
            if type(result) is not dict:
                return {
                    "status": "failed",
                    "error_code": "PROFILE_BACKUP_SCHEDULE_RESPONSE_INVALID",
                    "can_continue": False,
                }
            result = dict(result)
            if result.get("status") in ("busy", "failed") or (
                result.get("status") != "succeeded"
                or result.get("capture_succeeded") is not True
            ):
                result["can_continue"] = False
            return result
        finally:
            with self._backup_prepare_condition:
                self._backup_prepare_inflight -= 1
                self._backup_prepare_condition.notify_all()

    def _ensure_profile_backup_schedule(self):
        with self._backup_init_lock:
            with self._guard:
                if self._backup_initialization_attempted:
                    return self._backup_schedule
                if self._closing or self._closed:
                    return None
                self._backup_initialization_attempted = True
            try:
                from aq_next.profile_backup_http import ProfileBackupHttpService

                backup_service = ProfileBackupHttpService(self._application)
            except Exception as exc:
                error = self._backup_error_code(
                    exc, "PROFILE_BACKUP_SERVICE_UNAVAILABLE",
                )
                with self._guard:
                    self._backup_schedule_error = error
                return None
            with self._guard:
                if self._closing or self._closed:
                    return None
                self._backup_service = backup_service
            try:
                from aq_next.persistence.profile_backup_schedule import (
                    ProfileBackupSchedule,
                )

                schedule = ProfileBackupSchedule(backup_service)
            except Exception as exc:
                error = self._backup_error_code(
                    exc, "PROFILE_BACKUP_SCHEDULE_UNAVAILABLE",
                )
                with self._guard:
                    self._backup_schedule_error = error
                return None
            with self._guard:
                if self._closing or self._closed:
                    close_schedule = True
                else:
                    self._backup_schedule = schedule
                    self._backup_schedule_error = None
                    close_schedule = False
            if close_schedule:
                try:
                    schedule.close()
                except Exception:
                    pass
                return None
            return schedule

    @staticmethod
    def _backup_schedule_projection(schedule, error, *, closed: bool) -> dict[str, Any]:
        if schedule is not None:
            try:
                result = schedule.status()
                if type(result) is dict:
                    return result
            except Exception:
                pass
            return {
                "status": "failed",
                "error_code": error or "PROFILE_BACKUP_SCHEDULE_STATUS_UNAVAILABLE",
                "can_continue": False,
                "closed": closed,
            }
        return {
            "status": "failed" if error else "starting",
            "error_code": error,
            "can_continue": False,
            "closed": closed,
        }

    @staticmethod
    def _backup_error_code(exc: Exception, fallback: str) -> str:
        code = getattr(exc, "code", None)
        return (
            code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
            else fallback
        )

    def _require_notification_center(self):
        with self._guard:
            if not self._started or self._closing or self._closed:
                raise RuntimeError("PAPER_BACKGROUND_HOST_PREFERENCES_UNAVAILABLE")
        center = self._ensure_notification_center()
        if center is None:
            with self._guard:
                error = self._notification_center_error
            raise RuntimeError(error or "NOTIFICATION_CENTER_UNAVAILABLE")
        return center

    def _ensure_notification_center(self):
        from aq_next.notifications import AccountNotificationCenter

        try:
            setup = self._application.account_setup()
        except Exception as exc:
            error = self._error_code(exc, "NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE")
            with self._guard:
                self._notification_center_error = error
            return None
        account = setup.get("account") if isinstance(setup, Mapping) else None
        account_id = account.get("account_id") if isinstance(account, Mapping) else None
        if (
            not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or type(account_id) is not str
            or not account_id.strip()
            or len(account_id) > 200
        ):
            with self._guard:
                self._notification_center_error = "ACCOUNT_NOT_INITIALIZED"
            return None
        with self._guard:
            if (
                self._notification_center is not None
                and self._notification_center_account_id == account_id
            ):
                self._notification_center_error = None
                return self._notification_center
        try:
            center = AccountNotificationCenter(self._root, self._lease, account_id)
        except Exception as exc:
            error = self._error_code(exc, "NOTIFICATION_CENTER_UNAVAILABLE")
            with self._guard:
                self._notification_center_error = error
            return None
        with self._guard:
            self._notification_center = center
            self._notification_center_account_id = account_id
            self._notification_center_error = None
        return center

    def _notification_now(self) -> datetime:
        try:
            value = self._notification_clock()
        except Exception as exc:
            raise RuntimeError("PAPER_BACKGROUND_HOST_NOTIFICATION_CLOCK_UNAVAILABLE") from exc
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise RuntimeError("PAPER_BACKGROUND_HOST_NOTIFICATION_CLOCK_INVALID")
        return value

    def close(self, *, timeout_seconds: float = 5.0) -> dict[str, Any]:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0 < float(timeout_seconds) <= 30.0
        ):
            return {"state": "BUSY", "error": "HOST_SERVICES_CLOSE_TIMEOUT_INVALID"}
        deadline = time.monotonic() + float(timeout_seconds)
        with self._guard:
            if self._closed:
                return {"state": "CLOSED", "runtime": self._platform.status()}
            self._closing = True
            thread = self._thread
            dispatch_thread = self._notification_dispatch_thread
            source_threads = tuple(self._notification_source_threads.items())
            review_thread = self._review_thread
            preopen_thread = self._preopen_thread
            backup_thread = self._backup_thread
            strategy_summary_thread = self._strategy_summary_thread
            backup_schedule = self._backup_schedule
            review_schedule = self._review_schedule
            self._stop.set()
        if review_schedule is not None:
            try:
                review_schedule.close()
            except Exception:
                return {
                    "state": "BUSY",
                    "error": "ACCOUNT_REVIEW_SCHEDULE_CLOSE_UNCONFIRMED",
                }
        if backup_schedule is not None:
            try:
                backup_schedule.close()
            except Exception:
                return {
                    "state": "BUSY",
                    "error": "PROFILE_BACKUP_SCHEDULE_CLOSE_UNCONFIRMED",
                }
        for active_thread, error in (
            (thread, "HOST_NOTIFICATION_WORKER_ACTIVE"),
            (dispatch_thread, "HOST_NOTIFICATION_DISPATCH_WORKER_ACTIVE"),
            (review_thread, "ACCOUNT_REVIEW_SCHEDULE_LOOP_ACTIVE"),
            (preopen_thread, "WEIXIN_PREOPEN_WORKER_ACTIVE"),
            (backup_thread, "PROFILE_BACKUP_SCHEDULE_WORKER_ACTIVE"),
            (strategy_summary_thread, "STRATEGY_SUMMARY_SCHEDULE_WORKER_ACTIVE"),
        ):
            if active_thread is None:
                continue
            active_thread.join(max(0.0, deadline - time.monotonic()))
            if active_thread.is_alive():
                return {"state": "BUSY", "error": error}
        for source_name, source_thread in source_threads:
            source_thread.join(max(0.0, deadline - time.monotonic()))
            if source_thread.is_alive():
                return {
                    "state": "BUSY",
                    "error": "HOST_NOTIFICATION_SOURCE_WORKER_ACTIVE",
                    "source": source_name,
                }
        if review_schedule is not None:
            while True:
                try:
                    review_status = review_schedule.status()
                except Exception:
                    return {
                        "state": "BUSY",
                        "error": "ACCOUNT_REVIEW_SCHEDULE_CLOSE_UNCONFIRMED",
                    }
                if (
                    type(review_status) is not dict
                    or type(review_status.get("in_flight")) is not bool
                ):
                    return {
                        "state": "BUSY",
                        "error": "ACCOUNT_REVIEW_SCHEDULE_CLOSE_UNCONFIRMED",
                    }
                if review_status["in_flight"] is not True:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {
                        "state": "BUSY",
                        "error": "ACCOUNT_REVIEW_RESEARCH_ACTIVE",
                    }
                time.sleep(min(0.05, remaining))
        with self._backup_prepare_condition:
            while self._backup_prepare_inflight:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return {
                        "state": "BUSY",
                        "error": "PROFILE_BACKUP_CAPTURE_ACTIVE",
                    }
                self._backup_prepare_condition.wait(remaining)
        with self._guard:
            strategy_summary_schedule = self._strategy_summary_schedule
        if strategy_summary_schedule is not None:
            try:
                close_result = strategy_summary_schedule.close(
                    max(0.0, deadline - time.monotonic()),
                )
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code):
                    with self._guard:
                        self._strategy_summary_schedule_error = code
                return {
                    "state": "BUSY",
                    "error": "STRATEGY_SUMMARY_SCHEDULE_CLOSE_UNCONFIRMED",
                }
            if type(close_result) is not dict or close_result.get("state") != "CLOSED":
                return {
                    "state": "BUSY",
                    "error": "STRATEGY_SUMMARY_SCHEDULE_CLOSE_UNCONFIRMED",
                }
        if not self._operation_lock.acquire(timeout=max(0.0, deadline - time.monotonic())):
            return {"state": "BUSY", "error": "HOST_SERVICES_OPERATION_ACTIVE"}
        try:
            with self._guard:
                already_closed = self._closed
            if already_closed:
                return {"state": "CLOSED", "runtime": self._platform.status()}
            try:
                runtime = self._platform.close()
            except Exception:
                runtime = None
            if type(runtime) is not dict or runtime.get("closed") is not True:
                return {"state": "BUSY", "error": "WINDOWS_HOST_SERVICE_CLOSE_UNCONFIRMED"}
            with self._guard:
                self._closed = True
                self._closing = False
            return {"state": "CLOSED", "runtime": runtime}
        finally:
            self._operation_lock.release()

    def _preopen_loop(self):
        while not self._stop.is_set():
            self._preopen_canary.tick(datetime.now(timezone.utc), self._sample_weixin_preopen)
            self._stop.wait(30)

    def _sample_weixin_preopen(self, now):
        from aq_next.local_sandbox_paper import LocalSandboxStore
        from aq_next.paper_account import inspect_account_identity
        from aq_next.personal_weixin import PersonalWeixin
        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
        from aq_next.weixin_watchdog import SOURCE_CIRCUIT, backup_tree_bytes, receipt_health, storage_totals

        result = {"hosting": "not_observed", "bridge_poll": "not_observed", "login": "not_observed",
                  "terminal": "not_observed", "delivery": "not_observed",
                  "ledger": "not_observed", "model": "not_observed",
                  "market": "not_observed", "backup": "not_observed"}
        stamp = now.timestamp()
        with self._lease.operation():
            bootstrap = self._application._close_workbench
            workbench = (getattr(bootstrap, "_delegated_workbench", None) or
                         getattr(bootstrap, "_preset_workbench", None))
            if workbench is None:
                identity = inspect_account_identity(self._root) or {}
                account = (identity.get("account") or {}) if identity.get("status") == "COMPLETE" else {}
                store = LocalSandboxStore(self._root, account.get("account_id"))
                bridge = PersonalWeixin(self._root, self._lease)
            else:
                store, bridge = workbench._local_sandbox_store(), workbench.personal_weixin
            with self._lease.store_path_scope(store.path), store._lock:
                if store._load_unlocked() is not None:
                    result["ledger"] = receipt_health(stamp, stamp, live_probe=True)
            with bridge._lock:
                state = bridge._read()
                gateway = bridge._gateway
            bound = (state.get("enabled") and state.get("binding")
                     and state.get("sandbox_account") == store.account_id)
            if bound:
                if gateway is not None:
                    result["hosting"] = gateway.observed_hosting(stamp)
                result["bridge_poll"] = receipt_health(state.get("last_bridge_poll_at"), stamp, fresh_seconds=120)
                # Stored pairing is historical evidence; a local ACK is not a phone receipt.
                result["login"] = "historical"
                received = state.get("last_delivery") or {}
                result["delivery"] = receipt_health(received.get("at"), stamp)
                if result["delivery"] != "not_observed":
                    result["delivery_scope"] = "LOCAL_BRIDGE_RECEIPT"
                    result["delivery_ack_ok"] = received.get("ok") is True
            team = SandboxMultiAgentStore(self._root, store.account_id)
            with self._lease.store_path_scope(team.file_path), team._lock:
                team_state = team._load_unlocked()
            if SOURCE_CIRCUIT.open((str(self._root), store.account_id, "quote")):
                result["market_detail"] = "CIRCUIT_OPEN"
            for run in reversed(team_state["scheduled_task_runs"]):
                if bound and state.get("thread") and run.get("weixin_delivery_thread") == state["thread"]:
                    if run.get("status") in {"COMPLETED", "FAILED", "INTERRUPTED"} and result["terminal"] == "not_observed":
                        result["terminal"] = self._local_receipt_health(run.get("executed_at"), stamp)
                if run.get("model_attempts") and result["model"] == "not_observed":
                    result["model"] = self._local_receipt_health(run.get("executed_at"), stamp)
            with self._guard:
                backup_schedule = self._backup_schedule
                backup_service = self._backup_service
            if backup_schedule is not None:
                result["backup"] = self._local_receipt_health(backup_schedule.status().get("last_success_at"), stamp)
            workspace_bytes = self._hot_workspace_bytes()
        result["storage"] = storage_totals(team_state, state if bound else {}, workspace_bytes=workspace_bytes,
            backup_bytes=backup_tree_bytes(backup_service.backup_root if backup_service is not None else None))
        return result

    @staticmethod
    def _local_receipt_health(raw, now):
        from aq_next.weixin_watchdog import receipt_health
        try:
            observed = datetime.fromisoformat(raw)
            return receipt_health(observed.timestamp() if observed.tzinfo else None, now)
        except (OSError, TypeError, ValueError, OverflowError):
            return "not_observed"

    def _hot_workspace_bytes(self):
        from contextlib import closing
        import sqlite3
        from aq_next.strategy_workspace import StrategyWorkspaceStore

        store = StrategyWorkspaceStore(self._root, profile_lease=self._lease)
        if not store.path.is_file():
            return 0
        try:
            with self._lease.store_path_scope(store.path), self._lease.sqlite_connection_scope(store.path):
                with closing(store._connect(read_only=True)) as db:
                    tables = {row[0] for row in db.execute("SELECT name FROM sqlite_schema WHERE type='table'")}
                    total = 0
                    if {"strategy_messages", "home_threads"} <= tables:
                        total += db.execute(
                            "SELECT COALESCE(SUM(LENGTH(CAST(content AS BLOB)) + LENGTH(CAST(evidence AS BLOB))), 0) "
                            "FROM strategy_messages JOIN home_threads ON session_id=thread_id"
                        ).fetchone()[0]
                    if "home_thread_summaries" in tables:
                        total += db.execute(
                            "SELECT COALESCE(SUM(LENGTH(CAST(summary AS BLOB))), 0) FROM home_thread_summaries"
                        ).fetchone()[0]
                    return total
        except (OSError, sqlite3.Error, ValueError, RuntimeError):
            return None

    def _start_account_review_schedule(self) -> None:
        try:
            from aq_next.paper_bootstrap import bootstrap_workbench_for
            from aq_next.research.account_review_schedule import AccountReviewSchedule

            # Reuse the exact BootstrapWorkbench instance serving the existing
            # HTTP account_review_generate/list/get actions.
            workbench = bootstrap_workbench_for(self._application)
            def trading_days(account_id: str) -> tuple[str, ...]:
                saved = self._application.account_configuration()
                configuration = saved.get("configuration")
                if saved.get("status") != "CONFIGURED" or configuration.get("account_id") != account_id:
                    return ()
                return tuple(configuration["schedule"]["trading_days"])

            schedule = AccountReviewSchedule(
                self._root,
                self._lease,
                account_setup=self._application.account_setup,
                execute_workbench=workbench.execute,
                clock=self._account_review_clock,
                trading_days=trading_days,
            )
            with self._guard:
                if self._closing or self._closed:
                    schedule.close()
                    return
                self._review_schedule = schedule
                self._review_schedule_error = None
            # Preparing the saved owner can wait for the normal bounded NTP
            # probe. Schedule the first tick on this worker after preparation.
            thread = threading.Thread(
                target=self._account_review_schedule_loop,
                name="aqn-background-host-account-review-schedule",
                daemon=True,
            )
            with self._guard:
                if self._closing or self._closed:
                    schedule.close()
                    return
                thread.start()
                self._review_thread = thread
        except Exception as exc:
            code = getattr(exc, "code", None)
            safe_code = (
                code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
                else "ACCOUNT_REVIEW_SCHEDULE_UNAVAILABLE"
            )
            with self._guard:
                self._review_schedule_error = safe_code

    def _start_profile_backup_schedule(self) -> None:
        thread = threading.Thread(
            target=self._profile_backup_schedule_loop,
            name="aqn-background-host-profile-backup-schedule",
            daemon=True,
        )
        with self._guard:
            if self._closing or self._closed or self._backup_thread is not None:
                return
            try:
                thread.start()
                self._backup_thread = thread
            except Exception:
                self._backup_schedule_error = "PROFILE_BACKUP_SCHEDULE_WORKER_UNAVAILABLE"

    def _profile_backup_schedule_loop(self) -> None:
        schedule = self._ensure_profile_backup_schedule()
        if schedule is None:
            return
        while not self._stop.is_set():
            with self._guard:
                if self._closing or self._closed:
                    return
            try:
                schedule.tick()
            except Exception as exc:
                error = self._backup_error_code(
                    exc, "PROFILE_BACKUP_SCHEDULE_TICK_UNAVAILABLE",
                )
                with self._guard:
                    self._backup_schedule_error = error
            if self._stop.wait(30.0):
                return

    def _account_review_schedule_loop(self) -> None:
        if self._stop.is_set():
            return
        try:
            preparation = self._application.prepare_saved_local_research()
        except Exception as exc:
            preparation = self._error_code(exc, "LOCAL_RESEARCH_PREPARATION_UNAVAILABLE")
        with self._guard:
            self._local_research_preparation = preparation

        while not self._stop.is_set():
            with self._guard:
                schedule = self._review_schedule
            if schedule is None:
                return
            try:
                schedule.tick()
            except Exception:
                # A schedule failure is projected by its own stable status;
                # it cannot interfere with the notification cursor or stream.
                pass
            self._stop.wait(self._poll_interval)

    def _start_strategy_summary_schedule(self) -> None:
        thread = threading.Thread(
            target=self._strategy_summary_schedule_loop,
            name="aqn-background-host-strategy-summary-schedule",
            daemon=True,
        )
        with self._guard:
            if self._closing or self._closed or self._strategy_summary_thread is not None:
                return
            try:
                thread.start()
                self._strategy_summary_thread = thread
            except Exception:
                self._strategy_summary_schedule_error = "STRATEGY_SUMMARY_SCHEDULE_WORKER_UNAVAILABLE"

    def _strategy_summary_schedule_loop(self) -> None:
        schedule = self._ensure_strategy_summary_schedule()
        if schedule is None:
            return
        while not self._stop.is_set():
            with self._guard:
                if self._closing or self._closed:
                    return
            try:
                schedule.tick()
            except Exception as exc:
                code = getattr(exc, "code", None)
                error = (
                    code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
                    else "STRATEGY_SUMMARY_SCHEDULE_TICK_UNAVAILABLE"
                )
                with self._guard:
                    self._strategy_summary_schedule_error = error
            if self._stop.wait(30.0):
                return

    @staticmethod
    def _validated_desired(payload: object) -> dict[str, bool]:
        from aq_next.windows_host_services import DEFAULT_PREFERENCES

        if (
            type(payload) is not dict
            or set(payload) != set(DEFAULT_PREFERENCES)
            or any(type(payload.get(key)) is not bool for key in DEFAULT_PREFERENCES)
        ):
            raise ValueError("HOST_PREFERENCES_REQUEST_INVALID")
        return {key: payload[key] for key in DEFAULT_PREFERENCES}

    @staticmethod
    def _error_code(exc: Exception, fallback: str) -> str:
        code = getattr(exc, "code", None)
        return code if isinstance(code, str) and code.startswith(
            (
                "HOST_PREFERENCES_", "PAPER_BACKGROUND_HOST_", "EVENT_",
                "PROFILE_", "PROFILE_BACKUP_", "NOTIFICATION_",
            ),
        ) else fallback

    @staticmethod
    def _notification_id(generation: str, event_id: int) -> str:
        digest = hashlib.sha256(
            (generation + ":" + str(event_id)).encode("utf-8")
        ).hexdigest()
        return "risk-" + digest

    def _notification_source_loop(self, source_name: str) -> None:
        interval = max(15.0, self._poll_interval)
        while not self._stop.is_set():
            with self._guard:
                if self._closing or self._closed:
                    return
            try:
                self._poll_notification_sources(source_name)
            except Exception:
                # Each source owns its own worker, so an unexpected auxiliary
                # failure cannot delay sibling sources or the financial stream.
                self._set_notification_source_state(
                    source_name,
                    "ERROR",
                    "NOTIFICATION_SOURCE_POLL_UNAVAILABLE",
                    0,
                )
            if self._stop.wait(interval):
                return

    def _poll_notification_sources(self, source_name: str | None = None) -> None:
        from aq_next.notification_sources import AccountNotificationSources

        source_names = _NOTIFICATION_SOURCE_NAMES
        if source_name is not None:
            if source_name not in source_names:
                raise RuntimeError("NOTIFICATION_SOURCE_NAME_INVALID")
            source_names = (source_name,)
        if self._stop.is_set():
            return
        center = self._ensure_notification_center()
        if center is None:
            with self._guard:
                error = self._notification_center_error or "ACCOUNT_NOT_INITIALIZED"
            for name in source_names:
                self._set_notification_source_state(name, "UNAVAILABLE", error, 0)
            return
        account_id = self._notification_center_account_id
        if type(account_id) is not str or not account_id:
            for name in source_names:
                self._set_notification_source_state(
                    name, "UNAVAILABLE", "NOTIFICATION_CENTER_ACCOUNT_UNAVAILABLE", 0,
                )
            return
        sources = AccountNotificationSources(self._application, account_id)
        desired = self._store.read()["desired"]
        now = self._notification_now()

        def record(name: str, read_and_ingest: Callable[[], int]) -> None:
            if self._stop.is_set():
                return
            try:
                count = read_and_ingest()
            except Exception as exc:
                code = getattr(exc, "code", None)
                safe_code = (
                    code if type(code) is str and re.fullmatch(r"[A-Z0-9_]{1,120}", code)
                    else "NOTIFICATION_SOURCE_UNAVAILABLE"
                )
                state = (
                    "UNAVAILABLE"
                    if safe_code in {
                        "STRATEGY_OPTIMIZATION_NOT_READY",
                        "PAPER_APPLICATION_NOT_OPEN",
                        "PAPER_ACCOUNT_ID_UNAVAILABLE",
                        "RISK_POLICY_STORE_NOT_ASSEMBLED",
                        "TEAM_RECOVERY_SCHEDULER_NOT_READY",
                        "RESEARCH_FOLLOWUP_NOT_READY",
                        "CLOSE_AVAILABLE_NOT_READY",
                        "CLOSE_AVAILABLE_CURRENT_RESULT_UNAVAILABLE",
                        "CLOSE_AVAILABLE_RESULTS_PAGE_UNAVAILABLE",
                    }
                    else "ERROR"
                )
                self._set_notification_source_state(name, state, safe_code, 0)
            else:
                self._set_notification_source_state(name, "READY", None, count)

        def strategy() -> int:
            cursor = center.source_cursor("strategy_optimization")
            head = sources.strategy_pending_page(None)
            if self._stop.is_set():
                return 0
            head_result = center.ingest_source_notifications(
                head["events"], now=now,
                windows_enabled=desired["windows_notifications"],
            )
            if cursor is None:
                center.ingest_source_notifications(
                    [], now=now,
                    windows_enabled=desired["windows_notifications"],
                    source_cursor_name="strategy_optimization",
                    source_cursor=head["next_cursor"],
                )
                return head_result["ingested_count"]
            if self._stop.is_set():
                return head_result["ingested_count"]
            page = sources.strategy_pending_page(cursor)
            if self._stop.is_set():
                return head_result["ingested_count"]
            result = center.ingest_source_notifications(
                page["events"], now=now,
                windows_enabled=desired["windows_notifications"],
                source_cursor_name="strategy_optimization",
                source_cursor=page["next_cursor"],
            )
            return head_result["ingested_count"] + result["ingested_count"]

        def risk_policy() -> int:
            events = sources.risk_policy_pending()
            if self._stop.is_set():
                return 0
            result = center.ingest_source_notifications(
                events, now=now,
                windows_enabled=desired["windows_notifications"],
            )
            return result["ingested_count"]

        def team_recovery() -> int:
            events = sources.team_recovery_events()
            if self._stop.is_set():
                return 0
            result = center.ingest_source_notifications(
                events, now=now,
                windows_enabled=desired["windows_notifications"],
            )
            return result["ingested_count"]

        def research_followup() -> int:
            events = sources.research_followup_events()
            if self._stop.is_set():
                return 0
            result = center.ingest_research_followup_notifications(
                events, now=now,
                windows_enabled=desired["windows_notifications"],
            )
            return result["ingested"]

        def close_available() -> int:
            from aq_next.notification_sources import NotificationSourceError

            cursor = center.source_cursor("close_available")
            head = sources.close_available_page(None)
            if self._stop.is_set():
                return 0
            # The persistent continuation scans at most one more page while
            # the fresh head keeps new batches visible. Validate both before
            # advancing the cursor or writing any reminder.
            page = head
            if cursor is not None:
                try:
                    page = sources.close_available_page(cursor)
                    if self._stop.is_set():
                        return 0
                except NotificationSourceError as exc:
                    # A valid current head permits a new bounded cut after
                    # account configuration or Session identity invalidates
                    # the old continuation. Other read failures retain it.
                    if exc.code != "PAPER_SESSION_CLOSE_CURSOR_INVALID":
                        raise
            if self._stop.is_set():
                return 0
            if head["session_id"] != page["session_id"]:
                raise NotificationSourceError("CLOSE_AVAILABLE_SCOPE_CHANGED")
            events = {event["sequence"]: event for event in page["events"]}
            events.update({event["sequence"]: event for event in head["events"]})
            result = center.ingest_close_available_notifications(
                list(events.values()), now=now,
                windows_enabled=desired["windows_notifications"],
                source_cursor=page["next_cursor"],
            )
            return result["ingested"]

        readers = {
            "strategy_optimization": strategy,
            "risk_policy": risk_policy,
            "team_recovery": team_recovery,
            "research_followup": research_followup,
            "close_available": close_available,
        }
        for name in source_names:
            record(name, readers[name])

    def _set_notification_source_state(
        self, name: str, state: str, error: str | None, count: int,
    ) -> None:
        with self._guard:
            if name not in self._notification_source_states:
                return
            self._notification_source_states[name] = {
                "state": state,
                "error": error,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "new_notifications": count,
            }

    def _notification_loop(self) -> None:
        while not self._stop.wait(self._poll_interval):
            try:
                self._poll_notifications()
            except Exception as exc:
                error = self._error_code(exc, "HOST_NOTIFICATION_STREAM_UNAVAILABLE")
                with self._guard:
                    self._stream_state = "ERROR"
                    self._stream_error = error

    def _notification_dispatch_loop(self) -> None:
        # Approval/recovery reminders and already-persisted trade digests must
        # keep progressing even when an event-stream read fails or blocks.
        while not self._stop.wait(self._poll_interval):
            try:
                center = self._ensure_notification_center()
                if center is None:
                    with self._guard:
                        self._notification_dispatch_state = "UNAVAILABLE"
                        self._notification_dispatch_error = self._notification_center_error
                    continue
                desired = self._store.read()["desired"]
                interval = self._store.read_notification_config()["digest_interval_minutes"]
                center.flush_due(
                    now=self._notification_now(),
                    digest_interval_minutes=interval,
                    windows_enabled=desired["windows_notifications"],
                )
                failed = self._dispatch_notification_items(center, desired["windows_notifications"])
                with self._guard:
                    self._notification_dispatch_state = "ERROR" if failed else "READY"
                    self._notification_dispatch_error = "WINDOWS_NOTIFICATION_DISPATCH_FAILED" if failed else None
            except Exception as exc:
                with self._guard:
                    self._notification_dispatch_state = "ERROR"
                    self._notification_dispatch_error = self._error_code(
                        exc, "HOST_NOTIFICATION_DISPATCH_UNAVAILABLE",
                    )

    def _event_stream(self):
        hub = self._application.risk_hub
        if type(hub) is not dict:
            return None
        stream = hub.get("event_stream")
        return stream if callable(getattr(stream, "query", None)) else None

    def _head(self, stream) -> dict[str, Any]:
        result = stream.query(since_event_id=0, limit=1)
        if (
            type(result) is not dict
            or type(result.get("latest_event_id")) is not int
            or result["latest_event_id"] < 0
            or result.get("generation") is not None
            and (type(result.get("generation")) is not str or not result["generation"])
        ):
            raise RuntimeError("HOST_NOTIFICATION_STREAM_STATUS_INVALID")
        return result

    def _baseline_notification_cursor(self) -> None:
        try:
            stream = self._event_stream()
            if stream is None:
                with self._guard:
                    self._stream_state = "UNAVAILABLE"
                    self._stream_error = "RISK_EVENT_STREAM_NOT_READY"
                return
            head = self._head(stream)
            generation = head.get("generation")
            latest = head["latest_event_id"] if generation is not None else 0
            self._store.advance_notification_cursor(
                generation=generation,
                event_id=latest,
            )
            with self._guard:
                self._stream_state = "READY"
                self._stream_error = None
        except Exception as exc:
            error = self._error_code(exc, "HOST_NOTIFICATION_STREAM_UNAVAILABLE")
            with self._guard:
                self._stream_state = "ERROR"
                self._stream_error = error

    def _poll_notifications(self) -> None:
        stream = self._event_stream()
        if stream is None:
            with self._guard:
                self._stream_state = "UNAVAILABLE"
                self._stream_error = "RISK_EVENT_STREAM_NOT_READY"
            return
        center = self._ensure_notification_center()
        if center is None:
            self._poll_unbound_notifications(stream)
            return
        self._poll_account_notifications(stream, center)

    def _poll_unbound_notifications(self, stream) -> None:
        """Keep generic BLOCK toasts working until a Paper account is bound."""
        stored = self._store.read()
        desired = stored["desired"]
        cursor = stored["notification_cursor"]
        if not desired["windows_notifications"] or cursor["generation"] is None:
            head = self._head(stream)
            generation = head.get("generation")
            latest = head["latest_event_id"] if generation is not None else 0
            self._advance_legacy_notification_cursor(generation, latest)
            self._set_notification_stream_state("READY", None)
            return

        from aq_next.execution.risk_event_stream import RiskEventStreamError

        try:
            result = stream.query(
                since_event_id=cursor["event_id"],
                generation=cursor["generation"],
                limit=100,
            )
        except RiskEventStreamError as exc:
            if exc.code != "EVENT_CURSOR_INVALID":
                raise
            head = self._head(stream)
            generation = head.get("generation")
            latest = head["latest_event_id"] if generation is not None else 0
            self._advance_legacy_notification_cursor(generation, latest)
            self._set_notification_stream_state("READY", None)
            return
        generation = result.get("generation") if isinstance(result, Mapping) else None
        if generation is None:
            self._advance_legacy_notification_cursor(None, 0)
            self._set_notification_stream_state("READY", None)
            return
        if generation != cursor["generation"]:
            self._advance_legacy_notification_cursor(
                generation, result.get("latest_event_id", 0),
            )
            self._set_notification_stream_state("READY", None)
            return
        events = result.get("events") if isinstance(result, Mapping) else None
        if type(events) is not list:
            raise RuntimeError("HOST_NOTIFICATION_EVENT_INVALID")
        for event in events:
            event_id = event.get("event_id") if type(event) is dict else None
            if type(event_id) is not int or event_id <= cursor["event_id"]:
                raise RuntimeError("HOST_NOTIFICATION_EVENT_INVALID")
            message = _HOST_ALERT_MESSAGES.get(event.get("type"))
            if message is not None and (
                event.get("type") == "ERROR_RECOVERABLE"
                or event.get("severity") == "BLOCK"
            ):
                dispatched = self._platform.notify(
                    self._notification_id(generation, event_id),
                    "AstraQuant Next Paper alert",
                    message,
                )
                state = dispatched.get("state") if type(dispatched) is dict else None
                if state == "error":
                    self._set_notification_stream_state(
                        "ERROR", "WINDOWS_NOTIFICATION_DISPATCH_FAILED",
                    )
                    return
                if state not in {"sent", "duplicate", "unsupported", "disabled"}:
                    raise RuntimeError("WINDOWS_NOTIFICATION_RESULT_INVALID")
            self._advance_legacy_notification_cursor(generation, event_id)
            cursor = {"generation": generation, "event_id": event_id}
        self._set_notification_stream_state("READY", None)

    def _poll_account_notifications(self, stream, center) -> None:
        from aq_next.execution.risk_event_stream import RiskEventStreamError

        stored = self._store.read()
        desired = stored["desired"]
        interval = self._store.read_notification_config()["digest_interval_minutes"]
        cursor = center.cursor()
        if cursor["generation"] is None:
            head = self._head(stream)
            generation = head.get("generation")
            latest = head["latest_event_id"] if generation is not None else 0
            if generation is None or not center.cursor_initialized():
                center.set_cursor(generation, latest)
                self._advance_legacy_notification_cursor(generation, latest)
                center.flush_due(
                    now=self._notification_now(),
                    digest_interval_minutes=interval,
                    windows_enabled=desired["windows_notifications"],
                )
                self._set_notification_stream_state("READY", None)
                return
            result = stream.query(since_event_id=0, limit=100)
        else:
            try:
                result = stream.query(
                    since_event_id=cursor["event_id"],
                    generation=cursor["generation"],
                    limit=100,
                )
            except RiskEventStreamError as exc:
                if exc.code != "EVENT_CURSOR_INVALID":
                    raise
                result = None

        if result is None:
            head = self._head(stream)
            generation = head.get("generation")
            latest = head["latest_event_id"] if generation is not None else 0
            center.set_cursor(generation, latest, reset=True)
            self._advance_legacy_notification_cursor(generation, latest)
            center.flush_due(
                now=self._notification_now(),
                digest_interval_minutes=interval,
                windows_enabled=desired["windows_notifications"],
            )
            self._set_notification_stream_state("READY", None)
            return

        if not isinstance(result, Mapping) or type(result.get("latest_event_id")) is not int:
            raise RuntimeError("HOST_NOTIFICATION_STREAM_STATUS_INVALID")
        generation = result.get("generation")
        if generation is None or (
            cursor["generation"] is not None and generation != cursor["generation"]
        ):
            latest = result["latest_event_id"] if generation is not None else 0
            center.set_cursor(generation, latest)
            self._advance_legacy_notification_cursor(generation, latest)
            center.flush_due(
                now=self._notification_now(),
                digest_interval_minutes=interval,
                windows_enabled=desired["windows_notifications"],
            )
        else:
            events = result.get("events")
            if type(events) is not list:
                raise RuntimeError("HOST_NOTIFICATION_EVENT_INVALID")
            center.ingest_events(
                generation,
                events,
                now=self._notification_now(),
                digest_interval_minutes=interval,
                windows_enabled=desired["windows_notifications"],
            )
            active_cursor = center.cursor()
            self._advance_legacy_notification_cursor(
                active_cursor["generation"], active_cursor["event_id"],
            )
        self._set_notification_stream_state("READY", None)

    def _dispatch_notification_items(self, center, windows_enabled: bool) -> bool:
        # Do not claim another durable batch once shutdown has begun. Already
        # claimed items still complete through their original delivery receipts.
        if self._stop.is_set():
            return False
        if not windows_enabled:
            center.suppress_pending_windows()
            return False
        failed = False
        for item in center.claim_windows_dispatches():
            notification_id = item["notification_id"]
            try:
                result = self._platform.notify(
                    notification_id, item["title"], item["message"],
                )
                state = result.get("state") if isinstance(result, Mapping) else None
                if state in {"sent", "duplicate"}:
                    target_state, error = "SENT", None
                elif state == "disabled":
                    target_state, error = "SUPPRESSED", None
                elif state == "unsupported":
                    target_state, error = "UNSUPPORTED", None
                else:
                    target_state, error = "ERROR", "WINDOWS_NOTIFICATION_DISPATCH_FAILED"
            except Exception:
                target_state, error = "ERROR", "WINDOWS_NOTIFICATION_DISPATCH_FAILED"
            try:
                center.complete_windows_dispatch(notification_id, target_state, error)
            except Exception:
                failed = True
            if target_state == "ERROR":
                failed = True
        return failed

    def _advance_legacy_notification_cursor(
        self, generation: str | None, event_id: int,
    ) -> None:
        current = self._store.read()["notification_cursor"]
        if (
            current["generation"] != generation
            or event_id >= current["event_id"]
        ):
            self._store.advance_notification_cursor(
                generation=generation,
                event_id=event_id,
            )

    def _set_notification_stream_state(self, state: str, error: str | None) -> None:
        with self._guard:
            self._stream_state = state
            self._stream_error = error


class BackgroundHostRegistry:
    """Atomic per-profile endpoint record outside the financial profile."""

    def __init__(self, profile_root: str | Path):
        root = Path(profile_root).expanduser().resolve(strict=False)
        self.profile_digest = profile_digest(root)
        self.path = root.parent / ".aqn-background-hosts" / f"{self.profile_digest}.json"

    def publish(
        self,
        url: str,
        *,
        instance_id: str,
        process_id: int | None = None,
    ) -> BackgroundHostRecord:
        if not _INSTANCE_ID.fullmatch(instance_id) or not _valid_url(url):
            raise ValueError("PAPER_BACKGROUND_HOST_RECORD_INVALID")
        owner_pid = os.getpid() if process_id is None else process_id
        if type(owner_pid) is not int or owner_pid < 1:
            raise ValueError("PAPER_BACKGROUND_HOST_RECORD_INVALID")
        record = BackgroundHostRecord(self.profile_digest, instance_id, owner_pid, url)
        payload = {
            "schema": RECORD_SCHEMA,
            "profile_digest": record.profile_digest,
            "instance_id": record.instance_id,
            "process_id": record.process_id,
            "url": record.url,
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with _metadata_lock(self.path):
            temporary = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w", encoding="utf-8", newline="\n", delete=False,
                    dir=self.path.parent, prefix=f".{self.path.name}.", suffix=".tmp",
                ) as stream:
                    temporary = Path(stream.name)
                    json.dump(payload, stream, sort_keys=True, separators=(",", ":"))
                    stream.write("\n")
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(temporary, self.path)
            finally:
                if temporary is not None:
                    try:
                        temporary.unlink(missing_ok=True)
                    except OSError:
                        pass
        return record

    def lookup(
        self,
        *,
        opener: Callable[..., Any] | None = None,
        timeout: float = 0.5,
    ) -> BackgroundHostRecord | None:
        """Return a host only after PID and live endpoint identity both match."""
        try:
            with self.path.open("rb") as stream:
                raw = stream.read(_MAX_RECORD_BYTES + 1)
            if len(raw) > _MAX_RECORD_BYTES:
                return None
            payload = json.loads(raw.decode("utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError):
            return None
        if type(payload) is not dict or set(payload) != _RECORD_FIELDS:
            return None
        if (payload.get("schema") != RECORD_SCHEMA
                or payload.get("profile_digest") != self.profile_digest):
            return None
        instance_id = payload.get("instance_id")
        process_id = payload.get("process_id")
        url = payload.get("url")
        if (not isinstance(instance_id, str) or not _INSTANCE_ID.fullmatch(instance_id)
                or type(process_id) is not int or process_id < 1
                or not _valid_url(url)):
            return None
        if not _process_is_alive(process_id):
            return None
        try:
            local_opener = loopback_open if opener is None else opener
            with local_opener(url.rstrip("/") + IDENTITY_PATH, timeout=timeout) as response:
                if response.status != 200:
                    return None
                body = response.read(_MAX_RECORD_BYTES + 1)
            if len(body) > _MAX_RECORD_BYTES:
                return None
            identity = json.loads(body.decode("utf-8"))
        except (OSError, URLError, HTTPError, UnicodeDecodeError, json.JSONDecodeError, TimeoutError):
            return None
        expected = {
            "schema": RECORD_SCHEMA,
            "profile_digest": self.profile_digest,
            "instance_id": instance_id,
            "process_id": process_id,
        }
        if type(identity) is not dict or any(identity.get(key) != value for key, value in expected.items()):
            return None
        return BackgroundHostRecord(self.profile_digest, instance_id, process_id, url)

    def wait_for(
        self,
        *,
        opener: Callable[..., Any] | None = None,
        timeout: float = 1.0,
        interval: float = 0.05,
    ) -> BackgroundHostRecord | None:
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            record = self.lookup(opener=opener)
            if record is not None:
                return record
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return None
            time.sleep(min(interval, remaining))

    def remove_if_owned(self, *, instance_id: str, process_id: int | None = None) -> bool:
        owner_pid = os.getpid() if process_id is None else process_id
        try:
            with _metadata_lock(self.path):
                try:
                    with self.path.open("rb") as stream:
                        raw = stream.read(_MAX_RECORD_BYTES + 1)
                    payload = json.loads(raw.decode("utf-8"))
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    return False
                if (type(payload) is not dict
                        or payload.get("schema") != RECORD_SCHEMA
                        or payload.get("profile_digest") != self.profile_digest
                        or payload.get("instance_id") != instance_id
                        or payload.get("process_id") != owner_pid):
                    return False
                try:
                    self.path.unlink()
                except OSError:
                    return False
                return True
        except (OSError, TimeoutError):
            return False


def bind_identity_handler(
    handler: type[Any],
    *,
    profile_root: str | Path,
    instance_id: str,
    process_id: int | None = None,
    restore_status_provider: Callable[[], dict[str, Any]] | None = None,
) -> type[Any]:
    """Add read-only identity and restore-status routes to the issued handler."""
    if not isinstance(handler, type) or not _INSTANCE_ID.fullmatch(instance_id):
        raise ValueError("PAPER_BACKGROUND_HOST_HANDLER_INVALID")
    owner_pid = os.getpid() if process_id is None else process_id
    identity = {
        "schema": RECORD_SCHEMA,
        "profile_digest": profile_digest(profile_root),
        "instance_id": instance_id,
        "process_id": owner_pid,
    }

    class BackgroundIdentityHandler(handler):
        def do_GET(self):
            from urllib.parse import urlsplit

            if urlsplit(self.path).path == IDENTITY_PATH:
                if not self._host_allowed():
                    return self._send(403, {"error": "HOST_REJECTED"})
                return self._send(200, identity)
            if urlsplit(self.path).path == RESTORE_STATUS_PATH:
                if not self._host_allowed():
                    return self._send(403, {"error": "HOST_REJECTED"})
                if not callable(restore_status_provider):
                    return self._send(503, {"error": "PROFILE_RESTORE_STATUS_UNAVAILABLE"})
                try:
                    status = restore_status_provider()
                except Exception:
                    return self._send(503, {"error": "PROFILE_RESTORE_STATUS_UNAVAILABLE"})
                expected = {
                    "schema", "status", "marker_status", "completion_event_status",
                    "completion_verified",
                    "runtime_state", "activation_authorized",
                }
                if (
                    type(status) is not dict or set(status) != expected
                    or status.get("schema") != "AQN-PROFILE-RESTORE-TARGET-STATUS/1"
                    or status.get("status") not in {"PENDING", "COMPLETED", "UNVERIFIABLE"}
                    or status.get("marker_status") not in {"PENDING", "COMPLETED", "INVALID", "ABSENT"}
                    or status.get("completion_event_status") not in {"NONE", "DURABLE", "UNVERIFIABLE"}
                    or type(status.get("completion_verified")) is not bool
                    or status.get("runtime_state") not in {"STOPPED", "UNKNOWN"}
                    or type(status.get("activation_authorized")) is not bool
                ):
                    return self._send(503, {"error": "PROFILE_RESTORE_STATUS_UNAVAILABLE"})
                return self._send(200, status)
            return super().do_GET()

    BackgroundIdentityHandler.__name__ = f"BackgroundIdentity_{handler.__name__}"
    return BackgroundIdentityHandler


def request_safe_host_exit(
    base_url: str,
    csrf_token: str,
    *,
    opener: Callable[..., Any] | None = None,
    timeout_seconds: float = 30.0,
) -> dict[str, Any]:
    """Use the existing HostExitOwner HTTP protocol for an explicit exit."""
    if not _valid_url(base_url):
        return _unavailable("PAPER_BACKGROUND_HOST_URL_INVALID")
    if not isinstance(csrf_token, str) or not csrf_token or len(csrf_token) > 256:
        return _unavailable("PAPER_BACKGROUND_HOST_CSRF_UNAVAILABLE")
    local_opener = loopback_open if opener is None else opener
    try:
        status = _json_request(local_opener, base_url.rstrip("/") + "/api/host-exit/status", timeout=2.0)
        if status.get("schema") != "AQN-PAPER-HOST-EXIT/1":
            return _unavailable("PAPER_HOST_EXIT_STATUS_INVALID")
        state = status.get("state")
        if state == "OPEN":
            status = _json_request(
                local_opener,
                base_url.rstrip("/") + "/api/host-exit/request",
                method="POST",
                csrf_token=csrf_token,
                body={"timeout_seconds": timeout_seconds},
                timeout=timeout_seconds + 2.0,
            )
        elif status.get("can_retry") is True:
            status = _json_request(
                local_opener,
                base_url.rstrip("/") + "/api/host-exit/retry",
                method="POST",
                csrf_token=csrf_token,
                body={"close_id": status.get("close_id"), "timeout_seconds": timeout_seconds},
                timeout=timeout_seconds + 2.0,
            )
        state = status.get("state")
        if state == "BLOCKED_PRECONDITION" and status.get("can_cancel") is True:
            blocked = status
            try:
                _json_request(
                    local_opener,
                    base_url.rstrip("/") + "/api/host-exit/cancel",
                    method="POST",
                    csrf_token=csrf_token,
                    body={"close_id": status.get("close_id")},
                    timeout=2.0,
                )
            except (OSError, URLError, TimeoutError, ValueError):
                return blocked
            return blocked
        if state == "READY_FOR_HOST_EXIT":
            return _json_request(
                local_opener,
                base_url.rstrip("/") + "/api/host-exit/confirm",
                method="POST",
                csrf_token=csrf_token,
                body={"close_id": status.get("close_id"), "timeout_seconds": timeout_seconds},
                timeout=2.0,
            )
        return status
    except (OSError, URLError, HTTPError, TimeoutError, ValueError, json.JSONDecodeError):
        return _unavailable("PAPER_HOST_EXIT_CONTROL_UNAVAILABLE")


def _json_request(
    opener: Callable[..., Any],
    url: str,
    *,
    method: str = "GET",
    csrf_token: str | None = None,
    body: dict[str, Any] | None = None,
    timeout: float,
) -> dict[str, Any]:
    data = None if body is None else json.dumps(body, separators=(",", ":")).encode("utf-8")
    headers: dict[str, str] = {}
    if data is not None:
        origin = urlsplit(url)
        port = origin.port
        netloc = origin.hostname if port is None else f"{origin.hostname}:{port}"
        headers = {
            "Content-Type": "application/json",
            "Origin": f"{origin.scheme}://{netloc}",
            "X-AQN-CSRF": csrf_token or "",
        }
    request = Request(url, data=data, headers=headers, method=method)
    with opener(request, timeout=timeout) as response:
        if response.status not in {200, 202}:
            raise ValueError("PAPER_HOST_EXIT_CONTROL_REJECTED")
        raw = response.read(_MAX_RECORD_BYTES + 1)
    if len(raw) > _MAX_RECORD_BYTES:
        raise ValueError("PAPER_HOST_EXIT_STATUS_INVALID")
    value = json.loads(raw.decode("utf-8"))
    if type(value) is not dict:
        raise ValueError("PAPER_HOST_EXIT_STATUS_INVALID")
    return value


def _process_is_alive(process_id: int) -> bool:
    if type(process_id) is not int or process_id < 1:
        return False
    if os.name == "nt":
        # os.kill(pid, 0) is not a harmless liveness probe on Windows: CPython
        # maps signal 0 to GenerateConsoleCtrlEvent. Query the process handle
        # with no signaling rights and fail closed if access is unavailable.
        try:
            import ctypes
            from ctypes import wintypes

            kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
            kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
            kernel32.OpenProcess.restype = wintypes.HANDLE
            kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
            kernel32.WaitForSingleObject.restype = wintypes.DWORD
            kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
            kernel32.CloseHandle.restype = wintypes.BOOL

            process_query_limited_information = 0x1000
            synchronize = 0x00100000
            handle = kernel32.OpenProcess(
                process_query_limited_information | synchronize,
                False,
                process_id,
            )
            if not handle:
                return False
            try:
                result = kernel32.WaitForSingleObject(handle, 0)
            finally:
                kernel32.CloseHandle(handle)
            if result == 0x00000102:  # WAIT_TIMEOUT: still running
                return True
            if result == 0x00000000:  # WAIT_OBJECT_0: process has exited
                return False
            return False
        except Exception:
            return False
    try:
        os.kill(process_id, 0)
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _unavailable(reason: str) -> dict[str, Any]:
    return {"schema": "AQN-PAPER-HOST-EXIT/1", "state": "UNAVAILABLE", "reason_code": reason}


__all__ = [
    "BackgroundHostRecord", "BackgroundHostRegistry", "IDENTITY_PATH", "RESTORE_STATUS_PATH",
    "RECORD_SCHEMA", "bind_identity_handler", "new_instance_id",
    "loopback_open", "profile_digest", "request_safe_host_exit",
]
