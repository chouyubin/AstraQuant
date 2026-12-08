"""Bounded launcher for the two supported project-local desktop services.

Only processes started by this instance are placed in owned Windows Job
Objects. A healthy pre-existing endpoint is verified and reused without
acquiring a process handle or any right to stop it.
"""

from __future__ import annotations

import ast
from dataclasses import dataclass
from datetime import datetime, timezone
import http.client
import json
import os
from pathlib import Path
import subprocess
import threading
import time
from typing import Any
from uuid import uuid4


QWEN_ALIAS = "qwen3.6-35b-a3b-local"
QWEN_HOST = "127.0.0.1"
QWEN_PORT = 18998
AKTOOLS_HOST = "127.0.0.1"
AKTOOLS_PORT = 18999
_MAX_RESPONSE_BYTES = 1024 * 1024
_JOB_KILL_ON_CLOSE = 0x00002000
_CREATE_SUSPENDED = 0x00000004
_ERROR_EXIT_CODE = 0xA17


class PersonalLocalServicesError(RuntimeError):
    """Safe, stable error code for local-service startup and identity checks."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class _ServicePaths:
    root: Path
    qwen_executable: Path
    qwen_weights: Path
    qwen_cwd: Path
    aktools_python: Path
    aktools_cwd: Path
    aktools_version_file: Path
    log_dir: Path


@dataclass
class _OwnedProcessTree:
    name: str
    process: Any
    job: Any
    log_file: Any

    def close(self) -> None:
        failure: BaseException | None = None
        try:
            self.job.terminate_and_wait()
            self.process.wait(timeout=5.0)
        except BaseException as exc:
            failure = exc
        finally:
            try:
                self.job.close()
            except BaseException as exc:
                if failure is None:
                    failure = exc
            try:
                self.log_file.close()
            except BaseException as exc:
                if failure is None:
                    failure = exc
        if failure is not None:
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED") from failure


class _WindowsProcessTreeJob:
    """A per-service Job Object; unlike single-worker jobs it allows children."""

    def __init__(self, handle: int) -> None:
        self._handle = handle
        self._closed = False
        self._assigned = False

    @classmethod
    def create(cls) -> "_WindowsProcessTreeJob":
        if os.name != "nt":
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_PLATFORM_UNSUPPORTED")
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create = kernel32.CreateJobObjectW
        create.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
        create.restype = wintypes.HANDLE
        raw = create(None, None)
        handle = ctypes.cast(raw, ctypes.c_void_p).value if raw else None
        if not handle:
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE")

        class _BasicLimitInformation(ctypes.Structure):
            _fields_ = (
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            )

        class _IoCounters(ctypes.Structure):
            _fields_ = (
                ("ReadOperationCount", ctypes.c_ulonglong),
                ("WriteOperationCount", ctypes.c_ulonglong),
                ("OtherOperationCount", ctypes.c_ulonglong),
                ("ReadTransferCount", ctypes.c_ulonglong),
                ("WriteTransferCount", ctypes.c_ulonglong),
                ("OtherTransferCount", ctypes.c_ulonglong),
            )

        class _ExtendedLimitInformation(ctypes.Structure):
            _fields_ = (
                ("BasicLimitInformation", _BasicLimitInformation),
                ("IoInfo", _IoCounters),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            )

        information = _ExtendedLimitInformation()
        information.BasicLimitInformation.LimitFlags = _JOB_KILL_ON_CLOSE
        set_information = kernel32.SetInformationJobObject
        set_information.argtypes = (
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
        )
        set_information.restype = wintypes.BOOL
        if not set_information(
            handle, 9, ctypes.byref(information), ctypes.sizeof(information),
        ):
            close_handle = kernel32.CloseHandle
            close_handle.argtypes = (wintypes.HANDLE,)
            close_handle.restype = wintypes.BOOL
            close_handle(handle)
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE")
        return cls(int(handle))

    def assign(self, process: Any) -> None:
        import ctypes
        from ctypes import wintypes

        process_handle = getattr(process, "_handle", None)
        if not isinstance(process_handle, int) or isinstance(process_handle, bool) or process_handle <= 0 or self._closed:
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE")
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        assign = kernel32.AssignProcessToJobObject
        assign.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
        assign.restype = wintypes.BOOL
        if not assign(self._handle, process_handle):
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE")
        self._assigned = True

    def _active_process_count(self) -> int:
        import ctypes
        from ctypes import wintypes

        class _BasicAccountingInformation(ctypes.Structure):
            _fields_ = (
                ("TotalUserTime", ctypes.c_longlong),
                ("TotalKernelTime", ctypes.c_longlong),
                ("ThisPeriodTotalUserTime", ctypes.c_longlong),
                ("ThisPeriodTotalKernelTime", ctypes.c_longlong),
                ("TotalPageFaultCount", wintypes.DWORD),
                ("TotalProcesses", wintypes.DWORD),
                ("ActiveProcesses", wintypes.DWORD),
                ("TotalTerminatedProcesses", wintypes.DWORD),
            )

        information = _BasicAccountingInformation()
        returned = wintypes.DWORD()
        query = ctypes.WinDLL("kernel32", use_last_error=True).QueryInformationJobObject
        query.argtypes = (
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD),
        )
        query.restype = wintypes.BOOL
        if not query(
            self._handle, 1, ctypes.byref(information), ctypes.sizeof(information),
            ctypes.byref(returned),
        ):
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED")
        return int(information.ActiveProcesses)

    def terminate_and_wait(self, timeout_seconds: float = 10.0) -> None:
        if self._closed or not self._assigned:
            return
        import ctypes
        from ctypes import wintypes

        terminate = ctypes.WinDLL("kernel32", use_last_error=True).TerminateJobObject
        terminate.argtypes = (wintypes.HANDLE, wintypes.UINT)
        terminate.restype = wintypes.BOOL
        if not terminate(self._handle, _ERROR_EXIT_CODE):
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED")
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline:
            if self._active_process_count() == 0:
                return
            time.sleep(0.05)
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED")

    def close(self) -> None:
        if self._closed:
            return
        import ctypes
        from ctypes import wintypes

        close_handle = ctypes.WinDLL("kernel32", use_last_error=True).CloseHandle
        close_handle.argtypes = (wintypes.HANDLE,)
        close_handle.restype = wintypes.BOOL
        if not close_handle(self._handle):
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED")
        self._handle = -1
        self._closed = True


def _resume_suspended_process(process: Any) -> None:
    """Resume only after the process has joined its per-launch Job Object."""
    from aq_next.providers.local_llama import _resume_process

    try:
        _resume_process(process)
    except Exception as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_CONTAINMENT_UNAVAILABLE") from exc


def _resolve_paths(root_value: str | os.PathLike[str]) -> _ServicePaths:
    try:
        supplied = Path(root_value).expanduser()
        if not supplied.is_absolute():
            raise ValueError
        root = supplied.resolve(strict=True)
        if not root.is_dir() or root.name.casefold() != "build":
            raise ValueError
        model_root = root / "local-model-candidate-qwen3.6-35b-a3b"
        runtime_root = model_root / "runtime" / "llama-b12244-win-cuda-12.4-x64"
        service_root = root / "data-services" / "aktools"
        result = _ServicePaths(
            root=root,
            qwen_executable=runtime_root / "llama-server.exe",
            qwen_weights=model_root / "weights" / "Qwen3.6-35B-A3B-Q4_K_M.gguf",
            qwen_cwd=runtime_root,
            aktools_python=service_root / ".venv" / "Scripts" / "python.exe",
            aktools_cwd=service_root,
            aktools_version_file=(
                service_root / ".venv" / "Lib" / "site-packages" / "aktools" / "_version.py"
            ),
            log_dir=root / "tools" / "personal-local-services",
        )
        for candidate in (
            result.qwen_executable, result.qwen_weights, result.aktools_python,
            result.aktools_version_file,
        ):
            resolved = candidate.resolve(strict=True)
            if not resolved.is_file() or not resolved.is_relative_to(root):
                raise ValueError
        if not result.qwen_executable.is_file() or not result.qwen_weights.is_file():
            raise ValueError
        if not result.aktools_python.is_file() or not result.aktools_version_file.is_file():
            raise ValueError
        return result
    except (OSError, RuntimeError, ValueError, TypeError) as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICES_ROOT_OR_ARTIFACTS_INVALID") from exc


def _aktools_version(paths: _ServicePaths) -> str:
    try:
        tree = ast.parse(paths.aktools_version_file.read_text(encoding="utf-8"))
        for node in tree.body:
            if not isinstance(node, ast.Assign):
                continue
            if len(node.targets) != 1 or not isinstance(node.targets[0], ast.Name):
                continue
            if node.targets[0].id != "__version__":
                continue
            value = ast.literal_eval(node.value)
            if type(value) is str and value and len(value) <= 32:
                return value
            break
    except (OSError, SyntaxError, ValueError):
        pass
    raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICES_ROOT_OR_ARTIFACTS_INVALID")


def _http_request(
    port: int, method: str, path: str, *, body: bytes | None = None,
    headers: dict[str, str] | None = None, timeout_seconds: float = 2.0,
) -> tuple[int, dict[str, str], bytes] | None:
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout_seconds)
    try:
        connection.request(method, path, body=body, headers=headers or {})
        response = connection.getresponse()
        content = response.read(_MAX_RESPONSE_BYTES + 1)
        if len(content) > _MAX_RESPONSE_BYTES:
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
        return response.status, {key.casefold(): value for key, value in response.getheaders()}, content
    except ConnectionRefusedError:
        return None
    except (OSError, http.client.HTTPException, TimeoutError) as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_HTTP_UNAVAILABLE") from exc
    finally:
        connection.close()


def _json_body(response: tuple[int, dict[str, str], bytes] | None) -> dict[str, Any] | None:
    if response is None:
        return None
    status, _headers, body = response
    if status != 200:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    try:
        value = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH") from exc
    if type(value) is not dict:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    return value


def _probe_qwen(*, allow_model_loading: bool = False) -> bool | None:
    # This host drops closed-port RSTs for about 2s. The 2s default
    # therefore times out before ConnectionRefused and never starts a
    # missing service. A longer probe still fail-closes on a live mismatch.
    health_response = _http_request(QWEN_PORT, "GET", "/health", timeout_seconds=5.0)
    if health_response is None:
        return None
    if health_response[0] == 503 and allow_model_loading:
        try:
            body = json.loads(health_response[2].decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH") from exc
        error = body.get("error") if type(body) is dict else None
        if (
            type(body) is dict and set(body) == {"error"} and type(error) is dict
            and set(error) == {"code", "type", "message"}
            and error.get("code") == 503
            and error.get("type") == "unavailable_error"
            and error.get("message") == "Loading model"
        ):
            return False
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    health = _json_body(health_response)
    if health is None:
        return None
    if health.get("status") != "ok":
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    models = _json_body(_http_request(QWEN_PORT, "GET", "/v1/models"))
    if models is None:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_HTTP_UNAVAILABLE")
    data = models.get("data")
    if type(data) is not list or not any(
        type(item) is dict and item.get("id") == QWEN_ALIAS for item in data
    ):
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    return True


def _mcp_result(body: bytes) -> dict[str, Any]:
    candidates: list[bytes] = [body]
    try:
        text = body.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH") from exc
    if text.lstrip().startswith("data:") or "\ndata:" in text:
        candidates = [
            line[5:].strip().encode("utf-8")
            for line in text.splitlines() if line.startswith("data:")
        ]
    for candidate in candidates:
        try:
            value = json.loads(candidate.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            continue
        if type(value) is dict:
            return value
    raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")


def _probe_aktools(expected_version: str) -> bool | None:
    version = _json_body(_http_request(AKTOOLS_PORT, "GET", "/version", timeout_seconds=3.0))
    if version is None:
        return None
    if version.get("at_current_version") != expected_version:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")

    from aq_next.providers.mcp_client import (
        PROTOCOL_VERSION, _encode_message, _initialized_notification,
        _initialize_request,
    )

    request_headers = {
        "Content-Type": "application/json",
        "Accept": "application/json, text/event-stream",
    }
    initialized = _http_request(
        AKTOOLS_PORT, "POST", "/mcp",
        body=_encode_message(_initialize_request(1)).strip(),
        headers=request_headers,
    )
    if initialized is None:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_HTTP_UNAVAILABLE")
    status, _headers, body = initialized
    if status != 200:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    response = _mcp_result(body)
    result = response.get("result")
    server = result.get("serverInfo") if type(result) is dict else None
    if (
        response.get("jsonrpc") != "2.0" or response.get("id") != 1
        or type(server) is not dict or server.get("name") != "AKTools"
        or server.get("version") != expected_version
        or result.get("protocolVersion") != PROTOCOL_VERSION
        or type(result.get("capabilities")) is not dict
    ):
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    notified = _http_request(
        AKTOOLS_PORT, "POST", "/mcp",
        body=_encode_message(_initialized_notification()).strip(),
        headers=request_headers,
    )
    if notified is None or notified[0] != 202 or notified[2]:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_IDENTITY_MISMATCH")
    return True


def _log_path(paths: _ServicePaths, name: str) -> Path:
    try:
        candidate = paths.log_dir.resolve(strict=False)
        if not candidate.is_relative_to(paths.root):
            raise ValueError
        paths.log_dir.mkdir(parents=True, exist_ok=True)
        resolved = paths.log_dir.resolve(strict=True)
        if not resolved.is_relative_to(paths.root):
            raise ValueError
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        return resolved / f"{name}-{stamp}-{uuid4().hex[:8]}.log"
    except (OSError, RuntimeError, ValueError) as exc:
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_LOG_UNAVAILABLE") from exc


def _launch_owned_process(
    *, name: str, argv: list[str], cwd: Path, environment: dict[str, str],
    log_path: Path,
) -> _OwnedProcessTree:
    if os.name != "nt":
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_PLATFORM_UNSUPPORTED")
    log_file = None
    job = None
    process = None
    try:
        log_file = log_path.open("ab", buffering=0)
        job = _WindowsProcessTreeJob.create()
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0) | _CREATE_SUSPENDED
        process = subprocess.Popen(
            argv,
            cwd=str(cwd),
            env=environment,
            stdin=subprocess.DEVNULL,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            creationflags=flags,
            close_fds=True,
            shell=False,
        )
        job.assign(process)
        _resume_suspended_process(process)
        return _OwnedProcessTree(name, process, job, log_file)
    except BaseException as exc:
        cleanup_failure: BaseException | None = None
        if job is not None:
            try:
                if getattr(job, "_assigned", False):
                    job.terminate_and_wait()
                    if process is not None:
                        process.wait(timeout=5.0)
                elif process is not None and process.poll() is None:
                    process.kill()
                    process.wait(timeout=5.0)
            except BaseException as cleanup_error:
                cleanup_failure = cleanup_error
            try:
                job.close()
            except BaseException as cleanup_error:
                cleanup_failure = cleanup_failure or cleanup_error
        elif process is not None and process.poll() is None:
            try:
                process.kill()
                process.wait(timeout=5.0)
            except BaseException as cleanup_error:
                cleanup_failure = cleanup_error
        if log_file is not None:
            try:
                log_file.close()
            except BaseException:
                pass
        if cleanup_failure is not None:
            raise PersonalLocalServicesError(
                "PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED",
            ) from cleanup_failure
        if isinstance(exc, PersonalLocalServicesError):
            raise
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_START_FAILED") from exc


class PersonalLocalServices:
    """Verify/reuse existing services or own only the trees started here."""

    def __init__(self, root: str | os.PathLike[str]) -> None:
        self._paths = _resolve_paths(root)
        self._owned: list[_OwnedProcessTree] = []
        self._close_condition = threading.Condition()
        self._closing = False
        self._closed = False
        self._close_error: PersonalLocalServicesError | None = None

    @property
    def root(self) -> Path:
        return self._paths.root

    @property
    def owned_process_names(self) -> tuple[str, ...]:
        return tuple(item.name for item in self._owned)

    def ensure(self, *, start_missing: bool) -> None:
        expected_aktools_version = _aktools_version(self._paths)
        try:
            qwen_ready = _probe_qwen()
            aktools_ready = _probe_aktools(expected_aktools_version)
            missing = [
                name for name, ready in (("qwen", qwen_ready), ("aktools", aktools_ready))
                if ready is None
            ]
            if missing and not start_missing:
                raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICES_NOT_RUNNING_FOR_ATTACHED_HOST")
            for name in missing:
                owned = self._start_service(name)
                self._owned.append(owned)
                self._wait_for_ready(name, expected_aktools_version)
        except BaseException as exc:
            try:
                self.close()
            except BaseException as cleanup_error:
                try:
                    exc.add_note(f"Local service cleanup failed: {type(cleanup_error).__name__}")
                except AttributeError:
                    pass
            raise

    def _start_service(self, name: str) -> _OwnedProcessTree:
        if name == "qwen":
            argv = [
                str(self._paths.qwen_executable),
                "-m", str(self._paths.qwen_weights),
                "--alias", QWEN_ALIAS,
                "--host", QWEN_HOST,
                "--port", str(QWEN_PORT),
                "-ngl", "4", "-t", "8", "-c", "8192", "-np", "1",
                "--reasoning", "off",
            ]
            environment = os.environ.copy()
            return _launch_owned_process(
                name=name, argv=argv, cwd=self._paths.qwen_cwd,
                environment=environment, log_path=_log_path(self._paths, "qwen"),
            )
        if name == "aktools":
            args = [
                "aktools.main:app", "--host", AKTOOLS_HOST,
                "--port", str(AKTOOLS_PORT),
            ]
            bootstrap = (
                "import runpy,sys; "
                "sys.argv=['uvicorn',*sys.argv[1:]]; "
                "runpy.run_module('uvicorn',run_name='__main__')"
            )
            argv = [str(self._paths.aktools_python), "-c", bootstrap, *args]
            environment = os.environ.copy()
            environment.update({
                "AKTOOLS_HOST": AKTOOLS_HOST,
                "AKTOOLS_TIMEOUT": "10",
                "AKTOOLS_CACHE_TTL": "300",
            })
            return _launch_owned_process(
                name=name, argv=argv, cwd=self._paths.aktools_cwd,
                environment=environment, log_path=_log_path(self._paths, "aktools"),
            )
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_START_FAILED")

    def _wait_for_ready(self, name: str, expected_aktools_version: str) -> None:
        timeout = 120.0 if name == "qwen" else 40.0
        deadline = time.monotonic() + timeout
        probe = (
            (lambda: _probe_qwen(allow_model_loading=True))
            if name == "qwen" else lambda: _probe_aktools(expected_aktools_version)
        )
        while time.monotonic() < deadline:
            owned = next((item for item in self._owned if item.name == name), None)
            if owned is not None and owned.process.poll() is not None:
                raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_EXITED_DURING_START")
            try:
                if probe() is True:
                    return
            except PersonalLocalServicesError as exc:
                if exc.code != "PERSONAL_LOCAL_SERVICE_HTTP_UNAVAILABLE":
                    raise
            time.sleep(0.25)
        raise PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STARTUP_TIMEOUT")

    def close(self) -> None:
        with self._close_condition:
            while self._closing:
                self._close_condition.wait()
            if self._closed:
                if self._close_error is not None:
                    raise self._close_error
                return
            self._closing = True
            owned = tuple(reversed(self._owned))
        failures: list[BaseException] = []
        for process_tree in owned:
            try:
                process_tree.close()
            except BaseException as exc:
                failures.append(exc)
        error = None
        if failures:
            error = PersonalLocalServicesError("PERSONAL_LOCAL_SERVICE_STOP_UNCONFIRMED")
            error.__cause__ = failures[0]
        with self._close_condition:
            self._owned.clear()
            self._close_error = error
            self._closed = True
            self._closing = False
            self._close_condition.notify_all()
        if error is not None:
            raise error


def verify_personal_local_services(root: str | os.PathLike[str]) -> None:
    """Require both exact services without starting or taking ownership."""
    services = PersonalLocalServices(root)
    services.ensure(start_missing=False)
    services.close()

