"""Windows AppContainer boundary for verified read-only data plugins.

The current process starts a small trusted supervisor. That supervisor stages
only the verified worker, plugin package, and a minimal Python runtime into a
unique D5 scope, then calls the existing native AppContainer launcher. Plugin
code is never run by the supervisor or by an ordinary subprocess.
"""

from __future__ import annotations

import base64
import ctypes
from ctypes import wintypes
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import subprocess
import sys
import uuid
from typing import Any


MAX_ENVELOPE_BYTES = 1024 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
MAX_SUPERVISOR_REQUEST_BYTES = 2 * 1024 * 1024
MAX_SUPERVISOR_RESPONSE_BYTES = 128 * 1024
MAX_STAGED_RUNTIME_BYTES = 512 * 1024 * 1024
JOB_MEMORY_LIMIT_BYTES = 256 * 1024 * 1024
UNAVAILABLE_CODE = "OS_ISOLATION_UNAVAILABLE"
_THIS_FILE = Path(__file__).resolve()
_WORKER_SOURCE = _THIS_FILE.parent / "data" / "plugin_worker.py"
_CREATE_NO_WINDOW = 0x08000000
_FILE_READ_ATTRIBUTES = 0x00000080
_READ_CONTROL = 0x00020000
_WRITE_DAC = 0x00040000
_FILE_SHARE_READ = 0x00000001
_FILE_SHARE_WRITE = 0x00000002
_OPEN_EXISTING = 3
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
_FILE_ATTRIBUTE_DIRECTORY = 0x00000010
_FILE_ATTRIBUTE_REPARSE_POINT = 0x00000400
_FILE_ATTRIBUTE_TAG_INFO_CLASS = 9
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
_WAIT_OBJECT_0 = 0x00000000
_WAIT_TIMEOUT = 0x00000102
_PROCESS_SYNCHRONIZE = 0x00100000
_ERROR_INVALID_PARAMETER = 87
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
_JOB_OBJECT_LIMIT_PROCESS_TIME = 0x00000002
_JOB_OBJECT_LIMIT_PROCESS_MEMORY = 0x00000100
_JOB_OBJECT_LIMIT_JOB_MEMORY = 0x00000200

if os.name == "nt":
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

    class _FILE_ATTRIBUTE_TAG_INFO(ctypes.Structure):
        _fields_ = (("FileAttributes", wintypes.DWORD), ("ReparseTag", wintypes.DWORD))

    _kernel32.CreateFileW.argtypes = (
        wintypes.LPCWSTR,
        wintypes.DWORD,
        wintypes.DWORD,
        ctypes.c_void_p,
        wintypes.DWORD,
        wintypes.DWORD,
        wintypes.HANDLE,
    )
    _kernel32.CreateFileW.restype = wintypes.HANDLE
    _kernel32.GetFileInformationByHandleEx.argtypes = (
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    )
    _kernel32.GetFileInformationByHandleEx.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    _kernel32.WaitForSingleObject.restype = wintypes.DWORD


def _reject_constant(_value: str) -> None:
    raise ValueError("non-finite JSON value")


def _unique_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, child in pairs:
        if key in value:
            raise ValueError("duplicate JSON key")
        value[key] = child
    return value


def _json_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def _error_bytes(code: str, detail: str) -> bytes:
    safe_code = "".join(character for character in str(code) if character.isalnum() or character in "_.-")[:64]
    if not safe_code:
        safe_code = "ISOLATION_FAILURE"
    safe_detail = str(detail).replace("\x00", " ").replace("\r", " ").replace("\n", " ")[:200]
    return _json_bytes({"state": "error", "error_code": safe_code, "detail": safe_detail})


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.lstat(), "st_file_attributes", 0)
    except OSError:
        return True
    return path.is_symlink() or bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", _FILE_ATTRIBUTE_REPARSE_POINT))


def _absolute_regular_directory(value: str | os.PathLike[str], *, create: bool = False) -> Path:
    raw = Path(value)
    if not raw.is_absolute():
        raise ValueError("directory path must be absolute")
    lexical = Path(os.path.abspath(raw))
    if create:
        lexical.mkdir(parents=True, exist_ok=True)
    if not lexical.exists() or _is_reparse_point(lexical) or not lexical.is_dir():
        raise ValueError("directory path is missing, non-directory, or a reparse point")
    resolved = lexical.resolve(strict=True)
    if os.path.normcase(str(resolved)) != os.path.normcase(str(lexical)):
        raise ValueError("directory path resolves through a link or reparse point")
    return resolved


def _supervisor_environment(sandbox_root: Path) -> dict[str, str]:
    system_root = os.environ.get("SystemRoot") or os.environ.get("WINDIR")
    if not system_root:
        raise OSError("SystemRoot is unavailable")
    system_root_path = Path(system_root)
    system_drive = os.environ.get("SystemDrive") or system_root_path.drive
    python_directory = Path(sys.executable).resolve(strict=True).parent
    source_root = str(_THIS_FILE.parents[1])
    environment = {
        "SystemRoot": str(system_root_path),
        "SystemDrive": system_drive,
        "Path": f"{python_directory};{system_root_path / 'System32'}",
        "TEMP": str(sandbox_root),
        "TMP": str(sandbox_root),
        "PYTHONPATH": source_root,
        "PYTHONNOUSERSITE": "1",
        "PYTHONDONTWRITEBYTECODE": "1",
    }
    # Userenv needs the trusted launcher's current Windows profile to create
    # and remove an AppContainer profile. These paths are never passed to the
    # AppContainer worker; its environment below is separately allowlisted.
    for key in ("USERPROFILE", "LOCALAPPDATA", "APPDATA"):
        value = os.environ.get(key)
        if value and Path(value).is_absolute():
            environment[key] = value
    return environment


class WindowsPluginIsolation:
    """Launch verified read-only plugins in a zero-capability AppContainer."""

    def __init__(self, sandbox_root: str | os.PathLike[str]) -> None:
        raw_root = Path(sandbox_root)
        if not raw_root.is_absolute():
            raise ValueError("sandbox_root must be an absolute path")
        self.sandbox_root = Path(os.path.abspath(raw_root))
        self.available = (
            os.name == "nt"
            and Path(sys.executable).is_file()
            and _WORKER_SOURCE.is_file()
            and (_THIS_FILE.parent / "providers" / "windows_appcontainer.py").is_file()
        )
        self.status = "windows-appcontainer-configured" if self.available else "unavailable"
        self.last_evidence: dict[str, Any] = {}

    def run_readonly(
        self,
        *,
        worker_path: Path,
        plugin_root: Path,
        envelope: bytes,
        timeout_seconds: float,
        max_output_bytes: int,
    ) -> bytes:
        self.last_evidence = {}
        if not self.available:
            return _error_bytes(UNAVAILABLE_CODE, "Windows AppContainer runtime is unavailable")
        try:
            resolved_worker = worker_path.resolve(strict=True) if isinstance(worker_path, Path) else None
        except (OSError, RuntimeError) as exc:
            return _error_bytes("WORKER_PATH_REJECTED", f"trusted worker path could not be resolved: {exc}")
        if resolved_worker is None or os.path.normcase(str(resolved_worker)) != os.path.normcase(str(_WORKER_SOURCE.resolve(strict=True))):
            return _error_bytes("WORKER_PATH_REJECTED", "only the trusted D5 plugin worker is accepted")
        if not isinstance(plugin_root, Path) or not plugin_root.is_absolute():
            return _error_bytes("PLUGIN_PATH_REJECTED", "plugin_root must be an absolute path")
        if type(envelope) is not bytes or not envelope or len(envelope) > MAX_ENVELOPE_BYTES:
            return _error_bytes("WORKER_ENVELOPE_REJECTED", "worker envelope is empty or exceeds 1 MiB")
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not 0.1 <= float(timeout_seconds) <= 120.0
        ):
            return _error_bytes("WORKER_TIMEOUT_REJECTED", "worker timeout is outside 0.1 to 120 seconds")
        if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= MAX_RESPONSE_BYTES:
            return _error_bytes("WORKER_OUTPUT_LIMIT_REJECTED", "worker output limit is invalid")

        try:
            sandbox_root = _absolute_regular_directory(self.sandbox_root, create=True)
            request = {
                "sandbox_root": str(sandbox_root),
                "plugin_root": str(Path(os.path.abspath(plugin_root))),
                "envelope_b64": base64.b64encode(envelope).decode("ascii"),
                "timeout_seconds": float(timeout_seconds),
                "max_output_bytes": max_output_bytes,
            }
            request_bytes = _json_bytes(request)
            if len(request_bytes) > MAX_SUPERVISOR_REQUEST_BYTES:
                return _error_bytes("SUPERVISOR_REQUEST_LIMIT", "trusted supervisor request exceeds 2 MiB")
            environment = _supervisor_environment(sandbox_root)
            supervisor_budget = max(45.0, float(timeout_seconds) + 120.0)
            process = subprocess.Popen(
                [sys.executable, str(_THIS_FILE), "--d5-supervisor"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                cwd=str(_THIS_FILE.parents[1]),
                env=environment,
                close_fds=True,
                creationflags=_CREATE_NO_WINDOW,
            )
            try:
                stdout, stderr = process.communicate(request_bytes, timeout=supervisor_budget)
            except subprocess.TimeoutExpired:
                process.kill()
                try:
                    stdout, stderr = process.communicate(timeout=5)
                except subprocess.TimeoutExpired:
                    stdout, stderr = b"", b""
                self.last_evidence = {
                    "first_failure_boundary": "trusted supervisor wall timeout",
                    "supervisor_termination_confirmed": process.poll() is not None,
                    "worker_profile_scope_cleanup": "unconfirmed; preserve any run scope",
                }
                return _error_bytes(
                    "SUPERVISOR_TIMEOUT",
                    "trusted supervisor exceeded its staging and worker budget; worker/profile/scope cleanup is unconfirmed",
                )
            if len(stdout) > MAX_SUPERVISOR_RESPONSE_BYTES or len(stderr) > MAX_SUPERVISOR_RESPONSE_BYTES:
                self.last_evidence = {"first_failure_boundary": "trusted supervisor output bound"}
                return _error_bytes("SUPERVISOR_OUTPUT_LIMIT", "trusted supervisor output exceeded 128 KiB")
            try:
                result = json.loads(
                    stdout.decode("utf-8"),
                    object_pairs_hook=_unique_json_object,
                    parse_constant=_reject_constant,
                )
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                detail = stderr.decode("utf-8", errors="replace").strip() or str(exc)
                self.last_evidence = {
                    "first_failure_boundary": "trusted supervisor protocol",
                    "supervisor_exit_code": process.returncode,
                }
                return _error_bytes(
                    "SUPERVISOR_PROTOCOL_INVALID",
                    f"exit={process.returncode}; {detail}",
                )
            if not isinstance(result, dict) or result.get("state") not in {"ok", "error"}:
                self.last_evidence = {"first_failure_boundary": "trusted supervisor protocol shape"}
                return _error_bytes("SUPERVISOR_PROTOCOL_INVALID", "trusted supervisor returned an invalid response")
            self.last_evidence = result.get("evidence", {}) if isinstance(result.get("evidence"), dict) else {}
            self.last_evidence["supervisor_exit_code"] = process.returncode
            if result["state"] == "error":
                code = result.get("error_code")
                detail = result.get("detail")
                if not isinstance(code, str) or not isinstance(detail, str):
                    return _error_bytes("SUPERVISOR_PROTOCOL_INVALID", "trusted supervisor omitted its failure boundary")
                return _error_bytes(code, detail)
            if set(result) != {"state", "response_b64", "evidence"}:
                return _error_bytes("SUPERVISOR_PROTOCOL_INVALID", "trusted supervisor success fields are invalid")
            try:
                response = base64.b64decode(result["response_b64"], validate=True)
            except (TypeError, ValueError) as exc:
                return _error_bytes("SUPERVISOR_PROTOCOL_INVALID", str(exc))
            if not response or len(response) > max_output_bytes:
                return _error_bytes("WORKER_RESPONSE_LIMIT_EXCEEDED", "isolated worker response is empty or oversized")
            return response
        except OSError as exc:
            winerror = getattr(exc, "winerror", None)
            suffix = f" Win32 error {winerror}" if winerror is not None else ""
            self.last_evidence = {"first_failure_boundary": "trusted supervisor setup or process launch"}
            return _error_bytes("SUPERVISOR_START_FAILED", f"{type(exc).__name__}:{suffix} {exc}")
        except Exception as exc:
            self.last_evidence = {"first_failure_boundary": "parent isolation adapter validation"}
            return _error_bytes("ISOLATION_ADAPTER_FAILURE", f"{type(exc).__name__}: {exc}")


def create_windows_plugin_isolation(
    sandbox_root: str | os.PathLike[str],
) -> WindowsPluginIsolation:
    """Create an adapter whose run scopes stay below the supplied D5 root."""
    return WindowsPluginIsolation(sandbox_root)


def _win_error(api: str) -> OSError:
    number = ctypes.get_last_error()
    return OSError(number, f"{api} failed with Win32 error {number}")


def _pin_directory(path: Path, *, write_dac: bool) -> Any:
    access = _FILE_READ_ATTRIBUTES | _READ_CONTROL | (_WRITE_DAC if write_dac else 0)
    handle = _kernel32.CreateFileW(
        str(path),
        access,
        _FILE_SHARE_READ | _FILE_SHARE_WRITE,
        None,
        _OPEN_EXISTING,
        _FILE_FLAG_BACKUP_SEMANTICS | _FILE_FLAG_OPEN_REPARSE_POINT,
        None,
    )
    if not handle or handle == _INVALID_HANDLE_VALUE:
        raise _win_error("CreateFileW(directory pin)")
    typed_handle = wintypes.HANDLE(handle)
    try:
        tag = _FILE_ATTRIBUTE_TAG_INFO()
        if not _kernel32.GetFileInformationByHandleEx(
            typed_handle,
            _FILE_ATTRIBUTE_TAG_INFO_CLASS,
            ctypes.byref(tag),
            ctypes.sizeof(tag),
        ):
            raise _win_error("GetFileInformationByHandleEx(directory pin)")
        if tag.FileAttributes & _FILE_ATTRIBUTE_REPARSE_POINT:
            raise OSError("directory pin rejected a reparse point")
        if not tag.FileAttributes & _FILE_ATTRIBUTE_DIRECTORY:
            raise OSError("directory pin target is not a directory")
        return typed_handle
    except BaseException:
        _kernel32.CloseHandle(typed_handle)
        raise


def _close_pins(handles: list[Any]) -> None:
    while handles:
        handle = handles.pop()
        if handle and handle.value:
            _kernel32.CloseHandle(handle)
            handle.value = None


def _assert_plain_tree(root: Path) -> None:
    if not root.is_absolute() or _is_reparse_point(root) or not root.is_dir():
        raise ValueError("staging source root is not a regular directory")
    for current_root, directories, filenames in os.walk(root, followlinks=False):
        current = Path(current_root)
        if _is_reparse_point(current):
            raise ValueError("staging source contains a reparse directory")
        for name in [*directories, *filenames]:
            item = current / name
            if _is_reparse_point(item):
                raise ValueError("staging source contains a reparse point")


def _copy_file(source: Path, destination: Path, byte_count: list[int]) -> int:
    if _is_reparse_point(source) or not source.is_file():
        raise ValueError(f"staging source is not a regular file: {source.name}")
    destination.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    copied = 0
    with source.open("rb") as input_stream, destination.open("xb") as output_stream:
        while True:
            chunk = input_stream.read(1024 * 1024)
            if not chunk:
                break
            copied += len(chunk)
            byte_count[0] += len(chunk)
            if byte_count[0] > MAX_STAGED_RUNTIME_BYTES:
                raise ValueError("staged runtime exceeds 512 MiB")
            digest.update(chunk)
            output_stream.write(chunk)
    return copied


def _copy_standard_tree(source: Path, destination: Path, byte_count: list[int], *, extensions: set[str] | None = None) -> None:
    excluded_directories = {
        "__pycache__", "site-packages", "test", "tests", "ensurepip", "idlelib",
        "tkinter", "turtledemo", "venv",
    }
    if _is_reparse_point(source) or not source.is_dir():
        raise ValueError(f"Python runtime directory is missing or unsafe: {source.name}")
    destination.mkdir(parents=True, exist_ok=True)
    with os.scandir(source) as iterator:
        entries = sorted(iterator, key=lambda item: item.name.casefold())
    for entry in entries:
        source_path = Path(entry.path)
        if _is_reparse_point(source_path):
            raise ValueError(f"Python runtime contains a reparse point: {entry.name}")
        if entry.is_dir(follow_symlinks=False):
            if extensions is None and entry.name.casefold() in excluded_directories:
                continue
            _copy_standard_tree(source_path, destination / entry.name, byte_count, extensions=extensions)
            continue
        if not entry.is_file(follow_symlinks=False):
            raise ValueError(f"Python runtime contains a special file: {entry.name}")
        if extensions is not None and source_path.suffix.casefold() not in extensions:
            continue
        if source_path.suffix.casefold() in {".pyc", ".pyo"}:
            continue
        _copy_file(source_path, destination / entry.name, byte_count)


def _stage_python_runtime(destination: Path) -> None:
    base = _absolute_regular_directory(Path(sys.base_prefix), create=False)
    interpreter = base / "python.exe"
    if _is_reparse_point(interpreter) or not interpreter.is_file():
        raise ValueError("base Python python.exe is missing or unsafe")
    byte_count = [0]
    _copy_file(interpreter, destination / "python.exe", byte_count)
    for source in sorted(base.glob("*.dll"), key=lambda item: item.name.casefold()):
        _copy_file(source, destination / source.name, byte_count)
    dlls = base / "DLLs"
    stdlib = base / "Lib"
    _copy_standard_tree(dlls, destination / "DLLs", byte_count, extensions={".dll", ".pyd"})
    _copy_standard_tree(stdlib, destination / "Lib", byte_count)
    version_zip = base / f"python{sys.version_info.major}{sys.version_info.minor}.zip"
    pth_lines: list[str] = []
    if version_zip.is_file() and not _is_reparse_point(version_zip):
        _copy_file(version_zip, destination / version_zip.name, byte_count)
        pth_lines.append(version_zip.name)
    pth_lines.extend(("Lib", "DLLs"))
    pth_name = f"python{sys.version_info.major}{sys.version_info.minor}._pth"
    (destination / pth_name).write_text("\n".join(pth_lines) + "\n", encoding="ascii")


def _safe_package_file(root: Path, relative: str) -> Path:
    if not isinstance(relative, str) or "\\" in relative or "\x00" in relative:
        raise ValueError("verified plugin file path is invalid")
    pure = PurePosixPath(relative)
    if pure.is_absolute() or not pure.parts or any(part in {"", ".", ".."} for part in pure.parts):
        raise ValueError("verified plugin file path escapes its package")
    target = root
    for component in pure.parts:
        target = target / component
        if _is_reparse_point(target):
            raise ValueError("verified plugin package changed to a reparse path")
    if not target.is_file():
        raise ValueError("verified plugin payload member is missing")
    return target


def _stage_plugin_package(source: Path, destination: Path, manifest: Any) -> None:
    _assert_plain_tree(source)
    if _is_reparse_point(destination) or not destination.is_dir() or any(destination.iterdir()):
        raise ValueError("plugin staging directory must be a new empty regular directory")
    byte_count = [0]
    raw_manifest = source / "plugin.json"
    if _is_reparse_point(raw_manifest) or not raw_manifest.is_file():
        raise ValueError("verified plugin manifest is missing or unsafe")
    manifest_hash = hashlib.sha256()
    with raw_manifest.open("rb") as input_stream, (destination / "plugin.json").open("xb") as output_stream:
        raw = input_stream.read(64 * 1024 + 1)
        if len(raw) > 64 * 1024:
            raise ValueError("verified plugin manifest exceeds 64 KiB")
        manifest_hash.update(raw)
        output_stream.write(raw)
    if manifest_hash.hexdigest() != manifest.manifest_sha256:
        raise ValueError("verified plugin manifest changed during staging")
    total = 0
    for relative, expected_hash in manifest.files.items():
        source_file = _safe_package_file(source, relative)
        target_file = destination.joinpath(*PurePosixPath(relative).parts)
        copied = _copy_file(source_file, target_file, byte_count)
        total += copied
        if total > 256 * 1024 * 1024:
            raise ValueError("verified plugin package exceeds 256 MiB")
        digest = hashlib.sha256()
        with target_file.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != expected_hash:
            raise ValueError(f"verified plugin payload changed during staging: {relative}")


def _process_is_stopped(process_id: int) -> None:
    _kernel32.OpenProcess.argtypes = (wintypes.DWORD, wintypes.BOOL, wintypes.DWORD)
    _kernel32.OpenProcess.restype = wintypes.HANDLE
    handle = _kernel32.OpenProcess(_PROCESS_SYNCHRONIZE, False, process_id)
    if not handle:
        error = ctypes.get_last_error()
        if error == _ERROR_INVALID_PARAMETER:
            return
        raise OSError(error, f"OpenProcess(SYNCHRONIZE) failed with Win32 error {error}")
    try:
        waited = _kernel32.WaitForSingleObject(handle, 0)
        if waited != _WAIT_OBJECT_0:
            if waited == _WAIT_TIMEOUT:
                raise OSError("worker process remains active after AppContainer runner returned")
            raise _win_error("WaitForSingleObject(worker exit confirmation)")
    finally:
        _kernel32.CloseHandle(handle)


def _run_with_job_resource_limits(
    appcontainer: Any,
    *args: Any,
    timeout_seconds: float,
    evidence: dict[str, Any],
    **kwargs: Any,
) -> Any:
    kernel32 = appcontainer._kernel32
    original = kernel32.SetInformationJobObject
    extended_type = appcontainer._JOBOBJECT_EXTENDED_LIMIT_INFORMATION

    def set_limited_job(job: Any, information_class: int, information: Any, length: int) -> Any:
        if information_class == _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION:
            if length != ctypes.sizeof(extended_type):
                return original(job, information_class, information, length)
            limits = ctypes.cast(information, ctypes.POINTER(extended_type)).contents
            limits.BasicLimitInformation.LimitFlags |= (
                _JOB_OBJECT_LIMIT_PROCESS_TIME
                | _JOB_OBJECT_LIMIT_PROCESS_MEMORY
                | _JOB_OBJECT_LIMIT_JOB_MEMORY
            )
            limits.BasicLimitInformation.PerProcessUserTimeLimit = int(
                max(1.0, float(timeout_seconds)) * 10_000_000
            )
            limits.ProcessMemoryLimit = JOB_MEMORY_LIMIT_BYTES
            limits.JobMemoryLimit = JOB_MEMORY_LIMIT_BYTES
        result = original(job, information_class, information, length)
        if information_class == _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION:
            evidence["job_limits_state"] = "applied" if result else "rejected by SetInformationJobObject"
        return result

    kernel32.SetInformationJobObject = set_limited_job
    try:
        return appcontainer.run_appcontainer(*args, **kwargs)
    finally:
        kernel32.SetInformationJobObject = original


def _supervisor_error(code: str, detail: str, evidence: dict[str, Any]) -> dict[str, Any]:
    return {
        "state": "error",
        "error_code": code[:64],
        "detail": detail.replace("\x00", " ").replace("\r", " ").replace("\n", " ")[:200],
        "evidence": evidence,
    }


def _run_d5_supervisor(raw_request: bytes) -> dict[str, Any]:
    if os.name != "nt":
        return _supervisor_error("WINDOWS_APPCONTAINER_REQUIRED", "native AppContainer requires Windows", {})
    if not raw_request or len(raw_request) > MAX_SUPERVISOR_REQUEST_BYTES:
        return _supervisor_error("SUPERVISOR_REQUEST_INVALID", "supervisor input is empty or exceeds 2 MiB", {})
    evidence: dict[str, Any] = {
        "legacy_module": str((_THIS_FILE.parent / "providers" / "windows_appcontainer.py").resolve()),
        "job_process_memory_limit_bytes": JOB_MEMORY_LIMIT_BYTES,
        "job_total_memory_limit_bytes": JOB_MEMORY_LIMIT_BYTES,
        "job_process_time_limit_seconds": None,
        "job_limits_state": "not reached",
        "configured_inherited_handle_count": None,
        "capabilities": None,
        "termination_confirmed": None,
    }
    failure_code: str | None = None
    failure_detail = ""
    sandbox_root: Path | None = None
    scope_root: Path | None = None
    scope_created = False
    profile: Any = None
    appcontainer: Any = None
    old_scope_parent: Any = None
    scope_parent_changed = False
    pins: list[Any] = []
    profile_deleted = False
    scope_removed = False
    cleanup_permitted = True
    worker_response: bytes | None = None
    run_result: Any = None

    def fail(code: str, detail: str) -> None:
        nonlocal failure_code, failure_detail
        if failure_code is None:
            failure_code = code
            failure_detail = detail
            evidence["first_failure_boundary"] = code

    try:
        request = json.loads(
            raw_request.decode("utf-8"),
            object_pairs_hook=_unique_json_object,
            parse_constant=_reject_constant,
        )
        expected_keys = {"sandbox_root", "plugin_root", "envelope_b64", "timeout_seconds", "max_output_bytes"}
        if not isinstance(request, dict) or set(request) != expected_keys:
            raise ValueError("supervisor request fields are invalid")
        if (
            isinstance(request["timeout_seconds"], bool)
            or not isinstance(request["timeout_seconds"], (int, float))
            or not 0.1 <= float(request["timeout_seconds"]) <= 120.0
        ):
            raise ValueError("supervisor timeout is invalid")
        if type(request["max_output_bytes"]) is not int or not 1 <= request["max_output_bytes"] <= MAX_RESPONSE_BYTES:
            raise ValueError("supervisor output limit is invalid")
        try:
            envelope = base64.b64decode(request["envelope_b64"], validate=True)
        except (TypeError, ValueError) as exc:
            raise ValueError("supervisor envelope encoding is invalid") from exc
        if not envelope or len(envelope) > MAX_ENVELOPE_BYTES:
            raise ValueError("supervisor worker envelope is empty or exceeds 1 MiB")
        sandbox_root = _absolute_regular_directory(request["sandbox_root"], create=True)
        plugin_root = _absolute_regular_directory(request["plugin_root"], create=False)
        source_root = _THIS_FILE.parents[1]
        if not source_root.is_dir() or _is_reparse_point(source_root):
            raise ValueError("D5 source runtime root is missing or unsafe")

        sys.path.insert(0, str(source_root))
        from aq_next.data.plugin_manifest import verify_installed_package
        import aq_next.providers.windows_appcontainer as appcontainer_module

        appcontainer = appcontainer_module
        try:
            payload = json.loads(
                envelope.decode("utf-8"),
                object_pairs_hook=_unique_json_object,
                parse_constant=_reject_constant,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise ValueError("worker envelope is invalid JSON") from exc
        if not isinstance(payload, dict) or set(payload) != {"manifest", "request", "max_output_bytes"}:
            raise ValueError("worker envelope fields are invalid")
        manifest = verify_installed_package(plugin_root)
        declared = payload["manifest"]
        expected_manifest = {
            "entrypoint": manifest.entrypoint,
            "capabilities": list(manifest.capabilities),
            "files": manifest.files,
            "wheels": [item.wheel for item in manifest.dependencies],
        }
        if declared != expected_manifest:
            raise ValueError("installed plugin manifest differs from the manager-verified worker envelope")

        scope_root = sandbox_root / f"run-{uuid.uuid4().hex}"
        scope_root.mkdir(mode=0o700)
        scope_created = True
        python_root = scope_root / "python"
        plugin_stage = scope_root / "plugin"
        worker_stage = scope_root / "worker"
        temp_stage = scope_root / "tmp"
        for directory in (python_root, plugin_stage, worker_stage, temp_stage):
            directory.mkdir(mode=0o700)

        pins.append(_pin_directory(sandbox_root, write_dac=False))
        pins.append(_pin_directory(scope_root, write_dac=True))
        pins.extend(
            _pin_directory(directory, write_dac=True)
            for directory in (python_root, plugin_stage, worker_stage, temp_stage)
        )

        profile_name = "AstraQuant.Next.Test." + uuid.uuid4().hex
        with appcontainer._issued_profiles_lock:
            old_scope_parent = appcontainer._TEST_SCOPE_PARENT
            appcontainer._TEST_SCOPE_PARENT = sandbox_root
            scope_parent_changed = True
        profile = appcontainer.create_appcontainer_profile(profile_name, scope_root=scope_root)
        for handle, directory, access in zip(
            pins[1:],
            (scope_root, python_root, plugin_stage, worker_stage, temp_stage),
            ("READ_EXECUTE", "READ_EXECUTE", "READ_EXECUTE", "READ_EXECUTE", "MODIFY"),
        ):
            appcontainer._set_directory_dacl(handle, profile.sid, access)

        _stage_python_runtime(python_root)
        _stage_plugin_package(plugin_root, plugin_stage, manifest)
        worker_target = worker_stage / "plugin_worker.py"
        worker_bytes = [0]
        _copy_file(_WORKER_SOURCE, worker_target, worker_bytes)

        system_root = os.environ.get("SystemRoot") or os.environ.get("WINDIR")
        if not system_root:
            raise OSError("SystemRoot is unavailable for the AppContainer environment")
        system_drive = os.environ.get("SystemDrive") or Path(system_root).drive
        runtime_path = str(python_root)
        child_environment = {
            "SystemRoot": str(Path(system_root)),
            "SystemDrive": system_drive,
            "Path": f"{runtime_path};{Path(system_root) / 'System32'}",
            "TEMP": str(temp_stage),
            "TMP": str(temp_stage),
            "PYTHONNOUSERSITE": "1",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        time_limit = max(1, int(float(request["timeout_seconds"])))
        evidence["job_process_time_limit_seconds"] = time_limit
        evidence["scope_root"] = str(scope_root)
        evidence["scope_parent"] = str(sandbox_root)

        run_result = _run_with_job_resource_limits(
            appcontainer,
            profile,
            python_root / "python.exe",
            (str(worker_target), "--plugin-root", str(plugin_stage)),
            cwd=worker_stage,
            environment=child_environment,
            input_bytes=envelope,
            timeout_seconds=float(request["timeout_seconds"]),
            max_output_bytes=int(request["max_output_bytes"]),
            evidence=evidence,
        )
        if not run_result.termination_confirmed:
            cleanup_permitted = False
            raise appcontainer.AppContainerError(
                "APPCONTAINER_TERMINATION_UNCONFIRMED",
                "runner returned without confirmed process termination",
                termination_confirmed=False,
                process_id=run_result.process_id,
            )
        try:
            _process_is_stopped(run_result.process_id)
        except OSError as exc:
            cleanup_permitted = False
            raise appcontainer.AppContainerError(
                "APPCONTAINER_PROCESS_EXIT_CONFIRMATION_FAILED",
                str(exc),
                winerror=getattr(exc, "winerror", None),
                termination_confirmed=False,
                process_id=run_result.process_id,
            ) from exc
        evidence.update(
            {
                "process_id": run_result.process_id,
                "exit_code": run_result.exit_code,
                "timed_out": run_result.timed_out,
                "termination_confirmed": True,
                "capabilities": list(run_result.capabilities),
                "configured_inherited_handle_count": run_result.configured_inherited_handle_count,
                "staged_scope": str(scope_root),
            }
        )
        if run_result.capabilities != () or run_result.configured_inherited_handle_count != 3:
            raise ValueError("AppContainer runner returned unexpected token capabilities or inherited handle count")
        if run_result.exit_code not in {0, 2, 3}:
            stderr = run_result.stderr.decode("utf-8", errors="replace")[:120]
            raise ValueError(f"isolated worker exited {run_result.exit_code}: {stderr}")
        if run_result.timed_out:
            fail("APPCONTAINER_TIMEOUT", "worker exceeded its wall-time limit; job termination was confirmed")
        else:
            worker_response = run_result.stdout
            if not worker_response or len(worker_response) > int(request["max_output_bytes"]):
                raise ValueError("isolated worker response was empty or exceeded its output limit")
    except BaseException as exc:
        is_native_failure = (
            appcontainer is not None
            and isinstance(exc, getattr(appcontainer, "AppContainerError", ()))
        )
        if is_native_failure:
            native_code = getattr(exc, "code", "APPCONTAINER_FAILURE")
            native_detail = str(exc)
            winerror = getattr(exc, "winerror", None)
            if winerror is not None:
                native_detail += f"; Win32 error {winerror}"
            process_id = getattr(exc, "process_id", None)
            termination = getattr(exc, "termination_confirmed", None)
            if process_id is not None and termination is not True:
                cleanup_permitted = False
            fail(native_code, native_detail)
        else:
            code = "SUPERVISOR_STAGE_FAILED"
            if isinstance(exc, OSError) and getattr(exc, "winerror", None) is not None:
                code = "WINDOWS_PATH_OR_HANDLE_FAILED"
            fail(code, f"{type(exc).__name__}: {exc}")
    finally:
        if pins:
            scope_pins = pins[1:]
            pins = pins[:1]
            _close_pins(scope_pins)
        if profile is not None:
            if cleanup_permitted:
                try:
                    appcontainer.delete_appcontainer_profile(profile)
                    profile_deleted = True
                except BaseException as exc:
                    cleanup_permitted = False
                    if failure_code is None:
                        fail("APPCONTAINER_PROFILE_DELETE_FAILED", f"{type(exc).__name__}: {exc}")
                    else:
                        failure_detail = (failure_detail + "; profile deletion pending: " + str(exc))[:200]
            else:
                evidence["profile_cleanup"] = "preserved because worker termination is unconfirmed"
        if scope_created and scope_root is not None and cleanup_permitted and (profile is None or profile_deleted):
            try:
                _remove_exact_scope(sandbox_root, scope_root)
                scope_removed = True
            except BaseException as exc:
                cleanup_permitted = False
                if failure_code is None:
                    fail("SCOPE_CLEANUP_FAILED", f"{type(exc).__name__}: {exc}")
                else:
                    failure_detail = (failure_detail + "; scope cleanup pending: " + str(exc))[:200]
        if scope_parent_changed and appcontainer is not None:
            with appcontainer._issued_profiles_lock:
                appcontainer._TEST_SCOPE_PARENT = old_scope_parent
        _close_pins(pins)

    evidence.update(
        {
            "profile_created": profile is not None,
            "profile_deleted": profile_deleted,
            "scope_removed": scope_removed,
            "termination_confirmed": run_result.termination_confirmed if run_result is not None else None,
        }
    )
    if failure_code is not None:
        if not cleanup_permitted:
            failure_detail = (failure_detail + "; cleanup remains pending")[:200]
        return _supervisor_error(failure_code, failure_detail, evidence)
    if worker_response is None:
        return _supervisor_error("ISOLATED_WORKER_RESPONSE_MISSING", "isolated worker produced no response", evidence)
    return {
        "state": "ok",
        "response_b64": base64.b64encode(worker_response).decode("ascii"),
        "evidence": evidence,
    }


def _remove_exact_scope(sandbox_root: Path | None, scope_root: Path) -> None:
    if sandbox_root is None or not scope_root.is_absolute():
        raise ValueError("scope cleanup identity is missing")
    expected_parent = _absolute_regular_directory(sandbox_root, create=False)
    lexical_scope = Path(os.path.abspath(scope_root))
    if (
        lexical_scope.parent != expected_parent
        or not lexical_scope.name.startswith("run-")
        or len(lexical_scope.name) != 36
        or any(character not in "0123456789abcdef" for character in lexical_scope.name[4:])
        or _is_reparse_point(lexical_scope)
    ):
        raise ValueError("scope cleanup refused a path outside its unique run directory")
    resolved = lexical_scope.resolve(strict=True)
    if resolved != lexical_scope:
        raise ValueError("scope cleanup refused a changed path identity")
    _assert_plain_tree(lexical_scope)
    shutil.rmtree(lexical_scope)


def _supervisor_main() -> int:
    raw = sys.stdin.buffer.read(MAX_SUPERVISOR_REQUEST_BYTES + 1)
    try:
        result = _run_d5_supervisor(raw)
    except BaseException as exc:
        result = _supervisor_error("SUPERVISOR_UNHANDLED_FAILURE", f"{type(exc).__name__}: {exc}", {})
    encoded = _json_bytes(result)
    if len(encoded) > MAX_SUPERVISOR_RESPONSE_BYTES:
        encoded = _json_bytes(
            _supervisor_error("SUPERVISOR_OUTPUT_LIMIT", "supervisor response exceeded 128 KiB", {})
        )
    sys.stdout.buffer.write(encoded)
    sys.stdout.buffer.flush()
    return 0


if __name__ == "__main__" and sys.argv[1:] == ["--d5-supervisor"]:
    raise SystemExit(_supervisor_main())


