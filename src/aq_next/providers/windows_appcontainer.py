"""Bounded Windows AppContainer process launcher for isolated worker prototypes.

The trusted host creates the profile and grants access only to explicitly
scoped worker resources.  The child receives no capability SIDs and inherits
only its three anonymous-pipe handles.  This module does not grant loopback,
network, broker, ledger, model, or Paper readiness authority.
"""

from __future__ import annotations

from dataclasses import dataclass
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import re
import stat
import subprocess
import threading
import time
from typing import Mapping, Sequence


_PROFILE_NAME = re.compile(r"AstraQuant\.Next\.Test\.[0-9a-f]{16,32}\Z")
_TEST_SCOPE_PARENT = (
    Path(__file__).resolve().parents[3] / "build" / "appcontainer-tests"
).resolve()
_HRESULT_ALREADY_EXISTS = 0x800700B7
_HRESULT_NOT_FOUND = 0x80070490

_PROC_THREAD_ATTRIBUTE_HANDLE_LIST = 0x00020002
_PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES = 0x00020009
_EXTENDED_STARTUPINFO_PRESENT = 0x00080000
_CREATE_SUSPENDED = 0x00000004
_CREATE_UNICODE_ENVIRONMENT = 0x00000400
_CREATE_NO_WINDOW = 0x08000000
_STARTF_USESTDHANDLES = 0x00000100
_HANDLE_FLAG_INHERIT = 0x00000001
_WAIT_OBJECT_0 = 0x00000000
_WAIT_TIMEOUT = 0x00000102
_INFINITE = 0xFFFFFFFF
_STILL_ACTIVE = 259
_ERROR_BROKEN_PIPE = 109
_ERROR_NO_DATA = 232
_ERROR_INSUFFICIENT_BUFFER = 122
_JOB_OBJECT_EXTENDED_LIMIT_INFORMATION = 9
_JOB_OBJECT_LIMIT_ACTIVE_PROCESS = 0x00000008
_JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE = 0x00002000
_READ_CONTROL = 0x00020000
_WRITE_DAC = 0x00040000
_FILE_SHARE_READ = 0x00000001
_FILE_SHARE_WRITE = 0x00000002
_OPEN_EXISTING = 3
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
_FILE_ATTRIBUTE_REPARSE_POINT = 0x00000400
_FILE_ATTRIBUTE_TAG_INFO_CLASS = 9
_INVALID_HANDLE_VALUE = ctypes.c_void_p(-1).value
_SE_FILE_OBJECT = 1
_DACL_SECURITY_INFORMATION = 0x00000004
_GRANT_ACCESS = 1
_NO_MULTIPLE_TRUSTEE = 0
_TRUSTEE_IS_SID = 0
_TRUSTEE_IS_UNKNOWN = 0
_SUB_CONTAINERS_AND_OBJECTS_INHERIT = 0x3
_FILE_GENERIC_READ = 0x00120089
_FILE_GENERIC_WRITE = 0x00120116
_FILE_GENERIC_EXECUTE = 0x001200A0
_DELETE = 0x00010000

_issued_profiles: dict[int, "AppContainerProfile"] = {}
_issued_profiles_lock = threading.RLock()
_active_profile_ids: set[int] = set()
_poisoned_profile_ids: set[int] = set()


class AppContainerError(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str = "",
        *,
        winerror: int | None = None,
        termination_confirmed: bool | None = None,
        process_id: int | None = None,
    ):
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.winerror = winerror
        self.termination_confirmed = termination_confirmed
        self.process_id = process_id


@dataclass(frozen=True)
class AppContainerProfile:
    name: str
    sid: str
    created: bool
    scope_root: str
    capabilities: tuple[str, ...] = ()


@dataclass(frozen=True)
class AppContainerRunResult:
    profile_name: str
    appcontainer_sid: str
    process_id: int
    exit_code: int
    stdout: bytes
    stderr: bytes
    timed_out: bool
    termination_confirmed: bool
    capabilities: tuple[str, ...]
    configured_inherited_handle_count: int


if os.name == "nt":
    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _advapi32 = ctypes.WinDLL("advapi32", use_last_error=True)
    _userenv = ctypes.WinDLL("userenv", use_last_error=True)

    class _SECURITY_ATTRIBUTES(ctypes.Structure):
        _fields_ = (
            ("nLength", wintypes.DWORD),
            ("lpSecurityDescriptor", ctypes.c_void_p),
            ("bInheritHandle", wintypes.BOOL),
        )

    class _STARTUPINFOW(ctypes.Structure):
        _fields_ = (
            ("cb", wintypes.DWORD),
            ("lpReserved", wintypes.LPWSTR),
            ("lpDesktop", wintypes.LPWSTR),
            ("lpTitle", wintypes.LPWSTR),
            ("dwX", wintypes.DWORD),
            ("dwY", wintypes.DWORD),
            ("dwXSize", wintypes.DWORD),
            ("dwYSize", wintypes.DWORD),
            ("dwXCountChars", wintypes.DWORD),
            ("dwYCountChars", wintypes.DWORD),
            ("dwFillAttribute", wintypes.DWORD),
            ("dwFlags", wintypes.DWORD),
            ("wShowWindow", wintypes.WORD),
            ("cbReserved2", wintypes.WORD),
            ("lpReserved2", ctypes.POINTER(ctypes.c_byte)),
            ("hStdInput", wintypes.HANDLE),
            ("hStdOutput", wintypes.HANDLE),
            ("hStdError", wintypes.HANDLE),
        )

    class _STARTUPINFOEXW(ctypes.Structure):
        _fields_ = (("StartupInfo", _STARTUPINFOW), ("lpAttributeList", ctypes.c_void_p))

    class _PROCESS_INFORMATION(ctypes.Structure):
        _fields_ = (
            ("hProcess", wintypes.HANDLE),
            ("hThread", wintypes.HANDLE),
            ("dwProcessId", wintypes.DWORD),
            ("dwThreadId", wintypes.DWORD),
        )

    class _SID_AND_ATTRIBUTES(ctypes.Structure):
        _fields_ = (("Sid", ctypes.c_void_p), ("Attributes", wintypes.DWORD))

    class _SECURITY_CAPABILITIES(ctypes.Structure):
        _fields_ = (
            ("AppContainerSid", ctypes.c_void_p),
            ("Capabilities", ctypes.POINTER(_SID_AND_ATTRIBUTES)),
            ("CapabilityCount", wintypes.DWORD),
            ("Reserved", wintypes.DWORD),
        )

    class _JOBOBJECT_BASIC_LIMIT_INFORMATION(ctypes.Structure):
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

    class _IO_COUNTERS(ctypes.Structure):
        _fields_ = tuple(
            (name, ctypes.c_ulonglong)
            for name in (
                "ReadOperationCount", "WriteOperationCount", "OtherOperationCount",
                "ReadTransferCount", "WriteTransferCount", "OtherTransferCount",
            )
        )

    class _JOBOBJECT_EXTENDED_LIMIT_INFORMATION(ctypes.Structure):
        _fields_ = (
            ("BasicLimitInformation", _JOBOBJECT_BASIC_LIMIT_INFORMATION),
            ("IoInfo", _IO_COUNTERS),
            ("ProcessMemoryLimit", ctypes.c_size_t),
            ("JobMemoryLimit", ctypes.c_size_t),
            ("PeakProcessMemoryUsed", ctypes.c_size_t),
            ("PeakJobMemoryUsed", ctypes.c_size_t),
        )

    class _FILE_ATTRIBUTE_TAG_INFO(ctypes.Structure):
        _fields_ = (("FileAttributes", wintypes.DWORD), ("ReparseTag", wintypes.DWORD))

    class _TRUSTEE_W(ctypes.Structure):
        pass

    _TRUSTEE_W._fields_ = (
        ("pMultipleTrustee", ctypes.POINTER(_TRUSTEE_W)),
        ("MultipleTrusteeOperation", wintypes.DWORD),
        ("TrusteeForm", wintypes.DWORD),
        ("TrusteeType", wintypes.DWORD),
        ("ptstrName", ctypes.c_void_p),
    )

    class _EXPLICIT_ACCESS_W(ctypes.Structure):
        _fields_ = (
            ("grfAccessPermissions", wintypes.DWORD),
            ("grfAccessMode", wintypes.DWORD),
            ("grfInheritance", wintypes.DWORD),
            ("Trustee", _TRUSTEE_W),
        )

    _userenv.CreateAppContainerProfile.argtypes = (
        wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.LPCWSTR,
        ctypes.POINTER(_SID_AND_ATTRIBUTES), wintypes.DWORD,
        ctypes.POINTER(ctypes.c_void_p),
    )
    _userenv.CreateAppContainerProfile.restype = ctypes.c_long
    _userenv.DeriveAppContainerSidFromAppContainerName.argtypes = (
        wintypes.LPCWSTR, ctypes.POINTER(ctypes.c_void_p),
    )
    _userenv.DeriveAppContainerSidFromAppContainerName.restype = ctypes.c_long
    _userenv.DeleteAppContainerProfile.argtypes = (wintypes.LPCWSTR,)
    _userenv.DeleteAppContainerProfile.restype = ctypes.c_long
    _advapi32.ConvertSidToStringSidW.argtypes = (ctypes.c_void_p, ctypes.POINTER(wintypes.LPWSTR))
    _advapi32.ConvertSidToStringSidW.restype = wintypes.BOOL
    _advapi32.ConvertStringSidToSidW.argtypes = (
        wintypes.LPCWSTR, ctypes.POINTER(ctypes.c_void_p),
    )
    _advapi32.ConvertStringSidToSidW.restype = wintypes.BOOL
    _advapi32.GetSecurityInfo.argtypes = (
        wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
        ctypes.c_void_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p),
        ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p),
    )
    _advapi32.GetSecurityInfo.restype = wintypes.DWORD
    _advapi32.SetEntriesInAclW.argtypes = (
        wintypes.ULONG, ctypes.POINTER(_EXPLICIT_ACCESS_W), ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_void_p),
    )
    _advapi32.SetEntriesInAclW.restype = wintypes.DWORD
    _advapi32.SetSecurityInfo.argtypes = (
        wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD,
        ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p,
    )
    _advapi32.SetSecurityInfo.restype = wintypes.DWORD
    _advapi32.FreeSid.argtypes = (ctypes.c_void_p,)
    _advapi32.FreeSid.restype = ctypes.c_void_p
    _kernel32.LocalFree.argtypes = (ctypes.c_void_p,)
    _kernel32.LocalFree.restype = ctypes.c_void_p
    _kernel32.InitializeProcThreadAttributeList.argtypes = (
        ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, ctypes.POINTER(ctypes.c_size_t),
    )
    _kernel32.InitializeProcThreadAttributeList.restype = wintypes.BOOL
    _kernel32.UpdateProcThreadAttribute.argtypes = (
        ctypes.c_void_p, wintypes.DWORD, ctypes.c_size_t, ctypes.c_void_p,
        ctypes.c_size_t, ctypes.c_void_p, ctypes.c_void_p,
    )
    _kernel32.UpdateProcThreadAttribute.restype = wintypes.BOOL
    _kernel32.DeleteProcThreadAttributeList.argtypes = (ctypes.c_void_p,)
    _kernel32.CreatePipe.argtypes = (
        ctypes.POINTER(wintypes.HANDLE), ctypes.POINTER(wintypes.HANDLE),
        ctypes.POINTER(_SECURITY_ATTRIBUTES), wintypes.DWORD,
    )
    _kernel32.CreatePipe.restype = wintypes.BOOL
    _kernel32.SetHandleInformation.argtypes = (wintypes.HANDLE, wintypes.DWORD, wintypes.DWORD)
    _kernel32.SetHandleInformation.restype = wintypes.BOOL
    _kernel32.CreateProcessW.argtypes = (
        wintypes.LPCWSTR, wintypes.LPWSTR, ctypes.c_void_p, ctypes.c_void_p,
        wintypes.BOOL, wintypes.DWORD, ctypes.c_void_p, wintypes.LPCWSTR,
        ctypes.POINTER(_STARTUPINFOW), ctypes.POINTER(_PROCESS_INFORMATION),
    )
    _kernel32.CreateProcessW.restype = wintypes.BOOL
    _kernel32.CreateJobObjectW.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
    _kernel32.CreateJobObjectW.restype = wintypes.HANDLE
    _kernel32.SetInformationJobObject.argtypes = (
        wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
    )
    _kernel32.SetInformationJobObject.restype = wintypes.BOOL
    _kernel32.AssignProcessToJobObject.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
    _kernel32.AssignProcessToJobObject.restype = wintypes.BOOL
    _kernel32.ResumeThread.argtypes = (wintypes.HANDLE,)
    _kernel32.ResumeThread.restype = wintypes.DWORD
    _kernel32.TerminateJobObject.argtypes = (wintypes.HANDLE, wintypes.UINT)
    _kernel32.TerminateJobObject.restype = wintypes.BOOL
    _kernel32.TerminateProcess.argtypes = (wintypes.HANDLE, wintypes.UINT)
    _kernel32.TerminateProcess.restype = wintypes.BOOL
    _kernel32.WaitForSingleObject.argtypes = (wintypes.HANDLE, wintypes.DWORD)
    _kernel32.WaitForSingleObject.restype = wintypes.DWORD
    _kernel32.GetExitCodeProcess.argtypes = (wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD))
    _kernel32.GetExitCodeProcess.restype = wintypes.BOOL
    _kernel32.WriteFile.argtypes = (
        wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
    )
    _kernel32.WriteFile.restype = wintypes.BOOL
    _kernel32.CancelIoEx.argtypes = (wintypes.HANDLE, ctypes.c_void_p)
    _kernel32.CancelIoEx.restype = wintypes.BOOL
    _kernel32.PeekNamedPipe.argtypes = (
        wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD,
        ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
    )
    _kernel32.PeekNamedPipe.restype = wintypes.BOOL
    _kernel32.ReadFile.argtypes = (
        wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD,
        ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
    )
    _kernel32.ReadFile.restype = wintypes.BOOL
    _kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
    _kernel32.CloseHandle.restype = wintypes.BOOL
    _kernel32.CreateFileW.argtypes = (
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    )
    _kernel32.CreateFileW.restype = wintypes.HANDLE
    _kernel32.GetFileInformationByHandleEx.argtypes = (
        wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
    )
    _kernel32.GetFileInformationByHandleEx.restype = wintypes.BOOL


def _require_windows() -> None:
    if os.name != "nt":
        raise AppContainerError("WINDOWS_APPCONTAINER_REQUIRED")


def _profile_name(value: str) -> str:
    if type(value) is not str or _PROFILE_NAME.fullmatch(value) is None:
        raise AppContainerError("APPCONTAINER_PROFILE_NAME_INVALID")
    return value


def _is_reparse_point(path: Path) -> bool:
    attributes = getattr(os.lstat(path), "st_file_attributes", 0)
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _scope_root(value: Path) -> Path:
    if not isinstance(value, Path) or not value.is_absolute():
        raise AppContainerError("APPCONTAINER_SCOPE_INVALID")
    if not value.exists() or not value.is_dir() or _is_reparse_point(value):
        raise AppContainerError("APPCONTAINER_SCOPE_INVALID")
    resolved = value.resolve(strict=True)
    if (
        resolved.parent != _TEST_SCOPE_PARENT
        or re.fullmatch(r"run-[0-9a-f]{32}", resolved.name) is None
    ):
        raise AppContainerError("APPCONTAINER_SCOPE_INVALID")
    return resolved


def _hresult(value: int) -> int:
    return value & 0xFFFFFFFF


def _win_failure(code: str, api: str) -> AppContainerError:
    number = ctypes.get_last_error()
    return AppContainerError(code, f"{api} failed with Win32 error {number}", winerror=number)


def _sid_string(pointer: ctypes.c_void_p) -> str:
    raw = wintypes.LPWSTR()
    if not _advapi32.ConvertSidToStringSidW(pointer, ctypes.byref(raw)):
        raise _win_failure("APPCONTAINER_SID_CONVERSION_FAILED", "ConvertSidToStringSidW")
    try:
        return str(raw.value)
    finally:
        _kernel32.LocalFree(ctypes.cast(raw, ctypes.c_void_p))


def create_appcontainer_profile(name: str, *, scope_root: Path) -> AppContainerProfile:
    """Create one project-test AppContainer profile with zero capabilities."""
    _require_windows()
    normalized = _profile_name(name)
    normalized_scope = _scope_root(scope_root)
    sid = ctypes.c_void_p()
    hr = _hresult(_userenv.CreateAppContainerProfile(
        normalized,
        "AstraQuant controlled worker",
        "Project-scoped zero-capability research worker",
        None,
        0,
        ctypes.byref(sid),
    ))
    if hr == _HRESULT_ALREADY_EXISTS:
        if sid.value:
            _advapi32.FreeSid(sid)
        raise AppContainerError(
            "APPCONTAINER_PROFILE_ALREADY_EXISTS",
            "the prototype will not borrow or delete an existing profile",
        )
    if hr != 0 or not sid.value:
        if sid.value:
            _advapi32.FreeSid(sid)
        raise AppContainerError(
            "APPCONTAINER_PROFILE_CREATE_FAILED",
            f"Create/derive returned HRESULT 0x{hr:08X}",
        )
    try:
        try:
            profile = AppContainerProfile(
                normalized, _sid_string(sid), True, str(normalized_scope), ()
            )
            with _issued_profiles_lock:
                _issued_profiles[id(profile)] = profile
            return profile
        except BaseException:
            _userenv.DeleteAppContainerProfile(normalized)
            raise
    finally:
        if sid.value:
            _advapi32.FreeSid(sid)


def delete_appcontainer_profile(profile: AppContainerProfile) -> None:
    """Delete one profile created and issued by this process invocation."""
    _require_windows()
    with _issued_profiles_lock:
        _validate_profile(profile)
        if id(profile) in _poisoned_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_POISONED")
        if id(profile) in _active_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_ACTIVE")
        if not profile.created:
            raise AppContainerError("APPCONTAINER_PROFILE_NOT_OWNED")
        hr = _hresult(_userenv.DeleteAppContainerProfile(profile.name))
        if hr not in {0, _HRESULT_NOT_FOUND}:
            raise AppContainerError(
                "APPCONTAINER_PROFILE_DELETE_FAILED",
                f"DeleteAppContainerProfile returned HRESULT 0x{hr:08X}",
            )
        _issued_profiles.pop(id(profile), None)


def _derived_sid_string(name: str) -> str:
    pointer = _derive_sid_pointer(name)
    try:
        return _sid_string(pointer)
    finally:
        _advapi32.FreeSid(pointer)


def _validate_profile(profile: AppContainerProfile) -> Path:
    if type(profile) is not AppContainerProfile or profile.capabilities or not profile.created:
        raise AppContainerError("APPCONTAINER_PROFILE_INVALID")
    with _issued_profiles_lock:
        issued = _issued_profiles.get(id(profile))
    if issued is not profile:
        raise AppContainerError("APPCONTAINER_PROFILE_NOT_ISSUED")
    _profile_name(profile.name)
    scope = _scope_root(Path(profile.scope_root))
    if _derived_sid_string(profile.name) != profile.sid:
        raise AppContainerError("APPCONTAINER_PROFILE_SID_MISMATCH")
    return scope


def _validate_target_in_scope(profile: AppContainerProfile, path: Path) -> Path:
    root = _validate_profile(profile)
    if not isinstance(path, Path) or not path.is_absolute():
        raise AppContainerError("APPCONTAINER_PATH_TYPE_INVALID")
    lexical_target = Path(os.path.abspath(path))
    try:
        relative = lexical_target.relative_to(root)
    except ValueError as exc:
        raise AppContainerError("APPCONTAINER_PATH_OUTSIDE_SCOPE") from exc
    current = root
    for component in relative.parts:
        current = current / component
        if not current.exists() or _is_reparse_point(current):
            raise AppContainerError("APPCONTAINER_PATH_INVALID_OR_REPARSE")
    target = lexical_target.resolve(strict=True)
    try:
        target.relative_to(root)
    except ValueError as exc:
        raise AppContainerError("APPCONTAINER_PATH_OUTSIDE_SCOPE") from exc
    return target


def _set_directory_dacl(
    directory_handle: wintypes.HANDLE,
    sid_string: str,
    access: str,
) -> None:
    sid = ctypes.c_void_p()
    security_descriptor = ctypes.c_void_p()
    old_dacl = ctypes.c_void_p()
    new_dacl = ctypes.c_void_p()
    if not _advapi32.ConvertStringSidToSidW(sid_string, ctypes.byref(sid)):
        raise _win_failure(
            "APPCONTAINER_ACL_SID_CONVERSION_FAILED", "ConvertStringSidToSidW"
        )
    try:
        status = int(_advapi32.GetSecurityInfo(
            directory_handle,
            _SE_FILE_OBJECT,
            _DACL_SECURITY_INFORMATION,
            None,
            None,
            ctypes.byref(old_dacl),
            None,
            ctypes.byref(security_descriptor),
        ))
        if status != 0:
            raise AppContainerError(
                "APPCONTAINER_ACL_READ_FAILED",
                f"GetSecurityInfo returned Win32 error {status}",
                winerror=status,
            )
        permissions = _FILE_GENERIC_READ | _FILE_GENERIC_EXECUTE
        if access == "MODIFY":
            permissions |= _FILE_GENERIC_WRITE | _DELETE
        trustee = _TRUSTEE_W(
            None,
            _NO_MULTIPLE_TRUSTEE,
            _TRUSTEE_IS_SID,
            _TRUSTEE_IS_UNKNOWN,
            sid.value,
        )
        explicit = _EXPLICIT_ACCESS_W(
            permissions,
            _GRANT_ACCESS,
            _SUB_CONTAINERS_AND_OBJECTS_INHERIT,
            trustee,
        )
        status = int(_advapi32.SetEntriesInAclW(
            1, ctypes.byref(explicit), old_dacl, ctypes.byref(new_dacl)
        ))
        if status != 0:
            raise AppContainerError(
                "APPCONTAINER_ACL_BUILD_FAILED",
                f"SetEntriesInAclW returned Win32 error {status}",
                winerror=status,
            )
        status = int(_advapi32.SetSecurityInfo(
            directory_handle,
            _SE_FILE_OBJECT,
            _DACL_SECURITY_INFORMATION,
            None,
            None,
            new_dacl,
            None,
        ))
        if status != 0:
            raise AppContainerError(
                "APPCONTAINER_ACL_WRITE_FAILED",
                f"SetSecurityInfo returned Win32 error {status}",
                winerror=status,
            )
    finally:
        if new_dacl.value:
            _kernel32.LocalFree(new_dacl)
        if security_descriptor.value:
            _kernel32.LocalFree(security_descriptor)
        if sid.value:
            _kernel32.LocalFree(sid)


def grant_appcontainer_access(
    profile: AppContainerProfile,
    path: Path,
    *,
    access: str,
    scope_root: Path,
) -> None:
    """Grant access to one exact non-reparse path in the issued test scope."""
    _require_windows()
    with _issued_profiles_lock:
        issued_root = _validate_profile(profile)
        if id(profile) in _poisoned_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_POISONED")
        if id(profile) in _active_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_ACTIVE")
        if access not in {"READ_EXECUTE", "MODIFY"}:
            raise AppContainerError("APPCONTAINER_ACCESS_INVALID")
        if not isinstance(scope_root, Path):
            raise AppContainerError("APPCONTAINER_PATH_TYPE_INVALID")
        root = _scope_root(scope_root)
        if root != issued_root:
            raise AppContainerError("APPCONTAINER_SCOPE_MISMATCH")
        target = _validate_target_in_scope(profile, path)
        if not target.is_dir():
            raise AppContainerError("APPCONTAINER_ACL_DIRECTORY_REQUIRED")
        if any(target.iterdir()):
            raise AppContainerError("APPCONTAINER_ACL_DIRECTORY_NOT_EMPTY")
        lock_handle = wintypes.HANDLE(_kernel32.CreateFileW(
            str(target),
            _READ_CONTROL | _WRITE_DAC,
            _FILE_SHARE_READ | _FILE_SHARE_WRITE,
            None,
            _OPEN_EXISTING,
            _FILE_FLAG_BACKUP_SEMANTICS | _FILE_FLAG_OPEN_REPARSE_POINT,
            None,
        ))
        if not lock_handle.value or lock_handle.value == _INVALID_HANDLE_VALUE:
            raise _win_failure("APPCONTAINER_ACL_PATH_LOCK_FAILED", "CreateFileW")
        try:
            tag = _FILE_ATTRIBUTE_TAG_INFO()
            if not _kernel32.GetFileInformationByHandleEx(
                lock_handle,
                _FILE_ATTRIBUTE_TAG_INFO_CLASS,
                ctypes.byref(tag),
                ctypes.sizeof(tag),
            ):
                raise _win_failure(
                    "APPCONTAINER_ACL_PATH_INSPECT_FAILED", "GetFileInformationByHandleEx"
                )
            if tag.FileAttributes & _FILE_ATTRIBUTE_REPARSE_POINT:
                raise AppContainerError("APPCONTAINER_PATH_INVALID_OR_REPARSE")
            _set_directory_dacl(lock_handle, profile.sid, access)
        finally:
            _close(lock_handle)


def _derive_sid_pointer(name: str) -> ctypes.c_void_p:
    sid = ctypes.c_void_p()
    hr = _hresult(_userenv.DeriveAppContainerSidFromAppContainerName(name, ctypes.byref(sid)))
    if hr != 0 or not sid.value:
        raise AppContainerError(
            "APPCONTAINER_SID_DERIVE_FAILED",
            f"DeriveAppContainerSidFromAppContainerName returned HRESULT 0x{hr:08X}",
        )
    return sid


def _pipe() -> tuple[wintypes.HANDLE, wintypes.HANDLE]:
    security = _SECURITY_ATTRIBUTES(ctypes.sizeof(_SECURITY_ATTRIBUTES), None, True)
    read_handle, write_handle = wintypes.HANDLE(), wintypes.HANDLE()
    if not _kernel32.CreatePipe(
        ctypes.byref(read_handle), ctypes.byref(write_handle), ctypes.byref(security), 0
    ):
        raise _win_failure("APPCONTAINER_PIPE_CREATE_FAILED", "CreatePipe")
    return read_handle, write_handle


def _clear_inherit(handle: wintypes.HANDLE) -> None:
    if not _kernel32.SetHandleInformation(handle, _HANDLE_FLAG_INHERIT, 0):
        raise _win_failure("APPCONTAINER_HANDLE_CONFIGURATION_FAILED", "SetHandleInformation")


def _close(handle: wintypes.HANDLE | None) -> None:
    if handle is not None and handle.value:
        _kernel32.CloseHandle(handle)
        handle.value = None


def _environment_block(environment: Mapping[str, str], cwd: Path) -> ctypes.Array:
    if not isinstance(environment, Mapping) or not environment:
        raise AppContainerError("APPCONTAINER_ENVIRONMENT_REQUIRED")
    supplied = dict(environment)
    if cwd.drive:
        supplied["=" + cwd.drive] = str(cwd)
    entries = []
    for key, value in sorted(supplied.items(), key=lambda item: item[0].casefold()):
        drive_binding = type(key) is str and re.fullmatch(r"=[A-Za-z]:", key) is not None
        if (
            type(key) is not str or not key or ("=" in key and not drive_binding) or "\0" in key
            or type(value) is not str or "\0" in value
        ):
            raise AppContainerError("APPCONTAINER_ENVIRONMENT_INVALID")
        entries.append(f"{key}={value}")
    return ctypes.create_unicode_buffer("\0".join(entries) + "\0\0")


def _write_all(handle: wintypes.HANDLE, payload: bytes) -> None:
    offset = 0
    while offset < len(payload):
        chunk = ctypes.create_string_buffer(payload[offset:])
        written = wintypes.DWORD()
        if not _kernel32.WriteFile(
            handle, chunk, len(payload) - offset, ctypes.byref(written), None
        ):
            raise _win_failure("APPCONTAINER_PIPE_WRITE_FAILED", "WriteFile")
        if written.value == 0:
            raise AppContainerError("APPCONTAINER_PIPE_WRITE_FAILED", "zero-byte write")
        offset += written.value


def _drain(handle: wintypes.HANDLE, output: bytearray, maximum: int) -> bool:
    available = wintypes.DWORD()
    if not _kernel32.PeekNamedPipe(handle, None, 0, None, ctypes.byref(available), None):
        error = ctypes.get_last_error()
        if error in {_ERROR_BROKEN_PIPE, _ERROR_NO_DATA}:
            return False
        raise _win_failure("APPCONTAINER_PIPE_READ_FAILED", "PeekNamedPipe")
    if available.value == 0:
        return True
    size = min(available.value, 4096)
    buffer = ctypes.create_string_buffer(size)
    read = wintypes.DWORD()
    if not _kernel32.ReadFile(handle, buffer, size, ctypes.byref(read), None):
        error = ctypes.get_last_error()
        if error in {_ERROR_BROKEN_PIPE, _ERROR_NO_DATA}:
            return False
        raise _win_failure("APPCONTAINER_PIPE_READ_FAILED", "ReadFile")
    output.extend(buffer.raw[:read.value])
    if len(output) > maximum:
        raise AppContainerError("APPCONTAINER_OUTPUT_LIMIT_EXCEEDED")
    return True


def run_appcontainer(
    profile: AppContainerProfile,
    executable: Path,
    arguments: Sequence[str],
    *,
    cwd: Path,
    environment: Mapping[str, str],
    input_bytes: bytes,
    timeout_seconds: float = 10.0,
    max_output_bytes: int = 64 * 1024,
) -> AppContainerRunResult:
    """Run one suspended, job-fenced, zero-capability AppContainer child."""
    _require_windows()
    _validate_profile(profile)
    if not isinstance(executable, Path) or not executable.is_absolute() or not executable.is_file():
        raise AppContainerError("APPCONTAINER_EXECUTABLE_INVALID")
    if not isinstance(cwd, Path) or not cwd.is_absolute() or not cwd.is_dir():
        raise AppContainerError("APPCONTAINER_CWD_INVALID")
    if (
        isinstance(arguments, (str, bytes))
        or not isinstance(arguments, Sequence)
        or any(type(item) is not str or "\0" in item for item in arguments)
    ):
        raise AppContainerError("APPCONTAINER_ARGUMENTS_INVALID")
    if type(input_bytes) is not bytes or len(input_bytes) > 1024 * 1024:
        raise AppContainerError("APPCONTAINER_INPUT_INVALID")
    if not isinstance(timeout_seconds, (int, float)) or not 0 < timeout_seconds <= 300:
        raise AppContainerError("APPCONTAINER_TIMEOUT_INVALID")
    if type(max_output_bytes) is not int or not 1 <= max_output_bytes <= 1024 * 1024:
        raise AppContainerError("APPCONTAINER_OUTPUT_LIMIT_INVALID")

    deadline = time.monotonic() + float(timeout_seconds)
    _issued_profiles_lock.acquire()
    try:
        _validate_profile(profile)
        if id(profile) in _poisoned_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_POISONED")
        if id(profile) in _active_profile_ids:
            raise AppContainerError("APPCONTAINER_PROFILE_ACTIVE")
        executable = _validate_target_in_scope(profile, executable)
        cwd = _validate_target_in_scope(profile, cwd)
        _active_profile_ids.add(id(profile))
    except BaseException:
        _issued_profiles_lock.release()
        raise

    sid = None
    stdin_read = stdin_write = stdout_read = stdout_write = None
    stderr_read = stderr_write = process = thread = job = None
    attribute_buffer = None
    attribute_list = None
    process_info = _PROCESS_INFORMATION()
    assigned_to_job = False
    writer = None
    writer_failure: list[BaseException] = []
    profile_release_safe = False
    try:
        sid = _derive_sid_pointer(profile.name)
        stdin_read, stdin_write = _pipe()
        stdout_read, stdout_write = _pipe()
        stderr_read, stderr_write = _pipe()
        for parent_handle in (stdin_write, stdout_read, stderr_read):
            _clear_inherit(parent_handle)

        attribute_size = ctypes.c_size_t()
        ctypes.set_last_error(0)
        initialized = _kernel32.InitializeProcThreadAttributeList(
            None, 2, 0, ctypes.byref(attribute_size)
        )
        if initialized or ctypes.get_last_error() != _ERROR_INSUFFICIENT_BUFFER:
            raise _win_failure(
                "APPCONTAINER_ATTRIBUTE_LIST_SIZE_FAILED",
                "InitializeProcThreadAttributeList",
            )
        attribute_buffer = ctypes.create_string_buffer(attribute_size.value)
        attribute_list = ctypes.cast(attribute_buffer, ctypes.c_void_p)
        if not _kernel32.InitializeProcThreadAttributeList(
            attribute_list, 2, 0, ctypes.byref(attribute_size)
        ):
            raise _win_failure(
                "APPCONTAINER_ATTRIBUTE_LIST_CREATE_FAILED",
                "InitializeProcThreadAttributeList",
            )
        inherited = (wintypes.HANDLE * 3)(stdin_read, stdout_write, stderr_write)
        if not _kernel32.UpdateProcThreadAttribute(
            attribute_list,
            0,
            _PROC_THREAD_ATTRIBUTE_HANDLE_LIST,
            ctypes.cast(inherited, ctypes.c_void_p),
            ctypes.sizeof(inherited),
            None,
            None,
        ):
            raise _win_failure(
                "APPCONTAINER_HANDLE_LIST_FAILED", "UpdateProcThreadAttribute(handle list)"
            )
        capabilities = _SECURITY_CAPABILITIES(sid, None, 0, 0)
        if not _kernel32.UpdateProcThreadAttribute(
            attribute_list,
            0,
            _PROC_THREAD_ATTRIBUTE_SECURITY_CAPABILITIES,
            ctypes.cast(ctypes.byref(capabilities), ctypes.c_void_p),
            ctypes.sizeof(capabilities),
            None,
            None,
        ):
            raise _win_failure(
                "APPCONTAINER_SECURITY_CAPABILITIES_FAILED",
                "UpdateProcThreadAttribute(security capabilities)",
            )

        startup = _STARTUPINFOEXW()
        startup.StartupInfo.cb = ctypes.sizeof(_STARTUPINFOEXW)
        startup.StartupInfo.dwFlags = _STARTF_USESTDHANDLES
        startup.StartupInfo.hStdInput = stdin_read
        startup.StartupInfo.hStdOutput = stdout_write
        startup.StartupInfo.hStdError = stderr_write
        startup.lpAttributeList = attribute_list
        command = subprocess.list2cmdline([str(executable), *arguments])
        command_buffer = ctypes.create_unicode_buffer(command)
        environment_buffer = _environment_block(environment, cwd)

        raw_job = _kernel32.CreateJobObjectW(None, None)
        if not raw_job:
            raise _win_failure("APPCONTAINER_JOB_CREATE_FAILED", "CreateJobObjectW")
        job = wintypes.HANDLE(raw_job)
        limits = _JOBOBJECT_EXTENDED_LIMIT_INFORMATION()
        limits.BasicLimitInformation.LimitFlags = (
            _JOB_OBJECT_LIMIT_ACTIVE_PROCESS | _JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        )
        limits.BasicLimitInformation.ActiveProcessLimit = 1
        if not _kernel32.SetInformationJobObject(
            job,
            _JOB_OBJECT_EXTENDED_LIMIT_INFORMATION,
            ctypes.byref(limits),
            ctypes.sizeof(limits),
        ):
            raise _win_failure("APPCONTAINER_JOB_LIMIT_FAILED", "SetInformationJobObject")

        created_process = _kernel32.CreateProcessW(
            str(executable),
            command_buffer,
            None,
            None,
            True,
            (
                _EXTENDED_STARTUPINFO_PRESENT | _CREATE_SUSPENDED
                | _CREATE_UNICODE_ENVIRONMENT | _CREATE_NO_WINDOW
            ),
            ctypes.cast(environment_buffer, ctypes.c_void_p),
            str(cwd),
            ctypes.byref(startup.StartupInfo),
            ctypes.byref(process_info),
        )
        if process_info.hProcess:
            process = wintypes.HANDLE(process_info.hProcess)
        if process_info.hThread:
            thread = wintypes.HANDLE(process_info.hThread)
        if not created_process:
            raise _win_failure("APPCONTAINER_PROCESS_CREATE_FAILED", "CreateProcessW")
        if not _kernel32.AssignProcessToJobObject(job, process):
            raise _win_failure("APPCONTAINER_JOB_ASSIGN_FAILED", "AssignProcessToJobObject")
        assigned_to_job = True
        if _kernel32.ResumeThread(thread) == 0xFFFFFFFF:
            raise _win_failure("APPCONTAINER_PROCESS_RESUME_FAILED", "ResumeThread")
        _close(thread)
        thread = None
        _close(stdin_read)
        _close(stdout_write)
        _close(stderr_write)

        def write_input() -> None:
            try:
                if input_bytes:
                    _write_all(stdin_write, input_bytes)
            except BaseException as exc:
                writer_failure.append(exc)
            finally:
                _close(stdin_write)

        writer = threading.Thread(target=write_input, name="aq-appcontainer-stdin", daemon=True)
        writer.start()

        stdout, stderr = bytearray(), bytearray()
        timed_out = False
        while True:
            _drain(stdout_read, stdout, max_output_bytes)
            _drain(stderr_read, stderr, max_output_bytes)
            waited = _kernel32.WaitForSingleObject(process, 20)
            if waited == _WAIT_OBJECT_0:
                break
            if waited != _WAIT_TIMEOUT:
                raise _win_failure("APPCONTAINER_PROCESS_WAIT_FAILED", "WaitForSingleObject")
            if time.monotonic() >= deadline:
                timed_out = True
                if not _kernel32.TerminateJobObject(job, 124):
                    raise _win_failure("APPCONTAINER_TERMINATE_FAILED", "TerminateJobObject")
                break
        termination_confirmed = (
            _kernel32.WaitForSingleObject(process, 5000) == _WAIT_OBJECT_0
        )
        if not termination_confirmed:
            raise AppContainerError("APPCONTAINER_TERMINATION_UNCONFIRMED")
        writer.join(timeout=2)
        if writer.is_alive():
            _kernel32.CancelIoEx(stdin_write, None)
            writer.join(timeout=2)
        if writer.is_alive():
            raise AppContainerError("APPCONTAINER_PIPE_WRITE_UNCONFIRMED")
        if writer_failure and not timed_out:
            raise writer_failure[0]
        open_stdout = open_stderr = True
        drain_deadline = max(deadline, time.monotonic() + 0.1)
        while open_stdout or open_stderr:
            before = len(stdout) + len(stderr)
            if open_stdout:
                open_stdout = _drain(stdout_read, stdout, max_output_bytes)
            if open_stderr:
                open_stderr = _drain(stderr_read, stderr, max_output_bytes)
            if not open_stdout and not open_stderr:
                break
            if time.monotonic() >= drain_deadline:
                raise AppContainerError("APPCONTAINER_PIPE_DRAIN_TIMEOUT")
            if len(stdout) + len(stderr) == before:
                time.sleep(0.001)
        exit_code = wintypes.DWORD(_STILL_ACTIVE)
        if not _kernel32.GetExitCodeProcess(process, ctypes.byref(exit_code)):
            raise _win_failure("APPCONTAINER_EXIT_CODE_FAILED", "GetExitCodeProcess")
        if exit_code.value == _STILL_ACTIVE:
            raise AppContainerError("APPCONTAINER_TERMINATION_UNCONFIRMED")
        profile_release_safe = True
        return AppContainerRunResult(
            profile_name=profile.name,
            appcontainer_sid=profile.sid,
            process_id=process_info.dwProcessId,
            exit_code=exit_code.value,
            stdout=bytes(stdout),
            stderr=bytes(stderr),
            timed_out=timed_out,
            termination_confirmed=True,
            capabilities=(),
            configured_inherited_handle_count=3,
        )
    except BaseException as failure:
        termination_confirmed = None
        cleanup_failure = None
        if process is not None and process.value:
            if assigned_to_job:
                _kernel32.TerminateJobObject(job, 125)
            else:
                _kernel32.TerminateProcess(process, 125)
            termination_confirmed = (
                _kernel32.WaitForSingleObject(process, 5000) == _WAIT_OBJECT_0
            )
            if not termination_confirmed:
                cleanup_failure = AppContainerError(
                    "APPCONTAINER_CLEANUP_TERMINATION_UNCONFIRMED",
                    f"after {type(failure).__name__}",
                    termination_confirmed=False,
                    process_id=process_info.dwProcessId or None,
                )
        profile_release_safe = process is None or termination_confirmed is True
        if isinstance(failure, AppContainerError):
            failure.termination_confirmed = termination_confirmed
            failure.process_id = process_info.dwProcessId or None
        if writer is not None and writer.is_alive():
            _kernel32.CancelIoEx(stdin_write, None)
            writer.join(timeout=2)
        if cleanup_failure is not None:
            raise cleanup_failure from failure
        raise
    finally:
        if attribute_list is not None:
            _kernel32.DeleteProcThreadAttributeList(attribute_list)
        for handle in (
            stdin_read, stdin_write, stdout_read, stdout_write,
            stderr_read, stderr_write, thread, process, job,
        ):
            _close(handle)
        if sid is not None and sid.value:
            _advapi32.FreeSid(sid)
        _active_profile_ids.discard(id(profile))
        if not profile_release_safe:
            _poisoned_profile_ids.add(id(profile))
        _issued_profiles_lock.release()


__all__ = [
    "AppContainerError",
    "AppContainerProfile",
    "AppContainerRunResult",
    "create_appcontainer_profile",
    "delete_appcontainer_profile",
    "grant_appcontainer_access",
    "run_appcontainer",
]
