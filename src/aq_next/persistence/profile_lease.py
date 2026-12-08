"""Process-lifetime exclusion for one local AstraQuant profile.

The lock file is persistent metadata.  Ownership comes only from the live OS
file lock; no PID, timestamp, timeout, or lock-file deletion grants authority.
This is cooperative process exclusion, not an OS sandbox against a principal
that can replace directory entries while the application is running.
"""

from __future__ import annotations

import errno
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import stat
import threading
import time
import uuid
import weakref
from contextlib import contextmanager
from dataclasses import dataclass
from functools import wraps
from typing import TYPE_CHECKING, Callable, Literal

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)

if TYPE_CHECKING:
    from aq_next.providers.budgeted import BudgetStore


LOCK_FILE_NAME = ".aq-next-profile.lock"
CHILD_FAMILY_FILE_NAME = ".aqn-profile-child-family.json"
PROFILE_RETIREMENT_FILE_NAME = ".aqn-profile-retired.json"
_MAGIC = b"ASTRAQUANT_NEXT_PROFILE_LEASE_V1\n"
_CHILD_FAMILY_SCHEMA = "AQN-PROFILE-CHILD-FAMILY/1"
_PROFILE_RETIREMENT_SCHEMA = "AQN-PROFILE-ROOT-RETIREMENT/1"
_PROFILE_STORE_NAMESPACE_SCHEMA = "AQN-PROFILE-STORE-NAMESPACE/1"
_SAFE_CHILD_COMPONENT = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
_MAX_CONTROL_BYTES = 4096
_WINDOWS_FILE_STANDARD_INFO = 1
_WINDOWS_FILE_ATTRIBUTE_TAG_INFO = 9
_WINDOWS_FILE_ID_INFO = 18
_WINDOWS_FILE_ATTRIBUTE_REPARSE_POINT = 0x00000400
_LIVE_LEASES_LOCK = threading.RLock()
_LIVE_LEASES: dict[str, weakref.WeakSet] = {}


class ProfileLeaseError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


def _budget_store_class():
    """Load the exact BudgetStore type only when an owner is requested."""
    try:
        from aq_next.providers.budgeted import BudgetStore
    except Exception as exc:
        raise ProfileLeaseError(
            "PROFILE_BUDGET_OWNER_TYPE_UNAVAILABLE",
            "the original BudgetStore type could not be loaded",
        ) from exc
    return BudgetStore


def _budget_store_class_for_instance(store: object) -> type | None:
    """Return the exact original BudgetStore class for it or one of its subclasses."""
    store_type = type(store)
    try:
        mro = type.__getattribute__(store_type, "__mro__")
        has_original_marker = any(
            type.__getattribute__(base, "__module__") == "aq_next.providers.budgeted"
            and type.__getattribute__(base, "__name__") == "BudgetStore"
            for base in mro
        )
    except (AttributeError, TypeError):
        return None
    if not has_original_marker:
        return None

    budget_store_type = _budget_store_class()
    return budget_store_type if any(base is budget_store_type for base in mro) else None


@dataclass(frozen=True, slots=True)
class ProfileLeaseLifecycleObservation:
    schema: Literal["AQN-PAPER-PROFILE-LEASE-LIFECYCLE/1"]
    lease_instance_nonce: str
    lifecycle_generation: int
    state: Literal["ACTIVE", "CLOSING", "CLOSED", "RELEASE_UNCERTAIN", "FORK_INVALID"]
    profile_root: str
    _issuer: object
    _owner_seal: object


@dataclass(frozen=True, slots=True)
class CloseAttempt:
    state: str
    close_id: str
    generation: int | None
    ticket: "CloseTicket | None"
    active_operations: int
    active_commits: int
    reason_code: str | None


@dataclass(frozen=True, slots=True)
class _WindowsPathEntry:
    name: str
    identity: tuple[int, bytes]
    is_directory: bool
    link_count: int

    def same_entry(self, other: "_WindowsPathEntry | None") -> bool:
        """Is ``other`` the same filesystem entry, ignoring the name's case?

        Windows resolves paths case-insensitively, so the same directory can be
        opened under two spellings and still be one entry.  Identity (volume and
        128-bit file ID), directory-ness and hard-link count are the
        security-relevant facts and stay exact; only the spelling is relaxed.
        """
        if other is None:
            return False
        return (
            self.identity == other.identity
            and self.is_directory == other.is_directory
            and self.link_count == other.link_count
            and self.name.casefold() == other.name.casefold()
        )


@dataclass(slots=True)
class _WindowsStoreNamespaceBinding:
    schema: str
    lease_nonce: object
    owner_pid: int
    namespace_identity: tuple[int, bytes]
    relative_parts: tuple[str, ...]
    canonical_path: Path
    entries: tuple[_WindowsPathEntry | None, ...]


_CLOSE_TICKET_FACTORY_KEY = object()


class CloseTicket:
    """Opaque in-process capability for one bounded close generation."""

    __slots__ = (
        "_lease_ref",
        "_lease_nonce",
        "_owner_pid",
        "_close_id",
        "_generation",
    )

    def __init__(
        self,
        factory_key: object,
        lease: "ProfileLease",
        owner_pid: int,
        close_id: str,
        generation: int,
    ):
        if factory_key is not _CLOSE_TICKET_FACTORY_KEY:
            raise TypeError("close tickets are issued by ProfileLease")
        object.__setattr__(self, "_lease_ref", weakref.ref(lease))
        object.__setattr__(self, "_lease_nonce", lease._close_lease_nonce)
        object.__setattr__(self, "_owner_pid", owner_pid)
        object.__setattr__(self, "_close_id", close_id)
        object.__setattr__(self, "_generation", generation)

    def __setattr__(self, _name, _value):
        raise AttributeError("close tickets are immutable")

    def __repr__(self) -> str:
        return "<CloseTicket>"

    def __copy__(self):
        raise TypeError("close tickets cannot be copied")

    def __deepcopy__(self, _memo):
        raise TypeError("close tickets cannot be copied")

    def __reduce__(self):
        raise TypeError("close tickets cannot be serialized")

    def __reduce_ex__(self, _protocol):
        raise TypeError("close tickets cannot be serialized")


class _ProfileSnapshotCut:
    """Opaque capability yielded only while one lease is frozen for a cut."""

    __slots__ = (
        "_lease_nonce",
        "_fd",
        "_lease_file_identity",
        "_namespace_handle",
        "_namespace_identity",
        "_root_identity",
        "_resolved_root",
        "_profile_root",
        "_lock_path",
        "generation",
        "owner_thread_id",
    )

    def __init__(self, lease: "ProfileLease", generation: int, owner_thread_id: int):
        object.__setattr__(self, "_lease_nonce", lease._snapshot_lease_nonce)
        object.__setattr__(self, "_fd", lease._fd)
        object.__setattr__(self, "_lease_file_identity", lease._lease_file_identity)
        object.__setattr__(self, "_namespace_handle", lease._namespace_handle)
        object.__setattr__(self, "_namespace_identity", lease._namespace_identity)
        object.__setattr__(self, "_root_identity", lease._root_identity)
        object.__setattr__(self, "_resolved_root", lease._resolved_root)
        object.__setattr__(self, "_profile_root", lease.profile_root)
        object.__setattr__(self, "_lock_path", lease.lock_path)
        object.__setattr__(self, "generation", generation)
        object.__setattr__(self, "owner_thread_id", owner_thread_id)

    def __setattr__(self, _name, _value):
        raise AttributeError("snapshot cut tokens are immutable")


def _lock(fd: int) -> None:
    try:
        os.lseek(fd, 0, os.SEEK_SET)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(fd, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in {errno.EACCES, errno.EAGAIN, errno.EDEADLK}:
            raise ProfileLeaseError("PROFILE_IN_USE", "profile is owned by another process") from exc
        raise ProfileLeaseError("PROFILE_LEASE_FAILED", "operating-system lock failed") from exc


def _unlock(fd: int) -> None:
    os.lseek(fd, 0, os.SEEK_SET)
    if os.name == "nt":
        import msvcrt

        msvcrt.locking(fd, msvcrt.LK_UNLCK, 1)
    else:
        import fcntl

        fcntl.flock(fd, fcntl.LOCK_UN)


def _same_file(fd: int, path_stat: os.stat_result) -> bool:
    opened = os.fstat(fd)
    return (opened.st_dev, opened.st_ino) == (path_stat.st_dev, path_stat.st_ino)


def _identity(value: os.stat_result) -> tuple[int, int]:
    return value.st_dev, value.st_ino


def _resolved_key(path: Path) -> str:
    return os.path.normcase(str(path.resolve(strict=True)))


class _WindowsBindings:
    """Process-lifetime ABI declarations, never file handles or file facts.

    ctypes caches POINTER(T) by type identity. Defining T on every relative
    open permanently retained three new structure/pointer types per call.
    Keep types and their function signatures together and publish only after
    initialization; call buffers and every OS identity read remain local.
    """

    def __init__(self):
        import ctypes
        from ctypes import wintypes

        class FileId128(ctypes.Structure):
            _fields_ = (("Identifier", ctypes.c_ubyte * 16),)

        class FileIdInfo(ctypes.Structure):
            _fields_ = (("VolumeSerialNumber", ctypes.c_ulonglong), ("FileId", FileId128))

        class FileAttributeTagInfo(ctypes.Structure):
            _fields_ = (("FileAttributes", wintypes.DWORD), ("ReparseTag", wintypes.DWORD))

        class FileStandardInfo(ctypes.Structure):
            _fields_ = (
                ("AllocationSize", ctypes.c_longlong), ("EndOfFile", ctypes.c_longlong),
                ("NumberOfLinks", wintypes.DWORD), ("DeletePending", ctypes.c_ubyte),
                ("Directory", ctypes.c_ubyte),
            )

        class UnicodeString(ctypes.Structure):
            _fields_ = (("Length", wintypes.USHORT), ("MaximumLength", wintypes.USHORT),
                        ("Buffer", wintypes.LPWSTR))

        class ObjectAttributes(ctypes.Structure):
            _fields_ = (
                ("Length", wintypes.ULONG), ("RootDirectory", wintypes.HANDLE),
                ("ObjectName", ctypes.POINTER(UnicodeString)), ("Attributes", wintypes.ULONG),
                ("SecurityDescriptor", ctypes.c_void_p), ("SecurityQualityOfService", ctypes.c_void_p),
            )

        class IoStatusValue(ctypes.Union):
            _fields_ = (("Status", wintypes.LONG), ("Pointer", ctypes.c_void_p))

        class IoStatusBlock(ctypes.Structure):
            _anonymous_ = ("value",)
            _fields_ = (("value", IoStatusValue), ("Information", ctypes.c_size_t))

        class FileLinkInfo(ctypes.Structure):
            _fields_ = (
                ("ReplaceIfExists", wintypes.BOOLEAN), ("RootDirectory", wintypes.HANDLE),
                ("FileNameLength", wintypes.DWORD), ("FileName", wintypes.WCHAR * 1),
            )

        class FileRenameInfo(ctypes.Structure):
            _fields_ = FileLinkInfo._fields_

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.CreateFileW.argtypes = (
            wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, ctypes.c_void_p,
            wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
        )
        kernel32.CreateFileW.restype = wintypes.HANDLE
        kernel32.GetFinalPathNameByHandleW.argtypes = (
            wintypes.HANDLE, wintypes.LPWSTR, wintypes.DWORD, wintypes.DWORD,
        )
        kernel32.GetFinalPathNameByHandleW.restype = wintypes.DWORD
        kernel32.GetFileInformationByHandleEx.argtypes = (
            wintypes.HANDLE, ctypes.c_int, ctypes.c_void_p, wintypes.DWORD,
        )
        kernel32.GetFileInformationByHandleEx.restype = wintypes.BOOL
        kernel32.CloseHandle.argtypes = (wintypes.HANDLE,)
        kernel32.CloseHandle.restype = wintypes.BOOL
        kernel32.ReplaceFileW.argtypes = (
            wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.LPCWSTR,
            wintypes.DWORD, ctypes.c_void_p, ctypes.c_void_p,
        )
        kernel32.ReplaceFileW.restype = wintypes.BOOL
        kernel32.WriteFile.argtypes = (
            wintypes.HANDLE, ctypes.c_void_p, wintypes.DWORD,
            ctypes.POINTER(wintypes.DWORD), ctypes.c_void_p,
        )
        kernel32.WriteFile.restype = wintypes.BOOL
        kernel32.FlushFileBuffers.argtypes = (wintypes.HANDLE,)
        kernel32.FlushFileBuffers.restype = wintypes.BOOL

        ntdll = ctypes.WinDLL("ntdll", use_last_error=True)
        ntdll.NtCreateFile.argtypes = (
            ctypes.POINTER(wintypes.HANDLE), wintypes.DWORD,
            ctypes.POINTER(ObjectAttributes), ctypes.POINTER(IoStatusBlock),
            ctypes.c_void_p, wintypes.DWORD, wintypes.DWORD, wintypes.DWORD,
            wintypes.DWORD, ctypes.c_void_p, wintypes.DWORD,
        )
        ntdll.NtCreateFile.restype = wintypes.LONG
        ntdll.NtSetInformationFile.argtypes = (
            wintypes.HANDLE, ctypes.POINTER(IoStatusBlock), ctypes.c_void_p,
            wintypes.ULONG, ctypes.c_int,
        )
        ntdll.NtSetInformationFile.restype = wintypes.LONG
        ntdll.RtlNtStatusToDosError.argtypes = (wintypes.LONG,)
        ntdll.RtlNtStatusToDosError.restype = wintypes.ULONG

        self.ctypes, self.kernel32, self.ntdll = ctypes, kernel32, ntdll
        self.FileIdInfo = FileIdInfo
        self.FileAttributeTagInfo = FileAttributeTagInfo
        self.FileStandardInfo = FileStandardInfo
        self.UnicodeString, self.ObjectAttributes = UnicodeString, ObjectAttributes
        self.IoStatusBlock = IoStatusBlock
        self.FileLinkInfo, self.FileRenameInfo = FileLinkInfo, FileRenameInfo


_WINDOWS_BINDINGS_LOCK = threading.Lock()
_WINDOWS_BINDINGS: _WindowsBindings | None = None


def _windows_bindings() -> _WindowsBindings:
    global _WINDOWS_BINDINGS
    if _WINDOWS_BINDINGS is None:
        with _WINDOWS_BINDINGS_LOCK:
            if _WINDOWS_BINDINGS is None:
                _WINDOWS_BINDINGS = _WindowsBindings()
    return _WINDOWS_BINDINGS


def _windows_api():
    bindings = _windows_bindings()
    return bindings.ctypes, bindings.kernel32


def _windows_os_error(error: int, filename: str | None = None) -> OSError:
    """Preserve the native Windows error text instead of errno's POSIX mapping."""
    import ctypes

    message = ctypes.FormatError(error).strip() or f"Windows error {error}"
    return OSError(error, message, filename)


def _windows_create_hardlink_from_handle(
    file_handle: int, parent_handle: int, leaf_name: str
) -> None:
    """Create a no-replace sibling hard link to the exact file held open."""
    import ctypes
    from ctypes import wintypes

    if (
        not leaf_name
        or leaf_name in {".", ".."}
        or any(character in leaf_name for character in ("\\", "/", ":"))
    ):
        raise PathGuardError("relative hard-link target is not one safe component")

    bindings = _windows_bindings()
    FileLinkInfo = bindings.FileLinkInfo

    encoded_name = leaf_name.encode("utf-16-le")
    name_offset = FileLinkInfo.FileName.offset
    buffer_size = ctypes.sizeof(FileLinkInfo) + len(encoded_name)
    buffer = ctypes.create_string_buffer(buffer_size)
    info = ctypes.cast(buffer, ctypes.POINTER(FileLinkInfo)).contents
    info.ReplaceIfExists = False
    info.RootDirectory = wintypes.HANDLE(parent_handle)
    info.FileNameLength = len(encoded_name)
    ctypes.memmove(ctypes.addressof(buffer) + name_offset, encoded_name, len(encoded_name))

    ntdll = bindings.ntdll
    io_status = bindings.IoStatusBlock()
    status = int(
        ntdll.NtSetInformationFile(
            wintypes.HANDLE(file_handle),
            ctypes.byref(io_status),
            ctypes.byref(buffer),
            buffer_size,
            11,  # FileLinkInformation; ReplaceIfExists is FALSE.
        )
    )
    effective_status = int(io_status.Status) if status >= 0 else status
    if effective_status < 0:
        error = int(ntdll.RtlNtStatusToDosError(effective_status))
        raise _windows_os_error(error, leaf_name)


def _windows_replace_file(
    replaced_path: Path, replacement_path: Path, backup_path: Path
) -> None:
    """Atomically replace a leaf while retaining the exact displaced object."""
    ctypes, kernel32 = _windows_api()
    if not kernel32.ReplaceFileW(
        str(replaced_path), str(replacement_path), str(backup_path), 0, None, None
    ):
        error = ctypes.get_last_error()
        raise _windows_os_error(error, str(replaced_path))


def _windows_write_replacement_journal(
    parent_handle: int, leaf_name: str, payload: dict[str, object]
) -> None:
    """Persist a secret-free recovery record relative to a pinned parent."""
    import ctypes
    from ctypes import wintypes

    raw = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    handle = _windows_open_relative(
        parent_handle,
        leaf_name,
        directory=False,
        create=True,
        exclusive_create=True,
        metadata_only=False,
    )
    try:
        _ctypes, kernel32 = _windows_api()
        buffer = ctypes.create_string_buffer(raw, len(raw))
        written = wintypes.DWORD()
        if not kernel32.WriteFile(
            wintypes.HANDLE(handle),
            ctypes.byref(buffer),
            len(raw),
            ctypes.byref(written),
            None,
        ):
            raise _windows_os_error(ctypes.get_last_error(), leaf_name)
        if written.value != len(raw):
            raise OSError(29, "short write while persisting store recovery journal", leaf_name)
        if not kernel32.FlushFileBuffers(wintypes.HANDLE(handle)):
            raise _windows_os_error(ctypes.get_last_error(), leaf_name)
    finally:
        _close_namespace(handle)


def _store_recovery_journal_prefix(relative_parts: tuple[str, ...]) -> str:
    material = "\0".join(part.casefold() for part in relative_parts).encode("utf-8")
    return f".aqn-store-recovery-{hashlib.sha256(material).hexdigest()[:24]}-"


def _same_relative_entry(
    first: tuple[str, ...], second: tuple[str, ...]
) -> bool:
    """Do two Windows relative paths name the same entry?

    Windows path resolution ignores case, so ``bt-20261001T000000Z`` and
    ``bt-20261001t000000z`` are one directory, not two.  The caller still proves
    the entry by volume and 128-bit file ID through the pinned namespace handle;
    this only decides whether a differently-spelled alias is the *same* entry or
    a genuinely different one.
    """
    if len(first) != len(second):
        return False
    return all(
        left.casefold() == right.casefold() for left, right in zip(first, second)
    )


def _windows_open(
    path: Path,
    *,
    directory: bool,
    create: bool = True,
    metadata_only: bool = False,
    read_only: bool = False,
    extra_access: int = 0,
) -> int:
    if create and read_only:
        raise ValueError("a read-only Windows handle cannot create a path")
    ctypes, kernel32 = _windows_api()
    if directory or metadata_only:
        desired_access = 0x00000080  # FILE_READ_ATTRIBUTES
    elif read_only:
        desired_access = 0x80000000  # GENERIC_READ
    else:
        desired_access = 0xC0000000  # GENERIC_READ|GENERIC_WRITE
    desired_access |= extra_access
    share_mode = 0x00000001 | 0x00000002  # FILE_SHARE_READ|FILE_SHARE_WRITE; no delete sharing
    disposition = 3 if directory or not create else 4  # OPEN_EXISTING / OPEN_ALWAYS
    flags = 0x00200000  # FILE_FLAG_OPEN_REPARSE_POINT
    if directory:
        flags |= 0x02000000  # FILE_FLAG_BACKUP_SEMANTICS
    else:
        flags |= 0x00000080  # FILE_ATTRIBUTE_NORMAL
    handle = kernel32.CreateFileW(
        str(path), desired_access, share_mode, None, disposition, flags, None
    )
    if handle == ctypes.c_void_p(-1).value:
        error = ctypes.get_last_error()
        raise _windows_os_error(error, str(path))
    return int(handle)


def _windows_final_key(handle: int) -> str:
    ctypes, kernel32 = _windows_api()
    required = kernel32.GetFinalPathNameByHandleW(handle, None, 0, 0)
    if required == 0:
        error = ctypes.get_last_error()
        raise _windows_os_error(error)
    buffer = ctypes.create_unicode_buffer(required + 1)
    written = kernel32.GetFinalPathNameByHandleW(handle, buffer, len(buffer), 0)
    if written == 0 or written >= len(buffer):
        error = ctypes.get_last_error()
        raise _windows_os_error(error)
    value = buffer.value
    if value.startswith("\\\\?\\UNC\\"):
        value = "\\\\" + value[8:]
    elif value.startswith("\\\\?\\"):
        value = value[4:]
    return os.path.normcase(os.path.normpath(value))


def _windows_file_metadata(
    handle: int,
) -> tuple[tuple[int, bytes], bool, bool, int]:
    """Return the documented volume/file ID and basic shape for one handle."""
    bindings = _windows_bindings()
    ctypes, kernel32 = _windows_api()
    file_id = bindings.FileIdInfo()
    if not kernel32.GetFileInformationByHandleEx(
        handle,
        _WINDOWS_FILE_ID_INFO,
        ctypes.byref(file_id),
        ctypes.sizeof(file_id),
    ):
        error = ctypes.get_last_error()
        raise _windows_os_error(error)
    attributes = bindings.FileAttributeTagInfo()
    if not kernel32.GetFileInformationByHandleEx(
        handle,
        _WINDOWS_FILE_ATTRIBUTE_TAG_INFO,
        ctypes.byref(attributes),
        ctypes.sizeof(attributes),
    ):
        error = ctypes.get_last_error()
        raise _windows_os_error(error)
    standard = bindings.FileStandardInfo()
    if not kernel32.GetFileInformationByHandleEx(
        handle,
        _WINDOWS_FILE_STANDARD_INFO,
        ctypes.byref(standard),
        ctypes.sizeof(standard),
    ):
        error = ctypes.get_last_error()
        raise _windows_os_error(error)
    identity = (
        int(file_id.VolumeSerialNumber),
        bytes(file_id.FileId.Identifier),
    )
    is_reparse = bool(
        int(attributes.FileAttributes) & _WINDOWS_FILE_ATTRIBUTE_REPARSE_POINT
    )
    return identity, bool(standard.Directory), is_reparse, int(standard.NumberOfLinks)


def _windows_fd_file_identity(fd: int) -> tuple[int, bytes]:
    import msvcrt

    return _windows_file_metadata(msvcrt.get_osfhandle(fd))[0]


def _windows_directory_identity(path: Path) -> tuple[int, bytes]:
    """Open one non-reparse directory path and return its full file identity."""
    assert_owned_directory(path)
    handle = _windows_open(path, directory=True, create=False)
    try:
        identity, is_directory, is_reparse, _link_count = _windows_file_metadata(handle)
        if not is_directory or is_reparse:
            raise PathGuardError("directory path is not an ordinary directory")
        return identity
    finally:
        _close_namespace(handle)


def _windows_missing_error(exc: OSError) -> bool:
    return getattr(exc, "winerror", None) in {2, 3} or exc.errno in {
        errno.ENOENT,
        2,
        3,
    }


def _windows_path_matches_handle(path: Path, expected_handle: int, *, directory: bool) -> bool:
    try:
        alias_handle = _windows_open(
            path, directory=directory, create=False, metadata_only=True
        )
    except OSError:
        # A path that vanished or was exchanged after the relative open does
        # not name the pinned object. Treat that as an identity mismatch so
        # callers fail closed with the path-guard error used for other swaps.
        return False
    try:
        expected_identity, expected_directory, expected_reparse, expected_links = (
            _windows_file_metadata(expected_handle)
        )
        actual_identity, actual_directory, actual_reparse, actual_links = (
            _windows_file_metadata(alias_handle)
        )
        return (
            expected_identity == actual_identity
            and expected_directory == actual_directory == directory
            and not expected_reparse
            and not actual_reparse
            and (directory or (expected_links == actual_links == 1))
        )
    finally:
        _close_namespace(alias_handle)


def _windows_walk_store_path(
    namespace_handle: int, relative_parts: tuple[str, ...]
) -> tuple[Path, tuple[_WindowsPathEntry | None, ...], list[int]]:
    """Inspect a store path by opening each component from the pinned root."""
    if not relative_parts:
        raise PathGuardError("store path cannot be the leased root")
    root_identity, root_is_directory, root_is_reparse, _ = _windows_file_metadata(
        namespace_handle
    )
    if not root_is_directory or root_is_reparse:
        raise PathGuardError("pinned store namespace is not an ordinary directory")

    handles: list[int] = []
    entries: list[_WindowsPathEntry | None] = []
    current_handle = namespace_handle
    try:
        for index, name in enumerate(relative_parts):
            if (
                not name
                or name in {".", ".."}
                or ":" in name
                or "\\" in name
                or "/" in name
            ):
                raise PathGuardError("store path contains an unsafe Windows component")
            final_component = index == len(relative_parts) - 1
            try:
                child_handle = _windows_open_relative(
                    current_handle,
                    name,
                    directory=True if not final_component else None,
                    create=False,
                    metadata_only=True,
                )
            except OSError as exc:
                if not _windows_missing_error(exc):
                    raise
                entries.extend([None] * (len(relative_parts) - index))
                canonical_parent = Path(_windows_final_key(current_handle))
                assert_owned_directory(canonical_parent)
                canonical = canonical_parent.joinpath(*relative_parts[index:])
                return canonical, tuple(entries), handles

            try:
                identity, is_directory, is_reparse, link_count = _windows_file_metadata(
                    child_handle
                )
                if is_reparse:
                    raise PathGuardError("store path contains a reparse point")
                if identity[0] != root_identity[0]:
                    raise PathGuardError("store path crosses the pinned root volume")
                if not final_component and not is_directory:
                    raise PathGuardError("store path parent is not a directory")
                if final_component and not is_directory and link_count != 1:
                    raise PathGuardError("store file must have exactly one hard link")
                entry = _WindowsPathEntry(
                    name, identity, is_directory, 0 if is_directory else link_count
                )
                entries.append(entry)
                handles.append(child_handle)
                child_handle = -1
                current_handle = handles[-1]
                if final_component:
                    canonical = Path(_windows_final_key(current_handle))
                    assert_owned_directory(canonical.parent)
                    alias_handle = _windows_open(
                        canonical,
                        directory=is_directory,
                        create=False,
                        metadata_only=True,
                    )
                    try:
                        alias_identity, alias_is_directory, alias_is_reparse, alias_links = (
                            _windows_file_metadata(alias_handle)
                        )
                        if (
                            alias_identity != identity
                            or alias_is_directory != is_directory
                            or alias_is_reparse
                            or (not is_directory and alias_links != link_count)
                            or _windows_final_key(alias_handle)
                            != os.path.normcase(os.path.normpath(str(canonical)))
                        ):
                            raise PathGuardError(
                                "store path canonical handle does not identify the pinned entry"
                            )
                    finally:
                        _close_namespace(alias_handle)
            finally:
                if child_handle >= 0:
                    _close_namespace(child_handle)
        return canonical, tuple(entries), handles
    except BaseException:
        for handle in reversed(handles):
            _close_namespace(handle)
        raise


def _windows_open_relative(
    namespace_handle: int,
    name: str,
    *,
    directory: bool | None,
    create: bool = True,
    exclusive_create: bool = False,
    metadata_only: bool = False,
    delete_access: bool = False,
    directory_mutation_access: bool = False,
) -> int:
    import ctypes
    from ctypes import wintypes

    if not name or name in {".", ".."} or "\\" in name or "/" in name:
        raise PathGuardError("relative lease path is not one safe component")

    bindings = _windows_bindings()
    ntdll = bindings.ntdll

    buffer = ctypes.create_unicode_buffer(name)
    byte_length = len(name.encode("utf-16-le"))
    unicode_name = bindings.UnicodeString(
        byte_length,
        byte_length + 2,
        ctypes.cast(buffer, wintypes.LPWSTR),
    )
    attributes = bindings.ObjectAttributes(
        ctypes.sizeof(bindings.ObjectAttributes),
        wintypes.HANDLE(namespace_handle),
        ctypes.pointer(unicode_name),
        0x00000040,  # OBJ_CASE_INSENSITIVE
        None,
        None,
    )
    io_status = bindings.IoStatusBlock()
    handle = wintypes.HANDLE()
    if metadata_only:
        desired_access = 0x00100000 | 0x00000080  # SYNCHRONIZE | FILE_READ_ATTRIBUTES
        if directory is True:
            desired_access |= 0x00000001 | 0x00000020  # LIST_DIRECTORY | TRAVERSE
    else:
        desired_access = (
            0x00100000
            | 0x00000080
            | (0x00000001 | 0x00000020 if directory is not False else 0xC0000000)
        )
    if delete_access:
        desired_access |= 0x00010000  # DELETE
    if directory_mutation_access:
        if directory is not True:
            raise ValueError("directory mutation access requires a directory handle")
        desired_access |= 0x00000002 | 0x00000040  # FILE_ADD_FILE|FILE_DELETE_CHILD
    create_options = 0x00200000 | 0x00000020  # FILE_OPEN_REPARSE_POINT|SYNCHRONOUS_IO_NONALERT
    if directory is True:
        create_options |= 0x00000001  # FILE_DIRECTORY_FILE
    elif directory is False:
        create_options |= 0x00000040  # FILE_NON_DIRECTORY_FILE
    status = ntdll.NtCreateFile(
        ctypes.byref(handle),
        desired_access,
        ctypes.byref(attributes),
        ctypes.byref(io_status),
        None,
        0x00000080,  # FILE_ATTRIBUTE_NORMAL
        0x00000001 | 0x00000002,  # share READ|WRITE; no DELETE
        2 if exclusive_create else 3 if create else 1,  # FILE_CREATE / OPEN_IF / OPEN
        create_options,
        None,
        0,
    )
    if status < 0:
        error = int(ntdll.RtlNtStatusToDosError(status))
        raise _windows_os_error(error, name)
    return int(handle.value)


def _windows_rename_handle_relative(
    file_handle: int,
    parent_handle: int,
    leaf_name: str,
    *,
    replace_existing: bool,
) -> None:
    """Rename an open file handle to one leaf below a pinned directory handle."""
    import ctypes
    from ctypes import wintypes

    if (
        not leaf_name
        or leaf_name in {".", ".."}
        or any(character in leaf_name for character in ("\\", "/", ":"))
    ):
        raise PathGuardError("relative rename target is not one safe component")

    bindings = _windows_bindings()
    FileRenameInfo = bindings.FileRenameInfo

    encoded_name = leaf_name.encode("utf-16-le")
    name_offset = FileRenameInfo.FileName.offset
    # ``sizeof`` includes the structure's one-WCHAR tail and its alignment;
    # keep that header space in addition to the variable filename bytes.
    buffer_size = ctypes.sizeof(FileRenameInfo) + len(encoded_name)
    buffer = ctypes.create_string_buffer(buffer_size)
    info = ctypes.cast(buffer, ctypes.POINTER(FileRenameInfo)).contents
    info.ReplaceIfExists = bool(replace_existing)
    info.RootDirectory = wintypes.HANDLE(parent_handle)
    info.FileNameLength = len(encoded_name)
    ctypes.memmove(ctypes.addressof(buffer) + name_offset, encoded_name, len(encoded_name))

    ntdll = bindings.ntdll
    io_status = bindings.IoStatusBlock()
    status = int(
        ntdll.NtSetInformationFile(
            wintypes.HANDLE(file_handle),
            ctypes.byref(io_status),
            ctypes.byref(buffer),
            buffer_size,
            10,  # FileRenameInformation
        )
    )
    effective_status = int(io_status.Status) if status >= 0 else status
    if effective_status < 0:
        error = int(ntdll.RtlNtStatusToDosError(effective_status))
        raise _windows_os_error(error, leaf_name)


def _close_namespace(handle: int) -> None:
    if handle < 0:
        return
    if os.name == "nt":
        ctypes, kernel32 = _windows_api()
        if not kernel32.CloseHandle(handle):
            error = ctypes.get_last_error()
            raise _windows_os_error(error)
    else:
        os.close(handle)


def _close_handles(fd: int, namespace_handle: int) -> None:
    error: BaseException | None = None
    if fd >= 0:
        try:
            os.close(fd)
        except BaseException as exc:
            error = exc
    if namespace_handle >= 0:
        try:
            _close_namespace(namespace_handle)
        except BaseException as exc:
            if error is None:
                error = exc
    if error is not None:
        raise error


def _canonical_json(value: object) -> bytes:
    return json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8") + b"\n"


def _profile_path_digest(path: Path) -> str:
    return hashlib.sha256(os.path.normcase(os.path.normpath(str(path))).encode("utf-8")).hexdigest()


def _windows_existing_directory_chain(path: Path) -> tuple[Path, ...]:
    """Validate and pin one current Windows ancestry scan, nearest-first."""
    target = Path(path).absolute()
    handles: list[int] = []
    scan_error: BaseException | None = None
    try:
        # Validate the whole lexical path before opening any path component.
        # Descendants are then opened only relative to already pinned parents.
        target_stat = assert_owned_directory(target, allow_missing=True)
        existing_target = target
        if target_stat is None:
            while True:
                try:
                    existing_target.lstat()
                    break
                except FileNotFoundError:
                    parent = existing_target.parent
                    if parent == existing_target:
                        return ()
                    existing_target = parent

        anchor = Path(existing_target.anchor)
        if not anchor.anchor:
            raise PathGuardError("profile ancestry has no Windows volume or share root")

        anchor_handle = _windows_open(anchor, directory=True, create=False)
        handles.append(anchor_handle)
        _identity_value, is_directory, is_reparse, _link_count = _windows_file_metadata(
            anchor_handle
        )
        if not is_directory or is_reparse:
            raise PathGuardError("profile ancestry root is not an ordinary directory")

        directories = [anchor]
        current = anchor
        for name in existing_target.relative_to(anchor).parts:
            child_handle = _windows_open_relative(
                handles[-1],
                name,
                directory=True,
                create=False,
                metadata_only=True,
            )
            handles.append(child_handle)
            _identity_value, is_directory, is_reparse, _link_count = _windows_file_metadata(
                child_handle
            )
            if not is_directory or is_reparse:
                raise PathGuardError("profile ancestry contains a linked or non-directory entry")
            current = current / name
            directories.append(current)
        return tuple(reversed(directories))
    except BaseException as exc:
        scan_error = exc
        if isinstance(exc, (OSError, PathGuardError)):
            raise ProfileLeaseError(
                "PROFILE_PATH_UNTRUSTED", "profile ancestry is not a safe directory"
            ) from exc
        raise
    finally:
        close_cancellation: BaseException | None = None
        close_error: BaseException | None = None
        for handle in reversed(handles):
            try:
                _close_namespace(handle)
            except BaseException as exc:
                if isinstance(exc, (KeyboardInterrupt, SystemExit, GeneratorExit)):
                    if close_cancellation is None:
                        close_cancellation = exc
                elif close_error is None:
                    close_error = exc
        if isinstance(scan_error, (KeyboardInterrupt, SystemExit, GeneratorExit)):
            if close_cancellation is not None:
                scan_error.add_note(
                    f"An ancestry handle close also raised {type(close_cancellation).__name__}."
                )
            if close_error is not None:
                scan_error.add_note(
                    f"An ancestry handle close also failed: {close_error!r}"
                )
        elif close_cancellation is not None:
            if close_error is not None:
                close_cancellation.add_note(
                    f"Another ancestry handle close also failed: {close_error!r}"
                )
            raise close_cancellation
        if close_error is not None:
            if not isinstance(scan_error, (KeyboardInterrupt, SystemExit, GeneratorExit)):
                raise ProfileLeaseError(
                    "PROFILE_PATH_UNTRUSTED", "profile ancestry handles could not be closed"
                ) from close_error


def _existing_directory_chain(path: Path, *, include_self: bool) -> tuple[Path, ...]:
    """Return the existing, no-link directory ancestors nearest-first."""
    current = path if include_self else path.parent
    if os.name == "nt":
        return _windows_existing_directory_chain(current)
    result: list[Path] = []
    while True:
        try:
            current.lstat()
        except FileNotFoundError:
            current = current.parent
            continue
        try:
            assert_owned_directory(current)
            resolved = _resolved_key(current)
        except (OSError, PathGuardError) as exc:
            raise ProfileLeaseError(
                "PROFILE_PATH_UNTRUSTED", "profile ancestry is not a safe directory"
            ) from exc
        if resolved != os.path.normcase(os.path.normpath(str(current))):
            raise ProfileLeaseError(
                "PROFILE_PATH_UNTRUSTED", "profile ancestry resolved through a link"
            )
        result.append(current)
        if current.parent == current:
            break
        current = current.parent
    return tuple(result)


def _read_control_body(path: Path, *, schema: str, exact_keys: frozenset[str]) -> dict:
    try:
        before = assert_regular_owned_file(path)
        if before is None or before.st_size > _MAX_CONTROL_BYTES:
            raise ValueError("control file is missing or oversized")
        raw = path.read_bytes()
        after = assert_regular_owned_file(path)
        if (
            after is None
            or _identity(before) != _identity(after)
            or _marker_for_file(before) != _marker_for_file(after)
            or len(raw) != after.st_size
        ):
            raise ValueError("control file changed while reading")
        body = json.loads(raw.decode("utf-8"))
        if type(body) is not dict or set(body) != exact_keys or body.get("schema") != schema:
            raise ValueError("control file schema is invalid")
        if _canonical_json(body) != raw:
            raise ValueError("control file is not canonical")
        return body
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, PathGuardError, ValueError) as exc:
        raise ProfileLeaseError(
            "PROFILE_CONTROL_MARKER_INVALID", "profile control marker is invalid or changed"
        ) from exc


def _marker_for_file(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        value.st_dev, value.st_ino, value.st_nlink, value.st_size,
        value.st_mtime_ns, value.st_ctime_ns,
    )


def _verify_family_marker(root: Path) -> dict:
    try:
        root_stat = assert_owned_directory(root)
        body = _read_control_body(
            root / CHILD_FAMILY_FILE_NAME,
            schema=_CHILD_FAMILY_SCHEMA,
            exact_keys=frozenset({"schema", "family_id", "root_identity", "root_path_sha256"}),
        )
        family_id = body["family_id"]
        identity = body["root_identity"]
        digest = body["root_path_sha256"]
        if (
            type(family_id) is not str
            or re.fullmatch(r"[0-9a-f]{32}", family_id) is None
            or type(identity) is not list
            or len(identity) != 2
            or any(type(part) is not int or part < 0 for part in identity)
            or tuple(identity) != _identity(root_stat)
            or type(digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", digest) is None
            or digest != _profile_path_digest(root)
        ):
            raise ValueError("family marker binding is invalid")
        return body
    except (OSError, PathGuardError, ValueError) as exc:
        if isinstance(exc, ProfileLeaseError):
            raise
        raise ProfileLeaseError(
            "PROFILE_CHILD_FAMILY_INVALID", "profile child-family marker is invalid"
        ) from exc


def _verify_retirement_marker(root: Path) -> dict:
    try:
        root_stat = assert_owned_directory(root)
        body = _read_control_body(
            root / PROFILE_RETIREMENT_FILE_NAME,
            schema=_PROFILE_RETIREMENT_SCHEMA,
            exact_keys=frozenset({
                "schema", "retirement_id", "root_identity", "root_path_sha256",
                "source_receipt_sha256",
            }),
        )
        if (
            type(body["retirement_id"]) is not str
            or re.fullmatch(r"[0-9a-f]{32}", body["retirement_id"]) is None
            or type(body["root_identity"]) is not list
            or len(body["root_identity"]) != 2
            or any(type(part) is not int or part < 0 for part in body["root_identity"])
            or tuple(body["root_identity"]) != _identity(root_stat)
            or type(body["root_path_sha256"]) is not str
            or re.fullmatch(r"[0-9a-f]{64}", body["root_path_sha256"]) is None
            or body["root_path_sha256"] != _profile_path_digest(root)
            or type(body["source_receipt_sha256"]) is not str
            or re.fullmatch(r"[0-9a-f]{64}", body["source_receipt_sha256"]) is None
        ):
            raise ValueError("retirement marker binding is invalid")
        return body
    except (OSError, PathGuardError, ValueError) as exc:
        if isinstance(exc, ProfileLeaseError):
            raise
        raise ProfileLeaseError(
            "PROFILE_ROOT_RETIREMENT_INVALID", "profile retirement marker is invalid"
        ) from exc


class _ChildProfileAdmission:
    """Process-local proof that the current parent Lease registered one child."""

    __slots__ = (
        "_parent_ref", "_parent_nonce", "_owner_pid", "_child_key", "_registration"
    )

    def __init__(
        self,
        parent: "ProfileLease",
        child_key: str,
        registration: object,
    ):
        object.__setattr__(self, "_parent_ref", weakref.ref(parent))
        object.__setattr__(self, "_parent_nonce", parent._child_family_nonce)
        object.__setattr__(self, "_owner_pid", parent._pid)
        object.__setattr__(self, "_child_key", child_key)
        object.__setattr__(self, "_registration", registration)

    def __setattr__(self, _name, _value):
        raise AttributeError("child-profile admissions are immutable")


def _validate_child_admission(
    admission: object | None, *, child_root: Path, family_root: Path
) -> bool:
    if type(admission) is not _ChildProfileAdmission:
        return False
    assert isinstance(admission, _ChildProfileAdmission)
    parent = admission._parent_ref()
    if type(parent) is not ProfileLease:
        return False
    child_key = os.path.normcase(os.path.normpath(str(child_root)))
    if (
        parent._pid != os.getpid()
        or parent._pid != admission._owner_pid
        or parent._child_family_nonce is not admission._parent_nonce
        or os.path.normcase(os.path.normpath(str(parent.profile_root)))
        != os.path.normcase(os.path.normpath(str(family_root)))
        or child_key != admission._child_key
    ):
        return False
    with parent._operation_changed:
        if parent._active_child_profiles.get(child_key) is not admission._registration:
            return False
        try:
            parent.assert_owner()
        except ProfileLeaseError:
            return False
    return True


def _register_live_lease(lease: "ProfileLease") -> None:
    key = os.path.normcase(os.path.normpath(str(lease.profile_root)))
    with _LIVE_LEASES_LOCK:
        _LIVE_LEASES.setdefault(key, weakref.WeakSet()).add(lease)


def _unregister_live_lease(lease: "ProfileLease") -> None:
    key = os.path.normcase(os.path.normpath(str(lease.profile_root)))
    with _LIVE_LEASES_LOCK:
        values = _LIVE_LEASES.get(key)
        if values is None:
            return
        values.discard(lease)
        if not values:
            _LIVE_LEASES.pop(key, None)


def _locally_held_descendant(root: Path, family_root: Path) -> bool:
    family_key = os.path.normcase(os.path.normpath(str(family_root)))
    root_key = os.path.normcase(os.path.normpath(str(root)))
    prefix = family_key.rstrip(os.sep) + os.sep
    with _LIVE_LEASES_LOCK:
        for key, values in tuple(_LIVE_LEASES.items()):
            if key == root_key or not key.startswith(prefix):
                continue
            if any(
                lease._pid == os.getpid()
                and (lease._fd >= 0 or lease._namespace_handle >= 0)
                for lease in tuple(values)
            ):
                return True
    return False


def _check_profile_control_ancestry(
    profile_root: Path, *, family_admission: _ChildProfileAdmission | None = None
) -> None:
    # Retirement applies to the exact root and every strict descendant.  It is
    # checked before creating a missing profile and again after locking it.
    for directory in _existing_directory_chain(profile_root, include_self=True):
        marker = directory / PROFILE_RETIREMENT_FILE_NAME
        try:
            marker.lstat()
        except FileNotFoundError:
            pass
        else:
            _verify_retirement_marker(directory)
            raise ProfileLeaseError(
                "PROFILE_ROOT_RETIRED", "retired profile roots and descendants cannot be reopened"
            )

    # A family marker denies direct child acquisition.  Only the exact
    # parent-issued, in-process registration may cross that marker.
    for directory in _existing_directory_chain(profile_root, include_self=False):
        marker = directory / CHILD_FAMILY_FILE_NAME
        try:
            marker.lstat()
        except FileNotFoundError:
            continue
        _verify_family_marker(directory)
        if not _validate_child_admission(
            family_admission, child_root=profile_root, family_root=directory
        ):
            raise ProfileLeaseError(
                "PROFILE_CHILD_OWNER_REQUIRED",
                "nested profile acquisition requires its live parent registration",
            )


def _open_existing_lock_file(path: Path) -> int:
    before = assert_regular_owned_file(path)
    if before is None:
        raise FileNotFoundError(path)
    if os.name == "nt":
        import msvcrt

        handle = _windows_open(path, directory=False, create=False)
        try:
            _identity_value, is_directory, is_reparse, link_count = _windows_file_metadata(handle)
            if (
                is_directory
                or is_reparse
                or link_count != 1
                or not _windows_path_matches_handle(path, handle, directory=False)
            ):
                raise PathGuardError("profile lock handle resolved elsewhere")
            fd = msvcrt.open_osfhandle(handle, os.O_RDWR | getattr(os, "O_BINARY", 0))
        except BaseException:
            _close_namespace(handle)
            raise
    else:
        flags = os.O_RDWR | getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
    try:
        after = assert_regular_owned_file(path)
        if after is None or not _same_file(fd, after) or _marker_for_file(before) != _marker_for_file(after):
            raise PathGuardError("profile lock changed during child probe")
        if os.fstat(fd).st_size != len(_MAGIC):
            raise ProfileLeaseError("PROFILE_CHILD_LOCK_INVALID", "child profile lock is malformed")
        os.lseek(fd, 0, os.SEEK_SET)
        if os.read(fd, len(_MAGIC)) != _MAGIC:
            raise ProfileLeaseError("PROFILE_CHILD_LOCK_INVALID", "child profile lock is malformed")
        return fd
    except BaseException:
        os.close(fd)
        raise


def _probe_child_profile_locks(profile_root: Path, *, busy_code: str) -> None:
    """Prove no independent child root currently owns a descendant OS lock."""
    family_root = profile_root / "backtest"
    if _locally_held_descendant(profile_root, family_root):
        raise ProfileLeaseError(
            busy_code, "a same-process descendant profile still holds its OS Lease"
        )
    try:
        family_stat = family_root.lstat()
    except FileNotFoundError:
        return
    try:
        assert_owned_directory(family_root)
    except (OSError, PathGuardError) as exc:
        raise ProfileLeaseError(
            "PROFILE_CHILD_CUT_INCOMPLETE", "backtest child namespace is unsafe"
        ) from exc
    if stat.S_ISLNK(family_stat.st_mode):
        raise ProfileLeaseError(
            "PROFILE_CHILD_CUT_INCOMPLETE", "backtest child namespace is linked"
        )

    stack = [family_root]
    while stack:
        directory = stack.pop()
        try:
            assert_owned_directory(directory)
            with os.scandir(directory) as entries:
                ordered = sorted(entries, key=lambda entry: entry.name)
        except (OSError, PathGuardError) as exc:
            raise ProfileLeaseError(
                "PROFILE_CHILD_CUT_INCOMPLETE", "child namespace could not be enumerated"
            ) from exc
        for entry in ordered:
            path = Path(entry.path)
            try:
                info = path.lstat()
            except OSError as exc:
                raise ProfileLeaseError(
                    "PROFILE_CHILD_CUT_INCOMPLETE", "child namespace changed during inventory"
                ) from exc
            if stat.S_ISLNK(info.st_mode) or (
                getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
                and getattr(info, "st_file_attributes", 0)
                & stat.FILE_ATTRIBUTE_REPARSE_POINT
            ):
                raise ProfileLeaseError(
                    "PROFILE_CHILD_CUT_INCOMPLETE", "child namespace contains a link"
                )
            if stat.S_ISDIR(info.st_mode):
                stack.append(path)
                continue
            if path.name != LOCK_FILE_NAME:
                continue
            try:
                fd = _open_existing_lock_file(path)
                locked = False
                try:
                    _lock(fd)
                    locked = True
                except ProfileLeaseError as exc:
                    if exc.code == "PROFILE_IN_USE":
                        raise ProfileLeaseError(
                            busy_code, "an unregistered descendant profile still holds its OS lock"
                        ) from exc
                    raise
                finally:
                    try:
                        if locked:
                            _unlock(fd)
                    finally:
                        os.close(fd)
            except ProfileLeaseError:
                raise
            except (OSError, PathGuardError) as exc:
                raise ProfileLeaseError(
                    "PROFILE_CHILD_CUT_INCOMPLETE", "descendant profile lock could not be verified"
                ) from exc


def _pin_namespace(
    root: Path,
    root_identity: tuple[int, int],
    resolved_root: str,
    expected_file_identity: tuple[int, bytes] | None = None,
) -> int:
    if os.name == "nt":
        handle = _windows_open(root, directory=True)
        try:
            file_identity, is_directory, is_reparse, _link_count = _windows_file_metadata(handle)
            if (
                not is_directory
                or is_reparse
                or (expected_file_identity is not None and file_identity != expected_file_identity)
            ):
                raise PathGuardError("profile directory handle identity changed while pinning")
            if _windows_final_key(handle) != resolved_root:
                raise PathGuardError("profile directory handle resolved elsewhere")
            if _windows_directory_identity(root) != file_identity:
                raise PathGuardError("profile directory changed while pinning namespace")
            return handle
        except BaseException:
            _close_namespace(handle)
            raise

    flags = os.O_RDONLY
    flags |= getattr(os, "O_DIRECTORY", 0)
    flags |= getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    handle = os.open(root, flags)
    try:
        if _identity(os.fstat(handle)) != root_identity or _resolved_key(root) != resolved_root:
            raise PathGuardError("profile directory changed while pinning namespace")
        return handle
    except BaseException:
        _close_namespace(handle)
        raise


def _open_lock_file(
    lock_path: Path,
    namespace_handle: int,
    *,
    create: bool = True,
    read_only: bool = False,
) -> int:
    if create and read_only:
        raise ValueError("a read-only lease handle cannot create the lock file")
    flags = os.O_RDONLY if read_only else os.O_RDWR
    if create:
        flags |= os.O_CREAT
    if hasattr(os, "O_BINARY"):
        flags |= os.O_BINARY
    if os.name == "nt":
        import msvcrt

        if create:
            handle = _windows_open_relative(
                namespace_handle, LOCK_FILE_NAME, directory=False, create=True
            )
        else:
            # An initialized persistent lease file is immutable. Open it with
            # GENERIC_READ so Windows can grant the file lock without requiring
            # write access to the profile. LockFileEx accepts GENERIC_READ or
            # GENERIC_WRITE; a relative metadata open below binds this handle
            # back to the pinned namespace by the exact full FileIdInfo.
            handle = _windows_open(
                lock_path,
                directory=False,
                create=False,
                read_only=read_only,
            )
        try:
            _identity_value, is_directory, is_reparse, link_count = _windows_file_metadata(handle)
            if (
                is_directory
                or is_reparse
                or link_count != 1
                or not _windows_path_matches_handle(
                    lock_path, handle, directory=False
                )
            ):
                raise PathGuardError("lease file handle resolved elsewhere")
            if not create:
                relative_handle = _windows_open_relative(
                    namespace_handle,
                    LOCK_FILE_NAME,
                    directory=False,
                    create=False,
                    metadata_only=True,
                )
                try:
                    relative_identity, relative_is_directory, relative_is_reparse, relative_links = (
                        _windows_file_metadata(relative_handle)
                    )
                    if (
                        relative_identity != _identity_value
                        or relative_is_directory
                        or relative_is_reparse
                        or relative_links != 1
                    ):
                        raise PathGuardError(
                            "lease file path does not identify the pinned namespace entry"
                        )
                finally:
                    _close_namespace(relative_handle)
            fd = msvcrt.open_osfhandle(handle, flags)
        except BaseException:
            _close_namespace(handle)
            raise
        return fd

    flags |= getattr(os, "O_CLOEXEC", 0)
    flags |= getattr(os, "O_NOFOLLOW", 0)
    return os.open(LOCK_FILE_NAME, flags, 0o600, dir_fd=namespace_handle)


def _namespace_is_stable(
    handle: int,
    root: Path,
    root_identity: tuple[int, int],
    resolved_root: str,
) -> bool:
    if os.name == "nt":
        current_handle = -1
        try:
            pinned_identity, pinned_is_directory, pinned_is_reparse, _ = _windows_file_metadata(handle)
            current_handle = _windows_open(root, directory=True, create=False)
            current_identity, current_is_directory, current_is_reparse, _ = _windows_file_metadata(
                current_handle
            )
            return (
                pinned_is_directory
                and current_is_directory
                and not pinned_is_reparse
                and not current_is_reparse
                and pinned_identity == current_identity
                and _windows_final_key(handle) == resolved_root
                and _windows_directory_identity(root) == pinned_identity
            )
        finally:
            if current_handle >= 0:
                _close_namespace(current_handle)
    return (
        _identity(os.fstat(handle)) == root_identity
        and _identity(assert_owned_directory(root)) == root_identity
        and _resolved_key(root) == resolved_root
    )


def _create_child_directory(
    _parent: Path, name: str, namespace_handle: int,
) -> tuple[int, bool]:
    if os.name == "nt":
        try:
            return _windows_open_relative(
                namespace_handle, name, directory=True, exclusive_create=True,
            ), True
        except OSError as exc:
            # _windows_open_relative preserves native Windows error numbers.
            if exc.errno not in {80, 183}:  # ERROR_FILE_EXISTS, ERROR_ALREADY_EXISTS
                raise
            return _windows_open_relative(
                namespace_handle, name, directory=True, create=False,
            ), False
    try:
        os.mkdir(name, mode=0o700, dir_fd=namespace_handle)
    except FileExistsError:
        return -1, False
    return -1, True


def _prepare_profile_root(root: Path) -> tuple[os.stat_result, str, int, bool]:
    """Create missing components only beneath an already pinned namespace."""
    assert_owned_directory(root, allow_missing=True)
    missing: list[str] = []
    anchor = root
    while True:
        try:
            anchor.lstat()
        except FileNotFoundError:
            missing.append(anchor.name)
            parent = anchor.parent
            if parent == anchor:
                raise PathGuardError("profile path has no existing directory ancestor")
            anchor = parent
            continue
        break

    anchor_stat = assert_owned_directory(anchor)
    anchor_identity = _identity(anchor_stat)
    expected_file_identity = None
    if os.name == "nt":
        probe = _windows_open(anchor, directory=True, create=False)
        try:
            expected_file_identity, is_directory, is_reparse, _ = _windows_file_metadata(probe)
            if not is_directory or is_reparse:
                raise PathGuardError("profile path anchor is not an ordinary directory")
            anchor_resolved = _windows_final_key(probe)
        finally:
            _close_namespace(probe)
    else:
        anchor_resolved = _resolved_key(anchor)
        if anchor_resolved != os.path.normcase(str(anchor)):
            raise PathGuardError("profile path resolved through a linked ancestor")
    namespace_handle = _pin_namespace(
        anchor, anchor_identity, anchor_resolved, expected_file_identity
    )
    current = anchor
    created = False
    try:
        for name in reversed(missing):
            if not _namespace_is_stable(
                namespace_handle, current, anchor_identity, anchor_resolved
            ):
                raise PathGuardError("profile parent namespace changed before creation")
            opened_child, created = _create_child_directory(current, name, namespace_handle)
            try:
                child = current / name
                child_stat = assert_owned_directory(child)
                child_identity = _identity(child_stat)
                if opened_child >= 0:
                    _opened_identity, is_directory, is_reparse, _ = _windows_file_metadata(opened_child)
                    if (
                        not is_directory
                        or is_reparse
                    ):
                        raise PathGuardError("created profile handle is not an ordinary directory")
                    child_resolved = _windows_final_key(opened_child)
                    if not _namespace_is_stable(
                        opened_child, child, child_identity, child_resolved
                    ):
                        raise PathGuardError("created profile path changed while opening")
                    child_handle = opened_child
                    opened_child = -1
                else:
                    child_resolved = _resolved_key(child)
                    if child_resolved != os.path.normcase(str(child)):
                        raise PathGuardError("created profile path resolved elsewhere")
                    child_handle = _pin_namespace(child, child_identity, child_resolved)
            finally:
                if opened_child >= 0:
                    _close_namespace(opened_child)
            previous_handle = namespace_handle
            namespace_handle = child_handle
            _close_namespace(previous_handle)
            current = child
            anchor_stat = child_stat
            anchor_identity = child_identity
            anchor_resolved = child_resolved
        return anchor_stat, anchor_resolved, namespace_handle, created
    except BaseException:
        _close_namespace(namespace_handle)
        raise


class ProfileLease:
    """An exclusive OS lock held by exactly one creating process."""

    _SNAPSHOT_OPEN = "OPEN"
    _SNAPSHOT_DRAINING = "DRAINING"
    _SNAPSHOT_FROZEN = "FROZEN"

    def __init__(
        self,
        profile_root: Path,
        lock_path: Path,
        fd: int,
        namespace_handle: int,
        root_identity: tuple[int, int],
        resolved_root: str,
        family_admission: _ChildProfileAdmission | None = None,
        *,
        created_profile_root: bool = False,
    ):
        self._created_profile_root = created_profile_root
        self.profile_root = profile_root
        self.lock_path = lock_path
        self._fd = fd
        self._namespace_handle = namespace_handle
        self._pid = os.getpid()
        self._root_identity = root_identity
        self._resolved_root = resolved_root
        self._lease_file_identity = (
            _windows_fd_file_identity(fd) if os.name == "nt" and fd >= 0 else None
        )
        self._namespace_identity = (
            _windows_file_metadata(namespace_handle)[0]
            if os.name == "nt" and namespace_handle >= 0
            else None
        )
        self._store_binding_nonce = object()
        self._store_binding_lock = threading.RLock()
        self._store_path_bindings: dict[str, _WindowsStoreNamespaceBinding] = {}
        self._store_path_scopes: dict[int, list[dict[str, object]]] = {}
        self._store_path_recovery_blocked: set[str] = set()
        self._store_path_scope_locks: dict[str, threading.RLock] = {}
        # Entered before either per-path or SQLite locks; reentrancy permits
        # same-thread cross-store nesting without an inverse lock order.
        self._store_scope_order_lock = threading.RLock()
        # This map is lifecycle custody only.  Per-target BudgetStore objects
        # own every financial snapshot, generation, and mutation gate.
        self._budget_store_owners: dict[str, object] = {}
        # Wrapper paths are compatibility claims. Keep their original target
        # authority separately under this Lease and key it by owner identity.
        self._budget_store_owner_bindings: dict[
            int, tuple[weakref.ReferenceType, Path, str]
        ] = {}
        self._budget_store_owner_factory_local = threading.local()
        # Public runtime operations hold this gate for their complete durable
        # chain.  A close from another thread waits for that chain; a close
        # performed re-entrantly by a callback invalidates the lease, and the
        # next fenced dependency call fails before it can mutate state.
        self._close_lock = threading.RLock()
        self._operation_changed = threading.Condition(self._close_lock)
        self._active_operations: dict[int, int] = {}
        self._commit_operations: dict[int, int] = {}
        # One short, re-entrant SQLite connection-lifetime serializer per
        # exact profile Lease.  It is deliberately separate from the durable
        # operation gate: callers hold it only from connection open through
        # close, never across model/provider work.
        self._sqlite_connection_lock = threading.RLock()
        self._sqlite_connection_scopes: dict[int, int] = {}
        self._sqlite_snapshot_connection_scopes: dict[int, int] = {}
        self._sqlite_connection_target_local = threading.local()
        self._snapshot_state = self._SNAPSHOT_OPEN
        self._snapshot_generation = 0
        self._snapshot_lease_nonce = object()
        self._snapshot_barrier_owner: int | None = None
        self._active_snapshot_cut: _ProfileSnapshotCut | None = None
        self._child_family_nonce = object()
        self._active_child_profiles: dict[str, object] = {}
        self._family_admission = family_admission
        self._close_lease_nonce = object()
        self._close_generation_sequence = 0
        self._close_generation: int | None = None
        self._close_id: str | None = None
        self._close_ticket: CloseTicket | None = None
        self._close_state: str | None = None
        self._close_unlock_confirmed = False
        self._close_fd_identity: tuple[int, int] | None = None
        self._close_namespace_identity: tuple[int, int] | None = None
        # Publish a lifecycle only after validating the newly acquired root lock
        # through the same owner path used by subsequent operations.
        self.assert_owner()
        self._lifecycle_owner_seal = object()
        self._lifecycle_nonce = secrets.token_hex(32)
        self._lifecycle_generation = 1
        self._lifecycle_state = "ACTIVE"
        self._lifecycle_observation: ProfileLeaseLifecycleObservation | None = None
        _register_live_lease(self)
        if hasattr(os, "register_at_fork"):
            reference = weakref.ref(self)

            def discard_in_child():
                lease = reference()
                if lease is not None:
                    lease._discard_in_child()

            os.register_at_fork(after_in_child=discard_in_child)

    @property
    def created_profile_root(self) -> bool:
        """Whether this lease created the previously absent profile directory."""
        return self._created_profile_root

    @property
    def lifecycle_state(self) -> Literal[
        "ACTIVE", "CLOSING", "CLOSED", "RELEASE_UNCERTAIN", "FORK_INVALID"
    ]:
        with self._operation_changed:
            return self._lifecycle_state

    @property
    def lifecycle_generation(self) -> int:
        with self._operation_changed:
            return self._lifecycle_generation

    def observe_lifecycle(self) -> ProfileLeaseLifecycleObservation:
        """Return an atomic, process-local observation of this Lease lifecycle."""
        with self._operation_changed:
            if self._lifecycle_observation is None:
                self._lifecycle_observation = ProfileLeaseLifecycleObservation(
                    schema="AQN-PAPER-PROFILE-LEASE-LIFECYCLE/1",
                    lease_instance_nonce=self._lifecycle_nonce,
                    lifecycle_generation=self._lifecycle_generation,
                    state=self._lifecycle_state,
                    profile_root=str(self.profile_root),
                    _issuer=self,
                    _owner_seal=self._lifecycle_owner_seal,
                )
            return self._lifecycle_observation

    def revalidate_lifecycle(self, observed: ProfileLeaseLifecycleObservation) -> None:
        """Revalidate an exact observation against this still-owning Lease."""
        with self._operation_changed:
            if (
                type(observed) is not ProfileLeaseLifecycleObservation
                or observed.schema != "AQN-PAPER-PROFILE-LEASE-LIFECYCLE/1"
                or observed._issuer is not self
                or observed._owner_seal is not self._lifecycle_owner_seal
                or observed.lease_instance_nonce != self._lifecycle_nonce
                or observed.profile_root != str(self.profile_root)
            ):
                raise ProfileLeaseError(
                    "PAPER_PROFILE_LEASE_OWNER_LOST",
                    "lifecycle observation is not issued by this exact Lease",
                )
            if (
                observed.lifecycle_generation != self._lifecycle_generation
                or observed.state != self._lifecycle_state
            ):
                raise ProfileLeaseError(
                    "PAPER_PROFILE_LEASE_GENERATION_STALE",
                    "lifecycle observation no longer matches the Lease",
                )
            if self._lifecycle_state != "ACTIVE":
                raise ProfileLeaseError(
                    "PAPER_PROFILE_LEASE_NOT_ACTIVE",
                    "lifecycle observation is not for an active Lease",
                )
            if observed is not self._lifecycle_observation:
                raise ProfileLeaseError(
                    "PAPER_PROFILE_LEASE_OWNER_LOST",
                    "lifecycle observation was copied or reconstructed",
                )
            self.assert_owner()

    def _begin_lifecycle_close(self) -> None:
        if self._lifecycle_state == "ACTIVE":
            self._lifecycle_state = "CLOSING"
            self._lifecycle_generation += 1
            self._lifecycle_observation = None

    def _complete_lifecycle_close(
        self, terminal_state: Literal["CLOSED", "RELEASE_UNCERTAIN"]
    ) -> None:
        if self._lifecycle_state == "ACTIVE":
            self._begin_lifecycle_close()
        if self._lifecycle_state == "CLOSING":
            self._lifecycle_state = terminal_state
            self._lifecycle_generation += 1
            self._lifecycle_observation = None
        self._budget_store_owners.clear()
        self._budget_store_owner_bindings.clear()

    def _invalidate_lifecycle_in_child(self) -> None:
        if self._lifecycle_state != "FORK_INVALID":
            self._lifecycle_state = "FORK_INVALID"
            self._lifecycle_generation += 1
            self._lifecycle_observation = None
        self._budget_store_owners.clear()
        self._budget_store_owner_bindings.clear()

    @classmethod
    def acquire(cls, profile_root: str | Path) -> "ProfileLease":
        return cls._acquire_root(profile_root, family_admission=None)

    @classmethod
    def _acquire_child(
        cls, profile_root: str | Path, *, family_admission: _ChildProfileAdmission
    ) -> "ProfileLease":
        if type(family_admission) is not _ChildProfileAdmission:
            raise ProfileLeaseError(
                "PROFILE_CHILD_OWNER_REQUIRED", "child Lease requires an internal family registration"
            )
        return cls._acquire_root(profile_root, family_admission=family_admission)

    @classmethod
    def _acquire_root(
        cls,
        profile_root: str | Path,
        *,
        family_admission: _ChildProfileAdmission | None,
    ) -> "ProfileLease":
        if cls is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "only the original ProfileLease owner may acquire profiles"
            )
        # Make the caller's location stable without resolving away a symlink
        # that the path-shape checks must still reject.
        root = Path(profile_root).expanduser().absolute()
        _check_profile_control_ancestry(root, family_admission=family_admission)
        lock_path = root / LOCK_FILE_NAME
        namespace_handle = -1
        try:
            root_stat, resolved_root, namespace_handle, created = _prepare_profile_root(root)
            assert_regular_owned_file(lock_path, allow_missing=True)
            if not _namespace_is_stable(
                namespace_handle, root, _identity(root_stat), resolved_root
            ):
                raise PathGuardError("profile directory changed before opening lease")
        except (OSError, PathGuardError) as exc:
            if namespace_handle >= 0:
                _close_namespace(namespace_handle)
            raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "profile or lease path is unsafe") from exc

        fd = -1
        locked = False
        lock_stat: os.stat_result | None = None
        try:
            try:
                lock_stat = assert_regular_owned_file(lock_path, allow_missing=True)
                if not _namespace_is_stable(
                    namespace_handle, root, _identity(root_stat), resolved_root
                ):
                    raise PathGuardError("profile namespace changed before opening lease")
            except (OSError, PathGuardError) as exc:
                raise ProfileLeaseError(
                    "PROFILE_PATH_UNTRUSTED", "profile or lease path is unsafe"
                ) from exc
            try:
                read_only_lock = (
                    os.name == "nt"
                    and lock_stat is not None
                    and lock_stat.st_size == len(_MAGIC)
                )
                fd = _open_lock_file(
                    lock_path,
                    namespace_handle,
                    create=lock_stat is None,
                    read_only=read_only_lock,
                )
            except PathGuardError as exc:
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "lease path is unsafe") from exc
            except OSError as exc:
                native_code = getattr(exc, "winerror", None) or exc.errno
                detail = exc.strerror or "unknown operating-system error"
                if os.name == "nt" and native_code is not None:
                    message = f"lease file cannot be opened (WinError {native_code}: {detail})"
                else:
                    message = f"lease file cannot be opened ({detail})"
                raise ProfileLeaseError("PROFILE_LEASE_FAILED", message) from exc
            os.set_inheritable(fd, False)
            try:
                if not _namespace_is_stable(
                    namespace_handle, root, _identity(root_stat), resolved_root
                ):
                    raise PathGuardError("profile directory changed while opening lease")
                path_stat = assert_regular_owned_file(lock_path)
            except (OSError, PathGuardError) as exc:
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "lease path is unsafe") from exc
            if not _same_file(fd, path_stat):
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "lease path changed while opening")
            _lock(fd)
            locked = True
            try:
                if not _namespace_is_stable(
                    namespace_handle, root, _identity(root_stat), resolved_root
                ):
                    raise PathGuardError("profile directory changed while locking lease")
                path_stat = assert_regular_owned_file(lock_path)
            except (OSError, PathGuardError) as exc:
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "lease path changed while locking") from exc
            if not _same_file(fd, path_stat):
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "lease path changed while locking")

            # Close the precheck/open race for retired roots and family-owned
            # descendants.  A direct nested acquire that crossed the marker
            # before it was installed cannot return a Lease after the parent
            # has closed family admission.
            _check_profile_control_ancestry(root, family_admission=family_admission)

            size = os.fstat(fd).st_size
            if size == 0:
                os.lseek(fd, 0, os.SEEK_SET)
                os.write(fd, _MAGIC)
                os.fsync(fd)
            elif size != len(_MAGIC):
                raise ProfileLeaseError("PROFILE_LEASE_INVALID", "lease file has unknown content")
            else:
                os.lseek(fd, 0, os.SEEK_SET)
                if os.read(fd, len(_MAGIC)) != _MAGIC:
                    raise ProfileLeaseError("PROFILE_LEASE_INVALID", "lease file has unknown content")
            try:
                if not _namespace_is_stable(
                    namespace_handle, root, _identity(root_stat), resolved_root
                ):
                    raise PathGuardError("profile directory changed after lease initialization")
            except (OSError, PathGuardError) as exc:
                raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "profile path changed while initializing") from exc
            return cls(
                root,
                lock_path,
                fd,
                namespace_handle,
                _identity(root_stat),
                resolved_root,
                family_admission,
                created_profile_root=created and lock_stat is None and family_admission is None,
            )
        except BaseException as exc:
            cleanup_error: BaseException | None = None
            if fd >= 0 and locked:
                try:
                    _unlock(fd)
                except BaseException as unlock_exc:
                    cleanup_error = unlock_exc
            try:
                _close_handles(fd, namespace_handle)
            except BaseException as close_exc:
                if cleanup_error is None:
                    cleanup_error = close_exc
            if cleanup_error is not None:
                raise ProfileLeaseError(
                    "PROFILE_LEASE_RELEASE_UNCERTAIN",
                    "failed acquisition could not confirm release of every OS handle",
                ) from cleanup_error
            raise exc

    def assert_owner(self) -> None:
        if self._fd < 0 or self._pid != os.getpid():
            raise ProfileLeaseError("PROFILE_LEASE_NOT_OWNER", "lease is not owned by this process")
        try:
            current_root = assert_owned_directory(self.profile_root)
            current_lock = assert_regular_owned_file(self.lock_path)
            lease_file_identity = None
            current_lock_identity = None
            if os.name == "nt":
                lease_file_identity = _windows_fd_file_identity(self._fd)
                current_lock_handle = _windows_open(
                    self.lock_path,
                    directory=False,
                    create=False,
                    metadata_only=True,
                )
                try:
                    (
                        current_lock_identity,
                        lock_is_directory,
                        lock_is_reparse,
                        lock_link_count,
                    ) = _windows_file_metadata(current_lock_handle)
                    if lock_is_directory or lock_is_reparse or lock_link_count != 1:
                        raise PathGuardError("profile lock handle is not an ordinary file")
                finally:
                    _close_namespace(current_lock_handle)
            namespace_identity = (
                _windows_file_metadata(self._namespace_handle)[0]
                if os.name == "nt" and self._namespace_handle >= 0
                else None
            )
            stable = (
                (
                    os.name == "nt"
                    or _identity(current_root) == self._root_identity
                )
                and (
                    os.name == "nt"
                    or _resolved_key(self.profile_root) == self._resolved_root
                )
                and (
                    os.name != "nt"
                    or lease_file_identity == self._lease_file_identity
                    and current_lock_identity == self._lease_file_identity
                )
                and (os.name != "nt" or namespace_identity == self._namespace_identity)
                and _same_file(self._fd, current_lock)
                and _namespace_is_stable(
                    self._namespace_handle,
                    self.profile_root,
                    self._root_identity,
                    self._resolved_root,
                )
            )
        except (OSError, PathGuardError) as exc:
            raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "leased profile path is unsafe") from exc
        if not stable:
            raise ProfileLeaseError("PROFILE_PATH_UNTRUSTED", "leased profile path changed")
        _check_profile_control_ancestry(
            self.profile_root, family_admission=self._family_admission
        )

    def _child_profile_path(self, child_root: str | Path) -> Path:
        if not isinstance(child_root, (str, Path)) or not str(child_root):
            raise ProfileLeaseError("PROFILE_CHILD_PATH_INVALID", "child root is invalid")
        candidate = Path(child_root).expanduser().absolute()
        family_root = self.profile_root / "backtest"
        if (
            candidate.parent != family_root
            or candidate.name in {".", ".."}
            or _SAFE_CHILD_COMPONENT.fullmatch(candidate.name) is None
        ):
            raise ProfileLeaseError(
                "PROFILE_CHILD_PATH_INVALID",
                "child root must be one safe component below the original profile backtest directory",
            )
        try:
            canonical = self.assert_store_path(candidate)
        except ProfileLeaseError as exc:
            raise ProfileLeaseError("PROFILE_CHILD_PATH_INVALID", "child root is not a safe descendant") from exc
        if os.path.normcase(os.path.normpath(str(canonical))) != os.path.normcase(
            os.path.normpath(str(candidate))
        ):
            raise ProfileLeaseError("PROFILE_CHILD_PATH_INVALID", "child root resolved through a link")
        return candidate

    def _ensure_child_family_marker(self) -> dict:
        marker_path = self.profile_root / CHILD_FAMILY_FILE_NAME
        with self.commit_operation():
            self.assert_store_path(marker_path)
            try:
                marker_path.lstat()
            except FileNotFoundError:
                root_stat = assert_owned_directory(self.profile_root)
                body = {
                    "schema": _CHILD_FAMILY_SCHEMA,
                    "family_id": uuid.uuid4().hex,
                    "root_identity": list(_identity(root_stat)),
                    "root_path_sha256": _profile_path_digest(self.profile_root),
                }
                raw = _canonical_json(body)
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0)
                flags |= getattr(os, "O_NOFOLLOW", 0)
                try:
                    descriptor = os.open(marker_path, flags, 0o600)
                except FileExistsError:
                    # A concurrent non-cooperating writer is never replaced;
                    # only the exact canonical marker can be accepted.
                    return _verify_family_marker(self.profile_root)
                remaining = memoryview(raw)
                try:
                    while remaining:
                        written = os.write(descriptor, remaining)
                        if written <= 0:
                            raise OSError("family marker write made no progress")
                        remaining = remaining[written:]
                    os.fsync(descriptor)
                finally:
                    os.close(descriptor)
                try:
                    directory_fd = os.open(self.profile_root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                except OSError:
                    directory_fd = -1
                if directory_fd >= 0:
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
            return _verify_family_marker(self.profile_root)

    def child_profile_operation(self, child_root: str | Path):
        """Admit one child ProfileLease under this active parent operation.

        The parent operation must already be held by the current thread.  The
        exact child Lease is closed before its registration is removed; an
        uncertain close keeps the registration and makes a parent cut fail
        closed.
        """
        from contextlib import contextmanager

        @contextmanager
        def admitted():
            self.assert_owner()
            candidate = self._child_profile_path(child_root)
            child_key = os.path.normcase(os.path.normpath(str(candidate)))
            thread_id = threading.get_ident()
            registration = object()
            with self._operation_changed:
                if not self._active_operations.get(thread_id, 0):
                    raise ProfileLeaseError(
                        "PROFILE_CHILD_MAIN_OPERATION_REQUIRED",
                        "a child requires the original parent operation on this thread",
                    )
                if self._snapshot_state != self._SNAPSHOT_OPEN or self._bounded_close_active():
                    raise ProfileLeaseError(
                        "PROFILE_CHILD_MAIN_OPERATION_REQUIRED",
                        "parent is not admitting a child operation",
                    )
                if child_key in self._active_child_profiles:
                    raise ProfileLeaseError(
                        "PROFILE_CHILD_LEASE_BUSY", "child root already has a live registration"
                    )
                self._active_child_profiles[child_key] = registration
            child: ProfileLease | None = None
            yielded = False
            try:
                self._ensure_child_family_marker()
                _probe_child_profile_locks(
                    self.profile_root, busy_code="PROFILE_CHILD_LEASE_BUSY"
                )
                admission = _ChildProfileAdmission(self, child_key, registration)
                child = ProfileLease._acquire_child(candidate, family_admission=admission)
                yielded = True
                yield child
            finally:
                close_error: BaseException | None = None
                if child is not None:
                    try:
                        child.close()
                        if child._fd >= 0 or child._namespace_handle >= 0:
                            raise ProfileLeaseError(
                                "PROFILE_CHILD_CUT_INCOMPLETE",
                                "child Lease close did not release every owned handle",
                            )
                    except BaseException as exc:
                        close_error = exc
                if close_error is None:
                    with self._operation_changed:
                        if self._active_child_profiles.get(child_key) is registration:
                            self._active_child_profiles.pop(child_key, None)
                            self._operation_changed.notify_all()
                else:
                    raise ProfileLeaseError(
                        "PROFILE_CHILD_CUT_INCOMPLETE",
                        "child Lease close was uncertain; family registration remains active",
                    ) from close_error

        return admitted()

    def _assert_child_family_quiescent(self) -> None:
        with self._operation_changed:
            if self._active_child_profiles:
                raise ProfileLeaseError(
                    "PROFILE_CHILD_CUT_INCOMPLETE",
                    "registered child profile operations have not drained",
                )
        _verify_family_marker(self.profile_root)
        _probe_child_profile_locks(
            self.profile_root, busy_code="PROFILE_CHILD_CUT_INCOMPLETE"
        )

    @staticmethod
    def _store_path_key(path: str | Path) -> str:
        return os.path.normcase(os.path.normpath(str(path)))

    def _assert_no_pending_store_recovery(
        self, canonical: Path, binding: _WindowsStoreNamespaceBinding
    ) -> None:
        target_key = self._store_path_key(canonical)
        if target_key in self._store_path_recovery_blocked:
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store target has an unresolved replacement transaction",
            )
        prefix = _store_recovery_journal_prefix(binding.relative_parts)
        try:
            pending = next(
                (
                    candidate
                    for directory in (canonical.parent, self.profile_root)
                    for candidate in directory.glob(f"{prefix}*.json")
                ),
                None,
            )
        except OSError as exc:
            self._store_path_recovery_blocked.add(target_key)
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store replacement recovery state could not be inspected",
            ) from exc
        if pending is not None:
            self._store_path_recovery_blocked.add(target_key)
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store target has an unresolved replacement transaction",
            )

    def _assert_no_pending_store_recovery_candidate(self, path: str | Path) -> None:
        candidate = Path(path).expanduser().absolute()
        target_key = self._store_path_key(candidate)
        if target_key in self._store_path_recovery_blocked:
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store target has an unresolved replacement transaction",
            )
        try:
            relative_parts, _binding = self._windows_store_relative_parts(candidate)
        except (OSError, ValueError, RuntimeError, PathGuardError):
            return
        prefix = _store_recovery_journal_prefix(relative_parts)
        try:
            pending = next(
                (
                    recovery_path
                    for directory in (candidate.parent, self.profile_root)
                    for recovery_path in directory.glob(f"{prefix}*.json")
                ),
                None,
            )
        except OSError as exc:
            self._store_path_recovery_blocked.add(target_key)
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store replacement recovery state could not be inspected",
            ) from exc
        if pending is not None:
            self._store_path_recovery_blocked.add(target_key)
            raise ProfileLeaseError(
                "PROFILE_STORE_RECOVERY_REQUIRED",
                "store target has an unresolved replacement transaction",
            )

    def _record_store_scope_identity_conflict(
        self, scope_state: dict[str, object]
    ) -> None:
        """Durably block reopen after an unauthorized leaf change in a scope."""
        binding = scope_state["binding"]
        if not isinstance(binding, _WindowsStoreNamespaceBinding):
            return
        canonical = binding.canonical_path
        target_key = self._store_path_key(canonical)
        thread_input_key = str(scope_state["input_target_key"])
        parent_handle = int(scope_state["parent_handle"])
        before_entries = tuple(scope_state["before_entries"])
        authorized_identity = scope_state["authorized_identity"]
        changed = False
        observed_identity = None
        marker_parent_handle = parent_handle
        marker_parent_path = Path(_windows_final_key(parent_handle))
        try:
            _current_canonical, after_entries, after_handles = _windows_walk_store_path(
                self._namespace_handle, binding.relative_parts
            )
            try:
                if len(before_entries) != len(after_entries):
                    changed = True
                else:
                    for index, (before, after) in enumerate(
                        zip(before_entries, after_entries)
                    ):
                        # ``same_entry`` compares identity, kind and link count
                        # exactly and only relaxes the spelling's case, because
                        # Windows resolves both spellings to one entry.
                        if before is None and after is None:
                            continue
                        if before is not None and before.same_entry(after):
                            continue
                        authorized_leaf = (
                            index == len(before_entries) - 1
                            and before is not None
                            and not before.is_directory
                            and after is not None
                            and not after.is_directory
                            and after.link_count == 1
                            and authorized_identity == after.identity
                        )
                        if not authorized_leaf:
                            changed = True
                    if after_entries and after_entries[-1] is not None:
                        observed_identity = after_entries[-1].identity
                expected_parent = (
                    self._namespace_identity
                    if len(binding.relative_parts) == 1
                    else before_entries[-2].identity
                    if len(before_entries) > 1 and before_entries[-2] is not None
                    else None
                )
                actual_parent = _windows_file_metadata(parent_handle)
                current_parent_identity = (
                    self._namespace_identity
                    if len(after_entries) == 1
                    else after_entries[-2].identity
                    if len(after_entries) > 1 and after_entries[-2] is not None
                    else None
                )
                if (
                    expected_parent is None
                    or actual_parent[0] != expected_parent
                    or current_parent_identity != expected_parent
                ):
                    # If the leaf parent itself changed, put the marker in the
                    # still-pinned profile root so a fresh Lease can find it.
                    marker_parent_handle = self._namespace_handle
                    marker_parent_path = self.profile_root
                    changed = True
            finally:
                for handle in reversed(after_handles):
                    _close_namespace(handle)
        except BaseException:
            changed = True

        if not changed:
            return
        self._store_path_recovery_blocked.add(target_key)
        self._store_path_recovery_blocked.add(thread_input_key)
        prefix = _store_recovery_journal_prefix(binding.relative_parts)
        try:
            if next(marker_parent_path.glob(f"{prefix}*.json"), None) is not None:
                return
        except OSError:
            pass
        expected = before_entries[-1] if before_entries else None
        transaction_id = f"{prefix}{uuid.uuid4().hex}"
        try:
            _windows_write_replacement_journal(
                marker_parent_handle,
                f"{transaction_id}.json",
                {
                    "schema": "AQN-PROFILE-STORE-REPLACEMENT-RECOVERY/1",
                    "transaction_id": transaction_id,
                    "target_parts": list(binding.relative_parts),
                    "phase": "scope-identity-conflict",
                    "expected_identity": (
                        [expected.identity[0], expected.identity[1].hex()]
                        if expected is not None
                        else None
                    ),
                    "observed_identity": (
                        [observed_identity[0], observed_identity[1].hex()]
                        if observed_identity is not None
                        else None
                    ),
                    "staged_identity": None,
                    "expected_pin": None,
                    "staged_pin": None,
                    "displaced_backup": None,
                },
            )
        except BaseException:
            # The Lease remains blocked even when the parent cannot accept a
            # durable marker; never turn an uncertain scope into success.
            return

    def _store_path_replacement_attempted(self, path: str | Path) -> bool:
        """Report whether this active target scope reached a namespace mutation."""
        target_key = self._store_path_key(Path(path).expanduser().absolute())
        thread_id = threading.get_ident()
        with self._store_binding_lock:
            return any(
                bool(state.get("replacement_attempted"))
                for state in self._store_path_scopes.get(thread_id, [])
                if state["allow_leaf_replacement"]
                and target_key in {state["target_key"], state.get("input_target_key")}
            )

    def _windows_store_relative_parts(
        self, candidate: Path
    ) -> tuple[tuple[str, ...], _WindowsStoreNamespaceBinding | None]:
        root = Path(self.profile_root).absolute()
        root_key = self._store_path_key(root)
        candidate_key = self._store_path_key(candidate)
        try:
            common = os.path.commonpath((root_key, candidate_key))
        except ValueError:
            common = ""
        if common == root_key:
            if candidate_key == root_key:
                raise ValueError("store path cannot be the leased root")
            relative = os.path.relpath(str(candidate), str(root))
            parts = tuple(Path(relative).parts)
            if not parts or any(part in {"", ".", ".."} for part in parts):
                raise ValueError("store path is not a strict descendant")
            return parts, self._store_path_bindings.get(candidate_key)

        exact = self._store_path_bindings.get(candidate_key)
        if exact is not None:
            return exact.relative_parts, exact

        seen: set[int] = set()
        matches: list[tuple[int, _WindowsStoreNamespaceBinding, tuple[str, ...]]] = []
        for binding in tuple(self._store_path_bindings.values()):
            if id(binding) in seen:
                continue
            seen.add(id(binding))
            base_key = self._store_path_key(binding.canonical_path)
            try:
                common = os.path.commonpath((base_key, candidate_key))
            except ValueError:
                continue
            if common != base_key or candidate_key == base_key:
                continue
            suffix = tuple(Path(os.path.relpath(str(candidate), str(binding.canonical_path))).parts)
            if not suffix or any(part in {"", ".", ".."} for part in suffix):
                continue
            matches.append((len(base_key), binding, suffix))
        if matches:
            _length, binding, suffix = max(matches, key=lambda item: item[0])
            return binding.relative_parts + suffix, None

        # A Windows namespace may expose the leased directory under another
        # path spelling. Admit that spelling only when an existing directory
        # ancestor has the exact pinned volume and 128-bit file ID. The suffix
        # is then walked from the lease handle, so no file authority comes
        # from the caller's alias path itself.
        if os.name == "nt" and self._namespace_identity is not None:
            assert_owned_directory(candidate.parent, allow_missing=True)
            for ancestor in (candidate.parent, *candidate.parent.parents):
                try:
                    ancestor.lstat()
                except FileNotFoundError:
                    continue
                if _windows_directory_identity(ancestor) != self._namespace_identity:
                    continue
                relative = os.path.relpath(str(candidate), str(ancestor))
                parts = tuple(Path(relative).parts)
                if (
                    not parts
                    or relative in {".", ".."}
                    or any(part in {"", ".", ".."} for part in parts)
                ):
                    raise ValueError("store path must be a strict descendant of the aliased root")
                return parts, self._store_path_bindings.get(candidate_key)
        raise ValueError("store alias was not derived from a bound path under this lease")

    def _assert_windows_binding_owner(
        self, binding: _WindowsStoreNamespaceBinding
    ) -> None:
        if (
            binding.schema != _PROFILE_STORE_NAMESPACE_SCHEMA
            or binding.lease_nonce is not self._store_binding_nonce
            or binding.owner_pid != self._pid
            or binding.owner_pid != os.getpid()
            or binding.namespace_identity != self._namespace_identity
            or self._namespace_identity is None
        ):
            raise ValueError("store namespace binding does not belong to this live lease")

    def _validate_windows_store_path(
        self, path: str | Path
    ) -> tuple[Path, _WindowsStoreNamespaceBinding, tuple[_WindowsPathEntry | None, ...], list[int]]:
        self.assert_owner()
        if not isinstance(path, (str, Path)) or not str(path):
            raise ProfileLeaseError(
                "PROFILE_STORE_PATH_INVALID", "store path must be a non-empty path"
            )
        candidate = Path(path).expanduser().absolute()
        key = self._store_path_key(candidate)
        with self._store_binding_lock:
            relative_parts, binding = self._windows_store_relative_parts(candidate)
            if binding is not None:
                self._assert_windows_binding_owner(binding)
                if binding.relative_parts != relative_parts:
                    # Windows paths are case-insensitive, so the same entry can
                    # reach this method spelled two ways: a caller that formats
                    # its own child directory name (for example a backtest id
                    # built from an ISO timestamp) may disagree with the
                    # spelling the binding recorded.  Rejecting that would make
                    # an ordinary store unusable for no safety gain -- the walk
                    # below still proves the entry by volume and 128-bit file
                    # ID.  Admit the respelling but keep the bound spelling
                    # authoritative, so the canonical handle path and every
                    # later revalidation stay byte-identical.
                    if not _same_relative_entry(binding.relative_parts, relative_parts):
                        raise ValueError(
                            "store path alias resolves to a different relative entry"
                        )
                    relative_parts = binding.relative_parts

            canonical, entries, handles = _windows_walk_store_path(
                self._namespace_handle, relative_parts
            )
            try:
                if binding is None:
                    binding = _WindowsStoreNamespaceBinding(
                        schema=_PROFILE_STORE_NAMESPACE_SCHEMA,
                        lease_nonce=self._store_binding_nonce,
                        owner_pid=self._pid,
                        namespace_identity=self._namespace_identity,
                        relative_parts=relative_parts,
                        canonical_path=canonical,
                        entries=entries,
                    )
                else:
                    if self._store_path_key(binding.canonical_path) != self._store_path_key(canonical):
                        raise ValueError("bound store entry changed its canonical handle path")
                    if len(binding.entries) != len(entries):
                        raise ValueError("bound store entry chain changed")
                    refreshed = []
                    last_index = len(binding.entries) - 1
                    for index, (expected, actual) in enumerate(
                        zip(binding.entries, entries)
                    ):
                        if expected is None:
                            refreshed.append(actual)
                        elif actual is None:
                            # SQLite creates and deletes its own "-wal"/"-shm"/
                            # "-journal" companions, so a leaf that was bound on
                            # an earlier call is routinely gone by the next one.
                            # The POSIX branch below already admits a missing
                            # leaf; treating it as an identity change here would
                            # brick every WAL-mode store after its first
                            # checkpoint.  A missing *intermediate* entry is
                            # still a real shape change and must fail closed,
                            # because that is the only thing proving the
                            # remaining components belong to this lease.
                            if index != last_index:
                                raise ValueError(
                                    "bound store entry chain changed"
                                )
                            refreshed.append(None)
                        elif not expected.same_entry(actual):
                            raise ValueError("bound store entry identity or shape changed")
                        else:
                            refreshed.append(expected)
                    binding.entries = tuple(refreshed)

                for alias in (key, self._store_path_key(canonical)):
                    previous = self._store_path_bindings.get(alias)
                    if previous is not None and previous is not binding:
                        self._assert_windows_binding_owner(previous)
                        if previous.relative_parts != binding.relative_parts:
                            raise ValueError("store alias is already bound to another entry")
                        if self._store_path_key(previous.canonical_path) != self._store_path_key(
                            binding.canonical_path
                        ):
                            raise ValueError("store alias has conflicting canonical identity")
                        if previous.entries != binding.entries:
                            raise ValueError("store alias has conflicting entry identity")
                        binding = previous
                    self._store_path_bindings[alias] = binding
                return binding.canonical_path, binding, entries, handles
            except BaseException:
                for handle in reversed(handles):
                    _close_namespace(handle)
                raise

    @contextmanager
    def _store_path_serialization_scope(self, path: str | Path):
        """Serialize profile access before taking a target path lock on Windows."""
        if os.name != "nt":
            yield
            return
        with self._store_scope_order_lock:
            target_key = self._store_path_key(Path(path).expanduser().absolute())
            with self._store_binding_lock:
                scope_lock = self._store_path_scope_locks.setdefault(
                    target_key, threading.RLock()
                )
            scope_lock.acquire()
            try:
                self.assert_owner()
                yield
            finally:
                scope_lock.release()

    @contextmanager
    def store_path_scope(
        self, path: str | Path, *, allow_leaf_replacement: bool = False
    ):
        """Keep the pinned Windows parent chain open for one bound store call."""
        self._reject_budget_store_factory_reentry()
        if os.name != "nt":
            self.assert_store_path(path)
            try:
                yield
            except BaseException:
                raise
            else:
                self.assert_store_path(path)
            return

        with self._store_path_serialization_scope(path):
            with self._windows_store_path_scope(
                path, allow_leaf_replacement=allow_leaf_replacement
            ) as canonical:
                yield canonical

    @contextmanager
    def _windows_store_path_scope(
        self, path: str | Path, *, allow_leaf_replacement: bool
    ):

        handles: list[int] = []
        try:
            self._assert_no_pending_store_recovery_candidate(path)
            canonical, binding, before_entries, handles = self._validate_windows_store_path(path)
            self._assert_no_pending_store_recovery(canonical, binding)
        except ProfileLeaseError:
            for handle in reversed(handles):
                _close_namespace(handle)
            raise
        except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
            for handle in reversed(handles):
                _close_namespace(handle)
            raise ProfileLeaseError(
                "PROFILE_STORE_PATH_INVALID",
                "store path is not a safe descendant of the leased profile root",
            ) from exc
        if (
            allow_leaf_replacement
            and before_entries
            and before_entries[-1] is not None
            and not before_entries[-1].is_directory
            and handles
            and binding.relative_parts
        ):
            _close_namespace(handles.pop())
        thread_id = threading.get_ident()
        scope_state = {
            "binding": binding,
            "target_key": self._store_path_key(canonical),
            "input_target_key": self._store_path_key(
                Path(path).expanduser().absolute()
            ),
            "before_entries": before_entries,
            "allow_leaf_replacement": allow_leaf_replacement,
            "authorized_identity": None,
            "replacement_attempted": False,
            "parent_handle": handles[-1] if handles else self._namespace_handle,
            "parent_prefix_count": min(len(handles), len(binding.relative_parts) - 1),
        }
        with self._store_binding_lock:
            self._store_path_scopes.setdefault(thread_id, []).append(scope_state)
        try:
            yield canonical
            self.assert_owner()
            with self._store_binding_lock:
                self._assert_windows_binding_owner(binding)
                try:
                    after_canonical, after_entries, after_handles = _windows_walk_store_path(
                        self._namespace_handle, binding.relative_parts
                    )
                except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "store path could not be revalidated after its operation",
                    ) from exc
                try:
                    if self._store_path_key(after_canonical) != self._store_path_key(
                        binding.canonical_path
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "store path changed its canonical handle identity",
                        )
                    if len(before_entries) != len(after_entries):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID", "store path entry chain changed"
                        )
                    for index, (before, after) in enumerate(
                        zip(before_entries, after_entries)
                    ):
                        if before is None:
                            continue
                        if after is None:
                            raise ProfileLeaseError(
                                "PROFILE_STORE_PATH_INVALID", "bound store entry disappeared"
                            )
                        if before == after:
                            continue
                        if (
                            index == len(before_entries) - 1
                            and not before.is_directory
                            and not after.is_directory
                            and after.link_count == 1
                            and scope_state["authorized_identity"] == after.identity
                        ):
                            continue
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "bound store entry changed during its operation",
                        )
                    binding.entries = after_entries
                finally:
                    for handle in reversed(after_handles):
                        _close_namespace(handle)
        except BaseException:
            if allow_leaf_replacement and before_entries:
                try:
                    self._record_store_scope_identity_conflict(scope_state)
                except BaseException:
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(canonical)
                    )
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(Path(path).expanduser().absolute())
                    )
            raise
        finally:
            with self._store_binding_lock:
                active = self._store_path_scopes.get(thread_id, [])
                active = [state for state in active if state is not scope_state]
                if active:
                    self._store_path_scopes[thread_id] = active
                else:
                    self._store_path_scopes.pop(thread_id, None)
            for handle in reversed(handles):
                _close_namespace(handle)

    def replace_store_leaf(
        self,
        target: str | Path,
        staged_path: str | Path,
        *,
        archive_path: str | Path | None = None,
    ) -> None:
        """Install a staged file and fail closed on an ambiguous namespace swap.

        The exact current thread must own a commit and a leaf-replacement scope.
        Existing targets use ReplaceFileW with pinned sibling objects and an
        atomic displaced-file receipt; ambiguous results keep a recovery journal
        and block later use rather than attempting another path-based write.
        ``archive_path`` optionally retains the displaced, verified file at an
        exact sibling path after the atomic replacement succeeds.
        """
        self.assert_owner()
        thread_id = threading.get_ident()
        with self._operation_changed:
            if self._commit_operations.get(thread_id, 0) < 1:
                raise ProfileLeaseError(
                    "PROFILE_COMMIT_SCOPE_REQUIRED",
                    "store leaf replacement requires this thread's active commit",
                )

        if os.name != "nt":
            raise ProfileLeaseError(
                "PROFILE_STORE_REPLACEMENT_UNAVAILABLE",
                "handle-relative store replacement is available only on Windows",
            )

        candidate = Path(target).expanduser().absolute()
        target_key = self._store_path_key(candidate)
        with self._store_binding_lock:
            scopes = self._store_path_scopes.get(thread_id, [])
            qualifying = [
                state
                for state in scopes
                if state["allow_leaf_replacement"]
                and state["target_key"] == target_key
            ]
            if not qualifying:
                raise ProfileLeaseError(
                    "PROFILE_STORE_SCOPE_REQUIRED",
                    "store leaf replacement requires the exact active target scope",
                )
            scope_state = qualifying[-1]
            try:
                canonical, binding, current_entries, validation_handles = (
                    self._validate_windows_store_path(candidate)
                )
            except ProfileLeaseError:
                raise
            except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
                raise ProfileLeaseError(
                    "PROFILE_STORE_PATH_INVALID",
                    "store leaf could not be validated before replacement",
                ) from exc
            finally:
                for handle in reversed(locals().get("validation_handles", [])):
                    _close_namespace(handle)
            if any(state["binding"] is not binding for state in qualifying):
                raise ProfileLeaseError(
                    "PROFILE_STORE_SCOPE_REQUIRED",
                    "active target scope does not own the current store binding",
                )
            if not binding.relative_parts or current_entries[-1] is not None and current_entries[-1].is_directory:
                raise ProfileLeaseError(
                    "PROFILE_STORE_PATH_INVALID", "store target must be a regular file leaf"
                )

            parent_handles: list[int] = []
            staged_handle = -1
            target_handle = -1
            displaced_handle = -1
            stage_probe_handle = -1
            after_handles: list[int] = []
            recovery_paths: list[Path] = []
            journal_path: Path | None = None
            preserve_recovery = False
            try:
                parent_parts = binding.relative_parts[:-1]
                parent_prefix_count = int(scope_state["parent_prefix_count"])
                if parent_prefix_count < 0 or parent_prefix_count > len(parent_parts):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "active scope does not retain a valid pinned parent prefix",
                    )
                parent_handle = int(scope_state["parent_handle"])
                expected_parent = (
                    self._namespace_identity
                    if parent_prefix_count == 0
                    else binding.entries[parent_prefix_count - 1].identity
                    if binding.entries[parent_prefix_count - 1] is not None
                    else None
                )
                parent_identity, parent_is_directory, parent_is_reparse, _ = (
                    _windows_file_metadata(parent_handle)
                )
                if (
                    expected_parent is None
                    or parent_identity != expected_parent
                    or not parent_is_directory
                    or parent_is_reparse
                    or parent_identity[0] != self._namespace_identity[0]
                ):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "active scope parent handle no longer matches the bound path",
                    )

                for index in range(parent_prefix_count, len(parent_parts)):
                    name = parent_parts[index]
                    parent_handle = _windows_open_relative(
                        parent_handle,
                        name,
                        directory=True,
                        create=False,
                        metadata_only=True,
                    )
                    parent_handles.append(parent_handle)
                    identity, is_directory, is_reparse, _ = _windows_file_metadata(
                        parent_handle
                    )
                    expected = binding.entries[index]
                    if (
                        expected is None
                        or not expected.is_directory
                        or identity != expected.identity
                        or not is_directory
                        or is_reparse
                        or identity[0] != self._namespace_identity[0]
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "replacement parent chain changed from its bound identity",
                        )

                parent_path = Path(_windows_final_key(parent_handle))
                if self._store_path_key(parent_path) != self._store_path_key(
                    binding.canonical_path.parent
                ):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "opened pinned parent does not match the bound target parent",
                    )
                stage_path = Path(staged_path).expanduser().absolute()
                if self._store_path_key(stage_path.parent) != self._store_path_key(parent_path):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "staged file is not a sibling under the pinned target parent",
                    )
                stage_name = stage_path.name
                target_name = binding.relative_parts[-1]
                archive_candidate = (
                    Path(archive_path).expanduser().absolute()
                    if archive_path is not None
                    else None
                )
                if archive_candidate is not None:
                    archive_name = archive_candidate.name
                    if (
                        self._store_path_key(archive_candidate.parent)
                        != self._store_path_key(parent_path)
                        or not archive_name
                        or archive_name in {".", ".."}
                        or archive_name.casefold()
                        in {target_name.casefold(), stage_name.casefold()}
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "archive destination must be a distinct sibling leaf",
                        )
                if stage_name.casefold() == target_name.casefold():
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "staged file must have a distinct leaf name",
                    )

                staged_handle = _windows_open_relative(
                    parent_handle,
                    stage_name,
                    directory=False,
                    create=False,
                    metadata_only=False,
                    delete_access=True,
                )
                staged_identity, staged_is_directory, staged_is_reparse, staged_links = (
                    _windows_file_metadata(staged_handle)
                )
                if (
                    staged_is_directory
                    or staged_is_reparse
                    or staged_links != 1
                    or staged_identity[0] != self._namespace_identity[0]
                    or self._store_path_key(Path(_windows_final_key(staged_handle)))
                    != self._store_path_key(parent_path / stage_name)
                ):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "staged file must be a regular, single-link file under the pinned parent",
                    )

                expected_target = current_entries[-1]
                if archive_candidate is not None and expected_target is None:
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "archive destination requires an existing bound target",
                    )
                if archive_candidate is not None:
                    try:
                        archive_handle = _windows_open_relative(
                            parent_handle,
                            archive_candidate.name,
                            directory=False,
                            create=False,
                            metadata_only=True,
                        )
                    except OSError as exc:
                        if not _windows_missing_error(exc):
                            raise
                    else:
                        _close_namespace(archive_handle)
                        raise ProfileLeaseError(
                            "PROFILE_STORE_ARCHIVE_CONFLICT",
                            "archive destination already exists",
                        )
                try:
                    target_handle = _windows_open_relative(
                        parent_handle,
                        target_name,
                        directory=False,
                        create=False,
                        # A data-access handle with no FILE_SHARE_DELETE also
                        # blocks FileRenameInformationEx POSIX replacement on
                        # this Windows build. A metadata-only handle does not.
                        metadata_only=False,
                    )
                except OSError as exc:
                    if not _windows_missing_error(exc):
                        raise
                    if expected_target is not None:
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "bound store target disappeared before replacement",
                        ) from exc
                else:
                    target_identity, target_is_directory, target_is_reparse, target_links = (
                        _windows_file_metadata(target_handle)
                    )
                    if (
                        target_is_directory
                        or target_is_reparse
                        or target_links != 1
                        or target_identity[0] != self._namespace_identity[0]
                        or expected_target is None
                        or expected_target.is_directory
                        or target_identity != expected_target.identity
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "existing store target differs from its bound identity",
                        )

                if expected_target is None:
                    # A no-replace rename is a conditional create: an external
                    # creator after this check causes the native operation to
                    # fail without replacing that new entry.
                    scope_state["replacement_attempted"] = True
                    _windows_rename_handle_relative(
                        staged_handle,
                        parent_handle,
                        target_name,
                        replace_existing=False,
                    )
                    scope_state["replacement_changed"] = True
                    if target_handle >= 0:
                        _close_namespace(target_handle)
                        target_handle = -1
                    target_handle = _windows_open_relative(
                        parent_handle,
                        target_name,
                        directory=False,
                        create=False,
                        metadata_only=True,
                    )
                    installed_identity, installed_is_directory, installed_is_reparse, installed_links = (
                        _windows_file_metadata(target_handle)
                    )
                    if (
                        installed_identity != staged_identity
                        or installed_is_directory
                        or installed_is_reparse
                        or installed_links != 1
                        or installed_identity[0] != self._namespace_identity[0]
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "installed target does not identify the exact staged file",
                        )
                    try:
                        stage_probe_handle = _windows_open_relative(
                            parent_handle,
                            stage_name,
                            directory=False,
                            create=False,
                            metadata_only=True,
                        )
                    except OSError as exc:
                        if not _windows_missing_error(exc):
                            raise
                    else:
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "staged name still exists after replacement",
                        )
                    finally:
                        if stage_probe_handle >= 0:
                            _close_namespace(stage_probe_handle)
                            stage_probe_handle = -1
                    after_canonical, after_entries, after_handles = _windows_walk_store_path(
                        self._namespace_handle, binding.relative_parts
                    )
                    if (
                        self._store_path_key(after_canonical)
                        != self._store_path_key(binding.canonical_path)
                        or len(after_entries) != len(binding.entries)
                        or after_entries[-1] is None
                        or after_entries[-1].identity != staged_identity
                        or after_entries[-1].is_directory
                        or after_entries[-1].link_count != 1
                        or any(
                            expected is not None and actual != expected
                            for expected, actual in zip(binding.entries[:-1], after_entries[:-1])
                        )
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_STORE_PATH_INVALID",
                            "replacement result or parent chain failed handle revalidation",
                        )
                    binding.entries = after_entries
                    for active_scopes in self._store_path_scopes.values():
                        for state in active_scopes:
                            if (
                                state["binding"] is binding
                                and state["target_key"]
                                == self._store_path_key(canonical)
                            ):
                                state["authorized_identity"] = staged_identity
                    return

                # Windows has no public compare-by-File-ID rename primitive.
                # Pin both expected objects and reserve the backup leaf with
                # owned hardlinks, then use ReplaceFileW's atomic displaced-file
                # backup as the receipt.
                # A mismatching receipt is preserved and poisons this target;
                # recovery never performs a second blind path replacement.
                expected_pin = parent_path / f"{_store_recovery_journal_prefix(binding.relative_parts)}{uuid.uuid4().hex}-expected"
                transaction_id = expected_pin.name.rsplit("-", 1)[0]
                stage_pin = parent_path / f"{transaction_id}-staged"
                displaced_path = (
                    archive_candidate
                    if archive_candidate is not None
                    else parent_path / f"{transaction_id}-displaced"
                )
                journal_path = parent_path / f"{transaction_id}.json"

                preserve_recovery = True
                try:
                    _windows_write_replacement_journal(
                        parent_handle,
                        journal_path.name,
                        {
                            "schema": "AQN-PROFILE-STORE-REPLACEMENT-RECOVERY/1",
                            "transaction_id": transaction_id,
                            "target_parts": list(binding.relative_parts),
                            "expected_identity": [expected_target.identity[0], expected_target.identity[1].hex()],
                            "staged_identity": [staged_identity[0], staged_identity[1].hex()],
                            "expected_pin": expected_pin.name,
                            "staged_pin": stage_pin.name,
                            "displaced_backup": displaced_path.name,
                        },
                    )
                except BaseException:
                    raise
                recovery_paths.append(journal_path)

                # Link from the checked handles, not from names that can be
                # exchanged with FileRenameInformationEx/POSIX semantics.
                _windows_create_hardlink_from_handle(
                    target_handle, parent_handle, expected_pin.name
                )
                recovery_paths.append(expected_pin)
                _windows_create_hardlink_from_handle(
                    staged_handle, parent_handle, stage_pin.name
                )
                recovery_paths.append(stage_pin)
                _windows_create_hardlink_from_handle(
                    target_handle, parent_handle, displaced_path.name
                )
                recovery_paths.append(displaced_path)
                pinned_target = _windows_file_metadata(target_handle)
                pinned_stage = _windows_file_metadata(staged_handle)
                if (
                    pinned_target[0] != expected_target.identity
                    or pinned_target[1]
                    or pinned_stage[0] != staged_identity
                    or pinned_stage[1]
                    or pinned_target[3] not in {2, 3}
                    or pinned_stage[3] not in {1, 2}
                ):
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "replacement object pins do not match their checked file IDs",
                    )
                for pin_path, expected_identity in (
                    (expected_pin, expected_target.identity),
                    (stage_pin, staged_identity),
                    (displaced_path, expected_target.identity),
                ):
                    pin_handle = _windows_open_relative(
                        parent_handle,
                        pin_path.name,
                        directory=False,
                        create=False,
                        metadata_only=True,
                    )
                    try:
                        pin_identity, pin_is_directory, pin_is_reparse, _pin_links = (
                            _windows_file_metadata(pin_handle)
                        )
                        if (
                            pin_identity != expected_identity
                            or pin_is_directory
                            or pin_is_reparse
                        ):
                            raise ProfileLeaseError(
                                "PROFILE_STORE_PATH_INVALID",
                                "replacement recovery link does not identify its checked file",
                            )
                    finally:
                        _close_namespace(pin_handle)

                _close_namespace(target_handle)
                target_handle = -1
                _close_namespace(staged_handle)
                staged_handle = -1

                scope_state["replacement_attempted"] = True
                _windows_replace_file(binding.canonical_path, stage_path, displaced_path)
                scope_state["replacement_changed"] = True

                target_handle = _windows_open_relative(
                    parent_handle,
                    target_name,
                    directory=False,
                    create=False,
                    metadata_only=True,
                )
                installed_identity, installed_is_directory, installed_is_reparse, installed_links = (
                    _windows_file_metadata(target_handle)
                )
                displaced_handle = _windows_open_relative(
                    parent_handle,
                    displaced_path.name,
                    directory=False,
                    create=False,
                    metadata_only=True,
                )
                displaced_identity, displaced_is_directory, displaced_is_reparse, _displaced_links = (
                    _windows_file_metadata(displaced_handle)
                )
                if (
                    installed_identity != staged_identity
                    or installed_is_directory
                    or installed_is_reparse
                    or installed_links != 2
                    or installed_identity[0] != self._namespace_identity[0]
                    or displaced_identity[0] != expected_target.identity[0]
                    or displaced_is_directory
                    or displaced_is_reparse
                ):
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "replacement result differs from its pinned file IDs; all objects are preserved in the recovery journal",
                    )
                if displaced_identity != expected_target.identity:
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "the displaced target was not the bound file; all objects are preserved and recovery is blocked",
                    )

                _close_namespace(displaced_handle)
                displaced_handle = -1
                # The target guard remains open while the transaction pins are
                # removed, so the installed entry cannot be exchanged during
                # validation and cleanup.
                stage_pin.unlink()
                installed_identity, installed_is_directory, installed_is_reparse, installed_links = (
                    _windows_file_metadata(target_handle)
                )
                if (
                    installed_identity != staged_identity
                    or installed_is_directory
                    or installed_is_reparse
                    or installed_links != 1
                ):
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "installed target could not be returned to a single-link identity",
                    )
                after_canonical, after_entries, after_handles = _windows_walk_store_path(
                    self._namespace_handle, binding.relative_parts
                )
                if (
                    self._store_path_key(after_canonical)
                    != self._store_path_key(binding.canonical_path)
                    or len(after_entries) != len(binding.entries)
                    or after_entries[-1] is None
                    or after_entries[-1].identity != staged_identity
                    or after_entries[-1].is_directory
                    or after_entries[-1].link_count != 1
                    or any(
                        expected is not None and actual != expected
                        for expected, actual in zip(binding.entries[:-1], after_entries[:-1])
                    )
                ):
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                    raise ProfileLeaseError(
                        "PROFILE_STORE_PATH_INVALID",
                        "replacement result or parent chain failed handle revalidation",
                    )
                expected_pin.unlink()
                if archive_candidate is None:
                    displaced_path.unlink()
                else:
                    recovery_paths = [
                        path for path in recovery_paths
                        if self._store_path_key(path)
                        != self._store_path_key(displaced_path)
                    ]
                journal_path.unlink()
                binding.entries = after_entries
                for active_scopes in self._store_path_scopes.values():
                    for state in active_scopes:
                        if (
                            state["binding"] is binding
                            and state["target_key"] == self._store_path_key(canonical)
                        ):
                            state["authorized_identity"] = staged_identity
                preserve_recovery = False
            except ProfileLeaseError:
                if preserve_recovery:
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                raise
            except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
                if preserve_recovery:
                    self._store_path_recovery_blocked.add(target_key)
                    self._store_path_recovery_blocked.add(
                        self._store_path_key(binding.canonical_path)
                    )
                raise ProfileLeaseError(
                    "PROFILE_STORE_PATH_INVALID",
                    "staged store file could not be safely installed; recovery artifacts were preserved",
                ) from exc
            finally:
                for handle in reversed(after_handles):
                    _close_namespace(handle)
                if stage_probe_handle >= 0:
                    _close_namespace(stage_probe_handle)
                if staged_handle >= 0:
                    _close_namespace(staged_handle)
                if not preserve_recovery:
                    for recovery_path in recovery_paths:
                        try:
                            recovery_path.unlink()
                        except FileNotFoundError:
                            pass
                        except OSError:
                            self._store_path_recovery_blocked.add(target_key)
                if target_handle >= 0:
                    _close_namespace(target_handle)
                for handle in reversed(parent_handles):
                    _close_namespace(handle)

    def assert_store_path(self, path: str | Path) -> Path:
        """Return a safe path bound to an exact entry below this ProfileLease.

        On Windows, each accepted path is resolved through the pinned directory
        handle and bound to this Lease's process, full volume/file ID, and exact
        relative entries. The returned handle path may use a different Windows
        namespace spelling; callers cannot supply that spelling as a new trust
        root. Store decorators revalidate this binding for every operation.
        """
        self.assert_owner()
        if os.name == "nt":
            handles: list[int] = []
            try:
                self._assert_no_pending_store_recovery_candidate(path)
                canonical, _binding, _entries, handles = self._validate_windows_store_path(path)
                self._assert_no_pending_store_recovery(canonical, _binding)
                return canonical
            except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
                if isinstance(exc, ProfileLeaseError):
                    raise
                raise ProfileLeaseError(
                    "PROFILE_STORE_PATH_INVALID",
                    "store path is not a safe descendant of the leased profile root",
                ) from exc
            finally:
                for handle in reversed(handles):
                    _close_namespace(handle)

        if not isinstance(path, (str, Path)) or not str(path):
            raise ProfileLeaseError(
                "PROFILE_STORE_PATH_INVALID", "store path must be a non-empty path"
            )
        try:
            candidate = Path(path).expanduser().absolute()
            root = Path(self.profile_root).absolute()
            lexical_root = os.path.normcase(os.path.normpath(str(root)))
            lexical_candidate = os.path.normcase(os.path.normpath(str(candidate)))
            if os.path.commonpath((lexical_root, lexical_candidate)) != lexical_root:
                raise ValueError("store path is outside the leased root")
            if lexical_candidate == lexical_root:
                raise ValueError("store path cannot be the leased root")
            assert_owned_directory(candidate.parent, allow_missing=True)
            try:
                leaf = candidate.lstat()
            except FileNotFoundError:
                pass
            else:
                if stat.S_ISDIR(leaf.st_mode):
                    assert_owned_directory(candidate)
                else:
                    assert_regular_owned_file(candidate)
            resolved = candidate.resolve(strict=False)
            resolved_text = os.path.normcase(os.path.normpath(str(resolved)))
            resolved_root = os.path.normcase(os.path.normpath(self._resolved_root))
            if (
                os.path.commonpath((resolved_root, resolved_text)) != resolved_root
                or resolved_text == resolved_root
            ):
                raise ValueError("resolved store path is not a strict root descendant")
            return Path(resolved)
        except (OSError, ValueError, RuntimeError, PathGuardError) as exc:
            if isinstance(exc, ProfileLeaseError):
                raise
            raise ProfileLeaseError(
                "PROFILE_STORE_PATH_INVALID",
                "store path is not a safe descendant of the leased profile root",
            ) from exc

    def _reject_budget_store_factory_reentry(self) -> None:
        state = getattr(self._budget_store_owner_factory_local, "state", None)
        if state is not None:
            state["violation"] = True
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT",
                "BudgetStore owner factories cannot re-enter Lease operations",
            )

    def _assert_budget_store_owner_lease_active(self) -> None:
        if self._pid != os.getpid() or self._fd < 0:
            raise ProfileLeaseError(
                "PROFILE_LEASE_NOT_OWNER", "the original ProfileLease is no longer live"
            )
        if self._lifecycle_state != "ACTIVE":
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_BUSY", "BudgetStore owners cannot be acquired during Lease close"
            )

    def _register_budget_store_owner_target(
        self, owner: object, target: str | Path
    ) -> Path:
        """Bind an original BudgetStore identity at its construction point."""
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "BudgetStore custody requires the original ProfileLease"
            )
        budget_store_type = _budget_store_class_for_instance(owner)
        if budget_store_type is None or getattr(owner, "_profile_lease", None) is not self:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_LOST", "BudgetStore owner is not bound to this exact Lease"
            )
        try:
            canonical = bind_profile_store_target(self, target)
            target_key = self._store_path_key(canonical)
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_STORE_PATH_INVALID", "BudgetStore construction target is unsafe"
            ) from exc

        factory_state = getattr(self._budget_store_owner_factory_local, "state", None)
        if factory_state is not None and factory_state.get("target_key") != target_key:
            factory_state["violation"] = True
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_FACTORY_INVALID",
                "BudgetStore owner factory attempted to bind a different target",
            )

        owner_id = id(owner)
        with self._operation_changed:
            self._assert_budget_store_owner_lease_active()
            current = self._budget_store_owner_bindings.get(owner_id)
            if current is not None and current[0]() is owner:
                if current[2] != target_key:
                    raise ProfileLeaseError(
                        "PROFILE_BUDGET_OWNER_LOST",
                        "BudgetStore identity is already bound to another target",
                    )
                return current[1]

            lease_ref = weakref.ref(self)

            def discard_binding(reference, *, _owner_id=owner_id, _lease_ref=lease_ref):
                lease = _lease_ref()
                if lease is None:
                    return
                with lease._operation_changed:
                    entry = lease._budget_store_owner_bindings.get(_owner_id)
                    if entry is not None and entry[0] is reference:
                        lease._budget_store_owner_bindings.pop(_owner_id, None)

            try:
                owner_ref = weakref.ref(owner, discard_binding)
            except TypeError as exc:
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_OWNER_LOST", "BudgetStore owner cannot be identity-bound"
                ) from exc
            self._budget_store_owner_bindings[owner_id] = (
                owner_ref, canonical, target_key,
            )
            return canonical

    def _budget_store_owner_target(self, owner: object) -> Path:
        """Return the Lease-custodied target without consulting wrapper paths."""
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "BudgetStore custody requires the original ProfileLease"
            )
        if getattr(owner, "_profile_lease", None) is not self:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_LOST", "BudgetStore owner lost its original Lease"
            )
        with self._operation_changed:
            self._assert_budget_store_owner_lease_active()
            entry = self._budget_store_owner_bindings.get(id(owner))
            if entry is None or entry[0]() is not owner:
                raise ProfileLeaseError(
                    "PROFILE_BUDGET_OWNER_LOST",
                    "BudgetStore identity has no original construction binding",
                )
            return entry[1]

    def _assert_budget_store_owner_path(
        self, owner: object, target_key: str, code: str
    ) -> None:
        if getattr(owner, "_profile_lease", None) is not self:
            raise ProfileLeaseError(code, "BudgetStore owner is not bound to this exact Lease")

        try:
            canonical_authority = self._budget_store_owner_target(owner)
        except ProfileLeaseError as exc:
            raise ProfileLeaseError(code, "BudgetStore identity lost its Lease target binding") from exc
        if self._store_path_key(canonical_authority) != target_key:
            raise ProfileLeaseError(
                code, "BudgetStore identity is not bound to the requested canonical target"
            )

        owner_target = getattr(owner, "_profile_store_target", None)
        owner_path = getattr(owner, "path", None)
        try:
            if not isinstance(owner_target, (str, Path)) or not str(owner_target):
                raise ValueError("BudgetStore owner has no valid bound target")
            if not isinstance(owner_path, (str, Path)) or not str(owner_path):
                raise ValueError("BudgetStore owner has no valid SQLite path")
            canonical_target = bind_profile_store_target(self, owner_target)
            canonical_path = bind_profile_store_target(self, owner_path)
            seal = getattr(owner, "_profile_store_target_seal", None)
            canonical_seal = None if seal is None else bind_profile_store_target(self, seal)
        except Exception as exc:
            raise ProfileLeaseError(
                code, "BudgetStore target or SQLite path is missing or unsafe"
            ) from exc

        if (
            self._store_path_key(canonical_target) != target_key
            or self._store_path_key(canonical_path) != target_key
            or (
                canonical_seal is not None
                and self._store_path_key(canonical_seal) != target_key
            )
        ):
            raise ProfileLeaseError(
                code, "BudgetStore SQLite path differs from its exact leased target"
            )

    def _assert_budget_store_owner_reference(
        self,
        owner: object,
        target_key: str,
        budget_store_type: type,
        *,
        factory_result: bool = False,
    ) -> None:
        code = (
            "PROFILE_BUDGET_OWNER_FACTORY_INVALID"
            if factory_result
            else "PROFILE_BUDGET_OWNER_LOST"
        )
        if type(owner) is not budget_store_type:
            raise ProfileLeaseError(code, "BudgetStore owner must be the exact original type")
        self._assert_budget_store_owner_path(owner, target_key, code)

    def _assert_budget_store_owner_candidate(
        self, owner: object, target: Path, target_key: str, budget_store_type: type
    ) -> None:
        self._assert_budget_store_owner_reference(
            owner, target_key, budget_store_type, factory_result=True
        )
        try:
            canonical_owner_target = bind_profile_store_target(
                self, getattr(owner, "_profile_store_target")
            )
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_FACTORY_INVALID",
                "BudgetStore owner factory returned an unsafe target",
            ) from exc
        if self._store_path_key(canonical_owner_target) != target_key:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_FACTORY_INVALID",
                "BudgetStore owner factory returned a different canonical target",
            )

    def get_or_create_budget_store_owner(
        self, target: Path, *, factory: Callable[[Path], "BudgetStore"]
    ) -> "BudgetStore":
        """Retain one exact, in-memory BudgetStore owner per canonical target.

        ``factory`` is an internal pure-allocation callback.  It must use the
        original ``BudgetStore.__new__`` and set only its minimum in-memory
        lease/target fields; it must not initialize a database or call out.
        """
        self._reject_budget_store_factory_reentry()
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "BudgetStore custody requires the original ProfileLease"
            )
        if not callable(factory):
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_FACTORY_INVALID", "BudgetStore owner factory is not callable"
            )

        with self.operation():
            canonical = bind_profile_store_target(self, target)
            target_key = self._store_path_key(canonical)
            with self.store_path_scope(canonical):
                budget_store_type = _budget_store_class()
                while True:
                    with self._operation_changed:
                        self._assert_budget_store_owner_lease_active()
                        owner = self._budget_store_owners.get(target_key)
                        if owner is None:
                            lifecycle_nonce = self._lifecycle_nonce
                            lifecycle_seal = self._lifecycle_owner_seal
                            lifecycle_generation = self._lifecycle_generation

                    if owner is not None:
                        try:
                            self._assert_budget_store_owner_reference(
                                owner, target_key, budget_store_type
                            )
                        except ProfileLeaseError:
                            with self._operation_changed:
                                if self._budget_store_owners.get(target_key) is owner:
                                    self._budget_store_owners.pop(target_key, None)
                            raise
                        with self._operation_changed:
                            self._assert_budget_store_owner_lease_active()
                            if self._budget_store_owners.get(target_key) is owner:
                                return owner
                        continue

                    factory_state = {"target_key": target_key, "violation": False}
                    self._budget_store_owner_factory_local.state = factory_state
                    try:
                        candidate = factory(canonical)
                        if factory_state["violation"]:
                            raise ProfileLeaseError(
                                "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT",
                                "BudgetStore owner factory attempted a Lease operation",
                            )
                        self._assert_budget_store_owner_candidate(
                            candidate, canonical, target_key, budget_store_type
                        )
                        with self._operation_changed:
                            if factory_state["violation"]:
                                raise ProfileLeaseError(
                                    "PROFILE_BUDGET_OWNER_FACTORY_REENTRANT",
                                    "BudgetStore owner factory attempted a Lease operation",
                                )
                            if (
                                self._pid != os.getpid()
                                or self._fd < 0
                                or self._lifecycle_state != "ACTIVE"
                                or self._lifecycle_nonce != lifecycle_nonce
                                or self._lifecycle_owner_seal is not lifecycle_seal
                                or self._lifecycle_generation != lifecycle_generation
                            ):
                                raise ProfileLeaseError(
                                    "PROFILE_LEASE_CLOSE_BUSY",
                                    "ProfileLease changed while the BudgetStore owner was allocated",
                                )
                            owner = self._budget_store_owners.setdefault(
                                target_key, candidate
                            )

                        try:
                            self._assert_budget_store_owner_reference(
                                owner,
                                target_key,
                                budget_store_type,
                                factory_result=(owner is candidate),
                            )
                        except ProfileLeaseError:
                            with self._operation_changed:
                                if self._budget_store_owners.get(target_key) is owner:
                                    self._budget_store_owners.pop(target_key, None)
                            raise

                        with self._operation_changed:
                            if (
                                self._pid != os.getpid()
                                or self._fd < 0
                                or self._lifecycle_state != "ACTIVE"
                                or self._lifecycle_nonce != lifecycle_nonce
                                or self._lifecycle_owner_seal is not lifecycle_seal
                                or self._lifecycle_generation != lifecycle_generation
                            ):
                                if self._budget_store_owners.get(target_key) is owner:
                                    self._budget_store_owners.pop(target_key, None)
                                raise ProfileLeaseError(
                                    "PROFILE_LEASE_CLOSE_BUSY",
                                    "ProfileLease changed while the BudgetStore owner was validated",
                                )
                            if self._budget_store_owners.get(target_key) is owner:
                                return owner
                    finally:
                        if getattr(self._budget_store_owner_factory_local, "state", None) is factory_state:
                            del self._budget_store_owner_factory_local.state

    def _discard_in_child(self) -> None:
        global _LIVE_LEASES_LOCK, _LIVE_LEASES
        self._invalidate_lifecycle_in_child()
        fd, self._fd = self._fd, -1
        namespace_handle, self._namespace_handle = self._namespace_handle, -1
        _close_handles(fd, namespace_handle)
        _LIVE_LEASES_LOCK = threading.RLock()
        _LIVE_LEASES = {}
        # A fork may copy a mutex while another vanished thread owns it.  The
        # child has no lease authority and needs a fresh local mutex so even a
        # cleanup call cannot deadlock on that inherited state.
        self._close_lock = threading.RLock()
        self._operation_changed = threading.Condition(self._close_lock)
        self._active_operations = {}
        self._commit_operations = {}
        self._store_binding_lock = threading.RLock()
        self._store_path_bindings = {}
        self._store_path_scopes = {}
        self._store_path_recovery_blocked = set()
        self._store_path_scope_locks = {}
        self._store_scope_order_lock = threading.RLock()
        self._budget_store_owners = {}
        self._budget_store_owner_bindings = {}
        self._budget_store_owner_factory_local = threading.local()
        self._sqlite_connection_lock = threading.RLock()
        self._sqlite_connection_scopes = {}
        self._sqlite_snapshot_connection_scopes = {}
        self._sqlite_connection_target_local = threading.local()
        self._snapshot_state = self._SNAPSHOT_OPEN
        self._snapshot_generation = 0
        self._snapshot_lease_nonce = object()
        self._snapshot_barrier_owner = None
        self._active_snapshot_cut = None
        self._child_family_nonce = object()
        self._active_child_profiles = {}
        self._family_admission = None
        self._close_lease_nonce = object()
        self._close_generation_sequence = 0
        self._close_generation = None
        self._close_id = None
        self._close_ticket = None
        self._close_state = None
        self._close_unlock_confirmed = False
        self._close_fd_identity = None
        self._close_namespace_identity = None

    def holds_scope(self, thread_id: int | None = None) -> bool:
        """Whether the given thread already holds one of this Lease's scopes.

        Callers that are nested inside a Lease scope use this to skip their own
        in-process mutexes.  The Lease scope already excludes every other
        writer of the same profile, so taking another mutex on top of it can
        only invert the lock order against a thread that holds that mutex while
        waiting for the same Lease scope.
        """
        return self._thread_has_lease_scope(
            threading.get_ident() if thread_id is None else thread_id
        )

    @contextmanager
    def operation(self):
        """Keep another thread from releasing this lease mid-operation."""
        self._reject_budget_store_factory_reentry()
        thread_id = threading.get_ident()
        with self._operation_changed:
            if self._bounded_close_active() and not self._thread_has_lease_scope(thread_id):
                raise ProfileLeaseError(
                    "PROFILE_LEASE_CLOSE_BUSY", "lease close generation is active"
                )
            self.assert_owner()
            if self._snapshot_state != self._SNAPSHOT_OPEN and not (
                self._active_operations.get(thread_id, 0)
                or self._commit_operations.get(thread_id, 0)
            ):
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "profile snapshot barrier is active"
                )
            self._active_operations[thread_id] = self._active_operations.get(thread_id, 0) + 1
        try:
            yield
        finally:
            with self._operation_changed:
                remaining = self._active_operations.get(thread_id, 0) - 1
                if remaining:
                    self._active_operations[thread_id] = remaining
                else:
                    self._active_operations.pop(thread_id, None)
                self._operation_changed.notify_all()

    @contextmanager
    def commit_operation(self):
        """Fence a durable commit and reject new commits during a snapshot cut."""
        self._reject_budget_store_factory_reentry()
        thread_id = threading.get_ident()
        with self._operation_changed:
            if self._bounded_close_active() and not self._thread_has_lease_scope(thread_id):
                raise ProfileLeaseError(
                    "PROFILE_LEASE_CLOSE_BUSY", "lease close generation is active"
                )
            self.assert_owner()
            if self._snapshot_state != self._SNAPSHOT_OPEN and not (
                self._active_operations.get(thread_id, 0)
                or self._commit_operations.get(thread_id, 0)
            ):
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "profile snapshot barrier is active"
                )
            self._commit_operations[thread_id] = self._commit_operations.get(thread_id, 0) + 1
        try:
            yield
        finally:
            with self._operation_changed:
                remaining = self._commit_operations.get(thread_id, 0) - 1
                if remaining:
                    self._commit_operations[thread_id] = remaining
                else:
                    self._commit_operations.pop(thread_id, None)
                self._operation_changed.notify_all()

    @contextmanager
    def sqlite_connection_scope(self, target: str | Path | None = None):
        """Serialize SQLite lifetimes under the shared path/SQLite lock-order gate.

        The caller must already hold this exact Lease's operation() or
        commit_operation() scope. The re-entrant profile gate is acquired before
        the SQLite mutex and before target validation. Windows path scopes acquire
        the same gate before their per-target RLock. This prevents one thread from
        holding SQLite while waiting for a path lock held by a thread waiting for
        SQLite. The gate and SQLite mutex span only store/connection lifetimes,
        never model/provider work; namespace and target fences remain unchanged.
        """
        self._reject_budget_store_factory_reentry()
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "SQLite access requires the original ProfileLease"
            )
        thread_id = threading.get_ident()
        with self._operation_changed:
            self.assert_owner()
            if not self._thread_has_lease_scope(thread_id):
                raise ProfileLeaseError(
                    "PROFILE_SQLITE_SCOPE_REQUIRED",
                    "SQLite connections must be opened inside the original Lease operation",
                )
        with self._store_scope_order_lock:
            canonical_target = (
                None if target is None else self.assert_store_path(target)
            )
            self._sqlite_connection_lock.acquire()
            counted = False
            target_stack = None
            target_pushed = False
            try:
                with self._operation_changed:
                    self.assert_owner()
                    if not self._thread_has_lease_scope(thread_id):
                        raise ProfileLeaseError(
                            "PROFILE_SQLITE_SCOPE_REQUIRED",
                            "Lease operation ended before SQLite connection scope began",
                        )
                    self._sqlite_connection_scopes[thread_id] = (
                        self._sqlite_connection_scopes.get(thread_id, 0) + 1
                    )
                    counted = True
                target_stack = getattr(
                    self._sqlite_connection_target_local, "targets", None
                )
                if target_stack is None:
                    target_stack = []
                    self._sqlite_connection_target_local.targets = target_stack
                target_stack.append(canonical_target)
                target_pushed = True
                yield
            finally:
                if target_pushed:
                    target_stack.pop()
                    if not target_stack:
                        del self._sqlite_connection_target_local.targets
                try:
                    self._sqlite_connection_lock.release()
                finally:
                    if counted:
                        with self._operation_changed:
                            remaining = self._sqlite_connection_scopes.get(thread_id, 0) - 1
                            if remaining:
                                self._sqlite_connection_scopes[thread_id] = remaining
                            else:
                                self._sqlite_connection_scopes.pop(thread_id, None)
                            self._operation_changed.notify_all()

    @contextmanager
    def snapshot_cut_sqlite_connection_scope(
        self, cut: object, *, target: str | Path
    ):
        """Keep SQLite inside its frozen cut under the shared store lock order."""
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "SQLite access requires the original ProfileLease"
            )
        self.assert_snapshot_cut(cut)
        thread_id = threading.get_ident()
        with self._store_scope_order_lock:
            canonical_target = self.assert_store_path(target)
            self._sqlite_connection_lock.acquire()
            counted = False
            target_stack = None
            target_pushed = False
            try:
                with self._operation_changed:
                    self.assert_snapshot_cut(cut)
                    self._sqlite_connection_scopes[thread_id] = (
                        self._sqlite_connection_scopes.get(thread_id, 0) + 1
                    )
                    self._sqlite_snapshot_connection_scopes[thread_id] = (
                        self._sqlite_snapshot_connection_scopes.get(thread_id, 0) + 1
                    )
                    counted = True
                target_stack = getattr(
                    self._sqlite_connection_target_local, "targets", None
                )
                if target_stack is None:
                    target_stack = []
                    self._sqlite_connection_target_local.targets = target_stack
                target_stack.append(canonical_target)
                target_pushed = True
                self.assert_snapshot_cut(cut)
                yield canonical_target
                self.assert_snapshot_cut(cut)
            finally:
                if target_pushed:
                    target_stack.pop()
                    if not target_stack:
                        del self._sqlite_connection_target_local.targets
                try:
                    self._sqlite_connection_lock.release()
                finally:
                    if counted:
                        with self._operation_changed:
                            for scopes in (
                                self._sqlite_connection_scopes,
                                self._sqlite_snapshot_connection_scopes,
                            ):
                                remaining = scopes.get(thread_id, 0) - 1
                                if remaining:
                                    scopes[thread_id] = remaining
                                else:
                                    scopes.pop(thread_id, None)
                            self._operation_changed.notify_all()

    def _sqlite_connection_scope_state_for_current_thread(
        self,
    ) -> tuple[bool, Path | None]:
        """Return whether a scope is active and its innermost explicit target."""
        self._reject_budget_store_factory_reentry()
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "SQLite target custody requires the original ProfileLease"
            )
        thread_id = threading.get_ident()
        with self._operation_changed:
            active = self._sqlite_connection_scopes.get(thread_id, 0) > 0
        if not active:
            return False, None
        target_stack = getattr(
            self._sqlite_connection_target_local, "targets", ()
        )
        if not target_stack:
            raise ProfileLeaseError(
                "PROFILE_SQLITE_SCOPE_INVALID", "SQLite scope target stack is missing"
            )
        for target in reversed(target_stack):
            if target is not None:
                return True, target
        return True, None

    def _sqlite_connection_target_for_current_thread(self) -> Path:
        """Return the innermost exact target admitted for this thread."""
        self._reject_budget_store_factory_reentry()
        if type(self) is not ProfileLease:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED",
                "SQLite target custody requires the original ProfileLease",
            )
        active, target = self._sqlite_connection_scope_state_for_current_thread()
        if active and target is not None:
            return target
        raise ProfileLeaseError(
            "PROFILE_SQLITE_SCOPE_REQUIRED",
            "BudgetStore connections require an explicit SQLite scope target",
        )

    def _bounded_close_active(self) -> bool:
        return self._close_generation is not None and self._close_state != "RELEASED"

    def _raise_if_bounded_close_active(self) -> None:
        if self._bounded_close_active():
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_BUSY", "lease close generation is active"
            )

    def _thread_has_lease_scope(self, thread_id: int) -> bool:
        return bool(
            self._active_operations.get(thread_id, 0)
            or self._commit_operations.get(thread_id, 0)
        )

    def _other_thread_scopes_active(self, thread_id: int) -> bool:
        return any(owner != thread_id for owner in self._active_operations) or any(
            owner != thread_id for owner in self._commit_operations
        ) or any(owner != thread_id for owner in self._sqlite_connection_scopes)

    def _close_counts(self) -> tuple[int, int]:
        return sum(self._active_operations.values()), sum(self._commit_operations.values())

    def _close_attempt(
        self,
        state: str,
        close_id: str,
        generation: int | None,
        ticket: CloseTicket | None,
        reason_code: str | None,
    ) -> CloseAttempt:
        active_operations, active_commits = self._close_counts()
        return CloseAttempt(
            state=state,
            close_id=close_id,
            generation=generation,
            ticket=ticket,
            active_operations=active_operations,
            active_commits=active_commits,
            reason_code=reason_code,
        )

    @staticmethod
    def _validated_close_id(value: object) -> str:
        try:
            if type(value) is not str or str(uuid.UUID(value)) != value:
                raise ValueError("non-canonical UUID")
        except (ValueError, AttributeError, TypeError) as exc:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID",
                "close_id must be a lowercase canonical UUID",
            ) from exc
        return value

    @staticmethod
    def _bounded_close_timeout(value: object) -> float:
        if type(value) not in {int, float}:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID",
                "timeout must be finite and in (0, 60]",
            )
        try:
            seconds = float(value)
        except (OverflowError, TypeError, ValueError) as exc:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID",
                "timeout must be finite and in (0, 60]",
            ) from exc
        if not math.isfinite(seconds) or seconds <= 0.0 or seconds > 60.0:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_ARGUMENT_INVALID",
                "timeout must be finite and in (0, 60]",
            )
        return seconds

    def _validate_close_ticket(self, ticket: object) -> CloseTicket:
        if self._pid != os.getpid() or type(ticket) is not CloseTicket:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_TICKET_INVALID", "close ticket is invalid for this process"
            )
        if self._close_ticket is not ticket:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_TICKET_INVALID", "close ticket was not issued for this generation"
            )
        assert isinstance(ticket, CloseTicket)
        try:
            ticket_lease_ref = ticket._lease_ref
            ticket_nonce = ticket._lease_nonce
            ticket_owner_pid = ticket._owner_pid
            ticket_close_id = ticket._close_id
            ticket_generation = ticket._generation
            ticket_lease = ticket_lease_ref()
        except Exception as exc:
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_TICKET_INVALID", "close ticket is invalid"
            ) from exc
        if (
            ticket_lease is not self
            or ticket_nonce is not self._close_lease_nonce
            or ticket_owner_pid != self._pid
            or ticket_close_id != self._close_id
            or ticket_generation != self._close_generation
        ):
            raise ProfileLeaseError(
                "PROFILE_LEASE_CLOSE_TICKET_INVALID", "close ticket is stale or belongs to another lease"
            )
        return ticket

    def _close_attempt_for_ticket(self, close_id: str, ticket: CloseTicket) -> CloseAttempt:
        if self._close_state == "RELEASED":
            self._complete_lifecycle_close("CLOSED")
            return self._close_attempt(
                "RELEASED", close_id, self._close_generation, None, None
            )
        if self._close_state == "RELEASE_UNCERTAIN":
            self._complete_lifecycle_close("RELEASE_UNCERTAIN")
            return self._close_attempt(
                "RELEASE_UNCERTAIN",
                close_id,
                self._close_generation,
                ticket,
                "PROFILE_LEASE_RELEASE_UNCERTAIN",
            )
        active_operations, active_commits = self._close_counts()
        if active_operations or active_commits or self._sqlite_connection_scopes:
            return self._close_attempt(
                "BUSY", close_id, self._close_generation, ticket, "PROFILE_LEASE_DRAIN_PENDING"
            )
        return self._close_attempt(
            "READY_TO_RELEASE", close_id, self._close_generation, ticket, None
        )

    def begin_close_bounded(
        self, *, close_id: str, timeout_seconds: int | float
    ) -> CloseAttempt:
        self._reject_budget_store_factory_reentry()
        close_id = self._validated_close_id(close_id)
        timeout = self._bounded_close_timeout(timeout_seconds)
        deadline = time.monotonic() + timeout
        caller = threading.get_ident()

        with self._operation_changed:
            if self._pid != os.getpid():
                raise ProfileLeaseError(
                    "PROFILE_LEASE_NOT_OWNER", "lease is not owned by this process"
                )
            if self._close_generation is not None:
                if self._close_state == "RELEASED":
                    if close_id == self._close_id:
                        return self._close_attempt(
                            "RELEASED", close_id, self._close_generation, None, None
                        )
                    return self._close_attempt(
                        "CLOSED_ALREADY",
                        close_id,
                        self._close_generation,
                        None,
                        "PROFILE_LEASE_ALREADY_RELEASED",
                    )
                if close_id != self._close_id:
                    raise ProfileLeaseError(
                        "PROFILE_LEASE_CLOSE_IN_PROGRESS",
                        "a different bounded close generation is active",
                    )
                ticket = self._close_ticket
                if ticket is None:
                    raise ProfileLeaseError(
                        "PROFILE_LEASE_CLOSE_TICKET_INVALID", "active close generation has no ticket"
                    )
                if self._close_state == "RELEASE_UNCERTAIN" or self._thread_has_lease_scope(caller):
                    return self._close_attempt_for_ticket(close_id, ticket)
            else:
                if self._fd < 0:
                    return self._close_attempt(
                        "CLOSED_ALREADY", close_id, None, None, "PROFILE_LEASE_ALREADY_RELEASED"
                    )
                if self._thread_has_lease_scope(caller):
                    return self._close_attempt(
                        "BUSY_SELF", close_id, None, None, "LEASE_CALLER_OWNS_SCOPE"
                    )
                if self._snapshot_state != self._SNAPSHOT_OPEN:
                    return self._close_attempt(
                        "BUSY_SNAPSHOT", close_id, None, None, "PROFILE_SNAPSHOT_BUSY"
                    )
                self.assert_owner()
                fd_identity = _identity(os.fstat(self._fd))
                namespace_identity = (
                    self._root_identity if self._namespace_handle >= 0 else None
                )
                self._close_generation_sequence += 1
                generation = self._close_generation_sequence
                ticket = CloseTicket(
                    _CLOSE_TICKET_FACTORY_KEY, self, self._pid, close_id, generation
                )
                self._close_generation = generation
                self._close_id = close_id
                self._close_ticket = ticket
                self._close_state = "FENCED"
                self._close_unlock_confirmed = False
                self._close_fd_identity = fd_identity
                self._close_namespace_identity = namespace_identity
                self._begin_lifecycle_close()
                self._operation_changed.notify_all()

            ticket = self._close_ticket
            assert ticket is not None
            if self._close_state == "RELEASE_UNCERTAIN":
                return self._close_attempt_for_ticket(close_id, ticket)
            if self._thread_has_lease_scope(caller):
                return self._close_attempt_for_ticket(close_id, ticket)

            while (
                self._active_operations
                or self._commit_operations
                or self._sqlite_connection_scopes
            ):
                remaining = deadline - time.monotonic()
                if remaining <= 0.0:
                    return self._close_attempt_for_ticket(close_id, ticket)
                self._operation_changed.wait(remaining)
                if self._pid != os.getpid():
                    raise ProfileLeaseError(
                        "PROFILE_LEASE_NOT_OWNER", "lease is not owned by this process"
                    )
                if self._close_state == "RELEASED":
                    return self._close_attempt(
                        "RELEASED", close_id, self._close_generation, None, None
                    )
                if self._snapshot_state != self._SNAPSHOT_OPEN:
                    raise ProfileLeaseError(
                        "PROFILE_SNAPSHOT_BUSY", "snapshot barrier overlaps close generation"
                    )
            return self._close_attempt_for_ticket(close_id, ticket)

    def close_attempt_status(self, ticket: CloseTicket) -> CloseAttempt:
        with self._operation_changed:
            ticket = self._validate_close_ticket(ticket)
            if self._snapshot_state != self._SNAPSHOT_OPEN and self._close_state != "RELEASED":
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "snapshot barrier overlaps close generation"
                )
            return self._close_attempt_for_ticket(ticket._close_id, ticket)

    def _bounded_fd_still_original(self) -> bool | None:
        if self._fd < 0 or self._close_fd_identity is None:
            return False
        try:
            return (
                _identity(os.fstat(self._fd)) == self._close_fd_identity
                and (
                    os.name != "nt"
                    or _windows_fd_file_identity(self._fd) == self._lease_file_identity
                )
            )
        except OSError as exc:
            if exc.errno == errno.EBADF:
                return False
            return None

    def _bounded_namespace_still_original(self) -> bool | None:
        if self._namespace_handle < 0 or self._close_namespace_identity is None:
            return False
        if os.name == "nt":
            try:
                return (
                    _windows_file_metadata(self._namespace_handle)[0]
                    == self._namespace_identity
                    and _windows_final_key(self._namespace_handle) == self._resolved_root
                )
            except OSError as exc:
                if getattr(exc, "winerror", None) == 6 or exc.errno in {6, errno.EBADF}:
                    return False
                return None
        try:
            return _identity(os.fstat(self._namespace_handle)) == self._close_namespace_identity
        except OSError as exc:
            if exc.errno == errno.EBADF:
                return False
            return None

    def finish_close(self, ticket: CloseTicket) -> CloseAttempt:
        self._reject_budget_store_factory_reentry()
        with self._operation_changed:
            ticket = self._validate_close_ticket(ticket)
            if self._close_state == "RELEASED":
                self._complete_lifecycle_close("CLOSED")
                return self._close_attempt(
                    "RELEASED", ticket._close_id, self._close_generation, None, None
                )
            if self._snapshot_state != self._SNAPSHOT_OPEN:
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "snapshot barrier overlaps close generation"
                )
            if any(self._close_counts()) or self._sqlite_connection_scopes:
                return self._close_attempt_for_ticket(ticket._close_id, ticket)

            if not self._close_unlock_confirmed:
                self.assert_owner()
                try:
                    _unlock(self._fd)
                except Exception:
                    self._close_state = "RELEASE_UNCERTAIN"
                    return self._close_attempt_for_ticket(ticket._close_id, ticket)
                self._close_unlock_confirmed = True

            if self._fd >= 0:
                still_original = self._bounded_fd_still_original()
                if still_original is False:
                    self._fd = -1
                elif still_original is None:
                    self._close_state = "RELEASE_UNCERTAIN"
                    return self._close_attempt_for_ticket(ticket._close_id, ticket)
                else:
                    try:
                        os.close(self._fd)
                    except Exception:
                        still_original = self._bounded_fd_still_original()
                        if still_original is False:
                            self._fd = -1
                        else:
                            self._close_state = "RELEASE_UNCERTAIN"
                            return self._close_attempt_for_ticket(ticket._close_id, ticket)
                    else:
                        self._fd = -1

            if self._namespace_handle >= 0:
                still_original = self._bounded_namespace_still_original()
                if still_original is False:
                    self._namespace_handle = -1
                elif still_original is None:
                    self._close_state = "RELEASE_UNCERTAIN"
                    return self._close_attempt_for_ticket(ticket._close_id, ticket)
                else:
                    try:
                        _close_namespace(self._namespace_handle)
                    except Exception:
                        still_original = self._bounded_namespace_still_original()
                        if still_original is False:
                            self._namespace_handle = -1
                        else:
                            self._close_state = "RELEASE_UNCERTAIN"
                            return self._close_attempt_for_ticket(ticket._close_id, ticket)
                    else:
                        self._namespace_handle = -1

            if self._fd < 0 and self._namespace_handle < 0:
                self._close_state = "RELEASED"
                self._complete_lifecycle_close("CLOSED")
                _unregister_live_lease(self)
                self._operation_changed.notify_all()
                return self._close_attempt(
                    "RELEASED", ticket._close_id, self._close_generation, None, None
                )
            self._close_state = "RELEASE_UNCERTAIN"
            return self._close_attempt_for_ticket(ticket._close_id, ticket)

    @staticmethod
    def _snapshot_timeout(value: object) -> float:
        if type(value) not in {int, float}:
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_TIMEOUT_INVALID", "timeout must be finite and in (0, 60]"
            )
        try:
            seconds = float(value)
        except (OverflowError, TypeError, ValueError) as exc:
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_TIMEOUT_INVALID", "timeout must be finite and in (0, 60]"
            ) from exc
        if not math.isfinite(seconds) or seconds <= 0.0 or seconds > 60.0:
            raise ProfileLeaseError(
                "PROFILE_SNAPSHOT_TIMEOUT_INVALID", "timeout must be finite and in (0, 60]"
            )
        return seconds

    @contextmanager
    def snapshot_barrier(self, timeout_seconds: float = 30.0):
        """Drain admitted profile operations and yield an active immutable cut token.

        The gate only covers callers that enter this lease's operation or commit
        contexts. It is a primitive for a later whole-profile inventory, not a
        claim that every profile writer already uses the gate.
        """
        self._reject_budget_store_factory_reentry()
        timeout = self._snapshot_timeout(timeout_seconds)
        caller = threading.get_ident()
        with self._operation_changed:
            if (
                self._snapshot_state != self._SNAPSHOT_OPEN
                or self._active_operations.get(caller, 0)
                or self._commit_operations.get(caller, 0)
                or self._sqlite_connection_scopes.get(caller, 0)
            ):
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "snapshot barrier is nested or already active"
                )
            self.assert_owner()
        # Persist the deny-only family marker before draining.  Any direct
        # nested acquire that passed its first check must recheck after taking
        # its child OS lock, while old independent holders are detected below.
        self._ensure_child_family_marker()
        thread_id = caller
        deadline = time.monotonic() + timeout
        cut: _ProfileSnapshotCut | None = None

        with self._operation_changed:
            if self._bounded_close_active():
                raise ProfileLeaseError(
                    "PROFILE_LEASE_CLOSE_BUSY", "lease close generation is active"
                )
            self.assert_owner()
            if (
                self._snapshot_state != self._SNAPSHOT_OPEN
                or self._active_operations.get(thread_id, 0)
                or self._commit_operations.get(thread_id, 0)
                or self._sqlite_connection_scopes.get(thread_id, 0)
            ):
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "snapshot barrier is nested or already active"
                )
            self._snapshot_generation += 1
            generation = self._snapshot_generation
            self._snapshot_state = self._SNAPSHOT_DRAINING
            self._snapshot_barrier_owner = thread_id
            self._operation_changed.notify_all()
            try:
                while (
                    self._active_operations
                    or self._commit_operations
                    or self._sqlite_connection_scopes
                ):
                    remaining = deadline - time.monotonic()
                    if remaining <= 0.0:
                        raise ProfileLeaseError(
                            "PROFILE_SNAPSHOT_TIMEOUT", "profile operations did not drain in time"
                        )
                    notified = self._operation_changed.wait(remaining)
                    self.assert_owner()
                    if not notified and (
                        self._active_operations
                        or self._commit_operations
                        or self._sqlite_connection_scopes
                    ):
                        raise ProfileLeaseError(
                            "PROFILE_SNAPSHOT_TIMEOUT", "profile operations did not drain in time"
                        )
                self.assert_owner()
                self._assert_child_family_quiescent()
                self._snapshot_state = self._SNAPSHOT_FROZEN
                cut = _ProfileSnapshotCut(self, generation, thread_id)
                self._active_snapshot_cut = cut
            except BaseException:
                self._snapshot_state = self._SNAPSHOT_OPEN
                self._snapshot_barrier_owner = None
                self._active_snapshot_cut = None
                self._operation_changed.notify_all()
                raise

        try:
            yield cut
        finally:
            with self._operation_changed:
                if self._active_snapshot_cut is cut:
                    self._active_snapshot_cut = None
                    self._snapshot_barrier_owner = None
                    self._snapshot_state = self._SNAPSHOT_OPEN
                    self._operation_changed.notify_all()

    def assert_snapshot_cut(self, cut: object) -> None:
        """Validate that cut is this thread's currently frozen lease capability."""
        thread_id = threading.get_ident()
        with self._operation_changed:
            snapshot_scopes = self._sqlite_snapshot_connection_scopes.get(thread_id, 0)
            sqlite_scopes_are_cut_local = (
                not self._sqlite_connection_scopes
                or (
                    snapshot_scopes > 0
                    and self._sqlite_connection_scopes == {thread_id: snapshot_scopes}
                )
            )
            if (
                type(cut) is not _ProfileSnapshotCut
                or self._snapshot_state != self._SNAPSHOT_FROZEN
                or self._active_snapshot_cut is not cut
                or self._snapshot_barrier_owner != thread_id
                or cut.owner_thread_id != thread_id
                or cut._lease_nonce is not self._snapshot_lease_nonce
                or cut._fd != self._fd
                or cut._lease_file_identity != self._lease_file_identity
                or cut._namespace_handle != self._namespace_handle
                or cut._namespace_identity != self._namespace_identity
                or cut._root_identity != self._root_identity
                or cut._resolved_root != self._resolved_root
                or cut._profile_root != self.profile_root
                or cut._lock_path != self.lock_path
                or cut.generation != self._snapshot_generation
                or self._active_operations
                or self._commit_operations
                or not sqlite_scopes_are_cut_local
            ):
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_CUT_INVALID", "snapshot cut is not active for this lease"
                )
            self.assert_owner()
            self._assert_child_family_quiescent()

    def close(self) -> None:
        self._reject_budget_store_factory_reentry()
        if self._pid != os.getpid():
            self._discard_in_child()
            return
        with self._operation_changed:
            self._raise_if_bounded_close_active()
            caller = threading.get_ident()
            if self._snapshot_state != self._SNAPSHOT_OPEN:
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "lease cannot close during a snapshot barrier"
                )
            if self._commit_operations.get(caller, 0):
                raise ProfileLeaseError(
                    "PROFILE_LEASE_BUSY", "lease cannot close during a durable commit"
                )
            if self._sqlite_connection_scopes.get(caller, 0):
                raise ProfileLeaseError(
                    "PROFILE_LEASE_BUSY", "lease cannot close while a SQLite connection is open"
                )
            # Once all immediate rejection checks pass, this is a genuine close
            # intent. Keep it visible even if a later wait/recheck is interrupted.
            self._begin_lifecycle_close()
            while self._other_thread_scopes_active(caller):
                self._operation_changed.wait()
                self._raise_if_bounded_close_active()
                if self._snapshot_state != self._SNAPSHOT_OPEN:
                    raise ProfileLeaseError(
                        "PROFILE_SNAPSHOT_BUSY", "lease cannot close during a snapshot barrier"
                    )
            # A barrier can enter while close waits, because Condition.wait
            # releases the mutex. Recheck under the same mutex immediately
            # before invalidating the descriptor so a successful cut keeps its
            # original OS lease throughout.
            self._raise_if_bounded_close_active()
            if self._snapshot_state != self._SNAPSHOT_OPEN:
                raise ProfileLeaseError(
                    "PROFILE_SNAPSHOT_BUSY", "lease cannot close during a snapshot barrier"
                )
            if self._fd < 0:
                if self._namespace_handle >= 0:
                    namespace_handle, self._namespace_handle = self._namespace_handle, -1
                    try:
                        _close_namespace(namespace_handle)
                    except BaseException:
                        self._complete_lifecycle_close("RELEASE_UNCERTAIN")
                        raise
                self._complete_lifecycle_close("RELEASE_UNCERTAIN")
                _unregister_live_lease(self)
                return
            # Keep the race's linearization under this Condition: bounded close
            # may fence only while this legacy path is asleep in Condition.wait.
            self._raise_if_bounded_close_active()
            fd, self._fd = self._fd, -1
            namespace_handle, self._namespace_handle = self._namespace_handle, -1
            unlock_confirmed = False
            try:
                _unlock(fd)
                unlock_confirmed = True
            except OSError as exc:
                raise ProfileLeaseError("PROFILE_LEASE_RELEASE_FAILED", "operating-system unlock failed") from exc
            finally:
                try:
                    _close_handles(fd, namespace_handle)
                except BaseException:
                    self._complete_lifecycle_close("RELEASE_UNCERTAIN")
                    raise
                self._complete_lifecycle_close(
                    "CLOSED" if unlock_confirmed else "RELEASE_UNCERTAIN"
                )
            _unregister_live_lease(self)

    def __enter__(self) -> "ProfileLease":
        self.assert_owner()
        return self

    def __exit__(self, _exc_type, _exc, _traceback) -> None:
        self.close()


def _require_profile_store_binding(store):
    lease = getattr(store, "_profile_lease", None)
    if type(lease) is not ProfileLease:
        raise ProfileLeaseError(
            "PROFILE_LEASE_REQUIRED", "profile store requires its exact live ProfileLease"
        )
    if _budget_store_class_for_instance(store) is not None:
        target = lease._budget_store_owner_target(store)
    else:
        target = getattr(store, "_profile_store_target", None)
        if target is None:
            raise ProfileLeaseError(
                "PROFILE_LEASE_REQUIRED", "profile store requires its exact live ProfileLease"
            )
    return lease, target


@contextmanager
def _profile_store_budget_owner_mutation_scope(store, lease, target):
    """Dispatch the original BudgetStore owner gate only after validating its path.

    BudgetStore._connect consumes store.path, so it must remain bound by the
    original Lease pathbinder to the same canonical target as the decorator.
    This check applies even while the optional owner hook is absent; valid legacy
    paths keep their existing behavior. Only the exact original class owns the
    hook, and subclasses fail closed while that hook is installed.
    """
    budget_store_type = _budget_store_class_for_instance(store)
    if budget_store_type is None:
        yield
        return

    store_type = type(store)
    descriptor = vars(budget_store_type).get("_profile_lease_owner_mutation_scope")
    if descriptor is not None and type(descriptor) is not classmethod:
        raise ProfileLeaseError(
            "PROFILE_BUDGET_OWNER_SEAM_INVALID",
            "BudgetStore owner mutation seam must be an original-class classmethod",
        )
    path_error_code = (
        "PROFILE_BUDGET_OWNER_SEAM_INVALID"
        if descriptor is not None
        else "PROFILE_BUDGET_STORE_PATH_INVALID"
    )
    canonical_target = bind_profile_store_target(lease, target)
    target_key = lease._store_path_key(canonical_target)
    lease._assert_budget_store_owner_path(store, target_key, path_error_code)

    if store_type is not budget_store_type:
        if descriptor is not None:
            raise ProfileLeaseError(
                "PROFILE_BUDGET_OWNER_SUBCLASS_UNSUPPORTED",
                "BudgetStore subclasses cannot enter SQLite while the original owner gate is installed",
            )
        yield
        return

    if descriptor is None:
        yield
        return

    scope_factory = descriptor.__get__(None, budget_store_type)
    scope = scope_factory(lease=lease, target=canonical_target, wrapper=store)
    if not callable(getattr(scope, "__enter__", None)) or not callable(
        getattr(scope, "__exit__", None)
    ):
        raise ProfileLeaseError(
            "PROFILE_BUDGET_OWNER_SEAM_INVALID",
            "BudgetStore owner mutation seam did not return a context manager",
        )
    with scope:
        lease._assert_budget_store_owner_path(store, target_key, path_error_code)
        yield


def bind_profile_store_target(
    profile_lease: ProfileLease,
    target: str | Path,
    *,
    profile_root: str | Path | None = None,
) -> Path:
    """Validate and canonicalize a store target without creating it."""
    if type(profile_lease) is not ProfileLease:
        raise ProfileLeaseError(
            "PROFILE_LEASE_REQUIRED", "profile store requires an exact ProfileLease"
        )
    profile_lease.assert_owner()
    if profile_root is not None:
        try:
            if os.name == "nt":
                supplied_root = Path(profile_root).expanduser().absolute()
                supplied_identity = _windows_directory_identity(supplied_root)
                leased_identity = _windows_file_metadata(
                    profile_lease._namespace_handle
                )[0]
                if supplied_identity != leased_identity:
                    raise ValueError("profile path does not identify the exact Lease root")
            else:
                supplied_root = Path(profile_root).expanduser().absolute().resolve(strict=True)
                leased_root = Path(profile_lease.profile_root).resolve(strict=True)
                if os.path.normcase(os.path.normpath(str(supplied_root))) != os.path.normcase(
                    os.path.normpath(str(leased_root))
                ):
                    raise ValueError("profile path does not match the exact Lease root")
        except (OSError, RuntimeError, ValueError) as exc:
            raise ProfileLeaseError(
                "PROFILE_STORE_PATH_INVALID", "profile path does not match the Lease root"
            ) from exc
    return profile_lease.assert_store_path(target)


def profile_store_commit(method):
    """Gate one complete store mutation with the store's exact ProfileLease."""

    @wraps(method)
    def guarded(self, *args, **kwargs):
        lease, target = _require_profile_store_binding(self)
        with lease.commit_operation():
            with lease.store_path_scope(target, allow_leaf_replacement=True):
                return method(self, *args, **kwargs)

    return guarded


def profile_store_operation(method):
    """Account for one complete read operation without granting cut access."""

    @wraps(method)
    def guarded(self, *args, **kwargs):
        lease, target = _require_profile_store_binding(self)
        with lease.operation():
            with lease.store_path_scope(target):
                return method(self, *args, **kwargs)

    return guarded


def profile_store_sqlite_commit(method):
    """Fence a synchronous SQLite store method and its connection lifetimes.

    Apply only to SQLite owner methods.  The shared SQLite mutex is acquired
    after the Lease commit counter and before any store-local mutex, giving all
    databases under this profile one lock order.  Do not use around RPCs.
    """

    @wraps(method)
    def guarded(self, *args, **kwargs):
        lease, target = _require_profile_store_binding(self)
        with lease.commit_operation():
            with lease.store_path_scope(target):
                with _profile_store_budget_owner_mutation_scope(self, lease, target):
                    with lease.sqlite_connection_scope(target=target):
                        return method(self, *args, **kwargs)

    return guarded


def profile_store_sqlite_operation(method):
    """Fence a synchronous SQLite read and its connection lifetimes."""

    @wraps(method)
    def guarded(self, *args, **kwargs):
        lease, target = _require_profile_store_binding(self)
        with lease.operation():
            with lease.store_path_scope(target):
                with _profile_store_budget_owner_mutation_scope(self, lease, target):
                    with lease.sqlite_connection_scope(target=target):
                        return method(self, *args, **kwargs)

    return guarded


__all__ = [
    "LOCK_FILE_NAME",
    "CloseAttempt",
    "CloseTicket",
    "ProfileLease",
    "ProfileLeaseError",
    "bind_profile_store_target",
    "profile_store_commit",
    "profile_store_operation",
    "profile_store_sqlite_commit",
    "profile_store_sqlite_operation",
]
