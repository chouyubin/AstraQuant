"""Bounded native Setup installation for a previously validated package.

Package inspection is read-only. Installation starts only after the exact
manifest, executable, license, and optional environment bytes match the values
compiled into the Setup recipe. Directory changes use sibling paths and
no-clobber operations; failed candidates and rollback material are retained.
"""
from __future__ import annotations

from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import ctypes
from ctypes import wintypes
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import uuid
from typing import Any, BinaryIO, Iterator

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)


EXECUTABLE = "QuantVista-Simulation-x64.exe"
MANIFEST = "build-manifest.json"
LICENSE = "TRADINGAGENTS-LICENSE.txt"
ENVIRONMENT = "environment.txt"
RECEIPT = "install-receipt.json"
ENVIRONMENT_ABSENT = "ABSENT"
SUPPORT_SCHEMA = "AQN-NATIVE-INSTALL-SUPPORT/1"
INSTALLED_IDENTITY_SCHEMA = "AQN-INSTALLED-CANDIDATE-IDENTITY/1"
VERIFIED_PREASSEMBLY_RESEARCH = "PREASSEMBLY_VERIFIED_MCP_RESEARCH_SOURCES"
IDENTITY_ERRORS = frozenset({
    "NONE",
    "INSTALL_IDENTITY_NOT_FROZEN",
    "INSTALL_IDENTITY_DIRECTORY_MISMATCH",
    "INSTALL_IDENTITY_RECEIPT_INVALID",
    "INSTALL_IDENTITY_RECEIPT_CHANGED",
    "INSTALL_IDENTITY_CONTENT_MISMATCH",
})
SUPPORT_STAGES = frozenset({
    "VALIDATE_PATHS", "VALIDATE_PACKAGE", "FRESH_COPY", "FRESH_VERIFY",
    "FRESH_RECEIPT", "VALIDATE_EXISTING_INSTALL", "UPGRADE_STAGE",
    "PRE_UPGRADE_BACKUP", "VERIFY_STOPPED", "UPGRADE_RECEIPT",
    "SWAP_OLD", "SWAP_CANDIDATE", "POST_SWAP_VERIFY", "COMPLETE",
})
SUPPORT_ERRORS = frozenset({
    "NONE", "INSTALL_PACKAGE_INVALID", "INSTALL_PACKAGE_HASH_MISMATCH",
    "INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE", "INSTALL_PATH_REJECTED",
    "INSTALL_TARGET_EXISTS_UNKNOWN", "INSTALL_TARGET_CHANGED",
    "INSTALL_PROFILE_PREPARE_FAILED", "INSTALL_PROCESS_RUNNING",
    "INSTALL_PROCESS_INSPECTION_FAILED", "INSTALL_SWAP_FAILED",
    "INSTALL_POST_SWAP_VERIFY_FAILED", "INSTALL_IO_FAILED",
    "INSTALL_INTERNAL_ERROR",
})
# The helper cannot publish JSON when the result path itself is inaccessible.
UPGRADE_RESULT_ACCESS_DENIED = 41
UPGRADE_RESULT_PATH_REJECTED = 42
UPGRADE_RESULT_WRITE_FAILED = 43
_UPGRADE_RESULT_ERRORS = {
    UPGRADE_RESULT_ACCESS_DENIED: "PROFILE_UPGRADE_RESULT_ACCESS_DENIED",
    UPGRADE_RESULT_PATH_REJECTED: "PROFILE_UPGRADE_RESULT_PATH_REJECTED",
    UPGRADE_RESULT_WRITE_FAILED: "PROFILE_UPGRADE_RESULT_WRITE_FAILED",
}
_PREPARE_REASONS = frozenset({
    *_UPGRADE_RESULT_ERRORS.values(),
    "PAPER_PROFILE_MANIFEST_MISSING", "PAPER_PROFILE_PATH_UNTRUSTED",
    "PAPER_PROFILE_BINDING_MISMATCH", "PAPER_PROFILE_SIZE_INVALID",
    "PAPER_PROFILE_JSON_INVALID", "PAPER_PROFILE_SCHEMA_INVALID",
    "PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED",
    "PROFILE_BACKUP_RESTORE_ATTEMPT_HISTORY_INVALID",
    "PREASSEMBLY_GENESIS_UNVERIFIED", "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED",
    "PREASSEMBLY_HISTORY_OR_CATALOG_PRESENT", "PREASSEMBLY_AUTHORITY_HISTORY_PRESENT",
    "PREASSEMBLY_BACKUP_HISTORY_PRESENT", "PREASSEMBLY_ACCOUNT_OWNER_MISMATCH",
    "PREASSEMBLY_STRATEGY_STATE_UNVERIFIED", "PREASSEMBLY_SQLITE_INVALID",
    "PREASSEMBLY_SIZE_LIMIT", "PREASSEMBLY_SOURCE_CHANGED",
    "LEGACY_ASSEMBLED_UPGRADE_SOURCE_BUSY_OR_UNSAFE", "LEGACY_ASSEMBLED_UPGRADE_SIZE_LIMIT",
    "LEGACY_ASSEMBLED_UPGRADE_SOURCE_CHANGED", "LEGACY_ASSEMBLED_UPGRADE_CONTENT_CHANGED",
    "LEGACY_ASSEMBLED_UPGRADE_PATH_REJECTED", "LEGACY_ASSEMBLED_UPGRADE_PROFILE_STATE_INELIGIBLE",
    "LEGACY_ASSEMBLED_UPGRADE_SQLITE_VIEW_BUSY", "LEGACY_ASSEMBLED_UPGRADE_SQLITE_VIEW_INVALID",
    "LEGACY_ASSEMBLED_UPGRADE_SQLITE_FAMILY_INCOMPLETE",
})
_HEX64 = re.compile(r"[0-9a-fA-F]{64}\Z")
_BUILD_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}\Z")
_GIT_HEAD = re.compile(r"(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})\Z")
_PROFILE_ID = re.compile(r"[0-9a-f]{64}\Z")
_BUNDLE_REF = re.compile(
    r"(?:profile|preassembly)-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z"
)
_RESULT_NAME = re.compile(r"\.aqn-upgrade-[0-9a-f]{32}\.json\Z")
_TARGET_REASONS = frozenset({
    "PACKAGE_FILES_MISSING", "MANIFEST_MISSING", "EXECUTABLE_MISSING",
    "MANIFEST_INVALID", "EXECUTABLE_INVALID", "EXECUTABLE_HASH_MISMATCH",
})

_GENERIC_READ = 0x80000000
_FILE_SHARE_READ = 0x00000001
_FILE_SHARE_DELETE = 0x00000004
_OPEN_EXISTING = 3
_FILE_FLAG_OPEN_REPARSE_POINT = 0x00200000
_FILE_ATTRIBUTE_DIRECTORY = 0x00000010
_FILE_ATTRIBUTE_REPARSE_POINT = 0x00000400


class NativeInstallError(RuntimeError):
    """A stable, non-sensitive failure code for native Setup."""

    def __init__(self, code: str, stage: str) -> None:
        super().__init__(code)
        self.code = code if code in SUPPORT_ERRORS else "INSTALL_INTERNAL_ERROR"
        self.stage = stage if stage in SUPPORT_STAGES else "VALIDATE_PATHS"
        self.rollback_state = "NOT_STARTED"
        self.prepare_reason: str | None = None
        self.prepare_detail: str | None = None
        self.target_reason: str | None = None


class _InstalledIdentityError(ValueError):
    """A finite, non-sensitive error returned by the installed identity API."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code if code in IDENTITY_ERRORS else "INSTALL_IDENTITY_CONTENT_MISMATCH"


@dataclass(frozen=True)
class PackageIdentity:
    build_id: str
    git_head: str
    manifest_sha256: str
    executable_sha256: str
    license_sha256: str
    environment_sha256: str

    def as_dict(self) -> dict[str, Any]:
        return {
            "build_id": self.build_id,
            "git_head": self.git_head,
            "manifest_sha256": self.manifest_sha256,
            "executable_sha256": self.executable_sha256,
            "companions": [{"path": LICENSE, "sha256": self.license_sha256}],
            "environment_sha256": self.environment_sha256,
        }


@dataclass
class _PackageSnapshot:
    directory: Path
    streams: dict[str, BinaryIO]
    identity: PackageIdentity
    manifest_bytes: bytes


if os.name == "nt":
    class _ByHandleFileInformation(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _create_file = _kernel32.CreateFileW
    _create_file.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    ]
    _create_file.restype = wintypes.HANDLE
    _get_file_information = _kernel32.GetFileInformationByHandle
    _get_file_information.argtypes = [
        wintypes.HANDLE, ctypes.POINTER(_ByHandleFileInformation),
    ]
    _get_file_information.restype = wintypes.BOOL
    _close_handle = _kernel32.CloseHandle
    _close_handle.argtypes = [wintypes.HANDLE]
    _close_handle.restype = wintypes.BOOL
    _INVALID_HANDLE = wintypes.HANDLE(-1).value
else:
    _kernel32 = None
    _INVALID_HANDLE = -1


def _same_file(left: os.stat_result, right: os.stat_result) -> bool:
    return (
        left.st_dev == right.st_dev
        and left.st_ino == right.st_ino
        and left.st_size == right.st_size
        and left.st_nlink == right.st_nlink
        and left.st_mtime_ns == right.st_mtime_ns
    )


def _is_reparse(info: os.stat_result) -> bool:
    return stat.S_ISLNK(info.st_mode) or bool(
        getattr(info, "st_file_attributes", 0) & _FILE_ATTRIBUTE_REPARSE_POINT
    )


def _full_path(path: str | Path, *, stage: str) -> Path:
    value = Path(path)
    if (
        not value.is_absolute()
        or value != Path(os.path.abspath(value))
        or any(character in str(value) for character in ("\r", "\n", "\x00", '"'))
    ):
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage)
    return value


def _check_directory(path: Path, *, stage: str, missing: bool = False) -> None:
    try:
        assert_owned_directory(path, allow_missing=missing)
    except PathGuardError as exc:
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage) from exc


def _by_handle_info(stream: BinaryIO, *, stage: str) -> tuple[int, int, int, int]:
    if os.name != "nt":
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise NativeInstallError("INSTALL_PATH_REJECTED", stage)
        return info.st_dev, info.st_ino, info.st_nlink, 0
    import msvcrt

    native_handle = wintypes.HANDLE(msvcrt.get_osfhandle(stream.fileno()))
    details = _ByHandleFileInformation()
    if not _get_file_information(native_handle, ctypes.byref(details)):
        raise NativeInstallError("INSTALL_NATIVE_LINK_INSPECTION_UNAVAILABLE", stage)
    return (
        int(details.dwVolumeSerialNumber),
        (int(details.nFileIndexHigh) << 32) | int(details.nFileIndexLow),
        int(details.nNumberOfLinks),
        int(details.dwFileAttributes),
    )


@contextmanager
def _open_owned_file(path: Path, *, stage: str) -> Iterator[BinaryIO]:
    _check_directory(path.parent, stage=stage)
    try:
        before = path.lstat()
    except OSError as exc:
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage) from exc
    if _is_reparse(before) or not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage)
    stream: BinaryIO | None = None
    raw_handle = None
    descriptor: int | None = None
    try:
        if os.name == "nt":
            raw_handle = _create_file(
                str(path), _GENERIC_READ,
                _FILE_SHARE_READ | _FILE_SHARE_DELETE,
                None, _OPEN_EXISTING, _FILE_FLAG_OPEN_REPARSE_POINT, None,
            )
            if raw_handle == _INVALID_HANDLE:
                raise NativeInstallError("INSTALL_IO_FAILED", stage)
            import msvcrt
            descriptor = msvcrt.open_osfhandle(
                int(raw_handle), os.O_RDONLY | getattr(os, "O_BINARY", 0)
            )
            raw_handle = None  # ownership moved to the descriptor
            stream = os.fdopen(descriptor, "rb")
            descriptor = None
        else:
            stream = path.open("rb")
        opened = os.fstat(stream.fileno())
        details = _by_handle_info(stream, stage=stage)
        after = path.lstat()
        if (
            _is_reparse(after)
            or not stat.S_ISREG(opened.st_mode)
            or not _same_file(before, after)
            or not _same_file(opened, after)
            or details[2] != 1
            or (details[3] & (_FILE_ATTRIBUTE_REPARSE_POINT | _FILE_ATTRIBUTE_DIRECTORY))
        ):
            raise NativeInstallError("INSTALL_PATH_REJECTED", stage)
        yield stream
    except NativeInstallError:
        raise
    except OSError as exc:
        raise NativeInstallError("INSTALL_IO_FAILED", stage) from exc
    finally:
        if stream is not None:
            stream.close()
        elif descriptor is not None:
            os.close(descriptor)
        if raw_handle is not None and os.name == "nt":
            _close_handle(raw_handle)


def _sha256_stream(stream: BinaryIO) -> str:
    stream.seek(0)
    digest = hashlib.sha256()
    while True:
        block = stream.read(1024 * 1024)
        if not block:
            break
        digest.update(block)
    stream.seek(0)
    return digest.hexdigest()


def _read_small(stream: BinaryIO, *, limit: int, stage: str) -> bytes:
    stream.seek(0)
    data = stream.read(limit + 1)
    stream.seek(0)
    if len(data) > limit:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)
    return data


def _strict_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate JSON key")
        value[key] = item
    return value


def _manifest_object(data: bytes, *, stage: str) -> dict[str, Any]:
    try:
        value = json.loads(data.decode("utf-8-sig"), object_pairs_hook=_strict_object)
    except (UnicodeError, ValueError, json.JSONDecodeError) as exc:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage) from exc
    if type(value) is not dict:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)
    return value


def _expected_sha(value: str, *, allow_absent: bool = False) -> str:
    if allow_absent and value == ENVIRONMENT_ABSENT:
        return ENVIRONMENT_ABSENT
    if not isinstance(value, str) or _HEX64.fullmatch(value) is None:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", "VALIDATE_PACKAGE")
    return value.lower()


def _identity_from_snapshot(
    package: Path,
    streams: dict[str, BinaryIO],
    *,
    expected_build_id: str,
    expected_manifest_sha256: str,
    expected_executable_sha256: str,
    expected_license_sha256: str,
    expected_environment_sha256: str,
) -> tuple[PackageIdentity, bytes]:
    stage = "VALIDATE_PACKAGE"
    expected_manifest = _expected_sha(expected_manifest_sha256)
    expected_executable = _expected_sha(expected_executable_sha256)
    expected_license = _expected_sha(expected_license_sha256)
    expected_environment = _expected_sha(expected_environment_sha256, allow_absent=True)
    if not isinstance(expected_build_id, str) or _BUILD_ID.fullmatch(expected_build_id) is None:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)

    manifest_bytes = _read_small(streams[MANIFEST], limit=1024 * 1024, stage=stage)
    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    executable_hash = _sha256_stream(streams[EXECUTABLE])
    license_stream = streams[LICENSE]
    if os.fstat(license_stream.fileno()).st_size > 1024 * 1024:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)
    license_hash = _sha256_stream(license_stream)
    environment_hash = (
        _sha256_stream(streams[ENVIRONMENT]) if ENVIRONMENT in streams else ENVIRONMENT_ABSENT
    )
    manifest = _manifest_object(manifest_bytes, stage=stage)
    companions = manifest.get("companions")
    if (
        manifest.get("executable") != EXECUTABLE
        or type(manifest.get("build_id")) is not str
        or _BUILD_ID.fullmatch(manifest["build_id"]) is None
        or manifest["build_id"] != expected_build_id
        or type(manifest.get("git_head")) is not str
        or _GIT_HEAD.fullmatch(manifest["git_head"]) is None
        or type(manifest.get("sha256")) is not str
        or _HEX64.fullmatch(manifest["sha256"]) is None
        or manifest["sha256"].lower() != expected_executable
        or type(companions) is not list
        or len(companions) != 1
        or type(companions[0]) is not dict
        or set(companions[0]) != {"path", "source_path", "sha256"}
        or companions[0].get("path") != LICENSE
        or companions[0].get("source_path") != "vendor/TRADINGAGENTS-LICENSE"
        or type(companions[0].get("sha256")) is not str
        or _HEX64.fullmatch(companions[0]["sha256"]) is None
        or companions[0]["sha256"].lower() != expected_license
        or manifest_hash != expected_manifest
        or executable_hash != expected_executable
        or license_hash != expected_license
        or environment_hash != expected_environment
    ):
        raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", stage)
    if not streams[EXECUTABLE].read(2) == b"MZ":
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)
    streams[EXECUTABLE].seek(0)
    return (
        PackageIdentity(
            build_id=expected_build_id,
            git_head=manifest["git_head"],
            manifest_sha256=manifest_hash,
            executable_sha256=executable_hash,
            license_sha256=license_hash,
            environment_sha256=environment_hash,
        ),
        manifest_bytes,
    )


@contextmanager
def _package_snapshot(
    package_directory: str | Path,
    *,
    expected_build_id: str,
    expected_manifest_sha256: str,
    expected_executable_sha256: str,
    expected_license_sha256: str,
    expected_environment_sha256: str,
) -> Iterator[_PackageSnapshot]:
    package = _full_path(package_directory, stage="VALIDATE_PATHS")
    _check_directory(package, stage="VALIDATE_PATHS")
    stack = ExitStack()
    try:
        streams: dict[str, BinaryIO] = {}
        for name in (MANIFEST, EXECUTABLE, LICENSE):
            streams[name] = stack.enter_context(
                _open_owned_file(package / name, stage="VALIDATE_PACKAGE")
            )
        environment_path = package / ENVIRONMENT
        if os.path.lexists(environment_path):
            streams[ENVIRONMENT] = stack.enter_context(
                _open_owned_file(environment_path, stage="VALIDATE_PACKAGE")
            )
        identity, manifest_bytes = _identity_from_snapshot(
            package, streams,
            expected_build_id=expected_build_id,
            expected_manifest_sha256=expected_manifest_sha256,
            expected_executable_sha256=expected_executable_sha256,
            expected_license_sha256=expected_license_sha256,
            expected_environment_sha256=expected_environment_sha256,
        )
        snapshot = _PackageSnapshot(package, streams, identity, manifest_bytes)
        _verify_snapshot(snapshot, expected_environment_sha256)
        yield snapshot
    finally:
        stack.close()


def _verify_snapshot(snapshot: _PackageSnapshot, expected_environment_sha256: str) -> None:
    stage = "VALIDATE_PACKAGE"
    _check_directory(snapshot.directory, stage=stage)
    for name, stream in snapshot.streams.items():
        try:
            path_info = (snapshot.directory / name).lstat()
        except OSError as exc:
            raise NativeInstallError("INSTALL_PATH_REJECTED", stage) from exc
        handle_info = os.fstat(stream.fileno())
        details = _by_handle_info(stream, stage=stage)
        if (
            _is_reparse(path_info)
            or not stat.S_ISREG(path_info.st_mode)
            or path_info.st_nlink != 1
            or not _same_file(path_info, handle_info)
            or details[2] != 1
            or (details[3] & (_FILE_ATTRIBUTE_REPARSE_POINT | _FILE_ATTRIBUTE_DIRECTORY))
            or _sha256_stream(stream) != getattr(snapshot.identity, {
                MANIFEST: "manifest_sha256",
                EXECUTABLE: "executable_sha256",
                LICENSE: "license_sha256",
                ENVIRONMENT: "environment_sha256",
            }[name])
        ):
            raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", stage)
    if ENVIRONMENT not in snapshot.streams:
        if expected_environment_sha256 != ENVIRONMENT_ABSENT or os.path.lexists(
            snapshot.directory / ENVIRONMENT
        ):
            raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", stage)


def validate_package(
    package_directory: str | Path,
    *,
    expected_build_id: str,
    expected_manifest_sha256: str,
    expected_executable_sha256: str,
    expected_license_sha256: str,
    expected_environment_sha256: str,
) -> dict[str, Any]:
    """Verify package bytes without creating or changing any destination."""
    with _package_snapshot(
        package_directory,
        expected_build_id=expected_build_id,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_executable_sha256=expected_executable_sha256,
        expected_license_sha256=expected_license_sha256,
        expected_environment_sha256=expected_environment_sha256,
    ) as snapshot:
        return snapshot.identity.as_dict()


def _identity_error_result(code: str) -> dict[str, Any]:
    safe_code = code if code in IDENTITY_ERRORS else "INSTALL_IDENTITY_CONTENT_MISMATCH"
    return {
        "schema": INSTALLED_IDENTITY_SCHEMA,
        "status": "IDENTITY_UNVERIFIED",
        "error_code": safe_code,
        "candidate_fingerprint_sha256": None,
        "installation_instance_fingerprint_sha256": None,
        "identity": None,
        "technical_acceptance": "NOT_ESTABLISHED",
        "user_acceptance": "NOT_ESTABLISHED",
    }


def _identity_sha256(value: Any, *, allow_absent: bool = False) -> str:
    if allow_absent and value == ENVIRONMENT_ABSENT:
        return ENVIRONMENT_ABSENT
    if type(value) is not str or value != value.lower() or _HEX64.fullmatch(value) is None:
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
    return value


def _identity_path_key(path: Path) -> str:
    return os.path.normcase(str(path))


def _valid_prepared_profile(profile: Any, *, helper: bool = False) -> bool:
    if type(profile) is not dict:
        return False
    expected = {"profile_id", "bundle_ref"}
    if helper:
        expected.add("backup_status")
        if profile.get("backup_status") != "succeeded":
            return False
    reference = profile.get("bundle_ref")
    if "degraded_prepare_reason" in profile:
        expected.add("degraded_prepare_reason")
        if (profile["degraded_prepare_reason"] != VERIFIED_PREASSEMBLY_RESEARCH
                or type(reference) is not str or not reference.startswith("preassembly-backup-")):
            return False
    return (
        set(profile) == expected
        and type(profile["profile_id"]) is str and _PROFILE_ID.fullmatch(profile["profile_id"]) is not None
        and type(reference) is str and _BUNDLE_REF.fullmatch(reference) is not None
    )


def _validate_identity_receipt(value: Any, install_directory: Path) -> dict[str, Any]:
    required = {
        "build_id", "git_head", "sha256", "manifest_sha256", "environment_sha256",
        "install_directory", "installed_utc", "user_paper_uat", "companions",
    }
    if (
        type(value) is not dict
        or not required.issubset(value)
        or frozenset(value) not in {frozenset(required), frozenset(required | {"upgrade"})}
    ):
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
    if (
        type(value["build_id"]) is not str
        or _BUILD_ID.fullmatch(value["build_id"]) is None
        or type(value["git_head"]) is not str
        or _GIT_HEAD.fullmatch(value["git_head"]) is None
        or type(value["user_paper_uat"]) is not str
        or value["user_paper_uat"] != "NOT_READY"
    ):
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
    executable_sha256 = _identity_sha256(value["sha256"])
    manifest_sha256 = _identity_sha256(value["manifest_sha256"])
    environment_sha256 = _identity_sha256(value["environment_sha256"], allow_absent=True)
    installed_utc = value["installed_utc"]
    if type(installed_utc) is not str or len(installed_utc) > 40 or not installed_utc.endswith("Z"):
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
    try:
        parsed_utc = datetime.fromisoformat(installed_utc[:-1] + "+00:00")
    except ValueError as exc:
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID") from exc
    if parsed_utc.tzinfo is None or parsed_utc.utcoffset() is None:
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")

    companions = value["companions"]
    if (
        type(companions) is not list
        or len(companions) != 1
        or type(companions[0]) is not dict
        or set(companions[0]) != {"path", "sha256"}
        or companions[0].get("path") != LICENSE
    ):
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
    license_sha256 = _identity_sha256(companions[0].get("sha256"))

    try:
        receipt_directory = _full_path(value["install_directory"], stage="VALIDATE_EXISTING_INSTALL")
    except (NativeInstallError, TypeError, ValueError) as exc:
        raise _InstalledIdentityError("INSTALL_IDENTITY_DIRECTORY_MISMATCH") from exc
    if _identity_path_key(receipt_directory) != _identity_path_key(install_directory):
        raise _InstalledIdentityError("INSTALL_IDENTITY_DIRECTORY_MISMATCH")

    if "upgrade" in value:
        upgrade = value["upgrade"]
        upgrade_keys = {
            "previous_build_id", "previous_sha256", "rollback_directory",
            "pre_upgrade_profiles", "rollback_hint",
        }
        if type(upgrade) is not dict or set(upgrade) != upgrade_keys:
            raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
        if (
            type(upgrade["previous_build_id"]) is not str
            or _BUILD_ID.fullmatch(upgrade["previous_build_id"]) is None
        ):
            raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
        _identity_sha256(upgrade["previous_sha256"])
        try:
            _full_path(upgrade["rollback_directory"], stage="VALIDATE_EXISTING_INSTALL")
        except (NativeInstallError, TypeError, ValueError) as exc:
            raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID") from exc
        profiles = upgrade["pre_upgrade_profiles"]
        if type(profiles) is not list or len(profiles) > 512:
            raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
        for profile in profiles:
            if not _valid_prepared_profile(profile):
                raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")
        hint = upgrade["rollback_hint"]
        if type(hint) is not str or len(hint) > 512 or any(c in hint for c in "\r\n\x00"):
            raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID")

    return {
        "build_id": value["build_id"],
        "git_head": value["git_head"],
        "sha256": executable_sha256,
        "manifest_sha256": manifest_sha256,
        "environment_sha256": environment_sha256,
        "license_sha256": license_sha256,
    }


def _read_installed_identity_receipt(directory: Path) -> tuple[bytes, dict[str, Any]]:
    try:
        with _open_owned_file(directory / RECEIPT, stage="VALIDATE_EXISTING_INSTALL") as stream:
            raw = _read_small(stream, limit=32 * 1024, stage="VALIDATE_EXISTING_INSTALL")
    except NativeInstallError as exc:
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID") from exc
    try:
        value = json.loads(raw.decode("utf-8-sig"), object_pairs_hook=_strict_object)
    except (UnicodeError, ValueError, json.JSONDecodeError, RecursionError) as exc:
        raise _InstalledIdentityError("INSTALL_IDENTITY_RECEIPT_INVALID") from exc
    return raw, value


def _identity_fingerprint(value: dict[str, Any]) -> str:
    payload = json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()


def inspect_installed_candidate_identity(install_directory: str | Path) -> dict[str, Any]:
    """Return local byte-consistency identity, not publisher proof or acceptance."""
    if getattr(sys, "frozen", False) is not True:
        return _identity_error_result("INSTALL_IDENTITY_NOT_FROZEN")
    if not isinstance(install_directory, (str, Path)) or not isinstance(sys.executable, str):
        return _identity_error_result("INSTALL_IDENTITY_DIRECTORY_MISMATCH")
    try:
        directory = _full_path(install_directory, stage="VALIDATE_PATHS")
        executable = _full_path(sys.executable, stage="VALIDATE_PATHS")
    except (NativeInstallError, TypeError, ValueError):
        return _identity_error_result("INSTALL_IDENTITY_DIRECTORY_MISMATCH")
    if _identity_path_key(directory / EXECUTABLE) != _identity_path_key(executable):
        return _identity_error_result("INSTALL_IDENTITY_DIRECTORY_MISMATCH")
    try:
        _check_directory(directory, stage="VALIDATE_EXISTING_INSTALL")
        receipt_bytes, receipt = _read_installed_identity_receipt(directory)
        expected = _validate_identity_receipt(receipt, directory)
        identity = validate_package(
            directory,
            expected_build_id=expected["build_id"],
            expected_manifest_sha256=expected["manifest_sha256"],
            expected_executable_sha256=expected["sha256"],
            expected_license_sha256=expected["license_sha256"],
            expected_environment_sha256=expected["environment_sha256"],
        )
    except _InstalledIdentityError as exc:
        return _identity_error_result(exc.code)
    except NativeInstallError:
        return _identity_error_result("INSTALL_IDENTITY_CONTENT_MISMATCH")

    if identity["git_head"] != receipt["git_head"]:
        return _identity_error_result("INSTALL_IDENTITY_CONTENT_MISMATCH")
    try:
        _check_directory(directory, stage="VALIDATE_EXISTING_INSTALL")
        current_receipt_bytes, _ = _read_installed_identity_receipt(directory)
    except _InstalledIdentityError as exc:
        return _identity_error_result(exc.code)
    except NativeInstallError:
        return _identity_error_result("INSTALL_IDENTITY_CONTENT_MISMATCH")
    if current_receipt_bytes != receipt_bytes:
        return _identity_error_result("INSTALL_IDENTITY_RECEIPT_CHANGED")

    candidate_fingerprint = _identity_fingerprint({
        "schema": INSTALLED_IDENTITY_SCHEMA,
        **identity,
    })
    instance_fingerprint = _identity_fingerprint({
        "schema": INSTALLED_IDENTITY_SCHEMA,
        "candidate_fingerprint_sha256": candidate_fingerprint,
        "install_directory": _identity_path_key(directory),
        "install_receipt_sha256": hashlib.sha256(receipt_bytes).hexdigest(),
    })
    return {
        "schema": INSTALLED_IDENTITY_SCHEMA,
        "status": "IDENTITY_VERIFIED_ONLY",
        "error_code": "NONE",
        "candidate_fingerprint_sha256": candidate_fingerprint,
        "installation_instance_fingerprint_sha256": instance_fingerprint,
        "identity": identity,
        "technical_acceptance": "NOT_ESTABLISHED",
        "user_acceptance": "NOT_ESTABLISHED",
    }


def _existing_identity(directory: Path) -> dict[str, str]:
    stage = "VALIDATE_EXISTING_INSTALL"
    _check_directory(directory, stage=stage)
    manifest_path = directory / MANIFEST
    executable_path = directory / EXECUTABLE
    def target_error(reason: str, code: str = "INSTALL_TARGET_EXISTS_UNKNOWN") -> NativeInstallError:
        failure = NativeInstallError(code, stage)
        failure.target_reason = reason
        return failure

    missing = set()
    for path, label in ((manifest_path, "MANIFEST"), (executable_path, "EXECUTABLE")):
        try:
            info = path.lstat()
        except FileNotFoundError:
            missing.add(label)
            continue
        except OSError as exc:
            raise target_error(f"{label}_INVALID", "INSTALL_PATH_REJECTED") from exc
        if _is_reparse(info) or not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise target_error(f"{label}_INVALID", "INSTALL_PATH_REJECTED")
    if missing:
        raise target_error("PACKAGE_FILES_MISSING" if len(missing) == 2 else f"{missing.pop()}_MISSING")
    try:
        with _open_owned_file(manifest_path, stage=stage) as manifest_stream:
            manifest_bytes = _read_small(manifest_stream, limit=1024 * 1024, stage=stage)
        manifest = _manifest_object(manifest_bytes, stage=stage)
    except (NativeInstallError, OSError) as exc:
        raise target_error("MANIFEST_INVALID", "INSTALL_PATH_REJECTED" if isinstance(exc, NativeInstallError) and exc.code == "INSTALL_PATH_REJECTED"
                           else "INSTALL_TARGET_EXISTS_UNKNOWN") from exc
    try:
        with _open_owned_file(executable_path, stage=stage) as executable_stream:
            executable_hash = _sha256_stream(executable_stream)
            executable_stream.seek(0)
            executable_magic = executable_stream.read(2)
    except (NativeInstallError, OSError) as exc:
        raise target_error("EXECUTABLE_INVALID", "INSTALL_PATH_REJECTED"
                           if isinstance(exc, NativeInstallError) and exc.code == "INSTALL_PATH_REJECTED"
                           else "INSTALL_TARGET_EXISTS_UNKNOWN") from exc
    if executable_magic != b"MZ":
        raise target_error("EXECUTABLE_INVALID")
    if (
        manifest.get("executable") != EXECUTABLE
        or type(manifest.get("build_id")) is not str
        or _BUILD_ID.fullmatch(manifest["build_id"]) is None
        or type(manifest.get("git_head")) is not str
        or _GIT_HEAD.fullmatch(manifest["git_head"]) is None
        or type(manifest.get("sha256")) is not str
        or _HEX64.fullmatch(manifest["sha256"]) is None
    ):
        raise target_error("MANIFEST_INVALID")
    if manifest["sha256"].lower() != executable_hash:
        raise target_error("EXECUTABLE_HASH_MISMATCH")
    return {
        "build_id": manifest["build_id"],
        "executable_sha256": executable_hash,
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
    }


def _assert_expected_old(directory: Path, expected: dict[str, str]) -> None:
    if _existing_identity(directory) != expected:
        raise NativeInstallError("INSTALL_TARGET_CHANGED", "VALIDATE_EXISTING_INSTALL")


def _create_directory(path: Path, *, stage: str) -> None:
    _check_directory(path.parent, stage=stage)
    if os.path.lexists(path):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", stage)
    try:
        os.mkdir(path)
    except OSError as exc:
        raise NativeInstallError("INSTALL_IO_FAILED", stage) from exc
    _check_directory(path, stage=stage)
    if path.stat().st_dev != path.parent.stat().st_dev:
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage)


def _copy_exclusive(source: BinaryIO, target: Path, expected_sha256: str, *, stage: str) -> None:
    _check_directory(target.parent, stage=stage)
    if os.path.lexists(target):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", stage)
    source.seek(0)
    try:
        descriptor = os.open(
            target,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
    except OSError as exc:
        raise NativeInstallError("INSTALL_IO_FAILED", stage) from exc
    try:
        with os.fdopen(descriptor, "wb") as output:
            while True:
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                output.write(chunk)
            output.flush()
            os.fsync(output.fileno())
    except OSError as exc:
        raise NativeInstallError("INSTALL_IO_FAILED", stage) from exc
    finally:
        source.seek(0)
    if _hash_owned_file(target, stage=stage) != expected_sha256:
        raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", stage)


def _hash_owned_file(path: Path, *, stage: str) -> str:
    with _open_owned_file(path, stage=stage) as stream:
        return _sha256_stream(stream)


def _write_json_exclusive(path: Path, value: dict[str, Any], *, stage: str) -> None:
    payload = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    if len(payload) > 32 * 1024:
        raise NativeInstallError("INSTALL_PACKAGE_INVALID", stage)
    _check_directory(path.parent, stage=stage)
    if os.path.lexists(path):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", stage)
    try:
        descriptor = os.open(
            path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600
        )
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
    except OSError as exc:
        raise NativeInstallError("INSTALL_IO_FAILED", stage) from exc
    _hash_owned_file(path, stage=stage)


def _verify_candidate(
    directory: Path,
    identity: PackageIdentity,
    expected_environment_sha256: str,
) -> None:
    _check_directory(directory, stage="FRESH_VERIFY")
    expected = {
        EXECUTABLE: identity.executable_sha256,
        MANIFEST: identity.manifest_sha256,
        LICENSE: identity.license_sha256,
    }
    if expected_environment_sha256 != ENVIRONMENT_ABSENT:
        expected[ENVIRONMENT] = identity.environment_sha256
    for name, digest in expected.items():
        if _hash_owned_file(directory / name, stage="FRESH_VERIFY") != digest:
            raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", "FRESH_VERIFY")
    if ENVIRONMENT not in expected and os.path.lexists(directory / ENVIRONMENT):
        raise NativeInstallError("INSTALL_PACKAGE_HASH_MISMATCH", "FRESH_VERIFY")


def _is_prepare_layout_detail(value: Any) -> bool:
    if type(value) is not str:
        return False
    from aq_next.persistence.preassembly_upgrade import PreassemblyUpgradeDetail

    return any(value == detail.value for detail in PreassemblyUpgradeDetail)


def _validate_prepare_receipt(value: Any) -> list[dict[str, str]]:
    failure = NativeInstallError("INSTALL_PROFILE_PREPARE_FAILED", "PRE_UPGRADE_BACKUP")
    if (type(value) is not dict or value.get("schema") != "AQN-DESKTOP-UPGRADE-PREPARE/1"
            or type(value.get("profiles")) is not list):
        raise failure
    failed = value.get("status") == "FAILED"
    profiles: list[dict[str, str]] = []
    for item in value["profiles"]:
        if not _valid_prepared_profile(item, helper=True):
            raise failure
        profiles.append({key: field for key, field in item.items() if key != "backup_status"})
    if failed:
        reason = value.get("error_code")
        fields = {"schema", "status", "can_continue", "error_code", "profiles"}
        if reason == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED" and "prepare_detail" in value:
            fields.add("prepare_detail")
        if (set(value) == fields and value["can_continue"] is False
                and type(reason) is str and reason in _PREPARE_REASONS):
            failure.prepare_reason = reason
            if "prepare_detail" in fields and _is_prepare_layout_detail(value["prepare_detail"]):
                failure.prepare_detail = value["prepare_detail"]
        raise failure
    if value.get("can_continue") is not True or value.get("status") not in ("SUCCEEDED", "NO_EXISTING_PROFILES"):
        raise failure
    return profiles


def _run_upgrade_prepare(executable: Path, result_file: Path) -> list[dict[str, str]]:
    if (
        result_file.parent != executable.parent
        or _RESULT_NAME.fullmatch(result_file.name) is None
        or os.path.lexists(result_file)
    ):
        raise NativeInstallError("INSTALL_PROFILE_PREPARE_FAILED", "PRE_UPGRADE_BACKUP")
    try:
        completed = subprocess.run(
            [
                str(executable), "--aqn-internal-prepare-upgrade",
                "--result-file", str(result_file),
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
    except OSError as exc:
        raise NativeInstallError("INSTALL_PROFILE_PREPARE_FAILED", "PRE_UPGRADE_BACKUP") from exc
    # Exit zero means the helper wrote its receipt, even when preparation failed.
    if completed.returncode != 0 or not os.path.lexists(result_file):
        failure = NativeInstallError("INSTALL_PROFILE_PREPARE_FAILED", "PRE_UPGRADE_BACKUP")
        failure.prepare_reason = _UPGRADE_RESULT_ERRORS.get(completed.returncode)
        raise failure
    try:
        with _open_owned_file(result_file, stage="PRE_UPGRADE_BACKUP") as stream:
            data = _read_small(stream, limit=64 * 1024, stage="PRE_UPGRADE_BACKUP")
            opened_identity = os.fstat(stream.fileno())
        value = json.loads(data.decode("utf-8"), object_pairs_hook=_strict_object)
        profiles = _validate_prepare_receipt(value)
        _check_directory(result_file.parent, stage="PRE_UPGRADE_BACKUP")
        current_identity = result_file.lstat()
        if (
            _is_reparse(current_identity)
            or not stat.S_ISREG(current_identity.st_mode)
            or current_identity.st_nlink != 1
            or not _same_file(opened_identity, current_identity)
        ):
            raise NativeInstallError("INSTALL_PATH_REJECTED", "PRE_UPGRADE_BACKUP")
        result_file.unlink()
        return profiles
    except NativeInstallError:
        raise
    except (OSError, UnicodeError, ValueError, json.JSONDecodeError) as exc:
        raise NativeInstallError("INSTALL_PROFILE_PREPARE_FAILED", "PRE_UPGRADE_BACKUP") from exc


def _process_entry_call(fetch, handle, entry, *, stage: str) -> bool:
    ctypes.set_last_error(0)
    if fetch(handle, ctypes.byref(entry)):
        return True
    if ctypes.get_last_error() == 18:  # ERROR_NO_MORE_FILES
        return False
    raise NativeInstallError("INSTALL_PROCESS_INSPECTION_FAILED", stage)


def _assert_executable_not_running(executable: Path) -> None:
    if os.name != "nt":
        raise NativeInstallError("INSTALL_PROCESS_INSPECTION_FAILED", "VERIFY_STOPPED")
    from ctypes import wintypes

    class _ProcessEntry32W(ctypes.Structure):
        _fields_ = [
            ("dwSize", wintypes.DWORD),
            ("cntUsage", wintypes.DWORD),
            ("th32ProcessID", wintypes.DWORD),
            ("th32DefaultHeapID", ctypes.c_size_t),
            ("th32ModuleID", wintypes.DWORD),
            ("cntThreads", wintypes.DWORD),
            ("th32ParentProcessID", wintypes.DWORD),
            ("pcPriClassBase", wintypes.LONG),
            ("dwFlags", wintypes.DWORD),
            ("szExeFile", wintypes.WCHAR * 260),
        ]

    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    snapshot = kernel32.CreateToolhelp32Snapshot
    snapshot.argtypes = [wintypes.DWORD, wintypes.DWORD]
    snapshot.restype = wintypes.HANDLE
    first = kernel32.Process32FirstW
    first.argtypes = [wintypes.HANDLE, ctypes.POINTER(_ProcessEntry32W)]
    first.restype = wintypes.BOOL
    next_process = kernel32.Process32NextW
    next_process.argtypes = [wintypes.HANDLE, ctypes.POINTER(_ProcessEntry32W)]
    next_process.restype = wintypes.BOOL
    open_process = kernel32.OpenProcess
    open_process.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    open_process.restype = wintypes.HANDLE
    query_image = kernel32.QueryFullProcessImageNameW
    query_image.argtypes = [
        wintypes.HANDLE, wintypes.DWORD, wintypes.LPWSTR, ctypes.POINTER(wintypes.DWORD),
    ]
    query_image.restype = wintypes.BOOL
    close_handle = kernel32.CloseHandle
    close_handle.argtypes = [wintypes.HANDLE]
    close_handle.restype = wintypes.BOOL

    handle = snapshot(0x00000002, 0)
    if handle == wintypes.HANDLE(-1).value:
        raise NativeInstallError("INSTALL_PROCESS_INSPECTION_FAILED", "VERIFY_STOPPED")
    try:
        entry = _ProcessEntry32W()
        entry.dwSize = ctypes.sizeof(entry)
        ok = _process_entry_call(first, handle, entry, stage="VERIFY_STOPPED")
        while ok:
            if entry.szExeFile.casefold() == executable.name.casefold():
                process = open_process(0x1000, False, entry.th32ProcessID)
                if not process:
                    raise NativeInstallError("INSTALL_PROCESS_INSPECTION_FAILED", "VERIFY_STOPPED")
                try:
                    buffer = ctypes.create_unicode_buffer(32768)
                    size = wintypes.DWORD(len(buffer))
                    if not query_image(process, 0, buffer, ctypes.byref(size)):
                        raise NativeInstallError("INSTALL_PROCESS_INSPECTION_FAILED", "VERIFY_STOPPED")
                    if os.path.normcase(os.path.abspath(buffer.value)) == os.path.normcase(
                        os.path.abspath(executable)
                    ):
                        raise NativeInstallError("INSTALL_PROCESS_RUNNING", "VERIFY_STOPPED")
                finally:
                    close_handle(process)
            ok = _process_entry_call(next_process, handle, entry, stage="VERIFY_STOPPED")
    finally:
        close_handle(handle)


def _rename_no_clobber(source: Path, destination: Path, *, stage: str) -> None:
    _check_directory(source.parent, stage=stage)
    _check_directory(destination.parent, stage=stage)
    if source.parent != destination.parent or os.path.lexists(destination):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", stage)
    try:
        os.rename(source, destination)
    except FileExistsError as exc:
        raise NativeInstallError("INSTALL_TARGET_CHANGED", stage) from exc
    except OSError as exc:
        raise NativeInstallError("INSTALL_SWAP_FAILED", stage) from exc


def _receipt(
    identity: PackageIdentity,
    install_directory: Path,
    *,
    previous: dict[str, str] | None,
    rollback_directory: Path | None,
    profiles: list[dict[str, str]],
) -> dict[str, Any]:
    value: dict[str, Any] = {
        "build_id": identity.build_id,
        "git_head": identity.git_head,
        "sha256": identity.executable_sha256,
        "manifest_sha256": identity.manifest_sha256,
        "environment_sha256": identity.environment_sha256,
        "install_directory": str(install_directory),
        "installed_utc": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "user_paper_uat": "NOT_READY",
        "companions": [{"path": LICENSE, "sha256": identity.license_sha256}],
    }
    if previous is not None and rollback_directory is not None:
        value["upgrade"] = {
            "previous_build_id": previous["build_id"],
            "previous_sha256": previous["executable_sha256"],
            "rollback_directory": str(rollback_directory),
            "pre_upgrade_profiles": profiles,
            "rollback_hint": (
                "Close all QuantVista processes, move the current install folder aside, "
                "then move rollback_directory back to install_directory. Retain both "
                "the rollback folder and pre-upgrade backup bundles."
            ),
        }
    return value


def _install_fresh(
    snapshot: _PackageSnapshot,
    target: Path,
    expected_environment_sha256: str,
    *,
    empty_target: os.stat_result | None = None,
) -> None:
    _verify_snapshot(snapshot, expected_environment_sha256)
    _check_directory(target.parent, stage="FRESH_COPY")
    if empty_target is None and os.path.lexists(target):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", "FRESH_COPY")
    stage = target.parent / f".{target.name}.fresh-{uuid.uuid4().hex}"
    _create_directory(stage, stage="FRESH_COPY")
    for name in (EXECUTABLE, MANIFEST, LICENSE, ENVIRONMENT):
        if name not in snapshot.streams:
            continue
        _verify_snapshot(snapshot, expected_environment_sha256)
        _copy_exclusive(
            snapshot.streams[name], stage / name,
            getattr(snapshot.identity, {
                EXECUTABLE: "executable_sha256",
                MANIFEST: "manifest_sha256",
                LICENSE: "license_sha256",
                ENVIRONMENT: "environment_sha256",
            }[name]),
            stage="FRESH_COPY",
        )
    _verify_candidate(stage, snapshot.identity, expected_environment_sha256)
    _write_json_exclusive(
        stage / RECEIPT,
        _receipt(
            snapshot.identity, target, previous=None, rollback_directory=None, profiles=[],
        ),
        stage="FRESH_RECEIPT",
    )
    _verify_candidate(stage, snapshot.identity, expected_environment_sha256)
    _hash_owned_file(stage / RECEIPT, stage="FRESH_VERIFY")
    _verify_snapshot(snapshot, expected_environment_sha256)
    if empty_target is None:
        _rename_no_clobber(stage, target, stage="FRESH_COPY")
    else:
        _publish_to_empty_target(stage, target, empty_target)


def _empty_directory(path: Path, *, stage: str) -> os.stat_result | None:
    _check_directory(path, stage=stage)
    try:
        identity = path.lstat()
        if _is_reparse(identity) or not stat.S_ISDIR(identity.st_mode):
            raise NativeInstallError("INSTALL_PATH_REJECTED", stage)
        with os.scandir(path) as entries:
            if next(entries, None) is not None:
                return None
        if not _same_file(identity, path.lstat()):
            raise NativeInstallError("INSTALL_TARGET_CHANGED", stage)
        return identity
    except OSError as exc:
        raise NativeInstallError("INSTALL_PATH_REJECTED", stage) from exc


def _publish_to_empty_target(stage: Path, target: Path, expected: os.stat_result) -> None:
    phase = "FRESH_COPY"
    current = _empty_directory(target, stage=phase)
    if current is None or not _same_file(current, expected):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", phase)
    original = target.parent / f".{target.name}.empty-{uuid.uuid4().hex}"
    _rename_no_clobber(target, original, stage=phase)
    try:
        moved = _empty_directory(original, stage=phase)
        if moved is None or not _same_file(moved, expected):
            raise NativeInstallError("INSTALL_TARGET_CHANGED", phase)
        _rename_no_clobber(stage, target, stage=phase)
    except NativeInstallError as failure:
        try:
            _rename_no_clobber(original, target, stage=phase)
        except NativeInstallError:
            failure.rollback_state = "RESTORE_REQUIRED"
            failure.rollback_directory = str(original)
        else:
            failure.rollback_state = "RESTORED"
        raise
    try:
        # A racing writer can only make this non-recursive removal fail.
        remaining = _empty_directory(original, stage=phase)
        if remaining is not None and _same_file(remaining, expected):
            original.rmdir()
    except (NativeInstallError, OSError):
        pass


def _install_upgrade(
    snapshot: _PackageSnapshot,
    target: Path,
    previous: dict[str, str],
    expected_environment_sha256: str,
) -> str:
    parent = target.parent
    transaction = uuid.uuid4().hex
    stage = parent / f".{target.name}.upgrade-{transaction}"
    rollback = parent / f"{target.name}.rollback-{transaction}"
    failed = parent / f"{target.name}.failed-{transaction}"
    for path in (stage, rollback, failed):
        if os.path.lexists(path):
            raise NativeInstallError("INSTALL_TARGET_CHANGED", "UPGRADE_STAGE")

    _verify_snapshot(snapshot, expected_environment_sha256)
    _assert_expected_old(target, previous)
    _create_directory(stage, stage="UPGRADE_STAGE")
    for name in (EXECUTABLE, MANIFEST, LICENSE, ENVIRONMENT):
        if name not in snapshot.streams:
            continue
        _verify_snapshot(snapshot, expected_environment_sha256)
        _copy_exclusive(
            snapshot.streams[name], stage / name,
            getattr(snapshot.identity, {
                EXECUTABLE: "executable_sha256",
                MANIFEST: "manifest_sha256",
                LICENSE: "license_sha256",
                ENVIRONMENT: "environment_sha256",
            }[name]),
            stage="UPGRADE_STAGE",
        )
    _verify_candidate(stage, snapshot.identity, expected_environment_sha256)

    helper_result = stage / f".aqn-upgrade-{transaction}.json"
    _check_directory(parent, stage="PRE_UPGRADE_BACKUP")
    _verify_snapshot(snapshot, expected_environment_sha256)
    _assert_expected_old(target, previous)
    profiles = _run_upgrade_prepare(stage / EXECUTABLE, helper_result)
    _verify_snapshot(snapshot, expected_environment_sha256)
    _verify_candidate(stage, snapshot.identity, expected_environment_sha256)
    _assert_expected_old(target, previous)
    _assert_executable_not_running(target / EXECUTABLE)
    _write_json_exclusive(
        stage / RECEIPT,
        _receipt(
            snapshot.identity, target, previous=previous,
            rollback_directory=rollback, profiles=profiles,
        ),
        stage="UPGRADE_RECEIPT",
    )
    _verify_candidate(stage, snapshot.identity, expected_environment_sha256)
    _check_directory(parent, stage="SWAP_OLD")
    _verify_snapshot(snapshot, expected_environment_sha256)
    _assert_expected_old(target, previous)
    if os.path.lexists(rollback) or os.path.lexists(failed):
        raise NativeInstallError("INSTALL_TARGET_CHANGED", "SWAP_OLD")
    _assert_executable_not_running(target / EXECUTABLE)
    _check_directory(parent, stage="SWAP_OLD")
    _verify_snapshot(snapshot, expected_environment_sha256)
    _assert_expected_old(target, previous)
    _rename_no_clobber(target, rollback, stage="SWAP_OLD")
    rollback_state = "OLD_RETAINED"
    candidate_swapped = False
    try:
        _assert_expected_old(rollback, previous)
        if os.path.lexists(target):
            raise NativeInstallError("INSTALL_TARGET_CHANGED", "SWAP_CANDIDATE")
        _check_directory(parent, stage="SWAP_CANDIDATE")
        _verify_snapshot(snapshot, expected_environment_sha256)
        _verify_candidate(stage, snapshot.identity, expected_environment_sha256)
        _rename_no_clobber(stage, target, stage="SWAP_CANDIDATE")
        candidate_swapped = True
        _verify_candidate(target, snapshot.identity, expected_environment_sha256)
        _hash_owned_file(target / RECEIPT, stage="POST_SWAP_VERIFY")
        _assert_expected_old(rollback, previous)
    except Exception as failure:
        code = failure.code if isinstance(failure, NativeInstallError) else "INSTALL_POST_SWAP_VERIFY_FAILED"
        candidate_path = target if candidate_swapped else stage
        if candidate_swapped and os.path.lexists(target):
            try:
                _verify_candidate(target, snapshot.identity, expected_environment_sha256)
                _hash_owned_file(target / RECEIPT, stage="POST_SWAP_VERIFY")
                _check_directory(parent, stage="SWAP_CANDIDATE")
                _verify_candidate(target, snapshot.identity, expected_environment_sha256)
                _hash_owned_file(target / RECEIPT, stage="POST_SWAP_VERIFY")
                if not os.path.lexists(failed):
                    _rename_no_clobber(target, failed, stage="SWAP_CANDIDATE")
                    candidate_path = failed
                else:
                    candidate_path = target
            except Exception:
                candidate_path = target
        try:
            _check_directory(parent, stage="SWAP_OLD")
            if not os.path.lexists(target):
                _assert_expected_old(rollback, previous)
                _rename_no_clobber(rollback, target, stage="SWAP_OLD")
                _assert_expected_old(target, previous)
                error = NativeInstallError(code, "POST_SWAP_VERIFY")
                error.rollback_state = "RESTORED"
                error.candidate_path = str(candidate_path)
                raise error from failure
        except NativeInstallError as restore_error:
            if restore_error.rollback_state == "RESTORED":
                raise
        except Exception:
            pass
        error = NativeInstallError(code, "POST_SWAP_VERIFY")
        error.rollback_state = "RESTORE_REQUIRED"
        error.rollback_directory = str(rollback)
        error.candidate_path = str(candidate_path)
        raise error from failure
    return str(rollback)


def install_package(
    package_directory: str | Path,
    install_directory: str | Path,
    *,
    expected_build_id: str,
    expected_manifest_sha256: str,
    expected_executable_sha256: str,
    expected_license_sha256: str,
    expected_environment_sha256: str,
) -> dict[str, Any]:
    """Validate and install one package, preserving rollback material on failure."""
    package = _full_path(package_directory, stage="VALIDATE_PATHS")
    target = _full_path(install_directory, stage="VALIDATE_PATHS")
    if (
        target.parent == target
        or target == package
        or target.is_relative_to(package)
        or package.is_relative_to(target)
    ):
        raise NativeInstallError("INSTALL_PATH_REJECTED", "VALIDATE_PATHS")
    _check_directory(target.parent, stage="VALIDATE_PATHS")
    with _package_snapshot(
        package,
        expected_build_id=expected_build_id,
        expected_manifest_sha256=expected_manifest_sha256,
        expected_executable_sha256=expected_executable_sha256,
        expected_license_sha256=expected_license_sha256,
        expected_environment_sha256=expected_environment_sha256,
    ) as snapshot:
        existing: dict[str, str] | None = None
        empty_target = None
        if os.path.lexists(target):
            empty_target = _empty_directory(target, stage="VALIDATE_EXISTING_INSTALL")
            if empty_target is None:
                existing = _existing_identity(target)
        _verify_snapshot(snapshot, expected_environment_sha256)
        rollback_directory = None
        if existing is None:
            _install_fresh(snapshot, target, expected_environment_sha256, empty_target=empty_target)
        else:
            rollback_directory = _install_upgrade(snapshot, target, existing, expected_environment_sha256)
        result = snapshot.identity.as_dict()
        result["install_mode"] = "UPGRADE" if existing is not None else "FRESH"
        if rollback_directory is not None:
            result["rollback_directory"] = rollback_directory
        return result


def _support_payload(
    *,
    status: str,
    stage: str,
    error_code: str,
    rollback_state: str,
    identity: dict[str, Any] | None,
    helper_exit_code: str,
    prepare_reason: str | None = None,
    prepare_detail: str | None = None,
    target_reason: str | None = None,
) -> bytes:
    if status not in {"SUCCEEDED", "FAILED"}:
        status = "FAILED"
    if stage not in SUPPORT_STAGES:
        stage = "VALIDATE_PATHS"
    if error_code not in SUPPORT_ERRORS:
        error_code = "INSTALL_INTERNAL_ERROR"
    if rollback_state not in {"NOT_STARTED", "OLD_RETAINED", "RESTORE_REQUIRED", "RESTORED"}:
        rollback_state = "RESTORE_REQUIRED"
    if identity is None:
        build_id, manifest_hash, executable_hash = "UNKNOWN", "UNKNOWN", "UNKNOWN"
        license_hash, environment_hash = "UNKNOWN", "UNKNOWN"
        package_identity = "UNVERIFIED"
    else:
        build_id = identity["build_id"]
        manifest_hash = identity["manifest_sha256"]
        executable_hash = identity["executable_sha256"]
        license_hash = identity["companions"][0]["sha256"]
        environment_hash = identity["environment_sha256"]
        package_identity = "VERIFIED"
    lines = [
        f"schema={SUPPORT_SCHEMA}",
        f"status={status}",
        f"stage={stage}",
        f"error_code={error_code}",
        f"rollback_state={rollback_state}",
        f"package_identity={package_identity}",
        f"build_id={build_id}",
        f"package_manifest_sha256={manifest_hash}",
        f"package_sha256={executable_hash}",
        f"license_sha256={license_hash}",
        f"environment_sha256={environment_hash}",
        f"helper_exit_code={helper_exit_code}",
    ]
    if (status == "FAILED" and stage == "PRE_UPGRADE_BACKUP"
            and error_code == "INSTALL_PROFILE_PREPARE_FAILED" and prepare_reason in _PREPARE_REASONS):
        lines.append(f"prepare_reason={prepare_reason}")
        if prepare_reason == "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED" and _is_prepare_layout_detail(prepare_detail):
            lines.append(f"prepare_detail={prepare_detail}")
    elif (status == "FAILED" and stage == "VALIDATE_EXISTING_INSTALL"
          and error_code in {"INSTALL_TARGET_EXISTS_UNKNOWN", "INSTALL_PATH_REJECTED"}
          and target_reason in _TARGET_REASONS):
        lines.append(f"target_reason={target_reason}")
    return ("\r\n".join(lines) + "\r\n").encode("ascii")


def _prepare_support_file(path: Path) -> BinaryIO:
    _check_directory(path.parent, stage="VALIDATE_PATHS")
    if os.path.lexists(path):
        raise OSError("support receipt path already exists")
    descriptor = os.open(
        path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0), 0o600
    )
    stream = os.fdopen(descriptor, "w+b")
    stream.write(b" " * 3072)
    stream.flush()
    os.fsync(stream.fileno())
    stream.seek(0)
    return stream


def _write_support_stream(stream: BinaryIO, payload: bytes) -> None:
    if len(payload) > 3072:
        raise OSError("support receipt exceeds fixed limit")
    stream.seek(0)
    stream.truncate(0)
    stream.write(payload)
    stream.flush()
    os.fsync(stream.fileno())


def _validate_support_result_path(
    support_path: Path, package_path: Path, *, qa_package: bool,
) -> None:
    expected_parent = package_path
    if qa_package:
        local_app_data_value = os.environ.get("LOCALAPPDATA")
        if not local_app_data_value or os.environ.get("AQN_QA_PACKAGE") != "1":
            raise SystemExit(2)
        try:
            local_app_data = _full_path(local_app_data_value, stage="VALIDATE_PATHS")
            expected_root = local_app_data / "AstraQuant-Next-QA"
            for variable in ("AQ_NEXT_DATA_DIR", "AQN_QA_DATA_ROOT"):
                configured = _full_path(os.environ.get(variable), stage="VALIDATE_PATHS")
                if _identity_path_key(configured) != _identity_path_key(expected_root):
                    raise SystemExit(2)
        except (NativeInstallError, TypeError, ValueError):
            raise SystemExit(2) from None
        expected_parent = expected_root / "temp"
        _check_directory(expected_parent, stage="VALIDATE_PATHS")
    if support_path.parent != expected_parent:
        raise SystemExit(2)


def internal_main(arguments: list[str]) -> int:
    """Internal entry called by Inno before desktop/UI startup."""
    import argparse

    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--package-directory", type=Path, required=True)
    parser.add_argument("--install-directory", type=Path, required=True)
    parser.add_argument("--expected-build-id", required=True)
    parser.add_argument("--expected-manifest-sha256", required=True)
    parser.add_argument("--expected-executable-sha256", required=True)
    parser.add_argument("--expected-license-sha256", required=True)
    parser.add_argument("--expected-environment-sha256", required=True)
    parser.add_argument("--support-result-file", type=Path, required=True)
    parser.add_argument("--qa-package", action="store_true")
    options = parser.parse_args(arguments)
    support_path = _full_path(options.support_result_file, stage="VALIDATE_PATHS")
    package_path = _full_path(options.package_directory, stage="VALIDATE_PATHS")
    _validate_support_result_path(
        support_path, package_path, qa_package=options.qa_package,
    )
    identity: dict[str, Any] | None = None
    status, stage, error_code, rollback_state = (
        "FAILED", "VALIDATE_PATHS", "INSTALL_PATH_REJECTED", "NOT_STARTED"
    )
    prepare_reason = None
    prepare_detail = None
    target_reason = None
    try:
        identity = validate_package(
            package_path,
            expected_build_id=options.expected_build_id,
            expected_manifest_sha256=options.expected_manifest_sha256,
            expected_executable_sha256=options.expected_executable_sha256,
            expected_license_sha256=options.expected_license_sha256,
            expected_environment_sha256=options.expected_environment_sha256,
        )
        status, stage, error_code = "READY", "VALIDATE_PACKAGE", "NONE"
    except NativeInstallError as exc:
        stage, error_code, rollback_state = exc.stage, exc.code, exc.rollback_state
    except OSError:
        stage, error_code = "VALIDATE_PATHS", "INSTALL_IO_FAILED"
    except Exception:
        stage, error_code = "VALIDATE_PATHS", "INSTALL_INTERNAL_ERROR"
    try:
        support_stream = _prepare_support_file(support_path)
    except OSError:
        return 2
    try:
        if status == "READY":
            status = "FAILED"
            identity = install_package(
                package_path, options.install_directory,
                expected_build_id=options.expected_build_id,
                expected_manifest_sha256=options.expected_manifest_sha256,
                expected_executable_sha256=options.expected_executable_sha256,
                expected_license_sha256=options.expected_license_sha256,
                expected_environment_sha256=options.expected_environment_sha256,
            )
            status, stage, error_code = "SUCCEEDED", "COMPLETE", "NONE"
            rollback_directory = identity.get("rollback_directory")
            if rollback_directory is not None:
                rollback_path = Path(rollback_directory)
                if not rollback_path.is_absolute() or not os.path.lexists(rollback_path):
                    failure = NativeInstallError("INSTALL_TARGET_CHANGED", "POST_SWAP_VERIFY")
                    failure.rollback_state = "RESTORE_REQUIRED"
                    raise failure
                try:
                    _existing_identity(rollback_path)
                except NativeInstallError as exc:
                    failure = NativeInstallError("INSTALL_TARGET_CHANGED", "POST_SWAP_VERIFY")
                    failure.rollback_state = "RESTORE_REQUIRED"
                    raise failure from exc
                rollback_state = "OLD_RETAINED"
            else:
                rollback_state = "NOT_STARTED"
    except NativeInstallError as exc:
        status = "FAILED"
        prepare_reason = exc.prepare_reason
        prepare_detail = exc.prepare_detail
        target_reason = exc.target_reason
        stage, error_code, rollback_state = exc.stage, exc.code, exc.rollback_state
    except OSError:
        status = "FAILED"
        stage, error_code = "VALIDATE_PATHS", "INSTALL_IO_FAILED"
    except Exception:
        status = "FAILED"
        stage, error_code = "VALIDATE_PATHS", "INSTALL_INTERNAL_ERROR"
    helper_exit = "0" if status == "SUCCEEDED" else "1"
    payload = _support_payload(
        status=status, stage=stage, error_code=error_code,
        rollback_state=rollback_state, identity=identity, helper_exit_code=helper_exit,
        prepare_reason=prepare_reason, prepare_detail=prepare_detail, target_reason=target_reason,
    )
    try:
        _write_support_stream(support_stream, payload)
    except OSError:
        return 2
    finally:
        support_stream.close()
    return 0 if status == "SUCCEEDED" else 1


__all__ = [
    "ENVIRONMENT_ABSENT",
    "NativeInstallError",
    "PackageIdentity",
    "install_package",
    "inspect_installed_candidate_identity",
    "internal_main",
    "validate_package",
]
