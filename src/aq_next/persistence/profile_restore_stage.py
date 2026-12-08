"""Restore verified profile bundles into a new, explicitly stopped staging root.

This module delegates legacy admission to the existing cold backup verifier.
V8 restores additionally require a detached original-authority cut receipt and
hold the authority fence through source revalidation, STOPPED marker binding,
and no-replace publication. No restore path activates a runtime or modifies an
existing profile; every published target remains RESTORE_PENDING/STOPPED.
"""

from __future__ import annotations

import ctypes
import errno
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import sys
import tempfile
from dataclasses import asdict, dataclass
from typing import Any

from . import profile_backup as _profile_backup
from . import profile_restore_attempt_history as _restore_attempt_history
from . import profile_auxiliary_backup as _profile_auxiliary_backup
from aq_next.persistence.profile_lease import LOCK_FILE_NAME as _PROFILE_LEASE_LOCK_NAME
from .path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file
from aq_next.paper_profile import (
    FILE_NAME as _PAPER_PROFILE_NAME,
    MAX_BYTES as _PAPER_PROFILE_MAX_BYTES,
    PaperProfileError,
    parse_paper_profile,
    profile_binding,
    rebind_paper_profile_bytes_for_restore,
)

_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_CHUNK_BYTES = 1024 * 1024
_PENDING_NAME = "restore_pending.json"
_PENDING_SCHEMA_V1 = "AQN-PROFILE-RESTORE-PENDING/1"
_PENDING_SCHEMA_V2 = "AQN-PROFILE-RESTORE-PENDING/2"
_PENDING_SCHEMA_V3 = "AQN-PROFILE-RESTORE-PENDING/3"
_COMPLETED_SCHEMA = "AQN-PROFILE-RESTORE-COMPLETED/1"
_COMPLETION_RECORD_FIELDS = frozenset({
    "schema_id", "scope", "authority_id", "key_id", "completion_id",
    "migration_id", "cut_id", "grant_id", "cut_receipt_sha256",
    "grant_sha256", "migration_sha256", "source_manifest_sha256",
    "target_profile_binding", "target_root_device", "target_root_file_id",
    "destination_path_sha256", "destination_parent_device",
    "destination_parent_file_id", "pending_marker_sha256", "profile_id",
    "account_id", "owner_successor_sha256", "adoption_target_lease_generation",
    "issued_sequence", "signature",
})
_COMPLETED_MARKER_FIELDS = frozenset({
    "schema_id", "state", "runtime_state", "activation_authorized",
    "source_manifest_sha256", "source_profile_manifest_sha256",
    "restored_profile_manifest_sha256", "source_profile_binding",
    "target_profile_binding", "profile_id", "account_id", "restore_grant_id",
    "completion_record", "completion_sha256",
})
_RESTORE_GRANT_ID = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
_FORBIDDEN_OBJECT_NAMES = frozenset({"manifest.json", _PENDING_NAME})


class ProfileRestoreStageError(RuntimeError):
    """Stable, content-free error for a failed restore-stage operation."""

    def __init__(
        self, code: str, *, stage_path: Path | None = None,
        destination_published: bool = False,
    ):
        super().__init__(code)
        self.code = code
        self.stage_path = str(stage_path) if stage_path is not None else None
        self.destination_published = bool(destination_published)


@dataclass(frozen=True, slots=True)
class ProfileRestoreCompletionResult:
    schema_id: str
    status: str
    marker_status: str
    runtime_state: str
    activation_authorized: bool
    completion_id: str
    migration_id: str
    cut_id: str
    grant_id: str
    profile_id: str
    account_id: str
    target_profile_binding: str
    source_manifest_sha256: str
    owner_successor_sha256: str
    completion_sha256: str


def _verify_profile_backup(
    bundle_dir: Path, *, expected_manifest_sha256: str | None = None
):
    """Private seam for the existing production cold verifier.

    Tests may replace this seam only with controlled fixtures. There is no
    public verifier injection parameter, and a production call always reaches
    ``profile_backup.verify_profile_backup`` here.
    """
    return _profile_backup.verify_profile_backup(
        bundle_dir, expected_manifest_sha256=expected_manifest_sha256
    )


def _path_key(path: Path) -> str:
    return os.path.normcase(os.path.normpath(str(path)))


def _is_within(path: Path, parent: Path) -> bool:
    try:
        Path(_path_key(path)).relative_to(Path(_path_key(parent)))
        return True
    except ValueError:
        return False


def _directory_identity(value: os.stat_result) -> tuple[int, int, int, int]:
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(stat.S_IFMT(value.st_mode)),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _directory_snapshot(value: os.stat_result) -> tuple[int, ...]:
    return _directory_identity(value) + (int(value.st_mtime_ns), int(value.st_ctime_ns))

def _file_identity(value: os.stat_result) -> tuple[int, ...]:
    return (
        int(value.st_dev),
        int(value.st_ino),
        int(stat.S_IFMT(value.st_mode)),
        int(value.st_size),
        int(value.st_mtime_ns),
        int(value.st_ctime_ns),
        int(value.st_nlink),
        int(getattr(value, "st_file_attributes", 0)),
    )


def _same_file_handle(path_stat: os.stat_result, handle_stat: os.stat_result) -> bool:
    """Compare path/open identity without Windows lstat/fstat ctime noise.

    Windows may report different ``st_ctime_ns`` values for one file when
    inspected by path and by open handle. Callers still compare the path
    snapshot before and after and verify the complete content hash.
    """
    def stable_identity(value: os.stat_result) -> tuple[int, ...]:
        return (
            int(value.st_dev),
            int(value.st_ino),
            int(stat.S_IFMT(value.st_mode)),
            int(value.st_size),
            int(value.st_mtime_ns),
            int(value.st_nlink),
            int(getattr(value, "st_file_attributes", 0)),
        )

    return stable_identity(path_stat) == stable_identity(handle_stat)


def _preflight_paths(bundle_dir: str | os.PathLike[str], destination: str | os.PathLike[str]):
    try:
        bundle = Path(bundle_dir).expanduser().absolute()
        assert_owned_directory(bundle)
        bundle_real = bundle.resolve(strict=True)

        raw_destination = os.fspath(destination)
        if not isinstance(raw_destination, str) or not raw_destination or "\x00" in raw_destination:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_INVALID")
        if raw_destination.startswith(("\\\\?\\", "\\\\.\\")):
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_ALIAS")
        if any(part in {".", ".."} for part in raw_destination.replace("\\", "/").split("/")):
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_ALIAS")
        candidate = Path(raw_destination)
        if not candidate.is_absolute() or candidate.name in {"", ".", ".."}:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_INVALID")
        if any(char in candidate.name for char in ("/", "\\", ":", "\x00")):
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_ALIAS")

        parent = candidate.parent
        assert_owned_directory(parent)
        parent_real = parent.resolve(strict=True)
        if os.path.normpath(str(parent.absolute())) != os.path.normpath(str(parent_real)):
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_ALIAS")
        parent_info = assert_owned_directory(parent_real)
        if parent_info is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PARENT_UNSAFE")
        target = parent_real / candidate.name

        try:
            target.lstat()
        except FileNotFoundError:
            pass
        else:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_EXISTS")

        # A sibling stage must never be created inside the source bundle.
        if _is_within(parent_real, bundle_real) or _is_within(target, bundle_real):
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_DESTINATION_OVERLAP")
        return bundle_real, target, parent_real, _directory_identity(parent_info)
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError, RuntimeError, ValueError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_PATH_UNSAFE") from exc


def _require_eligible(
    bundle: Path, *, expected_manifest_sha256: str | None = None
) -> str:
    try:
        result = _verify_profile_backup(
            bundle, expected_manifest_sha256=expected_manifest_sha256
        )
    except Exception as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COLD_VERIFICATION_FAILED") from exc
    if (
        getattr(result, "status", None) != "PASS"
        or getattr(result, "restore_eligible", None) is not True
    ):
        raise ProfileRestoreStageError("PROFILE_RESTORE_NOT_ELIGIBLE")
    digest = getattr(result, "manifest_sha256", None)
    if type(digest) is not str or _SHA256.fullmatch(digest) is None:
        raise ProfileRestoreStageError("PROFILE_RESTORE_MANIFEST_DIGEST_INVALID")
    return digest


def _read_manifest(bundle: Path) -> tuple[bytes, str, dict[str, Any]]:
    manifest_path = bundle / "manifest.json"
    try:
        assert_owned_directory(bundle)
        before = assert_regular_owned_file(manifest_path)
        if before is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_MANIFEST_INVALID")
        with manifest_path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not _same_file_handle(before, opened):
                raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
            raw = stream.read()
        assert_owned_directory(bundle)
        after = assert_regular_owned_file(manifest_path)
        if after is None or _file_identity(before) != _file_identity(after):
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
        parsed = json.loads(raw.decode("utf-8"))
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_MANIFEST_INVALID") from exc
    if type(parsed) is not dict or type(parsed.get("objects")) is not list:
        raise ProfileRestoreStageError("PROFILE_RESTORE_MANIFEST_INVALID")
    return raw, hashlib.sha256(raw).hexdigest(), parsed


def _object_records(objects: list[Any]) -> tuple[tuple[str, int, str], ...]:
    records: list[tuple[str, int, str]] = []
    seen: set[str] = set()
    for item in objects:
        if type(item) is not dict:
            raise ProfileRestoreStageError("PROFILE_RESTORE_OBJECT_RECORD_INVALID")
        relative = item.get("relative_path")
        size = item.get("artifact_bytes")
        digest = item.get("artifact_sha256")
        if (
            type(relative) is not str
            or not relative
            or "\\" in relative
            or "\x00" in relative
            or type(size) is not int
            or size < 0
            or type(digest) is not str
            or _SHA256.fullmatch(digest) is None
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_OBJECT_RECORD_INVALID")
        parts = relative.split("/")
        pure = PurePosixPath(relative)
        if (
            pure.is_absolute()
            or pure.as_posix() != relative
            or any(part in {"", ".", ".."} or ":" in part for part in parts)
            or relative in _FORBIDDEN_OBJECT_NAMES
            or any(part.casefold() in _profile_backup._SECRET_NAMES_CASEFOLD for part in parts)
            or relative in {".aq-next-profile.lock", ".aqn-profile-child-family.json"}
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_OBJECT_PATH_INVALID")
        folded = relative.casefold()
        if folded in seen:
            raise ProfileRestoreStageError("PROFILE_RESTORE_OBJECT_PATH_INVALID")
        seen.add(folded)
        records.append((relative, size, digest))

    files = {relative.casefold() for relative, _size, _digest in records}
    for relative, _size, _digest in records:
        parts = relative.split("/")
        if any("/".join(parts[:index]).casefold() in files for index in range(1, len(parts))):
            raise ProfileRestoreStageError("PROFILE_RESTORE_OBJECT_PATH_INVALID")
    return tuple(sorted(records, key=lambda row: row[0]))


def _ensure_stage_parent(stage: Path, relative: str) -> Path:
    pure = PurePosixPath(relative)
    cursor = stage
    stage_real = stage.resolve(strict=True)
    for part in pure.parts[:-1]:
        cursor = cursor / part
        try:
            cursor.mkdir()
        except FileExistsError:
            pass
        try:
            assert_owned_directory(cursor)
            if not _is_within(cursor.resolve(strict=True), stage_real):
                raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE")
        except (OSError, PathGuardError) as exc:
            raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE") from exc
    return cursor / pure.name


def _hash_regular_file(path: Path) -> tuple[int, str]:
    try:
        before = assert_regular_owned_file(path)
        if before is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_COPIED_OBJECT_INVALID")
        digest = hashlib.sha256()
        size = 0
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not _same_file_handle(before, opened):
                raise ProfileRestoreStageError("PROFILE_RESTORE_FILE_CHANGED")
            while True:
                chunk = stream.read(_CHUNK_BYTES)
                if not chunk:
                    break
                digest.update(chunk)
                size += len(chunk)
        after = assert_regular_owned_file(path)
        if after is None or _file_identity(before) != _file_identity(after) or size != before.st_size:
            raise ProfileRestoreStageError("PROFILE_RESTORE_FILE_CHANGED")
        return size, digest.hexdigest()
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COPIED_OBJECT_INVALID") from exc


def _copy_verified_file(
    source: Path, destination: Path, expected_size: int, expected_digest: str
) -> None:
    try:
        before = assert_regular_owned_file(source)
        if before is None or before.st_size != expected_size:
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_OBJECT_INVALID")
        descriptor = os.open(
            destination,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
        digest = hashlib.sha256()
        size = 0
        try:
            with source.open("rb") as reader:
                if not _same_file_handle(before, os.fstat(reader.fileno())):
                    raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
                while True:
                    chunk = reader.read(_CHUNK_BYTES)
                    if not chunk:
                        break
                    digest.update(chunk)
                    size += len(chunk)
                    view = memoryview(chunk)
                    while view:
                        written = os.write(descriptor, view)
                        if written <= 0:
                            raise OSError("restore-stage write made no progress")
                        view = view[written:]
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        after = assert_regular_owned_file(source)
        if after is None or _file_identity(before) != _file_identity(after):
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
        if size != expected_size or digest.hexdigest() != expected_digest:
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_OBJECT_MISMATCH")
        if _hash_regular_file(destination) != (expected_size, expected_digest):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COPIED_OBJECT_MISMATCH")
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COPY_FAILED") from exc


def _write_exclusive(path: Path, raw: bytes) -> None:
    try:
        descriptor = os.open(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_BINARY", 0),
            0o600,
        )
        try:
            view = memoryview(raw)
            while view:
                written = os.write(descriptor, view)
                if written <= 0:
                    raise OSError("restore-stage marker write made no progress")
                view = view[written:]
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    except OSError as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_MARKER_WRITE_FAILED") from exc


def _write_stage_replacement(
    path: Path,
    raw: bytes,
    *,
    expected_sha256: str | None = None,
) -> None:
    """Atomically replace one owned file, optionally requiring its old digest."""
    temporary: Path | None = None
    try:
        before = assert_regular_owned_file(path)
        if before is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_SOURCE_INVALID")
        if expected_sha256 is not None and (
            _SHA256.fullmatch(expected_sha256) is None
            or _hash_regular_file(path)[1] != expected_sha256
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_CHANGED")
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{path.name}.", suffix=".rebind", dir=str(path.parent)
        )
        temporary = Path(temporary_name)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        current = assert_regular_owned_file(path)
        if (
            current is None
            or _file_identity(before) != _file_identity(current)
            or (
                expected_sha256 is not None
                and _hash_regular_file(path)[1] != expected_sha256
            )
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_SOURCE_CHANGED")
        os.replace(temporary, path)
        temporary = None
        if _hash_regular_file(path) != (len(raw), hashlib.sha256(raw).hexdigest()):
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_WRITE_MISMATCH")
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_WRITE_FAILED") from exc
    finally:
        if temporary is not None:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass


def _profile_binding_for_new_root(root: Path) -> str:
    """Compute the binding that strict resolution will yield after publish."""
    try:
        parent = root.parent.resolve(strict=True)
        assert_owned_directory(parent)
    except (OSError, PathGuardError, RuntimeError, ValueError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PATH_UNSAFE") from exc
    candidate = parent / root.name
    try:
        candidate.lstat()
    except FileNotFoundError:
        normalized = os.path.normcase(os.path.normpath(str(candidate)))
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    except (OSError, PathGuardError, RuntimeError, ValueError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PATH_UNSAFE") from exc
    raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_EXISTS")


def _rebind_staged_profile_manifest(
    *,
    stage: Path,
    destination: Path,
    source: Any,
    source_manifest_sha256: str,
    records: tuple[tuple[str, int, str], ...],
    expected_files: dict[str, tuple[int, str]],
) -> dict[str, str] | None:
    """Rebind an included Paper manifest and return its pending-marker facts."""
    record = next((item for item in records if item[0] == _PAPER_PROFILE_NAME), None)
    if record is None:
        return None
    relative, expected_size, source_file_sha256 = record
    path = stage / relative
    try:
        source_info = assert_regular_owned_file(path)
        if source_info is None or source_info.st_size != expected_size:
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_SOURCE_INVALID")
        if _hash_regular_file(path) != (expected_size, source_file_sha256):
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_SOURCE_CHANGED")
        source_raw = path.read_bytes()
        if hashlib.sha256(source_raw).hexdigest() != source_file_sha256:
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_SOURCE_CHANGED")
        source_profile = parse_paper_profile(source_raw)
        legacy_source_fields = {
            "profile_id", "account_id", "profile_binding_sha256",
        }
        v8_source_fields = legacy_source_fields | {"root_identity"}
        source_fields = frozenset(source) if type(source) is dict else frozenset()
        source_shape_valid = type(source) is dict and source_fields in {
            frozenset(legacy_source_fields), frozenset(v8_source_fields),
        }
        if source_shape_valid and source_fields == frozenset(v8_source_fields):
            root_identity = source.get("root_identity")
            source_shape_valid = (
                type(root_identity) is dict
                and set(root_identity) == {
                    "profile_binding_sha256", "volume_id", "file_id",
                }
                and root_identity.get("profile_binding_sha256")
                == source.get("profile_binding_sha256")
                and type(root_identity.get("volume_id")) is str
                and bool(root_identity["volume_id"])
                and type(root_identity.get("file_id")) is str
                and bool(root_identity["file_id"])
            )
        if not source_shape_valid or (
            source_profile.profile_id != source.get("profile_id")
            or source_profile.account_id != source.get("account_id")
            or source_profile.profile_binding != source.get("profile_binding_sha256")
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_PROFILE_MISMATCH")
        target_binding = _profile_binding_for_new_root(destination)
        rebound_raw = rebind_paper_profile_bytes_for_restore(
            source_raw, target_profile_binding=target_binding
        )
        rebound_profile = parse_paper_profile(rebound_raw)
        if (
            rebound_profile.profile_id != source_profile.profile_id
            or rebound_profile.account_id != source_profile.account_id
            or rebound_profile.profile_binding != target_binding
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_INVALID")
        rebound_sha256 = hashlib.sha256(rebound_raw).hexdigest()
        if rebound_raw != source_raw:
            _write_stage_replacement(path, rebound_raw)
        expected_files[relative] = (len(rebound_raw), rebound_sha256)
        return {
            "source_manifest_sha256": source_manifest_sha256,
            "source_profile_manifest_sha256": source_file_sha256,
            "restored_profile_manifest_sha256": rebound_sha256,
            "source_profile_binding": source_profile.profile_binding,
            "target_profile_binding": target_binding,
            "profile_id": source_profile.profile_id,
            "account_id": source_profile.account_id,
        }
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError, PaperProfileError, RuntimeError, ValueError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_REBIND_FAILED") from exc


def _write_pending_v3(
    stage: Path,
    *,
    restore_grant_id: str,
    source_manifest_sha256: str,
    rebind_facts: dict[str, str] | None,
) -> bytes:
    """Write the exact STOPPED marker that an authority target grant binds."""
    if (
        type(restore_grant_id) is not str
        or _RESTORE_GRANT_ID.fullmatch(restore_grant_id) is None
        or type(rebind_facts) is not dict
        or set(rebind_facts) != {
            "source_manifest_sha256", "source_profile_manifest_sha256",
            "restored_profile_manifest_sha256",
            "source_profile_binding", "target_profile_binding", "profile_id", "account_id",
        }
        or rebind_facts.get("source_manifest_sha256") != source_manifest_sha256
        or type(source_manifest_sha256) is not str
        or _SHA256.fullmatch(source_manifest_sha256) is None
        or any(
            type(rebind_facts.get(name)) is not str
            or _SHA256.fullmatch(rebind_facts[name]) is None
            for name in (
                "source_profile_manifest_sha256", "restored_profile_manifest_sha256",
                "source_profile_binding", "target_profile_binding",
            )
        )
        or any(
            type(rebind_facts.get(name)) is not str
            or not rebind_facts[name]
            or rebind_facts[name].strip() != rebind_facts[name]
            for name in ("profile_id", "account_id")
        )
    ):
        raise ProfileRestoreStageError("PROFILE_RESTORE_MARKER_INVALID")
    pending = {
        "schema_id": _PENDING_SCHEMA_V3,
        "state": "RESTORE_PENDING",
        "runtime_state": "STOPPED",
        "activation_authorized": False,
        "source_manifest_sha256": source_manifest_sha256,
        **rebind_facts,
        "restore_grant_id": restore_grant_id,
    }
    marker_raw = (
        json.dumps(
            pending,
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ) + "\n"
    ).encode("utf-8")
    try:
        _write_exclusive(stage / _PENDING_NAME, marker_raw)
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_MARKER_WRITE_FAILED", stage_path=stage) from exc
    return marker_raw


def _audit_stage(stage: Path, expected: dict[str, tuple[int, str]]) -> None:
    actual_files: set[str] = set()
    actual_dirs: set[str] = set()
    stack = [stage]
    try:
        while stack:
            directory = stack.pop()
            assert_owned_directory(directory)
            with os.scandir(directory) as scan:
                entries = sorted(scan, key=lambda entry: entry.name)
            for entry in entries:
                path = Path(entry.path)
                info = path.lstat()
                if stat.S_ISLNK(info.st_mode) or _profile_backup._is_reparse(info):
                    raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE")
                relative = path.relative_to(stage).as_posix()
                if stat.S_ISDIR(info.st_mode):
                    actual_dirs.add(relative)
                    stack.append(path)
                elif stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    actual_files.add(relative)
                else:
                    raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE")
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE") from exc

    expected_dirs: set[str] = set()
    for relative in expected:
        parent = PurePosixPath(relative).parent
        while parent.as_posix() != ".":
            expected_dirs.add(parent.as_posix())
            parent = parent.parent
    if actual_files != set(expected) or actual_dirs != expected_dirs:
        raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_INVENTORY_MISMATCH")
    for relative, identity in expected.items():
        if _hash_regular_file(stage.joinpath(*PurePosixPath(relative).parts)) != identity:
            raise ProfileRestoreStageError("PROFILE_RESTORE_COPIED_OBJECT_MISMATCH")


def _publish_no_replace(stage: Path, destination: Path) -> None:
    """Atomically rename a directory without replacing an existing leaf."""
    if os.name == "nt":
        # On Windows os.rename fails if the destination already exists.
        os.rename(stage, destination)
        return
    if sys.platform.startswith("linux"):
        libc = ctypes.CDLL(None, use_errno=True)
        renameat2 = getattr(libc, "renameat2", None)
        if renameat2 is None:
            raise OSError(errno.ENOTSUP, "no-replace directory rename is unavailable")
        renameat2.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
        renameat2.restype = ctypes.c_int
        result = renameat2(-100, os.fsencode(stage), -100, os.fsencode(destination), 1)
        if result != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(destination))
        return
    if sys.platform == "darwin":
        libc = ctypes.CDLL(None, use_errno=True)
        renamex_np = getattr(libc, "renamex_np", None)
        if renamex_np is None:
            raise OSError(errno.ENOTSUP, "no-replace directory rename is unavailable")
        renamex_np.argtypes = [ctypes.c_char_p, ctypes.c_char_p, ctypes.c_uint]
        renamex_np.restype = ctypes.c_int
        result = renamex_np(os.fsencode(stage), os.fsencode(destination), 0x00000004)
        if result != 0:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(destination))
        return
    raise OSError(errno.ENOTSUP, "no-replace directory rename is unavailable")


def _unique_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate marker key")
        result[key] = value
    return result


def _completion_canonical(value: object) -> bytes:
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def _valid_completed_marker_structure(body: dict[str, Any]) -> bool:
    try:
        record = body.get("completion_record")
        if (
            set(body) != _COMPLETED_MARKER_FIELDS
            or body.get("schema_id") != _COMPLETED_SCHEMA
            or body.get("state") != "RESTORE_COMPLETED"
            or body.get("runtime_state") != "STOPPED"
            or body.get("activation_authorized") is not False
            or type(record) is not dict
            or set(record) != _COMPLETION_RECORD_FIELDS
            or record.get("schema_id") != "AQN-PROFILE-RESTORE-COMPLETION/1"
            or record.get("scope") != "PRODUCTION"
            or not all(
                type(record.get(name)) is str
                and _SHA256.fullmatch(record[name]) is not None
                for name in (
                    "key_id", "cut_receipt_sha256", "grant_sha256",
                    "migration_sha256", "source_manifest_sha256",
                    "target_profile_binding", "destination_path_sha256",
                    "pending_marker_sha256", "owner_successor_sha256",
                    "signature",
                )
            )
            or any(
                type(record.get(name)) is not str
                or _RESTORE_GRANT_ID.fullmatch(record[name]) is None
                for name in (
                    "authority_id", "completion_id", "migration_id", "cut_id",
                    "grant_id",
                )
            )
            or record.get("completion_id") != record.get("migration_id")
            or any(
                type(record.get(name)) is not int or record[name] < 0
                for name in (
                    "target_root_device", "target_root_file_id",
                    "destination_parent_device", "destination_parent_file_id",
                )
            )
            or any(
                type(record.get(name)) is not int or record[name] < 1
                for name in (
                    "adoption_target_lease_generation", "issued_sequence",
                )
            )
            or any(
                type(record.get(name)) is not str
                or not record[name]
                or record[name].strip() != record[name]
                for name in ("profile_id", "account_id")
            )
            or type(body.get("completion_sha256")) is not str
            or _SHA256.fullmatch(body["completion_sha256"]) is None
            or hashlib.sha256(_completion_canonical(record)).hexdigest()
            != body["completion_sha256"]
            or record.get("source_manifest_sha256") != body.get("source_manifest_sha256")
            or record.get("target_profile_binding") != body.get("target_profile_binding")
            or record.get("profile_id") != body.get("profile_id")
            or record.get("account_id") != body.get("account_id")
            or record.get("grant_id") != body.get("restore_grant_id")
        ):
            return False
        return True
    except (TypeError, ValueError):
        return False


def _valid_completed_marker_body(root: Path, body: dict[str, Any]) -> bool:
    if not _valid_completed_marker_structure(body):
        return False
    try:
        record = body["completion_record"]
        root_info = assert_owned_directory(root)
        parent_info = assert_owned_directory(root.parent)
        if root_info is None or parent_info is None:
            return False
        target_key = _path_key(root)
        return (
            int(root_info.st_dev) == record["target_root_device"]
            and int(root_info.st_ino) == record["target_root_file_id"]
            and int(parent_info.st_dev) == record["destination_parent_device"]
            and int(parent_info.st_ino) == record["destination_parent_file_id"]
            and hashlib.sha256(target_key.encode("utf-8")).hexdigest()
            == record["destination_path_sha256"]
        )
    except (OSError, PathGuardError, TypeError, ValueError):
        return False


def validate_profile_restore_completion_archive(raw: bytes) -> dict[str, Any]:
    """Validate historical completion facts, never current execution authority.

    Live capture must separately verify the completion against its original
    Authority. The new V8 cut binds these bytes for cold checks on another host;
    old directory/inode facts are history and are not compared to that host.
    """
    try:
        if type(raw) is not bytes or not raw or len(raw) > 64 * 1024:
            raise ValueError
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
        if type(body) is not dict or not _valid_completed_marker_structure(body):
            raise ValueError
        if any(
            type(body.get(field)) is not str or _SHA256.fullmatch(body[field]) is None
            for field in (
                "source_manifest_sha256", "source_profile_manifest_sha256",
                "restored_profile_manifest_sha256", "source_profile_binding",
                "target_profile_binding",
            )
        ):
            raise ValueError
        return body
    except Exception as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_ARCHIVE_INVALID") from exc


def read_profile_restore_completion_archive(
    *, profile_cut_authority: object, target_profile_lease: object,
) -> bytes:
    """Read exact historical bytes only after original-owner completion checks."""
    result = verify_profile_restore_completion(
        profile_cut_authority=profile_cut_authority,
        target_profile_lease=target_profile_lease,
    )
    root = Path(target_profile_lease.profile_root).expanduser().absolute()
    raw = _read_verified_restore_marker(root)
    body = validate_profile_restore_completion_archive(raw)
    if _completion_result(body) != result or not _valid_completed_marker_body(root, body):
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_ARCHIVE_CHANGED")
    target_profile_lease.assert_owner()
    return raw


def _verify_restore_pending_marker_contents(
    profile_root: str | os.PathLike[str],
    *,
    expected_target_profile_binding: str | None = None,
) -> str:
    """Return ABSENT, PENDING, or INVALID after a read-only marker check.

    INVALID covers malformed, mismatched, unsafe, and unreadable state. It
    must be treated as blocked by every normal product entry. This helper
    never treats a marker as activation authority.
    """
    try:
        root = Path(profile_root).expanduser().absolute()
        before_root = assert_owned_directory(root)
        if before_root is None:
            return "INVALID"
        marker_path = root / _PENDING_NAME
        before_root_snapshot = _directory_snapshot(before_root)
        try:
            before = assert_regular_owned_file(marker_path, allow_missing=True)
        except (OSError, PathGuardError):
            return "INVALID"
        if before is None:
            after_marker = assert_regular_owned_file(marker_path, allow_missing=True)
            after_root = assert_owned_directory(root)
            if (
                after_marker is not None
                or after_root is None
                or before_root_snapshot != _directory_snapshot(after_root)
            ):
                return "INVALID"
            return "ABSENT"
        with marker_path.open("rb") as stream:
            if not _same_file_handle(before, os.fstat(stream.fileno())):
                return "INVALID"
            raw = stream.read()
        after_root = assert_owned_directory(root)
        after = assert_regular_owned_file(marker_path)
        if (
            after_root is None
            or _directory_identity(before_root) != _directory_identity(after_root)
            or after is None
            or _file_identity(before) != _file_identity(after)
        ):
            return "INVALID"
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
        if type(body) is not dict:
            return "INVALID"
        if expected_target_profile_binding is not None and (
            type(expected_target_profile_binding) is not str
            or _SHA256.fullmatch(expected_target_profile_binding) is None
            or body.get("schema_id") not in {_PENDING_SCHEMA_V3, _COMPLETED_SCHEMA}
        ):
            return "INVALID"
        common = (
            body.get("runtime_state") == "STOPPED"
            and body.get("activation_authorized") is False
            and type(body.get("source_manifest_sha256")) is str
            and _SHA256.fullmatch(body["source_manifest_sha256"]) is not None
        )
        completed = body.get("schema_id") == _COMPLETED_SCHEMA
        if completed:
            if (
                not common
                or body.get("state") != "RESTORE_COMPLETED"
                or not _valid_completed_marker_body(root, body)
            ):
                return "INVALID"
        elif body.get("state") != "RESTORE_PENDING":
            return "INVALID"
        if body.get("schema_id") == _PENDING_SCHEMA_V1:
            if set(body) != {
                "schema_id", "state", "runtime_state", "activation_authorized",
                "source_manifest_sha256",
            } or not common:
                return "INVALID"
            return "PENDING"
        v2_fields = {
            "schema_id", "state", "runtime_state", "activation_authorized",
            "source_manifest_sha256", "source_profile_manifest_sha256",
            "restored_profile_manifest_sha256", "source_profile_binding",
            "target_profile_binding", "profile_id", "account_id",
        }
        schema_id = body.get("schema_id")
        expected_fields = (
            v2_fields | {"restore_grant_id"}
            if schema_id == _PENDING_SCHEMA_V3
            else v2_fields
        )
        if completed:
            expected_fields = _COMPLETED_MARKER_FIELDS
        if (
            schema_id not in {_PENDING_SCHEMA_V2, _PENDING_SCHEMA_V3, _COMPLETED_SCHEMA}
            or set(body) != expected_fields
            or not common
        ):
            return "INVALID"
        if schema_id == _PENDING_SCHEMA_V3 and (
            type(body.get("restore_grant_id")) is not str
            or _RESTORE_GRANT_ID.fullmatch(body["restore_grant_id"]) is None
        ):
            return "INVALID"
        for field in (
            "source_profile_manifest_sha256", "restored_profile_manifest_sha256",
            "source_profile_binding", "target_profile_binding",
        ):
            if type(body.get(field)) is not str or _SHA256.fullmatch(body[field]) is None:
                return "INVALID"
        if (
            type(body.get("profile_id")) is not str or not body["profile_id"].strip()
            or type(body.get("account_id")) is not str or not body["account_id"].strip()
            or (
                profile_binding(root)
                if expected_target_profile_binding is None
                else expected_target_profile_binding
            ) != body["target_profile_binding"]
        ):
            return "INVALID"
        profile_path = root / _PAPER_PROFILE_NAME
        profile_before = assert_regular_owned_file(profile_path)
        if profile_before is None or profile_before.st_size > _PAPER_PROFILE_MAX_BYTES:
            return "INVALID"
        with profile_path.open("rb") as stream:
            if not _same_file_handle(profile_before, os.fstat(stream.fileno())):
                return "INVALID"
            profile_raw = stream.read(_PAPER_PROFILE_MAX_BYTES + 1)
        profile_after = assert_regular_owned_file(profile_path)
        if (
            profile_after is None
            or _file_identity(profile_before) != _file_identity(profile_after)
            or len(profile_raw) > _PAPER_PROFILE_MAX_BYTES
            or hashlib.sha256(profile_raw).hexdigest()
            != body["restored_profile_manifest_sha256"]
        ):
            return "INVALID"
        manifest = parse_paper_profile(profile_raw)
        if (
            manifest.profile_id != body["profile_id"]
            or manifest.account_id != body["account_id"]
            or manifest.profile_binding != body["target_profile_binding"]
        ):
            return "INVALID"
        after_root = assert_owned_directory(root)
        if after_root is None or _directory_identity(before_root) != _directory_identity(after_root):
            return "INVALID"
        return "COMPLETED" if completed else "PENDING"
    except Exception:
        # Missing/unreadable ancestry, malformed JSON, and unexpected I/O all
        # fail closed rather than granting activation.
        return "INVALID"


def verify_restore_pending_marker(profile_root: str | os.PathLike[str]) -> str:
    """Verify a marker against the binding of this exact published root."""
    return _verify_restore_pending_marker_contents(profile_root)


def _read_verified_restore_marker(profile_root: Path) -> bytes:
    try:
        before_root = assert_owned_directory(profile_root)
        if before_root is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_TARGET_INVALID")
        path = profile_root / _PENDING_NAME
        before = assert_regular_owned_file(path)
        if before is None or before.st_size <= 0 or before.st_size > 64 * 1024:
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_INVALID")
        with path.open("rb") as stream:
            if not _same_file_handle(before, os.fstat(stream.fileno())):
                raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_CHANGED")
            raw = stream.read(64 * 1024 + 1)
        after = assert_regular_owned_file(path)
        after_root = assert_owned_directory(profile_root)
        if (
            len(raw) > 64 * 1024
            or after is None
            or after_root is None
            or _file_identity(before) != _file_identity(after)
            or _directory_identity(before_root) != _directory_identity(after_root)
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_CHANGED")
        return raw
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_INVALID") from exc


def _completion_result(body: dict[str, Any]) -> ProfileRestoreCompletionResult:
    record = body["completion_record"]
    return ProfileRestoreCompletionResult(
        schema_id="AQN-PROFILE-RESTORE-COMPLETION-RESULT/1",
        status="COMPLETED_STOPPED",
        marker_status="COMPLETED",
        runtime_state="STOPPED",
        activation_authorized=False,
        completion_id=record["completion_id"],
        migration_id=record["migration_id"],
        cut_id=record["cut_id"],
        grant_id=record["grant_id"],
        profile_id=record["profile_id"],
        account_id=record["account_id"],
        target_profile_binding=record["target_profile_binding"],
        source_manifest_sha256=record["source_manifest_sha256"],
        owner_successor_sha256=record["owner_successor_sha256"],
        completion_sha256=body["completion_sha256"],
    )


def verify_profile_restore_completion(
    *,
    profile_cut_authority: object,
    target_profile_lease: object,
) -> ProfileRestoreCompletionResult:
    """Verify the terminal marker against its authenticated Authority event."""
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileCutAuthorityError,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    if type(profile_cut_authority) is not ProfileCutAuthority:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_AUTHORITY_REQUIRED")
    if type(target_profile_lease) is not ProfileLease:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_LEASE_REQUIRED")
    try:
        target_profile_lease.assert_owner()
        root = Path(target_profile_lease.profile_root).expanduser().absolute()
        if verify_restore_pending_marker(root) != "COMPLETED":
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_NOT_VERIFIED")
        raw = _read_verified_restore_marker(root)
        body = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
        if type(body) is not dict or not _valid_completed_marker_body(root, body):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_INVALID")
        marker_record = body["completion_record"]
        authority_record = profile_cut_authority.load_restore_completion(
            marker_record["migration_id"],
        )
        if asdict(authority_record) != marker_record:
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_AUTHORITY_MISMATCH")
        target_profile_lease.assert_owner()
        return _completion_result(body)
    except ProfileRestoreStageError:
        raise
    except (
        OSError, PathGuardError, ProfileCutAuthorityError, KeyError, ValueError, TypeError,
    ) as exc:
        code = getattr(exc, "code", "PROFILE_RESTORE_COMPLETION_VERIFICATION_FAILED")
        if type(code) is not str or not code.startswith(("PROFILE_CUT_", "PROFILE_LEASE_")):
            code = "PROFILE_RESTORE_COMPLETION_VERIFICATION_FAILED"
        raise ProfileRestoreStageError(code) from exc


def resume_interrupted_profile_restore_completion(
    *,
    profile_cut_authority: object,
    target_profile_lease: object,
    bundle_dir: str | os.PathLike[str],
) -> ProfileRestoreCompletionResult | None:
    """Finish a durable Authority completion whose target marker is pending.

    ``None`` means no authenticated completion event matches this grant,
    marker digest, and physical target. Callers may then run the normal
    first-time adoption checks. A matched event is resumed through the same
    completion owner API and does not require revalidating a source cut that
    may have been revoked after the event was written.
    """
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileCutAuthorityError,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    if type(profile_cut_authority) is not ProfileCutAuthority:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_AUTHORITY_REQUIRED")
    if type(target_profile_lease) is not ProfileLease:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_LEASE_REQUIRED")
    try:
        target_profile_lease.assert_owner()
        root = Path(target_profile_lease.profile_root).expanduser().absolute()
        if verify_restore_pending_marker(root) != "PENDING":
            return None
        pending_raw = _read_verified_restore_marker(root)
        pending = json.loads(
            pending_raw.decode("utf-8"), object_pairs_hook=_unique_json_object,
        )
        if (
            type(pending) is not dict
            or pending.get("schema_id") != _PENDING_SCHEMA_V3
            or pending.get("state") != "RESTORE_PENDING"
            or set(pending) != {
                "schema_id", "state", "runtime_state", "activation_authorized",
                "source_manifest_sha256", "source_profile_manifest_sha256",
                "restored_profile_manifest_sha256", "source_profile_binding",
                "target_profile_binding", "profile_id", "account_id",
                "restore_grant_id",
            }
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MARKER_INVALID")
        try:
            migration = profile_cut_authority.load_pending_restore_completion_migration(
                pending["restore_grant_id"],
                pending_marker_sha256=hashlib.sha256(pending_raw).hexdigest(),
                target_profile_lease=target_profile_lease,
            )
        except ProfileCutAuthorityError as exc:
            if exc.code == "PROFILE_CUT_RESTORE_COMPLETION_NOT_FOUND":
                return None
            raise
        if (
            migration.grant_id != pending.get("restore_grant_id")
            or migration.profile_id != pending.get("profile_id")
            or migration.account_id != pending.get("account_id")
            or migration.owner_successor_checkpoint.source_manifest_sha256
            != pending.get("source_manifest_sha256")
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_IDENTITY_MISMATCH")
        return complete_profile_restore_adoption(
            profile_cut_authority=profile_cut_authority,
            target_profile_lease=target_profile_lease,
            bundle_dir=bundle_dir,
            migration_record=migration,
        )
    except ProfileRestoreStageError:
        raise
    except (
        OSError, PathGuardError, ProfileCutAuthorityError, KeyError, ValueError, TypeError,
    ) as exc:
        code = getattr(exc, "code", "PROFILE_RESTORE_COMPLETION_RESUME_FAILED")
        if type(code) is not str or not code.startswith(("PROFILE_CUT_", "PROFILE_LEASE_")):
            code = "PROFILE_RESTORE_COMPLETION_RESUME_FAILED"
        raise ProfileRestoreStageError(code) from exc


def complete_profile_restore_adoption(
    *,
    profile_cut_authority: object,
    target_profile_lease: object,
    bundle_dir: str | os.PathLike[str],
    migration_record: object,
) -> ProfileRestoreCompletionResult:
    """Complete a verified V8 adoption without activating or rewriting data."""
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutAuthority,
        ProfileMigrationRecord,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    if type(profile_cut_authority) is not ProfileCutAuthority:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_AUTHORITY_REQUIRED")
    if type(target_profile_lease) is not ProfileLease:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_LEASE_REQUIRED")
    if type(migration_record) is not ProfileMigrationRecord:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_MIGRATION_REQUIRED")
    try:
        target_profile_lease.assert_owner()
        root = Path(target_profile_lease.profile_root).expanduser().absolute()
        marker_status = verify_restore_pending_marker(root)
        if marker_status == "COMPLETED":
            return verify_profile_restore_completion(
                profile_cut_authority=profile_cut_authority,
                target_profile_lease=target_profile_lease,
            )
        if marker_status != "PENDING":
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_NOT_PENDING")
        pending_raw = _read_verified_restore_marker(root)
        pending = json.loads(pending_raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
        if (
            type(pending) is not dict
            or pending.get("schema_id") != _PENDING_SCHEMA_V3
            or pending.get("state") != "RESTORE_PENDING"
            or pending.get("restore_grant_id") != migration_record.grant_id
            or pending.get("profile_id") != migration_record.profile_id
            or pending.get("account_id") != migration_record.account_id
            or pending.get("source_manifest_sha256")
            != migration_record.owner_successor_checkpoint.source_manifest_sha256
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_IDENTITY_MISMATCH")
        completion_record = profile_cut_authority.record_restore_completion(
            migration_record,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            pending_marker_sha256=hashlib.sha256(pending_raw).hexdigest(),
        )
        if (
            completion_record.migration_id != migration_record.migration_id
            or completion_record.grant_id != pending["restore_grant_id"]
            or completion_record.profile_id != pending["profile_id"]
            or completion_record.account_id != pending["account_id"]
            or completion_record.target_profile_binding != pending["target_profile_binding"]
        ):
            raise ProfileRestoreStageError("PROFILE_RESTORE_COMPLETION_IDENTITY_MISMATCH")
        record_body = asdict(completion_record)
        completed = {
            "schema_id": _COMPLETED_SCHEMA,
            "state": "RESTORE_COMPLETED",
            "runtime_state": "STOPPED",
            "activation_authorized": False,
            "source_manifest_sha256": pending["source_manifest_sha256"],
            "source_profile_manifest_sha256": pending["source_profile_manifest_sha256"],
            "restored_profile_manifest_sha256": pending["restored_profile_manifest_sha256"],
            "source_profile_binding": pending["source_profile_binding"],
            "target_profile_binding": pending["target_profile_binding"],
            "profile_id": pending["profile_id"],
            "account_id": pending["account_id"],
            "restore_grant_id": pending["restore_grant_id"],
            "completion_record": record_body,
            "completion_sha256": hashlib.sha256(
                _completion_canonical(record_body)
            ).hexdigest(),
        }
        completed_raw = (
            json.dumps(
                completed,
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
                allow_nan=False,
            ) + "\n"
        ).encode("utf-8")
        _write_stage_replacement(
            root / _PENDING_NAME,
            completed_raw,
            expected_sha256=hashlib.sha256(pending_raw).hexdigest(),
        )
        target_profile_lease.assert_owner()
        return verify_profile_restore_completion(
            profile_cut_authority=profile_cut_authority,
            target_profile_lease=target_profile_lease,
        )
    except ProfileRestoreStageError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", "PROFILE_RESTORE_COMPLETION_FAILED")
        if type(code) is not str or not code.startswith(("PROFILE_CUT_", "PROFILE_LEASE_")):
            code = "PROFILE_RESTORE_COMPLETION_FAILED"
        raise ProfileRestoreStageError(code) from exc


def _verify_staged_restore_pending_marker(
    *,
    stage_root: str | os.PathLike[str],
    destination_root: str | os.PathLike[str],
    restore_fence: object,
) -> str:
    """Read a staged V3 marker against its exact, still-unpublished destination.

    This is a prepublish consistency check only. The original Authority fence
    still issues and validates the stage/destination grant before publication,
    and the public marker verifier remains bound to the actual root path.
    """
    try:
        from aq_next.persistence.profile_cut_authority import ProfileCutRestoreFence

        if type(restore_fence) is not ProfileCutRestoreFence:
            return "INVALID"
        restore_fence._assert_active()
        stage = Path(stage_root).expanduser().absolute()
        destination = Path(destination_root).expanduser().absolute()
        if _path_key(stage) == _path_key(destination):
            return "INVALID"
        stage_prefix = f".{destination.name}.restore-stage-"
        if not stage.name.startswith(stage_prefix) or len(stage.name) <= len(stage_prefix):
            return "INVALID"

        stage_parent = stage.parent.resolve(strict=True)
        destination_parent = destination.parent.resolve(strict=True)
        if _path_key(stage_parent) != _path_key(destination_parent):
            return "INVALID"
        stage_parent_info = assert_owned_directory(stage_parent)
        destination_parent_info = assert_owned_directory(destination_parent)
        if (
            stage_parent_info is None
            or destination_parent_info is None
            or _directory_identity(stage_parent_info)
            != _directory_identity(destination_parent_info)
        ):
            return "INVALID"
        stage_info = assert_owned_directory(stage)
        if (
            stage_info is None
            or _path_key(stage.resolve(strict=True)) != _path_key(stage)
        ):
            return "INVALID"

        target_binding = _profile_binding_for_new_root(destination)
        return _verify_restore_pending_marker_contents(
            stage,
            expected_target_profile_binding=target_binding,
        )
    except Exception:
        return "INVALID"


def restore_pending_blocks_execution(profile_root: str | os.PathLike[str]) -> bool:
    """Block unless the marker is safely absent from a readable profile root."""
    return verify_restore_pending_marker(profile_root) != "ABSENT"


def _require_v8_cut(
    bundle: Path,
    *,
    expected_manifest_sha256: str,
    cut_receipt: object,
) -> str:
    """Cold-check a V8 cut against the signed source receipt."""
    try:
        from aq_next.persistence.profile_cut_authority import ProfileCutReceipt

        if type(cut_receipt) is not ProfileCutReceipt:
            raise ProfileRestoreStageError("PROFILE_RESTORE_AUTHORITY_REQUIRED")
        evidence = _profile_backup.verify_profile_backup_cut(
            bundle,
            expected_manifest_sha256=expected_manifest_sha256,
        )
        source_identity = evidence.source_root_identity
        matches = (
            evidence.manifest_schema == cut_receipt.manifest_schema
            and evidence.manifest_sha256 == cut_receipt.manifest_sha256
            and evidence.inventory_sha256 == cut_receipt.inventory_sha256
            and evidence.profile_id == cut_receipt.profile_id
            and evidence.account_id == cut_receipt.account_id
            and evidence.profile_binding_sha256 == cut_receipt.profile_binding_sha256
            and source_identity.volume_id == cut_receipt.source_volume_id
            and source_identity.file_id == cut_receipt.source_file_id
            and evidence.lease_cut_generation == cut_receipt.lease_cut_generation
            and evidence.owner_evidence_sha256 == cut_receipt.owner_evidence_sha256
        )
        if not matches:
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
        return evidence.manifest_sha256
    except ProfileRestoreStageError:
        raise
    except Exception as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_COLD_VERIFICATION_FAILED") from exc


def _materialize_profile_backup_to_stage(
    *,
    bundle_dir: str | os.PathLike[str],
    destination_profile_root: str | os.PathLike[str],
    expected_manifest_sha256: str | None = None,
    restore_fence: object | None = None,
    cut_receipt: object | None = None,
) -> Path:
    """Copy an eligible bundle into a new STOPPED profile staging root.

    The destination leaf must be absent. Legacy calls use the existing
    eligibility verifier; fenced V8 calls use the cut verifier and original
    authority fence. Failed materialization is retained as a sibling stage and
    reported in ``ProfileRestoreStageError.stage_path`` for diagnosis.
    """
    bundle, destination, parent, parent_identity = _preflight_paths(
        bundle_dir, destination_profile_root
    )
    if restore_fence is None:
        if cut_receipt is not None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_AUTHORITY_REQUIRED")
        manifest_sha256 = _require_eligible(
            bundle, expected_manifest_sha256=expected_manifest_sha256
        )
    else:
        if cut_receipt is None:
            raise ProfileRestoreStageError("PROFILE_RESTORE_AUTHORITY_REQUIRED")
        try:
            expected_cut_sha256 = (
                getattr(cut_receipt, "manifest_sha256", "")
                if expected_manifest_sha256 is None
                else expected_manifest_sha256
            )
            manifest_sha256 = _require_v8_cut(
                bundle,
                expected_manifest_sha256=expected_cut_sha256,
                cut_receipt=cut_receipt,
            )
        except ProfileRestoreStageError as exc:
            if exc.stage_path is None:
                raise ProfileRestoreStageError(exc.code) from exc
            raise
    raw_manifest, observed_sha256, body = _read_manifest(bundle)
    if observed_sha256 != manifest_sha256:
        raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
    records = _object_records(body["objects"])

    published = False
    try:
        parent_info = assert_owned_directory(parent)
        if parent_info is None or _directory_identity(parent_info) != parent_identity:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PARENT_CHANGED")
        try:
            destination.lstat()
        except FileNotFoundError:
            pass
        else:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_EXISTS")
        stage = Path(tempfile.mkdtemp(
            prefix=f".{destination.name}.restore-stage-",
            dir=str(parent),
        ))
    except ProfileRestoreStageError:
        raise
    except (OSError, PathGuardError) as exc:
        raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_CREATE_FAILED") from exc

    try:
        assert_owned_directory(stage)
        if _path_key(stage.parent.resolve(strict=True)) != _path_key(parent):
            raise ProfileRestoreStageError("PROFILE_RESTORE_STAGE_PATH_UNSAFE")

        expected_files: dict[str, tuple[int, str]] = {}
        bundle_real = bundle.resolve(strict=True)
        for relative, size, digest in records:
            source = bundle.joinpath(*PurePosixPath(relative).parts)
            try:
                assert_owned_directory(source.parent)
                if not _is_within(source.resolve(strict=True), bundle_real):
                    raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_PATH_UNSAFE")
            except ProfileRestoreStageError:
                raise
            except (OSError, PathGuardError) as exc:
                raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_PATH_UNSAFE") from exc
            target = _ensure_stage_parent(stage, relative)
            _copy_verified_file(source, target, size, digest)
            expected_files[relative] = (size, digest)

        # Re-run cold verification against the original manifest digest, then
        # independently confirm that the source manifest bytes stayed fixed.
        if restore_fence is None:
            reverified_sha256 = _require_eligible(
                bundle, expected_manifest_sha256=manifest_sha256
            )
        else:
            reverified_sha256 = _require_v8_cut(
                bundle,
                expected_manifest_sha256=manifest_sha256,
                cut_receipt=cut_receipt,
            )
        if reverified_sha256 != manifest_sha256:
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")
        _raw_after, observed_after_sha256, _body_after = _read_manifest(bundle)
        if observed_after_sha256 != manifest_sha256:
            raise ProfileRestoreStageError("PROFILE_RESTORE_SOURCE_CHANGED")

        _audit_stage(stage, expected_files)
        rebind_facts = _rebind_staged_profile_manifest(
            stage=stage,
            destination=destination,
            source=body.get("source"),
            source_manifest_sha256=manifest_sha256,
            records=records,
            expected_files=expected_files,
        )
        if restore_fence is not None:
            if rebind_facts is None:
                raise ProfileRestoreStageError("PROFILE_RESTORE_PAPER_PROFILE_REQUIRED")
            grant_id = restore_fence.allocate_restore_grant_id()
            marker_raw = _write_pending_v3(
                stage,
                restore_grant_id=grant_id,
                source_manifest_sha256=manifest_sha256,
                rebind_facts=rebind_facts,
            )
        elif rebind_facts is None:
            pending = {
                "schema_id": _PENDING_SCHEMA_V1,
                "state": "RESTORE_PENDING",
                "runtime_state": "STOPPED",
                "activation_authorized": False,
                "source_manifest_sha256": manifest_sha256,
            }
            marker_raw = (json.dumps(pending, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
            try:
                _write_exclusive(stage / _PENDING_NAME, marker_raw)
            except (OSError, PathGuardError) as exc:
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_MARKER_WRITE_FAILED", stage_path=stage
                ) from exc
        else:
            pending = {
                "schema_id": _PENDING_SCHEMA_V2,
                "state": "RESTORE_PENDING",
                "runtime_state": "STOPPED",
                "activation_authorized": False,
                **rebind_facts,
            }
            marker_raw = (json.dumps(pending, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
            try:
                _write_exclusive(stage / _PENDING_NAME, marker_raw)
            except (OSError, PathGuardError) as exc:
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_MARKER_WRITE_FAILED", stage_path=stage
                ) from exc
        expected_with_marker = dict(expected_files)
        expected_with_marker[_PENDING_NAME] = (
            len(marker_raw), hashlib.sha256(marker_raw).hexdigest()
        )
        _audit_stage(stage, expected_with_marker)
        if restore_fence is not None and _verify_staged_restore_pending_marker(
            stage_root=stage,
            destination_root=destination,
            restore_fence=restore_fence,
        ) != "PENDING":
            raise ProfileRestoreStageError("PROFILE_RESTORE_MARKER_INVALID")

        parent_info = assert_owned_directory(parent)
        if parent_info is None or _directory_identity(parent_info) != parent_identity:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PARENT_CHANGED")
        try:
            destination.lstat()
        except FileNotFoundError:
            pass
        else:
            raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_EXISTS")
        grant = None
        if restore_fence is not None:
            grant = restore_fence.issue_restore_target_grant(
                staging_root=stage,
                destination_root=destination,
            )
            restore_fence.assert_publish_allowed(
                grant,
                staging_root=stage,
                destination_root=destination,
            )
            parent_info = assert_owned_directory(parent)
            if parent_info is None or _directory_identity(parent_info) != parent_identity:
                raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_PARENT_CHANGED")
            try:
                destination.lstat()
            except FileNotFoundError:
                pass
            else:
                raise ProfileRestoreStageError("PROFILE_RESTORE_DESTINATION_EXISTS")
        _publish_no_replace(stage, destination)
        published = True
        if restore_fence is not None and grant is not None:
            try:
                restore_fence.assert_published(grant, destination_root=destination)
            except Exception as exc:
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_AUTHORITY_POST_PUBLISH_FAILED",
                    destination_published=True,
                ) from exc
            if verify_restore_pending_marker(destination) != "PENDING":
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_AUTHORITY_POST_PUBLISH_FAILED",
                    destination_published=True,
                )
        try:
            auxiliary_paths = _profile_auxiliary_backup.restore_profile_auxiliary_payloads(
                destination, objects=body["objects"],
            )
        except _profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
            raise ProfileRestoreStageError(
                exc.code, destination_published=True,
            ) from exc
        except Exception as exc:
            raise ProfileRestoreStageError(
                "PROFILE_RESTORE_AUXILIARY_STATE_UNVERIFIED",
                destination_published=True,
            ) from exc
        if auxiliary_paths:
            expected_final = {
                relative: value for relative, value in expected_with_marker.items()
                if relative not in auxiliary_paths
            }
            lease_lock_path = destination / _PROFILE_LEASE_LOCK_NAME
            lease_lock_info = assert_regular_owned_file(
                lease_lock_path, allow_missing=False,
            )
            if lease_lock_info is None:
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_AUXILIARY_LEASE_CONTROL_INVALID",
                    destination_published=True,
                )
            lease_lock_raw = lease_lock_path.read_bytes()
            expected_final[_PROFILE_LEASE_LOCK_NAME] = (
                len(lease_lock_raw), hashlib.sha256(lease_lock_raw).hexdigest(),
            )
            _audit_stage(destination, expected_final)
            if restore_fence is not None and verify_restore_pending_marker(destination) != "PENDING":
                raise ProfileRestoreStageError(
                    "PROFILE_RESTORE_MARKER_INVALID",
                    destination_published=True,
                )
        return destination
    except ProfileRestoreStageError as exc:
        if exc.stage_path is None:
            raise ProfileRestoreStageError(
                exc.code,
                stage_path=None if published else stage,
                destination_published=published or exc.destination_published,
            ) from exc
        raise
    except OSError as exc:
        code = (
            "PROFILE_RESTORE_DESTINATION_EXISTS"
            if isinstance(exc, FileExistsError) or exc.errno in {errno.EEXIST, errno.ENOTEMPTY}
            else "PROFILE_RESTORE_PUBLISH_FAILED"
        )
        raise ProfileRestoreStageError(
            code,
            stage_path=None if published else stage,
            destination_published=published,
        ) from exc
    except Exception as exc:
        code = (
            "PROFILE_RESTORE_AUTHORITY_REJECTED"
            if type(exc).__name__ == "ProfileCutAuthorityError"
            else "PROFILE_RESTORE_STAGE_FAILED"
        )
        raise ProfileRestoreStageError(
            code,
            stage_path=None if published else stage,
            destination_published=published,
        ) from exc



def _attempt_terminal_for_error(exc: BaseException) -> tuple[str, str]:
    """Map implementation failures to the journal owner's fixed reason vocabulary."""
    if isinstance(exc, TimeoutError):
        return "TIMED_OUT", "RESTORE_TIMEOUT"
    code = exc.code if isinstance(exc, ProfileRestoreStageError) else ""
    if code == "PROFILE_RESTORE_NOT_ELIGIBLE":
        return "REJECTED", "RESTORE_NOT_ELIGIBLE"
    if code in {
        "PROFILE_RESTORE_AUTHORITY_REQUIRED",
        "PROFILE_RESTORE_AUTHORITY_REJECTED",
    }:
        return "REJECTED", "RESTORE_AUTHORITY_REJECTED"
    if code == "PROFILE_RESTORE_AUTHORITY_POST_PUBLISH_FAILED":
        return "FAILED", "RESTORE_AUTHORITY_POST_PUBLISH_FAILED"
    if code == "PROFILE_RESTORE_DESTINATION_EXISTS":
        return "REJECTED", "RESTORE_DESTINATION_EXISTS"
    if code in {"PROFILE_RESTORE_DESTINATION_INVALID", "PROFILE_RESTORE_DESTINATION_ALIAS"}:
        return "REJECTED", "RESTORE_DESTINATION_INVALID"
    if code in {
        "PROFILE_RESTORE_DESTINATION_PARENT_UNSAFE",
        "PROFILE_RESTORE_DESTINATION_PARENT_CHANGED",
        "PROFILE_RESTORE_PATH_UNSAFE",
    }:
        return "REJECTED", "RESTORE_DESTINATION_UNSAFE"
    if code == "PROFILE_RESTORE_SOURCE_DESTINATION_OVERLAP":
        return "REJECTED", "RESTORE_SOURCE_DESTINATION_OVERLAP"
    if code == "PROFILE_RESTORE_SOURCE_CHANGED":
        return "FAILED", "RESTORE_SOURCE_CHANGED"
    if code in {
        "PROFILE_RESTORE_SOURCE_PATH_UNSAFE",
        "PROFILE_RESTORE_SOURCE_OBJECT_INVALID",
    }:
        return "FAILED", "RESTORE_SOURCE_UNSAFE"
    if code == "PROFILE_RESTORE_STAGE_CREATE_FAILED":
        return "FAILED", "RESTORE_STAGE_CREATE_FAILED"
    if code == "PROFILE_RESTORE_PUBLISH_FAILED":
        return "FAILED", "RESTORE_PUBLISH_FAILED"
    if code in {
        "PROFILE_RESTORE_COLD_VERIFICATION_FAILED",
        "PROFILE_RESTORE_MANIFEST_DIGEST_INVALID",
        "PROFILE_RESTORE_MANIFEST_INVALID",
        "PROFILE_RESTORE_OBJECT_RECORD_INVALID",
        "PROFILE_RESTORE_OBJECT_PATH_INVALID",
    }:
        return "REJECTED", "RESTORE_SOURCE_INVALID"
    if code == "PROFILE_RESTORE_SOURCE_OBJECT_MISMATCH":
        return "FAILED", "RESTORE_SOURCE_CHANGED"
    if code:
        return "FAILED", "RESTORE_STAGE_FAILED"
    return "FAILED", "RESTORE_UNEXPECTED_FAILURE"


def _append_attempt_terminal(
    *, target_profile_id: str, attempt_id: str, outcome: str, reason_code: str,
    stage_path: Path | None, destination_published: bool = False,
) -> None:
    try:
        _restore_attempt_history.append_outcome(
            target_profile_id=target_profile_id,
            attempt_id=attempt_id,
            outcome=outcome,
            reason_code=reason_code,
        )
    except Exception as exc:
        # A post-publish success-log failure intentionally leaves the destination
        # and its RESTORE_PENDING/STOPPED marker in place. Before publication, the
        # destination is still withheld; any materialized sibling stage is kept.
        raise ProfileRestoreStageError(
            "PROFILE_RESTORE_ATTEMPT_TERMINAL_FAILED",
            stage_path=stage_path,
            destination_published=destination_published,
        ) from exc


def restore_profile_backup_to_stage(
    *,
    target_profile_id: str,
    bundle_dir: str | os.PathLike[str],
    destination_profile_root: str | os.PathLike[str],
    expected_manifest_sha256: str | None = None,
    profile_cut_authority: object | None = None,
    cut_receipt: object | None = None,
) -> Path:
    """Restore into a new STOPPED profile and journal every attempted outcome.

    The profile ID is explicit and journal creation precedes path preflight.
    V8 restores require the exact authority and signed cut receipt. They hold
    the authority fence across V8 cold verification, V3 STOPPED marker binding,
    and no-replace publication. Legacy restore calls retain their existing
    eligibility checks and marker formats. If terminal journaling fails after
    publication, the pending destination remains blocked.
    """
    attempt_manifest_sha256 = expected_manifest_sha256
    if attempt_manifest_sha256 is None and cut_receipt is not None:
        attempt_manifest_sha256 = getattr(cut_receipt, "manifest_sha256", None)
    try:
        started = _restore_attempt_history.begin_attempt(
            target_profile_id=target_profile_id,
            source_manifest_sha256=attempt_manifest_sha256,
        )
        attempt_id = getattr(started, "attempt_id", None)
        if type(attempt_id) is not str or not attempt_id:
            raise ValueError("attempt receipt invalid")
    except Exception as exc:
        # Do not reveal owner/database errors, and do not run the verifier or
        # touch either bundle or destination when an attempt cannot be recorded.
        raise ProfileRestoreStageError("PROFILE_RESTORE_ATTEMPT_BEGIN_FAILED") from exc

    destination: Path | None = None
    try:
        if profile_cut_authority is None and cut_receipt is None:
            destination = _materialize_profile_backup_to_stage(
                bundle_dir=bundle_dir,
                destination_profile_root=destination_profile_root,
                expected_manifest_sha256=expected_manifest_sha256,
            )
        else:
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutAuthority,
                ProfileCutReceipt,
            )

            if (
                type(profile_cut_authority) is not ProfileCutAuthority
                or type(cut_receipt) is not ProfileCutReceipt
                or (
                    expected_manifest_sha256 is not None
                    and expected_manifest_sha256 != cut_receipt.manifest_sha256
                )
            ):
                raise ProfileRestoreStageError("PROFILE_RESTORE_AUTHORITY_REQUIRED")
            with profile_cut_authority.restore_fence(
                cut_receipt,
                bundle_dir=bundle_dir,
            ) as fence:
                destination = _materialize_profile_backup_to_stage(
                    bundle_dir=bundle_dir,
                    destination_profile_root=destination_profile_root,
                    expected_manifest_sha256=cut_receipt.manifest_sha256,
                    restore_fence=fence,
                    cut_receipt=cut_receipt,
                )
    except Exception as exc:
        failure = exc
        if type(exc).__name__ == "ProfileCutAuthorityError":
            if destination is not None:
                failure = ProfileRestoreStageError(
                    "PROFILE_RESTORE_AUTHORITY_POST_PUBLISH_FAILED",
                    destination_published=True,
                )
            else:
                failure = ProfileRestoreStageError("PROFILE_RESTORE_AUTHORITY_REJECTED")
        outcome, reason_code = _attempt_terminal_for_error(failure)
        stage_path = Path(exc.stage_path) if (
            isinstance(exc, ProfileRestoreStageError) and exc.stage_path is not None
        ) else None
        try:
            _append_attempt_terminal(
                target_profile_id=target_profile_id,
                attempt_id=attempt_id,
                outcome=outcome,
                reason_code=reason_code,
                stage_path=stage_path,
                destination_published=(
                    (
                        isinstance(exc, ProfileRestoreStageError)
                        and exc.destination_published
                    )
                    or (
                        isinstance(failure, ProfileRestoreStageError)
                        and failure.destination_published
                    )
                ),
            )
        except ProfileRestoreStageError as log_error:
            raise log_error from exc
        if isinstance(failure, ProfileRestoreStageError):
            if failure is exc:
                raise
            raise failure from exc
        raise ProfileRestoreStageError(
            "PROFILE_RESTORE_UNEXPECTED_FAILURE", stage_path=stage_path
        ) from exc

    _append_attempt_terminal(
        target_profile_id=target_profile_id,
        attempt_id=attempt_id,
        outcome="SUCCEEDED",
        reason_code="RESTORE_COMPLETED",
        stage_path=None,
        destination_published=True,
    )
    return destination



__all__ = [
    "ProfileRestoreCompletionResult",
    "ProfileRestoreStageError",
    "complete_profile_restore_adoption",
    "read_profile_restore_completion_archive",
    "resume_interrupted_profile_restore_completion",
    "restore_pending_blocks_execution",
    "restore_profile_backup_to_stage",
    "verify_profile_restore_completion",
    "validate_profile_restore_completion_archive",
    "verify_restore_pending_marker",
]
