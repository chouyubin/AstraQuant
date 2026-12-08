"""Small path-shape checks for local durable stores.

These checks reject accidental link traversal before opening project-owned
files.  They are not an operating-system sandbox and cannot defeat an
administrator replacing a path between a check and an open.
"""

from __future__ import annotations

import os
from pathlib import Path
import stat


class PathGuardError(ValueError):
    """A durable-store path is missing or has an unsafe filesystem shape."""


def _is_reparse_point(value: os.stat_result) -> bool:
    attribute = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(attribute and getattr(value, "st_file_attributes", 0) & attribute)


def assert_regular_owned_file(
    path: str | Path, *, allow_missing: bool = False
) -> os.stat_result | None:
    """Require one ordinary, non-reparse file with exactly one hard link."""
    candidate = Path(path)
    try:
        value = candidate.lstat()
    except FileNotFoundError:
        if allow_missing:
            return None
        raise PathGuardError("regular file is missing") from None
    except OSError as exc:
        raise PathGuardError("regular file cannot be inspected") from exc
    if stat.S_ISLNK(value.st_mode) or _is_reparse_point(value):
        raise PathGuardError("linked or reparse-point file is not allowed")
    if not stat.S_ISREG(value.st_mode):
        raise PathGuardError("path is not a regular file")
    if value.st_nlink != 1:
        raise PathGuardError("file must have exactly one hard link")
    return value


def assert_owned_directory(
    path: str | Path, *, allow_missing: bool = False
) -> os.stat_result | None:
    """Require a directory path with no linked/reparse ancestor.

    Missing trailing components are allowed only when requested. Every
    component that already exists, including the drive/root and all parents,
    must be an ordinary directory.
    """
    candidate = Path(path).absolute()
    components = tuple(reversed((candidate, *candidate.parents)))
    missing_seen = False
    target: os.stat_result | None = None
    for component in components:
        try:
            value = component.lstat()
        except FileNotFoundError:
            missing_seen = True
            continue
        except OSError as exc:
            raise PathGuardError("directory ancestry cannot be inspected") from exc
        if missing_seen:
            raise PathGuardError("directory ancestry changed while inspecting")
        if stat.S_ISLNK(value.st_mode) or _is_reparse_point(value):
            raise PathGuardError("linked or reparse-point directory ancestry is not allowed")
        if not stat.S_ISDIR(value.st_mode):
            raise PathGuardError("directory ancestry contains a non-directory")
        if component == candidate:
            target = value
    if target is None and not allow_missing:
        raise PathGuardError("directory is missing")
    return target


def assert_sqlite_owned_paths(
    path: str | Path, *, allow_missing: bool = False
) -> os.stat_result | None:
    """Check a SQLite database and every standard sidecar before connecting."""
    database = Path(path)
    value = assert_regular_owned_file(database, allow_missing=allow_missing)
    for suffix in ("-journal", "-wal", "-shm"):
        assert_regular_owned_file(Path(str(database) + suffix), allow_missing=True)
    return value


__all__ = [
    "PathGuardError",
    "assert_owned_directory",
    "assert_regular_owned_file",
    "assert_sqlite_owned_paths",
]
