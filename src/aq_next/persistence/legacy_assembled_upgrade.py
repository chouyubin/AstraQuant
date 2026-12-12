"""Same-user, same-location cold recovery for a verified legacy Paper assembly."""
from __future__ import annotations

from contextlib import ExitStack, closing
import hashlib
import io
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import time
import uuid
import zipfile

from aq_next.native_installer import NativeInstallError, _open_owned_file
from aq_next.paper_account_assembly import (
    JOBS_NAME, RECEIPT_NAME, SCHEDULER_ANCHOR_NAME, SCHEDULER_NAME, SESSION_NAME,
    PaperAccountAssemblyError, inspect_account_assembly,
)
from aq_next.paper_account_config import FILE_NAME as CONFIG_NAME
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.preassembly_upgrade import (
    REFERENCE, PreassemblyUpgradeDetail, PreassemblyUpgradeError,
    _QUOTE_AUTHORIZATION, _QUOTE_AUTHORIZATION_TEMP, _QUOTE_DIR, _QUOTE_SNAPSHOTS, _QUOTE_SNAPSHOT_FILE,
    _RETRY_DELAYS, _STORE, _binding, _history, _history_fence, _qa_safe_rel, _root, _weixin_layout,
)
from aq_next.persistence.profile_lease import CHILD_FAMILY_FILE_NAME, LOCK_FILE_NAME, ProfileLease
from aq_next.personal_weixin import _protect_directory
from aq_next.providers.secret_store import _crypt

_SCHEMA = "AQN-LEGACY-ASSEMBLED-INPLACE-UPGRADE/1"
_WEIXIN_CACHE_RULES = {"weixin_cache_rules": 2}
_MAGIC = b"AQNLEGACY1\x00"
_MAX_BYTES = 512 * 1024 * 1024
_MAX_MANIFEST = 12 * 1024 * 1024
_MAX_ENTRIES = 20_000
_CORE = frozenset({
    "paper.sqlite3", CONFIG_NAME, RECEIPT_NAME, JOBS_NAME, SESSION_NAME, SCHEDULER_NAME,
    SCHEDULER_ANCHOR_NAME,
})
_SIDECARS = ("-wal", "-shm", "-journal")
# SQLite rebuilds the WAL index in the private view. The archive keeps the original SHM.
_VIEW_SIDECARS = ("-wal", "-journal")
_SNAPSHOT_RETRY_CODES = frozenset("LEGACY_ASSEMBLED_UPGRADE_" + reason for reason in (
    "SOURCE_BUSY_OR_UNSAFE", "SOURCE_CHANGED", "CONTENT_CHANGED", "SQLITE_VIEW_BUSY",
))
_EXCLUDED_FILES = frozenset({LOCK_FILE_NAME, CHILD_FAMILY_FILE_NAME})
_EXCLUDED_DIRS = frozenset({"webview2-user-data", "personal-weixin/runtime-tools"})
_BLOCKED = frozenset({"paper-profile.json", "restore_pending.json", "aqn-profile-transfer.json"})


class LegacyAssembledUpgradeError(RuntimeError):
    def __init__(self, reason: str):
        self.code = "LEGACY_ASSEMBLED_UPGRADE_" + reason
        super().__init__(self.code)


def _identity_unverified() -> PreassemblyUpgradeError:
    return PreassemblyUpgradeError(
        "PREASSEMBLY_SOURCE_LAYOUT_UNVERIFIED", PreassemblyUpgradeDetail.ACCOUNT_CONFIGURATION_INVALID,
    )


def _safe_name(name: str) -> bool:
    return (
        _qa_safe_rel(name)
        and not re.search(r'[\x00-\x1f<>|?*"]', name)
        and all(len(part) <= 255 for part in name.split("/"))
    )


def _marker(stat: os.stat_result) -> tuple[int, int, int, int, int]:
    return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns


def _rebuildable_quote(name: str) -> bool:
    directory, _, leaf = name.rpartition("/")
    return (
        directory.casefold() == _QUOTE_SNAPSHOTS and bool(_QUOTE_SNAPSHOT_FILE.fullmatch(leaf))
        or directory.casefold() == _QUOTE_DIR and bool(_QUOTE_AUTHORIZATION_TEMP.fullmatch(leaf))
    )


def _is_excluded_cache_dir(key: str) -> bool:
    return key in _EXCLUDED_DIRS or _weixin_layout(key) == "cache_directory"


def _is_excluded_cache_file(key: str, *, legacy_cache_rules: bool) -> bool:
    return _weixin_layout(key, legacy_cache_rules=legacy_cache_rules) == "cache_file"


def _under_excluded_cache(key: str, *, legacy_cache_rules: bool) -> bool:
    if _is_excluded_cache_dir(key) or _is_excluded_cache_file(key, legacy_cache_rules=legacy_cache_rules):
        return True
    parts = key.split("/")
    return any(_is_excluded_cache_dir("/".join(parts[:idx])) for idx in range(1, len(parts)))


def _inventory(
    profile: Path, *, legacy_cache_rules: bool = False,
) -> dict[str, tuple[int, int, int, int, int]]:
    entries = {}
    seen = set()
    stack = [profile]
    total = 0
    try:
        while stack:
            directory = stack.pop()
            assert_owned_directory(directory)
            for path in directory.iterdir():
                name = path.relative_to(profile).as_posix()
                if _rebuildable_quote(name):
                    assert_regular_owned_file(path, allow_missing=True)
                    continue
                key = name.casefold()
                if key in seen or not _safe_name(name):
                    raise LegacyAssembledUpgradeError("PATH_REJECTED")
                seen.add(key)
                if key in _BLOCKED:
                    raise LegacyAssembledUpgradeError("PROFILE_STATE_INELIGIBLE")
                if key in _EXCLUDED_FILES:
                    assert_regular_owned_file(path)
                    continue
                if _is_excluded_cache_dir(key):
                    assert_owned_directory(path)
                    continue
                is_directory = path.is_dir()
                if _is_excluded_cache_file(key, legacy_cache_rules=legacy_cache_rules or is_directory):
                    assert_regular_owned_file(path, allow_missing=True)
                    continue
                if key in {_QUOTE_DIR, _QUOTE_SNAPSHOTS} or (is_directory and key != _QUOTE_AUTHORIZATION):
                    value = assert_owned_directory(path)
                    stack.append(path)
                    # Excluded caches can change directory timestamps during capture.
                    entries[name + "/"] = (value.st_dev, value.st_ino, 0, 0, 0)
                else:
                    value = assert_regular_owned_file(path)
                    total += value.st_size
                    entries[name] = _marker(value)
                if total > _MAX_BYTES or len(seen) > _MAX_ENTRIES:
                    raise LegacyAssembledUpgradeError("SIZE_LIMIT")
    except PathGuardError as exc:
        raise LegacyAssembledUpgradeError("PATH_REJECTED") from exc
    return entries


def _open_source(stack: ExitStack, profile: Path, name: str, marker: tuple):
    try:
        stream = stack.enter_context(_open_owned_file(profile / name, stage="PRE_UPGRADE_BACKUP"))
    except NativeInstallError as exc:
        # Windows denies the read handle while any existing writer owns the file.
        raise LegacyAssembledUpgradeError("SOURCE_BUSY_OR_UNSAFE") from exc
    # The Windows CRT descriptor timestamps and inode representation differ
    # from lstat. The native helper verifies the handle identity against lstat.
    if (_marker(assert_regular_owned_file(profile / name)) != marker
            or os.fstat(stream.fileno()).st_size != marker[2]):
        raise LegacyAssembledUpgradeError("SOURCE_CHANGED")
    return stream


def _copy(stream, target, size: int) -> str:
    digest = hashlib.sha256()
    remaining = size
    while remaining:
        block = stream.read(min(1024 * 1024, remaining))
        if not block:
            raise LegacyAssembledUpgradeError("CONTENT_CHANGED")
        target.write(block)
        digest.update(block)
        remaining -= len(block)
    if stream.read(1):
        raise LegacyAssembledUpgradeError("CONTENT_CHANGED")
    return digest.hexdigest()


def _sqlite_families(entries: dict) -> set[str]:
    databases = set()
    for name in entries:
        if name.endswith("/"):
            continue
        for suffix in _SIDECARS:
            if name.casefold().endswith(suffix):
                base = name[:-len(suffix)]
                if base in entries:
                    databases.add(base)
                break
        if name.casefold().endswith((".sqlite", ".sqlite3", ".db")):
            databases.add(name)
    return databases


def _verify_assembly(view: Path) -> str:
    ledger = view / "paper.sqlite3"
    if any(os.path.lexists(str(ledger) + suffix) for suffix in _SIDECARS):
        try:
            with closing(sqlite3.connect(ledger.as_uri() + "?mode=rw", uri=True, timeout=5.0)) as db:
                db.execute("SELECT count(*) FROM sqlite_schema").fetchone()
                if db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0] != 0:
                    raise LegacyAssembledUpgradeError("SQLITE_VIEW_BUSY")
                if db.execute("PRAGMA journal_mode=DELETE").fetchone() != ("delete",):
                    raise LegacyAssembledUpgradeError("SQLITE_VIEW_BUSY")
        except sqlite3.Error as exc:
            if (getattr(exc, "sqlite_errorcode", 0) & 0xFF) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED}:
                raise LegacyAssembledUpgradeError("SQLITE_VIEW_BUSY") from exc
            raise LegacyAssembledUpgradeError("SQLITE_VIEW_INVALID") from exc
    try:
        assembly = inspect_account_assembly(view)
    except PaperAccountAssemblyError as exc:
        raise _identity_unverified() from exc
    if assembly["status"] != "ASSEMBLED":
        raise _identity_unverified()
    return assembly["assembly"]["account_id"]


def _archive_manifest(archive: zipfile.ZipFile) -> dict:
    if archive.getinfo("manifest").file_size > _MAX_MANIFEST:
        raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
    manifest = json.loads(archive.read("manifest"))
    if type(manifest) is not dict:
        raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
    return manifest


def _archive_bytes(bundle: Path) -> bytes:
    with _open_owned_file(bundle, stage="PRE_UPGRADE_BACKUP") as stream:
        size = os.fstat(stream.fileno()).st_size
        if size > _MAX_BYTES + _MAX_MANIFEST + 8 * 1024 * 1024:
            raise LegacyAssembledUpgradeError("SIZE_LIMIT")
        if stream.read(len(_MAGIC)) != _MAGIC:
            raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
        data = stream.read(size + 1)
        if len(data) != size - len(_MAGIC):
            raise LegacyAssembledUpgradeError("CONTENT_CHANGED")
    return _crypt(data, decrypt=True)


def _bundle_root(bundle: Path) -> Path:
    root = _root()
    if bundle.parent != root / _STORE or not REFERENCE.fullmatch(bundle.name):
        raise LegacyAssembledUpgradeError("BINDING_MISMATCH")
    return root


def is_legacy_assembled_upgrade(bundle: Path) -> bool:
    """Allow the same-location recovery command to dispatch protected bundles."""
    bundle = Path(bundle).absolute()
    _bundle_root(bundle)
    with _open_owned_file(bundle, stage="PRE_UPGRADE_BACKUP") as stream:
        return stream.read(len(_MAGIC)) == _MAGIC


def _unpack(bundle: Path, stage: Path, root: Path, reference: str, authority: str) -> dict:
    with zipfile.ZipFile(io.BytesIO(_archive_bytes(bundle))) as archive:
        header = _archive_manifest(archive)
        if (header.get("schema") != _SCHEMA or header.get("reference") != reference
                or header.get("root") != _binding(root) or header.get("authority") != authority):
            raise LegacyAssembledUpgradeError("BINDING_MISMATCH")
        # The manifest's optional field leaves the archive readable by older installers.
        cache_rules = header.get("weixin_cache_rules", 1)
        if type(cache_rules) is not int or cache_rules not in (1, 2):
            raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
        legacy_cache_rules = cache_rules == 1
        hashes = header.get("sha256")
        if type(hashes) is not dict or len(hashes) > _MAX_ENTRIES:
            raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
        members = archive.infolist()
        if (len(members) != len(hashes) + 1
                or {info.filename for info in members} != {"manifest", *("files/" + name for name in hashes)}
                or sum(info.file_size for info in members if info.filename != "manifest") > _MAX_BYTES):
            raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
        seen = set()
        for name, expected in sorted(hashes.items()):
            leaf = name.removesuffix("/")
            key = leaf.casefold()
            if (not _safe_name(leaf) or key in seen or key in _BLOCKED or key in _EXCLUDED_FILES
                    or _under_excluded_cache(key, legacy_cache_rules=legacy_cache_rules or name.endswith("/"))
                    or _rebuildable_quote(leaf)
                    or type(expected) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected)):
                raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
            seen.add(key)
            target = stage / leaf
            assert_owned_directory(target.parent)
            member = archive.getinfo("files/" + name)
            with archive.open(member) as source:
                if name.endswith("/"):
                    if source.read(1) or expected != hashlib.sha256(b"").hexdigest():
                        raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
                    target.mkdir()
                else:
                    with target.open("xb") as output:
                        actual = _copy(source, output, member.file_size)
                        output.flush()
                        os.fsync(output.fileno())
                    with target.open("rb") as restored:
                        verified = hashlib.file_digest(restored, "sha256").hexdigest()
                    if actual != expected or verified != expected:
                        raise LegacyAssembledUpgradeError("CONTENT_CHANGED")
    if set(_inventory(stage, legacy_cache_rules=legacy_cache_rules)) != set(hashes):
        raise LegacyAssembledUpgradeError("ARCHIVE_INVALID")
    return header


def _verify_restored_assembly(stage: Path, view: Path, account: str) -> None:
    view.mkdir()
    for name in _CORE | {"paper.sqlite3" + suffix for suffix in _VIEW_SIDECARS}:
        path = stage / name
        if os.path.lexists(path):
            with path.open("rb") as stream, (view / name).open("xb") as output:
                _copy(stream, output, path.stat().st_size)
    if _verify_assembly(view) != account:
        raise _identity_unverified()


def capture_legacy_assembled_upgrade(
    lease: ProfileLease, *, _retry_delays: tuple[float, ...] = _RETRY_DELAYS,
) -> dict:
    for delay in (*_retry_delays, None):
        try:
            return _capture_once(lease)
        except LegacyAssembledUpgradeError as exc:
            if delay is None or exc.code not in _SNAPSHOT_RETRY_CODES:
                raise
        time.sleep(delay)


def _capture_once(lease: ProfileLease) -> dict:
    root = _root()
    profile = root / "profile"
    if type(lease) is not ProfileLease or lease.profile_root != profile:
        raise LegacyAssembledUpgradeError("BINDING_MISMATCH")
    lease.assert_owner()
    reference = "preassembly-backup-" + str(uuid.uuid4())
    parent = root / _STORE
    assert_owned_directory(parent, allow_missing=True)
    parent.mkdir(exist_ok=True)
    assert_owned_directory(parent)
    with lease.snapshot_barrier() as cut, _history_fence(root, provision=True) as authority, ExitStack() as locks:
        lease.assert_snapshot_cut(cut)
        entries = _inventory(profile)
        if not _CORE <= entries.keys():
            raise _identity_unverified()
        sqlite_files = _sqlite_families(entries)
        family_members = sqlite_files | {
            base + suffix for base in sqlite_files for suffix in _SIDECARS if base + suffix in entries
        }
        held = {name: _open_source(locks, profile, name, entries[name]) for name in sorted(family_members)}
        with tempfile.TemporaryDirectory(dir=parent, prefix=".capture-assembled-") as temp:
            work = Path(temp)
            _protect_directory(work)
            view = work / "identity"
            view.mkdir()
            identity_members = _CORE | (held.keys() & {"paper.sqlite3" + suffix for suffix in _VIEW_SIDECARS})
            for name in identity_members:
                with ExitStack() as opened, (view / name).open("xb") as output:
                    stream = held.get(name) or _open_source(opened, profile, name, entries[name])
                    _copy(stream, output, entries[name][2])
                    if name in held:
                        stream.seek(0)
            account = _verify_assembly(view)
            buffer = io.BytesIO()
            hashes = {}
            with zipfile.ZipFile(buffer, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as archive:
                for name, marker in sorted(entries.items()):
                    if name.endswith("/"):
                        archive.writestr("files/" + name, b"")
                        hashes[name] = hashlib.sha256(b"").hexdigest()
                    else:
                        with ExitStack() as opened, archive.open("files/" + name, "w") as output:
                            stream = held.get(name) or _open_source(opened, profile, name, marker)
                            hashes[name] = _copy(stream, output, marker[2])
                archive.writestr("manifest", json.dumps({
                    "schema": _SCHEMA, "reference": reference, "authority": authority,
                    "root": _binding(root), "account_id": account, "sha256": hashes,
                    **_WEIXIN_CACHE_RULES,
                }, sort_keys=True))
            bundle = work / "protected.bin"
            with bundle.open("xb") as output:
                output.write(_MAGIC)
                output.write(_crypt(buffer.getvalue(), decrypt=False))
                output.flush()
                os.fsync(output.fileno())
            trial = work / "roundtrip"
            trial.mkdir()
            _unpack(bundle, trial, root, reference, authority)
            _verify_restored_assembly(trial, work / "verified", account)
            if _inventory(profile) != entries:
                raise LegacyAssembledUpgradeError("SOURCE_CHANGED")
            _history(root)
            lease.assert_snapshot_cut(cut)
            bundle.rename(parent / reference)
    return {"status": "succeeded", "can_continue": True, "capture_succeeded": True, "bundle_ref": reference}


def restore_legacy_assembled_upgrade(bundle: Path) -> None:
    bundle = Path(bundle).absolute()
    root = _bundle_root(bundle)
    target = root / "profile"
    if os.path.lexists(target):
        raise LegacyAssembledUpgradeError("TARGET_OCCUPIED")
    with _history_fence(root, provision=False) as authority:
        with tempfile.TemporaryDirectory(dir=root, prefix=".restore-assembled-") as temp:
            work = Path(temp)
            _protect_directory(work)
            stage = work / "profile"
            stage.mkdir()
            _protect_directory(stage)
            header = _unpack(bundle, stage, root, bundle.name, authority)
            _verify_restored_assembly(stage, work / "verified", header.get("account_id"))
            _history(root)
            if os.path.lexists(target):
                raise LegacyAssembledUpgradeError("TARGET_OCCUPIED")
            stage.rename(target)  # Windows refuses to replace an existing target.
