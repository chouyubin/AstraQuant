"""Exact, optional account data used by the profile V8 backup owner.

This module recognizes only owner-created stores and state files. It does not
scan plugin code, credentials, or arbitrary SQLite/JSON files. Sidecar state is
kept beside profiles by its existing owners, so V8 packages those exact files
under ``profile_auxiliary/`` and restores them to the owner's target namespace.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import sqlite3
import tempfile
import threading
import time
from typing import Any, Iterator

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)


_PREFIX = "profile_auxiliary/"
TRANSFER_BINDING_ARCHIVE_PATH = "profile_auxiliary/profile-transfer/source-binding.json"
RESTORE_COMPLETION_ARCHIVE_PATH = "profile_auxiliary/profile-restore/source-completion.json"
RESTORE_ATTEMPTS_ARCHIVE_PATH = "profile_auxiliary/profile-restore/source-attempt-history.json"
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_ACCOUNT_ID = re.compile(r"^paper-account-[0-9a-f]{32}$")
_CATALOG_PROFILE_NAME = re.compile(r"^profile-[0-9a-f]{32}$")
_ACCOUNT_DIGESTED_NAME = re.compile(r"^([0-9a-f]{64})-([0-9a-f]{64})\.json$")
_NOTIFICATION_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$")
_MAX_SQLITE_BYTES = 1024 * 1024 * 1024
_MAX_SQLITE_ROWS = 250_000
_MAX_AUXILIARY_FILES = 100_000
_MAX_AUXILIARY_BYTES = 1024 * 1024 * 1024
_MAX_NOTIFICATION_ARCHIVE_ITEMS = _MAX_AUXILIARY_FILES // 2

OPTIONAL_SQLITE_OBJECTS = {
    "mcp-research-sources.sqlite3": "SQLITE_MCP_RESEARCH_SOURCES",
    "account-review.sqlite3": "SQLITE_ACCOUNT_REVIEW",
    "data-plugin-sources.sqlite3": "SQLITE_DATA_PLUGIN_SOURCES",
    "research-documents.sqlite3": "SQLITE_RESEARCH_DOCUMENTS",
    "strategy-summaries.sqlite3": "SQLITE_STRATEGY_SUMMARIES",
}

_AUXILIARY_CLASSES = {
    "TRANSFER_SOURCE_BINDING": "PROFILE_TRANSFER_SOURCE_BINDING",
    "RESTORE_SOURCE_COMPLETION": "PROFILE_RESTORE_SOURCE_COMPLETION",
    "RESTORE_SOURCE_ATTEMPTS": "PROFILE_RESTORE_SOURCE_ATTEMPTS",
    "ACCOUNT_CATALOG_ENTRY": "PROFILE_ACCOUNT_CATALOG_ENTRY",
    "HOST_PREFERENCES": "PROFILE_HOST_PREFERENCES",
    "ACCOUNT_REVIEW_SCHEDULE": "PROFILE_ACCOUNT_REVIEW_SCHEDULE",
    "STRATEGY_SUMMARY_SCHEDULE": "PROFILE_STRATEGY_SUMMARY_SCHEDULE",
    "NOTIFICATION_CENTER": "PROFILE_NOTIFICATION_CENTER",
    "NOTIFICATION_ARCHIVE_PAGE": "PROFILE_NOTIFICATION_ARCHIVE_PAGE",
    "NOTIFICATION_ARCHIVE_ID": "PROFILE_NOTIFICATION_ARCHIVE_ID",
}


class ProfileAuxiliaryBackupError(RuntimeError):
    """Stable failure from the exact optional owner snapshot boundary."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class AuxiliarySource:
    relative_path: str
    source_path: Path | None
    class_id: str
    format_id: str = "PROFILE_AUXILIARY_JSON"
    source_bytes: bytes | None = None


@dataclass(frozen=True)
class _NotificationBinding:
    profile_digest: str
    account_digest: str
    relative_path: str


def _path_digest(root: str | os.PathLike[str]) -> str:
    path = Path(root).expanduser().absolute().resolve(strict=False)
    canonical = os.path.normcase(os.path.normpath(str(path)))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def optional_sqlite_class(relative_path: str) -> str | None:
    if type(relative_path) is not str:
        return None
    return OPTIONAL_SQLITE_OBJECTS.get(relative_path)


def classify_bundle_relative(relative_path: str) -> tuple[str, str] | None:
    """Classify exact virtual paths used only inside a V8 bundle."""
    if type(relative_path) is not str or "\\" in relative_path:
        return None
    pure = PurePosixPath(relative_path)
    parts = pure.parts
    if (
        pure.is_absolute() or pure.as_posix() != relative_path
        or len(parts) < 3 or parts[0] != "profile_auxiliary"
        or any(part in {"", ".", ".."} or ":" in part for part in parts)
    ):
        return None
    category = parts[1]
    if relative_path == TRANSFER_BINDING_ARCHIVE_PATH:
        return _AUXILIARY_CLASSES["TRANSFER_SOURCE_BINDING"], "PROFILE_AUXILIARY_JSON"
    if relative_path == RESTORE_COMPLETION_ARCHIVE_PATH:
        return _AUXILIARY_CLASSES["RESTORE_SOURCE_COMPLETION"], "PROFILE_AUXILIARY_JSON"
    if relative_path == RESTORE_ATTEMPTS_ARCHIVE_PATH:
        return _AUXILIARY_CLASSES["RESTORE_SOURCE_ATTEMPTS"], "PROFILE_AUXILIARY_JSON"
    if category == "account-catalog" and parts[2:] == ("account.json",):
        return _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"], "PROFILE_AUXILIARY_JSON"
    if category == "host-preferences" and len(parts) == 3:
        if re.fullmatch(r"[0-9a-f]{64}\.json", parts[2]):
            return _AUXILIARY_CLASSES["HOST_PREFERENCES"], "PROFILE_AUXILIARY_JSON"
    if category in {"account-review-schedules", "strategy-summary-schedules"} and len(parts) == 3:
        match = _ACCOUNT_DIGESTED_NAME.fullmatch(parts[2])
        if match:
            owner_class = (
                "ACCOUNT_REVIEW_SCHEDULE"
                if category == "account-review-schedules"
                else "STRATEGY_SUMMARY_SCHEDULE"
            )
            return _AUXILIARY_CLASSES[owner_class], "PROFILE_AUXILIARY_JSON"
    if category == "notification-centers":
        if len(parts) == 3:
            match = _ACCOUNT_DIGESTED_NAME.fullmatch(parts[2])
            if match:
                return _AUXILIARY_CLASSES["NOTIFICATION_CENTER"], "PROFILE_AUXILIARY_JSON"
        if len(parts) == 5:
            stem, suffix, leaf = parts[2], parts[3], parts[4]
            match = re.fullmatch(r"([0-9a-f]{64})-([0-9a-f]{64})\.archive", stem)
            if match and suffix == "pages" and re.fullmatch(r"[0-9]{8}\.json", leaf):
                return _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"], "PROFILE_AUXILIARY_JSON"
            if match and suffix == "ids" and re.fullmatch(
                r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\.json", leaf,
            ):
                return _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"], "PROFILE_AUXILIARY_JSON"
    return None


def auxiliary_bundle_paths(objects: list[dict[str, Any]]) -> set[str]:
    return {
        item["relative_path"] for item in objects
        if type(item) is dict
        and classify_bundle_relative(item.get("relative_path", "")) is not None
    }


def _validate_account_catalog_record(value: object) -> dict[str, Any]:
    from aq_next.account_catalog import _is_canonical_name
    from aq_next.paper_account import validate_initial_cash

    if (
        type(value) is not dict
        or set(value) != {
            "schema", "profile_id", "account_id", "name", "initial_cash",
            "profile_name", "status",
        }
        or value.get("schema") != "AQN-PROFILE-AUXILIARY-ACCOUNT-CATALOG/1"
        or type(value.get("profile_id")) is not str
        or not value["profile_id"]
        or len(value["profile_id"]) > 128
        or type(value.get("account_id")) is not str
        or _ACCOUNT_ID.fullmatch(value["account_id"]) is None
        or not _is_canonical_name(value.get("name"))
        or type(value.get("initial_cash")) is not str
        or type(value.get("profile_name")) is not str
        or _CATALOG_PROFILE_NAME.fullmatch(value["profile_name"]) is None
        or type(value.get("status")) is not str
        or value["status"] not in {"ACTIVE", "ARCHIVED"}
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    try:
        if validate_initial_cash(value["initial_cash"]) != value["initial_cash"]:
            raise ValueError("initial cash is not canonical")
    except Exception as exc:
        raise ProfileAuxiliaryBackupError(
            "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
        ) from exc
    return value


def account_catalog_entry_from_bundle(
    bundle_root: str | os.PathLike[str], objects: list[dict[str, Any]],
) -> dict[str, Any] | None:
    """Read the optional catalog row from an already verified V8 object inventory."""
    if type(objects) is not list:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    try:
        root = Path(bundle_root).expanduser().absolute().resolve(strict=True)
        assert_owned_directory(root)
    except Exception as exc:
        raise ProfileAuxiliaryBackupError(
            "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
        ) from exc
    entries = [
        item for item in objects if type(item) is dict
        and item.get("class_id") == _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"]
    ]
    if len(entries) > 1:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    if not entries:
        return None
    item = entries[0]
    relative = item.get("relative_path")
    if classify_bundle_relative(relative) != (
        _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"], "PROFILE_AUXILIARY_JSON",
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
    path = root.joinpath(*PurePosixPath(relative).parts)
    try:
        raw = _json_bytes(path, limit=4096)
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        raise ProfileAuxiliaryBackupError(
            "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
        ) from exc
    if (
        item.get("artifact_bytes") != len(raw)
        or item.get("artifact_sha256") != hashlib.sha256(raw).hexdigest()
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    record = _validate_account_catalog_record(_decode_json(raw))
    profile_path = root / "paper-profile.json"
    try:
        profile_raw = _json_bytes(profile_path, limit=2 * 1024 * 1024)
        from aq_next.paper_profile import parse_paper_profile

        identity = parse_paper_profile(profile_raw)
    except Exception as exc:
        raise ProfileAuxiliaryBackupError(
            "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
        ) from exc
    if (
        record["profile_id"] != identity.profile_id
        or record["account_id"] != identity.account_id
        or record["initial_cash"] != identity.initial_cash
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BINDING_INVALID")
    return dict(record)


def _json_bytes(path: Path, *, limit: int) -> bytes:
    info = assert_regular_owned_file(path, allow_missing=False)
    if info is None or info.st_size > limit:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_LIMIT_EXCEEDED")
    try:
        with path.open("rb") as stream:
            raw = stream.read(limit + 1)
    except OSError as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_UNAVAILABLE") from exc
    if len(raw) > limit or len(raw) != info.st_size:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_CHANGED")
    _decode_json(raw)
    return raw


def _decode_json(raw: bytes) -> Any:
    def pairs(values):
        result = {}
        for key, value in values:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result

    def reject_constant(_value: str):
        raise ValueError("non-finite JSON number")

    try:
        return json.loads(raw.decode("utf-8"), object_pairs_hook=pairs, parse_constant=reject_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError, RecursionError) as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_INVALID") from exc


def _owner_notification_center(
    root: Path,
    lease: object,
    profile_digest: str,
    account_digest: str,
    *,
    storage_root: Path | None = None,
):
    from aq_next.notifications import AccountNotificationCenter

    center = AccountNotificationCenter.__new__(AccountNotificationCenter)
    center._root = root
    center._lease = lease
    center._account_id = ""
    center._profile_digest = profile_digest
    center._account_digest = account_digest
    center._storage_root = storage_root or root.parent / ".aqn-account-notification-centers"
    center.path = center._storage_root / f"{profile_digest}-{account_digest}.json"
    center._archive_root = center._storage_root / f"{center.path.stem}.archive"
    center._archive_pages = center._archive_root / "pages"
    center._archive_ids = center._archive_root / "ids"
    center._lock = threading.RLock()
    return center


def _validate_notification_archive(center, state: dict[str, Any]) -> list[Path]:
    from aq_next.notifications import _ARCHIVE_PAGE_SIZE

    count = state.get("archive_item_count", 0)
    if type(count) is not int or count < 0:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
    if count > _MAX_NOTIFICATION_ARCHIVE_ITEMS:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_FILE_LIMIT_EXCEEDED")
    if count == 0:
        if center._archive_root.exists():
            try:
                children = tuple(center._archive_root.iterdir())
            except OSError as exc:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SOURCE_UNAVAILABLE") from exc
            if children:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
        return []

    first_sequence = state.get("archive_first_sequence")
    last_sequence = state.get("archive_last_sequence")
    if (
        type(first_sequence) is not int or type(last_sequence) is not int
        or first_sequence < 1 or last_sequence < first_sequence
        or last_sequence - first_sequence + 1 != count
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
    first_page = (first_sequence - 1) // _ARCHIVE_PAGE_SIZE
    last_page = (last_sequence - 1) // _ARCHIVE_PAGE_SIZE
    try:
        assert_owned_directory(center._archive_root)
        assert_owned_directory(center._archive_pages)
        assert_owned_directory(center._archive_ids)
        page_paths = sorted(center._archive_pages.iterdir(), key=lambda path: path.name)
        id_paths = sorted(center._archive_ids.iterdir(), key=lambda path: path.name)
    except (OSError, PathGuardError) as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID") from exc
    expected_page_names = [f"{index:08d}.json" for index in range(first_page, last_page + 1)]
    if [path.name for path in page_paths] != expected_page_names:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")

    seen_ids: set[str] = set()
    all_items: list[tuple[int, str, int]] = []
    for page_index in range(first_page, last_page + 1):
        items = center._read_archive_page_locked(page_index)
        if type(items) is not list:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
        for item in items:
            notification_id = item.get("notification_id") if type(item) is dict else None
            sequence = item.get("sequence") if type(item) is dict else None
            if (
                type(notification_id) is not str or notification_id in seen_ids
                or type(sequence) is not int or (sequence - 1) // _ARCHIVE_PAGE_SIZE != page_index
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            marker = center._read_archive_id_locked(notification_id)
            expected_marker = {"sequence": sequence, "page_index": page_index}
            if marker != expected_marker:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            seen_ids.add(notification_id)
            all_items.append((sequence, notification_id, page_index))
    expected_id_names = sorted(f"{value}.json" for value in seen_ids)
    if [path.name for path in id_paths] != expected_id_names or len(all_items) != count:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
    sequences = sorted(row[0] for row in all_items)
    if (
        sequences != list(range(state["archive_first_sequence"], state["archive_last_sequence"] + 1))
        or len(sequences) != count
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
    return page_paths + id_paths


def collect_profile_auxiliary_sources(
    profile_root: str | os.PathLike[str], profile_lease: object,
    *, account_catalog_record: object = None, account_catalog_lease: object = None,
    account_catalog_profile_identity: object = None,
    source_restore_completion_sha256: str | None = None,
) -> tuple[AuxiliarySource, ...]:
    """Collect and owner-validate exact optional sibling state for one profile."""
    from aq_next.persistence.host_preferences import HostPreferences
    from aq_next.research.account_review_schedule import AccountReviewSchedule
    from aq_next.research.strategy_summary_schedule import StrategySummarySchedule

    try:
        root = Path(profile_root).expanduser().absolute().resolve(strict=True)
        profile_lease.assert_owner()
        if root != Path(profile_lease.profile_root).expanduser().absolute().resolve(strict=True):
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PROFILE_MISMATCH")
        parent = root.parent
        assert_owned_directory(parent)
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PROFILE_MISMATCH") from exc

    profile_digest = _path_digest(root)
    validation_lease = _ColdReadLease(profile_lease)
    sources: list[AuxiliarySource] = []
    total_bytes = 0

    def add(relative: str, path: Path, class_id: str, *, limit: int) -> None:
        nonlocal total_bytes
        if len(sources) >= _MAX_AUXILIARY_FILES:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_FILE_LIMIT_EXCEEDED")
        if classify_bundle_relative(relative) != (class_id, "PROFILE_AUXILIARY_JSON"):
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
        raw = _json_bytes(path, limit=limit)
        total_bytes += len(raw)
        if total_bytes > _MAX_AUXILIARY_BYTES:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BYTE_LIMIT_EXCEEDED")
        sources.append(AuxiliarySource(relative, path, class_id))

    from aq_next.persistence.profile_transfer import (
        TRANSFER_MARKER_NAME, validate_transfer_binding_bytes,
    )
    transfer_path = root / TRANSFER_MARKER_NAME
    try:
        if assert_regular_owned_file(transfer_path, allow_missing=True) is not None:
            from aq_next.paper_profile import MAX_BYTES, parse_paper_profile

            binding = validate_transfer_binding_bytes(_json_bytes(transfer_path, limit=4096))
            identity = parse_paper_profile(_json_bytes(root / "paper-profile.json", limit=MAX_BYTES))
            if (
                binding["profile_id"] != identity.profile_id
                or binding["account_id"] != identity.account_id
                or binding["profile_binding"] != identity.profile_binding
                or binding["profile_binding"] != profile_digest
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_TRANSFER_BINDING_INVALID")
            add(
                TRANSFER_BINDING_ARCHIVE_PATH, transfer_path,
                _AUXILIARY_CLASSES["TRANSFER_SOURCE_BINDING"], limit=4096,
            )
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_TRANSFER_BINDING_INVALID") from exc

    completion_path = root / "restore_pending.json"
    try:
        if assert_regular_owned_file(completion_path, allow_missing=True) is not None:
            from aq_next.persistence.profile_restore_stage import validate_profile_restore_completion_archive

            raw = _json_bytes(completion_path, limit=64 * 1024)
            if (
                type(source_restore_completion_sha256) is not str
                or hashlib.sha256(raw).hexdigest() != source_restore_completion_sha256
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_UNVERIFIED")
            validate_profile_restore_completion_archive(raw)
            add(
                RESTORE_COMPLETION_ARCHIVE_PATH, completion_path,
                _AUXILIARY_CLASSES["RESTORE_SOURCE_COMPLETION"], limit=64 * 1024,
            )
        elif source_restore_completion_sha256 is not None:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_CHANGED")
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_INVALID") from exc

    attempts_path = root / "restore_attempt_history" / "attempt-history.json"
    try:
        assert_owned_directory(attempts_path.parent, allow_missing=True)
        if assert_regular_owned_file(attempts_path, allow_missing=True) is not None:
            raw = _json_bytes(attempts_path, limit=16 * 1024 * 1024)
            _validate_restore_attempt_history_archive(raw, profile_root=root)
            add(
                RESTORE_ATTEMPTS_ARCHIVE_PATH, attempts_path,
                _AUXILIARY_CLASSES["RESTORE_SOURCE_ATTEMPTS"], limit=16 * 1024 * 1024,
            )
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_ATTEMPTS_INVALID") from exc

    if (
        account_catalog_record is not None
        or account_catalog_lease is not None
        or account_catalog_profile_identity is not None
    ):
        try:
            from aq_next.account_catalog import _is_canonical_name
            from aq_next.paper_account import validate_initial_cash
            from aq_next.paper_profile import PaperProfileManifest
            from aq_next.persistence.profile_lease import ProfileLease

            if (
                type(account_catalog_record) is not dict
                or set(account_catalog_record) != {
                    "account_id", "name", "initial_cash", "profile_name", "status",
                }
                or type(account_catalog_lease) is not ProfileLease
                or type(account_catalog_profile_identity) is not PaperProfileManifest
            ):
                raise ValueError("account catalog snapshot input invalid")
            account_catalog_lease.assert_owner()
            catalog_root = Path(account_catalog_lease.profile_root).expanduser().absolute().resolve(strict=True)
            if (
                root.parent.name != "profiles"
                or root.parent.parent.resolve(strict=True) != catalog_root
            ):
                raise ValueError("account catalog lease root mismatch")
            identity = account_catalog_profile_identity
            record = {
                "schema": "AQN-PROFILE-AUXILIARY-ACCOUNT-CATALOG/1",
                "profile_id": identity.profile_id,
                "account_id": account_catalog_record["account_id"],
                "name": account_catalog_record["name"],
                "initial_cash": account_catalog_record["initial_cash"],
                "profile_name": account_catalog_record["profile_name"],
                "status": account_catalog_record["status"],
            }
            if (
                record["profile_id"] != identity.profile_id
                or record["account_id"] != identity.account_id
                or record["initial_cash"] != identity.initial_cash
                or record["profile_name"] != root.name
                or _CATALOG_PROFILE_NAME.fullmatch(record["profile_name"]) is None
                or not _ACCOUNT_ID.fullmatch(record["account_id"])
                or not _is_canonical_name(record["name"])
                or type(record["initial_cash"]) is not str
                or validate_initial_cash(record["initial_cash"]) != record["initial_cash"]
                or record["status"] != "ACTIVE"
                or _validate_account_catalog_record(record) != record
            ):
                raise ValueError("account catalog snapshot binding invalid")
            raw = json.dumps(
                record, ensure_ascii=True, sort_keys=True,
                separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
            if len(raw) > 4096 or len(sources) >= _MAX_AUXILIARY_FILES:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_FILE_LIMIT_EXCEEDED")
            total_bytes += len(raw)
            if total_bytes > _MAX_AUXILIARY_BYTES:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BYTE_LIMIT_EXCEEDED")
            relative = f"{_PREFIX}account-catalog/account.json"
            if classify_bundle_relative(relative) != (
                _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"], "PROFILE_AUXILIARY_JSON",
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
            sources.append(AuxiliarySource(
                relative, None, _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"],
                source_bytes=raw,
            ))
            account_catalog_lease.assert_owner()
        except ProfileAuxiliaryBackupError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise ProfileAuxiliaryBackupError(
                code if type(code) is str and code.isupper()
                else "PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID",
            ) from exc

    # Host settings and notification delivery configuration are profile-bound
    # by their exact filename; the owner validates the JSON payload itself.
    preferences = HostPreferences.__new__(HostPreferences)
    preferences._lease = validation_lease
    preferences.root = root
    preferences._storage_root = parent / HostPreferences.STORAGE_DIRECTORY
    preferences.path = preferences._storage_root / f"{profile_digest}.json"
    preferences._lock = threading.RLock()
    preference_path = preferences.path
    preference_info = assert_regular_owned_file(preference_path, allow_missing=True)
    if preference_info is not None:
        validation_lease.assert_owner()
        preferences._read_locked()
        validation_lease.assert_owner()
        add(
            f"{_PREFIX}host-preferences/{profile_digest}.json",
            preference_path,
            _AUXILIARY_CLASSES["HOST_PREFERENCES"],
            limit=4096,
        )
    preferences_root = parent / HostPreferences.STORAGE_DIRECTORY
    if assert_owned_directory(preferences_root, allow_missing=True) is not None:
        for entry in preferences_root.iterdir():
            if entry.name.startswith(profile_digest) and entry.name != f"{profile_digest}.json":
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_UNKNOWN_FILE")

    sidecar_specs = (
        (
            ".aqn-account-review-schedules",
            "account-review-schedules",
            _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"],
            AccountReviewSchedule,
            16_384,
        ),
        (
            ".aqn-strategy-summary-schedules",
            "strategy-summary-schedules",
            _AUXILIARY_CLASSES["STRATEGY_SUMMARY_SCHEDULE"],
            StrategySummarySchedule,
            16_384,
        ),
    )
    for directory_name, bundle_name, class_id, owner_type, limit in sidecar_specs:
        storage_root = parent / directory_name
        if assert_owned_directory(storage_root, allow_missing=True) is None:
            continue
        for path in sorted(storage_root.iterdir(), key=lambda item: item.name):
            if not path.name.startswith(profile_digest):
                continue
            match = _ACCOUNT_DIGESTED_NAME.fullmatch(path.name)
            if match is None or match.group(1) != profile_digest:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_UNKNOWN_FILE")
            account_digest = match.group(2)
            owner = owner_type.__new__(owner_type)
            owner._root = root
            owner._lease = validation_lease
            owner._profile_digest = profile_digest
            owner._storage_root = storage_root
            try:
                with validation_lease.operation():
                    owner._read_state(path, account_digest)
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise ProfileAuxiliaryBackupError(
                    code if type(code) is str and code.isupper()
                    else "PROFILE_BACKUP_AUXILIARY_OWNER_INVALID",
                ) from exc
            add(
                f"{_PREFIX}{bundle_name}/{path.name}", path, class_id, limit=limit,
            )

    notifications_root = parent / ".aqn-account-notification-centers"
    if assert_owned_directory(notifications_root, allow_missing=True) is not None:
        from aq_next.notifications import _MAX_ARCHIVE_PAGE_BYTES, _MAX_STATE_BYTES

        states: list[Path] = []
        archive_accounts: set[str] = set()
        for entry in sorted(notifications_root.iterdir(), key=lambda item: item.name):
            if not entry.name.startswith(profile_digest):
                continue
            archive_match = re.fullmatch(
                rf"{re.escape(profile_digest)}-([0-9a-f]{{64}})\.archive", entry.name,
            )
            if archive_match is not None:
                try:
                    assert_owned_directory(entry)
                except (OSError, PathGuardError) as exc:
                    raise ProfileAuxiliaryBackupError(
                        "PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID",
                    ) from exc
                archive_accounts.add(archive_match.group(1))
                continue
            state_match = _ACCOUNT_DIGESTED_NAME.fullmatch(entry.name)
            if state_match is None or state_match.group(1) != profile_digest:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_UNKNOWN_FILE")
            states.append(entry)
        state_accounts: set[str] = set()
        for entry in states:
            state_match = _ACCOUNT_DIGESTED_NAME.fullmatch(entry.name)
            if state_match is None:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_UNKNOWN_FILE")
            account_digest = state_match.group(2)
            state_accounts.add(account_digest)
            center = _owner_notification_center(root, validation_lease, profile_digest, account_digest)
            with validation_lease.operation(), center._lock:
                state = center._read_locked()
                archive_paths = _validate_notification_archive(center, state)
            state_relative = f"{_PREFIX}notification-centers/{entry.name}"
            add(
                state_relative, entry,
                _AUXILIARY_CLASSES["NOTIFICATION_CENTER"], limit=_MAX_STATE_BYTES,
            )
            for path in archive_paths:
                relative_path = Path(os.path.relpath(path, notifications_root)).as_posix()
                relative = f"{_PREFIX}notification-centers/{relative_path}"
                class_id = (
                    _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"]
                    if path.parent == center._archive_pages
                    else _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"]
                )
                add(
                    relative, path, class_id,
                    limit=_MAX_ARCHIVE_PAGE_BYTES if "PAGE" in class_id else 16_384,
                )
        if archive_accounts - state_accounts:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ORPHAN_ARCHIVE")

    if len(sources) > _MAX_AUXILIARY_FILES:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_FILE_LIMIT_EXCEEDED")
    return tuple(sorted(sources, key=lambda item: item.relative_path))


def validate_optional_sqlite(database: str | os.PathLike[str], relative_path: str) -> dict[str, Any]:
    """Validate exact optional owner schema and all retained row identities."""
    class_id = optional_sqlite_class(relative_path)
    if class_id is None:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_UNKNOWN")
    path = Path(database)
    try:
        if path.stat().st_size > _MAX_SQLITE_BYTES:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_LIMIT_EXCEEDED")
        # The SQLite backup API has already materialized a closed, consistent
        # main database file. Immutable reads avoid creating bundle-local
        # -wal/-shm files merely because the source database used WAL mode.
        uri = path.resolve(strict=True).as_uri() + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True, timeout=5, isolation_level=None)) as db:
            db.execute("PRAGMA query_only=ON")
            deadline = time.monotonic() + 30.0
            db.set_progress_handler(lambda: int(time.monotonic() > deadline), 100_000)
            check = db.execute("PRAGMA integrity_check").fetchall()
            if check != [("ok",)]:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_CORRUPT")
            if class_id == "SQLITE_RESEARCH_DOCUMENTS":
                from aq_next.persistence.document_library import (
                    DocumentLibraryError,
                    verify_profile_backup_connection,
                )

                try:
                    facts = verify_profile_backup_connection(
                        db, check_deadline=lambda: _check_sqlite_deadline(deadline),
                    )
                except DocumentLibraryError as exc:
                    raise ProfileAuxiliaryBackupError(exc.code) from exc
            else:
                objects = {
                    (row[0], row[1], row[2])
                    for row in db.execute(
                        "SELECT type,name,tbl_name FROM sqlite_master "
                        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
                    )
                }
                expected_objects, table_name, expected_columns = _expected_sqlite_objects(class_id)
                if objects != expected_objects:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_SCHEMA_INVALID")
                columns = tuple(
                    row[1] for row in db.execute(f'PRAGMA table_info("{table_name}")')
                )
                if columns != expected_columns:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_SCHEMA_INVALID")
                count = db.execute(f'SELECT COUNT(*) FROM "{table_name}"').fetchone()[0]
                if type(count) is not int or count < 0 or count > _MAX_SQLITE_ROWS:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_ROW_LIMIT_EXCEEDED")
                facts = _validate_sqlite_rows(db, class_id, table_name, deadline)
    except ProfileAuxiliaryBackupError:
        raise
    except (OSError, sqlite3.Error, ValueError, TypeError, UnicodeDecodeError) as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_INVALID") from exc
    return {
        "validator_id": "ProfileAuxiliaryBackup.sqlite_owner/1",
        "result": "PASS",
        "facts": {"owner_class": class_id, "record_count": facts[0], "identity_digest": facts[1]},
    }


def _expected_sqlite_objects(class_id: str):
    tables = {
        "SQLITE_MCP_RESEARCH_SOURCES": (
            "mcp_sources",
            ("source_id", "payload", "payload_hash", "created_at"),
            {("table", "mcp_sources", "mcp_sources")},
        ),
        "SQLITE_ACCOUNT_REVIEW": (
            "account_review_reports",
            ("review_id", "account_id", "review_date", "generated_at", "revision", "source_digest", "status", "payload_json", "facts_digest"),
            {
                ("table", "account_review_reports", "account_review_reports"),
                ("index", "ix_account_review_list", "account_review_reports"),
                ("index", "ix_account_review_facts", "account_review_reports"),
                ("trigger", "account_review_no_update", "account_review_reports"),
                ("trigger", "account_review_no_delete", "account_review_reports"),
            },
        ),
        "SQLITE_DATA_PLUGIN_SOURCES": (
            "plugin_sources",
            ("source_id", "plugin_id", "active_version", "created_at", "result_digest", "result_json", "source_state", "paper_data_eligible", "execution_authority", "package_digest"),
            {
                ("table", "plugin_sources", "plugin_sources"),
                ("index", "plugin_sources_keyset", "plugin_sources"),
                ("trigger", "plugin_sources_no_update", "plugin_sources"),
                ("trigger", "plugin_sources_no_delete", "plugin_sources"),
            },
        ),
        "SQLITE_STRATEGY_SUMMARIES": (
            "strategy_summaries",
            ("summary_id", "account_id", "start_date", "end_date", "generated_at", "source_digest", "payload_json"),
            {
                ("table", "strategy_summaries", "strategy_summaries"),
                ("index", "ix_strategy_summaries_account_time", "strategy_summaries"),
                ("trigger", "strategy_summaries_no_update", "strategy_summaries"),
                ("trigger", "strategy_summaries_no_delete", "strategy_summaries"),
            },
        ),
    }
    table, columns, objects = tables[class_id]
    return objects, table, columns


def _validate_sqlite_rows(
    db: sqlite3.Connection, class_id: str, table: str, deadline: float,
) -> tuple[int, str]:
    from aq_next.research.strategy_summary import _digest as summary_digest

    identity_rows: list[tuple[Any, ...]] = []
    total = 0
    if class_id == "SQLITE_MCP_RESEARCH_SOURCES":
        rows = db.execute("SELECT source_id,payload,payload_hash,created_at FROM mcp_sources ORDER BY source_id")
        for source_id, payload, payload_hash, created_at in rows:
            _check_sqlite_deadline(deadline)
            total += len(payload.encode("utf-8")) if type(payload) is str else _MAX_AUXILIARY_BYTES
            item = _decode_json(payload.encode("utf-8")) if type(payload) is str else None
            if (
                type(source_id) is not str or re.fullmatch(r"mcp-src-[0-9a-f]{32}", source_id) is None
                or type(payload) is not str or hashlib.sha256(payload.encode("utf-8")).hexdigest() != payload_hash
                or type(item) is not dict or item.get("source_id") != source_id
                or item.get("created_at") != created_at
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_RECORD_INVALID")
            identity_rows.append((source_id, payload_hash, created_at))
    elif class_id == "SQLITE_DATA_PLUGIN_SOURCES":
        from aq_next.data.plugin_sources import PluginSourceStore

        rows = db.execute(
            "SELECT source_id,plugin_id,active_version,created_at,result_digest,result_json,"
            "source_state,paper_data_eligible,execution_authority,package_digest "
            "FROM plugin_sources ORDER BY source_id"
        )
        for row in rows:
            _check_sqlite_deadline(deadline)
            total += len(row[5].encode("utf-8")) if type(row[5]) is str else _MAX_AUXILIARY_BYTES
            PluginSourceStore._record_from_row(tuple(row))
            identity_rows.append((row[0], row[4], row[3]))
    elif class_id == "SQLITE_ACCOUNT_REVIEW":
        rows = db.execute(
            "SELECT review_id,account_id,review_date,generated_at,revision,source_digest,status,"
            "payload_json,facts_digest FROM account_review_reports ORDER BY account_id,review_date,revision"
        )
        for row in rows:
            _check_sqlite_deadline(deadline)
            review_id, account_id, review_date, generated_at, revision, source_digest, status, payload, facts_digest = row
            total += len(payload.encode("utf-8")) if type(payload) is str else _MAX_AUXILIARY_BYTES
            value = _decode_json(payload.encode("utf-8")) if type(payload) is str else None
            if (
                type(review_id) is not str or re.fullmatch(r"AR-[0-9a-f]{24}", review_id) is None
                or type(account_id) is not str or not account_id
                or type(review_date) is not str or not _valid_date(review_date)
                or not _aware_timestamp(generated_at)
                or type(revision) is not int or revision < 1
                or not _SHA256.fullmatch(source_digest or "")
                or status not in {"COMPLETE", "PARTIAL", "NO_ACTIVITY", "SOURCE_UNAVAILABLE"}
                or (facts_digest is not None and not _SHA256.fullmatch(facts_digest))
                or type(value) is not dict
                or any(value.get(key) != expected for key, expected in {
                    "review_id": review_id, "account_id": account_id, "date": review_date,
                    "generated_at": generated_at, "revision": revision,
                    "source_digest": source_digest, "status": status,
                }.items())
                or ("facts_digest" in value and value.get("facts_digest") != facts_digest)
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_RECORD_INVALID")
            identity_rows.append((review_id, account_id, review_date, revision, source_digest))
    elif class_id == "SQLITE_STRATEGY_SUMMARIES":
        rows = db.execute(
            "SELECT summary_id,account_id,start_date,end_date,generated_at,source_digest,payload_json "
            "FROM strategy_summaries ORDER BY account_id,generated_at,summary_id"
        )
        for row in rows:
            _check_sqlite_deadline(deadline)
            summary_id, account_id, start_date, end_date, generated_at, source_digest, payload = row
            total += len(payload.encode("utf-8")) if type(payload) is str else _MAX_AUXILIARY_BYTES
            value = _decode_json(payload.encode("utf-8")) if type(payload) is str else None
            period = value.get("period") if type(value) is dict else None
            if (
                type(summary_id) is not str or re.fullmatch(r"STRATSUM-[0-9a-f]{24}", summary_id) is None
                or type(account_id) is not str or not account_id
                or not _valid_date(start_date) or not _valid_date(end_date)
                or date.fromisoformat(start_date) > date.fromisoformat(end_date)
                or not _aware_timestamp(generated_at) or not _SHA256.fullmatch(source_digest or "")
                or type(value) is not dict or type(period) is not dict
                or value.get("summary_id") != summary_id
                or value.get("account_id") != account_id
                or value.get("generated_at") != generated_at
                or value.get("source_digest") != source_digest
                or period != {"start_date": start_date, "end_date": end_date, "date_basis": "ASIA_SHANGHAI"}
                or value.get("summary_digest") != summary_digest({
                    key: child for key, child in value.items() if key != "summary_digest"
                })
            ):
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_RECORD_INVALID")
            identity_rows.append((summary_id, account_id, start_date, end_date, source_digest))
    else:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_UNKNOWN")
    if total > _MAX_AUXILIARY_BYTES:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BYTE_LIMIT_EXCEEDED")
    digest = hashlib.sha256(json.dumps(
        identity_rows, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")).hexdigest()
    return len(identity_rows), digest


def _check_sqlite_deadline(deadline: float) -> None:
    if time.monotonic() > deadline:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_SQLITE_TIMEOUT")


def _valid_date(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _aware_timestamp(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


class _ColdReadLease:
    def __init__(self, owner_lease: object | None = None) -> None:
        self._owner_lease = owner_lease

    @contextmanager
    def operation(self) -> Iterator[None]:
        self.assert_owner()
        yield
        self.assert_owner()

    def assert_owner(self) -> None:
        if self._owner_lease is not None:
            self._owner_lease.assert_owner()


def _validate_restore_attempt_history_archive(raw: bytes, *, profile_root: Path) -> None:
    try:
        from aq_next.paper_profile import MAX_BYTES, parse_paper_profile
        from aq_next.persistence.profile_restore_attempt_history import verify_backup_snapshot

        identity = parse_paper_profile(_json_bytes(profile_root / "paper-profile.json", limit=MAX_BYTES))
        result = verify_backup_snapshot(_decode_json(raw), expected_profile_id=identity.profile_id)
        if (
            result.get("status") != "PASS"
            or result.get("restore_eligible") is not False
            or result.get("snapshot_sha256") != hashlib.sha256(raw).hexdigest()
        ):
            raise ValueError
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_ATTEMPTS_INVALID") from exc


def validate_auxiliary_json(
    relative_path: str,
    raw: bytes,
    *,
    bundle_root: str | os.PathLike[str],
) -> dict[str, Any]:
    """Use the persisted owner's read validator for one exact bundled JSON."""
    classified = classify_bundle_relative(relative_path)
    if classified is None:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
    class_id, _format_id = classified
    if type(raw) is not bytes or not raw:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_INVALID")
    value = _decode_json(raw)
    root = Path(bundle_root).expanduser().absolute().resolve(strict=True)
    if class_id == _AUXILIARY_CLASSES["RESTORE_SOURCE_ATTEMPTS"]:
        _validate_restore_attempt_history_archive(raw, profile_root=root)
        return {
            "validator_id": "ProfileAuxiliaryBackup.restore_source_attempt_history/1",
            "result": "PASS",
            "facts": {"owner_class": class_id, "execution_authority": False},
        }
    if class_id == _AUXILIARY_CLASSES["RESTORE_SOURCE_COMPLETION"]:
        try:
            from aq_next.persistence.profile_restore_stage import validate_profile_restore_completion_archive

            body = validate_profile_restore_completion_archive(raw)
        except Exception as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_INVALID") from exc
        return {
            "validator_id": "ProfileAuxiliaryBackup.restore_source_completion/1",
            "result": "PASS",
            "facts": {
                "owner_class": class_id, "execution_authority": False,
                "completion_sha256": body["completion_sha256"],
            },
        }
    if class_id == _AUXILIARY_CLASSES["TRANSFER_SOURCE_BINDING"]:
        try:
            from aq_next.persistence.profile_transfer import validate_transfer_binding_bytes

            validate_transfer_binding_bytes(raw)
        except Exception as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_TRANSFER_BINDING_INVALID") from exc
        return {
            "validator_id": "ProfileAuxiliaryBackup.transfer_source_binding/1",
            "result": "PASS",
            "facts": {"owner_class": class_id, "execution_authority": False},
        }
    if class_id == _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"]:
        _validate_account_catalog_record(value)
        return {
            "validator_id": "ProfileAuxiliaryBackup.account_catalog_entry/1",
            "result": "PASS",
            "facts": {"owner_class": class_id},
        }
    path = root.joinpath(*PurePosixPath(relative_path).parts)
    profile_digest, account_digest = _digests_from_relative(relative_path)
    lease = _ColdReadLease()
    try:
        if class_id == _AUXILIARY_CLASSES["HOST_PREFERENCES"]:
            from aq_next.persistence.host_preferences import HostPreferences

            owner = HostPreferences.__new__(HostPreferences)
            owner._lease = lease
            owner.root = root
            owner._storage_root = path.parent
            owner.path = path
            owner._lock = threading.RLock()
            owner._read_locked()
        elif class_id in {
            _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"],
            _AUXILIARY_CLASSES["STRATEGY_SUMMARY_SCHEDULE"],
        }:
            from aq_next.research.account_review_schedule import AccountReviewSchedule
            from aq_next.research.strategy_summary_schedule import StrategySummarySchedule

            owner_type = (
                AccountReviewSchedule
                if class_id == _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"]
                else StrategySummarySchedule
            )
            owner = owner_type.__new__(owner_type)
            owner._root = root
            owner._lease = lease
            owner._profile_digest = profile_digest
            owner._storage_root = path.parent
            owner._read_state(path, account_digest)
        else:
            from aq_next.notifications import _MAX_ARCHIVE_PAGE_BYTES, _MAX_STATE_BYTES

            center = _owner_notification_center(
                root, lease, profile_digest, account_digest, storage_root=path.parent
                if class_id == _AUXILIARY_CLASSES["NOTIFICATION_CENTER"]
                else path.parents[2],
            )
            if class_id == _AUXILIARY_CLASSES["NOTIFICATION_CENTER"]:
                if len(raw) > _MAX_STATE_BYTES:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_LIMIT_EXCEEDED")
                center._read_locked()
            elif class_id == _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"]:
                page_index = int(path.stem)
                if len(raw) > _MAX_ARCHIVE_PAGE_BYTES:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_LIMIT_EXCEEDED")
                page = center._read_archive_page_locked(page_index)
                if page is None:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            elif class_id == _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"]:
                notification_id = path.stem
                if not _NOTIFICATION_ID.fullmatch(notification_id):
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
                marker = center._read_archive_id_locked(notification_id)
                if marker is None:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            else:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise ProfileAuxiliaryBackupError(
            code if type(code) is str and code.isupper()
            else "PROFILE_BACKUP_AUXILIARY_OWNER_INVALID",
        ) from exc
    if type(value) is not dict:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_JSON_INVALID")
    if class_id != _AUXILIARY_CLASSES["HOST_PREFERENCES"] and value.get("profile_digest") != profile_digest:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BINDING_INVALID")
    if account_digest is not None and value.get("account_digest") != account_digest:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_BINDING_INVALID")
    return {
        "validator_id": "ProfileAuxiliaryBackup.owner_json/1",
        "result": "PASS",
        "facts": {"owner_class": class_id},
    }


def _digests_from_relative(relative_path: str) -> tuple[str, str | None]:
    parts = PurePosixPath(relative_path).parts
    if parts[1] == "host-preferences":
        return parts[2][:-5], None
    if parts[1] in {"account-review-schedules", "strategy-summary-schedules"}:
        match = _ACCOUNT_DIGESTED_NAME.fullmatch(parts[2])
    elif parts[1] == "notification-centers":
        if len(parts) == 3:
            match = _ACCOUNT_DIGESTED_NAME.fullmatch(parts[2])
        else:
            match = re.fullmatch(r"([0-9a-f]{64})-([0-9a-f]{64})\.archive", parts[2])
    else:
        match = None
    if not match:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_PATH_INVALID")
    return match.group(1), match.group(2)


def validate_auxiliary_bundle_closure(
    bundle_root: str | os.PathLike[str], objects: list[dict[str, Any]],
    *, restored_profile: bool = False,
) -> None:
    """Cross-check bundled account metadata and every notification archive object."""
    root = Path(bundle_root).expanduser().absolute().resolve(strict=True)
    by_path = {
        item.get("relative_path"): item for item in objects if type(item) is dict
    }
    catalog_entries = [
        item for item in objects if type(item) is dict
        and item.get("class_id") == _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"]
    ]
    if len(catalog_entries) > 1:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_ACCOUNT_CATALOG_INVALID")
    if catalog_entries:
        account_catalog_entry_from_bundle(root, objects)
    transfer_entries = [
        item for item in objects if type(item) is dict
        and item.get("class_id") == _AUXILIARY_CLASSES["TRANSFER_SOURCE_BINDING"]
    ]
    if len(transfer_entries) > 1:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_TRANSFER_BINDING_INVALID")
    if transfer_entries:
        try:
            from aq_next.paper_profile import MAX_BYTES, parse_paper_profile
            from aq_next.persistence.profile_transfer import validate_transfer_binding_bytes

            record = transfer_entries[0]
            if record.get("relative_path") != TRANSFER_BINDING_ARCHIVE_PATH:
                raise ValueError("invalid transfer archive path")
            raw = _json_bytes(root / TRANSFER_BINDING_ARCHIVE_PATH, limit=4096)
            binding = validate_transfer_binding_bytes(raw)
            identity = parse_paper_profile(_json_bytes(root / "paper-profile.json", limit=MAX_BYTES))
            if (
                record.get("artifact_bytes") != len(raw)
                or record.get("artifact_sha256") != hashlib.sha256(raw).hexdigest()
                or binding["profile_id"] != identity.profile_id
                or binding["account_id"] != identity.account_id
                or (not restored_profile and binding["profile_binding"] != identity.profile_binding)
            ):
                raise ValueError("transfer archive binding mismatch")
        except Exception as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_TRANSFER_BINDING_INVALID") from exc
    completion_entries = [
        item for item in objects if type(item) is dict
        and item.get("class_id") == _AUXILIARY_CLASSES["RESTORE_SOURCE_COMPLETION"]
    ]
    if len(completion_entries) > 1:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_INVALID")
    if completion_entries:
        try:
            from aq_next.paper_profile import MAX_BYTES, parse_paper_profile
            from aq_next.persistence.profile_restore_stage import validate_profile_restore_completion_archive

            record = completion_entries[0]
            if record.get("relative_path") != RESTORE_COMPLETION_ARCHIVE_PATH:
                raise ValueError
            raw = _json_bytes(root / RESTORE_COMPLETION_ARCHIVE_PATH, limit=64 * 1024)
            completion = validate_profile_restore_completion_archive(raw)
            profile_raw = _json_bytes(root / "paper-profile.json", limit=MAX_BYTES)
            identity = parse_paper_profile(profile_raw)
            if (
                record.get("artifact_bytes") != len(raw)
                or record.get("artifact_sha256") != hashlib.sha256(raw).hexdigest()
                or completion["profile_id"] != identity.profile_id
                or completion["account_id"] != identity.account_id
                or (not restored_profile and (
                    completion["target_profile_binding"] != identity.profile_binding
                    or completion["restored_profile_manifest_sha256"] != hashlib.sha256(profile_raw).hexdigest()
                ))
            ):
                raise ValueError
        except Exception as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_RESTORE_COMPLETION_INVALID") from exc
    state_paths = [
        path for path, item in by_path.items()
        if type(path) is str and item.get("class_id") == _AUXILIARY_CLASSES["NOTIFICATION_CENTER"]
    ]
    page_or_id_paths = [
        path for path, item in by_path.items()
        if type(path) is str and item.get("class_id") in {
            _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"],
            _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"],
        }
    ]
    matched_archive_paths: set[str] = set()
    for state_relative in state_paths:
        profile_digest, account_digest = _digests_from_relative(state_relative)
        state_path = root.joinpath(*PurePosixPath(state_relative).parts)
        raw = _json_bytes(state_path, limit=4 * 1024 * 1024)
        state = _decode_json(raw)
        center = _owner_notification_center(
            root, _ColdReadLease(), profile_digest, account_digest,
            storage_root=state_path.parent,
        )
        validated = center._read_locked()
        count = validated.get("archive_item_count", 0)
        archive_root_relative = (
            f"{_PREFIX}notification-centers/"
            f"{profile_digest}-{account_digest}.archive"
        )
        if count == 0:
            continue
        first_sequence = validated.get("archive_first_sequence")
        last_sequence = validated.get("archive_last_sequence")
        if (
            type(first_sequence) is not int or type(last_sequence) is not int
            or last_sequence - first_sequence + 1 != count
        ):
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
        first_page = (first_sequence - 1) // 128
        last_page = (last_sequence - 1) // 128
        item_ids: set[str] = set()
        page_sequences: list[int] = []
        for page_index in range(first_page, last_page + 1):
            page_relative = f"{archive_root_relative}/pages/{page_index:08d}.json"
            record = by_path.get(page_relative)
            if type(record) is not dict or record.get("class_id") != _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"]:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            page = center._read_archive_page_locked(page_index)
            if type(page) is not list:
                raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
            matched_archive_paths.add(page_relative)
            for item in page:
                notification_id = item["notification_id"]
                page_sequences.append(item["sequence"])
                item_ids.add(notification_id)
                id_relative = f"{archive_root_relative}/ids/{notification_id}.json"
                id_record = by_path.get(id_relative)
                if type(id_record) is not dict or id_record.get("class_id") != _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"]:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
                marker = center._read_archive_id_locked(notification_id)
                if marker != {"sequence": item["sequence"], "page_index": page_index}:
                    raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
                matched_archive_paths.add(id_relative)
        if (
            len(item_ids) != count or sorted(page_sequences)
            != list(range(validated["archive_first_sequence"], validated["archive_last_sequence"] + 1))
        ):
            raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")
    if set(page_or_id_paths) != matched_archive_paths:
        raise ProfileAuxiliaryBackupError("PROFILE_BACKUP_AUXILIARY_NOTIFICATION_INVALID")


def restore_profile_auxiliary_payloads(
    target_profile_root: str | os.PathLike[str],
    *,
    objects: list[dict[str, Any]],
) -> set[str]:
    """Rehome exact staged owner sidecars under the destination profile digest.

    The caller invokes this only after publishing the profile with its existing
    RESTORE_PENDING/STOPPED marker. Any failure therefore leaves execution
    blocked. Existing target files are accepted only when their bytes exactly
    match this same restore attempt.
    """
    target = Path(target_profile_root).expanduser().absolute().resolve(strict=True)
    auxiliary_paths = auxiliary_bundle_paths(objects)
    if not auxiliary_paths:
        return set()
    from aq_next.persistence.profile_lease import ProfileLease

    target_digest = _path_digest(target)
    object_by_path = {
        item.get("relative_path"): item for item in objects
        if type(item) is dict and item.get("relative_path") in auxiliary_paths
    }
    if set(object_by_path) != auxiliary_paths:
        raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_OBJECT_INVALID")

    try:
        lease = ProfileLease.acquire(target)
    except Exception as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_LEASE_UNAVAILABLE") from exc
    try:
        with lease.operation(), lease.commit_operation():
            validate_auxiliary_bundle_closure(target, objects, restored_profile=True)
            staged: list[tuple[str, Path, Path, str]] = []
            total_bytes = 0
            for relative in sorted(auxiliary_paths):
                source = target.joinpath(*PurePosixPath(relative).parts)
                info = assert_regular_owned_file(source, allow_missing=False)
                if info is None or info.st_size > 16 * 1024 * 1024:
                    raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_OBJECT_INVALID")
                total_bytes += info.st_size
                if total_bytes > _MAX_AUXILIARY_BYTES:
                    raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_BYTE_LIMIT_EXCEEDED")
                try:
                    raw = source.read_bytes()
                except OSError as exc:
                    raise ProfileAuxiliaryBackupError(
                        "PROFILE_RESTORE_AUXILIARY_OBJECT_UNAVAILABLE",
                    ) from exc
                record = object_by_path[relative]
                if (
                    len(raw) != info.st_size
                    or record.get("artifact_bytes") != len(raw)
                    or record.get("artifact_sha256") != hashlib.sha256(raw).hexdigest()
                ):
                    raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_OBJECT_CHANGED")
                classified = classify_bundle_relative(relative)
                if classified is None:
                    raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_PATH_INVALID")
                class_id, _format_id = classified
                validate_auxiliary_json(relative, raw, bundle_root=target)
                if class_id in {
                    _AUXILIARY_CLASSES["ACCOUNT_CATALOG_ENTRY"],
                    _AUXILIARY_CLASSES["TRANSFER_SOURCE_BINDING"],
                    _AUXILIARY_CLASSES["RESTORE_SOURCE_COMPLETION"],
                    _AUXILIARY_CLASSES["RESTORE_SOURCE_ATTEMPTS"],
                }:
                    # These are source metadata, not active target sidecars.
                    # Their originals remain in the verified source bundle.
                    # A transfer binding remains source history in that bundle;
                    # trusted target import creates its own active marker.
                    continue
                target_relative, target_raw = _rebind_auxiliary_payload(
                    relative, raw, target_digest,
                )
                destination = target.parent / target_relative
                _atomic_install_exact(destination, target_raw)
                staged.append((relative, source, destination, class_id))
            _validate_installed_auxiliary(target, lease, staged, target_digest)
            _remove_embedded_auxiliary(target, auxiliary_paths)
    except ProfileAuxiliaryBackupError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise ProfileAuxiliaryBackupError(
            code if type(code) is str and code.isupper()
            else "PROFILE_RESTORE_AUXILIARY_OWNER_INVALID",
        ) from exc
    finally:
        try:
            lease.close()
        except Exception as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_LEASE_CLOSE_UNCONFIRMED") from exc
    return auxiliary_paths


def _rebind_auxiliary_payload(relative: str, raw: bytes, target_digest: str) -> tuple[str, bytes]:
    class_id, _ = classify_bundle_relative(relative) or (None, None)
    parts = PurePosixPath(relative).parts
    source_profile_digest, account_digest = _digests_from_relative(relative)
    value = _decode_json(raw)
    if class_id == _AUXILIARY_CLASSES["HOST_PREFERENCES"]:
        target_relative = f".aqn-host-preferences/{target_digest}.json"
        return target_relative, raw
    elif class_id == _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"]:
        target_relative = f".aqn-account-review-schedules/{target_digest}-{account_digest}.json"
        target_value = {**value, "profile_digest": target_digest}
    elif class_id == _AUXILIARY_CLASSES["STRATEGY_SUMMARY_SCHEDULE"]:
        target_relative = f".aqn-strategy-summary-schedules/{target_digest}-{account_digest}.json"
        target_value = {**value, "profile_digest": target_digest}
    else:
        stem = f"{target_digest}-{account_digest}"
        if class_id == _AUXILIARY_CLASSES["NOTIFICATION_CENTER"]:
            target_relative = f".aqn-account-notification-centers/{stem}.json"
        elif class_id == _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_PAGE"]:
            target_relative = f".aqn-account-notification-centers/{stem}.archive/pages/{parts[-1]}"
        elif class_id == _AUXILIARY_CLASSES["NOTIFICATION_ARCHIVE_ID"]:
            target_relative = f".aqn-account-notification-centers/{stem}.archive/ids/{parts[-1]}"
        else:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_PATH_INVALID")
        target_value = {**value, "profile_digest": target_digest}
    if class_id != _AUXILIARY_CLASSES["HOST_PREFERENCES"] and (
        value.get("profile_digest") != source_profile_digest
        or value.get("account_digest") != account_digest
    ):
        raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_BINDING_INVALID")
    try:
        target_raw = json.dumps(
            target_value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, UnicodeEncodeError) as exc:
        raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_JSON_INVALID") from exc
    return target_relative, target_raw


def _atomic_install_exact(path: Path, raw: bytes) -> None:
    parent = path.parent
    assert_owned_directory(parent, allow_missing=True)
    parent.mkdir(parents=True, exist_ok=True)
    assert_owned_directory(parent)
    existing = assert_regular_owned_file(path, allow_missing=True)
    if existing is not None:
        if existing.st_size != len(raw):
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_TARGET_CONFLICT")
        try:
            current = path.read_bytes()
        except OSError as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_TARGET_UNAVAILABLE") from exc
        if current != raw:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_TARGET_CONFLICT")
        return
    descriptor, temporary_name = tempfile.mkstemp(prefix=".profile-aux-restore-", suffix=".tmp", dir=parent)
    temporary = Path(temporary_name)
    linked = False
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        assert_regular_owned_file(temporary)
        try:
            os.link(temporary, path)
            linked = True
        except FileExistsError:
            if path.read_bytes() != raw:
                raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_TARGET_CONFLICT")
        except OSError as exc:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_INSTALL_FAILED") from exc
    finally:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
    if linked:
        assert_regular_owned_file(path)


def _validate_installed_auxiliary(target: Path, lease: object, staged: list[tuple], target_digest: str) -> None:
    from aq_next.persistence.host_preferences import HostPreferences
    from aq_next.research.account_review_schedule import AccountReviewSchedule
    from aq_next.research.strategy_summary_schedule import StrategySummarySchedule

    validated_schedules: set[tuple[str, str]] = set()
    validated_notifications: set[str] = set()
    host_preferences_validated = False
    for relative, _source, destination, class_id in staged:
        if class_id == _AUXILIARY_CLASSES["HOST_PREFERENCES"]:
            if not host_preferences_validated:
                HostPreferences(lease).read()
                host_preferences_validated = True
        elif class_id in {
            _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"],
            _AUXILIARY_CLASSES["STRATEGY_SUMMARY_SCHEDULE"],
        }:
            _profile_digest, account_digest = _digests_from_relative(relative)
            schedule_key = (class_id, account_digest or "")
            if schedule_key in validated_schedules:
                continue
            owner_type = (
                AccountReviewSchedule
                if class_id == _AUXILIARY_CLASSES["ACCOUNT_REVIEW_SCHEDULE"]
                else StrategySummarySchedule
            )
            owner = owner_type.__new__(owner_type)
            owner._root = target
            owner._lease = lease
            owner._profile_digest = target_digest
            owner._storage_root = destination.parent
            owner._read_state(destination, account_digest)
            validated_schedules.add(schedule_key)
        else:
            _profile_digest, account_digest = _digests_from_relative(relative)
            if account_digest in validated_notifications:
                continue
            owner = _owner_notification_center(
                target, lease, target_digest, account_digest,
                storage_root=target.parent / ".aqn-account-notification-centers",
            )
            with owner._lock:
                state = owner._read_locked()
                _validate_notification_archive(owner, state)
            validated_notifications.add(account_digest)


def _remove_embedded_auxiliary(target: Path, paths: set[str]) -> None:
    expected_directories = {"profile_auxiliary"}
    for relative in paths:
        parent = PurePosixPath(relative).parent
        while parent.as_posix() != ".":
            expected_directories.add(parent.as_posix())
            parent = parent.parent
    for relative in sorted(paths, key=lambda value: (value.count("/"), value), reverse=True):
        path = target.joinpath(*PurePosixPath(relative).parts)
        if assert_regular_owned_file(path, allow_missing=True) is None:
            continue
        path.unlink()
    root = target / "profile_auxiliary"
    if not root.exists():
        return
    assert_owned_directory(root)
    for directory, subdirs, files in os.walk(root, topdown=False):
        current = Path(directory)
        current_relative = current.relative_to(target).as_posix()
        if current_relative not in expected_directories:
            raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_UNKNOWN_DIRECTORY")
        assert_owned_directory(current)
        for filename in files:
            file_path = current / filename
            relative = file_path.relative_to(target).as_posix()
            if relative not in paths:
                raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_UNKNOWN_FILE")
            assert_regular_owned_file(file_path, allow_missing=False)
            file_path.unlink()
        try:
            current.rmdir()
        except OSError as exc:
            raise ProfileAuxiliaryBackupError(
                "PROFILE_RESTORE_AUXILIARY_CLEANUP_INCOMPLETE",
            ) from exc
    if root.exists():
        raise ProfileAuxiliaryBackupError("PROFILE_RESTORE_AUXILIARY_CLEANUP_INCOMPLETE")


__all__ = [
    "AuxiliarySource", "OPTIONAL_SQLITE_OBJECTS", "ProfileAuxiliaryBackupError",
    "TRANSFER_BINDING_ARCHIVE_PATH",
    "RESTORE_COMPLETION_ARCHIVE_PATH",
    "RESTORE_ATTEMPTS_ARCHIVE_PATH",
    "account_catalog_entry_from_bundle",
    "auxiliary_bundle_paths", "classify_bundle_relative", "collect_profile_auxiliary_sources",
    "optional_sqlite_class", "restore_profile_auxiliary_payloads",
    "validate_auxiliary_bundle_closure", "validate_auxiliary_json", "validate_optional_sqlite",
]
