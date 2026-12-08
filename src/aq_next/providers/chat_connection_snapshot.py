"""Last explicit connection checks for the chat picker. Never used for admission."""
from __future__ import annotations

from datetime import datetime, timezone
from hashlib import sha256
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from threading import RLock

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.providers.model_fallback_discovery import DISCOVERY_CACHE_TTL_SECONDS, DISCOVERY_FAILURE_CACHE_TTL_SECONDS
from aq_next.providers.openai_compatible import ConnectionStatus, provider_connection_identity
from aq_next.providers.secret_store import _crypt
from aq_next.runtime_paths import user_data_dir

_LOCK = RLock()
_MAX_ROWS = 32
_MAX_DIRECTORY_CONNECTIONS = 8
_MAX_DIRECTORY_BYTES = 2 * 1024 * 1024
_DETAIL_FIELDS = (
    "loaded_context_tokens", "training_context_tokens", "maximum_context_tokens", "context_window", "input_token_limit",
    "context_source", "supported_reasoning_efforts", "reasoning_effort_source", "reasoning_control",
)


def remember_directory_rows(store, config, api_key, details, started_at):
    """Keep the listed rows bound to the exact origin and credential used."""
    key = _directory_key(config, api_key)
    started = started_at.isoformat()
    entry = {"started_at": started, "checked_at": datetime.now(timezone.utc).isoformat(), "models": {
        row["id"]: _safe_detail(row) for row in details
        if isinstance(row.get("id"), str) and 0 < len(row["id"]) <= 512
    }}
    try:
        with _LOCK:
            records = _directory_checks(store)
            if records.get(key, {}).get("started_at", "") > started:
                return
            records[key] = entry
            ordered = sorted(records.items(), key=lambda item: item[1]["started_at"])[-_MAX_DIRECTORY_CONNECTIONS:]
            while ordered:
                raw = _encoded(dict(ordered))
                if len(raw) <= _MAX_DIRECTORY_BYTES:
                    _write(_path(store).with_suffix(".directory.bin"), raw)
                    return
                ordered.pop(0)
    except (OSError, ValueError):
        return


def _directory_key(config, api_key):
    identity = [provider_connection_identity(config), api_key]
    return sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()


def _directory_checks(store):
    try:
        rows = _read_rows(_path(store).with_suffix(".directory.bin"), _MAX_DIRECTORY_BYTES)
        if len(rows) > _MAX_DIRECTORY_CONNECTIONS:
            return {}
        for row in rows.values():
            if not _timed_row(row) or not isinstance(row.get("models"), dict):
                return {}
        return rows
    except (OSError, ValueError):
        return {}


def directory_check(store, config, api_key):
    return _directory_checks(store).get(_directory_key(config, api_key), {})


def model_capability_entry(model, last_check, directory):
    """Use the latest model evidence while aging out the running context."""
    detail = directory.get("models", {}).get(model)
    started_at = directory.get("started_at", "")
    if isinstance(detail, dict) and (not last_check or started_at > last_check["started_at"]):
        checked_at = directory["checked_at"]
    elif last_check and last_check["status"] in _CONNECTED_STATUSES:
        detail, checked_at = last_check["detail"], last_check["checked_at"]
    else:
        return None, None
    age = (datetime.now(timezone.utc) - datetime.fromisoformat(checked_at)).total_seconds()
    if age < 0:
        return None, None
    freshness = "RECENT" if age <= DISCOVERY_CACHE_TTL_SECONDS else "STALE"
    result = {"id": model, **detail}
    if freshness == "STALE":
        result.pop("loaded_context_tokens", None)
    return result, {"capability_checked_at": checked_at, "capability_freshness": freshness}


def check_key(service_id, config, api_key, model):
    identity = [service_id, provider_connection_identity(config), config.timeout, config.max_retries, model, api_key]
    return sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()


def _path(store):
    root = Path(store.root).resolve(strict=True)
    stat = root.stat()
    profile = sha256(os.fsencode(os.path.normcase(str(root))) + str((stat.st_dev, stat.st_ino)).encode()).hexdigest()
    return user_data_dir().absolute() / "diagnostics" / f"chat-connections-{profile}.bin"


_CONNECTED_STATUSES = {ConnectionStatus.CONNECTED, ConnectionStatus.CONNECTED_NO_MODEL_DIRECTORY}


def _safe_detail(detail):
    return {key: detail[key] for key in _DETAIL_FIELDS if key in detail}


def _read_rows(path, byte_limit):
    assert_owned_directory(path.parent, allow_missing=True)
    info = assert_regular_owned_file(path, allow_missing=True)
    if info is None or info.st_size > byte_limit:
        return {}
    rows = json.loads(_crypt(path.read_bytes(), decrypt=True))
    return rows if isinstance(rows, dict) else {}


def _timed_row(row):
    return isinstance(row, dict) and all(
        isinstance(row.get(name), str) and datetime.fromisoformat(row[name]).utcoffset() is not None
        for name in ("checked_at", "started_at")
    )


def recent_checks(store):
    try:
        rows = _read_rows(_path(store), 131072)
        if len(rows) > _MAX_ROWS:
            return {}
        for row in rows.values():
            if not _timed_row(row) or not isinstance(row.get("detail"), dict):
                return {}
            ConnectionStatus(row.get("status"))
        return rows
    except (OSError, ValueError):
        return {}


def _encoded(rows):
    return _crypt(json.dumps(rows, separators=(",", ":")).encode(), decrypt=False)


def _write(path, raw):
    assert_owned_directory(path.parent, allow_missing=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    assert_owned_directory(path.parent)
    assert_regular_owned_file(path, allow_missing=True)
    temp = NamedTemporaryFile(dir=path.parent, delete=False)
    try:
        with temp:
            temp.write(raw)
        os.replace(temp.name, path)
    finally:
        Path(temp.name).unlink(missing_ok=True)


def record_check(store, key, status, detail, started_at):
    """Publish the completed check atomically, preserving newer concurrent checks."""
    checked_at = datetime.now(timezone.utc).isoformat()
    row = {"status": status.value, "checked_at": checked_at, "started_at": started_at,
           "detail": _safe_detail(detail)}
    try:
        with _LOCK:
            path = _path(store)
            rows = recent_checks(store)
            if rows.get(key, {}).get("started_at", "") > started_at:
                return
            rows[key] = row
            rows = dict(sorted(rows.items(), key=lambda item: item[1]["checked_at"])[-_MAX_ROWS:])
            _write(path, _encoded(rows))
    except (OSError, ValueError):
        # A display cache failure must not change the original probe result.
        return


def project_check(row):
    unknown = {"connection_status": "UNVERIFIED", "connection_checked_at": None, "connection_freshness": "UNVERIFIED"}
    if not row:
        return unknown
    status = ConnectionStatus(row["status"])
    checked_at = datetime.fromisoformat(row["checked_at"])
    age = (datetime.now(timezone.utc) - checked_at).total_seconds()
    ttl = (DISCOVERY_CACHE_TTL_SECONDS if status in _CONNECTED_STATUSES
           else DISCOVERY_FAILURE_CACHE_TTL_SECONDS)
    return {"connection_status": status.value, "connection_checked_at": row["checked_at"],
            "connection_freshness": "RECENT" if 0 <= age <= ttl else "STALE"}
