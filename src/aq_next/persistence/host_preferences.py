"""Lease-bound nonfinancial preferences for the single local Paper host."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
from pathlib import Path
from threading import RLock
from typing import Any

from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
from aq_next.persistence.profile_lease import ProfileLease


_SCHEMA_V1 = "AQN-HOST-PREFERENCES/1"
_SCHEMA = "AQN-HOST-PREFERENCES/2"
_MAX_BYTES = 4096
_DEFAULT_DESIRED = {
    "keep_awake": True,
    "login_autostart": False,
    "windows_notifications": False,
}
_DEFAULT_CURSOR = {"generation": None, "event_id": 0}
_DEFAULT_NOTIFICATION_CONFIG = {"digest_interval_minutes": 15}


class HostPreferencesError(RuntimeError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


class HostPreferences:
    """Persist desired flags and the original event-stream notification cursor.

    Applied service state is deliberately owned by the running host adapter and
    is never inferred from these desired values.
    """

    STORAGE_DIRECTORY = ".aqn-host-preferences"

    def __init__(self, lease: ProfileLease):
        if type(lease) is not ProfileLease:
            raise HostPreferencesError("HOST_PREFERENCES_LEASE_REQUIRED")
        self._lease = lease
        self.root = lease.profile_root
        canonical = os.path.normcase(
            os.path.normpath(str(self.root.expanduser().resolve(strict=False)))
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()
        # Keep desktop-only state beside the profile. ProfileBackup treats
        # unknown files inside the profile tree as unverified objects.
        self._storage_root = self.root.parent / self.STORAGE_DIRECTORY
        self.path = self._storage_root / f"{digest}.json"
        self._lock = RLock()

    @staticmethod
    def _desired(value: object) -> dict[str, bool]:
        if (
            type(value) is not dict
            or set(value) != set(_DEFAULT_DESIRED)
            or any(type(value[key]) is not bool for key in _DEFAULT_DESIRED)
        ):
            raise HostPreferencesError("HOST_PREFERENCES_INVALID")
        return {key: value[key] for key in _DEFAULT_DESIRED}

    @staticmethod
    def _cursor(value: object) -> dict[str, Any]:
        if type(value) is not dict or set(value) != {"generation", "event_id"}:
            raise HostPreferencesError("HOST_PREFERENCES_INVALID")
        generation = value.get("generation")
        event_id = value.get("event_id")
        if (
            (generation is not None and (
                type(generation) is not str or not generation or len(generation) > 128
            ))
            or type(event_id) is not int or event_id < 0
        ):
            raise HostPreferencesError("HOST_PREFERENCES_INVALID")
        return {"generation": generation, "event_id": event_id}

    @staticmethod
    def _notification_config(value: object) -> dict[str, int]:
        if (
            type(value) is not dict
            or set(value) != {"digest_interval_minutes"}
            or type(value.get("digest_interval_minutes")) is not int
            or not 1 <= value["digest_interval_minutes"] <= 1440
        ):
            raise HostPreferencesError("HOST_PREFERENCES_NOTIFICATION_CONFIG_INVALID")
        return {"digest_interval_minutes": value["digest_interval_minutes"]}

    def _check_path(self):
        assert_owned_directory(self.root)
        assert_owned_directory(self._storage_root, allow_missing=True)
        return assert_regular_owned_file(self.path, allow_missing=True)

    def _atomic_write(self, raw: bytes) -> None:
        self._check_path()
        self._storage_root.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(self._storage_root)
        descriptor, temporary_name = tempfile.mkstemp(
            prefix=f".{self.path.name}.", suffix=".tmp", dir=self._storage_root,
        )
        temporary = Path(temporary_name)
        try:
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(raw)
                stream.flush()
                os.fsync(stream.fileno())
            assert_regular_owned_file(temporary)
            self._check_path()
            os.replace(temporary, self.path)
            self._check_path()
        finally:
            try:
                temporary.unlink(missing_ok=True)
            except OSError:
                pass

    def _read_locked(self) -> tuple[dict[str, Any], bool]:
        file = self._check_path()
        if file is None:
            return {
                "desired": dict(_DEFAULT_DESIRED),
                "notification_cursor": dict(_DEFAULT_CURSOR),
                "notification_config": dict(_DEFAULT_NOTIFICATION_CONFIG),
            }, False
        try:
            if file.st_size > _MAX_BYTES:
                raise ValueError("host preferences too large")
            with self.path.open("rb") as stream:
                raw = stream.read(_MAX_BYTES + 1)
            if len(raw) > _MAX_BYTES:
                raise ValueError("host preferences too large")
            value = json.loads(raw)
            if type(value) is not dict:
                raise ValueError("host preferences invalid")
            schema = value.get("schema")
            if schema == _SCHEMA_V1:
                if set(value) != {"schema", "desired", "notification_cursor"}:
                    raise ValueError("host preferences invalid")
                notification_config = dict(_DEFAULT_NOTIFICATION_CONFIG)
            elif schema == _SCHEMA:
                if set(value) != {
                    "schema", "desired", "notification_cursor", "notification_config",
                }:
                    raise ValueError("host preferences invalid")
                notification_config = self._notification_config(value["notification_config"])
            else:
                raise ValueError("host preferences invalid")
            return {
                "desired": self._desired(value["desired"]),
                "notification_cursor": self._cursor(value["notification_cursor"]),
                "notification_config": notification_config,
            }, True
        except (ValueError, UnicodeDecodeError, TypeError) as exc:
            raise HostPreferencesError("HOST_PREFERENCES_INVALID") from exc

    def _write_locked(self, value: dict[str, Any]) -> None:
        document = {
            "schema": _SCHEMA,
            "desired": self._desired(value.get("desired")),
            "notification_cursor": self._cursor(value.get("notification_cursor")),
            "notification_config": self._notification_config(
                value.get("notification_config", _DEFAULT_NOTIFICATION_CONFIG),
            ),
        }
        raw = json.dumps(
            document, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        if len(raw) > _MAX_BYTES:
            raise HostPreferencesError("HOST_PREFERENCES_INVALID")
        self._atomic_write(raw)

    def read(self) -> dict[str, Any]:
        with self._lock, self._lease.operation():
            value, persisted = self._read_locked()
            return {
                "desired": dict(value["desired"]),
                "notification_cursor": dict(value["notification_cursor"]),
                "persisted": persisted,
            }

    def save(self, payload: object) -> dict[str, Any]:
        desired = self._desired(payload)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            current, _persisted = self._read_locked()
            updated = {
                "desired": desired,
                "notification_cursor": current["notification_cursor"],
                "notification_config": current["notification_config"],
            }
            self._write_locked(updated)
        return {
            "desired": dict(desired),
            "notification_cursor": dict(updated["notification_cursor"]),
            "persisted": True,
        }

    def advance_notification_cursor(self, *, generation: str, event_id: int) -> dict[str, Any]:
        cursor = self._cursor({"generation": generation, "event_id": event_id})
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            current, _persisted = self._read_locked()
            previous = current["notification_cursor"]
            if (
                previous["generation"] == generation
                and event_id < previous["event_id"]
            ):
                raise HostPreferencesError("HOST_PREFERENCES_CURSOR_REGRESSION")
            current["notification_cursor"] = cursor
            self._write_locked(current)
        return dict(cursor)

    def read_notification_config(self) -> dict[str, Any]:
        with self._lock, self._lease.operation():
            value, persisted = self._read_locked()
            return {
                **value["notification_config"],
                "persisted": persisted,
            }

    def save_notification_config(self, payload: object) -> dict[str, Any]:
        config = self._notification_config(payload)
        with self._lock, self._lease.operation(), self._lease.commit_operation():
            current, _persisted = self._read_locked()
            current["notification_config"] = config
            self._write_locked(current)
        return {**config, "persisted": True}


__all__ = ["HostPreferences", "HostPreferencesError"]
