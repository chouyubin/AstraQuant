"""Daily and pre-upgrade scheduling for the original profile backup owner.

The schedule is a small caller of ProfileBackupHttpService.  It does not
create a second snapshot, ledger, zip, restore authority, or worker thread.
The owning background host calls tick() from its maintenance loop.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import threading
import uuid
from typing import Any, Callable

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import ProfileLease


_STATE_SCHEMA = "AQN-PROFILE-BACKUP-SCHEDULE/1"
_STATE_KEYS = frozenset({
    "schema",
    "profile_binding",
    "status",
    "operation",
    "last_attempt_day",
    "last_attempt_at",
    "next_attempt_at",
    "retry_count",
    "pending_command_key",
    "error_code",
    "bundle_ref",
    "capture_succeeded",
    "last_success_day",
    "last_success_at",
    "last_success_bundle_ref",
})
_STATUS_VALUES = frozenset({"queued", "busy", "succeeded", "failed"})
_OPERATION_VALUES = frozenset({"daily", "upgrade"})
_CODE_RE = re.compile(r"[A-Z0-9_]{1,96}\Z")
_BUNDLE_REF_RE = re.compile(
    r"profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-"
    r"[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z"
)
_SHA256_RE = re.compile(r"[0-9a-f]{64}\Z")
_COMMAND_RE = re.compile(r"[A-Za-z0-9_.:-]{1,256}\Z")
_TEMPORARY_NAME_ATTEMPTS = 32
_BUSY_CODES = frozenset({
    "PAPER_CLOSE_ADMISSION_LATCHED",
    "PAPER_BOOTSTRAP_CLOSE_ADMISSION_LATCHED",
    "PROFILE_SNAPSHOT_BUSY",
    "PROFILE_LEASE_CLOSE_BUSY",
})


class ProfileBackupScheduleError(RuntimeError):
    """A profile-bound schedule cannot safely read or persist its state."""


def _create_exclusive_temporary(directory: Path, *, prefix: str, suffix: str) -> tuple[int, str]:
    """Create one new temporary file in ``directory`` with a bounded attempt count.

    ``tempfile.mkstemp`` treats PermissionError as a name collision whenever the
    target directory exists (CPython ``tempfile._mkstemp_inner``), so it spins
    through its full random-name space when the directory is present but not
    writable by the current token -- e.g. an account directory first created by
    an elevated process.  That turns a plain EACCES into an unbounded CPU loop
    while the caller already holds a lock.  Enumerate at most
    ``_TEMPORARY_NAME_ATTEMPTS`` names and let the real OS error surface.
    """
    for _ in range(_TEMPORARY_NAME_ATTEMPTS):
        candidate = directory / f"{prefix}{uuid.uuid4().hex}{suffix}"
        try:
            descriptor = os.open(
                candidate,
                os.O_CREAT | os.O_EXCL | os.O_WRONLY | getattr(os, "O_BINARY", 0),
                0o600,
            )
        except FileExistsError:
            continue
        return descriptor, str(candidate)
    raise FileExistsError("no usable temporary file name")


def _utc_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _parse_datetime(value: object) -> datetime | None:
    if value is None:
        return None
    if type(value) is not str:
        raise ValueError("invalid schedule timestamp")
    parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("schedule timestamp must include a timezone")
    return parsed.astimezone(timezone.utc)


def _no_duplicate_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate schedule state key")
        value[key] = item
    return value


def _default_state(binding: str) -> dict[str, Any]:
    return {
        "schema": _STATE_SCHEMA,
        "profile_binding": binding,
        "status": "queued",
        "operation": None,
        "last_attempt_day": None,
        "last_attempt_at": None,
        "next_attempt_at": None,
        "retry_count": 0,
        "pending_command_key": None,
        "error_code": None,
        "bundle_ref": None,
        "capture_succeeded": False,
        "last_success_day": None,
        "last_success_at": None,
        "last_success_bundle_ref": None,
    }


def _valid_day(value: object) -> bool:
    if value is None:
        return True
    if type(value) is not str or re.fullmatch(r"\d{4}-\d{2}-\d{2}", value) is None:
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _valid_bundle_ref(value: object) -> bool:
    return type(value) is str and _BUNDLE_REF_RE.fullmatch(value) is not None


class ProfileBackupSchedule:
    """Drive daily idle captures and explicit pre-upgrade backup preparation.

    Calls are synchronous.  The background-host owner should call tick() from
    its maintenance worker, not a request or UI thread.  close() only prevents
    future schedule calls; it never closes the application's lease or service.
    """

    def __init__(
        self,
        backup_service: object,
        *,
        clock: Callable[[], datetime] | None = None,
        retry_base_seconds: float = 30.0,
        retry_max_seconds: float = 900.0,
    ) -> None:
        application = getattr(backup_service, "application", None)
        lease = getattr(application, "_profile_lease", None)
        if type(lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        if getattr(backup_service, "application", None) is not application:
            raise ValueError("PROFILE_BACKUP_SERVICE_BINDING_INVALID")
        if not callable(getattr(backup_service, "capture_for_schedule", None)):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_CAPTURE_UNAVAILABLE")
        if not callable(getattr(backup_service, "schedule_state_location", None)):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE")
        lease.assert_owner()
        try:
            app_profile = Path(application.profile_dir).expanduser().absolute().resolve(strict=True)
            lease_profile = Path(lease.profile_root).expanduser().absolute().resolve(strict=True)
        except (AttributeError, OSError, RuntimeError) as exc:
            raise ValueError("PROFILE_BACKUP_PROFILE_LEASE_MISMATCH") from exc
        if app_profile != lease_profile:
            raise ValueError("PROFILE_BACKUP_PROFILE_LEASE_MISMATCH")

        if isinstance(retry_base_seconds, bool) or not isinstance(retry_base_seconds, (int, float)):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_RETRY_INVALID")
        if isinstance(retry_max_seconds, bool) or not isinstance(retry_max_seconds, (int, float)):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_RETRY_INVALID")
        if (not math.isfinite(retry_base_seconds) or not math.isfinite(retry_max_seconds)
                or retry_base_seconds <= 0 or retry_max_seconds < retry_base_seconds
                or retry_max_seconds > 86_400):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_RETRY_INVALID")

        self._service = backup_service
        self._lease = lease
        self._clock = clock or (lambda: datetime.now().astimezone())
        self._retry_base_seconds = float(retry_base_seconds)
        self._retry_max_seconds = float(retry_max_seconds)
        self._lock = threading.RLock()
        self._in_progress = False
        self._closed = False
        try:
            location = backup_service.schedule_state_location(create_parent=False)
            self._state_path = Path(location[0]).expanduser().absolute()
            self._binding = location[1]
            expected_binding = hashlib.sha256(
                os.fsencode(os.path.normcase(str(lease_profile)))
            ).hexdigest()
            if (type(self._binding) is not str or self._binding != expected_binding
                    or self._state_path.name != f"{self._binding}.json"):
                raise ValueError("PROFILE_BACKUP_SCHEDULE_BINDING_INVALID")
            self._state_invalid = False
            self._state = self._load_state()
        except ProfileBackupScheduleError:
            raise
        except Exception as exc:
            raise ProfileBackupScheduleError("PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE") from exc

    def _now(self, value: datetime | None = None) -> datetime:
        current = self._clock() if value is None else value
        if not isinstance(current, datetime):
            raise ValueError("PROFILE_BACKUP_SCHEDULE_CLOCK_INVALID")
        if current.tzinfo is None or current.utcoffset() is None:
            current = current.astimezone()
        return current

    def _load_state(self) -> dict[str, Any]:
        try:
            assert_owned_directory(self._state_path.parent, allow_missing=True)
            info = assert_regular_owned_file(self._state_path, allow_missing=True)
            if info is None:
                return _default_state(self._binding)
            raw = self._state_path.read_bytes()
            if len(raw) > 16_384:
                raise ValueError("schedule state is too large")
            value = json.loads(raw.decode("utf-8"), object_pairs_hook=_no_duplicate_pairs)
            if type(value) is not dict or set(value) != _STATE_KEYS:
                raise ValueError("schedule state shape is invalid")
            if value["schema"] != _STATE_SCHEMA or value["profile_binding"] != self._binding:
                raise ValueError("schedule state binding is invalid")
            if value["status"] not in _STATUS_VALUES:
                raise ValueError("schedule state status is invalid")
            if value["operation"] is not None and value["operation"] not in _OPERATION_VALUES:
                raise ValueError("schedule operation is invalid")
            if (type(value["retry_count"]) is not int or value["retry_count"] < 0
                    or value["retry_count"] > 1_000_000):
                raise ValueError("schedule retry count is invalid")
            if type(value["capture_succeeded"]) is not bool:
                raise ValueError("schedule capture flag is invalid")
            if value["pending_command_key"] is not None and (
                    type(value["pending_command_key"]) is not str
                    or _COMMAND_RE.fullmatch(value["pending_command_key"]) is None):
                raise ValueError("schedule command key is invalid")
            for name in ("last_attempt_day", "last_success_day"):
                if not _valid_day(value[name]):
                    raise ValueError("schedule day is invalid")
            for name in ("last_attempt_at", "next_attempt_at", "last_success_at"):
                _parse_datetime(value[name])
            if value["error_code"] is not None and (
                    type(value["error_code"]) is not str
                    or _CODE_RE.fullmatch(value["error_code"]) is None):
                raise ValueError("schedule error code is invalid")
            for name in ("bundle_ref", "last_success_bundle_ref"):
                if value[name] is not None and not _valid_bundle_ref(value[name]):
                    raise ValueError("schedule bundle reference is invalid")
            has_success = value["last_success_day"] is not None
            if has_success != (
                    value["last_success_at"] is not None
                    and value["last_success_bundle_ref"] is not None):
                raise ValueError("schedule success receipt is incomplete")
            if value["status"] == "succeeded" and (
                    value["capture_succeeded"] is not True
                    or value["bundle_ref"] != value["last_success_bundle_ref"]):
                raise ValueError("schedule success state is incomplete")
            return value
        except (OSError, PathGuardError, UnicodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
            self._state_invalid = True
            state = _default_state(self._binding)
            state.update(status="failed", error_code="PROFILE_BACKUP_SCHEDULE_STATE_INVALID")
            return state

    def _state_location(self, *, create_parent: bool) -> Path:
        location = self._service.schedule_state_location(create_parent=create_parent)
        path = Path(location[0]).expanduser().absolute()
        if location[1] != self._binding or path != self._state_path:
            raise ProfileBackupScheduleError("PROFILE_BACKUP_SCHEDULE_BINDING_INVALID")
        return path

    def _persist_locked(self) -> None:
        try:
            path = self._state_location(create_parent=True)
            assert_owned_directory(path.parent)
            assert_regular_owned_file(path, allow_missing=True)
            encoded = json.dumps(
                self._state,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode("utf-8")
            descriptor, temporary_name = _create_exclusive_temporary(
                path.parent,
                prefix=".profile-backup-schedule-",
                suffix=".tmp",
            )
            try:
                with os.fdopen(descriptor, "wb") as stream:
                    stream.write(encoded)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.chmod(temporary_name, 0o600)
                assert_regular_owned_file(temporary_name)
                os.replace(temporary_name, path)
                assert_regular_owned_file(path)
            finally:
                try:
                    os.unlink(temporary_name)
                except FileNotFoundError:
                    pass
        except Exception as exc:
            raise ProfileBackupScheduleError("PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE") from exc

    def _dto_locked(self) -> dict[str, Any]:
        return {
            "schema": _STATE_SCHEMA,
            "status": self._state["status"],
            "operation": self._state["operation"],
            "bundle_ref": self._state["bundle_ref"],
            "last_success_bundle_ref": self._state["last_success_bundle_ref"],
            "last_success_at": self._state["last_success_at"],
            "last_success_day": self._state["last_success_day"],
            "last_attempt_at": self._state["last_attempt_at"],
            "next_attempt_at": self._state["next_attempt_at"],
            "retry_count": self._state["retry_count"],
            "error_code": self._state["error_code"],
            "capture_succeeded": self._state["capture_succeeded"],
            "closed": self._closed,
        }

    def status(self) -> dict[str, Any]:
        with self._lock:
            return self._dto_locked()

    def tick(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Attempt one due daily backup; busy/failure uses persisted backoff."""
        return self._run("daily", self._now(now))

    def prepare_upgrade(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Run the original backup path and allow an upgrade only after success."""
        return self._run("upgrade", self._now(now))

    def _run(self, requested_operation: str, now: datetime) -> dict[str, Any]:
        now_utc = now.astimezone(timezone.utc)
        today = now.date().isoformat()
        with self._lock:
            if self._closed or self._state_invalid:
                result = self._dto_locked()
                if requested_operation == "upgrade":
                    result["can_continue"] = False
                return result
            if self._in_progress:
                result = self._dto_locked()
                result["status"] = "busy"
                if requested_operation == "upgrade":
                    result["can_continue"] = False
                return result
            if requested_operation == "daily" and self._state["last_success_day"] == today:
                return {
                    **self._dto_locked(),
                    "status": "succeeded",
                    "operation": "daily",
                    "bundle_ref": self._state["last_success_bundle_ref"],
                    "capture_succeeded": True,
                    "skipped": "DAILY_BACKUP_ALREADY_SUCCEEDED",
                }
            retry_at = _parse_datetime(self._state["next_attempt_at"])
            if retry_at is not None and now_utc < retry_at:
                result = self._dto_locked()
                if requested_operation == "upgrade":
                    result["can_continue"] = False
                return result

            resume = (
                self._state["status"] in {"busy", "failed"}
                and self._state["pending_command_key"] is not None
                and self._state["operation"] in _OPERATION_VALUES
            )
            operation = self._state["operation"] if resume else requested_operation
            command_key = (
                self._state["pending_command_key"]
                if resume else f"profile-backup-schedule-{uuid.uuid4().hex}"
            )
            if self._state["last_attempt_day"] != today:
                self._state["retry_count"] = 0
            self._state.update(
                status="busy",
                operation=operation,
                last_attempt_day=today,
                last_attempt_at=_utc_text(now),
                next_attempt_at=None,
                pending_command_key=command_key,
                error_code=None,
                bundle_ref=None,
                capture_succeeded=False,
            )
            self._in_progress = True
            try:
                self._persist_locked()
            except ProfileBackupScheduleError:
                self._in_progress = False
                self._state.update(
                    status="failed",
                    error_code="PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE",
                    capture_succeeded=False,
                    pending_command_key=None,
                )
                result = self._dto_locked()
                if requested_operation == "upgrade":
                    result["can_continue"] = False
                return result

        response_status: int | None = None
        response: object = None
        exception_code: str | None = None
        try:
            response_status, response = self._service.capture_for_schedule(
                {"command_key": command_key}
            )
            if type(response_status) is not int or type(response) is not dict:
                exception_code = "PROFILE_BACKUP_CAPTURE_RESPONSE_INVALID"
        except Exception as exc:
            raw_code = getattr(exc, "code", None)
            exception_code = raw_code if type(raw_code) is str and _CODE_RE.fullmatch(raw_code) else "PROFILE_BACKUP_CAPTURE_FAILED"
            response_status = getattr(exc, "status", None)

        complete = self._complete_response(response_status, response)
        response_code = exception_code or self._response_error_code(response)
        busy = self._is_busy(response, response_code)

        with self._lock:
            self._in_progress = False
            if complete:
                bundle_ref = response["bundle_ref"]
                self._state.update(
                    status="succeeded",
                    operation=operation,
                    last_attempt_at=_utc_text(now),
                    next_attempt_at=None,
                    retry_count=0,
                    pending_command_key=None,
                    error_code=None,
                    bundle_ref=bundle_ref,
                    capture_succeeded=True,
                    last_success_day=today,
                    last_success_at=_utc_text(now),
                    last_success_bundle_ref=bundle_ref,
                )
            elif busy:
                self._state["retry_count"] = min(self._state["retry_count"] + 1, 1_000_000)
                delay = min(
                    self._retry_base_seconds * (2 ** min(self._state["retry_count"] - 1, 30)),
                    self._retry_max_seconds,
                )
                self._state.update(
                    status="busy",
                    operation=operation,
                    next_attempt_at=_utc_text(now + timedelta(seconds=delay)),
                    error_code=response_code or "PROFILE_SNAPSHOT_BUSY",
                    bundle_ref=None,
                    capture_succeeded=False,
                )
            else:
                self._state["retry_count"] = min(self._state["retry_count"] + 1, 1_000_000)
                delay = min(
                    self._retry_base_seconds * (2 ** min(self._state["retry_count"] - 1, 30)),
                    self._retry_max_seconds,
                )
                returned_ref = response.get("bundle_ref") if type(response) is dict else None
                self._state.update(
                    status="failed",
                    operation=operation,
                    next_attempt_at=_utc_text(now + timedelta(seconds=delay)),
                    pending_command_key=None,
                    error_code=response_code or "PROFILE_BACKUP_CAPTURE_INCOMPLETE",
                    bundle_ref=returned_ref if _valid_bundle_ref(returned_ref) else None,
                    capture_succeeded=False,
                )

            try:
                self._persist_locked()
            except ProfileBackupScheduleError:
                if complete:
                    self._state["last_success_day"] = today
                    self._state["last_success_at"] = _utc_text(now)
                    self._state["last_success_bundle_ref"] = response["bundle_ref"]
                    self._state["bundle_ref"] = response["bundle_ref"]
                    self._state["capture_succeeded"] = True
                self._state.update(
                    status="failed",
                    error_code="PROFILE_BACKUP_SCHEDULE_STATE_UNAVAILABLE",
                    pending_command_key=None,
                )
            result = self._dto_locked()
            if requested_operation == "upgrade":
                result["can_continue"] = (
                    result.get("status") == "succeeded"
                    and not self._closed
                    and result.get("capture_succeeded") is True
                    and _valid_bundle_ref(result.get("bundle_ref"))
                    and result.get("error_code") is None
                )
            return result

    @staticmethod
    def _complete_response(status: object, response: object) -> bool:
        if type(status) is not int or status != 200 or type(response) is not dict:
            return False
        return (
            response.get("status") == "COMPLETE"
            and response.get("receipt_scope") != "HISTORICAL_COMMAND_REPLAY"
            and response.get("current_eligibility") != "NOT_ESTABLISHED"
            and _valid_bundle_ref(response.get("bundle_ref"))
            and type(response.get("manifest_sha256")) is str
            and _SHA256_RE.fullmatch(response["manifest_sha256"]) is not None
            and type(response.get("cut_ref")) is str
            and bool(response["cut_ref"])
            and type(response.get("profile_id")) is str
            and bool(response["profile_id"])
            and type(response.get("account_id")) is str
            and bool(response["account_id"])
        )

    @staticmethod
    def _response_error_code(response: object) -> str | None:
        if type(response) is not dict:
            return None
        for key in ("error_code", "code"):
            value = response.get(key)
            if type(value) is str and _CODE_RE.fullmatch(value):
                return value
        reasons = response.get("reasons")
        if type(reasons) is list:
            for value in reasons:
                if type(value) is str and _CODE_RE.fullmatch(value):
                    return value
        return None

    @staticmethod
    def _is_busy(response: object, code: str | None) -> bool:
        if type(response) is dict and response.get("status") == "BUSY":
            return True
        if code is None:
            return False
        return (
            code in _BUSY_CODES
            or code.endswith("_BUSY")
            or code.endswith("_ADMISSION_LATCHED")
            or (code.endswith("_TIMEOUT") and "SNAPSHOT" in code)
        )

    def close(self) -> None:
        """Stop future ticks without interrupting a capture or closing owners."""
        with self._lock:
            self._closed = True


__all__ = ["ProfileBackupSchedule", "ProfileBackupScheduleError"]
