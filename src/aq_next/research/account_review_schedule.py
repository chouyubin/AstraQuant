"""Lease-bound daily account review scheduling for the original Paper host."""

from __future__ import annotations

from datetime import date, datetime, time as day_time, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile
import threading
import time
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.persistence.path_guard import (
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease


_SCHEMA = "AQN-ACCOUNT-REVIEW-SCHEDULE/1"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DAILY_TIME = day_time(16, 0)
_STORAGE_DIRECTORY = ".aqn-account-review-schedules"
_MAX_STATE_BYTES = 16_384
_MAX_ATTEMPTS = 4
_RETRY_DELAYS = (60, 300, 900)
# Fixed observation window: D 16:30, D 20:00, D+1 10:00, ending D+1 16:00.
# Initial work, observations and retries share the original four-attempt cap.
_REFRESH_OFFSETS = (timedelta(minutes=30), timedelta(hours=4), timedelta(hours=18))
_HISTORY_PAGES = 5
_HISTORY_PAGE_SIZE = 100
_SAFE_CODE = re.compile(r"^[A-Z0-9_]{1,120}$")
_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_STORE_LOCKS_GUARD = threading.Lock()
_STORE_LOCKS: dict[str, threading.RLock] = {}
_INFLIGHT_GUARD = threading.Lock()
_INFLIGHT: set[tuple[str, str]] = set()


class AccountReviewScheduleError(RuntimeError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _safe_code(exc: Exception, fallback: str) -> str:
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_CODE.fullmatch(code):
        return code
    return fallback


def _valid_date(value: object) -> bool:
    if type(value) is not str or not _DATE_PATTERN.fullmatch(value):
        return False
    try:
        return date.fromisoformat(value).isoformat() == value
    except ValueError:
        return False


def _parse_aware(value: object) -> datetime | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(_SHANGHAI)


def _state_lock(path: Path) -> threading.RLock:
    key = os.path.normcase(os.path.normpath(str(path)))
    with _STORE_LOCKS_GUARD:
        return _STORE_LOCKS.setdefault(key, threading.RLock())


def _identity_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _is_model_busy_retry_report(report: object) -> bool:
    if not isinstance(report, Mapping):
        return False
    sections = report.get("sections")
    judgment = (
        sections.get("judgment_and_deviations")
        if isinstance(sections, Mapping) else None
    )
    return (
        isinstance(judgment, Mapping)
        and judgment.get("status") == "BLOCKED"
        and judgment.get("reason") == "MODEL_BUSY_RETRY"
    )


class AccountReviewSchedule:
    """Schedule one account's daily review without owning financial state.

    ``execute_workbench`` is the existing BootstrapWorkbench.execute method.
    It is called only from one daemon worker after the host's scheduler tick
    decides that one closed date is due.

    Successful dates have three fixed observation points, not continuous late
    fact coverage. Arrivals after the last check or the next 16:00 rollover are
    not automatically incorporated into that date's report.
    """

    def __init__(
        self,
        profile_root: str | Path,
        profile_lease: ProfileLease,
        *,
        account_setup: Callable[[], Mapping[str, Any]],
        execute_workbench: Callable[[str, Mapping[str, Any]], Mapping[str, Any]],
        clock: Callable[[], datetime] | None = None,
        trading_days: Callable[[str], tuple[str, ...]] | None = None,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_LEASE_REQUIRED")
        if not callable(account_setup) or not callable(execute_workbench):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_BINDING_INVALID")
        try:
            profile_lease.assert_owner()
            root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            lease_root = profile_lease.profile_root.expanduser().absolute().resolve(strict=True)
        except (OSError, ValueError, RuntimeError) as exc:
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_BINDING_INVALID") from exc
        if root != lease_root:
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_BINDING_INVALID")

        self._root = root
        self._lease = profile_lease
        self._account_setup = account_setup
        self._execute_workbench = execute_workbench
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._read_trading_days = trading_days
        self._trading_days: tuple[str, ...] | None = None
        canonical = os.path.normcase(os.path.normpath(str(root)))
        self._profile_digest = _identity_digest(canonical)
        self._storage_root = root.parent / _STORAGE_DIRECTORY
        self._lock = threading.RLock()
        self._closed = False
        self._account_id: str | None = None
        self._account_key: tuple[str, str] | None = None
        self._path: Path | None = None
        self._persisted = self._empty_state()
        self._in_flight = False
        self._worker: threading.Thread | None = None
        self._next_account_check = 0.0
        self._last_error: str | None = None
        self._state = "STARTING"
        self._next_due: str | None = None
        self._last_attempt_date: str | None = None
        self._last_attempt_at: str | None = None

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {
            "enabled": True,
            "last_success": None,
            "attempt_date": None,
            "attempt_count": 0,
            "retry_after": None,
            "last_error": None,
            "observation_date": None,
            "observation_attempts": 0,
            "refresh_slot": 0,
        }

    def status(self) -> dict[str, Any]:
        with self._lock:
            last_success = self._persisted.get("last_success")
            return {
                "enabled": bool(self._persisted.get("enabled", True)),
                "state": "CLOSED" if self._closed else self._state,
                "timezone": "Asia/Shanghai",
                "daily_time": "16:00",
                "next_due": self._next_due,
                "last_success": None if last_success is None else dict(last_success),
                "last_error": self._last_error or self._persisted.get("last_error"),
                "last_attempt_date": self._last_attempt_date,
                "last_attempt_at": self._last_attempt_at,
                "attempt_count": int(self._persisted.get("attempt_count", 0)),
                "in_flight": self._in_flight,
            }

    def tick(self) -> None:
        """Check the bound account and launch at most one due review worker."""
        with self._lock:
            if self._closed:
                return
        try:
            local_now = self._now()
        except AccountReviewScheduleError as exc:
            with self._lock:
                if not self._closed:
                    self._state = "ERROR"
                    self._last_error = exc.code
            return

        with self._lock:
            if self._closed:
                return
            if self._account_id is None and time.monotonic() < self._next_account_check:
                return

        if self._account_id is None:
            try:
                setup = self._account_setup()
            except Exception as exc:
                self._set_binding_error(_safe_code(exc, "ACCOUNT_SETUP_UNAVAILABLE"), local_now)
                return
            if (
                not isinstance(setup, Mapping)
                or setup.get("status") != "INITIALIZED"
                or not isinstance(setup.get("account"), Mapping)
            ):
                self._set_uninitialized(local_now)
                return
            account_id = setup["account"].get("account_id")
            if type(account_id) is not str or not account_id.strip() or len(account_id) > 200:
                self._set_binding_error("ACCOUNT_IDENTITY_UNAVAILABLE", local_now)
                return
            try:
                self._bind_account(account_id)
            except Exception as exc:
                self._set_binding_error(_safe_code(exc, "ACCOUNT_REVIEW_SCHEDULE_STATE_UNAVAILABLE"), local_now)
                return

        target, due_at = self._latest_closed_date(local_now)
        target_text = target.isoformat()
        try:
            trading_days = self._read_trading_days(self._account_id) if self._read_trading_days else None
        except Exception as exc:
            with self._lock:
                if not self._closed and not self._in_flight:
                    self._state = "WAITING"
                    self._last_error = _safe_code(exc, "ACCOUNT_REVIEW_CALENDAR_UNAVAILABLE")
                    self._next_due = None
            return
        with self._lock:
            if self._closed or self._account_key is None:
                return
            self._trading_days = trading_days
            if trading_days is not None and target_text not in trading_days:
                if not self._in_flight:
                    self._next_due = self._next_trading_due(due_at)
                    self._state = "WAITING"
                    self._last_error = None if self._next_due else "ACCOUNT_REVIEW_CALENDAR_UNAVAILABLE"
                return
            if not self._attempt_due(local_now, target, due_at):
                return

            key = self._account_key
            with _INFLIGHT_GUARD:
                if key in _INFLIGHT:
                    self._state = "RUNNING"
                    self._next_due = (local_now + timedelta(seconds=5)).isoformat()
                    return
                _INFLIGHT.add(key)

            previous = dict(self._persisted)
            try:
                # Another schedule instance may have completed since binding.
                # Claim the original in-flight key, then re-read before reserving
                # a durable slot. No report/model work occurs under this lock.
                self._persisted = self._read_state(self._path, key[1])
                if not self._attempt_due(local_now, target, due_at):
                    self._release_inflight_locked()
                    return
                previous = dict(self._persisted)
                last_success = self._persisted.get("last_success")
                refreshing = last_success is not None and last_success["date"] == target_text
                retry_model = self._persisted.get("last_error") == "MODEL_BUSY_RETRY"
                daily_attempts = self._daily_attempts(target_text)
                if self._persisted.get("attempt_date") != target_text:
                    self._persisted["attempt_count"] = 0
                attempt_count = self._persisted["attempt_count"]
                self._persisted["attempt_date"] = target_text
                self._persisted["attempt_count"] = attempt_count + 1
                old_slot = (self._persisted["refresh_slot"]
                            if self._persisted["observation_date"] == target_text else 0)
                self._persisted["observation_date"] = target_text
                self._persisted["observation_attempts"] = daily_attempts + 1
                self._persisted["refresh_slot"] = max(old_slot, self._elapsed_refresh_slots(local_now, due_at))
                self._last_attempt_date = target_text
                self._last_attempt_at = local_now.isoformat()
                retry_seconds = _RETRY_DELAYS[min(attempt_count, len(_RETRY_DELAYS) - 1)]
                # Reserve both the attempt and restart backoff before dispatch.
                self._persisted["retry_after"] = (
                    local_now + timedelta(seconds=retry_seconds)
                ).isoformat()
                self._persisted["last_error"] = None
                self._save_state_locked()
            except Exception as exc:
                self._persisted = previous
                with _INFLIGHT_GUARD:
                    _INFLIGHT.discard(key)
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "ACCOUNT_REVIEW_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return

            self._in_flight = True
            self._state = "RUNNING"
            self._last_error = None
            self._next_due = self._persisted["retry_after"]

        worker = threading.Thread(
            target=self._run_attempt,
            args=(target_text, local_now, refreshing, retry_model),
            name=f"aqn-account-review-{self._account_key[1][:8]}",
            daemon=True,
        )
        with self._lock:
            if self._closed:
                self._release_inflight_locked()
                return
            self._worker = worker
        try:
            worker.start()
        except Exception as exc:
            self._finish_failure(
                target_text,
                local_now,
                _safe_code(exc, "ACCOUNT_REVIEW_WORKER_UNAVAILABLE"),
            )
            with self._lock:
                self._release_inflight_locked()

    def _daily_attempts(self, target_text: str) -> int:
        if self._persisted["observation_date"] == target_text:
            return self._persisted["observation_attempts"]
        success = self._persisted.get("last_success")
        if success is not None and success["date"] == target_text:
            # Legacy success cleared the retry count, so prior usage is unknown.
            # Close this date's automatic budget without inventing recorded
            # usage. Manual generation and the next date remain available.
            return _MAX_ATTEMPTS
        return (self._persisted["attempt_count"]
                if self._persisted.get("attempt_date") == target_text else 0)

    @staticmethod
    def _elapsed_refresh_slots(local_now: datetime, due_at: datetime) -> int:
        return sum(local_now >= due_at + offset for offset in _REFRESH_OFFSETS)

    def _next_observation_due(self, local_now: datetime, target: date) -> str | None:
        slot = (self._persisted["refresh_slot"]
                if self._persisted["observation_date"] == target.isoformat() else 0)
        if self._daily_attempts(target.isoformat()) < _MAX_ATTEMPTS and slot < len(_REFRESH_OFFSETS):
            return (datetime.combine(target, _DAILY_TIME, tzinfo=_SHANGHAI) + _REFRESH_OFFSETS[slot]).isoformat()
        return self._next_trading_due(self._next_daily_due(local_now, target))

    def _next_trading_due(self, earliest: datetime) -> str | None:
        if self._trading_days is None:
            return earliest.isoformat()
        day = next((day for day in self._trading_days if day >= earliest.date().isoformat()), None)
        return None if day is None else datetime.combine(
            date.fromisoformat(day), _DAILY_TIME, tzinfo=_SHANGHAI,
        ).isoformat()

    def _attempt_due(self, local_now: datetime, target: date, due_at: datetime) -> bool:
        if not self._persisted.get("enabled", True):
            self._state, self._next_due = "DISABLED", None
            return False
        if self._in_flight:
            self._state = "RUNNING"
            return False
        target_text = target.isoformat()
        success = self._persisted.get("last_success")
        success_date = date.fromisoformat(success["date"]) if success is not None else None
        observation_date = self._persisted.get("observation_date")
        seen_dates = [day for day in (success_date, date.fromisoformat(observation_date)
                      if observation_date else None) if day is not None]
        if seen_dates and target < max(seen_dates):
            self._state, self._last_error = "CLOCK_ROLLBACK", "LOCAL_DATE_ROLLBACK"
            self._next_due = self._next_trading_due(self._after_last_success(local_now, max(seen_dates)))
            return False
        same_attempt_date = self._persisted.get("attempt_date") == target_text
        attempt_count = self._persisted["attempt_count"] if same_attempt_date else 0
        daily_attempts = self._daily_attempts(target_text)
        if success_date == target and attempt_count == 0:
            self._state = self._success_state_from_report(success.get("report_status"), success.get("activity"))
            self._last_error = None
            self._next_due = self._next_observation_due(local_now, target)
            slot = self._persisted["refresh_slot"] if observation_date == target_text else 0
            if daily_attempts >= _MAX_ATTEMPTS or self._elapsed_refresh_slots(local_now, due_at) <= slot:
                return False
        if local_now < due_at:
            self._state, self._last_error, self._next_due = "WAITING", None, due_at.isoformat()
            return False
        retry_after = _parse_aware(self._persisted.get("retry_after")) if same_attempt_date else None
        if retry_after is not None and local_now < retry_after:
            self._state, self._last_error = "RETRY_WAIT", self._persisted.get("last_error")
            self._next_due = retry_after.isoformat()
            return False
        if attempt_count >= _MAX_ATTEMPTS or daily_attempts >= _MAX_ATTEMPTS:
            self._state = "FAILED"
            self._last_error = self._persisted.get("last_error")
            self._next_due = self._next_trading_due(self._next_daily_due(local_now, target))
            return False
        return True

    def close(self) -> None:
        """Stop future scheduling without waiting for a possibly blocked model call."""
        with self._lock:
            self._closed = True
            self._state = "CLOSED"
            self._next_due = None

    def _now(self) -> datetime:
        try:
            value = self._clock()
        except Exception as exc:
            raise AccountReviewScheduleError("SCHEDULE_CLOCK_UNAVAILABLE") from exc
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise AccountReviewScheduleError("SCHEDULE_CLOCK_INVALID")
        return value.astimezone(_SHANGHAI)

    @staticmethod
    def _latest_closed_date(local_now: datetime) -> tuple[date, datetime]:
        day = local_now.date()
        if local_now.timetz().replace(tzinfo=None) >= _DAILY_TIME:
            target = day
        else:
            target = day - timedelta(days=1)
        return target, datetime.combine(target, _DAILY_TIME, tzinfo=_SHANGHAI)

    @staticmethod
    def _next_daily_due(local_now: datetime, completed: date) -> datetime:
        today_due = datetime.combine(local_now.date(), _DAILY_TIME, tzinfo=_SHANGHAI)
        next_date = max(local_now.date(), completed + timedelta(days=1))
        if local_now >= today_due:
            next_date = max(next_date, local_now.date() + timedelta(days=1))
        return datetime.combine(next_date, _DAILY_TIME, tzinfo=_SHANGHAI)

    @staticmethod
    def _after_last_success(local_now: datetime, last_success_date: date) -> datetime:
        due_date = last_success_date
        due = datetime.combine(due_date, _DAILY_TIME, tzinfo=_SHANGHAI)
        if local_now >= due:
            due_date += timedelta(days=1)
        return datetime.combine(due_date, _DAILY_TIME, tzinfo=_SHANGHAI)

    @staticmethod
    def _next_account_check_time(local_now: datetime) -> str:
        return (local_now + timedelta(seconds=60)).isoformat()

    def _set_uninitialized(self, local_now: datetime) -> None:
        with self._lock:
            if self._closed:
                return
            self._state = "ACCOUNT_NOT_INITIALIZED"
            self._last_error = "ACCOUNT_NOT_INITIALIZED"
            self._next_due = self._next_account_check_time(local_now)
            self._next_account_check = time.monotonic() + 60.0

    def _set_binding_error(self, code: str, local_now: datetime) -> None:
        with self._lock:
            if self._closed:
                return
            self._state = "ERROR"
            self._last_error = code
            self._next_due = self._next_account_check_time(local_now)
            self._next_account_check = time.monotonic() + 60.0

    def _bind_account(self, account_id: str) -> None:
        account_digest = _identity_digest(account_id)
        name = f"{self._profile_digest}-{account_digest}.json"
        path = self._storage_root / name
        state = self._read_state(path, account_digest)
        key = (self._profile_digest, account_digest)
        with self._lock:
            if self._closed:
                return
            if self._account_id == account_id:
                return
            self._account_id = account_id
            self._account_key = key
            self._path = path
            self._persisted = state
            self._last_error = state.get("last_error")
            self._last_attempt_date = state.get("attempt_date")
            self._last_attempt_at = None
            self._next_account_check = 0.0
            self._state = "WAITING"

    def _read_state(self, path: Path, account_digest: str) -> dict[str, Any]:
        lock = _state_lock(path)
        with lock, self._lease.operation():
            self._lease.assert_owner()
            assert_owned_directory(self._root)
            assert_owned_directory(self._storage_root, allow_missing=True)
            file = assert_regular_owned_file(path, allow_missing=True)
            if file is None:
                return self._empty_state()
            if file.st_size > _MAX_STATE_BYTES:
                raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
            try:
                raw = path.read_bytes()
                if len(raw) > _MAX_STATE_BYTES:
                    raise ValueError
                value = json.loads(raw)
            except (OSError, ValueError, UnicodeDecodeError, TypeError) as exc:
                raise AccountReviewScheduleError(
                    "ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID",
                ) from exc
        expected = {
            "schema", "profile_digest", "account_digest", "enabled",
            "last_success", "attempt_date", "attempt_count", "retry_after",
            "last_error",
        }
        observation_fields = {"observation_date", "observation_attempts", "refresh_slot"}
        if (
            type(value) is not dict or set(value) not in (expected, expected | observation_fields)
            or value.get("schema") != _SCHEMA
            or value.get("profile_digest") != self._profile_digest
            or value.get("account_digest") != account_digest
            or type(value.get("enabled")) is not bool
            or type(value.get("attempt_count")) is not int
            or isinstance(value.get("attempt_count"), bool)
            or not 0 <= value["attempt_count"] <= _MAX_ATTEMPTS
        ):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
        last_success = value.get("last_success")
        if last_success is not None and (
            type(last_success) is not dict
            or set(last_success) != {"date", "report_id", "report_status", "activity"}
            or not _valid_date(last_success.get("date"))
            or type(last_success.get("report_id")) is not str
            or not 1 <= len(last_success["report_id"]) <= 120
            or last_success.get("report_status") not in {
                "COMPLETE", "PARTIAL", "NO_ACTIVITY", "SOURCE_UNAVAILABLE",
            }
            or (last_success.get("activity") is not None and last_success.get("activity") not in {
                "ACTIVITY_RECORDED", "NO_LEDGER_ACTIVITY_OBSERVED",
                "UNKNOWN_SOURCE_UNAVAILABLE",
            })
        ):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
        attempt_date = value.get("attempt_date")
        retry_after = value.get("retry_after")
        last_error = value.get("last_error")
        if (
            (attempt_date is not None and not _valid_date(attempt_date))
            or (retry_after is not None and _parse_aware(retry_after) is None)
            or (last_error is not None and (
                type(last_error) is not str or not _SAFE_CODE.fullmatch(last_error)
            ))
        ):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
        observation_date = value.get("observation_date")
        observation_attempts = value.get("observation_attempts", 0)
        refresh_slot = value.get("refresh_slot", 0)
        if (
            (observation_date is not None and not _valid_date(observation_date))
            or type(observation_attempts) is not int or not 0 <= observation_attempts <= _MAX_ATTEMPTS
            or type(refresh_slot) is not int or not 0 <= refresh_slot <= len(_REFRESH_OFFSETS)
            or (observation_date is None and (observation_attempts != 0 or refresh_slot != 0))
            or (observation_date is not None and observation_attempts == 0)
        ):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
        return {
            "enabled": value["enabled"],
            "last_success": last_success,
            "attempt_date": attempt_date,
            "attempt_count": value["attempt_count"],
            "retry_after": retry_after,
            "last_error": last_error,
            "observation_date": observation_date,
            "observation_attempts": observation_attempts,
            "refresh_slot": refresh_slot,
        }

    def _save_state_locked(self) -> None:
        if self._path is None or self._account_key is None:
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_BINDING_INVALID")
        document = {
            "schema": _SCHEMA,
            "profile_digest": self._profile_digest,
            "account_digest": self._account_key[1],
            **self._persisted,
        }
        raw = json.dumps(
            document, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        if len(raw) > _MAX_STATE_BYTES:
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_SCHEDULE_STATE_INVALID")
        lock = _state_lock(self._path)
        with lock, self._lease.operation(), self._lease.commit_operation():
            self._lease.assert_owner()
            assert_owned_directory(self._root)
            assert_owned_directory(self._storage_root, allow_missing=True)
            self._storage_root.mkdir(parents=True, exist_ok=True)
            assert_owned_directory(self._storage_root)
            assert_regular_owned_file(self._path, allow_missing=True)
            descriptor, temporary_name = tempfile.mkstemp(
                prefix=f".{self._path.name}.", suffix=".tmp", dir=self._storage_root,
            )
            temporary = Path(temporary_name)
            try:
                with os.fdopen(descriptor, "wb") as stream:
                    stream.write(raw)
                    stream.flush()
                    os.fsync(stream.fileno())
                assert_regular_owned_file(temporary)
                assert_regular_owned_file(self._path, allow_missing=True)
                os.replace(temporary, self._path)
                assert_regular_owned_file(self._path)
            finally:
                try:
                    temporary.unlink(missing_ok=True)
                except OSError:
                    pass

    def _run_attempt(
        self, target_text: str, attempt_started: datetime,
        refreshing: bool = False, retry_model: bool = False,
    ) -> None:
        try:
            if self._is_closed():
                return
            self._assert_same_account()
            existing = None if refreshing else self._find_existing_report(target_text)
            if self._is_closed():
                return
            if existing is not None:
                report = existing
            else:
                if self._is_closed():
                    return
                payload = {"date": target_text}
                if refreshing and not retry_model:
                    payload["refresh_if_changed"] = True
                result = self._execute_workbench("account_review_generate", payload)
                report = result.get("report") if isinstance(result, Mapping) else None
            if (
                not isinstance(report, Mapping)
                or report.get("account_id") != self._account_id
                or report.get("date") != target_text
                or type(report.get("review_id")) is not str
                or not 1 <= len(report["review_id"]) <= 120
                or report.get("status") not in {
                    "COMPLETE", "PARTIAL", "NO_ACTIVITY", "SOURCE_UNAVAILABLE",
                }
                or (report.get("sections") is not None
                    and not isinstance(report.get("sections"), Mapping))
            ):
                raise AccountReviewScheduleError("ACCOUNT_REVIEW_REPORT_INVALID")
            if _is_model_busy_retry_report(report):
                self._finish_failure(
                    target_text, attempt_started, "MODEL_BUSY_RETRY",
                    model_busy_report=True,
                )
                return
            self._finish_success(target_text, report)
        except Exception as exc:
            self._finish_failure(
                target_text,
                attempt_started,
                _safe_code(exc, "ACCOUNT_REVIEW_GENERATE_FAILED"),
            )
        finally:
            with self._lock:
                self._release_inflight_locked()

    def _is_closed(self) -> bool:
        with self._lock:
            return self._closed

    def _assert_same_account(self) -> None:
        setup = self._account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        if (
            not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or not isinstance(account, Mapping)
            or account.get("account_id") != self._account_id
        ):
            raise AccountReviewScheduleError("ACCOUNT_REVIEW_ACCOUNT_BINDING_CHANGED")
        self._lease.assert_owner()

    def _find_existing_report(self, target_text: str) -> Mapping[str, Any] | None:
        if not self._report_store_exists():
            return None
        cursor: str | None = None
        seen_cursors: set[str] = set()
        for _ in range(_HISTORY_PAGES):
            result = self._execute_workbench(
                "account_review_list", {"limit": _HISTORY_PAGE_SIZE, "cursor": cursor},
            )
            if (
                not isinstance(result, Mapping)
                or not isinstance(result.get("reports"), list)
                or (result.get("next_cursor") is not None
                    and type(result.get("next_cursor")) is not str)
            ):
                raise AccountReviewScheduleError("ACCOUNT_REVIEW_HISTORY_INVALID")
            for report in result["reports"]:
                if (
                    isinstance(report, Mapping)
                    and report.get("date") == target_text
                    and report.get("account_id") == self._account_id
                    and type(report.get("review_id")) is str
                    and 1 <= len(report["review_id"]) <= 120
                    and report.get("status") in {
                        "COMPLETE", "PARTIAL", "NO_ACTIVITY", "SOURCE_UNAVAILABLE",
                    }
                ):
                    if self._trading_days is not None:
                        generated_at = _parse_aware(report.get("generated_at"))
                        closed_at = datetime.combine(date.fromisoformat(target_text), _DAILY_TIME, tzinfo=_SHANGHAI)
                        if generated_at is None or generated_at < closed_at:
                            continue
                    if not _is_model_busy_retry_report(report):
                        return report
            cursor = result.get("next_cursor")
            if cursor is None:
                return None
            if cursor in seen_cursors:
                raise AccountReviewScheduleError("ACCOUNT_REVIEW_HISTORY_INVALID")
            seen_cursors.add(cursor)
        raise AccountReviewScheduleError("ACCOUNT_REVIEW_HISTORY_SCAN_LIMIT")

    def _report_store_exists(self) -> bool:
        path = self._root / "account-review.sqlite3"
        with self._lease.operation():
            self._lease.assert_owner()
            assert_owned_directory(self._root)
            database = assert_sqlite_owned_paths(path, allow_missing=True)
            if database is not None:
                return True
            if any(Path(f"{path}{suffix}").exists() for suffix in ("-journal", "-wal", "-shm")):
                raise AccountReviewScheduleError("ACCOUNT_REVIEW_HISTORY_UNAVAILABLE")
            return False

    def _finish_success(self, target_text: str, report: Mapping[str, Any]) -> None:
        with self._lock:
            if self._closed:
                return
            self._persisted["last_success"] = {
                "date": target_text,
                "report_id": report["review_id"],
                "report_status": report["status"],
                "activity": self._report_activity(report),
            }
            self._persisted["attempt_date"] = None
            self._persisted["attempt_count"] = 0
            self._persisted["retry_after"] = None
            self._persisted["last_error"] = None
            try:
                self._save_state_locked()
            except Exception as exc:
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "ACCOUNT_REVIEW_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return
            self._last_error = None
            self._state = self._success_state_from_report(
                report["status"], self._report_activity(report),
            )
            try:
                local_now = self._now()
            except AccountReviewScheduleError:
                local_now = datetime.combine(
                    date.fromisoformat(target_text), _DAILY_TIME, tzinfo=_SHANGHAI,
                )
            self._next_due = self._next_observation_due(
                local_now, date.fromisoformat(target_text),
            )

    def _finish_failure(
        self, target_text: str, attempt_started: datetime, error: str,
        *, model_busy_report: bool = False,
    ) -> None:
        with self._lock:
            if self._closed:
                return
            if error == "MODEL_BUSY_RETRY" and not model_busy_report:
                error = "ACCOUNT_REVIEW_GENERATE_FAILED"
            now = attempt_started
            try:
                now = max(now, self._now())
            except AccountReviewScheduleError:
                pass
            attempt_count = int(self._persisted.get("attempt_count", 1))
            exhausted = attempt_count >= _MAX_ATTEMPTS or self._daily_attempts(target_text) >= _MAX_ATTEMPTS
            reported_error = (
                "MODEL_BUSY_RETRY_LIMIT"
                if exhausted and error == "MODEL_BUSY_RETRY"
                else error
            )
            self._persisted["attempt_date"] = target_text
            self._persisted["last_error"] = reported_error
            self._last_error = reported_error
            if exhausted:
                self._persisted["retry_after"] = None
                self._state = "FAILED"
                self._next_due = self._next_trading_due(self._next_daily_due(now, date.fromisoformat(target_text)))
            else:
                delay = _RETRY_DELAYS[min(attempt_count - 1, len(_RETRY_DELAYS) - 1)]
                retry_at = now + timedelta(seconds=delay)
                existing = _parse_aware(self._persisted.get("retry_after"))
                if existing is not None and existing > retry_at:
                    retry_at = existing
                self._persisted["retry_after"] = retry_at.isoformat()
                self._state = "RETRY_WAIT"
                self._next_due = retry_at.isoformat()
            try:
                self._save_state_locked()
            except Exception as exc:
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "ACCOUNT_REVIEW_SCHEDULE_STATE_UNAVAILABLE",
                )

    @staticmethod
    def _report_activity(report: Mapping[str, Any]) -> str | None:
        sections = report.get("sections")
        orders = sections.get("orders_and_fills") if isinstance(sections, Mapping) else None
        activity = orders.get("activity") if isinstance(orders, Mapping) else None
        return activity if activity in {
            "ACTIVITY_RECORDED", "NO_LEDGER_ACTIVITY_OBSERVED",
            "UNKNOWN_SOURCE_UNAVAILABLE",
        } else None

    @staticmethod
    def _success_state_from_report(status: object, activity: object = None) -> str:
        if status == "SOURCE_UNAVAILABLE" or activity == "UNKNOWN_SOURCE_UNAVAILABLE":
            return "SOURCE_UNAVAILABLE"
        if status == "PARTIAL":
            return "SUCCESS_PARTIAL"
        if status == "NO_ACTIVITY" or activity == "NO_LEDGER_ACTIVITY_OBSERVED":
            return "NO_DATA"
        return "SUCCESS"

    def _release_inflight_locked(self) -> None:
        key = self._account_key
        if key is not None:
            with _INFLIGHT_GUARD:
                _INFLIGHT.discard(key)
        self._in_flight = False
        self._worker = None


__all__ = ["AccountReviewSchedule", "AccountReviewScheduleError"]
