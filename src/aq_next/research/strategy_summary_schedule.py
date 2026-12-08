"""Lease-bound weekly scheduling for persisted strategy summaries.

The scheduler owns only its bounded cadence/retry state. Summary facts and
advice remain owned by StrategySummaryService through the existing Workbench
action.
"""

from __future__ import annotations

from copy import deepcopy
from datetime import date, datetime, time as day_time, timedelta, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile
import threading
from typing import Any, Callable, Mapping
from zoneinfo import ZoneInfo

from aq_next.persistence.path_guard import (
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


_SCHEMA = "AQN-STRATEGY-SUMMARY-SCHEDULE/1"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_STORAGE_DIRECTORY = ".aqn-strategy-summary-schedules"
_MAX_STATE_BYTES = 16_384
_MAX_ATTEMPTS = 4
_RETRY_DELAYS = (60, 300, 900)
_SAFE_CODE = re.compile(r"^[A-Z0-9_]{1,120}$")
_DATE_PATTERN = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_ADVICE_STATUSES = {"NOT_REQUESTED", "UNAVAILABLE", "BUSY", "FAILED", "EMPTY", "AVAILABLE"}
_SUMMARY_STATUSES = {"COMPLETE", "PARTIAL"}
_STORE_LOCKS_GUARD = threading.Lock()
_STORE_LOCKS: dict[str, threading.RLock] = {}
_INFLIGHT_GUARD = threading.Lock()
_INFLIGHT: set[tuple[str, str]] = set()


class StrategySummaryScheduleError(RuntimeError):
    """Stable, non-sensitive scheduling error."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _safe_code(exc: Exception, fallback: str) -> str:
    code = getattr(exc, "code", None)
    if type(code) is str and _SAFE_CODE.fullmatch(code):
        return code
    return fallback


def _identity_digest(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _valid_date(value: object) -> bool:
    if type(value) is not str or _DATE_PATTERN.fullmatch(value) is None:
        return False
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        return False
    return parsed.isoformat() == value

def _parse_aware(value: object) -> datetime | None:
    if type(value) is not str:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (ValueError, OverflowError):
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    try:
        return parsed.astimezone(_SHANGHAI)
    except (OverflowError, ValueError):
        return None


def _state_lock(path: Path) -> threading.RLock:
    key = os.path.normcase(os.path.normpath(str(path)))
    with _STORE_LOCKS_GUARD:
        return _STORE_LOCKS.setdefault(key, threading.RLock())


def _valid_result(value: object) -> bool:
    if type(value) is not dict or set(value) != {
        "start_date", "end_date", "summary_id", "summary_status",
        "advice_status", "advice_reason", "advice_complete", "state",
        "attempt", "observed_at",
    }:
        return False
    if (
        not _valid_date(value.get("start_date"))
        or not _valid_date(value.get("end_date"))
        or type(value.get("summary_id")) is not str
        or not 1 <= len(value["summary_id"]) <= 120
        or value.get("summary_status") not in _SUMMARY_STATUSES
        or value.get("advice_status") not in _ADVICE_STATUSES
        or type(value.get("advice_complete")) is not bool
        or type(value.get("state")) is not str
        or _SAFE_CODE.fullmatch(value["state"]) is None
        or type(value.get("attempt")) is not int
        or isinstance(value.get("attempt"), bool)
        or not 1 <= value["attempt"] <= _MAX_ATTEMPTS
        or _parse_aware(value.get("observed_at")) is None
    ):
        return False
    start = date.fromisoformat(value["start_date"])
    end = date.fromisoformat(value["end_date"])
    if start.weekday() != 0 or end.weekday() != 6 or end - start != timedelta(days=6):
        return False
    reason = value.get("advice_reason")
    return reason is None or (type(reason) is str and _SAFE_CODE.fullmatch(reason) is not None)


def _valid_period(value: object) -> bool:
    if type(value) is not dict or set(value) != {
        "start_date", "end_date", "attempt_count", "retry_after",
        "last_error", "terminal", "state", "result",
    }:
        return False
    if not _valid_date(value.get("start_date")) or not _valid_date(value.get("end_date")):
        return False
    start = date.fromisoformat(value["start_date"])
    end = date.fromisoformat(value["end_date"])
    if start.weekday() != 0 or end.weekday() != 6 or end - start != timedelta(days=6):
        return False
    attempts = value.get("attempt_count")
    if type(attempts) is not int or isinstance(attempts, bool) or not 0 <= attempts <= _MAX_ATTEMPTS:
        return False
    retry_after = value.get("retry_after")
    if retry_after is not None and _parse_aware(retry_after) is None:
        return False
    error = value.get("last_error")
    if error is not None and (type(error) is not str or _SAFE_CODE.fullmatch(error) is None):
        return False
    if (
        type(value.get("terminal")) is not bool
        or type(value.get("state")) is not str
        or _SAFE_CODE.fullmatch(value["state"]) is None
    ):
        return False
    result = value.get("result")
    return result is None or (
        _valid_result(result)
        and result["start_date"] == value["start_date"]
        and result["end_date"] == value["end_date"]
    )


class StrategySummarySchedule:
    """Generate one summary for each completed Shanghai Monday-through-Sunday week.

    Model work is dispatched through the existing Workbench callback on a
    daemon worker. The exact ProfileLease remains held for the whole callback
    and result commit, including while close() waits for that worker.
    """

    def __init__(
        self,
        profile_root: str | Path,
        profile_lease: ProfileLease,
        *,
        account_setup: Callable[[], Mapping[str, Any]],
        execute_workbench: Callable[[str, Mapping[str, Any]], Mapping[str, Any]],
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise StrategySummaryScheduleError("PROFILE_LEASE_REQUIRED")
        if not callable(account_setup) or not callable(execute_workbench):
            raise StrategySummaryScheduleError("SCHEDULE_CALLBACK_INVALID")
        if clock is not None and not callable(clock):
            raise StrategySummaryScheduleError("SCHEDULE_CLOCK_INVALID")

        root = Path(profile_root).expanduser().absolute()
        try:
            profile_lease.assert_owner()
            if root.resolve() != Path(profile_lease.profile_root).resolve():
                raise StrategySummaryScheduleError("PROFILE_BINDING_INVALID")
        except StrategySummaryScheduleError:
            raise
        except (ProfileLeaseError, OSError, ValueError) as exc:
            raise StrategySummaryScheduleError("PROFILE_BINDING_INVALID") from exc

        canonical = os.path.normcase(os.path.normpath(str(root.resolve())))
        self._root = root
        self._profile_digest = _identity_digest(canonical)
        self._storage_root = root.parent / _STORAGE_DIRECTORY
        self._lease = profile_lease
        self._account_setup = account_setup
        self._execute_workbench = execute_workbench
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._lock = threading.RLock()
        self._closed = False
        self._close_requested = False
        self._in_flight = False
        self._worker: threading.Thread | None = None
        self._account_id: str | None = None
        self._account_key: tuple[str, str] | None = None
        self._path: Path | None = None
        self._persisted = self._empty_state()
        self._state = "STARTING"
        self._last_error: str | None = None
        self._next_due: str | None = None

    @staticmethod
    def _empty_state() -> dict[str, Any]:
        return {"enabled": True, "period": None, "last_result": None}

    @staticmethod
    def _latest_completed_period(
        local_now: datetime,
    ) -> tuple[date, date, datetime]:
        # Sunday remains the previous completed week until Monday 00:00.
        end = local_now.date() - timedelta(days=local_now.weekday() + 1)
        start = end - timedelta(days=6)
        due_at = datetime.combine(end + timedelta(days=1), day_time.min, tzinfo=_SHANGHAI)
        return start, end, due_at

    @staticmethod
    def _next_period_due(end: date) -> datetime:
        # The following Sunday completes seven days after this one, then becomes
        # due at 00:00 on the next Monday.
        return datetime.combine(end + timedelta(days=8), day_time.min, tzinfo=_SHANGHAI)

    def _now(self) -> datetime:
        try:
            value = self._clock()
        except Exception as exc:
            raise StrategySummaryScheduleError("SCHEDULE_CLOCK_UNAVAILABLE") from exc
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise StrategySummaryScheduleError("SCHEDULE_CLOCK_INVALID")
        try:
            return value.astimezone(_SHANGHAI)
        except (OverflowError, ValueError) as exc:
            raise StrategySummaryScheduleError("SCHEDULE_CLOCK_INVALID") from exc

    def _set_error_state(
        self,
        code: str,
        local_now: datetime,
        *,
        state: str = "ERROR",
    ) -> None:
        with self._lock:
            if self._close_requested:
                return
            self._state = state
            self._last_error = code
            self._next_due = (local_now + timedelta(seconds=60)).isoformat()

    def _ensure_account_bound(self, local_now: datetime) -> bool:
        try:
            setup = self._account_setup()
        except Exception as exc:
            self._set_error_state(_safe_code(exc, "ACCOUNT_SETUP_UNAVAILABLE"), local_now)
            return False
        if (
            not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or not isinstance(setup.get("account"), Mapping)
        ):
            self._set_error_state("ACCOUNT_NOT_INITIALIZED", local_now, state="ACCOUNT_NOT_INITIALIZED")
            return False
        account_id = setup["account"].get("account_id")
        if type(account_id) is not str or not account_id.strip() or len(account_id) > 200:
            self._set_error_state("ACCOUNT_IDENTITY_UNAVAILABLE", local_now)
            return False

        with self._lock:
            bound = self._account_id
            if bound is not None and bound != account_id:
                self._state = "ACCOUNT_BINDING_CHANGED"
                self._last_error = "ACCOUNT_BINDING_CHANGED"
                self._next_due = None
                return False
            if bound == account_id:
                return True
        try:
            self._bind_account(account_id)
        except Exception as exc:
            self._set_error_state(
                _safe_code(exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE"),
                local_now,
            )
            return False
        return True

    def _bind_account(self, account_id: str) -> None:
        account_digest = _identity_digest(account_id)
        path = self._storage_root / f"{self._profile_digest}-{account_digest}.json"
        state = self._read_state(path, account_digest)
        key = (self._profile_digest, account_digest)
        with self._lock:
            if self._close_requested:
                return
            if self._account_id is not None and self._account_id != account_id:
                raise StrategySummaryScheduleError("ACCOUNT_BINDING_CHANGED")
            self._account_id = account_id
            self._account_key = key
            self._path = path
            self._persisted = state
            period = state.get("period")
            self._state = period.get("state", "WAITING") if isinstance(period, dict) else "WAITING"
            self._last_error = period.get("last_error") if isinstance(period, dict) else None
            self._next_due = None

    def _read_state(self, path: Path, account_digest: str) -> dict[str, Any]:
        with _state_lock(path), self._lease.operation():
            self._lease.assert_owner()
            assert_owned_directory(self._root)
            assert_owned_directory(self._storage_root, allow_missing=True)
            file = assert_regular_owned_file(path, allow_missing=True)
            if file is None:
                return self._empty_state()
            if file.st_size > _MAX_STATE_BYTES:
                raise StrategySummaryScheduleError("STRATEGY_SUMMARY_SCHEDULE_STATE_INVALID")
            try:
                raw = path.read_bytes()
                if len(raw) > _MAX_STATE_BYTES:
                    raise ValueError
                value = json.loads(raw)
            except (OSError, ValueError, UnicodeDecodeError, TypeError) as exc:
                raise StrategySummaryScheduleError(
                    "STRATEGY_SUMMARY_SCHEDULE_STATE_INVALID",
                ) from exc
        if (
            type(value) is not dict
            or set(value) != {"schema", "profile_digest", "account_digest", "enabled", "period", "last_result"}
            or value.get("schema") != _SCHEMA
            or value.get("profile_digest") != self._profile_digest
            or value.get("account_digest") != account_digest
            or type(value.get("enabled")) is not bool
            or (value.get("period") is not None and not _valid_period(value.get("period")))
            or (value.get("last_result") is not None and not _valid_result(value.get("last_result")))
        ):
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_SCHEDULE_STATE_INVALID")
        return {
            "enabled": value["enabled"],
            "period": value["period"],
            "last_result": value["last_result"],
        }

    def _save_state_locked(self) -> None:
        if self._path is None or self._account_key is None:
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_SCHEDULE_BINDING_INVALID")
        document = {
            "schema": _SCHEMA,
            "profile_digest": self._profile_digest,
            "account_digest": self._account_key[1],
            **self._persisted,
        }
        try:
            raw = json.dumps(
                document, sort_keys=True, separators=(",", ":"), allow_nan=False,
            ).encode("utf-8")
        except (TypeError, ValueError) as exc:
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_SCHEDULE_STATE_INVALID") from exc
        if len(raw) > _MAX_STATE_BYTES:
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_SCHEDULE_STATE_INVALID")

        with _state_lock(self._path), self._lease.operation(), self._lease.commit_operation():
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

    @staticmethod
    def _new_period(start: date, end: date) -> dict[str, Any]:
        return {
            "start_date": start.isoformat(),
            "end_date": end.isoformat(),
            "attempt_count": 0,
            "retry_after": None,
            "last_error": None,
            "terminal": False,
            "state": "WAITING",
            "result": None,
        }

    def tick(self) -> None:
        """Launch at most one due weekly generation attempt."""
        with self._lock:
            if self._close_requested:
                return
        try:
            local_now = self._now()
        except StrategySummaryScheduleError as exc:
            with self._lock:
                if not self._close_requested:
                    self._state = "ERROR"
                    self._last_error = exc.code
                    self._next_due = None
            return
        if not self._ensure_account_bound(local_now):
            return

        start, end, due_at = self._latest_completed_period(local_now)
        with self._lock:
            if self._close_requested or self._account_key is None:
                return
            if not self._persisted.get("enabled", True):
                self._state = "DISABLED"
                self._last_error = None
                self._next_due = None
                return

            period = self._persisted.get("period")
            if isinstance(period, dict):
                previous_end = date.fromisoformat(period["end_date"])
                if end < previous_end:
                    self._state = "CLOCK_ROLLBACK"
                    self._last_error = "LOCAL_DATE_ROLLBACK"
                    self._next_due = due_at.isoformat()
                    return
                if end > previous_end:
                    previous = deepcopy(self._persisted)
                    self._persisted["period"] = self._new_period(start, end)
                    try:
                        self._save_state_locked()
                    except Exception as exc:
                        self._persisted = previous
                        self._state = "ERROR"
                        self._last_error = _safe_code(
                            exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                        )
                        self._next_due = None
                        return
                    period = self._persisted["period"]
            else:
                previous = deepcopy(self._persisted)
                self._persisted["period"] = self._new_period(start, end)
                try:
                    self._save_state_locked()
                except Exception as exc:
                    self._persisted = previous
                    self._state = "ERROR"
                    self._last_error = _safe_code(
                        exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                    )
                    self._next_due = None
                    return
                period = self._persisted["period"]

            assert isinstance(period, dict)
            self._last_error = period.get("last_error")
            if local_now < due_at:
                self._state = "WAITING"
                self._next_due = due_at.isoformat()
                return
            if period.get("terminal"):
                self._state = period["state"]
                self._next_due = self._next_period_due(end).isoformat()
                return
            if self._in_flight:
                self._state = "RUNNING"
                return
            retry_after = _parse_aware(period.get("retry_after"))
            if retry_after is not None and local_now < retry_after:
                self._state = "RETRY_WAIT"
                self._next_due = retry_after.isoformat()
                return
            if period["attempt_count"] >= _MAX_ATTEMPTS:
                period["terminal"] = True
                period["retry_after"] = None
                period["state"] = "ATTEMPT_LIMIT_REACHED"
                period["last_error"] = "WORKER_INTERRUPTED_AT_RETRY_LIMIT"
                try:
                    self._save_state_locked()
                except Exception as exc:
                    self._state = "ERROR"
                    self._last_error = _safe_code(
                        exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                    )
                    self._next_due = None
                    return
                self._state = period["state"]
                self._last_error = period["last_error"]
                self._next_due = self._next_period_due(end).isoformat()
                return

            key = self._account_key
            with _INFLIGHT_GUARD:
                if key in _INFLIGHT:
                    self._state = "RUNNING"
                    self._next_due = (local_now + timedelta(seconds=5)).isoformat()
                    return
                _INFLIGHT.add(key)

            prior_period = deepcopy(period)
            attempt_count = period["attempt_count"] + 1
            period["attempt_count"] = attempt_count
            period["retry_after"] = (
                (local_now + timedelta(seconds=_RETRY_DELAYS[attempt_count - 1])).isoformat()
                if attempt_count < _MAX_ATTEMPTS
                else None
            )
            period["last_error"] = None
            period["state"] = "RUNNING"
            try:
                # A restart cannot immediately repeat a request whose outcome
                # was interrupted; attempts are counted before worker dispatch.
                self._save_state_locked()
            except Exception as exc:
                self._persisted["period"] = prior_period
                with _INFLIGHT_GUARD:
                    _INFLIGHT.discard(key)
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return

            self._in_flight = True
            self._state = "RUNNING"
            self._next_due = period.get("retry_after")
            worker = threading.Thread(
                target=self._run_attempt,
                args=(period["start_date"], period["end_date"], local_now),
                name=f"aqn-strategy-summary-{key[1][:8]}",
                daemon=True,
            )
            self._worker = worker
            try:
                worker.start()
            except Exception as exc:
                self._in_flight = False
                self._worker = None
                with _INFLIGHT_GUARD:
                    _INFLIGHT.discard(key)
                self._finish_failure_locked(
                    _safe_code(exc, "STRATEGY_SUMMARY_WORKER_UNAVAILABLE"),
                    local_now,
                )

    def _assert_same_account(self) -> None:
        setup = self._account_setup()
        account = setup.get("account") if isinstance(setup, Mapping) else None
        if (
            not isinstance(setup, Mapping)
            or setup.get("status") != "INITIALIZED"
            or not isinstance(account, Mapping)
            or account.get("account_id") != self._account_id
        ):
            raise StrategySummaryScheduleError("ACCOUNT_BINDING_CHANGED")
        self._lease.assert_owner()

    def _validate_report(
        self,
        value: object,
        start_date: str,
        end_date: str,
    ) -> tuple[Mapping[str, Any], Mapping[str, Any]]:
        summary = value.get("summary") if isinstance(value, Mapping) else None
        if not isinstance(summary, Mapping):
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_REPORT_INVALID")
        period = summary.get("period")
        advice = summary.get("advice")
        if (
            summary.get("account_id") != self._account_id
            or type(summary.get("summary_id")) is not str
            or not 1 <= len(summary["summary_id"]) <= 120
            or summary.get("status") not in _SUMMARY_STATUSES
            or not isinstance(period, Mapping)
            or period.get("start_date") != start_date
            or period.get("end_date") != end_date
            or period.get("date_basis") != "ASIA_SHANGHAI"
            or not isinstance(advice, Mapping)
            or advice.get("status") not in _ADVICE_STATUSES
        ):
            raise StrategySummaryScheduleError("STRATEGY_SUMMARY_REPORT_INVALID")
        return summary, advice

    @staticmethod
    def _safe_advice_reason(advice: Mapping[str, Any]) -> str | None:
        reason = advice.get("reason")
        return reason if type(reason) is str and _SAFE_CODE.fullmatch(reason) else None

    def _run_attempt(
        self,
        start_date: str,
        end_date: str,
        attempt_started: datetime,
    ) -> None:
        try:
            with self._lease.operation():
                self._lease.assert_owner()
                self._assert_same_account()
                response = self._execute_workbench(
                    "strategy_summary_generate",
                    {"start_date": start_date, "end_date": end_date},
                )
                summary, advice = self._validate_report(response, start_date, end_date)
                self._finish_report(summary, advice, start_date, end_date, attempt_started)
        except Exception as exc:
            self._finish_failure_locked(
                _safe_code(exc, "STRATEGY_SUMMARY_GENERATE_FAILED"),
                attempt_started,
            )
        finally:
            self._finish_worker()

    def _finish_report(
        self,
        summary: Mapping[str, Any],
        advice: Mapping[str, Any],
        start_date: str,
        end_date: str,
        attempt_started: datetime,
    ) -> None:
        try:
            now = max(attempt_started, self._now())
        except StrategySummaryScheduleError:
            now = attempt_started
        advice_status = advice["status"]
        reason = self._safe_advice_reason(advice)
        with self._lock:
            period = self._persisted.get("period")
            if (
                not isinstance(period, dict)
                or period.get("start_date") != start_date
                or period.get("end_date") != end_date
            ):
                self._state = "ERROR"
                self._last_error = "STRATEGY_SUMMARY_PERIOD_CHANGED"
                return

            retryable = advice_status in {"BUSY", "FAILED"} or (
                advice_status == "UNAVAILABLE" and reason == "MODEL_RUNTIME_CLOSED"
            )
            attempt_count = period["attempt_count"]
            if retryable and attempt_count < _MAX_ATTEMPTS:
                delay = _RETRY_DELAYS[attempt_count - 1]
                retry_after = now + timedelta(seconds=delay)
                existing = _parse_aware(period.get("retry_after"))
                if existing is not None and existing > retry_after:
                    retry_after = existing
                state = "RETRY_WAIT"
                terminal = False
                last_error = reason or (
                    "MODEL_BUSY_RETRY" if advice_status == "BUSY"
                    else "MODEL_EXPLANATION_FAILED"
                )
                period["retry_after"] = retry_after.isoformat()
            elif retryable:
                state = "MODEL_RETRY_EXHAUSTED"
                terminal = True
                last_error = "MODEL_RETRY_LIMIT_REACHED"
                period["retry_after"] = None
            else:
                terminal = True
                period["retry_after"] = None
                last_error = None
                if summary["status"] == "COMPLETE" and advice_status == "AVAILABLE":
                    state = "COMPLETE"
                elif advice_status == "NOT_REQUESTED":
                    state = "FACTS_SAVED_NO_ADVICE"
                elif advice_status == "UNAVAILABLE":
                    state = (
                        "MODEL_NOT_CONFIGURED"
                        if reason == "MODEL_NOT_CONFIGURED"
                        else "FACTS_SAVED_ADVICE_UNAVAILABLE"
                    )
                elif advice_status == "EMPTY":
                    state = "ADVICE_EMPTY"
                elif summary["status"] == "PARTIAL":
                    state = "SUMMARY_PARTIAL"
                else:
                    state = "FACTS_SAVED"

            result = {
                "start_date": start_date,
                "end_date": end_date,
                "summary_id": summary["summary_id"],
                "summary_status": summary["status"],
                "advice_status": advice_status,
                "advice_reason": reason,
                "advice_complete": (
                    summary["status"] == "COMPLETE" and advice_status == "AVAILABLE"
                ),
                "state": state,
                "attempt": attempt_count,
                "observed_at": now.isoformat(),
            }
            period["terminal"] = terminal
            period["state"] = state
            period["last_error"] = last_error
            period["result"] = result
            self._persisted["last_result"] = result
            try:
                self._save_state_locked()
            except Exception as exc:
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return
            self._state = state
            self._last_error = last_error
            self._next_due = (
                period.get("retry_after")
                if not terminal
                else self._next_period_due(date.fromisoformat(end_date)).isoformat()
            )

    def _finish_failure_locked(self, code: str, attempt_started: datetime) -> None:
        try:
            now = max(attempt_started, self._now())
        except StrategySummaryScheduleError:
            now = attempt_started
        with self._lock:
            period = self._persisted.get("period")
            if not isinstance(period, dict):
                self._state = "ERROR"
                self._last_error = code
                self._next_due = None
                return
            if code == "ACCOUNT_BINDING_CHANGED":
                terminal = True
                state = "ACCOUNT_BINDING_CHANGED"
                retry_after = None
            elif period["attempt_count"] >= _MAX_ATTEMPTS:
                terminal = True
                state = "FAILED"
                retry_after = None
            else:
                terminal = False
                state = "RETRY_WAIT"
                delay = _RETRY_DELAYS[max(0, period["attempt_count"] - 1)]
                retry_after = now + timedelta(seconds=delay)
                existing = _parse_aware(period.get("retry_after"))
                if existing is not None and existing > retry_after:
                    retry_after = existing
            period["terminal"] = terminal
            period["state"] = state
            period["last_error"] = code
            period["retry_after"] = retry_after.isoformat() if retry_after else None
            try:
                self._save_state_locked()
            except Exception as exc:
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return
            self._state = state
            self._last_error = code
            self._next_due = (
                retry_after.isoformat()
                if retry_after is not None
                else self._next_period_due(date.fromisoformat(period["end_date"])).isoformat()
            )

    def _finish_worker(self) -> None:
        with self._lock:
            key = self._account_key
            if key is not None:
                with _INFLIGHT_GUARD:
                    _INFLIGHT.discard(key)
            self._in_flight = False
            self._worker = None
            if self._close_requested:
                self._closed = True
                self._state = "CLOSED"
                self._next_due = None
                return
            period = self._persisted.get("period")
            if isinstance(period, dict) and not self._persisted.get("enabled", True):
                self._state = "DISABLED"
                self._last_error = None
                self._next_due = None
            elif isinstance(period, dict) and self._state != "ERROR":
                self._state = period["state"]
                self._last_error = period.get("last_error")
                retry_after = _parse_aware(period.get("retry_after"))
                self._next_due = (
                    retry_after.isoformat()
                    if retry_after is not None and not period.get("terminal")
                    else self._next_period_due(date.fromisoformat(period["end_date"])).isoformat()
                )

    def status(self) -> dict[str, Any]:
        try:
            local_now = self._now()
            start, end, due_at = self._latest_completed_period(local_now)
            current_period = {
                "start_date": start.isoformat(),
                "end_date": end.isoformat(),
                "due_at": due_at.isoformat(),
            }
        except StrategySummaryScheduleError:
            current_period = None
        with self._lock:
            period = self._persisted.get("period")
            current_result = None
            if (
                isinstance(period, dict)
                and isinstance(current_period, dict)
                and period.get("start_date") == current_period["start_date"]
                and period.get("end_date") == current_period["end_date"]
                and isinstance(period.get("result"), dict)
            ):
                current_result = dict(period["result"])
            if self._closed:
                state = "CLOSED"
            elif self._close_requested and self._in_flight:
                state = "CLOSING"
            else:
                state = self._state
            return {
                "enabled": bool(self._persisted.get("enabled", True)),
                "state": state,
                "timezone": "Asia/Shanghai",
                "cadence": "WEEKLY",
                "week_start": "MONDAY",
                "week_end": "SUNDAY",
                "account_id": self._account_id,
                "current_period": current_period,
                "current_period_result": current_result,
                "last_result": (
                    dict(self._persisted["last_result"])
                    if isinstance(self._persisted.get("last_result"), dict)
                    else None
                ),
                "next_due": self._next_due,
                "attempt_count": (
                    int(period.get("attempt_count", 0))
                    if isinstance(period, dict)
                    and isinstance(current_period, dict)
                    and period.get("start_date") == current_period["start_date"]
                    else 0
                ),
                "max_attempts": _MAX_ATTEMPTS,
                "retry_after": (
                    period.get("retry_after")
                    if isinstance(period, dict)
                    and isinstance(current_period, dict)
                    and period.get("start_date") == current_period["start_date"]
                    else None
                ),
                "last_error": self._last_error,
                "in_flight": self._in_flight,
            }

    def set_enabled(self, enabled: bool) -> dict[str, Any]:
        if type(enabled) is not bool:
            raise StrategySummaryScheduleError("SCHEDULE_ENABLED_INVALID")
        with self._lock:
            if self._close_requested:
                return self.status()
        try:
            local_now = self._now()
        except StrategySummaryScheduleError as exc:
            with self._lock:
                if not self._close_requested:
                    self._state = "ERROR"
                    self._last_error = exc.code
                    self._next_due = None
            return self.status()
        if not self._ensure_account_bound(local_now):
            return self.status()
        with self._lock:
            if self._close_requested:
                return self.status()
            prior = self._persisted["enabled"]
            self._persisted["enabled"] = enabled
            try:
                self._save_state_locked()
            except Exception as exc:
                self._persisted["enabled"] = prior
                self._state = "ERROR"
                self._last_error = _safe_code(
                    exc, "STRATEGY_SUMMARY_SCHEDULE_STATE_UNAVAILABLE",
                )
                self._next_due = None
                return self.status()
            if not enabled:
                self._state = "DISABLED"
                self._last_error = None
                self._next_due = None
            elif not self._in_flight:
                self._state = "WAITING"
                self._last_error = None
                self._next_due = self._latest_completed_period(local_now)[2].isoformat()
        return self.status()

    def close(self, timeout: float | None = None) -> dict[str, Any]:
        if timeout is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or timeout < 0
            or not math.isfinite(timeout)
        ):
            raise StrategySummaryScheduleError("SCHEDULE_CLOSE_TIMEOUT_INVALID")
        with self._lock:
            self._close_requested = True
            worker = self._worker
            if not self._in_flight or worker is None:
                self._closed = True
                self._state = "CLOSED"
                self._next_due = None
                return self.status()
            self._state = "CLOSING"
        if worker is not threading.current_thread():
            worker.join(timeout)
        with self._lock:
            if self._in_flight:
                self._state = "CLOSING"
            else:
                self._closed = True
                self._state = "CLOSED"
                self._next_due = None
        return self.status()


__all__ = ["StrategySummarySchedule", "StrategySummaryScheduleError"]
