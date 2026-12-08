"""Read-only BaoStock daily history adapter for research and display.

BaoStock is queried through its official Python SDK. The SDK has a shared
socket/session model, so all adapter instances serialize a complete
login/query/logout session. AstraQuant instances and profiles that share the
configured ``user_data_dir()`` also consume one persistent daily budget under
an OS file lock. The 50,000-call cap includes adapter-initiated session and
query calls and is reserved conservatively before a session starts. This
coordinates only the current machine and shared application data directory;
it does not govern unrelated BaoStock clients, other OS users, or other
machines.

This adapter exposes historical daily bars only.  It does not certify event
coverage or Paper eligibility.  In particular, BaoStock reports the previous
close for suspended daily bars, and its preclose may be an ex-rights reference;
neither field is promoted to a tradable quote or a previous actual close.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import importlib
import json
import os
import re
import sys
import threading
import time as _time
from pathlib import Path
from typing import Any, Callable

from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
)
from aq_next.persistence.profile_lease import (
    ProfileLeaseError,
    _lock as _profile_lock,
    _unlock as _profile_unlock,
)
from aq_next.runtime_paths import user_data_dir

from .free_market_data import (
    DailyQuote,
    FreeDataCapabilities,
    FreeMarketDataError,
    SHANGHAI,
    _instrument_id,
    _symbol_identity,
)


BAOSTOCK_PROVIDER_ID = "baostock-python-sdk"
BAOSTOCK_CONTRACT_ID = "baostock-a-share-daily-history-v1"
BAOSTOCK_DAILY_CALL_LIMIT = 50_000
BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS = 1.0
BAOSTOCK_DAILY_AVAILABLE_AFTER = time(17, 30)
BAOSTOCK_BUDGET_FILE_NAME = "baostock-request-budget.v1.json"
BAOSTOCK_BUDGET_LOCK_WAIT_SECONDS = 60.0
_BAOSTOCK_FIELDS = (
    "date",
    "code",
    "open",
    "high",
    "low",
    "close",
    "preclose",
    "volume",
    "amount",
    "adjustflag",
    "turn",
    "tradestatus",
    "pctChg",
    "isST",
)
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_DAILY_FIELDS = frozenset(_BAOSTOCK_FIELDS)
_PROCESS_SESSION_LOCK = threading.RLock()
_BUDGET_SCHEMA = "AQN-BAOSTOCK-REQUEST-BUDGET/1"
_BUDGET_MAGIC = b"\x00AQN-BAOSTOCK-REQUEST-BUDGET/1\n"
_BUDGET_MAX_BYTES = 8192


def _as_date(value: str, label: str) -> date:
    if not isinstance(value, str) or _DATE_RE.fullmatch(value) is None:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", f"{label} must use YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise FreeMarketDataError("FREE_DATA_DATE_INVALID", f"{label} is not a calendar date") from exc


def _decimal(value: Any, label: str, *, nonnegative: bool = True) -> Decimal:
    if value is None or isinstance(value, bool) or str(value).strip() == "":
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", f"{label} is missing")
    try:
        result = Decimal(str(value).strip())
    except (InvalidOperation, ValueError) as exc:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", f"{label} is not numeric") from exc
    if not result.is_finite() or (nonnegative and result < 0):
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", f"{label} is outside its valid range")
    return result


def _volume(value: Any) -> int:
    amount = _decimal(value, "volume")
    integral = amount.to_integral_value()
    if amount != integral:
        raise FreeMarketDataError("FREE_DATA_VALUE_INVALID", "volume must be a whole number of shares")
    return int(integral)


def _result_rows(result: Any) -> tuple[dict[str, str], ...]:
    error_code = str(getattr(result, "error_code", ""))
    if error_code != "0":
        raise FreeMarketDataError("BAOSTOCK_QUERY_FAILED", "BaoStock rejected the daily history request")
    raw_fields = getattr(result, "fields", None)
    if not isinstance(raw_fields, (list, tuple)) or not raw_fields:
        raise FreeMarketDataError("BAOSTOCK_RESPONSE_INVALID", "BaoStock omitted response fields")
    fields = tuple(str(field) for field in raw_fields)
    if len(set(fields)) != len(fields) or not _DAILY_FIELDS.issubset(fields):
        raise FreeMarketDataError("BAOSTOCK_RESPONSE_INVALID", "BaoStock daily history fields changed")
    next_row = getattr(result, "next", None)
    get_row_data = getattr(result, "get_row_data", None)
    if not callable(next_row) or not callable(get_row_data):
        raise FreeMarketDataError("BAOSTOCK_RESPONSE_INVALID", "BaoStock returned an invalid result object")
    rows: list[dict[str, str]] = []
    while next_row():
        raw_values = get_row_data()
        if not isinstance(raw_values, (list, tuple)) or len(raw_values) != len(fields):
            raise FreeMarketDataError("BAOSTOCK_RESPONSE_INVALID", "BaoStock daily row width changed")
        rows.append({field: "" if value is None else str(value)
                     for field, value in zip(fields, raw_values, strict=True)})
    return tuple(rows)


def _budget_utc(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None:
        raise FreeMarketDataError("BAOSTOCK_CLOCK_INVALID", "clock must return a timezone-aware datetime")
    return value.astimezone(timezone.utc)


def _same_open_file(fd: int, value: os.stat_result) -> bool:
    opened = os.fstat(fd)
    return (opened.st_dev, opened.st_ino) == (value.st_dev, value.st_ino)


def _write_all(fd: int, payload: bytes) -> None:
    view = memoryview(payload)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write to BaoStock request budget")
        view = view[written:]


class _PersistentRequestBudget:
    """One durable, cross-profile quota file protected by the project's OS lock."""

    def __init__(
        self,
        path: str | Path | None = None,
        *,
        limit: int = BAOSTOCK_DAILY_CALL_LIMIT,
        lock_wait_seconds: float = BAOSTOCK_BUDGET_LOCK_WAIT_SECONDS,
    ) -> None:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= BAOSTOCK_DAILY_CALL_LIMIT:
            raise ValueError("limit must be between 1 and the BaoStock daily request cap")
        if (isinstance(lock_wait_seconds, bool)
                or not isinstance(lock_wait_seconds, (int, float))
                or lock_wait_seconds < 0):
            raise ValueError("lock_wait_seconds must be nonnegative")
        self._path = Path(path).expanduser().absolute() if path is not None else None
        self._limit = limit
        self._lock_wait_seconds = float(lock_wait_seconds)

    def _path_for_use(self) -> Path:
        if self._path is not None:
            return self._path
        return Path(user_data_dir()).expanduser().absolute() / BAOSTOCK_BUDGET_FILE_NAME

    def _read_state(self, fd: int, path: Path) -> dict[str, Any]:
        try:
            current = assert_regular_owned_file(path)
            if current is None or not _same_open_file(fd, current):
                raise PathGuardError("BaoStock budget file changed while open")
            os.lseek(fd, 0, os.SEEK_SET)
            raw = os.read(fd, _BUDGET_MAX_BYTES + 1)
        except (OSError, PathGuardError) as exc:
            raise FreeMarketDataError(
                "BAOSTOCK_BUDGET_UNAVAILABLE", "BaoStock request budget cannot be read safely"
            ) from exc
        if len(raw) > _BUDGET_MAX_BYTES or not raw.startswith(_BUDGET_MAGIC):
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget file is malformed")
        try:
            state = json.loads(raw[len(_BUDGET_MAGIC):].decode("utf-8"))
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget file is malformed") from exc
        expected = {"schema", "local_date", "request_count", "next_request_at_utc", "session_active"}
        if type(state) is not dict or set(state) != expected or state.get("schema") != _BUDGET_SCHEMA:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget schema is invalid")
        day_text = state.get("local_date")
        if not isinstance(day_text, str) or _DATE_RE.fullmatch(day_text) is None:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget date is invalid")
        try:
            date.fromisoformat(day_text)
        except ValueError as exc:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget date is invalid") from exc
        count = state.get("request_count")
        if type(count) is not int or count < 0 or count > self._limit:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock request budget count is invalid")
        if type(state.get("session_active")) is not bool:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock session marker is invalid")
        next_request = state.get("next_request_at_utc")
        if next_request is not None:
            if not isinstance(next_request, str):
                raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock rate-limit marker is invalid")
            try:
                parsed = datetime.fromisoformat(next_request)
            except ValueError as exc:
                raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock rate-limit marker is invalid") from exc
            if parsed.tzinfo is None:
                raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "BaoStock rate-limit marker lacks a timezone")
        return state

    def _write_state(self, fd: int, path: Path, state: dict[str, Any]) -> None:
        try:
            current = assert_regular_owned_file(path)
            if current is None or not _same_open_file(fd, current):
                raise PathGuardError("BaoStock budget file changed while open")
            payload = _BUDGET_MAGIC + json.dumps(
                state, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
            if len(payload) > _BUDGET_MAX_BYTES:
                raise OSError("BaoStock budget file exceeded its fixed bound")
            os.lseek(fd, 0, os.SEEK_SET)
            _write_all(fd, payload)
            os.ftruncate(fd, len(payload))
            os.fsync(fd)
        except (OSError, PathGuardError) as exc:
            raise FreeMarketDataError(
                "BAOSTOCK_BUDGET_UNAVAILABLE", "BaoStock request budget cannot be saved safely"
            ) from exc

    def _open_file(self, path: Path) -> int:
        try:
            assert_owned_directory(path.parent)
            before = assert_regular_owned_file(path, allow_missing=True)
        except (OSError, PathGuardError) as exc:
            raise FreeMarketDataError(
                "BAOSTOCK_BUDGET_UNAVAILABLE", "BaoStock application data directory is unavailable"
            ) from exc
        flags = os.O_RDWR | getattr(os, "O_BINARY", 0) | getattr(os, "O_CLOEXEC", 0)
        flags |= getattr(os, "O_NOFOLLOW", 0)
        try:
            if before is None:
                try:
                    fd = os.open(path, flags | os.O_CREAT | os.O_EXCL, 0o600)
                except FileExistsError:
                    fd = os.open(path, flags)
            else:
                fd = os.open(path, flags)
        except OSError as exc:
            raise FreeMarketDataError(
                "BAOSTOCK_BUDGET_UNAVAILABLE", "BaoStock request budget file cannot be opened"
            ) from exc
        try:
            current = assert_regular_owned_file(path)
            assert_owned_directory(path.parent)
            if current is None or not _same_open_file(fd, current):
                raise PathGuardError("BaoStock budget file changed while opening")
            return fd
        except (OSError, PathGuardError, FreeMarketDataError) as exc:
            os.close(fd)
            if isinstance(exc, FreeMarketDataError):
                raise
            raise FreeMarketDataError(
                "BAOSTOCK_BUDGET_UNAVAILABLE", "BaoStock request budget file cannot be verified"
            ) from exc

    def _acquire_os_lock(
        self,
        fd: int,
        *,
        monotonic: Callable[[], float],
        sleeper: Callable[[float], None],
    ) -> None:
        started = monotonic()
        while True:
            try:
                _profile_lock(fd)
                return
            except ProfileLeaseError as exc:
                if exc.code != "PROFILE_IN_USE":
                    raise FreeMarketDataError(
                        "BAOSTOCK_GLOBAL_LOCK_UNAVAILABLE", "BaoStock cross-process lock failed"
                    ) from exc
                remaining = self._lock_wait_seconds - (monotonic() - started)
                if remaining <= 0:
                    raise FreeMarketDataError(
                        "BAOSTOCK_GLOBAL_LOCK_BUSY", "another BaoStock session still owns the shared lock"
                    ) from exc
                try:
                    sleeper(min(0.05, remaining))
                except Exception as sleep_exc:
                    raise FreeMarketDataError(
                        "BAOSTOCK_GLOBAL_LOCK_UNAVAILABLE", "BaoStock lock wait failed"
                    ) from sleep_exc
            except Exception as exc:
                raise FreeMarketDataError(
                    "BAOSTOCK_GLOBAL_LOCK_UNAVAILABLE", "BaoStock cross-process lock failed"
                ) from exc

    @contextmanager
    def session(
        self,
        *,
        request_count: int,
        clock: Callable[[], datetime],
        monotonic: Callable[[], float],
        sleeper: Callable[[float], None],
        min_interval_seconds: float,
    ):
        now_utc = _budget_utc(clock())
        local_day = now_utc.astimezone(SHANGHAI).date()
        path = self._path_for_use()
        fd = self._open_file(path)
        locked = False
        try:
            self._acquire_os_lock(fd, monotonic=monotonic, sleeper=sleeper)
            locked = True
            if os.fstat(fd).st_size == 0:
                # Match the existing ProfileLease initialization pattern:
                # create/initialize an empty shared lock file only after its
                # OS lock is held, so first-use callers cannot race.
                self._write_state(
                    fd,
                    path,
                    {
                        "schema": _BUDGET_SCHEMA,
                        "local_date": local_day.isoformat(),
                        "request_count": 0,
                        "next_request_at_utc": None,
                        "session_active": False,
                    },
                )
            state = self._read_state(fd, path)
            stored_day = date.fromisoformat(state["local_date"])
            if local_day < stored_day:
                raise FreeMarketDataError(
                    "BAOSTOCK_CLOCK_ROLLBACK", "Shanghai calendar date moved behind the saved quota date"
                )
            if local_day > stored_day:
                state["local_date"] = local_day.isoformat()
                state["request_count"] = 0
            if state["session_active"]:
                # The OS lock was free, so an earlier process no longer owns
                # the SDK session.  Keep its reserved calls charged and impose
                # a fresh cooldown before this session can make network calls.
                recovered_at = _budget_utc(clock()) + timedelta(seconds=min_interval_seconds)
                old_next = state["next_request_at_utc"]
                if old_next is None or datetime.fromisoformat(old_next) < recovered_at:
                    state["next_request_at_utc"] = recovered_at.isoformat(timespec="microseconds")
                state["session_active"] = False
                self._write_state(fd, path, state)
            if request_count < 0 or request_count > self._limit - state["request_count"]:
                raise FreeMarketDataError(
                    "BAOSTOCK_DAILY_REQUEST_LIMIT", "BaoStock daily request budget would be exceeded"
                )
            state["request_count"] += request_count
            state["session_active"] = True
            self._write_state(fd, path, state)
            locked_budget = _LockedRequestBudget(
                self,
                fd,
                path,
                state,
                remaining=request_count,
                clock=clock,
                monotonic=monotonic,
                sleeper=sleeper,
                min_interval_seconds=min_interval_seconds,
                limit=self._limit,
            )
            yield locked_budget
        finally:
            operation_failed = sys.exc_info()[0] is not None
            cleanup_error: Exception | None = None
            if locked:
                try:
                    _profile_unlock(fd)
                except Exception as exc:
                    cleanup_error = exc
            try:
                os.close(fd)
            except Exception as exc:
                cleanup_error = cleanup_error or exc
            if cleanup_error is not None and not operation_failed:
                raise FreeMarketDataError(
                    "BAOSTOCK_GLOBAL_LOCK_CLEANUP_FAILED", "BaoStock cross-process lock cleanup failed"
                ) from cleanup_error


class _LockedRequestBudget:
    def __init__(
        self,
        owner: _PersistentRequestBudget,
        fd: int,
        path: Path,
        state: dict[str, Any],
        *,
        remaining: int,
        clock: Callable[[], datetime],
        monotonic: Callable[[], float],
        sleeper: Callable[[float], None],
        min_interval_seconds: float,
        limit: int,
    ) -> None:
        self._owner = owner
        self._fd = fd
        self._path = path
        self._state = state
        self.remaining = remaining
        self._clock = clock
        self._monotonic = monotonic
        self._sleeper = sleeper
        self._min_interval_seconds = min_interval_seconds
        self._limit = limit
        self._last_request_started: float | None = None

    def _now_utc(self) -> datetime:
        return _budget_utc(self._clock())

    def _rollover(self, now: datetime) -> None:
        local_day = now.astimezone(SHANGHAI).date()
        stored_day = date.fromisoformat(self._state["local_date"])
        if local_day < stored_day:
            raise FreeMarketDataError(
                "BAOSTOCK_CLOCK_ROLLBACK", "Shanghai calendar date moved behind the saved quota date"
            )
        if local_day > stored_day:
            if self.remaining > self._limit:
                raise FreeMarketDataError(
                    "BAOSTOCK_DAILY_REQUEST_LIMIT", "remaining BaoStock session requests exceed the daily cap"
                )
            self._state["local_date"] = local_day.isoformat()
            # The earlier day's reservation remains burned.  Re-reserve all
            # still-planned calls on the new day before allowing them to run.
            self._state["request_count"] = self.remaining
            self._owner._write_state(self._fd, self._path, self._state)

    def before_network_call(self, *, cleanup: bool = False) -> None:
        if self.remaining <= 0:
            raise FreeMarketDataError("BAOSTOCK_BUDGET_INVALID", "no reserved BaoStock SDK call remains")
        try:
            now = self._now_utc()
            self._rollover(now)
            next_at = self._state["next_request_at_utc"]
            if next_at is not None:
                target = datetime.fromisoformat(next_at).astimezone(timezone.utc)
                wait_seconds = (target - now).total_seconds()
                if wait_seconds > max(60.0, self._min_interval_seconds * 10):
                    raise FreeMarketDataError(
                        "BAOSTOCK_CLOCK_ROLLBACK", "saved BaoStock request time is unexpectedly in the future"
                    )
                if wait_seconds > 0:
                    started = self._monotonic()
                    self._sleeper(wait_seconds)
                    after_sleep = self._now_utc()
                    if after_sleep < now or after_sleep < target:
                        if self._monotonic() - started < wait_seconds:
                            raise FreeMarketDataError(
                                "BAOSTOCK_RATE_LIMIT_CLOCK", "clock did not advance through the BaoStock cooldown"
                            )
                        raise FreeMarketDataError(
                            "BAOSTOCK_RATE_LIMIT_CLOCK", "BaoStock cooldown could not be confirmed"
                        )
                    now = after_sleep
                    self._rollover(now)
            self._state["next_request_at_utc"] = (
                now + timedelta(seconds=self._min_interval_seconds)
            ).isoformat(timespec="microseconds")
            self._owner._write_state(self._fd, self._path, self._state)
            self._last_request_started = self._monotonic()
            self.remaining -= 1
        except Exception:
            if not cleanup:
                raise
            # A reserved logout slot is kept even if a late state update fails.
            # The OS lock remains held through logout; an uncleared active marker
            # makes the next process perform the recovery cooldown before use.
            if self.remaining <= 0:
                raise
            if self._last_request_started is not None:
                elapsed = self._monotonic() - self._last_request_started
                if elapsed < self._min_interval_seconds:
                    self._sleeper(self._min_interval_seconds - elapsed)
            self.remaining -= 1

    def finish(self) -> None:
        self._state["session_active"] = False
        self._owner._write_state(self._fd, self._path, self._state)


_PERSISTENT_REQUEST_BUDGET = _PersistentRequestBudget()


class BaoStockAshareProvider:
    """Baostock-compatible daily data, restricted to display and research."""

    def __init__(
        self,
        *,
        client: Any | None = None,
        clock: Callable[[], datetime] | None = None,
        monotonic: Callable[[], float] | None = None,
        sleeper: Callable[[float], None] | None = None,
        _request_budget: _PersistentRequestBudget | None = None,
    ) -> None:
        self._client = client
        self._clock = clock or (lambda: datetime.now(SHANGHAI))
        self._monotonic = monotonic or _time.monotonic
        self._sleeper = sleeper or _time.sleep
        self._request_budget = _request_budget or _PERSISTENT_REQUEST_BUDGET

    @property
    def provider_id(self) -> str:
        return BAOSTOCK_PROVIDER_ID

    @property
    def provider_contract_id(self) -> str:
        return BAOSTOCK_CONTRACT_ID

    @property
    def capabilities(self) -> FreeDataCapabilities:
        return FreeDataCapabilities(
            display=True,
            research=True,
            paper_confirmation=False,
            reasons=(
                "BAOSTOCK_DAILY_HISTORY_ONLY",
                "BAOSTOCK_SUSPENDED_CLOSE_MAY_CARRY_FORWARD",
                "BAOSTOCK_PREVIOUS_CLOSE_MAY_BE_EX_RIGHTS_REFERENCE",
                "BAOSTOCK_CORPORATE_ACTION_EVENT_COVERAGE_UNVERIFIED",
                "PAPER_CONFIRMATION_NOT_QUALIFIED",
            ),
            data_domains=("historical_daily_bars",),
            delay_label=(
                f"daily history usually enters after {BAOSTOCK_DAILY_AVAILABLE_AFTER:%H:%M} "
                "Asia/Shanghai; row availability timestamp unknown; not real-time"
            ),
        )

    def _sdk(self) -> Any:
        if self._client is not None:
            return self._client
        try:
            self._client = importlib.import_module("baostock")
        except (ImportError, ModuleNotFoundError) as exc:
            raise FreeMarketDataError(
                "BAOSTOCK_CLIENT_MISSING",
                "install the optional BaoStock Python SDK to use this data source",
            ) from exc
        return self._client

    def _now(self) -> datetime:
        now = self._clock()
        if not isinstance(now, datetime) or now.tzinfo is None:
            raise FreeMarketDataError("BAOSTOCK_CLOCK_INVALID", "clock must return a timezone-aware datetime")
        return now.astimezone(SHANGHAI)

    def fetch_daily(
        self,
        symbols: tuple[str, ...] | list[str],
        *,
        begin: str,
        end: str,
        adjusted: bool = False,
    ) -> tuple[DailyQuote, ...]:
        if not isinstance(adjusted, bool):
            raise FreeMarketDataError("FREE_DATA_ADJUSTMENT_INVALID", "adjusted must be a boolean")
        if not symbols:
            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be non-empty")
        identities = tuple(_symbol_identity(symbol) for symbol in symbols)
        if len(set(identities)) != len(identities):
            raise FreeMarketDataError("SECURITY_SCOPE_INVALID", "symbols must be unique")
        begin_day = _as_date(begin, "begin")
        end_day = _as_date(end, "end")
        if end_day < begin_day:
            raise FreeMarketDataError("FREE_DATA_DATE_RANGE_INVALID", "end precedes begin")

        sdk_symbols = tuple((code, exchange, f"{exchange.lower()}.{code}")
                            for code, exchange in identities)
        expected_adjustment = "2" if adjusted else "3"
        adjustment_label = (
            "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2" if adjusted else "RAW_BAOSTOCK_UNADJUSTED_3"
        )

        # BaoStock's SDK owns a module-level connection.  Lock across every
        # instance, and keep the full session serial so another caller cannot
        # log in while a query or logout is still in progress.
        with _PROCESS_SESSION_LOCK:
            sdk = self._sdk()
            with self._request_budget.session(
                request_count=len(sdk_symbols) + 2,
                clock=self._clock,
                monotonic=self._monotonic,
                sleeper=self._sleeper,
                min_interval_seconds=BAOSTOCK_MIN_REQUEST_INTERVAL_SECONDS,
            ) as budget:
                login_attempted = False
                logout_confirmed = False
                operation_error: Exception | None = None
                try:
                    budget.before_network_call()
                    login_attempted = True
                    try:
                        login_result = sdk.login()
                    except Exception as exc:
                        raise FreeMarketDataError(
                            "BAOSTOCK_LOGIN_FAILED", "BaoStock session could not be opened"
                        ) from exc
                    if str(getattr(login_result, "error_code", "")) != "0":
                        raise FreeMarketDataError(
                            "BAOSTOCK_LOGIN_FAILED", "BaoStock session could not be opened"
                        )

                    quotes: list[DailyQuote] = []
                    seen: set[tuple[str, date]] = set()
                    for code, exchange, sdk_symbol in sdk_symbols:
                        budget.before_network_call()
                        try:
                            result = sdk.query_history_k_data_plus(
                                sdk_symbol,
                                ",".join(_BAOSTOCK_FIELDS),
                                start_date=begin,
                                end_date=end,
                                frequency="d",
                                adjustflag=expected_adjustment,
                            )
                            response_rows = _result_rows(result)
                        except FreeMarketDataError:
                            raise
                        except Exception as exc:
                            raise FreeMarketDataError(
                                "BAOSTOCK_UPSTREAM_UNAVAILABLE",
                                "BaoStock daily history request failed",
                            ) from exc
                        for raw in response_rows:
                            row_code = raw.get("code", "").strip().lower()
                            if row_code != sdk_symbol:
                                raise FreeMarketDataError(
                                    "FREE_DATA_SECURITY_MISMATCH",
                                    "BaoStock response does not match the requested security",
                                )
                            raw_date = raw.get("date", "").strip()
                            row_day = _as_date(raw_date, "BaoStock row date")
                            if not begin_day <= row_day <= end_day:
                                raise FreeMarketDataError(
                                    "FREE_DATA_DATE_OUT_OF_RANGE",
                                    "BaoStock returned a row outside the requested date range",
                                )
                            key = (code, row_day)
                            if key in seen:
                                raise FreeMarketDataError(
                                    "FREE_DATA_DUPLICATE_ROW",
                                    f"BaoStock returned duplicate daily history for {code} {raw_date}",
                                )
                            seen.add(key)

                            open_price = _decimal(raw.get("open"), "open")
                            high = _decimal(raw.get("high"), "high")
                            low = _decimal(raw.get("low"), "low")
                            close = _decimal(raw.get("close"), "close")
                            if low > min(open_price, close) or high < max(open_price, close) or low > high:
                                raise FreeMarketDataError(
                                    "FREE_DATA_OHLC_INVALID", "BaoStock OHLC range is invalid"
                                )
                            volume = _volume(raw.get("volume"))
                            if raw.get("adjustflag", "").strip() != expected_adjustment:
                                raise FreeMarketDataError(
                                    "FREE_DATA_ADJUSTMENT_MISMATCH",
                                    "BaoStock response adjustment does not match the request",
                                )

                            raw_row = json.dumps(
                                {field: raw.get(field, "") for field in _BAOSTOCK_FIELDS},
                                ensure_ascii=False,
                                sort_keys=True,
                                separators=(",", ":"),
                            ).encode("utf-8")
                            raw_hash = hashlib.sha256(raw_row).hexdigest()
                            status = raw.get("tradestatus") or "UNKNOWN"
                            preclose = raw.get("preclose") or "UNKNOWN"
                            # Keep status/reference data attached as descriptive
                            # provenance.  It never raises Paper capability.
                            upstream = json.dumps(
                                {
                                    "provider": BAOSTOCK_PROVIDER_ID,
                                    "tradestatus": status,
                                    "preclose": preclose,
                                    "adjustflag": expected_adjustment,
                                },
                                ensure_ascii=False,
                                sort_keys=True,
                                separators=(",", ":"),
                            )
                            quotes.append(
                                DailyQuote(
                                    instrument_id=_instrument_id(f"{code}.{exchange}"),
                                    symbol=code,
                                    # The history API has no stock name field; keep
                                    # the stable security code instead of inventing
                                    # a localized name or making an extra lookup.
                                    name=code,
                                    trade_date=row_day,
                                    open=open_price,
                                    high=high,
                                    low=low,
                                    close=close,
                                    volume=volume,
                                    adjustment=adjustment_label,
                                    source="BAOSTOCK",
                                    provider_id=self.provider_id,
                                    provider_contract_id=self.provider_contract_id,
                                    upstream=upstream,
                                    # BaoStock history rows provide the trading
                                    # date, not a row-level ingestion timestamp.
                                    source_available_at=None,
                                    raw_row_sha256=raw_hash,
                                    amount_cny=(None if not raw.get("amount", "").strip()
                                                else _decimal(raw["amount"], "amount")),
                                    # The SDK exposes the selected field row,
                                    # but not original transport response bytes.
                                    source_row_json=raw_row.decode("utf-8"),
                                )
                            )
                    return tuple(sorted(quotes, key=lambda quote: (quote.symbol, quote.trade_date)))
                except Exception as exc:
                    operation_error = exc
                    raise
                finally:
                    cleanup_error: Exception | None = None
                    if login_attempted:
                        try:
                            budget.before_network_call(cleanup=True)
                            logout_result = sdk.logout()
                            if str(getattr(logout_result, "error_code", "")) == "0":
                                logout_confirmed = True
                            else:
                                cleanup_error = FreeMarketDataError(
                                    "BAOSTOCK_LOGOUT_FAILED",
                                    "BaoStock session cleanup was not confirmed",
                                )
                        except Exception as exc:
                            cleanup_error = exc if isinstance(exc, FreeMarketDataError) else FreeMarketDataError(
                                "BAOSTOCK_LOGOUT_FAILED", "BaoStock session cleanup failed"
                            )
                        if logout_confirmed:
                            try:
                                budget.finish()
                            except Exception as exc:
                                cleanup_error = cleanup_error or exc
                    if cleanup_error is not None and operation_error is None:
                        raise cleanup_error


# Keep the package spelling available for callers that use the SDK's exact
# camel-case brand name, while the class above follows the module conventions.
BaostockAshareProvider = BaoStockAshareProvider
