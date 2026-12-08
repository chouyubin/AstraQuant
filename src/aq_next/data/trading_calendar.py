"""A minimal, sourced trading-calendar producer.

Why this exists
---------------
``trading_days`` was a value the *user* had to declare.  Hashing it correctly
never turned it into a real exchange calendar: a schedule built from natural
weekdays would happily schedule research on National Day.  This module produces
the calendar from a named source instead, records where it came from and how
far it reaches, and keeps everything outside that range explicitly UNKNOWN.

What it deliberately does not do
--------------------------------
* It does not guess.  Weekends are not removed by arithmetic; the days come
  from the source.  A missing quote for one instrument never implies the whole
  exchange was closed -- quote data is not consulted at all.
* It does not claim more coverage than it verified.  ``is_trading_day`` answers
  ``None`` (UNKNOWN) outside the recorded range rather than ``False``.
* It does not decide sellability.  A trading day is not a settlement date; the
  settlement rule belongs to the applicable contract.

Source grades are recorded and are independent of the binding digest: a
synthetic test fixture, a user-declared list and a source-verified calendar are
different things and must stay distinguishable.
"""

from __future__ import annotations

# ``importlib.reload`` reuses this module dictionary.  Publish a new lifecycle
# token before the first fallible project import, while retaining the condition
# and active-operation counts used by instances and methods from older loads.
if "_MODULE_LIFECYCLE_CONDITION" not in globals():
    import threading as _module_lifecycle_threading

    _MODULE_LIFECYCLE_THREADING = _module_lifecycle_threading
    _MODULE_LIFECYCLE_CONDITION = _module_lifecycle_threading.Condition(
        _module_lifecycle_threading.RLock(),
    )
    _MODULE_LIFECYCLE_ACTIVE_BY_THREAD: dict[int, int] = {}
    _MODULE_LIFECYCLE_ACTIVE_COUNT = 0
    _MODULE_LIFECYCLE_RELOAD_PENDING = False
    _MODULE_LIFECYCLE_READY = False
    _MODULE_LIFECYCLE_TOKEN = object()

with _MODULE_LIFECYCLE_CONDITION:
    _lifecycle_thread_id = _MODULE_LIFECYCLE_THREADING.get_ident()
    if _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(_lifecycle_thread_id, 0):
        raise RuntimeError("CALENDAR_OWNER_RELOAD_DURING_ACTIVE_SCOPE")
    _MODULE_LIFECYCLE_RELOAD_PENDING = True
    _MODULE_LIFECYCLE_CONDITION.notify_all()
    while _MODULE_LIFECYCLE_ACTIVE_COUNT:
        _MODULE_LIFECYCLE_CONDITION.wait()
    _MODULE_LIFECYCLE_TOKEN = object()
    _MODULE_LIFECYCLE_READY = False
    _MODULE_LIFECYCLE_RELOAD_PENDING = False
    _MODULE_LIFECYCLE_CONDITION.notify_all()

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from functools import wraps
import hashlib
import json
from pathlib import Path
import re
import secrets
import sys
import tempfile
import threading
import time
from typing import Any, Callable, Iterable, Iterator, Mapping, Sequence
import weakref

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.providers.secret_store import atomic_write

CALENDAR_SCHEMA = "AQN-TRADING-CALENDAR/1"
CACHE_FILE_NAME = "trading-calendar.json"

#: How the days were obtained.  Ordered from least to most authoritative; the
#: grade is recorded on every calendar so a consumer can refuse to treat a
#: synthetic fixture as a verified exchange calendar.
GRADE_SYNTHETIC_TEST = "SYNTHETIC_TEST"
GRADE_USER_DECLARED = "USER_DECLARED"
GRADE_SOURCE_VERIFIED = "SOURCE_VERIFIED"

SOURCE_AKSHARE_SINA = "akshare-tool-trade-date-hist-sina"
_CALENDAR_WORKER_SCHEMA = "AQN-SINA-TRADING-CALENDAR-WORKER/1"
_CALENDAR_WORKER_MAX_REQUEST_BYTES = 4 * 1024
_CALENDAR_WORKER_MAX_RESULT_BYTES = 1024 * 1024
_CALENDAR_WORKER_MAX_DAYS = 50_000
_CALENDAR_WORKER_WALL_SECONDS = 30.0
_CALENDAR_WORKER_ERRORS = frozenset({
    "CALENDAR_CLIENT_IMPORT_FAILED", "CALENDAR_FETCH_FAILED", "CALENDAR_FETCH_EMPTY",
    "CALENDAR_DATE_INVALID", "CALENDAR_EMPTY", "CALENDAR_WORKER_FAILED",
    "CALENDAR_WORKER_REQUEST_INVALID",
})

SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")


class TradingCalendarError(RuntimeError):
    """A calendar failure carrying a stable machine-readable code."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


@contextmanager
def _calendar_module_lifecycle_scope(owner: object | None = None) -> Iterator[object]:
    """Keep this exact module load alive across one owner operation or pin."""
    global _MODULE_LIFECYCLE_ACTIVE_COUNT
    thread_id = _MODULE_LIFECYCLE_THREADING.get_ident()
    condition = _MODULE_LIFECYCLE_CONDITION
    with condition:
        depth = _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(thread_id, 0)
        if depth == 0 and _MODULE_LIFECYCLE_RELOAD_PENDING:
            raise TradingCalendarError("CALENDAR_OWNER_MODULE_RELOADING")
        if depth == 0 and not _MODULE_LIFECYCLE_READY:
            raise TradingCalendarError("CALENDAR_OWNER_MODULE_UNAVAILABLE")
        if owner is not None:
            if getattr(type(owner), "_config6_lifecycle_token", None) is not _MODULE_LIFECYCLE_TOKEN:
                raise TradingCalendarError("CALENDAR_OWNER_MODULE_STALE")
            owner_token = getattr(owner, "_config6_lifecycle_token", None)
            if owner_token is not None and owner_token is not _MODULE_LIFECYCLE_TOKEN:
                raise TradingCalendarError("CALENDAR_OWNER_MODULE_STALE")
        _MODULE_LIFECYCLE_ACTIVE_BY_THREAD[thread_id] = depth + 1
        _MODULE_LIFECYCLE_ACTIVE_COUNT += 1
        token = _MODULE_LIFECYCLE_TOKEN
    try:
        yield token
    finally:
        with condition:
            remaining = _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.get(thread_id, 0) - 1
            if remaining:
                _MODULE_LIFECYCLE_ACTIVE_BY_THREAD[thread_id] = remaining
            else:
                _MODULE_LIFECYCLE_ACTIVE_BY_THREAD.pop(thread_id, None)
            _MODULE_LIFECYCLE_ACTIVE_COUNT -= 1
            condition.notify_all()


def _calendar_lifecycle_method(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        with _calendar_module_lifecycle_scope(self):
            return method(self, *args, **kwargs)
    return wrapped


def _calendar_lifecycle_context(method):
    @wraps(method)
    @contextmanager
    def wrapped(self, *args, **kwargs):
        with _calendar_module_lifecycle_scope(self):
            with method(self, *args, **kwargs) as value:
                yield value
    return wrapped


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"))


def _as_date(value: Any, field: str) -> date:
    if isinstance(value, datetime):
        return value.astimezone(SHANGHAI).date()
    if isinstance(value, date):
        return value
    if type(value) is str:
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise TradingCalendarError("CALENDAR_DATE_INVALID", field) from exc
    raise TradingCalendarError("CALENDAR_DATE_INVALID", field)


@dataclass(frozen=True)
class TradingCalendar:
    """One sourced calendar for one market, with its verified coverage."""

    market: str
    calendar_id: str
    source: str
    source_grade: str
    coverage_start: str
    coverage_end: str
    acquired_at: str
    content_version: str
    days: tuple[str, ...]
    schema: str = CALENDAR_SCHEMA

    def __post_init__(self) -> None:
        if self.source_grade not in {
            GRADE_SYNTHETIC_TEST, GRADE_USER_DECLARED, GRADE_SOURCE_VERIFIED
        }:
            raise TradingCalendarError("CALENDAR_GRADE_INVALID", self.source_grade)
        if not self.days:
            raise TradingCalendarError("CALENDAR_EMPTY")
        if list(self.days) != sorted(self.days):
            raise TradingCalendarError("CALENDAR_NOT_ORDERED")
        if len(set(self.days)) != len(self.days):
            raise TradingCalendarError("CALENDAR_DUPLICATE_DAY")
        if self.days[0] != self.coverage_start or self.days[-1] != self.coverage_end:
            # Coverage is the verified span; the endpoints are trading days by
            # construction, so a mismatch means the record was assembled wrong.
            raise TradingCalendarError("CALENDAR_COVERAGE_INCONSISTENT")

    def covers(self, day: date | str) -> bool:
        target = _as_date(day, "day").isoformat()
        return self.coverage_start <= target <= self.coverage_end

    def is_trading_day(self, day: date | str) -> bool | None:
        """``True``/``False`` inside the verified range, ``None`` (UNKNOWN) outside.

        Returning ``None`` rather than ``False`` is the point: an unverified
        range must not be silently reported as a holiday.
        """
        target = _as_date(day, "day").isoformat()
        if not self.covers(target):
            return None
        return target in set(self.days)

    def days_within(self, start: date | str, end: date | str) -> tuple[str, ...]:
        """Trading days in ``[start, end]``; refuses any unverified span."""
        first = _as_date(start, "start").isoformat()
        last = _as_date(end, "end").isoformat()
        if first > last:
            raise TradingCalendarError("CALENDAR_WINDOW_INVALID")
        if not self.covers(first) or not self.covers(last):
            raise TradingCalendarError(
                "CALENDAR_OUTSIDE_VERIFIED_COVERAGE",
                f"{first}..{last} not inside {self.coverage_start}..{self.coverage_end}",
            )
        return tuple(day for day in self.days if first <= day <= last)

    def body(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "market": self.market,
            "calendar_id": self.calendar_id,
            "source": self.source,
            "source_grade": self.source_grade,
            "coverage_start": self.coverage_start,
            "coverage_end": self.coverage_end,
            "acquired_at": self.acquired_at,
            "content_version": self.content_version,
            "days": list(self.days),
        }

    @classmethod
    def from_body(cls, body: Mapping[str, Any]) -> "TradingCalendar":
        if type(body) is not dict and not isinstance(body, Mapping):
            raise TradingCalendarError("CALENDAR_FILE_INVALID")
        if body.get("schema") != CALENDAR_SCHEMA:
            raise TradingCalendarError("CALENDAR_SCHEMA_UNSUPPORTED", str(body.get("schema")))
        try:
            calendar = cls(
                market=str(body["market"]),
                calendar_id=str(body["calendar_id"]),
                source=str(body["source"]),
                source_grade=str(body["source_grade"]),
                coverage_start=str(body["coverage_start"]),
                coverage_end=str(body["coverage_end"]),
                acquired_at=str(body["acquired_at"]),
                content_version=str(body["content_version"]),
                days=tuple(str(day) for day in body["days"]),
            )
        except KeyError as exc:
            raise TradingCalendarError("CALENDAR_FILE_INVALID", str(exc)) from exc
        if calendar.content_version != content_version_of(calendar.days):
            raise TradingCalendarError("CALENDAR_CONTENT_VERSION_MISMATCH")
        return calendar


def content_version_of(days: Iterable[str]) -> str:
    """Content hash of the day list -- the calendar's own version identity."""
    return hashlib.sha256(_canonical(list(days)).encode("utf-8")).hexdigest()


def build_calendar(
    *,
    days: Sequence[Any],
    market: str,
    calendar_id: str,
    source: str,
    source_grade: str,
    acquired_at: str,
) -> TradingCalendar:
    """Assemble a calendar from raw days, keeping only what was verified."""
    normalized = sorted({_as_date(day, "days").isoformat() for day in days})
    if not normalized:
        raise TradingCalendarError("CALENDAR_EMPTY")
    return TradingCalendar(
        market=market,
        calendar_id=calendar_id,
        source=source,
        source_grade=source_grade,
        coverage_start=normalized[0],
        coverage_end=normalized[-1],
        acquired_at=acquired_at,
        content_version=content_version_of(normalized),
        days=tuple(normalized),
    )


def _fetch_akshare_sina_calendar_direct() -> tuple[str, ...]:
    """Private child-only call to Sina's published A-share trading dates."""
    try:
        import akshare
    except Exception as exc:  # noqa: BLE001 - surfaced as a stable calendar code
        raise TradingCalendarError("CALENDAR_CLIENT_IMPORT_FAILED") from exc
    try:
        from aq_next.data.market_transport import call_akshare_market

        frame = call_akshare_market(akshare.tool_trade_date_hist_sina)
        column = frame["trade_date"]
    except Exception as exc:  # noqa: BLE001
        raise TradingCalendarError("CALENDAR_FETCH_FAILED", type(exc).__name__) from exc
    days = [value.isoformat() if hasattr(value, "isoformat") else str(value) for value in column]
    if not days:
        raise TradingCalendarError("CALENDAR_FETCH_EMPTY")
    return tuple(days)


def _calendar_worker_result(*, ok: bool, days: Sequence[str] = (), error_code: str | None = None) -> dict[str, Any]:
    return {
        "schema": _CALENDAR_WORKER_SCHEMA,
        "ok": ok,
        "source": SOURCE_AKSHARE_SINA,
        "days": list(days),
        "error_code": error_code,
    }


def _worker_json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate worker JSON key")
        result[key] = value
    return result


def worker_main(argv: list[str]) -> int:
    """Internal desktop child for one bounded source-calendar request."""
    if len(argv) != 2:
        return 2
    request_path, result_path = (Path(value) for value in argv)
    error_code = None
    days: tuple[str, ...] = ()
    try:
        if request_path.stat().st_size > _CALENDAR_WORKER_MAX_REQUEST_BYTES:
            raise TradingCalendarError("CALENDAR_WORKER_REQUEST_INVALID")
        try:
            request = json.loads(
                request_path.read_text(encoding="utf-8"), object_pairs_hook=_worker_json_object
            )
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise TradingCalendarError("CALENDAR_WORKER_REQUEST_INVALID") from exc
        if type(request) is not dict or request != {"schema": _CALENDAR_WORKER_SCHEMA}:
            raise TradingCalendarError("CALENDAR_WORKER_REQUEST_INVALID")
        raw_days = _fetch_akshare_sina_calendar_direct()
        normalized = tuple(sorted({_as_date(value, "days").isoformat() for value in raw_days}))
        if not 1 <= len(normalized) <= _CALENDAR_WORKER_MAX_DAYS:
            raise TradingCalendarError("CALENDAR_FETCH_EMPTY")
        days = normalized
        result = _calendar_worker_result(ok=True, days=days)
    except TradingCalendarError as exc:
        error_code = exc.code if exc.code in _CALENDAR_WORKER_ERRORS else "CALENDAR_WORKER_FAILED"
        result = _calendar_worker_result(ok=False, error_code=error_code)
    except Exception:
        result = _calendar_worker_result(ok=False, error_code="CALENDAR_WORKER_FAILED")
    try:
        encoded = json.dumps(
            result, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("ascii")
        if len(encoded) > _CALENDAR_WORKER_MAX_RESULT_BYTES:
            encoded = json.dumps(
                _calendar_worker_result(ok=False, error_code="CALENDAR_WORKER_FAILED"),
                ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            ).encode("ascii")
        result_path.write_bytes(encoded)
    except OSError:
        return 2
    return 0


def _validated_calendar_worker_result(raw: bytes) -> tuple[str, ...]:
    if not raw or len(raw) > _CALENDAR_WORKER_MAX_RESULT_BYTES:
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
    try:
        result = json.loads(raw.decode("utf-8"), object_pairs_hook=_worker_json_object)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID") from exc
    if (type(result) is not dict
            or set(result) != {"schema", "ok", "source", "days", "error_code"}
            or result.get("schema") != _CALENDAR_WORKER_SCHEMA
            or result.get("source") != SOURCE_AKSHARE_SINA
            or type(result.get("ok")) is not bool
            or type(result.get("days")) is not list):
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
    if result["ok"] is not True:
        if (result["days"] != [] or type(result.get("error_code")) is not str
                or result["error_code"] not in _CALENDAR_WORKER_ERRORS):
            raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
        raise TradingCalendarError(result["error_code"])
    if result.get("error_code") is not None:
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
    days = result["days"]
    if not 1 <= len(days) <= _CALENDAR_WORKER_MAX_DAYS:
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
    parsed: list[str] = []
    for value in days:
        if type(value) is not str or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
            raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
        try:
            if date.fromisoformat(value).isoformat() != value:
                raise ValueError
        except ValueError as exc:
            raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID") from exc
        parsed.append(value)
    if parsed != sorted(set(parsed)):
        raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
    return tuple(parsed)


def fetch_akshare_sina_calendar() -> tuple[str, ...]:
    """Fetch the production calendar in one killable child with a hard deadline."""
    from aq_next.data.sina_minute_worker import _run_worker_process, _worker_environment

    started = time.monotonic()
    deadline = started + _CALENDAR_WORKER_WALL_SECONDS
    request = {"schema": _CALENDAR_WORKER_SCHEMA}
    encoded_request = json.dumps(
        request, ensure_ascii=True, sort_keys=True, separators=(",", ":")
    ).encode("ascii")
    if len(encoded_request) > _CALENDAR_WORKER_MAX_REQUEST_BYTES:
        raise TradingCalendarError("CALENDAR_WORKER_REQUEST_INVALID")
    frozen = bool(getattr(sys, "frozen", False))
    worker_args = (
        ["--aqn-internal-trading-calendar-worker"]
        if frozen else ["-m", "aq_next.desktop", "--aqn-internal-trading-calendar-worker"]
    )
    command_prefix = [sys.executable, *worker_args]
    environment = _worker_environment(frozen=frozen)
    try:
        with tempfile.TemporaryDirectory(prefix="aqn-calendar-") as directory:
            request_path = Path(directory) / "request.json"
            result_path = Path(directory) / "result.json"
            request_path.write_bytes(encoded_request)
            if time.monotonic() >= deadline:
                raise TradingCalendarError("CALENDAR_WORKER_TIMEOUT")
            try:
                return_code = _run_worker_process(
                    [*command_prefix, str(request_path), str(result_path)],
                    deadline=deadline, environment=environment,
                )
            except Exception as exc:
                code = getattr(exc, "code", "")
                if code == "FREE_DATA_INTRADAY_TIMEOUT":
                    raise TradingCalendarError("CALENDAR_WORKER_TIMEOUT") from exc
                raise TradingCalendarError("CALENDAR_WORKER_UNAVAILABLE") from exc
            if time.monotonic() >= deadline:
                raise TradingCalendarError("CALENDAR_WORKER_TIMEOUT")
            if return_code != 0 or not result_path.is_file():
                raise TradingCalendarError("CALENDAR_WORKER_FAILED")
            try:
                if result_path.stat().st_size > _CALENDAR_WORKER_MAX_RESULT_BYTES:
                    raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID")
                raw = result_path.read_bytes()
            except OSError as exc:
                raise TradingCalendarError("CALENDAR_WORKER_RESULT_INVALID") from exc
            days = _validated_calendar_worker_result(raw)
            if time.monotonic() >= deadline:
                raise TradingCalendarError("CALENDAR_WORKER_TIMEOUT")
            return days
    except TradingCalendarError:
        raise
    except OSError as exc:
        raise TradingCalendarError("CALENDAR_WORKER_UNAVAILABLE") from exc


class TradingCalendarProducer:
    """Fetch-and-cache calendar producer for one market."""

    _config6_lifecycle_token = _MODULE_LIFECYCLE_TOKEN

    @_calendar_lifecycle_method
    def __init__(
        self,
        profile: Path,
        *,
        profile_lease: ProfileLease,
        market: str = "CN",
        calendar_id: str = "CN-EXCHANGE-SSE",
        source: str = SOURCE_AKSHARE_SINA,
        fetch: Callable[[], Sequence[Any]] = fetch_akshare_sina_calendar,
        clock: Callable[[], Any] | None = None,
        directory_provider: object | None = None,
    ) -> None:
        self._config6_lifecycle_token = _MODULE_LIFECYCLE_TOKEN
        self.profile = Path(profile)
        if type(profile_lease) is not ProfileLease:
            raise TradingCalendarError("CALENDAR_PROFILE_LEASE_REQUIRED")
        self._profile_lease = profile_lease
        try:
            self._profile_store_target = bind_profile_store_target(
                profile_lease,
                self.profile / CACHE_FILE_NAME,
                profile_root=self.profile,
            )
        except Exception as exc:
            raise TradingCalendarError("CALENDAR_PROFILE_LEASE_INVALID") from exc
        self._market = market
        self._calendar_id = calendar_id
        self._source = source
        self._fetch = fetch
        self._clock = clock or (lambda: datetime.now(SHANGHAI))
        if directory_provider is None:
            from aq_next.data.official_ashare_directory import (
                OfficialAshareDirectoryProvider,
            )

            directory_provider = OfficialAshareDirectoryProvider()
        self._config6_directory_provider = directory_provider
        self._config6_directory_provider_issued = directory_provider
        self._config6_lock = threading.RLock()
        self._config6_owner_nonce = secrets.token_hex(32)
        self._config6_generation = 0
        self._config6_last_state_digest: str | None = None
        self._config6_pin_depth: dict[int, int] = {}
        self._config6_mutation_depth: dict[int, int] = {}
        self._config6_observations = weakref.WeakKeyDictionary()

    @property
    def market(self) -> str:
        return self._market

    @market.setter
    def market(self, value: str) -> None:
        self._set_config6_identity("_market", value)

    @property
    def calendar_id(self) -> str:
        return self._calendar_id

    @calendar_id.setter
    def calendar_id(self, value: str) -> None:
        self._set_config6_identity("_calendar_id", value)

    @property
    def source(self) -> str:
        return self._source

    @source.setter
    def source(self, value: str) -> None:
        self._set_config6_identity("_source", value)

    @_calendar_lifecycle_method
    def _set_config6_identity(self, field: str, value: object) -> None:
        if not hasattr(self, "_config6_lock"):
            setattr(self, field, value)
            return
        with self._config6_mutation_scope():
            if getattr(self, field) != value:
                setattr(self, field, value)
                self._config6_mark_changed_locked()

    @_calendar_lifecycle_context
    @contextmanager
    def _config6_mutation_scope(self) -> Iterator[None]:
        thread_id = threading.get_ident()
        self._config6_lock.acquire()
        if self._config6_pin_depth.get(thread_id, 0):
            self._config6_lock.release()
            raise TradingCalendarError("CALENDAR_OWNER_MUTATION_PINNED")
        self._config6_mutation_depth[thread_id] = (
            self._config6_mutation_depth.get(thread_id, 0) + 1
        )
        try:
            yield None
        finally:
            remaining = self._config6_mutation_depth.get(thread_id, 0) - 1
            if remaining:
                self._config6_mutation_depth[thread_id] = remaining
            else:
                self._config6_mutation_depth.pop(thread_id, None)
            self._config6_lock.release()

    def _config6_mark_changed_locked(self) -> None:
        if self._config6_generation < 1:
            self._config6_generation = 1
        else:
            self._config6_generation += 1
        self._config6_last_state_digest = None

    def _config6_read_cache_locked(
        self,
    ) -> tuple[TradingCalendar | None, str | None, str | None]:
        """Read one cache record under the caller's exact Lease path scope."""
        path = self.cache_path
        try:
            if not path.is_file():
                return None, None, None
            raw = path.read_bytes()
        except OSError:
            return None, None, "CALENDAR_CACHE_UNREADABLE"
        raw_digest = hashlib.sha256(raw).hexdigest()
        try:
            body = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None, raw_digest, "CALENDAR_CACHE_UNREADABLE"
        try:
            calendar = TradingCalendar.from_body(body)
        except TradingCalendarError as exc:
            return None, raw_digest, exc.code
        return calendar, raw_digest, None

    def _config6_issued_directory_provider_locked(
        self,
    ) -> tuple[object | None, str | None, str | None]:
        """Return only an exact issued directory owner bound to this lease."""
        provider = self._config6_directory_provider
        if provider is not self._config6_directory_provider_issued:
            return None, None, "CALENDAR_DIRECTORY_PROVIDER_UNSUPPORTED"
        from aq_next.data.official_ashare_directory import (
            OfficialAshareDirectoryProvider,
        )

        if type(provider) is OfficialAshareDirectoryProvider:
            return provider, "OFFICIAL_SH_SZ", None
        try:
            from aq_next.data.four_board_directory import (
                FourBoardDirectoryProvider,
            )
        except (ImportError, ModuleNotFoundError):
            return None, None, "CALENDAR_DIRECTORY_PROVIDER_UNSUPPORTED"
        if type(provider) is not FourBoardDirectoryProvider:
            return None, None, "CALENDAR_DIRECTORY_PROVIDER_UNSUPPORTED"
        try:
            from aq_next.data.source_settings import DataSourceSettings

            settings = object.__getattribute__(provider, "_settings")
            settings_lease = object.__getattribute__(settings, "_profile_lease")
        except (AttributeError, TypeError):
            return None, None, "CALENDAR_DIRECTORY_PROFILE_LEASE_MISMATCH"
        if (
            type(settings) is not DataSourceSettings
            or settings_lease is not self._profile_lease
        ):
            return None, None, "CALENDAR_DIRECTORY_PROFILE_LEASE_MISMATCH"
        return provider, "FOUR_BOARD", None

    def _config6_pair_snapshot_locked(
        self,
        directory_snapshot: tuple[str, int, str, bool, str | None] | None,
    ) -> tuple[str, bool, tuple[tuple[str, str], ...]]:
        """Capture calendar/directory facts while both exact owner fences are held."""
        from aq_next.paper_account_config import _DERIVATION_HORIZON_DAYS

        calendar_before = self._config6_read_cache_locked()
        calendar_after = self._config6_read_cache_locked()
        calendar, cache_digest, read_error = calendar_after
        blockers: list[tuple[str, str]] = []
        cache_stable = calendar_before == calendar_after
        if not cache_stable:
            blockers.append(("CALENDAR", "CALENDAR_CACHE_CHANGED_DURING_SNAPSHOT"))
        elif read_error is not None:
            blockers.append(("CALENDAR", read_error))
        elif calendar is None:
            blockers.append(("CALENDAR", "NO_CALENDAR"))

        identity_valid = (
            type(self.market) is str and self.market == "CN"
            and type(self.calendar_id) is str
            and self.calendar_id == "CN-EXCHANGE-SSE"
            and type(self.source) is str
            and self.source == SOURCE_AKSHARE_SINA
        )
        if calendar is not None and cache_stable and read_error is None:
            if calendar.source_grade != GRADE_SOURCE_VERIFIED:
                blockers.append(("CALENDAR", "CALENDAR_SOURCE_GRADE_NOT_VERIFIED"))
            elif not identity_valid or not self._cache_matches_source(calendar):
                blockers.append(("CALENDAR", "CALENDAR_CACHE_SOURCE_MISMATCH"))
            elif len(calendar.days) < _DERIVATION_HORIZON_DAYS:
                blockers.append(("CALENDAR", "CALENDAR_COVERAGE_INSUFFICIENT"))
        elif not identity_valid and not any(owner == "CALENDAR" for owner, _ in blockers):
            blockers.append(("CALENDAR", "CALENDAR_SOURCE_IDENTITY_UNSUPPORTED"))

        provider, _provider_kind, provider_error = (
            self._config6_issued_directory_provider_locked()
        )
        directory_ready = False
        directory_nonce: str | None = None
        directory_generation: int | None = None
        directory_digest: str | None = None
        directory_blocker: str | None = None
        if provider is None:
            directory_blocker = provider_error or "CALENDAR_DIRECTORY_PROVIDER_UNSUPPORTED"
        elif directory_snapshot is None:
            directory_blocker = "DIRECTORY_SOURCE_UNAVAILABLE"
        else:
            (
                directory_nonce, directory_generation, directory_digest,
                directory_ready, directory_blocker,
            ) = directory_snapshot
        if not directory_ready:
            blockers.append(("CALENDAR", directory_blocker or "DIRECTORY_SOURCE_UNAVAILABLE"))

        payload = {
            "profile_store_target": str(self.cache_path),
            "calendar_owner_identity": {
                "market": self.market if type(self.market) is str else None,
                "calendar_id": self.calendar_id if type(self.calendar_id) is str else None,
                "source": self.source if type(self.source) is str else None,
                "supported": identity_valid,
            },
            "calendar_cache_sha256": cache_digest,
            "calendar": calendar.body() if calendar is not None else None,
            "calendar_error": read_error,
            "calendar_cache_stable": cache_stable,
            "directory_owner_instance_nonce": directory_nonce,
            "directory_owner_generation": directory_generation,
            "directory_source_state_digest": directory_digest,
            "directory_ready": directory_ready,
            "directory_blocker": directory_blocker,
            "blockers": [list(item) for item in sorted(set(blockers))],
        }
        source_digest = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
        return source_digest, not blockers, tuple(sorted(set(blockers)))

    def _config6_sync_generation_locked(self, source_digest: str) -> None:
        previous = self._config6_last_state_digest
        if self._config6_generation < 1:
            self._config6_generation = 1
        elif previous is not None and previous != source_digest:
            self._config6_generation += 1
        self._config6_last_state_digest = source_digest

    @staticmethod
    def _config6_observation_snapshot(observed: object) -> tuple[object, ...]:
        return (
            observed.schema,
            observed.owner_id,
            observed.owner_instance_nonce,
            observed.observation_generation,
            observed.subject_digest,
            observed.source_state_digest,
            observed.state,
            tuple((item.owner, item.code) for item in observed.blockers),
        )

    @_calendar_lifecycle_method
    def admit_candidate(
        self, candidate: object, *, subject: object,
    ) -> dict[str, object]:
        """Admit the exact /2 candidate against this paired calendar/directory.

        It reuses the original owner snapshot and pin, then projects only the
        cached calendar coverage and complete directory summary. It never
        fetches a provider, samples a clock, or returns directory rows.
        """
        from aq_next.paper_account_config import (
            CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            Config6ProspectiveCandidateV2,
            PaperAccountConfigError,
            dispatch_config6_prospective_candidate,
            validate_config6_candidate_admission,
            validate_config6_prospective_subject,
        )
        from aq_next.data.eastmoney_catalog import (
            AshareDirectory,
            DirectoryPartition,
        )

        try:
            verified = dispatch_config6_prospective_candidate(candidate)
            if type(verified) is not Config6ProspectiveCandidateV2:
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_INVALID",
                )
            verified_subject = validate_config6_prospective_subject(subject)
            if (
                verified_subject.account_id != verified.account_id
                or verified_subject.initial_cash_minor != verified.initial_cash_minor
                or verified_subject.profile_binding_hash != verified.profile_binding_hash
                or verified_subject.prospective_candidate_digest
                != verified.prospective_candidate_digest
            ):
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID",
                )
        except PaperAccountConfigError as exc:
            raise TradingCalendarError("CALENDAR_OWNER_CANDIDATE_INVALID") from exc

        try:
            observed = self.observe_config6_generation(subject=verified_subject)
        except TradingCalendarError as exc:
            code = exc.code
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "CALENDAR",
                "state": "NOT_READY",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": None,
                "revocation_generation": None,
                "code": code,
                "source_projection": None,
            }
            try:
                return validate_config6_candidate_admission(
                    result,
                    expected_candidate_digest=verified.prospective_candidate_digest,
                    expected_owner="CALENDAR",
                )
            except PaperAccountConfigError as validation_error:
                raise TradingCalendarError(
                    "CALENDAR_OWNER_ADMISSION_INVALID",
                ) from validation_error

        if observed.state != "READY":
            code = next(
                (item.code for item in observed.blockers if item.owner == "CALENDAR"),
                "CALENDAR_SOURCE_IDENTITY_UNSUPPORTED",
            )
            source_projection = None
            admissible = False
        else:
            source_projection = None
            admissible = False
            code = "CALENDAR_CACHE_SOURCE_MISMATCH"
            try:
                with self.pin_config6_generation(observed):
                    calendar, cache_digest, cache_error = (
                        self._config6_read_cache_locked()
                    )
                    provider, provider_kind, _provider_error = (
                        self._config6_issued_directory_provider_locked()
                    )
                    directory = None
                    if provider is not None:
                        directory = object.__getattribute__(
                            provider, "_config6_directory",
                        )
                    defaults = verified.server_defaults
                    candidate_days = defaults.get("trading_days")
                    if (
                        cache_error is not None
                        or type(calendar) is not TradingCalendar
                        or type(cache_digest) is not str
                        or type(directory) is not AshareDirectory
                        or directory.complete is not True
                        or directory.reported_total != directory.retrieved_count
                        or directory.eligible_count != len(directory.rows)
                        or defaults.get("calendar_id") != self.calendar_id
                        or defaults.get("calendar_digest") != cache_digest
                        or type(candidate_days) not in (list, tuple)
                        or not candidate_days
                        or any(
                            type(day) is not str or day not in calendar.days
                            for day in candidate_days
                        )
                    ):
                        code = (
                            cache_error
                            if type(cache_error) is str
                            else "CALENDAR_CACHE_SOURCE_MISMATCH"
                        )
                    else:
                        code = None
                        market_universe = {
                            "display_label": "沪深 A 股交易目录",
                            "provider_id": directory.provider_id,
                            "directory_digest": directory.digest,
                            "eligible_symbol_count": directory.eligible_count,
                        }
                        if provider_kind == "FOUR_BOARD":
                            from aq_next.data.four_board_directory import (
                                FREE_BSE_PROVIDER_ID as FOUR_BOARD_FREE_BSE_PROVIDER_ID,
                                FREE_BSE_SOURCE_IDENTITY as FOUR_BOARD_FREE_BSE_SOURCE_IDENTITY,
                                OFFICIAL_BSE_PROVIDER_ID as FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID,
                                OFFICIAL_BSE_SOURCE_IDENTITY as FOUR_BOARD_OFFICIAL_BSE_SOURCE_IDENTITY,
                                MARKET as FOUR_BOARD_MARKET,
                                PROVIDER_ID as FOUR_BOARD_PROVIDER_ID,
                                SCHEMA as FOUR_BOARD_SCHEMA,
                                SOURCE_IDENTITY as FOUR_BOARD_SOURCE_IDENTITY,
                                TUSHARE_PROVIDER_ID as TUSHARE_FALLBACK_PROVIDER_ID,
                                TUSHARE_SOURCE_IDENTITY as TUSHARE_FALLBACK_SOURCE_IDENTITY,
                            )
                            from aq_next.data.official_ashare_directory import (
                                PROVIDER_ID as OFFICIAL_DIRECTORY_PROVIDER_ID,
                            )

                            if directory.provider_id in {
                                FOUR_BOARD_PROVIDER_ID, FOUR_BOARD_FREE_BSE_PROVIDER_ID,
                                FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID,
                            }:
                                bse_provider_id = "TUSHARE"
                                if directory.provider_id == FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID:
                                    from aq_next.data.official_bse_directory import (
                                        PROVIDER_ID as bse_provider_id,
                                    )
                                elif directory.provider_id == FOUR_BOARD_FREE_BSE_PROVIDER_ID:
                                    from aq_next.data.eastmoney_bse_directory import (
                                        PROVIDER_ID as bse_provider_id,
                                    )
                                expected_partitions = {
                                    "BSE_A", "SH_MAIN_A", "SH_STAR_A", "SZ_A",
                                }
                                expected_cross_source = "DISJOINT_EXCHANGE_PARTITIONS"
                                expected_partition_provider = lambda item: (
                                    item.provider_id == bse_provider_id
                                    if item.partition_id == "BSE_A"
                                    else item.provider_id == OFFICIAL_DIRECTORY_PROVIDER_ID
                                )
                            else:
                                expected_partitions = {"BSE_A", "SSE_A", "SZSE_A"}
                                expected_cross_source = "SINGLE_PROVIDER_ALL_EXCHANGES"
                                expected_partition_provider = lambda item: (
                                    item.provider_id == "TUSHARE"
                                )

                            if (
                                directory.schema != FOUR_BOARD_SCHEMA
                                or directory.market != FOUR_BOARD_MARKET
                                or directory.source_as_of is not None
                                or directory.complete is not True
                                or type(directory.partitions) is not tuple
                                or len(directory.partitions)
                                != len(expected_partitions)
                                or any(
                                    type(item) is not DirectoryPartition
                                    for item in directory.partitions
                                )
                                or {
                                    item.partition_id for item in directory.partitions
                                } != expected_partitions
                                or any(
                                    not expected_partition_provider(item)
                                    for item in directory.partitions
                                )
                                or any(
                                    item.retrieved_count
                                    != item.eligible_count + item.excluded_count
                                    for item in directory.partitions
                                )
                                or sum(
                                    item.retrieved_count for item in directory.partitions
                                ) != directory.retrieved_count
                                or sum(
                                    item.eligible_count for item in directory.partitions
                                ) != directory.eligible_count
                                or directory.cross_source_reconciliation
                                != expected_cross_source
                                or type(directory.coverage_note) is not str
                                or directory.provider_id not in {
                                    FOUR_BOARD_PROVIDER_ID,
                                    FOUR_BOARD_FREE_BSE_PROVIDER_ID,
                                    FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID,
                                    TUSHARE_FALLBACK_PROVIDER_ID,
                                }
                                or directory.source_identity != (
                                    FOUR_BOARD_SOURCE_IDENTITY
                                    if directory.provider_id == FOUR_BOARD_PROVIDER_ID
                                    else FOUR_BOARD_FREE_BSE_SOURCE_IDENTITY
                                    if directory.provider_id == FOUR_BOARD_FREE_BSE_PROVIDER_ID
                                    else FOUR_BOARD_OFFICIAL_BSE_SOURCE_IDENTITY
                                    if directory.provider_id == FOUR_BOARD_OFFICIAL_BSE_PROVIDER_ID
                                    else TUSHARE_FALLBACK_SOURCE_IDENTITY
                                )
                            ):
                                code = "CALENDAR_DIRECTORY_RECORD_INVALID"
                            else:
                                market_universe = {
                                    **market_universe,
                                    "display_label": "沪深北 A 股全市场目录",
                                    "schema": directory.schema,
                                    "market": directory.market,
                                    "source_identity": directory.source_identity,
                                    "complete": directory.complete,
                                    "point_in_time_claim": False,
                                    "reported_total": directory.reported_total,
                                    "retrieved_count": directory.retrieved_count,
                                    "cross_source_reconciliation": (
                                        directory.cross_source_reconciliation
                                    ),
                                    "coverage_note": directory.coverage_note,
                                    "partition_coverage": [
                                        {
                                            "partition_id": item.partition_id,
                                            "provider_id": item.provider_id,
                                            "retrieved_count": item.retrieved_count,
                                            "eligible_count": item.eligible_count,
                                            "excluded_count": item.excluded_count,
                                        }
                                        for item in directory.partitions
                                    ],
                                }
                        if code is None:
                            source_projection = {
                                "calendar": {
                                    "calendar_id": calendar.calendar_id,
                                    "calendar_digest": cache_digest,
                                    "trading_days": list(candidate_days),
                                    "source": calendar.source,
                                    "source_grade": calendar.source_grade,
                                    "coverage_start": calendar.coverage_start,
                                    "coverage_end": calendar.coverage_end,
                                },
                                "market_universe": market_universe,
                                "owner_source_state_digest": observed.source_state_digest,
                            }
                            admissible = True
            except TradingCalendarError as exc:
                code = exc.code

        result = {
            "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            "owner": "CALENDAR",
            "state": "ADMISSIBLE" if admissible else "NOT_READY",
            "prospective_candidate_digest": verified.prospective_candidate_digest,
            "owner_generation": observed.observation_generation,
            # Calendar/directory publications have no separate revoke API;
            # their complete mutation/replacement state is covered by the
            # owner generation and exact observation pin above.
            "revocation_generation": 0,
            "code": code,
            "source_projection": source_projection,
        }
        try:
            return validate_config6_candidate_admission(
                result,
                expected_candidate_digest=verified.prospective_candidate_digest,
                expected_owner="CALENDAR",
            )
        except PaperAccountConfigError as exc:
            raise TradingCalendarError(
                "CALENDAR_OWNER_ADMISSION_INVALID",
            ) from exc

    @_calendar_lifecycle_method
    def observe_config6_generation(self, *, subject: object):
        """Read-only paired calendar/directory snapshot from exact issued owners."""
        from aq_next.paper_account_config import (
            AdmissionBlocker,
            CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation,
            PaperAccountConfigError,
            validate_config6_owner_generation_observation,
            validate_config6_prospective_subject,
        )

        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise TradingCalendarError("CALENDAR_OWNER_SUBJECT_INVALID") from exc

        # The path scope precedes the calendar lock, which precedes the exact
        # issued directory-provider lock. Mutations use the same prefix/order.
        with self._profile_lease.operation():
            with self._profile_lease.store_path_scope(self.cache_path):
                with self._config6_lock:
                    thread_id = threading.get_ident()
                    if self._config6_mutation_depth.get(thread_id, 0):
                        raise TradingCalendarError("CALENDAR_OWNER_MUTATION_ACTIVE")
                    provider, _provider_kind, _provider_error = (
                        self._config6_issued_directory_provider_locked()
                    )
                    if provider is not None:
                        with provider._config6_read_scope() as directory_snapshot:
                            source_digest, ready, blockers = (
                                self._config6_pair_snapshot_locked(directory_snapshot)
                            )
                    else:
                        source_digest, ready, blockers = (
                            self._config6_pair_snapshot_locked(None)
                        )
                    self._config6_sync_generation_locked(source_digest)
                    observation = Config6OwnerGenerationObservation(
                        schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                        owner_id="CALENDAR",
                        owner_instance_nonce=self._config6_owner_nonce,
                        observation_generation=self._config6_generation,
                        subject_digest=verified_subject.prospective_candidate_digest,
                        source_state_digest=source_digest,
                        state="READY" if ready else "NOT_READY",
                        blockers=tuple(
                            AdmissionBlocker(owner, code) for owner, code in blockers
                        ),
                    )
                    try:
                        validate_config6_owner_generation_observation(
                            observation,
                            expected_owner="CALENDAR",
                            expected_subject_digest=(
                                verified_subject.prospective_candidate_digest
                            ),
                        )
                    except PaperAccountConfigError as exc:
                        raise TradingCalendarError(
                            "CALENDAR_OWNER_OBSERVATION_INVALID",
                        ) from exc
                    self._config6_observations[observation] = (
                        self._config6_observation_snapshot(observation)
                    )
                    return observation

    @_calendar_lifecycle_context
    @contextmanager
    def pin_config6_generation(
        self,
        observed: object,
        *,
        own_commit_continuation: object | None = None,
    ) -> Iterator[None]:
        """Pin one exact paired observation through the caller's commit scope."""
        from aq_next.paper_account_config import (
            PaperAccountConfigError,
            validate_config6_owner_generation_observation,
        )

        if own_commit_continuation is not None:
            raise TradingCalendarError(
                "CALENDAR_OWNER_OWN_COMMIT_CONTINUATION_UNSUPPORTED",
            )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="CALENDAR",
            )
        except PaperAccountConfigError as exc:
            raise TradingCalendarError(
                "CALENDAR_OWNER_OBSERVATION_INVALID",
            ) from exc

        thread_id = threading.get_ident()
        with self._profile_lease.operation():
            with self._profile_lease.store_path_scope(self.cache_path):
                with self._config6_lock:
                    if self._config6_mutation_depth.get(thread_id, 0):
                        raise TradingCalendarError("CALENDAR_OWNER_MUTATION_ACTIVE")
                    exact_issued = self._config6_observations.get(verified)
                    if (
                        exact_issued is None
                        or exact_issued != self._config6_observation_snapshot(verified)
                    ):
                        raise TradingCalendarError(
                            "CALENDAR_OWNER_OBSERVATION_INVALID",
                        )
                    provider, _provider_kind, _provider_error = (
                        self._config6_issued_directory_provider_locked()
                    )
                    if provider is not None:
                        with provider._config6_pin_scope() as directory_snapshot:
                            with self._pin_config6_locked(
                                verified, directory_snapshot,
                            ):
                                yield None
                    else:
                        with self._pin_config6_locked(verified, None):
                            yield None

    @contextmanager
    def _pin_config6_locked(
        self,
        verified: object,
        directory_snapshot: tuple[str, int, str, bool, str | None] | None,
    ) -> Iterator[None]:
        thread_id = threading.get_ident()
        if self._config6_mutation_depth.get(thread_id, 0):
            raise TradingCalendarError("CALENDAR_OWNER_MUTATION_ACTIVE")
        initial_digest, _ready, initial_blockers = (
            self._config6_pair_snapshot_locked(directory_snapshot)
        )
        self._config6_sync_generation_locked(initial_digest)
        if (
            verified.owner_instance_nonce != self._config6_owner_nonce
            or verified.observation_generation != self._config6_generation
            or verified.source_state_digest != initial_digest
            or tuple((item.owner, item.code) for item in verified.blockers)
            != initial_blockers
            or verified.state != ("READY" if not initial_blockers else "NOT_READY")
        ):
            raise TradingCalendarError("CALENDAR_OWNER_GENERATION_STALE")
        issued_snapshot = self._config6_observations.get(verified)
        if (
            issued_snapshot is None
            or issued_snapshot != self._config6_observation_snapshot(verified)
        ):
            raise TradingCalendarError("CALENDAR_OWNER_OBSERVATION_INVALID")
        self._config6_pin_depth[thread_id] = (
            self._config6_pin_depth.get(thread_id, 0) + 1
        )
        try:
            yield None
        finally:
            try:
                provider, _provider_kind, _provider_error = (
                    self._config6_issued_directory_provider_locked()
                )
                current_directory_snapshot = (
                    provider._config6_snapshot_locked()
                    if provider is not None
                    else None
                )
                final_digest, _ready, final_blockers = (
                    self._config6_pair_snapshot_locked(current_directory_snapshot)
                )
                self._config6_sync_generation_locked(final_digest)
                if (
                    self._config6_generation != verified.observation_generation
                    or final_digest != verified.source_state_digest
                    or tuple((item.owner, item.code) for item in verified.blockers)
                    != final_blockers
                ):
                    raise TradingCalendarError("CALENDAR_OWNER_GENERATION_STALE")
            finally:
                remaining = self._config6_pin_depth.get(thread_id, 0) - 1
                if remaining:
                    self._config6_pin_depth[thread_id] = remaining
                else:
                    self._config6_pin_depth.pop(thread_id, None)

    @_calendar_lifecycle_context
    @contextmanager
    def pin_daily_scope_proposals(self, **request):
        """Prepare future data versions under this original issued source pin.

        The public proposal bundle conveys no activation or usage rights.
        The account host retains its clock/configuration binding and must
        publish inside this context before separate future adoption.
        """
        from aq_next.data.daily_scope_source import pin_daily_scope_proposals

        with pin_daily_scope_proposals(self, **request) as proposals:
            yield proposals

    @property
    def cache_path(self) -> Path:
        return self._profile_store_target

    def _now(self) -> str:
        value = self._clock()
        if isinstance(value, str):
            return value
        if isinstance(value, datetime):
            if value.tzinfo is None or value.utcoffset() is None:
                raise TradingCalendarError("CALENDAR_CLOCK_INVALID")
            return value.astimezone(SHANGHAI).isoformat()
        raise TradingCalendarError("CALENDAR_CLOCK_INVALID")

    # -- cache ---------------------------------------------------------------

    @profile_store_operation
    @_calendar_lifecycle_method
    def cached(self) -> TradingCalendar | None:
        path = self.cache_path
        if not path.is_file():
            return None
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise TradingCalendarError("CALENDAR_CACHE_UNREADABLE") from exc
        return TradingCalendar.from_body(body)

    @profile_store_commit
    @_calendar_lifecycle_method
    def _write_cache(self, calendar: TradingCalendar) -> None:
        with self._config6_mutation_scope():
            path = self.cache_path
            payload = (_canonical(calendar.body()) + "\n").encode("utf-8")
            try:
                atomic_write(path, payload, profile_lease=self._profile_lease)
            finally:
                self._config6_mark_changed_locked()

    def _cache_matches_source(self, calendar: TradingCalendar) -> bool:
        return (
            calendar.market == self.market
            and calendar.calendar_id == self.calendar_id
            and calendar.source == self.source
            and calendar.source_grade == GRADE_SOURCE_VERIFIED
        )

    # -- production ----------------------------------------------------------

    @profile_store_operation
    @_calendar_lifecycle_method
    def refresh(self) -> TradingCalendar:
        """Fetch a fresh calendar and cache it.  Network failure is not hidden."""
        with self._config6_mutation_scope():
            days = self._fetch()
            calendar = build_calendar(
                days=days,
                market=self.market,
                calendar_id=self.calendar_id,
                source=self.source,
                source_grade=GRADE_SOURCE_VERIFIED,
                acquired_at=self._now(),
            )
            self._write_cache(calendar)
            return calendar

    @_calendar_lifecycle_method
    def resolve(self, *, start: date | str, end: date | str) -> TradingCalendar:
        """Return a calendar covering ``[start, end]``, fetching only if needed.

        A cached calendar that already covers the window is reused without a
        network call.  If the fetch fails, the cache is used **only** when it
        covers the window; otherwise the failure is reported rather than
        papered over with a shorter or guessed range.
        """
        first = _as_date(start, "start").isoformat()
        last = _as_date(end, "end").isoformat()
        if first > last:
            raise TradingCalendarError("CALENDAR_WINDOW_INVALID")
        try:
            cached = self.cached()
        except TradingCalendarError:
            cached = None
        if (cached is not None and self._cache_matches_source(cached)
                and cached.covers(first) and cached.covers(last)):
            return cached
        try:
            refreshed = self.refresh()
        except TradingCalendarError as exc:
            if cached is not None:
                raise TradingCalendarError(
                    "CALENDAR_REFRESH_FAILED_CACHE_INSUFFICIENT",
                    f"{exc.code}; cache covers {cached.coverage_start}..{cached.coverage_end}",
                ) from exc
            raise
        if not (refreshed.covers(first) and refreshed.covers(last)):
            raise TradingCalendarError(
                "CALENDAR_OUTSIDE_VERIFIED_COVERAGE",
                f"{first}..{last} not inside {refreshed.coverage_start}..{refreshed.coverage_end}",
            )
        return refreshed

    @_calendar_lifecycle_method
    def upcoming(
        self, *, as_of: date | str, horizon: int
    ) -> tuple["TradingCalendar", tuple[str, ...]]:
        """The next ``horizon`` trading days from ``as_of``, with their calendar.

        Only the horizon has to be covered, not some larger window: asking for a
        fixed 90-day span would fail near the end of the published range even
        when the 20 days that are actually needed are all present.  If fewer
        than ``horizon`` days remain, that is reported rather than shortened.
        """
        if type(horizon) is not int or horizon < 1:
            raise TradingCalendarError("CALENDAR_HORIZON_INVALID")
        reference = _as_date(as_of, "as_of").isoformat()

        def _take(calendar: TradingCalendar) -> tuple[str, ...] | None:
            upcoming = tuple(day for day in calendar.days if day >= reference)
            return upcoming[:horizon] if len(upcoming) >= horizon else None

        cached = None
        try:
            cached = self.cached()
        except TradingCalendarError:
            cached = None
        if cached is not None and self._cache_matches_source(cached):
            days = _take(cached)
            if days is not None:
                return cached, days
        refreshed = self.refresh()
        days = _take(refreshed)
        if days is None:
            raise TradingCalendarError(
                "CALENDAR_COVERAGE_INSUFFICIENT",
                f"fewer than {horizon} trading days at or after {reference}; "
                f"calendar covers {refreshed.coverage_start}..{refreshed.coverage_end}",
            )
        return refreshed, days

    @profile_store_operation
    @_calendar_lifecycle_method
    def status(self) -> dict[str, Any]:
        """Honest report: what is cached, from where, and how far it reaches."""
        try:
            cached = self.cached()
        except TradingCalendarError as exc:
            return {"status": "CACHE_UNREADABLE", "reason": exc.code}
        if cached is None:
            return {"status": "NO_CALENDAR", "market": self.market, "source": self.source}
        try:
            projection_date = _as_date(str(self._now())[:10], "clock").isoformat()
            next_trading_day = next(
                (day for day in cached.days if day >= projection_date), None
            )
        except TradingCalendarError:
            projection_date = None
            next_trading_day = None
        return {
            "status": "CACHED",
            "market": cached.market,
            "calendar_id": cached.calendar_id,
            "source": cached.source,
            "source_grade": cached.source_grade,
            "coverage_start": cached.coverage_start,
            "coverage_end": cached.coverage_end,
            "acquired_at": cached.acquired_at,
            "content_version": cached.content_version,
            "trading_days": len(cached.days),
            "projection_date": projection_date,
            "next_trading_day": next_trading_day,
        }


__all__ = [
    "CALENDAR_SCHEMA",
    "CACHE_FILE_NAME",
    "GRADE_SOURCE_VERIFIED",
    "GRADE_SYNTHETIC_TEST",
    "GRADE_USER_DECLARED",
    "SHANGHAI",
    "SOURCE_AKSHARE_SINA",
    "TradingCalendar",
    "TradingCalendarError",
    "TradingCalendarProducer",
    "build_calendar",
    "content_version_of",
    "fetch_akshare_sina_calendar",
]

with _MODULE_LIFECYCLE_CONDITION:
    _MODULE_LIFECYCLE_READY = True
    _MODULE_LIFECYCLE_CONDITION.notify_all()
