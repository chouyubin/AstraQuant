"""Replay backtest clock for the controlled backtest profile (PLAN contract C3).

This module owns the replay time source and a read-only research-record
projection.  The clock reuses the existing
ClockReading shape (persistence/ledger.py), the existing schedule-window
time parsing (paper_scheduler) and the existing trading calendar
(data/trading_calendar.py).  It introduces no new error codes: every raised
code is taken verbatim from the registered vocabulary in PLAN.md
(CLOCK_ROLLBACK / REPLAY_CLOCK_SPEED_INVALID / BACKTEST_RUN_TERMINAL /
BACKTEST_REQUEST_INVALID / SCHEDULE_CONTROL_INVALID, plus the calendar
module's own CALENDAR_* codes).  The report projection reads only explicitly
referenced team records and returns report errors without changing execution
state.  Neither component performs network I/O.

Reading semantics (C3):
- lower  = the replay current instant (Asia/Shanghai).
- upper  = lower + real elapsed span x clock_speed, clamped to the
  current day's session-window close; never below lower.
- origin = REPLAY_BACKTEST_CLOCK verbatim (closed origin vocabulary).

Progression semantics: day-by-day over trading days only; non-trading days
are skipped (S5: the clock maps directly to the next trading day's window
start instead of idling at real-rate); readings are monotonically
non-decreasing and any backwards move raises CLOCK_ROLLBACK.  The
terminal-state machine (RUNNING / PAUSED / STOPPED / COMPLETED / FAILED)
follows C3 verbatim so paper_application/backtest_runner (B4/B5) can consume
this clock without modification here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
import re
from threading import RLock
from time import monotonic as _default_monotonic
from typing import Any, Callable, Mapping

from aq_next.data.trading_calendar import SHANGHAI, TradingCalendar, TradingCalendarError
from aq_next.persistence.ledger import ClockReading
from aq_next.paper_scheduler import _parse_local_time

#: ClockReading.origin for every reading this clock ever emits (C3 origin
#: vocabulary; the only allowed value for the backtest replay main clock).
REPLAY_BACKTEST_CLOCK = "REPLAY_BACKTEST_CLOCK"

#: clock_speed is virtual seconds per real second, closed interval (C3).
CLOCK_SPEED_MIN = 1
CLOCK_SPEED_MAX = 7200
DEFAULT_CLOCK_SPEED = 600

#: Session windows follow the existing ScheduleManifest window judgement
#: (window_start / window_end / freeze_time, "HH:MM:SS" Asia/Shanghai local
#: strings).  Default mirrors the derived product defaults
#: (paper_account_config _DERIVED_WINDOW_START/_END/_FREEZE_TIME).
DEFAULT_SESSION_WINDOWS: tuple[tuple[str, str, str], ...] = (
    ("09:30:00", "15:00:00", "15:00:00"),
)

#: Run states (C3 terminal_states; C1 status enum values verbatim).
RUNNING = "RUNNING"
PAUSED = "PAUSED"
STOPPED = "STOPPED"
COMPLETED = "COMPLETED"
FAILED = "FAILED"
TERMINAL_STATES = frozenset({STOPPED, COMPLETED, FAILED})


class ReplayClockError(ValueError):
    """A replay-clock rejection carrying a stable registered error code."""

    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


@dataclass(frozen=True)
class _SessionWindow:
    start: time
    end: time
    freeze: time


def _coerce_session_windows(
    session_windows: tuple[tuple[str, str, str], ...] | list[tuple[str, str, str]] | None,
) -> tuple[_SessionWindow, ...]:
    """Validate session windows with the existing manifest time judgement."""
    raw = DEFAULT_SESSION_WINDOWS if session_windows is None else session_windows
    if isinstance(raw, str) or not isinstance(raw, (tuple, list)) or not raw:
        raise ReplayClockError(
            "BACKTEST_REQUEST_INVALID",
            "session_windows must be a non-empty sequence of "
            "(window_start, window_end, freeze_time) triples",
        )
    windows: list[_SessionWindow] = []
    for triple in raw:
        if (
            isinstance(triple, str)
            or not isinstance(triple, (tuple, list))
            or len(triple) != 3
        ):
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID",
                "each session window must be (window_start, window_end, freeze_time)",
            )
        window_start, window_end, freeze_time = triple
        try:
            start = _parse_local_time(window_start)
            end = _parse_local_time(window_end)
            freeze = _parse_local_time(freeze_time)
        except Exception as exc:  # noqa: BLE001 - re-raised with registered code
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID",
                f"session window times must be HH:MM:SS local strings: {exc}",
            ) from exc
        if not start < end or not start < freeze:
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID",
                "session window must satisfy window_start < window_end and "
                "window_start < freeze_time",
            )
        windows.append(_SessionWindow(start, end, freeze))
    return tuple(windows)


def _require_aware(value: object, field: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ReplayClockError(
            "BACKTEST_REQUEST_INVALID",
            f"{field} must be a tz-aware Asia/Shanghai datetime",
        )
    return value.astimezone(SHANGHAI)


class ReplayBacktestClock:
    """Callable replay clock producing BoundedClock-compatible readings.

    Consumed exactly like the existing clock callables: the scheduler loop
    reads it through the ledger clock, the data anchor reads it through
    its own clock callable and the ledger write gate re-checks monotonicity.
    Virtual time flows at clock_speed (virtual seconds per real second)
    from the resolved start, holds at the current session-window close until
    the runner advances to the next trading day, and freezes on PAUSE or any
    terminal state.  Each reading brackets one real sampling span: lower is
    the virtual position at the sample start, upper is the virtual position
    at the sample end (lower + real span x clock_speed, clamped to the
    session close) so the envelope never shrinks and never crosses the close.
    """

    def __init__(
        self,
        start: datetime,
        calendar: TradingCalendar,
        clock_speed: int | float = DEFAULT_CLOCK_SPEED,
        session_windows: tuple[tuple[str, str, str], ...] | None = None,
        time_source: Callable[[], float] = _default_monotonic,
    ) -> None:
        if isinstance(clock_speed, bool) or not isinstance(clock_speed, (int, float)):
            raise ReplayClockError(
                "REPLAY_CLOCK_SPEED_INVALID", "clock_speed must be a number"
            )
        speed = float(clock_speed)
        if not math.isfinite(speed) or not CLOCK_SPEED_MIN <= speed <= CLOCK_SPEED_MAX:
            raise ReplayClockError(
                "REPLAY_CLOCK_SPEED_INVALID",
                f"clock_speed must be within [{CLOCK_SPEED_MIN}, {CLOCK_SPEED_MAX}]",
            )
        if not isinstance(calendar, TradingCalendar):
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID",
                "calendar must be a TradingCalendar instance",
            )
        if not callable(time_source):
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID", "time_source must be callable"
            )
        self._speed = speed
        self._calendar = calendar
        self._windows = _coerce_session_windows(session_windows)
        self._ts = time_source
        self._lock = RLock()

        start_sh = _require_aware(start, "start")
        day = self._resolve_trading_day(start_sh)
        window_start, close = self._session_bounds_for(day)
        if start_sh >= close:
            # The replay day is already over: move to the next trading day's
            # window start (S5 mapping, monotonic by construction).
            following = self._next_trading_day_after(day)
            if following is None:
                raise TradingCalendarError(
                    "CALENDAR_OUTSIDE_VERIFIED_COVERAGE",
                    f"no trading day on or after {day.isoformat()} inside "
                    f"{self._calendar.coverage_start}..{self._calendar.coverage_end}",
                )
            day = following
            window_start, _ = self._session_bounds_for(day)
            effective = window_start
        else:
            effective = max(start_sh, window_start)

        self._state = RUNNING
        self._stop_requested = False
        self._current_day = day
        self._flowing = True
        self._frozen = effective
        self._anchor_virtual = effective
        self._anchor_mono = self._ts()
        self._last_lower = effective
        self._last_reading: ClockReading | None = None

    # ------------------------------------------------------------------
    # calendar resolution (TradingCalendar is the only source of truth)
    # ------------------------------------------------------------------

    def _trading_day_on_or_after(self, day: date) -> date | None:
        for raw in self._calendar.days:
            if raw >= day.isoformat():
                return date.fromisoformat(raw)
        return None

    def _next_trading_day_after(self, day: date) -> date | None:
        for raw in self._calendar.days:
            if raw > day.isoformat():
                return date.fromisoformat(raw)
        return None

    def _resolve_trading_day(self, moment: datetime) -> date:
        """Resolve a moment's date to a trading day, skipping non-trading days."""
        day = moment.date()
        verdict = self._calendar.is_trading_day(day)
        if verdict is True:
            return day
        if verdict is False:
            resolved = self._trading_day_on_or_after(day)
            if resolved is None:
                raise TradingCalendarError(
                    "CALENDAR_OUTSIDE_VERIFIED_COVERAGE",
                    f"no trading day on or after {day.isoformat()} inside "
                    f"{self._calendar.coverage_start}..{self._calendar.coverage_end}",
                )
            return resolved
        # None = UNKNOWN outside verified coverage: fail closed, never guess.
        raise TradingCalendarError(
            "CALENDAR_OUTSIDE_VERIFIED_COVERAGE",
            f"{day.isoformat()} is outside verified coverage "
            f"{self._calendar.coverage_start}..{self._calendar.coverage_end}",
        )

    def _session_bounds_for(self, day: date) -> tuple[datetime, datetime]:
        window_start = datetime.combine(day, self._windows[0].start, SHANGHAI)
        close = datetime.combine(day, self._windows[-1].end, SHANGHAI)
        return window_start, close

    # ------------------------------------------------------------------
    # virtual-time core
    # ------------------------------------------------------------------

    def _virtual_at(self, mono_now: float) -> datetime:
        if not self._flowing:
            return self._frozen
        _, close = self._session_bounds_for(self._current_day)
        raw = self._anchor_virtual + timedelta(
            seconds=(mono_now - self._anchor_mono) * self._speed
        )
        if raw >= close:
            # Hold at the session close until the runner advances the day:
            # readings never run past the day's window close.
            self._flowing = False
            self._frozen = close
            self._anchor_virtual = close
            self._anchor_mono = mono_now
            return close
        return raw

    def _freeze_at_now(self) -> None:
        self._frozen = self._virtual_at(self._ts())
        self._flowing = False

    def _require_operational(self) -> None:
        if self._state in TERMINAL_STATES:
            raise ReplayClockError(
                "BACKTEST_RUN_TERMINAL",
                f"replay run is terminal ({self._state}); it cannot be restarted",
            )

    def _require_advancing(self) -> None:
        self._require_operational()
        if self._state == PAUSED:
            raise ReplayClockError(
                "BACKTEST_REQUEST_INVALID",
                "replay clock is paused; resume before advancing",
            )

    # ------------------------------------------------------------------
    # ClockReading production (the callable consumed by the product chain)
    # ------------------------------------------------------------------

    def __call__(self) -> ClockReading:
        with self._lock:
            if self._state in TERMINAL_STATES:
                # Fail closed: a terminal run (STOPPED/COMPLETED/FAILED) must
                # not drive any further scheduler tick, data anchor or ledger
                # write.  The last pre-terminal reading stays on
                # last_reading for the runner's status projection.
                raise ReplayClockError(
                    "BACKTEST_RUN_TERMINAL",
                    f"replay run is terminal ({self._state}); no further readings",
                )
            before = self._ts()
            lower = self._virtual_at(before)
            after = self._ts()
            span = max(0.0, after - before)
            _, close = self._session_bounds_for(self._current_day)
            upper = lower + timedelta(seconds=span * self._speed)
            if upper > close:
                upper = close
            if upper < lower:
                upper = lower
            if lower < self._last_lower:
                raise ReplayClockError(
                    "CLOCK_ROLLBACK",
                    "replay clock would emit a reading behind its previous lower bound",
                )
            self._last_lower = lower
            reading = ClockReading(lower, upper, REPLAY_BACKTEST_CLOCK)
            self._last_reading = reading
            return reading

    def commit_reading(self) -> ClockReading:
        """Use the same local replay clock for final valuation/commit guards.

        Replay readings never refresh a network clock. Reusing the callable
        retains its lock, pause, session bounds, monotonicity and terminal
        rejection rather than returning a potentially stale cached reading.
        """
        return self()

    # ------------------------------------------------------------------
    # explicit advancement (runner-driven day progression / fixed tests)
    # ------------------------------------------------------------------

    def advance_to(self, target: datetime) -> datetime:
        """Move the replay position forward to the target instant (checked)."""
        with self._lock:
            self._require_advancing()
            target_sh = _require_aware(target, "target")
            day = self._resolve_trading_day(target_sh)
            window_start, close = self._session_bounds_for(day)
            effective = min(max(target_sh, window_start), close)
            current = self._virtual_at(self._ts())
            if effective < current:
                raise ReplayClockError(
                    "CLOCK_ROLLBACK",
                    f"replay clock cannot move backwards to {effective.isoformat()}",
                )
            self._current_day = day
            self._flowing = True
            self._anchor_virtual = effective
            self._anchor_mono = self._ts()
            return effective

    def advance_next_day(self, anchor_time=None):
        """Advance to the next trading day's window start.

        Non-trading days are skipped entirely (R3/S5).  Returns None when
        the calendar has no further trading day (the runner decides
        COMPLETED); the clock holds at its current position.

        ``anchor_time`` (controlled day-jump semantics, USER_CONFIRMED
        2026-10-02): optional aware datetime anchoring the next day's
        reading (the schedule run time).  Crossing a day boundary is a
        controlled jump: the monotone watermark (``_last_lower``) resets
        to the new day's anchor, so CLOCK_ROLLBACK continues to guard
        monotonicity within one replay day while day jumps stay legal.
        """
        with self._lock:
            self._require_advancing()
            following = self._next_trading_day_after(self._current_day)
            if following is None:
                return None
            window_start, close = self._session_bounds_for(following)
            anchor = window_start
            if anchor_time is not None:
                # anchor_time may be an aware datetime or a time-of-day;
                # the wall-clock part applies to whatever day `following`
                # resolves to (the schedule run time is day-agnostic).
                import datetime as _dtmod
                t = anchor_time if isinstance(anchor_time, _dtmod.time) else anchor_time.time()
                proposed = datetime.combine(following, t, SHANGHAI)
                anchor = min(max(window_start, proposed), close)
            # Controlled day jump: the watermark resets to the new day's
            # anchor (USER_CONFIRMED 2026-10-02).  Within-day monotonicity
            # and the CLOCK_ROLLBACK guard are unchanged.
            self._last_lower = anchor
            self._current_day = following
            self._flowing = True
            self._anchor_virtual = anchor
            self._anchor_mono = self._ts()
            return following

    # ------------------------------------------------------------------
    # terminal-state machine (C3, consumed by paper_application / runner)
    # ------------------------------------------------------------------

    def pause(self) -> None:
        """PAUSE: the replay loop idles and the clock does not advance."""
        with self._lock:
            self._require_operational()
            self._freeze_at_now()
            self._state = PAUSED

    def resume(self) -> None:
        """Resume flow from the frozen position (only from PAUSED)."""
        with self._lock:
            self._require_operational()
            if self._state != PAUSED:
                return
            self._state = RUNNING
            self._anchor_virtual = self._frozen
            self._anchor_mono = self._ts()
            self._flowing = True

    def request_stop(self) -> None:
        """STOP request (backtest_stop): the current replay day still completes."""
        with self._lock:
            self._require_operational()
            self._stop_requested = True

    def stop(self) -> None:
        """Finalize STOPPED once the current replay day has completed."""
        with self._lock:
            self._require_operational()
            self._freeze_at_now()
            self._state = STOPPED

    def complete(self) -> None:
        """Finalize COMPLETED after the last trading day of the range."""
        with self._lock:
            self._require_operational()
            self._freeze_at_now()
            self._state = COMPLETED

    def fail(self) -> None:
        """Finalize FAILED (uncaught error / budget exhausted / future leak)."""
        with self._lock:
            self._require_operational()
            self._freeze_at_now()
            self._state = FAILED

    def control(self, action: str) -> None:
        """Consume the existing scheduler control vocabulary (ACTIVATE/PAUSE/STOP)."""
        if action == "ACTIVATE":
            self.resume()
        elif action == "PAUSE":
            self.pause()
        elif action == "STOP":
            self.request_stop()
        else:
            raise ReplayClockError(
                "SCHEDULE_CONTROL_INVALID", f"unsupported control action {action!r}"
            )

    # ------------------------------------------------------------------
    # observation helpers (status projection for the runner)
    # ------------------------------------------------------------------

    @property
    def state(self) -> str:
        return self._state

    @property
    def clock_speed(self) -> float:
        return self._speed

    @property
    def stop_requested(self) -> bool:
        return self._stop_requested

    @property
    def current_day(self) -> date:
        return self._current_day

    @property
    def last_reading(self) -> ClockReading | None:
        return self._last_reading

    def replay_now(self) -> datetime:
        """The current replay instant (Asia/Shanghai), without emitting a reading."""
        with self._lock:
            return self._virtual_at(self._ts())

    def session_close(self) -> datetime:
        """The current replay day's window close (upper clamp target)."""
        with self._lock:
            _, close = self._session_bounds_for(self._current_day)
            return close

    def status(self) -> dict[str, object]:
        with self._lock:
            now = self._virtual_at(self._ts())
            operational = self._state in (RUNNING, PAUSED)
            # Trusted-clock status projection (A1 fix): the replay clock is the
            # run's own controlled time source inside the isolated backtest
            # profile — trusted by construction, monotone under the
            # CLOCK_ROLLBACK guard.  Observability keys (state/current_day/…)
            # are preserved for the runner's status projection.
            return {
                "state": self._state,
                "origin": REPLAY_BACKTEST_CLOCK,
                "clock_speed": self._speed,
                "replay_now": now.isoformat(),
                "current_day": self._current_day.isoformat(),
                "stop_requested": self._stop_requested,
                "trusted": operational,
                "provider": REPLAY_BACKTEST_CLOCK,
                "code": "PAPER_TRUSTED_CLOCK_REPLAY" if operational else "TRUSTED_CLOCK_NOT_READY",
                "sample_age_seconds": 0.0,
                "max_sample_age_seconds": 86400.0,
            }


_RESEARCH_ROUND_SCHEMA = "AQN-BACKTEST-RESEARCH-ROUND/1"
_ROUND_HASH = re.compile(r"[0-9a-f]{64}\Z")
_ROUND_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,95}\Z")


class _ResearchRoundRecordError(ValueError):
    """A report-local failure; never an execution or Ledger instruction."""


def _round_text(value: Any, *, optional: bool = False) -> str | None:
    if value is None and optional:
        return None
    if (not isinstance(value, str) or not value.strip() or len(value) > 1024
            or any(ord(char) < 32 for char in value)):
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_INVALID")
    return value


def _round_time(value: Any, *, optional: bool = False) -> datetime | None:
    if value is None and optional:
        return None
    try:
        parsed = datetime.fromisoformat(_round_text(value))
        if parsed.tzinfo is None or parsed.utcoffset() is None:
            raise ValueError
        return parsed
    except (TypeError, ValueError):
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_TIME_INVALID") from None


def _round_limitations(value: Any) -> list[str]:
    if not isinstance(value, (list, tuple)) or len(value) > 128:
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_INVALID")
    return [_round_text(item) for item in value]


def _round_error(value: Any) -> str | None:
    if value is None:
        return None
    # Persisted team errors are stable codes.  Never publish exception prose.
    if not isinstance(value, str) or not _ROUND_CODE.fullmatch(value):
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_ERROR_INVALID")
    return value


def _round_outcome_reasons(sources: list[Mapping]) -> tuple[list[str], str | None]:
    """Read only bounded, structured codes from the original App/Scheduler DTO."""
    codes: list[str] = []
    error: str | None = None

    def code(value: Any) -> str | None:
        if isinstance(value, Mapping):
            value = value.get("code", value.get("reason_code"))
        return value if isinstance(value, str) and _ROUND_CODE.fullmatch(value) else None

    # Specific readiness/runner failures precede the scheduler's wrapper code.
    # Never recurse into arbitrary objects, messages, exceptions, or model text.
    for key in ("reason_code", "runner_reason", "error", "reasons", "skip_reason", "code", "limitations"):
        for source in sources:
            value = source.get(key)
            values = value[:32] if key in {"reasons", "limitations"} and isinstance(value, (list, tuple)) else (value,)
            for item in values:
                item_code = code(item)
                if item_code is None:
                    continue
                if item_code not in codes and len(codes) < 64:
                    codes.append(item_code)
                if error is None and key in {"runner_reason", "error"}:
                    error = item_code
    return codes, error


def _round_usage(value: Any) -> dict[str, Any]:
    """Only public accounting/identity fields; no prompt or provider body."""
    if not isinstance(value, Mapping):
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
    result: dict[str, Any] = {}
    for name in ("calls", "receipts", "input_tokens", "output_tokens"):
        item = value.get(name)
        if item is not None and (type(item) is not int or item < 0):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
        result[name] = item
    for amount, status in (("reserved_cost", "reserved_cost_status"),
                           ("actual_cost_total", "actual_cost_status")):
        known = value.get(status) == "KNOWN" and value.get(amount) is not None
        item = value.get(amount) if known else None
        if known:
            try:
                number = Decimal(str(item))
                if not number.is_finite() or number < 0:
                    raise InvalidOperation
            except (InvalidOperation, ValueError):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID") from None
            if not isinstance(item, (str, int, float)) or isinstance(item, bool):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
        result[amount], result[status] = item, "KNOWN" if known else "UNKNOWN"
    for name in ("model", "provider_id", "model_location", "capacity_preflight"):
        if name in value:
            result[name] = _round_text(value[name], optional=True)
    result["actual_cost_currency"] = (
        _round_text(value.get("actual_cost_currency"), optional=True)
        if result["actual_cost_status"] == "KNOWN" else None
    )
    if "usage_complete" in value:
        if type(value["usage_complete"]) is not bool:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
        result["usage_complete"] = value["usage_complete"]
    ids = value.get("request_ids", ())
    if not isinstance(ids, (list, tuple)) or len(ids) > 1024:
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
    result["request_ids"] = [_round_text(item) for item in ids]
    if len(set(result["request_ids"])) != len(ids):
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_USAGE_INVALID")
    return result


def _round_requests(journals: Any, run: Mapping[str, Any]) -> dict[str, Any]:
    """Verify exact journal relationships before projecting aggregate facts."""
    from aq_next.contracts import digest

    if not isinstance(journals, (list, tuple)) or len(journals) > 1024:
        raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
    requests: dict[str, Mapping[str, Any]] = {}
    attempts_seen: set[str] = set()
    succeeded_roles: set[str] = set()
    for journal in journals:
        if not isinstance(journal, Mapping) or not isinstance(journal.get("request"), Mapping):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
        request = journal["request"]
        request_id = _round_text(request.get("request_id"))
        role_id = _round_text(request.get("role_id"))
        binding = run.get("team_binding_hash")
        scope = {"run_id": run["run_id"], "task_id": run["task_id"],
                 "binding_hash": binding, "role_id": role_id, "request_id": request_id}
        if (request_id in requests or not binding or binding not in request_id or role_id not in request_id
                or any(request.get(key) != value for key, value in scope.items())
                or request.get("input_digest") != digest({
                    "messages": request.get("messages"), "response_format": request.get("response_format")
                })):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_BINDING_MISMATCH")
        _round_time(request.get("created_at"))
        requests[request_id] = request
        attempts = journal.get("attempts")
        if not isinstance(attempts, (list, tuple)) or len(attempts) > 128:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
        results: dict[str, Mapping[str, Any]] = {}
        for attempt in attempts:
            if not isinstance(attempt, Mapping) or not isinstance(attempt.get("start"), Mapping):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
            start, terminal = attempt["start"], attempt.get("result")
            attempt_id = _round_text(start.get("attempt_id"))
            if (attempt_id in attempts_seen or len(attempts_seen) >= 4096
                    or any(start.get(key) != value for key, value in scope.items())):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_BINDING_MISMATCH")
            attempts_seen.add(attempt_id)
            started = _round_time(start.get("created_at"))
            if "wire_body" in start:
                wire = json.dumps(start["wire_body"], ensure_ascii=False, sort_keys=True,
                                  separators=(",", ":"), allow_nan=False).encode("utf-8")
                if hashlib.sha256(wire).hexdigest() != start.get("body_digest"):
                    raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_HASH_MISMATCH")
            if terminal is None:
                continue
            if (not isinstance(terminal, Mapping)
                    or any(terminal.get(key) != value for key, value in scope.items())
                    or any(terminal.get(key) != start.get(key)
                           for key in ("attempt_id", "route_index", "route_digest"))
                    or _round_time(terminal.get("completed_at")) < started):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_BINDING_MISMATCH")
            if terminal.get("status") == "SUCCEEDED":
                if (not isinstance(terminal.get("response_content"), str)
                        or terminal.get("response_digest") != digest(terminal["response_content"])):
                    raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_HASH_MISMATCH")
            elif (terminal.get("status") not in {"FAILED", "INDETERMINATE"}
                  or terminal.get("response_content") is not None or terminal.get("response_digest") is not None):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
            results[attempt_id] = terminal
        final = journal.get("result")
        if final is None:
            continue
        if (not isinstance(final, Mapping)
                or any(final.get(key) != value for key, value in scope.items())):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_BINDING_MISMATCH")
        _round_time(final.get("completed_at"))
        if final.get("status") == "SUCCEEDED":
            selected = results.get(final.get("selected_attempt_id"))
            if (selected is None or selected.get("status") != "SUCCEEDED"
                    or final.get("response_digest") != selected.get("response_digest")
                    or final.get("response_content") != selected.get("response_content")):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_HASH_MISMATCH")
            succeeded_roles.add(role_id)
        elif (final.get("status") not in {"FAILED", "INDETERMINATE"}
              or any(final.get(key) is not None for key in (
                  "selected_attempt_id", "response_content", "response_digest"))):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_RECORD_INVALID")
    return {"requests": requests, "attempt_count": len(attempts_seen),
            "succeeded_roles": succeeded_roles}


def project_backtest_research_round(
    *, outcome: Mapping, record_store, execution_mode: str, replay_at: datetime,
) -> dict:
    """Project an App tick and its exact immutable team records for reporting.

    This is not a research, model-authenticity, or trading admission decision.
    The original store verifies payload hashes.  No account-wide lookup, write,
    provider call, prompt, conclusion, or raw model response is used as output.
    """
    from aq_next.contracts import digest
    from aq_next.research.team_binding import MARKET_PAPER_STRATEGY, MODEL_ROLE_IDS, ROLE_SPEC_VERSION, model_roles_for_strategy

    report: dict[str, Any] = {
        "schema_id": _RESEARCH_ROUND_SCHEMA, "status": None,
        "execution_mode": execution_mode, "replay_at": None,
        "task_id": None, "team_run_id": None, "team_binding_hash": None,
        "result_id": None, "snapshot_id": None, "snapshot_hash": None,
        "record_status": "NOT_RUN", "reason_code": None, "run_status": None,
        "created_at": None, "completed_at": None, "roles": [],
        "usage": _round_usage({}), "limitations": [], "error": None,
        "request_count": 0, "attempt_count": 0,
        "model_roles_recorded": 0, "model_roles_completed": 0,
        "five_role_execution_completed": False,
    }
    try:
        if not isinstance(outcome, Mapping):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_OUTCOME_INVALID")
        report["status"] = _round_text(outcome.get("status"), optional=True)
        if execution_mode not in {"FIVE_ROLE_TEAM", "MARKET_PAPER_TEAM", "LEGACY_SINGLE_CLIENT"}:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_EXECUTION_MODE_INVALID")
        if (not isinstance(replay_at, datetime) or replay_at.tzinfo is None
                or replay_at.utcoffset() is None):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REPLAY_TIME_INVALID")
        report["replay_at"] = replay_at.isoformat()
        sources = [outcome]
        for name in ("outcome", "limited_analysis"):
            if name in outcome:
                if not isinstance(outcome[name], Mapping):
                    raise _ResearchRoundRecordError("BACKTEST_RESEARCH_OUTCOME_INVALID")
                sources.append(outcome[name])

        def identity(*keys: str) -> str | None:
            values = {_round_text(source[key]) for source in sources
                      for key in keys if source.get(key) is not None}
            if len(values) > 1:
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_OUTCOME_BINDING_MISMATCH")
            return next(iter(values), None)

        report.update(task_id=identity("task_id", "task_key"),
                      team_run_id=identity("team_run_id", "limited_run_id", "run_id"),
                      team_binding_hash=identity("team_binding_hash"), result_id=identity("result_id"),
                      snapshot_id=identity("snapshot_id", "snapshot_ref"), snapshot_hash=identity("snapshot_hash"))
        tick_result_id = report["result_id"]
        tick_binding_hash = report["team_binding_hash"]
        limited_reference = any(source.get("limited_run_id") is not None for source in sources)
        failed_run_status = identity("team_run_status")
        if failed_run_status is not None and (
            failed_run_status not in {"FAILED", "BLOCKED"}
            or report["status"] != "FAILED"
            or any(source.get("status") != "FAILED" for source in sources
                   if source.get("team_run_status") is not None)
        ):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_OUTCOME_BINDING_MISMATCH")
        run_id = report["team_run_id"]
        if run_id is None:
            codes, error = _round_outcome_reasons(sources)
            blocked = any(source.get("status") in {"NOT_READY", "FAILED", "BLOCKED", "LIMITED_ANALYSIS"}
                          for source in sources)
            report.update(
                record_status="NOT_READY" if codes and (blocked or error is not None) else "NOT_RUN",
                reason_code=codes[0] if codes else "BACKTEST_RESEARCH_RUN_NOT_RECORDED",
                limitations=codes,
                error=error or (codes[0] if codes and blocked else None),
            )
            return report
        if record_store is None:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_STORE_UNAVAILABLE")
        run = record_store.get_run(run_id)
        if run is None:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_RECORD_MISSING")
        if not isinstance(run, Mapping) or run.get("run_id") != run_id:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
        if failed_run_status is not None and (
            run.get("status") != failed_run_status or run.get("result_id") is not None
        ):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
        for public, stored in (("task_id", "task_id"), ("team_binding_hash", "team_binding_hash"),
                               ("result_id", "result_id"), ("snapshot_id", "snapshot_ref"),
                               ("snapshot_hash", "snapshot_hash")):
            value = _round_text(run.get(stored), optional=stored in {"team_binding_hash", "result_id"})
            if report[public] is not None and report[public] != value:
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
            report[public] = value
        for key in ("snapshot_hash", "team_binding_hash", "result_id"):
            if report[key] is not None and not _ROUND_HASH.fullmatch(report[key]):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_HASH_INVALID")
        spec = _round_text(run.get("role_spec_version"))
        v2 = spec == ROLE_SPEC_VERSION
        observation = spec == "research-observation-only@1"
        if observation:
            expected_id = "OBS-RUN-" + digest({"task_id": run["task_id"], "role_spec": spec})[:24]
        else:
            identity_fields = {"task_id": run["task_id"], "snapshot_ref": run["snapshot_ref"],
                               "strategy_version": _round_text(run.get("strategy_version"))}
            if v2:
                identity_fields["role_spec_version"] = spec
            expected_id = ("TEAMRUN2-" if v2 else "TEAMRUN-") + digest(identity_fields)[:24]
        if (run_id != expected_id or (v2 and (not report["team_binding_hash"]
                or run.get("record_schema") != "AQN-TEAM-RUN-RECORD/2"))
                or (not v2 and report["team_binding_hash"] is not None)):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
        if (limited_reference and (run.get("status") != "LIMITED_ANALYSIS" or run.get("result_id") is not None)
                or observation and (run.get("mode") != "OBSERVATION_ONLY"
                                    or run.get("status") != "OBSERVATION_COMPLETED"
                                    or run.get("result_id") is not None)):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
        created = _round_time(run.get("created_at"))
        completed = _round_time(run.get("completed_at"), optional=True)
        if completed is not None and completed < created:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_TIME_INVALID")
        market_paper = execution_mode == "MARKET_PAPER_TEAM"
        if market_paper != (run.get("strategy_version") == MARKET_PAPER_STRATEGY):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_BINDING_MISMATCH")
        expected_roles = model_roles_for_strategy(run.get("strategy_version"))
        roles = record_store.list_roles(run_id)
        journals = record_store.list_requests(run_id)
        facts = _round_requests(journals, run)
        if ((not v2 and journals) or any(request.get("role_id") not in expected_roles
                                       for request in facts["requests"].values())):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_REQUEST_BINDING_MISMATCH")
        if not isinstance(roles, (list, tuple)) or len(roles) > 32:
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_RECORD_INVALID")
        order = run.get("role_order")
        if (not isinstance(order, (list, tuple)) or len(order) > 32
                or any(not isinstance(item, str) for item in order) or len(set(order)) != len(order)):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_RECORD_INVALID")
        by_role: dict[str, dict[str, Any]] = {}
        for role in roles:
            if not isinstance(role, Mapping):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_RECORD_INVALID")
            role_id = _round_text(role.get("role_id"))
            if (role_id in by_role or role_id not in order
                    or any(role.get(key) != run.get(key) for key in (
                        "run_id", "task_id", "snapshot_hash", "team_binding_hash"))
                    or role.get("record_id") != ("OBS-ROLE-" if observation else "TR-") + run_id + "-" + role_id
                    or (v2 and role.get("record_schema") != "AQN-TEAM-ROLE-RECORD/2")):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_BINDING_MISMATCH")
            if (v2 and (role_id not in {"evidence_service", *expected_roles}
                        or role.get("role_kind") != ("PROGRAM_SERVICE" if role_id == "evidence_service" else "MODEL"))
                    or observation and (role_id not in MODEL_ROLE_IDS or role.get("role_kind") != "MODEL")):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_BINDING_MISMATCH")
            role_created = _round_time(role.get("created_at"))
            role_completed = _round_time(role.get("completed_at"), optional=True)
            if role_created < created or (role_completed is not None and role_completed < role_created):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RECORD_TIME_INVALID")
            usage = _round_usage(role.get("usage"))
            if v2 and any(request_id not in facts["requests"]
                          or facts["requests"][request_id].get("role_id") != role_id
                          for request_id in usage["request_ids"]):
                raise _ResearchRoundRecordError("BACKTEST_RESEARCH_ROLE_USAGE_MISMATCH")
            by_role[role_id] = {
                "role_id": role_id, "role_kind": _round_text(role.get("role_kind")),
                "status": _round_text(role.get("status")),
                "model_version": _round_text(role.get("model_version"), optional=True),
                "usage": usage, "limitations": _round_limitations(role.get("limitations", ())),
                "error": _round_error(role.get("error")), "created_at": role["created_at"],
                "completed_at": role.get("completed_at"),
            }
        usage = _round_usage(run.get("total_usage"))
        if v2 and any(request_id not in facts["requests"] for request_id in usage["request_ids"]):
            raise _ResearchRoundRecordError("BACKTEST_RESEARCH_RUN_USAGE_MISMATCH")
        projected_roles = [by_role[role_id] for role_id in order if role_id in by_role]
        model_roles = [role for role in projected_roles if role["role_kind"] == "MODEL"]
        completed_models = [role for role in model_roles if role["status"] == "COMPLETED"
                            and role["model_version"] is not None and (role["usage"]["calls"] or 0) > 0]
        complete = (execution_mode in {"FIVE_ROLE_TEAM", "MARKET_PAPER_TEAM"} and v2 and run.get("status") == "COMPLETED"
                    and tick_result_id is not None and tick_binding_hash is not None and completed is not None
                    and set(by_role) == {"evidence_service", *expected_roles}
                    and by_role["evidence_service"]["status"] == "COMPLETED"
                    and {role["role_id"] for role in completed_models} == set(expected_roles)
                    and facts["succeeded_roles"] == set(expected_roles)
                    and all(isinstance(row.get("result"), Mapping)
                            and row["result"].get("status") == "SUCCEEDED" for row in journals))
        report.update(record_status="RECORDED" if roles else "NOT_RUN",
                      reason_code=None if roles else "BACKTEST_RESEARCH_ROLE_RECORDS_MISSING",
                      run_status=_round_text(run.get("status")), created_at=run["created_at"],
                      completed_at=run.get("completed_at"), roles=projected_roles, usage=usage,
                      limitations=_round_limitations(run.get("limitations", ())), error=_round_error(run.get("error")),
                      request_count=len(facts["requests"]), attempt_count=facts["attempt_count"],
                      model_roles_recorded=len(model_roles), model_roles_completed=len(completed_models),
                      five_role_execution_completed=complete and not market_paper)
        if market_paper:
            report["market_paper_execution_completed"] = complete
        return report
    except Exception as exc:
        # Report creation must not turn a record-read problem into an execution
        # failure, nor expose arbitrary exception text/paths/provider content.
        reason = str(exc) if isinstance(exc, _ResearchRoundRecordError) else "BACKTEST_RESEARCH_RECORD_READ_FAILED"
        report.update(record_status="NOT_READY", reason_code=reason, roles=[], usage=_round_usage({}),
                      limitations=[], error=None, request_count=0, attempt_count=0,
                      model_roles_recorded=0, model_roles_completed=0, five_role_execution_completed=False)
        return report
