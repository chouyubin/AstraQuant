"""Contract tests for the replay backtest clock (task B3, PLAN contract C3).

Every test uses a synthetic trading calendar and an injected fake monotonic
time source: no real clock, no network, no data/profile access.  Temp files
go to build/tmp-* only.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta
from pathlib import Path

import pytest

from aq_next.backtest_replay import (
    CLOCK_SPEED_MAX,
    CLOCK_SPEED_MIN,
    DEFAULT_CLOCK_SPEED,
    PAUSED,
    REPLAY_BACKTEST_CLOCK,
    ReplayBacktestClock,
    ReplayClockError,
    RUNNING,
    STOPPED,
)
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.paper_scheduler import BoundedClock, PaperSchedulerError

REPO_ROOT = Path(__file__).resolve().parents[1]


class FakeMonotonic:
    """Deterministic stand-in for time.monotonic (seconds, float)."""

    def __init__(self) -> None:
        self._now = 1000.0

    def __call__(self) -> float:
        return self._now

    def elapse(self, seconds: float) -> None:
        self._now += seconds


def synthetic_calendar(days: list[str]) -> object:
    return build_calendar(
        days=days,
        market="CN-SH-SZ",
        calendar_id="replay-clock-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


# TradingCalendar.days holds the TRADING days only; coverage spans the whole
# range.  2026-09-07 Monday .. 2026-09-11 Friday trade, the weekend
# (09-12/09-13) is covered but closed, so skip semantics are exercised.
CALENDAR_DAYS = [
    "2026-09-07", "2026-09-08", "2026-09-09", "2026-09-10", "2026-09-11",
    "2026-09-14", "2026-09-15",
]

SH_OPEN = datetime(2026, 9, 7, 9, 30, 0, tzinfo=SHANGHAI)
SH_CLOSE = datetime(2026, 9, 7, 15, 0, 0, tzinfo=SHANGHAI)


def make_clock(fake: FakeMonotonic, **kwargs) -> ReplayBacktestClock:
    return ReplayBacktestClock(
        start=kwargs.pop("start", SH_OPEN),
        calendar=kwargs.pop("calendar", synthetic_calendar(CALENDAR_DAYS)),
        time_source=fake,
        **kwargs,
    )


# ---------------------------------------------------------------------------
# speed boundary: [1, 7200], default 600, REPLAY_CLOCK_SPEED_INVALID outside
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("speed", [0.5, 0, -1, 7201, 100000])
def test_speed_out_of_range_rejected(speed):
    fake = FakeMonotonic()
    with pytest.raises(ReplayClockError) as excinfo:
        ReplayBacktestClock(
            start=SH_OPEN,
            calendar=synthetic_calendar(CALENDAR_DAYS),
            clock_speed=speed,
            time_source=fake,
        )
    assert excinfo.value.code == "REPLAY_CLOCK_SPEED_INVALID"


@pytest.mark.parametrize("speed", [CLOCK_SPEED_MIN, CLOCK_SPEED_MAX, DEFAULT_CLOCK_SPEED, 1.5])
def test_speed_boundary_values_accepted(speed):
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=speed)
    assert clock.clock_speed == float(speed)
    reading = clock()
    assert isinstance(reading, ClockReading)
    assert reading.origin == REPLAY_BACKTEST_CLOCK


def test_speed_non_number_rejected():
    fake = FakeMonotonic()
    with pytest.raises(ReplayClockError) as excinfo:
        ReplayBacktestClock(
            start=SH_OPEN,
            calendar=synthetic_calendar(CALENDAR_DAYS),
            clock_speed="600",
            time_source=fake,
        )
    assert excinfo.value.code == "REPLAY_CLOCK_SPEED_INVALID"


def test_default_speed_is_600():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    assert clock.clock_speed == 600.0


# ---------------------------------------------------------------------------
# reading semantics: origin verbatim, lower/upper bounds, BoundedClock fit
# ---------------------------------------------------------------------------

def test_reading_origin_verbatim():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    assert clock().origin == "REPLAY_BACKTEST_CLOCK"


def test_reading_lower_upper_with_speed_scaling():
    # A reading brackets one real sampling span: lower is the virtual
    # position at the sample start, upper is lower + real span x speed,
    # clamped to the close.  Scripted source: the constructor consumes
    # 1000.0; the single reading consumes before=1000.5 and after=1000.6.
    times = iter([1000.0, 1000.5, 1000.6])
    clock = ReplayBacktestClock(
        start=SH_OPEN,
        calendar=synthetic_calendar(CALENDAR_DAYS),
        clock_speed=600,
        time_source=lambda: next(times),
    )
    reading = clock()
    # lower: 0.5 real seconds x 600 = 300 virtual seconds after the open
    assert reading.lower == SH_OPEN + timedelta(seconds=300)
    # upper: lower + 0.1 real seconds x 600 = 60 virtual seconds ahead
    assert reading.upper - reading.lower == timedelta(seconds=60)
    # fits the existing BoundedClock consumption shape
    lower, upper = BoundedClock(
        reading.lower, reading.upper, reading.origin, trusted=True
    ).validated(600)
    assert lower == reading.lower and upper == reading.upper


def test_naive_start_rejected():
    fake = FakeMonotonic()
    with pytest.raises(ReplayClockError) as excinfo:
        ReplayBacktestClock(
            start=datetime(2026, 9, 7, 9, 30),
            calendar=synthetic_calendar(CALENDAR_DAYS),
            time_source=fake,
        )
    assert excinfo.value.code == "BACKTEST_REQUEST_INVALID"


def test_start_before_window_open_clamps_to_open():
    fake = FakeMonotonic()
    early = datetime(2026, 9, 7, 8, 0, 0, tzinfo=SHANGHAI)
    clock = make_clock(fake, start=early)
    assert clock.replay_now() == SH_OPEN


def test_start_after_close_moves_to_next_trading_day_open():
    fake = FakeMonotonic()
    after_close = datetime(2026, 9, 7, 15, 30, 0, tzinfo=SHANGHAI)
    clock = make_clock(fake, start=after_close)
    assert clock.current_day == date(2026, 9, 8)
    assert clock.replay_now() == datetime(2026, 9, 8, 9, 30, 0, tzinfo=SHANGHAI)


# ---------------------------------------------------------------------------
# monotonicity and rollback rejection
# ---------------------------------------------------------------------------

def test_readings_are_monotonically_nondecreasing():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=600)
    previous = None
    for step in range(50):
        if step % 3 == 0:
            fake.elapse(0.5)
        reading = clock()
        if previous is not None:
            assert reading.lower >= previous.lower
            assert reading.upper >= previous.upper
        previous = reading


def test_rollback_rejected_via_advance_to():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=600)
    clock.advance_to(datetime(2026, 9, 7, 11, 0, 0, tzinfo=SHANGHAI))
    with pytest.raises(ReplayClockError) as excinfo:
        clock.advance_to(datetime(2026, 9, 7, 10, 0, 0, tzinfo=SHANGHAI))
    assert excinfo.value.code == "CLOCK_ROLLBACK"


def test_rollback_rejected_against_watermark_without_real_time_flow():
    # Even with a frozen virtual position, an earlier target than the last
    # emitted lower bound must raise CLOCK_ROLLBACK (watermark semantics).
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=600)
    clock.advance_to(datetime(2026, 9, 8, 9, 30, 0, tzinfo=SHANGHAI))
    with pytest.raises(ReplayClockError) as excinfo:
        clock.advance_to(datetime(2026, 9, 7, 14, 0, 0, tzinfo=SHANGHAI))
    assert excinfo.value.code == "CLOCK_ROLLBACK"


def test_naive_advance_target_rejected():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    with pytest.raises(ReplayClockError):
        clock.advance_to(datetime(2026, 9, 7, 10, 0))


# ---------------------------------------------------------------------------
# session-window upper clamp
# ---------------------------------------------------------------------------

def test_upper_clamped_to_session_close():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=7200)
    # 7200x: the whole 5.5h window would elapse in 2.75 real seconds.
    fake.elapse(100.0)
    reading = clock()
    assert reading.lower == SH_CLOSE
    assert reading.upper == SH_CLOSE


def test_upper_never_exceeds_close_while_flowing():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=7200)
    for _ in range(10):
        fake.elapse(0.2)
        reading = clock()
        assert reading.upper <= SH_CLOSE
        assert reading.lower <= SH_CLOSE


def test_speed_one_advances_real_rate_within_window():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=1)
    fake.elapse(1800.0)
    reading = clock()
    assert reading.lower == SH_OPEN + timedelta(seconds=1800)
    assert reading.upper == reading.lower


# ---------------------------------------------------------------------------
# non-trading day skip (R3/S5)
# ---------------------------------------------------------------------------

def test_non_trading_day_start_skipped_to_next_trading_day():
    fake = FakeMonotonic()
    saturday = datetime(2026, 9, 12, 10, 0, 0, tzinfo=SHANGHAI)
    clock = make_clock(fake, start=saturday)
    assert clock.current_day == date(2026, 9, 14)
    assert clock.replay_now() == datetime(2026, 9, 14, 9, 30, 0, tzinfo=SHANGHAI)


def test_advance_next_day_skips_weekend():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    assert clock.current_day == date(2026, 9, 7)
    # Tue, Wed, Thu, Fri then straight over the weekend to Monday 09-14.
    assert clock.advance_next_day() == date(2026, 9, 8)
    assert clock.advance_next_day() == date(2026, 9, 9)
    assert clock.advance_next_day() == date(2026, 9, 10)
    assert clock.advance_next_day() == date(2026, 9, 11)
    assert clock.advance_next_day() == date(2026, 9, 14)
    assert clock.replay_now() == datetime(2026, 9, 14, 9, 30, 0, tzinfo=SHANGHAI)


def test_trading_day_progression_keeps_readings_monotonic():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=7200)
    previous = clock()
    for _ in range(4):
        fake.elapse(1.0)
        clock.advance_next_day()
        reading = clock()
        assert reading.lower >= previous.upper
        assert reading.origin == REPLAY_BACKTEST_CLOCK
        previous = reading


def test_calendar_outside_coverage_fails_closed():
    fake = FakeMonotonic()
    far_future = datetime(2030, 1, 1, 10, 0, 0, tzinfo=SHANGHAI)
    with pytest.raises(Exception) as excinfo:
        make_clock(fake, start=far_future)
    assert "CALENDAR_OUTSIDE_VERIFIED_COVERAGE" in str(excinfo.value)


# ---------------------------------------------------------------------------
# terminal-state machine (C3): PAUSE / STOP / STOPPED / COMPLETED / FAILED
# ---------------------------------------------------------------------------

def test_pause_idles_the_clock_and_resume_continues():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=600)
    fake.elapse(1.0)
    before = clock.replay_now()
    clock.pause()
    assert clock.state == PAUSED
    fake.elapse(30.0)
    assert clock.replay_now() == before  # frozen during pause
    frozen_reading = clock()
    assert frozen_reading.lower == before
    clock.resume()
    assert clock.state == RUNNING
    fake.elapse(1.0)
    after = clock.replay_now()
    assert after > before


def test_pause_blocks_advance_until_resume():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    clock.pause()
    with pytest.raises(ReplayClockError):
        clock.advance_next_day()
    clock.resume()
    assert clock.advance_next_day() == date(2026, 9, 8)


def test_stop_completes_current_day_then_stopped_terminal():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=7200)
    clock.advance_next_day()  # now on 09-08
    assert clock.state == RUNNING
    clock.request_stop()
    assert clock.stop_requested is True
    assert clock.state == RUNNING  # stop takes effect after the current day
    fake.elapse(100.0)  # run the current replay day to its close
    reading = clock()
    assert reading.lower == datetime(2026, 9, 8, 15, 0, 0, tzinfo=SHANGHAI)
    clock.stop()  # runner finalizes once the day completed
    assert clock.state == STOPPED
    with pytest.raises(ReplayClockError) as excinfo:
        clock.advance_next_day()
    assert excinfo.value.code == "BACKTEST_RUN_TERMINAL"
    with pytest.raises(ReplayClockError) as excinfo:
        clock.pause()
    assert excinfo.value.code == "BACKTEST_RUN_TERMINAL"
    with pytest.raises(ReplayClockError) as excinfo:
        clock.resume()
    assert excinfo.value.code == "BACKTEST_RUN_TERMINAL"


def test_stopped_cannot_restart_via_control():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    clock.request_stop()
    clock.stop()
    with pytest.raises(ReplayClockError) as excinfo:
        clock.control("ACTIVATE")
    assert excinfo.value.code == "BACKTEST_RUN_TERMINAL"


def test_control_dispatches_existing_scheduler_vocabulary():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    clock.control("PAUSE")
    assert clock.state == PAUSED
    clock.control("ACTIVATE")
    assert clock.state == RUNNING
    clock.control("STOP")
    assert clock.stop_requested is True
    with pytest.raises(ReplayClockError) as excinfo:
        clock.control("RESET")
    assert excinfo.value.code == "SCHEDULE_CONTROL_INVALID"


def test_complete_and_fail_are_terminal():
    fake = FakeMonotonic()
    clock = make_clock(fake)
    clock.complete()
    assert clock.state == "COMPLETED"
    with pytest.raises(ReplayClockError):
        clock.advance_next_day()
    fake2 = FakeMonotonic()
    clock2 = make_clock(fake2)
    clock2.fail()
    assert clock2.state == "FAILED"
    with pytest.raises(ReplayClockError) as excinfo:
        clock2()
    assert excinfo.value.code == "BACKTEST_RUN_TERMINAL"


def test_status_projection_fields():
    fake = FakeMonotonic()
    clock = make_clock(fake, clock_speed=600)
    status = clock.status()
    assert status["state"] == RUNNING
    assert status["origin"] == REPLAY_BACKTEST_CLOCK
    assert status["clock_speed"] == 600.0
    assert status["stop_requested"] is False
    assert status["current_day"] == "2026-09-07"
    assert "replay_now" in status


def test_custom_session_window_used_for_clamp():
    fake = FakeMonotonic()
    windows = (("09:30:00", "11:30:00", "11:30:00"),)
    clock = make_clock(fake, clock_speed=7200, session_windows=windows)
    fake.elapse(100.0)
    reading = clock()
    assert reading.lower == datetime(2026, 9, 7, 11, 30, 0, tzinfo=SHANGHAI)
    assert reading.upper == reading.lower


def test_invalid_session_window_rejected():
    fake = FakeMonotonic()
    with pytest.raises(ReplayClockError) as excinfo:
        make_clock(fake, session_windows=(("15:00:00", "09:30:00", "15:00:00"),))
    assert excinfo.value.code == "BACKTEST_REQUEST_INVALID"
