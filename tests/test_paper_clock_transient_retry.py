from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aq_next.data import paper_market_data as market
from aq_next.persistence.ledger import ClockReading


_READING = ClockReading(
    datetime(2026, 11, 20, 6, 0, tzinfo=timezone.utc),
    datetime(2026, 11, 20, 6, 0, 1, tzinfo=timezone.utc),
    "WINDOWS_NTP_TIME_ALIYUN_COM@1",
)


class _ClockFault(RuntimeError):
    """Stand-in for PaperRuntimeResourceError carrying a stable code."""

    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def _sequence(*outcomes):
    """Return (read_clock, calls, sleeps) over a fixed outcome list."""
    remaining = list(outcomes)
    calls: list[int] = []
    sleeps: list[float] = []

    def read_clock():
        calls.append(len(calls))
        outcome = remaining.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    def sleep(seconds):
        sleeps.append(seconds)

    return read_clock, calls, sleeps, sleep


def test_a_realigning_window_is_re_read_until_the_clock_answers(monkeypatch) -> None:
    reading = _READING
    read_clock, calls, sleeps, sleep = _sequence(
        _ClockFault("PAPER_TRUSTED_CLOCK_REALIGNING"),
        _ClockFault("PAPER_TRUSTED_CLOCK_REFRESHING"),
        reading,
    )
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)

    resolved = market._read_clock_with_transient_retry(read_clock)

    assert resolved is reading
    assert len(calls) == 3
    assert sleeps == [market._CLOCK_READ_RETRY_SECONDS] * 2


def test_persistent_realignment_fails_after_the_bounded_attempts(monkeypatch) -> None:
    fault = _ClockFault("PAPER_TRUSTED_CLOCK_REALIGNING")
    read_clock, calls, sleeps, sleep = _sequence(fault, fault, fault, fault)
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)

    with pytest.raises(_ClockFault) as caught:
        market._read_clock_with_transient_retry(read_clock)

    assert caught.value is fault
    assert len(calls) == market._CLOCK_READ_RETRY_ATTEMPTS
    assert len(sleeps) == market._CLOCK_READ_RETRY_ATTEMPTS - 1


def test_a_stale_sample_is_not_retried(monkeypatch) -> None:
    fault = _ClockFault("PAPER_TRUSTED_CLOCK_STALE")
    read_clock, calls, sleeps, sleep = _sequence(fault, object())
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)

    with pytest.raises(_ClockFault) as caught:
        market._read_clock_with_transient_retry(read_clock)

    assert caught.value is fault
    assert len(calls) == 1
    assert sleeps == []


def test_a_fault_without_a_code_is_not_retried(monkeypatch) -> None:
    read_clock, calls, sleeps, sleep = _sequence(ValueError("boom"), object())
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)

    with pytest.raises(ValueError):
        market._read_clock_with_transient_retry(read_clock)

    assert len(calls) == 1
    assert sleeps == []


def test_reading_re_reads_a_transient_windows_and_returns_the_interval(monkeypatch) -> None:
    reading = _READING
    read_clock, calls, sleeps, sleep = _sequence(
        _ClockFault("PAPER_TRUSTED_CLOCK_REALIGNING"),
        reading,
    )
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)
    owner = SimpleNamespace(_clock=read_clock)

    assert market.ObservedPaperMarketData._reading(owner) is reading
    assert len(calls) == 2


def test_reading_still_translates_a_stale_sample_into_the_market_error(monkeypatch) -> None:
    fault = _ClockFault("PAPER_TRUSTED_CLOCK_STALE")
    read_clock, calls, sleeps, sleep = _sequence(fault, object())
    monkeypatch.setattr(market.monotonic_time, "sleep", sleep)
    owner = SimpleNamespace(_clock=read_clock)

    with pytest.raises(market.PaperMarketDataError) as caught:
        market.ObservedPaperMarketData._reading(owner)

    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert len(calls) == 1

