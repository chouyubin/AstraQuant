"""Sourced trading calendar: coverage, grades, cache and the "no guessing" rule.

The fixture window is the *real* published A-share calendar for
2026-09-14..2026-10-16, taken from Sina via ``tool_trade_date_hist_sina``.  It
is used literally because it contains exactly the cases that separate a sourced
calendar from weekday arithmetic:

* ``2026-09-25`` is a **Friday that is not a trading day** (holiday), and
* ``2026-09-19`` is a Saturday, and
* ``2026-10-01``..``2026-10-07`` are the National Day closure, while
  ``2026-09-28``..``2026-09-30`` are ordinary trading days around it.

A "remove Saturdays and Sundays" implementation would wrongly include
2026-09-25 and would have no way to know about the October closure.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path

import pytest

from aq_next.data.trading_calendar import (
    CACHE_FILE_NAME,
    GRADE_SOURCE_VERIFIED,
    GRADE_SYNTHETIC_TEST,
    GRADE_USER_DECLARED,
    TradingCalendar,
    TradingCalendarError,
    TradingCalendarProducer,
    build_calendar,
    content_version_of,
)


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")

# The real published window (see module docstring).
REAL_DAYS = (
    "2026-09-14", "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18",
    "2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24",
    "2026-09-28", "2026-09-29", "2026-09-30",
    "2026-10-08", "2026-10-09",
    "2026-10-12", "2026-10-13", "2026-10-14", "2026-10-15", "2026-10-16",
)


def _clock():
    return datetime(2026, 9, 19, 14, 0, tzinfo=SHANGHAI)


def _fixture_calendar(days=REAL_DAYS, **overrides) -> TradingCalendar:
    values = {
        "days": days,
        "market": "CN",
        "calendar_id": "CN-EXCHANGE-SSE",
        "source": "fixture-sina-20260914-20261016",
        "source_grade": GRADE_SOURCE_VERIFIED,
        "acquired_at": "2026-09-19T14:00:00+08:00",
    }
    values.update(overrides)
    return build_calendar(**values)


class FakeSource:
    def __init__(self, days=REAL_DAYS, *, fail: str | None = None) -> None:
        self.days = days
        self.fail = fail
        self.calls = 0

    def __call__(self):
        self.calls += 1
        if self.fail:
            raise TradingCalendarError(self.fail)
        return self.days


# --- 1. the calendar comes from the source, not from arithmetic -------------


def test_a_friday_holiday_is_not_a_trading_day() -> None:
    """2026-09-25 is a Friday and still not a trading day.

    This is the case a Mon-Fri implementation cannot get right.
    """
    calendar = _fixture_calendar()

    assert calendar.is_trading_day("2026-09-25") is False
    # ...while the weekdays around it that the source does list are trading days.
    assert calendar.is_trading_day("2026-09-24") is True
    assert calendar.is_trading_day("2026-09-28") is True


def test_weekends_are_not_trading_days() -> None:
    calendar = _fixture_calendar()

    assert calendar.is_trading_day("2026-09-19") is False  # Saturday
    assert calendar.is_trading_day("2026-09-20") is False  # Sunday


def test_the_national_day_closure_is_respected() -> None:
    calendar = _fixture_calendar()

    for day in ("2026-10-01", "2026-10-02", "2026-10-05", "2026-10-06", "2026-10-07"):
        assert calendar.is_trading_day(day) is False, day
    assert calendar.is_trading_day("2026-10-08") is True


def test_the_calendar_is_not_the_set_of_weekdays_in_the_range() -> None:
    """The stated days must differ from weekday arithmetic over the same span."""
    calendar = _fixture_calendar()
    weekdays = {
        (date(2026, 9, 14) + timedelta(days=offset)).isoformat()
        for offset in range((date(2026, 10, 16) - date(2026, 9, 14)).days + 1)
    }
    weekdays = {day for day in weekdays if date.fromisoformat(day).weekday() < 5}

    assert set(calendar.days) != weekdays
    assert weekdays - set(calendar.days)  # a weekday the exchange was closed


# --- 2. coverage is a claim, and outside it the answer is UNKNOWN -----------


def test_outside_the_verified_range_the_answer_is_unknown_not_false() -> None:
    calendar = _fixture_calendar()

    assert calendar.is_trading_day("2026-01-05") is None
    assert calendar.is_trading_day("2027-03-01") is None
    assert calendar.covers("2026-01-05") is False
    assert calendar.covers("2026-09-21") is True


def test_days_within_refuses_a_span_it_cannot_verify() -> None:
    calendar = _fixture_calendar()

    assert calendar.days_within("2026-09-14", "2026-09-30") == tuple(
        day for day in REAL_DAYS if "2026-09-14" <= day <= "2026-09-30"
    )
    with pytest.raises(TradingCalendarError, match="CALENDAR_OUTSIDE_VERIFIED_COVERAGE"):
        calendar.days_within("2026-09-14", "2026-12-31")
    with pytest.raises(TradingCalendarError, match="CALENDAR_WINDOW_INVALID"):
        calendar.days_within("2026-09-30", "2026-09-14")


def test_a_year_boundary_span_needs_coverage_on_both_sides() -> None:
    """A calendar ending 2026-12-31 cannot answer a 2027 question."""
    days = ("2026-12-29", "2026-12-30", "2026-12-31")
    calendar = _fixture_calendar(days=days)

    assert calendar.is_trading_day("2026-12-31") is True
    assert calendar.is_trading_day("2027-01-04") is None
    with pytest.raises(TradingCalendarError, match="CALENDAR_OUTSIDE_VERIFIED_COVERAGE"):
        calendar.days_within("2026-12-29", "2027-01-04")


# --- 3. source grade is recorded and stays distinguishable ------------------


@pytest.mark.parametrize(
    "grade", [GRADE_SYNTHETIC_TEST, GRADE_USER_DECLARED, GRADE_SOURCE_VERIFIED]
)
def test_the_source_grade_is_recorded_verbatim(grade: str) -> None:
    calendar = _fixture_calendar(source_grade=grade)

    assert calendar.source_grade == grade
    assert calendar.body()["source_grade"] == grade


def test_an_unknown_source_grade_is_refused() -> None:
    with pytest.raises(TradingCalendarError, match="CALENDAR_GRADE_INVALID"):
        _fixture_calendar(source_grade="TRUST_ME")


def test_a_synthetic_calendar_is_never_relabelled_as_source_verified() -> None:
    """Grade survives a cache round-trip, so it cannot be upgraded by accident."""
    calendar = _fixture_calendar(source_grade=GRADE_SYNTHETIC_TEST)

    restored = TradingCalendar.from_body(json.loads(json.dumps(calendar.body())))

    assert restored.source_grade == GRADE_SYNTHETIC_TEST


# --- 4. structural refusals --------------------------------------------------


def test_a_calendar_must_be_ordered_unique_and_non_empty() -> None:
    with pytest.raises(TradingCalendarError, match="CALENDAR_EMPTY"):
        _fixture_calendar(days=())
    # build_calendar normalises source data: it sorts and de-duplicates rather
    # than rejecting, because a raw upstream list may legitimately repeat a day.
    assert _fixture_calendar(days=("2026-09-16", "2026-09-14")).days == (
        "2026-09-14", "2026-09-16",
    )
    assert _fixture_calendar(days=("2026-09-14", "2026-09-14")).days == ("2026-09-14",)
    # The strict form still refuses a hand-built inconsistent record.
    with pytest.raises(TradingCalendarError, match="CALENDAR_DUPLICATE_DAY"):
        TradingCalendar(
            market="CN", calendar_id="c", source="s", source_grade=GRADE_SOURCE_VERIFIED,
            coverage_start="2026-09-14", coverage_end="2026-09-14",
            acquired_at="2026-09-19T14:00:00+08:00",
            content_version=content_version_of(["2026-09-14", "2026-09-14"]),
            days=("2026-09-14", "2026-09-14"),
        )


def test_coverage_endpoints_must_be_real_trading_days() -> None:
    with pytest.raises(TradingCalendarError, match="CALENDAR_COVERAGE_INCONSISTENT"):
        TradingCalendar(
            market="CN", calendar_id="c", source="s", source_grade=GRADE_SOURCE_VERIFIED,
            coverage_start="2026-09-01", coverage_end="2026-09-30",
            acquired_at="2026-09-19T14:00:00+08:00",
            content_version=content_version_of(["2026-09-14"]),
            days=("2026-09-14",),
        )


def test_a_tampered_content_version_is_detected_on_read() -> None:
    """The recorded version must match the days it claims to describe."""
    body = _fixture_calendar().body()
    body["content_version"] = "0" * 64

    with pytest.raises(TradingCalendarError, match="CALENDAR_CONTENT_VERSION_MISMATCH"):
        TradingCalendar.from_body(body)


def test_a_changed_day_with_a_stale_version_is_detected_on_read() -> None:
    """Swapping a trading day must not pass while the old version is kept."""
    body = _fixture_calendar().body()
    days = list(body["days"])
    # 2026-09-25 is a Friday inside the span that the source does NOT list, so
    # swapping it in keeps the list ordered, unique and coverage-consistent --
    # the only thing that can catch it is the content version.
    days[days.index("2026-09-21")] = "2026-09-25"
    body["days"] = sorted(days)

    with pytest.raises(TradingCalendarError, match="CALENDAR_CONTENT_VERSION_MISMATCH"):
        TradingCalendar.from_body(body)


def test_an_unsupported_schema_is_refused_by_name() -> None:
    body = _fixture_calendar().body()
    body["schema"] = "AQN-TRADING-CALENDAR/0"

    with pytest.raises(TradingCalendarError, match="CALENDAR_SCHEMA_UNSUPPORTED"):
        TradingCalendar.from_body(body)


# --- 5. the producer: fetch, cache, and honest failure ----------------------


def test_refresh_fetches_and_caches(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    source = FakeSource()
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=source, clock=_clock)

    calendar = producer.refresh()

    assert source.calls == 1
    assert calendar.source_grade == GRADE_SOURCE_VERIFIED
    assert (tmp_path / CACHE_FILE_NAME).is_file()
    status = producer.status()
    assert status["status"] == "CACHED"
    assert status["coverage_start"] == "2026-09-14"
    assert status["coverage_end"] == "2026-10-16"
    assert status["projection_date"] == "2026-09-19"
    assert status["next_trading_day"] == "2026-09-21"
    assert source.calls == 1, "status reads only the existing cache"


def test_a_cached_calendar_that_already_covers_the_window_is_reused(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    source = FakeSource()
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=source, clock=_clock)
    producer.refresh()

    resolved = producer.resolve(start="2026-09-14", end="2026-09-30")

    assert resolved.days_within("2026-09-14", "2026-09-30")
    assert source.calls == 1, "a covering cache must not trigger a fetch"


def test_a_refresh_failure_falls_back_to_the_cache_when_it_covers(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)
    producer.refresh()

    offline = TradingCalendarProducer(
        tmp_path, profile_lease=profile_lease, fetch=FakeSource(fail="CALENDAR_FETCH_FAILED"), clock=_clock
    )
    resolved = offline.resolve(start="2026-09-21", end="2026-09-30")

    assert resolved.is_trading_day("2026-09-21") is True


def test_a_refresh_failure_is_reported_when_the_cache_cannot_cover(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """No guessed or shortened range: the failure is surfaced."""
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)
    producer.refresh()

    offline = TradingCalendarProducer(
        tmp_path, profile_lease=profile_lease, fetch=FakeSource(fail="CALENDAR_FETCH_FAILED"), clock=_clock
    )
    with pytest.raises(
        TradingCalendarError, match="CALENDAR_REFRESH_FAILED_CACHE_INSUFFICIENT"
    ):
        offline.resolve(start="2027-01-04", end="2027-01-08")


def test_a_fetch_that_does_not_cover_the_window_is_refused(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    source = FakeSource(days=("2026-09-14", "2026-09-15"))
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=source, clock=_clock)

    with pytest.raises(TradingCalendarError, match="CALENDAR_OUTSIDE_VERIFIED_COVERAGE"):
        producer.resolve(start="2026-09-14", end="2026-09-30")


def test_an_empty_fetch_is_an_error_not_an_empty_calendar(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(days=()), clock=_clock)

    with pytest.raises(TradingCalendarError, match="CALENDAR_EMPTY"):
        producer.refresh()
    assert not (tmp_path / CACHE_FILE_NAME).exists()


def test_an_unreadable_cache_is_reported_rather_than_silently_ignored(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    with profile_lease.commit_operation():
        (tmp_path / CACHE_FILE_NAME).write_text("{not json", encoding="utf-8")
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)

    assert producer.status()["status"] == "CACHE_UNREADABLE"
    # resolve() may recover by fetching, but it must not pretend the cache was fine.
    resolved = producer.resolve(start="2026-09-21", end="2026-09-30")
    assert resolved.is_trading_day("2026-09-21") is True


def test_status_reports_no_calendar_before_anything_is_fetched(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    status = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock).status()

    assert status["status"] == "NO_CALENDAR"
    assert status["market"] == "CN"


# --- 6. the module does not consult quote data ------------------------------


def test_the_calendar_does_not_take_quote_data_as_input() -> None:
    """A missing quote for one instrument must never close the exchange.

    Enforced structurally: the producer's fetch returns dates, and there is no
    parameter anywhere that accepts prices, volumes or per-instrument rows.
    """
    import inspect

    from aq_next.data import trading_calendar

    for name in ("build_calendar", "content_version_of"):
        signature = inspect.signature(getattr(trading_calendar, name))
        assert not any(
            token in parameter.lower()
            for parameter in signature.parameters
            for token in ("quote", "price", "volume", "bar")
        )
    producer_signature = inspect.signature(TradingCalendarProducer.__init__)
    assert "quote" not in producer_signature.parameters
    assert "prices" not in producer_signature.parameters


# --- 7. upcoming(): the horizon, not a fixed span ---------------------------


def test_upcoming_takes_the_next_horizon_days_from_a_reference_date(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)

    calendar, days = producer.upcoming(as_of="2026-09-19", horizon=5)

    assert days == ("2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24", "2026-09-28")
    assert calendar.source_grade == GRADE_SOURCE_VERIFIED


def test_upcoming_reports_an_insufficient_horizon_rather_than_shortening_it(tmp_path: Path, isolated_profile_lease_factory) -> None:
    """Only the horizon must be covered -- but it must be covered fully."""
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)

    with pytest.raises(TradingCalendarError, match="CALENDAR_COVERAGE_INSUFFICIENT"):
        producer.upcoming(as_of="2026-10-12", horizon=10)  # only 5 days remain


def test_upcoming_reuses_a_cache_that_already_covers_the_horizon(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    source = FakeSource()
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=source, clock=_clock)
    producer.refresh()

    producer.upcoming(as_of="2026-09-19", horizon=5)

    assert source.calls == 1


def test_upcoming_does_not_trust_a_cache_from_another_source_or_grade(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    days = REAL_DAYS
    cache = build_calendar(
        days=days, market="CN", calendar_id="CN-EXCHANGE-SSE",
        source="different-calendar-source", source_grade=GRADE_SOURCE_VERIFIED,
        acquired_at="2026-09-19T14:00:00+08:00",
    )
    producer = TradingCalendarProducer(
        tmp_path, profile_lease=profile_lease, fetch=FakeSource(fail="CALENDAR_FETCH_FAILED"), clock=_clock
    )
    producer._write_cache(cache)
    with pytest.raises(TradingCalendarError, match="CALENDAR_FETCH_FAILED"):
        producer.upcoming(as_of="2026-09-19", horizon=5)


def test_upcoming_refuses_a_non_positive_horizon(tmp_path: Path, isolated_profile_lease_factory) -> None:
    profile_lease = isolated_profile_lease_factory(tmp_path)
    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)

    for horizon in (0, -1):
        with pytest.raises(TradingCalendarError, match="CALENDAR_HORIZON_INVALID"):
            producer.upcoming(as_of="2026-09-19", horizon=horizon)


def test_calendar_worker_child_normalizes_only_inside_bounded_protocol(tmp_path, monkeypatch):
    from aq_next.data import trading_calendar

    request_path = tmp_path / "request.json"
    result_path = tmp_path / "result.json"
    request_path.write_text(
        json.dumps({"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1"}), encoding="utf-8"
    )
    monkeypatch.setattr(
        trading_calendar, "_fetch_akshare_sina_calendar_direct",
        lambda: ("2026-09-16", "2026-09-14", "2026-09-14"),
    )

    assert trading_calendar.worker_main([str(request_path), str(result_path)]) == 0
    result = json.loads(result_path.read_text(encoding="utf-8"))
    assert result == {
        "schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
        "source": "akshare-tool-trade-date-hist-sina",
        "days": ["2026-09-14", "2026-09-16"], "error_code": None,
    }


def test_calendar_worker_child_rejects_non_exact_request(tmp_path):
    from aq_next.data import trading_calendar

    request_path = tmp_path / "request.json"
    result_path = tmp_path / "result.json"
    request_path.write_text(
        '{"schema":"AQN-SINA-TRADING-CALENDAR-WORKER/1","fixture_days":[]}',
        encoding="utf-8",
    )
    assert trading_calendar.worker_main([str(request_path), str(result_path)]) == 0
    result = json.loads(result_path.read_text(encoding="utf-8"))
    assert result["ok"] is False
    assert result["days"] == []
    assert result["error_code"] == "CALENDAR_WORKER_REQUEST_INVALID"


def test_calendar_parent_worker_accepts_valid_result_and_uses_fixed_source(tmp_path, monkeypatch):
    from aq_next.data import sina_minute_worker, trading_calendar

    seen = {}

    def run_worker(command, *, deadline, environment):
        seen["command"] = command
        seen["deadline"] = deadline
        seen["environment"] = environment
        request_path, result_path = map(Path, command[-2:])
        assert json.loads(request_path.read_text(encoding="utf-8")) == {
            "schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1",
        }
        result_path.write_text(json.dumps({
            "schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
            "source": "akshare-tool-trade-date-hist-sina",
            "days": ["2026-09-14", "2026-09-16"], "error_code": None,
        }), encoding="utf-8")
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", run_worker)
    monkeypatch.setattr(trading_calendar.sys, "frozen", False, raising=False)
    days = trading_calendar.fetch_akshare_sina_calendar()
    assert days == ("2026-09-14", "2026-09-16")
    assert seen["command"][1:4] == ["-m", "aq_next.desktop", "--aqn-internal-trading-calendar-worker"]
    assert seen["deadline"] > 0
    assert "PATH" in seen["environment"]


@pytest.mark.parametrize("result", [
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/0", "ok": True,
     "source": "akshare-tool-trade-date-hist-sina", "days": ["2026-09-14"], "error_code": None},
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
     "source": "OTHER", "days": ["2026-09-14"], "error_code": None},
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
     "source": "akshare-tool-trade-date-hist-sina", "days": ["2026-09-16", "2026-09-14"], "error_code": None},
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
     "source": "akshare-tool-trade-date-hist-sina", "days": ["2026-09-14", "2026-09-14"], "error_code": None},
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
     "source": "akshare-tool-trade-date-hist-sina", "days": ["2026-02-30"], "error_code": None},
    {"schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
     "source": "akshare-tool-trade-date-hist-sina", "days": ["2026-09-14"], "error_code": None,
     "extra": True},
])
def test_calendar_parent_rejects_malformed_worker_results(tmp_path, monkeypatch, result):
    from aq_next.data import sina_minute_worker, trading_calendar

    def run_worker(command, *, deadline, environment):
        Path(command[-1]).write_text(json.dumps(result), encoding="utf-8")
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", run_worker)
    monkeypatch.setattr(trading_calendar.sys, "frozen", False, raising=False)
    with pytest.raises(TradingCalendarError, match="CALENDAR_WORKER_RESULT_INVALID"):
        trading_calendar.fetch_akshare_sina_calendar()


def test_calendar_parent_deadline_includes_result_validation(tmp_path, monkeypatch):
    from aq_next.data import sina_minute_worker, trading_calendar

    ticks = iter((0.0, 0.0, 0.0, 30.0))
    monkeypatch.setattr(trading_calendar.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(trading_calendar.sys, "frozen", False, raising=False)

    def run_worker(command, *, deadline, environment):
        Path(command[-1]).write_text(json.dumps({
            "schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": True,
            "source": "akshare-tool-trade-date-hist-sina",
            "days": ["2026-09-14"], "error_code": None,
        }), encoding="utf-8")
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", run_worker)
    with pytest.raises(TradingCalendarError, match="CALENDAR_WORKER_TIMEOUT"):
        trading_calendar.fetch_akshare_sina_calendar()


def test_calendar_worker_failure_does_not_replace_existing_cache(tmp_path, monkeypatch, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    from aq_next.data import sina_minute_worker

    producer = TradingCalendarProducer(tmp_path, profile_lease=profile_lease, fetch=FakeSource(), clock=_clock)
    producer.refresh()
    cache_before = producer.cache_path.read_bytes()

    def failed_worker(command, *, deadline, environment):
        Path(command[-1]).write_text(json.dumps({
            "schema": "AQN-SINA-TRADING-CALENDAR-WORKER/1", "ok": False,
            "source": "akshare-tool-trade-date-hist-sina", "days": [],
            "error_code": "CALENDAR_FETCH_FAILED",
        }), encoding="utf-8")
        return 0

    monkeypatch.setattr(sina_minute_worker, "_run_worker_process", failed_worker)
    with pytest.raises(TradingCalendarError, match="CALENDAR_FETCH_FAILED"):
        TradingCalendarProducer(tmp_path, profile_lease=profile_lease, clock=_clock).refresh()
    assert producer.cache_path.read_bytes() == cache_before
