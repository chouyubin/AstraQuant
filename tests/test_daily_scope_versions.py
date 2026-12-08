"""Controlled D023/D024 proposal checks: synthetic fixtures only.

Every fixture below is labelled controlled data; no live data, no network and
no existing whole-suite runs.  A fixture calendar carrying the SOURCE_VERIFIED
enum value is still synthetic data -- the grade is a data check, never Source
proof.
"""

from __future__ import annotations

from dataclasses import FrozenInstanceError
from datetime import date, datetime, timedelta, timezone
import hashlib

import pytest

from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
    MARKET as DIRECTORY_MARKET,
    PROVIDER_ID as DIRECTORY_PROVIDER_ID,
    SCHEMA as DIRECTORY_SCHEMA,
    _catalog_digest,
)
from aq_next.data.four_board_directory import (
    MARKET as FOUR_BOARD_MARKET,
    SCHEMA as FOUR_BOARD_SCHEMA,
    _canonical_bytes as _directory_canonical_bytes,
)
from aq_next.data.trading_calendar import (
    GRADE_SOURCE_VERIFIED,
    GRADE_SYNTHETIC_TEST,
    TradingCalendar,
    content_version_of,
)
from aq_next.daily_scope_versions import (
    DailyScopeVersionError,
    DailyScopeVersionProposal,
    PROPOSAL_SCHEMA,
    plan_daily_calendar_version,
    plan_daily_universe_version,
)

BASE_ID = "acct-fixture/base"
CAL_CURRENT_ID = "acct-fixture/cal-v0"
UNI_CURRENT_ID = "acct-fixture/uni-v0"


def _cn(year: int, month: int, day: int, hour: int, minute: int = 0, second: int = 0) -> datetime:
    return datetime(
        year, month, day, hour, minute, second, tzinfo=timezone(timedelta(hours=8)),
    )


def _controlled_days(start, end, *, omit=frozenset(), weekend=frozenset()):
    """Synthetic source days.

    Weekdays are generated HERE inside the fixture only; the planner itself
    never derives tradability from weekday rules.  ``weekend`` adds a trading
    Saturday and ``omit`` drops a weekday so tests can prove the planner just
    follows the source tuple.
    """
    out = []
    day = start
    while day <= end:
        iso = day.isoformat()
        if day in weekend:
            out.append(iso)
        elif day.weekday() < 5 and iso not in omit:
            out.append(iso)
        day += timedelta(days=1)
    return tuple(out)


def _calendar(days, *, acquired_at="2026-11-04T16:30:00Z", source_grade=GRADE_SOURCE_VERIFIED):
    return TradingCalendar(
        market="CN_A_FIXTURE",
        calendar_id="fixture-controlled-calendar",
        source="fixture-controlled-source",
        source_grade=source_grade,
        coverage_start=days[0],
        coverage_end=days[-1],
        acquired_at=acquired_at,
        content_version=content_version_of(days),
        days=days,
    )


def _row(code, suffix, listing_date):
    if suffix == "SH":
        board = "SH_STAR" if code.startswith(("688", "689")) else "SH_MAIN"
    else:
        board = "SZ_CHINEXT" if code.startswith(("300", "301", "302")) else "SZ_MAIN"
    return CatalogRow(
        code=code,
        symbol=f"{code}.{suffix}",
        instrument_id=f"CN.{suffix}.{code}",
        name=f"Fixture {code}",
        board=board,
        last_price=None,
        turnover=None,
        source_as_of=None,
        listing_date=listing_date,
        product_status="L",
    )


def _eastmoney_directory(rows, *, observed_at, complete=True):
    rows = tuple(rows)
    return AshareDirectory(
        schema=DIRECTORY_SCHEMA,
        provider_id=DIRECTORY_PROVIDER_ID,
        source_identity="fixture-controlled-membership",
        observed_at=observed_at,
        source_as_of=None,
        market=DIRECTORY_MARKET,
        reported_total=len(rows),
        retrieved_count=len(rows),
        eligible_count=len(rows),
        complete=complete,
        rows=rows,
        exclusion_reasons=(),
        digest=_catalog_digest(rows),
    )


def _four_board_directory(rows, *, observed_at, months):
    rows = tuple(rows)
    partition = DirectoryPartition(
        partition_id="SSE_A",
        provider_id="OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY",
        domain="SSE",
        query_identity="fixture-controlled-query",
        observed_at=observed_at,
        reported_total=len(rows),
        retrieved_count=len(rows),
        eligible_count=len(rows),
        excluded_count=0,
        exclusion_reasons=(),
        coverage_basis="fixture-controlled",
    )
    digest = hashlib.sha256(_directory_canonical_bytes({
        "schema": FOUR_BOARD_SCHEMA,
        "provider_id": "TUSHARE",
        "source_identity": "TUSHARE_STOCK_BASIC/1",
        "market": FOUR_BOARD_MARKET,
        "observed_at": observed_at,
        "minimum_listing_calendar_months": months,
        "listing_age_basis": "CALENDAR_MONTHS",
        "listing_age_clamp": "CLAMP_TO_LAST_DAY_OF_MONTH",
        "rows": [row.record() for row in rows],
        "partitions": [partition.record()],
    })).hexdigest()
    return AshareDirectory(
        schema=FOUR_BOARD_SCHEMA,
        provider_id="TUSHARE",
        source_identity="TUSHARE_STOCK_BASIC/1",
        observed_at=observed_at,
        source_as_of=None,
        market=FOUR_BOARD_MARKET,
        reported_total=len(rows),
        retrieved_count=len(rows),
        eligible_count=len(rows),
        complete=True,
        rows=rows,
        exclusion_reasons=(),
        digest=digest,
        partitions=(partition,),
    )


# Controlled calendar span: weekdays only,2026-11-11 (Wednesday) omitted from
# the source record and Saturday 2026-11-07 present in it.
DAYS = _controlled_days(
    date(2026, 10, 1), date(2026, 12, 31),
    omit={"2026-11-11"}, weekend={date(2026, 11, 7)},
)

# Exactly the20 source days the planner must select from China date
# 2026-11-05 inclusive (the omitted Wednesday is not inferred back in).
WINDOW_20 = (
    "2026-11-05", "2026-11-06", "2026-11-07", "2026-11-09", "2026-11-10",
    "2026-11-12", "2026-11-13", "2026-11-16", "2026-11-17", "2026-11-18",
    "2026-11-19", "2026-11-20", "2026-11-23", "2026-11-24", "2026-11-25",
    "2026-11-26", "2026-11-27", "2026-11-30", "2026-12-01", "2026-12-02",
)


def _core_rows():
    return (
        _row("600000", "SH", "2010-01-04"),
        _row("000001", "SZ", "2024-02-29"),
        _row("605123", "SH", "2026-10-01"),
        _row("002345", "SZ", "2025-11-05"),
    )


class TestCalendarVersionProposal:
    """Group 1: roll window, 15:35 completeness, coverage refusal, no weekdays."""

    def test_roll_window_before_and_at_session_complete(self):
        calendar = _calendar(DAYS)
        before = plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        assert before is not None
        assert before.kind == "CALENDAR"
        assert len(before.items) == 21
        assert before.items[0] == "2026-11-04"  # latest source day complete at 15:35
        assert before.items[1] == "2026-11-05"  # window starts at the China known date
        assert before.effective_from == "2026-11-05"
        assert before.minimum_listing_calendar_months is None
        assert before.source_observed_at == "2026-11-04T16:30:00Z"
        assert before.source_provider_id == "fixture-controlled-source"
        record = before.record()
        assert record["schema"] == PROPOSAL_SCHEMA
        assert record["activation_authority"] is False
        assert record["source_authority"] is False
        at_close = plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 15, 35),
        )
        assert at_close is not None
        assert len(at_close.items) == 20  # the known day is already complete -> dedup
        assert at_close.items[0] == "2026-11-05"
        just_before = plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 15, 34, 59),
        )
        assert just_before is not None
        assert len(just_before.items) == 21  # one second before 15:35 still needs it

    def test_coverage_short_refuses_without_truncation(self):
        short = _calendar(_controlled_days(date(2026, 10, 1), date(2026, 11, 20)))
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                short,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT"
        assert "20 required" in exc.value.detail
        ended = _calendar(_controlled_days(date(2026, 10, 1), date(2026, 11, 1)))
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                ended,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT"
        assert "outside verified coverage" in exc.value.detail
        starts_now = _calendar(_controlled_days(date(2026, 11, 5), date(2026, 12, 31)))
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                starts_now,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-11-05",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_COVERAGE_SHORT"
        assert "15:35" in exc.value.detail

    def test_source_days_are_followed_not_weekday_inferred(self):
        calendar = _calendar(DAYS)
        proposal = plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        assert proposal is not None
        assert len(proposal.items) == 21
        assert "2026-11-07" in proposal.items  # Saturday traded in the source record
        assert "2026-11-11" not in proposal.items  # Wednesday absent from the record
        assert proposal.items[-1] == "2026-12-02"  # horizon filled from source days

    def test_grade_and_acquisition_refusals(self):
        synthetic = _calendar(DAYS, source_grade=GRADE_SYNTHETIC_TEST)
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                synthetic,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_GRADE"
        future = _calendar(DAYS, acquired_at="2026-11-06T00:00:00Z")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                future,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_ACQUIRED_AFTER_KNOWN"
        malformed = _calendar(DAYS, acquired_at="not-a-time")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                malformed,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_ACQUIRED_AT_INVALID"
        naive = _calendar(DAYS, acquired_at="2026-11-01T10:00:00")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                naive,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_ACQUIRED_AT_INVALID"
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                _calendar(DAYS),
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=("2026-10-01",),
                known_at=_cn(2026, 11, 5, 10),
                window_trading_days=0,
            )
        assert exc.value.code == "DAILY_SCOPE_WINDOW_INVALID"

class TestUniverseVersionProposal:
    """Group 2: threshold lowering, new listing, leap day, unknown/partial/future."""

    def test_threshold_filter_leap_boundary_and_new_listing(self):
        directory = _eastmoney_directory(_core_rows(), observed_at="2026-11-05T01:00:00Z")
        proposal = plan_daily_universe_version(
            directory,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=("600000.SH",),
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=12,
        )
        assert proposal is not None
        assert proposal.kind == "UNIVERSE"
        assert proposal.items == ("000001.SZ", "002345.SZ", "600000.SH")
        assert "605123.SH" not in proposal.items  # new listing younger than 12 months
        assert "002345.SZ" in proposal.items  # anniversary matures exactly on the day
        assert proposal.effective_from == "2026-11-05"
        assert proposal.minimum_listing_calendar_months == 12
        assert proposal.source_provider_id == DIRECTORY_PROVIDER_ID
        assert proposal.source_digest == directory.digest
        assert proposal.source_observed_at == directory.observed_at
        record = proposal.record()
        assert record["schema"] == PROPOSAL_SCHEMA
        assert record["activation_authority"] is False
        assert record["source_authority"] is False

    def test_leap_day_forward_anniversary(self):
        leap = (_row("000001", "SZ", "2024-02-29"),)
        matured = _eastmoney_directory(leap, observed_at="2025-02-28T01:00:00Z")
        proposal = plan_daily_universe_version(
            matured,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=(),
            known_at=_cn(2025, 2, 28, 10),
            eligibility_day="2025-02-28",
            minimum_listing_calendar_months=12,
        )
        assert proposal is not None
        assert proposal.items == ("000001.SZ",)  # Feb 29 clamps to Feb 28 next year
        young = _eastmoney_directory(leap, observed_at="2025-02-27T01:00:00Z")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                young,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=(),
                known_at=_cn(2025, 2, 27, 10),
                eligibility_day="2025-02-27",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_ELIGIBLE_EMPTY"

    def test_threshold_lowering_cannot_expand_frozen_directory(self):
        rows = (_row("600000", "SH", "2010-01-04"), _row("000001", "SZ", "2020-05-06"))
        frozen = _four_board_directory(rows, observed_at="2026-11-05T01:00:00Z", months=36)
        proposal = plan_daily_universe_version(
            frozen,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=("300999.SZ",),
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=36,
        )
        assert proposal is not None
        assert proposal.minimum_listing_calendar_months == 36
        assert proposal.items == ("000001.SZ", "600000.SH")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                frozen,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=("300999.SZ",),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-05",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_DIRECTORY_DIGEST_INVALID"
        assert "minimum_listing_calendar_months=12" in exc.value.detail

    def test_unknown_listing_date_refuses(self):
        rows = (_row("600000", "SH", "2010-01-04"), _row("002345", "SZ", None))
        directory = _eastmoney_directory(rows, observed_at="2026-11-05T01:00:00Z")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                directory,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=("600000.SH",),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-05",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_LISTING_DATE_UNKNOWN"
        assert "listing_date" in exc.value.detail
        assert "002345.SZ" in exc.value.detail

    def test_partial_and_future_observation_refuse(self):
        rows = (_row("600000", "SH", "2010-01-04"),)
        partial = _eastmoney_directory(
            rows, observed_at="2026-11-05T01:00:00Z", complete=False,
        )
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                partial,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=("300999.SZ",),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-05",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_DIRECTORY_INCOMPLETE"
        fresh = _eastmoney_directory(rows, observed_at="2026-11-05T04:00:00Z")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                fresh,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=("300999.SZ",),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-05",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_DIRECTORY_OBSERVED_AFTER_KNOWN"

    def test_empty_eligible_and_past_eligibility_day_refuse(self):
        young = _eastmoney_directory(
            (_row("605123", "SH", "2026-10-01"),), observed_at="2026-11-05T01:00:00Z",
        )
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                young,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=(),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-05",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_ELIGIBLE_EMPTY"
        assert "0 of 1" in exc.value.detail
        mature = _eastmoney_directory(
            (_row("600000", "SH", "2010-01-04"),), observed_at="2026-11-05T01:00:00Z",
        )
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_universe_version(
                mature,
                base_id=BASE_ID,
                current_id=UNI_CURRENT_ID,
                current_symbols=("300999.SZ",),
                known_at=_cn(2026, 11, 5, 10),
                eligibility_day="2026-11-01",
                minimum_listing_calendar_months=12,
            )
        assert exc.value.code == "DAILY_SCOPE_ELIGIBILITY_DAY_PAST"


class TestImmutabilityAndDeterministicIds:
    """Group 3: immutable inputs, deterministic content IDs, semantic no-change."""

    def test_inputs_are_never_rewritten(self):
        calendar = _calendar(DAYS)
        directory = _eastmoney_directory(_core_rows(), observed_at="2026-11-05T01:00:00Z")
        calendar_before = calendar.body()
        directory_before = directory.record()
        current_days = ("2026-10-01",)
        current_symbols = ("600000.SH",)
        plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=current_days,
            known_at=_cn(2026, 11, 5, 10),
        )
        plan_daily_universe_version(
            directory,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=current_symbols,
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=12,
        )
        assert calendar.body() == calendar_before
        assert directory.record() == directory_before
        assert current_days == ("2026-10-01",)
        assert current_symbols == ("600000.SH",)

    def test_proposal_is_frozen_and_record_shape(self):
        proposal = plan_daily_calendar_version(
            _calendar(DAYS),
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        assert isinstance(proposal, DailyScopeVersionProposal)
        with pytest.raises(FrozenInstanceError):
            proposal.items = ()
        record = proposal.record()
        assert set(record) == {
            "schema",
            "kind",
            "base_id",
            "current_id",
            "version_id",
            "items",
            "effective_from",
            "source_provider_id",
            "source_digest",
            "source_observed_at",
            "minimum_listing_calendar_months",
            "activation_authority",
            "source_authority",
        }
        assert record["schema"] == PROPOSAL_SCHEMA
        assert record["schema"] == "AQN-PAPER-DAILY-SCOPE-VERSION-PROPOSAL/1"
        assert record["activation_authority"] is False
        assert record["source_authority"] is False
        assert isinstance(record["items"], list)
        assert proposal.version_id.startswith("dsv1-")
        assert len(proposal.version_id) == 69

    def test_version_ids_ignore_observation_time(self):
        cal_a = _calendar(DAYS, acquired_at="2026-11-04T16:30:00Z")
        cal_b = _calendar(DAYS, acquired_at="2026-11-04T18:00:00Z")
        plan_a = plan_daily_calendar_version(
            cal_a,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        plan_b = plan_daily_calendar_version(
            cal_b,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        assert plan_a.version_id == plan_b.version_id
        assert plan_a.source_digest != plan_b.source_digest  # body keeps acquisition
        rows = (_row("600000", "SH", "2010-01-04"),)
        dir_a = _four_board_directory(rows, observed_at="2026-11-05T01:00:00Z", months=12)
        dir_b = _four_board_directory(rows, observed_at="2026-11-05T01:30:00Z", months=12)
        uni_a = plan_daily_universe_version(
            dir_a,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=("300999.SZ",),
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=12,
        )
        uni_b = plan_daily_universe_version(
            dir_b,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=("300999.SZ",),
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=12,
        )
        assert uni_a.version_id == uni_b.version_id
        assert uni_a.source_digest != uni_b.source_digest  # observed time recorded
        again = plan_daily_calendar_version(
            cal_a,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=("2026-10-01",),
            known_at=_cn(2026, 11, 5, 10),
        )
        assert again.version_id == plan_a.version_id

    def test_no_change_returns_none_after_validation(self):
        calendar = _calendar(DAYS)
        assert plan_daily_calendar_version(
            calendar,
            base_id=BASE_ID,
            current_id=CAL_CURRENT_ID,
            current_days=WINDOW_20,
            known_at=_cn(2026, 11, 5, 15, 35),
        ) is None
        directory = _eastmoney_directory(_core_rows(), observed_at="2026-11-05T01:00:00Z")
        assert plan_daily_universe_version(
            directory,
            base_id=BASE_ID,
            current_id=UNI_CURRENT_ID,
            current_symbols=("000001.SZ", "002345.SZ", "600000.SH"),
            known_at=_cn(2026, 11, 5, 10),
            eligibility_day="2026-11-05",
            minimum_listing_calendar_months=12,
        ) is None
        # Validation still happens before any None: a malformed acquisition
        # refuses even when the current items already match.
        broken = _calendar(DAYS, acquired_at="not-a-time")
        with pytest.raises(DailyScopeVersionError) as exc:
            plan_daily_calendar_version(
                broken,
                base_id=BASE_ID,
                current_id=CAL_CURRENT_ID,
                current_days=WINDOW_20,
                known_at=_cn(2026, 11, 5, 15, 35),
            )
        assert exc.value.code == "DAILY_SCOPE_CALENDAR_ACQUIRED_AT_INVALID"