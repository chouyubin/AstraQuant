"""Focused checks for a separate future listing-age reference day."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone

import pytest

import _lease_support
from aq_next.data.eastmoney_catalog import AshareDirectory, CatalogRow, DirectoryPartition
from aq_next.data.four_board_directory import FourBoardDirectoryError, FourBoardDirectoryProvider
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.tushare_history import MAX_ROWS_PER_REQUEST, STOCK_BASIC_FIELDS


ACTUAL_OBSERVED_AT = "2026-11-05T03:00:00Z"
REFERENCE_DAY = date(2026, 11, 6)
ACTUAL_CUTOFF = date(2025, 11, 5)
SUFFIXES = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}
BOARDS = {"SSE": "SH_MAIN", "SZSE": "SZ_MAIN", "BSE": "BSE_MAIN"}
PARTITION_IDS = {"SSE": "SSE_A", "SZSE": "SZSE_A", "BSE": "BSE_A"}
BASIS = (
    "Official stock_basic returns the complete exchange-filtered list in one "
    "response below the documented 6000-row cap; no page/offset parameter is "
    "exposed."
)


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def _provider(
    tmp_path,
    *,
    listing_age_reference_day: date | None = None,
    minimum_listing_calendar_months: int | None = 12,
    minimum_listing_years: int = 1,
) -> FourBoardDirectoryProvider:
    settings = DataSourceSettings(tmp_path, profile_lease=_lease_support.at(tmp_path))
    return FourBoardDirectoryProvider(
        settings=settings,
        minimum_listing_years=minimum_listing_years,
        minimum_listing_calendar_months=minimum_listing_calendar_months,
        listing_age_reference_day=listing_age_reference_day,
    )


def _row(code: str, exchange: str, listing_date: str) -> CatalogRow:
    suffix = SUFFIXES[exchange]
    return CatalogRow(
        code=code,
        symbol=f"{code}.{suffix}",
        instrument_id=f"CN.{suffix}.{code}",
        name=f"Reference fixture {code}",
        board=BOARDS[exchange],
        last_price=None,
        turnover=None,
        source_as_of=None,
        listing_date=listing_date,
        product_status="L",
    )


def _tushare_fixture(
    rows_by_exchange: dict[str, list[CatalogRow]],
    *,
    observed_at: str = ACTUAL_OBSERVED_AT,
) -> dict:
    fields = ",".join(STOCK_BASIC_FIELDS)
    fixture = {}
    for exchange, rows in rows_by_exchange.items():
        query_identity = (
            f"stock_basic(exchange={exchange},list_status=L;fields={fields};"
            f"pagination=none;cap={MAX_ROWS_PER_REQUEST})"
        )
        partition = DirectoryPartition(
            partition_id=PARTITION_IDS[exchange],
            provider_id="TUSHARE",
            domain="CURRENT_LISTED_SECURITIES",
            query_identity=query_identity,
            observed_at=observed_at,
            reported_total=len(rows),
            retrieved_count=len(rows),
            eligible_count=len(rows),
            excluded_count=0,
            exclusion_reasons=(),
            coverage_basis=BASIS,
        )
        fixture[exchange] = (
            [
                {"_directory_candidate": row, "_exclusion": None}
                for row in rows
            ],
            partition,
        )
    return fixture


def _assemble(
    provider: FourBoardDirectoryProvider,
    rows_by_exchange: dict[str, list[CatalogRow]],
    *,
    observed_at: str = ACTUAL_OBSERVED_AT,
    listing_cutoff: date = ACTUAL_CUTOFF,
) -> AshareDirectory:
    return provider._assemble(
        official=None,
        tushare=_tushare_fixture(rows_by_exchange, observed_at=observed_at),
        observed_at=observed_at,
        listing_cutoff=listing_cutoff,
        fallback=True,
    )


def _boundary_source() -> dict[str, list[CatalogRow]]:
    return {
        "SSE": [
            _row("600001", "SSE", "2025-11-04"),
            _row("600002", "SSE", "2025-11-06"),
            _row("600003", "SSE", "2025-11-07"),
        ],
        "SZSE": [_row("000001", "SZSE", "2025-11-04")],
        "BSE": [_row("830001", "BSE", "2025-11-04")],
    }


def _partition_identity(directory: AshareDirectory) -> list[tuple]:
    return [
        (
            item.partition_id,
            item.observed_at,
            item.reported_total,
            item.retrieved_count,
        )
        for item in directory.partitions
    ]


def test_next_day_reference_changes_age_math_and_digest_without_retiming_source(tmp_path):
    source = _boundary_source()
    legacy = _provider(tmp_path, listing_age_reference_day=None)
    target = _provider(tmp_path, listing_age_reference_day=REFERENCE_DAY)
    legacy_clock = legacy._clock
    legacy_months = legacy._minimum_listing_calendar_months

    legacy_directory = _assemble(legacy, source)
    target_directory = _assemble(target, source)

    assert legacy_directory.observed_at == ACTUAL_OBSERVED_AT
    assert target_directory.observed_at == ACTUAL_OBSERVED_AT
    assert _partition_identity(target_directory) == _partition_identity(legacy_directory)
    assert sorted(row.symbol for row in legacy_directory.rows) == [
        "000001.SZ", "600001.SH", "830001.BJ",
    ]
    assert sorted(row.symbol for row in target_directory.rows) == [
        "000001.SZ", "600001.SH", "600002.SH", "830001.BJ",
    ]
    assert target_directory.digest != legacy_directory.digest
    assert legacy._listing_age_digest_fields() == {
        "minimum_listing_calendar_months": 12,
        "listing_age_basis": "CALENDAR_MONTHS",
        "listing_age_clamp": "CLAMP_TO_LAST_DAY_OF_MONTH",
    }
    assert target._listing_age_digest_fields() == {
        **legacy._listing_age_digest_fields(),
        "listing_age_reference_day": "2026-11-06",
    }
    assert "separate reference day 2026-11-06" in target_directory.coverage_note
    assert "separate reference day" not in legacy_directory.coverage_note
    assert legacy._clock is legacy_clock
    assert legacy._minimum_listing_calendar_months == legacy_months
    assert legacy._listing_age_reference_day is None
    assert _assemble(legacy, source).digest == legacy_directory.digest

    with target._config6_lock:
        target._config6_directory = target_directory
        target._config6_failure_code = None
        target._config6_generation += 1
        _nonce, _generation, _digest, ready, blocker = (
            target._config6_snapshot_locked()
        )
    assert ready is True
    assert blocker is None

    with target._config6_lock:
        target._config6_directory = replace(target_directory, digest="f" * 64)
        target._config6_generation += 1
        _nonce, _generation, _digest, ready, blocker = (
            target._config6_snapshot_locked()
        )
    assert ready is False
    assert blocker == "DIRECTORY_RECORD_INVALID"


def test_month_end_and_leap_anniversaries_are_forward_clamped(tmp_path):
    leap_row = _row("600001", "SSE", "2024-02-29")
    month_end_row = _row("600002", "SSE", "2025-01-31")
    eligible, excluded = _age_filter_pair(leap_row, months=12)
    assert eligible == [leap_row]
    assert excluded == 0
    eligible, excluded = _age_filter_pair(month_end_row, months=1)
    assert eligible == [month_end_row]
    assert excluded == 0

    source = {
        "SSE": [leap_row],
        "SZSE": [_row("000001", "SZSE", "2024-02-27")],
        "BSE": [_row("830001", "BSE", "2024-02-27")],
    }
    observed_at = "2025-02-27T03:00:00Z"
    reference_day = date(2025, 2, 28)
    legacy = _provider(tmp_path, listing_age_reference_day=None)
    target = _provider(tmp_path, listing_age_reference_day=reference_day)
    legacy_before = (
        legacy._clock,
        legacy._minimum_listing_calendar_months,
        legacy._listing_age_reference_day,
        legacy._config6_generation,
    )
    legacy_directory = _assemble(
        legacy, source, observed_at=observed_at, listing_cutoff=date(2024, 2, 27),
    )
    target_directory = _assemble(
        target, source, observed_at=observed_at, listing_cutoff=date(2024, 2, 27),
    )
    assert "600001.SH" not in {row.symbol for row in legacy_directory.rows}
    assert "600001.SH" in {row.symbol for row in target_directory.rows}
    assert legacy_before == (
        legacy._clock,
        legacy._minimum_listing_calendar_months,
        legacy._listing_age_reference_day,
        legacy._config6_generation,
    )
    assert target_directory.observed_at == observed_at
    assert [
        item.observed_at for item in target_directory.partitions
    ] == [observed_at] * 3


def _age_filter_pair(row: CatalogRow, *, months: int):
    from aq_next.data.four_board_directory import _age_filter

    return _age_filter(
        [row],
        cutoff=date(2024, 1, 1),
        observed_day=date(2025, 2, 28),
        minimum_calendar_months=months,
    )


def test_invalid_reference_past_reference_and_unknown_listing_are_refused(tmp_path):
    invalid_values = (
        "2026-11-06",
        datetime(2026, 11, 6, tzinfo=timezone.utc),
        True,
    )
    for invalid in invalid_values:
        with pytest.raises(FourBoardDirectoryError) as failure:
            _provider(tmp_path, listing_age_reference_day=invalid)
        assert failure.value.code == "DIRECTORY_LISTING_AGE_INVALID"

    with pytest.raises(FourBoardDirectoryError) as failure:
        _provider(
            tmp_path,
            listing_age_reference_day=REFERENCE_DAY,
            minimum_listing_calendar_months=None,
        )
    assert failure.value.code == "DIRECTORY_LISTING_AGE_INVALID"

    past_provider = _provider(tmp_path, listing_age_reference_day=date(2026, 11, 4))
    with pytest.raises(FourBoardDirectoryError) as failure:
        _assemble(past_provider, _boundary_source())
    assert failure.value.code == "DIRECTORY_LISTING_AGE_INVALID"

    unknown_provider = _provider(tmp_path, listing_age_reference_day=REFERENCE_DAY)
    unknown_source = _boundary_source()
    unknown_source["SSE"][0] = _row("600001", "SSE", "unknown")
    with pytest.raises(FourBoardDirectoryError) as failure:
        _assemble(unknown_provider, unknown_source)
    assert failure.value.code == "DIRECTORY_LISTING_DATE_INVALID"
