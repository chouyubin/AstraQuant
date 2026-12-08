"""Focused codec checks for four-board listing-age coverage notes."""

from __future__ import annotations

from datetime import date

import pytest

import _lease_support
from aq_next.data.eastmoney_catalog import (
    SCHEMA as OFFICIAL_SCHEMA,
    MARKET as OFFICIAL_MARKET,
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
)
from aq_next.data.four_board_directory import (
    FourBoardDirectoryProvider,
    TUSHARE_SOURCE_IDENTITY,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.tushare_history import MAX_ROWS_PER_REQUEST, STOCK_BASIC_FIELDS
from aq_next.paper_account_config import (
    _OFFICIAL_PARTITIONS,
    PaperAccountConfigError,
    _symbols_digest,
    _universe_fields,
)


OBSERVED_AT = "2026-09-25T05:00:00Z"
LISTING_DATE = "1990-01-01"
PREFIX = "Current list_status=L only; no historical point-in-time status claim. "
COMPOSITE_SOURCE = (
    "Shanghai/Shenzhen came from the original official directory; "
    "Beijing came from TuShare stock_basic."
)
FALLBACK_SOURCE = "All three exchanges came from TuShare stock_basic fallback."
CLAMP_CLAUSE = (
    "(listing-date anniversary clamped to the last day of the target month)"
)


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def _provider(
    tmp_path, *, months: int | None, years: int = 1,
) -> FourBoardDirectoryProvider:
    settings = DataSourceSettings(tmp_path, profile_lease=_lease_support.at(tmp_path))
    return FourBoardDirectoryProvider(
        settings=settings,
        minimum_listing_years=years,
        minimum_listing_calendar_months=months,
    )


def _row(code: str, suffix: str, board: str) -> CatalogRow:
    return CatalogRow(
        code=code,
        symbol=f"{code}.{suffix}",
        instrument_id=f"CN.{suffix}.{code}",
        name=f"Codec fixture {code}",
        board=board,
        last_price=None,
        turnover=None,
        source_as_of=None,
        listing_date=LISTING_DATE,
        product_status="L",
    )


def _official_fixture() -> AshareDirectory:
    specs = {
        partition_id: (domain, query_identity, coverage_basis)
        for partition_id, domain, query_identity, coverage_basis in _OFFICIAL_PARTITIONS
    }
    rows = (
        _row("000001", "SZ", "SZ_MAIN"),
        _row("600000", "SH", "SH_MAIN"),
        _row("688000", "SH", "SH_STAR"),
    )
    partitions = tuple(
        DirectoryPartition(
            partition_id=partition_id,
            provider_id="OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY",
            domain=domain,
            query_identity=query_identity,
            observed_at=OBSERVED_AT,
            reported_total=None if partition_id == "SZ_A" else 1,
            retrieved_count=1,
            eligible_count=1,
            excluded_count=0,
            exclusion_reasons=(),
            coverage_basis=coverage_basis,
        )
        for partition_id, (domain, query_identity, coverage_basis) in specs.items()
    )
    return AshareDirectory(
        schema=OFFICIAL_SCHEMA,
        provider_id="OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY",
        source_identity="OFFICIAL_SH_SZ_EXCHANGE_DIRECTORY/1",
        observed_at=OBSERVED_AT,
        source_as_of=None,
        market=OFFICIAL_MARKET,
        reported_total=3,
        retrieved_count=3,
        eligible_count=3,
        complete=True,
        rows=rows,
        exclusion_reasons=(),
        digest="0" * 64,
        partitions=partitions,
        listing_effective_at=None,
        cross_source_reconciliation="UNKNOWN",
        coverage_note=(
            "当前仅含沪深三分区，不含北交所；不得视为四板全市场目录。"
        ),
    )


def _tushare_fixture(exchanges: tuple[str, ...]) -> dict:
    suffixes = {"SSE": "SH", "SZSE": "SZ", "BSE": "BJ"}
    boards = {"SSE": "SH_MAIN", "SZSE": "SZ_MAIN", "BSE": "BSE_MAIN"}
    codes = {"SSE": "600000", "SZSE": "000001", "BSE": "830799"}
    fields = ",".join(STOCK_BASIC_FIELDS)
    basis = (
        "Official stock_basic returns the complete exchange-filtered list in one "
        "response below the documented 6000-row cap; no page/offset parameter is "
        "exposed."
    )
    result = {}
    for exchange in exchanges:
        code = codes[exchange]
        partition_id = f"{exchange}_A"
        query_identity = (
            f"stock_basic(exchange={exchange},list_status=L;fields={fields};"
            f"pagination=none;cap={MAX_ROWS_PER_REQUEST})"
        )
        partition = DirectoryPartition(
            partition_id=partition_id,
            provider_id="TUSHARE",
            domain="CURRENT_LISTED_SECURITIES",
            query_identity=query_identity,
            observed_at=OBSERVED_AT,
            reported_total=1,
            retrieved_count=1,
            eligible_count=1,
            excluded_count=0,
            exclusion_reasons=(),
            coverage_basis=basis,
        )
        result[exchange] = (
            [{
                "_directory_candidate": _row(
                    code, suffixes[exchange], boards[exchange],
                ),
                "_exclusion": None,
            }],
            partition,
        )
    return result


def _assembled_directory(
    tmp_path, *, months: int | None, years: int = 1, fallback: bool,
) -> AshareDirectory:
    provider = _provider(tmp_path, months=months, years=years)
    official = None if fallback else _official_fixture()
    exchanges = ("SSE", "SZSE", "BSE") if fallback else ("BSE",)
    return provider._assemble(
        official=official,
        tushare=_tushare_fixture(exchanges),
        observed_at=OBSERVED_AT,
        listing_cutoff=date(2006, 9, 25) if years == 20 else date(2026, 9, 25),
        fallback=fallback,
    )


def _payload(directory: AshareDirectory) -> tuple[dict, list[str]]:
    symbols = sorted(row.symbol for row in directory.rows)
    binding = {
        "schema": directory.schema,
        "provider_id": directory.provider_id,
        "market": directory.market,
        "observed_at": directory.observed_at,
        "catalog_digest": directory.digest,
        "symbols_digest": _symbols_digest(symbols),
        "reported_total": directory.reported_total,
        "retrieved_count": directory.retrieved_count,
        "eligible_count": directory.eligible_count,
        "source_identity": directory.source_identity,
        "partitions": directory.record()["partitions"],
        "listing_effective_at": directory.listing_effective_at,
        "cross_source_reconciliation": directory.cross_source_reconciliation,
        "coverage_note": directory.coverage_note,
    }
    return {
        "universe_mode": "ALL_MARKET",
        "research_mode": "LAYERED",
        "catalog_binding": binding,
    }, symbols


def _month_note(months: int, *, fallback: bool) -> str:
    return (
        PREFIX
        + f"Minimum listing age of {months} calendar months was applied "
        + CLAMP_CLAUSE
        + ". "
        + (FALLBACK_SOURCE if fallback else COMPOSITE_SOURCE)
    )


def _year_note(years: int, *, fallback: bool) -> str:
    return (
        PREFIX
        + f"Minimum listing age of {years} calendar years was applied. "
        + (FALLBACK_SOURCE if fallback else COMPOSITE_SOURCE)
    )


@pytest.mark.parametrize(
    ("months", "fallback"),
    [(1, False), (6, False), (12, True), (120, False), (120, True)],
)
def test_provider_month_notes_canonicalize_without_changing_the_binding(
    tmp_path, months, fallback,
):
    directory = _assembled_directory(
        tmp_path, months=months, fallback=fallback,
    )
    payload, symbols = _payload(directory)

    assert directory.coverage_note == _month_note(months, fallback=fallback)
    result = _universe_fields(payload, symbols)

    assert result["catalog_binding"] == payload["catalog_binding"]


@pytest.mark.parametrize(
    ("years", "fallback"),
    [(0, False), (1, True), (20, False)],
)
def test_legacy_year_notes_retain_the_exact_normalized_binding(
    tmp_path, years, fallback,
):
    directory = _assembled_directory(
        tmp_path, months=None, years=years, fallback=fallback,
    )
    payload, symbols = _payload(directory)

    assert directory.coverage_note == _year_note(years, fallback=fallback)
    result = _universe_fields(payload, symbols)

    assert result["catalog_binding"] == payload["catalog_binding"]


def _with_binding_change(payload: dict, **changes) -> dict:
    return {
        **payload,
        "catalog_binding": {**payload["catalog_binding"], **changes},
    }


@pytest.mark.parametrize(
    ("case", "change"),
    [
        ("zero_months", lambda note: note.replace(
            "of 12 calendar months", "of 0 calendar months",
        )),
        ("121_months", lambda note: note.replace(
            "of 12 calendar months", "of 121 calendar months",
        )),
        ("malformed_clamp", lambda note: note.replace(
            CLAMP_CLAUSE, "(listing-date anniversary clamped to month end)",
        )),
        ("wrong_source", "source_identity"),
        ("wrong_fallback_suffix", "suffix"),
    ],
)
def test_invalid_month_syntax_or_source_claims_are_refused(
    tmp_path, case, change,
):
    directory = _assembled_directory(tmp_path, months=12, fallback=False)
    payload, symbols = _payload(directory)
    binding = payload["catalog_binding"]
    coverage_note = binding["coverage_note"]

    if change == "source_identity":
        rejected = _with_binding_change(
            payload, source_identity=TUSHARE_SOURCE_IDENTITY,
        )
    elif change == "suffix":
        rejected = _with_binding_change(
            payload,
            coverage_note=coverage_note.replace(
                COMPOSITE_SOURCE, FALLBACK_SOURCE,
            ),
        )
    else:
        rejected = _with_binding_change(
            payload, coverage_note=change(coverage_note),
        )

    with pytest.raises(PaperAccountConfigError) as failure:
        _universe_fields(rejected, symbols)

    assert failure.value.code == "ACCOUNT_CONFIG_UNIVERSE_BINDING_INVALID"
