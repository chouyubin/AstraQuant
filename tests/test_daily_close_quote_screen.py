from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timezone
import hashlib

import pytest

from aq_next.data import four_board_spot_quotes as four_board
from aq_next.data.eastmoney_catalog import (
    AshareDirectory,
    CatalogRow,
    DirectoryPartition,
    EastmoneyCatalogError,
)
from aq_next.data.four_board_spot_quotes import (
    DailyCloseQuoteScreen,
    screen_four_board_authorized_daily_close_quotes,
    screen_four_board_authorized_quotes,
)


AUTH_DIGEST = "a" * 64
# Saturday: the caller qualifies the calendar day; this helper must not
# assume Mon-Fri.
MARKET_DAY = "2026-09-26"
AS_OF = datetime(2026, 9, 26, 8, 0, tzinfo=timezone.utc)  # 16:00 China, actual clock
OBSERVED_AT = "2026-09-26T07:41:00Z"  # 15:41 China actual acquisition, >= 15:35 bound


def _row(
    symbol: str,
    *,
    time_text: str | None,
    price: str = "10",
    turnover: str = "100",
) -> CatalogRow:
    code, suffix = symbol.split(".")
    return CatalogRow(
        code=code,
        symbol=symbol,
        instrument_id=f"CN.{suffix}.{code}",
        name=f"Fixture {symbol}",
        board={"SH": "SH_MAIN", "SZ": "SZ_MAIN"}[suffix],
        last_price=price,
        turnover=turnover,
        source_as_of=time_text,
    )


def _directory(
    rows: list[CatalogRow],
    *,
    observed_at: str = OBSERVED_AT,
    unavailable_partition: str | None = None,
) -> AshareDirectory:
    ordered = tuple(sorted(rows, key=lambda row: row.symbol))
    sh_sz_count = sum(1 for row in ordered if not row.symbol.endswith(".BJ"))
    bj_count = len(ordered) - sh_sz_count
    partitions = []
    for partition_id in four_board.FOUR_BOARD_SPOT_PARTITION_IDS:
        provider_id, query_identity = four_board._SOURCE_IDENTITY_BY_PARTITION[partition_id]
        count = bj_count if partition_id == four_board.BJ_PARTITION_ID else sh_sz_count
        if partition_id == unavailable_partition:
            partitions.append(
                DirectoryPartition(
                    partition_id=partition_id,
                    provider_id=provider_id,
                    domain="SPOT_QUOTES",
                    query_identity=query_identity,
                    observed_at=observed_at,
                    reported_total=None,
                    retrieved_count=0,
                    eligible_count=0,
                    excluded_count=0,
                    exclusion_reasons=(),
                    coverage_basis="SOURCE_UNAVAILABLE:QUOTE_SOURCE_UNAVAILABLE",
                )
            )
        else:
            partitions.append(
                DirectoryPartition(
                    partition_id=partition_id,
                    provider_id=provider_id,
                    domain="SPOT_QUOTES",
                    query_identity=query_identity,
                    observed_at=observed_at,
                    reported_total=count,
                    retrieved_count=count,
                    eligible_count=count,
                    excluded_count=0,
                    exclusion_reasons=(),
                    coverage_basis="SOURCE_COMPLETE",
                )
            )
    directory = AshareDirectory(
        schema=four_board.FOUR_BOARD_SPOT_SCHEMA,
        provider_id=four_board.FOUR_BOARD_SPOT_PROVIDER_ID,
        source_identity=four_board.FOUR_BOARD_SPOT_SOURCE_IDENTITY,
        observed_at=observed_at,
        source_as_of=None,
        market=four_board.FOUR_BOARD_SPOT_MARKET,
        reported_total=len(ordered),
        retrieved_count=len(ordered),
        eligible_count=len(ordered),
        complete=all(item.coverage_basis == "SOURCE_COMPLETE" for item in partitions),
        rows=ordered,
        exclusion_reasons=(),
        digest=hashlib.sha256(b"controlled-daily-close-directory").hexdigest(),
        partitions=tuple(partitions),
    )
    return replace(directory, digest=four_board._snapshot_digest(directory))


def test_daily_close_1600_same_market_day_rows_rank_by_turnover():
    authorized = ["000001.SZ", "600000.SH", "600001.SH"]
    rows = [
        # 09:31 China earlier same-day trade stays eligible for turnover rank.
        _row("000001.SZ", time_text="2026-09-26T01:31:00Z", price="10", turnover="500"),
        _row("600000.SH", time_text="2026-09-26T07:00:00Z", price="20", turnover="1000"),
        # Exactly the observation instant: admitted, never future.
        _row("600001.SH", time_text="2026-09-26T07:41:00Z", price="30", turnover="100"),
        # Unauthorized same-day row must not reach the ranking.
        _row("000002.SZ", time_text="2026-09-26T07:41:00Z", price="40", turnover="99999"),
    ]
    screen = screen_four_board_authorized_daily_close_quotes(
        _directory(rows),
        authorized,
        AUTH_DIGEST,
        market_input_day=MARKET_DAY,
        as_of=AS_OF,
    )

    assert isinstance(screen, DailyCloseQuoteScreen)
    assert screen.market_input_day == MARKET_DAY
    assert screen.knowledge_cutoff == OBSERVED_AT
    record = screen.record()
    assert record["schema"] == "AQN-FOUR-BOARD-DAILY-CLOSE-QUOTE-SCREEN/1"
    assert record["market_input_day"] == MARKET_DAY
    assert record["knowledge_cutoff"] == OBSERVED_AT
    assert record["complete_daily_bar"] is False
    assert record["paper_data_eligible"] is False
    assert record["execution_authority"] is False
    nested = screen.screen
    assert record["screen"] == nested.record()
    assert nested.schema == four_board.FOUR_BOARD_SCREEN_SCHEMA
    assert nested.quote_observed_at == OBSERVED_AT
    assert nested.status == "COMPLETE"
    assert nested.status != "OUTSIDE_SESSION"
    assert nested.reason_code is None
    assert nested.coverage == "COMPLETE"
    assert nested.candidate_symbols == ("600000.SH", "000001.SZ", "600001.SH")
    assert nested.candidate_count == 3
    assert nested.authorized_count == 3
    assert nested.quote_raw_count == 4
    assert nested.matched_count == 3
    assert nested.fresh_count == 3
    assert nested.stale_count == 0
    assert nested.invalid_count == 0
    assert nested.unauthorized_count == 1
    assert nested.missing_count == 0
    assert nested.paper_data_eligible is False
    assert nested.execution_authority is False
    assert dict(nested.reason_counts) == {"QUOTE_UNAUTHORIZED": 1}


def test_daily_close_excludes_missing_previous_future_and_post_observation_times():
    authorized = ["000001.SZ", "000002.SZ", "600000.SH", "600001.SH", "600002.SH"]
    rows = [
        _row("000001.SZ", time_text="2026-09-26T07:00:00Z", turnover="700"),
        _row("000002.SZ", time_text=None, turnover="800"),
        _row("600000.SH", time_text="2026-09-25T07:00:00Z", turnover="900"),
        _row("600001.SH", time_text="2026-09-27T01:00:00Z", turnover="1000"),
        # Same day but after the 15:41 China acquisition: never invented.
        _row("600002.SH", time_text="2026-09-26T07:42:00Z", turnover="1100"),
    ]
    screen = screen_four_board_authorized_daily_close_quotes(
        _directory(rows),
        authorized,
        AUTH_DIGEST,
        market_input_day=MARKET_DAY,
        as_of=AS_OF,
    )

    nested = screen.screen
    assert nested.candidate_symbols == ("000001.SZ",)
    assert nested.fresh_count == 1
    assert nested.stale_count == 1
    assert nested.invalid_count == 3
    assert nested.missing_count == 0
    assert dict(nested.reason_counts) == {
        "DAILY_QUOTE_DAY_FUTURE": 1,
        "DAILY_QUOTE_DAY_PRIOR": 1,
        "DAILY_QUOTE_TIME_FUTURE": 1,
        "DAILY_QUOTE_TIME_UNKNOWN": 1,
    }


@pytest.mark.parametrize(
    ("observed_at", "error"),
    [
        # 15:30 China: before the 15:35 daily completion bound.
        ("2026-09-26T07:30:00Z", "FOUR_BOARD_SCREEN_DAILY_OBSERVATION_INVALID"),
        # 16:30 China: later than the actual 16:00 as_of clock.
        ("2026-09-26T08:30:00Z", "FOUR_BOARD_SCREEN_DAILY_OBSERVATION_INVALID"),
        # Unknown acquisition timestamp fails instead of being invented.
        ("not-a-time", "FOUR_BOARD_SCREEN_SNAPSHOT_INVALID"),
    ],
)
def test_daily_close_rejects_unqualified_observation_times(observed_at, error):
    rows = [_row("000001.SZ", time_text="2026-09-26T07:00:00Z")]
    with pytest.raises(EastmoneyCatalogError, match=error):
        screen_four_board_authorized_daily_close_quotes(
            _directory(rows, observed_at=observed_at),
            ["000001.SZ"],
            AUTH_DIGEST,
            market_input_day=MARKET_DAY,
            as_of=AS_OF,
        )


@pytest.mark.parametrize(
    ("market_input_day", "as_of", "max_candidates", "missing_sample_limit"),
    [
        ("2026-9-26", AS_OF, 128, 32),
        ("20260926", AS_OF, 128, 32),
        ("2026-09-26T00:00:00", AS_OF, 128, 32),
        (None, AS_OF, 128, 32),
        # Naive clock is not an actual aware as_of.
        (MARKET_DAY, datetime(2026, 9, 26, 8, 0), 128, 32),
        (MARKET_DAY, AS_OF, 0, 32),
        (MARKET_DAY, AS_OF, 128, 33),
    ],
)
def test_daily_close_rejects_invalid_arguments(
    market_input_day, as_of, max_candidates, missing_sample_limit
):
    with pytest.raises(EastmoneyCatalogError, match="FOUR_BOARD_SCREEN_LIMIT_INVALID"):
        screen_four_board_authorized_daily_close_quotes(
            _directory([_row("000001.SZ", time_text="2026-09-26T07:00:00Z")]),
            ["000001.SZ"],
            AUTH_DIGEST,
            market_input_day=market_input_day,
            as_of=as_of,
            max_candidates=max_candidates,
            missing_sample_limit=missing_sample_limit,
        )


def test_daily_close_partial_source_keeps_gaps_unauthorized_and_missing_rows():
    authorized = ["000001.SZ", "600000.SH", "600001.SH"]
    rows = [
        _row("000001.SZ", time_text="2026-09-26T07:00:00Z", turnover="700"),
        _row("000002.SZ", time_text="2026-09-26T07:00:00Z", turnover="9000"),
        _row("600000.SH", time_text="2026-09-26T07:00:00Z", turnover="800"),
    ]
    directory = _directory(rows, unavailable_partition=four_board.BJ_PARTITION_ID)
    screen = screen_four_board_authorized_daily_close_quotes(
        directory,
        authorized,
        AUTH_DIGEST,
        market_input_day=MARKET_DAY,
        as_of=AS_OF,
    )

    nested = screen.screen
    assert nested.coverage == "PARTIAL"
    assert nested.status == "PARTIAL"
    assert nested.reason_code == "QUOTE_SOURCE_COVERAGE_PARTIAL"
    assert nested.source_gaps == ((four_board.BJ_PARTITION_ID, "QUOTE_SOURCE_UNAVAILABLE"),)
    assert nested.record()["source_gaps"] == [
        {"partition_id": four_board.BJ_PARTITION_ID, "error_code": "QUOTE_SOURCE_UNAVAILABLE"}
    ]
    assert dict(nested.reason_counts) == {
        f"{four_board.BJ_PARTITION_ID}_SOURCE_GAP": 1,
        "AUTHORIZED_QUOTE_MISSING": 1,
        "QUOTE_UNAUTHORIZED": 1,
    }
    # Usable authorized same-day rows still rank despite the source gap.
    assert nested.candidate_symbols == ("600000.SH", "000001.SZ")
    assert nested.fresh_count == 2
    assert nested.unauthorized_count == 1
    assert nested.missing_count == 1
    assert nested.missing_symbol_samples == ("600001.SH",)
    assert screen.record()["paper_data_eligible"] is False
    assert screen.record()["execution_authority"] is False


def test_intraday_1600_node_stays_outside_session_with_unchanged_freshness():
    authorized = ["000001.SZ", "000002.SZ"]
    rows = [
        # 15:58 China: 120s old at 16:00, still fresh under the 300s default.
        _row("000001.SZ", time_text="2026-09-26T07:58:00Z", turnover="700"),
        # 420s old: still rejected by the original max-age gate.
        _row("000002.SZ", time_text="2026-09-26T07:53:00Z", turnover="800"),
    ]
    screen = screen_four_board_authorized_quotes(
        _directory(rows, observed_at="2026-09-26T08:00:00Z"),
        authorized,
        AUTH_DIGEST,
        as_of=datetime(2026, 9, 26, 8, 0, tzinfo=timezone.utc),
    )

    assert screen.status == "OUTSIDE_SESSION"
    assert screen.reason_code == "OUTSIDE_SESSION"
    assert screen.candidate_symbols == ()
    assert screen.fresh_count == 1
    assert screen.stale_count == 1
    assert dict(screen.reason_counts) == {"QUOTE_STALE": 1}
