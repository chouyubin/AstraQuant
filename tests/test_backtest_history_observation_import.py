from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.paper_replay_qualification import HistoricalReplaySelection
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryDataGapError,
    BacktestHistoryProvider,
)
from aq_next.persistence.profile_lease import ProfileLease
from scripts.import_research_observations import (
    INPUT_ROOT,
    MANIFEST_NAME,
    import_fixed_observation,
)


def test_fixed_hithink_rows_import_and_cold_reopen_through_original_replay(tmp_path):
    manifest = json.loads((INPUT_ROOT / MANIFEST_NAME).read_text(encoding="utf-8"))
    expected_hashes = {
        item["row_date"]: item["canonical_sha256"]
        for item in manifest["per_row_hashes"]
    }
    result = import_fixed_observation(tmp_path / "observation-replay")

    assert result["row_count"] == 20
    assert len(set(result["row_dates"])) == 20
    assert result["replay_identity"] == "OBSERVATION/REPLAY"
    assert result["evidence_class"] == "SOURCE_RESEARCH_INPUT_ONLY"
    assert result["paper_data_eligible"] is False
    assert result["cold_reopen_consistent"] is True
    assert result["ordinary_rows_excluded"] is True
    assert result["receipt_chain"]["status"] == "VERIFIED"
    assert result["receipt_chain"]["count"] == 1
    assert result["write"]["write"]["written"] == 20

    view = result["replay_view"]
    assert view["from_cache"] is True
    assert view["adjust"] == "raw"
    assert [row["date"] for row in view["rows"]] == result["row_dates"]
    assert all(row["provider_id"] == "HITHINK_FINANCE_API" for row in view["rows"])
    assert all(row["amount"] is None for row in view["rows"])

    lineage = view["source_lineage"]
    assert lineage["qualification_status"] == "NOT_ESTABLISHED"
    assert lineage["replay_identity"] == "OBSERVATION/REPLAY"
    assert lineage["evidence_class"] == "SOURCE_RESEARCH_INPUT_ONLY"
    assert len(lineage["rows"]) == 20
    for item in lineage["rows"]:
        assert item["status"] == "LINKED"
        assert item["paper_data_eligible"] is False
        assert item["replay_identity"] == "OBSERVATION/REPLAY"
        assert item["limitations"] == {
            "rights_status": "UNKNOWN",
            "publisher_available_at_status": "UNKNOWN",
            "source_available_at_status": "UNKNOWN",
            "source_revision_status": "UNKNOWN",
            "daily_bar_finality_status": "UNKNOWN",
            "amount_status": "NOT_PROVIDED",
            "raw_row_sha256_status": "NOT_PROVIDED",
            "paper_data_eligible": False,
        }
        assert len(item["receipts"]) == 1
        receipt_item = item["receipts"][0]
        receipt = receipt_item["receipt"]
        assert receipt["provider_id"] == "HITHINK_FINANCE_API"
        assert receipt["source_adjustment"] == "none"
        assert receipt["adjustment"] == "raw"
        assert receipt["rights_status"] == "UNKNOWN"
        assert receipt["source_available_at"] is None
        assert receipt["source_available_at_status"] == "UNKNOWN"
        assert receipt["source_revision_status"] == "UNKNOWN"
        assert receipt["daily_bar_finality_status"] == "UNKNOWN"
        assert receipt["local_retrieval_times_are_publisher_available_at"] is False
        assert receipt["paper_data_eligible"] is False
        assert receipt_item["original_hashes"]["source_row_sha256"] == (
            receipt_item["row_link"]["source_row_sha256"]
        )
        assert receipt_item["original_hashes"]["source_row_sha256"] == expected_hashes[item["date"]]
        assert receipt_item["original_hashes"]["canonical_bars_sha256"] == (
            "5ca8d0afb6764e5fa65bf3e663108a60f264c972c7938c500a8747b00fa5a20d"
        )
        assert receipt_item["original_hashes"]["provider_response_sha256"] == (
            "902e8cd12fcd2ccdedc12dab46a3425dc01eee10c3a770b346941338bedc7a5e"
        )
        assert receipt_item["original_hashes"]["research_payload_sha256"] == (
            "7259a048ac025c0dbfa89921cf25d1a598033668a6bbf864850bae946eeee070"
        )

    repeated = import_fixed_observation(tmp_path / "observation-replay")
    assert repeated["write"]["idempotent"] is True
    assert repeated["write"]["write"]["written"] == 0
    assert repeated["replay_view"] == view


def test_observation_rows_are_hidden_from_ordinary_reads_and_coverage(tmp_path):
    result = import_fixed_observation(tmp_path / "isolated-observation-replay")
    cache_path = Path(result["cache_path"])
    profile_root = cache_path.parents[2]
    lease = ProfileLease.acquire(profile_root)
    try:
        cache = BacktestHistoryCache(cache_path, profile_lease=lease)
        provider = BacktestHistoryProvider(cache, source="EFINANCE")
        symbol = "600000.SH"
        begin, end = "2026-07-28", "2026-10-16"
        expected_dates = result["row_dates"]

        assert cache.read_daily_bars(symbol, begin, end, "raw") == ()
        assert cache.daily_bar_count(symbol, "raw") == 0
        assert cache.observation_replay_bar_count(symbol, "raw") == 20

        ordinary_view = cache.read_view(
            symbol, begin, end, "raw", expected_dates=expected_dates,
        )
        assert ordinary_view["rows"] == []
        assert ordinary_view["cache_empty"] is True
        assert [gap["date"] for gap in ordinary_view["gaps"]] == expected_dates
        assert {gap["reason"] for gap in ordinary_view["gaps"]} == {"UNCOVERED"}

        ordinary_replay = provider.replay_view(
            symbol, end, (begin, end), adjust="raw",
        )
        assert ordinary_replay["rows"] == []
        assert ordinary_replay["source_lineage"]["rows"] == []
        assert ordinary_replay["source_lineage"].get("replay_identity") is None

        coverage_result = cache.update_coverage(
            symbol, expected_dates=expected_dates,
        )
        assert coverage_result["missing_dates"] == expected_dates
        coverage = cache.get_coverage(symbol)
        assert coverage is not None
        assert coverage["first_date"] is None
        assert coverage["last_date"] is None
        assert coverage["missing_dates"] == expected_dates

        provider._fetched_ranges.add((symbol, "raw", begin, end))
        provider._fetch_online = lambda *_args, **_kwargs: pytest.fail(
            "cache-hit branch must not perform source I/O"
        )
        with pytest.raises(BacktestHistoryDataGapError):
            provider.fetch_daily(
                symbol, begin, end, "raw", expected_dates=expected_dates,
            )
        with pytest.raises(BacktestHistoryDataGapError):
            provider._fallback_result(
                symbol, begin, end, "raw", expected_dates, "SOURCE_UNAVAILABLE",
            )

        observation_view = provider.observation_replay_view(
            symbol, end, (begin, end), adjust="raw",
        )
        assert observation_view["replay_identity"] == "OBSERVATION/REPLAY"
        assert observation_view["paper_data_eligible"] is False
        assert len(observation_view["rows"]) == 20
        assert all(row["amount"] is None for row in observation_view["rows"])
        source_lineage = observation_view["source_lineage"]
        assert source_lineage["replay_identity"] == "OBSERVATION/REPLAY"
        assert source_lineage["paper_data_eligible"] is False
        assert len(source_lineage["rows"]) == 20
        for row in source_lineage["rows"]:
            assert row["status"] == "LINKED"
            assert row["paper_data_eligible"] is False
            assert len(row["receipts"]) == 1
            receipt = row["receipts"][0]
            assert receipt["receipt_sequence"] == 1
            assert len(receipt["receipt_digest"]) == 64
            assert len(receipt["chain_digest"]) == 64
            assert receipt["row_link"]["source_row_sha256"]
    finally:
        lease.close()


def test_observation_replay_does_not_pass_paper_source_qualification():
    shanghai = timezone(timedelta(hours=8))
    target = datetime(2026, 10, 16, 15, 0, tzinfo=shanghai)
    selection = HistoricalReplaySelection.build(
        target_date="2026-10-16",
        market_as_of=target,
        knowledge_cutoff=target,
        symbols=("600000.SH",),
    )
    market_data = ObservedPaperMarketData(
        symbols=("600000.SH",), clock=lambda: None,
    )
    sampler_calls: list[str] = []

    with pytest.raises(PaperMarketDataError) as error:
        market_data.resolve_historical_snapshot(
            selection,
            task_id="observation-replay-test",
            attempt_id="observation-replay-test-1",
            resources=None,
            application=None,
            profile_lease=None,
            execution_policy=None,
            _wall_reading_sampler=lambda stage: sampler_calls.append(stage),
        )

    assert error.value.code == "PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED"
    assert sampler_calls == []
