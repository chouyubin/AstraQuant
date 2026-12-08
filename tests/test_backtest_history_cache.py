"""Tests for the backtest history cache (contract C2 storage layer).

Fully offline: only fake provider rows are injected, no network access.
Each test uses tmp_path so the cache file is isolated from data/profile.
"""

from __future__ import annotations

from datetime import datetime
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

import _lease_support

from aq_next.data.backtest_history_cache import (
    BacktestHistoryCache,
    BacktestHistoryCacheError,
    SCHEMA_VERSION,
    _SCHEMA_STATEMENTS,
    _SOURCE_RECEIPT_SCHEMA_STATEMENTS,
)
from aq_next.backtest_runner import verify_profile_backup_history_cache
from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    cache_row_set_sha256,
    canonical_source_rows_bytes,
)


@pytest.fixture(autouse=True)
def _clear_profile_leases():
    yield
    _lease_support.clear()


def _cache(path, **kwargs):
    cache = BacktestHistoryCache(
        path, profile_lease=_lease_support.for_path(path), **kwargs
    )
    if not cache.read_only:
        cache.initialize_storage()
    return cache


def _row(
    date: str,
    *,
    close: float = 10.0,
    provider_id: str = "EFINANCE",
    fetched_at: str = "2026-10-01T09:00:00+08:00",
    **overrides: object,
) -> dict[str, object]:
    row: dict[str, object] = {
        "date": date,
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000.0,
        "amount": 10000.0,
        "provider_id": provider_id,
        "fetched_at": fetched_at,
    }
    row.update(overrides)
    return row


def _write(cache: BacktestHistoryCache, symbol: str, adjust: str, rows: list) -> dict:
    return cache.write_daily_bars(symbol, adjust, rows)


def _source_receipt(row: dict, *, acquired: str = "2026-10-11T09:00:00+08:00",
                    provider: str = "EFINANCE", adjustment: str = "raw") -> HistoricalSourceFetchReceipt:
    raw = {
        "date": row["date"], "open": row["open"], "high": row["high"],
        "low": row["low"], "close": row["close"], "volume": row["volume"],
        "amount": row["amount"],
    }
    evidence = canonical_source_rows_bytes([raw])
    if provider == "EFINANCE":
        query = {"provider_call": {
            "quote_id": "1.600519",
            "beg": row["date"].replace("-", ""),
            "end": row["date"].replace("-", ""),
            "fqt": 1 if adjustment == "qfq" else 0,
        }}
    else:
        query = {"provider_call": {
            "symbol": "sh600519",
            "start_date": row["date"].replace("-", ""),
            "end_date": row["date"].replace("-", ""),
            "adjust": "qfq" if adjustment == "qfq" else "",
        }}
    return HistoricalSourceFetchReceipt.create(
        provider_id=provider,
        provider_contract_id=("efinance-eastmoney@0.5.9" if provider == "EFINANCE"
                              else "akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95"),
        adapter_version="aqn-backtest-history-source-adapter/1",
        upstream=("https://push2his.eastmoney.com/api/qt/stock/kline/get" if provider == "EFINANCE" else "TENCENT"),
        symbol="600519.SH",
        instrument_id="CN.SH.600519",
        begin_date=row["date"],
        end_date=row["date"],
        adjustment=adjustment,
        query=query,
        outcome="SUCCESS",
        acquired_at_start=acquired,
        acquired_at_end=acquired,
        evidence_kind="SDK_CANONICAL_ROW_BYTES",
        evidence_bytes=evidence,
        row_dates=(row["date"],),
        source_row_sha256=(hashlib.sha256(evidence).hexdigest(),),
        normalized_row_set_sha256=cache_row_set_sha256(
            [row], symbol="600519.SH", adjustment=adjustment,
        ),
    )


# -- write/read round trip ----------------------------------------------------


def test_write_read_roundtrip(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3", provider_id="EFINANCE")
    result = _write(cache, "600519.SH", "raw", [
        _row("2026-09-01", close=1500.0),
        _row("2026-09-02", close=1510.0),
        _row("2026-09-03", close=1520.5),
    ])
    assert result == {"written": 3, "duplicates": 0, "rejected": [], "total": 3}
    rows = cache.read_daily_bars("600519.SH", "2026-09-01", "2026-09-03", "raw")
    assert len(rows) == 3
    assert [r["date"] for r in rows] == ["2026-09-01", "2026-09-02", "2026-09-03"]
    assert rows[0]["close"] == pytest.approx(1500.0)
    assert rows[2]["close"] == pytest.approx(1520.5)
    assert rows[0]["volume"] == pytest.approx(1000.0)
    assert rows[0]["provider_id"] == "EFINANCE"
    assert rows[0]["fetched_at"] == "2026-10-01T09:00:00+08:00"
    assert cache.daily_bar_count("600519.SH", "raw") == 3
    # meta records schema_version and fetch policy per contract C2.
    meta = cache.meta()
    assert meta["schema_version"] == SCHEMA_VERSION
    assert meta["fetch_policy"] == "append_merge_no_overwrite"
    cache.close()


# -- gap annotation ------------------------------------------------------------


def test_gap_annotation_uncovered_when_cache_empty(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    view = cache.read_view(
        "000001.SZ",
        "2026-09-01",
        "2026-09-05",
        "qfq",
        expected_dates=["2026-09-01", "2026-09-02", "2026-09-03"],
    )
    # Whole segment missing and cache empty: covered=False, cache_empty=True.
    # The upper layer (B2) turns this decidable pair into BACKTEST_DATA_GAP.
    assert view["rows"] == []
    assert view["covered"] is False
    assert view["cache_empty"] is True
    assert view["gaps"] == [
        {"symbol": "000001.SZ", "date": "2026-09-01", "reason": "UNCOVERED"},
        {"symbol": "000001.SZ", "date": "2026-09-02", "reason": "UNCOVERED"},
        {"symbol": "000001.SZ", "date": "2026-09-03", "reason": "UNCOVERED"},
    ]
    cache.close()


def test_gap_annotation_hole_inside_coverage(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _write(cache, "600519.SH", "raw", [
        _row("2026-09-01"),
        _row("2026-09-03"),
    ])
    view = cache.read_view(
        "600519.SH",
        "2026-09-01",
        "2026-09-05",
        "raw",
        expected_dates=["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04", "2026-09-05"],
    )
    # Hole inside the cached span (09-02) vs outside it (09-04/09-05).
    reasons = {g["date"]: g["reason"] for g in view["gaps"]}
    assert reasons["2026-09-02"] == "NO_EVENT_CANDIDATE"
    assert reasons["2026-09-04"] == "UNCOVERED"
    assert reasons["2026-09-05"] == "UNCOVERED"
    assert view["covered"] is True
    assert view["cache_empty"] is False
    # Same read in offline fallback mode: hole reason becomes CACHE_FALLBACK.
    fallback_view = cache.read_view(
        "600519.SH",
        "2026-09-01",
        "2026-09-05",
        "raw",
        expected_dates=["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04", "2026-09-05"],
        fallback=True,
    )
    fallback_reasons = {g["date"]: g["reason"] for g in fallback_view["gaps"]}
    assert fallback_reasons["2026-09-02"] == "CACHE_FALLBACK"
    assert fallback_reasons["2026-09-04"] == "UNCOVERED"
    cache.close()


def test_gap_days_outside_expected_range_not_annotated(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _write(cache, "600519.SH", "raw", [_row("2026-09-01")])
    view = cache.read_view(
        "600519.SH",
        "2026-09-01",
        "2026-09-03",
        "raw",
        expected_dates=["2026-08-31", "2026-09-10"],  # outside requested range
    )
    assert view["gaps"] == []
    cache.close()


# -- repeated fetch does not duplicate or overwrite -----------------------------


def test_repeated_fetch_no_duplicate_no_overwrite(tmp_path: Path) -> None:
    db = tmp_path / "history-cache.sqlite3"
    cache = _cache(db)
    first = _write(cache, "600519.SH", "raw", [
        _row("2026-09-01", close=1500.0, fetched_at="2026-10-01T09:00:00+08:00"),
    ])
    assert first["written"] == 1
    # Same range fetched again (even with different values/timestamp):
    # the earlier successful row wins, nothing is written twice.
    second = _write(cache, "600519.SH", "raw", [
        _row("2026-09-01", close=999.0, fetched_at="2026-10-02T09:00:00+08:00"),
        _row("2026-09-02", close=1510.0),
    ])
    assert second == {"written": 1, "duplicates": 1, "rejected": [], "total": 2}
    rows = cache.read_daily_bars("600519.SH", "2026-09-01", "2026-09-02", "raw")
    assert len(rows) == 2
    assert rows[0]["close"] == pytest.approx(1500.0)  # original row kept
    assert rows[0]["fetched_at"] == "2026-10-01T09:00:00+08:00"
    cache.close()
    # Reopening the same file must not change stored rows either.
    reopened = _cache(db)
    assert reopened.daily_bar_count("600519.SH", "raw") == 2
    reopened.close()


# -- bad row tolerance -----------------------------------------------------------


def test_bad_rows_rejected_good_rows_kept(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    result = _write(cache, "600519.SH", "raw", [
        _row("2026-09-01"),
        "not-a-mapping",
        _row("2026-09-02", open=10.0, high=10.0, low=10.0, close=-1.0),
        _row("2026-09-03", volume=None),
        _row("2026-09-04", provider_id="SOMETHING_ELSE"),
        _row("2026-09-05", fetched_at="not-a-timestamp"),
        _row("09/06/2026"),
        {"date": "2026-09-07"},  # missing OHLCV fields
        _row("2026-09-08", close=1520.0),
    ])
    assert result["written"] == 2
    assert result["total"] == 9
    rejected_reasons = {r["index"]: r["reason"] for r in result["rejected"]}
    assert rejected_reasons[1] == "ROW_NOT_OBJECT"
    assert rejected_reasons[2] == "CLOSE_INVALID"
    assert rejected_reasons[3] == "VOLUME_INVALID"
    assert rejected_reasons[4] == "PROVIDER_ID_INVALID"
    assert rejected_reasons[5] == "FETCHED_AT_INVALID"
    assert rejected_reasons[6] == "DATE_INVALID"
    assert rejected_reasons[7] == "FIELD_MISSING:open"
    assert 8 not in rejected_reasons  # index 8 was a good row, written
    assert rejected_reasons.keys() == {1, 2, 3, 4, 5, 6, 7}
    rows = cache.read_daily_bars("600519.SH", "2026-09-01", "2026-09-08", "raw")
    assert [r["date"] for r in rows] == ["2026-09-01", "2026-09-08"]
    cache.close()


# -- cache key isolation ----------------------------------------------------------


def test_key_isolation_across_symbols_and_adjust(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _write(cache, "600519.SH", "raw", [_row("2026-09-01", close=1500.0)])
    _write(cache, "600519.SH", "qfq", [_row("2026-09-01", close=1200.0)])
    _write(cache, "000001.SZ", "raw", [_row("2026-09-01", close=10.0)])
    raw = cache.read_daily_bars("600519.SH", "2026-09-01", "2026-09-01", "raw")
    qfq = cache.read_daily_bars("600519.SH", "2026-09-01", "2026-09-01", "qfq")
    other = cache.read_daily_bars("000001.SZ", "2026-09-01", "2026-09-01", "raw")
    assert raw[0]["close"] == pytest.approx(1500.0)
    assert qfq[0]["close"] == pytest.approx(1200.0)
    assert other[0]["close"] == pytest.approx(10.0)
    # qfq bar must not leak into the raw key or the other symbol.
    assert cache.daily_bar_count("600519.SH", "raw") == 1
    assert cache.daily_bar_count("600519.SH", "qfq") == 1
    assert cache.daily_bar_count("000001.SZ", "raw") == 1
    assert cache.daily_bar_count("600036.SH", "raw") == 0
    cache.close()


def test_read_only_mode_writes_refused(tmp_path: Path) -> None:
    db = tmp_path / "history-cache.sqlite3"
    cache = _cache(db)
    _write(cache, "600519.SH", "raw", [_row("2026-09-01")])
    cache.close()
    ro = _cache(db, read_only=True)
    rows = ro.read_daily_bars("600519.SH", "2026-09-01", "2026-09-01", "raw")
    assert len(rows) == 1
    with pytest.raises(BacktestHistoryCacheError) as exc_info:
        ro.write_daily_bars("600519.SH", "raw", [_row("2026-09-02")])
    assert exc_info.value.code == "BACKTEST_HISTORY_CACHE_READ_ONLY"
    ro.close()


def test_invalid_inputs_fail_closed(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    with pytest.raises(BacktestHistoryCacheError):
        cache.write_daily_bars("600519.SH", "hfq", [_row("2026-09-01")])
    with pytest.raises(BacktestHistoryCacheError):
        cache.read_daily_bars("600519.SH", "2026-09-05", "2026-09-01", "raw")
    with pytest.raises(BacktestHistoryCacheError):
        cache.read_daily_bars("600519.SH", "2026-9-1", "2026-09-01", "raw")
    with pytest.raises(BacktestHistoryCacheError):
        cache.read_daily_bars("", "2026-09-01", "2026-09-01", "raw")
    cache.close()


def test_update_coverage_records_missing_dates(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _write(cache, "600519.SH", "raw", [_row("2026-09-01"), _row("2026-09-03")])
    result = cache.update_coverage(
        "600519.SH",
        expected_dates=["2026-09-01", "2026-09-02", "2026-09-03", "2026-09-04"],
        provider_id="EFINANCE",
    )
    assert result["missing_dates"] == ["2026-09-02", "2026-09-04"]
    coverage = cache.get_coverage("600519.SH")
    assert coverage is not None
    assert coverage["first_date"] == "2026-09-01"
    assert coverage["last_date"] == "2026-09-03"
    assert coverage["missing_dates"] == ["2026-09-02", "2026-09-04"]
    assert coverage["provider_id"] == "EFINANCE"
    # Persisted as the contract's JSON array in the coverage table.
    import sqlite3

    conn = sqlite3.connect(str(tmp_path / "history-cache.sqlite3"))
    raw_missing = conn.execute(
        "SELECT missing_dates FROM coverage WHERE symbol = '600519.SH'"
    ).fetchone()[0]
    assert json.loads(raw_missing) == ["2026-09-02", "2026-09-04"]
    conn.close()
    cache.close()


def test_historical_fetch_receipts_are_idempotent_append_only_and_replay_verified(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    original = _row("2026-09-16", close=10.5)
    receipt = _source_receipt(original)
    first = cache.write_historical_fetch(receipt, [original])
    assert first["idempotent"] is False
    assert first["write"] == {"written": 1, "duplicates": 0, "rejected": [], "total": 1}
    repeated = cache.write_historical_fetch(receipt, [original])
    assert repeated["idempotent"] is True
    assert repeated["receipt_sequence"] == first["receipt_sequence"]

    revised_fetch = _source_receipt(original, acquired="2026-10-11T10:00:00+08:00")
    revision = cache.write_historical_fetch(revised_fetch, [original])
    assert revision["idempotent"] is False
    assert revision["receipt_sequence"] == first["receipt_sequence"] + 1
    assert revision["write"]["duplicates"] == 1
    assert cache.verify_historical_source_receipts() == {
        "status": "VERIFIED", "count": 2, "head_digest": revision["chain_digest"],
    }
    assert len(cache.read_historical_source_receipts()) == 2
    # Replay reads validate the receipt chain and the exact cache row it links.
    assert cache.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")[0]["close"] == 10.5
    cache.close()


def test_source_receipt_conflicting_revision_does_not_overwrite_prior_success(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    original = _row("2026-09-16", close=10.5)
    cache.write_daily_bars("600519.SH", "raw", [original])
    revision = _row("2026-09-16", close=10.75, fetched_at="2026-10-12T09:00:00+08:00")
    result = cache.write_historical_fetch(
        _source_receipt(revision, acquired="2026-10-12T09:00:00+08:00"), [revision],
    )
    assert result["write"]["written"] == 0
    assert result["write"]["duplicates"] == 1
    link = cache.read_historical_source_receipts()[0]["row_links"][0]
    assert link["cache_disposition"] == "CONFLICT_IGNORED"
    assert link["incoming_row"]["close"] == 10.75
    assert cache.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")[0]["close"] == 10.5
    cache.close()


def test_first_received_history_uses_cutoff_versions_and_excludes_unlinked_rows(
    tmp_path: Path,
) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    unlinked = _row(
        "2026-09-17", close=10.6, fetched_at="2026-10-01T08:00:00+08:00",
    )
    cache.write_daily_bars("600519.SH", "raw", [unlinked])

    original = _row(
        "2026-09-16", close=10.5, fetched_at="2026-10-11T09:00:00+08:00",
    )
    original_receipt = _source_receipt(
        original, acquired="2026-10-11T09:00:00+08:00",
    )
    first = cache.write_historical_fetch(original_receipt, [original])
    repeated = cache.write_historical_fetch(original_receipt, [original])
    assert repeated["idempotent"] is True
    assert repeated["receipt_sequence"] == first["receipt_sequence"]

    other_source = _row(
        "2026-09-16", close=10.7, provider_id="AKSHARE",
        fetched_at="2026-10-11T11:00:00+08:00",
    )
    cache.write_historical_fetch(
        _source_receipt(
            other_source, acquired="2026-10-11T11:00:00+08:00",
            provider="AKSHARE",
        ),
        [other_source],
    )

    def _as_received(cutoff: str) -> tuple[dict[str, object], ...]:
        return cache.read_historical_rows_as_received(
            "600519.SH", "2026-09-16", "2026-09-17", "raw",
            knowledge_cutoff=datetime.fromisoformat(cutoff),
            provider_id="EFINANCE",
        )["rows"]

    assert _as_received("2026-10-01T12:00:00+08:00") == ()
    assert _as_received("2026-10-11T08:59:59+08:00") == ()
    before_revision = _as_received("2026-10-11T12:00:00+08:00")
    assert [(item["row"]["date"], item["row"]["close"])
            for item in before_revision] == [("2026-09-16", 10.5)]
    assert before_revision[0]["receipt"]["provider_id"] == "EFINANCE"

    revision = _row(
        "2026-09-16", close=10.75, fetched_at="2026-10-12T09:00:00+08:00",
    )
    cache.write_historical_fetch(
        _source_receipt(revision, acquired="2026-10-12T09:00:00+08:00"),
        [revision],
    )
    still_original = _as_received("2026-10-11T12:00:00+08:00")
    after_revision = _as_received("2026-10-12T09:00:00+08:00")
    assert still_original[0]["row"]["close"] == 10.5
    assert after_revision[0]["row"]["close"] == 10.75
    assert after_revision[0]["receipt"]["cache_disposition"] == "CONFLICT_IGNORED"
    assert after_revision[0]["receipt"]["source_revision_status"] == "UNKNOWN"
    cache.close()


def test_failure_receipt_is_retained_without_claiming_empty_source_coverage(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    receipt = HistoricalSourceFetchReceipt.create(
        provider_id="EFINANCE",
        provider_contract_id="efinance-eastmoney@0.5.9",
        adapter_version="aqn-backtest-history-source-adapter/1",
        upstream="https://push2his.eastmoney.com/api/qt/stock/kline/get",
        symbol="600519.SH",
        instrument_id="CN.SH.600519",
        begin_date="2026-09-16",
        end_date="2026-09-17",
        adjustment="raw",
        query={"provider_call": {
            "quote_id": "1.600519", "beg": "20260916", "end": "20260917", "fqt": 0,
        }},
        outcome="TRANSPORT_ERROR",
        acquired_at_start="2026-10-11T09:00:00+08:00",
        acquired_at_end="2026-10-11T09:00:01+08:00",
        evidence_kind="NO_RESPONSE_BYTES",
        error_code="FREE_DATA_UPSTREAM_UNAVAILABLE",
        error_type="FreeMarketDataError",
    )
    cache.write_historical_fetch(receipt)
    stored = cache.read_historical_source_receipts()[0]["receipt"]
    assert stored["outcome"] == "TRANSPORT_ERROR"
    assert stored["coverage_observation"] == "TRANSPORT_OUTCOME_UNOBSERVED"
    assert stored["source_available_at_status"] == "UNKNOWN"
    assert cache.daily_bar_count("600519.SH", "raw") == 0
    cache.close()


def test_receipt_chain_isolates_source_range_and_adjustment_bindings(tmp_path: Path) -> None:
    cache = _cache(tmp_path / "history-cache.sqlite3")
    first = _row("2026-09-16")
    second = _row("2026-09-17")
    other_source = _row("2026-09-16", provider_id="AKSHARE")
    entries = (
        (_source_receipt(first), first),
        (_source_receipt(other_source, provider="AKSHARE"), other_source),
        (_source_receipt(first, adjustment="qfq"), first),
        (_source_receipt(second), second),
    )
    writes = [cache.write_historical_fetch(receipt, [row]) for receipt, row in entries]
    assert len({item["receipt_digest"] for item in writes}) == 4
    assert [item["receipt_sequence"] for item in writes] == [1, 2, 3, 4]
    records = cache.read_historical_source_receipts()
    assert [item["receipt"]["provider_id"] for item in records] == [
        "EFINANCE", "AKSHARE", "EFINANCE", "EFINANCE",
    ]
    assert [item["receipt"]["adjustment"] for item in records] == [
        "raw", "raw", "qfq", "raw",
    ]
    assert [(item["receipt"]["begin_date"], item["receipt"]["end_date"])
            for item in records] == [
        ("2026-09-16", "2026-09-16"), ("2026-09-16", "2026-09-16"),
        ("2026-09-16", "2026-09-16"), ("2026-09-17", "2026-09-17"),
    ]
    assert cache.verify_historical_source_receipts()["count"] == 4
    cache.close()


def test_read_only_replay_rejects_tampered_source_evidence(tmp_path: Path) -> None:
    db = tmp_path / "history-cache.sqlite3"
    cache = _cache(db)
    row = _row("2026-09-16")
    cache.write_historical_fetch(_source_receipt(row), [row])
    cache.close()
    conn = sqlite3.connect(str(db))
    conn.execute("DROP TRIGGER historical_source_receipts_no_update")
    conn.execute("UPDATE historical_source_receipts SET evidence=? WHERE sequence=1", (b"tampered",))
    conn.commit()
    conn.close()

    read_only = _cache(db, read_only=True)
    with pytest.raises(BacktestHistoryCacheError, match="EVIDENCE_HASH_INVALID"):
        read_only.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")
    read_only.close()


def test_replay_rejects_cache_row_tampering_and_legacy_rows_survive_additive_upgrade(tmp_path: Path) -> None:
    db = tmp_path / "history-cache.sqlite3"
    cache = _cache(db)
    row = _row("2026-09-16")
    cache.write_historical_fetch(_source_receipt(row), [row])
    cache.close()
    conn = sqlite3.connect(str(db))
    conn.execute(
        "UPDATE daily_bars SET close=10.25 WHERE symbol='600519.SH' AND date='2026-09-16' AND adjust='raw'"
    )
    conn.commit()
    conn.close()
    read_only = _cache(db, read_only=True)
    with pytest.raises(BacktestHistoryCacheError, match="SOURCE_RECEIPT_LINK_INVALID"):
        read_only.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")
    read_only.close()

    legacy_db = tmp_path / "legacy-history-cache.sqlite3"
    conn = sqlite3.connect(str(legacy_db))
    conn.execute(
        "CREATE TABLE daily_bars (symbol TEXT NOT NULL, date TEXT NOT NULL, adjust TEXT NOT NULL, "
        "open REAL, high REAL, low REAL, close REAL, volume REAL, amount REAL, provider_id TEXT, "
        "fetched_at TEXT, PRIMARY KEY(symbol, date, adjust))"
    )
    conn.execute("CREATE TABLE coverage (symbol TEXT PRIMARY KEY, first_date TEXT, last_date TEXT, missing_dates TEXT, provider_id TEXT)")
    conn.execute("CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT)")
    conn.execute("INSERT INTO daily_bars VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", (
        "600519.SH", "2026-09-16", "raw", 10.0, 10.0, 10.0, 10.0,
        1000.0, 10000.0, "EFINANCE", "2026-10-01T09:00:00+08:00",
    ))
    conn.execute("INSERT INTO meta VALUES ('schema_version', '1')")
    conn.commit()
    conn.close()
    legacy = _cache(legacy_db, read_only=True)
    before = legacy.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")
    assert len(before) == 1 and before[0]["close"] == 10.0
    assert legacy.verify_historical_source_receipts()["status"] == "LEGACY_NO_RECEIPTS"
    legacy.close()
    upgraded = _cache(legacy_db)
    after = upgraded.read_daily_bars("600519.SH", "2026-09-16", "2026-09-16", "raw")
    assert after == before
    assert upgraded.verify_historical_source_receipts() == {
        "status": "VERIFIED", "count": 0, "head_digest": None,
    }
    upgraded.close()


def _readonly_sqlite(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _make_legacy_three_table_cache(path: Path) -> None:
    """Create the pre-receipt schema as a controlled cold-cache fixture."""
    conn = sqlite3.connect(path)
    try:
        for statement in _SCHEMA_STATEMENTS:
            conn.execute(statement)
        row = _row("2026-09-01", close=10.0)
        conn.execute(
            "INSERT INTO daily_bars "
            "(symbol,date,adjust,open,high,low,close,volume,amount,provider_id,fetched_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?)",
            ("600519.SH", row["date"], "raw", row["open"], row["high"], row["low"],
             row["close"], row["volume"], row["amount"], row["provider_id"], row["fetched_at"]),
        )
        conn.execute(
            "INSERT INTO coverage (symbol,first_date,last_date,missing_dates,provider_id) "
            "VALUES (?,?,?,?,?)",
            ("600519.SH", "2026-09-01", "2026-09-01", "[]", "EFINANCE"),
        )
        conn.executemany(
            "INSERT INTO meta (k,v) VALUES (?,?)",
            (("schema_version", SCHEMA_VERSION), ("provider_id", "EFINANCE"),
             ("fetch_policy", "append_merge_no_overwrite"),
             ("created_at", "2026-10-11T03:00:00+08:00")),
        )
        conn.commit()
    finally:
        conn.close()


def _make_receipt_cache(path: Path) -> None:
    cache = _cache(path, provider_id="AKSHARE")
    row = _row("2026-09-28", provider_id="AKSHARE")
    cache.write_historical_fetch(
        _source_receipt(row, provider="AKSHARE"),
        [row],
    )
    cache.close()


def test_profile_backup_cold_validator_accepts_legacy_and_receipt_cache_read_only(
    tmp_path: Path,
) -> None:
    legacy_path = tmp_path / "legacy-history-cache.sqlite3"
    _make_legacy_three_table_cache(legacy_path)
    legacy_before = _sha256_file(legacy_path)
    with _readonly_sqlite(legacy_path) as legacy_db:
        legacy = verify_profile_backup_history_cache(legacy_db)
    assert legacy["result"] == "UNVERIFIED"
    assert legacy["facts"]["schema_variant"] == "LEGACY_V1_THREE_TABLES"
    assert legacy["facts"]["receipt_chain"]["status"] == "LEGACY_NO_RECEIPTS"
    assert legacy["facts"]["bar_count"] == 1
    assert _sha256_file(legacy_path) == legacy_before

    current_path = tmp_path / "receipt-history-cache.sqlite3"
    _make_receipt_cache(current_path)
    current_before = _sha256_file(current_path)
    with _readonly_sqlite(current_path) as current_db:
        current = verify_profile_backup_history_cache(current_db)
    assert current["result"] == "UNVERIFIED"
    assert current["facts"]["schema_variant"] == "V1_ADDITIVE_SOURCE_RECEIPTS"
    assert current["facts"]["receipt_chain"]["status"] == "VERIFIED"
    assert current["facts"]["receipt_chain"]["count"] == 1
    assert current["facts"]["bar_count"] == 1
    assert _sha256_file(current_path) == current_before


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    [
        ("extra_table", "PROFILE_BACKUP_BACKTEST_HISTORY_SCHEMA_INVALID"),
        ("extra_index", "PROFILE_BACKUP_BACKTEST_HISTORY_SCHEMA_INVALID"),
        ("altered_table_ddl", "PROFILE_BACKUP_BACKTEST_HISTORY_SCHEMA_INVALID"),
        ("missing_trigger", "PROFILE_BACKUP_BACKTEST_HISTORY_SCHEMA_INVALID"),
        ("tampered_evidence", "PROFILE_BACKUP_BACKTEST_HISTORY_RECEIPT_INVALID"),
        ("missing_linked_bar", "PROFILE_BACKUP_BACKTEST_HISTORY_RECEIPT_INVALID"),
    ],
)
def test_profile_backup_cold_validator_rejects_schema_drift_and_receipt_tampering(
    tmp_path: Path, mutation: str, expected_code: str,
) -> None:
    path = tmp_path / f"{mutation}-history-cache.sqlite3"
    _make_receipt_cache(path)
    writable = sqlite3.connect(path)
    try:
        if mutation == "extra_table":
            writable.execute("CREATE TABLE unowned_extra (value TEXT)")
        elif mutation == "extra_index":
            writable.execute("CREATE INDEX unowned_history_idx ON daily_bars(close)")
        elif mutation == "altered_table_ddl":
            writable.execute("ALTER TABLE daily_bars ADD COLUMN injected TEXT")
        elif mutation == "missing_trigger":
            writable.execute("DROP TRIGGER historical_source_receipts_no_delete")
        elif mutation == "tampered_evidence":
            writable.execute("DROP TRIGGER historical_source_receipts_no_update")
            writable.execute(
                "UPDATE historical_source_receipts SET evidence=? WHERE sequence=1",
                (b"forged evidence",),
            )
            writable.execute(_SOURCE_RECEIPT_SCHEMA_STATEMENTS[1])
        elif mutation == "missing_linked_bar":
            writable.execute(
                "DELETE FROM daily_bars "
                "WHERE symbol='600519.SH' AND date='2026-09-28' AND adjust='raw'"
            )
        writable.commit()
    finally:
        writable.close()

    before = _sha256_file(path)
    with _readonly_sqlite(path) as cold_db:
        with pytest.raises(ValueError, match=expected_code):
            verify_profile_backup_history_cache(cold_db)
    assert _sha256_file(path) == before
