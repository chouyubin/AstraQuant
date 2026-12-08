"""Focused offline check for receipt-to-replay lineage (not qualification)."""

from __future__ import annotations

from datetime import datetime
import json

import pytest

import _lease_support

from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import BacktestHistoryProvider


SYMBOL = "600519.SH"
DAY = "2026-08-03"


@pytest.fixture(autouse=True)
def _clear_profile_leases():
    yield
    _lease_support.clear()


def _clock() -> datetime:
    return datetime.fromisoformat("2026-10-01T09:00:00+08:00")


class _Transport:
    def __init__(self, close: str) -> None:
        self.close = close
        self.stock = self
        self.calls = 0

    def get_quote_history(
        self, quote_id, *, beg, end, klt, fqt, suppress_error,
        use_id_cache, quote_id_mode,
    ):
        self.calls += 1
        assert quote_id == "1.600519"
        assert beg == DAY.replace("-", "") and end == beg
        assert quote_id_mode is True
        price = float(self.close)
        return ({
            "日期": DAY,
            "开盘": "10.0",
            "最高": str(max(11.0, price)),
            "最低": "9.5",
            "收盘": self.close,
            "成交量": "1000",
            "成交额": str(price * 1000),
            "股票名称": "Kweichow",
            "股票代码": "600519",
        },)


def test_replay_view_resolves_row_receipts_and_keeps_unknown_facts(tmp_path):
    cache_path = tmp_path / "history-cache.sqlite3"
    cache = BacktestHistoryCache(
        cache_path, profile_lease=_lease_support.for_path(cache_path),
    )
    cache.initialize_storage()

    original_transport = _Transport("10.5")
    original = BacktestHistoryProvider(
        cache, source="EFINANCE", transport=original_transport, clock=_clock,
    )
    original.fetch_daily(SYMBOL, DAY, DAY, "raw")

    conflicting_transport = _Transport("20.5")
    refreshed = BacktestHistoryProvider(
        cache, source="EFINANCE", transport=conflicting_transport, clock=_clock,
    )
    second_fetch = refreshed.fetch_daily(SYMBOL, DAY, DAY, "raw", refresh=True)
    assert second_fetch["source_receipt"]["receipt_sequence"] == 2

    view = refreshed.replay_view(SYMBOL, DAY, (DAY, DAY))
    assert [row["close"] for row in view["rows"]] == [10.5]
    assert view["source_receipts"]["status"] == "VERIFIED"
    assert view["source_receipts"]["count"] == 2

    lineage = view["source_lineage"]
    assert lineage["qualification_status"] == "NOT_ESTABLISHED"
    assert lineage["receipt_chain"] == view["source_receipts"]
    assert lineage["scope"] == {
        "symbol": SYMBOL,
        "adjustment": "raw",
        "begin_date": DAY,
        "end_date": DAY,
    }
    assert json.dumps(lineage, ensure_ascii=False)

    row = lineage["rows"][0]
    assert row["date"] == DAY
    assert row["status"] == "LINKED"
    assert row["cached_row_sha256"] == row["receipts"][0]["row_link"]["stored_row_sha256"]
    assert row["receipts"][0]["row_link"]["cache_disposition"] == "INSERTED"
    assert row["conflicting_receipts"]
    assert row["conflicting_receipts"][0]["row_link"]["cache_disposition"] == "CONFLICT_IGNORED"

    receipt = row["receipts"][0]["receipt"]
    assert receipt["rights_status"] == "RIGHTS_UNKNOWN"
    assert receipt["source_available_at"] is None
    assert receipt["source_available_at_status"] == "UNKNOWN"
    assert receipt["source_revision_id"] is None
    assert receipt["source_revision_status"] == "UNKNOWN"
    assert row["receipts"][0]["evidence_locator"]["evidence_sha256"] == receipt["evidence_sha256"]
    assert original_transport.calls == conflicting_transport.calls == 1
