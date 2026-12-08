"""Stored response bytes only: no adapter, settings, credentials or network."""
from datetime import datetime
import json
import sqlite3

import pytest

from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.configured_history import ConfiguredHistoryError, configured_history_cache_path, read_ifind_chart_history
from aq_next.data.historical_source_receipts import HistoricalSourceFetchReceipt
from aq_next.data.ifind_history import _daily_query, history_protocol_contract, parse_ifind_daily_response
from aq_next.market_terminal import MarketTerminal, MarketTerminalError


def receipt(day="2026-10-16", *, protocol="cmd_history_quotation", close=10.5, begin=None):
    begin = begin or day
    at = day + "T10:00:00+00:00"
    raw = json.dumps({"errorcode": 0, "errmsg": "success", "tables": [{
        "thscode": "600000.SH", "time": [day],
        "table": {"open": [10.125], "high": [12], "low": [9], "close": [close]},
    }]}).encode()
    parsed = parse_ifind_daily_response(raw, symbol="600000.SH", start=begin, end=day,
                                       retrieved_at=at, history_protocol=protocol)
    contract = history_protocol_contract(protocol)
    return HistoricalSourceFetchReceipt.create(provider_id="IFIND", symbol="600000", instrument_id="CN.SH.600000",
        provider_contract_id=contract["provider_contract_id"], adapter_version=contract["adapter_version"],
        upstream=contract["upstream"], begin_date=begin, end_date=day, adjustment="raw",
        query=_daily_query("600000.SH", begin, day, protocol), outcome="SCHEMA_ERROR",
        acquired_at_start=at, acquired_at_end=at, evidence_kind="HTTP_RESPONSE_BYTES", evidence_bytes=raw,
        http_status=200, row_dates=(day,), source_row_sha256=parsed["source_row_sha256"],
        error_code="IFIND_VOLUME_AMOUNT_UNVERIFIED", error_type="UNVERIFIED_UNITS")


@pytest.fixture
def stored(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    path = configured_history_cache_path(tmp_path, "IFIND")
    cache = BacktestHistoryCache(path, profile_lease=lease, provider_id="IFIND")
    cache.initialize_storage()
    cache.write_historical_fetch(receipt(), ())
    cache.close()
    return tmp_path, lease, path


def reader(root, lease):
    return lambda symbol, **kwargs: read_ifind_chart_history(symbol, profile_root=root, profile_lease=lease, **kwargs)


def test_cold_ifind_prices_reach_original_chart_with_original_identity_and_no_authority(stored, monkeypatch):
    root, lease, path = stored
    cache = BacktestHistoryCache(path, profile_lease=lease, provider_id="IFIND")
    cache.write_historical_fetch(receipt("2026-10-17", protocol="history_data"), ())
    cache.close()
    before = path.read_bytes()
    def forbidden(*args, **kwargs):
        raise AssertionError("cold history must never read current settings or create adapter")
    monkeypatch.setattr("aq_next.data.configured_history.DataSourceSettings", forbidden)
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T15:00:00+08:00"))
    result = terminal.read("600000.SH", provider_id="IFIND", ifind_history_mode="LOCAL_HISTORY",
                           ifind_history_reader=reader(root, lease))
    assert [row["time"] for row in result["bars"]] == ["2026-10-16", "2026-10-17"]
    assert [row["provider_contract_id"] for row in result["bars"]] == ["ifind_daily_history", "ifind_history_data"]
    assert all(row["volume"] is None and row["amount"] is None and len(row["receipt_digest"]) == 64 for row in result["bars"])
    assert result["source_mode"] == "LOCAL_HISTORY" and result["source"]["provider_contract_id"] is None
    assert result["bars"][0]["retrieved_at"] == "2026-10-16T10:00:00+00:00"
    assert result["data"]["retrieved_at"] == "2026-10-17T10:00:00+00:00"
    assert result["data"]["origin"] == "LOCAL_IFIND_HISTORY_UNVERIFIED"
    assert result["data"]["transport"] == "LOCAL_RECEIPT" and result["data"]["fresh_at"] is None
    assert result["data"]["rights_status"] == "UNKNOWN" and result["data"]["freshness_status"] == "HISTORICAL"
    assert all(result["data"][key] is False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
    assert result["quote"]["as_of"] == "2026-10-17" and result["quote"]["previous_close"] is None
    assert not terminal.cached_marks() and not terminal._cache and before == path.read_bytes()
    assert not (root / "data-sources.json").exists()


def test_cold_history_is_exactly_sliced_and_rejects_exchange_relabel(stored):
    root, lease, _ = stored
    read = reader(root, lease)
    result = read("600000.SH", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")
    assert [row["date"] for row in result["rows"]] == ["2026-10-16"]
    with pytest.raises(ConfiguredHistoryError, match="IFIND_STORED_HISTORY_EMPTY"):
        read("600000.SH", interval="1d", start="2026-10-17", end="2026-10-18", source_mode="LOCAL_HISTORY")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_STORED_SOURCE_MISMATCH"):
        read("600000.SZ", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")


def test_distinct_stored_responses_cannot_silently_choose_conflicting_price(stored):
    root, lease, path = stored
    cache = BacktestHistoryCache(path, profile_lease=lease, provider_id="IFIND")
    cache.write_historical_fetch(receipt(close=10.75, begin="2026-10-15"), ())
    cache.close()
    before = path.read_bytes()
    with pytest.raises(ConfiguredHistoryError, match="IFIND_STORED_PRICE_CONFLICT"):
        reader(root, lease)("600000.SH", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")
    assert before == path.read_bytes()


def test_missing_local_cache_never_creates_storage_or_uses_remote(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    path = configured_history_cache_path(tmp_path, "IFIND")
    with pytest.raises(ConfiguredHistoryError, match="BACKTEST_HISTORY_CACHE_MISSING"):
        reader(tmp_path, lease)("600000.SH", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")
    assert not path.exists()
    terminal = MarketTerminal()
    with pytest.raises(MarketTerminalError, match="MARKET_IFIND_LOCAL_INTERVAL_UNSUPPORTED"):
        terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_mode="LOCAL_HISTORY")
    with pytest.raises(MarketTerminalError, match="MARKET_IFIND_HISTORY_MODE_INVALID"):
        terminal.read("600000.SH", provider_id="EFINANCE", ifind_history_mode="LOCAL_HISTORY")


def test_cold_history_rejects_wrong_profile_and_closed_owner(stored, tmp_path):
    root, lease, _ = stored
    other = root / "other"
    other.mkdir()
    with pytest.raises(ConfiguredHistoryError, match="CONFIGURED_HISTORY_PROFILE_BINDING_INVALID"):
        reader(other, lease)("600000.SH", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")
    lease.close()
    with pytest.raises(ConfiguredHistoryError, match="PROFILE_LEASE"):
        reader(root, lease)("600000.SH", interval="1d", start="2026-10-16", end="2026-10-16", source_mode="LOCAL_HISTORY")


def test_explicit_local_selection_rejects_remote_mislabel_and_corrupt_store(stored):
    root, lease, path = stored
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T15:00:00+08:00"))
    calls = []
    def mislabeled(symbol, **kwargs):
        calls.append(kwargs)
        result = reader(root, lease)(symbol, **kwargs)
        result["source_mode"] = "REMOTE"
        return result
    with pytest.raises(MarketTerminalError, match="MARKET_IFIND_SOURCE_INVALID"):
        terminal.read("600000.SH", provider_id="IFIND", ifind_history_mode="LOCAL_HISTORY", ifind_history_reader=mislabeled)
    assert len(calls) == 1 and calls[0]["source_mode"] == "LOCAL_HISTORY"
    path.write_bytes(b"controlled damaged local store")
    with pytest.raises(MarketTerminalError):
        terminal.read("600000.SH", provider_id="IFIND", ifind_history_mode="LOCAL_HISTORY", ifind_history_reader=reader(root, lease))
    assert path.read_bytes() == b"controlled damaged local store"
    assert not terminal._cache and not terminal.cached_marks()

