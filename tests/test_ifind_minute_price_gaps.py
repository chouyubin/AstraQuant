import json
from datetime import datetime

import pytest

from test_data_source_revision import revision_store, save_source
from aq_next.data.ifind_history import IfindHistoryAdapter, _HttpReply, _RequestsTransport
from aq_next.data.configured_history import configured_history_fetch, read_ifind_chart_history
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.market_terminal import MarketTerminal, MarketTerminalError


START = "2026-10-30T09:30:00+08:00"
END = "2026-10-30T09:33:00+08:00"


def body():
    return {"errorcode": 0, "tables": [{"thscode": "600000.SH",
        "time": ["2026-10-30 09:31:00", "2026-10-30 09:32:00", "2026-10-30 09:33:00"],
        "table": {"open": [10, None, 10], "high": [11, 11, 11],
                  "low": [9, 9, 9], "close": [10.5, None, 10.5]}}]}


def install(monkeypatch, response):
    def post(*args, **kwargs):
        return _HttpReply(200, response, json.dumps(response).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)


def adapter():
    return IfindHistoryAdapter({"provider_id": "IFIND", "auth_mode": "access_token"},
                               {"access_token": "controlled-gap-token"})


def test_explicit_null_prices_are_timestamped_gaps_without_filling_or_dropping_complete_points(monkeypatch):
    install(monkeypatch, body())
    result = adapter().fetch_minutes("600000.SH", START, END)
    assert [row["timestamp"] for row in result["rows"]] == ["2026-10-30T09:31:00+08:00", END]
    gaps = [item for item in result["missing"] if item["code"] == "IFIND_MINUTE_PRICE_MISSING"]
    assert {item["field"] for item in gaps} == {"open", "close"}
    assert {item["timestamp"] for item in gaps} == {"2026-10-30T09:32:00+08:00"}
    assert result["source"]["price_gap_count"] == 1 and result["source"]["price_completeness"] == "PARTIAL"
    assert all(row["volume"] is None and row["amount"] is None for row in result["rows"])


def test_original_save_and_reopened_cold_read_reconstruct_same_price_gaps(revision_store, monkeypatch, request):
    settings, _, lease = revision_store
    save_source(settings)
    install(monkeypatch, body())
    live = configured_history_fetch({"provider_id": "IFIND", "symbol": "600000.SH", "start": START,
        "end": END, "interval": "1m", "adjust": "raw"}, profile_root=settings.root, profile_lease=lease)
    assert live["cache_status"] == "STORED_PRICE_ONLY"
    observation = live["price_observation"]
    assert observation["bar_count"] == 2
    lease.close()
    reopened = ProfileLease.acquire(settings.root)
    request.addfinalizer(reopened.close)
    monkeypatch.setattr(_RequestsTransport, "post", lambda *a, **kw: pytest.fail("cold read cannot query provider"))
    cold = MinuteReplayImportStore(settings.root, profile_lease=reopened).read_price_observation(observation["observation_id"])
    assert cold["rows"] == live["rows"] and cold["missing"] == live["missing"]
    assert cold["source"]["price_gap_count"] == 1 and cold["source"]["price_completeness"] == "PARTIAL"
    assert not cold["model_input_authorized"] and not cold["execution_authority"]
    assert MinuteReplayImportStore(settings.root, profile_lease=reopened).list_datasets() == []


def test_chart_carries_missing_timestamp_while_plotting_only_original_complete_prices(revision_store, monkeypatch):
    settings, _, lease = revision_store
    save_source(settings)
    install(monkeypatch, body())
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(END))
    def reader(symbol, **kwargs):
        return read_ifind_chart_history(symbol, **kwargs, profile_root=settings.root, profile_lease=lease)
    result = terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    assert len(result["bars"]) == 2 and result["quote"]["as_of"] == END
    assert result["data"]["price_gap_count"] == 1 and result["data"]["price_completeness"] == "PARTIAL"
    assert {item["timestamp"] for item in result["missing"] if "timestamp" in item} == {"2026-10-30T09:32:00+08:00"}
    assert not terminal.cached_marks() and not (settings.root / "minute-replay-datasets").exists()


def test_all_null_prices_are_explicitly_unavailable_and_never_stored(revision_store, monkeypatch):
    settings, _, lease = revision_store
    save_source(settings)
    raw = body()
    for field in ("open", "high", "low", "close"):
        raw["tables"][0]["table"][field] = [None, None, None]
    install(monkeypatch, raw)
    result = configured_history_fetch({"provider_id": "IFIND", "symbol": "600000.SH", "start": START,
        "end": END, "interval": "1m", "adjust": "raw"}, profile_root=settings.root, profile_lease=lease)
    assert result["rows"] == [] and result["source"]["status"] == "IFIND_MINUTE_NO_COMPLETE_PRICES"
    assert result["source"]["price_gap_count"] == 3 and result["cache_status"] == "NOT_STORED"
    assert len([item for item in result["missing"] if "timestamp" in item]) == 12
    assert not (settings.root / "minute-replay-datasets").exists()


@pytest.mark.parametrize("change,code", [("invalid", "IFIND_RESPONSE_PRICE_INVALID"),
    ("duplicate", "IFIND_DUPLICATE_ROW"), ("ohlc", "IFIND_OHLC_INVALID")])
def test_null_point_does_not_hide_other_invalid_values_or_times(monkeypatch, change, code):
    raw = body()
    if change == "invalid": raw["tables"][0]["table"]["low"][1] = "not-a-price"
    if change == "duplicate": raw["tables"][0]["time"][1] = raw["tables"][0]["time"][0]
    if change == "ohlc": raw["tables"][0]["table"]["high"][1] = 8
    install(monkeypatch, raw)
    result = adapter().fetch_minutes("600000.SH", START, END)
    assert result["rows"] == [] and result["source"]["status"] == code
    assert "_source_response_bytes" not in result
