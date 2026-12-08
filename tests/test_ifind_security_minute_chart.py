import json
from datetime import datetime

import pytest

from test_data_source_revision import revision_store, save_source
from test_ifind_security_search import entities, reply
from aq_next.data.ifind_history import IfindHistoryAdapter, IfindHistoryError, _RequestsTransport, parse_ifind_minute_response
from aq_next.data.configured_history import read_ifind_chart_history, ConfiguredHistoryError
from aq_next.data.source_settings import DataSourceSettings
from aq_next.market_terminal import MarketTerminal, MarketTerminalError

START = "2026-10-31T09:30:00+08:00"
END = "2026-10-31T10:30:00+08:00"
QUERY = "北交简称"
SYMBOL = "920001.BJ"


def minute(symbol=SYMBOL, time="2026-10-31 10:30:00"):
    return {"errorcode": 0, "tables": [{"thscode": symbol, "time": [time],
        "table": {"open": [10], "high": [11], "low": [9], "close": [10.5]}}]}


def transport(monkeypatch, lease, *, search=None, prices=None, rotate=None):
    calls = []
    def get(_self, url, **kwargs):
        assert not lease._active_operations
        assert kwargs["params"] == {"entities": json.dumps([QUERY], ensure_ascii=False), "market": "A股"}
        calls.append("search")
        if rotate: rotate("search")
        return reply(entities() if search is None else search)
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert url.endswith("/high_frequency")
        assert kwargs["json_body"]["codes"] == SYMBOL
        assert kwargs["json_body"]["indicators"] == "open,high,low,close"
        calls.append("minute")
        if rotate: rotate("minute")
        return reply(minute() if prices is None else prices)
    monkeypatch.setattr(_RequestsTransport, "get", get)
    monkeypatch.setattr(_RequestsTransport, "post", post)
    return calls


def reader(store, lease, **extra):
    return read_ifind_chart_history(SYMBOL, interval="1m", start=START, end=END,
        profile_root=store.root, profile_lease=lease, security_query=QUERY, **extra)


def test_real_chain_search_selected_minute_to_market_is_display_only_without_storage(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    calls = transport(monkeypatch, lease)
    before = {str(p.relative_to(store.root)) for p in store.root.rglob("*")}
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(END))
    def chart(symbol, **kwargs):
        return read_ifind_chart_history(symbol, profile_root=store.root, profile_lease=lease,
                                       expected_source_revision=revision, **kwargs)
    result = terminal.read(SYMBOL, interval="1m", provider_id="IFIND",
                           ifind_history_reader=chart, ifind_security_query=QUERY)
    assert calls == ["search", "minute"]
    assert result["security"] == {"query": QUERY, "symbol": SYMBOL, "name": "提供方北交证券",
                                  "verification": "IFIND_GET_ENTITIES_RECHECKED"}
    assert result["bars"][0]["time"] == END and result["bars"][0]["close"] == "10.5"
    assert result["quote"]["price_basis"] == "BAR_CLOSE" and result["quote"]["previous_close"] is None
    assert result["data"]["source_revision"] == revision and result["data"]["cache_status"] == "NOT_STORED"
    assert result["bars"][0]["volume"] is None and result["bars"][0]["amount"] is None
    assert all(result["data"][key] is False for key in ("execution_evidence", "model_input_authorized", "paper_data_eligible", "execution_authority"))
    assert terminal._cache == {} and terminal.cached_marks() == {} and terminal._provider is None
    assert before == {str(p.relative_to(store.root)) for p in store.root.rglob("*")}


def test_direct_minute_and_public_parser_keep_bj_closed(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = transport(monkeypatch, lease)
    result = read_ifind_chart_history(SYMBOL, interval="1m", start=START, end=END,
                                     profile_root=store.root, profile_lease=lease)
    assert result["rows"] == [] and result["source"]["status"] == "UNSUPPORTED_CODE_MAPPING"
    assert calls == []
    with pytest.raises(IfindHistoryError, match="IFIND_MINUTE_RANGE_INVALID"):
        parse_ifind_minute_response(json.dumps(minute()).encode(), symbol=SYMBOL, start=START, end=END,
                                   retrieved_at="2026-10-31T02:30:01Z")


@pytest.mark.parametrize("stage", ["before", "search", "minute"])
def test_revision_change_cannot_start_or_publish_old_selected_chart(revision_store, monkeypatch, stage):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    other = DataSourceSettings(store.root, profile_lease=lease)
    def rotate(point):
        if point == stage: save_source(other, "controlled-rotated")
    calls = transport(monkeypatch, lease, rotate=rotate)
    if stage == "before": save_source(other, "controlled-rotated")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        reader(store, lease, expected_source_revision=revision)
    assert calls == {"before": [], "search": ["search"], "minute": ["search", "minute"]}[stage]


def test_changed_candidate_is_not_minute_fallback(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = transport(monkeypatch, lease, search=entities("600000.SH", "其他证券"))
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SECURITY_SELECTION_MISMATCH"):
        reader(store, lease)
    assert calls == ["search"]


@pytest.mark.parametrize("prices,code", [(minute("600000.SH"), "IFIND_RESPONSE_SYMBOL_MISMATCH"),
    (minute(time="2026-10-31 10:31:00"), "IFIND_DATE_OUT_OF_RANGE"),
    ({"errorcode": -1, "errmsg": "permission denied"}, "IFIND_PERMISSION_DENIED")])
def test_minute_identity_range_and_permission_failure_never_produces_bars(revision_store, monkeypatch, prices, code):
    store, _, lease = revision_store
    save_source(store)
    calls = transport(monkeypatch, lease, prices=prices)
    result = reader(store, lease)
    assert result["rows"] == [] and result["source"]["status"] == code
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(END))
    with pytest.raises(MarketTerminalError, match=code):
        terminal.read(SYMBOL, interval="1m", provider_id="IFIND", ifind_security_query=QUERY,
                      ifind_history_reader=lambda *a, **k: result)
    assert calls == ["search", "minute"] and terminal._cache == {}


def test_invalid_modes_query_and_forged_security_stop_at_original_boundary(revision_store):
    store, _, lease = revision_store
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(END))
    for options in ({"interval": "1d", "provider_id": "IFIND"},
                    {"interval": "1m", "provider_id": "EFINANCE"},
                    {"interval": "1m", "provider_id": "IFIND", "ifind_history_mode": "LOCAL_HISTORY"}):
        with pytest.raises(MarketTerminalError, match="MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED"):
            terminal.read(SYMBOL, ifind_security_query=QUERY, **options)
    with pytest.raises(ConfiguredHistoryError, match="MARKET_IFIND_SECURITY_QUERY_UNSUPPORTED"):
        read_ifind_chart_history(SYMBOL, interval="1d", start="2026-10-30", end="2026-10-31",
            profile_root=store.root, profile_lease=lease, security_query=QUERY)
    with pytest.raises(MarketTerminalError, match="IFIND_SECURITY_QUERY_INVALID"):
        terminal.read(SYMBOL, interval="1m", provider_id="IFIND", ifind_security_query=" ")
    from test_ifind_market_terminal import response
    def forged(symbol, **kwargs):
        result = response(symbol, kwargs["interval"], kwargs["start"], kwargs["end"])
        result["security"] = {"query": QUERY, "symbol": "600000.SH", "name": "假选择",
                              "verification": "IFIND_GET_ENTITIES_RECHECKED"}
        return result
    with pytest.raises(MarketTerminalError, match="CONFIGURED_HISTORY_SOURCE_MISMATCH"):
        terminal.read(SYMBOL, interval="1m", provider_id="IFIND", ifind_security_query=QUERY,
                      ifind_history_reader=forged)
