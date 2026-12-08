"""The existing market route keeps explicit saved iFinD history local."""
import json
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from aq_next.data import configured_history
from aq_next.data.source_settings import DataSourceSettings
from aq_next.desktop import start_backend
from aq_next.market_terminal import MarketTerminal
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench


def test_explicit_local_history_reaches_only_bound_cold_reader(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []
    def source(symbol, *, interval, start, end, profile_root, profile_lease, source_mode):
        calls.append((symbol, interval, profile_root, profile_lease, source_mode))
        return {"observation": True}
    def terminal(_self, symbol, *, interval, limit, provider_id, ifind_history_reader, ifind_history_mode):
        assert ifind_history_mode == "LOCAL_HISTORY" and provider_id == "IFIND"
        assert ifind_history_reader(symbol, interval=interval, start="2026-01-01", end="2026-10-31", source_mode=ifind_history_mode) == {"observation": True}
        return {"source_mode":"LOCAL_HISTORY", "data": {"transport":"LOCAL_RECEIPT",
            "origin":"LOCAL_IFIND_HISTORY_UNVERIFIED", "fresh_at":None, "rights_status":"UNKNOWN",
            "model_input_authorized":False, "paper_data_eligible":False, "execution_authority":False}}
    monkeypatch.setattr(configured_history, "read_ifind_chart_history", source)
    monkeypatch.setattr(MarketTerminal, "read", terminal)
    monkeypatch.setattr(DataSourceSettings, "revision", lambda *_args: pytest.fail("cold history must not read source settings"))
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        with urlopen(server.url + "api/market-data?symbol=600000.SH&interval=1d&provider_id=IFIND&history_mode=LOCAL_HISTORY", timeout=3) as reply:
            result = json.load(reply)
        assert result["source_mode"] == "LOCAL_HISTORY"
        assert calls == [("600000.SH", "1d", profile.resolve(), lease, "LOCAL_HISTORY")]
    finally:
        server.close()
        lease.close()


@pytest.mark.parametrize("query", [
    "provider_id=IFIND&interval=1m&history_mode=LOCAL_HISTORY",
    "provider_id=EFINANCE&history_mode=LOCAL_HISTORY",
    "provider_id=IFIND&history_mode=LOCAL_HISTORY&expected_source_revision=dsr_" + "1" * 32,
    "provider_id=IFIND&history_mode=LOCAL_HISTORY&history_mode=REMOTE",
    "provider_id=IFIND&history_mode=",
])
def test_local_history_rejects_invalid_scope_before_any_reader(tmp_path, monkeypatch, query):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    called = []
    monkeypatch.setattr(MarketTerminal, "read", lambda *args, **kwargs: called.append(True))
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        with pytest.raises(HTTPError) as exc:
            urlopen(server.url + "api/market-data?" + query, timeout=3)
        assert exc.value.code == 422
        assert json.load(exc.value) == {"error":"MARKET_IFIND_HISTORY_MODE_INVALID"}
        assert called == []
    finally:
        server.close()
        lease.close()


def test_http_local_history_reads_original_receipt_without_settings_or_network(tmp_path, monkeypatch):
    from datetime import datetime
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.configured_history import configured_history_cache_path
    from test_ifind_stored_chart_history import receipt

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    path = configured_history_cache_path(profile, "IFIND")
    cache = BacktestHistoryCache(path, profile_lease=lease, provider_id="IFIND")
    cache.initialize_storage()
    cache.write_historical_fetch(receipt(), ())
    cache.close()
    before = path.read_bytes()
    original_init = MarketTerminal.__init__
    monkeypatch.setattr(MarketTerminal, "__init__", lambda self, *a, **kw: original_init(
        self, *a, wall_clock=lambda: datetime.fromisoformat("2026-10-30T15:00:00+08:00"), **kw))
    def forbidden(*_args, **_kwargs):
        pytest.fail("saved history must not open current settings or contact a provider")
    monkeypatch.setattr(configured_history, "DataSourceSettings", forbidden)
    monkeypatch.setattr(configured_history, "_default_adapter_factory", forbidden)
    server = start_backend(handler=handler_for_workbench(Workbench(profile, profile_lease=lease)))
    try:
        url = server.url + "api/market-data?symbol=600000.SH&interval=1d&provider_id=IFIND&history_mode=LOCAL_HISTORY"
        with urlopen(url, timeout=5) as reply:
            result = json.load(reply)
        assert result["source_mode"] == "LOCAL_HISTORY" and result["data"]["transport"] == "LOCAL_RECEIPT"
        assert result["bars"][0]["time"] == "2026-10-16" and result["bars"][0]["close"] == "10.5"
        assert result["bars"][0]["volume"] is None and result["quote"]["previous_close"] is None
        assert result["data"]["fresh_at"] is None and result["data"]["rights_status"] == "UNKNOWN"
        assert all(result["data"][key] is False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
        assert not server.server.market_terminal.cached_marks() and path.read_bytes() == before
    finally:
        server.close()
        lease.close()
