import json
from datetime import datetime

import pytest

from aq_next.data.configured_history import read_ifind_chart_history
from aq_next.data.ifind_history import _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.market_terminal import MarketTerminal, MarketTerminalError


def response(symbol, interval, start, end):
    field = "timestamp" if interval == "1m" else "date"
    return {"provider_id": "IFIND", "symbol": symbol, "interval": interval,
        "rows": [{field: end, "open": 10, "high": 11, "low": 9, "close": 10.5,
                  "provider_id": "IFIND", "volume": None, "amount": None}],
        "source": {"provider_id": "IFIND", "provider_contract_id": "ifind_minute_ohlc" if interval == "1m" else "ifind_daily_history",
                   "upstream": "THS_QUANTAPI_HIGH_FREQUENCY" if interval == "1m" else "THS_QUANTAPI_CMD_HISTORY_QUOTATION",
                   "retrieved_at": "2026-10-30T07:00:10Z", "status": "AVAILABLE"},
        "missing": [{"field": "volume", "code": "IFIND_VOLUME_UNIT_UNDOCUMENTED"}],
        "paper_data_eligible": False, "execution_authority": False, "model_input_authorized": False}


@pytest.mark.parametrize("clock,expected", [("2026-10-30T02:12:45Z", "2026-10-30T10:12:00+08:00"),
    ("2026-10-30T04:15:00Z", "2026-10-30T11:30:00+08:00"),
    ("2026-10-30T09:00:00Z", "2026-10-30T15:00:00+08:00")])
def test_ifind_chart_minute_window_uses_beijing_and_unknown_liquidity(clock, expected):
    requests = []
    def reader(symbol, **kwargs):
        requests.append(kwargs)
        return response(symbol, **kwargs)
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(clock.replace("Z", "+00:00")))
    result = terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    assert requests == [{"interval": "1m", "start": "2026-10-30T09:30:00+08:00", "end": expected}]
    assert result["bars"][0]["time"] == expected
    assert result["bars"][0]["volume"] is None and result["bars"][0]["amount"] is None
    assert result["quote"]["as_of"] == expected and result["quote"]["price_basis"] == "BAR_CLOSE"
    assert all(result["quote"][field] is None for field in ("previous_close", "change", "change_pct", "volume"))
    assert result["data"]["origin"] == "OBSERVED_PROVIDER_UNVERIFIED"
    assert result["data"]["rights_status"] == "UNKNOWN" and result["data"]["volume_status"] == "UNVERIFIED"
    assert terminal._cache == {} and terminal._provider is None and terminal.cached_marks() == {}


def test_ifind_daily_projection_rebinds_every_request_without_shared_state():
    calls = []
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T15:00:00+08:00"))
    def reader(symbol, **kwargs):
        calls.append(kwargs)
        return response(symbol, **kwargs)
    first = terminal.read("600000.SH", provider_id="IFIND", ifind_history_reader=reader)
    second = terminal.read("600000.SH", provider_id="IFIND", ifind_history_reader=reader)
    assert len(calls) == 2 and first is not second
    assert calls[0]["start"] == "2025-10-30" and calls[0]["end"] == "2026-10-30"
    assert first["interval"] == "1d" and first["bars"][0]["time"] == "2026-10-30"
    assert first["quote"]["previous_close"] is None
    assert not terminal._cache and not terminal.cached_marks()
    with pytest.raises(MarketTerminalError, match="IFIND_PROFILE_BINDING_REQUIRED"):
        terminal.read("600000.SH", provider_id="IFIND")


@pytest.mark.parametrize("interval,clock,code", [("5m", "2026-10-30T15:00:00+08:00", "MARKET_IFIND_INTERVAL_UNSUPPORTED"),
    ("1w", "2026-10-30T15:00:00+08:00", "MARKET_IFIND_INTERVAL_UNSUPPORTED"),
    ("1m", "2026-10-30T09:00:00+08:00", "IFIND_MINUTE_NO_SESSION")])
def test_ifind_unsupported_windows_do_not_call_source(interval, clock, code):
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat(clock))
    def forbidden(*args, **kwargs):
        pytest.fail("source must not be called")
    with pytest.raises(MarketTerminalError, match=code):
        terminal.read("600000.SH", interval=interval, provider_id="IFIND", ifind_history_reader=forbidden)


@pytest.mark.parametrize("change,code", [("volume", "MARKET_IFIND_SOURCE_INVALID"),
    ("permission", "IFIND_PERMISSION_DENIED"), ("future", "MARKET_TIME_INVALID")])
def test_ifind_terminal_rejects_bad_evidence_without_fallback(change, code):
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T14:00:00+08:00"))
    def reader(symbol, **kwargs):
        item = response(symbol, **kwargs)
        if change == "volume": item["rows"][0]["volume"] = 0
        if change == "future": item["rows"][0]["timestamp"] = "2026-10-30T14:01:00+08:00"
        if change == "permission":
            item["rows"] = []
            item["source"]["status"] = "IFIND_PERMISSION_DENIED"
        return item
    with pytest.raises(MarketTerminalError, match=code):
        terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    assert not terminal.cached_marks()


def test_ifind_chart_real_binding_minute_fetch_is_readonly_and_rechecks_key(tmp_path, monkeypatch, isolated_profile_lease_factory):
    values = {}
    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: values.get(str(store.path), ""))
    lease = isolated_profile_lease_factory(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)
    def configure(token):
        settings.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "",
                       "credentials": {"access_token": token}})
    configure("controlled-chart-first")
    calls = []
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        calls.append(kwargs["headers"]["access_token"])
        assert url.endswith("/high_frequency")
        body = {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:00:00"],
                "table": {"open": [10], "high": [11], "low": [9], "close": [10.5]}}]}
        return _HttpReply(200, body, json.dumps(body).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T14:00:00+08:00"))
    def reader(symbol, **kwargs):
        return read_ifind_chart_history(symbol, **kwargs, profile_root=tmp_path, profile_lease=lease)
    first = terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    configure("controlled-chart-second")
    second = terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    assert first["bars"] == second["bars"] and calls == ["controlled-chart-first", "controlled-chart-second"]
    assert not (tmp_path / "minute-replay-datasets").exists() and not list(tmp_path.rglob("*.sqlite3"))
    assert not terminal._cache and terminal._provider is None
    assert "controlled-chart" not in json.dumps(second)


def test_ifind_chart_daily_provider_failure_keeps_signed_code_without_daily_query(tmp_path, monkeypatch, isolated_profile_lease_factory):
    from aq_next.data import configured_history as configured
    lease = isolated_profile_lease_factory(tmp_path)
    monkeypatch.setattr(configured, "_load_binding", lambda *args: (
        {"history_protocol": "cmd_history_quotation"}, {"access_token": "controlled-chart"}))
    class Unavailable:
        def fetch_daily(self, *args, **kwargs):
            return {"rows": [], "source": {"provider_id": "IFIND", "status": "IFIND_PERMISSION_DENIED"},
                    "missing": [{"provider_id": "IFIND", "code": "IFIND_PERMISSION_DENIED", "provider_error_code": -100}]}
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T14:00:00+08:00"))
    def reader(symbol, **kwargs):
        return read_ifind_chart_history(symbol, **kwargs, profile_root=tmp_path, profile_lease=lease,
                                       adapter_factory=lambda *args: Unavailable())
    with pytest.raises(MarketTerminalError, match="IFIND_PERMISSION_DENIED"):
        terminal.read("600000.SH", provider_id="IFIND", ifind_history_reader=reader)
    assert not terminal.cached_marks() and not list(tmp_path.rglob("*.sqlite3"))
