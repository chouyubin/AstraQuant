"""M3 tests: Tencent minute provider, multi-source minute failover, Settings priority persistence, and Agent intraday tool."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
import io
import json
from types import SimpleNamespace

import pytest

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.source_settings import (
    DEFAULT_MINUTE_SOURCE_ORDER,
    DataSourceSettings,
    normalize_minute_source_order,
)
from aq_next.data.tencent_minute_provider import (
    TENCENT_MINUTE_CONTRACT_ID,
    TENCENT_MINUTE_PROVIDER_ID,
    TENCENT_MINUTE_UPSTREAM,
    TencentMinuteAshareProvider,
)
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.market_terminal import MarketTerminal
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.sandbox_agent_tools import build_business_tools
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


SH = timezone(timedelta(hours=8))


class _FakeResponse(io.BytesIO):
    def __init__(self, payload: dict, status: int = 200):
        super().__init__(json.dumps(payload).encode("utf-8"))
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
        return False


class _FakeOpener:
    def __init__(self, payload: dict):
        self.payload = payload
        self.urls: list[str] = []

    def open(self, req, timeout=None):
        self.urls.append(req.full_url)
        return _FakeResponse(self.payload)


def _sample_tencent_1m_payload(code="sh600519", day="20261208"):
    return {
        "code": 0,
        "data": {
            code: {
                "data": {
                    "date": day,
                    "data": [
                        f"0930 1500.00 100 15000000",
                        f"0931 1503.00 220 33036000",
                        f"0932 1506.00 350 52614000",
                        f"0933 1509.00 500 75249000",
                        f"0934 1512.00 660 99441000",
                    ],
                }
            }
        },
    }


def _sample_tencent_5m_payload(code="sh600519"):
    return {
        "code": 0,
        "data": {
            code: {
                "m5": [
                    ["202612080935", "1500.00", "1505.00", "1506.00", "1499.00", "120"],
                    ["202612080940", "1505.00", "1510.00", "1512.00", "1504.00", "150"],
                    ["202612080945", "1510.00", "1515.00", "1516.00", "1509.00", "200"],
                    ["202612080950", "1515.00", "1518.00", "1520.00", "1514.00", "180"],
                ]
            }
        },
    }


def test_tencent_minute_provider_parses_1m_and_5m_safely():
    opener_1m = _FakeOpener(_sample_tencent_1m_payload())
    provider_1m = TencentMinuteAshareProvider(opener=opener_1m)
    rows_1m = provider_1m.fetch_intraday(["600519.SH"], interval="1m", limit=240)
    assert len(rows_1m) == 5
    assert rows_1m[0]["volume"] == 100 * 100  # 100 hands -> 10,000 shares
    assert rows_1m[1]["volume"] == 120 * 100  # incremental 220 - 100 hands
    assert rows_1m[-1]["close"] == Decimal("1512.00")
    assert rows_1m[-1]["provider_id"] == TENCENT_MINUTE_PROVIDER_ID
    assert rows_1m[-1]["provider_contract_id"] == TENCENT_MINUTE_CONTRACT_ID
    assert rows_1m[-1]["upstream"] == TENCENT_MINUTE_UPSTREAM
    assert provider_1m.capabilities.display is True
    assert provider_1m.capabilities.paper_confirmation is False

    opener_5m = _FakeOpener(_sample_tencent_5m_payload())
    provider_5m = TencentMinuteAshareProvider(opener=opener_5m)
    rows_5m = provider_5m.fetch_intraday(["600519.SH"], minutes=5, limit=60)
    assert len(rows_5m) == 4
    assert rows_5m[0]["open"] == Decimal("1500.00")
    assert rows_5m[0]["close"] == Decimal("1505.00")
    assert rows_5m[0]["high"] == Decimal("1506.00")
    assert rows_5m[0]["low"] == Decimal("1499.00")
    assert rows_5m[0]["volume"] == 12000


def test_market_terminal_minute_failover_chain_and_custom_order(monkeypatch):
    calls: list[str] = []

    class BrokenAkshare:
        provider_id = "akshare-tencent-sina@1.18.95"
        capabilities = SimpleNamespace(display=True, research=True, paper_confirmation=False, data_domains=("intraday_5m",), delay_label="UNKNOWN", reasons=())

        def fetch_intraday(self, *args, **kwargs):
            calls.append("AKSHARE")
            raise FreeMarketDataError("FREE_DATA_RATE_LIMITED", "sina rate limited")

    class BrokenEfinance:
        provider_id = "efinance-eastmoney@0.5.9"
        capabilities = SimpleNamespace(display=True, research=True, paper_confirmation=False, data_domains=("intraday_5m",), delay_label="UNKNOWN", reasons=())

        def fetch_intraday(self, *args, **kwargs):
            calls.append("EFINANCE")
            raise FreeMarketDataError("FREE_DATA_UPSTREAM_UNAVAILABLE", "eastmoney timeout")

    class WorkingTencent(TencentMinuteAshareProvider):
        def __init__(self):
            super().__init__(opener=_FakeOpener(_sample_tencent_5m_payload()))

        def fetch_intraday(self, *args, **kwargs):
            calls.append("TENCENT_MINUTE")
            return super().fetch_intraday(*args, **kwargs)

    monkeypatch.setattr("aq_next.market_terminal.AkshareAshareProvider", BrokenAkshare)
    monkeypatch.setattr("aq_next.market_terminal.EfinanceAshareProvider", BrokenEfinance)
    monkeypatch.setattr("aq_next.market_terminal.TencentMinuteAshareProvider", WorkingTencent)

    terminal = MarketTerminal(wall_clock=lambda: datetime(2026, 12, 8, 9, 52, tzinfo=SH))
    result = terminal.read("600519.SH", interval="5m", limit=20)
    assert calls == ["AKSHARE", "EFINANCE", "TENCENT_MINUTE"]
    assert result["data"]["source_key"] == "TENCENT_MINUTE"
    assert result["data"]["upstream"] == "TENCENT_MINUTE"
    assert result["data"]["execution_evidence"] is False
    assert result["data"]["paper_data_eligible"] is False
    assert result["data"]["minute_failover_order"] == list(DEFAULT_MINUTE_SOURCE_ORDER)
    assert len(result["bars"]) == 4

    # Custom order putting TENCENT_MINUTE first skips failing upstreams immediately
    calls.clear()
    custom = terminal.read(
        "600519.SH", interval="5m", limit=20,
        minute_source_order=["TENCENT_MINUTE", "AKSHARE", "EFINANCE"],
    )
    assert calls == ["TENCENT_MINUTE"]
    assert custom["data"]["source_key"] == "TENCENT_MINUTE"
    assert custom["data"]["minute_failover_order"] == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]


def test_source_settings_minute_order_persistence_and_public_status(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        assert settings.minute_source_order() == list(DEFAULT_MINUTE_SOURCE_ORDER)
        status0 = settings.public_status()
        assert status0["daily_priority"] == ["AKSHARE", "EFINANCE"]
        assert status0["realtime_overlay"] is None
        assert status0["pingan_minute_supported"] is False

        saved_order = settings.save_minute_source_order(["TENCENT_MINUTE", "AKSHARE", "EFINANCE"])
        assert saved_order == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]
        assert settings.minute_source_order() == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]

        # Saving another provider config must preserve custom minute_source_order
        settings.save({
            "provider_id": "PINGAN_SKILL",
            "base_url": "https://ai.stock.pingan.com",
            "timeout": 10,
            "credentials": {"api_key": "demo-pingan-key-12345"},
        })
        assert settings.minute_source_order() == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]

        rev = settings.revision("PINGAN_SKILL")["source_revision"]
        assert settings._record_pingan_verification(rev, verified=True, sample={"symbol": "600519.SH", "price": "1510.00"})
        status1 = settings.public_status()
        assert status1["pingan_verified"] is True
        assert status1["daily_priority"] == ["PINGAN_SKILL", "AKSHARE", "EFINANCE"]
        assert status1["realtime_overlay"] == "PINGAN_SKILL"
        assert status1["minute_source_order"] == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]

        with pytest.raises(ValueError, match="MINUTE_SOURCE_ORDER_INVALID"):
            normalize_minute_source_order(["UNKNOWN_SRC"])


def test_agent_get_intraday_kline_uses_failover_and_pingan_overlay(tmp_path, monkeypatch):
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        settings.save_minute_source_order(["TENCENT_MINUTE", "AKSHARE", "EFINANCE"])
        sandbox = LocalSandboxStore(tmp_path, account_id="acct-m3")
        sandbox.enable(initial_cash="100000")
        team = SandboxMultiAgentStore(tmp_path, account_id="acct-m3")

        class WorkingTencent(TencentMinuteAshareProvider):
            def __init__(self):
                super().__init__(opener=_FakeOpener(_sample_tencent_5m_payload()))

        monkeypatch.setattr("aq_next.market_terminal.TencentMinuteAshareProvider", WorkingTencent)
        terminal = MarketTerminal(wall_clock=lambda: datetime(2026, 12, 8, 9, 52, tzinfo=SH))

        class StubPingAn:
            def query_quotes(self, symbols):
                return {"items": [{"code": "600519.SH", "name": "贵州茅台", "price": "1521.50", "as_of": "2026-12-08T09:51:00+08:00"}]}

            def query_fundflow(self, symbols):
                return {"items": [{"code": "600519.SH", "main_net_inflow": 88000000}]}

        registry = build_business_tools(
            sandbox_store=sandbox,
            team_store=team,
            runtime={
                "profile_root": tmp_path,
                "profile_lease": lease,
                "market_terminal": terminal,
                "pingan_client": StubPingAn(),
            },
            payload={"message": "看看茅台5分钟走势和均价"},
            channel="weixin",
        )
        res = registry["get_intraday_kline"](symbol="600519.SH", interval="5m", limit=24)
        assert res["ok"] is True
        body = res["data"]
        assert body["minute_source"] == "TENCENT_MINUTE"
        assert body["minute_failover_order"] == ["TENCENT_MINUTE", "AKSHARE", "EFINANCE"]
        assert body["authority"] == "RESEARCH_INPUT_ONLY"
        assert body["execution_evidence"] is False
        assert body["paper_data_eligible"] is False
        assert body["vwap"] is not None
        assert body["pingan_realtime_price"] == "1521.50"
