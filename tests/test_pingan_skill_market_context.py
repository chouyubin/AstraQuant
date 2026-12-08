from datetime import datetime
from threading import Barrier

import pytest

from aq_next import market_terminal, sandbox_multi_agent as team
from aq_next.local_sandbox_paper import LocalSandboxStore


class StubPingAnClient:
    def __init__(self):
        self.quote_calls = []
        self.research_calls = []
        self.parallel = Barrier(3, timeout=2)

    def query_quotes(self, symbols):
        self.quote_calls.append(symbols)
        return {"items": [
            {"code": "SZ000001", "price": 1},
            {"code": "SH600519", "price": 123.45, "change_pct": 2.3, "volume": 2000,
             "amount": 246900, "pe_ttm": 20, "pb": 2.4, "as_of": "2026-12-07T10:00:00+08:00",
             "bid1": 123.45},
        ]}

    def query_fundflow(self, symbols):
        self.research_calls.append(("fundflow", symbols))
        self.parallel.wait()
        return {"items": [{"code": "SH600519", "main_net_inflow": -1255000}]}

    def search_news(self, query, *, top_k):
        self.research_calls.append(("news", query, top_k))
        self.parallel.wait()
        raise TimeoutError("slow response")

    def search_research_reports(self, keyword, *, top_k):
        self.research_calls.append(("reports", keyword, top_k))
        self.parallel.wait()
        return [{"title": "Sample report", "content": "Quarterly summary"}]


@pytest.fixture
def pingan_stub(monkeypatch, tmp_path):
    client = StubPingAnClient()
    lease = object()

    class SavedSettings:
        credential = "example"

        def __init__(self, root, *, profile_lease):
            assert root == tmp_path and profile_lease is lease

        def pingan_skill_api_key(self):
            return self.credential

    def client_factory(*, api_key, timeout):
        assert api_key == "example"
        assert 0 < timeout <= 8
        return client

    monkeypatch.setattr(team, "DataSourceSettings", SavedSettings)
    monkeypatch.setattr(team, "PingAnSkillClient", client_factory)
    monkeypatch.setattr(market_terminal.MarketTerminal, "read", lambda *a, **kw: None)
    return client, SavedSettings, {"profile_root": tmp_path, "profile_lease": lease}


def test_fallback_is_reference_only_and_preserves_quote_fields(pingan_stub):
    client, _, profile = pingan_stub
    market = team.fetch_market_context("600519.SH", **profile)
    assert client.quote_calls == [["600519.SH"]]
    assert market["source"] == "PINGAN_SKILL_QUOTE"
    assert market["authority"] == "RESEARCH_INPUT_ONLY"
    assert market["execution_evidence"] is False
    assert market["last_price"] == "123.45"
    assert market["daily_change_pct"] == 2.3
    assert (market["volume"], market["amount"], market["pe_ttm"], market["pb"]) == (2000, 246900, 20, 2.4)
    assert "execution_quote" not in market and "bid1" not in market
    assert team._current_observation_price(market, datetime.fromisoformat(market["as_of"])) is None


def test_saved_credential_permission_and_higher_priority_gate(pingan_stub, monkeypatch):
    client, saved_settings, profile = pingan_stub
    market = team.fetch_market_context("600519.SH", **profile, allow_network=False)
    assert market["source"] == "NO_LIVE_QUOTE"
    assert team._pingan_research_brief("600519.SH", **profile, allow_network=False) == ""
    market = team.fetch_market_context(
        "600519.SH", **profile, quote_fetcher=lambda _: {"last_price": 123, "source": "PREFERRED"},
    )
    assert market["source"] == "PREFERRED"
    with monkeypatch.context() as preferred:
        preferred.setattr(market_terminal.MarketTerminal, "read", lambda *a, **kw: {
            "quote": {"last": 124}, "data": {"source_key": "PREFERRED_TERMINAL"},
        })
        assert team.fetch_market_context("600519.SH", **profile)["source"] == "PREFERRED_TERMINAL"
    saved_settings.credential = ""
    monkeypatch.setenv("PINGAN_SKILL_APIKEY", "example")
    assert team.fetch_market_context("600519.SH", **profile)["source"] == "NO_LIVE_QUOTE"
    assert team._pingan_research_brief("600519.SH", **profile, allow_network=True) == ""
    assert not client.quote_calls and not client.research_calls


def test_market_failure_falls_back_to_original_reference(pingan_stub, monkeypatch):
    client, _, profile = pingan_stub

    def unavailable(_):
        raise OSError("offline")

    monkeypatch.setattr(client, "query_quotes", unavailable)
    market = team.fetch_market_context(
        "600519.SH", **profile,
        sandbox_snapshot={"positions": [{"symbol": "600519.SH", "last_price": 110}]},
    )
    assert market["source"] == "SANDBOX_LAST_MARK"
    assert market["last_price"] == "110.00"


def test_meeting_injects_available_research_and_cannot_auto_execute(pingan_stub, tmp_path, monkeypatch):
    client, _, profile = pingan_stub
    sandbox = LocalSandboxStore(tmp_path, "pingan-test")
    sandbox.enable(initial_cash="100000.00")
    store = team.SandboxMultiAgentStore(tmp_path, "pingan-test")
    prompts, proposals = {}, []

    def model(role, system, prompt, *route):
        prompts[role] = prompt
        if role == "synthesizer":
            return {"content": 'Buy.\n```json\n{"action":"BUY","symbol":"600519.SH",'
                               '"suggested_quantity":100,"suggested_price":123.45,'
                               '"confidence":0.9,"rationale":"Review"}\n```'}
        return {"content": "Review"}

    def stage(*args, **kwargs):
        proposals.append(kwargs)
        return None, None

    monkeypatch.setattr(team, "_allows_auto_execution", lambda *a, **kw: True)
    monkeypatch.setattr(team, "_stage_decision_proposal", stage)
    result = team.run_multi_agent_meeting(
        sandbox_store=sandbox, team_store=store, **profile,
        payload={"symbol": "600519.SH", "message": "private research request", "auto_execute": True},
        llm_invoker=model, news_fetcher=lambda _: {"items": []},
    )
    assert ("fundflow", ["600519.SH"]) in client.research_calls
    assert ("news", "600519.SH", 3) in client.research_calls
    assert ("reports", "600519.SH", 3) in client.research_calls
    assert len(prompts) == 5
    assert all("-1255000" in prompt and "Sample report" in prompt for prompt in prompts.values())
    assert all("slow response" not in prompt for prompt in prompts.values())
    assert proposals and proposals[0]["should_auto_execute"] is False
    assert proposals[0]["execution_quote"] is None
    assert result["run"]["market_snapshot"]["execution_evidence"] is False
    assert result["run"]["auto_executed"] is False


def test_verified_pingan_takes_priority_in_daily_research_context(pingan_stub, monkeypatch):
    client, saved_settings, profile = pingan_stub
    saved_settings.pingan_skill_verified_api_key = lambda self: self.credential
    client.query_kline = lambda symbol, last_n=30: {
        "items": [{
            "code": "SH600519",
            "bars": [
                {"date": f"2026-12-0{d}", "open": 120 + d, "high": 122 + d, "low": 119 + d, "close": 121 + d, "volume": 1000 * d}
                for d in range(1, 7)
            ],
        }]
    }
    terminal_calls = []
    monkeypatch.setattr(
        market_terminal.MarketTerminal, "read",
        lambda *a, **kw: terminal_calls.append((a, kw)) or {"quote": {"last": 999}, "data": {"source_key": "FALLBACK"}},
    )
    market = team.fetch_market_context("600519.SH", **profile)
    assert not terminal_calls
    assert market["source"] == "PINGAN_SKILL_QUOTE"
    assert market["authority"] == "RESEARCH_INPUT_ONLY"
    assert market["execution_evidence"] is False
    assert market["last_price"] == "123.45"
    assert market["ma5"] is not None
