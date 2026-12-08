from __future__ import annotations

from dataclasses import replace
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from threading import Thread
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pytest

from aq_next.contracts import ActionBias, Mode, PaperLedger, PreTradeDecision, PreTradeStatus, RiskDecision, RiskStatus
from aq_next.execution.pretrade import PreTradeValidator
from aq_next.execution.proposal import ProposalBuilder
from aq_next.execution.risk import DeterministicRisk
from aq_next.providers.openai_compatible import ConnectionStatus, LLMProviderConfig, OpenAICompatibleProvider
from aq_next.providers.settings import LLMSettingsStore
from aq_next.research.engine import TradingAgentsResearchAdapter
from aq_next.research.replay_provider import LocalReplayProvider
from aq_next.research.tradingagents_runner import TradingAgentsGraphRunner
from aq_next.service import AstraQuantNextService


class FakeLLMHandler(BaseHTTPRequestHandler):
    calls = []
    models = {"quick-model", "deep-model"}
    auth_required = False
    # Not every OpenAI-compatible endpoint exposes a model directory.  Set this
    # False to model one that answers 404 on GET /models.
    models_available = True

    def log_message(self, *_args):
        pass

    def _reply(self, status, payload):
        raw = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        if self.auth_required and self.headers.get("Authorization") != "Bearer test-key":
            return self._reply(401, {"error": "unauthorized"})
        if self.path.endswith("/models"):
            if not self.models_available:
                return self._reply(404, {})
            return self._reply(200, {"data": [{"id": name} for name in sorted(self.models)]})
        return self._reply(404, {})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        FakeLLMHandler.calls.append(json.loads(self.rfile.read(length) or b"{}"))
        return self._reply(200, {"choices": [{"message": {"content": "structured answer"}}]})


@pytest.fixture()
def fake_llm_url():
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeLLMHandler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}/v1"
    finally:
        server.shutdown()
        server.server_close()


def _open_service(profile, isolated_profile_lease_factory):
    """Open the legacy service on a test-owned profile with a real lease.

    ``AstraQuantNextService`` binds every store it owns to one lease and
    refuses to guess one, so the test has to hand over the same object it
    would hand over in production.  Reopening the same profile reuses the
    cached lease from the factory, which is what a restart does.
    """
    return AstraQuantNextService(
        profile, profile_lease=isolated_profile_lease_factory(profile),
    )


def test_openai_compatible_provider_connection_and_completion(fake_llm_url):
    config = LLMProviderConfig(provider_type="openai-compatible", base_url=fake_llm_url, quick_model="quick-model", deep_model="deep-model", timeout=2, max_retries=0)
    provider = OpenAICompatibleProvider(config, "test-key")
    result = provider.test_connection()
    assert result.status is ConnectionStatus.CONNECTED
    assert provider.complete([{"role": "user", "content": "hello"}]) == "structured answer"
    assert FakeLLMHandler.calls[-1]["model"] == "quick-model"


def test_openai_compatible_provider_supports_keyless_local_endpoint(fake_llm_url):
    config = LLMProviderConfig(provider_type="openai-compatible", base_url=fake_llm_url, quick_model="quick-model", deep_model="deep-model", timeout=2, max_retries=0)
    provider = OpenAICompatibleProvider(config)
    assert provider.test_connection().status is ConnectionStatus.CONNECTED


def test_provider_statuses(fake_llm_url):
    config = LLMProviderConfig(provider_type="openai-compatible", base_url=fake_llm_url, quick_model="missing", timeout=2, max_retries=0)
    assert OpenAICompatibleProvider(config, "test-key").test_connection().status is ConnectionStatus.MODEL_NOT_FOUND
    FakeLLMHandler.auth_required = True
    try:
        config = replace(config, quick_model="quick-model")
        assert OpenAICompatibleProvider(config, "bad-key").test_connection().status is ConnectionStatus.AUTH_FAILED
    finally:
        FakeLLMHandler.auth_required = False
    unreachable = OpenAICompatibleProvider(config, "test-key", opener=lambda *_args, **_kwargs: (_ for _ in ()).throw(URLError("offline")))
    assert unreachable.test_connection().status is ConnectionStatus.UNREACHABLE


def test_llm_settings_never_expose_secret(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "profile"
    store = LLMSettingsStore(
        profile, profile_lease=isolated_profile_lease_factory(profile),
    )
    public = store.save({"provider_type": "openai-compatible", "base_url": "http://127.0.0.1:1/v1", "api_key": "secret-value"})
    assert public["api_key_set"] is True
    assert "secret-value" not in json.dumps(public)
    assert "secret-value" not in (tmp_path / "profile" / "settings.json").read_text()
    assert "secret-value" not in (tmp_path / "profile" / "history.jsonl").read_text() if (tmp_path / "profile" / "history.jsonl").exists() else True
    store.save({"api_key": ""})
    assert store.api_key() == "secret-value"


def test_research_decision_adapter_fail_closed():
    adapter = TradingAgentsResearchAdapter()
    with pytest.raises(ValueError, match="MISSING"):
        adapter.from_graph_state({}, instrument_id="CN.SH.600519", dataset_revision_id="DSR-x", as_of_time="2026-09-12T15:00:00Z")
    state = {key: "ok" for key in adapter.REQUIRED_GRAPH_FIELDS}
    state["investment_debate_state"] = {"bull_history": "bull", "bear_history": "bear"}
    state["final_trade_decision"] = "Rating: REVIEW"
    with pytest.raises(ValueError, match="INVALID_ACTION"):
        adapter.from_graph_state(state, instrument_id="CN.SH.600519", dataset_revision_id="DSR-x", as_of_time="2026-09-12T15:00:00Z")


def test_tradingagents_runner_uses_generic_provider_key_and_restores_environment(monkeypatch):
    class FakeGraph:
        seen_config = None

        def __init__(self, *, config, debug):
            FakeGraph.seen_config = config
            assert os.environ["OPENAI_COMPATIBLE_API_KEY"] == "temporary-key"
            assert os.environ["OPENAI_API_KEY"] == "temporary-key"

        def propagate(self, symbol, trade_date, asset_type):
            state = {
                "company_of_interest": symbol,
                "trade_date": trade_date,
                "market_report": "technical",
                "sentiment_report": "sentiment",
                "news_report": "news",
                "fundamentals_report": "fundamentals",
                "investment_debate_state": {"bull_history": "bull", "bear_history": "bear"},
                "final_trade_decision": "BUY",
            }
            return state, "BUY"

    monkeypatch.setenv("OPENAI_COMPATIBLE_API_KEY", "old-compatible")
    monkeypatch.setenv("OPENAI_API_KEY", "old-openai")
    runner = object.__new__(TradingAgentsGraphRunner)
    runner._graph_type = FakeGraph
    runner.adapter = TradingAgentsResearchAdapter()
    decision = runner.run(
        symbol="600519.SH", trade_date="2026-09-12", instrument_id="CN.SH.600519",
        dataset_revision_id="DSR-x", as_of_time="2026-09-12T15:00:00Z",
        config={"llm_provider": "openai_compatible"}, api_key="temporary-key",
    )
    assert decision.action_bias is ActionBias.BUY
    assert FakeGraph.seen_config["llm_provider"] == "openai_compatible"
    assert os.environ["OPENAI_COMPATIBLE_API_KEY"] == "old-compatible"
    assert os.environ["OPENAI_API_KEY"] == "old-openai"


def test_legacy_real_provider_branch_cannot_bypass_budgeted_runtime(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    import aq_next.service as service_module

    class FakeRunner:
        def __init__(self, vendor_root):
            self.vendor_root = vendor_root

        def run(self, *, symbol, trade_date, instrument_id, dataset_revision_id, as_of_time, config, api_key):
            assert config["llm_provider"] == "openai_compatible"
            assert config["backend_url"] == "http://local.test/v1"
            assert api_key == ""
            state = {
                "company_of_interest": symbol,
                "trade_date": trade_date,
                "market_report": "技术分析结果",
                "sentiment_report": "情绪分析结果",
                "news_report": "新闻分析结果",
                "fundamentals_report": "基本面分析结果",
                "investment_debate_state": {"bull_history": "多头论据", "bear_history": "空头论据"},
                "final_trade_decision": "BUY",
            }
            return TradingAgentsResearchAdapter().from_graph_state(
                state,
                signal="BUY",
                instrument_id=instrument_id,
                dataset_revision_id=dataset_revision_id,
                as_of_time=as_of_time,
            )

    monkeypatch.setattr(service_module, "TradingAgentsGraphRunner", FakeRunner)
    service = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    service.llm_settings.save({"provider_type": "openai-compatible", "base_url": "http://local.test/v1", "quick_model": "quick", "deep_model": "deep"})
    with pytest.raises(RuntimeError, match="LEGACY_REAL_PROVIDER_RETIRED"):
        service.run("600519.SH", Mode.SHADOW)


def test_local_replay_covers_shanghai_and_shenzhen_a_shares(
    tmp_path, isolated_profile_lease_factory,
):
    provider = LocalReplayProvider(tmp_path / "replay")
    symbols = {item.symbol for item in provider.list_instruments()}
    assert symbols == {"600519.SH", "000001.SZ"}
    for symbol in sorted(symbols):
        service = _open_service(
            tmp_path / symbol.replace(".", "-") / "profile",
            isolated_profile_lease_factory,
        )
        result = service.run(symbol, Mode.SHADOW)
        assert result["research_decision"].instrument_id.startswith("CN.")
        assert result["trade_proposal"].instrument_id == result["research_decision"].instrument_id
        assert result["shadow_outcome"].no_submit_lock is True


def test_proposal_risk_pretrade_pass_and_reject(
    tmp_path, isolated_profile_lease_factory,
):
    service = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    decision = service.research.run("600519.SH")
    envelope = service.provider.envelope("600519.SH")
    proposal = ProposalBuilder().build(decision, account_id="paper", cash=Decimal("1000000"), reference_price=envelope.bars[-1].close)
    ledger = PaperLedger("paper", Decimal("1000000"), Decimal("1000000"), Decimal("0"), Decimal("0"), ())
    risk = DeterministicRisk().evaluate(proposal, ledger)
    assert risk.status is RiskStatus.PASS and risk.approved_quantity == 100
    pretrade = PreTradeValidator().validate(proposal, risk, current_price=envelope.bars[-1].close, bar_date=envelope.bars[-1].trade_date, dataset_revision_id=envelope.dataset_revision_id)
    assert pretrade.status is PreTradeStatus.PASS
    blocked = DeterministicRisk().evaluate(replace(proposal, risk_budget=Decimal("999999")), ledger)
    assert blocked.status is RiskStatus.BLOCK
    bad_price = replace(proposal, limit_price=envelope.bars[-1].close * Decimal("0.50"))
    good_risk = replace(risk, proposal_id=bad_price.proposal_id)
    invalid = PreTradeValidator().validate(bad_price, good_risk, current_price=envelope.bars[-1].close, bar_date=envelope.bars[-1].trade_date, dataset_revision_id=envelope.dataset_revision_id)
    assert invalid.status is PreTradeStatus.BLOCK
    stale = PreTradeValidator().validate(proposal, risk, current_price=envelope.bars[-1].close, bar_date=envelope.bars[-1].trade_date, dataset_revision_id=envelope.dataset_revision_id, data_quality_status="STALE")
    assert stale.status is PreTradeStatus.BLOCK and "DATASET_STALE" in stale.reasons


def test_golden_e2e_and_shadow_isolation(tmp_path, isolated_profile_lease_factory):
    service = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    paper = service.run("600519.SH", Mode.PAPER)
    assert paper["research_decision"].action_bias is ActionBias.BUY
    assert paper["trade_proposal"].requested_quantity == 100
    assert paper["risk"].status is RiskStatus.PASS
    assert paper["pretrade"].status is PreTradeStatus.PASS
    assert paper["fill"] is not None and paper["ledger"].positions[0].quantity == 100
    shadow = service.run("600519.SH", Mode.SHADOW)
    assert shadow["shadow_outcome"].no_submit_lock is True
    assert shadow["order"] is None and shadow["fill"] is None
    assert paper["ledger"].positions and shadow["ledger"] == paper["ledger"]


def test_session_lifecycle_and_restart(tmp_path, isolated_profile_lease_factory):
    service = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    paper = service.run("600519.SH", Mode.PAPER)
    assert paper["session"].paper_order_ids == (paper["order"].order_id,)
    assert paper["session"].paper_fill_ids == (paper["fill"].fill_id,)
    assert service.control_session("pause").status.value == "PAUSED"
    assert service.control_session("resume").status.value == "RUNNING"
    assert service.control_session("stop").status.value == "STOPPED"
    assert service.control_session("reset").status.value == "RESET"
    reopened = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    assert reopened.current_session.status.value == "RESET"
    assert reopened.repo.latest()["research_decision"]["instrument_id"] == "CN.SH.600519"
    assert reopened.paper_ledger.positions == ()


def test_paper_ledger_recovers_and_shadow_preserves_it(
    tmp_path, isolated_profile_lease_factory,
):
    service = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    paper = service.run("600519.SH", Mode.PAPER)
    before = service.paper_ledger
    reopened = _open_service(tmp_path / "profile", isolated_profile_lease_factory)
    assert reopened.paper_ledger == before
    shadow = reopened.run("600519.SH", Mode.SHADOW)
    assert shadow["ledger"] == before
    assert shadow["session"].shadow_outcome_ids == (shadow["shadow_outcome"].shadow_outcome_id,)
    assert reopened.paper_ledger == before


def test_locked_broker_and_offline_marker():
    from aq_next.execution.broker import (
        AccountBinding,
        AdapterCertificationRecord,
        AdapterManifest,
        BrokerCapabilityProfile,
        BrokerFillState,
        BrokerOrderState,
        BrokerSubmissionAck,
        ExecutionAuthorization,
        LockedBrokerAdapter,
        ReconciliationResult,
    )
    adapter = LockedBrokerAdapter()
    assert adapter.submit("BUY") == {"status": "BROKER_LOCKED", "external_call_count": 0}
    assert adapter.cancel("x") == {"status": "BROKER_LOCKED", "external_call_count": 0}
    assert adapter.profile == BrokerCapabilityProfile()
    assert adapter.manifest == AdapterManifest()
    assert adapter.certification == AdapterCertificationRecord()
    assert adapter.authorization == ExecutionAuthorization()
    assert AccountBinding().mode == "PAPER"
    assert BrokerSubmissionAck().external_call_count == 0
    assert BrokerOrderState().status == "BROKER_LOCKED"
    assert BrokerFillState().status == "BROKER_LOCKED"
    assert ReconciliationResult().external_call_count == 0


def test_web_api_health_llm_config_and_run(
    tmp_path, fake_llm_url, monkeypatch, isolated_profile_lease_factory,
):
    import aq_next.web as web

    monkeypatch.setattr(
        web, "SERVICE",
        _open_service(tmp_path / "profile", isolated_profile_lease_factory),
    )
    server = ThreadingHTTPServer(("127.0.0.1", 0), web.Handler)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    root = f"http://127.0.0.1:{server.server_port}"

    with urlopen(root + "/app.js", timeout=3) as response:
        prefix = response.read().decode().split(";", 1)[0]
        csrf = json.loads(prefix.split("=", 1)[1])

    def call(path, method="GET", payload=None):
        body = json.dumps(payload).encode() if payload is not None else None
        request = Request(root + path, data=body, headers={"Content-Type": "application/json", "X-AQN-CSRF": csrf}, method=method)
        with urlopen(request, timeout=3) as response:
            return response.status, json.loads(response.read())

    try:
        status, health = call("/health")
        assert status == 200 and health["status"] == "ready"
        status, config = call("/api/llm/config")
        assert status == 200 and config["provider_type"] == "offline-demo"
        before_config = web.SERVICE.llm_settings.public_config()
        with pytest.raises(HTTPError) as refused:
            call("/api/provider/test", "POST", {"provider_type": "openai-compatible", "base_url": fake_llm_url, "api_key": "must-not-be-saved"})
        assert refused.value.code == 422
        assert web.SERVICE.llm_settings.public_config() == before_config
        assert not web.SERVICE.llm_settings.secrets_path.exists()
        status, saved = call("/api/llm/config", "POST", {"provider_type": "openai-compatible", "base_url": fake_llm_url, "quick_model": "quick-model", "deep_model": "deep-model", "timeout": 2, "max_retries": 0, "api_key": "secret-value"})
        assert status == 200 and saved["api_key_set"] is True and "secret-value" not in json.dumps(saved)
        before_calls = len(FakeLLMHandler.calls)
        with pytest.raises(HTTPError) as denied:
            call("/api/provider/test", "POST", {})
        assert denied.value.code == 422
        assert len(FakeLLMHandler.calls) == before_calls
        call("/api/llm/config", "POST", {"provider_type": "offline-demo", "api_key": ""})
        with pytest.raises(HTTPError) as retired:
            call("/api/run", "POST", {"symbol": "600519.SH", "mode": "PAPER"})
        assert retired.value.code == 410
        assert web.SERVICE.repo.latest() is None

    finally:
        server.shutdown()
        server.server_close()
