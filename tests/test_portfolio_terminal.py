"""CONTROLLED original Ledger -> local HTTP projection -> terminal renderer.

The host supplies test readiness and a bounded synthetic clock DTO. The
financial records themselves are produced/consumed by the original Ledger.
This is neither a production PaperApplication journey nor native/natural UAT.
"""
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from http.server import ThreadingHTTPServer
import json
import os
import subprocess
from pathlib import Path
from threading import Thread
from types import SimpleNamespace
from urllib.request import urlopen
import pytest

from aq_next.data.free_market_data import DailyQuote
from aq_next.market_terminal import MarketTerminal
from aq_next.portfolio_view import indicative_portfolio
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench
from test_transaction_ledger import _ACTIVE_PROFILE_LEASE, make, terms, evidence, _store_at


@pytest.fixture(autouse=True)
def _isolated_profile_lease(tmp_path):
    """Keep this imported Ledger fixture inside the terminal test's own root."""
    with ProfileLease.acquire(tmp_path) as lease:
        token = _ACTIVE_PROFILE_LEASE.set(lease)
        try:
            yield lease
        finally:
            _ACTIVE_PROFILE_LEASE.reset(token)


def _controlled_book(path):
    store, clock = make(path)
    buy = terms(instrument_id="CN.SH.600519", quantity=50)
    orders = [store.accept(f"buy{i}", store.snapshot()["version"], buy)["order_id"] for i in range(3)]
    clock.value = "2026-09-15T16:01:00+08:00"
    for index, order in enumerate(orders):
        store.confirm(f"confirm{index}", store.snapshot()["version"], order,
                      evidence(buy, fee="99.00" if index == 2 else "5.00"))
    snapshot = store.snapshot()
    assert [snapshot["orders"][key]["state"] for key in orders] == ["FILLED", "FILLED", "NO_FILL"]
    assert snapshot["orders"][orders[2]]["result"]["fees"] == "99.00"
    assert snapshot["cash"] == "990.00"
    clock.value = "2026-09-16T09:14:00+08:00"
    sell = terms(instrument_id="CN.SH.600519", side="SELL", quantity=40, target_date="2026-09-16",
                 decision_at="2026-09-15T18:00:00+08:00", knowledge_cutoff="2026-09-15T17:00:00+08:00")
    store.accept("reserve-sell", snapshot["version"], sell)
    return store, clock


def _clock_dto(clock):
    reading = clock()
    return {"trusted": True, "provider": reading.origin,
            "reading": {"lower": reading.lower.isoformat(), "upper": reading.upper.isoformat(), "origin": reading.origin}}


class ControlledDisplayProvider:
    provider_id = "CONTROLLED_RAW_DISPLAY"

    def fetch_daily(self, symbols, *, begin, end, adjusted=False):
        assert symbols == ["600519.SH"] and adjusted is False
        return tuple(DailyQuote("CN.SH.600519", "600519", "CONTROLLED", date(2026, 9, day),
                               Decimal("10.00"), Decimal("10.20"), Decimal("9.90"), Decimal(close), 1000, "RAW")
                     for day, close in ((15, "10.00"), (16, "10.12")))


def test_original_ledger_fees_reservations_and_reopen_feed_one_display_projection(tmp_path):
    store, clock = _controlled_book(tmp_path)
    ledger = store.snapshot()
    mark = {"CN.SH.600519": {"instrument_id": "CN.SH.600519", "price": "10.12", "as_of": "2026-09-16",
                             "provider": "CONTROLLED", "cache_age_seconds": 0, "display_only": True, "execution_evidence": False}}
    view = indicative_portfolio(ledger, mark, now=datetime.fromisoformat("2026-09-16T10:00:00+08:00"),
                               clock_status=_clock_dto(clock))
    assert view["paid_fees"]["total"] == "10.00"  # Actual NO_FILL fee99 did not debit cash.
    assert len(view["positions"]) == 1 and len(view["positions"][0]["lots"]) == 2
    assert view["positions"][0]["cost"] == "1010.00"
    assert view["positions"][0]["market_value_estimate"] == "1012.00"
    assert view["positions"][0]["unrealized_pnl_estimate"] == "2.00"
    assert view["positions"][0]["available_quantity"] == 60
    assert _store_at(tmp_path / "paper.sqlite").snapshot() == ledger
    assert store.snapshot() == ledger


@contextmanager
def portfolio_serving(tmp_path, *, on_ready=None):
    """Original read handler over an isolated, original controlled Ledger.

    Shared by the Python HTTP checks and the separately owned Node runner;
    Python's audited test process never needs to launch a child process.
    """
    financial = tmp_path / "ledger"
    financial.mkdir()
    store, clock = _controlled_book(financial)
    before = store.snapshot()
    state = {"stage": "ENGINEERING_VALIDATION", "user_paper_uat": "NOT_READY", "broker_enabled": False,
             "live_enabled": False, "snapshots": [], "results": [], "resource_gaps": [], "recovery_errors": [],
             "readiness": None, "validation": None, "scheduler": None,
             "account_setup": {"status": "INITIALIZED", "can_initialize": False,
                               "account": {"account_id": before["account_id"], "initial_cash": "2000.00"}},
             "account_configuration": {"status": "CONFIGURED", "configuration": {"symbols": ["600519.SH"]}},
             "account_assembly": {"status": "NOT_ASSEMBLED"}, "model_settings": {}, "data_sources": [],
             "research_team": {"status": "NO_TEAM_RUN_YET"}}
    bench = Workbench(tmp_path, profile_lease=_ACTIVE_PROFILE_LEASE.get())
    bench.status = lambda: state | {
        "runtime": {"ledger_capability": True, "ledger": store.snapshot()},
        "application": {"status": "NOT_READY", "mode": "PAPER", "clock": _clock_dto(clock)}}
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler_for_workbench(bench))
    server.market_terminal = MarketTerminal(ControlledDisplayProvider(),
        wall_clock=lambda: datetime.fromisoformat("2026-09-16T16:30:00+08:00"))
    if on_ready is not None:
        on_ready(bench, server, store, before, financial, clock)
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}", store, before, financial
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=3)
        bench.close()


def test_original_ledger_http_projection_keeps_the_same_version_and_reopens(tmp_path):
    with portfolio_serving(tmp_path) as (url, store, before, financial):
        with urlopen(url + "/api/market-data?symbol=600519.SH&interval=1d&limit=120", timeout=3) as response:
            market = json.load(response)
        assert market["data"]["display_only"] is True
        with urlopen(url + "/api/workbench", timeout=3) as response:
            state = json.load(response)
        view = state["portfolio"]
        assert view["ledger_version"] == before["version"]
        assert view["paid_fees"] == {"status": "COMPLETE", "total": "10.00", "filled_order_count": 2}
        assert len(view["positions"]) == 1
        assert view["positions"][0]["quantity"] == 100
        assert view["positions"][0]["available_quantity"] == 60
        assert view["positions"][0]["reserved_quantity"] == 40
        assert view["positions"][0]["market_value_estimate"] == "1012.00"
        assert state["runtime"]["ledger"] == store.snapshot() == before
        assert _store_at(financial / "paper.sqlite").snapshot() == before


def test_workbench_get_reuses_issued_reference_without_acquisition_or_cached_quote_conversion(
    tmp_path, monkeypatch,
):
    from aq_next.data.paper_phase_valuation import PhaseValuationRequest
    from test_paper_phase_valuation import controlled_registry

    issued = {}
    projected = []

    def attach_phase_view(bench, _server, store, _before, _financial, clock):
        clock.value = "2026-09-16T15:07:00+08:00"
        reading = clock()
        registry, source = controlled_registry()
        state = store.snapshot()
        request = PhaseValuationRequest(
            state["account_id"], state["version"], ("CN.SH.600519",),
            "2026-09-16", "FIXED_PRICE_MATCH", "a" * 64, "b" * 64,
            "3" * 64, reading,
        )
        result = registry.issue_phase_valuation(request)
        context = {"phase_id": "FIXED_PRICE_MATCH", "result": result, "reading": reading}
        runtime = SimpleNamespace(
            phase_valuation_display_context=lambda current: (projected.append(current) or context),
        )
        bench.application = SimpleNamespace(_runtime=runtime, close=lambda: None)
        issued.update(registry=registry, source=source, result=result, request=request)

    monkeypatch.setattr("aq_next.paper_application.require_issued_paper_application", lambda app: app)
    with portfolio_serving(tmp_path, on_ready=attach_phase_view) as (url, store, before, _financial):
        with urlopen(url + "/api/market-data?symbol=600519.SH&interval=1d&limit=120", timeout=3) as response:
            assert json.load(response)["data"]["display_only"] is True
        reads_before_get = issued["source"]["reads"]
        revalidations_before_get = issued["source"]["revalidates"]
        with urlopen(url + "/api/workbench", timeout=3) as response:
            state = json.load(response)
        view = state["portfolio"]
        assert view["ledger_version"] == before["version"]
        assert view["status"] == "INDICATIVE"
        assert view["market_value_estimate"] == "1000.00"  # typed close, not cached 10.12 quote
        assert view["valuation_reference"]["price_kind"] == "OFFICIAL_CLOSE"
        assert projected and projected[-1] == issued["request"].requested_at
        assert issued["source"]["reads"] == reads_before_get
        assert issued["source"]["revalidates"] > revalidations_before_get
        assert store.snapshot() == before


def test_home_renderer_shows_reference_event_and_verification_times_over_http(tmp_path):
    with portfolio_serving(tmp_path) as (url, _store, _before, _financial):
        environment = os.environ.copy()
        environment["AQN_PORTFOLIO_HTTP_ROOT"] = url
        subprocess.run(
            ["node", "tests/test_portfolio_terminal.mjs"],
            cwd=Path(__file__).resolve().parents[1], env=environment,
            check=True, timeout=30, capture_output=True, text=True,
        )
