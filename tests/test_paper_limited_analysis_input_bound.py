"""Controlled App projection test; no model or provider network calls."""

from contextlib import contextmanager
from datetime import datetime, timezone
from threading import RLock
from types import SimpleNamespace

import aq_next.data.equity_disclosures as disclosure
import aq_next.research.limited_analysis as limited
from aq_next.paper_application import PaperApplication
from aq_next.persistence.ledger import ClockReading


def test_oversized_news_is_excluded_without_blocking_other_analysis_inputs(monkeypatch):
    point = datetime(2026, 10, 23, 2, 0, tzinfo=timezone.utc)
    clock = ClockReading(point, point, "CONTROLLED_APP_INPUT_BOUND_CLOCK")
    large_symbol, small_symbol = "CN.SH.600000", "CN.SZ.000001"
    raw_values = {
        large_symbol: {"status": "PRESENT", "instrument_id": large_symbol,
                       "coverage": {"records": [{"body_text": "large-source-body:" + "x" * 25_000}]}},
        small_symbol: {"status": "PRESENT", "instrument_id": small_symbol,
                       "coverage": {"records": [{"title": "Small controlled disclosure", "body_text": "Kept in full."}]}},
    }
    validated = []

    class FakeRegistry:
        def resolve_coverage_result(self, symbol, cutoff, **_kwargs):
            value = raw_values[symbol]
            return SimpleNamespace(
                status="PRESENT", limitations=(), error_code=None,
                coverage=SimpleNamespace(as_dict=lambda: value["coverage"]),
                as_dict=lambda: value,
            )

        def validate_coverage(self, value, *, instrument_id, **_kwargs):
            assert value == raw_values[instrument_id]["coverage"]
            validated.append(instrument_id)

    monkeypatch.setattr(disclosure, "EquityDisclosureProviderRegistry", FakeRegistry)
    registry = FakeRegistry()
    permit, lease, dispatcher = object(), object(), object()
    captured = []

    @contextmanager
    def automatic_run():
        yield permit

    @contextmanager
    def analysis_only_dispatcher(**kwargs):
        assert kwargs["profile_lease"] is lease
        yield dispatcher

    def service(**kwargs):
        assert kwargs["dispatcher"] is dispatcher
        kwargs["assert_current"]()
        # Validate the actual App-produced bundle against the production
        # service contract instead of accepting an arbitrary spy payload.
        bundle = limited._validate_sources(
            kwargs["source_bundle"], kwargs["account_id"], kwargs["configuration_digest"],
        )
        captured.append(bundle)
        return {"status": "LIMITED_ANALYSIS", "state": "COMPLETED", "run_id": "CONTROLLED-INPUT-BOUND",
                "trade_eligible": False, "hold_eligible": False, "orders_created": 0,
                "role_views": [], "next_research": None}

    monkeypatch.setattr(limited, "run_limited_analysis", service)
    app = object.__new__(PaperApplication)
    app._lock = RLock()
    app._spec = SimpleNamespace(
        symbols=("600000.SH", "000001.SZ"), account_id="controlled-analysis-account",
        account_configuration_digest="c" * 64,
    )
    app._profile_lease = lease
    app._runtime = SimpleNamespace(_assert_emergency_stop_clear=lambda: None)
    app._scheduler = SimpleNamespace(research_window_state=lambda _clock: {"active": True})
    app._runtime_qualification_resources = SimpleNamespace(analysis_only_dispatcher=analysis_only_dispatcher)
    app._research_team_runner_factory = SimpleNamespace(
        disclosure_registry=registry, record_store=object(), _clock_ready=lambda: True, _clock=lambda: clock,
    )
    app._intervention_gate = SimpleNamespace(automatic_run=automatic_run)
    app._assert_followup_current = lambda value: value is permit or (_ for _ in ()).throw(AssertionError())
    app._limited_analysis_due = None
    app._limited_analysis_running = False
    app._limited_analysis_cursor = 0
    ledger = {
        "account_id": app._spec.account_id, "cash": "100000", "frozen_cash": "0", "version": 7,
        "lots": [{"instrument_id": large_symbol, "quantity": 100} for _ in range(1500)]
                + [{"instrument_id": small_symbol, "quantity": 50}],
    }

    result = app._run_limited_analysis_if_due(clock, ledger, {"reasons": ["CONTROLLED_NOT_QUALIFIED"]})

    assert result["status"] == "LIMITED_ANALYSIS"
    assert len(captured) == 1
    rows = captured[0]["entries"]
    news = {row["instrument_id"]: row for row in rows if row["kind"] == "NEWS_ANNOUNCEMENT"}
    assert news[large_symbol]["status"] == "NOT_PROVIDED"
    assert news[large_symbol]["value"] is None
    assert news[large_symbol]["model_input_authorized"] is False
    assert "NEWS_INPUT_EXCEEDS_ANALYSIS_BOUND" in news[large_symbol]["limitations"]
    assert news[small_symbol]["status"] == "AVAILABLE"
    assert news[small_symbol]["value"] == raw_values[small_symbol]
    assert news[small_symbol]["model_input_authorized"] is True
    account = next(row for row in rows if row["kind"] == "ACCOUNT_SUMMARY")
    assert account["status"] == "AVAILABLE"
    assert len(account["value"]["holdings"]) == 2
    quantities = {row["instrument_id"]: row["quantity"] for row in account["value"]["holdings"]}
    assert quantities == {large_symbol: 150_000, small_symbol: 50}
    assert any(row["kind"] == "MARKET" and row["status"] == "NOT_PROVIDED" for row in rows)
    assert any(row["kind"] == "FINANCIAL" and row["status"] == "NOT_PROVIDED" for row in rows)
    assert small_symbol in validated
    assert app._limited_analysis_cursor > 0
    assert app._limited_analysis_running is False
