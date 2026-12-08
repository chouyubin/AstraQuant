"""Actual limited-source consumer with controlled dispatcher/results; no network."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import timedelta
from types import SimpleNamespace
import json

import pytest

from aq_next.paper_application import PaperApplicationError
from aq_next.research.limited_analysis import _validate_sources
from test_paper_source_refresh_worker import source_app, bounded, POINT


def pending(symbol, side="BUY", state="ACCEPTED", **extra):
    return {"state": state, "terms": {"instrument_id": symbol, "side": side,
                                     "quantity": 12345, "limit_price": "DO_NOT_SEND_PRICE"}, **extra}


def capture_analysis(case, monkeypatch, *, denied=False):
    calls, inputs = [], []
    @contextmanager
    def dispatch(**request):
        calls.append(request)
        if denied:
            raise PaperApplicationError("CONTROLLED_MODEL_PERMISSION_DENIED")
        yield SimpleNamespace(_clients_by_digest={})
    def run(**request):
        request["assert_current"]()
        inputs.append(_validate_sources(request["source_bundle"], request["account_id"], request["configuration_digest"]))
        # The real runner always returns exactly one decision record; the
        # application layer now refuses a LIMITED_ANALYSIS report without it.
        return {"status": "LIMITED_ANALYSIS", "state": "COMPLETED", "run_id": "CONTROLLED-PENDING-SCOPE",
                "trade_eligible": False, "hold_eligible": False, "orders_created": 0,
                "role_views": [], "next_research": None,
                "decisions": [{
                    "schema_id": "AQN-RESEARCH-DECISION/1",
                    "run_id": "CONTROLLED-PENDING-SCOPE",
                    "instrument": "",
                    "direction": "ABSTAIN",
                    "confidence": 0,
                    "rationale": "Controlled double: this test asserts source construction, not a model call.",
                    "key_evidence": [],
                    "invalidation": ["This double never represents a real decision."],
                    "missing_inputs": ["no model was invoked by this controlled double"],
                    "roles": [],
                    "trade_eligible": False,
                    "orders_created": 0,
                }]}
    case.resources.analysis_only_dispatcher = dispatch
    case.app._research_team_runner_factory = SimpleNamespace(record_store=None, disclosure_registry=None)
    monkeypatch.setattr("aq_next.research.limited_analysis.run_limited_analysis", run)
    return calls, inputs


def account_entry(bundle):
    return next(row for row in bundle["entries"] if row["kind"] == "ACCOUNT_SUMMARY")


def test_old_pending_security_enters_limited_sources_without_market_or_execution_authority(source_app, monkeypatch):
    case = source_app
    calls, inputs = capture_analysis(case, monkeypatch)
    ledger = case.app._runtime._ledger.snapshot()
    ledger["orders"] = {"old-buy-private-id": pending("CN.BJ.920001"),
                        "old-sell-private-id": pending("CN.BJ.920001", "SELL", "PARTIALLY_FILLED"),
                        "terminal": pending("CN.SH.600001", state="FILLED"),
                        "unknown": pending("CN.SH.600002", state="UNKNOWN"),
                        "wrong-account": pending("CN.SH.600003", account_id="other-account")}
    before = deepcopy(ledger)
    result = case.app._run_limited_analysis_if_due(bounded(), ledger, {"reasons": ["PAPER_FILL_NOT_READY"]})
    scope = result["limited_analysis"]["research_scope"]
    assert scope["selected_symbols"][0] == "CN.BJ.920001"
    assert all(symbol not in scope["selected_symbols"] for symbol in ("CN.SH.600001", "CN.SH.600002", "CN.SH.600003"))
    entry = account_entry(inputs[0])
    assert entry["value"]["pending_orders"] == [{"instrument_id": "CN.BJ.920001", "buy_order_count": 1,
        "sell_order_count": 1, "states": ["ACCEPTED", "PARTIALLY_FILLED"], "pending_direction": "MIXED"}]
    assert "PENDING_ORDER_ACCOUNT_MISMATCH" in entry["limitations"]
    sources = [row for row in inputs[0]["entries"] if row["instrument_id"] == "CN.BJ.920001"]
    assert {row["kind"] for row in sources} == {"MARKET", "FINANCIAL"}
    assert all(row["status"] != "AVAILABLE" and row["value"] is None and not row["model_input_authorized"] for row in sources)
    assert "old-buy-private-id" not in json.dumps(inputs) and "DO_NOT_SEND_PRICE" not in json.dumps(inputs)
    assert "12345" not in json.dumps(inputs)
    assert result["limited_analysis"]["trade_eligible"] is False
    assert result["limited_analysis"]["orders_created"] == 0
    assert ledger == before and len(calls) == 1


def test_pending_scope_is_deduplicated_bounded_and_rotates_without_order_mutation(source_app, monkeypatch):
    case = source_app
    _, inputs = capture_analysis(case, monkeypatch)
    ledger = case.app._runtime._ledger.snapshot()
    ledger["orders"] = {f"original-{i}": pending(f"CN.SH.{600000+i:06}", state="AWAITING_EVIDENCE") for i in range(10)}
    ledger["orders"]["second-order-same-security"] = pending("CN.SH.600000", state="UNRESOLVED")
    first = case.app._run_limited_analysis_if_due(bounded(), ledger, {"reasons": ["PAPER_FILL_NOT_READY"]})
    second = case.app._run_limited_analysis_if_due(bounded(POINT + timedelta(minutes=6)), ledger, {"reasons": ["PAPER_FILL_NOT_READY"]})
    selections = [row["limited_analysis"]["research_scope"]["selected_symbols"] for row in (first, second)]
    assert all(len(values) == 8 and len(set(values)) == 8 for values in selections)
    assert set(selections[0]) | set(selections[1]) == {f"CN.SH.{600000+i:06}" for i in range(10)}
    assert account_entry(inputs[0])["value"]["pending_orders"][0]["buy_order_count"] == 2
    assert account_entry(inputs[0])["value"]["pending_order_symbols_not_scanned"] == 2


@pytest.mark.parametrize("account", [None, "other-account"])
def test_mismatched_or_unknown_account_never_enters_dispatcher(source_app, monkeypatch, account):
    case = source_app
    calls, inputs = capture_analysis(case, monkeypatch)
    ledger = case.app._runtime._ledger.snapshot()
    ledger["account_id"] = account
    ledger["orders"] = {"private": pending("CN.BJ.920001")}
    with pytest.raises(PaperApplicationError, match="LIMITED_ANALYSIS_ACCOUNT_BINDING_INVALID"):
        case.app._run_limited_analysis_if_due(bounded(), ledger, {"reasons": ["PAPER_FILL_NOT_READY"]})
    assert calls == inputs == []


def test_pending_input_does_not_bypass_model_permission(source_app, monkeypatch):
    case = source_app
    calls, inputs = capture_analysis(case, monkeypatch, denied=True)
    ledger = case.app._runtime._ledger.snapshot()
    ledger["orders"] = {"private": pending("CN.BJ.920001")}
    with pytest.raises(PaperApplicationError, match="CONTROLLED_MODEL_PERMISSION_DENIED"):
        case.app._run_limited_analysis_if_due(bounded(), ledger, {"reasons": ["PAPER_FILL_NOT_READY"]})
    assert len(calls) == 1 and inputs == []
    assert case.app._limited_analysis_status["reason_code"] == "CONTROLLED_MODEL_PERMISSION_DENIED"
    assert case.app._limited_analysis_status["orders_created"] == 0


def test_malformed_pending_terms_never_become_model_scope():
    from aq_next.paper_application import _limited_pending_order_summary
    ledger = {"account_id": "same", "orders": {
        "bad-symbol": pending("unverified-identifier"),
        "bad-side": pending("CN.SH.600000", side="UNKNOWN"),
        "unknown-state": pending("CN.SH.600001", state=None),
    }}
    records, limitations = _limited_pending_order_summary(ledger, "same")
    assert records == {}
    assert limitations == ["PENDING_ORDER_TERMS_UNAVAILABLE"]
