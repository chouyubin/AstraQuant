"""Read-only research position evidence uses the original canonical identity."""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

from aq_next.runtime import ApplicationRuntime, _fingerprint


def test_weighted_research_keeps_alias_holding_and_pending_order_visible():
    state = {"account_id": "controlled", "version": 5, "cash": "10000.00", "lots": [
        {"instrument_id": "920001.BJ", "quantity": 100, "sellable_date": "2026-10-23"},
    ], "orders": {"old-sell": {"state": "PARTIALLY_FILLED", "terms": {
        "instrument_id": "920001.BJ", "side": "SELL",
    }}}}
    before = deepcopy(state)
    observed = []

    def resolver(instruments, day):
        observed.append(instruments)
        body = {"schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": "controlled",
                "ledger_version": 5, "target_date": day, "instrument_ids": list(instruments),
                "provider_id": "CONTROLLED", "marks": [
                    {"instrument_id": symbol, "price": "10.00", "price_basis": "RAW",
                     "provider_id": "CONTROLLED", "raw_row_digest": "a" * 64,
                     "event_time": "2026-10-23T14:56:00+08:00"} for symbol in instruments]}
        return {**body, "digest": _fingerprint(body)}

    view = SimpleNamespace(_valuation_resolver=resolver, _phase_valuation_binding=None,
                           _phase_valuation_request_context=lambda *args: None)
    entries, refs = ApplicationRuntime._weighted_position_evidence(
        view, SimpleNamespace(content_hash="b" * 64), ("CN.BJ.920001",),
        now=datetime.fromisoformat("2026-10-23T14:56:00+08:00"), state=state,
        target_date="2026-10-23",
    )
    assert observed == [("CN.BJ.920001",)]
    assert len(entries) == len(refs) == 1
    assert entries[0]["value"]["position"] == "HELD"
    assert entries[0]["value"]["current_weight_bps"] == 909
    assert entries[0]["value"]["sellable"] is True
    assert entries[0]["value"]["pending_direction"] == "SELL"
    assert state == before
