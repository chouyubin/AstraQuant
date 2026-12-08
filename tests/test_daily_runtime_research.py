"""CONTROLLED daily research timing/position facts; no model or source grant."""
from copy import deepcopy
from datetime import datetime
from types import SimpleNamespace

import pytest

from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_daily_open_ledger import DAYS, daily
from test_paper_daily_decision_valuation import _args, _cold_snapshot, INSTRUMENT_ID


def test_daily_execution_target_is_next_calendar_open_and_does_not_extend_research_ttl(daily):
    ledger, policy, _clock = daily
    result = SimpleNamespace(
        result_id="controlled-daily-result",
        task=SimpleNamespace(expires_at=DAYS[0] + "T16:10:00+08:00"),
        research_completed_at=DAYS[0] + "T16:01:00+08:00",
    )
    view = SimpleNamespace(
        _ledger=ledger,
        _result_snapshot_bindings={result.result_id: {"snapshot_cutoff": DAYS[0] + "T16:00:00+08:00"}},
    )
    ttl = result.task.expires_at
    ApplicationRuntime._validate_research_execution_target(
        view, result, target_date=DAYS[1], policy_id=policy.policy_id, calendar_id="controlled-calendar",
    )
    assert result.task.expires_at == ttl
    with pytest.raises(ApplicationRuntimeError, match="TARGET_BINDING_MISMATCH"):
        ApplicationRuntime._validate_research_execution_target(
            view, result, target_date=DAYS[0], policy_id=policy.policy_id, calendar_id="controlled-calendar",
        )
    result.research_completed_at = None
    with pytest.raises(ApplicationRuntimeError, match="TARGET_BINDING_MISMATCH"):
        ApplicationRuntime._validate_research_execution_target(
            view, result, target_date=DAYS[1], policy_id=policy.policy_id, calendar_id="controlled-calendar",
        )


def test_daily_weighted_research_uses_cold_previous_close_and_target_day_sellability(
    tmp_path, isolated_profile_lease_factory,
):
    snapshot = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    args = _args()
    context = {name: args[name] for name in (
        "policy", "trading_days", "knowledge_cutoff", "decision_at", "reading",
    )}
    state = {
        "account_id": "controlled-position", "version": 7, "cash": "100000.00",
        "lots": [{"instrument_id": "600000.SH", "quantity": 100, "sellable_date": "2026-09-22"}],
        "orders": {"controlled-sell": {"state": "ACCEPTED", "terms": {
            "instrument_id": "600000.SH", "side": "SELL",
        }}},
    }
    before = deepcopy(state)
    view = SimpleNamespace(_valuation_resolver=None, _phase_valuation_binding=None)
    entries, refs = ApplicationRuntime._weighted_position_evidence(
        view, snapshot, (INSTRUMENT_ID,), now=datetime.fromisoformat(args["decision_at"]),
        state=state, target_date=args["target_date"], daily_context=context,
    )
    value = entries[0]["value"]
    assert len(entries) == len(refs) == 1
    assert value["position"] == "HELD" and value["sellable"] is True
    assert value["pending_direction"] == "SELL" and value["current_weight_bps"] == 103
    assert value["mark_price_kind"] == "PREVIOUS_COMPLETE_DAILY_CLOSE"
    assert value["mark_reference_date"] == "2026-09-21"
    assert value["mark_received_at"] == "2026-09-21T16:00:00+08:00"
    assert value["mark_event_time"] == "2026-09-21T15:00:00+08:00"
    assert value["mark_valuation_purpose"] == "DAILY_DECISION_REFERENCE"
    assert not {"cash", "quantity", "order_id"} & value.keys()
    assert state == before
