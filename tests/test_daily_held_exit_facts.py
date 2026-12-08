"""CONTROLLED exit-policy fact parsing only, no Source or order admission."""
from dataclasses import replace
from datetime import datetime
import hashlib

import pytest

from aq_next.data.paper_daily_order_facts import DailyOrderFactsError, _bound_policy
from aq_next.execution.daily_open_evidence import build_daily_open_event_evidence
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import ClockReading, canonical
from test_daily_scope_exit_archive import _archive_inputs
from test_daily_scope_order import ROOT_DECISION, ROOT_TARGET, scope_order_env  # noqa: F401


def _facts(env):
    inputs = _archive_inputs(env)
    policy = inputs["execution_policy"]
    terms = daily_order_terms(
        policy, instrument_id=policy.rules[0].instrument_id, side="SELL",
        quantity=100, target_date=ROOT_TARGET, decision_at=ROOT_DECISION,
        knowledge_cutoff=ROOT_DECISION, trading_days=inputs["trading_days"],
        calendar_id=policy.manifest()["daily_held_exit_only"]["calendar_id"],
        strategy_id="controlled-exit-facts", limit_price="9.00",
    )
    state = {
        "policy_bindings": {policy.policy_id: canonical(policy.manifest())},
        "calendar_bindings": {terms.calendar_id: list(inputs["trading_days"])},
    }
    return policy, terms, state, inputs["trading_days"]


def test_exit_bound_facts_keep_exact_manifest_and_refuse_buy_or_changed_calendar(scope_order_env):
    policy, terms, state, _days = _facts(scope_order_env)
    manifest, parsed, digest = _bound_policy(state, terms)
    assert manifest["implementation"] == "paper-default-policy/11"
    assert canonical(parsed.manifest()) == canonical(policy.manifest())
    assert digest == hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
    with pytest.raises(DailyOrderFactsError, match="DAILY_HELD_EXIT_SELL_ONLY"):
        _bound_policy(state, replace(terms, side="BUY"))
    with pytest.raises(DailyOrderFactsError, match="DAILY_HELD_EXIT_CALENDAR_BINDING_MISMATCH"):
        _bound_policy({
            **state, "calendar_bindings": {terms.calendar_id: state["calendar_bindings"][terms.calendar_id][:-1]},
        }, terms)


def test_exit_event_facts_preserve_11_digest_and_original_daily_capacity(scope_order_env):
    policy, terms, _state, days = _facts(scope_order_env)
    point = datetime.fromisoformat(ROOT_TARGET + "T16:00:00+08:00")
    provider = policy.manifest()["daily_open_simulation"]["source_provider_contract_ids"][0]
    bar = DailyOpenBar(
        instrument_id=terms.instrument_id, trading_day=ROOT_TARGET,
        open="10.00", high="11.00", low="9.00", close="10.50",
        volume=1000, amount_cny="10000.00", provider_contract_id=provider,
        source_row_digest="a" * 64, response_digest="b" * 64,
        received_at=point, daily_bar_complete=True,
    )
    evidence = build_daily_open_event_evidence(
        bar=bar, terms=terms, policy=policy, trading_days=days,
        observed_at=ClockReading(point, point, "CONTROLLED_EXIT_FACT_CLOCK"),
    )
    assert evidence["execution_policy_digest"] == hashlib.sha256(
        canonical(policy.manifest()).encode("utf-8"),
    ).hexdigest()
    assert evidence["policy_id"] == terms.policy_id
    assert evidence["simulation_quantity"] == 100
    assert evidence["available_at"] == point.isoformat()
    assert evidence["occurred_at"] == ROOT_TARGET + "T09:30:00+08:00"
