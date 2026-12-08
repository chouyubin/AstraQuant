"""CONTROLLED manual/replacement valuation binding, without source qualification."""
from dataclasses import asdict
from types import SimpleNamespace

import pytest

from aq_next.persistence.ledger import LedgerError
from test_daily_open_coordinator import coordinator, marks_for
from test_daily_open_ledger import DAYS, daily, terms


def test_original_coordinator_passes_daily_admission_binding_without_changing_ledger(daily):
    store, policy, clock = daily
    seen = []

    def resolve(symbols, target, **binding):
        seen.append((symbols, target, binding))
        return marks_for(daily, symbols, target, **binding)

    owner = coordinator(
        daily, valuation_resolver=resolve,
        risk_gate=SimpleNamespace(valuation_required=lambda *, side: True),
    )
    before = store.snapshot()
    request = asdict(terms(policy))
    valuation = owner._risk_valuation("controlled-manual-risk", request, before["version"])
    symbols, target, binding = seen[0]
    assert symbols == ("CN.SH.600000",) and target == DAYS[1]
    assert binding["knowledge_cutoff"] == request["knowledge_cutoff"]
    assert binding["decision_at"] == request["decision_at"]
    assert binding["policy"] is policy and binding["trading_days"] == DAYS
    assert binding["reading"] == clock()
    assert binding["account_id"] == before["account_id"]
    assert binding["ledger_version"] == before["version"]
    assert valuation["market_input_day"] == DAYS[0]
    assert store.snapshot() == before


def test_original_coordinator_requires_daily_reference_even_when_risk_rules_do_not(daily):
    store, policy, clock = daily
    seen = []

    def resolve(symbols, target, **binding):
        seen.append((symbols, target, binding))
        return marks_for(daily, symbols, target, **binding)

    owner = coordinator(
        daily, valuation_resolver=resolve,
        risk_gate=SimpleNamespace(valuation_required=lambda *, side: False),
    )
    before = store.snapshot()
    request = asdict(terms(policy))

    valuation = owner._risk_valuation(
        "controlled-daily-reference-without-quote-rule", request, before["version"],
    )

    assert len(seen) == 1
    symbols, target, binding = seen[0]
    assert symbols == ("CN.SH.600000",) and target == DAYS[1]
    assert binding["knowledge_cutoff"] == request["knowledge_cutoff"]
    assert binding["decision_at"] == request["decision_at"]
    assert binding["policy"] is policy
    assert binding["account_id"] == before["account_id"]
    assert binding["ledger_version"] == before["version"]
    assert binding["trading_days"] == DAYS
    assert binding["reading"] == clock()
    assert valuation["market_input_day"] == DAYS[0]
    assert store.snapshot() == before


def test_daily_admission_without_original_cutoff_does_not_use_legacy_resolver(daily):
    store, policy, _clock = daily
    calls = []
    owner = coordinator(
        daily, valuation_resolver=lambda *args, **kwargs: calls.append(args),
        risk_gate=SimpleNamespace(valuation_required=lambda *, side: True),
    )
    before = store.snapshot()
    request = asdict(terms(policy))
    del request["knowledge_cutoff"]
    with pytest.raises(LedgerError, match="DAILY_DECISION_BINDING_INVALID"):
        owner._risk_valuation("controlled-missing-cutoff", request, before["version"])
    assert calls == [] and store.snapshot() == before
