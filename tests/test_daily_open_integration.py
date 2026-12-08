"""CONTROLLED codecs and original policy arithmetic, not source/ledger UAT."""
from dataclasses import replace
from decimal import Decimal
import hashlib
import json

import pytest

from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import (
    MAX_PARTIAL_BAR_NUMBER_DIGITS, PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
    PAPER_DAILY_OPEN_CLOSEOUT, PAPER_DAILY_VOLUME_PARTICIPATION,
    DAILY_NEXT_OPEN_TIMING, LedgerError, canonical,
)
from test_daily_open_policy_contract import _daily, _terms
from test_daily_open_simulation import _bar, _opportunity


def test_daily_bar_json_roundtrip_keeps_actual_aware_receipt():
    bar = _bar()
    payload = json.loads(json.dumps(bar.as_dict()))
    assert DailyOpenBar.from_payload(payload) == bar
    payload["received_at"] = "2026-11-06T15:05:00"
    with pytest.raises(ValueError, match="DAILY_OPEN_BAR_INVALID"):
        DailyOpenBar.from_payload(payload)


def test_equal_numeric_facts_share_fingerprint_across_source_and_text_aliases():
    first = _opportunity(_bar())
    second = _opportunity(_bar(
        open="10", high="10.2", low="9.8", close="10.100", amount_cny="10100",
        provider_contract_id="provider-b", source_row_digest="c" * 64, response_digest="d" * 64,
    ))
    assert first["capacity_identity"] == second["capacity_identity"]
    assert first["bar_fingerprint"] == second["bar_fingerprint"]
    assert first["available_capacity"] == second["available_capacity"] == 60
    assert first["source_summary"] != second["source_summary"]


@pytest.mark.parametrize("changes", [{"open": "10.001"}, {"volume": 10 ** MAX_PARTIAL_BAR_NUMBER_DIGITS}])
def test_daily_facts_keep_original_cent_grid_and_quantity_bounds(changes):
    with pytest.raises(ValueError, match="DAILY_OPEN_BAR_INVALID"):
        _bar(**changes)


def test_research_input_day_must_belong_to_original_calendar():
    with pytest.raises(ValueError, match="RESEARCH_DAY_NOT_IN_CALENDAR"):
        _opportunity(_bar(), research_day="2026-11-04")


def test_json_daily_evidence_uses_original_fee_and_preopen_decision_rule():
    policy = _daily()
    bar = _bar(provider_contract_id="controlled-daily-source/1")
    terms = replace(
        _terms("BUY"), target_date=bar.trading_day,
        decision_at="2026-11-06T09:00:00+08:00", knowledge_cutoff="2026-11-06T08:59:00+08:00",
        simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
    )
    evidence = {
        "kind": "EVENT", "origin": "OBSERVED_FREE", "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_DAILY_OPEN", "price_basis": "RAW",
        "instrument_id": bar.instrument_id, "target_date": bar.trading_day,
        "policy_id": policy.policy_id, "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
        "source_evidence_contract_id": PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
        "source_provider_contract_id": bar.provider_contract_id,
        "source_volume_unit": "SHARE", "simulation_capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
        "simulation_closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
        "participation_rate": "0.10", "simulation_quantity": 100,
        "occurred_at": "2026-11-06T09:30:00+08:00", "available_at": bar.received_at.isoformat(),
        "price": bar.open, "fee_resolution": "DETERMINED", "daily_bar": bar.as_dict(),
        "execution_policy_digest": hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
    }
    policy.validate_event(terms, evidence)
    assert policy.fee(terms, Decimal("10.00"), evidence) == "5.01"
    with pytest.raises(LedgerError, match="EVENT_BINDING_INVALID"):
        policy.validate_event(replace(terms, decision_at="2026-11-06T09:30:00+08:00"), evidence)
