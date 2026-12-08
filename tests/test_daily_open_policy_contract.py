"""CONTROLLED policy/resource compatibility; not a daily Ledger or source UAT."""
from copy import deepcopy
from dataclasses import replace
import json

import pytest

from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_daily_policy_from_config, paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import (
    DAILY_NEXT_OPEN_TIMING, ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_DAILY_OPEN_PARTIAL_FILL, PAPER_MINUTE_PARTICIPATION, PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE, LedgerError, OrderTerms, canonical,
    daily_open_capability, execution_timing_capability, partial_fill_capability,
    simulation_closeout_capability, simulation_closeout_settle_by,
)


def _config():
    return dict(
        policy_id="controlled-daily-policy", known_at="2026-11-03T15:05:00+08:00",
        instruments=("600000.SH",), max_order_quantity=1000,
        max_position_lots=10, max_cash_fraction="0.20",
    )


def _daily():
    return paper_default_daily_policy_from_config(
        **_config(), participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-daily-source/1",),
    )


def _terms(side):
    return OrderTerms(
        instrument_id="CN.SH.600000", side=side, quantity=100,
        target_date="2026-11-04", decision_at="2026-11-03T16:00:00+08:00",
        knowledge_cutoff="2026-11-03T15:10:00+08:00",
        policy_id="controlled-daily-policy", calendar_id="controlled-calendar",
        strategy_id="controlled-strategy", limit_price="10.00",
        timing_policy_id=DAILY_NEXT_OPEN_TIMING, fill_policy_id=PAPER_DAILY_OPEN_PARTIAL_FILL,
    )


@pytest.mark.parametrize("side", ["BUY", "SELL"])
def test_daily_resources_reuse_original_partial_financial_calculator(side):
    account = {
        "origin": "PAPER_DEFAULT", "cash": "100000.00", "initial_cash": "100000.00",
        "account_id": "controlled-daily", "version": 0, "orders": {},
        "lots": [{"instrument_id": "CN.SH.600000", "quantity": 200,
                  "sellable_date": "2026-11-04"}],
        "_read_at": "2026-11-03T16:00:00+08:00",
    }
    reference = paper_default_policy_from_config(
        **_config(), quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10", fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    )
    terms = _terms(side)
    assert _daily().resources(terms, account) == reference.resources(
        replace(terms, fill_policy_id=PAPER_PARTIAL_FILL), account,
    )


def test_daily_manifest_cold_rebuild_preserves_distinct_mode_and_waits_for_data():
    policy = _daily()
    manifest = json.loads(canonical(policy.manifest()))
    assert canonical(paper_default_policy_from_manifest(deepcopy(manifest)).manifest()) == canonical(manifest)
    assert daily_open_capability(manifest)["source_provider_contract_ids"] == ["controlled-daily-source/1"]
    assert execution_timing_capability(manifest)["policy_id"] == DAILY_NEXT_OPEN_TIMING
    assert partial_fill_capability(manifest)["policy_id"] == PAPER_DAILY_OPEN_PARTIAL_FILL
    assert simulation_closeout_capability(manifest)["cutoff_rule"] == "NO_FIXED_CONFIRMATION_DEADLINE"
    assert simulation_closeout_settle_by(manifest, "2026-11-04T09:30:00+08:00") is None
    assert not {"minute_bar_source", "configured_minute_replay", "selected_closeout_policy_id"} & manifest.keys()


@pytest.mark.parametrize("change", ["minute_policy", "high_low_touch", "authority", "fixed_cutoff"])
def test_daily_contract_cannot_be_smuggled_or_relaxed_on_restore(change):
    manifest = json.loads(canonical(_daily().manifest()))
    if change == "minute_policy":
        manifest["implementation"] = "paper-default-policy/6"
    elif change == "high_low_touch":
        manifest["daily_open_simulation"]["price_rule"] = "INTRADAY_HIGH_LOW_TOUCH"
    elif change == "authority":
        manifest["daily_open_simulation"]["execution_authority"] = True
    else:
        manifest["simulation_closeout"]["cutoff_rule"] = "AFTER_OPEN_120_SECONDS"
    with pytest.raises(LedgerError, match="PAPER_DEFAULT_POLICY_MANIFEST_INVALID"):
        paper_default_policy_from_manifest(manifest)
