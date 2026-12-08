"""CONTROLLED policy selection for data valuation, without execution authority."""
from datetime import datetime
from types import SimpleNamespace
import json

import pytest

from aq_next.data.akshare_free_market_data import AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.paper_daily_source_consumer import _bound_daily_valuation_policy
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.execution.paper_default_policy import (
    paper_default_daily_policy_from_config, paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, canonical
from test_daily_preset_configuration import _daily_body, _derive


@pytest.fixture
def valuation_policies(tmp_path, isolated_profile_lease_factory):
    body = _daily_body()
    root = paper_default_policy_from_manifest(body["daily_execution_bundle"]["policy_manifest"])
    lease = isolated_profile_lease_factory(tmp_path)
    point = datetime.fromisoformat("2026-11-04T16:00:00+08:00")
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", policies={root.policy_id: root},
        calendars={body["calendar_id"]: tuple(body["schedule"]["trading_days"])},
        clock=lambda: ClockReading(point, point, "CONTROLLED_PRESET_POLICY"),
        profile_lease=lease,
    )
    ledger.initialize(body["account_id"], body["initial_cash"], origin="PAPER_DEFAULT")

    def bind(policy):
        ledger.policies[policy.policy_id] = policy
        ledger.bind_execution_policy(
            "controlled-bind-" + policy.policy_id, ledger.snapshot()["version"],
            policy=policy, calendar_id=body["calendar_id"],
            calendar_days=body["schedule"]["trading_days"],
        )
        return policy

    bind(root)
    return SimpleNamespace(body=body, root=root, ledger=ledger, bind=bind)


@pytest.mark.parametrize("edit", ("base", "first", "successor"))
def test_original_registered_object_is_selected_for_equal_and_multiversion_risk_policies(
    valuation_policies, edit,
):
    case = valuation_policies
    target = case.body
    if edit != "base":
        target = _derive(target, {"risk_envelope": {"max_cash_fraction": "0.30"}})
    if edit == "successor":
        target = _derive(target, {"risk_envelope": {"max_position_lots": 3}}, "controlled-next-risk")
    registered = case.bind(paper_default_policy_from_manifest(
        target["daily_execution_bundle"]["policy_manifest"],
    )) if edit != "base" else case.root
    clone = paper_default_policy_from_manifest(json.loads(canonical(registered.manifest())))
    before = case.ledger.snapshot()
    assert _bound_daily_valuation_policy(case.ledger, case.root, clone) is registered
    assert case.ledger.snapshot() == before
    assert before["orders"] == {}


def test_registered_but_unbound_risk_policy_cannot_value_under_its_new_binding(valuation_policies):
    case = valuation_policies
    target = _derive(case.body, {"risk_envelope": {"max_cash_fraction": "0.30"}})
    policy = paper_default_policy_from_manifest(target["daily_execution_bundle"]["policy_manifest"])
    case.ledger.policies[policy.policy_id] = policy
    before = case.ledger.snapshot()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_DECISION_BINDING_INVALID"):
        _bound_daily_valuation_policy(case.ledger, case.root, policy)
    assert case.ledger.snapshot() == before


@pytest.mark.parametrize("change", ("source", "participation"))
def test_bound_policy_cannot_widen_the_original_source_or_capacity_contract(valuation_policies, change):
    case = valuation_policies
    sources = tuple(case.body["daily_bar_source_provider_contract_ids"])
    policy = paper_default_daily_policy_from_config(
        policy_id="CONTROLLED-FOREIGN-" + change, known_at=case.root.known_at,
        instruments=tuple(case.body["symbols"]), max_order_quantity=case.root.max_order_quantity,
        max_position_lots=2, max_cash_fraction="0.20", minimum_listing_calendar_months=12,
        daily_bar_source_provider_contract_ids=(AKSHARE_TENCENT_CONTRACT_ID,) if change == "source" else sources,
        participation_rate="0.25" if change == "participation" else "0.10",
    )
    case.bind(policy)
    before = case.ledger.snapshot()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_DECISION_BINDING_INVALID"):
        _bound_daily_valuation_policy(case.ledger, case.root, policy)
    assert case.ledger.snapshot() == before
