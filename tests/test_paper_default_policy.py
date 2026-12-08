from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_config,
)
from aq_next.persistence.ledger import LedgerError, OrderTerms


def _policy() -> PaperDefaultPolicy:
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T17:00:00+08:00",
        instruments=("600000.SH", "000001.SZ"),
    )


def _terms(side: str = "BUY") -> OrderTerms:
    return OrderTerms(
        instrument_id="600000.SH",
        side=side,
        quantity=100,
        target_date="2026-09-15",
        decision_at="2026-09-15T10:00:00+08:00",
        knowledge_cutoff="2026-09-15T09:00:00+08:00",
        policy_id="PAPER_DEFAULT_POLICY",
        calendar_id="SSE-2026",
        strategy_id="paper-default@1",
        limit_price="10.00",
    )


def test_manifest_declares_paper_default_origin():
    policy = _policy()
    manifest = policy.manifest()
    assert manifest["implementation"] == "paper-default-policy/2"
    assert manifest["origin"] == "PAPER_DEFAULT"
    assert manifest["policy_id"] == "PAPER_DEFAULT_POLICY"
    # The fee schedule is versioned and selected by trade date, so the policy
    # carries every certified version rather than one pair of profiles.
    assert len(manifest["fee_profiles"]) == 2 * len(manifest["fee_schedule"]["versions"])


def test_resources_are_finite_and_accept_only_paper_default_account():
    policy = _policy()
    account = {
        "origin": "PAPER_DEFAULT", "cash": "10000.00", "initial_cash": "10000.00",
        "account_id": "paper-account", "version": 0, "lots": [], "orders": {},
        "_read_at": "2026-09-15T18:00:00+08:00",
    }
    requirement = policy.resources(_terms(), account)
    # 100 shares at 10.00 is 1000.00 of gross; the fee is the 5.00 commission
    # minimum plus 0.01 of transfer fee, so the bound is 1005.01.
    assert requirement.cash == Decimal("1005.01")
    assert requirement.shares == 0
    assert requirement.provenance == "PAPER_DEFAULT_FINITE_DOMAIN"
    with pytest.raises(LedgerError) as scope:
        policy.resources(_terms(), {"origin": "SYNTHETIC", "cash": "100.00"})
    assert scope.value.args[0] == "PAPER_DEFAULT_POLICY_SCOPE"


def test_event_and_fee_paths_require_observed_intraday_evidence():
    policy = _policy()
    with pytest.raises(LedgerError) as event:
        policy.validate_event(_terms(), {"origin": "PAPER_DEFAULT"})
    assert event.value.args[0] == "EVENT_BINDING_INVALID"
    evidence = {
        "origin": "OBSERVED_FREE", "instrument_id": "600000.SH", "target_date": "2026-09-15",
        "price_basis": "RAW", "policy_id": "PAPER_DEFAULT_POLICY", "available_at": "2026-09-15T10:01:00+08:00",
        "kind": "EVENT", "price": "10.00", "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED", "liquidity_basis": "TRADE", "executable_quantity": 100,
        "occurred_at": "2026-09-15T10:00:00+08:00", "event_reference": "eastmoney:600000:1",
        "timing_policy_id": "INTRADAY_QUALIFIED_MARKET_EVENT@1", "execution_policy_digest": "digest",
    }
    # The 5.00 commission minimum binds at this gross, so the fee is
    # 5.00 + 0.01 of transfer fee rather than 0.30 + 0.01.
    assert policy.fee(_terms(), Decimal("10.00"), evidence) == "5.01"
    with pytest.raises(LedgerError) as fee:
        policy.fee(_terms(), Decimal("10.00"), {})
    assert fee.value.args[0] == "EVENT_BINDING_INVALID"


def test_factory_rejects_invalid_inputs():
    with pytest.raises(LedgerError):
        paper_default_policy_from_config(
            policy_id="", known_at="2026-09-15T17:00:00+08:00", instruments=("600000.SH",)
        )
    with pytest.raises(LedgerError):
        paper_default_policy_from_config(
            policy_id="p", known_at="not-a-time", instruments=("600000.SH",)
        )
    with pytest.raises(LedgerError):
        paper_default_policy_from_config(
            policy_id="p", known_at="2026-09-15T17:00:00+08:00", instruments=()
        )
