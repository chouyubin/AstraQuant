"""CONTROLLED policy/resource fixtures; no Source, account activation or App UAT."""
from copy import deepcopy
from dataclasses import replace
import hashlib
import json

import pytest

from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_open_policy import daily_policy_manifest
from aq_next.execution.paper_default_policy import (
    paper_default_daily_policy_from_config,
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import (
    DAILY_NEXT_OPEN_TIMING, LedgerError, OrderTerms, PaperLedgerStore, canonical,
    daily_open_capability,
)


def _base_config(policy_id):
    return dict(
        policy_id=policy_id,
        known_at="2026-11-03T15:05:00+08:00",
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
    )


def _original():
    return paper_default_daily_policy_from_config(
        **_base_config("controlled-original-daily"),
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=("controlled-daily-source/1",),
    )


def _risk():
    config = _base_config("controlled-current-risk")
    config.update(
        instruments=("000001.SZ",),
        max_position_lots=4,
        max_cash_fraction="0.12",
    )
    return paper_default_policy_from_config(
        **config,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
    )


def _exit():
    return build_daily_held_exit_policy(
        original_daily_policy=_original(),
        current_risk_policy=_risk(),
        held_instrument_ids=("600000.SH",),
        policy_id="controlled-daily-exit-v1",
        calendar_id="controlled-calendar-2026",
        calendar_digest=hashlib.sha256(b"controlled-calendar").hexdigest(),
        scope_id="controlled-scope-v1",
        configuration_id="controlled-config-v1",
    )


def _sell_terms(policy, *, side="SELL"):
    return daily_order_terms(
        policy,
        instrument_id="600000.SH",
        side=side,
        quantity=100,
        target_date="2026-11-06",
        decision_at="2026-11-05T15:40:00+08:00",
        knowledge_cutoff="2026-11-05T15:35:00+08:00",
        trading_days=("2026-11-05", "2026-11-06"),
        calendar_id="controlled-calendar-2026",
        strategy_id="controlled-strategy",
        limit_price="10.00",
    )


def test_exit_manifest_roundtrip_is_strict_and_daily_10_stays_compatible():
    original = _original()
    original_manifest = json.loads(canonical(original.manifest()))
    assert original_manifest["implementation"] == "paper-default-policy/10"
    assert "daily_held_exit_only" not in original_manifest
    assert canonical(paper_default_policy_from_manifest(original_manifest).manifest()) == canonical(original_manifest)
    assert daily_open_capability(original_manifest)["source_provider_contract_ids"] == [
        "controlled-daily-source/1",
    ]

    policy = _exit()
    manifest = json.loads(canonical(policy.manifest()))
    assert manifest["implementation"] == "paper-default-policy/11"
    assert manifest["daily_held_exit_only"]["side_policy"] == "SELL_ONLY"
    assert manifest["daily_held_exit_only"]["sell_instrument_ids"] == [
        "CN.SH.600000", "CN.SZ.000001",
    ]
    assert canonical(paper_default_policy_from_manifest(deepcopy(manifest)).manifest()) == canonical(manifest)
    with pytest.raises(LedgerError):
        daily_policy_manifest(policy)

    mislabeled = deepcopy(manifest)
    mislabeled["implementation"] = "paper-default-policy/10"
    with pytest.raises(LedgerError):
        paper_default_policy_from_manifest(mislabeled)

    relabeled_side = deepcopy(manifest)
    relabeled_side["daily_held_exit_only"]["side_policy"] = "SELL_AND_BUY"
    with pytest.raises(LedgerError):
        paper_default_policy_from_manifest(relabeled_side)

    ordinary_with_exit_label = deepcopy(original_manifest)
    ordinary_with_exit_label["daily_held_exit_only"] = manifest["daily_held_exit_only"]
    with pytest.raises(LedgerError):
        paper_default_policy_from_manifest(ordinary_with_exit_label)


def test_exit_policy_rejects_every_buy_at_quantity_and_resource_boundaries():
    policy = _exit()
    for instrument_id in ("600000.SH", "000001.SZ"):
        with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_SELL_ONLY"):
            policy.validate_quantity(
                instrument_id=instrument_id, side="BUY", quantity=100,
                target_date="2026-11-06",
            )

    terms = OrderTerms(
        instrument_id="CN.SH.600000", side="BUY", quantity=100,
        target_date="2026-11-06", decision_at="2026-11-05T15:40:00+08:00",
        knowledge_cutoff="2026-11-05T15:35:00+08:00",
        policy_id=policy.policy_id, calendar_id="controlled-calendar-2026",
        strategy_id="controlled-strategy", limit_price="10.00",
        timing_policy_id=DAILY_NEXT_OPEN_TIMING,
    )
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_SELL_ONLY"):
        policy.resources(terms, {"origin": "PAPER_DEFAULT"})

    # Exercise the original Ledger's own admission contract before its later
    # clock/Source gates, with no Rootcap, account publication or readiness fake.
    ledger = object.__new__(PaperLedgerStore)
    ledger.policies = {policy.policy_id: policy}
    ledger.calendars = {"controlled-calendar-2026": ("2026-11-06",)}
    for instrument_id in ("CN.SH.600000", "CN.SZ.000001"):
        ledger_terms = replace(terms, instrument_id=instrument_id)
        with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_SELL_ONLY"):
            ledger._terms(ledger_terms, {}, policy.manifest())


def test_exit_sell_keeps_original_fees_quantity_and_t1_resource_rules():
    original = _original()
    policy = _exit()
    terms = _sell_terms(policy)
    account = {
        "origin": "PAPER_DEFAULT", "cash": "100000.00", "initial_cash": "100000.00",
        "account_id": "controlled-held-exit", "version": 0, "orders": {},
        "lots": [{
            "instrument_id": "CN.SH.600000", "quantity": 200,
            "sellable_date": "2026-11-06",
        }],
        "_read_at": "2026-11-05T15:45:00+08:00",
    }
    assert policy.fee_profiles == original.fee_profiles
    assert policy.quantity_contract_id == original.quantity_contract_id
    assert policy.max_order_quantity == original.max_order_quantity
    assert policy.validate_quantity(
        instrument_id="600000.SH", side="SELL", quantity=100,
        target_date="2026-11-06",
    ) == original.validate_quantity(
        instrument_id="600000.SH", side="SELL", quantity=100,
        target_date="2026-11-06",
    )
    assert policy.rules[0].max_position == 400
    assert policy.max_cash_fraction == "0.12"
    assert policy.resources(terms, account) == original.resources(
        replace(terms, policy_id=original.policy_id), account,
    )

    not_yet_sellable = deepcopy(account)
    not_yet_sellable["lots"][0]["sellable_date"] = "2026-11-07"
    with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
        policy.resources(terms, not_yet_sellable)
