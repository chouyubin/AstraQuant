from __future__ import annotations

from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import importlib.util
from dataclasses import replace
import json
from pathlib import Path
import sys

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.lot_rules import (
    A_SHARE_QUANTITY_CONTRACT,
    EXCHANGE_RULE_VERSION,
    quantity_rule_for,
)
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import (
    ClockReading,
    INTRADAY_MARKET_EVENT_TIMING,
    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    LedgerError,
    OrderTerms,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PaperLedgerStore,
    canonical,
)
from aq_next.research.decision_pipeline import ResearchIntent

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


DAY_1 = "2026-09-25"
DAY_2 = "2026-09-28"
SYMBOL = "688001.SH"
CALENDAR_ID = "quantity-calendar@1"
POLICY_ID = "quantity-policy@1"
JOB_PATH = "quantity-jobs.sqlite3"


class ControlledClock:
    def __init__(self, value: str):
        self.set(value)

    def set(self, value: str) -> None:
        self.value = datetime.fromisoformat(value)

    def __call__(self) -> ClockReading:
        return ClockReading(self.value, self.value, "CONTROLLED_QUANTITY_CLOCK")

    def commit_reading(self) -> ClockReading:
        return self()


def _policy(*, cap: int = 301, lots: int = 8, max_cash_fraction: str = "1.00",
            closeout: str | None = None, symbol: str = SYMBOL):
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{DAY_1}T00:00:00+08:00",
        instruments=(symbol,),
        lower="0.01",
        upper="100.00",
        max_position_lots=lots,
        max_cash_fraction=max_cash_fraction,
        simulation_closeout_policy_id=closeout,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=cap,
    )


def _profile(tmp_path: Path, *, cash: str = "100000.00", cap: int = 301,
             lots: int = 8, max_cash_fraction: str = "1.00",
             price_resolver=None, valuation_resolver=None, closeout: str | None = None,
             symbol: str = SYMBOL):
    clock = ControlledClock(f"{DAY_1}T10:00:00+08:00")
    policy = _policy(
        cap=cap, lots=lots, max_cash_fraction=max_cash_fraction, closeout=closeout,
        symbol=symbol,
    )
    calendar = (DAY_1, DAY_2)
    ledger_path = tmp_path / "paper.sqlite3"
    jobs_path = tmp_path / JOB_PATH
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path),
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar},
        clock=clock,
    )
    ledger.initialize("quantity-account", cash, origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "quantity-bind", ledger.snapshot()["version"], policy=policy,
        calendar_id=CALENDAR_ID, calendar_days=calendar,
    )
    ledger.control("quantity-resume", bound["version"], "resume")
    coordinator = PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease, price_resolver=price_resolver,
        valuation_resolver=valuation_resolver,
    )
    return policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path


def _intent(*, task: str, version: int = 1, bps: int | None = None,
            action: str = "BUY", day: str = DAY_1) -> ResearchIntent:
    return ResearchIntent(
        task_id=task,
        snapshot_id="quantity-snapshot@1",
        strategy_version="quantity-strategy@1",
        instrument_id=SYMBOL,
        action=action,
        rationale="bounded controlled quantity contract probe",
        evidence_refs=("controlled:quantity",),
        counter_evidence=("controlled fixture",),
        invalidation_conditions=("fixture ends",),
        expires_at=f"{day}T10:05:00+08:00",
        response_hash="b" * 64,
        model_origin="CONTROLLED_TEST",
        data_origin="OBSERVED_FREE",
        decision_schema_version=version,
        target_weight_bps=bps,
    )


def _valuation_resolver(ledger: PaperLedgerStore, clock: ControlledClock):
    def resolve(instruments, target_date):
        state = ledger.snapshot()
        rows = [{
            "instrument_id": instrument,
            "price": "10.00",
            "provider_id": "CONTROLLED_QUANTITY_MARKS",
            "price_basis": "RAW",
            "event_time": clock().lower.isoformat(),
            "raw_row_digest": hashlib.sha256(instrument.encode()).hexdigest(),
        } for instrument in instruments]
        body = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": target_date,
            "provider_id": "CONTROLLED_QUANTITY_MARKS",
            "clock_origin": "CONTROLLED_QUANTITY_CLOCK",
            "observed_at": clock().upper.isoformat(),
            "instrument_ids": list(instruments),
            "marks": rows,
        }
        body["digest"] = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
        return body
    return resolve


def _simulate_fill(coordinator: PaperCoordinator, ledger: PaperLedgerStore,
                   clock: ControlledClock, receipt: dict, *, price: str, at: str):
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    terms = order["terms"]
    evidence = {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": terms["instrument_id"],
        "target_date": terms["target_date"],
        "price_basis": "RAW",
        "policy_id": terms["policy_id"],
        "price": price,
        "available_at": at,
        "occurred_at": at,
        "event_reference": "controlled-quantity@" + at,
        "timing_policy_id": terms["timing_policy_id"],
        "execution_policy_digest": order["execution_policy_digest"],
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": 10_000,
        "source_volume": 10_000,
        "source_provider": "CONTROLLED_QUANTITY_PROVIDER",
        "source_quote_hash": hashlib.sha256(at.encode()).hexdigest(),
        "source_quote_time": at,
        "fee_resolution": "DETERMINED",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
    }
    clock.set((datetime.fromisoformat(at) + timedelta(minutes=1)).isoformat())
    return coordinator.confirm("confirm-" + receipt["order_id"], receipt["order_id"], evidence)


def _reopen(ledger_path: Path, jobs_path: Path, policy, calendar, clock):
    restored_policy = paper_default_policy_from_manifest(
        json.loads(canonical(policy.manifest()))
    )
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path),
        policies={restored_policy.policy_id: restored_policy},
        calendars={CALENDAR_ID: calendar},
        clock=clock,
    )
    coordinator = PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease)
    return ledger, coordinator


@pytest.mark.parametrize(
    "instrument,board,buy_min,buy_step,limit_max,closing_max",
    [
        ("600000.SH", "SH_MAIN", 100, 100, 1_000_000, 1_000_000),
        ("000001.SZ", "SZ_MAIN", 100, 100, 1_000_000, 1_000_000),
        ("300750.SZ", "CHINEXT", 100, 100, 300_000, 1_000_000),
        ("688001.SH", "STAR", 200, 1, 100_000, 1_000_000),
    ],
)
def test_dated_quantity_registry_separates_exchange_minimum_step_and_maximum(
    instrument, board, buy_min, buy_step, limit_max, closing_max,
):
    limit = quantity_rule_for(instrument, DAY_1)
    closing = quantity_rule_for(instrument, DAY_1, order_kind="CLOSING_PRICE")

    assert limit.contract_id == A_SHARE_QUANTITY_CONTRACT
    assert limit.rule_version == EXCHANGE_RULE_VERSION
    assert limit.effective_from == "2026-07-06"
    assert (limit.board, limit.buy_minimum, limit.buy_step) == (board, buy_min, buy_step)
    assert (limit.maximum, closing.maximum) == (limit_max, closing_max)


@pytest.mark.parametrize(
    "instrument,target_date,code",
    [
        ("688001.SH", "2026-07-05", "EXCHANGE_RULE_VERSION_NOT_CERTIFIED"),
        ("688001.SZ", DAY_1, "INSTRUMENT_MARKET_NOT_SUPPORTED"),
        ("430047.SH", DAY_1, "INSTRUMENT_MARKET_NOT_SUPPORTED"),
        ("600000.BJ", DAY_1, "INSTRUMENT_MARKET_NOT_SUPPORTED"),
    ],
)
def test_dated_quantity_registry_fails_closed_for_unsupported_date_or_market(
    instrument, target_date, code,
):
    with pytest.raises(LedgerError) as failure:
        quantity_rule_for(instrument, target_date)
    assert failure.value.code == code


def test_dated_quantity_registry_accepts_both_canonical_and_config_symbol_forms():
    assert quantity_rule_for("CN.SH.688001", DAY_1) == quantity_rule_for(SYMBOL, DAY_1)


def test_dated_bse_quantity_rule_uses_one_share_steps_and_rejects_deferred_paf():
    rule = quantity_rule_for("430047.BJ", DAY_1)

    assert rule == quantity_rule_for("CN.BJ.430047", DAY_1)
    assert (rule.board, rule.effective_from, rule.buy_minimum, rule.buy_step) == (
        "BSE", "2026-07-06", 100, 1,
    )
    assert (rule.sell_minimum, rule.maximum) == (100, 1_000_000)
    assert rule.source == "https://www.bse.cn/jygl_list/200028217.html"
    with pytest.raises(LedgerError) as deferred:
        quantity_rule_for("430047.BJ", DAY_1, order_kind="CLOSING_PRICE")
    assert deferred.value.code == "ORDER_KIND_NOT_SUPPORTED"


def test_old_policy_manifests_remain_byte_identical_and_all_v5_closeouts_restore(tmp_path):
    baseline_path = (
        Path(__file__).resolve().parents[1]
        / "build" / "autonomous-paper-20261004-d0-d1" / "before"
        / "src" / "aq_next" / "execution" / "paper_default_policy.py"
    )
    spec = importlib.util.spec_from_file_location("quantity_policy_before", baseline_path)
    assert spec is not None and spec.loader is not None
    baseline = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = baseline
    spec.loader.exec_module(baseline)

    for closeout in (None, LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
                     PAPER_SIMULATED_COMMIT_DEADLINE):
        before = baseline.paper_default_policy_from_config(
            policy_id="old-manifest@1", known_at=f"{DAY_1}T00:00:00+08:00",
            instruments=("600000.SH",), simulation_closeout_policy_id=closeout,
        )
        current = paper_default_policy_from_config(
            policy_id="old-manifest@1", known_at=f"{DAY_1}T00:00:00+08:00",
            instruments=("600000.SH",), simulation_closeout_policy_id=closeout,
        )
        old_bytes = canonical(before.manifest())
        current_bytes = canonical(current.manifest())
        assert current_bytes == old_bytes
        persisted = json.loads(current_bytes)
        assert canonical(paper_default_policy_from_manifest(persisted).manifest()) == old_bytes

    for closeout in (None, LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
                     PAPER_SIMULATED_COMMIT_DEADLINE):
        current = _policy(closeout=closeout)
        manifest_bytes = canonical(current.manifest())
        assert current.manifest()["implementation"] == "paper-default-policy/5"
        persisted = json.loads(manifest_bytes)
        assert canonical(paper_default_policy_from_manifest(persisted).manifest()) == manifest_bytes


@pytest.mark.parametrize(
    "closeout",
    [None, LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE, PAPER_SIMULATED_COMMIT_DEADLINE],
)
def test_v5_closeout_terms_and_accepted_receipt_recover_atomically(tmp_path, closeout):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _profile(
        tmp_path, cap=301, closeout=closeout,
    )
    receipt = coordinator.submit_manual_order(
        command_key="closeout-" + (closeout or "none"), instrument_id=SYMBOL,
        side="BUY", quantity=201, limit_price="10.00", target_date=DAY_1,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    persisted_terms = order["terms"]
    assert persisted_terms.get("simulation_closeout_policy_id") == closeout
    if closeout is None:
        assert "settle_by" not in persisted_terms
    else:
        assert isinstance(persisted_terms.get("settle_by"), str)

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    recovered_order = reopened.snapshot()["orders"][receipt["order_id"]]
    assert recovered_order["terms"] == persisted_terms
    assert recovered.reconcile_manual_order("closeout-" + (closeout or "none"))["receipt"] == receipt


def test_v5_policy_keeps_exchange_step_separate_from_single_order_risk_cap():
    policy = _policy(cap=301, lots=4)
    rule = policy.rule_for_instrument(SYMBOL)

    assert policy.manifest()["implementation"] == "paper-default-policy/5"
    assert policy.manifest()["quantity_contract"] == {
        "contract_id": A_SHARE_QUANTITY_CONTRACT,
        "rule_version": EXCHANGE_RULE_VERSION,
        "max_order_quantity": 301,
    }
    assert (rule.buy_step, rule.max_quantity, rule.max_position) == (1, 301, 800)


@pytest.mark.parametrize("quantity", [201, 299, 301])
def test_manual_v5_accepts_legal_star_quantities_and_recovers_ledger_receipts(
    tmp_path, quantity,
):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _profile(tmp_path)
    receipt = coordinator.submit_manual_order(
        command_key=f"manual-{quantity}", instrument_id=SYMBOL, side="BUY",
        quantity=quantity, limit_price="10.00", target_date=DAY_1,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )

    state = ledger.snapshot()
    order = state["orders"][receipt["order_id"]]
    assert receipt["state"] == "ACCEPTED"
    assert order["terms"]["quantity"] == quantity
    assert state["cash"] == "100000.00"
    assert Decimal(state["available_cash"]) < Decimal(state["cash"])
    assert Decimal(state["cash"]) - Decimal(state["available_cash"]) > Decimal(quantity * 10)

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert reopened.snapshot()["orders"][receipt["order_id"]]["terms"]["quantity"] == quantity
    assert recovered.reconcile_manual_order(f"manual-{quantity}")["receipt"] == receipt


def test_bse_limit_buy_sell_uses_policy_coordinator_fill_and_recovery_chain(tmp_path):
    symbol = "430047.BJ"
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _profile(
        tmp_path, cap=301, lots=4, symbol=symbol,
    )
    assert policy.rule_for_instrument("CN.BJ.430047").buy_step == 1
    restored_policy = paper_default_policy_from_manifest(
        json.loads(canonical(policy.manifest()))
    )
    assert canonical(restored_policy.manifest()) == canonical(policy.manifest())

    bought = coordinator.submit_manual_order(
        command_key="bse-limit-buy", instrument_id=symbol, side="BUY", quantity=201,
        limit_price="10.00", target_date=DAY_1, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert recovered.reconcile_manual_order("bse-limit-buy")["receipt"] == bought
    buy_fill = _simulate_fill(
        recovered, reopened, clock, bought, price="10.00", at=f"{DAY_1}T10:01:00+08:00",
    )
    assert buy_fill["state"] == "FILLED"
    assert sum(lot["quantity"] for lot in reopened.snapshot()["lots"]) == 201
    with pytest.raises(LedgerError) as t1:
        recovered.submit_manual_order(
            command_key="bse-t1-sell-block", instrument_id=symbol, side="SELL", quantity=100,
            limit_price="10.00", target_date=DAY_1, policy_id=POLICY_ID,
            calendar_id=CALENDAR_ID,
        )
    assert t1.value.code == "INSUFFICIENT_SELLABLE"

    clock.set(f"{DAY_2}T10:00:00+08:00")
    first_sell = coordinator.submit_manual_order(
        command_key="bse-limit-sell-100", instrument_id=symbol, side="SELL", quantity=100,
        limit_price="10.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    first_sell_fill = _simulate_fill(
        coordinator, ledger, clock, first_sell, price="10.00", at=f"{DAY_2}T10:01:00+08:00",
    )
    assert first_sell_fill["state"] == "FILLED"
    assert Decimal(first_sell_fill["result"]["fees"]) > 0
    second_sell = coordinator.submit_manual_order(
        command_key="bse-limit-sell-100-again", instrument_id=symbol, side="SELL", quantity=100,
        limit_price="10.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    assert _simulate_fill(
        coordinator, ledger, clock, second_sell, price="10.00", at=f"{DAY_2}T10:03:00+08:00",
    )["state"] == "FILLED"
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 1
    tail_sell = coordinator.submit_manual_order(
        command_key="bse-limit-sell-final-tail", instrument_id=symbol, side="SELL", quantity=1,
        limit_price="10.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    assert _simulate_fill(
        coordinator, ledger, clock, tail_sell, price="10.00", at=f"{DAY_2}T10:05:00+08:00",
    )["state"] == "FILLED"

    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 0
    assert Decimal(ledger.snapshot()["cash"]) < Decimal("100000.00")
    recovered_ledger, recovered_coordinator = _reopen(
        ledger_path, jobs_path, policy, calendar, clock,
    )
    assert recovered_coordinator.reconcile_manual_order("bse-limit-buy")["receipt"] == bought
    assert recovered_ledger.snapshot()["orders"][tail_sell["order_id"]]["state"] == "FILLED"


def test_manual_v5_rejects_below_minimum_before_resource_bound_and_above_risk_cap(tmp_path):
    _policy_value, ledger, coordinator, _clock, *_ = _profile(tmp_path)
    before = ledger.snapshot()

    with pytest.raises(LedgerError) as low:
        coordinator.submit_manual_order(
            command_key="manual-below-star-minimum", instrument_id=SYMBOL,
            side="BUY", quantity=199, limit_price="10.00", target_date=DAY_1,
            policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        )
    assert low.value.code == "QUANTITY_BELOW_EXCHANGE_MINIMUM"

    with pytest.raises(LedgerError) as high:
        coordinator.submit_manual_order(
            command_key="manual-above-risk-cap", instrument_id=SYMBOL,
            side="BUY", quantity=302, limit_price="10.00", target_date=DAY_1,
            policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        )
    assert high.value.code == "QUANTITY_LIMIT_INVALID"
    assert ledger.snapshot() == before


def test_v1_policy_coordinator_sizes_to_v5_risk_cap_and_replays_the_exact_receipt(tmp_path):
    policy, ledger, _coordinator, clock, calendar, ledger_path, jobs_path = _profile(
        tmp_path, price_resolver=lambda *_: "10.00",
    )
    coordinator = PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease, price_resolver=lambda *_: "10.00",
    )
    intent = _intent(task="v1-quantity-cap")
    version = ledger.snapshot()["version"]
    receipt = coordinator.submit_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )

    order = ledger.snapshot()["orders"][receipt["order_id"]]
    assert receipt["state"] == "ACCEPTED"
    assert order["terms"]["quantity"] == 301
    assert Decimal(ledger.snapshot()["cash"]) - Decimal(ledger.snapshot()["available_cash"]) > Decimal("3010.00")

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert recovered.reconcile_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    ) == receipt
    assert reopened.snapshot()["orders"][receipt["order_id"]]["terms"]["quantity"] == 301


def test_v2_weight_sizing_uses_v5_minimum_step_cap_and_replays_receipt(tmp_path):
    policy, ledger, _coordinator, clock, calendar, ledger_path, jobs_path = _profile(tmp_path)
    coordinator = PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease, valuation_resolver=_valuation_resolver(ledger, clock),
    )
    intent = _intent(task="v2-quantity-299", version=2, bps=299)
    version = ledger.snapshot()["version"]
    receipt = coordinator.submit_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )

    order = ledger.snapshot()["orders"][receipt["order_id"]]
    assert receipt["state"] == "ACCEPTED"
    assert order["terms"]["quantity"] == 299
    assert receipt["sizing"]["planned_quantity"] == 299
    assert Decimal(ledger.snapshot()["cash"]) - Decimal(ledger.snapshot()["available_cash"]) > Decimal("2990.00")

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert recovered.reconcile_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    ) == receipt
    assert reopened.snapshot()["orders"][receipt["order_id"]]["terms"]["quantity"] == 299


@pytest.mark.parametrize("version", [1, 2])
def test_v1_v2_exit_sell_accept_fill_fees_and_recover_under_v5(tmp_path, version):
    policy, ledger, manual, clock, calendar, ledger_path, jobs_path = _profile(
        tmp_path, cap=301, lots=4,
    )
    bought = manual.submit_manual_order(
        command_key=f"auto-sell-buy-v{version}", instrument_id=SYMBOL, side="BUY",
        quantity=201, limit_price="10.00", target_date=DAY_1,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    buy_fill = _simulate_fill(
        manual, ledger, clock, bought, price="10.00", at=f"{DAY_1}T10:01:00+08:00",
    )
    assert buy_fill["state"] == "FILLED"
    clock.set(f"{DAY_2}T10:00:00+08:00")

    coordinator = PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease, price_resolver=lambda *_: "10.00",
        valuation_resolver=_valuation_resolver(ledger, clock),
    )
    intent = _intent(
        task=f"v{version}-quantity-exit", version=version,
        bps=0 if version == 2 else None, action="EXIT", day=DAY_2,
    )
    version_before = ledger.snapshot()["version"]
    receipt = coordinator.submit_intent(
        intent, target_date=DAY_2, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version_before, decision_at=f"{DAY_2}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_2}T09:58:00+08:00",
    )
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    assert receipt["state"] == "ACCEPTED"
    assert order["terms"]["side"] == "SELL"
    assert order["terms"]["quantity"] == 201
    assert order["terms"]["quantity"] <= policy.max_order_quantity

    sell_fill = _simulate_fill(
        coordinator, ledger, clock, receipt, price="9.95", at=f"{DAY_2}T10:01:00+08:00",
    )
    assert sell_fill["state"] == "FILLED"
    assert Decimal(sell_fill["result"]["fees"]) > 0
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 0

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert recovered.reconcile_intent(
        intent, target_date=DAY_2, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version_before, decision_at=f"{DAY_2}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_2}T09:58:00+08:00",
    ) == receipt
    recovered_fill = reopened.snapshot()["orders"][receipt["order_id"]]
    assert recovered_fill["state"] == "FILLED"
    assert recovered_fill["result"]["fees"] == sell_fill["result"]["fees"]


def test_v5_replace_rejects_below_minimum_buy_and_illegal_star_sell_without_ledger_mutation(
    tmp_path,
):
    policy, ledger, coordinator, clock, _calendar, *_ = _profile(tmp_path, cap=301, lots=4)
    bought = coordinator.submit_manual_order(
        command_key="replace-v5-buy", instrument_id=SYMBOL, side="BUY", quantity=201,
        limit_price="10.00", target_date=DAY_1, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    original_buy = OrderTerms(**ledger.snapshot()["orders"][bought["order_id"]]["terms"])
    before = ledger.snapshot()
    with pytest.raises(LedgerError) as low:
        coordinator.replace_order(
            "replace-v5-buy-low", bought["order_id"], replace(original_buy, quantity=199),
        )
    assert low.value.code == "QUANTITY_BELOW_EXCHANGE_MINIMUM"
    assert ledger.snapshot() == before

    buy_fill = _simulate_fill(
        coordinator, ledger, clock, bought, price="10.00", at=f"{DAY_1}T10:01:00+08:00",
    )
    assert buy_fill["state"] == "FILLED"
    clock.set(f"{DAY_2}T10:00:00+08:00")
    sold = coordinator.submit_manual_order(
        command_key="replace-v5-sell", instrument_id=SYMBOL, side="SELL", quantity=200,
        limit_price="11.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    original_sell = OrderTerms(**ledger.snapshot()["orders"][sold["order_id"]]["terms"])
    before = ledger.snapshot()
    with pytest.raises(LedgerError) as odd:
        coordinator.replace_order(
            "replace-v5-sell-low", sold["order_id"], replace(original_sell, quantity=1),
        )
    assert odd.value.code == "SELL_LOT_CONSTRAINT"
    assert ledger.snapshot() == before


@pytest.mark.parametrize("version", [1, 2])
def test_fee_bound_that_funds_only_199_shares_never_creates_an_illegal_minimum_order(
    tmp_path, version,
):
    policy, ledger, _coordinator, clock, _calendar, _ledger_path, jobs_path = _profile(
        tmp_path, cash="2010.00", cap=201, lots=4,
        max_cash_fraction="1.00", price_resolver=lambda *_: "10.00",
    )
    coordinator = PaperCoordinator(
        ledger,
        jobs_path, profile_lease=ledger.profile_lease,
        price_resolver=lambda *_: "10.00",
        valuation_resolver=_valuation_resolver(ledger, clock),
    )
    intent = _intent(
        task=f"fee-bound-v{version}", version=version,
        bps=10_000 if version == 2 else None,
    )
    version_before = ledger.snapshot()["version"]
    kwargs = dict(
        target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=version_before, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    if version == 1:
        with pytest.raises(LedgerError) as failure:
            coordinator.submit_intent(intent, **kwargs)
        assert failure.value.code == "NO_AFFORDABLE_QUANTITY"
    else:
        outcome = coordinator.submit_intent(intent, **kwargs)
        assert outcome["state"] == "NO_ORDER"
        assert outcome["reason"] == "FEE_LIMIT"
    assert ledger.snapshot()["version"] == version_before
    assert ledger.snapshot()["orders"] == {}


def test_manual_buy_fill_t1_sell_odd_lot_tail_fees_pnl_and_restart(tmp_path):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _profile(
        tmp_path, cap=301, lots=4,
    )
    bought = coordinator.submit_manual_order(
        command_key="tail-buy", instrument_id=SYMBOL, side="BUY", quantity=201,
        limit_price="10.00", target_date=DAY_1, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    buy_fill = _simulate_fill(
        coordinator, ledger, clock, bought, price="10.00", at=f"{DAY_1}T10:01:00+08:00",
    )
    assert buy_fill["state"] == "FILLED"
    assert Decimal(buy_fill["result"]["fees"]) > 0
    buy_lots = ledger.snapshot()["lots"]
    assert len(buy_lots) == 1
    assert buy_lots[0]["instrument_id"] == SYMBOL
    assert buy_lots[0]["quantity"] == 201
    assert buy_lots[0]["sellable_date"] == DAY_2
    assert buy_lots[0]["order_id"] == bought["order_id"]

    with pytest.raises(LedgerError) as t1:
        coordinator.submit_manual_order(
            command_key="tail-t1-block", instrument_id=SYMBOL, side="SELL",
            quantity=1, limit_price="11.00", target_date=DAY_1,
            policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        )
    assert t1.value.code == "INSUFFICIENT_SELLABLE"

    clock.set(f"{DAY_2}T10:00:00+08:00")
    sold_round_lot = coordinator.submit_manual_order(
        command_key="tail-sell-200", instrument_id=SYMBOL, side="SELL", quantity=200,
        limit_price="11.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    sell_fill = _simulate_fill(
        coordinator, ledger, clock, sold_round_lot, price="11.00",
        at=f"{DAY_2}T10:01:00+08:00",
    )
    assert sell_fill["state"] == "FILLED"
    assert Decimal(sell_fill["result"]["fees"]) > 0
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 1

    tail = coordinator.submit_manual_order(
        command_key="tail-sell-1", instrument_id=SYMBOL, side="SELL", quantity=1,
        limit_price="11.00", target_date=DAY_2, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
    )
    tail_fill = _simulate_fill(
        coordinator, ledger, clock, tail, price="11.00", at=f"{DAY_2}T10:03:00+08:00",
    )
    assert tail_fill["state"] == "FILLED"
    assert Decimal(tail_fill["result"]["fees"]) > 0
    final = ledger.snapshot()
    assert sum(lot["quantity"] for lot in final["lots"]) == 0
    assert Decimal(final["realized_pnl"]) > 0
    assert final["available_cash"] == final["cash"]

    reopened, recovered = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    recovered_state = reopened.snapshot()
    assert recovered_state["cash"] == final["cash"]
    assert recovered_state["realized_pnl"] == final["realized_pnl"]
    assert sum(lot["quantity"] for lot in recovered_state["lots"]) == 0
    assert recovered.reconcile_manual_order("tail-buy")["receipt"] == bought
    assert recovered.reconcile_manual_order("tail-sell-200")["receipt"] == sold_round_lot
    assert recovered.reconcile_manual_order("tail-sell-1")["receipt"] == tail
