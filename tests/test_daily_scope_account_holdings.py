"""D028 actual positive-lot held-book selection; controlled unit evidence only."""
from __future__ import annotations

from datetime import datetime
import hashlib

from aq_next.daily_scope_account import resolve_daily_scope_account_context
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import (
    DAILY_NEXT_OPEN_TIMING,
    PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
    PAPER_DAILY_OPEN_CLOSEOUT,
    PAPER_DAILY_VOLUME_PARTICIPATION,
    canonical,
)
from test_daily_scope_order import (
    ROOT_DECISION,
    ROOT_TARGET,
    _accept,
    _publish_universe_scope,
    scope_order_env,
)


HELD_INSTRUMENT_ID = "CN.SH.600000"
HELD_READ_SYMBOL = "600000.SH"
FUTURE_UNIVERSE = ("000001.SZ", "600001.SH")


def _daily_fill_evidence(policy, *, target_date, received_at):
    bar = DailyOpenBar(
        instrument_id=HELD_INSTRUMENT_ID,
        trading_day=target_date,
        open="10.00",
        high="15.00",
        low="9.00",
        close="11.00",
        volume=1500,
        amount_cny="15000.00",
        provider_contract_id=EFINANCE_PROVIDER_ID,
        source_row_digest="a" * 64,
        response_digest="b" * 64,
        received_at=datetime.fromisoformat(received_at),
        daily_bar_complete=True,
    )
    return {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_DAILY_OPEN",
        "price_basis": "RAW",
        "instrument_id": bar.instrument_id,
        "target_date": bar.trading_day,
        "policy_id": policy.policy_id,
        "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
        "source_evidence_contract_id": PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
        "source_provider_contract_id": EFINANCE_PROVIDER_ID,
        "source_volume_unit": "SHARE",
        "simulation_capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
        "simulation_closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
        "participation_rate": "0.10",
        "simulation_quantity": 150,
        "occurred_at": f"{bar.trading_day}T09:30:00+08:00",
        "available_at": received_at,
        "price": "10.00",
        "fee_resolution": "DETERMINED",
        "daily_bar": bar.as_dict(),
        "execution_policy_digest": hashlib.sha256(
            canonical(policy.manifest()).encode("utf-8")
        ).hexdigest(),
    }


def _context(env, *, reading_day, trading_day=None):
    env.clock.value = reading_day
    return resolve_daily_scope_account_context(
        ledger=env.ledger,
        scheduler=env.scheduler,
        snapshot_store=env.store,
        root_spec=env.spec,
        reading=env.clock(),
        trading_day=trading_day,
    )


def _create_held_lot(env):
    root = root_daily_scope_version(env.spec)
    order_id = _accept(
        env,
        key="controlled-held-book-order",
        policy=root.policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )

    accepted = env.ledger.snapshot()["orders"][order_id]
    accepted_terms = dict(accepted["terms"])
    accepted_policy_digest = accepted["execution_policy_digest"]
    accepted_calendar_id = accepted_terms["calendar_id"]

    # Original supported daily-fill API; this is controlled unit data only.
    env.clock.value = "2026-11-04T16:00:00+08:00"
    evidence = _daily_fill_evidence(
        root.policy,
        target_date=ROOT_TARGET,
        received_at="2026-11-04T15:36:00+08:00",
    )
    fill_receipt = env.ledger.confirm(
        "controlled-held-book-fill",
        env.ledger.snapshot()["version"],
        order_id,
        evidence,
    )
    assert fill_receipt["state"] == "FILLED"

    filled = env.ledger.snapshot()
    positive_lots = [lot for lot in filled["lots"] if lot["quantity"] > 0]
    assert len(positive_lots) == 1
    held_from_ledger = tuple(sorted({lot["instrument_id"] for lot in positive_lots}))
    assert held_from_ledger == (HELD_INSTRUMENT_ID,)

    return (
        root,
        order_id,
        accepted_terms,
        accepted_policy_digest,
        accepted_calendar_id,
        held_from_ledger,
    )


def test_actual_positive_lot_is_unioned_into_future_scope_reads(scope_order_env):
    env = scope_order_env
    (
        root,
        order_id,
        accepted_terms,
        accepted_policy_digest,
        accepted_calendar_id,
        held_from_ledger,
    ) = _create_held_lot(env)

    # Publish a future universe that excludes the held code.
    _publish_universe_scope(
        env,
        items=FUTURE_UNIVERSE,
        command_key="controlled-held-book-universe",
        version_hex="f",
    )

    ledger_before = canonical(env.ledger.snapshot())
    scheduler_before = env.scheduler._read_verified()["head"]
    state_before = env.ledger.snapshot()

    selected = _context(env, reading_day="2026-11-04T16:00:00+08:00")

    assert selected.scope.symbols == tuple(sorted(FUTURE_UNIVERSE))
    assert HELD_READ_SYMBOL not in selected.scope.symbols
    assert selected.held_instrument_ids == held_from_ledger
    assert HELD_READ_SYMBOL in selected.read_symbols
    assert set(selected.read_symbols) == set(selected.scope.symbols) | {HELD_READ_SYMBOL}
    assert selected.root_configuration_digest == env.spec.account_configuration_digest

    after = env.ledger.snapshot()
    assert canonical(after) == ledger_before
    assert env.scheduler._read_verified()["head"] == scheduler_before
    assert after["cash"] == state_before["cash"]
    assert after["lots"] == state_before["lots"]
    assert after["orders"][order_id]["terms"] == accepted_terms
    assert after["orders"][order_id]["execution_policy_digest"] == accepted_policy_digest
    assert after["orders"][order_id]["terms"]["calendar_id"] == accepted_calendar_id
    assert (
        after["orders"][order_id]["reserved_cash"]
        == state_before["orders"][order_id]["reserved_cash"]
    )
    assert after["orders"][order_id]["state"] == "FILLED"
    assert env.spec.account_configuration_digest == selected.root_configuration_digest
    assert root.policy.policy_id == env.spec.policy.policy_id


def test_late_closing_day_with_actual_lot_keeps_root_contract(scope_order_env):
    env = scope_order_env
    (
        root,
        order_id,
        accepted_terms,
        accepted_policy_digest,
        accepted_calendar_id,
        held_from_ledger,
    ) = _create_held_lot(env)

    draft = _publish_universe_scope(
        env,
        items=FUTURE_UNIVERSE,
        command_key="controlled-held-book-universe-late",
        version_hex="e",
    )

    ledger_before = canonical(env.ledger.snapshot())
    scheduler_before = env.scheduler._read_verified()["head"]
    selected = _context(
        env,
        reading_day="2026-11-04T16:00:00+08:00",
        trading_day="2026-11-03",
    )

    assert selected.closing
    assert selected.observation_trading_day == "2026-11-03"
    assert selected.reference_trading_day == "2026-11-03"
    assert draft.binding_json is not None
    assert selected.scope.binding_json is None
    assert selected.scope.scope_id == root.scope_id
    assert selected.scope.symbols == root.symbols
    assert selected.scope.policy.policy_id == root.policy.policy_id
    assert selected.schedule.calendar_id == root.calendar_id
    assert selected.schedule.trading_days == root.trading_days
    assert selected.held_instrument_ids == held_from_ledger
    assert set(selected.read_symbols) == set(root.symbols) | {HELD_READ_SYMBOL}

    assert canonical(env.ledger.snapshot()) == ledger_before
    assert env.scheduler._read_verified()["head"] == scheduler_before
    order_after = env.ledger.snapshot()["orders"][order_id]
    assert order_after["terms"] == accepted_terms
    assert order_after["execution_policy_digest"] == accepted_policy_digest
    assert order_after["terms"]["calendar_id"] == accepted_calendar_id


