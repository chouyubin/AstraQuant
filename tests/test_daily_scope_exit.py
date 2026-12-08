"""Controlled held-exit provenance selector checks; no Source or execution."""
from __future__ import annotations

import hashlib

import pytest

import aq_next.daily_scope_exit as daily_scope_exit
from aq_next.daily_scope_exit import (
    DailyScopeHeldExitContextError,
    resolve_daily_scope_held_exit_contexts,
)
from aq_next.persistence.ledger import canonical
from test_daily_scope_account_holdings import (
    FUTURE_UNIVERSE,
    HELD_INSTRUMENT_ID,
    HELD_READ_SYMBOL,
    _create_held_lot,
)
from test_daily_scope_order import _publish_universe_scope, scope_order_env


def _select(env):
    return resolve_daily_scope_held_exit_contexts(
        ledger=env.ledger,
        scheduler=env.scheduler,
        snapshot_store=env.store,
        root_spec=env.spec,
        reading=env.clock(),
    )


def test_excluded_actual_holding_keeps_its_original_buy_contract(scope_order_env):
    env = scope_order_env
    (
        root,
        order_id,
        accepted_terms,
        accepted_policy_digest,
        accepted_calendar_id,
        held_instrument_ids,
    ) = _create_held_lot(env)
    assert held_instrument_ids == (HELD_INSTRUMENT_ID,)

    _publish_universe_scope(
        env,
        items=FUTURE_UNIVERSE,
        command_key="controlled-held-exit-universe",
        version_hex="d",
    )
    ledger_before = canonical(env.ledger.snapshot())
    scheduler_before = env.scheduler._read_verified()["head"]

    selected = _select(env)

    assert selected.account_context.scope.symbols == tuple(sorted(FUTURE_UNIVERSE))
    assert HELD_READ_SYMBOL not in selected.account_context.scope.symbols
    assert len(selected.lots) == 1
    held = selected.lots[0]
    assert held.lot_id == order_id + ":F1"
    assert held.originating_order_id == order_id
    assert held.originating_fill_number == 1
    assert held.originating_fill_quantity == 100
    assert held.instrument_id == HELD_INSTRUMENT_ID
    assert held.quantity == 100
    assert held.sellable_date == "2026-11-05"
    assert held.originating_terms.side == "BUY"
    assert held.originating_terms.instrument_id == HELD_INSTRUMENT_ID
    assert held.originating_terms.persisted() == accepted_terms
    assert held.order_context.order_id == order_id
    assert held.order_context.scope.scope_id == root.scope_id
    assert (
        held.order_context.execution_policy.manifest()
        == root.policy.manifest()
    )
    assert held.order_context.calendar_id == accepted_calendar_id == root.calendar_id
    assert held.order_context.trading_days == root.trading_days
    assert accepted_policy_digest == hashlib.sha256(
        canonical(root.policy.manifest()).encode("utf-8")
    ).hexdigest()
    assert selected.ledger_version == selected.account_context.ledger_version
    assert selected.ledger_state_digest == selected.account_context.ledger_state_digest
    assert selected.scheduler_head == selected.account_context.scheduler_head
    assert canonical(env.ledger.snapshot()) == ledger_before
    assert env.scheduler._read_verified()["head"] == scheduler_before


def test_empty_excluded_set_and_concurrent_publication_refusal(
    scope_order_env, monkeypatch,
):
    env = scope_order_env
    _create_held_lot(env)
    ledger_before = canonical(env.ledger.snapshot())
    scheduler_before = env.scheduler._read_verified()["head"]

    selected = _select(env)

    assert selected.lots == ()
    assert selected.account_context.scope.symbols
    assert HELD_READ_SYMBOL in selected.account_context.scope.symbols
    assert canonical(env.ledger.snapshot()) == ledger_before
    assert env.scheduler._read_verified()["head"] == scheduler_before

    _publish_universe_scope(
        env,
        items=FUTURE_UNIVERSE,
        command_key="controlled-held-exit-stale-first",
        version_hex="c",
    )
    original_resolver = daily_scope_exit.resolve_daily_scope_order_context
    after_concurrent_publication = []

    def publish_during_order_resolution(**kwargs):
        context = original_resolver(**kwargs)
        _publish_universe_scope(
            env,
            items=("000002.SZ", "600002.SH"),
            command_key="controlled-held-exit-stale-second",
            version_hex="b",
        )
        after_concurrent_publication.append(canonical(env.ledger.snapshot()))
        return context

    monkeypatch.setattr(
        daily_scope_exit,
        "resolve_daily_scope_order_context",
        publish_during_order_resolution,
    )
    ledger_before_stale = canonical(env.ledger.snapshot())
    scheduler_before_stale = env.scheduler._read_verified()["head"]

    with pytest.raises(DailyScopeHeldExitContextError) as refusal:
        _select(env)

    assert refusal.value.code == "DAILY_SCOPE_HELD_EXIT_EVIDENCE_CHANGED"
    assert len(after_concurrent_publication) == 1
    assert canonical(env.ledger.snapshot()) == after_concurrent_publication[0]
    assert env.scheduler._read_verified()["head"] != scheduler_before_stale
