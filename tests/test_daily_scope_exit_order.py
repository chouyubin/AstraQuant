"""CONTROLLED committed /11 exit selection; no Source, READY or App admission."""
from __future__ import annotations

import hashlib

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_exit_archive import archive_daily_held_exit_binding
from aq_next.daily_scope_lineage import read_daily_scope_lineage, root_daily_scope_version
from aq_next.daily_scope_order import DailyScopeOrderContextError
from aq_next.daily_scope_order_spec import build_daily_scope_order_spec_draft
from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.persistence.ledger import canonical
from test_daily_scope_account_holdings import (
    HELD_INSTRUMENT_ID,
    HELD_READ_SYMBOL,
    _create_held_lot,
    _daily_fill_evidence,
)
from test_daily_scope_order import (
    _publish_calendar_scope,
    _resolve,
    scope_order_env,
)
from test_daily_scope_order_spec import _actual_schedule
from test_daily_scope_preparation import _calendar_proposal, _universe_proposal


def _build_bind_exit(
    env, *, origin_order_ids, base_scope, original_daily_policy,
    current_risk_policy, policy_id, bind_digest=None,
):
    days = tuple(base_scope.trading_days)
    policy = build_daily_held_exit_policy(
        original_daily_policy=original_daily_policy,
        current_risk_policy=current_risk_policy,
        held_instrument_ids=(HELD_INSTRUMENT_ID,),
        policy_id=policy_id,
        calendar_id=base_scope.calendar_id,
        calendar_digest=hashlib.sha256(canonical(list(days)).encode("utf-8")).hexdigest(),
        scope_id=base_scope.scope_id,
        configuration_id=env.spec.account_configuration_digest,
    )
    binding = archive_daily_held_exit_binding(
        env.store,
        account_id=env.spec.account_id,
        configuration_digest=env.spec.account_configuration_digest,
        scope_id=base_scope.scope_id,
        origin_order_ids=tuple(sorted(set(origin_order_ids))),
        execution_policy=policy,
        trading_days=days,
    )
    suffix = (
        binding.binding_id.removeprefix("daily-held-exit-binding-")
        if bind_digest is None
        else bind_digest
    )
    _register_and_bind(
        env.ledger,
        policy,
        base_scope.calendar_id,
        days,
        command_key="daily-held-exit-bind-" + suffix,
    )
    return policy, binding


def _accept_exit(env, *, policy, calendar_id, trading_days, key):
    decision = "2026-11-04T16:00:00+08:00"
    terms = daily_order_terms(
        policy,
        instrument_id=HELD_INSTRUMENT_ID,
        side="SELL",
        quantity=100,
        target_date="2026-11-05",
        decision_at=decision,
        knowledge_cutoff=decision,
        trading_days=trading_days,
        calendar_id=calendar_id,
        strategy_id="controlled-daily-held-exit",
        limit_price="10.00",
    )
    return env.ledger.accept(key, env.ledger.snapshot()["version"], terms)["order_id"]


def _scope_snapshot(env):
    return canonical(env.ledger.snapshot()), env.scheduler._read_verified()["head"]


def test_filled_buy_exit_keeps_archived_scope_calendar_and_held_read_after_sale_and_new_scope(
    scope_order_env,
):
    env = scope_order_env
    root, buy_order_id, *_ = _create_held_lot(env)
    first = _publish_calendar_scope(
        env,
        calendar=_calendar_proposal(
            current_id=root.calendar_id,
            items=("2026-11-04", "2026-11-05", "2026-11-06"),
            version_hex="a",
        ),
        universe=_universe_proposal(
            root.policy,
            current_id=root.universe_id,
            items=("000001.SZ", "600001.SH"),
            version_hex="b",
        ),
        command_key="controlled-held-exit-base-scope",
    )
    base_scope = read_daily_scope_lineage(
        scheduler=env.scheduler,
        ledger=env.ledger,
        store=env.store,
        root_spec=env.spec,
    ).current
    exit_policy, binding = _build_bind_exit(
        env,
        origin_order_ids=(buy_order_id,),
        base_scope=base_scope,
        original_daily_policy=root.policy,
        current_risk_policy=first.policy_draft.policy,
        policy_id="controlled-daily-held-exit",
    )
    sell_order_id = _accept_exit(
        env,
        policy=exit_policy,
        calendar_id=base_scope.calendar_id,
        trading_days=base_scope.trading_days,
        key="controlled-held-exit-sell",
    )

    later = _publish_calendar_scope(
        env,
        calendar=_calendar_proposal(
            current_id=base_scope.calendar_id,
            items=("2026-11-05", "2026-11-06", "2026-11-09"),
            version_hex="c",
        ),
        universe=_universe_proposal(
            base_scope.policy,
            current_id=base_scope.universe_id,
            items=("000002.SZ", "600001.SH"),
            version_hex="d",
        ),
        command_key="controlled-held-exit-later-scope",
    )
    later_scope = read_daily_scope_lineage(
        scheduler=env.scheduler,
        ledger=env.ledger,
        store=env.store,
        root_spec=env.spec,
    ).current
    assert HELD_READ_SYMBOL not in base_scope.symbols
    assert HELD_READ_SYMBOL not in later_scope.symbols
    assert later_scope.scope_id != base_scope.scope_id
    assert later_scope.calendar_id != base_scope.calendar_id

    env.clock.value = "2026-11-05T16:00:00+08:00"
    sell_fill = env.ledger.confirm(
        "controlled-held-exit-sell-fill",
        env.ledger.snapshot()["version"],
        sell_order_id,
        _daily_fill_evidence(
            exit_policy,
            target_date="2026-11-05",
            received_at="2026-11-05T15:36:00+08:00",
        ),
    )
    assert sell_fill["state"] == "FILLED"
    assert not any(
        lot["instrument_id"] == HELD_INSTRUMENT_ID and lot["quantity"] > 0
        for lot in env.ledger.snapshot()["lots"]
    )

    before = _scope_snapshot(env)
    context = _resolve(env, sell_order_id)
    schedule = _actual_schedule(env, context)
    draft = build_daily_scope_order_spec_draft(
        root_spec=env.spec,
        order_context=context,
        schedule=schedule,
    )
    assert _scope_snapshot(env) == before
    assert context.held_exit_binding_id == binding.binding_id
    assert context.scope.scope_id == base_scope.scope_id
    assert context.scope.policy.manifest()["implementation"] == "paper-default-policy/10"
    assert context.execution_policy is exit_policy
    assert context.execution_policy.manifest()["implementation"] == "paper-default-policy/11"
    assert context.calendar_id == base_scope.calendar_id
    assert context.trading_days == base_scope.trading_days
    assert set(context.read_symbols) == set(base_scope.symbols) | {HELD_READ_SYMBOL}
    assert draft.spec.policy is context.scope.policy
    assert draft.spec.symbols == base_scope.symbols
    assert draft.spec.calendar_id == base_scope.calendar_id
    assert draft.spec.calendar_days == base_scope.trading_days
    assert draft.execution_policy is exit_policy
    assert set(draft.read_symbols) == set(base_scope.symbols) | {HELD_READ_SYMBOL}
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False


def test_wrong_bind_digest_does_not_fall_back_to_another_existing_archive(scope_order_env):
    env = scope_order_env
    root, buy_order_id, *_ = _create_held_lot(env)
    scope = root_daily_scope_version(env.spec)
    exit_policy, binding = _build_bind_exit(
        env,
        origin_order_ids=(buy_order_id,),
        base_scope=scope,
        original_daily_policy=root.policy,
        current_risk_policy=env.spec.policy,
        policy_id="controlled-daily-held-exit-wrong-bind",
        bind_digest="e" * 64,
    )
    sell_order_id = _accept_exit(
        env,
        policy=exit_policy,
        calendar_id=scope.calendar_id,
        trading_days=scope.trading_days,
        key="controlled-wrong-bind-sell",
    )
    assert binding.binding_id != "daily-held-exit-binding-" + "e" * 64
    before = _scope_snapshot(env)
    with pytest.raises(DailyScopeOrderContextError) as refusal:
        _resolve(env, sell_order_id)
    assert refusal.value.code == "DAILY_HELD_EXIT_ARCHIVE_CONTENT_MISMATCH"
    assert _scope_snapshot(env) == before


def test_archive_parent_reference_without_original_filled_buy_is_refused(scope_order_env):
    env = scope_order_env
    root, _buy_order_id, *_ = _create_held_lot(env)
    scope = root_daily_scope_version(env.spec)
    _policy, _binding = _build_bind_exit(
        env,
        origin_order_ids=("missing-original-buy-order",),
        base_scope=scope,
        original_daily_policy=root.policy,
        current_risk_policy=env.spec.policy,
        policy_id="controlled-daily-held-exit-bad-origin",
    )
    exit_policy = env.ledger.policies["controlled-daily-held-exit-bad-origin"]
    sell_order_id = _accept_exit(
        env,
        policy=exit_policy,
        calendar_id=scope.calendar_id,
        trading_days=scope.trading_days,
        key="controlled-bad-origin-sell",
    )
    before = _scope_snapshot(env)
    with pytest.raises(DailyScopeOrderContextError) as refusal:
        _resolve(env, sell_order_id)
    assert refusal.value.code == "DAILY_SCOPE_EXIT_ORIGIN_ORDER_MISSING"
    assert _scope_snapshot(env) == before
