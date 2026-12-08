"""CONTROLLED read-only version linkage, not App approval or Source rights."""
import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_exit import resolve_daily_scope_held_exit_contexts
from aq_next.daily_scope_exit_archive import archive_daily_held_exit_binding, read_daily_held_exit_binding
from aq_next.daily_scope_exit_preparation import EXIT_BIND_COMMAND_PREFIX, build_daily_held_exit_version_drafts
from aq_next.daily_scope_exit_selection import (
    DailyScopeHeldExitSelectionError, resolve_registered_daily_held_exit_bindings,
)
from aq_next.persistence.ledger import canonical
from test_daily_scope_account_holdings import FUTURE_UNIVERSE, _create_held_lot
from test_daily_scope_order import _publish_universe_scope, scope_order_env  # noqa: F401


def _held(env):
    return resolve_daily_scope_held_exit_contexts(
        ledger=env.ledger, scheduler=env.scheduler, snapshot_store=env.store,
        root_spec=env.spec, reading=env.clock(),
    )


def _select(env):
    risk = _held(env).account_context.scope.policy
    return resolve_registered_daily_held_exit_bindings(
        ledger=env.ledger, scheduler=env.scheduler, snapshot_store=env.store,
        root_spec=env.spec, reading=env.clock(), current_risk_policy=risk,
    )


def _archive_version(env):
    _create_held_lot(env)
    _publish_universe_scope(
        env, items=FUTURE_UNIVERSE, command_key="controlled-exit-select-scope", version_hex="d",
    )
    held = _held(env)
    scope = held.account_context.scope
    versions = build_daily_held_exit_version_drafts(
        root_spec=env.spec, held_context=held, current_risk_policy=scope.policy,
    )
    assert len(versions) == 1
    version = versions[0]
    binding = archive_daily_held_exit_binding(
        env.store, account_id=env.spec.account_id,
        configuration_digest=env.spec.account_configuration_digest,
        scope_id=scope.scope_id, origin_order_ids=version.origin_order_ids,
        execution_policy=version.policy, trading_days=scope.trading_days,
    )
    return binding


def _bind(env, binding):
    _register_and_bind(
        env.ledger, binding.policy, binding.calendar_id, binding.trading_days,
        command_key=EXIT_BIND_COMMAND_PREFIX + binding.binding_id.removeprefix("daily-held-exit-binding-"),
    )


def test_inert_archive_requires_original_bind_then_reads_exact_version_without_writes(scope_order_env):
    env = scope_order_env
    binding = _archive_version(env)
    with pytest.raises(DailyScopeHeldExitSelectionError, match="DAILY_HELD_EXIT_VERSION_UNBOUND"):
        _select(env)
    _bind(env, binding)
    before = canonical(env.ledger.snapshot())
    head = env.scheduler._read_verified()["head"]
    selected = _select(env)
    assert selected.bindings == (binding,)
    assert canonical(env.ledger.snapshot()) == before
    assert env.scheduler._read_verified()["head"] == head


def test_current_version_read_refuses_fallback_after_scope_changes(scope_order_env):
    env = scope_order_env
    binding = _archive_version(env)
    _bind(env, binding)
    assert _select(env).bindings == (binding,)
    _publish_universe_scope(
        env, items=("000001.SZ", "600002.SH"),
        command_key="controlled-exit-select-next-scope", version_hex="e",
    )
    before = canonical(env.ledger.snapshot())
    with pytest.raises(DailyScopeHeldExitSelectionError, match="DAILY_HELD_EXIT_VERSION_UNBOUND"):
        _select(env)
    frozen = read_daily_held_exit_binding(
        env.store, binding.binding_id, expected_account_id=env.spec.account_id,
        expected_configuration_digest=env.spec.account_configuration_digest,
    )
    assert frozen == binding
    assert canonical(env.ledger.snapshot()) == before
