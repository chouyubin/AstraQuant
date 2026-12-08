"""CONTROLLED immutable-byte archive checks, not acquisition or Source proof."""
from dataclasses import replace
import hashlib

import pytest

from aq_next.daily_scope_exit_archive import (
    DailyScopeExitArchiveError, archive_daily_held_exit_binding,
    read_daily_held_exit_binding,
)
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.persistence.ledger import canonical
from test_daily_scope_order import scope_order_env  # noqa: F401


def _archive_inputs(env):
    root = env.spec
    days = tuple(root.calendar_days)
    scope = root_daily_scope_version(root)
    policy = build_daily_held_exit_policy(
        original_daily_policy=root.policy,
        current_risk_policy=replace(root.policy, policy_id="controlled-archive-risk"),
        held_instrument_ids=(root.policy.rules[0].instrument_id,),
        policy_id="controlled-archive-exit", calendar_id=root.calendar_id,
        calendar_digest=hashlib.sha256(canonical(list(days)).encode("utf-8")).hexdigest(),
        scope_id=scope.scope_id, configuration_id=root.account_configuration_digest,
    )
    return {
        "account_id": root.account_id,
        "configuration_digest": root.account_configuration_digest,
        "scope_id": scope.scope_id,
        # The archive deliberately stores inert references, not fake origin
        # receipts. A separate original-owner provenance proof is required.
        "origin_order_ids": ("controlled-inert-origin-reference",),
        "execution_policy": policy, "trading_days": days,
    }


def test_exit_binding_bytes_deduplicate_and_cold_read_without_ledger_authority(scope_order_env):
    env = scope_order_env
    inputs = _archive_inputs(env)
    before = env.ledger.snapshot()
    first = archive_daily_held_exit_binding(env.store, **inputs)
    second = archive_daily_held_exit_binding(env.store, **inputs)
    cold = SnapshotStore(env.profile / "imports", profile_lease=env.lease)
    loaded = read_daily_held_exit_binding(
        cold, first.binding_id, expected_account_id=env.spec.account_id,
        expected_configuration_digest=env.spec.account_configuration_digest,
    )
    assert first == second == loaded
    assert canonical(loaded.policy.manifest()) == canonical(inputs["execution_policy"].manifest())
    assert loaded.origin_order_ids == inputs["origin_order_ids"]
    assert env.ledger.snapshot() == before
    assert first.policy.policy_id not in env.ledger.policies
    assert first.policy.policy_id not in before["policy_bindings"]


def test_exit_archive_rejects_foreign_identity_calendar_and_ordinary_policy(scope_order_env):
    env = scope_order_env
    inputs = _archive_inputs(env)
    before = env.ledger.snapshot()
    binding = archive_daily_held_exit_binding(env.store, **inputs)
    with pytest.raises(DailyScopeExitArchiveError, match="ARCHIVE_BINDING_MISMATCH"):
        read_daily_held_exit_binding(
            env.store, binding.binding_id, expected_account_id="foreign-account",
            expected_configuration_digest=env.spec.account_configuration_digest,
        )
    with pytest.raises(DailyScopeExitArchiveError, match="ARCHIVE_BINDING_MISMATCH"):
        archive_daily_held_exit_binding(
            env.store, **{**inputs, "trading_days": inputs["trading_days"][:-1]},
        )
    with pytest.raises(DailyScopeExitArchiveError, match="ARCHIVE_POLICY_INVALID"):
        archive_daily_held_exit_binding(
            env.store, **{**inputs, "execution_policy": env.spec.policy},
        )
    assert env.ledger.snapshot() == before
