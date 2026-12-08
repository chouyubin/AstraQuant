"""Focused committed-order data-spec checks; no Source, READY or execution.

Positive data-selector checks use the actual isolated original Ledger receipts
through ``resolve_daily_scope_order_context``.  One deliberately fabricated
context is used only for pure consistency/authority-negative checks and is
explicitly not Source, receipt or authority evidence.
"""
from __future__ import annotations

from dataclasses import fields, replace
import inspect
import json

import pytest

from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_order import DailyScopeOrderContext
from aq_next.daily_scope_order_spec import (
    DailyScopeOrderSpecDraft,
    DailyScopeOrderSpecError,
    build_daily_scope_order_spec_draft,
)
from aq_next.daily_scope_spec import _source_ids
from aq_next.paper_account_config import _preset_policy_nonrisk_projection
from aq_next.persistence.ledger import canonical
from test_daily_scope_order import (
    ROOT_DECISION,
    ROOT_TARGET,
    SCOPED_DECISION,
    SCOPED_TARGET,
    _accept,
    _bind_root_risk_variant,
    _publish_calendar_scope,
    _publish_universe_scope,
    _resolve,
    _state_snapshot,
    scope_order_env,
)
from test_daily_scope_preparation import _calendar_proposal


_ALLOWED_SPEC_FIELDS = frozenset({
    "policy",
    "symbols",
    "calendar_id",
    "calendar_days",
    "schedule",
    "execution_bundle_json",
    "real_data_ready",
    "trusted_clock_ready",
    "model_ready",
    "paper_fill_ready",
})


def _actual_schedule(env, context):
    """Return the one exact verified manifest for the selected scope."""
    if context.scope.binding_json is None:
        return env.spec.schedule
    matches = [
        manifest
        for manifest, _digest in env.scheduler._read_verified()["manifests"].values()
        if (
            manifest.calendar_id == context.scope.calendar_id
            and manifest.trading_days == context.scope.trading_days
            and manifest.daily_scope_binding_json == context.scope.binding_json
        )
    ]
    assert len(matches) == 1, matches
    return matches[0]


def _assert_data_only(draft, *, root, context, schedule) -> None:
    assert type(draft) is DailyScopeOrderSpecDraft
    assert draft.order_id == context.order_id
    assert draft.scope_id == context.scope.scope_id
    assert draft.root_configuration_digest == root.account_configuration_digest
    assert draft.execution_policy is context.execution_policy
    assert draft.read_symbols == context.scope.symbols
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False

    spec = draft.spec
    assert spec.policy is context.scope.policy
    assert spec.schedule is schedule
    assert spec.symbols == context.scope.symbols
    assert spec.calendar_id == context.scope.calendar_id
    assert spec.calendar_days == context.scope.trading_days
    assert spec.real_data_ready is False
    assert spec.trusted_clock_ready is False
    assert spec.model_ready is False
    assert spec.paper_fill_ready is False
    assert spec.account_id == root.account_id
    assert spec.account_configuration_schema == root.account_configuration_schema
    assert spec.account_configuration_digest == root.account_configuration_digest
    assert spec.strategy_version == root.strategy_version
    assert spec.model_grant_id == root.model_grant_id
    assert spec.model_grant_version == root.model_grant_version
    assert spec.model_account_id == root.model_account_id
    assert spec.model_name == root.model_name
    assert spec.model_provider_id == root.model_provider_id
    assert spec.data_binding_id == root.data_binding_id
    assert spec.clock_binding_id == root.clock_binding_id
    assert spec.universe_mode == root.universe_mode
    assert spec.research_mode == root.research_mode

    for item in fields(root):
        if item.name not in _ALLOWED_SPEC_FIELDS:
            assert getattr(spec, item.name) == getattr(root, item.name), item.name

    bundle = json.loads(spec.execution_bundle_json)
    assert bundle["policy_manifest"] == json.loads(
        canonical(context.scope.policy.manifest()),
    )
    assert (
        _preset_policy_nonrisk_projection(context.execution_policy.manifest())
        == _preset_policy_nonrisk_projection(context.scope.policy.manifest())
    )
    assert (
        _source_ids(root.policy, "TEST")
        == _source_ids(context.scope.policy, "TEST")
        == _source_ids(context.execution_policy, "TEST")
    )


def test_actual_root_risk_and_earlier_scoped_receipts_project_frozen_drafts(
    scope_order_env,
):
    env = scope_order_env
    root = env.spec
    root_scope = root_daily_scope_version(root)

    root_order = _accept(
        env,
        key="order-spec-root",
        policy=root_scope.policy,
        calendar_id=root_scope.calendar_id,
        trading_days=root_scope.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    risk_policy = _bind_root_risk_variant(env)
    risk_order = _accept(
        env,
        key="order-spec-root-risk",
        policy=risk_policy,
        calendar_id=root_scope.calendar_id,
        trading_days=root_scope.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    env.ledger.cancel(
        "order-spec-risk-cancel",
        env.ledger.snapshot()["version"],
        risk_order,
    )

    first = _publish_calendar_scope(
        scope_order_env,
        calendar=_calendar_proposal(
            current_id=root_scope.calendar_id,
            items=("2026-11-04", "2026-11-05", "2026-11-06"),
            version_hex="a",
        ),
        command_key="order-spec-scope-one",
    )
    env.clock.value = SCOPED_DECISION
    scoped_order = _accept(
        env,
        key="order-spec-scoped",
        policy=first.policy_draft.policy,
        calendar_id=first.policy_draft.calendar_id,
        trading_days=first.policy_draft.trading_days,
        decision=SCOPED_DECISION,
        target=SCOPED_TARGET,
    )

    second = _publish_calendar_scope(
        scope_order_env,
        calendar=_calendar_proposal(
            current_id=first.policy_draft.calendar_id,
            items=("2026-11-05", "2026-11-06", "2026-11-09"),
            version_hex="c",
        ),
        command_key="order-spec-scope-two",
    )
    assert second.binding_json != first.binding_json

    root_context = _resolve(env, root_order)
    risk_context = _resolve(env, risk_order)
    scoped_context = _resolve(env, scoped_order)
    assert root_context.scope.scope_id == root_scope.scope_id
    assert risk_context.scope.scope_id == root_scope.scope_id
    assert scoped_context.scope.binding_json == first.binding_json
    assert scoped_context.scope.binding_json != second.binding_json

    schedules = (
        root.schedule,
        root.schedule,
        _actual_schedule(env, scoped_context),
    )
    contexts = (root_context, risk_context, scoped_context)
    before = _state_snapshot(env)
    drafts = tuple(
        build_daily_scope_order_spec_draft(
            root_spec=root,
            order_context=context,
            schedule=schedule,
        )
        for context, schedule in zip(contexts, schedules)
    )
    assert _state_snapshot(env) == before

    root_draft, risk_draft, scoped_draft = drafts
    _assert_data_only(
        root_draft, root=root, context=root_context, schedule=root.schedule,
    )
    _assert_data_only(
        risk_draft, root=root, context=risk_context, schedule=root.schedule,
    )
    _assert_data_only(
        scoped_draft,
        root=root,
        context=scoped_context,
        schedule=schedules[2],
    )
    assert root_draft.execution_policy is root_scope.policy
    assert risk_draft.execution_policy is risk_policy
    assert risk_draft.spec.policy is root_scope.policy
    assert risk_draft.execution_policy is not risk_draft.spec.policy
    assert scoped_draft.execution_policy is first.policy_draft.policy
    assert scoped_draft.spec.policy is first.policy_draft.policy
    assert scoped_draft.scope_id != root_scope.scope_id
    assert scoped_draft.spec.schedule.daily_scope_binding_json == (
        first.binding_json
    )


def test_crossed_calendar_root_schedule_source_and_nonrisk_policy_refuse_without_writes(
    scope_order_env,
):
    env = scope_order_env
    root = env.spec
    root_scope = root_daily_scope_version(root)
    order_id = _accept(
        env,
        key="order-spec-crossed",
        policy=root_scope.policy,
        calendar_id=root_scope.calendar_id,
        trading_days=root_scope.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    context = _resolve(env, order_id)
    schedule = root.schedule
    before_early = _state_snapshot(env)

    fee_profile = replace(
        context.execution_policy.fee_profiles[0],
        known_at="2000-01-01T00:00:00+08:00",
    )
    nonrisk_execution = replace(
        context.execution_policy,
        fee_profiles=(
            fee_profile,
            *context.execution_policy.fee_profiles[1:],
        ),
    )
    cases = (
        (
            replace(context, calendar_id="foreign-calendar"),
            schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            replace(context, root_configuration_digest="a" * 64),
            schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            context,
            replace(schedule, calendar_id="foreign-calendar"),
            "DAILY_SCOPE_ORDER_SPEC_SCHEDULE_INVALID",
        ),
        (
            context,
            None,
            "DAILY_SCOPE_ORDER_SPEC_SCHEDULE_INVALID",
        ),
        (
            replace(context, execution_policy=nonrisk_execution),
            schedule,
            "DAILY_SCOPE_ORDER_SPEC_POLICY_INVALID",
        ),
    )
    for bad_context, bad_schedule, code in cases:
        with pytest.raises(DailyScopeOrderSpecError) as refusal:
            build_daily_scope_order_spec_draft(
                root_spec=root,
                order_context=bad_context,
                schedule=bad_schedule,
            )
        assert refusal.value.code == code

    foreign_root = replace(
        root,
        account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
    )
    with pytest.raises(DailyScopeOrderSpecError) as root_refusal:
        build_daily_scope_order_spec_draft(
            root_spec=foreign_root,
            order_context=context,
            schedule=schedule,
        )
    assert root_refusal.value.code == "DAILY_SCOPE_ORDER_SPEC_ROOT_INVALID"
    assert _state_snapshot(env) == before_early

    future = _publish_universe_scope(
        scope_order_env,
        items=("000001.SZ", "600000.SH", "688001.SH"),
        command_key="order-spec-source-scope",
        version_hex="9",
    )
    future_order = _accept(
        env,
        key="order-spec-source-order",
        policy=future.policy_draft.policy,
        calendar_id=future.policy_draft.calendar_id,
        trading_days=future.policy_draft.trading_days,
        decision=ROOT_DECISION,
        target=ROOT_TARGET,
    )
    future_context = _resolve(env, future_order)
    future_schedule = _actual_schedule(env, future_context)
    source_block = json.loads(future_context.scope.policy.daily_open_json)
    source_block["source_provider_contract_ids"] = ["CONTROLLED-OTHER-SOURCE"]
    source_scope = replace(
        future_context.scope,
        policy=replace(
            future_context.scope.policy,
            daily_open_json=canonical(source_block),
        ),
    )
    source_context = replace(future_context, scope=source_scope)
    before_future = _state_snapshot(env)
    with pytest.raises(DailyScopeOrderSpecError) as source_refusal:
        build_daily_scope_order_spec_draft(
            root_spec=root,
            order_context=source_context,
            schedule=future_schedule,
        )
    assert source_refusal.value.code == "DAILY_SCOPE_ORDER_SPEC_POLICY_INVALID"

    assert _state_snapshot(env) == before_future


def test_pure_fabricated_context_is_not_source_or_authority_evidence(
    scope_order_env,
):
    env = scope_order_env
    root = env.spec
    root_scope = root_daily_scope_version(root)
    fabricated_id = "FABRICATED-NOT-A-LEDGER-RECEIPT"
    assert fabricated_id not in env.ledger.snapshot()["orders"]
    fabricated = DailyScopeOrderContext(
        order_id=fabricated_id,
        scope=root_scope,
        execution_policy=root_scope.policy,
        calendar_id=root_scope.calendar_id,
        trading_days=root_scope.trading_days,
        root_configuration_digest=root.account_configuration_digest,
    )
    before = _state_snapshot(env)

    draft = build_daily_scope_order_spec_draft(
        root_spec=root,
        order_context=fabricated,
        schedule=root.schedule,
    )
    assert draft.order_id == fabricated_id
    assert draft.spec.policy is root_scope.policy
    assert draft.execution_policy is root_scope.policy
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False
    assert not any((
        draft.spec.real_data_ready,
        draft.spec.trusted_clock_ready,
        draft.spec.model_ready,
        draft.spec.paper_fill_ready,
    ))
    assert fabricated_id not in env.ledger.snapshot()["orders"]

    fee_profile = replace(
        fabricated.execution_policy.fee_profiles[0],
        known_at="2000-01-01T00:00:00+08:00",
    )
    nonrisk_execution = replace(
        fabricated.execution_policy,
        fee_profiles=(
            fee_profile,
            *fabricated.execution_policy.fee_profiles[1:],
        ),
    )
    crossed = (
        (
            replace(fabricated, order_id=""),
            root.schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            replace(fabricated, root_configuration_digest="b" * 64),
            root.schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            replace(fabricated, calendar_id="foreign-calendar"),
            root.schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            replace(fabricated, execution_policy=nonrisk_execution),
            root.schedule,
            "DAILY_SCOPE_ORDER_SPEC_POLICY_INVALID",
        ),
        (
            fabricated,
            replace(root.schedule, calendar_id="foreign-calendar"),
            "DAILY_SCOPE_ORDER_SPEC_SCHEDULE_INVALID",
        ),
        (
            {"order_id": fabricated_id},
            root.schedule,
            "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID",
        ),
        (
            fabricated,
            object(),
            "DAILY_SCOPE_ORDER_SPEC_SCHEDULE_INVALID",
        ),
    )
    for bad_context, bad_schedule, code in crossed:
        with pytest.raises(DailyScopeOrderSpecError) as refusal:
            build_daily_scope_order_spec_draft(
                root_spec=root,
                order_context=bad_context,
                schedule=bad_schedule,
            )
        assert refusal.value.code == code

    parameters = inspect.signature(
        build_daily_scope_order_spec_draft,
    ).parameters
    assert tuple(parameters) == ("root_spec", "order_context", "schedule")
    assert "execution_policy" not in parameters
    assert _state_snapshot(env) == before