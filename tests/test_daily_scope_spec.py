"""Focused data-only daily scope spec checks; no Source, READY or execution."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import fields, replace
import json

import pytest

from aq_next.core.models import FeeProfile
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.daily_scope_spec import (
    DailyScopeSpecError,
    build_daily_scope_task_spec_draft,
)
from aq_next.execution.finite_policy import SimulationRule
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_manifest,
)
from aq_next.paper_account_config import (
    _canonical,
    _preset_policy_nonrisk_projection,
)
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_task import (
    _due_tick,
    _install_future_scope,
    _request,
    _resolve,
)


_ALLOWED_FIELDS = frozenset({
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


def _changed_fields(left, right) -> set[str]:
    return {
        field.name
        for field in fields(left)
        if getattr(left, field.name) != getattr(right, field.name)
    }


def _assert_data_only(draft, *, root, context) -> None:
    assert draft.scope_id == context.scope.scope_id
    assert draft.task_key == context.task_key
    assert draft.root_configuration_digest == root.account_configuration_digest
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False
    assert draft.spec.real_data_ready is False
    assert draft.spec.trusted_clock_ready is False
    assert draft.spec.model_ready is False
    assert draft.spec.paper_fill_ready is False
    assert draft.spec.account_configuration_schema == root.account_configuration_schema
    assert draft.spec.account_configuration_digest == root.account_configuration_digest
    assert draft.spec.account_id == root.account_id
    assert draft.spec.initial_cash == root.initial_cash
    assert draft.spec.strategy_version == root.strategy_version
    assert draft.spec.model_grant_id == root.model_grant_id
    assert draft.spec.model_grant_version == root.model_grant_version
    assert draft.spec.model_account_id == root.model_account_id
    assert draft.spec.model_name == root.model_name
    assert draft.spec.model_provider_id == root.model_provider_id
    assert draft.spec.data_binding_id == root.data_binding_id
    assert draft.spec.clock_binding_id == root.clock_binding_id
    assert _changed_fields(root, draft.spec) <= _ALLOWED_FIELDS


def test_root_future_and_retained_old_scope_project_only_selected_data(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    root_spec = app.spec
    root_scope = root_daily_scope_version(root_spec)

    root_request = _request(app._scheduler, _due_tick(app._scheduler))
    root_context = _resolve(host, root_request)
    root_draft = build_daily_scope_task_spec_draft(
        root_spec=root_spec, task_context=root_context,
    )
    _assert_data_only(root_draft, root=root_spec, context=root_context)
    assert _changed_fields(root_spec, root_draft.spec) == set()
    assert root_draft.scope_id == root_scope.scope_id
    assert root_draft.spec.schedule == root_spec.schedule
    assert root_draft.spec.policy.manifest() == root_scope.policy.manifest()

    _install_future_scope(host)
    future_request = _request(app._scheduler, _due_tick(app._scheduler))
    future_context = _resolve(host, future_request)
    future_draft = build_daily_scope_task_spec_draft(
        root_spec=root_spec, task_context=future_context,
    )
    _assert_data_only(future_draft, root=root_spec, context=future_context)
    future_changed = _changed_fields(root_spec, future_draft.spec)
    assert future_changed <= _ALLOWED_FIELDS
    assert future_draft.scope_id != root_scope.scope_id
    assert future_draft.spec.schedule == future_context.schedule
    assert future_draft.spec.calendar_days == future_context.scope.trading_days
    assert future_draft.spec.symbols == future_context.scope.symbols

    retained_context = _resolve(host, root_request)
    retained_draft = build_daily_scope_task_spec_draft(
        root_spec=root_spec, task_context=retained_context,
    )
    assert retained_draft.scope_id == root_scope.scope_id
    assert retained_draft.spec == root_draft.spec


def test_explicit_policy_allows_only_the_existing_risk_projection(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    root_spec = app.spec
    context = _resolve(
        host,
        _request(app._scheduler, _due_tick(app._scheduler)),
    )
    selected = context.scope.policy

    changed_manifest = deepcopy(selected.manifest())
    changed_manifest["max_cash_fraction"] = "0.10"
    allowed_policy = paper_default_policy_from_manifest(
        json.loads(_canonical(changed_manifest))
    )
    draft = build_daily_scope_task_spec_draft(
        root_spec=root_spec,
        task_context=context,
        execution_policy=allowed_policy,
    )
    assert type(draft.spec.policy) is PaperDefaultPolicy
    assert draft.spec.policy.max_cash_fraction == "0.10"
    assert (
        _preset_policy_nonrisk_projection(draft.spec.policy.manifest())
        == _preset_policy_nonrisk_projection(selected.manifest())
    )
    bundle = json.loads(draft.spec.execution_bundle_json)
    assert bundle["policy_manifest"] == json.loads(
        _canonical(allowed_policy.manifest())
    )

    fee_profile = replace(
        selected.fee_profiles[0],
        known_at="2000-01-01T00:00:00+08:00",
    )
    fee_policy = replace(
        selected,
        fee_profiles=(fee_profile, *selected.fee_profiles[1:]),
    )
    source_block = json.loads(selected.daily_open_json)
    source_block["source_provider_contract_ids"] = ["CONTROLLED-OTHER-SOURCE"]
    source_policy = replace(
        selected,
        daily_open_json=_canonical(source_block),
    )
    universe_rule = replace(
        selected.rules[0],
        instrument_id="000001.SZ",
    )
    universe_policy = replace(
        selected,
        rules=(universe_rule, *selected.rules[1:]),
    )

    for bad_policy in (fee_policy, source_policy, universe_policy):
        with pytest.raises(DailyScopeSpecError) as refusal:
            build_daily_scope_task_spec_draft(
                root_spec=root_spec,
                task_context=context,
                execution_policy=bad_policy,
            )
        assert refusal.value.code == (
            "DAILY_SCOPE_SPEC_POLICY_NONRISK_CHANGE_REFUSED"
        )


def test_foreign_or_malformed_inputs_and_readiness_are_refused_or_cleared(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    root_spec = app.spec
    root_request = _request(app._scheduler, _due_tick(app._scheduler))
    root_context = _resolve(host, root_request)

    foreign_root = replace(
        root_spec,
        account_configuration_digest="a" * 64,
    )
    with pytest.raises(DailyScopeSpecError) as refusal:
        build_daily_scope_task_spec_draft(
            root_spec=foreign_root, task_context=root_context,
        )
    assert refusal.value.code == "DAILY_SCOPE_SPEC_CONTEXT_INVALID"

    with pytest.raises(DailyScopeSpecError) as refusal:
        build_daily_scope_task_spec_draft(
            root_spec=root_spec,
            task_context=replace(
                root_context,
                root_configuration_digest="b" * 64,
            ),
        )
    assert refusal.value.code == "DAILY_SCOPE_SPEC_CONTEXT_INVALID"

    with pytest.raises(DailyScopeSpecError) as refusal:
        build_daily_scope_task_spec_draft(
            root_spec=root_spec,
            task_context={"task_key": root_context.task_key},
        )
    assert refusal.value.code == "DAILY_SCOPE_SPEC_CONTEXT_INVALID"

    _install_future_scope(host)
    future_context = _resolve(
        host,
        _request(app._scheduler, _due_tick(app._scheduler)),
    )
    malformed_schedule = replace(
        future_context.schedule,
        daily_scope_binding_json="{}",
    )
    with pytest.raises(DailyScopeSpecError) as refusal:
        build_daily_scope_task_spec_draft(
            root_spec=root_spec,
            task_context=replace(future_context, schedule=malformed_schedule),
        )
    assert refusal.value.code == "DAILY_SCOPE_SPEC_CONTEXT_INVALID"

    readiness_root = replace(
        root_spec,
        real_data_ready=True,
        trusted_clock_ready=True,
    )
    readiness_draft = build_daily_scope_task_spec_draft(
        root_spec=readiness_root,
        task_context=root_context,
    )
    assert readiness_draft.spec.real_data_ready is False
    assert readiness_draft.spec.trusted_clock_ready is False
    assert readiness_draft.spec.model_ready is False
    assert readiness_draft.spec.paper_fill_ready is False
    assert readiness_draft.source_authority is False
    assert readiness_draft.activation_authority is False
    assert readiness_draft.execution_authority is False
