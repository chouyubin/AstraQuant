"""Focused account-observation spec checks; no Source, READY or execution.

One test deliberately constructs a held instrument for pure consistency
validation only.  That construction is explicitly not actual held-book
selector evidence; Main's exact original account selector must re-prove any
real held set before integration.
"""
from __future__ import annotations

from dataclasses import fields, replace

import pytest

from aq_next.daily_scope_account_spec import (
    DailyScopeAccountSpecDraft,
    DailyScopeAccountSpecError,
    build_daily_scope_account_spec_draft,
)
from aq_next.daily_scope_lineage import root_daily_scope_version
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_account import _select
from test_daily_scope_source_view import _future_task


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
        item.name
        for item in fields(left)
        if getattr(left, item.name) != getattr(right, item.name)
    }


def _actual_schedule(host, context):
    """Return the one exact manifest supplied by Main's verified mapping."""
    manifests = host.application._scheduler._read_verified()["manifests"].values()
    matches = [
        manifest
        for manifest, _digest in manifests
        if (
            manifest.calendar_id == context.scope.calendar_id
            and manifest.trading_days == context.scope.trading_days
            and manifest.daily_scope_binding_json == context.scope.binding_json
        )
    ]
    assert len(matches) == 1, matches
    return matches[0]


def _assert_data_only(draft, *, root, context) -> None:
    assert type(draft) is DailyScopeAccountSpecDraft
    assert draft.scope_id == context.scope.scope_id
    assert draft.root_configuration_digest == root.account_configuration_digest
    assert draft.read_symbols == context.read_symbols
    assert draft.observation_trading_day == context.observation_trading_day
    assert draft.reference_trading_day == context.reference_trading_day
    assert draft.closing is context.closing
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False
    assert draft.spec.real_data_ready is False
    assert draft.spec.trusted_clock_ready is False
    assert draft.spec.model_ready is False
    assert draft.spec.paper_fill_ready is False
    assert draft.spec.account_id == root.account_id
    assert draft.spec.account_configuration_schema == root.account_configuration_schema
    assert draft.spec.account_configuration_digest == root.account_configuration_digest
    assert draft.spec.strategy_version == root.strategy_version
    assert draft.spec.model_grant_id == root.model_grant_id
    assert draft.spec.model_grant_version == root.model_grant_version
    assert draft.spec.model_account_id == root.model_account_id
    assert draft.spec.model_name == root.model_name
    assert draft.spec.model_provider_id == root.model_provider_id
    assert draft.spec.data_binding_id == root.data_binding_id
    assert draft.spec.clock_binding_id == root.clock_binding_id
    assert draft.spec.universe_mode == root.universe_mode
    assert draft.spec.research_mode == root.research_mode


def test_late_day_root_observation_projects_and_retains_original_root_data(
    daily_preset_host,
):
    host = daily_preset_host
    root = host.application.spec
    root_scope = root_daily_scope_version(root)
    before = canonical(host.application._runtime._ledger.snapshot())
    head = host.application._scheduler._read_verified()["head"]

    context = _select(host, trading_day="2026-11-03")
    schedule = _actual_schedule(host, context)
    draft = build_daily_scope_account_spec_draft(
        root_spec=root, account_context=context, schedule=schedule,
    )

    _assert_data_only(draft, root=root, context=context)
    assert context.scope.scope_id == root_scope.scope_id
    assert context.closing is True
    assert context.observation_trading_day == context.reference_trading_day == "2026-11-03"
    assert draft.spec == root
    assert draft.spec.schedule == root.schedule
    assert draft.spec.symbols == root_scope.symbols
    assert draft.read_symbols == tuple(sorted(root_scope.symbols))
    assert _changed_fields(root, draft.spec) == set()
    assert canonical(host.application._runtime._ledger.snapshot()) == before
    assert host.application._scheduler._read_verified()["head"] == head


def test_published_future_calendar_after_finite_root_tail_keeps_account_identity(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application

    _future_draft, _task = _future_task(host)
    context = _select(host)
    schedule = _actual_schedule(host, context)
    root = app.spec
    root_scope = root_daily_scope_version(root)
    before_ledger = canonical(app._runtime._ledger.snapshot())
    before_head = app._scheduler._read_verified()["head"]

    assert context.scope.trading_days == (
        "2026-11-04", "2026-11-05", "2026-11-06",
    )
    assert context.scope.trading_days[-1] > root_scope.trading_days[-1]
    assert "2026-11-06" not in root_scope.trading_days
    assert context.scope.scope_id != root_scope.scope_id
    assert context.scope.binding_json == _future_draft.binding_json
    assert context.observation_trading_day == "2026-11-05"
    assert context.reference_trading_day == "2026-11-05"
    assert context.closing is False

    draft = build_daily_scope_account_spec_draft(
        root_spec=root, account_context=context, schedule=schedule,
    )

    _assert_data_only(draft, root=root, context=context)
    assert draft.spec.symbols == context.scope.symbols
    assert draft.spec.calendar_id == context.scope.calendar_id
    assert draft.spec.calendar_days == context.scope.trading_days
    assert draft.spec.schedule == schedule
    assert draft.read_symbols == tuple(sorted(context.scope.symbols))
    assert _changed_fields(root, draft.spec) <= _ALLOWED_FIELDS
    assert canonical(app._runtime._ledger.snapshot()) == before_ledger
    assert app._scheduler._read_verified()["head"] == before_head
    assert app.spec is root and app._runtime._daily_research_spec is root
    assert host.owner._published is None
    assert host.resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}


def test_held_read_union_is_pure_consistency_not_selector_evidence(
    daily_preset_host,
):
    host = daily_preset_host
    root = host.application.spec
    context = _select(host, trading_day="2026-11-03")
    schedule = _actual_schedule(host, context)
    business_symbols = set(context.scope.symbols)

    # Constructed held book for PURE held-set validation only; this is NOT
    # actual held-book selector evidence and grants no order membership.
    held_id = "CN.SZ.999999"
    held_read = "999999.SZ"
    assert held_read not in business_symbols
    held_context = replace(
        context,
        held_instrument_ids=(held_id,),
        read_symbols=tuple(sorted((*context.read_symbols, held_read))),
    )

    draft = build_daily_scope_account_spec_draft(
        root_spec=root, account_context=held_context, schedule=schedule,
    )
    assert draft.read_symbols == tuple(sorted((*business_symbols, held_read)))
    assert held_read in draft.read_symbols
    assert held_read not in draft.spec.symbols
    assert draft.spec.symbols == context.scope.symbols
    assert draft.source_authority is False
    assert draft.activation_authority is False
    assert draft.execution_authority is False
    assert not any((
        draft.spec.real_data_ready,
        draft.spec.trusted_clock_ready,
        draft.spec.model_ready,
        draft.spec.paper_fill_ready,
    ))

    missing_read = replace(held_context, read_symbols=context.read_symbols)
    extra_read = replace(
        context,
        read_symbols=tuple(sorted((*context.read_symbols, held_read))),
    )
    for inconsistent in (
        missing_read,
        extra_read,
        replace(context, root_configuration_digest="a" * 64),
        replace(context, observation_trading_day="2026-11-3"),
        replace(context, reference_trading_day="2026-11-04"),
        replace(held_context, held_instrument_ids=("CN.SZ.X99999",)),
    ):
        with pytest.raises(DailyScopeAccountSpecError) as refusal:
            build_daily_scope_account_spec_draft(
                root_spec=root, account_context=inconsistent, schedule=schedule,
            )
        assert refusal.value.code == "DAILY_SCOPE_ACCOUNT_SPEC_CONTEXT_INVALID"

    with pytest.raises(DailyScopeAccountSpecError) as schedule_refusal:
        build_daily_scope_account_spec_draft(
            root_spec=root,
            account_context=context,
            schedule=replace(schedule, calendar_id="foreign-calendar"),
        )
    assert schedule_refusal.value.code == "DAILY_SCOPE_ACCOUNT_SPEC_CONTEXT_INVALID"