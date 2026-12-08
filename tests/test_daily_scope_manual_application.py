"""Controlled D031 App data binding; no Source grant, model or order admission."""
import hashlib
from dataclasses import replace

import pytest

from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.coordinator import (
    manual_daily_scope_binding, manual_daily_scope_execution_policy,
)
from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy, _register_and_bind
from aq_next.daily_scope_account import resolve_daily_scope_account_context
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.paper_application import PaperApplicationError
from aq_next.persistence.ledger import LedgerError, canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_source_view import _future_task
from test_daily_scope_task import _due_tick
from test_daily_source_consumer_binding import ControlledClock
from test_daily_scope_order import scope_order_env
import test_daily_scope_task as task_fixtures


def _current_context(host):
    draft, _task = _future_task(host)
    clock = ControlledClock()
    clock.value = "2026-11-05T16:00:00+08:00"
    host.application._runtime._ledger.clock = clock
    return draft, host.application._resolve_daily_scope_account_context()


def test_current_manual_binding_targets_new_calendar_without_mutating_root_or_book(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    draft, context = _current_context(host)
    root = app.spec
    before = canonical(app._runtime._ledger.snapshot())
    head = app._scheduler._read_verified()["head"]

    policy_id, calendar_id, binding = app._manual_order_preset_context(
        None, daily_scope_context=context,
    )

    assert policy_id == draft.policy_draft.policy.policy_id != root.policy.policy_id
    assert calendar_id == draft.schedule.calendar_id != root.calendar_id
    assert binding["calendar_id"] == calendar_id
    assert binding["policy_manifest_digest"] == hashlib.sha256(
        canonical(context.scope.policy.manifest()).encode("utf-8"),
    ).hexdigest()
    assert app._runtime._manual_order_target_date(
        policy_id, calendar_id, reading=context.reading,
    ) == "2026-11-06"
    assert app.spec is root and app._runtime._daily_research_spec is root
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert app._scheduler._read_verified()["head"] == head
    assert host.owner._published is None
    assert host.resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}


def test_manual_selection_rejects_context_after_original_scheduler_append(daily_preset_host):
    host = daily_preset_host
    app = host.application
    _draft, context = _current_context(host)
    _due_tick(app._scheduler)
    before = canonical(app._runtime._ledger.snapshot())

    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_STALE"):
        app._manual_order_preset_context(None, daily_scope_context=context)

    assert canonical(app._runtime._ledger.snapshot()) == before


def test_app_new_manual_preview_keeps_missing_root_qualification_before_runtime(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    _draft, context = _current_context(host)
    before = canonical(app._runtime._ledger.snapshot())
    calls = []

    def forbidden_runtime(**_kwargs):
        calls.append("runtime")
        raise AssertionError("missing Root qualification reached manual collection")

    monkeypatch.setattr(app._runtime, "preview_manual_order", forbidden_runtime)
    request = {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "controlled-current-scope-preview-without-root-qualification",
        "operation": "SUBMIT", "account_id": app.spec.account_id,
        "expected_ledger_version": app._runtime._ledger.snapshot()["version"],
        "instrument_id": context.scope.policy.rules[0].instrument_id,
        "side": "BUY", "quantity": 100, "limit_price": "10.00",
    }
    with pytest.raises(LedgerError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        app.preview_manual_order(request=request)

    assert calls == []
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert host.owner._published is None


def test_close_preview_requires_root_before_runtime_collection(daily_preset_host, monkeypatch):
    host = daily_preset_host
    app = host.application
    _current_context(host)
    before = canonical(app._runtime._ledger.snapshot())
    calls = []

    def forbidden_runtime(**_kwargs):
        calls.append("close-preview")
        raise AssertionError("missing Root qualification reached close collection")

    monkeypatch.setattr(app._runtime, "preview_close_available", forbidden_runtime)
    request = {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "controlled-daily-close-without-root-qualification",
        "operation": "CLOSE_AVAILABLE", "account_id": app.spec.account_id,
        "expected_ledger_version": app._runtime._ledger.snapshot()["version"],
    }
    with pytest.raises(LedgerError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        app.preview_manual_order(request=request)

    assert calls == []
    assert canonical(app._runtime._ledger.snapshot()) == before


def test_original_risk_owner_keeps_retained_rule_out_of_current_buy_universe(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    original_proposal = task_fixtures._universe_proposal
    monkeypatch.setattr(
        task_fixtures, "_universe_proposal",
        lambda parent, **kwargs: original_proposal(
            parent, items=("000001.SZ",), **kwargs,
        ),
    )
    _future_task(host)
    clock = ControlledClock()
    clock.value = "2026-11-04T16:00:00+08:00"
    app._runtime._ledger.clock = clock
    hub = app._ensure_risk_hub()
    assert hub is not None
    raw = app._runtime._coordinator._coordinator
    root = app.spec
    terms = daily_order_terms(
        root.policy, instrument_id="600000.SH", side="BUY", quantity=100,
        target_date="2026-11-05", decision_at=clock.value,
        knowledge_cutoff=clock.value, trading_days=root.calendar_days,
        calendar_id=root.calendar_id, strategy_id="controlled-retained-rule",
        limit_price="10.00",
    ).persisted()
    before = canonical(app._runtime._ledger.snapshot())

    # This is only the new local membership fence, never financial admission.
    # The original Root qualification and all risk/holding gates remain absent.
    with pytest.raises(LedgerError, match="DAILY_SCOPE_BUY_OUTSIDE_CURRENT_UNIVERSE"):
        raw.risk_gate._assert_daily_buy_scope(terms)
    raw.risk_gate._assert_daily_buy_scope({**terms, "side": "SELL"})

    assert canonical(app._runtime._ledger.snapshot()) == before
    assert host.owner._published is None


def test_registered_risk_variant_preserves_the_base_source_scope(scope_order_env):
    # The supported bare Ledger fixture isolates registration compatibility;
    # it has no App qualification or Session to override or bypass.
    env = scope_order_env
    ledger = env.ledger
    env.clock.value = "2026-11-03T16:00:00+08:00"

    def select():
        return resolve_daily_scope_account_context(
            ledger=ledger, scheduler=env.scheduler, snapshot_store=env.store,
            root_spec=env.spec, reading=env.clock(),
        )

    context = select()
    # Valid policy data is not an approved preset or a runtime capability.
    template = replace(
        env.spec.policy, policy_id="controlled-manual-risk-template",
        max_cash_fraction="0.25",
    )
    variant = _rebuild_daily_scope_risk_policy(
        context.scope, template, root_policy=env.spec.policy,
    )
    before = canonical(ledger.snapshot())
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_DECISION_BINDING_INVALID"):
        manual_daily_scope_execution_policy(
            ledger, context, policy_id=variant.policy_id,
            calendar_id=context.scope.calendar_id,
        )
    assert canonical(ledger.snapshot()) == before

    _register_and_bind(
        ledger, variant, context.scope.calendar_id, context.scope.trading_days,
        command_key="controlled-manual-risk-variant-bind",
    )
    context = select()
    before = canonical(ledger.snapshot())
    selected = manual_daily_scope_execution_policy(
        ledger, context, policy_id=variant.policy_id,
        calendar_id=context.scope.calendar_id,
    )
    binding = manual_daily_scope_binding(context, account_id=env.spec.account_id)
    assert selected is ledger.policies[variant.policy_id]
    assert selected.max_cash_fraction == "0.25"
    assert context.scope.policy.max_cash_fraction == "0.20"
    assert binding["policy_id"] == context.scope.policy.policy_id != selected.policy_id
    assert canonical(ledger.snapshot()) == before
    assert ledger.snapshot()["orders"] == {}
