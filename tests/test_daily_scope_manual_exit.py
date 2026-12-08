"""Controlled D032 manual exit selection; no product Source or order admission."""

from dataclasses import replace

import pytest

from aq_next.execution.coordinator import (
    manual_daily_scope_execution_policy,
    manual_daily_scope_exit_binding,
)
from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
from aq_next.persistence.ledger import LedgerError, canonical
from test_daily_scope_account_holdings import HELD_INSTRUMENT_ID
from test_daily_scope_exit_selection import _archive_version, _bind, _select
from test_daily_scope_manual_application import _current_context
from test_daily_scope_order import scope_order_env
from test_daily_preset_owner import daily_preset_host


def test_registered_manual_exit_matches_current_scope_risk_and_remains_sell_only(
    scope_order_env,
):
    env = scope_order_env
    version = _archive_version(env)
    _bind(env, version)
    selected = _select(env)
    risk = selected.current_risk_policy
    exit_binding = manual_daily_scope_exit_binding(
        selected, instrument_id=HELD_INSTRUMENT_ID, side="SELL",
    )
    assert exit_binding is not None
    assert manual_daily_scope_exit_binding(
        selected, close_available=True,
    ) == exit_binding
    policy = manual_daily_scope_execution_policy(
        env.ledger, selected.held_context.account_context,
        policy_id=exit_binding.policy.policy_id,
        calendar_id=exit_binding.calendar_id,
        held_exit_binding=exit_binding,
        current_risk_policy=risk,
    )
    assert policy is env.ledger.policies[exit_binding.policy.policy_id]
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_SELL_ONLY"):
        enforce_daily_held_exit_request(
            policy, instrument_id=HELD_INSTRUMENT_ID, side="BUY",
            calendar_id=exit_binding.calendar_id,
        )

    wrong_risk = replace(risk, policy_id="controlled-unregistered-current-risk")
    before = canonical(env.ledger.snapshot())
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_VERSION_BINDING_INVALID"):
        manual_daily_scope_execution_policy(
            env.ledger, selected.held_context.account_context,
            policy_id=policy.policy_id, calendar_id=exit_binding.calendar_id,
            held_exit_binding=exit_binding, current_risk_policy=wrong_risk,
        )
    with pytest.raises(LedgerError, match="DAILY_HELD_EXIT_VERSION_BINDING_INVALID"):
        manual_daily_scope_execution_policy(
            env.ledger, selected.held_context.account_context,
            policy_id=risk.policy_id, calendar_id=exit_binding.calendar_id,
            held_exit_binding=exit_binding, current_risk_policy=risk,
        )
    assert canonical(env.ledger.snapshot()) == before


def test_app_excluded_sell_requires_root_before_runtime_or_quote(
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
        "command_key": "controlled-excluded-sell-without-root-qualification",
        "operation": "SUBMIT", "account_id": app.spec.account_id,
        "expected_ledger_version": app._runtime._ledger.snapshot()["version"],
        "instrument_id": "CN.SH.600000", "side": "SELL",
        "quantity": 100, "limit_price": "10.00",
    }
    with pytest.raises(LedgerError, match="PAPER_RUNTIME_QUALIFICATION_REQUIRED"):
        app.preview_manual_order(request=request)

    assert context.scope.policy.policy_id
    assert calls == []
    assert canonical(app._runtime._ledger.snapshot()) == before
    assert host.owner._published is None
