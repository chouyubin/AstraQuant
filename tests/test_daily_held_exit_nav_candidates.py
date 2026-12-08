"""CONTROLLED original Ledger exit settlement/candidate days; no App or Source."""
from copy import deepcopy
import hashlib

import pytest

from aq_next.daily_scope_account import (
    resolve_daily_scope_account_context, resolve_daily_scope_account_nav_candidate_days,
)
from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.execution.daily_nav_candidates import DailyNavCandidatesError, daily_nav_candidate_days
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.persistence.ledger import canonical
from test_daily_scope_account_holdings import (
    FUTURE_UNIVERSE, HELD_INSTRUMENT_ID, _create_held_lot, _daily_fill_evidence,
)
from test_daily_scope_order import _publish_universe_scope, scope_order_env  # noqa: F401


def _accept_exit(env):
    root, _buy_id, *_rest = _create_held_lot(env)
    _publish_universe_scope(
        env, items=FUTURE_UNIVERSE, command_key="controlled-nav-exit-universe", version_hex="e",
    )
    current = resolve_daily_scope_account_context(
        ledger=env.ledger, scheduler=env.scheduler, snapshot_store=env.store,
        root_spec=env.spec, reading=env.clock(),
    ).scope
    policy = build_daily_held_exit_policy(
        original_daily_policy=root.policy, current_risk_policy=current.policy,
        held_instrument_ids=(HELD_INSTRUMENT_ID,), policy_id="controlled-nav-held-exit",
        calendar_id=current.calendar_id,
        calendar_digest=hashlib.sha256(canonical(list(current.trading_days)).encode("utf-8")).hexdigest(),
        scope_id=current.scope_id, configuration_id=env.spec.account_configuration_digest,
    )
    _register_and_bind(
        env.ledger, policy, current.calendar_id, current.trading_days,
        command_key="controlled-nav-held-exit-bind",
    )
    terms = daily_order_terms(
        policy, instrument_id=HELD_INSTRUMENT_ID, side="SELL", quantity=100,
        target_date="2026-11-05", decision_at=env.clock.value,
        knowledge_cutoff=env.clock.value, trading_days=current.trading_days,
        calendar_id=current.calendar_id, strategy_id="controlled-nav-exit", limit_price="9.00",
    )
    receipt = env.ledger.accept("controlled-nav-held-exit-order", env.ledger.snapshot()["version"], terms)
    return policy, current, receipt["order_id"]


def test_actual_exit_late_fill_retains_its_target_in_account_nav_candidates(scope_order_env):
    env = scope_order_env
    policy, scope, order_id = _accept_exit(env)
    env.clock.value = "2026-11-06T16:00:00+08:00"
    receipt = env.ledger.confirm(
        "controlled-nav-held-exit-fill", env.ledger.snapshot()["version"], order_id,
        _daily_fill_evidence(policy, target_date="2026-11-05", received_at="2026-11-05T15:36:00+08:00"),
    )
    assert receipt["state"] == "FILLED"
    before = canonical(env.ledger.snapshot())
    head = env.scheduler._read_verified()["head"]
    assert daily_nav_candidate_days(
        env.ledger.snapshot(), policy=policy, calendar_id=scope.calendar_id,
        trading_days=scope.trading_days, reading=env.clock(),
    ) == ("2026-11-05",)
    assert resolve_daily_scope_account_nav_candidate_days(
        ledger=env.ledger, scheduler=env.scheduler, snapshot_store=env.store,
        root_spec=env.spec, reading=env.clock(),
    ) == ("2026-11-05", "2026-11-04")
    assert canonical(env.ledger.snapshot()) == before
    assert env.scheduler._read_verified()["head"] == head
    assert all(lot["quantity"] == 0 for lot in env.ledger.snapshot()["lots"])


def test_exit_nav_candidates_refuse_foreign_calendar_and_buy_relabel(scope_order_env):
    env = scope_order_env
    policy, scope, order_id = _accept_exit(env)
    env.clock.value = "2026-11-06T16:00:00+08:00"
    state = env.ledger.snapshot()
    foreign = deepcopy(state)
    foreign["calendar_bindings"]["controlled-foreign-calendar"] = list(scope.trading_days)
    with pytest.raises(DailyNavCandidatesError, match="DAILY_NAV_CALENDAR_BINDING_MISMATCH"):
        daily_nav_candidate_days(
            foreign, policy=policy, calendar_id="controlled-foreign-calendar",
            trading_days=scope.trading_days, reading=env.clock(),
        )
    changed = deepcopy(state)
    changed["orders"][order_id]["terms"]["side"] = "BUY"
    with pytest.raises(DailyNavCandidatesError, match="DAILY_NAV_ORDER_BINDING_MISMATCH"):
        daily_nav_candidate_days(
            changed, policy=policy, calendar_id=scope.calendar_id,
            trading_days=scope.trading_days, reading=env.clock(),
        )
    assert env.ledger.snapshot() == state
