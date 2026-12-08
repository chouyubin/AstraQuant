"""Focused daily-listing gates for new DAILY_NEXT_OPEN BUY plans."""

from __future__ import annotations

from dataclasses import replace as dataclass_replace
import inspect
from types import SimpleNamespace

import pytest

from aq_next.persistence.ledger import LedgerError
from test_daily_open_coordinator import coordinator, intent, marks_for
from test_daily_open_ledger import DAYS, daily as _daily_fixture
from test_coordinator_manual_preview import (
    INSTRUMENT as MINUTE_INSTRUMENT, manual_env, preview as minute_preview,
    preview_request as minute_preview_request,
)


INSTRUMENT_ID = "CN.SH.600000"
TARGET_DATE = DAYS[1]


@pytest.fixture
def daily(_daily_fixture):
    return _daily_fixture


def _facts(*, listing_date="1990-01-01", observed_at="2026-11-03T15:59:00+08:00"):
    return {
        "schema": "AQN-DAILY-LISTING-AGE/1",
        "instrument_id": INSTRUMENT_ID,
        "listing_date": listing_date,
        "observed_at": observed_at,
        "source_identity": "controlled-daily-listing-fixture",
        "response_digest": "0" * 64,
    }


def _recording_resolver(facts):
    calls = []

    def resolver(instrument_id, target_date, **binding):
        calls.append((instrument_id, target_date, binding))
        return facts

    resolver.calls = calls
    return resolver


def _ledger(daily):
    return daily[0] if isinstance(daily, tuple) else daily


def _policy_and_calendar(daily):
    ledger = _ledger(daily)
    policy = daily[1] if isinstance(daily, tuple) else next(iter(ledger.policies.values()))
    policy_id = getattr(policy, "policy_id", None) or next(iter(ledger.policies))
    calendar_id = next(iter(ledger.calendars))
    return policy_id, calendar_id


def _bindings(daily):
    reading = _ledger(daily).clock()
    return {
        "decision_at": reading.lower.isoformat(),
        "knowledge_cutoff": reading.lower.isoformat(),
        "reading": reading,
    }


def _direct_intent(version, **overrides):
    value = intent(version=version)
    return dataclass_replace(value, **overrides) if overrides else value


def _coordinator(daily, **kwargs):
    if "valuation_resolver" not in kwargs:
        kwargs["valuation_resolver"] = (
            lambda symbols, target_date, **binding:
            marks_for(daily, symbols, target_date, **binding)
        )
    return coordinator(daily, **kwargs)


def _call_manual(coordinator_obj, **values):
    signature = inspect.signature(coordinator_obj._manual_plan)
    kwargs = {
        key: value for key, value in values.items()
        if key in signature.parameters
    }
    missing = [
        name for name, parameter in signature.parameters.items()
        if name not in kwargs
        and parameter.default is inspect.Parameter.empty
        and name != "self"
    ]
    if missing:
        raise AssertionError(f"manual plan missing fixture values: {missing}")
    return coordinator_obj._manual_plan(**kwargs)


def test_constructor_rejects_non_callable_daily_listing_resolver(daily):
    with pytest.raises(LedgerError) as excinfo:
        _coordinator(daily, daily_listing_resolver=object())
    assert excinfo.value.code == "DAILY_LISTING_RESOLVER_INVALID"


def test_nonweighted_daily_buy_gates_on_current_policy_and_facts(daily):
    policy_id, calendar_id = _policy_and_calendar(daily)
    binding = _bindings(daily)
    version = _ledger(daily).snapshot()["version"]
    mature = _recording_resolver(_facts())

    plan = _coordinator(daily, daily_listing_resolver=mature)._plan(
        _direct_intent(1), TARGET_DATE, policy_id, calendar_id,
        expected_version=version,
        decision_at=binding["decision_at"],
        knowledge_cutoff=binding["knowledge_cutoff"],
    )
    assert "terms" in plan
    assert mature.calls and mature.calls[0][0] == INSTRUMENT_ID
    assert mature.calls[0][2]["policy"] is _ledger(daily).policies[policy_id]

    before = _ledger(daily).snapshot()["version"]
    too_young = _recording_resolver(_facts(listing_date=TARGET_DATE))
    with pytest.raises(LedgerError) as excinfo:
        _coordinator(daily, daily_listing_resolver=too_young)._plan(
            _direct_intent(1), TARGET_DATE, policy_id, calendar_id,
            expected_version=before,
            decision_at=binding["decision_at"],
            knowledge_cutoff=binding["knowledge_cutoff"],
        )
    assert excinfo.value.code == "NEW_LISTING_CALENDAR_AGE_NOT_MET"
    assert _ledger(daily).snapshot()["version"] == before

    missing = coordinator(daily)
    with pytest.raises(LedgerError) as excinfo:
        missing._plan(
            _direct_intent(1), TARGET_DATE, policy_id, calendar_id,
            expected_version=before,
            decision_at=binding["decision_at"],
            knowledge_cutoff=binding["knowledge_cutoff"],
        )
    assert excinfo.value.code == "DAILY_LISTING_RESOLVER_UNAVAILABLE"
    assert _ledger(daily).snapshot()["version"] == before


def test_weighted_daily_buy_gates_only_positive_buy_plan(daily):
    policy_id, calendar_id = _policy_and_calendar(daily)
    binding = _bindings(daily)
    version = _ledger(daily).snapshot()["version"]
    resolver = _recording_resolver(_facts())

    plan = _coordinator(daily, daily_listing_resolver=resolver)._plan(
        _direct_intent(2, target_weight_bps=1_000),
        TARGET_DATE, policy_id, calendar_id,
        expected_version=version,
        decision_at=binding["decision_at"],
        knowledge_cutoff=binding["knowledge_cutoff"],
    )
    assert "terms" in plan
    assert resolver.calls and resolver.calls[0][0] == INSTRUMENT_ID

    # HOLD returns before weighted planning, so no listing callback is made.
    hold_resolver = _recording_resolver(_facts())
    hold = _coordinator(daily, daily_listing_resolver=hold_resolver)._plan(
        _direct_intent(1, action="HOLD"),
        TARGET_DATE, policy_id, calendar_id,
        expected_version=version,
        decision_at=binding["decision_at"],
        knowledge_cutoff=binding["knowledge_cutoff"],
    )
    assert hold.get("hold") is True
    assert hold_resolver.calls == []


@pytest.mark.parametrize("version", (1, 2))
def test_current_registered_stricter_months_change_real_planning(daily, version):
    ledger, original, _clock = daily
    resolver = _recording_resolver(_facts(listing_date="2025-01-01"))
    bindings = _bindings(daily)
    owner = _coordinator(daily, daily_listing_resolver=resolver)
    baseline = owner._plan(
        _direct_intent(version), TARGET_DATE, original.policy_id, "controlled-calendar",
        decision_at=bindings["decision_at"], knowledge_cutoff=bindings["knowledge_cutoff"],
    )
    assert baseline["terms"]["side"] == "BUY"
    stricter = dataclass_replace(
        original, policy_id="controlled-daily-listing-24", minimum_listing_calendar_months=24,
    )
    # Same original registry operation used by the application's policy binder;
    # this in-memory controlled policy does not issue source/trading authority.
    ledger.policies[stricter.policy_id] = stricter
    before = ledger.snapshot()
    with pytest.raises(LedgerError) as refused:
        owner._plan(
            _direct_intent(version), TARGET_DATE, stricter.policy_id, "controlled-calendar",
            decision_at=bindings["decision_at"], knowledge_cutoff=bindings["knowledge_cutoff"],
        )
    assert refused.value.code == "NEW_LISTING_CALENDAR_AGE_NOT_MET"
    assert resolver.calls[-1][2]["policy"] is stricter
    assert ledger.policies[original.policy_id] is original
    assert ledger.snapshot() == before


def test_sub_lot_weighted_no_order_skips_listing_source(daily):
    ledger, policy, _clock = daily
    bindings = _bindings(daily)

    def forbidden(*_args, **_kwargs):
        pytest.fail("No-order plan requested listing facts")

    owner = _coordinator(daily, daily_listing_resolver=forbidden)
    before = ledger.snapshot()
    result = owner._plan(
        _direct_intent(2, target_weight_bps=1), TARGET_DATE,
        policy.policy_id, "controlled-calendar",
        decision_at=bindings["decision_at"], knowledge_cutoff=bindings["knowledge_cutoff"],
    )
    assert result["no_order"] is True and result["reason"] == "LOT_BELOW_MIN"
    assert ledger.snapshot() == before


def test_daily_buy_preview_binds_listing_callback_and_detects_replacement(daily):
    ledger, policy, _clock = daily
    owner = _coordinator(daily, daily_listing_resolver=_recording_resolver(_facts()))
    state = ledger.snapshot()
    request = {
        "schema": owner._MANUAL_PREVIEW_REQUEST_SCHEMA,
        "command_key": "controlled-daily-listing-preview",
        "operation": "SUBMIT", "account_id": state["account_id"],
        "expected_ledger_version": state["version"], "instrument_id": INSTRUMENT_ID,
        "side": "BUY", "quantity": 100, "limit_price": "10.00",
    }
    shown = owner.preview_manual_order(
        request=request, account_id=state["account_id"],
        expected_ledger_version=state["version"], target_date=TARGET_DATE,
        policy_id=policy.policy_id, calendar_id="controlled-calendar",
    )
    assert shown["status"] == "PREVIEW_READY", shown
    assert "listing_resolver_digest" in shown["evidence"]["execution_binding"]
    _saved_request, record = owner._manual_preview_record(request["command_key"])
    owner._daily_listing_resolver = _recording_resolver(_facts())
    assert owner._manual_preview_current(shown, record, None) == (
        "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED",
    )
    assert ledger.snapshot() == state


def test_minute_preview_keeps_original_execution_binding(manual_env):
    _path, _lease, ledger, owner, _policy = manual_env

    def forbidden(*_args, **_kwargs):
        pytest.fail("Minute preview requested daily listing facts")

    owner._daily_listing_resolver = forbidden
    request = minute_preview_request(
        ledger, "controlled-minute-listing-ignored", instrument_id=MINUTE_INSTRUMENT,
        side="BUY", quantity=100, limit_price="10.00",
    )
    shown = minute_preview(owner, ledger, request)
    assert shown["status"] == "PREVIEW_READY", shown
    assert set(shown["evidence"]["execution_binding"]) == {
        "price_resolver_digest", "phase_resolver_digest", "risk_gate_binding_digest",
    }


def test_manual_daily_buy_gates_and_sell_bypasses(daily):
    policy_id, calendar_id = _policy_and_calendar(daily)
    policy = _ledger(daily).policies[policy_id]
    reading = _ledger(daily).clock()
    base = dict(
        account_id=_ledger(daily).snapshot()["account_id"],
        instrument_id=INSTRUMENT_ID,
        target_date=TARGET_DATE,
        policy=policy,
        calendar_id=calendar_id,
        policy_id=policy_id,
        side="BUY",
        quantity=100,
        limit_price="10.00",
        reading=reading,
    )
    manual_values = {
        **base,
        "knowledge_cutoff": reading.lower.isoformat(),
        "decision_at": reading.lower.isoformat(),
    }
    mature = _recording_resolver(_facts())
    plan = _call_manual(
        _coordinator(daily, daily_listing_resolver=mature), **manual_values,
    )
    assert "terms" in plan
    assert mature.calls

    sell_resolver = _recording_resolver(_facts())
    with pytest.raises(LedgerError) as excinfo:
        _call_manual(
            _coordinator(daily, daily_listing_resolver=sell_resolver),
            **{**manual_values, "side": "SELL"},
        )
    # The original sellable/quantity guard still runs first; no listing
    # resolver is consulted for SELL.
    assert excinfo.value.code == "INSUFFICIENT_SELLABLE"
    assert sell_resolver.calls == []


def test_saved_intent_retry_rechecks_but_accepted_receipt_replays(daily):
    policy_id, calendar_id = _policy_and_calendar(daily)
    binding = _bindings(daily)
    task = _direct_intent(1)
    first_version = _ledger(daily).snapshot()["version"]
    first_resolver = _recording_resolver(_facts())

    def stop_after_plan():
        raise LedgerError("TEST_AUTOMATIC_PLAN_GUARD")

    with pytest.raises(LedgerError) as excinfo:
        _coordinator(daily, daily_listing_resolver=first_resolver).submit_intent(
            task, target_date=TARGET_DATE, policy_id=policy_id,
            calendar_id=calendar_id, expected_version=first_version,
            decision_at=binding["decision_at"],
            knowledge_cutoff=binding["knowledge_cutoff"],
            automatic_plan_guard=stop_after_plan,
        )
    assert excinfo.value.code == "TEST_AUTOMATIC_PLAN_GUARD"
    assert first_resolver.calls

    retry_resolver = _recording_resolver(_facts())
    retry = _coordinator(daily, daily_listing_resolver=retry_resolver).submit_intent(
        task, target_date=TARGET_DATE, policy_id=policy_id,
        calendar_id=calendar_id, expected_version=first_version,
        decision_at=binding["decision_at"],
        knowledge_cutoff=binding["knowledge_cutoff"],
    )
    assert retry.get("state") == "ACCEPTED"
    assert retry_resolver.calls

    replay_resolver = _recording_resolver(_facts())
    replay = _coordinator(daily, daily_listing_resolver=replay_resolver).submit_intent(
        task, target_date=TARGET_DATE, policy_id=policy_id,
        calendar_id=calendar_id, expected_version=first_version,
        decision_at=binding["decision_at"],
        knowledge_cutoff=binding["knowledge_cutoff"],
    )
    assert replay == retry
    assert replay_resolver.calls == []


def test_manual_submit_daily_buy_final_recheck(daily):
    policy_id, calendar_id = _policy_and_calendar(daily)
    command_key = "manual-daily-listing-final-recheck"
    request = dict(
        command_key=command_key,
        instrument_id=INSTRUMENT_ID,
        side="BUY",
        quantity=100,
        limit_price="10.00",
        target_date=TARGET_DATE,
        policy_id=policy_id,
        calendar_id=calendar_id,
    )
    attempts = {"count": 0}

    def once_then_missing(instrument_id, target_date, **binding):
        attempts["count"] += 1
        return _facts() if attempts["count"] == 1 else None

    before = _ledger(daily).snapshot()["version"]
    with pytest.raises(LedgerError) as excinfo:
        _coordinator(
            daily, daily_listing_resolver=once_then_missing,
        ).submit_manual_order(**request)
    assert excinfo.value.code == "DAILY_LISTING_FACTS_UNAVAILABLE"
    assert attempts["count"] == 2
    assert _ledger(daily).snapshot()["version"] == before

    mature = _recording_resolver(_facts())
    accepted = _coordinator(
        daily, daily_listing_resolver=mature,
    ).submit_manual_order(**request)
    assert accepted.get("state") == "ACCEPTED"
    assert mature.calls

    replay = _coordinator(daily).submit_manual_order(**request)
    assert replay == accepted
