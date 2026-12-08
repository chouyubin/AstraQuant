"""Candidate ordering and the number of cycles a day.

Two gaps the expert audit found and this pins:

* the candidates one research cycle returns were consumed in the order the
  model happened to list them, with nothing giving a position the account
  already holds any priority over new exposure.
* the derived schedule carried a single ``run_times`` slot, so "one cycle per
  day" looked like a capability limit.  It never was: the scheduler has always
  built its slot grid from the cartesian product of days and runs.

What the reorder does and does not buy (stated plainly, because the first
version of this file overstated it)
--------------------------------------------------------------------
It changes the order in which candidates are *attempted*.  It does **not**,
today, change which of them are *accepted* -- and the reason is a property of
the rules, not of the ordering:

* a sell's resource requirement is ``max(0, fee - gross)``.  At any realistic
  price the proceeds dwarf the fees, so a sell reserves **no cash at all**
  (pinned in ``test_paper_bound_covers_full_domain.py``).  A buy therefore
  cannot consume cash a sell would have needed.
* a buy is capped at ``max_position`` shares per instrument, and the shipped
  rule sets ``max_position == max_quantity == buy_step == 100``, so at most one
  buy per instrument can be accepted however many are proposed.

So the reorder is currently **outcome-neutral for realistic inputs**: it makes
the intent list read in risk order, and it is the correct order if either of
those two properties ever changes (a sell whose fees exceed its proceeds, or a
position limit above the per-order quantity cap).  The tests below pin the
ordering itself and the two properties that currently make it a no-op, so that
when either property changes, this file is where the difference shows up.

Nothing here forces a trade: a candidate the ledger refuses is still refused,
and one the model did not propose is never invented.
"""

from __future__ import annotations

import pytest

from decimal import Decimal
from types import SimpleNamespace

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_account_config import (
    _DERIVED_FREEZE_TIME,
    _DERIVED_RUN_TIMES,
    _DERIVED_WINDOW_END,
    _DERIVED_WINDOW_START,
    derive_account_request,
)
from aq_next.paper_application import _INTENT_GROUP, _prioritise_intents, _research_scope
from aq_next.persistence.ledger import LedgerError, OrderTerms
from aq_next.research.decision_pipeline import _ROLE_DIRECTIONS


def _intent(action: str, instrument: str) -> SimpleNamespace:
    return SimpleNamespace(action=action, instrument_id=instrument)


def _ledger(*lots: str) -> dict:
    return {"lots": [{"instrument_id": name, "quantity": 100} for name in lots]}


def _actions(intents) -> list[str]:
    return [intent.action for intent in intents]


def _instruments(intents) -> list[str]:
    return [intent.instrument_id for intent in intents]


# --- 1. holdings are considered before new exposure -------------------------


def test_a_reduce_on_a_held_position_is_considered_before_a_buy() -> None:
    intents = [_intent("BUY", "600000.SH"), _intent("REDUCE", "000001.SZ")]

    ordered = _prioritise_intents(intents, _ledger("000001.SZ"))

    assert _actions(ordered) == ["REDUCE", "BUY"]


def test_an_exit_on_a_held_position_is_considered_before_a_buy() -> None:
    intents = [_intent("ADD", "600000.SH"), _intent("EXIT", "000001.SZ")]

    ordered = _prioritise_intents(intents, _ledger("000001.SZ"))

    assert _actions(ordered) == ["EXIT", "ADD"]


def test_a_hold_is_considered_after_the_orders_it_cannot_compete_with() -> None:
    """HOLD produces no order, so it must not sit ahead of one that does."""
    intents = [_intent("HOLD", "600000.SH"), _intent("BUY", "000001.SZ")]

    ordered = _prioritise_intents(intents, _ledger())

    assert _actions(ordered) == ["BUY", "HOLD"]


# --- 2. the model's own order survives inside a group -----------------------


def test_the_models_order_is_kept_within_a_group() -> None:
    buys = [_intent("BUY", "600000.SH"), _intent("BUY", "000001.SZ")]
    reductions = [_intent("EXIT", "000001.SZ"), _intent("REDUCE", "600000.SH")]

    assert _instruments(_prioritise_intents(buys, _ledger())) == _instruments(buys)
    assert _instruments(_prioritise_intents(reductions, _ledger("600000.SH", "000001.SZ"))) == (
        _instruments(reductions)
    )


def test_nothing_is_added_or_removed() -> None:
    intents = [
        _intent("BUY", "600000.SH"), _intent("HOLD", "000001.SZ"),
        _intent("REDUCE", "600000.SH"), _intent("ADD", "000001.SZ"),
    ]

    ordered = _prioritise_intents(intents, _ledger("600000.SH"))

    assert len(ordered) == len(intents)
    assert sorted(_instruments(ordered)) == sorted(_instruments(intents))


# --- 3. only a genuine reduction on a real position is promoted -------------


def test_a_reduce_on_an_instrument_the_account_does_not_hold_is_not_promoted() -> None:
    """It is not risk-reducing, and the ledger will refuse it anyway."""
    intents = [_intent("BUY", "600000.SH"), _intent("REDUCE", "000001.SZ")]

    ordered = _prioritise_intents(intents, _ledger("600000.SH"))

    assert _actions(ordered) == ["BUY", "REDUCE"]


def test_an_empty_account_has_no_holdings_to_prioritise() -> None:
    intents = [_intent("BUY", "600000.SH"), _intent("EXIT", "000001.SZ")]

    assert _actions(_prioritise_intents(intents, _ledger())) == ["BUY", "EXIT"]


def test_an_unknown_action_is_kept_and_not_promoted() -> None:
    """A new action must not be dropped, nor jump ahead of a closing one."""
    intents = [_intent("BUY", "600000.SH"), _intent("SCALE_IN", "000001.SZ")]

    ordered = _prioritise_intents(intents, _ledger("000001.SZ"))

    assert _actions(ordered) == ["BUY", "SCALE_IN"]


def test_the_instrument_conventions_are_matched_across_forms() -> None:
    """A lot recorded as ``600000.SH`` must match a candidate naming the
    canonical market-data form, and the other way round."""
    intents = [_intent("BUY", "000001.SZ"), _intent("EXIT", "CN.SH.600000")]

    ordered = _prioritise_intents(intents, _ledger("600000.SH"))

    assert _actions(ordered) == ["EXIT", "BUY"]


def test_every_action_the_research_layer_can_emit_has_a_defined_group() -> None:
    """ABSTAIN is the one direction that is not a candidate."""
    candidates = {action for action in _ROLE_DIRECTIONS if action != "ABSTAIN"}

    assert candidates == set(_INTENT_GROUP), (
        "the ordering groups and the research action vocabulary have drifted"
    )


# --- 4. more than one cycle a day -------------------------------------------


def _derived_schedule() -> dict:
    request = derive_account_request(
        {
            "symbols": ["600000.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "qwen3-4b",
            "model_provider_id": "llama-cpp",
            "trading_days": ["2026-09-21", "2026-09-22"],
        },
        account_id="acct-cycles",
        initial_cash="125000.00",
    )
    return request["schedule"]


def test_the_derived_schedule_runs_more_than_one_cycle_a_day() -> None:
    schedule = _derived_schedule()

    assert len(schedule["run_times"]) >= 2, (
        "a single daily cycle is not continuous operation"
    )
    assert schedule["run_times"] == list(_DERIVED_RUN_TIMES)


def test_every_cycle_sits_inside_the_window_and_before_the_freeze() -> None:
    schedule = _derived_schedule()

    for run in schedule["run_times"]:
        assert _DERIVED_WINDOW_START <= run < _DERIVED_WINDOW_END
        assert run < _DERIVED_FREEZE_TIME
    # The validator requires strictly increasing, unique run times.
    assert schedule["run_times"] == sorted(set(schedule["run_times"]))


# --- 5. the two properties that currently make the reorder a no-op ----------
#
# These are not decoration.  They are the reason the honest description of the
# reorder is "the attempts happen in risk order", not "starvation is fixed".
# If either assertion below stops holding, the reorder starts deciding
# outcomes and these tests are where that shows up.

_SYMBOL = "CN.SH.600000"
_TARGET = "2026-09-21"
_KNOWN_AT = "2026-09-18T00:00:00+08:00"


def _policy():
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=_KNOWN_AT, instruments=(_SYMBOL,)
    )


def _terms(side: str, limit: str, quantity: int = 100) -> OrderTerms:
    return OrderTerms(
        _SYMBOL, side, quantity, _TARGET, f"{_TARGET}T10:00:00+08:00",
        f"{_TARGET}T15:00:00+08:00", "PAPER_DEFAULT_POLICY", "cal", "B@1", limit,
        f"{_TARGET}T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _account(*, lots=(), cash: str = "1000000.00") -> dict:
    return {
        "origin": "PAPER_DEFAULT", "account_id": "paper-account-order",
        "cash": cash, "available_cash": cash, "initial_cash": cash, "version": 2,
        "_read_at": f"{_TARGET}T10:00:00+08:00", "lots": list(lots), "orders": {},
        "policy_bindings": {}, "calendar_bindings": {},
    }


def _lot(quantity: int = 100) -> dict:
    return {
        "instrument_id": _SYMBOL, "quantity": quantity, "cost": "1000.00",
        "sellable_date": _TARGET, "order_id": "O-1",
    }


@pytest.mark.parametrize("limit", ["9.95", "10.00", "100.00", "1000.00"])
def test_a_sell_reserves_no_cash_at_a_realistic_price(limit: str) -> None:
    """Property one: a sell's requirement is ``max(0, fee - gross)``, and at any
    realistic price that is zero -- even on an account with no cash at all.

    So a buy cannot consume cash a sell would have needed, and reordering the
    two cannot change whether the sell is accepted.
    """
    policy = _policy()

    resources = policy.resources(
        _terms("SELL", limit), _account(lots=[_lot()], cash="0.00")
    )

    assert resources.cash == Decimal("0.00")
    assert resources.shares == 100


def test_a_buy_is_refused_on_the_same_empty_account_the_sell_accepts() -> None:
    """The asymmetry that makes the property above meaningful."""
    policy = _policy()
    account = _account(lots=[_lot()], cash="0.00")

    assert policy.resources(_terms("SELL", "10.00"), account).cash == Decimal("0.00")
    with pytest.raises(LedgerError):
        policy.resources(_terms("BUY", "10.00"), account)


def test_the_shipped_rule_allows_at_most_one_buy_per_instrument() -> None:
    """Property two: ``max_position == max_quantity == buy_step``, so a second
    buy on the same instrument is refused by the position limit however the
    candidates are ordered.
    """
    policy = _policy()
    rule = policy.rule_for_instrument(_SYMBOL)

    assert rule.max_position == rule.max_quantity == rule.buy_step

    with pytest.raises(LedgerError) as failure:
        policy.resources(_terms("BUY", "10.00", quantity=200), _account())

    assert failure.value.code == "POSITION_RISK_LIMIT"


# --- 6. the second cycle of a day is really scheduled -----------------------
#
# The default moved from one run time to two.  That only means anything if the
# scheduler materialises a slot for each run and keeps them separate, so these
# tests exercise the mechanism rather than the constant.

def _derived_manifest():
    """The manifest the derivation actually produces, not a hand-built one."""
    from aq_next.paper_account_config import derive_account_request
    from aq_next.paper_scheduler import ScheduleManifest

    request = derive_account_request(
        {
            "symbols": ["600000.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "qwen3-4b",
            "model_provider_id": "llama-cpp",
            "trading_days": ["2026-09-21", "2026-09-22"],
        },
        account_id="acct-slots",
        initial_cash="125000.00",
    )
    schedule = request["schedule"]
    return ScheduleManifest(
        schedule_id=schedule["schedule_id"], version=schedule["version"],
        calendar_id=schedule["calendar_id"], trading_days=tuple(schedule["trading_days"]),
        run_times=tuple(schedule["run_times"]), window_start=schedule["window_start"],
        window_end=schedule["window_end"], freeze_time=schedule["freeze_time"],
        max_lateness_seconds=schedule["max_lateness_seconds"],
        max_clock_uncertainty_seconds=schedule["max_clock_uncertainty_seconds"],
    )


def test_the_schedule_materialises_a_slot_per_day_and_run() -> None:
    from aq_next.paper_scheduler import PaperScheduler

    manifest = _derived_manifest()
    slots = PaperScheduler._all_slots(manifest)

    assert len(slots) == len(manifest.trading_days) * len(manifest.run_times)
    assert len(slots) == 4, "two days times two runs"
    # Day-major order, as the cartesian product is built.
    assert [(s.date().isoformat(), s.strftime("%H:%M:%S")) for s in slots] == [
        ("2026-09-21", "10:00:00"), ("2026-09-21", "14:00:00"),
        ("2026-09-22", "10:00:00"), ("2026-09-22", "14:00:00"),
    ]


def test_the_two_runs_of_a_day_are_separate_tasks() -> None:
    """The dedup key includes the slot, so the afternoon run is not deduped away.

    This is the property that makes "two cycles a day" real rather than two
    entries in a list that collapse to one task.
    """
    from aq_next.paper_scheduler import PaperScheduler

    manifest = _derived_manifest()
    morning, afternoon = PaperScheduler._all_slots(manifest)[:2]

    assert morning.date() == afternoon.date()
    assert PaperScheduler._task_key(manifest, morning) != PaperScheduler._task_key(
        manifest, afternoon
    )


def test_the_afternoon_cycle_is_selectable_once_the_morning_one_has_run() -> None:
    """``_next_fields`` walks the slots and skips the ones already recorded."""
    from aq_next.paper_scheduler import PaperScheduler

    manifest = _derived_manifest()
    slots = PaperScheduler._all_slots(manifest)
    morning, afternoon = slots[0], slots[1]

    # Set the explicit activation boundary read by the scheduler projection.
    scheduler = PaperScheduler.__new__(PaperScheduler)
    scheduler._not_before = None
    day_start = morning.replace(hour=0, minute=0, second=0, microsecond=0)

    first_key, first_slot = scheduler._next_fields(manifest, day_start, {})
    assert (first_key, first_slot) == (
        PaperScheduler._task_key(manifest, morning), morning.isoformat()
    )

    # With the morning task recorded, the next slot is the same day's afternoon
    # run -- not the next day.
    second_key, second_slot = scheduler._next_fields(
        manifest, day_start, {first_key: {"state": "SUCCEEDED"}}
    )
    assert (second_key, second_slot) == (
        PaperScheduler._task_key(manifest, afternoon), afternoon.isoformat()
    )


# --- 6. holdings priority starts at the research scope, not only the ordering


def _instrument(symbol: str, instrument_id: str) -> SimpleNamespace:
    return SimpleNamespace(symbol=symbol, instrument_id=instrument_id)


SNAPSHOT_INSTRUMENTS = (
    _instrument("600000.SH", "CN.SH.600000"),
    _instrument("000001.SZ", "CN.SZ.000001"),
    _instrument("600519.SH", "CN.SH.600519"),
)


def test_a_held_instrument_outside_the_candidates_is_still_researched() -> None:
    """A position that dropped out of the new-opportunity list must not vanish.

    The configured universe is this cycle's *candidate* set.  A symbol the
    account holds is added to the research scope whether or not it is still a
    candidate, so it gets price evidence and read-only position facts -- which
    is what makes an EXIT or REDUCE candidate possible at all.
    """
    ledger = {"lots": [{"instrument_id": "CN.SZ.000001", "quantity": 100}], "orders": {}}

    scope, report = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope == ("600000.SH", "CN.SZ.000001")
    assert report["extended_for"] == ["CN.SZ.000001"]
    assert report["absent_from_snapshot"] == []


def test_a_live_order_outside_the_candidates_is_still_researched() -> None:
    ledger = {
        "lots": [],
        "orders": {
            "O-1": {
                "state": "AWAITING_EVIDENCE",
                "terms": {"instrument_id": "CN.SH.600519"},
            }
        },
    }

    scope, report = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope == ("600000.SH", "CN.SH.600519")
    assert report["extended_for"] == ["CN.SH.600519"]


def test_a_settled_order_does_not_widen_the_scope() -> None:
    """Only live orders need finishing; a filled or cancelled one is history."""
    ledger = {
        "lots": [],
        "orders": {
            "O-1": {"state": "FILLED", "terms": {"instrument_id": "CN.SH.600519"}},
            "O-2": {"state": "CANCELLED", "terms": {"instrument_id": "CN.SH.600519"}},
        },
    }

    scope, report = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope == ("600000.SH",)
    assert report["extended_for"] == []


def test_a_held_instrument_the_snapshot_cannot_supply_is_reported_not_dropped() -> None:
    """No evidence is a coverage gap the operator has to see, not a silent skip."""
    ledger = {"lots": [{"instrument_id": "CN.SH.601398", "quantity": 100}], "orders": {}}

    scope, report = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope == ("600000.SH",), "an unsupplied instrument must not be requested"
    assert report["absent_from_snapshot"] == ["CN.SH.601398"]


def test_a_held_instrument_already_configured_is_not_duplicated() -> None:
    """``_instrument_ids`` rejects a duplicate, so the union must dedupe."""
    ledger = {"lots": [{"instrument_id": "600000.SH", "quantity": 100}], "orders": {}}

    scope, report = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope == ("600000.SH",)
    assert report["extended_for"] == []


def test_the_configured_order_is_preserved_ahead_of_the_extensions() -> None:
    ledger = {
        "lots": [
            {"instrument_id": "CN.SZ.000001", "quantity": 100},
            {"instrument_id": "CN.SH.600519", "quantity": 100},
        ],
        "orders": {},
    }

    scope, _ = _research_scope(ledger, ("600000.SH",), SNAPSHOT_INSTRUMENTS)

    assert scope[0] == "600000.SH"
    assert set(scope[1:]) == {"CN.SZ.000001", "CN.SH.600519"}
