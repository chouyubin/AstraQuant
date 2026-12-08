"""The research budget layer: what one bounded cycle can actually review.

The expert audit's §4 asks for holdings priority to land *before* research, not
only in the order candidates are attempted, and names the exact gap:

    持仓复核与未决订单处理不会被新机会消耗全部研究额度

plus a behavioural scenario -- hold A, this cycle's new opportunities are only
B/C, the budget is tight, and A still gets its review, traceably.

Why a bound is needed at all (measured, not assumed)
---------------------------------------------------
``build/measure_research_evidence.py`` runs the production evidence builders on
a real imported snapshot.  Evidence plus the task-bound response schema grow by
~6,783 bytes per instrument; eight instruments give a 55,768-byte request
against the provider's own 64,000-byte limit, ten give 69,335 and the call is
refused with ``INPUT_BYTES_LIMIT``.  Separately the response grammar requires
exactly one intent per scoped instrument, so the model must also fit N intents
in the grant's output budget.

Both are whole-cycle failures.  An oversized universe therefore does not
research fewer symbols -- it loses the holdings review too, which is the
opposite of priority.  The account configuration accepts up to 128 symbols, so
a legal configuration could do this on every cycle.

What this file pins
-------------------
* a held instrument or a live order is in every cycle, whatever the candidates
  are and however tight the room is;
* a candidate that does not fit is *rotated*, not dropped, and comes round
  within ``ceil(len(candidates) / room)`` cycles;
* when the account's own risk fills the whole bound, that reads differently
  from a rotation instead of pretending the candidate is merely waiting;
* the bound is spent on candidates only -- a held instrument is never the
  reason something else fits;
* every decision is reported: ``requested`` is what went to the model, and
  ``deferred`` gives each omission a reason.
"""

from __future__ import annotations

import math

import pytest

from types import SimpleNamespace

from aq_next.execution.paper_default_policy import instrument_key
from aq_next.paper_application import (
    _DEFERRED_HELD_BEYOND_CAPACITY,
    _DEFERRED_HELD_SATURATED,
    _DEFERRED_ROTATION,
    _RESEARCH_UNIVERSE_MAX,
    _cycle_index,
    _research_scope,
)


def _instrument(symbol: str, instrument_id: str) -> SimpleNamespace:
    return SimpleNamespace(symbol=symbol, instrument_id=instrument_id)


def _universe(count: int) -> tuple[SimpleNamespace, ...]:
    """``count`` Shanghai instruments, in a stable order."""
    return tuple(
        _instrument(f"{600000 + index:06d}.SH", f"CN.SH.{600000 + index:06d}")
        for index in range(count)
    )


def _id(index: int) -> str:
    return f"CN.SH.{600000 + index:06d}"


def _symbol(index: int) -> str:
    return f"{600000 + index:06d}.SH"


def _ledger_holding(*indices: int) -> dict:
    return {
        "lots": [{"instrument_id": _id(index), "quantity": 100} for index in indices],
        "orders": {},
    }


# --- the audit's behavioural scenario ---------------------------------------


def test_a_held_position_is_reviewed_when_the_candidate_budget_is_tight() -> None:
    """Hold A, new opportunities are only B/C, the budget is tight.

    A is held, so it is in the cycle.  The room left for candidates is one
    slot, so one of B/C is researched now and the other is reported as waiting
    its turn -- which is exactly the distinction the audit asks for: A's review
    is not traded away for a new opportunity, and the opportunity that lost is
    traceable rather than silently absent.
    """
    # A plus six more positions: the account's own risk takes seven of the
    # bound's eight, leaving a single candidate slot.
    universe = _universe(12)
    held = [0, 1, 2, 3, 4, 5, 6]
    ledger = _ledger_holding(*held)
    candidates = (_symbol(7), _symbol(8))  # B, C

    scope, report = _research_scope(ledger, candidates, universe, cycle_index=0)

    assert _id(0) in scope, "A is held and must still be reviewed"
    assert all(_id(index) in scope for index in held), "no held position is dropped"
    assert len(scope) == _RESEARCH_UNIVERSE_MAX
    assert report["universe_max"] == _RESEARCH_UNIVERSE_MAX
    assert report["rotation_offset"] == 0
    assert report["requested"] == [instrument_key(value) for value in scope]

    # One candidate came round, the other is explicitly waiting rather than
    # silently missing.
    assert report["deferred"] == {instrument_key(_symbol(8)): _DEFERRED_ROTATION}
    assert instrument_key(_symbol(7)) in report["requested"]


def test_the_candidate_that_waited_is_researched_next_cycle() -> None:
    """The rotation is a deferral, not a loss."""
    universe = _universe(12)
    ledger = _ledger_holding(*[0, 1, 2, 3, 4, 5, 6])
    candidates = (_symbol(7), _symbol(8))

    first, first_report = _research_scope(ledger, candidates, universe, cycle_index=0)
    second, second_report = _research_scope(ledger, candidates, universe, cycle_index=1)

    covered = {instrument_key(value) for value in first} | {
        instrument_key(value) for value in second
    }
    assert {instrument_key(_symbol(7)), instrument_key(_symbol(8))} <= covered
    assert first_report["deferred"] != second_report["deferred"]
    assert second_report["rotation_offset"] == 1


def test_rotation_covers_every_candidate_within_the_period() -> None:
    """No candidate starves: every one is chosen within ceil(n / room) cycles.

    Checked across the shipped bound and the configuration's own limits, so the
    fairness claim is a property of the arithmetic rather than of one example.
    """
    for held in (0, 1, 4, 7):
        room = _RESEARCH_UNIVERSE_MAX - held
        assert room >= 1
        for count in (2, 3, 5, 8, 12, 32, 128):
            universe = _universe(count + held)
            ledger = _ledger_holding(*range(held))
            candidates = tuple(_symbol(held + index) for index in range(count))
            period = math.ceil(count / room)
            seen: set[str] = set()
            for cycle in range(period + 1):
                scope, _ = _research_scope(ledger, candidates, universe, cycle_index=cycle)
                seen |= {instrument_key(value) for value in scope}
            missing = {
                instrument_key(symbol) for symbol in candidates
            } - seen
            assert not missing, (
                f"held={held} candidates={count} period={period} missing={sorted(missing)}"
            )


# --- the bound is spent on candidates, never on the account's own risk ------


def test_a_held_position_is_kept_even_when_it_exceeds_the_bound() -> None:
    """The account's risk is not traded away to respect a number.

    Two held positions above the bound means the bound is exceeded and said so,
    rather than two positions going unmanaged to keep a request small.
    """
    held = list(range(_RESEARCH_UNIVERSE_MAX + 2))
    universe = _universe(16)
    ledger = _ledger_holding(*held)

    scope, report = _research_scope(ledger, (_symbol(12),), universe, cycle_index=0)

    assert all(_id(index) in scope for index in held)
    assert len(scope) == _RESEARCH_UNIVERSE_MAX + 2
    assert report["over_capacity"] == [
        instrument_key(_id(index)) for index in held[_RESEARCH_UNIVERSE_MAX:]
    ]
    assert report["deferred"][instrument_key(_symbol(12))] == _DEFERRED_HELD_SATURATED


def test_no_room_at_all_reads_differently_from_waiting_a_turn() -> None:
    """Saturation is not dressed up as a rotation that will come round.

    A candidate with zero room is not going to be chosen next cycle either, and
    saying "rotation" would make a capacity limit look like a queue position.
    """
    held = list(range(_RESEARCH_UNIVERSE_MAX))
    universe = _universe(16)
    ledger = _ledger_holding(*held)

    scope, report = _research_scope(ledger, (_symbol(12),), universe, cycle_index=0)

    assert instrument_key(_symbol(12)) not in report["requested"]
    assert report["deferred"] == {instrument_key(_symbol(12)): _DEFERRED_HELD_SATURATED}
    assert report["rotation_offset"] == 0
    assert len(scope) == _RESEARCH_UNIVERSE_MAX

    # A later cycle cannot help, and the reason says so.
    _, later = _research_scope(ledger, (_symbol(12),), universe, cycle_index=9)
    assert later["deferred"] == {instrument_key(_symbol(12)): _DEFERRED_HELD_SATURATED}


def test_a_live_order_has_the_same_guarantee_as_a_position() -> None:
    """An unfinished order is as much the account's own risk as a lot is."""
    universe = _universe(12)
    ledger = {
        "lots": [{"instrument_id": _id(0), "quantity": 100}],
        "orders": {
            "O-1": {"state": "AWAITING_EVIDENCE", "terms": {"instrument_id": _id(1)}},
            "O-2": {"state": "FILLED", "terms": {"instrument_id": _id(2)}},
        },
    }

    scope, report = _research_scope(ledger, (_symbol(9),), universe, cycle_index=0)

    assert _id(0) in scope
    assert _id(1) in scope, "a live order must be finished, not forgotten"
    assert _id(2) not in scope, "a settled order is history, not risk"
    assert report["extended_for"] == sorted(
        [instrument_key(_id(0)), instrument_key(_id(1))]
    ), "both the position and the live order are outside the configured universe"


# --- the previous contract still holds --------------------------------------


def test_a_universe_that_fits_is_unchanged() -> None:
    """Under the bound nothing is deferred and the old report keys keep meaning.

    The bound only changes behaviour for configurations that would have failed
    the whole cycle; a small universe must behave exactly as before.
    """
    universe = _universe(4)
    ledger = _ledger_holding(2)

    scope, report = _research_scope(ledger, (_symbol(0), _symbol(1)), universe)

    assert scope == (_symbol(0), _symbol(1), _id(2))
    assert report["configured"] == [_symbol(0), _symbol(1)]
    assert report["extended_for"] == [instrument_key(_id(2))]
    assert report["absent_from_snapshot"] == []
    assert report["deferred"] == {}
    assert report["over_capacity"] == []
    assert report["rotation_offset"] == 0
    assert report["cycle_index"] == 0


def test_an_instrument_the_snapshot_cannot_supply_is_still_reported() -> None:
    """Coverage gaps stay visible and are not confused with deferrals."""
    universe = _universe(3)
    ledger = _ledger_holding(0)
    ledger["lots"].append({"instrument_id": "CN.SH.601398", "quantity": 100})

    scope, report = _research_scope(ledger, (_symbol(1),), universe)

    assert report["absent_from_snapshot"] == [instrument_key("CN.SH.601398")]
    assert report["deferred"] == {}
    assert "CN.SH.601398" not in scope


def test_requested_and_deferred_agree_with_the_scope_that_is_sent() -> None:
    """The report is a description of the request, not a parallel story."""
    universe = _universe(16)
    ledger = _ledger_holding(*range(6))
    candidates = tuple(_symbol(6 + index) for index in range(4))

    scope, report = _research_scope(ledger, candidates, universe, cycle_index=3)

    assert report["requested"] == [instrument_key(value) for value in scope]
    assert set(report["requested"]).isdisjoint(report["deferred"])
    assert set(report["requested"]) | set(report["deferred"]) == {
        instrument_key(value)
        for value in (*candidates, *[_id(index) for index in range(6)])
    }


# --- the rotation cursor is derived from the durable task, not a counter ----


def _derived_manifest(trading_days: tuple[str, ...] = ("2026-09-21", "2026-09-22")):
    from aq_next.paper_account_config import derive_account_request
    from aq_next.paper_scheduler import ScheduleManifest

    request = derive_account_request(
        {
            "symbols": ["600000.SH"],
            "strategy_version": "paper-default@1",
            "model_name": "qwen3-4b",
            "model_provider_id": "llama-cpp",
            "trading_days": list(trading_days),
        },
        account_id="acct-research-budget",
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


def test_the_cursor_advances_once_per_scheduled_slot() -> None:
    """Two runs a day are two cycles, so the window must move between them."""
    from aq_next.paper_scheduler import PaperScheduler

    manifest = _derived_manifest()
    slots = PaperScheduler._all_slots(manifest)

    assert [_cycle_index(manifest, slot.isoformat()) for slot in slots] == list(
        range(len(slots))
    )
    # Day-major, run-minor: the morning and afternoon of one day are adjacent
    # cycles, and the afternoon of day one precedes the morning of day two.
    assert slots[0].date() == slots[1].date()
    assert slots[2].date() != slots[1].date()


def test_a_cursor_that_cannot_be_located_does_not_cost_the_cycle() -> None:
    """A fairness cursor is not worth failing research over."""
    manifest = _derived_manifest()

    assert _cycle_index(manifest, "not-a-timestamp") == 0
    assert _cycle_index(manifest, "2027-01-01T10:00:00+08:00") == 0


def test_the_rotation_actually_turns_across_a_day_of_slots() -> None:
    """End to end over the real slot grid: consecutive slots pick differently."""
    from aq_next.paper_scheduler import PaperScheduler

    manifest = _derived_manifest(
        ("2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24")
    )
    universe = _universe(12)
    ledger = _ledger_holding(*range(6))
    candidates = tuple(_symbol(6 + index) for index in range(4))
    room = _RESEARCH_UNIVERSE_MAX - 6

    picks = []
    for slot in PaperScheduler._all_slots(manifest):
        scope, _ = _research_scope(
            ledger, candidates, universe, cycle_index=_cycle_index(manifest, slot.isoformat())
        )
        picks.append(
            sorted(
                instrument_key(value)
                for value in scope
                if instrument_key(value) in {instrument_key(s) for s in candidates}
            )
        )

    assert len(picks) == 8, "four days times two runs"
    assert len({tuple(pick) for pick in picks}) > 1, "the window must move"
    assert all(len(pick) == room for pick in picks)


@pytest.mark.parametrize("count", [1, 7, 8, 9])
def test_the_bound_is_the_documented_ceiling(count: int) -> None:
    """Candidates alone never exceed the bound, and never fill it silently."""
    universe = _universe(count + 1)
    candidates = tuple(_symbol(index) for index in range(count))

    scope, report = _research_scope({"lots": [], "orders": {}}, candidates, universe)

    assert len(scope) == min(count, _RESEARCH_UNIVERSE_MAX)
    assert len(report["deferred"]) == max(0, count - _RESEARCH_UNIVERSE_MAX)
    assert all(reason == _DEFERRED_ROTATION for reason in report["deferred"].values())


def test_over_capacity_is_only_ever_reached_by_the_accounts_own_risk() -> None:
    """A candidate can be deferred; only a position or order can exceed the cap."""
    universe = _universe(24)
    ledger = _ledger_holding(*range(_RESEARCH_UNIVERSE_MAX + 3))
    candidates = tuple(_symbol(12 + index) for index in range(6))

    _, report = _research_scope(ledger, candidates, universe, cycle_index=0)

    assert report["over_capacity"], "the account's risk did exceed the bound"
    for instrument in report["over_capacity"]:
        assert instrument not in report["configured"]
    candidate_keys = {instrument_key(symbol) for symbol in candidates}
    assert all(
        report["deferred"][key] in {_DEFERRED_ROTATION, _DEFERRED_HELD_SATURATED}
        for key in report["deferred"]
        if key in candidate_keys
    ), "a deferred candidate is waiting its turn or has no room -- never 'over capacity'"
    assert all(
        report["deferred"][key] == _DEFERRED_HELD_BEYOND_CAPACITY
        for key in report["over_capacity"]
    ), "the instruments that exceeded the bound say so"
