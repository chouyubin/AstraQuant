"""The deterministic closeout of an order the ledger still has pending.

The expert audit's §4 asks that the necessary deterministic closeout not depend
unconditionally on a fresh model round.  Order confirmation already satisfied
that for ``ACCEPTED`` orders: the tail worker re-resolves them from the bound
provider and calls ``confirm`` without touching research.  What it did *not* do
is retry the two states a confirm itself produces when the evidence is missing
or contradictory.

That gap is not neutral.  The ledger keeps such an order pending on purpose --
the provider may publish usable evidence later -- so until it is confirmed
again:

* its ``reserved_cash`` stays locked (``LedgerStore._available`` subtracts every
  non-terminal reservation), and
* a pending BUY keeps counting against ``max_position``
  (``PaperDefaultPolicy.resources`` sums ``ACCEPTED``/``AWAITING_EVIDENCE``/
  ``UNRESOLVED``).

The ledger already supports the progression -- ``test_fee_conflict_missing_and_
excess_do_not_fake_fill`` walks MISSING -> CONFLICT -> valid EVENT on one order
with a distinct command key each time.  What was missing was the product ever
trying again.  These tests pin the retry, the states it covers, and the command
key that makes a second observation a new command instead of an idempotency
conflict.
"""

from __future__ import annotations

from threading import RLock
from types import SimpleNamespace
from datetime import datetime
import hashlib

import pytest

from aq_next.paper_application import (
    _PENDING_FILL_STATES,
    PaperApplication,
    _fill_command_key,
)
from aq_next.persistence.ledger import TERMINAL, ClockReading, canonical
from aq_next.execution.evidence_backoff import EvidenceBackoff


class _Resolver:
    def __init__(self, events: dict) -> None:
        self.events = events
        self.seen: list[str] = []

    def resolve_order(self, order):
        order_id = order["order_id"]
        self.seen.append(order_id)
        return self.events.get(order_id)


class _Runtime:
    def __init__(self, ledger: dict) -> None:
        class Book(dict):
            def clock(self):
                at = datetime.fromisoformat("2026-09-15T10:05:00+08:00")
                return ClockReading(at, at, "CONTROLLED")
        self._ledger = Book(ledger)
        self.confirms: list[tuple[str, str, dict]] = []
        self.failures: dict[str, Exception] = {}

    def read_ledger(self) -> dict:
        return self._ledger

    def confirm(self, command_key: str, order_id: str, event: dict):
        self.confirms.append((command_key, order_id, event))
        failure = self.failures.get(order_id)
        if failure is not None:
            raise failure
        return {"state": "FILLED", "order_id": order_id}


def _app(*, orders: dict, events: dict, paper_fill_ready: bool = True, resolver=True):
    """A PaperApplication carrying only what the tail worker touches.

    ``_process_pending_fills`` reads the resolver, the readiness flag, the
    ledger and the error slot -- nothing else -- so a bare instance exercises
    the real method without standing up a whole account.
    """
    app = PaperApplication.__new__(PaperApplication)
    app._event_resolver = _Resolver(events) if resolver is True else resolver
    app._spec = SimpleNamespace(paper_fill_ready=paper_fill_ready)
    app._runtime = _Runtime({"orders": orders})
    app._lock = RLock()
    app._scheduler_error = None
    return app


def _order(order_id: str, state: str) -> dict:
    return {"order_id": order_id, "state": state, "terms": {"instrument_id": "CN.SH.600519"}}


def _event(price: str = "10.00") -> dict:
    return {"kind": "EVENT", "price": price, "available_at": "2026-09-15T10:01:00+08:00"}


# --- the states that get retried --------------------------------------------


def test_a_pending_order_with_missing_evidence_is_retried() -> None:
    """``AWAITING_EVIDENCE`` is not a resting place; it is a retry queue."""
    app = _app(
        orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")},
        events={"O-1": _event()},
    )

    app._process_pending_fills()

    assert [order_id for _, order_id, _ in app._runtime.confirms] == ["O-1"]


def test_an_unresolved_order_is_retried() -> None:
    """A contradiction is resolved by better evidence, not by abandoning it."""
    app = _app(
        orders={"O-1": _order("O-1", "UNRESOLVED")},
        events={"O-1": _event()},
    )

    app._process_pending_fills()

    assert [order_id for _, order_id, _ in app._runtime.confirms] == ["O-1"]


def test_an_accepted_order_is_still_retried() -> None:
    """The behaviour that already worked must not regress."""
    app = _app(orders={"O-1": _order("O-1", "ACCEPTED")}, events={"O-1": _event()})

    app._process_pending_fills()

    assert [order_id for _, order_id, _ in app._runtime.confirms] == ["O-1"]


def test_the_retried_states_are_exactly_the_pending_ones() -> None:
    """The set is derived from the ledger's own notion of pending, not a guess."""
    assert set(_PENDING_FILL_STATES) == {
        "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
    }
    assert not set(_PENDING_FILL_STATES) & TERMINAL


@pytest.mark.parametrize("state", sorted(TERMINAL))
def test_a_settled_order_is_never_confirmed_again(state: str) -> None:
    """Re-confirming history could only corrupt the record."""
    app = _app(orders={"O-1": _order("O-1", state)}, events={"O-1": _event()})

    app._process_pending_fills()

    assert app._runtime.confirms == []
    assert app._event_resolver.seen == []


def test_all_pending_orders_are_attempted_in_one_pass() -> None:
    """One stuck order must not shield the ones behind it."""
    app = _app(
        orders={
            "O-1": _order("O-1", "AWAITING_EVIDENCE"),
            "O-2": _order("O-2", "ACCEPTED"),
            "O-3": _order("O-3", "UNRESOLVED"),
            "O-4": _order("O-4", "FILLED"),
        },
        events={"O-1": _event(), "O-2": _event(), "O-3": _event(), "O-4": _event()},
    )

    app._process_pending_fills()

    assert [order_id for _, order_id, _ in app._runtime.confirms] == ["O-1", "O-2", "O-3"]


# --- the command key: one command per observation ---------------------------


def test_a_second_observation_is_a_new_command() -> None:
    """Different evidence must not be refused as a replayed command.

    The ledger rejects a reused command key carrying different input with a
    permanent ``IDEMPOTENCY_CONFLICT``, so a retry that reuses the key would
    never settle the order -- which is the bug this pins.
    """
    first = _fill_command_key("O-1", _event("10.00"))
    second = _fill_command_key("O-1", _event("10.50"))

    assert first != second


def test_re_observing_the_same_event_stays_idempotent() -> None:
    """The same observation twice is the same command, not a conflict."""
    assert _fill_command_key("O-1", _event()) == _fill_command_key("O-1", dict(_event()))


def test_the_key_is_specific_to_the_order() -> None:
    assert _fill_command_key("O-1", _event()) != _fill_command_key("O-2", _event())


def test_the_key_is_stable_across_processes() -> None:
    """It is derived from the event, so a restart recomputes the same command."""
    expected = "paper-auto-fill:O-1:" + hashlib.sha256(
        canonical(_event("10.00")).encode("utf-8")
    ).hexdigest()[:16]

    assert _fill_command_key("O-1", _event("10.00")) == expected


def test_the_retry_uses_the_observation_specific_key() -> None:
    """The worker must actually use it, not just have it available."""
    app = _app(
        orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")},
        events={"O-1": _event("10.00")},
    )
    seconds = [0.0]
    app._evidence_backoff = EvidenceBackoff(timer=lambda: seconds[0])

    app._process_pending_fills()
    first_key = app._runtime.confirms[0][0]
    app._event_resolver.events["O-1"] = _event("10.50")
    # A second distinct observation is attempted once operational backoff is
    # due; idempotency remains tied to the evidence, not the retry counter.
    seconds[0] = 5.0
    app._process_pending_fills()
    second_key = app._runtime.confirms[1][0]

    assert first_key != second_key
    assert first_key.startswith("paper-auto-fill:O-1:")
    assert second_key.startswith("paper-auto-fill:O-1:")


# --- failure handling -------------------------------------------------------


def test_no_quote_yet_leaves_the_order_pending() -> None:
    """A resolver with nothing to report must not be turned into a fill."""
    app = _app(orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")}, events={})

    app._process_pending_fills()

    assert app._runtime.confirms == []
    assert app._scheduler_error is None


def test_a_failed_retry_is_recorded_and_does_not_stop_the_others() -> None:
    """One order's fault stays observable instead of silently aborting the pass.

    A fault with no ``.code`` records its class name -- the worker's existing
    contract, kept as-is.  What matters here is that the failure is *recorded*
    and that the next order is still attempted.
    """
    app = _app(
        orders={
            "O-1": _order("O-1", "AWAITING_EVIDENCE"),
            "O-2": _order("O-2", "AWAITING_EVIDENCE"),
        },
        events={"O-1": _event(), "O-2": _event()},
    )
    app._runtime.failures["O-1"] = ValueError("LEDGER_REFUSED")

    app._process_pending_fills()

    assert [order_id for _, order_id, _ in app._runtime.confirms] == ["O-1", "O-2"]
    assert app._last_worker_error() == "ValueError"


def test_a_ledger_fault_keeps_its_code() -> None:
    """The operator needs the specific reason, not the class name."""

    class Fault(Exception):
        code = "SETTLEMENT_CALENDAR_MISSING"

    app = _app(orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")}, events={"O-1": _event()})
    app._runtime.failures["O-1"] = Fault("no calendar")

    app._process_pending_fills()

    assert app._last_worker_error() == "SETTLEMENT_CALENDAR_MISSING"


def test_an_unreadable_ledger_is_not_a_fill() -> None:
    app = _app(orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")}, events={"O-1": _event()})

    def explode() -> dict:
        raise RuntimeError("LEDGER_UNREADABLE")

    app._runtime.read_ledger = explode
    app._process_pending_fills()

    assert app._runtime.confirms == []


# --- the guards that keep this worker out of the way ------------------------


def test_without_a_resolver_nothing_is_confirmed() -> None:
    app = _app(
        orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")},
        events={"O-1": _event()},
        resolver=None,
    )

    app._process_pending_fills()

    assert app._runtime.confirms == []


def test_without_fill_readiness_nothing_is_confirmed() -> None:
    """Readiness is the same gate the accepted path uses."""
    app = _app(
        orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")},
        events={"O-1": _event()},
        paper_fill_ready=False,
    )

    app._process_pending_fills()

    assert app._runtime.confirms == []


def test_a_resolver_without_resolve_order_is_not_used() -> None:
    """An object that cannot resolve must not be called speculatively."""
    app = _app(
        orders={"O-1": _order("O-1", "AWAITING_EVIDENCE")},
        events={"O-1": _event()},
        resolver=object(),
    )

    app._process_pending_fills()

    assert app._runtime.confirms == []
