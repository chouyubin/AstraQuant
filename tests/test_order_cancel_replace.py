"""Cancel and replace must be reachable through the product coordinator.

The ledger already owned the eligibility rules, but nothing in the runtime,
application or workbench layers exposed them, so a user had no way to withdraw
a pending Paper order.  These tests drive the coordinator methods the product
now calls and pin the behaviour a user depends on: the reservation is released
exactly once, a stale or terminal order fails closed, and a replacement is a new
order rather than a rewrite of history.
"""

from __future__ import annotations

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore
from test_transaction_ledger import SyntheticFixedFee, VirtualClock, make, terms

import _lease_support


def _coordinator(store: PaperLedgerStore, tmp_path) -> PaperCoordinator:
    return PaperCoordinator(
        store, tmp_path / "jobs.sqlite", profile_lease=store.profile_lease
    )


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    yield _lease_support.open_for(tmp_path)
    _lease_support.clear()


def test_cancel_releases_the_reservation_exactly_once(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())
    assert store.snapshot()["orders"][order["order_id"]]["reserved_cash"] != "0.00"

    receipt = coordinator.cancel_order("cancel-1", order["order_id"])

    assert receipt["state"] == "CANCELLED"
    state = store.snapshot()
    assert state["orders"][order["order_id"]]["state"] == "CANCELLED"
    assert state["orders"][order["order_id"]]["reserved_cash"] == "0.00"
    assert state["available_cash"] == "2000.00"

    # Replaying the same command key is idempotent and does not release twice.
    assert coordinator.cancel_order("cancel-1", order["order_id"]) == receipt
    assert store.snapshot()["available_cash"] == "2000.00"


def test_cancel_of_a_terminal_order_fails_closed(tmp_path) -> None:
    store, clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())
    clock.value = "2026-09-15T16:01:00+08:00"
    store.confirm("fill", 2, order["order_id"], {
        "instrument_id": "CN.SH.TEST", "target_date": "2026-09-15", "origin": "SYNTHETIC",
        "price_basis": "RAW", "available_at": "2026-09-15T16:00:00+08:00",
        "kind": "EVENT", "price": "10.00",
    })

    with pytest.raises(LedgerError, match="ORDER_NOT_PENDING"):
        coordinator.cancel_order("cancel-after-fill", order["order_id"])


def test_cancel_after_the_freeze_fails_closed(tmp_path) -> None:
    store, clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())
    clock.value = "2026-09-15T16:00:00+08:00"

    with pytest.raises(LedgerError, match="FREEZE"):
        coordinator.cancel_order("cancel-late", order["order_id"])
    assert store.snapshot()["orders"][order["order_id"]]["state"] == "ACCEPTED"


def test_replace_supersedes_the_old_order_without_rewriting_it(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())

    receipt = coordinator.replace_order("replace-1", order["order_id"], terms(quantity=50))

    state = store.snapshot()
    assert state["orders"][order["order_id"]]["state"] == "REPLACED"
    assert state["orders"][order["order_id"]]["reserved_cash"] == "0.00"
    replacement = state["orders"][receipt["order_id"]]
    assert replacement["state"] == "ACCEPTED"
    assert replacement["terms"]["quantity"] == 50
    # The replacement is a distinct order with its own identity.
    assert receipt["order_id"] != order["order_id"]


def test_replace_uses_a_deterministic_order_identity(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())

    first = coordinator.replace_order("replace-1", order["order_id"], terms(quantity=50))
    second = coordinator.replace_order("replace-1", order["order_id"], terms(quantity=50))

    assert first == second
    assert len(store.snapshot()["orders"]) == 2


def test_replace_of_a_terminal_order_fails_closed(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())
    coordinator.cancel_order("cancel-1", order["order_id"])

    with pytest.raises(LedgerError, match="ORDER_NOT_PENDING"):
        coordinator.replace_order("replace-after-cancel", order["order_id"], terms(quantity=50))


def test_reusing_a_command_key_with_changed_input_is_rejected(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())
    coordinator.cancel_order("cancel-1", order["order_id"])

    other = store.accept("buy-2", store.snapshot()["version"], terms())
    with pytest.raises(LedgerError, match="IDEMPOTENCY"):
        coordinator.cancel_order("cancel-1", other["order_id"])


def test_replacement_terms_are_required(tmp_path) -> None:
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    order = store.accept("buy", 1, terms())

    with pytest.raises(LedgerError, match="ORDER_TERMS_INVALID"):
        coordinator.replace_order("replace-bad", order["order_id"], {"quantity": 50})


def test_legacy_target_day_order_can_still_be_cancelled_before_its_freeze(tmp_path) -> None:
    """A legacy-timed order keeps its own window; cancel must not assume intraday."""
    store, _clock = make(tmp_path, profile_lease=_lease_support.current())
    coordinator = _coordinator(store, tmp_path)
    legacy = terms(timing_policy_id="TARGET_DAY_FIRST_EVENT_0915@1")
    order = store.accept("legacy-buy", 1, legacy)

    receipt = coordinator.cancel_order("cancel-legacy", order["order_id"])

    assert receipt["state"] == "CANCELLED"
    assert store.snapshot()["available_cash"] == "2000.00"


def test_workbench_exposes_cancel_and_replace_actions(tmp_path) -> None:
    """The actions must be reachable through the product command whitelist.

    Without an application the command reports PAPER_APPLICATION_REQUIRED; a
    missing whitelist entry would instead answer
    PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED, which is what this pins.
    """
    from aq_next.workbench import Workbench

    workbench = Workbench(tmp_path / "profile", profile_lease=_lease_support.at(tmp_path / "profile"))

    for action, payload in (
        ("cancel_order", {"command_key": "wb-cancel", "order_id": "O-1"}),
        ("replace_order", {"command_key": "wb-replace", "order_id": "O-1", "quantity": 100, "limit_price": "10.00"}),
    ):
        with pytest.raises(ValueError) as error:
            workbench.execute(action, payload)
        assert str(error.value) == "PAPER_APPLICATION_REQUIRED", (action, str(error.value))


def test_workbench_cancel_and_replace_require_an_open_application(tmp_path) -> None:
    """Payload shape is validated after the application gate, not before it.

    Pinned explicitly so a future reordering that validates caller input before
    establishing that a trusted Paper application exists is a visible change.
    """
    from aq_next.workbench import Workbench

    workbench = Workbench(tmp_path / "profile", profile_lease=_lease_support.at(tmp_path / "profile"))

    with pytest.raises(ValueError, match="PAPER_APPLICATION_REQUIRED"):
        workbench.execute("cancel_order", {"command_key": "wb-cancel"})
    with pytest.raises(ValueError, match="PAPER_APPLICATION_REQUIRED"):
        workbench.execute("replace_order", {"command_key": "wb-replace", "order_id": "O-1"})
