"""The session ledger anchor must be comparable across a durability boundary.

``PaperLedgerStore.snapshot()`` returns a derived view: while a command is still
awaiting its durability proof it adds ``available_cash`` / ``timing_pending`` /
``execution_status`` and rewrites each order's ``state`` to ``TIMING_UNVERIFIED``
with the persisted value kept in ``recorded_state``.  Those additions disappear
once the proof completes, so the *same ledger version* hashed two different ways.

Anchoring the transient view made every later status read raise
``PAPER_SESSION_LEDGER_DIVERGED`` after a successful fill, which surfaced to the
product as a 503 on ``GET /api/workbench``.  These tests pin the normalization
that keeps the anchor stable.
"""

from __future__ import annotations

import copy

from aq_next.persistence.ledger import anchor_state


def _persisted_state() -> dict:
    return {
        "account_id": "paper-account-test",
        "calendar_bindings": {"UAT-SSE": ["2026-09-17", "2026-09-18"]},
        "cash": "99092.72",
        "hard_lock": False,
        "initial_cash": "100000.00",
        "last_clock_lower": "2026-09-17T14:59:00+08:00",
        "last_clock_upper": "2026-09-17T14:59:01+08:00",
        "lots": [{"instrument_id": "CN.SH.600000", "quantity": 100}],
        "new_enabled": True,
        "orders": {
            "O-1": {"order_id": "O-1", "state": "FILLED", "result": {"version": 4}},
        },
        "origin": "PAPER_DEFAULT",
        "policy_bindings": {"PAPER_DEFAULT_POLICY": "{}"},
        "read_enabled": True,
        "realized_pnl": "0.00",
        "tail_enabled": True,
        "version": 4,
    }


def _transient_view(persisted: dict) -> dict:
    """Reproduce the derived keys ``snapshot()`` adds mid-durability-check."""
    view = copy.deepcopy(persisted)
    view["available_cash"] = None
    view["timing_pending"] = ["paper-auto-fill:O-1"]
    view["execution_status"] = "RECOVERY_REQUIRED"
    for order in view["orders"].values():
        order["recorded_state"] = order["state"]
        order["state"] = "TIMING_UNVERIFIED"
    return view


def test_anchor_state_strips_derived_keys_and_restores_order_states() -> None:
    persisted = _persisted_state()
    transient = _transient_view(persisted)

    assert anchor_state(transient) == persisted


def test_anchor_state_is_identical_across_the_durability_boundary() -> None:
    persisted = _persisted_state()
    transient = _transient_view(persisted)

    # This equality is exactly what the session anchor comparison relies on.
    assert anchor_state(transient) == anchor_state(persisted)
    assert anchor_state(transient)["version"] == anchor_state(persisted)["version"]


def test_anchor_state_does_not_hide_a_real_divergence() -> None:
    persisted = _persisted_state()
    diverged = copy.deepcopy(persisted)
    diverged["cash"] = "0.00"

    # Normalization must not paper over a genuine rollback or divergence.
    assert anchor_state(diverged) != anchor_state(persisted)

    rolled_back = copy.deepcopy(persisted)
    rolled_back["version"] = 3
    assert anchor_state(rolled_back) != anchor_state(persisted)


def test_anchor_state_preserves_untouched_states_exactly() -> None:
    persisted = _persisted_state()

    assert anchor_state(persisted) == persisted
    # The persisted state itself must never be mutated in place.
    snapshot = copy.deepcopy(persisted)
    anchor_state(persisted)
    assert persisted == snapshot


def test_anchor_matches_accepts_both_the_new_and_the_historical_anchor_form() -> None:
    from aq_next.runtime import _anchor_digest, _anchor_matches, _fingerprint

    persisted = _persisted_state()
    transient = _transient_view(persisted)

    # A profile written before the fix anchored the raw snapshot.
    assert _anchor_matches(transient, 4, _fingerprint(transient)) is True
    # New anchors use the persisted subset, and must still match once the
    # transient durability keys have gone away.
    assert _anchor_matches(persisted, 4, _anchor_digest(transient)) is True
    assert _anchor_matches(persisted, 4, _anchor_digest(persisted)) is True


def test_anchor_matches_still_rejects_rollback_and_divergence() -> None:
    from aq_next.runtime import _anchor_digest, _anchor_matches

    persisted = _persisted_state()

    # Wrong version is a rollback regardless of the hash form.
    assert _anchor_matches(persisted, 3, _anchor_digest(persisted)) is False

    # A changed persisted field fails both forms, so the compatibility shim
    # cannot hide a real divergence.
    diverged = copy.deepcopy(persisted)
    diverged["cash"] = "0.00"
    assert _anchor_matches(diverged, 4, _anchor_digest(persisted)) is False

    # An unrelated hash matches nothing.
    assert _anchor_matches(persisted, 4, "0" * 64) is False
