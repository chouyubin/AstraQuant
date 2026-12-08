"""The superseded ``paper-default-policy/1`` manifest, kept only to recognise it.

Why this file exists
--------------------
The policy identity moved from ``/1`` to ``/2`` when the fee schedule became
versioned by trade date and gained the commission minimum.  A configuration
written under ``/1`` is not damaged: its ledger is intact and its stored digest
was correct when it was written.  But the current code no longer produces that
digest, so the read path cannot tell it apart from a tampered file and reports
a hard ``ACCOUNT_CONFIG_DIGEST_MISMATCH``.

Keeping the retired definition here is what makes the two distinguishable.  A
stored digest that reproduces *exactly* from this frozen builder was produced
by a real earlier version of this code and can be reported as superseded --
"re-assemble this account" -- instead of as damage.  A digest that does not
reproduce from it is still refused.

Nothing executes this policy.  It is a fingerprint, not an implementation: the
retired object is never bound into a ledger and never prices an order.

Frozen verbatim from commit ``41789c1``.  Do **not** "fix" it, modernise it, or
bring it in line with the current policy.  Its entire value is that it still
produces the bytes it produced then; its digest for
``PAPER_DEFAULT_POLICY`` / ``2026-09-21T00:00:00+08:00`` / ``CN.SH.600000`` is

    98a6ee960bc09debfe11d704aa9b0edf163d99fedb6c4d17c429ff7f41f90305

which is the value both the retired hand-written contract baseline and the
production code of that commit produced.  ``test_retired_policy_binding``
re-checks it, so an accidental edit here fails loudly instead of quietly
widening what counts as "superseded".
"""

from __future__ import annotations

from dataclasses import asdict, dataclass

from aq_next.core import (
    Charge,
    FeeLine,
    FeeProfile,
    FeeScope,
    FeeUniverse,
    GrossRate,
    Rounding,
    Sum,
)
from aq_next.execution.finite_policy import SimulationRule
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
)

RETIRED_IMPLEMENTATION = "paper-default-policy/1"

_PAPER_MARKET = "CN"
_PAPER_SECURITY_CLASS = "A_SHARE_EQUITY"
_PAPER_INVESTOR_CLASS = "PAPER_DEFAULT_ONLY"


def _retired_fee_profile(side: str, known_at: str) -> FeeProfile:
    """The ``/1`` fee profile: one TOTAL line, no minimum, open-ended to 2099."""
    scope = FeeScope((_PAPER_MARKET,), (_PAPER_SECURITY_CLASS,), side, "CNY", _PAPER_INVESTOR_CLASS)
    universe = FeeUniverse(scope, known_at[:10], "2099-12-31", ("TOTAL",), ("total",))
    commission = GrossRate("0.0003")
    transfer = GrossRate("0.00001")
    stamp = GrossRate("0.0005")
    expression = (
        Sum((commission, transfer)) if side == "BUY" else Sum((commission, transfer, stamp))
    )
    return FeeProfile(
        f"paper-default-fee-{side}@1",
        scope,
        known_at[:10],
        "2099-12-31",
        known_at,
        ("TOTAL",),
        universe,
        (FeeLine("total", "TOTAL", Charge(("TOTAL",), expression, Rounding("0.01", "CEILING"))),),
        (),
        Rounding("0.01", "EXACT"),
    )


@dataclass(frozen=True)
class RetiredPaperDefaultPolicyV1:
    policy_id: str
    buy_profile: FeeProfile
    sell_profile: FeeProfile
    rules: tuple[SimulationRule, ...]
    known_at: str
    max_cash_fraction: str = "0.00"
    max_pairs: int = 100000

    def manifest(self):
        return {
            "implementation": RETIRED_IMPLEMENTATION,
            "origin": "PAPER_DEFAULT",
            "execution_timing": {
                "policy_id": INTRADAY_MARKET_EVENT_TIMING,
                "timezone": "Asia/Shanghai",
                "sessions": [
                    {"start": "09:30:00", "end": "11:30:00"},
                    {"start": "13:00:00", "end": "15:00:00"},
                ],
            },
            "event_allocation": {"policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION},
            **asdict(self),
        }


def retired_policy_manifest(
    *,
    policy_id: str,
    known_at: str,
    instruments: tuple[str, ...],
    lower: str = "0.01",
    upper: str = "100000.00",
) -> dict:
    """Rebuild the ``/1`` manifest for the same inputs the current factory takes."""
    rules = tuple(
        SimulationRule(
            instrument_id=instrument,
            lower=lower,
            upper=upper,
            buy_step=100,
            max_quantity=100,
            max_position=100,
        )
        for instrument in instruments
    )
    return RetiredPaperDefaultPolicyV1(
        policy_id=policy_id,
        buy_profile=_retired_fee_profile("BUY", known_at),
        sell_profile=_retired_fee_profile("SELL", known_at),
        rules=rules,
        known_at=known_at,
        max_cash_fraction="0.20",
    ).manifest()


def retired_policy_manifest_v2(
    *,
    policy_id: str,
    known_at: str,
    instruments: tuple[str, ...],
    lower: str = "0.01",
    upper: str = "100000.00",
) -> dict:
    """Rebuild the ``/2`` manifest: one uniform 100-share lot for every board.

    ``/2`` is the identity that applied the main-board lot to *every* instrument,
    which is wrong for the STAR market (minimum 200 shares).  Only a
    configuration naming a STAR or Beijing instrument has a different digest
    under the current identity, so only those accounts can ever need this -- a
    main-board configuration is byte-identical under ``/2`` and ``/3``.

    Unlike ``/1`` this rebuilds from the *current* fee schedule rather than a
    frozen copy, because ``/2`` and ``/3`` differ only in the lot rules: the fees
    did not change when the lot did.  That is safe while the fee schedule is
    unchanged and must be revisited together with freezing ``/3`` if it ever
    changes -- at which point both would need frozen copies.
    """
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config

    current = paper_default_policy_from_config(
        policy_id=policy_id, known_at=known_at, instruments=instruments,
        lower=lower, upper=upper,
    ).manifest()
    return {
        **current,
        "implementation": "paper-default-policy/2",
        "rules": [
            {
                "buy_step": 100,
                "instrument_id": instrument,
                "lower": lower,
                "max_position": 100,
                "max_quantity": 100,
                "upper": upper,
            }
            for instrument in instruments
        ],
    }


__all__ = [
    "RETIRED_IMPLEMENTATION",
    "RetiredPaperDefaultPolicyV1",
    "retired_policy_manifest",
    "retired_policy_manifest_v2",
]
