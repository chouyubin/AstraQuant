"""The versioned CN A-share fee schedule the paper account is charged under.

Why a schedule and not a constant
---------------------------------
A single set of rates silently applies *today's* rules to *any* trade date.
The two statutory components changed recently and in opposite directions, so a
constant table is wrong for some period no matter which values it holds:

* **transfer fee** (ChinaClear) -- 中国结算《关于降低股票交易过户费收费标准的
  通知》, published 2022-04-28, effective **2022-04-29**: the fee was cut by
  50% overall, from 0.02 per mille on the trade amount for Shanghai and
  Shenzhen A shares (0.025 per mille for Beijing) to a uniform **0.01 per
  mille, charged in both directions**.
* **stamp duty** (MOF / STA) -- 财政部 税务总局公告 2023 年第 39 号《关于减半
  征收证券交易印花税的公告》, effective **2023-08-28**: the duty was halved.
  It is charged on the **sell side only**; the pre-2023-08-28 rate was 1 per
  mille and the current one is 0.5 per mille.

So a sell dated 2023-06-01 must be charged 1 per mille and a sell dated
2026-09-21 must be charged 0.5 per mille.  Selecting the version by the
*trade date* is what makes that true; `calculate_fee` additionally refuses a
profile whose declared effective range does not contain the trade date.

What is *not* claimed
---------------------
* The commission rate is **not statutory**.  Brokers negotiate it and the
  statutory ceiling is 0.3% of the trade amount, far above the 万3 assumed
  here.  It is carried as an explicit, dated *simulation assumption*.
* The 5.00 CNY commission minimum is likewise a broker convention, not a law,
  and a number of brokers waive it ("免五").  It is an assumption too, and it
  is applied to the **commission line only** -- flooring the *total* would
  wrongly absorb the transfer fee and stamp duty into the minimum.
* No version carries an open-ended "valid until 2099" claim.  The current
  version ends with ``effective_until_exclusive = None``, which means *no
  announced end date is known*, not that the rates are certified indefinitely.
  A trade date after the last certified change is therefore still computed
  from the newest known version, and the schedule advertises a review horizon
  so a stale assumption is visible instead of silently trusted.
* Before 2022-04-29 the transfer-fee basis is not certified here, so no
  version covers it and a trade dated before then fails closed.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP

from aq_next.execution.lot_rules import is_exchange_traded_fund
from typing import Any

from aq_next.core import (
    Charge,
    FeeLine,
    FeeProfile,
    FeeScope,
    FeeUniverse,
    GrossRate,
    Rounding,
)

SCHEDULE_ID = "cn-a-share-paper-fee"

_MARKET = "CN"
_SECURITY_CLASS = "A_SHARE_EQUITY"
_INVESTOR_CLASS = "PAPER_DEFAULT_ONLY"
_CURRENCY = "CNY"

# The amount every line is computed on.  Stated per term so an auditor can see
# the basis without reading the evaluator: gross = quantity x price.
_BASIS_GROSS = "GROSS_NOTIONAL_QUANTITY_X_PRICE"

# Fee amounts round up to the cent so every finite price witness has a
# representable cash reservation; the final total is then exact.
_LINE_ROUNDING = Rounding("0.01", "CEILING")
_TOTAL_ROUNDING = Rounding("0.01", "EXACT")

_ASSUMED_ON = "2026-09-19"


@dataclass(frozen=True)
class FeeTerm:
    """One separately-explainable charge inside a schedule version."""

    economic_fee_id: str
    label: str
    sides: tuple[str, ...]
    basis: str
    rate: str
    minimum: str | None
    maximum: str | None
    rounding: Rounding
    source_id: str
    source: str
    published_at: str
    assumption: bool
    note: str

    def binding(self) -> dict[str, Any]:
        """The fields that must enter the account's binding digest.

        Prose (``label``, ``note``, ``source``) is deliberately left out: it is
        there for a human, and binding it would make a wording fix invalidate
        every configured account.  What is bound is the machine-checkable
        provenance -- a stable ``source_id``, when it was published, and whether
        the value is a statutory rate or an assumption -- so an account records
        what it relied on without the digest depending on the language the
        citation happens to be written in.
        """
        return {
            "economic_fee_id": self.economic_fee_id,
            "sides": list(self.sides),
            "basis": self.basis,
            "rate": self.rate,
            "minimum": self.minimum,
            "maximum": self.maximum,
            "rounding": {"quantum": self.rounding.quantum, "mode": self.rounding.mode},
            "source_id": self.source_id,
            "published_at": self.published_at,
            "assumption": self.assumption,
        }

    def document(self) -> dict[str, Any]:
        return {
            **self.binding(),
            "label": self.label,
            "source": self.source,
            "note": self.note,
        }


@dataclass(frozen=True)
class FeeScheduleVersion:
    """A set of rates in force over one half-open date range."""

    version: str
    effective_from: str
    effective_until_exclusive: str | None
    review_after: str
    terms: tuple[FeeTerm, ...]

    def terms_for(self, side: str) -> tuple[FeeTerm, ...]:
        return tuple(term for term in self.terms if side in term.sides)

    def covers(self, target_date: str) -> bool:
        if target_date < self.effective_from:
            return False
        return (
            self.effective_until_exclusive is None
            or target_date < self.effective_until_exclusive
        )

    def binding(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "effective_from": self.effective_from,
            "effective_until_exclusive": self.effective_until_exclusive,
            "review_after": self.review_after,
            "terms": [term.binding() for term in self.terms],
        }

    def document(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "effective_from": self.effective_from,
            "effective_until_exclusive": self.effective_until_exclusive,
            "review_after": self.review_after,
            "terms": [term.document() for term in self.terms],
        }


_COMMISSION_ASSUMPTION = (
    "Broker commission is negotiated, not statutory, and this repository holds "
    "no live broker quote.  The assumed rate is 万3 (0.03% of the trade amount) "
    "with the conventional 5.00 CNY minimum per trade.  The statutory ceiling "
    "is 0.3%, so 万3 is a plausible retail term and not a bound."
)
_COMMISSION_MINIMUM_NOTE = (
    "Applied to the commission line alone.  Flooring the total instead would "
    "swallow the transfer fee and stamp duty into the minimum."
)
_TRANSFER_SOURCE = (
    "中国结算《关于降低股票交易过户费收费标准的通知》, published 2022-04-28"
)
_TRANSFER_NOTE = (
    "Cut 50% overall: Shanghai/Shenzhen A shares went from 0.02 per mille "
    "(Beijing 0.025) to a uniform 0.01 per mille, charged in both directions."
)
_STAMP_SOURCE_CURRENT = (
    "财政部 税务总局公告 2023 年第 39 号《关于减半征收证券交易印花税的公告》, "
    "effective 2023-08-28"
)
_STAMP_SOURCE_PREVIOUS = (
    "Sell-side stamp duty in force before 财政部 税务总局公告 2023 年第 39 号 "
    "(1 per mille, charged on the seller since 2008-09-19)"
)

_TERM_COMMISSION = FeeTerm(
    economic_fee_id="commission",
    label="Broker commission",
    sides=("BUY", "SELL"),
    basis=_BASIS_GROSS,
    rate="0.0003",
    minimum="5.00",
    maximum=None,
    rounding=_LINE_ROUNDING,
    source_id="SIMULATION_ASSUMPTION_COMMISSION",
    source="SIMULATION_ASSUMPTION",
    published_at=_ASSUMED_ON,
    assumption=True,
    note=f"{_COMMISSION_ASSUMPTION} {_COMMISSION_MINIMUM_NOTE}",
)

_TERM_TRANSFER = FeeTerm(
    economic_fee_id="transfer_fee",
    label="Share transfer fee",
    sides=("BUY", "SELL"),
    basis=_BASIS_GROSS,
    rate="0.00001",
    minimum=None,
    maximum=None,
    rounding=_LINE_ROUNDING,
    source_id="CHINACLEAR_TRANSFER_FEE_NOTICE_2022_04_28",
    source=_TRANSFER_SOURCE,
    published_at="2022-04-28",
    assumption=False,
    note=_TRANSFER_NOTE,
)

_TERM_STAMP_AT_ONE_PER_MILLE = FeeTerm(
    economic_fee_id="stamp_duty",
    label="Securities transaction stamp duty",
    sides=("SELL",),
    basis=_BASIS_GROSS,
    rate="0.001",
    minimum=None,
    maximum=None,
    rounding=_LINE_ROUNDING,
    source_id="STAMP_DUTY_SELL_SIDE_BEFORE_MOF_STA_2023_NO_39",
    source=_STAMP_SOURCE_PREVIOUS,
    published_at="2008-09-19",
    assumption=False,
    note="Charged on the sell side only, before the 2023 halving.",
)

_TERM_STAMP_AT_HALF_PER_MILLE = FeeTerm(
    economic_fee_id="stamp_duty",
    label="Securities transaction stamp duty",
    sides=("SELL",),
    basis=_BASIS_GROSS,
    rate="0.0005",
    minimum=None,
    maximum=None,
    rounding=_LINE_ROUNDING,
    source_id="MOF_STA_ANNOUNCEMENT_2023_NO_39",
    source=_STAMP_SOURCE_CURRENT,
    published_at="2023-08-27",
    assumption=False,
    note="Halved from 1 per mille to 0.5 per mille; charged on the sell side only.",
)


CN_A_SHARE_PAPER_FEE_SCHEDULE: tuple[FeeScheduleVersion, ...] = (
    FeeScheduleVersion(
        version="2022-04-29",
        effective_from="2022-04-29",
        effective_until_exclusive="2023-08-28",
        review_after="2023-08-28",
        terms=(_TERM_COMMISSION, _TERM_TRANSFER, _TERM_STAMP_AT_ONE_PER_MILLE),
    ),
    FeeScheduleVersion(
        version="2023-08-28",
        effective_from="2023-08-28",
        # No announced end date -- *not* a claim that the rates are certified
        # forever.  See ``review_after`` and the module docstring.
        effective_until_exclusive=None,
        review_after="2027-08-28",
        terms=(_TERM_COMMISSION, _TERM_TRANSFER, _TERM_STAMP_AT_HALF_PER_MILLE),
    ),
)


class FeeScheduleNotCertified(Exception):
    """No schedule version is certified for the requested trade date."""


def sandbox_order_fees(side: str, notional: Decimal, *, symbol=None, target_date=None) -> dict[str, Decimal]:
    """Keep the sandbox commission convention, and use dated statutory stock rates."""
    cents = Decimal("0.01")
    commission = transfer = stamp = Decimal("0.00")
    if notional > 0:
        commission = max(Decimal("5.00"), (notional * Decimal("0.00025")).quantize(cents, ROUND_HALF_UP))
        if not is_exchange_traded_fund(symbol):
            transfer = (notional * Decimal("0.00001")).quantize(cents, ROUND_HALF_UP)
            if side == "SELL":
                stamp_rate = Decimal("0.001") if target_date and target_date < "2023-08-28" else Decimal("0.0005")
                stamp = (notional * stamp_rate).quantize(cents, ROUND_HALF_UP)
    return {"commission": commission, "transfer_fee": transfer, "stamp_duty": stamp,
            "total": commission + transfer + stamp}


def select_fee_schedule_version(target_date: str) -> FeeScheduleVersion:
    """Return the version in force on ``target_date``.

    Fails closed rather than guessing: a date before the earliest certified
    change has no certified basis here, and silently charging the newest rates
    is exactly the defect this module exists to remove.
    """
    if not isinstance(target_date, str) or len(target_date) != 10:
        raise FeeScheduleNotCertified(f"trade date {target_date!r} is not a date")
    for version in CN_A_SHARE_PAPER_FEE_SCHEDULE:
        if version.covers(target_date):
            return version
    earliest = CN_A_SHARE_PAPER_FEE_SCHEDULE[0].effective_from
    raise FeeScheduleNotCertified(
        f"no certified fee version covers {target_date}; "
        f"the schedule starts at {earliest}"
    )


def review_due(target_date: str) -> bool:
    """True when the version in force has passed its own review horizon.

    Informational: the fee is still computed, but the caller is told the
    assumption behind it has not been re-verified for this period.
    """
    version = select_fee_schedule_version(target_date)
    return target_date > version.review_after


def profile_ref(side: str, version: FeeScheduleVersion) -> str:
    """The stable profile identity for one side of one version."""
    return f"{SCHEDULE_ID}-{version.version}-{side.lower()}"


def build_fee_profile(side: str, version: FeeScheduleVersion, known_at: str) -> FeeProfile:
    """Build the executable profile for one side of one schedule version.

    Each economic fee becomes its own line so a minimum can be attached to the
    commission alone, and so the breakdown the ledger records names the fee it
    belongs to instead of one opaque TOTAL.
    """
    terms = version.terms_for(side)
    if not terms:
        raise FeeScheduleNotCertified(f"version {version.version} has no {side} terms")
    scope = FeeScope((_MARKET,), (_SECURITY_CLASS,), side, _CURRENCY, _INVESTOR_CLASS)
    economic_ids = tuple(term.economic_fee_id for term in terms)
    lines = tuple(
        FeeLine(
            term.economic_fee_id,
            term.economic_fee_id,
            Charge(
                (term.economic_fee_id,),
                GrossRate(term.rate),
                term.rounding,
                minimum=term.minimum,
                maximum=term.maximum,
            ),
        )
        for term in terms
    )
    # A null boundary is only allowed with controlled evidence that the
    # boundary really is absent.  The transfer fee and the stamp duty have no
    # statutory minimum, and none of the three has a maximum.
    no_bound = tuple(
        f"{term.economic_fee_id}:{boundary}"
        for term in terms
        for boundary, value in (("minimum", term.minimum), ("maximum", term.maximum))
        if value is None
    )
    return FeeProfile(
        profile_ref(side, version),
        scope,
        version.effective_from,
        version.effective_until_exclusive,
        known_at,
        economic_ids,
        FeeUniverse(
            scope,
            version.effective_from,
            version.effective_until_exclusive,
            economic_ids,
            no_bound,
        ),
        lines,
        (),
        _TOTAL_ROUNDING,
    )


def fee_schedule_binding() -> dict[str, Any]:
    """The schedule as it enters the account's binding digest.

    Bound, so an account records exactly which rates and which provenance it
    was configured against; a rate edit or a version bump moves the digest and
    the account has to be re-assembled instead of silently repriced.
    """
    return {
        "schedule_id": SCHEDULE_ID,
        "currency": _CURRENCY,
        "market": _MARKET,
        "security_class": _SECURITY_CLASS,
        "simulated_investor_class": _INVESTOR_CLASS,
        "versions": [version.binding() for version in CN_A_SHARE_PAPER_FEE_SCHEDULE],
    }


def fee_schedule_document() -> dict[str, Any]:
    """The whole schedule as plain data, for the UI and for an audit record."""
    return {
        "schedule_id": SCHEDULE_ID,
        "currency": _CURRENCY,
        "market": _MARKET,
        "security_class": _SECURITY_CLASS,
        "simulated_investor_class": _INVESTOR_CLASS,
        "versions": [version.document() for version in CN_A_SHARE_PAPER_FEE_SCHEDULE],
    }


__all__ = [
    "CN_A_SHARE_PAPER_FEE_SCHEDULE",
    "SCHEDULE_ID",
    "FeeScheduleNotCertified",
    "FeeScheduleVersion",
    "FeeTerm",
    "build_fee_profile",
    "fee_schedule_binding",
    "fee_schedule_document",
    "profile_ref",
    "review_due",
    "select_fee_schedule_version",
]
