"""Machine-checked covering relation between an evaluated set and a fill domain.

The resource bound is a maximum over the prices the confirmation path will
accept.  Enumerating that whole set is what made realistic sells impossible
(``COMPUTATION_LIMIT`` at roughly ten million grid points), so the caller
evaluates only the worst attainable price -- the limit -- and *claims* it covers
the wider domain the ledger actually accepts.

A claim is worth nothing unless it can be checked.  This module turns the
argument into arithmetic over the fee profile itself:

``D``
    the prices confirmation accepts: ``p <= limit`` for a BUY, ``p >= limit``
    for a SELL, intersected with the rule's ``[lower, upper]`` band.  The ledger
    enforces exactly this in ``confirm``.
``C``
    the prices the bound actually evaluates (here: the single limit price).
``R``
    the reservation.  ``R`` must bound the worst outcome over all of ``D``.

What is proven
--------------
Every supported fee expression is non-decreasing in the gross amount whenever
its rates are non-negative: ``Fixed``/``PerShare``/``Parameter``/
``ContextAmount`` are constant in the gross, ``GrossRate`` is linear with a
non-negative coefficient, and ``Sum``/``Scale``/``Round`` preserve
non-decreasingness (``Scale`` only when its factor is non-negative, all four
supported rounding modes are monotone non-decreasing).  The per-line
``minimum``/``maximum`` clamp also preserves it.

That gives the BUY case directly: ``gross + fee`` rises with the price, so the
worst outcome sits at the top of ``D``, which is the limit.

For a SELL the objective is ``fee - gross``, which falls with the price only if
the fee grows *slower* than the gross.  With rounding in play the fee can grow a
little faster than its nominal rate, so the check carries an explicit headroom:
over a gross increment ``dg`` the fee can rise by at most
``sum(ceil_Qi(rate_i * dg))``, and the gross rises by exactly ``dg``.  The
condition is therefore::

    sum(ceil_Qi(rate_i * dg_min)) <= dg_min

evaluated at the *smallest* gross increment the price grid admits
(``quantity * 0.01``, because ``ledger.money`` rejects anything that is not
exactly representable in cents).

What is not proven
------------------
This is a sufficient condition, not a necessary one, and it is deliberately
conservative: a configuration whose fee still happens to fall with the price
can be refused because the arithmetic above cannot establish it.  Refusing is
the point -- the alternative is silently reserving too little.  Nothing here
certifies market rules, price limits, or the size of the fill domain itself;
``D`` is the caller's statement of what the ledger accepts.
"""

from __future__ import annotations

from decimal import Decimal, localcontext

from .decimal_math import IRValidationError, decimal_value
from .models import (
    Charge,
    ContextAmount,
    FeeProfile,
    Fixed,
    GrossRate,
    MonotoneCoverageClaim,
    Parameter,
    PerShare,
    Round,
    Scale,
    Sum,
)

# The finest price increment the ledger can accept: ``money`` requires an exact
# two-decimal amount, so no two distinct fill prices are closer than this.
MINIMUM_PRICE_STEP = Decimal("0.01")

# The objective directions a coverage claim may assert.
NON_DECREASING = "NON_DECREASING"
NON_INCREASING = "NON_INCREASING"
_DIRECTIONS = (NON_DECREASING, NON_INCREASING)


class CoverageUnproven(IRValidationError):
    """The claimed cover of the fill domain could not be established."""

    def __init__(self, location: str, detail: str) -> None:
        super().__init__("BOUND_COVERAGE_UNPROVEN", location, detail)


def _quantum(rounding) -> Decimal:
    """The absolute quantum of a rounding, or ``None``-free zero when exact."""
    value = decimal_value(rounding.quantum, location="rounding.quantum", positive=True)
    return Decimal("0") if rounding.mode == "EXACT" else value


def expression_rate_bound(expression, *, location: str) -> Decimal:
    """An upper bound on ``d(expression)/d(gross)`` over non-negative gross.

    Returns ``None``-free ``Decimal``; raises :class:`CoverageUnproven` when the
    expression cannot be bounded from above (a negative scale factor, or a
    construct outside the supported subset), because a bound that cannot be
    established is exactly the case that must fail closed.
    """
    if isinstance(expression, GrossRate):
        rate = decimal_value(expression.rate, location=f"{location}.rate")
        if rate < 0:
            raise CoverageUnproven(location, "a negative gross rate is not non-decreasing in the price")
        return rate
    if isinstance(expression, (Fixed, PerShare, Parameter, ContextAmount)):
        # Constant in the gross.  PerShare varies with quantity, not with price.
        return Decimal("0")
    if isinstance(expression, Sum):
        if not expression.terms:
            raise CoverageUnproven(location, "SUM has no terms")
        return sum(
            (expression_rate_bound(term, location=f"{location}.terms[{index}]")
             for index, term in enumerate(expression.terms)),
            Decimal("0"),
        )
    if isinstance(expression, Scale):
        factor = decimal_value(expression.factor, location=f"{location}.factor")
        if factor < 0:
            raise CoverageUnproven(location, "a negative scale factor reverses monotonicity")
        return factor * expression_rate_bound(expression.term, location=f"{location}.term")
    if isinstance(expression, Round):
        # Every supported rounding mode is monotone non-decreasing, so it cannot
        # turn a non-decreasing inner expression into a decreasing one.  Its
        # quantisation error is accounted for separately in the headroom.
        return expression_rate_bound(expression.term, location=f"{location}.term")
    raise CoverageUnproven(location, f"unsupported fee expression {type(expression).__name__}")


def expression_rounding_headroom(expression, *, location: str) -> Decimal:
    """The most the expression can gain from rounding over any gross increment.

    Each ``Round`` node contributes at most its own quantum; nested and summed
    nodes add up.  An ``EXACT`` rounding contributes nothing because it either
    represents the value exactly or fails.
    """
    if isinstance(expression, (Fixed, GrossRate, PerShare, Parameter, ContextAmount)):
        return Decimal("0")
    if isinstance(expression, Sum):
        return sum(
            (expression_rounding_headroom(term, location=f"{location}.terms[{index}]")
             for index, term in enumerate(expression.terms)),
            Decimal("0"),
        )
    if isinstance(expression, Scale):
        factor = decimal_value(expression.factor, location=f"{location}.factor")
        if factor < 0:
            raise CoverageUnproven(location, "a negative scale factor reverses monotonicity")
        return factor * expression_rounding_headroom(expression.term, location=f"{location}.term")
    if isinstance(expression, Round):
        return _quantum(expression.rounding) + expression_rounding_headroom(
            expression.term, location=f"{location}.term"
        )
    raise CoverageUnproven(location, f"unsupported fee expression {type(expression).__name__}")


def profile_rate_and_headroom(profile: FeeProfile) -> tuple[Decimal, Decimal]:
    """Total gross-rate bound and rounding headroom across every charge line.

    Lines that are not ``Charge`` (``KnownZero``, ``NotApplicable``) contribute
    nothing; ``Included`` lines are folded into their owner and are not charged
    separately.  ``Unknown`` is rejected by profile validation long before here.
    """
    rate = Decimal("0")
    headroom = Decimal("0")
    for index, line in enumerate(profile.lines):
        treatment = line.treatment
        if not isinstance(treatment, Charge):
            continue
        location = f"profile.lines[{index}]"
        rate += expression_rate_bound(treatment.expression, location=location)
        # The per-line rounding is applied by ``calculate_fee`` after the
        # expression is evaluated, and the minimum/maximum clamp that follows is
        # monotone, so it can only shrink an increase.
        headroom += _quantum(treatment.rounding) + expression_rounding_headroom(
            treatment.expression, location=location
        )
    return rate, headroom


def check_coverage(
    *,
    claim: MonotoneCoverageClaim,
    profile: FeeProfile,
    side: str,
    quantity: int,
    evaluated: tuple[Decimal, ...],
    location: str = "request.coverage",
) -> str:
    """Verify a coverage claim, or raise :class:`CoverageUnproven`.

    Returns the machine-readable basis string that goes into the certificate.
    """
    if claim.direction not in _DIRECTIONS:
        raise CoverageUnproven(location, f"unknown direction {claim.direction!r}")
    lower = decimal_value(claim.covered_lower, location=f"{location}.covered_lower", positive=True)
    upper = decimal_value(claim.covered_upper, location=f"{location}.covered_upper", positive=True)
    if lower > upper:
        raise CoverageUnproven(location, "covered domain is empty")
    if not evaluated:
        raise CoverageUnproven(location, "nothing was evaluated")
    for price in evaluated:
        if not lower <= price <= upper:
            raise CoverageUnproven(
                location, f"evaluated price {price} lies outside the covered domain [{lower}, {upper}]"
            )

    expected = NON_DECREASING if side == "BUY" else NON_INCREASING
    if claim.direction != expected:
        raise CoverageUnproven(
            location,
            f"a {side} needs direction {expected}, not {claim.direction}",
        )

    # The evaluated set must contain the end of the domain the direction says is
    # worst; otherwise the maximum over C need not be the maximum over D.
    worst_end = upper if claim.direction == NON_DECREASING else lower
    if worst_end not in evaluated:
        raise CoverageUnproven(
            location,
            f"the {claim.direction} extreme of the covered domain ({worst_end}) was not evaluated",
        )

    if lower == upper:
        # A single-point domain needs no monotonicity argument at all.
        return "SINGLE_POINT_DOMAIN"

    rate, headroom = profile_rate_and_headroom(profile)
    with localcontext() as arithmetic:
        arithmetic.prec = 40
        if claim.direction == NON_DECREASING:
            # gross + fee, with fee non-decreasing, always rises with the price.
            if quantity <= 0:
                raise CoverageUnproven(location, "quantity must be positive")
            return "OBJECTIVE_NON_DECREASING_IN_PRICE"

        # SELL: fee - gross must not rise.  Over the smallest gross increment
        # the cent-aligned price grid admits, the fee can gain at most the
        # rounding headroom plus its own rate, and the gross gains exactly dg.
        if rate >= 1:
            raise CoverageUnproven(
                location,
                f"the fee grows at {rate} per unit of gross, which is not slower than the gross",
            )
        gross_step = Decimal(quantity) * MINIMUM_PRICE_STEP
        allowed = gross_step - rate * gross_step
        if headroom > allowed:
            raise CoverageUnproven(
                location,
                "rounding headroom "
                f"{headroom} exceeds the {allowed} of gross gained over one price step "
                f"at quantity {quantity}; the endpoint is not proven to be the worst price",
            )
        return "OBJECTIVE_NON_INCREASING_IN_PRICE"
