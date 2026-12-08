from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any, Mapping, TypeAlias


DecimalText: TypeAlias = str


@dataclass(frozen=True)
class Rounding:
    quantum: DecimalText
    mode: str


@dataclass(frozen=True)
class ComputationPolicy:
    max_pairs: int
    max_decimal_digits: int
    max_scale: int
    max_expression_depth: int


@dataclass(frozen=True)
class Subject:
    instrument_id: str
    market: str
    security_class: str
    currency: str
    target_trade_date: str


@dataclass(frozen=True)
class FeeScope:
    markets: tuple[str, ...]
    security_classes: tuple[str, ...]
    side: str
    currency: str
    simulated_investor_class: str


@dataclass(frozen=True)
class FeeUniverse:
    scope: FeeScope
    effective_from: str
    effective_until_exclusive: str | None
    required_economic_ids: tuple[str, ...]
    no_minimum_or_maximum: tuple[str, ...] = ()
    obligation_requirement: str = "NONE_CERTIFIED"


@dataclass(frozen=True)
class FeeParameter:
    name: str
    values: tuple[DecimalText, ...]
    unit: str = "CNY"


@dataclass(frozen=True)
class Fixed:
    amount: DecimalText


@dataclass(frozen=True)
class Parameter:
    name: str


@dataclass(frozen=True)
class GrossRate:
    rate: DecimalText


@dataclass(frozen=True)
class PerShare:
    amount_per_share: DecimalText


@dataclass(frozen=True)
class ContextAmount:
    name: str


@dataclass(frozen=True)
class Sum:
    terms: tuple["FeeExpression", ...]


@dataclass(frozen=True)
class Scale:
    factor: DecimalText
    term: "FeeExpression"


@dataclass(frozen=True)
class Round:
    term: "FeeExpression"
    rounding: Rounding


FeeExpression: TypeAlias = Fixed | Parameter | GrossRate | PerShare | ContextAmount | Sum | Scale | Round


@dataclass(frozen=True)
class Charge:
    covers: tuple[str, ...]
    expression: FeeExpression
    rounding: Rounding
    minimum: DecimalText | None = None
    maximum: DecimalText | None = None


@dataclass(frozen=True)
class Included:
    owner_line_id: str


@dataclass(frozen=True)
class KnownZero:
    basis_refs: tuple[str, ...]


@dataclass(frozen=True)
class NotApplicable:
    basis_refs: tuple[str, ...]


@dataclass(frozen=True)
class Unknown:
    missing: tuple[str, ...]


FeeTreatment: TypeAlias = Charge | Included | KnownZero | NotApplicable | Unknown


@dataclass(frozen=True)
class FeeLine:
    line_id: str
    economic_fee_id: str
    treatment: FeeTreatment


@dataclass(frozen=True)
class FeeProfile:
    profile_ref: str
    scope: FeeScope
    effective_from: str
    effective_until_exclusive: str | None
    known_at: str
    economic_fee_universe: tuple[str, ...]
    universe: FeeUniverse
    lines: tuple[FeeLine, ...]
    parameters: tuple[FeeParameter, ...]
    total_rounding: Rounding
    aggregation: str = "ONE_ORDER_ONE_EVENT"
    context_capability: str = "SUPPORTED"


@dataclass(frozen=True)
class FeeContext:
    context_ref: str
    account_id: str
    proposal_id: str
    subject_ref: str
    subject: Subject
    side: str
    requested_quantity: str
    currency: str
    account_version: str
    position_version: str
    available_at: str
    simulated_investor_class: str
    cash: DecimalText
    sellable_shares: str
    money_values: tuple[tuple[str, DecimalText], ...] = ()
    obligation_refs: tuple[str, ...] = ()
    required_claims: tuple[str, ...] = ()
    allocation_plan_ref: str | None = None
    completeness: str = "COMPLETE"


@dataclass(frozen=True)
class ExplicitPriceDomain:
    prices: tuple[DecimalText, ...]


@dataclass(frozen=True)
class GridPriceDomain:
    lower: DecimalText
    upper: DecimalText
    step: DecimalText
    anchor: DecimalText


PriceDomain: TypeAlias = ExplicitPriceDomain | GridPriceDomain


@dataclass(frozen=True)
class RuleProjection:
    subject_ref: str
    side: str
    quantity_min: str
    quantity_max: str
    quantity_step: str
    price_lower: DecimalText
    price_upper: DecimalText
    currency: str = "CNY"


@dataclass(frozen=True)
class PriceModelProjection:
    markets: tuple[str, ...]
    currency: str = "CNY"
    method: str = "RAW_IDENTITY"


@dataclass(frozen=True)
class CalendarProjection:
    target_trade_date: str
    timezone: str = "Asia/Shanghai"


@dataclass(frozen=True)
class MonotoneCoverageClaim:
    """Claim that a wider fill domain is covered by evaluating fewer prices.

    ``price_domain`` on a :class:`BoundRequest` is the set the algorithm
    *evaluates* (call it ``C``).  The ledger accepts a wider set of fill prices
    (call it ``D``), and the reservation must bound the worst outcome over all
    of ``D``, not just over ``C``.  When ``C`` is a strict subset of ``D`` the
    caller states the wider domain here, together with the direction in which
    the objective is claimed to be monotone in price:

    * ``NON_DECREASING`` -- the worst outcome is at ``covered_upper`` (a BUY,
      whose cost rises with the price).
    * ``NON_INCREASING`` -- the worst outcome is at ``covered_lower`` (a SELL,
      whose net cash gap shrinks as the price rises).

    A claim is only *honoured* when :func:`compute_resource_bound` can verify it
    against the actual fee profile.  It is never taken on trust: an unverifiable
    claim fails closed with ``BOUND_COVERAGE_UNPROVEN`` instead of silently
    under-reserving.  See ``core.covering`` for what is checked.
    """

    covered_lower: DecimalText
    covered_upper: DecimalText
    direction: str


@dataclass(frozen=True)
class BoundRequest:
    request_ref: str
    proposal_id: str
    account_id: str
    expected_account_version: str
    expected_position_version: str
    subject_ref: str
    subject: Subject
    side: str
    quantity: str
    binding_limit: DecimalText
    knowledge_cutoff: str
    price_domain: PriceDomain
    price_domain_basis_refs: tuple[str, ...]
    fee_profile_ref: str
    fee_context_ref: str
    rule: RuleProjection
    price_model: PriceModelProjection
    calendar: CalendarProjection
    gross_rounding: Rounding
    reserve_rounding: Rounding
    allocation_claims: tuple[str, ...]
    computation_policy: ComputationPolicy
    dependency_available_at: tuple[tuple[str, str], ...] = ()
    coverage: MonotoneCoverageClaim | None = None


@dataclass(frozen=True)
class FeeBreakdown:
    total: Decimal
    line_amounts: tuple[tuple[str, Decimal], ...]


@dataclass(frozen=True)
class BoundWitness:
    price: Decimal
    parameter_values: tuple[tuple[str, Decimal], ...]
    gross: Decimal
    fee: Decimal
    objective_value: Decimal


@dataclass(frozen=True)
class PriceDomainCoverage:
    """What was evaluated, and the wider domain it is proven to cover.

    ``D`` (``covered_lower``..``covered_upper``) is what the confirmation path
    will accept; ``C`` (``evaluated_prices``) is what the bound enumerated.  When
    they differ, ``basis`` names the argument that makes the evaluated extreme
    the worst point of ``D`` -- today that is always the verified monotonicity of
    the objective in price, never a comment.  ``attained_at`` is the evaluated
    price at which the worst outcome was found, so a reader can check it is the
    end of ``D`` the direction implies.
    """

    covered_lower: DecimalText
    covered_upper: DecimalText
    direction: str
    basis: str
    attained_at: DecimalText
    evaluated_prices: tuple[DecimalText, ...]


@dataclass(frozen=True)
class EnumerationCertificate:
    domain_ref: str
    objective: str
    parameter_names: tuple[str, ...]
    price_count: int
    parameter_assignment_count: int
    expected_pair_count: int
    evaluated_pair_count: int
    witnesses: tuple[BoundWitness, ...]
    coverage: PriceDomainCoverage | None = None


@dataclass(frozen=True)
class ResourceBoundResult:
    input_ref: str
    result_kind: str
    applicability: str
    cash_required: Decimal | None
    shares_required: int | None
    unrounded_cash_bound: Decimal | None
    reserve_rounding_excess: Decimal | None
    certificate: EnumerationCertificate | None
    errors: tuple[str, ...] = ()
    claimed_verification: str = "NOT_RUN"


@dataclass(frozen=True)
class VerificationReport:
    status: str
    checked_scope: str
    errors: tuple[str, ...]
    recomputed: ResourceBoundResult | None


@dataclass(frozen=True)
class VerifiedResources:
    cash_required: Decimal
    shares_required: int
    input_ref: str
    business_eligible: bool = field(default=False, init=False)


@dataclass(frozen=True)
class Envelope:
    spec: str
    id: str
    type: str
    world: str
    available_at: str
    origin: str
    value: Mapping[str, Any]


@dataclass(frozen=True)
class Registry:
    spec: str
    entries: tuple[Envelope, ...]


@dataclass(frozen=True)
class RegistryValidation:
    valid: bool
    errors: tuple[str, ...] = field(default_factory=tuple)
    synthetic_refs: tuple[str, ...] = field(default_factory=tuple)
