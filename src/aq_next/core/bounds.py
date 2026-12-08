from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime
from decimal import Decimal, localcontext
from itertools import product
from math import prod

from .covering import check_coverage
from .decimal_math import (
    IRValidationError,
    decimal_value,
    limited_decimal_value,
    limited_shares_value,
    round_money,
    validate_decimal_limits,
)
from .fee import calculate_fee, validate_fee_profile
from .models import (
    BoundRequest,
    BoundWitness,
    EnumerationCertificate,
    ExplicitPriceDomain,
    FeeContext,
    FeeProfile,
    GridPriceDomain,
    PriceDomainCoverage,
    ResourceBoundResult,
    VerificationReport,
    VerifiedResources,
)


def _instant(raw: str, location: str) -> datetime:
    if not isinstance(raw, str):
        raise IRValidationError("INSTANT_INVALID", location, "instant must be a string")
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise IRValidationError("INSTANT_INVALID", location, "instant must be ISO-8601") from exc
    if value.tzinfo is None or value.utcoffset() is None:
        raise IRValidationError("INSTANT_INVALID", location, "explicit UTC offset is required")
    return value


def _price_text(value: Decimal) -> str:
    return format(value, "f")


def _validate_bindings(request: BoundRequest, profile: FeeProfile, context: FeeContext) -> int:
    policy = request.computation_policy
    for field_name in ("max_pairs", "max_decimal_digits", "max_scale", "max_expression_depth"):
        if not isinstance(getattr(policy, field_name), int) or getattr(policy, field_name) <= 0:
            raise IRValidationError("STRUCTURE_INVALID", f"computation_policy.{field_name}", "must be a positive integer")
    if request.side not in {"BUY", "SELL"} or context.side != request.side or profile.scope.side != request.side:
        raise IRValidationError("SUBJECT_MISMATCH", "side", "request, context and fee profile side must match")
    if request.account_id != context.account_id or request.proposal_id != context.proposal_id:
        raise IRValidationError("SUBJECT_MISMATCH", "context", "account and proposal bindings must match")
    if request.expected_account_version != context.account_version or request.expected_position_version != context.position_version:
        raise IRValidationError("ACCOUNT_VERSION_CONFLICT", "context", "account and position versions must match")
    if request.subject_ref != context.subject_ref or request.subject_ref != request.rule.subject_ref or request.subject != context.subject:
        raise IRValidationError("SUBJECT_MISMATCH", "subject_ref", "subject identity and immutable version must match")
    subject = request.subject
    if subject.currency != "CNY" or context.currency != subject.currency or request.rule.currency != subject.currency or request.price_model.currency != subject.currency:
        raise IRValidationError("UNIT_CONFLICT", "currency", "all resource-bound currency fields must be CNY")
    if subject.market not in profile.scope.markets or subject.market not in request.price_model.markets:
        raise IRValidationError("SUBJECT_MISMATCH", "subject.market", "market is outside the fee or price-model scope")
    if subject.security_class not in profile.scope.security_classes or context.simulated_investor_class != profile.scope.simulated_investor_class:
        raise IRValidationError("SUBJECT_MISMATCH", "subject.security_class", "security or investor class is outside fee scope")
    if request.price_model.method != "RAW_IDENTITY":
        raise IRValidationError("BOUND_METHOD_UNSUPPORTED", "price_model.method", "only RAW_IDENTITY is supported")
    if request.calendar.target_trade_date != subject.target_trade_date or request.calendar.timezone != "Asia/Shanghai":
        raise IRValidationError("SUBJECT_MISMATCH", "calendar", "calendar must match the subject and Asia/Shanghai")
    target_date = date.fromisoformat(subject.target_trade_date)
    if target_date < date.fromisoformat(profile.effective_from) or (
        profile.effective_until_exclusive is not None and target_date >= date.fromisoformat(profile.effective_until_exclusive)
    ):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.effective", "fee profile is not effective on target date")
    if request.fee_profile_ref != profile.profile_ref or request.fee_context_ref != context.context_ref:
        raise IRValidationError("REFERENCE_MISMATCH", "fee_refs", "request fee references do not match supplied immutable objects")
    if context.completeness != "COMPLETE":
        raise IRValidationError("FEE_CONTEXT_MISSING", "context.completeness", "fee context is incomplete or conflicting")
    if profile.universe.obligation_requirement != "NONE_CERTIFIED" or context.obligation_refs or context.required_claims or request.allocation_claims or context.allocation_plan_ref is not None:
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "context.obligations", "AQN-IR/0.1.1 executable subset excludes obligations and allocations")
    if context.required_claims != request.allocation_claims:
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "allocation_claims", "allocation claims must match exactly")
    q = limited_shares_value(request.quantity, max_digits=policy.max_decimal_digits, location="request.quantity")
    if request.quantity != context.requested_quantity:
        raise IRValidationError("SUBJECT_MISMATCH", "request.quantity", "request and context quantities must match")
    rule_min = limited_shares_value(request.rule.quantity_min, max_digits=policy.max_decimal_digits, location="rule.quantity_min")
    rule_max = limited_shares_value(request.rule.quantity_max, max_digits=policy.max_decimal_digits, location="rule.quantity_max")
    rule_step = limited_shares_value(request.rule.quantity_step, max_digits=policy.max_decimal_digits, location="rule.quantity_step")
    if request.rule.side != request.side or not rule_min <= q <= rule_max or (q - rule_min) % rule_step:
        raise IRValidationError("QUANTITY_DOMAIN_INVALID", "request.quantity", "quantity is outside the declared rule domain")
    if request.side == "SELL" and q > limited_shares_value(context.sellable_shares, max_digits=policy.max_decimal_digits, location="context.sellable_shares", positive=False):
        raise IRValidationError("INSUFFICIENT_SELLABLE_SHARES", "context.sellable_shares", "sell quantity exceeds immutable sellable shares")
    limited_decimal_value(context.cash, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="context.cash")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    if _instant(context.available_at, "context.available_at") > cutoff or _instant(profile.known_at, "profile.known_at") > cutoff:
        raise IRValidationError("BOUND_STALE", "knowledge_cutoff", "fee input became available after the knowledge cutoff")
    for ref, raw in request.dependency_available_at:
        if _instant(raw, f"dependency_available_at.{ref}") > cutoff:
            raise IRValidationError("BOUND_STALE", f"dependency_available_at.{ref}", "dependency became available after cutoff")
    if not request.price_domain_basis_refs:
        raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain_basis_refs", "price domain requires evidence")
    if request.reserve_rounding.mode not in {"CEILING", "EXACT"}:
        raise IRValidationError("ROUNDING_INVALID", "request.reserve_rounding", "acceptance reserve requires CEILING or exact representation")
    for name, rounding in (("gross_rounding", request.gross_rounding), ("reserve_rounding", request.reserve_rounding)):
        limited_decimal_value(rounding.quantum, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"request.{name}.quantum", positive=True)
    validate_fee_profile(profile, policy=policy)
    return q


def _prices(request: BoundRequest) -> tuple[Decimal, ...]:
    policy = request.computation_policy
    domain = request.price_domain
    if isinstance(domain, ExplicitPriceDomain):
        if not domain.prices:
            raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain.prices", "explicit domain is empty")
        prices = tuple(limited_decimal_value(raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"price_domain.prices[{index}]", positive=True) for index, raw in enumerate(domain.prices))
        if any(left >= right for left, right in zip(prices, prices[1:])):
            raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain.prices", "prices must be strictly increasing and unique")
    elif isinstance(domain, GridPriceDomain):
        lower = limited_decimal_value(domain.lower, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="price_domain.lower", positive=True)
        upper = limited_decimal_value(domain.upper, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="price_domain.upper", positive=True)
        step = limited_decimal_value(domain.step, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="price_domain.step", positive=True)
        anchor = limited_decimal_value(domain.anchor, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="price_domain.anchor")
        if lower > upper:
            raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain", "lower exceeds upper")
        with localcontext() as arithmetic:
            arithmetic.prec = max(28, policy.max_decimal_digits * (policy.max_expression_depth + 3) + 12)
            lower_k = (lower - anchor) / step
            upper_k = (upper - anchor) / step
            if lower_k != lower_k.to_integral_value() or upper_k != upper_k.to_integral_value():
                raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain", "both endpoints must lie on the anchored grid")
            first, last = int(lower_k), int(upper_k)
            if first < 0 or last < first:
                raise IRValidationError("PRICE_DOMAIN_INVALID", "price_domain", "grid indices must be non-negative and ordered")
            if last - first + 1 > policy.max_pairs:
                raise IRValidationError("COMPUTATION_LIMIT", "price_domain", "full grid exceeds the configured pair budget")
            prices = tuple(anchor + Decimal(index) * step for index in range(first, last + 1))
    else:
        raise IRValidationError("BOUND_METHOD_UNSUPPORTED", "price_domain", "only finite GRID and EXPLICIT domains are supported")
    binding = limited_decimal_value(request.binding_limit, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="request.binding_limit", positive=True)
    rule_lower = limited_decimal_value(request.rule.price_lower, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="rule.price_lower", positive=True)
    rule_upper = limited_decimal_value(request.rule.price_upper, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="rule.price_upper", positive=True)
    for index, price in enumerate(prices):
        validate_decimal_limits(price, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"price_domain[{index}]")
        if not rule_lower <= price <= rule_upper:
            raise IRValidationError("PRICE_DOMAIN_INVALID", f"price_domain[{index}]", "price is outside the declared rule range")
        if request.side == "BUY" and price > binding:
            raise IRValidationError("PRICE_DOMAIN_INVALID", f"price_domain[{index}]", "buy price exceeds binding limit")
        if request.side == "SELL" and price < binding:
            raise IRValidationError("PRICE_DOMAIN_INVALID", f"price_domain[{index}]", "sell price is below binding limit")
    return prices


def _assignments(profile: FeeProfile) -> tuple[dict[str, str], ...]:
    if not profile.parameters:
        return ({},)
    names = tuple(item.name for item in profile.parameters)
    return tuple(dict(zip(names, values, strict=True)) for values in product(*(item.values for item in profile.parameters)))


def compute_resource_bound(request: BoundRequest, profile: FeeProfile, context: FeeContext) -> ResourceBoundResult:
    q = _validate_bindings(request, profile, context)
    try:
        prices = _prices(request)
    except IRValidationError as exc:
        if exc.code != "COMPUTATION_LIMIT":
            raise
        return ResourceBoundResult(request.request_ref, "NO_BOUND", "UNESTABLISHED", None, None, None, None, None, ("COMPUTATION_LIMIT",))
    assignment_count = prod(len(item.values) for item in profile.parameters) if profile.parameters else 1
    if assignment_count > request.computation_policy.max_pairs or len(prices) > request.computation_policy.max_pairs // assignment_count:
        return ResourceBoundResult(
            input_ref=request.request_ref,
            result_kind="NO_BOUND",
            applicability="UNESTABLISHED",
            cash_required=None,
            shares_required=None,
            unrounded_cash_bound=None,
            reserve_rounding_excess=None,
            certificate=None,
            errors=("COMPUTATION_LIMIT",),
        )
    assignments = _assignments(profile)
    pair_count = len(prices) * len(assignments)
    if pair_count > request.computation_policy.max_pairs:
        return ResourceBoundResult(
            input_ref=request.request_ref,
            result_kind="NO_BOUND",
            applicability="UNESTABLISHED",
            cash_required=None,
            shares_required=None,
            unrounded_cash_bound=None,
            reserve_rounding_excess=None,
            certificate=None,
            errors=("COMPUTATION_LIMIT",),
        )
    # A claim that the evaluated set covers a wider fill domain is verified here,
    # before anything is reserved.  It is never taken on trust: an unverifiable
    # claim raises BOUND_COVERAGE_UNPROVEN, so a caller cannot narrow the
    # evaluated set and keep the reservation it happened to produce.
    coverage_basis = None
    if request.coverage is not None:
        coverage_basis = check_coverage(
            claim=request.coverage,
            profile=profile,
            side=request.side,
            quantity=q,
            evaluated=prices,
        )
    evaluated: list[BoundWitness] = []
    with localcontext() as arithmetic:
        arithmetic.prec = max(28, request.computation_policy.max_decimal_digits * (request.computation_policy.max_expression_depth + 3) + 12)
        for price in prices:
            gross_unrounded = Decimal(q) * price
            gross = round_money(gross_unrounded, request.gross_rounding.quantum, request.gross_rounding.mode, location="request.gross_rounding")
            validate_decimal_limits(gross, max_digits=request.computation_policy.max_decimal_digits, max_scale=request.computation_policy.max_scale, location="gross")
            for assignment in assignments:
                fees = calculate_fee(
                    profile,
                    context,
                    quantity=request.quantity,
                    price=_price_text(price),
                    parameter_values=assignment,
                    policy=request.computation_policy,
                    gross_rounding=request.gross_rounding,
                )
                objective = gross + fees.total if request.side == "BUY" else max(Decimal("0"), fees.total - gross)
                validate_decimal_limits(objective, max_digits=request.computation_policy.max_decimal_digits, max_scale=request.computation_policy.max_scale, location="objective")
                evaluated.append(
                    BoundWitness(
                        price=price,
                        parameter_values=tuple((name, decimal_value(value, location=f"assignment.{name}")) for name, value in sorted(assignment.items())),
                        gross=gross,
                        fee=fees.total,
                        objective_value=objective,
                    )
                )
    worst = max(item.objective_value for item in evaluated)
    witnesses = tuple(item for item in evaluated if item.objective_value == worst)
    with localcontext() as arithmetic:
        arithmetic.prec = max(28, request.computation_policy.max_decimal_digits * (request.computation_policy.max_expression_depth + 3) + 12)
        required = round_money(worst, request.reserve_rounding.quantum, request.reserve_rounding.mode, location="request.reserve_rounding")
        if required < worst:
            raise IRValidationError("BOUND_UNDERESTIMATED", "request.reserve_rounding", "final reserve rounding underestimated the bound")
        rounding_excess = required - worst
    if coverage_basis is None:
        # No claim was made, so the evaluated set is the whole domain: the
        # algorithm enumerated it.  Recorded explicitly so a reader can tell
        # "C equals D by construction" from "C is a proven cover of D".
        coverage = PriceDomainCoverage(
            covered_lower=_price_text(min(prices)),
            covered_upper=_price_text(max(prices)),
            direction="NON_DECREASING",
            basis="EXHAUSTIVE_ENUMERATION",
            attained_at=_price_text(witnesses[0].price),
            evaluated_prices=tuple(_price_text(price) for price in prices),
        )
    else:
        assert request.coverage is not None
        coverage = PriceDomainCoverage(
            covered_lower=request.coverage.covered_lower,
            covered_upper=request.coverage.covered_upper,
            direction=request.coverage.direction,
            basis=coverage_basis,
            attained_at=_price_text(witnesses[0].price),
            evaluated_prices=tuple(_price_text(price) for price in prices),
        )
    certificate = EnumerationCertificate(
        domain_ref=request.request_ref,
        objective="BUY_GROSS_PLUS_FEES" if request.side == "BUY" else "SELL_POSITIVE_NET_GAP",
        parameter_names=tuple(item.name for item in profile.parameters),
        price_count=len(prices),
        parameter_assignment_count=len(assignments),
        expected_pair_count=pair_count,
        evaluated_pair_count=len(evaluated),
        witnesses=witnesses,
        coverage=coverage,
    )
    return ResourceBoundResult(
        input_ref=request.request_ref,
        result_kind="EXACT_WORST_CASE",
        applicability="ESTABLISHED",
        cash_required=required,
        shares_required=0 if request.side == "BUY" else q,
        unrounded_cash_bound=worst,
        reserve_rounding_excess=rounding_excess,
        certificate=certificate,
    )


def verify_resource_bound(
    request: BoundRequest,
    profile: FeeProfile,
    context: FeeContext,
    candidate: ResourceBoundResult,
) -> VerificationReport:
    try:
        recomputed = compute_resource_bound(request, profile, context)
    except IRValidationError as exc:
        return VerificationReport(status="REJECTED", checked_scope="FULL_DOMAIN", errors=(exc.code,), recomputed=None)
    candidate_without_claim = replace(candidate, claimed_verification="NOT_RUN")
    if candidate_without_claim != recomputed:
        return VerificationReport(status="REJECTED", checked_scope="FULL_DOMAIN", errors=("BOUND_CERTIFICATE_INVALID",), recomputed=recomputed)
    if recomputed.result_kind not in {"EXACT_WORST_CASE", "CONSERVATIVE_BOUND"} or recomputed.applicability != "ESTABLISHED" or recomputed.errors:
        return VerificationReport(status="REJECTED", checked_scope="FULL_DOMAIN", errors=("BOUND_NOT_ACCEPTABLE",), recomputed=recomputed)
    # ``checked_scope`` states *how* the whole domain was covered.  Reporting
    # "FULL_DOMAIN" for a bound that only evaluated one price is exactly the
    # confusion this fixes, so the two cases are named differently.
    coverage = recomputed.certificate.coverage if recomputed.certificate else None
    scope = (
        "FULL_DOMAIN"
        if coverage is None or coverage.basis == "EXHAUSTIVE_ENUMERATION"
        else f"FULL_DOMAIN_BY_COVERAGE_PROOF[{coverage.basis}]"
    )
    return VerificationReport(status="MATCHED", checked_scope=scope, errors=(), recomputed=recomputed)


def recompute_verified_resources(
    request: BoundRequest,
    profile: FeeProfile,
    context: FeeContext,
    candidate: ResourceBoundResult,
) -> VerifiedResources:
    """Recompute mathematical requirements now.

    The returned projection is deliberately not a business-acceptance credential. A
    trusted ledger entry must separately establish provenance, authorization, current
    versions, risk, freeze time, available resources, claims, and atomic persistence.
    """
    report = verify_resource_bound(request, profile, context, candidate)
    if report.status != "MATCHED" or report.recomputed is None:
        raise IRValidationError("BOUND_CERTIFICATE_INVALID", "candidate", ",".join(report.errors))
    result = report.recomputed
    assert result.cash_required is not None and result.shares_required is not None
    return VerifiedResources(result.cash_required, result.shares_required, result.input_ref)
