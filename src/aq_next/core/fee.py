from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal, DecimalException, Inexact, Rounded, localcontext
import hashlib
import json

from .decimal_math import (
    IRValidationError,
    decimal_value,
    limited_decimal_value,
    limited_shares_value,
    round_money,
    validate_decimal_limits,
)
from .models import (
    Charge,
    ComputationPolicy,
    ContextAmount,
    FeeBreakdown,
    FeeContext,
    FeeExpression,
    FeeProfile,
    Fixed,
    GrossRate,
    Included,
    KnownZero,
    NotApplicable,
    Parameter,
    PerShare,
    Round,
    Rounding,
    Scale,
    Sum,
    Unknown,
)


@dataclass(frozen=True)
class FeeShortfallWitness:
    """One vertex checked by the partial-fill cumulative-fee envelope."""

    quantity: int
    gross: Decimal
    fee_upper_bound: Decimal
    cash_shortfall_upper_bound: Decimal


@dataclass(frozen=True)
class FeeShortfallBound:
    """Conservative maximum fee-minus-gross cash reserve for every prefix."""

    proof_policy_id: str
    cash_required: Decimal
    profile_ref: str
    profile_digest: str
    maximum_quantity: int
    sell_price_lower: Decimal
    sell_price_upper: Decimal
    witnesses: tuple[FeeShortfallWitness, ...]


def _unique(values: tuple[str, ...], *, location: str) -> None:
    if len(values) != len(set(values)):
        raise IRValidationError("DUPLICATE_VALUE", location, "values must be unique")


def _parse_date(raw: str, location: str) -> date:
    if not isinstance(raw, str) or len(raw) != 10:
        raise IRValidationError("DATE_INVALID", location, "expected YYYY-MM-DD")
    try:
        parsed = date.fromisoformat(raw)
    except ValueError as exc:
        raise IRValidationError("DATE_INVALID", location, "expected YYYY-MM-DD") from exc
    if parsed.isoformat() != raw:
        raise IRValidationError("DATE_INVALID", location, "date must use canonical ISO form")
    return parsed


def _bounded(value: Decimal, policy: ComputationPolicy, location: str) -> Decimal:
    validate_decimal_limits(value, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=location)
    return value


def _validate_rounding(rounding, policy: ComputationPolicy, location: str) -> None:
    quantum = limited_decimal_value(rounding.quantum, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"{location}.quantum", positive=True)
    round_money(Decimal("0"), rounding.quantum, rounding.mode, location=location)


def _expression_info(expression: FeeExpression, *, location: str, policy: ComputationPolicy | None, depth: int = 1) -> tuple[int, set[str]]:
    if isinstance(expression, (Fixed, GrossRate, PerShare)):
        raw = expression.amount if isinstance(expression, Fixed) else expression.rate if isinstance(expression, GrossRate) else expression.amount_per_share
        value = limited_decimal_value(raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=location) if policy else decimal_value(raw, location=location)
        return depth, set()
    if isinstance(expression, Parameter):
        if not expression.name:
            raise IRValidationError("STRUCTURE_INVALID", location, "parameter name is empty")
        return depth, {expression.name}
    if isinstance(expression, ContextAmount):
        if not expression.name:
            raise IRValidationError("STRUCTURE_INVALID", location, "context amount name is empty")
        return depth, set()
    if isinstance(expression, Sum):
        if not expression.terms:
            raise IRValidationError("STRUCTURE_INVALID", location, "SUM terms must be non-empty")
        infos = [_expression_info(term, location=f"{location}.terms[{index}]", policy=policy, depth=depth + 1) for index, term in enumerate(expression.terms)]
        return max(item[0] for item in infos), set().union(*(item[1] for item in infos))
    if isinstance(expression, Scale):
        factor = limited_decimal_value(expression.factor, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"{location}.factor") if policy else decimal_value(expression.factor, location=f"{location}.factor")
        inner_depth, names = _expression_info(expression.term, location=f"{location}.term", policy=policy, depth=depth + 1)
        return inner_depth, names
    if isinstance(expression, Round):
        if policy:
            _validate_rounding(expression.rounding, policy, f"{location}.rounding")
        else:
            round_money(Decimal("0"), expression.rounding.quantum, expression.rounding.mode, location=f"{location}.rounding")
        return _expression_info(expression.term, location=f"{location}.term", policy=policy, depth=depth + 1)
    raise IRValidationError("STRUCTURE_INVALID", location, "unsupported fee expression")


def validate_fee_profile(profile: FeeProfile, *, policy: ComputationPolicy | None = None) -> None:
    if not profile.profile_ref or not profile.scope.markets or not profile.scope.security_classes:
        raise IRValidationError("STRUCTURE_INVALID", "profile", "profile identity, markets and security classes must be non-empty")
    if profile.aggregation != "ONE_ORDER_ONE_EVENT":
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "profile.aggregation", "only one order / one event is supported")
    if profile.context_capability != "SUPPORTED":
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "profile.context_capability", "context capability is not supported")
    if profile.scope != profile.universe.scope:
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.scope", "profile and controlled universe scopes differ")
    if (profile.effective_from, profile.effective_until_exclusive) != (
        profile.universe.effective_from,
        profile.universe.effective_until_exclusive,
    ):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.effective", "profile and universe effective ranges differ")
    _parse_date(profile.effective_from, "profile.effective_from")
    if profile.effective_until_exclusive is not None:
        until = _parse_date(profile.effective_until_exclusive, "profile.effective_until_exclusive")
        if until <= _parse_date(profile.effective_from, "profile.effective_from"):
            raise IRValidationError("STRUCTURE_INVALID", "profile.effective_until_exclusive", "effective range must be non-empty")
    _unique(profile.economic_fee_universe, location="profile.economic_fee_universe")
    _unique(profile.universe.required_economic_ids, location="universe.required_economic_ids")
    if not profile.economic_fee_universe or not profile.universe.required_economic_ids or not profile.lines:
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile", "fee universe and lines must be non-empty; explicit zero requires a KNOWN_ZERO line")
    if set(profile.economic_fee_universe) != set(profile.universe.required_economic_ids):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.economic_fee_universe", "does not equal the controlled universe")
    line_ids = tuple(line.line_id for line in profile.lines)
    economic_line_ids = tuple(line.economic_fee_id for line in profile.lines)
    _unique(line_ids, location="profile.lines.line_id")
    _unique(economic_line_ids, location="profile.lines.economic_fee_id")
    by_line = {line.line_id: line for line in profile.lines}
    owners: dict[str, list[str]] = {name: [] for name in profile.economic_fee_universe}
    declared_parameters = tuple(parameter.name for parameter in profile.parameters)
    _unique(declared_parameters, location="profile.parameters.name")
    used_parameters: set[str] = set()
    for parameter in profile.parameters:
        if parameter.unit != "CNY" or not parameter.values:
            raise IRValidationError("UNIT_CONFLICT", f"profile.parameters.{parameter.name}", "parameter requires non-empty CNY values")
        numeric_values = []
        for index, raw in enumerate(parameter.values):
            value = limited_decimal_value(raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"profile.parameters.{parameter.name}.values[{index}]") if policy else decimal_value(raw, location=f"profile.parameters.{parameter.name}.values[{index}]")
            numeric_values.append(value)
        if len(numeric_values) != len(set(numeric_values)):
            raise IRValidationError("PARAMETER_DUPLICATE", f"profile.parameters.{parameter.name}.values", "numeric duplicates are forbidden")
    for index, line in enumerate(profile.lines):
        location = f"profile.lines[{index}]"
        if line.economic_fee_id not in owners:
            raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", location, "economic fee is outside the controlled universe")
        treatment = line.treatment
        if isinstance(treatment, Charge):
            if not treatment.covers or len(treatment.covers) != len(set(treatment.covers)):
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", f"{location}.covers", "covers must be non-empty and unique")
            if line.economic_fee_id not in treatment.covers:
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", f"{location}.covers", "charge root must cover its own economic id")
            for economic_id in treatment.covers:
                if economic_id not in owners:
                    raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", f"{location}.covers", "covers contains an unknown economic id")
                owners[economic_id].append(line.line_id)
            depth, names = _expression_info(treatment.expression, location=f"{location}.expression", policy=policy)
            used_parameters.update(names)
            if policy and depth > policy.max_expression_depth:
                raise IRValidationError("INPUT_LIMIT", f"{location}.expression", "expression exceeds configured depth")
            minimum = (limited_decimal_value(treatment.minimum, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"{location}.minimum") if policy else decimal_value(treatment.minimum, location=f"{location}.minimum")) if treatment.minimum is not None else None
            maximum = (limited_decimal_value(treatment.maximum, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"{location}.maximum") if policy else decimal_value(treatment.maximum, location=f"{location}.maximum")) if treatment.maximum is not None else None
            no_bound_evidence = set(profile.universe.no_minimum_or_maximum)
            if minimum is None and line.line_id not in no_bound_evidence and f"{line.line_id}:minimum" not in no_bound_evidence:
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", f"{location}.minimum", "null boundary lacks controlled no-minimum evidence")
            if maximum is None and line.line_id not in no_bound_evidence and f"{line.line_id}:maximum" not in no_bound_evidence:
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", f"{location}.maximum", "null boundary lacks controlled no-maximum evidence")
            if minimum is not None and maximum is not None and minimum > maximum:
                raise IRValidationError("FEE_RANGE_INVALID", location, "minimum exceeds maximum")
            if policy:
                _validate_rounding(treatment.rounding, policy, f"{location}.rounding")
            else:
                round_money(Decimal("0"), treatment.rounding.quantum, treatment.rounding.mode, location=f"{location}.rounding")
        elif isinstance(treatment, Included):
            owner = by_line.get(treatment.owner_line_id)
            if owner is None or not isinstance(owner.treatment, Charge) or line.economic_fee_id not in owner.treatment.covers:
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", location, "INCLUDED must point directly to its unique CHARGE owner")
        elif isinstance(treatment, (KnownZero, NotApplicable)):
            if not treatment.basis_refs:
                raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", location, "zero/not-applicable requires evidence")
            owners[line.economic_fee_id].append(line.line_id)
        elif isinstance(treatment, Unknown):
            raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", location, "unknown fee blocks calculation")
        else:
            raise IRValidationError("STRUCTURE_INVALID", location, "unsupported fee treatment")
    bad_owners = {key: value for key, value in owners.items() if len(value) != 1}
    if bad_owners:
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.lines", f"economic fee ownership must be exactly one: {bad_owners}")
    if used_parameters != set(declared_parameters):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.parameters", "declared and referenced parameter names differ")
    if policy:
        _validate_rounding(profile.total_rounding, policy, "profile.total_rounding")
    else:
        round_money(Decimal("0"), profile.total_rounding.quantum, profile.total_rounding.mode, location="profile.total_rounding")


def _eval_expression(
    expression: FeeExpression,
    *,
    gross: Decimal,
    quantity: int,
    parameters: dict[str, Decimal],
    context_values: dict[str, Decimal],
    policy: ComputationPolicy,
    location: str,
) -> Decimal:
    if isinstance(expression, Fixed):
        return _bounded(decimal_value(expression.amount, location=f"{location}.amount"), policy, f"{location}.amount")
    if isinstance(expression, Parameter):
        if expression.name not in parameters:
            raise IRValidationError("FEE_CONTEXT_MISSING", location, f"parameter {expression.name!r} is missing")
        return _bounded(parameters[expression.name], policy, location)
    if isinstance(expression, GrossRate):
        return _bounded(gross * decimal_value(expression.rate, location=f"{location}.rate"), policy, location)
    if isinstance(expression, PerShare):
        return _bounded(Decimal(quantity) * decimal_value(expression.amount_per_share, location=f"{location}.amount_per_share"), policy, location)
    if isinstance(expression, ContextAmount):
        if expression.name not in context_values:
            raise IRValidationError("FEE_CONTEXT_MISSING", location, f"context amount {expression.name!r} is missing")
        return _bounded(context_values[expression.name], policy, location)
    if isinstance(expression, Sum):
        total = Decimal("0")
        for index, term in enumerate(expression.terms):
            total += _eval_expression(term, gross=gross, quantity=quantity, parameters=parameters, context_values=context_values, policy=policy, location=f"{location}.terms[{index}]")
            _bounded(total, policy, location)
        return total
    if isinstance(expression, Scale):
        value = decimal_value(expression.factor, location=f"{location}.factor") * _eval_expression(expression.term, gross=gross, quantity=quantity, parameters=parameters, context_values=context_values, policy=policy, location=f"{location}.term")
        return _bounded(value, policy, location)
    if isinstance(expression, Round):
        value = _eval_expression(expression.term, gross=gross, quantity=quantity, parameters=parameters, context_values=context_values, policy=policy, location=f"{location}.term")
        return _bounded(round_money(value, expression.rounding.quantum, expression.rounding.mode, location=f"{location}.rounding"), policy, location)
    raise IRValidationError("STRUCTURE_INVALID", location, "unsupported fee expression")


def calculate_fee(
    profile: FeeProfile,
    context: FeeContext,
    *,
    quantity: str,
    price: str,
    parameter_values: dict[str, str],
    policy: ComputationPolicy,
    gross_rounding: Rounding,
) -> FeeBreakdown:
    validate_fee_profile(profile, policy=policy)
    q = limited_shares_value(quantity, max_digits=policy.max_decimal_digits, location="quantity")
    if quantity != context.requested_quantity:
        raise IRValidationError("SUBJECT_MISMATCH", "quantity", "fee quantity must match the immutable proposal context")
    if context.side != profile.scope.side or context.currency != profile.scope.currency:
        raise IRValidationError("SUBJECT_MISMATCH", "context.side", "fee context is outside profile side or currency scope")
    if context.subject.market not in profile.scope.markets or context.subject.security_class not in profile.scope.security_classes:
        raise IRValidationError("SUBJECT_MISMATCH", "context.subject", "fee context subject is outside profile scope")
    if context.simulated_investor_class != profile.scope.simulated_investor_class:
        raise IRValidationError("SUBJECT_MISMATCH", "context.simulated_investor_class", "investor class is outside profile scope")
    target_date = _parse_date(context.subject.target_trade_date, "context.subject.target_trade_date")
    if target_date < _parse_date(profile.effective_from, "profile.effective_from") or (
        profile.effective_until_exclusive is not None
        and target_date >= _parse_date(profile.effective_until_exclusive, "profile.effective_until_exclusive")
    ):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.effective", "profile is not effective for the target date")
    if context.completeness != "COMPLETE":
        raise IRValidationError("FEE_CONTEXT_MISSING", "context.completeness", "fee context is incomplete or conflicting")
    if profile.universe.obligation_requirement != "NONE_CERTIFIED" or context.obligation_refs or context.required_claims or context.allocation_plan_ref is not None:
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "context.obligations", "obligation/allocation calculation is outside the executable subset")
    context_cash = limited_decimal_value(context.cash, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="context.cash")
    limited_shares_value(context.sellable_shares, max_digits=policy.max_decimal_digits, location="context.sellable_shares", positive=False)
    p = limited_decimal_value(price, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="price", positive=True)
    context_values: dict[str, Decimal] = {}
    for index, (name, raw) in enumerate(context.money_values):
        if name in context_values:
            raise IRValidationError("DUPLICATE_VALUE", f"context.money_values[{index}]", "duplicate money name")
        context_values[name] = limited_decimal_value(raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"context.money_values[{index}].amount")
    expected_names = {parameter.name for parameter in profile.parameters}
    if set(parameter_values) != expected_names:
        raise IRValidationError("FEE_CONTEXT_MISSING", "parameter_values", "parameter assignment must be complete and exact")
    numeric_parameters: dict[str, Decimal] = {}
    for parameter in profile.parameters:
        raw = parameter_values[parameter.name]
        value = limited_decimal_value(raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location=f"parameter_values.{parameter.name}")
        allowed = {decimal_value(item, location=f"profile.parameters.{parameter.name}") for item in parameter.values}
        if value not in allowed:
            raise IRValidationError("FEE_CONTEXT_MISSING", f"parameter_values.{parameter.name}", "value is outside the declared finite domain")
        numeric_parameters[parameter.name] = value
    with localcontext() as arithmetic:
        # Make supported expression evaluation independent of the caller's
        # ambient Decimal context. The depth bound caps the maximum chain of
        # exact multiplications before we apply the configured output limits.
        arithmetic.prec = max(28, policy.max_decimal_digits * (policy.max_expression_depth + 3) + 12)
        arithmetic.traps[Inexact] = True
        arithmetic.traps[Rounded] = True
        try:
            gross_unrounded = _bounded(Decimal(q) * p, policy, "gross.unrounded")
            _validate_rounding(gross_rounding, policy, "gross_rounding")
            gross = _bounded(round_money(gross_unrounded, gross_rounding.quantum, gross_rounding.mode, location="gross_rounding"), policy, "gross")
            roots: list[tuple[str, Decimal]] = []
            for index, line in enumerate(profile.lines):
                if not isinstance(line.treatment, Charge):
                    continue
                treatment = line.treatment
                amount = _eval_expression(treatment.expression, gross=gross, quantity=q, parameters=numeric_parameters, context_values=context_values, policy=policy, location=f"profile.lines[{index}].expression")
                if amount < 0:
                    raise IRValidationError("DECIMAL_INVALID", f"profile.lines[{index}]", "negative fees are unsupported")
                if treatment.minimum is not None:
                    amount = max(amount, decimal_value(treatment.minimum, location=f"profile.lines[{index}].minimum"))
                if treatment.maximum is not None:
                    amount = min(amount, decimal_value(treatment.maximum, location=f"profile.lines[{index}].maximum"))
                amount = _bounded(round_money(amount, treatment.rounding.quantum, treatment.rounding.mode, location=f"profile.lines[{index}].rounding"), policy, f"profile.lines[{index}].result")
                roots.append((line.line_id, amount))
            total_unrounded = Decimal("0")
            for _, value in roots:
                total_unrounded += value
                _bounded(total_unrounded, policy, "fee.total_unrounded")
            total = _bounded(round_money(total_unrounded, profile.total_rounding.quantum, profile.total_rounding.mode, location="profile.total_rounding"), policy, "fee.total")
            return FeeBreakdown(total=total, line_amounts=tuple(roots))
        except DecimalException as exc:
            raise IRValidationError("COMPUTATION_LIMIT", "fee", "exact intermediate arithmetic exceeded the configured computation precision") from exc


def calculate_fee_for_gross(
    profile: FeeProfile,
    context: FeeContext,
    *,
    quantity: str,
    gross: str,
    parameter_values: dict[str, str],
    policy: ComputationPolicy,
) -> FeeBreakdown:
    """Calculate an order's cumulative fees from its exact cumulative gross.

    Partial fills can have different prices, so multiplying cumulative shares
    by an averaged or rounded price can change line-level cent rounding.  This
    path accepts the ledger's already-summed gross directly and evaluates the
    same validated fee profile and expression tree as :func:`calculate_fee`.
    """
    validate_fee_profile(profile, policy=policy)
    q = limited_shares_value(
        quantity, max_digits=policy.max_decimal_digits, location="quantity",
        positive=False,
    )
    if quantity != context.requested_quantity:
        raise IRValidationError(
            "SUBJECT_MISMATCH", "quantity",
            "fee quantity must match the immutable proposal context",
        )
    if context.side != profile.scope.side or context.currency != profile.scope.currency:
        raise IRValidationError("SUBJECT_MISMATCH", "context.side", "fee context is outside profile side or currency scope")
    if context.subject.market not in profile.scope.markets or context.subject.security_class not in profile.scope.security_classes:
        raise IRValidationError("SUBJECT_MISMATCH", "context.subject", "fee context subject is outside profile scope")
    if context.simulated_investor_class != profile.scope.simulated_investor_class:
        raise IRValidationError("SUBJECT_MISMATCH", "context.simulated_investor_class", "investor class is outside profile scope")
    target_date = _parse_date(context.subject.target_trade_date, "context.subject.target_trade_date")
    if target_date < _parse_date(profile.effective_from, "profile.effective_from") or (
        profile.effective_until_exclusive is not None
        and target_date >= _parse_date(profile.effective_until_exclusive, "profile.effective_until_exclusive")
    ):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.effective", "profile is not effective for the target date")
    if context.completeness != "COMPLETE":
        raise IRValidationError("FEE_CONTEXT_MISSING", "context.completeness", "fee context is incomplete or conflicting")
    if profile.universe.obligation_requirement != "NONE_CERTIFIED" or context.obligation_refs or context.required_claims or context.allocation_plan_ref is not None:
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "context.obligations", "obligation/allocation calculation is outside the executable subset")
    limited_decimal_value(context.cash, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="context.cash")
    limited_shares_value(context.sellable_shares, max_digits=policy.max_decimal_digits, location="context.sellable_shares", positive=False)
    cumulative_gross = limited_decimal_value(
        gross, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale,
        location="gross", positive=q > 0,
    )
    round_money(cumulative_gross, "0.01", "EXACT", location="gross")
    if q == 0 and cumulative_gross != 0:
        raise IRValidationError("SUBJECT_MISMATCH", "gross", "zero quantity requires zero cumulative gross")
    context_values: dict[str, Decimal] = {}
    for index, (name, raw) in enumerate(context.money_values):
        if name in context_values:
            raise IRValidationError("DUPLICATE_VALUE", f"context.money_values[{index}]", "duplicate context amount")
        context_values[name] = limited_decimal_value(
            raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale,
            location=f"context.money_values[{index}].amount",
        )
    expected_names = {parameter.name for parameter in profile.parameters}
    if set(parameter_values) != expected_names:
        raise IRValidationError("FEE_CONTEXT_MISSING", "parameter_values", "parameter assignment must be complete and exact")
    numeric_parameters: dict[str, Decimal] = {}
    for parameter in profile.parameters:
        raw = parameter_values[parameter.name]
        value = limited_decimal_value(
            raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale,
            location=f"parameter_values.{parameter.name}",
        )
        allowed = {
            decimal_value(item, location=f"profile.parameters.{parameter.name}")
            for item in parameter.values
        }
        if value not in allowed:
            raise IRValidationError("FEE_CONTEXT_MISSING", f"parameter_values.{parameter.name}", "value is outside the declared finite domain")
        numeric_parameters[parameter.name] = value

    if q == 0:
        return FeeBreakdown(
            total=Decimal("0"),
            line_amounts=tuple(
                (line.line_id, Decimal("0"))
                for line in profile.lines if isinstance(line.treatment, Charge)
            ),
        )

    with localcontext() as arithmetic:
        arithmetic.prec = max(28, policy.max_decimal_digits * (policy.max_expression_depth + 3) + 12)
        arithmetic.traps[Inexact] = True
        arithmetic.traps[Rounded] = True
        try:
            roots: list[tuple[str, Decimal]] = []
            for index, line in enumerate(profile.lines):
                if not isinstance(line.treatment, Charge):
                    continue
                treatment = line.treatment
                amount = _eval_expression(
                    treatment.expression, gross=cumulative_gross, quantity=q,
                    parameters=numeric_parameters, context_values=context_values,
                    policy=policy, location=f"profile.lines[{index}].expression",
                )
                if amount < 0:
                    raise IRValidationError("DECIMAL_INVALID", f"profile.lines[{index}]", "negative fees are unsupported")
                if treatment.minimum is not None:
                    amount = max(amount, decimal_value(treatment.minimum, location=f"profile.lines[{index}].minimum"))
                if treatment.maximum is not None:
                    amount = min(amount, decimal_value(treatment.maximum, location=f"profile.lines[{index}].maximum"))
                amount = _bounded(
                    round_money(amount, treatment.rounding.quantum, treatment.rounding.mode,
                                location=f"profile.lines[{index}].rounding"),
                    policy, f"profile.lines[{index}].result",
                )
                roots.append((line.line_id, amount))
            total_unrounded = Decimal("0")
            for _, value in roots:
                total_unrounded += value
                _bounded(total_unrounded, policy, "fee.total_unrounded")
            total = _bounded(
                round_money(total_unrounded, profile.total_rounding.quantum,
                            profile.total_rounding.mode, location="profile.total_rounding"),
                policy, "fee.total",
            )
            return FeeBreakdown(total=total, line_amounts=tuple(roots))
        except DecimalException as exc:
            raise IRValidationError("COMPUTATION_LIMIT", "fee", "exact intermediate arithmetic exceeded the configured computation precision") from exc


def _expression_fee_envelope(
    expression: FeeExpression,
    *,
    parameters: dict[str, Decimal],
    context_values: dict[str, Decimal],
    policy: ComputationPolicy,
    location: str,
) -> tuple[Decimal, Decimal, Decimal, Decimal]:
    """Return the coefficient for the currently certified GrossRate lines.

    The partial-fill reserve proof intentionally supports only the published
    ``Charge(GrossRate)`` profile composition. Parameters, context amounts,
    per-share terms, nested operators, negative terms, and unknown sources
    need a separately reviewed proof before they can use this path.
    """
    if isinstance(expression, GrossRate):
        rate = limited_decimal_value(
            expression.rate, max_digits=policy.max_decimal_digits,
            max_scale=policy.max_scale, location=location,
        )
        if rate <= 0:
            raise IRValidationError("FEE_BOUND_UNPROVEN", location, "gross rate must be positive")
        return Decimal("0"), rate, Decimal("0"), Decimal("0")
    raise IRValidationError("FEE_BOUND_UNPROVEN", location, "fee expression is outside the supported envelope")


def _fee_upper_bound_from_profile(
    profile: FeeProfile,
    *,
    quantity: int,
    gross: Decimal,
    context_values: dict[str, Decimal],
    parameters: dict[str, Decimal],
    policy: ComputationPolicy,
) -> Decimal:
    total = Decimal("0")
    if profile.parameters or context_values:
        raise IRValidationError("FEE_BOUND_UNPROVEN", "profile", "parameters and context amounts are unsupported")
    for index, line in enumerate(profile.lines):
        if not isinstance(line.treatment, Charge):
            raise IRValidationError("FEE_BOUND_UNPROVEN", f"profile.lines[{index}]", "only direct Charge lines are supported")
        treatment = line.treatment
        if treatment.maximum is not None:
            raise IRValidationError("FEE_BOUND_UNPROVEN", f"profile.lines[{index}].maximum", "fee maximum is unsupported")
        _fixed, rate, _per_share, _slack = _expression_fee_envelope(
            treatment.expression, parameters=parameters,
            context_values=context_values, policy=policy,
            location=f"profile.lines[{index}].expression",
        )
        with localcontext() as arithmetic:
            arithmetic.prec = max(28, policy.max_decimal_digits * (policy.max_expression_depth + 3) + 12)
            expression_upper = rate * gross
            minimum = (
                limited_decimal_value(
                    treatment.minimum, max_digits=policy.max_decimal_digits,
                    max_scale=policy.max_scale, location=f"profile.lines[{index}].minimum",
                )
                if treatment.minimum is not None else Decimal("0")
            )
            line_upper = max(minimum, expression_upper)
            line_quantum = limited_decimal_value(
                treatment.rounding.quantum, max_digits=policy.max_decimal_digits,
                max_scale=policy.max_scale, location=f"profile.lines[{index}].rounding.quantum",
                positive=True,
            )
            total += line_upper + line_quantum
            _bounded(total, policy, "fee.shortfall.line_total")
    total_quantum = limited_decimal_value(
        profile.total_rounding.quantum, max_digits=policy.max_decimal_digits,
        max_scale=policy.max_scale, location="profile.total_rounding.quantum",
        positive=True,
    )
    return _bounded(total + total_quantum, policy, "fee.shortfall.total")


def bound_partial_sell_fee_shortfall(
    profile: FeeProfile,
    context: FeeContext,
    *,
    maximum_quantity: int,
    sell_price_lower: str,
    sell_price_upper: str,
    parameter_values: dict[str, str],
    policy: ComputationPolicy,
) -> FeeShortfallBound:
    """Bound cash needed to cover fees at every cumulative partial SELL prefix.

    Each currently certified fee root is a direct ``Charge(GrossRate)``.
    Its upper envelope is ``max(minimum, rate*gross)`` plus its declared line
    rounding quantum, with the profile total-rounding quantum added once.
    For ``EXACT`` rounding, a representable value stays exact and an
    unrepresentable value fails the ordinary fee calculation; adding one
    quantum remains conservative for all rounding modes. Parameters,
    ContextAmount, maxima, and unsupported expressions fail closed. The
    resulting fee-minus-gross upper envelope is convex over
    ``1 <= quantity <= maximum_quantity`` and
    ``quantity*lower <= gross <= quantity*upper``.  Its maximum over that
    polygon is attained at one of the four quantity/price vertices checked
    below. A negative or unknown fee source fails closed. The zero-fill prefix
    has zero shortfall.
    """
    validate_fee_profile(profile, policy=policy)
    if type(maximum_quantity) is not int or maximum_quantity <= 0:
        raise IRValidationError("INPUT_LIMIT", "maximum_quantity", "positive exact share count required")
    maximum_quantity = limited_shares_value(
        str(maximum_quantity), max_digits=policy.max_decimal_digits,
        location="maximum_quantity",
    )
    if context.side != profile.scope.side or context.side != "SELL":
        raise IRValidationError("SUBJECT_MISMATCH", "context.side", "shortfall envelope is only defined for SELL")
    context_values: dict[str, Decimal] = {}
    for index, (name, raw) in enumerate(context.money_values):
        if name in context_values:
            raise IRValidationError("DUPLICATE_VALUE", f"context.money_values[{index}]", "duplicate context amount")
        context_values[name] = limited_decimal_value(
            raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale,
            location=f"context.money_values[{index}].amount",
        )
    expected_names = {parameter.name for parameter in profile.parameters}
    if set(parameter_values) != expected_names:
        raise IRValidationError("FEE_CONTEXT_MISSING", "parameter_values", "parameter assignment must be complete and exact")
    numeric_parameters: dict[str, Decimal] = {}
    for parameter in profile.parameters:
        raw = parameter_values[parameter.name]
        value = limited_decimal_value(
            raw, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale,
            location=f"parameter_values.{parameter.name}",
        )
        allowed = {
            decimal_value(item, location=f"profile.parameters.{parameter.name}")
            for item in parameter.values
        }
        if value not in allowed:
            raise IRValidationError("FEE_CONTEXT_MISSING", f"parameter_values.{parameter.name}", "parameter assignment is outside the finite domain")
        numeric_parameters[parameter.name] = max(
            decimal_value(item, location=f"profile.parameters.{parameter.name}")
            for item in parameter.values
        )
    lower = limited_decimal_value(
        sell_price_lower, max_digits=policy.max_decimal_digits,
        max_scale=policy.max_scale, location="sell_price_lower", positive=True,
    )
    upper = limited_decimal_value(
        sell_price_upper, max_digits=policy.max_decimal_digits,
        max_scale=policy.max_scale, location="sell_price_upper", positive=True,
    )
    if lower > upper:
        raise IRValidationError("INPUT_LIMIT", "sell_price_lower", "lower price exceeds upper price")
    round_money(lower, "0.01", "EXACT", location="sell_price_lower")
    round_money(upper, "0.01", "EXACT", location="sell_price_upper")
    if context.currency != profile.scope.currency:
        raise IRValidationError("SUBJECT_MISMATCH", "context.currency", "fee context is outside profile currency scope")
    if context.subject.market not in profile.scope.markets or context.subject.security_class not in profile.scope.security_classes:
        raise IRValidationError("SUBJECT_MISMATCH", "context.subject", "fee context subject is outside profile scope")
    if context.simulated_investor_class != profile.scope.simulated_investor_class:
        raise IRValidationError("SUBJECT_MISMATCH", "context.simulated_investor_class", "investor class is outside profile scope")
    if context.requested_quantity != str(maximum_quantity):
        raise IRValidationError("SUBJECT_MISMATCH", "quantity", "fee context must bind the order's maximum share count")
    target_date = _parse_date(context.subject.target_trade_date, "context.subject.target_trade_date")
    if target_date < _parse_date(profile.effective_from, "profile.effective_from") or (
        profile.effective_until_exclusive is not None
        and target_date >= _parse_date(profile.effective_until_exclusive, "profile.effective_until_exclusive")
    ):
        raise IRValidationError("FEE_COMPOSITION_INCOMPLETE", "profile.effective", "profile is not effective for the target date")
    if context.completeness != "COMPLETE":
        raise IRValidationError("FEE_CONTEXT_MISSING", "context.completeness", "fee context is incomplete or conflicting")
    if profile.universe.obligation_requirement != "NONE_CERTIFIED" or context.obligation_refs or context.required_claims or context.allocation_plan_ref is not None:
        raise IRValidationError("FEE_CONTEXT_UNSUPPORTED", "context.obligations", "obligation/allocation calculation is outside the executable subset")
    limited_decimal_value(context.cash, max_digits=policy.max_decimal_digits, max_scale=policy.max_scale, location="context.cash")
    limited_shares_value(context.sellable_shares, max_digits=policy.max_decimal_digits, location="context.sellable_shares", positive=False)

    witnesses: list[FeeShortfallWitness] = []
    worst = Decimal("0")
    for quantity in sorted({1, maximum_quantity}):
        for price in (lower, upper):
            with localcontext() as arithmetic:
                arithmetic.prec = max(28, policy.max_decimal_digits * (policy.max_expression_depth + 3) + 12)
                gross = _bounded(Decimal(quantity) * price, policy, "fee.shortfall.gross")
                fee_upper = _fee_upper_bound_from_profile(
                    profile, quantity=quantity, gross=gross,
                    context_values=context_values, parameters=numeric_parameters,
                    policy=policy,
                )
                shortfall = max(Decimal("0"), fee_upper - gross)
            witnesses.append(FeeShortfallWitness(quantity, gross, fee_upper, shortfall))
            worst = max(worst, shortfall)
    cash_required = round_money(worst, "0.01", "CEILING", location="fee.shortfall.cash_required")
    profile_payload = json.dumps(
        asdict(profile), ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    )
    return FeeShortfallBound(
        proof_policy_id="PARTIAL_SELL_FEE_SHORTFALL_ENVELOPE@1",
        cash_required=cash_required, profile_ref=profile.profile_ref,
        profile_digest=hashlib.sha256(profile_payload.encode("utf-8")).hexdigest(),
        maximum_quantity=maximum_quantity, sell_price_lower=lower,
        sell_price_upper=upper, witnesses=tuple(witnesses),
    )
