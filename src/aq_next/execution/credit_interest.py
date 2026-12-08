"""Pure deterministic interest arithmetic for PAPER_CREDIT work.

Policy terms can be derived from the account's revalidated policy binding,
but this module neither authorizes a credit business nor writes a ledger. One
accumulator represents a constant-base, constant-rate contract segment. A
future transaction must settle the old segment before changing its base.
"""
from __future__ import annotations

from dataclasses import dataclass
from decimal import (
    Context, Decimal, DivisionByZero, InvalidOperation, Overflow,
    ROUND_HALF_EVEN, localcontext,
)
import re


_DECIMAL = re.compile(r"(?:0|[1-9][0-9]*)(?:\.([0-9]+))?\Z")
_MAX_DECIMAL_DIGITS = 24
_MAX_DECIMAL_SCALE = 10
_MAX_DAYS = 10**15
_POLICY_DIGEST = re.compile(r"[0-9a-f]{64}\Z")
_ACCRUAL_SCHEMA = "AQN-PAPER-CREDIT-INTEREST-ACCRUAL/1"
_ROUNDING_MODES = frozenset({"CEILING", "FLOOR", "HALF_EVEN", "HALF_UP"})
_BASES = {
    "FINANCE": "OUTSTANDING_PRINCIPAL",
    "SHORT_LOAN": "BOUND_OPEN_VALUE",
}
_ARITHMETIC = Context(
    prec=96, rounding=ROUND_HALF_EVEN, Emin=-999999, Emax=999999,
    capitals=1, clamp=0, flags=[], traps=[InvalidOperation, DivisionByZero, Overflow],
)


class CreditInterestError(ValueError):
    """Fail-closed validation or arithmetic error with a stable code."""

    def __init__(self, code: str, field: str | None = None) -> None:
        self.code = code
        self.field = field
        super().__init__(code if field is None else f"{code}: {field}")


def _decimal(value: object, field: str, *, positive: bool = False) -> Decimal:
    if type(value) is not str:
        raise CreditInterestError("CREDIT_INTEREST_DECIMAL_INVALID", field)
    match = _DECIMAL.fullmatch(value)
    if match is None:
        raise CreditInterestError("CREDIT_INTEREST_DECIMAL_INVALID", field)
    fraction = match.group(1) or ""
    digits = len(value.replace(".", ""))
    if digits > _MAX_DECIMAL_DIGITS or len(fraction) > _MAX_DECIMAL_SCALE:
        raise CreditInterestError("CREDIT_INTEREST_DECIMAL_INVALID", field)
    try:
        result = Decimal(value)
    except InvalidOperation:
        raise CreditInterestError("CREDIT_INTEREST_DECIMAL_INVALID", field) from None
    if positive and result <= 0:
        code = ("CREDIT_INTEREST_RATE_INVALID" if field == "annual_rate"
                else "CREDIT_INTEREST_QUANTUM_INVALID")
        raise CreditInterestError(code, field)
    return result


def _days(value: object, field: str, *, positive: bool = False) -> int:
    if type(value) is not int or value < (1 if positive else 0) or value > _MAX_DAYS:
        raise CreditInterestError("CREDIT_INTEREST_DAYS_INVALID", field)
    return value


def _policy_digest(value: object, field: str) -> str:
    if type(value) is not str or _POLICY_DIGEST.fullmatch(value) is None:
        raise CreditInterestError("CREDIT_INTEREST_POLICY_BINDING_INVALID", field)
    return value


def _check_policy_binding(terms: CreditInterestTerms, expected: object) -> None:
    if terms.policy_digest is None:
        if expected is not None:
            raise CreditInterestError(
                "CREDIT_INTEREST_POLICY_BINDING_MISMATCH", "policy_digest"
            )
        return
    if expected is None:
        raise CreditInterestError(
            "CREDIT_INTEREST_POLICY_BINDING_REQUIRED", "expected_policy_digest"
        )
    if _policy_digest(expected, "expected_policy_digest") != terms.policy_digest:
        raise CreditInterestError(
            "CREDIT_INTEREST_POLICY_BINDING_MISMATCH", "policy_digest"
        )


def _parts(value: str) -> tuple[int, int]:
    whole, dot, fraction = value.partition(".")
    return int(whole + fraction), len(fraction) if dot else 0


@dataclass(frozen=True)
class CreditInterestTerms:
    """Immutable policy-bound inputs for one constant-base accrual segment."""

    business_type: str
    charge_base: str
    annual_rate: str
    day_count_basis: str
    charge_basis: str
    minimum_charge_days: int
    rounding_quantum: str
    rounding_mode: str
    policy_digest: str | None = None

    def __post_init__(self) -> None:
        if type(self.business_type) is not str or self.business_type not in _BASES:
            raise CreditInterestError("CREDIT_INTEREST_BUSINESS_INVALID", "business_type")
        _decimal(self.charge_base, "charge_base")
        _decimal(self.annual_rate, "annual_rate", positive=True)
        if self.day_count_basis != "ACTUAL_365_NATURAL_DAYS":
            raise CreditInterestError(
                "CREDIT_INTEREST_DAY_COUNT_UNSUPPORTED", "day_count_basis"
            )
        if self.charge_basis != _BASES[self.business_type]:
            raise CreditInterestError(
                "CREDIT_INTEREST_CHARGE_BASIS_MISMATCH", "charge_basis"
            )
        _days(self.minimum_charge_days, "minimum_charge_days", positive=True)
        _decimal(self.rounding_quantum, "rounding_quantum", positive=True)
        if (type(self.rounding_mode) is not str
                or self.rounding_mode not in {*_ROUNDING_MODES, "EXACT"}):
            raise CreditInterestError(
                "CREDIT_INTEREST_ROUNDING_UNSUPPORTED", "rounding_mode"
            )
        if self.policy_digest is not None:
            _policy_digest(self.policy_digest, "policy_digest")


@dataclass(frozen=True)
class CreditInterestAccrual:
    """Cumulative target and delta for one immutable terms segment."""

    terms: CreditInterestTerms
    actual_days: int
    charge_days: int
    unrounded_amount: str
    charged_before: str
    charged_amount: str
    incremental_amount: str
    closed: bool


def _validated_terms(terms: object) -> CreditInterestTerms:
    if type(terms) is not CreditInterestTerms:
        raise CreditInterestError("CREDIT_INTEREST_TERMS_INVALID")
    try:
        validated = CreditInterestTerms(
            business_type=terms.business_type, charge_base=terms.charge_base,
            annual_rate=terms.annual_rate, day_count_basis=terms.day_count_basis,
            charge_basis=terms.charge_basis,
            minimum_charge_days=terms.minimum_charge_days,
            rounding_quantum=terms.rounding_quantum, rounding_mode=terms.rounding_mode,
            policy_digest=terms.policy_digest,
        )
    except (AttributeError, CreditInterestError) as exc:
        raise CreditInterestError("CREDIT_INTEREST_TERMS_INVALID") from exc
    return validated


def credit_interest_terms_from_policy(
    policy: object, business_type: str, charge_base: str, *,
    expected_policy_digest: str,
) -> CreditInterestTerms:
    """Derive a fixed interest segment from a revalidated credit policy.

    The caller supplies the current debt base and the digest already bound to
    the account. Rate, day count, basis, minimum days and rounding come from
    the revalidated policy, which must match that persisted digest.
    """
    from aq_next.execution.credit_contract import (
        CreditContractError, _validated_policy_snapshot,
    )

    if type(business_type) is not str or business_type not in _BASES:
        raise CreditInterestError("CREDIT_INTEREST_BUSINESS_INVALID", "business_type")
    if (type(expected_policy_digest) is not str
            or _POLICY_DIGEST.fullmatch(expected_policy_digest) is None):
        raise CreditInterestError(
            "CREDIT_INTEREST_POLICY_BINDING_INVALID", "expected_policy_digest"
        )
    try:
        validated_policy = _validated_policy_snapshot(policy)
    except CreditContractError:
        raise CreditInterestError("CREDIT_INTEREST_POLICY_INVALID", "policy") from None
    policy_digest = validated_policy.digest
    if policy_digest != expected_policy_digest:
        raise CreditInterestError("CREDIT_INTEREST_POLICY_BINDING_MISMATCH", "policy_digest")
    fee_policy = validated_policy.fee_policy
    if business_type == "FINANCE":
        annual_rate = validated_policy.financing_annual_rate
        charge_basis = fee_policy.financing_charge_basis
    else:
        annual_rate = validated_policy.stock_loan_annual_rate
        charge_basis = fee_policy.stock_loan_charge_basis
    return CreditInterestTerms(
        business_type=business_type,
        charge_base=charge_base,
        annual_rate=annual_rate,
        day_count_basis=fee_policy.day_count_basis,
        charge_basis=charge_basis,
        minimum_charge_days=fee_policy.minimum_charge_days,
        rounding_quantum=fee_policy.rounding_quantum,
        rounding_mode=fee_policy.rounding_mode,
        policy_digest=policy_digest,
    )


def _format_grid(value: Decimal, quantum: Decimal) -> str:
    exponent_unit = Decimal(1).scaleb(quantum.as_tuple().exponent)
    return format(value.quantize(exponent_unit), "f")


def _is_quantum_multiple(value: Decimal, quantum: Decimal) -> bool:
    value_numerator, value_denominator = value.as_integer_ratio()
    quantum_numerator, quantum_denominator = quantum.as_integer_ratio()
    numerator = value_numerator * quantum_denominator
    denominator = value_denominator * quantum_numerator
    return numerator % denominator == 0


def _target(terms: CreditInterestTerms, actual_days: int, closing: bool) -> tuple[int, str, str]:
    charge_days = max(actual_days, terms.minimum_charge_days) if closing else actual_days
    with localcontext(_ARITHMETIC):
        try:
            base = Decimal(terms.charge_base)
            rate = Decimal(terms.annual_rate)
            quantum = Decimal(terms.rounding_quantum)
            raw = base * rate * Decimal(charge_days) / Decimal(365)
            base_coefficient, base_scale = _parts(terms.charge_base)
            rate_coefficient, rate_scale = _parts(terms.annual_rate)
            quantum_coefficient, quantum_scale = _parts(terms.rounding_quantum)
            numerator = (
                base_coefficient * rate_coefficient * charge_days * 10**quantum_scale
            )
            denominator = (
                10 ** (base_scale + rate_scale) * 365 * quantum_coefficient
            )
            integral, remainder = divmod(numerator, denominator)
            if terms.rounding_mode == "EXACT":
                if remainder:
                    raise CreditInterestError("CREDIT_INTEREST_QUANTUM_INEXACT")
            elif terms.rounding_mode == "CEILING":
                integral += int(bool(remainder))
            elif terms.rounding_mode in {"HALF_EVEN", "HALF_UP"}:
                doubled = remainder * 2
                if doubled > denominator or (
                    doubled == denominator
                    and (terms.rounding_mode == "HALF_UP" or integral % 2 == 1)
                ):
                    integral += 1
            charged = Decimal(integral) * quantum
        except CreditInterestError:
            raise
        except (InvalidOperation, DivisionByZero, Overflow) as exc:
            raise CreditInterestError("CREDIT_INTEREST_ARITHMETIC_INVALID") from exc
        return charge_days, format(raw, "f"), _format_grid(charged, quantum)


def _validate_prior(prior: object) -> CreditInterestAccrual:
    if type(prior) is not CreditInterestAccrual or type(prior.terms) is not CreditInterestTerms:
        raise CreditInterestError("CREDIT_INTEREST_PRIOR_INVALID")
    try:
        terms = _validated_terms(prior.terms)
        _days(prior.actual_days, "actual_days")
        if type(prior.closed) is not bool:
            raise CreditInterestError("CREDIT_INTEREST_PRIOR_INVALID")
        charge_days, raw, charged = _target(terms, prior.actual_days, prior.closed)
        quantum = _decimal(terms.rounding_quantum, "rounding_quantum", positive=True)
        charged_before = _decimal(prior.charged_before, "charged_before")
        incremental = _decimal(prior.incremental_amount, "incremental_amount")
        with localcontext(_ARITHMETIC):
            canonical_before = _format_grid(charged_before, quantum)
            canonical_incremental = _format_grid(incremental, quantum)
            if (prior.terms != terms or prior.charge_days != charge_days
                    or prior.unrounded_amount != raw or prior.charged_amount != charged
                    or prior.charged_before != canonical_before
                    or prior.incremental_amount != canonical_incremental
                    or not _is_quantum_multiple(charged_before, quantum)
                    or not _is_quantum_multiple(incremental, quantum)
                    or charged_before + incremental != Decimal(charged)):
                raise CreditInterestError("CREDIT_INTEREST_PRIOR_INVALID")
    except CreditInterestError as exc:
        if exc.code == "CREDIT_INTEREST_PRIOR_INVALID":
            raise
        raise CreditInterestError("CREDIT_INTEREST_PRIOR_INVALID") from exc
    return prior


def begin_credit_interest(
    terms: CreditInterestTerms, *, expected_policy_digest: str | None = None
) -> CreditInterestAccrual:
    """Start a zero-day accumulator without applying minimum charge days."""
    terms = _validated_terms(terms)
    _check_policy_binding(terms, expected_policy_digest)
    charge_days, raw, charged = _target(terms, 0, False)
    return CreditInterestAccrual(
        terms=terms, actual_days=0, charge_days=charge_days,
        unrounded_amount=raw, charged_before=charged, charged_amount=charged,
        incremental_amount=charged, closed=False,
    )


def accrue_credit_interest(
    prior: CreditInterestAccrual, period_days: int, *, closing: bool = False,
    expected_policy_digest: str | None = None,
) -> CreditInterestAccrual:
    """Return a cumulative target and delta without independently rounding slices.

    Repeating the same cursor with ``period_days=0`` yields a zero delta.  A
    changed base or rate requires a new accumulator after the caller settles
    this segment; this pure function does not implement debt mutation.
    """
    prior = _validate_prior(prior)
    _check_policy_binding(prior.terms, expected_policy_digest)
    if prior.closed:
        raise CreditInterestError("CREDIT_INTEREST_ALREADY_CLOSED")
    days = _days(period_days, "period_days")
    if type(closing) is not bool:
        raise CreditInterestError("CREDIT_INTEREST_CLOSING_INVALID")
    actual_days = prior.actual_days + days
    if actual_days > _MAX_DAYS:
        raise CreditInterestError("CREDIT_INTEREST_DAYS_INVALID", "actual_days")
    charge_days, raw, charged = _target(prior.terms, actual_days, closing)
    quantum = Decimal(prior.terms.rounding_quantum)
    with localcontext(_ARITHMETIC):
        delta = Decimal(charged) - Decimal(prior.charged_amount)
        if delta < 0:
            raise CreditInterestError("CREDIT_INTEREST_PRIOR_INVALID")
        delta_text = _format_grid(delta, quantum)
    return CreditInterestAccrual(
        terms=prior.terms, actual_days=actual_days, charge_days=charge_days,
        unrounded_amount=raw, charged_before=prior.charged_amount,
        charged_amount=charged, incremental_amount=delta_text, closed=closing,
    )


def credit_interest_accrual_to_record(
    accrual: CreditInterestAccrual, *, expected_policy_digest: str,
) -> dict[str, object]:
    """Serialize a bound accumulator for an enclosing append-only ledger."""
    accrual = _validate_prior(accrual)
    _check_policy_binding(accrual.terms, expected_policy_digest)
    terms = accrual.terms
    return {
        "schema": _ACCRUAL_SCHEMA,
        "terms": {
            "business_type": terms.business_type,
            "charge_base": terms.charge_base,
            "annual_rate": terms.annual_rate,
            "day_count_basis": terms.day_count_basis,
            "charge_basis": terms.charge_basis,
            "minimum_charge_days": terms.minimum_charge_days,
            "rounding_quantum": terms.rounding_quantum,
            "rounding_mode": terms.rounding_mode,
            "policy_digest": terms.policy_digest,
        },
        "actual_days": accrual.actual_days,
        "charge_days": accrual.charge_days,
        "unrounded_amount": accrual.unrounded_amount,
        "charged_before": accrual.charged_before,
        "charged_amount": accrual.charged_amount,
        "incremental_amount": accrual.incremental_amount,
        "closed": accrual.closed,
    }


def credit_interest_accrual_from_record(
    record: object, policy: object, business_type: str, charge_base: str, *,
    expected_policy_digest: str,
) -> CreditInterestAccrual:
    """Rebuild a persisted accumulator from account-authoritative inputs.

    Persisted terms and amounts are assertions only. The policy, bound digest,
    business type and debt base supplied by the caller reconstruct the terms;
    all remaining arithmetic is independently recomputed before returning.
    """
    required = {
        "schema", "terms", "actual_days", "charge_days", "unrounded_amount",
        "charged_before", "charged_amount", "incremental_amount", "closed",
    }
    if (type(record) is not dict or any(type(key) is not str for key in record)
            or set(record) != required or type(record.get("schema")) is not str
            or record["schema"] != _ACCRUAL_SCHEMA):
        raise CreditInterestError("CREDIT_INTEREST_RECORD_INVALID")
    terms = credit_interest_terms_from_policy(
        policy, business_type, charge_base,
        expected_policy_digest=expected_policy_digest,
    )
    persisted_terms = record.get("terms")
    expected_terms = {
        "business_type": terms.business_type,
        "charge_base": terms.charge_base,
        "annual_rate": terms.annual_rate,
        "day_count_basis": terms.day_count_basis,
        "charge_basis": terms.charge_basis,
        "minimum_charge_days": terms.minimum_charge_days,
        "rounding_quantum": terms.rounding_quantum,
        "rounding_mode": terms.rounding_mode,
        "policy_digest": terms.policy_digest,
    }
    if (type(persisted_terms) is not dict
            or any(type(key) is not str for key in persisted_terms)
            or set(persisted_terms) != set(expected_terms)
            or any(type(persisted_terms[key]) is not type(value)
                   or persisted_terms[key] != value
                   for key, value in expected_terms.items())):
        raise CreditInterestError("CREDIT_INTEREST_RECORD_INVALID", "terms")
    for field in (
        "actual_days", "charge_days", "unrounded_amount", "charged_before",
        "charged_amount", "incremental_amount", "closed",
    ):
        expected_type = int if field in {"actual_days", "charge_days"} else (
            bool if field == "closed" else str
        )
        if type(record[field]) is not expected_type:
            raise CreditInterestError("CREDIT_INTEREST_RECORD_INVALID", field)
    accrual = CreditInterestAccrual(
        terms=terms,
        actual_days=record["actual_days"],
        charge_days=record["charge_days"],
        unrounded_amount=record["unrounded_amount"],
        charged_before=record["charged_before"],
        charged_amount=record["charged_amount"],
        incremental_amount=record["incremental_amount"],
        closed=record["closed"],
    )
    try:
        return _validate_prior(accrual)
    except CreditInterestError:
        raise CreditInterestError("CREDIT_INTEREST_RECORD_INVALID") from None


__all__ = [
    "CreditInterestAccrual", "CreditInterestError", "CreditInterestTerms",
    "accrue_credit_interest", "begin_credit_interest",
    "credit_interest_accrual_from_record", "credit_interest_accrual_to_record",
    "credit_interest_terms_from_policy",
]
