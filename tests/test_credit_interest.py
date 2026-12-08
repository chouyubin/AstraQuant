"""Independent Decimal proofs for the disconnected credit-interest primitive."""
from __future__ import annotations

from dataclasses import FrozenInstanceError, replace
from decimal import Decimal, Inexact, getcontext

import pytest

from aq_next.execution.credit_interest import (
    CreditInterestError, CreditInterestTerms, accrue_credit_interest,
    begin_credit_interest, credit_interest_accrual_to_record,
)


def _terms(**changes):
    values = {
        "business_type": "FINANCE",
        "charge_base": "10000.00",
        "annual_rate": "0.10",
        "day_count_basis": "ACTUAL_365_NATURAL_DAYS",
        "charge_basis": "OUTSTANDING_PRINCIPAL",
        "minimum_charge_days": 1,
        "rounding_quantum": "0.01",
        "rounding_mode": "CEILING",
    }
    values.update(changes)
    return CreditInterestTerms(**values)


def _independent_quantum(amount, quantum, rounding):
    units = (amount / quantum).to_integral_value(rounding=rounding)
    return units * quantum


def test_financing_and_short_loan_match_independent_decimal_examples():
    finance = accrue_credit_interest(begin_credit_interest(_terms()), 10)
    raw = Decimal("10000.00") * Decimal("0.10") * Decimal(10) / Decimal(365)
    assert finance.actual_days == finance.charge_days == 10
    assert Decimal(finance.charged_amount) == _independent_quantum(
        raw, Decimal("0.01"), "ROUND_CEILING"
    ) == Decimal("27.40")

    short_terms = _terms(
        business_type="SHORT_LOAN", charge_base="1234.56", annual_rate="0.101",
        charge_basis="BOUND_OPEN_VALUE", rounding_mode="HALF_UP",
    )
    short = accrue_credit_interest(begin_credit_interest(short_terms), 3)
    short_raw = Decimal("1234.56") * Decimal("0.101") * Decimal(3) / Decimal(365)
    assert Decimal(short.charged_amount) == _independent_quantum(
        short_raw, Decimal("0.01"), "ROUND_HALF_UP"
    )


def test_short_loan_rejects_financing_charge_basis():
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_CHARGE_BASIS_MISMATCH"):
        _terms(business_type="SHORT_LOAN", charge_basis="OUTSTANDING_PRINCIPAL")


def test_minimum_days_apply_only_when_explicitly_closing():
    terms = _terms(charge_base="365.00", annual_rate="0.10", minimum_charge_days=2)
    open_zero = accrue_credit_interest(begin_credit_interest(terms), 0, closing=False)
    assert (open_zero.actual_days, open_zero.charge_days, open_zero.charged_amount) == (0, 0, "0.00")
    closing = accrue_credit_interest(open_zero, 0, closing=True)
    assert (closing.actual_days, closing.charge_days) == (0, 2)
    assert closing.charged_amount == "0.20"
    assert closing.incremental_amount == "0.20"
    assert closing.closed is True
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_ALREADY_CLOSED"):
        accrue_credit_interest(closing, 1)


def test_split_period_uses_cumulative_rounding_and_never_overcharges():
    terms = _terms(charge_base="1000.00", annual_rate="0.073", rounding_mode="CEILING")
    whole = accrue_credit_interest(begin_credit_interest(terms), 30)
    first = accrue_credit_interest(begin_credit_interest(terms), 7)
    retry = accrue_credit_interest(first, 0)
    assert retry.actual_days == first.actual_days
    assert retry.incremental_amount == "0.00"
    second = accrue_credit_interest(retry, 7)
    split = accrue_credit_interest(second, 16)
    assert split.actual_days == 30
    assert split.charged_amount == whole.charged_amount
    assert sum(Decimal(item.incremental_amount) for item in (first, second, split)) == Decimal(
        whole.charged_amount
    )


@pytest.mark.parametrize(
    "quantum,mode,expected",
    [
        ("0.05", "CEILING", "0.40"),
        ("0.05", "FLOOR", "0.35"),
        ("0.25", "HALF_UP", "0.50"),
        ("0.25", "HALF_EVEN", "0.50"),
    ],
)
def test_non_cent_quantum_rounds_integer_units_not_decimal_places(quantum, mode, expected):
    terms = _terms(
        charge_base="365.00", annual_rate="0.375", rounding_quantum=quantum,
        rounding_mode=mode,
    )
    result = accrue_credit_interest(begin_credit_interest(terms), 1)
    assert result.charged_amount == expected
    assert Decimal(result.charged_amount) % Decimal(quantum) == 0


def test_exact_mode_accepts_only_an_integer_quantum_multiple():
    exact = _terms(
        charge_base="365.00", annual_rate="0.50", rounding_quantum="0.25",
        rounding_mode="EXACT",
    )
    assert accrue_credit_interest(begin_credit_interest(exact), 1).charged_amount == "0.50"
    inexact = replace(exact, annual_rate="0.51")
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_QUANTUM_INEXACT"):
        accrue_credit_interest(begin_credit_interest(inexact), 1)


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("business_type", "CASH_REPAY", "CREDIT_INTEREST_BUSINESS_INVALID"),
        ("charge_base", -1, "CREDIT_INTEREST_DECIMAL_INVALID"),
        ("charge_base", "-1.00", "CREDIT_INTEREST_DECIMAL_INVALID"),
        ("charge_base", "1e3", "CREDIT_INTEREST_DECIMAL_INVALID"),
        ("annual_rate", 0.1, "CREDIT_INTEREST_DECIMAL_INVALID"),
        ("annual_rate", "0", "CREDIT_INTEREST_RATE_INVALID"),
        ("day_count_basis", "ACTUAL_360", "CREDIT_INTEREST_DAY_COUNT_UNSUPPORTED"),
        ("charge_basis", "BOUND_OPEN_VALUE", "CREDIT_INTEREST_CHARGE_BASIS_MISMATCH"),
        ("minimum_charge_days", True, "CREDIT_INTEREST_DAYS_INVALID"),
        ("minimum_charge_days", 0, "CREDIT_INTEREST_DAYS_INVALID"),
        ("rounding_quantum", "0.00", "CREDIT_INTEREST_QUANTUM_INVALID"),
        ("rounding_mode", "DOWN", "CREDIT_INTEREST_ROUNDING_UNSUPPORTED"),
    ],
)
def test_terms_reject_unsupported_or_ambiguous_inputs(field, value, code):
    with pytest.raises(CreditInterestError, match=code):
        _terms(**{field: value})


@pytest.mark.parametrize("digest", ["", "f" * 63, "F" * 64, "0" * 64 + "x", 7])
def test_policy_digest_requires_canonical_lowercase_sha256(digest):
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_INVALID"):
        _terms(policy_digest=digest)


def test_unbound_arithmetic_accumulator_cannot_be_serialized_as_persisted_state():
    unbound = begin_credit_interest(_terms())
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_MISMATCH"):
        credit_interest_accrual_to_record(
            unbound, expected_policy_digest="0" * 64,
        )


@pytest.mark.parametrize("days", [True, -1, 1.0, "1", 10**15 + 1])
def test_period_days_are_bounded_nonnegative_plain_integers(days):
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_DAYS_INVALID"):
        accrue_credit_interest(begin_credit_interest(_terms()), days)


@pytest.mark.parametrize("closing", [0, 1, None, "true"])
def test_closing_requires_a_plain_boolean(closing):
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_CLOSING_INVALID"):
        accrue_credit_interest(begin_credit_interest(_terms()), 1, closing=closing)


def test_result_is_immutable_and_forged_prior_state_is_rejected():
    first = accrue_credit_interest(begin_credit_interest(_terms()), 1)
    with pytest.raises(FrozenInstanceError):
        first.actual_days = 2
    forged = replace(first, charged_amount="0.00")
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_PRIOR_INVALID"):
        accrue_credit_interest(forged, 1)


@pytest.mark.parametrize(
    "charged_before,incremental_amount",
    [("0.01", "0.99"), ("0.00", "1.000")],
)
def test_forged_prior_components_must_each_match_quantum_grid(
    charged_before, incremental_amount
):
    terms = _terms(
        charge_base="365.00", annual_rate="1.00", rounding_quantum="0.25",
    )
    first = accrue_credit_interest(begin_credit_interest(terms), 1)
    assert first.charged_amount == "1.00"
    forged = replace(
        first, charged_before=charged_before, incremental_amount=incremental_amount,
    )
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_PRIOR_INVALID"):
        accrue_credit_interest(forged, 1)


def test_caller_decimal_context_and_flags_are_not_changed():
    context = getcontext()
    original = context.copy()
    try:
        context.prec = 6
        context.clear_flags()
        Decimal(1) / Decimal(7)
        before = context.copy()
        accrue_credit_interest(begin_credit_interest(_terms()), 31, closing=True)
        after = context.copy()
        assert after.prec == before.prec
        assert after.rounding == before.rounding
        assert after.Emin == before.Emin and after.Emax == before.Emax
        assert after.flags == before.flags
        assert after.flags[Inexact] is True
        assert after.traps == before.traps
    finally:
        getcontext().prec = original.prec
        getcontext().rounding = original.rounding
        getcontext().Emin = original.Emin
        getcontext().Emax = original.Emax
        getcontext().capitals = original.capitals
        getcontext().clamp = original.clamp
        getcontext().flags = original.flags
        getcontext().traps = original.traps
