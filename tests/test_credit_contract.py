from __future__ import annotations

from copy import deepcopy
from dataclasses import FrozenInstanceError, replace
from decimal import (
    Clamped,
    Inexact,
    InvalidOperation,
    ROUND_FLOOR,
    Rounded,
    getcontext,
    localcontext,
)
import hashlib
import json

import pytest

from aq_next.execution import credit_contract as credit_contract_module
from aq_next.execution.credit_interest import (
    CreditInterestError, accrue_credit_interest, begin_credit_interest,
    credit_interest_accrual_from_record, credit_interest_accrual_to_record,
    credit_interest_terms_from_policy,
)
from aq_next.execution.credit_contract import (
    ACCOUNT_TYPE,
    BUSINESS_SPECS,
    POLICY_SCHEMA,
    STATE_SCHEMA,
    CreditContractError,
    CreditResources,
    DecimalResourceBalance,
    EligibilityEntry,
    EligibilityPolicy,
    EquityCoverage,
    FinancingInstrumentResource,
    IntegerResourceBalance,
    SourceRevision,
    StockLoanInventory,
    StockLoanItem,
    business_spec,
    canonical_policy_bytes,
    credit_policy_from_config,
    initial_credit_state,
)


def _source(revision: str) -> dict:
    return {
        "revision": revision,
        "source": "CONTROLLED fixture evidence",
        "obtained_at": "2026-09-22T10:00:00+08:00",
        "available_at": "2026-09-22T10:05:00+08:00",
    }


def _controlled_config() -> dict:
    """Complete controlled input; values are test data, not product defaults."""
    return {
        "policy_id": "CONTROLLED-CREDIT-POLICY@1",
        "policy_version": POLICY_SCHEMA,
        "investor_category": "CONTROLLED_GENERAL_INVESTOR",
        "financing_limit": "500000.00",
        "per_instrument_limit": "200000.00",
        "stock_loan_inventory": {
            "revision": "CONTROLLED-INVENTORY@1",
            "source": "PAPER_ASSUMPTION",
            "obtained_at": "2026-09-22T10:00:00+08:00",
            "available_at": "2026-09-22T10:05:00+08:00",
            "items": [
                {"instrument_id": "CN.SH.600000", "quantity": 10000},
                {"instrument_id": "CN.SZ.000001", "quantity": 5000},
            ],
        },
        "eligibility": {
            "evidence": _source("CONTROLLED-ELIGIBILITY@1"),
            "entries": [
                {
                    "instrument_id": "CN.SH.600000",
                    "financing_eligible": True,
                    "short_eligible": True,
                },
                {
                    "instrument_id": "CN.SZ.000001",
                    "financing_eligible": True,
                    "short_eligible": True,
                },
                {
                    "instrument_id": "CN.SZ.300001",
                    "financing_eligible": True,
                    "short_eligible": False,
                },
            ],
        },
        "initial_financing_margin_ratio": "1.00",
        "initial_short_margin_ratio": "1.00",
        "applicable_financing_margin_floor": "1.00",
        "applicable_short_margin_floor": "1.00",
        "maintenance_warning_ratio": "1.50",
        "maintenance_close_ratio": "1.30",
        "financing_annual_rate": "0.081",
        "stock_loan_annual_rate": "0.101",
        "max_contract_days": 180,
        "fee_policy": {
            "version": "CONTROLLED-FEE@1",
            "currency": "CNY",
            "day_count_basis": "ACTUAL_365_NATURAL_DAYS",
            "financing_charge_basis": "OUTSTANDING_PRINCIPAL",
            "stock_loan_charge_basis": "BOUND_OPEN_VALUE",
            "minimum_charge_days": 1,
            "rounding_quantum": "0.01",
            "rounding_mode": "CEILING",
            "source": _source("CONTROLLED-FEE-SOURCE@1"),
        },
        "repayment_order": ["INTEREST_AND_FEES", "PRINCIPAL"],
        "risk_disposition_permission": {
            "accepted_order_tail_while_paused": True,
            "debt_accrual_while_paused": True,
            "new_reducing_orders_while_paused": False,
            "forced_close_orders_while_paused": False,
        },
        "policy_source": _source("CONTROLLED-POLICY-SOURCE@1"),
        "market_rules": _source("CONTROLLED-MARKET-RULES@1"),
        "equity_coverage": {
            "evidence": _source("CONTROLLED-EQUITY@1"),
            "status": "INCOMPLETE_BLOCK_NEW_RISK",
            "covered_event_types": ["CASH_DIVIDEND", "BONUS_SHARE"],
            "unsupported_event_types": ["COMPLEX_REORGANIZATION"],
        },
    }


def _assert_code(config: dict, code: str) -> None:
    with pytest.raises(CreditContractError) as failure:
        credit_policy_from_config(config)
    assert failure.value.code == code


def test_six_business_types_have_explicit_market_or_nonmarket_mapping() -> None:
    assert [(item.business_type, item.execution_kind, item.market_side) for item in BUSINESS_SPECS] == [
        ("FINANCE_BUY", "MARKET_ORDER", "BUY"),
        ("SELL_TO_REPAY", "MARKET_ORDER", "SELL"),
        ("CASH_REPAY", "NON_MARKET_COMMAND", None),
        ("SHORT_SELL", "MARKET_ORDER", "SELL"),
        ("BUY_TO_RETURN", "MARKET_ORDER", "BUY"),
        ("DIRECT_RETURN", "NON_MARKET_COMMAND", None),
    ]
    assert business_spec("SHORT_SELL").market_side == "SELL"
    with pytest.raises(CreditContractError, match="CREDIT_BUSINESS_TYPE_INVALID"):
        business_spec("SELL")


def test_business_binding_ignores_public_spec_mutation_and_hashes_returned_manifest() -> None:
    expected_mapping = [
        {"business_type": "FINANCE_BUY", "execution_kind": "MARKET_ORDER", "market_side": "BUY"},
        {"business_type": "SELL_TO_REPAY", "execution_kind": "MARKET_ORDER", "market_side": "SELL"},
        {"business_type": "CASH_REPAY", "execution_kind": "NON_MARKET_COMMAND", "market_side": None},
        {"business_type": "SHORT_SELL", "execution_kind": "MARKET_ORDER", "market_side": "SELL"},
        {"business_type": "BUY_TO_RETURN", "execution_kind": "MARKET_ORDER", "market_side": "BUY"},
        {"business_type": "DIRECT_RETURN", "execution_kind": "NON_MARKET_COMMAND", "market_side": None},
    ]
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-BUSINESS@1", initial_cash="100.00", policy=policy
    )

    class StatefulBusinessType:
        calls = 0

        def __deepcopy__(self, memo):
            self.calls += 1
            return "FINANCE_BUY" if self.calls < 3 else "SHORT_SELL"

    public_spec = BUSINESS_SPECS[0]
    original_business_type = public_spec.business_type
    hostile = StatefulBusinessType()
    try:
        object.__setattr__(public_spec, "business_type", hostile)
        bindings = (policy.binding(), state.persisted()["policy_binding"])
        assert business_spec("FINANCE_BUY").market_side == "BUY"
    finally:
        object.__setattr__(public_spec, "business_type", original_business_type)

    assert hostile.calls == 0
    for binding in bindings:
        assert binding["manifest"]["business_mapping"] == expected_mapping
        manifest_digest = hashlib.sha256(
            json.dumps(
                binding["manifest"],
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        ).hexdigest()
        assert binding["policy_digest"] == manifest_digest


def test_policy_is_versioned_canonical_and_binds_every_required_group() -> None:
    policy = credit_policy_from_config(_controlled_config())
    manifest = policy.manifest()
    assert manifest["account_type"] == ACCOUNT_TYPE
    assert manifest["state_schema"] == STATE_SCHEMA
    assert manifest["policy_version"] == POLICY_SCHEMA
    assert manifest["financing_allocation"] == "SHARED_AGGREGATE_WITH_PER_INSTRUMENT_CAPS"
    assert manifest["stock_loan_inventory"]["source"] == "PAPER_ASSUMPTION"
    assert manifest["eligibility"]["evidence"]["revision"] == "CONTROLLED-ELIGIBILITY@1"
    assert manifest["market_rules"]["revision"] == "CONTROLLED-MARKET-RULES@1"
    assert manifest["equity_coverage"]["status"] == "INCOMPLETE_BLOCK_NEW_RISK"
    expected = hashlib.sha256(
        json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    assert policy.digest == expected
    assert canonical_policy_bytes(policy) == canonical_policy_bytes(
        credit_policy_from_config(deepcopy(_controlled_config()))
    )


def test_interest_terms_are_derived_from_the_validated_policy_binding() -> None:
    policy = credit_policy_from_config(_controlled_config())
    finance = credit_interest_terms_from_policy(
        policy, "FINANCE", "10000.00", expected_policy_digest=policy.digest,
    )
    short = credit_interest_terms_from_policy(
        policy, "SHORT_LOAN", "1234.56", expected_policy_digest=policy.digest,
    )
    assert finance.annual_rate == policy.financing_annual_rate == "0.081"
    assert finance.charge_basis == "OUTSTANDING_PRINCIPAL"
    assert short.annual_rate == policy.stock_loan_annual_rate == "0.101"
    assert short.charge_basis == "BOUND_OPEN_VALUE"
    assert finance.policy_digest == short.policy_digest == policy.digest
    for terms in (finance, short):
        assert terms.day_count_basis == policy.fee_policy.day_count_basis
        assert terms.minimum_charge_days == policy.fee_policy.minimum_charge_days
        assert terms.rounding_quantum == policy.fee_policy.rounding_quantum
        assert terms.rounding_mode == policy.fee_policy.rounding_mode
        accrued = accrue_credit_interest(
            begin_credit_interest(terms, expected_policy_digest=policy.digest), 3,
            expected_policy_digest=policy.digest,
        )
        assert accrued.terms.policy_digest == policy.digest


def test_interest_policy_adapter_revalidates_and_rejects_invalid_policy_or_business() -> None:
    policy = credit_policy_from_config(_controlled_config())
    object.__setattr__(policy.fee_policy, "rounding_mode", "HALF_DOWN")
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_INVALID"):
        credit_interest_terms_from_policy(
            policy, "FINANCE", "100.00", expected_policy_digest=policy.digest,
        )

    valid_policy = credit_policy_from_config(_controlled_config())
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_BUSINESS_INVALID"):
        credit_interest_terms_from_policy(
            valid_policy, "SELL_TO_REPAY", "100.00",
            expected_policy_digest=valid_policy.digest,
        )
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_INVALID"):
        credit_interest_terms_from_policy(
            valid_policy, "FINANCE", "100.00", expected_policy_digest="bad-digest",
        )


def test_interest_policy_adapter_rejects_a_different_valid_policy_digest() -> None:
    original = credit_policy_from_config(_controlled_config())
    changed_config = _controlled_config()
    changed_config["financing_annual_rate"] = "0.082"
    changed_policy = credit_policy_from_config(changed_config)
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_MISMATCH"):
        credit_interest_terms_from_policy(
            changed_policy, "FINANCE", "100.00",
            expected_policy_digest=original.digest,
        )


def test_interest_accrual_requires_the_original_account_policy_digest_each_time() -> None:
    policy = credit_policy_from_config(_controlled_config())
    terms = credit_interest_terms_from_policy(
        policy, "FINANCE", "100.00", expected_policy_digest=policy.digest,
    )
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_REQUIRED"):
        begin_credit_interest(terms)
    first = begin_credit_interest(terms, expected_policy_digest=policy.digest)
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_REQUIRED"):
        accrue_credit_interest(first, 1)
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_MISMATCH"):
        accrue_credit_interest(first, 1, expected_policy_digest="0" * 64)

    unbound = replace(first.terms, policy_digest=None)
    forged = replace(first, terms=unbound)
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_MISMATCH"):
        accrue_credit_interest(forged, 1, expected_policy_digest=policy.digest)


def test_interest_accrual_record_round_trips_from_policy_and_debt_state() -> None:
    policy = credit_policy_from_config(_controlled_config())
    terms = credit_interest_terms_from_policy(
        policy, "FINANCE", "10000.00", expected_policy_digest=policy.digest,
    )
    initial = begin_credit_interest(terms, expected_policy_digest=policy.digest)
    accrual = accrue_credit_interest(
        initial, 14, expected_policy_digest=policy.digest,
    )
    record = credit_interest_accrual_to_record(
        accrual, expected_policy_digest=policy.digest,
    )
    restored = credit_interest_accrual_from_record(
        record, policy, "FINANCE", "10000.00",
        expected_policy_digest=policy.digest,
    )
    assert restored == accrual

    closed = accrue_credit_interest(
        accrual, 0, closing=True, expected_policy_digest=policy.digest,
    )
    closed_record = credit_interest_accrual_to_record(
        closed, expected_policy_digest=policy.digest,
    )
    assert credit_interest_accrual_from_record(
        closed_record, policy, "FINANCE", "10000.00",
        expected_policy_digest=policy.digest,
    ) == closed


@pytest.mark.parametrize(
    "path,value,code",
    [
        (("charged_amount",), "999999.99", "CREDIT_INTEREST_RECORD_INVALID"),
        (("actual_days",), True, "CREDIT_INTEREST_RECORD_INVALID"),
        (("terms", "annual_rate"), "0.999", "CREDIT_INTEREST_RECORD_INVALID"),
        (("terms", "policy_digest"), "0" * 64, "CREDIT_INTEREST_RECORD_INVALID"),
        (("terms", "charge_base"), "10001.00", "CREDIT_INTEREST_RECORD_INVALID"),
    ],
)
def test_interest_accrual_record_rejects_forged_state(path, value, code) -> None:
    policy = credit_policy_from_config(_controlled_config())
    terms = credit_interest_terms_from_policy(
        policy, "FINANCE", "10000.00", expected_policy_digest=policy.digest,
    )
    accrual = accrue_credit_interest(
        begin_credit_interest(terms, expected_policy_digest=policy.digest), 7,
        expected_policy_digest=policy.digest,
    )
    record = credit_interest_accrual_to_record(
        accrual, expected_policy_digest=policy.digest,
    )
    forged = deepcopy(record)
    target = forged
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = value
    with pytest.raises(CreditInterestError, match=code):
        credit_interest_accrual_from_record(
            forged, policy, "FINANCE", "10000.00",
            expected_policy_digest=policy.digest,
        )


def test_interest_accrual_record_rejects_unknown_fields_and_policy_mismatch() -> None:
    policy = credit_policy_from_config(_controlled_config())
    terms = credit_interest_terms_from_policy(
        policy, "SHORT_LOAN", "1234.56", expected_policy_digest=policy.digest,
    )
    accrual = accrue_credit_interest(
        begin_credit_interest(terms, expected_policy_digest=policy.digest), 1,
        expected_policy_digest=policy.digest,
    )
    record = credit_interest_accrual_to_record(
        accrual, expected_policy_digest=policy.digest,
    )
    extra = deepcopy(record)
    extra["ignored"] = True
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_RECORD_INVALID"):
        credit_interest_accrual_from_record(
            extra, policy, "SHORT_LOAN", "1234.56",
            expected_policy_digest=policy.digest,
        )
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_RECORD_INVALID"):
        credit_interest_accrual_from_record(
            record, policy, "SHORT_LOAN", "1234.57",
            expected_policy_digest=policy.digest,
        )
    with pytest.raises(CreditInterestError, match="CREDIT_INTEREST_POLICY_BINDING_MISMATCH"):
        credit_interest_accrual_from_record(
            record, policy, "SHORT_LOAN", "1234.56",
            expected_policy_digest="0" * 64,
        )


def test_policy_and_nested_objects_are_immutable_and_manifest_is_a_copy() -> None:
    policy = credit_policy_from_config(_controlled_config())
    before = policy.digest
    with pytest.raises(FrozenInstanceError):
        policy.financing_limit = "1.00"  # type: ignore[misc]
    with pytest.raises(FrozenInstanceError):
        policy.stock_loan_inventory.items[0].quantity = 1  # type: ignore[misc]
    exported = policy.manifest()
    exported["stock_loan_inventory"]["items"][0]["quantity"] = 1
    exported["business_mapping"].clear()
    assert policy.digest == before
    assert policy.manifest()["stock_loan_inventory"]["items"][0]["quantity"] == 10000
    assert len(policy.manifest()["business_mapping"]) == 6

    with pytest.raises(CreditContractError, match="CREDIT_ELIGIBILITY_INVALID"):
        EligibilityPolicy(policy.eligibility.evidence, list(policy.eligibility.entries))  # type: ignore[arg-type]
    with pytest.raises(CreditContractError, match="CREDIT_INVENTORY_INVALID"):
        replace(policy.stock_loan_inventory, items=list(policy.stock_loan_inventory.items))  # type: ignore[arg-type]


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("financing_limit", "NaN", "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", "Infinity", "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", True, "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", "5e5", "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", "+500000.00", "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", "0500000.00", "CREDIT_DECIMAL_INVALID"),
        ("financing_limit", "12345678901234567890123.45", "CREDIT_DECIMAL_OUT_OF_BOUNDS"),
        ("financing_annual_rate", "0.12345678901", "CREDIT_DECIMAL_OUT_OF_BOUNDS"),
        ("financing_annual_rate", "0", "CREDIT_DECIMAL_INVALID"),
    ],
)
def test_decimal_text_is_finite_plain_bounded_and_positive_where_required(
    field: str, value: object, code: str
) -> None:
    config = _controlled_config()
    config[field] = value
    _assert_code(config, code)


@pytest.mark.parametrize("value", [True, 1.0, "1", 0, -1, 10**15 + 1])
def test_contract_days_reject_bool_wrong_types_and_bounds(value: object) -> None:
    config = _controlled_config()
    config["max_contract_days"] = value
    _assert_code(
        config,
        "CREDIT_INTEGER_INVALID" if value in (True, 1.0, "1") else "CREDIT_INTEGER_OUT_OF_BOUNDS",
    )


@pytest.mark.parametrize(
    "instrument",
    ["600000.SH", "CN.SH.000001", "CN.SZ.600000", "CN.BJ.430001", "cn.sh.600000", True],
)
def test_instrument_identifiers_are_canonical_a_share_ids(instrument: object) -> None:
    config = _controlled_config()
    config["eligibility"]["entries"][0]["instrument_id"] = instrument
    _assert_code(config, "CREDIT_INSTRUMENT_INVALID")


def test_inventory_is_separate_from_eligibility_and_must_be_short_eligible() -> None:
    config = _controlled_config()
    config["eligibility"]["entries"][0]["short_eligible"] = False
    _assert_code(config, "CREDIT_INVENTORY_NOT_SHORT_ELIGIBLE")

    config = _controlled_config()
    config["stock_loan_inventory"]["source"] = "EXCHANGE"
    _assert_code(config, "CREDIT_INVENTORY_SOURCE_INVALID")


def test_duplicate_and_overallocated_resources_are_rejected() -> None:
    config = _controlled_config()
    config["eligibility"]["entries"].append(deepcopy(config["eligibility"]["entries"][0]))
    _assert_code(config, "CREDIT_DUPLICATE_INSTRUMENT")

    config = _controlled_config()
    config["stock_loan_inventory"]["items"].append(
        deepcopy(config["stock_loan_inventory"]["items"][0])
    )
    _assert_code(config, "CREDIT_DUPLICATE_INSTRUMENT")

    config = _controlled_config()
    config["per_instrument_limit"] = "500000.01"
    _assert_code(config, "CREDIT_PER_INSTRUMENT_LIMIT_EXCEEDS_TOTAL")


def test_missing_and_unknown_fields_never_silently_drop() -> None:
    for key in tuple(_controlled_config()):
        config = _controlled_config()
        del config[key]
        _assert_code(config, "CREDIT_SCHEMA_FIELDS_INVALID")

    config = _controlled_config()
    config["ignored"] = "must not disappear"
    _assert_code(config, "CREDIT_SCHEMA_FIELDS_INVALID")

    config = _controlled_config()
    config["fee_policy"]["ignored"] = "must not disappear"
    _assert_code(config, "CREDIT_SCHEMA_FIELDS_INVALID")

    config = _controlled_config()
    config["stock_loan_inventory"]["items"][0]["ignored"] = 1
    _assert_code(config, "CREDIT_SCHEMA_FIELDS_INVALID")


def test_explicit_fee_repayment_risk_and_equity_controls_fail_closed() -> None:
    config = _controlled_config()
    config["repayment_order"] = ["PRINCIPAL", "INTEREST_AND_FEES"]
    _assert_code(config, "CREDIT_REPAYMENT_ORDER_INVALID")

    config = _controlled_config()
    config["risk_disposition_permission"]["forced_close_orders_while_paused"] = 1
    _assert_code(config, "CREDIT_BOOLEAN_INVALID")

    config = _controlled_config()
    config["equity_coverage"]["status"] = "COMPLETE_FOR_NEW_RISK"
    _assert_code(config, "CREDIT_EQUITY_COVERAGE_CONTRADICTORY")

    config = _controlled_config()
    config["equity_coverage"]["unsupported_event_types"] = []
    _assert_code(config, "CREDIT_EQUITY_COVERAGE_CONTRADICTORY")


@pytest.mark.parametrize(
    "actual,floor",
    [
        ("initial_financing_margin_ratio", "applicable_financing_margin_floor"),
        ("initial_short_margin_ratio", "applicable_short_margin_floor"),
    ],
)
def test_margin_ratio_cannot_fall_below_explicit_versioned_rule_floor(
    actual: str, floor: str
) -> None:
    config = _controlled_config()
    config[actual] = "0.99"
    config[floor] = "1.00"
    _assert_code(config, "CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR")


@pytest.mark.parametrize(
    "category,short_floor",
    [
        ("GENERAL_INVESTOR", "1.00"),
        ("PRIVATE_SECURITIES_INVESTMENT_FUND", "1.20"),
    ],
)
def test_registered_current_floors_accept_boundaries_and_reject_caller_downgrades(
    category: str, short_floor: str
) -> None:
    config = _controlled_config()
    config["investor_category"] = category
    config["market_rules"]["revision"] = "CN-MARGIN-NEW-CONTRACTS@2026-01-19"
    config["initial_short_margin_ratio"] = short_floor
    config["applicable_short_margin_floor"] = short_floor
    policy = credit_policy_from_config(config)
    assert policy.initial_financing_margin_ratio == "1.00"
    assert policy.initial_short_margin_ratio == short_floor

    config["initial_financing_margin_ratio"] = "0.99"
    _assert_code(config, "CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR")
    config["applicable_financing_margin_floor"] = "0.99"
    _assert_code(config, "CREDIT_APPLICABLE_FLOOR_MISMATCH")
    config["initial_financing_margin_ratio"] = "1.00"
    _assert_code(config, "CREDIT_APPLICABLE_FLOOR_MISMATCH")

    config["applicable_financing_margin_floor"] = "1.00"
    config["initial_short_margin_ratio"] = "0.99"
    _assert_code(config, "CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR")
    config["applicable_short_margin_floor"] = "0.99"
    _assert_code(config, "CREDIT_APPLICABLE_FLOOR_MISMATCH")


@pytest.mark.parametrize(
    "field,value,code",
    [
        ("investor_category", "UNRECOGNIZED_INVESTOR", "CREDIT_INVESTOR_CATEGORY_UNSUPPORTED"),
        ("market_rules.revision", "CN-MARGIN-NEW-CONTRACTS@2026-01-20", "CREDIT_MARKET_RULES_REVISION_UNSUPPORTED"),
        ("investor_category", "PRIVATE_SECURITIES_INVESTMENT_FUND", "CREDIT_MARKET_RULES_CATEGORY_MISMATCH"),
    ],
)
def test_unknown_category_revision_or_controlled_real_category_mix_is_rejected(
    field: str, value: str, code: str
) -> None:
    config = _controlled_config()
    if field == "market_rules.revision":
        config["market_rules"]["revision"] = value
    else:
        config[field] = value
    _assert_code(config, code)


@pytest.mark.parametrize(
    "field,value",
    [
        ("day_count_basis", "ACTUAL_360_NATURAL_DAYS"),
        ("financing_charge_basis", "ORIGINAL_PRINCIPAL"),
        ("stock_loan_charge_basis", "CURRENT_MARKET_VALUE"),
    ],
)
def test_unregistered_fee_meaning_is_rejected(field: str, value: str) -> None:
    config = _controlled_config()
    config["fee_policy"][field] = value
    _assert_code(config, "CREDIT_FEE_SEMANTICS_UNSUPPORTED")


@pytest.mark.parametrize("warning", ["1.30", "1.29"])
def test_maintenance_warning_must_exceed_close(warning: str) -> None:
    config = _controlled_config()
    config["maintenance_warning_ratio"] = warning
    _assert_code(config, "CREDIT_MAINTENANCE_THRESHOLDS_INVALID")


def test_policy_version_and_registered_rule_are_bound_to_canonical_digest() -> None:
    config = _controlled_config()
    baseline = credit_policy_from_config(config)
    assert baseline.policy_version == POLICY_SCHEMA == "AQN-PAPER-CREDIT-POLICY/2"
    assert baseline.manifest()["contract_version"] == "AQN-PAPER-CREDIT/2"
    assert baseline.manifest()["implementation"] == "paper-credit-contract/2"
    config["investor_category"] = "GENERAL_INVESTOR"
    config["market_rules"]["revision"] = "CN-MARGIN-NEW-CONTRACTS@2026-01-19"
    current = credit_policy_from_config(config)
    assert current.digest != baseline.digest
    assert current.binding()["policy_digest"] == hashlib.sha256(canonical_policy_bytes(current)).hexdigest()
    config["policy_version"] = "AQN-PAPER-CREDIT-POLICY/1"
    _assert_code(config, "CREDIT_POLICY_VERSION_INVALID")


def test_source_available_at_has_timezone_and_cannot_precede_obtained_at() -> None:
    config = _controlled_config()
    config["market_rules"]["available_at"] = "2026-09-22T09:59:00+08:00"
    _assert_code(config, "CREDIT_SOURCE_TIME_INVALID")

    config = _controlled_config()
    config["policy_source"]["obtained_at"] = "2026-09-22T10:05:00"
    _assert_code(config, "CREDIT_TIME_INVALID")


def test_initial_state_is_empty_and_exposes_all_finite_resource_buckets() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-CREDIT-ACCOUNT@1", initial_cash="1000000.00", policy=policy
    )
    persisted = state.persisted()
    assert persisted["account_type"] == ACCOUNT_TYPE
    assert persisted["state_schema"] == STATE_SCHEMA
    assert persisted["cash"] == persisted["initial_cash"] == "1000000.00"
    assert persisted["lots"] == [] and persisted["debts"] == [] and persisted["orders"] == {}
    assert persisted["credit_capability_status"] == "CONTRACT_ONLY_NOT_CONNECTED"
    assert persisted["policy_binding"]["policy_digest"] == policy.digest

    resources = persisted["credit_resources"]
    assert resources["financing"] == {
        "total": "500000.00",
        "available": "500000.00",
        "reserved": "0.00",
        "outstanding": "0.00",
    }
    assert [item["instrument_id"] for item in resources["financing_by_instrument"]] == [
        "CN.SH.600000", "CN.SZ.000001", "CN.SZ.300001"
    ]
    assert all(item["cap"]["total"] == "200000.00" for item in resources["financing_by_instrument"])
    assert resources["stock_loan_inventory"][0]["balance"] == {
        "total": 10000, "available": 10000, "reserved": 0, "outstanding": 0
    }
    assert resources["restricted_short_sale_proceeds"]["total"] == "0.00"
    assert resources["margin_cash"]["total"] == "0.00"


@pytest.mark.parametrize(
    "value",
    [True, 1, 1.0, "1", "1.0", "NaN", "1e6", "0.001", "-1.00", "0.00",
     "1000000000000000000.00"],
)
def test_initial_cash_is_strict_plain_money(value: object) -> None:
    policy = credit_policy_from_config(_controlled_config())
    with pytest.raises(CreditContractError):
        initial_credit_state(account_id="CONTROLLED-ACCOUNT@1", initial_cash=value, policy=policy)


def test_resource_balance_objects_reject_overcommit_and_bad_integer_types() -> None:
    with pytest.raises(CreditContractError, match="CREDIT_RESOURCE_BALANCE_INVALID"):
        DecimalResourceBalance("10.00", "5.00", "4.00", "2.00")
    with pytest.raises(CreditContractError, match="CREDIT_INTEGER_INVALID"):
        IntegerResourceBalance(10, True, 0, 0)
    with pytest.raises(CreditContractError, match="CREDIT_RESOURCE_BALANCE_INVALID"):
        IntegerResourceBalance(10, 5, 4, 2)


def test_direct_state_construction_cannot_bypass_initial_resource_invariants() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-ACCOUNT@1", initial_cash="1000000.00", policy=policy
    )
    with pytest.raises(CreditContractError, match="CREDIT_RESOURCE_INVALID"):
        CreditResources(
            financing=object(),  # type: ignore[arg-type]
            financing_by_instrument=(),
            stock_loan_inventory=(),
            restricted_short_sale_proceeds=state.credit_resources.restricted_short_sale_proceeds,
            margin_cash=state.credit_resources.margin_cash,
        )
    with pytest.raises(CreditContractError, match="CREDIT_RESOURCE_INVALID"):
        replace(
            state.credit_resources,
            financing_by_instrument=list(state.credit_resources.financing_by_instrument),  # type: ignore[arg-type]
        )

    consumed = DecimalResourceBalance("500000.00", "499999.00", "0.00", "1.00")
    with pytest.raises(CreditContractError, match="CREDIT_INITIAL_RESOURCES_NOT_EMPTY"):
        replace(state, credit_resources=replace(state.credit_resources, financing=consumed))
    with pytest.raises(CreditContractError, match="CREDIT_INITIAL_CASH_MISMATCH|CREDIT_DECIMAL_INVALID"):
        replace(state, initial_cash="0.00", cash="0.00")


def test_initial_state_binds_full_policy_digest_and_every_finite_resource() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-ACCOUNT@1", initial_cash="1000000.00", policy=policy
    )
    assert state.policy is policy
    assert state.persisted()["policy_binding"] == policy.binding()

    with pytest.raises(CreditContractError) as forged_digest:
        replace(state, policy_digest="0" * 64)
    assert forged_digest.value.code == "CREDIT_POLICY_BINDING_INVALID"

    changed_config = _controlled_config()
    changed_config["financing_limit"] = "499999.00"
    changed_policy = credit_policy_from_config(changed_config)
    with pytest.raises(CreditContractError) as swapped_policy:
        replace(
            state,
            policy=changed_policy,
            policy_id=changed_policy.policy_id,
            policy_version=changed_policy.policy_version,
            policy_digest=changed_policy.digest,
        )
    assert swapped_policy.value.code == "CREDIT_RESOURCE_POLICY_MISMATCH"

    mismatched_resources = replace(
        state.credit_resources,
        financing=DecimalResourceBalance("499999.00", "499999.00", "0.00", "0.00"),
    )
    with pytest.raises(CreditContractError) as swapped_resources:
        replace(state, credit_resources=mismatched_resources)
    assert swapped_resources.value.code == "CREDIT_RESOURCE_POLICY_MISMATCH"


def test_persisted_boundary_revalidates_binding_after_low_level_tampering() -> None:
    state = initial_credit_state(
        account_id="CONTROLLED-ACCOUNT@1",
        initial_cash="1000000.00",
        policy=credit_policy_from_config(_controlled_config()),
    )
    object.__setattr__(state, "policy_digest", "0" * 64)
    with pytest.raises(CreditContractError) as failure:
        state.persisted()
    assert failure.value.code == "CREDIT_POLICY_BINDING_INVALID"


def test_persisted_rebuilds_policy_and_rejects_invalid_margin_with_real_digest() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-BYPASS@1", initial_cash="100.00", policy=policy
    )
    object.__setattr__(policy, "initial_financing_margin_ratio", "0.01")
    object.__setattr__(state, "policy_digest", policy.digest)

    with pytest.raises(CreditContractError) as failure:
        state.persisted()
    assert failure.value.code == "CREDIT_MARGIN_BELOW_APPLICABLE_FLOOR"


def test_persisted_rejects_synchronized_caller_floor_downgrade_with_real_digest() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-FLOOR-BYPASS@1", initial_cash="100.00", policy=policy
    )
    object.__setattr__(policy, "initial_financing_margin_ratio", "0.99")
    object.__setattr__(policy, "applicable_financing_margin_floor", "0.99")
    object.__setattr__(state, "policy_digest", policy.digest)

    with pytest.raises(CreditContractError) as failure:
        state.persisted()
    assert failure.value.code == "CREDIT_APPLICABLE_FLOOR_MISMATCH"


@pytest.mark.parametrize(
    "target,attribute,value,code",
    [
        ("source", "available_at", "2026-09-22T09:59:00+08:00", "CREDIT_SOURCE_TIME_INVALID"),
        ("inventory", "quantity", 0, "CREDIT_INTEGER_OUT_OF_BOUNDS"),
        ("eligibility", "short_eligible", False, "CREDIT_INVENTORY_NOT_SHORT_ELIGIBLE"),
        ("fee", "day_count_basis", "ACTUAL_360_NATURAL_DAYS", "CREDIT_FEE_SEMANTICS_UNSUPPORTED"),
    ],
)
def test_persisted_deeply_revalidates_nested_policy_with_real_digest(
    target: str, attribute: str, value: object, code: str
) -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-NESTED-BYPASS@1", initial_cash="100.00", policy=policy
    )
    nested = {
        "source": policy.policy_source,
        "inventory": policy.stock_loan_inventory.items[0],
        "eligibility": policy.eligibility.entries[0],
        "fee": policy.fee_policy,
    }[target]
    object.__setattr__(nested, attribute, value)
    object.__setattr__(state, "policy_digest", policy.digest)

    with pytest.raises(CreditContractError) as failure:
        state.persisted()
    assert failure.value.code == code


def test_persisted_serializes_revalidated_snapshot_not_original_binding_method() -> None:
    policy = credit_policy_from_config(_controlled_config())
    expected_binding = policy.binding()
    state = initial_credit_state(
        account_id="CONTROLLED-SNAPSHOT@1", initial_cash="100.00", policy=policy
    )
    object.__setattr__(policy, "binding", lambda: {"forged": True})

    assert state.persisted()["policy_binding"] == expected_binding


def test_policy_snapshot_never_invokes_deepcopy_or_rereads_state() -> None:
    policy = credit_policy_from_config(_controlled_config())
    state = initial_credit_state(
        account_id="CONTROLLED-REENTRY@1", initial_cash="100.00", policy=policy
    )
    financing = state.credit_resources.financing

    class ReentrantPolicyField:
        calls = 0

        def __deepcopy__(self, memo):
            self.calls += 1
            object.__setattr__(state, "account_id", "INVALID ACCOUNT")
            object.__setattr__(state, "initial_cash", "INVALID")
            object.__setattr__(state, "cash", "INVALID")
            object.__setattr__(financing, "available", "1.00")
            return "CONTROLLED_GENERAL_INVESTOR"

    hostile = ReentrantPolicyField()
    object.__setattr__(policy, "investor_category", hostile)

    with pytest.raises(CreditContractError) as failure:
        state.persisted()
    assert failure.value.code == "CREDIT_POLICY_INVALID"
    assert hostile.calls == 0
    assert state.account_id == "CONTROLLED-REENTRY@1"
    assert state.initial_cash == "100.00"
    assert state.cash == "100.00"
    assert financing.available == "500000.00"


@pytest.mark.parametrize(
    "group,field,value,code",
    [
        ("fee_policy", "rounding_mode", [], "CREDIT_ROUNDING_MODE_INVALID"),
        ("fee_policy", "rounding_mode", {}, "CREDIT_ROUNDING_MODE_INVALID"),
        ("equity_coverage", "status", [], "CREDIT_EQUITY_COVERAGE_INVALID"),
        ("equity_coverage", "status", {}, "CREDIT_EQUITY_COVERAGE_INVALID"),
    ],
)
def test_unhashable_json_enum_values_are_structured_at_every_boundary(
    group: str, field: str, value: object, code: str
) -> None:
    config = _controlled_config()
    config[group][field] = value
    _assert_code(config, code)

    policy = credit_policy_from_config(_controlled_config())
    nested = getattr(policy, group)
    with pytest.raises(CreditContractError) as direct_failure:
        replace(nested, **{field: value})
    assert direct_failure.value.code == code

    state = initial_credit_state(
        account_id="CONTROLLED-ENUM@1", initial_cash="100.00", policy=policy
    )
    object.__setattr__(nested, field, value)
    with pytest.raises(CreditContractError) as persisted_failure:
        state.persisted()
    assert persisted_failure.value.code == code


def test_non_utf8_source_text_is_rejected_before_digest() -> None:
    config = _controlled_config()
    config["policy_source"]["source"] = "CONTROLLED-\ud800"
    with pytest.raises(CreditContractError) as failure:
        credit_policy_from_config(config)
    assert failure.value.code == "CREDIT_TEXT_INVALID"

    with pytest.raises(CreditContractError) as direct_failure:
        SourceRevision(
            revision="CONTROLLED-SOURCE@1",
            source="CONTROLLED-\ud800",
            obtained_at="2026-09-22T10:00:00+08:00",
            available_at="2026-09-22T10:05:00+08:00",
        )
    assert direct_failure.value.code == "CREDIT_TEXT_INVALID"


def test_config_lists_reject_capacity_overflow_before_item_construction() -> None:
    config = _controlled_config()
    config["eligibility"]["entries"] = [
        {
            "instrument_id": f"CN.SH.6{index:05d}",
            "financing_eligible": True,
            "short_eligible": False,
        }
        for index in range(10_001)
    ]
    _assert_code(config, "CREDIT_LIST_OUT_OF_BOUNDS")

    config = _controlled_config()
    config["stock_loan_inventory"]["items"] = [
        {"instrument_id": "CN.SH.600000", "quantity": 1}
    ] * 10_001
    _assert_code(config, "CREDIT_LIST_OUT_OF_BOUNDS")

    config = _controlled_config()
    config["equity_coverage"]["covered_event_types"] = [
        f"EVENT_{index}" for index in range(128)
    ]
    config["equity_coverage"]["unsupported_event_types"] = ["UNSUPPORTED"]
    _assert_code(config, "CREDIT_LIST_OUT_OF_BOUNDS")


def test_direct_tuple_objects_enforce_policy_and_resource_capacity() -> None:
    policy = credit_policy_from_config(_controlled_config())
    eligibility_entry = EligibilityEntry("CN.SH.600000", True, True)
    with pytest.raises(CreditContractError) as eligibility_failure:
        EligibilityPolicy(policy.eligibility.evidence, (eligibility_entry,) * 10_001)
    assert eligibility_failure.value.code == "CREDIT_LIST_OUT_OF_BOUNDS"

    inventory_item = StockLoanItem("CN.SH.600000", 1)
    with pytest.raises(CreditContractError) as inventory_failure:
        StockLoanInventory(
            "CONTROLLED-INVENTORY@1",
            "PAPER_ASSUMPTION",
            "2026-09-22T10:00:00+08:00",
            "2026-09-22T10:05:00+08:00",
            (inventory_item,) * 10_001,
        )
    assert inventory_failure.value.code == "CREDIT_LIST_OUT_OF_BOUNDS"

    with pytest.raises(CreditContractError) as equity_failure:
        EquityCoverage(
            policy.equity_coverage.evidence,
            "INCOMPLETE_BLOCK_NEW_RISK",
            tuple(f"EVENT_{index}" for index in range(128)),
            ("UNSUPPORTED",),
        )
    assert equity_failure.value.code == "CREDIT_LIST_OUT_OF_BOUNDS"

    state = initial_credit_state(
        account_id="CONTROLLED-ACCOUNT@1", initial_cash="1000000.00", policy=policy
    )
    resource = FinancingInstrumentResource(
        "CN.SH.600000", DecimalResourceBalance("1.00", "1.00", "0.00", "0.00")
    )
    with pytest.raises(CreditContractError) as resource_failure:
        CreditResources(
            financing=state.credit_resources.financing,
            financing_by_instrument=(resource,) * 10_001,
            stock_loan_inventory=(),
            restricted_short_sale_proceeds=state.credit_resources.restricted_short_sale_proceeds,
            margin_cash=state.credit_resources.margin_cash,
        )
    assert resource_failure.value.code == "CREDIT_LIST_OUT_OF_BOUNDS"


def test_decimal_context_never_changes_validation_digest_or_state() -> None:
    original_precision = getcontext().prec
    with localcontext() as context:
        context.prec = 2
        low_precision_policy = credit_policy_from_config(_controlled_config())
        low_precision_state = initial_credit_state(
            account_id="CONTROLLED-ACCOUNT@1", initial_cash="999999999999999999.99",
            policy=low_precision_policy,
        ).persisted()
    assert getcontext().prec == original_precision

    normal_policy = credit_policy_from_config(_controlled_config())
    normal_state = initial_credit_state(
        account_id="CONTROLLED-ACCOUNT@1", initial_cash="999999999999999999.99",
        policy=normal_policy,
    ).persisted()
    assert low_precision_policy.digest == normal_policy.digest
    assert low_precision_state == normal_state


def _context_snapshot(context) -> tuple:
    return (
        context.prec,
        context.Emin,
        context.Emax,
        context.rounding,
        context.capitals,
        context.clamp,
        tuple(sorted((signal.__name__, enabled) for signal, enabled in context.traps.items())),
        tuple(sorted((signal.__name__, raised) for signal, raised in context.flags.items())),
    )


@pytest.mark.parametrize("trap_enabled", [False, True])
@pytest.mark.parametrize(
    "bucket,field",
    [
        ("financing", "reserved"),
        ("financing", "outstanding"),
        ("restricted_short_sale_proceeds", "total"),
        ("restricted_short_sale_proceeds", "available"),
        ("margin_cash", "total"),
        ("margin_cash", "available"),
    ],
)
def test_invalid_resource_text_is_structured_without_decimal_context_side_effects(
    bucket: str, field: str, trap_enabled: bool
) -> None:
    state = initial_credit_state(
        account_id="CONTROLLED-RESOURCE@1",
        initial_cash="100.00",
        policy=credit_policy_from_config(_controlled_config()),
    )
    balance = getattr(state.credit_resources, bucket)
    object.__setattr__(balance, field, "not-money")

    global_before = _context_snapshot(getcontext())
    private_before = _context_snapshot(credit_contract_module._RESOURCE_ARITHMETIC_CONTEXT)
    with localcontext() as context:
        context.clear_flags()
        context.traps[InvalidOperation] = trap_enabled
        context.flags[Clamped] = True
        for operation in (state.persisted, lambda: replace(state)):
            caller_before = _context_snapshot(context)
            with pytest.raises(CreditContractError) as failure:
                operation()
            assert failure.value.code == "CREDIT_DECIMAL_INVALID"
            assert _context_snapshot(context) == caller_before

    assert _context_snapshot(getcontext()) == global_before
    assert _context_snapshot(credit_contract_module._RESOURCE_ARITHMETIC_CONTEXT) == private_before


def test_hostile_exponent_rounding_traps_and_flags_do_not_escape_or_change_result() -> None:
    policy = credit_policy_from_config(_controlled_config())
    expected = initial_credit_state(
        account_id="controlled-account", initial_cash="100000.00", policy=policy
    ).persisted()

    with localcontext() as context:
        context.prec = 2
        context.Emax = 2
        context.Emin = -2
        context.rounding = ROUND_FLOOR
        context.clamp = 1
        context.traps[Inexact] = True
        context.traps[Rounded] = True
        context.flags[Clamped] = True
        before = _context_snapshot(context)

        actual_policy = credit_policy_from_config(_controlled_config())
        actual = initial_credit_state(
            account_id="controlled-account", initial_cash="100000.00", policy=actual_policy
        ).persisted()

        assert actual == expected
        assert actual_policy.digest == policy.digest
        assert _context_snapshot(context) == before


@pytest.mark.parametrize(
    "path,replacement",
    [
        (("financing_limit",), "499999.00"),
        (("initial_financing_margin_ratio",), "1.01"),
        (("initial_short_margin_ratio",), "1.01"),
        (("financing_annual_rate",), "0.082"),
        (("max_contract_days",), 181),
        (("stock_loan_inventory", "revision"), "CONTROLLED-INVENTORY@2"),
        (("eligibility", "evidence", "revision"), "CONTROLLED-ELIGIBILITY@2"),
        (("market_rules", "source"), "CONTROLLED fixture evidence revised"),
        (("equity_coverage", "unsupported_event_types"), ["MERGER"]),
        (("risk_disposition_permission", "new_reducing_orders_while_paused"), True),
    ],
)
def test_digest_changes_when_a_bound_policy_field_changes(path: tuple[str, ...], replacement: object) -> None:
    before = credit_policy_from_config(_controlled_config()).digest
    changed = _controlled_config()
    target = changed
    for key in path[:-1]:
        target = target[key]
    target[path[-1]] = replacement
    assert credit_policy_from_config(changed).digest != before
