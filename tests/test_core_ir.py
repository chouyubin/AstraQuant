from __future__ import annotations

from dataclasses import replace
from copy import deepcopy
from decimal import Decimal, localcontext

import pytest

from aq_next.core import (
    BoundRequest,
    CalendarProjection,
    Charge,
    ComputationPolicy,
    ExplicitPriceDomain,
    FeeContext,
    FeeLine,
    FeeParameter,
    FeeProfile,
    FeeScope,
    FeeUniverse,
    Fixed,
    GridPriceDomain,
    GrossRate,
    IRValidationError,
    Parameter,
    PriceModelProjection,
    ResourceBoundResult,
    Round,
    Rounding,
    RuleProjection,
    Scale,
    Subject,
    Sum,
    Unknown,
    calculate_fee,
    compute_resource_bound,
    decimal_value,
    registry_from_dict,
    round_money,
    validate_fee_profile,
    validate_field_mapping,
    validate_reference_event_evidence,
    validate_registry,
    recompute_verified_resources,
    verify_resource_bound,
)


POLICY = ComputationPolicy(max_pairs=100, max_decimal_digits=20, max_scale=8, max_expression_depth=10)
CENT_EXACT = Rounding("0.01", "EXACT")
CENT_UP = Rounding("0.01", "CEILING")


def make_case_a():
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), "BUY", "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-15", "2026-09-16", ("TOTAL_FEE",), ("total",))
    profile = FeeProfile(
        "fee-A@1", scope, "2026-09-15", "2026-09-16", "2026-09-14T18:00:00+08:00",
        ("TOTAL_FEE",), universe,
        (FeeLine("total", "TOTAL_FEE", Charge(("TOTAL_FEE",), Parameter("fee"), CENT_EXACT)),),
        (FeeParameter("fee", ("6.00", "8.00")),), CENT_EXACT,
    )
    subject = Subject("SYN-A", "SYNTHETIC", "SYNTHETIC_EQUITY", "CNY", "2026-09-15")
    context = FeeContext(
        "context-A@1", "SYN-ACCOUNT-A", "SYN-PROPOSAL-A", "subject-A@1", subject, "BUY", "100", "CNY",
        "1", "1", "2026-09-14T18:00:00+08:00", "SYNTHETIC_ONLY", "2000.00", "0",
    )
    request = BoundRequest(
        "bound-input-A@1", "SYN-PROPOSAL-A", "SYN-ACCOUNT-A", "1", "1", "subject-A@1", subject,
        "BUY", "100", "10.20", "2026-09-14T18:01:00+08:00",
        GridPriceDomain("10.00", "10.20", "0.01", "0"), ("rule-A@1",), "fee-A@1", "context-A@1",
        RuleProjection("subject-A@1", "BUY", "100", "1000", "100", "1.00", "10.20"),
        PriceModelProjection(("SYNTHETIC",)), CalendarProjection("2026-09-15"), CENT_EXACT, CENT_UP, (), POLICY,
        (("rule-A@1", "2026-09-14T18:00:00+08:00"),),
    )
    return request, profile, context


def make_case_d():
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), "SELL", "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-15", "2026-09-16", ("SYNTHETIC_TOTAL_FEE",), ("total",))
    expression = Sum((Fixed("2.00"), Scale("2", Round(GrossRate("0.01"), Rounding("0.01", "CEILING")))))
    profile = FeeProfile(
        "fee-D@1", scope, "2026-09-15", "2026-09-16", "2026-09-14T18:00:00+08:00",
        ("SYNTHETIC_TOTAL_FEE",), universe,
        (FeeLine("total", "SYNTHETIC_TOTAL_FEE", Charge(("SYNTHETIC_TOTAL_FEE",), expression, CENT_EXACT)),),
        (), CENT_EXACT,
    )
    subject = Subject("SYN-D", "SYNTHETIC", "SYNTHETIC_EQUITY", "CNY", "2026-09-15")
    context = FeeContext(
        "context-D@1", "SYN-ACCOUNT-D", "SYN-PROPOSAL-D", "subject-D@1", subject, "SELL", "1", "CNY",
        "1", "1", "2026-09-14T18:00:00+08:00", "SYNTHETIC_ONLY", "0.00", "1",
    )
    request = BoundRequest(
        "bound-input-D@1", "SYN-PROPOSAL-D", "SYN-ACCOUNT-D", "1", "1", "subject-D@1", subject,
        "SELL", "1", "1.00", "2026-09-14T18:01:00+08:00",
        ExplicitPriceDomain(("1.00", "1.01", "1.02")), ("rule-D@1",), "fee-D@1", "context-D@1",
        RuleProjection("subject-D@1", "SELL", "1", "1", "1", "1.00", "1.02"),
        PriceModelProjection(("SYNTHETIC",)), CalendarProjection("2026-09-15"), CENT_EXACT, CENT_UP, (), POLICY,
    )
    return request, profile, context


def test_case_a_full_domain_fee_and_buy_max_spend():
    request, profile, context = make_case_a()
    result = compute_resource_bound(request, profile, context)
    assert result.cash_required == Decimal("1028.00")
    assert result.shares_required == 0
    assert result.certificate is not None
    assert (result.certificate.price_count, result.certificate.parameter_assignment_count, result.certificate.evaluated_pair_count) == (21, 2, 42)
    assert result.certificate.witnesses[0].price == Decimal("10.20")
    actual = calculate_fee(profile, context, quantity="100", price="10.00", parameter_values={"fee": "6.00"}, policy=POLICY, gross_rounding=CENT_EXACT)
    assert actual.total == Decimal("6.00")
    assert Decimal("2000.00") - result.cash_required == Decimal("972.00")
    assert Decimal("2000.00") - Decimal("1000.00") - actual.total == Decimal("994.00")


def test_case_d_sell_worst_net_gap_and_conditional_cash_math():
    request, profile, context = make_case_d()
    result = compute_resource_bound(request, profile, context)
    assert result.cash_required == Decimal("1.03")
    assert result.shares_required == 1
    assert result.certificate is not None
    assert result.certificate.evaluated_pair_count == 3
    # Reproduce every declared point, rather than trusting only the extremum witness.
    gaps = []
    for price in ("1.00", "1.01", "1.02"):
        fee = calculate_fee(profile, context, quantity="1", price=price, parameter_values={}, policy=POLICY, gross_rounding=CENT_EXACT).total
        gaps.append(max(Decimal("0"), fee - Decimal(price)))
    assert gaps == [Decimal("1.02"), Decimal("1.03"), Decimal("1.02")]
    assert Decimal("1.00") + Decimal("1.01") - Decimal("2.04") == Decimal("-0.03")
    assert Decimal("2.00") + Decimal("1.01") - Decimal("2.04") == Decimal("0.97")


def test_case_c_reliable_fee_exceeds_the_old_case_a_bound_by_four():
    request, profile, context = make_case_a()
    old_bound = compute_resource_bound(request, profile, context)
    reliable_profile = replace(profile, parameters=(FeeParameter("fee", ("12.00",)),))
    new_bound = compute_resource_bound(request, reliable_profile, context)
    assert new_bound.cash_required == Decimal("1032.00")
    assert new_bound.cash_required - old_bound.cash_required == Decimal("4.00")


def test_quantum_is_numeric_and_fee_uses_the_same_rounded_gross_as_bound():
    assert round_money(Decimal("1.031"), "0.010", "CEILING", location="fixture") == Decimal("1.04")
    request, profile, context = make_case_a()
    profile = replace(
        profile,
        lines=(FeeLine("total", "TOTAL_FEE", Charge(("TOTAL_FEE",), GrossRate("1"), Rounding("0.01", "FLOOR"))),),
        parameters=(),
    )
    request = replace(
        request,
        price_domain=ExplicitPriceDomain(("0.01005",)),
        binding_limit="0.01005",
        rule=replace(request.rule, price_lower="0.01005", price_upper="0.01005"),
        gross_rounding=Rounding("0.01", "CEILING"),
    )
    result = compute_resource_bound(request, profile, context)
    assert result.certificate is not None
    witness = result.certificate.witnesses[0]
    assert (witness.gross, witness.fee, result.cash_required) == (Decimal("1.01"), Decimal("1.01"), Decimal("2.02"))


def test_expression_inputs_exceeding_scale_are_rejected_before_arithmetic():
    _, profile, _ = make_case_a()
    tiny = "0." + "0" * 399 + "1"
    profile = replace(
        profile,
        lines=(FeeLine("total", "TOTAL_FEE", Charge(("TOTAL_FEE",), Sum((Fixed("1.01"), Fixed(tiny))), CENT_UP)),),
        parameters=(),
    )
    with pytest.raises(IRValidationError, match="INPUT_LIMIT"):
        validate_fee_profile(profile, policy=POLICY)


def test_empty_fee_universe_cannot_be_interpreted_as_zero_fee():
    request, profile, context = make_case_a()
    empty = replace(profile, economic_fee_universe=(), universe=replace(profile.universe, required_economic_ids=()), lines=(), parameters=())
    with pytest.raises(IRValidationError, match="FEE_COMPOSITION_INCOMPLETE"):
        compute_resource_bound(request, empty, context)


def test_certificate_is_recomputed_and_claimed_matched_is_not_a_trust_root():
    request, profile, context = make_case_a()
    genuine = compute_resource_bound(request, profile, context)
    forged = replace(genuine, cash_required=Decimal("1.00"), claimed_verification="MATCHED")
    report = verify_resource_bound(request, profile, context, forged)
    assert report.status == "REJECTED"
    assert report.errors == ("BOUND_CERTIFICATE_INVALID",)
    with pytest.raises(IRValidationError, match="BOUND_CERTIFICATE_INVALID"):
        recompute_verified_resources(request, profile, context, forged)
    # Even a genuine candidate is recomputed at the acceptance call; its status field is ignored.
    verified = recompute_verified_resources(request, profile, context, replace(genuine, claimed_verification="MATCHED"))
    assert (verified.cash_required, verified.shares_required) == (Decimal("1028.00"), 0)
    assert verified.business_eligible is False


def test_no_domain_truncation_when_cartesian_budget_is_exceeded():
    request, profile, context = make_case_a()
    request = replace(request, computation_policy=replace(POLICY, max_pairs=41))
    result = compute_resource_bound(request, profile, context)
    assert result.result_kind == "NO_BOUND"
    assert result.cash_required is None and result.certificate is None
    assert result.errors == ("COMPUTATION_LIMIT",)
    huge = replace(
        request,
        price_domain=GridPriceDomain("0.01", "1000000.00", "0.01", "0"),
        binding_limit="1000000.00",
        rule=replace(request.rule, price_lower="0.01", price_upper="1000000.00"),
    )
    huge_result = compute_resource_bound(huge, profile, context)
    assert huge_result.result_kind == "NO_BOUND" and huge_result.certificate is None


def test_bound_math_is_independent_of_low_ambient_decimal_precision():
    request, profile, context = make_case_a()
    request = replace(
        request,
        binding_limit="123456.78",
        price_domain=GridPriceDomain("123456.76", "123456.78", "0.01", "0"),
        rule=replace(request.rule, price_lower="123456.76", price_upper="123456.78"),
    )
    with localcontext() as ambient:
        ambient.prec = 6
        result = compute_resource_bound(request, profile, context)
    assert result.cash_required == Decimal("12345686.00")
    assert result.certificate is not None and result.certificate.evaluated_pair_count == 6


@pytest.mark.parametrize("raw", [1.0, "1e2", "01", "+1", " 1", "-0", "NaN", "Infinity", ""])
def test_decimal_lexemes_reject_float_exponent_sign_and_noncanonical_forms(raw):
    with pytest.raises(IRValidationError, match="DECIMAL_INVALID"):
        decimal_value(raw, location="fixture")


def test_rounding_down_and_unsupported_context_fail_closed():
    request, profile, context = make_case_d()
    with pytest.raises(IRValidationError, match="ROUNDING_INVALID"):
        compute_resource_bound(replace(request, reserve_rounding=Rounding("0.01", "FLOOR")), profile, context)
    assert Decimal("1.031").quantize(Decimal("0.01"), rounding="ROUND_CEILING") == Decimal("1.04")
    with pytest.raises(IRValidationError, match="FEE_CONTEXT_UNSUPPORTED"):
        compute_resource_bound(request, profile, replace(context, obligation_refs=("obligation@1",)))


def test_fee_universe_unknown_missing_and_double_charge_are_rejected():
    _, profile, _ = make_case_a()
    with pytest.raises(IRValidationError, match="FEE_COMPOSITION_INCOMPLETE"):
        validate_fee_profile(replace(profile, economic_fee_universe=()))
    unknown = replace(profile, lines=(FeeLine("total", "TOTAL_FEE", Unknown(("rate",))),))
    with pytest.raises(IRValidationError, match="FEE_COMPOSITION_INCOMPLETE"):
        validate_fee_profile(unknown)
    duplicate = replace(profile, lines=profile.lines + (FeeLine("other", "OTHER", Charge(("TOTAL_FEE",), Fixed("1"), CENT_EXACT)),))
    with pytest.raises(IRValidationError, match="FEE_COMPOSITION_INCOMPLETE"):
        validate_fee_profile(duplicate)


def test_binding_time_and_subject_mismatch_are_rejected():
    request, profile, context = make_case_a()
    with pytest.raises(IRValidationError, match="BOUND_STALE"):
        compute_resource_bound(replace(request, knowledge_cutoff="2026-09-14T17:59:59+08:00"), profile, context)
    with pytest.raises(IRValidationError, match="SUBJECT_MISMATCH"):
        compute_resource_bound(request, profile, replace(context, subject_ref="subject-B@1"))
    with pytest.raises(IRValidationError, match="SUBJECT_MISMATCH"):
        calculate_fee(profile, context, quantity="200", price="10.00", parameter_values={"fee": "6.00"}, policy=POLICY, gross_rounding=CENT_EXACT)


def test_k1_local_import_does_not_accept_fake_http_or_parse_success_rows():
    mapping = {
        "subject_ref": "subject-A@1",
        "provider": {},
        "request": {
            "method": "LOCAL_IMPORT", "parameters": [], "parameter_fingerprint": {}, "authentication": "NONE",
            "credential_reference": None, "historical_response_ref": None, "request_evidence_ref": "source@1",
        },
        "transport": {
            "kind": "LOCAL_READ", "import_ref": "import@1", "read_at": "2026-09-14T18:00:00+08:00",
            "parsing": "PARSED", "format": "JSON", "content_shape": "NONEMPTY", "parse_error": None,
        },
        "raw_response_ref": "source@1", "cells": [], "envelope_times": [], "row_times": [], "coverage": {}, "checks": [],
    }
    validate_field_mapping(mapping)
    fake_http = deepcopy(mapping)
    fake_http["transport"] = {"kind": "RESPONSE", "http_status": 200, "business_code": None, "business_class": "SUCCESS", "collection_shape": "NONEMPTY", "request_id": None}
    with pytest.raises(IRValidationError, match="TRANSPORT_FACT_CONFLICT"):
        validate_field_mapping(fake_http)
    failed_parse = deepcopy(mapping)
    failed_parse["transport"].update(parsing="PARSE_FAILED", content_shape="UNKNOWN", parse_error="invalid JSON")
    failed_parse["cells"] = [{"status": "MAPPED", "normalized": {"value": "10"}}]
    with pytest.raises(IRValidationError, match="PARSE_FACT_CONFLICT"):
        validate_field_mapping(failed_parse)


def test_case_b_no_event_requires_closed_full_coverage_and_stays_evidence_only():
    interval = {"start": "2026-09-15T09:15:00+08:00", "end": "2026-09-15T09:30:00+08:00", "bounds": "[)"}
    evidence = {
        "subject_ref": "subject-B@1", "definition_ref": "definition@1", "mapping_refs": ["mapping-B@1"],
        "source_refs": ["source-B@1"], "calendar_ref": "calendar@1", "status_refs": ["status-B@1"],
        "times": {"published_at": None, "upstream_updated_at": None, "acquired_at": "2026-09-15T16:00:00+08:00", "available_at": "2026-09-15T16:00:01+08:00"},
        "revision": {},
        "coverage": {"applicable_intervals": [deepcopy(interval)], "covered_intervals": [deepcopy(interval)], "uncovered_intervals": [], "method": "WHOLE_DAY_STATUS", "closure_refs": ["status-B@1"], "contradiction_refs": [], "coverage_standard_ref": "standard@1"},
        "event": {"kind": "NO_EVENT", "proof_refs": ["status-B@1"]},
        "assessments": [{"use": "NO_EVENT", "outcome": "SUFFICIENT"}], "permitted_uses": ["NO_EVENT"],
        "license_basis_refs": [], "license_limitations": [],
    }
    validate_reference_event_evidence(evidence)
    incomplete = deepcopy(evidence)
    incomplete["coverage"]["covered_intervals"] = []
    with pytest.raises(IRValidationError, match="COVERAGE_INCOMPLETE"):
        validate_reference_event_evidence(incomplete)
    wrong_bounds = deepcopy(evidence)
    wrong_bounds["coverage"]["applicable_intervals"][0]["bounds"] = "[]"
    with pytest.raises(IRValidationError, match="COVERAGE_INCOMPLETE"):
        validate_reference_event_evidence(wrong_bounds)
    empty_applicable = deepcopy(evidence)
    empty_applicable["coverage"]["applicable_intervals"] = []
    empty_applicable["coverage"]["covered_intervals"] = []
    with pytest.raises(IRValidationError, match="COVERAGE_INCOMPLETE"):
        validate_reference_event_evidence(empty_applicable)


@pytest.mark.parametrize("precision", ["EXACT", "BOGUS"])
def test_occurred_exact_time_and_precision_are_validated(precision):
    interval = {"start": "2026-09-15T09:15:00+08:00", "end": "2026-09-15T09:30:00+08:00", "bounds": "[)"}
    evidence = {
        "subject_ref": "subject-A@1", "definition_ref": "definition@1", "mapping_refs": ["mapping-A@1"],
        "source_refs": ["source-A@1"], "calendar_ref": "calendar@1", "status_refs": ["status-A@1"],
        "times": {"published_at": None, "upstream_updated_at": None, "acquired_at": "2026-09-15T16:00:00+08:00", "available_at": "2026-09-15T16:00:01+08:00"},
        "revision": {},
        "coverage": {"applicable_intervals": [interval], "covered_intervals": [interval], "uncovered_intervals": [], "method": "TRADE_RECORDS", "closure_refs": [], "contradiction_refs": [], "coverage_standard_ref": "standard@1"},
        "event": {"kind": "OCCURRED", "raw_price": "10.00", "price_basis": "RAW", "precision": precision, "exact_at": "garbage"},
        "assessments": [{"use": "EVENT_EXISTENCE", "outcome": "SUFFICIENT"}], "permitted_uses": ["EVENT_EXISTENCE"],
        "license_basis_refs": [], "license_limitations": [],
    }
    with pytest.raises(IRValidationError, match="INSTANT_INVALID|STRUCTURE_INVALID"):
        validate_reference_event_evidence(evidence)


def test_registry_checks_fields_types_closure_time_world_cycles_and_synthetic_taint():
    payload = {
        "spec": "AQN-IR/0.1.1",
        "entries": [
            {"spec": "AQN-IR/0.1.1", "id": "source-shared@1", "type": "Source", "world": "SHARED", "available_at": "2026-09-14T18:00:00+08:00", "origin": "SYNTHETIC", "value": {"available_at": "2026-09-14T18:00:00+08:00", "supersedes": []}},
            {"spec": "AQN-IR/0.1.1", "id": "fee-A@1", "type": "FeeProfile", "world": "A", "available_at": "2026-09-14T18:01:00+08:00", "origin": "OBSERVED", "value": {"known_at": "2026-09-14T18:00:00+08:00", "source_refs": ["source-shared@1"]}},
        ],
    }
    registry = registry_from_dict(payload)
    result = validate_registry(registry, roots=("fee-A@1",), knowledge_cutoff="2026-09-14T18:01:00+08:00")
    assert not result.valid
    assert "fee-A@1" in result.synthetic_refs
    assert any(code.startswith("SYNTHETIC_WRAPPED_AS_OBSERVED") for code in result.errors)
    missing = payload | {"entries": payload["entries"] + [{"spec": "AQN-IR/0.1.1", "id": "method-A@1", "type": "MethodSpec", "world": "A", "available_at": "2026-09-14T18:02:00+08:00", "origin": "SYNTHETIC", "value": {"source_refs": ["missing@1"]}}]}
    errors = validate_registry(registry_from_dict(missing), roots=("method-A@1",), knowledge_cutoff="2026-09-14T18:01:00+08:00").errors
    assert any(code.startswith("MISSING_REF") for code in errors)
    assert any(code.startswith("AFTER_KNOWLEDGE_CUTOFF") for code in errors)
    cyclic = payload | {"entries": [payload["entries"][0] | {"value": {"available_at": "2026-09-14T18:00:00+08:00", "supersedes": ["source-shared@1"]}}]}
    assert any(code.startswith("REFERENCE_CYCLE") for code in validate_registry(registry_from_dict(cyclic)).errors)
    hidden = deepcopy(payload)
    hidden["entries"][1]["value"]["unregistered_ref"] = "source-shared@1"
    assert any(code.startswith("REF_FIELD_UNSUPPORTED") for code in validate_registry(registry_from_dict(hidden)).errors)
    raw = deepcopy(payload)
    raw["entries"][0]["value"]["content"] = {"unregistered_ref": "not-an-executable-reference"}
    assert not any(code.startswith("REF_FIELD_UNSUPPORTED") for code in validate_registry(registry_from_dict(raw)).errors)
    nested_late = deepcopy(payload)
    nested_late["entries"][1]["type"] = "ReferenceEventEvidence"
    nested_late["entries"][1]["value"]["times"] = {"available_at": "2026-09-14T18:01:01+08:00"}
    assert any(code.startswith("TIME_AFTER_ENVELOPE") for code in validate_registry(registry_from_dict(nested_late)).errors)
    non_string_ref = deepcopy(payload)
    non_string_ref["entries"][1]["value"]["evidence_refs"] = [123]
    assert any(code.startswith("REF_INVALID") for code in validate_registry(registry_from_dict(non_string_ref)).errors)


def test_registry_parser_rejects_unknown_envelope_fields():
    with pytest.raises(ValueError, match="unknown envelope fields"):
        registry_from_dict({"spec": "AQN-IR/0.1.1", "entries": [{"spec": "AQN-IR/0.1.1", "id": "x@1", "type": "Source", "world": "A", "available_at": "2026-01-01T00:00:00Z", "origin": "SYNTHETIC", "value": {}, "extra": 1}]})
