from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from decimal import InvalidOperation, localcontext

import pytest

from aq_next.execution.credit_execution import digest, make_credit_price_floor_evidence
from aq_next.execution.credit_paper_fill import (
    CreditPaperBarFillPolicy,
    CreditPaperFillError,
    credit_paper_bar_fill_policy,
    credit_paper_minute_bar_from_record,
    make_credit_paper_minute_bar,
    project_credit_paper_bar_fill,
)
from test_credit_execution import _binding


def _bar(*, start="2026-09-23T10:06:00+08:00", close="10.00", volume=1000,
         provider="CONTROLLED-BARS@1", payload="a", available=None, row=None):
    end_minute = int(start[14:16]) + 1
    default_available = f"2026-09-23T10:{end_minute:02d}:00+08:00"
    return make_credit_paper_minute_bar(
        instrument_id="CN.SH.600000", target_date="2026-09-23",
        bar_start=start, open="9.90", high=max(close, "10.10"),
        low="9.80", close=close, volume=volume,
        source_provider=provider,
        source_record_id=row or f"bar-{start[11:16]}",
        source_payload_sha256=payload * 64,
        available_at=available or default_available,
    ).record()


def _request(binding, **overrides):
    floor_record = None
    if binding.execution_policy.simulation_closeout_policy_id:
        floor_record = make_credit_price_floor_evidence(
            binding,
            source_provider="CONTROLLED-FLOOR@1",
            source_record_id="floor-1",
            source_payload_sha256="b" * 64,
            instrument_id="CN.SH.600000",
            target_date="2026-09-23",
            occurred_at="2026-09-23T10:04:00+08:00",
            available_at="2026-09-23T10:04:30+08:00",
            price="9.00",
            basis="PAPER_SIMULATED_BAR_CLOSE",
        ).record()
    args = {
        "binding": binding,
        "policy": credit_paper_bar_fill_policy(),
        "account_scope_id": "PAPER-ACCOUNT-1",
        "order_id": "ORDER-1",
        "business_type": "SHORT_SELL",
        "instrument_id": "CN.SH.600000",
        "target_date": "2026-09-23",
        "quantity": 100,
        "limit_price": "9.50",
        "accepted_at": "2026-09-23T10:05:00+08:00",
        "accepted_price_floor_record": floor_record,
        "observation_cutoff": "2026-09-23T10:09:00+08:00",
        "observed_at": "2026-09-23T10:09:01+08:00",
        "bar_records": (_bar(), _bar(
            start="2026-09-23T10:07:00+08:00", close="12.00",
            row="bar-10:07", payload="c",
        )),
    }
    args.update(overrides)
    return args


def test_first_complete_post_acceptance_bar_projects_candidate_and_separate_capacity():
    binding, _ = _binding(simulated=True)
    result = project_credit_paper_bar_fill(**_request(binding))

    assert result.status == "SIMULATED_FILL_CANDIDATE"
    assert result.reason_code == "PAPER_BAR_LIMIT_AND_CAPACITY_MET"
    assert result.qualification == "OFFLINE_NON_AUTHORITATIVE_PROJECTION"
    assert result.bar.bar_start == "2026-09-23T10:06:00+08:00"
    assert result.gross_amount == "1000.00"
    assert result.capacity_total == 1000
    assert result.capacity_remaining_before == 1000
    assert result.proposed_claim.capacity_used == 100


def test_short_requires_accepted_price_floor_and_does_not_raise_or_clamp_fill_price():
    binding, _ = _binding(simulated=True)
    args = _request(binding, accepted_price_floor_record=None)
    with pytest.raises(CreditPaperFillError, match="SHORT_PRICE_FLOOR_REQUIRED"):
        project_credit_paper_bar_fill(**args)

    args = _request(binding, limit_price="10.01")
    result = project_credit_paper_bar_fill(**args)
    assert result.status == "NO_FILL"
    assert result.reason_code == "FIRST_BAR_LIMIT_NOT_MET"
    assert result.bar.close == "10.00"


def test_only_first_eligible_bar_decides_even_when_a_later_bar_would_fill():
    binding, _ = _binding(simulated=True)
    first = _bar(close="10.00")
    later = _bar(
        start="2026-09-23T10:07:00+08:00", close="13.00",
        row="bar-10:07", payload="c",
    )
    result = project_credit_paper_bar_fill(**_request(
        binding, limit_price="12.00", bar_records=(first, later),
    ))
    assert result.status == "NO_FILL"
    assert result.bar.bar_start == "2026-09-23T10:06:00+08:00"


def test_no_fill_claim_pins_zero_capacity_and_rejects_a_later_revision():
    binding, _ = _binding(simulated=True)
    no_fill = project_credit_paper_bar_fill(**_request(binding, limit_price="12.00"))
    assert no_fill.status == "NO_FILL"
    assert no_fill.proposed_claim.capacity_used == 0
    repeated = project_credit_paper_bar_fill(**_request(
        binding, limit_price="12.00", prior_claims=(no_fill.proposed_claim,),
    ))
    assert repeated.status == "NO_FILL"
    assert repeated.reason_code == "IDEMPOTENT_EXISTING_CLAIM"
    with pytest.raises(CreditPaperFillError, match="SLOT_REVISION_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            binding, limit_price="12.00", bar_records=(_bar(volume=1200, payload="d"),),
            prior_claims=(no_fill.proposed_claim,),
        ))


def test_zero_use_no_fill_claim_does_not_consume_shared_bar_capacity():
    binding, _ = _binding(simulated=True)
    no_fill = project_credit_paper_bar_fill(**_request(binding, limit_price="12.00"))
    second = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-2", prior_claims=(no_fill.proposed_claim,),
    ))
    assert second.status == "SIMULATED_FILL_CANDIDATE"
    assert second.capacity_used_before == 0


def test_buy_to_return_uses_close_and_shared_slot_capacity_without_short_floor():
    binding, _ = _binding(simulated=True)
    shared_bar = _bar(volume=150)
    first = project_credit_paper_bar_fill(**_request(
        binding, bar_records=(shared_bar,),
    ))
    returned = project_credit_paper_bar_fill(**_request(
        binding,
        order_id="ORDER-2",
        business_type="BUY_TO_RETURN",
        accepted_price_floor_record=None,
        quantity=100,
        limit_price="10.00",
        bar_records=(shared_bar,),
        prior_claims=(first.proposed_claim,),
    ))
    assert returned.status == "BLOCKED"
    assert returned.reason_code == "SIMULATED_BAR_CAPACITY_INSUFFICIENT"
    assert returned.capacity_used_before == 100
    assert returned.capacity_remaining_before == 50


def test_repeated_order_is_idempotent_and_same_order_terms_cannot_change():
    binding, _ = _binding(simulated=True)
    first = project_credit_paper_bar_fill(**_request(binding))
    repeated = project_credit_paper_bar_fill(**_request(
        binding, prior_claims=(first.proposed_claim,),
    ))
    assert repeated.reason_code == "IDEMPOTENT_EXISTING_CLAIM"
    assert repeated.proposed_claim == first.proposed_claim
    with pytest.raises(CreditPaperFillError, match="CLAIM_ID_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            binding, limit_price="9.60", prior_claims=(first.proposed_claim,),
        ))
    replacement_floor = make_credit_price_floor_evidence(
        binding,
        source_provider="CONTROLLED-OTHER-FLOOR@1",
        source_record_id="floor-2",
        source_payload_sha256="c" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:04:00+08:00",
        available_at="2026-09-23T10:04:45+08:00",
        price="9.40",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    ).record()
    with pytest.raises(CreditPaperFillError, match="CLAIM_ID_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            binding,
            accepted_price_floor_record=replacement_floor,
            prior_claims=(first.proposed_claim,),
        ))


def test_idempotent_replay_rejects_cross_direction_overdraw_but_deduplicates_same_claim():
    binding, _ = _binding(simulated=True)
    bar = _bar(volume=150)
    first = project_credit_paper_bar_fill(**_request(
        binding, bar_records=(bar,),
    ))
    other_direction = project_credit_paper_bar_fill(**_request(
        binding,
        order_id="ORDER-2",
        business_type="BUY_TO_RETURN",
        accepted_price_floor_record=None,
        limit_price="10.00",
        bar_records=(bar,),
    ))
    assert first.status == other_direction.status == "SIMULATED_FILL_CANDIDATE"

    with pytest.raises(CreditPaperFillError, match="CAPACITY_OVERDRAWN"):
        project_credit_paper_bar_fill(**_request(
            binding,
            bar_records=(bar,),
            prior_claims=(first.proposed_claim, other_direction.proposed_claim),
        ))

    full_bar = _bar(volume=200)
    full_bar_order = project_credit_paper_bar_fill(**_request(
        binding,
        order_id="ORDER-3",
        business_type="BUY_TO_RETURN",
        accepted_price_floor_record=None,
        limit_price="10.00",
        bar_records=(full_bar,),
    ))
    full_bar_first = project_credit_paper_bar_fill(**_request(
        binding, bar_records=(full_bar,),
    ))
    exact = project_credit_paper_bar_fill(**_request(
        binding,
        bar_records=(full_bar,),
        prior_claims=(full_bar_first.proposed_claim, full_bar_order.proposed_claim),
    ))
    assert exact.reason_code == "IDEMPOTENT_EXISTING_CLAIM"
    assert exact.capacity_total == 200
    assert exact.capacity_used_before == 100
    assert exact.capacity_remaining_before == 100

    duplicate = project_credit_paper_bar_fill(**_request(
        binding,
        bar_records=(full_bar,),
        prior_claims=(full_bar_first.proposed_claim, full_bar_first.proposed_claim),
    ))
    assert duplicate.reason_code == "IDEMPOTENT_EXISTING_CLAIM"
    assert duplicate.capacity_total == 200
    assert duplicate.capacity_used_before == 0
    assert duplicate.proposed_claim == full_bar_first.proposed_claim


def test_no_fill_and_capacity_block_idempotent_replay_reject_overdrawn_history():
    binding, _ = _binding(simulated=True)
    bar = _bar(volume=150)
    no_fill = project_credit_paper_bar_fill(**_request(
        binding, limit_price="12.00", bar_records=(bar,),
    ))
    first_candidate = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-2", bar_records=(bar,),
    ))
    second_candidate = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-3", business_type="BUY_TO_RETURN",
        accepted_price_floor_record=None, limit_price="10.00", bar_records=(bar,),
    ))
    assert no_fill.status == "NO_FILL"

    with pytest.raises(CreditPaperFillError, match="CAPACITY_OVERDRAWN"):
        project_credit_paper_bar_fill(**_request(
            binding, limit_price="12.00", bar_records=(bar,),
            prior_claims=(no_fill.proposed_claim, first_candidate.proposed_claim,
                          second_candidate.proposed_claim),
        ))

    blocked_candidate = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-4", bar_records=(bar,),
    ))
    blocked = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-5", bar_records=(bar,),
        prior_claims=(blocked_candidate.proposed_claim,),
    ))
    extra_candidate = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-6", business_type="BUY_TO_RETURN",
        accepted_price_floor_record=None, limit_price="10.00", bar_records=(bar,),
    ))
    assert blocked.status == "BLOCKED"

    with pytest.raises(CreditPaperFillError, match="CAPACITY_OVERDRAWN"):
        project_credit_paper_bar_fill(**_request(
            binding, order_id="ORDER-5", bar_records=(bar,),
            prior_claims=(blocked_candidate.proposed_claim, blocked.proposed_claim,
                          extra_candidate.proposed_claim),
        ))


def test_gross_amount_is_independent_of_callers_decimal_context():
    binding, _ = _binding(simulated=True)
    expected = project_credit_paper_bar_fill(**_request(binding))
    assert expected.gross_amount == "1000.00"

    with localcontext() as context:
        context.prec = 5
        low_precision = project_credit_paper_bar_fill(**_request(binding))
        assert context.prec == 5
    assert low_precision.gross_amount == expected.gross_amount
    assert low_precision.status == expected.status

    with localcontext() as context:
        context.prec = 5
        context.traps[InvalidOperation] = False
        disabled_trap = project_credit_paper_bar_fill(**_request(binding))
        assert context.prec == 5
        assert context.traps[InvalidOperation] is False
    assert disabled_trap.gross_amount == expected.gross_amount
    assert disabled_trap.status == expected.status


def test_same_order_cannot_reuse_a_claim_under_a_different_execution_binding():
    binding, _ = _binding(simulated=True)
    first = project_credit_paper_bar_fill(**_request(binding))
    other_binding = replace(binding, calendar_id="CONTROLLED-CALENDAR-OTHER@1")
    other_floor = make_credit_price_floor_evidence(
        other_binding,
        source_provider="CONTROLLED-FLOOR@1",
        source_record_id="floor-other-binding",
        source_payload_sha256="d" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:04:00+08:00",
        available_at="2026-09-23T10:04:30+08:00",
        price="9.00",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    ).record()
    with pytest.raises(CreditPaperFillError, match="CLAIM_ID_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            other_binding,
            accepted_price_floor_record=other_floor,
            prior_claims=(first.proposed_claim,),
        ))


def test_modified_prior_claim_is_rejected_before_counting_capacity():
    binding, _ = _binding(simulated=True)
    first = project_credit_paper_bar_fill(**_request(binding))
    tampered = first.proposed_claim
    object.__setattr__(tampered, "requested_quantity", 200)
    object.__setattr__(tampered, "capacity_used", 200)
    with pytest.raises(CreditPaperFillError, match="CLAIM_DIGEST_MISMATCH"):
        project_credit_paper_bar_fill(**_request(
            binding, order_id="ORDER-2", prior_claims=(tampered,),
        ))


def test_duplicate_refetch_keeps_slot_and_market_facts_but_changes_observation():
    binding, _ = _binding(simulated=True)
    original = _bar()
    refetch = _bar(
        start="2026-09-23T10:06:00+0800",
        available="2026-09-23T10:07:30+08:00",
    )
    first = project_credit_paper_bar_fill(**_request(binding, bar_records=(original,)))
    second = project_credit_paper_bar_fill(**_request(
        binding, order_id="ORDER-2", bar_records=(refetch,),
        prior_claims=(first.proposed_claim,),
    ))
    assert first.slot_id == second.slot_id
    assert first.market_facts_digest == second.market_facts_digest
    assert first.observation_id != second.observation_id
    assert second.capacity_used_before == 100
    assert second.capacity_remaining_before == 900


def test_changed_volume_or_source_in_same_slot_cannot_mint_new_capacity():
    binding, _ = _binding(simulated=True)
    first = project_credit_paper_bar_fill(**_request(binding))
    changed = _bar(volume=1200, payload="d")
    with pytest.raises(CreditPaperFillError, match="SLOT_REVISION_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            binding, order_id="ORDER-2", bar_records=(changed,),
            prior_claims=(first.proposed_claim,),
        ))
    switched = _bar(provider="CONTROLLED-OTHER@1", payload="e")
    with pytest.raises(CreditPaperFillError, match="SLOT_REVISION_CONFLICT"):
        project_credit_paper_bar_fill(**_request(
            binding, order_id="ORDER-2", bar_records=(switched,),
            prior_claims=(first.proposed_claim,),
        ))


def test_acceptance_inside_bar_excludes_that_bar_and_first_later_bar_is_used():
    binding, _ = _binding(simulated=True)
    result = project_credit_paper_bar_fill(**_request(
        binding,
        accepted_at="2026-09-23T10:06:30+08:00",
        bar_records=(_bar(), _bar(
            start="2026-09-23T10:07:00+08:00", close="11.00",
            row="bar-10:07", payload="c",
        )),
    ))
    assert result.bar.bar_start == "2026-09-23T10:07:00+08:00"


def test_exact_bar_start_acceptance_is_strict_and_a_missing_first_bar_blocks():
    binding, _ = _binding(simulated=True)
    exact_boundary = project_credit_paper_bar_fill(**_request(
        binding,
        accepted_at="2026-09-23T10:06:00+08:00",
        bar_records=(_bar(), _bar(
            start="2026-09-23T10:07:00+08:00", close="11.00",
            row="bar-10:07", payload="c",
        )),
    ))
    assert exact_boundary.bar.bar_start == "2026-09-23T10:07:00+08:00"

    missing = project_credit_paper_bar_fill(**_request(
        binding,
        bar_records=(_bar(
            start="2026-09-23T10:07:00+08:00", close="12.00",
            row="bar-10:07", payload="c",
        ),),
    ))
    assert missing.status == "BLOCKED"
    assert missing.reason_code == "FIRST_POST_ACCEPTANCE_BAR_MISSING"
    assert missing.bar is None


def test_first_post_acceptance_bar_skips_only_non_trading_lunch_minutes():
    binding, _ = _binding(simulated=True)
    after_lunch = _bar(
        start="2026-09-23T13:00:00+08:00", close="10.00",
        row="bar-13:00", payload="f", available="2026-09-23T13:01:00+08:00",
    )
    result = project_credit_paper_bar_fill(**_request(
        binding,
        accepted_at="2026-09-23T11:29:30+08:00",
        observation_cutoff="2026-09-23T13:02:00+08:00",
        observed_at="2026-09-23T13:02:01+08:00",
        bar_records=(after_lunch,),
    ))
    assert result.status == "SIMULATED_FILL_CANDIDATE"
    assert result.bar.bar_start == "2026-09-23T13:00:00+08:00"


def test_first_bar_unavailable_by_cutoff_blocks_instead_of_skipping_ahead():
    binding, _ = _binding(simulated=True)
    first_late = _bar(available="2026-09-23T10:08:00+08:00")
    later = _bar(
        start="2026-09-23T10:07:00+08:00", close="12.00",
        row="bar-10:07", payload="c", available="2026-09-23T10:08:30+08:00",
    )
    result = project_credit_paper_bar_fill(**_request(
        binding, observation_cutoff="2026-09-23T10:07:30+08:00",
        observed_at="2026-09-23T10:07:31+08:00",
        bar_records=(first_late, later),
    ))
    assert result.status == "BLOCKED"
    assert result.reason_code == "FIRST_BAR_NOT_YET_OBSERVABLE"
    assert result.bar.bar_start == "2026-09-23T10:06:00+08:00"


def test_insufficient_volume_is_blocked_without_partial_allocation():
    binding, _ = _binding(simulated=True)
    result = project_credit_paper_bar_fill(**_request(
        binding, bar_records=(_bar(volume=99),),
    ))
    assert result.status == "BLOCKED"
    assert result.reason_code == "SIMULATED_BAR_CAPACITY_INSUFFICIENT"
    assert result.proposed_claim.capacity_used == 0


def test_conflicting_duplicate_interval_is_rejected_instead_of_picking_a_revision():
    binding, _ = _binding(simulated=True)
    one = _bar()
    two = _bar(provider="CONTROLLED-OTHER@1", payload="d")
    with pytest.raises(CreditPaperFillError, match="SLOT_REVISION_CONFLICT"):
        project_credit_paper_bar_fill(**_request(binding, bar_records=(one, two)))


def test_bar_record_rejects_unknown_time_semantics_and_unadjusted_source_claim_changes():
    good = _bar()
    payload = deepcopy(good)
    payload["timestamp_semantics"] = "UNKNOWN"
    payload["evidence_id"] = digest({key: value for key, value in payload.items() if key != "evidence_id"})
    with pytest.raises(CreditPaperFillError, match="VALUE_INVALID"):
        credit_paper_minute_bar_from_record(payload)

    adjusted = deepcopy(good)
    adjusted["adjustment"] = "QFQ"
    adjusted["evidence_id"] = digest({key: value for key, value in adjusted.items() if key != "evidence_id"})
    with pytest.raises(CreditPaperFillError, match="VALUE_INVALID"):
        credit_paper_minute_bar_from_record(adjusted)


def test_policy_rejects_numeric_substitutes_and_price_floor_is_not_a_fill_bar():
    with pytest.raises(CreditPaperFillError, match="POLICY_INVALID"):
        CreditPaperBarFillPolicy(bar_seconds=60.0)
    with pytest.raises(CreditPaperFillError, match="POLICY_INVALID"):
        CreditPaperBarFillPolicy(bar_seconds=True)

    binding, _ = _binding(simulated=True)
    floor = _request(binding)["accepted_price_floor_record"]
    with pytest.raises(CreditPaperFillError, match="BAR_SCHEMA_INVALID"):
        credit_paper_minute_bar_from_record(floor)


def test_zero_volume_bar_cannot_allocate_capacity_and_wrong_timezone_is_rejected():
    binding, _ = _binding(simulated=True)
    zero = _bar(volume=0)
    result = project_credit_paper_bar_fill(**_request(binding, bar_records=(zero,)))
    assert result.status == "BLOCKED"
    assert result.reason_code == "SIMULATED_BAR_CAPACITY_INSUFFICIENT"
    with pytest.raises(CreditPaperFillError, match="BAR_TIME_INVALID"):
        make_credit_paper_minute_bar(
            instrument_id="CN.SH.600000", target_date="2026-09-23",
            bar_start="2026-09-23T02:06:00+00:00", open="9.90", high="10.10",
            low="9.80", close="10.00", volume=1000,
            source_provider="CONTROLLED-BARS@1", source_record_id="utc-bar",
            source_payload_sha256="f" * 64,
            available_at="2026-09-23T02:07:00+00:00",
        )


def test_cash_or_unconfigured_policy_does_not_implicitly_enable_credit_bar_projection():
    binding, _ = _binding(simulated=False)
    with pytest.raises(CreditPaperFillError, match="SIMULATION_POLICY_REQUIRED"):
        project_credit_paper_bar_fill(**_request(
            binding, accepted_price_floor_record=None,
        ))
