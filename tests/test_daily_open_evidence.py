"""Offline checks for bounded daily-open evidence DTO assembly."""

from dataclasses import replace
import hashlib

import pytest

from aq_next.execution.daily_open_evidence import (
    DailyOpenEvidenceError,
    build_daily_open_event_evidence,
    build_daily_open_status_evidence,
)
from aq_next.persistence.ledger import (
    PAPER_DAILY_OPEN_CLOSEOUT,
    canonical,
)
from test_daily_open_policy_contract import _daily, _terms
from test_daily_open_simulation import CALENDAR, _at, _bar, _clock


def _event_terms(*, target_date: str, knowledge_cutoff: str, decision_at: str):
    return replace(
        _terms("BUY"),
        target_date=target_date,
        knowledge_cutoff=knowledge_cutoff,
        decision_at=decision_at,
        simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
    )


def _normal_terms():
    return _event_terms(
        target_date="2026-11-06",
        knowledge_cutoff="2026-11-05T15:40:00+08:00",
        decision_at="2026-11-05T16:00:00+08:00",
    )


def _weekend_terms():
    return _event_terms(
        target_date="2026-11-09",
        knowledge_cutoff="2026-11-08T19:00:00+08:00",
        decision_at="2026-11-08T19:01:00+08:00",
    )


def test_event_binds_original_policy_bar_and_exact_cent_open_price():
    policy = _daily()
    bar = _bar(
        provider_contract_id="controlled-daily-source/1",
        received_at=_at("2026-11-06T15:35:00+08:00"),
    )
    terms = _normal_terms()
    observed = _clock(
        lower="2026-11-06T15:36:00+08:00",
        upper="2026-11-06T15:36:01+08:00",
    )

    evidence = build_daily_open_event_evidence(
        bar=bar,
        terms=terms,
        policy=policy,
        trading_days=CALENDAR,
        observed_at=observed,
    )
    policy.validate_event(terms, evidence)

    assert evidence["kind"] == "EVENT"
    assert evidence["origin"] == "OBSERVED_FREE"
    assert evidence["definition"] == "PAPER_SIMULATED_DAILY_OPEN"
    assert evidence["liquidity_basis"] == "PAPER_SIMULATED_DAILY_OPEN"
    assert evidence["price_basis"] == "RAW"
    assert evidence["price"] == "10.00"
    assert evidence["simulation_quantity"] == 100
    assert evidence["occurred_at"] == "2026-11-06T09:30:00+08:00"
    assert evidence["available_at"] == "2026-11-06T15:35:00+08:00"
    assert evidence["daily_bar"] == bar.as_dict()
    assert evidence["execution_policy_digest"] == hashlib.sha256(
        canonical(policy.manifest()).encode("utf-8")
    ).hexdigest()


def test_weekend_cutoff_uses_completed_friday_window_for_next_open_event():
    policy = _daily()
    bar = _bar(
        trading_day="2026-11-09",
        provider_contract_id="controlled-daily-source/1",
        received_at=_at("2026-11-09T15:35:00+08:00"),
    )
    terms = _weekend_terms()
    observed = _clock(
        lower="2026-11-09T15:36:00+08:00",
        upper="2026-11-09T15:36:01+08:00",
    )

    evidence = build_daily_open_event_evidence(
        bar=bar,
        terms=terms,
        policy=policy,
        trading_days=CALENDAR,
        observed_at=observed,
    )
    policy.validate_event(terms, evidence)

    assert evidence["target_date"] == "2026-11-09"
    assert evidence["occurred_at"] == "2026-11-09T09:30:00+08:00"
    assert evidence["available_at"] == "2026-11-09T15:35:00+08:00"


def test_late_actual_receipt_keeps_real_available_time_for_d012():
    policy = _daily()
    bar = _bar(
        trading_day="2026-11-09",
        provider_contract_id="controlled-daily-source/1",
        received_at=_at("2026-11-10T09:00:00+08:00"),
    )
    terms = _weekend_terms()
    observed = _clock(
        lower="2026-11-10T10:00:00+08:00",
        upper="2026-11-10T10:00:01+08:00",
    )

    evidence = build_daily_open_event_evidence(
        bar=bar,
        terms=terms,
        policy=policy,
        trading_days=CALENDAR,
        observed_at=observed,
    )
    policy.validate_event(terms, evidence)

    assert evidence["available_at"] == "2026-11-10T09:00:00+08:00"
    assert evidence["occurred_at"] == "2026-11-09T09:30:00+08:00"


@pytest.mark.parametrize(
    ("case", "expected_code"),
    [
        ("incomplete", "DAILY_BAR_INCOMPLETE"),
        ("future", "DAILY_BAR_RECEIVED_AFTER_OBSERVED"),
        ("source", "SOURCE_CONTRACT_MISMATCH"),
        ("observed", "OBSERVED_CLOCK_INVALID"),
    ],
)
def test_event_rejects_incomplete_future_wrong_source_or_bad_clock(
    case: str, expected_code: str
):
    policy = _daily()
    terms = _normal_terms()
    if case == "incomplete":
        bar = _bar(
            provider_contract_id="controlled-daily-source/1",
            daily_bar_complete=False,
        )
        observed = _clock()
    elif case == "future":
        bar = _bar(
            provider_contract_id="controlled-daily-source/1",
            received_at=_at("2026-11-06T15:36:00+08:00"),
        )
        observed = _clock(
            lower="2026-11-06T15:35:00+08:00",
            upper="2026-11-06T15:35:01+08:00",
        )
    elif case == "source":
        bar = _bar(provider_contract_id="provider-b")
        observed = _clock()
    else:
        bar = _bar(provider_contract_id="controlled-daily-source/1")
        observed = object()

    with pytest.raises(DailyOpenEvidenceError) as raised:
        build_daily_open_event_evidence(
            bar=bar,  # type: ignore[arg-type]
            terms=terms,
            policy=policy,
            trading_days=CALENDAR,
            observed_at=observed,  # type: ignore[arg-type]
        )
    assert raised.value.code == expected_code


@pytest.mark.parametrize(
    ("kind", "code"),
    [
        ("MISSING", "DAILY_BAR_NOT_OBSERVED"),
        ("CONFLICT", "CALENDAR_SOURCE_CONFLICT"),
    ],
)
def test_status_keeps_unknown_boundary_and_passes_original_policy(
    kind: str, code: str
):
    policy = _daily()
    terms = _terms("BUY")
    observed = _clock(
        lower="2026-11-04T15:36:00+08:00",
        upper="2026-11-04T15:36:01+08:00",
    )

    evidence = build_daily_open_status_evidence(
        terms=terms,
        policy=policy,
        observed_at=observed,
        kind=kind,
        code=code,
    )
    policy.validate_event(terms, evidence)

    assert evidence["kind"] == kind
    assert evidence["origin"] == "OBSERVED_FREE"
    assert evidence["definition"] == "LOCAL_DAILY_EVIDENCE_STATUS"
    assert evidence["code"] == code
    assert evidence["available_at"] == observed.lower.isoformat()
    assert evidence["instrument_id"] == "CN.SH.600000"
    assert evidence["target_date"] == terms.target_date
    forbidden = {
        "daily_bar",
        "simulation_quantity",
        "price",
        "fee_resolution",
        "source_provider_contract_id",
        "liquidity_basis",
    }
    assert forbidden.isdisjoint(evidence)


@pytest.mark.parametrize(
    ("overrides", "expected_code"),
    [
        ({"kind": "NO_EVENT"}, "STATUS_KIND_INVALID"),
        ({"code": "not stable"}, "STATUS_CODE_INVALID"),
        ({"observed_at": _clock(origin="   ")}, "OBSERVED_CLOCK_INVALID"),
        ({"observed_at": object()}, "OBSERVED_CLOCK_INVALID"),
    ],
)
def test_status_rejects_unbounded_codes_and_invalid_local_clocks(
    overrides: dict, expected_code: str
):
    values = {
        "terms": _terms("BUY"),
        "policy": _daily(),
        "observed_at": _clock(),
        "kind": "MISSING",
        "code": "DAILY_BAR_NOT_OBSERVED",
    }
    values.update(overrides)

    with pytest.raises(DailyOpenEvidenceError) as raised:
        build_daily_open_status_evidence(**values)  # type: ignore[arg-type]
    assert raised.value.code == expected_code