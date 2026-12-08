"""CONTROLLED/data-only tests for the pure daily listing-age validator.

No fixture here represents a source owner, READY state, model, execution
capability, or order write.
"""

from __future__ import annotations

from datetime import datetime
from types import MappingProxyType

import pytest

from aq_next.execution.daily_listing_age import validate_daily_listing_age
from aq_next.persistence.ledger import ClockReading, LedgerError


SCHEMA = "AQN-DAILY-LISTING-AGE/1"
INSTRUMENT = "CN.SH.600000"
SOURCE_IDENTITY = "CONTROLLED_DATA_ONLY_LISTING_FIXTURE"
RESPONSE_DIGEST = "a" * 64


def _instant(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _reading(at: datetime) -> ClockReading:
    return ClockReading(at, at, "CONTROLLED_DATA_ONLY_CLOCK_FIXTURE")


def _facts(
    *,
    listing_date: str = "2020-01-01",
    observed_at: str | None = None,
    instrument_id: str = INSTRUMENT,
) -> dict[str, object]:
    # CONTROLLED/data-only: these bytes and identity strings carry no source
    # authority, historical PIT, READY state, or order-write effect.
    return {
        "schema": SCHEMA,
        "instrument_id": instrument_id,
        "listing_date": listing_date,
        "observed_at": observed_at,
        "source_identity": SOURCE_IDENTITY,
        "response_digest": RESPONSE_DIGEST,
    }


def _validate(
    facts,
    *,
    target_date: str,
    months: int = 1,
    cutoff: str = "2026-06-29T16:00:00+08:00",
    decision: str = "2026-06-29T16:00:00+08:00",
    observed_at: str | None = None,
    reading_at: str = "2026-06-29T16:00:00+08:00",
    instrument_id: str = INSTRUMENT,
):
    if observed_at is not None and isinstance(facts, dict):
        facts = {**facts, "observed_at": observed_at}
    return validate_daily_listing_age(
        facts,
        instrument_id=instrument_id,
        target_date=target_date,
        minimum_listing_calendar_months=months,
        knowledge_cutoff=cutoff,
        decision_at=decision,
        reading=_reading(_instant(reading_at)),
    )


@pytest.mark.parametrize(
    ("listing_date", "months", "target_date", "expected_code"),
    (
        ("2026-01-31", 1, "2026-02-27", "NEW_LISTING_CALENDAR_AGE_NOT_MET"),
        ("2026-01-31", 1, "2026-02-28", None),
        ("2024-02-29", 12, "2025-02-27", "NEW_LISTING_CALENDAR_AGE_NOT_MET"),
        ("2024-02-29", 12, "2025-02-28", None),
    ),
)
def test_calendar_month_maturity_boundaries(
    listing_date: str,
    months: int,
    target_date: str,
    expected_code: str | None,
) -> None:
    observed_day = "2024-03-01" if listing_date.startswith("2024-") else "2026-01-01"
    facts = _facts(
        listing_date=listing_date,
        observed_at=f"{observed_day}T09:30:00+08:00",
    )
    cutoff = f"{target_date}T16:00:00+08:00"
    kwargs = dict(
        target_date=target_date,
        months=months,
        cutoff=cutoff,
        decision=cutoff,
        observed_at=f"{observed_day}T09:30:00+08:00",
        reading_at=cutoff,
    )
    if expected_code is None:
        _validate(facts, **kwargs)
        return
    with pytest.raises(LedgerError) as raised:
        _validate(facts, **kwargs)
    assert raised.value.code == expected_code


@pytest.mark.parametrize(
    ("mutation", "months", "expected_code"),
    (
        (lambda item: item.pop("listing_date"), 1,
         "DAILY_LISTING_FACTS_SCHEMA_MISMATCH"),
        (lambda item: item.update(listing_date="2026-02-30"), 1,
         "LISTING_EVIDENCE_UNKNOWN"),
        (lambda item: item.update(instrument_id="CN.SZ.600000"), 1,
         "DAILY_LISTING_INSTRUMENT_MISMATCH"),
        (lambda item: item.update(observed_at="2026-06-29T16:00:01+08:00"), 1,
         "DAILY_LISTING_ACQUISITION_AFTER_CUTOFF"),
        (lambda item: item.update(extra="not-in-contract"), 1,
         "DAILY_LISTING_FACTS_SCHEMA_MISMATCH"),
        (lambda item: None, True, "LISTING_AGE_POLICY_INVALID"),
        (lambda item: None, 0, "LISTING_AGE_POLICY_INVALID"),
        (lambda item: None, 121, "LISTING_AGE_POLICY_INVALID"),
    ),
)
def test_malformed_mismatched_and_policy_facts_refuse(
    mutation,
    months: int,
    expected_code: str,
) -> None:
    facts = _facts()
    mutation(facts)
    with pytest.raises(LedgerError) as raised:
        _validate(facts, target_date="2026-06-30", months=months)
    assert raised.value.code == expected_code


@pytest.mark.parametrize(
    ("cutoff", "decision", "observed_at", "expected_code"),
    (
        ("2026-06-29T16:00:00+08:00",
         "2026-06-29T15:59:59+08:00",
         "2026-06-29T15:00:00+08:00",
         "KNOWLEDGE_OR_FREEZE_VIOLATION"),
        ("2026-06-29T16:00:00+08:00",
         "2026-06-29T16:00:01+08:00",
         "2026-06-29T15:00:00+08:00",
         "KNOWLEDGE_OR_FREEZE_VIOLATION"),
        ("2026-06-29T16:00:00+08:00",
         "2026-06-29T16:00:00+08:00",
         "2026-06-29T16:00:01+08:00",
         "DAILY_LISTING_ACQUISITION_AFTER_CUTOFF"),
        ("2026-06-29T16:00:00+08:00",
         "2026-06-29T16:00:00+08:00",
         "2026-06-29T15:00:00+08:00",
         None),
    ),
)
def test_causal_envelope_and_immutable_input(
    cutoff: str,
    decision: str,
    observed_at: str,
    expected_code: str | None,
) -> None:
    facts = MappingProxyType(_facts(observed_at=observed_at))
    before = tuple(sorted(facts.items(), key=lambda item: item[0]))
    if expected_code is None:
        result = _validate(
            facts,
            target_date="2026-06-30",
            cutoff=cutoff,
            decision=decision,
            observed_at=observed_at,
        )
        assert result is None
    else:
        with pytest.raises(LedgerError) as raised:
            _validate(
                facts,
                target_date="2026-06-30",
                cutoff=cutoff,
                decision=decision,
                observed_at=observed_at,
            )
        assert raised.value.code == expected_code
    assert tuple(sorted(facts.items(), key=lambda item: item[0])) == before
