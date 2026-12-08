"""CONTROLLED_SYNTHETIC source-body capture; no network or usage-right grant."""
from __future__ import annotations

from dataclasses import fields, replace
from datetime import timedelta
import hashlib
import json

import pytest

from aq_next.data.observed_financials import (
    ENDPOINT,
    MAX_OBSERVATIONS_PER_SYMBOL,
    MAX_RESPONSE_BYTES,
    SOURCE_RESPONSE_CLOCK_BASIS,
    FinancialDataError,
    ObservedFinancials,
    validate_financial_source_capture,
)
from test_observed_financials import _Clock, _Transport, _at, _response, _row


def _versioned_response(version, *, row=None):
    return _response(raw=json.dumps({
        "success": True, "code": 0, "version": version,
        "result": {"data": [_row() if row is None else row]},
    }, ensure_ascii=False).encode("utf-8"))


def _capture_for(batch, *, first=False):
    provenance = batch.provenance[0]
    timestamp = provenance.first_observed_at if first else provenance.observed_at
    return next(item for item in batch.source_responses if item.acquired_at_end == timestamp.isoformat())


def test_original_validated_body_and_pre_post_clock_are_retained_without_http_metadata():
    before, after, cutoff = (
        _at("2026-09-22T10:00:00"), _at("2026-09-22T10:00:05"), _at("2026-09-22T10:00:06"),
    )
    response = replace(
        _response(), headers={"Set-Cookie": "CONTROLLED_SYNTHETIC-private-header"},
        final_url=ENDPOINT + "?token=CONTROLLED_SYNTHETIC-private-query",
    )
    transport = _Transport(response)
    batch = ObservedFinancials(clock=_Clock(before, after, cutoff), transport=transport).fetch(("600000.SH",))
    capture, = batch.source_responses

    assert capture.body is response.body
    assert hashlib.sha256(capture.body).hexdigest() == batch.provenance[0].raw_sha256
    assert capture.acquired_at_start == before.isoformat()
    assert capture.acquired_at_end == after.isoformat()
    assert capture.price_basis == "FINANCIAL"
    assert capture.clock_basis == SOURCE_RESPONSE_CLOCK_BASIS
    assert {item.name for item in fields(capture)} == {
        "provider_id", "provider_contract_id", "upstream", "instrument_id", "price_basis",
        "body", "acquired_at_start", "acquired_at_end", "clock_basis",
    }
    assert "private-header" not in repr(capture) and "private-query" not in repr(capture)
    validate_financial_source_capture(capture, record=batch.records[0], provenance=batch.provenance[0])
    assert len(transport.calls) == 1


def test_cache_hit_returns_exact_previous_capture_without_new_transport_or_clock_claim():
    now = [_at("2026-09-22T10:00:00")]
    transport = _Transport(_response())
    provider = ObservedFinancials(clock=lambda: now[0], transport=transport)
    original = provider.fetch(("600000.SH",))
    now[0] += timedelta(minutes=1)

    cached = provider.fetch(("600000.SH",))

    assert cached.fetch_statuses[0].cache_status == "CACHE_HIT"
    assert cached.source_responses == original.source_responses
    assert cached.source_responses[0] is original.source_responses[0]
    validate_financial_source_capture(
        cached.source_responses[0], record=cached.financials[0], provenance=cached.provenance_records[0],
    )
    assert len(transport.calls) == 1


def test_reobserved_row_retains_distinct_first_body_and_requires_it_offline():
    now = [_at("2026-09-22T10:00:00")]
    first_response, later_response = _versioned_response(1), _versioned_response(2)
    transport = _Transport(first_response, later_response)
    provider = ObservedFinancials(clock=lambda: now[0], transport=transport)
    first = provider.fetch(("600000.SH",))
    now[0] += timedelta(minutes=1)
    later = provider.fetch(("600000.SH",), refresh=True)

    assert len(later.source_responses) == 2
    assert later.records[0].available_at == first.records[0].available_at
    assert later.provenance[0].row_sha256 == first.provenance[0].row_sha256
    assert later.provenance[0].raw_sha256 != first.provenance[0].raw_sha256
    assert _capture_for(later).body == later_response.body
    assert _capture_for(later, first=True).body == first_response.body
    with pytest.raises(FinancialDataError, match="FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE"):
        validate_financial_source_capture(
            _capture_for(later), record=later.records[0], provenance=later.provenance[0],
        )
    changed_current = later.financials[0]
    changed_current["fields"]["revenue"] = "1"
    with pytest.raises(FinancialDataError, match="FINANCIAL_SOURCE_RECORD_MISMATCH"):
        validate_financial_source_capture(
            _capture_for(later), record=changed_current, provenance=later.provenance[0],
        )
    validate_financial_source_capture(
        _capture_for(later), record=later.records[0], provenance=later.provenance[0],
        first_observation_capture=_capture_for(later, first=True),
    )
    assert len(transport.calls) == 2


def test_pruned_first_body_stays_missing_and_latest_body_is_never_backdated():
    now = [_at("2026-09-22T10:00:00")]
    transport = _Transport(*(_versioned_response(index) for index in range(MAX_OBSERVATIONS_PER_SYMBOL + 1)))
    provider = ObservedFinancials(clock=lambda: now[0], transport=transport)
    first = provider.fetch(("600000.SH",))
    for _ in range(MAX_OBSERVATIONS_PER_SYMBOL):
        now[0] += timedelta(minutes=1)
        latest = provider.fetch(("600000.SH",), refresh=True)

    assert latest.fetch_statuses[0].observations_retained == MAX_OBSERVATIONS_PER_SYMBOL
    assert latest.fetch_statuses[0].observations_pruned == 1
    assert latest.provenance[0].first_observed_at == first.provenance[0].first_observed_at
    assert "FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE" in {item.code for item in latest.issues}
    assert len(latest.source_responses) == 1
    assert latest.source_responses[0].acquired_at_end == now[0].isoformat()
    with pytest.raises(FinancialDataError, match="FINANCIAL_FIRST_OBSERVATION_BODY_UNAVAILABLE"):
        validate_financial_source_capture(
            latest.source_responses[0], record=latest.records[0], provenance=latest.provenance[0],
        )


@pytest.mark.parametrize("changed", ["body", "record", "provenance", "instrument", "clock", "oversize"])
def test_offline_validation_rejects_changed_bytes_values_identity_and_capture_time(changed):
    now = _at("2026-09-22T10:00:00")
    transport = _Transport(_response())
    batch = ObservedFinancials(clock=lambda: now, transport=transport).fetch(("600000.SH",))
    capture, = batch.source_responses
    record = batch.financials[0]
    provenance = batch.provenance_records[0]
    if changed == "body":
        capture = replace(capture, body=capture.body + b"\n")
    elif changed == "record":
        record["fields"]["revenue"] = "1"
    elif changed == "provenance":
        provenance["field_sources"]["revenue"]["unit"] = "PERCENT"
    elif changed == "instrument":
        capture = replace(capture, instrument_id="CN.SZ.000001")
    elif changed == "clock":
        capture = replace(capture, acquired_at_end=(now + timedelta(seconds=1)).isoformat())
    else:
        capture = replace(capture, body=b" " * (MAX_RESPONSE_BYTES + 1))

    with pytest.raises(FinancialDataError):
        validate_financial_source_capture(capture, record=record, provenance=provenance)
    assert len(transport.calls) == 1


def test_sensitive_success_metadata_and_rejected_business_body_are_not_retained():
    now = _at("2026-09-22T10:00:00")
    public = json.loads(_response().body)
    public["result"]["metadata"] = {"access_token": "CONTROLLED_SYNTHETIC-secret"}
    sensitive = _response(raw=json.dumps(public).encode("utf-8"))
    provider = ObservedFinancials(
        clock=lambda: now, transport=_Transport(sensitive, _response(success=False, code=1)),
    )

    refused = provider.fetch(("600000.SH",))
    business_error = provider.fetch(("600000.SH",))

    assert refused.records == refused.source_responses == ()
    assert "FINANCIAL_SOURCE_SENSITIVE_METADATA" in {item.code for item in refused.issues}
    assert business_error.records == business_error.source_responses == ()
    assert "FINANCIAL_BUSINESS_REJECTED" in {item.code for item in business_error.issues}
    assert provider._observations == {}


def test_revised_row_has_its_own_first_observation_and_rejects_unrelated_first_body():
    now = [_at("2026-09-22T10:00:00")]
    transport = _Transport(_response(), _response([_row(TOTALOPERATEREVE=123)]))
    provider = ObservedFinancials(clock=lambda: now[0], transport=transport)
    first = provider.fetch(("600000.SH",))
    now[0] += timedelta(minutes=1)
    revised = provider.fetch(("600000.SH",), refresh=True)

    assert len(revised.source_responses) == 1
    assert revised.provenance[0].first_observed_at == now[0]
    assert revised.provenance[0].row_sha256 != first.provenance[0].row_sha256
    validate_financial_source_capture(
        revised.source_responses[0], record=revised.records[0], provenance=revised.provenance[0],
    )
    forged = replace(revised.provenance[0], first_observed_at=first.provenance[0].first_observed_at)
    forged_record = replace(revised.records[0], available_at=first.provenance[0].first_observed_at)
    with pytest.raises(FinancialDataError, match="FINANCIAL_FIRST_OBSERVATION_MISMATCH"):
        validate_financial_source_capture(
            revised.source_responses[0], record=forged_record, provenance=forged,
            first_observation_capture=first.source_responses[0],
        )
    assert len(transport.calls) == 2
