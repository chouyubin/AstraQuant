from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping

from .decimal_math import IRValidationError, decimal_value


def _object(value: Any, location: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise IRValidationError("STRUCTURE_INVALID", location, "expected an object")
    return value


def _fields(value: Mapping[str, Any], required: set[str], location: str) -> None:
    missing = required - set(value)
    unknown = set(value) - required
    if missing or unknown:
        raise IRValidationError("STRUCTURE_INVALID", location, f"missing={sorted(missing)} unknown={sorted(unknown)}")


def _instant(raw: Any, location: str) -> datetime:
    if not isinstance(raw, str):
        raise IRValidationError("INSTANT_INVALID", location, "expected an ISO instant")
    try:
        value = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError as exc:
        raise IRValidationError("INSTANT_INVALID", location, "expected an ISO instant") from exc
    if value.tzinfo is None or value.utcoffset() is None:
        raise IRValidationError("INSTANT_INVALID", location, "explicit UTC offset is required")
    return value


def validate_field_mapping(mapping: Mapping[str, Any]) -> None:
    """Validate the K1 transport/mapping subset without reading a locator or network."""
    required = {"subject_ref", "provider", "request", "transport", "raw_response_ref", "cells", "envelope_times", "row_times", "coverage", "checks"}
    mapping = _object(mapping, "mapping")
    _fields(mapping, required, "mapping")
    request = _object(mapping["request"], "mapping.request")
    _fields(request, {"method", "parameters", "parameter_fingerprint", "authentication", "credential_reference", "historical_response_ref", "request_evidence_ref"}, "mapping.request")
    transport = _object(mapping["transport"], "mapping.transport")
    method = request["method"]
    kind = transport.get("kind")
    if method == "LOCAL_IMPORT" and kind not in {"LOCAL_READ", "LOCAL_READ_FAILED"}:
        raise IRValidationError("TRANSPORT_FACT_CONFLICT", "mapping.transport", "LOCAL_IMPORT cannot claim an HTTP response")
    if method == "GET" and kind not in {"RESPONSE", "NO_RESPONSE"}:
        raise IRValidationError("TRANSPORT_FACT_CONFLICT", "mapping.transport", "GET cannot claim a local read")
    if method not in {"GET", "LOCAL_IMPORT"}:
        raise IRValidationError("STRUCTURE_INVALID", "mapping.request.method", "unsupported method")
    list_fields = ("cells", "envelope_times", "row_times", "checks")
    if any(not isinstance(mapping[name], list) for name in list_fields):
        raise IRValidationError("STRUCTURE_INVALID", "mapping", "mapping collections must be lists")
    if kind == "LOCAL_READ":
        _fields(transport, {"kind", "import_ref", "read_at", "parsing", "format", "content_shape", "parse_error"}, "mapping.transport")
        _instant(transport["read_at"], "mapping.transport.read_at")
        if transport["format"] != "JSON" or transport["parsing"] not in {"PARSED", "PARSE_FAILED"}:
            raise IRValidationError("STRUCTURE_INVALID", "mapping.transport", "unsupported local parsing facts")
        if transport["parsing"] == "PARSE_FAILED":
            if transport["content_shape"] != "UNKNOWN" or not transport["parse_error"] or any(mapping[name] for name in ("cells", "envelope_times", "row_times")):
                raise IRValidationError("PARSE_FACT_CONFLICT", "mapping.transport", "failed parse cannot carry successful rows or a known shape")
        elif transport["parse_error"] is not None:
            raise IRValidationError("PARSE_FACT_CONFLICT", "mapping.transport.parse_error", "parsed input cannot carry a parse error")
    elif kind == "LOCAL_READ_FAILED":
        _fields(transport, {"kind", "import_ref", "attempted_at", "reason"}, "mapping.transport")
        _instant(transport["attempted_at"], "mapping.transport.attempted_at")
        if mapping["raw_response_ref"] is not None or any(mapping[name] for name in ("cells", "envelope_times", "row_times")):
            raise IRValidationError("TRANSPORT_FACT_CONFLICT", "mapping", "failed local read cannot claim bytes or successful rows")
    elif kind == "RESPONSE":
        _fields(transport, {"kind", "http_status", "business_code", "business_class", "collection_shape", "request_id"}, "mapping.transport")
        if not isinstance(transport["http_status"], int) or isinstance(transport["http_status"], bool):
            raise IRValidationError("STRUCTURE_INVALID", "mapping.transport.http_status", "HTTP status must be an integer")
    elif kind == "NO_RESPONSE":
        _fields(transport, {"kind", "reason", "attempted_at"}, "mapping.transport")
        _instant(transport["attempted_at"], "mapping.transport.attempted_at")
        if mapping["raw_response_ref"] is not None or any(mapping[name] for name in ("cells", "envelope_times", "row_times")):
            raise IRValidationError("TRANSPORT_FACT_CONFLICT", "mapping", "no response cannot claim response content or rows")
    for index, cell_raw in enumerate(mapping["cells"]):
        cell = _object(cell_raw, f"mapping.cells[{index}]")
        if cell.get("status") == "MAPPED" and cell.get("normalized") is None:
            raise IRValidationError("MAPPING_INVALID", f"mapping.cells[{index}]", "MAPPED requires a normalized value")
        if cell.get("status") != "MAPPED" and cell.get("normalized") is not None:
            raise IRValidationError("MAPPING_INVALID", f"mapping.cells[{index}]", "failed mapping cannot carry a normalized value")


def _interval(raw: Any, location: str) -> tuple[datetime, datetime, bool, bool]:
    value = _object(raw, location)
    _fields(value, {"start", "end", "bounds"}, location)
    start, end = _instant(value["start"], f"{location}.start"), _instant(value["end"], f"{location}.end")
    if value["bounds"] not in {"[]", "[)"} or start >= end:
        raise IRValidationError("COVERAGE_INCOMPLETE", location, "interval is invalid")
    return start, end, True, value["bounds"] == "[]"


def _covers(
    applicable: list[tuple[datetime, datetime, bool, bool]],
    covered: list[tuple[datetime, datetime, bool, bool]],
) -> bool:
    ordered = sorted(covered, key=lambda item: (item[0], not item[2], item[1], item[3]))
    merged: list[tuple[datetime, datetime, bool, bool]] = []
    for start, end, start_inclusive, end_inclusive in ordered:
        if not merged:
            merged.append((start, end, start_inclusive, end_inclusive))
            continue
        old_start, old_end, old_start_inclusive, old_end_inclusive = merged[-1]
        joins = start < old_end or (start == old_end and (old_end_inclusive or start_inclusive))
        if not joins:
            merged.append((start, end, start_inclusive, end_inclusive))
            continue
        if end > old_end:
            merged[-1] = (old_start, end, old_start_inclusive, end_inclusive)
        elif end == old_end:
            merged[-1] = (old_start, old_end, old_start_inclusive, old_end_inclusive or end_inclusive)
    for wanted_start, wanted_end, wanted_start_inclusive, wanted_end_inclusive in applicable:
        found = False
        for start, end, start_inclusive, end_inclusive in merged:
            start_ok = start < wanted_start or (start == wanted_start and (not wanted_start_inclusive or start_inclusive))
            end_ok = end > wanted_end or (end == wanted_end and (not wanted_end_inclusive or end_inclusive))
            if start_ok and end_ok:
                found = True
                break
        if not found:
            return False
    return True


def validate_reference_event_evidence(evidence: Mapping[str, Any]) -> None:
    required = {"subject_ref", "definition_ref", "mapping_refs", "source_refs", "calendar_ref", "status_refs", "times", "revision", "coverage", "event", "assessments", "permitted_uses", "license_basis_refs", "license_limitations"}
    evidence = _object(evidence, "event_evidence")
    _fields(evidence, required, "event_evidence")
    for name in ("source_refs", "status_refs", "assessments"):
        if not isinstance(evidence[name], list) or not evidence[name]:
            raise IRValidationError("STRUCTURE_INVALID", f"event_evidence.{name}", "must be a non-empty list")
    times = _object(evidence["times"], "event_evidence.times")
    _fields(times, {"published_at", "upstream_updated_at", "acquired_at", "available_at"}, "event_evidence.times")
    acquired, available = _instant(times["acquired_at"], "event_evidence.times.acquired_at"), _instant(times["available_at"], "event_evidence.times.available_at")
    if acquired > available:
        raise IRValidationError("TIME_ORDER_INVALID", "event_evidence.times", "acquired_at exceeds available_at")
    coverage = _object(evidence["coverage"], "event_evidence.coverage")
    _fields(coverage, {"applicable_intervals", "covered_intervals", "uncovered_intervals", "method", "closure_refs", "contradiction_refs", "coverage_standard_ref"}, "event_evidence.coverage")
    if not isinstance(coverage["applicable_intervals"], list) or not coverage["applicable_intervals"]:
        raise IRValidationError("COVERAGE_INCOMPLETE", "event_evidence.coverage.applicable_intervals", "applicable intervals must be non-empty")
    if not isinstance(coverage["covered_intervals"], list) or not isinstance(coverage["uncovered_intervals"], list):
        raise IRValidationError("STRUCTURE_INVALID", "event_evidence.coverage", "coverage intervals must be lists")
    applicable = [_interval(item, f"coverage.applicable_intervals[{index}]") for index, item in enumerate(coverage["applicable_intervals"])]
    covered = [_interval(item, f"coverage.covered_intervals[{index}]") for index, item in enumerate(coverage["covered_intervals"])]
    event = _object(evidence["event"], "event_evidence.event")
    kind = event.get("kind")
    if kind == "OCCURRED":
        _fields(event, {"kind", "raw_price", "price_basis", "precision", "exact_at"}, "event_evidence.event")
        if event["price_basis"] not in {"RAW", "UNKNOWN"} or event["precision"] not in {"TRADING_DAY", "EXACT"}:
            raise IRValidationError("STRUCTURE_INVALID", "event_evidence.event", "unknown price basis or precision")
        if event["raw_price"] is not None:
            decimal_value(event["raw_price"], location="event_evidence.event.raw_price", positive=True)
            if event["price_basis"] != "RAW":
                raise IRValidationError("PRICE_BASIS_UNKNOWN", "event_evidence.event", "known raw price requires RAW basis")
        if (event["precision"] == "TRADING_DAY") != (event["exact_at"] is None):
            raise IRValidationError("STRUCTURE_INVALID", "event_evidence.event", "trading-day precision must not claim an exact instant")
        if event["precision"] == "EXACT":
            _instant(event["exact_at"], "event_evidence.event.exact_at")
    elif kind == "NO_EVENT":
        _fields(event, {"kind", "proof_refs"}, "event_evidence.event")
        if not event["proof_refs"] or coverage["uncovered_intervals"] or coverage["contradiction_refs"] or not coverage["closure_refs"] or coverage["method"] == "UNKNOWN" or not _covers(applicable, covered):
            raise IRValidationError("COVERAGE_INCOMPLETE", "event_evidence.coverage", "NO_EVENT requires closed, contradiction-free full coverage")
    elif kind == "UNDETERMINED":
        _fields(event, {"kind", "gap_codes"}, "event_evidence.event")
        if not event["gap_codes"]:
            raise IRValidationError("STRUCTURE_INVALID", "event_evidence.event.gap_codes", "gaps must be explicit")
    elif kind == "CONFLICT":
        _fields(event, {"kind", "conflicting_refs"}, "event_evidence.event")
        if not event["conflicting_refs"]:
            raise IRValidationError("STRUCTURE_INVALID", "event_evidence.event.conflicting_refs", "conflict references are required")
    else:
        raise IRValidationError("STRUCTURE_INVALID", "event_evidence.event.kind", "unknown event conclusion")
