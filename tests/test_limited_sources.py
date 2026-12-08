"""Controlled saved-source selection; no provider or model network calls."""

from copy import deepcopy
from datetime import timedelta
import json

import pytest

from aq_next.data.snapshot_model_input import (
    SnapshotModelInputError, SnapshotModelInputRegistry, SnapshotModelInputSourceRegistration,
)
from aq_next.research.limited_sources import LimitedSourceError, collect_saved_analysis_sources
from test_data_snapshots import CUTOFF, _payload
from test_snapshot_model_input import _SOURCE, build_case


def _collect(case, **changes):
    arguments = {
        "application": case.application, "registry": case.registry,
        "snapshot_store": case.store, "profile_lease": case.lease,
        "account_id": case.application._spec.account_id,
        "configuration_digest": case.application._account_configuration_digest,
        "snapshot_hashes": (case.snapshot.content_hash,),
        "snapshot_ids": {case.snapshot.content_hash: case.snapshot.snapshot_id},
        "snapshot_cutoffs": {case.snapshot.content_hash: CUTOFF},
        "instrument_ids": tuple(row.instrument_id for row in case.snapshot.instruments),
        "knowledge_cutoff": CUTOFF, "required_uses": ("LOCAL_MODEL_INPUT",),
    }
    return collect_saved_analysis_sources(**(arguments | changes))


def _import(case, document, cutoff=CUTOFF):
    return case.store.import_json(json.dumps(document), knowledge_cutoff=cutoff, synthetic=True)


def test_future_and_newer_unlicensed_candidates_do_not_hide_older_authorized_data(build_case):
    original_document = _payload()
    for row in original_document["prices"]["research_adjusted"]:
        row["available_at"] = "2026-09-15T15:30:00+08:00"
    case = build_case(payload=original_document)
    original = case.snapshot.stored_path.read_bytes()
    newer = _payload()
    newer.update(snapshot_id="newer", revision_id="newer-r1", snapshot_at="2026-09-15T17:00:00+08:00")
    newer["source"]["provider_id"] = "unregistered-controlled-source"
    newer_snapshot = _import(case, newer)
    future = deepcopy(newer)
    future.update(snapshot_id="future", revision_id="future-r1", snapshot_at="2026-09-16T17:00:00+08:00")
    future_snapshot = _import(case, future, CUTOFF + timedelta(days=1))
    candidates = (future_snapshot, newer_snapshot, case.snapshot)

    collection = _collect(
        case, snapshot_hashes=tuple(item.content_hash for item in candidates),
        snapshot_ids={item.content_hash: item.snapshot_id for item in candidates},
        snapshot_cutoffs={item.content_hash: CUTOFF + timedelta(days=1) if item is future_snapshot else CUTOFF
                          for item in candidates},
    )

    assert all(row["status"] == "AVAILABLE" for row in collection["entries"])
    assert all(row["value"]["snapshot_content_hash"] == case.snapshot.content_hash for row in collection["entries"])
    assert all("NEWER_SNAPSHOT_INPUT_NOT_AUTHORIZED" in row["limitations"] for row in collection["entries"])
    assert all(row["available_at"] == "2026-09-15T15:05:00+08:00"
               for row in collection["source_summary"]["entries"] if row["kind"] == "MARKET")
    assert collection["snapshot_scope"]["candidates"][0]["error_code"] == "SNAPSHOT_AFTER_KNOWLEDGE_CUTOFF"
    assert case.snapshot.stored_path.read_bytes() == original
    rows = tuple(collection["entries"])
    collection["assert_model_input_current"](tuple(row["evidence_ref"] for row in rows), entries=rows)


def test_v2_uses_original_cutoff_and_missing_cutoff_never_authorizes(build_case):
    from test_snapshot_lineage_record import CUTOFF as original_cutoff, _payload as lineage_payload

    document = lineage_payload()
    document["historical_lineage"]["provider_id"] = _SOURCE
    case = build_case(payload=document, stored_cutoff=original_cutoff)
    collection = _collect(case, knowledge_cutoff=original_cutoff + timedelta(days=1),
                          snapshot_cutoffs={case.snapshot.content_hash: original_cutoff})
    market, financial = collection["entries"]
    assert market["status"] == "AVAILABLE"
    assert market["value"]["fields"][0]["records"][0]["trade_date"] == "2026-01-02"
    assert financial["status"] == "NOT_PROVIDED"
    assert all(request.snapshot_knowledge_cutoff == original_cutoff.isoformat() for request in case.verifier.requests)

    previous_requests = len(case.verifier.requests)
    unknown = _collect(case, knowledge_cutoff=original_cutoff + timedelta(days=1), snapshot_cutoffs={})
    assert all(row["status"] == "NOT_PROVIDED" and row["value"] is None for row in unknown["entries"])
    assert all("SAVED_SNAPSHOT_CUTOFF_UNVERIFIED" in row["limitations"] for row in unknown["entries"])
    assert len(case.verifier.requests) == previous_requests


def test_candidate_and_instrument_bounds_are_explicit_and_empty_scope_is_usable(build_case, monkeypatch):
    case = build_case(registered=False)
    hashes = (case.snapshot.content_hash,) + tuple(f"{index:064x}" for index in range(1, 34))
    symbols = tuple(row.instrument_id for row in case.snapshot.instruments) + tuple(
        f"CN.SH.{600000 + index}" for index in range(1, 8)
    )
    loaded = []
    original_load = case.store.load_imported_snapshot

    def load(content_hash, **kwargs):
        loaded.append(content_hash)
        return original_load(content_hash, **kwargs)

    monkeypatch.setattr(case.store, "load_imported_snapshot", load)
    collection = _collect(case, snapshot_hashes=hashes, snapshot_cutoffs={key: CUTOFF for key in hashes},
                          instrument_ids=symbols)
    assert set(loaded) == set(hashes[:32])
    assert collection["snapshot_scope"]["not_checked_hashes"] == list(hashes[32:])
    assert collection["research_scope"]["not_scanned_this_batch"] == list(symbols[8:])
    assert "SNAPSHOT_CANDIDATES_NOT_EXAMINED" in collection["source_summary"]["limitations"]
    assert len(collection["entries"]) == 16
    assert all(row["value"] is None and row["model_input_authorized"] is False for row in collection["entries"])
    assert "1500.00" not in json.dumps(collection["entries"])
    assert "SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED" in collection["entries"][0]["limitations"]

    previous_reads = len(loaded)
    empty = _collect(case, instrument_ids=())
    assert len(loaded) == previous_reads
    assert {row["kind"] for row in empty["entries"]} == {"MARKET", "FINANCIAL"}
    assert all(row["status"] == "NOT_PROVIDED" and row["instrument_id"] is None for row in empty["entries"])
    assert all(row["limitations"] == ["ANALYSIS_SECURITY_SCOPE_EMPTY"] for row in empty["entries"])
    empty["assert_model_input_current"]((), entries=())


def test_dispatch_checks_actual_entries_and_ignores_unused_security_and_field_rights(build_case):
    case = build_case()
    first, second = (row.instrument_id for row in case.snapshot.instruments)
    document = _payload()
    document.update(snapshot_id="second-only", revision_id="second-only-r1", snapshot_at="2026-09-15T17:00:00+08:00")
    document["source"]["provider_id"] = _SOURCE
    for key in ("instruments", "financials", "event_responses"):
        document[key] = [row for row in document[key] if row["instrument_id"] == second]
    for key in ("raw", "research_adjusted"):
        document["prices"][key] = [row for row in document["prices"][key] if row["instrument_id"] == second]
    newer = _import(case, document)
    changed = False

    def verify(request):
        if request.snapshot.content_hash == case.snapshot.content_hash:
            if request.instrument_id == first and request.field == "open" and not changed:
                raise SnapshotModelInputError("CONTROLLED_FIELD_NOT_AUTHORIZED")
            if request.instrument_id == second and changed:
                raise SnapshotModelInputError("CONTROLLED_UNUSED_SECURITY_REVOKED")
        return case.verifier(request)

    registry = SnapshotModelInputRegistry(
        snapshot_store=case.store, profile_lease=case.lease,
        registrations=(SnapshotModelInputSourceRegistration("controlled-narrow-scope", _SOURCE, verify),),
    )
    case.resources.snapshot_model_input_registry = registry
    collection = _collect(
        case, registry=registry, snapshot_hashes=(newer.content_hash, case.snapshot.content_hash),
        snapshot_ids={newer.content_hash: newer.snapshot_id, case.snapshot.content_hash: case.snapshot.snapshot_id},
        snapshot_cutoffs={newer.content_hash: CUTOFF, case.snapshot.content_hash: CUTOFF},
    )
    entries = tuple(collection["entries"])
    assert all(row["status"] == "AVAILABLE" for row in entries)
    market_first = next(row for row in entries if row["instrument_id"] == first and row["kind"] == "MARKET")
    assert "open" not in {row["field"] for row in market_first["value"]["fields"]}
    assert all(row["value"]["snapshot_content_hash"] == newer.content_hash
               for row in entries if row["instrument_id"] == second)
    changed = True
    refs = tuple(row["evidence_ref"] for row in entries)
    collection["assert_model_input_current"](refs, entries=entries)

    modified = deepcopy(entries)
    modified[0]["value"]["fields"][0]["records"][0]["value"] = "999999"
    with pytest.raises(LimitedSourceError, match="LIMITED_SOURCE_DISPATCH_ENTRY_CHANGED"):
        collection["assert_model_input_current"](refs, entries=modified)
    with pytest.raises(LimitedSourceError, match="LIMITED_SOURCE_DISPATCH_REFERENCES_INVALID"):
        collection["assert_model_input_current"](("unknown-reference",), entries=(entries[0],))


def test_field_diagnostics_distinguish_future_missing_and_unverified_sources(build_case):
    document = _payload()
    second = document["instruments"][1]["instrument_id"]
    report = document["financials"][1]
    report["published_at"] = "2026-09-16T08:59:00+08:00"
    report["available_at"] = "2026-09-16T09:00:00+08:00"
    stored_cutoff = CUTOFF + timedelta(days=1)
    case = build_case(payload=document, stored_cutoff=stored_cutoff)
    collection = _collect(case, snapshot_cutoffs={case.snapshot.content_hash: stored_cutoff})
    entry = next(row for row in collection["entries"] if row["instrument_id"] == second and row["kind"] == "FINANCIAL")
    diagnostic = next(row for row in collection["source_summary"]["entries"]
                      if row["instrument_id"] == second and row["kind"] == "FINANCIAL")
    fields = {row["field"]: row for row in diagnostic["field_status"]}
    assert entry["status"] == "NOT_PROVIDED" and entry["value"] is None
    assert "FUTURE_DATA_EXCLUDED" in entry["limitations"]
    assert fields["revenue"]["limitations"] == ["FUTURE_DATA_EXCLUDED"]
    assert fields["net_profit"]["limitations"] == ["FUTURE_DATA_EXCLUDED"]
    assert fields["basic_eps"]["limitations"] == ["FIELD_NOT_IN_SAVED_SNAPSHOT"]

    missing_hash = "f" * 64
    for changes, expected in (
        ({"snapshot_cutoffs": {}}, "SAVED_SNAPSHOT_CUTOFF_UNVERIFIED"),
        ({"snapshot_hashes": (), "snapshot_ids": {}, "snapshot_cutoffs": {}}, "SAVED_SNAPSHOT_NOT_PROVIDED"),
        ({"snapshot_hashes": (missing_hash,), "snapshot_ids": {},
          "snapshot_cutoffs": {missing_hash: CUTOFF}}, "SAVED_SNAPSHOT_READ_FAILED"),
    ):
        unknown = _collect(case, **changes)
        assert all(row["value"] is None for row in unknown["entries"])
        assert all(field["limitations"] == [expected]
                   for row in unknown["source_summary"]["entries"] for field in row["field_status"])
