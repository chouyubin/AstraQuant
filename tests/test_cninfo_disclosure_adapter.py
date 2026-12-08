"""Controlled tests for the CNINFO adapter and unqualified public query.

No CNINFO page or PDF is fetched here. Every response and receipt reference is
synthetic and cannot qualify a production provider or establish data rights.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json
import threading

import pytest

import aq_next.data.cninfo_disclosure_adapter as adapter_module
from aq_next.data.cninfo_disclosure_adapter import (
    CNInfoDisclosureAdapter,
    CNInfoPage,
    CNInfoTransportBatch,
)
from aq_next.data.equity_disclosures import (
    MAX_PAGES_PER_COVERAGE,
    MAX_COVERAGE_JSON_BYTES,
    MAX_DISCLOSURE_BODY_TEXT_BYTES,
    MAX_RECORDS_PER_COVERAGE,
    DisclosureCoverageError,
    DisclosureCoverageRequest,
    DisclosureEvidenceReceipt,
    DisclosureProviderContract,
    EquityDisclosureProviderRegistry,
    ProviderDisclosureBatch,
    REVISION_LEDGER_SCHEMA,
)
from aq_next.persistence.ledger import ClockReading

from test_disclosure_source_archive import (
    _FakeCNInfoPublicSource,
    _FakeCNInfoResponse,
    _public_page,
    _public_request,
    _store_and_archive,
)


SOURCE_AS_OF = "2026-10-04T08:59:59+08:00"


def _request(*, instrument_id: str = "CN.SH.600000") -> DisclosureCoverageRequest:
    return DisclosureCoverageRequest(
        instrument_id=instrument_id,
        issuer_ref="issuer:test:600000",
        knowledge_cutoff="2026-10-04T09:00:00+08:00",
        scope_ref="scope:synthetic-cninfo:202610",
        start_at="2026-09-01T00:00:00+08:00",
        end_at="2026-10-04T09:00:00+08:00",
        document_types=("NOTICE",),
    )


def _record(document_id: str, *, instrument_id: str = "CN.SH.600000") -> dict[str, object]:
    raw = f"synthetic-notice-bytes:{document_id}".encode("utf-8")
    body_text = f"Synthetic fixture body for {document_id}"
    body_hash = hashlib.sha256(body_text.encode("utf-8")).hexdigest()
    raw_hash = hashlib.sha256(raw).hexdigest()
    return {
        "document_id": document_id,
        "revision_id": f"{document_id}:rev:1",
        "issuer_ref": "issuer:test:600000",
        "instrument_id": instrument_id,
        "document_type": "NOTICE",
        "title": f"Synthetic fixture {document_id}",
        "source_url": f"https://cninfo.example.invalid/fixture/{document_id}.pdf",
        "published_at": "2026-10-02T10:00:00+08:00",
        "upstream_updated_at": None,
        "available_at": "2026-10-02T10:00:01+08:00",
        "time_precision": "EXACT",
        "supersedes_revision_id": None,
        "withdrawn_at": None,
        "content_ref": f"snapshot-content:sha256:{raw_hash}",
        "content_sha256": raw_hash,
        "body_text": body_text,
        "body_text_sha256": body_hash,
        "extractor_contract_id": "SYNTHETIC-FIXTURE-EXTRACT/0",
    }


def _batch(*, source_as_of: str = SOURCE_AS_OF, records: tuple[dict[str, object], ...] | None = None) -> CNInfoTransportBatch:
    row1, row2 = records or (_record("doc-1"), _record("doc-2"))
    return CNInfoTransportBatch(
        pages=(
            CNInfoPage(
                page_number=1,
                page_count=2,
                records=(row1,),
                reported_total=2,
                cursor_in=None,
                cursor_out="synthetic-cursor:1",
                stable_view_ref="synthetic-view:20261004",
                source_as_of=source_as_of,
                terminal=False,
                receipt_ref="synthetic-receipt:page:1",
            ),
            CNInfoPage(
                page_number=2,
                page_count=2,
                records=(row2,),
                reported_total=2,
                cursor_in="synthetic-cursor:1",
                cursor_out="synthetic-cursor:terminal",
                stable_view_ref="synthetic-view:20261004",
                source_as_of=source_as_of,
                terminal=True,
                receipt_ref="synthetic-receipt:page:2",
            ),
        ),
        issuer_mapping_receipt_ref="synthetic-receipt:issuer-mapping",
        rights_receipt_ref="synthetic-receipt:rights",
    )


class _SyntheticTransport:
    def __init__(self, response: object):
        self.response = response
        self.calls = 0
        self.request = None

    def fetch_pages(self, request):
        self.calls += 1
        self.request = request
        return self.response


def _assert_adapter_error(code: str, response: object, *, request: DisclosureCoverageRequest | None = None) -> None:
    transport = _SyntheticTransport(response)
    with pytest.raises(DisclosureCoverageError) as exc:
        CNInfoDisclosureAdapter(transport).fetch_disclosures(request or _request())
    assert exc.value.code == code


_SYNTHETIC_CONTRACT_ID = "CNINFO-SYNTHETIC-CONTROLLED-TEST/1"
_SYNTHETIC_CLOCK_ORIGIN = "SYNTHETIC_TEST_ONLY_CLOCK"


def _canonical(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


class _SyntheticEvidenceOwner:
    """Test-only owner that mimics existing durable readers; never a license."""

    def __init__(self) -> None:
        self.receipts: dict[str, DisclosureEvidenceReceipt] = {}
        self.artifacts: dict[str, bytes] = {}
        self.extracted_text: dict[bytes, str] = {}

    def put_receipt(self, reference: str, kind: str, payload: dict[str, object]) -> None:
        self.receipts[reference] = DisclosureEvidenceReceipt.from_payload(
            reference, _SYNTHETIC_CONTRACT_ID, kind, payload
        )

    def read_evidence(self, reference: str):
        return self.receipts.get(reference)

    def read_artifact(self, reference: str, expected_sha256: str):
        # Return the actual synthetic bytes even on mismatch so the original
        # registry, rather than this fixture reader, detects changed content.
        return self.artifacts.get(reference)

    def extract(self, raw: bytes) -> str:
        return self.extracted_text[raw]


def _clock_reading(upper: str = "2026-10-04T09:00:00+08:00") -> ClockReading:
    upper_dt = datetime.fromisoformat(upper)
    return ClockReading(upper_dt - timedelta(seconds=1), upper_dt, _SYNTHETIC_CLOCK_ORIGIN)


def _registered_synthetic_source(
    *,
    missing_receipt: str | None = None,
    wrong_rights_query: bool = False,
    changed_raw_bytes: bool = False,
    broken_revision_linkage: bool = False,
):
    """Build a test-only source owner and registry using the real @1 validators."""
    request = _request()
    source_as_of = "2026-10-04T09:01:00+08:00" if broken_revision_linkage else SOURCE_AS_OF
    original = _batch(source_as_of=source_as_of)
    if source_as_of != SOURCE_AS_OF:
        original = replace(
            original,
            pages=tuple(replace(page, source_as_of=source_as_of) for page in original.pages),
        )
    owner = _SyntheticEvidenceOwner()
    query_digest = _sha_text(_canonical(request.query_identity()))

    for page in original.pages:
        rows = list(page.records)
        owner.put_receipt(
            page.receipt_ref,
            "QUERY_PAGE",
            {
                "query_digest": query_digest,
                "page_number": page.page_number,
                "page_count": page.page_count,
                "record_ids": [row["document_id"] for row in rows],
                "record_count": len(rows),
                "reported_total": page.reported_total,
                "cursor_in": page.cursor_in,
                "cursor_out": page.cursor_out,
                "stable_view_ref": page.stable_view_ref,
                "terminal": page.terminal,
                "records_sha256": _sha_text(_canonical(rows)),
                "source_as_of": page.source_as_of,
            },
        )
    owner.put_receipt(
        original.issuer_mapping_receipt_ref,
        "ISSUER_MAPPING",
        {
            "query_digest": query_digest,
            "instrument_id": request.instrument_id,
            "issuer_ref": request.issuer_ref,
            "effective_from": "2020-01-01T00:00:00+08:00",
            "effective_until": None,
        },
    )
    basis_ref = "synthetic-receipt:rights-basis:test-only"
    uses = ["LOCAL_PAPER_RESEARCH", "LOCAL_MODEL_INPUT"]
    limitations = ["SYNTHETIC_TEST_FIXTURE_ONLY_NOT_SOURCE_PERMISSION"]
    owner.put_receipt(
        basis_ref,
        "RIGHTS_BASIS",
        {
            "basis_id": "SYNTHETIC_TEST_ONLY_NOT_A_LICENSE",
            "permitted_uses": uses,
            "limitations": limitations,
        },
    )
    rights_digest = "0" * 64 if wrong_rights_query else query_digest
    owner.put_receipt(
        original.rights_receipt_ref,
        "RIGHTS",
        {
            "query_digest": rights_digest,
            "basis_refs": [basis_ref],
            "permitted_uses": uses,
            "limitations": limitations,
        },
    )

    for page in original.pages:
        for row in page.records:
            raw = f"synthetic-notice-bytes:{row['document_id']}".encode("utf-8")
            owner.artifacts[row["content_ref"]] = raw
            owner.extracted_text[raw] = row["body_text"]
    if changed_raw_bytes:
        ref = original.pages[0].records[0]["content_ref"]
        owner.artifacts[ref] = b"synthetic bytes changed after metadata was recorded"

    source = original
    if broken_revision_linkage:
        revision_rows = []
        for index, row in enumerate(row for page in original.pages for row in page.records):
            revision_rows.append(
                {
                    "document_id": row["document_id"],
                    "revision_id": row["revision_id"],
                    "document_type": row["document_type"],
                    "published_at": row["published_at"],
                    "available_at": row["available_at"],
                    "time_precision": row["time_precision"],
                    "supersedes_revision_id": "missing-prior-revision" if index == 0 else None,
                    "withdrawn_at": row["withdrawn_at"],
                    "content_sha256": row["content_sha256"],
                }
            )
        ledger = {
            "schema_id": REVISION_LEDGER_SCHEMA,
            "provider_contract_id": _SYNTHETIC_CONTRACT_ID,
            "instrument_id": request.instrument_id,
            "issuer_ref": request.issuer_ref,
            "complete_through": request.knowledge_cutoff,
            "revisions": revision_rows,
        }
        ledger_bytes = _canonical(ledger).encode("utf-8")
        ledger_sha = hashlib.sha256(ledger_bytes).hexdigest()
        ledger_ref = f"snapshot-content:sha256:{ledger_sha}"
        ledger_receipt_ref = "synthetic-receipt:revision-ledger"
        owner.artifacts[ledger_ref] = ledger_bytes
        owner.put_receipt(
            ledger_receipt_ref,
            "REVISION_LEDGER",
            {
                "query_digest": query_digest,
                "instrument_id": request.instrument_id,
                "issuer_ref": request.issuer_ref,
                "ledger_ref": ledger_ref,
                "ledger_sha256": ledger_sha,
                "complete_through": request.knowledge_cutoff,
                "revisions_sha256": _sha_text(_canonical(revision_rows)),
            },
        )
        source = replace(
            original,
            revision_ledger_ref=ledger_ref,
            revision_ledger_receipt_ref=ledger_receipt_ref,
        )

    if missing_receipt is not None:
        missing_ref = {
            "issuer": source.issuer_mapping_receipt_ref,
            "rights": source.rights_receipt_ref,
            "page": source.pages[0].receipt_ref,
        }[missing_receipt]
        owner.receipts.pop(missing_ref, None)

    clock = _clock_reading("2026-10-04T09:02:00+08:00" if broken_revision_linkage else "2026-10-04T09:00:00+08:00")

    def record_acquisition(reading: ClockReading, digest: str) -> str:
        reference = "synthetic-receipt:acquisition"
        owner.put_receipt(
            reference,
            "ACQUISITION",
            {
                "query_digest": digest,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
                "origin": reading.origin,
            },
        )
        return reference

    adapter = CNInfoDisclosureAdapter(_SyntheticTransport(source))
    registration = DisclosureProviderContract(
        provider_contract_id=_SYNTHETIC_CONTRACT_ID,
        adapter_type=CNInfoDisclosureAdapter,
        adapter=adapter,
        read_evidence=owner.read_evidence,
        read_artifact=owner.read_artifact,
        extract_text=owner.extract,
        extractor_contract_id="SYNTHETIC-FIXTURE-EXTRACT/0",
        verify_trusted_clock=lambda reading: (
            type(reading) is ClockReading and reading.origin == _SYNTHETIC_CLOCK_ORIGIN
        ),
        record_acquisition=record_acquisition,
    )
    return EquityDisclosureProviderRegistry((registration,)), request, clock


def test_adapter_has_no_default_network_transport():
    with pytest.raises(DisclosureCoverageError) as exc:
        CNInfoDisclosureAdapter().fetch_disclosures(_request())

    assert exc.value.code == "CNINFO_TRANSPORT_NOT_CONFIGURED"


def test_synthetic_transport_maps_closed_pages_and_passes_receipt_refs_through():
    source = _batch()
    transport = _SyntheticTransport(source)
    adapter = CNInfoDisclosureAdapter(transport)

    result = adapter.fetch_disclosures(_request())

    assert type(result) is ProviderDisclosureBatch
    assert transport.calls == 1
    assert transport.request is not None
    assert result.source_as_of == SOURCE_AS_OF
    assert result.records == (source.pages[0].records[0], source.pages[1].records[0])
    assert result.page_receipt_refs == (
        "synthetic-receipt:page:1",
        "synthetic-receipt:page:2",
    )
    assert result.issuer_mapping_receipt_ref == "synthetic-receipt:issuer-mapping"
    assert result.rights_receipt_ref == "synthetic-receipt:rights"
    assert result.revision_ledger_ref is None
    assert result.revision_ledger_receipt_ref is None
    assert not hasattr(result, "status")
    assert not hasattr(result, "rights")


def test_adapter_detaches_records_without_minting_receipts():
    row1, row2 = _record("doc-1"), _record("doc-2")
    source = _batch(records=(row1, row2))

    result = CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())
    row1["title"] = "mutated after adapter return"

    assert result.records[0]["title"] == "Synthetic fixture doc-1"
    assert result.page_receipt_refs[0] == "synthetic-receipt:page:1"
    assert result.rights_receipt_ref == "synthetic-receipt:rights"


@pytest.mark.parametrize(
    ("changed", "code"),
    [
        (lambda first, second: (first, replace(second, terminal=False)), "QUERY_NOT_CLOSED"),
        (lambda first, second: (first, replace(second, reported_total=3)), "QUERY_TOTAL_MISMATCH"),
        (lambda first, second: (first, replace(second, cursor_in="synthetic-cursor:gap")), "QUERY_CURSOR_MISMATCH"),
        (lambda first, second: (first, replace(second, stable_view_ref="synthetic-view:other")), "QUERY_VIEW_UNSTABLE"),
        (lambda first, second: (first, replace(second, source_as_of="2026-10-04T08:59:58+08:00")), "QUERY_VIEW_UNSTABLE"),
        (lambda first, second: (first, replace(second, receipt_ref=first.receipt_ref)), "QUERY_PAGE_DUPLICATE"),
        (lambda first, second: (first, replace(second, cursor_out=first.cursor_out)), "QUERY_CURSOR_CYCLE"),
        (lambda first, second: (replace(first, page_count=3), second), "QUERY_PAGE_SEQUENCE_INVALID"),
        (lambda first, second: (first, replace(second, records=(first.records[0],))), "DISCLOSURE_RECORD_ORDER_INVALID"),
    ],
)
def test_adapter_rejects_incomplete_or_inconsistent_pagination(changed, code):
    first, second = _batch().pages
    malformed = replace(_batch(), pages=changed(first, second))

    _assert_adapter_error(code, malformed)


def test_adapter_rejects_missing_page_set_and_duck_typed_transport_response():
    _assert_adapter_error(
        "QUERY_NOT_CLOSED",
        CNInfoTransportBatch((), "synthetic-receipt:issuer", "synthetic-receipt:rights"),
    )
    _assert_adapter_error("CNINFO_TRANSPORT_RESPONSE_INVALID", {"pages": []})


def test_adapter_rejects_scope_and_document_identity_mismatch():
    wrong_security = _batch(records=(_record("doc-1", instrument_id="CN.SZ.000001"), _record("doc-2")))
    _assert_adapter_error("DISCLOSURE_SCOPE_MISMATCH", wrong_security)

    broken_hash_row = _record("doc-1")
    broken_hash_row["content_ref"] = "snapshot-content:sha256:" + "0" * 64
    _assert_adapter_error(
        "CNINFO_RECORD_HASH_INVALID",
        _batch(records=(broken_hash_row, _record("doc-2"))),
    )


def test_adapter_requires_as_of_and_revision_linkage_metadata():
    missing_link = _record("doc-1")
    del missing_link["supersedes_revision_id"]
    _assert_adapter_error(
        "CNINFO_RECORD_FIELDS_MISSING",
        _batch(records=(missing_link, _record("doc-2"))),
    )

    no_offset = _record("doc-1")
    no_offset["published_at"] = "2026-10-02T10:00:00"
    _assert_adapter_error(
        "CNINFO_SOURCE_TIME_INVALID",
        _batch(records=(no_offset, _record("doc-2"))),
    )

    non_https = _record("doc-1")
    non_https["source_url"] = "http://cninfo.example.invalid/fixture/doc-1.pdf"
    _assert_adapter_error(
        "CNINFO_RECORD_URL_INVALID",
        _batch(records=(non_https, _record("doc-2"))),
    )


def test_adapter_requires_revision_proof_for_source_view_after_cutoff():
    later_view = "2026-10-04T09:00:01+08:00"

    _assert_adapter_error("REVISION_HISTORY_REQUIRED", _batch(source_as_of=later_view))

    source = _batch(source_as_of=later_view)
    source = replace(
        source,
        revision_ledger_ref="snapshot-content:sha256:" + "a" * 64,
        revision_ledger_receipt_ref="synthetic-receipt:revision-ledger",
    )
    result = CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())
    assert result.revision_ledger_ref == source.revision_ledger_ref
    assert result.revision_ledger_receipt_ref == source.revision_ledger_receipt_ref


def test_adapter_rejects_page_limit_before_iteration():
    first = _batch().pages[0]
    too_many = tuple(
        replace(first, page_number=index, page_count=MAX_PAGES_PER_COVERAGE + 1)
        for index in range(1, MAX_PAGES_PER_COVERAGE + 2)
    )
    response = CNInfoTransportBatch(too_many, "synthetic-receipt:issuer", "synthetic-receipt:rights")

    _assert_adapter_error("DISCLOSURE_PAGE_LIMIT_EXCEEDED", response)


def test_empty_result_is_only_forwarded_from_one_explicit_terminal_page():
    source = CNInfoTransportBatch(
        pages=(CNInfoPage(
            page_number=1,
            page_count=1,
            records=(),
            reported_total=0,
            cursor_in=None,
            cursor_out="synthetic-cursor:terminal",
            stable_view_ref="synthetic-view:20261004",
            source_as_of=SOURCE_AS_OF,
            terminal=True,
            receipt_ref="synthetic-receipt:empty-page",
        ),),
        issuer_mapping_receipt_ref="synthetic-receipt:issuer-mapping",
        rights_receipt_ref="synthetic-receipt:rights",
    )

    result = CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())

    assert result.records == ()
    assert result.page_receipt_refs == ("synthetic-receipt:empty-page",)


@pytest.mark.parametrize(
    ("field", "value", "code"),
    [
        ("published_at", "2026-10-04T09:00:00+08:00", "DISCLOSURE_TIME_INVALID"),
        ("available_at", "2026-10-04T09:00:01+08:00", "DISCLOSURE_TIME_INVALID"),
        ("available_at", "2026-10-02T09:59:00+08:00", "DISCLOSURE_TIME_INVALID"),
        ("upstream_updated_at", "2026-10-04T09:00:01+08:00", "FUTURE_REVISION_LEAK"),
        ("withdrawn_at", "2026-10-04T09:00:01+08:00", "FUTURE_REVISION_LEAK"),
        ("withdrawn_at", "2026-10-02T10:00:00+08:00", "FUTURE_REVISION_LEAK"),
    ],
)
def test_adapter_matches_original_as_of_time_boundaries(field, value, code):
    first = _record("doc-1")
    first[field] = value

    _assert_adapter_error(code, _batch(records=(first, _record("doc-2"))))


def test_date_precision_uses_the_next_local_midnight_boundary():
    row = _record("doc-1")
    row["time_precision"] = "DATE"
    row["available_at"] = "2026-10-02T23:59:59+08:00"

    _assert_adapter_error("DATE_PRECISION_NOT_CONSERVATIVE", _batch(records=(row, _record("doc-2"))))


def test_oversized_page_timestamp_is_bounded_before_datetime_parsing(monkeypatch):
    huge_timestamp = "2026-10-04T08:59:59." + "1" * (MAX_COVERAGE_JSON_BYTES + 1) + "Z"
    source = _batch()
    source = replace(
        source,
        pages=tuple(replace(page, source_as_of=huge_timestamp) for page in source.pages),
    )

    class _DatetimeParserSpy:
        @staticmethod
        def fromisoformat(value):
            raise AssertionError("oversized timestamp reached datetime parser")

    monkeypatch.setattr(adapter_module, "datetime", _DatetimeParserSpy)

    _assert_adapter_error("CNINFO_SOURCE_TIME_INVALID", source)


@pytest.mark.parametrize("unsafe_ref", ["https://x", "C:/x", "a/../b", "/absolute/path"])
def test_adapter_rejects_path_and_url_shapes_as_evidence_references(unsafe_ref):
    _assert_adapter_error("CNINFO_REFERENCE_INVALID", replace(_batch(), rights_receipt_ref=unsafe_ref))


@pytest.mark.parametrize(
    "url",
    [
        "https://cninfo.example.invalid/fixture/doc-1.pdf?token=x",
        "https://cninfo.example.invalid/fixture/doc-1.pdf#page=1",
        "https:///fixture/doc-1.pdf",
    ],
)
def test_adapter_rejects_non_provenance_url_forms(url):
    row = _record("doc-1")
    row["source_url"] = url
    _assert_adapter_error("CNINFO_RECORD_URL_INVALID", _batch(records=(row, _record("doc-2"))))


class _SerializationSpy:
    def __init__(self, *, deny: bool = False):
        self.deny = deny
        self.dumps_calls = 0

    def dumps(self, *args, **kwargs):
        self.dumps_calls += 1
        if self.deny:
            raise AssertionError("oversized input reached JSON serialization")
        return json.dumps(*args, **kwargs)

    @staticmethod
    def loads(*args, **kwargs):
        return json.loads(*args, **kwargs)


def test_body_limit_preflight_runs_before_body_hash_or_json_serialization(monkeypatch):
    row = _record("doc-1")
    row["body_text"] = "x" * (MAX_DISCLOSURE_BODY_TEXT_BYTES + 1)
    row["body_text_sha256"] = "0" * 64
    source = _batch(records=(row, _record("doc-2")))
    spy = _SerializationSpy(deny=True)
    original_measure = adapter_module._utf8_size_bounded
    measured_body_fields: list[str] = []

    def measure_and_record(value, limit, location):
        if location.endswith(".body_text"):
            measured_body_fields.append(location)
        return original_measure(value, limit, location)

    monkeypatch.setattr(adapter_module, "json", spy)
    monkeypatch.setattr(adapter_module, "_utf8_size_bounded", measure_and_record)
    monkeypatch.setattr(adapter_module.hashlib, "sha256", lambda *_: pytest.fail("oversized body reached hash allocation"))

    with pytest.raises(DisclosureCoverageError) as exc:
        CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())

    assert exc.value.code == "DISCLOSURE_BODY_LIMIT_EXCEEDED"
    assert measured_body_fields
    assert spy.dumps_calls == 0


def test_json_bound_preflight_rejects_oversized_row_before_serialization(monkeypatch):
    row = _record("doc-1")
    row["title"] = "x" * (MAX_COVERAGE_JSON_BYTES + 1)
    source = _batch(records=(row, _record("doc-2")))
    spy = _SerializationSpy(deny=True)
    monkeypatch.setattr(adapter_module, "json", spy)

    with pytest.raises(DisclosureCoverageError) as exc:
        CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())

    assert exc.value.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED"
    assert spy.dumps_calls == 0


def test_aggregate_bound_rejects_second_large_row_before_serializing_it(monkeypatch):
    first = _record("doc-1")
    second = _record("doc-2")
    half = MAX_COVERAGE_JSON_BYTES // 2 + 256
    first["title"] = "a" * half
    second["title"] = "b" * half
    source = _batch(records=(first, second))
    spy = _SerializationSpy()
    monkeypatch.setattr(adapter_module, "json", spy)

    with pytest.raises(DisclosureCoverageError) as exc:
        CNInfoDisclosureAdapter(_SyntheticTransport(source)).fetch_disclosures(_request())

    assert exc.value.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED"
    assert spy.dumps_calls == 1


def test_record_count_is_rejected_before_iterating_any_page_rows():
    too_many_rows = tuple(object() for _ in range(MAX_RECORDS_PER_COVERAGE + 1))
    page = CNInfoPage(
        page_number=1,
        page_count=1,
        records=too_many_rows,
        reported_total=MAX_RECORDS_PER_COVERAGE + 1,
        cursor_in=None,
        cursor_out="synthetic-cursor:terminal",
        stable_view_ref="synthetic-view:20261004",
        source_as_of=SOURCE_AS_OF,
        terminal=True,
        receipt_ref="synthetic-receipt:too-many-records",
    )
    response = CNInfoTransportBatch((page,), "synthetic-receipt:issuer", "synthetic-receipt:rights")

    _assert_adapter_error("DISCLOSURE_RECORD_LIMIT_EXCEEDED", response)


def test_adapter_to_existing_registry_qualifies_only_test_local_receipts():
    registry, request, clock = _registered_synthetic_source()

    result = registry.issue_coverage(
        _SYNTHETIC_CONTRACT_ID,
        request,
        source_clock=lambda: clock,
    )

    assert result["status"] == "PRESENT"
    assert result["provider_contract_id"] == _SYNTHETIC_CONTRACT_ID
    assert result["rights"]["limitations"] == ["SYNTHETIC_TEST_FIXTURE_ONLY_NOT_SOURCE_PERMISSION"]


@pytest.mark.parametrize("missing_receipt", ["issuer", "rights", "page"])
def test_adapter_to_existing_registry_rejects_unresolved_supplied_receipts(missing_receipt):
    registry, request, clock = _registered_synthetic_source(missing_receipt=missing_receipt)

    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(_SYNTHETIC_CONTRACT_ID, request, source_clock=lambda: clock)

    assert exc.value.code == "SOURCE_EVIDENCE_UNAVAILABLE"


def test_adapter_to_existing_registry_rejects_wrong_rights_query_binding():
    registry, request, clock = _registered_synthetic_source(wrong_rights_query=True)

    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(_SYNTHETIC_CONTRACT_ID, request, source_clock=lambda: clock)

    assert exc.value.code == "SOURCE_EVIDENCE_MISMATCH"


def test_adapter_to_existing_registry_rejects_changed_raw_artifact_bytes():
    registry, request, clock = _registered_synthetic_source(changed_raw_bytes=True)

    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(_SYNTHETIC_CONTRACT_ID, request, source_clock=lambda: clock)

    assert exc.value.code == "SOURCE_ARTIFACT_DIGEST_INVALID"


def test_adapter_to_existing_registry_rejects_broken_correction_linkage():
    registry, request, clock = _registered_synthetic_source(broken_revision_linkage=True)

    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(_SYNTHETIC_CONTRACT_ID, request, source_clock=lambda: clock)

    assert exc.value.code == "REVISION_CHAIN_INCOMPLETE"


def _notice_query_row(document_id="query-1", **changed):
    # CNINFO response field names; values are controlled fixtures, not a source grant.
    return {
        "announcementId": document_id, "secCode": "600519", "secName": "测试证券",
        "orgId": "gssh0600519", "announcementTitle": "<em>原样</em>公告标题",
        "announcementTime": int(datetime.fromisoformat("2026-10-09T10:00:00+08:00").timestamp() * 1000),
        "adjunctUrl": "finalpage/2026-10-09/123456.PDF", **changed,
    }


def test_public_notice_query_returns_original_metadata_and_cold_reads_without_network(tmp_path, isolated_profile_lease_factory):
    profile = tmp_path / "public-query"
    _, archive = _store_and_archive(profile, isolated_profile_lease_factory)
    row = _notice_query_row()
    source = _FakeCNInfoPublicSource({1: _public_page(1, [row])})
    query = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=source)
    result = query.query_notices(_public_request())
    assert len(source.requests) == 2
    assert result["data_status"] == "OBSERVED" and result["row_count"] == 1
    record = result["records"][0]
    assert record["title"] == row["announcementTitle"]  # plain untrusted text, never HTML rendering
    assert record["source_security_code"] == "600519"
    assert record["source_issuer_id"] == "gssh0600519"
    assert record["source_time_value"] == row["announcementTime"]
    assert record["source_time_encoding"] == "UNIX_MILLISECONDS"
    assert record["published_at"] == "2026-10-09T02:00:00+00:00"
    assert record["document_url"] == "https://static.cninfo.com.cn/finalpage/2026-10-09/123456.PDF"
    assert record["source_available_at"] is None and record["source_time_precision"] == "UNKNOWN"
    receipt = archive.read_unqualified_source_attempt(result["receipt_ref"])
    assert result["observed_at"] == record["observed_at"] == receipt["observed_at"]
    assert result["clock_basis"] == "LOCAL_SYSTEM_CLOCK_UNVERIFIED"
    raw = archive.read_artifact(record["response_ref"], record["response_sha256"])
    assert json.loads(raw)["announcements"][0] == row
    assert result["qualification"] == "NOT_ESTABLISHED"
    assert result["coverage_status"] == result["rights_status"] == "UNKNOWN"
    assert result["model_input_authorized"] is result["execution_authorized"] is False
    assert result["body_status"] == "NOT_FETCHED"
    _, reopened = _store_and_archive(profile, isolated_profile_lease_factory)
    cold = adapter_module.CNInfoPublicObservationAcquirer(
        reopened, _opener=lambda *_: pytest.fail("cold read must not fetch or replace observation time"),
    )
    assert cold.read_notices(result["receipt_ref"]) == result
    _, other = _store_and_archive(tmp_path / "another-profile", isolated_profile_lease_factory)
    with pytest.raises(DisclosureCoverageError) as exc:
        adapter_module.CNInfoPublicObservationAcquirer(other).read_notices(result["receipt_ref"])
    assert exc.value.code == "SOURCE_ATTEMPT_UNAVAILABLE"


@pytest.mark.parametrize(("changed", "issue"), [
    ({"secCode": "000001"}, "SOURCE_SECURITY_MISMATCH"),
    ({"orgId": "another-issuer"}, "SOURCE_ISSUER_MISMATCH"),
    ({"announcementTime": "2026-10-11 10:00:00"}, "SOURCE_TIME_AFTER_CUTOFF"),
    ({"adjunctUrl": "https://example.invalid/redirect.pdf"}, "UNSAFE_OR_UNSUPPORTED_DOCUMENT_URL"),
    ({"adjunctUrl": "finalpage/2026-10-09/../123.PDF"}, "UNSAFE_OR_UNSUPPORTED_DOCUMENT_URL"),
    ({"announcementTitle": "\ud800"}, "INVALID_FIELD:announcementTitle"),
    ({"announcementId": "\ud800"}, "INVALID_FIELD:announcementId"),
])
def test_public_notice_query_retains_field_failures_without_qualifying_records(tmp_path, isolated_profile_lease_factory, changed, issue):
    _, archive = _store_and_archive(tmp_path / "public-query", isolated_profile_lease_factory)
    raw = json.dumps(_public_page(1, [_notice_query_row(**changed)]), ensure_ascii=True).encode("utf-8")
    source = _FakeCNInfoPublicSource({}, raw_pages={1: raw})
    result = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=source).query_notices(_public_request())
    assert result["data_status"] == "PARTIAL_OBSERVATION"
    assert issue in result["records"][0]["issues"]
    assert result["coverage_status"] == "UNKNOWN" and result["model_input_authorized"] is False
    if "adjunctUrl" in changed:
        assert result["records"][0]["document_url"] is None
    assert len(source.requests) == 2


def test_public_notice_query_missing_fields_and_date_precision_are_not_invented(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "public-query", isolated_profile_lease_factory)
    row = _notice_query_row(announcementTime="2026-10-09")
    for key in ("secName", "orgId", "adjunctUrl"):
        row.pop(key)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [row])})
    result = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=source).query_notices(_public_request())
    record = result["records"][0]
    assert record["missing_fields"] == ["secName", "orgId", "adjunctUrl"]
    assert record["source_issuer_id"] is record["document_url"] is None
    assert record["source_time_value"] == "2026-10-09"
    assert record["source_time_precision"] == "DATE"
    assert record["published_at"] is None  # the public date is not a midnight publication instant
    assert record["published_date"] == "2026-10-09"
    assert result["data_status"] == "PARTIAL_OBSERVATION"


@pytest.mark.parametrize("failure", ["empty", "network", "html_200", "http_403"])
def test_public_notice_query_empty_and_failed_responses_never_mean_no_event(tmp_path, isolated_profile_lease_factory, failure):
    _, archive = _store_and_archive(tmp_path / "public-query", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource(
        {1: _public_page(0, [])}, failed_pages=(1,) if failure == "network" else (),
        raw_pages={1: b"<html>not JSON</html>"} if failure == "html_200" else {},
    )
    calls = []

    def open_response(request, timeout):
        calls.append(request)
        if failure == "http_403" and request.method == "POST":
            return _FakeCNInfoResponse(b"access unavailable", url=request.full_url, status=403)
        return source(request, timeout)

    result = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=open_response).query_notices(_public_request())
    assert result["row_count"] == 0 and result["records"] == []
    assert result["data_status"] == ("EMPTY_OBSERVATION" if failure == "empty" else "UNAVAILABLE")
    assert result["coverage_status"] == "UNKNOWN" and result["qualification"] == "NOT_ESTABLISHED"
    assert result["model_input_authorized"] is False
    assert len(calls) == 2  # no retry, fallback or PDF request
    if failure != "empty":
        assert result["attempt_status"] != "RESPONSE_RECEIVED" and result["page_errors"]


def test_public_notice_query_keeps_partial_pages_and_rejects_changed_archived_bytes(tmp_path, isolated_profile_lease_factory, monkeypatch):
    _, archive = _store_and_archive(tmp_path / "public-query", isolated_profile_lease_factory)
    rows = [_notice_query_row(f"query-{i}") for i in range(30)]
    source = _FakeCNInfoPublicSource({1: _public_page(31, rows)}, failed_pages=(2,))
    query = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=source)
    result = query.query_notices(_public_request())
    assert result["row_count"] == 30 and result["reported_total"] == 31
    assert result["data_status"] == "PARTIAL_OBSERVATION"
    assert result["pagination_observation"] == "INCOMPLETE"
    assert result["page_errors"] == [{"page_number": 2, "code": "ANNOUNCEMENT_PAGE_UNAVAILABLE"}]
    assert len(source.requests) == 3
    original_read = archive.read_artifact
    response_ref = result["records"][0]["response_ref"]
    monkeypatch.setattr(archive, "read_artifact", lambda ref, sha: b"changed" if ref == response_ref else original_read(ref, sha))
    with pytest.raises(DisclosureCoverageError) as exc:
        query.read_notices(result["receipt_ref"])
    assert exc.value.code == "SOURCE_ATTEMPT_ARTIFACT_UNAVAILABLE"
    assert len(source.requests) == 3


def test_public_notice_query_rejects_request_window_relabeling(tmp_path, isolated_profile_lease_factory):
    _, archive = _store_and_archive(tmp_path / "public-query", isolated_profile_lease_factory)
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])})
    query = adapter_module.CNInfoPublicObservationAcquirer(archive, _opener=source)
    result = query.query_notices(_public_request())
    payload = archive.read_unqualified_source_attempt(result["receipt_ref"])
    payload["query_identity"]["start_at"] = "2026-10-08T00:00:00+08:00"
    changed = archive.put_evidence("UNQUALIFIED_SOURCE_ATTEMPT", payload)
    with pytest.raises(DisclosureCoverageError) as exc:
        query.read_notices(changed.reference)
    assert exc.value.code == "CNINFO_QUERY_IDENTITY_MISMATCH"
    assert len(source.requests) == 2


_PUBLIC_SERVICE_QUERY = {
    "instrument_id": "CN.SH.600519",
    "start_at": "2026-10-09T00:00:00+08:00",
    "end_at": "2026-10-10T00:00:00+08:00",
}


def _public_host(profile, lease):
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.data.source_settings import DataSourceSettings

    return adapter_module.create_configured_cninfo_disclosure_host(
        settings=DataSourceSettings(profile, profile_lease=lease),
        profile_lease=lease,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
    )


def test_public_notice_host_preserves_partial_observation_without_qualifying_registry(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    profile = tmp_path / "public-host"
    lease = isolated_profile_lease_factory(profile)
    rows = [_notice_query_row(f"partial-{index}") for index in range(30)]
    source = _FakeCNInfoPublicSource({1: _public_page(31, rows)}, failed_pages=(2,))

    def fetch(request, timeout):
        assert lease._active_operations.get(threading.get_ident(), 0) == 0
        return source(request, timeout)

    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    host = _public_host(profile, lease)
    assert source.requests == []
    before = dict(host.readiness)
    assert before["state"] == "NOT_READY" and "CNINFO_SOURCE_DISABLED" in before["blockers"]
    result = host.public_notices.query_notices(dict(_PUBLIC_SERVICE_QUERY))
    assert len(source.requests) == 3
    assert result["data_status"] == "PARTIAL_OBSERVATION" and result["row_count"] == 30
    assert result["reported_total"] == 31 and result["coverage_status"] == "UNKNOWN"
    assert result["records"][0]["title"] == rows[0]["announcementTitle"]
    assert result["page_errors"] == [{"page_number": 2, "code": "ANNOUNCEMENT_PAGE_UNAVAILABLE"}]
    assert result["model_input_authorized"] is result["execution_authorized"] is False
    assert host.registry.provider_contract_ids == () and host.readiness == before
    coverage = host.registry.resolve_coverage_result(
        "CN.SH.600519", result["query"]["knowledge_cutoff"],
        source_clock=lambda: pytest.fail("public query must not issue formal coverage"),
    )
    assert coverage.status == "SOURCE_NOT_CONFIGURED" and coverage.coverage is None
    assert not (profile / "data-sources.dpapi").exists()
    assert not (profile / "model-budget.sqlite3").exists()


def test_public_notice_host_cold_read_is_identical_and_profile_isolated(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    from aq_next.persistence.profile_lease import ProfileLease

    profile = tmp_path / "public-host"
    lease = isolated_profile_lease_factory(profile)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_notice_query_row()])})
    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(source))
    result = _public_host(profile, lease).public_notices.query_notices(dict(_PUBLIC_SERVICE_QUERY))
    receipt = {"receipt_ref": result["receipt_ref"]}
    lease.close()
    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https",
                        staticmethod(lambda *_: pytest.fail("cold read fetched")))
    reopened = ProfileLease.acquire(profile)
    try:
        assert _public_host(profile, reopened).public_notices.read_notices(receipt) == result
    finally:
        reopened.close()
    other = tmp_path / "other-profile"
    other_lease = isolated_profile_lease_factory(other)
    with pytest.raises(DisclosureCoverageError) as error:
        _public_host(other, other_lease).public_notices.read_notices(receipt)
    assert error.value.code == "SOURCE_ATTEMPT_UNAVAILABLE"


@pytest.mark.parametrize("changed,code", [
    ({"rights_status": "READY"}, "CNINFO_PUBLIC_QUERY_INVALID"),
    ({"upstream": "https://example.invalid"}, "CNINFO_PUBLIC_QUERY_INVALID"),
    ({"instrument_id": "CN.BJ.920000"}, "CNINFO_SCOPE_UNSUPPORTED"),
    ({"start_at": "2026-10-09"}, "CNINFO_SOURCE_TIME_INVALID"),
    ({"start_at": "2026-09-01T00:00:00+08:00"}, "CNINFO_WINDOW_LIMIT_EXCEEDED"),
    ({"start_at": "2999-10-09T00:00:00+08:00", "end_at": "2999-10-10T00:00:00+08:00"}, "CNINFO_PUBLIC_QUERY_INVALID"),
    pytest.param({"start_at": "9999-12-30T00:00:00Z", "end_at": "9999-12-31T23:59:59Z"}, "CNINFO_PUBLIC_QUERY_INVALID", id="future_year_overflow"),
    pytest.param({"start_at": "0001-01-01T00:00:00+23:00", "end_at": "0001-01-02T00:00:00+23:00"}, "CNINFO_SOURCE_TIME_INVALID", id="past_year_overflow"),
])
def test_public_notice_host_rejects_invalid_window_or_client_authority_before_io(
    tmp_path, isolated_profile_lease_factory, monkeypatch, changed, code,
):
    profile = tmp_path / "public-host"
    lease = isolated_profile_lease_factory(profile)
    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https",
                        staticmethod(lambda *_: pytest.fail("invalid query fetched")))
    host = _public_host(profile, lease)
    with pytest.raises(DisclosureCoverageError) as error:
        host.public_notices.query_notices({**_PUBLIC_SERVICE_QUERY, **changed})
    assert error.value.code == code
    assert not (profile / "imports" / "disclosures").exists()


def test_public_notice_host_rejects_foreign_store_and_non_receipt_reads(tmp_path, isolated_profile_lease_factory):
    from aq_next.data.snapshots import SnapshotStore

    profile, other = tmp_path / "first", tmp_path / "other"
    lease, other_lease = isolated_profile_lease_factory(profile), isolated_profile_lease_factory(other)
    with pytest.raises(DisclosureCoverageError) as error:
        adapter_module.CNInfoPublicNoticeService(
            profile_lease=lease, snapshot_store=SnapshotStore(other / "imports", profile_lease=other_lease),
        )
    assert error.value.code == "DISCLOSURE_PROFILE_LEASE_INVALID"
    service = _public_host(profile, lease).public_notices
    for payload in ({"receipt_ref": "../another-profile"}, {"receipt_ref": "https://example.invalid"}, {}):
        with pytest.raises(DisclosureCoverageError) as error:
            service.read_notices(payload)
        assert error.value.code == "CNINFO_PUBLIC_READ_INVALID"


@pytest.mark.parametrize("phase", ("before_request", "after_response"))
def test_public_notice_host_closed_lease_cannot_fetch_next_page_or_commit(
    tmp_path, isolated_profile_lease_factory, monkeypatch, phase,
):
    from aq_next.persistence.profile_lease import ProfileLeaseError

    profile = tmp_path / "closing-host"
    lease = isolated_profile_lease_factory(profile)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_notice_query_row()])})

    def fetch(request, timeout):
        response = source(request, timeout)
        lease.close()
        return response

    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(fetch))
    host = _public_host(profile, lease)
    if phase == "before_request":
        lease.close()
    with pytest.raises(ProfileLeaseError) as error:
        host.public_notices.query_notices(dict(_PUBLIC_SERVICE_QUERY))
    assert error.value.code == "PROFILE_LEASE_NOT_OWNER"
    assert len(source.requests) == (0 if phase == "before_request" else 1)
    assert not (profile / "imports" / "disclosures").exists()


def test_public_notice_host_rechecks_transfer_before_archive_and_does_not_label_it_network_failure(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    from aq_next.persistence import profile_cut_authority

    profile = tmp_path / "transfer-host"
    lease = isolated_profile_lease_factory(profile)
    calls = []
    original_guard = profile_cut_authority.assert_profile_transfer_execution_allowed

    def transfer_guard(*, profile_lease):
        original_guard(profile_lease=profile_lease)
        calls.append("guard")
        # Controlled lifecycle failure, not a mocked source/right qualification.
        if len(calls) == 4:
            raise profile_cut_authority.ProfileCutAuthorityError("PROFILE_TRANSFER_PENDING")

    monkeypatch.setattr(profile_cut_authority, "assert_profile_transfer_execution_allowed", transfer_guard)
    source = _FakeCNInfoPublicSource({1: _public_page(1, [_notice_query_row()])})
    monkeypatch.setattr(adapter_module.CNInfoPublicObservationAcquirer, "_open_https", staticmethod(source))
    with pytest.raises(profile_cut_authority.ProfileCutAuthorityError) as error:
        _public_host(profile, lease).public_notices.query_notices(dict(_PUBLIC_SERVICE_QUERY))
    assert error.value.code == "PROFILE_TRANSFER_PENDING" and len(source.requests) == 2
    assert not (profile / "imports" / "disclosures").exists()


def test_public_notice_host_admission_delay_does_not_extend_network_deadline(tmp_path, isolated_profile_lease_factory):
    from contextlib import contextmanager

    _, archive = _store_and_archive(tmp_path / "admission-deadline", isolated_profile_lease_factory)
    ticks = [100.0]

    @contextmanager
    def slow_admission():
        ticks[0] += 31.0
        yield

    source = adapter_module.CNInfoPublicObservationAcquirer(
        archive, _opener=lambda *_: pytest.fail("expired request reached transport"),
        _monotonic=lambda: ticks[0], _admission_scope=slow_admission,
    )
    result = source.query_notices(_public_request())
    assert result["data_status"] == "UNAVAILABLE" and result["row_count"] == 0
    assert "ACQUISITION_TIME_BOUND_EXCEEDED" in result["anomalies"]
    assert result["qualification"] == "NOT_ESTABLISHED"
