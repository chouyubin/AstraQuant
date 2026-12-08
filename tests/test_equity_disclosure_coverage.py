from __future__ import annotations

from datetime import datetime
import hashlib
import json
from types import SimpleNamespace

import pytest

import aq_next.data.equity_disclosures as disclosure
from aq_next.data.equity_disclosures import (
    DISCLOSURE_COVERAGE_SCHEMA,
    DISCLOSURE_DOMAIN,
    MAX_DISCLOSURE_BODY_TEXT_BYTES,
    MAX_JSON_ARRAY_ITEMS,
    MAX_JSON_DEPTH,
    MAX_PAGES_PER_COVERAGE,
    MAX_RECORDS_PER_COVERAGE,
    REMOTE_MODEL_INPUT,
    REVISION_LEDGER_SCHEMA,
    DisclosureCoverageError,
    DisclosureCoverageRequest,
    DisclosureEvidenceReceipt,
    DisclosureProviderContract,
    EquityDisclosureProviderRegistry,
    ProviderDisclosureBatch,
    REQUIRED_LOCAL_USES,
    result_digest_for,
    select_as_of_versions,
)
from aq_next.persistence.ledger import ClockReading


CONTRACT_ID = "SSE-ISSUER-DISCLOSURE-CONTROLLED/1"
SOURCE_AS_OF = "2026-10-04T09:00:00+08:00"
ACQUIRED_LOWER = "2026-10-04T09:00:01+08:00"
ACQUIRED_UPPER = "2026-10-04T09:00:02+08:00"


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _sha_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _sha_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _request(cutoff: str = "2026-10-04T09:00:02+08:00") -> DisclosureCoverageRequest:
    return DisclosureCoverageRequest(
        instrument_id="CN.SH.600000",
        issuer_ref="issuer:pub:600000",
        knowledge_cutoff=cutoff,
        scope_ref="scope:exchange-issuer:202610",
        start_at="2026-09-01T00:00:00+08:00",
        end_at=cutoff,
        document_types=("ANNUAL_REPORT", "NOTICE"),
    )


def _record(
    *, document_id="doc-1", revision_id="rev-1", body=b"issuer filing v1",
    published_at="2026-10-02T10:00:00+08:00", available_at="2026-10-02T10:00:05+08:00",
    supersedes=None, withdrawn_at=None, time_precision="EXACT", upstream_updated_at=None,
):
    text = body.decode("utf-8")
    raw_hash = _sha_bytes(body)
    return {
        "document_id": document_id,
        "revision_id": revision_id,
        "issuer_ref": "issuer:pub:600000",
        "instrument_id": "CN.SH.600000",
        "document_type": "NOTICE",
        "title": "发行人公告",
        "source_url": "https://www.sse.com.cn/disclosure/example",
        "published_at": published_at,
        "upstream_updated_at": upstream_updated_at,
        "available_at": available_at,
        "time_precision": time_precision,
        "supersedes_revision_id": supersedes,
        "withdrawn_at": withdrawn_at,
        "content_ref": f"snapshot-content:sha256:{raw_hash}",
        "content_sha256": raw_hash,
        "body_text": text,
        "body_text_sha256": _sha_text(text),
        "extractor_contract_id": "SSE-TEXT-EXTRACT/1",
    }


class FakeEvidenceRepository:
    """Test-owned durable receipt/artifact reader; not a production source."""

    def __init__(self):
        self.receipts = {}
        self.artifacts = {}
        self.reads = []

    def put_receipt(self, ref, kind, payload):
        receipt = DisclosureEvidenceReceipt.from_payload(ref, CONTRACT_ID, kind, payload)
        self.receipts[ref] = receipt
        return ref

    def read_evidence(self, ref):
        self.reads.append(ref)
        return self.receipts.get(ref)

    def read_artifact(self, ref, expected_sha256):
        raw = self.artifacts.get(ref)
        if raw is None or _sha_bytes(raw) != expected_sha256:
            return None
        return raw


class FakeDisclosureAdapter:
    def __init__(self, repository, request, records, *, source_as_of=SOURCE_AS_OF, revision=None, page_sizes=None):
        self.repository = repository
        self.request = request
        self.records = records
        self.source_as_of = source_as_of
        self.revision = revision
        self.page_sizes = page_sizes
        self.calls = 0

    def fetch_disclosures(self, request):
        self.calls += 1
        assert request is self.request
        for row in self.records:
            self.repository.artifacts[row["content_ref"]] = row["body_text"].encode("utf-8")
        query_digest = _sha_text(_canonical(request.query_identity()))
        if self.page_sizes is None:
            chunks = [list(self.records)]
        else:
            chunks = []
            offset = 0
            for size in self.page_sizes:
                chunks.append(list(self.records[offset:offset + size]))
                offset += size
            if offset != len(self.records):
                raise AssertionError("test page_sizes must cover every returned record")
        if not chunks:
            chunks = [[]]
        page_refs = []
        cursor_in = None
        for index, rows in enumerate(chunks, start=1):
            page_ref = f"receipt:page:{index}"
            page_refs.append(page_ref)
            terminal = index == len(chunks)
            cursor_out = "cursor:terminal" if terminal else f"cursor:page:{index}"
            self.repository.put_receipt(
                page_ref,
                "QUERY_PAGE",
                {
                    "query_digest": query_digest,
                    "page_number": index,
                    "page_count": len(chunks),
                    "record_ids": [row["document_id"] for row in rows],
                    "record_count": len(rows),
                    "reported_total": len(self.records),
                    "cursor_in": cursor_in,
                    "cursor_out": cursor_out,
                    "stable_view_ref": "view:sse-20261004-0900",
                    "terminal": terminal,
                    "records_sha256": _sha_text(_canonical(rows)),
                    "source_as_of": self.source_as_of,
                },
            )
            cursor_in = cursor_out
        issuer_ref = "receipt:issuer:600000"
        self.repository.put_receipt(
            issuer_ref,
            "ISSUER_MAPPING",
            {
                "query_digest": query_digest,
                "instrument_id": "CN.SH.600000",
                "issuer_ref": "issuer:pub:600000",
                "effective_from": "2020-01-01T00:00:00+08:00",
                "effective_until": None,
            },
        )
        basis_ref = "receipt:rights-basis:sse"
        permitted = ["LOCAL_PAPER_RESEARCH", "LOCAL_MODEL_INPUT"]
        limitations = ["NONCOMMERCIAL_LOCAL_RESEARCH_ONLY"]
        self.repository.put_receipt(
            basis_ref,
            "RIGHTS_BASIS",
            {"basis_id": "SSE-LICENSE-STATEMENT-REVIEWED", "permitted_uses": permitted, "limitations": limitations},
        )
        rights_ref = "receipt:rights:sse"
        self.repository.put_receipt(
            rights_ref,
            "RIGHTS",
            {
                "query_digest": query_digest,
                "basis_refs": [basis_ref],
                "permitted_uses": permitted,
                "limitations": limitations,
            },
        )
        revision_artifact_ref = None
        revision_receipt_ref = None
        if self.revision is not None:
            revision_bytes = _canonical(self.revision).encode("utf-8")
            revision_hash = _sha_bytes(revision_bytes)
            revision_artifact_ref = f"snapshot-content:sha256:{revision_hash}"
            self.repository.artifacts[revision_artifact_ref] = revision_bytes
            revision_receipt_ref = "receipt:revision-ledger"
            self.repository.put_receipt(
                revision_receipt_ref,
                "REVISION_LEDGER",
                {
                    "query_digest": query_digest,
                    "instrument_id": "CN.SH.600000",
                    "issuer_ref": "issuer:pub:600000",
                    "ledger_ref": revision_artifact_ref,
                    "ledger_sha256": revision_hash,
                    "complete_through": self.revision["complete_through"],
                    "revisions_sha256": _sha_text(_canonical(self.revision["revisions"])),
                },
            )
        return ProviderDisclosureBatch(
            source_as_of=self.source_as_of,
            records=tuple(self.records),
            page_receipt_refs=tuple(page_refs),
            issuer_mapping_receipt_ref=issuer_ref,
            rights_receipt_ref=rights_ref,
            revision_ledger_ref=revision_artifact_ref,
            revision_ledger_receipt_ref=revision_receipt_ref,
        )


def _revision(row, *, supersedes=None, withdrawn_at=None):
    return {
        "document_id": row["document_id"],
        "revision_id": row["revision_id"],
        "document_type": row["document_type"],
        "published_at": row["published_at"],
        "available_at": row["available_at"],
        "time_precision": row["time_precision"],
        "supersedes_revision_id": supersedes,
        "withdrawn_at": withdrawn_at,
        "content_sha256": row["content_sha256"],
    }


def _make_registry(request=None, records=None, *, revision=None, source_as_of=SOURCE_AS_OF, rights_uses=None, page_sizes=None):
    request = request or _request()
    repository = FakeEvidenceRepository()
    records = records if records is not None else [_record()]
    adapter = FakeDisclosureAdapter(repository, request, records, source_as_of=source_as_of, revision=revision, page_sizes=page_sizes)

    def record_acquisition(reading, query_digest):
        ref = "receipt:acquisition:1"
        repository.put_receipt(
            ref,
            "ACQUISITION",
            {
                "query_digest": query_digest,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
                "origin": reading.origin,
            },
        )
        return ref

    if rights_uses is not None:
        # Replace only the controlled rights evidence returned by the fake adapter.
        original_fetch = adapter.fetch_disclosures

        def fetch_with_rights(req):
            batch = original_fetch(req)
            query_digest = _sha_text(_canonical(req.query_identity()))
            permitted = list(rights_uses)
            limitations = ["NONCOMMERCIAL_LOCAL_RESEARCH_ONLY"]
            basis_ref = "receipt:rights-basis:sse"
            repository.put_receipt(basis_ref, "RIGHTS_BASIS", {"basis_id": "SSE-LICENSE-STATEMENT-REVIEWED", "permitted_uses": permitted, "limitations": limitations})
            repository.put_receipt(batch.rights_receipt_ref, "RIGHTS", {"query_digest": query_digest, "basis_refs": [basis_ref], "permitted_uses": permitted, "limitations": limitations})
            return batch

        adapter.fetch_disclosures = fetch_with_rights
        # The exact adapter registration expects FakeDisclosureAdapter; the
        # replacement is a bound instance method, so restore class identity.

    registration = DisclosureProviderContract(
        provider_contract_id=CONTRACT_ID,
        adapter_type=FakeDisclosureAdapter,
        adapter=adapter,
        read_evidence=repository.read_evidence,
        read_artifact=repository.read_artifact,
        extract_text=lambda raw: raw.decode("utf-8"),
        extractor_contract_id="SSE-TEXT-EXTRACT/1",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading and reading.origin == "CONTROLLED_TRUSTED_TEST_CLOCK",
        record_acquisition=record_acquisition,
    )
    return EquityDisclosureProviderRegistry((registration,)), adapter, repository, request


def _trusted_clock(lower=ACQUIRED_LOWER, upper=ACQUIRED_UPPER):
    return lambda: ClockReading(datetime.fromisoformat(lower), datetime.fromisoformat(upper), "CONTROLLED_TRUSTED_TEST_CLOCK")


def _ledger(records, *, complete_through="2026-10-04T09:00:02+08:00", revisions=None):
    return {
        "schema_id": REVISION_LEDGER_SCHEMA,
        "provider_contract_id": CONTRACT_ID,
        "instrument_id": "CN.SH.600000",
        "issuer_ref": "issuer:pub:600000",
        "complete_through": complete_through,
        "revisions": revisions if revisions is not None else [_revision(row) for row in records],
    }


def test_registered_provider_issues_detached_present_with_closed_evidence():
    registry, adapter, repository, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())

    assert adapter.calls == 1
    assert result["schema_id"] == DISCLOSURE_COVERAGE_SCHEMA
    assert result["source_domain"] == DISCLOSURE_DOMAIN
    assert result["status"] == "PRESENT"
    assert result["query"]["pagination"] == {
        "page_count": 1,
        "record_count": 1,
        "reported_total": 1,
        "final_cursor_ref": "cursor:terminal",
        "stable_view_ref": "view:sse-20261004-0900",
        "closed": True,
    }
    assert result["time_basis"]["acquired_at"] == ACQUIRED_UPPER
    assert result["result_digest"] == result_digest_for(result)
    adapter.records[0]["title"] = "caller changed adapter-owned row"
    assert result["records"][0]["title"] == "发行人公告"
    qualified = registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert qualified.status == "PRESENT"
    assert qualified.as_dict() == result

    exposed = qualified.as_dict()
    exposed["records"][0]["body_text"] = "caller mutation"
    assert qualified.as_dict()["records"][0]["body_text"] == "issuer filing v1"
    assert qualified.canonical_json() != _canonical(exposed)
    assert repository.reads


def test_acquisition_clock_is_sampled_after_provider_fetch():
    registry, adapter, _, request = _make_registry()
    observed = []

    def source_clock():
        assert adapter.calls == 1
        observed.append("sampled-after-fetch")
        return ClockReading(datetime.fromisoformat(ACQUIRED_LOWER), datetime.fromisoformat(ACQUIRED_UPPER), "CONTROLLED_TRUSTED_TEST_CLOCK")

    registry.issue_coverage(CONTRACT_ID, request, source_clock=source_clock)
    assert observed == ["sampled-after-fetch"]


def test_multi_page_query_requires_contiguous_cursor_and_complete_unique_rows():
    rows = [
        _record(document_id="doc-1", revision_id="rev-1", body=b"notice one"),
        _record(document_id="doc-2", revision_id="rev-1", body=b"notice two"),
    ]
    registry, _, _, request = _make_registry(records=rows, page_sizes=(1, 1))
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert result["query"]["pagination"]["page_count"] == 2
    assert result["query"]["pagination"]["record_count"] == 2
    assert result["coverage"]["closure_refs"] == ["receipt:page:1", "receipt:page:2"]
    assert registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff).status == "PRESENT"


def test_rehashed_copied_json_cannot_mint_no_event_or_rights():
    registry, _, _, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())

    copied = json.loads(_canonical(result))
    copied["status"] = "NO_EVENT"
    copied["records"] = []
    copied["result_digest"] = result_digest_for(copied)
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.validate_coverage(copied, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert exc.value.code in {"QUERY_PAGINATION_MISMATCH", "QUERY_PAGE_RECORD_MISMATCH", "DISCLOSURE_STATUS_MISMATCH"}

    forged_rights = json.loads(_canonical(result))
    forged_rights["rights"]["permitted_uses"].append("REMOTE_MODEL_INPUT")
    forged_rights["result_digest"] = result_digest_for(forged_rights)
    with pytest.raises(DisclosureCoverageError) as rights_exc:
        registry.validate_coverage(
            forged_rights,
            instrument_id=request.instrument_id,
            knowledge_cutoff=request.knowledge_cutoff,
            required_uses=(REMOTE_MODEL_INPUT,),
        )
    assert rights_exc.value.code == "RIGHTS_EVIDENCE_MISMATCH"


def test_only_a_closed_zero_result_query_qualifies_as_no_event():
    registry, _, _, request = _make_registry(records=[])
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert result["status"] == "NO_EVENT"
    assert result["records"] == []
    assert result["query"]["pagination"]["reported_total"] == 0
    assert registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff).status == "NO_EVENT"


def test_historical_no_event_requires_a_complete_publisher_revision_ledger():
    request = _request(SOURCE_AS_OF)
    ledger = _ledger([], complete_through=SOURCE_AS_OF)
    registry, _, _, _ = _make_registry(request, [], revision=ledger)
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert result["status"] == "NO_EVENT"
    assert result["time_basis"]["kind"] == "PUBLISHER_REVISION_HISTORY"
    assert result["time_basis"]["complete_through"] == SOURCE_AS_OF


@pytest.mark.parametrize(
    ("mutate", "expected"),
    [
        (lambda payload: payload.update(terminal=False), "QUERY_NOT_CLOSED"),
        (lambda payload: payload.update(reported_total=1), "QUERY_TOTAL_MISMATCH"),
        (lambda payload: payload.update(stable_view_ref="view:changed"), "QUERY_PAGINATION_MISMATCH"),
    ],
)
def test_no_event_does_not_hide_unclosed_or_unstable_pagination(mutate, expected):
    registry, _, repository, request = _make_registry(records=[])
    adapter = registry._contracts[CONTRACT_ID].adapter
    # Materialize one well-formed batch and then corrupt the source-backed receipt.
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    reference = result["coverage"]["closure_refs"][0]
    receipt = repository.receipts[reference]
    payload = receipt.payload()
    mutate(payload)
    repository.receipts[reference] = DisclosureEvidenceReceipt.from_payload(reference, CONTRACT_ID, "QUERY_PAGE", payload)
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert exc.value.code == expected
    assert adapter.calls == 1


def test_first_seen_cannot_backdate_using_replay_cutoff():
    request = _request("2026-09-15T12:00:00+08:00")
    old_row = _record(
        published_at="2026-09-10T10:00:00+08:00",
        available_at="2026-09-10T10:00:01+08:00",
    )
    registry, adapter, _, _ = _make_registry(request, [old_row], source_as_of=SOURCE_AS_OF)
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert exc.value.code == "HISTORICAL_DISCLOSURE_UNPROVEN"
    assert adapter.calls == 1


def test_publisher_revision_ledger_selects_cutoff_version_without_backdating_acquisition():
    request = _request("2026-09-15T12:00:00+08:00")
    original = _record(
        published_at="2026-09-10T10:00:00+08:00",
        available_at="2026-09-10T10:00:01+08:00",
    )
    correction = _record(
        revision_id="rev-2",
        body=b"corrected filing v2",
        published_at=original["published_at"],
        available_at="2026-10-01T08:00:00+08:00",
        supersedes="rev-1",
    )
    ledger = _ledger(
        [original, correction],
        complete_through="2026-10-03T00:00:00+08:00",
        revisions=[
            _revision(original, withdrawn_at="2026-10-02T08:00:00+08:00"),
            _revision(correction, supersedes="rev-1"),
        ],
    )
    # The adapter's as-of query returns the original text; future correction is
    # present only in the independently resolved revision ledger.
    registry, _, _, _ = _make_registry(request, [original], revision=ledger)
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert result["time_basis"]["kind"] == "PUBLISHER_REVISION_HISTORY"
    assert result["time_basis"]["acquired_at"] == ACQUIRED_UPPER
    assert [row["revision_id"] for row in result["records"]] == ["rev-1"]
    assert result["records"][0]["body_text"] == "issuer filing v1"
    assert result["records"][0]["withdrawn_at"] is None
    assert registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff).status == "PRESENT"


def test_revision_ledger_must_be_complete_through_cutoff_and_record_must_match_selected_version():
    request = _request("2026-09-15T12:00:00+08:00")
    original = _record(published_at="2026-09-10T10:00:00+08:00", available_at="2026-09-10T10:00:01+08:00")
    incomplete = _ledger([original], complete_through="2026-09-14T00:00:00+08:00")
    registry, _, _, _ = _make_registry(request, [original], revision=incomplete)
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert exc.value.code == "REVISION_HISTORY_INCOMPLETE"

    correction = _record(
        revision_id="rev-2", body=b"corrected", published_at=original["published_at"],
        available_at="2026-09-12T09:00:00+08:00", supersedes="rev-1",
    )
    complete = _ledger(
        [original, correction], complete_through="2026-10-03T00:00:00+08:00",
        revisions=[_revision(original), _revision(correction, supersedes="rev-1")],
    )
    wrong_as_of = _make_registry(request, [original], revision=complete)[0]
    with pytest.raises(DisclosureCoverageError) as changed_exc:
        wrong_as_of.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert changed_exc.value.code == "REVISION_SELECTION_MISMATCH"


@pytest.mark.parametrize("shape", ["depth", "array_items"])
def test_revision_ledger_preflight_rejects_unbounded_json_before_materialization(monkeypatch, shape):
    base = _canonical(_ledger([], complete_through=SOURCE_AS_OF))
    if shape == "depth":
        revisions = "[" * (MAX_JSON_DEPTH + 1) + "0" + "]" * (MAX_JSON_DEPTH + 1)
    else:
        revisions = "[" + ",".join("0" for _ in range(MAX_JSON_ARRAY_ITEMS + 1)) + "]"
    raw = base.replace('"revisions":[]', '"revisions":' + revisions).encode("utf-8")
    digest = _sha_bytes(raw)
    ref = "snapshot-content:sha256:" + digest
    contract = SimpleNamespace(
        provider_contract_id=CONTRACT_ID,
        read_artifact=lambda artifact_ref, expected: raw if artifact_ref == ref and expected == digest else None,
    )
    request = _request(SOURCE_AS_OF)
    original_loads = disclosure.json.loads
    parse_hits = []

    def observed_loads(value, *args, **kwargs):
        parse_hits.append(value)
        return original_loads(value, *args, **kwargs)

    monkeypatch.setattr(disclosure.json, "loads", observed_loads)
    with pytest.raises(DisclosureCoverageError) as exc:
        disclosure._read_revision_ledger(contract, ref, digest, {}, request)
    assert exc.value.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED"
    assert parse_hits == []


def test_oversized_revision_ledger_is_rejected_before_digest_or_decode(monkeypatch):
    raw = b"\xff"
    ref = "snapshot-content:sha256:" + "0" * 64
    contract = SimpleNamespace(provider_contract_id=CONTRACT_ID, read_artifact=lambda artifact_ref, expected: raw)
    request = _request(SOURCE_AS_OF)
    monkeypatch.setattr(disclosure, "MAX_DISCLOSURE_ARTIFACT_BYTES", 0)
    digest_calls = []
    monkeypatch.setattr(disclosure, "_sha256_bytes", lambda value: digest_calls.append(value))

    with pytest.raises(DisclosureCoverageError) as exc:
        disclosure._read_revision_ledger(contract, ref, "0" * 64, {}, request)
    assert exc.value.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED"
    assert digest_calls == []


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (b"\xff", "REVISION_LEDGER_INVALID"),
        (b'{"schema_id":"first","schema_id":"second"}', "REVISION_LEDGER_INVALID"),
    ],
)
def test_revision_ledger_encoding_and_duplicate_shape_errors_are_domain_errors(raw, expected):
    digest = _sha_bytes(raw)
    ref = "snapshot-content:sha256:" + digest
    contract = SimpleNamespace(
        provider_contract_id=CONTRACT_ID,
        read_artifact=lambda artifact_ref, requested_digest: raw if artifact_ref == ref and requested_digest == digest else None,
    )
    with pytest.raises(DisclosureCoverageError) as exc:
        disclosure._read_revision_ledger(contract, ref, digest, {}, _request(SOURCE_AS_OF))
    assert exc.value.code == expected


def test_future_record_and_date_precision_are_not_used_before_available_boundary():
    request = _request("2026-09-15T12:00:00+08:00")
    future = _record(
        published_at="2026-09-10T10:00:00+08:00",
        available_at="2026-10-01T08:00:00+08:00",
    )
    registry, _, _, _ = _make_registry(request, [future], source_as_of=SOURCE_AS_OF)
    with pytest.raises(DisclosureCoverageError) as future_exc:
        registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert future_exc.value.code == "DISCLOSURE_TIME_INVALID"

    same_day = _request("2026-09-20T12:00:00+08:00")
    date_only = _record(
        published_at="2026-09-20T00:00:00+08:00",
        available_at="2026-09-20T00:00:00+08:00",
        time_precision="DATE",
    )
    registry, _, _, _ = _make_registry(same_day, [date_only], source_as_of="2026-09-20T12:00:00+08:00")
    with pytest.raises(DisclosureCoverageError) as date_exc:
        registry.issue_coverage(CONTRACT_ID, same_day, source_clock=_trusted_clock(
            "2026-09-20T12:00:01+08:00", "2026-09-20T12:00:02+08:00"
        ))
    assert date_exc.value.code in {"DATE_PRECISION_NOT_CONSERVATIVE", "DISCLOSURE_TIME_INVALID"}


@pytest.mark.parametrize("bad", ["raw-hash", "extractor-text"])
def test_original_artifact_and_extracted_body_are_rechecked(bad):
    registry, _, repository, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    record = result["records"][0]
    if bad == "raw-hash":
        repository.artifacts[record["content_ref"]] = b"different bytes"
        expected = "SOURCE_ARTIFACT_NOT_READY"
    else:
        original_extract = registry._contracts[CONTRACT_ID].extract_text
        contract = registry._contracts[CONTRACT_ID]
        object.__setattr__(contract, "extract_text", lambda raw: "text not in original source")
        expected = "DISCLOSURE_EXTRACTION_MISMATCH"
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert exc.value.code == expected


def test_missing_local_model_right_and_unregistered_adapter_fail_closed():
    request = _request()
    registry, _, _, _ = _make_registry(request, rights_uses=("LOCAL_PAPER_RESEARCH",))
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    assert exc.value.code == "RIGHTS_NOT_GRANTED"

    class DerivedAdapter(FakeDisclosureAdapter):
        pass

    repo = FakeEvidenceRepository()
    derived = DerivedAdapter(repo, request, [])
    with pytest.raises(DisclosureCoverageError) as unregistered:
        EquityDisclosureProviderRegistry((DisclosureProviderContract(
            provider_contract_id=CONTRACT_ID,
            adapter_type=FakeDisclosureAdapter,
            adapter=derived,
            read_evidence=repo.read_evidence,
            read_artifact=repo.read_artifact,
            extract_text=lambda raw: raw.decode("utf-8"),
            extractor_contract_id="SSE-TEXT-EXTRACT/1",
            verify_trusted_clock=lambda reading: True,
            record_acquisition=lambda reading, digest: "receipt:acq",
        ),))
    assert unregistered.value.code == "DISCLOSURE_ADAPTER_UNREGISTERED"


def test_persisted_receipts_are_revalidated_after_registry_reconstruction():
    registry, _, repository, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    reads_before = len(repository.reads)

    contract = registry._contracts[CONTRACT_ID]
    reconstructed = EquityDisclosureProviderRegistry((contract,))
    qualified = reconstructed.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert qualified.status == "PRESENT"
    assert len(repository.reads) > reads_before

    original_receipt = repository.receipts.pop("receipt:page:1")
    with pytest.raises(DisclosureCoverageError) as exc:
        reconstructed.validate_coverage(result, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert exc.value.code == "SOURCE_EVIDENCE_UNAVAILABLE"
    repository.receipts["receipt:page:1"] = original_receipt


@pytest.mark.parametrize(
    ("field", "replacement", "expected"),
    [
        ("instrument_id", "CN.SZ.000001", "DISCLOSURE_SCOPE_MISMATCH"),
        ("knowledge_cutoff", "2026-10-04T08:59:00+08:00", "DISCLOSURE_CUTOFF_MISMATCH"),
    ],
)
def test_coverage_is_bound_to_exact_security_and_cutoff(field, replacement, expected):
    registry, _, _, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    kwargs = {"instrument_id": request.instrument_id, "knowledge_cutoff": request.knowledge_cutoff}
    kwargs[field] = replacement
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.validate_coverage(result, **kwargs)
    assert exc.value.code == expected


def test_first_seen_requires_original_trusted_clock_type_and_exact_subclass_registration():
    registry, _, _, request = _make_registry()
    fake = type("ClockLike", (), {"lower": datetime.fromisoformat(ACQUIRED_LOWER), "upper": datetime.fromisoformat(ACQUIRED_UPPER), "origin": "CONTROLLED_TRUSTED_TEST_CLOCK"})()
    with pytest.raises(DisclosureCoverageError) as exc:
        registry.issue_coverage(CONTRACT_ID, request, source_clock=fake)
    assert exc.value.code == "TRUSTED_ACQUISITION_CLOCK_REQUIRED"


def test_revision_selector_uses_only_versions_available_by_cutoff():
    original = _revision(_record(available_at="2026-09-10T10:00:01+08:00"))
    future = _revision(
        _record(revision_id="rev-2", body=b"future correction", available_at="2026-10-01T08:00:00+08:00"),
        supersedes="rev-1",
    )
    selected = select_as_of_versions([original, future], "2026-09-15T12:00:00+08:00")
    assert selected["doc-1"]["revision_id"] == "rev-1"


def test_unknown_shape_and_boolean_counts_are_rejected():
    registry, _, _, request = _make_registry(records=[])
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())
    extra = dict(result)
    extra["claimed_qualified"] = True
    with pytest.raises(DisclosureCoverageError) as extra_exc:
        registry.validate_coverage(extra, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert extra_exc.value.code == "STRUCTURE_INVALID"

    boolean_count = json.loads(_canonical(result))
    boolean_count["query"]["pagination"]["page_count"] = True
    boolean_count["result_digest"] = result_digest_for(boolean_count)
    with pytest.raises(DisclosureCoverageError) as bool_exc:
        registry.validate_coverage(boolean_count, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert bool_exc.value.code == "INTEGER_INVALID"


def test_non_truncating_record_page_and_body_limits_reject_oversized_evidence():
    registry, _, _, request = _make_registry()
    result = registry.issue_coverage(CONTRACT_ID, request, source_clock=_trusted_clock())

    too_many_rows = json.loads(_canonical(result))
    too_many_rows["records"] = [{} for _ in range(MAX_RECORDS_PER_COVERAGE + 1)]
    too_many_rows["result_digest"] = result_digest_for(too_many_rows)
    with pytest.raises(DisclosureCoverageError) as rows_exc:
        registry.validate_coverage(too_many_rows, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert rows_exc.value.code == "DISCLOSURE_RECORD_LIMIT_EXCEEDED"

    too_many_pages = json.loads(_canonical(result))
    too_many_pages["coverage"]["closure_refs"] = ["receipt:page:1"] * (MAX_PAGES_PER_COVERAGE + 1)
    too_many_pages["result_digest"] = result_digest_for(too_many_pages)
    with pytest.raises(DisclosureCoverageError) as pages_exc:
        registry.validate_coverage(too_many_pages, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert pages_exc.value.code == "DISCLOSURE_PAGE_LIMIT_EXCEEDED"

    too_much_text = json.loads(_canonical(result))
    oversized_text = "x" * (MAX_DISCLOSURE_BODY_TEXT_BYTES + 1)
    too_much_text["records"][0]["body_text"] = oversized_text
    too_much_text["records"][0]["body_text_sha256"] = _sha_text(oversized_text)
    too_much_text["result_digest"] = result_digest_for(too_much_text)
    with pytest.raises(DisclosureCoverageError) as text_exc:
        registry.validate_coverage(too_much_text, instrument_id=request.instrument_id, knowledge_cutoff=request.knowledge_cutoff)
    assert text_exc.value.code == "DISCLOSURE_BODY_LIMIT_EXCEEDED"


def test_repeated_large_body_alias_is_rejected_before_expanded_json_is_built():
    shared_body = "x" * 1_000_000
    payload = {
        "records": [{"body_text": shared_body} for _ in range(20)],
        "source": "controlled-test",
    }
    with pytest.raises(DisclosureCoverageError) as exc:
        DisclosureEvidenceReceipt.from_payload("receipt:bounded-alias", CONTRACT_ID, "QUERY_PAGE", payload)
    assert exc.value.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED"


@pytest.mark.parametrize("shape", ["array", "depth"])
def test_persisted_receipt_json_shape_is_bounded_before_parse(shape):
    if shape == "array":
        raw = _canonical({"refs": [None] * (MAX_JSON_ARRAY_ITEMS + 1)})
    else:
        raw = "[" * (MAX_JSON_DEPTH + 1) + "null" + "]" * (MAX_JSON_DEPTH + 1)
    receipt = DisclosureEvidenceReceipt(
        "receipt:bounded-shape", CONTRACT_ID, "QUERY_PAGE", raw, _sha_text(raw)
    )
    with pytest.raises(DisclosureCoverageError) as exc:
        receipt.payload()
    assert exc.value.code == "SOURCE_RECEIPT_LIMIT_EXCEEDED"

