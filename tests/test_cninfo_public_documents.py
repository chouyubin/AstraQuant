"""Tiny synthetic PDFs and isolated original receipts; no public HTTP or accounts."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import base64
import hashlib
from io import BytesIO
import multiprocessing
import time
from types import SimpleNamespace

import pytest

import aq_next.data.cninfo_public_documents as documents
from aq_next.data.cninfo_disclosure_adapter import CNInfoPublicNoticeService, CNInfoPublicObservationAcquirer
from aq_next.data.equity_disclosures import DisclosureCoverageError
from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
from aq_next.data.snapshots import SnapshotStore
from test_cninfo_disclosure_adapter import _notice_query_row
from test_disclosure_source_archive import (
    _FakeCNInfoPublicSource, _inspect_cold_profile, _cold_disclosure_inventory, _public_page, _public_request,
)


def _pdf(*, blank=False, encrypted=False, pages=1, content=b"SYNTHETIC NOTICE ONLY"):
    from pypdf import PdfWriter
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject
    writer = PdfWriter()
    for index in range(pages):
        page = writer.add_blank_page(width=200, height=200)
        if not blank and index == 0:
            font = DictionaryObject({NameObject("/Type"): NameObject("/Font"), NameObject("/Subtype"): NameObject("/Type1"),
                                     NameObject("/BaseFont"): NameObject("/Helvetica")})
            page[NameObject("/Resources")] = DictionaryObject({NameObject("/Font"): DictionaryObject({NameObject("/F1"): font})})
            stream = DecodedStreamObject()
            stream.set_data(b"BT /F1 12 Tf 10 100 Td (" + content + b") Tj ET")
            page[NameObject("/Contents")] = writer._add_object(stream)
    if encrypted:
        writer.encrypt("synthetic-fixture-password")
    output = BytesIO()
    writer.write(output)
    return output.getvalue()


@pytest.fixture
def document_case(tmp_path, isolated_profile_lease_factory, monkeypatch):
    profile = tmp_path / "synthetic-profile"
    lease = isolated_profile_lease_factory(profile)
    store = SnapshotStore(profile / "imports", profile_lease=lease)
    state = {"revoked": False, "checks": 0}

    def admission():
        state["checks"] += 1
        lease.assert_owner()
        if state["revoked"]:
            raise DisclosureCoverageError("SYNTHETIC_POLICY_REVOKED", "fixture", "controlled revocation")
        return research_policy_metadata(PERSONAL_LOCAL_RESEARCH)

    service = CNInfoPublicNoticeService(profile_lease=lease, snapshot_store=store, document_admission=admission)
    row = _notice_query_row("synthetic-notice")
    source = _FakeCNInfoPublicSource({1: _public_page(1, [row])})
    notice = CNInfoPublicObservationAcquirer(service._archive, _opener=source).query_notices(_public_request())
    calls, pdf = [], _pdf()

    def worker(request, *, deadline, current):
        assert lease._active_operations == {}, "lease must not be held across HTTP or parsing"
        current()
        assert time.monotonic() < deadline
        calls.append(request)
        if request["operation"] == "fetch":
            return {"status": "RESPONSE_RECEIVED", "http_status": 200, "content_type": "application/pdf",
                    "body": base64.b64encode(pdf).decode("ascii")}
        return documents._parse_pdf(base64.b64decode(request["raw"], validate=True))

    monkeypatch.setattr(documents, "_run_worker", worker)
    return SimpleNamespace(profile=profile, lease=lease, store=store, service=service, archive=service._archive,
                           notice=notice, query={"notice_receipt_ref": notice["receipt_ref"], "document_ids": ["synthetic-notice"]},
                           calls=calls, pdf=pdf, state=state, admission=admission, worker=worker)


def test_original_receipt_pdf_text_and_cold_closure_remain_unqualified(document_case):
    case = document_case
    value = case.service.query_documents(case.query)
    assert len(case.calls) == 2 and [row["operation"] for row in case.calls] == ["fetch", "parse"]
    row, = value["documents"]
    assert row["body_text"] == "SYNTHETIC NOTICE ONLY"
    assert row["raw_sha256"] == hashlib.sha256(case.pdf).hexdigest()
    assert row["text_sha256"] == hashlib.sha256(row["body_text"].encode()).hexdigest()
    assert row["published_at"] == case.notice["records"][0]["published_at"]
    assert row["first_observed_at"] != row["published_at"]
    assert row["metadata_observed_at"] == case.notice["observed_at"]
    assert value["text_document_count"] == value["downloaded_document_count"] == 1
    assert value["qualification"] == "NOT_ESTABLISHED" and value["rights_status"] == value["coverage_status"] == "UNKNOWN"
    assert value["model_input_authorized"] is value["execution_authorized"] is False
    assert value["notice_observation"] == case.notice
    reread = case.service.read_documents({"document_receipt_ref": value["document_receipt_ref"]})
    assert reread == value and len(case.calls) == 2
    selected = case.service.read_documents_for_notice(case.notice["receipt_ref"], datetime.now(timezone.utc).isoformat())
    assert selected["observation"] == value and selected["scan_limit_reached"] is False
    cold = _inspect_cold_profile(case.profile)
    assert cold["result"] == "PASS", cold
    assert cold["facts"]["receipt_kind_counts"][documents.DOCUMENT_KIND] == 1
    assert cold["facts"]["qualification"] == "NOT_GRANTED"


@pytest.mark.parametrize("change", ["url", "policy", "unknown_id", "duplicate", "too_many"])
def test_payload_cannot_choose_url_policy_or_unobserved_document(document_case, change):
    case = document_case
    query = deepcopy(case.query)
    if change == "url":
        query["url"] = "https://static.cninfo.com.cn/finalpage/2026-10-09/arbitrary.pdf"
    elif change == "policy":
        query["research_policy_mode"] = "PERSONAL_LOCAL_RESEARCH"
    elif change == "unknown_id":
        query["document_ids"] = ["not-observed"]
    elif change == "duplicate":
        query["document_ids"] *= 2
    else:
        query["document_ids"] = [str(i) for i in range(5)]
    with pytest.raises(DisclosureCoverageError):
        case.service.query_documents(query)
    assert case.calls == []


def test_missing_admission_strict_stale_and_foreign_receipts_fail_before_network(document_case, tmp_path, isolated_profile_lease_factory):
    case = document_case
    missing = CNInfoPublicNoticeService(profile_lease=case.lease, snapshot_store=case.store)
    with pytest.raises(DisclosureCoverageError, match="CNINFO_DOCUMENT_ADMISSION_REQUIRED"):
        missing.query_documents(case.query)
    strict = CNInfoPublicNoticeService(profile_lease=case.lease, snapshot_store=case.store,
                                      document_admission=lambda: research_policy_metadata("STRICT"))
    with pytest.raises(DisclosureCoverageError, match="CNINFO_DOCUMENT_PERSONAL_POLICY_REQUIRED"):
        strict.query_documents(case.query)
    acquirer = documents.CNInfoPublicDocumentAcquirer(case.archive, document_admission=case.admission,
        _clock=lambda: datetime.fromisoformat(case.notice["observed_at"]) + timedelta(days=2))
    with pytest.raises(DisclosureCoverageError, match="CNINFO_DOCUMENT_METADATA_EXPIRED"):
        acquirer.query_documents(case.notice["receipt_ref"], case.query["document_ids"])
    other_lease = isolated_profile_lease_factory(tmp_path / "other-synthetic-profile")
    other = CNInfoPublicNoticeService(profile_lease=other_lease,
        snapshot_store=SnapshotStore(other_lease.profile_root / "imports", profile_lease=other_lease),
        document_admission=lambda: research_policy_metadata(PERSONAL_LOCAL_RESEARCH))
    with pytest.raises(DisclosureCoverageError, match="SOURCE_ATTEMPT_UNAVAILABLE"):
        other.query_documents(case.query)
    assert case.calls == []
    value = case.service.query_documents(case.query)
    with pytest.raises(DisclosureCoverageError, match="CNINFO_DOCUMENT_RECEIPT_UNAVAILABLE"):
        other.read_documents({"document_receipt_ref": value["document_receipt_ref"]})


@pytest.mark.parametrize("phase", ["before", "after_fetch", "after_parse"])
def test_policy_revocation_is_not_supplier_failure_and_cannot_commit(document_case, monkeypatch, phase):
    case = document_case
    if phase == "before":
        case.state["revoked"] = True
    def worker(request, **kwargs):
        value = case.worker(request, **kwargs)
        if (phase, request["operation"]) in {("after_fetch", "fetch"), ("after_parse", "parse")}:
            case.state["revoked"] = True
        return value
    monkeypatch.setattr(documents, "_run_worker", worker)
    with pytest.raises(DisclosureCoverageError, match="SYNTHETIC_POLICY_REVOKED"):
        case.service.query_documents(case.query)
    assert _inspect_cold_profile(case.profile)["facts"]["receipt_kind_counts"].get(documents.DOCUMENT_KIND, 0) == 0


def test_parser_timeout_preserves_exact_pdf_and_does_not_claim_text(document_case, monkeypatch):
    case = document_case
    def worker(request, **kwargs):
        if request["operation"] == "parse":
            raise documents._WorkerFailure("WORKER_TIMEOUT")
        return case.worker(request, **kwargs)
    monkeypatch.setattr(documents, "_run_worker", worker)
    value = case.service.query_documents(case.query)
    row, = value["documents"]
    assert row["text_status"] == "PARSER_TIMEOUT" and row["body_text"] is None
    assert row["text_ref"] is None and value["text_document_count"] == 0
    assert case.archive.read_artifact(row["raw_ref"], row["raw_sha256"]) == case.pdf
    assert _inspect_cold_profile(case.profile)["result"] == "PASS"


def test_total_response_bound_leaves_unrequested_body_missing_without_an_extra_fetch(document_case, monkeypatch):
    case = document_case
    source = _FakeCNInfoPublicSource({1: _public_page(2, [_notice_query_row("first"), _notice_query_row("second")])})
    notice = CNInfoPublicObservationAcquirer(case.archive, _opener=source).query_notices(_public_request())
    monkeypatch.setattr(documents, "MAX_TOTAL_BYTES", len(case.pdf))
    value = case.service.query_documents({"notice_receipt_ref": notice["receipt_ref"], "document_ids": ["first", "second"]})
    assert [call["operation"] for call in case.calls] == ["fetch", "parse"]
    assert value["requested_document_count"] == 2 and value["text_document_count"] == 1
    missing = value["documents"][1]
    assert missing["download_status"] == "TOTAL_LIMIT" and missing["raw_ref"] is None
    assert missing["body_text"] is None and missing["first_observed_at"] is None
    assert value["coverage_status"] == "UNKNOWN"
    assert _inspect_cold_profile(case.profile)["result"] == "PASS"


def test_lease_close_after_fetch_cannot_parse_or_commit(document_case, monkeypatch):
    from aq_next.persistence.profile_lease import ProfileLeaseError
    case = document_case
    def worker(request, **kwargs):
        value = case.worker(request, **kwargs)
        case.lease.close()
        return value
    monkeypatch.setattr(documents, "_run_worker", worker)
    with pytest.raises(ProfileLeaseError):
        case.service.query_documents(case.query)
    assert [call["operation"] for call in case.calls] == ["fetch"]


@pytest.mark.parametrize("mutation", ["missing_original", "unknown_extractor", "invalid_status_type"])
def test_inconsistent_document_facts_are_not_cold_validated(document_case, mutation):
    case = document_case
    value = case.service.query_documents(case.query)
    payload = case.archive.read_unqualified_document_observation(value["document_receipt_ref"])
    row = payload["documents"][0]
    if mutation == "missing_original":
        row.update(raw_ref=None, raw_sha256=None, raw_size=None, first_observed_at=None)
    elif mutation == "unknown_extractor":
        row["extractor_contract_id"] = "UNVERIFIED-EXTRACTOR"
    else:
        row["text_status"] = {"EXTRACTED_TEXT": True}
    changed = case.archive.put_evidence(documents.DOCUMENT_KIND, payload)
    with pytest.raises(DisclosureCoverageError):
        case.service.read_documents({"document_receipt_ref": changed.reference})
    assert _inspect_cold_profile(case.profile)["result"] == "FAIL"


@pytest.mark.parametrize("mutation", ["url", "parent_hash", "parent_ref", "text_ref"])
def test_document_parent_and_artifact_tampering_fail_hot_and_cold_read(document_case, mutation):
    case = document_case
    value = case.service.query_documents(case.query)
    payload = case.archive.read_unqualified_document_observation(value["document_receipt_ref"])
    if mutation == "url":
        payload["documents"][0]["document_url"] = "https://static.cninfo.com.cn/finalpage/2026-10-09/different.pdf"
    elif mutation == "parent_hash":
        payload["notice_payload_sha256"] = "f" * 64
    elif mutation == "parent_ref":
        payload["notice_receipt_ref"] = "disclosure-evidence:sha256:" + "f" * 64
    else:
        payload["documents"][0]["text_sha256"] = "f" * 64
        payload["documents"][0]["text_ref"] = "snapshot-content:sha256:" + "f" * 64
    changed = case.archive.put_evidence(documents.DOCUMENT_KIND, payload)
    with pytest.raises(DisclosureCoverageError):
        case.service.read_documents({"document_receipt_ref": changed.reference})
    report = _inspect_cold_profile(case.profile)
    assert report["result"] == "FAIL", report


def test_raw_pdf_tamper_and_unknown_kind_are_still_rejected(document_case):
    case = document_case
    value = case.service.query_documents(case.query)
    row = value["documents"][0]
    paths, lengths, raw_rows = _cold_disclosure_inventory(case.profile)
    target, = [path for path in paths if row["raw_sha256"] in path]
    raw_rows[target] = b"x" * lengths[target]
    assert _inspect_cold_profile(case.profile, raw_rows=raw_rows)["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_HASH_MISMATCH"
    case.archive.put_evidence("UNRECOGNIZED_DOCUMENT_KIND", {})
    assert _inspect_cold_profile(case.profile)["detail_code"] == "DISCLOSURE_ARCHIVE_COLD_UNKNOWN_KIND"


@pytest.mark.parametrize("kind,expected", [("text", "EXTRACTED_TEXT"), ("blank", "NO_TEXT"),
    ("encrypted", "ENCRYPTED"), ("html", "NOT_PDF"), ("broken", "INVALID_PDF"),
    ("many_pages", "PAGE_LIMIT"), ("mixed", "PARTIAL_TEXT")])
def test_tiny_pdf_facts_are_not_upgraded_to_complete_content(kind, expected):
    raw = {"html": b"<html>not a PDF</html>", "broken": b"%PDF-1.4\nbroken"}.get(kind)
    if raw is None:
        raw = _pdf(blank=kind == "blank", encrypted=kind == "encrypted",
                   pages=65 if kind == "many_pages" else 2 if kind == "mixed" else 1)
    value = documents._parse_pdf(raw)
    assert value["status"] == expected
    if expected not in documents._TEXT_SUCCESS:
        assert value["text"] is None


def test_text_and_content_limits_refuse_without_returning_prefix(monkeypatch):
    with monkeypatch.context() as small:
        small.setattr(documents, "MAX_TEXT_BYTES", 4)
        assert documents._parse_pdf(_pdf())["status"] == "TEXT_LIMIT"
    with monkeypatch.context() as small:
        small.setattr(documents, "MAX_STREAM_BYTES", 4)
        value = documents._parse_pdf(_pdf())
        assert value["status"] == "STREAM_LIMIT" and value["text"] is None


class _Response:
    def __init__(self, raw, *, status=200, url=None, headers=None):
        self.status, self.url, self.headers = status, url, headers or {"Content-Type": "application/pdf"}
        self.body = BytesIO(raw)
        self.closed = False
    def geturl(self):
        return self.url
    def read(self, size):
        return self.body.read(size)
    def close(self):
        self.closed = True


@pytest.mark.parametrize("case,expected", [("redirect", "REDIRECT_REJECTED"), ("changed_url", "REDIRECT_REJECTED"),
    ("large_header", "RESPONSE_TOO_LARGE"), ("large_stream", "RESPONSE_TOO_LARGE"),
    ("short", "INCOMPLETE_RESPONSE"), ("http_error", "HTTP_ERROR")])
def test_exact_anonymous_network_boundary_with_controlled_responses(case, expected):
    url = "https://static.cninfo.com.cn/finalpage/2026-10-09/synthetic.pdf"
    headers = {"Content-Type": "application/pdf"}
    if case in {"large_header", "short"}:
        headers["Content-Length"] = "100" if case == "large_header" else "9"
    response = _Response(b"01234567890" if case == "large_stream" else b"PDF",
        status=302 if case == "redirect" else 403 if case == "http_error" else 200,
        url="https://example.invalid/private.pdf" if case == "changed_url" else url, headers=headers)
    calls = []
    def opener(request, *, timeout):
        calls.append(request)
        assert request.full_url == url and request.method == "GET"
        assert not {name.lower() for name in request.headers} & {"authorization", "cookie", "proxy-authorization"}
        return response
    value = documents._download(url, 10, 1, _opener=opener)
    assert value["status"] == expected and response.closed and len(calls) == 1
    if case != "http_error":
        assert value["body"] is None


def _hung_worker(connection, request):
    documents._send(connection, {"kind": "BEGIN", "operation": "fetch", "identity": request["url"]})
    documents._receive(connection)
    time.sleep(60)


def test_news3_document_host_deadline_can_only_shorten_and_expired_work_does_not_send(document_case):
    case = document_case
    checks = []
    result = case.service.query_documents(case.query, assert_current=lambda: checks.append("current"),
        assert_wait_current=lambda: checks.append("wait"), deadline_monotonic=time.monotonic() - 1)
    assert case.calls == [] and checks and "wait" in checks
    assert result["documents"][0]["download_status"] == "DOWNLOAD_TIMEOUT"
    assert result["documents"][0]["raw_ref"] is None and result["text_document_count"] == 0


@pytest.mark.parametrize("expired", [False, True])
def test_news3_metadata_host_stop_and_deadline_are_not_supplier_success(document_case, monkeypatch, expired):
    case = document_case
    source = _FakeCNInfoPublicSource({1: _public_page(0, [])})
    stopped = {"value": False}
    def opener(request, timeout):
        assert case.lease._active_operations == {}
        assert not expired, "Expired host deadline must prevent every HTTP send"
        response = source(request, timeout)
        stopped["value"] = True
        return response
    def current():
        if stopped["value"]:
            raise DisclosureCoverageError("SYNTHETIC_REFRESH_STOP", "fixture", "controlled source stop")
    monkeypatch.setattr(CNInfoPublicObservationAcquirer, "_open_https", staticmethod(opener))
    payload = {key: case.notice["query"][key] for key in ("instrument_id", "start_at", "end_at")}
    if expired:
        result = case.service.query_notices(payload, assert_current=current, assert_wait_current=current,
                                            deadline_monotonic=time.monotonic() - 1)
        assert source.requests == [] and result["data_status"] == "UNAVAILABLE"
    else:
        with pytest.raises(DisclosureCoverageError, match="SYNTHETIC_REFRESH_STOP"):
            case.service.query_notices(payload, assert_current=current, assert_wait_current=current,
                                       deadline_monotonic=time.monotonic() + 1)
        assert len(source.requests) == 1


def test_real_supervisor_parses_small_fixture_with_resource_guard():
    value = documents._run_worker({"operation": "parse", "raw": base64.b64encode(_pdf()).decode()},
                                 deadline=time.monotonic() + 6, current=lambda: None)
    assert value["status"] == "EXTRACTED_TEXT" and value["text"] == "SYNTHETIC NOTICE ONLY"
    assert not [child for child in multiprocessing.active_children() if child.name == "aq-cninfo-document"]


def test_real_supervisor_terminates_hung_child_without_http():
    began = time.monotonic()
    with pytest.raises(documents._WorkerFailure, match="WORKER_TIMEOUT"):
        documents._run_worker({"operation": "fetch", "url": "https://static.cninfo.com.cn/finalpage/2026-10-09/synthetic.pdf"},
                             deadline=began + 1.2, current=lambda: None, _worker_target=_hung_worker)
    assert time.monotonic() - began < 4
    assert not [child for child in multiprocessing.active_children() if child.name == "aq-cninfo-document"]
