"""D041 same-profile archive -> original NEWS resolution/dispatch, no network/model."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
import json
from types import SimpleNamespace
from threading import get_ident

import pytest

import aq_next.data.cninfo_disclosure_adapter as cninfo
from aq_next.contracts import digest
from aq_next.data.equity_disclosures import (
    DisclosureCoverageError, REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT,
    build_runtime_news_resolution_entry,
)
from aq_next.data.snapshots import SourceOrigin
from aq_next.research.team import required_evidence_unavailable
from test_cninfo_disclosure_adapter import _notice_query_row
from test_disclosure_source_archive import _FakeCNInfoPublicSource, _public_page, _public_request
from test_personal_research_source import personal_source, _lifecycle_args
from test_snapshot_source_evidence import _case


def _observe(case, monkeypatch, *, at="2026-11-03T16:00:00+08:00", empty=False):
    class ObservedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = datetime.fromisoformat(at)
            return value if tz is None else value.astimezone(tz)

    row = _notice_query_row(secCode="600000", orgId="gssh0600000")
    rows = [] if empty else [row]
    source = _FakeCNInfoPublicSource({1: _public_page(len(rows), rows, total_pages=0)})
    source.landing = source.landing.replace(b"600519", b"600000").replace(b"gssh0600519", b"gssh0600000")
    request = replace(_public_request(), instrument_id="CN.SH.600000", issuer_ref="unverified:600000")
    with monkeypatch.context() as controlled:
        controlled.setattr(cninfo, "datetime", ObservedTime)
        result = cninfo.CNInfoPublicObservationAcquirer(
            case.resources.cninfo_public_notices._archive, _opener=source,
        ).query_notices(request)
    assert len(source.requests) == 2
    return result


def _resolve(case):
    return case.resources.equity_disclosure_registry.resolve_coverage_result(
        "CN.SH.600000", case.clock().lower.isoformat(),
        source_clock=case.resources.ledger_clock, required_uses=REQUIRED_LOCAL_USES,
    )


def _dispatch(registry, resolution):
    snapshot_hash = "c" * 64
    entry = build_runtime_news_resolution_entry(snapshot_hash, resolution)
    evidence = {"snapshot_hash": snapshot_hash, "knowledge_cutoff": resolution.knowledge_cutoff, "entries": [entry]}
    binding = {"binding_hash": "b" * 64, "evidence_digest": digest(evidence), "snapshot_hash": snapshot_hash}
    capability = registry.issue_dispatch_capability(
        binding=binding, evidence=evidence, instrument_ids=(resolution.instrument_id,), required_uses=REQUIRED_LOCAL_USES,
    )
    return capability, evidence, binding


def _news3_preparation(case, monkeypatch, *, count=1, mixed=False, has_more=False, reported_total=None):
    import base64
    import aq_next.data.cninfo_public_documents as documents
    from test_cninfo_public_documents import _pdf

    at = case.clock().lower - timedelta(seconds=2)
    class ObservedTime(datetime):
        @classmethod
        def now(cls, tz=None):
            value = cls.fromisoformat(at.isoformat())
            return value if tz is None else value.astimezone(tz)
    monkeypatch.setattr(cninfo, "datetime", ObservedTime)
    monkeypatch.setattr(documents, "datetime", ObservedTime)
    rows = [_notice_query_row("notice-" + str(index), secCode="600000", orgId="gssh0600000") for index in range(count)]
    source = _FakeCNInfoPublicSource({1: _public_page(count if reported_total is None else reported_total,
                                                    rows, total_pages=0, has_more=has_more)})
    source.landing = source.landing.replace(b"600519", b"600000").replace(b"gssh0600519", b"gssh0600000")
    end = at - timedelta(seconds=1)
    request = replace(_public_request(cutoff=at.isoformat()), instrument_id="CN.SH.600000",
        issuer_ref="unverified:600000", start_at=(end - timedelta(days=30)).isoformat(), end_at=end.isoformat())
    service = case.resources.cninfo_public_notices
    notice = cninfo.CNInfoPublicObservationAcquirer(service._archive, _opener=source).query_notices(request)
    pdf, calls = _pdf(pages=2 if mixed else 1), []
    def worker(value, *, deadline, current):
        assert not case.lease._active_operations.get(get_ident(), 0), "HTTP/parser caller must release its lease operation"
        current()
        calls.append(value["operation"])
        if value["operation"] == "fetch":
            return {"status": "RESPONSE_RECEIVED", "http_status": 200, "content_type": "application/pdf",
                    "body": base64.b64encode(pdf).decode("ascii")}
        return documents._parse_pdf(base64.b64decode(value["raw"], validate=True))
    monkeypatch.setattr(documents, "_run_worker", worker)
    # Until Resources wiring lands, use its exact original policy closure in
    # this isolated fixture; this is not a new production authority.
    if service._document_admission is None:
        service._document_admission = case.resources.personal_research_policy_assert_current
    refs = ()
    if rows:
        body = service.query_documents({"notice_receipt_ref": notice["receipt_ref"],
                                        "document_ids": [row["document_id"] for row in notice["records"][:4]]})
        refs = (body["document_receipt_ref"],)
    owner = case.resources.equity_disclosure_registry._personal_observation_owner
    checkpoint = owner.bind_prepared_observation(instrument_id="CN.SH.600000", notice_receipt_ref=notice["receipt_ref"],
        document_receipt_refs=refs, requested_window=(request.start_at, request.end_at))
    return SimpleNamespace(owner=owner, service=service, notice=notice, refs=refs, calls=calls,
                           checkpoint=checkpoint, window=(request.start_at, request.end_at))


@pytest.mark.parametrize("count,expected", [(0, "SUFFICIENT"), (1, "SUFFICIENT"), (5, "INSUFFICIENT")])
def test_news3_exact_refs_request_sufficiency_preserves_original_coverage(personal_source, monkeypatch, count, expected):
    case = personal_source
    prepared = _news3_preparation(case, monkeypatch, count=count)
    def no_scan(*_args, **_kwargs):
        raise AssertionError("Explicit preparation must never depend on the first 128 hash receipts")
    monkeypatch.setattr(prepared.service, "read_observations_before", no_scan)
    monkeypatch.setattr(prepared.service, "read_documents_for_notice", no_scan)
    resolution = _resolve(case)
    assert resolution.status == "COVERAGE_GAP" and resolution.coverage is None
    value = resolution.as_dict()["personal_observation"]
    assert value["schema_id"] == "AQN-CNINFO-PERSONAL-OBSERVATION/2"
    assert value["observation"] == prepared.notice and value["rights_status"] == value["coverage_status"] == "UNKNOWN"
    facts = value["request_observation"]
    assert facts["task_sufficiency"] == expected and facts["terminal_observed"] is True
    assert facts["reported_total"] == facts["unique_document_count"] == count
    assert len(facts["usable_document_ids"]) == min(4, count)
    assert len(prepared.calls) == min(4, count) * 2
    if count == 0:
        assert facts["status"] == "EMPTY_OBSERVATION" and value["observation"]["data_status"] == "EMPTY_OBSERVATION"
    else:
        assert value["observation"]["data_status"] == "PARTIAL_OBSERVATION"
        assert value["observation"]["anomalies"] == ["PAGINATION_TOTAL_PAGES_UNAVAILABLE"]
    if count == 5:
        assert facts["missing_document_ids"] == ["notice-4"]
    capability, evidence, binding = _dispatch(case.resources.equity_disclosure_registry, resolution)
    capability.validate_evidence(evidence, binding_hash=binding["binding_hash"])
    capability.revalidate_for_dispatch(binding_hash=binding["binding_hash"])
    changed = deepcopy(value)
    changed["request_observation"]["task_sufficiency"] = "INSUFFICIENT" if expected == "SUFFICIENT" else "SUFFICIENT"
    with pytest.raises(DisclosureCoverageError, match="PERSONAL_NEWS_OBSERVATION_INVALID"):
        prepared.owner.validate(changed, instrument_id="CN.SH.600000", knowledge_cutoff=resolution.knowledge_cutoff,
                                required_uses=REQUIRED_LOCAL_USES)


@pytest.mark.parametrize("change", ["mixed_pdf", "nonterminal_empty", "count_mismatch"])
def test_news3_actual_missing_page_or_body_is_not_sufficient(personal_source, monkeypatch, change):
    kwargs = {"mixed": True} if change == "mixed_pdf" else {"count": 0, "has_more": True} if change == "nonterminal_empty" else {"reported_total": 2}
    _news3_preparation(personal_source, monkeypatch, **kwargs)
    resolution = _resolve(personal_source)
    value = resolution.as_dict()["personal_observation"]
    assert value["request_observation"]["task_sufficiency"] == "INSUFFICIENT"
    assert value["request_observation"]["reason_codes"]
    _dispatch(personal_source.resources.equity_disclosure_registry, resolution)


def test_news3_prepared_refs_keep_v1_compatibility_window_and_revocation_checks(personal_source, monkeypatch):
    case = personal_source
    prepared = _news3_preparation(case, monkeypatch)
    cutoff = case.clock().lower.isoformat()
    legacy = prepared.owner._envelope("CN.SH.600000", cutoff, {"observation": prepared.notice,
        "scanned_receipts": 1, "scan_limit_reached": False, "excluded_after_cutoff": 0,
        "selection": "LATEST_OBSERVED_WITHIN_BOUNDED_SCAN"})
    assert prepared.owner.validate(legacy, instrument_id="CN.SH.600000", knowledge_cutoff=cutoff,
                                   required_uses=REQUIRED_LOCAL_USES) == legacy
    assert "request_observation" not in legacy and legacy["body_status"] == "NOT_FETCHED"
    with pytest.raises(DisclosureCoverageError, match="PERSONAL_NEWS_PREPARATION_INVALID"):
        prepared.owner.bind_prepared_observation(instrument_id="CN.SH.600000",
            notice_receipt_ref=prepared.notice["receipt_ref"], document_receipt_refs=prepared.refs,
            requested_window=(prepared.window[1], prepared.window[0]))
    capability, _evidence, binding = _dispatch(case.resources.equity_disclosure_registry, _resolve(case))
    case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
    with pytest.raises(Exception, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        capability.revalidate_for_dispatch(binding_hash=binding["binding_hash"])


@pytest.mark.parametrize("personal_source", [{"mode": "PERSONAL_LOCAL_RESEARCH", "model_grant": True, "local_model": True}], indirect=True)
def test_personal_archived_title_reaches_original_factory_and_dispatch_as_limited_metadata(personal_source, monkeypatch):
    case = personal_source
    original = _observe(case, monkeypatch)
    document, _, _ = _case()
    snapshot = case.resources.snapshot_store.import_json(
        json.dumps(document).encode(), knowledge_cutoff=case.clock().lower, source_origin=SourceOrigin.OBSERVED_FREE,
    )
    resolutions = case.resources.research_team_runner_factory.resolve_disclosure_resolutions(
        snapshot, ("CN.SH.600000",), required_uses=REQUIRED_LOCAL_USES,
    )
    resolution = resolutions["CN.SH.600000"]
    assert resolution.status == "COVERAGE_GAP" and resolution.coverage is None
    assert "personal_observation" in resolution.as_dict(), resolution.as_dict()
    value = resolution.as_dict()["personal_observation"]
    assert value["qualification"] == "PERSONAL_RESEARCH" and value["rights_status"] == "UNKNOWN"
    assert value["body_status"] == "NOT_FETCHED" and value["coverage_status"] == "UNKNOWN"
    assert value["observation"] == original
    assert value["observation"]["records"][0]["title"] == "<em>原样</em>公告标题"
    assert case.resources.equity_disclosure_registry.provider_contract_ids == ()
    capability, evidence, binding = _dispatch(case.resources.equity_disclosure_registry, resolution)
    capability.validate_evidence(evidence, binding_hash=binding["binding_hash"])
    capability.revalidate_for_dispatch(binding_hash=binding["binding_hash"])
    assert capability.resolutions[0].as_dict() == resolution.as_dict()
    assert {row["kind"] for row in required_evidence_unavailable(
        evidence, ("CN.SH.600000",), resolution.knowledge_cutoff,
    )} >= {"NEWS_ANNOUNCEMENT"}


@pytest.mark.parametrize("after_cutoff,empty", [(True, False), (False, True)])
def test_personal_future_or_empty_observation_never_means_no_event(personal_source, monkeypatch, after_cutoff, empty):
    case = personal_source
    _observe(case, monkeypatch, at="2026-11-05T16:00:00+08:00" if after_cutoff else "2026-11-03T16:00:00+08:00", empty=empty)
    resolution = _resolve(case)
    assert resolution.status == "COVERAGE_GAP" and resolution.coverage is None
    value = resolution.as_dict()["personal_observation"]
    if after_cutoff:
        assert value["observation"] is None and value["excluded_after_cutoff"] == 1
    else:
        assert value["observation"]["row_count"] == 0
    _dispatch(case.resources.equity_disclosure_registry, resolution)


def test_personal_news_rejects_changed_original_text_foreign_account_and_remote_use(personal_source, monkeypatch):
    case = personal_source
    _observe(case, monkeypatch)
    resolution = _resolve(case)
    owner = case.resources.equity_disclosure_registry._personal_observation_owner
    original = resolution.as_dict()["personal_observation"]
    for changed in ("title", "account_id", "observed_at"):
        value = deepcopy(original)
        if changed == "title":
            value["observation"]["records"][0]["title"] = "changed"
        elif changed == "account_id":
            value["account_id"] = "foreign-account"
        else:
            value["observation"]["observed_at"] = "2026-01-01T00:00:00+08:00"
        with pytest.raises(DisclosureCoverageError):
            owner.validate(value, instrument_id=resolution.instrument_id, knowledge_cutoff=resolution.knowledge_cutoff,
                           required_uses=REQUIRED_LOCAL_USES)
    with pytest.raises(DisclosureCoverageError, match="PERSONAL_RESEARCH_USE_SCOPE_UNSUPPORTED"):
        owner.validate(original, instrument_id=resolution.instrument_id, knowledge_cutoff=resolution.knowledge_cutoff,
                       required_uses=(REMOTE_MODEL_INPUT,))
    # The limited observation grant now covers a cloud model as well, so a remote use on
    # top of the required local uses is accepted.
    owner.validate(original, instrument_id=resolution.instrument_id, knowledge_cutoff=resolution.knowledge_cutoff,
                   required_uses=(*REQUIRED_LOCAL_USES, REMOTE_MODEL_INPUT))
    capability, _evidence, binding = _dispatch(case.resources.equity_disclosure_registry, resolution)
    case.settings.save({"provider_id": "AKSHARE", "timeout": 7, "research_policy_mode": "STRICT"})
    with pytest.raises(Exception, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        capability.revalidate_for_dispatch(binding_hash=binding["binding_hash"])


def test_personal_news_static_right_is_distinct_and_original_revocation_still_applies(personal_source):
    case = personal_source
    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    rows = lifecycle._static_source_dependencies(**_lifecycle_args(case), issue_rights=True)
    news = next(row for row in rows if row.key == "news.source_rights")
    assert news.state == "PERSONAL_RESEARCH", news.as_dict()
    capability = lifecycle._source_rights["news"]
    assert capability.qualification == "PERSONAL_RESEARCH"
    registry = case.resources.equity_disclosure_registry
    assert registry.provider_contract_ids == ()
    registry.revoke_static_model_qualification_rights(capability)
    current = lifecycle.source_dependencies(**_lifecycle_args(case))
    assert next(row for row in current if row.key == "news.source_rights").state == "NOT_READY"


@pytest.mark.parametrize("personal_source", [{"mode": "PERSONAL_LOCAL_RESEARCH", "model_grant": True}], indirect=True)
def test_personal_news_factory_accepts_original_remote_client(personal_source):
    factory = personal_source.resources.research_team_runner_factory
    assert REMOTE_MODEL_INPUT in factory._effective_disclosure_uses(REQUIRED_LOCAL_USES)
    document, _, _ = _case()
    snapshot = personal_source.resources.snapshot_store.import_json(
        json.dumps(document).encode(), knowledge_cutoff=personal_source.clock().lower,
    )
    result = factory.resolve_disclosure_resolutions(snapshot, ("CN.SH.600000",), required_uses=REQUIRED_LOCAL_USES)
    # The route no longer decides whether the personal disclosure grant applies; any
    # remaining gap is a coverage question, not a model-route refusal.
    assert result["CN.SH.600000"].error_code != "PERSONAL_RESEARCH_MODEL_ROUTE_NOT_LOCAL_QWEN"


def test_personal_observation_cold_read_and_changed_original_bytes_fail_closed(personal_source, monkeypatch):
    case = personal_source
    original = _observe(case, monkeypatch)
    service = cninfo.CNInfoPublicNoticeService(profile_lease=case.lease, snapshot_store=case.resources.snapshot_store)
    assert service.read_observations_before("CN.SH.600000", case.clock().lower.isoformat())["observation"] == original
    resolution = _resolve(case)
    capability, _evidence, binding = _dispatch(case.resources.equity_disclosure_registry, resolution)
    raw_hash = original["records"][0]["response_sha256"]
    path = case.resources.snapshot_store._disclosure_object_path("artifacts", raw_hash, suffix="", create=False)
    path.write_bytes(b"changed isolated source bytes")
    with pytest.raises(DisclosureCoverageError):
        capability.revalidate_for_dispatch(binding_hash=binding["binding_hash"])
    failure = _resolve(case)
    assert failure.coverage is None and failure.personal_observation_json is None
    assert failure.status not in {"PRESENT", "NO_EVENT"}


def test_personal_observation_scan_is_bounded_without_claiming_coverage(personal_source):
    case = personal_source
    store = case.resources.snapshot_store
    for index in range(129):
        store.store_disclosure_receipt(json.dumps({"provider_contract_id": "CONTROLLED_OTHER", "index": index}).encode())
    value = _resolve(case).as_dict()["personal_observation"]
    assert value["scanned_receipts"] == 128 and value["scan_limit_reached"] is True
    assert value["observation"] is None and value["coverage_status"] == "UNKNOWN"


def test_personal_malformed_original_receipt_is_explicit_gap(personal_source):
    personal_source.resources.snapshot_store.store_disclosure_receipt(b"[]")
    resolution = _resolve(personal_source)
    assert resolution.error_code == "SOURCE_RECEIPT_INVALID"
    assert resolution.coverage is None and resolution.personal_observation_json is None
    assert resolution.status not in {"PRESENT", "NO_EVENT"}
