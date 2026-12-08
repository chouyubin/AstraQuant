from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import datetime
import json

import pytest

import _lease_support
import test_equity_disclosure_coverage as disclosure_fixtures
import test_paper_scheduler as scheduler_fixtures
import test_paper_team_runtime_v2 as runtime_fixtures
import test_runtime_chain as snapshot_fixtures
import test_runtime_qualified_news_v1 as news_fixtures
from aq_next.contracts import digest
from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt, EquityDisclosureProviderRegistry
from aq_next.data.snapshots import SourceOrigin
from aq_next.paper_scheduler import PaperScheduler
from aq_next.paper_session import PaperSessionStore
from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
from aq_next.research.team import MODEL_ROLE_IDS, ResearchTeamRunner
from aq_next.research.team_records import TeamRecordStore
from aq_next.runtime import (
    ApplicationRuntime, ApplicationRuntimeError, ResearchProvenance, RuntimeResearchResult,
    _fingerprint, _research_result_fingerprint, _research_result_unsigned,
    research_result_payload,
)


@pytest.fixture
def context(tmp_path):
    """Use the real original owners, isolated from every active Paper account."""
    _lease_support.open_for(tmp_path)
    scheduler = None
    try:
        current = runtime_fixtures._build_runtime(tmp_path, runtime_fixtures._UNUSED_MODEL_URL)
        # The old fixture used 14:59 without an auction valuation owner. This
        # NEWS regression uses consistent continuous-session synthetic marks.
        current["clock"].value = "2026-09-15T14:56:00+08:00"
        original_marks = current["valuation_resolver"]

        def fresh_marks(instrument_ids, target_date):
            value = original_marks(instrument_ids, target_date)
            value.pop("digest")
            for row in value["marks"]:
                row["event_time"] = current["clock"].value
            return {**value, "digest": digest(value)}

        current["runtime"]._valuation_resolver = fresh_marks
        scheduler = PaperScheduler.create(
            current["profile"], profile_lease=current["lease"],
            manifest=scheduler_fixtures._manifest(), command_key="news-v2-create",
            runner=lambda _task: {},
        )
        current["runtime"].bind_emergency_control_owner(scheduler)
        current["scheduler"] = scheduler
        yield current
    finally:
        if scheduler is not None:
            scheduler.close()
        _lease_support.clear()


def _research(context, task_id):
    snapshot = news_fixtures._import_snapshot(context)
    return context["runtime"].research_snapshot(
        snapshot, task_id=task_id,
        expires_at=datetime.fromisoformat(runtime_fixtures._TASK_EXPIRY),
        symbols=(news_fixtures._SYMBOL,), mode="PAPER",
    )


def test_v2_qualified_resolution_reaches_original_runtime_factory_and_result(context):
    registry, adapter, repository = news_fixtures._qualified_registry(context["clock"])
    opener = news_fixtures._RuntimeRoleOpener()
    factory, _route, client = news_fixtures._install_real_factory(context, registry, opener)

    result = _research(context, "runtime-news-v2-qualified")

    assert result.task.decision_schema_version == 2
    assert result.team_run_id and result.team_binding_hash
    assert factory.record_store is context["store"]
    assert client.budget_store is context["budget_store"]
    assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS)
    assert adapter.calls == 1
    assert repository.reads
    run = context["store"].get_run(result.team_run_id)
    assert run["status"] == "COMPLETED"
    assert run["result_id"] == result.result_id
    assert result.result_id in context["runtime"]._issued_results
    roles = context["store"].list_roles(result.team_run_id)
    data = next(row for row in roles if row["role_id"] == "evidence_service")
    assert data["conclusion"]["news_resolutions"][news_fixtures._INSTRUMENT]["status"] == "NO_EVENT"


def test_missing_resolution_is_persisted_limited_analysis_without_result(context, monkeypatch):
    opener = news_fixtures._RuntimeRoleOpener()
    news_fixtures._install_real_factory(context, EquityDisclosureProviderRegistry(()), opener)
    ledger_before = context["ledger"].snapshot()
    finalize_calls = []

    def reject_finalize(*args, **kwargs):
        finalize_calls.append((args, kwargs))
        raise AssertionError("limited analysis must never finalize a trading result")

    monkeypatch.setattr(ResearchTeamRunner, "finalize_run", reject_finalize)

    with pytest.raises(ApplicationRuntimeError) as caught:
        _research(context, "runtime-news-v2-missing")

    error = caught.value
    assert error.code == "TEAM_RESEARCH_LIMITED_ANALYSIS"
    assert error.instrument_ids == (news_fixtures._INSTRUMENT,)
    assert error.limitations
    assert error.next_research is None
    reopened = TeamRecordStore(context["profile"], profile_lease=context["lease"])
    run = reopened.get_run(error.team_run_id)
    assert run["status"] == "LIMITED_ANALYSIS"
    assert run["result_id"] is None
    assert run["intent_actions"] == []
    assert tuple(run["limitations"]) == error.limitations
    assert context["runtime"]._issued_results == {}
    assert finalize_calls == []
    assert context["ledger"].snapshot() == ledger_before
    assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS[:-1])
    roles = reopened.list_roles(error.team_run_id)
    data = next(row for row in roles if row["role_id"] == "evidence_service")
    resolution = data["conclusion"]["news_resolutions"][news_fixtures._INSTRUMENT]
    assert resolution["status"] == "SOURCE_NOT_CONFIGURED"
    assert resolution["coverage"] is None
    for role in roles:
        if role["role_id"] in MODEL_ROLE_IDS[:3]:
            assert role["status"] == "LIMITED_ANALYSIS"
            for analysis in role["conclusion"]["analyses"]:
                assert "direction" not in analysis
                assert analysis["execution_eligible"] is False
    synthesis = next(row for row in roles if row["role_id"] == "synthesizer")
    assert synthesis["status"] == "BLOCKED"
    assert synthesis["usage"]["calls"] == 0


def test_mixed_news_resolution_issues_complete_subset_from_unchanged_snapshot(context, monkeypatch):
    registry, _adapter, _repository = news_fixtures._qualified_registry(context["clock"])
    opener = news_fixtures._RuntimeRoleOpener()
    factory, _route, _client = news_fixtures._install_real_factory(context, registry, opener)
    resolutions = {}
    original_resolve = factory.resolve_disclosure_resolutions

    def observe_resolution(*args, **kwargs):
        result = original_resolve(*args, **kwargs)
        resolutions.update(result)
        return result

    monkeypatch.setattr(factory, "resolve_disclosure_resolutions", observe_resolution)
    requested_marks = []
    original_marks = context["runtime"]._valuation_resolver

    def observe_marks(instrument_ids, target_date):
        requested_marks.append(instrument_ids)
        return original_marks(instrument_ids, target_date)

    monkeypatch.setattr(context["runtime"], "_valuation_resolver", observe_marks)
    payload = json.dumps(snapshot_fixtures._snapshot_payload(), ensure_ascii=False)
    payload = payload.replace("CN.SH.600519", news_fixtures._INSTRUMENT)
    payload = payload.replace("600519.SH", news_fixtures._SYMBOL)
    snapshot = context["runtime"].import_snapshot(
        payload.encode("utf-8"), cutoff=news_fixtures._CUTOFF, synthetic=True,
    )
    snapshot_ref = context["runtime"]._snapshot_ref(snapshot)
    task_id = "runtime-news-v2-mixed"
    result = context["runtime"].research_snapshot(
        snapshot, task_id=task_id,
        expires_at=datetime.fromisoformat(runtime_fixtures._TASK_EXPIRY),
        symbols=(news_fixtures._SYMBOL, "000001.SZ"), mode="PAPER",
    )

    assert set(resolutions) == {news_fixtures._INSTRUMENT, "CN.SZ.000001"}
    assert resolutions[news_fixtures._INSTRUMENT].status == "NO_EVENT"
    assert resolutions["CN.SZ.000001"].coverage is None
    assert resolutions["CN.SZ.000001"].status not in {"PRESENT", "NO_EVENT"}
    assert result.task.task_id == task_id
    assert result.task.instrument_ids == (news_fixtures._INSTRUMENT,)
    assert tuple(intent.instrument_id for intent in result.intents) == (news_fixtures._INSTRUMENT,)
    assert all("CN.SZ.000001" not in ref for ref in result.task.evidence_refs)
    assert requested_marks == [(news_fixtures._INSTRUMENT,)]
    assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS)
    assert result.provenance.snapshot_content_hash == snapshot.content_hash
    assert result.task.snapshot_id == snapshot_ref
    stored = context["snapshots"].load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    )
    assert stored.content_hash == snapshot.content_hash
    assert {item.instrument_id for item in stored.instruments} == {
        news_fixtures._INSTRUMENT, "CN.SZ.000001",
    }
    run = context["store"].get_run(result.team_run_id)
    assert run["status"] == "COMPLETED"
    assert run["result_id"] == result.result_id


def _two_security_news_registry(clock):
    """Two isolated controlled receipt sources, both validated by the real registry."""
    first, _adapter, _repository = news_fixtures._qualified_registry(clock)
    second_contract = "SZSE-ISSUER-DISCLOSURE-CONTROLLED/1"

    def translate(value):
        text = json.dumps(value, ensure_ascii=False)
        for old, new in (
            (disclosure_fixtures.CONTRACT_ID, second_contract),
            ("CN.SH.600000", "CN.SZ.000001"),
            ("issuer:pub:600000", "issuer:pub:000001"),
            ("receipt:", "receipt:second:"),
        ):
            text = text.replace(old, new)
        return json.loads(text)

    request = replace(
        disclosure_fixtures._request(news_fixtures._CUTOFF.isoformat()),
        instrument_id="CN.SZ.000001", issuer_ref="issuer:pub:000001",
    )
    revision = translate(disclosure_fixtures._ledger(
        [], complete_through=news_fixtures._CUTOFF.isoformat(), revisions=[],
    ))
    base, adapter, repository, _ = disclosure_fixtures._make_registry(
        request=request, records=[], revision=revision,
        source_as_of="2026-09-14T18:00:30+08:00", rights_uses=news_fixtures._USES,
    )

    def put_receipt(ref, kind, payload):
        translated_ref = translate(ref)
        repository.receipts[translated_ref] = DisclosureEvidenceReceipt.from_payload(
            translated_ref, second_contract, kind, translate(payload),
        )
        return translated_ref

    repository.put_receipt = put_receipt
    original_fetch = adapter.fetch_disclosures

    def fetch(req):
        batch = original_fetch(req)
        return replace(
            batch, page_receipt_refs=tuple(translate(list(batch.page_receipt_refs))),
            issuer_mapping_receipt_ref=translate(batch.issuer_mapping_receipt_ref),
            rights_receipt_ref=translate(batch.rights_receipt_ref),
            revision_ledger_receipt_ref=translate(batch.revision_ledger_receipt_ref),
        )

    adapter.fetch_disclosures = fetch
    original_contract = base._contracts[disclosure_fixtures.CONTRACT_ID]
    second = replace(
        original_contract, provider_contract_id=second_contract,
        verify_trusted_clock=first._contracts[disclosure_fixtures.CONTRACT_ID].verify_trusted_clock,
        resolve_request=lambda instrument_id, cutoff: (
            request if instrument_id == request.instrument_id and cutoff == request.knowledge_cutoff else None
        ),
        record_acquisition=lambda reading, query_digest: translate(
            original_contract.record_acquisition(reading, query_digest)
        ),
    )
    return EquityDisclosureProviderRegistry((
        first._contracts[disclosure_fixtures.CONTRACT_ID], second,
    ))


def test_financial_scope_limitation_survives_original_session_and_rejects_tampering(context, monkeypatch):
    opener = news_fixtures._RuntimeRoleOpener()
    factory, _route, _client = news_fixtures._install_real_factory(
        context, _two_security_news_registry(context["clock"]), opener,
    )
    resolutions = {}
    original_resolve = factory.resolve_disclosure_resolutions

    def observe_resolution(*args, **kwargs):
        result = original_resolve(*args, **kwargs)
        resolutions.update(result)
        return result

    monkeypatch.setattr(factory, "resolve_disclosure_resolutions", observe_resolution)
    payload = snapshot_fixtures._snapshot_payload()
    payload["financials"] = [row for row in payload["financials"] if row["instrument_id"] != "CN.SZ.000001"]
    encoded = json.dumps(payload, ensure_ascii=False).replace("CN.SH.600519", news_fixtures._INSTRUMENT)
    encoded = encoded.replace("600519.SH", news_fixtures._SYMBOL)
    # Controlled bytes exercise the supported OBSERVED_FREE missing-financial
    # admission path. This fixture is not actual market or provider evidence.
    snapshot = context["runtime"].import_snapshot(
        encoded.encode("utf-8"), cutoff=news_fixtures._CUTOFF,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    assert snapshot.research_eligible
    assert {issue.code for issue in snapshot.issues} == {"FINANCIALS_MISSING"}
    result = context["runtime"].research_snapshot(
        snapshot, task_id="runtime-financial-scope",
        expires_at=datetime.fromisoformat(runtime_fixtures._TASK_EXPIRY),
        symbols=(news_fixtures._SYMBOL, "000001.SZ"), mode="PAPER",
    )

    assert set(resolutions) == {news_fixtures._INSTRUMENT, "CN.SZ.000001"}
    assert all(row.status == "NO_EVENT" and row.coverage is not None for row in resolutions.values())
    assert result.task.instrument_ids == (news_fixtures._INSTRUMENT,)
    expected = ({"instrument_id": "CN.SZ.000001", "kind": "FINANCIAL"},)
    assert result.scope_limitations == expected
    assert [row[2] for row in opener.calls] == list(MODEL_ROLE_IDS)
    serialized = research_result_payload(result)
    decoded = ApplicationRuntime._decode_research_result(serialized)
    assert decoded == result
    assert _fingerprint(_research_result_unsigned(decoded)) == result.result_id
    fingerprint = _research_result_fingerprint(result)
    assert _research_result_fingerprint(decoded) == fingerprint

    reopened = PaperSessionStore(
        context["profile"], profile_lease=context["lease"],
        configuration_digest=runtime_fixtures._CONFIG_DIGEST,
    )
    meta, rows = reopened.load()
    saved = [row for row in rows if row[1] == "RESEARCH"]
    assert len(saved) == 1
    _key, _kind, body, binding_hash, _seq = saved[0]
    assert body["result"] == serialized
    assert body["result_fingerprint"] == fingerprint
    restored, restored_fingerprint = context["runtime"]._decode_persisted_research(
        meta, body, body["binding"], binding_hash,
    )
    assert restored.scope_limitations == expected
    assert restored == result and restored_fingerprint == fingerprint

    for patch in ({"kind": "UNKNOWN"}, {"instrument_id": news_fixtures._INSTRUMENT}):
        invalid = deepcopy(serialized)
        invalid["scope_limitations"][0].update(patch)
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"):
            ApplicationRuntime._decode_research_result(invalid)
    # A different valid kind also changes authority: unchanged stored binding
    # and fingerprint must reject it, even though its shape is well-formed.
    tampered = deepcopy(body)
    tampered["result"]["scope_limitations"][0]["kind"] = "MARKET"
    with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"):
        context["runtime"]._decode_persisted_research(meta, tampered, body["binding"], binding_hash)


def test_empty_scope_preserves_legacy_payload_and_golden_result_identity():
    task = ResearchTask(
        "golden-task", "golden-snapshot", "B@1", ("CN.SH.600000",), ("raw@1",),
        "2026-09-25T09:00:00+08:00", "2026-09-25T15:00:00+08:00", "SYNTHETIC",
    )
    intent = ResearchIntent(
        task.task_id, task.snapshot_id, task.strategy_version, "CN.SH.600000", "HOLD",
        "bounded rationale", ("raw@1",), ("counter",), ("invalidate",),
        task.expires_at, "a" * 64, "TEST_MODEL", "SYNTHETIC",
    )
    provenance = ResearchProvenance(
        "ref", "b" * 64, "SYNTHETIC", "SYNTHETIC", "TEST", "provider", "model",
        False, "c" * 64, ("raw@1",),
    )
    result_id = "0b9426dc47b5d711397f39d7a8a3072ab90022305cdc5db39e3c03d3717f4611"
    result = RuntimeResearchResult(
        result_id, "PAPER", task, (intent,), provenance, True, 7,
        "2026-09-25T09:01:00+08:00",
    )
    payload = research_result_payload(result)
    assert "scope_limitations" not in payload
    assert "scope_limitations" not in _research_result_unsigned(result)
    assert _fingerprint(_research_result_unsigned(result)) == result_id
    assert _research_result_fingerprint(result) == "06d42e765933af92aa765e555c6b822b1747b9877f937ad97b7c35e1acc372ae"
    restored = ApplicationRuntime._decode_research_result(payload)
    assert restored.scope_limitations == ()
    assert research_result_payload(restored) == payload
    assert _research_result_fingerprint(restored) == _research_result_fingerprint(result)
