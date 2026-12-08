"""CONTROLLED F10 source/DATA/receipt/input seam; no live service or account."""
from dataclasses import replace
from datetime import timedelta
import json
from types import MappingProxyType, SimpleNamespace

import pytest

from aq_next.data import observed_financials as f10
from aq_next.data import paper_market_data as original
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_financial_snapshot_acquisition
from aq_next.data.paper_daily_financial_source import (
    FINANCIAL_INPUT_PURPOSE, FINANCIAL_SOURCE_USE_CONTRACT,
    _financial_source_rights_factory, build_daily_financial_source_readers,
)
from aq_next.data.paper_daily_snapshot_model_input import build_daily_snapshot_model_input_registrations
from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT, SnapshotModelInputError,
    SnapshotModelInputRightsRequest, SnapshotModelInputSelection, _canonical, _select_records,
)
from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_source_consumer_binding import _rights, daily_source_host
from test_daily_preset_execution_scope import original_host_without_background_pump
from test_observed_financials import _response
from test_paper_daily_acquisition import DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE, acquisition_case


@pytest.fixture
def financial_case(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    monkeypatch.setattr(original, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({
        **original._AUDITED_PIT_SOURCE_RIGHTS_CATALOG,
        FINANCIAL_SOURCE_USE_CONTRACT: _financial_source_rights_factory(),
    }))
    finance = _rights(case.app, case.resources, case.market, case.scope, FINANCIAL_INPUT_PURPOSE)
    assert finance is not None, case.market.last_qualification_source_rights_error
    calls = []

    def controlled_f10(url, params, *, deadline_monotonic, monotonic, assert_current):
        # Only the bounded HTTP worker is replaced. Original F10 parsing,
        # current checks, DATA accounting and opaque receipt issuance run.
        assert_current()
        assert url == f10.ENDPOINT and params["filter"] == '(SECUCODE="600000.SH")'
        calls.append(dict(params))
        assert_current()
        return _response()

    monkeypatch.setattr(f10, "_run_bounded_financial_request", controlled_f10)
    case.finance = finance
    case.f10_calls = calls
    case.before = case.app._runtime._ledger.snapshot()
    return case


def _capture(case):
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="CONTROLLED-F10-DAILY"), include_financials=True,
    )
    receipt = validate_daily_financial_snapshot_acquisition(
        case.market, snapshot, instrument_ids=("CN.SH.600000",),
    )
    records, reason = _select_records(
        snapshot, SnapshotModelInputSelection("CN.SH.600000", "FINANCIAL", ("revenue",)),
        "revenue", snapshot.knowledge_cutoff, 4,
    )
    assert reason is None and records
    request = SnapshotModelInputRightsRequest(
        snapshot_store=case.market._runtime._snapshot_store, snapshot=snapshot,
        binding_digest="a" * 64, account_id=case.app.spec.account_id,
        configuration_digest=case.app.spec.account_configuration_digest,
        knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(),
        snapshot_knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(),
        instrument_id="CN.SH.600000", domain="FINANCIAL", field="revenue", price_basis="RAW",
        records_json=_canonical(records), required_uses=(LOCAL_MODEL_INPUT,),
    )
    return snapshot, receipt, request


def _verify(case, uses=(LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT)):
    _preflight, reader = build_daily_financial_source_readers(market_owner=case.market, approved_uses=uses)
    registrations = build_daily_snapshot_model_input_registrations(
        market_owner=case.market, approved_uses=uses, financial_verify=reader,
    )
    assert len(registrations) == len({entry.provider_id for entry in registrations}) == 2
    return registrations[0].verify


def test_actual_f10_guarded_receipt_and_explicit_destinations(financial_case):
    case = financial_case
    snapshot, receipt, request = _capture(case)
    proof = _verify(case)(request)
    assert proof.request_digest == request.request_digest
    assert set(proof.allowed_uses) == {LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT}
    assert receipt.financial_scope == ("CN.SH.600000",) and len(receipt.data_usage_ids) == 3
    assert case.resources.data_usage_status_reader()["succeeded_calls"] == 3
    assert len(case.f10_calls) == 1 and len(case.daily_calls) == 2
    row = snapshot.financials[0]
    provenance = dict(row.provenance)
    assert provenance["first_observed_at"] == row.available_at.isoformat()
    assert row.available_at <= snapshot.knowledge_cutoff
    assert row.available_at > row.published_at
    assert json.loads(request.records_json)[0]["value"] == "93777000000"
    assert _verify(case)(replace(request, required_uses=(REMOTE_MODEL_INPUT,))).allowed_uses == proof.allowed_uses
    assert case.app._runtime._ledger.snapshot() == case.before
    assert case.app.spec.paper_fill_ready is False


def test_financial_use_default_and_local_only_do_not_authorize_cloud(financial_case):
    case = financial_case
    _snapshot, _receipt, request = _capture(case)
    for verifier, checked in (
        (_verify(case, ()), request),
        (_verify(case, (LOCAL_MODEL_INPUT,)), replace(request, required_uses=(REMOTE_MODEL_INPUT,))),
    ):
        with pytest.raises(SnapshotModelInputError, match="USE_AUTHORIZATION_PENDING"):
            verifier(checked)
    assert len(case.f10_calls) == 1


def test_financial_cold_tamper_future_and_bj_do_not_borrow_root_identity(financial_case):
    case = financial_case
    snapshot, _receipt, request = _capture(case)
    verifier = _verify(case)
    records = json.loads(request.records_json)
    records[0]["unit"] = "SHARES"
    for checked in (
        replace(request, records_json=_canonical(records)),
        replace(request, knowledge_cutoff=(snapshot.knowledge_cutoff - timedelta(minutes=1)).isoformat()),
        replace(request, field="invented_field"),
        replace(request, instrument_id="CN.BJ.920001"),
        replace(request, account_id="different-account"),
    ):
        with pytest.raises(SnapshotModelInputError):
            verifier(checked)
    # Losing the actual process-local receipt cannot be repaired with the
    # same valid cold body, source hash, static SOURCE right or projection.
    case.market._daily_acquisition_receipts.clear()
    with pytest.raises(SnapshotModelInputError, match="ACQUISITION_NOT_VERIFIED"):
        verifier(request)
    assert len(case.f10_calls) == 1 and case.app._runtime._ledger.snapshot() == case.before


def test_original_financial_revocation_invalidates_acquired_input(financial_case):
    case = financial_case
    _snapshot, _receipt, request = _capture(case)
    verifier = _verify(case)
    assert verifier(request).request_digest == request.request_digest
    case.market.revoke_qualification_source_rights(case.finance)
    with pytest.raises(SnapshotModelInputError, match="ACQUISITION_NOT_VERIFIED|RIGHTS_NOT_CURRENT"):
        verifier(request)
    assert len(case.f10_calls) == 1 and case.app._runtime._ledger.snapshot() == case.before


def test_market_rights_alone_cannot_start_financial_transport(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    calls = []

    def forbidden(*args, **kwargs):
        calls.append(True)
        raise AssertionError("no financial SOURCE right must stop before wire")

    monkeypatch.setattr(f10, "_run_bounded_financial_request", forbidden)
    with pytest.raises(Exception, match="PAPER_DAILY_FINANCIAL_SOURCE_RIGHTS_NOT_READY"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="CONTROLLED-F10-NO-SOURCE"), include_financials=True,
        )
    assert calls == [] and case.market._daily_acquisition_receipts == {}
