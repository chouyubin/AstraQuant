"""Original D041 factories, DATA receipt and BaoStock LOCAL input; isolated wire."""
from copy import deepcopy
from dataclasses import replace
from datetime import date
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from aq_next.data import baostock_observed_financials as bs
from aq_next.data import analysis_akshare_worker as worker
from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID
from aq_next.data.free_market_data import DailyQuote, canonical_row_sha256
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_financial_snapshot_acquisition
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.snapshot_source_evidence import SourceResponseCapture, _project_ak_response
from aq_next.data.snapshot_model_input import (
    LOCAL_MODEL_INPUT, REMOTE_MODEL_INPUT, SnapshotModelInputError,
    SnapshotModelInputRightsRequest, SnapshotModelInputSelection, _canonical, _select_records,
)
from aq_next.paper_runtime_qualification import _dependency_satisfied
from test_baostock_observed_financials import _body
from test_personal_research_source import personal_source, _issue, _lifecycle_args
from test_personal_research_task_permit import personal_task_case, personal_task_clock


@pytest.mark.parametrize("personal_source", [{"mode": "PERSONAL_LOCAL_RESEARCH", "all_market": True}], indirect=True)
def test_personal_financial_subset_is_explicit_without_shrinking_daily_scope(personal_source):
    case = personal_source
    before = case.app._runtime._ledger.snapshot()
    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    rows = lifecycle._static_source_dependencies(**_lifecycle_args(case), issue_rights=True)
    index = {row.key: row for row in rows}
    daily = index["market.daily_facts.source_rights"]
    finance = index["market.daily_financial.source_rights"]
    details = finance.as_dict()["evidence"]
    assert daily.state == "PERSONAL_RESEARCH" and _dependency_satisfied(daily)
    assert daily.as_dict()["evidence"]["supported_symbols"] == list(case.scope.symbols)
    assert finance.state == "PARTIAL_SCOPE" and not _dependency_satisfied(finance)
    assert details["qualification"] == "PERSONAL_RESEARCH" and details["third_party_rights"] == "UNKNOWN"
    assert details["requested_symbols"] == list(case.scope.symbols)
    assert details["supported_symbols"] == [item for item in case.scope.symbols if item.endswith((".SH", ".SZ"))]
    assert details["excluded_symbols"] == [item for item in case.scope.symbols if item.endswith(".BJ")]
    assert details["excluded_symbols"] and details["source_authorization"] is False
    assert case.app._runtime._ledger.snapshot() == before


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "acquisition": True,
    "local_model": True, "model_grant": True,
    "initial_at": "2026-11-04T16:30:00+08:00",
    "symbols": ("600000.SH", "000001.SZ", "920992.BJ"),
}], indirect=True)
@pytest.mark.parametrize("personal_task_clock", [{
    "initial_at": "2026-11-04T16:30:00+08:00",
}], indirect=True)
def test_original_personal_baostock_receipt_local_input_and_revocation(personal_task_case, monkeypatch):
    from aq_next.data.snapshots import SnapshotImportError

    case = personal_task_case
    assert case.clock is case.resources.ledger_clock
    for purpose in ("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"):
        _issue(case, purpose=purpose)
    financial_symbols = tuple(
        symbol for symbol in case.scope.symbols if symbol.endswith((".SH", ".SZ"))
    )
    finance = _issue(case, purpose="DAILY_FINANCIAL_INPUT", symbols=financial_symbols)
    assert finance.qualification == "PERSONAL_RESEARCH" and finance.provider_id == bs.PROVIDER_ID
    calls = []

    def daily(symbols, *, begin, end, adjusted, attempt_guard, upstream_policy):
        scope = dict(symbols=symbols, begin=begin, end=end, adjusted=adjusted, upstream_policy=upstream_policy, timeout_seconds=5)
        proxy = worker._AttemptRequests(None, scope)
        rows = []
        for symbol in symbols:
            code, exchange = symbol.split(".")
            ticker = exchange.lower() + code
            params = {"param": f"{ticker},day,{begin},{end},640,{'qfq' if adjusted else ''}"}
            identity = proxy._identity("https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get", params)
            with attempt_guard(identity) as check:
                check()
                calls.append(identity["endpoint_role"])
                document = {"data": {ticker: {"qfqday" if adjusted else "day": [
                    ["2026-11-03", "10", "10", "10", "10", "23", "unused", "0.29", "2.53"],
                ]}}}
                capture = SourceResponseCapture(AKSHARE_PROVIDER_ID, AKSHARE_TENCENT_CONTRACT_ID,
                    "TENCENT", "CN." + exchange + "." + code, "RESEARCH_ADJUSTED" if adjusted else "RAW",
                    json.dumps(document).encode(), case.clock().lower.isoformat(), case.clock().upper.isoformat(), "LOCAL_SYSTEM_CLOCK")
                indexed, _ = _project_ak_response(document, capture, "AKSHARE_TX")
                raw = indexed["2026-11-03"][0]
                rows.append(DailyQuote(
                    capture.instrument_id, symbol, code, date(2026, 11, 3),
                    *(Decimal(str(raw[k])) for k in ("open", "high", "low", "close")),
                    int(raw["volume"]), "AKSHARE_TX_QFQ" if adjusted else "RAW_AKSHARE_TX",
                    source="TENCENT", provider_id=AKSHARE_PROVIDER_ID, provider_contract_id=AKSHARE_TENCENT_CONTRACT_ID,
                    upstream="TENCENT", raw_row_sha256=canonical_row_sha256(raw),
                    amount_cny=Decimal(str(raw["amount"])), turnover_rate_pct=Decimal(str(raw["turnover"])) * 100,
                    source_row_json=_canonical(raw), source_response=capture,
                ))
                check.validate_result()
        return tuple(rows)

    def finance_wire(request, *, deadline, before_send):
        before_send()
        calls.append(bs.SOURCE_NAME)
        body = _body(code=request["code"], statDate="2026-09-30", pubDate="2026-10-25")
        body["request"] = dict(request)
        return bs._encode(body)

    monkeypatch.setattr(worker, "fetch_akshare_daily_guarded", daily)
    monkeypatch.setattr(bs, "_fetch_guarded", finance_wire)
    before = case.app._runtime._ledger.snapshot()
    snapshot = acquire_daily_snapshot_from_runtime(case.market, SimpleNamespace(task_key="PERSONAL-FINANCIAL-CONTROLLED"), include_financials=True)
    financial_instruments = tuple(
        "CN." + symbol.split(".")[1] + "." + symbol.split(".")[0]
        for symbol in financial_symbols
    )
    receipt = validate_daily_financial_snapshot_acquisition(
        case.market, snapshot, instrument_ids=financial_instruments,
    )
    assert set(receipt.financial_scope) == set(financial_instruments)
    expected_attempts = 2 * len(case.scope.symbols) + len(financial_symbols)
    assert len(receipt.data_usage_ids) == expected_attempts
    assert calls == ["TENCENT_DAILY"] * (2 * len(case.scope.symbols)) + [bs.SOURCE_NAME] * len(financial_symbols)
    assert case.resources.data_usage_status_reader()["succeeded_calls"] == expected_attempts
    assert set(snapshot.source.research_input_issues) >= {"FINANCIALS_MISSING"}
    assert {item.instrument_id for item in snapshot.source.financial_fetch_status} == set(financial_instruments)
    assert all(item.available_record_count == 1 for item in snapshot.source.financial_fetch_status)
    assert {row.instrument_id for row in snapshot.financials} == set(financial_instruments)
    assert not any(row.instrument_id == "CN.BJ.920992" for row in snapshot.financials)
    assert any(
        issue.code == "FINANCIALS_MISSING" and issue.path == "financials"
        and "CN.BJ.920992" in issue.message for issue in snapshot.issues
    )
    assert snapshot.research_eligible is True
    bj_records, bj_reason = _select_records(
        snapshot, SnapshotModelInputSelection("CN.BJ.920992", "FINANCIAL", ("eps_ttm",)),
        "eps_ttm", snapshot.knowledge_cutoff, 4,
    )
    assert bj_records == [] and bj_reason == "SNAPSHOT_MODEL_INPUT_FIELD_MISSING"

    stored_path = case.resources.snapshot_store.import_dir / f"{snapshot.content_hash}.json"
    saved_document = json.loads(stored_path.read_bytes())

    def assert_rejected(document):
        with pytest.raises(SnapshotImportError, match="FINANCIAL_FETCH_STATUS_INVALID"):
            case.resources.snapshot_store._parse_snapshot(
                _canonical(document).encode("utf-8"),
                knowledge_cutoff=snapshot.knowledge_cutoff, selected_path=None,
                synthetic=False, source_origin=snapshot.source.origin, stored_path=stored_path,
            )

    missing_supported_status = deepcopy(saved_document)
    missing_supported_status["source"]["financial_fetch_status"] = [
        item for item in missing_supported_status["source"]["financial_fetch_status"]
        if item["symbol"] != "000001.SZ"
    ]
    assert_rejected(missing_supported_status)

    missing_marker = deepcopy(saved_document)
    missing_marker["source"]["research_input_issues"] = [
        item for item in missing_marker["source"]["research_input_issues"]
        if item != "FINANCIALS_MISSING"
    ]
    assert_rejected(missing_marker)

    fabricated_bj_row = deepcopy(saved_document)
    fabricated_bj_row["financials"].append({
        "instrument_id": "CN.BJ.920992", "period_end": "2026-09-30",
        "published_at": "2026-10-25T00:00:00+08:00",
        "available_at": "2026-10-25T00:01:00+08:00", "fields": {"revenue": "1.00"},
    })
    assert_rejected(fabricated_bj_row)

    records, reason = _select_records(snapshot, SnapshotModelInputSelection("CN.SH.600000", "FINANCIAL", ("eps_ttm",)),
                                     "eps_ttm", snapshot.knowledge_cutoff, 4)
    assert reason is None and records
    request = SnapshotModelInputRightsRequest(
        snapshot_store=case.resources.snapshot_store, snapshot=snapshot, binding_digest="a" * 64,
        account_id=case.app.spec.account_id, configuration_digest=case.app.spec.account_configuration_digest,
        knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(), snapshot_knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(),
        instrument_id="CN.SH.600000", domain="FINANCIAL", field="eps_ttm", price_basis="RAW",
        records_json=_canonical(records), required_uses=(LOCAL_MODEL_INPUT,),
    )
    # Use the registration actually installed by the original Resources host.
    registry = case.resources.snapshot_model_input_registry
    registration = next(item for item in registry._registrations if item.provider_id == AKSHARE_PROVIDER_ID)
    proof = registration.verify(request)
    assert proof.allowed_uses == (LOCAL_MODEL_INPUT,)
    assert proof.request_digest == request.request_digest
    with pytest.raises(SnapshotModelInputError):
        registration.verify(replace(request, required_uses=(REMOTE_MODEL_INPUT,)))
    with pytest.raises(SnapshotModelInputError):
        registration.verify(replace(request, account_id="foreign"))
    assert case.app._runtime._ledger.snapshot() == before
    case.market.revoke_qualification_source_rights(finance)
    with pytest.raises(PaperMarketDataError, match="PERSONAL_RESEARCH_POLICY_REVOKED"):
        registration.verify(request)
