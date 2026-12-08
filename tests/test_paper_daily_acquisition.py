"""CONTROLLED daily acquisition on the original SOURCE/DATA/Snapshot owners.

No production source, model, account or network path is touched: the EF wire
is a controlled in-process double behind the original attempt guard, and the
SOURCE rights come from the test-only sealed callback catalog.
"""
from __future__ import annotations

import json
from decimal import Decimal
from types import SimpleNamespace

import pytest

import aq_next.data.free_market_data as daily
import aq_next.data.paper_market_data as original
import aq_next.data.snapshot_source_evidence as evidence_module
from aq_next.data import analysis_efinance_worker as worker
from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot
from aq_next.data.paper_daily_source_consumer import DAILY_FACTS_PURPOSE
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.snapshots import Snapshot
from aq_next.providers.budgeted import BudgetStore
from aq_next.providers.data import DataUsageCapability

from test_daily_source_consumer_binding import (  # noqa: F401 - shared fixture
    _controlled_catalog,
    _rights,
    daily_source_host,
)

MODEL_SOURCE_USE = "MODEL_QUALIFICATION"
INSTRUMENTS = ("CN.SH.600000",)
TASK_KEY = "DAILY-ACQUIRE-CONTROLLED"


def _daily_body(query):
    market, code = query["secid"].split(".")
    price = "10" if query["fqt"] == "0" else "9"
    # amount and turnover must stay identical across price bases; only prices
    # differ, exactly like the original raw/qfq pairing contract.
    kline = ",".join((
        "2026-09-21", price, price, price, price,
        "12", "12600", "0", "0", "0", "5",
    ))
    return json.dumps({"rc": 0, "data": {
        "code": code, "market": int(market), "name": "CONTROLLED " + code,
        "klines": [kline],
    }}).encode("utf-8")


def _files(case):
    store = case.market._runtime._snapshot_store
    return sorted(path.name for path in store.import_dir.glob("*.json"))


def _usage(case):
    return DataUsageCapability.read_persisted_usage_status(
        store=case.budget, grant_id=case.grant_id, grant_version=1,
        account_id=case.account_id,
    )


@pytest.fixture
def acquisition_case(daily_source_host, monkeypatch):
    _bootstrap, app, resources, market, _settings, clock, scope = daily_source_host
    lease = app._profile_lease
    account_id = app.spec.account_id
    case = SimpleNamespace(
        app=app, resources=resources, market=market, clock=clock, scope=scope,
        account_id=account_id, grant_id=account_id + ":data-source-usage",
        budget=None, caps=[], usage_calls=0, factory_calls=0, host_calls=0,
        daily_calls=[], preflight_requests=[], revoke_after_wire=None,
    )

    def issue_rights(purposes):
        _controlled_catalog(monkeypatch, market)
        issued = {}
        for purpose in purposes:
            capability = _rights(app, resources, market, scope, purpose)
            assert capability is not None, purpose
            issued[purpose] = capability
        return issued

    case.issue_rights = issue_rights

    def provider_init(self, *, attempt_guard=None, timeout=None):
        # Controlled construction seam: the original lazy factory still owns
        # the adapter type, revision checks and the attempt guard hand-off.
        case.factory_calls += 1
        self._client = daily._VerifiedEastmoneyHistoryClient(
            attempt_guard=attempt_guard, timeout=timeout,
        )

    monkeypatch.setattr(daily.EfinanceAshareProvider, "__init__", provider_init)

    def controlled_worker_fetch(
        query, *, before_wire, check_current, timeout_seconds=10, _worker_target=None,
    ):
        assert _worker_target is None
        check_current()
        before_wire()
        if case.revoke_after_wire is not None and query["fqt"] == "1":
            case.revoke_after_wire()
        case.daily_calls.append(dict(query))
        body = _daily_body(query)
        return SimpleNamespace(
            status_code=200, content=body, json=lambda: json.loads(body),
            raise_for_status=lambda: None, headers={},
        )

    monkeypatch.setattr(worker, "fetch_efinance_response_guarded", controlled_worker_fetch)

    def host_current():
        case.host_calls += 1
        lease.assert_owner()

    def verify_clock(reading):
        assert reading == clock()
        return None

    def preflight(request):
        case.preflight_requests.append(dict(request))
        return {"provider_id": "EFINANCE", "configuration_digest": "d" * 64}

    def usage_factory(*, source_config, max_input_bytes):
        case.usage_calls += 1
        if case.budget is None:
            case.budget = BudgetStore(
                lease.profile_root / "model-budget.sqlite3", profile_lease=lease,
            )
        capability = DataUsageCapability.after_entitlement_preflight(
            store=case.budget, grant_id=case.grant_id, grant_version=1,
            account_id=account_id, source_config=source_config,
            max_input_bytes=max_input_bytes,
        )
        case.caps.append(capability)
        return capability

    def acquire(**overrides):
        arguments = dict(
            instrument_ids=INSTRUMENTS,
            preflight_data_usage=preflight,
            data_usage_capability_factory=usage_factory,
            verify_source_clock=verify_clock,
            assert_current=host_current,
        )
        arguments.update(overrides)
        return acquire_daily_snapshot(
            market, SimpleNamespace(task_key=TASK_KEY), **arguments,
        )

    case.acquire = acquire
    return case


def test_daily_acquisition_imports_cold_snapshot_and_records_original_data_usage(acquisition_case):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    files_before = _files(case)

    snapshot = case.acquire()

    assert isinstance(snapshot, Snapshot)
    assert len(_files(case)) == len(files_before) + 1
    assert case.factory_calls == 1
    assert case.usage_calls == len(case.caps) == 2
    assert sorted(call["fqt"] for call in case.daily_calls) == ["0", "1"]
    # The owner never adopts a provider, so later minute/valuation paths stay
    # unavailable exactly as before this acquisition.
    assert case.market.provider is None
    assert case.preflight_requests
    assert all(item["daily_source_request_id"] == TASK_KEY for item in case.preflight_requests)
    assert all(item["daily_instrument_ids"] == list(INSTRUMENTS) for item in case.preflight_requests)
    assert {item["price_basis"] for item in case.preflight_requests} == {"RAW", "RESEARCH_ADJUSTED"}
    # The SDK request carries the adapter's wire identity, never the saved
    # configuration id, and it must still be the exact configured source.
    assert {item["provider_id"] for item in case.preflight_requests} == {EFINANCE_PROVIDER_ID}
    assert {item["provider_contract_id"] for item in case.preflight_requests} == {EFINANCE_PROVIDER_ID}

    usage = _usage(case)
    assert usage.used_calls == usage.succeeded_calls == 2
    assert usage.dispatched_calls == usage.failed_calls == usage.indeterminate_calls == 0

    store = case.market._runtime._snapshot_store
    cold = store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    )
    assert len(cold.raw_prices) == len(cold.research_prices) == 1
    assert cold.raw_prices[0].close == Decimal("10")
    assert cold.research_prices[0].close == Decimal("9")
    assert cold.financials == ()
    assert "FINANCIALS_MISSING" in cold.source.research_input_issues


@pytest.mark.parametrize("missing_purpose", [DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE])
def test_missing_one_source_right_is_rejected_before_sdk_or_data(
    acquisition_case, missing_purpose,
):
    case = acquisition_case
    case.issue_rights(tuple(
        purpose for purpose in (DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE)
        if purpose != missing_purpose
    ))
    files_before = _files(case)

    with pytest.raises(original.PaperMarketDataError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        case.acquire()

    assert case.factory_calls == case.usage_calls == 0
    assert case.budget is None
    assert case.daily_calls == [] and case.preflight_requests == []
    assert _files(case) == files_before


def test_scope_outside_the_owner_is_rejected_before_sdk(acquisition_case):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    files_before = _files(case)

    with pytest.raises(original.PaperMarketDataError, match="PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED"):
        case.acquire(instrument_ids=("CN.SZ.000001",))

    assert case.factory_calls == case.usage_calls == 0
    assert case.budget is None and case.daily_calls == []
    assert _files(case) == files_before


def test_source_revocation_after_the_adjusted_send_is_recorded_and_never_published(acquisition_case):
    case = acquisition_case
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    files_before = _files(case)

    def revoke_after_adjusted_send():
        case.market.revoke_qualification_source_rights(rights[DAILY_FACTS_PURPOSE])
        case.market.revoke_qualification_source_rights(rights[MODEL_SOURCE_USE])

    case.revoke_after_wire = revoke_after_adjusted_send

    with pytest.raises(AnalysisSnapshotAcquisitionError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        case.acquire()

    assert [call["fqt"] for call in case.daily_calls] == ["0", "1"]
    assert _files(case) == files_before
    usage = _usage(case)
    assert usage.used_calls == 2 and usage.succeeded_calls == 0
    assert usage.dispatched_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == 2


def test_source_revocation_before_publish_is_rejected_without_importing(acquisition_case, monkeypatch):
    case = acquisition_case
    rights = case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    files_before = _files(case)
    original_attach = evidence_module.attach_snapshot_source_evidence

    def revoke_before_publish(*args, **kwargs):
        case.market.revoke_qualification_source_rights(rights[DAILY_FACTS_PURPOSE])
        case.market.revoke_qualification_source_rights(rights[MODEL_SOURCE_USE])
        return original_attach(*args, **kwargs)

    monkeypatch.setattr(
        evidence_module, "attach_snapshot_source_evidence", revoke_before_publish,
    )

    with pytest.raises(AnalysisSnapshotAcquisitionError, match="PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"):
        case.acquire()

    assert len(case.daily_calls) == 2
    assert _files(case) == files_before
    usage = _usage(case)
    assert usage.used_calls == 2 and usage.succeeded_calls == 0
    assert usage.dispatched_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == 2
