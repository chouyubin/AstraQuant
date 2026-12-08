"""CONTROLLED listing SOURCE/DATA/receipt integration; no real HTTP or model.

The original daily fixture supplies a test-only market catalog and clock.
The listing contract remains distinct, but these are controlled wire responses,
not production entitlement, installed-runtime or user acceptance evidence.
"""
from dataclasses import replace
from datetime import datetime, timezone
import hashlib
import json
from types import MappingProxyType, SimpleNamespace

import pytest

import aq_next.data.eastmoney_listing_dates as listing_wire
import aq_next.data.paper_market_data as market_module
from aq_next.data.eastmoney_listing_dates import EastmoneyListingDateProvider, ListingDateError
from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime
from aq_next.data.paper_daily_acquisition_receipt import validate_daily_listing_snapshot_acquisition
from aq_next.data.paper_market_data import PaperMarketDataError
from test_daily_acquisition_receipt import _controlled_host_clock
from test_daily_source_consumer_binding import _rights, daily_source_host
from test_paper_daily_acquisition import acquisition_case, DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE


INSTRUMENTS = ("CN.SH.600000",)
LISTING_FACTS_PURPOSE = "DAILY_LISTING_FACTS"
LISTING_SOURCE_USE_CONTRACT = "AQN-PAPER-DAILY-LISTING-SOURCE-USE/1"


def _body():
    return json.dumps({"rc": 0, "data": {"f57": "600000", "f58": "CONTROLLED", "f189": 19991110}}).encode()


def _listing_host(case, monkeypatch):
    from aq_next.data.paper_daily_listing_source import _listing_source_rights_factory

    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    monkeypatch.setattr(market_module, "_AUDITED_PIT_SOURCE_RIGHTS_CATALOG", MappingProxyType({
        **market_module._AUDITED_PIT_SOURCE_RIGHTS_CATALOG,
        LISTING_SOURCE_USE_CONTRACT: _listing_source_rights_factory(),
    }))
    right = _rights(case.app, case.resources, case.market, case.scope, LISTING_FACTS_PURPOSE)
    assert right is not None, case.market.last_qualification_source_rights_error
    return right


def _controlled_wire(monkeypatch, *, after_send=None):
    calls = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def getcode(self):
            return 200

        def read(self, size):
            assert size == 65537
            return _body()

    class Opener:
        def open(self, request, *, timeout):
            calls.append((request.full_url, timeout))
            if after_send is not None:
                after_send()
            return Response()

    monkeypatch.setattr(listing_wire, "build_opener", lambda *_args: Opener())
    return calls


def test_reader_guard_brackets_wire_and_raw_capture_cannot_relabel_facts():
    events = []

    def transport(*_args):
        events.append("wire")
        return _body()

    def before():
        events.append("admit")

    before.validate_result = lambda: events.append("validate")
    provider = EastmoneyListingDateProvider(
        transport=transport, clock=lambda: datetime(2026, 9, 21, 8, 30, tzinfo=timezone.utc),
    )
    capture = provider.fetch(INSTRUMENTS[0], before_send=before)
    assert events == ["admit", "wire", "validate"]
    assert capture.response_digest == hashlib.sha256(_body()).hexdigest()
    with pytest.raises(ListingDateError, match="LISTING_EVIDENCE_MISMATCH"):
        replace(capture, listing_date="2000-01-01")
    events.clear()

    def refused():
        raise PaperMarketDataError("CONTROLLED_REVOKED_BEFORE_WIRE")

    with pytest.raises(PaperMarketDataError, match="CONTROLLED_REVOKED_BEFORE_WIRE"):
        provider.fetch(INSTRUMENTS[0], before_send=refused)
    assert events == []


def test_daily_raw_grants_do_not_admit_listing_or_dispatch_data(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    calls = _controlled_wire(monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_LISTING"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-listing-no-grant"), include_listing_facts=True,
        )
    assert calls == [] and case.daily_calls == []
    assert case.market._daily_acquisition_receipts == {}
    assert case.app._runtime._ledger.snapshot() == before


def test_settled_listing_and_market_receipt_support_readonly_current_policy_resolver(acquisition_case, monkeypatch):
    case = acquisition_case
    _listing_host(case, monkeypatch)
    calls = _controlled_wire(monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="controlled-listing-receipt"), include_listing_facts=True,
    )
    receipt = validate_daily_listing_snapshot_acquisition(case.market, snapshot, instrument_ids=INSTRUMENTS)
    assert len(calls) == 1 and len(case.daily_calls) == 2
    assert receipt.listing_scope == INSTRUMENTS
    assert receipt.listing_captures[0].raw_bytes == _body()
    assert len(receipt.data_usage_ids) == 3
    assert case.resources.data_usage_status_reader()["succeeded_calls"] == 3
    case.clock.value = "2026-09-21T16:31:00+08:00"
    facts = case.market.daily_listing_facts(
        INSTRUMENTS[0], "2026-09-22", policy=case.app.spec.policy, reading=case.clock(),
        knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(), decision_at=case.clock.value,
    )
    assert facts["listing_date"] == "1999-11-10"
    assert facts["response_digest"] == hashlib.sha256(_body()).hexdigest()
    assert len(calls) == 1, "commit-time resolver must perform no HTTP"
    assert case.app._runtime._ledger.snapshot() == before
    assert not case.app.spec.paper_fill_ready
    # Cold bytes keep their factual identity, but cannot recreate this receipt.
    case.market._daily_acquisition_receipts.clear()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED"):
        case.market.daily_listing_facts(
            INSTRUMENTS[0], "2026-09-22", policy=case.app.spec.policy, reading=case.clock(),
            knowledge_cutoff=snapshot.knowledge_cutoff.isoformat(), decision_at=case.clock.value,
        )
    assert case.market._runtime._snapshot_store.load_imported_snapshot(
        snapshot.content_hash, knowledge_cutoff=snapshot.knowledge_cutoff,
    ).content_hash == snapshot.content_hash


def test_listing_revocation_after_send_settles_data_and_does_not_publish(acquisition_case, monkeypatch):
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError

    case = acquisition_case
    right = _listing_host(case, monkeypatch)
    before = case.app._runtime._ledger.snapshot()
    calls = _controlled_wire(monkeypatch, after_send=lambda: case.market.revoke_qualification_source_rights(right))
    with pytest.raises(AnalysisSnapshotAcquisitionError, match="^PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT$"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-listing-revocation"), include_listing_facts=True,
        )
    assert len(calls) == 1 and case.daily_calls == []
    usage = case.resources.data_usage_status_reader()
    assert usage["used_calls"] == usage["indeterminate_calls"] == 1
    assert usage["succeeded_calls"] == usage["dispatched_calls"] == 0
    assert case.market._daily_acquisition_receipts == {}
    assert case.app._runtime._ledger.snapshot() == before


def test_price_only_tail_acquisition_does_not_require_new_listing_source(acquisition_case, monkeypatch):
    case = acquisition_case
    case.issue_rights((DAILY_FACTS_PURPOSE, MODEL_SOURCE_USE))
    _controlled_host_clock(case, monkeypatch)
    calls = _controlled_wire(monkeypatch)
    snapshot = acquire_daily_snapshot_from_runtime(
        case.market, SimpleNamespace(task_key="controlled-existing-price-tail"), include_listing_facts=False,
    )
    assert calls == [] and len(case.daily_calls) == 2
    assert case.resources.data_usage_status_reader()["succeeded_calls"] == 2
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED"):
        validate_daily_listing_snapshot_acquisition(case.market, snapshot, instrument_ids=INSTRUMENTS)


def test_reader_deadline_includes_final_raw_capture_validation(monkeypatch):
    elapsed = [0.0]
    parses = [0]
    original = listing_wire._parse_payload

    def validate_then_delay(*args):
        value = original(*args)
        parses[0] += 1
        if parses[0] == 2:
            elapsed[0] = 6.0
        return value

    monkeypatch.setattr(listing_wire, "_parse_payload", validate_then_delay)
    provider = EastmoneyListingDateProvider(
        transport=lambda *_args: _body(),
        clock=lambda: datetime(2026, 9, 21, 8, 30, tzinfo=timezone.utc),
        monotonic=lambda: elapsed[0], overall_deadline_seconds=5.0,
    )
    with pytest.raises(ListingDateError, match="LISTING_DEADLINE_EXCEEDED"):
        provider.fetch(INSTRUMENTS[0])
    assert parses[0] == 2


@pytest.mark.parametrize("rc", [1, True, None])
def test_metadata_error_status_cannot_publish_listing_capture(rc):
    payload = json.loads(_body())
    payload["rc"] = rc
    provider = EastmoneyListingDateProvider(
        transport=lambda *_args: json.dumps(payload).encode(),
        clock=lambda: datetime(2026, 9, 21, 8, 30, tzinfo=timezone.utc),
    )
    with pytest.raises(ListingDateError, match="LISTING_RESPONSE_STATUS_INVALID"):
        provider.fetch(INSTRUMENTS[0])


def test_original_listing_binding_rejects_instance_snapshot_override(daily_source_host):
    from aq_next.data.paper_daily_listing_source import daily_listing_source_binding

    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    before = app._runtime._ledger.snapshot()
    original = daily_listing_source_binding(market, app.spec)
    assert original["provider_id"] == "EASTMONEY_SINGLE_STOCK_LISTING_METADATA"
    provider = market._daily_listing_provider
    captured = provider.binding_snapshot()
    provider.binding_snapshot = lambda: captured
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_LISTING_PROVIDER_BINDING_INVALID"):
        daily_listing_source_binding(market, app.spec)
    assert app._runtime._ledger.snapshot() == before
