"""Financial provenance and refresh failures reach the exact model evidence DTO."""
from datetime import datetime, timedelta
import json
from types import SimpleNamespace

from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.observed_financials import ObservedFinancialsProvider, FinancialDataError
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotStore
from aq_next.persistence.ledger import ClockReading
from aq_next.runtime import _ResearchRuntime
from test_data_snapshots import _payload, CUTOFF
from test_observed_financials import _Transport, _response, _row
from test_snapshot_document_seam import _quote


def _financial(snapshot):
    payload, refs = _ResearchRuntime._evidence(snapshot, ("CN.SH.600519",))
    # This is the serialization boundary consumed by the model adapter.
    payload = json.loads(json.dumps(payload, allow_nan=False))
    row = next(item for item in payload["entries"] if item["kind"] == "FINANCIAL")
    assert row["evidence_ref"] in refs
    return row["value"]


def test_legacy_snapshot_keeps_its_reports_only_evidence_shape(tmp_path, *, isolated_profile_lease_factory):
    snapshot = SnapshotStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(json.dumps(_payload()), knowledge_cutoff=CUTOFF)
    assert set(_financial(snapshot)) == {"reports"}
    assert "provenance" not in _financial(snapshot)["reports"][0]


def test_provider_snapshot_model_chain_preserves_field_lineage_and_explicit_failed_refresh(tmp_path, *, isolated_profile_lease_factory):
    at = datetime.fromisoformat("2026-09-22T10:00:00+08:00")
    transport = _Transport(
        _response([_row(SECUCODE="600519.SH", SECURITY_CODE="600519")]),
        FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE"),
    )
    financials = ObservedFinancialsProvider(clock=lambda: at, transport=transport, cache_ttl=timedelta(0))
    market = ObservedPaperMarketData(("600519.SH",), lambda: ClockReading(at, at),
                                   financials_provider=financials)

    class DailyProvider:
        provider_id = "CONTROLLED_DAILY"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, *args, adjusted=False, **kwargs):
            return (_quote("CN.SH.600519", "600519.SH", adjusted=adjusted),)

    store = SnapshotStore(tmp_path / "snapshots", profile_lease=isolated_profile_lease_factory(tmp_path))
    market.provider = DailyProvider()
    market.bind_runtime(SimpleNamespace(import_snapshot=lambda raw, *, cutoff, **kwargs:
        store.import_json(raw, knowledge_cutoff=cutoff, **kwargs)))
    success = _financial(market.snapshot(SimpleNamespace(task_key="first")))
    assert success["fetch_status"]["cache_status"] == "REFRESHED"
    assert success["fetch_status"]["last_success_at"] == at.isoformat()
    assert success["reports"][0]["provenance"]["field_sources"]["net_profit"] == {
        "upstream_field": "PARENTNETPROFIT", "unit": "CNY", "conversion": "IDENTITY",
    }
    assert success["reports"][0]["provenance"]["research_input_only"] is True
    failed = _financial(market.snapshot(SimpleNamespace(task_key="second")))
    assert failed["reports"] == []
    status = failed["fetch_status"]
    assert status["cache_status"] == "REFRESH_FAILED"
    assert status["failure_code"] == "FINANCIAL_UPSTREAM_UNAVAILABLE"
    assert status["stale_fallback_policy"] == "FAIL_CLOSED"
    assert status["pit_history_scope"] == "PROCESS_MEMORY_ONLY"
    assert status["available_record_count"] == 0
    assert "FINANCIAL_UPSTREAM_UNAVAILABLE" in failed["source_issues"]
    assert len(transport.calls) == 2


def test_provider_wide_failure_reaches_snapshot_and_model_as_zero_report_status(tmp_path, *, isolated_profile_lease_factory):
    at = datetime.fromisoformat("2026-09-22T10:00:00+08:00")

    class FailingFinancials:
        def fetch(self, _symbols):
            raise FinancialDataError("FINANCIAL_CLOCK_REGRESSION")

    class DailyProvider:
        provider_id = "CONTROLLED_DAILY"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, *args, adjusted=False, **kwargs):
            return (_quote("CN.SH.600519", "600519.SH", adjusted=adjusted),)

    market = ObservedPaperMarketData(
        ("600519.SH",),
        lambda: ClockReading(at, at, "TEST_CONTROLLED"),
        financials_provider=FailingFinancials(),
    )
    store = SnapshotStore(tmp_path / "snapshots", profile_lease=isolated_profile_lease_factory(tmp_path))
    market.provider = DailyProvider()
    market.bind_runtime(SimpleNamespace(import_snapshot=lambda raw, *, cutoff, **kwargs:
        store.import_json(raw, knowledge_cutoff=cutoff, **kwargs)))

    snapshot = market.snapshot(SimpleNamespace(task_key="provider-wide-failure"))
    value = _financial(snapshot)

    assert snapshot.financials == ()
    assert value["reports"] == []
    assert value["source_issues"] == [
        "FINANCIAL_CLOCK_REGRESSION", "FINANCIALS_MISSING",
    ]
    assert value["fetch_status"] == {
        "schema": "AQN-FINANCIAL-FETCH-STATUS/1",
        "symbol": "600519.SH",
        "instrument_id": "CN.SH.600519",
        "cache_status": "REFRESH_FAILED",
        "last_success_at": None,
        "last_attempt_at": at.isoformat(),
        "failure_code": "FINANCIAL_CLOCK_REGRESSION",
        "cache_ttl_seconds": 0,
        "max_response_bytes": 1_048_576,
        "max_rows_per_response": 16,
        "max_reports_per_symbol": 4,
        "max_observations_per_symbol": 16,
        "observations_retained": 0,
        "observations_pruned": 0,
        "available_record_count": 0,
        "round_deadline_seconds": 12,
        "pit_history_scope": "PROCESS_MEMORY_ONLY",
        "stale_fallback_policy": "FAIL_CLOSED",
    }


def test_failed_refresh_stays_fail_closed_through_next_model_snapshot_until_recovery(tmp_path, *, isolated_profile_lease_factory):
    at = datetime.fromisoformat("2026-09-22T10:00:00+08:00")
    transport = _Transport(
        _response([_row(SECUCODE="600519.SH", SECURITY_CODE="600519")]),
        FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE"),
        FinancialDataError("FINANCIAL_UPSTREAM_UNAVAILABLE"),
        _response([_row(SECUCODE="600519.SH", SECURITY_CODE="600519")]),
    )
    financials = ObservedFinancialsProvider(clock=lambda: at, transport=transport)

    class DailyProvider:
        provider_id = "CONTROLLED_DAILY"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, *args, adjusted=False, **kwargs):
            return (_quote("CN.SH.600519", "600519.SH", adjusted=adjusted),)

    market = ObservedPaperMarketData(
        ("600519.SH",), lambda: ClockReading(at, at, "TEST_CONTROLLED"),
        financials_provider=financials,
    )
    store = SnapshotStore(tmp_path / "snapshots", profile_lease=isolated_profile_lease_factory(tmp_path))
    market.provider = DailyProvider()
    market.bind_runtime(SimpleNamespace(import_snapshot=lambda raw, *, cutoff, **kwargs:
        store.import_json(raw, knowledge_cutoff=cutoff, **kwargs)))

    first = _financial(market.snapshot(SimpleNamespace(task_key="first")))
    assert first["reports"]
    assert first["fetch_status"]["cache_status"] == "REFRESHED"
    assert len(transport.calls) == 1

    forced = financials.fetch(("600519.SH",), refresh=True)
    assert forced.records == ()
    assert forced.fetch_statuses[0].cache_status == "REFRESH_FAILED"
    assert len(transport.calls) == 2

    third = _financial(market.snapshot(SimpleNamespace(task_key="third")))
    assert third["reports"] == []
    assert third["fetch_status"] == {
        "schema": "AQN-FINANCIAL-FETCH-STATUS/1",
        "symbol": "600519.SH",
        "instrument_id": "CN.SH.600519",
        "cache_status": "REFRESH_FAILED",
        "last_success_at": at.isoformat(),
        "last_attempt_at": at.isoformat(),
        "failure_code": "FINANCIAL_UPSTREAM_UNAVAILABLE",
        "cache_ttl_seconds": 900,
        "max_response_bytes": 1_048_576,
        "max_rows_per_response": 16,
        "max_reports_per_symbol": 4,
        "max_observations_per_symbol": 16,
        "observations_retained": 1,
        "observations_pruned": 0,
        "available_record_count": 0,
        "round_deadline_seconds": 12,
        "pit_history_scope": "PROCESS_MEMORY_ONLY",
        "stale_fallback_policy": "FAIL_CLOSED",
    }
    assert third["source_issues"] == [
        "FINANCIAL_UPSTREAM_UNAVAILABLE", "FINANCIALS_MISSING",
    ]
    assert len(transport.calls) == 3

    recovered = _financial(market.snapshot(SimpleNamespace(task_key="recovered")))
    assert recovered["reports"]
    assert recovered["fetch_status"]["cache_status"] == "REFRESHED"
    assert recovered["fetch_status"]["failure_code"] is None
    assert len(transport.calls) == 4
