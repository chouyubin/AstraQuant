"""CONTROLLED_SYNTHETIC refresh through original source/store/DATA owners."""
from __future__ import annotations

from datetime import datetime
from functools import partial
import json
from pathlib import Path
import time
from types import SimpleNamespace

import pytest

import aq_next.data.free_market_data as daily
from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
from aq_next.data.observed_financials import ENDPOINT, FinancialHttpResponse, RequestsFinancialTransport
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetStore
from aq_next.providers.data import DataUsageCapability
from aq_next.runtime import _ResearchRuntime


AT = datetime.fromisoformat("2026-10-24T11:00:00+08:00")
ACCOUNT = "CONTROLLED_ANALYSIS_ACCOUNT"
GRANT = ACCOUNT + ":data-source-usage"


def _daily_body(query, *, malformed=False):
    market, code = query["secid"].split(".")
    price = "10" if query["fqt"] == "0" else "9"
    high = "1" if malformed else price
    return json.dumps({"rc": 0, "data": {
        "code": code, "market": int(market), "name": "CONTROLLED " + code,
        "klines": [f"2026-10-23,{price},{price},{high},{price},12,12000,0,0,0,0.5"],
    }}).encode("utf-8")


def _controlled_efinance_worker(connection, query, timeout_seconds, *, flags, marker):
    """Spawn-safe HTTP seam: only public flags/query and a test marker enter."""
    import requests
    from aq_next.data.analysis_efinance_worker import _efinance_worker_entry

    class ControlledSession:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            assert kwargs["params"] == query
            assert kwargs["verify"] is True and kwargs["allow_redirects"] is False
            assert kwargs["stream"] is True
            Path(marker).write_text(json.dumps(query), encoding="utf-8")
            if flags["stall_seconds"]:
                time.sleep(flags["stall_seconds"])
            body = _daily_body(query, malformed=flags["malformed"])
            response = requests.Response()
            response.status_code = 200
            response.url = url
            response.headers = {"Content-Length": str(len(body))}
            response._content = body
            response._content_consumed = True
            return response

    requests.Session = ControlledSession
    _efinance_worker_entry(connection, query, timeout_seconds)


class _FinancialTransport:
    """One public business response; no production transport or credentials."""

    def __init__(self):
        row = {
            "SECUCODE": "600519.SH", "SECURITY_CODE": "600519",
            "SECURITY_NAME_ABBR": "CONTROLLED", "ORG_CODE": "CONTROLLED",
            "REPORT_DATE": "2026-06-30 00:00:00",
            "NOTICE_DATE": "2026-08-28 00:00:00",
            "UPDATE_DATE": "2026-08-28 00:00:00", "REPORT_TYPE": "中报",
            "TOTALOPERATEREVE": 1000, "PARENTNETPROFIT": 50,
            "EPSJB": 0.1, "ROEJQ": 3, "XSMLL": None, "ZCFZL": 20,
        }
        self.body = json.dumps({
            "success": True, "code": 0, "message": "ok", "result": {"data": [row]},
        }).encode("utf-8")
        self.calls = []

    def __call__(self, url, params, *, deadline_monotonic):
        assert not self.calls, "unexpected repeat of the controlled financial request"
        self.calls.append((url, dict(params)))
        return FinancialHttpResponse(200, {}, self.body, ENDPOINT)


@pytest.fixture
def refresh_case(tmp_path, monkeypatch, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    runtime = object.__new__(_ResearchRuntime)
    runtime._snapshot_store = store
    runtime._snapshot_store_path = store.import_dir.resolve()
    runtime._profile_dir = lease.profile_root
    runtime.profile_lease = lease
    runtime._issued_snapshots = {}
    case = SimpleNamespace(
        root=tmp_path, lease=lease, store=store, runtime=runtime,
        clock_calls=0, host_calls=0, factory_calls=0, budget=None,
        caps=[], public_requests=[], daily_calls=[], settled_after_save=[],
        financial_transport=_FinancialTransport(),
        deny_financial=False, clock_bad=False, host_active=True,
        revoke_after_raw=None, malformed_raw=False, malformed_adjusted=False,
        interrupt_adjusted=False, worker_stall_seconds=0.0, revoke_on_worker_get=False,
        worker_markers=[], worker_elapsed=[],
    )

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return AT if tz is None else AT.astimezone(tz)

    monkeypatch.setattr(daily, "datetime", FixedDateTime)

    def clock():
        case.clock_calls += 1
        return ClockReading(AT, AT, "CONTROLLED_ANALYSIS_CLOCK")

    def host_current():
        case.host_calls += 1
        if case.revoke_on_worker_get and any(path.exists() for path in case.worker_markers):
            case.host_active = False
        if not case.host_active:
            raise AnalysisSnapshotAcquisitionError("CONTROLLED_HOST_REVOKED")
        lease.assert_owner()

    def clock_verify(reading):
        if case.clock_bad:
            return False
        assert reading == ClockReading(AT, AT, "CONTROLLED_ANALYSIS_CLOCK")
        return None

    def preflight(request):
        case.public_requests.append(request)
        if case.deny_financial and request["domain"] == "FINANCIAL":
            raise AnalysisSnapshotAcquisitionError("CONTROLLED_FINANCIAL_ENTITLEMENT_MISSING")
        # One stable, explicitly controlled source-owner configuration for the
        # batch. The test does not assert any actual production source right.
        return {"provider_id": "CONTROLLED_SYNTHETIC_SOURCE_OWNER", "configuration_digest": "d" * 64}

    def usage_factory(*, source_config, max_input_bytes):
        if case.budget is None:
            case.budget = BudgetStore(tmp_path / "model-budget.sqlite3", profile_lease=lease)
        cap = DataUsageCapability.after_entitlement_preflight(
            store=case.budget, grant_id=GRANT, grant_version=1, account_id=ACCOUNT,
            source_config=source_config, max_input_bytes=max_input_bytes,
        )
        case.caps.append(cap)
        return cap

    def controlled_get(_url, *, params, **kwargs):
        assert kwargs["verify"] is True and kwargs["allow_redirects"] is False
        case.daily_calls.append(dict(params))
        if params["fqt"] == "1" and case.interrupt_adjusted:
            raise KeyboardInterrupt("CONTROLLED_SOURCE_INTERRUPTED")
        if params["fqt"] == "0" and case.revoke_after_raw == "host":
            case.host_active = False
        elif params["fqt"] == "0" and case.revoke_after_raw == "grant":
            case.budget.revoke_grant(GRANT)
        malformed = ((case.malformed_raw and params["fqt"] == "0")
                     or (case.malformed_adjusted and params["fqt"] == "1"))
        body = _daily_body(params, malformed=malformed)
        return SimpleNamespace(
            status_code=200, content=body, json=lambda: json.loads(body),
            raise_for_status=lambda: None, headers={},
        )

    def provider_init(self, *, expected_version=daily.EFINANCE_VERSION, attempt_guard=None):
        case.factory_calls += 1
        self._client = daily._VerifiedEastmoneyHistoryClient(controlled_get, attempt_guard=attempt_guard)

    monkeypatch.setattr(daily.EfinanceAshareProvider, "__init__", provider_init)
    case.provider_init = provider_init

    from aq_next.data import analysis_efinance_worker as worker
    original_worker_fetch = worker.fetch_efinance_response_guarded

    def controlled_worker_fetch(query, *, before_wire, check_current, timeout_seconds=10, _worker_target=None):
        assert _worker_target is None
        marker = tmp_path / f"controlled-ef-wire-{len(case.worker_markers)}.json"
        case.worker_markers.append(marker)
        flags = {
            "malformed": ((case.malformed_raw and query["fqt"] == "0")
                          or (case.malformed_adjusted and query["fqt"] == "1")),
            "stall_seconds": case.worker_stall_seconds,
        }
        started = time.monotonic()
        try:
            response = original_worker_fetch(
                query, before_wire=before_wire, check_current=check_current,
                timeout_seconds=timeout_seconds,
                _worker_target=partial(_controlled_efinance_worker, flags=flags, marker=str(marker)),
            )
        finally:
            case.worker_elapsed.append(time.monotonic() - started)
            if marker.exists():
                case.daily_calls.append(json.loads(marker.read_text(encoding="utf-8")))
        if query["fqt"] == "0" and case.revoke_after_raw == "host":
            case.host_active = False
        elif query["fqt"] == "0" and case.revoke_after_raw == "grant":
            case.budget.revoke_grant(GRANT)
        if query["fqt"] == "1" and case.interrupt_adjusted:
            raise KeyboardInterrupt("CONTROLLED_SOURCE_INTERRUPTED")
        return response

    monkeypatch.setattr(worker, "fetch_efinance_response_guarded", controlled_worker_fetch)

    def financial_transport(self, url, params, *, deadline_monotonic, assert_current=None):
        if assert_current is not None:
            assert_current()
        return case.financial_transport(url, params, deadline_monotonic=deadline_monotonic)

    monkeypatch.setattr(RequestsFinancialTransport, "__call__", financial_transport)
    original_complete = DataUsageCapability.complete_provider_call

    def complete_after_save(cap, request_id):
        saved = list(store.import_dir.glob("*.json"))
        assert len(saved) == 1, "DATA success must follow the original immutable snapshot save"
        assert runtime._issued_snapshots, "the original Runtime must issue the saved snapshot"
        case.settled_after_save.append(request_id)
        return original_complete(cap, request_id)

    monkeypatch.setattr(DataUsageCapability, "complete_provider_call", complete_after_save)
    execution_financial_provider = object()
    market = ObservedPaperMarketData(
        ("600519.SH",), clock, financials_provider=execution_financial_provider,
    )
    market.bind_runtime(runtime)
    case.market = market
    case.execution_financial_provider = execution_financial_provider

    def refresh(**overrides):
        arguments = dict(
            instrument_ids=("CN.SH.600519",), request_id="CONTROLLED_ANALYSIS_REFRESH",
            assert_current=host_current, provider_factories=(daily.EfinanceAshareProvider,),
            preflight_data_usage=preflight, data_usage_capability_factory=usage_factory,
            verify_source_clock=clock_verify,
        )
        arguments.update(overrides)
        return market.refresh_analysis_snapshot(**arguments)

    case.refresh = refresh
    return case


def _usage(case):
    return DataUsageCapability.read_persisted_usage_status(
        store=case.budget, grant_id=GRANT, grant_version=1, account_id=ACCOUNT,
    )


def _cold(case, result):
    return SnapshotStore(case.store.import_dir, profile_lease=case.lease).load_imported_snapshot(
        result["content_hash"], knowledge_cutoff=datetime.fromisoformat(result["knowledge_cutoff"]),
    )


def test_missing_preflight_does_not_touch_clock_provider_or_budget(refresh_case):
    case = refresh_case

    result = case.refresh(preflight_data_usage=None)

    assert result["status"] == "NOT_READY"
    assert result["error_code"] == "ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED"
    assert case.clock_calls == case.host_calls == case.factory_calls == 0
    assert case.budget is None and not (case.root / "model-budget.sqlite3").exists()
    assert not case.store.import_dir.exists()
    assert case.daily_calls == case.financial_transport.calls == []


def test_three_real_attempt_reservations_save_and_cold_validate_before_success(refresh_case):
    case = refresh_case

    result = case.refresh()

    assert result["status"] == "SAVED", result
    assert len(case.daily_calls) == 2 and len(case.financial_transport.calls) == 1
    assert len(case.caps) == len(case.settled_after_save) == 3
    usage = _usage(case)
    assert usage.used_calls == usage.succeeded_calls == usage.unknown_cost_calls == 3
    assert usage.dispatched_calls == usage.failed_calls == usage.indeterminate_calls == 0
    assert usage.actual_cost_total is None and usage.actual_cost_currency is None
    assert usage.remaining_cost is None
    cold = _cold(case, result)
    assert cold.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert len(cold.raw_prices) == len(cold.research_prices) == len(cold.financials) == 1
    evidence = json.loads(cold.source_evidence_json)
    assert len(evidence["bodies"]) == 3
    assert {row["verification_status"] for row in evidence["rows"]} == {"RAW_RESPONSE_RENORMALIZED"}
    assert result["model_input_authorized"] is False
    assert case.market.provider is None
    assert case.market._financials_provider is case.execution_financial_provider


def test_missing_financial_entitlement_preserves_market_snapshot_and_precise_gap(refresh_case):
    case = refresh_case
    case.deny_financial = True

    result = case.refresh()

    assert result["status"] == "SAVED", result
    assert "CONTROLLED_FINANCIAL_ENTITLEMENT_MISSING" in result["limitations"]
    assert "FINANCIAL_ACQUISITION_NOT_READY" in result["limitations"]
    assert len(case.daily_calls) == 2 and case.financial_transport.calls == []
    assert len(case.settled_after_save) == 2
    cold = _cold(case, result)
    assert cold.financials == () and len(cold.raw_prices) == len(cold.research_prices) == 1
    assert _usage(case).succeeded_calls == 2
    assert case.market.provider is None


@pytest.mark.parametrize("revocation", ["grant", "host"])
def test_revocation_after_first_wire_prevents_second_attempt_and_snapshot_save(refresh_case, revocation):
    case = refresh_case
    case.revoke_after_raw = revocation

    result = case.refresh()

    assert result["status"] in {"FAILED", "NOT_READY"}
    assert result["content_hash"] is None
    assert len(case.daily_calls) == 1 and case.financial_transport.calls == []
    assert list(case.store.import_dir.glob("*.json")) == []
    assert case.runtime._issued_snapshots == {}
    assert case.settled_after_save == []
    usage = _usage(case)
    assert usage.used_calls == 1 and usage.succeeded_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == 1


def test_untrusted_clock_is_rejected_before_factory_budget_or_wire(refresh_case):
    case = refresh_case
    case.clock_bad = True

    result = case.refresh()

    assert result["status"] == "NOT_READY"
    assert result["error_code"] == "ANALYSIS_SOURCE_CLOCK_INVALID"
    assert case.clock_calls == 1 and case.factory_calls == 0 and case.budget is None
    assert case.daily_calls == case.financial_transport.calls == []
    assert not case.store.import_dir.exists()


def test_busy_refresh_returns_without_touching_current_attempt_owners(refresh_case):
    case = refresh_case
    assert case.market._analysis_snapshot_lock.acquire(blocking=False)
    try:
        result = case.refresh()
    finally:
        case.market._analysis_snapshot_lock.release()

    assert result["status"] == "NOT_READY"
    assert result["error_code"] == "ANALYSIS_SOURCE_REFRESH_BUSY"
    assert case.clock_calls == case.host_calls == case.factory_calls == 0
    assert case.budget is None and case.daily_calls == case.financial_transport.calls == []


def test_http_success_with_invalid_ohlc_never_settles_data_as_success(refresh_case):
    case = refresh_case
    case.malformed_raw = True

    result = case.refresh()

    assert result["status"] == "FAILED", result
    assert len(case.daily_calls) == 1 and case.financial_transport.calls == []
    assert case.runtime._issued_snapshots == {} and case.settled_after_save == []
    assert list(case.store.import_dir.glob("*.json")) == []
    usage = _usage(case)
    assert usage.used_calls == 1 and usage.succeeded_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == 1


@pytest.mark.parametrize("primary_failure", ["construction", "after_raw"])
def test_explicit_fallback_discards_failed_primary_pending_attempts(
    refresh_case, monkeypatch, primary_failure,
):
    case = refresh_case
    selected = []

    def primary_init(self, *, attempt_guard=None):
        selected.append("EF")
        if primary_failure == "construction":
            raise daily.FreeMarketDataError("FREE_DATA_CLIENT_MISSING", "controlled missing client")
        case.malformed_adjusted = True
        case.provider_init(self, attempt_guard=attempt_guard)

    def fallback_init(self, *, attempt_guard=None):
        selected.append("AK")
        case.malformed_adjusted = False
        # This controlled AK construction retains the original EF client,
        # wire guard, row normalization and original AK snapshot builder.
        case.provider_init(self, attempt_guard=attempt_guard)

    monkeypatch.setattr(daily.EfinanceAshareProvider, "__init__", primary_init)
    monkeypatch.setattr(AkshareAshareProvider, "__init__", fallback_init)
    monkeypatch.setattr(AkshareAshareProvider, "fetch_daily", daily.EfinanceAshareProvider.fetch_daily)

    result = case.refresh(provider_factories=(daily.EfinanceAshareProvider, AkshareAshareProvider))

    assert result["status"] == "SAVED", result
    assert selected == ["EF", "AK"]
    failed_attempts = 0 if primary_failure == "construction" else 2
    assert len(case.daily_calls) == 2 + failed_attempts
    assert len(case.financial_transport.calls) == 1
    assert len(case.settled_after_save) == 3
    usage = _usage(case)
    assert usage.used_calls == 3 + failed_attempts
    assert usage.succeeded_calls == 3 and usage.dispatched_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == failed_attempts
    cold = _cold(case, result)
    assert len(cold.raw_prices) == len(cold.research_prices) == len(cold.financials) == 1
    assert case.market.provider is None
    assert case.market._financials_provider is case.execution_financial_provider


def test_wire_callback_revocation_after_guard_entry_is_failed_without_wire(refresh_case, monkeypatch):
    case = refresh_case
    original_read = daily._VerifiedEastmoneyHistoryClient._read_quote_history

    def revoke_before_wire(self, *args, **kwargs):
        assert callable(kwargs["_assert_current"]), "the guard context has already admitted this request"
        assert len(case.caps) == 1
        case.host_active = False
        return original_read(self, *args, **kwargs)

    monkeypatch.setattr(daily._VerifiedEastmoneyHistoryClient, "_read_quote_history", revoke_before_wire)

    result = case.refresh()

    assert result["status"] in {"FAILED", "NOT_READY"}
    assert case.daily_calls == case.financial_transport.calls == []
    assert case.settled_after_save == [] and case.runtime._issued_snapshots == {}
    assert list(case.store.import_dir.glob("*.json")) == []
    usage = _usage(case)
    assert usage.used_calls == usage.failed_calls == 1
    assert usage.succeeded_calls == usage.indeterminate_calls == usage.dispatched_calls == 0


def test_keyboard_interrupt_settles_all_pending_attempts_and_reraises(refresh_case):
    case = refresh_case
    case.interrupt_adjusted = True

    with pytest.raises(KeyboardInterrupt, match="CONTROLLED_SOURCE_INTERRUPTED"):
        case.refresh()

    assert [request["fqt"] for request in case.daily_calls] == ["0", "1"]
    assert case.financial_transport.calls == case.settled_after_save == []
    assert case.runtime._issued_snapshots == {}
    assert list(case.store.import_dir.glob("*.json")) == []
    usage = _usage(case)
    assert usage.used_calls == 2 and usage.succeeded_calls == usage.dispatched_calls == 0
    assert usage.failed_calls + usage.indeterminate_calls == 2
    assert case.market._analysis_snapshot_lock.acquire(blocking=False)
    case.market._analysis_snapshot_lock.release()
