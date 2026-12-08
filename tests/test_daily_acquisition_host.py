"""CONTROLLED registered daily source/preflight/clock admission; no SDK I/O."""
from types import SimpleNamespace

import pytest

from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.paper_daily_acquisition import (
    build_daily_source_preflight, acquire_daily_snapshot_from_runtime,
)
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.source_settings import DataSourceSettings
from test_daily_source_consumer_binding import DAILY_FACTS_PURPOSE, _controlled_catalog, _rights, daily_source_host
from test_daily_preset_execution_scope import original_host_without_background_pump
from test_personal_research_source import _issue, personal_source
from test_personal_research_task_permit import personal_task_case, personal_task_clock


def _admit(host):
    _bootstrap, app, resources, market, _settings, _clock, scope = host
    rights = {}
    for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"):
        rights[purpose] = _rights(app, resources, market, scope, purpose)
        assert rights[purpose] is not None, market.last_qualification_source_rights_error
    return rights


def _request(basis="RAW"):
    return {
        "provider_id": EFINANCE_PROVIDER_ID, "provider_contract_id": EFINANCE_PROVIDER_ID,
        "domain": "MARKET", "instrument_id": "CN.SH.600000", "price_basis": basis,
        "operation": "DAILY_HISTORY", "begin": "2026-09-01", "end": "2026-09-21",
        "daily_source_request_id": "controlled-daily-host", "daily_instrument_ids": ["CN.SH.600000"],
    }


def test_registered_daily_source_preflight_keeps_raw_qfq_data_identity_stable(daily_source_host):
    _admit(daily_source_host)
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    before = app._runtime._ledger.snapshot()
    preflight = build_daily_source_preflight(market)
    raw, adjusted = preflight(_request()), preflight(_request("RESEARCH_ADJUSTED"))
    assert raw == adjusted
    assert raw["provider_id"] == "EFINANCE" and raw["decision_id"] == "D-016"
    assert raw["raw_fields"] == ["open", "high", "low", "close", "volume", "amount_cny"]
    assert raw["research_fields"][-1] == "turnover_rate_pct"
    assert "request" not in raw and "credential" not in raw
    assert app._runtime._ledger.snapshot() == before


def test_registered_daily_source_rejects_unknown_attempt_and_revocation(daily_source_host, monkeypatch):
    _controlled_catalog(monkeypatch, daily_source_host[3])
    rights = _admit(daily_source_host)
    market = daily_source_host[3]
    preflight = build_daily_source_preflight(market)
    changed = _request()
    changed["invented_entitlement"] = True
    with pytest.raises(AnalysisSnapshotAcquisitionError, match="PAPER_DAILY_ACQUISITION_REQUEST_INVALID"):
        preflight(changed)
    market.revoke_qualification_source_rights(rights["MODEL_QUALIFICATION"])
    with pytest.raises(PaperMarketDataError):
        preflight(_request())


def test_original_daily_snapshot_host_refuses_untrusted_clock_before_sdk(daily_source_host, monkeypatch):
    _controlled_catalog(monkeypatch, daily_source_host[3])
    _admit(daily_source_host)
    _bootstrap, app, _resources, market, _settings, _clock, _scope = daily_source_host
    before = app._runtime._ledger.snapshot()
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_ACQUISITION_TRUSTED_CLOCK_REQUIRED"):
        acquire_daily_snapshot_from_runtime(market, SimpleNamespace(task_key="controlled-clock-refusal"))
    assert app._runtime._ledger.snapshot() == before
    assert app.spec.model_ready is False and app.spec.paper_fill_ready is False


@pytest.mark.parametrize("personal_source", ["PERSONAL_LOCAL_RESEARCH", "STRICT"], indirect=True)
def test_tencent_worker_endpoint_is_exact_and_only_personal(personal_source, monkeypatch):
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    from aq_next.data.personal_research_policy import PERSONAL_TENCENT_DAILY

    case = personal_source
    personal = case.market._provider_factories[0].research_policy["mode"] == "PERSONAL_LOCAL_RESEARCH"
    if not personal:
        # STRICT still needs separate source authority: this catalog is only
        # a controlled test owner, never a production authorization claim.
        _controlled_catalog(monkeypatch, case.market)
    for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"):
        _issue(case, purpose=purpose)
    proxy = _AttemptRequests(None, {
        "symbols": ("600000.SH",), "begin": "2026-11-01", "end": "2026-11-03",
        "upstream_policy": PERSONAL_TENCENT_DAILY, "timeout_seconds": 5,
    })
    request = proxy._identity(
        "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
        {"param": "sh600000,day,2026-11-01,2026-11-03,640,"},
    )
    request.update(daily_source_request_id="controlled-personal-endpoint", daily_instrument_ids=["CN.SH.600000"])
    before = case.app._runtime._ledger.snapshot()
    preflight = build_daily_source_preflight(case.market)
    without_endpoint = {key: value for key, value in request.items() if key != "endpoint_url"}
    admitted = preflight(request if personal else without_endpoint)
    assert admitted["provider_id"] == "AKSHARE"
    assert admitted["decision_id"] == ("D041" if personal else "D-016")
    rejected = [request] if not personal else [
        without_endpoint,
        {**request, "endpoint_url": "https://unapproved.invalid/daily"},
        {**request, "endpoint_url": "https://web.ifzq.gtimg.cn/other/klineweb/klineWeb/weekTrends"},
        {**request, "invented_entitlement": True},
    ]
    for changed in rejected:
        with pytest.raises(AnalysisSnapshotAcquisitionError, match="^PAPER_DAILY_ACQUISITION_REQUEST_INVALID$"):
            preflight(changed)
    assert case.app._runtime._ledger.snapshot() == before


def test_personal_preflight_reuses_policy_within_one_call_and_rechecks_next_call(personal_source, monkeypatch):
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperError
    from aq_next.data.analysis_akshare_worker import _AttemptRequests
    from aq_next.data.personal_research_policy import PERSONAL_TENCENT_DAILY

    case = personal_source
    for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"):
        _issue(case, purpose=purpose)
    proxy = _AttemptRequests(None, {
        "symbols": ("600000.SH",), "begin": "2026-11-01", "end": "2026-11-03",
        "upstream_policy": PERSONAL_TENCENT_DAILY, "timeout_seconds": 5,
    })
    request = proxy._identity(
        "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/newfqkline/get",
        {"param": "sh600000,day,2026-11-01,2026-11-03,640,"},
    )
    request.update(
        daily_source_request_id="controlled-personal-policy-scope",
        daily_instrument_ids=["CN.SH.600000"],
    )
    reads = []
    original_read = DataSourceSettings._read

    def counted_read(settings):
        reads.append(settings)
        return original_read(settings)

    monkeypatch.setattr(DataSourceSettings, "_read", counted_read)
    preflight = build_daily_source_preflight(case.market)
    assert preflight(request)["provider_id"] == "AKSHARE"
    assert len(reads) == 2  # Fresh scope entry and exit, regardless of nested policy descriptions.
    reads.clear()
    assert preflight(request)["provider_id"] == "AKSHARE"
    assert len(reads) == 2  # No saved source-policy cache survives the call.

    factory = case.market._provider_factories[0]
    factory._settings.save({
        "provider_id": "AKSHARE", "timeout": 7,
        "research_policy_mode": "PERSONAL_LOCAL_RESEARCH",
    })  # Same values still rotate the protected revision.
    with pytest.raises(ConfiguredDailyPaperError, match="CONFIGURED_DAILY_PAPER_SOURCE_REVISION_CHANGED"):
        preflight(request)


class _ClockBoundaryReached(Exception):
    """Stop at the controlled acquisition seam, before any SDK or publication."""


def _refresh_original_clock(clock):
    # Original NTP refresh/generation logic; the fixture controls only the
    # external offset/anchor sampling and leaves the monotonic clock intact.
    with clock._lock:
        clock._refresh(clock._monotonic())


@pytest.mark.parametrize("personal_source", ["PERSONAL_LOCAL_RESEARCH", "STRICT"], indirect=True)
def test_runtime_acquisition_clock_renewal_uses_original_personal_rights(personal_task_case, monkeypatch):
    import aq_next.data.paper_daily_acquisition as acquisition
    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
    from aq_next.paper_runtime_resources import WindowsNtpClock

    case = personal_task_case
    clock = case.resources.ledger_clock
    assert type(clock) is WindowsNtpClock
    personal = case.market._provider_factories[0].research_policy["mode"] == PERSONAL_LOCAL_RESEARCH
    if not personal:
        _controlled_catalog(monkeypatch, case.market)
    for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"):
        _issue(case, purpose=purpose)
    reads = []
    original_read = DataSourceSettings._read

    def counted_read(settings):
        reads.append(settings)
        return original_read(settings)

    monkeypatch.setattr(DataSourceSettings, "_read", counted_read)
    before = case.app._runtime._ledger.snapshot()
    reached = []

    def acquisition_boundary(owner, task, **kwargs):
        assert owner is case.market
        assert kwargs["daily_range"] == ("2026-11-01", "2026-11-03")
        generation = clock.calibration_generation
        _refresh_original_clock(clock)
        assert clock.calibration_generation == generation + 1
        reads.clear()
        kwargs["verify_source_clock"](clock.commit_reading())
        assert len(reads) == 2  # One fresh saved-policy scope at this current boundary.
        reached.append("renewed")
        raise _ClockBoundaryReached()

    monkeypatch.setattr(acquisition, "_acquire_daily_snapshot", acquisition_boundary)
    expected = _ClockBoundaryReached if personal else PaperMarketDataError
    with pytest.raises(expected, match=None if personal else "^PAPER_DAILY_ACQUISITION_CLOCK_INVALID$"):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-clock-renewal"),
            daily_range=("2026-11-01", "2026-11-03"),
            # A caller's returned policy cannot opt STRICT into renewal.
            assert_current=lambda: research_policy_metadata(PERSONAL_LOCAL_RESEARCH),
        )
    assert reached == (["renewed"] if personal else [])
    assert case.app._runtime._ledger.snapshot() == before


def test_personal_runtime_acquisition_clock_keeps_failure_fences(personal_task_case, monkeypatch):
    from datetime import timedelta
    import aq_next.data.paper_daily_acquisition as acquisition
    from aq_next.persistence.ledger import ClockReading

    case = personal_task_case
    clock = case.resources.ledger_clock
    rights = {purpose: _issue(case, purpose=purpose)
              for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION")}
    before = case.app._runtime._ledger.snapshot()
    before_acquisition = clock.commit_reading()

    def acquisition_boundary(owner, task, **kwargs):
        verify = kwargs["verify_source_clock"]
        _refresh_original_clock(clock)
        verify(clock.commit_reading())
        with monkeypatch.context() as changed:
            changed.setattr(clock, "_calibration_generation", clock.calibration_generation - 1)
            with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_ACQUISITION_CLOCK_INVALID$"):
                verify(clock.commit_reading())

        original_status = clock.status

        def refresh_during_status():
            _refresh_original_clock(clock)
            return original_status()

        with monkeypatch.context() as changed:
            changed.setattr(clock, "status", refresh_during_status)
            with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_ACQUISITION_CLOCK_INVALID$"):
                verify(clock.commit_reading())
        verify(clock.commit_reading())
        with monkeypatch.context() as changed:
            changed.setattr(clock, "status", lambda: {**original_status(), "trusted": False})
            with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_ACQUISITION_CLOCK_INVALID$"):
                verify(clock.commit_reading())

        old = ClockReading(before_acquisition.lower - timedelta(seconds=1),
                           before_acquisition.upper - timedelta(seconds=1), clock.provider_id)
        with pytest.raises(PaperMarketDataError, match="^PAPER_DAILY_ACQUISITION_CLOCK_INVALID$"):
            verify(old)
        case.market.revoke_qualification_source_rights(rights["MODEL_QUALIFICATION"])
        with pytest.raises(PaperMarketDataError, match="^PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT$"):
            verify(clock.commit_reading())
        raise _ClockBoundaryReached()

    monkeypatch.setattr(acquisition, "_acquire_daily_snapshot", acquisition_boundary)
    with pytest.raises(_ClockBoundaryReached):
        acquire_daily_snapshot_from_runtime(
            case.market, SimpleNamespace(task_key="controlled-clock-fences"),
            daily_range=("2026-11-01", "2026-11-03"),
        )
    assert case.app._runtime._ledger.snapshot() == before
