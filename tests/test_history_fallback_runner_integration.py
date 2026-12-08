"""Offline changed-path checks: saved order reaches the original replay seam."""
from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from aq_next.backtest_runner import BacktestRunner, BacktestRunInternalError, render_markdown_report
from aq_next.data.backtest_history_providers import BacktestHistoryProvider
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.trading_calendar import build_calendar, GRADE_SYNTHETIC_TEST
from aq_next.providers.secret_store import ProtectedSecretStore


@pytest.fixture
def saved_settings(tmp_path, monkeypatch, isolated_profile_lease_factory):
    records = {}
    def save(store, value):
        records[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-encrypted-placeholder")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: records[str(store.path)])
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    lease = isolated_profile_lease_factory(tmp_path)
    return DataSourceSettings(tmp_path, profile_lease=lease), lease


@pytest.mark.parametrize("primary_failed", [False, True])
def test_saved_fallback_reaches_worker_cache_and_original_replay_seam(saved_settings, monkeypatch, primary_failed):
    settings, lease = saved_settings
    settings.save({"provider_id": "EFINANCE", "history_fallback_sources": ["AKSHARE", "TUSHARE"]})
    dates = tuple((date(2026, 8, 10) + timedelta(days=i)).isoformat() for i in range(47)
                  if (date(2026, 8, 10) + timedelta(days=i)).weekday() < 5)
    calendar = build_calendar(days=dates, market="CN-SH-SZ", calendar_id="changed-path@1",
        source="CONTROLLED_SYNTHETIC", source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00")
    calls = []
    def rows(source, begin, end, adjust):
        calls.append((source, "600000", adjust))
        if primary_failed and source == "EFINANCE":
            raise RuntimeError("controlled unavailable upstream")
        chosen = [d for index, d in enumerate(dates) if begin <= d.replace("-", "") <= end
                  and (source != "EFINANCE" or index % 2 == 0)]
        return [{"date": d, "open": 10, "high": 11, "low": 9, "close": 10,
                 "volume": 1000, "amount": 10000} for d in chosen]
    def eastmoney(_quote_id, **kwargs):
        raw = rows("EFINANCE", kwargs["beg"], kwargs["end"], "qfq" if kwargs["fqt"] else "raw")
        return [{"日期": r["date"], "开盘": r["open"], "最高": r["high"], "最低": r["low"],
                 "收盘": r["close"], "成交量": 10, "成交额": r["amount"], "股票代码": "600000"}
                for r in raw]
    def tencent(**kwargs):
        import pandas as pd
        return pd.DataFrame(rows("AKSHARE", kwargs["start_date"], kwargs["end_date"], kwargs["adjust"] or "raw"))
    monkeypatch.setattr("aq_next.data.backtest_history_providers._default_efinance_transport",
        lambda: SimpleNamespace(stock=SimpleNamespace(get_quote_history=eastmoney)))
    monkeypatch.setattr("aq_next.data.backtest_history_providers._default_akshare_transport", lambda: tencent)
    captured = {}
    def assemble(**kwargs):
        provider = kwargs["provider_factory"]()
        assert provider._cache._provider_id is None
        for adjusted in (False, True):
            rows = provider.fetch_daily(kwargs["symbols"], begin="2026-08-10", end="2026-09-25", adjusted=adjusted)
            assert rows and all(row.trade_date < date(2026, 9, 21) for row in rows)
        raw = provider._cache.read_daily_bars("600000", "2026-08-10", "2026-09-25", "raw")
        assert {row["provider_id"] for row in raw} == ({"AKSHARE"} if primary_failed else {"EFINANCE", "AKSHARE"})
        benchmark = BacktestRunner._market_benchmark({
            "market": SimpleNamespace(provider=provider),
            "spec": SimpleNamespace(data_binding_id="EFINANCE"),
            "history_source_chain": kwargs["entry"]["history_source_chain"],
        }, kwargs["days"])
        assert benchmark["status"] == "AVAILABLE"
        captured.update(kwargs["entry"])
        raise BacktestRunInternalError("controlled stop after original replay seam")
    runner = BacktestRunner(data_root=lease.profile_root, profile_lease=lease,
        today_provider=lambda: date(2026, 10, 1), calendar_factory=lambda: calendar,
        assembly_builder=assemble)
    submitted = runner.submit(symbols=["600000.SH"], start_date="2026-09-21", end_date="2026-09-25",
        initial_cash="10000.00", clock_speed=7200, data_binding_id="EFINANCE")
    runner.run(submitted["backtest_id"])
    assert captured, "worker failed before the replay consumer seam"
    assert calls == [(source, "600000", adjustment) for adjustment in ("raw", "qfq")
                     for source in ("EFINANCE", "AKSHARE")]
    assert not captured["data_gap"]
    body = BacktestRunner.build_report_body(captured)
    assert len(body["history_source_chain"]) == 2
    for resolution in body["history_source_chain"]:
        assert resolution["source_chain"]["blocked_sources"] == [{"provider_id": "TUSHARE", "code": "TUSHARE_CREDENTIALS_MISSING"}]
    assert "AKSHARE:SUCCESS" in render_markdown_report(body)
    if not primary_failed:
        # A fresh run can still replay persisted provider partitions while
        # both upstreams are unavailable, without concealing the outage.
        def offline(*args, **kwargs):
            raise RuntimeError("controlled offline second run")
        monkeypatch.setattr("aq_next.data.backtest_history_providers._default_efinance_transport",
            lambda: SimpleNamespace(stock=SimpleNamespace(get_quote_history=offline)))
        monkeypatch.setattr("aq_next.data.backtest_history_providers._default_akshare_transport", lambda: offline)
        captured.clear()
        second = runner.submit(symbols=["600000.SH"], start_date="2026-09-21", end_date="2026-09-25",
            initial_cash="10001.00", clock_speed=7200, data_binding_id="EFINANCE")
        runner.run(second["backtest_id"])
        assert captured and not captured["data_gap"]
        for resolution in captured["history_source_chain"]:
            attempts = resolution["source_chain"]["attempts"]
            assert all(item["outcome"] == "CACHE_FALLBACK" and item["error_code"] for item in attempts)


def test_cninfo_saved_selection_keeps_missing_rights_and_bj_explicit(saved_settings):
    from aq_next.data.cninfo_disclosure_adapter import create_configured_cninfo_disclosure_registry
    from aq_next.data.snapshots import SnapshotStore
    settings, lease = saved_settings
    snapshots = SnapshotStore(lease.profile_root / "imports", profile_lease=lease)
    registry, status = create_configured_cninfo_disclosure_registry(settings=settings,
        profile_lease=lease, snapshot_store=snapshots)
    assert status["state"] == "NOT_READY" and "CNINFO_SOURCE_DISABLED" in status["blockers"]
    settings.save({"provider_id": "CNINFO", "disclosure_enabled": True,
        "disclosure_registration_id": "approved-host-binding"})
    registry, status = create_configured_cninfo_disclosure_registry(settings=settings,
        profile_lease=lease, snapshot_store=snapshots)
    assert status["state"] == "NOT_READY"
    assert "CNINFO_PRODUCTION_REGISTRATION_NOT_CONFIGURED" in status["blockers"]
    value = registry.resolve_coverage_result("CN.BJ.920001", "2026-10-23T09:00:00+08:00",
        source_clock=lambda: pytest.fail("missing source must not use clock or network"))
    assert value.status == "SOURCE_NOT_CONFIGURED" and value.coverage is None
    assert value.instrument_id == "CN.BJ.920001"
    assert settings.test("CNINFO")["status"] == "NOT_READY"
    with pytest.raises(ValueError, match="DISCLOSURE_CONFIGURATION_INVALID"):
        settings.save({"provider_id": "CNINFO", "disclosure_enabled": "yes"})
    with pytest.raises(ValueError, match="DATA_SOURCE_REQUEST_INVALID"):
        settings.save({"provider_id": "EFINANCE", "disclosure_enabled": True})
    from aq_next.data.cninfo_disclosure_adapter import CNInfoDisclosureRegistration, CNInfoDisclosureAdapter
    from aq_next.data.equity_disclosures import DisclosureCoverageRequest, DisclosureCoverageError
    def no_fetch(*args, **kwargs):
        pytest.fail("configuration and unsupported scope must not fetch sources")
    snapshots.import_dir.mkdir(parents=True, exist_ok=True)
    registry, readiness = create_configured_cninfo_disclosure_registry(
        settings=settings, profile_lease=lease, snapshot_store=snapshots,
        registrations={"approved-host-binding": CNInfoDisclosureRegistration(
            provider_contract_id="controlled-cninfo", transport=SimpleNamespace(fetch_pages=no_fetch),
            resolve_request=lambda *args: None, extract_text=lambda value: "",
            extractor_contract_id="controlled-extractor", verify_trusted_clock=lambda value: False,
            preflight_data_usage=lambda request: {}, data_usage_capability_factory=no_fetch,
        )})
    assert readiness["state"] == "NOT_READY"
    assert "PAPER_CONFIG6_NEWS_SOURCE_RIGHTS_NOT_READY" in readiness["blockers"]
    assert registry.provider_contract_ids == ()
    request = DisclosureCoverageRequest(instrument_id="CN.BJ.920001", issuer_ref="controlled:920001",
        knowledge_cutoff="2026-10-23T09:00:00+08:00", scope_ref="controlled:scope",
        start_at="2026-10-01T00:00:00+08:00", end_at="2026-10-23T09:00:00+08:00", document_types=("NOTICE",))
    with pytest.raises(DisclosureCoverageError, match="CNINFO_SCOPE_UNSUPPORTED"):
        CNInfoDisclosureAdapter(SimpleNamespace(fetch_pages=no_fetch)).fetch_disclosures(request)


def test_beijing_history_identity_reaches_source_receipt_and_replay(saved_settings):
    from aq_next.backtest_runner import normalize_symbols, ReplayCacheMarketProvider
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.backtest_history_providers import BacktestHistoryProviderError
    from aq_next.data.configured_history import _canonical_symbol
    from datetime import datetime
    _settings, lease = saved_settings
    assert normalize_symbols(["920001"]) == ("920001.BJ",)
    assert _canonical_symbol("920001") == ("920001.BJ", "920001")
    calls = []
    def fetch(quote_id, **kwargs):
        calls.append(quote_id)
        return [{"日期": "2026-09-21", "开盘": "10", "最高": "11", "最低": "9",
                 "收盘": "10", "成交量": "10", "成交额": "10000", "股票代码": "920001"}]
    cache = BacktestHistoryCache(lease.profile_root / "bj.sqlite3", profile_lease=lease)
    try:
        cache.initialize_storage()
        source = BacktestHistoryProvider(cache, source="EFINANCE",
            transport=SimpleNamespace(stock=SimpleNamespace(get_quote_history=fetch)))
        result = source.fetch_daily("920001", "2026-09-21", "2026-09-21", "raw")
        assert result["rows"][0]["volume"] == 1000
        assert calls == ["0.920001"]
        assert cache.read_historical_source_receipts()[0]["receipt"]["instrument_id"] == "CN.BJ.920001"
        replay = ReplayCacheMarketProvider(cache, ("920001.BJ",),
            lambda: datetime.fromisoformat("2026-09-22T09:30:00+08:00"))
        row = replay.fetch_daily(("920001.BJ",), begin="2026-09-21", end="2026-09-21")[0]
        assert row.instrument_id == "CN.BJ.920001"
        with pytest.raises(BacktestHistoryProviderError, match="AKSHARE_BSE_HISTORY_UNSUPPORTED"):
            BacktestHistoryProvider(cache, source="AKSHARE",
                transport=lambda **kwargs: pytest.fail("must not query Shenzhen for Beijing")).fetch_daily(
                    "920001", "2026-09-21", "2026-09-21", "raw")
    finally:
        cache.close()


def test_tushare_only_backup_preserves_point_in_time_adjustment(saved_settings, monkeypatch):
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    from aq_next.data.configured_history import configured_history_cache_path
    from decimal import Decimal
    settings, lease = saved_settings
    settings.save({"provider_id": "EFINANCE", "history_fallback_sources": ["TUSHARE"]})
    settings.save({"provider_id": "TUSHARE", "credentials": {"token": "controlled-fixture"}})
    dates = ("2026-09-18", "2026-09-21", "2026-09-22", "2026-09-23", "2026-09-24", "2026-09-25")
    calendar = build_calendar(days=dates, market="CN-SH-SZ", calendar_id="controlled-ts@1",
        source="CONTROLLED_SYNTHETIC", source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00")
    saved = BacktestHistoryCache(configured_history_cache_path(lease.profile_root, "TUSHARE"),
        profile_lease=lease, provider_id="TUSHARE")
    fetched = "2026-10-01T00:00:00+08:00"
    try:
        saved.initialize_storage()
        saved.write_daily_bars("600000", "raw", [
            {"date": day, "open": 20, "high": 21, "low": 19, "close": 20,
             "volume": 1000, "amount": 20000, "provider_id": "TUSHARE", "fetched_at": fetched}
            for day in dates])
        saved.write_adjustment_factors("600000", [
            {"date": day, "adj_factor": str(1 if day == dates[0] else 2),
             "provider_id": "TUSHARE", "fetched_at": fetched,
             "upstream": "TUSHARE_PRO", "api_name": "adj_factor",
             "contract_id": "tushare_adj_factor", "provider_contract_id": "tushare_adj_factor",
             "retrieved_at": fetched} for day in dates])
    finally:
        saved.close()
    def failed(*args, **kwargs):
        raise RuntimeError("controlled upstream failure")
    monkeypatch.setattr("aq_next.data.backtest_history_providers._default_efinance_transport",
        lambda: SimpleNamespace(stock=SimpleNamespace(get_quote_history=failed)))
    captured = {}
    def assemble(**kwargs):
        provider = kwargs["provider_factory"]()
        raw = provider.fetch_daily(kwargs["symbols"], begin=dates[0], end=dates[-1])
        adjusted = provider.fetch_daily(kwargs["symbols"], begin=dates[0], end=dates[-1], adjusted=True)
        assert [row.close for row in raw] == [Decimal(20)]
        assert [row.close for row in adjusted] == [Decimal(10)]
        assert not kwargs["entry"]["data_gap"]
        assert kwargs["entry"]["history_source_chain"][-1]["research_adjustment"]["dates"] == list(dates)
        captured.update(kwargs["entry"])
        raise BacktestRunInternalError("controlled stop after replay factor consumption")
    runner = BacktestRunner(data_root=lease.profile_root, profile_lease=lease,
        today_provider=lambda: date(2026, 10, 1), calendar_factory=lambda: calendar,
        assembly_builder=assemble)
    submitted = runner.submit(symbols=["600000.SH"], start_date=dates[1], end_date=dates[-1],
        initial_cash="10000.00", clock_speed=7200, data_binding_id="EFINANCE")
    runner.run(submitted["backtest_id"])
    assert captured


def test_missing_security_does_not_discard_other_security_history(saved_settings, monkeypatch):
    from aq_next.data.backtest_history_cache import BacktestHistoryCache
    settings, lease = saved_settings
    settings.save({"provider_id": "EFINANCE", "history_fallback_sources": ["AKSHARE"]})
    def unavailable(*args, **kwargs):
        raise RuntimeError("controlled unavailable scope")
    def eastmoney(quote_id, **kwargs):
        if quote_id == "0.000001":
            unavailable()
        return [{"日期": "2026-09-21", "开盘": 10, "最高": 11, "最低": 9,
                 "收盘": 10, "成交量": 10, "成交额": 10000, "股票代码": "600000"}]
    monkeypatch.setattr("aq_next.data.backtest_history_providers._default_efinance_transport",
        lambda: SimpleNamespace(stock=SimpleNamespace(get_quote_history=eastmoney)))
    monkeypatch.setattr("aq_next.data.backtest_history_providers._default_akshare_transport", lambda: unavailable)
    runner = BacktestRunner(data_root=lease.profile_root, profile_lease=lease)
    cache = BacktestHistoryCache(lease.profile_root / "controlled-run" / "history-cache.sqlite3", profile_lease=lease)
    recorded = {}
    try:
        cache.initialize_storage()
        gaps = runner._fetch_history_source_chain(profile=lease.profile_root / "controlled-run", lease=lease,
            cache=cache, settings=settings, provider_id="EFINANCE", symbols=("000001.SZ", "600000.SH"),
            begin="2026-09-21", end="2026-09-21", expected_dates=("2026-09-21",), note=lambda **changes: recorded.update(changes))
        assert {gap["symbol"] for gap in gaps} == {"000001"}
        assert {gap["adjust"] for gap in gaps} == {"raw", "qfq"}
        assert len(recorded["history_source_chain"]) == 4
        assert not cache.read_daily_bars("000001", "2026-09-21", "2026-09-21", "raw")
        assert cache.read_daily_bars("600000", "2026-09-21", "2026-09-21", "raw")[0]["close"] == 10
    finally:
        cache.close()
