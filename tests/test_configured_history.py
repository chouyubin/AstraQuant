from __future__ import annotations

from datetime import date
import json
from decimal import Decimal

import pytest

from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryProvider,
    BacktestHistoryProviderError,
)
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    _default_adapter_factory,
    configured_history_cache_path,
    configured_history_fetch,
    fetch_configured_history_rows,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore
from aq_next.workbench import Workbench


_FETCHED_AT = "2026-10-19T10:00:00+08:00"
_SECRET = "fixture-only-history-secret"


@pytest.fixture
def protected_settings(tmp_path, monkeypatch):
    values = {}

    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-test-protected-store")

    def read(store):
        return values.get(str(store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    for key in ("TUSHARE_TOKEN", "IFIND_ACCESS_TOKEN"):
        monkeypatch.delenv(key, raising=False)
    lease = ProfileLease.acquire(tmp_path)
    try:
        yield DataSourceSettings(tmp_path, profile_lease=lease), lease
    finally:
        lease.close()


def _row(provider_id, **changes):
    value = {
        "date": "2026-10-19",
        "open": "10.0",
        "high": "10.5",
        "low": "9.8",
        "close": "10.2",
        "volume": "1200",
        "amount": "12120",
        "provider_id": provider_id,
        "fetched_at": _FETCHED_AT,
    }
    value.update(changes)
    return value


def _factory(rows_by_provider, *, failure=None, captured=None):
    def factory(provider_id, config, credentials):
        if captured is not None:
            captured.append((provider_id, dict(config), dict(credentials)))

        class Adapter:
            def fetch_daily(self, symbol, start, end, *, adjust="raw"):
                assert symbol == "600000.SH"
                assert adjust == "raw"
                if failure is not None:
                    raise failure
                return {
                    "rows": [dict(row) for row in rows_by_provider[provider_id]],
                    "source": {"provider_id": provider_id, "private_note": _SECRET},
                    "missing": [],
                }

        return Adapter()

    return factory


def _save_credentials(settings, provider_id):
    if provider_id == "TUSHARE":
        settings.save({
            "provider_id": provider_id,
            "credentials": {"token": _SECRET},
        })
    else:
        settings.save({
            "provider_id": provider_id,
            "credentials": {"access_token": _SECRET},
        })


def test_deferred_factory_resolves_owner_adapters_without_network(protected_settings):
    settings, _lease = protected_settings
    for provider_id in ("TUSHARE", "IFIND"):
        _save_credentials(settings, provider_id)
        binding = settings.protected_history_binding(provider_id)
        adapter = _default_adapter_factory(
            provider_id, binding["config"], binding["credentials"],
        )
        assert type(adapter).__name__ in {
            "TushareHistoryAdapter", "IfindHistoryAdapter",
        }


def test_workbench_fetch_action_uses_configured_history_route(
    protected_settings, monkeypatch,
):
    settings, lease = protected_settings
    _save_credentials(settings, "TUSHARE")
    import aq_next.data.configured_history as configured_history

    monkeypatch.setattr(
        configured_history,
        "_default_adapter_factory",
        _factory({"TUSHARE": [_row("TUSHARE")]}),
    )
    workbench = Workbench.__new__(Workbench)
    workbench.root = settings.root
    workbench._profile_lease = lease
    workbench._close_admission = None
    result = workbench.execute(
        "configured_history_fetch",
        {
            "provider_id": "TUSHARE",
            "symbol": "600000.SH",
            "start": "2026-10-19",
            "end": "2026-10-19",
            "adjust": "raw",
        },
    )
    assert result["rows"][0]["provider_id"] == "TUSHARE"
    assert result["cache_status"] == "STORED"


def test_configured_fetch_is_protected_and_usable_by_original_backtest_cache(
    protected_settings,
):
    provider_id = "TUSHARE"
    settings, lease = protected_settings
    _save_credentials(settings, provider_id)
    captured = []
    decimal_row = _row(
        provider_id,
        open=Decimal("10.0"),
        high=Decimal("10.5"),
        low=Decimal("9.8"),
        close=Decimal("10.2"),
        volume=Decimal("1200"),
        amount=Decimal("12120"),
    )
    result = configured_history_fetch(
        {
            "provider_id": provider_id,
            "symbol": "600000.SH",
            "start": "2026-10-19",
            "end": "2026-10-19",
            "adjust": "raw",
        },
        profile_root=settings.root,
        profile_lease=lease,
        adapter_factory=_factory({provider_id: [decimal_row]}, captured=captured),
        clock=lambda: _FETCHED_AT,
    )

    assert result["rows"][0]["provider_id"] == provider_id
    assert type(result["rows"][0]["close"]) is float
    assert result["rows"][0]["symbol"] == "600000"
    assert result["source"]["provider_id"] == provider_id
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False
    assert _SECRET not in json.dumps(result)
    assert captured[0][2] in ({"token": _SECRET}, {"access_token": _SECRET})
    assert "credentials" not in result

    source_cache = BacktestHistoryCache(
        configured_history_cache_path(settings.root, provider_id),
        profile_lease=lease,
        provider_id=provider_id,
    )
    run_cache = BacktestHistoryCache(
        settings.root / "data" / "backtest" / "controlled-run" / "history-cache.sqlite3",
        profile_lease=lease,
        provider_id=provider_id,
    )
    try:
        source_rows = source_cache.read_daily_bars(
            "600000", "2026-10-19", "2026-10-19", "raw",
        )
        assert len(source_rows) == 1
        assert source_rows[0]["provider_id"] == provider_id
        run_cache.initialize_storage()
        run_cache.write_daily_bars("600000", "raw", source_rows)
        runner_provider = BacktestHistoryProvider(
            run_cache,
            source=provider_id,
            configured_settings=settings,
            configured_adapter_factory=lambda *_args: pytest.fail(
                "a cached successful fetch must be available to the original backtest provider"
            ),
        )
        replayable = runner_provider.fetch_daily(
            "600000", "2026-10-19", "2026-10-19", "raw",
            expected_dates=("2026-10-19",),
        )
        assert replayable["rows"][0]["provider_id"] == provider_id
        assert replayable["source"] == "CACHE_ONLY"
    finally:
        run_cache.close()
        source_cache.close()


def test_provider_caches_are_isolated_by_source(protected_settings):
    settings, lease = protected_settings
    _save_credentials(settings, "TUSHARE")
    configured_history_fetch(
        {
            "provider_id": "TUSHARE",
            "symbol": "600000.SH",
            "start": "2026-10-19",
            "end": "2026-10-19",
            "adjust": "raw",
        },
        profile_root=settings.root,
        profile_lease=lease,
        adapter_factory=_factory({"TUSHARE": [_row("TUSHARE")]}),
        clock=lambda: _FETCHED_AT,
    )
    tushare = BacktestHistoryCache(
        configured_history_cache_path(settings.root, "TUSHARE"),
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    try:
        assert configured_history_cache_path(settings.root, "TUSHARE") != configured_history_cache_path(settings.root, "IFIND")
        assert tushare.read_daily_bars("600000", "2026-10-19", "2026-10-19", "raw")[0]["provider_id"] == "TUSHARE"
        assert not configured_history_cache_path(settings.root, "IFIND").exists()
    finally:
        tushare.close()


def test_ifind_preserves_unverified_volume_and_amount_without_caching(protected_settings):
    settings, lease = protected_settings
    _save_credentials(settings, "IFIND")

    class PartialIfindAdapter:
        def fetch_daily(self, symbol, start, end, *, adjust="raw"):
            return {
                "rows": [_row("IFIND", volume=None, amount=None)],
                "source": {"provider_id": "IFIND", "status": "AVAILABLE"},
                "missing": [
                    {"provider_id": "IFIND", "code": "IFIND_DAILY_VOLUME_INDICATOR_AND_UNIT_UNDOCUMENTED", "field": "volume"},
                    {"provider_id": "IFIND", "code": "IFIND_DAILY_AMOUNT_INDICATOR_AND_UNIT_UNDOCUMENTED", "field": "amount"},
                ],
            }

    result = configured_history_fetch(
        {
            "provider_id": "IFIND",
            "symbol": "600000.SH",
            "start": "2026-10-19",
            "end": "2026-10-19",
            "adjust": "raw",
        },
        profile_root=settings.root,
        profile_lease=lease,
        adapter_factory=lambda *_args: PartialIfindAdapter(),
        clock=lambda: _FETCHED_AT,
    )
    assert result["rows"][0]["volume"] is None
    assert result["rows"][0]["amount"] is None
    assert {item["field"] for item in result["missing"]} == {"volume", "amount"}
    assert result["cache_status"] == "NOT_STORED"
    assert result["cache_reason_code"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
    assert not configured_history_cache_path(settings.root, "IFIND").exists()

    run_cache = BacktestHistoryCache(
        settings.root / "data" / "backtest" / "ifind-run" / "history-cache.sqlite3",
        profile_lease=lease,
        provider_id="IFIND",
    )
    try:
        run_cache.initialize_storage()
        runner_provider = BacktestHistoryProvider(
            run_cache,
            source="IFIND",
            configured_settings=settings,
            configured_adapter_factory=lambda *_args: pytest.fail(
                "IFIND backtest preflight must not call the configured adapter"
            ),
        )
        refused = runner_provider.fetch_daily(
            "600000", "2026-10-19", "2026-10-19", "raw",
            expected_dates=("2026-10-19",),
        )
        assert refused["rows"] == []
        assert refused["covered"] is False
        assert refused["cache_empty"] is True
        assert refused["provider_error"] == "IFIND_VOLUME_AMOUNT_UNVERIFIED"
        assert refused["write"] is None
        assert refused["gaps"] == [
            {"symbol": "600000", "date": "2026-10-19", "reason": "UNCOVERED"},
        ]
        assert run_cache.read_daily_bars(
            "600000", "2026-10-19", "2026-10-19", "raw",
        ) == ()
    finally:
        run_cache.close()


def test_raw_only_adjustment_and_range_contract_fail_closed(protected_settings):
    settings, lease = protected_settings
    _save_credentials(settings, "TUSHARE")
    with pytest.raises(ConfiguredHistoryError) as unsupported:
        fetch_configured_history_rows(
            provider_id="TUSHARE",
            symbol="600000.SH",
            start="2026-10-19",
            end="2026-10-19",
            adjust="qfq",
            settings=settings,
            adapter_factory=lambda *_args: pytest.fail("unsupported adjustment must fail before I/O"),
        )
    assert unsupported.value.code == "TUSHARE_ADJUST_UNSUPPORTED"
    cache = BacktestHistoryCache(
        settings.root / "data" / "backtest" / "adjustment-run" / "history-cache.sqlite3",
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    runner_source = BacktestHistoryProvider(cache, source="TUSHARE")
    with pytest.raises(BacktestHistoryProviderError) as consumer_unsupported:
        runner_source.fetch_daily(
            "600000", "2026-10-19", "2026-10-19", "qfq",
        )
    assert consumer_unsupported.value.code == "TUSHARE_ADJUST_UNSUPPORTED"

    from aq_next.backtest_runner import BacktestRunner

    runner = BacktestRunner(
        data_root=settings.root,
        profile_lease=lease,
        today_provider=lambda: date(2026, 10, 20),
    )
    selected = runner.validate_request(
        symbols=("600000.SH",),
        start_date="2026-10-12",
        end_date="2026-10-19",
        initial_cash="100000",
        clock_speed=1,
        data_binding_id="TUSHARE",
    )
    assert selected["data_binding_id"] == "TUSHARE"
    with pytest.raises(ConfiguredHistoryError) as too_long:
        configured_history_fetch(
            {
                "provider_id": "TUSHARE",
                "symbol": "600000.SH",
                "start": "2025-10-18",
                "end": "2026-10-19",
                "adjust": "raw",
            },
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: pytest.fail("out-of-bound request must fail before I/O"),
        )
    assert too_long.value.code == "CONFIGURED_HISTORY_DATE_RANGE_INVALID"


def test_adapter_failure_does_not_expose_secret_text(protected_settings):
    settings, _lease = protected_settings
    _save_credentials(settings, "IFIND")
    with pytest.raises(ConfiguredHistoryError) as failure:
        fetch_configured_history_rows(
            provider_id="IFIND",
            symbol="600000.SH",
            start="2026-10-19",
            end="2026-10-19",
            adjust="raw",
            settings=settings,
            adapter_factory=_factory(
                {"IFIND": [_row("IFIND")]},
                failure=RuntimeError("body contained " + _SECRET),
            ),
        )
    assert failure.value.code == "IFIND_REQUEST_FAILED"
    assert _SECRET not in str(failure.value)
