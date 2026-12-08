from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import json

import pytest

from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_EASTMONEY_UPSTREAM,
    AKSHARE_PROVIDER_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
    AKSHARE_TENCENT_UPSTREAM,
    AkshareAshareProvider,
)
from aq_next.data.configured_history import (
    CONFIGURED_HISTORY_PROVIDERS,
    ConfiguredHistoryError,
    configured_history_cache_path,
    configured_history_fetch,
)
from aq_next.data.configured_free_history import (
    FREE_MANUAL_HISTORY_PROVIDERS,
    _default_free_adapter_factory,
)
from aq_next.data.free_market_data import (
    EASTMONEY_SOURCE,
    EFINANCE_PROVIDER_ID,
    DailyQuote,
    EfinanceAshareProvider,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.baostock_free_market_data import BAOSTOCK_CONTRACT_ID, BAOSTOCK_PROVIDER_ID
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore

_FETCHED_AT = "2026-11-04T10:00:00+08:00"


@pytest.fixture
def protected_settings(tmp_path, monkeypatch):
    values = {}

    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-free-history-store")

    def read(store):
        return values.get(str(store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    lease = ProfileLease.acquire(tmp_path)
    try:
        yield DataSourceSettings(tmp_path, profile_lease=lease), lease
    finally:
        lease.close()


def _source(provider_id, **changes):
    if provider_id == "EFINANCE":
        values = {
            "provider_id": "EFINANCE",
            "adapter_provider_id": EFINANCE_PROVIDER_ID,
            "provider_contract_id": EFINANCE_PROVIDER_ID,
            "contract_id": EFINANCE_PROVIDER_ID,
            "upstream": EASTMONEY_SOURCE,
        }
    elif provider_id == "BAOSTOCK":
        values = {"provider_id": "BAOSTOCK", "adapter_provider_id": BAOSTOCK_PROVIDER_ID,
                  "provider_contract_id": BAOSTOCK_CONTRACT_ID, "contract_id": BAOSTOCK_CONTRACT_ID,
                  "upstream": "BAOSTOCK"}
    else:
        values = {
            "provider_id": "AKSHARE",
            "adapter_provider_id": AKSHARE_PROVIDER_ID,
            "provider_contract_id": AKSHARE_TENCENT_CONTRACT_ID,
            "contract_id": AKSHARE_TENCENT_CONTRACT_ID,
            "upstream": AKSHARE_TENCENT_UPSTREAM,
        }
    values.update({
        "interval": "1d",
        "adjust": "raw",
        "price_basis": "RAW",
        "volume_unit": "股",
        "amount_unit": "元",
        "currency": "CNY",
        "coverage": "UNKNOWN",
        "source_available_at": None,
        "publication_status": "UNKNOWN",
        "read_mode": "MANUAL_FREE",
    })
    values.update(changes)
    return values


def _row(provider_id, **changes):
    values = {
        "symbol": "600000",
        "date": "2025-09-22",
        "open": 10.0,
        "high": 11.0,
        "low": 9.0,
        "close": 10.5,
        "volume": 1234,
        "amount": 12345.67,
        "provider_id": provider_id,
        "fetched_at": "",
    }
    values.update(changes)
    return values


def _response(provider_id, rows=None, missing=None, **source_changes):
    return {
        "rows": [_row(provider_id)] if rows is None else list(rows),
        "missing": [] if missing is None else missing,
        "source": _source(provider_id, **source_changes),
    }


def _payload(provider_id="EFINANCE", **changes):
    value = {
        "provider_id": provider_id,
        "symbol": "600000.SH",
        "start": "2025-09-22",
        "end": "2025-09-24",
        "adjust": "raw",
    }
    value.update(changes)
    return value


def _quote(provider_id, *, exchange="SH", amount=Decimal("12345.67")):
    code = "600000" if exchange in {"SH", "SZ"} else "830001"
    if provider_id == "BAOSTOCK":
        return DailyQuote(
            f"CN.{exchange}.{code}", code, "fixture", date(2025, 9, 22),
            Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10.5"),
            1234, "RAW_BAOSTOCK_UNADJUSTED_3", source="BAOSTOCK",
            provider_id=BAOSTOCK_PROVIDER_ID, provider_contract_id=BAOSTOCK_CONTRACT_ID,
            upstream=json.dumps({"provider": BAOSTOCK_PROVIDER_ID, "tradestatus": "1",
                                 "preclose": "10", "adjustflag": "3"}), amount_cny=amount,
        )
    if provider_id == "EFINANCE":
        return DailyQuote(
            f"CN.{exchange}.{code}", code, "fixture", date(2025, 9, 22),
            Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10.5"),
            1234, "RAW_EFINANCE_FQT0",
            provider_id=EFINANCE_PROVIDER_ID,
            provider_contract_id=EFINANCE_PROVIDER_ID,
            upstream=EASTMONEY_SOURCE,
            amount_cny=amount,
        )
    if exchange == "BJ":
        contract, upstream, adjustment = (
            AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
            AKSHARE_EASTMONEY_UPSTREAM,
            "RAW_AKSHARE_EM",
        )
    else:
        contract, upstream, adjustment = (
            AKSHARE_TENCENT_CONTRACT_ID,
            AKSHARE_TENCENT_UPSTREAM,
            "RAW_AKSHARE_TX",
        )
    return DailyQuote(
        f"CN.{exchange}.{code}", code, "fixture", date(2025, 9, 22),
        Decimal("10"), Decimal("11"), Decimal("9"), Decimal("10.5"),
        1234, adjustment,
        provider_id=AKSHARE_PROVIDER_ID,
        provider_contract_id=contract,
        upstream=upstream,
        source=upstream,
        amount_cny=amount,
    )


def _install_daily(monkeypatch, provider_id, quote):
    cls = EfinanceAshareProvider if provider_id == "EFINANCE" else AkshareAshareProvider

    def fetch_daily(self, symbols, *, begin, end, adjusted=False):
        assert symbols == ("600000" if quote.symbol == "600000" else quote.symbol,)
        assert begin == "20250922" and end == "20250924"
        assert adjusted is False
        return (quote,)

    monkeypatch.setattr(cls, "fetch_daily", fetch_daily)


def test_manual_free_superset_does_not_change_runner_enum_or_cache_identity(protected_settings):
    settings, _lease = protected_settings
    assert CONFIGURED_HISTORY_PROVIDERS == ("TUSHARE", "IFIND", "HITHINK_FINANCE_API")
    assert set(FREE_MANUAL_HISTORY_PROVIDERS) == {"EFINANCE", "AKSHARE", "BAOSTOCK"}
    assert not set(FREE_MANUAL_HISTORY_PROVIDERS) & set(CONFIGURED_HISTORY_PROVIDERS)
    for provider_id in FREE_MANUAL_HISTORY_PROVIDERS:
        with pytest.raises(ConfiguredHistoryError, match="CONFIGURED_HISTORY_PROVIDER_INVALID"):
            configured_history_cache_path(settings.root, provider_id)


def test_free_bindings_are_readable_without_credentials(protected_settings):
    settings, _lease = protected_settings
    for provider_id in FREE_MANUAL_HISTORY_PROVIDERS:
        record = next(item for item in settings.list() if item["provider_id"] == provider_id)
        assert record["credential_configured"] == {}
        binding = settings.protected_history_binding(provider_id)
        assert binding["credentials"] == {}
        assert binding["config"]["auth_mode"] == "none"


def test_efinance_manual_route_uses_original_adapter_identity_and_units(
    protected_settings, monkeypatch,
):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})
    _install_daily(monkeypatch, "EFINANCE", _quote("EFINANCE"))
    captured = []

    def factory(provider_id, config, credentials):
        captured.append((provider_id, dict(config), dict(credentials)))
        return _default_free_adapter_factory(provider_id, config, credentials)

    result = configured_history_fetch(
        _payload(expected_source_revision=settings.revision("EFINANCE")["source_revision"]),
        profile_root=settings.root,
        profile_lease=lease,
        adapter_factory=factory,
        clock=lambda: datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc),
    )
    assert captured[0][0] == "EFINANCE" and captured[0][2] == {}
    assert result["provider_id"] == "EFINANCE"
    assert result["rows"][0]["provider_id"] == "EFINANCE"
    assert result["rows"][0]["amount"] == 12345.67
    assert result["source"]["adapter_provider_id"] == EFINANCE_PROVIDER_ID
    assert result["source"]["provider_contract_id"] == EFINANCE_PROVIDER_ID
    assert result["source"]["upstream"] == EASTMONEY_SOURCE
    assert result["source"]["volume_unit"] == "股"
    assert result["source"]["configured_timeout_seconds"] == 20.0
    assert result["source"]["effective_timeout_seconds"] == 10.0
    assert result["source"]["amount_unit"] == "元"
    assert result["source"]["publication_status"] == "UNKNOWN"
    assert result["source"]["source_available_at"] is None
    assert result["cache_status"] == "NOT_STORED"
    assert result["cache_written"] is False
    assert result["model_input_authorized"] is False
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False
    assert not (settings.root / "data" / "backtest" / "source-cache" / "EFINANCE").exists()


@pytest.mark.parametrize("exchange,contract,upstream", [
    ("SH", AKSHARE_TENCENT_CONTRACT_ID, AKSHARE_TENCENT_UPSTREAM),
    ("BJ", AKSHARE_EASTMONEY_DAILY_CONTRACT_ID, AKSHARE_EASTMONEY_UPSTREAM),
])
def test_akshare_manual_route_preserves_actual_daily_upstream_identity(
    protected_settings, monkeypatch, exchange, contract, upstream,
):
    settings, lease = protected_settings
    settings.save({"provider_id": "AKSHARE"})
    symbol = "600000.SH" if exchange == "SH" else "830001.BJ"
    quote = _quote("AKSHARE", exchange=exchange)
    _install_daily(monkeypatch, "AKSHARE", quote)
    result = configured_history_fetch(
        _payload("AKSHARE", symbol=symbol),
        profile_root=settings.root,
        profile_lease=lease,
        clock=lambda: datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc),
    )
    assert result["source"]["provider_contract_id"] == contract
    assert result["source"]["contract_id"] == contract
    assert result["source"]["upstream"] == upstream
    assert result["source"]["adapter_provider_id"] == AKSHARE_PROVIDER_ID
    assert result["source"]["configured_timeout_seconds"] == 20.0
    assert result["source"]["effective_timeout_seconds"] == 5.0


def test_missing_amount_stays_null_and_is_reported(protected_settings, monkeypatch):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})
    _install_daily(monkeypatch, "EFINANCE", _quote("EFINANCE", amount=None))
    result = configured_history_fetch(
        _payload(),
        profile_root=settings.root,
        profile_lease=lease,
        clock=lambda: datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc),
    )
    assert result["rows"][0]["amount"] is None
    assert result["missing"] == [{
        "provider_id": "EFINANCE",
        "date": "2025-09-22",
        "field": "amount",
        "code": "EFINANCE_AMOUNT_MISSING",
    }]


@pytest.mark.parametrize("provider_id", ["EFINANCE", "BAOSTOCK"])
def test_stale_free_revision_is_rejected_before_dispatch(protected_settings, provider_id):
    settings, lease = protected_settings
    settings.save({"provider_id": provider_id})

    def forbidden(*_args):
        pytest.fail("free adapter must not be constructed for a stale revision")

    with pytest.raises(ConfiguredHistoryError) as failure:
        configured_history_fetch(
            _payload(provider_id, expected_source_revision="dsr_" + "0" * 32),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=forbidden,
        )
    assert failure.value.code == provider_id + "_SOURCE_REVISION_CHANGED"


@pytest.mark.parametrize("provider_id", ["EFINANCE", "BAOSTOCK"])
def test_free_result_is_rejected_when_configuration_changes_midflight(protected_settings, provider_id):
    settings, lease = protected_settings
    settings.save({"provider_id": provider_id})
    expected = settings.revision(provider_id)["source_revision"]

    class Adapter:
        def fetch_daily(self, *_args, **_kwargs):
            settings.save({"provider_id": provider_id})
            return _response(provider_id)

    with pytest.raises(ConfiguredHistoryError) as failure:
        configured_history_fetch(
            _payload(provider_id, expected_source_revision=expected),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: Adapter(),
        )
    assert failure.value.code == provider_id + "_SOURCE_REVISION_CHANGED"
    assert not (settings.root / "data" / "backtest" / "source-cache" / provider_id).exists()


@pytest.mark.parametrize("amount", [Decimal("12345.67"), None])
def test_baostock_manual_route_preserves_units_and_rejects_unsupported_scope(
    protected_settings, monkeypatch, amount,
):
    from aq_next.data import analysis_baostock_worker

    settings, lease = protected_settings
    settings.save({"provider_id": "BAOSTOCK", "timeout": 12})
    calls = []

    def fetch(symbol, **kwargs):
        calls.append((symbol, kwargs))
        return (_quote("BAOSTOCK", amount=amount),)

    monkeypatch.setattr(analysis_baostock_worker, "fetch_baostock_daily_guarded", fetch)
    result = configured_history_fetch(
        _payload("BAOSTOCK", expected_source_revision=settings.revision("BAOSTOCK")["source_revision"]),
        profile_root=settings.root, profile_lease=lease,
    )
    assert calls == [("600000.SH", {"begin": "2025-09-22", "end": "2025-09-24", "timeout_seconds": 12.0})]
    assert result["rows"][0]["volume"] == 1234
    assert result["rows"][0]["amount"] == (12345.67 if amount is not None else None)
    assert result["source"]["upstream"] == "BAOSTOCK"
    assert result["source"]["provider_contract_id"] == BAOSTOCK_CONTRACT_ID
    assert result["source"]["source_available_at"] is None
    assert result["source"]["effective_timeout_seconds"] == 12.0
    assert bool(result["missing"]) is (amount is None)
    assert all(result[key] is False for key in (
        "paper_data_eligible", "model_input_authorized", "execution_authority", "cache_written",
    ))
    for changes, error in [({"symbol": "830001.BJ"}, "BAOSTOCK_EXCHANGE_UNSUPPORTED"),
                           ({"adjust": "qfq"}, "BAOSTOCK_ADJUST_UNSUPPORTED")]:
        with pytest.raises(ConfiguredHistoryError, match=error):
            configured_history_fetch(_payload("BAOSTOCK", **changes), profile_root=settings.root, profile_lease=lease)
    assert len(calls) == 1


def test_free_result_is_rejected_when_clock_changes_configuration_before_publish(
    protected_settings,
):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})
    expected = settings.revision("EFINANCE")["source_revision"]

    class Adapter:
        def fetch_daily(self, *_args, **_kwargs):
            return _response("EFINANCE")

    def rotate_then_clock():
        settings.save({"provider_id": "EFINANCE"})
        return datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc)

    with pytest.raises(ConfiguredHistoryError) as failure:
        configured_history_fetch(
            _payload(expected_source_revision=expected),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: Adapter(),
            clock=rotate_then_clock,
        )
    assert failure.value.code == "EFINANCE_SOURCE_REVISION_CHANGED"


def test_free_result_is_rejected_when_lease_lifecycle_ends_midflight(protected_settings):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})

    class Adapter:
        def fetch_daily(self, *_args, **_kwargs):
            lease.close()
            return _response("EFINANCE")

    with pytest.raises(ConfiguredHistoryError) as failure:
        configured_history_fetch(
            _payload(),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: Adapter(),
        )
    assert failure.value.code == "PROFILE_LEASE_NOT_OWNER"


def test_free_errors_are_bounded_and_do_not_leak_adapter_text(protected_settings):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})

    class CodeError(RuntimeError):
        code = "FREE_DATA_EMPTY"

    class Adapter:
        def fetch_daily(self, *_args, **_kwargs):
            raise CodeError("private-upstream-body-do-not-display")

    with pytest.raises(ConfiguredHistoryError) as failure:
        configured_history_fetch(
            _payload(),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: Adapter(),
        )
    assert failure.value.code == "FREE_DATA_EMPTY"
    assert "private-upstream-body-do-not-display" not in str(failure.value)

    class GenericAdapter:
        def fetch_daily(self, *_args, **_kwargs):
            raise RuntimeError("secret-environment-detail")

    with pytest.raises(ConfiguredHistoryError) as generic:
        configured_history_fetch(
            _payload(),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: GenericAdapter(),
        )
    assert generic.value.code == "EFINANCE_REQUEST_FAILED"
    assert "secret-environment-detail" not in str(generic.value)


def test_free_empty_rows_and_bounds_are_rejected(protected_settings):
    settings, lease = protected_settings
    settings.save({"provider_id": "EFINANCE"})

    class EmptyAdapter:
        def fetch_daily(self, *_args, **_kwargs):
            return _response("EFINANCE", rows=[], missing=[])

    with pytest.raises(ConfiguredHistoryError) as empty:
        configured_history_fetch(
            _payload(),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: EmptyAdapter(),
        )
    assert empty.value.code == "EFINANCE_DATA_EMPTY"

    with pytest.raises(ConfiguredHistoryError) as range_failure:
        configured_history_fetch(
            _payload(start="2025-01-01", end="2026-01-02"),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: pytest.fail("out-of-range must fail before dispatch"),
        )
    assert range_failure.value.code == "CONFIGURED_HISTORY_DATE_RANGE_INVALID"

    with pytest.raises(ConfiguredHistoryError) as symbol_failure:
        configured_history_fetch(
            _payload(symbol="600000.XX"),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: pytest.fail("invalid symbol must fail before dispatch"),
        )
    assert symbol_failure.value.code == "CONFIGURED_HISTORY_SYMBOL_INVALID"

    too_many = [_row("EFINANCE", date=f"2025-09-{(index % 28) + 1:02d}") for index in range(1001)]

    class RowLimitAdapter:
        def fetch_daily(self, *_args, **_kwargs):
            return _response("EFINANCE", rows=too_many)

    with pytest.raises(ConfiguredHistoryError) as row_failure:
        configured_history_fetch(
            _payload(),
            profile_root=settings.root,
            profile_lease=lease,
            adapter_factory=lambda *_args: RowLimitAdapter(),
        )
    assert row_failure.value.code == "EFINANCE_ROW_LIMIT_EXCEEDED"


def test_original_protected_provider_route_is_unchanged(protected_settings, monkeypatch):
    settings, lease = protected_settings
    settings.save({"provider_id": "TUSHARE", "credentials": {"token": "controlled-token"}})
    called = []

    class Adapter:
        def fetch_daily(self, symbol, start, end, *, adjust="raw"):
            called.append((symbol, start, end, adjust))
            return {
                "rows": [_row("TUSHARE", amount=12345.67, fetched_at=_FETCHED_AT)],
                "source": {"provider_id": "TUSHARE", "upstream": "TUSHARE_PRO",
                           "provider_contract_id": "tushare_daily_history",
                           "api_name": "daily"},
                "missing": [],
            }

    result = configured_history_fetch(
        _payload("TUSHARE"),
        profile_root=settings.root,
        profile_lease=lease,
        adapter_factory=lambda *_args: Adapter(),
        clock=lambda: datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc),
    )
    assert called == [("600000.SH", "2025-09-22", "2025-09-24", "raw")]
    assert result["provider_id"] == "TUSHARE"
    assert result["cache_status"] == "STORED"
    assert isinstance(result["source_receipts"], list)
