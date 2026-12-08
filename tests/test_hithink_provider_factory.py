import json
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.hithink_contract import PROVIDER_ID
from aq_next.data.hithink_provider_factory import create_hithink_daily_provider
from aq_next.data.hithink_transport import HttpResponse
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease


_TEST_KEY = "fixture-only-protected-key"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_TRADE_DATE_MS = int(datetime(2026, 10, 12, 0, 0, tzinfo=_SHANGHAI).timestamp() * 1000)
_SERIES_TIME_MS = int(datetime(2026, 10, 12, 15, 0, tzinfo=_SHANGHAI).timestamp() * 1000)


@pytest.fixture
def protected_settings(tmp_path, monkeypatch):
    monkeypatch.delenv("HITHINK_FINANCE_API_KEY", raising=False)
    records = {}
    from aq_next.providers.secret_store import ProtectedSecretStore

    def save(secret, value):
        records[str(secret.path)] = value
        secret.path.parent.mkdir(parents=True, exist_ok=True)
        secret.path.write_bytes(b"controlled-test-envelope")

    def read(secret):
        return records.get(str(secret.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    lease = ProfileLease.acquire(tmp_path)
    try:
        yield DataSourceSettings(tmp_path, profile_lease=lease)
    finally:
        lease.close()


def _history_response():
    return json.dumps(
        {
            "code": 0,
            "message": "ok",
            "request_id": "fixture-request",
            "data": {
                "timestamp": _SERIES_TIME_MS,
                "item": [
                    {
                        "date_ms": _TRADE_DATE_MS,
                        "open_price": 10,
                        "high_price": 12,
                        "low_price": 9,
                        "close_price": 11,
                        "volume": 100,
                        "turnover": 1100,
                    }
                ],
            },
        },
        separators=(",", ":"),
    ).encode("utf-8")


def test_factory_uses_protected_store_and_existing_adapter_without_leak(
    protected_settings, monkeypatch
):
    protected_settings.save(
        {
            "provider_id": PROVIDER_ID,
            "credentials": {"api_key": _TEST_KEY},
        }
    )
    captured = []

    def fake_transport(*, url, headers, timeout, max_bytes):
        captured.append(
            {
                "url": url,
                "headers": dict(headers),
                "timeout": timeout,
                "max_bytes": max_bytes,
            }
        )
        return HttpResponse(
            status=200,
            headers={"Content-Type": "application/json"},
            body=_history_response(),
        )

    from aq_next.data.hithink_transport import HithinkTransport

    original_init = HithinkTransport.__init__

    def init_with_controlled_transport(self, *, api_key, clock, **kwargs):
        original_init(
            self,
            api_key=api_key,
            clock=clock,
            transport=fake_transport,
            **kwargs,
        )

    monkeypatch.setattr(HithinkTransport, "__init__", init_with_controlled_transport)

    provider = create_hithink_daily_provider(
        protected_settings,
        selected_provider_id=PROVIDER_ID,
        clock=lambda: datetime(2026, 10, 13, 2, 0, tzinfo=timezone.utc),
        max_attempts=1,
    )
    status = provider.status()
    rows = provider.fetch_daily(
        ["600000.SH"],
        begin="2026-10-12",
        end="2026-10-12",
        adjusted=False,
    )

    assert len(captured) == 1
    assert "fuyao.aicubes.cn" in captured[0]["url"]
    assert captured[0]["headers"]["X-api-key"] == _TEST_KEY
    assert len(rows) == 1
    assert rows[0].source_available_at is None
    assert rows[0].raw_row_sha256 is None
    assert status["key_configured"] is True
    assert status["paper_data_eligible"] is False
    assert _TEST_KEY not in repr(status)
    assert "key_ref" not in repr(status)


def test_wrong_provider_is_rejected_before_store_or_network(protected_settings):
    with pytest.raises(FreeMarketDataError) as raised:
        create_hithink_daily_provider(
            protected_settings,
            selected_provider_id="TUSHARE",
        )
    assert raised.value.code == "HITHINK_PROVIDER_NOT_SELECTED"


def test_environment_reference_cannot_replace_missing_protected_key(
    protected_settings, monkeypatch
):
    monkeypatch.setenv("HITHINK_FINANCE_API_KEY", "fixture-only-environment-key")
    protected_settings.save(
        {
            "provider_id": PROVIDER_ID,
            "auth_env": "HITHINK_FINANCE_API_KEY",
        }
    )

    with pytest.raises(FreeMarketDataError) as raised:
        create_hithink_daily_provider(
            protected_settings,
            selected_provider_id=PROVIDER_ID,
        )
    assert raised.value.code == "HITHINK_CREDENTIAL_REQUIRED"
    assert "fixture-only-environment-key" not in str(raised.value)


def test_retargeted_endpoint_is_rejected_before_adapter_creation(
    protected_settings, monkeypatch
):
    protected_settings.save(
        {
            "provider_id": PROVIDER_ID,
            "base_url": "https://example.invalid",
            "credentials": {"api_key": _TEST_KEY},
        }
    )

    from aq_next.data.hithink_transport import HithinkTransport

    def should_not_create_transport(*_args, **_kwargs):
        pytest.fail("transport must not be created for a retargeted endpoint")

    monkeypatch.setattr(HithinkTransport, "__init__", should_not_create_transport)

    with pytest.raises(FreeMarketDataError) as raised:
        create_hithink_daily_provider(
            protected_settings,
            selected_provider_id=PROVIDER_ID,
        )
    assert raised.value.code == "HITHINK_CONFIGURATION_UNSUPPORTED"