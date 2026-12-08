from __future__ import annotations

import pytest

from aq_next.data import configured_free_history
from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.configured_free_history import (
    _ConfiguredFreeAdapter,
    _default_free_adapter_factory,
)
from aq_next.data.configured_history import ConfiguredHistoryError
from aq_next.data.free_market_data import EfinanceAshareProvider


class _EfResponse:
    status_code = 200
    headers = {}

    def __init__(self) -> None:
        self.content = (
            b'{"rc":0,"data":{"code":"600000","market":1,"name":"fixture",'
            b'"klines":["2026-09-21,10,10.5,11,9,1234,12345.67,1,1,1,1"]}}'
        )

    def raise_for_status(self) -> None:
        return None

    def json(self):
        import json

        return json.loads(self.content)


class _AkFrame:
    empty = False

    def to_dict(self, *, orient):
        assert orient == "records"
        return [{
            "date": "2026-09-21",
            "open": 10,
            "high": 11,
            "low": 9,
            "close": 10.5,
            "volume": 1234,
            "amount": 12345.67,
            "turnover": 0.1,
        }]


class _AkClient:
    def __init__(self) -> None:
        self.calls = []

    def stock_zh_a_hist_tx(self, **kwargs):
        self.calls.append(kwargs)
        return _AkFrame()

    def stock_zh_a_hist(self, **kwargs):
        self.calls.append(kwargs)
        return _AkFrame()


def _ef_adapter(configured_timeout):
    return _default_free_adapter_factory(
        "EFINANCE", {"timeout": configured_timeout}, {},
    )


def _ak_adapter(configured_timeout):
    return _default_free_adapter_factory(
        "AKSHARE", {"timeout": configured_timeout}, {},
    )


@pytest.mark.parametrize(("configured", "effective"), [(2, 2.0), (60, 10.0)])
def test_configured_efinance_timeout_reaches_verified_transport(configured, effective):
    adapter = _ef_adapter(configured)
    assert isinstance(adapter._provider, EfinanceAshareProvider)
    calls = []
    adapter._provider._client._get = lambda url, **kwargs: (
        calls.append(kwargs) or _EfResponse()
    )

    result = adapter.fetch_daily("600000.SH", "2026-09-21", "2026-09-21")

    assert result["rows"][0]["symbol"] == "600000"
    assert len(calls) == 1
    assert calls[0]["timeout"] == effective


@pytest.mark.parametrize(("configured", "effective"), [(2, 2.0), (60, 5.0)])
def test_configured_akshare_timeout_reaches_sdk_call(configured, effective):
    adapter = _ak_adapter(configured)
    assert isinstance(adapter._provider, AkshareAshareProvider)
    client = _AkClient()
    adapter._provider._client = client

    result = adapter.fetch_daily("600000.SH", "2026-09-21", "2026-09-21")

    assert result["rows"][0]["symbol"] == "600000"
    assert len(client.calls) == 1
    assert client.calls[0]["timeout"] == effective


@pytest.mark.parametrize("provider_id", ["EFINANCE", "AKSHARE"])
@pytest.mark.parametrize("bad_timeout", [0, 61, float("nan"), float("inf"), True, "2"])
def test_invalid_configured_timeout_is_rejected_before_provider_io(
    provider_id, bad_timeout, monkeypatch,
):
    def fail_if_constructed(**_kwargs):
        raise AssertionError("provider construction must not run")

    monkeypatch.setattr(configured_free_history, "EfinanceAshareProvider", fail_if_constructed)
    monkeypatch.setattr(configured_free_history, "AkshareAshareProvider", fail_if_constructed)

    with pytest.raises(ConfiguredHistoryError, match="_CONFIG_INVALID"):
        _default_free_adapter_factory(provider_id, {"timeout": bad_timeout}, {})


def test_old_adapter_constructor_keeps_provider_identity_and_default_cap():
    ef = _ConfiguredFreeAdapter("EFINANCE")
    ak = _ConfiguredFreeAdapter("AKSHARE")

    assert isinstance(ef._provider, EfinanceAshareProvider)
    assert isinstance(ak._provider, AkshareAshareProvider)
    assert ef.provider_id == "EFINANCE"
    assert ak.provider_id == "AKSHARE"
    assert ef._provider._timeout_seconds == 10.0
    assert ak._provider._timeout_seconds == 5.0
