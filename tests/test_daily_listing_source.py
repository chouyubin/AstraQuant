"""Focused controlled tests for the sealed daily listing source contract."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

import aq_next.data.eastmoney_listing_dates as eastmoney
from aq_next.data.eastmoney_listing_dates import EastmoneyListingDateProvider
from aq_next.data.paper_daily_listing_source import (
    LISTING_FACTS_PURPOSE,
    LISTING_SOURCE_PROVIDER_ID,
    LISTING_SOURCE_USE_CONTRACT,
    _current_listing_rights,
    _verify_listing_request,
    daily_listing_source_binding,
)
from aq_next.data.paper_daily_source_rights import (
    _DIGEST_FIELDS,
    _REQUEST_FIELDS,
)
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PaperMarketDataError,
)
from test_daily_source_consumer_binding import daily_source_host
from test_daily_preset_execution_scope import original_host_without_background_pump


CONFIG_DIGEST = "a" * 64


def _replacement_utc_now():
    return None


_replacement_utc_now.__name__ = "_utc_now"


def _replace_clock(owner) -> None:
    provider = owner._daily_listing_provider
    provider._clock = _replacement_utc_now
    owner._daily_listing_provider_issued = (
        provider,
        provider.binding_snapshot(),
    )


def _static_context(owner, spec):
    return {
        "contract_id": "AQN-PAPER-DAILY-SOURCE-USE/1",
        "configuration_digest": CONFIG_DIGEST,
        "provider_id": "EFINANCE",
        "source_revision": "fixed-revision",
        "factory_identity": 1,
        "adapter_type": "fixed.Adapter",
        "usage_purpose": "PERSONAL_NONCOMMERCIAL_RESEARCH",
        "decision_id": "D-016",
    }


def _owner() -> SimpleNamespace:
    provider = EastmoneyListingDateProvider()
    return SimpleNamespace(
        _daily_listing_provider=provider,
        _daily_listing_provider_issued=(provider, provider.binding_snapshot()),
        _daily_listing_fetch_issued=EastmoneyListingDateProvider.fetch,
    )


def test_binding_is_pure_and_does_not_call_transport(monkeypatch) -> None:
    owner = _owner()
    calls = []

    def forbid_opener(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("binding must not open a transport")

    monkeypatch.setattr(
        "aq_next.data.paper_daily_source_consumer.daily_source_static_binding",
        _static_context,
    )
    monkeypatch.setattr(eastmoney, "build_opener", forbid_opener)

    first = daily_listing_source_binding(owner, object())
    second = daily_listing_source_binding(owner, object())

    assert first == second
    assert set(first) == {
        "contract_id",
        "provider_id",
        "data_contract_id",
        "configuration_digest",
        "provider_identity",
        "binding_digest",
        "usage_purpose",
        "decision_id",
    }
    assert first["contract_id"] == LISTING_SOURCE_USE_CONTRACT
    assert first["provider_id"] == LISTING_SOURCE_PROVIDER_ID
    assert calls == []


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    (
        (
            lambda owner: setattr(
                owner._daily_listing_provider,
                "_transport",
                type(owner._daily_listing_provider)._default_transport
                if hasattr(type(owner._daily_listing_provider), "_default_transport")
                else (lambda *args: None),
            ),
            "PAPER_DAILY_LISTING_TRANSPORT_INVALID",
        ),
        (
            lambda owner: setattr(
                owner,
                "_daily_listing_fetch_issued",
                lambda instrument_id: None,
            ),
            "PAPER_DAILY_LISTING_FETCH_BINDING_INVALID",
        ),
        (
            lambda owner: setattr(
                owner,
                "_daily_listing_provider_issued",
                (
                    owner._daily_listing_provider,
                    tuple(
                        list(owner._daily_listing_provider.binding_snapshot()[:4])
                        + [owner._daily_listing_provider.binding_snapshot()[4] + 1]
                        + list(owner._daily_listing_provider.binding_snapshot()[5:])
                    ),
                ),
            ),
            "PAPER_DAILY_LISTING_PROVIDER_BINDING_STALE",
        ),
        (
            _replace_clock,
            "PAPER_DAILY_LISTING_CLOCK_INVALID",
        ),
    ),
)
def test_replacement_callbacks_and_fetch_invalidate_binding(
    monkeypatch, mutation, expected_code,
) -> None:
    owner = _owner()
    monkeypatch.setattr(
        "aq_next.data.paper_daily_source_consumer.daily_source_static_binding",
        _static_context,
    )
    mutation(owner)
    with pytest.raises(PaperMarketDataError) as raised:
        daily_listing_source_binding(owner, object())
    assert raised.value.code == expected_code


def _request(provider_contract_id: str, purpose: str) -> dict:
    request = {name: CONFIG_DIGEST for name in _DIGEST_FIELDS}
    request.update(
        {
            "schema_id": "AQN-PAPER-MARKET-QUALIFICATION-SOURCE-RIGHTS/1",
            "provider_contract_id": provider_contract_id,
            "account_id": "controlled-account",
            "symbols": ("600000.SH",),
            "purpose": purpose,
            "registry_identity": None,
            "owner_generation": 0,
            "daily_source_binding": {},
            "daily_listing_binding": {},
        }
    )
    assert _REQUEST_FIELDS.issubset(request)
    return request


def test_wrong_contract_purpose_and_missing_grant_refuse(daily_source_host) -> None:
    owner = ObservedPaperMarketData(
        symbols=("600000.SH",),
        clock=lambda: None,
    )
    with pytest.raises(PaperMarketDataError) as contract_error:
        _verify_listing_request(
            owner,
            _request("AQN-PAPER-DAILY-SOURCE-USE/1", LISTING_FACTS_PURPOSE),
        )
    assert contract_error.value.code == "PAPER_DAILY_LISTING_REQUEST_INVALID"

    with pytest.raises(PaperMarketDataError) as purpose_error:
        _verify_listing_request(
            owner,
            _request(LISTING_SOURCE_USE_CONTRACT, "DAILY_PAPER_FACTS"),
        )
    assert purpose_error.value.code == "PAPER_DAILY_LISTING_REQUEST_INVALID"

    _bootstrap, app, _resources, no_grant_owner, _settings, _clock, _scope = daily_source_host
    with pytest.raises(PaperMarketDataError) as grant_error:
        _current_listing_rights(
            no_grant_owner,
            app.spec,
            ("CN.SH.600000",),
        )
    assert grant_error.value.code == "PAPER_DAILY_LISTING_SOURCE_RIGHTS_NOT_READY"


