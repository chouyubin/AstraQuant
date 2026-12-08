from __future__ import annotations

import pytest

from aq_next import paper_runtime_resources as runtime
from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.free_market_data import EfinanceAshareProvider


def _configuration(binding: str) -> dict:
    return {
        "model_provider_id": "deferred-test-binding",
        "model_name": "test-model",
        "model_account_id": "paper-test-account",
        "model_grant_id": "paper-test-grant",
        "model_grant_version": 1,
        "data_binding_id": binding,
        "symbols": ("600000.SH",),
        "enable_research_team": False,
    }


def _without_ntp(monkeypatch) -> None:
    # Assembly now constructs the clock as
    # ``WindowsNtpClock(clock_binding_id=clock_source.binding_id)``.
    def unavailable(*_args, **_kwargs):
        raise runtime.PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

    monkeypatch.setattr(runtime, "WindowsNtpClock", unavailable)


def test_explicit_supported_binding_pins_exactly_one_provider(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    seen = []

    class Market:
        provider_id = "akshare-tencent-sina@1.18.95"
        provider = None
        last_error = None

        def __init__(self, symbols, clock, *, provider_factories=None, **_scope_options):
            seen.append((symbols, provider_factories))

        def probe(self):
            return True

        def snapshot(self, _task):
            raise AssertionError("snapshot is not requested by resource assembly")

        def price_for(self, *_args):
            raise AssertionError("price is not requested by resource assembly")

    monkeypatch.setattr(runtime, "ObservedPaperMarketData", Market)
    resources = runtime.build_product_runtime_resources(
        tmp_path, _configuration("AKSHARE"),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.data_ready is True
        assert resources.paper_fill_ready is True
        assert seen == [(('600000.SH',), (AkshareAshareProvider,))]
    finally:
        resources.close()


def test_explicit_akshare_personal_daily_policy_blocks_intraday_probe(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH
    from aq_next.data.source_settings import DataSourceSettings

    lease = isolated_profile_lease_factory(tmp_path)
    DataSourceSettings(tmp_path, profile_lease=lease).save({
        "provider_id": "AKSHARE", "research_policy_mode": PERSONAL_LOCAL_RESEARCH,
    })
    _without_ntp(monkeypatch)

    def reject_probe(*_args, **_kwargs):
        pytest.fail("personal Tencent daily settings reached the legacy intraday adapter")

    monkeypatch.setattr(runtime, "ObservedPaperMarketData", reject_probe)
    resources = runtime.build_product_runtime_resources(
        tmp_path, _configuration("AKSHARE"), profile_lease=lease,
    )
    try:
        assert resources.data_ready is False
        assert resources.paper_fill_ready is False
        assert resources.event_resolver is None
        assert resources.readiness_capability.data_evidence == "PERSONAL_RESEARCH_UPSTREAM_EXCLUDED:AKSHARE"
    finally:
        resources.close()


def test_known_research_only_source_does_not_fall_back_to_eastmoney(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    monkeypatch.setattr(
        runtime,
        "ObservedPaperMarketData",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("must not probe another vendor")),
    )
    resources = runtime.build_product_runtime_resources(
        tmp_path, _configuration("YAHOO_FINANCE"),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.data_ready is False
        assert resources.paper_fill_ready is False
        assert resources.event_resolver is None
        assert resources.readiness_capability.data_evidence == "PAPER_DATA_ADAPTER_UNAVAILABLE:YAHOO_FINANCE"
    finally:
        resources.close()


def test_unrecognized_custom_source_does_not_fall_back_to_default(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    monkeypatch.setattr(
        runtime,
        "ObservedPaperMarketData",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("must not probe a guessed vendor")),
    )
    resources = runtime.build_product_runtime_resources(
        tmp_path, _configuration("CUSTOM_VENDOR"),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.data_ready is False
        assert resources.paper_fill_ready is False
        assert resources.event_resolver is None
        assert resources.readiness_capability.data_evidence == "PAPER_DATA_ADAPTER_UNAVAILABLE:CUSTOM_VENDOR"
    finally:
        resources.close()


def test_default_and_legacy_bindings_keep_automatic_fallback(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    assert runtime._paper_provider_factories(
        tmp_path, "PAPER-DEFAULT-DATA", profile_lease=lease,
    ) is None
    assert runtime._paper_provider_factories(
        tmp_path, "hithink-contract", profile_lease=lease,
    ) is None


def test_paper_vendor_bindings_are_not_aliases_for_registry_connection_profiles(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    assert runtime._paper_provider_factories(
        tmp_path, "EFINANCE", profile_lease=lease,
    ) == (EfinanceAshareProvider,)
    assert runtime._paper_provider_factories(
        tmp_path, "AKSHARE", profile_lease=lease,
    ) == (AkshareAshareProvider,)
    assert runtime._paper_provider_factories(
        tmp_path, "TUSHARE", profile_lease=lease,
    ) == ()
    assert runtime._paper_provider_factories(
        tmp_path, "CUSTOM_VENDOR", profile_lease=lease,
    ) == ()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("base_url", "https://custom.example/v1"),
        ("timeout", 30),
        ("auth_mode", "api_key_header"),
    ],
)
def test_selected_provider_fails_closed_when_settings_override_bundled_endpoint(
    monkeypatch, tmp_path, field, value, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    from aq_next.data import source_settings

    original = source_settings.DataSourceSettings

    class OverriddenSettings:
        def list(self):
            items = original(
                tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path),
            ).list()
            source = next(item for item in items if item["provider_id"] == "EFINANCE")
            source[field] = value
            return items

    monkeypatch.setattr(
        source_settings, "DataSourceSettings",
        lambda _root, **_kwargs: OverriddenSettings(),
    )
    try:
        runtime._paper_provider_factories(
            tmp_path, "EFINANCE",
            profile_lease=isolated_profile_lease_factory(tmp_path),
        )
    except runtime.PaperRuntimeResourceError as exc:
        assert exc.code == "PAPER_DATA_SOURCE_SETTINGS_MISMATCH"
    else:
        raise AssertionError("overridden connection settings must be rejected")

    monkeypatch.setattr(
        runtime,
        "ObservedPaperMarketData",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("overridden endpoint must not be probed")),
    )
    resources = runtime.build_product_runtime_resources(
        tmp_path, _configuration("EFINANCE"),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert resources.data_ready is False
        assert resources.paper_fill_ready is False
        assert resources.event_resolver is None
        assert resources.readiness_capability.data_evidence == "PAPER_DATA_SOURCE_SETTINGS_MISMATCH:EFINANCE"
    finally:
        resources.close()
