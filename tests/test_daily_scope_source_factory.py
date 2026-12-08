"""CONTROLLED static source-owner construction; no data/model/account run."""
from datetime import date, datetime

import pytest
import _lease_support

from aq_next.data.eastmoney_bse_directory import EastmoneyBseDirectoryProvider
from aq_next.data.official_ashare_directory import OfficialAshareDirectoryProvider
from aq_next.data.trading_calendar import TradingCalendarProducer
from aq_next.paper_bootstrap import BootstrapApplicationError, create_bootstrap_application


@pytest.fixture
def source_bootstrap(tmp_path, monkeypatch):
    profile = tmp_path / "controlled-static-profile"
    lease = _lease_support.open_for(profile)

    def forbidden(*args, **kwargs):
        raise AssertionError("static future owner construction must not fetch a source")

    monkeypatch.setattr(OfficialAshareDirectoryProvider, "fetch_directory", forbidden)
    monkeypatch.setattr(EastmoneyBseDirectoryProvider, "fetch_directory", forbidden)
    monkeypatch.setattr(TradingCalendarProducer, "refresh", forbidden)
    bootstrap = create_bootstrap_application(profile, lease)
    try:
        yield bootstrap
    finally:
        bootstrap.close()
        _lease_support.clear()


def test_future_reference_constructs_separate_owner_without_replacing_current(source_bootstrap):
    bootstrap = source_bootstrap
    current = bootstrap._config6_calendar_owner_instance(minimum_listing_calendar_months=12)
    future = bootstrap._config6_calendar_owner_instance(
        minimum_listing_calendar_months=12, listing_age_reference_day=date(2026, 11, 6),
    )
    assert future is not current
    assert future._profile_lease is current._profile_lease
    assert future._config6_directory_provider is not current._config6_directory_provider
    assert current._config6_directory_provider._listing_age_reference_day is None
    assert future._config6_directory_provider._listing_age_reference_day == date(2026, 11, 6)
    assert bootstrap._config6_calendar_producer is current
    assert bootstrap._config6_calendar_listing_months == 12
    assert bootstrap._config6_calendar_owner_instance(minimum_listing_calendar_months=12) is current
    assert current._config6_directory_provider._config6_directory is None
    assert future._config6_directory_provider._config6_directory is None
    assert not current.cache_path.exists()


def test_invalid_reference_and_unaware_custom_factory_fail_without_reusing_current(source_bootstrap):
    bootstrap = source_bootstrap
    current = bootstrap._config6_calendar_owner_instance(minimum_listing_calendar_months=12)
    for value in ("2026-11-06", True, datetime(2026, 11, 6)):
        with pytest.raises(BootstrapApplicationError, match="FUTURE_LISTING_REFERENCE_INVALID"):
            bootstrap._config6_calendar_owner_instance(
                minimum_listing_calendar_months=12, listing_age_reference_day=value,
            )
    with pytest.raises(BootstrapApplicationError, match="FUTURE_LISTING_REFERENCE_INVALID"):
        bootstrap._config6_calendar_owner_instance(listing_age_reference_day=date(2026, 11, 6))

    def legacy_factory(profile, *, profile_lease, minimum_listing_calendar_months):
        pytest.fail("unsupported future-reference factory must not be called")

    bootstrap._calendar_producer_factory = legacy_factory
    with pytest.raises(BootstrapApplicationError, match="FUTURE_OWNER_FACTORY_UNSUPPORTED"):
        bootstrap._config6_calendar_owner_instance(
            minimum_listing_calendar_months=12, listing_age_reference_day=date(2026, 11, 6),
        )
    assert bootstrap._config6_calendar_producer is current
