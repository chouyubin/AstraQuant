"""Original Bootstrap directory owner reaches the personal daily host."""
import pytest

from aq_next.data.four_board_directory import FourBoardDirectoryProvider, OFFICIAL_BSE_PROVIDER_ID
from aq_next.data.official_listing_dates import OfficialListingDateProvider
from aq_next.data.eastmoney_listing_dates import ListingDateError
from test_personal_research_source import personal_source, _issue


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "all_market": True, "official_listing": True,
}], indirect=True)
def test_original_listing_owner_cold_then_product_directory_observation(personal_source):
    case = personal_source
    provider = case.market._daily_listing_provider
    assert type(provider) is OfficialListingDateProvider
    directory = case.bootstrap._config6_calendar_producer._config6_directory_provider
    assert type(directory) is FourBoardDirectoryProvider
    assert provider._directory_provider is directory
    assert directory._settings._profile_lease is case.lease
    assert directory._minimum_listing_calendar_months == 12
    assert directory._config6_directory is None and not case.directory_fetches
    with pytest.raises(ListingDateError, match="PAPER_DAILY_LISTING_WAITING_OBSERVATION"):
        provider.evidence_binding()
    before_configuration = case.bootstrap.account_configuration()
    before_ledger = case.app._runtime._ledger.snapshot()
    observed = case.bootstrap.fetch_all_market_directory(minimum_listing_calendar_months=12)
    assert observed.provider_id == OFFICIAL_BSE_PROVIDER_ID
    assert case.directory_fetches == ["OFFICIAL_SH_SZ"]
    assert directory._config6_directory is observed
    assert provider.evidence_binding()["directory_digest"] == observed.digest
    capture = provider.fetch("CN.SH.600000")
    assert provider.validate_capture(capture) is capture
    rights = _issue(case, purpose="DAILY_LISTING_FACTS")
    assert rights.qualification == "PERSONAL_RESEARCH"
    assert rights.provider_id == "OFFICIAL_FOUR_BOARD_LISTING_METADATA"
    assert case.bootstrap.account_configuration() == before_configuration
    assert case.app._runtime._ledger.snapshot() == before_ledger


@pytest.mark.parametrize("personal_source", [{
    "mode": "PERSONAL_LOCAL_RESEARCH", "custom_resources": True,
}], indirect=True)
def test_explicit_resource_factory_keeps_original_signature_and_ownership(personal_source):
    case = personal_source
    assert case.custom_factory_calls == [case.app.spec.account_id]
    assert case.bootstrap._config6_calendar_producer is None
    assert case.market._daily_listing_provider is None
