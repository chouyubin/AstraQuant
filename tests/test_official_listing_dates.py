"""Original official directory generation; controlled saved rows, no wire I/O."""
from datetime import timedelta

import pytest

from aq_next.data.official_listing_dates import OfficialListingDateProvider, ListingDateError, CAPTURE_KIND
from aq_next.persistence.profile_lease import ProfileLeaseError
from test_free_four_board_directory import settings, _composite, _official_bse, NOW


def _reader(settings, *, observed=True, official=True):
    owner = _composite(settings, bse=_official_bse() if official else None)
    if observed:
        owner.fetch_directory()  # Original producer with the existing controlled transport fixture.
    reader = OfficialListingDateProvider(directory_provider=owner,
        profile_lease=settings._profile_lease, clock=lambda: NOW + timedelta(seconds=1))
    return owner, reader


def test_original_official_directory_dates_are_reused_without_fetch_or_clock_backfill(settings):
    owner, reader = _reader(settings)
    def forbidden():
        pytest.fail("cached listing reader attempted acquisition")
    owner.fetch_directory = forbidden
    for row in owner._config6_directory.rows:
        capture = reader.fetch(row.instrument_id)
        assert capture.listing_date == row.listing_date
        assert capture.observed_at_end == owner._config6_directory.observed_at
        assert capture.capture_kind == CAPTURE_KIND
        assert reader.validate_capture(capture) is capture
        assert capture.facts()["source_identity"].endswith("COMPOSITE_OFFICIAL_SH_SZ_BSE_DIRECTORY/1")
        assert capture.facts()["observed_at"] != row.listing_date
    assert reader.evidence_binding()["directory_digest"] == owner._config6_directory.digest


@pytest.mark.parametrize("condition", ["absent", "eastmoney", "missing_symbol", "future", "generation", "row", "wire"])
def test_missing_or_changed_owner_evidence_never_authorizes_listing(settings, condition):
    owner, reader = _reader(settings, observed=condition != "absent", official=condition != "eastmoney")
    instrument = "CN.BJ.920992"
    if condition == "generation":
        capture = reader.fetch(instrument)
        owner._config6_generation += 1
        action = lambda: reader.validate_capture(capture)
    elif condition == "row":
        capture = reader.fetch(instrument)
        object.__setattr__(capture, "listing_date", "1990-01-01")
        action = lambda: reader.validate_capture(capture)
    elif condition == "future":
        reader._clock = reader._clock_issued = lambda: NOW - timedelta(days=1)
        action = lambda: reader.fetch(instrument)
    elif condition == "wire":
        action = lambda: reader.fetch(instrument, before_send=lambda: pytest.fail("sent"))
    else:
        action = lambda: reader.fetch("CN.BJ.920985" if condition == "missing_symbol" else instrument)
    with pytest.raises(ListingDateError):
        action()


def test_lease_close_and_replacement_owner_do_not_keep_capture_valid(settings):
    owner, reader = _reader(settings)
    capture = reader.fetch("CN.BJ.920992")
    reader._directory_provider = _composite(settings, bse=_official_bse())
    with pytest.raises(ListingDateError, match="PAPER_DAILY_LISTING_BINDING_CHANGED"):
        reader.validate_capture(capture)
    reader._directory_provider = owner
    settings._profile_lease.close()
    with pytest.raises(ProfileLeaseError):
        reader.validate_capture(capture)
