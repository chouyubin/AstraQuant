"""Read current listing dates from the original four-board official owner.

No fetch, reconstruction from configured symbols, or backdated availability.
Captures are references to an already observed directory generation, not new
wire responses. The original listing-age policy consumes the same six facts.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
import re

from aq_next.data.four_board_directory import (
    FourBoardDirectoryProvider, OFFICIAL_BSE_PROVIDER_ID, OFFICIAL_BSE_SOURCE_IDENTITY,
)
from aq_next.data.eastmoney_catalog import AshareDirectory, CatalogRow
from aq_next.data.eastmoney_listing_dates import ListingDateError
from aq_next.persistence.profile_lease import ProfileLease

PROVIDER_ID = "OFFICIAL_FOUR_BOARD_LISTING_METADATA"
CONTRACT_ID = "AQN-OFFICIAL-FOUR-BOARD-LISTING/1"
FIELDS = ("instrument_id", "name", "listing_date")
CAPTURE_KIND = "EXISTING_OFFICIAL_DIRECTORY_ROW"
_TOKEN = object()
_READ_SCOPE = FourBoardDirectoryProvider._config6_read_scope


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _time(value):
    try:
        result = datetime.fromisoformat(value) if type(value) is str else value
        if not isinstance(result, datetime) or result.tzinfo is None or result.utcoffset() is None:
            raise ValueError()
        return result
    except (ValueError, TypeError):
        raise ListingDateError("PAPER_DAILY_LISTING_OBSERVATION_INVALID") from None


@dataclass(frozen=True, init=False)
class OfficialListingDateCapture:
    instrument_id: str
    listing_date: str
    name: str
    response_digest: str
    observed_at_start: str
    observed_at_end: str
    source_identity: str
    directory_digest: str
    row_json: str
    capture_kind: str
    _owner: object
    _directory: object
    _generation: tuple
    _token: object

    def facts(self):
        self._owner.validate_capture(self)
        return dict(schema="AQN-DAILY-LISTING-AGE/1", instrument_id=self.instrument_id,
                    listing_date=self.listing_date, observed_at=self.observed_at_end,
                    source_identity=self.source_identity, response_digest=self.response_digest)


class OfficialListingDateProvider:
    def __init__(self, *, directory_provider, profile_lease, clock):
        if (type(directory_provider) is not FourBoardDirectoryProvider
                or type(profile_lease) is not ProfileLease or not callable(clock)
                or directory_provider._settings._profile_lease is not profile_lease):
            raise ListingDateError("PAPER_DAILY_LISTING_OWNER_INVALID")
        profile_lease.assert_owner()
        self._directory_provider = directory_provider
        self._directory_provider_issued = directory_provider
        self._lease = profile_lease
        self._lifecycle_generation = profile_lease.lifecycle_generation
        self._clock = clock
        self._clock_issued = clock

    def binding_snapshot(self):
        """Construction identity only; reading this does not require data."""
        if (self._directory_provider is not self._directory_provider_issued
                or self._clock is not self._clock_issued
                or self._lease.lifecycle_generation != self._lifecycle_generation):
            raise ListingDateError("PAPER_DAILY_LISTING_BINDING_CHANGED")
        self._lease.assert_owner()
        return (PROVIDER_ID, CONTRACT_ID, id(self._directory_provider), id(self._lease),
                self._lifecycle_generation, id(self._clock))

    @contextmanager
    def _read(self):
        with self._lease.operation():
            self.binding_snapshot()
            provider = self._directory_provider
            scope = getattr(provider, "_config6_read_scope", None)
            if (type(provider) is not FourBoardDirectoryProvider
                    or provider._settings._profile_lease is not self._lease
                    or getattr(scope, "__self__", None) is not provider
                    or getattr(scope, "__func__", None) is not _READ_SCOPE):
                raise ListingDateError("PAPER_DAILY_LISTING_OWNER_INVALID")
            with scope() as generation:
                directory = provider._config6_directory
                if (type(generation) is not tuple or len(generation) != 5
                        or generation[3] is not True or generation[4] is not None
                        or type(directory) is not AshareDirectory):
                    raise ListingDateError("PAPER_DAILY_LISTING_WAITING_OBSERVATION")
                if (directory.provider_id != OFFICIAL_BSE_PROVIDER_ID
                        or directory.source_identity != OFFICIAL_BSE_SOURCE_IDENTITY
                        or directory.complete is not True):
                    raise ListingDateError("PAPER_DAILY_LISTING_SOURCE_UNSUPPORTED")
                if _time(directory.observed_at) > _time(self._clock()):
                    raise ListingDateError("PAPER_DAILY_LISTING_OBSERVATION_IN_FUTURE")
                yield directory, generation
                self.binding_snapshot()
                if provider._config6_directory is not directory or provider._config6_snapshot_locked() != generation:
                    raise ListingDateError("PAPER_DAILY_LISTING_DIRECTORY_CHANGED")

    def evidence_binding(self):
        with self._read() as (directory, generation):
            return dict(directory_provider_id=directory.provider_id, source_identity=directory.source_identity,
                        directory_digest=directory.digest, observed_at=directory.observed_at,
                        owner_generation=list(generation), capture_kind=CAPTURE_KIND)

    def _values(self, directory, generation, instrument_id):
        if type(instrument_id) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument_id) is None:
            raise ListingDateError("PAPER_DAILY_LISTING_SCOPE_INVALID")
        selected = [r for r in directory.rows if r.instrument_id == instrument_id]
        if len(selected) != 1 or type(selected[0]) is not CatalogRow or selected[0].listing_date is None:
            raise ListingDateError("PAPER_DAILY_LISTING_WAITING_OBSERVATION")
        row = selected[0]
        try:
            listed = date.fromisoformat(row.listing_date)
            if listed.isoformat() != row.listing_date or listed > _time(directory.observed_at).date():
                raise ValueError()
        except (TypeError, ValueError):
            raise ListingDateError("PAPER_DAILY_LISTING_DATE_INVALID") from None
        body = dict(contract_id=CONTRACT_ID, capture_kind=CAPTURE_KIND,
                    directory_digest=directory.digest, observed_at=directory.observed_at,
                    source_identity=directory.source_identity, row=row.record())
        return dict(instrument_id=instrument_id, listing_date=row.listing_date, name=row.name,
                    response_digest=hashlib.sha256(_canonical(body).encode()).hexdigest(),
                    observed_at_start=directory.observed_at, observed_at_end=directory.observed_at,
                    source_identity=CONTRACT_ID + "|" + directory.source_identity,
                    directory_digest=directory.digest, row_json=_canonical(row.record()),
                    capture_kind=CAPTURE_KIND, _owner=self, _directory=directory,
                    _generation=generation, _token=_TOKEN)

    def fetch(self, instrument_id, *, before_send=None):
        if before_send is not None:
            raise ListingDateError("PAPER_DAILY_LISTING_CACHED_READ_NOT_NETWORK")
        with self._read() as (directory, generation):
            result = object.__new__(OfficialListingDateCapture)
            for key, value in self._values(directory, generation, instrument_id).items():
                object.__setattr__(result, key, value)
            return result

    def validate_capture(self, capture):
        if (type(capture) is not OfficialListingDateCapture or capture._token is not _TOKEN
                or capture._owner is not self):
            raise ListingDateError("PAPER_DAILY_LISTING_CAPTURE_INVALID")
        with self._read() as (directory, generation):
            if capture._directory is not directory or capture._generation != generation:
                raise ListingDateError("PAPER_DAILY_LISTING_DIRECTORY_CHANGED")
            for key, value in self._values(directory, generation, capture.instrument_id).items():
                if getattr(capture, key) != value:
                    raise ListingDateError("PAPER_DAILY_LISTING_CAPTURE_INVALID")
        return capture
