"""Future scope proposals while the original calendar/directory pin is held.

An original issued owner observation, its sealed subject, actual source
objects and the original ProfileLease remain mandatory. A digest, cached
SOURCE_VERIFIED label, cold proposal or this public bundle cannot establish
that pin. This module neither activates a scope nor issues source/model/order
rights. The caller must keep the context open through proposal publication
and separately use the original account/scheduler owners for future adoption.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime

from aq_next.daily_scope_versions import (
    DailyScopeVersionProposal, plan_daily_calendar_version, plan_daily_universe_version,
)
from aq_next.persistence.ledger import SHANGHAI


class DailyScopeSourceError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeSourceProposals:
    subject_digest: str
    source_state_digest: str
    observation_generation: int
    calendar: DailyScopeVersionProposal | None
    universe: DailyScopeVersionProposal | None

    def record(self):
        return {
            "schema": "AQN-PAPER-DAILY-SOURCE-SCOPE-PROPOSALS/1",
            "subject_digest": self.subject_digest,
            "source_state_digest": self.source_state_digest,
            "observation_generation": self.observation_generation,
            "calendar": self.calendar.record() if self.calendar is not None else None,
            "universe": self.universe.record() if self.universe is not None else None,
            "source_authority": False,
            "activation_authority": False,
        }


@contextmanager
def pin_daily_scope_proposals(
    producer, *, observation, subject, known_at: datetime,
    calendar_base_id: str, calendar_current_id: str, current_calendar_days: tuple[str, ...],
    universe_base_id: str, universe_current_id: str, current_symbols: tuple[str, ...],
    eligibility_day: str, minimum_listing_calendar_months: int, include_universe: bool = True,
):
    """Yield data-only proposals inside the exact original source pin.

    ``known_at`` comes from the bound runtime's actual research clock; this
    helper grants no clock authority. The original future-adoption owner must
    revalidate that runtime/account binding as well. Directory age math uses
    its explicitly captured reference day, never a rewritten observation date.
    """
    from aq_next.data.eastmoney_catalog import AshareDirectory
    from aq_next.data.four_board_directory import FourBoardDirectoryProvider
    from aq_next.data.trading_calendar import TradingCalendar, TradingCalendarProducer
    from aq_next.paper_account_config import (
        PaperAccountConfigError, validate_config6_owner_generation_observation,
        validate_config6_prospective_subject,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    if (type(producer) is not TradingCalendarProducer
            or type(getattr(producer, "_profile_lease", None)) is not ProfileLease
            or type(include_universe) is not bool
            or type(known_at) is not datetime or known_at.tzinfo is None or known_at.utcoffset() is None):
        raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_OWNER_INVALID")
    try:
        checked_subject = validate_config6_prospective_subject(subject)
        checked_observation = validate_config6_owner_generation_observation(
            observation, expected_owner="CALENDAR",
            expected_subject_digest=checked_subject.prospective_candidate_digest,
        )
    except PaperAccountConfigError as exc:
        raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_SUBJECT_INVALID") from exc
    if checked_observation.state != "READY" or checked_observation.blockers:
        raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_NOT_READY")

    # The original pin checks exact issuance, current source generation, the
    # paired original directory, path/Lease lifecycle and final state on exit.
    # No substitute callback, DTO or public boolean may stand in for it.
    with TradingCalendarProducer.pin_config6_generation(producer, checked_observation):
        calendar, _cache_digest, cache_error = producer._config6_read_cache_locked()
        if cache_error is not None or type(calendar) is not TradingCalendar:
            raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_CALENDAR_UNAVAILABLE")
        calendar_proposal = plan_daily_calendar_version(
            calendar, base_id=calendar_base_id, current_id=calendar_current_id,
            current_days=current_calendar_days, known_at=known_at,
        )
        universe_proposal = None
        if include_universe:
            provider, _kind, provider_error = producer._config6_issued_directory_provider_locked()
            if provider_error is not None or type(provider) is not FourBoardDirectoryProvider:
                raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_DIRECTORY_UNSUPPORTED")
            directory = object.__getattribute__(provider, "_config6_directory")
            if type(directory) is not AshareDirectory:
                raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_DIRECTORY_UNAVAILABLE")
            try:
                observed = datetime.fromisoformat(directory.observed_at.replace("Z", "+00:00"))
                selected_day = date.fromisoformat(eligibility_day)
                if eligibility_day != selected_day.isoformat() or observed.tzinfo is None:
                    raise ValueError()
            except (AttributeError, TypeError, ValueError):
                raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_DIRECTORY_TIME_INVALID") from None
            actual_day = observed.astimezone(SHANGHAI).date()
            # Source currentness remains with the original owner pin. An
            # acquisition after the actual host cutoff is never admissible.
            # Changing the threshold/date on an already trimmed directory
            # cannot recover rows discarded by that producer.
            if observed > known_at:
                raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_DIRECTORY_AFTER_CUTOFF")
            reference_day = getattr(provider, "_listing_age_reference_day", None)
            if (getattr(provider, "_minimum_listing_calendar_months", None) != minimum_listing_calendar_months
                    or (reference_day if reference_day is not None else actual_day) != selected_day):
                raise DailyScopeSourceError("DAILY_SCOPE_SOURCE_AGE_REFERENCE_MISMATCH")
            universe_proposal = plan_daily_universe_version(
                directory, base_id=universe_base_id, current_id=universe_current_id,
                current_symbols=current_symbols, known_at=known_at,
                eligibility_day=eligibility_day,
                minimum_listing_calendar_months=minimum_listing_calendar_months,
            )
        yield DailyScopeSourceProposals(
            checked_subject.prospective_candidate_digest,
            checked_observation.source_state_digest,
            checked_observation.observation_generation,
            calendar_proposal, universe_proposal,
        )
