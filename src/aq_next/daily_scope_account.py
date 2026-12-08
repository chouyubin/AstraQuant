"""D028 account-observation calendar selection, without SOURCE authority.

The caller must separately prove its actual clock and source-use rights. An
observation reads the current original book; this module never rewrites an
order, lot, risk threshold, approved policy or calendar binding.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import re

from aq_next.daily_scope_archive import read_daily_scope_proposal
from aq_next.daily_scope_binding import parse_daily_scope_task_binding
from aq_next.daily_scope_lineage import DailyScopeVersion, read_daily_scope_lineage
from aq_next.data.snapshots import SnapshotStore
from aq_next.data.paper_daily_risk_observation import _select_reference, _validate_calendar
from aq_next.execution.daily_data_time import daily_completion_datetime
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, SHANGHAI, canonical
from aq_next.persistence.profile_lease import ProfileLease


class DailyScopeAccountError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeAccountContext:
    scope: DailyScopeVersion
    schedule: ScheduleManifest
    root_configuration_digest: str
    observation_trading_day: str
    reference_trading_day: str
    closing: bool
    read_symbols: tuple[str, ...]
    held_instrument_ids: tuple[str, ...]
    ledger_version: int
    ledger_state_digest: str
    scheduler_head: tuple
    reading: ClockReading


def _proposal_facts(snapshot_store, root_spec, reference, *, kind, items):
    proposal = read_daily_scope_proposal(
        snapshot_store, reference, expected_account_id=root_spec.account_id,
        expected_configuration_digest=root_spec.account_configuration_digest,
    )
    effective = date.fromisoformat(proposal.effective_from)
    observed = datetime.fromisoformat(proposal.source_observed_at.replace("Z", "+00:00"))
    if (proposal.kind != kind or proposal.items != items
            or observed.tzinfo is None or observed.utcoffset() is None):
        raise DailyScopeAccountError(f"DAILY_SCOPE_ACCOUNT_{kind}_INVALID")
    return effective, observed


def resolve_daily_scope_account_context(
    *, ledger, scheduler, snapshot_store, root_spec, reading, trading_day=None,
):
    """Select an effective published calendar for current or late-day facts.

    A closing day selects by its own date, never the latest published scope.
    Continuous observations retain the original complete-day/expiry rule. A
    newer incomplete calendar is a refusal, never fallback to a stale quote.
    """
    if (type(reading) is not ClockReading
            or type(reading.origin) is not str or not reading.origin.strip()
            or type(reading.lower) is not datetime or type(reading.upper) is not datetime
            or reading.lower.tzinfo is None or reading.upper.tzinfo is None
            or reading.lower.utcoffset() is None or reading.upper.utcoffset() is None
            or reading.lower > reading.upper):
        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CLOCK_INVALID")
    now_day = reading.lower.astimezone(SHANGHAI).date()
    closing = trading_day is not None
    try:
        selected_day = now_day if not closing else date.fromisoformat(trading_day)
        if (closing and (type(trading_day) is not str or selected_day.isoformat() != trading_day
                         or daily_completion_datetime(selected_day, SHANGHAI) > reading.lower)):
            raise ValueError()
    except (TypeError, ValueError):
        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_DAY_INVALID") from None

    if (type(ledger) is not PaperLedgerStore or type(scheduler) is not PaperScheduler
            or type(snapshot_store) is not SnapshotStore
            or type(ledger.profile_lease) is not ProfileLease
            or scheduler._profile_lease is not ledger.profile_lease
            or snapshot_store._profile_lease is not ledger.profile_lease):
        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_OWNER_INVALID")
    with ledger.profile_lease.operation():
        before = ledger.snapshot()
        verified = scheduler._read_verified()
        head = verified["head"]
        # Keep the original heads from before lineage/archival reads, so a
        # concurrent publication cannot silently leave an older selection.
        lineage = read_daily_scope_lineage(
            scheduler=scheduler, ledger=ledger, store=snapshot_store, root_spec=root_spec,
        )
        calendar_facts = {
            lineage.root.calendar_id: (date.fromisoformat(lineage.root.trading_days[0]), None),
        }
        universe_facts = {
            lineage.root.universe_id: (date.fromisoformat(lineage.root.trading_days[0]), None),
        }
        chosen = None
        for version in lineage.versions:
            if version.binding_json is not None:
                binding = parse_daily_scope_task_binding(version.binding_json)
                reference = binding["calendar_proposal_ref"]
                if reference is not None:
                    facts = _proposal_facts(
                        snapshot_store, root_spec, reference,
                        kind="CALENDAR", items=version.trading_days,
                    )
                    prior = calendar_facts.setdefault(version.calendar_id, facts)
                    if prior != facts:
                        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CALENDAR_INVALID")
                reference = binding["universe_proposal_ref"]
                if reference is not None:
                    facts = _proposal_facts(
                        snapshot_store, root_spec, reference,
                        kind="UNIVERSE", items=version.symbols,
                    )
                    prior = universe_facts.setdefault(version.universe_id, facts)
                    if prior != facts:
                        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_UNIVERSE_INVALID")
            facts = calendar_facts.get(version.calendar_id)
            if facts is None:
                raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN")
            universe = universe_facts.get(version.universe_id)
            if universe is None:
                raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_UNIVERSE_UNKNOWN")
            if all(effective <= selected_day and (observed is None or observed <= reading.lower)
                   for effective, observed in (facts, universe)):
                chosen = version
        if chosen is None:
            raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CALENDAR_UNKNOWN")
        candidates = [
            schedule for identity, (schedule, _digest) in verified["manifests"].items()
            if lineage.schedule_versions.get(identity) is chosen
        ]
        if not candidates or any(type(value) is not ScheduleManifest for value in candidates):
            raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_SCHEDULE_UNKNOWN")
        # Account observations read the scope's original published contract;
        # later research-cadence presets do not change that data selection.
        schedule = min(candidates, key=lambda value: value.version)
        if (schedule.calendar_id != chosen.calendar_id
                or schedule.trading_days != chosen.trading_days
                or schedule.daily_scope_binding_json != chosen.binding_json):
            raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_SCHEDULE_UNKNOWN")
        if closing:
            if selected_day.isoformat() not in chosen.trading_days:
                raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_DAY_UNKNOWN")
            reference_day = selected_day.isoformat()
        else:
            reference_day, _until = _select_reference(_validate_calendar(chosen.trading_days), reading)

        held = set()
        for lot in before["lots"]:
            if lot["quantity"] > 0:
                instrument = lot["instrument_id"]
                if type(instrument) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument) is None:
                    raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_HOLDING_INVALID")
                held.add(instrument)
        read_symbols = set(chosen.symbols)
        for instrument in held:
            _prefix, exchange, code = instrument.split(".")
            read_symbols.add(code + "." + exchange)
        if (canonical(ledger.snapshot()) != canonical(before)
                or scheduler._read_verified()["head"] != head):
            raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CHANGED")
        return DailyScopeAccountContext(
            scope=chosen, schedule=schedule,
            root_configuration_digest=root_spec.account_configuration_digest,
            observation_trading_day=selected_day.isoformat(), reference_trading_day=reference_day,
            closing=closing, read_symbols=tuple(sorted(read_symbols)),
            held_instrument_ids=tuple(sorted(held)), ledger_version=before["version"],
            ledger_state_digest=hashlib.sha256(canonical(before).encode("utf-8")).hexdigest(),
            scheduler_head=head, reading=reading,
        )


def resolve_daily_scope_account_nav_candidate_days(
    *, ledger, scheduler, snapshot_store, root_spec, reading,
):
    """Combine effective-calendar closes and original frozen daily order days.

    The original per-policy candidate selector remains unchanged. This only
    discovers dated candidates; the original closing observation and NAV
    writer still decide whether the current book can prove a qualified close.
    """
    from aq_next.execution.daily_nav_candidates import daily_nav_candidate_days
    from aq_next.persistence.ledger import DAILY_NEXT_OPEN_TIMING

    if (type(ledger) is not PaperLedgerStore or type(scheduler) is not PaperScheduler
            or type(snapshot_store) is not SnapshotStore
            or type(ledger.profile_lease) is not ProfileLease
            or scheduler._profile_lease is not ledger.profile_lease
            or snapshot_store._profile_lease is not ledger.profile_lease):
        raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_OWNER_INVALID")
    with ledger.profile_lease.operation():
        state = ledger.snapshot()
        state_text = canonical(state)
        head = scheduler._read_verified()["head"]
        # The original selector validates the real reading and Root binding.
        # A continuous-observation expiry must not hide an older order close.
        candidates = set(daily_nav_candidate_days(
            state, policy=root_spec.policy, calendar_id=root_spec.calendar_id,
            trading_days=tuple(ledger.calendars[root_spec.calendar_id]), reading=reading,
        ))
        current_day = reading.lower.astimezone(SHANGHAI).date()
        current_context = None
        if daily_completion_datetime(current_day, SHANGHAI) <= reading.lower:
            try:
                current_context = resolve_daily_scope_account_context(
                    ledger=ledger, scheduler=scheduler, snapshot_store=snapshot_store,
                    root_spec=root_spec, reading=reading, trading_day=current_day.isoformat(),
                )
            except DailyScopeAccountError as exc:
                if exc.code != "DAILY_SCOPE_ACCOUNT_DAY_UNKNOWN":
                    raise
        bindings = set()
        if current_context is not None:
            bindings.add((current_context.scope.policy.policy_id,
                          current_context.scope.calendar_id))
        for order in state["orders"].values():
            terms = order["terms"]
            if terms.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING:
                bindings.add((terms["policy_id"], terms["calendar_id"]))
        for policy_id, calendar_id in sorted(bindings):
            candidates.update(daily_nav_candidate_days(
                state, policy=ledger.policies[policy_id], calendar_id=calendar_id,
                trading_days=tuple(ledger.calendars[calendar_id]), reading=reading,
            ))
        if current_context is None:
            candidates.discard(current_day.isoformat())
        if (canonical(ledger.snapshot()) != state_text
                or scheduler._read_verified()["head"] != head):
            raise DailyScopeAccountError("DAILY_SCOPE_ACCOUNT_CHANGED")
        return tuple(sorted(candidates, reverse=True))
