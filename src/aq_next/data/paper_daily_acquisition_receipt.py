"""Opaque live-acquisition receipts held by the original market owner.

No receipt is accepted from Snapshot JSON, a saved flag or a hash DTO. The
runtime source path issues this object only after original guarded SDK work,
DATA settlement and host clock checks. Receipts are process-local: a restarted
owner must acquire again, while the original immutable bytes stay unmodified.
This is provenance, not source-use permission, a model grant or Paper readiness.
"""
from __future__ import annotations

from contextlib import nullcontext
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
import hashlib
import re
import time
from typing import Any
from weakref import ReferenceType, ref


_TOKEN = object()


@dataclass(frozen=True, init=False)
class _DailySourceAcquisitionReceipt:
    _owner: Any
    _store: Any
    _lease: Any
    _issued_snapshot: ReferenceType = field(repr=False, compare=False)
    lifecycle_generation: Any
    content_hash: str
    snapshot_id: str
    revision_id: str
    scope: tuple[str, ...]
    binding_json: str
    rights_generation: int
    source_manifest_digest: str
    research_only: bool
    research_request_id: str | None
    _research_nonce: object = field(repr=False, compare=False)
    data_usage_ids: tuple[str, ...]
    financial_scope: tuple[str, ...]
    listing_scope: tuple[str, ...]
    listing_captures: tuple[Any, ...]
    listing_binding_json: str | None

    @classmethod
    def _issue(cls, owner, snapshot, guard, *, _token, research_only=False, research_request_id=None, research_nonce=None):
        from aq_next.data.paper_daily_acquisition import _DailySourceAttemptGuard
        from aq_next.data.paper_daily_source_consumer import _context
        from aq_next.providers.budgeted import BudgetRequestType, ReservationStatus
        from aq_next.persistence.ledger import canonical

        if _token is not _TOKEN or type(guard) is not _DailySourceAttemptGuard:
            _reject()
        runtime, spec, _state, _days, _reading = _context(owner)
        if (guard.owner is not owner or guard.runtime is not runtime
                or guard.store is not runtime._snapshot_store
                or guard.lease is not runtime.profile_lease or guard.closed is not True
                or guard.blockers or not guard.pending or guard.attempts < 2
                or snapshot.source_evidence_json is None):
            _reject()
        covered, usage_ids, financial_scope, listing_scope = set(), [], set(), set()
        for attempt in guard.pending:
            if attempt["settled"] is not True:
                _reject()
            reservation = attempt["capability"].store.reservation(
                attempt["capability"].grant_id, attempt["usage_id"],
            )
            if reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL:
                _reject()
            if reservation.status is ReservationStatus.SUCCEEDED:
                usage_ids.append(attempt["usage_id"])
                request = attempt["request"]
                if request.get("domain") == "MARKET" and request.get("operation") == "DAILY_HISTORY":
                    covered.add((request["instrument_id"], request["price_basis"]))
                if request.get("operation") == "LISTING_METADATA":
                    from aq_next.data.eastmoney_listing_dates import PROVIDER_ID, CONTRACT_ID

                    if (request.get("domain") != "MARKET" or request.get("price_basis") != "RAW"
                            or request.get("provider_id") != PROVIDER_ID
                            or request.get("provider_contract_id") != CONTRACT_ID):
                        _reject_listing()
                    listing_scope.add(request["instrument_id"])
                if request.get("domain") == "FINANCIAL":
                    from aq_next.data.observed_financials import PROVIDER_ID, SOURCE_RESPONSE_CONTRACT
                    from aq_next.data.personal_research_source import personal_source_policy
                    if personal_source_policy(owner) is not None:
                        from aq_next.data.baostock_observed_financials import PROVIDER_ID, SOURCE_RESPONSE_CONTRACT

                    if (request.get("provider_id") != PROVIDER_ID
                            or request.get("provider_contract_id") != SOURCE_RESPONSE_CONTRACT
                            or request.get("price_basis") != "FINANCIAL"
                            or request.get("operation") != "FETCH_FINANCIAL_REPORTS"):
                        _reject()
                    financial_scope.add(request["instrument_id"])
        if any((symbol, basis) not in covered for symbol in guard.instrument_ids
               for basis in ("RAW", "RESEARCH_ADJUSTED")):
            _reject()
        listing_captures = getattr(guard, "listing_captures", ())
        listing_binding_json = getattr(guard, "listing_binding_json", None)
        root_listing_binding_json = None
        if type(listing_captures) is not tuple:
            _reject_listing()
        if listing_captures or listing_scope or listing_binding_json is not None:
            from aq_next.data.eastmoney_listing_dates import ListingDateCapture
            from aq_next.data.paper_daily_listing_source import _current_listing_rights, daily_listing_source_binding
            from aq_next.data.personal_research_source import personal_source_policy

            if personal_source_policy(owner) is not None:
                from aq_next.data.official_listing_dates import OfficialListingDateCapture
                if listing_scope:
                    _reject_listing()  # An existing directory read is not a new wire call.
                ListingDateCapture = OfficialListingDateCapture
                for capture in listing_captures:
                    owner._daily_listing_provider.validate_capture(capture)
                listing_scope = {capture.instrument_id for capture in listing_captures}

            if (any(type(capture) is not ListingDateCapture for capture in listing_captures)
                    or tuple(capture.instrument_id for capture in listing_captures) != guard.instrument_ids
                    or listing_scope != set(guard.instrument_ids)
                    or listing_binding_json != canonical(daily_listing_source_binding(owner, spec))
                    or any(datetime.fromisoformat(capture.observed_at_end) > snapshot.knowledge_cutoff
                           for capture in listing_captures)):
                _reject_listing()
            _current_listing_rights(owner, spec, guard.instrument_ids)
            root_listing_binding_json = _root_listing_supplier_binding_json(owner, runtime)
        values = {
            "_owner": owner, "_store": runtime._snapshot_store, "_lease": runtime.profile_lease,
            "_issued_snapshot": ref(snapshot),
            "lifecycle_generation": runtime.profile_lease.lifecycle_generation,
            "content_hash": snapshot.content_hash, "snapshot_id": snapshot.snapshot_id,
            "revision_id": snapshot.revision_id, "scope": guard.instrument_ids,
            "binding_json": _root_supplier_binding_json(owner, runtime),
            "rights_generation": owner._qualification_source_rights_generation,
            "research_only": research_only,
            "research_request_id": research_request_id,
            "_research_nonce": research_nonce,
            "source_manifest_digest": hashlib.sha256(snapshot.source_evidence_json.encode("utf-8")).hexdigest(),
            "data_usage_ids": tuple(sorted(usage_ids)),
            "financial_scope": tuple(sorted(financial_scope)),
            "listing_scope": tuple(sorted(listing_scope)),
            "listing_captures": listing_captures,
            "listing_binding_json": root_listing_binding_json,
        }
        result = object.__new__(cls)
        for key, value in values.items():
            object.__setattr__(result, key, value)
        return result


def _reject():
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError("PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED")


def _root_supplier_binding_json(owner, runtime):
    """Bind capture provenance to the original Root supplier, not its reader."""
    from aq_next.data.paper_daily_source_consumer import daily_source_static_binding
    from aq_next.persistence.ledger import canonical

    # Callers first validate the currently selected spec through _context.
    # Scope views change what may be read, while the live wire capture remains
    # tied to the configured Root factory and configuration identity.
    if owner._runtime is not runtime:
        _reject()
    return canonical(daily_source_static_binding(owner, owner._runtime._daily_research_spec))


def _root_listing_supplier_binding_json(owner, runtime):
    """Bind listing captures to the original Root source, not a read scope."""
    from aq_next.data.paper_daily_listing_source import daily_listing_source_binding
    from aq_next.persistence.ledger import canonical

    # The acquisition guard and current listing rights validate the active
    # reader first. The receipt retains the independent Root supplier identity
    # so a later authorized reader can reuse the same captured public fact.
    if owner._runtime is not runtime:
        _reject_listing()
    return canonical(
        daily_listing_source_binding(owner, runtime._daily_research_spec)
    )


def _record_runtime_acquisition(
    owner, snapshot, guard, *, research_only=False, research_request_id=None, research_nonce=None,
    publication_context=None,
):
    """Called only by the exact original runtime-host acquisition path."""
    receipt = _DailySourceAcquisitionReceipt._issue(
        owner, snapshot, guard, _token=_TOKEN, research_only=research_only,
        research_request_id=research_request_id, research_nonce=research_nonce,
    )
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAcquisitionError

    code = "ANALYSIS_SOURCE_REFRESH_EXPIRED"

    def assert_publish_deadline():
        if time.monotonic() >= guard.deadline:
            guard.cancelled_code = code
            guard.blockers.add(code)
            raise AnalysisSnapshotAcquisitionError(code)

    # Keep the caller's control fence around publication only. Source reads
    # and evidence verification must leave operator controls available.
    publish = nullcontext if publication_context is None else publication_context
    with publish(), owner._daily_acquisition_lock:
        assert_publish_deadline()
        key = "research:" + snapshot.content_hash if research_only else snapshot.content_hash
        missing = object()
        previous = owner._daily_acquisition_receipts.get(key, missing)
        owner._daily_acquisition_receipts[key] = receipt
        try:
            # Keep publication atomic to receipt readers if the thread is
            # rescheduled across the deadline immediately after the insert.
            assert_publish_deadline()
        except AnalysisSnapshotAcquisitionError:
            if owner._daily_acquisition_receipts.get(key) is receipt:
                if previous is missing:
                    owner._daily_acquisition_receipts.pop(key, None)
                else:
                    owner._daily_acquisition_receipts[key] = previous
            raise
    return receipt


def _read_prepared_root_daily_snapshot(owner, *, application, resources, task, locator):
    """Read the exact still-issued Root capture; a checkpoint never issues trust."""
    from aq_next.daily_scope_source import _same_root_data, current_daily_scope_source_view
    from aq_next.data.paper_daily_market_data import PaperDailyMarketDataError, build_daily_open_bar
    from aq_next.data.paper_daily_risk_observation import _select_reference, _validate_calendar
    from aq_next.data.paper_daily_source_consumer import _context
    from aq_next.data.snapshots import PriceBasis, Snapshot, SourceOrigin
    from aq_next.persistence.ledger import ClockReading

    if locator.get("status") != "SAVED" or locator.get("source_kind") != "DAILY_MARKET_SNAPSHOT":
        return None
    if current_daily_scope_source_view(owner) is not None:
        _reject()
    key, original_id, cutoff, day = (
        locator.get(field) for field in ("snapshot_content_hash", "snapshot_id", "knowledge_cutoff", "market_input_day")
    )
    if (type(key) is not str or re.fullmatch(r"[0-9a-f]{64}", key) is None
            or type(original_id) is not str or not 1 <= len(original_id) <= 160
            or type(cutoff) is not str or not 1 <= len(cutoff) <= 64
            or type(day) is not str):
        _reject()
    try:
        locator_day = date.fromisoformat(day)
    except ValueError:
        _reject()
    if locator_day.isoformat() != day:
        _reject()
    # Same source request as the original no-argument Root snapshot resolver.
    # Never narrow to the one prepared NEWS symbol or extend past the Root.
    symbols = owner._validate_scoped_symbols(owner._request_symbols(None))
    instruments = tuple(sorted("CN." + symbol.split(".")[1] + "." + symbol.split(".")[0] for symbol in symbols))
    with owner._daily_acquisition_lock:
        receipt = owner._daily_acquisition_receipts.get(key)
    if receipt is None:
        return None  # e.g. a previously saved locator after process restart
    runtime, spec, _state, days, reading = _context(owner)
    lease = runtime.profile_lease
    if (runtime is not application._runtime or not _same_root_data(spec, application._spec)
            or resources.snapshot_store is not runtime._snapshot_store
            or type(receipt) is not _DailySourceAcquisitionReceipt
            or receipt._owner is not owner or receipt._store is not runtime._snapshot_store
            or receipt._lease is not lease or receipt.lifecycle_generation != lease.lifecycle_generation
            or receipt.rights_generation != owner._qualification_source_rights_generation
            or receipt.content_hash != key or receipt.snapshot_id != original_id
            or type(receipt._issued_snapshot) is not ReferenceType):
        _reject()
    snapshot = receipt._issued_snapshot()
    if (type(snapshot) is not Snapshot or snapshot.source.origin is not SourceOrigin.OBSERVED_FREE
            or snapshot.snapshot_id != original_id or snapshot.revision_id != receipt.revision_id
            or snapshot.content_hash != key or snapshot.knowledge_cutoff.isoformat() != cutoff):
        _reject()
    # Verify known objects even on a prospective benign miss. A mutated issued
    # object or stored file is not a reason to silently start another fetch.
    runtime._verify_issued_snapshot(snapshot)
    # The original import has already separated RAW and excluded rows first
    # known past its cutoff. A real stale day may miss; a date contradicting
    # these known bytes is not another opportunity to acquire.
    latest_raw_day = max((row.trade_date for row in snapshot.raw_prices), default=None)
    if (latest_raw_day != locator_day or not set(receipt.scope).issubset(instruments)
            or {row.instrument_id for row in snapshot.instruments} != set(receipt.scope)
            or validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=receipt.scope) is not receipt):
        _reject()

    def done(value):
        with owner._daily_acquisition_lock:
            if (owner._daily_acquisition_receipts.get(key) is not receipt
                    or receipt._issued_snapshot() is not snapshot
                    or receipt.lifecycle_generation != lease.lifecycle_generation
                    or receipt.rights_generation != owner._qualification_source_rights_generation):
                _reject()
        return value

    financial = tuple(item for item in instruments if item.startswith(("CN.SH.", "CN.SZ.")))
    # Even if stale by time, do not treat a known revoked listing/F10 binding
    # or changed directory observation as a normal cache miss.
    if receipt.listing_scope and validate_daily_listing_snapshot_acquisition(
            owner, snapshot, instrument_ids=receipt.listing_scope) is not receipt:
        _reject_listing()
    if receipt.financial_scope and validate_daily_financial_snapshot_acquisition(
            owner, snapshot, instrument_ids=receipt.financial_scope) is not receipt:
        _reject()
    if (receipt.scope != instruments or receipt.listing_scope != instruments
            or not set(financial).issubset(receipt.financial_scope)):
        return done(None)

    claim = ClockReading(datetime.fromisoformat(task.clock_lower), datetime.fromisoformat(task.clock_upper), task.clock_origin)
    calendar = _validate_calendar(days)
    if (reading.origin != claim.origin or reading.lower < claim.lower or reading.upper < claim.upper
            or reading.upper - reading.lower > timedelta(seconds=spec.schedule.max_clock_uncertainty_seconds)):
        _reject()
    reference, _ = _select_reference(calendar, claim)
    current_day, _ = _select_reference(calendar, reading)
    if (reference != current_day or day != reference
            or max(snapshot.knowledge_cutoff, snapshot.snapshot_at) > claim.lower):
        return done(None)
    for instrument_id in instruments:
        try:
            build_daily_open_bar(snapshot, instrument_id=instrument_id, trading_day=reference, observed_at=claim)
        except PaperDailyMarketDataError as exc:
            if exc.code != "DAILY_OPEN_RAW_BAR_UNAVAILABLE":
                raise
            return done(None)
    reference_date = date.fromisoformat(reference)
    adjusted = {row.instrument_id for row in snapshot.research_prices
                if row.trade_date == reference_date
                and row.basis is PriceBasis.RESEARCH_ADJUSTED and row.available_at <= snapshot.knowledge_cutoff}
    if not set(instruments).issubset(adjusted):
        return done(None)
    if financial:
        from aq_next.data.baostock_observed_financials import current_report_period

        period = current_report_period(reading.lower)
        actual = {row.instrument_id for row in snapshot.financials
                  if (row.period_end.year, (row.period_end.month + 2) // 3) == period
                  and row.available_at <= snapshot.knowledge_cutoff}
        if period != current_report_period(reading.upper) or not set(financial).issubset(actual):
            return done(None)
    news_cutoff, _news_binding = resources._personal_news_snapshot_cutoff(
        application=application, profile_lease=lease, instrument_ids=instruments,
    )
    if news_cutoff is not None and snapshot.knowledge_cutoff < news_cutoff:
        return done(None)
    final_runtime, final_spec, _, final_days, final_reading = _context(owner)
    final_day, _ = _select_reference(calendar, final_reading)
    if (final_runtime is not runtime or not _same_root_data(spec, final_spec) or final_days != days
            or final_reading.origin != reading.origin or final_reading.lower < reading.lower
            or final_reading.upper < reading.upper
            or final_reading.upper - final_reading.lower > timedelta(seconds=spec.schedule.max_clock_uncertainty_seconds)):
        _reject()
    if final_day != reference:
        return done(None)
    return done(snapshot)


def validate_daily_snapshot_acquisition(owner, snapshot, *, instrument_ids, research_only=False, research_rights=None):
    from aq_next.data.paper_daily_source_consumer import (
        _context, _current_rights, DAILY_FACTS_PURPOSE,
    )
    from aq_next.data.snapshots import Snapshot
    from aq_next.daily_scope_source import _PausedDailyResearchRights

    if (type(snapshot) is not Snapshot or type(research_only) is not bool
            or research_rights is not None and (not research_only or type(research_rights) is not _PausedDailyResearchRights)):
        _reject()
    runtime, spec, _state, _days, _reading = _context(owner)
    key = "research:" + snapshot.content_hash if research_only else snapshot.content_hash
    with owner._daily_acquisition_lock:
        receipt = owner._daily_acquisition_receipts.get(key)
    if (type(receipt) is not _DailySourceAcquisitionReceipt or receipt.research_only is not research_only
            or receipt._owner is not owner or receipt._store is not runtime._snapshot_store
            or receipt._lease is not runtime.profile_lease
            or receipt.lifecycle_generation != runtime.profile_lease.lifecycle_generation
            or receipt.content_hash != snapshot.content_hash or receipt.snapshot_id != snapshot.snapshot_id
            or receipt.revision_id != snapshot.revision_id
            or not set(instrument_ids).issubset(receipt.scope)
            or receipt.rights_generation != owner._qualification_source_rights_generation
            or receipt.binding_json != _root_supplier_binding_json(owner, runtime)
            or snapshot.source_evidence_json is None
            or receipt.source_manifest_digest != hashlib.sha256(snapshot.source_evidence_json.encode("utf-8")).hexdigest()):
        _reject()
    if research_rights is not None:
        if receipt._research_nonce is not research_rights._nonce:
            _reject()
        research_rights.require_request(owner, receipt.research_request_id, tuple(instrument_ids))
    elif receipt.research_request_id is not None:
        _reject()
    read_rights = _current_rights if research_rights is None else research_rights
    read_rights(owner, spec, instrument_ids, purpose=DAILY_FACTS_PURPOSE)
    read_rights(owner, spec, instrument_ids, purpose="MODEL_QUALIFICATION")
    return receipt


def validate_daily_financial_snapshot_acquisition(owner, snapshot, *, instrument_ids):
    """Also require actual succeeded DATA attempts for the F10 selection."""
    if (type(instrument_ids) is not tuple or not instrument_ids
            or any(type(item) is not str for item in instrument_ids)
            or tuple(sorted(set(instrument_ids))) != instrument_ids):
        _reject()
    receipt = validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=instrument_ids)
    if not set(instrument_ids).issubset(receipt.financial_scope):
        _reject()
    from aq_next.data.paper_daily_source_consumer import _context
    from aq_next.data.paper_daily_financial_source import _current_financial_rights

    _runtime, spec, _state, _days, _reading = _context(owner)
    _current_financial_rights(owner, spec, instrument_ids)
    return receipt


def _reject_listing():
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError("PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED")


def validate_daily_listing_snapshot_acquisition(owner, snapshot, *, instrument_ids):
    """Require actual succeeded listing DATA attempts in the opaque receipt."""
    from aq_next.data.paper_daily_listing_source import _current_listing_rights
    from aq_next.data.paper_daily_source_consumer import _context
    from aq_next.daily_scope_source import _manual_source_local_validation_scope

    with _manual_source_local_validation_scope(owner):
        if (type(instrument_ids) is not tuple or not instrument_ids
                or any(type(value) is not str for value in instrument_ids)
                or tuple(sorted(set(instrument_ids))) != instrument_ids):
            _reject_listing()
        receipt = validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=instrument_ids)
        runtime, spec, _state, _days, _reading = _context(owner)
        if (not set(instrument_ids).issubset(receipt.listing_scope)
                or receipt.listing_binding_json
                   != _root_listing_supplier_binding_json(owner, runtime)):
            _reject_listing()
        _current_listing_rights(owner, spec, instrument_ids)
        from aq_next.data.personal_research_source import personal_source_policy
        if personal_source_policy(owner) is not None:
            for capture in receipt.listing_captures:
                owner._daily_listing_provider.validate_capture(capture)
        return receipt
