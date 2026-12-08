"""Current listing metadata on original SOURCE, DATA and daily receipt owners.

No cold JSON or standalone reader can authorize a BUY. This module neither
issues grants nor changes listing-month policy, scope, PIT or trading status.
"""
from __future__ import annotations

from datetime import datetime
import re


def _reject(code):
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError(code)


def build_daily_listing_preflight(owner):
    """Admit only the fixed code/name/listing-date query for local age checks."""
    from aq_next.data.analysis_snapshot_acquisition import MAX_REQUEST_BYTES, _public
    from aq_next.data.eastmoney_listing_dates import CONTRACT_ID, PROVIDER_ID
    from aq_next.data.paper_daily_listing_source import (
        LISTING_SOURCE_USE_CONTRACT, _current_listing_rights, daily_listing_source_binding,
    )
    from aq_next.data.paper_daily_source_consumer import _context

    fields = {
        "provider_id", "provider_contract_id", "domain", "instrument_id", "price_basis",
        "operation", "daily_source_request_id", "daily_instrument_ids",
    }

    def preflight(request):
        encoded, checked = _public(request)
        scope = checked.get("daily_instrument_ids")
        if (len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES or set(checked) != fields
                or checked.get("provider_id") != PROVIDER_ID
                or checked.get("provider_contract_id") != CONTRACT_ID
                or checked.get("domain") != "MARKET" or checked.get("price_basis") != "RAW"
                or checked.get("operation") != "LISTING_METADATA"
                or type(scope) is not list or not 1 <= len(scope) <= 8
                or any(type(value) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", value) is None for value in scope)
                or scope != sorted(set(scope)) or checked.get("instrument_id") not in scope
                or type(checked.get("daily_source_request_id")) is not str
                or re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", checked["daily_source_request_id"]) is None):
            _reject("PAPER_DAILY_LISTING_REQUEST_INVALID")
        _runtime, spec, _state, _days, _reading = _context(owner)
        _current_listing_rights(owner, spec, tuple(scope))
        binding = daily_listing_source_binding(owner, spec)
        # RAW is the original DATA guard's structural price-basis enum. This
        # exact operation/contract uses metadata only and admits no RAW prices.
        return {
            "schema": "AQN-PAPER-DAILY-LISTING-ACQUISITION-SOURCE/1",
            "provider_id": PROVIDER_ID, "provider_contract_id": CONTRACT_ID,
            "source_use_contract_id": LISTING_SOURCE_USE_CONTRACT,
            "configuration_digest": spec.account_configuration_digest,
            "source_binding": binding,
            "source_rights_generation": owner._qualification_source_rights_generation,
            "fields": ["f57", "f58", "f189"],
            "use": "LOCAL_DAILY_LISTING_AGE_ONLY",
        }

    return preflight


def collect_daily_listing_facts(owner, guard):
    """Capture at most eight responses before the immutable snapshot cutoff."""
    from aq_next.data.eastmoney_listing_dates import CONTRACT_ID, PROVIDER_ID, ListingDateCapture
    from aq_next.data.paper_daily_listing_source import daily_listing_source_binding
    from aq_next.data.paper_daily_source_consumer import _context
    from aq_next.persistence.ledger import canonical

    runtime, spec, _state, _days, _reading = _context(owner)
    if guard.owner is not owner or guard.runtime is not runtime or guard.closed:
        _reject("PAPER_DAILY_LISTING_ACQUISITION_INVALID")
    binding_json = canonical(daily_listing_source_binding(owner, spec))
    provider = owner._daily_listing_provider
    from aq_next.data.personal_research_source import personal_source_policy

    if personal_source_policy(owner) is not None:
        from aq_next.data.official_listing_dates import OfficialListingDateProvider
        if type(provider) is not OfficialListingDateProvider:
            _reject("PAPER_DAILY_LISTING_WAITING_OBSERVATION")
        # Read original observed rows. No before_send, reservation or invented
        # DATA success: the settled daily receipt retains this separate proof.
        captures = []
        for instrument in guard.instrument_ids:
            guard.current()
            captures.append(provider.fetch(instrument))
        guard.assert_publishable()
        if canonical(daily_listing_source_binding(owner, spec)) != binding_json:
            _reject("PAPER_DAILY_LISTING_BINDING_CHANGED")
        for capture in captures:
            provider.validate_capture(capture)
        guard.listing_captures = tuple(captures)
        guard.listing_binding_json = binding_json
        return
    captures = []
    for instrument in guard.instrument_ids:
        guard.current()
        if canonical(daily_listing_source_binding(owner, spec)) != binding_json:
            _reject("PAPER_DAILY_LISTING_BINDING_CHANGED")
        request = {
            "provider_id": PROVIDER_ID, "provider_contract_id": CONTRACT_ID,
            "domain": "MARKET", "instrument_id": instrument,
            "price_basis": "RAW", "operation": "LISTING_METADATA",
        }
        with guard(request) as before_send:
            capture = provider.fetch(instrument, before_send=before_send)
            if type(capture) is not ListingDateCapture or capture.instrument_id != instrument:
                _reject("PAPER_DAILY_LISTING_ACQUISITION_INVALID")
            captures.append(capture)
    guard.assert_publishable()
    if canonical(daily_listing_source_binding(owner, spec)) != binding_json:
        _reject("PAPER_DAILY_LISTING_BINDING_CHANGED")
    # These are input facts. Only the original settled runtime receipt can
    # subsequently attest their actual acquisition; no receipt is issued here.
    guard.listing_captures = tuple(captures)
    guard.listing_binding_json = binding_json


def resolve_daily_listing_facts(owner, instrument_id, target_date, **binding):
    """Read an already-acquired fact; do not perform I/O during order commit."""
    from aq_next.data.paper_daily_acquisition_receipt import validate_daily_listing_snapshot_acquisition
    from aq_next.data.paper_daily_listing_source import _current_listing_rights, daily_listing_source_binding
    from aq_next.data.paper_daily_source_consumer import (
        _bound_daily_valuation_policy, _cold_snapshot, _context,
    )
    from aq_next.execution.daily_open_policy import daily_order_window
    from aq_next.persistence.ledger import canonical

    if set(binding) != {"policy", "reading", "knowledge_cutoff", "decision_at"}:
        _reject("PAPER_DAILY_LISTING_DECISION_BINDING_INVALID")
    runtime, spec, state, days, reading = _context(owner, reading=binding["reading"])
    _bound_daily_valuation_policy(runtime._ledger, spec.policy, binding["policy"])
    if type(instrument_id) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument_id) is None:
        _reject("PAPER_DAILY_LISTING_SCOPE_INVALID")
    try:
        cutoff = datetime.fromisoformat(binding["knowledge_cutoff"])
        if cutoff.tzinfo is None or cutoff > reading.lower:
            raise ValueError()
    except (TypeError, ValueError):
        _reject("PAPER_DAILY_LISTING_DECISION_BINDING_INVALID")
    daily_order_window(
        trading_days=days, target_date=target_date,
        knowledge_cutoff=binding["knowledge_cutoff"], decision_at=binding["decision_at"],
    )
    instruments = (instrument_id,)
    _current_listing_rights(owner, spec, instruments)
    current_scope_binding_json = canonical(daily_listing_source_binding(owner, spec))
    snapshot = _cold_snapshot(owner, spec, instruments, cutoff, require_listing=True)
    if snapshot is None:
        _reject("PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED")
    receipt = validate_daily_listing_snapshot_acquisition(owner, snapshot, instrument_ids=instruments)
    captures = [value for value in receipt.listing_captures if value.instrument_id == instrument_id]
    if len(captures) != 1:
        _reject("PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED")
    capture = captures[0]
    if datetime.fromisoformat(capture.observed_at_end) > cutoff:
        _reject("PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED")
    current_runtime, current_spec, current_state, _current_days, _current_reading = _context(
        owner, reading=reading,
    )
    _current_listing_rights(owner, current_spec, instruments)
    if (current_runtime is not runtime
            or canonical(daily_listing_source_binding(owner, current_spec)) != current_scope_binding_json
            or canonical(current_state) != canonical(state)
            or canonical(runtime._ledger.snapshot()) != canonical(state)):
        _reject("PAPER_DAILY_LISTING_CONTEXT_CHANGED")
    return capture.facts()
