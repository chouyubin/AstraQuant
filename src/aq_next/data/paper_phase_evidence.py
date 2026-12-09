"""Strict, non-authorizing SOURCE producer for A-share phase evidence.

This slice validates canonical request/manifest/evidence values and exposes a
closed, immutable empty production registry. It does not admit source owners;
source reads occur only through a catalog-gated original-owner path. The
private CONTROLLED helpers exist only for isolated mechanism tests and their
outputs can never qualify a normal production registry or product capability.
This module does not create clocks or receipt stores, assign financial
capacity, or emit Ledger events.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, fields
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, InvalidOperation
from enum import Enum
import hashlib
from functools import wraps
import json
import os
import re
import secrets
import sys
import threading
import weakref
from types import MappingProxyType, SimpleNamespace
from typing import Any, Callable, Iterator, Mapping

from aq_next.data.equity_disclosures import (
    DisclosureCoverageError,
    DisclosureEvidenceReceipt,
    DisclosureProviderContract,
    _canonical_json as _disclosure_canonical_json,
    _preflight_json_text as _disclosure_preflight_json_text,
)
from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    PriceEvidence,
    PriceKind,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
    SecurityStatus,
    validate_continuous_minute_bar,
)
from aq_next.persistence.ledger import (
    PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
    PAPER_CONTINUOUS_BAR_RULE_VERSION,
    PAPER_SIMULATION_REFERENCE_SECONDS,
    ClockReading,
    canonical_instrument_identity,
    is_trusted_ntp_origin,
)


# This is the original phase-source owner fence. Keep it across importlib.reload
# so old observations cannot survive a new module execution. It adds no runtime
# source owner or account state; the two static catalogs below remain the only
# source of identity and callbacks.
_PHASE_SOURCE_OWNER_STATE = globals().get("_PHASE_SOURCE_OWNER_STATE")
_PHASE_SOURCE_RELOAD_ACTIVE = _PHASE_SOURCE_OWNER_STATE is not None
_PHASE_SOURCE_RELOAD_THREAD_ID = threading.get_ident()
if _PHASE_SOURCE_OWNER_STATE is None:
    _PHASE_SOURCE_OWNER_STATE = SimpleNamespace(
        lock=threading.RLock(), nonce=None, generation=None, last_digest=None,
        observations={}, pin_depth={}, mutation_depth={}, revocation_depth={}, source_catalog=globals().get(
            "_AUDITED_PHASE_SOURCE_CATALOG",
        ), factory_catalog=globals().get(
            "_AUDITED_PHASE_SOURCE_FACTORY_CATALOG",
        ), revocation_generation=0, process_id=os.getpid(), healthy=True,
        reloading=False, initialized=False, reload_count=0,
        reload_failed=False, reload_abort_count=0,
        registry_class=None, registry_identity=None, pending_registry_class=None,
        class_identities={},
    )
else:
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "registry_class"):
        _PHASE_SOURCE_OWNER_STATE.registry_class = globals().get(
            "PhaseEvidenceProviderRegistry",
        )
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "registry_identity"):
        _PHASE_SOURCE_OWNER_STATE.registry_identity = globals().get(
            "_PRODUCTION_REGISTRY_ID",
        )
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "reload_failed"):
        _PHASE_SOURCE_OWNER_STATE.reload_failed = False
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "reload_abort_count"):
        _PHASE_SOURCE_OWNER_STATE.reload_abort_count = 0
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "pending_registry_class"):
        _PHASE_SOURCE_OWNER_STATE.pending_registry_class = None
    if not hasattr(_PHASE_SOURCE_OWNER_STATE, "class_identities"):
        _PHASE_SOURCE_OWNER_STATE.class_identities = {}
    _PHASE_SOURCE_OWNER_STATE.lock.acquire()
    try:
        if _PHASE_SOURCE_OWNER_STATE.process_id != os.getpid():
            raise RuntimeError("PHASE_SOURCE_OWNER_PROCESS_MISMATCH")
        if _PHASE_SOURCE_OWNER_STATE.pin_depth.get(_PHASE_SOURCE_RELOAD_THREAD_ID, 0):
            raise RuntimeError("PHASE_SOURCE_RELOAD_DURING_PIN")
        if _PHASE_SOURCE_OWNER_STATE.mutation_depth.get(_PHASE_SOURCE_RELOAD_THREAD_ID, 0):
            raise RuntimeError("PHASE_SOURCE_RELOAD_DURING_MUTATION")
        _PHASE_SOURCE_OWNER_STATE.reloading = True
    finally:
        _PHASE_SOURCE_OWNER_STATE.lock.release()


_PHASE_SOURCE_RELOAD_ORIGINAL_REGISTRY_CLASS = (
    _PHASE_SOURCE_OWNER_STATE.registry_class
    if _PHASE_SOURCE_RELOAD_ACTIVE else None
)
_PHASE_SOURCE_RELOAD_ORIGINAL_REGISTRY_IDENTITY = (
    _PHASE_SOURCE_OWNER_STATE.registry_identity
    if _PHASE_SOURCE_RELOAD_ACTIVE else None
)


def _phase_source_install_reload_abort_guard(
    state: object,
    original_registry_class: type | None,
    original_registry_identity: object | None,
) -> dict[str, object]:
    """Fail closed if a supported reload exits the module body with an error."""
    frame = sys._getframe(1)
    context: dict[str, object] = {
        "frame": frame,
        "global_trace": sys.gettrace(),
        "local_trace": frame.f_trace,
        "pending_exception": False,
        "armed": True,
    }
    previous_global_trace = context["global_trace"]
    module_globals = frame.f_globals

    def restore_trace() -> None:
        if not context["armed"]:
            return
        context["armed"] = False
        frame.f_trace = context["local_trace"]
        sys.settrace(previous_global_trace)
        module_globals["_PHASE_SOURCE_RELOAD_GUARD"] = None

    def abort_reload() -> None:
        try:
            state.lock.acquire()
            try:
                # These are owner-issued observation tickets. Drop their exact
                # issuance records and do not restore prior authority.
                state.observations.clear()
                state.nonce = None
                state.last_digest = None
                state.healthy = False
                state.reloading = False
                state.reload_failed = True
                state.reload_abort_count += 1
                state.pending_registry_class = None
                for name, original_class in tuple(
                    getattr(state, "class_identities", {}).items()
                ):
                    if (
                        type(name) is str
                        and type(original_class) is type
                        and original_class.__module__ == __name__
                    ):
                        module_globals[name] = original_class
                if original_registry_class is not None:
                    module_globals["PhaseEvidenceProviderRegistry"] = original_registry_class
                if original_registry_identity is not None:
                    module_globals["_PRODUCTION_REGISTRY_ID"] = original_registry_identity
            finally:
                state.lock.release()
        except BaseException:
            # Preserve the original module-body exception and keep the owner
            # unusable if cleanup itself encounters an unexpected failure.
            state.healthy = False
            state.reloading = False
            state.reload_failed = True
        finally:
            restore_trace()

    def local_trace(target_frame, event, argument):
        if event == "exception":
            context["pending_exception"] = True
        elif event == "line":
            # A module-local handler resumes with a line event and is not an
            # aborted execution.
            context["pending_exception"] = False

        previous_local_trace = context["local_trace"]
        if previous_local_trace is not None:
            try:
                context["local_trace"] = previous_local_trace(
                    target_frame, event, argument,
                )
            except BaseException:
                abort_reload()
                raise

        if event == "return":
            if context["pending_exception"]:
                abort_reload()
            else:
                restore_trace()
            return context["local_trace"]
        return local_trace

    def global_trace(target_frame, event, argument):
        if target_frame is frame:
            return local_trace
        if previous_global_trace is not None:
            return previous_global_trace(target_frame, event, argument)
        return None

    frame.f_trace = local_trace
    sys.settrace(global_trace)
    context["restore_trace"] = restore_trace
    context["abort_reload"] = abort_reload
    return context


def _phase_source_finish_reload_abort_guard() -> None:
    context = globals().get("_PHASE_SOURCE_RELOAD_GUARD")
    if type(context) is dict and context.get("armed") is True:
        restore_trace = context.get("restore_trace")
        if callable(restore_trace):
            restore_trace()


_PHASE_SOURCE_RELOAD_GUARD = None
if _PHASE_SOURCE_RELOAD_ACTIVE:
    _PHASE_SOURCE_RELOAD_GUARD = _phase_source_install_reload_abort_guard(
        _PHASE_SOURCE_OWNER_STATE,
        _PHASE_SOURCE_RELOAD_ORIGINAL_REGISTRY_CLASS,
        _PHASE_SOURCE_RELOAD_ORIGINAL_REGISTRY_IDENTITY,
    )


def _phase_source_class_layout_matches(original: type, replacement: type) -> bool:
    original_annotations = vars(original).get("__annotations__", {})
    replacement_annotations = vars(replacement).get("__annotations__", {})
    return (
        type(original) is type and type(replacement) is type
        and original.__module__ == replacement.__module__
        and original.__qualname__ == replacement.__qualname__
        and original.__bases__ == replacement.__bases__
        and vars(original).get("__slots__") == vars(replacement).get("__slots__")
        and tuple(original_annotations) == tuple(replacement_annotations)
    )


def _phase_source_preserve_class_identity(
    original: type, replacement: type,
) -> None:
    """Refresh class behavior in place while preserving existing instances."""
    if original is replacement:
        return
    if not _phase_source_class_layout_matches(original, replacement):
        raise RuntimeError("PHASE_CLASS_LAYOUT_CHANGED")

    structural_names = {
        "__bases__", "__base__", "__basicsize__", "__class__", "__classcell__",
        "__dictoffset__", "__dict__", "__flags__", "__itemsize__", "__mro__",
        "__module__", "__name__", "__qualname__", "__slots__", "__weakref__",
        "__weakrefoffset__",
    }
    raw_slots = vars(original).get("__slots__", ())
    slot_names = {raw_slots} if type(raw_slots) is str else set(raw_slots)
    replacement_members = vars(replacement)
    for name, value in replacement_members.items():
        if name not in structural_names and name not in slot_names:
            type.__setattr__(original, name, value)
    for name in tuple(vars(original)):
        if (
            name not in replacement_members
            and name not in structural_names
            and name not in slot_names
        ):
            type.__delattr__(original, name)


def _phase_source_registry_identity(replacement: type) -> type:
    """Retain a candidate class until the full module execution succeeds."""
    original = _PHASE_SOURCE_RELOAD_ORIGINAL_REGISTRY_CLASS
    if not _PHASE_SOURCE_RELOAD_ACTIVE or original is None:
        return replacement
    state = _PHASE_SOURCE_OWNER_STATE
    state.lock.acquire()
    try:
        state.pending_registry_class = replacement
        return original
    finally:
        state.lock.release()


PHASE_REQUEST_SCHEMA = "AQN-PAPER-PHASE-REQUEST/1"
PHASE_MANIFEST_SCHEMA = "AQN-PAPER-PHASE-MANIFEST/1"
PHASE_EVIDENCE_SCHEMA = "AQN-PAPER-PHASE-EVIDENCE/1"
PHASE_BASELINE_SCHEMA = "AQN-PAPER-PHASE-COUNTER-BASELINE/1"
PHYSICAL_OBSERVATIONS_SCHEMA = "AQN-PAPER-PHYSICAL-OBSERVATIONS/1"
PHASE_CONTRACT_ID = "AQN-PAPER-PHASE-EVIDENCE/1"
PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA = "AQN-PAPER-PHASE-COUNTER-CHAIN-OWNER-READ/11"
PHASE_COUNTER_CHAIN_LINK_SCHEMA = "AQN-PAPER-PHASE-COUNTER-CHAIN-LINK/10"
PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA = "AQN-PAPER-PHASE-COUNTER-CHAIN-OBSERVATION/4"
PHASE_COUNTER_CHAIN_GENERATION_SCOPE = "CURRENT_AND_PREDECESSOR_PAIR"
PHASE_ORDER_SELECTION_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER-SELECTION/11"
PHASE_ORDER_SELECTION_REQUEST_SCHEMA = "AQN-PAPER-PHASE-SELECTION/1"
PHASE_ORDER_SELECTION_CONTEXT_SCHEMA = "AQN-PAPER-PHASE-SELECTION-CONTEXT/1"
PHASE_ORDER_SELECTION_RESOLUTION_SCHEMA = "AQN-PAPER-PHASE-SELECTION-RESOLUTION/1"
PHASE_ORDER_SELECTION_RECEIPT_SCHEMA = "AQN-PAPER-PHASE-SELECTION/1"
PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA = "AQN-PAPER-PHASE-SELECTION-PREPARE/1"
PHASE_ORDER_SELECTION_PREPARED_CONTEXT_SCHEMA = "AQN-PAPER-PHASE-SELECTION-PREPARED-CONTEXT/1"
PHASE_ORDER_TERMINAL_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER-TERMINAL/13"
PHASE_ORDER_TERMINAL_V2_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER-TERMINAL/13.1"
PHASE_ORDER_TERMINAL_V2_FINALITY_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER-TERMINAL/13.2"
PHASE_ORDER_TERMINAL_REQUEST_SCHEMA = "AQN-PAPER-PHASE-TERMINAL-REQUEST/1"
PHASE_ORDER_TERMINAL_EVIDENCE_SCHEMA = "AQN-PAPER-PHASE-TERMINAL-EVIDENCE/1"
PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA = "AQN-PAPER-PHASE-TERMINAL-REQUEST/2"
PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA = "AQN-PAPER-PHASE-TERMINAL-EVIDENCE/2"
PAF_SESSION_FINALITY_SCHEMA = "AQN-PAPER-PAF-SESSION-FINALITY/1"
PAF_SESSION_FINALITY_V2_SCHEMA = "AQN-PAPER-PAF-SESSION-FINALITY/2"
AUTO_PHASE_ROUTE_POLICY_ID = "AQN-PAPER-AUTO-PHASE-ROUTE/1"
MANUAL_PHASE_ROUTE_POLICY_ID = "AQN-PAPER-MANUAL-PHASE-ROUTE/1"
EXCHANGE_RULE_VERSION = "CN-A-SHARE-2026-07-06"
PHASE_POOL_ID = "PAPER_PHASE_POOL@1"
CONTINUOUS_POOL_ID = "PAPER_MINUTE_PARTICIPATION@1"
PHYSICAL_ID_POLICY = "PAPER-PHYSICAL-PHASE-INTERVAL@1"
MAX_PHASE_JSON_BYTES = 16 * 1024 * 1024

_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
_DATE_RE = re.compile(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$")
_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,255}$")
_DECIMAL_RE = re.compile(r"^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")
_UTC = timezone.utc
_SHANGHAI = timezone(timedelta(hours=8))

_PHASE_SPEC = {
    "OPEN_AUCTION": {
        "order_kind": "LIMIT", "event_model": "DISCRETE_09:25",
        "evidence_schema_id": PHASE_EVIDENCE_SCHEMA,
        "source_evidence_contract_id": PHASE_CONTRACT_ID,
        "price_kind": "OPEN_AUCTION_MATCH", "volume_scope": "AUCTION_TOTAL_SHARE",
        "capacity_policy_id": PHASE_POOL_ID,
    },
    "CONTINUOUS": {
        "order_kind": "LIMIT", "event_model": "VERIFIED_60S_INTERVAL",
        "evidence_schema_id": "AQN-PAPER-MINUTE-BAR-SHARE/1",
        "source_evidence_contract_id": "AQN-PAPER-MINUTE-BAR-SHARE/1",
        "price_kind": "RAW_BAR_CLOSE", "volume_scope": "NONOVERLAP_60S_SHARE",
        "capacity_policy_id": CONTINUOUS_POOL_ID,
    },
    "CLOSE_AUCTION": {
        "order_kind": "LIMIT", "event_model": "DISCRETE_15:00",
        "evidence_schema_id": PHASE_EVIDENCE_SCHEMA,
        "source_evidence_contract_id": PHASE_CONTRACT_ID,
        "price_kind": "CLOSE_AUCTION_MATCH", "volume_scope": "AUCTION_TOTAL_SHARE",
        "capacity_policy_id": PHASE_POOL_ID,
    },
    "FIXED_PRICE_ACCEPTANCE": {
        "order_kind": "CLOSING_PRICE", "event_model": "SUBMISSION_ONLY",
        "evidence_schema_id": "AQN-PAPER-MARKET-CONTEXT/1",
        "source_evidence_contract_id": "AQN-PAPER-MARKET-CONTEXT/1",
        "price_kind": "NONE", "volume_scope": "NONE", "capacity_policy_id": "NONE",
    },
    "FIXED_PRICE_MATCH": {
        "order_kind": "CLOSING_PRICE", "event_model": "FIXED_PRICE_SESSION",
        "evidence_schema_id": PHASE_EVIDENCE_SCHEMA,
        "source_evidence_contract_id": PHASE_CONTRACT_ID,
        "price_kind": "OFFICIAL_CLOSE", "volume_scope": None,
        "capacity_policy_id": PHASE_POOL_ID,
    },
}
_PHASE_ORDER = tuple(_PHASE_SPEC)
_FIXED_VOLUME_SCOPES = frozenset({
    "FIXED_NONOVERLAP_INCREMENT_SHARE",
    "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
})
_ALLOWED_VOLUME_SCOPES = frozenset({
    "AUCTION_TOTAL_SHARE",
    "NONOVERLAP_60S_SHARE",
    *_FIXED_VOLUME_SCOPES,
    "NONE",
})
_EXCHANGE_INSTRUMENT_PREFIXES = (
    ("SSE", "CN.SH."),
    ("SZSE", "CN.SZ."),
    ("BSE", "CN.BJ."),
)


def _phase_exchange_for_instrument(canonical_instrument: str) -> str | None:
    for exchange, prefix in _EXCHANGE_INSTRUMENT_PREFIXES:
        if canonical_instrument.startswith(prefix):
            return exchange
    return None


_MANIFEST_KEYS = {
    "schema_id", "exchange_rule_version", "market_context_source_provider_contract_ids",
    "phases", "capacity", "commit_leeway_seconds",
}
_PHASE_ROW_KEYS = {
    "phase_id", "order_kind", "event_model", "evidence_schema_id",
    "source_provider_contract_ids", "source_evidence_contract_id", "price_kind",
    "volume_scope", "capacity_policy_id",
}
_CAPACITY_KEYS = {
    "policy_id", "participation_rate", "rounding", "allocation_order_id",
    "physical_identity_policy_id", "exchange_queue_priority_claim",
}
_REQUEST_FIELDS = (
    "schema_id", "order_id", "execution_policy_digest", "phase_id", "exchange",
    "instrument_id", "target_date", "order_kind", "accepted_at",
    "phase_opportunity_end_at", "knowledge_cutoff", "query_window_start",
    "query_window_end", "event_model", "required_volume_scope", "close_status_time",
    "requested_at",
)
_EVIDENCE_KEYS = {
    "schema_id", "outcome", "provider_id", "provider_contract_id", "issuer_id",
    "exchange", "instrument_id", "target_date", "phase_id", "request_digest",
    "source_record_id", "source_revision_id", "source_revision_parent_sha256",
    "raw_payload_sha256", "source_as_of", "publisher_available_at", "acquired_at",
    "available_at", "rights_evidence_id", "source_evidence_refs", "event", "coverage",
}
_BASELINE_KEYS = {
    "schema_id", "outcome", "provider_id", "provider_contract_id", "issuer_id",
    "exchange", "instrument_id", "target_date", "phase_id", "request_digest",
    "session_id", "source_record_id", "source_revision_id",
    "source_revision_parent_sha256", "raw_payload_sha256", "source_as_of",
    "publisher_available_at", "acquired_at", "available_at", "cumulative_shares",
    "unit", "rights_evidence_id", "source_evidence_refs",
}
_SOURCE_REF_KEYS = {
    "raw_artifact_ref", "issuer_mapping_ref", "revision_ledger_ref",
    "publisher_availability_ref", "rights_ref", "query_page_refs",
    "acquisition_pre_ref", "acquisition_post_ref",
}
_EVENT_KEYS = {"event_at", "interval_start", "interval_end", "price_evidence", "volume_evidence", "status_at_15_00"}
_PRICE_KEYS = {item.name for item in fields(PriceEvidence)}
_VOLUME_KEYS = {
    "quantity", "raw_value", "unit", "scope_kind", "scope_start", "scope_end",
    "source_record_id", "source_as_of", "available_at", "counter",
}
_COUNTER_KEYS = {
    "session_id", "previous_observation_id", "previous_revision_id", "previous_raw_value",
    "previous_raw_payload_sha256", "previous_source_as_of",
    "previous_publisher_available_at", "previous_acquired_at",
}
_COVERAGE_KEYS = {
    "coverage_start", "coverage_end", "complete", "page_count", "cursor_chain_sha256",
    "revision_ledger_through", "publisher_available_at",
}
_SECURITY_KEYS = {item.name for item in fields(SecurityMarketEvidence)}
_ACQUISITION_RECEIPT_KEYS = {"query_digest", "lower", "upper", "origin"}
_PHYSICAL_SET_KEYS = {
    "instrument_id", "target_date", "phase_id", "observations", "complete",
    "reader_revision_digest",
}

if _PHASE_SOURCE_RELOAD_ACTIVE:
    if _PHASE_SOURCE_OWNER_STATE.source_catalog or _PHASE_SOURCE_OWNER_STATE.factory_catalog:
        _PHASE_SOURCE_OWNER_STATE.revocation_generation += 1
    # The pre-Stage22 module body rebuilt both fixed production catalogs as
    # empty MappingProxyType instances on reload. Preserve that revocation
    # behavior while fencing it and invalidating old observations.
    _PHASE_SOURCE_OWNER_STATE.source_catalog = MappingProxyType({})
    _PHASE_SOURCE_OWNER_STATE.factory_catalog = MappingProxyType({})
if _PHASE_SOURCE_OWNER_STATE.source_catalog is None:
    _PHASE_SOURCE_OWNER_STATE.source_catalog = MappingProxyType({})
if _PHASE_SOURCE_OWNER_STATE.factory_catalog is None:
    _PHASE_SOURCE_OWNER_STATE.factory_catalog = MappingProxyType({})
_AUDITED_PHASE_SOURCE_CATALOG: Mapping[type, object] = _PHASE_SOURCE_OWNER_STATE.source_catalog
# Production phase sources must be registered by their original, module-owned
# provider factory.  The catalogue holds only immutable factory/contract
# identities.  Per-profile owner, adapter, archive and lease objects are
# created after the exact live ProfileLease is supplied by Resources.
_AUDITED_PHASE_SOURCE_FACTORY_CATALOG: Mapping[str, object] = _PHASE_SOURCE_OWNER_STATE.factory_catalog
if _PHASE_SOURCE_OWNER_STATE.registry_identity is None:
    _PRODUCTION_REGISTRY_ID = object()
else:
    _PRODUCTION_REGISTRY_ID = _PHASE_SOURCE_OWNER_STATE.registry_identity
_CAPABILITY_TOKEN = object()
_COUNTER_CHAIN_CAPABILITY_TOKEN = object()
_COUNTER_CHAIN_COMMIT_FENCE_TOKEN = object()
_COUNTER_CHAIN_OBSERVATION_TOKEN = object()

_PHASE_COUNTER_CHAIN_OBSERVATION_FIELDS = (
    "schema_id", "evidence_class", "provider_contract_id", "request_digest",
    "previous_request_digest", "evidence_digest", "baseline_digest",
    "counter_chain_digest", "atomic_snapshot_receipt_digest",
    "source_archive_schema_id", "source_archive_sequence",
    "source_archive_digest", "source_archive_pair_digest",
    "rights_receipt_digest", "coverage_digest",
    "generation_scope",
    "source_generation", "rights_generation", "revocation_generation",
    "exchange", "instrument_id", "target_date", "phase_id", "session_id",
    "previous_source_record_id", "previous_source_revision_id",
    "previous_raw_payload_sha256", "previous_source_as_of",
    "previous_publisher_available_at", "previous_acquired_at",
    "previous_available_at", "current_source_record_id",
    "current_source_revision_id", "current_source_revision_parent_sha256",
    "current_raw_payload_sha256", "current_source_as_of",
    "current_publisher_available_at", "current_acquired_at",
    "current_available_at", "knowledge_cutoff", "event_at",
    "physical_identity", "physical_interval_start", "physical_interval_end",
    "previous_cumulative_shares", "current_cumulative_shares", "increment_shares",
)
_PHASE_ORDER_SELECTION_CAPABILITY_TOKEN = object()
_PHASE_ORDER_SELECTION_PREPARED_CONTEXT_TOKEN = object()
_PHASE_SELECTION_OWNER_STATE_TOKEN = object()
_PHASE_SELECTION_OWNER_BINDING_TOKEN = object()
_PHASE_SELECTION_CATALOG_ENTRY_TOKEN = object()
_PHASE_SELECTION_REGISTRY_FACTORY_TOKEN = object()
_CONTROLLED_PHASE_SELECTION_REGISTRY_TOKEN = object()
_PHASE_EVIDENCE_OWNER_STATE_TOKEN = object()
_PHASE_EVIDENCE_OWNER_BINDING_TOKEN = object()
_PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN = object()
_PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN = object()
_PHASE_SOURCE_FACTORY_RUNTIME_TOKEN = object()
_PHASE_SOURCE_ARCHIVE_CLOCK_ORIGIN = "WINDOWS_NTP_TIME_WINDOWS_COM@1"  # legacy label kept for diagnostics
_PHASE_EVIDENCE_CATALOG_ENTRY_TOKEN = object()
_PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN = object()
_CONTROLLED_PHASE_EVIDENCE_REGISTRY_TOKEN = object()
_PHASE_TERMINAL_CAPABILITY_TOKEN = object()
_PHASE_TERMINAL_V2_CAPABILITY_TOKEN = object()
_PHASE_TERMINAL_OWNER_VALIDATION_TOKEN = object()
_CONTROLLED_PHASE_TERMINAL_TOKEN = object()
_PHASE_RUNTIME_STATUS_TOKEN = object()
_PHASE_RUNTIME_OWNER_STATUS_TOKEN = object()
_PHYSICAL_SET_TOKEN = object()
_CONTROLLED_TEST_TOKEN = object()
_CONTROLLED_CAPABILITY_TOKEN = object()

_PHASE_SELECTION_IDS = frozenset({
    "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
})
_PHASE_SELECTION_ORDER_KIND = {
    "OPEN_AUCTION": "LIMIT",
    "CLOSE_AUCTION": "LIMIT",
    "FIXED_PRICE_MATCH": "CLOSING_PRICE",
}
_PHASE_SELECTION_REQUEST_FIELDS = (
    "schema_id", "selection_contract_id", "action_kind", "account_id",
    "order_id", "expected_ledger_version", "instrument_id", "target_date",
    "order_kind", "side", "position_effect", "quantity", "remaining_sellable",
    "limit_price", "candidate_phase_id", "policy_digest",
    "phase_manifest_digest", "acceptance_binding_digest",
)
_PHASE_SELECTION_PREPARATION_REQUEST_FIELDS = (
    "schema_id", "action_kind", "account_id", "order_id",
    "expected_ledger_version", "instrument_id", "target_date",
    "candidate_phase_id", "order_kind", "policy_digest",
    "phase_manifest_digest", "resources_scope_digest",
)
_PHASE_ORDER_TERMINAL_REQUEST_FIELDS = (
    "schema_id", "terminal_kind", "account_id", "order_id",
    "expected_ledger_version", "terms_digest", "execution_policy_digest",
    "phase_manifest_digest", "phase_request", "phase_evidence_digest",
    "accepted_at", "phase_accept_sequence", "remaining_quantity",
    "confirmed_fill_history_digest",
)
_PHASE_ORDER_TERMINAL_EVIDENCE_FIELDS = {
    "schema_id", "terminal_kind", "request_digest", "phase_request_digest",
    "phase_evidence_digest", "provider_id", "provider_contract_id", "issuer_id",
    "exchange", "instrument_id", "target_date", "phase_id", "source_record_id",
    "source_revision_id", "source_revision_parent_sha256", "raw_payload_sha256",
    "source_as_of", "publisher_available_at", "acquired_at", "available_at",
    "rights_evidence_id", "source_evidence_refs", "status_at_15_00",
    "session_finality",
}
_PHASE_ORDER_TERMINAL_REQUEST_V2_FIELDS = (
    "schema_id", "terminal_kind", "account_id", "order_id",
    "expected_ledger_version", "command_key_digest", "terms_digest",
    "execution_policy_digest", "phase_manifest_digest", "phase_id",
    "exchange", "instrument_id", "target_date", "accepted_at",
    "phase_accept_sequence", "accepted_quantity", "confirmed_filled_quantity",
    "remaining_quantity", "confirmed_fill_history_digest",
)
_PHASE_ORDER_TERMINAL_EVIDENCE_V2_FIELDS = {
    "schema_id", "terminal_kind", "request_digest", "provider_id",
    "provider_contract_id", "issuer_id", "exchange", "instrument_id",
    "target_date", "phase_id", "source_record_id", "source_revision_id",
    "source_revision_parent_sha256", "raw_payload_sha256", "source_as_of",
    "publisher_available_at", "acquired_at", "available_at",
    "rights_evidence_id", "source_evidence_refs", "status_at_15_00",
    "session_finality",
}
_PAF_SESSION_FINALITY_FIELDS = {
    "schema_id", "session_id", "finality_state", "coverage_start",
    "coverage_end", "complete", "no_more_events", "revision_ledger_through",
    "publisher_available_at", "finalized_at", "event_set_digest",
}
_PAF_SESSION_FINALITY_V2_FIELDS = {
    "schema_id", "session_id", "finality_state", "coverage_start",
    "coverage_end", "coverage_end_inclusive", "endpoint_event_semantics",
    "complete", "no_more_events", "revision_ledger_through",
    "revision_ledger_through_inclusive", "publisher_available_at",
    "finalized_at", "event_set_digest", "event_set_ref", "event_identities",
}
_PAF_FINALITY_EVENT_IDENTITY_FIELDS = {"event_fingerprint", "event_at"}
_PHASE_SELECTION_CONTEXT_TYPES = frozenset({
    ClockReading, CalendarEvidence, MarketContext, PriceEvidence,
    PriceRegimeEvidence, SecurityMarketEvidence,
})


class PhaseEvidenceError(ValueError):
    """Stable, non-secret validation error for the phase evidence contract."""

    def __init__(self, code: str, location: str = "phase") -> None:
        self.code = code
        self.location = location
        ValueError.__init__(self, f"{code} at {location}")


def _fail(code: str, location: str) -> None:
    raise PhaseEvidenceError(code, location)


@contextmanager
def _phase_source_owner_lock():
    """Use the persistent original-owner fence for source catalog state."""
    state = _PHASE_SOURCE_OWNER_STATE
    if state.process_id != os.getpid():
        _fail("PHASE_SOURCE_OWNER_PROCESS_MISMATCH", "owner")
    state.lock.acquire()
    try:
        if state.process_id != os.getpid():
            _fail("PHASE_SOURCE_OWNER_PROCESS_MISMATCH", "owner")
        if not state.healthy:
            _fail("PHASE_SOURCE_OWNER_STATE_UNAVAILABLE", "owner")
        if state.reloading:
            _fail("PHASE_SOURCE_OWNER_RELOADING", "owner")
        yield state
    finally:
        state.lock.release()


def _phase_source_owner_fenced(function):
    """Fence original catalog qualification before it builds a runtime owner."""
    @wraps(function)
    def wrapped(*args, **kwargs):
        with _phase_source_owner_lock() as state:
            if state.mutation_depth.get(threading.get_ident(), 0):
                _fail("PHASE_SOURCE_OWNER_MUTATION_IN_PROGRESS", "owner.catalog")
            return function(*args, **kwargs)
    return wrapped


def _phase_source_revocation_fenced(function):
    """Serialize original Registry denial paths with a prospective source pin."""
    @wraps(function)
    def wrapped(*args, **kwargs):
        thread_id = threading.get_ident()
        with _phase_source_owner_lock() as state:
            if state.pin_depth.get(thread_id, 0):
                _fail("PHASE_SOURCE_GENERATION_PIN_HELD", "owner.revocation")
            if state.mutation_depth.get(thread_id, 0):
                _fail("PHASE_SOURCE_OWNER_MUTATION_IN_PROGRESS", "owner.revocation")
            registry = args[0] if args else None
            before = _phase_source_registry_revocation_snapshot(registry)
            depth = state.revocation_depth.get(thread_id, 0)
            outermost = depth == 0
            state.revocation_depth[thread_id] = depth + 1
            try:
                return function(*args, **kwargs)
            finally:
                remaining = state.revocation_depth.get(thread_id, 0)
                if remaining <= 1:
                    state.revocation_depth.pop(thread_id, None)
                else:
                    state.revocation_depth[thread_id] = remaining - 1
                if outermost and before is not None:
                    after = _phase_source_registry_revocation_snapshot(registry)
                    if after != before:
                        state.revocation_generation += 1
                        if state.generation is not None:
                            state.generation += 1
                        try:
                            state.last_digest = _phase_source_state_digest_locked()
                        except Exception:
                            state.healthy = False
                            raise
    return wrapped


def _phase_source_registry_revocation_snapshot(registry: object):
    registry_type = globals().get("PhaseEvidenceProviderRegistry")
    if (
        registry_type is None or type(registry) is not registry_type
        or registry._identity is not _PRODUCTION_REGISTRY_ID
    ):
        return None
    snapshot: list[tuple[str, int, int]] = []
    for name in (
        "_revoked_prepared_contexts", "_revoked_selection_capabilities",
        "_revoked_phase_evidence_capabilities", "_revoked_phase_terminal_capabilities",
        "_revoked_phase_terminal_v2_capabilities", "_revoked_phase_counter_chain_capabilities",
    ):
        values = getattr(registry, name)
        if type(values) is not dict:
            _fail("PHASE_SOURCE_OWNER_STATE_UNAVAILABLE", "owner.revocation")
        snapshot.extend((name, key, id(value)) for key, value in values.items())
    return tuple(sorted(snapshot))


def _exact_object(value: Any, expected: set[str], location: str) -> dict[str, Any]:
    if type(value) is not dict:
        _fail("PHASE_STRUCTURE_INVALID", location)
    missing = expected - set(value)
    unknown = set(value) - expected
    if missing or unknown:
        _fail("PHASE_STRUCTURE_INVALID", location)
    return value


def _text(value: Any, location: str, *, max_length: int = 256) -> str:
    if type(value) is not str or not value or value != value.strip() or len(value) > max_length:
        _fail("PHASE_STRING_INVALID", location)
    try:
        value.encode("utf-8", errors="strict")
    except UnicodeEncodeError:
        _fail("PHASE_STRING_INVALID", location)
    return value


def _identifier(value: Any, location: str) -> str:
    text = _text(value, location)
    if _ID_RE.fullmatch(text) is None or ".." in text or "://" in text or text.startswith(("/", "\\")):
        _fail("PHASE_IDENTIFIER_INVALID", location)
    if re.match(r"^[A-Za-z]:", text) or "\\" in text:
        _fail("PHASE_IDENTIFIER_INVALID", location)
    return text


def _digest(value: Any, location: str) -> str:
    if type(value) is not str or _SHA256_RE.fullmatch(value) is None:
        _fail("PHASE_DIGEST_INVALID", location)
    return value


def _date(value: Any, location: str) -> date:
    if type(value) is not str or len(value) != 10 or _DATE_RE.fullmatch(value) is None:
        _fail("PHASE_DATE_INVALID", location)
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _fail("PHASE_DATE_INVALID", location)
    if parsed.isoformat() != value:
        _fail("PHASE_DATE_INVALID", location)
    return parsed


def _instant(value: Any, location: str) -> datetime:
    if type(value) is not str or not value or len(value) > 64:
        _fail("PHASE_INSTANT_INVALID", location)
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
    except ValueError:
        _fail("PHASE_INSTANT_INVALID", location)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        _fail("PHASE_INSTANT_INVALID", location)
    return parsed.astimezone(_UTC)


def _instant_text(value: datetime) -> str:
    return value.astimezone(_UTC).isoformat().replace("+00:00", "Z")


def _decimal(value: Any, location: str, *, positive: bool = False) -> Decimal:
    if type(value) is not str or len(value) > 128 or _DECIMAL_RE.fullmatch(value) is None:
        _fail("PHASE_DECIMAL_INVALID", location)
    try:
        parsed = Decimal(value)
    except InvalidOperation:
        _fail("PHASE_DECIMAL_INVALID", location)
    if not parsed.is_finite() or (positive and parsed <= 0) or format(parsed, "f") != value:
        _fail("PHASE_DECIMAL_INVALID", location)
    return parsed


def _strict_int(value: Any, location: str, *, minimum: int = 0) -> int:
    if type(value) is not int or value < minimum:
        _fail("PHASE_INTEGER_INVALID", location)
    return value


def _safe_reference(value: Any, location: str) -> str:
    return _identifier(value, location)


def _sorted_ids(value: Any, location: str, *, allow_empty: bool = False) -> tuple[str, ...]:
    if type(value) not in {list, tuple}:
        _fail("PHASE_ID_LIST_INVALID", location)
    items = tuple(_identifier(item, f"{location}[{index}]") for index, item in enumerate(value))
    if not allow_empty and not items:
        _fail("PHASE_ID_LIST_INVALID", location)
    if tuple(sorted(set(items))) != items:
        _fail("PHASE_ID_LIST_INVALID", location)
    return items


def _reject_non_json(value: Any, location: str = "value", active: set[int] | None = None) -> None:
    active = set() if active is None else active
    kind = type(value)
    if value is None or kind in {str, bool, int}:
        return
    if kind is float:
        _fail("PHASE_JSON_VALUE_INVALID", location)
    if kind not in {dict, list, tuple}:
        _fail("PHASE_JSON_VALUE_INVALID", location)
    identity = id(value)
    if identity in active:
        _fail("PHASE_JSON_VALUE_INVALID", location)
    active.add(identity)
    try:
        if kind is dict:
            for key, child in value.items():
                if type(key) is not str:
                    _fail("PHASE_JSON_VALUE_INVALID", location)
                _reject_non_json(key, f"{location}.<key>", active)
                _reject_non_json(child, f"{location}.{key}", active)
        else:
            for index, child in enumerate(value):
                _reject_non_json(child, f"{location}[{index}]", active)
    finally:
        active.remove(identity)


def _canonical(value: Any, location: str = "value") -> str:
    _reject_non_json(value, location)
    try:
        encoded = _disclosure_canonical_json(value)
    except DisclosureCoverageError as exc:
        code = "PHASE_INPUT_LIMIT_EXCEEDED" if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED" else "PHASE_JSON_VALUE_INVALID"
        raise PhaseEvidenceError(code, location) from exc
    except (TypeError, ValueError, RecursionError) as exc:
        raise PhaseEvidenceError("PHASE_JSON_VALUE_INVALID", location) from exc
    if len(encoded.encode("utf-8")) > MAX_PHASE_JSON_BYTES:
        _fail("PHASE_INPUT_LIMIT_EXCEEDED", location)
    return encoded


class _DuplicateJSONKey(ValueError):
    pass


def _parse_canonical_json(raw: str | bytes, location: str = "json") -> dict[str, Any]:
    if type(raw) is bytes:
        if len(raw) > MAX_PHASE_JSON_BYTES:
            _fail("PHASE_INPUT_LIMIT_EXCEEDED", location)
        try:
            text = raw.decode("utf-8", errors="strict")
        except UnicodeDecodeError:
            _fail("PHASE_JSON_ENCODING_INVALID", location)
    elif type(raw) is str:
        try:
            if len(raw.encode("utf-8", errors="strict")) > MAX_PHASE_JSON_BYTES:
                _fail("PHASE_INPUT_LIMIT_EXCEEDED", location)
        except UnicodeEncodeError:
            _fail("PHASE_JSON_ENCODING_INVALID", location)
        text = raw
    else:
        _fail("PHASE_JSON_ENCODING_INVALID", location)
    try:
        _disclosure_preflight_json_text(text, MAX_PHASE_JSON_BYTES, location)
    except DisclosureCoverageError as exc:
        code = "PHASE_INPUT_LIMIT_EXCEEDED" if exc.code == "DISCLOSURE_INPUT_LIMIT_EXCEEDED" else "PHASE_JSON_VALUE_INVALID"
        raise PhaseEvidenceError(code, location) from exc

    def pairs(items: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in items:
            if key in result:
                raise _DuplicateJSONKey
            result[key] = value
        return result

    def reject_float(_: str) -> Any:
        raise PhaseEvidenceError("PHASE_JSON_VALUE_INVALID", location)

    try:
        value = json.loads(text, object_pairs_hook=pairs, parse_float=reject_float, parse_constant=reject_float)
    except _DuplicateJSONKey as exc:
        raise PhaseEvidenceError("PHASE_JSON_DUPLICATE_KEY", location) from exc
    except PhaseEvidenceError:
        raise
    except (json.JSONDecodeError, RecursionError, TypeError, ValueError) as exc:
        raise PhaseEvidenceError("PHASE_JSON_INVALID", location) from exc
    if type(value) is not dict or _canonical(value, location) != text:
        _fail("PHASE_JSON_NOT_CANONICAL", location)
    return value


def _phase_request_dict(request: "PhaseEvidenceRequest") -> dict[str, Any]:
    if type(request) is not PhaseEvidenceRequest:
        _fail("PHASE_REQUEST_TYPE_INVALID", "request")
    if type(request.requested_at) is not ClockReading:
        _fail("PHASE_CLOCK_READING_INVALID", "request.requested_at")
    lower = request.requested_at.lower
    upper = request.requested_at.upper
    if type(lower) is not datetime or type(upper) is not datetime or lower.tzinfo is None or upper.tzinfo is None or lower.utcoffset() is None or upper.utcoffset() is None or lower > upper:
        _fail("PHASE_CLOCK_READING_INVALID", "request.requested_at")
    origin = _text(request.requested_at.origin, "request.requested_at.origin")
    result = {name: getattr(request, name) for name in _REQUEST_FIELDS if name != "requested_at"}
    result["requested_at"] = {"lower": _instant_text(lower), "upper": _instant_text(upper), "origin": origin}
    _exact_object(result, set(_REQUEST_FIELDS), "request")
    if result["schema_id"] != PHASE_REQUEST_SCHEMA:
        _fail("PHASE_REQUEST_SCHEMA_UNSUPPORTED", "request.schema_id")
    _identifier(result["order_id"], "request.order_id")
    _digest(result["execution_policy_digest"], "request.execution_policy_digest")
    phase_id = _text(result["phase_id"], "request.phase_id")
    if phase_id not in _PHASE_SPEC:
        _fail("PHASE_REQUEST_PHASE_INVALID", "request.phase_id")
    exchange = _text(result["exchange"], "request.exchange")
    if exchange not in {item[0] for item in _EXCHANGE_INSTRUMENT_PREFIXES}:
        _fail("PHASE_REQUEST_EXCHANGE_INVALID", "request.exchange")
    instrument = _text(result["instrument_id"], "request.instrument_id")
    canonical = canonical_instrument_identity(instrument)
    if type(canonical) is not str or canonical != instrument or _phase_exchange_for_instrument(canonical) is None:
        _fail("PHASE_REQUEST_INSTRUMENT_INVALID", "request.instrument_id")
    if exchange != _phase_exchange_for_instrument(canonical):
        _fail("PHASE_REQUEST_EXCHANGE_MISMATCH", "request.instrument_id")
    target = _date(result["target_date"], "request.target_date")
    spec = _PHASE_SPEC[phase_id]
    if exchange == "BSE" and spec["order_kind"] != "LIMIT":
        _fail("PHASE_REQUEST_EXCHANGE_UNSUPPORTED", "request.phase_id")
    if result["order_kind"] != spec["order_kind"] or result["event_model"] != spec["event_model"]:
        _fail("PHASE_REQUEST_TERMS_MISMATCH", "request")
    scope = result["required_volume_scope"]
    if phase_id == "FIXED_PRICE_MATCH":
        if type(scope) is not str or scope not in _FIXED_VOLUME_SCOPES:
            _fail("PHASE_REQUEST_SCOPE_INVALID", "request.required_volume_scope")
    elif type(scope) is not str or scope != spec["volume_scope"]:
        _fail("PHASE_REQUEST_SCOPE_INVALID", "request.required_volume_scope")
    timestamps = {}
    for name in ("accepted_at", "phase_opportunity_end_at", "knowledge_cutoff", "query_window_start", "query_window_end"):
        timestamps[name] = _instant(result[name], f"request.{name}")
    if timestamps["accepted_at"] > timestamps["phase_opportunity_end_at"]:
        _fail("PHASE_REQUEST_WINDOW_INVALID", "request.phase_opportunity_end_at")
    if timestamps["query_window_start"] >= timestamps["query_window_end"]:
        _fail("PHASE_REQUEST_WINDOW_INVALID", "request.query_window")
    if (
        timestamps["query_window_start"] < timestamps["accepted_at"]
        or timestamps["query_window_end"] > timestamps["phase_opportunity_end_at"]
        or timestamps["query_window_end"] > timestamps["knowledge_cutoff"]
    ):
        _fail("PHASE_REQUEST_WINDOW_INVALID", "request.query_window")
    request_lower = lower.astimezone(_UTC)
    request_upper = upper.astimezone(_UTC)
    if (
        request_lower.astimezone(_SHANGHAI).date() != target
        or request_upper.astimezone(_SHANGHAI).date() != target
    ):
        _fail("PHASE_EXECUTION_CLOCK_DATE_MISMATCH", "request.requested_at")
    if timestamps["knowledge_cutoff"] > request_lower:
        _fail("PHASE_EXECUTION_CUTOFF_UNBOUNDED", "request.knowledge_cutoff")
    for name in ("accepted_at", "phase_opportunity_end_at", "query_window_start", "query_window_end"):
        if timestamps[name].astimezone(_SHANGHAI).date() != target:
            _fail("PHASE_REQUEST_TARGET_DATE_MISMATCH", f"request.{name}")
    close_status_time = result["close_status_time"]
    if phase_id in {"FIXED_PRICE_ACCEPTANCE", "FIXED_PRICE_MATCH"}:
        expected_close = datetime.combine(target, time(15, 0), _SHANGHAI).astimezone(_UTC)
        if _instant(close_status_time, "request.close_status_time") != expected_close:
            _fail("PHASE_REQUEST_CLOSE_STATUS_TIME_INVALID", "request.close_status_time")
    elif close_status_time is not None:
        _fail("PHASE_REQUEST_CLOSE_STATUS_TIME_INVALID", "request.close_status_time")
    result["accepted_at"] = _instant_text(timestamps["accepted_at"])
    result["phase_opportunity_end_at"] = _instant_text(timestamps["phase_opportunity_end_at"])
    result["knowledge_cutoff"] = _instant_text(timestamps["knowledge_cutoff"])
    result["query_window_start"] = _instant_text(timestamps["query_window_start"])
    result["query_window_end"] = _instant_text(timestamps["query_window_end"])
    result["close_status_time"] = _instant_text(_instant(close_status_time, "request.close_status_time")) if close_status_time is not None else None
    _canonical(result, "request")
    return result


def _request_digest(request: "PhaseEvidenceRequest") -> str:
    return hashlib.sha256(_canonical(_phase_request_dict(request), "request").encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class PhaseEvidenceRequest:
    schema_id: str
    order_id: str
    execution_policy_digest: str
    phase_id: str
    exchange: str
    instrument_id: str
    target_date: str
    order_kind: str
    accepted_at: str
    phase_opportunity_end_at: str
    knowledge_cutoff: str
    query_window_start: str
    query_window_end: str
    event_model: str
    required_volume_scope: str
    close_status_time: str | None
    requested_at: ClockReading

    def __post_init__(self) -> None:
        _phase_request_dict(self)

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_canonical(_phase_request_dict(self), "request"))

    @property
    def request_digest(self) -> str:
        return _request_digest(self)


def _phase_order_selection_request_dict(request: "PhaseOrderSelectionRequest") -> dict[str, Any]:
    if type(request) is not PhaseOrderSelectionRequest:
        _fail("PHASE_SELECTION_REQUEST_TYPE_INVALID", "selection_request")
    result = {item.name: getattr(request, item.name) for item in fields(PhaseOrderSelectionRequest)}
    if tuple(result) != _PHASE_SELECTION_REQUEST_FIELDS:
        _fail("PHASE_SELECTION_REQUEST_SCHEMA_INVALID", "selection_request")
    if (
        result["schema_id"] != PHASE_ORDER_SELECTION_REQUEST_SCHEMA
        or result["selection_contract_id"] != PHASE_ORDER_SELECTION_CONTRACT_ID
    ):
        _fail("PHASE_SELECTION_REQUEST_SCHEMA_INVALID", "selection_request")
    if type(result["action_kind"]) is not str or result["action_kind"] not in {"MANUAL", "AUTOMATIC"}:
        _fail("PHASE_SELECTION_ACTION_INVALID", "selection_request.action_kind")
    for name in ("account_id", "order_id", "instrument_id"):
        _identifier(result[name], f"selection_request.{name}")
    instrument = canonical_instrument_identity(result["instrument_id"])
    if type(instrument) is not str or instrument != result["instrument_id"]:
        _fail("PHASE_SELECTION_INSTRUMENT_INVALID", "selection_request.instrument_id")
    _date(result["target_date"], "selection_request.target_date")
    _strict_int(result["expected_ledger_version"], "selection_request.expected_ledger_version")
    phase_id = result["candidate_phase_id"]
    if type(phase_id) is not str or phase_id not in _PHASE_SELECTION_IDS:
        _fail("PHASE_SELECTION_PHASE_NOT_REGISTERED", "selection_request.candidate_phase_id")
    if type(result["order_kind"]) is not str or result["order_kind"] != _PHASE_SELECTION_ORDER_KIND[phase_id]:
        _fail("PHASE_SELECTION_ORDER_KIND_MISMATCH", "selection_request.order_kind")
    if type(result["side"]) is not str or result["side"] not in {"BUY", "SELL"}:
        _fail("PHASE_SELECTION_SIDE_INVALID", "selection_request.side")
    expected_effect = "INCREASE" if result["side"] == "BUY" else "REDUCE"
    if result["position_effect"] != expected_effect:
        _fail("PHASE_SELECTION_SIDE_EFFECT_MISMATCH", "selection_request.position_effect")
    quantity = _strict_int(result["quantity"], "selection_request.quantity", minimum=1)
    remaining = _strict_int(result["remaining_sellable"], "selection_request.remaining_sellable")
    if result["side"] == "SELL" and quantity > remaining:
        _fail("PHASE_SELECTION_SELLABLE_QUANTITY_INVALID", "selection_request.remaining_sellable")
    _decimal(result["limit_price"], "selection_request.limit_price", positive=True)
    for name in ("policy_digest", "phase_manifest_digest", "acceptance_binding_digest"):
        _digest(result[name], f"selection_request.{name}")
    _canonical(result, "selection_request")
    return result


def _phase_order_selection_preparation_request_dict(
    request: "PhaseOrderSelectionPreparationRequest",
) -> dict[str, Any]:
    if type(request) is not PhaseOrderSelectionPreparationRequest:
        _fail("PHASE_SELECTION_PREPARATION_REQUEST_TYPE_INVALID", "selection_preparation_request")
    result = {
        item.name: getattr(request, item.name)
        for item in fields(PhaseOrderSelectionPreparationRequest)
    }
    if tuple(result) != _PHASE_SELECTION_PREPARATION_REQUEST_FIELDS:
        _fail("PHASE_SELECTION_PREPARATION_SCHEMA_INVALID", "selection_preparation_request")
    if result["schema_id"] != PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA:
        _fail("PHASE_SELECTION_PREPARATION_SCHEMA_INVALID", "selection_preparation_request.schema_id")
    if type(result["action_kind"]) is not str or result["action_kind"] not in {"MANUAL", "AUTOMATIC"}:
        _fail("PHASE_SELECTION_ACTION_INVALID", "selection_preparation_request.action_kind")
    for name in ("account_id", "order_id", "instrument_id"):
        _identifier(result[name], f"selection_preparation_request.{name}")
    instrument = canonical_instrument_identity(result["instrument_id"])
    if type(instrument) is not str or instrument != result["instrument_id"]:
        _fail("PHASE_SELECTION_INSTRUMENT_INVALID", "selection_preparation_request.instrument_id")
    _date(result["target_date"], "selection_preparation_request.target_date")
    _strict_int(result["expected_ledger_version"], "selection_preparation_request.expected_ledger_version")
    phase_id = result["candidate_phase_id"]
    if type(phase_id) is not str or phase_id not in _PHASE_SELECTION_IDS:
        _fail("PHASE_SELECTION_PHASE_NOT_REGISTERED", "selection_preparation_request.candidate_phase_id")
    if type(result["order_kind"]) is not str or result["order_kind"] != _PHASE_SELECTION_ORDER_KIND[phase_id]:
        _fail("PHASE_SELECTION_ORDER_KIND_MISMATCH", "selection_preparation_request.order_kind")
    for name in ("policy_digest", "phase_manifest_digest", "resources_scope_digest"):
        _digest(result[name], f"selection_preparation_request.{name}")
    _canonical(result, "selection_preparation_request")
    return result


@dataclass(frozen=True)
class PhaseOrderSelectionPreparationRequest:
    schema_id: str
    action_kind: str
    account_id: str
    order_id: str
    expected_ledger_version: int
    instrument_id: str
    target_date: str
    candidate_phase_id: str
    order_kind: str
    policy_digest: str
    phase_manifest_digest: str
    resources_scope_digest: str

    def __post_init__(self) -> None:
        _phase_order_selection_preparation_request_dict(self)

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_canonical(_phase_order_selection_preparation_request_dict(self), "selection_preparation_request"))

    @property
    def request_digest(self) -> str:
        return _sha(_canonical(_phase_order_selection_preparation_request_dict(self), "selection_preparation_request"))


@dataclass(frozen=True)
class PhaseOrderSelectionRequest:
    schema_id: str
    selection_contract_id: str
    action_kind: str
    account_id: str
    order_id: str
    expected_ledger_version: int
    instrument_id: str
    target_date: str
    order_kind: str
    side: str
    position_effect: str
    quantity: int
    remaining_sellable: int
    limit_price: str
    candidate_phase_id: str
    policy_digest: str
    phase_manifest_digest: str
    acceptance_binding_digest: str

    def __post_init__(self) -> None:
        _phase_order_selection_request_dict(self)

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_canonical(_phase_order_selection_request_dict(self), "selection_request"))

    @property
    def request_digest(self) -> str:
        return _sha(_canonical(_phase_order_selection_request_dict(self), "selection_request"))


def _selection_context_value(value: Any, location: str) -> Any:
    if value is None or type(value) in {str, bool, int}:
        return value
    if type(value) is Decimal:
        if not value.is_finite():
            _fail("PHASE_SELECTION_CONTEXT_VALUE_INVALID", location)
        return format(value, "f")
    if type(value) is datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            _fail("PHASE_SELECTION_CONTEXT_TIME_INVALID", location)
        return _instant_text(value)
    if type(value) is date:
        return value.isoformat()
    if isinstance(value, Enum):
        raw = value.value
        if type(raw) not in {str, int}:
            _fail("PHASE_SELECTION_CONTEXT_VALUE_INVALID", location)
        return raw
    if type(value) in _PHASE_SELECTION_CONTEXT_TYPES:
        return {
            item.name: _selection_context_value(getattr(value, item.name), f"{location}.{item.name}")
            for item in fields(type(value))
        }
    if type(value) in {tuple, list}:
        return [_selection_context_value(item, f"{location}[{index}]") for index, item in enumerate(value)]
    if type(value) is dict:
        if any(type(key) is not str for key in value):
            _fail("PHASE_SELECTION_CONTEXT_VALUE_INVALID", location)
        return {key: _selection_context_value(item, f"{location}.{key}") for key, item in value.items()}
    _fail("PHASE_SELECTION_CONTEXT_VALUE_INVALID", location)


def _selection_clock_local_bounds(clock: ClockReading, target_date: str) -> tuple[datetime, datetime]:
    if type(clock) is not ClockReading or type(clock.lower) is not datetime or type(clock.upper) is not datetime:
        _fail("PHASE_SELECTION_CLOCK_TYPE_INVALID", "selection_context.market_context.clock")
    if (
        clock.lower.tzinfo is None or clock.lower.utcoffset() is None
        or clock.upper.tzinfo is None or clock.upper.utcoffset() is None
        or clock.lower > clock.upper
    ):
        _fail("PHASE_SELECTION_CLOCK_INVALID", "selection_context.market_context.clock")
    target = _date(target_date, "selection_context.target_date")
    lower = clock.lower.astimezone(_SHANGHAI)
    upper = clock.upper.astimezone(_SHANGHAI)
    if lower.date() != target or upper.date() != target:
        _fail("PHASE_SELECTION_CLOCK_DATE_MISMATCH", "selection_context.market_context.clock")
    return lower, upper


@dataclass(frozen=True)
class PhaseOrderSelectionContext:
    schema_id: str
    request_digest: str
    market_context: MarketContext
    previous_close: PriceEvidence | None
    regime: PriceRegimeEvidence | None
    best_bid: PriceEvidence | None
    best_ask: PriceEvidence | None
    recent_trade: PriceEvidence | None
    official_close: PriceEvidence | None
    close_status_at_15_00: SecurityMarketEvidence | None
    source_context_digest: str
    source_use_rights_digest: str
    provider_contract_id: str
    owner_generation: int

    def __post_init__(self) -> None:
        if self.schema_id != PHASE_ORDER_SELECTION_CONTEXT_SCHEMA:
            _fail("PHASE_SELECTION_CONTEXT_SCHEMA_INVALID", "selection_context.schema_id")
        _digest(self.request_digest, "selection_context.request_digest")
        _digest(self.source_context_digest, "selection_context.source_context_digest")
        _digest(self.source_use_rights_digest, "selection_context.source_use_rights_digest")
        _identifier(self.provider_contract_id, "selection_context.provider_contract_id")
        _strict_int(self.owner_generation, "selection_context.owner_generation")
        if type(self.market_context) is not MarketContext:
            _fail("PHASE_SELECTION_MARKET_CONTEXT_TYPE_INVALID", "selection_context.market_context")
        market = self.market_context
        if (
            type(market.clock) is not ClockReading
            or type(market.calendar) is not CalendarEvidence
            or type(market.security) is not SecurityMarketEvidence
        ):
            _fail("PHASE_SELECTION_MARKET_CONTEXT_EVIDENCE_INVALID", "selection_context.market_context")
        instrument = canonical_instrument_identity(market.instrument_id)
        if type(instrument) is not str or instrument != market.instrument_id:
            _fail("PHASE_SELECTION_INSTRUMENT_INVALID", "selection_context.market_context.instrument_id")
        if market.calendar.target_date != market.target_date or market.security.target_date != market.target_date:
            _fail("PHASE_SELECTION_MARKET_CONTEXT_DATE_MISMATCH", "selection_context.market_context")
        _selection_clock_local_bounds(market.clock, market.target_date)
        for name in ("previous_close", "best_bid", "best_ask", "recent_trade", "official_close"):
            value = getattr(self, name)
            if value is not None and type(value) is not PriceEvidence:
                _fail("PHASE_SELECTION_PRICE_EVIDENCE_TYPE_INVALID", f"selection_context.{name}")
            if value is not None and (
                value.instrument_id != market.instrument_id or value.target_date != market.target_date
            ):
                _fail("PHASE_SELECTION_PRICE_EVIDENCE_BINDING_MISMATCH", f"selection_context.{name}")
        if self.regime is not None and type(self.regime) is not PriceRegimeEvidence:
            _fail("PHASE_SELECTION_REGIME_EVIDENCE_TYPE_INVALID", "selection_context.regime")
        if self.regime is not None and (
            self.regime.instrument_id != market.instrument_id or self.regime.target_date != market.target_date
        ):
            _fail("PHASE_SELECTION_REGIME_EVIDENCE_BINDING_MISMATCH", "selection_context.regime")
        if self.close_status_at_15_00 is not None:
            close_status = self.close_status_at_15_00
            if type(close_status) is not SecurityMarketEvidence:
                _fail("PHASE_SELECTION_CLOSE_STATUS_TYPE_INVALID", "selection_context.close_status_at_15_00")
            if close_status.instrument_id != market.instrument_id or close_status.target_date != market.target_date:
                _fail("PHASE_SELECTION_CLOSE_STATUS_BINDING_MISMATCH", "selection_context.close_status_at_15_00")
        _phase_order_selection_context_dict(self)

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_canonical(_phase_order_selection_context_dict(self), "selection_context"))

    @property
    def context_digest(self) -> str:
        return _sha(_canonical(_phase_order_selection_context_dict(self), "selection_context"))


@dataclass(frozen=True, init=False, repr=False)
class PhaseOrderSelectionPreparedContext:
    """Transient, non-trading source facts for one same-registry selection attempt."""

    context: PhaseOrderSelectionContext
    _preparation_request_digest: str
    _resources_scope_digest: str
    _provider_contract_id: str
    _registry_generation: int
    _source_generation: int
    _provider_generation: int
    _owner_generation: int
    _rights_generation: int
    _revocation_generation: int
    _calibration_generation: int
    _clock_binding_digest: str
    _valid_from: str
    _valid_until: str
    _registry: "PhaseEvidenceProviderRegistry"
    _preparation_request: PhaseOrderSelectionPreparationRequest
    _source_capability: "RegisteredPhaseSourceCapability"
    _owner_state: _PhaseSelectionOwnerState
    _handle: object

    def __init__(
        self, *, context: PhaseOrderSelectionContext,
        preparation_request: PhaseOrderSelectionPreparationRequest,
        resources_scope_digest: str, provider_contract_id: str,
        registry_generation: int, source_generation: int, provider_generation: int,
        owner_generation: int, rights_generation: int,
        revocation_generation: int, calibration_generation: int,
        clock_binding_digest: str, owner_state: _PhaseSelectionOwnerState,
        valid_from: str, valid_until: str,
        registry: "PhaseEvidenceProviderRegistry",
        source_capability: "RegisteredPhaseSourceCapability",
        handle: object, _token: object,
    ) -> None:
        if _token is not _PHASE_ORDER_SELECTION_PREPARED_CONTEXT_TOKEN:
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_CONSTRUCTOR_PRIVATE", "prepared_context")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._registry_generation != registry_generation
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability.registry_identity is not registry._identity
            or source_capability._registry is not registry
            or not registry._is_registered_selection_entry(source_capability._catalog_entry)
            or source_capability.provider_contract_id != provider_contract_id
            or type(owner_state) is not _PhaseSelectionOwnerState
        ):
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_NOT_REGISTERED", "prepared_context")
        if (
            type(context) is not PhaseOrderSelectionContext
            or type(preparation_request) is not PhaseOrderSelectionPreparationRequest
            or context.request_digest != preparation_request.request_digest
            or context.provider_contract_id != provider_contract_id
            or resources_scope_digest != preparation_request.resources_scope_digest
            or owner_state.preparation_request_digest != preparation_request.request_digest
            or owner_state.source_context_digest != context.source_context_digest
            or owner_state.resources_scope_digest != resources_scope_digest
            or owner_state.source_generation != source_generation
            or owner_state.provider_generation != provider_generation
            or owner_state.owner_generation != owner_generation
            or owner_state.rights_generation != rights_generation
            or owner_state.revocation_generation != revocation_generation
            or owner_state.calibration_generation != calibration_generation
            or owner_state.clock_binding_digest != clock_binding_digest
            or _phase_selection_clock_digest(context.market_context.clock) != owner_state.trusted_clock_digest
            or handle is None
        ):
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_BINDING_MISMATCH", "prepared_context")
        for name, value in (
            ("registry_generation", registry_generation),
            ("source_generation", source_generation),
            ("provider_generation", provider_generation),
            ("owner_generation", owner_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
            ("calibration_generation", calibration_generation),
        ):
            _strict_int(value, f"prepared_context.{name}")
            object.__setattr__(self, f"_{name}", value)
        start = _instant(valid_from, "prepared_context.valid_from")
        end = _instant(valid_until, "prepared_context.valid_until")
        if start >= end:
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_WINDOW_INVALID", "prepared_context")
        lower, upper = _selection_clock_local_bounds(
            context.market_context.clock, context.market_context.target_date,
        )
        if not (start <= lower.astimezone(_UTC) <= upper.astimezone(_UTC) < end):
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_WINDOW_INVALID", "prepared_context")
        object.__setattr__(self, "context", context)
        object.__setattr__(self, "_preparation_request_digest", preparation_request.request_digest)
        object.__setattr__(self, "_resources_scope_digest", _digest(resources_scope_digest, "prepared_context.resources_scope_digest"))
        object.__setattr__(self, "_provider_contract_id", _identifier(provider_contract_id, "prepared_context.provider_contract_id"))
        object.__setattr__(self, "_source_generation", source_generation)
        object.__setattr__(self, "_clock_binding_digest", _digest(clock_binding_digest, "prepared_context.clock_binding_digest"))
        object.__setattr__(self, "_valid_from", _instant_text(start))
        object.__setattr__(self, "_valid_until", _instant_text(end))
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_preparation_request", preparation_request)
        object.__setattr__(self, "_source_capability", source_capability)
        object.__setattr__(self, "_owner_state", owner_state)
        object.__setattr__(self, "_handle", handle)


def _selection_context_with_request_digest(
    context: PhaseOrderSelectionContext,
    request_digest: str,
) -> PhaseOrderSelectionContext:
    if type(context) is not PhaseOrderSelectionContext:
        _fail("PHASE_SELECTION_CONTEXT_TYPE_INVALID", "selection_context")
    _digest(request_digest, "selection_context.request_digest")
    return PhaseOrderSelectionContext(
        schema_id=context.schema_id,
        request_digest=request_digest,
        market_context=context.market_context,
        previous_close=context.previous_close,
        regime=context.regime,
        best_bid=context.best_bid,
        best_ask=context.best_ask,
        recent_trade=context.recent_trade,
        official_close=context.official_close,
        close_status_at_15_00=context.close_status_at_15_00,
        source_context_digest=context.source_context_digest,
        source_use_rights_digest=context.source_use_rights_digest,
        provider_contract_id=context.provider_contract_id,
        owner_generation=context.owner_generation,
    )


def _phase_order_selection_context_dict(context: PhaseOrderSelectionContext) -> dict[str, Any]:
    if type(context) is not PhaseOrderSelectionContext:
        _fail("PHASE_SELECTION_CONTEXT_TYPE_INVALID", "selection_context")
    return {
        item.name: _selection_context_value(getattr(context, item.name), f"selection_context.{item.name}")
        for item in fields(PhaseOrderSelectionContext)
    }


@dataclass(frozen=True, init=False, repr=False)
class QualifiedPhaseOrderSelectionCapability:
    request_digest: str
    context_digest: str
    source_context_digest: str
    source_use_rights_digest: str
    trusted_clock_digest: str
    policy_digest: str
    phase_manifest_digest: str
    acceptance_binding_digest: str
    provider_contract_id: str
    registry_generation: int
    source_generation: int
    provider_generation: int
    owner_generation: int
    rights_generation: int
    revocation_generation: int
    calibration_generation: int
    clock_binding_digest: str
    valid_from: str
    valid_until: str
    registry_identity: object
    _registry: "PhaseEvidenceProviderRegistry"
    _request: PhaseOrderSelectionRequest
    _source_capability: RegisteredPhaseSourceCapability
    _owner_state: _PhaseSelectionOwnerState

    def __init__(
        self, *, request: PhaseOrderSelectionRequest, context: PhaseOrderSelectionContext,
        trusted_clock_digest: str, provider_contract_id: str, registry_generation: int,
        source_generation: int, provider_generation: int, owner_generation: int,
        rights_generation: int, revocation_generation: int,
        calibration_generation: int, clock_binding_digest: str,
        owner_state: _PhaseSelectionOwnerState, valid_from: str, valid_until: str,
        registry: "PhaseEvidenceProviderRegistry", registry_identity: object,
        source_capability: RegisteredPhaseSourceCapability,
        _token: object,
    ) -> None:
        if _token is not _PHASE_ORDER_SELECTION_CAPABILITY_TOKEN:
            _fail("PHASE_SELECTION_CAPABILITY_CONSTRUCTOR_PRIVATE", "selection_capability")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not registry_identity
            or registry._registry_generation != registry_generation
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability.registry_identity is not registry_identity
            or source_capability._registry is not registry
            or not registry._is_registered_selection_entry(source_capability._catalog_entry)
            or source_capability.provider_contract_id != provider_contract_id
            or type(owner_state) is not _PhaseSelectionOwnerState
        ):
            _fail("PHASE_SELECTION_CAPABILITY_NOT_REGISTERED", "selection_capability")
        catalog_entry = source_capability._catalog_entry
        if not registry._is_registered_selection_entry(catalog_entry):
            _fail("PHASE_SELECTION_CAPABILITY_NOT_REGISTERED", "selection_capability")
        if type(request) is not PhaseOrderSelectionRequest or type(context) is not PhaseOrderSelectionContext:
            _fail("PHASE_SELECTION_CAPABILITY_BINDING_MISMATCH", "selection_capability")
        request_digest = request.request_digest
        context_digest = context.context_digest
        if request_digest != context.request_digest or context.provider_contract_id != provider_contract_id:
            _fail("PHASE_SELECTION_CAPABILITY_BINDING_MISMATCH", "selection_capability")
        _digest(trusted_clock_digest, "selection_capability.trusted_clock_digest")
        for name, value in (
            ("registry_generation", registry_generation), ("source_generation", source_generation),
            ("provider_generation", provider_generation),
            ("owner_generation", owner_generation), ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
            ("calibration_generation", calibration_generation),
        ):
            _strict_int(value, f"selection_capability.{name}")
        start = _instant(valid_from, "selection_capability.valid_from")
        end = _instant(valid_until, "selection_capability.valid_until")
        if start >= end:
            _fail("PHASE_SELECTION_CAPABILITY_WINDOW_INVALID", "selection_capability")
        for name, value in (
            ("request_digest", request_digest), ("context_digest", context_digest),
            ("source_context_digest", context.source_context_digest),
            ("source_use_rights_digest", context.source_use_rights_digest),
            ("policy_digest", request.policy_digest),
            ("phase_manifest_digest", request.phase_manifest_digest),
            ("acceptance_binding_digest", request.acceptance_binding_digest),
        ):
            _digest(value, f"selection_capability.{name}")
            object.__setattr__(self, name, value)
        for name, value in (
            ("registry_generation", registry_generation), ("source_generation", source_generation),
            ("provider_generation", provider_generation),
            ("owner_generation", owner_generation), ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
            ("calibration_generation", calibration_generation),
        ):
            object.__setattr__(self, name, value)
        object.__setattr__(self, "trusted_clock_digest", trusted_clock_digest)
        object.__setattr__(self, "clock_binding_digest", _digest(clock_binding_digest, "selection_capability.clock_binding_digest"))
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "selection_capability.provider_contract_id"))
        object.__setattr__(self, "valid_from", _instant_text(start))
        object.__setattr__(self, "valid_until", _instant_text(end))
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_request", request)
        object.__setattr__(self, "_source_capability", source_capability)
        object.__setattr__(self, "_owner_state", owner_state)


@dataclass(frozen=True)
class PhaseOrderSelectionResolution:
    status: str
    request_digest: str
    context: PhaseOrderSelectionContext | None
    capability: QualifiedPhaseOrderSelectionCapability | None
    code: str

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"QUALIFIED", "NOT_READY", "UNKNOWN"}:
            _fail("PHASE_SELECTION_RESOLUTION_STATUS_INVALID", "selection_resolution.status")
        _digest(self.request_digest, "selection_resolution.request_digest")
        if self.status == "QUALIFIED":
            if (
                type(self.context) is not PhaseOrderSelectionContext
                or type(self.capability) is not QualifiedPhaseOrderSelectionCapability
                or self.code != ""
                or self.context.request_digest != self.request_digest
                or self.capability.request_digest != self.request_digest
                or self.capability.context_digest != self.context.context_digest
            ):
                _fail("PHASE_SELECTION_RESOLUTION_SHAPE_INVALID", "selection_resolution")
        else:
            if self.context is not None or self.capability is not None:
                _fail("PHASE_SELECTION_RESOLUTION_SHAPE_INVALID", "selection_resolution")
            _identifier(self.code, "selection_resolution.code")


@dataclass(frozen=True)
class PhaseOrderRouteDecision:
    """Non-authorizing route result.  It never grants a source or Ledger capability."""

    status: str
    route_id: str | None
    order_kind: str | None
    policy_id: str
    code: str
    qualification: str = "PLANNING_ONLY"

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"ROUTE", "NOT_READY", "UNKNOWN"}:
            _fail("PHASE_ROUTE_DECISION_STATUS_INVALID", "route_decision.status")
        if self.qualification != "PLANNING_ONLY":
            _fail("PHASE_ROUTE_DECISION_UNQUALIFIED_ONLY", "route_decision.qualification")
        if type(self.policy_id) is not str or self.policy_id not in {AUTO_PHASE_ROUTE_POLICY_ID, MANUAL_PHASE_ROUTE_POLICY_ID}:
            _fail("PHASE_ROUTE_POLICY_INVALID", "route_decision.policy_id")
        if self.status == "ROUTE":
            if self.route_id not in {"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH", "CONTINUOUS_V8"}:
                _fail("PHASE_ROUTE_DECISION_INVALID", "route_decision.route_id")
            if self.order_kind not in {"LIMIT", "CLOSING_PRICE"}:
                _fail("PHASE_ROUTE_DECISION_INVALID", "route_decision.order_kind")
            _identifier(self.code, "route_decision.code")
        elif self.route_id is not None or self.order_kind is not None:
            _fail("PHASE_ROUTE_DECISION_INVALID", "route_decision")
        else:
            _identifier(self.code, "route_decision.code")


def _selection_route_result(
    policy_id: str, *, route_id: str | None = None, order_kind: str | None = None,
    status: str = "ROUTE", code: str = "PHASE_ROUTE_CANDIDATE_ONLY",
) -> PhaseOrderRouteDecision:
    return PhaseOrderRouteDecision(status, route_id, order_kind, policy_id, code)


def _clock_touches_fixed_price_end(lower: datetime, upper: datetime, target: date) -> bool:
    endpoint = datetime.combine(target, time(15, 30), _SHANGHAI)
    return lower <= endpoint <= upper


def _route_in_windows(
    lower: datetime, upper: datetime, target: date,
    windows: tuple[tuple[str, str, time, time], ...], policy_id: str,
) -> PhaseOrderRouteDecision:
    for route_id, order_kind, start_time, end_time in windows:
        start = datetime.combine(target, start_time, _SHANGHAI)
        end = datetime.combine(target, end_time, _SHANGHAI)
        if start <= lower and upper < end:
            return _selection_route_result(policy_id, route_id=route_id, order_kind=order_kind)
    if _clock_touches_fixed_price_end(lower, upper, target):
        return _selection_route_result(
            policy_id, status="UNKNOWN", code="FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED",
        )
    for _, _, start_time, end_time in windows:
        start = datetime.combine(target, start_time, _SHANGHAI)
        end = datetime.combine(target, end_time, _SHANGHAI)
        if lower < end and upper >= start:
            return _selection_route_result(policy_id, status="NOT_READY", code="CLOCK_PHASE_UNCERTAIN")
    return _selection_route_result(policy_id, status="NOT_READY", code="PHASE_ROUTE_NOT_ALLOWED_AT_TIME")


def plan_auto_phase_order_route(
    clock: ClockReading, *, target_date: str,
) -> PhaseOrderRouteDecision:
    """Return a local AUTO/1 route candidate from a wholly bounded clock.

    The result is planning-only.  It does not qualify the clock, manifest,
    source rights, security state, official close, order or Ledger admission.
    """
    lower, upper = _selection_clock_local_bounds(clock, target_date)
    target = _date(target_date, "route.target_date")
    return _route_in_windows(
        lower, upper, target, (
            ("OPEN_AUCTION", "LIMIT", time(9, 15), time(9, 25)),
            ("CONTINUOUS_V8", "LIMIT", time(9, 30), time(11, 30)),
            ("CONTINUOUS_V8", "LIMIT", time(13, 0), time(14, 57)),
            ("CLOSE_AUCTION", "LIMIT", time(14, 57), time(15, 0)),
            ("FIXED_PRICE_MATCH", "CLOSING_PRICE", time(15, 5), time(15, 30)),
        ), AUTO_PHASE_ROUTE_POLICY_ID,
    )


def plan_manual_phase_order_route(
    clock: ClockReading, *, target_date: str, instrument_id: str,
    order_kind: str, candidate_phase_id: str,
) -> PhaseOrderRouteDecision:
    """Return a MANUAL/1 candidate; the original owner must check all facts."""
    if type(order_kind) is not str or order_kind not in {"LIMIT", "CLOSING_PRICE"}:
        _fail("PHASE_SELECTION_ORDER_KIND_INVALID", "route.order_kind")
    if type(candidate_phase_id) is not str:
        _fail("PHASE_SELECTION_PHASE_NOT_REGISTERED", "route.candidate_phase_id")
    allowed = _PHASE_SELECTION_IDS | {"CONTINUOUS"}
    if candidate_phase_id not in allowed:
        _fail("PHASE_SELECTION_PHASE_NOT_REGISTERED", "route.candidate_phase_id")
    expected_kind = "CLOSING_PRICE" if candidate_phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
    if order_kind != expected_kind:
        _fail("PHASE_SELECTION_ORDER_KIND_MISMATCH", "route.order_kind")
    canonical = canonical_instrument_identity(instrument_id)
    if type(canonical) is not str or canonical != instrument_id or _phase_exchange_for_instrument(canonical) is None:
        _fail("PHASE_SELECTION_INSTRUMENT_INVALID", "route.instrument_id")
    exchange = _phase_exchange_for_instrument(canonical)
    if exchange == "BSE" and candidate_phase_id == "FIXED_PRICE_MATCH":
        _fail("PHASE_SELECTION_EXCHANGE_UNSUPPORTED", "route.candidate_phase_id")
    target = _date(target_date, "route.target_date")
    lower, upper = _selection_clock_local_bounds(clock, target_date)
    if candidate_phase_id == "FIXED_PRICE_MATCH":
        if exchange == "SSE":
            windows = (
                ("FIXED_PRICE_MATCH", "CLOSING_PRICE", time(9, 30), time(11, 30)),
                ("FIXED_PRICE_MATCH", "CLOSING_PRICE", time(13, 0), time(15, 30)),
            )
        else:
            windows = (
                ("FIXED_PRICE_MATCH", "CLOSING_PRICE", time(9, 15), time(11, 30)),
                ("FIXED_PRICE_MATCH", "CLOSING_PRICE", time(13, 0), time(15, 30)),
            )
        return _route_in_windows(lower, upper, target, windows, MANUAL_PHASE_ROUTE_POLICY_ID)
    if candidate_phase_id == "OPEN_AUCTION":
        windows = (("OPEN_AUCTION", "LIMIT", time(9, 15), time(9, 25)),)
    elif candidate_phase_id == "CLOSE_AUCTION":
        windows = (("CLOSE_AUCTION", "LIMIT", time(14, 57), time(15, 0)),)
    else:
        windows = (
            ("CONTINUOUS_V8", "LIMIT", time(9, 30), time(11, 30)),
            ("CONTINUOUS_V8", "LIMIT", time(13, 0), time(14, 57)),
        )
    return _route_in_windows(lower, upper, target, windows, MANUAL_PHASE_ROUTE_POLICY_ID)


@dataclass(frozen=True)
class PhaseEvidenceProviderContract:
    provider_id: str
    provider_contract_id: str
    adapter_type: type
    adapter: object
    exchanges: tuple[str, ...]
    phase_ids: tuple[str, ...]
    issuer_resolver_contract_id: str
    evidence_schema_id: str
    source_evidence_contract_id: str
    rights_contract_id: str
    revision_contract_id: str
    volume_semantics: tuple[str, ...]
    read_evidence: Callable[[PhaseEvidenceRequest], Mapping[str, object]]
    read_artifact: Callable[[str, str], bytes | None]
    acquisition_authority: object
    # /10 owner-read hook is descriptive unless an exact audited module-owned
    # catalog entry authorizes it. Public registries never call this callback.
    read_counter_chain: Callable[[PhaseEvidenceRequest], "PhaseCounterChainOwnerRead"] | None = None
    # V5 issuance consumes the original owner's one-call atomic current/pair
    # snapshot API. The legacy callback above remains parse-compatible for
    # staged callers, but is never an issuance fallback.
    counter_chain_snapshot_source: object | None = None
    # `/11.2.1` uses the same original owner callback before the final request
    # exists. Its exact input is the typed preparation request; the returned
    # context binds that request digest and may only be rebound to the final
    # `/11` digest by the same registry/owner without a second read.
    read_phase_selection_context: Callable[[PhaseOrderSelectionPreparationRequest], PhaseOrderSelectionContext] | None = None
    # `/13` is an owner-only terminal source read. It is never invoked unless
    # the exact original registry/catalog entry and private owner preflight
    # have already passed.
    read_phase_terminal_evidence: Callable[[PhaseOrderTerminalEvidenceRequest], Mapping[str, object]] | None = None
    # `/13.1` cold-start terminal proof is independent of a fresh-order `/1`
    # capability. This callback is likewise reachable only through the exact
    # audited original Registry entry and its private terminal owner.
    read_phase_terminal_evidence_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2"], Mapping[str, object]] | None = None

    def __post_init__(self) -> None:
        for name in (
            "provider_id", "provider_contract_id", "issuer_resolver_contract_id",
            "evidence_schema_id", "source_evidence_contract_id", "rights_contract_id",
            "revision_contract_id",
        ):
            _identifier(getattr(self, name), f"provider_contract.{name}")
        if type(self.adapter_type) is not type or type(self.adapter) is not self.adapter_type:
            _fail("PHASE_ADAPTER_TYPE_INVALID", "provider_contract.adapter")
        if type(self.exchanges) is not tuple or not self.exchanges or any(type(x) is not str for x in self.exchanges):
            _fail("PHASE_PROVIDER_EXCHANGES_INVALID", "provider_contract.exchanges")
        if tuple(sorted(set(self.exchanges))) != self.exchanges:
            _fail("PHASE_PROVIDER_EXCHANGES_INVALID", "provider_contract.exchanges")
        if any(x not in {"SSE", "SZSE", "BSE"} for x in self.exchanges):
            _fail("PHASE_PROVIDER_EXCHANGES_INVALID", "provider_contract.exchanges")
        if type(self.phase_ids) is not tuple or not self.phase_ids or any(type(x) is not str for x in self.phase_ids):
            _fail("PHASE_PROVIDER_PHASES_INVALID", "provider_contract.phase_ids")
        if tuple(sorted(set(self.phase_ids))) != self.phase_ids:
            _fail("PHASE_PROVIDER_PHASES_INVALID", "provider_contract.phase_ids")
        if any(x not in _PHASE_SPEC for x in self.phase_ids):
            _fail("PHASE_PROVIDER_PHASES_INVALID", "provider_contract.phase_ids")
        if "BSE" in self.exchanges and any(
            _PHASE_SPEC[phase_id]["order_kind"] != "LIMIT"
            for phase_id in self.phase_ids
        ):
            _fail("PHASE_PROVIDER_EXCHANGES_INVALID", "provider_contract.exchanges")
        if type(self.volume_semantics) is not tuple or any(type(x) is not str for x in self.volume_semantics):
            _fail("PHASE_PROVIDER_VOLUME_SEMANTICS_INVALID", "provider_contract.volume_semantics")
        if tuple(sorted(set(self.volume_semantics))) != self.volume_semantics:
            _fail("PHASE_PROVIDER_VOLUME_SEMANTICS_INVALID", "provider_contract.volume_semantics")
        if any(x not in _ALLOWED_VOLUME_SCOPES - {"NONE"} for x in self.volume_semantics):
            _fail("PHASE_PROVIDER_VOLUME_SEMANTICS_INVALID", "provider_contract.volume_semantics")
        if not callable(self.read_evidence) or not callable(self.read_artifact):
            _fail("PHASE_PROVIDER_READERS_INVALID", "provider_contract.readers")
        if self.read_counter_chain is not None and not callable(self.read_counter_chain):
            _fail("PHASE_COUNTER_CHAIN_OWNER_INVALID", "provider_contract.read_counter_chain")
        if self.read_phase_selection_context is not None and not callable(self.read_phase_selection_context):
            _fail("PHASE_SELECTION_CONTEXT_READER_INVALID", "provider_contract.read_phase_selection_context")
        if self.read_phase_terminal_evidence is not None and not callable(self.read_phase_terminal_evidence):
            _fail("PHASE_TERMINAL_EVIDENCE_READER_INVALID", "provider_contract.read_phase_terminal_evidence")
        if self.read_phase_terminal_evidence_v2 is not None and not callable(self.read_phase_terminal_evidence_v2):
            _fail("PHASE_TERMINAL_EVIDENCE_READER_INVALID", "provider_contract.read_phase_terminal_evidence_v2")


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSelectionOwnerState:
    """Private exact-owner snapshot used by the conditional `/11` path.

    Instances are created only by code bound to an admitted source owner (or
    by the isolated CONTROLLED test fixture).  Caller-provided provider
    descriptors cannot construct or register one.
    """

    status: str
    code: str
    preparation_request_digest: str
    owner_identity: object
    resources_owner_identity: object
    clock_owner_identity: object
    configuration_digest: str
    resources_scope_digest: str
    policy_digest: str
    phase_manifest_digest: str
    source_use_rights_digest: str
    source_context_digest: str | None
    clock: ClockReading
    trusted_clock_digest: str
    clock_binding_digest: str
    calibration_generation: int
    source_generation: int
    provider_generation: int
    owner_generation: int
    rights_generation: int
    revocation_generation: int
    valid_from: str
    valid_until: str
    _controlled: bool

    def __init__(
        self, *, preparation_request_digest: str,
        owner_identity: object, resources_owner_identity: object,
        clock_owner_identity: object, configuration_digest: str,
        resources_scope_digest: str, policy_digest: str,
        phase_manifest_digest: str, source_use_rights_digest: str,
        source_context_digest: str | None, clock: ClockReading,
        trusted_clock_digest: str, clock_binding_digest: str,
        calibration_generation: int, source_generation: int,
        provider_generation: int, owner_generation: int,
        rights_generation: int, revocation_generation: int,
        valid_from: str, valid_until: str, _token: object,
    ) -> None:
        if _token not in {_PHASE_SELECTION_OWNER_STATE_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_SELECTION_OWNER_STATE_PRIVATE", "selection_owner_state")
        _digest(preparation_request_digest, "selection_owner_state.preparation_request_digest")
        for name, value in (
            ("configuration_digest", configuration_digest),
            ("resources_scope_digest", resources_scope_digest),
            ("policy_digest", policy_digest),
            ("phase_manifest_digest", phase_manifest_digest),
            ("source_use_rights_digest", source_use_rights_digest),
            ("clock_binding_digest", clock_binding_digest),
        ):
            _digest(value, f"selection_owner_state.{name}")
        if source_context_digest is not None:
            _digest(source_context_digest, "selection_owner_state.source_context_digest")
        if type(clock) is not ClockReading:
            _fail("PHASE_SELECTION_CLOCK_TYPE_INVALID", "selection_owner_state.clock")
        _digest(trusted_clock_digest, "selection_owner_state.trusted_clock_digest")
        reading_digest = _phase_selection_clock_digest(clock)
        if reading_digest != trusted_clock_digest:
            _fail("PHASE_SELECTION_CLOCK_BINDING_MISMATCH", "selection_owner_state.clock")
        if clock.origin == "SYSTEM_CLOCK_UNVERIFIED":
            _fail("PHASE_SELECTION_TRUSTED_CLOCK_REQUIRED", "selection_owner_state.clock")
        for name, value in (
            ("calibration_generation", calibration_generation),
            ("source_generation", source_generation),
            ("provider_generation", provider_generation),
            ("owner_generation", owner_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            _strict_int(value, f"selection_owner_state.{name}")
        if any(value is None for value in (owner_identity, resources_owner_identity, clock_owner_identity)):
            _fail("PHASE_SELECTION_OWNER_BINDING_INVALID", "selection_owner_state")
        start = _instant(valid_from, "selection_owner_state.valid_from")
        end = _instant(valid_until, "selection_owner_state.valid_until")
        if start >= end:
            _fail("PHASE_SELECTION_OWNER_WINDOW_INVALID", "selection_owner_state")
        lower, upper = _selection_clock_local_bounds(clock, clock.lower.astimezone(_SHANGHAI).date().isoformat())
        if not (start <= lower.astimezone(_UTC) <= upper.astimezone(_UTC) < end):
            _fail("PHASE_SELECTION_OWNER_WINDOW_INVALID", "selection_owner_state")
        object.__setattr__(self, "status", "READY")
        object.__setattr__(self, "code", "")
        object.__setattr__(self, "preparation_request_digest", preparation_request_digest)
        object.__setattr__(self, "owner_identity", owner_identity)
        object.__setattr__(self, "resources_owner_identity", resources_owner_identity)
        object.__setattr__(self, "clock_owner_identity", clock_owner_identity)
        object.__setattr__(self, "configuration_digest", configuration_digest)
        object.__setattr__(self, "resources_scope_digest", resources_scope_digest)
        object.__setattr__(self, "policy_digest", policy_digest)
        object.__setattr__(self, "phase_manifest_digest", phase_manifest_digest)
        object.__setattr__(self, "source_use_rights_digest", source_use_rights_digest)
        object.__setattr__(self, "source_context_digest", source_context_digest)
        object.__setattr__(self, "clock", clock)
        object.__setattr__(self, "trusted_clock_digest", trusted_clock_digest)
        object.__setattr__(self, "clock_binding_digest", clock_binding_digest)
        object.__setattr__(self, "calibration_generation", calibration_generation)
        object.__setattr__(self, "source_generation", source_generation)
        object.__setattr__(self, "provider_generation", provider_generation)
        object.__setattr__(self, "owner_generation", owner_generation)
        object.__setattr__(self, "rights_generation", rights_generation)
        object.__setattr__(self, "revocation_generation", revocation_generation)
        object.__setattr__(self, "valid_from", _instant_text(start))
        object.__setattr__(self, "valid_until", _instant_text(end))
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


def _phase_selection_clock_digest(clock: ClockReading) -> str:
    if type(clock) is not ClockReading:
        _fail("PHASE_SELECTION_CLOCK_TYPE_INVALID", "selection_clock")
    payload = {
        "lower": _instant_text(clock.lower),
        "upper": _instant_text(clock.upper),
        "origin": clock.origin,
    }
    return _sha(_canonical(payload, "selection_clock"))


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSelectionOwnerBinding:
    provider_contract: PhaseEvidenceProviderContract
    owner_identity: object
    preflight: Callable[[PhaseOrderSelectionPreparationRequest], _PhaseSelectionOwnerState]
    revalidate: Callable[[PhaseOrderSelectionPreparationRequest, PhaseOrderSelectionRequest, PhaseOrderSelectionContext, _PhaseSelectionOwnerState], _PhaseSelectionOwnerState]
    revoke: Callable[["QualifiedPhaseOrderSelectionCapability"], None]
    _controlled: bool

    def __init__(
        self, *, provider_contract: PhaseEvidenceProviderContract,
        owner_identity: object,
        preflight: Callable[[PhaseOrderSelectionPreparationRequest], _PhaseSelectionOwnerState],
        revalidate: Callable[[PhaseOrderSelectionPreparationRequest, PhaseOrderSelectionRequest, PhaseOrderSelectionContext, _PhaseSelectionOwnerState], _PhaseSelectionOwnerState],
        revoke: Callable[["QualifiedPhaseOrderSelectionCapability"], None],
        _token: object,
    ) -> None:
        if _token not in {_PHASE_SELECTION_OWNER_BINDING_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_SELECTION_OWNER_BINDING_PRIVATE", "selection_owner")
        if (
            type(provider_contract) is not PhaseEvidenceProviderContract
            or provider_contract.read_phase_selection_context is None
            or owner_identity is None
            or not callable(preflight) or not callable(revalidate) or not callable(revoke)
        ):
            _fail("PHASE_SELECTION_OWNER_BINDING_INVALID", "selection_owner")
        object.__setattr__(self, "provider_contract", provider_contract)
        object.__setattr__(self, "owner_identity", owner_identity)
        object.__setattr__(self, "preflight", preflight)
        object.__setattr__(self, "revalidate", revalidate)
        object.__setattr__(self, "revoke", revoke)
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseEvidenceOwnerState:
    """Private static-source and rights snapshot for `/1` issuance.

    The preflight snapshot is produced by the original Resources/source owner
    before any provider reader or source clock is touched.  It carries only
    identities, digests, generations, and a bounded validity interval.
    """

    request_digest: str
    owner_identity: object
    resources_owner_identity: object
    clock_owner_identity: object
    configuration_digest: str
    resource_binding_digest: str
    origin_profile_binding_sha256: str | None
    origin_account_id: str | None
    source_use_rights_digest: str
    source_context_digest: str
    clock_binding_digest: str
    source_generation: int
    owner_generation: int
    rights_generation: int
    revocation_generation: int
    risk_max_quote_age_s: int | None
    valid_from: str
    valid_until: str
    _controlled: bool

    def __init__(
        self,
        *,
        request_digest: str,
        owner_identity: object,
        resources_owner_identity: object,
        clock_owner_identity: object,
        configuration_digest: str,
        resource_binding_digest: str,
        origin_profile_binding_sha256: str | None = None,
        origin_account_id: str | None = None,
        source_use_rights_digest: str,
        source_context_digest: str,
        clock_binding_digest: str,
        source_generation: int,
        owner_generation: int,
        rights_generation: int,
        revocation_generation: int,
        risk_max_quote_age_s: int | None = None,
        valid_from: str,
        valid_until: str,
        _token: object,
    ) -> None:
        if _token not in {_PHASE_EVIDENCE_OWNER_STATE_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_EVIDENCE_OWNER_STATE_PRIVATE", "phase_evidence_owner")
        _digest(request_digest, "phase_evidence_owner.request_digest")
        for name, value in (
            ("configuration_digest", configuration_digest),
            ("resource_binding_digest", resource_binding_digest),
            ("source_use_rights_digest", source_use_rights_digest),
            ("source_context_digest", source_context_digest),
            ("clock_binding_digest", clock_binding_digest),
        ):
            _digest(value, f"phase_evidence_owner.{name}")
        if owner_identity is None or resources_owner_identity is None or clock_owner_identity is None:
            _fail("PHASE_EVIDENCE_OWNER_STATE_INVALID", "phase_evidence_owner.identities")
        if _token is _CONTROLLED_TEST_TOKEN:
            if origin_profile_binding_sha256 is not None or origin_account_id is not None:
                _fail("PHASE_EVIDENCE_CONTROLLED_ORIGIN_INVALID", "phase_evidence_owner.origin")
        else:
            _digest(origin_profile_binding_sha256, "phase_evidence_owner.origin_profile_binding_sha256")
            _identifier(origin_account_id, "phase_evidence_owner.origin_account_id")
        for name, value in (
            ("source_generation", source_generation),
            ("owner_generation", owner_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            if type(value) is not int or value < 0:
                _fail("PHASE_EVIDENCE_OWNER_STATE_INVALID", f"phase_evidence_owner.{name}")
        if risk_max_quote_age_s is not None and (
            type(risk_max_quote_age_s) is not int or risk_max_quote_age_s < 1
        ):
            _fail("PHASE_EVIDENCE_OWNER_STATE_INVALID", "phase_evidence_owner.risk_max_quote_age_s")
        lower, upper = _instant(valid_from, "phase_evidence_owner.valid_from"), _instant(valid_until, "phase_evidence_owner.valid_until")
        if lower >= upper:
            _fail("PHASE_EVIDENCE_OWNER_STATE_INVALID", "phase_evidence_owner.validity")
        object.__setattr__(self, "request_digest", request_digest)
        object.__setattr__(self, "owner_identity", owner_identity)
        object.__setattr__(self, "resources_owner_identity", resources_owner_identity)
        object.__setattr__(self, "clock_owner_identity", clock_owner_identity)
        object.__setattr__(self, "configuration_digest", configuration_digest)
        object.__setattr__(self, "resource_binding_digest", resource_binding_digest)
        object.__setattr__(self, "origin_profile_binding_sha256", origin_profile_binding_sha256)
        object.__setattr__(self, "origin_account_id", origin_account_id)
        object.__setattr__(self, "source_use_rights_digest", source_use_rights_digest)
        object.__setattr__(self, "source_context_digest", source_context_digest)
        object.__setattr__(self, "clock_binding_digest", clock_binding_digest)
        object.__setattr__(self, "source_generation", source_generation)
        object.__setattr__(self, "owner_generation", owner_generation)
        object.__setattr__(self, "rights_generation", rights_generation)
        object.__setattr__(self, "revocation_generation", revocation_generation)
        object.__setattr__(self, "risk_max_quote_age_s", risk_max_quote_age_s)
        object.__setattr__(self, "valid_from", _instant_text(lower))
        object.__setattr__(self, "valid_until", _instant_text(upper))
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseEvidenceSourceValidation:
    request_digest: str
    evidence_digest: str
    raw_payload_sha256: str
    source_use_rights_digest: str
    source_context_digest: str
    reader_revision_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    _controlled: bool

    def __init__(
        self,
        *,
        request_digest: str,
        evidence_digest: str,
        raw_payload_sha256: str,
        source_use_rights_digest: str,
        source_context_digest: str,
        reader_revision_digest: str,
        source_generation: int,
        rights_generation: int,
        revocation_generation: int,
        _token: object,
    ) -> None:
        if _token not in {_PHASE_EVIDENCE_OWNER_STATE_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_EVIDENCE_SOURCE_VALIDATION_PRIVATE", "phase_evidence_source")
        for name, value in (
            ("request_digest", request_digest),
            ("evidence_digest", evidence_digest),
            ("raw_payload_sha256", raw_payload_sha256),
            ("source_use_rights_digest", source_use_rights_digest),
            ("source_context_digest", source_context_digest),
            ("reader_revision_digest", reader_revision_digest),
        ):
            _digest(value, f"phase_evidence_source.{name}")
        for name, value in (
            ("source_generation", source_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            if type(value) is not int or value < 0:
                _fail("PHASE_EVIDENCE_SOURCE_VALIDATION_INVALID", f"phase_evidence_source.{name}")
        for name, value in (
            ("request_digest", request_digest),
            ("evidence_digest", evidence_digest),
            ("raw_payload_sha256", raw_payload_sha256),
            ("source_use_rights_digest", source_use_rights_digest),
            ("source_context_digest", source_context_digest),
            ("reader_revision_digest", reader_revision_digest),
            ("source_generation", source_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            object.__setattr__(self, name, value)
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveRawRecord:
    """Exact original source bytes for one archive member; never a DTO substitute."""

    provider_id: str
    record_id: str
    revision_id: str
    revision_parent_sha256: str | None
    raw_bytes: bytes
    raw_sha256: str
    event_at: str | None
    acquired_at: str | None
    source_available_at: str | None
    rights_receipt_digest: str
    _controlled: bool

    def __init__(
        self, *, provider_id: str, record_id: str, revision_id: str,
        revision_parent_sha256: str | None, raw_bytes: bytes, raw_sha256: str,
        event_at: str | None, acquired_at: str | None,
        source_available_at: str | None, rights_receipt_digest: str,
        _token: object,
    ) -> None:
        if _token not in {_PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_SOURCE_ARCHIVE_RAW_RECORD_PRIVATE", "phase_source_archive.raw_record")
        _identifier(provider_id, "phase_source_archive.provider_id")
        _identifier(record_id, "phase_source_archive.record_id")
        _identifier(revision_id, "phase_source_archive.revision_id")
        if revision_parent_sha256 is not None:
            _digest(revision_parent_sha256, "phase_source_archive.revision_parent_sha256")
        if type(raw_bytes) is not bytes or not raw_bytes:
            _fail("PHASE_SOURCE_ARCHIVE_RAW_BYTES_INVALID", "phase_source_archive.raw_bytes")
        if hashlib.sha256(raw_bytes).hexdigest() != raw_sha256:
            _fail("PHASE_SOURCE_ARCHIVE_RAW_DIGEST_MISMATCH", "phase_source_archive.raw_sha256")
        try:
            parsed = json.loads(raw_bytes.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            _fail("PHASE_SOURCE_ARCHIVE_RAW_JSON_INVALID", "phase_source_archive.raw_bytes")
        if type(parsed) is not dict:
            _fail("PHASE_SOURCE_ARCHIVE_RAW_JSON_INVALID", "phase_source_archive.raw_bytes")
        for name, value in (("event_at", event_at), ("acquired_at", acquired_at),
                            ("source_available_at", source_available_at)):
            if value is not None:
                _instant(value, f"phase_source_archive.{name}")
        # /1 has no issuer-proven availability field. Preserve that unknown as null.
        if source_available_at is not None:
            _fail("PHASE_SOURCE_ARCHIVE_AVAILABILITY_UNPROVEN", "phase_source_archive.source_available_at")
        _digest(rights_receipt_digest, "phase_source_archive.rights_receipt_digest")
        for name, value in (
            ("provider_id", provider_id), ("record_id", record_id),
            ("revision_id", revision_id), ("revision_parent_sha256", revision_parent_sha256),
            ("raw_bytes", raw_bytes), ("raw_sha256", raw_sha256),
            ("event_at", event_at), ("acquired_at", acquired_at),
            ("source_available_at", source_available_at),
            ("rights_receipt_digest", rights_receipt_digest),
            ("_controlled", _token is _CONTROLLED_TEST_TOKEN),
        ):
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveTrustedClockProof:
    """One exact, current Resources clock reading bound to the owner interval."""

    reading: ClockReading
    clock_runtime_owner: object
    clock_owner_identity: object
    clock_binding_digest: str
    issued_at: str
    expires_at: str
    proof_digest: str

    def __init__(self, *, owner: "_PhaseEvidenceOwnerBinding", owner_state: _PhaseEvidenceOwnerState,
                 _token: object) -> None:
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_PROOF_PRIVATE", "phase_source_archive.clock")
        if type(owner) is not _PhaseEvidenceOwnerBinding or type(owner_state) is not _PhaseEvidenceOwnerState:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_OWNER_INVALID", "phase_source_archive.clock")
        if owner._controlled or owner_state._controlled or owner.owner_identity is not owner_state.owner_identity:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_OWNER_INVALID", "phase_source_archive.clock")
        try:
            from aq_next.paper_runtime_resources import WindowsNtpClock
        except Exception as exc:
            _fail("PHASE_SOURCE_ARCHIVE_RESOURCES_CLOCK_NOT_AVAILABLE", "phase_source_archive.clock")
        clock_runtime_owner = getattr(owner.source_clock, "__self__", None)
        if (
            type(clock_runtime_owner) is not WindowsNtpClock
            or getattr(owner.source_clock, "__func__", None) is not WindowsNtpClock.commit_reading
            or getattr(owner.source_clock, "__name__", None) != "commit_reading"
        ):
            _fail("PHASE_SOURCE_ARCHIVE_RESOURCES_CLOCK_BINDING_INVALID", "phase_source_archive.clock")
        reading = owner.source_clock()
        if (
            type(reading) is not ClockReading
            or not is_trusted_ntp_origin(reading.origin)
            or owner.acquisition_authority.verify_trusted_clock(reading) is not True
        ):
            _fail("PHASE_SOURCE_ARCHIVE_TRUSTED_CLOCK_REQUIRED", "phase_source_archive.clock")
        if type(reading.lower) is not datetime or type(reading.upper) is not datetime:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_READING_INVALID", "phase_source_archive.clock")
        lower, upper = reading.lower, reading.upper
        if lower.tzinfo is None or upper.tzinfo is None or lower > upper:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_READING_INVALID", "phase_source_archive.clock")
        valid_from = _instant(owner_state.valid_from, "phase_source_archive.clock.valid_from")
        valid_until = _instant(owner_state.valid_until, "phase_source_archive.clock.valid_until")
        if not valid_from <= lower < valid_until:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_OUTSIDE_OWNER_INTERVAL", "phase_source_archive.clock")
        expires = min(valid_until, lower + timedelta(seconds=30))
        if expires <= lower:
            _fail("PHASE_SOURCE_ARCHIVE_CLOCK_PROOF_EXPIRED", "phase_source_archive.clock")
        body = {
            "schema_id": "AQN-PAPER-PHASE-ARCHIVE-TRUSTED-CLOCK/1",
            "origin": reading.origin,
            "issued_at": _instant_text(lower),
            "upper_at": _instant_text(upper),
            "expires_at": _instant_text(expires),
            "clock_binding_digest": owner_state.clock_binding_digest,
            "resource_binding_digest": owner_state.resource_binding_digest,
            "source_context_digest": owner_state.source_context_digest,
            "source_generation": owner_state.source_generation,
            "rights_generation": owner_state.rights_generation,
            "revocation_generation": owner_state.revocation_generation,
        }
        proof_digest = hashlib.sha256(json.dumps(
            body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        object.__setattr__(self, "reading", reading)
        object.__setattr__(self, "clock_runtime_owner", clock_runtime_owner)
        object.__setattr__(self, "clock_owner_identity", owner_state.clock_owner_identity)
        object.__setattr__(self, "clock_binding_digest", owner_state.clock_binding_digest)
        object.__setattr__(self, "issued_at", body["issued_at"])
        object.__setattr__(self, "expires_at", body["expires_at"])
        object.__setattr__(self, "proof_digest", proof_digest)

    def as_dict(self) -> dict[str, str]:
        return {
            "schema_id": "AQN-PAPER-PHASE-ARCHIVE-TRUSTED-CLOCK/1",
            "origin": self.reading.origin,
            "issued_at": self.issued_at,
            "upper_at": _instant_text(self.reading.upper),
            "expires_at": self.expires_at,
            "clock_binding_digest": self.clock_binding_digest,
            "proof_digest": self.proof_digest,
        }


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveAdmission:
    """Owner-only immutable complete current/predecessor archive admission."""

    registry: "PhaseEvidenceProviderRegistry"
    catalog_entry: "_PhaseSelectionCatalogEntry"
    owner: "_PhaseEvidenceOwnerBinding"
    request: PhaseEvidenceRequest
    profile_lease: object
    owner_state: _PhaseEvidenceOwnerState
    current_raw_record: _PhaseSourceArchiveRawRecord
    predecessor_raw_record: _PhaseSourceArchiveRawRecord
    owner_read: "PhaseCounterChainOwnerRead"
    provider_id: str
    request_digest: str
    rights_receipt_digest: str
    rights_digest: str
    revocation_digest: str
    counter_chain_digest: str
    generation_scope: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    origin_profile_binding_sha256: str | None
    origin_account_id: str | None
    trusted_clock_proof: _PhaseSourceArchiveTrustedClockProof
    archive_floor_sequence: int
    archive_floor_digest: str
    admission_digest: str
    _controlled: bool

    def __init__(
        self, *, registry: "PhaseEvidenceProviderRegistry", catalog_entry: "_PhaseSelectionCatalogEntry",
        owner: "_PhaseEvidenceOwnerBinding", request: PhaseEvidenceRequest, profile_lease: object,
        owner_state: _PhaseEvidenceOwnerState, current_raw_record: _PhaseSourceArchiveRawRecord,
        predecessor_raw_record: _PhaseSourceArchiveRawRecord, owner_read: "PhaseCounterChainOwnerRead",
        origin_profile_binding_sha256: str | None = None,
        origin_account_id: str | None = None,
        rights_digest: str, revocation_digest: str,
        trusted_clock_proof: _PhaseSourceArchiveTrustedClockProof,
        archive_floor_sequence: int, archive_floor_digest: str, _token: object,
    ) -> None:
        controlled = _token is _CONTROLLED_TEST_TOKEN
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN and not controlled:
            _fail("PHASE_SOURCE_ARCHIVE_ADMISSION_PRIVATE", "phase_source_archive.admission")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not _PRODUCTION_REGISTRY_ID
            or type(catalog_entry) is not _PhaseSelectionCatalogEntry
            or registry._is_registered_evidence_entry(catalog_entry) is not True
            or registry._evidence_entry is not catalog_entry
            or catalog_entry.evidence_owner is not owner
            or type(owner) is not _PhaseEvidenceOwnerBinding
            or owner._controlled is not False
            or type(request) is not PhaseEvidenceRequest
            or type(owner_state) is not _PhaseEvidenceOwnerState
            or owner_state._controlled
            or type(current_raw_record) is not _PhaseSourceArchiveRawRecord
            or type(predecessor_raw_record) is not _PhaseSourceArchiveRawRecord
            or current_raw_record._controlled or predecessor_raw_record._controlled
            or type(trusted_clock_proof) is not _PhaseSourceArchiveTrustedClockProof
            or trusted_clock_proof.clock_owner_identity is not owner_state.clock_owner_identity
            or owner_state.owner_identity is not owner.owner_identity
            or owner_state.request_digest != request.request_digest
            or type(profile_lease) is not getattr(importlib.import_module("aq_next.persistence.profile_lease"), "ProfileLease")
        ):
            _fail("PHASE_SOURCE_ARCHIVE_ADMISSION_BINDING_INVALID", "phase_source_archive.admission")
        try:
            profile_lease.assert_owner()
        except Exception as exc:
            _fail("PHASE_SOURCE_ARCHIVE_LEASE_NOT_CURRENT", "phase_source_archive.profile_lease")
        if type(owner_read) is not PhaseCounterChainOwnerRead or owner_read.status != "PRESENT":
            _fail("PHASE_SOURCE_ARCHIVE_OWNER_PAIR_REQUIRED", "phase_source_archive.owner_read")
        if owner_read.request_digest != request.request_digest:
            _fail("PHASE_SOURCE_ARCHIVE_REQUEST_MISMATCH", "phase_source_archive.request")
        if owner_state.source_use_rights_digest != rights_digest:
            _fail("PHASE_SOURCE_ARCHIVE_RIGHTS_MISMATCH", "phase_source_archive.rights")
        _digest(rights_digest, "phase_source_archive.rights_digest")
        _digest(revocation_digest, "phase_source_archive.revocation_digest")
        if type(archive_floor_sequence) is not int or archive_floor_sequence < 0:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_INVALID", "phase_source_archive.floor")
        _digest(archive_floor_digest, "phase_source_archive.archive_floor_digest")
        if controlled:
            if origin_profile_binding_sha256 is not None or origin_account_id is not None:
                _fail("PHASE_SOURCE_ARCHIVE_CONTROLLED_ORIGIN_INVALID", "phase_source_archive.origin")
        else:
            _digest(origin_profile_binding_sha256, "phase_source_archive.origin_profile_binding_sha256")
            _identifier(origin_account_id, "phase_source_archive.origin_account_id")
            if (
                origin_profile_binding_sha256 != owner_state.origin_profile_binding_sha256
                or origin_account_id != owner_state.origin_account_id
            ):
                _fail("PHASE_SOURCE_ARCHIVE_ORIGIN_OWNER_STATE_MISMATCH", "phase_source_archive.origin")
        if (
            current_raw_record.provider_id != predecessor_raw_record.provider_id
            or current_raw_record.provider_id != catalog_entry.provider_contract.provider_id
            or current_raw_record.rights_receipt_digest != owner_read.rights_receipt_digest
            or predecessor_raw_record.rights_receipt_digest != owner_read.rights_receipt_digest
            or current_raw_record.source_available_at is not None
            or predecessor_raw_record.source_available_at is not None
            or predecessor_raw_record.event_at is not None
            or owner_state.source_generation != owner_read.source_generation
            or owner_state.rights_generation != owner_read.rights_generation
            or owner_state.revocation_generation != owner_read.revocation_generation
        ):
            _fail("PHASE_SOURCE_ARCHIVE_PAIR_BINDING_INVALID", "phase_source_archive.pair")
        current_evidence = owner_read.current_evidence.as_dict()
        previous_baseline = owner_read.previous_baseline.as_dict()
        event = current_evidence.get("event")
        expected = (
            (current_raw_record.record_id, current_evidence.get("source_record_id")),
            (current_raw_record.revision_id, current_evidence.get("source_revision_id")),
            (current_raw_record.revision_parent_sha256, current_evidence.get("source_revision_parent_sha256")),
            (current_raw_record.raw_sha256, current_evidence.get("raw_payload_sha256")),
            (current_raw_record.acquired_at, current_evidence.get("acquired_at")),
            (current_raw_record.event_at, event.get("event_at") if type(event) is dict else None),
            (predecessor_raw_record.record_id, previous_baseline.get("source_record_id")),
            (predecessor_raw_record.revision_id, previous_baseline.get("source_revision_id")),
            (predecessor_raw_record.revision_parent_sha256, previous_baseline.get("source_revision_parent_sha256")),
            (predecessor_raw_record.raw_sha256, previous_baseline.get("raw_payload_sha256")),
            (predecessor_raw_record.acquired_at, previous_baseline.get("acquired_at")),
        )
        if any(actual != expected_value for actual, expected_value in expected):
            _fail("PHASE_SOURCE_ARCHIVE_PAIR_RAW_BINDING_INVALID", "phase_source_archive.pair")
        if type(owner_read.generation_scope) is not str:
            _fail("PHASE_SOURCE_ARCHIVE_GENERATION_SCOPE_INVALID", "phase_source_archive.generation_scope")
        for name, value in (
            ("request_digest", request.request_digest),
            ("rights_receipt_digest", owner_read.rights_receipt_digest),
            ("rights_digest", rights_digest), ("revocation_digest", revocation_digest),
            ("counter_chain_digest", owner_read.counter_chain_digest),
        ):
            _digest(value, f"phase_source_archive.{name}")
        body = {
            "request_digest": request.request_digest,
            "provider_id": current_raw_record.provider_id,
            "current": [current_raw_record.record_id, current_raw_record.revision_id, current_raw_record.raw_sha256],
            "predecessor": [predecessor_raw_record.record_id, predecessor_raw_record.revision_id,
                           predecessor_raw_record.raw_sha256],
            "owner_read": owner_read.as_dict(),
            "rights_receipt_digest": owner_read.rights_receipt_digest,
            "rights_digest": rights_digest, "revocation_digest": revocation_digest,
            "counter_chain_digest": owner_read.counter_chain_digest,
            "generation_scope": owner_read.generation_scope,
            "source_generation": owner_read.source_generation,
            "rights_generation": owner_read.rights_generation,
            "revocation_generation": owner_read.revocation_generation,
            "origin_profile_binding_sha256": origin_profile_binding_sha256,
            "origin_account_id": origin_account_id,
            "clock_proof_digest": trusted_clock_proof.proof_digest,
            "archive_floor_sequence": archive_floor_sequence,
            "archive_floor_digest": archive_floor_digest,
        }
        admission_digest = hashlib.sha256(json.dumps(
            body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        values = {
            "registry": registry, "catalog_entry": catalog_entry, "owner": owner,
            "request": request, "profile_lease": profile_lease, "owner_state": owner_state,
            "current_raw_record": current_raw_record, "predecessor_raw_record": predecessor_raw_record,
            "owner_read": owner_read, "provider_id": current_raw_record.provider_id,
            "request_digest": request.request_digest, "rights_receipt_digest": owner_read.rights_receipt_digest,
            "rights_digest": rights_digest, "revocation_digest": revocation_digest,
            "counter_chain_digest": owner_read.counter_chain_digest,
            "generation_scope": owner_read.generation_scope,
            "source_generation": owner_read.source_generation,
            "rights_generation": owner_read.rights_generation,
            "revocation_generation": owner_read.revocation_generation,
            "origin_profile_binding_sha256": origin_profile_binding_sha256,
            "origin_account_id": origin_account_id,
            "trusted_clock_proof": trusted_clock_proof,
            "archive_floor_sequence": archive_floor_sequence,
            "archive_floor_digest": archive_floor_digest,
            "admission_digest": admission_digest, "_controlled": controlled,
        }
        for name, value in values.items():
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveOwnerProof:
    owner: "_PhaseEvidenceOwnerBinding"
    registry: "PhaseEvidenceProviderRegistry"
    catalog_entry: "_PhaseSelectionCatalogEntry"
    request: PhaseEvidenceRequest
    profile_lease: object
    admission_digest: str
    request_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    rights_receipt_digest: str
    rights_digest: str
    revocation_digest: str
    counter_chain_digest: str
    generation_scope: str
    current_raw_sha256: str
    predecessor_raw_sha256: str
    clock_proof_digest: str
    archive_floor_sequence: int
    archive_floor_digest: str
    stage: str

    def __init__(self, *, admission: _PhaseSourceArchiveAdmission,
                 archive_floor_sequence: int, archive_floor_digest: str,
                 stage: str, _token: object) -> None:
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN:
            _fail("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_PRIVATE", "phase_source_archive.proof")
        if type(admission) is not _PhaseSourceArchiveAdmission or admission._controlled:
            _fail("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_ADMISSION_INVALID", "phase_source_archive.proof")
        if stage not in {"before", "precommit", "postcommit", "flooradvanced", "read", "inventory"}:
            _fail("PHASE_SOURCE_ARCHIVE_OWNER_PROOF_STAGE_INVALID", "phase_source_archive.proof")
        if type(archive_floor_sequence) is not int or archive_floor_sequence < 0:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_INVALID", "phase_source_archive.proof")
        _digest(archive_floor_digest, "phase_source_archive.archive_floor_digest")
        fields_to_copy = {
            "owner": admission.owner, "registry": admission.registry,
            "catalog_entry": admission.catalog_entry, "request": admission.request,
            "profile_lease": admission.profile_lease,
            "admission_digest": admission.admission_digest,
            "request_digest": admission.request_digest,
            "source_generation": admission.source_generation,
            "rights_generation": admission.rights_generation,
            "revocation_generation": admission.revocation_generation,
            "rights_receipt_digest": admission.rights_receipt_digest,
            "rights_digest": admission.rights_digest,
            "revocation_digest": admission.revocation_digest,
            "counter_chain_digest": admission.counter_chain_digest,
            "generation_scope": admission.generation_scope,
            "current_raw_sha256": admission.current_raw_record.raw_sha256,
            "predecessor_raw_sha256": admission.predecessor_raw_record.raw_sha256,
            "clock_proof_digest": admission.trusted_clock_proof.proof_digest,
            "archive_floor_sequence": archive_floor_sequence,
            "archive_floor_digest": archive_floor_digest,
            "stage": stage,
        }
        for name, value in fields_to_copy.items():
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveFloorProof:
    owner: "_PhaseEvidenceOwnerBinding"
    profile_lease: object
    expected_sequence: int
    expected_digest: str
    new_sequence: int
    new_digest: str
    transition_digest: str
    store_generation: int

    def __init__(self, *, owner: "_PhaseEvidenceOwnerBinding", profile_lease: object,
                 expected_sequence: int, expected_digest: str, new_sequence: int,
                 new_digest: str, transition_digest: str, store_generation: int,
                 _token: object) -> None:
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_PROOF_PRIVATE", "phase_source_archive.floor")
        if type(owner) is not _PhaseEvidenceOwnerBinding or owner._controlled:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_OWNER_INVALID", "phase_source_archive.floor")
        if type(expected_sequence) is not int or type(new_sequence) is not int or new_sequence != expected_sequence + 1:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_TRANSITION_INVALID", "phase_source_archive.floor")
        if type(store_generation) is not int or store_generation < 1:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_STORE_GENERATION_INVALID", "phase_source_archive.floor")
        _digest(expected_digest, "phase_source_archive.expected_digest")
        _digest(new_digest, "phase_source_archive.new_digest")
        _digest(transition_digest, "phase_source_archive.transition_digest")
        for name, value in (("owner", owner), ("profile_lease", profile_lease),
                            ("expected_sequence", expected_sequence), ("expected_digest", expected_digest),
                            ("new_sequence", new_sequence), ("new_digest", new_digest),
                            ("transition_digest", transition_digest), ("store_generation", store_generation)):
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveFloorSnapshot:
    """Owner-authenticated read of the durable floor outside the archive DB."""

    owner: "_PhaseEvidenceOwnerBinding"
    registry: "PhaseEvidenceProviderRegistry"
    catalog_entry: "_PhaseSelectionCatalogEntry"
    profile_lease: object
    sequence: int
    archive_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    trusted_time_floor: str
    store_generation: int
    proof_digest: str

    def __init__(
        self, *, owner: "_PhaseEvidenceOwnerBinding", registry: "PhaseEvidenceProviderRegistry",
        catalog_entry: "_PhaseSelectionCatalogEntry", profile_lease: object,
        sequence: int, archive_digest: str, source_generation: int,
        rights_generation: int, revocation_generation: int,
        trusted_time_floor: str, store_generation: int, _token: object,
    ) -> None:
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_SNAPSHOT_PRIVATE", "phase_source_archive.floor")
        lease_type = getattr(importlib.import_module("aq_next.persistence.profile_lease"), "ProfileLease")
        if (
            type(owner) is not _PhaseEvidenceOwnerBinding or owner._controlled
            or type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not _PRODUCTION_REGISTRY_ID
            or type(catalog_entry) is not _PhaseSelectionCatalogEntry
            or registry._is_registered_evidence_entry(catalog_entry) is not True
            or registry._evidence_entry is not catalog_entry
            or catalog_entry.evidence_owner is not owner
            or type(profile_lease) is not lease_type
        ):
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_BINDING_INVALID", "phase_source_archive.floor")
        try:
            profile_lease.assert_owner()
        except Exception as exc:
            _fail("PHASE_SOURCE_ARCHIVE_LEASE_NOT_CURRENT", "phase_source_archive.floor.profile_lease")
        if type(sequence) is not int or sequence < 0:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_SEQUENCE_INVALID", "phase_source_archive.floor")
        if type(store_generation) is not int or store_generation < 0:
            _fail("PHASE_SOURCE_ARCHIVE_FLOOR_STORE_GENERATION_INVALID", "phase_source_archive.floor")
        for name, value in (
            ("source_generation", source_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            if type(value) is not int or value < 0:
                _fail("PHASE_SOURCE_ARCHIVE_FLOOR_GENERATION_INVALID", f"phase_source_archive.floor.{name}")
        _digest(archive_digest, "phase_source_archive.archive_digest")
        if sequence == 0 and (
            archive_digest != "0" * 64
            or source_generation != 0 or rights_generation != 0 or revocation_generation != 0
        ):
            _fail("PHASE_SOURCE_ARCHIVE_EMPTY_FLOOR_INVALID", "phase_source_archive.floor")
        if sequence > 0:
            if store_generation < 1:
                _fail("PHASE_SOURCE_ARCHIVE_FLOOR_STORE_GENERATION_INVALID", "phase_source_archive.floor")
            _instant(trusted_time_floor, "phase_source_archive.floor.trusted_time_floor")
        elif trusted_time_floor != "1970-01-01T00:00:00+00:00":
            _fail("PHASE_SOURCE_ARCHIVE_EMPTY_TIME_FLOOR_INVALID", "phase_source_archive.floor")
        body = {
            "schema_id": "AQN-PAPER-PHASE-ARCHIVE-FLOOR-SNAPSHOT/1",
            "sequence": sequence, "archive_digest": archive_digest,
            "source_generation": source_generation, "rights_generation": rights_generation,
            "revocation_generation": revocation_generation, "trusted_time_floor": trusted_time_floor,
            "store_generation": store_generation,
        }
        proof_digest = hashlib.sha256(json.dumps(
            body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        for name, value in (
            ("owner", owner), ("registry", registry), ("catalog_entry", catalog_entry),
            ("profile_lease", profile_lease), ("sequence", sequence),
            ("archive_digest", archive_digest), ("source_generation", source_generation),
            ("rights_generation", rights_generation), ("revocation_generation", revocation_generation),
            ("trusted_time_floor", trusted_time_floor), ("store_generation", store_generation),
            ("proof_digest", proof_digest),
        ):
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceArchiveReadProof:
    owner: "_PhaseEvidenceOwnerBinding"
    registry: "PhaseEvidenceProviderRegistry"
    catalog_entry: "_PhaseSelectionCatalogEntry"
    profile_lease: object
    request_digest: str
    archive_sequence: int
    archive_digest: str
    archive_floor_sequence: int
    archive_floor_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    rights_receipt_digest: str
    rights_digest: str
    revocation_digest: str
    counter_chain_digest: str
    generation_scope: str
    trusted_clock_proof: Mapping[str, object]

    def __init__(self, *, admission: _PhaseSourceArchiveAdmission, archive_sequence: int,
                 archive_digest: str, archive_floor_sequence: int, archive_floor_digest: str,
                 _token: object) -> None:
        if _token is not _PHASE_SOURCE_ARCHIVE_OWNER_HOOK_TOKEN:
            _fail("PHASE_SOURCE_ARCHIVE_READ_PROOF_PRIVATE", "phase_source_archive.read")
        if type(admission) is not _PhaseSourceArchiveAdmission or admission._controlled:
            _fail("PHASE_SOURCE_ARCHIVE_READ_ADMISSION_INVALID", "phase_source_archive.read")
        if type(archive_sequence) is not int or archive_sequence < 1:
            _fail("PHASE_SOURCE_ARCHIVE_READ_SEQUENCE_INVALID", "phase_source_archive.read")
        if type(archive_floor_sequence) is not int or archive_floor_sequence < archive_sequence:
            _fail("PHASE_SOURCE_ARCHIVE_READ_FLOOR_INVALID", "phase_source_archive.read")
        _digest(archive_digest, "phase_source_archive.archive_digest")
        _digest(archive_floor_digest, "phase_source_archive.archive_floor_digest")
        values = {
            "owner": admission.owner, "registry": admission.registry,
            "catalog_entry": admission.catalog_entry, "profile_lease": admission.profile_lease,
            "request_digest": admission.request_digest, "archive_sequence": archive_sequence,
            "archive_digest": archive_digest, "archive_floor_sequence": archive_floor_sequence,
            "archive_floor_digest": archive_floor_digest,
            "source_generation": admission.source_generation,
            "rights_generation": admission.rights_generation,
            "revocation_generation": admission.revocation_generation,
            "rights_receipt_digest": admission.rights_receipt_digest,
            "rights_digest": admission.rights_digest, "revocation_digest": admission.revocation_digest,
            "counter_chain_digest": admission.counter_chain_digest,
            "generation_scope": admission.generation_scope,
            "trusted_clock_proof": admission.trusted_clock_proof.as_dict(),
        }
        for name, value in values.items():
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseEvidenceOwnerBinding:
    provider_contract: PhaseEvidenceProviderContract
    counter_chain_snapshot_source: object | None
    acquisition_authority: DisclosureProviderContract
    owner_identity: object
    source_clock: Callable[[], ClockReading]
    preflight: Callable[[PhaseEvidenceRequest], _PhaseEvidenceOwnerState]
    preflight_terminal: Callable[[PhaseOrderTerminalEvidenceRequest], _PhaseEvidenceOwnerState] | None
    preflight_terminal_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2"], _PhaseEvidenceOwnerState] | None
    validate_source: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation]
    validate_terminal_source: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None
    validate_terminal_source_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2", "CanonicalPhaseOrderTerminalEvidenceV2", bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None
    revalidate: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState]
    revalidate_counter_chain: Callable[[PhaseEvidenceRequest, "PhaseCounterChainOwnerRead", _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None
    # Archive snapshots require the original owner to revalidate the durable
    # archive pointer and its complete owner pair during capability reuse.
    revalidate_counter_chain_snapshot: Callable[[PhaseEvidenceRequest, "PhaseCounterChainOwnerRead", object, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None
    # The owner supplies a context manager that holds every mutation lock for
    # source/rights/revocation/validity generations and yields a local,
    # no-I/O validate_before_commit() fence. The registry acquires this owner
    # fence before its own revoke lock.
    counter_chain_commit_fence: Callable[..., object] | None
    revalidate_terminal: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None
    revalidate_terminal_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2", "CanonicalPhaseOrderTerminalEvidenceV2", bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None
    revoke: Callable[["QualifiedPhaseEvidenceCapability"], None]
    inspect_runtime_capability: Callable[..., "_PhaseRuntimeOwnerStatus"] | None
    preflight_valuation: Callable | None
    read_valuation: Callable | None
    revalidate_valuation: Callable | None
    preflight_close_auction_valuation: Callable | None
    read_close_auction_valuation: Callable | None
    revalidate_close_auction_valuation: Callable | None
    # Owner-only archive integration. All five hooks are absent unless an
    # exact audited source owner implements raw-pair admission, live preflight,
    # durable floor CAS, and current pair revalidation. No public registry or
    # caller flag can populate these callbacks.
    admit_phase_source_archive_pair: Callable | None
    revalidate_phase_source_archive_pair: Callable | None
    advance_phase_source_archive_floor: Callable | None
    read_phase_source_archive_floor: Callable | None
    read_phase_source_archive_pair: Callable | None
    preflight_archive_read: Callable | None
    # Exact original-owner DATA entitlement/quota preflight for a phase source
    # or all-instrument valuation provider call. It returns only public,
    # non-secret BudgetStore source config.
    preflight_data_usage: Callable | None
    _controlled: bool

    def __init__(
        self,
        *,
        provider_contract: PhaseEvidenceProviderContract,
        acquisition_authority: DisclosureProviderContract,
        owner_identity: object,
        source_clock: Callable[[], ClockReading],
        preflight: Callable[[PhaseEvidenceRequest], _PhaseEvidenceOwnerState],
        preflight_terminal: Callable[[PhaseOrderTerminalEvidenceRequest], _PhaseEvidenceOwnerState] | None = None,
        preflight_terminal_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2"], _PhaseEvidenceOwnerState] | None = None,
        validate_source: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation],
        validate_terminal_source: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None = None,
        validate_terminal_source_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2", "CanonicalPhaseOrderTerminalEvidenceV2", bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None = None,
        revalidate: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState],
        revalidate_counter_chain: Callable[[PhaseEvidenceRequest, "PhaseCounterChainOwnerRead", _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
        revalidate_counter_chain_snapshot: Callable[[PhaseEvidenceRequest, "PhaseCounterChainOwnerRead", object, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
        counter_chain_commit_fence: Callable[..., object] | None = None,
        revalidate_terminal: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
        revalidate_terminal_v2: Callable[["PhaseOrderTerminalEvidenceRequestV2", "CanonicalPhaseOrderTerminalEvidenceV2", bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
        revoke: Callable[["QualifiedPhaseEvidenceCapability"], None],
        inspect_runtime_capability: Callable[..., "_PhaseRuntimeOwnerStatus"] | None = None,
        preflight_valuation: Callable | None = None,
        read_valuation: Callable | None = None,
        revalidate_valuation: Callable | None = None,
        preflight_close_auction_valuation: Callable | None = None,
        read_close_auction_valuation: Callable | None = None,
        revalidate_close_auction_valuation: Callable | None = None,
        admit_phase_source_archive_pair: Callable | None = None,
        revalidate_phase_source_archive_pair: Callable | None = None,
        advance_phase_source_archive_floor: Callable | None = None,
        read_phase_source_archive_floor: Callable | None = None,
        read_phase_source_archive_pair: Callable | None = None,
        preflight_archive_read: Callable | None = None,
        preflight_data_usage: Callable | None = None,
        _token: object,
    ) -> None:
        if _token not in {_PHASE_EVIDENCE_OWNER_BINDING_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_EVIDENCE_OWNER_BINDING_PRIVATE", "phase_evidence_owner")
        if (
            type(provider_contract) is not PhaseEvidenceProviderContract
            or type(acquisition_authority) is not DisclosureProviderContract
            or provider_contract.acquisition_authority is not acquisition_authority
            or acquisition_authority.provider_contract_id != provider_contract.provider_contract_id
            or owner_identity is None
            or not callable(source_clock)
            or not callable(preflight)
            or (preflight_terminal is not None and not callable(preflight_terminal))
            or (preflight_terminal_v2 is not None and not callable(preflight_terminal_v2))
            or not callable(validate_source)
            or (validate_terminal_source is not None and not callable(validate_terminal_source))
            or (validate_terminal_source_v2 is not None and not callable(validate_terminal_source_v2))
            or not callable(revalidate)
            or (revalidate_counter_chain is not None and not callable(revalidate_counter_chain))
            or (revalidate_counter_chain_snapshot is not None and not callable(revalidate_counter_chain_snapshot))
            or (counter_chain_commit_fence is not None and not callable(counter_chain_commit_fence))
            or (revalidate_terminal is not None and not callable(revalidate_terminal))
            or (revalidate_terminal_v2 is not None and not callable(revalidate_terminal_v2))
            or not callable(revoke)
            or (inspect_runtime_capability is not None and not callable(inspect_runtime_capability))
            or any(value is not None and not callable(value) for value in
                    (preflight_valuation, read_valuation, revalidate_valuation,
                     preflight_close_auction_valuation, read_close_auction_valuation,
                     revalidate_close_auction_valuation))
             or (any(value is not None for value in (
                 preflight_close_auction_valuation, read_close_auction_valuation,
                 revalidate_close_auction_valuation,
             )) and not all(callable(value) for value in (
                 preflight_close_auction_valuation, read_close_auction_valuation,
                 revalidate_close_auction_valuation,
             )))
            or any(value is not None and not callable(value) for value in (
                admit_phase_source_archive_pair, revalidate_phase_source_archive_pair,
                advance_phase_source_archive_floor, read_phase_source_archive_floor,
                read_phase_source_archive_pair,
                preflight_archive_read,
            ))
            or (preflight_data_usage is not None and not callable(preflight_data_usage))
            or (any(value is not None for value in (
                admit_phase_source_archive_pair, revalidate_phase_source_archive_pair,
                advance_phase_source_archive_floor, read_phase_source_archive_floor,
                read_phase_source_archive_pair,
                preflight_archive_read,
            )) and not all(callable(value) for value in (
                admit_phase_source_archive_pair, revalidate_phase_source_archive_pair,
                advance_phase_source_archive_floor, read_phase_source_archive_floor,
                read_phase_source_archive_pair,
                preflight_archive_read,
            )))
        ):
            _fail("PHASE_EVIDENCE_OWNER_BINDING_INVALID", "phase_evidence_owner")
        object.__setattr__(self, "provider_contract", provider_contract)
        object.__setattr__(self, "counter_chain_snapshot_source", provider_contract.counter_chain_snapshot_source)
        object.__setattr__(self, "acquisition_authority", acquisition_authority)
        object.__setattr__(self, "owner_identity", owner_identity)
        object.__setattr__(self, "source_clock", source_clock)
        object.__setattr__(self, "preflight", preflight)
        object.__setattr__(self, "preflight_terminal", preflight_terminal)
        object.__setattr__(self, "preflight_terminal_v2", preflight_terminal_v2)
        object.__setattr__(self, "validate_source", validate_source)
        object.__setattr__(self, "validate_terminal_source", validate_terminal_source)
        object.__setattr__(self, "validate_terminal_source_v2", validate_terminal_source_v2)
        object.__setattr__(self, "revalidate", revalidate)
        object.__setattr__(self, "revalidate_counter_chain", revalidate_counter_chain)
        object.__setattr__(self, "revalidate_counter_chain_snapshot", revalidate_counter_chain_snapshot)
        object.__setattr__(self, "counter_chain_commit_fence", counter_chain_commit_fence)
        object.__setattr__(self, "revalidate_terminal", revalidate_terminal)
        object.__setattr__(self, "revalidate_terminal_v2", revalidate_terminal_v2)
        object.__setattr__(self, "revoke", revoke)
        object.__setattr__(self, "inspect_runtime_capability", inspect_runtime_capability)
        object.__setattr__(self, "preflight_valuation", preflight_valuation)
        object.__setattr__(self, "read_valuation", read_valuation)
        object.__setattr__(self, "revalidate_valuation", revalidate_valuation)
        object.__setattr__(self, "preflight_close_auction_valuation", preflight_close_auction_valuation)
        object.__setattr__(self, "read_close_auction_valuation", read_close_auction_valuation)
        object.__setattr__(self, "revalidate_close_auction_valuation", revalidate_close_auction_valuation)
        object.__setattr__(self, "admit_phase_source_archive_pair", admit_phase_source_archive_pair)
        object.__setattr__(self, "revalidate_phase_source_archive_pair", revalidate_phase_source_archive_pair)
        object.__setattr__(self, "advance_phase_source_archive_floor", advance_phase_source_archive_floor)
        object.__setattr__(self, "read_phase_source_archive_floor", read_phase_source_archive_floor)
        object.__setattr__(self, "read_phase_source_archive_pair", read_phase_source_archive_pair)
        object.__setattr__(self, "preflight_archive_read", preflight_archive_read)
        object.__setattr__(self, "preflight_data_usage", preflight_data_usage)
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSelectionCatalogEntry:
    provider_contract: PhaseEvidenceProviderContract
    owner: _PhaseSelectionOwnerBinding | None
    evidence_owner: _PhaseEvidenceOwnerBinding | None
    provider_contract_ids: tuple[str, ...]
    _controlled: bool

    def __init__(
        self, *, provider_contract: PhaseEvidenceProviderContract,
        owner: _PhaseSelectionOwnerBinding | None = None,
        evidence_owner: _PhaseEvidenceOwnerBinding | None = None,
        _token: object,
    ) -> None:
        if _token not in {_PHASE_SELECTION_CATALOG_ENTRY_TOKEN, _CONTROLLED_TEST_TOKEN}:
            _fail("PHASE_SELECTION_CATALOG_ENTRY_PRIVATE", "selection_catalog_entry")
        if (
            (owner is not None and (type(owner) is not _PhaseSelectionOwnerBinding or owner.provider_contract is not provider_contract))
            or (evidence_owner is not None and (type(evidence_owner) is not _PhaseEvidenceOwnerBinding or evidence_owner.provider_contract is not provider_contract))
            or (owner is None and evidence_owner is None)
        ):
            _fail("PHASE_SELECTION_CATALOG_ENTRY_INVALID", "selection_catalog_entry")
        object.__setattr__(self, "provider_contract", provider_contract)
        object.__setattr__(self, "owner", owner)
        object.__setattr__(self, "evidence_owner", evidence_owner)
        object.__setattr__(self, "provider_contract_ids", (provider_contract.provider_contract_id,))
        object.__setattr__(self, "_controlled", _token is _CONTROLLED_TEST_TOKEN)


def _phase_provider_contract_identity_digest(contract: PhaseEvidenceProviderContract) -> str:
    """Hash the stable provider contract identity, excluding runtime objects."""
    if type(contract) is not PhaseEvidenceProviderContract:
        _fail("PHASE_PROVIDER_CONTRACT_TYPE_INVALID", "provider_contract")
    body = {
        "provider_id": contract.provider_id,
        "provider_contract_id": contract.provider_contract_id,
        "exchanges": list(contract.exchanges),
        "phase_ids": list(contract.phase_ids),
        "issuer_resolver_contract_id": contract.issuer_resolver_contract_id,
        "evidence_schema_id": contract.evidence_schema_id,
        "source_evidence_contract_id": contract.source_evidence_contract_id,
        "rights_contract_id": contract.rights_contract_id,
        "revision_contract_id": contract.revision_contract_id,
        "volume_semantics": list(contract.volume_semantics),
    }
    canonical = json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


@dataclass(frozen=True, init=False, repr=False)
class _AuditedPhaseSourceFactoryRegistration:
    """Audited contract identity and coverage, without an account or lease."""

    provider_id: str
    provider_contract_id: str
    contract_identity_sha256: str
    exchanges: tuple[str, ...]
    phase_ids: tuple[str, ...]
    factory_version: str
    factory: Callable[..., object]
    read_setup_rights: Callable[..., bool] | None

    def __init__(
        self, *, provider_id: str, provider_contract_id: str,
        contract_identity_sha256: str, exchanges: tuple[str, ...],
        phase_ids: tuple[str, ...], factory_version: str,
        factory: Callable[..., object], _token: object,
        read_setup_rights: Callable[..., bool] | None = None,
    ) -> None:
        if _token is not _PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN:
            _fail("PHASE_SOURCE_FACTORY_REGISTRATION_PRIVATE", "source_factory")
        _identifier(provider_id, "source_factory.provider_id")
        _identifier(provider_contract_id, "source_factory.provider_contract_id")
        _digest(contract_identity_sha256, "source_factory.contract_identity_sha256")
        _identifier(factory_version, "source_factory.factory_version")
        for name, values, allowed in (
            ("exchanges", exchanges, {"SSE", "SZSE", "BSE"}),
            ("phase_ids", phase_ids, _PHASE_SPEC),
        ):
            if (
                type(values) is not tuple or not values
                or any(type(value) is not str or value not in allowed for value in values)
                or values != tuple(sorted(set(values)))
            ):
                _fail("PHASE_SOURCE_FACTORY_COVERAGE_INVALID", f"source_factory.{name}")
        if "BSE" in exchanges and any(_PHASE_SPEC[item]["order_kind"] != "LIMIT" for item in phase_ids):
            _fail("PHASE_SOURCE_FACTORY_COVERAGE_INVALID", "source_factory.exchanges")
        # Only a module-level original owner factory can enter the immutable
        # catalogue. Bound methods and closures could capture a profile/account.
        for name, callback in (
            ("factory", factory), ("read_setup_rights", read_setup_rights),
        ):
            if name == "read_setup_rights" and callback is None:
                continue
            if type(callback) is not type(_phase_provider_contract_identity_digest):
                _fail("PHASE_SOURCE_FACTORY_CALLABLE_INVALID", f"source_factory.{name}")
            if (
                callback.__module__ != __name__
                or callback.__closure__ is not None
                or "<locals>" in callback.__qualname__
            ):
                _fail("PHASE_SOURCE_FACTORY_NOT_MODULE_OWNED", f"source_factory.{name}")
        for name, value in (
            ("provider_id", provider_id),
            ("provider_contract_id", provider_contract_id),
            ("contract_identity_sha256", contract_identity_sha256),
            ("exchanges", exchanges),
            ("phase_ids", phase_ids),
            ("factory_version", factory_version),
            ("factory", factory),
            ("read_setup_rights", read_setup_rights),
        ):
            object.__setattr__(self, name, value)


@dataclass(frozen=True, init=False, repr=False)
class _PhaseSourceRuntimeBinding:
    """One source owner assembled for one exact runtime/lease/configuration."""

    registration: _AuditedPhaseSourceFactoryRegistration
    profile_lease: object
    account_id: str
    origin_profile_binding_sha256: str
    configuration_digest: str
    configuration_schema: str
    source_clock: Callable[[], ClockReading]
    data_usage_capability_factory: Callable[..., object]
    provider_contract: PhaseEvidenceProviderContract
    catalog_entry: _PhaseSelectionCatalogEntry
    archive: object
    _controlled: bool

    def __init__(
        self, *, registration: _AuditedPhaseSourceFactoryRegistration,
        profile_lease: object, account_id: str,
        origin_profile_binding_sha256: str, configuration_digest: str,
        configuration_schema: str, source_clock: Callable[[], ClockReading],
        data_usage_capability_factory: Callable[..., object],
        provider_contract: PhaseEvidenceProviderContract,
        catalog_entry: _PhaseSelectionCatalogEntry, archive: object,
        _token: object,
    ) -> None:
        controlled = _token is _CONTROLLED_TEST_TOKEN
        if _token is not _PHASE_SOURCE_FACTORY_RUNTIME_TOKEN and not controlled:
            _fail("PHASE_SOURCE_RUNTIME_BINDING_PRIVATE", "source_runtime")
        try:
            from aq_next.persistence.profile_lease import ProfileLease
            from aq_next.data.paper_phase_source_archive import PhaseSourceArchive
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_PROFILE_LEASE_OWNER_NOT_READY", "source_runtime") from exc
        if (
            type(registration) is not _AuditedPhaseSourceFactoryRegistration
            or (not controlled and _AUDITED_PHASE_SOURCE_FACTORY_CATALOG.get(
                registration.provider_contract_id
            ) is not registration)
            or type(profile_lease) is not ProfileLease
            or type(provider_contract) is not PhaseEvidenceProviderContract
            or provider_contract.provider_id != registration.provider_id
            or provider_contract.provider_contract_id != registration.provider_contract_id
            or provider_contract.exchanges != registration.exchanges
            or provider_contract.phase_ids != registration.phase_ids
            or _phase_provider_contract_identity_digest(provider_contract)
            != registration.contract_identity_sha256
            or type(catalog_entry) is not _PhaseSelectionCatalogEntry
            or catalog_entry._controlled != controlled
            or catalog_entry.provider_contract is not provider_contract
            or type(catalog_entry.evidence_owner) is not _PhaseEvidenceOwnerBinding
            or catalog_entry.evidence_owner._controlled != controlled
            or type(archive) is not PhaseSourceArchive
            or archive._profile_lease is not profile_lease
            or archive._registry is not None
            or archive._catalog_entry is not None
            or archive._owner_binding is not None
            or provider_contract.counter_chain_snapshot_source is not archive
            or catalog_entry.evidence_owner.counter_chain_snapshot_source is not archive
            or catalog_entry.evidence_owner.source_clock is not source_clock
            or not callable(data_usage_capability_factory)
            or type(configuration_schema) is not str
            or configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/6"
        ):
            _fail("PHASE_SOURCE_RUNTIME_BINDING_MISMATCH", "source_runtime")
        _identifier(account_id, "source_runtime.account_id")
        _digest(origin_profile_binding_sha256, "source_runtime.profile_binding_sha256")
        _digest(configuration_digest, "source_runtime.configuration_digest")
        if not controlled:
            if not _is_exact_windows_ntp_commit_reader(source_clock):
                _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "source_runtime.source_clock")
            owner = catalog_entry.evidence_owner
            if (
                owner.provider_contract is not provider_contract
                or owner._controlled
                or not all(callable(getattr(owner, name, None)) for name in (
                    "preflight_data_usage", "preflight_valuation", "read_valuation",
                    "revalidate_valuation", "admit_phase_source_archive_pair",
                    "revalidate_phase_source_archive_pair", "advance_phase_source_archive_floor",
                    "read_phase_source_archive_floor", "read_phase_source_archive_pair",
                    "preflight_archive_read", "counter_chain_commit_fence",
                ))
            ):
                _fail("PHASE_SOURCE_RUNTIME_OWNER_INCOMPLETE", "source_runtime.owner")
        try:
            profile_lease.assert_owner()
            archive._assert_open_lease()
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_SOURCE_RUNTIME_LEASE_NOT_CURRENT", "source_runtime.profile_lease") from exc
        for name, value in (
            ("registration", registration), ("profile_lease", profile_lease),
            ("account_id", account_id),
            ("origin_profile_binding_sha256", origin_profile_binding_sha256),
            ("configuration_digest", configuration_digest),
            ("configuration_schema", configuration_schema),
            ("source_clock", source_clock),
            ("data_usage_capability_factory", data_usage_capability_factory),
            ("provider_contract", provider_contract),
            ("catalog_entry", catalog_entry), ("archive", archive),
            ("_controlled", controlled),
        ):
            object.__setattr__(self, name, value)

    def assert_current(self, *, registry: object, entry: object) -> None:
        if (
            self._controlled
            or type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not _PRODUCTION_REGISTRY_ID
            or registry._runtime_source_binding is not self
            or registry._evidence_entry is not self.catalog_entry
            or entry is not self.catalog_entry
            or self.catalog_entry.provider_contract is not self.provider_contract
            or self.catalog_entry.evidence_owner.provider_contract is not self.provider_contract
            or self.archive._registry is not registry
            or self.archive._catalog_entry is not entry
            or self.archive._owner_binding is not self.catalog_entry.evidence_owner
            or self.archive._profile_lease is not self.profile_lease
            or self.provider_contract.counter_chain_snapshot_source is not self.archive
            or self.catalog_entry.evidence_owner.source_clock is not self.source_clock
            or _AUDITED_PHASE_SOURCE_FACTORY_CATALOG.get(
                self.registration.provider_contract_id
            ) is not self.registration
        ):
            _fail("PHASE_SOURCE_RUNTIME_BINDING_NOT_CURRENT", "source_runtime")
        self.assert_live_lease()

    def assert_live_lease(self) -> None:
        try:
            self.profile_lease.assert_owner()
            self.archive._assert_open_lease()
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_SOURCE_RUNTIME_LEASE_NOT_CURRENT", "source_runtime.profile_lease",
            ) from exc

    def assert_request(self, request: object) -> None:
        account_id = getattr(request, "account_id", None)
        if account_id is None:
            account_id = getattr(getattr(request, "phase_request", None), "account_id", None)
        if account_id != self.account_id:
            _fail("PHASE_SOURCE_RUNTIME_ACCOUNT_MISMATCH", "source_runtime.account_id")

    def assert_owner_state(self, owner_state: object) -> None:
        if (
            type(owner_state) is not _PhaseEvidenceOwnerState
            or owner_state._controlled
            or owner_state.configuration_digest != self.configuration_digest
            or owner_state.origin_profile_binding_sha256 != self.origin_profile_binding_sha256
            or owner_state.origin_account_id != self.account_id
        ):
            _fail("PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH", "source_runtime.owner_state")

    def assert_selection_owner_state(self, owner_state: object) -> None:
        if (
            type(owner_state) is not _PhaseSelectionOwnerState
            or owner_state._controlled
            or owner_state.configuration_digest != self.configuration_digest
        ):
            _fail("PHASE_SOURCE_RUNTIME_SELECTION_STATE_MISMATCH", "source_runtime.selection_owner_state")


_PHASE_SOURCE_STATE_DOMAIN = "AQN-PAPER-PHASE-SOURCE-OWNER-STATE/1"


def _phase_source_catalog_identity_locked(state: object) -> tuple[tuple[str, str, int], ...]:
    source_catalog = state.source_catalog
    factory_catalog = state.factory_catalog
    mapping_proxy_type = type(MappingProxyType({}))
    if type(source_catalog) is not mapping_proxy_type or type(factory_catalog) is not mapping_proxy_type:
        _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.catalog")
    identities: list[tuple[str, str, int]] = []
    for key, entry in source_catalog.items():
        if type(key) is not type or type(entry) is not _PhaseSelectionCatalogEntry or key is not type(entry):
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.source_catalog")
        identities.append(("source", f"{key.__module__}.{key.__qualname__}", id(entry)))
    for key, registration in factory_catalog.items():
        if (
            type(key) is not str
            or type(registration) is not _AuditedPhaseSourceFactoryRegistration
            or key != registration.provider_contract_id
        ):
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.factory_catalog")
        identities.append(("factory", key, id(registration)))
    return tuple(sorted(identities))


def _phase_source_state_digest_locked() -> str:
    """Hash original static catalogs without invoking readers or factories."""
    state = _PHASE_SOURCE_OWNER_STATE
    source_catalog = state.source_catalog
    factory_catalog = state.factory_catalog
    mapping_proxy_type = type(MappingProxyType({}))
    if type(source_catalog) is not mapping_proxy_type or type(factory_catalog) is not mapping_proxy_type:
        _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.catalog")

    factory_items = list(factory_catalog.items())
    for key, registration in factory_items:
        if (
            type(key) is not str
            or type(registration) is not _AuditedPhaseSourceFactoryRegistration
            or key != registration.provider_contract_id
        ):
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.factory_catalog")
    factory_entries: list[dict[str, object]] = []
    for key, registration in sorted(factory_items, key=lambda item: item[0]):
        factory = registration.factory
        if type(factory) is not type(_phase_provider_contract_identity_digest):
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.factory_catalog.factory")
        factory_entries.append({
            "provider_id": registration.provider_id,
            "provider_contract_id": registration.provider_contract_id,
            "contract_identity_sha256": registration.contract_identity_sha256,
            "exchanges": list(registration.exchanges),
            "phase_ids": list(registration.phase_ids),
            "factory_version": registration.factory_version,
            "factory_identity": id(factory),
            "read_setup_rights_identity": (
                None if registration.read_setup_rights is None else id(registration.read_setup_rights)
            ),
            "factory_module": getattr(factory, "__module__", None),
            "factory_qualname": getattr(factory, "__qualname__", None),
        })

    source_items = list(source_catalog.items())
    for key, entry in source_items:
        if type(key) is not type or type(entry) is not _PhaseSelectionCatalogEntry or key is not type(entry):
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.source_catalog")
    source_entries: list[dict[str, object]] = []
    for key, entry in sorted(
        source_items,
        key=lambda item: (item[0].__module__, item[0].__qualname__),
    ):
        contract = entry.provider_contract
        if type(contract) is not PhaseEvidenceProviderContract:
            _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.source_catalog.contract")
        declared_coverage = {
            "exchanges": list(contract.exchanges),
            "phase_ids": list(contract.phase_ids),
            "volume_semantics": list(contract.volume_semantics),
        }
        declared_coverage_bytes = json.dumps(
            declared_coverage, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        owner_bindings: list[dict[str, object]] = []
        for owner_kind, owner, callback_names in (
            ("selection", entry.owner, ("preflight", "revalidate", "revoke")),
            ("evidence", entry.evidence_owner, (
                "source_clock", "preflight", "preflight_terminal", "preflight_terminal_v2",
                "validate_source", "validate_terminal_source", "validate_terminal_source_v2",
                "revalidate", "revalidate_counter_chain", "revalidate_counter_chain_snapshot",
                "revoke", "read_valuation", "revalidate_valuation",
                "read_phase_source_archive_pair", "revalidate_phase_source_archive_pair",
            )),
        ):
            if owner is None:
                continue
            expected_type = _PhaseSelectionOwnerBinding if owner_kind == "selection" else _PhaseEvidenceOwnerBinding
            if type(owner) is not expected_type:
                _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.source_catalog.owner")
            owner_bindings.append({
                "kind": owner_kind,
                "controlled": owner._controlled,
                "owner_identity": id(owner.owner_identity),
                "callbacks": {
                    name: (None if getattr(owner, name) is None else id(getattr(owner, name)))
                    for name in callback_names
                },
            })
        archive = contract.counter_chain_snapshot_source
        source_entries.append({
            "entry_type": f"{key.__module__}.{key.__qualname__}",
            "controlled": entry._controlled,
            "provider_id": contract.provider_id,
            "provider_contract_id": contract.provider_contract_id,
            "provider_contract_sha256": _phase_provider_contract_identity_digest(contract),
            "rights_contract_id": contract.rights_contract_id,
            "revision_contract_id": contract.revision_contract_id,
            "declared_coverage": declared_coverage,
            "declared_coverage_sha256": hashlib.sha256(declared_coverage_bytes).hexdigest(),
            "reader_identities": {
                "evidence": id(contract.read_evidence),
                "artifact": id(contract.read_artifact),
                "counter_chain": None if contract.read_counter_chain is None else id(contract.read_counter_chain),
                "terminal": None if contract.read_phase_terminal_evidence is None else id(contract.read_phase_terminal_evidence),
                "terminal_v2": None if contract.read_phase_terminal_evidence_v2 is None else id(contract.read_phase_terminal_evidence_v2),
            },
            "archive_identity": None if archive is None else id(archive),
            "owners": owner_bindings,
        })

    body = {
        "domain": _PHASE_SOURCE_STATE_DOMAIN,
        "source_catalog": source_entries,
        "factory_catalog": factory_entries,
        "revocation_generation": state.revocation_generation,
    }
    canonical = json.dumps(
        body, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


@contextmanager
def _phase_source_catalog_mutation() -> Iterator[None]:
    """Fence replacement, qualification, and catalog revocation on the original maps."""
    thread_id = threading.get_ident()
    with _phase_source_owner_lock() as state:
        if state.pin_depth.get(thread_id, 0):
            _fail("PHASE_SOURCE_GENERATION_PIN_HELD", "owner.catalog")
        if state.mutation_depth.get(thread_id, 0):
            _fail("PHASE_SOURCE_OWNER_MUTATION_NESTED", "owner.catalog")
        state.mutation_depth[thread_id] = state.mutation_depth.get(thread_id, 0) + 1
        try:
            before_digest = _phase_source_state_digest_locked()
            before_identity = _phase_source_catalog_identity_locked(state)
            try:
                yield None
            finally:
                source_catalog = _AUDITED_PHASE_SOURCE_CATALOG
                factory_catalog = _AUDITED_PHASE_SOURCE_FACTORY_CATALOG
                mapping_proxy_type = type(MappingProxyType({}))
                if type(source_catalog) is not mapping_proxy_type or type(factory_catalog) is not mapping_proxy_type:
                    state.healthy = False
                    _fail("PHASE_SOURCE_CATALOG_INVALID", "owner.catalog")
                state.source_catalog = source_catalog
                state.factory_catalog = factory_catalog
                after_identity = _phase_source_catalog_identity_locked(state)
                if set(before_identity) - set(after_identity):
                    state.revocation_generation += 1
                after_digest = _phase_source_state_digest_locked()
                if after_digest != before_digest:
                    if state.generation is not None:
                        state.generation += 1
                    state.last_digest = after_digest
        finally:
            remaining = state.mutation_depth.get(thread_id, 0)
            if remaining <= 1:
                state.mutation_depth.pop(thread_id, None)
            else:
                state.mutation_depth[thread_id] = remaining - 1


def _is_exact_windows_ntp_commit_reader(source_clock: object) -> bool:
    if not callable(source_clock):
        return False
    try:
        from aq_next.paper_runtime_resources import WindowsNtpClock
    except Exception:
        return False
    owner = getattr(source_clock, "__self__", None)
    return (
        type(owner) is WindowsNtpClock
        and getattr(source_clock, "__func__", None) is WindowsNtpClock.commit_reading
    )


@dataclass(frozen=True)
class CanonicalPhaseManifestBlock:
    canonical_json: str
    manifest_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        _canonical_dto_payload(self, CanonicalPhaseManifestBlock, "manifest_digest", _validate_manifest_dto_shape)

    def as_dict(self) -> dict[str, Any]:
        return _canonical_dto_payload(self, CanonicalPhaseManifestBlock, "manifest_digest", _validate_manifest_dto_shape)


@dataclass(frozen=True)
class SourceObservationVersion:
    """Point-in-time audit view, never a source-usage capability."""

    published_at: datetime | None
    observed_at: datetime
    ingested_at: datetime
    revision: str
    source: str
    use_scope: str

    def __post_init__(self):
        instants = (self.observed_at, self.ingested_at)
        if self.published_at is not None:
            instants = (self.published_at, *instants)
        if (not all(isinstance(value, datetime) and value.utcoffset() is not None for value in instants)
                or self.observed_at > self.ingested_at
                or not self.revision or not self.source or self.use_scope != "DISPLAY_ONLY"):
            _fail("SOURCE_OBSERVATION_PROJECTION_INVALID", "source_observation")

    def known_at(self, cutoff):
        return (self.observed_at <= cutoff and self.ingested_at <= cutoff
                and (self.published_at is None or self.published_at <= cutoff))

    def as_dict(self):
        return {"published_at": self.published_at.isoformat() if self.published_at is not None else None,
                "observed_at": self.observed_at.isoformat(), "ingested_at": self.ingested_at.isoformat(),
                "revision": self.revision, "source": self.source, "use_scope": self.use_scope}


def select_source_version_before(versions, cutoff):
    """Select one version of the same source/object by locally known time."""
    return max((v for v in versions if v.known_at(cutoff)),
               key=lambda v: (v.observed_at, v.ingested_at, v.revision), default=None)


@dataclass(frozen=True)
class CanonicalPhaseEvidence:
    canonical_json: str
    evidence_digest: str
    request_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        _canonical_dto_payload(
            self, CanonicalPhaseEvidence, "evidence_digest", _validate_evidence_dto_shape,
            request_digest=self.request_digest,
        )

    def as_dict(self) -> dict[str, Any]:
        return _canonical_dto_payload(
            self, CanonicalPhaseEvidence, "evidence_digest", _validate_evidence_dto_shape,
            request_digest=self.request_digest,
        )


@dataclass(frozen=True)
class CanonicalPhaseCounterBaseline:
    canonical_json: str
    baseline_digest: str
    request_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        _canonical_dto_payload(
            self, CanonicalPhaseCounterBaseline, "baseline_digest", _validate_baseline_dto_shape,
            request_digest=self.request_digest,
        )

    def as_dict(self) -> dict[str, Any]:
        return _canonical_dto_payload(
            self, CanonicalPhaseCounterBaseline, "baseline_digest", _validate_baseline_dto_shape,
            request_digest=self.request_digest,
        )


def _sha(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


@dataclass(frozen=True, init=False)
class RegisteredPhaseSourceCapability:
    provider_id: str
    provider_contract_id: str
    registry_identity: object
    _registry: "PhaseEvidenceProviderRegistry"
    _catalog_entry: object

    def __init__(self, *, provider_id: str, provider_contract_id: str,
                 registry: "PhaseEvidenceProviderRegistry", registry_identity: object,
                 catalog_entry: object, _token: object) -> None:
        if _token is not _CAPABILITY_TOKEN:
            _fail("PHASE_CAPABILITY_CONSTRUCTOR_PRIVATE", "source_capability")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not registry_identity
            or not registry._is_registered_catalog_entry(catalog_entry)
            or catalog_entry is None
        ):
            _fail("PHASE_CAPABILITY_NOT_REGISTERED", "source_capability")
        object.__setattr__(self, "provider_id", _identifier(provider_id, "source_capability.provider_id"))
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "source_capability.provider_contract_id"))
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_catalog_entry", catalog_entry)


@dataclass(frozen=True, init=False)
class QualifiedPhaseEvidenceCapability:
    provider_contract_id: str
    request_digest: str
    evidence_digest: str
    registry_identity: object
    _registry: "PhaseEvidenceProviderRegistry"
    _source_capability: RegisteredPhaseSourceCapability

    def __init__(self, *, provider_contract_id: str, request_digest: str, evidence_digest: str,
                 registry: "PhaseEvidenceProviderRegistry", registry_identity: object,
                 source_capability: RegisteredPhaseSourceCapability,
                 _token: object) -> None:
        if _token is not _CAPABILITY_TOKEN:
            _fail("PHASE_CAPABILITY_CONSTRUCTOR_PRIVATE", "phase_capability")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not registry_identity
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability._registry is not registry
            or not registry._is_registered_evidence_entry(source_capability._catalog_entry)
        ):
            _fail("PHASE_CAPABILITY_NOT_REGISTERED", "phase_capability")
        if source_capability.registry_identity is not registry_identity:
            _fail("PHASE_CAPABILITY_REGISTRY_MISMATCH", "phase_capability")
        if source_capability.provider_contract_id != provider_contract_id:
            _fail("PHASE_CAPABILITY_PROVIDER_MISMATCH", "phase_capability")
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "phase_capability.provider_contract_id"))
        object.__setattr__(self, "request_digest", _digest(request_digest, "phase_capability.request_digest"))
        object.__setattr__(self, "evidence_digest", _digest(evidence_digest, "phase_capability.evidence_digest"))
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_source_capability", source_capability)

    def as_dict(self) -> dict[str, str]:
        return {
            "provider_contract_id": self.provider_contract_id,
            "request_digest": self.request_digest,
            "evidence_digest": self.evidence_digest,
            "qualification": "QUALIFIED",
        }


@dataclass(frozen=True)
class CanonicalPhaseCounterChainLink:
    """Pure /10 adjacency check; always UNQUALIFIED and never an authority."""

    canonical_json: str
    counter_chain_digest: str
    request_digest: str
    previous_request_digest: str
    evidence_digest: str
    baseline_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        if self.qualification != "UNQUALIFIED":
            _fail("PHASE_COUNTER_CHAIN_LINK_UNQUALIFIED_ONLY", "counter_chain_link.qualification")
        _digest(self.counter_chain_digest, "counter_chain_link.counter_chain_digest")
        _digest(self.request_digest, "counter_chain_link.request_digest")
        _digest(self.previous_request_digest, "counter_chain_link.previous_request_digest")
        _digest(self.evidence_digest, "counter_chain_link.evidence_digest")
        _digest(self.baseline_digest, "counter_chain_link.baseline_digest")
        try:
            payload = json.loads(self.canonical_json)
        except (TypeError, json.JSONDecodeError):
            _fail("PHASE_COUNTER_CHAIN_LINK_INVALID", "counter_chain_link.canonical_json")
        if (
            type(payload) is not dict
            or payload.get("schema_id") != PHASE_COUNTER_CHAIN_LINK_SCHEMA
            or payload.get("request_digest") != self.request_digest
            or payload.get("previous_request_digest") != self.previous_request_digest
            or payload.get("evidence_digest") != self.evidence_digest
            or payload.get("baseline_digest") != self.baseline_digest
            or _canonical(payload, "counter_chain_link") != self.canonical_json
            or _sha(self.canonical_json) != self.counter_chain_digest
        ):
            _fail("PHASE_COUNTER_CHAIN_LINK_INVALID", "counter_chain_link")

    def as_dict(self) -> dict[str, Any]:
        result = json.loads(self.canonical_json)
        result["counter_chain_digest"] = self.counter_chain_digest
        result["qualification"] = "UNQUALIFIED"
        return result


@dataclass(frozen=True)
class PhaseCounterChainOwnerRead:
    """Typed, untrusted pair snapshot from a future audited source owner.

    The single source/rights/revocation generation tuple is pair-wide: it
    covers both the current evidence row and its exact predecessor request and
    baseline. An admitted owner must monotonically advance the corresponding
    generation whenever either row, revision, availability, rights, or
    revocation state changes, and its pair revalidator must receive this whole
    DTO rather than only the current evidence.
    """

    schema_id: str
    request_digest: str
    status: str
    current_evidence: CanonicalPhaseEvidence | None
    previous_request: PhaseEvidenceRequest | None
    previous_baseline: CanonicalPhaseCounterBaseline | None
    counter_chain_digest: str | None
    rights_receipt_digest: str | None
    coverage_digest: str | None
    generation_scope: str | None
    source_generation: int | None
    rights_generation: int | None
    revocation_generation: int | None

    def __post_init__(self) -> None:
        if self.schema_id != PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA:
            _fail("PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA_INVALID", "owner_read.schema_id")
        _digest(self.request_digest, "owner_read.request_digest")
        if type(self.status) is not str or self.status not in {"PRESENT", "NOT_READY", "UNKNOWN", "PARTIAL", "ERROR"}:
            _fail("PHASE_COUNTER_CHAIN_OWNER_READ_STATUS_INVALID", "owner_read.status")
        fields_present = (
            self.current_evidence, self.previous_request, self.previous_baseline,
            self.counter_chain_digest, self.rights_receipt_digest,
            self.coverage_digest, self.generation_scope, self.source_generation, self.rights_generation,
            self.revocation_generation,
        )
        if self.status == "PRESENT":
            if (
                type(self.current_evidence) is not CanonicalPhaseEvidence
                or type(self.previous_request) is not PhaseEvidenceRequest
                or type(self.previous_baseline) is not CanonicalPhaseCounterBaseline
            ):
                _fail("PHASE_COUNTER_CHAIN_OWNER_READ_SHAPE_INVALID", "owner_read")
            for name in ("counter_chain_digest", "rights_receipt_digest", "coverage_digest"):
                _digest(getattr(self, name), f"owner_read.{name}")
            if self.generation_scope != PHASE_COUNTER_CHAIN_GENERATION_SCOPE:
                _fail("PHASE_COUNTER_CHAIN_OWNER_READ_GENERATION_SCOPE_INVALID", "owner_read.generation_scope")
            for name in ("source_generation", "rights_generation", "revocation_generation"):
                value = getattr(self, name)
                if type(value) is not int or value < 0:
                    _fail("PHASE_COUNTER_CHAIN_OWNER_READ_SHAPE_INVALID", f"owner_read.{name}")
        elif any(value is not None for value in fields_present):
            _fail("PHASE_COUNTER_CHAIN_OWNER_READ_SHAPE_INVALID", "owner_read")

    def as_dict(self) -> dict[str, Any]:
        return {
            "schema_id": self.schema_id,
            "request_digest": self.request_digest,
            "status": self.status,
            "current_evidence": self.current_evidence.as_dict() if self.current_evidence else None,
            "previous_request": self.previous_request.as_dict() if self.previous_request else None,
            "previous_baseline": self.previous_baseline.as_dict() if self.previous_baseline else None,
            "counter_chain_digest": self.counter_chain_digest,
            "rights_receipt_digest": self.rights_receipt_digest,
            "coverage_digest": self.coverage_digest,
            "generation_scope": self.generation_scope,
            "source_generation": self.source_generation,
            "rights_generation": self.rights_generation,
            "revocation_generation": self.revocation_generation,
        }


@dataclass(frozen=True, init=False)
class QualifiedPhaseCounterChainCapability:
    provider_contract_id: str
    request_digest: str
    evidence_digest: str
    previous_request_digest: str
    baseline_digest: str
    counter_chain_digest: str
    atomic_snapshot_receipt_digest: str
    source_archive_schema_id: str | None
    source_archive_sequence: int | None
    source_archive_digest: str | None
    source_archive_pair_digest: str | None
    rights_receipt_digest: str
    coverage_digest: str
    generation_scope: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    registry_identity: object
    _source_capability: RegisteredPhaseSourceCapability

    def __init__(
        self, *, provider_contract_id: str, request_digest: str,
        evidence_digest: str, previous_request_digest: str,
        baseline_digest: str, counter_chain_digest: str,
        atomic_snapshot_receipt_digest: str,
        rights_receipt_digest: str, coverage_digest: str,
        generation_scope: str,
        source_generation: int, rights_generation: int,
        revocation_generation: int, registry_identity: object,
        source_capability: RegisteredPhaseSourceCapability,
        source_archive_schema_id: str | None = None,
        source_archive_sequence: int | None = None,
        source_archive_digest: str | None = None,
        source_archive_pair_digest: str | None = None,
        _token: object = None,
    ) -> None:
        if _token is not _COUNTER_CHAIN_CAPABILITY_TOKEN:
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_CONSTRUCTOR_PRIVATE", "counter_chain_capability")
        source_registry = (
            source_capability._registry
            if type(source_capability) is RegisteredPhaseSourceCapability
            else None
        )
        if (
            type(source_capability) is not RegisteredPhaseSourceCapability
            or type(source_registry) is not PhaseEvidenceProviderRegistry
            or source_registry._identity is not registry_identity
            or source_capability.registry_identity is not registry_identity
            or source_capability.provider_contract_id != provider_contract_id
            or not source_registry._is_registered_evidence_entry(source_capability._catalog_entry)
        ):
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_REGISTERED", "counter_chain_capability")
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "counter_chain_capability.provider_contract_id"))
        object.__setattr__(self, "request_digest", _digest(request_digest, "counter_chain_capability.request_digest"))
        object.__setattr__(self, "evidence_digest", _digest(evidence_digest, "counter_chain_capability.evidence_digest"))
        object.__setattr__(self, "previous_request_digest", _digest(previous_request_digest, "counter_chain_capability.previous_request_digest"))
        object.__setattr__(self, "baseline_digest", _digest(baseline_digest, "counter_chain_capability.baseline_digest"))
        object.__setattr__(self, "counter_chain_digest", _digest(counter_chain_digest, "counter_chain_capability.counter_chain_digest"))
        object.__setattr__(self, "atomic_snapshot_receipt_digest", _digest(atomic_snapshot_receipt_digest, "counter_chain_capability.atomic_snapshot_receipt_digest"))
        archive_fields = (
            source_archive_schema_id, source_archive_sequence,
            source_archive_digest, source_archive_pair_digest,
        )
        if all(value is None for value in archive_fields):
            pass
        elif (
            source_archive_schema_id != "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1"
            or type(source_archive_sequence) is not int
            or source_archive_sequence < 1
        ):
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_INVALID", "counter_chain_capability.source_archive")
        else:
            _digest(source_archive_digest, "counter_chain_capability.source_archive_digest")
            _digest(source_archive_pair_digest, "counter_chain_capability.source_archive_pair_digest")
        object.__setattr__(self, "source_archive_schema_id", source_archive_schema_id)
        object.__setattr__(self, "source_archive_sequence", source_archive_sequence)
        object.__setattr__(self, "source_archive_digest", source_archive_digest)
        object.__setattr__(self, "source_archive_pair_digest", source_archive_pair_digest)
        object.__setattr__(self, "rights_receipt_digest", _digest(rights_receipt_digest, "counter_chain_capability.rights_receipt_digest"))
        object.__setattr__(self, "coverage_digest", _digest(coverage_digest, "counter_chain_capability.coverage_digest"))
        if generation_scope != PHASE_COUNTER_CHAIN_GENERATION_SCOPE:
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_INVALID", "counter_chain_capability.generation_scope")
        object.__setattr__(self, "generation_scope", generation_scope)
        for name, value in (
            ("source_generation", source_generation),
            ("rights_generation", rights_generation),
            ("revocation_generation", revocation_generation),
        ):
            if type(value) is not int or value < 0:
                _fail("PHASE_COUNTER_CHAIN_CAPABILITY_INVALID", f"counter_chain_capability.{name}")
            object.__setattr__(self, name, value)
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_source_capability", source_capability)

    def as_dict(self) -> dict[str, Any]:
        return {
            "provider_contract_id": self.provider_contract_id,
            "evidence_class": self.evidence_class,
            "request_digest": self.request_digest,
            "evidence_digest": self.evidence_digest,
            "previous_request_digest": self.previous_request_digest,
            "baseline_digest": self.baseline_digest,
            "counter_chain_digest": self.counter_chain_digest,
            "atomic_snapshot_receipt_digest": self.atomic_snapshot_receipt_digest,
            "source_archive_schema_id": self.source_archive_schema_id,
            "source_archive_sequence": self.source_archive_sequence,
            "source_archive_digest": self.source_archive_digest,
            "source_archive_pair_digest": self.source_archive_pair_digest,
            "rights_receipt_digest": self.rights_receipt_digest,
            "coverage_digest": self.coverage_digest,
            "generation_scope": self.generation_scope,
            "source_generation": self.source_generation,
            "rights_generation": self.rights_generation,
            "revocation_generation": self.revocation_generation,
            "qualification": "CONTROLLED" if self.evidence_class == "CONTROLLED" else "QUALIFIED",
        }

    @property
    def evidence_class(self) -> str:
        registry = self._source_capability._registry
        return "CONTROLLED" if registry._is_controlled_evidence_registry else "SOURCE"


@dataclass(frozen=True)
class PhaseCounterChainResolution:
    status: str
    request_digest: str
    counter_chain_digest: str | None
    capability: QualifiedPhaseCounterChainCapability | None
    code: str

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"QUALIFIED", "NOT_READY", "UNKNOWN", "PARTIAL", "ERROR"}:
            _fail("PHASE_COUNTER_CHAIN_RESOLUTION_STATUS_INVALID", "resolution.status")
        _digest(self.request_digest, "resolution.request_digest")
        _identifier(self.code, "resolution.code")
        if self.status == "QUALIFIED":
            if (
                type(self.capability) is not QualifiedPhaseCounterChainCapability
                or self.counter_chain_digest != self.capability.counter_chain_digest
                or self.request_digest != self.capability.request_digest
            ):
                _fail("PHASE_COUNTER_CHAIN_RESOLUTION_SHAPE_INVALID", "resolution")
        elif self.capability is not None or self.counter_chain_digest is not None:
            _fail("PHASE_COUNTER_CHAIN_RESOLUTION_SHAPE_INVALID", "resolution")

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "request_digest": self.request_digest,
            "counter_chain_digest": self.counter_chain_digest,
            "capability": self.capability.as_dict() if self.capability else None,
            "code": self.code,
        }


@dataclass(frozen=True, init=False, repr=False)
class PhaseCounterChainObservation:
    """Immutable data projection from one revalidated registry-held chain."""

    schema_id: str
    evidence_class: str
    provider_contract_id: str
    request_digest: str
    previous_request_digest: str
    evidence_digest: str
    baseline_digest: str
    counter_chain_digest: str
    atomic_snapshot_receipt_digest: str
    source_archive_schema_id: str | None
    source_archive_sequence: int | None
    source_archive_digest: str | None
    source_archive_pair_digest: str | None
    rights_receipt_digest: str
    coverage_digest: str
    generation_scope: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    exchange: str
    instrument_id: str
    target_date: str
    phase_id: str
    session_id: str
    previous_source_record_id: str
    previous_source_revision_id: str
    previous_raw_payload_sha256: str
    previous_source_as_of: str
    previous_publisher_available_at: str
    previous_acquired_at: str
    previous_available_at: str
    current_source_record_id: str
    current_source_revision_id: str
    current_source_revision_parent_sha256: str | None
    current_raw_payload_sha256: str
    current_source_as_of: str
    current_publisher_available_at: str
    current_acquired_at: str
    current_available_at: str
    knowledge_cutoff: str
    event_at: str
    physical_identity: tuple[str, ...]
    physical_interval_start: str
    physical_interval_end: str
    previous_cumulative_shares: int
    current_cumulative_shares: int
    increment_shares: int
    _registry: "PhaseEvidenceProviderRegistry"
    _capability: QualifiedPhaseCounterChainCapability

    def __init__(
        self,
        *,
        values: Mapping[str, Any],
        registry: "PhaseEvidenceProviderRegistry",
        capability: QualifiedPhaseCounterChainCapability,
        _token: object,
    ) -> None:
        if _token is not _COUNTER_CHAIN_OBSERVATION_TOKEN:
            _fail("PHASE_COUNTER_CHAIN_OBSERVATION_CONSTRUCTOR_PRIVATE", "counter_chain_observation")
        if (
            type(values) is not dict
            or tuple(values) != _PHASE_COUNTER_CHAIN_OBSERVATION_FIELDS
            or type(registry) is not PhaseEvidenceProviderRegistry
            or type(capability) is not QualifiedPhaseCounterChainCapability
            or capability._source_capability._registry is not registry
            or values.get("schema_id") != PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA
            or values.get("evidence_class") != capability.evidence_class
            or values.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
        ):
            _fail("PHASE_COUNTER_CHAIN_OBSERVATION_SHAPE_INVALID", "counter_chain_observation")
        digest_fields = (
            "request_digest", "previous_request_digest", "evidence_digest",
            "baseline_digest", "counter_chain_digest", "rights_receipt_digest",
            "atomic_snapshot_receipt_digest",
            "coverage_digest", "previous_raw_payload_sha256",
            "current_raw_payload_sha256",
        )
        for name in digest_fields:
            _digest(values[name], f"counter_chain_observation.{name}")
        archive_fields = (
            values["source_archive_schema_id"], values["source_archive_sequence"],
            values["source_archive_digest"], values["source_archive_pair_digest"],
        )
        if all(value is None for value in archive_fields):
            pass
        elif (
            values["source_archive_schema_id"] != "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1"
            or type(values["source_archive_sequence"]) is not int
            or values["source_archive_sequence"] < 1
        ):
            _fail("PHASE_COUNTER_CHAIN_OBSERVATION_SHAPE_INVALID", "counter_chain_observation.source_archive")
        else:
            _digest(values["source_archive_digest"], "counter_chain_observation.source_archive_digest")
            _digest(values["source_archive_pair_digest"], "counter_chain_observation.source_archive_pair_digest")
        for name in ("source_generation", "rights_generation", "revocation_generation"):
            value = values[name]
            if type(value) is not int or value < 0:
                _fail("PHASE_COUNTER_CHAIN_OBSERVATION_SHAPE_INVALID", f"counter_chain_observation.{name}")
        for name in (
            "provider_contract_id", "exchange", "instrument_id", "phase_id",
            "session_id", "previous_source_record_id", "previous_source_revision_id",
            "current_source_record_id", "current_source_revision_id",
        ):
            _identifier(values[name], f"counter_chain_observation.{name}")
        _date(values["target_date"], "counter_chain_observation.target_date")
        if values["current_source_revision_parent_sha256"] is not None:
            _digest(values["current_source_revision_parent_sha256"], "counter_chain_observation.current_source_revision_parent_sha256")
        for name in (
            "previous_source_as_of", "previous_publisher_available_at",
            "previous_acquired_at", "previous_available_at", "current_source_as_of",
            "current_publisher_available_at", "current_acquired_at",
            "current_available_at", "knowledge_cutoff", "event_at",
            "physical_interval_start", "physical_interval_end",
        ):
            _instant(values[name], f"counter_chain_observation.{name}")
        identity = values["physical_identity"]
        if type(identity) is not tuple or not identity or any(type(part) is not str or not part for part in identity):
            _fail("PHASE_COUNTER_CHAIN_OBSERVATION_SHAPE_INVALID", "counter_chain_observation.physical_identity")
        start = _instant(values["physical_interval_start"], "counter_chain_observation.physical_interval_start")
        end = _instant(values["physical_interval_end"], "counter_chain_observation.physical_interval_end")
        previous = _strict_int(values["previous_cumulative_shares"], "counter_chain_observation.previous_cumulative_shares")
        current = _strict_int(values["current_cumulative_shares"], "counter_chain_observation.current_cumulative_shares")
        increment = _strict_int(values["increment_shares"], "counter_chain_observation.increment_shares", minimum=1)
        if (
            start >= end
            or values["event_at"] != values["physical_interval_end"]
            or current <= previous
            or current - previous != increment
            or values["provider_contract_id"] != capability.provider_contract_id
            or values["request_digest"] != capability.request_digest
            or values["previous_request_digest"] != capability.previous_request_digest
            or values["evidence_digest"] != capability.evidence_digest
            or values["baseline_digest"] != capability.baseline_digest
            or values["counter_chain_digest"] != capability.counter_chain_digest
            or values["atomic_snapshot_receipt_digest"] != capability.atomic_snapshot_receipt_digest
            or values["source_archive_schema_id"] != capability.source_archive_schema_id
            or values["source_archive_sequence"] != capability.source_archive_sequence
            or values["source_archive_digest"] != capability.source_archive_digest
            or values["source_archive_pair_digest"] != capability.source_archive_pair_digest
            or values["rights_receipt_digest"] != capability.rights_receipt_digest
            or values["coverage_digest"] != capability.coverage_digest
            or values["source_generation"] != capability.source_generation
            or values["rights_generation"] != capability.rights_generation
            or values["revocation_generation"] != capability.revocation_generation
        ):
            _fail("PHASE_COUNTER_CHAIN_OBSERVATION_BINDING_MISMATCH", "counter_chain_observation")
        for name in _PHASE_COUNTER_CHAIN_OBSERVATION_FIELDS:
            object.__setattr__(self, name, values[name])
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_capability", capability)

    def as_dict(self) -> dict[str, Any]:
        result = {name: getattr(self, name) for name in _PHASE_COUNTER_CHAIN_OBSERVATION_FIELDS}
        result["physical_identity"] = list(self.physical_identity)
        return result


_RESULT_STATUSES = frozenset({"PRESENT", "NO_EVENT", "BASELINE_ONLY", "UNKNOWN", "PARTIAL", "ERROR", "NOT_READY"})


@dataclass(frozen=True)
class PhaseEvidenceResult:
    status: str
    request_digest: str
    evidence: CanonicalPhaseEvidence | None
    baseline: CanonicalPhaseCounterBaseline | None
    capability: QualifiedPhaseEvidenceCapability | None
    code: str

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in _RESULT_STATUSES:
            _fail("PHASE_RESULT_STATUS_INVALID", "result.status")
        _digest(self.request_digest, "result.request_digest")
        _identifier(self.code, "result.code")
        if self.status in {"PRESENT", "NO_EVENT"}:
            if type(self.evidence) is not CanonicalPhaseEvidence or type(self.capability) is not QualifiedPhaseEvidenceCapability or self.baseline is not None:
                _fail("PHASE_RESULT_SHAPE_INVALID", "result")
            if (
                self.evidence.request_digest != self.request_digest
                or self.capability.request_digest != self.request_digest
                or self.capability.evidence_digest != self.evidence.evidence_digest
            ):
                _fail("PHASE_RESULT_BINDING_MISMATCH", "result")
        elif self.status == "BASELINE_ONLY":
            if type(self.baseline) is not CanonicalPhaseCounterBaseline or self.evidence is not None or self.capability is not None:
                _fail("PHASE_RESULT_SHAPE_INVALID", "result")
            if self.baseline.request_digest != self.request_digest:
                _fail("PHASE_RESULT_BINDING_MISMATCH", "result")
        elif self.evidence is not None or self.baseline is not None or self.capability is not None:
            _fail("PHASE_RESULT_SHAPE_INVALID", "result")

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "request_digest": self.request_digest,
            "evidence": self.evidence.as_dict() if self.evidence else None,
            "baseline": self.baseline.as_dict() if self.baseline else None,
            "capability": self.capability.as_dict() if self.capability else None,
            "code": self.code,
        }


def _phase_order_terminal_request_dict(
    request: "PhaseOrderTerminalEvidenceRequest",
) -> dict[str, Any]:
    if type(request) is not PhaseOrderTerminalEvidenceRequest:
        _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request")
    result = {item.name: getattr(request, item.name) for item in fields(PhaseOrderTerminalEvidenceRequest)}
    if tuple(result) != _PHASE_ORDER_TERMINAL_REQUEST_FIELDS:
        _fail("PHASE_TERMINAL_REQUEST_SCHEMA_INVALID", "terminal_request")
    if result["schema_id"] != PHASE_ORDER_TERMINAL_REQUEST_SCHEMA:
        _fail("PHASE_TERMINAL_REQUEST_SCHEMA_INVALID", "terminal_request.schema_id")
    terminal_kind = result["terminal_kind"]
    if type(terminal_kind) is not str or terminal_kind not in {"SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"}:
        _fail("PHASE_TERMINAL_KIND_INVALID", "terminal_request.terminal_kind")
    for name in ("account_id", "order_id"):
        _identifier(result[name], f"terminal_request.{name}")
    _strict_int(result["expected_ledger_version"], "terminal_request.expected_ledger_version")
    for name in ("terms_digest", "execution_policy_digest", "phase_manifest_digest", "phase_evidence_digest", "confirmed_fill_history_digest"):
        _digest(result[name], f"terminal_request.{name}")
    phase_request = result["phase_request"]
    if type(phase_request) is not PhaseEvidenceRequest:
        _fail("PHASE_TERMINAL_PHASE_REQUEST_TYPE_INVALID", "terminal_request.phase_request")
    if (
        phase_request.phase_id != "FIXED_PRICE_MATCH"
        or phase_request.order_kind != "CLOSING_PRICE"
        or phase_request.order_id != result["order_id"]
        or phase_request.execution_policy_digest != result["execution_policy_digest"]
        or _instant(phase_request.accepted_at, "terminal_request.phase_request.accepted_at")
        != _instant(result["accepted_at"], "terminal_request.accepted_at")
    ):
        _fail("PHASE_TERMINAL_PHASE_REQUEST_BINDING_MISMATCH", "terminal_request.phase_request")
    if result["terminal_kind"] == "SSE_PAF_SUSPENSION_INVALIDATION" and phase_request.exchange != "SSE":
        _fail("PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH", "terminal_request.exchange")
    _strict_int(result["phase_accept_sequence"], "terminal_request.phase_accept_sequence")
    _strict_int(result["remaining_quantity"], "terminal_request.remaining_quantity", minimum=1)
    _instant(result["accepted_at"], "terminal_request.accepted_at")
    _canonical({
        **result,
        "phase_request": phase_request.as_dict(),
    }, "terminal_request")
    return result


def _phase_order_terminal_request_canonical(request: "PhaseOrderTerminalEvidenceRequest") -> str:
    value = _phase_order_terminal_request_dict(request)
    return _canonical({
        **value,
        "phase_request": value["phase_request"].as_dict(),
    }, "terminal_request")


@dataclass(frozen=True)
class PhaseOrderTerminalEvidenceRequest:
    schema_id: str
    terminal_kind: str
    account_id: str
    order_id: str
    expected_ledger_version: int
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    phase_request: PhaseEvidenceRequest
    phase_evidence_digest: str
    accepted_at: str
    phase_accept_sequence: int
    remaining_quantity: int
    confirmed_fill_history_digest: str

    def __post_init__(self) -> None:
        _phase_order_terminal_request_dict(self)

    @property
    def request_digest(self) -> str:
        return _sha(_phase_order_terminal_request_canonical(self))

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_phase_order_terminal_request_canonical(self))


@dataclass(frozen=True)
class CanonicalPhaseOrderTerminalEvidence:
    canonical_json: str
    evidence_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        if self.qualification != "UNQUALIFIED":
            _fail("PHASE_TERMINAL_EVIDENCE_UNQUALIFIED_ONLY", "terminal_evidence.qualification")
        _digest(self.evidence_digest, "terminal_evidence.evidence_digest")
        try:
            value = json.loads(self.canonical_json)
        except (TypeError, json.JSONDecodeError):
            _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence.canonical_json")
        if (
            type(value) is not dict
            or _canonical(value, "terminal_evidence") != self.canonical_json
            or _sha(self.canonical_json) != self.evidence_digest
        ):
            _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence")

    def as_dict(self) -> dict[str, Any]:
        value = json.loads(self.canonical_json)
        value["evidence_digest"] = self.evidence_digest
        value["qualification"] = "UNQUALIFIED"
        return value


@dataclass(frozen=True, init=False)
class QualifiedPhaseOrderTerminalEvidenceCapability:
    provider_contract_id: str
    request_digest: str
    evidence_digest: str
    registry_identity: object
    _registry: "PhaseEvidenceProviderRegistry"
    _source_capability: RegisteredPhaseSourceCapability

    def __init__(
        self, *, provider_contract_id: str, request_digest: str, evidence_digest: str,
        registry: "PhaseEvidenceProviderRegistry", registry_identity: object,
        source_capability: RegisteredPhaseSourceCapability, _token: object,
    ) -> None:
        if _token is not _PHASE_TERMINAL_CAPABILITY_TOKEN:
            _fail("PHASE_TERMINAL_CAPABILITY_CONSTRUCTOR_PRIVATE", "terminal_capability")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not registry_identity
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability._registry is not registry
            or not registry._is_registered_evidence_entry(source_capability._catalog_entry)
            or source_capability.provider_contract_id != provider_contract_id
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_REGISTERED", "terminal_capability")
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "terminal_capability.provider_contract_id"))
        object.__setattr__(self, "request_digest", _digest(request_digest, "terminal_capability.request_digest"))
        object.__setattr__(self, "evidence_digest", _digest(evidence_digest, "terminal_capability.evidence_digest"))
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_source_capability", source_capability)

    def as_dict(self) -> dict[str, str]:
        return {
            "provider_contract_id": self.provider_contract_id,
            "request_digest": self.request_digest,
            "evidence_digest": self.evidence_digest,
            "qualification": "QUALIFIED",
        }


@dataclass(frozen=True)
class PhaseOrderTerminalEvidenceResolution:
    status: str
    request_digest: str
    evidence: CanonicalPhaseOrderTerminalEvidence | None
    capability: QualifiedPhaseOrderTerminalEvidenceCapability | None
    code: str

    def __post_init__(self) -> None:
        if self.status not in {"QUALIFIED", "NOT_READY", "UNKNOWN", "ERROR"}:
            _fail("PHASE_TERMINAL_RESOLUTION_STATUS_INVALID", "terminal_resolution.status")
        _digest(self.request_digest, "terminal_resolution.request_digest")
        _identifier(self.code, "terminal_resolution.code")
        if self.status == "QUALIFIED":
            if (
                type(self.evidence) is not CanonicalPhaseOrderTerminalEvidence
                or type(self.capability) is not QualifiedPhaseOrderTerminalEvidenceCapability
                or self.request_digest != self.capability.request_digest
                or self.evidence.evidence_digest != self.capability.evidence_digest
            ):
                _fail("PHASE_TERMINAL_RESOLUTION_SHAPE_INVALID", "terminal_resolution")
        elif self.evidence is not None or self.capability is not None:
            _fail("PHASE_TERMINAL_RESOLUTION_SHAPE_INVALID", "terminal_resolution")

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "request_digest": self.request_digest,
            "evidence": self.evidence.as_dict() if self.evidence else None,
            "capability": self.capability.as_dict() if self.capability else None,
            "code": self.code,
        }


def _phase_order_terminal_request_v2_dict(
    request: "PhaseOrderTerminalEvidenceRequestV2",
) -> dict[str, Any]:
    if type(request) is not PhaseOrderTerminalEvidenceRequestV2:
        _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request_v2")
    result = {item.name: getattr(request, item.name) for item in fields(PhaseOrderTerminalEvidenceRequestV2)}
    if tuple(result) != _PHASE_ORDER_TERMINAL_REQUEST_V2_FIELDS:
        _fail("PHASE_TERMINAL_REQUEST_SCHEMA_INVALID", "terminal_request_v2")
    if result["schema_id"] != PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA:
        _fail("PHASE_TERMINAL_REQUEST_SCHEMA_INVALID", "terminal_request_v2.schema_id")
    terminal_kind = _text(result["terminal_kind"], "terminal_request_v2.terminal_kind")
    if terminal_kind not in {"SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"}:
        _fail("PHASE_TERMINAL_KIND_INVALID", "terminal_request_v2.terminal_kind")
    for name in ("account_id", "order_id"):
        _identifier(result[name], f"terminal_request_v2.{name}")
    _strict_int(result["expected_ledger_version"], "terminal_request_v2.expected_ledger_version")
    for name in (
        "command_key_digest", "terms_digest", "execution_policy_digest",
        "phase_manifest_digest", "confirmed_fill_history_digest",
    ):
        _digest(result[name], f"terminal_request_v2.{name}")
    if _text(result["phase_id"], "terminal_request_v2.phase_id") != "FIXED_PRICE_MATCH":
        _fail("PHASE_TERMINAL_PHASE_INVALID", "terminal_request_v2.phase_id")
    exchange = _text(result["exchange"], "terminal_request_v2.exchange")
    if exchange not in {"SSE", "SZSE"}:
        _fail("PHASE_TERMINAL_EXCHANGE_INVALID", "terminal_request_v2.exchange")
    instrument = _text(result["instrument_id"], "terminal_request_v2.instrument_id")
    canonical = canonical_instrument_identity(instrument)
    if type(canonical) is not str or canonical != instrument or not canonical.startswith(("CN.SH.", "CN.SZ.")):
        _fail("PHASE_TERMINAL_INSTRUMENT_INVALID", "terminal_request_v2.instrument_id")
    if (exchange == "SSE") != canonical.startswith("CN.SH."):
        _fail("PHASE_TERMINAL_EXCHANGE_MISMATCH", "terminal_request_v2.instrument_id")
    target_date = result["target_date"]
    if type(target_date) is not str or _DATE_RE.fullmatch(target_date) is None:
        _fail("PHASE_TERMINAL_DATE_INVALID", "terminal_request_v2.target_date")
    try:
        parsed_date = date.fromisoformat(target_date)
    except ValueError:
        _fail("PHASE_TERMINAL_DATE_INVALID", "terminal_request_v2.target_date")
    if parsed_date.isoformat() != target_date:
        _fail("PHASE_TERMINAL_DATE_INVALID", "terminal_request_v2.target_date")
    accepted_at = _instant(result["accepted_at"], "terminal_request_v2.accepted_at")
    result["accepted_at"] = _instant_text(accepted_at)
    if accepted_at.astimezone(_SHANGHAI).date().isoformat() != target_date:
        _fail("PHASE_TERMINAL_ACCEPTANCE_DATE_MISMATCH", "terminal_request_v2.accepted_at")
    endpoint = datetime.fromisoformat(f"{target_date}T15:30:00+08:00").astimezone(_UTC)
    if accepted_at >= endpoint:
        _fail("PHASE_TERMINAL_ACCEPTANCE_AFTER_ENDPOINT", "terminal_request_v2.accepted_at")
    if terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        if exchange != "SSE":
            _fail("PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH", "terminal_request_v2.exchange")
        close = datetime.fromisoformat(f"{target_date}T15:00:00+08:00").astimezone(_UTC)
        if accepted_at >= close:
            _fail("PHASE_TERMINAL_ORDER_NOT_PRE_CLOSE", "terminal_request_v2.accepted_at")
    _strict_int(result["phase_accept_sequence"], "terminal_request_v2.phase_accept_sequence", minimum=1)
    accepted = _strict_int(result["accepted_quantity"], "terminal_request_v2.accepted_quantity", minimum=1)
    filled = _strict_int(result["confirmed_filled_quantity"], "terminal_request_v2.confirmed_filled_quantity")
    remaining = _strict_int(result["remaining_quantity"], "terminal_request_v2.remaining_quantity", minimum=1)
    if accepted != filled + remaining:
        _fail("PHASE_TERMINAL_QUANTITY_BINDING_MISMATCH", "terminal_request_v2.quantities")
    _canonical(result, "terminal_request_v2")
    return result


def _phase_order_terminal_request_v2_canonical(request: "PhaseOrderTerminalEvidenceRequestV2") -> str:
    return _canonical(_phase_order_terminal_request_v2_dict(request), "terminal_request_v2")


@dataclass(frozen=True)
class PhaseOrderTerminalEvidenceRequestV2:
    schema_id: str
    terminal_kind: str
    account_id: str
    order_id: str
    expected_ledger_version: int
    command_key_digest: str
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    phase_id: str
    exchange: str
    instrument_id: str
    target_date: str
    accepted_at: str
    phase_accept_sequence: int
    accepted_quantity: int
    confirmed_filled_quantity: int
    remaining_quantity: int
    confirmed_fill_history_digest: str

    def __post_init__(self) -> None:
        _phase_order_terminal_request_v2_dict(self)

    @property
    def request_digest(self) -> str:
        return _sha(_phase_order_terminal_request_v2_canonical(self))

    def as_dict(self) -> dict[str, Any]:
        return json.loads(_phase_order_terminal_request_v2_canonical(self))


def _validate_terminal_evidence_v2_shape(value: dict[str, Any]) -> None:
    if set(value) != _PHASE_ORDER_TERMINAL_EVIDENCE_V2_FIELDS:
        _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence_v2")
    if _text(value["schema_id"], "terminal_evidence_v2.schema_id") != PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA:
        _fail("PHASE_TERMINAL_EVIDENCE_SCHEMA_INVALID", "terminal_evidence_v2.schema_id")
    _digest(value["request_digest"], "terminal_evidence_v2.request_digest")
    for name in ("provider_id", "provider_contract_id", "issuer_id", "source_record_id", "source_revision_id"):
        _identifier(value[name], f"terminal_evidence_v2.{name}")
    terminal_kind = _text(value["terminal_kind"], "terminal_evidence_v2.terminal_kind")
    if terminal_kind not in {"SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"}:
        _fail("PHASE_TERMINAL_KIND_INVALID", "terminal_evidence_v2.terminal_kind")
    phase_id = _text(value["phase_id"], "terminal_evidence_v2.phase_id")
    exchange = _text(value["exchange"], "terminal_evidence_v2.exchange")
    if phase_id != "FIXED_PRICE_MATCH" or exchange not in {"SSE", "SZSE"}:
        _fail("PHASE_TERMINAL_EVIDENCE_BINDING_MISMATCH", "terminal_evidence_v2")
    instrument = _identifier(value["instrument_id"], "terminal_evidence_v2.instrument_id")
    canonical = canonical_instrument_identity(instrument)
    if (
        type(canonical) is not str or canonical != instrument
        or (exchange == "SSE") != canonical.startswith("CN.SH.")
    ):
        _fail("PHASE_TERMINAL_EXCHANGE_MISMATCH", "terminal_evidence_v2.instrument_id")
    if type(value["target_date"]) is not str or _DATE_RE.fullmatch(value["target_date"]) is None:
        _fail("PHASE_TERMINAL_DATE_INVALID", "terminal_evidence_v2.target_date")
    if value["source_revision_parent_sha256"] is not None:
        _digest(value["source_revision_parent_sha256"], "terminal_evidence_v2.source_revision_parent_sha256")
    _digest(value["raw_payload_sha256"], "terminal_evidence_v2.raw_payload_sha256")
    for name in ("source_as_of", "publisher_available_at", "acquired_at", "available_at"):
        _instant(value[name], f"terminal_evidence_v2.{name}")
    _identifier(value["rights_evidence_id"], "terminal_evidence_v2.rights_evidence_id")
    _validate_refs(value["source_evidence_refs"], "terminal_evidence_v2.source_evidence_refs")


@dataclass(frozen=True)
class CanonicalPhaseOrderTerminalEvidenceV2:
    canonical_json: str
    evidence_digest: str
    qualification: str = "UNQUALIFIED"

    def __post_init__(self) -> None:
        if self.qualification != "UNQUALIFIED":
            _fail("PHASE_TERMINAL_EVIDENCE_UNQUALIFIED_ONLY", "terminal_evidence_v2.qualification")
        _digest(self.evidence_digest, "terminal_evidence_v2.evidence_digest")
        parsed = _parse_canonical_json(self.canonical_json, "terminal_evidence_v2.canonical_json")
        _validate_terminal_evidence_v2_shape(parsed)
        if _sha(self.canonical_json) != self.evidence_digest:
            _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence_v2.digest")

    def as_dict(self) -> dict[str, Any]:
        value = json.loads(self.canonical_json)
        value["evidence_digest"] = self.evidence_digest
        value["qualification"] = "UNQUALIFIED"
        return value


@dataclass(frozen=True, init=False, repr=False)
class QualifiedPhaseOrderTerminalEvidenceCapabilityV2:
    provider_contract_id: str
    request_digest: str
    evidence_digest: str
    registry_identity: object
    _registry: "PhaseEvidenceProviderRegistry"
    _request: PhaseOrderTerminalEvidenceRequestV2
    _source_capability: RegisteredPhaseSourceCapability

    def __init__(
        self, *, provider_contract_id: str, request: PhaseOrderTerminalEvidenceRequestV2,
        evidence_digest: str, registry: "PhaseEvidenceProviderRegistry",
        registry_identity: object, source_capability: RegisteredPhaseSourceCapability,
        _token: object,
    ) -> None:
        if _token is not _PHASE_TERMINAL_V2_CAPABILITY_TOKEN:
            _fail("PHASE_TERMINAL_CAPABILITY_CONSTRUCTOR_PRIVATE", "terminal_capability_v2")
        if (
            type(registry) is not PhaseEvidenceProviderRegistry
            or registry._identity is not registry_identity
            or type(request) is not PhaseOrderTerminalEvidenceRequestV2
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability._registry is not registry
            or not registry._is_registered_evidence_entry(source_capability._catalog_entry)
            or source_capability.provider_contract_id != provider_contract_id
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_REGISTERED", "terminal_capability_v2")
        object.__setattr__(self, "provider_contract_id", _identifier(provider_contract_id, "terminal_capability_v2.provider_contract_id"))
        object.__setattr__(self, "request_digest", request.request_digest)
        object.__setattr__(self, "evidence_digest", _digest(evidence_digest, "terminal_capability_v2.evidence_digest"))
        object.__setattr__(self, "registry_identity", registry_identity)
        object.__setattr__(self, "_registry", registry)
        object.__setattr__(self, "_request", request)
        object.__setattr__(self, "_source_capability", source_capability)

    def as_dict(self) -> dict[str, str]:
        return {
            "provider_contract_id": self.provider_contract_id,
            "request_digest": self.request_digest,
            "evidence_digest": self.evidence_digest,
            "qualification": "QUALIFIED",
        }


@dataclass(frozen=True)
class PhaseOrderTerminalEvidenceResolutionV2:
    status: str
    request_digest: str
    evidence: CanonicalPhaseOrderTerminalEvidenceV2 | None
    capability: QualifiedPhaseOrderTerminalEvidenceCapabilityV2 | None
    code: str

    def __post_init__(self) -> None:
        if self.status not in {"QUALIFIED", "NOT_READY", "UNKNOWN", "ERROR"}:
            _fail("PHASE_TERMINAL_RESOLUTION_STATUS_INVALID", "terminal_resolution_v2.status")
        _digest(self.request_digest, "terminal_resolution_v2.request_digest")
        _identifier(self.code, "terminal_resolution_v2.code")
        if self.status == "QUALIFIED":
            if (
                type(self.evidence) is not CanonicalPhaseOrderTerminalEvidenceV2
                or type(self.capability) is not QualifiedPhaseOrderTerminalEvidenceCapabilityV2
                or self.request_digest != self.capability.request_digest
                or self.evidence.evidence_digest != self.capability.evidence_digest
            ):
                _fail("PHASE_TERMINAL_RESOLUTION_SHAPE_INVALID", "terminal_resolution_v2")
        elif self.evidence is not None or self.capability is not None:
            _fail("PHASE_TERMINAL_RESOLUTION_SHAPE_INVALID", "terminal_resolution_v2")

    def as_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "request_digest": self.request_digest,
            "evidence": self.evidence.as_dict() if self.evidence else None,
            "capability": self.capability.as_dict() if self.capability else None,
            "code": self.code,
        }


@dataclass(frozen=True)
class PhaseRuntimeCapabilityStatus:
    """Read-only static phase-owner status; it is never an event capability.

    ``READY`` means only that an exact admitted source owner confirmed the
    phase's static use-rights and source binding for the supplied live runtime
    tuple.  It does not prove a market event, runtime qualification, or a
    Ledger fill.  CONTROLLED and descriptive registries are kept NOT_READY.
    """

    status: str
    phase_id: str
    configuration_digest: str
    resource_binding_digest: str
    provider_contract_id: str | None
    source_generation: int
    rights_generation: int
    revocation_generation: int
    supported_scopes: tuple[str, ...]
    code: str
    qualification: str

    def __post_init__(self) -> None:
        if type(self.status) is not str or self.status not in {"READY", "NOT_READY", "UNKNOWN"}:
            _fail("PHASE_RUNTIME_STATUS_INVALID", "runtime_status.status")
        if type(self.phase_id) is not str or self.phase_id not in _PHASE_SPEC:
            _fail("PHASE_RUNTIME_STATUS_INVALID", "runtime_status.phase_id")
        _digest(self.configuration_digest, "runtime_status.configuration_digest")
        _digest(self.resource_binding_digest, "runtime_status.resource_binding_digest")
        if self.provider_contract_id is not None:
            _identifier(self.provider_contract_id, "runtime_status.provider_contract_id")
        for name in ("source_generation", "rights_generation", "revocation_generation"):
            _strict_int(getattr(self, name), f"runtime_status.{name}")
        if type(self.supported_scopes) is not tuple or any(
            type(scope) is not str or scope not in _ALLOWED_VOLUME_SCOPES for scope in self.supported_scopes
        ) or tuple(sorted(set(self.supported_scopes))) != self.supported_scopes:
            _fail("PHASE_RUNTIME_STATUS_INVALID", "runtime_status.supported_scopes")
        if type(self.code) is not str:
            _fail("PHASE_RUNTIME_STATUS_INVALID", "runtime_status.code")
        if self.status == "READY":
            _identifier(self.code, "runtime_status.code")
        elif self.code:
            _identifier(self.code, "runtime_status.code")
        if type(self.qualification) is not str or self.qualification not in {"SOURCE", "CONTROLLED", "NOT_QUALIFIED"}:
            _fail("PHASE_RUNTIME_STATUS_INVALID", "runtime_status.qualification")


def _runtime_status_not_ready(
    phase_id: str,
    configuration_digest: str,
    resource_binding_digest: str,
    code: str,
    *,
    qualification: str = "NOT_QUALIFIED",
) -> PhaseRuntimeCapabilityStatus:
    return PhaseRuntimeCapabilityStatus(
        "NOT_READY", phase_id, configuration_digest, resource_binding_digest,
        None, 0, 0, 0, (), code, qualification,
    )


def _phase_runtime_supported_scopes(
    phase_id: str,
    provider_contract: PhaseEvidenceProviderContract,
) -> tuple[str, ...] | None:
    if type(provider_contract) is not PhaseEvidenceProviderContract or phase_id not in provider_contract.phase_ids:
        return None
    required = _PHASE_SPEC[phase_id]["volume_scope"]
    if phase_id == "FIXED_PRICE_MATCH":
        allowed = _FIXED_VOLUME_SCOPES
    else:
        allowed = frozenset({required})
    scopes = tuple(sorted(set(provider_contract.volume_semantics) & allowed))
    return scopes or None


def _selection_owner_state_with_context(
    state: _PhaseSelectionOwnerState,
    context: PhaseOrderSelectionContext,
) -> _PhaseSelectionOwnerState:
    token = _CONTROLLED_TEST_TOKEN if getattr(state, "_controlled", False) else _PHASE_SELECTION_OWNER_STATE_TOKEN
    return _PhaseSelectionOwnerState(
        preparation_request_digest=state.preparation_request_digest,
        owner_identity=state.owner_identity,
        resources_owner_identity=state.resources_owner_identity,
        clock_owner_identity=state.clock_owner_identity,
        configuration_digest=state.configuration_digest,
        resources_scope_digest=state.resources_scope_digest,
        policy_digest=state.policy_digest,
        phase_manifest_digest=state.phase_manifest_digest,
        source_use_rights_digest=state.source_use_rights_digest,
        source_context_digest=context.source_context_digest,
        clock=state.clock,
        trusted_clock_digest=state.trusted_clock_digest,
        clock_binding_digest=state.clock_binding_digest,
        calibration_generation=state.calibration_generation,
        source_generation=state.source_generation,
        provider_generation=state.provider_generation,
        owner_generation=state.owner_generation,
        rights_generation=state.rights_generation,
        revocation_generation=state.revocation_generation,
        valid_from=state.valid_from,
        valid_until=state.valid_until,
        _token=token,
    )


def _validate_selection_owner_state(
    state: _PhaseSelectionOwnerState,
    *,
    owner: _PhaseSelectionOwnerBinding,
    request: PhaseOrderSelectionPreparationRequest,
    expected_source_context_digest: str | None = None,
) -> None:
    if type(state) is not _PhaseSelectionOwnerState or state.status != "READY" or state.code != "":
        _fail("PHASE_SELECTION_SOURCE_OWNER_PREFLIGHT_NOT_READY", "selection_owner")
    if (
        state.owner_identity is not owner.owner_identity
        or state.preparation_request_digest != request.request_digest
        or state.resources_scope_digest != request.resources_scope_digest
        or state.policy_digest != request.policy_digest
        or state.phase_manifest_digest != request.phase_manifest_digest
        or state.source_context_digest != expected_source_context_digest
    ):
        _fail("PHASE_SELECTION_SOURCE_OWNER_BINDING_MISMATCH", "selection_owner")
    lower, upper = _selection_clock_local_bounds(state.clock, request.target_date)
    start = _instant(state.valid_from, "selection_owner.valid_from")
    end = _instant(state.valid_until, "selection_owner.valid_until")
    if not (start <= lower.astimezone(_UTC) <= upper.astimezone(_UTC) < end):
        _fail("PHASE_SELECTION_SOURCE_OWNER_NOT_FRESH", "selection_owner.clock")
    if request.action_kind == "AUTOMATIC":
        route = plan_auto_phase_order_route(state.clock, target_date=request.target_date)
    else:
        route = plan_manual_phase_order_route(
            state.clock,
            target_date=request.target_date,
            instrument_id=request.instrument_id,
            order_kind=request.order_kind,
            candidate_phase_id=request.candidate_phase_id,
        )
    if route.status != "ROUTE":
        _fail(route.code, "selection_owner.clock")
    if route.route_id != request.candidate_phase_id or route.order_kind != request.order_kind:
        _fail("PHASE_SELECTION_ROUTE_CANDIDATE_MISMATCH", "selection_owner.clock")


def _validate_selection_context(
    context: PhaseOrderSelectionContext,
    *,
    request: PhaseOrderSelectionPreparationRequest,
    owner_state: _PhaseSelectionOwnerState,
    owner: _PhaseSelectionOwnerBinding,
    contract: PhaseEvidenceProviderContract,
) -> None:
    if type(context) is not PhaseOrderSelectionContext:
        _fail("PHASE_SELECTION_CONTEXT_TYPE_INVALID", "selection_context")
    if (
        context.request_digest != request.request_digest
        or context.provider_contract_id != contract.provider_contract_id
        or context.owner_generation != owner_state.owner_generation
        or context.source_use_rights_digest != owner_state.source_use_rights_digest
        or context.market_context.instrument_id != request.instrument_id
        or context.market_context.target_date != request.target_date
        or _phase_selection_clock_digest(context.market_context.clock) != owner_state.trusted_clock_digest
    ):
        _fail("PHASE_SELECTION_CONTEXT_BINDING_MISMATCH", "selection_context")
    exchange = _phase_exchange_for_instrument(request.instrument_id)
    if exchange is None:
        _fail("PHASE_SELECTION_INSTRUMENT_INVALID", "selection_context")
    if exchange not in contract.exchanges or request.candidate_phase_id not in contract.phase_ids:
        _fail("PHASE_SELECTION_PROVIDER_SCOPE_MISMATCH", "selection_context")
    if context.market_context.calendar.is_trading_day is not True:
        _fail("PHASE_SELECTION_TRADING_CALENDAR_NOT_READY", "selection_context.market_context.calendar")
    _validate_selection_owner_state(
        owner_state,
        owner=owner,
        request=request,
        expected_source_context_digest=context.source_context_digest,
    )


def _same_selection_owner_state(
    issued: _PhaseSelectionOwnerState,
    current: _PhaseSelectionOwnerState,
    *,
    owner: _PhaseSelectionOwnerBinding,
    preparation_request: PhaseOrderSelectionPreparationRequest,
    context: PhaseOrderSelectionContext,
) -> None:
    _validate_selection_owner_state(
        current,
        owner=owner,
        request=preparation_request,
        expected_source_context_digest=context.source_context_digest,
    )
    if (
        current.owner_identity is not issued.owner_identity
        or current.resources_owner_identity is not issued.resources_owner_identity
        or current.clock_owner_identity is not issued.clock_owner_identity
        or current.configuration_digest != issued.configuration_digest
        or current.resources_scope_digest != issued.resources_scope_digest
        or current.policy_digest != issued.policy_digest
        or current.phase_manifest_digest != issued.phase_manifest_digest
        or current.source_use_rights_digest != issued.source_use_rights_digest
        or current.source_context_digest != issued.source_context_digest
        or current.clock_binding_digest != issued.clock_binding_digest
        or current.source_generation != issued.source_generation
        or current.provider_generation != issued.provider_generation
        or current.owner_generation != issued.owner_generation
        or current.rights_generation != issued.rights_generation
        or current.revocation_generation != issued.revocation_generation
        or current.calibration_generation < issued.calibration_generation
        or current.clock.lower < issued.clock.lower
        or current.clock.upper < issued.clock.upper
    ):
        _fail("PHASE_SELECTION_SOURCE_OWNER_GENERATION_CHANGED", "selection_owner")


def _validate_selection_market_terms(
    request: PhaseOrderSelectionRequest,
    context: PhaseOrderSelectionContext,
) -> None:
    try:
        # Local import avoids a module cycle: paper_phase_orders consumes this
        # module's typed request and capability definitions.
        from aq_next.execution.paper_phase_orders import validate_phase_order_submission
        validate_phase_order_submission(
            context.market_context,
            phase_id=request.candidate_phase_id,
            order_kind=request.order_kind,
            side=request.side,
            effect=request.position_effect,
            quantity=request.quantity,
            remaining_sellable=request.remaining_sellable,
            limit_price=request.limit_price,
            previous_close=context.previous_close,
            regime=context.regime,
            best_bid=context.best_bid,
            best_ask=context.best_ask,
            recent_trade=context.recent_trade,
            official_close=context.official_close,
            close_status_at_15_00=context.close_status_at_15_00,
        )
        lower, upper = _selection_clock_local_bounds(
            context.market_context.clock, request.target_date,
        )
        if request.candidate_phase_id == "FIXED_PRICE_MATCH" and lower.time() >= time(15, 5):
            if (
                context.official_close is None
                or context.close_status_at_15_00 is None
                or context.close_status_at_15_00 != context.market_context.security
            ):
                _fail("PHASE_SELECTION_CLOSE_EVIDENCE_NOT_READY", "selection_context")
    except PhaseEvidenceError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        if type(code) is str and _ID_RE.fullmatch(code) is not None:
            raise PhaseEvidenceError(code, "selection_market_rules") from exc
        raise PhaseEvidenceError("PHASE_SELECTION_MARKET_RULES_NOT_READY", "selection_market_rules") from exc


def _phase_evidence_result_not_ready(request: PhaseEvidenceRequest, code: str) -> PhaseEvidenceResult:
    return PhaseEvidenceResult("NOT_READY", _request_digest(request), None, None, None, code)


def _phase_evidence_state_matches_owner(
    state: _PhaseEvidenceOwnerState,
    *,
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseEvidenceRequest,
) -> bool:
    return (
        type(state) is _PhaseEvidenceOwnerState
        and state.owner_identity is owner.owner_identity
        and state.request_digest == _request_digest(request)
        and _instant(state.valid_from, "phase_evidence_owner.valid_from")
        < _instant(state.valid_until, "phase_evidence_owner.valid_until")
    )


def _phase_terminal_state_matches_owner(
    state: _PhaseEvidenceOwnerState,
    *,
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseOrderTerminalEvidenceRequest | PhaseOrderTerminalEvidenceRequestV2,
) -> bool:
    return (
        type(state) is _PhaseEvidenceOwnerState
        and state.owner_identity is owner.owner_identity
        and state.request_digest == request.request_digest
        and _instant(state.valid_from, "phase_terminal_owner.valid_from")
        < _instant(state.valid_until, "phase_terminal_owner.valid_until")
    )


def _same_phase_evidence_owner_state(
    issued: _PhaseEvidenceOwnerState,
    current: _PhaseEvidenceOwnerState,
    *,
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseEvidenceRequest,
) -> None:
    if not _phase_evidence_state_matches_owner(current, owner=owner, request=request):
        _fail("PHASE_EVIDENCE_SOURCE_OWNER_REVALIDATION_NOT_READY", "source_owner")
    if (
        current.resources_owner_identity is not issued.resources_owner_identity
        or current.clock_owner_identity is not issued.clock_owner_identity
        or current.configuration_digest != issued.configuration_digest
        or current.resource_binding_digest != issued.resource_binding_digest
        or current.origin_profile_binding_sha256 != issued.origin_profile_binding_sha256
        or current.origin_account_id != issued.origin_account_id
        or current.source_use_rights_digest != issued.source_use_rights_digest
        or current.source_context_digest != issued.source_context_digest
        or current.clock_binding_digest != issued.clock_binding_digest
        or current.source_generation != issued.source_generation
        or current.owner_generation != issued.owner_generation
        or current.rights_generation != issued.rights_generation
        or current.revocation_generation != issued.revocation_generation
    ):
        _fail("PHASE_EVIDENCE_SOURCE_OWNER_GENERATION_CHANGED", "source_owner")


def _same_phase_terminal_owner_state(
    issued: _PhaseEvidenceOwnerState,
    current: _PhaseEvidenceOwnerState,
    *,
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseOrderTerminalEvidenceRequest | PhaseOrderTerminalEvidenceRequestV2,
) -> None:
    if not _phase_terminal_state_matches_owner(current, owner=owner, request=request):
        _fail("PHASE_TERMINAL_SOURCE_OWNER_REVALIDATION_NOT_READY", "terminal_owner")
    if (
        current.resources_owner_identity is not issued.resources_owner_identity
        or current.clock_owner_identity is not issued.clock_owner_identity
        or current.configuration_digest != issued.configuration_digest
        or current.resource_binding_digest != issued.resource_binding_digest
        or current.source_use_rights_digest != issued.source_use_rights_digest
        or current.source_context_digest != issued.source_context_digest
        or current.clock_binding_digest != issued.clock_binding_digest
        or current.source_generation != issued.source_generation
        or current.owner_generation != issued.owner_generation
        or current.rights_generation != issued.rights_generation
        or current.revocation_generation != issued.revocation_generation
    ):
        _fail("PHASE_TERMINAL_SOURCE_OWNER_GENERATION_CHANGED", "terminal_owner")


def _phase_owner_clock_reading(
    owner: _PhaseEvidenceOwnerBinding,
    *,
    issued: _PhaseEvidenceOwnerState,
    previous: ClockReading | None = None,
) -> ClockReading:
    try:
        reading = owner.source_clock()
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_TRUSTED_CLOCK_REQUIRED", "source_clock") from exc
    if type(reading) is not ClockReading:
        _fail("PHASE_CLOCK_READING_INVALID", "source_clock")
    lower = reading.lower.astimezone(_UTC)
    upper = reading.upper.astimezone(_UTC)
    if lower > upper:
        _fail("PHASE_ACQUISITION_CLOCK_INVALID", "source_clock")
    if previous is not None:
        old_lower = previous.lower.astimezone(_UTC)
        old_upper = previous.upper.astimezone(_UTC)
        if lower < old_lower or upper < old_upper:
            _fail("PHASE_ACQUISITION_CLOCK_ROLLBACK", "source_clock")
    if (
        lower < _instant(issued.valid_from, "source_owner.valid_from")
        or upper >= _instant(issued.valid_until, "source_owner.valid_until")
    ):
        _fail("PHASE_TRUSTED_CLOCK_NOT_READY", "source_clock")
    try:
        trusted = owner.acquisition_authority.verify_trusted_clock(reading)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_TRUSTED_CLOCK_REQUIRED", "source_clock") from exc
    if trusted is not True:
        _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "source_clock")
    return reading


def _phase_owner_acquisition_receipt(
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseEvidenceRequest,
    reading: ClockReading,
    *,
    suffix: str,
) -> DisclosureEvidenceReceipt:
    authority = owner.acquisition_authority
    try:
        reference = authority.record_acquisition(reading, request.request_digest)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"acquisition.{suffix}") from exc
    if type(reference) is not str:
        _fail("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"acquisition.{suffix}")
    try:
        receipt = authority.read_evidence(reference)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"acquisition.{suffix}") from exc
    if type(receipt) is not DisclosureEvidenceReceipt:
        _fail("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"acquisition.{suffix}")
    _validate_acquisition_receipt(
        receipt,
        provider_contract_id=owner.provider_contract.provider_contract_id,
        expected_ref=reference,
        request_digest=request.request_digest,
        location=f"acquisition.{suffix}",
    )
    payload = receipt.payload()
    expected = {
        "query_digest": request.request_digest,
        "lower": _instant_text(reading.lower),
        "upper": _instant_text(reading.upper),
        "origin": reading.origin,
    }
    if payload != expected:
        _fail("PHASE_ACQUISITION_RECEIPT_MISMATCH", f"acquisition.{suffix}")
    return receipt


def _phase_terminal_acquisition_receipt(
    owner: _PhaseEvidenceOwnerBinding,
    request: PhaseOrderTerminalEvidenceRequest | PhaseOrderTerminalEvidenceRequestV2,
    reading: ClockReading,
    *,
    suffix: str,
) -> DisclosureEvidenceReceipt:
    authority = owner.acquisition_authority
    try:
        reference = authority.record_acquisition(reading, request.request_digest)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"terminal_acquisition.{suffix}") from exc
    if type(reference) is not str:
        _fail("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"terminal_acquisition.{suffix}")
    try:
        receipt = authority.read_evidence(reference)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"terminal_acquisition.{suffix}") from exc
    if type(receipt) is not DisclosureEvidenceReceipt:
        _fail("PHASE_ACQUISITION_RECEIPT_NOT_READY", f"terminal_acquisition.{suffix}")
    _validate_acquisition_receipt(
        receipt,
        provider_contract_id=owner.provider_contract.provider_contract_id,
        expected_ref=reference,
        request_digest=request.request_digest,
        location=f"terminal_acquisition.{suffix}",
    )
    expected = {
        "query_digest": request.request_digest,
        "lower": _instant_text(reading.lower),
        "upper": _instant_text(reading.upper),
        "origin": reading.origin,
    }
    if receipt.payload() != expected:
        _fail("PHASE_TERMINAL_ACQUISITION_RECEIPT_MISMATCH", f"terminal_acquisition.{suffix}")
    return receipt


def _phase_source_contract_matches(
    source_contract: Mapping[str, object], provider_contract: PhaseEvidenceProviderContract,
) -> bool:
    expected = {
        "provider_id": provider_contract.provider_id,
        "provider_contract_id": provider_contract.provider_contract_id,
        "exchanges": list(provider_contract.exchanges),
        "phase_ids": list(provider_contract.phase_ids),
        "issuer_resolver_contract_id": provider_contract.issuer_resolver_contract_id,
        "evidence_schema_id": provider_contract.evidence_schema_id,
        "source_evidence_contract_id": provider_contract.source_evidence_contract_id,
        "rights_contract_id": provider_contract.rights_contract_id,
        "revision_contract_id": provider_contract.revision_contract_id,
        "volume_semantics": list(provider_contract.volume_semantics),
    }
    if type(source_contract) is not dict or set(source_contract) != set(expected):
        return False
    normalized = dict(source_contract)
    for name in ("exchanges", "phase_ids", "volume_semantics"):
        if type(normalized[name]) is tuple:
            normalized[name] = list(normalized[name])
    return normalized == expected


def _phase_data_provider_call_identity(
    request: PhaseEvidenceRequest,
    contract: PhaseEvidenceProviderContract,
    source_contract: Mapping[str, object],
    source_config: Mapping[str, object],
) -> tuple[str, dict[str, object]]:
    """Create a stable replay key over the exact admitted SOURCE request."""
    try:
        source_contract_bytes = _canonical(dict(source_contract), "data_call.source_contract").encode("utf-8")
        source_config_bytes = json.dumps(
            dict(source_config), ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise PhaseEvidenceError("PHASE_DATA_USAGE_CONFIG_INVALID", "data_call.source_config") from exc
    identity: dict[str, object] = {
        "schema_id": "AQN-PAPER-PHASE-DATA-CALL/1",
        "provider_id": contract.provider_id,
        "provider_contract_id": contract.provider_contract_id,
        "source_contract_sha256": hashlib.sha256(source_contract_bytes).hexdigest(),
        "source_config_sha256": hashlib.sha256(source_config_bytes).hexdigest(),
        "request_digest": request.request_digest,
        "phase_id": request.phase_id,
        "exchange": request.exchange,
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "knowledge_cutoff": request.knowledge_cutoff,
        "query_window_start": request.query_window_start,
        "query_window_end": request.query_window_end,
    }
    request_id = "phase-data:" + hashlib.sha256(_canonical(identity, "data_call.identity").encode("utf-8")).hexdigest()
    return request_id, identity


def _phase_physical_source_set(
    source_set: Mapping[str, object], request: PhaseEvidenceRequest,
    raw_artifact_ref: str,
) -> tuple[dict[str, Any], str]:
    expected_keys = {
        "schema_id", "instrument_id", "target_date", "phase_id",
        "complete", "reader_revision_digest", "observation_refs",
    }
    if type(source_set) is not dict or set(source_set) != expected_keys:
        _fail("PHASE_OBSERVATION_SET_NOT_READY", "source_reader")
    if (
        source_set["schema_id"] != PHYSICAL_OBSERVATIONS_SCHEMA
        or source_set["instrument_id"] != request.instrument_id
        or source_set["target_date"] != request.target_date
        or source_set["phase_id"] != request.phase_id
        or source_set["complete"] is not True
    ):
        _fail("PHASE_OBSERVATION_SET_NOT_CLOSED", "source_reader")
    revision_digest = _digest(source_set["reader_revision_digest"], "source_reader.reader_revision_digest")
    refs = _sorted_ids(source_set["observation_refs"], "source_reader.observation_refs", allow_empty=True)
    if raw_artifact_ref not in refs:
        _fail("PHASE_OBSERVATION_SET_NOT_CLOSED", "source_reader.observation_refs")
    normalized = dict(source_set)
    normalized["observation_refs"] = list(refs)
    return normalized, revision_digest


def _phase_source_validation_matches(
    proof: _PhaseEvidenceSourceValidation,
    *,
    evidence: CanonicalPhaseEvidence | CanonicalPhaseOrderTerminalEvidence,
    owner_state: _PhaseEvidenceOwnerState,
    revision_digest: str,
) -> bool:
    # The terminal DTO carries no ``request_digest`` attribute, but both DTOs
    # serialise their bound request digest, so read it from the canonical
    # payload instead of the (phase-only) attribute.
    value = evidence.as_dict()
    return (
        type(proof) is _PhaseEvidenceSourceValidation
        and proof.request_digest == value["request_digest"]
        and proof.evidence_digest == evidence.evidence_digest
        and proof.raw_payload_sha256 == value["raw_payload_sha256"]
        and proof.source_use_rights_digest == owner_state.source_use_rights_digest
        and proof.source_context_digest == owner_state.source_context_digest
        and proof.reader_revision_digest == revision_digest
        and proof.source_generation == owner_state.source_generation
        and proof.rights_generation == owner_state.rights_generation
        and proof.revocation_generation == owner_state.revocation_generation
    )


def _terminal_status_payload(value: SecurityMarketEvidence) -> dict[str, Any]:
    if type(value) is not SecurityMarketEvidence:
        _fail("PHASE_TERMINAL_STATUS_TYPE_INVALID", "terminal_evidence.status_at_15_00")
    payload = {item.name: getattr(value, item.name) for item in fields(SecurityMarketEvidence)}
    for name in _SECURITY_KEYS:
        item = payload[name]
        if isinstance(item, datetime):
            payload[name] = _instant_text(_instant(item, f"terminal_evidence.status_at_15_00.{name}"))
        elif isinstance(item, Enum):
            payload[name] = item.value
    return payload


def _validate_phase_order_terminal_evidence(
    value: Mapping[str, object],
    *,
    request: PhaseOrderTerminalEvidenceRequest,
    provider_contract: PhaseEvidenceProviderContract,
    pre_receipt: DisclosureEvidenceReceipt,
    post_receipt: DisclosureEvidenceReceipt,
    trusted_cutoff: datetime,
) -> CanonicalPhaseOrderTerminalEvidence:
    if type(value) is not dict or set(value) != _PHASE_ORDER_TERMINAL_EVIDENCE_FIELDS:
        _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence")
    _canonical(value, "terminal_evidence")
    phase_request = request.phase_request
    if (
        value["schema_id"] != PHASE_ORDER_TERMINAL_EVIDENCE_SCHEMA
        or value["terminal_kind"] != request.terminal_kind
        or value["request_digest"] != request.request_digest
        or value["phase_request_digest"] != phase_request.request_digest
        or value["phase_evidence_digest"] != request.phase_evidence_digest
        or value["provider_id"] != provider_contract.provider_id
        or value["provider_contract_id"] != provider_contract.provider_contract_id
        or value["exchange"] != phase_request.exchange
        or value["instrument_id"] != phase_request.instrument_id
        or value["target_date"] != phase_request.target_date
        or value["phase_id"] != "FIXED_PRICE_MATCH"
    ):
        _fail("PHASE_TERMINAL_EVIDENCE_BINDING_MISMATCH", "terminal_evidence")
    issuer_id = _identifier(value["issuer_id"], "terminal_evidence.issuer_id")
    record_id = _identifier(value["source_record_id"], "terminal_evidence.source_record_id")
    _identifier(value["source_revision_id"], "terminal_evidence.source_revision_id")
    parent = value["source_revision_parent_sha256"]
    if parent is not None:
        _digest(parent, "terminal_evidence.source_revision_parent_sha256")
    raw_sha = _digest(value["raw_payload_sha256"], "terminal_evidence.raw_payload_sha256")
    source_as_of = _instant(value["source_as_of"], "terminal_evidence.source_as_of")
    published = _instant(value["publisher_available_at"], "terminal_evidence.publisher_available_at")
    acquired = _instant(value["acquired_at"], "terminal_evidence.acquired_at")
    available = _instant(value["available_at"], "terminal_evidence.available_at")
    if published > trusted_cutoff or available > trusted_cutoff:
        _fail("PHASE_TERMINAL_EVIDENCE_AFTER_CUTOFF", "terminal_evidence.available_at")
    if source_as_of > acquired or published > source_as_of or available > acquired:
        _fail("PHASE_TERMINAL_EVIDENCE_TIME_INVALID", "terminal_evidence")
    refs = _validate_refs(value["source_evidence_refs"], "terminal_evidence.source_evidence_refs")
    if value["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_TERMINAL_RIGHTS_REFERENCE_MISMATCH", "terminal_evidence.rights_evidence_id")
    if refs["acquisition_pre_ref"] != pre_receipt.reference or refs["acquisition_post_ref"] != post_receipt.reference:
        _fail("PHASE_TERMINAL_ACQUISITION_RECEIPT_MISMATCH", "terminal_evidence.source_evidence_refs")
    pre_lower, pre_upper, _ = _validate_acquisition_receipt(
        pre_receipt,
        provider_contract_id=provider_contract.provider_contract_id,
        expected_ref=refs["acquisition_pre_ref"],
        request_digest=request.request_digest,
        location="terminal_evidence.acquisition_pre",
    )
    post_lower, post_upper, _ = _validate_acquisition_receipt(
        post_receipt,
        provider_contract_id=provider_contract.provider_contract_id,
        expected_ref=refs["acquisition_post_ref"],
        request_digest=request.request_digest,
        location="terminal_evidence.acquisition_post",
    )
    if post_lower < pre_lower or post_upper < pre_upper or acquired != post_upper:
        _fail("PHASE_TERMINAL_ACQUISITION_CLOCK_INVALID", "terminal_evidence.acquisition")

    status_value = value["status_at_15_00"]
    finality_value = value["session_finality"]
    normalized_status: dict[str, Any] | None = None
    normalized_finality: dict[str, Any] | None = None
    if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        if phase_request.exchange != "SSE" or finality_value is not None or type(status_value) is not dict:
            _fail("PHASE_TERMINAL_STATUS_PROOF_REQUIRED", "terminal_evidence.status_at_15_00")
        _validate_security_dto_shape(
            status_value, phase_request.instrument_id, phase_request.target_date,
            "terminal_evidence.status_at_15_00",
        )
        close_at = datetime.fromisoformat(f"{phase_request.target_date}T15:00:00+08:00").astimezone(_UTC)
        status_from = _instant(status_value["status_effective_from"], "terminal_evidence.status_at_15_00.status_effective_from")
        status_until = _instant(status_value["status_effective_until"], "terminal_evidence.status_at_15_00.status_effective_until")
        status_as_of = _instant(status_value["status_source_as_of"], "terminal_evidence.status_at_15_00.status_source_as_of")
        status_available = _instant(status_value["status_available_at"], "terminal_evidence.status_at_15_00.status_available_at")
        if (
            status_value["status"] != SecurityStatus.SUSPENDED.value
            or status_from > close_at or close_at >= status_until
            or status_available < status_as_of or status_available > trusted_cutoff
        ):
            _fail("PHASE_TERMINAL_SSE_STATUS_NOT_INVALIDATING", "terminal_evidence.status_at_15_00")
        normalized_status = dict(status_value)
        for name in (
            "status_source_as_of", "status_available_at", "status_effective_from",
            "status_effective_until", "listing_source_as_of", "listing_available_at",
            "listing_effective_at", "listing_calendar_source_as_of",
            "listing_calendar_available_at", "listing_calendar_effective_from",
            "listing_calendar_effective_until",
        ):
            if normalized_status.get(name) is not None:
                normalized_status[name] = _instant_text(_instant(normalized_status[name], f"terminal_evidence.status_at_15_00.{name}"))
    else:
        if status_value is not None or type(finality_value) is not dict:
            _fail("PHASE_TERMINAL_SESSION_FINALITY_REQUIRED", "terminal_evidence.session_finality")
        if set(finality_value) != _PAF_SESSION_FINALITY_FIELDS:
            _fail("PHASE_TERMINAL_SESSION_FINALITY_INVALID", "terminal_evidence.session_finality")
        if finality_value["schema_id"] != PAF_SESSION_FINALITY_SCHEMA or finality_value["finality_state"] != "SOURCE_SESSION_FINAL":
            _fail("PHASE_TERMINAL_SESSION_FINALITY_INVALID", "terminal_evidence.session_finality")
        _identifier(finality_value["session_id"], "terminal_evidence.session_finality.session_id")
        if type(finality_value["complete"]) is not bool or not finality_value["complete"]:
            _fail("PHASE_TERMINAL_SESSION_COVERAGE_INCOMPLETE", "terminal_evidence.session_finality.complete")
        if type(finality_value["no_more_events"]) is not bool or not finality_value["no_more_events"]:
            _fail("PHASE_TERMINAL_SESSION_NOT_FINAL", "terminal_evidence.session_finality.no_more_events")
        coverage_start = _instant(finality_value["coverage_start"], "terminal_evidence.session_finality.coverage_start")
        coverage_end = _instant(finality_value["coverage_end"], "terminal_evidence.session_finality.coverage_end")
        expected_start = _instant(phase_request.query_window_start, "terminal_request.phase_request.query_window_start")
        expected_end = _instant(phase_request.phase_opportunity_end_at, "terminal_request.phase_request.phase_opportunity_end_at")
        revision_through = _instant(finality_value["revision_ledger_through"], "terminal_evidence.session_finality.revision_ledger_through")
        final_published = _instant(finality_value["publisher_available_at"], "terminal_evidence.session_finality.publisher_available_at")
        finalized_at = _instant(finality_value["finalized_at"], "terminal_evidence.session_finality.finalized_at")
        if (
            coverage_start != expected_start or coverage_end != expected_end
            or revision_through < expected_end or final_published > trusted_cutoff
            or finalized_at <= expected_end or finalized_at > acquired
        ):
            _fail("PHASE_TERMINAL_SESSION_COVERAGE_INVALID", "terminal_evidence.session_finality")
        _digest(finality_value["event_set_digest"], "terminal_evidence.session_finality.event_set_digest")
        normalized_finality = dict(finality_value)
        for name in (
            "coverage_start", "coverage_end", "revision_ledger_through",
            "publisher_available_at", "finalized_at",
        ):
            normalized_finality[name] = _instant_text(_instant(normalized_finality[name], f"terminal_evidence.session_finality.{name}"))

    raw_refs = dict(refs)
    normalized = {
        "schema_id": PHASE_ORDER_TERMINAL_EVIDENCE_SCHEMA,
        "terminal_kind": request.terminal_kind,
        "request_digest": request.request_digest,
        "phase_request_digest": phase_request.request_digest,
        "phase_evidence_digest": request.phase_evidence_digest,
        "provider_id": provider_contract.provider_id,
        "provider_contract_id": provider_contract.provider_contract_id,
        "issuer_id": issuer_id,
        "exchange": phase_request.exchange,
        "instrument_id": phase_request.instrument_id,
        "target_date": phase_request.target_date,
        "phase_id": "FIXED_PRICE_MATCH",
        "source_record_id": record_id,
        "source_revision_id": value["source_revision_id"],
        "source_revision_parent_sha256": parent,
        "raw_payload_sha256": raw_sha,
        "source_as_of": _instant_text(source_as_of),
        "publisher_available_at": _instant_text(published),
        "acquired_at": _instant_text(acquired),
        "available_at": _instant_text(available),
        "rights_evidence_id": value["rights_evidence_id"],
        "source_evidence_refs": raw_refs,
        "status_at_15_00": normalized_status,
        "session_finality": normalized_finality,
    }
    canonical_json = _canonical(normalized, "terminal_evidence")
    return CanonicalPhaseOrderTerminalEvidence(canonical_json, _sha(canonical_json))


def _validate_phase_order_terminal_material_v2(
    value: Mapping[str, object],
    *,
    request: PhaseOrderTerminalEvidenceRequestV2,
    trusted_cutoff: datetime,
) -> CanonicalPhaseOrderTerminalEvidenceV2:
    if type(value) is not dict or set(value) != _PHASE_ORDER_TERMINAL_EVIDENCE_V2_FIELDS:
        _fail("PHASE_TERMINAL_EVIDENCE_INVALID", "terminal_evidence_v2")
    _canonical(value, "terminal_evidence_v2")
    if (
        value["schema_id"] != PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA
        or value["terminal_kind"] != request.terminal_kind
        or value["request_digest"] != request.request_digest
        or value["exchange"] != request.exchange
        or value["instrument_id"] != request.instrument_id
        or value["target_date"] != request.target_date
        or value["phase_id"] != request.phase_id
    ):
        _fail("PHASE_TERMINAL_EVIDENCE_BINDING_MISMATCH", "terminal_evidence_v2")
    _identifier(value["issuer_id"], "terminal_evidence_v2.issuer_id")
    _identifier(value["source_record_id"], "terminal_evidence_v2.source_record_id")
    _identifier(value["source_revision_id"], "terminal_evidence_v2.source_revision_id")
    parent = value["source_revision_parent_sha256"]
    if parent is not None:
        _digest(parent, "terminal_evidence_v2.source_revision_parent_sha256")
    raw_sha = _digest(value["raw_payload_sha256"], "terminal_evidence_v2.raw_payload_sha256")
    source_as_of = _instant(value["source_as_of"], "terminal_evidence_v2.source_as_of")
    published = _instant(value["publisher_available_at"], "terminal_evidence_v2.publisher_available_at")
    acquired = _instant(value["acquired_at"], "terminal_evidence_v2.acquired_at")
    available = _instant(value["available_at"], "terminal_evidence_v2.available_at")
    if published > trusted_cutoff or available > trusted_cutoff:
        _fail("PHASE_TERMINAL_EVIDENCE_AFTER_CUTOFF", "terminal_evidence_v2.available_at")
    if source_as_of > acquired or published > source_as_of or available > acquired:
        _fail("PHASE_TERMINAL_EVIDENCE_TIME_INVALID", "terminal_evidence_v2")
    refs = _validate_refs(value["source_evidence_refs"], "terminal_evidence_v2.source_evidence_refs")
    if value["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_TERMINAL_RIGHTS_REFERENCE_MISMATCH", "terminal_evidence_v2.rights_evidence_id")
    status_value = value["status_at_15_00"]
    finality_value = value["session_finality"]
    normalized_status: dict[str, Any] | None = None
    normalized_finality: dict[str, Any] | None = None
    if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        if request.exchange != "SSE" or finality_value is not None or type(status_value) is not dict:
            _fail("PHASE_TERMINAL_STATUS_PROOF_REQUIRED", "terminal_evidence_v2.status_at_15_00")
        _validate_security_dto_shape(
            status_value, request.instrument_id, request.target_date,
            "terminal_evidence_v2.status_at_15_00",
        )
        close_at = datetime.fromisoformat(f"{request.target_date}T15:00:00+08:00").astimezone(_UTC)
        status_from = _instant(status_value["status_effective_from"], "terminal_evidence_v2.status_at_15_00.status_effective_from")
        status_until = _instant(status_value["status_effective_until"], "terminal_evidence_v2.status_at_15_00.status_effective_until")
        status_as_of = _instant(status_value["status_source_as_of"], "terminal_evidence_v2.status_at_15_00.status_source_as_of")
        status_available = _instant(status_value["status_available_at"], "terminal_evidence_v2.status_at_15_00.status_available_at")
        if (
            status_value["status"] != SecurityStatus.SUSPENDED.value
            or status_from > close_at or close_at >= status_until
            or status_available < status_as_of or status_available > trusted_cutoff
        ):
            _fail("PHASE_TERMINAL_SSE_STATUS_NOT_INVALIDATING", "terminal_evidence_v2.status_at_15_00")
        normalized_status = dict(status_value)
        for name in (
            "status_source_as_of", "status_available_at", "status_effective_from",
            "status_effective_until", "listing_source_as_of", "listing_available_at",
            "listing_effective_at", "listing_calendar_source_as_of",
            "listing_calendar_available_at", "listing_calendar_effective_from",
            "listing_calendar_effective_until",
        ):
            if normalized_status.get(name) is not None:
                normalized_status[name] = _instant_text(_instant(normalized_status[name], f"terminal_evidence_v2.status_at_15_00.{name}"))
    else:
        if status_value is not None or type(finality_value) is not dict:
            _fail("PHASE_TERMINAL_SESSION_FINALITY_REQUIRED", "terminal_evidence_v2.session_finality")
        if set(finality_value) != _PAF_SESSION_FINALITY_V2_FIELDS:
            _fail("PHASE_TERMINAL_SESSION_FINALITY_INVALID", "terminal_evidence_v2.session_finality")
        if finality_value["schema_id"] != PAF_SESSION_FINALITY_V2_SCHEMA or finality_value["finality_state"] != "SOURCE_SESSION_FINAL":
            _fail("PHASE_TERMINAL_SESSION_FINALITY_INVALID", "terminal_evidence_v2.session_finality")
        _identifier(finality_value["session_id"], "terminal_evidence_v2.session_finality.session_id")
        if type(finality_value["complete"]) is not bool or not finality_value["complete"]:
            _fail("PHASE_TERMINAL_SESSION_COVERAGE_INCOMPLETE", "terminal_evidence_v2.session_finality.complete")
        if type(finality_value["no_more_events"]) is not bool or not finality_value["no_more_events"]:
            _fail("PHASE_TERMINAL_SESSION_NOT_FINAL", "terminal_evidence_v2.session_finality.no_more_events")
        if (
            type(finality_value["coverage_end_inclusive"]) is not bool
            or finality_value["coverage_end_inclusive"] is not True
            or finality_value["endpoint_event_semantics"] != "INCLUDES_EXACT_15_30"
            or type(finality_value["revision_ledger_through_inclusive"]) is not bool
            or finality_value["revision_ledger_through_inclusive"] is not True
        ):
            _fail("PHASE_TERMINAL_ENDPOINT_SEMANTICS_NOT_PROVEN", "terminal_evidence_v2.session_finality")
        accepted_at = _instant(request.accepted_at, "terminal_request_v2.accepted_at")
        session_open = datetime.fromisoformat(f"{request.target_date}T15:05:00+08:00").astimezone(_UTC)
        expected_start = max(accepted_at, session_open)
        expected_end = datetime.fromisoformat(f"{request.target_date}T15:30:00+08:00").astimezone(_UTC)
        coverage_start = _instant(finality_value["coverage_start"], "terminal_evidence_v2.session_finality.coverage_start")
        coverage_end = _instant(finality_value["coverage_end"], "terminal_evidence_v2.session_finality.coverage_end")
        revision_through = _instant(finality_value["revision_ledger_through"], "terminal_evidence_v2.session_finality.revision_ledger_through")
        final_published = _instant(finality_value["publisher_available_at"], "terminal_evidence_v2.session_finality.publisher_available_at")
        finalized_at = _instant(finality_value["finalized_at"], "terminal_evidence_v2.session_finality.finalized_at")
        if (
            coverage_start != expected_start or coverage_end != expected_end
            or revision_through < expected_end or final_published > trusted_cutoff
            or finalized_at <= expected_end or finalized_at > acquired
        ):
            _fail("PHASE_TERMINAL_SESSION_COVERAGE_INVALID", "terminal_evidence_v2.session_finality")
        finality_refs = dict(refs)
        event_set_ref = _safe_reference(finality_value["event_set_ref"], "terminal_evidence_v2.session_finality.event_set_ref")
        if event_set_ref not in finality_refs["query_page_refs"]:
            _fail("PHASE_TERMINAL_EVENT_SET_REFERENCE_MISSING", "terminal_evidence_v2.session_finality.event_set_ref")
        event_identities = finality_value["event_identities"]
        if type(event_identities) is not list:
            _fail("PHASE_TERMINAL_EVENT_IDENTITIES_INVALID", "terminal_evidence_v2.session_finality.event_identities")
        normalized_event_identities: list[dict[str, str]] = []
        event_order: list[tuple[datetime, str]] = []
        for index, identity in enumerate(event_identities):
            location = f"terminal_evidence_v2.session_finality.event_identities[{index}]"
            if type(identity) is not dict or set(identity) != _PAF_FINALITY_EVENT_IDENTITY_FIELDS:
                _fail("PHASE_TERMINAL_EVENT_IDENTITIES_INVALID", location)
            fingerprint = _digest(identity["event_fingerprint"], f"{location}.event_fingerprint")
            event_at = _instant(identity["event_at"], f"{location}.event_at")
            if not expected_start <= event_at <= expected_end:
                _fail("PHASE_TERMINAL_EVENT_IDENTITY_OUTSIDE_COVERAGE", location)
            event_order.append((event_at, fingerprint))
            normalized_event_identities.append({
                "event_fingerprint": fingerprint,
                "event_at": _instant_text(event_at),
            })
        if (
            event_order != sorted(set(event_order))
            or len({fingerprint for _, fingerprint in event_order}) != len(event_order)
        ):
            _fail("PHASE_TERMINAL_EVENT_IDENTITIES_INVALID", "terminal_evidence_v2.session_finality.event_identities")
        expected_event_set_digest = _sha(_canonical(normalized_event_identities, "terminal_evidence_v2.event_identities"))
        if _digest(finality_value["event_set_digest"], "terminal_evidence_v2.session_finality.event_set_digest") != expected_event_set_digest:
            _fail("PHASE_TERMINAL_EVENT_SET_DIGEST_MISMATCH", "terminal_evidence_v2.session_finality.event_set_digest")
        normalized_finality = dict(finality_value)
        normalized_finality["event_set_ref"] = event_set_ref
        normalized_finality["event_identities"] = normalized_event_identities
        for name in (
            "coverage_start", "coverage_end", "revision_ledger_through",
            "publisher_available_at", "finalized_at",
        ):
            normalized_finality[name] = _instant_text(_instant(normalized_finality[name], f"terminal_evidence_v2.session_finality.{name}"))

    normalized = {
        "schema_id": PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA,
        "terminal_kind": request.terminal_kind,
        "request_digest": request.request_digest,
        "provider_id": _identifier(value["provider_id"], "terminal_evidence_v2.provider_id"),
        "provider_contract_id": _identifier(value["provider_contract_id"], "terminal_evidence_v2.provider_contract_id"),
        "issuer_id": _identifier(value["issuer_id"], "terminal_evidence_v2.issuer_id"),
        "exchange": request.exchange,
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "phase_id": "FIXED_PRICE_MATCH",
        "source_record_id": _identifier(value["source_record_id"], "terminal_evidence_v2.source_record_id"),
        "source_revision_id": _identifier(value["source_revision_id"], "terminal_evidence_v2.source_revision_id"),
        "source_revision_parent_sha256": parent,
        "raw_payload_sha256": raw_sha,
        "source_as_of": _instant_text(source_as_of),
        "publisher_available_at": _instant_text(published),
        "acquired_at": _instant_text(acquired),
        "available_at": _instant_text(available),
        "rights_evidence_id": refs["rights_ref"],
        "source_evidence_refs": refs,
        "status_at_15_00": normalized_status,
        "session_finality": normalized_finality,
    }
    canonical_json = _canonical(normalized, "terminal_evidence_v2")
    return CanonicalPhaseOrderTerminalEvidenceV2(canonical_json, _sha(canonical_json))


def _validate_phase_order_terminal_evidence_v2(
    value: Mapping[str, object],
    *,
    request: PhaseOrderTerminalEvidenceRequestV2,
    provider_contract: PhaseEvidenceProviderContract,
    pre_receipt: DisclosureEvidenceReceipt,
    post_receipt: DisclosureEvidenceReceipt,
    trusted_cutoff: datetime,
) -> CanonicalPhaseOrderTerminalEvidenceV2:
    material = _validate_phase_order_terminal_material_v2(
        value, request=request, trusted_cutoff=trusted_cutoff,
    )
    if (
        value["provider_id"] != provider_contract.provider_id
        or value["provider_contract_id"] != provider_contract.provider_contract_id
    ):
        _fail("PHASE_TERMINAL_EVIDENCE_BINDING_MISMATCH", "terminal_evidence_v2")
    refs = material.as_dict()["source_evidence_refs"]
    acquired = _instant(value["acquired_at"], "terminal_evidence_v2.acquired_at")
    if refs["acquisition_pre_ref"] != pre_receipt.reference or refs["acquisition_post_ref"] != post_receipt.reference:
        _fail("PHASE_TERMINAL_ACQUISITION_RECEIPT_MISMATCH", "terminal_evidence_v2.source_evidence_refs")
    pre_lower, pre_upper, _ = _validate_acquisition_receipt(
        pre_receipt,
        provider_contract_id=provider_contract.provider_contract_id,
        expected_ref=refs["acquisition_pre_ref"],
        request_digest=request.request_digest,
        location="terminal_evidence_v2.acquisition_pre",
    )
    post_lower, post_upper, _ = _validate_acquisition_receipt(
        post_receipt,
        provider_contract_id=provider_contract.provider_contract_id,
        expected_ref=refs["acquisition_post_ref"],
        request_digest=request.request_digest,
        location="terminal_evidence_v2.acquisition_post",
    )
    if post_lower < pre_lower or post_upper < pre_upper or acquired != post_upper:
        _fail("PHASE_TERMINAL_ACQUISITION_CLOCK_INVALID", "terminal_evidence_v2.acquisition")

    return material


def validate_phase_order_terminal_history_v2(
    evidence: CanonicalPhaseOrderTerminalEvidenceV2,
    *, request: PhaseOrderTerminalEvidenceRequestV2,
    committed_at: datetime,
) -> CanonicalPhaseOrderTerminalEvidenceV2:
    """Verify durable terminal semantics without issuing source authority.

    The original Ledger supplies its reconstructed historical request and
    committed timestamp. This pure decoder reads no clock, catalog, files or
    provider and cannot restore a live capability or qualify a new command.
    """
    if (
        type(evidence) is not CanonicalPhaseOrderTerminalEvidenceV2
        or type(request) is not PhaseOrderTerminalEvidenceRequestV2
        or type(committed_at) is not datetime or committed_at.tzinfo is None
    ):
        _fail("PHASE_TERMINAL_HISTORY_INVALID", "terminal_history_v2")
    material = _validate_phase_order_terminal_material_v2(
        json.loads(evidence.canonical_json), request=request,
        trusted_cutoff=committed_at,
    )
    if _instant(material.as_dict()["acquired_at"], "terminal_history_v2.acquired_at") > committed_at:
        _fail("PHASE_TERMINAL_HISTORY_ACQUISITION_AFTER_COMMIT", "terminal_history_v2.acquired_at")
    if material.canonical_json != evidence.canonical_json or material.evidence_digest != evidence.evidence_digest:
        _fail("PHASE_TERMINAL_HISTORY_INVALID", "terminal_history_v2")
    return evidence


class PhaseCounterChainCommitFence:
    """Short-lived original-registry fence held across the Ledger commit.

    The original owner context is entered before the registry revoke lock.
    ``validate_before_commit`` performs only protected local checks; it never
    calls the owner clock, reader, archive, budget client, or network.
    """

    __slots__ = (
        "_registry", "_capability", "_request", "_issued", "_entry",
        "_owner", "_owner_fence", "_thread_id", "_active",
    )

    def __init__(
        self, *, registry: "PhaseEvidenceProviderRegistry",
        capability: QualifiedPhaseCounterChainCapability,
        request: PhaseEvidenceRequest, issued: tuple[object, ...],
        entry: _PhaseSelectionCatalogEntry, owner: _PhaseEvidenceOwnerBinding,
        owner_fence: object, _token: object,
    ) -> None:
        if _token is not _COUNTER_CHAIN_COMMIT_FENCE_TOKEN:
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_PRIVATE", "commit_fence")
        self._registry = registry
        self._capability = capability
        self._request = request
        self._issued = issued
        self._entry = entry
        self._owner = owner
        self._owner_fence = owner_fence
        self._thread_id = threading.get_ident()
        self._active = True

    def validate_before_commit(self) -> None:
        """Validate exact authority while both owner and registry locks are held."""
        if not self._active or threading.get_ident() != self._thread_id:
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "commit_fence")
        validator = getattr(self._owner_fence, "validate_before_commit", None)
        if not callable(validator):
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence")
        try:
            validator()
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence",
            ) from exc
        self._registry._assert_phase_counter_chain_commit_current(
            self._capability, self._request, self._issued,
            self._entry, self._owner,
        )

    def _close(self) -> None:
        self._active = False


@_phase_source_registry_identity
class PhaseEvidenceProviderRegistry:
    """Descriptive registry facade; caller-provided contracts grant no authority."""

    __slots__ = (
        "_contracts", "_identity", "_registry_generation", "_owner_entry",
        "_issued_phase_valuations", "_issued_close_auction_valuations",
        "_issued_prepared_contexts", "_revoked_prepared_contexts", "_consumed_prepared_contexts",
        "_issued_selection_resolutions", "_revoked_selection_capabilities",
        "_is_controlled_selection_registry", "_selection_entry", "_evidence_entry",
        "_prepared_by_request_digest", "_is_controlled_evidence_registry",
        "_issued_phase_evidence", "_revoked_phase_evidence_capabilities",
        "_issued_phase_terminal_evidence", "_revoked_phase_terminal_capabilities",
        "_issued_phase_terminal_evidence_v2", "_revoked_phase_terminal_v2_capabilities",
        "_issued_phase_counter_chains", "_revoked_phase_counter_chain_capabilities",
        "_data_usage_capability_factory", "_runtime_source_binding",
        "_counter_chain_commit_lock",
    )

    def __init__(
        self,
        contracts: tuple[PhaseEvidenceProviderContract, ...] = (),
        *,
        data_usage_capability_factory: Callable[..., object] | None = None,
    ) -> None:
        if type(contracts) is not tuple:
            _fail("PHASE_REGISTRY_SHAPE_INVALID", "registry.contracts")
        if any(type(item) is not PhaseEvidenceProviderContract for item in contracts):
            _fail("PHASE_REGISTRY_SHAPE_INVALID", "registry.contracts")
        ids = [item.provider_contract_id for item in contracts]
        if len(set(ids)) != len(ids):
            _fail("PHASE_REGISTRY_DUPLICATE_CONTRACT", "registry.contracts")
        if data_usage_capability_factory is not None and not callable(data_usage_capability_factory):
            _fail("PHASE_DATA_USAGE_FACTORY_INVALID", "registry.data_usage_capability_factory")
        self._contracts = tuple(contracts)
        # This callback is lazy; a descriptive Registry never invokes it.
        self._data_usage_capability_factory = data_usage_capability_factory
        # A public registry is descriptive only, even when its input is empty.
        # Only a future module-owned catalog-created registry could use the
        # private production identity, and that catalog is empty in this slice.
        self._identity = object()
        self._runtime_source_binding = None
        self._registry_generation = 0
        self._owner_entry = None
        self._issued_phase_valuations = {}
        self._issued_close_auction_valuations = {}
        self._selection_entry = None
        self._evidence_entry = None
        self._is_controlled_selection_registry = False
        self._is_controlled_evidence_registry = False
        self._issued_prepared_contexts: dict[int, tuple[object, ...]] = {}
        self._revoked_prepared_contexts: dict[int, PhaseOrderSelectionPreparedContext] = {}
        self._consumed_prepared_contexts: dict[int, PhaseOrderSelectionPreparedContext] = {}
        self._prepared_by_request_digest: dict[str, PhaseOrderSelectionPreparedContext] = {}
        # This map is intentionally local to the exact registry instance.  A
        # serialized Resolution or a second registry with the same descriptive
        # contracts can never stand in for an object actually issued here.
        self._issued_selection_resolutions: dict[int, tuple[object, ...]] = {}
        self._revoked_selection_capabilities: dict[int, QualifiedPhaseOrderSelectionCapability] = {}
        self._issued_phase_evidence: dict[int, tuple[object, ...]] = {}
        self._revoked_phase_evidence_capabilities: dict[int, QualifiedPhaseEvidenceCapability] = {}
        self._issued_phase_terminal_evidence: dict[int, tuple[object, ...]] = {}
        self._revoked_phase_terminal_capabilities: dict[int, QualifiedPhaseOrderTerminalEvidenceCapability] = {}
        self._issued_phase_terminal_evidence_v2: dict[int, tuple[object, ...]] = {}
        self._revoked_phase_terminal_v2_capabilities: dict[int, QualifiedPhaseOrderTerminalEvidenceCapabilityV2] = {}
        self._issued_phase_counter_chains: dict[int, tuple[object, ...]] = {}
        self._revoked_phase_counter_chain_capabilities: dict[int, QualifiedPhaseCounterChainCapability] = {}
        # Serializes exact-capability denial with the Ledger commit fence.
        # Owner locks are always acquired first; this RLock is second.
        self._counter_chain_commit_lock = threading.RLock()

    @classmethod
    @_phase_source_owner_fenced
    def _from_runtime_resources(
        cls,
        *,
        data_usage_capability_factory: Callable[..., object] | None = None,
        profile_lease: object | None = None,
        source_clock: Callable[[], ClockReading] | None = None,
        runtime_configuration: Mapping[str, object] | None = None,
    ) -> "PhaseEvidenceProviderRegistry":
        """Build the original runtime Registry from original owner factories.

        The static factory catalogue carries audited provider/contract
        identity, coverage, and a module-owned factory. The factory creates
        the owner, contract, adapter and archive only after receiving the exact
        active ProfileLease and verified CONFIG/6 mapping. An empty catalog
        returns before inspecting any supplied runtime object or callback.
        """
        registration = _configured_phase_source_registration_locked(_PHASE_SOURCE_OWNER_STATE)
        if registration is None:
            registry = cls(())
            registry._identity = _PRODUCTION_REGISTRY_ID
            return registry
        if not callable(data_usage_capability_factory):
            _fail("PHASE_DATA_USAGE_FACTORY_INVALID", "registry.data_usage_capability_factory")
        try:
            from aq_next.persistence.profile_lease import ProfileLease
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_PROFILE_LEASE_OWNER_NOT_READY", "registry.profile_lease") from exc
        if type(profile_lease) is not ProfileLease:
            _fail("PHASE_PROFILE_LEASE_REQUIRED", "registry.profile_lease")
        try:
            profile_lease.assert_owner()
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_PROFILE_LEASE_NOT_CURRENT", "registry.profile_lease",
            ) from exc
        if (
            not isinstance(runtime_configuration, Mapping)
            or runtime_configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/6"
        ):
            _fail("PHASE_RUNTIME_CONFIGURATION_NOT_VERIFIED", "registry.configuration")
        account_id = _identifier(runtime_configuration.get("account_id"), "registry.configuration.account_id")
        configuration_digest = _digest(
            runtime_configuration.get("digest"), "registry.configuration.digest",
        )
        if not _is_exact_windows_ntp_commit_reader(source_clock):
            _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "registry.source_clock")
        try:
            product = registration.factory(
                registration=registration,
                profile_lease=profile_lease,
                runtime_configuration=runtime_configuration,
                source_clock=source_clock,
                data_usage_capability_factory=data_usage_capability_factory,
            )
        except PhaseEvidenceError:
            raise
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_SOURCE_RUNTIME_FACTORY_NOT_READY", "registry.catalog") from exc
        if type(product) is not _PhaseSourceRuntimeBinding or product._controlled:
            _fail("PHASE_SOURCE_RUNTIME_FACTORY_PRODUCT_INVALID", "registry.catalog")
        if (
            product.registration is not registration
            or product.profile_lease is not profile_lease
            or product.account_id != account_id
            or product.configuration_digest != configuration_digest
            or product.configuration_schema != runtime_configuration.get("schema")
            or product.source_clock is not source_clock
            or product.data_usage_capability_factory is not data_usage_capability_factory
        ):
            _fail("PHASE_SOURCE_RUNTIME_FACTORY_IDENTITY_MISMATCH", "registry.catalog")
        return cls._from_audited_phase_source_runtime(
            product, data_usage_capability_factory=data_usage_capability_factory,
            _token=_PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN,
        )

    @classmethod
    @_phase_source_owner_fenced
    def _from_audited_phase_source_runtime(
        cls, product: _PhaseSourceRuntimeBinding, *,
        data_usage_capability_factory: Callable[..., object], _token: object,
    ) -> "PhaseEvidenceProviderRegistry":
        """Install one factory-created owner into the original Registry."""
        if _token is not _PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN:
            _fail("PHASE_EVIDENCE_REGISTRY_FACTORY_PRIVATE", "registry")
        catalog = _AUDITED_PHASE_SOURCE_FACTORY_CATALOG
        if (
            type(product) is not _PhaseSourceRuntimeBinding
            or product._controlled
            or catalog.get(product.registration.provider_contract_id) is not product.registration
            or not callable(data_usage_capability_factory)
            or product.data_usage_capability_factory is not data_usage_capability_factory
            or product.catalog_entry.provider_contract is not product.provider_contract
            or product.catalog_entry.evidence_owner.provider_contract is not product.provider_contract
            or product.provider_contract.counter_chain_snapshot_source is not product.archive
        ):
            _fail("PHASE_SOURCE_RUNTIME_FACTORY_PRODUCT_INVALID", "registry.catalog")
        entry = product.catalog_entry
        if (
            type(entry) is not _PhaseSelectionCatalogEntry
            or entry._controlled
            or type(entry.provider_contract) is not PhaseEvidenceProviderContract
            or type(entry.evidence_owner) is not _PhaseEvidenceOwnerBinding
            or entry.evidence_owner._controlled
        ):
            _fail("PHASE_SOURCE_CATALOG_ENTRY_INVALID", "registry.catalog")
        product.profile_lease.assert_owner()
        product.archive._assert_open_lease()
        registry = cls(
            (product.provider_contract,),
            data_usage_capability_factory=data_usage_capability_factory,
        )
        registry._identity = _PRODUCTION_REGISTRY_ID
        registry._runtime_source_binding = product
        registry._evidence_entry = entry
        registry._selection_entry = entry if entry.owner is not None else None
        registry._owner_entry = entry.evidence_owner
        product.archive._bind_audited_catalog_context(
            registry, entry, entry.evidence_owner,
            _token=_PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN,
        )
        product.assert_current(registry=registry, entry=entry)
        return registry

    def _is_registered_catalog_entry(self, entry: object) -> bool:
        if type(entry) is not _PhaseSelectionCatalogEntry:
            return False
        if entry is not self._selection_entry and entry is not self._evidence_entry:
            return False
        if not any(item is entry.provider_contract for item in self._contracts):
            return False
        if self._is_controlled_selection_registry or self._is_controlled_evidence_registry:
            return entry._controlled and self._identity is not _PRODUCTION_REGISTRY_ID
        return (
            self._identity is _PRODUCTION_REGISTRY_ID
            and self._is_audited_runtime_entry(entry)
        )

    def _is_registered_selection_entry(self, entry: object) -> bool:
        if type(entry) is not _PhaseSelectionCatalogEntry:
            return False
        if self._selection_entry is not entry or type(entry.owner) is not _PhaseSelectionOwnerBinding:
            return False
        if not any(item is entry.provider_contract for item in self._contracts) or entry.owner.provider_contract is not entry.provider_contract:
            return False
        if self._is_controlled_selection_registry:
            return entry._controlled and entry.owner._controlled and self._identity is not _PRODUCTION_REGISTRY_ID
        return (
            self._identity is _PRODUCTION_REGISTRY_ID
            and self._is_audited_runtime_entry(entry)
        )

    def _is_registered_evidence_entry(self, entry: object) -> bool:
        if type(entry) is not _PhaseSelectionCatalogEntry:
            return False
        if self._evidence_entry is not entry or type(entry.evidence_owner) is not _PhaseEvidenceOwnerBinding:
            return False
        if entry.evidence_owner.provider_contract is not entry.provider_contract:
            return False
        if entry.evidence_owner.counter_chain_snapshot_source is not entry.provider_contract.counter_chain_snapshot_source:
            return False
        if not any(item is entry.provider_contract for item in self._contracts):
            return False
        if self._is_controlled_evidence_registry:
            return entry._controlled and entry.evidence_owner._controlled and self._identity is not _PRODUCTION_REGISTRY_ID
        return (
            self._identity is _PRODUCTION_REGISTRY_ID
            and self._is_audited_runtime_entry(entry)
        )

    def _is_audited_runtime_entry(self, entry: object) -> bool:
        product = self._runtime_source_binding
        if (
            type(product) is not _PhaseSourceRuntimeBinding
            or product._controlled
            or product.catalog_entry is not entry
            or entry is not self._evidence_entry
            or entry.provider_contract is not product.provider_contract
            or entry.evidence_owner.provider_contract is not product.provider_contract
        ):
            return False
        try:
            product.assert_current(registry=self, entry=entry)
        except Exception:
            return False
        return True

    def _runtime_request_matches(self, request: object) -> bool:
        if self._identity is not _PRODUCTION_REGISTRY_ID:
            return True
        product = self._runtime_source_binding
        if type(product) is not _PhaseSourceRuntimeBinding or product._controlled:
            return False
        try:
            product.assert_current(registry=self, entry=self._evidence_entry)
            product.assert_request(request)
        except Exception:
            return False
        return True

    def _runtime_owner_state_matches(self, request: object, owner_state: object) -> bool:
        if self._identity is not _PRODUCTION_REGISTRY_ID:
            return True
        product = self._runtime_source_binding
        if type(product) is not _PhaseSourceRuntimeBinding or product._controlled:
            return False
        try:
            product.assert_current(registry=self, entry=self._evidence_entry)
            product.assert_request(request)
            if type(owner_state) is _PhaseEvidenceOwnerState:
                product.assert_owner_state(owner_state)
            elif type(owner_state) is _PhaseSelectionOwnerState:
                product.assert_selection_owner_state(owner_state)
            else:
                return False
        except Exception:
            return False
        return True

    @classmethod
    @_phase_source_owner_fenced
    def _from_audited_selection_entry(
        cls,
        contracts: tuple[PhaseEvidenceProviderContract, ...],
        entry: _PhaseSelectionCatalogEntry,
        *,
        _token: object,
    ) -> "PhaseEvidenceProviderRegistry":
        """Construct only from an exact entry already admitted by this module."""
        if _token is not _PHASE_SELECTION_REGISTRY_FACTORY_TOKEN:
            _fail("PHASE_SELECTION_REGISTRY_FACTORY_PRIVATE", "registry")
        if (
            type(entry) is not _PhaseSelectionCatalogEntry
            or entry._controlled
            or type(entry) not in _AUDITED_PHASE_SOURCE_CATALOG
            or _AUDITED_PHASE_SOURCE_CATALOG[type(entry)] is not entry
            or type(contracts) is not tuple
            or entry.provider_contract not in contracts
        ):
            _fail("PHASE_SELECTION_SOURCE_OWNER_NOT_REGISTERED", "registry")
        registry = cls(contracts)
        registry._identity = _PRODUCTION_REGISTRY_ID
        registry._selection_entry = entry
        registry._evidence_entry = entry if entry.evidence_owner is not None else None
        registry._owner_entry = entry.owner
        return registry

    @classmethod
    @_phase_source_owner_fenced
    def _from_audited_phase_source_entry(
        cls,
        contracts: tuple[PhaseEvidenceProviderContract, ...],
        entry: _PhaseSelectionCatalogEntry,
        *,
        data_usage_capability_factory: Callable[..., object] | None = None,
        profile_lease: object,
        _token: object,
    ) -> "PhaseEvidenceProviderRegistry":
        """Construct the same original Registry from its exact audited owner."""
        if _token is not _PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN:
            _fail("PHASE_EVIDENCE_REGISTRY_FACTORY_PRIVATE", "registry")
        if (
            type(entry) is not _PhaseSelectionCatalogEntry
            or entry._controlled
            or type(entry.evidence_owner) is not _PhaseEvidenceOwnerBinding
            or type(entry) not in _AUDITED_PHASE_SOURCE_CATALOG
            or _AUDITED_PHASE_SOURCE_CATALOG[type(entry)] is not entry
            or type(contracts) is not tuple
            or not any(contract is entry.provider_contract for contract in contracts)
        ):
            _fail("PHASE_EVIDENCE_SOURCE_OWNER_NOT_REGISTERED", "registry")
        try:
            from aq_next.persistence.profile_lease import ProfileLease
            from aq_next.data.paper_phase_source_archive import PhaseSourceArchive
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_PROFILE_LEASE_OWNER_NOT_READY", "registry.profile_lease") from exc
        snapshot_source = entry.provider_contract.counter_chain_snapshot_source
        if (
            type(profile_lease) is not ProfileLease
            or type(snapshot_source) is not PhaseSourceArchive
            or snapshot_source._profile_lease is not profile_lease
        ):
            _fail("PHASE_SOURCE_ARCHIVE_PROFILE_LEASE_MISMATCH", "registry.profile_lease")
        try:
            snapshot_source._assert_open_lease()
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_SOURCE_ARCHIVE_PROFILE_LEASE_NOT_CURRENT", "registry.profile_lease",
            ) from exc
        registry = cls(
            contracts,
            data_usage_capability_factory=data_usage_capability_factory,
        )
        registry._identity = _PRODUCTION_REGISTRY_ID
        registry._evidence_entry = entry
        registry._selection_entry = entry if entry.owner is not None else None
        registry._owner_entry = entry.evidence_owner
        bind_snapshot_source = getattr(snapshot_source, "_bind_audited_catalog_context", None)
        if callable(bind_snapshot_source):
            # The archive was constructed before the registry and was already
            # fixed into the audited contract. Bind it only after this factory
            # has installed the exact production owner/catalog identity.
            bind_snapshot_source(
                registry, entry, entry.evidence_owner,
                _token=_PHASE_EVIDENCE_REGISTRY_FACTORY_TOKEN,
            )
        return registry

    def issue_phase_valuation(self, request):
        if not self._runtime_request_matches(request):
            from aq_next.data.paper_phase_valuation import PhaseValuationError
            raise PhaseValuationError("PHASE_VALUATION_SOURCE_NOT_READY")
        from aq_next.data.paper_phase_valuation import issue_phase_valuation
        return issue_phase_valuation(self, request)

    def revalidate_phase_valuation(self, result, reading, *, max_age_seconds=300):
        from aq_next.data.paper_phase_valuation import revalidate_phase_valuation
        return revalidate_phase_valuation(self, result, reading, max_age_seconds=max_age_seconds)

    def issue_close_auction_valuation(self, request):
        from aq_next.data.paper_phase_valuation import (
            CloseAuctionValuationRequest, PhaseValuationError, issue_close_auction_valuation,
        )
        if type(request) is not CloseAuctionValuationRequest:
            raise PhaseValuationError("CLOSE_AUCTION_VALUATION_REQUEST_INVALID")
        if not self._runtime_request_matches(request):
            from aq_next.data.paper_phase_valuation import _close_resolution
            return _close_resolution("NOT_READY", request, code="CLOSE_AUCTION_VALUATION_RUNTIME_BINDING_MISMATCH")
        return issue_close_auction_valuation(self, request)

    def revalidate_close_auction_valuation(self, capability, exact_request, current_reading):
        from aq_next.data.paper_phase_valuation import (
            CloseAuctionValuationRequest, PhaseValuationError,
            revalidate_close_auction_valuation,
        )
        if type(exact_request) is not CloseAuctionValuationRequest:
            raise PhaseValuationError("CLOSE_AUCTION_VALUATION_REQUEST_INVALID")
        if not self._runtime_request_matches(exact_request):
            raise PhaseValuationError("CLOSE_AUCTION_VALUATION_RUNTIME_BINDING_MISMATCH")
        return revalidate_close_auction_valuation(self, capability, exact_request, current_reading)

    @property
    def contracts(self) -> tuple[PhaseEvidenceProviderContract, ...]:
        return self._contracts

    def source_catalog_status(self) -> Mapping[str, object]:
        """Return a no-I/O projection of the original source/factory catalog.

        This is diagnostic only. It does not construct a provider, invoke a
        factory or reader, issue a capability, or replace the full owner and
        lease revalidation performed by ``prepare_phase_order_selection_context``.
        """
        with _phase_source_owner_lock() as state:
            generation, source_digest = _phase_source_owner_snapshot_locked(state)
            source_ids: set[str] = set()
            exchanges: set[str] = set()
            phases: set[str] = set()
            factory_ids: set[str] = set()
            source_bindings: set[tuple[str, str]] = set()
            catalog_shape_valid = True
            for key, entry in state.source_catalog.items():
                if (
                    type(key) is not type
                    or type(entry) is not _PhaseSelectionCatalogEntry
                    or key is not type(entry)
                    or type(entry.provider_contract) is not PhaseEvidenceProviderContract
                ):
                    catalog_shape_valid = False
                    break
                contract = entry.provider_contract
                registration = state.factory_catalog.get(contract.provider_contract_id)
                if (
                    type(registration) is not _AuditedPhaseSourceFactoryRegistration
                    or registration.provider_id != contract.provider_id
                    or registration.contract_identity_sha256
                    != _phase_provider_contract_identity_digest(contract)
                ):
                    catalog_shape_valid = False
                    break
                source_ids.add(contract.provider_contract_id)
                source_bindings.add((contract.provider_id, contract.provider_contract_id))
                exchanges.update(contract.exchanges)
                phases.update(contract.phase_ids)
            if catalog_shape_valid:
                for key, registration in state.factory_catalog.items():
                    if (
                        type(key) is not str
                        or type(registration) is not _AuditedPhaseSourceFactoryRegistration
                        or key != registration.provider_contract_id
                    ):
                        catalog_shape_valid = False
                        break
                    factory_ids.add(key)

            runtime = self._runtime_source_binding
            runtime_bound = (
                type(runtime) is _PhaseSourceRuntimeBinding
                and runtime._controlled is False
            )
            selection_entry = self._selection_entry
            selection_entry_bound = (
                type(selection_entry) is _PhaseSelectionCatalogEntry
                and state.source_catalog.get(type(selection_entry)) is selection_entry
                and selection_entry.provider_contract.provider_contract_id in factory_ids
            )
            production_registry = self._identity is _PRODUCTION_REGISTRY_ID
            data_usage_factory_bound = callable(self._data_usage_capability_factory)
            owner_delegation_ready = bool(
                catalog_shape_valid
                and production_registry
                and runtime_bound
                and selection_entry_bound
                and data_usage_factory_bound
            )
            return MappingProxyType({
                "schema_id": "AQN-PAPER-PHASE-SOURCE-CATALOG-STATUS/1",
                "state": "OWNER_DELEGATION_READY" if owner_delegation_ready else "NOT_READY",
                "diagnostic_only": True,
                "catalog_generation": generation,
                "source_state_digest": source_digest,
                "catalog_shape_valid": catalog_shape_valid,
                "production_registry": production_registry,
                "runtime_binding_bound": runtime_bound,
                "selection_entry_bound": selection_entry_bound,
                "data_usage_factory_bound": data_usage_factory_bound,
                "owner_delegation_ready": owner_delegation_ready,
                "source_catalog_entry_count": len(state.source_catalog),
                "factory_catalog_entry_count": len(state.factory_catalog),
                "source_provider_contract_ids": tuple(sorted(source_ids)),
                "factory_provider_contract_ids": tuple(sorted(factory_ids)),
                "source_provider_bindings": tuple(sorted(source_bindings)),
                "source_exchanges": tuple(sorted(exchanges)),
                "source_phase_ids": tuple(sorted(phases)),
            })

    def issue_phase_evidence(
        self,
        provider_contract_id: str,
        request: PhaseEvidenceRequest,
        *,
        source_clock: Callable[[], ClockReading],
    ) -> PhaseEvidenceResult:
        _identifier(provider_contract_id, "provider_contract_id")
        if type(request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        request_digest = _request_digest(request)
        if not callable(source_clock):
            _fail("PHASE_CLOCK_READER_INVALID", "source_clock")
        contract = next((item for item in self._contracts if item.provider_contract_id == provider_contract_id), None)
        entry = self._evidence_entry
        # The public registry and the immutable production-empty catalog stop
        # here.  In particular, they do not invoke the caller clock, adapter,
        # source reader, acquisition store, or transport.
        if (
            contract is None
            or type(entry) is not _PhaseSelectionCatalogEntry
            or entry.provider_contract is not contract
            or not self._is_registered_evidence_entry(entry)
        ):
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_PROVIDER_NOT_READY")
        owner = entry.evidence_owner
        if type(owner) is not _PhaseEvidenceOwnerBinding:
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_OWNER_NOT_IMPLEMENTED")
        if source_clock is not owner.source_clock:
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_TRUSTED_CLOCK_REQUIRED")
        if not self._runtime_request_matches(request):
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_RUNTIME_BINDING_MISMATCH")

        try:
            owner_state = owner.preflight(request)
        except PhaseEvidenceError as exc:
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, exc.code)
        except Exception:
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_OWNER_PREFLIGHT_FAILED")
        if not _phase_evidence_state_matches_owner(owner_state, owner=owner, request=request):
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_OWNER_PREFLIGHT_NOT_READY")
        if not self._runtime_owner_state_matches(request, owner_state):
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH")
        if owner._controlled != self._is_controlled_evidence_registry:
            return PhaseEvidenceResult("NOT_READY", request_digest, None, None, None, "PHASE_SOURCE_OWNER_REGISTRY_MISMATCH")

        # A production raw-source path must be able to reserve DATA usage
        # before its first supplier read. CONTROLLED schema tests stay outside
        # the production budget ledger and can never become SOURCE evidence.
        if not owner._controlled and (
            self._identity is not _PRODUCTION_REGISTRY_ID
            or not callable(self._data_usage_capability_factory)
            or not callable(owner.preflight_data_usage)
        ):
            return PhaseEvidenceResult(
                "NOT_READY", request_digest, None, None, None,
                "PHASE_DATA_USAGE_OWNER_NOT_READY",
            )

        data_usage_capability = None
        data_request_id: str | None = None
        data_usage_reserved = False
        data_usage_settled = False
        data_usage_indeterminate = False
        data_usage_failure_code = "PHASE_DATA_PROVIDER_CALL_NOT_VALIDATED"

        try:
            # The request clock is separately verified by the exact original
            # authority; a shaped ClockReading or origin string is not trust.
            if owner.acquisition_authority.verify_trusted_clock(request.requested_at) is not True:
                _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "request.requested_at")
            if type(contract.adapter) is not contract.adapter_type:
                _fail("PHASE_ADAPTER_TYPE_INVALID", "provider_contract.adapter")
            if not all(callable(getattr(contract.adapter, name, None)) for name in (
                "phase_source_contract", "assert_phase_source_rights", "query_phase_evidence",
            )):
                _fail("PHASE_ADAPTER_PROTOCOL_NOT_READY", "provider_contract.adapter")
            try:
                source_contract = contract.adapter.phase_source_contract()
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_SOURCE_CONTRACT_NOT_READY", "provider_contract.adapter") from exc
            if not _phase_source_contract_matches(source_contract, contract):
                _fail("PHASE_SOURCE_CONTRACT_MISMATCH", "provider_contract.adapter")

            pre_reading = _phase_owner_clock_reading(owner, issued=owner_state)
            pre_receipt = _phase_owner_acquisition_receipt(owner, request, pre_reading, suffix="pre")
            try:
                contract.adapter.assert_phase_source_rights(request, pre_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_NOT_READY", "provider_contract.adapter") from exc
            if not owner._controlled:
                try:
                    source_config = owner.preflight_data_usage(
                        request, source_contract, owner_state,
                    )
                except PhaseEvidenceError:
                    raise
                except Exception as exc:
                    raise PhaseEvidenceError("PHASE_DATA_USAGE_OWNER_NOT_READY", "source_owner.data_usage") from exc
                if not isinstance(source_config, Mapping) or not source_config:
                    _fail("PHASE_DATA_USAGE_OWNER_NOT_READY", "source_owner.data_usage")
                data_request_id, request_identity = _phase_data_provider_call_identity(
                    request, contract, source_contract, source_config,
                )
                try:
                    from aq_next.providers.data import DataUsageCapability
                    from aq_next.providers.budgeted import (
                        BudgetRequestType, Reservation, ReservationStatus,
                    )
                except Exception as exc:
                    raise PhaseEvidenceError("PHASE_DATA_USAGE_API_NOT_READY", "budget") from exc
                try:
                    data_usage_capability = self._data_usage_capability_factory(
                        source_config=source_config,
                        max_input_bytes=MAX_PHASE_JSON_BYTES,
                    )
                except Exception as exc:
                    raise PhaseEvidenceError("PHASE_DATA_USAGE_POLICY_NOT_READY", "budget") from exc
                if (
                    type(data_usage_capability) is not DataUsageCapability
                    or dict(data_usage_capability.source_config) != dict(source_config)
                    or data_usage_capability.max_input_bytes != MAX_PHASE_JSON_BYTES
                ):
                    _fail("PHASE_DATA_USAGE_CAPABILITY_INVALID", "budget")
                try:
                    reservation = data_usage_capability.reserve_provider_call(
                        data_request_id,
                        request_identity=request_identity,
                    )
                except Exception as exc:
                    raise PhaseEvidenceError("PHASE_DATA_PROVIDER_RESERVATION_NOT_READY", "budget") from exc
                # Mark the returned reservation owned before validating it so
                # an unexpected shape is still settled as a failed dispatch.
                data_usage_reserved = True
                if (
                    type(reservation) is not Reservation
                    or reservation.grant_id != data_usage_capability.grant_id
                    or reservation.request_id != data_request_id
                    or reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                    or reservation.status is not ReservationStatus.DISPATCHED
                    or reservation.newly_created is not True
                ):
                    _fail("PHASE_DATA_PROVIDER_RESERVATION_INVALID", "budget")
            try:
                data_usage_indeterminate = data_usage_reserved
                raw_result = contract.adapter.query_phase_evidence(request)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_QUERY_ERROR", "provider_contract.adapter") from exc
            data_usage_indeterminate = False
            post_reading = _phase_owner_clock_reading(owner, issued=owner_state, previous=pre_reading)
            post_receipt = _phase_owner_acquisition_receipt(owner, request, post_reading, suffix="post")
            try:
                contract.adapter.assert_phase_source_rights(request, post_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_REVOKED_AFTER_QUERY", "provider_contract.adapter") from exc
            if raw_result is None:
                data_usage_failure_code = "PHASE_QUERY_UNKNOWN"
                return PhaseEvidenceResult("UNKNOWN", request_digest, None, None, None, "PHASE_QUERY_UNKNOWN")
            try:
                evidence = validate_phase_evidence(
                    raw_result,
                    request=request,
                    provider_contract=contract,
                    pre_receipt=pre_receipt,
                    post_receipt=post_receipt,
                )
            except PhaseEvidenceError as exc:
                data_usage_failure_code = exc.code
                return PhaseEvidenceResult("UNKNOWN", request_digest, None, None, None, exc.code)

            evidence_value = evidence.as_dict()
            raw_ref = evidence_value["source_evidence_refs"]["raw_artifact_ref"]
            try:
                data_usage_indeterminate = data_usage_reserved
                source_set = contract.read_evidence(request)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_OBSERVATION_SET_NOT_READY", "source_reader") from exc
            data_usage_indeterminate = False
            normalized_set, reader_revision_digest = _phase_physical_source_set(source_set, request, raw_ref)
            try:
                data_usage_indeterminate = data_usage_reserved
                raw_bytes = contract.read_artifact(raw_ref, evidence_value["raw_payload_sha256"])
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact") from exc
            data_usage_indeterminate = False
            if type(raw_bytes) is not bytes or len(raw_bytes) > MAX_PHASE_JSON_BYTES:
                _fail("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact")
            raw_digest = hashlib.sha256(raw_bytes).hexdigest()
            if raw_digest != evidence_value["raw_payload_sha256"]:
                _fail("PHASE_RAW_ARTIFACT_DIGEST_MISMATCH", "source_reader.artifact")
            try:
                source_proof = owner.validate_source(
                    request, evidence, normalized_set, raw_bytes,
                    pre_receipt, post_receipt, owner_state,
                )
            except PhaseEvidenceError:
                raise
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_SOURCE_RECORD_NOT_READY", "source_owner.record") from exc
            if not _phase_source_validation_matches(
                source_proof,
                evidence=evidence,
                owner_state=owner_state,
                revision_digest=reader_revision_digest,
            ):
                _fail("PHASE_SOURCE_RECORD_NOT_CLOSED", "source_owner.record")
            try:
                owner_state_after = owner.revalidate(request, evidence, owner_state)
            except PhaseEvidenceError:
                raise
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_SOURCE_OWNER_REVALIDATION_FAILED", "source_owner") from exc
            _same_phase_evidence_owner_state(owner_state, owner_state_after, owner=owner, request=request)

            if data_usage_reserved:
                try:
                    settled = data_usage_capability.complete_provider_call(data_request_id)
                    from aq_next.providers.budgeted import (
                        BudgetRequestType, Reservation, ReservationStatus,
                    )
                except Exception as exc:
                    raise PhaseEvidenceError("PHASE_DATA_PROVIDER_SETTLEMENT_NOT_READY", "budget") from exc
                if (
                    type(settled) is not Reservation
                    or settled.grant_id != data_usage_capability.grant_id
                    or settled.request_id != data_request_id
                    or settled.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                    or settled.status is not ReservationStatus.SUCCEEDED
                ):
                    _fail("PHASE_DATA_PROVIDER_SETTLEMENT_INVALID", "budget")
                data_usage_settled = True

            source_capability = RegisteredPhaseSourceCapability(
                provider_id=contract.provider_id,
                provider_contract_id=contract.provider_contract_id,
                registry=self,
                registry_identity=self._identity,
                catalog_entry=entry,
                _token=_CAPABILITY_TOKEN,
            )
            capability = QualifiedPhaseEvidenceCapability(
                provider_contract_id=contract.provider_contract_id,
                request_digest=request_digest,
                evidence_digest=evidence.evidence_digest,
                registry=self,
                registry_identity=self._identity,
                source_capability=source_capability,
                _token=_CAPABILITY_TOKEN,
            )
            result = PhaseEvidenceResult(
                evidence_value["outcome"], request_digest, evidence, None,
                capability, "SOURCE_QUALIFIED",
            )
            self._issued_phase_evidence[id(capability)] = (
                capability, result, request, evidence, owner_state, owner,
                entry, source_proof, normalized_set, reader_revision_digest,
                raw_bytes, pre_receipt, post_receipt, pre_reading, post_reading,
            )
            return result
        except PhaseEvidenceError as exc:
            data_usage_failure_code = exc.code
            status = "ERROR" if exc.code == "PHASE_QUERY_ERROR" else "NOT_READY"
            return PhaseEvidenceResult(status, request_digest, None, None, None, exc.code)
        except Exception:
            data_usage_failure_code = "PHASE_SOURCE_ISSUER_ERROR"
            return PhaseEvidenceResult("ERROR", request_digest, None, None, None, "PHASE_SOURCE_ISSUER_ERROR")
        finally:
            if data_usage_reserved and not data_usage_settled:
                try:
                    data_usage_capability.fail_provider_call(
                        data_request_id,
                        data_usage_failure_code,
                        indeterminate=data_usage_indeterminate,
                    )
                except Exception:
                    # A failed settlement cannot issue SOURCE evidence; the
                    # original capability remains unavailable to this call.
                    pass

    @_phase_source_revocation_fenced
    def revalidate_capability(
        self,
        capability: QualifiedPhaseEvidenceCapability,
        request: PhaseEvidenceRequest,
    ) -> QualifiedPhaseEvidenceCapability:
        if type(request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        request_digest = _request_digest(request)
        if type(capability) is not QualifiedPhaseEvidenceCapability:
            _fail("PHASE_CAPABILITY_NOT_QUALIFIED", "capability")
        if capability._registry is not self or capability.registry_identity is not self._identity:
            _fail("PHASE_CAPABILITY_REGISTRY_MISMATCH", "capability")
        issued = self._issued_phase_evidence.get(id(capability))
        if (
            type(issued) is not tuple
            or len(issued) != 15
            or issued[0] is not capability
            or id(capability) in self._revoked_phase_evidence_capabilities
        ):
            _fail("PHASE_CAPABILITY_NOT_CURRENT", "capability")
        (
            _, result, issued_request, evidence, owner_state, owner, entry,
            issued_proof, issued_source_set, reader_revision_digest,
            raw_bytes, pre_receipt, post_receipt, pre_reading, post_reading,
        ) = issued
        if (
            issued_request is not request
            or request_digest != capability.request_digest
            or capability.evidence_digest != evidence.evidence_digest
            or result.capability is not capability
            or result.evidence is not evidence
            or type(owner) is not _PhaseEvidenceOwnerBinding
            or type(entry) is not _PhaseSelectionCatalogEntry
            or not self._is_registered_evidence_entry(entry)
            or capability._source_capability._registry is not self
            or capability._source_capability._catalog_entry is not entry
        ):
            _fail("PHASE_CAPABILITY_BINDING_MISMATCH", "capability")
        try:
            current_state = owner.revalidate(request, evidence, owner_state)
        except PhaseEvidenceError:
            self._revoked_phase_evidence_capabilities[id(capability)] = capability
            raise
        except Exception as exc:
            self._revoked_phase_evidence_capabilities[id(capability)] = capability
            raise PhaseEvidenceError("PHASE_SOURCE_OWNER_REVALIDATION_FAILED", "source_owner") from exc
        try:
            _same_phase_evidence_owner_state(owner_state, current_state, owner=owner, request=request)
            proof = owner.validate_source(
                request, evidence, issued_source_set, raw_bytes,
                pre_receipt, post_receipt, owner_state,
            )
            if type(proof) is not _PhaseEvidenceSourceValidation or proof != issued_proof:
                _fail("PHASE_SOURCE_RECORD_CHANGED", "source_owner.record")
            # Revalidation is local-only: the exact issued request, raw bytes,
            # physical closure and immutable acquisition receipts are reused.
            # The original source owner rechecks current rights/revision state;
            # generic provider and receipt-store callbacks are not called here.
        except PhaseEvidenceError:
            self._revoked_phase_evidence_capabilities[id(capability)] = capability
            raise
        except Exception as exc:
            self._revoked_phase_evidence_capabilities[id(capability)] = capability
            raise PhaseEvidenceError("PHASE_SOURCE_REVALIDATION_NOT_READY", "source_owner") from exc
        return capability

    @_phase_source_revocation_fenced
    def revoke_phase_evidence_capability(
        self,
        capability: QualifiedPhaseEvidenceCapability,
    ) -> None:
        if type(capability) is not QualifiedPhaseEvidenceCapability or capability._registry is not self or capability.registry_identity is not self._identity:
            _fail("PHASE_CAPABILITY_REGISTRY_MISMATCH", "capability")
        issued = self._issued_phase_evidence.get(id(capability))
        if type(issued) is not tuple or len(issued) != 15 or issued[0] is not capability:
            _fail("PHASE_CAPABILITY_NOT_CURRENT", "capability")
        self._revoked_phase_evidence_capabilities[id(capability)] = capability
        owner = issued[5]
        try:
            owner.revoke(capability)
        except Exception:
            # Local denial is already durable for this process. Owner-side
            # revocation may only strengthen the refusal, never restore it.
            return

    def inspect_runtime_phase_capability(
        self,
        phase_id: str,
        *,
        resources: object,
        application: object,
        profile_lease: object,
        execution_policy: object,
        configuration_digest: str,
        resource_binding_digest: str,
    ) -> PhaseRuntimeCapabilityStatus:
        """Inspect static phase-source rights through this exact original owner.

        This method is deliberately local and read-only: it does not consult
        event evidence, a source clock, an adapter, or a provider reader. The
        public/descriptive Registry constructor and the CONTROLLED test
        registry are never allowed to return READY.
        """
        if type(phase_id) is not str or phase_id not in _PHASE_SPEC:
            _fail("PHASE_RUNTIME_PHASE_INVALID", "runtime_status.phase_id")
        _digest(configuration_digest, "runtime_status.configuration_digest")
        _digest(resource_binding_digest, "runtime_status.resource_binding_digest")

        entry = self._evidence_entry
        if self._is_controlled_evidence_registry:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_PROVIDER_NOT_READY", qualification="CONTROLLED",
            )
        if (
            self._identity is not _PRODUCTION_REGISTRY_ID
            or type(_AUDITED_PHASE_SOURCE_CATALOG) is not type(MappingProxyType({}))
            or not _AUDITED_PHASE_SOURCE_CATALOG
            or not self._is_registered_evidence_entry(entry)
        ):
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_PROVIDER_NOT_READY",
            )
        if not self._runtime_request_matches(request.phase_request):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_SOURCE_RUNTIME_BINDING_MISMATCH",
            )

        contract = entry.provider_contract
        owner = entry.evidence_owner
        if type(owner) is not _PhaseEvidenceOwnerBinding:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_STATIC_OWNER_NOT_IMPLEMENTED",
            )
        if (
            phase_id not in contract.phase_ids
            or owner.inspect_runtime_capability is None
        ):
            code = (
                "PHASE_SOURCE_PHASE_NOT_SUPPORTED"
                if phase_id not in contract.phase_ids
                else "PHASE_RUNTIME_STATIC_OWNER_NOT_IMPLEMENTED"
            )
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest, code,
            )

        # Check the exact running application/resource/lease/policy objects
        # before delegating to the owner. Recomputing these local bindings
        # cannot acquire market data or update a trusted clock.
        try:
            from aq_next.data.paper_market_data import ObservedPaperMarketData
            from aq_next.execution.paper_default_policy import PaperDefaultPolicy
            from aq_next.paper_application import PaperApplication
            from aq_next.paper_runtime_resources import PaperRuntimeResources
            from aq_next.persistence.profile_lease import ProfileLease

            if (
                type(resources) is not PaperRuntimeResources
                or type(application) is not PaperApplication
                or type(profile_lease) is not ProfileLease
                or type(execution_policy) is not PaperDefaultPolicy
                or getattr(application, "_runtime_qualification_resources", None) is not resources
                or getattr(application, "_profile_lease", None) is not profile_lease
                or getattr(getattr(application, "_spec", None), "policy", None) is not execution_policy
            ):
                return _runtime_status_not_ready(
                    phase_id, configuration_digest, resource_binding_digest,
                    "PHASE_RUNTIME_RESOURCE_BINDING_NOT_READY",
                )
            resolver = resources.snapshot_resolver
            market_owner = getattr(resolver, "__self__", None)
            if (
                type(market_owner) is not ObservedPaperMarketData
                or getattr(resolver, "__func__", None) is not ObservedPaperMarketData.snapshot
                or getattr(market_owner, "_phase_evidence_registry", None) is not self
            ):
                return _runtime_status_not_ready(
                    phase_id, configuration_digest, resource_binding_digest,
                    "PHASE_RUNTIME_MARKET_OWNER_BINDING_NOT_READY",
                )
            binding_method = getattr(resources, "runtime_qualification_binding", None)
            scope_method = getattr(resources, "phase_selection_resources_scope_digest", None)
            if (
                getattr(binding_method, "__self__", None) is not resources
                or getattr(binding_method, "__func__", None) is not PaperRuntimeResources.runtime_qualification_binding
                or getattr(scope_method, "__self__", None) is not resources
                or getattr(scope_method, "__func__", None) is not PaperRuntimeResources.phase_selection_resources_scope_digest
            ):
                return _runtime_status_not_ready(
                    phase_id, configuration_digest, resource_binding_digest,
                    "PHASE_RUNTIME_RESOURCE_BINDING_NOT_READY",
                )
            current_binding = binding_method()
            recomputed_scope = scope_method(
                application=application, profile_lease=profile_lease,
                execution_policy=execution_policy,
            )
            profile_lease.assert_owner()
            if (
                type(current_binding) is not dict
                or current_binding.get("configuration_digest") != configuration_digest
                or recomputed_scope != resource_binding_digest
            ):
                return _runtime_status_not_ready(
                    phase_id, configuration_digest, resource_binding_digest,
                    "PHASE_RUNTIME_RESOURCE_BINDING_CHANGED",
                )
        except Exception:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_RESOURCE_BINDING_NOT_READY",
            )

        try:
            status = owner.inspect_runtime_capability(
                phase_id,
                resources=resources,
                application=application,
                profile_lease=profile_lease,
                execution_policy=execution_policy,
                configuration_digest=configuration_digest,
                resource_binding_digest=resource_binding_digest,
            )
        except PhaseEvidenceError as exc:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                exc.code,
            )
        except Exception:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_STATIC_OWNER_REJECTED",
            )
        if type(status) is not PhaseRuntimeCapabilityStatus:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_STATIC_STATUS_INVALID",
            )
        if (
            status.phase_id != phase_id
            or status.configuration_digest != configuration_digest
            or status.resource_binding_digest != resource_binding_digest
            or status.provider_contract_id != contract.provider_contract_id
            or status.qualification != "SOURCE"
        ):
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_STATIC_STATUS_BINDING_MISMATCH",
            )
        expected_scopes = _phase_runtime_supported_scopes(phase_id, contract)
        if expected_scopes is None or not set(status.supported_scopes).issubset(expected_scopes):
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_PHASE_SCOPE_NOT_SUPPORTED",
            )
        if status.status == "READY" and not status.supported_scopes:
            return _runtime_status_not_ready(
                phase_id, configuration_digest, resource_binding_digest,
                "PHASE_RUNTIME_PHASE_SCOPE_NOT_SUPPORTED",
            )
        return status

    def issue_phase_order_terminal_evidence(
        self,
        request: PhaseOrderTerminalEvidenceRequest,
        phase_result: PhaseEvidenceResult,
    ) -> PhaseOrderTerminalEvidenceResolution:
        """Issue a source-owned PAF invalidation/finality fact, when admitted.

        The terminal record is tied to a result previously issued by this
        exact registry. The immutable production catalog is empty, so normal
        production calls stop before any reader, adapter, clock, or transport.
        """
        if type(request) is not PhaseOrderTerminalEvidenceRequest:
            _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request")
        request_digest = request.request_digest
        if type(phase_result) is not PhaseEvidenceResult:
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_PHASE_EVIDENCE_NOT_ISSUED",
            )
        issued_phase = self._issued_phase_evidence.get(id(phase_result.capability)) if phase_result.capability is not None else None
        if (
            type(issued_phase) is not tuple
            or len(issued_phase) != 15
            or issued_phase[1] is not phase_result
            or issued_phase[2] is not request.phase_request
            or phase_result.status not in {"PRESENT", "NO_EVENT"}
            or phase_result.evidence is None
            or phase_result.capability is None
            or phase_result.evidence.evidence_digest != request.phase_evidence_digest
        ):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_PHASE_EVIDENCE_NOT_ISSUED",
            )
        contract = next((item for item in self._contracts if item.provider_contract_id == phase_result.capability.provider_contract_id), None)
        entry = self._evidence_entry
        if (
            contract is None
            or type(entry) is not _PhaseSelectionCatalogEntry
            or entry.provider_contract is not contract
            or not self._is_registered_evidence_entry(entry)
        ):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_PROVIDER_NOT_READY",
            )
        owner = entry.evidence_owner
        if (
            type(owner) is not _PhaseEvidenceOwnerBinding
            or owner.preflight_terminal is None
            or owner.validate_terminal_source is None
            or owner.revalidate_terminal is None
            or not callable(contract.read_phase_terminal_evidence)
        ):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_SOURCE_OWNER_NOT_IMPLEMENTED",
            )
        if owner._controlled != self._is_controlled_evidence_registry:
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_REGISTRY_MISMATCH",
            )
        try:
            owner_state = owner.preflight_terminal(request)
        except PhaseEvidenceError as exc:
            return PhaseOrderTerminalEvidenceResolution("NOT_READY", request_digest, None, None, exc.code)
        except Exception:
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_PREFLIGHT_FAILED",
            )
        if not _phase_terminal_state_matches_owner(owner_state, owner=owner, request=request):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_PREFLIGHT_NOT_READY",
            )
        if not self._runtime_owner_state_matches(request.phase_request, owner_state):
            return PhaseOrderTerminalEvidenceResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH",
            )
        try:
            pre_reading = _phase_owner_clock_reading(owner, issued=owner_state)
            close_endpoint = datetime.fromisoformat(
                f"{request.phase_request.target_date}T15:00:00+08:00"
            ).astimezone(_UTC)
            session_endpoint = datetime.fromisoformat(
                f"{request.phase_request.target_date}T15:30:00+08:00"
            ).astimezone(_UTC)
            if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
                if pre_reading.upper.astimezone(_UTC) <= close_endpoint:
                    return PhaseOrderTerminalEvidenceResolution(
                        "NOT_READY", request_digest, None, None,
                        "PHASE_TERMINAL_STATUS_NOT_YET_AVAILABLE",
                    )
                if pre_reading.lower.astimezone(_UTC) <= close_endpoint < pre_reading.upper.astimezone(_UTC):
                    return PhaseOrderTerminalEvidenceResolution(
                        "UNKNOWN", request_digest, None, None,
                        "PHASE_TERMINAL_STATUS_CLOCK_BOUNDARY_UNKNOWN",
                    )
            else:
                low, high = pre_reading.lower.astimezone(_UTC), pre_reading.upper.astimezone(_UTC)
                if low <= session_endpoint <= high or low <= session_endpoint:
                    status = "UNKNOWN" if low <= session_endpoint <= high else "NOT_READY"
                    code = "PHASE_TERMINAL_ENDPOINT_UNKNOWN" if status == "UNKNOWN" else "PHASE_TERMINAL_SESSION_NOT_ENDED"
                    return PhaseOrderTerminalEvidenceResolution(status, request_digest, None, None, code)
            if owner.acquisition_authority.verify_trusted_clock(request.phase_request.requested_at) is not True:
                _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "terminal_request.phase_request.requested_at")
            if type(contract.adapter) is not contract.adapter_type:
                _fail("PHASE_ADAPTER_TYPE_INVALID", "provider_contract.adapter")
            if not all(callable(getattr(contract.adapter, name, None)) for name in (
                "phase_source_contract", "assert_phase_source_rights",
            )):
                _fail("PHASE_ADAPTER_PROTOCOL_NOT_READY", "provider_contract.adapter")
            if not _phase_source_contract_matches(contract.adapter.phase_source_contract(), contract):
                _fail("PHASE_SOURCE_CONTRACT_MISMATCH", "provider_contract.adapter")
            self.revalidate_capability(phase_result.capability, request.phase_request)
            pre_receipt = _phase_terminal_acquisition_receipt(owner, request, pre_reading, suffix="pre")
            try:
                contract.adapter.assert_phase_source_rights(request.phase_request, pre_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_NOT_READY", "provider_contract.adapter") from exc
            try:
                raw_value = contract.read_phase_terminal_evidence(request)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_TERMINAL_QUERY_NOT_READY", "source_owner.reader") from exc
            if raw_value is None:
                return PhaseOrderTerminalEvidenceResolution(
                    "UNKNOWN", request_digest, None, None,
                    "PHASE_TERMINAL_SOURCE_UNKNOWN",
                )
            post_reading = _phase_owner_clock_reading(owner, issued=owner_state, previous=pre_reading)
            post_receipt = _phase_terminal_acquisition_receipt(owner, request, post_reading, suffix="post")
            try:
                contract.adapter.assert_phase_source_rights(request.phase_request, post_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_REVOKED_AFTER_QUERY", "provider_contract.adapter") from exc
            evidence = _validate_phase_order_terminal_evidence(
                raw_value,
                request=request,
                provider_contract=contract,
                pre_receipt=pre_receipt,
                post_receipt=post_receipt,
                trusted_cutoff=pre_reading.lower.astimezone(_UTC),
            )
            value = evidence.as_dict()
            raw_ref = value["source_evidence_refs"]["raw_artifact_ref"]
            try:
                source_set = contract.read_evidence(request.phase_request)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_OBSERVATION_SET_NOT_READY", "source_reader") from exc
            normalized_set, reader_revision_digest = _phase_physical_source_set(
                source_set, request.phase_request, raw_ref,
            )
            try:
                raw_bytes = contract.read_artifact(raw_ref, value["raw_payload_sha256"])
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact") from exc
            if type(raw_bytes) is not bytes or len(raw_bytes) > MAX_PHASE_JSON_BYTES:
                _fail("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact")
            raw_digest = hashlib.sha256(raw_bytes).hexdigest()
            if raw_digest != value["raw_payload_sha256"]:
                _fail("PHASE_RAW_ARTIFACT_DIGEST_MISMATCH", "source_reader.artifact")
            try:
                source_proof = owner.validate_terminal_source(
                    request, evidence, normalized_set, raw_bytes,
                    pre_receipt, post_receipt, owner_state,
                )
            except PhaseEvidenceError:
                raise
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_TERMINAL_SOURCE_RECORD_NOT_READY", "source_owner.record") from exc
            if not _phase_source_validation_matches(
                source_proof, evidence=evidence, owner_state=owner_state,
                revision_digest=reader_revision_digest,
            ):
                _fail("PHASE_TERMINAL_SOURCE_RECORD_NOT_CLOSED", "source_owner.record")
            current_state = owner.revalidate_terminal(request, evidence, owner_state)
            _same_phase_terminal_owner_state(
                owner_state, current_state, owner=owner, request=request,
            )
            source_capability = RegisteredPhaseSourceCapability(
                provider_id=contract.provider_id,
                provider_contract_id=contract.provider_contract_id,
                registry=self,
                registry_identity=self._identity,
                catalog_entry=entry,
                _token=_CAPABILITY_TOKEN,
            )
            capability = QualifiedPhaseOrderTerminalEvidenceCapability(
                provider_contract_id=contract.provider_contract_id,
                request_digest=request_digest,
                evidence_digest=evidence.evidence_digest,
                registry=self,
                registry_identity=self._identity,
                source_capability=source_capability,
                _token=_PHASE_TERMINAL_CAPABILITY_TOKEN,
            )
            resolution = PhaseOrderTerminalEvidenceResolution(
                "QUALIFIED", request_digest, evidence, capability,
                "SOURCE_QUALIFIED",
            )
            self._issued_phase_terminal_evidence[id(capability)] = (
                capability, resolution, request, phase_result, evidence,
                owner_state, owner, entry, source_proof, normalized_set,
                reader_revision_digest, raw_bytes, pre_receipt, post_receipt,
            )
            return resolution
        except PhaseEvidenceError as exc:
            status = "UNKNOWN" if "UNKNOWN" in exc.code else "NOT_READY"
            return PhaseOrderTerminalEvidenceResolution(status, request_digest, None, None, exc.code)
        except Exception:
            return PhaseOrderTerminalEvidenceResolution(
                "ERROR", request_digest, None, None,
                "PHASE_TERMINAL_ISSUER_ERROR",
            )

    @_phase_source_revocation_fenced
    def revalidate_phase_order_terminal_evidence(
        self,
        capability: QualifiedPhaseOrderTerminalEvidenceCapability,
        exact_request: PhaseOrderTerminalEvidenceRequest,
        phase_result: PhaseEvidenceResult,
    ) -> QualifiedPhaseOrderTerminalEvidenceCapability:
        if type(exact_request) is not PhaseOrderTerminalEvidenceRequest:
            _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request")
        if type(capability) is not QualifiedPhaseOrderTerminalEvidenceCapability:
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_QUALIFIED", "terminal_capability")
        if capability._registry is not self or capability.registry_identity is not self._identity:
            _fail("PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH", "terminal_capability")
        issued = self._issued_phase_terminal_evidence.get(id(capability))
        if (
            type(issued) is not tuple or len(issued) != 14 or issued[0] is not capability
            or id(capability) in self._revoked_phase_terminal_capabilities
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_CURRENT", "terminal_capability")
        (
            _, resolution, issued_request, issued_phase_result, evidence,
            owner_state, owner, entry, source_proof, issued_source_set,
            reader_revision_digest, raw_bytes, pre_receipt, post_receipt,
        ) = issued
        if (
            exact_request is not issued_request
            or exact_request.request_digest != capability.request_digest
            or phase_result is not issued_phase_result
            or resolution.capability is not capability
            or resolution.evidence is not evidence
            or evidence.evidence_digest != capability.evidence_digest
            or not self._is_registered_evidence_entry(entry)
            or type(owner) is not _PhaseEvidenceOwnerBinding
            or owner.validate_terminal_source is None
            or owner.revalidate_terminal is None
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_BINDING_MISMATCH", "terminal_capability")
        try:
            self.revalidate_capability(phase_result.capability, exact_request.phase_request)
            current_state = owner.revalidate_terminal(
                exact_request, evidence, owner_state,
            )
            _same_phase_terminal_owner_state(
                owner_state, current_state, owner=owner, request=exact_request,
            )
            proof = owner.validate_terminal_source(
                exact_request, evidence, issued_source_set, raw_bytes,
                pre_receipt, post_receipt, owner_state,
            )
            if type(proof) is not _PhaseEvidenceSourceValidation or proof != source_proof:
                _fail("PHASE_TERMINAL_SOURCE_RECORD_CHANGED", "source_owner.record")
            # Local-only revalidation deliberately reuses the exact raw bytes,
            # observation closure and acquisition receipts captured at issue.
            # Owner callbacks recheck rights/revisions locally; provider,
            # receipt-store, clock and transport callbacks are not invoked.
        except PhaseEvidenceError:
            self._revoked_phase_terminal_capabilities[id(capability)] = capability
            raise
        except Exception as exc:
            self._revoked_phase_terminal_capabilities[id(capability)] = capability
            raise PhaseEvidenceError("PHASE_TERMINAL_REVALIDATION_NOT_READY", "terminal_owner") from exc
        return capability

    @_phase_source_revocation_fenced
    def revoke_phase_order_terminal_evidence(
        self,
        capability: QualifiedPhaseOrderTerminalEvidenceCapability,
    ) -> None:
        if (
            type(capability) is not QualifiedPhaseOrderTerminalEvidenceCapability
            or capability._registry is not self
            or capability.registry_identity is not self._identity
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH", "terminal_capability")
        issued = self._issued_phase_terminal_evidence.get(id(capability))
        if type(issued) is not tuple or len(issued) != 14 or issued[0] is not capability:
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_CURRENT", "terminal_capability")
        self._revoked_phase_terminal_capabilities[id(capability)] = capability

    def issue_phase_order_terminal_evidence_v2(
        self,
        request: PhaseOrderTerminalEvidenceRequestV2,
    ) -> PhaseOrderTerminalEvidenceResolutionV2:
        """Issue a cold-start terminal proof from the exact original source owner.

        This path is intentionally independent of `/1` event capabilities:
        the new request is reconstructed by Ledger from the accepted order and
        current fill state. The immutable production catalog is empty, so a
        normal unqualified request returns before touching Clock or readers.
        """
        if type(request) is not PhaseOrderTerminalEvidenceRequestV2:
            _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request_v2")
        request_digest = request.request_digest
        entry = self._evidence_entry
        if (
            type(entry) is not _PhaseSelectionCatalogEntry
            or not self._is_registered_evidence_entry(entry)
        ):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None, "PHASE_PROVIDER_NOT_READY",
            )
        if not self._runtime_request_matches(request):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_SOURCE_RUNTIME_BINDING_MISMATCH",
            )
        contract = entry.provider_contract
        if (
            not any(item is contract for item in self._contracts)
            or request.exchange not in contract.exchanges
            or request.phase_id not in contract.phase_ids
        ):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None, "PHASE_PROVIDER_NOT_READY",
            )
        owner = entry.evidence_owner
        if (
            type(owner) is not _PhaseEvidenceOwnerBinding
            or owner.preflight_terminal_v2 is None
            or owner.validate_terminal_source_v2 is None
            or owner.revalidate_terminal_v2 is None
            or not callable(contract.read_phase_terminal_evidence_v2)
        ):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_SOURCE_OWNER_NOT_IMPLEMENTED",
            )
        if owner._controlled != self._is_controlled_evidence_registry:
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_REGISTRY_MISMATCH",
            )
        try:
            owner_state = owner.preflight_terminal_v2(request)
        except PhaseEvidenceError as exc:
            return PhaseOrderTerminalEvidenceResolutionV2("NOT_READY", request_digest, None, None, exc.code)
        except Exception:
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_PREFLIGHT_FAILED",
            )
        if not _phase_terminal_state_matches_owner(owner_state, owner=owner, request=request):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_TERMINAL_OWNER_PREFLIGHT_NOT_READY",
            )
        if not self._runtime_owner_state_matches(request, owner_state):
            return PhaseOrderTerminalEvidenceResolutionV2(
                "NOT_READY", request_digest, None, None,
                "PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH",
            )
        try:
            pre_reading = _phase_owner_clock_reading(owner, issued=owner_state)
            boundary = "15:00:00" if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" else "15:30:00"
            endpoint = datetime.fromisoformat(f"{request.target_date}T{boundary}+08:00").astimezone(_UTC)
            low, high = pre_reading.lower.astimezone(_UTC), pre_reading.upper.astimezone(_UTC)
            if low <= endpoint <= high:
                return PhaseOrderTerminalEvidenceResolutionV2(
                    "UNKNOWN", request_digest, None, None,
                    "PHASE_TERMINAL_ENDPOINT_UNKNOWN",
                )
            if high < endpoint:
                return PhaseOrderTerminalEvidenceResolutionV2(
                    "NOT_READY", request_digest, None, None,
                    "PHASE_TERMINAL_ENDPOINT_NOT_REACHED",
                )
            if type(contract.adapter) is not contract.adapter_type:
                _fail("PHASE_ADAPTER_TYPE_INVALID", "provider_contract.adapter")
            if not all(callable(getattr(contract.adapter, name, None)) for name in (
                "phase_source_contract", "assert_phase_source_rights",
            )):
                _fail("PHASE_ADAPTER_PROTOCOL_NOT_READY", "provider_contract.adapter")
            if not _phase_source_contract_matches(contract.adapter.phase_source_contract(), contract):
                _fail("PHASE_SOURCE_CONTRACT_MISMATCH", "provider_contract.adapter")
            if owner.acquisition_authority.verify_trusted_clock(pre_reading) is not True:
                _fail("PHASE_TRUSTED_CLOCK_REQUIRED", "terminal_request_v2.clock")
            pre_receipt = _phase_terminal_acquisition_receipt(owner, request, pre_reading, suffix="pre")
            try:
                contract.adapter.assert_phase_source_rights(request, pre_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_NOT_READY", "provider_contract.adapter") from exc
            try:
                raw_value = contract.read_phase_terminal_evidence_v2(request)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_TERMINAL_QUERY_NOT_READY", "source_owner.reader_v2") from exc
            if raw_value is None:
                return PhaseOrderTerminalEvidenceResolutionV2(
                    "UNKNOWN", request_digest, None, None, "PHASE_TERMINAL_SOURCE_UNKNOWN",
                )
            post_reading = _phase_owner_clock_reading(owner, issued=owner_state, previous=pre_reading)
            post_receipt = _phase_terminal_acquisition_receipt(owner, request, post_reading, suffix="post")
            try:
                contract.adapter.assert_phase_source_rights(request, post_reading)
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RIGHTS_REVOKED_AFTER_QUERY", "provider_contract.adapter") from exc
            evidence = _validate_phase_order_terminal_evidence_v2(
                raw_value,
                request=request,
                provider_contract=contract,
                pre_receipt=pre_receipt,
                post_receipt=post_receipt,
                trusted_cutoff=pre_reading.lower.astimezone(_UTC),
            )
            evidence_payload = evidence.as_dict()
            raw_ref = evidence_payload["source_evidence_refs"]["raw_artifact_ref"]
            try:
                raw_bytes = contract.read_artifact(raw_ref, evidence_payload["raw_payload_sha256"])
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact") from exc
            if type(raw_bytes) is not bytes or len(raw_bytes) > MAX_PHASE_JSON_BYTES:
                _fail("PHASE_RAW_ARTIFACT_NOT_READY", "source_reader.artifact")
            raw_digest = hashlib.sha256(raw_bytes).hexdigest()
            if raw_digest != evidence_payload["raw_payload_sha256"]:
                _fail("PHASE_RAW_ARTIFACT_DIGEST_MISMATCH", "source_reader.artifact")
            try:
                source_proof = owner.validate_terminal_source_v2(
                    request, evidence, raw_bytes, pre_receipt, post_receipt, owner_state,
                )
            except PhaseEvidenceError:
                raise
            except Exception as exc:
                raise PhaseEvidenceError("PHASE_TERMINAL_SOURCE_RECORD_NOT_READY", "source_owner.record_v2") from exc
            if (
                type(source_proof) is not _PhaseEvidenceSourceValidation
                or source_proof.request_digest != request_digest
                or source_proof.evidence_digest != evidence.evidence_digest
                or source_proof.raw_payload_sha256 != evidence_payload["raw_payload_sha256"]
                or source_proof.source_use_rights_digest != owner_state.source_use_rights_digest
                or source_proof.source_context_digest != owner_state.source_context_digest
                or source_proof.source_generation != owner_state.source_generation
                or source_proof.rights_generation != owner_state.rights_generation
                or source_proof.revocation_generation != owner_state.revocation_generation
            ):
                _fail("PHASE_TERMINAL_SOURCE_RECORD_NOT_CLOSED", "source_owner.record_v2")
            current_state = owner.revalidate_terminal_v2(
                request, evidence, raw_bytes, pre_receipt, post_receipt, owner_state,
            )
            _same_phase_terminal_owner_state(owner_state, current_state, owner=owner, request=request)
            source_capability = RegisteredPhaseSourceCapability(
                provider_id=contract.provider_id,
                provider_contract_id=contract.provider_contract_id,
                registry=self,
                registry_identity=self._identity,
                catalog_entry=entry,
                _token=_CAPABILITY_TOKEN,
            )
            capability = QualifiedPhaseOrderTerminalEvidenceCapabilityV2(
                provider_contract_id=contract.provider_contract_id,
                request=request,
                evidence_digest=evidence.evidence_digest,
                registry=self,
                registry_identity=self._identity,
                source_capability=source_capability,
                _token=_PHASE_TERMINAL_V2_CAPABILITY_TOKEN,
            )
            resolution = PhaseOrderTerminalEvidenceResolutionV2(
                "QUALIFIED", request_digest, evidence, capability, "SOURCE_QUALIFIED",
            )
            self._issued_phase_terminal_evidence_v2[id(capability)] = (
                capability, resolution, request, evidence, owner_state, owner,
                entry, source_proof, raw_bytes, pre_receipt, post_receipt,
                pre_reading, post_reading,
            )
            return resolution
        except PhaseEvidenceError as exc:
            status = "UNKNOWN" if "UNKNOWN" in exc.code else "NOT_READY"
            return PhaseOrderTerminalEvidenceResolutionV2(status, request_digest, None, None, exc.code)
        except Exception:
            return PhaseOrderTerminalEvidenceResolutionV2(
                "ERROR", request_digest, None, None, "PHASE_TERMINAL_ISSUER_ERROR",
            )

    @_phase_source_revocation_fenced
    def revalidate_phase_order_terminal_evidence_v2(
        self,
        capability: QualifiedPhaseOrderTerminalEvidenceCapabilityV2,
        exact_request: PhaseOrderTerminalEvidenceRequestV2,
    ) -> QualifiedPhaseOrderTerminalEvidenceCapabilityV2:
        if type(capability) is not QualifiedPhaseOrderTerminalEvidenceCapabilityV2:
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_QUALIFIED", "terminal_capability_v2")
        if type(exact_request) is not PhaseOrderTerminalEvidenceRequestV2:
            _fail("PHASE_TERMINAL_REQUEST_TYPE_INVALID", "terminal_request_v2")
        if capability._registry is not self or capability.registry_identity is not self._identity:
            _fail("PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH", "terminal_capability_v2")
        issued = self._issued_phase_terminal_evidence_v2.get(id(capability))
        if (
            type(issued) is not tuple or len(issued) != 13 or issued[0] is not capability
            or id(capability) in self._revoked_phase_terminal_v2_capabilities
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_CURRENT", "terminal_capability_v2")
        (
            _, resolution, issued_request, evidence, owner_state, owner, entry,
            source_proof, raw_bytes, pre_receipt, post_receipt, _pre_reading,
            _post_reading,
        ) = issued
        if (
            exact_request is not issued_request
            or exact_request is not capability._request
            or exact_request.request_digest != capability.request_digest
            or resolution.capability is not capability
            or resolution.evidence is not evidence
            or evidence.evidence_digest != capability.evidence_digest
            or not self._is_registered_evidence_entry(entry)
            or type(owner) is not _PhaseEvidenceOwnerBinding
            or owner.validate_terminal_source_v2 is None
            or owner.revalidate_terminal_v2 is None
            or capability._source_capability._registry is not self
            or capability._source_capability.registry_identity is not self._identity
            or capability._source_capability._catalog_entry is not entry
            or capability.provider_contract_id != entry.provider_contract.provider_contract_id
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_BINDING_MISMATCH", "terminal_capability_v2")
        try:
            current_state = owner.revalidate_terminal_v2(
                exact_request, evidence, raw_bytes, pre_receipt, post_receipt, owner_state,
            )
            _same_phase_terminal_owner_state(owner_state, current_state, owner=owner, request=exact_request)
            proof = owner.validate_terminal_source_v2(
                exact_request, evidence, raw_bytes, pre_receipt, post_receipt, owner_state,
            )
            if type(proof) is not _PhaseEvidenceSourceValidation or proof != source_proof:
                _fail("PHASE_TERMINAL_SOURCE_RECORD_CHANGED", "source_owner.record_v2")
        except PhaseEvidenceError:
            self._revoked_phase_terminal_v2_capabilities[id(capability)] = capability
            raise
        except Exception as exc:
            self._revoked_phase_terminal_v2_capabilities[id(capability)] = capability
            raise PhaseEvidenceError("PHASE_TERMINAL_REVALIDATION_NOT_READY", "terminal_owner_v2") from exc
        return capability

    @_phase_source_revocation_fenced
    def revoke_phase_order_terminal_evidence_v2(
        self,
        capability: QualifiedPhaseOrderTerminalEvidenceCapabilityV2,
    ) -> None:
        if (
            type(capability) is not QualifiedPhaseOrderTerminalEvidenceCapabilityV2
            or capability._registry is not self
            or capability.registry_identity is not self._identity
        ):
            _fail("PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH", "terminal_capability_v2")
        issued = self._issued_phase_terminal_evidence_v2.get(id(capability))
        if type(issued) is not tuple or len(issued) != 13 or issued[0] is not capability:
            _fail("PHASE_TERMINAL_CAPABILITY_NOT_CURRENT", "terminal_capability_v2")
        self._revoked_phase_terminal_v2_capabilities[id(capability)] = capability

    def archive_phase_counter_chain_pair(
        self, request: PhaseEvidenceRequest,
    ) -> object:
        """Persist the exact pair through the archive bound by the audited factory.

        This is a storage handoff only; it issues no evidence or qualification.
        The audited owner admission remains the only source/rights authority.
        With the current EMPTY catalog this exits before clock, reader, archive
        path, or SQLite I/O.
        """
        if type(request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        entry = self._evidence_entry
        if (
            self._identity is not _PRODUCTION_REGISTRY_ID
            or type(entry) is not _PhaseSelectionCatalogEntry
            or self._is_registered_evidence_entry(entry) is not True
            or entry.evidence_owner is None
            or entry.evidence_owner._controlled
        ):
            from aq_next.data.paper_phase_source_archive import PhaseSourceArchiveNotReady
            raise PhaseSourceArchiveNotReady("PHASE_PROVIDER_NOT_READY")
        from aq_next.data.paper_phase_source_archive import PhaseSourceArchive, PhaseSourceArchiveNotReady
        archive = entry.provider_contract.counter_chain_snapshot_source
        if (
            type(archive) is not PhaseSourceArchive
            or archive._registry is not self
            or archive._catalog_entry is not entry
            or archive._owner_binding is not entry.evidence_owner
            or entry.evidence_owner.counter_chain_snapshot_source is not archive
            or self._is_registered_evidence_entry(entry) is not True
        ):
            raise PhaseSourceArchiveNotReady("PHASE_SOURCE_ARCHIVE_BINDING_MISMATCH")
        return archive.append_admitted_pair(request)

    def issue_phase_counter_chain(
        self,
        provider_contract_id: str,
        request: PhaseEvidenceRequest,
    ) -> PhaseCounterChainResolution:
        """Issue a chain only through this registry's exact source owner."""
        _identifier(provider_contract_id, "provider_contract_id")
        if type(request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        request_digest = _request_digest(request)
        if (
            request.phase_id != "FIXED_PRICE_MATCH"
            or request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        ):
            _fail("PHASE_COUNTER_CHAIN_SCOPE_INVALID", "request")

        def denied(status: str, code: str) -> PhaseCounterChainResolution:
            return PhaseCounterChainResolution(status, request_digest, None, None, code)

        entry = self._evidence_entry
        if (
            not self._is_registered_evidence_entry(entry)
            or entry.provider_contract.provider_contract_id != provider_contract_id
            or entry.evidence_owner.counter_chain_snapshot_source is None
        ):
            # This gate precedes preflight and every source, clock, artifact,
            # adapter, or network callback. The immutable production catalog
            # remains EMPTY; only an exact isolated CONTROLLED fixture can
            # exercise a positive chain here.
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED")
        if not self._runtime_request_matches(request):
            return denied("NOT_READY", "PHASE_SOURCE_RUNTIME_BINDING_MISMATCH")

        contract = entry.provider_contract
        owner = entry.evidence_owner
        try:
            owner_state = owner.preflight(request)
        except Exception:
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_NOT_READY")
        if not _phase_evidence_state_matches_owner(owner_state, owner=owner, request=request):
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_NOT_READY")
        if not self._runtime_owner_state_matches(request, owner_state):
            return denied("NOT_READY", "PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH")
        if not callable(owner.revalidate_counter_chain):
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_REVALIDATION_NOT_IMPLEMENTED")
        try:
            _phase_owner_clock_reading(owner, issued=owner_state)
        except Exception:
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED")

        try:
            # Import lazily to avoid the owner interface's intentional type
            # import back to this module. The catalog/owner preflight above
            # runs before the source object's reader is inspected or called.
            from aq_next.data.paper_phase_counter_chain_owner import (
                read_atomic_phase_counter_chain_snapshot,
            )

            snapshot_result = read_atomic_phase_counter_chain_snapshot(
                owner.counter_chain_snapshot_source, request,
            )
            owner_read = snapshot_result.as_owner_read(request)
        except Exception:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR")
        if type(owner_read) is not PhaseCounterChainOwnerRead:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        if owner_read.request_digest != request_digest:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        if owner_read.status != "PRESENT":
            status_code = {
                "NOT_READY": ("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_NOT_READY"),
                "UNKNOWN": ("UNKNOWN", "PHASE_COUNTER_CHAIN_OWNER_READ_UNKNOWN"),
                "PARTIAL": ("PARTIAL", "PHASE_COUNTER_CHAIN_OWNER_READ_PARTIAL"),
                "ERROR": ("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR"),
            }.get(owner_read.status)
            return denied(*(status_code or ("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")))
        if snapshot_result.snapshot is None:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        snapshot = snapshot_result.snapshot
        snapshot_receipt_digest = snapshot.read_receipt_digest

        try:
            link = validate_phase_counter_chain_owner_read(
                owner_read, request=request, provider_contract=contract,
            )
        except PhaseEvidenceError:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        try:
            current_acquired_at = _instant(
                owner_read.current_evidence.as_dict()["acquired_at"],
                "counter_chain.current_acquired_at",
            )
            owner_valid_from = _instant(owner_state.valid_from, "counter_chain.owner_valid_from")
            owner_valid_until = _instant(owner_state.valid_until, "counter_chain.owner_valid_until")
        except PhaseEvidenceError:
            return denied("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID")
        if not (
            owner_valid_from <= current_acquired_at < owner_valid_until
        ):
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED")
        if (
            owner_read.source_generation != owner_state.source_generation
            or owner_read.rights_generation != owner_state.rights_generation
            or owner_read.revocation_generation != owner_state.revocation_generation
        ):
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED")

        try:
            if snapshot.archive_digest is not None:
                if not callable(owner.revalidate_counter_chain_snapshot):
                    return denied("NOT_READY", "PHASE_COUNTER_CHAIN_ARCHIVE_REVALIDATION_NOT_IMPLEMENTED")
                current_state = owner.revalidate_counter_chain_snapshot(
                    request, owner_read, snapshot, owner_state,
                )
            else:
                current_state = owner.revalidate_counter_chain(
                    request, owner_read, owner_state,
                )
            _same_phase_evidence_owner_state(
                owner_state, current_state, owner=owner, request=request,
            )
            if (
                current_state.valid_from != owner_state.valid_from
                or current_state.valid_until != owner_state.valid_until
            ):
                _fail("PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner.validity")
        except Exception:
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED")

        evidence_class = "CONTROLLED" if self._is_controlled_evidence_registry else "SOURCE"
        try:
            source_capability = RegisteredPhaseSourceCapability(
                provider_id=contract.provider_id,
                provider_contract_id=contract.provider_contract_id,
                registry=self,
                registry_identity=self._identity,
                catalog_entry=entry,
                _token=_CAPABILITY_TOKEN,
            )
            counter_chain_digest = _registry_phase_counter_chain_digest(
                owner_read, link,
                provider_contract_id=contract.provider_contract_id,
                evidence_class=evidence_class,
                owner_state=owner_state,
                snapshot_receipt_digest=snapshot_receipt_digest,
                archive_schema_id=snapshot.archive_schema_id,
                archive_sequence=snapshot.archive_sequence,
                archive_digest=snapshot.archive_digest,
                archive_pair_digest=snapshot.archive_pair_digest,
            )
            capability = QualifiedPhaseCounterChainCapability(
                provider_contract_id=contract.provider_contract_id,
                request_digest=request_digest,
                evidence_digest=owner_read.current_evidence.evidence_digest,
                previous_request_digest=link.previous_request_digest,
                baseline_digest=link.baseline_digest,
                counter_chain_digest=counter_chain_digest,
                atomic_snapshot_receipt_digest=snapshot_receipt_digest,
                source_archive_schema_id=snapshot.archive_schema_id,
                source_archive_sequence=snapshot.archive_sequence,
                source_archive_digest=snapshot.archive_digest,
                source_archive_pair_digest=snapshot.archive_pair_digest,
                rights_receipt_digest=owner_read.rights_receipt_digest,
                coverage_digest=owner_read.coverage_digest,
                generation_scope=owner_read.generation_scope,
                source_generation=owner_read.source_generation,
                rights_generation=owner_read.rights_generation,
                revocation_generation=owner_read.revocation_generation,
                registry_identity=self._identity,
                source_capability=source_capability,
                _token=_COUNTER_CHAIN_CAPABILITY_TOKEN,
            )
        except PhaseEvidenceError:
            return denied("NOT_READY", "PHASE_COUNTER_CHAIN_OWNER_NOT_READY")

        issued = (
            capability, contract, request, owner, owner_state,
            source_capability, owner_read, snapshot_receipt_digest,
            link, evidence_class, snapshot,
        )
        with self._counter_chain_commit_lock:
            self._issued_phase_counter_chains[id(capability)] = issued
        return PhaseCounterChainResolution(
            "QUALIFIED", request_digest, counter_chain_digest, capability,
            "CONTROLLED_QUALIFIED" if evidence_class == "CONTROLLED" else "SOURCE_QUALIFIED",
        )

    def prepare_phase_order_selection_context(
        self,
        request: PhaseOrderSelectionPreparationRequest,
    ) -> PhaseOrderSelectionPreparedContext:
        """Prepare one non-trading context from this registry's exact owner."""
        if type(request) is not PhaseOrderSelectionPreparationRequest:
            _fail("PHASE_SELECTION_PREPARATION_REQUEST_TYPE_INVALID", "selection_preparation_request")
        prep_digest = request.request_digest
        entry = self._selection_entry
        if not self._is_registered_selection_entry(entry):
            raise PhaseEvidenceError("PHASE_SUBMISSION_SOURCE_NOT_READY", "registry.catalog")
        if not self._runtime_request_matches(request):
            raise PhaseEvidenceError("PHASE_SOURCE_RUNTIME_BINDING_MISMATCH", "registry.account")
        prior = self._prepared_by_request_digest.get(prep_digest)
        if prior is not None:
            if id(prior) in self._revoked_prepared_contexts:
                _fail("PHASE_SELECTION_PREPARED_CONTEXT_REVOKED", "prepared_context")
            if id(prior) in self._consumed_prepared_contexts:
                _fail("PHASE_SELECTION_PREPARED_CONTEXT_ALREADY_USED", "prepared_context")
            return prior

        owner = entry.owner
        contract = entry.provider_contract
        try:
            owner_state = owner.preflight(request)
        except PhaseEvidenceError:
            raise
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_SELECTION_SOURCE_OWNER_PREFLIGHT_FAILED", "selection_owner") from exc
        if type(owner_state) is not _PhaseSelectionOwnerState:
            _fail("PHASE_SELECTION_SOURCE_OWNER_PREFLIGHT_NOT_READY", "selection_owner")
        if owner_state.owner_identity is not owner.owner_identity:
            _fail("PHASE_SELECTION_SOURCE_OWNER_BINDING_MISMATCH", "selection_owner")
        _validate_selection_owner_state(owner_state, owner=owner, request=request)
        if not self._runtime_owner_state_matches(request, owner_state):
            raise PhaseEvidenceError("PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH", "registry.configuration")
        reader = contract.read_phase_selection_context
        if not callable(reader):
            _fail("PHASE_SELECTION_OWNER_NOT_IMPLEMENTED", "selection_owner.reader")
        try:
            raw_context = reader(request)
        except PhaseEvidenceError:
            raise
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_SELECTION_CONTEXT_READ_FAILED", "selection_owner.reader") from exc
        if type(raw_context) is not PhaseOrderSelectionContext:
            _fail("PHASE_SELECTION_CONTEXT_TYPE_INVALID", "selection_context")
        state_with_context = _selection_owner_state_with_context(owner_state, raw_context)
        _validate_selection_context(
            raw_context,
            request=request,
            owner_state=state_with_context,
            owner=owner,
            contract=contract,
        )
        source_capability = RegisteredPhaseSourceCapability(
            provider_id=contract.provider_id,
            provider_contract_id=contract.provider_contract_id,
            registry=self,
            registry_identity=self._identity,
            catalog_entry=entry,
            _token=_CAPABILITY_TOKEN,
        )
        prepared_context = PhaseOrderSelectionPreparedContext(
            context=raw_context,
            preparation_request=request,
            resources_scope_digest=request.resources_scope_digest,
            provider_contract_id=contract.provider_contract_id,
            registry_generation=self._registry_generation,
            source_generation=state_with_context.source_generation,
            provider_generation=state_with_context.provider_generation,
            owner_generation=state_with_context.owner_generation,
            rights_generation=state_with_context.rights_generation,
            revocation_generation=state_with_context.revocation_generation,
            calibration_generation=state_with_context.calibration_generation,
            clock_binding_digest=state_with_context.clock_binding_digest,
            owner_state=state_with_context,
            valid_from=state_with_context.valid_from,
            valid_until=state_with_context.valid_until,
            registry=self,
            source_capability=source_capability,
            handle=object(),
            _token=_PHASE_ORDER_SELECTION_PREPARED_CONTEXT_TOKEN,
        )
        self._issued_prepared_contexts[id(prepared_context)] = (
            prepared_context,
            request,
            raw_context,
            state_with_context,
            self._registry_generation,
            source_capability,
            owner,
            entry,
        )
        self._prepared_by_request_digest[prep_digest] = prepared_context
        return prepared_context

    def issue_phase_order_selection(
        self,
        request: PhaseOrderSelectionRequest,
        *,
        prepared_context: PhaseOrderSelectionPreparedContext | None = None,
    ) -> PhaseOrderSelectionResolution:
        """Bind one prepared context to exact terms and the same source owner."""
        if type(request) is not PhaseOrderSelectionRequest:
            _fail("PHASE_SELECTION_REQUEST_TYPE_INVALID", "selection_request")
        request_dict = _phase_order_selection_request_dict(request)
        request_digest = _sha(_canonical(request_dict, "selection_request"))

        if prepared_context is None:
            return PhaseOrderSelectionResolution(
                "NOT_READY", request_digest, None, None,
                "PHASE_SELECTION_PREPARATION_REQUIRED",
            )
        if type(prepared_context) is not PhaseOrderSelectionPreparedContext:
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_NOT_ISSUED", "prepared_context")
        prepared = self._issued_prepared_contexts.get(id(prepared_context))
        if (
            prepared is None
            or prepared[0] is not prepared_context
            or id(prepared_context) in self._revoked_prepared_contexts
            or id(prepared_context) in self._consumed_prepared_contexts
        ):
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_NOT_ISSUED", "prepared_context")
        try:
            same_registry = prepared_context._registry is self
        except AttributeError:
            same_registry = False
        if not same_registry:
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_NOT_CURRENT", "prepared_context")
        (
            _, prep_request, prep_context, owner_state, registry_generation,
            source_capability, owner, entry,
        ) = prepared
        # The /11.2.2 handle is one-shot.  Once this exact owner-issued handle
        # enters full-request processing, every later rejection consumes it.
        self._consumed_prepared_contexts[id(prepared_context)] = prepared_context
        if (
            type(prep_request) is not PhaseOrderSelectionPreparationRequest
            or type(prep_context) is not PhaseOrderSelectionContext
            or type(owner_state) is not _PhaseSelectionOwnerState
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or type(owner) is not _PhaseSelectionOwnerBinding
            or type(entry) is not _PhaseSelectionCatalogEntry
            or prepared_context.context is not prep_context
            or prepared_context._preparation_request is not prep_request
            or prepared_context._handle is None
            or prepared_context._registry_generation != registry_generation
            or prepared_context._source_generation != owner_state.source_generation
            or prepared_context._provider_generation != owner_state.provider_generation
            or prepared_context._owner_generation != owner_state.owner_generation
            or prepared_context._rights_generation != owner_state.rights_generation
            or prepared_context._revocation_generation != owner_state.revocation_generation
            or prepared_context._calibration_generation != owner_state.calibration_generation
            or prepared_context._clock_binding_digest != owner_state.clock_binding_digest
            or registry_generation != self._registry_generation
            or not self._is_registered_selection_entry(entry)
        ):
            _fail("PHASE_SELECTION_PREPARED_CONTEXT_NOT_CURRENT", "prepared_context")
        base_binding = (
            ("action_kind", request.action_kind),
            ("account_id", request.account_id),
            ("order_id", request.order_id),
            ("expected_ledger_version", request.expected_ledger_version),
            ("instrument_id", request.instrument_id),
            ("target_date", request.target_date),
            ("candidate_phase_id", request.candidate_phase_id),
            ("order_kind", request.order_kind),
            ("policy_digest", request.policy_digest),
            ("phase_manifest_digest", request.phase_manifest_digest),
        )
        if any(getattr(prep_request, name) != value for name, value in base_binding):
            _fail("PHASE_SELECTION_PREPARATION_BINDING_MISMATCH", "selection_request")
        if (
            prep_context.request_digest != prep_request.request_digest
            or prep_context.market_context.instrument_id != request.instrument_id
            or prep_context.market_context.target_date != request.target_date
            or prep_context.provider_contract_id != prepared_context._provider_contract_id
            or prepared_context._resources_scope_digest != prep_request.resources_scope_digest
            or prepared_context._source_capability is not source_capability
            or source_capability._registry is not self
            or source_capability._catalog_entry is not entry
        ):
            _fail("PHASE_SELECTION_PREPARATION_BINDING_MISMATCH", "prepared_context")
        try:
            owner_state = prepared_context._owner_state
            _validate_selection_market_terms(request, prep_context)
            current_state = owner.revalidate(prep_request, request, prep_context, owner_state)
        except PhaseEvidenceError:
            raise
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_SELECTION_SOURCE_OWNER_REVALIDATION_FAILED", "selection_owner") from exc
        if type(current_state) is not _PhaseSelectionOwnerState:
            _fail("PHASE_SELECTION_SOURCE_OWNER_REVALIDATION_NOT_READY", "selection_owner")
        _same_selection_owner_state(
            owner_state,
            current_state,
            owner=owner,
            preparation_request=prep_request,
            context=prep_context,
        )
        final_context = _selection_context_with_request_digest(prep_context, request_digest)
        source_capability = prepared_context._source_capability
        capability = QualifiedPhaseOrderSelectionCapability(
            request=request,
            context=final_context,
            trusted_clock_digest=owner_state.trusted_clock_digest,
            provider_contract_id=prepared_context._provider_contract_id,
            registry_generation=registry_generation,
            source_generation=owner_state.source_generation,
            provider_generation=owner_state.provider_generation,
            owner_generation=owner_state.owner_generation,
            rights_generation=owner_state.rights_generation,
            revocation_generation=owner_state.revocation_generation,
            calibration_generation=owner_state.calibration_generation,
            clock_binding_digest=owner_state.clock_binding_digest,
            owner_state=owner_state,
            valid_from=owner_state.valid_from,
            valid_until=owner_state.valid_until,
            registry=self,
            registry_identity=self._identity,
            source_capability=source_capability,
            _token=_PHASE_ORDER_SELECTION_CAPABILITY_TOKEN,
        )
        resolution = PhaseOrderSelectionResolution(
            "QUALIFIED", request_digest, final_context, capability, "",
        )
        self._issued_selection_resolutions[id(capability)] = (
            capability,
            resolution,
            request,
            final_context,
            registry_generation,
            owner_state.source_generation,
            owner_state.provider_generation,
            owner_state.owner_generation,
            owner_state.rights_generation,
            owner_state.revocation_generation,
            owner_state,
            prep_request,
            owner,
            entry,
        )
        return resolution

    def request_for_resolution(
        self,
        resolution: PhaseOrderSelectionResolution,
    ) -> PhaseOrderSelectionRequest:
        """Return only the immutable request actually issued by this registry.

        This is a local lookup.  It never calls a source reader or clock.  The
        exact Resolution and capability identities are both required; matching
        public fields, serialized copies, and capabilities from another
        registry are insufficient.
        """
        if type(resolution) is not PhaseOrderSelectionResolution:
            _fail("PHASE_SELECTION_RESOLUTION_NOT_ISSUED", "selection_resolution")
        if resolution.status != "QUALIFIED" or type(resolution.capability) is not QualifiedPhaseOrderSelectionCapability:
            _fail("PHASE_SELECTION_RESOLUTION_NOT_ISSUED", "selection_resolution")
        capability = resolution.capability
        try:
            same_registry = (
                capability._registry is self
                and capability.registry_identity is self._identity
                and type(capability._source_capability) is RegisteredPhaseSourceCapability
                and capability._source_capability._registry is self
                and self._is_registered_selection_entry(capability._source_capability._catalog_entry)
            )
        except AttributeError:
            same_registry = False
        if not same_registry:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_resolution.capability")
        issued = self._issued_selection_resolutions.get(id(capability))
        if (
            type(issued) is not tuple
            or len(issued) != 14
            or issued[0] is not capability
            or issued[1] is not resolution
            or id(capability) in self._revoked_selection_capabilities
        ):
            _fail("PHASE_SELECTION_RESOLUTION_NOT_ISSUED", "selection_resolution")
        (request, context, generation, source_generation, provider_generation,
         owner_generation, rights_generation, revocation_generation,
         owner_state, preparation_request, owner, entry) = issued[2:]
        try:
            fields_match = (
                type(request) is PhaseOrderSelectionRequest
                and capability._request is request
                and type(context) is PhaseOrderSelectionContext
                and resolution.context is context
                and type(owner_state) is _PhaseSelectionOwnerState
                and type(preparation_request) is PhaseOrderSelectionPreparationRequest
                and type(owner) is _PhaseSelectionOwnerBinding
                and type(entry) is _PhaseSelectionCatalogEntry
                and capability._owner_state is owner_state
                and capability.registry_generation == generation
                and capability.source_generation == source_generation
                and capability.provider_generation == provider_generation
                and capability.owner_generation == owner_generation
                and capability.rights_generation == rights_generation
                and capability.revocation_generation == revocation_generation
                and capability.calibration_generation == owner_state.calibration_generation
                and capability.clock_binding_digest == owner_state.clock_binding_digest
                and generation == self._registry_generation
                and context.owner_generation == owner_generation
                and entry is self._selection_entry
                and entry.owner is owner
                and capability._source_capability._catalog_entry is entry
            )
        except AttributeError:
            fields_match = False
        if not fields_match:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_resolution.capability")
        try:
            actual_request_digest = request.request_digest
            actual_context_digest = context.context_digest
        except PhaseEvidenceError as exc:
            raise PhaseEvidenceError("PHASE_SELECTION_RESOLUTION_BINDING_MISMATCH", "selection_resolution") from exc
        try:
            binding_matches = (
                resolution.request_digest == actual_request_digest
                and capability.request_digest == actual_request_digest
                and capability.context_digest == actual_context_digest
                and context.request_digest == actual_request_digest
                and resolution.code == ""
            )
        except AttributeError:
            binding_matches = False
        if not binding_matches:
            _fail("PHASE_SELECTION_RESOLUTION_BINDING_MISMATCH", "selection_resolution")
        return request

    @_phase_source_revocation_fenced
    def revalidate_phase_order_selection(
        self,
        capability: QualifiedPhaseOrderSelectionCapability,
        exact_request: PhaseOrderSelectionRequest,
        exact_context_digest: str,
    ) -> QualifiedPhaseOrderSelectionCapability:
        """Recheck exact current owner state without reader or transport I/O."""
        if type(capability) is not QualifiedPhaseOrderSelectionCapability:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        if type(exact_request) is not PhaseOrderSelectionRequest:
            _fail("PHASE_SELECTION_REQUEST_TYPE_INVALID", "selection_request")
        _digest(exact_context_digest, "selection_context.context_digest")
        try:
            same_registry = (
                capability._registry is self
                and capability.registry_identity is self._identity
                and type(capability._source_capability) is RegisteredPhaseSourceCapability
                and capability._source_capability._registry is self
                and self._is_registered_selection_entry(capability._source_capability._catalog_entry)
            )
        except AttributeError:
            same_registry = False
        if not same_registry:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        issued = self._issued_selection_resolutions.get(id(capability))
        if (
            type(issued) is not tuple
            or len(issued) != 14
            or issued[0] is not capability
            or id(capability) in self._revoked_selection_capabilities
        ):
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        (request, context, generation, source_generation, provider_generation,
         owner_generation, rights_generation, revocation_generation,
         owner_state, preparation_request, owner, entry) = issued[2:]
        try:
            fields_match = (
                exact_request is request
                and capability._request is request
                and capability._owner_state is owner_state
                and type(owner_state) is _PhaseSelectionOwnerState
                and type(preparation_request) is PhaseOrderSelectionPreparationRequest
                and type(owner) is _PhaseSelectionOwnerBinding
                and type(entry) is _PhaseSelectionCatalogEntry
                and capability.registry_generation == generation
                and capability.source_generation == source_generation
                and capability.provider_generation == provider_generation
                and capability.owner_generation == owner_generation
                and capability.rights_generation == rights_generation
                and capability.revocation_generation == revocation_generation
                and capability.calibration_generation == owner_state.calibration_generation
                and capability.clock_binding_digest == owner_state.clock_binding_digest
                and generation == self._registry_generation
                and context.owner_generation == owner_generation
                and entry is self._selection_entry
                and entry.owner is owner
                and capability._source_capability._catalog_entry is entry
            )
        except AttributeError:
            fields_match = False
        if not fields_match:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        try:
            binding_matches = (
                exact_request.request_digest == capability.request_digest
                and context.context_digest == exact_context_digest
                and capability.context_digest == exact_context_digest
                and context.request_digest == capability.request_digest
            )
        except (AttributeError, PhaseEvidenceError) as exc:
            raise PhaseEvidenceError("PHASE_SELECTION_RESOLUTION_BINDING_MISMATCH", "selection_capability") from exc
        if not binding_matches:
            _fail("PHASE_SELECTION_RESOLUTION_BINDING_MISMATCH", "selection_capability")
        if capability.context_digest != exact_context_digest:
            _fail("PHASE_SELECTION_RESOLUTION_BINDING_MISMATCH", "selection_capability")
        try:
            current_state = owner.revalidate(
                preparation_request,
                exact_request,
                context,
                owner_state,
            )
        except PhaseEvidenceError:
            self._revoked_selection_capabilities[id(capability)] = capability
            raise
        except Exception as exc:
            self._revoked_selection_capabilities[id(capability)] = capability
            raise PhaseEvidenceError("PHASE_SELECTION_SOURCE_OWNER_REVALIDATION_FAILED", "selection_owner") from exc
        if type(current_state) is not _PhaseSelectionOwnerState:
            self._revoked_selection_capabilities[id(capability)] = capability
            _fail("PHASE_SELECTION_SOURCE_OWNER_REVALIDATION_NOT_READY", "selection_owner")
        try:
            _same_selection_owner_state(
                owner_state,
                current_state,
                owner=owner,
                preparation_request=preparation_request,
                context=_selection_context_with_request_digest(context, preparation_request.request_digest),
            )
        except PhaseEvidenceError:
            self._revoked_selection_capabilities[id(capability)] = capability
            raise
        if current_state.source_context_digest != capability.source_context_digest:
            self._revoked_selection_capabilities[id(capability)] = capability
            _fail("PHASE_SELECTION_SOURCE_OWNER_CONTEXT_CHANGED", "selection_owner")
        return capability

    @_phase_source_revocation_fenced
    def revoke_phase_order_selection(
        self,
        capability: QualifiedPhaseOrderSelectionCapability,
    ) -> None:
        """Deny this registry's actual capability; never creates authority."""
        if type(capability) is not QualifiedPhaseOrderSelectionCapability:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        try:
            same_registry = (
                capability._registry is self
                and capability.registry_identity is self._identity
                and type(capability._source_capability) is RegisteredPhaseSourceCapability
                and capability._source_capability._registry is self
                and self._is_registered_selection_entry(capability._source_capability._catalog_entry)
            )
        except AttributeError:
            same_registry = False
        if not same_registry:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        issued = self._issued_selection_resolutions.get(id(capability))
        if type(issued) is not tuple or len(issued) != 14 or issued[0] is not capability:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        self._revoked_selection_capabilities[id(capability)] = capability
        owner = issued[12]
        if type(owner) is not _PhaseSelectionOwnerBinding:
            _fail("PHASE_SELECTION_CAPABILITY_NOT_CURRENT", "selection_capability")
        try:
            owner.revoke(capability)
        except Exception:
            # This registry already records denial. Owner revocation may only
            # strengthen that local refusal and never mint or widen authority.
            return

    @_phase_source_revocation_fenced
    def _record_phase_counter_chain_revocation(
        self, capability: QualifiedPhaseCounterChainCapability,
    ) -> None:
        with self._counter_chain_commit_lock:
            issued = self._issued_phase_counter_chains.get(id(capability))
            if type(issued) is tuple and len(issued) == 11 and issued[0] is capability:
                self._revoked_phase_counter_chain_capabilities[id(capability)] = capability

    def _assert_phase_counter_chain_commit_current(
        self,
        capability: QualifiedPhaseCounterChainCapability,
        exact_request: PhaseEvidenceRequest,
        issued: tuple[object, ...],
        entry: _PhaseSelectionCatalogEntry,
        owner: _PhaseEvidenceOwnerBinding,
    ) -> None:
        """Local identity/generation checks only; caller holds the revoke lock."""
        issued_now = self._issued_phase_counter_chains.get(id(capability))
        if (
            type(issued_now) is not tuple
            or len(issued_now) != 11
            or issued_now is not issued
            or issued_now[0] is not capability
            or id(capability) in self._revoked_phase_counter_chain_capabilities
            or type(exact_request) is not PhaseEvidenceRequest
            or type(entry) is not _PhaseSelectionCatalogEntry
            or capability.registry_identity is not self._identity
            or capability.request_digest != _request_digest(exact_request)
            or type(issued_now[2]) is not PhaseEvidenceRequest
            or issued_now[2].as_dict() != exact_request.as_dict()
            or issued_now[3] is not owner
            or issued_now[1] is not entry.provider_contract
            or self._evidence_entry is not entry
            or entry.evidence_owner is not owner
            or entry.provider_contract is not owner.provider_contract
            or owner.counter_chain_snapshot_source is not entry.provider_contract.counter_chain_snapshot_source
            or not any(item is entry.provider_contract for item in self._contracts)
            or issued_now[5] is not capability._source_capability
            or capability._source_capability._registry is not self
        ):
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "commit_fence")
        owner_state, owner_read = issued_now[4], issued_now[6]
        if (
            type(owner_state) is not _PhaseEvidenceOwnerState
            or type(owner_read) is not PhaseCounterChainOwnerRead
            or owner_read.request_digest != capability.request_digest
            or owner_read.source_generation != owner_state.source_generation
            or owner_read.rights_generation != owner_state.rights_generation
            or owner_read.revocation_generation != owner_state.revocation_generation
            or capability.source_generation != owner_state.source_generation
            or capability.rights_generation != owner_state.rights_generation
            or capability.revocation_generation != owner_state.revocation_generation
        ):
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "commit_fence.generation")

    @contextmanager
    def phase_counter_chain_commit_context(
        self,
        capability: QualifiedPhaseCounterChainCapability,
        exact_request: PhaseEvidenceRequest,
    ):
        """Hold owner and registry denial fences across one Ledger commit.

        Potentially blocking owner revalidation and trusted-clock callbacks run
        before either fence. The original owner context is then acquired first,
        followed by this Registry's reentrant revocation lock. Owner mutations
        must use the owner context's lock; explicit registry revocation uses
        only the second lock. A same-thread reentrant revoke is recorded by the
        RLock and is rejected by ``validate_before_commit``.
        """
        from contextlib import ExitStack

        if type(capability) is not QualifiedPhaseCounterChainCapability:
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_QUALIFIED", "capability")
        if type(exact_request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        if capability.registry_identity is not self._identity:
            _fail("PHASE_COUNTER_CHAIN_REGISTRY_MISMATCH", "capability")
        if capability.request_digest != _request_digest(exact_request):
            _fail("PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", "capability")
        with self._counter_chain_commit_lock:
            issued = self._issued_phase_counter_chains.get(id(capability))
            if (
                type(issued) is not tuple
                or len(issued) != 11
                or issued[0] is not capability
                or id(capability) in self._revoked_phase_counter_chain_capabilities
            ):
                _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "capability")
            entry = self._evidence_entry
            owner = issued[3]
            if (
                type(entry) is not _PhaseSelectionCatalogEntry
                or type(owner) is not _PhaseEvidenceOwnerBinding
                or entry.evidence_owner is not owner
                or not callable(owner.counter_chain_commit_fence)
            ):
                _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence")

        # The full owner revalidation may read a trusted clock or source-owned
        # local state. It must finish before the owner and registry fences.
        self.revalidate_phase_counter_chain(capability, exact_request)
        with self._counter_chain_commit_lock:
            current = self._issued_phase_counter_chains.get(id(capability))
            if (
                current is not issued
                or current[0] is not capability
                or id(capability) in self._revoked_phase_counter_chain_capabilities
            ):
                _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "capability")
        owner_state, owner_read, snapshot = current[4], current[6], current[10]
        try:
            owner_context = owner.counter_chain_commit_fence(
                capability, exact_request, owner_state, owner_read, snapshot,
            )
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence",
            ) from exc
        if not callable(getattr(owner_context, "__enter__", None)) or not callable(
            getattr(owner_context, "__exit__", None)
        ):
            _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence")

        owner_stack = ExitStack()
        try:
            owner_fence = owner_stack.enter_context(owner_context)
        except Exception as exc:
            raise PhaseEvidenceError(
                "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence",
            ) from exc
        with owner_stack:
            owner_validator = getattr(owner_fence, "validate_before_commit", None)
            if not callable(owner_validator):
                _fail("PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence")
            # Detect a generation/rights change between the preflight above
            # and acquisition of the owner mutation lock.
            try:
                owner_validator()
            except Exception as exc:
                raise PhaseEvidenceError(
                    "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT", "owner_fence",
                ) from exc
            with self._counter_chain_commit_lock:
                self._assert_phase_counter_chain_commit_current(
                    capability, exact_request, issued, entry, owner,
                )
                fence = PhaseCounterChainCommitFence(
                    registry=self,
                    capability=capability,
                    request=exact_request,
                    issued=issued,
                    entry=entry,
                    owner=owner,
                    owner_fence=owner_fence,
                    _token=_COUNTER_CHAIN_COMMIT_FENCE_TOKEN,
                )
                try:
                    yield fence
                finally:
                    fence._close()

    @_phase_source_revocation_fenced
    def revalidate_phase_counter_chain(
        self,
        capability: QualifiedPhaseCounterChainCapability,
        exact_request: PhaseEvidenceRequest,
    ) -> QualifiedPhaseCounterChainCapability:
        """Revalidate the exact issued chain through its original owner only."""
        if type(exact_request) is not PhaseEvidenceRequest:
            _fail("PHASE_REQUEST_TYPE_INVALID", "request")
        request_digest = _request_digest(exact_request)
        if type(capability) is not QualifiedPhaseCounterChainCapability:
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_QUALIFIED", "capability")
        source_capability = capability._source_capability
        if (
            capability.registry_identity is not self._identity
            or type(source_capability) is not RegisteredPhaseSourceCapability
            or source_capability.registry_identity is not self._identity
            or source_capability._registry is not self
        ):
            _fail("PHASE_COUNTER_CHAIN_REGISTRY_MISMATCH", "capability")
        if capability.request_digest != request_digest:
            _fail("PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", "capability")
        with self._counter_chain_commit_lock:
            issued = self._issued_phase_counter_chains.get(id(capability))
            if (
                type(issued) is not tuple
                or len(issued) != 11
                or issued[0] is not capability
                or id(capability) in self._revoked_phase_counter_chain_capabilities
            ):
                _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
        (
            issued_capability, contract, issued_request, owner, owner_state,
            issued_source_capability, owner_read, snapshot_receipt_digest,
            issued_link, evidence_class, snapshot,
        ) = issued
        from aq_next.data.paper_phase_counter_chain_owner import AtomicPhaseCounterChainSnapshot

        entry = self._evidence_entry
        if (
            not self._is_registered_evidence_entry(entry)
            or contract is not entry.provider_contract
            or owner is not entry.evidence_owner
            or owner.counter_chain_snapshot_source is not contract.counter_chain_snapshot_source
            or issued_source_capability is not source_capability
            or source_capability._catalog_entry is not entry
            or issued_request.request_digest != request_digest
            or issued_capability is not capability
            or exact_request.as_dict() != issued_request.as_dict()
            or type(snapshot) is not AtomicPhaseCounterChainSnapshot
        ):
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
        try:
            # Re-run the immutable DTO's full digest validation before trusting
            # the durable archive pointer retained in this registry record.
            snapshot.__post_init__()
        except Exception as exc:
            self._record_phase_counter_chain_revocation(capability)
            raise PhaseEvidenceError("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability.snapshot") from exc
        if (
            snapshot.owner_read.as_dict() != owner_read.as_dict()
            or snapshot.request_digest != request_digest
            or snapshot.read_receipt_digest != snapshot_receipt_digest
        ):
            self._record_phase_counter_chain_revocation(capability)
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability.snapshot")
        if (
            capability.provider_contract_id != contract.provider_contract_id
            or capability.evidence_digest != owner_read.current_evidence.evidence_digest
            or capability.previous_request_digest != _request_digest(owner_read.previous_request)
            or capability.baseline_digest != owner_read.previous_baseline.baseline_digest
            or capability.atomic_snapshot_receipt_digest != snapshot_receipt_digest
            or capability.source_archive_schema_id != snapshot.archive_schema_id
            or capability.source_archive_sequence != snapshot.archive_sequence
            or capability.source_archive_digest != snapshot.archive_digest
            or capability.source_archive_pair_digest != snapshot.archive_pair_digest
            or capability.rights_receipt_digest != owner_read.rights_receipt_digest
            or capability.coverage_digest != owner_read.coverage_digest
            or capability.generation_scope != owner_read.generation_scope
            or capability.source_generation != owner_read.source_generation
            or capability.rights_generation != owner_read.rights_generation
            or capability.revocation_generation != owner_read.revocation_generation
        ):
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
        try:
            current_link = validate_phase_counter_chain_owner_read(
                owner_read, request=exact_request, provider_contract=contract,
            )
            expected_digest = _registry_phase_counter_chain_digest(
                owner_read, current_link,
                provider_contract_id=contract.provider_contract_id,
                evidence_class=evidence_class,
                owner_state=owner_state,
                snapshot_receipt_digest=snapshot_receipt_digest,
                archive_schema_id=snapshot.archive_schema_id,
                archive_sequence=snapshot.archive_sequence,
                archive_digest=snapshot.archive_digest,
                archive_pair_digest=snapshot.archive_pair_digest,
            )
        except PhaseEvidenceError as exc:
            raise PhaseEvidenceError("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability") from exc
        if (
            current_link.counter_chain_digest != issued_link.counter_chain_digest
            or expected_digest != capability.counter_chain_digest
        ):
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
        if (
            owner_read.source_generation != owner_state.source_generation
            or owner_read.rights_generation != owner_state.rights_generation
            or owner_read.revocation_generation != owner_state.revocation_generation
        ):
            _fail("PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner")
        try:
            _phase_owner_clock_reading(owner, issued=owner_state)
        except Exception as exc:
            # Expiry or loss of a trusted clock permanently denies this exact
            # issued capability. A later clock rollback/recovery cannot revive it.
            self._record_phase_counter_chain_revocation(capability)
            raise PhaseEvidenceError(
                "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner.validity"
            ) from exc
        try:
            if snapshot.archive_digest is not None:
                if not callable(owner.revalidate_counter_chain_snapshot):
                    _fail("PHASE_COUNTER_CHAIN_ARCHIVE_REVALIDATION_NOT_IMPLEMENTED", "owner")
                current_state = owner.revalidate_counter_chain_snapshot(
                    exact_request, owner_read, snapshot, owner_state,
                )
            else:
                if not callable(owner.revalidate_counter_chain):
                    _fail("PHASE_COUNTER_CHAIN_OWNER_REVALIDATION_NOT_IMPLEMENTED", "owner")
                current_state = owner.revalidate_counter_chain(
                    exact_request, owner_read, owner_state,
                )
        except Exception as exc:
            # The exact issued pair can no longer be revalidated. Deny this
            # capability locally before returning the failure so a transient
            # owner outage followed by recovery cannot revive stale authority.
            self._record_phase_counter_chain_revocation(capability)
            raise PhaseEvidenceError("PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner") from exc
        try:
            _same_phase_evidence_owner_state(
                owner_state, current_state, owner=owner, request=exact_request,
            )
            if (
                current_state.valid_from != owner_state.valid_from
                or current_state.valid_until != owner_state.valid_until
            ):
                _fail("PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner.validity")
        except Exception as exc:
            # A pair generation or owner binding mismatch proves that the
            # issued pair is stale. Persist denial so an owner rollback cannot
            # revive this capability after reporting a changed pair.
            self._record_phase_counter_chain_revocation(capability)
            raise PhaseEvidenceError("PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner") from exc
        with self._counter_chain_commit_lock:
            if (
                self._issued_phase_counter_chains.get(id(capability)) is not issued
                or id(capability) in self._revoked_phase_counter_chain_capabilities
            ):
                _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
        return capability

    def observe_phase_counter_chain(
        self,
        capability: QualifiedPhaseCounterChainCapability,
        exact_request: PhaseEvidenceRequest,
    ) -> PhaseCounterChainObservation:
        """Return a data projection only after same-owner local revalidation."""
        self.revalidate_phase_counter_chain(capability, exact_request)
        with self._counter_chain_commit_lock:
            issued = self._issued_phase_counter_chains.get(id(capability))
            if (
                type(issued) is not tuple or len(issued) != 11
                or issued[0] is not capability
                or id(capability) in self._revoked_phase_counter_chain_capabilities
            ):
                _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
            owner_read, snapshot_receipt_digest = issued[6], issued[7]
            link, evidence_class = issued[8], issued[9]
            current = owner_read.current_evidence.as_dict()
            baseline = owner_read.previous_baseline.as_dict()
            event = current["event"]
            volume = event["volume_evidence"]
            values = {
                "schema_id": PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA,
                "evidence_class": evidence_class,
                "provider_contract_id": capability.provider_contract_id,
                "request_digest": capability.request_digest,
                "previous_request_digest": capability.previous_request_digest,
                "evidence_digest": capability.evidence_digest,
                "baseline_digest": capability.baseline_digest,
                "counter_chain_digest": capability.counter_chain_digest,
                "atomic_snapshot_receipt_digest": snapshot_receipt_digest,
                "source_archive_schema_id": capability.source_archive_schema_id,
                "source_archive_sequence": capability.source_archive_sequence,
                "source_archive_digest": capability.source_archive_digest,
                "source_archive_pair_digest": capability.source_archive_pair_digest,
                "rights_receipt_digest": capability.rights_receipt_digest,
                "coverage_digest": capability.coverage_digest,
                "generation_scope": PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
                "source_generation": capability.source_generation,
                "rights_generation": capability.rights_generation,
                "revocation_generation": capability.revocation_generation,
                "exchange": current["exchange"],
                "instrument_id": current["instrument_id"],
                "target_date": current["target_date"],
                "phase_id": current["phase_id"],
                "session_id": baseline["session_id"],
                "previous_source_record_id": baseline["source_record_id"],
                "previous_source_revision_id": baseline["source_revision_id"],
                "previous_raw_payload_sha256": baseline["raw_payload_sha256"],
                "previous_source_as_of": baseline["source_as_of"],
                "previous_publisher_available_at": baseline["publisher_available_at"],
                "previous_acquired_at": baseline["acquired_at"],
                "previous_available_at": baseline["available_at"],
                "current_source_record_id": current["source_record_id"],
                "current_source_revision_id": current["source_revision_id"],
                "current_source_revision_parent_sha256": current["source_revision_parent_sha256"],
                "current_raw_payload_sha256": current["raw_payload_sha256"],
                "current_source_as_of": current["source_as_of"],
                "current_publisher_available_at": current["publisher_available_at"],
                "current_acquired_at": current["acquired_at"],
                "current_available_at": current["available_at"],
                "knowledge_cutoff": exact_request.knowledge_cutoff,
                "event_at": event["event_at"],
                "physical_identity": _physical_identity(current),
                "physical_interval_start": event["interval_start"],
                "physical_interval_end": event["interval_end"],
                "previous_cumulative_shares": baseline["cumulative_shares"],
                "current_cumulative_shares": int(volume["raw_value"]),
                "increment_shares": volume["quantity"],
            }
            return PhaseCounterChainObservation(
                values=values,
                registry=self,
                capability=capability,
                _token=_COUNTER_CHAIN_OBSERVATION_TOKEN,
            )

    @_phase_source_revocation_fenced
    def revoke_phase_counter_chain(
        self,
        capability: QualifiedPhaseCounterChainCapability,
    ) -> None:
        """Record irreversible local denial for this exact issued capability."""
        if type(capability) is not QualifiedPhaseCounterChainCapability:
            _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_QUALIFIED", "capability")
        if (
            capability.registry_identity is not self._identity
            or capability._source_capability._registry is not self
        ):
            _fail("PHASE_COUNTER_CHAIN_REGISTRY_MISMATCH", "capability")
        with self._counter_chain_commit_lock:
            issued = self._issued_phase_counter_chains.get(id(capability))
            if type(issued) is not tuple or len(issued) != 11 or issued[0] is not capability:
                _fail("PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT", "capability")
            # Denial belongs to the original issuer and is irreversible. It
            # does not depend on owner callbacks, time, readers, or network.
            self._revoked_phase_counter_chain_capabilities[id(capability)] = capability


@dataclass(frozen=True)
class PhasePhysicalScopeDecision:
    decision: str
    physical_identity: tuple[str, ...]
    existing_physical_facts_digest: str | None

    def __post_init__(self) -> None:
        if self.decision not in {"NEW", "IDEMPOTENT", "FACT_CONFLICT", "OVERLAP_REJECTED", "OBSERVATION_SET_INCOMPLETE"}:
            _fail("PHASE_PHYSICAL_DECISION_INVALID", "decision")
        if type(self.physical_identity) is not tuple or any(type(x) is not str for x in self.physical_identity):
            _fail("PHASE_PHYSICAL_IDENTITY_INVALID", "physical_identity")
        if self.existing_physical_facts_digest is not None:
            _digest(self.existing_physical_facts_digest, "existing_physical_facts_digest")


@dataclass(frozen=True, init=False)
class PhasePhysicalObservationSet:
    instrument_id: str
    target_date: str
    phase_id: str
    observations: tuple[CanonicalPhaseEvidence, ...]
    complete: bool
    reader_revision_digest: str
    _token: object

    def __init__(self, *, instrument_id: str, target_date: str, phase_id: str,
                 observations: tuple[CanonicalPhaseEvidence, ...], complete: bool,
                 reader_revision_digest: str, _token: object) -> None:
        if _token is not _PHYSICAL_SET_TOKEN:
            _fail("PHASE_OBSERVATION_SET_PRIVATE", "observations")
        if type(observations) is not tuple or any(type(item) is not CanonicalPhaseEvidence for item in observations):
            _fail("PHASE_OBSERVATION_SET_INVALID", "observations")
        if type(complete) is not bool:
            _fail("PHASE_OBSERVATION_SET_INVALID", "complete")
        canonical = canonical_instrument_identity(instrument_id)
        if type(canonical) is not str or canonical != instrument_id:
            _fail("PHASE_OBSERVATION_SET_INVALID", "instrument_id")
        _date(target_date, "target_date")
        if phase_id not in _PHASE_SPEC:
            _fail("PHASE_OBSERVATION_SET_INVALID", "phase_id")
        _digest(reader_revision_digest, "reader_revision_digest")
        prior: list[tuple[tuple[str, ...], str, tuple[datetime, datetime] | None]] = []
        for index, evidence in enumerate(observations):
            value = _evidence_dict(evidence)
            identity = _physical_identity(value)
            if value["instrument_id"] != instrument_id or value["target_date"] != target_date or value["phase_id"] != phase_id:
                _fail("PHASE_OBSERVATION_SET_INVALID", f"observations[{index}]")
            facts_digest = _physical_facts_digest(value)
            event = value["event"]
            interval = None
            if event["interval_start"] is not None:
                interval = (
                    _instant(event["interval_start"], f"observations[{index}].interval_start"),
                    _instant(event["interval_end"], f"observations[{index}].interval_end"),
                )
            for prior_identity, prior_digest, prior_interval in prior:
                if prior_identity == identity and prior_digest != facts_digest:
                    _fail("PHASE_OBSERVATION_SET_CONFLICT", f"observations[{index}]")
                if (
                    prior_interval is not None and interval is not None
                    and prior_identity != identity
                    and interval[0] < prior_interval[1]
                    and prior_interval[0] < interval[1]
                ):
                    _fail("PHASE_OBSERVATION_SET_OVERLAP", f"observations[{index}]")
            prior.append((identity, facts_digest, interval))
        object.__setattr__(self, "instrument_id", instrument_id)
        object.__setattr__(self, "target_date", target_date)
        object.__setattr__(self, "phase_id", phase_id)
        object.__setattr__(self, "observations", observations)
        object.__setattr__(self, "complete", complete)
        object.__setattr__(self, "reader_revision_digest", reader_revision_digest)
        object.__setattr__(self, "_token", _token)


def _validate_manifest_ids(value: Any, location: str, *, allow_empty: bool = False) -> tuple[str, ...]:
    if type(value) is not list:
        _fail("PHASE_ID_LIST_INVALID", location)
    return _sorted_ids(value, location, allow_empty=allow_empty)


def validate_phase_manifest_block(
    value: Mapping[str, object], *,
    expected_minute_source_ids: tuple[str, ...],
    expected_minute_participation_rate: str,
) -> CanonicalPhaseManifestBlock:
    if type(value) is not dict:
        _fail("PHASE_MANIFEST_INVALID", "manifest")
    if type(expected_minute_source_ids) is not tuple:
        _fail("PHASE_MANIFEST_MINUTE_SOURCE_INVALID", "expected_minute_source_ids")
    _canonical(value, "manifest")
    block = _exact_object(value, _MANIFEST_KEYS, "manifest")
    if block["schema_id"] != PHASE_MANIFEST_SCHEMA or block["exchange_rule_version"] != EXCHANGE_RULE_VERSION:
        _fail("PHASE_MANIFEST_VERSION_INVALID", "manifest")
    context_ids = _validate_manifest_ids(block["market_context_source_provider_contract_ids"], "manifest.market_context_source_provider_contract_ids")
    expected_ids = _sorted_ids(expected_minute_source_ids, "expected_minute_source_ids")
    expected_rate = _decimal(expected_minute_participation_rate, "expected_minute_participation_rate", positive=True)
    if format(expected_rate, "f") != expected_minute_participation_rate:
        _fail("PHASE_MANIFEST_RATE_INVALID", "expected_minute_participation_rate")
    rows = block["phases"]
    if type(rows) is not list or len(rows) != len(_PHASE_ORDER):
        _fail("PHASE_MANIFEST_PHASES_INVALID", "manifest.phases")
    canonical_rows: list[dict[str, Any]] = []
    for index, (row, phase_id) in enumerate(zip(rows, _PHASE_ORDER)):
        location = f"manifest.phases[{index}]"
        item = _exact_object(row, _PHASE_ROW_KEYS, location)
        if item["phase_id"] != phase_id:
            _fail("PHASE_MANIFEST_PHASE_ORDER_INVALID", location)
        spec = _PHASE_SPEC[phase_id]
        for key in ("order_kind", "event_model", "evidence_schema_id", "source_evidence_contract_id", "price_kind", "capacity_policy_id"):
            if item[key] != spec[key]:
                _fail("PHASE_MANIFEST_ROW_INVALID", f"{location}.{key}")
        provider_ids = _validate_manifest_ids(item["source_provider_contract_ids"], f"{location}.source_provider_contract_ids", allow_empty=phase_id == "FIXED_PRICE_ACCEPTANCE")
        if phase_id == "FIXED_PRICE_ACCEPTANCE" and provider_ids:
            _fail("PHASE_MANIFEST_ROW_INVALID", f"{location}.source_provider_contract_ids")
        if phase_id == "CONTINUOUS" and provider_ids != expected_ids:
            _fail("PHASE_MANIFEST_MINUTE_SOURCE_MISMATCH", f"{location}.source_provider_contract_ids")
        scope = item["volume_scope"]
        if phase_id == "FIXED_PRICE_MATCH":
            if type(scope) is not str or scope not in _FIXED_VOLUME_SCOPES:
                _fail("PHASE_MANIFEST_FIXED_SCOPE_INVALID", f"{location}.volume_scope")
        elif scope != spec["volume_scope"]:
            _fail("PHASE_MANIFEST_ROW_INVALID", f"{location}.volume_scope")
        canonical_rows.append({key: item[key] for key in (
            "phase_id", "order_kind", "event_model", "evidence_schema_id",
            "source_provider_contract_ids", "source_evidence_contract_id", "price_kind",
            "volume_scope", "capacity_policy_id",
        )})
    capacity = _exact_object(block["capacity"], _CAPACITY_KEYS, "manifest.capacity")
    if capacity != {
        "policy_id": PHASE_POOL_ID,
        "participation_rate": expected_minute_participation_rate,
        "rounding": "FLOOR",
        "allocation_order_id": "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING",
        "physical_identity_policy_id": PHYSICAL_ID_POLICY,
        "exchange_queue_priority_claim": "NONE",
    }:
        _fail("PHASE_MANIFEST_CAPACITY_INVALID", "manifest.capacity")
    if type(block["commit_leeway_seconds"]) is not int or block["commit_leeway_seconds"] != 120:
        _fail("PHASE_MANIFEST_LEEWAY_INVALID", "manifest.commit_leeway_seconds")
    canonical_value = {
        "schema_id": PHASE_MANIFEST_SCHEMA,
        "exchange_rule_version": EXCHANGE_RULE_VERSION,
        "market_context_source_provider_contract_ids": list(context_ids),
        "phases": canonical_rows,
        "capacity": dict(capacity),
        "commit_leeway_seconds": 120,
    }
    encoded = _canonical(canonical_value, "manifest")
    return CanonicalPhaseManifestBlock(encoded, _sha(encoded), "UNQUALIFIED")


def _validate_provider_contract(provider_contract: PhaseEvidenceProviderContract) -> PhaseEvidenceProviderContract:
    if type(provider_contract) is not PhaseEvidenceProviderContract:
        _fail("PHASE_PROVIDER_CONTRACT_TYPE_INVALID", "provider_contract")
    return provider_contract


def _validate_acquisition_receipt(
    receipt: DisclosureEvidenceReceipt,
    *,
    provider_contract_id: str,
    expected_ref: str,
    request_digest: str,
    location: str,
) -> tuple[datetime, datetime, str]:
    if type(receipt) is not DisclosureEvidenceReceipt:
        _fail("PHASE_ACQUISITION_RECEIPT_TYPE_INVALID", location)
    if receipt.kind != "ACQUISITION" or receipt.provider_contract_id != provider_contract_id:
        _fail("PHASE_ACQUISITION_RECEIPT_MISMATCH", location)
    if receipt.reference != expected_ref:
        _fail("PHASE_ACQUISITION_RECEIPT_MISMATCH", location)
    try:
        payload = receipt.payload()
    except DisclosureCoverageError as exc:
        raise PhaseEvidenceError("PHASE_ACQUISITION_RECEIPT_INVALID", location) from exc
    _exact_object(payload, _ACQUISITION_RECEIPT_KEYS, location)
    if payload["query_digest"] != request_digest:
        _fail("PHASE_ACQUISITION_REQUEST_MISMATCH", location)
    lower = _instant(payload["lower"], f"{location}.lower")
    upper = _instant(payload["upper"], f"{location}.upper")
    origin = _text(payload["origin"], f"{location}.origin")
    if lower > upper:
        _fail("PHASE_ACQUISITION_CLOCK_INVALID", location)
    return lower, upper, origin


def _validate_refs(value: Any, location: str) -> dict[str, Any]:
    refs = _exact_object(value, _SOURCE_REF_KEYS, location)
    scalar_keys = _SOURCE_REF_KEYS - {"query_page_refs"}
    normalized: dict[str, Any] = {}
    all_refs: list[str] = []
    for key in scalar_keys:
        normalized[key] = _safe_reference(refs[key], f"{location}.{key}")
        all_refs.append(normalized[key])
    pages = refs["query_page_refs"]
    if type(pages) is not list or not pages:
        _fail("PHASE_SOURCE_REFERENCES_INVALID", f"{location}.query_page_refs")
    page_refs = tuple(_safe_reference(item, f"{location}.query_page_refs[{index}]") for index, item in enumerate(pages))
    if tuple(sorted(set(page_refs))) != page_refs:
        _fail("PHASE_SOURCE_REFERENCES_INVALID", f"{location}.query_page_refs")
    all_refs.extend(page_refs)
    if len(set(all_refs)) != len(all_refs):
        _fail("PHASE_SOURCE_REFERENCES_DUPLICATE", location)
    normalized["query_page_refs"] = list(page_refs)
    return normalized


def _canonical_dto_payload(
    value: Any,
    expected_type: type,
    digest_field: str,
    schema_validator: Callable[[dict[str, Any]], None],
    *,
    request_digest: str | None = None,
) -> dict[str, Any]:
    if type(value) is not expected_type:
        _fail("PHASE_DTO_TYPE_INVALID", "canonical_dto")
    encoded = value.canonical_json
    digest = _digest(getattr(value, digest_field), f"canonical_dto.{digest_field}")
    if type(encoded) is not str or _sha(encoded) != digest:
        _fail("PHASE_CANONICAL_DIGEST_MISMATCH", "canonical_dto")
    if type(value.qualification) is not str or value.qualification != "UNQUALIFIED":
        _fail("PHASE_QUALIFICATION_INVALID", "canonical_dto.qualification")
    parsed = _parse_canonical_json(encoded, "canonical_dto.canonical_json")
    schema_validator(parsed)
    if request_digest is not None:
        expected_request_digest = _digest(request_digest, "canonical_dto.request_digest")
        if parsed.get("request_digest") != expected_request_digest:
            _fail("PHASE_REQUEST_DIGEST_MISMATCH", "canonical_dto.request_digest")
    return parsed


def _validate_manifest_dto_shape(value: dict[str, Any]) -> None:
    block = _exact_object(value, _MANIFEST_KEYS, "manifest")
    if block["schema_id"] != PHASE_MANIFEST_SCHEMA or block["exchange_rule_version"] != EXCHANGE_RULE_VERSION:
        _fail("PHASE_MANIFEST_VERSION_INVALID", "manifest")
    _validate_manifest_ids(block["market_context_source_provider_contract_ids"], "manifest.market_context_source_provider_contract_ids")
    rows = block["phases"]
    if type(rows) is not list or len(rows) != len(_PHASE_ORDER):
        _fail("PHASE_MANIFEST_PHASES_INVALID", "manifest.phases")
    for index, (row, phase_id) in enumerate(zip(rows, _PHASE_ORDER)):
        location = f"manifest.phases[{index}]"
        item = _exact_object(row, _PHASE_ROW_KEYS, location)
        if item["phase_id"] != phase_id:
            _fail("PHASE_MANIFEST_PHASE_ORDER_INVALID", location)
        spec = _PHASE_SPEC[phase_id]
        for key in ("order_kind", "event_model", "evidence_schema_id", "source_evidence_contract_id", "price_kind", "capacity_policy_id"):
            if type(item[key]) is not str or item[key] != spec[key]:
                _fail("PHASE_MANIFEST_ROW_INVALID", f"{location}.{key}")
        provider_ids = _validate_manifest_ids(
            item["source_provider_contract_ids"],
            f"{location}.source_provider_contract_ids",
            allow_empty=phase_id == "FIXED_PRICE_ACCEPTANCE",
        )
        if phase_id == "FIXED_PRICE_ACCEPTANCE" and provider_ids:
            _fail("PHASE_MANIFEST_ROW_INVALID", location)
        scope = item["volume_scope"]
        if phase_id == "FIXED_PRICE_MATCH":
            if type(scope) is not str or scope not in _FIXED_VOLUME_SCOPES:
                _fail("PHASE_MANIFEST_FIXED_SCOPE_INVALID", f"{location}.volume_scope")
        elif type(scope) is not str or scope != spec["volume_scope"]:
            _fail("PHASE_MANIFEST_ROW_INVALID", f"{location}.volume_scope")
    capacity = _exact_object(block["capacity"], _CAPACITY_KEYS, "manifest.capacity")
    if capacity["policy_id"] != PHASE_POOL_ID:
        _fail("PHASE_MANIFEST_CAPACITY_INVALID", "manifest.capacity.policy_id")
    rate = _decimal(capacity["participation_rate"], "manifest.capacity.participation_rate", positive=True)
    if rate > 1:
        _fail("PHASE_MANIFEST_CAPACITY_INVALID", "manifest.capacity.participation_rate")
    for key, expected in (
        ("rounding", "FLOOR"),
        ("allocation_order_id", "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING"),
        ("physical_identity_policy_id", PHYSICAL_ID_POLICY),
        ("exchange_queue_priority_claim", "NONE"),
    ):
        if type(capacity[key]) is not str or capacity[key] != expected:
            _fail("PHASE_MANIFEST_CAPACITY_INVALID", f"manifest.capacity.{key}")
    if type(block["commit_leeway_seconds"]) is not int or block["commit_leeway_seconds"] != 120:
        _fail("PHASE_MANIFEST_LEEWAY_INVALID", "manifest.commit_leeway_seconds")


def _validate_security_dto_shape(value: Any, instrument_id: str, target_date: str, location: str) -> None:
    status = _exact_object(value, _SECURITY_KEYS, location)
    status_instrument = _text(status["instrument_id"], f"{location}.instrument_id")
    canonical = canonical_instrument_identity(status_instrument)
    if canonical != instrument_id or status["target_date"] != target_date:
        _fail("PHASE_CLOSE_STATUS_BINDING_INVALID", location)
    if type(status["status"]) is not str or status["status"] not in {item.value for item in SecurityStatus}:
        _fail("PHASE_CLOSE_STATUS_INVALID", location)
    _identifier(status["status_source_id"], f"{location}.status_source_id")
    source_as_of = _instant(status["status_source_as_of"], f"{location}.status_source_as_of")
    available = _instant(status["status_available_at"], f"{location}.status_available_at")
    effective_from = _instant(status["status_effective_from"], f"{location}.status_effective_from")
    effective_until = _instant(status["status_effective_until"], f"{location}.status_effective_until")
    if available < source_as_of or effective_from >= effective_until:
        _fail("PHASE_CLOSE_STATUS_INTERVAL_INVALID", location)
    optional_times = (
        "listing_source_as_of", "listing_available_at", "listing_effective_at",
        "listing_calendar_source_as_of", "listing_calendar_available_at",
        "listing_calendar_effective_from", "listing_calendar_effective_until",
    )
    for name in optional_times:
        if status[name] is not None:
            _instant(status[name], f"{location}.{name}")
    if status["listing_date"] is not None:
        _date(status["listing_date"], f"{location}.listing_date")
    for name in ("listing_source_id", "listing_calendar_id", "listing_calendar_source_id", "reported_status"):
        if status[name] is not None:
            _text(status[name], f"{location}.{name}")
    if status["listing_trading_days"] is not None:
        _strict_int(status["listing_trading_days"], f"{location}.listing_trading_days", minimum=0)


def _validate_price_dto_shape(value: Any, instrument_id: str, target_date: str, phase_id: str, location: str) -> dict[str, Any]:
    price = _exact_object(value, _PRICE_KEYS, location)
    price_instrument = _text(price["instrument_id"], f"{location}.instrument_id")
    if canonical_instrument_identity(price_instrument) != instrument_id or price["target_date"] != target_date:
        _fail("PHASE_PRICE_INSTRUMENT_MISMATCH", location)
    kind = _text(price["kind"], f"{location}.kind")
    allowed_kinds = {item.value for item in PriceKind}
    if kind not in allowed_kinds and not (kind == "RAW_BAR_CLOSE" and phase_id == "CONTINUOUS"):
        _fail("PHASE_PRICE_KIND_INVALID", location)
    amount = _decimal(price["price"], f"{location}.price", positive=True)
    raw_amount = _decimal(price["raw_value"], f"{location}.raw_value", positive=True)
    if price["price_basis"] != "RAW" or amount != raw_amount:
        _fail("PHASE_PRICE_RAW_IDENTITY_INVALID", location)
    if amount * 100 != (amount * 100).to_integral_value():
        _fail("PHASE_PRICE_TICK_INVALID", location)
    _identifier(price["source_id"], f"{location}.source_id")
    source_as_of = _instant(price["source_as_of"], f"{location}.source_as_of")
    quote_time = _instant(price["source_quote_time"], f"{location}.source_quote_time")
    available = _instant(price["available_at"], f"{location}.available_at")
    if source_as_of < quote_time or available < source_as_of:
        _fail("PHASE_PRICE_TIME_INVALID", location)
    reference_date = _date(price["reference_date"], f"{location}.reference_date")
    target = _date(target_date, f"{location}.target_date")
    if kind == PriceKind.PREVIOUS_CLOSE.value:
        if reference_date >= target:
            _fail("PHASE_PRICE_REFERENCE_DATE_INVALID", location)
    elif reference_date != target:
        _fail("PHASE_PRICE_REFERENCE_DATE_INVALID", location)
    expected_semantics = {
        PriceKind.BEST_BID.value: "CURRENT_BEST_BID",
        PriceKind.BEST_ASK.value: "CURRENT_BEST_ASK",
        PriceKind.RECENT_TRADE.value: "LATEST_TRADE_AS_OF",
        "RAW_BAR_CLOSE": "RAW_BAR_CLOSE",
    }.get(kind)
    semantics = price["snapshot_semantics"]
    if expected_semantics is not None and semantics != expected_semantics:
        _fail("PHASE_PRICE_SNAPSHOT_SEMANTICS_INVALID", location)
    if expected_semantics is None and semantics is not None and type(semantics) is not str:
        _fail("PHASE_PRICE_SNAPSHOT_SEMANTICS_INVALID", location)
    if price["valid_until"] is not None and _instant(price["valid_until"], f"{location}.valid_until") <= quote_time:
        _fail("PHASE_PRICE_EXPIRY_INVALID", location)
    return price


def _validate_volume_dto_shape(value: Any, record_id: str, location: str) -> dict[str, Any]:
    volume = _exact_object(value, _VOLUME_KEYS, location)
    quantity = _strict_int(volume["quantity"], f"{location}.quantity", minimum=1)
    raw_value = _text(volume["raw_value"], f"{location}.raw_value")
    if not raw_value.isascii() or not raw_value.isdigit() or str(int(raw_value)) != raw_value:
        _fail("PHASE_VOLUME_RAW_VALUE_INVALID", location)
    if volume["unit"] != "SHARE":
        _fail("PHASE_VOLUME_UNIT_INVALID", location)
    scope = _text(volume["scope_kind"], f"{location}.scope_kind")
    if scope not in _ALLOWED_VOLUME_SCOPES - {"NONE"}:
        _fail("PHASE_VOLUME_SCOPE_MISMATCH", location)
    if _identifier(volume["source_record_id"], f"{location}.source_record_id") != record_id:
        _fail("PHASE_VOLUME_RECORD_MISMATCH", location)
    source_as_of = _instant(volume["source_as_of"], f"{location}.source_as_of")
    available = _instant(volume["available_at"], f"{location}.available_at")
    if available < source_as_of:
        _fail("PHASE_VOLUME_TIME_INVALID", location)
    scope_start = _instant(volume["scope_start"], f"{location}.scope_start") if volume["scope_start"] is not None else None
    scope_end = _instant(volume["scope_end"], f"{location}.scope_end") if volume["scope_end"] is not None else None
    if (scope_start is None) != (scope_end is None) or (scope_start is not None and scope_start >= scope_end):
        _fail("PHASE_VOLUME_SCOPE_INTERVAL_INVALID", location)
    counter = volume["counter"]
    if scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
        item = _exact_object(counter, _COUNTER_KEYS, f"{location}.counter")
        _identifier(item["session_id"], f"{location}.counter.session_id")
        _identifier(item["previous_observation_id"], f"{location}.counter.previous_observation_id")
        _identifier(item["previous_revision_id"], f"{location}.counter.previous_revision_id")
        previous_value = _strict_int(item["previous_raw_value"], f"{location}.counter.previous_raw_value")
        _digest(item["previous_raw_payload_sha256"], f"{location}.counter.previous_raw_payload_sha256")
        previous_as_of = _instant(item["previous_source_as_of"], f"{location}.counter.previous_source_as_of")
        previous_published = _instant(item["previous_publisher_available_at"], f"{location}.counter.previous_publisher_available_at")
        previous_acquired = _instant(item["previous_acquired_at"], f"{location}.counter.previous_acquired_at")
        if quantity != int(raw_value) - previous_value or quantity <= 0:
            _fail("PHASE_COUNTER_DELTA_INVALID", f"{location}.counter")
        if previous_published > previous_as_of or previous_as_of > previous_acquired:
            _fail("PHASE_COUNTER_CHAIN_INVALID", f"{location}.counter")
    elif counter is not None or quantity != int(raw_value):
        _fail("PHASE_VOLUME_RAW_VALUE_INVALID", location)
    return volume


def _validate_coverage_dto_shape(value: Any, location: str) -> None:
    coverage = _exact_object(value, _COVERAGE_KEYS, location)
    start = _instant(coverage["coverage_start"], f"{location}.coverage_start")
    end = _instant(coverage["coverage_end"], f"{location}.coverage_end")
    if start >= end or type(coverage["complete"]) is not bool or coverage["complete"] is not True:
        _fail("PHASE_COVERAGE_UNCLOSED", location)
    _strict_int(coverage["page_count"], f"{location}.page_count", minimum=1)
    _digest(coverage["cursor_chain_sha256"], f"{location}.cursor_chain_sha256")
    through = _instant(coverage["revision_ledger_through"], f"{location}.revision_ledger_through")
    _instant(coverage["publisher_available_at"], f"{location}.publisher_available_at")
    if through < end:
        _fail("PHASE_COVERAGE_REVISION_INVALID", location)


def _validate_event_dto_shape(value: Any, instrument_id: str, target_date: str, phase_id: str, record_id: str) -> None:
    event = _exact_object(value, _EVENT_KEYS, "evidence.event")
    event_at = _instant(event["event_at"], "evidence.event.event_at")
    if event_at.astimezone(_SHANGHAI).date().isoformat() != target_date:
        _fail("PHASE_EVENT_DATE_MISMATCH", "evidence.event.event_at")
    interval_start = _instant(event["interval_start"], "evidence.event.interval_start") if event["interval_start"] is not None else None
    interval_end = _instant(event["interval_end"], "evidence.event.interval_end") if event["interval_end"] is not None else None
    price = _validate_price_dto_shape(event["price_evidence"], instrument_id, target_date, phase_id, "evidence.event.price_evidence")
    volume = _validate_volume_dto_shape(event["volume_evidence"], record_id, "evidence.event.volume_evidence")
    status = event["status_at_15_00"]
    if status is not None:
        _validate_security_dto_shape(status, instrument_id, target_date, "evidence.event.status_at_15_00")
    if phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
        expected_time = time(9, 25) if phase_id == "OPEN_AUCTION" else time(15, 0)
        expected_kind = PriceKind.OPEN_AUCTION_MATCH.value if phase_id == "OPEN_AUCTION" else PriceKind.CLOSE_AUCTION_MATCH.value
        if (
            interval_start is not None or interval_end is not None
            or event_at.astimezone(_SHANGHAI).time().replace(tzinfo=None) != expected_time
            or price["kind"] != expected_kind
            or _instant(price["source_quote_time"], "price.source_quote_time") != event_at
            or volume["scope_kind"] != "AUCTION_TOTAL_SHARE"
            or volume["scope_start"] is not None or volume["scope_end"] is not None
            or status is not None
        ):
            _fail("PHASE_AUCTION_EVENT_INVALID", "evidence.event")
    elif phase_id == "CONTINUOUS":
        if (
            interval_start is None or interval_end is None
            or interval_end - interval_start != timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
            or event_at != interval_end
            or price["kind"] != "RAW_BAR_CLOSE"
            or price["snapshot_semantics"] != "RAW_BAR_CLOSE"
            or _instant(price["source_quote_time"], "price.source_quote_time") != interval_end
            or volume["scope_kind"] != "NONOVERLAP_60S_SHARE"
            or _instant(volume["scope_start"], "volume.scope_start") != interval_start
            or _instant(volume["scope_end"], "volume.scope_end") != interval_end
            or status is not None
        ):
            _fail("PHASE_CONTINUOUS_EVENT_INVALID", "evidence.event")
    elif phase_id == "FIXED_PRICE_MATCH":
        if (
            interval_start is None or interval_end is None or event_at != interval_end
            or interval_start.astimezone(_SHANGHAI).date().isoformat() != target_date
            or interval_end.astimezone(_SHANGHAI).date().isoformat() != target_date
            or interval_start.astimezone(_SHANGHAI).time().replace(tzinfo=None) < time(15, 5)
            or interval_end.astimezone(_SHANGHAI).time().replace(tzinfo=None) > time(15, 30)
            or price["kind"] != PriceKind.OFFICIAL_CLOSE.value
            or volume["scope_kind"] not in _FIXED_VOLUME_SCOPES
            or _instant(volume["scope_start"], "volume.scope_start") != interval_start
            or _instant(volume["scope_end"], "volume.scope_end") != interval_end
            or status is None
        ):
            _fail("PHASE_FIXED_EVENT_INVALID", "evidence.event")
    else:
        _fail("PHASE_EVENT_PHASE_INVALID", "evidence.event")


def _validate_evidence_dto_shape(value: dict[str, Any]) -> None:
    evidence = _exact_object(value, _EVIDENCE_KEYS, "evidence")
    outcome = _text(evidence["outcome"], "evidence.outcome")
    if evidence["schema_id"] != PHASE_EVIDENCE_SCHEMA or outcome not in {"PRESENT", "NO_EVENT"}:
        _fail("PHASE_EVIDENCE_SCHEMA_INVALID", "evidence")
    _identifier(evidence["provider_id"], "evidence.provider_id")
    _identifier(evidence["provider_contract_id"], "evidence.provider_contract_id")
    _identifier(evidence["issuer_id"], "evidence.issuer_id")
    exchange = _text(evidence["exchange"], "evidence.exchange")
    if exchange not in {item[0] for item in _EXCHANGE_INSTRUMENT_PREFIXES}:
        _fail("PHASE_EXCHANGE_INVALID", "evidence.exchange")
    instrument = _text(evidence["instrument_id"], "evidence.instrument_id")
    canonical = canonical_instrument_identity(instrument)
    if canonical != instrument or _phase_exchange_for_instrument(canonical) is None:
        _fail("PHASE_INSTRUMENT_INVALID", "evidence.instrument_id")
    if exchange != _phase_exchange_for_instrument(canonical):
        _fail("PHASE_EXCHANGE_MISMATCH", "evidence.exchange")
    target_date = _date(evidence["target_date"], "evidence.target_date").isoformat()
    phase_id = _text(evidence["phase_id"], "evidence.phase_id")
    if phase_id not in _PHASE_SPEC:
        _fail("PHASE_REQUEST_PHASE_INVALID", "evidence.phase_id")
    if exchange == "BSE" and _PHASE_SPEC[phase_id]["order_kind"] != "LIMIT":
        _fail("PHASE_EXCHANGE_PHASE_UNSUPPORTED", "evidence.phase_id")
    _digest(evidence["request_digest"], "evidence.request_digest")
    record_id = _identifier(evidence["source_record_id"], "evidence.source_record_id")
    _identifier(evidence["source_revision_id"], "evidence.source_revision_id")
    if evidence["source_revision_parent_sha256"] is not None:
        _digest(evidence["source_revision_parent_sha256"], "evidence.source_revision_parent_sha256")
    _digest(evidence["raw_payload_sha256"], "evidence.raw_payload_sha256")
    source_as_of = _instant(evidence["source_as_of"], "evidence.source_as_of")
    publisher_available = _instant(evidence["publisher_available_at"], "evidence.publisher_available_at")
    acquired = _instant(evidence["acquired_at"], "evidence.acquired_at")
    available = _instant(evidence["available_at"], "evidence.available_at")
    if publisher_available > source_as_of or source_as_of > acquired or available < publisher_available or available > acquired:
        _fail("PHASE_SOURCE_TIME_INVALID", "evidence")
    _identifier(evidence["rights_evidence_id"], "evidence.rights_evidence_id")
    refs = _validate_refs(evidence["source_evidence_refs"], "evidence.source_evidence_refs")
    if evidence["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_RIGHTS_REFERENCE_MISMATCH", "evidence.rights_evidence_id")
    if evidence["outcome"] == "PRESENT":
        if evidence["coverage"] is not None:
            _fail("PHASE_EVIDENCE_SHAPE_INVALID", "evidence.coverage")
        _validate_event_dto_shape(evidence["event"], canonical, target_date, phase_id, record_id)
    else:
        if evidence["event"] is not None:
            _fail("PHASE_EVIDENCE_SHAPE_INVALID", "evidence.event")
        _validate_coverage_dto_shape(evidence["coverage"], "evidence.coverage")


def _validate_baseline_dto_shape(value: dict[str, Any]) -> None:
    baseline = _exact_object(value, _BASELINE_KEYS, "baseline")
    if baseline["schema_id"] != PHASE_BASELINE_SCHEMA or baseline["outcome"] != "BASELINE_ONLY":
        _fail("PHASE_BASELINE_SCHEMA_INVALID", "baseline")
    for name in ("provider_id", "provider_contract_id", "issuer_id", "session_id", "source_record_id", "source_revision_id"):
        _identifier(baseline[name], f"baseline.{name}")
    exchange = _text(baseline["exchange"], "baseline.exchange")
    if baseline["phase_id"] != "FIXED_PRICE_MATCH" or exchange not in {"SSE", "SZSE"}:
        _fail("PHASE_BASELINE_SCOPE_INVALID", "baseline.phase_id")
    instrument = _text(baseline["instrument_id"], "baseline.instrument_id")
    canonical = canonical_instrument_identity(instrument)
    if canonical != instrument or (baseline["exchange"] == "SSE") != canonical.startswith("CN.SH."):
        _fail("PHASE_BASELINE_SCOPE_INVALID", "baseline.instrument_id")
    _date(baseline["target_date"], "baseline.target_date")
    _digest(baseline["request_digest"], "baseline.request_digest")
    if baseline["source_revision_parent_sha256"] is not None:
        _digest(baseline["source_revision_parent_sha256"], "baseline.source_revision_parent_sha256")
    _digest(baseline["raw_payload_sha256"], "baseline.raw_payload_sha256")
    source_as_of = _instant(baseline["source_as_of"], "baseline.source_as_of")
    published = _instant(baseline["publisher_available_at"], "baseline.publisher_available_at")
    acquired = _instant(baseline["acquired_at"], "baseline.acquired_at")
    available = _instant(baseline["available_at"], "baseline.available_at")
    if published > source_as_of or source_as_of > acquired or available < published or available > acquired:
        _fail("PHASE_SOURCE_TIME_INVALID", "baseline")
    _strict_int(baseline["cumulative_shares"], "baseline.cumulative_shares")
    if baseline["unit"] != "SHARE":
        _fail("PHASE_VOLUME_UNIT_INVALID", "baseline.unit")
    _identifier(baseline["rights_evidence_id"], "baseline.rights_evidence_id")
    refs = _validate_refs(baseline["source_evidence_refs"], "baseline.source_evidence_refs")
    if baseline["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_RIGHTS_REFERENCE_MISMATCH", "baseline.rights_evidence_id")


def _validate_price_evidence(
    value: Any,
    request: PhaseEvidenceRequest,
    acquired_at: datetime,
    location: str,
) -> dict[str, Any]:
    price = _exact_object(value, _PRICE_KEYS, location)
    instrument_id = _text(price["instrument_id"], f"{location}.instrument_id")
    if canonical_instrument_identity(instrument_id) != request.instrument_id:
        _fail("PHASE_PRICE_INSTRUMENT_MISMATCH", location)
    if price["target_date"] != request.target_date:
        _fail("PHASE_PRICE_DATE_MISMATCH", location)
    kind = _text(price["kind"], f"{location}.kind")
    if kind not in {item.value for item in PriceKind} and not (
        kind == "RAW_BAR_CLOSE" and request.phase_id == "CONTINUOUS"
    ):
        _fail("PHASE_PRICE_KIND_INVALID", location)
    value_decimal = _decimal(price["price"], f"{location}.price", positive=True)
    raw_value = _decimal(price["raw_value"], f"{location}.raw_value", positive=True)
    if price["price_basis"] != "RAW" or value_decimal != raw_value:
        _fail("PHASE_PRICE_RAW_IDENTITY_INVALID", location)
    if value_decimal * 100 != (value_decimal * 100).to_integral_value():
        _fail("PHASE_PRICE_TICK_INVALID", location)
    _identifier(price["source_id"], f"{location}.source_id")
    source_as_of = _instant(price["source_as_of"], f"{location}.source_as_of")
    quote_time = _instant(price["source_quote_time"], f"{location}.source_quote_time")
    available = _instant(price["available_at"], f"{location}.available_at")
    if source_as_of < quote_time or available < source_as_of:
        _fail("PHASE_PRICE_TIME_INVALID", location)
    if available > acquired_at:
        _fail("PHASE_PRICE_NOT_YET_ACQUIRED", location)
    if available > _instant(request.knowledge_cutoff, "request.knowledge_cutoff"):
        _fail("PHASE_PRICE_NOT_AVAILABLE_BY_CUTOFF", location)
    reference_date = price["reference_date"]
    if kind == PriceKind.PREVIOUS_CLOSE.value:
        if _date(reference_date, f"{location}.reference_date") >= _date(request.target_date, "request.target_date"):
            _fail("PHASE_PRICE_REFERENCE_DATE_INVALID", location)
    elif reference_date != request.target_date:
        _fail("PHASE_PRICE_REFERENCE_DATE_INVALID", location)
    semantics = price["snapshot_semantics"]
    expected_semantics = {
        PriceKind.BEST_BID.value: "CURRENT_BEST_BID",
        PriceKind.BEST_ASK.value: "CURRENT_BEST_ASK",
        PriceKind.RECENT_TRADE.value: "LATEST_TRADE_AS_OF",
        "RAW_BAR_CLOSE": "RAW_BAR_CLOSE",
    }.get(kind)
    if expected_semantics is not None and semantics != expected_semantics:
        _fail("PHASE_PRICE_SNAPSHOT_SEMANTICS_INVALID", location)
    if expected_semantics is None and semantics is not None and type(semantics) is not str:
        _fail("PHASE_PRICE_SNAPSHOT_SEMANTICS_INVALID", location)
    valid_until = price["valid_until"]
    if valid_until is not None:
        expiry = _instant(valid_until, f"{location}.valid_until")
        if expiry <= quote_time:
            _fail("PHASE_PRICE_EXPIRY_INVALID", location)
    normalized = dict(price)
    normalized["instrument_id"] = canonical_instrument_identity(instrument_id)
    normalized["price"] = format(value_decimal, "f")
    normalized["raw_value"] = format(raw_value, "f")
    normalized["source_as_of"] = _instant_text(source_as_of)
    normalized["source_quote_time"] = _instant_text(quote_time)
    normalized["available_at"] = _instant_text(available)
    normalized["valid_until"] = _instant_text(_instant(valid_until, f"{location}.valid_until")) if valid_until is not None else None
    return normalized


def _validate_volume_evidence(
    value: Any,
    request: PhaseEvidenceRequest,
    outer_record_id: str,
    current_acquired_at: datetime,
    location: str,
) -> dict[str, Any]:
    volume = _exact_object(value, _VOLUME_KEYS, location)
    quantity = _strict_int(volume["quantity"], f"{location}.quantity", minimum=1)
    _text(volume["raw_value"], f"{location}.raw_value")
    if not volume["raw_value"].isascii() or not volume["raw_value"].isdigit():
        _fail("PHASE_VOLUME_RAW_VALUE_INVALID", location)
    if volume["unit"] != "SHARE":
        _fail("PHASE_VOLUME_UNIT_INVALID", location)
    scope = _text(volume["scope_kind"], f"{location}.scope_kind")
    if scope != request.required_volume_scope:
        _fail("PHASE_VOLUME_SCOPE_MISMATCH", location)
    _identifier(volume["source_record_id"], f"{location}.source_record_id")
    if volume["source_record_id"] != outer_record_id:
        _fail("PHASE_VOLUME_RECORD_MISMATCH", location)
    source_as_of = _instant(volume["source_as_of"], f"{location}.source_as_of")
    available = _instant(volume["available_at"], f"{location}.available_at")
    if (
        available < source_as_of
        or source_as_of > current_acquired_at
        or available > current_acquired_at
        or available > _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    ):
        _fail("PHASE_VOLUME_TIME_INVALID", location)
    scope_start = _instant(volume["scope_start"], f"{location}.scope_start") if volume["scope_start"] is not None else None
    scope_end = _instant(volume["scope_end"], f"{location}.scope_end") if volume["scope_end"] is not None else None
    if (scope_start is None) != (scope_end is None) or (scope_start is not None and scope_start >= scope_end):
        _fail("PHASE_VOLUME_SCOPE_INTERVAL_INVALID", location)
    counter = volume["counter"]
    normalized_counter = None
    if scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
        item = _exact_object(counter, _COUNTER_KEYS, f"{location}.counter")
        _identifier(item["session_id"], f"{location}.counter.session_id")
        _identifier(item["previous_observation_id"], f"{location}.counter.previous_observation_id")
        _identifier(item["previous_revision_id"], f"{location}.counter.previous_revision_id")
        previous_value = _strict_int(item["previous_raw_value"], f"{location}.counter.previous_raw_value")
        _digest(item["previous_raw_payload_sha256"], f"{location}.counter.previous_raw_payload_sha256")
        previous_as_of = _instant(item["previous_source_as_of"], f"{location}.counter.previous_source_as_of")
        previous_published = _instant(item["previous_publisher_available_at"], f"{location}.counter.previous_publisher_available_at")
        previous_acquired = _instant(item["previous_acquired_at"], f"{location}.counter.previous_acquired_at")
        current_value = int(volume["raw_value"])
        if str(current_value) != volume["raw_value"]:
            _fail("PHASE_VOLUME_RAW_VALUE_INVALID", location)
        if quantity != current_value - previous_value or quantity <= 0:
            _fail("PHASE_COUNTER_DELTA_INVALID", f"{location}.counter")
        if (
            previous_as_of >= source_as_of
            or previous_published > previous_as_of
            or previous_as_of > previous_acquired
            or previous_published >= _instant(volume["available_at"], f"{location}.available_at")
            or previous_published > _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
        ):
            _fail("PHASE_COUNTER_CHAIN_INVALID", f"{location}.counter")
        if previous_acquired >= current_acquired_at:
            _fail("PHASE_COUNTER_CHAIN_INVALID", f"{location}.counter")
        if scope_start is None or scope_end is None or _instant(request.accepted_at, "request.accepted_at") >= scope_start:
            _fail("PHASE_COUNTER_ORDER_CUTOFF_INVALID", f"{location}.counter")
        normalized_counter = dict(item)
        normalized_counter["previous_source_as_of"] = _instant_text(previous_as_of)
        normalized_counter["previous_publisher_available_at"] = _instant_text(previous_published)
        normalized_counter["previous_acquired_at"] = _instant_text(previous_acquired)
    elif counter is not None:
        _fail("PHASE_COUNTER_UNEXPECTED", f"{location}.counter")
    elif str(quantity) != volume["raw_value"]:
        _fail("PHASE_VOLUME_RAW_VALUE_INVALID", location)
    normalized = dict(volume)
    normalized["scope_start"] = _instant_text(scope_start) if scope_start else None
    normalized["scope_end"] = _instant_text(scope_end) if scope_end else None
    normalized["source_as_of"] = _instant_text(source_as_of)
    normalized["available_at"] = _instant_text(available)
    normalized["counter"] = normalized_counter
    return normalized


def _validate_status_at_close(value: Any, request: PhaseEvidenceRequest, location: str) -> dict[str, Any]:
    status = _exact_object(value, _SECURITY_KEYS, location)
    canonical = canonical_instrument_identity(status["instrument_id"])
    if canonical != request.instrument_id or status["target_date"] != request.target_date:
        _fail("PHASE_CLOSE_STATUS_BINDING_INVALID", location)
    status_value = status["status"]
    if type(status_value) is not str or status_value not in {item.value for item in SecurityStatus}:
        _fail("PHASE_CLOSE_STATUS_INVALID", location)
    _identifier(status["status_source_id"], f"{location}.status_source_id")
    status_as_of = _instant(status["status_source_as_of"], f"{location}.status_source_as_of")
    status_available = _instant(status["status_available_at"], f"{location}.status_available_at")
    effective_from = _instant(status["status_effective_from"], f"{location}.status_effective_from")
    effective_until = _instant(status["status_effective_until"], f"{location}.status_effective_until")
    close_time = _instant(request.close_status_time, "request.close_status_time")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    reading = request.requested_at
    low, high = reading.lower.astimezone(_UTC), reading.upper.astimezone(_UTC)
    if status_available < status_as_of or status_available > cutoff:
        _fail("PHASE_CLOSE_STATUS_NOT_AVAILABLE", location)
    if effective_from > close_time or close_time >= effective_until or low < effective_from or high >= effective_until:
        _fail("PHASE_CLOSE_STATUS_INTERVAL_INVALID", location)
    optional_times = (
        "listing_source_as_of", "listing_available_at", "listing_effective_at",
        "listing_calendar_source_as_of", "listing_calendar_available_at",
        "listing_calendar_effective_from", "listing_calendar_effective_until",
    )
    for name in optional_times:
        if status[name] is not None:
            _instant(status[name], f"{location}.{name}")
    for name in ("listing_date",):
        if status[name] is not None:
            _date(status[name], f"{location}.{name}")
    for name in ("listing_source_id", "listing_calendar_id", "listing_calendar_source_id", "reported_status"):
        if status[name] is not None:
            _text(status[name], f"{location}.{name}")
    if status["listing_trading_days"] is not None:
        _strict_int(status["listing_trading_days"], f"{location}.listing_trading_days", minimum=0)
    normalized = dict(status)
    normalized["instrument_id"] = canonical
    normalized["status_source_as_of"] = _instant_text(status_as_of)
    normalized["status_available_at"] = _instant_text(status_available)
    normalized["status_effective_from"] = _instant_text(effective_from)
    normalized["status_effective_until"] = _instant_text(effective_until)
    for name in optional_times:
        if status[name] is not None:
            normalized[name] = _instant_text(_instant(status[name], f"{location}.{name}"))
    return normalized


def _validate_coverage(value: Any, request: PhaseEvidenceRequest, location: str) -> dict[str, Any]:
    coverage = _exact_object(value, _COVERAGE_KEYS, location)
    start = _instant(coverage["coverage_start"], f"{location}.coverage_start")
    end = _instant(coverage["coverage_end"], f"{location}.coverage_end")
    if start != _instant(request.query_window_start, "request.query_window_start") or end != _instant(request.query_window_end, "request.query_window_end"):
        _fail("PHASE_COVERAGE_SCOPE_MISMATCH", location)
    if type(coverage["complete"]) is not bool or coverage["complete"] is not True:
        _fail("PHASE_COVERAGE_UNCLOSED", location)
    _strict_int(coverage["page_count"], f"{location}.page_count", minimum=1)
    _digest(coverage["cursor_chain_sha256"], f"{location}.cursor_chain_sha256")
    through = _instant(coverage["revision_ledger_through"], f"{location}.revision_ledger_through")
    published = _instant(coverage["publisher_available_at"], f"{location}.publisher_available_at")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    if through < end or through > cutoff or published > cutoff:
        _fail("PHASE_COVERAGE_REVISION_INVALID", location)
    normalized = dict(coverage)
    normalized["coverage_start"] = _instant_text(start)
    normalized["coverage_end"] = _instant_text(end)
    normalized["revision_ledger_through"] = _instant_text(through)
    normalized["publisher_available_at"] = _instant_text(published)
    return normalized


def _validate_evidence_common(
    value: Any,
    request: PhaseEvidenceRequest,
    provider_contract: PhaseEvidenceProviderContract,
    *,
    refs: dict[str, Any],
    request_digest: str,
    pre_receipt: DisclosureEvidenceReceipt,
    post_receipt: DisclosureEvidenceReceipt,
) -> dict[str, Any]:
    evidence = _exact_object(value, _EVIDENCE_KEYS, "evidence")
    contract = _validate_provider_contract(provider_contract)
    spec = _PHASE_SPEC.get(request.phase_id)
    if (
        spec is None
        or contract.evidence_schema_id != spec["evidence_schema_id"]
        or contract.source_evidence_contract_id != spec["source_evidence_contract_id"]
        or request.phase_id not in contract.phase_ids
        or request.exchange not in contract.exchanges
        or request.required_volume_scope not in contract.volume_semantics
    ):
        _fail("PHASE_PROVIDER_SCOPE_MISMATCH", "provider_contract")
    if evidence["schema_id"] != PHASE_EVIDENCE_SCHEMA or evidence["outcome"] not in {"PRESENT", "NO_EVENT"}:
        _fail("PHASE_EVIDENCE_SCHEMA_INVALID", "evidence")
    if evidence["provider_id"] != contract.provider_id or evidence["provider_contract_id"] != contract.provider_contract_id:
        _fail("PHASE_PROVIDER_BINDING_MISMATCH", "evidence.provider_contract_id")
    issuer_id = _identifier(evidence["issuer_id"], "evidence.issuer_id")
    if evidence["exchange"] != request.exchange or evidence["exchange"] not in contract.exchanges:
        _fail("PHASE_EXCHANGE_MISMATCH", "evidence.exchange")
    instrument = _text(evidence["instrument_id"], "evidence.instrument_id")
    canonical_instrument = canonical_instrument_identity(instrument)
    if canonical_instrument != request.instrument_id:
        _fail("PHASE_INSTRUMENT_MISMATCH", "evidence.instrument_id")
    if evidence["target_date"] != request.target_date or evidence["phase_id"] != request.phase_id:
        _fail("PHASE_REQUEST_SCOPE_MISMATCH", "evidence")
    if evidence["phase_id"] not in contract.phase_ids:
        _fail("PHASE_PROVIDER_SCOPE_MISMATCH", "evidence.phase_id")
    if evidence["request_digest"] != request_digest:
        _fail("PHASE_REQUEST_DIGEST_MISMATCH", "evidence.request_digest")
    record_id = _identifier(evidence["source_record_id"], "evidence.source_record_id")
    _identifier(evidence["source_revision_id"], "evidence.source_revision_id")
    parent = evidence["source_revision_parent_sha256"]
    if parent is not None:
        _digest(parent, "evidence.source_revision_parent_sha256")
    _digest(evidence["raw_payload_sha256"], "evidence.raw_payload_sha256")
    source_as_of = _instant(evidence["source_as_of"], "evidence.source_as_of")
    publisher_available = _instant(evidence["publisher_available_at"], "evidence.publisher_available_at")
    acquired = _instant(evidence["acquired_at"], "evidence.acquired_at")
    available = _instant(evidence["available_at"], "evidence.available_at")
    cutoff = _instant(request.knowledge_cutoff, "request.knowledge_cutoff")
    if publisher_available > cutoff or available > cutoff:
        _fail("PHASE_REVISION_NOT_AVAILABLE_BY_CUTOFF", "evidence.publisher_available_at")
    if source_as_of > acquired or publisher_available > source_as_of or available < publisher_available:
        _fail("PHASE_SOURCE_TIME_INVALID", "evidence.source_as_of")
    if available > acquired:
        _fail("PHASE_SOURCE_TIME_INVALID", "evidence.available_at")
    refs = _validate_refs(evidence["source_evidence_refs"], "evidence.source_evidence_refs")
    if evidence["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_RIGHTS_REFERENCE_MISMATCH", "evidence.rights_evidence_id")
    if refs["acquisition_pre_ref"] != pre_receipt.reference or refs["acquisition_post_ref"] != post_receipt.reference:
        _fail("PHASE_ACQUISITION_RECEIPT_MISMATCH", "evidence.source_evidence_refs")
    pre_lower, pre_upper, _ = _validate_acquisition_receipt(
        pre_receipt, provider_contract_id=contract.provider_contract_id,
        expected_ref=refs["acquisition_pre_ref"], request_digest=request_digest,
        location="evidence.acquisition_pre",
    )
    post_lower, post_upper, _ = _validate_acquisition_receipt(
        post_receipt, provider_contract_id=contract.provider_contract_id,
        expected_ref=refs["acquisition_post_ref"], request_digest=request_digest,
        location="evidence.acquisition_post",
    )
    if post_lower < pre_lower or post_upper < pre_upper:
        _fail("PHASE_ACQUISITION_CLOCK_ROLLBACK", "evidence.acquisition")
    if acquired != post_upper:
        _fail("PHASE_ACQUIRED_AT_MISMATCH", "evidence.acquired_at")
    if evidence["outcome"] == "PRESENT":
        if evidence["coverage"] is not None:
            _fail("PHASE_EVIDENCE_SHAPE_INVALID", "evidence.coverage")
        event = _validate_event(evidence["event"], request, record_id, acquired)
        coverage = None
    else:
        if evidence["event"] is not None:
            _fail("PHASE_EVIDENCE_SHAPE_INVALID", "evidence.event")
        coverage = _validate_coverage(evidence["coverage"], request, "evidence.coverage")
        event = None
    return {
        **evidence,
        "issuer_id": issuer_id,
        "instrument_id": canonical_instrument,
        "source_as_of": _instant_text(source_as_of),
        "publisher_available_at": _instant_text(publisher_available),
        "acquired_at": _instant_text(acquired),
        "available_at": _instant_text(available),
        "source_evidence_refs": refs,
        "event": event,
        "coverage": coverage,
    }


def _validate_event(value: Any, request: PhaseEvidenceRequest, record_id: str, acquired_at: datetime) -> dict[str, Any]:
    event = _exact_object(value, _EVENT_KEYS, "evidence.event")
    phase = request.phase_id
    event_at = _instant(event["event_at"], "evidence.event.event_at")
    if event_at.astimezone(_SHANGHAI).date().isoformat() != request.target_date:
        _fail("PHASE_EVENT_DATE_MISMATCH", "evidence.event.event_at")
    interval_start = _instant(event["interval_start"], "evidence.event.interval_start") if event["interval_start"] is not None else None
    interval_end = _instant(event["interval_end"], "evidence.event.interval_end") if event["interval_end"] is not None else None
    price = _validate_price_evidence(
        event["price_evidence"], request, acquired_at,
        "evidence.event.price_evidence",
    )
    volume = _validate_volume_evidence(
        event["volume_evidence"], request, record_id, acquired_at,
        "evidence.event.volume_evidence",
    )
    status = event["status_at_15_00"]
    if phase in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
        required_time = time(9, 25) if phase == "OPEN_AUCTION" else time(15, 0)
        if interval_start is not None or interval_end is not None or event_at.astimezone(_SHANGHAI).time().replace(tzinfo=None) != required_time:
            _fail("PHASE_AUCTION_EVENT_TIME_INVALID", "evidence.event")
        expected_kind = PriceKind.OPEN_AUCTION_MATCH.value if phase == "OPEN_AUCTION" else PriceKind.CLOSE_AUCTION_MATCH.value
        if (
            _instant(request.accepted_at, "request.accepted_at") >= event_at
            or
            event_at < _instant(request.query_window_start, "request.query_window_start")
            or event_at > _instant(request.query_window_end, "request.query_window_end")
            or
            price["kind"] != expected_kind
            or price["source_quote_time"] != _instant_text(event_at)
            or volume["scope_kind"] != "AUCTION_TOTAL_SHARE"
            or volume["scope_start"] is not None
            or volume["scope_end"] is not None
            or status is not None
        ):
            _fail("PHASE_AUCTION_EVENT_INVALID", "evidence.event")
    elif phase == "CONTINUOUS":
        if interval_start is None or interval_end is None or interval_end - interval_start != timedelta(seconds=60) or event_at != interval_end:
            _fail("PHASE_CONTINUOUS_INTERVAL_INVALID", "evidence.event")
        start = _instant(request.query_window_start, "request.query_window_start")
        end = _instant(request.query_window_end, "request.query_window_end")
        if interval_start < start or interval_end > end:
            _fail("PHASE_CONTINUOUS_SCOPE_INVALID", "evidence.event")
        if volume["scope_kind"] != "NONOVERLAP_60S_SHARE" or volume["scope_start"] != _instant_text(interval_start) or volume["scope_end"] != _instant_text(interval_end) or status is not None:
            _fail("PHASE_CONTINUOUS_VOLUME_INVALID", "evidence.event")
        if price["source_quote_time"] != _instant_text(interval_end):
            _fail("PHASE_CONTINUOUS_PRICE_TIME_INVALID", "evidence.event.price_evidence")
        try:
            validate_continuous_minute_bar(
                target_date=request.target_date,
                bar_start=interval_start,
                bar_end=interval_end,
                occurred_at=event_at,
                source_quote_time=price["source_quote_time"],
                available_at=volume["available_at"],
                accepted_at=request.accepted_at,
                freeze_at=request.phase_opportunity_end_at,
                phase_contract_id=PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
                rule_version=PAPER_CONTINUOUS_BAR_RULE_VERSION,
                volume_unit=volume["unit"],
                price_basis=price["price_basis"],
                timestamp_basis="END",
                interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
            )
        except Exception as exc:
            raise PhaseEvidenceError("PHASE_CONTINUOUS_BAR_CONTRACT_INVALID", "evidence.event") from exc
    elif phase == "FIXED_PRICE_MATCH":
        if interval_start is None or interval_end is None or event_at != interval_end:
            _fail("PHASE_FIXED_INTERVAL_INVALID", "evidence.event")
        start_cn = interval_start.astimezone(_SHANGHAI)
        end_cn = interval_end.astimezone(_SHANGHAI)
        if start_cn.date().isoformat() != request.target_date or end_cn.date().isoformat() != request.target_date or start_cn.time().replace(tzinfo=None) < time(15, 5) or end_cn.time().replace(tzinfo=None) > time(15, 30):
            _fail("PHASE_FIXED_WINDOW_INVALID", "evidence.event")
        if (
            interval_start < _instant(request.query_window_start, "request.query_window_start")
            or interval_end > _instant(request.query_window_end, "request.query_window_end")
        ):
            _fail("PHASE_FIXED_SCOPE_INVALID", "evidence.event")
        if _instant(request.accepted_at, "request.accepted_at") >= interval_start:
            _fail("PHASE_FIXED_ORDER_ACCEPTANCE_INVALID", "evidence.event")
        if price["kind"] != PriceKind.OFFICIAL_CLOSE.value or volume["scope_kind"] not in _FIXED_VOLUME_SCOPES:
            _fail("PHASE_FIXED_EVIDENCE_INVALID", "evidence.event")
        if price["source_quote_time"] != _instant_text(_instant(request.close_status_time, "request.close_status_time")):
            _fail("PHASE_FIXED_CLOSE_PRICE_TIME_INVALID", "evidence.event.price_evidence")
        if volume["scope_start"] != _instant_text(interval_start) or volume["scope_end"] != _instant_text(interval_end):
            _fail("PHASE_FIXED_VOLUME_SCOPE_INVALID", "evidence.event")
        status = _validate_status_at_close(status, request, "evidence.event.status_at_15_00")
        if status["status"] == SecurityStatus.UNKNOWN.value:
            _fail("PHASE_CLOSE_STATUS_UNKNOWN", "evidence.event.status_at_15_00")
    else:
        _fail("PHASE_EVENT_UNSUPPORTED", "evidence.event")
    if interval_start is not None:
        interval_start = interval_start.astimezone(_UTC)
    if interval_end is not None:
        interval_end = interval_end.astimezone(_UTC)
    return {
        "event_at": _instant_text(event_at),
        "interval_start": _instant_text(interval_start) if interval_start else None,
        "interval_end": _instant_text(interval_end) if interval_end else None,
        "price_evidence": price,
        "volume_evidence": volume,
        "status_at_15_00": status,
    }


def validate_phase_evidence(
    value: Mapping[str, object], *,
    request: PhaseEvidenceRequest,
    provider_contract: PhaseEvidenceProviderContract,
    pre_receipt: DisclosureEvidenceReceipt,
    post_receipt: DisclosureEvidenceReceipt,
) -> CanonicalPhaseEvidence:
    """Validate the exact event/coverage envelope; result stays UNQUALIFIED.

    This pure parser does not invoke descriptive reader callbacks. A future
    audited production issuer must re-read bytes, rights, revisions, and
    physical observations through its module-owned catalog before issuing a
    capability. That catalog is EMPTY in this slice.
    """
    request_digest = _request_digest(request)
    if type(value) is not dict:
        _fail("PHASE_EVIDENCE_INVALID", "evidence")
    _canonical(value, "evidence")
    contract = _validate_provider_contract(provider_contract)
    if (
        request.phase_id not in contract.phase_ids
        or request.exchange not in contract.exchanges
        or request.required_volume_scope not in contract.volume_semantics
    ):
        _fail("PHASE_PROVIDER_SCOPE_MISMATCH", "provider_contract")
    normalized = _validate_evidence_common(
        value, request, contract, refs={}, request_digest=request_digest,
        pre_receipt=pre_receipt, post_receipt=post_receipt,
    )
    encoded = _canonical(normalized, "evidence")
    return CanonicalPhaseEvidence(encoded, _sha(encoded), request_digest, "UNQUALIFIED")


def validate_phase_counter_baseline(
    value: Mapping[str, object], *,
    request: PhaseEvidenceRequest,
    provider_contract: PhaseEvidenceProviderContract,
) -> CanonicalPhaseCounterBaseline:
    """Parse a first cumulative count without manufacturing an event or cap."""
    request_digest = _request_digest(request)
    if type(value) is not dict:
        _fail("PHASE_BASELINE_INVALID", "baseline")
    _canonical(value, "baseline")
    baseline = _exact_object(value, _BASELINE_KEYS, "baseline")
    contract = _validate_provider_contract(provider_contract)
    if baseline["schema_id"] != PHASE_BASELINE_SCHEMA or baseline["outcome"] != "BASELINE_ONLY":
        _fail("PHASE_BASELINE_SCHEMA_INVALID", "baseline")
    if baseline["provider_id"] != contract.provider_id or baseline["provider_contract_id"] != contract.provider_contract_id:
        _fail("PHASE_PROVIDER_BINDING_MISMATCH", "baseline.provider_contract_id")
    if request.phase_id != "FIXED_PRICE_MATCH" or request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
        _fail("PHASE_BASELINE_SCOPE_INVALID", "baseline.phase_id")
    if (
        contract.evidence_schema_id != PHASE_EVIDENCE_SCHEMA
        or contract.source_evidence_contract_id != PHASE_CONTRACT_ID
        or request.phase_id not in contract.phase_ids
        or request.exchange not in contract.exchanges
        or request.required_volume_scope not in contract.volume_semantics
    ):
        _fail("PHASE_PROVIDER_SCOPE_MISMATCH", "provider_contract")
    _identifier(baseline["issuer_id"], "baseline.issuer_id")
    if baseline["exchange"] != request.exchange or baseline["instrument_id"] != request.instrument_id or baseline["target_date"] != request.target_date or baseline["phase_id"] != request.phase_id:
        _fail("PHASE_REQUEST_SCOPE_MISMATCH", "baseline")
    if baseline["phase_id"] not in contract.phase_ids or baseline["exchange"] not in contract.exchanges:
        _fail("PHASE_PROVIDER_SCOPE_MISMATCH", "baseline")
    if baseline["request_digest"] != request_digest:
        _fail("PHASE_REQUEST_DIGEST_MISMATCH", "baseline.request_digest")
    _identifier(baseline["session_id"], "baseline.session_id")
    _identifier(baseline["source_record_id"], "baseline.source_record_id")
    _identifier(baseline["source_revision_id"], "baseline.source_revision_id")
    if baseline["source_revision_parent_sha256"] is not None:
        _digest(baseline["source_revision_parent_sha256"], "baseline.source_revision_parent_sha256")
    _digest(baseline["raw_payload_sha256"], "baseline.raw_payload_sha256")
    source_as_of = _instant(baseline["source_as_of"], "baseline.source_as_of")
    published = _instant(baseline["publisher_available_at"], "baseline.publisher_available_at")
    acquired = _instant(baseline["acquired_at"], "baseline.acquired_at")
    available = _instant(baseline["available_at"], "baseline.available_at")
    if published > _instant(request.knowledge_cutoff, "request.knowledge_cutoff") or available > _instant(request.knowledge_cutoff, "request.knowledge_cutoff"):
        _fail("PHASE_REVISION_NOT_AVAILABLE_BY_CUTOFF", "baseline.publisher_available_at")
    if published > source_as_of or source_as_of > acquired or available < published:
        _fail("PHASE_SOURCE_TIME_INVALID", "baseline.source_as_of")
    if available > acquired:
        _fail("PHASE_SOURCE_TIME_INVALID", "baseline.available_at")
    if baseline["unit"] != "SHARE":
        _fail("PHASE_VOLUME_UNIT_INVALID", "baseline.unit")
    _strict_int(baseline["cumulative_shares"], "baseline.cumulative_shares")
    refs = _validate_refs(baseline["source_evidence_refs"], "baseline.source_evidence_refs")
    if baseline["rights_evidence_id"] != refs["rights_ref"]:
        _fail("PHASE_RIGHTS_REFERENCE_MISMATCH", "baseline.rights_evidence_id")
    normalized = {
        **baseline,
        "source_as_of": _instant_text(source_as_of),
        "publisher_available_at": _instant_text(published),
        "acquired_at": _instant_text(acquired),
        "available_at": _instant_text(available),
        "source_evidence_refs": refs,
    }
    encoded = _canonical(normalized, "baseline")
    return CanonicalPhaseCounterBaseline(encoded, _sha(encoded), request_digest, "UNQUALIFIED")


def validate_phase_counter_chain_link(
    current_request: PhaseEvidenceRequest,
    current_evidence: CanonicalPhaseEvidence,
    previous_request: PhaseEvidenceRequest,
    previous_baseline: CanonicalPhaseCounterBaseline,
    *,
    provider_contract: PhaseEvidenceProviderContract,
) -> CanonicalPhaseCounterChainLink:
    """Check the explicit /1 predecessor fields without granting qualification.

    This proves only internal DTO adjacency. It cannot authenticate raw source
    bytes, rights, record/revision history, complete coverage, or source-owner
    provenance; its result is permanently UNQUALIFIED.
    """
    if (
        type(current_request) is not PhaseEvidenceRequest
        or type(previous_request) is not PhaseEvidenceRequest
        or type(current_evidence) is not CanonicalPhaseEvidence
        or type(previous_baseline) is not CanonicalPhaseCounterBaseline
        or type(provider_contract) is not PhaseEvidenceProviderContract
    ):
        _fail("PHASE_COUNTER_CHAIN_INPUT_TYPE_INVALID", "counter_chain")
    current_digest = _request_digest(current_request)
    previous_digest = _request_digest(previous_request)
    evidence = current_evidence.as_dict()
    baseline = previous_baseline.as_dict()
    contract = _validate_provider_contract(provider_contract)
    if (
        current_request.phase_id != "FIXED_PRICE_MATCH"
        or previous_request.phase_id != "FIXED_PRICE_MATCH"
        or current_request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        or previous_request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
    ):
        _fail("PHASE_COUNTER_CHAIN_SCOPE_INVALID", "counter_chain")
    if (
        current_request.exchange != previous_request.exchange
        or current_request.instrument_id != previous_request.instrument_id
        or current_request.target_date != previous_request.target_date
        or current_request.order_id != previous_request.order_id
        or current_request.execution_policy_digest != previous_request.execution_policy_digest
        or current_request.order_kind != previous_request.order_kind
        or current_request.event_model != previous_request.event_model
        or current_request.accepted_at != previous_request.accepted_at
        or current_request.phase_opportunity_end_at != previous_request.phase_opportunity_end_at
        or current_request.close_status_time != previous_request.close_status_time
        or current_request.query_window_start != previous_request.query_window_start
        or current_request.required_volume_scope != previous_request.required_volume_scope
        or current_request.exchange not in contract.exchanges
        or current_request.phase_id not in contract.phase_ids
        or current_request.required_volume_scope not in contract.volume_semantics
    ):
        _fail("PHASE_COUNTER_CHAIN_SCOPE_INVALID", "counter_chain")
    if current_evidence.request_digest != current_digest or previous_baseline.request_digest != previous_digest:
        _fail("PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", "counter_chain")
    if (
        evidence["schema_id"] != PHASE_EVIDENCE_SCHEMA
        or evidence["outcome"] != "PRESENT"
        or evidence["provider_id"] != contract.provider_id
        or evidence["provider_contract_id"] != contract.provider_contract_id
        or evidence["request_digest"] != current_digest
        or baseline["schema_id"] != PHASE_BASELINE_SCHEMA
        or baseline["outcome"] != "BASELINE_ONLY"
        or baseline["provider_id"] != contract.provider_id
        or baseline["provider_contract_id"] != contract.provider_contract_id
        or baseline["request_digest"] != previous_digest
    ):
        _fail("PHASE_COUNTER_CHAIN_BINDING_MISMATCH", "counter_chain")
    for value in (evidence, baseline):
        if (
            value["exchange"] != current_request.exchange
            or value["instrument_id"] != current_request.instrument_id
            or value["target_date"] != current_request.target_date
            or value["phase_id"] != "FIXED_PRICE_MATCH"
        ):
            _fail("PHASE_COUNTER_CHAIN_SCOPE_INVALID", "counter_chain")
    if (
        evidence["issuer_id"] != baseline["issuer_id"]
        or baseline["unit"] != "SHARE"
        or evidence["event"] is None
        or type(evidence["event"]) is not dict
    ):
        _fail("PHASE_COUNTER_CHAIN_BINDING_MISMATCH", "counter_chain")

    event = evidence["event"]
    volume = event.get("volume_evidence")
    if type(volume) is not dict or volume.get("scope_kind") != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
        _fail("PHASE_COUNTER_CHAIN_SCOPE_INVALID", "counter_chain.event.volume_evidence")
    counter = volume.get("counter")
    if type(counter) is not dict:
        _fail("PHASE_COUNTER_CHAIN_PREDECESSOR_MISMATCH", "counter_chain.counter")
    previous_value = baseline["cumulative_shares"]
    try:
        current_value = int(volume["raw_value"])
    except (KeyError, TypeError, ValueError):
        _fail("PHASE_COUNTER_CHAIN_CURRENT_VALUE_INVALID", "counter_chain.current_value")
    interval_start = event.get("interval_start")
    interval_end = event.get("interval_end")
    expected_previous = {
        "session_id": baseline["session_id"],
        "previous_observation_id": baseline["source_record_id"],
        "previous_revision_id": baseline["source_revision_id"],
        "previous_raw_value": previous_value,
        "previous_raw_payload_sha256": baseline["raw_payload_sha256"],
        "previous_source_as_of": baseline["source_as_of"],
        "previous_publisher_available_at": baseline["publisher_available_at"],
        "previous_acquired_at": baseline["acquired_at"],
    }
    if any(counter.get(key) != expected for key, expected in expected_previous.items()):
        _fail("PHASE_COUNTER_CHAIN_PREDECESSOR_MISMATCH", "counter_chain.counter")
    if (
        volume.get("unit") != "SHARE"
        or volume.get("source_record_id") != evidence["source_record_id"]
        or volume.get("raw_value") != str(current_value)
        or volume.get("quantity") != current_value - previous_value
        or current_value <= previous_value
    ):
        _fail("PHASE_COUNTER_CHAIN_DELTA_INVALID", "counter_chain.current_value")
    if (
        interval_start != baseline["source_as_of"]
        or interval_end != volume.get("source_as_of")
        or event.get("event_at") != interval_end
        or interval_start is None
        or interval_end is None
        or _instant(interval_start, "counter_chain.interval_start")
            >= _instant(interval_end, "counter_chain.interval_end")
        or _instant(previous_request.knowledge_cutoff, "previous_request.knowledge_cutoff")
            > _instant(current_request.knowledge_cutoff, "request.knowledge_cutoff")
        or _instant(previous_request.query_window_end, "previous_request.query_window_end")
            > _instant(current_request.query_window_end, "request.query_window_end")
        or not (
            _instant(previous_request.query_window_start, "previous_request.query_window_start")
            <= _instant(baseline["source_as_of"], "counter_chain.previous_source_as_of")
            <= _instant(previous_request.query_window_end, "previous_request.query_window_end")
        )
        or not (
            _instant(current_request.query_window_start, "request.query_window_start")
            <= _instant(volume.get("source_as_of"), "counter_chain.current_source_as_of")
            <= _instant(current_request.query_window_end, "request.query_window_end")
        )
        or _instant(baseline["available_at"], "counter_chain.baseline_available_at")
            > _instant(current_request.knowledge_cutoff, "request.knowledge_cutoff")
        or _instant(evidence["available_at"], "counter_chain.current_available_at")
            > _instant(current_request.knowledge_cutoff, "request.knowledge_cutoff")
    ):
        _fail("PHASE_COUNTER_CHAIN_WINDOW_MISMATCH", "counter_chain.interval")

    facts = {
        "schema_id": PHASE_COUNTER_CHAIN_LINK_SCHEMA,
        "request_digest": current_digest,
        "previous_request_digest": previous_digest,
        "evidence_digest": current_evidence.evidence_digest,
        "baseline_digest": previous_baseline.baseline_digest,
        "provider_contract_id": contract.provider_contract_id,
        "issuer_id": evidence["issuer_id"],
        "exchange": current_request.exchange,
        "instrument_id": current_request.instrument_id,
        "target_date": current_request.target_date,
        "phase_id": "FIXED_PRICE_MATCH",
        "session_id": baseline["session_id"],
        "previous_source_record_id": baseline["source_record_id"],
        "previous_source_revision_id": baseline["source_revision_id"],
        "previous_raw_value": previous_value,
        "previous_raw_payload_sha256": baseline["raw_payload_sha256"],
        "previous_source_as_of": baseline["source_as_of"],
        "current_source_record_id": evidence["source_record_id"],
        "current_source_revision_id": evidence["source_revision_id"],
        "current_source_revision_parent_sha256": evidence["source_revision_parent_sha256"],
        "current_raw_value": volume["raw_value"],
        "current_raw_payload_sha256": evidence["raw_payload_sha256"],
        "current_source_as_of": volume["source_as_of"],
        "physical_interval_start": interval_start,
        "physical_interval_end": interval_end,
        "quantity": volume["quantity"],
    }
    encoded = _canonical(facts, "counter_chain_link")
    return CanonicalPhaseCounterChainLink(
        encoded, _sha(encoded), current_digest, previous_digest,
        current_evidence.evidence_digest, previous_baseline.baseline_digest,
    )


def validate_phase_counter_chain_owner_read(
    owner_read: PhaseCounterChainOwnerRead,
    *,
    request: PhaseEvidenceRequest,
    provider_contract: PhaseEvidenceProviderContract,
) -> CanonicalPhaseCounterChainLink:
    """Validate an owner-read DTO's explicit link; never qualify its claims."""
    if type(owner_read) is not PhaseCounterChainOwnerRead:
        _fail("PHASE_COUNTER_CHAIN_OWNER_READ_TYPE_INVALID", "owner_read")
    if type(request) is not PhaseEvidenceRequest or type(provider_contract) is not PhaseEvidenceProviderContract:
        _fail("PHASE_COUNTER_CHAIN_INPUT_TYPE_INVALID", "owner_read")
    if owner_read.status != "PRESENT":
        _fail("PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT", "owner_read.status")
    if owner_read.request_digest != _request_digest(request):
        _fail("PHASE_COUNTER_CHAIN_REQUEST_MISMATCH", "owner_read.request_digest")
    if (
        owner_read.current_evidence is None
        or owner_read.previous_request is None
        or owner_read.previous_baseline is None
    ):
        _fail("PHASE_COUNTER_CHAIN_OWNER_READ_SHAPE_INVALID", "owner_read")
    return validate_phase_counter_chain_link(
        request, owner_read.current_evidence,
        owner_read.previous_request, owner_read.previous_baseline,
        provider_contract=provider_contract,
    )


def _registry_phase_counter_chain_digest(
    owner_read: PhaseCounterChainOwnerRead,
    link: CanonicalPhaseCounterChainLink,
    *,
    provider_contract_id: str,
    evidence_class: str,
    owner_state: _PhaseEvidenceOwnerState,
    snapshot_receipt_digest: str,
    archive_schema_id: str | None = None,
    archive_sequence: int | None = None,
    archive_digest: str | None = None,
    archive_pair_digest: str | None = None,
) -> str:
    """Hash the owner's counter receipt and the registry-validated link."""
    if (
        type(owner_read) is not PhaseCounterChainOwnerRead
        or owner_read.status != "PRESENT"
        or type(link) is not CanonicalPhaseCounterChainLink
        or link.qualification != "UNQUALIFIED"
        or type(owner_state) is not _PhaseEvidenceOwnerState
        or evidence_class not in {"SOURCE", "CONTROLLED"}
    ):
        _fail("PHASE_COUNTER_CHAIN_OWNER_READ_INVALID", "counter_chain.digest")
    _digest(snapshot_receipt_digest, "counter_chain.snapshot_receipt_digest")
    archive_fields = (archive_schema_id, archive_sequence, archive_digest, archive_pair_digest)
    if all(value is None for value in archive_fields):
        pass
    elif (
        archive_schema_id != "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1"
        or type(archive_sequence) is not int
        or archive_sequence < 1
    ):
        _fail("PHASE_COUNTER_CHAIN_ARCHIVE_RECEIPT_INVALID", "counter_chain.archive_receipt")
    else:
        _digest(archive_digest, "counter_chain.archive_digest")
        _digest(archive_pair_digest, "counter_chain.archive_pair_digest")
    facts = {
        "schema_id": "AQN-PAPER-PHASE-COUNTER-CHAIN-REGISTRY/4",
        "evidence_class": evidence_class,
        "provider_contract_id": provider_contract_id,
        "request_digest": owner_read.request_digest,
        "previous_request_digest": link.previous_request_digest,
        "evidence_digest": link.evidence_digest,
        "baseline_digest": link.baseline_digest,
        "owner_counter_chain_digest": owner_read.counter_chain_digest,
        "validated_link_digest": link.counter_chain_digest,
        "atomic_snapshot_receipt_digest": snapshot_receipt_digest,
        "source_archive_schema_id": archive_schema_id,
        "source_archive_sequence": archive_sequence,
        "source_archive_digest": archive_digest,
        "source_archive_pair_digest": archive_pair_digest,
        "rights_receipt_digest": owner_read.rights_receipt_digest,
        "coverage_digest": owner_read.coverage_digest,
        "generation_scope": owner_read.generation_scope,
        "source_generation": owner_read.source_generation,
        "rights_generation": owner_read.rights_generation,
        "revocation_generation": owner_read.revocation_generation,
        "owner_generation": owner_state.owner_generation,
        "configuration_digest": owner_state.configuration_digest,
        "resource_binding_digest": owner_state.resource_binding_digest,
        "source_use_rights_digest": owner_state.source_use_rights_digest,
        "source_context_digest": owner_state.source_context_digest,
        "clock_binding_digest": owner_state.clock_binding_digest,
        "valid_from": owner_state.valid_from,
        "valid_until": owner_state.valid_until,
    }
    return _sha(_canonical(facts, "registry_counter_chain"))


def _evidence_dict(evidence: CanonicalPhaseEvidence) -> dict[str, Any]:
    if type(evidence) is not CanonicalPhaseEvidence:
        _fail("PHASE_EVIDENCE_TYPE_INVALID", "evidence")
    return evidence.as_dict()


def _physical_identity(value: Mapping[str, Any]) -> tuple[str, ...]:
    event = value.get("event")
    if type(event) is not dict:
        _fail("PHASE_PHYSICAL_EVENT_INVALID", "event")
    instrument = canonical_instrument_identity(value.get("instrument_id"))
    if type(instrument) is not str or not instrument:
        _fail("PHASE_PHYSICAL_INSTRUMENT_INVALID", "instrument_id")
    phase = value.get("phase_id")
    target = value.get("target_date")
    if phase in {"OPEN_AUCTION", "CLOSE_AUCTION"}:
        moment = _instant(event.get("event_at"), "event.event_at")
        return (instrument, target, phase, _instant_text(moment))
    start, end = event.get("interval_start"), event.get("interval_end")
    if start is None or end is None:
        _fail("PHASE_PHYSICAL_INTERVAL_INVALID", "event")
    return (instrument, target, phase, _instant_text(_instant(start, "event.interval_start")), _instant_text(_instant(end, "event.interval_end")))


def canonical_phase_physical_identity(evidence: CanonicalPhaseEvidence) -> tuple[str, ...]:
    """Return provider/alias/revision-independent physical event identity."""
    return _physical_identity(_evidence_dict(evidence))


def _physical_facts_digest(value: Mapping[str, Any]) -> str:
    event = value.get("event")
    if type(event) is not dict:
        _fail("PHASE_PHYSICAL_EVENT_INVALID", "event")
    price = event.get("price_evidence")
    volume = event.get("volume_evidence")
    if type(price) is not dict or type(volume) is not dict:
        _fail("PHASE_PHYSICAL_EVENT_INVALID", "event")
    status = event.get("status_at_15_00")
    status_facts = None
    if type(status) is dict:
        status_facts = {
            "status": status.get("status"),
            "effective_from": status.get("status_effective_from"),
            "effective_until": status.get("status_effective_until"),
        }
    facts = {
        "instrument_id": canonical_instrument_identity(value.get("instrument_id")),
        "target_date": value.get("target_date"),
        "phase_id": value.get("phase_id"),
        "event_at": _instant_text(_instant(event["event_at"], "event.event_at")),
        "interval_start": _instant_text(_instant(event["interval_start"], "event.interval_start")) if event["interval_start"] is not None else None,
        "interval_end": _instant_text(_instant(event["interval_end"], "event.interval_end")) if event["interval_end"] is not None else None,
        "price": {"kind": price.get("kind"), "value": price.get("price"), "reference_date": price.get("reference_date"), "basis": price.get("price_basis")},
        "volume": {"quantity": volume.get("quantity"), "unit": volume.get("unit"), "scope_kind": volume.get("scope_kind"), "scope_start": volume.get("scope_start"), "scope_end": volume.get("scope_end")},
        "status_at_15_00": status_facts,
    }
    return _sha(_canonical(facts, "physical_facts"))


def _controlled_observation_set_for_tests(
    *, instrument_id: str, target_date: str, phase_id: str,
    observations: tuple[CanonicalPhaseEvidence, ...], complete: bool,
    reader_revision_digest: str, _test_token: object,
) -> PhasePhysicalObservationSet:
    if _test_token is not _CONTROLLED_TEST_TOKEN:
        _fail("PHASE_CONTROLLED_TEST_TOKEN_REQUIRED", "test_only")
    return PhasePhysicalObservationSet(
        instrument_id=instrument_id, target_date=target_date, phase_id=phase_id,
        observations=observations, complete=complete,
        reader_revision_digest=reader_revision_digest, _token=_PHYSICAL_SET_TOKEN,
    )


def validate_phase_physical_overlap(
    candidate: CanonicalPhaseEvidence,
    observations: PhasePhysicalObservationSet,
) -> PhasePhysicalScopeDecision:
    candidate_value = _evidence_dict(candidate)
    identity = _physical_identity(candidate_value)
    if type(observations) is not PhasePhysicalObservationSet or observations._token is not _PHYSICAL_SET_TOKEN or observations.complete is not True:
        return PhasePhysicalScopeDecision("OBSERVATION_SET_INCOMPLETE", identity, None)
    if observations.instrument_id != identity[0] or observations.target_date != identity[1] or observations.phase_id != identity[2]:
        return PhasePhysicalScopeDecision("OBSERVATION_SET_INCOMPLETE", identity, None)
    candidate_digest = _physical_facts_digest(candidate_value)
    candidate_event = candidate_value["event"]
    candidate_interval = None
    if candidate_event["interval_start"] is not None:
        candidate_interval = (
            _instant(candidate_event["interval_start"], "candidate.interval_start"),
            _instant(candidate_event["interval_end"], "candidate.interval_end"),
        )
    for existing in observations.observations:
        existing_value = _evidence_dict(existing)
        existing_identity = _physical_identity(existing_value)
        if existing_identity[:3] != identity[:3]:
            continue
        existing_digest = _physical_facts_digest(existing_value)
        if existing_identity == identity:
            decision = "IDEMPOTENT" if existing_digest == candidate_digest else "FACT_CONFLICT"
            return PhasePhysicalScopeDecision(decision, identity, existing_digest)
        existing_event = existing_value["event"]
        if candidate_interval is not None and existing_event["interval_start"] is not None:
            existing_interval = (
                _instant(existing_event["interval_start"], "existing.interval_start"),
                _instant(existing_event["interval_end"], "existing.interval_end"),
            )
            if candidate_interval[0] < existing_interval[1] and existing_interval[0] < candidate_interval[1]:
                return PhasePhysicalScopeDecision("OVERLAP_REJECTED", identity, existing_digest)
    return PhasePhysicalScopeDecision("NEW", identity, None)


@dataclass(frozen=True)
class _ControlledPhaseValidation:
    status: str
    evidence: CanonicalPhaseEvidence | None
    baseline: CanonicalPhaseCounterBaseline | None
    capability: object | None
    code: str
    qualification: str = "CONTROLLED"


@dataclass(frozen=True)
class _ControlledPhaseCapability:
    provider_contract_id: str
    request_digest: str
    evidence_digest: str
    _token: object

    def __post_init__(self) -> None:
        if self._token is not _CONTROLLED_CAPABILITY_TOKEN:
            _fail("PHASE_CONTROLLED_CAPABILITY_PRIVATE", "test_only")


def _controlled_validate_phase_evidence_for_tests(
    value: Mapping[str, object] | None,
    *,
    registry: PhaseEvidenceProviderRegistry,
    provider_contract_id: str,
    request: PhaseEvidenceRequest,
    pre_receipt: DisclosureEvidenceReceipt,
    post_receipt: DisclosureEvidenceReceipt,
    readings: tuple[ClockReading, ClockReading],
    trusted_clock_verifier: Callable[[ClockReading], object],
    _test_token: object,
) -> _ControlledPhaseValidation:
    """Private CONTROLLED-only flow to exercise schema checks without trust.

    The returned test capability is a different type and is never accepted by
    the public registry. This function is intentionally absent from __all__.
    """
    if _test_token is not _CONTROLLED_TEST_TOKEN:
        _fail("PHASE_CONTROLLED_TEST_TOKEN_REQUIRED", "test_only")
    if type(registry) is not PhaseEvidenceProviderRegistry or type(readings) is not tuple or len(readings) != 2:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    contract = next((row for row in registry.contracts if row.provider_contract_id == provider_contract_id), None)
    if contract is None or type(contract) is not PhaseEvidenceProviderContract:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_PROVIDER_NOT_READY")
    adapter = contract.adapter
    if type(adapter) is not contract.adapter_type:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_ADAPTER_TYPE_INVALID")
    if not callable(trusted_clock_verifier):
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_CLOCK_READER_INVALID")
    pre, post = readings
    if type(pre) is not ClockReading or type(post) is not ClockReading:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_CLOCK_READING_INVALID")
    try:
        if trusted_clock_verifier(pre) is not True or trusted_clock_verifier(post) is not True:
            return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_TRUSTED_CLOCK_REQUIRED")
    except Exception:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_TRUSTED_CLOCK_REQUIRED")
    if pre.lower > post.lower or pre.upper > post.upper:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_ACQUISITION_CLOCK_ROLLBACK")
    try:
        adapter.assert_phase_source_rights(request, pre)
    except Exception:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_RIGHTS_NOT_READY")
    try:
        adapter.phase_source_contract()
    except Exception:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_SOURCE_CONTRACT_NOT_READY")
    try:
        result = adapter.query_phase_evidence(request) if value is None else value
    except Exception:
        return _ControlledPhaseValidation("ERROR", None, None, None, "PHASE_QUERY_ERROR")
    try:
        adapter.assert_phase_source_rights(request, post)
    except Exception:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_RIGHTS_REVOKED_AFTER_QUERY")
    if result is None:
        return _ControlledPhaseValidation("UNKNOWN", None, None, None, "PHASE_QUERY_UNKNOWN")
    try:
        evidence = validate_phase_evidence(
            result, request=request, provider_contract=contract,
            pre_receipt=pre_receipt, post_receipt=post_receipt,
        )
    except PhaseEvidenceError as exc:
        return _ControlledPhaseValidation("UNKNOWN", None, None, None, exc.code)
    try:
        source_set = contract.read_evidence(request)
    except Exception:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_READY")
    if type(source_set) is not dict:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_READY")
    expected_reader_keys = {"schema_id", "instrument_id", "target_date", "phase_id", "complete", "reader_revision_digest", "observation_refs"}
    if set(source_set) != expected_reader_keys or source_set.get("schema_id") != PHYSICAL_OBSERVATIONS_SCHEMA:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_READY")
    try:
        refs = _sorted_ids(source_set["observation_refs"], "reader.observation_refs", allow_empty=True)
        _digest(source_set["reader_revision_digest"], "reader.reader_revision_digest")
    except PhaseEvidenceError:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_READY")
    evidence_value = evidence.as_dict()
    if source_set["complete"] is not True or source_set["instrument_id"] != request.instrument_id or source_set["target_date"] != request.target_date or source_set["phase_id"] != request.phase_id:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_READY")
    evidence_ref = evidence_value["source_evidence_refs"]["raw_artifact_ref"]
    if evidence_ref not in refs:
        return _ControlledPhaseValidation("NOT_READY", None, None, None, "PHASE_OBSERVATION_SET_NOT_CLOSED")
    # This is a controlled schema exercise, not an audited re-read. Never turn
    # the fake reader's closure assertion into the product capability type.
    cap = _ControlledPhaseCapability(contract.provider_contract_id, request.request_digest, evidence.evidence_digest, _CONTROLLED_CAPABILITY_TOKEN)
    return _ControlledPhaseValidation(evidence_value["outcome"], evidence, None, cap, "CONTROLLED_ONLY")


def _controlled_phase_selection_registry_for_tests(
    contract: PhaseEvidenceProviderContract,
    *,
    owner_identity: object,
    preflight: Callable[[PhaseOrderSelectionPreparationRequest], _PhaseSelectionOwnerState],
    revalidate: Callable[[PhaseOrderSelectionPreparationRequest, PhaseOrderSelectionRequest, PhaseOrderSelectionContext, _PhaseSelectionOwnerState], _PhaseSelectionOwnerState],
    revoke: Callable[[QualifiedPhaseOrderSelectionCapability], None],
    _test_token: object,
) -> PhaseEvidenceProviderRegistry:
    """Create an isolated owner-bound registry for CONTROLLED unit tests.

    The private registry identity is never the production sentinel and its
    capabilities cannot be accepted by an audited production registry.
    """
    if _test_token is not _CONTROLLED_TEST_TOKEN:
        _fail("PHASE_CONTROLLED_TEST_TOKEN_REQUIRED", "test_only")
    if type(contract) is not PhaseEvidenceProviderContract:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    owner = _PhaseSelectionOwnerBinding(
        provider_contract=contract,
        owner_identity=owner_identity,
        preflight=preflight,
        revalidate=revalidate,
        revoke=revoke,
        _token=_CONTROLLED_TEST_TOKEN,
    )
    entry = _PhaseSelectionCatalogEntry(
        provider_contract=contract,
        owner=owner,
        _token=_CONTROLLED_TEST_TOKEN,
    )
    registry = PhaseEvidenceProviderRegistry((contract,))
    registry._is_controlled_selection_registry = True
    registry._selection_entry = entry
    registry._owner_entry = owner
    return registry


def _controlled_phase_evidence_registry_for_tests(
    contract: PhaseEvidenceProviderContract,
    *,
    acquisition_authority: DisclosureProviderContract,
    owner_identity: object,
    source_clock: Callable[[], ClockReading],
    preflight: Callable[[PhaseEvidenceRequest], _PhaseEvidenceOwnerState],
    preflight_terminal: Callable[[PhaseOrderTerminalEvidenceRequest], _PhaseEvidenceOwnerState] | None = None,
    preflight_terminal_v2: Callable[[PhaseOrderTerminalEvidenceRequestV2], _PhaseEvidenceOwnerState] | None = None,
    validate_source: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation],
    validate_terminal_source: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, Mapping[str, object], bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None = None,
    validate_terminal_source_v2: Callable[[PhaseOrderTerminalEvidenceRequestV2, CanonicalPhaseOrderTerminalEvidenceV2, bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceSourceValidation] | None = None,
    revalidate: Callable[[PhaseEvidenceRequest, CanonicalPhaseEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState],
    revalidate_counter_chain: Callable[[PhaseEvidenceRequest, PhaseCounterChainOwnerRead, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
    revalidate_counter_chain_snapshot: Callable[[PhaseEvidenceRequest, PhaseCounterChainOwnerRead, object, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
    counter_chain_commit_fence: Callable[..., object] | None = None,
    revalidate_terminal: Callable[[PhaseOrderTerminalEvidenceRequest, CanonicalPhaseOrderTerminalEvidence, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
    revalidate_terminal_v2: Callable[[PhaseOrderTerminalEvidenceRequestV2, CanonicalPhaseOrderTerminalEvidenceV2, bytes, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt, _PhaseEvidenceOwnerState], _PhaseEvidenceOwnerState] | None = None,
    revoke: Callable[[QualifiedPhaseEvidenceCapability], None],
    inspect_runtime_capability: Callable[..., PhaseRuntimeCapabilityStatus] | None = None,
    preflight_valuation: Callable | None = None,
    read_valuation: Callable | None = None,
    revalidate_valuation: Callable | None = None,
    preflight_close_auction_valuation: Callable | None = None,
    read_close_auction_valuation: Callable | None = None,
    revalidate_close_auction_valuation: Callable | None = None,
    _test_token: object,
) -> PhaseEvidenceProviderRegistry:
    """Build an isolated CONTROLLED registry for original `/1` lifecycle tests.

    The returned Registry has a unique non-production identity and is not
    reachable through the immutable audited catalog.
    """
    if _test_token is not _CONTROLLED_TEST_TOKEN:
        _fail("PHASE_CONTROLLED_TEST_TOKEN_REQUIRED", "test_only")
    if type(contract) is not PhaseEvidenceProviderContract:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    owner = _PhaseEvidenceOwnerBinding(
        provider_contract=contract,
        acquisition_authority=acquisition_authority,
        owner_identity=owner_identity,
        source_clock=source_clock,
        preflight=preflight,
        preflight_terminal=preflight_terminal,
        preflight_terminal_v2=preflight_terminal_v2,
        validate_source=validate_source,
        validate_terminal_source=validate_terminal_source,
        validate_terminal_source_v2=validate_terminal_source_v2,
        revalidate=revalidate,
        revalidate_counter_chain=revalidate_counter_chain,
        revalidate_counter_chain_snapshot=revalidate_counter_chain_snapshot,
        counter_chain_commit_fence=counter_chain_commit_fence,
        revalidate_terminal=revalidate_terminal,
        revalidate_terminal_v2=revalidate_terminal_v2,
        revoke=revoke,
        inspect_runtime_capability=inspect_runtime_capability,
        preflight_valuation=preflight_valuation,
        read_valuation=read_valuation,
        revalidate_valuation=revalidate_valuation,
        preflight_close_auction_valuation=preflight_close_auction_valuation,
        read_close_auction_valuation=read_close_auction_valuation,
        revalidate_close_auction_valuation=revalidate_close_auction_valuation,
        _token=_CONTROLLED_TEST_TOKEN,
    )
    entry = _PhaseSelectionCatalogEntry(
        provider_contract=contract,
        evidence_owner=owner,
        _token=_CONTROLLED_TEST_TOKEN,
    )
    registry = PhaseEvidenceProviderRegistry((contract,))
    registry._is_controlled_evidence_registry = True
    registry._evidence_entry = entry
    registry._owner_entry = owner
    return registry


def _controlled_phase_evidence_owner_state_for_tests(**values: Any) -> _PhaseEvidenceOwnerState:
    """Construct static owner snapshots only for isolated CONTROLLED cases."""
    if "_token" in values:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    return _PhaseEvidenceOwnerState(**values, _token=_CONTROLLED_TEST_TOKEN)


def _controlled_phase_evidence_source_validation_for_tests(**values: Any) -> _PhaseEvidenceSourceValidation:
    """Construct source closure snapshots only for isolated CONTROLLED cases."""
    if "_token" in values:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    return _PhaseEvidenceSourceValidation(**values, _token=_CONTROLLED_TEST_TOKEN)


def _controlled_phase_terminal_source_validation_for_tests(**values: Any) -> _PhaseEvidenceSourceValidation:
    """Construct a terminal source-closure binding only in CONTROLLED cases."""
    if "_token" in values:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    return _PhaseEvidenceSourceValidation(**values, _token=_CONTROLLED_TEST_TOKEN)


def _controlled_phase_selection_owner_state_for_tests(**values: Any) -> _PhaseSelectionOwnerState:
    """Construct owner state only for isolated CONTROLLED lifecycle tests."""
    if "_token" in values:
        _fail("PHASE_CONTROLLED_TEST_INPUT_INVALID", "test_only")
    return _PhaseSelectionOwnerState(**values, _token=_CONTROLLED_TEST_TOKEN)


def _phase_source_new_owner_nonce() -> str:
    try:
        nonce = secrets.token_hex(32)
    except Exception as exc:
        raise PhaseEvidenceError("PHASE_SOURCE_OWNER_NONCE_UNAVAILABLE", "owner") from exc
    if type(nonce) is not str or re.fullmatch(r"[0-9a-f]{64}", nonce) is None:
        _fail("PHASE_SOURCE_OWNER_NONCE_UNAVAILABLE", "owner")
    return nonce


def _phase_source_owner_snapshot_locked(state: object) -> tuple[int, str]:
    if state.nonce is None:
        state.nonce = _phase_source_new_owner_nonce()
    state_digest = _phase_source_state_digest_locked()
    if state.generation is None:
        state.generation = 1
    elif state.last_digest != state_digest:
        state.generation += 1
    state.last_digest = state_digest
    return state.generation, state_digest


def _phase_source_catalog_projection_locked(
    state: object, source_digest: str,
) -> dict[str, object] | None:
    """Project coverage from the same immutable factory used at runtime."""
    try:
        registration = _configured_phase_source_registration_locked(state)
    except PhaseEvidenceError:
        return None
    if registration is None:
        return None
    return {
        "phase_source_provider_contract_ids": [registration.provider_contract_id],
        "phase_source_exchanges": list(registration.exchanges),
        "phase_source_phase_ids": list(registration.phase_ids),
        "owner_source_state_digest": source_digest,
    }


def _configured_phase_source_registration_locked(
    state: object,
) -> _AuditedPhaseSourceFactoryRegistration | None:
    """Select the all-market registration without opening a source or granting use."""
    catalog = state.factory_catalog
    legacy_catalog = state.source_catalog
    mapping_proxy_type = type(MappingProxyType({}))
    if type(catalog) is not mapping_proxy_type or type(legacy_catalog) is not mapping_proxy_type:
        _fail("PHASE_SOURCE_CATALOG_INVALID", "registry.catalog")
    # A static owner could capture another account's archive or lease.
    if legacy_catalog:
        _fail("PHASE_SOURCE_STATIC_OWNER_FORBIDDEN", "registry.catalog")
    if not catalog:
        return None
    if len(catalog) != 1:
        _fail("PHASE_SOURCE_FACTORY_CARDINALITY_UNSUPPORTED", "registry.catalog")
    key, registration = next(iter(catalog.items()))
    if (
        type(registration) is not _AuditedPhaseSourceFactoryRegistration
        or key != registration.provider_contract_id
    ):
        _fail("PHASE_SOURCE_FACTORY_REGISTRATION_INVALID", "registry.catalog")
    if not (
        {"SSE", "SZSE"} <= set(registration.exchanges)
        and set(_PHASE_SPEC) <= set(registration.phase_ids)
    ):
        _fail("PHASE_PROVIDER_NOT_READY", "registry.catalog")
    return registration


@_phase_source_owner_fenced
def inspect_config6_setup_source(
    *, profile_lease: object, account_id: str, minute_contract_ids: tuple[str, ...],
) -> tuple[str, ...]:
    """Read locally verified use rights for the current first-setup scope.

    The audited reader must verify current, retained account/profile-bound rights
    for the exact minute and phase contracts and all-market scope. It may only
    inspect existing local facts. It must not sample a clock, issue a grant,
    construct a provider, or request upstream data.
    """
    registration = _configured_phase_source_registration_locked(_PHASE_SOURCE_OWNER_STATE)
    if registration is None:
        _fail("PHASE_PROVIDER_NOT_READY", "setup_source")
    _identifier(account_id, "setup_source.account_id")
    verifier = registration.read_setup_rights
    if verifier is not None:
        try:
            allowed = verifier(
                profile_lease=profile_lease,
                account_id=account_id,
                universe_mode="ALL_MARKET",
                minute_contract_ids=minute_contract_ids,
                phase_contract_id=registration.provider_contract_id,
                exchanges=registration.exchanges,
                phase_ids=registration.phase_ids,
            )
        except Exception:
            allowed = False
        if allowed is True:
            return registration.exchanges
    _fail("ACCOUNT_CONFIG_MINUTE_SOURCE_RIGHTS_NOT_READY", "setup_source")


def _phase_source_observation_snapshot(observation: object) -> tuple[object, ...]:
    return (
        observation.schema, observation.owner_id, observation.owner_instance_nonce,
        observation.observation_generation, observation.subject_digest,
        observation.source_state_digest, observation.state,
        tuple((item.owner, item.code) for item in observation.blockers),
    )


def _drop_phase_source_observation(
    identity: int, reference: weakref.ReferenceType,
) -> None:
    state = _PHASE_SOURCE_OWNER_STATE
    try:
        with state.lock:
            current = state.observations.get(identity)
            if current is not None and current[0] is reference:
                state.observations.pop(identity, None)
    except Exception:
        state.healthy = False


def admit_candidate(candidate: object, *, subject: object) -> dict[str, object]:
    """Admit one exact CONFIG/6 /2 seed against the original phase catalogs.

    This is a static, side-effect-free projection. It never invokes an audited
    provider factory, source reader, rights callback, clock, or runtime owner.
    The later configured runtime remains responsible for issuing capabilities.
    """
    from aq_next.paper_account_config import (
        CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
        Config6ProspectiveCandidateV2,
        PaperAccountConfigError,
        dispatch_config6_prospective_candidate,
        validate_config6_candidate_admission,
        validate_config6_prospective_subject,
    )

    try:
        verified = dispatch_config6_prospective_candidate(candidate)
        if type(verified) is not Config6ProspectiveCandidateV2:
            raise PaperAccountConfigError(
                "ACCOUNT_CONFIG_PROSPECTIVE_CANDIDATE_INVALID",
            )
        verified_subject = validate_config6_prospective_subject(subject)
        if (
            verified_subject.account_id != verified.account_id
            or verified_subject.initial_cash_minor != verified.initial_cash_minor
            or verified_subject.profile_binding_hash != verified.profile_binding_hash
            or verified_subject.prospective_candidate_digest
            != verified.prospective_candidate_digest
        ):
            raise PaperAccountConfigError("ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID")
    except PaperAccountConfigError as exc:
        raise PhaseEvidenceError("PHASE_SOURCE_CANDIDATE_INVALID", "candidate") from exc

    with _phase_source_owner_lock() as state:
        thread_id = threading.get_ident()
        if state.mutation_depth.get(thread_id, 0):
            _fail("PHASE_SOURCE_OWNER_MUTATION_IN_PROGRESS", "owner.catalog")
        generation, source_digest = _phase_source_owner_snapshot_locked(state)
        source_projection = _phase_source_catalog_projection_locked(
            state, source_digest,
        )
        admissible = source_projection is not None
        code = None if admissible else "PHASE_PROVIDER_NOT_READY"
        result = {
            "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            "owner": "PHASE_SOURCE",
            "state": "ADMISSIBLE" if admissible else "NOT_READY",
            "prospective_candidate_digest": verified.prospective_candidate_digest,
            "owner_generation": generation,
            "revocation_generation": state.revocation_generation,
            "code": code,
            "source_projection": source_projection,
        }
        try:
            return validate_config6_candidate_admission(
                result,
                expected_candidate_digest=verified.prospective_candidate_digest,
                expected_owner="PHASE_SOURCE",
            )
        except PaperAccountConfigError as exc:
            raise PhaseEvidenceError(
                "PHASE_SOURCE_ADMISSION_INVALID", "admission",
            ) from exc


def observe_config6_generation(*, subject: object):
    """Read one exact PHASE_SOURCE catalog snapshot without dispatching owners."""
    from aq_next.paper_account_config import (
        AdmissionBlocker, CONFIG6_OWNER_GENERATION_SCHEMA,
        Config6OwnerGenerationObservation, PaperAccountConfigError,
        validate_config6_owner_generation_observation,
        validate_config6_prospective_subject,
    )

    with _phase_source_owner_lock() as state:
        if state.mutation_depth.get(threading.get_ident(), 0):
            _fail("PHASE_SOURCE_OWNER_MUTATION_IN_PROGRESS", "owner.catalog")
        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise PhaseEvidenceError("PHASE_SOURCE_SUBJECT_INVALID", "subject") from exc
        generation, state_digest = _phase_source_owner_snapshot_locked(state)
        source_projection = _phase_source_catalog_projection_locked(
            state, state_digest,
        )
        ready = source_projection is not None
        blockers = () if ready else (
            AdmissionBlocker("PHASE_SOURCE", "PHASE_PROVIDER_NOT_READY"),
        )
        observation = Config6OwnerGenerationObservation(
            schema=CONFIG6_OWNER_GENERATION_SCHEMA,
            owner_id="PHASE_SOURCE",
            owner_instance_nonce=state.nonce,
            observation_generation=generation,
            subject_digest=verified_subject.prospective_candidate_digest,
            source_state_digest=state_digest,
            state="READY" if ready else "NOT_READY",
            blockers=blockers,
        )
        try:
            validate_config6_owner_generation_observation(
                observation, expected_owner="PHASE_SOURCE",
                expected_subject_digest=verified_subject.prospective_candidate_digest,
            )
        except PaperAccountConfigError as exc:
            raise PhaseEvidenceError("PHASE_SOURCE_OBSERVATION_INVALID", "observation") from exc
        identity = id(observation)
        reference = weakref.ref(
            observation,
            lambda current, observation_id=identity:
                _drop_phase_source_observation(observation_id, current),
        )
        state.observations[identity] = (
            reference, _phase_source_observation_snapshot(observation),
        )
        return observation


@contextmanager
def pin_config6_generation(
    observed: object, *, own_commit_continuation: object | None = None,
) -> Iterator[None]:
    """Hold the original phase-source catalog/revocation fence for an exact ticket."""
    from aq_next.paper_account_config import (
        PaperAccountConfigError, validate_config6_owner_generation_observation,
    )

    if own_commit_continuation is not None:
        _fail("PHASE_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED", "continuation")
    try:
        verified = validate_config6_owner_generation_observation(
            observed, expected_owner="PHASE_SOURCE",
        )
    except PaperAccountConfigError as exc:
        raise PhaseEvidenceError("PHASE_SOURCE_OBSERVATION_INVALID", "observation") from exc

    thread_id = threading.get_ident()
    with _phase_source_owner_lock() as state:
        if state.mutation_depth.get(thread_id, 0):
            _fail("PHASE_SOURCE_OWNER_MUTATION_IN_PROGRESS", "owner.catalog")
        try:
            verified = validate_config6_owner_generation_observation(
                verified, expected_owner="PHASE_SOURCE",
            )
        except PaperAccountConfigError as exc:
            raise PhaseEvidenceError("PHASE_SOURCE_OBSERVATION_INVALID", "observation") from exc
        generation, state_digest = _phase_source_owner_snapshot_locked(state)
        source_projection = _phase_source_catalog_projection_locked(
            state, state_digest,
        )
        ready = source_projection is not None
        expected_blockers = () if ready else (
            ("PHASE_SOURCE", "PHASE_PROVIDER_NOT_READY"),
        )
        issued = state.observations.get(id(verified))
        exact_issued = (
            issued is not None and issued[0]() is verified
            and issued[1] == _phase_source_observation_snapshot(verified)
        )
        exact_current = (
            exact_issued
            and verified.owner_instance_nonce == state.nonce
            and verified.observation_generation == generation
            and verified.source_state_digest == state_digest
            and verified.state == ("READY" if ready else "NOT_READY")
            and tuple((item.owner, item.code) for item in verified.blockers)
            == expected_blockers
        )
        if not exact_current:
            _fail("PHASE_SOURCE_GENERATION_STALE", "observation")
        state.pin_depth[thread_id] = state.pin_depth.get(thread_id, 0) + 1
        try:
            yield None
        finally:
            remaining = state.pin_depth.get(thread_id, 0)
            if remaining < 1:
                state.healthy = False
                _fail("PHASE_SOURCE_PIN_STATE_UNAVAILABLE", "owner")
            if remaining == 1:
                state.pin_depth.pop(thread_id, None)
            else:
                state.pin_depth[thread_id] = remaining - 1


__all__ = [
    "CanonicalPhaseOrderTerminalEvidenceV2",
    "CanonicalPhaseCounterChainLink",
    "CanonicalPhaseCounterBaseline",
    "CanonicalPhaseEvidence",
    "CanonicalPhaseOrderTerminalEvidence",
    "CanonicalPhaseManifestBlock",
    "PhaseEvidenceError",
    "PhaseEvidenceProviderContract",
    "PhaseEvidenceProviderRegistry",
    "PhaseEvidenceRequest",
    "PhaseEvidenceResult",
    "PhaseOrderTerminalEvidenceRequest",
    "PhaseOrderTerminalEvidenceResolution",
    "PhaseOrderTerminalEvidenceRequestV2",
    "PhaseOrderTerminalEvidenceResolutionV2",
    "PhaseRuntimeCapabilityStatus",
    "PhaseCounterChainObservation",
    "PhaseCounterChainOwnerRead",
    "PhaseCounterChainResolution",
    "PhasePhysicalObservationSet",
    "PhasePhysicalScopeDecision",
    "QualifiedPhaseCounterChainCapability",
    "QualifiedPhaseEvidenceCapability",
    "QualifiedPhaseOrderTerminalEvidenceCapability",
    "QualifiedPhaseOrderTerminalEvidenceCapabilityV2",
    "RegisteredPhaseSourceCapability",
    "PAF_SESSION_FINALITY_V2_SCHEMA",
    "PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA",
    "PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA",
    "PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA",
    "PHASE_COUNTER_CHAIN_GENERATION_SCOPE",
    "canonical_phase_physical_identity",
    "admit_candidate",
    "observe_config6_generation",
    "pin_config6_generation",
    "validate_phase_counter_baseline",
    "validate_phase_counter_chain_link",
    "validate_phase_counter_chain_owner_read",
    "validate_phase_evidence",
    "validate_phase_manifest_block",
    "validate_phase_physical_overlap",
]


if _PHASE_SOURCE_RELOAD_ACTIVE:
    _phase_reload_state = _PHASE_SOURCE_OWNER_STATE
    _phase_reload_state.lock.acquire()
    try:
        _phase_reload_state.observations.clear()
        if _phase_reload_state.registry_class is None:
            _phase_reload_state.registry_class = PhaseEvidenceProviderRegistry
        original_classes = _phase_reload_state.class_identities
        replacement_classes = {
            name: value
            for name, value in globals().items()
            if type(value) is type and value.__module__ == __name__
        }
        if _phase_reload_state.pending_registry_class is not None:
            replacement_classes["PhaseEvidenceProviderRegistry"] = (
                _phase_reload_state.pending_registry_class
            )
        for name, original_class in original_classes.items():
            replacement_class = replacement_classes.get(name)
            if (
                type(original_class) is type
                and not _phase_source_class_layout_matches(
                    original_class, replacement_class,
                )
            ):
                raise RuntimeError("PHASE_CLASS_LAYOUT_CHANGED")
        for name, original_class in original_classes.items():
            replacement_class = replacement_classes.get(name)
            if type(original_class) is type:
                _phase_source_preserve_class_identity(
                    original_class, replacement_class,
                )
                globals()[name] = original_class
        _phase_reload_state.pending_registry_class = None
        _phase_reload_state.class_identities = {
            **replacement_classes,
            **original_classes,
        }
        for name, value in _phase_reload_state.class_identities.items():
            if type(value) is type:
                globals()[name] = value
        _phase_reload_state.nonce = _phase_source_new_owner_nonce()
        _phase_reload_state.generation = (
            1 if _phase_reload_state.generation is None
            else _phase_reload_state.generation + 1
        )
        _phase_reload_state.last_digest = _phase_source_state_digest_locked()
        _phase_reload_state.process_id = os.getpid()
        _phase_reload_state.reload_count += 1
        _phase_reload_state.registry_class = PhaseEvidenceProviderRegistry
        _phase_reload_state.registry_identity = _PRODUCTION_REGISTRY_ID
        _phase_reload_state.healthy = True
        _phase_reload_state.initialized = True
        _phase_reload_state.reloading = False
        _phase_reload_state.reload_failed = False
    except BaseException:
        _phase_reload_state.healthy = False
        _phase_reload_state.nonce = None
        _phase_reload_state.last_digest = None
        _phase_reload_state.observations.clear()
        _phase_reload_state.reloading = True
        raise
    finally:
        _phase_reload_state.lock.release()
else:
    _PHASE_SOURCE_OWNER_STATE.source_catalog = _AUDITED_PHASE_SOURCE_CATALOG
    _PHASE_SOURCE_OWNER_STATE.factory_catalog = _AUDITED_PHASE_SOURCE_FACTORY_CATALOG
    _PHASE_SOURCE_OWNER_STATE.registry_class = PhaseEvidenceProviderRegistry
    _PHASE_SOURCE_OWNER_STATE.registry_identity = _PRODUCTION_REGISTRY_ID
    _PHASE_SOURCE_OWNER_STATE.class_identities = {
        name: value
        for name, value in globals().items()
        if type(value) is type and value.__module__ == __name__
    }
    _PHASE_SOURCE_OWNER_STATE.reload_failed = False
    _PHASE_SOURCE_OWNER_STATE.initialized = True

_phase_source_finish_reload_abort_guard()
