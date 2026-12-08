"""Observed free-market data and explicitly labelled Paper fill simulation.

The adapters in this module never claim exchange execution or order-book
capacity.  They provide a fresh observed quote, which the deterministic Paper
simulator may use as a reference price after an order is accepted.  Every
snapshot and fill carries the provider, raw quote hash and observed timestamp
so a missing or stale upstream response fails closed instead of becoming a
synthetic trade.
"""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
from threading import RLock
import sys
import threading
import time as monotonic_time
import weakref
from types import MappingProxyType, SimpleNamespace
from typing import Any, Callable, Mapping


# This is the original MINUTE_SOURCE owner fence. It is module-owned and
# survives importlib.reload so a pin serializes with provider selection and
# local source revocation. When both owners participate, lock order is
# MINUTE_SOURCE, the owner's PIT_RIGHTS fence, then
# ObservedPaperMarketData._manual_quote_lock. Manual quote reads use
# MINUTE_SOURCE then the quote lock; lower-order locks never acquire an
# earlier fence.
_MINUTE_SOURCE_OWNER_STATE = globals().get("_MINUTE_SOURCE_OWNER_STATE")
_MINUTE_SOURCE_RELOAD_ACTIVE = (
    _MINUTE_SOURCE_OWNER_STATE is not None
    and getattr(_MINUTE_SOURCE_OWNER_STATE, "initialized", False) is True
)
_MINUTE_SOURCE_RELOAD_THREAD_ID = threading.get_ident()
if _MINUTE_SOURCE_OWNER_STATE is None:
    _MINUTE_SOURCE_OWNER_STATE = SimpleNamespace(
        lock=RLock(), registry=MappingProxyType({}), nonce=None,
        generation=None, last_digest=None, observations={}, pin_depth={},
        pit_pin_depth={}, read_depth={}, mutation_depth={}, mutation_revision=0,
        revocation_generation=0,
        mutation_chain_digest=hashlib.sha256(
            b"AQN-PAPER-MINUTE-SOURCE-MUTATION-GENESIS/1"
        ).hexdigest(), process_id=os.getpid(), healthy=True, reloading=False,
        initialized=False, reload_count=0, reload_failed=False,
        reload_abort_count=0, class_identities={}, pending_classes={},
    )
else:
    _state = _MINUTE_SOURCE_OWNER_STATE
    for _name, _default in (
        ("registry", globals().get("_REGISTERED_PARTIAL_SOURCE_PROVIDERS")),
        ("nonce", None), ("generation", None), ("last_digest", None),
        ("observations", {}), ("pin_depth", {}), ("pit_pin_depth", {}),
        ("read_depth", {}),
        ("mutation_depth", {}), ("mutation_revision", 0),
        ("revocation_generation", 0),
        ("mutation_chain_digest", hashlib.sha256(
            b"AQN-PAPER-MINUTE-SOURCE-MUTATION-GENESIS/1"
        ).hexdigest()), ("process_id", os.getpid()), ("healthy", True),
        ("reloading", False), ("initialized", False), ("reload_count", 0),
        ("reload_failed", False), ("reload_abort_count", 0),
        ("class_identities", {}), ("pending_classes", {}),
    ):
        if not hasattr(_state, _name):
            setattr(_state, _name, _default)
    _state.lock.acquire()
    try:
        if _state.process_id != os.getpid():
            _state.healthy = False
            _state.nonce = None
            _state.last_digest = None
            _state.observations.clear()
            _state.reload_failed = True
            raise RuntimeError("PAPER_MINUTE_SOURCE_OWNER_PROCESS_MISMATCH")
        if _state.pin_depth.get(_MINUTE_SOURCE_RELOAD_THREAD_ID, 0):
            raise RuntimeError("PAPER_MINUTE_SOURCE_RELOAD_DURING_PIN")
        if _state.mutation_depth.get(_MINUTE_SOURCE_RELOAD_THREAD_ID, 0):
            raise RuntimeError("PAPER_MINUTE_SOURCE_RELOAD_DURING_MUTATION")
        _state.reloading = True
        _state.pending_classes.clear()
    finally:
        _state.lock.release()

_MINUTE_SOURCE_RELOAD_ORIGINAL_CLASSES = dict(
    _MINUTE_SOURCE_OWNER_STATE.class_identities
    if _MINUTE_SOURCE_RELOAD_ACTIVE else {}
)
_MINUTE_SOURCE_RELOAD_ORIGINAL_REGISTRY = _MINUTE_SOURCE_OWNER_STATE.registry


def _minute_source_install_reload_abort_guard(state: object) -> dict[str, object]:
    """Invalidate owner tickets if a supported reload exits mid-module."""
    frame = sys._getframe(1)
    context: dict[str, object] = {
        "frame": frame, "global_trace": sys.gettrace(),
        "local_trace": frame.f_trace, "pending_exception": False,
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
        module_globals["_MINUTE_SOURCE_RELOAD_GUARD"] = None

    def abort_reload() -> None:
        try:
            state.lock.acquire()
            try:
                state.observations.clear()
                state.nonce = None
                state.last_digest = None
                state.healthy = False
                state.reloading = False
                state.reload_failed = True
                state.reload_abort_count += 1
                state.pending_classes.clear()
                state.registry = _MINUTE_SOURCE_RELOAD_ORIGINAL_REGISTRY
                module_globals["_REGISTERED_PARTIAL_SOURCE_PROVIDERS"] = state.registry
                for name, original in _MINUTE_SOURCE_RELOAD_ORIGINAL_CLASSES.items():
                    module_globals[name] = original
            finally:
                state.lock.release()
        except BaseException:
            state.healthy = False
            state.reloading = False
            state.reload_failed = True
        finally:
            restore_trace()

    def local_trace(target_frame, event, argument):
        if event == "exception":
            context["pending_exception"] = True
        elif event == "line":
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
    return context


def _minute_source_finish_reload_abort_guard() -> None:
    context = globals().get("_MINUTE_SOURCE_RELOAD_GUARD")
    if type(context) is dict and context.get("armed") is True:
        restore_trace = context.get("restore_trace")
        if callable(restore_trace):
            restore_trace()


def _minute_source_preserve_class_identity(replacement: type) -> type:
    """Keep previously imported owner and proof classes stable across reload."""
    name = replacement.__name__
    state = _MINUTE_SOURCE_OWNER_STATE
    if not _MINUTE_SOURCE_RELOAD_ACTIVE:
        state.class_identities[name] = replacement
        return replacement
    original = state.class_identities.get(name)
    if type(original) is not type or original.__qualname__ != replacement.__qualname__:
        raise RuntimeError("PAPER_MINUTE_SOURCE_RELOAD_CLASS_IDENTITY_INVALID")
    state.pending_classes[name] = replacement
    return original


def _minute_source_refresh_preserved_owner_class(
    original: type, replacement: type,
) -> None:
    """Refresh the mutable reader owner class without replacing live owners."""
    if (
        type(original) is not type or type(replacement) is not type
        or original.__module__ != replacement.__module__
        or original.__qualname__ != replacement.__qualname__
        or original.__bases__ != replacement.__bases__
        or vars(original).get("__slots__") != vars(replacement).get("__slots__")
    ):
        raise RuntimeError("PAPER_MINUTE_SOURCE_RELOAD_CLASS_LAYOUT_CHANGED")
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


_MINUTE_SOURCE_RELOAD_GUARD = None
if _MINUTE_SOURCE_RELOAD_ACTIVE:
    _MINUTE_SOURCE_RELOAD_GUARD = _minute_source_install_reload_abort_guard(
        _MINUTE_SOURCE_OWNER_STATE,
    )

from aq_next.data.akshare_free_market_data import AkshareAshareProvider, MinuteQuote
from aq_next.data.free_market_data import (
    DailyQuote,
    EfinanceAshareProvider,
    FreeMarketDataError,
    _instrument_id,
    _plain_symbol,
    latest_available_trade_date,
)
from aq_next.data.snapshots import (
    HISTORICAL_LINEAGE_SCHEMA_ID,
    HistoricalSnapshotLineageRecord,
    SCHEMA_VERSION_V2,
    Snapshot,
    SnapshotStatus,
    SourceOrigin,
    _snapshot_availability_rows,
    _snapshot_scope_digest,
)
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    PARTIAL_BAR_PHASE,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_BAR_VOLUME_BUDGET,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
    PAPER_CONTINUOUS_BAR_RULE_VERSION,
    PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
    ClockReading,
    OrderTerms,
    LedgerError,
    canonical_instrument_identity,
    partial_fill_capability,
    minute_bar_source_capability,
    simulation_closeout_capability,
    simulation_closeout_settle_by,
)
from aq_next.execution.ashare_market_rules import (
    continuous_minute_bar_opportunity,
    validate_continuous_minute_bar,
)
from aq_next.execution.paper_default_policy import (
    CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID,
)


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
_ONE_CENT = Decimal("0.01")
PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID = "AQN-PAPER-MINUTE-BAR-SHARE/1"
_CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID = (
    CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
)
PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID = "AQN-PAPER-PHASE-ORDER-RESOLUTION/1"
PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID = "AQN-PAPER-PHASE-ORDER-RESOLUTION/2"
PAPER_PHASE_TERMINAL_ORDER_RESOLUTION_V2_SCHEMA_ID = "AQN-PAPER-PHASE-ORDER-TERMINAL-RESOLUTION/2"
PAPER_PHASE_DIAGNOSTIC_SCHEMA_ID = "AQN-PAPER-PHASE-CONSUMER-DIAGNOSTIC/1"
PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID = "AQN-PAPER-MARKET-QUALIFICATION-SOURCE-RIGHTS/1"

# This exact-type registry stays empty until an adapter has been reviewed
# against the source schema. A provider row cannot register itself. Its object
# identity belongs to the original owner and is retained across module reload.
_REGISTERED_PARTIAL_SOURCE_PROVIDERS: Mapping[type, tuple[str, str]] = (
    _MINUTE_SOURCE_OWNER_STATE.registry
)
_AUDITED_PIT_SOURCE_RIGHTS_CATALOG: Mapping[str, Any] = MappingProxyType({})
_PIT_RIGHTS_ISSUER_TOKEN = object()
_PIT_RIGHTS_OWNER_CONTRACT_TOKEN = object()
_PIT_RIGHTS_OWNER_FACTORY_TOKEN = object()
_HISTORICAL_LINEAGE_ISSUER_TOKEN = object()
_PIT_RIGHTS_CONFIG6_RELOAD_EPOCH = object()


def _minute_source_fail(code: str) -> None:
    raise PaperMarketDataError(code)


def _minute_source_check_owner_locked() -> object:
    state = _MINUTE_SOURCE_OWNER_STATE
    if state.process_id != os.getpid():
        state.healthy = False
        state.nonce = None
        state.last_digest = None
        state.observations.clear()
        state.reload_failed = True
        _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_PROCESS_MISMATCH")
    if state.reloading:
        _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_RELOADING")
    if state.healthy is not True or state.reload_failed:
        _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_UNHEALTHY")
    return state


@contextmanager
def _minute_source_owner_read_scope():
    state = _MINUTE_SOURCE_OWNER_STATE
    state.lock.acquire()
    try:
        _minute_source_check_owner_locked()
        yield state
    finally:
        state.lock.release()


def _minute_source_assert_mutation_available() -> None:
    state = _MINUTE_SOURCE_OWNER_STATE
    thread_id = threading.get_ident()
    with _minute_source_owner_read_scope():
        if (
            state.pin_depth.get(thread_id, 0)
            or state.read_depth.get(thread_id, 0)
            or state.mutation_depth.get(thread_id, 0)
        ):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_PINNED")


@contextmanager
def _minute_source_manual_quote_scope(
    owner: object, *, commit_scope: bool = False,
):
    """Use MINUTE_SOURCE, then the original quote fence."""
    state = _MINUTE_SOURCE_OWNER_STATE
    thread_id = threading.get_ident()
    state.lock.acquire()
    manual_lock = None
    manual_locked = False
    read_added = False
    pin_added = False
    try:
        _minute_source_check_owner_locked()
        if state.mutation_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        state.read_depth[thread_id] = state.read_depth.get(thread_id, 0) + 1
        read_added = True
        if commit_scope:
            state.pin_depth[thread_id] = state.pin_depth.get(thread_id, 0) + 1
            pin_added = True
        manual_lock = object.__getattribute__(owner, "_manual_quote_lock")
        manual_lock.acquire()
        manual_locked = True
        yield
    finally:
        if manual_locked:
            manual_lock.release()
        if pin_added:
            remaining = state.pin_depth.get(thread_id, 0)
            if remaining <= 1:
                state.pin_depth.pop(thread_id, None)
            else:
                state.pin_depth[thread_id] = remaining - 1
        if read_added:
            remaining = state.read_depth.get(thread_id, 0)
            if remaining <= 1:
                state.read_depth.pop(thread_id, None)
            else:
                state.read_depth[thread_id] = remaining - 1
        state.lock.release()


@contextmanager
def _minute_source_owner_mutation(owner: object):
    """Serialize source and rights writes in original owner lock order."""
    state = _MINUTE_SOURCE_OWNER_STATE
    thread_id = threading.get_ident()
    state.lock.acquire()
    pit_state = None
    pit_locked = False
    manual_lock = None
    manual_locked = False
    entered = False
    pit_entered = False
    try:
        _minute_source_check_owner_locked()
        if (
            state.pin_depth.get(thread_id, 0)
            or state.pit_pin_depth.get(thread_id, 0)
            or state.read_depth.get(thread_id, 0)
        ):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_PINNED")
        if state.mutation_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        pit_state = _pit_rights_config6_owner_state(owner)
        pit_state.lock.acquire()
        pit_locked = True
        _pit_rights_config6_check_owner_locked(owner, pit_state, reset_reload=True)
        if (
            pit_state.pin_depth.get(thread_id, 0)
            or pit_state.read_depth.get(thread_id, 0)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_PINNED")
        if pit_state.mutation_depth.get(thread_id, 0):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        state.mutation_depth[thread_id] = 1
        entered = True
        pit_state.mutation_depth[thread_id] = 1
        pit_entered = True
        manual_lock = object.__getattribute__(owner, "_manual_quote_lock")
        manual_lock.acquire()
        manual_locked = True
        yield state
    finally:
        if manual_locked:
            manual_lock.release()
        if pit_entered:
            pit_state.mutation_depth.pop(thread_id, None)
        if entered:
            state.mutation_depth.pop(thread_id, None)
        if pit_locked:
            pit_state.lock.release()
        state.lock.release()


def _minute_source_record_owner_event_locked(state: object, event: dict[str, Any]) -> None:
    """Extend the original source owner's opaque source-state digest."""
    revision = state.mutation_revision + 1
    event_payload = {**event, "revision": revision}
    payload = json.dumps(event_payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    state.mutation_chain_digest = hashlib.sha256(
        (state.mutation_chain_digest + payload).encode("ascii")
    ).hexdigest()
    state.mutation_revision = revision


def _minute_source_record_selection_locked(
    state: object, owner: object, previous: Any, current: Any,
) -> None:
    """Bind a provider transition and the original manual quote revision."""
    _minute_source_record_owner_event_locked(state, {
        "event": "PROVIDER_SELECTION",
        "owner_identity": id(owner),
        "previous_provider_identity": None if previous is None else id(previous),
        "previous_provider_type_identity": None if previous is None else id(type(previous)),
        "current_provider_identity": None if current is None else id(current),
        "current_provider_type_identity": None if current is None else id(type(current)),
        "manual_quote_generation": object.__getattribute__(owner, "_manual_quote_generation"),
    })


def _minute_source_record_rights_revocation_locked(
    state: object, owner: object, capability_ids: tuple[int, ...],
) -> None:
    """Bind the existing quote/revocation revision without replacing its authority."""
    state.revocation_generation += 1
    _minute_source_record_owner_event_locked(state, {
        "event": "LOCAL_SOURCE_RIGHTS_REVOCATION",
        "owner_identity": id(owner),
        "capability_identities": tuple(sorted(capability_ids)),
        "manual_quote_generation": object.__getattribute__(owner, "_manual_quote_generation"),
        "qualification_source_rights_generation": object.__getattribute__(
            owner, "_qualification_source_rights_generation",
        ),
    })


def _minute_source_select_provider(owner: object, provider: Any | None) -> bool:
    """Apply the existing selection transition behind both original fences."""
    with _minute_source_owner_mutation(owner) as state:
        previous = object.__getattribute__(owner, "provider")
        if previous is provider:
            return False
        # A configured replay participation binding is pinned to one exact
        # provider object. Any provider transition revokes that local-only
        # capability; it never alters the global natural-source registry.
        try:
            object.__setattr__(owner, "_configured_minute_replay_partial_binding", None)
        except AttributeError:
            pass
        generation = object.__getattribute__(owner, "_manual_quote_generation")
        object.__setattr__(owner, "_manual_quote_generation", generation + 1)
        object.__setattr__(owner, "provider", provider)
        try:
            _minute_source_record_selection_locked(state, owner, previous, provider)
        except BaseException:
            state.healthy = False
            state.nonce = None
            state.last_digest = None
            state.observations.clear()
            raise
        return True


def _minute_source_registry_projection_locked() -> tuple[dict[str, Any], bool]:
    state = _MINUTE_SOURCE_OWNER_STATE
    registry = _REGISTERED_PARTIAL_SOURCE_PROVIDERS
    matches_owner = registry is state.registry
    rows: list[tuple[int, str, str]] = []
    valid = (
        matches_owner
        and type(registry) is type(MappingProxyType({}))
    )
    if valid:
        try:
            for adapter_type, registration in registry.items():
                if (
                    type(adapter_type) is not type
                    or type(registration) is not tuple
                    or len(registration) != 2
                    or any(
                        type(value) is not str or not value or value != value.strip()
                        for value in registration
                    )
                ):
                    valid = False
                    break
                rows.append((id(adapter_type), registration[0], registration[1]))
        except Exception:
            valid = False
    rows.sort(key=lambda row: (row[2], row[1], row[0]))
    contracts = [row[2] for row in rows]
    if len(contracts) != len(set(contracts)):
        valid = False
    projection = {
        "registry_identity": id(registry),
        "registry_owner_match": matches_owner,
        "registry_type_identity": id(type(registry)),
        "rows": rows,
        "valid": valid,
    }
    return projection, valid


def _minute_source_contract_ids_locked() -> tuple[str, ...]:
    projection, valid = _minute_source_registry_projection_locked()
    return tuple(row[2] for row in projection["rows"]) if valid else ()


def inspect_config6_minute_source_contract_ids() -> tuple[str, ...]:
    """Read the original minute catalog without observing or changing its generation."""
    with _minute_source_owner_read_scope():
        return _minute_source_contract_ids_locked()


def _minute_source_owner_snapshot_locked() -> tuple[int, str, bool]:
    state = _minute_source_check_owner_locked()
    source_digest, ready = _minute_source_state_digest_locked()
    if state.nonce is None:
        state.nonce = _minute_source_new_owner_nonce()
    if state.generation is None:
        state.generation = 1
    elif state.last_digest != source_digest:
        state.generation += 1
    state.last_digest = source_digest
    return state.generation, source_digest, ready


def _minute_source_state_digest_locked() -> tuple[str, bool]:
    state = _MINUTE_SOURCE_OWNER_STATE
    registry_projection, registry_valid = _minute_source_registry_projection_locked()
    source_digest = hashlib.sha256(json.dumps({
        "schema": "AQN-PAPER-CONFIG6-MINUTE-SOURCE-STATE/1",
        "process_id": state.process_id,
        "registry": registry_projection,
        "selection_revision": state.mutation_revision,
        "selection_chain_digest": state.mutation_chain_digest,
    }, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("ascii")).hexdigest()
    ready = registry_valid and bool(registry_projection["rows"])
    return source_digest, ready


def _minute_source_new_owner_nonce() -> str:
    try:
        nonce = secrets.token_hex(32)
    except Exception as exc:
        raise PaperMarketDataError("PAPER_MINUTE_SOURCE_OWNER_NONCE_UNAVAILABLE") from exc
    if type(nonce) is not str or re.fullmatch(r"[0-9a-f]{64}", nonce) is None:
        raise PaperMarketDataError("PAPER_MINUTE_SOURCE_OWNER_NONCE_UNAVAILABLE")
    return nonce


def _pit_rights_config6_owner_state(owner: object) -> SimpleNamespace:
    """Return the original market owner's independent PIT_RIGHTS protocol state."""
    try:
        state = object.__getattribute__(owner, "_pit_rights_config6_owner_state")
    except AttributeError:
        state = SimpleNamespace(
            owner_identity=id(owner), process_id=os.getpid(),
            reload_epoch=_PIT_RIGHTS_CONFIG6_RELOAD_EPOCH, healthy=True,
            lock=RLock(), nonce=None, generation=None, last_digest=None,
            observations={}, read_depth={}, pin_depth={}, mutation_depth={},
        )
        object.__setattr__(owner, "_pit_rights_config6_owner_state", state)
    if type(state) is not SimpleNamespace or state.owner_identity != id(owner):
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_STATE_INVALID")
    return state


def _pit_rights_config6_check_owner_locked(
    owner: object, state: SimpleNamespace, *, reset_reload: bool,
) -> None:
    if type(state) is not SimpleNamespace or state.owner_identity != id(owner):
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_STATE_INVALID")
    if state.process_id != os.getpid():
        state.healthy = False
        state.nonce = None
        state.last_digest = None
        state.observations.clear()
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_PROCESS_MISMATCH")
    if state.healthy is not True:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_UNHEALTHY")
    if state.reload_epoch is not _PIT_RIGHTS_CONFIG6_RELOAD_EPOCH:
        if not reset_reload:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_GENERATION_STALE")
        state.reload_epoch = _PIT_RIGHTS_CONFIG6_RELOAD_EPOCH
        state.nonce = None
        state.generation = None
        state.last_digest = None
        state.observations.clear()


def _pit_rights_config6_new_owner_nonce() -> str:
    try:
        nonce = secrets.token_hex(32)
    except Exception as exc:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_NONCE_UNAVAILABLE") from exc
    if type(nonce) is not str or re.fullmatch(r"[0-9a-f]{64}", nonce) is None:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_NONCE_UNAVAILABLE")
    return nonce


def _pit_rights_digest_value(value: Any) -> Any:
    if value is None or type(value) in {str, int, bool}:
        return value
    return {"identity": id(value), "type_identity": id(type(value))}


def _pit_rights_catalog_projection_locked(owner: object) -> tuple[dict[str, Any], bool]:
    """Project the existing static catalog without binding an owner or calling it."""
    catalog = _AUDITED_PIT_SOURCE_RIGHTS_CATALOG
    is_mapping_proxy = type(catalog) is type(MappingProxyType({}))
    rows: list[dict[str, Any]] = []
    valid = is_mapping_proxy
    if is_mapping_proxy:
        try:
            entries = tuple(catalog.items())
        except Exception:
            entries = ()
            valid = False
        for key, factory in entries:
            row: dict[str, Any] = {
                "key": key if type(key) is str else None,
                "key_type_identity": id(type(key)),
                "factory_identity": id(factory),
                "factory_type_identity": id(type(factory)),
                "verified_source": False,
            }
            if type(factory) is _PITSourceRightsOwnerFactory:
                try:
                    contract_id = object.__getattribute__(factory, "provider_contract_id")
                    provider_id = object.__getattribute__(factory, "provider_id")
                    adapter_type = object.__getattribute__(factory, "adapter_type")
                    qualification = object.__getattribute__(factory, "qualification")
                    bind_owner = object.__getattribute__(factory, "_bind_owner")
                    verified = (
                        type(key) is str and bool(key)
                        and type(contract_id) is str and contract_id == key
                        and type(provider_id) is str and bool(provider_id)
                        and adapter_type is type(owner)
                        and type(qualification) is str and qualification == "SOURCE"
                        and factory._issuer_token is _PIT_RIGHTS_OWNER_FACTORY_TOKEN
                        and callable(bind_owner)
                    )
                    row.update({
                        "provider_contract_id": contract_id if type(contract_id) is str else None,
                        "provider_contract_id_type_identity": id(type(contract_id)),
                        "provider_id": provider_id if type(provider_id) is str else None,
                        "provider_id_type_identity": id(type(provider_id)),
                        "adapter_type_identity": id(adapter_type),
                        "qualification": qualification if type(qualification) is str else None,
                        "qualification_type_identity": id(type(qualification)),
                        "bind_owner_identity": id(bind_owner),
                        "verified_source": verified,
                    })
                except Exception:
                    verified = False
                valid = valid and verified
            else:
                valid = False
            rows.append(row)
    rows.sort(key=lambda row: (
        str(row.get("key")), row["factory_identity"], row["factory_type_identity"],
    ))
    keys = [row.get("key") for row in rows]
    valid = valid and len(keys) == len(set(keys)) and all(keys)
    projection = {
        "catalog_identity": id(catalog),
        "catalog_type_identity": id(type(catalog)),
        "is_mapping_proxy": is_mapping_proxy,
        "rows": rows,
        "verified_source_catalog": valid and bool(rows),
    }
    return projection, bool(projection["verified_source_catalog"])


def _pit_rights_owner_source_state_locked(
    owner: object, state: SimpleNamespace,
) -> tuple[str, bool, bool]:
    catalog_projection, source_catalog_ready = _pit_rights_catalog_projection_locked(owner)
    minute_digest, _minute_ready = _minute_source_state_digest_locked()
    scope_valid = True
    try:
        symbols = object.__getattribute__(owner, "symbols")
        probe_symbols = object.__getattribute__(owner, "_probe_symbols")
        provider = object.__getattribute__(owner, "provider")
        financials_provider = object.__getattribute__(owner, "_financials_provider")
        phase_registry = object.__getattribute__(owner, "_phase_evidence_registry")
        provider_factories = object.__getattribute__(owner, "_provider_factories")
        phase_source_clock = object.__getattribute__(owner, "_phase_source_clock")
        manual_generation = object.__getattribute__(owner, "_manual_quote_generation")
        rights_generation = object.__getattribute__(owner, "_qualification_source_rights_generation")
        issued = object.__getattribute__(owner, "_qualification_source_rights_issued")
        revoked = object.__getattribute__(owner, "_qualification_source_rights_revoked")
        scoped_snapshots = object.__getattribute__(owner, "_scoped_snapshots")
        if type(symbols) is not tuple or any(type(item) is not str for item in symbols):
            scope_valid = False
        if probe_symbols is not None and (
            type(probe_symbols) is not tuple
            or any(type(item) is not str for item in probe_symbols)
        ):
            scope_valid = False
        if type(provider_factories) is not tuple:
            scope_valid = False
        if type(manual_generation) is not int or manual_generation < 0:
            scope_valid = False
        if type(rights_generation) is not int or rights_generation < 0:
            scope_valid = False
        if type(scoped_snapshots) is not bool:
            scope_valid = False
        if type(issued) is not dict or type(revoked) is not set:
            scope_valid = False
    except Exception:
        symbols = probe_symbols = issued = revoked = ()
        provider = financials_provider = phase_registry = phase_source_clock = None
        provider_factories = ()
        manual_generation = rights_generation = -1
        scoped_snapshots = False
        scope_valid = False

    issued_rows: list[dict[str, Any]] = []
    if type(issued) is dict:
        try:
            for identity, entry in issued.items():
                row: dict[str, Any] = {
                    "key": identity if type(identity) is int else None,
                    "entry_identity": id(entry),
                    "entry_type_identity": id(type(entry)),
                    "verified": False,
                }
                if type(identity) is int and type(entry) is tuple and len(entry) == 5:
                    capability, request_digest, factory, contract, grant = entry
                    try:
                        capability_contract_id = object.__getattribute__(
                            capability, "provider_contract_id",
                        )
                        row.update({
                            "capability_identity": id(capability),
                            "capability_type_identity": id(type(capability)),
                            "request_digest": request_digest if type(request_digest) is str else None,
                            "factory_identity": id(factory),
                            "contract_identity": id(contract),
                            "grant_identity": id(grant),
                            "provider_contract_id": _pit_rights_digest_value(capability_contract_id),
                            "qualification": _pit_rights_digest_value(object.__getattribute__(capability, "qualification")),
                            "source_generation": _pit_rights_digest_value(object.__getattribute__(capability, "source_generation")),
                            "rights_generation": _pit_rights_digest_value(object.__getattribute__(capability, "rights_generation")),
                            "revocation_generation": _pit_rights_digest_value(object.__getattribute__(capability, "revocation_generation")),
                            "revoked": identity in revoked if type(revoked) is set else True,
                        })
                        row["verified"] = (
                            identity == id(capability)
                            and type(capability) is PaperMarketQualificationSourceRights
                            and capability._owner is owner
                            and capability._issuer_token is _PIT_RIGHTS_ISSUER_TOKEN
                            and type(capability_contract_id) is str
                            and type(factory) is _PITSourceRightsOwnerFactory
                            and factory._issuer_token is _PIT_RIGHTS_OWNER_FACTORY_TOKEN
                            and catalog_projection.get("verified_source_catalog") is True
                            and _AUDITED_PIT_SOURCE_RIGHTS_CATALOG.get(
                                capability_contract_id,
                            ) is factory
                            and type(contract) is _PITSourceRightsOwnerContract
                            and contract.market_owner is owner
                            and type(contract.provider_contract_id) is str
                            and contract.provider_contract_id == capability_contract_id
                            and type(grant) is _PITSourceRightsOwnerGrant
                            and grant._contract is contract and grant._owner is owner
                            and type(request_digest) is str
                            and re.fullmatch(r"[0-9a-f]{64}", request_digest) is not None
                        )
                    except Exception:
                        row["verified"] = False
                else:
                    scope_valid = False
                scope_valid = scope_valid and row["verified"]
                issued_rows.append(row)
        except Exception:
            scope_valid = False
    issued_rows.sort(key=lambda row: (
        -1 if row.get("key") is None else row["key"],
        row["entry_identity"],
    ))
    revoked_rows = sorted(item for item in revoked if type(item) is int) if type(revoked) is set else []
    if type(revoked) is set and len(revoked_rows) != len(revoked):
        scope_valid = False

    minute_state = _MINUTE_SOURCE_OWNER_STATE
    provider_selection = {
        "provider_identity": None if provider is None else id(provider),
        "provider_type_identity": None if provider is None else id(type(provider)),
        "financials_provider_identity": None if financials_provider is None else id(financials_provider),
        "phase_registry_identity": None if phase_registry is None else id(phase_registry),
        "phase_source_clock_identity": None if phase_source_clock is None else id(phase_source_clock),
        "provider_factories": [
            {"identity": id(factory), "type_identity": id(type(factory))}
            for factory in provider_factories
        ] if type(provider_factories) is tuple else None,
        "symbols": list(symbols) if type(symbols) is tuple and all(type(item) is str for item in symbols) else None,
        "probe_symbols": list(probe_symbols) if type(probe_symbols) is tuple and all(type(item) is str for item in probe_symbols) else None,
        "scoped_snapshots": scoped_snapshots if type(scoped_snapshots) is bool else False,
        "manual_quote_generation": _pit_rights_digest_value(manual_generation),
        "minute_source_mutation_revision": minute_state.mutation_revision,
        "minute_source_mutation_chain_digest": minute_state.mutation_chain_digest,
        "minute_source_digest": minute_digest,
    }
    payload = {
        "schema": "AQN-PAPER-CONFIG6-PIT-RIGHTS-STATE/1",
        "owner_identity": id(owner),
        "process_id": state.process_id,
        "catalog": catalog_projection,
        "source_scope_selection": provider_selection,
        "rights_generation": _pit_rights_digest_value(rights_generation),
        "rights_issued": issued_rows,
        "rights_revoked": revoked_rows,
        "scope_valid": scope_valid,
    }
    digest = hashlib.sha256(json.dumps(
        payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True,
    ).encode("ascii")).hexdigest()
    # The exact SOURCE catalog and valid owner scope are enough for a static
    # CONFIG6 owner observation. This does not issue a runtime rights capability.
    return (
        digest,
        source_catalog_ready and scope_valid,
        catalog_projection.get("verified_source_catalog") is True,
    )


def _pit_rights_config6_snapshot_locked(
    owner: object, state: SimpleNamespace,
) -> tuple[int, str, bool, bool]:
    _pit_rights_config6_check_owner_locked(owner, state, reset_reload=True)
    source_digest, source_scope_ready, static_rights_catalog_ready = (
        _pit_rights_owner_source_state_locked(owner, state)
    )
    if state.nonce is None:
        state.nonce = _pit_rights_config6_new_owner_nonce()
    if state.generation is None:
        state.generation = 1
    elif state.last_digest != source_digest:
        state.generation += 1
    state.last_digest = source_digest
    return (
        state.generation, source_digest,
        source_scope_ready, static_rights_catalog_ready,
    )


def _pit_rights_observation_snapshot(observation: object) -> tuple[object, ...]:
    return (
        observation.schema, observation.owner_id, observation.owner_instance_nonce,
        observation.observation_generation, observation.subject_digest,
        observation.source_state_digest, observation.state,
        tuple((item.owner, item.code) for item in observation.blockers),
    )


def _drop_pit_rights_observation(
    identity: int, reference: weakref.ReferenceType, state: SimpleNamespace,
) -> None:
    try:
        with state.lock:
            current = state.observations.get(identity)
            if current is not None and current[0] is reference:
                state.observations.pop(identity, None)
    except Exception:
        state.healthy = False


@contextmanager
def _minute_pit_rights_owner_scope(owner: object, *, pin: bool):
    """Hold the original gates in MINUTE_SOURCE -> PIT_RIGHTS -> quote order."""
    minute_state = _MINUTE_SOURCE_OWNER_STATE
    thread_id = threading.get_ident()
    minute_state.lock.acquire()
    pit_state = None
    pit_locked = False
    manual_lock = None
    manual_locked = False
    minute_read_added = False
    pit_read_added = False
    minute_pin_added = False
    minute_pit_added = False
    owner_pin_added = False
    try:
        _minute_source_check_owner_locked()
        if minute_state.mutation_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        pit_state = _pit_rights_config6_owner_state(owner)
        pit_state.lock.acquire()
        pit_locked = True
        _pit_rights_config6_check_owner_locked(owner, pit_state, reset_reload=True)
        if pit_state.mutation_depth.get(thread_id, 0):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        if pin:
            minute_state.pit_pin_depth[thread_id] = minute_state.pit_pin_depth.get(thread_id, 0) + 1
            minute_pit_added = True
            minute_state.pin_depth[thread_id] = minute_state.pin_depth.get(thread_id, 0) + 1
            minute_pin_added = True
            pit_state.pin_depth[thread_id] = pit_state.pin_depth.get(thread_id, 0) + 1
            owner_pin_added = True
        else:
            minute_state.read_depth[thread_id] = minute_state.read_depth.get(thread_id, 0) + 1
            minute_read_added = True
            pit_state.read_depth[thread_id] = pit_state.read_depth.get(thread_id, 0) + 1
            pit_read_added = True
        manual_lock = object.__getattribute__(owner, "_manual_quote_lock")
        manual_lock.acquire()
        manual_locked = True
        yield minute_state, pit_state
    finally:
        if manual_locked:
            manual_lock.release()
        if owner_pin_added:
            remaining = pit_state.pin_depth.get(thread_id, 0)
            if remaining <= 1:
                pit_state.pin_depth.pop(thread_id, None)
            else:
                pit_state.pin_depth[thread_id] = remaining - 1
        if minute_pin_added:
            remaining = minute_state.pin_depth.get(thread_id, 0)
            if remaining <= 1:
                minute_state.pin_depth.pop(thread_id, None)
            else:
                minute_state.pin_depth[thread_id] = remaining - 1
        if minute_pit_added:
            remaining = minute_state.pit_pin_depth.get(thread_id, 0)
            if remaining <= 1:
                minute_state.pit_pin_depth.pop(thread_id, None)
            else:
                minute_state.pit_pin_depth[thread_id] = remaining - 1
        if pit_read_added:
            remaining = pit_state.read_depth.get(thread_id, 0)
            if remaining <= 1:
                pit_state.read_depth.pop(thread_id, None)
            else:
                pit_state.read_depth[thread_id] = remaining - 1
        if minute_read_added:
            remaining = minute_state.read_depth.get(thread_id, 0)
            if remaining <= 1:
                minute_state.read_depth.pop(thread_id, None)
            else:
                minute_state.read_depth[thread_id] = remaining - 1
        if pit_locked:
            pit_state.lock.release()
        minute_state.lock.release()


def _minute_source_observation_snapshot(observation: object) -> tuple[object, ...]:
    return (
        observation.schema, observation.owner_id, observation.owner_instance_nonce,
        observation.observation_generation, observation.subject_digest,
        observation.source_state_digest, observation.state,
        tuple((item.owner, item.code) for item in observation.blockers),
    )


def _drop_minute_source_observation(
    identity: int, reference: weakref.ReferenceType,
) -> None:
    state = _MINUTE_SOURCE_OWNER_STATE
    try:
        with state.lock:
            current = state.observations.get(identity)
            if current is not None and current[0] is reference:
                state.observations.pop(identity, None)
    except Exception:
        state.healthy = False


def admit_candidate(candidate: object, *, subject: object) -> dict[str, object]:
    """Admit a CONFIG/6 /2 seed against the original minute-source catalog.

    This reads only the curated exact-type registration mapping and its owner
    generation. It does not construct a provider or call its contract methods.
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
        raise PaperMarketDataError(
            "PAPER_MINUTE_SOURCE_CANDIDATE_INVALID",
        ) from exc

    with _minute_source_owner_read_scope() as state:
        generation, source_digest, ready = _minute_source_owner_snapshot_locked()
        source_ids = list(_minute_source_contract_ids_locked())
        choices = verified.canonical_choices
        supported_interval = (
            isinstance(choices, Mapping)
            and choices.get("market_observation_interval_seconds") == 60
        )
        admissible = bool(ready and source_ids and supported_interval)
        if admissible:
            source_projection: dict[str, object] | None = {
                "minute_bar_source_provider_contract_ids": source_ids,
                "owner_source_state_digest": source_digest,
            }
            code = None
        else:
            source_projection = None
            code = "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"
        result = {
            "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
            "owner": "MINUTE_SOURCE",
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
                expected_owner="MINUTE_SOURCE",
            )
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError(
                "PAPER_MINUTE_SOURCE_ADMISSION_INVALID",
            ) from exc


def observe_config6_generation(*, subject: object):
    """Observe the original static minute/partial source owner without reads."""
    from aq_next.paper_account_config import (
        AdmissionBlocker, CONFIG6_OWNER_GENERATION_SCHEMA,
        Config6OwnerGenerationObservation, PaperAccountConfigError,
        validate_config6_owner_generation_observation,
        validate_config6_prospective_subject,
    )

    with _minute_source_owner_read_scope() as state:
        thread_id = threading.get_ident()
        if state.pit_pin_depth.get(thread_id, 0) or state.read_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_LOCK_ORDER_INVALID")
        if state.mutation_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError("PAPER_MINUTE_SOURCE_SUBJECT_INVALID") from exc
        generation, source_digest, ready = _minute_source_owner_snapshot_locked()
        blockers = () if ready else tuple(
            AdmissionBlocker("MINUTE_SOURCE", code)
            for code in (
                "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY",
                "PAPER_PARTIAL_SOURCE_NOT_READY",
            )
        )
        observation = Config6OwnerGenerationObservation(
            schema=CONFIG6_OWNER_GENERATION_SCHEMA,
            owner_id="MINUTE_SOURCE",
            owner_instance_nonce=state.nonce,
            observation_generation=generation,
            subject_digest=verified_subject.prospective_candidate_digest,
            source_state_digest=source_digest,
            state="READY" if ready else "NOT_READY",
            blockers=blockers,
        )
        try:
            validate_config6_owner_generation_observation(
                observation, expected_owner="MINUTE_SOURCE",
                expected_subject_digest=verified_subject.prospective_candidate_digest,
            )
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError("PAPER_MINUTE_SOURCE_OBSERVATION_INVALID") from exc
        identity = id(observation)
        reference = weakref.ref(
            observation,
            lambda current, observation_id=identity:
                _drop_minute_source_observation(observation_id, current),
        )
        state.observations[identity] = (
            reference, _minute_source_observation_snapshot(observation),
        )
        return observation


@contextmanager
def pin_config6_generation(
    observed: object, *, own_commit_continuation: object | None = None,
):
    """Pin one exact minute-source observation on the original owner fence."""
    from aq_next.paper_account_config import (
        PaperAccountConfigError, validate_config6_owner_generation_observation,
    )

    if own_commit_continuation is not None:
        _minute_source_fail("PAPER_MINUTE_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED")
    try:
        verified = validate_config6_owner_generation_observation(
            observed, expected_owner="MINUTE_SOURCE",
        )
    except PaperAccountConfigError as exc:
        raise PaperMarketDataError("PAPER_MINUTE_SOURCE_OBSERVATION_INVALID") from exc
    state = _MINUTE_SOURCE_OWNER_STATE
    thread_id = threading.get_ident()
    state.lock.acquire()
    entered = False
    try:
        _minute_source_check_owner_locked()
        if state.pit_pin_depth.get(thread_id, 0) or state.read_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_LOCK_ORDER_INVALID")
        if state.mutation_depth.get(thread_id, 0):
            _minute_source_fail("PAPER_MINUTE_SOURCE_OWNER_MUTATION_IN_PROGRESS")
        try:
            verified = validate_config6_owner_generation_observation(
                verified, expected_owner="MINUTE_SOURCE",
            )
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError("PAPER_MINUTE_SOURCE_OBSERVATION_INVALID") from exc
        generation, source_digest, ready = _minute_source_owner_snapshot_locked()
        issued = state.observations.get(id(verified))
        exact_issued = (
            issued is not None and issued[0]() is verified
            and issued[1] == _minute_source_observation_snapshot(verified)
        )
        expected_blockers = (
            () if ready else (
                ("MINUTE_SOURCE", "ACCOUNT_CONFIG_MINUTE_SOURCE_NOT_READY"),
                ("MINUTE_SOURCE", "PAPER_PARTIAL_SOURCE_NOT_READY"),
            )
        )
        exact_current = (
            exact_issued
            and verified.owner_instance_nonce == state.nonce
            and verified.observation_generation == generation
            and verified.source_state_digest == source_digest
            and verified.state == ("READY" if ready else "NOT_READY")
            and tuple((item.owner, item.code) for item in verified.blockers)
            == expected_blockers
        )
        if not exact_current:
            _minute_source_fail("PAPER_MINUTE_SOURCE_GENERATION_STALE")
        state.pin_depth[thread_id] = state.pin_depth.get(thread_id, 0) + 1
        entered = True
        yield None
    finally:
        try:
            if entered:
                remaining = state.pin_depth.get(thread_id, 0)
                if remaining < 1:
                    state.healthy = False
                    _minute_source_fail("PAPER_MINUTE_SOURCE_PIN_STATE_UNAVAILABLE")
                if remaining == 1:
                    state.pin_depth.pop(thread_id, None)
                else:
                    state.pin_depth[thread_id] = remaining - 1
        finally:
            state.lock.release()


def _personal_daily_qualification(qualification, provider_contract_id, provider_id):
    return qualification == "PERSONAL_RESEARCH" and (
        provider_contract_id, provider_id,
    ) in {
        ("AQN-PAPER-DAILY-SOURCE-USE/1", "PERSONAL_TENCENT_DAILY_RESEARCH"),
        ("AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1", "baostock-profit-observed@v1"),
        ("AQN-PAPER-DAILY-LISTING-SOURCE-USE/1", "OFFICIAL_FOUR_BOARD_LISTING_METADATA"),
    }


def _personal_daily_factory(provider_contract_id):
    if provider_contract_id == "AQN-PAPER-DAILY-SOURCE-USE/1":
        from aq_next.data.personal_research_source import personal_source_factory

        return personal_source_factory()
    if provider_contract_id == "AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1":
        from aq_next.data.paper_daily_financial_source import personal_financial_source_factory

        return personal_financial_source_factory()
    if provider_contract_id == "AQN-PAPER-DAILY-LISTING-SOURCE-USE/1":
        from aq_next.data.paper_daily_listing_source import personal_listing_source_factory

        return personal_listing_source_factory()
    return None


def _market_paper_requires_audited_daily_source(application, provider_contract_id):
    from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

    return (
        provider_contract_id == "AQN-PAPER-DAILY-SOURCE-USE/1"
        and application._spec.strategy_version == MARKET_PAPER_STRATEGY
    )


def _source_rights_factory_current(factory, provider_contract_id):
    # Personal research has its own exact sealed factory, never an entry in
    # the vendor SOURCE/PIT catalog. Cleanup does not require still-valid
    # settings: a revoked policy must remain revocable by its original owner.
    if type(factory) is _PITSourceRightsOwnerFactory and _personal_daily_qualification(
        factory.qualification, provider_contract_id, factory.provider_id,
    ):
        return factory is _personal_daily_factory(provider_contract_id)
    return _AUDITED_PIT_SOURCE_RIGHTS_CATALOG.get(provider_contract_id) is factory


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class _PITSourceRightsOwnerGrant:
    """Opaque static-use grant returned by one admitted source owner.

    This proves only that the exact owner currently admits the exact static
    research scope. It is deliberately not a PIT snapshot, data-access, or
    execution capability.
    """

    provider_contract_id: str
    request_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    qualification: str
    evidence_digest: str
    _contract: Any = field(repr=False, compare=False)
    _owner: Any = field(repr=False, compare=False)
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_GRANT_CONSTRUCTOR_PRIVATE")

    @classmethod
    def _issue(cls, *, issuer_token: object, **values: Any) -> "_PITSourceRightsOwnerGrant":
        if issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_GRANT_ISSUER_INVALID")
        grant = object.__new__(cls)
        for name, value in values.items():
            object.__setattr__(grant, name, value)
        return grant


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class _PITSourceRightsOwnerContract:
    """Private audited-catalog entry bound to one exact adapter owner.

    The catalog has no public registration API. Each admitted contract owns
    its static rights issue/revalidate/revoke callbacks and must bind every
    result to the request digest and monotonically changing generations.
    """

    provider_contract_id: str
    provider_id: str
    market_owner: Any = field(repr=False, compare=False)
    qualification: str
    _issue_owner_grant: Callable[[Any, Mapping[str, Any]], _PITSourceRightsOwnerGrant] = field(repr=False, compare=False)
    _revalidate_owner_grant: Callable[[Any, _PITSourceRightsOwnerGrant, Mapping[str, Any]], _PITSourceRightsOwnerGrant] = field(repr=False, compare=False)
    _revoke_owner_grant: Callable[[Any, _PITSourceRightsOwnerGrant], None] = field(repr=False, compare=False)
    _read_historical_snapshot: Callable[..., Any] | None = field(repr=False, compare=False)
    _revalidate_historical_snapshot: Callable[..., Any] | None = field(repr=False, compare=False)
    _revoke_historical_snapshot: Callable[..., Any] | None = field(repr=False, compare=False)
    _revalidate_historical_event: Callable[..., Any] | None = field(repr=False, compare=False)
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_CONTRACT_CONSTRUCTOR_PRIVATE")

    @classmethod
    def _admit(
        cls, *, issuer_token: object, provider_contract_id: str, provider_id: str,
        market_owner: Any, qualification: str,
        issue_owner_grant: Callable[[Any, Mapping[str, Any]], _PITSourceRightsOwnerGrant],
        revalidate_owner_grant: Callable[[Any, _PITSourceRightsOwnerGrant, Mapping[str, Any]], _PITSourceRightsOwnerGrant],
        revoke_owner_grant: Callable[[Any, _PITSourceRightsOwnerGrant], None],
        read_historical_snapshot: Callable[..., Any] | None = None,
        revalidate_historical_snapshot: Callable[..., Any] | None = None,
        revoke_historical_snapshot: Callable[..., Any] | None = None,
        revalidate_historical_event: Callable[..., Any] | None = None,
    ) -> "_PITSourceRightsOwnerContract":
        if (
            issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
            or type(provider_contract_id) is not str or not provider_contract_id
            or type(provider_id) is not str or not provider_id
            or (qualification not in {"SOURCE", "CONTROLLED"} and not _personal_daily_qualification(
                qualification, provider_contract_id, provider_id,
            ))
            or (qualification == "PERSONAL_RESEARCH" and any(value is not None for value in (
                read_historical_snapshot, revalidate_historical_snapshot,
                revoke_historical_snapshot, revalidate_historical_event,
            )))
            or not callable(issue_owner_grant)
            or not callable(revalidate_owner_grant)
            or not callable(revoke_owner_grant)
            or any(value is not None and not callable(value) for value in (
                read_historical_snapshot,
                revalidate_historical_snapshot,
                revoke_historical_snapshot,
                revalidate_historical_event,
            ))
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_CONTRACT_INVALID")
        contract = object.__new__(cls)
        for name, value in {
            "provider_contract_id": provider_contract_id,
            "provider_id": provider_id,
            "market_owner": market_owner,
            "qualification": qualification,
            "_issue_owner_grant": issue_owner_grant,
            "_revalidate_owner_grant": revalidate_owner_grant,
            "_revoke_owner_grant": revoke_owner_grant,
            "_read_historical_snapshot": read_historical_snapshot,
            "_revalidate_historical_snapshot": revalidate_historical_snapshot,
            "_revoke_historical_snapshot": revoke_historical_snapshot,
            "_revalidate_historical_event": revalidate_historical_event,
            "_issuer_token": _PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        }.items():
            object.__setattr__(contract, name, value)
        return contract


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class _PITSourceRightsOwnerFactory:
    """Catalog-admitted factory for per-instance, exact source owners.

    A process-wide catalog must never pin one user's ObservedPaperMarketData
    instance. Its reviewed factory binds the complete local request to the
    current exact adapter owner and returns a short-lived owner contract.
    """

    provider_contract_id: str
    provider_id: str
    adapter_type: type
    qualification: str
    _bind_owner: Callable[[Any, Mapping[str, Any]], _PITSourceRightsOwnerContract] = field(repr=False, compare=False)
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_FACTORY_CONSTRUCTOR_PRIVATE")

    @classmethod
    def _admit(
        cls, *, issuer_token: object, provider_contract_id: str, provider_id: str,
        adapter_type: type, qualification: str,
        bind_owner: Callable[[Any, Mapping[str, Any]], _PITSourceRightsOwnerContract],
    ) -> "_PITSourceRightsOwnerFactory":
        if (
            issuer_token is not _PIT_RIGHTS_OWNER_FACTORY_TOKEN
            or type(provider_contract_id) is not str or not provider_contract_id
            or type(provider_id) is not str or not provider_id
            or type(adapter_type) is not type
            or (qualification not in {"SOURCE", "CONTROLLED"} and not _personal_daily_qualification(
                qualification, provider_contract_id, provider_id,
            ))
            or not callable(bind_owner)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_FACTORY_INVALID")
        factory = object.__new__(cls)
        for name, value in {
            "provider_contract_id": provider_contract_id,
            "provider_id": provider_id,
            "adapter_type": adapter_type,
            "qualification": qualification,
            "_bind_owner": bind_owner,
            "_issuer_token": _PIT_RIGHTS_OWNER_FACTORY_TOKEN,
        }.items():
            object.__setattr__(factory, name, value)
        return factory


@_minute_source_preserve_class_identity
class PaperMarketDataError(RuntimeError):
    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class _HistoricalSourceReadMaterial:
    """Adapter-owned bytes returned by the exact admitted historical reader.

    The owner, not this result, creates the Snapshot lineage record. Revision
    and acquisition bytes are kept separate so their digests can be verified
    against that record after the original SnapshotStore import.
    """

    snapshot_payload: bytes
    source_revision_id: str
    source_revision_bytes: bytes
    acquisition_receipt_bytes: bytes
    availability_revision_ids: tuple[tuple[str, str], ...]
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_PRIVATE")

    @classmethod
    def _issue(
        cls, *, issuer_token: object, snapshot_payload: bytes,
        source_revision_id: str, source_revision_bytes: bytes,
        acquisition_receipt_bytes: bytes,
        availability_revision_ids: tuple[tuple[str, str], ...],
    ) -> "_HistoricalSourceReadMaterial":
        if (
            issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
            or type(snapshot_payload) is not bytes or not snapshot_payload
            or type(source_revision_id) is not str or not source_revision_id.strip()
            or type(source_revision_bytes) is not bytes or not source_revision_bytes
            or type(acquisition_receipt_bytes) is not bytes or not acquisition_receipt_bytes
            or type(availability_revision_ids) is not tuple
            or any(
                type(item) is not tuple or len(item) != 2
                or type(item[0]) is not str or not item[0]
                or type(item[1]) is not str or not item[1]
                for item in availability_revision_ids
            )
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID")
        result = object.__new__(cls)
        for name, value in {
            "snapshot_payload": snapshot_payload,
            "source_revision_id": source_revision_id,
            "source_revision_bytes": source_revision_bytes,
            "acquisition_receipt_bytes": acquisition_receipt_bytes,
            "availability_revision_ids": availability_revision_ids,
            "_issuer_token": _PIT_RIGHTS_OWNER_CONTRACT_TOKEN,
        }.items():
            object.__setattr__(result, name, value)
        return result


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class HistoricalSnapshotLineage:
    """Opaque same-owner PIT proof consumed by the historical Replay owner.

    A parsed ``HistoricalSnapshotLineageRecord`` is only a declaration. This
    process-local capability is issued after the exact source-rights owner has
    read and verified revision/receipt bytes and the original runtime has
    imported the normalized snapshot into its bound SnapshotStore.
    """

    qualification: str
    task_id: str
    attempt_id: str
    snapshot_id: str
    snapshot_content_digest: str
    market_as_of: datetime
    knowledge_cutoff: datetime
    target_date: str
    symbols_digest: str
    record_digest: str
    source_revision_digest: str
    availability_manifest_digest: str
    source_acquisition_receipt_digest: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    actual_retrieval_readings: tuple[ClockReading, ClockReading]
    _owner: Any = field(repr=False, compare=False)
    _snapshot: Snapshot = field(repr=False, compare=False)
    _selection: Any = field(repr=False, compare=False)
    _resources: Any = field(repr=False, compare=False)
    _application: Any = field(repr=False, compare=False)
    _runtime: Any = field(repr=False, compare=False)
    _snapshot_store: Any = field(repr=False, compare=False)
    _profile_lease: Any = field(repr=False, compare=False)
    _execution_policy: Any = field(repr=False, compare=False)
    _source_rights: PaperMarketQualificationSourceRights = field(repr=False, compare=False)
    _factory: _PITSourceRightsOwnerFactory = field(repr=False, compare=False)
    _contract: _PITSourceRightsOwnerContract = field(repr=False, compare=False)
    _owner_grant: _PITSourceRightsOwnerGrant = field(repr=False, compare=False)
    _reader_evidence_digest: str = field(repr=False, compare=False)
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_PRIVATE")

    @classmethod
    def _issue(cls, *, issuer_token: object, **values: Any) -> "HistoricalSnapshotLineage":
        if issuer_token is not _HISTORICAL_LINEAGE_ISSUER_TOKEN:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_ISSUER_INVALID")
        capability = object.__new__(cls)
        for name, value in values.items():
            object.__setattr__(capability, name, value)
        object.__setattr__(capability, "_issuer_token", _HISTORICAL_LINEAGE_ISSUER_TOKEN)
        return capability

    def __repr__(self) -> str:
        return "<HistoricalSnapshotLineage>"

    def __copy__(self):
        raise TypeError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_UNCOPYABLE")

    def __deepcopy__(self, _memo):
        raise TypeError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_UNCOPYABLE")

    def __reduce_ex__(self, _protocol):
        raise TypeError("PAPER_REPLAY_HISTORICAL_SOURCE_LINEAGE_UNSERIALIZABLE")


@_minute_source_preserve_class_identity
@dataclass(frozen=True, init=False)
class PaperMarketQualificationSourceRights:
    """Opaque, process-local PIT source-use rights issued by this exact owner.

    This is an admission proof for a static source-use check only.  It does not
    attest any task snapshot, historical point-in-time coverage, or phase
    execution evidence.  The audited production catalog intentionally remains
    empty until a source owner and its rights contract are reviewed.
    """

    schema_id: str
    provider_contract_id: str
    account_id: str
    configuration_digest: str
    resource_binding_digest: str
    qualified_scope_digest: str
    symbols: tuple[str, ...]
    purpose: str
    qualification: str
    source_generation: int
    rights_generation: int
    revocation_generation: int
    evidence_digest: str
    provider_id: str
    _owner: Any = field(repr=False, compare=False)
    _resources: Any = field(repr=False, compare=False)
    _application: Any = field(repr=False, compare=False)
    _profile_lease: Any = field(repr=False, compare=False)
    _runtime: Any = field(repr=False, compare=False)
    _policy: Any = field(repr=False, compare=False)
    _lease_generation_digest: str = field(repr=False, compare=False)
    _binding_digest: str = field(repr=False, compare=False)
    _daily_read_purpose: str | None = field(repr=False, compare=False)
    _issuer_token: object = field(repr=False, compare=False)

    def __init__(self, **_values: Any) -> None:
        raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_CONSTRUCTOR_PRIVATE")

    @classmethod
    def _issue(cls, *, issuer_token: object, **values: Any) -> "PaperMarketQualificationSourceRights":
        if issuer_token is not _PIT_RIGHTS_ISSUER_TOKEN:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_ISSUER_INVALID")
        capability = object.__new__(cls)
        for name, value in values.items():
            object.__setattr__(capability, name, value)
        return capability

    def revalidate(self, **inputs: Any) -> "PaperMarketQualificationSourceRights":
        owner = self._owner
        if type(owner) is not ObservedPaperMarketData:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return owner.revalidate_qualification_source_rights(self, **inputs)


@_minute_source_preserve_class_identity
@dataclass(frozen=True)
class PhaseOrderResolution:
    """In-process typed result for the first /8 continuous consumer slice.

    The registry reference is deliberately not serializable or shown in repr.
    The diagnostic is a display-only projection and never carries a capability.
    """

    schema_id: str
    order_id: str
    ledger_version: int
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    request: Any
    result: Any
    registry: Any = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        from aq_next.data.paper_phase_evidence import (
            PhaseEvidenceProviderRegistry,
            PhaseEvidenceRequest,
            PhaseEvidenceResult,
            QualifiedPhaseEvidenceCapability,
        )

        if (
            self.schema_id != PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID
            or type(self.order_id) is not str or not self.order_id
            or type(self.ledger_version) is not int or self.ledger_version < 0
            or any(type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None for value in (
                self.terms_digest, self.execution_policy_digest, self.phase_manifest_digest,
            ))
            or type(self.request) is not PhaseEvidenceRequest
            or type(self.result) is not PhaseEvidenceResult
            or self.request.order_id != self.order_id
            or self.result.request_digest != self.request.request_digest
            or (
                self.result.status == "PRESENT"
                and (
                    type(self.registry) is not PhaseEvidenceProviderRegistry
                    or type(self.result.capability) is not QualifiedPhaseEvidenceCapability
                )
            )
        ):
            raise PaperMarketDataError("PHASE_RESOLUTION_INVALID")

    def diagnostic(self) -> dict[str, Any]:
        evidence = self.result.evidence.as_dict() if self.result.evidence is not None else None
        event = evidence.get("event") if type(evidence) is dict else None
        return {
            "schema_id": PAPER_PHASE_DIAGNOSTIC_SCHEMA_ID,
            "order_id": self.order_id,
            "ledger_version": self.ledger_version,
            "terms_digest": self.terms_digest,
            "execution_policy_digest": self.execution_policy_digest,
            "phase_manifest_digest": self.phase_manifest_digest,
            "phase_id": self.request.phase_id,
            "status": self.result.status,
            "code": self.result.code,
            "request_digest": self.request.request_digest,
            "evidence_digest": self.result.evidence.evidence_digest if self.result.evidence else None,
            "physical_identity": None,
            "event_at": event.get("event_at") if type(event) is dict else None,
            "interval_start": event.get("interval_start") if type(event) is dict else None,
            "interval_end": event.get("interval_end") if type(event) is dict else None,
            "available_at": evidence.get("available_at") if type(evidence) is dict else None,
            "action": "NO_LEDGER_COMMAND",
        }


@_minute_source_preserve_class_identity
@dataclass(frozen=True)
class PhaseOrderResolutionV2:
    """Typed `/9` event result, still bound to the original `/8` manifest.

    The registry reference is kept in-process so the Ledger can revalidate the
    exact issued source capability during its final transaction guard. The
    request and result remain the existing `/1` DTOs and are not authority on
    their own.
    """

    schema_id: str
    order_id: str
    ledger_version: int
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    phase_order_contract_id: str
    phase_id: str
    submission_phase_id: str
    evidence_request: Any
    evidence_result: Any
    registry: Any = field(repr=False, compare=False)
    counter_chain_capability: Any = field(default=None, repr=False, compare=False)
    counter_chain_observation: Any = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        from aq_next.data.paper_phase_evidence import (
            PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA,
            PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
            CanonicalPhaseEvidence,
            PhaseEvidenceProviderRegistry,
            PhaseEvidenceRequest,
            PhaseEvidenceResult,
            PhaseCounterChainObservation,
            QualifiedPhaseCounterChainCapability,
            QualifiedPhaseEvidenceCapability,
            canonical_phase_physical_identity,
        )

        digest_values = (
            self.terms_digest,
            self.execution_policy_digest,
            self.phase_manifest_digest,
        )
        expected_submission = (
            "FIXED_PRICE_ACCEPTANCE" if self.phase_id == "FIXED_PRICE_MATCH"
            else self.phase_id
        )
        if (
            self.schema_id != PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID
            or type(self.order_id) is not str or not self.order_id
            or type(self.ledger_version) is not int or self.ledger_version < 0
            or any(type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None
                   for value in digest_values)
            or self.phase_order_contract_id != "AQN-PAPER-PHASE-ORDER/9"
            or self.phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"}
            or self.submission_phase_id != expected_submission
            or type(self.evidence_request) is not PhaseEvidenceRequest
            or type(self.evidence_result) is not PhaseEvidenceResult
            or self.evidence_request.order_id != self.order_id
            or self.evidence_request.phase_id != self.phase_id
            or self.evidence_result.request_digest != self.evidence_request.request_digest
            or (
                self.evidence_result.status in {"PRESENT", "NO_EVENT"}
                and (
                    type(self.registry) is not PhaseEvidenceProviderRegistry
                    or type(self.evidence_result.capability) is not QualifiedPhaseEvidenceCapability
                )
            )
        ):
            raise PaperMarketDataError("PHASE_RESOLUTION_V2_INVALID")

        is_cumulative_paf = (
            self.evidence_request.required_volume_scope
            == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        )
        if not is_cumulative_paf:
            if self.counter_chain_capability is not None or self.counter_chain_observation is not None:
                raise PaperMarketDataError("PHASE_COUNTER_CHAIN_SCOPE_INVALID")
            return

        if self.evidence_result.status != "PRESENT":
            if self.counter_chain_capability is not None or self.counter_chain_observation is not None:
                raise PaperMarketDataError("PHASE_COUNTER_CHAIN_RESOLUTION_INVALID")
            return

        if (
            self.phase_id != "FIXED_PRICE_MATCH"
            or type(self.registry) is not PhaseEvidenceProviderRegistry
            or type(self.evidence_result.evidence) is not CanonicalPhaseEvidence
            or type(self.evidence_result.capability) is not QualifiedPhaseEvidenceCapability
            or type(self.counter_chain_capability) is not QualifiedPhaseCounterChainCapability
            or type(self.counter_chain_observation) is not PhaseCounterChainObservation
        ):
            raise PaperMarketDataError("PHASE_COUNTER_CHAIN_RESOLUTION_INVALID")
        evidence = self.evidence_result.evidence
        capability = self.counter_chain_capability
        observation = self.counter_chain_observation
        if (
            self.evidence_result.capability._registry is not self.registry
            or capability._source_capability._registry is not self.registry
            or observation._registry is not self.registry
            or observation._capability is not capability
        ):
            raise PaperMarketDataError("PHASE_COUNTER_CHAIN_REGISTRY_MISMATCH")
        try:
            values = observation.as_dict()
            capability_projection = capability.as_dict()
            event = evidence.as_dict()["event"]
            volume = event["volume_evidence"]
            normal_capability = self.evidence_result.capability
            if (
                values.get("schema_id") != PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA
                or capability.generation_scope != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
                or values.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
                or values.get("generation_scope") != capability.generation_scope
                or values.get("evidence_class") != capability.evidence_class
                or capability_projection.get("qualification") != (
                    "CONTROLLED" if capability.evidence_class == "CONTROLLED" else "QUALIFIED"
                )
                or capability_projection.get("evidence_class") != values.get("evidence_class")
                or capability.request_digest != self.evidence_request.request_digest
                or capability.evidence_digest != evidence.evidence_digest
                or normal_capability.request_digest != self.evidence_request.request_digest
                or normal_capability.evidence_digest != evidence.evidence_digest
                or values.get("request_digest") != self.evidence_request.request_digest
                or values.get("evidence_digest") != evidence.evidence_digest
                or values.get("provider_contract_id") != capability.provider_contract_id
                or values.get("previous_request_digest") != capability.previous_request_digest
                or values.get("baseline_digest") != capability.baseline_digest
                or values.get("counter_chain_digest") != capability.counter_chain_digest
                or values.get("rights_receipt_digest") != capability.rights_receipt_digest
                or values.get("coverage_digest") != capability.coverage_digest
                or values.get("source_generation") != capability.source_generation
                or values.get("rights_generation") != capability.rights_generation
                or values.get("revocation_generation") != capability.revocation_generation
                or values.get("physical_identity") != list(canonical_phase_physical_identity(evidence))
                or values.get("physical_interval_start") != event.get("interval_start")
                or values.get("physical_interval_end") != event.get("interval_end")
                or values.get("event_at") != event.get("event_at")
                or type(values.get("previous_cumulative_shares")) is not int
                or type(values.get("current_cumulative_shares")) is not int
                or type(values.get("increment_shares")) is not int
                or values.get("increment_shares") <= 0
                or values.get("current_cumulative_shares")
                    - values.get("previous_cumulative_shares") != values.get("increment_shares")
                or volume.get("scope_kind") != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
                or volume.get("unit") != "SHARE"
                or volume.get("quantity") != values.get("increment_shares")
                or volume.get("raw_value") != str(values.get("current_cumulative_shares"))
            ):
                raise PaperMarketDataError("PHASE_COUNTER_CHAIN_BINDING_MISMATCH")
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_COUNTER_CHAIN_OBSERVATION_INVALID") from exc

    @property
    def request(self):
        """Internal convenience alias; the frozen public field is evidence_request."""
        return self.evidence_request

    @property
    def result(self):
        """Internal convenience alias; the frozen public field is evidence_result."""
        return self.evidence_result

    def diagnostic(self) -> dict[str, Any]:
        evidence = self.result.evidence.as_dict() if self.result.evidence is not None else None
        event = evidence.get("event") if type(evidence) is dict else None
        return {
            "schema_id": "AQN-PAPER-PHASE-CONSUMER-DIAGNOSTIC/2",
            "order_id": self.order_id,
            "ledger_version": self.ledger_version,
            "terms_digest": self.terms_digest,
            "execution_policy_digest": self.execution_policy_digest,
            "phase_manifest_digest": self.phase_manifest_digest,
            "phase_order_contract_id": self.phase_order_contract_id,
            "phase_id": self.phase_id,
            "submission_phase_id": self.submission_phase_id,
            "status": self.result.status,
            "code": self.result.code,
            "request_digest": self.request.request_digest,
            "evidence_digest": self.result.evidence.evidence_digest if self.result.evidence else None,
            "event_at": event.get("event_at") if type(event) is dict else None,
            "interval_start": event.get("interval_start") if type(event) is dict else None,
            "interval_end": event.get("interval_end") if type(event) is dict else None,
            "action": "NO_LEDGER_COMMAND",
        }


@_minute_source_preserve_class_identity
@dataclass(frozen=True)
class PhaseOrderTerminalOrderResolutionV2:
    """Process-local wrapper for one cold `/13` source-terminal proof.

    The request is built from the original Ledger's current accepted order and
    fill history.  This DTO is only a transport envelope: Ledger authorization
    still requires the exact Registry-issued capability and repeats its local
    revalidation in the final command guard.
    """

    schema_id: str
    order_id: str
    ledger_version: int
    terms_digest: str
    execution_policy_digest: str
    phase_manifest_digest: str
    request: Any
    result: Any
    registry: Any = field(repr=False, compare=False)

    def __post_init__(self) -> None:
        from aq_next.data.paper_phase_evidence import (
            PhaseEvidenceProviderRegistry,
            PhaseOrderTerminalEvidenceRequestV2,
            PhaseOrderTerminalEvidenceResolutionV2,
            QualifiedPhaseOrderTerminalEvidenceCapabilityV2,
        )

        digests = (self.terms_digest, self.execution_policy_digest, self.phase_manifest_digest)
        if (
            self.schema_id != PAPER_PHASE_TERMINAL_ORDER_RESOLUTION_V2_SCHEMA_ID
            or type(self.order_id) is not str or not self.order_id
            or type(self.ledger_version) is not int or self.ledger_version < 0
            or any(type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None for value in digests)
            or type(self.request) is not PhaseOrderTerminalEvidenceRequestV2
            or type(self.result) is not PhaseOrderTerminalEvidenceResolutionV2
            or self.result.request_digest != self.request.request_digest
            or type(self.registry) is not PhaseEvidenceProviderRegistry
            or (self.result.status == "QUALIFIED" and (
                type(self.result.capability) is not QualifiedPhaseOrderTerminalEvidenceCapabilityV2
                or self.result.capability._registry is not self.registry
                or self.result.capability._request is not self.request
            ))
        ):
            raise PaperMarketDataError("PHASE_TERMINAL_RESOLUTION_V2_INVALID")

    def diagnostic(self) -> dict[str, Any]:
        return {
            "schema_id": self.schema_id,
            "order_id": self.order_id,
            "ledger_version": self.ledger_version,
            "terminal_kind": self.request.terminal_kind,
            "status": self.result.status,
            "code": self.result.code,
            "request_digest": self.request.request_digest,
            "evidence_digest": self.result.evidence.evidence_digest if self.result.evidence else None,
            "action": "NO_LEDGER_COMMAND",
        }


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _safe_price(value: Any) -> str:
    try:
        price = Decimal(str(value)).quantize(_ONE_CENT, rounding=ROUND_HALF_UP)
    except Exception as exc:
        raise PaperMarketDataError("PAPER_QUOTE_INVALID") from exc
    if not price.is_finite() or price <= 0:
        raise PaperMarketDataError("PAPER_QUOTE_INVALID")
    return format(price, "f")


def _quote_time(value: Any) -> datetime:
    if not isinstance(value, str):
        raise PaperMarketDataError("PAPER_QUOTE_TIME_INVALID")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PaperMarketDataError("PAPER_QUOTE_TIME_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parsed = parsed.replace(tzinfo=SHANGHAI)
    return parsed.astimezone(SHANGHAI)


def _partial_quote_time(value: Any) -> datetime:
    """Require an absolute timestamp for the versioned partial-bar contract."""
    if type(value) is not str:
        raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID") from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
    return parsed.astimezone(SHANGHAI)


def _registered_partial_source(provider: Any) -> tuple[str, str] | None:
    """Return a binding only for an explicitly registered exact adapter."""
    with _minute_source_owner_read_scope():
        registration = _REGISTERED_PARTIAL_SOURCE_PROVIDERS.get(type(provider))
    if (
        type(registration) is not tuple
        or len(registration) != 2
        or any(type(value) is not str or not value or value != value.strip()
               for value in registration)
    ):
        return None
    provider_id, provider_contract_id = registration
    if getattr(provider, "provider_id", None) != provider_id:
        return None
    getter = getattr(provider, "partial_bar_evidence_contract", None)
    if not callable(getter):
        return None
    try:
        declared = getter()
    except Exception:
        return None
    expected = {
        "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
        "source_provider_contract_id": provider_contract_id,
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "bar_timestamp_basis": "END",
        "source_volume_unit": "SHARE",
        "price_basis": "RAW",
    }
    if not isinstance(declared, Mapping) or dict(declared) != expected:
        return None
    return provider_id, provider_contract_id


def registered_minute_bar_source_provider_contract_ids() -> tuple[str, ...]:
    """Return current IDs from the curated exact-type source registry."""
    with _minute_source_owner_read_scope():
        contracts: list[str] = []
        for adapter_type, registration in _REGISTERED_PARTIAL_SOURCE_PROVIDERS.items():
            if type(adapter_type) is not type or type(registration) is not tuple or len(registration) != 2:
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
            provider_id, provider_contract_id = registration
            if any(
                type(value) is not str or not value or value != value.strip()
                for value in (provider_id, provider_contract_id)
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
            contracts.append(provider_contract_id)
        if len(contracts) != len(set(contracts)):
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        return tuple(sorted(contracts))


def _registered_minute_bar_source(provider: Any) -> tuple[str, str] | None:
    """Require the legacy exact adapter plus its explicit /7 phase contract."""
    binding = _registered_partial_source(provider)
    if binding is None:
        return None
    getter = getattr(provider, "minute_bar_source_contract", None)
    if not callable(getter):
        return None
    try:
        declared = getter()
    except Exception:
        return None
    provider_id, provider_contract_id = binding
    expected = {
        "contract_id": PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
        "provider_contract_id": provider_contract_id,
        "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
        "volume_unit": "SHARE",
        "price_basis": "RAW",
        "timestamp_basis": "END",
        "interval_seconds": 60,
        "rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
    }
    if not isinstance(declared, Mapping) or dict(declared) != expected:
        return None
    return provider_id, provider_contract_id


def _partial_capacity(volume: int, rate_text: str) -> int:
    """Multiply an accepted decimal rate without context rounding."""
    rate = Decimal(rate_text)
    parts = rate.as_tuple()
    numerator = int("".join(str(digit) for digit in parts.digits) or "0")
    if parts.sign:
        numerator = -numerator
    denominator = 1
    if parts.exponent >= 0:
        numerator *= 10 ** parts.exponent
    else:
        denominator = 10 ** (-parts.exponent)
    return volume * numerator // denominator


def _in_session(value: datetime) -> bool:
    local = value.astimezone(SHANGHAI).time().replace(tzinfo=None)
    return time(9, 30) <= local < time(11, 30) or time(13, 0) <= local < time(15, 0)


def _session_segment(value: datetime) -> str | None:
    local = value.astimezone(SHANGHAI).time().replace(tzinfo=None)
    if time(9, 30) <= local < time(11, 30):
        return "AM"
    if time(13, 0) <= local < time(15, 0):
        return "PM"
    return None


def _valuation_window(reading, *, for_close=False):
    if for_close:
        lower = reading.lower.astimezone(SHANGHAI)
        upper = reading.upper.astimezone(SHANGHAI)
        return (lower.date() == upper.date()
                and time(15, 0) <= lower.time().replace(tzinfo=None)
                and upper.time().replace(tzinfo=None) < time(15, 5))
    return (_session_segment(reading.lower) is not None
            and _session_segment(reading.lower) == _session_segment(reading.upper))


def _configured_replay_observed_bar_identities(
    ledger_snapshot: Mapping[str, Any],
    *,
    instrument_identity: str,
    target_date: str,
) -> set[str]:
    """Return local replay bars already committed or observed by this Ledger.

    A configured local minute row is a one-use simulation opportunity.  The
    Ledger remains the capacity authority; this source-side filter avoids
    repeatedly presenting the same exhausted physical bar to it.
    """
    orders = ledger_snapshot.get("orders")
    if not isinstance(orders, Mapping):
        raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
    identities: set[str] = set()
    for order in orders.values():
        if not isinstance(order, Mapping):
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        terms = order.get("terms")
        if not isinstance(terms, Mapping):
            continue
        try:
            same_order_scope = (
                canonical_instrument_identity(terms.get("instrument_id"))
                == instrument_identity
                and terms.get("target_date") == target_date
            )
        except (TypeError, ValueError, LedgerError):
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID") from None
        if not same_order_scope:
            continue
        progress = order.get("fill_progress")
        if progress is None:
            continue
        if type(progress) is not dict:
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        observations = progress.get("event_observations")
        if type(observations) is not list:
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        for observation in observations:
            if type(observation) is not dict or type(observation.get("raw_facts")) is not dict:
                raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
            facts = observation["raw_facts"]
            try:
                start = _partial_quote_time(facts["bar_start"]).isoformat()
                end = _partial_quote_time(facts["bar_end"]).isoformat()
                interval = facts["reference_interval_seconds"]
            except (KeyError, TypeError, ValueError, PaperMarketDataError) as exc:
                raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID") from exc
            if type(interval) is not int or interval != 60:
                raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
            identities.add(_canonical([
                instrument_identity, target_date, PARTIAL_BAR_PHASE, interval, start, end,
            ]))
    return identities


class _ConfiguredMinuteReplayPartialBinding:
    """One-instance local replay capability; never enters the source registry."""

    def __init__(
        self,
        *,
        owner: object,
        provider: object,
        dataset: object,
        profile_lease: object,
        replay_clock: object,
        account_id: str,
        symbols: tuple[str, ...],
        trading_days: tuple[str, ...],
    ) -> None:
        self.owner = owner
        self.provider = provider
        self.dataset = dataset
        self.profile_lease = profile_lease
        self.replay_clock = replay_clock
        self.account_id = account_id
        self.symbols = symbols
        self.trading_days = trading_days
        self.process_id = os.getpid()
        self.lock = RLock()
        self._last_lower: datetime | None = None
        self._last_upper: datetime | None = None

    def _validate_static_context(
        self, owner: object, ledger_snapshot: Mapping[str, Any] | None,
    ) -> None:
        from aq_next.backtest_replay import REPLAY_BACKTEST_CLOCK, ReplayBacktestClock
        from aq_next.backtest_runner import ReplayCacheMarketProvider
        from aq_next.data.configured_minute_replay import (
            ConfiguredMinuteReplayDataset,
            ConfiguredMinuteReplayInput,
        )
        from aq_next.persistence.ledger import PaperLedgerStore
        from aq_next.persistence.profile_lease import ProfileLease

        if (
            self.process_id != os.getpid()
            or owner is not self.owner
            or owner.provider is not self.provider
            or type(self.provider) is not ReplayCacheMarketProvider
            or type(self.profile_lease) is not ProfileLease
            or type(self.replay_clock) is not ReplayBacktestClock
            or type(self.dataset) not in {
                ConfiguredMinuteReplayDataset, ConfiguredMinuteReplayInput,
            }
            or self.provider._minute_replay_input is not self.dataset
            or self.provider._clock is not self.replay_clock
            or owner._clock is not self.replay_clock
            or self.provider._profile_lease is not self.profile_lease
            or self.provider._cache.profile_lease is not self.profile_lease
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        runtime = getattr(owner, "_runtime", None)
        ledger = getattr(runtime, "_ledger", None)
        try:
            current_ledger_snapshot = ledger.snapshot()
        except Exception as exc:
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY") from exc
        if (
            type(ledger) is not PaperLedgerStore
            or ledger.profile_lease is not self.profile_lease
            or not isinstance(current_ledger_snapshot, Mapping)
            or current_ledger_snapshot.get("account_id") != self.account_id
            or os.path.normcase(os.path.normpath(str(ledger.path.parent)))
                != os.path.normcase(os.path.normpath(str(self.profile_lease.profile_root)))
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        if ledger_snapshot is not None:
            if (
                not isinstance(ledger_snapshot, Mapping)
                or ledger_snapshot.get("account_id") != self.account_id
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_REPLAY_ACCOUNT_MISMATCH")
        try:
            self.profile_lease.assert_owner()
            trading_days = tuple(date.fromisoformat(day) for day in self.trading_days)
            if type(self.dataset) is ConfiguredMinuteReplayDataset:
                self.dataset.validate_run_scope(self.symbols, trading_days)
            else:
                self.dataset.validate_run_scope(
                    symbols=self.symbols, trading_days=trading_days,
                )
            receipt = self.dataset.receipt()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code == "CLOCK_ROLLBACK":
                raise PaperMarketDataError("PAPER_PARTIAL_CLOCK_REGRESSION") from exc
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY") from exc
        if (
            type(receipt) is not dict
            or receipt.get("rights_status") != "UNKNOWN"
            or receipt.get("publisher_available_at_status") != "UNKNOWN"
            or receipt.get("queue_fill_evidence") is not False
            or receipt.get("executable_capacity_evidence") is not False
            or receipt.get("paper_data_eligible") is not False
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        try:
            reading = self.replay_clock()
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code == "CLOCK_ROLLBACK":
                raise PaperMarketDataError("PAPER_PARTIAL_CLOCK_REGRESSION") from exc
            raise PaperMarketDataError("PAPER_PARTIAL_REPLAY_CLOCK_INVALID") from exc
        if reading.origin != REPLAY_BACKTEST_CLOCK:
            raise PaperMarketDataError("PAPER_PARTIAL_REPLAY_CLOCK_INVALID")

    def assert_snapshot_account(
        self, owner: object, ledger_snapshot: Mapping[str, Any],
    ) -> None:
        """Reject cross-account snapshots before looking up an order or a bar."""
        self._validate_static_context(owner, ledger_snapshot)

    def validate(
        self,
        owner: object,
        *,
        ledger_snapshot: Mapping[str, Any] | None,
        reading: ClockReading | None = None,
    ) -> ClockReading:
        self._validate_static_context(owner, ledger_snapshot)
        if reading is None:
            try:
                reading = self.replay_clock()
            except Exception as exc:
                code = getattr(exc, "code", None)
                if code == "CLOCK_ROLLBACK":
                    raise PaperMarketDataError("PAPER_PARTIAL_CLOCK_REGRESSION") from exc
                raise PaperMarketDataError("PAPER_PARTIAL_REPLAY_CLOCK_INVALID") from exc
        if (
            type(reading) is not ClockReading
            or reading.origin != "REPLAY_BACKTEST_CLOCK"
            or reading.lower > reading.upper
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_REPLAY_CLOCK_INVALID")
        with self.lock:
            if (
                self._last_lower is not None and reading.lower < self._last_lower
                or self._last_upper is not None and reading.upper < self._last_upper
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_CLOCK_REGRESSION")
            self._last_lower = reading.lower
            self._last_upper = reading.upper
        return reading


# A trusted clock refuses a reading for a sub-second window while a fresh
# sample settles: a refreshed interval that has not yet caught up to the
# prior one (REALIGNING) or an in-flight refresh that holds the clock lock
# (REFRESHING). Both clear on their own within milliseconds, so a bounded
# re-read turns an otherwise unrecoverable scheduled cycle into a non-event.
# A stale sample or a failed refresh (STALE) is NOT transient -- it needs a
# new NTP round trip -- so it stays fail-closed on the first read.
_TRANSIENT_CLOCK_READ_CODES = frozenset({
    "PAPER_TRUSTED_CLOCK_REALIGNING",
    "PAPER_TRUSTED_CLOCK_REFRESHING",
})
_CLOCK_READ_RETRY_ATTEMPTS = 3
_CLOCK_READ_RETRY_SECONDS = 0.02


def _read_clock_with_transient_retry(
    read_clock: Callable[[], ClockReading],
) -> ClockReading:
    """Read the trusted clock, re-reading only sub-second realignment windows."""
    attempt = 0
    while True:
        try:
            return read_clock()
        except Exception as exc:
            code = getattr(exc, "code", None)
            attempt += 1
            if (
                code not in _TRANSIENT_CLOCK_READ_CODES
                or attempt >= _CLOCK_READ_RETRY_ATTEMPTS
            ):
                raise
        monotonic_time.sleep(_CLOCK_READ_RETRY_SECONDS)

@_minute_source_preserve_class_identity
class ObservedPaperMarketData:
    """One provider-bound data capability for a Paper application."""

    def __init__(
        self,
        symbols: tuple[str, ...],
        clock: Callable[[], ClockReading],
        *,
        financials_provider: Any | None = None,
        provider_factories: tuple[Callable[[], Any], ...] | None = None,
        probe_symbols: tuple[str, ...] | None = None,
        scoped_snapshots: bool = False,
        require_bounded_valuation: bool = False,
        phase_evidence_registry: Any | None = None,
        phase_source_clock: Callable[[], ClockReading] | None = None,
        official_listing_directory_provider: Any | None = None,
    ) -> None:
        self.symbols = tuple(symbols)
        self._probe_symbols = self._validate_scoped_symbols(probe_symbols) if probe_symbols is not None else None
        self._scoped_snapshots = scoped_snapshots is True
        if type(scoped_snapshots) is not bool:
            raise ValueError("PAPER_DATA_SCOPE_MODE_INVALID")
        if type(require_bounded_valuation) is not bool:
            raise ValueError("PAPER_VALUATION_DEADLINE_MODE_INVALID")
        self._require_bounded_valuation = require_bounded_valuation
        self._clock = clock
        self.provider: Any | None = None
        self._runtime: Any | None = None
        self._analysis_snapshot_lock = threading.Lock()
        self.last_error: str | None = None
        self.last_snapshot_provider_call_count = 0
        self.last_market_data_missing_instruments: tuple[str, ...] = ()
        self.last_intraday_missing_instruments: tuple[str, ...] = ()
        self._probe_intraday: tuple[Any, ...] = ()
        self._configured_minute_replay_partial_binding: Any | None = None
        self._financials_provider = financials_provider
        self._phase_evidence_registry = phase_evidence_registry
        self._phase_source_clock = phase_source_clock
        self._qualification_source_rights_generation = 0
        self._qualification_source_rights_issued: dict[
            int,
            tuple[
                PaperMarketQualificationSourceRights,
                str,
                _PITSourceRightsOwnerFactory,
                _PITSourceRightsOwnerContract,
                _PITSourceRightsOwnerGrant,
            ],
        ] = {}
        self._qualification_source_rights_revoked: set[int] = set()
        self.last_qualification_source_rights_error: str | None = None
        self._historical_lineage_lock = RLock()
        # Manual quote previews bind one exact observed row. Their read and
        # commit fence uses the module MINUTE_SOURCE owner fence, then this
        # existing quote/revocation lock. PIT_RIGHTS snapshots and mutations
        # take their owner fence between those locks. This generation remains
        # the manual quote proof authority.
        self._manual_quote_lock = RLock()
        self._manual_quote_generation = 0
        self._daily_acquisition_lock = RLock()
        self._daily_acquisition_receipts: dict[str, Any] = {}
        self._historical_lineage_issued: dict[int, HistoricalSnapshotLineage] = {}
        self._historical_lineage_revoked: set[int] = set()
        self.last_financial_issues: tuple[str, ...] = ()
        # Explicit bindings pin one bundled adapter. Legacy/default bindings
        # preserve the ordered fallback, but cannot silently switch vendors
        # after a user selected one.
        self._provider_factories = (
            (EfinanceAshareProvider, AkshareAshareProvider)
            if provider_factories is None
            else tuple(provider_factories)
        )
        # A distinct, lazy current-listing reader. Constructing it grants no
        # source right and performs no transport, clock or DATA call.
        self._daily_listing_provider = None
        self._daily_listing_provider_issued = None
        self._daily_listing_fetch_issued = None
        from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory

        if (len(self._provider_factories) == 1
                and type(self._provider_factories[0]) is ConfiguredDailyPaperFactory):
            from aq_next.data.personal_research_source import personal_source_policy

            listing_provider = None
            if personal_source_policy(self) is not None:
                if official_listing_directory_provider is not None:
                    from aq_next.data.official_listing_dates import OfficialListingDateProvider

                    listing_provider = OfficialListingDateProvider(
                        directory_provider=official_listing_directory_provider,
                        profile_lease=self._provider_factories[0]._profile_lease,
                        clock=self._daily_listing_capture_clock,
                    )
            else:
                from aq_next.data.eastmoney_listing_dates import EastmoneyListingDateProvider

                listing_provider = EastmoneyListingDateProvider(clock=self._daily_listing_capture_clock)
            if listing_provider is not None:
                self._daily_listing_provider = listing_provider
                self._daily_listing_provider_issued = (listing_provider, listing_provider.binding_snapshot())
                self._daily_listing_fetch_issued = type(listing_provider).fetch

    @property
    def provider_id(self) -> str | None:
        return self.provider.provider_id if self.provider is not None else None

    @property
    def configured_provider_factory_types(self) -> tuple[type, ...]:
        """Return exact class factories without constructing a provider."""
        return tuple(
            factory for factory in self._provider_factories
            if type(factory) is type
        )

    def _reading(self) -> ClockReading:
        try:
            reading = _read_clock_with_transient_retry(self._clock)
            if not isinstance(reading, ClockReading):
                raise TypeError
            return reading
        except Exception as exc:
            # Preserve the trusted clock's stable fail-closed reason (for
            # example a stale sample or NTP refresh failure). Collapsing every
            # clock fault to one generic code made a scheduled cycle
            # unrecoverably opaque in the scheduler's immutable outcome.
            code = getattr(exc, "code", None)
            if isinstance(code, str) and code.isascii() and code.replace("_", "").isalnum():
                raise PaperMarketDataError(code) from exc
            raise PaperMarketDataError("PAPER_CLOCK_READING_INVALID") from exc

    def _now(self) -> datetime:
        return self._reading().lower.astimezone(SHANGHAI)

    def simulation_closeout_contract(
        self, policy_id: str = PAPER_SIMULATED_COMMIT_DEADLINE
    ) -> Mapping[str, Any] | None:
        """Only the installed minute adapters attest this reference contract."""
        if not isinstance(self.provider, (EfinanceAshareProvider, AkshareAshareProvider)) or not self.provider_id:
            return None
        if policy_id not in {
            LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
            PAPER_SIMULATED_COMMIT_DEADLINE,
        }:
            return None
        contract = {
            "policy_id": policy_id,
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
        }
        if policy_id == PAPER_SIMULATED_COMMIT_DEADLINE:
            contract["capacity_policy_id"] = PAPER_SIMULATED_BAR_VOLUME_BUDGET
        return contract

    def partial_simulation_closeout_contract(self) -> Mapping[str, Any] | None:
        """Expose a source binding or this owner-scoped simulated replay route."""
        replay_binding = self._configured_minute_replay_partial_binding
        if replay_binding is not None:
            replay_binding.validate(self, ledger_snapshot=None)
            return {
                "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
                "execution_mode": "PAPER_SIMULATION",
                "reference_interval_seconds": 60,
                "timestamp_alignment": "MINUTE",
                "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
                "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
                "source_provider_contract_id": (
                    _CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID
                ),
            }
        binding = _registered_partial_source(self.provider)
        if binding is None:
            return None
        _provider_id, provider_contract_id = binding
        return {
            "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
            "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            "source_provider_contract_id": provider_contract_id,
        }

    def minute_bar_source_contract(self) -> Mapping[str, Any] | None:
        """Expose the active provider's exact /7 source and phase binding."""
        binding = _registered_minute_bar_source(self.provider)
        if binding is None:
            return None
        _provider_id, provider_contract_id = binding
        return {
            "contract_id": PAPER_MINUTE_BAR_SOURCE_CONTRACT_ID,
            "provider_contract_id": provider_contract_id,
            "phase_contract_id": PAPER_CONTINUOUS_BAR_PHASE_CONTRACT_ID,
            "volume_unit": "SHARE",
            "price_basis": "RAW",
            "timestamp_basis": "END",
            "interval_seconds": 60,
            "rule_version": PAPER_CONTINUOUS_BAR_RULE_VERSION,
        }

    def resolve_phase_order(
        self, ledger_snapshot: Mapping[str, Any], order_id: str
    ) -> PhaseOrderResolution:
        """Resolve a single /8 CONTINUOUS request without manufacturing authority.

        The request is reconstructed from one immutable Ledger snapshot.  The
        public phase registry is descriptive and its current production
        catalog is empty, so this path returns NOT_READY without invoking its
        acquisition clock or any adapter.  A future catalog must issue the
        typed capability itself; a row's self-declared source IDs are not
        enough.
        """
        from aq_next.data.paper_phase_evidence import (
            PHASE_REQUEST_SCHEMA,
            PhaseEvidenceProviderRegistry,
            PhaseEvidenceRequest,
            PhaseEvidenceResult,
        )
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
        from aq_next.persistence.ledger import (
            PAPER_PHASE_EVIDENCE_CONTRACT_ID,
            phase_continuous_source_capability,
            instant,
        )

        if type(ledger_snapshot) is not dict or type(order_id) is not str or not order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        version = ledger_snapshot.get("version")
        orders = ledger_snapshot.get("orders")
        order = orders.get(order_id) if type(orders) is dict else None
        if type(version) is not int or type(order) is not dict or order.get("order_id") != order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_BINDING_INVALID")
        state = order.get("state")
        if state not in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_NOT_PENDING")
        raw_terms = order.get("terms")
        try:
            if type(raw_terms) is not dict:
                raise ValueError
            terms = OrderTerms(**raw_terms)
            if (
                terms.fill_policy_id != PAPER_PARTIAL_FILL
                or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
                or type(terms.phase_manifest_digest) is not str
            ):
                raise ValueError
            raw_manifest = ledger_snapshot["policy_bindings"][terms.policy_id]
            if type(raw_manifest) is not str:
                raise ValueError
            manifest = json.loads(raw_manifest)
            if type(manifest) is not dict or _canonical(manifest) != raw_manifest:
                raise ValueError
            policy = paper_default_policy_from_manifest(manifest)
            source = phase_continuous_source_capability(manifest)
            policy_digest = hashlib.sha256(_canonical(manifest).encode("utf-8")).hexdigest()
            terms_digest = hashlib.sha256(_canonical(terms.persisted()).encode("utf-8")).hexdigest()
            if (
                source is None
                or manifest.get("implementation") != "paper-default-policy/8"
                or order.get("execution_policy_digest") != policy_digest
                or terms.phase_manifest_digest != source["phase_manifest_digest"]
                or terms.policy_id != policy.policy_id
                or terms.target_date != date.fromisoformat(terms.target_date).isoformat()
            ):
                raise ValueError
            block = manifest["phase_execution"]
            continuous = next(
                row for row in block["phases"] if row.get("phase_id") == "CONTINUOUS"
            )
            if not source["provider_contract_ids"]:
                raise ValueError
            provider_contract_id = source["provider_contract_ids"][0]
            if provider_contract_id not in continuous["source_provider_contract_ids"]:
                raise ValueError
            accepted_at = instant(order["accepted_at"])
            freeze_at = instant(order["freeze_at"])
            settle_by = instant(terms.settle_by)
            progress = order.get("fill_progress")
            if type(progress) is not dict:
                raise ValueError
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID") from exc

        try:
            reading = self._reading()
            if type(reading) is not ClockReading or reading.lower > reading.upper:
                raise PaperMarketDataError("PHASE_EXECUTION_CLOCK_UNTRUSTED")
            target = date.fromisoformat(terms.target_date)
            if (
                reading.lower.astimezone(SHANGHAI).date() != target
                or reading.upper.astimezone(SHANGHAI).date() != target
            ):
                raise PaperMarketDataError("PHASE_EXECUTION_CLOCK_DATE_MISMATCH")
            phase_end = datetime.combine(target, time(14, 57), SHANGHAI)
            phase_end = min(phase_end, freeze_at)
            query_end = min(reading.lower, phase_end)
            if accepted_at >= query_end:
                raise PaperMarketDataError("PHASE_NO_CLOSED_INTERVAL")
            exchange_by_instrument = {"SH": "SSE", "SZ": "SZSE", "BJ": "BSE"}
            instrument_market = canonical_instrument_identity(terms.instrument_id).split(".")[1]
            exchange = exchange_by_instrument.get(instrument_market)
            if exchange is None:
                raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID")
            request = PhaseEvidenceRequest(
                schema_id=PHASE_REQUEST_SCHEMA,
                order_id=order_id,
                execution_policy_digest=policy_digest,
                phase_id="CONTINUOUS",
                exchange=exchange,
                instrument_id=canonical_instrument_identity(terms.instrument_id),
                target_date=terms.target_date,
                order_kind="LIMIT",
                accepted_at=accepted_at.isoformat(),
                phase_opportunity_end_at=phase_end.isoformat(),
                knowledge_cutoff=reading.lower.isoformat(),
                query_window_start=accepted_at.isoformat(),
                query_window_end=query_end.isoformat(),
                event_model="VERIFIED_60S_INTERVAL",
                required_volume_scope="NONOVERLAP_60S_SHARE",
                close_status_time=None,
                requested_at=reading,
            )
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID") from exc

        registry = self._phase_evidence_registry
        if registry is None:
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_PROVIDER_NOT_READY",
            )
        elif type(registry) is not PhaseEvidenceProviderRegistry:
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_PROVIDER_NOT_READY",
            )
        elif not callable(self._phase_source_clock):
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_MARKET_CONTEXT_NOT_READY",
            )
        else:
            try:
                result = registry.issue_phase_evidence(
                    provider_contract_id,
                    request,
                    source_clock=self._phase_source_clock,
                )
                if type(result) is not PhaseEvidenceResult:
                    raise PaperMarketDataError("PHASE_RESULT_INVALID")
                if result.status == "PRESENT":
                    registry.revalidate_capability(result.capability, request)
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                    code = "PHASE_EVIDENCE_UNRESOLVED"
                result = PhaseEvidenceResult("ERROR", request.request_digest, None, None, None, code)

        return PhaseOrderResolution(
            schema_id=PAPER_PHASE_ORDER_RESOLUTION_SCHEMA_ID,
            order_id=order_id,
            ledger_version=version,
            terms_digest=terms_digest,
            execution_policy_digest=policy_digest,
            phase_manifest_digest=source["phase_manifest_digest"],
            request=request,
            result=result,
            registry=registry,
        )

    def resolve_phase_order_v2(
        self, ledger_snapshot: Mapping[str, Any], order_id: str
    ) -> PhaseOrderResolutionV2:
        """Resolve an OPEN/CLOSE auction or PAF `/9` request from one bound Ledger.

        The resolver consumes only the original `/8` manifest plus `/9` order
        fields.  It does not fetch minute data or construct exchange fills. A
        missing production issuer remains NOT_READY; cumulative PAF stays
        blocked until its source owner can authenticate the baseline chain.
        """
        from aq_next.data.paper_phase_evidence import (
            PHASE_REQUEST_SCHEMA,
            PhaseEvidenceProviderRegistry,
            PhaseEvidenceRequest,
            PhaseEvidenceResult,
            validate_phase_manifest_block,
        )
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
        from aq_next.execution.paper_phase_orders import (
            PAPER_PHASE_ORDER_CONTRACT_ID,
            build_phase_request,
            consume_cumulative_paf_counter_chain,
            phase_order_spec_from_manifest,
            phase_order_window,
        )
        from aq_next.persistence.ledger import (
            PAPER_PHASE_EVIDENCE_CONTRACT_ID,
            PAPER_PARTIAL_FILL,
            DECLARED_CAPACITY_EVENT_ALLOCATION,
            phase_continuous_source_capability,
            partial_fill_capability,
            simulation_closeout_capability,
            fixed_price_acceptance_windows,
            canonical,
            instant,
        )

        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        runtime_ledger = getattr(self._runtime, "_ledger", None)
        snapshot_reader = getattr(runtime_ledger, "snapshot", None)
        if not callable(snapshot_reader):
            raise PaperMarketDataError("PHASE_RUNTIME_LEDGER_BINDING_INVALID")
        if type(ledger_snapshot) is not dict or type(order_id) is not str or not order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        try:
            current_snapshot = snapshot_reader()
            if type(current_snapshot) is not dict or canonical(current_snapshot) != canonical(ledger_snapshot):
                raise PaperMarketDataError("PHASE_LEDGER_VERSION_CHANGED")
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_RUNTIME_LEDGER_BINDING_INVALID") from exc

        version = ledger_snapshot.get("version")
        orders = ledger_snapshot.get("orders")
        order = orders.get(order_id) if type(orders) is dict else None
        if type(version) is not int or type(order) is not dict or order.get("order_id") != order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_BINDING_INVALID")
        if order.get("state") not in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_NOT_PENDING")

        try:
            raw_terms = order.get("terms")
            if type(raw_terms) is not dict:
                raise ValueError
            terms = OrderTerms(**raw_terms)
            phase_id = terms.phase_id
            if (
                terms.fill_policy_id != PAPER_PARTIAL_FILL
                or terms.phase_evidence_contract_id != PAPER_PHASE_EVIDENCE_CONTRACT_ID
                or terms.phase_order_contract_id != PAPER_PHASE_ORDER_CONTRACT_ID
                or phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"}
                or type(terms.phase_manifest_digest) is not str
            ):
                raise ValueError
            raw_manifest = ledger_snapshot["policy_bindings"][terms.policy_id]
            if type(raw_manifest) is not str:
                raise ValueError
            manifest = json.loads(raw_manifest)
            if type(manifest) is not dict or _canonical(manifest) != raw_manifest:
                raise ValueError
            policy = paper_default_policy_from_manifest(manifest)
            source = phase_continuous_source_capability(manifest)
            partial = partial_fill_capability(manifest)
            closeout = simulation_closeout_capability(manifest)
            policy_digest = hashlib.sha256(_canonical(manifest).encode("utf-8")).hexdigest()
            terms_digest = hashlib.sha256(_canonical(terms.persisted()).encode("utf-8")).hexdigest()
            if (
                source is None
                or partial is None
                or closeout is None
                or manifest.get("implementation") != "paper-default-policy/8"
                or order.get("execution_policy_digest") != policy_digest
                or terms.phase_manifest_digest != source["phase_manifest_digest"]
                or terms.policy_id != policy.policy_id
                or terms.fill_policy_id != partial["policy_id"]
                or terms.simulation_closeout_policy_id != closeout["policy_id"]
                or terms.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION
                or terms.target_date != date.fromisoformat(terms.target_date).isoformat()
            ):
                raise ValueError
            block = manifest["phase_execution"]
            phase_block = validate_phase_manifest_block(
                block,
                expected_minute_source_ids=tuple(source["provider_contract_ids"]),
                expected_minute_participation_rate=partial["participation_rate"],
            )
            spec = phase_order_spec_from_manifest(phase_block, phase_id)
            if spec.manifest_digest != terms.phase_manifest_digest:
                raise ValueError
            row = next(
                item for item in phase_block.as_dict()["phases"]
                if item["phase_id"] == phase_id
            )
            if row["order_kind"] != ("CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT"):
                raise ValueError
            provider_ids = tuple(row["source_provider_contract_ids"])
            accepted_at = instant(order["accepted_at"])
            freeze_at = instant(order["freeze_at"])
            settle_by = instant(terms.settle_by)
            progress = order.get("fill_progress")
            calendars = ledger_snapshot.get("calendar_bindings")
            calendar_days = calendars.get(terms.calendar_id) if type(calendars) is dict else None
            if type(calendar_days) is not list or terms.target_date not in calendar_days:
                raise ValueError
            if type(progress) is not dict:
                raise ValueError
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID") from exc

        try:
            reading = self._reading()
            if type(reading) is not ClockReading or reading.lower > reading.upper:
                raise PaperMarketDataError("PHASE_EXECUTION_CLOCK_UNTRUSTED")
            target = date.fromisoformat(terms.target_date)
            if (
                reading.lower.astimezone(SHANGHAI).date() != target
                or reading.upper.astimezone(SHANGHAI).date() != target
            ):
                raise PaperMarketDataError("PHASE_EXECUTION_CLOCK_DATE_MISMATCH")
            window = phase_order_window(
                phase_id,
                terms.target_date,
                reading,
                order_kind=spec.order_kind,
                instrument_id=canonical_instrument_identity(terms.instrument_id),
            )
            if window.status != "PLANNABLE":
                raise PaperMarketDataError(window.code)
            if phase_id == "FIXED_PRICE_MATCH":
                acceptance_windows = fixed_price_acceptance_windows(
                    canonical_instrument_identity(terms.instrument_id), terms.target_date
                )
                matching_windows = [
                    (start, end)
                    for start, end in acceptance_windows
                    if start <= accepted_at.astimezone(SHANGHAI) < end
                ]
                if len(matching_windows) != 1:
                    raise PaperMarketDataError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
                submit_start, submit_end = matching_windows[0]
                if (
                    terms.market_session_start != submit_start.isoformat()
                    or terms.market_session_end != submit_end.isoformat()
                    or instant(terms.expires_at)
                    != datetime.combine(target, time(15, 30), SHANGHAI)
                ):
                    raise PaperMarketDataError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
                query_end = min(reading.lower.astimezone(SHANGHAI), window.opportunity_end)
                query_start = max(accepted_at.astimezone(SHANGHAI), window.start)
            else:
                if not window.start <= accepted_at.astimezone(SHANGHAI) < window.end:
                    raise PaperMarketDataError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
                query_end = window.opportunity_end
                query_start = accepted_at.astimezone(SHANGHAI)
            if query_start >= query_end:
                raise PaperMarketDataError("PHASE_NO_CLOSED_INTERVAL")
            request = build_phase_request(
                spec=spec,
                window=window,
                order_id=order_id,
                execution_policy_digest=policy_digest,
                instrument_id=canonical_instrument_identity(terms.instrument_id),
                target_date=terms.target_date,
                accepted_at=accepted_at,
                freeze_at=query_end,
                knowledge_cutoff=reading.lower,
                requested_at=reading,
            )
            if instant(request.query_window_start) != query_start.astimezone(timezone.utc):
                raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID")
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PHASE_REQUEST_BINDING_INVALID") from exc

        registry = self._phase_evidence_registry
        counter_chain_readiness = None
        result = None
        if not provider_ids:
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_PROVIDER_NOT_READY",
            )
        elif type(registry) is not PhaseEvidenceProviderRegistry:
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_PROVIDER_NOT_READY",
            )
        elif not callable(self._phase_source_clock):
            result = PhaseEvidenceResult(
                "NOT_READY", request.request_digest, None, None, None,
                "PHASE_MARKET_CONTEXT_NOT_READY",
            )
        else:
            try:
                result = registry.issue_phase_evidence(
                    provider_ids[0], request, source_clock=self._phase_source_clock,
                )
                if type(result) is not PhaseEvidenceResult:
                    raise PaperMarketDataError("PHASE_RESULT_INVALID")
                if result.status in {"PRESENT", "NO_EVENT"}:
                    registry.revalidate_capability(result.capability, request)
                if (
                    request.required_volume_scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
                    and result.status == "PRESENT"
                ):
                    counter_chain_readiness = consume_cumulative_paf_counter_chain(
                        registry=registry,
                        provider_contract_id=provider_ids[0],
                        request=request,
                    )
                    if (
                        counter_chain_readiness.status != "QUALIFIED"
                        or counter_chain_readiness.counter_chain_registry is not registry
                        or counter_chain_readiness.counter_chain_request is not request
                        or counter_chain_readiness.counter_chain_capability is None
                        or counter_chain_readiness.counter_chain_observation is None
                        or counter_chain_readiness.counter_chain_observation.evidence_digest
                            != result.evidence.evidence_digest
                    ):
                        code = counter_chain_readiness.code or "PHASE_COUNTER_CHAIN_NOT_READY"
                        if (
                            counter_chain_readiness.counter_chain_registry is registry
                            and counter_chain_readiness.counter_chain_request is request
                            and counter_chain_readiness.counter_chain_capability is not None
                            and counter_chain_readiness.counter_chain_observation is not None
                            and counter_chain_readiness.counter_chain_observation.evidence_digest
                                != result.evidence.evidence_digest
                        ):
                            code = "PHASE_COUNTER_CHAIN_EVIDENCE_MISMATCH"
                        result = PhaseEvidenceResult(
                            "NOT_READY", request.request_digest, None, None, None, code,
                        )
                        counter_chain_readiness = None
            except Exception as exc:
                code = getattr(exc, "code", None)
                if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                    code = "PHASE_EVIDENCE_UNRESOLVED"
                result = PhaseEvidenceResult("ERROR", request.request_digest, None, None, None, code)

        return PhaseOrderResolutionV2(
            schema_id=PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID,
            order_id=order_id,
            ledger_version=version,
            terms_digest=terms_digest,
            execution_policy_digest=policy_digest,
            phase_manifest_digest=source["phase_manifest_digest"],
            phase_order_contract_id=PAPER_PHASE_ORDER_CONTRACT_ID,
            phase_id=phase_id,
            submission_phase_id=(
                "FIXED_PRICE_ACCEPTANCE" if phase_id == "FIXED_PRICE_MATCH" else phase_id
            ),
            evidence_request=request,
            evidence_result=result,
            registry=registry,
            counter_chain_capability=(
                counter_chain_readiness.counter_chain_capability
                if counter_chain_readiness is not None else None
            ),
            counter_chain_observation=(
                counter_chain_readiness.counter_chain_observation
                if counter_chain_readiness is not None else None
            ),
        )

    def resolve_phase_terminal_order_v2(
        self, ledger_snapshot: Mapping[str, Any], order_id: str, command_key: str,
        terminal_kind: str,
    ) -> PhaseOrderTerminalOrderResolutionV2:
        """Ask the original phase Registry for a cold `/13` terminal proof.

        Ledger constructs the request from its accepted Terms, version, and
        complete durable fill history. This adapter neither reconstructs a
        capability from a receipt nor substitutes the selection context for
        terminal source evidence.
        """
        from aq_next.data.paper_phase_evidence import (
            PhaseEvidenceProviderRegistry,
            PhaseOrderTerminalEvidenceResolutionV2,
        )
        from aq_next.persistence.ledger import canonical

        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        ledger = getattr(self._runtime, "_ledger", None)
        snapshot_reader = getattr(ledger, "snapshot", None)
        request_builder = getattr(ledger, "phase_terminal_request_v2", None)
        if not callable(snapshot_reader) or not callable(request_builder):
            raise PaperMarketDataError("PHASE_RUNTIME_LEDGER_BINDING_INVALID")
        if (
            type(ledger_snapshot) is not dict
            or type(order_id) is not str or not order_id
            or type(command_key) is not str or not command_key
        ):
            raise PaperMarketDataError("PHASE_TERMINAL_ORDER_BINDING_INVALID")
        try:
            current = snapshot_reader()
            if type(current) is not dict or canonical(current) != canonical(ledger_snapshot):
                raise PaperMarketDataError("PHASE_LEDGER_VERSION_CHANGED")
            request = request_builder(
                order_id, command_key, terminal_kind, ledger_snapshot=current,
            )
        except PaperMarketDataError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and re.fullmatch(r"[A-Z0-9_]+", code):
                raise PaperMarketDataError(code) from exc
            raise PaperMarketDataError("PHASE_TERMINAL_ORDER_BINDING_INVALID") from exc

        registry = self._phase_evidence_registry
        if type(registry) is not PhaseEvidenceProviderRegistry:
            raise PaperMarketDataError("PHASE_PROVIDER_NOT_READY")
        try:
            result = registry.issue_phase_order_terminal_evidence_v2(request)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_TERMINAL_SOURCE_UNRESOLVED"
            result = PhaseOrderTerminalEvidenceResolutionV2(
                "ERROR", request.request_digest, None, None, code,
            )
        if (
            type(result) is not PhaseOrderTerminalEvidenceResolutionV2
            or result.request_digest != request.request_digest
        ):
            raise PaperMarketDataError("PHASE_TERMINAL_RESOLUTION_V2_INVALID")
        order = current.get("orders", {}).get(order_id)
        if type(order) is not dict:
            raise PaperMarketDataError("PHASE_TERMINAL_ORDER_BINDING_INVALID")
        terms = OrderTerms(**order["terms"])
        raw_manifest = current.get("policy_bindings", {}).get(terms.policy_id)
        if type(raw_manifest) is not str:
            raise PaperMarketDataError("PHASE_POLICY_BINDING_INVALID")
        policy_digest = hashlib.sha256(raw_manifest.encode("utf-8")).hexdigest()
        terms_digest = hashlib.sha256(_canonical(terms.persisted()).encode("utf-8")).hexdigest()
        return PhaseOrderTerminalOrderResolutionV2(
            schema_id=PAPER_PHASE_TERMINAL_ORDER_RESOLUTION_V2_SCHEMA_ID,
            order_id=order_id,
            ledger_version=current["version"],
            terms_digest=terms_digest,
            execution_policy_digest=policy_digest,
            phase_manifest_digest=terms.phase_manifest_digest,
            request=request,
            result=result,
            registry=registry,
        )

    def _validate_scoped_symbols(self, symbols: tuple[str, ...]) -> tuple[str, ...]:
        if type(symbols) is not tuple or not symbols or len(symbols) > 8:
            raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_INVALID")
        if any(type(symbol) is not str for symbol in symbols) or len(set(symbols)) != len(symbols):
            raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_INVALID")
        try:
            authorized_symbols = self.symbols
            if getattr(self, "_runtime", None) is not None and self._daily_price_mode():
                from aq_next.daily_scope_source import daily_source_selected_spec, daily_source_read_symbols

                selected_spec = daily_source_selected_spec(self)
                authorized_symbols = daily_source_read_symbols(self, selected_spec)
            authorized = {_instrument_id(_plain_symbol(symbol)) for symbol in authorized_symbols}
        except (FreeMarketDataError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_DATA_AUTHORITY_INVALID") from exc
        for symbol in symbols:
            try:
                instrument_id = _instrument_id(_plain_symbol(symbol))
                _prefix, exchange, code = instrument_id.split(".")
                if symbol != f"{code}.{exchange}":
                    raise ValueError
            except (FreeMarketDataError, TypeError, ValueError) as exc:
                raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_INVALID") from exc
            if instrument_id not in authorized:
                raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED")
        return symbols

    def _request_symbols(self, symbols: tuple[str, ...] | None) -> tuple[str, ...]:
        if symbols is None:
            return self.symbols
        return self._validate_scoped_symbols(symbols)

    def _symbols_for_instrument(self, instrument_id: str) -> tuple[str, ...] | None:
        if not self._scoped_snapshots:
            return None
        for symbol in self.symbols:
            try:
                if _instrument_id(_plain_symbol(symbol)) == instrument_id:
                    return (symbol,)
            except (FreeMarketDataError, TypeError, ValueError):
                continue
        raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED")

    def _fetch(
        self, provider: Any, *, now: datetime, symbols: tuple[str, ...] | None = None
    ) -> tuple[tuple[DailyQuote, ...], tuple[DailyQuote, ...], tuple[Any, ...]]:
        request_symbols = self._request_symbols(symbols)
        begin = (now.date() - timedelta(days=180)).isoformat()
        # Only days whose daily bar is already published.  A bar for a day that
        # has not closed yet is not knowable at ``now``, and requesting it would
        # either smuggle it into research or block the snapshot outright.
        daily_end = latest_available_trade_date(now).isoformat()
        try:
            raw = provider.fetch_daily(request_symbols, begin=begin, end=daily_end, adjusted=False)
            adjusted = provider.fetch_daily(request_symbols, begin=begin, end=daily_end, adjusted=True)
        except FreeMarketDataError as exc:
            if exc.code == "FREE_DATA_BSE_HISTORY_MISSING":
                self.last_market_data_missing_instruments = tuple(sorted(
                    _instrument_id(_plain_symbol(symbol))
                    for symbol in request_symbols
                    if _instrument_id(_plain_symbol(symbol)).startswith("CN.BJ.")
                ))
            raise
        try:
            if isinstance(provider, EfinanceAshareProvider):
                intraday = provider.fetch_intraday(
                    request_symbols, begin=now.date().isoformat(), end=now.date().isoformat(), minutes=1
                )
            else:
                intraday = provider.fetch_intraday(request_symbols, minutes=1)
        except FreeMarketDataError as exc:
            if exc.code == "FREE_DATA_BSE_INTRADAY_MISSING":
                self.last_intraday_missing_instruments = tuple(sorted(
                    _instrument_id(_plain_symbol(symbol))
                    for symbol in request_symbols
                    if _instrument_id(_plain_symbol(symbol)).startswith("CN.BJ.")
                ))
            raise
        expected_intraday = {
            _instrument_id(_plain_symbol(symbol)) for symbol in request_symbols
        }
        intraday_covered = {
            row.instrument_id if isinstance(row, MinuteQuote)
            else row.get("instrument_id") if isinstance(row, Mapping) else None
            for row in intraday
        }
        self.last_intraday_missing_instruments = tuple(sorted(
            item for item in expected_intraday - intraday_covered if item is not None
        ))
        if not raw or not adjusted or not intraday:
            raise PaperMarketDataError("PAPER_MARKET_DATA_EMPTY")
        return tuple(raw), tuple(adjusted), tuple(intraday)

    def _align_daily(
        self,
        raw: tuple[DailyQuote, ...],
        adjusted: tuple[DailyQuote, ...],
        *,
        symbols: tuple[str, ...] | None = None,
        record_diagnostics: bool = True,
    ) -> tuple[tuple[DailyQuote, ...], tuple[DailyQuote, ...]]:
        """Keep only dates proven by both price bases.

        Tencent and Eastmoney raw/qfq endpoints can disagree at the edge of
        the requested range. Dropping an unmatched edge row is safe; pairing
        a raw row with a made-up adjusted value is not. Every configured
        instrument must still retain at least one common row.
        """
        raw_keys = {(row.instrument_id, row.trade_date) for row in raw}
        adjusted_keys = {(row.instrument_id, row.trade_date) for row in adjusted}
        common = raw_keys & adjusted_keys
        expected = {
            _instrument_id(_plain_symbol(symbol))
            for symbol in self._request_symbols(symbols)
        }
        covered = {instrument_id for instrument_id, _trade_date in common}
        if not common or not expected.issubset(covered):
            missing = tuple(sorted(expected - covered))
            if record_diagnostics:
                self.last_market_data_missing_instruments = missing
            if any(instrument_id.startswith("CN.BJ.") for instrument_id in missing):
                raise PaperMarketDataError("PAPER_MARKET_DATA_BSE_COVERAGE_MISSING")
            raise PaperMarketDataError("PAPER_MARKET_DATA_COVERAGE_MISMATCH")
        if record_diagnostics:
            self.last_market_data_missing_instruments = ()
        return (
            tuple(row for row in raw if (row.instrument_id, row.trade_date) in common),
            tuple(row for row in adjusted if (row.instrument_id, row.trade_date) in common),
        )

    def probe(self) -> bool:
        """Select one source and verify daily plus timestamped minute data."""
        _minute_source_assert_mutation_available()
        probe_symbols = self._probe_symbols if self._probe_symbols is not None else self.symbols
        if not probe_symbols:
            self.last_error = "PAPER_DATA_SYMBOL_SCOPE_EMPTY"
            return False
        if not self._provider_factories:
            self.last_error = "PAPER_DATA_PROVIDER_ADAPTER_UNAVAILABLE"
            return False
        now = self._now()
        failures: list[str] = []
        for factory in self._provider_factories:
            try:
                provider = factory()
                if (
                    self._require_bounded_valuation
                    and getattr(provider, "supports_bounded_valuation", False) is not True
                ):
                    failures.append("PAPER_VALUATION_DEADLINE_UNSUPPORTED")
                    continue
                request_scope = self._probe_symbols
                raw, adjusted, intraday = self._fetch(provider, now=now, symbols=request_scope)
                raw, adjusted = self._align_daily(raw, adjusted, symbols=request_scope)
                reading = self._reading()
                observed_at = reading.upper.astimezone(SHANGHAI)
                provider.snapshot_document(
                    raw,
                    adjusted,
                    snapshot_id="PAPER-PROBE",
                    revision_id="PAPER-PROBE-REV",
                    snapshot_at=observed_at,
                    observed_at=observed_at,
                )
                _minute_source_select_provider(self, provider)
                if self._financials_provider is None:
                    if reading.origin == "REPLAY_BACKTEST_CLOCK":
                        # A replay timestamp is a logical knowledge cutoff,
                        # not the acquisition time of a current financial
                        # response.  With no injected historical provider,
                        # leave the source explicitly missing instead of
                        # constructing an Eastmoney client that would sign a
                        # current response with the replay clock.
                        self.last_financial_issues = ("FINANCIALS_MISSING",)
                    else:
                        from aq_next.data.observed_financials import ObservedFinancialsProvider
                        self._financials_provider = ObservedFinancialsProvider(
                            clock=lambda: self._reading().upper.astimezone(SHANGHAI)
                        )
                self._probe_intraday = intraday
                self.last_error = None
                return True
            except (FreeMarketDataError, PaperMarketDataError) as exc:
                failures.append(getattr(exc, "code", type(exc).__name__))
            except Exception as exc:
                failures.append(type(exc).__name__)
        _minute_source_select_provider(self, None)
        self._probe_intraday = ()
        self.last_error = failures[-1] if failures else "PAPER_MARKET_DATA_UNAVAILABLE"
        return False

    def bind_runtime(self, runtime: Any) -> None:
        if runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        if self._runtime is not None and self._runtime is not runtime:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_REBIND_REJECTED")
        self._runtime = runtime

    def bind_configured_minute_replay_partial_source(
        self,
        *,
        provider: Any,
        dataset: Any,
        profile_lease: Any,
        replay_clock: Any,
        account_id: str,
        symbols: tuple[str, ...],
        trading_days: tuple[str, ...],
    ) -> None:
        """Bind simulated participation only for this isolated replay owner.

        This capability is instance-local and separate from the curated
        source registry. It records declared local rows for the original
        backtest Ledger; it does not authenticate rights, publisher
        availability, or executable queue capacity.
        """
        from aq_next.backtest_replay import ReplayBacktestClock
        from aq_next.backtest_runner import ReplayCacheMarketProvider
        from aq_next.data.configured_minute_replay import (
            ConfiguredMinuteReplayDataset,
            ConfiguredMinuteReplayInput,
        )
        from aq_next.persistence.profile_lease import ProfileLease

        if (
            type(provider) is not ReplayCacheMarketProvider
            or type(dataset) not in {
                ConfiguredMinuteReplayDataset, ConfiguredMinuteReplayInput,
            }
            or type(profile_lease) is not ProfileLease
            or type(replay_clock) is not ReplayBacktestClock
            or type(account_id) is not str or not account_id.strip()
            or type(symbols) is not tuple or not symbols
            or any(type(item) is not str or not item for item in symbols)
            or type(trading_days) is not tuple or not trading_days
            or any(type(item) is not str or not item for item in trading_days)
            or provider is not self.provider
            or dataset is not provider._minute_replay_input
            or profile_lease is not provider._profile_lease
            or replay_clock is not self._clock
            or replay_clock is not provider._clock
            or tuple(symbols) != tuple(provider._symbols)
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        try:
            normalized_days = tuple(
                date.fromisoformat(item).isoformat() for item in trading_days
            )
            if normalized_days != tuple(sorted(set(normalized_days))):
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY") from exc
        binding = _ConfiguredMinuteReplayPartialBinding(
            owner=self,
            provider=provider,
            dataset=dataset,
            profile_lease=profile_lease,
            replay_clock=replay_clock,
            account_id=account_id,
            symbols=tuple(symbols),
            trading_days=normalized_days,
        )
        with _minute_source_owner_mutation(self):
            with self._manual_quote_lock:
                if self._configured_minute_replay_partial_binding is not None:
                    raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_REBIND_REJECTED")
                binding.validate(self, ledger_snapshot=None)
                self._configured_minute_replay_partial_binding = binding

    def is_bound_to_runtime(self, runtime: Any) -> bool:
        """Read-only identity check used by the original Resources owner."""
        return runtime is not None and self._runtime is runtime

    @staticmethod
    def _qualification_digest(value: Any, code: str) -> str:
        if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
            raise PaperMarketDataError(code)
        return value

    def _qualification_scope_symbols(self, symbols: tuple[str, ...]) -> tuple[str, ...]:
        """Validate a complete owner-selected universe without trimming it."""
        if type(symbols) is not tuple or not symbols or len(symbols) > 100_000:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED")
        if any(type(symbol) is not str or not symbol.strip() for symbol in symbols):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED")
        if len(set(symbols)) != len(symbols):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED")
        normalized = []
        try:
            for symbol in symbols:
                instrument = _instrument_id(_plain_symbol(symbol))
                _prefix, exchange, code = instrument.split(".")
                canonical = f"{code}.{exchange}"
                if symbol != canonical:
                    raise ValueError
                normalized.append(canonical)
        except (FreeMarketDataError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED") from exc
        return tuple(normalized)

    def _qualification_rights_binding(
        self, *, resources: Any, application: Any, profile_lease: Any,
        execution_policy: Any, configuration_digest: str,
        resource_binding_digest: str, qualified_scope_digest: str,
        symbols: tuple[str, ...], purpose: str,
    ) -> tuple[dict[str, Any], tuple[str, ...]]:
        """Check exact local owners and form a non-authorizing request digest."""
        from aq_next.persistence.profile_lease import ProfileLease

        config_digest = self._qualification_digest(
            configuration_digest, "PAPER_CONFIG6_PIT_CONFIGURATION_BINDING_INVALID",
        )
        resource_digest = self._qualification_digest(
            resource_binding_digest, "PAPER_CONFIG6_PIT_RESOURCE_BINDING_INVALID",
        )
        scope_digest = self._qualification_digest(
            qualified_scope_digest, "PAPER_CONFIG6_PIT_SOURCE_SCOPE_NOT_QUALIFIED",
        )
        selected_symbols = self._qualification_scope_symbols(symbols)
        daily_mode = getattr(getattr(application, "_spec", None), "account_configuration_schema", None) == "AQN-PAPER-ACCOUNT-CONFIG/7"
        purposes = {"MODEL_QUALIFICATION", "DAILY_PAPER_FACTS", "DAILY_LISTING_FACTS", "DAILY_FINANCIAL_INPUT"} if daily_mode else {"MODEL_QUALIFICATION"}
        if type(purpose) is not str or purpose not in purposes:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_PURPOSE_INVALID")
        if type(profile_lease) is not ProfileLease:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_PROFILE_LEASE_REQUIRED")
        try:
            profile_lease.assert_owner()
        except Exception as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_PROFILE_LEASE_INVALID") from exc
        runtime = getattr(application, "_runtime", None)
        spec = getattr(application, "_spec", None)
        read_view = None
        if daily_mode:
            from aq_next.daily_scope_source import current_daily_scope_source_view, _same_root_data

            view = current_daily_scope_source_view(self)
            task_view = view is not None and view.purpose == "RESEARCH_TASK"
            if task_view:
                # Task reads use the task's own model-probe binding, which pins
                # the expanded DATA union and original book/head. Do not route
                # this through account/order observation rights or their digest.
                if (view.application is not application
                        or view.resources is not resources
                        or not _same_root_data(view.root_spec, spec)
                        or view.spec.policy is not execution_policy
                        or view.research_read_context is None):
                    raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
                spec = view.spec
            elif view is not None and view.purpose in {
                "ACCOUNT_OBSERVATION", "COMMITTED_ORDER", "MANUAL_NEW_ORDER",
            }:
                from aq_next.daily_scope_source import _daily_read_source_purpose_allowed

                if not _daily_read_source_purpose_allowed(view.purpose, purpose):
                    raise PaperMarketDataError("PAPER_DAILY_SOURCE_PURPOSE_INVALID")
                read_view = view
            if read_view is not None or spec is not None and spec.policy is not execution_policy:
                if (view is None or view.application is not application
                        or view.resources is not resources or not _same_root_data(view.application._spec, spec)
                        or view.spec.policy is not execution_policy):
                    raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
                spec = view.spec
        app_resources = getattr(application, "_runtime_qualification_resources", None)
        app_event_resolver = getattr(application, "_event_resolver", None)
        resource_event_resolver = getattr(resources, "event_resolver", None)
        if (
            runtime is None or spec is None
            or (app_event_resolver is not None and app_event_resolver is not self)
            or getattr(application, "_profile_lease", None) is not profile_lease
            or app_resources is not resources
            or getattr(spec, "policy", None) is not execution_policy
            or getattr(application, "_account_configuration_digest", None) != config_digest
            or getattr(spec, "account_configuration_digest", None) != config_digest
            or self._runtime is not runtime
            or not self.is_bound_to_runtime(runtime)
            or (resource_event_resolver is not None and resource_event_resolver is not self)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
        snapshot_resolver = getattr(resources, "snapshot_resolver", None)
        if (
            getattr(snapshot_resolver, "__self__", None) is not self
            or getattr(snapshot_resolver, "__func__", None) is not type(self).snapshot
            or (daily_mode and self._phase_evidence_registry is not None)
            or (not daily_mode and self._phase_evidence_registry is None)
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_MISMATCH")
        if getattr(application, "_closed", True) or getattr(application, "_closing", True):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_CLOSED")
        try:
            policy_manifest = execution_policy.manifest()
            if type(policy_manifest) is not dict:
                raise ValueError
            policy_digest = hashlib.sha256(_canonical(policy_manifest).encode("utf-8")).hexdigest()
            lease_root_identity = getattr(profile_lease, "_root_identity", None)
            lease_nonce = getattr(profile_lease, "_close_lease_nonce", None)
            close_generation = getattr(profile_lease, "_close_generation_sequence", None)
            snapshot_generation = getattr(profile_lease, "_snapshot_generation", None)
            if (
                type(lease_root_identity) is not tuple or len(lease_root_identity) != 2
                or lease_nonce is None
                or type(close_generation) is not int
                or type(snapshot_generation) is not int
            ):
                raise ValueError
            lease_generation_digest = hashlib.sha256(_canonical([
                "AQN-PROFILE-LEASE-GENERATION/1", id(profile_lease),
                list(lease_root_identity), id(lease_nonce), close_generation,
                snapshot_generation,
            ]).encode("utf-8")).hexdigest()
            account_id = getattr(spec, "account_id", None)
            if type(account_id) is not str or not account_id.strip():
                raise ValueError
            profile_binding_digest = hashlib.sha256(_canonical([
                "AQN-PAPER-QUALIFICATION-PROFILE-BINDING/1", account_id,
                lease_generation_digest, config_digest,
            ]).encode("utf-8")).hexdigest()
            source_registry = self._phase_evidence_registry
            registry_identity = id(source_registry) if source_registry is not None else None
            owner_generation = self._qualification_source_rights_generation
        except Exception as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_BINDING_INVALID") from exc
        daily_binding = None
        if daily_mode:
            from aq_next.data.paper_daily_source_consumer import (
                _daily_source_static_binding, daily_source_static_binding,
            )

            if (
                resources.snapshot_store is not runtime._snapshot_store
                or resources.ledger_clock is not self._clock
                or runtime._ledger.clock is not self._clock
            ):
                raise PaperMarketDataError("PAPER_DAILY_SOURCE_BINDING_INVALID")
            committed_order_view = (
                read_view if read_view is not None
                and read_view.purpose == "COMMITTED_ORDER" else None
            )
            if committed_order_view is None:
                daily_binding = daily_source_static_binding(self, spec)
                from aq_next.daily_scope_source import daily_source_read_symbols

                allowed_symbols = daily_source_read_symbols(self, spec)
            else:
                # This projection consumes only the fresh entry view. The
                # original grant callback re-reads current owners before acceptance.
                daily_binding = _daily_source_static_binding(
                    self, spec, _committed_order_view=committed_order_view,
                )
                allowed_symbols = committed_order_view.read_symbols
            if not set(selected_symbols).issubset(allowed_symbols):
                raise PaperMarketDataError("PAPER_DAILY_SOURCE_SCOPE_INVALID")
            if read_view is not None:
                from aq_next.daily_scope_source import (
                    _daily_read_source_rights_binding_from_view,
                    daily_read_source_rights_binding,
                )

                expected = (
                    _daily_read_source_rights_binding_from_view(
                        self, committed_order_view, purpose=purpose,
                    )
                    if committed_order_view is not None
                    else daily_read_source_rights_binding(self, purpose=purpose)
                )
                if (resource_digest != expected["resource_binding_digest"]
                        or scope_digest != expected["qualified_scope_digest"]
                        or config_digest != expected["configuration_digest"]):
                    raise PaperMarketDataError("PAPER_DAILY_SOURCE_BINDING_INVALID")
        request = {
            "schema_id": PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID,
            "provider_contract_id": (
                "AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1" if daily_mode and purpose == "DAILY_FINANCIAL_INPUT"
                else "AQN-PAPER-DAILY-LISTING-SOURCE-USE/1" if daily_mode and purpose == "DAILY_LISTING_FACTS"
                else "AQN-PAPER-DAILY-SOURCE-USE/1" if daily_mode
                else "AQN-PAPER-PIT-SOURCE-USE/1"
            ),
            "account_id": account_id,
            "configuration_digest": config_digest,
            "resource_binding_digest": resource_digest,
            "qualified_scope_digest": scope_digest,
            "symbols": list(selected_symbols),
            "purpose": purpose,
            "policy_digest": policy_digest,
            "profile_binding_digest": profile_binding_digest,
            "lease_generation_digest": lease_generation_digest,
            "registry_identity": registry_identity,
            "owner_generation": owner_generation,
        }
        if daily_binding is not None:
            request["daily_source_binding"] = daily_binding
            if purpose == "DAILY_LISTING_FACTS":
                from aq_next.data.paper_daily_listing_source import daily_listing_source_binding

                request["daily_listing_binding"] = daily_listing_source_binding(self, spec)
            if purpose == "DAILY_FINANCIAL_INPUT":
                from aq_next.data.paper_daily_financial_source import daily_financial_source_binding

                request["daily_financial_binding"] = daily_financial_source_binding(self, spec)
        # Both callers pass this request through the original sealed grant
        # issue/revalidation callback, which performs a fresh owner check.
        return request, selected_symbols

    def issue_qualification_source_rights(
        self, *, resources: Any, application: Any, profile_lease: Any,
        execution_policy: Any, configuration_digest: str,
        resource_binding_digest: str, qualified_scope_digest: str,
        symbols: tuple[str, ...], purpose: str, _research_registry=None,
    ) -> PaperMarketQualificationSourceRights | None:
        """Issue static, same-owner PIT usage rights without source I/O.

        Rights are a preflight prerequisite only. Task snapshot freshness,
        historical point-in-time coverage, disclosure coverage, and phase
        execution are independently validated by their original owners.
        """
        self.last_qualification_source_rights_error = None
        request, selected_symbols = self._qualification_rights_binding(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, configuration_digest=configuration_digest,
            resource_binding_digest=resource_binding_digest,
            qualified_scope_digest=qualified_scope_digest, symbols=symbols, purpose=purpose,
        )
        from aq_next.daily_scope_source import _PausedDailyResearchRights, current_daily_scope_source_view

        active_view = current_daily_scope_source_view(self)
        audited_daily_source = _market_paper_requires_audited_daily_source(
            application, request["provider_contract_id"],
        )
        if _research_registry is not None:
            if type(_research_registry) is not _PausedDailyResearchRights or active_view is not None:
                raise PaperMarketDataError("PAPER_DAILY_SOURCE_BINDING_INVALID")
            _research_registry.registry(self)
        if active_view is not None and active_view.financial_only_execution_active:
            request_digest = hashlib.sha256(_canonical(request).encode("utf-8")).hexdigest()
            for entry in reversed(tuple(self._qualification_source_rights_issued.values())):
                if type(entry) is not tuple or len(entry) != 5:
                    continue
                capability = entry[0]
                if (
                    type(capability) is not PaperMarketQualificationSourceRights
                    or capability._owner is not self
                    or capability._resources is not resources
                    or capability._application is not application
                    or capability._profile_lease is not profile_lease
                    or capability._policy is not execution_policy
                    or capability.configuration_digest != configuration_digest
                    or capability.resource_binding_digest != resource_binding_digest
                    or capability.qualified_scope_digest != qualified_scope_digest
                    or capability.symbols != selected_symbols
                    or capability.purpose != purpose
                    or capability.provider_contract_id != request["provider_contract_id"]
                    or capability._binding_digest != request_digest
                    or id(capability) in self._qualification_source_rights_revoked
                ):
                    continue
                try:
                    return self.revalidate_qualification_source_rights(
                        capability, resources=resources, application=application,
                        profile_lease=profile_lease, execution_policy=execution_policy,
                        configuration_digest=configuration_digest,
                        resource_binding_digest=resource_binding_digest,
                        qualified_scope_digest=qualified_scope_digest,
                        symbols=selected_symbols, purpose=purpose,
                    )
                except Exception:
                    break
            self.last_qualification_source_rights_error = "PAPER_DAILY_SCOPE_FINANCIAL_ONLY"
            return None
        factory = _AUDITED_PIT_SOURCE_RIGHTS_CATALOG.get(request["provider_contract_id"])
        if audited_daily_source:
            # A new execution strategy needs its own grant from the original
            # SOURCE catalog. Personal research rights do not establish it.
            if getattr(factory, "qualification", None) != "SOURCE":
                self.last_qualification_source_rights_error = "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY"
                return None
        elif request["provider_contract_id"].startswith("AQN-PAPER-DAILY-"):
            from aq_next.data.personal_research_source import personal_source_policy

            try:
                if personal_source_policy(self) is not None:
                    factory = _personal_daily_factory(request["provider_contract_id"])
                    if factory is None:
                        self.last_qualification_source_rights_error = "PERSONAL_RESEARCH_SOURCE_CONTRACT_UNSUPPORTED"
                        return None
            except Exception as exc:
                code = getattr(exc, "code", None)
                self.last_qualification_source_rights_error = (
                    code if type(code) is str else "PERSONAL_RESEARCH_POLICY_UNAVAILABLE"
                )
                return None
        if factory is None and request["provider_contract_id"] in {
            "AQN-PAPER-DAILY-SOURCE-USE/1",
            "AQN-PAPER-DAILY-LISTING-SOURCE-USE/1",
            "AQN-PAPER-DAILY-FINANCIAL-SOURCE-USE/1",
        }:
            self.last_qualification_source_rights_error = (
                "PAPER_DAILY_FINANCIAL_USE_EVIDENCE_PENDING" if purpose == "DAILY_FINANCIAL_INPUT"
                else "PAPER_DAILY_SOURCE_USE_EVIDENCE_PENDING"
            )
            return None
        if factory is None and not _AUDITED_PIT_SOURCE_RIGHTS_CATALOG:
            self.last_qualification_source_rights_error = "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
            return None
        if (
            type(factory) is not _PITSourceRightsOwnerFactory
            or factory._issuer_token is not _PIT_RIGHTS_OWNER_FACTORY_TOKEN
            or factory.provider_contract_id != request["provider_contract_id"]
            or factory.adapter_type is not type(self)
            or (factory.qualification not in {"SOURCE", "CONTROLLED"} and not _personal_daily_qualification(
                factory.qualification, factory.provider_contract_id, factory.provider_id,
            ))
        ):
            self.last_qualification_source_rights_error = "PAPER_CONFIG6_PIT_SOURCE_OWNER_NOT_IMPLEMENTED"
            return None
        request_digest = hashlib.sha256(_canonical(request).encode("utf-8")).hexdigest()
        owner_request = MappingProxyType({**request, "symbols": tuple(selected_symbols)})
        try:
            contract = factory._bind_owner(self, owner_request)
            if (
                type(contract) is not _PITSourceRightsOwnerContract
                or contract._issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
                or contract.provider_contract_id != factory.provider_contract_id
                or contract.provider_id != factory.provider_id
                or contract.market_owner is not self
                or contract.qualification != factory.qualification
            ):
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_CONTRACT_INVALID")
            grant = contract._issue_owner_grant(self, owner_request)
            self._validate_pit_owner_grant(
                grant, contract=contract, request_digest=request_digest,
            )
            # The owner grant may not widen a caller scope or claim another
            # qualification level than the audited catalog entry.
            if grant.qualification != contract.qualification:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_GRANT_INVALID")
            evidence_digest = hashlib.sha256(_canonical([
                "AQN-PAPER-PIT-SOURCE-RIGHTS-EVIDENCE/1", request_digest,
                factory.provider_id, grant.source_generation,
                grant.rights_generation, grant.revocation_generation,
                grant.qualification, grant.evidence_digest,
            ]).encode("utf-8")).hexdigest()
            capability = PaperMarketQualificationSourceRights._issue(
                issuer_token=_PIT_RIGHTS_ISSUER_TOKEN,
                schema_id=PAPER_MARKET_QUALIFICATION_SOURCE_RIGHTS_SCHEMA_ID,
                provider_contract_id=contract.provider_contract_id,
                account_id=request["account_id"],
                configuration_digest=request["configuration_digest"],
                resource_binding_digest=request["resource_binding_digest"],
                qualified_scope_digest=request["qualified_scope_digest"],
                symbols=selected_symbols,
                purpose=request["purpose"],
                qualification=grant.qualification,
                source_generation=grant.source_generation,
                rights_generation=grant.rights_generation,
                revocation_generation=grant.revocation_generation,
                evidence_digest=evidence_digest,
                provider_id=factory.provider_id,
                _owner=self,
                _resources=resources,
                _application=application,
                _profile_lease=profile_lease,
                _runtime=getattr(application, "_runtime", None),
                _policy=execution_policy,
                _lease_generation_digest=request["lease_generation_digest"],
                _binding_digest=request_digest,
                _daily_read_purpose=request.get("daily_source_binding", {}).get("daily_read_purpose"),
                _issuer_token=_PIT_RIGHTS_ISSUER_TOKEN,
            )
            with _minute_source_owner_mutation(self):
                if self._qualification_source_rights_generation != request["owner_generation"]:
                    raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
                registry = self._qualification_source_rights_issued if _research_registry is None else _research_registry.registry(self)
                registry[id(capability)] = (
                    capability, request_digest, factory, contract, grant,
                )
            return capability
        except Exception as exc:
            try:
                state = BaseException.__getattribute__(exc, "__dict__")
                code = state.get("code") if type(state) is dict else None
            except BaseException:
                code = None
            from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError
            from aq_next.paper_runtime_resources import PaperRuntimeResourceError

            known_error = type(exc) in {
                PaperMarketDataError,
                PaperRuntimeResourceError,
                PaperRuntimeQualificationError,
            }
            allowed_prefixes = (
                "PAPER_CONFIG6_PIT_", "PAPER_DAILY_", "PERSONAL_RESEARCH_",
                "PAPER_TRUSTED_CLOCK_", "PAPER_RUNTIME_QUALIFICATION_",
            )
            self.last_qualification_source_rights_error = (
                code if (
                    known_error and type(code) is str
                    and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is not None
                    and code.startswith(allowed_prefixes)
                ) else "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
            )
            return None

    def revalidate_qualification_source_rights(
        self, capability: PaperMarketQualificationSourceRights, *,
        resources: Any, application: Any, profile_lease: Any,
        execution_policy: Any, configuration_digest: str,
        resource_binding_digest: str, qualified_scope_digest: str,
        symbols: tuple[str, ...], purpose: str, _research_registry=None,
    ) -> PaperMarketQualificationSourceRights:
        if type(capability) is not PaperMarketQualificationSourceRights or capability._issuer_token is not _PIT_RIGHTS_ISSUER_TOKEN or capability._owner is not self:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        registry = self._qualification_source_rights_issued
        if _research_registry is not None:
            from aq_next.daily_scope_source import _PausedDailyResearchRights

            if type(_research_registry) is not _PausedDailyResearchRights:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
            registry = _research_registry.registry(self)
        issued = registry.get(id(capability))
        if (
            id(capability) in self._qualification_source_rights_revoked
            or type(issued) is not tuple or len(issued) != 5
            or issued[0] is not capability
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        _issued_capability, issued_request_digest, factory, contract, original_grant = issued
        request, selected_symbols = self._qualification_rights_binding(
            resources=resources, application=application, profile_lease=profile_lease,
            execution_policy=execution_policy, configuration_digest=configuration_digest,
            resource_binding_digest=resource_binding_digest,
            qualified_scope_digest=qualified_scope_digest, symbols=symbols, purpose=purpose,
        )
        request_digest = hashlib.sha256(_canonical(request).encode("utf-8")).hexdigest()
        if (
            capability._resources is not resources
            or capability._application is not application
            or capability._profile_lease is not profile_lease
            or capability._runtime is not getattr(application, "_runtime", None)
            or capability._policy is not execution_policy
            or capability.symbols != selected_symbols
            or capability._daily_read_purpose != request.get("daily_source_binding", {}).get("daily_read_purpose")
            or capability._binding_digest != request_digest
            or issued_request_digest != request_digest
            or capability._lease_generation_digest != request["lease_generation_digest"]
            or capability.provider_contract_id != contract.provider_contract_id
            or capability.provider_id != factory.provider_id
            or not _source_rights_factory_current(factory, capability.provider_contract_id)
            or type(factory) is not _PITSourceRightsOwnerFactory
            or factory._issuer_token is not _PIT_RIGHTS_OWNER_FACTORY_TOKEN
            or factory.adapter_type is not type(self)
            or factory.qualification != capability.qualification
            or (
                _market_paper_requires_audited_daily_source(application, request["provider_contract_id"])
                and capability.qualification != "SOURCE"
            )
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        if (
            contract.market_owner is not self
            or contract._issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
            or contract.provider_id != factory.provider_id
            or contract.qualification != capability.qualification
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        current_request = MappingProxyType({**request, "symbols": tuple(selected_symbols)})
        try:
            current_grant = contract._revalidate_owner_grant(self, original_grant, current_request)
            self._validate_pit_owner_grant(
                current_grant, contract=contract, request_digest=request_digest,
            )
        except Exception as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT") from exc
        if (
            current_grant is not original_grant
            or current_grant.source_generation != capability.source_generation
            or current_grant.rights_generation != capability.rights_generation
            or current_grant.revocation_generation != capability.revocation_generation
            or current_grant.evidence_digest != original_grant.evidence_digest
            or self._qualification_source_rights_generation != request["owner_generation"]
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_CURRENT")
        return capability

    @staticmethod
    def _validate_pit_owner_grant(
        grant: Any, *, contract: _PITSourceRightsOwnerContract, request_digest: str,
    ) -> None:
        if (
            type(grant) is not _PITSourceRightsOwnerGrant
            or grant._issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
            or grant._contract is not contract
            or grant._owner is not contract.market_owner
            or grant.provider_contract_id != contract.provider_contract_id
            or grant.request_digest != request_digest
            or any(
                type(getattr(grant, name, None)) is not int or getattr(grant, name) <= 0
                for name in ("source_generation", "rights_generation", "revocation_generation")
            )
            or (grant.qualification not in {"SOURCE", "CONTROLLED"} and not _personal_daily_qualification(
                grant.qualification, grant.provider_contract_id, contract.provider_id,
            ))
            or type(grant.evidence_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", grant.evidence_digest) is None
        ):
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OWNER_GRANT_INVALID")

    def admit_candidate(
        self, candidate: object, *, subject: object,
    ) -> dict[str, object]:
        """Admit a CONFIG/6 /2 seed against this owner's original PIT catalog.

        The admission selects only statically audited source contract IDs. It
        does not bind a per-owner contract, issue a rights object, or read PIT
        facts. Runtime rights are still issued by the configured owner later.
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
                raise PaperAccountConfigError(
                    "ACCOUNT_CONFIG_PROSPECTIVE_SUBJECT_INVALID",
                )
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError(
                "PAPER_CONFIG6_PIT_SOURCE_CANDIDATE_INVALID",
            ) from exc

        with _minute_pit_rights_owner_scope(self, pin=False) as (_minute_state, state):
            generation, source_digest, source_scope_ready, static_rights_catalog_ready = (
                _pit_rights_config6_snapshot_locked(self, state)
            )
            catalog_projection, catalog_ready = (
                _pit_rights_catalog_projection_locked(self)
            )
            source_ids = sorted({
                row["provider_contract_id"]
                for row in catalog_projection["rows"]
                if row.get("verified_source") is True
                and type(row.get("provider_contract_id")) is str
            })
            candidate_scope_valid = (
                verified.server_defaults.get("universe_mode") == "ALL_MARKET"
            )
            admissible = bool(
                source_scope_ready and static_rights_catalog_ready
                and catalog_ready and source_ids
                and candidate_scope_valid
            )
            if admissible:
                source_projection: dict[str, object] | None = {
                    "pit_source_provider_contract_ids": source_ids,
                    "owner_source_state_digest": source_digest,
                }
                code = None
            else:
                source_projection = None
                code = (
                    "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"
                    if not source_scope_ready or not static_rights_catalog_ready
                    or not catalog_ready or not source_ids
                    else "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"
                )
            result = {
                "schema": CONFIG6_CANDIDATE_ADMISSION_SCHEMA,
                "owner": "PIT_RIGHTS",
                "state": "ADMISSIBLE" if admissible else "NOT_READY",
                "prospective_candidate_digest": verified.prospective_candidate_digest,
                "owner_generation": generation,
                "revocation_generation": self._qualification_source_rights_generation,
                "code": code,
                "source_projection": source_projection,
            }
            try:
                return validate_config6_candidate_admission(
                    result,
                    expected_candidate_digest=verified.prospective_candidate_digest,
                    expected_owner="PIT_RIGHTS",
                )
            except PaperAccountConfigError as exc:
                raise PaperMarketDataError(
                    "PAPER_CONFIG6_PIT_SOURCE_ADMISSION_INVALID",
                ) from exc

    def observe_config6_generation(self, *, subject: object):
        """Observe this original PIT-rights owner without issuing or probing rights."""
        from aq_next.paper_account_config import (
            AdmissionBlocker, CONFIG6_OWNER_GENERATION_SCHEMA,
            Config6OwnerGenerationObservation, PaperAccountConfigError,
            validate_config6_owner_generation_observation,
            validate_config6_prospective_subject,
        )

        try:
            verified_subject = validate_config6_prospective_subject(subject)
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_SUBJECT_INVALID") from exc
        with _minute_pit_rights_owner_scope(self, pin=False) as (_minute_state, state):
            generation, source_digest, source_scope_ready, static_rights_catalog_ready = (
                _pit_rights_config6_snapshot_locked(self, state)
            )
            blockers = []
            if not source_scope_ready:
                blockers.append(AdmissionBlocker(
                    "PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY",
                ))
            if not static_rights_catalog_ready:
                blockers.append(AdmissionBlocker(
                    "PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY",
                ))
            ready = source_scope_ready and static_rights_catalog_ready
            observation = Config6OwnerGenerationObservation(
                schema=CONFIG6_OWNER_GENERATION_SCHEMA,
                owner_id="PIT_RIGHTS",
                owner_instance_nonce=state.nonce,
                observation_generation=generation,
                subject_digest=verified_subject.prospective_candidate_digest,
                source_state_digest=source_digest,
                state="READY" if ready else "NOT_READY",
                blockers=tuple(blockers),
            )
            try:
                validate_config6_owner_generation_observation(
                    observation, expected_owner="PIT_RIGHTS",
                    expected_subject_digest=verified_subject.prospective_candidate_digest,
                )
            except PaperAccountConfigError as exc:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID") from exc
            identity = id(observation)
            reference = weakref.ref(
                observation,
                lambda current, observation_id=identity, owner_state=state:
                    _drop_pit_rights_observation(observation_id, current, owner_state),
            )
            state.observations[identity] = (
                reference, _pit_rights_observation_snapshot(observation),
            )
            return observation

    @contextmanager
    def pin_config6_generation(
        self, observed: object, *, own_commit_continuation: object | None = None,
    ):
        """Pin one exact PIT-rights observation on its original owner fences."""
        from aq_next.paper_account_config import (
            PaperAccountConfigError, validate_config6_owner_generation_observation,
        )

        if own_commit_continuation is not None:
            raise PaperMarketDataError(
                "PAPER_CONFIG6_PIT_SOURCE_OWN_COMMIT_CONTINUATION_UNSUPPORTED",
            )
        try:
            verified = validate_config6_owner_generation_observation(
                observed, expected_owner="PIT_RIGHTS",
            )
        except PaperAccountConfigError as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID") from exc
        with _minute_pit_rights_owner_scope(self, pin=True) as (minute_state, state):
            issued = state.observations.get(id(verified))
            exact_issued = (
                issued is not None and issued[0]() is verified
                and issued[1] == _pit_rights_observation_snapshot(verified)
            )
            if not exact_issued:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_OBSERVATION_INVALID")
            generation, source_digest, source_scope_ready, static_rights_catalog_ready = (
                _pit_rights_config6_snapshot_locked(self, state)
            )
            expected_blockers = []
            if not source_scope_ready:
                expected_blockers.append(
                    ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RESOLVER_NOT_READY"),
                )
            if not static_rights_catalog_ready:
                expected_blockers.append(
                    ("PIT_RIGHTS", "PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_READY"),
                )
            ready = source_scope_ready and static_rights_catalog_ready
            exact_current = (
                verified.owner_instance_nonce == state.nonce
                and verified.observation_generation == generation
                and verified.source_state_digest == source_digest
                and verified.state == ("READY" if ready else "NOT_READY")
                and tuple((item.owner, item.code) for item in verified.blockers)
                == tuple(expected_blockers)
            )
            if not exact_current:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_GENERATION_STALE")
            yield None

    def revoke_qualification_source_rights(
        self, capability: PaperMarketQualificationSourceRights,
    ) -> None:
        with _minute_source_owner_mutation(self) as state:
            if (
                type(capability) is not PaperMarketQualificationSourceRights
                or capability._issuer_token is not _PIT_RIGHTS_ISSUER_TOKEN
                or capability._owner is not self
                or type(self._qualification_source_rights_issued.get(id(capability))) is not tuple
                or self._qualification_source_rights_issued[id(capability)][0] is not capability
            ):
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
            if id(capability) in self._qualification_source_rights_revoked:
                return
            issued = self._qualification_source_rights_issued[id(capability)]
            if len(issued) != 5:
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
            _issued_capability, _request_digest, factory, contract, grant = issued
            if (
                type(factory) is not _PITSourceRightsOwnerFactory
                or not _source_rights_factory_current(factory, capability.provider_contract_id)
                or contract.market_owner is not self
            ):
                raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_NOT_ISSUED")
            # Deny locally before invoking owner cleanup: an exception can never
            # revive the same in-process right. PIT_RIGHTS observes this original
            # generation and registry through its own independent digest.
            self._qualification_source_rights_revoked.add(id(capability))
            self._qualification_source_rights_generation += 1
            self._manual_quote_generation += 1
            _minute_source_record_rights_revocation_locked(
                state, self, (id(capability),),
            )
            dependent = self._mark_historical_lineages_for_source_rights(capability)
        historical_cleanup_failed = self._revoke_marked_historical_lineages(
            capability, dependent,
        )
        try:
            contract._revoke_owner_grant(self, grant)
        except Exception as exc:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_REVOKE_FAILED") from exc
        if historical_cleanup_failed:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKE_FAILED")

    def _historical_source_rights(
        self, *, selection: Any, resources: Any, application: Any,
        profile_lease: Any, execution_policy: Any,
    ) -> tuple[
        PaperMarketQualificationSourceRights,
        _PITSourceRightsOwnerFactory,
        _PITSourceRightsOwnerContract,
        _PITSourceRightsOwnerGrant,
    ]:
        """Find and revalidate the original static source grant for replay.

        This runs before the wall sampler or provider reader. A replay request
        may use a subset of the exact locally qualified model scope, but cannot
        widen it or switch source owners.
        """
        if type(_AUDITED_PIT_SOURCE_RIGHTS_CATALOG) is not type(MappingProxyType({})) or not _AUDITED_PIT_SOURCE_RIGHTS_CATALOG:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED")
        selection_symbols = getattr(selection, "symbols", None)
        if type(selection_symbols) is not tuple or not selection_symbols:
            raise PaperMarketDataError("PAPER_REPLAY_SELECTION_INVALID")
        for entry in tuple(self._qualification_source_rights_issued.values()):
            if type(entry) is not tuple or len(entry) != 5:
                continue
            capability, _request_digest, factory, contract, grant = entry
            if (
                type(capability) is not PaperMarketQualificationSourceRights
                or capability.purpose != "MODEL_QUALIFICATION"
                or capability._owner is not self
                or capability._resources is not resources
                or capability._application is not application
                or capability._profile_lease is not profile_lease
                or capability._policy is not execution_policy
                or id(capability) in self._qualification_source_rights_revoked
                or capability.qualification not in {"SOURCE", "CONTROLLED"}
                or not set(selection_symbols).issubset(capability.symbols)
                or type(factory) is not _PITSourceRightsOwnerFactory
                or factory._issuer_token is not _PIT_RIGHTS_OWNER_FACTORY_TOKEN
                or _AUDITED_PIT_SOURCE_RIGHTS_CATALOG.get(capability.provider_contract_id) is not factory
                or type(contract) is not _PITSourceRightsOwnerContract
                or contract.market_owner is not self
                or type(grant) is not _PITSourceRightsOwnerGrant
            ):
                continue
            try:
                checked = self.revalidate_qualification_source_rights(
                    capability,
                    resources=resources,
                    application=application,
                    profile_lease=profile_lease,
                    execution_policy=execution_policy,
                    configuration_digest=capability.configuration_digest,
                    resource_binding_digest=capability.resource_binding_digest,
                    qualified_scope_digest=capability.qualified_scope_digest,
                    symbols=capability.symbols,
                    purpose=capability.purpose,
                )
            except Exception:
                # A same-owner capability that no longer revalidates has
                # drifted or lost rights. Deny it locally before considering
                # any new admission; never carry a stale grant into a read.
                try:
                    self.revoke_qualification_source_rights(capability)
                except Exception:
                    pass
                continue
            if (
                checked is capability
                and capability.provider_contract_id == factory.provider_contract_id
                and capability.provider_id == factory.provider_id
                and grant.qualification == capability.qualification
                and contract.qualification == capability.qualification
            ):
                return capability, factory, contract, grant
        raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED")

    def _deny_historical_lineages_for_source_rights(
        self, source_rights: PaperMarketQualificationSourceRights,
    ) -> bool:
        """Compatibility wrapper for local denial followed by owner cleanup."""
        dependent = self._mark_historical_lineages_for_source_rights(source_rights)
        return self._revoke_marked_historical_lineages(source_rights, dependent)

    def _mark_historical_lineages_for_source_rights(
        self, source_rights: PaperMarketQualificationSourceRights,
    ) -> tuple[HistoricalSnapshotLineage, ...]:
        """Mark dependent history caps while the caller holds PIT_RIGHTS first."""
        with self._historical_lineage_lock:
            dependent = tuple(
                capability for capability in self._historical_lineage_issued.values()
                if capability._source_rights is source_rights
                and id(capability) not in self._historical_lineage_revoked
            )
            for capability in dependent:
                self._historical_lineage_revoked.add(id(capability))
        return dependent

    def _revoke_marked_historical_lineages(
        self, source_rights: PaperMarketQualificationSourceRights,
        dependent: tuple[HistoricalSnapshotLineage, ...],
    ) -> bool:
        """Call original historical owner cleanup after local denial is durable."""
        failed = False
        for capability in dependent:
            try:
                capability._contract._revoke_historical_snapshot(
                    self, capability._owner_grant, capability,
                    task_id=capability.task_id,
                    attempt_id=capability.attempt_id,
                    source_rights=source_rights,
                    snapshot=capability._snapshot,
                    selection=capability._selection,
                    resources=capability._resources,
                    application=capability._application,
                    runtime=capability._runtime,
                    snapshot_store=capability._snapshot_store,
                    profile_lease=capability._profile_lease,
                    execution_policy=capability._execution_policy,
                )
            except Exception:
                failed = True
        return failed

    @staticmethod
    def _historical_payload_scope_digest(doc: Mapping[str, Any]) -> tuple[str, tuple[str, ...]]:
        instruments = doc.get("instruments")
        if type(instruments) is not list or not instruments:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_SCOPE_INVALID")
        scope: list[dict[str, str]] = []
        symbols: list[str] = []
        seen_ids: set[str] = set()
        seen_symbols: set[str] = set()
        for item in instruments:
            if type(item) is not dict:
                raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_SCOPE_INVALID")
            instrument_id = item.get("instrument_id")
            symbol = item.get("symbol")
            exchange = item.get("exchange")
            if (
                type(instrument_id) is not str or type(symbol) is not str
                or type(exchange) is not str
                or instrument_id in seen_ids or symbol in seen_symbols
            ):
                raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_SCOPE_INVALID")
            seen_ids.add(instrument_id)
            seen_symbols.add(symbol)
            symbols.append(symbol)
            scope.append({
                "instrument_id": instrument_id,
                "symbol": symbol,
                "exchange": exchange,
            })
        normalized = sorted(scope, key=lambda item: (item["instrument_id"], item["symbol"], item["exchange"]))
        digest = hashlib.sha256(_canonical(normalized).encode("utf-8")).hexdigest()
        return digest, tuple(symbols)

    @staticmethod
    def _historical_wall_interval(
        readings: tuple[ClockReading, ClockReading],
    ) -> tuple[datetime, datetime]:
        if (
            type(readings) is not tuple or len(readings) != 2
            or any(type(item) is not ClockReading for item in readings)
        ):
            raise PaperMarketDataError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")
        started, ended = readings
        for reading in readings:
            if (
                type(reading.origin) is not str or not reading.origin
                or type(reading.lower) is not datetime or type(reading.upper) is not datetime
                or reading.lower.tzinfo is None or reading.upper.tzinfo is None
                or reading.lower.utcoffset() is None or reading.upper.utcoffset() is None
                or reading.lower > reading.upper
            ):
                raise PaperMarketDataError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")
        if (
            started.origin != ended.origin
            or ended.lower < started.lower
            or ended.upper < started.upper
        ):
            raise PaperMarketDataError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")
        return started.lower.astimezone(SHANGHAI), ended.upper.astimezone(SHANGHAI)

    def _build_historical_snapshot_payload(
        self, material: _HistoricalSourceReadMaterial, *,
        selection: Any, factory: _PITSourceRightsOwnerFactory,
        readings: tuple[ClockReading, ClockReading],
    ) -> bytes:
        from aq_next.data.snapshots import _canonical_json_bytes

        if (
            type(material) is not _HistoricalSourceReadMaterial
            or material._issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
            or type(material.snapshot_payload) is not bytes
            or type(material.source_revision_bytes) is not bytes
            or type(material.acquisition_receipt_bytes) is not bytes
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID")
        try:
            doc = json.loads(material.snapshot_payload.decode("utf-8"))
            if (
                type(doc) is not dict
                or doc.get("schema") != SCHEMA_VERSION_V2
                or "historical_lineage" in doc
                or type(doc.get("source")) is not dict
            ):
                raise ValueError
            scope_digest, payload_symbols = self._historical_payload_scope_digest(doc)
            if set(payload_symbols) != set(selection.symbols) or len(payload_symbols) != len(selection.symbols):
                raise ValueError
            availability = _snapshot_availability_rows(doc)
            if not availability:
                raise ValueError
            cutoff = selection.knowledge_cutoff
            target = date.fromisoformat(selection.target_date)
            for key, available_at in availability.items():
                if available_at > cutoff:
                    raise ValueError
                parts = key.split("|")
                if len(parts) >= 4 and parts[0] == "price":
                    if date.fromisoformat(parts[3]) > target:
                        raise ValueError
            revision_ids = material.availability_revision_ids
            if (
                type(revision_ids) is not tuple
                or len(revision_ids) != len(availability)
            ):
                raise ValueError
            revision_by_key: dict[str, str] = {}
            for pair in revision_ids:
                if (
                    type(pair) is not tuple or len(pair) != 2
                    or type(pair[0]) is not str or type(pair[1]) is not str
                    or not pair[1].strip() or pair[0] in revision_by_key
                ):
                    raise ValueError
                revision_by_key[pair[0]] = pair[1]
            if set(revision_by_key) != set(availability):
                raise ValueError
            manifest = [
                {
                    "record_key": key,
                    "revision_id": revision_by_key[key],
                    "available_at": availability[key].isoformat(),
                }
                for key in sorted(availability)
            ]
            source_revision_digest = hashlib.sha256(material.source_revision_bytes).hexdigest()
            acquisition_receipt_digest = hashlib.sha256(material.acquisition_receipt_bytes).hexdigest()
            if (
                type(material.source_revision_id) is not str
                or not material.source_revision_id.strip()
                or len(material.source_revision_id) > 256
            ):
                raise ValueError
            retrieved_lower, retrieved_upper = self._historical_wall_interval(readings)
            snapshot_id = doc.get("snapshot_id")
            revision_id = doc.get("revision_id")
            if (
                type(snapshot_id) is not str or not snapshot_id.strip()
                or type(revision_id) is not str or not revision_id.strip()
            ):
                raise ValueError
            doc["snapshot_at"] = selection.market_as_of.isoformat()
            doc["source"] = {
                "provider_id": factory.provider_id,
                "origin": "AUDITED_SOURCE_OWNER",
            }
            doc["historical_lineage"] = {
                "schema_id": HISTORICAL_LINEAGE_SCHEMA_ID,
                "snapshot_id": snapshot_id,
                "revision_id": revision_id,
                "market_as_of": selection.market_as_of.isoformat(),
                "knowledge_cutoff": selection.knowledge_cutoff.isoformat(),
                "scope_digest": scope_digest,
                "provider_contract_id": factory.provider_contract_id,
                "provider_id": factory.provider_id,
                "source_revision_id": material.source_revision_id,
                "source_revision_digest": source_revision_digest,
                "availability_manifest": manifest,
                "availability_manifest_digest": hashlib.sha256(
                    _canonical_json_bytes(manifest)
                ).hexdigest(),
                "source_acquisition_receipt_digest": acquisition_receipt_digest,
                "retrieved_at_lower": retrieved_lower.isoformat(),
                "retrieved_at_upper": retrieved_upper.isoformat(),
            }
            return _canonical_json_bytes(doc)
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID") from exc

    def resolve_historical_snapshot(
        self, selection: Any, *, task_id: str, attempt_id: str,
        resources: Any, application: Any, profile_lease: Any,
        execution_policy: Any, _wall_reading_sampler: Callable[[str], ClockReading],
    ) -> tuple[Snapshot, HistoricalSnapshotLineage]:
        """Read a PIT snapshot through this exact admitted owner.

        Empty or static-only production catalogs fail before sampling time,
        opening the SnapshotStore, or constructing/calling any provider. An
        admitted reader is bracketed by the original Replay owner's sampler;
        its bytes are normalized and imported only through the bound runtime.
        """
        from aq_next.paper_replay_qualification import HistoricalReplaySelection
        from aq_next.persistence.profile_lease import ProfileLease
        from aq_next.runtime import ApplicationRuntime
        from aq_next.data.snapshots import SnapshotStore

        if type(selection) is not HistoricalReplaySelection:
            raise PaperMarketDataError("PAPER_REPLAY_SELECTION_INVALID")
        if (
            type(task_id) is not str or not task_id or task_id != task_id.strip()
            or type(attempt_id) is not str or not attempt_id or attempt_id != attempt_id.strip()
        ):
            raise PaperMarketDataError("PAPER_REPLAY_SOURCE_ATTEMPT_INVALID")
        if not callable(_wall_reading_sampler):
            raise PaperMarketDataError("PAPER_REPLAY_WALL_SAMPLER_NOT_READY")
        # This immutable production gate precedes capability lookup and any
        # call-in to Replay's sampler or an adapter reader.
        if type(_AUDITED_PIT_SOURCE_RIGHTS_CATALOG) is not type(MappingProxyType({})) or not _AUDITED_PIT_SOURCE_RIGHTS_CATALOG:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_QUALIFIED")
        rights, factory, contract, grant = self._historical_source_rights(
            selection=selection, resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        if (
            factory.adapter_type is not type(self)
            or factory.qualification != rights.qualification
            or contract.qualification != rights.qualification
            or contract._read_historical_snapshot is None
            or contract._revalidate_historical_snapshot is None
            or contract._revoke_historical_snapshot is None
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_OWNER_NOT_IMPLEMENTED")
        runtime = getattr(application, "_runtime", None)
        snapshot_store = getattr(resources, "snapshot_store", None)
        if (
            type(runtime) is not ApplicationRuntime
            or self._runtime is not runtime
            or type(snapshot_store) is not SnapshotStore
            or getattr(runtime, "_snapshot_store", None) is not snapshot_store
            or getattr(runtime, "profile_lease", None) is not profile_lease
            or getattr(snapshot_store, "_profile_lease", None) is not profile_lease
            or getattr(application, "_profile_lease", None) is not profile_lease
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SNAPSHOT_STORE_BINDING_INVALID")
        profile_lease.assert_owner()

        readings: tuple[ClockReading, ClockReading] | None = None
        material: _HistoricalSourceReadMaterial | None = None
        source_read_started = False
        try:
            with profile_lease.operation():
                profile_lease.assert_owner()
                # All capability, callback and store bindings are checked
                # before this first call-in, so an empty catalog stays zero-I/O.
                reading_start = _wall_reading_sampler("HISTORICAL_SOURCE_READ_BEGIN")
                source_read_started = True
                if type(reading_start) is not ClockReading:
                    raise PaperMarketDataError("PAPER_REPLAY_SOURCE_CLOCK_PAIR_INVALID")
                try:
                    material = contract._read_historical_snapshot(
                        self, grant, selection,
                    task_id=task_id, attempt_id=attempt_id,
                        resources=resources, application=application,
                        runtime=runtime, snapshot_store=snapshot_store,
                        profile_lease=profile_lease,
                        execution_policy=execution_policy,
                        source_rights=rights,
                    )
                finally:
                    reading_end = _wall_reading_sampler("HISTORICAL_SOURCE_READ_END")
                readings = (reading_start, reading_end)
                self._historical_wall_interval(readings)
                if (
                    type(material) is not _HistoricalSourceReadMaterial
                    or material._issuer_token is not _PIT_RIGHTS_OWNER_CONTRACT_TOKEN
                ):
                    raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_RESULT_INVALID")
                payload = self._build_historical_snapshot_payload(
                    material, selection=selection, factory=factory,
                    readings=readings,
                )
                snapshot = runtime.import_snapshot(
                    payload,
                    cutoff=selection.knowledge_cutoff,
                    source_origin=SourceOrigin.OBSERVED_FREE,
                )
                runtime._verify_issued_snapshot(snapshot)
                record = getattr(snapshot, "lineage_record", None)
                expected_symbols = set(selection.symbols)
                actual_symbols = {item.symbol for item in snapshot.instruments}
                if (
                    type(snapshot) is not Snapshot
                    or type(record) is not HistoricalSnapshotLineageRecord
                    or snapshot.status is not SnapshotStatus.READY
                    or snapshot.source.origin is not SourceOrigin.OBSERVED_FREE
                    or snapshot.source.provider_id != factory.provider_id
                    or snapshot.snapshot_at != selection.market_as_of
                    or snapshot.knowledge_cutoff != selection.knowledge_cutoff
                    or record.market_as_of != selection.market_as_of
                    or record.knowledge_cutoff != selection.knowledge_cutoff
                    or record.provider_contract_id != factory.provider_contract_id
                    or record.provider_id != factory.provider_id
                    or record.source_revision_id != material.source_revision_id
                    or record.source_revision_digest != hashlib.sha256(material.source_revision_bytes).hexdigest()
                    or record.source_acquisition_receipt_digest != hashlib.sha256(material.acquisition_receipt_bytes).hexdigest()
                    or actual_symbols != expected_symbols
                    or len(snapshot.instruments) != len(selection.symbols)
                ):
                    raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_SNAPSHOT_INVALID")
                current_rights = self.revalidate_qualification_source_rights(
                    rights, resources=resources, application=application,
                    profile_lease=profile_lease, execution_policy=execution_policy,
                    configuration_digest=rights.configuration_digest,
                    resource_binding_digest=rights.resource_binding_digest,
                    qualified_scope_digest=rights.qualified_scope_digest,
                    symbols=rights.symbols, purpose=rights.purpose,
                )
                if current_rights is not rights:
                    raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
                reader_digest = hashlib.sha256(_canonical([
                    "AQN-PAPER-HISTORICAL-OWNER-READ/1",
                    rights.provider_contract_id, rights.provider_id,
                    rights.source_generation, rights.rights_generation,
                    rights.revocation_generation, task_id, attempt_id,
                    selection.selection_digest,
                    snapshot.content_hash, record.record_digest,
                    hashlib.sha256(material.source_revision_bytes).hexdigest(),
                    hashlib.sha256(material.acquisition_receipt_bytes).hexdigest(),
                ]).encode("utf-8")).hexdigest()
                lineage = HistoricalSnapshotLineage._issue(
                    issuer_token=_HISTORICAL_LINEAGE_ISSUER_TOKEN,
                    qualification=rights.qualification,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    snapshot_id=snapshot.snapshot_id,
                    snapshot_content_digest=snapshot.content_hash,
                    market_as_of=selection.market_as_of,
                    knowledge_cutoff=selection.knowledge_cutoff,
                    target_date=selection.target_date,
                    symbols_digest=hashlib.sha256(
                        _canonical(list(selection.symbols)).encode("utf-8")
                    ).hexdigest(),
                    record_digest=record.record_digest,
                    source_revision_digest=record.source_revision_digest,
                    availability_manifest_digest=record.availability_manifest_digest,
                    source_acquisition_receipt_digest=record.source_acquisition_receipt_digest,
                    source_generation=rights.source_generation,
                    rights_generation=rights.rights_generation,
                    revocation_generation=rights.revocation_generation,
                    actual_retrieval_readings=readings,
                    _owner=self,
                    _snapshot=snapshot,
                    _selection=selection,
                    _resources=resources,
                    _application=application,
                    _runtime=runtime,
                    _snapshot_store=snapshot_store,
                    _profile_lease=profile_lease,
                    _execution_policy=execution_policy,
                    _source_rights=rights,
                    _factory=factory,
                    _contract=contract,
                    _owner_grant=grant,
                    _reader_evidence_digest=reader_digest,
                    _issuer_token=_HISTORICAL_LINEAGE_ISSUER_TOKEN,
                )
                with self._historical_lineage_lock:
                    self._historical_lineage_issued[id(lineage)] = lineage
                self.revalidate_historical_snapshot_lineage(
                    lineage, snapshot, selection,
                    resources=resources, application=application,
                    profile_lease=profile_lease,
                    execution_policy=execution_policy,
                )
                return snapshot, lineage
        except PaperMarketDataError:
            if source_read_started:
                try:
                    self.revoke_qualification_source_rights(rights)
                except Exception:
                    pass
            raise
        except Exception as exc:
            if source_read_started:
                try:
                    self.revoke_qualification_source_rights(rights)
                except Exception:
                    pass
            code = getattr(exc, "code", None)
            if type(code) is str and code.startswith("PAPER_REPLAY_"):
                raise PaperMarketDataError(code) from None
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_READY") from None

    def revalidate_historical_snapshot_lineage(
        self, capability: HistoricalSnapshotLineage, snapshot: Snapshot,
        selection: Any, *, resources: Any, application: Any,
        profile_lease: Any, execution_policy: Any,
    ) -> HistoricalSnapshotLineage:
        from aq_next.paper_replay_qualification import HistoricalReplaySelection

        if (
            type(capability) is not HistoricalSnapshotLineage
            or capability._issuer_token is not _HISTORICAL_LINEAGE_ISSUER_TOKEN
            or capability._owner is not self
            or type(snapshot) is not Snapshot
            or capability._snapshot is not snapshot
            or capability._selection is not selection
            or type(selection) is not HistoricalReplaySelection
            or capability._resources is not resources
            or capability._application is not application
            or capability._runtime is not getattr(application, "_runtime", None)
            or capability._snapshot_store is not getattr(resources, "snapshot_store", None)
            or capability._profile_lease is not profile_lease
            or capability._execution_policy is not execution_policy
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
        with self._historical_lineage_lock:
            if (
                self._historical_lineage_issued.get(id(capability)) is not capability
                or id(capability) in self._historical_lineage_revoked
            ):
                raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
        factory = capability._factory
        contract = capability._contract
        rights = capability._source_rights
        grant = capability._owner_grant
        issued_rights = self._qualification_source_rights_issued.get(id(rights))
        if (
            type(factory) is not _PITSourceRightsOwnerFactory
            or factory._issuer_token is not _PIT_RIGHTS_OWNER_FACTORY_TOKEN
            or _AUDITED_PIT_SOURCE_RIGHTS_CATALOG.get(capability._source_rights.provider_contract_id) is not factory
            or type(contract) is not _PITSourceRightsOwnerContract
            or contract.market_owner is not self
            or type(grant) is not _PITSourceRightsOwnerGrant
            or type(issued_rights) is not tuple or len(issued_rights) != 5
            or issued_rights[0] is not rights
            or issued_rights[2] is not factory
            or issued_rights[3] is not contract
            or issued_rights[4] is not grant
            or factory.qualification != capability.qualification
            or contract.qualification != capability.qualification
            or not callable(contract._revalidate_historical_snapshot)
            or capability._source_rights is not rights
            or capability._source_rights._owner is not self
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
        if (
            capability.snapshot_id != snapshot.snapshot_id
            or capability.snapshot_content_digest != snapshot.content_hash
            or capability.market_as_of != selection.market_as_of
            or capability.knowledge_cutoff != selection.knowledge_cutoff
            or capability.target_date != selection.target_date
            or capability.symbols_digest != hashlib.sha256(
                _canonical(list(selection.symbols)).encode("utf-8")
            ).hexdigest()
            or capability.record_digest != getattr(snapshot.lineage_record, "record_digest", None)
            or capability.source_revision_digest != getattr(snapshot.lineage_record, "source_revision_digest", None)
            or capability.availability_manifest_digest != getattr(snapshot.lineage_record, "availability_manifest_digest", None)
            or capability.source_acquisition_receipt_digest != getattr(snapshot.lineage_record, "source_acquisition_receipt_digest", None)
            or capability.qualification != rights.qualification
            or capability.source_generation != rights.source_generation
            or capability.rights_generation != rights.rights_generation
            or capability.revocation_generation != rights.revocation_generation
            or capability.task_id == "" or capability.attempt_id == ""
            or type(capability.actual_retrieval_readings) is not tuple
            or len(capability.actual_retrieval_readings) != 2
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_CHANGED")
        record = snapshot.lineage_record
        lower, upper = self._historical_wall_interval(capability.actual_retrieval_readings)
        if (
            type(record) is not HistoricalSnapshotLineageRecord
            or record.retrieved_at_lower != lower
            or record.retrieved_at_upper != upper
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_CLOCK_BINDING_INVALID")
        try:
            runtime = capability._runtime
            runtime._verify_issued_snapshot(snapshot)
            rights_checked = self.revalidate_qualification_source_rights(
                rights,
                resources=resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
                configuration_digest=rights.configuration_digest,
                resource_binding_digest=rights.resource_binding_digest,
                qualified_scope_digest=rights.qualified_scope_digest,
                symbols=rights.symbols, purpose=rights.purpose,
            )
            if rights_checked is not rights:
                raise ValueError
            checked = contract._revalidate_historical_snapshot(
                self, grant, capability, snapshot, selection,
                task_id=capability.task_id, attempt_id=capability.attempt_id,
                resources=resources, application=application,
                runtime=runtime, snapshot_store=capability._snapshot_store,
                profile_lease=profile_lease,
                execution_policy=execution_policy,
                source_rights=rights,
            )
        except PaperMarketDataError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str and code.startswith("PAPER_REPLAY_"):
                raise PaperMarketDataError(code) from None
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED") from None
        if checked is not True:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKED")
        return capability

    def revoke_historical_snapshot_lineage(self, capability: HistoricalSnapshotLineage) -> None:
        if (
            type(capability) is not HistoricalSnapshotLineage
            or capability._issuer_token is not _HISTORICAL_LINEAGE_ISSUER_TOKEN
            or capability._owner is not self
        ):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_ISSUED")
        with _minute_source_owner_mutation(self):
            with self._historical_lineage_lock:
                if self._historical_lineage_issued.get(id(capability)) is not capability:
                    raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_NOT_ISSUED")
                if id(capability) in self._historical_lineage_revoked:
                    return
                self._historical_lineage_revoked.add(id(capability))
        try:
            capability._contract._revoke_historical_snapshot(
                self, capability._owner_grant, capability,
                task_id=capability.task_id, attempt_id=capability.attempt_id,
                source_rights=capability._source_rights,
                snapshot=capability._snapshot,
                selection=capability._selection,
                resources=capability._resources,
                application=capability._application,
                runtime=capability._runtime,
                snapshot_store=capability._snapshot_store,
                profile_lease=capability._profile_lease,
                execution_policy=capability._execution_policy,
            )
        except Exception as exc:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKE_FAILED") from exc

    def revalidate_historical_timeline_event(
        self, capability: HistoricalSnapshotLineage, event_evidence: Any,
        selection: Any, *, resources: Any, application: Any,
        profile_lease: Any, execution_policy: Any,
    ) -> bool:
        self.revalidate_historical_snapshot_lineage(
            capability, capability._snapshot, selection,
            resources=resources, application=application,
            profile_lease=profile_lease, execution_policy=execution_policy,
        )
        callback = capability._contract._revalidate_historical_event
        if not callable(callback):
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_EVENT_OWNER_NOT_IMPLEMENTED")
        try:
            result = callback(
                self, capability._owner_grant, capability, event_evidence,
                selection, task_id=capability.task_id,
                attempt_id=capability.attempt_id,
                resources=resources, application=application,
                runtime=capability._runtime,
                snapshot_store=capability._snapshot_store,
                profile_lease=profile_lease,
                execution_policy=execution_policy,
                source_rights=capability._source_rights,
            )
        except Exception as exc:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_EVENT_NOT_QUALIFIED") from exc
        return result is True

    def revoke_all_qualification_source_rights(self) -> None:
        """Permanently deny every static PIT right issued by this exact owner.

        This is a local shutdown hook. It never opens a provider, refreshes a
        clock, or creates replacement rights; all local entries are denied
        before owner cleanup callbacks run.
        """
        with _minute_source_owner_mutation(self) as state:
            entries = tuple(self._qualification_source_rights_issued.values())
            pending = tuple(
                entry for entry in entries
                if type(entry) is tuple and len(entry) == 5
                and id(entry[0]) not in self._qualification_source_rights_revoked
            )
            if not pending:
                return
            self._qualification_source_rights_generation += 1
            self._manual_quote_generation += 1
            for capability, _request_digest, _factory, _contract, _grant in pending:
                self._qualification_source_rights_revoked.add(id(capability))
            _minute_source_record_rights_revocation_locked(
                state, self, tuple(id(entry[0]) for entry in pending),
            )
            dependent_by_identity: dict[int, tuple[PaperMarketQualificationSourceRights, tuple[HistoricalSnapshotLineage, ...]]] = {}
            for capability, _request_digest, _factory, _contract, _grant in pending:
                dependent_by_identity[id(capability)] = (
                    capability, self._mark_historical_lineages_for_source_rights(capability),
                )
        historical_cleanup_failed = False
        for capability, dependent in dependent_by_identity.values():
            historical_cleanup_failed = (
                self._revoke_marked_historical_lineages(capability, dependent)
                or historical_cleanup_failed
            )
        failed = False
        for capability, _request_digest, factory, contract, grant in pending:
            if (
                type(factory) is not _PITSourceRightsOwnerFactory
                or type(contract) is not _PITSourceRightsOwnerContract
                or not _source_rights_factory_current(factory, capability.provider_contract_id)
                or contract.market_owner is not self
            ):
                failed = True
                continue
            try:
                contract._revoke_owner_grant(self, grant)
            except Exception:
                failed = True
        if failed:
            raise PaperMarketDataError("PAPER_CONFIG6_PIT_SOURCE_RIGHTS_REVOKE_FAILED")
        if historical_cleanup_failed:
            raise PaperMarketDataError("PAPER_REPLAY_HISTORICAL_SOURCE_REVOKE_FAILED")

    def prepare_phase_order_selection_context(self, request: Any) -> Any:
        """Prepare same-owner phase facts for planning, without granting authority.

        This narrow facade binds the request to this market-data instance's
        already-bound Paper runtime and Ledger snapshot, then delegates to the
        exact module-owned provider registry.  It does not probe providers,
        read market data itself, or turn this reader facade into a source
        qualification issuer.
        """
        from aq_next.data.paper_phase_evidence import (
            PhaseEvidenceError,
            PhaseEvidenceProviderRegistry,
            PhaseOrderSelectionPreparationRequest,
        )

        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        if type(request) is not PhaseOrderSelectionPreparationRequest:
            raise PaperMarketDataError("PHASE_SELECTION_PREPARATION_REQUEST_INVALID")
        ledger = getattr(self._runtime, "_ledger", None)
        if ledger is None or not callable(getattr(ledger, "snapshot", None)):
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_INVALID")
        state = ledger.snapshot()
        if (
            type(state) is not dict
            or state.get("origin") != "PAPER_DEFAULT"
            or state.get("account_type") == "PAPER_CREDIT"
            or state.get("account_id") != request.account_id
            or state.get("version") != request.expected_ledger_version
        ):
            raise PaperMarketDataError("PHASE_SELECTION_PREPARATION_BINDING_MISMATCH")
        try:
            instrument = canonical_instrument_identity(request.instrument_id)
            if instrument not in {
                canonical_instrument_identity(symbol)
                for symbol in self.symbols
            }:
                raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED")
        except PaperMarketDataError:
            raise
        except Exception as exc:
            raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_INVALID") from exc
        registry = self._phase_evidence_registry
        if type(registry) is not PhaseEvidenceProviderRegistry:
            raise PaperMarketDataError("PHASE_SUBMISSION_SOURCE_NOT_READY")
        try:
            prepared = registry.prepare_phase_order_selection_context(request)
        except PhaseEvidenceError as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_SUBMISSION_SOURCE_NOT_READY"
            raise PaperMarketDataError(code) from exc
        except Exception as exc:
            raise PaperMarketDataError("PHASE_SUBMISSION_SOURCE_NOT_READY") from exc
        return prepared

    def issue_phase_order_selection(
        self, request: Any, *, prepared_context: Any,
    ) -> Any:
        """Issue a transient final selection through the same exact Registry.

        The registry verifies preparation identity and reuses its original
        owner-held context.  This facade performs no second read or resampling.
        """
        from aq_next.data.paper_phase_evidence import (
            PhaseEvidenceError,
            PhaseEvidenceProviderRegistry,
            PhaseOrderSelectionPreparedContext,
            PhaseOrderSelectionRequest,
        )

        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        if (
            type(request) is not PhaseOrderSelectionRequest
            or type(prepared_context) is not PhaseOrderSelectionPreparedContext
        ):
            raise PaperMarketDataError("PHASE_SELECTION_BINDING_MISMATCH")
        ledger = getattr(self._runtime, "_ledger", None)
        if ledger is None or not callable(getattr(ledger, "snapshot", None)):
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_INVALID")
        state = ledger.snapshot()
        if (
            type(state) is not dict
            or state.get("origin") != "PAPER_DEFAULT"
            or state.get("account_type") == "PAPER_CREDIT"
            or state.get("account_id") != request.account_id
            or state.get("version") != request.expected_ledger_version
        ):
            raise PaperMarketDataError("PHASE_SELECTION_BINDING_MISMATCH")
        registry = self._phase_evidence_registry
        if type(registry) is not PhaseEvidenceProviderRegistry:
            raise PaperMarketDataError("PHASE_SUBMISSION_SOURCE_NOT_READY")
        try:
            return registry.issue_phase_order_selection(
                request, prepared_context=prepared_context,
            )
        except PhaseEvidenceError as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_SELECTION_NOT_QUALIFIED"
            raise PaperMarketDataError(code) from exc
        except Exception as exc:
            raise PaperMarketDataError("PHASE_SELECTION_NOT_QUALIFIED") from exc

    def _require_provider(self) -> Any:
        if self.provider is None:
            raise PaperMarketDataError("PAPER_DATA_NOT_READY", self.last_error or "provider probe failed")
        return self.provider

    def _daily_listing_capture_clock(self):
        return self._reading().upper

    def daily_listing_facts(self, instrument_id, target_date, **binding):
        from aq_next.data.paper_daily_listing import resolve_daily_listing_facts

        return resolve_daily_listing_facts(self, instrument_id, target_date, **binding)

    def daily_decision_valuation_marks(self, instrument_ids, target_date, **binding):
        from aq_next.data.paper_daily_source_consumer import daily_decision_valuation

        return daily_decision_valuation(self, instrument_ids, target_date, **binding)

    def daily_closing_valuation_marks(self, instrument_ids, trading_day):
        from aq_next.data.paper_daily_source_consumer import daily_closing_valuation

        return daily_closing_valuation(self, instrument_ids, trading_day)

    def daily_risk_observation_marks(self, instrument_ids, trading_day, *, reading=None):
        from aq_next.data.paper_daily_source_consumer import daily_risk_valuation

        return daily_risk_valuation(self, instrument_ids, trading_day, reading=reading)

    def resolve_daily_order(self, ledger_snapshot, order_id):
        from aq_next.data.paper_daily_source_consumer import daily_order_event

        return daily_order_event(self, ledger_snapshot, order_id)

    def _daily(
        self, now: datetime, *, symbols: tuple[str, ...] | None = None,
        _provider: Any | None = None, _record_diagnostics: bool = True,
        _date_range: tuple[str, str] | None = None,
    ) -> tuple[tuple[DailyQuote, ...], tuple[DailyQuote, ...]]:
        provider = self._require_provider() if _provider is None else _provider
        request_symbols = self._request_symbols(symbols)
        begin = (now.date() - timedelta(days=180)).isoformat()
        # See _fetch: never ask for a bar whose session has not closed yet.
        end = latest_available_trade_date(now).isoformat()
        if _date_range is not None:
            try:
                if (type(_date_range) is not tuple or len(_date_range) != 2
                        or any(type(value) is not str for value in _date_range)):
                    raise ValueError()
                first, last = (date.fromisoformat(value) for value in _date_range)
                if (tuple(day.isoformat() for day in (first, last)) != _date_range
                        or not timedelta(0) <= last - first <= timedelta(days=180)
                        or last > latest_available_trade_date(now)):
                    raise ValueError()
            except (TypeError, ValueError):
                raise PaperMarketDataError("PAPER_DAILY_ACQUISITION_RANGE_INVALID") from None
            begin, end = _date_range
        try:
            if _record_diagnostics:
                self.last_snapshot_provider_call_count += 1
            raw = provider.fetch_daily(request_symbols, begin=begin, end=end, adjusted=False)
            if _record_diagnostics:
                self.last_snapshot_provider_call_count += 1
            adjusted = provider.fetch_daily(request_symbols, begin=begin, end=end, adjusted=True)
        except FreeMarketDataError as exc:
            if _record_diagnostics and exc.code == "FREE_DATA_BSE_HISTORY_MISSING":
                self.last_market_data_missing_instruments = tuple(sorted(
                    _instrument_id(_plain_symbol(symbol))
                    for symbol in request_symbols
                    if _instrument_id(_plain_symbol(symbol)).startswith("CN.BJ.")
                ))
            raise PaperMarketDataError(exc.code) from exc
        try:
            return self._align_daily(
                tuple(raw), tuple(adjusted), symbols=symbols, record_diagnostics=_record_diagnostics,
            )
        except PaperMarketDataError:
            raise

    def snapshot(self, task: Any, *, symbols: tuple[str, ...] | None = None) -> Snapshot:
        if self._daily_price_mode():
            from aq_next.daily_scope_source import current_daily_scope_source_view
            from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

            view = current_daily_scope_source_view(self)
            if view is not None and view.financial_only_execution_active:
                raise PaperMarketDataError("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")
            from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime

            return acquire_daily_snapshot_from_runtime(
                self, task, symbols=symbols, include_listing_facts=True,
                include_financials=self._runtime._strategy_version != MARKET_PAPER_STRATEGY,
            )
        return self._snapshot_from_providers(
            task, symbols=symbols, provider=self._require_provider(),
            financials_provider=self._financials_provider,
        )

    def _snapshot_from_providers(
        self, task: Any, *, symbols: tuple[str, ...] | None,
        provider: Any, financials_provider: Any | None,
        before_import: Callable[[], None] | None = None,
        record_diagnostics: bool = True,
        read_clock: Callable[[], ClockReading] | None = None,
        daily_range: tuple[str, str] | None = None,
        financial_symbols: tuple[str, ...] | None = None,
        research_only: bool = False,
    ) -> Snapshot:
        """The original snapshot pipeline, shared by qualified and limited use."""
        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        if record_diagnostics:
            self.last_snapshot_provider_call_count = 0
        read_clock = self._reading if read_clock is None else read_clock
        request_symbols = self._request_symbols(symbols)
        financial_request_symbols = request_symbols if financial_symbols is None else financial_symbols
        if (type(financial_request_symbols) is not tuple
                or len(set(financial_request_symbols)) != len(financial_request_symbols)
                or not set(financial_request_symbols).issubset(request_symbols)):
            raise PaperMarketDataError("PAPER_DAILY_SOURCE_SCOPE_INVALID")
        now = read_clock().lower.astimezone(SHANGHAI)
        raw, adjusted = self._daily(
            now, symbols=symbols, _provider=provider, _record_diagnostics=record_diagnostics,
            **({"_date_range": daily_range} if daily_range is not None else {}),
        )
        financials = None
        financial_failure_code: str | None = None
        financial_attempt_at: datetime | None = None
        if financials_provider is not None:
            from aq_next.data.observed_financials import FinancialDataError
            # This outer trusted-clock sample proves that a financial fetch was
            # attempted without borrowing any time from the failing provider.
            financial_attempt_at = read_clock().upper.astimezone(SHANGHAI)
            try:
                if record_diagnostics:
                    self.last_snapshot_provider_call_count += 1
                financials = financials_provider.fetch(financial_request_symbols)
                financial_issues = tuple(issue.code for issue in financials.issues)
            except FinancialDataError as exc:
                # Missing fundamentals remain an explicit research limitation;
                # no fallback values or execution evidence are fabricated.
                financial_failure_code = exc.code
                # FINANCIALS_MISSING is already the stable research-input
                # issue; appending it twice would make the snapshot document
                # fail import validation (duplicate codes are rejected).
                financial_issues = (
                    (exc.code,) if exc.code == "FINANCIALS_MISSING"
                    else (exc.code, "FINANCIALS_MISSING")
                )
        else:
            # Historical replay without an explicitly supplied archive has
            # no eligible financial source.  Keep that gap in the immutable
            # snapshot instead of allowing a caller to infer complete data.
            financial_issues = ("FINANCIALS_MISSING",)
        if record_diagnostics:
            self.last_financial_issues = financial_issues
        # A request's start is not when its response became available.  The
        # upper bound conservatively includes the clock's uncertainty; later
        # research still has to establish cutoff <= its own decision time.
        observed_at = read_clock().upper.astimezone(SHANGHAI)
        if financial_attempt_at is not None and financial_attempt_at > observed_at:
            raise PaperMarketDataError("PAPER_FINANCIAL_CLOCK_REGRESSION")
        if financials is not None and financials.knowledge_cutoff > observed_at:
            raise PaperMarketDataError("PAPER_FINANCIAL_CLOCK_REGRESSION")
        failure_status_records: tuple[dict[str, Any], ...] = ()
        if financial_failure_code is not None:
            from aq_next.data.observed_financials import financial_failure_status_records
            try:
                failure_status_records = financial_failure_status_records(
                    financials_provider,
                    financial_request_symbols,
                    failure_code=financial_failure_code,
                    attempted_at=financial_attempt_at,
                )
            except FinancialDataError as exc:
                raise PaperMarketDataError("PAPER_FINANCIAL_FAILURE_STATUS_INVALID") from exc
        if set(financial_request_symbols) != set(request_symbols):
            financial_issues = tuple(dict.fromkeys((*financial_issues, "FINANCIALS_MISSING")))
        stamp = observed_at.isoformat()
        task_key = str(getattr(task, "task_key", "task"))
        nonce = hashlib.sha256((task_key + "|" + stamp).encode("utf-8")).hexdigest()[:24]
        try:
            document = provider.snapshot_document(
                raw,
                adjusted,
                snapshot_id="PAPER-OBSERVED-" + nonce,
                revision_id="PAPER-REV-" + hashlib.sha256(
                    (nonce + provider.provider_id).encode("utf-8")
                ).hexdigest()[:24],
                snapshot_at=observed_at,
                observed_at=observed_at,
            )
            if financials is not None or failure_status_records or financial_issues:
                payload = json.loads(document)
                rows = []
                if financials is not None:
                    provenance = {
                        (item["instrument_id"], item["period_end"]): item
                        for item in financials.provenance_records
                    }
                    for item in financials.financials:
                        source = provenance.get((item["instrument_id"], item["period_end"]))
                        if source is None:
                            raise PaperMarketDataError("PAPER_FINANCIAL_PROVENANCE_MISSING")
                        rows.append({**item, "provenance": source})
                payload["financials"] = rows
                payload["source"]["research_input_issues"] = list(financial_issues)
                payload["source"]["financial_fetch_status"] = list(
                    financials.fetch_status_records if financials is not None
                    else failure_status_records
                )
                document = _canonical(payload).encode("utf-8")
            # Bind the exact rows returned by the selected daily providers and
            # the selected financial observation, not the configured primary.
            # All evidence stays inside the original immutable snapshot bytes.
            from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence

            payload = attach_snapshot_source_evidence(
                json.loads(document), raw, adjusted, financial_batch=financials,
            )
            document = _canonical(payload).encode("utf-8")
            if before_import is not None:
                before_import()
            return self._runtime.import_snapshot(
                document,
                cutoff=observed_at,
                synthetic=False,
                source_origin=SourceOrigin.OBSERVED_FREE,
                **({"_research_only": True} if research_only else {}),
            )
        except FreeMarketDataError as exc:
            raise PaperMarketDataError(exc.code) from exc

    def refresh_analysis_snapshot(
        self, *, instrument_ids: tuple[str, ...], request_id: str,
        assert_current: Callable[[], None],
        provider_factories: tuple[Callable[[], Any], ...] = (),
        preflight_data_usage: Callable[[Mapping], Mapping] | None = None,
        data_usage_capability_factory: Callable[..., Any] | None = None,
        verify_source_clock: Callable[[ClockReading], None] | None = None,
        assert_wait_current: Callable[[], None] | None = None,
    ) -> Mapping[str, Any]:
        """Acquire a limited research snapshot without selecting a Paper source.

        Factories and preflight come from the original trusted resource host,
        never from a UI payload. No readiness, provider qualification, task,
        intent or model-input authorization is created by this method.
        """
        from aq_next.data.analysis_snapshot_acquisition import (
            AnalysisSnapshotAcquisitionError, AnalysisSnapshotAttemptGuard, public_error_code,
        )
        from aq_next.data.observed_financials import ObservedFinancialsProvider
        from aq_next.data.market_source_selection import can_switch_source, source_selection

        base = {
            "schema_id": "AQN-ANALYSIS-SNAPSHOT-REFRESH/1", "status": "NOT_READY",
            "snapshot_id": None, "snapshot_content_hash": None, "content_hash": None,
            "knowledge_cutoff": None, "instrument_ids": [], "limitations": [],
            "model_input_authorized": False,
        }

        def unavailable(code: str, *, status: str = "NOT_READY", extra=()):
            return {**base, "status": status, "error_code": code,
                    "limitations": sorted({code, *extra})}

        from aq_next.daily_scope_source import current_daily_scope_source_view

        active_view = current_daily_scope_source_view(self)
        if active_view is not None and active_view.financial_only_execution_active:
            return unavailable("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")

        # Validate the bounded scope without touching a source, clock or budget.
        try:
            if (type(instrument_ids) is not tuple or not 1 <= len(instrument_ids) <= 8
                    or any(type(item) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", item) is None
                           for item in instrument_ids)
                    or len(set(instrument_ids)) != len(instrument_ids)
                    or type(request_id) is not str or re.fullmatch(r"[A-Za-z0-9_.:-]{1,160}", request_id) is None):
                return unavailable("ANALYSIS_SOURCE_REQUEST_INVALID")
            symbols = tuple(f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instrument_ids)
            self._validate_scoped_symbols(symbols)
            base["instrument_ids"] = list(instrument_ids)
        except (PaperMarketDataError, FreeMarketDataError) as exc:
            return unavailable(exc.code)
        if not callable(preflight_data_usage):
            return unavailable("ANALYSIS_SOURCE_ENTITLEMENT_PREFLIGHT_REQUIRED")
        if not callable(data_usage_capability_factory):
            return unavailable("ANALYSIS_SOURCE_DATA_USAGE_OWNER_REQUIRED")
        if not callable(assert_current) or not callable(verify_source_clock):
            return unavailable("ANALYSIS_SOURCE_HOST_CLOCK_REQUIRED")
        if assert_wait_current is not None and not callable(assert_wait_current):
            return unavailable("ANALYSIS_SOURCE_HOST_WAIT_GUARD_INVALID")
        if (type(provider_factories) is not tuple or not provider_factories
                or len(provider_factories) > 2
                or len({id(factory) for factory in provider_factories}) != len(provider_factories)):
            return unavailable("ANALYSIS_SOURCE_CONFIGURED_PROVIDER_REQUIRED")
        if any(factory not in {EfinanceAshareProvider, AkshareAshareProvider} for factory in provider_factories):
            return unavailable("ANALYSIS_SOURCE_ATTEMPT_GUARD_UNAVAILABLE")
        if self._runtime is None:
            return unavailable("ANALYSIS_SOURCE_RUNTIME_BINDING_REQUIRED")
        if not self._analysis_snapshot_lock.acquire(blocking=False):
            return unavailable("ANALYSIS_SOURCE_REFRESH_BUSY")
        guard = None
        try:
            guard = AnalysisSnapshotAttemptGuard(
                owner=self, instrument_ids=instrument_ids, request_id=request_id,
                assert_current=assert_current, preflight_data_usage=preflight_data_usage,
                data_usage_capability_factory=data_usage_capability_factory,
                verify_source_clock=verify_source_clock,
                assert_wait_current=assert_wait_current,
            )
            guard.current()
            # Factories are already scoped by the owner. The DATA guard
            # rechecks entitlement and budget for every actual request.
            failures: list[str] = []
            snapshot = None
            attempted_upstreams = set()
            contains_bj = any(symbol.endswith(".BJ") for symbol in symbols)
            for factory in provider_factories:
                upstream = "EASTMONEY" if factory is EfinanceAshareProvider or contains_bj else "TENCENT"
                if upstream in attempted_upstreams:
                    continue
                attempted_upstreams.add(upstream)
                guard.current()
                candidate_start = len(guard.pending)
                try:
                    provider = factory(attempt_guard=guard)
                    financials = ObservedFinancialsProvider(
                        clock=lambda: guard.reading().upper.astimezone(SHANGHAI), attempt_guard=guard,
                    )
                    snapshot = self._snapshot_from_providers(
                        SimpleNamespace(task_key="ANALYSIS:" + request_id), symbols=symbols,
                        provider=provider, financials_provider=financials,
                        before_import=guard.assert_publishable,
                        record_diagnostics=False,
                        read_clock=guard.reading,
                    )
                    break
                except (FreeMarketDataError, PaperMarketDataError) as exc:
                    failures.append(exc.code)
                    guard.fail_pending(candidate_start, exc.code)
                    # A source/host cancellation cannot become a fallback
                    # request. Revalidate before any later configured attempt.
                    guard.current()
                    if guard.blockers:
                        raise AnalysisSnapshotAcquisitionError(sorted(guard.blockers)[0]) from exc
                    if not can_switch_source(exc.code):
                        raise
            if snapshot is None:
                raise PaperMarketDataError(failures[-1] if failures else "ANALYSIS_SOURCE_EMPTY")
            guard.finish(success=True)
            limitations = set(snapshot.source.research_input_issues) | guard.blockers | {
                "SOURCE_AUTHENTICITY_UNVERIFIED", "MODEL_INPUT_RIGHTS_UNVERIFIED",
            }
            if snapshot.source_evidence_json is not None:
                for row in json.loads(snapshot.source_evidence_json)["rows"]:
                    limitations.update(row["limitations"])
                    if row["missing_reason"] is not None:
                        limitations.add(row["missing_reason"])
            data_day = max((bar.trade_date for bar in snapshot.raw_prices), default=None)
            return {**base, "status": "SAVED", "error_code": None,
                    "snapshot_id": snapshot.snapshot_id,
                    "snapshot_content_hash": snapshot.content_hash, "content_hash": snapshot.content_hash,
                    "knowledge_cutoff": snapshot.knowledge_cutoff.isoformat(),
                    "source_selection": source_selection(
                        "DAILY_RESEARCH", "DEGRADED" if failures else "READY",
                        source=provider.provider_id, upstream=upstream,
                        data_at=data_day.isoformat() if data_day is not None else None,
                        reason=failures[0] if failures else None,
                        locked=provider.provider_id if len(provider_factories) == 1 else None,
                    ),
                    "limitations": sorted(limitations)}
        except Exception as exc:
            code = public_error_code(exc, "ANALYSIS_SOURCE_REFRESH_FAILED")
            extras = set() if guard is None else guard.blockers
            if guard is not None:
                try:
                    guard.finish(success=False)
                except Exception as settlement_error:
                    extras.add(public_error_code(settlement_error, "ANALYSIS_SOURCE_SETTLEMENT_FAILED"))
            return unavailable(code, status="NOT_READY" if isinstance(exc, AnalysisSnapshotAcquisitionError)
                               else "FAILED", extra=extras)
        except BaseException:
            # Preserve system cancellation while settling earlier successful
            # transports that were still waiting for snapshot validation.
            if guard is not None:
                try:
                    guard.finish(success=False)
                except Exception:
                    pass
            raise
        finally:
            self._analysis_snapshot_lock.release()

    def _intraday(
        self, now: datetime, *, target_date: str | None = None,
        provider: Any | None = None,
        symbols: tuple[str, ...] | None = None,
        deadline: float | None = None,
    ) -> tuple[Any, ...]:
        provider = self._require_provider() if provider is None else provider
        request_symbols = self._request_symbols(symbols)
        end = target_date or now.date().isoformat()
        try:
            if deadline is not None:
                if getattr(provider, "supports_bounded_valuation", False) is not True:
                    raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_UNSUPPORTED")
                rows = provider.fetch_intraday(
                    request_symbols, minutes=1, deadline=deadline,
                )
            elif isinstance(provider, EfinanceAshareProvider):
                rows = provider.fetch_intraday(request_symbols, begin=end, end=end, minutes=1)
            else:
                rows = provider.fetch_intraday(request_symbols, minutes=1)
        except PaperMarketDataError:
            raise
        except FreeMarketDataError as exc:
            if exc.code == "FREE_DATA_BSE_INTRADAY_MISSING":
                self.last_intraday_missing_instruments = tuple(sorted(
                    _instrument_id(_plain_symbol(symbol))
                    for symbol in request_symbols
                    if _instrument_id(_plain_symbol(symbol)).startswith("CN.BJ.")
                ))
            raise PaperMarketDataError(exc.code) from exc
        rows = tuple(rows)
        expected = {_instrument_id(_plain_symbol(symbol)) for symbol in request_symbols}
        covered = {
            row.instrument_id if isinstance(row, MinuteQuote)
            else row.get("instrument_id") if isinstance(row, Mapping) else None
            for row in rows
        }
        self.last_intraday_missing_instruments = tuple(sorted(
            item for item in expected - covered if item is not None
        ))
        return rows

    @staticmethod
    def _row_fields(row: Any) -> tuple[str, datetime, str, int, dict[str, Any]]:
        if isinstance(row, MinuteQuote):
            event_time = _quote_time(row.event_time)
            price = _safe_price(row.close)
            volume = row.volume
            payload = {
                "instrument_id": row.instrument_id,
                "symbol": row.symbol,
                "event_time": row.event_time,
                "open": row.open,
                "high": row.high,
                "low": row.low,
                "close": row.close,
                "volume": row.volume,
                "amount": row.amount,
                "source": row.source,
            }
            return row.instrument_id, event_time, price, volume, payload
        if not isinstance(row, Mapping):
            raise PaperMarketDataError("PAPER_QUOTE_SCHEMA_INVALID")
        try:
            instrument = str(row["instrument_id"])
            event_time = _quote_time(row["event_time"])
            price = _safe_price(row["close"])
            volume = int(row["volume"])
        except (KeyError, TypeError, ValueError, OverflowError) as exc:
            raise PaperMarketDataError("PAPER_QUOTE_SCHEMA_INVALID") from exc
        if volume < 0:
            raise PaperMarketDataError("PAPER_QUOTE_VOLUME_INVALID")
        return instrument, event_time, price, volume, dict(row)

    @staticmethod
    def _provider_type_id(provider: Any) -> str:
        provider_type = type(provider)
        return f"{provider_type.__module__}.{provider_type.__qualname__}"

    def _manual_quote_binding_digest(self, provider: Any) -> str:
        return hashlib.sha256(_canonical({
            "provider_id": getattr(provider, "provider_id", None),
            "provider_type": self._provider_type_id(provider),
            "symbols": self.symbols,
            "scoped_snapshots": self._scoped_snapshots,
        }).encode("utf-8")).hexdigest()

    def _latest_manual_quote(self, instrument_id: str, target_date: str):
        reading = self._reading()
        now = reading.lower.astimezone(SHANGHAI)
        if now.date().isoformat() != target_date:
            raise PaperMarketDataError("PAPER_QUOTE_TARGET_DATE_INVALID")
        with _minute_source_manual_quote_scope(self):
            provider = self._require_provider()
            owner_generation = self._manual_quote_generation
            rights_generation = self._qualification_source_rights_generation
        rows = self._intraday(
            now, symbols=self._symbols_for_instrument(instrument_id), provider=provider,
        )
        candidates: list[tuple[datetime, str, dict[str, Any]]] = []
        for row in rows:
            instrument, event_time, price, _volume, payload = self._row_fields(row)
            if (instrument != instrument_id or event_time > now
                    or event_time.date() != now.date() or not _in_session(event_time)):
                continue
            candidates.append((event_time, price, payload))
        if not candidates:
            raise PaperMarketDataError("PAPER_QUOTE_NOT_READY")
        selected = max(candidates, key=lambda item: (item[0], item[1]))
        with _minute_source_manual_quote_scope(self):
            if (self.provider is not provider
                    or self._manual_quote_generation != owner_generation
                    or self._qualification_source_rights_generation != rights_generation):
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
        return provider, reading, owner_generation, rights_generation, selected

    def _daily_price_mode(self) -> bool:
        spec = getattr(self._runtime, "_daily_research_spec", None)
        return getattr(spec, "account_configuration_schema", None) == "AQN-PAPER-ACCOUNT-CONFIG/7"

    def daily_price_reference_for(self, instrument_id: str, target_date: str, **binding) -> dict[str, Any]:
        from aq_next.data.paper_daily_source_consumer import daily_price_reference

        return daily_price_reference(self, instrument_id, target_date, **binding)

    def price_for(self, instrument_id: str, target_date: str, side: str) -> str:
        """Return the selected original-owner reference for backend planning."""
        del side
        if self._daily_price_mode():
            return self.daily_price_reference_for(instrument_id, target_date)["price"]
        *_owner, selected = self._latest_manual_quote(instrument_id, target_date)
        return selected[1]

    def price_reference_for(self, instrument_id: str, target_date: str) -> dict[str, Any]:
        """Issue a reference to one exact observed row for confirmation revalidation.

        This is an extension of the original market-data owner.  It returns
        the same latest quote as ``price_for`` together with the raw-row and
        provider bindings; it never estimates a price or creates a fill.
        """
        if self._daily_price_mode():
            return self.daily_price_reference_for(instrument_id, target_date)
        provider, reading, owner_generation, rights_generation, selected = (
            self._latest_manual_quote(instrument_id, target_date)
        )
        event_time, price, payload = selected
        provider_id = getattr(provider, "provider_id", None)
        if type(provider_id) is not str or not provider_id:
            raise PaperMarketDataError("PAPER_QUOTE_SOURCE_BINDING_INVALID")
        raw_digest = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
        return {
            "schema": "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1",
            "instrument_id": instrument_id,
            "target_date": target_date,
            "price": price,
            "event_time": event_time.isoformat(),
            "source": payload.get("source"),
            "provider_id": provider_id,
            "provider_type": self._provider_type_id(provider),
            "provider_binding_digest": self._manual_quote_binding_digest(provider),
            "raw_payload_sha256": raw_digest,
            "owner_generation": owner_generation,
            "source_rights_generation": rights_generation,
            "clock_origin": reading.origin,
            "clock_lower": reading.lower.isoformat(),
            "clock_upper": reading.upper.isoformat(),
        }

    def validate_price_reference(self, reference: Mapping[str, Any]) -> bool:
        """Re-read only to prove the original row is still present and unchanged.

        The method does not call ``price_for`` and does not return a newer row.
        A missing/changed original reference is a refusal, never a repricing
        opportunity.
        """
        if self._daily_price_mode():
            from aq_next.data.paper_daily_source_consumer import revalidate_daily_price_reference

            return revalidate_daily_price_reference(self, reference)
        required = {
            "schema", "instrument_id", "target_date", "price", "event_time",
            "source", "provider_id", "provider_type", "provider_binding_digest",
            "raw_payload_sha256", "owner_generation", "source_rights_generation",
            "clock_origin", "clock_lower", "clock_upper",
        }
        if (not isinstance(reference, Mapping) or set(reference) != required
                or reference.get("schema") != "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1"):
            raise PaperMarketDataError("PAPER_QUOTE_REFERENCE_INVALID")
        try:
            instrument_id = reference["instrument_id"]
            target_date = reference["target_date"]
            event_time = _quote_time(reference["event_time"])
            clock_lower = _quote_time(reference["clock_lower"])
            clock_upper = _quote_time(reference["clock_upper"])
            price = _safe_price(reference["price"])
            owner_generation = reference["owner_generation"]
            rights_generation = reference["source_rights_generation"]
            provider_binding = reference["provider_binding_digest"]
            raw_digest = reference["raw_payload_sha256"]
        except (KeyError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_QUOTE_REFERENCE_INVALID") from exc
        if (type(instrument_id) is not str or not instrument_id
                or type(target_date) is not str or not target_date
                or type(owner_generation) is not int or owner_generation < 0
                or type(rights_generation) is not int or rights_generation < 0
                or type(provider_binding) is not str or re.fullmatch(r"[0-9a-f]{64}", provider_binding) is None
                or type(raw_digest) is not str or re.fullmatch(r"[0-9a-f]{64}", raw_digest) is None
                or type(reference.get("provider_id")) is not str
                or type(reference.get("provider_type")) is not str
                or type(reference.get("clock_origin")) is not str
                or clock_lower > clock_upper or event_time.date().isoformat() != target_date):
            raise PaperMarketDataError("PAPER_QUOTE_REFERENCE_INVALID")
        with _minute_source_manual_quote_scope(self):
            provider = self._require_provider()
            if (self._manual_quote_generation != owner_generation
                    or self._qualification_source_rights_generation != rights_generation
                    or getattr(provider, "provider_id", None) != reference["provider_id"]
                    or self._provider_type_id(provider) != reference["provider_type"]
                    or self._manual_quote_binding_digest(provider) != provider_binding):
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
        reading = self._reading()
        now = reading.lower.astimezone(SHANGHAI)
        if (reading.origin != reference["clock_origin"]
                or reading.lower < clock_lower or reading.upper < clock_upper
                or reading.upper - reading.lower != clock_upper - clock_lower
                or event_time > now):
            raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
        rows = self._intraday(
            now, symbols=self._symbols_for_instrument(instrument_id), provider=provider,
        )
        for row in rows:
            instrument, observed_at, observed_price, _volume, payload = self._row_fields(row)
            if (instrument == instrument_id and observed_at == event_time
                    and observed_price == price
                    and hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest() == raw_digest):
                with _minute_source_manual_quote_scope(self):
                    if (self.provider is not provider
                            or self._manual_quote_generation != owner_generation
                            or self._qualification_source_rights_generation != rights_generation):
                        raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
                return True
        raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")

    @contextmanager
    def quote_reference_commit_scope(
        self, reference: Mapping[str, Any], *, expires_at: str,
    ):
        """Hold the original quote-source revocation fence through Ledger commit."""
        if self._daily_price_mode():
            # Daily adapters are lazy. Their original SOURCE/rights fence and
            # exact cold receipt replace the minute provider's live identity.
            with _minute_pit_rights_owner_scope(self, pin=True):
                self.assert_quote_reference_commit_current(reference, expires_at=expires_at)
                yield
            return
        try:
            expires = _quote_time(expires_at)
            owner_generation = reference["owner_generation"]
            rights_generation = reference["source_rights_generation"]
            clock_origin = reference["clock_origin"]
        except (KeyError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_QUOTE_REFERENCE_INVALID") from exc
        with _minute_source_manual_quote_scope(self, commit_scope=True):
            provider = self._require_provider()
            if (self._manual_quote_generation != owner_generation
                    or self._qualification_source_rights_generation != rights_generation
                    or getattr(provider, "provider_id", None) != reference.get("provider_id")
                    or self._provider_type_id(provider) != reference.get("provider_type")
                    or self._manual_quote_binding_digest(provider)
                       != reference.get("provider_binding_digest")):
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
            reading = self._reading()
            if reading.origin != clock_origin or reading.upper >= expires:
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
            yield

    def assert_quote_reference_commit_current(
        self, reference: Mapping[str, Any], *, expires_at: str,
    ) -> None:
        """Recheck the held reference/age at the Ledger's before-commit hook."""
        if self._daily_price_mode():
            from aq_next.data.paper_daily_source_consumer import revalidate_daily_price_reference

            with _minute_pit_rights_owner_scope(self, pin=False):
                revalidate_daily_price_reference(self, reference)
                if self._reading().upper >= _quote_time(expires_at):
                    raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
            return
        try:
            expires = _quote_time(expires_at)
            owner_generation = reference["owner_generation"]
            rights_generation = reference["source_rights_generation"]
            clock_origin = reference["clock_origin"]
        except (KeyError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_QUOTE_REFERENCE_INVALID") from exc
        with _minute_source_manual_quote_scope(self):
            provider = self._require_provider()
            if (self._manual_quote_generation != owner_generation
                    or self._qualification_source_rights_generation != rights_generation
                    or getattr(provider, "provider_id", None) != reference.get("provider_id")
                    or self._provider_type_id(provider) != reference.get("provider_type")
                    or self._manual_quote_binding_digest(provider)
                       != reference.get("provider_binding_digest")):
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")
            reading = self._reading()
            if (reading.origin != clock_origin
                    or reading.lower < _quote_time(reference["clock_lower"])
                    or reading.upper < _quote_time(reference["clock_upper"])
                    or reading.upper - reading.lower
                       != _quote_time(reference["clock_upper"])
                          - _quote_time(reference["clock_lower"])
                    or reading.upper >= expires):
                raise PaperMarketDataError("PAPER_QUOTE_SOURCE_INVALIDATED")

    def phase_valuation_marks(self, request):
        """Whole-account dated references from this exact original source owner."""
        from aq_next.data.paper_phase_valuation import PhaseValuationRequest, validate_issued_valuation
        from aq_next.data.paper_phase_valuation import (
            CloseAuctionValuationRequest, validate_issued_close_auction_valuation,
        )
        from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
        is_close_auction = type(request) is CloseAuctionValuationRequest
        if (not is_close_auction and type(request) is not PhaseValuationRequest) or self._runtime is None:
            raise PaperMarketDataError("PHASE_VALUATION_REQUEST_INVALID")
        snapshot = self._runtime._ledger.snapshot()
        if (snapshot.get("account_id") != request.account_id
                or snapshot.get("version") != request.ledger_version):
            raise PaperMarketDataError("PAPER_VALUATION_LEDGER_VERSION_CHANGED")
        held = {canonical_instrument_identity(lot["instrument_id"])
                for lot in snapshot["lots"] if lot["quantity"] > 0}
        authorized = {_instrument_id(_plain_symbol(symbol)) for symbol in self.symbols}
        if not held <= set(request.instrument_ids) or not set(request.instrument_ids) <= authorized:
            raise PaperMarketDataError("PHASE_VALUATION_MARK_SET_INVALID")
        registry = self._phase_evidence_registry
        if type(registry) is not PhaseEvidenceProviderRegistry:
            raise PaperMarketDataError("PHASE_VALUATION_SOURCE_NOT_READY")
        result = (
            registry.issue_close_auction_valuation(request)
            if is_close_auction else registry.issue_phase_valuation(request)
        )
        final = self._clock.commit_reading()
        if is_close_auction:
            validate_issued_close_auction_valuation(result, request, final)
        else:
            validate_issued_valuation(result, final)
        after = self._runtime._ledger.snapshot()
        if (after.get("account_id") != request.account_id or after.get("version") != request.ledger_version
                or self._phase_evidence_registry is not registry):
            raise PaperMarketDataError("PAPER_VALUATION_LEDGER_VERSION_CHANGED")
        return result

    def valuation_marks(
        self, instrument_ids: tuple[str, ...], target_date: str, *, for_close: bool = False,
    ) -> Mapping[str, Any]:
        """Fetch fresh RAW minute marks for one complete ledger valuation set.

        The absolute batch deadline begins on entry and is shared by every
        group of at most eight securities. A partial result is never returned.
        """
        deadline = monotonic_time.monotonic() + 24.0
        if type(for_close) is not bool:
            raise PaperMarketDataError("PAPER_VALUATION_REQUEST_INVALID")
        if self._runtime is None:
            raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
        if (
            type(instrument_ids) is not tuple
            or not instrument_ids
            or len(instrument_ids) > 10_000
            or any(type(item) is not str for item in instrument_ids)
            or len(set(instrument_ids)) != len(instrument_ids)
            or type(target_date) is not str
        ):
            raise PaperMarketDataError("PAPER_VALUATION_REQUEST_INVALID")
        from aq_next.research.team_binding import MARKET_PAPER_STRATEGY

        provider = self._require_provider()
        replay_binding = (
            self._configured_minute_replay_partial_binding
            if self._runtime._strategy_version == MARKET_PAPER_STRATEGY else None
        )
        if replay_binding is None and getattr(provider, "supports_bounded_valuation", False) is not True:
            raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_UNSUPPORTED")
        provider_id = self.provider_id
        if not isinstance(provider_id, str) or not provider_id:
            raise PaperMarketDataError("PAPER_VALUATION_SOURCE_INVALID")
        expected_symbols: dict[str, str] = {}
        for symbol in self.symbols:
            try:
                # Keep the authorized exchange-qualified spelling for scoped
                # provider calls; _plain_symbol is only for identity lookup.
                expected_symbols[_instrument_id(_plain_symbol(symbol))] = symbol
            except (FreeMarketDataError, TypeError, ValueError) as exc:
                raise PaperMarketDataError("PAPER_DATA_AUTHORITY_INVALID") from exc
        for instrument_id in instrument_ids:
            if instrument_id not in expected_symbols:
                raise PaperMarketDataError("PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED")
        try:
            reading_before = self._reading()
            ledger_before = self._runtime._ledger.snapshot()
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperMarketDataError(
                code if isinstance(code, str) else "PAPER_VALUATION_LEDGER_UNAVAILABLE"
            ) from exc
        missing_clock_identity = object()
        try:
            expected_clock_provider = getattr(self._clock, "provider_id")
        except AttributeError:
            expected_clock_provider = getattr(
                self._clock, "PROVIDER_ID", missing_clock_identity
            )
        clock_identity_mismatch = (
            expected_clock_provider is not missing_clock_identity
            and (
                type(expected_clock_provider) is not str
                or reading_before.origin != expected_clock_provider
            )
        )
        if (
            clock_identity_mismatch
            or reading_before.lower.astimezone(SHANGHAI).date().isoformat() != target_date
            or not _valuation_window(reading_before, for_close=for_close)
        ):
            raise PaperMarketDataError("PAPER_VALUATION_SESSION_INVALID")
        if replay_binding is not None:
            replay_binding._validate_static_context(self, ledger_before)
        marks: dict[str, tuple[datetime, dict[str, Any]]] = {}
        for offset in range(0, len(instrument_ids), 8):
            if monotonic_time.monotonic() >= deadline:
                raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_EXCEEDED")
            batch = instrument_ids[offset:offset + 8]
            symbols = tuple(expected_symbols[item] for item in batch)
            if replay_binding is not None:
                rows = replay_binding.dataset.visible_rows(symbols, reading_before.lower)
                rows = tuple(row for row in rows if row.get("instrument_id") in batch)
            else:
                rows = self._intraday(
                    reading_before.lower.astimezone(SHANGHAI),
                    target_date=target_date, provider=provider, symbols=symbols, deadline=deadline,
                )
            if monotonic_time.monotonic() >= deadline:
                raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_EXCEEDED")
            expected_batch = set(batch)
            for row in rows:
                if replay_binding is None and not isinstance(row, MinuteQuote):
                    raise PaperMarketDataError("PAPER_VALUATION_SOURCE_ROW_INVALID")
                instrument, event_time, price, _volume, payload = self._row_fields(row)
                if instrument not in expected_batch:
                    raise PaperMarketDataError("PAPER_VALUATION_SOURCE_ROW_INVALID")
                if replay_binding is None:
                    if (row.symbol != expected_symbols[instrument] or row.source != "SINA"
                            or row.adjustment != "RAW_AKSHARE_SINA"):
                        raise PaperMarketDataError("PAPER_VALUATION_SOURCE_ROW_INVALID")
                    payload["adjustment"] = row.adjustment
                closing_mark = for_close and event_time.time().replace(tzinfo=None) == time(15, 0)
                if event_time.date().isoformat() != target_date or not (_in_session(event_time) or closing_mark):
                    continue
                prior = marks.get(instrument)
                if prior is None or event_time > prior[0]:
                    marks[instrument] = (event_time, {
                        "instrument_id": instrument,
                        "price": price,
                        "price_basis": "RAW",
                        "provider_id": provider_id,
                        "event_time": event_time.isoformat(),
                        "raw_row_digest": hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest(),
                    })
        if monotonic_time.monotonic() >= deadline:
            raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_EXCEEDED")
        final_clock = getattr(self._clock, "commit_reading", None)
        if not callable(final_clock):
            raise PaperMarketDataError("PAPER_TRUSTED_CLOCK_COMMIT_READ_UNAVAILABLE")
        try:
            reading_after = final_clock()
            ledger_after = self._runtime._ledger.snapshot()
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise PaperMarketDataError(
                code if isinstance(code, str) else "PAPER_VALUATION_LEDGER_UNAVAILABLE"
            ) from exc
        if monotonic_time.monotonic() >= deadline:
            raise PaperMarketDataError("PAPER_VALUATION_DEADLINE_EXCEEDED")
        if (
            self.provider is not provider
            or self.provider_id != provider_id
            or ledger_after.get("account_id") != ledger_before.get("account_id")
            or ledger_after.get("version") != ledger_before.get("version")
        ):
            raise PaperMarketDataError("PAPER_VALUATION_LEDGER_VERSION_CHANGED")
        if (
            reading_after.origin != reading_before.origin
            or reading_after.lower < reading_before.lower
            or reading_after.upper < reading_before.upper
            or reading_after.upper.astimezone(SHANGHAI).date().isoformat() != target_date
            or reading_after.lower.astimezone(SHANGHAI).date().isoformat() != target_date
            or not _valuation_window(reading_after, for_close=for_close)
            or not for_close and _session_segment(reading_after.lower) != _session_segment(reading_before.lower)
        ):
            raise PaperMarketDataError("PAPER_VALUATION_CLOCK_WINDOW_INVALID")
        mark_rows: list[dict[str, Any]] = []
        for instrument_id in instrument_ids:
            value = marks.get(instrument_id)
            if value is None:
                raise PaperMarketDataError("PAPER_VALUATION_MARK_MISSING")
            event_time, mark = value
            age = reading_after.upper - event_time
            try:
                mark_price = Decimal(mark["price"])
            except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise PaperMarketDataError("PAPER_VALUATION_PRICE_INVALID") from exc
            if (
                not mark_price.is_finite()
                or mark_price <= 0
                or mark_price > Decimal("10000000")
            ):
                raise PaperMarketDataError("PAPER_VALUATION_PRICE_INVALID")
            if event_time > reading_after.lower:
                raise PaperMarketDataError("PAPER_VALUATION_MARK_FROM_FUTURE")
            if age < timedelta(0) or age >= timedelta(seconds=300):
                raise PaperMarketDataError("PAPER_VALUATION_MARK_STALE")
            mark_rows.append(mark)
        body: dict[str, Any] = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": ledger_before.get("account_id"),
            "ledger_version": ledger_before.get("version"),
            "target_date": target_date,
            "provider_id": provider_id,
            "clock_origin": reading_after.origin,
            "observed_at": reading_after.upper.astimezone(SHANGHAI).isoformat(),
            "instrument_ids": list(instrument_ids),
            "marks": mark_rows,
        }
        if for_close:
            body["valuation_purpose"] = "CLOSING_NAV"
        body["digest"] = hashlib.sha256(_canonical(body).encode("utf-8")).hexdigest()
        return MappingProxyType(body)

    def closing_valuation_marks(self, instrument_ids: tuple[str, ...], target_date: str):
        """Read-only closing NAV input; grants no order/fill authority.

        The same bounded RAW producer verifies the unchanged account, clock,
        full symbol coverage and maximum five-minute age after market close.
        """
        return self.valuation_marks(instrument_ids, target_date, for_close=True)

    def credit_price_floor_record(
        self, binding: Any, *, instrument_id: str, target_date: str,
    ) -> Mapping[str, Any]:
        """Build a capacity-free credit price floor from this bound Paper feed.

        This records a Paper bar close and the first trusted-clock interval
        after the provider fetch. It does not attest an exchange trade, loan
        inventory, quote freshness beyond that observation, or executable
        quantity. In particular, minute-bar volume is hashed as source payload
        only and is never copied into a credit capacity field.
        """
        provider = self._require_provider()
        if type(provider) not in {EfinanceAshareProvider, AkshareAshareProvider}:
            raise PaperMarketDataError("PAPER_CREDIT_SOURCE_UNAVAILABLE")
        provider_id = getattr(provider, "provider_id", None)
        if not provider_id or self.provider_id != provider_id:
            raise PaperMarketDataError("PAPER_CREDIT_SOURCE_UNAVAILABLE")
        if type(instrument_id) is not str or type(target_date) is not str:
            raise PaperMarketDataError("PAPER_CREDIT_REQUEST_INVALID")
        try:
            requested_day = date.fromisoformat(target_date)
            if requested_day.isoformat() != target_date:
                raise ValueError
            expected_symbols = {
                _instrument_id(_plain_symbol(symbol)) for symbol in self.symbols
            }
            if instrument_id not in expected_symbols:
                raise ValueError
            try:
                binding.execution_policy.rule_for_instrument(instrument_id)
            except Exception as exc:
                raise PaperMarketDataError("PAPER_CREDIT_BINDING_INSTRUMENT_INVALID") from exc
        except (FreeMarketDataError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_CREDIT_REQUEST_INVALID") from exc

        def trusted_reading() -> ClockReading:
            # ClockReading.origin is descriptive, not an authentication token.
            # Require the exact product lease owner and its current freshness
            # report before accepting its bounded reading.
            from aq_next.paper_runtime_resources import WindowsNtpClock

            if type(self._clock) is not WindowsNtpClock:
                raise PaperMarketDataError("PAPER_CREDIT_TRUSTED_CLOCK_REQUIRED")
            try:
                status = self._clock.status()
            except Exception as exc:
                raise PaperMarketDataError("PAPER_CREDIT_TRUSTED_CLOCK_REQUIRED") from exc
            if (
                type(status) is not dict
                or status.get("trusted") is not True
                or status.get("provider") != WindowsNtpClock.PROVIDER_ID
            ):
                raise PaperMarketDataError("PAPER_CREDIT_TRUSTED_CLOCK_REQUIRED")
            reading = self._reading()
            if (
                reading.origin != WindowsNtpClock.PROVIDER_ID
                or reading.upper - reading.lower > timedelta(seconds=1)
            ):
                raise PaperMarketDataError("PAPER_CREDIT_TRUSTED_CLOCK_REQUIRED")
            return reading

        before = trusted_reading()
        if before.lower.astimezone(SHANGHAI).date() != requested_day:
            raise PaperMarketDataError("PAPER_CREDIT_TARGET_DATE_INVALID")
        rows = self._intraday(
            before.lower.astimezone(SHANGHAI), target_date=target_date,
            provider=provider,
        )
        after = trusted_reading()
        before_lower = before.lower.astimezone(SHANGHAI)
        before_upper = before.upper.astimezone(SHANGHAI)
        after_lower = after.lower.astimezone(SHANGHAI)
        after_upper = after.upper.astimezone(SHANGHAI)
        if self.provider is not provider or self.provider_id != provider_id:
            raise PaperMarketDataError("PAPER_CREDIT_SOURCE_CHANGED")
        if (
            after_lower < before_lower
            or after_upper < before_upper
            or after_upper.date() != requested_day
            or after_lower.date() != requested_day
        ):
            raise PaperMarketDataError("PAPER_CREDIT_CLOCK_WINDOW_INVALID")
        if not _in_session(after_lower):
            raise PaperMarketDataError("PAPER_CREDIT_SESSION_CLOSED")

        candidates: list[tuple[datetime, str, dict[str, Any]]] = []
        source_slots: set[tuple[str, datetime]] = set()
        expected_symbols = {
            _instrument_id(_plain_symbol(symbol)): _plain_symbol(symbol)
            for symbol in self.symbols
        }
        for row in rows:
            row_instrument, event_time, price, volume, payload = self._row_fields(row)
            if isinstance(row, MinuteQuote):
                payload["adjustment"] = row.adjustment
            if row_instrument not in expected_symbols:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            row_symbol = expected_symbols[row_instrument]
            if (
                type(volume) is not int
                or not 0 < volume <= 10**15
                or type(payload.get("volume")) is not int
                or payload.get("volume") != volume
                or payload.get("instrument_id") != row_instrument
            ):
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            raw_event_time = payload.get("event_time")
            if type(raw_event_time) is not str:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            try:
                parsed_event_time = datetime.fromisoformat(raw_event_time)
            except ValueError as exc:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID") from exc
            if parsed_event_time.tzinfo is not None:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            if isinstance(provider, AkshareAshareProvider):
                if (
                    not isinstance(row, MinuteQuote)
                    or payload.get("symbol") != row_symbol
                    or row.source != "SINA"
                    or row.adjustment != "RAW_AKSHARE_SINA"
                ):
                    raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
                payload_instrument_symbol = payload.get("symbol")
            else:
                payload_symbol = payload.get("symbol")
                if payload_symbol is not None and payload_symbol != row_symbol:
                    raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
                if not isinstance(row, Mapping):
                    raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
                adjustment = row.get("adjustment")
                if (
                    row.get("source") != "EASTMONEY"
                    or row.get("capacity_qualified") is not False
                    or (
                        adjustment is not None
                        and (
                            type(adjustment) is not str
                            or adjustment != "RAW_EFINANCE_FQT0"
                        )
                    )
                ):
                    raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
                payload["adjustment"] = "RAW_EFINANCE_FQT0"
                payload_instrument_symbol = payload_symbol or row_symbol
            try:
                normalized_row_instrument = _instrument_id(
                    _plain_symbol(payload_instrument_symbol)
                )
            except (FreeMarketDataError, TypeError, ValueError) as exc:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID") from exc
            if normalized_row_instrument != row_instrument:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            source_slot = (row_instrument, event_time)
            if source_slot in source_slots:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            source_slots.add(source_slot)
            try:
                ohlc = {
                    field: Decimal(str(payload[field]))
                    for field in ("open", "high", "low", "close")
                }
            except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID") from exc
            if (
                any(not value.is_finite() or value <= 0 or value > Decimal("10000000")
                    for value in ohlc.values())
                or ohlc["low"] > min(ohlc["open"], ohlc["close"])
                or ohlc["high"] < max(ohlc["open"], ohlc["close"])
                or ohlc["low"] > ohlc["high"]
            ):
                raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID")
            if (
                row_instrument == instrument_id
                and parsed_event_time.replace(tzinfo=SHANGHAI) == event_time
                and event_time.date() == requested_day
                and event_time <= after_lower
                and _in_session(event_time)
                and event_time.second == 0
                and event_time.microsecond == 0
                and after_upper - event_time <= timedelta(minutes=2)
            ):
                candidates.append((event_time, price, payload))
        if not candidates:
            raise PaperMarketDataError("PAPER_CREDIT_PRICE_FLOOR_NOT_READY")
        event_time, price, payload = max(candidates, key=lambda item: item[0])
        try:
            source_payload_sha256 = hashlib.sha256(
                _canonical(payload).encode("utf-8")
            ).hexdigest()
        except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
            raise PaperMarketDataError("PAPER_CREDIT_SOURCE_ROW_INVALID") from exc
        source_record_id = f"{instrument_id}:{event_time.isoformat()}"
        try:
            # Local import keeps the market adapter independent of the credit
            # contract until this explicitly requested projection is built.
            from aq_next.execution.credit_execution import make_credit_price_floor_evidence

            record = make_credit_price_floor_evidence(
                binding,
                source_provider=provider_id,
                source_record_id=source_record_id,
                source_payload_sha256=source_payload_sha256,
                instrument_id=instrument_id,
                target_date=target_date,
                occurred_at=event_time.isoformat(),
                available_at=after_upper.isoformat(),
                price=price,
                basis="PAPER_SIMULATED_BAR_CLOSE",
            ).record()
        except (AttributeError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_CREDIT_BINDING_INVALID") from exc
        return record

    def resolve_partial_order(
        self, ledger_snapshot: Mapping[str, Any], order_id: str
    ) -> Mapping[str, Any] | None:
        """Resolve one /6 order from its immutable accepted manifest and source facts."""
        if not isinstance(ledger_snapshot, Mapping) or type(order_id) is not str or not order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        replay_binding = self._configured_minute_replay_partial_binding
        if replay_binding is not None:
            replay_binding.assert_snapshot_account(self, ledger_snapshot)
        orders = ledger_snapshot.get("orders")
        if not isinstance(orders, Mapping):
            raise PaperMarketDataError("PAPER_PARTIAL_LEDGER_SNAPSHOT_INVALID")
        order = orders.get(order_id)
        if not isinstance(order, Mapping) or order.get("order_id") != order_id:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_BINDING_INVALID")
        terms = order.get("terms")
        if not isinstance(terms, Mapping) or terms.get("fill_policy_id") != PAPER_PARTIAL_FILL:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_POLICY_REQUIRED")
        if order.get("state") not in {
            "ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED",
        }:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_NOT_PENDING")
        try:
            policy_id = terms["policy_id"]
            bindings = ledger_snapshot["policy_bindings"]
            manifest_raw = bindings[policy_id]
            if type(manifest_raw) is not str:
                raise ValueError
            manifest = json.loads(manifest_raw)
            if type(manifest) is not dict or _canonical(manifest) != manifest_raw:
                raise ValueError
            digest = hashlib.sha256(_canonical(manifest).encode("utf-8")).hexdigest()
            if (
                type(order.get("execution_policy_digest")) is not str
                or order["execution_policy_digest"] != digest
            ):
                raise ValueError
            partial = partial_fill_capability(manifest)
            closeout = simulation_closeout_capability(manifest)
            minute_source = minute_bar_source_capability(manifest)
            accepted_at = _partial_quote_time(order["accepted_at"])
            freeze_at = _partial_quote_time(order["freeze_at"])
            settle_by = _partial_quote_time(terms["settle_by"])
            expected_settle_by = simulation_closeout_settle_by(
                manifest, freeze_at.isoformat(),
            )
            target_date = terms["target_date"]
            instrument_id = terms["instrument_id"]
            quantity = terms["quantity"]
        except (KeyError, TypeError, ValueError, LedgerError, ArithmeticError) as exc:
            raise PaperMarketDataError("PAPER_PARTIAL_POLICY_BINDING_INVALID") from exc
        if (
            partial is None
            or closeout is None
            or partial["policy_id"] != PAPER_PARTIAL_FILL
            or partial["capacity_policy_id"] != PAPER_MINUTE_PARTICIPATION
            or closeout["policy_id"] != PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE
            or closeout["capacity_policy_id"] != PAPER_MINUTE_PARTICIPATION
            or terms.get("simulation_closeout_policy_id") != closeout["policy_id"]
            or terms.get("reference_interval_seconds") != 60
            or terms.get("timing_policy_id") != INTRADAY_MARKET_EVENT_TIMING
            or type(target_date) is not str
            or type(instrument_id) is not str
            or type(quantity) is not int
            or quantity <= 0
            or accepted_at >= freeze_at
            or expected_settle_by is None
            or settle_by != expected_settle_by
            or (minute_source is not None and terms.get("timing_policy_id") != INTRADAY_MARKET_EVENT_TIMING)
        ):
            raise PaperMarketDataError("PAPER_PARTIAL_POLICY_BINDING_INVALID")
        try:
            if date.fromisoformat(target_date).isoformat() != target_date:
                raise ValueError
            instrument_identity = canonical_instrument_identity(instrument_id)
            if not instrument_identity:
                raise ValueError
        except (TypeError, ValueError, LedgerError) as exc:
            raise PaperMarketDataError("PAPER_PARTIAL_ORDER_BINDING_INVALID") from exc

        provider = self.provider
        replay_local_source = False
        if minute_source is not None:
            source_binding = _registered_minute_bar_source(provider)
        else:
            source_binding = _registered_partial_source(provider)
            if source_binding is None and replay_binding is not None:
                replay_binding.validate(self, ledger_snapshot=ledger_snapshot)
                source_binding = (
                    getattr(provider, "provider_id", None),
                    _CONFIGURED_MINUTE_REPLAY_PARTIAL_PROVIDER_CONTRACT_ID,
                )
                replay_local_source = True
        if source_binding is None:
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        provider_id, provider_contract_id = source_binding
        if minute_source is not None and provider_contract_id not in minute_source["provider_contract_ids"]:
            raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_NOT_READY")
        if minute_source is not None:
            try:
                continuous_minute_bar_opportunity(accepted_at, freeze_at, target_date)
            except LedgerError as exc:
                raise PaperMarketDataError("PAPER_PARTIAL_POLICY_BINDING_INVALID") from exc
        before = (
            replay_binding.validate(self, ledger_snapshot=ledger_snapshot)
            if replay_local_source else self._reading()
        )
        request_at = before.lower.astimezone(SHANGHAI)
        if request_at.date().isoformat() != target_date:
            raise PaperMarketDataError("PAPER_PARTIAL_HISTORICAL_SOURCE_NOT_READY")
        if before.lower > before.upper or before.upper.astimezone(SHANGHAI) >= settle_by:
            raise PaperMarketDataError("PAPER_PARTIAL_SETTLE_WINDOW_CLOSED")
        rows = self._intraday(
            request_at, target_date=target_date,
            symbols=self._symbols_for_instrument(instrument_id), provider=provider,
        )
        observed = self._reading()
        if replay_local_source:
            replay_binding.validate(
                self, ledger_snapshot=ledger_snapshot, reading=observed,
            )
        elif observed.lower < before.lower or observed.upper < before.upper:
            raise PaperMarketDataError("PAPER_PARTIAL_CLOCK_REGRESSION")
        if observed.lower > observed.upper or observed.upper.astimezone(SHANGHAI) >= settle_by:
            raise PaperMarketDataError("PAPER_PARTIAL_SETTLE_WINDOW_CLOSED")
        available_at = observed.upper.astimezone(SHANGHAI)

        candidates: list[tuple[datetime, dict[str, Any], str, int]] = []
        used_replay_bars = (
            _configured_replay_observed_bar_identities(
                ledger_snapshot,
                instrument_identity=instrument_identity,
                target_date=target_date,
            )
            if replay_local_source else set()
        )
        required = {
            "source_evidence_contract_id", "source_provider_contract_id",
            "source_provider", "instrument_id", "target_date", "bar_start", "bar_end",
            "bar_timestamp_basis", "reference_interval_seconds", "source_quote_time",
            "source_volume", "source_volume_unit", "close", "price_basis",
        }
        if minute_source is not None:
            required.update({"phase_contract_id", "source_rule_version"})
        for row in rows:
            if not isinstance(row, Mapping):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID")
            payload = dict(row)
            if replay_local_source:
                # These fields describe the local simulation row and its
                # schema only. The separate provider contract is not present
                # in the natural Paper registry and the input's UNKNOWN
                # rights/publication facts remain attached below.
                payload.update({
                    "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
                    "source_provider_contract_id": provider_contract_id,
                    "source_provider": provider_id,
                    "target_date": target_date,
                    "source_quote_time": payload.get("bar_end"),
                    # The replay adapter applies no adjustment to the values
                    # declared in the CSV; this does not verify the file's
                    # upstream adjustment basis or source rights.
                    "price_basis": "RAW",
                })
            if not required.issubset(payload):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
            if (
                payload["source_evidence_contract_id"] != PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID
                or payload["source_provider_contract_id"] != provider_contract_id
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
            if (
                payload["source_provider"] != provider_id
                or payload["target_date"] != target_date
                or type(payload["instrument_id"]) is not str
                or canonical_instrument_identity(payload["instrument_id"]) != instrument_identity
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID")
            if (
                payload["bar_timestamp_basis"] != "END"
                or type(payload["reference_interval_seconds"]) is not int
                or payload["reference_interval_seconds"] != 60
                or payload["source_volume_unit"] != "SHARE"
                or payload["price_basis"] != "RAW"
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
            volume = payload["source_volume"]
            if type(volume) is not int or volume < 0 or len(str(volume)) > 48:
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID")
            start = _partial_quote_time(payload["bar_start"])
            end = _partial_quote_time(payload["bar_end"])
            quote_at = _partial_quote_time(payload["source_quote_time"])
            if (
                start.date().isoformat() != target_date
                or end.date().isoformat() != target_date
                or start.second != 0 or start.microsecond != 0
                or end.second != 0 or end.microsecond != 0
                or end - start != timedelta(seconds=60)
                or quote_at != end
                or payload.get("event_time", payload["bar_end"]) != payload["bar_end"]
                or end > request_at
            ):
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID")
            if minute_source is not None:
                if (
                    payload["phase_contract_id"] != minute_source["phase_contract_id"]
                    or payload["source_rule_version"] != minute_source["rule_version"]
                ):
                    raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_NOT_READY")
                if start <= accepted_at or end >= freeze_at:
                    continue
                try:
                    validate_continuous_minute_bar(
                        target_date=target_date,
                        bar_start=start, bar_end=end, occurred_at=end,
                        source_quote_time=quote_at, available_at=available_at,
                        accepted_at=accepted_at, freeze_at=freeze_at,
                        phase_contract_id=payload["phase_contract_id"],
                        rule_version=payload["source_rule_version"],
                        volume_unit=payload["source_volume_unit"],
                        price_basis=payload["price_basis"],
                        timestamp_basis=payload["bar_timestamp_basis"],
                        interval_seconds=payload["reference_interval_seconds"],
                    )
                except LedgerError as exc:
                    raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID") from exc
            try:
                price = _safe_price(payload["close"])
                if Decimal(price) != Decimal(str(payload["close"])):
                    raise ValueError
                quote_hash = hashlib.sha256(
                    _canonical(payload).encode("utf-8")
                ).hexdigest()
            except (ArithmeticError, TypeError, ValueError) as exc:
                raise PaperMarketDataError("PAPER_PARTIAL_SOURCE_EVIDENCE_INVALID") from exc
            if minute_source is None and (
                start <= accepted_at or end >= freeze_at
                or not (
                    (time(9, 30) <= start.time().replace(tzinfo=None)
                     and end.time().replace(tzinfo=None) <= time(11, 30))
                    or (time(13, 0) <= start.time().replace(tzinfo=None)
                        and end.time().replace(tzinfo=None) <= time(14, 57))
                )
            ):
                continue
            if replay_local_source:
                replay_identity = _canonical([
                    instrument_identity,
                    target_date,
                    PARTIAL_BAR_PHASE,
                    60,
                    start.isoformat(),
                    end.isoformat(),
                ])
                if replay_identity in used_replay_bars:
                    continue
            capacity = _partial_capacity(volume, partial["participation_rate"])
            candidates.append((end, payload, price, capacity))
        if not candidates:
            return None
        event_at, payload, price, capacity = max(candidates, key=lambda item: item[0])
        event_identity = _canonical({
            "instrument_id": instrument_identity,
            "target_date": target_date,
            "phase": PARTIAL_BAR_PHASE,
            "reference_interval_seconds": 60,
            "bar_start": _partial_quote_time(payload["bar_start"]).isoformat(),
            "bar_end": event_at.isoformat(),
        })
        event_reference = "paper-quote-" + hashlib.sha256(
            event_identity.encode("utf-8")
        ).hexdigest()[:32]
        quote_hash = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
        return {
            "origin": (
                SourceOrigin.SYNTHETIC.value
                if replay_local_source else SourceOrigin.OBSERVED_FREE.value
            ),
            "execution_mode": "PAPER_SIMULATION",
            "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
            "instrument_id": instrument_id,
            "target_date": target_date,
            "policy_id": policy_id,
            "kind": "EVENT",
            "price_basis": "RAW",
            "price": price,
            "occurred_at": event_at.isoformat(),
            "available_at": available_at.isoformat(),
            "event_reference": event_reference,
            "fee_resolution": "DETERMINED",
            "liquidity_basis": "PAPER_SIMULATED_QUOTE",
            "simulation_quantity": capacity,
            "timing_policy_id": terms["timing_policy_id"],
            "execution_policy_digest": digest,
            "source_provider": provider_id,
            "source_quote_time": event_at.isoformat(),
            "source_quote_hash": quote_hash,
            "source_volume": payload["source_volume"],
            "source_volume_unit": "SHARE",
            "participation_rate": partial["participation_rate"],
            "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
            "simulation_closeout_policy_id": closeout["policy_id"],
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            "source_provider_contract_id": provider_contract_id,
            "bar_start": _partial_quote_time(payload["bar_start"]).isoformat(),
            "bar_end": event_at.isoformat(),
            "bar_timestamp_basis": "END",
            **({
                "replay_evidence_class": payload.get("replay_evidence_class"),
                "replay_source_id": payload.get("replay_source_id"),
                "replay_source_file_sha256": payload.get("replay_source_file_sha256"),
                "replay_row_sha256": payload.get("replay_row_sha256"),
                "rights_status": payload.get("rights_status", "UNKNOWN"),
                "publisher_available_at": payload.get("publisher_available_at"),
                "publisher_available_at_status": payload.get(
                    "publisher_available_at_status", "UNKNOWN",
                ),
                "queue_fill_evidence": False,
                "executable_capacity_evidence": False,
                "paper_data_eligible": False,
            } if replay_local_source else {}),
            **({
                "phase_contract_id": minute_source["phase_contract_id"],
                "source_rule_version": minute_source["rule_version"],
            } if minute_source is not None else {}),
        }

    def resolve_order(self, order: Mapping[str, Any]) -> Mapping[str, Any] | None:
        """Create an event from provider evidence inside the accepted window."""
        terms = order.get("terms") if isinstance(order, Mapping) else None
        if isinstance(terms, Mapping) and terms.get("timing_policy_id") == "NEXT_TRADING_DAY_DAILY_OPEN@1":
            if self._runtime is None:
                raise PaperMarketDataError("PAPER_DATA_RUNTIME_BINDING_REQUIRED")
            state = self._runtime._ledger.snapshot()
            order_id = order.get("order_id")
            if type(order_id) is not str or _canonical(state["orders"].get(order_id)) != _canonical(order):
                raise PaperMarketDataError("PAPER_DAILY_SOURCE_ORDER_BINDING_INVALID")
            return self.resolve_daily_order(state, order_id)
        if isinstance(terms, Mapping) and terms.get("fill_policy_id") is not None:
            raise PaperMarketDataError("PAPER_PARTIAL_SNAPSHOT_REQUIRED")
        now = self._now()
        try:
            terms = order["terms"]
            order_id = str(order["order_id"])
            accepted_at = _quote_time(order["accepted_at"])
            freeze_at = _quote_time(order["freeze_at"])
            policy_digest = str(order["execution_policy_digest"])
            target_date = str(terms["target_date"])
            instrument_id = str(terms["instrument_id"])
            quantity = int(terms["quantity"])
            policy_id = str(terms["policy_id"])
        except (KeyError, TypeError, ValueError) as exc:
            raise PaperMarketDataError("PAPER_ORDER_BINDING_INVALID") from exc
        rows = self._intraday(
            now, target_date=target_date,
            symbols=self._symbols_for_instrument(instrument_id),
        )
        observed = self._reading()
        now = observed.lower.astimezone(SHANGHAI)
        available_at = observed.upper.astimezone(SHANGHAI)
        closeout_policy_id = terms.get("simulation_closeout_policy_id")
        reference_contract = None
        if closeout_policy_id is not None:
            reference_contract = self.simulation_closeout_contract(closeout_policy_id)
            if (
                closeout_policy_id not in {
                    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
                    PAPER_SIMULATED_COMMIT_DEADLINE,
                }
                or not reference_contract
                or reference_contract.get("policy_id") != closeout_policy_id
                or terms.get("reference_interval_seconds") != 60
            ):
                raise PaperMarketDataError("PAPER_REFERENCE_CONTRACT_UNAVAILABLE")
        candidates: list[tuple[datetime, str, int, dict[str, Any]]] = []
        for row in rows:
            instrument, event_time, price, volume, payload = self._row_fields(row)
            if (
                instrument == instrument_id
                and event_time > accepted_at
                and event_time < freeze_at
                and event_time <= now
                and event_time.date().isoformat() == target_date
                and _in_session(event_time)
                and volume >= quantity
                and (reference_contract is None or (event_time.second == 0 and event_time.microsecond == 0))
            ):
                candidates.append((event_time, price, volume, payload))
        if not candidates:
            return None
        event_time, price, volume, payload = max(candidates, key=lambda item: item[0])
        quote_hash = hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()
        volume_budget_enabled = closeout_policy_id == PAPER_SIMULATED_COMMIT_DEADLINE
        # A minute bar is one simulated event slot. Its identity stays stable
        # across payload revisions and provider failover; old persisted refs
        # are normalized by the ledger using the same source time. The quote
        # hash remains an integrity fact, not the identity.
        event_identity = _canonical({
            "instrument_id": instrument_id,
            "target_date": target_date,
            "interval_seconds": 60,
            "event_time": event_time.isoformat(),
        })
        event_reference = "paper-quote-" + hashlib.sha256(
            event_identity.encode("utf-8")
        ).hexdigest()[:32]
        return {
            "origin": SourceOrigin.OBSERVED_FREE.value,
            "execution_mode": "PAPER_SIMULATION",
            "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
            "instrument_id": instrument_id,
            "target_date": target_date,
            "policy_id": policy_id,
            "kind": "EVENT",
            "price_basis": "RAW",
            "price": price,
            "occurred_at": event_time.isoformat(),
            "available_at": available_at.isoformat(),
            "event_reference": event_reference,
            "fee_resolution": "DETERMINED",
            "liquidity_basis": "PAPER_SIMULATED_QUOTE",
            # Version 2 permits only a declared historical bar-volume budget.
            # It remains a simulation assumption, not executable capacity.
            "simulation_quantity": volume if volume_budget_enabled else quantity,
            "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
            "execution_policy_digest": policy_digest,
            "source_provider": self.provider_id,
            "source_quote_time": event_time.isoformat(),
            "source_quote_hash": quote_hash,
            "source_volume": volume,
            **({
                "simulation_closeout_policy_id": closeout_policy_id,
                "reference_interval_seconds": 60,
                "timestamp_alignment": "MINUTE",
                **({
                    "simulation_capacity_policy_id": PAPER_SIMULATED_BAR_VOLUME_BUDGET,
                } if volume_budget_enabled else {}),
            } if reference_contract else {}),
        }


__all__ = [
    "HistoricalSnapshotLineage",
    "ObservedPaperMarketData",
    "PaperMarketDataError",
    "PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID",
    "admit_candidate",
    "observe_config6_generation",
    "pin_config6_generation",
    "registered_minute_bar_source_provider_contract_ids",
]


def _minute_source_finalize_reload() -> None:
    _minute_reload_state = _MINUTE_SOURCE_OWNER_STATE
    _minute_reload_state.lock.acquire()
    try:
        _minute_reload_state.observations.clear()
        _minute_reload_state.registry = _MINUTE_SOURCE_RELOAD_ORIGINAL_REGISTRY
        _REGISTERED_PARTIAL_SOURCE_PROVIDERS = _minute_reload_state.registry
        _pending_owner_class = _minute_reload_state.pending_classes.get(
            "ObservedPaperMarketData",
        )
        _original_owner_class = _minute_reload_state.class_identities.get(
            "ObservedPaperMarketData",
        )
        if _pending_owner_class is None or _original_owner_class is None:
            raise RuntimeError("PAPER_MINUTE_SOURCE_RELOAD_OWNER_CLASS_MISSING")
        _minute_source_refresh_preserved_owner_class(
            _original_owner_class, _pending_owner_class,
        )
        for _class_name, _original_class in _minute_reload_state.class_identities.items():
            globals()[_class_name] = _original_class
        _minute_reload_state.pending_classes.clear()
        _minute_reload_state.nonce = _minute_source_new_owner_nonce()
        _minute_reload_state.generation = (
            1 if _minute_reload_state.generation is None
            else _minute_reload_state.generation + 1
        )
        _minute_reload_state.process_id = os.getpid()
        _minute_reload_state.reload_count += 1
        _minute_reload_state.healthy = True
        _minute_reload_state.reloading = False
        _minute_reload_state.reload_failed = False
        _minute_reload_state.last_digest, _ = _minute_source_state_digest_locked()
        _minute_reload_state.initialized = True
    except BaseException:
        _minute_reload_state.healthy = False
        _minute_reload_state.nonce = None
        _minute_reload_state.last_digest = None
        _minute_reload_state.observations.clear()
        _minute_reload_state.reloading = True
        raise
    finally:
        _minute_reload_state.lock.release()


# D026: the daily market, listing and financial adapters are implemented, but
# the publisher's applicable data-use evidence is still unverified. SDK usage
# notes and the user's declared purpose cannot qualify these production uses.
# Keep the original immutable catalog empty until a reviewed source contract
# supplies that evidence. Controlled tests explicitly inject the existing
# sealed factories; settings, public URLs and DTOs cannot register anything.
_AUDITED_PIT_SOURCE_RIGHTS_CATALOG = MappingProxyType({})


if _MINUTE_SOURCE_RELOAD_ACTIVE:
    _minute_source_finalize_reload()
else:
    _MINUTE_SOURCE_OWNER_STATE.registry = _REGISTERED_PARTIAL_SOURCE_PROVIDERS
    _MINUTE_SOURCE_OWNER_STATE.initialized = True
    _MINUTE_SOURCE_OWNER_STATE.healthy = True
    _MINUTE_SOURCE_OWNER_STATE.reload_failed = False

_minute_source_finish_reload_abort_guard()
