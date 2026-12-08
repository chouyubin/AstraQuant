"""Daily consumers on the original market owner, source rights and SnapshotStore.

No registry entry, entitlement, acquisition or financial write is created here.
The original sealed source-use owner must admit DAILY_PAPER_FACTS separately
from MODEL_QUALIFICATION. Saved configuration and RAW fact hashes alone deny.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import date, datetime
import re
import time as monotonic_time

from aq_next.data.paper_daily_acquisition_receipt import validate_daily_snapshot_acquisition
from aq_next.data.paper_daily_decision_valuation import build_daily_decision_marks
from aq_next.data.paper_daily_order_facts import resolve_daily_order_facts
from aq_next.data.paper_daily_risk_observation import build_daily_risk_observation_marks
from aq_next.data.paper_daily_valuation import build_daily_close_marks
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
from aq_next.persistence.ledger import (
    ClockReading, SHANGHAI, canonical, canonical_instrument_identity, instant,
)


DAILY_SOURCE_USE_CONTRACT = "AQN-PAPER-DAILY-SOURCE-USE/1"
DAILY_FACTS_PURPOSE = "DAILY_PAPER_FACTS"


def wait_for_daily_snapshot_clock(
    owner, snapshot, *, assert_current, max_wait_seconds=5.0, on_ready=None,
):
    """Wait for a frozen receipt upper bound, without changing its timestamps.

    This only completes a clock interval. The original acquisition and source
    owners remain responsible for entitlement, accounting and publication.
    The caller supplies the same current-owner fence used for that acquisition.
    A successful-ready finalizer may replace the ready-path fence when it runs
    that full publication check and settles the original pending attempts.
    """
    from aq_next.data.snapshots import Snapshot

    if (type(snapshot) is not Snapshot or not callable(assert_current)
            or (on_ready is not None and not callable(on_ready))
            or type(max_wait_seconds) not in (int, float) or not 0 < max_wait_seconds <= 5):
        _reject("PAPER_DAILY_SOURCE_CLOCK_INVALID")
    threshold = max(snapshot.snapshot_at, snapshot.knowledge_cutoff)
    deadline = monotonic_time.monotonic() + max_wait_seconds
    previous = None
    while True:
        if on_ready is None:
            assert_current()
        reading = owner._reading()
        if (
            type(reading) is not ClockReading
            or type(reading.origin) is not str or not reading.origin.strip()
            or type(reading.lower) is not datetime or type(reading.upper) is not datetime
            or reading.lower.tzinfo is None or reading.upper.tzinfo is None
            or reading.lower.utcoffset() is None or reading.upper.utcoffset() is None
            or reading.lower > reading.upper
            or previous is not None and (
                reading.origin != previous.origin
                or reading.lower < previous.lower or reading.upper < previous.upper
            )
        ):
            _reject("PAPER_DAILY_SOURCE_CLOCK_INVALID")
        if threshold <= reading.lower:
            if on_ready is None:
                assert_current()
            else:
                on_ready()
            return snapshot
        if on_ready is not None:
            assert_current()
        if monotonic_time.monotonic() >= deadline:
            _reject("DAILY_DECISION_CLOCK_PENDING")
        previous = reading
        monotonic_time.sleep(min(0.05, max(0, deadline - monotonic_time.monotonic())))


def _reject(code):
    from aq_next.data.paper_market_data import PaperMarketDataError

    raise PaperMarketDataError(code)


def daily_source_static_binding(owner, spec):
    """Describe the exact selected lazy factory; this is not a rights grant."""
    return _daily_source_static_binding(owner, spec)


def _checked_committed_order_projection_view(owner, spec, view):
    """Use a just-verified selection only within its caller's local projection."""
    from aq_next import daily_scope_source as scope
    from aq_next.daily_scope_order import DailyScopeOrderContext

    entry = getattr(scope._SELECTIONS, "entry", None)
    if (
        type(view) is not scope._DailyScopeSourceView
        or view._issuer is not scope._ISSUER
        or type(entry) is not tuple or len(entry) != 2
        or entry[0] is not owner or entry[1] is not view
        or view.owner is not owner or view.spec is not spec
        or view.purpose != "COMMITTED_ORDER" or view.task is not None
        or view.account_context is not None or view.research_read_context is not None
        or type(view.order_context) is not DailyScopeOrderContext
        or scope._MANUAL_RIGHTS_RESOURCE_SCOPE.get() is not None
        or scope._MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.get() is not None
    ):
        scope._reject()
    # Keep the original owner/Lease and supplier fences. Only the redundant
    # immutable order replay is omitted in this one pure descriptor read.
    factory, qualification, lease = scope._owner_graph(owner, view.resources, view.application)
    if (
        not scope._same_root_data(view.application._spec, view.root_spec)
        or factory is not view._factory or factory.source_revision != view._factory_revision
        or qualification is not view._qualification
        or owner._qualification_source_rights_generation != view._owner_generation
        or lease.lifecycle_generation != view._lease_generation
    ):
        scope._reject()
    return view


def _daily_source_static_binding(owner, spec, *, _committed_order_view=None):
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
    from aq_next.paper_application import PaperApplicationSpec

    bound = getattr(owner._runtime, "_daily_research_spec", None)
    if (
        type(spec) is not PaperApplicationSpec
        or type(bound) is not PaperApplicationSpec
        or spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
        or len(owner._provider_factories) != 1
        or type(owner._provider_factories[0]) is not ConfiguredDailyPaperFactory
    ):
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    from aq_next.daily_scope_source import current_daily_scope_source_view, _same_root_data

    view = (
        current_daily_scope_source_view(owner)
        if _committed_order_view is None
        else _checked_committed_order_projection_view(owner, spec, _committed_order_view)
    )
    scoped_read = (view is not None and view.spec is spec
                   and view.purpose in {
                       "ACCOUNT_OBSERVATION", "COMMITTED_ORDER", "MANUAL_NEW_ORDER",
                       "RESEARCH_TASK",
                   })
    root = not scoped_read and (
        bound.policy is spec.policy
        and replace(
            spec, model_ready=bound.model_ready, real_data_ready=bound.real_data_ready,
            trusted_clock_ready=bound.trusted_clock_ready, paper_fill_ready=bound.paper_fill_ready,
        ) == bound
        and tuple(owner.symbols) == tuple(spec.symbols)
    )
    if not root:
        if (view is None or view.spec is not spec
                or not _same_root_data(view.root_spec, bound)):
            _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    factory = owner._provider_factories[0]
    if factory._profile_lease is not owner._runtime.profile_lease:
        _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
    from aq_next.data.personal_research_source import personal_source_policy

    # One full original factory check, including STRICT. Reuse only this
    # invocation's result; later calls and dispatch fences still revalidate.
    personal_policy = personal_source_policy(owner)
    binding = {
        "contract_id": DAILY_SOURCE_USE_CONTRACT,
        "configuration_digest": spec.account_configuration_digest,
        "provider_id": factory.provider_id,
        "source_revision": factory.source_revision,
        "factory_identity": id(factory),
        "adapter_type": factory.adapter_type.__module__ + "." + factory.adapter_type.__qualname__,
        "usage_purpose": "PERSONAL_NONCOMMERCIAL_RESEARCH",
        "decision_id": "D-016",
    }
    if personal_policy is not None:
        binding.update(
            usage_purpose=personal_policy["usage_scope"],
            decision_id=personal_policy["decision_id"],
            research_policy=personal_policy,
        )
    if not root:
        import hashlib

        # The original task selector proves this immutable data selection.
        # Only the separate audited factory can grant field/purpose rights.
        binding["daily_scope_binding_json"] = spec.schedule.daily_scope_binding_json
        binding["calendar_id"] = spec.calendar_id
        binding["calendar_days_digest"] = hashlib.sha256(
            canonical(list(spec.calendar_days)).encode("utf-8")
        ).hexdigest()
        if scoped_read and view.purpose == "ACCOUNT_OBSERVATION":
            context = view.account_context
            binding.update({
                "daily_read_purpose": "ACCOUNT_OBSERVATION",
                "daily_observation_day": context.observation_trading_day,
                "daily_reference_day": context.reference_trading_day,
                "daily_closing": context.closing,
                "daily_read_symbols_digest": hashlib.sha256(canonical(list(view.read_symbols)).encode("utf-8")).hexdigest(),
                "daily_book_version": context.ledger_version,
                "daily_book_state_digest": context.ledger_state_digest,
            })
        elif scoped_read and view.purpose == "COMMITTED_ORDER":
            binding.update({
                "daily_read_purpose": "COMMITTED_ORDER",
                "daily_order_id": view.order_context.order_id,
                "daily_book_version": view._order_book_version,
                "daily_book_state_digest": view._order_book_digest,
            })
        elif scoped_read and view.purpose == "RESEARCH_TASK":
            context = view.research_read_context
            if context is None:
                _reject("PAPER_DAILY_SOURCE_BINDING_INVALID")
            binding.update({
                "daily_read_purpose": "RESEARCH_TASK",
                "daily_task_key": context.task_key,
                "daily_scope_id": context.scope_id,
                "daily_read_symbols_digest": hashlib.sha256(
                    canonical(list(context.read_symbols)).encode("utf-8")
                ).hexdigest(),
                "daily_book_version": context.ledger_version,
                "daily_book_state_digest": context.ledger_state_digest,
                "daily_scheduler_head": list(context.scheduler_head),
                "daily_research_read_context": context.binding(),
            })
        elif scoped_read:
            context = view.account_context
            binding.update({
                "daily_read_purpose": "MANUAL_NEW_ORDER",
                "daily_scope_id": context.scope.scope_id,
                "daily_observation_day": context.observation_trading_day,
                "daily_reference_day": context.reference_trading_day,
                "daily_read_symbols_digest": hashlib.sha256(
                    canonical(list(view.read_symbols)).encode("utf-8")
                ).hexdigest(),
                "daily_book_version": context.ledger_version,
                "daily_book_state_digest": context.ledger_state_digest,
                "daily_scheduler_head": list(context.scheduler_head),
            })
    return binding


def _daily_source_scope_symbols(
    owner, spec, symbols, *, _validated_committed_order_view=None,
):
    """Validate a rights universe, independently of the eight-detail limit."""
    if _validated_committed_order_view is not None:
        from aq_next.daily_scope_source import _DailyScopeSourceView

        view = _validated_committed_order_view
        if (type(view) is not _DailyScopeSourceView
                or view.purpose != "COMMITTED_ORDER"):
            _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
        _daily_source_static_binding(owner, spec, _committed_order_view=view)
        selected = owner._qualification_scope_symbols(symbols)
        if not set(selected).issubset(view.read_symbols):
            _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
        return selected

    daily_source_static_binding(owner, spec)
    selected = owner._qualification_scope_symbols(symbols)
    from aq_next.daily_scope_source import daily_source_read_symbols

    if not set(selected).issubset(daily_source_read_symbols(owner, spec)):
        _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
    return selected


def _context(owner, *, reading=None):
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.runtime import ApplicationRuntime

    runtime = owner._runtime
    from aq_next.daily_scope_source import (
        current_daily_scope_source_view, daily_source_selected_spec,
    )

    view = current_daily_scope_source_view(owner)
    if view is not None and view.financial_only_execution_active:
        _reject("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")
    committed_view = view if view is not None and view.purpose == "COMMITTED_ORDER" else None
    spec = committed_view.spec if committed_view is not None else daily_source_selected_spec(owner)
    if type(runtime) is not ApplicationRuntime or spec is None:
        _reject("PAPER_DAILY_SOURCE_RUNTIME_NOT_BOUND")
    if committed_view is None:
        daily_source_static_binding(owner, spec)
    else:
        _daily_source_static_binding(owner, spec, _committed_order_view=committed_view)
    lease = runtime.profile_lease
    lease.assert_owner()
    store = runtime._snapshot_store
    if type(store) is not SnapshotStore or store._profile_lease is not lease:
        _reject("PAPER_DAILY_SOURCE_STORE_BINDING_INVALID")
    ledger = runtime._ledger
    if (ledger.profile_lease is not lease or ledger.policies.get(spec.policy.policy_id) is not spec.policy
            or owner._clock is not ledger.clock):
        _reject("PAPER_DAILY_SOURCE_LEDGER_BINDING_INVALID")
    days = ledger.calendars.get(spec.calendar_id)
    if tuple(days or ()) != tuple(spec.calendar_days):
        _reject("PAPER_DAILY_SOURCE_CALENDAR_BINDING_INVALID")
    settled_reading = _checked_daily_reading(owner, reading)
    state = ledger.snapshot()
    if committed_view is not None:
        import hashlib

        # This is the same Ledger projection hashed by the original order
        # selector. Do not pair a changed Book with the already-selected spec.
        if (type(state) is not dict or type(state.get("version")) is not int
                or state["version"] != committed_view._order_book_version
                or hashlib.sha256(canonical(state).encode("utf-8")).hexdigest()
                    != committed_view._order_book_digest):
            _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    return runtime, spec, state, tuple(days), settled_reading


def _checked_daily_reading(owner, reading):
    actual = owner._reading()
    if (
        type(actual) is not ClockReading
        or type(actual.lower) is not datetime or type(actual.upper) is not datetime
        or actual.lower.tzinfo is None or actual.lower.utcoffset() is None
        or actual.upper.tzinfo is None or actual.upper.utcoffset() is None
        or actual.lower > actual.upper
    ):
        _reject("PAPER_DAILY_SOURCE_CLOCK_INVALID")
    if reading is not None and (
        type(reading) is not ClockReading or reading.origin != actual.origin
        or type(reading.lower) is not datetime or type(reading.upper) is not datetime
        or reading.lower.tzinfo is None or reading.lower.utcoffset() is None
        or reading.upper.tzinfo is None or reading.upper.utcoffset() is None
        or reading.lower > reading.upper
        or reading.lower > actual.lower or reading.upper > actual.upper
    ):
        _reject("PAPER_DAILY_SOURCE_CLOCK_INVALID")
    return reading or actual


@contextmanager
def _manual_current_rights_validation_scope(owner, spec):
    """Reuse the original manual scopes for one local rights revalidation."""
    from aq_next.daily_scope_source import (
        _DailyScopeSourceView, _MANUAL_RIGHTS_RESOURCE_SCOPE, _SELECTIONS,
        _manual_resource_scope_matches, _manual_rights_resource_validation_scope,
    )

    selected = getattr(_SELECTIONS, "entry", None)
    outer_scope = _MANUAL_RIGHTS_RESOURCE_SCOPE.get()
    if type(selected) is not tuple or len(selected) != 2:
        if outer_scope is not None:
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        yield
        return
    selected_owner, view = selected
    if (type(view) is not _DailyScopeSourceView
            or view.purpose != "MANUAL_NEW_ORDER"):
        if outer_scope is not None:
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        yield
        return
    if (selected_owner is not owner or view.owner is not owner
            or view.spec is not spec):
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    if (outer_scope is not None
            and not _manual_resource_scope_matches(outer_scope, owner, view)):
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")

    from aq_next.data.paper_daily_acquisition import _factory_policy_validation_scope

    with _factory_policy_validation_scope(owner):
        if outer_scope is None:
            with _manual_rights_resource_validation_scope(owner):
                yield
        else:
            # The exact matching outer resource scope owns its entry/exit reads.
            yield


def _current_rights(owner, spec, instrument_ids, *, purpose=DAILY_FACTS_PURPOSE):
    with _manual_current_rights_validation_scope(owner, spec):
        return _current_rights_unscoped(
            owner, spec, instrument_ids, purpose=purpose,
        )


def _current_rights_unscoped(owner, spec, instrument_ids, *, purpose=DAILY_FACTS_PURPOSE):
    if (
        type(instrument_ids) is not tuple or not instrument_ids
        or any(type(item) is not str or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", item) is None
               for item in instrument_ids)
        or tuple(sorted(set(instrument_ids))) != instrument_ids
    ):
        _reject("PAPER_DAILY_SOURCE_SCOPE_INVALID")
    symbols = tuple(f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instrument_ids)
    # Use the original issuance table, issuer validation, revocation and
    # generation checks. A DTO, callback or SOURCE label cannot substitute.
    if purpose not in {DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"}:
        _daily_source_scope_symbols(owner, spec, symbols)
        _reject("PAPER_DAILY_SOURCE_PURPOSE_INVALID")
    from aq_next.daily_scope_source import (
        _DailyScopeSourceView, _SELECTIONS, current_daily_scope_source_view,
    )

    selected = getattr(_SELECTIONS, "entry", None)
    # COMMITTED_ORDER permits both market facts and model-qualification reads.
    # Reuse its just-asserted view for this local scope/binding projection;
    # _current_rights_from_read_view still calls the original owner revalidator
    # below, which rebuilds current state and invokes the owner-grant callback.
    committed_order_selected = (
        purpose in {DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION"}
        and type(selected) is tuple and len(selected) == 2
        and selected[0] is owner
        and type(selected[1]) is _DailyScopeSourceView
        and selected[1].purpose == "COMMITTED_ORDER"
    )
    if committed_order_selected:
        read_view = current_daily_scope_source_view(owner)
        if read_view is None or read_view.purpose != "COMMITTED_ORDER":
            _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
        _daily_source_scope_symbols(
            owner, spec, symbols,
            _validated_committed_order_view=read_view,
        )
    else:
        _daily_source_scope_symbols(owner, spec, symbols)
        read_view = current_daily_scope_source_view(owner)
    return _current_rights_from_read_view(
        owner, spec, symbols, purpose=purpose, read_view=read_view,
        validated_committed_order_view=(read_view if committed_order_selected else None),
    )


def _current_rights_from_read_view(
    owner, spec, symbols, *, purpose, read_view,
    validated_committed_order_view=None,
):
    from aq_next.data.paper_market_data import PaperMarketQualificationSourceRights

    if validated_committed_order_view is not None:
        if validated_committed_order_view is not read_view:
            _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
        from aq_next.daily_scope_source import _daily_read_source_rights_binding_from_view

        current_binding = _daily_read_source_rights_binding_from_view(
            owner, validated_committed_order_view, purpose=purpose,
        )
    elif read_view is not None:
        from aq_next.daily_scope_source import daily_read_source_rights_binding

        current_binding = daily_read_source_rights_binding(owner, purpose=purpose)
    else:
        current_binding = None
    read_purpose = read_view.purpose if read_view is not None else None
    for entry in reversed(tuple(owner._qualification_source_rights_issued.values())):
        if type(entry) is not tuple or len(entry) != 5:
            continue
        capability = entry[0]
        if (
            type(capability) is not PaperMarketQualificationSourceRights
            or capability._owner is not owner or capability._policy is not spec.policy
            or capability._runtime is not owner._runtime
            or capability.qualification not in {"SOURCE", "PERSONAL_RESEARCH"}
            or capability._daily_read_purpose != read_purpose
            or capability.provider_contract_id != DAILY_SOURCE_USE_CONTRACT
            or capability.purpose != purpose
            or not set(symbols).issubset(capability.symbols)
        ):
            continue
        if current_binding is not None and (
            capability._resources is not current_binding["resources"]
            or capability._application is not current_binding["application"]
            or capability._profile_lease is not current_binding["profile_lease"]
            or capability._policy is not current_binding["execution_policy"]
            or capability.configuration_digest != current_binding["configuration_digest"]
            or capability.resource_binding_digest != current_binding["resource_binding_digest"]
            or capability.qualified_scope_digest != current_binding["qualified_scope_digest"]
        ):
            continue
        # The newest matching scope governs even when its right is no longer current.
        # The original revalidator still checks the complete binding and owner grant.
        if id(capability) in owner._qualification_source_rights_revoked:
            break
        checked = owner.revalidate_qualification_source_rights(
            capability, resources=capability._resources,
            application=capability._application, profile_lease=capability._profile_lease,
            execution_policy=spec.policy,
            configuration_digest=capability.configuration_digest,
            resource_binding_digest=capability.resource_binding_digest,
            qualified_scope_digest=capability.qualified_scope_digest,
            symbols=capability.symbols, purpose=purpose,
        )
        if checked is capability:
            return capability
        break
    _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")


def _cold_snapshot(owner, spec, instrument_ids, cutoff, *, required_trading_day=None, require_listing=False, require_financial=False):
    _current_rights(owner, spec, instrument_ids)
    store = owner._runtime._snapshot_store
    listing = store.list_model_input_candidates(limit=64)
    if listing.get("status") == "NOT_READY":
        _reject(listing.get("reason_code") or "PAPER_DAILY_SNAPSHOT_NOT_READY")
    selected = None
    for candidate in listing["candidates"]:
        text = candidate.get("knowledge_cutoff")
        if candidate.get("cutoff_status") == "CUTOFF_UNVERIFIED" or text is None:
            continue
        candidate_cutoff = datetime.fromisoformat(text)
        if candidate_cutoff > cutoff or not set(instrument_ids).issubset(candidate["instrument_ids"]):
            continue
        snapshot = store.load_imported_snapshot(candidate["content_hash"], knowledge_cutoff=candidate_cutoff)
        try:
            validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=instrument_ids)
            if require_listing:
                from aq_next.data.paper_daily_acquisition_receipt import validate_daily_listing_snapshot_acquisition

                validate_daily_listing_snapshot_acquisition(owner, snapshot, instrument_ids=instrument_ids)
            if require_financial:
                from aq_next.data.paper_daily_acquisition_receipt import validate_daily_financial_snapshot_acquisition

                financial_scope = tuple(item for item in instrument_ids if not item.startswith("CN.BJ."))
                if financial_scope:
                    validate_daily_financial_snapshot_acquisition(owner, snapshot, instrument_ids=financial_scope)
        except Exception as exc:
            if getattr(exc, "code", None) in {"PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED", "PAPER_DAILY_LISTING_ACQUISITION_NOT_VERIFIED"}:
                continue
            raise
        if required_trading_day is not None:
            selected_day = date.fromisoformat(required_trading_day)
            try:
                for instrument_id in instrument_ids:
                    snapshot.raw_bar(instrument_id, selected_day)
            except LookupError:
                continue
        selected = snapshot
        break
    if selected is None and listing.get("truncated"):
        _reject("PAPER_DAILY_SNAPSHOT_DISCOVERY_TRUNCATED")
    _current_rights(owner, spec, instrument_ids)
    return selected


def _finish(owner, spec, state, instrument_ids, marks):
    _current_rights(owner, spec, instrument_ids)
    daily_source_static_binding(owner, spec)
    if canonical(owner._runtime._ledger.snapshot()) != canonical(state):
        _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    expected = _expected_provider(owner)
    if any(mark.get("provider_id") != expected for mark in marks.get("marks", ())):
        _reject("PAPER_DAILY_SOURCE_PRODUCER_MISMATCH")
    return marks


def _expected_provider(owner):
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID

    return {"EFINANCE": EFINANCE_PROVIDER_ID, "AKSHARE": AKSHARE_PROVIDER_ID}[
        owner._provider_factories[0].provider_id
    ]


def _bound_daily_valuation_policy(ledger, root_policy, policy):
    """Read a registered policy without changing the account's SOURCE scope.

    Preset approval and lineage remain with the original preset owners. This
    data reader accepts only their already-bound risk variants, retaining the
    original source/fee/capacity/timing contract; it issues no order authority.
    Canonically equal parser instances select the original registered object.
    """
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_account_config import _preset_policy_nonrisk_projection

    try:
        if (type(root_policy) is not PaperDefaultPolicy or type(policy) is not PaperDefaultPolicy
                or ledger.policies.get(root_policy.policy_id) is not root_policy):
            raise ValueError()
        registered = ledger.policies.get(policy.policy_id)
        if type(registered) is not PaperDefaultPolicy:
            raise ValueError()
        root_manifest = root_policy.manifest()
        manifest = policy.manifest()
        encoded = canonical(manifest)
        if canonical(registered.manifest()) != encoded:
            raise ValueError()
        if encoded != canonical(root_manifest):
            if (ledger.snapshot().get("policy_bindings", {}).get(policy.policy_id) != encoded
                    or _preset_policy_nonrisk_projection(root_manifest)
                    != _preset_policy_nonrisk_projection(manifest)):
                raise ValueError()
        return registered
    except Exception:
        _reject("PAPER_DAILY_DECISION_BINDING_INVALID")


def _daily_decision_inputs(runtime, spec, state, days, reading, target_date, binding):
    expected = {
        "knowledge_cutoff", "decision_at", "reading", "policy", "trading_days",
        "account_id", "ledger_version",
    }
    replay_contract = binding.get("replay_clock_contract_id")
    if replay_contract is not None and replay_contract != "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1":
        _reject("PAPER_DAILY_DECISION_BINDING_INVALID")
    if (
        set(binding) != expected and set(binding) != expected | {"replay_clock_contract_id"}
        or tuple(binding["trading_days"]) != days
        or binding["account_id"] != state["account_id"]
        or binding["ledger_version"] != state["version"]
    ):
        _reject("PAPER_DAILY_DECISION_BINDING_INVALID")
    policy = _bound_daily_valuation_policy(runtime._ledger, spec.policy, binding["policy"])
    cutoff = datetime.fromisoformat(binding["knowledge_cutoff"])
    if cutoff.tzinfo is None or cutoff > reading.lower:
        _reject("PAPER_DAILY_DECISION_BINDING_INVALID")
    from aq_next.execution.daily_open_policy import daily_order_window

    start, _opening = daily_order_window(
        trading_days=days, target_date=target_date,
        knowledge_cutoff=binding["knowledge_cutoff"], decision_at=binding["decision_at"],
    )
    return policy, cutoff, start.astimezone(SHANGHAI).date().isoformat(), replay_contract


@dataclass(frozen=True, slots=True)
class _CompletedDailyValuationBasis:
    execution_token: object
    snapshot: object
    acquisition: object
    rights: tuple
    held: tuple[str, ...]
    requested_subsets: tuple[tuple[str, ...], ...]
    evidence_rows: tuple[tuple[str, str], ...]
    envelope_json: str
    account_id: str
    target_date: str
    knowledge_cutoff: str
    decision_at: str
    market_input_day: str
    trading_days: tuple[str, ...]
    prepared_clock: ClockReading


@dataclass(frozen=True, slots=True)
class _CompletedDailyValuationUnavailable:
    code: str


def _held_valuation_instruments(state):
    instruments = set()
    for lot in state["lots"]:
        instrument = canonical_instrument_identity(lot["instrument_id"])
        quantity = lot["quantity"]
        if (re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", instrument) is None
                or type(quantity) is not int or quantity < 0):
            _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
        if quantity:
            instruments.add(instrument)
    return tuple(sorted(instruments))


def _completed_daily_valuation_scopes(state, targets):
    from aq_next.data.paper_daily_acquisition import _MAX_INSTRUMENTS

    held = _held_valuation_instruments(state)
    instruments = tuple(sorted(set(held).union(targets)))
    if len(instruments) > _MAX_INSTRUMENTS:
        _reject("PAPER_DAILY_RESULT_VALUATION_SCOPE_LIMIT")
    return held, instruments, tuple(tuple(sorted(set(held) | {target})) for target in targets)


def _prepare_completed_daily_valuation(owner, view, execution):
    """Pin data only from the original research batch, before financial scope.

    A missing basis is only a refusal for fresh orders that actually request
    marks. Durable reconciliations and HOLD need no valuation producer.
    """
    from aq_next.daily_scope_source import (
        _CompletedResultExecution, current_daily_scope_source_view,
    )
    from aq_next.data.paper_daily_decision_valuation import PaperDailyDecisionValuationError
    from aq_next.data.paper_market_data import PaperMarketDataError
    from aq_next.data.snapshots import SourceOrigin
    from aq_next.execution.daily_open_policy import daily_target_trading_day
    from aq_next.paper_runtime_resources import PaperRuntimeResourceError
    from aq_next.persistence.ledger import LedgerError
    from aq_next.runtime import ApplicationRuntimeError

    if (type(execution) is not _CompletedResultExecution
            or current_daily_scope_source_view(owner) is not view
            or view.purpose != "RESEARCH_TASK" or view._completed_result_execution is not None
            or execution.research_batch_input is not view._research_batch_input):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    result = execution.result
    targets = tuple(sorted({
        canonical_instrument_identity(intent.instrument_id)
        for intent in result.intents
        if intent.action in {"BUY", "ADD", "REDUCE", "EXIT"}
    }))
    if not targets:
        return None

    try:
        runtime, spec, state, days, reading = _context(owner)
        snapshot = execution.research_batch_input.snapshot
        if (spec is not view.spec or canonical(state) != execution.initial_book_json
                or result.ledger_version != state["version"]
                or result.task.decision_schema_version != 2
                or snapshot.source.origin is not SourceOrigin.OBSERVED_FREE
                or type(result.research_completed_at) is not str
                or getattr(runtime, "_daily_replay_market_time", None) is not None):
            _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
        held, instruments, subsets = _completed_daily_valuation_scopes(state, targets)
        # This is an exact bound acquisition, never a compatible replacement
        # obtained from list_model_input_candidates or a provider fallback.
        runtime._verify_issued_snapshot(snapshot)
        acquisition = validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=instruments)
        rights = tuple(
            _current_rights(owner, spec, instruments, purpose=purpose)
            for purpose in (DAILY_FACTS_PURPOSE, "MODEL_QUALIFICATION")
        )
        cutoff = snapshot.knowledge_cutoff.isoformat()
        decision = instant(result.research_completed_at).isoformat()
        target_date = daily_target_trading_day(
            trading_days=days, knowledge_cutoff=cutoff, decision_at=decision,
        )
        marks = build_daily_decision_marks(
            snapshot, account_id=state["account_id"], ledger_version=state["version"],
            instrument_ids=instruments, target_date=target_date, trading_days=days,
            knowledge_cutoff=cutoff, decision_at=decision, policy=spec.policy, reading=reading,
        )
        _finish(owner, spec, state, instruments, marks)
        return _CompletedDailyValuationBasis(
            execution_token=execution.daily_valuation_token, snapshot=snapshot, acquisition=acquisition,
            rights=rights, held=held,
            requested_subsets=subsets,
            evidence_rows=tuple((mark["instrument_id"], canonical(mark)) for mark in marks["marks"]),
            envelope_json=canonical({key: value for key, value in marks.items()
                                     if key not in {"ledger_version", "clock_origin", "clock_lower", "clock_upper",
                                                    "instrument_ids", "marks", "digest"}}),
            account_id=state["account_id"], target_date=target_date, knowledge_cutoff=cutoff,
            decision_at=decision, market_input_day=marks["market_input_day"], trading_days=days,
            prepared_clock=reading,
        )
    except (PaperMarketDataError, PaperDailyDecisionValuationError,
            PaperRuntimeResourceError, ApplicationRuntimeError, LedgerError) as exc:
        code = exc.code
        if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
            code = "PAPER_DAILY_RESULT_VALUATION_NOT_READY"
        return _CompletedDailyValuationUnavailable(code)


def _assert_prepared_acquisition_current(owner, runtime, basis):
    # Exact point identity only, not a registry/candidate search. A cold
    # Snapshot can never recreate this owner's process-local receipt.
    receipt = basis.acquisition
    lease = runtime.profile_lease
    if (receipt._owner is not owner or receipt._lease is not lease
            or receipt._store is not runtime._snapshot_store
            or receipt.lifecycle_generation != lease.lifecycle_generation
            or receipt.rights_generation != owner._qualification_source_rights_generation):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    with owner._daily_acquisition_lock:
        if owner._daily_acquisition_receipts.get(basis.snapshot.content_hash) is not receipt:
            _reject("PAPER_DAILY_SOURCE_ACQUISITION_NOT_VERIFIED")


def _revalidate_prepared_valuation_rights(owner, basis):
    from aq_next.daily_scope_source import _SOURCE_REVALIDATE
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    if ObservedPaperMarketData.revalidate_qualification_source_rights is not _SOURCE_REVALIDATE:
        _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")
    for right in basis.rights:
        # Revalidate only the exact previously proved handles with the
        # original owner. This cannot issue rights, bind a new source, use
        # display marks, or acquire missing data for a later sibling.
        if _SOURCE_REVALIDATE(
            owner, right, resources=right._resources, application=right._application,
            profile_lease=right._profile_lease, execution_policy=right._policy,
            configuration_digest=right.configuration_digest,
            resource_binding_digest=right.resource_binding_digest,
            qualified_scope_digest=right.qualified_scope_digest,
            symbols=right.symbols, purpose=right.purpose,
        ) is not right:
            _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")


def _completed_daily_valuation(owner, instrument_ids, target_date, binding):
    import hashlib
    import json

    from aq_next.daily_scope_source import (
        _CompletedResultExecution, current_daily_scope_source_view,
    )
    from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks
    from aq_next.persistence.ledger import LedgerError

    view = current_daily_scope_source_view(owner)
    if view is None or view.purpose != "RESEARCH_TASK" or not view.financial_only_execution_active:
        _reject("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")
    execution = view._completed_result_execution
    if type(execution) is not _CompletedResultExecution or not execution.active:
        _reject("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")
    basis = execution.daily_valuation_basis
    if type(basis) is _CompletedDailyValuationUnavailable:
        _reject(basis.code)
    if (type(basis) is not _CompletedDailyValuationBasis
            or basis.execution_token is not execution.daily_valuation_token
            or basis.snapshot is not execution.research_batch_input.snapshot
            or owner._runtime is not view.application._runtime):
        _reject("PAPER_DAILY_RESULT_VALUATION_NOT_READY")
    runtime, spec = owner._runtime, view.spec
    ledger = runtime._ledger
    if (ledger.profile_lease is not runtime.profile_lease or owner._clock is not ledger.clock
            or ledger.policies.get(spec.policy.policy_id) is not spec.policy
            or tuple(ledger.calendars.get(spec.calendar_id) or ()) != basis.trading_days
            or spec.calendar_days != basis.trading_days):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    if (type(instrument_ids) is not tuple or instrument_ids not in basis.requested_subsets
            or target_date != basis.target_date
            or binding.get("knowledge_cutoff") != basis.knowledge_cutoff
            or binding.get("decision_at") != basis.decision_at
            or binding.get("replay_clock_contract_id") is not None):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")

    reading = _checked_daily_reading(owner, binding.get("reading"))
    state = ledger.snapshot()
    if (state["account_id"] != basis.account_id or _held_valuation_instruments(state) != basis.held
            or reading.origin != basis.prepared_clock.origin
            or reading.lower < basis.prepared_clock.lower or reading.upper < basis.prepared_clock.upper):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    policy, _cutoff, input_day, _replay = _daily_decision_inputs(
        runtime, spec, state, basis.trading_days, reading, target_date, binding,
    )
    if input_day != basis.market_input_day:
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    _assert_prepared_acquisition_current(owner, runtime, basis)
    _revalidate_prepared_valuation_rights(owner, basis)
    # Project only the already-validated source rows for this sibling. The
    # current Ledger version and clock get a new D013 envelope, not new
    # source selection or row qualification. Risk, cash and order sizing
    # still belong to the original Coordinator.
    envelope = json.loads(basis.envelope_json)
    if (envelope["content_hash"] != basis.snapshot.content_hash
            or envelope["snapshot_id"] != basis.snapshot.snapshot_id
            or envelope["revision_id"] != basis.snapshot.revision_id
            or envelope["provider_id"] != _expected_provider(owner)):
        _reject("PAPER_DAILY_RESULT_VALUATION_BINDING_INVALID")
    rows = dict(basis.evidence_rows)
    marks = {
        **envelope,
        "ledger_version": state["version"],
        "clock_origin": reading.origin,
        "clock_lower": reading.lower.isoformat(),
        "clock_upper": reading.upper.isoformat(),
        "instrument_ids": list(instrument_ids),
        "marks": [json.loads(rows[instrument]) for instrument in instrument_ids],
    }
    marks["digest"] = hashlib.sha256(canonical(marks).encode("utf-8")).hexdigest()
    try:
        validate_daily_decision_marks(
            marks, account_id=basis.account_id, ledger_version=state["version"],
            instrument_ids=instrument_ids, target_date=target_date, trading_days=basis.trading_days,
            knowledge_cutoff=basis.knowledge_cutoff, decision_at=basis.decision_at,
            policy=policy, reading=reading,
        )
    except LedgerError as exc:
        _reject(exc.code)
    _assert_prepared_acquisition_current(owner, runtime, basis)
    if canonical(ledger.snapshot()) != canonical(state):
        _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    return marks


def daily_decision_valuation(owner, instrument_ids, target_date, **binding):
    from aq_next.data.paper_market_data import PaperMarketDataError

    try:
        runtime, spec, state, days, reading = _context(owner, reading=binding.get("reading"))
    except PaperMarketDataError as exc:
        if exc.code != "PAPER_DAILY_SCOPE_FINANCIAL_ONLY":
            raise
        # Only this original decision consumer can project a prepared
        # same-result basis. _context and all store/discovery paths still deny.
        return _completed_daily_valuation(owner, instrument_ids, target_date, binding)
    policy, cutoff, input_day, replay_contract = _daily_decision_inputs(
        runtime, spec, state, days, reading, target_date, binding,
    )
    snapshot = _cold_snapshot(owner, spec, instrument_ids, cutoff, required_trading_day=input_day)
    if snapshot is None:
        _reject("PAPER_DAILY_SNAPSHOT_NOT_READY")
    marks = build_daily_decision_marks(
        snapshot, account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=instrument_ids, target_date=target_date, trading_days=days,
        knowledge_cutoff=binding["knowledge_cutoff"], decision_at=binding["decision_at"],
        policy=policy, reading=reading,
        replay_clock_contract_id=replay_contract,
    )
    return _finish(owner, spec, state, instrument_ids, marks)


def daily_closing_valuation(owner, instrument_ids, trading_day):
    runtime, spec, state, _days, reading = _context(owner)
    snapshot = _cold_snapshot(owner, spec, instrument_ids, reading.lower, required_trading_day=trading_day)
    if snapshot is None:
        _reject("PAPER_DAILY_SNAPSHOT_NOT_READY")
    marks = build_daily_close_marks(
        snapshot, account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=instrument_ids, trading_day=trading_day, reading=reading,
    )
    return _finish(owner, spec, state, instrument_ids, marks)


def daily_risk_valuation(owner, instrument_ids, trading_day, *, reading=None):
    runtime, spec, state, days, reading = _context(owner, reading=reading)
    if trading_day != reading.lower.astimezone(SHANGHAI).date().isoformat():
        _reject("PAPER_DAILY_RISK_DAY_INVALID")
    reference_day = daily_source_reference_day(owner, reading=reading)
    snapshot = _cold_snapshot(owner, spec, instrument_ids, reading.lower, required_trading_day=reference_day)
    if snapshot is None:
        _reject("PAPER_DAILY_SNAPSHOT_NOT_READY")
    marks = build_daily_risk_observation_marks(
        snapshot, account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=instrument_ids, calendar_id=spec.calendar_id,
        trading_days=days, policy=spec.policy, reading=reading,
    )
    return _finish(owner, spec, state, instrument_ids, marks)


def daily_source_reference_day(owner, *, reading=None):
    from aq_next.data.paper_daily_risk_observation import _select_reference, _validate_calendar

    _runtime, _spec, _state, days, selected_reading = _context(owner, reading=reading)
    reference_day, _valid_until = _select_reference(_validate_calendar(days), selected_reading)
    return reference_day


def daily_order_event(owner, ledger_snapshot, order_id):
    # The pure resolver first validates the immutable accepted order and its
    # clock boundary. Before a complete target bar can exist, no rights/store
    # lookup or data request is needed to retain the original commitment.
    reading = owner._reading()
    raw_terms = None
    if type(ledger_snapshot) is dict and type(order_id) is str:
        orders = ledger_snapshot.get("orders")
        order = orders.get(order_id) if type(orders) is dict else None
        raw_terms = order.get("terms") if type(order) is dict else None
    market_cursor = None
    if type(raw_terms) is dict and is_daily_replay_dual_time(
        raw_terms.get("replay_clock_contract_id")
    ):
        binding = getattr(owner._runtime, "_daily_replay_market_time", None)
        market_cursor = binding.get("confirmation_at") if type(binding) is dict else None
        if market_cursor is None:
            _reject("DAILY_REPLAY_MARKET_CURSOR_REQUIRED")
    missing = resolve_daily_order_facts(
        ledger_snapshot=ledger_snapshot, order_id=order_id,
        source_snapshot=None, reading=reading, market_cursor=market_cursor,
    )
    if missing is None:
        return None
    terms = ledger_snapshot["orders"][order_id]["terms"]
    completion = datetime.combine(datetime.fromisoformat(terms["target_date"]).date(), DAILY_COMPLETION_TIME, SHANGHAI)
    confirmation_time = instant(market_cursor) if market_cursor is not None else reading.lower
    if confirmation_time < completion:
        return missing
    from aq_next.daily_scope_source import (
        current_daily_scope_source_view, daily_scope_order_source_view,
        require_daily_order_source_rights,
    )

    view = current_daily_scope_source_view(owner)
    if view is not None:
        if view.purpose != "COMMITTED_ORDER" or view.order_context.order_id != order_id:
            _reject("PAPER_DAILY_SOURCE_ORDER_BINDING_INVALID")
        require_daily_order_source_rights(owner)
        return _daily_order_event_in_scope(
            owner, ledger_snapshot, order_id, reading, market_cursor=market_cursor,
        )
    selector = getattr(owner._runtime, "_daily_scope_task_validator", None)
    application = getattr(selector, "__self__", None)
    resources = getattr(application, "_runtime_qualification_resources", None)
    with daily_scope_order_source_view(
        owner=owner, resources=resources, application=application, order_id=order_id,
    ):
        require_daily_order_source_rights(owner)
        return _daily_order_event_in_scope(
            owner, ledger_snapshot, order_id, reading, market_cursor=market_cursor,
        )


def _daily_order_event_in_scope(owner, ledger_snapshot, order_id, reading, *, market_cursor=None):
    terms = ledger_snapshot["orders"][order_id]["terms"]
    runtime, spec, state, _days, reading = _context(owner, reading=reading)
    if canonical(state) != canonical(ledger_snapshot):
        _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    instruments = (terms["instrument_id"],)
    from aq_next.daily_scope_source import require_daily_order_source_rights

    require_daily_order_source_rights(owner, purpose="MODEL_QUALIFICATION")
    snapshot = _cold_snapshot(
        owner, spec, instruments, reading.lower, required_trading_day=terms["target_date"],
    )
    if snapshot is None:
        from types import SimpleNamespace
        import hashlib
        from aq_next.data.paper_daily_acquisition import acquire_daily_snapshot_from_runtime

        # This is source work for an already-accepted commitment, independent
        # of a paused research plan. Keep the actual receipt clock even when
        # the missing target day is older than the ordinary 180-day window.
        symbol = terms["instrument_id"]
        selected_symbols = (symbol.split(".")[2] + "." + symbol.split(".")[1],)
        task_key = "DAILY-ORDER-SOURCE:" + hashlib.sha256(canonical({
            "account_id": state["account_id"], "order_id": order_id,
            "target_date": terms["target_date"],
        }).encode("utf-8")).hexdigest()
        snapshot = acquire_daily_snapshot_from_runtime(
            owner, SimpleNamespace(task_key=task_key), symbols=selected_symbols,
            daily_range=(terms["target_date"], terms["target_date"]),
        )
        _runtime, _spec, current, _days, reading = _context(owner)
        if canonical(current) != canonical(state):
            _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    event = resolve_daily_order_facts(
        ledger_snapshot=state, order_id=order_id, source_snapshot=snapshot,
        reading=reading, market_cursor=market_cursor,
    )
    if event is not None and event.get("kind") == "EVENT":
        from aq_next.data.paper_daily_market_data import _SUPPORTED_DAILY_FACT_SOURCES

        producer = _SUPPORTED_DAILY_FACT_SOURCES.get(event["source_provider_contract_id"])
        if producer is None or producer[0] != _expected_provider(owner):
            _reject("PAPER_DAILY_SOURCE_PRODUCER_MISMATCH")
    _current_rights(owner, spec, instruments)
    daily_source_static_binding(owner, spec)
    if canonical(runtime._ledger.snapshot()) != canonical(state):
        _reject("PAPER_DAILY_SOURCE_LEDGER_CHANGED")
    return event


def _price_reference_binding(owner, spec):
    import hashlib

    binding = daily_source_static_binding(owner, spec)
    return {
        "provider_type": binding["adapter_type"],
        "provider_binding_digest": hashlib.sha256(canonical(binding).encode("utf-8")).hexdigest(),
        "owner_generation": owner._manual_quote_generation,
        "source_rights_generation": owner._qualification_source_rights_generation,
    }


def daily_price_reference(owner, instrument_id, target_date, **decision_binding):
    """Bind one D013 quote to the original cold source and current owners."""
    from aq_next.data.paper_daily_price_reference import build_daily_price_reference

    runtime, spec, state, days, reading = _context(owner, reading=decision_binding.get("reading"))
    if set(decision_binding) - {"reading", "knowledge_cutoff", "decision_at", "policy"}:
        _reject("PAPER_DAILY_DECISION_BINDING_INVALID")
    policy = _bound_daily_valuation_policy(
        runtime._ledger, spec.policy, decision_binding.get("policy", spec.policy),
    )
    instruments = (instrument_id,)
    metadata = _price_reference_binding(owner, spec)
    cutoff = decision_binding.get("knowledge_cutoff", reading.lower.isoformat())
    decision = decision_binding.get("decision_at", reading.lower.isoformat())
    valuation = daily_decision_valuation(
        owner, instruments, target_date, knowledge_cutoff=cutoff, decision_at=decision,
        reading=reading, policy=policy, trading_days=days,
        account_id=state["account_id"], ledger_version=state["version"],
    )
    reference = build_daily_price_reference(
        valuation, instrument_id=instrument_id, policy=policy,
        trading_days=days, reading=reading, **metadata,
    )
    if metadata != _price_reference_binding(owner, spec):
        _reject("PAPER_QUOTE_SOURCE_INVALIDATED")
    _finish(owner, spec, state, instruments, valuation)
    return reference


def revalidate_daily_price_reference(owner, reference):
    """Prove the exact original body again; never discover a replacement row."""
    from aq_next.data.paper_daily_price_reference import (
        build_daily_price_reference, validate_daily_price_reference,
    )

    runtime, spec, state, days, reading = _context(owner)
    checked = validate_daily_price_reference(
        reference, account_id=state["account_id"], ledger_version=state["version"],
        policy=spec.policy, trading_days=days, reading=reading,
    )
    metadata = _price_reference_binding(owner, spec)
    if any(reference[key] != value for key, value in metadata.items()):
        _reject("PAPER_QUOTE_SOURCE_INVALIDATED")
    valuation = checked["valuation"]
    instruments = tuple(valuation["instrument_ids"])
    _current_rights(owner, spec, instruments)
    # A newer imported snapshot must not change the already-reviewed quote.
    snapshot = runtime._snapshot_store.load_imported_snapshot(
        valuation["content_hash"],
        knowledge_cutoff=datetime.fromisoformat(valuation["knowledge_cutoff"]),
    )
    validate_daily_snapshot_acquisition(owner, snapshot, instrument_ids=instruments)
    original_reading = ClockReading(
        datetime.fromisoformat(valuation["clock_lower"]),
        datetime.fromisoformat(valuation["clock_upper"]), valuation["clock_origin"],
    )
    rebuilt = build_daily_decision_marks(
        snapshot, account_id=state["account_id"], ledger_version=state["version"],
        instrument_ids=instruments, target_date=valuation["target_date"],
        trading_days=days, knowledge_cutoff=valuation["knowledge_cutoff"],
        decision_at=valuation["decision_at"], policy=spec.policy, reading=original_reading,
        replay_clock_contract_id=valuation.get("replay_clock_contract_id"),
    )
    rebuilt_reference = build_daily_price_reference(
        rebuilt, instrument_id=reference["instrument_id"], policy=spec.policy,
        trading_days=days, reading=original_reading, **metadata,
    )
    if canonical(rebuilt_reference) != canonical(reference):
        _reject("PAPER_QUOTE_SOURCE_INVALIDATED")
    _finish(owner, spec, state, instruments, rebuilt)
    if metadata != _price_reference_binding(owner, spec):
        _reject("PAPER_QUOTE_SOURCE_INVALIDATED")
    return True
