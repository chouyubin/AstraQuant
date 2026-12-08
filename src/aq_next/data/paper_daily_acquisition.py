"""One-shot daily MARKET acquisition on the original daily source owner.

No issuance happens here: this module never creates a SOURCE grant, a DATA
budget grant, a READY status, a cache, a ledger row or a registry entry.  The
caller supplies the original trusted Resources callables, but this module still
revalidates the frozen host context, the exact configured daily factory
revision, the owner scope and the sealed SOURCE rights itself -- before any
SDK construction, at every actual send, after every response and before the
original SnapshotStore import.  A host callback is therefore never a substitute
for the source right.

The original RAW + research-adjusted daily pipeline runs (``_daily``), so
minute probe/intraday paths are untouched. Optional research acquisition also
uses the original bounded financial producer, with its independent source
preflight and the same DATA attempt settlement. Unsupported or absent
fundamentals retain ``FINANCIALS_MISSING``; no CNinfo news is fetched here. The
product is the original immutable Snapshot; no parallel status, counter,
capability, directory or readiness surface is added.

D016 personal/non-commercial research and D011/D012/D013 daily timing are
unchanged.  Each actual SDK request is judged by its own ``price_basis``: RAW
daily facts require DAILY_PAPER_FACTS, while research-adjusted rows require
the separate MODEL_QUALIFICATION static source right -- which never means a
model instance, a model call or a model budget permission.
"""
from __future__ import annotations

from contextlib import nullcontext
from dataclasses import replace
import hashlib
import re
from typing import Any, Callable, Mapping

from aq_next.data.analysis_snapshot_acquisition import (
    MAX_REQUEST_BYTES,
    AnalysisSnapshotAcquisitionError,
    AnalysisSnapshotAttemptGuard,
    public_error_code,
    _public,
)
from aq_next.data.paper_daily_market_data import _SUPPORTED_DAILY_FACT_SOURCES
from aq_next.data.paper_daily_source_consumer import (
    DAILY_FACTS_PURPOSE,
    DAILY_SOURCE_USE_CONTRACT,
    _context,
    _current_rights,
    daily_source_static_binding,
)
from aq_next.data.snapshots import Snapshot

_MODEL_SOURCE_PURPOSE = "MODEL_QUALIFICATION"
_MAX_INSTRUMENTS = 8
# The shared per-owner analysis lock is also taken by ordinary analysis and
# minute observations, so a momentary overlap is normal rather than a failed
# round. Five seconds rides out that bounded overlap (the same owner's own
# clock wait is capped at five seconds) and stays far inside the caller's
# sixty-second personal-research preparation deadline, so a genuinely stuck
# holder still fails this by itself instead of the round hanging.
_ANALYSIS_LOCK_WAIT_SECONDS = 5.0
_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_ATTEMPT_ID = re.compile(r"[A-Za-z0-9_.:-]{1,160}")


def _factory_policy_validation_scope(owner):
    """Reuse one saved policy read during a synchronous owner check only."""
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    if type(owner) is not ObservedPaperMarketData:
        return nullcontext()
    factories = owner._provider_factories
    if (type(factories) is not tuple or len(factories) != 1
            or type(factories[0]) is not ConfiguredDailyPaperFactory):
        return nullcontext()
    return factories[0]._local_validation_scope()


class _DailySourceAttemptGuard(AnalysisSnapshotAttemptGuard):
    """The original attempt guard carrying explicit daily attempt identity.

    Only the two attempt-identity keys are renamed so a daily admission can
    never be mistaken for an analysis refresh request.  Reservation, DATA
    accounting, concurrency, host/Lease/Clock checks and failure settlement
    remain the original implementation; no shadow counter or permission is
    defined here.
    """

    def _request(self, raw: Mapping[str, Any]) -> dict[str, Any]:
        request = super()._request(raw)
        request_id = request.pop("analysis_request_id")
        instrument_ids = request.pop("analysis_instrument_ids")
        request["daily_source_request_id"] = request_id
        request["daily_instrument_ids"] = instrument_ids
        encoded, request = _public(request)
        if len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES:
            raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_ATTEMPT_SCOPE_INVALID")
        return request


def _acquire_daily_snapshot(
    owner: Any,
    task: Any,
    *,
    instrument_ids: tuple[str, ...],
    preflight_data_usage: Callable[[Mapping[str, Any]], Mapping[str, Any]],
    data_usage_capability_factory: Callable[..., Any],
    verify_source_clock: Callable[[Any], None],
    assert_current: Callable[[], None] | None = None,
    assert_current_checks_market_rights: bool = False,
    assert_wait_current: Callable[[], None] | None = None,
    daily_range: tuple[str, str] | None = None,
    include_financials: bool = False,
    include_listing_facts: bool = False,
    research_only: bool = False,
    research_rights=None,
) -> tuple[Snapshot, _DailySourceAttemptGuard]:
    """Fetch one bounded daily snapshot through the original owners.

    The returned value is the original ``Snapshot`` imported by
    ``Runtime.import_snapshot``.  Failures raise the original public error
    codes and settle every already-dispatched DATA attempt through
    ``fail_pending``/``finish``; a failed acquisition never becomes a success
    and never leaves an in-flight DATA reservation behind.
    """
    from aq_next.data.akshare_free_market_data import AKSHARE_PROVIDER_ID
    from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError

    def reject(code: str) -> None:
        raise PaperMarketDataError(code)

    if type(owner) is not ObservedPaperMarketData:
        reject("PAPER_DAILY_ACQUISITION_OWNER_INVALID")
    if (
        type(include_financials) is not bool or type(include_listing_facts) is not bool
        or any(not callable(item) for item in (
            preflight_data_usage, data_usage_capability_factory, verify_source_clock,
        ))
        or type(assert_current_checks_market_rights) is not bool
        or (assert_current is not None and not callable(assert_current))
        or (assert_wait_current is not None and not callable(assert_wait_current))
    ):
        reject("PAPER_DAILY_ACQUISITION_HOST_INVALID")
    task_key = getattr(task, "task_key", None)
    if type(task_key) is not str or not task_key:
        reject("PAPER_DAILY_ACQUISITION_TASK_INVALID")

    # Frozen original host: exact ApplicationRuntime, /7 spec, ProfileLease,
    # SnapshotStore, Ledger/policy/calendar and clock, with no network access.
    runtime, spec, _state, _days, _reading = _context(owner)

    # Explicit bounded owner subset: canonical, sorted, unique, at most eight.
    if (
        type(instrument_ids) is not tuple
        or not 1 <= len(instrument_ids) <= _MAX_INSTRUMENTS
        or any(
            type(item) is not str or _INSTRUMENT_ID.fullmatch(item) is None
            for item in instrument_ids
        )
        or tuple(sorted(set(instrument_ids))) != instrument_ids
    ):
        reject("PAPER_DAILY_SOURCE_SCOPE_INVALID")
    symbols = tuple(f"{item.split('.')[2]}.{item.split('.')[1]}" for item in instrument_ids)
    owner._validate_scoped_symbols(symbols)

    # Both original sealed source-use rights are required before any SDK
    # construction, DATA reservation or wire attempt: the daily RAW fact right
    # and the research-adjusted static source right are separate purposes.
    read_rights = _current_rights if research_rights is None else research_rights
    with _factory_policy_validation_scope(owner):
        read_rights(owner, spec, instrument_ids, purpose=DAILY_FACTS_PURPOSE)
        read_rights(owner, spec, instrument_ids, purpose=_MODEL_SOURCE_PURPOSE)
        listing_preflight = None
        if include_listing_facts:
            from aq_next.data.paper_daily_listing import build_daily_listing_preflight
            from aq_next.data.paper_daily_listing_source import _current_listing_rights

            _current_listing_rights(owner, spec, instrument_ids)
            listing_preflight = build_daily_listing_preflight(owner)
        binding = daily_source_static_binding(owner, spec)
    configured_provider_id = binding["provider_id"]
    factory_identity = binding["factory_identity"]
    # The saved configuration id (EFINANCE/AKSHARE) is not the adapter's wire
    # identity; both are pinned separately so no other vendor can be adopted.
    wire_provider_id = {
        "EFINANCE": EFINANCE_PROVIDER_ID, "AKSHARE": AKSHARE_PROVIDER_ID,
    }.get(configured_provider_id)
    if wire_provider_id is None:
        reject("PAPER_DAILY_ACQUISITION_PROVIDER_MISMATCH")

    request_id = (
        task_key if _ATTEMPT_ID.fullmatch(task_key) is not None
        else "daily-source:" + hashlib.sha256(task_key.encode("utf-8")).hexdigest()[:40]
    )

    def frozen_context() -> None:
        current_runtime, current_spec, _state, _days, _reading = _context(owner)
        if (current_runtime is not runtime or current_spec.policy is not spec.policy
                or replace(
                    current_spec, model_ready=spec.model_ready, real_data_ready=spec.real_data_ready,
                    trusted_clock_ready=spec.trusted_clock_ready, paper_fill_ready=spec.paper_fill_ready,
                ) != spec):
            reject("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")

    def preflight(request: Mapping[str, Any]) -> Mapping[str, Any]:
        # Per attempt: full frozen context, current factory revision, exact
        # request scope/provider and the source right for this price_basis.
        frozen_context()
        if (
            not isinstance(request, Mapping)
            or request.get("daily_source_request_id") != request_id
            or request.get("daily_instrument_ids") != list(instrument_ids)
            or request.get("instrument_id") not in instrument_ids
        ):
            reject("PAPER_DAILY_ACQUISITION_REQUEST_INVALID")
        if request.get("operation") == "LISTING_METADATA":
            if listing_preflight is None:
                reject("PAPER_DAILY_ACQUISITION_REQUEST_INVALID")
            return listing_preflight(request)
        if request.get("domain") == "FINANCIAL":
            if not include_financials:
                reject("PAPER_DAILY_ACQUISITION_REQUEST_INVALID")
            # The supplied original-host reader independently checks F10's
            # exact source/fields/use. Daily market grants do not admit it.
            return preflight_data_usage(request)
        if (request.get("domain") != "MARKET"
                or request.get("operation") != "DAILY_HISTORY"
                or request.get("price_basis") not in {"RAW", "RESEARCH_ADJUSTED"}):
            reject("PAPER_DAILY_ACQUISITION_REQUEST_INVALID")
        contract = request.get("provider_contract_id")
        producer = (
            _SUPPORTED_DAILY_FACT_SOURCES.get(contract) if type(contract) is str else None
        )
        if (
            request.get("provider_id") != wire_provider_id
            or producer is None or producer[0] != wire_provider_id
        ):
            reject("PAPER_DAILY_ACQUISITION_PROVIDER_MISMATCH")
        purpose = (
            DAILY_FACTS_PURPOSE if request["price_basis"] == "RAW"
            else _MODEL_SOURCE_PURPOSE
        )
        read_rights(owner, spec, instrument_ids, purpose=purpose)
        return preflight_data_usage(request)

    def after_publishable_current() -> None:
        frozen_context()
        # Runtime current() below rechecks both full market scopes and the
        # original grants. The lower-level public wrapper's current callback
        # can be host-only, so perform both rights checks here for that path.
        # Neither case infers whole-scope coverage from pending requests.
        if not assert_current_checks_market_rights:
            read_rights(owner, spec, instrument_ids, purpose=DAILY_FACTS_PURPOSE)
            read_rights(owner, spec, instrument_ids, purpose=_MODEL_SOURCE_PURPOSE)
        if include_financials:
            from aq_next.data.paper_daily_financial_source import _current_financial_rights

            financial_scope = tuple(item for item in instrument_ids if not item.startswith("CN.BJ."))
            if financial_scope:
                _current_financial_rights(owner, spec, financial_scope)

    def before_publish() -> None:
        with _factory_policy_validation_scope(owner):
            guard.assert_publishable(after_current=after_publishable_current)
        # The saved-revision exit check ran after the inner guard. Fence
        # the next action here, before the original producer can import.
        guard._assert_round_open()

    def finish_ready_snapshot() -> None:
        with _factory_policy_validation_scope(owner):
            # Reuse the original final current/context checks and settle the
            # pending DATA calls once, after the completed-clock sample.
            guard.finish(success=True, after_current=after_publishable_current)

    guard: _DailySourceAttemptGuard | None = None
    try:
        guard = _DailySourceAttemptGuard(
            owner=owner,
            instrument_ids=instrument_ids,
            request_id=request_id,
            assert_current=frozen_context if assert_current is None else assert_current,
            preflight_data_usage=preflight,
            data_usage_capability_factory=data_usage_capability_factory,
            verify_source_clock=verify_source_clock,
            assert_wait_current=assert_wait_current,
        )
        guard.current()
        if include_listing_facts:
            from aq_next.data.paper_daily_listing import collect_daily_listing_facts

            collect_daily_listing_facts(owner, guard)
        factories = owner._provider_factories
        factory = factories[0] if type(factories) is tuple and len(factories) == 1 else None
        if (
            factory is None
            or type(factory) is not ConfiguredDailyPaperFactory
            or id(factory) != factory_identity
            or factory.provider_id != configured_provider_id
        ):
            reject("PAPER_DAILY_ACQUISITION_PROVIDER_MISMATCH")
        provider = factory(attempt_guard=guard)
        if getattr(provider, "provider_id", None) != wire_provider_id:
            reject("PAPER_DAILY_ACQUISITION_PROVIDER_MISMATCH")
        financials_provider = None
        financial_symbols = tuple(symbol for symbol in symbols if symbol.endswith((".SH", ".SZ")))
        if include_financials and financial_symbols:
            from aq_next.data.observed_financials import ObservedFinancialsProvider
            from aq_next.data.personal_research_source import personal_source_policy

            financial_type = ObservedFinancialsProvider
            if personal_source_policy(owner) is not None:
                from aq_next.data.baostock_observed_financials import BaoStockObservedFinancialsProvider
                financial_type = BaoStockObservedFinancialsProvider
            financials_provider = financial_type(
                clock=lambda: guard.reading().upper, attempt_guard=guard,
            )
        snapshot = owner._snapshot_from_providers(
            task,
            symbols=symbols,
            provider=provider,
            financials_provider=financials_provider,
            financial_symbols=financial_symbols if include_financials else None,
            before_import=before_publish,
            record_diagnostics=False,
            read_clock=guard.reading,
            **({"daily_range": daily_range} if daily_range is not None else {}),
            **({"research_only": True} if research_only else {}),
        )
        from aq_next.data.paper_daily_source_consumer import wait_for_daily_snapshot_clock

        wait_for_daily_snapshot_clock(
            owner, snapshot, assert_current=before_publish,
            on_ready=finish_ready_snapshot,
        )
        return snapshot, guard
    except BaseException as exc:
        if guard is None:
            raise
        code = public_error_code(exc, "PAPER_DAILY_ACQUISITION_FAILED")
        try:
            guard.fail_pending(0, code)
            guard.finish(success=False)
        except Exception:
            raise AnalysisSnapshotAcquisitionError(
                "ANALYSIS_SOURCE_SETTLEMENT_FAILED"
            ) from exc
        blockers = sorted(guard.blockers)
        if isinstance(exc, Exception) and blockers:
            raise AnalysisSnapshotAcquisitionError(blockers[0]) from exc
        raise


__all__ = ["acquire_daily_snapshot"]


def acquire_daily_snapshot(
    owner, task, *, instrument_ids, preflight_data_usage,
    data_usage_capability_factory, verify_source_clock,
    assert_current=None, assert_wait_current=None,
):
    """Original bounded producer API; it issues no runtime provenance receipt."""
    snapshot, _guard = _acquire_daily_snapshot(
        owner, task, instrument_ids=instrument_ids, preflight_data_usage=preflight_data_usage,
        data_usage_capability_factory=data_usage_capability_factory,
        verify_source_clock=verify_source_clock, assert_current=assert_current,
        assert_wait_current=assert_wait_current,
    )
    return snapshot


def build_daily_source_preflight(owner, *, financial_preflight=None, research_rights=None):
    """Validate each real SDK attempt against current original source owners."""
    from datetime import date

    from aq_next.daily_scope_source import _PausedDailyResearchRights
    from aq_next.data.akshare_free_market_data import (
        AKSHARE_PROVIDER_ID, AKSHARE_EASTMONEY_DAILY_CONTRACT_ID, AKSHARE_TENCENT_CONTRACT_ID,
    )
    from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
    from aq_next.data.paper_daily_source_rights import assert_daily_source_field_scope
    from aq_next.data.personal_research_policy import (
        PERSONAL_LOCAL_RESEARCH, validate_personal_research_attempt,
    )
    from aq_next.data.snapshot_model_input import _MARKET_UNITS
    from aq_next.persistence.ledger import canonical

    if research_rights is not None and type(research_rights) is not _PausedDailyResearchRights:
        raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_PREFLIGHT_INVALID")
    if financial_preflight is not None and not callable(financial_preflight):
        raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_PREFLIGHT_INVALID")
    if financial_preflight is not None:
        from aq_next.data.analysis_snapshot_acquisition import build_eastmoney_analysis_source_preflight

        financial_admission = build_eastmoney_analysis_source_preflight(
            financial_preflight=financial_preflight,
        )
    else:
        financial_admission = None

    common = {"provider_id", "provider_contract_id", "domain", "instrument_id",
              "price_basis", "operation", "begin", "end",
              "daily_source_request_id", "daily_instrument_ids"}
    extra = {"wire_begin", "wire_end", "endpoint_role", "attempt"}
    research_fields = tuple(_MARKET_UNITS)
    raw_fields = tuple(field for field in research_fields if field != "turnover_rate_pct")

    read_rights = _current_rights if research_rights is None else research_rights

    def _preflight_checked(checked):
        invalid = "PAPER_DAILY_ACQUISITION_REQUEST_INVALID"
        if checked.get("domain") == "FINANCIAL":
            if financial_admission is None:
                raise AnalysisSnapshotAcquisitionError("ANALYSIS_SOURCE_F10_FINANCIAL_ENTITLEMENT_REQUIRED")
            projected = dict(checked)
            projected["analysis_request_id"] = projected.pop("daily_source_request_id", None)
            projected["analysis_instrument_ids"] = projected.pop("daily_instrument_ids", None)
            from aq_next.data import baostock_observed_financials as bs
            if projected.get("provider_contract_id") == bs.SOURCE_RESPONSE_CONTRACT:
                if "requested_fields" in projected:
                    raise AnalysisSnapshotAcquisitionError(invalid)
                projected["requested_fields"] = list(bs.FIELD_SOURCES)
                return financial_preflight(projected)
            return financial_admission(projected)
        runtime, spec, _state, _days, _reading = _context(owner)
        binding = daily_source_static_binding(owner, spec)
        instruments = checked.get("daily_instrument_ids")
        if (type(instruments) is not list or not 1 <= len(instruments) <= _MAX_INSTRUMENTS
                or any(type(item) is not str or _INSTRUMENT_ID.fullmatch(item) is None for item in instruments)
                or instruments != sorted(set(instruments))
                or checked.get("instrument_id") not in instruments
                or type(checked.get("daily_source_request_id")) is not str
                or _ATTEMPT_ID.fullmatch(checked["daily_source_request_id"]) is None
                or checked.get("domain") != "MARKET"
                or checked.get("operation") != "DAILY_HISTORY"
                or checked.get("price_basis") not in {"RAW", "RESEARCH_ADJUSTED"}):
            raise AnalysisSnapshotAcquisitionError(invalid)
        instruments = tuple(instruments)
        fact_right = read_rights(owner, spec, instruments, purpose=DAILY_FACTS_PURPOSE)
        model_right = read_rights(owner, spec, instruments, purpose=_MODEL_SOURCE_PURPOSE)
        contract = checked.get("provider_contract_id")
        producer = _SUPPORTED_DAILY_FACT_SOURCES.get(contract) if type(contract) is str else None
        expected = {"EFINANCE": EFINANCE_PROVIDER_ID, "AKSHARE": AKSHARE_PROVIDER_ID}[binding["provider_id"]]
        if producer is None or producer[0] != expected or checked.get("provider_id") != expected:
            raise AnalysisSnapshotAcquisitionError(invalid)
        try:
            dates = []
            for name in ("begin", "end"):
                value = checked[name]
                if type(value) is not str or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
                    raise ValueError()
                dates.append(date.fromisoformat(value))
            if not 0 <= (dates[1] - dates[0]).days <= 180:
                raise ValueError()
            if binding["provider_id"] == "EFINANCE":
                if set(checked) != common or contract != EFINANCE_PROVIDER_ID:
                    raise ValueError()
            else:
                role = checked.get("endpoint_role")
                personal = binding.get("research_policy", {}).get("mode") == PERSONAL_LOCAL_RESEARCH
                expected_fields = common | extra | ({"endpoint_url"} if personal else set())
                if (set(checked) != expected_fields or type(checked.get("attempt")) is not int
                        or not 1 <= checked["attempt"] <= 512):
                    raise ValueError()
                if personal:
                    validate_personal_research_attempt(checked)
                if contract == AKSHARE_EASTMONEY_DAILY_CONTRACT_ID:
                    if role != "EASTMONEY_DAILY":
                        raise ValueError()
                elif contract == AKSHARE_TENCENT_CONTRACT_ID:
                    if role not in {"TENCENT_DAILY", "TENCENT_START_DATE", "TENCENT_START_DATE_FALLBACK"}:
                        raise ValueError()
                else:
                    raise ValueError()
                wire = []
                for name in ("wire_begin", "wire_end"):
                    value = checked[name]
                    if value is None and role in {"TENCENT_START_DATE", "TENCENT_START_DATE_FALLBACK"}:
                        continue
                    if type(value) is not str or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
                        raise ValueError()
                    wire.append(date.fromisoformat(value))
                if len(wire) == 2 and wire[0] > wire[1]:
                    raise ValueError()
        except (KeyError, TypeError, ValueError):
            raise AnalysisSnapshotAcquisitionError(invalid) from None
        basis = checked["price_basis"]
        # RAW history also contains research-only normalized fields. Those
        # require the independent research right, never execution permission.
        if basis == "RAW":
            for field in raw_fields:
                assert_daily_source_field_scope(purpose=DAILY_FACTS_PURPOSE, price_basis=basis, field=field)
        for field in research_fields:
            assert_daily_source_field_scope(purpose=_MODEL_SOURCE_PURPOSE, price_basis=basis, field=field)
        # Keep one stable supplier/configuration identity across RAW and QFQ
        # attempts. Their exact request remains in the original attempt guard;
        # per-request config rotation would invalidate earlier reservations.
        source_config = {
            "schema": "AQN-PAPER-DAILY-ACQUISITION-SOURCE/1",
            "provider_id": binding["provider_id"], "source_revision": binding["source_revision"],
            "configuration_digest": spec.account_configuration_digest,
            "source_use_contract_id": DAILY_SOURCE_USE_CONTRACT,
            "usage_purpose": binding["usage_purpose"], "decision_id": binding["decision_id"],
            "source_rights_generation": owner._qualification_source_rights_generation,
            "raw_fields": list(raw_fields), "research_fields": list(research_fields),
            "price_bases": ["RAW", "RESEARCH_ADJUSTED"],
        }
        # Current grant identities are checked above on every attempt. They
        # are deliberately not copied into a serializable or reusable grant.
        if fact_right is None or model_right is None or runtime is not owner._runtime:
            raise AnalysisSnapshotAcquisitionError("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")
        canonical(source_config)
        return source_config

    def preflight(request):
        encoded, checked = _public(request)
        if len(encoded.encode("utf-8")) > MAX_REQUEST_BYTES:
            raise AnalysisSnapshotAcquisitionError("PAPER_DAILY_ACQUISITION_REQUEST_INVALID")
        if checked.get("domain") == "FINANCIAL":
            return _preflight_checked(checked)
        with _factory_policy_validation_scope(owner):
            return _preflight_checked(checked)

    return preflight


def acquire_daily_snapshot_from_runtime(
    owner, task, *, symbols=None, daily_range=None,
    assert_current=None, assert_wait_current=None,
    include_financials=False, include_listing_facts=False, research_only=False, research_rights=None,
    publication_context=None,
):
    """Use the exact original resource host; no caller may supply a grant."""
    from datetime import date, datetime, timedelta
    from aq_next.data.paper_daily_source_consumer import _reject, daily_source_reference_day
    from aq_next.daily_scope_source import _PausedDailyResearchRights
    from aq_next.data.personal_research_policy import PERSONAL_LOCAL_RESEARCH, research_policy_metadata
    from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
    from aq_next.paper_runtime_resources import PaperRuntimeResources, WindowsNtpClock
    from aq_next.persistence.ledger import ClockReading, SHANGHAI
    from aq_next.persistence.profile_cut_authority import assert_profile_transfer_execution_allowed

    if ((research_rights is not None and (not research_only or type(research_rights) is not _PausedDailyResearchRights))
            or type(research_only) is not bool or type(include_financials) is not bool or type(include_listing_facts) is not bool
            or (publication_context is not None and (research_only or not callable(publication_context)))
            or (assert_current is not None and not callable(assert_current))
            or (assert_wait_current is not None and not callable(assert_wait_current))):
        _reject("PAPER_DAILY_ACQUISITION_HOST_INVALID")
    runtime, spec, _state, _days, _reading = _context(owner)
    selected = owner._request_symbols(symbols)
    owner._validate_scoped_symbols(selected)
    instruments = tuple(sorted("CN." + symbol.split(".")[1] + "." + symbol.split(".")[0] for symbol in selected))
    if research_rights is not None:
        research_rights.require_request(owner, getattr(task, "task_key", None), instruments)
    read_rights = _current_rights if research_rights is None else research_rights
    with _factory_policy_validation_scope(owner):
        right = read_rights(owner, spec, instruments, purpose=DAILY_FACTS_PURPOSE)
        model_right = read_rights(owner, spec, instruments, purpose=_MODEL_SOURCE_PURPOSE)
    resources, app = right._resources, right._application
    if (type(resources) is not PaperRuntimeResources
            or app._runtime is not runtime or app._runtime_qualification_resources is not resources
            or resources.snapshot_store is not runtime._snapshot_store
            or resources.ledger_clock is not owner._clock
            or not callable(resources.data_usage_capability_factory)):
        _reject("PAPER_DAILY_ACQUISITION_HOST_INVALID")
    clock = resources.ledger_clock
    if type(clock) is not WindowsNtpClock:
        _reject("PAPER_DAILY_ACQUISITION_TRUSTED_CLOCK_REQUIRED")
    clock_source, clock_provider_id = clock._source, clock.provider_id
    personal_clock = right.qualification == model_right.qualification == "PERSONAL_RESEARCH"
    personal_policy = resources.personal_research_policy_assert_current
    usage_factory = resources.data_usage_capability_factory
    lease = runtime.profile_lease
    lease_generation = lease.lifecycle_generation

    def _current():
        if assert_current is not None:
            assert_current()
        assert_profile_transfer_execution_allowed(profile_lease=lease)
        if app._host_recovery_pending():
            _reject("PAPER_HOST_RECOVERY_REQUIRED")
        if (app._closed or app._closing or app._runtime is not runtime
                or app._runtime_qualification_resources is not resources
                or resources.data_usage_capability_factory is not usage_factory
                or resources.ledger_clock is not clock or owner._clock is not clock
                or clock._source is not clock_source or clock.provider_id != clock_provider_id
                or runtime.profile_lease is not lease
                or (personal_clock and resources.personal_research_policy_assert_current is not personal_policy)
                or lease.lifecycle_generation != lease_generation):
            _reject("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")
        _quote, checked = resources.execution_consumers_binding(
            # This checks the unchanged root owner graph. The selected task
            # data scope and its separate SOURCE rights are checked below.
            application=app, profile_lease=lease, execution_policy=app._spec.policy,
        )
        if checked is not owner:
            _reject("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")
        _context(owner)
        if (read_rights(owner, spec, instruments, purpose=DAILY_FACTS_PURPOSE) is not right
                or read_rights(owner, spec, instruments, purpose=_MODEL_SOURCE_PURPOSE) is not model_right):
            _reject("PAPER_DAILY_ACQUISITION_CONTEXT_CHANGED")
        if personal_clock and (not callable(personal_policy)
                or personal_policy() != research_policy_metadata(PERSONAL_LOCAL_RESEARCH)):
            _reject("PERSONAL_RESEARCH_POLICY_REVOKED")

    def current():
        with _factory_policy_validation_scope(owner):
            _current()

    current()
    first = clock()
    generation = clock.calibration_generation
    if type(generation) is not int or generation < 1:
        _reject("PAPER_DAILY_ACQUISITION_CLOCK_INVALID")
    minimum_generation = generation

    def verify_clock(reading):
        nonlocal minimum_generation
        # Guarded calls already run the original host check before sampling;
        # direct checks call current() after sampling. Keep this callback on
        # the independent trusted-clock proof; source rights are revalidated
        # at admission, before wire, result and publication boundaries.
        generation_before = clock.calibration_generation
        actual = clock.commit_reading()
        status = clock.status()
        generation_after = clock.calibration_generation
        if (type(reading) is not ClockReading or reading.origin != clock_provider_id
                or type(actual) is not ClockReading or actual.origin != clock_provider_id
                or clock._source is not clock_source or clock.provider_id != clock_provider_id
                or status.get("trusted") is not True or status.get("provider") != clock_provider_id
                or type(generation_before) is not int or generation_before < minimum_generation
                or type(generation_after) is not int or generation_after != generation_before
                or (not personal_clock and generation_before != generation)
                or not timedelta(0) <= reading.upper - reading.lower <= timedelta(seconds=spec.schedule.max_clock_uncertainty_seconds)
                or not timedelta(0) <= actual.upper - actual.lower <= timedelta(seconds=spec.schedule.max_clock_uncertainty_seconds)
                or reading.lower < first.lower or actual.lower < first.lower
                or reading.lower > actual.upper or reading.upper > actual.upper):
            _reject("PAPER_DAILY_ACQUISITION_CLOCK_INVALID")
        # Only current personal rights/policy permit normal same-owner NTP
        # renewal. Each accepted read raises the floor; STRICT stays exact.
        minimum_generation = generation_after

    current()
    verify_clock(first)
    if daily_range is None:
        # Model/research acquisition asks only through the original calendar's
        # latest complete day. Legacy manual raw publication metadata is not
        # an alternative daily qualification clock.
        reference_day = daily_source_reference_day(owner, reading=first)
        begin = date.fromisoformat(reference_day) - timedelta(days=180)
        daily_range = (begin.isoformat(), reference_day)
    else:
        # Accepted-order tails may query a historical target beyond the
        # ordinary rolling history range, but never today's incomplete bar.
        # This bounds a source query; it does not infer a trading calendar or
        # relax the separate daily-risk reference validity contract.
        try:
            if (type(daily_range) is not tuple or len(daily_range) != 2
                    or any(type(value) is not str for value in daily_range)):
                raise ValueError()
            begin_day, end_day = (date.fromisoformat(value) for value in daily_range)
            local = first.lower.astimezone(SHANGHAI)
            complete_at = datetime.combine(local.date(), DAILY_COMPLETION_TIME, SHANGHAI)
            query_limit = local.date() if local >= complete_at else local.date() - timedelta(days=1)
            if (tuple(day.isoformat() for day in (begin_day, end_day)) != daily_range
                    or not timedelta(0) <= end_day - begin_day <= timedelta(days=180)
                    or end_day > query_limit):
                raise ValueError()
        except (TypeError, ValueError):
            _reject("PAPER_DAILY_ACQUISITION_RANGE_INVALID")

    financial_preflight = None
    if include_financials:
        from aq_next.data.paper_daily_financial_source import build_daily_financial_source_readers

        financial_preflight, _financial_verify = build_daily_financial_source_readers(market_owner=owner)

    # The original per-owner refresh lock excludes analysis/daily acquisition
    # overlap without holding the Application lock over any provider request.
    # A momentary overlap is waited out here, before any provider request, and
    # this wait holds no Application, Lease or CLI lock: only this thread is
    # parked, so a same-owner collection can finish and release the lock.
    if not owner._analysis_snapshot_lock.acquire(timeout=_ANALYSIS_LOCK_WAIT_SECONDS):
        _reject("PAPER_DAILY_ACQUISITION_BUSY")
    try:
        snapshot, guard = _acquire_daily_snapshot(
            owner, task, instrument_ids=instruments,
            preflight_data_usage=build_daily_source_preflight(
                owner, financial_preflight=financial_preflight, research_rights=research_rights,
            ),
            data_usage_capability_factory=usage_factory, verify_source_clock=verify_clock,
            assert_current=current, assert_wait_current=assert_wait_current,
            assert_current_checks_market_rights=True,
            daily_range=daily_range,
            include_financials=include_financials,
            include_listing_facts=include_listing_facts,
            research_only=research_only, research_rights=research_rights,
        )
        current()
        final_reading = clock.commit_reading()
        current()
        verify_clock(final_reading)
        from aq_next.data.paper_daily_acquisition_receipt import _record_runtime_acquisition

        if research_only:
            _record_runtime_acquisition(
                owner, snapshot, guard, research_only=True,
                research_request_id=task.task_key if research_rights is not None else None,
                research_nonce=research_rights._nonce if research_rights is not None else None,
            )
        else:
            _record_runtime_acquisition(
                owner, snapshot, guard, publication_context=publication_context,
            )
        return snapshot
    finally:
        owner._analysis_snapshot_lock.release()
