"""Resolve one original committed Paper order to its frozen daily data scope.

This is a read-only data selector for already persisted orders.  It re-reads
the original typed ``OrderTerms`` and the unique committed ACCEPT/REPLACE
receipt, then maps only that order's bound policy/calendar to one immutable
version from ``read_daily_scope_lineage``.  It never selects the latest scope,
issues Source use, changes lifecycle, or grants readiness, admission,
approval or execution authority.
"""
from __future__ import annotations

from dataclasses import InitVar, dataclass
import json
import re

from aq_next.daily_scope_lineage import (
    DailyScopeVersion,
    read_daily_scope_lineage,
    root_daily_scope_version,
)
from aq_next.data.paper_daily_order_facts import (
    DailyOrderFactsError,
    _bound_policy,
    _calendar_tuple,
    _daily_contracts,
    _terms_from_order,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    instrument_key,
)
from aq_next.paper_account_config import (
    _preset_policy_nonrisk_projection,
    inspect_account_configuration,
)
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.ledger import (
    LedgerError,
    PaperLedgerStore,
    canonical,
    instant,
)
from aq_next.persistence.profile_lease import ProfileLease


_HEX64 = re.compile(r"[0-9a-f]{64}\Z")


class DailyScopeOrderContextError(ValueError):
    """Stable public refusal for committed-order data-scope selection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True, eq=False)
class DailyScopeOrderContext:
    """Immutable data selection; it contains no readiness or authority seal."""

    order_id: str
    scope: DailyScopeVersion
    execution_policy: PaperDefaultPolicy
    calendar_id: str
    trading_days: tuple[str, ...]
    root_configuration_digest: str
    held_exit_binding_id: InitVar[str | None] = None
    read_symbols: InitVar[tuple[str, ...] | None] = None

    def __post_init__(self, held_exit_binding_id, read_symbols) -> None:
        # These constructor-compatible extensions stay outside the original
        # dataclass field identity used by ordinary /10 consumers.
        object.__setattr__(self, "held_exit_binding_id", held_exit_binding_id)
        object.__setattr__(self, "read_symbols", read_symbols)

    def __eq__(self, other) -> bool:
        if type(other) is not DailyScopeOrderContext:
            return NotImplemented
        return (
            self.order_id == other.order_id
            and self.scope == other.scope
            and self.execution_policy == other.execution_policy
            and self.calendar_id == other.calendar_id
            and self.trading_days == other.trading_days
            and self.root_configuration_digest == other.root_configuration_digest
            and self.held_exit_binding_id == other.held_exit_binding_id
            and self.read_symbols == other.read_symbols
        )

    __hash__ = None


def _refuse(code: str, detail: str = "") -> DailyScopeOrderContextError:
    return DailyScopeOrderContextError(code, detail)


def _facts_refusal(exc: DailyOrderFactsError) -> DailyScopeOrderContextError:
    return _refuse(exc.code)


def _validated_root_spec(root_spec):
    try:
        digest = root_spec.account_configuration_digest
        account_id = root_spec.account_id
    except AttributeError as exc:
        raise _refuse("DAILY_SCOPE_ORDER_ROOT_INVALID", "root spec") from exc
    if (
        type(account_id) is not str
        or not account_id
        or type(digest) is not str
        or _HEX64.fullmatch(digest) is None
    ):
        raise _refuse("DAILY_SCOPE_ORDER_ROOT_INVALID", "account/configuration identity")
    return root_daily_scope_version(root_spec)


def _validate_saved_root(root_spec, ledger) -> None:
    try:
        saved = inspect_account_configuration(ledger.path.parent)
        configuration = (
            saved.get("configuration") if saved.get("status") == "CONFIGURED" else None
        )
    except Exception as exc:
        raise _refuse(
            "DAILY_SCOPE_ORDER_ROOT_INVALID", "saved configuration",
        ) from exc
    if type(configuration) is not dict:
        raise _refuse("DAILY_SCOPE_ORDER_ROOT_INVALID", "saved configuration")
    schedule = configuration.get("schedule")
    bundle = configuration.get("daily_execution_bundle")
    manifest = bundle.get("policy_manifest") if type(bundle) is dict else None
    if (
        configuration.get("digest") != root_spec.account_configuration_digest
        or configuration.get("account_id") != root_spec.account_id
        or configuration.get("initial_cash") != root_spec.initial_cash
        or configuration.get("policy_id") != root_spec.policy.policy_id
        or configuration.get("calendar_id") != root_spec.calendar_id
        or tuple(configuration.get("symbols", ())) != tuple(root_spec.symbols)
        or type(schedule) is not dict
        or canonical(schedule) != canonical(root_spec.schedule.body())
        or tuple(schedule.get("trading_days", ())) != tuple(root_spec.calendar_days)
        or type(manifest) is not dict
        or canonical(manifest) != canonical(root_spec.policy.manifest())
    ):
        raise _refuse("DAILY_SCOPE_ORDER_ROOT_INVALID", "saved configuration")


def _typed_order(state: dict, order_id: str):
    if type(order_id) is not str or not order_id:
        raise _refuse("DAILY_SCOPE_ORDER_ID_INVALID")
    if (
        state.get("origin") != "PAPER_DEFAULT"
        or type(state.get("account_id")) is not str
        or not state.get("account_id")
        or type(state.get("version")) is not int
        or state["version"] < 0
    ):
        raise _refuse("DAILY_SCOPE_ORDER_LEDGER_INVALID")
    orders = state.get("orders")
    if type(orders) is not dict:
        raise _refuse("DAILY_SCOPE_ORDER_LEDGER_INVALID", "orders")
    order = orders.get(order_id)
    if type(order) is not dict:
        raise _refuse("DAILY_SCOPE_ORDER_NOT_FOUND")
    raw_terms = order.get("terms")
    if type(raw_terms) is not dict:
        raise _refuse("DAILY_SCOPE_ORDER_TERMS_INVALID")
    try:
        terms = _terms_from_order(raw_terms)
    except DailyOrderFactsError as exc:
        raise _facts_refusal(exc) from exc
    if (
        canonical(terms.persisted()) != canonical(raw_terms)
        or type(order.get("state")) is not str
        or not order.get("state")
        or type(order.get("accepted_at")) is not str
        or type(order.get("freeze_at")) is not str
    ):
        raise _refuse("DAILY_SCOPE_ORDER_TERMS_INVALID")
    return order, terms


def _resolve_execution_policy(ledger, state: dict, order: dict, terms):
    try:
        manifest, parsed, manifest_digest = _bound_policy(state, terms)
        trading_days = _calendar_tuple(state, terms)
        _session_start, freeze = _daily_contracts(manifest, terms, trading_days)
    except DailyOrderFactsError as exc:
        raise _facts_refusal(exc) from exc

    registered = ledger.policies.get(terms.policy_id)
    if (
        type(registered) is not PaperDefaultPolicy
        or registered.policy_id != terms.policy_id
        or canonical(registered.manifest()) != canonical(manifest)
        or canonical(parsed.manifest()) != canonical(manifest)
        or state.get("policy_bindings", {}).get(terms.policy_id) != canonical(manifest)
        or order.get("execution_policy_digest") != manifest_digest
    ):
        raise _refuse("DAILY_SCOPE_ORDER_POLICY_UNBOUND", terms.policy_id)

    try:
        accepted_at = instant(order["accepted_at"])
        freeze_at = instant(order["freeze_at"])
        decision_at = instant(terms.decision_at)
        cutoff = instant(terms.knowledge_cutoff)
    except (LedgerError, TypeError, ValueError) as exc:
        raise _refuse("DAILY_SCOPE_ORDER_ACCEPTANCE_UNVERIFIED") from exc
    if (
        freeze_at != freeze
        or accepted_at >= freeze_at
        or cutoff > decision_at
        or decision_at > accepted_at
    ):
        raise _refuse("DAILY_SCOPE_ORDER_ACCEPTANCE_UNVERIFIED")

    return registered, manifest, trading_days


def _resolve_calendar(ledger, state: dict, terms, trading_days: tuple[str, ...]):
    registered_days = ledger.calendars.get(terms.calendar_id)
    if (
        type(registered_days) not in (tuple, list)
        or tuple(registered_days) != trading_days
        or state.get("calendar_bindings", {}).get(terms.calendar_id)
        != list(trading_days)
    ):
        raise _refuse("DAILY_SCOPE_ORDER_CALENDAR_UNBOUND", terms.calendar_id)
    return terms.calendar_id, trading_days


def _instrument_symbol(instrument_id: str) -> str:
    key = instrument_key(instrument_id)
    pieces = key.split(".")
    if len(pieces) != 3 or pieces[0] != "CN":
        raise _refuse("DAILY_SCOPE_ORDER_INSTRUMENT_INVALID", instrument_id)
    return f"{pieces[2]}.{pieces[1]}"


def _select_scope(state: dict, *, lineage, terms, manifest, trading_days):
    try:
        execution_projection = _preset_policy_nonrisk_projection(manifest)
    except Exception as exc:
        raise _refuse("DAILY_SCOPE_ORDER_POLICY_INVALID", "non-risk projection") from exc

    candidates: list[DailyScopeVersion] = []
    for version in lineage.versions:
        if (
            type(version) is not DailyScopeVersion
            or version.calendar_id != terms.calendar_id
            or tuple(version.trading_days) != trading_days
            or state.get("policy_bindings", {}).get(version.policy.policy_id)
            != canonical(version.policy.manifest())
        ):
            continue
        try:
            scope_projection = _preset_policy_nonrisk_projection(
                version.policy.manifest(),
            )
        except Exception as exc:
            raise _refuse(
                "DAILY_SCOPE_ORDER_SCOPE_INVALID", version.scope_id,
            ) from exc
        if scope_projection == execution_projection:
            candidates.append(version)

    if not candidates:
        raise _refuse("DAILY_SCOPE_ORDER_SCOPE_NOT_MATCHED")
    if len(candidates) != 1:
        raise _refuse("DAILY_SCOPE_ORDER_SCOPE_AMBIGUOUS")

    selected = candidates[0]
    symbol = _instrument_symbol(terms.instrument_id)
    if symbol not in selected.symbols:
        raise _refuse("DAILY_SCOPE_ORDER_INSTRUMENT_OUT_OF_SCOPE", symbol)
    return selected


def resolve_daily_scope_order_context(
    *,
    ledger,
    scheduler,
    snapshot_store,
    root_spec,
    order_id,
) -> DailyScopeOrderContext:
    """Return the exact frozen data selector for one committed order."""
    if (
        type(scheduler) is not PaperScheduler
        or type(ledger) is not PaperLedgerStore
        or type(snapshot_store) is not SnapshotStore
        or type(ledger.profile_lease) is not ProfileLease
        or scheduler._profile_lease is not ledger.profile_lease
        or snapshot_store._profile_lease is not ledger.profile_lease
    ):
        raise _refuse("DAILY_SCOPE_ORDER_OWNER_INVALID")
    _validated_root_spec(root_spec)

    lease = ledger.profile_lease
    with lease.operation():
        lease.assert_owner()
        _validate_saved_root(root_spec, ledger)
        try:
            ledger_before = ledger.snapshot()
            scheduler_head_before = scheduler._read_verified()["head"]
            lineage = read_daily_scope_lineage(
                scheduler=scheduler,
                ledger=ledger,
                store=snapshot_store,
                root_spec=root_spec,
            )
            cut = ledger._daily_scope_order_read_cut(order_id)
            state = cut.book
            verified = scheduler._read_verified()
        except DailyScopeOrderContextError:
            raise
        except Exception as exc:
            # Original Lease/Scheduler/Lineage refusals retain their own codes.
            raise
        if (
            canonical(state) != canonical(ledger_before)
            or verified["head"] != scheduler_head_before
        ):
            raise _refuse("DAILY_SCOPE_ORDER_EVIDENCE_CHANGED")
        if state.get("account_id") != root_spec.account_id:
            raise _refuse("DAILY_SCOPE_ORDER_ROOT_INVALID", "ledger account")

        order, persisted_terms = _typed_order(state, order_id)
        if cut.refusal is not None:
            raise _refuse(*cut.refusal)
        if cut.admission_terms_json is None:
            raise _refuse("DAILY_SCOPE_ORDER_RECEIPT_MISSING")
        try:
            receipt_terms = _terms_from_order(json.loads(cut.admission_terms_json))
        except DailyOrderFactsError as exc:
            raise _facts_refusal(exc) from exc
        if canonical(receipt_terms.persisted()) != canonical(persisted_terms.persisted()):
            raise _refuse("DAILY_SCOPE_ORDER_TERMS_MISMATCH", cut.admission_key)

        execution_policy, manifest, trading_days = _resolve_execution_policy(
            ledger, state, order, receipt_terms,
        )
        calendar_id, trading_days = _resolve_calendar(
            ledger, state, receipt_terms, trading_days,
        )
        if manifest.get("implementation") == "paper-default-policy/11":
            from aq_next.daily_scope_exit_order import (
                resolve_daily_scope_exit_order_context,
            )

            context = resolve_daily_scope_exit_order_context(
                ledger=ledger,
                scheduler=scheduler,
                snapshot_store=snapshot_store,
                root_spec=root_spec,
                order_id=order_id,
                order=order,
                terms=receipt_terms,
                execution_policy=execution_policy,
                manifest=manifest,
                calendar_id=calendar_id,
                trading_days=trading_days,
                state=state,
                lineage=lineage,
            )
        else:
            selected = _select_scope(
                state, lineage=lineage, terms=receipt_terms,
                manifest=manifest, trading_days=trading_days,
            )
            context = DailyScopeOrderContext(
                order_id=order_id,
                scope=selected,
                execution_policy=execution_policy,
                calendar_id=calendar_id,
                trading_days=trading_days,
                root_configuration_digest=root_spec.account_configuration_digest,
            )

        final_state = ledger.snapshot()
        final_head = scheduler._read_verified()["head"]
        if (
            canonical(final_state) != canonical(state)
            or final_head != verified["head"]
        ):
            raise _refuse("DAILY_SCOPE_ORDER_EVIDENCE_CHANGED")

        return context


__all__ = [
    "DailyScopeOrderContext",
    "DailyScopeOrderContextError",
    "resolve_daily_scope_order_context",
]
