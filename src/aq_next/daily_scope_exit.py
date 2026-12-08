"""Original acquisition provenance for excluded held lots.

This selector composes the existing account and committed-order selectors.
It returns immutable data only; it does not authorize, register, publish, or
execute an exit.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import hashlib
import re

from aq_next.daily_scope_account import (
    DailyScopeAccountContext,
    resolve_daily_scope_account_context,
)
from aq_next.daily_scope_lineage import DailyScopeVersion
from aq_next.daily_scope_order import (
    DailyScopeOrderContext,
    resolve_daily_scope_order_context,
)
from aq_next.data.paper_daily_order_facts import _terms_from_order
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.persistence.ledger import (
    ClockReading,
    OrderTerms,
    PaperLedgerStore,
    canonical,
)
from aq_next.persistence.profile_lease import ProfileLease


_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_PARTIAL_LOT_ID = re.compile(r"(.+):F([1-9][0-9]*)\Z")


class DailyScopeHeldExitContextError(ValueError):
    """Stable refusal for held-lot provenance selection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True)
class DailyScopeHeldExitLot:
    """One excluded positive lot and its exact original BUY contract."""

    lot_id: str
    instrument_id: str
    quantity: int
    sellable_date: str
    originating_order_id: str
    originating_fill_number: int | None
    originating_fill_quantity: int
    originating_terms: OrderTerms
    order_context: DailyScopeOrderContext


@dataclass(frozen=True)
class DailyScopeHeldExitContext:
    """Immutable current account facts and per-lot original contracts."""

    account_context: DailyScopeAccountContext
    lots: tuple[DailyScopeHeldExitLot, ...]
    ledger_version: int
    ledger_state_digest: str
    scheduler_head: tuple


def _refuse(code: str, detail: str = "") -> DailyScopeHeldExitContextError:
    return DailyScopeHeldExitContextError(code, detail)


def _validate_owners(*, ledger, scheduler, snapshot_store, reading) -> ProfileLease:
    if (
        type(ledger) is not PaperLedgerStore
        or type(scheduler) is not PaperScheduler
        or type(snapshot_store) is not SnapshotStore
        or type(ledger.profile_lease) is not ProfileLease
        or scheduler._profile_lease is not ledger.profile_lease
        or snapshot_store._profile_lease is not ledger.profile_lease
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_OWNER_INVALID")
    if type(reading) is not ClockReading:
        raise _refuse("DAILY_SCOPE_HELD_EXIT_READING_INVALID")
    return ledger.profile_lease


def _snapshot_facts(state: object) -> tuple[int, str]:
    if (
        type(state) is not dict
        or type(state.get("version")) is not int
        or state["version"] < 0
        or type(state.get("lots")) is not list
        or type(state.get("orders")) is not dict
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_BOOK_INVALID")
    digest = hashlib.sha256(canonical(state).encode("utf-8")).hexdigest()
    return state["version"], digest


def _scheduler_head(scheduler: PaperScheduler) -> tuple:
    verified = scheduler._read_verified()
    head = verified.get("head") if type(verified) is dict else None
    if (
        type(head) is not tuple
        or len(head) != 2
        or type(head[0]) is not int
        or head[0] < 0
        or type(head[1]) is not str
        or _SHA256.fullmatch(head[1]) is None
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_SCHEDULER_INVALID")
    return head


def _held_lots(state: dict) -> tuple[tuple[dict, str], ...]:
    result = []
    seen = set()
    for lot in state["lots"]:
        if type(lot) is not dict:
            raise _refuse("DAILY_SCOPE_HELD_EXIT_LOT_INVALID")
        quantity = lot.get("quantity")
        if type(quantity) is not int or quantity < 0:
            raise _refuse("DAILY_SCOPE_HELD_EXIT_LOT_INVALID")
        if quantity == 0:
            continue
        lot_id = lot.get("order_id")
        instrument_id = lot.get("instrument_id")
        sellable_date = lot.get("sellable_date")
        if (
            type(lot_id) is not str
            or not lot_id
            or lot_id in seen
            or type(instrument_id) is not str
            or _INSTRUMENT_ID.fullmatch(instrument_id) is None
            or type(sellable_date) is not str
        ):
            raise _refuse("DAILY_SCOPE_HELD_EXIT_LOT_INVALID")
        try:
            parsed_day = date.fromisoformat(sellable_date)
        except ValueError as exc:
            raise _refuse("DAILY_SCOPE_HELD_EXIT_LOT_INVALID") from exc
        if parsed_day.isoformat() != sellable_date:
            raise _refuse("DAILY_SCOPE_HELD_EXIT_LOT_INVALID")
        seen.add(lot_id)
        result.append((lot, f"{instrument_id.split('.')[2]}.{instrument_id.split('.')[1]}"))
    return tuple(result)


def _validate_account_context(
    context: object,
    *,
    reading: ClockReading,
    root_spec,
    ledger_version: int,
    ledger_digest: str,
    scheduler_head: tuple,
) -> DailyScopeAccountContext:
    if (
        type(context) is not DailyScopeAccountContext
        or type(context.scope) is not DailyScopeVersion
        or type(context.schedule) is not ScheduleManifest
        or context.reading is not reading
        or context.root_configuration_digest != root_spec.account_configuration_digest
        or context.ledger_version != ledger_version
        or context.ledger_state_digest != ledger_digest
        or context.scheduler_head != scheduler_head
        or type(context.scope.symbols) is not tuple
        or any(type(symbol) is not str for symbol in context.scope.symbols)
        or type(context.held_instrument_ids) is not tuple
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ACCOUNT_CONTEXT_INVALID")
    return context


def _validate_order_context(
    context: object,
    *,
    root_spec,
) -> DailyScopeOrderContext:
    if (
        type(context) is not DailyScopeOrderContext
        or type(context.scope) is not DailyScopeVersion
        or type(context.execution_policy) is not PaperDefaultPolicy
        or type(context.trading_days) is not tuple
        or context.root_configuration_digest != root_spec.account_configuration_digest
        or context.calendar_id != context.scope.calendar_id
        or context.trading_days != context.scope.trading_days
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORDER_CONTEXT_INVALID")
    return context


def _originating_order(state: dict, lot: dict) -> tuple[str, dict, int | None, int]:
    """Bind a lot identity to its exact persisted order/fill projection.

    Legacy Ledger lots use the accepted order ID directly. Partial/daily fills
    use ``<order-id>:F<n>``; accept that form only when the exact parent order
    and indexed committed fill are present in the Ledger-validated snapshot.
    No latest-order search or suffix-only guess is used.
    """
    lots = state["orders"]
    lot_id = lot["order_id"]
    direct = lots.get(lot_id)
    if type(direct) is dict:
        terms = direct.get("terms")
        quantity = terms.get("quantity") if type(terms) is dict else None
        if type(quantity) is not int or quantity <= 0:
            raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_ORDER_INVALID", lot_id)
        return lot_id, direct, None, quantity

    matched = _PARTIAL_LOT_ID.fullmatch(lot_id)
    if matched is None:
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_ORDER_MISSING", lot_id)
    order_id = matched.group(1)
    fill_number = int(matched.group(2))
    order = lots.get(order_id)
    progress = order.get("fill_progress") if type(order) is dict else None
    fills = progress.get("fills") if type(progress) is dict else None
    if (
        type(order) is not dict
        or type(fills) is not list
        or fill_number > len(fills)
        or type(fills[fill_number - 1]) is not dict
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_FILL_MISSING", lot_id)
    fill_quantity = fills[fill_number - 1].get("quantity")
    if type(fill_quantity) is not int or fill_quantity <= 0 or fill_quantity < lot["quantity"]:
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_FILL_INVALID", lot_id)
    return order_id, order, fill_number, fill_quantity


def _lot_context(
    *,
    ledger,
    scheduler,
    snapshot_store,
    root_spec,
    lot: dict,
    order_id: str,
    order: dict,
    fill_number: int | None,
    fill_quantity: int,
    instrument_id: str,
    cached: dict,
) -> DailyScopeHeldExitLot:
    if type(order.get("terms")) is not dict:
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_ORDER_MISSING", order_id)

    order_context = cached.get(order_id)
    if order_context is None:
        order_context = resolve_daily_scope_order_context(
            ledger=ledger,
            scheduler=scheduler,
            snapshot_store=snapshot_store,
            root_spec=root_spec,
            order_id=order_id,
        )
        order_context = _validate_order_context(order_context, root_spec=root_spec)
        cached[order_id] = order_context

    terms = _terms_from_order(order["terms"])
    lot_quantity = lot["quantity"]
    symbol = f"{instrument_id.split('.')[2]}.{instrument_id.split('.')[1]}"
    if (
        type(terms) is not OrderTerms
        or terms.side != "BUY"
        or terms.instrument_id != instrument_id
        or terms.quantity < lot_quantity
        or terms.policy_id != order_context.execution_policy.policy_id
        or terms.calendar_id != order_context.calendar_id
        or symbol not in order_context.scope.symbols
        or order_context.calendar_id not in ledger.calendars
        or lot["sellable_date"] not in order_context.trading_days
    ):
        raise _refuse("DAILY_SCOPE_HELD_EXIT_ORIGIN_ORDER_MISMATCH", order_id)

    return DailyScopeHeldExitLot(
        lot_id=lot["order_id"],
        instrument_id=instrument_id,
        quantity=lot_quantity,
        sellable_date=lot["sellable_date"],
        originating_order_id=order_id,
        originating_fill_number=fill_number,
        originating_fill_quantity=fill_quantity,
        originating_terms=terms,
        order_context=order_context,
    )


def resolve_daily_scope_held_exit_contexts(
    *, ledger, scheduler, snapshot_store, root_spec, reading,
) -> DailyScopeHeldExitContext:
    """Select original BUY contracts for positive lots outside today's scope.

    Every excluded lot is resolved independently from its persisted ``order_id``.
    Any missing or conflicting origin refuses the whole selection; it is never
    converted to an empty-lots result.
    """
    lease = _validate_owners(
        ledger=ledger,
        scheduler=scheduler,
        snapshot_store=snapshot_store,
        reading=reading,
    )
    with lease.operation():
        lease.assert_owner()
        before = ledger.snapshot()
        before_version, before_digest = _snapshot_facts(before)
        before_head = _scheduler_head(scheduler)

        account_context = resolve_daily_scope_account_context(
            ledger=ledger,
            scheduler=scheduler,
            snapshot_store=snapshot_store,
            root_spec=root_spec,
            reading=reading,
        )
        account_context = _validate_account_context(
            account_context,
            reading=reading,
            root_spec=root_spec,
            ledger_version=before_version,
            ledger_digest=before_digest,
            scheduler_head=before_head,
        )

        held = _held_lots(before)
        held_instrument_ids = {
            lot["instrument_id"] for lot, _symbol in held
        }
        if held_instrument_ids != set(account_context.held_instrument_ids):
            raise _refuse("DAILY_SCOPE_HELD_EXIT_HOLDINGS_MISMATCH")

        current_symbols = set(account_context.scope.symbols)
        selected = []
        cached_contexts = {}
        for lot, symbol in held:
            if symbol in current_symbols:
                continue
            order_id, order, fill_number, fill_quantity = _originating_order(before, lot)
            selected.append(_lot_context(
                ledger=ledger,
                scheduler=scheduler,
                snapshot_store=snapshot_store,
                root_spec=root_spec,
                lot=lot,
                order_id=order_id,
                order=order,
                fill_number=fill_number,
                fill_quantity=fill_quantity,
                instrument_id=lot["instrument_id"],
                cached=cached_contexts,
            ))

        after = ledger.snapshot()
        after_version, after_digest = _snapshot_facts(after)
        after_head = _scheduler_head(scheduler)
        if (
            after_version != before_version
            or after_digest != before_digest
            or after_head != before_head
        ):
            raise _refuse("DAILY_SCOPE_HELD_EXIT_EVIDENCE_CHANGED")

        return DailyScopeHeldExitContext(
            account_context=account_context,
            lots=tuple(selected),
            ledger_version=before_version,
            ledger_state_digest=before_digest,
            scheduler_head=before_head,
        )


__all__ = [
    "DailyScopeHeldExitContext",
    "DailyScopeHeldExitContextError",
    "DailyScopeHeldExitLot",
    "resolve_daily_scope_held_exit_contexts",
]
