"""Read-only DATA scope for one durable daily research task.

The task's selected universe remains the BUY/business universe. This context
adds current positive holdings and nonterminal Ledger orders only to the data
read set. It creates no SOURCE, model, readiness or execution authority.
"""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import re

from aq_next.daily_scope_order import _typed_order, resolve_daily_scope_order_context
from aq_next.daily_scope_task import (
    DailyScopeTaskContext,
    resolve_daily_scope_task_context,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_scheduler import PaperScheduler, ScheduledPaperResearch
from aq_next.persistence.ledger import (
    TERMINAL,
    PaperLedgerStore,
    canonical,
    canonical_instrument_identity,
)
from aq_next.persistence.profile_lease import ProfileLease


_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}\Z")
_READ_SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)\Z")


class DailyScopeResearchReadError(ValueError):
    """Stable refusal for an incomplete or changed original read context."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeResearchReadContext:
    """Immutable original-task/book selection; carries no authority seal."""

    task_key: str
    schedule_id: str
    manifest_version: int
    manifest_digest: str
    scope_id: str
    daily_scope_binding_json: str | None
    root_configuration_digest: str
    business_symbols: tuple[str, ...]
    read_symbols: tuple[str, ...]
    held_instrument_ids: tuple[str, ...]
    live_order_instruments: tuple[tuple[str, str], ...]
    ledger_version: int
    ledger_state_digest: str
    scheduler_head: tuple
    task_clock_identity: tuple[str, str, str, str]

    def binding(self) -> dict[str, object]:
        """Return the common, public identity pinned by source/model bindings."""
        return {
            "schema_id": "AQN-PAPER-DAILY-RESEARCH-READS/1",
            "task_key": self.task_key,
            "schedule_id": self.schedule_id,
            "manifest_version": self.manifest_version,
            "manifest_digest": self.manifest_digest,
            "scope_id": self.scope_id,
            "daily_scope_binding_json": self.daily_scope_binding_json,
            "root_configuration_digest": self.root_configuration_digest,
            "business_symbols": list(self.business_symbols),
            "read_symbols": list(self.read_symbols),
            "held_instrument_ids": list(self.held_instrument_ids),
            "live_order_instruments": [
                {"order_id": order_id, "instrument_id": instrument_id}
                for order_id, instrument_id in self.live_order_instruments
            ],
            "ledger_version": self.ledger_version,
            "ledger_state_digest": self.ledger_state_digest,
            "scheduler_head": list(self.scheduler_head),
            # These are persisted Scheduler identity strings, not a fabricated
            # ClockReading. The original callback retains its live clock fence.
            "task_clock_identity": list(self.task_clock_identity),
        }


def _reject(code: str) -> None:
    raise DailyScopeResearchReadError(code)


def _market_symbol(instrument_id: object, *, code: str) -> str:
    canonical_id = canonical_instrument_identity(instrument_id)
    if type(canonical_id) is not str or _INSTRUMENT_ID.fullmatch(canonical_id) is None:
        _reject(code)
    _prefix, exchange, digits = canonical_id.split(".")
    return f"{digits}.{exchange}"


def resolve_daily_scope_research_read_context(
    *, scheduler, ledger, snapshot_store, root_spec, task,
) -> DailyScopeResearchReadContext:
    """Resolve exact task DATA reads from original Scheduler/Ledger/Store owners.

    The durable task is resolved through the original task selector on both
    sides of the book read. Each nonterminal order is checked through the
    original typed-order and frozen-order scope selectors. Historical task
    clock strings remain identity data; they never stand in for current time.
    """
    if (
        type(scheduler) is not PaperScheduler
        or type(ledger) is not PaperLedgerStore
        or type(snapshot_store) is not SnapshotStore
        or type(ledger.profile_lease) is not ProfileLease
        or scheduler._profile_lease is not ledger.profile_lease
        or snapshot_store._profile_lease is not ledger.profile_lease
    ):
        _reject("DAILY_SCOPE_RESEARCH_READ_OWNER_INVALID")
    if type(task) is not ScheduledPaperResearch:
        _reject("DAILY_SCOPE_RESEARCH_READ_TASK_INVALID")
    try:
        account_id = root_spec.account_id
        root_configuration_digest = root_spec.account_configuration_digest
        if (type(account_id) is not str or not account_id
                or type(root_configuration_digest) is not str
                or not root_configuration_digest):
            raise ValueError
        lease = ledger.profile_lease
        with lease.operation():
            lease.assert_owner()
            before = ledger.snapshot()
            if before.get("account_id") != account_id:
                _reject("DAILY_SCOPE_RESEARCH_READ_ACCOUNT_MISMATCH")
            before_json = canonical(before)
            verified = scheduler._read_verified()
            head = verified["head"]
            if type(head) not in (tuple, list):
                _reject("DAILY_SCOPE_RESEARCH_READ_SCHEDULER_INVALID")
            head = tuple(head)
            task_context = resolve_daily_scope_task_context(
                scheduler=scheduler, ledger=ledger, snapshot_store=snapshot_store,
                root_spec=root_spec, task=task,
            )
            if (type(task_context) is not DailyScopeTaskContext
                    or task_context.task_key != task.task_key
                    or task_context.root_configuration_digest != root_configuration_digest
                    or task_context.schedule.schedule_id != task.schedule_id
                    or task_context.schedule.version != task.manifest_version
                    or task_context.scope.symbols is None):
                _reject("DAILY_SCOPE_RESEARCH_READ_TASK_SCOPE_INVALID")

            held: set[str] = set()
            lots = before.get("lots")
            if type(lots) is not list:
                _reject("DAILY_SCOPE_RESEARCH_READ_HOLDINGS_INVALID")
            for lot in lots:
                if (type(lot) is not dict or type(lot.get("quantity")) is not int
                        or lot["quantity"] < 0):
                    _reject("DAILY_SCOPE_RESEARCH_READ_HOLDINGS_INVALID")
                if lot["quantity"] > 0:
                    instrument = canonical_instrument_identity(lot.get("instrument_id"))
                    if type(instrument) is not str or _INSTRUMENT_ID.fullmatch(instrument) is None:
                        _reject("DAILY_SCOPE_RESEARCH_READ_HOLDINGS_INVALID")
                    held.add(instrument)

            orders = before.get("orders")
            if type(orders) is not dict or type(TERMINAL) is not set:
                _reject("DAILY_SCOPE_RESEARCH_READ_ORDERS_INVALID")
            live_order_instruments: list[tuple[str, str]] = []
            for order_id, order in orders.items():
                if type(order_id) is not str or not order_id or type(order) is not dict:
                    _reject("DAILY_SCOPE_RESEARCH_READ_ORDERS_INVALID")
                state = order.get("state")
                if type(state) is not str:
                    _reject("DAILY_SCOPE_RESEARCH_READ_ORDERS_INVALID")
                if state in TERMINAL:
                    continue
                _typed, terms = _typed_order(before, order_id)
                order_context = resolve_daily_scope_order_context(
                    ledger=ledger, scheduler=scheduler, snapshot_store=snapshot_store,
                    root_spec=root_spec, order_id=order_id,
                )
                if (order_context.order_id != order_id
                        or order_context.root_configuration_digest != root_configuration_digest):
                    _reject("DAILY_SCOPE_RESEARCH_READ_ORDER_SCOPE_INVALID")
                instrument = canonical_instrument_identity(terms.instrument_id)
                if type(instrument) is not str or _INSTRUMENT_ID.fullmatch(instrument) is None:
                    _reject("DAILY_SCOPE_RESEARCH_READ_ORDER_INVALID")
                live_order_instruments.append((order_id, instrument))

            business_symbols = tuple(task_context.scope.symbols)
            if (not business_symbols
                    or any(type(symbol) is not str or _READ_SYMBOL.fullmatch(symbol) is None
                           for symbol in business_symbols)
                    or len(set(business_symbols)) != len(business_symbols)):
                _reject("DAILY_SCOPE_RESEARCH_READ_TASK_SCOPE_INVALID")
            required = set(business_symbols)
            required.update(_market_symbol(item, code="DAILY_SCOPE_RESEARCH_READ_HOLDINGS_INVALID")
                            for item in held)
            required.update(_market_symbol(item, code="DAILY_SCOPE_RESEARCH_READ_ORDER_INVALID")
                            for _order_id, item in live_order_instruments)
            read_symbols = tuple(sorted(required))
            if not read_symbols or any(_READ_SYMBOL.fullmatch(item) is None for item in read_symbols):
                _reject("DAILY_SCOPE_RESEARCH_READ_SCOPE_INVALID")

            after = ledger.snapshot()
            final_verified = scheduler._read_verified()
            final_task_context = resolve_daily_scope_task_context(
                scheduler=scheduler, ledger=ledger, snapshot_store=snapshot_store,
                root_spec=root_spec, task=task,
            )
            if (canonical(after) != before_json
                    or final_verified["head"] != head
                    or final_task_context != task_context):
                _reject("DAILY_SCOPE_RESEARCH_READ_CHANGED")
            if type(before.get("version")) is not int or before["version"] < 0:
                _reject("DAILY_SCOPE_RESEARCH_READ_LEDGER_INVALID")
            book_digest = hashlib.sha256(before_json.encode("utf-8")).hexdigest()
            return DailyScopeResearchReadContext(
                task_key=task.task_key,
                schedule_id=task.schedule_id,
                manifest_version=task.manifest_version,
                manifest_digest=task.manifest_digest,
                scope_id=task_context.scope.scope_id,
                daily_scope_binding_json=task.daily_scope_binding_json,
                root_configuration_digest=root_configuration_digest,
                business_symbols=business_symbols,
                read_symbols=read_symbols,
                held_instrument_ids=tuple(sorted(held)),
                live_order_instruments=tuple(sorted(live_order_instruments)),
                ledger_version=before["version"],
                ledger_state_digest=book_digest,
                scheduler_head=head,
                task_clock_identity=(
                    task.scheduled_for, task.clock_lower, task.clock_upper, task.clock_origin,
                ),
            )
    except DailyScopeResearchReadError:
        raise
    except Exception as exc:
        code = getattr(exc, "code", None)
        _reject(code if type(code) is str else "DAILY_SCOPE_RESEARCH_READ_INVALID")


def assert_daily_scope_research_read_context_current(
    *, scheduler, ledger, snapshot_store, root_spec, task, context,
) -> DailyScopeResearchReadContext:
    """Re-resolve the original owners and refuse any changed pinned identity."""
    if type(context) is not DailyScopeResearchReadContext:
        _reject("DAILY_SCOPE_RESEARCH_READ_CONTEXT_INVALID")
    current = resolve_daily_scope_research_read_context(
        scheduler=scheduler, ledger=ledger, snapshot_store=snapshot_store,
        root_spec=root_spec, task=task,
    )
    if current != context:
        _reject("DAILY_SCOPE_RESEARCH_READ_CHANGED")
    return current


__all__ = [
    "DailyScopeResearchReadContext",
    "DailyScopeResearchReadError",
    "assert_daily_scope_research_read_context_current",
    "resolve_daily_scope_research_read_context",
]
