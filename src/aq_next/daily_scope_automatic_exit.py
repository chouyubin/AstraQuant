"""Automatic daily review membership and exact held-exit selection.

Positive holdings and live orders are review obligations from the original
task read context, distinct from screened opportunities. A bounded deep-read
batch grants no Source, model or trading authority. Exit bindings are inert;
callers retain the original approval, Session, clock and financial gates.
"""
from __future__ import annotations

from dataclasses import dataclass


class DailyScopeAutomaticExitError(ValueError):
    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeResearchInstrumentSet:
    screened_symbols: tuple[str, ...]
    mandatory_symbols: tuple[str, ...]
    research_symbols: tuple[str, ...]


_MAX_DAILY_RESEARCH_SYMBOLS = 8


@dataclass(frozen=True)
class DailyScopeResearchBatch:
    """One deep-read batch; membership is not an execution capability."""

    screened_symbols: tuple[str, ...]
    pending_symbols: tuple[str, ...]
    held_symbols: tuple[str, ...]
    selected_mandatory_symbols: tuple[str, ...]
    deferred_mandatory_symbols: tuple[str, ...]
    selected_open_candidate_symbols: tuple[str, ...]
    deferred_open_candidate_symbols: tuple[str, ...]
    cycle_index: int
    rotation_offset: int
    limit: int

    @property
    def mandatory_symbols(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys((*self.pending_symbols, *self.held_symbols)))

    @property
    def open_candidate_symbols(self) -> tuple[str, ...]:
        return self.selected_open_candidate_symbols + self.deferred_open_candidate_symbols

    @property
    def research_symbols(self) -> tuple[str, ...]:
        return self.selected_mandatory_symbols + self.selected_open_candidate_symbols


def _market_symbol(instrument_id: object) -> str:
    from aq_next.persistence.ledger import canonical_instrument_identity

    identity = canonical_instrument_identity(instrument_id)
    if type(identity) is not str:
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")
    parts = identity.split(".")
    if (len(parts) != 3 or parts[0] != "CN"
            or parts[1] not in {"SH", "SZ", "BJ"}
            or len(parts[2]) != 6 or not parts[2].isdigit()):
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")
    return f"{parts[2]}.{parts[1]}"


def daily_scope_research_instruments(view, *, task, screened_symbols):
    """Append every positive holding/live-order identity without widening screening.

    ``screened_symbols`` must already be selected from the task's business
    universe. The active genuine RESEARCH_TASK view supplies the exact original
    read context and constrains every appended symbol.
    """
    from aq_next.daily_scope_research_reads import DailyScopeResearchReadContext

    context = getattr(view, "research_read_context", None)
    if (view is None or getattr(view, "purpose", None) != "RESEARCH_TASK"
            or getattr(view, "task", None) is not task
            or type(context) is not DailyScopeResearchReadContext
            or context.task_key != getattr(task, "task_key", None)
            or getattr(view, "spec", None) is None
            or tuple(getattr(view.spec, "symbols", ())) != context.business_symbols):
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")

    return daily_scope_research_instruments_from_context(
        context, business_symbols=context.business_symbols,
        screened_symbols=screened_symbols,
    )


def _validated_read_membership(context, *, business_symbols, screened_symbols):
    from aq_next.daily_scope_research_reads import DailyScopeResearchReadContext

    if (type(context) is not DailyScopeResearchReadContext
            or type(business_symbols) is not tuple
            or business_symbols != context.business_symbols
            or type(screened_symbols) is not tuple
            or any(type(item) is not str for item in screened_symbols)):
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")

    from aq_next.execution.paper_default_policy import instrument_key

    try:
        if len(set(screened_symbols)) != len(screened_symbols):
            raise ValueError
        business_keys = {instrument_key(item) for item in context.business_symbols}
        screened_keys = {instrument_key(item) for item in screened_symbols}
        if not business_keys or not screened_keys.issubset(business_keys):
            raise ValueError
        held = {_market_symbol(item) for item in context.held_instrument_ids}
        pending = {
            _market_symbol(instrument_id)
            for _order_id, instrument_id in context.live_order_instruments
        }
        allowed = set(context.read_symbols)
        allowed_keys = {instrument_key(item) for item in allowed}
        # Validate the complete obligation set before choosing any window.
        if (not (held | pending).issubset(allowed)
                or not business_keys.issubset(allowed_keys)):
            raise ValueError
    except Exception as exc:
        if isinstance(exc, DailyScopeAutomaticExitError):
            raise
        raise DailyScopeAutomaticExitError(
            "DAILY_SCOPE_RESEARCH_READ_SET_INVALID",
        ) from exc

    return screened_keys, held, pending


def daily_scope_research_instruments_from_context(
    context, *, business_symbols, screened_symbols,
):
    """Pure legacy union over an original read-context identity; grants no access."""
    from aq_next.execution.paper_default_policy import instrument_key

    screened_keys, held, pending = _validated_read_membership(
        context, business_symbols=business_symbols, screened_symbols=screened_symbols,
    )
    mandatory = tuple(sorted(held | pending))
    research = screened_symbols + tuple(
        symbol for symbol in mandatory if instrument_key(symbol) not in screened_keys
    )
    if not research or len(set(research)) != len(research):
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")

    return DailyScopeResearchInstrumentSet(
        screened_symbols=screened_symbols,
        mandatory_symbols=mandatory,
        research_symbols=research,
    )


def select_daily_scope_research_batch(
    context, *, business_symbols, screened_symbols, cycle_index,
    limit=_MAX_DAILY_RESEARCH_SYMBOLS,
) -> DailyScopeResearchBatch:
    """Partition pinned book obligations and an already-screened deep-read set.

    Use the ordinal of the persisted slot in its original schedule manifest,
    not a process cursor or a clock. With a stable book and limit, any
    ceil(obligations / limit) consecutive slot ordinals cover every mandatory
    identity, even if pending orders alone fill a batch. Missing slots or a
    changed book do not establish coverage.

    Screened names may include obligations. Only the remainder are open
    candidates; even selected candidates grant no BUY, ADD, market rights or
    model authority. The caller must already have passed the original screen
    and source-owner checks, including for an exposure-only batch.
    """
    if (type(cycle_index) is not int or cycle_index < 0
            or type(limit) is not int or not 1 <= limit <= _MAX_DAILY_RESEARCH_SYMBOLS
            or type(screened_symbols) is not tuple
            or len(screened_symbols) > _MAX_DAILY_RESEARCH_SYMBOLS):
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")

    screened = tuple(dict.fromkeys(_market_symbol(item) for item in screened_symbols))
    _, held, pending = _validated_read_membership(
        context, business_symbols=business_symbols, screened_symbols=screened,
    )
    pending_symbols = tuple(sorted(pending))
    held_symbols = tuple(sorted(held))
    mandatory = pending_symbols + tuple(symbol for symbol in held_symbols if symbol not in pending)
    open_candidates = tuple(symbol for symbol in screened if symbol not in pending and symbol not in held)
    if not mandatory and not open_candidates:
        raise DailyScopeAutomaticExitError("DAILY_SCOPE_RESEARCH_READ_SET_INVALID")

    offset = 0
    if len(mandatory) > limit:
        offset = (cycle_index * limit) % len(mandatory)
        window = frozenset(
            mandatory[(offset + step) % len(mandatory)] for step in range(limit)
        )
        # Rotation decides membership. Keep the selected pending names ahead
        # of selected holding-only names regardless of wraparound.
        selected_mandatory = tuple(symbol for symbol in mandatory if symbol in window)
        deferred_mandatory = tuple(symbol for symbol in mandatory if symbol not in window)
    else:
        selected_mandatory, deferred_mandatory = mandatory, ()
    open_capacity = limit - len(selected_mandatory)
    return DailyScopeResearchBatch(
        screened_symbols=screened,
        pending_symbols=pending_symbols,
        held_symbols=held_symbols,
        selected_mandatory_symbols=selected_mandatory,
        deferred_mandatory_symbols=deferred_mandatory,
        selected_open_candidate_symbols=open_candidates[:open_capacity],
        deferred_open_candidate_symbols=open_candidates[open_capacity:],
        cycle_index=cycle_index, rotation_offset=offset, limit=limit,
    )


def select_daily_scope_automatic_exit_binding(
    selection, *, instrument_id, business_symbols, expected_binding=None,
):
    """Select the exact registered binding for an excluded positive holding.

    The original planned side is intentionally not rewritten here. A caller
    passes the returned /11 policy with the original intent; its intrinsic
    policy rejects BUY and permits only the bound SELL contract.
    """
    from aq_next.daily_scope_exit_archive import DailyHeldExitBinding
    from aq_next.daily_scope_exit_selection import DailyScopeHeldExitSelection
    from aq_next.execution.coordinator import manual_daily_scope_exit_binding
    from aq_next.execution.paper_default_policy import instrument_key
    from aq_next.persistence.ledger import LedgerError

    if (type(selection) is not DailyScopeHeldExitSelection
            or type(business_symbols) is not tuple
            or type(instrument_id) is not str):
        raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_INVALID")
    try:
        target = instrument_key(instrument_id)
        members = {instrument_key(item) for item in business_symbols}
    except Exception as exc:
        raise LedgerError("DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND") from exc
    if target in members:
        binding = None
    else:
        # This selector proves a current positive lot and exact group origin.
        # The original intent's side is checked later by /11 itself.
        binding = manual_daily_scope_exit_binding(
            selection, instrument_id=instrument_id, side="SELL",
        )
    if expected_binding is not None:
        if (type(expected_binding) is not DailyHeldExitBinding
                or binding != expected_binding):
            raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
    return binding


__all__ = [
    "DailyScopeAutomaticExitError",
    "DailyScopeResearchBatch",
    "DailyScopeResearchInstrumentSet",
    "daily_scope_research_instruments",
    "daily_scope_research_instruments_from_context",
    "select_daily_scope_automatic_exit_binding",
    "select_daily_scope_research_batch",
]
