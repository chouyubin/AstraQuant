"""D-034 dual time domain for daily historical Paper replay.

Market cutoff, decision, session and opening stay on the historical timeline.
Wall readings stay on the original ledger clock and are never manufactured
from a historical date. This module grants no source, model or execution right.
"""
from __future__ import annotations

DAILY_REPLAY_DUAL_TIME_CONTRACT = "AQN-PAPER-DAILY-REPLAY-DUAL-TIME/1"


def is_daily_replay_dual_time(contract_id: object) -> bool:
    return contract_id == DAILY_REPLAY_DUAL_TIME_CONTRACT


def cancel_market_cursor(contract_id, *, explicit=None, bound=None):
    """Choose the historical cursor for a dual-time cancellation.

    Live orders stay on the original ledger clock. A dual-time order does not
    borrow that wall clock; a missing cursor stays missing for the ledger.
    """
    if not is_daily_replay_dual_time(contract_id):
        return None
    return explicit if explicit is not None else bound


def acceptance_market_time(terms, accepted_at):
    """Compare market windows without rewriting the actual durable acceptance."""
    from aq_next.persistence.ledger import LedgerError, instant

    accepted = instant(accepted_at)
    if not is_daily_replay_dual_time(terms.replay_clock_contract_id):
        return accepted
    decision = instant(terms.decision_at)
    if decision > accepted or accepted >= instant(terms.wall_valid_until):
        raise LedgerError("ACCEPTANCE_TIME_UNVERIFIED")
    return decision


def validate_confirmation_time(terms, confirmation_at, *, available_at, wall_lower=None):
    """D-035: confirmation cannot precede complete, evidenced daily facts."""
    from datetime import date
    from aq_next.execution.daily_data_time import daily_completion_datetime
    from aq_next.persistence.ledger import LedgerError, SHANGHAI, instant

    if not is_daily_replay_dual_time(terms.replay_clock_contract_id):
        if confirmation_at is not None:
            raise LedgerError("DAILY_REPLAY_CONFIRMATION_CURSOR_UNEXPECTED")
        return None
    if confirmation_at is None:
        raise LedgerError("DAILY_REPLAY_CONFIRMATION_CURSOR_REQUIRED")
    try:
        cursor = instant(confirmation_at)
        available = instant(available_at)
        complete = daily_completion_datetime(date.fromisoformat(terms.target_date), SHANGHAI)
        decision = instant(terms.decision_at)
    except (TypeError, ValueError, LedgerError) as exc:
        raise LedgerError("DAILY_REPLAY_CONFIRMATION_CURSOR_INVALID") from exc
    if cursor < max(complete, available, decision):
        raise LedgerError("DAILY_REPLAY_CONFIRMATION_CURSOR_TOO_EARLY")
    if wall_lower is not None and cursor > wall_lower:
        raise LedgerError("DAILY_REPLAY_CONFIRMATION_CURSOR_IN_FUTURE")
    return cursor
