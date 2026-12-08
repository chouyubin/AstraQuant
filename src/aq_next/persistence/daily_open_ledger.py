"""Pure daily Ledger projections; no network, grants, clock or account writes.

The original Ledger remains the only financial writer and audit authority.
Current source-owner and approval checks belong to its trusted runtime seam;
these functions validate immutable facts without manufacturing those rights.
"""
from datetime import datetime, time
from decimal import Decimal

from aq_next.execution.daily_open_simulation import (
    DailyOpenBar, daily_bar_fingerprint, daily_capacity_identity,
)
from aq_next.persistence.ledger import (
    PAPER_DAILY_OPEN_CLOSEOUT, PAPER_DAILY_OPEN_PARTIAL_FILL,
    SHANGHAI, LedgerError, _cancel_partial_remainder, _money_text,
    canonical_instrument_identity, instant,
)


def daily_bar_facts(evidence):
    """Retain actual lineage/time while giving the bar a separate daily shape."""
    try:
        bar = DailyOpenBar.from_payload(evidence["daily_bar"])
        opening = datetime.combine(datetime.fromisoformat(bar.trading_day).date(), time(9, 30), SHANGHAI)
        closing = opening.replace(hour=15, minute=0)
        complete_at = closing.replace(minute=5)
        if (bar.daily_bar_complete is not True or bar.received_at < complete_at
                or evidence.get("execution_mode") != "PAPER_SIMULATION"):
            raise ValueError("incomplete daily facts")
        return {
            "execution_mode": "PAPER_SIMULATION",
            "liquidity_basis": "PAPER_SIMULATED_DAILY_OPEN",
            "source_provider": bar.provider_contract_id,
            "source_quote_hash": bar.response_digest,
            "source_volume": bar.volume, "source_volume_unit": "SHARE",
            "bar_interval": "1d", "price_basis": "RAW",
            "bar_start": opening.isoformat(), "bar_end": closing.isoformat(),
            "occurred_at": opening.isoformat(), "price": _money_text(bar.open),
            "daily_bar": bar.as_dict(),
        }
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise LedgerError("PAPER_DAILY_BAR_EVIDENCE_INVALID") from exc


def daily_identity(instrument_id, target_date, facts):
    try:
        bar = DailyOpenBar.from_payload(facts["daily_bar"])
        if (bar.instrument_id != canonical_instrument_identity(instrument_id)
                or bar.trading_day != target_date):
            raise ValueError("daily slot binding mismatch")
        return daily_capacity_identity(bar)
    except (KeyError, TypeError, ValueError) as exc:
        raise LedgerError("PAPER_DAILY_BAR_EVIDENCE_INVALID") from exc


def daily_facts_digest(facts):
    return daily_bar_fingerprint(DailyOpenBar.from_payload(facts["daily_bar"]))


def daily_shared_consumption(state, terms, identity, *, current_raw_facts):
    """One daily pool across orders, source aliases and numeric text variants."""
    digest = daily_facts_digest(current_raw_facts)
    consumed, claims = 0, []
    for previous in state["orders"].values():
        prior_terms = previous.get("terms", {})
        if (prior_terms.get("fill_policy_id") != PAPER_DAILY_OPEN_PARTIAL_FILL
                or canonical_instrument_identity(prior_terms.get("instrument_id"))
                    != canonical_instrument_identity(terms.instrument_id)
                or prior_terms.get("target_date") != terms.target_date):
            continue
        progress = previous.get("fill_progress")
        if type(progress) is not dict:
            raise LedgerError("PARTIAL_FILL_PROGRESS_INVALID")
        for observation in progress["event_observations"]:
            facts = daily_bar_facts(observation["raw_facts"])
            if daily_identity(terms.instrument_id, terms.target_date, facts) != identity:
                continue
            if observation["raw_facts_digest"] != digest:
                raise LedgerError("EVENT_REFERENCE_EVIDENCE_CONFLICT")
            claims.extend(binding["simulation_quantity"] for binding in observation["bindings"])
            consumed += sum(
                fill["quantity"] for fill in progress["fills"]
                if fill["event_identity"] == identity
            )
    return consumed, claims


def close_daily_remainder(order, result):
    """D-012: the first complete target-day bar ends the remaining order."""
    progress = order["fill_progress"]
    _cancel_partial_remainder(order)
    state = (
        "FILLED" if progress["filled_quantity"] == order["terms"]["quantity"]
        else "EXPIRED_PARTIAL" if progress["filled_quantity"] else "EXPIRED_UNFILLED"
    )
    order.update(state=state, reserved_cash="0.00")
    result.update(
        filled_quantity=progress["filled_quantity"], remaining_quantity=0,
        cancelled_quantity=progress["cancelled_quantity"],
        simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
        closeout_reason="DAILY_COMPLETE_BAR_REMAINDER_CLOSED",
    )
    return state, result


def validate_daily_history(order, terms, manifest, evidence, receipt):
    """Cold semantic checks use the bound policy, never today's source grants."""
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    policy = paper_default_policy_from_manifest(manifest)
    policy.validate_event(terms, evidence)
    if evidence.get("kind") != "EVENT":
        # Absence/conflict retains commitments and cannot imply a financial fill.
        if receipt.get("state") not in {"AWAITING_EVIDENCE", "UNRESOLVED"}:
            raise LedgerError("PAPER_DAILY_HISTORY_INVALID")
        return
    facts = daily_bar_facts(evidence)
    from aq_next.execution.daily_replay_time import acceptance_market_time, validate_confirmation_time
    progress, result = receipt.get("fill_progress"), receipt.get("result")
    if type(progress) is not dict or type(result) is not dict:
        raise LedgerError("PAPER_DAILY_HISTORY_INVALID")
    validate_confirmation_time(
        terms, evidence.get("replay_confirmation_at"), available_at=evidence["available_at"],
        wall_lower=instant(result["confirmed_at"]),
    )
    quantity = result.get("fill_quantity")
    filled, cancelled = progress.get("filled_quantity"), progress.get("cancelled_quantity")
    expected_state = (
        "FILLED" if filled == terms.quantity else "EXPIRED_PARTIAL" if filled else "EXPIRED_UNFILLED"
    )
    price_allowed = (
        Decimal(facts["price"]) <= Decimal(terms.limit_price) if terms.side == "BUY"
        else Decimal(facts["price"]) >= Decimal(terms.limit_price)
    )
    if (type(quantity) is not int or quantity < 0 or quantity != filled
            or type(cancelled) is not int or cancelled != terms.quantity - filled
            or receipt.get("state") != expected_state or progress.get("remaining_quantity") != 0
            or result.get("remaining_quantity") != 0 or result.get("filled_quantity") != filled
            or result.get("cancelled_quantity") != cancelled
            or result.get("evidence") != evidence
            or result.get("event_identity") != daily_identity(terms.instrument_id, terms.target_date, facts)
            or result.get("raw_facts_digest") != daily_facts_digest(facts)
            or result.get("closeout_reason") != "DAILY_COMPLETE_BAR_REMAINDER_CLOSED"
            or result.get("simulation_closeout_policy_id") != PAPER_DAILY_OPEN_CLOSEOUT
            or quantity > 0 and not price_allowed
            or instant(result["confirmed_at"]) < instant(evidence["available_at"])
            or acceptance_market_time(terms, order["accepted_at"]) >= instant(facts["occurred_at"])):
        raise LedgerError("PAPER_DAILY_HISTORY_INVALID")
    if quantity == 0:
        expected_reason = (
            "LIMIT_PRICE_NOT_MET" if not price_allowed
            else "SIMULATION_CAPACITY_ZERO" if evidence["simulation_quantity"] == 0
            else "BAR_CAPACITY_EXHAUSTED"
        )
        if (result.get("reason") != expected_reason or result.get("gross") != "0.00"
                or result.get("fees") != "0.00" or progress.get("fills") != []):
            raise LedgerError("PAPER_DAILY_HISTORY_INVALID")
