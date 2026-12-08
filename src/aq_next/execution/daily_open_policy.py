"""Dated daily-open policy over the original resource and fee calculators.

The mode contract selects data identities; it never issues source, model or
execution authority. Ledger/source-owner integration supplies those separately.
Legacy policies keep their own manifests and event validation paths.
"""
from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, time
from decimal import Decimal
import hashlib
import json

from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.persistence.ledger import (
    DAILY_NEXT_OPEN_TIMING, DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING, ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_DAILY_BAR_SOURCE_CONTRACT_ID, PAPER_DAILY_OPEN_CLOSEOUT,
    PAPER_DAILY_OPEN_PARTIAL_FILL, PAPER_DAILY_VOLUME_PARTICIPATION,
    LedgerError, OrderTerms, SHANGHAI, _floor_participation_capacity, canonical,
    canonical_instrument_identity, daily_open_capability, daily_open_closeout_block,
    daily_open_manifest_block, daily_open_timing_block, instant, money,
)


def _block(policy):
    try:
        value = json.loads(policy.daily_open_json)
        checked = daily_open_capability({
            "implementation": "paper-default-policy/10", "daily_open_simulation": value,
        })
        if canonical(checked) != policy.daily_open_json:
            raise ValueError("noncanonical daily contract")
        return checked
    except (AttributeError, TypeError, ValueError) as exc:
        raise LedgerError("PAPER_DAILY_POLICY_INVALID") from exc


def _financial_base(policy, *, allow_held_exit=False):
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    block = _block(policy)
    if (type(policy) is not PaperDefaultPolicy
            or (policy.daily_held_exit_json is not None and not allow_held_exit)
            or policy.quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
            or policy.partial_fill_policy_id != PAPER_DAILY_OPEN_PARTIAL_FILL
            or policy.capacity_policy_id != PAPER_DAILY_VOLUME_PARTICIPATION
            or policy.participation_rate != block["participation_rate"]
            or policy.fee_policy_id != ORDER_CUMULATIVE_GROSS_FEE_DELTA
            or policy.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
            or policy.minute_bar_source_provider_contract_ids is not None
            or policy.configured_minute_replay_provider_contract_id is not None
            or policy.phase_execution_json is not None
            or policy.selected_closeout_policy_present):
        raise LedgerError("PAPER_DAILY_POLICY_INVALID")
    return replace(
        policy, daily_open_json=None, daily_held_exit_json=None, partial_fill_policy_id=None,
        capacity_policy_id=None, participation_rate=None, fee_policy_id=None,
        simulation_closeout_policy_id=None,
    )


def daily_policy_manifest(policy):
    base = _financial_base(policy).manifest()
    block = _block(policy)
    return {
        **base,
        "implementation": "paper-default-policy/10",
        "execution_timing": daily_open_timing_block(),
        "event_allocation": {"policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION},
        "daily_open_simulation": block,
        "simulation_closeout": daily_open_closeout_block(),
        "partial_fill": {
            "policy_id": PAPER_DAILY_OPEN_PARTIAL_FILL,
            "capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
            "participation_rate": block["participation_rate"],
            "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        },
    }


def daily_policy_from_config(
    *, policy_id: str, known_at: str, instruments: tuple[str, ...],
    participation_rate: str, daily_bar_source_provider_contract_ids: tuple[str, ...],
    max_order_quantity: int, lower: str = "0.01", upper: str = "100000.00",
    max_position_lots: int = 1, max_cash_fraction: str = "0.20",
    minimum_listing_calendar_months: int | None = None,
):
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    block = daily_open_manifest_block(
        participation_rate=participation_rate,
        source_provider_contract_ids=daily_bar_source_provider_contract_ids,
    )
    base = paper_default_policy_from_config(
        policy_id=policy_id, known_at=known_at, instruments=instruments,
        lower=lower, upper=upper, max_position_lots=max_position_lots,
        max_cash_fraction=max_cash_fraction,
        minimum_listing_calendar_months=minimum_listing_calendar_months,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=max_order_quantity,
    )
    return replace(
        base, daily_open_json=canonical(block),
        partial_fill_policy_id=PAPER_DAILY_OPEN_PARTIAL_FILL,
        capacity_policy_id=PAPER_DAILY_VOLUME_PARTICIPATION,
        participation_rate=participation_rate,
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
    )


def daily_policy_from_manifest(manifest):
    from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
    try:
        block = daily_open_capability(manifest)
        if block is None:
            raise ValueError("missing daily contract")
        # Reuse the original strict quantity/risk/fee/rule reconstruction. The
        # temporary /5 body validates financial parameters only; no data event,
        # accepted order, or persisted daily identity is relabelled.
        financial = dict(manifest)
        for field in ("daily_open_simulation", "simulation_closeout", "partial_fill"):
            financial.pop(field)
        financial["implementation"] = "paper-default-policy/5"
        financial["execution_timing"] = {
            "policy_id": INTRADAY_MARKET_EVENT_TIMING, "timezone": "Asia/Shanghai",
            "sessions": [{"start": "09:30:00", "end": "11:30:00"},
                         {"start": "13:00:00", "end": "15:00:00"}],
        }
        base = paper_default_policy_from_manifest(financial)
        rebuilt = replace(
            base, daily_open_json=canonical(block),
            partial_fill_policy_id=PAPER_DAILY_OPEN_PARTIAL_FILL,
            capacity_policy_id=PAPER_DAILY_VOLUME_PARTICIPATION,
            participation_rate=block["participation_rate"],
            fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
            simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
        )
        if canonical(rebuilt.manifest()) != canonical(manifest):
            raise ValueError("daily manifest differs from reconstructed contract")
        return rebuilt
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, RecursionError) as exc:
        raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID") from exc


def daily_order_window(*, trading_days, knowledge_cutoff, decision_at, target_date):
    """Project a calendar-bound window; this performs no order admission.

    The market input day is the most recent completed trading day at cutoff,
    which remains distinct from the wall-clock date of a weekend or pre-open
    research decision. A missing calendar tail is unknown, never day + 1.
    """
    from aq_next.execution.daily_open_simulation import next_daily_trading_day
    try:
        cutoff, decision = instant(knowledge_cutoff), instant(decision_at)
        target = date.fromisoformat(target_date)
        if (type(trading_days) is not tuple or not trading_days
                or type(target_date) is not str or target.isoformat() != target_date
                or cutoff > decision):
            raise ValueError("invalid daily window")
        completed = [
            day for day in trading_days
            if datetime.combine(date.fromisoformat(day), DAILY_COMPLETION_TIME, SHANGHAI) <= cutoff
        ]
        if not completed:
            raise ValueError("no completed market input day")
        research_day = completed[-1]
        earliest = next_daily_trading_day(research_day, trading_days)
        if target_date not in trading_days or target_date < earliest:
            raise ValueError("target precedes next trading day")
        start = datetime.combine(date.fromisoformat(research_day), DAILY_COMPLETION_TIME, SHANGHAI)
        opening = datetime.combine(target, time(9, 30), SHANGHAI)
        if not start <= cutoff <= decision < opening:
            raise ValueError("decision is outside the opening commitment window")
        return start, opening
    except (AttributeError, TypeError, ValueError, ArithmeticError) as exc:
        raise LedgerError("DAILY_ORDER_WINDOW_INVALID") from exc


def daily_target_trading_day(*, trading_days, knowledge_cutoff, decision_at):
    """Select the first future opening from the original calendar, never day+1."""
    decision = instant(decision_at)
    for day in trading_days:
        opening = datetime.combine(date.fromisoformat(day), time(9, 30), SHANGHAI)
        if opening <= decision:
            continue
        daily_order_window(
            trading_days=trading_days, knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at, target_date=day,
        )
        return day
    raise LedgerError("DAILY_CALENDAR_TAIL_MISSING")


def daily_order_terms(
    policy, *, instrument_id, side, quantity, target_date, decision_at,
    knowledge_cutoff, trading_days, calendar_id, strategy_id, limit_price,
):
    """Build the original terms type; approval, source and risk remain external."""
    _financial_base(policy, allow_held_exit=True)
    start, opening = daily_order_window(
        trading_days=trading_days, knowledge_cutoff=knowledge_cutoff,
        decision_at=decision_at, target_date=target_date,
    )
    if (type(calendar_id) is not str or not calendar_id
            or type(strategy_id) is not str or not strategy_id
            or type(limit_price) is not str or money(limit_price) <= 0):
        raise LedgerError("DAILY_ORDER_TERMS_INVALID")
    if policy.daily_held_exit_json is not None:
        from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request
        enforce_daily_held_exit_request(
            policy, instrument_id=instrument_id, side=side, calendar_id=calendar_id,
        )
    instrument = canonical_instrument_identity(instrument_id)
    policy.validate_quantity(
        instrument_id=instrument, side=side, quantity=quantity, target_date=target_date,
    )
    return OrderTerms(
        instrument_id=instrument, side=side, quantity=quantity,
        target_date=target_date, decision_at=decision_at, knowledge_cutoff=knowledge_cutoff,
        policy_id=policy.policy_id, calendar_id=calendar_id, strategy_id=strategy_id,
        limit_price=limit_price, expires_at=opening.isoformat(),
        timing_policy_id=DAILY_NEXT_OPEN_TIMING,
        market_session_start=start.isoformat(), market_session_end=opening.isoformat(),
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
        simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
        fill_policy_id=PAPER_DAILY_OPEN_PARTIAL_FILL,
    )


def validate_daily_bar(policy, evidence):
    """Check simulation facts only; the original Ledger still admits the owner."""
    from aq_next.execution.daily_open_simulation import DailyOpenBar
    block = _block(policy)
    if type(evidence) is not dict or type(evidence.get("daily_bar")) is not dict:
        raise LedgerError("PAPER_DAILY_BAR_EVIDENCE_INVALID")
    try:
        bar = DailyOpenBar.from_payload(evidence["daily_bar"])
        target = datetime.fromisoformat(bar.trading_day).date()
        occurred = datetime.combine(target, time(9, 30), SHANGHAI)
        complete = datetime.combine(target, DAILY_COMPLETION_TIME, SHANGHAI)
        capacity = _floor_participation_capacity(bar.volume, Decimal(policy.participation_rate))
        if (bar.daily_bar_complete is not True or bar.received_at < complete
                or evidence.get("kind") != "EVENT"
                or evidence.get("origin") != "OBSERVED_FREE"
                or evidence.get("execution_mode") != "PAPER_SIMULATION"
                or evidence.get("definition") != "PAPER_SIMULATED_DAILY_OPEN"
                or evidence.get("source_evidence_contract_id") != PAPER_DAILY_BAR_SOURCE_CONTRACT_ID
                or bar.provider_contract_id not in block["source_provider_contract_ids"]
                or evidence.get("source_provider_contract_id") != bar.provider_contract_id
                or evidence.get("timing_policy_id") != DAILY_NEXT_OPEN_TIMING
                or evidence.get("policy_id") != policy.policy_id
                or evidence.get("price_basis") != "RAW"
                or evidence.get("source_volume_unit") != "SHARE"
                or evidence.get("participation_rate") != policy.participation_rate
                or evidence.get("simulation_capacity_policy_id") != PAPER_DAILY_VOLUME_PARTICIPATION
                or evidence.get("simulation_closeout_policy_id") != PAPER_DAILY_OPEN_CLOSEOUT
                or type(evidence.get("simulation_quantity")) is not int
                or evidence["simulation_quantity"] != capacity
                or evidence.get("target_date") != bar.trading_day
                or evidence.get("instrument_id") != bar.instrument_id
                or instant(evidence["occurred_at"]) != occurred
                or instant(evidence["available_at"]) != bar.received_at
                or money(evidence["price"]) != money(bar.open)
                or evidence.get("fee_resolution") != "DETERMINED"
                or evidence.get("execution_policy_digest")
                    != hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest()):
            raise ValueError("daily evidence binding mismatch")
        return bar
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError) as exc:
        raise LedgerError("PAPER_DAILY_BAR_EVIDENCE_INVALID") from exc


def validate_daily_event(policy, terms, evidence):
    if type(evidence) is dict and evidence.get("kind") in {"MISSING", "CONFLICT"}:
        if (evidence.get("instrument_id") != canonical_instrument_identity(terms.instrument_id)
                or evidence.get("target_date") != terms.target_date
                or evidence.get("policy_id") != policy.policy_id
                or evidence.get("timing_policy_id") != DAILY_NEXT_OPEN_TIMING
                or evidence.get("execution_policy_digest")
                    != hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest()
                or evidence.get("origin") != "OBSERVED_FREE"):
            raise LedgerError("EVENT_BINDING_INVALID")
        instant(evidence.get("available_at"))
        return
    bar = validate_daily_bar(policy, evidence)
    from aq_next.execution.daily_replay_time import validate_confirmation_time
    validate_confirmation_time(
        terms, evidence.get("replay_confirmation_at"), available_at=evidence["available_at"],
    )
    opening = datetime.combine(datetime.fromisoformat(bar.trading_day).date(), time(9, 30), SHANGHAI)
    if (terms.timing_policy_id != DAILY_NEXT_OPEN_TIMING
            or terms.fill_policy_id != PAPER_DAILY_OPEN_PARTIAL_FILL
            or terms.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
            or canonical_instrument_identity(terms.instrument_id) != bar.instrument_id
            or terms.target_date != bar.trading_day
            or instant(terms.knowledge_cutoff) > instant(terms.decision_at)
            or instant(terms.decision_at) >= opening):
        raise LedgerError("EVENT_BINDING_INVALID")
    rule = policy.rule_for_instrument(terms.instrument_id)
    if not money(rule.lower) <= money(bar.open) <= money(rule.upper):
        raise LedgerError("PRICE_OUTSIDE_BOUND_RULE_DOMAIN")
