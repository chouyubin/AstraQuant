"""Explicit SELL-only daily execution versions for held positions.

This module builds and parses immutable policy data. It does not prove input
provenance, approve risk, verify a calendar, grant Source rights, or register a
policy with an account owner.
"""
from __future__ import annotations

from dataclasses import replace
import hashlib
import json
import re

from aq_next.execution.lot_rules import (
    A_SHARE_QUANTITY_CONTRACT, board_lot_for, quantity_rule_for,
)
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING, ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_DAILY_OPEN_CLOSEOUT, PAPER_DAILY_OPEN_PARTIAL_FILL,
    PAPER_DAILY_VOLUME_PARTICIPATION, LedgerError, canonical,
    canonical_instrument_identity, daily_open_capability,
    daily_open_closeout_block, daily_open_timing_block, instant,
)


DAILY_HELD_EXIT_SCHEMA_ID = "AQN-DAILY-HELD-EXIT-ONLY/1"
DAILY_HELD_EXIT_IMPLEMENTATION = "paper-default-policy/11"
_REFERENCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:@/+\-]{0,255}\Z")
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_EXIT_FIELDS = {
    "schema_id", "side_policy", "held_instrument_ids", "sell_instrument_ids",
    "risk_policy_id", "risk_policy_digest", "risk_policy_known_at",
    "calendar_id", "calendar_digest", "scope_id", "configuration_id",
}


def _fail(code="DAILY_HELD_EXIT_CONTRACT_INVALID"):
    raise LedgerError(code)


def _reference(value, *, digest=False):
    if type(value) is not str:
        _fail()
    if digest:
        if _SHA256.fullmatch(value) is None:
            _fail()
    elif _REFERENCE.fullmatch(value) is None:
        _fail()
    return value


def _identity(value):
    if type(value) is not str:
        _fail()
    normalized = canonical_instrument_identity(value)
    if (normalized != value
            or re.fullmatch(r"CN\.(?:SH|SZ|BJ)\.\d{6}", value) is None):
        _fail()
    return value


def _identity_list(value, *, nonempty=True):
    if (type(value) is not list or (nonempty and not value)
            or len(value) > 10000):
        _fail()
    checked = [_identity(item) for item in value]
    if checked != sorted(set(checked)):
        _fail()
    return checked


def daily_held_exit_capability(manifest: dict) -> dict:
    """Validate the exact /11 exit marker; values here are references only."""
    if (type(manifest) is not dict
            or manifest.get("implementation") != DAILY_HELD_EXIT_IMPLEMENTATION
            or "daily_open_simulation" not in manifest):
        _fail()
    block = manifest.get("daily_held_exit_only")
    if (type(block) is not dict or set(block) != _EXIT_FIELDS
            or block.get("schema_id") != DAILY_HELD_EXIT_SCHEMA_ID
            or block.get("side_policy") != "SELL_ONLY"):
        _fail()
    held = _identity_list(block.get("held_instrument_ids"))
    sell = _identity_list(block.get("sell_instrument_ids"))
    if not set(held).issubset(sell):
        _fail()
    rules = manifest.get("rules")
    # dataclasses.asdict preserves tuples in the in-memory manifest; the cold
    # JSON parser supplies lists. Both represent the same strict rule sequence.
    if type(rules) not in {list, tuple} or not rules:
        _fail()
    rule_ids = []
    for rule in rules:
        if type(rule) is not dict or type(rule.get("instrument_id")) is not str:
            _fail()
        rule_ids.append(_identity(rule["instrument_id"]))
    if sorted(set(rule_ids)) != sell or len(rule_ids) != len(set(rule_ids)):
        _fail()
    for name in ("risk_policy_id", "calendar_id", "scope_id", "configuration_id"):
        _reference(block.get(name))
    for name in ("risk_policy_digest", "calendar_digest"):
        _reference(block.get(name), digest=True)
    risk_known_at = block.get("risk_policy_known_at")
    if type(risk_known_at) is not str:
        _fail()
    try:
        instant(risk_known_at)
    except (TypeError, ValueError, LedgerError):
        _fail()
    return json.loads(canonical(block))


def _policy_exit_block(policy):
    try:
        value = json.loads(policy.daily_held_exit_json)
        if type(value) is not dict or canonical(value) != policy.daily_held_exit_json:
            _fail()
        return value
    except (AttributeError, TypeError, ValueError, json.JSONDecodeError) as exc:
        raise LedgerError("DAILY_HELD_EXIT_CONTRACT_INVALID") from exc


def daily_held_exit_manifest(policy):
    """Serialize an immutable /11 policy while retaining its /10 daily terms."""
    from aq_next.execution.daily_open_policy import _block, _financial_base
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy

    if type(policy) is not PaperDefaultPolicy or policy.daily_open_json is None:
        _fail()
    if (policy.minute_bar_source_provider_contract_ids is not None
            or policy.configured_minute_replay_provider_contract_id is not None
            or policy.phase_execution_json is not None):
        _fail()
    daily_block = _block(policy)
    exit_block = _policy_exit_block(policy)
    base = _financial_base(policy, allow_held_exit=True).manifest()
    manifest = {
        **base,
        "implementation": DAILY_HELD_EXIT_IMPLEMENTATION,
        "execution_timing": daily_open_timing_block(),
        "event_allocation": {"policy_id": DECLARED_CAPACITY_EVENT_ALLOCATION},
        "daily_open_simulation": daily_block,
        "simulation_closeout": daily_open_closeout_block(),
        "partial_fill": {
            "policy_id": PAPER_DAILY_OPEN_PARTIAL_FILL,
            "capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
            "participation_rate": daily_block["participation_rate"],
            "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        },
        "daily_held_exit_only": exit_block,
    }
    daily_held_exit_capability(manifest)
    return manifest


def daily_held_exit_from_manifest(manifest):
    """Strictly reconstruct the /11 extension using the original /5 parser."""
    try:
        from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

        daily_block = daily_open_capability(manifest)
        exit_block = daily_held_exit_capability(manifest)
        if daily_block is None:
            raise ValueError("missing daily contract")
        financial = dict(manifest)
        for field in (
            "daily_open_simulation", "simulation_closeout", "partial_fill",
            "daily_held_exit_only",
        ):
            financial.pop(field)
        financial["implementation"] = "paper-default-policy/5"
        financial["execution_timing"] = {
            "policy_id": INTRADAY_MARKET_EVENT_TIMING,
            "timezone": "Asia/Shanghai",
            "sessions": [
                {"start": "09:30:00", "end": "11:30:00"},
                {"start": "13:00:00", "end": "15:00:00"},
            ],
        }
        base = paper_default_policy_from_manifest(financial)
        rebuilt = replace(
            base,
            daily_open_json=canonical(daily_block),
            daily_held_exit_json=canonical(exit_block),
            partial_fill_policy_id=PAPER_DAILY_OPEN_PARTIAL_FILL,
            capacity_policy_id=PAPER_DAILY_VOLUME_PARTICIPATION,
            participation_rate=daily_block["participation_rate"],
            fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
            simulation_closeout_policy_id=PAPER_DAILY_OPEN_CLOSEOUT,
        )
        if canonical(rebuilt.manifest()) != canonical(manifest):
            raise ValueError("exit manifest differs from reconstructed contract")
        return rebuilt
    except (AttributeError, KeyError, TypeError, ValueError, ArithmeticError, RecursionError, LedgerError) as exc:
        raise LedgerError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID") from exc


def enforce_daily_held_exit_request(policy, *, instrument_id, side, calendar_id=None):
    """Apply the policy's intrinsic side and identity fence at every entry point."""
    manifest = policy.manifest()
    capability = daily_held_exit_capability(manifest)
    if side != "SELL":
        raise LedgerError("DAILY_HELD_EXIT_SELL_ONLY")
    if canonical_instrument_identity(instrument_id) not in capability["sell_instrument_ids"]:
        raise LedgerError("DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND")
    if calendar_id is not None and calendar_id != capability["calendar_id"]:
        raise LedgerError("DAILY_HELD_EXIT_CALENDAR_BINDING_MISMATCH")


def build_daily_held_exit_policy(
    *, original_daily_policy, current_risk_policy, held_instrument_ids,
    policy_id, calendar_id, calendar_digest, scope_id, configuration_id,
):
    """Build one immutable exit version for one original fee/quantity group.

    The original daily policy supplies all execution, fee, quantity and T+1
    contracts. The current policy supplies its risk data (price bounds, position
    lots and cash fraction); its financial profiles are not copied. Held symbols
    outside the current universe are added under those same current risk bounds.
    Approval, source qualification, calendar verification and account binding
    remain the caller's responsibility.
    """
    from aq_next.execution.paper_default_policy import (
        PaperDefaultPolicy, paper_default_policy_from_manifest,
    )

    if (type(original_daily_policy) is not PaperDefaultPolicy
            or type(current_risk_policy) is not PaperDefaultPolicy):
        _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")
    if (type(held_instrument_ids) is not tuple or not held_instrument_ids
            or len(held_instrument_ids) > 10000):
        _fail("DAILY_HELD_EXIT_INPUT_INVALID")
    if type(policy_id) is not str or _REFERENCE.fullmatch(policy_id) is None:
        _fail("DAILY_HELD_EXIT_INPUT_INVALID")
    if policy_id in {original_daily_policy.policy_id, current_risk_policy.policy_id}:
        _fail("DAILY_HELD_EXIT_INPUT_INVALID")
    _reference(calendar_id)
    _reference(calendar_digest, digest=True)
    _reference(scope_id)
    _reference(configuration_id)

    try:
        original_manifest = original_daily_policy.manifest()
        risk_manifest = current_risk_policy.manifest()
        if (original_manifest.get("implementation") != "paper-default-policy/10"
                or current_risk_policy.daily_held_exit_json is not None
                or canonical(paper_default_policy_from_manifest(
                    json.loads(canonical(original_manifest))
                ).manifest()) != canonical(original_manifest)
                or canonical(paper_default_policy_from_manifest(
                    json.loads(canonical(risk_manifest))
                ).manifest()) != canonical(risk_manifest)):
            raise ValueError("input policy is not a strict source policy")
    except Exception as exc:
        if isinstance(exc, LedgerError):
            raise LedgerError("DAILY_HELD_EXIT_INPUT_POLICY_INVALID") from exc
        raise LedgerError("DAILY_HELD_EXIT_INPUT_POLICY_INVALID") from exc

    if (original_daily_policy.quantity_contract_id != A_SHARE_QUANTITY_CONTRACT
            or type(original_daily_policy.max_order_quantity) is not int
            or current_risk_policy.quantity_contract_id != original_daily_policy.quantity_contract_id
            or current_risk_policy.max_order_quantity != original_daily_policy.max_order_quantity):
        _fail("DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED")
    if (original_daily_policy.partial_fill_policy_id != PAPER_DAILY_OPEN_PARTIAL_FILL
            or original_daily_policy.fee_policy_id != ORDER_CUMULATIVE_GROSS_FEE_DELTA
            or original_daily_policy.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
            or original_daily_policy.daily_held_exit_json is not None):
        _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")

    held = []
    for value in held_instrument_ids:
        if type(value) is not str:
            _fail("DAILY_HELD_EXIT_INPUT_INVALID")
        # Configuration aliases normalize to CN.<market>.<code>.
        identity = canonical_instrument_identity(value)
        if type(identity) is not str or not identity.startswith("CN."):
            _fail("DAILY_HELD_EXIT_INPUT_INVALID")
        try:
            board_lot_for(identity)
        except LedgerError as exc:
            raise LedgerError("DAILY_HELD_EXIT_INPUT_INVALID") from exc
        held.append(identity)
    if len(held) != len(set(held)):
        _fail("DAILY_HELD_EXIT_INPUT_INVALID")
    held = sorted(held)

    risk_rules = current_risk_policy.rules
    if not risk_rules:
        _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")
    lower, upper = risk_rules[0].lower, risk_rules[0].upper
    position_lots = None
    current_ids = []
    for rule in risk_rules:
        identity = canonical_instrument_identity(rule.instrument_id)
        try:
            lot = board_lot_for(identity).min_quantity
        except LedgerError as exc:
            raise LedgerError("DAILY_HELD_EXIT_INPUT_POLICY_INVALID") from exc
        if (rule.lower != lower or rule.upper != upper or rule.max_position <= 0
                or rule.max_position % lot):
            _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")
        lots = rule.max_position // lot
        if position_lots is None:
            position_lots = lots
        elif lots != position_lots:
            _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")
        current_ids.append(identity)
    if len(current_ids) != len(set(current_ids)):
        _fail("DAILY_HELD_EXIT_INPUT_POLICY_INVALID")

    combined_ids = sorted(set(current_ids) | set(held))
    quantity_date = instant(original_daily_policy.known_at).date().isoformat()
    exit_rules = []
    from aq_next.execution.finite_policy import SimulationRule

    for identity in combined_ids:
        lot = board_lot_for(identity).min_quantity
        quantity = quantity_rule_for(identity, quantity_date)
        maximum = min(original_daily_policy.max_order_quantity, quantity.maximum)
        if maximum < quantity.buy_minimum:
            _fail("DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED")
        exit_rules.append(SimulationRule(
            instrument_id=identity, lower=lower, upper=upper,
            buy_step=quantity.buy_step, max_quantity=maximum,
            max_position=lot * position_lots,
        ))

    risk_digest = hashlib.sha256(canonical(risk_manifest).encode("utf-8")).hexdigest()
    exit_block = {
        "schema_id": DAILY_HELD_EXIT_SCHEMA_ID,
        "side_policy": "SELL_ONLY",
        "held_instrument_ids": held,
        "sell_instrument_ids": combined_ids,
        "risk_policy_id": current_risk_policy.policy_id,
        "risk_policy_digest": risk_digest,
        "risk_policy_known_at": current_risk_policy.known_at,
        "calendar_id": calendar_id,
        "calendar_digest": calendar_digest,
        "scope_id": scope_id,
        "configuration_id": configuration_id,
    }
    policy = replace(
        original_daily_policy,
        policy_id=policy_id,
        rules=tuple(exit_rules),
        max_cash_fraction=current_risk_policy.max_cash_fraction,
        minimum_listing_calendar_months=current_risk_policy.minimum_listing_calendar_months,
        daily_held_exit_json=canonical(exit_block),
    )
    # Exercise the exact serializer now, without registering the result anywhere.
    policy.manifest()
    return policy
