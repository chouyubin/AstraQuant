"""Durable, lot-bound planning for the Paper ``CLOSE_AVAILABLE`` command.

The batch is deliberately a coordinator of ordinary manual SELL commands.  It
does not write the ledger, invent a short position, or treat ACCEPTED as a
fill.  A persisted plan names the exact lots visible at its first read so a
retry can never absorb a later BUY of the same instrument.
"""
from __future__ import annotations

from decimal import Context, localcontext
import hashlib
import json
from typing import Any, Mapping

from aq_next.persistence.ledger import (
    OrderTerms, TERMINAL, canonical, canonical_instrument_identity, money,
    _apply_full_sell_lots, _apply_partial_sell_lots, _sell_lot_allocations,
)


class CloseAvailableError(RuntimeError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def child_command_key(batch_key: str, instrument_id: str, ordinal: int) -> str:
    digest = hashlib.sha256(
        f"{batch_key}\0{instrument_id}\0{ordinal}".encode("utf-8")
    ).hexdigest()
    return f"close-available:{digest}"


def ledger_command_key(command_key: str) -> str:
    return "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()


def _claimed_by_lot(state: Mapping[str, Any]) -> dict[str, int]:
    claimed: dict[str, int] = {}
    for order in state.get("orders", {}).values():
        if order.get("state") in TERMINAL or order.get("terms", {}).get("side") != "SELL":
            continue
        for allocation in order.get("lot_allocations", ()):
            lot_id = allocation.get("lot_id")
            quantity = allocation.get("quantity")
            if isinstance(lot_id, str) and type(quantity) is int and quantity > 0:
                claimed[lot_id] = claimed.get(lot_id, 0) + quantity
    return claimed


def _require_lot(lot: Mapping[str, Any]) -> tuple[str, str, int, str]:
    try:
        lot_id = lot["order_id"]
        instrument_id = lot["instrument_id"]
        quantity = lot["quantity"]
        sellable_date = lot["sellable_date"]
    except (KeyError, TypeError) as exc:
        raise CloseAvailableError("CLOSE_AVAILABLE_LEDGER_LOT_INVALID") from exc
    if (
        type(lot_id) is not str
        or not lot_id
        or type(instrument_id) is not str
        or not instrument_id
        or type(quantity) is not int
        or quantity < 0
        or type(sellable_date) is not str
        or not sellable_date
    ):
        raise CloseAvailableError("CLOSE_AVAILABLE_LEDGER_LOT_INVALID")
    return lot_id, instrument_id, quantity, sellable_date


def _sell_children_quantities(state, policy, instrument_id, available, target_date, cap):
    """Split the preview through the same board/tail validator as manual SELL."""
    if getattr(policy, "quantity_contract_id", None) is None:
        return [min(cap, available - offset) for offset in range(0, available, cap)], 0
    from aq_next.execution.coordinator import PaperCoordinator

    certified = policy.exchange_quantity_rule_for(instrument_id, target_date)
    canonical_identity = getattr(policy, "partial_fill_policy_id", None) is not None
    identity = canonical_instrument_identity if canonical_identity else lambda value: value
    held = sum(lot["quantity"] for lot in state["lots"]
               if identity(lot["instrument_id"]) == identity(instrument_id))
    projected = {**state, "orders": dict(state.get("orders", {}))}
    quantities = []
    remaining = available
    while remaining:
        maximum = min(remaining, cap)
        candidates = {maximum}
        if certified.board in {"SH_MAIN", "SZ_MAIN", "CHINEXT"}:
            candidates.add(maximum // 100 * 100)
            if held % 100:
                candidates.add(maximum - (maximum - held % 100) % 100)
        elif 0 < remaining - maximum < certified.sell_minimum and remaining >= 2 * certified.sell_minimum:
            candidates = {remaining - certified.sell_minimum}
        selected = None
        for quantity in sorted(candidates, reverse=True):
            if not 0 < quantity <= maximum:
                continue
            try:
                policy.validate_quantity(instrument_id=instrument_id, side="SELL", quantity=quantity,
                                         target_date=target_date)
                PaperCoordinator._validate_sell_lot_quantity(
                    projected, instrument_id=instrument_id, quantity=quantity,
                    target_date=target_date, canonical_identity=canonical_identity,
                )
            except Exception:
                continue
            selected = quantity
            break
        if selected is None:
            break
        projected["orders"][f"close-preview-child:{len(quantities)}"] = {
            "state": "ACCEPTED", "terms": {"instrument_id": instrument_id, "side": "SELL", "quantity": selected},
        }
        quantities.append(selected)
        remaining -= selected
    return quantities, remaining


def build_plan(
    *,
    command_key: str,
    state: Mapping[str, Any],
    target_date: str,
    policy: Any,
    policy_id: str,
    calendar_id: str,
    price_resolver: Any,
) -> dict[str, Any]:
    """Freeze one deterministic close plan from a single ledger snapshot."""
    if not isinstance(command_key, str) or not command_key:
        raise CloseAvailableError("CLOSE_AVAILABLE_COMMAND_KEY_INVALID")
    if state.get("origin") != "PAPER_DEFAULT":
        raise CloseAvailableError("CLOSE_AVAILABLE_PAPER_ACCOUNT_REQUIRED")
    if state.get("new_enabled") is not True:
        raise CloseAvailableError("CLOSE_AVAILABLE_PAUSED")
    if state.get("hard_lock") or state.get("timing_pending"):
        raise CloseAvailableError("CLOSE_AVAILABLE_RECOVERY_REQUIRED")

    claimed = _claimed_by_lot(state)
    canonical_identity = getattr(policy, "partial_fill_policy_id", None) is not None
    grouped: dict[str, list[Mapping[str, Any]]] = {}
    seen_lot_ids: set[str] = set()
    lot_positions: dict[str, int] = {}
    for position_index, lot in enumerate(state.get("lots", ())):
        lot_id, instrument_id, quantity, _sellable_date = _require_lot(lot)
        if lot_id in seen_lot_ids:
            raise CloseAvailableError("CLOSE_AVAILABLE_LEDGER_LOT_INVALID")
        seen_lot_ids.add(lot_id)
        if quantity == 0:
            continue
        lot_positions[lot_id] = position_index
        symbol = canonical_instrument_identity(instrument_id) if canonical_identity else instrument_id
        grouped.setdefault(symbol, []).append(lot)

    items: list[dict[str, Any]] = []
    for instrument_id in sorted(grouped):
        lots = grouped[instrument_id]
        t1 = sum(lot["quantity"] for lot in lots if lot["sellable_date"] > target_date)
        initial_lots: list[dict[str, Any]] = []
        reserved = 0
        available = 0
        for lot in lots:
            lot_id = lot["order_id"]
            lot_reserved = min(lot["quantity"], claimed.get(lot_id, 0))
            if claimed.get(lot_id, 0) > lot["quantity"]:
                raise CloseAvailableError("CLOSE_AVAILABLE_LEDGER_LOT_INVALID")
            lot_available = (
                lot["quantity"] - lot_reserved
                if lot["sellable_date"] <= target_date
                else 0
            )
            if lot["sellable_date"] <= target_date:
                reserved += lot_reserved
                available += lot_available
            initial_lots.append(
                {
                    "lot_id": lot_id,
                    "position_index": lot_positions[lot_id],
                    "instrument_id": lot["instrument_id"],
                    "quantity": lot["quantity"],
                    "reserved_quantity": lot_reserved,
                    "available_quantity": lot_available,
                    "sellable_date": lot["sellable_date"],
                }
            )

        reasons: list[str] = []
        if t1:
            reasons.append("T1_NOT_SELLABLE")
        if reserved:
            reasons.append("RESERVED_BY_PENDING_SELL")
        children: list[dict[str, Any]] = []
        quote: str | None = None
        if available:
            try:
                rule = policy.rule_for_instrument(instrument_id)
                if not callable(price_resolver):
                    raise CloseAvailableError("CLOSE_AVAILABLE_QUOTE_UNAVAILABLE")
                try:
                    resolved_quote = price_resolver(instrument_id, target_date, "SELL")
                    quote = format(money(resolved_quote), "f")
                except Exception as exc:
                    raise CloseAvailableError(
                        "CLOSE_AVAILABLE_QUOTE_UNAVAILABLE"
                    ) from exc
                if money(quote) < money(rule.lower) or money(quote) > money(rule.upper):
                    raise CloseAvailableError("CLOSE_AVAILABLE_QUOTE_OUTSIDE_POLICY")
                if type(rule.max_quantity) is not int or rule.max_quantity <= 0:
                    raise CloseAvailableError("CLOSE_AVAILABLE_POLICY_INVALID")
                quantities, constrained = _sell_children_quantities(
                    state, policy, instrument_id, available, target_date, rule.max_quantity,
                )
                if constrained:
                    reasons.append("SELL_LOT_CONSTRAINT")
                for ordinal, quantity in enumerate(quantities):
                    children.append(
                        {
                            "ordinal": ordinal,
                            "command_key": child_command_key(command_key, instrument_id, ordinal),
                            "quantity": quantity,
                            "limit_price": quote,
                        }
                    )
            except Exception as exc:
                code = getattr(exc, "code", None) or str(exc) or type(exc).__name__
                if code == "CLOSE_AVAILABLE_QUOTE_OUTSIDE_POLICY":
                    reasons.append("QUOTE_OUTSIDE_POLICY")
                elif "QUOTE" in code:
                    reasons.append("MISSING_QUOTE")
                else:
                    reasons.append("POLICY_REJECTED")
                quote = None
                children = []

        items.append(
            {
                "instrument_id": instrument_id,
                "canonical_identity": canonical_identity,
                "held_quantity": sum(lot["quantity"] for lot in lots),
                "initial_sellable_quantity": sum(
                    lot["quantity"] for lot in lots if lot["sellable_date"] <= target_date
                ),
                "reserved_quantity": reserved,
                "planned_quantity": sum(child["quantity"] for child in children),
                "initial_lots": initial_lots,
                "limit_price": quote,
                "children": children,
                "initial_residual_reasons": reasons,
            }
        )
    return {
        "schema": "AQN-CLOSE-AVAILABLE/1",
        "command_key": command_key,
        "account_id": state.get("account_id"),
        "initial_ledger_version": state.get("version"),
        "target_date": target_date,
        "policy_id": policy_id,
        "calendar_id": calendar_id,
        "items": items,
    }


def available_from_initial_lots(
    state: Mapping[str, Any],
    item: Mapping[str, Any],
    *,
    allowed_order_ids: frozenset[str] = frozenset(),
    allowed_lot_allocations: Mapping[str, Any] | None = None,
) -> int:
    """Prove and return availability from the exact plan-named lots.

    Original lot identity, instrument and sellable date remain fixed. Quantity
    decreases must match the exact recovered children's original FIFO
    allocations and confirmed fills. Only those children may change the frozen
    reservations; a later BUY or unrelated SELL cannot replace this scope.
    """
    claimed = _claimed_by_lot(state)
    identity = canonical_instrument_identity if item.get("canonical_identity") is True else lambda value: value
    current: dict[str, tuple[int, Mapping[str, Any]]] = {}
    seen_current_ids: set[str] = set()
    for position_index, lot in enumerate(state.get("lots", ())):
        lot_id, instrument_id, _quantity, _sellable_date = _require_lot(lot)
        if lot_id in seen_current_ids:
            raise CloseAvailableError("CLOSE_AVAILABLE_INITIAL_LOT_CHANGED")
        seen_current_ids.add(lot_id)
        if identity(instrument_id) == identity(item.get("instrument_id")):
            current[lot_id] = (position_index, lot)

    allowed_claims: dict[str, int] = {}
    allowed_consumed: dict[str, int] = {}
    for order_id in allowed_order_ids:
        order = state.get("orders", {}).get(order_id)
        if type(order) is not dict:
            raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
        terms = order.get("terms", {})
        if terms.get("side") != "SELL" or identity(terms.get("instrument_id")) != identity(item.get("instrument_id")):
            raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
        progress = order.get("fill_progress")
        allocations = order.get("lot_allocations", ())
        if type(progress) is dict:
            filled, remaining, cancelled = (progress.get(name) for name in (
                "filled_quantity", "remaining_quantity", "cancelled_quantity",
            ))
            if (any(type(value) is not int or value < 0 for value in (filled, remaining, cancelled))
                    or filled + remaining + cancelled != terms.get("quantity")):
                raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
            original = (allowed_lot_allocations or {}).get(order_id)
            if original is None:
                if filled or order.get("state") in TERMINAL:
                    raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_LOT_PROOF_REQUIRED")
                original = allocations
            if not isinstance(original, (list, tuple)):
                raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
            allocations = original
        else:
            filled = terms.get("quantity") if order.get("state") == "FILLED" else 0
        unassigned_fill = filled
        expected_remaining = []
        seen_allocations = set()
        total_allocated = 0
        for allocation in allocations:
            if not isinstance(allocation, Mapping):
                raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
            lot_id = allocation.get("lot_id")
            quantity = allocation.get("quantity")
            if (type(lot_id) is not str or type(quantity) is not int or quantity <= 0
                    or lot_id in seen_allocations):
                raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")
            seen_allocations.add(lot_id)
            total_allocated += quantity
            consumed = min(quantity, unassigned_fill)
            unassigned_fill -= consumed
            if consumed:
                allowed_consumed[lot_id] = allowed_consumed.get(lot_id, 0) + consumed
            remainder = quantity - consumed
            if remainder and order.get("state") not in TERMINAL:
                allowed_claims[lot_id] = allowed_claims.get(lot_id, 0) + remainder
                expected_remaining.append({"lot_id": lot_id, "quantity": remainder})
        if unassigned_fill or (type(progress) is dict and (
                total_allocated != terms.get("quantity")
                or canonical(expected_remaining) != canonical(order.get("lot_allocations", [])))):
            raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_CHANGED")

    available = 0
    planned_ids: set[str] = set()
    for planned in item.get("initial_lots", ()):
        lot_id = planned.get("lot_id")
        if type(lot_id) is not str or lot_id in planned_ids:
            raise CloseAvailableError("CLOSE_AVAILABLE_INITIAL_LOT_CHANGED")
        planned_ids.add(lot_id)
        current_lot = current.get(lot_id)
        position_index, lot = current_lot if current_lot is not None else (-1, None)
        if (
            lot is None
            or position_index != planned.get("position_index")
            or lot.get("instrument_id") != planned.get("instrument_id")
            or lot.get("quantity")
            != planned.get("quantity", 0) - allowed_consumed.get(lot_id, 0)
            or lot.get("sellable_date") != planned.get("sellable_date")
        ):
            raise CloseAvailableError("CLOSE_AVAILABLE_INITIAL_LOT_CHANGED")
        if (allowed_consumed.get(lot_id, 0) + allowed_claims.get(lot_id, 0)
                > planned.get("available_quantity", 0)):
            raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_OUTSIDE_PLAN")
        expected_claim = planned.get("reserved_quantity", 0) + allowed_claims.get(lot_id, 0)
        if claimed.get(lot_id, 0) != expected_claim:
            raise CloseAvailableError("CLOSE_AVAILABLE_INITIAL_LOT_RESERVATION_CHANGED")
        if lot.get("sellable_date") > str(state.get("_close_target_date", "")):
            continue
        current_available = lot["quantity"] - claimed.get(lot_id, 0)
        available += min(
            planned.get("available_quantity", 0), current_available
        )
    if any(
        lot_id not in planned_ids
        for lot_id in set(allowed_claims) | set(allowed_consumed)
    ):
        raise CloseAvailableError("CLOSE_AVAILABLE_CHILD_ORDER_OUTSIDE_PLAN")
    return available


def _accepted_lot_allocations(state, command_rows, target_key):
    """Read an acceptance prefix using the Ledger's original FIFO mutators.

    The caller has already verified the complete Ledger chain. No result here
    is a new receipt or a financial write; it recovers allocations removed by
    partial fills from the current order projection.
    """
    projected = {"lots": [], "orders": {}}
    fill_counts = {}
    for key, encoded, encoded_receipt in command_rows:
        request, receipt = json.loads(encoded), json.loads(encoded_receipt)
        payload = request.get("payload", {})
        action = payload.get("action")
        if action in {"ACCEPT", "REPLACE"}:
            if action == "REPLACE":
                old = projected["orders"][payload["order_id"]]
                old["state"] = "REPLACED"
                if old["terms"].get("fill_policy_id") is not None:
                    old["lot_allocations"] = []
            terms = OrderTerms(**payload["terms"])
            order_id = receipt["order_id"]
            allocations = _sell_lot_allocations(projected, terms) if terms.side == "SELL" else []
            if key == target_key:
                return allocations
            projected["orders"][order_id] = {
                "terms": terms.persisted(), "state": "ACCEPTED", "lot_allocations": allocations,
            }
            fill_counts[order_id] = 0
        elif action in {"CANCEL", "EXPIRE_UNFILLED"}:
            order = projected["orders"][payload["order_id"]]
            order["state"] = receipt["state"]
            if order["terms"].get("fill_policy_id") is not None:
                order["lot_allocations"] = []
        elif action in {"CONFIRM", "CONFIRM_PHASE_V2"}:
            order_id = payload["order_id"]
            order = projected["orders"][order_id]
            terms = OrderTerms(**order["terms"])
            partial = terms.fill_policy_id is not None
            fills = receipt.get("fill_progress", {}).get("fills", []) if partial else []
            new_fill = len(fills) > fill_counts[order_id] if partial else receipt.get("state") == "FILLED"
            if new_fill:
                fill = fills[-1] if partial else receipt["result"]
                quantity = fill["quantity"] if partial else terms.quantity
                if terms.side == "BUY":
                    future = [day for day in state["calendar_bindings"][terms.calendar_id] if day > terms.target_date]
                    projected["lots"].append({
                        "instrument_id": terms.instrument_id, "quantity": quantity,
                        "sellable_date": future[0], "cost": str(money(fill["gross"]) + money(fill["fees"])),
                        "order_id": f"{order_id}:F{len(fills)}" if partial else order_id,
                    })
                elif partial:
                    _apply_partial_sell_lots(projected, order, terms, quantity)
                else:
                    _apply_full_sell_lots(projected, order, terms)
                if partial:
                    fill_counts[order_id] = len(fills)
            order["state"] = receipt["state"]
            if partial and order["state"] in TERMINAL:
                order["lot_allocations"] = []
    raise CloseAvailableError("CLOSE_AVAILABLE_RECEIPT_AUDIT_MISSING")


def read_exact_manual_proof(
    coordinator: Any, child: Mapping[str, Any], plan: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Read an exact committed child and its verified ledger-chain proof."""
    raw = getattr(coordinator, "_coordinator", coordinator)
    key = ledger_command_key(str(child["command_key"]))
    request = {
        "command_key": child["command_key"],
        "instrument_id": child["instrument_id"],
        "side": "SELL",
        "quantity": child["quantity"],
        "limit_price": child["limit_price"],
        "target_date": plan["target_date"],
        "policy_id": plan["policy_id"],
        "calendar_id": plan["calendar_id"],
    }
    saved = raw._existing_plan(key, request)
    if saved is None:
        return None
    terms = OrderTerms(**saved["terms"])
    known = raw.ledger.command_receipt(key)
    if known.get("status") == "ABSENT":
        return None
    # The original Coordinator verifies risk-admission-bearing ACCEPTs as well
    # as legacy accepts; do not invent a narrower request without that binding.
    verified = raw.reconcile_manual_order(child["command_key"])
    with raw.ledger._read_connection() as db:
        db.execute("BEGIN")
        state = raw.ledger._load(db)
        row = db.execute("SELECT body,result FROM commands WHERE key=?", (key,)).fetchone()
        if row is None:
            return None
        expected_request = canonical(known["request"])
        if row[0] != expected_request or json.loads(row[1]) != verified["receipt"]:
            raise CloseAvailableError("CLOSE_AVAILABLE_RECEIPT_CONFLICT")
        result = json.loads(row[1])
        with localcontext(Context(prec=50)):
            original_allocations = (
                _accepted_lot_allocations(state, raw.ledger._audited_command_rows(db), key)
                if terms.fill_policy_id is not None
                else state["orders"][result["order_id"]].get("lot_allocations", [])
            )
        audit_state_hash = None
        for (encoded,) in db.execute("SELECT body FROM audit ORDER BY seq"):
            event = __import__("json").loads(encoded)
            command = event.get("details", {}).get("command")
            if (
                type(command) is dict
                and command.get("key") == key
                and command.get("body") == expected_request
                and command.get("result") == row[1]
                and event.get("version") == result.get("version")
            ):
                audit_state_hash = event.get("state_hash")
    if result.get("timing_status") != "VERIFIED":
        raise CloseAvailableError("CLOSE_AVAILABLE_RECEIPT_UNVERIFIED")
    if not isinstance(audit_state_hash, str):
        raise CloseAvailableError("CLOSE_AVAILABLE_RECEIPT_AUDIT_MISSING")
    return {
        "receipt": result,
        "expected_version": saved["expected_version"],
        "ledger_key": key,
        "audit_state_hash": audit_state_hash,
        "initial_lot_allocations": original_allocations,
    }


def read_exact_manual_receipt(
    coordinator: Any, child: Mapping[str, Any], plan: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Read an already committed exact manual command without creating it."""
    proof = read_exact_manual_proof(coordinator, child, plan)
    return None if proof is None else dict(proof["receipt"])


def flatten_children(plan: Mapping[str, Any]) -> list[dict[str, Any]]:
    result: list[dict[str, Any]] = []
    for item in plan.get("items", ()):
        for child in item.get("children", ()):
            result.append(
                {
                    **dict(child),
                    "instrument_id": item["instrument_id"],
                    "initial_lots": list(item.get("initial_lots", ())),
                    "limit_price": child["limit_price"],
                }
            )
    return result


__all__ = [
    "CloseAvailableError", "available_from_initial_lots", "build_plan",
    "child_command_key", "flatten_children", "ledger_command_key",
    "read_exact_manual_proof", "read_exact_manual_receipt",
]
